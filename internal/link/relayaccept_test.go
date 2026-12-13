package link

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/internal/testkit/linktest"
	"github.com/wangzw/peers/internal/testkit/relaylinktest"
)

var _ RelayDialer = (*relaylinktest.FakeRelays)(nil)

const (
	testRelayOne = "r1.example:17444"
	testRelayTwo = "r2.example:17444"
)

// acceptTestLink bundles a Link with the fakes behind it.
type acceptTestLink struct {
	*Link
	peers    *linktest.FakePeers
	settings *linktest.FakeSettings
	clock    *linktest.FakeClock
}

func newAcceptTestLink(t *testing.T, alias string, relays RelayDialer) *acceptTestLink {
	t.Helper()
	peers := linktest.NewFakePeers(t)
	settings := linktest.NewFakeSettings(alias)
	clock := linktest.NewFakeClock(time.Unix(1_700_000_000, 0))
	l, err := New(Options{
		Peers:    peers,
		Settings: settings,
		Clock:    clock,
		Relays:   relays,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	// The waits are asserted exactly; draw no offset unless a test replaces it.
	SetTestKnobs(l, TestKnobs{Offset: zeroOffset})
	t.Cleanup(l.Close)
	return &acceptTestLink{Link: l, peers: peers, settings: settings, clock: clock}
}

// relayAcceptListener accepts TCP connections on 127.0.0.1 and hands each one to
// accept with a relayed remote address.
func relayAcceptListener(t *testing.T, relay string, accept func(net.Conn, relayclient.Purpose)) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			accept(relaylinktest.RelayConn(c, relay), relayclient.PurposeLink)
		}
	}()
	return ln.Addr().String()
}

// tcpConnPair returns the two ends of a TCP connection to 127.0.0.1.
func tcpConnPair(t *testing.T) (client, server net.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = ln.Close() }()

	accepted := make(chan net.Conn, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		accepted <- c
	}()
	client, err = net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	select {
	case server = <-accepted:
	case <-time.After(eventTimeout):
		_ = client.Close()
		t.Fatal("timed out accepting the TCP connection")
	}
	t.Cleanup(func() { _ = client.Close() })
	t.Cleanup(func() { _ = server.Close() })
	return client, server
}

func isTimeout(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// awaitClosedConn fails unless c closes within eventTimeout. Data already
// buffered on the connection does not count as still open.
func awaitClosedConn(t *testing.T, c net.Conn) {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(eventTimeout))
	buf := make([]byte, 64)
	for {
		_, err := c.Read(buf)
		if err == nil {
			continue
		}
		if isTimeout(err) {
			t.Fatal("connection stayed open, want closed")
		}
		return
	}
}

// awaitOpenConn fails unless c is still open shortly after the call.
func awaitOpenConn(t *testing.T, c net.Conn) {
	t.Helper()
	if err := c.SetReadDeadline(time.Now().Add(150 * time.Millisecond)); err != nil {
		t.Fatalf("connection is closed, want open: %v", err)
	}
	buf := make([]byte, 64)
	for {
		_, err := c.Read(buf)
		if err == nil {
			continue
		}
		if isTimeout(err) {
			return
		}
		t.Fatalf("connection failed with %v, want open", err)
	}
}

// dialIdentity completes a raw TLS client handshake to addr with id.
func dialIdentity(t *testing.T, addr string, id linktest.Identity) *tls.Conn {
	t.Helper()
	raw, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	tc := tls.Client(raw, id.TLSConfig())
	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	if err := tc.HandshakeContext(ctx); err != nil {
		_ = tc.Close()
		t.Fatalf("TLS handshake: %v", err)
	}
	t.Cleanup(func() { _ = tc.Close() })
	return tc
}

// TestAcceptRelayedEstablishesKnownPeer checks that a known peer dialing in
// through a relay establishes the link and that both sides record the relay.
func TestAcceptRelayedEstablishesKnownPeer(t *testing.T) {
	acceptor := newAcceptTestLink(t, "a", relaylinktest.NewFakeRelays())
	dialer := newAcceptTestLink(t, "b", nil)

	addr := relayAcceptListener(t, testRelayOne, acceptor.AcceptRelayed)
	linktest.Introduce(dialer.peers, acceptor.peers, "b", "a", addr)
	acceptor.Start()
	dialer.Start()

	fpAcceptor := acceptor.peers.Fingerprint()
	fpDialer := dialer.peers.Fingerprint()
	waitFor(t, func() bool {
		return acceptor.State(fpDialer).Phase == PhaseEstablished &&
			dialer.State(fpAcceptor).Phase == PhaseEstablished
	})

	if got := acceptor.State(fpDialer).Via; got != testRelayOne {
		t.Fatalf("acceptor Via = %q, want %q", got, testRelayOne)
	}
	if got := dialer.State(fpAcceptor).Via; got != "" {
		t.Fatalf("dialer Via = %q, want empty for its TCP dial", got)
	}
}

// TestAcceptRelayedViaDropsDialerTag checks that an accepted connection whose
// remote carries a dialer tag establishes a link whose Via is the relay's
// host:port without the tag.
func TestAcceptRelayedViaDropsDialerTag(t *testing.T) {
	acceptor := newAcceptTestLink(t, "a", relaylinktest.NewFakeRelays())
	dialer := newAcceptTestLink(t, "b", nil)

	addr := relayAcceptListener(t, testRelayOne+"#tagged", acceptor.AcceptRelayed)
	linktest.Introduce(dialer.peers, acceptor.peers, "b", "a", addr)
	acceptor.Start()
	dialer.Start()

	fpAcceptor := acceptor.peers.Fingerprint()
	fpDialer := dialer.peers.Fingerprint()
	waitFor(t, func() bool {
		return acceptor.State(fpDialer).Phase == PhaseEstablished &&
			dialer.State(fpAcceptor).Phase == PhaseEstablished
	})

	if got := acceptor.State(fpDialer).Via; got != testRelayOne {
		t.Fatalf("acceptor Via = %q, want %q without the dialer tag", got, testRelayOne)
	}
}

// TestAcceptRelayedRejectsUnknownPeer checks REQ-relay-005: an unknown
// fingerprint arriving through a relay is rejected and audited with the relay
// source, and no link record is created.
func TestAcceptRelayedRejectsUnknownPeer(t *testing.T) {
	acceptor := newAcceptTestLink(t, "a", relaylinktest.NewFakeRelays())
	acceptor.Start()
	stranger := newAcceptTestLink(t, "s", nil)

	addr := relayAcceptListener(t, testRelayOne, acceptor.AcceptRelayed)
	stranger.peers.Add(acceptor.peers.Fingerprint(), pairing.RoleDialer, "a", addr)
	stranger.Start()

	ev := acceptor.settings.WaitEvent(t, config.EventConnectionRejected)
	wantSource := "relay://" + testRelayOne
	if ev.Detail != "not a peer from "+wantSource {
		t.Fatalf("connection_rejected detail = %q, want %q", ev.Detail, "not a peer from "+wantSource)
	}
	if ev.MergeKey != wantSource {
		t.Fatalf("connection_rejected MergeKey = %q, want %q", ev.MergeKey, wantSource)
	}
	if ev.Peer == nil || ev.Peer.Fingerprint != stranger.peers.Fingerprint() {
		t.Fatalf("connection_rejected peer = %+v, want the stranger", ev.Peer)
	}
	if got := acceptor.State(stranger.peers.Fingerprint()).Phase; got != PhaseNone {
		t.Fatalf("acceptor phase for the stranger = %v, want none", got)
	}
}

// TestAcceptRelayedCountsEachRelayAsOneSource checks that each relay is one
// source for the per-source cap and shares the global pool with TCP sources.
func TestAcceptRelayedCountsEachRelayAsOneSource(t *testing.T) {
	l := newAcceptTestLink(t, "a", relaylinktest.NewFakeRelays())

	var r1 []net.Conn
	for i := 0; i < 9; i++ {
		client, server := net.Pipe()
		t.Cleanup(func() { _ = client.Close() })
		r1 = append(r1, client)
		l.AcceptRelayed(relaylinktest.RelayConn(server, testRelayOne), relayclient.PurposeLink)
	}
	r2Client, r2Server := net.Pipe()
	t.Cleanup(func() { _ = r2Client.Close() })
	l.AcceptRelayed(relaylinktest.RelayConn(r2Server, testRelayTwo), relayclient.PurposeLink)

	tcpClient, tcpServer := tcpConnPair(t)
	l.AcceptRelayed(tcpServer, relayclient.PurposeLink)

	awaitClosedConn(t, r1[0])
	for i := 1; i < len(r1); i++ {
		awaitOpenConn(t, r1[i])
	}
	awaitOpenConn(t, r2Client)
	awaitOpenConn(t, tcpClient)

	if got := l.unauth.count(); got != 10 {
		t.Fatalf("unauthenticated count = %d, want 10 in one pool", got)
	}
}

// TestAcceptRelayedKnownPeerPool checks that direct and relayed connections of
// one peer share the known-peer pool and a third closes the earliest.
func TestAcceptRelayedKnownPeerPool(t *testing.T) {
	l := newAcceptTestLink(t, "a", relaylinktest.NewFakeRelays())
	id := linktest.NewIdentity(t)
	l.peers.Add(id.Fingerprint, pairing.RoleAcceptor, "b")

	if err := l.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("Listen: %v", err)
	}
	direct := l.Addr().String()

	first := dialIdentity(t, direct, id)
	waitKnown(t, l.Link, 1)

	relayed := relayAcceptListener(t, testRelayOne, l.AcceptRelayed)
	second := dialIdentity(t, relayed, id)
	waitKnown(t, l.Link, 2)

	third := dialIdentity(t, direct, id)

	awaitClosedConn(t, first)
	awaitOpenConn(t, second)
	awaitOpenConn(t, third)
}

func waitKnown(t *testing.T, l *Link, want int) {
	t.Helper()
	waitFor(t, func() bool {
		l.unauth.mu.Lock()
		defer l.unauth.mu.Unlock()
		return l.unauth.known.Len() == want
	})
}

// TestAcceptRelayedStartsFirstFrameDeadline checks that the deadline counts from
// AcceptRelayed.
func TestAcceptRelayedStartsFirstFrameDeadline(t *testing.T) {
	l := newAcceptTestLink(t, "a", relaylinktest.NewFakeRelays())

	client, server := net.Pipe()
	t.Cleanup(func() { _ = client.Close() })
	l.AcceptRelayed(relaylinktest.RelayConn(server, testRelayOne), relayclient.PurposeLink)

	l.clock.WaitPending(t, 1)
	l.clock.Advance(l.firstFrameTimeout - time.Nanosecond)
	awaitOpenConn(t, client)
	l.clock.Advance(time.Nanosecond)
	awaitClosedConn(t, client)
}

// TestRelayListenerCloseClosesQueuedConnections checks that Close closes every
// connection still queued for Accept.
func TestRelayListenerCloseClosesQueuedConnections(t *testing.T) {
	ln := newRelayListener()
	var peers []net.Conn
	for i := 0; i < 2; i++ {
		client, server := net.Pipe()
		t.Cleanup(func() { _ = client.Close() })
		if !ln.push(server) {
			t.Fatal("push returned false before Close")
		}
		peers = append(peers, client)
	}

	if err := ln.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	for _, c := range peers {
		awaitClosedConn(t, c)
	}
}

// TestRelayListenerPushAndAcceptAfterClose checks that push reports the closed
// listener, leaving the connection with the caller, and that Accept returns
// net.ErrClosed.
func TestRelayListenerPushAndAcceptAfterClose(t *testing.T) {
	ln := newRelayListener()
	if err := ln.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	client, server := net.Pipe()
	t.Cleanup(func() {
		_ = client.Close()
		_ = server.Close()
	})
	if ln.push(server) {
		t.Fatal("push returned true after Close")
	}
	// push leaves the connection with the caller when it returns false.
	awaitOpenConn(t, client)

	if _, err := ln.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Accept after Close = %v, want net.ErrClosed", err)
	}
}

// TestAcceptRelayedSharesGlobalConnectionLimit checks that relayed and TCP
// connections count together toward the global cap, and that the cap closes the
// earliest connection of the busiest source.
func TestAcceptRelayedSharesGlobalConnectionLimit(t *testing.T) {
	l := newAcceptTestLink(t, "a", relaylinktest.NewFakeRelays())
	l.unauth = newUnauthRegistry(4, 2, maxUnauthenticatedPerRelay, l.firstFrameTimeout, l.logger, l.clock.AfterFunc)

	var r1 []net.Conn
	for i := 0; i < 2; i++ {
		client, server := net.Pipe()
		t.Cleanup(func() { _ = client.Close() })
		r1 = append(r1, client)
		l.AcceptRelayed(relaylinktest.RelayConn(server, testRelayOne), relayclient.PurposeLink)
	}

	if err := l.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("Listen: %v", err)
	}
	tcpClient, err := net.Dial("tcp", l.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = tcpClient.Close() })
	waitFor(t, func() bool { return l.unauth.count() == 3 })

	r2Client, r2Server := net.Pipe()
	t.Cleanup(func() { _ = r2Client.Close() })
	l.AcceptRelayed(relaylinktest.RelayConn(r2Server, testRelayTwo), relayclient.PurposeLink)
	r2Client2, r2Server2 := net.Pipe()
	t.Cleanup(func() { _ = r2Client2.Close() })
	l.AcceptRelayed(relaylinktest.RelayConn(r2Server2, testRelayTwo), relayclient.PurposeLink)

	if got := l.unauth.count(); got != 4 {
		t.Fatalf("unauthenticated count = %d, want the global cap of 4", got)
	}
	// r1 and r2 both hold two connections; the earliest one is r1's first.
	awaitClosedConn(t, r1[0])
	awaitOpenConn(t, r1[1])
	awaitOpenConn(t, r2Client)
	awaitOpenConn(t, r2Client2)
	awaitOpenConn(t, tcpClient)
}

// TestAcceptRelayedClosesWhenNotAdmitted checks that AcceptRelayed returns at
// once and closes the connection when no relay client is configured or the Link
// is closed.
func TestAcceptRelayedClosesWhenNotAdmitted(t *testing.T) {
	t.Run("no relay client", func(t *testing.T) {
		l := newAcceptTestLink(t, "a", nil)
		assertAcceptRelayedCloses(t, l)
	})
	t.Run("after close", func(t *testing.T) {
		l := newAcceptTestLink(t, "a", relaylinktest.NewFakeRelays())
		l.Close()
		assertAcceptRelayedCloses(t, l)
	})
}

func assertAcceptRelayedCloses(t *testing.T, l *acceptTestLink) {
	t.Helper()
	client, server := net.Pipe()
	t.Cleanup(func() { _ = client.Close() })

	done := make(chan struct{})
	go func() {
		l.AcceptRelayed(relaylinktest.RelayConn(server, testRelayOne), relayclient.PurposeLink)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(eventTimeout):
		t.Fatal("AcceptRelayed blocked")
	}
	awaitClosedConn(t, client)
}

// TestAcceptRelayedClosesFileConnection checks that a relayed connection of type
// file is closed at once and ends neither tracked nor queued for the gRPC server.
func TestAcceptRelayedClosesFileConnection(t *testing.T) {
	l := newAcceptTestLink(t, "a", relaylinktest.NewFakeRelays())
	client, server := net.Pipe()
	t.Cleanup(func() { _ = client.Close() })

	done := make(chan struct{})
	go func() {
		l.AcceptRelayed(relaylinktest.RelayConn(server, testRelayOne), relayclient.PurposeFile)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(eventTimeout):
		t.Fatal("AcceptRelayed blocked")
	}
	awaitClosedConn(t, client)
	if n := l.unauth.count(); n != 0 {
		t.Fatalf("a file connection was tracked: %d connections", n)
	}
}

// TestAcceptRelayedPairingCarriesRelaySource checks that a pairing handshake
// arriving through a relay reaches Peers.Accept with the relay as its remote
// address.
func TestAcceptRelayedPairingCarriesRelaySource(t *testing.T) {
	acceptor := newAcceptTestLink(t, "a", relaylinktest.NewFakeRelays())
	dialer := newAcceptTestLink(t, "b", nil)
	acceptor.Start()

	var mu sync.Mutex
	var remote string
	accept := linktest.FakePairAccept(acceptor.peers, "b")
	acceptor.peers.SetAccept(func(conn pairing.PairConn) error {
		mu.Lock()
		remote = conn.RemoteAddr()
		mu.Unlock()
		return accept(conn)
	})

	addr := relayAcceptListener(t, testRelayOne, acceptor.AcceptRelayed)
	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	if err := dialer.PairDial(ctx, addr, nil, linktest.FakePairRun(dialer.peers, "a")); err != nil {
		t.Fatalf("PairDial: %v", err)
	}

	fpAcceptor := acceptor.peers.Fingerprint()
	fpDialer := dialer.peers.Fingerprint()
	waitFor(t, func() bool {
		return acceptor.State(fpDialer).Phase == PhaseEstablished &&
			dialer.State(fpAcceptor).Phase == PhaseEstablished
	})

	mu.Lock()
	got := remote
	mu.Unlock()
	if want := "relay://" + testRelayOne; got != want {
		t.Fatalf("PairConn.RemoteAddr = %q, want %q", got, want)
	}
}
