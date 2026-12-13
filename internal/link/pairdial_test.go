package link

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/link/linkpb"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/pairing/pairingpb"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/internal/testkit/linktest"
	"github.com/wangzw/peers/internal/testkit/relaylinktest"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

func pairHarness(t *testing.T) (dialer, acceptor *dialHarness, addr string) {
	t.Helper()
	acceptor = newDialHarness(t)
	addr = serveAcceptor(t, acceptor)
	acceptor.peers.SetAccept(linktest.FakePairAccept(acceptor.peers, "dialer"))
	dialer = newDialHarness(t)
	dialer.l.Start()
	return dialer, acceptor, addr
}

// clientCertificateRecorder wraps an acceptor's peer table so its TLS server
// records whether a client presented a certificate.
type clientCertificateRecorder struct {
	*linktest.FakePeers

	mu    sync.Mutex
	count int
}

// recordClientCertificates must be called before the acceptor server is
// created, so its TLS configuration carries the recorder.
func recordClientCertificates(h *dialHarness) *clientCertificateRecorder {
	r := &clientCertificateRecorder{FakePeers: h.peers}
	h.l.peers = r
	return r
}

func (r *clientCertificateRecorder) TLSConfig() *tls.Config {
	cfg := r.FakePeers.TLSConfig()
	cfg.VerifyPeerCertificate = func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
		if len(rawCerts) > 0 {
			r.mu.Lock()
			r.count++
			r.mu.Unlock()
		}
		return nil
	}
	return cfg
}

func (r *clientCertificateRecorder) clientCertificates() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.count
}

// closeSignalListener reports when the server closed an accepted connection,
// which happens only after the server-side TLS handshake returned.
type closeSignalListener struct {
	net.Listener
	closed chan struct{}
	once   sync.Once
}

func (l *closeSignalListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &closeSignalConn{Conn: c, listener: l}, nil
}

func (l *closeSignalListener) signalClosed() {
	l.once.Do(func() { close(l.closed) })
}

type closeSignalConn struct {
	net.Conn
	listener *closeSignalListener
}

func (c *closeSignalConn) Close() error {
	c.listener.signalClosed()
	return c.Conn.Close()
}

// TestPairDialExpectedFingerprintPairsAndLinks checks that an expectation
// holding the acceptor's fingerprint lets the pairing dial proceed as before.
func TestPairDialExpectedFingerprintPairsAndLinks(t *testing.T) {
	acceptor := newDialHarness(t)
	recorder := recordClientCertificates(acceptor)
	addr := serveAcceptor(t, acceptor)
	acceptor.peers.SetAccept(linktest.FakePairAccept(acceptor.peers, "dialer"))
	dialer := newDialHarness(t)
	dialer.l.Start()

	acceptorFP := acceptor.peers.Fingerprint()
	dialerFP := dialer.peers.Fingerprint()
	expect := []pairing.Fingerprint{acceptorFP}
	if err := dialer.l.PairDial(context.Background(), addr, expect, linktest.FakePairRun(dialer.peers, "acceptor")); err != nil {
		t.Fatalf("PairDial: %v", err)
	}
	dialer.waitUp(t, acceptorFP)
	acceptor.waitUp(t, dialerFP)
	waitFor(t, func() bool { return recorder.clientCertificates() >= 1 })
}

// TestPairDialMatchesAnyExpectedFingerprint checks that the dial accepts the
// acceptor when its fingerprint is one of several expectations but not the
// first.
func TestPairDialMatchesAnyExpectedFingerprint(t *testing.T) {
	acceptor := newDialHarness(t)
	recorder := recordClientCertificates(acceptor)
	addr := serveAcceptor(t, acceptor)
	acceptor.peers.SetAccept(linktest.FakePairAccept(acceptor.peers, "dialer"))
	dialer := newDialHarness(t)
	dialer.l.Start()

	acceptorFP := acceptor.peers.Fingerprint()
	dialerFP := dialer.peers.Fingerprint()
	expect := []pairing.Fingerprint{
		linktest.NewIdentity(t).Fingerprint,
		linktest.NewIdentity(t).Fingerprint,
		acceptorFP,
	}
	if err := dialer.l.PairDial(context.Background(), addr, expect, linktest.FakePairRun(dialer.peers, "acceptor")); err != nil {
		t.Fatalf("PairDial: %v", err)
	}
	dialer.waitUp(t, acceptorFP)
	acceptor.waitUp(t, dialerFP)
	waitFor(t, func() bool { return recorder.clientCertificates() >= 1 })
}

// TestPairDialUnexpectedFingerprintReturnsEndpointMismatch checks that an
// expectation not holding the acceptor's fingerprint aborts the handshake
// before this side presents its certificate or sends a frame.
func TestPairDialUnexpectedFingerprintReturnsEndpointMismatch(t *testing.T) {
	acceptor := newDialHarness(t)
	recorder := recordClientCertificates(acceptor)
	raw, listenErr := net.Listen("tcp", "127.0.0.1:0")
	if listenErr != nil {
		t.Fatalf("listen: %v", listenErr)
	}
	serverClosed := &closeSignalListener{Listener: raw, closed: make(chan struct{})}
	serveAcceptorOn(t, acceptor, serverClosed, nil)
	addr := raw.Addr().String()
	var accepted atomic.Int32
	acceptor.peers.SetAccept(func(pc pairing.PairConn) error {
		accepted.Add(1)
		return linktest.FakePairAccept(acceptor.peers, "dialer")(pc)
	})
	dialer := newDialHarness(t)

	acceptorFP := acceptor.peers.Fingerprint()
	otherFP := linktest.NewIdentity(t).Fingerprint

	runCalled := false
	err := dialer.l.PairDial(context.Background(), addr, []pairing.Fingerprint{otherFP}, func(pairing.PairConn) error {
		runCalled = true
		return nil
	})

	var mismatch *pairing.EndpointMismatchError
	if !errors.As(err, &mismatch) {
		t.Fatalf("PairDial error = %v, want *pairing.EndpointMismatchError", err)
	}
	if mismatch.Presented != acceptorFP {
		t.Fatalf("Presented = %s, want the acceptor's %s", mismatch.Presented, acceptorFP)
	}
	if mismatch.Relay != "" {
		t.Fatalf("Relay = %q, want empty for a direct address", mismatch.Relay)
	}
	if errors.Is(err, pairing.ErrDialFailed) {
		t.Fatalf("PairDial error %v matches ErrDialFailed", err)
	}
	if runCalled {
		t.Fatal("run was called for an unexpected fingerprint")
	}
	if n := accepted.Load(); n != 0 {
		t.Fatalf("acceptor accepted %d pairing connections, want 0", n)
	}
	select {
	case <-serverClosed.closed:
	case <-time.After(eventTimeout):
		t.Fatal("acceptor server handshake did not end")
	}
	if n := recorder.clientCertificates(); n != 0 {
		t.Fatalf("acceptor received %d client certificates, want 0", n)
	}
}

// TestPairDialEmptyExpectationPairsAnyEndpoint checks that an empty expectation
// checks no identity and the handshake presents this side's certificate.
func TestPairDialEmptyExpectationPairsAnyEndpoint(t *testing.T) {
	acceptor := newDialHarness(t)
	recorder := recordClientCertificates(acceptor)
	addr := serveAcceptor(t, acceptor)
	acceptor.peers.SetAccept(linktest.FakePairAccept(acceptor.peers, "dialer"))
	dialer := newDialHarness(t)
	dialer.l.Start()

	acceptorFP := acceptor.peers.Fingerprint()
	dialerFP := dialer.peers.Fingerprint()
	if err := dialer.l.PairDial(context.Background(), addr, []pairing.Fingerprint{}, linktest.FakePairRun(dialer.peers, "acceptor")); err != nil {
		t.Fatalf("PairDial: %v", err)
	}
	dialer.waitUp(t, acceptorFP)
	acceptor.waitUp(t, dialerFP)
	waitFor(t, func() bool { return recorder.clientCertificates() >= 1 })
}

// TestPairDialHandsOverAndSendsHello checks that PairDial hands the connection
// to run, completes Hello and installs the link with the same salt on both
// sides.
func TestPairDialHandsOverAndSendsHello(t *testing.T) {
	dialer, acceptor, addr := pairHarness(t)
	dialerFP := dialer.peers.Fingerprint()
	acceptorFP := acceptor.peers.Fingerprint()

	err := dialer.l.PairDial(context.Background(), addr, nil, linktest.FakePairRun(dialer.peers, "acceptor"))
	if err != nil {
		t.Fatalf("PairDial: %v", err)
	}

	dialerSalt := dialer.waitUp(t, acceptorFP)
	acceptorSalt := acceptor.waitUp(t, dialerFP)
	if !bytes.Equal(dialerSalt, acceptorSalt) {
		t.Fatalf("salts differ: dialer %x, acceptor %x", dialerSalt, acceptorSalt)
	}
	if len(dialerSalt) != 64 {
		t.Fatalf("salt length = %d, want 64", len(dialerSalt))
	}

	st := dialer.state(acceptorFP)
	if st.Phase != PhaseEstablished || st.Role != pairing.RoleDialer {
		t.Fatalf("state = %+v, want established as dialer", st)
	}
	obs := dialer.peers.Observed(acceptorFP)
	if len(obs.Connected) == 0 || obs.Connected[len(obs.Connected)-1] != addr {
		t.Fatalf("connected addresses = %v, want last %s", obs.Connected, addr)
	}
}

// TestREQBrokerPairing020_DialerWithoutListenerBothDirections checks that a
// dialer that does not listen can send and request in both directions once the
// link is established.
func TestREQBrokerPairing020_DialerWithoutListenerBothDirections(t *testing.T) {
	dialer, acceptor, addr := pairHarness(t)
	dialerFP := dialer.peers.Fingerprint()
	acceptorFP := acceptor.peers.Fingerprint()

	dialerStates := make(chan string, 1)
	acceptorStates := make(chan string, 1)
	dialer.l.HandleState(200, func(_ Fingerprint, f Frame) { dialerStates <- string(f.Payload) })
	acceptor.l.HandleState(200, func(_ Fingerprint, f Frame) { acceptorStates <- string(f.Payload) })
	dialer.l.HandleRequest(300, func(_ context.Context, _ Fingerprint, f Frame) Frame {
		return Frame{Kind: 300, Payload: append([]byte("dialer:"), f.Payload...)}
	})
	acceptor.l.HandleRequest(300, func(_ context.Context, _ Fingerprint, f Frame) Frame {
		return Frame{Kind: 300, Payload: append([]byte("acceptor:"), f.Payload...)}
	})

	if err := dialer.l.PairDial(context.Background(), addr, nil, linktest.FakePairRun(dialer.peers, "acceptor")); err != nil {
		t.Fatalf("PairDial: %v", err)
	}
	dialer.waitUp(t, acceptorFP)
	acceptor.waitUp(t, dialerFP)

	if err := acceptor.l.Send(dialerFP, Frame{Kind: 200, Payload: []byte("to-dialer")}); err != nil {
		t.Fatalf("acceptor Send: %v", err)
	}
	select {
	case got := <-dialerStates:
		if got != "to-dialer" {
			t.Fatalf("dialer state frame = %q", got)
		}
	case <-time.After(eventTimeout):
		t.Fatal("dialer did not receive the acceptor's state frame")
	}

	if err := dialer.l.Send(acceptorFP, Frame{Kind: 200, Payload: []byte("to-acceptor")}); err != nil {
		t.Fatalf("dialer Send: %v", err)
	}
	select {
	case got := <-acceptorStates:
		if got != "to-acceptor" {
			t.Fatalf("acceptor state frame = %q", got)
		}
	case <-time.After(eventTimeout):
		t.Fatal("acceptor did not receive the dialer's state frame")
	}

	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	reply, sent, err := dialer.l.Request(ctx, acceptorFP, Frame{Kind: 300, Payload: []byte("d")})
	if err != nil || !sent {
		t.Fatalf("dialer Request: sent=%v err=%v", sent, err)
	}
	if string(reply.Payload) != "acceptor:d" {
		t.Fatalf("dialer reply = %q", reply.Payload)
	}

	reply, sent, err = acceptor.l.Request(ctx, dialerFP, Frame{Kind: 300, Payload: []byte("a")})
	if err != nil || !sent {
		t.Fatalf("acceptor Request: sent=%v err=%v", sent, err)
	}
	if string(reply.Payload) != "dialer:a" {
		t.Fatalf("acceptor reply = %q", reply.Payload)
	}
}

// TestPairDialWrapsDialFailure checks that PairDial wraps a dial failure as
// ErrDialFailed, even with an expectation, without calling run.
func TestPairDialWrapsDialFailure(t *testing.T) {
	dialer := newDialHarness(t)
	runCalled := false
	expect := []pairing.Fingerprint{linktest.NewIdentity(t).Fingerprint}
	err := dialer.l.PairDial(context.Background(), unreachableAddr, expect, func(pairing.PairConn) error {
		runCalled = true
		return nil
	})
	if !errors.Is(err, pairing.ErrDialFailed) {
		t.Fatalf("PairDial error = %v, want ErrDialFailed", err)
	}
	var mismatch *pairing.EndpointMismatchError
	if errors.As(err, &mismatch) {
		t.Fatalf("PairDial error = %v is an EndpointMismatchError for a dial failure", err)
	}
	if runCalled {
		t.Fatal("run was called after a failed dial")
	}
}

// TestPairDialReturnsRunErrorUnchanged checks that PairDial returns a run error
// unchanged.
func TestPairDialReturnsRunErrorUnchanged(t *testing.T) {
	acceptor := newDialHarness(t)
	handlerStarted := make(chan struct{}, 1)
	streamDone := make(chan struct{}, 1)
	addr := serveAcceptorWith(t, acceptor, func(c *conn, tr *trackedConn) {
		handlerStarted <- struct{}{}
		if _, ok := acceptor.l.serveInbound(c, tr); !ok {
			streamDone <- struct{}{}
		}
	})
	dialer := newDialHarness(t)

	errSentinel := errors.New("pairing run failed")
	err := dialer.l.PairDial(context.Background(), addr, nil, func(pairing.PairConn) error {
		select {
		case <-handlerStarted:
		case <-time.After(eventTimeout):
			t.Error("acceptor handler did not start")
		}
		return errSentinel
	})
	if !errors.Is(err, errSentinel) {
		t.Fatalf("PairDial error = %v, want %v", err, errSentinel)
	}
	select {
	case <-streamDone:
	case <-time.After(eventTimeout):
		t.Fatal("acceptor side stream did not end")
	}
}

// TestPairConnReceiveHonoursContext checks that PairConn.Receive returns the
// context deadline when no frame arrives.
func TestPairConnReceiveHonoursContext(t *testing.T) {
	acceptor := newDialHarness(t)
	addr := serveAcceptor(t, acceptor)
	dialer := newDialHarness(t)

	err := dialer.l.PairDial(context.Background(), addr, nil, func(pc pairing.PairConn) error {
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		_, _, err := pc.Receive(ctx)
		return err
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("PairDial error = %v, want context.DeadlineExceeded", err)
	}
}

// TestPairDialAfterRunHelloFailure checks that a Hello rejected after a
// successful run leaves the link rejected and audits the rejection.
func TestPairDialAfterRunHelloFailure(t *testing.T) {
	acceptor := newDialHarness(t)
	addr := serveAcceptor(t, acceptor)
	acceptor.peers.SetAccept(pairAcceptUncommitted())
	dialer := newDialHarness(t)
	dialer.l.Start()

	acceptorFP := acceptor.peers.Fingerprint()
	if err := dialer.l.PairDial(context.Background(), addr, nil, linktest.FakePairRun(dialer.peers, "acceptor")); err != nil {
		t.Fatalf("PairDial: %v", err)
	}

	st := dialer.waitState(t, acceptorFP, "rejected", func(st LinkState) bool {
		return st.Phase == PhaseRejected
	})
	if st.LastFailure != FailNotAPeer {
		t.Fatalf("last failure = %v, want not_a_peer", st.LastFailure)
	}
	waitFor(t, func() bool { return dialer.hasEvent(config.EventRejectedByPeer) })
}

// TestRepairReplacesExistingLink checks that re-pairing an existing peer
// produces down then up with a fresh salt.
func TestRepairReplacesExistingLink(t *testing.T) {
	dialer, acceptor, addr := pairHarness(t)
	acceptorFP := acceptor.peers.Fingerprint()

	if err := dialer.l.PairDial(context.Background(), addr, nil, linktest.FakePairRun(dialer.peers, "acceptor")); err != nil {
		t.Fatalf("first PairDial: %v", err)
	}
	firstSalt := dialer.waitUp(t, acceptorFP)

	repair := func(pc pairing.PairConn) error {
		if err := linktest.FakePairRun(dialer.peers, "acceptor")(pc); err != nil {
			return err
		}
		dialer.l.Drop(pc.PeerFingerprint())
		return nil
	}
	if err := dialer.l.PairDial(context.Background(), addr, nil, repair); err != nil {
		t.Fatalf("second PairDial: %v", err)
	}

	events := dialer.waitEventCount(t, 3)
	if len(events) != 3 {
		t.Fatalf("events = %+v, want exactly up, down, up", events)
	}
	if !events[0].up || events[1].up || !events[2].up {
		t.Fatalf("events = %+v, want up, down, up", events)
	}
	if bytes.Equal(events[0].salt, events[2].salt) {
		t.Fatal("salt of the new link equals the old one")
	}
	if !bytes.Equal(events[0].salt, firstSalt) {
		t.Fatal("first up event did not carry the first salt")
	}
	if st := dialer.state(acceptorFP); st.Phase != PhaseEstablished {
		t.Fatalf("phase after repair = %v, want established", st.Phase)
	}
}

// TestPairDialCallerCancelAfterReturnKeepsLink checks that cancelling the
// caller's context after PairDial returns does not close the link.
func TestPairDialCallerCancelAfterReturnKeepsLink(t *testing.T) {
	dialer, acceptor, addr := pairHarness(t)
	acceptorFP := acceptor.peers.Fingerprint()
	dialerFP := dialer.peers.Fingerprint()

	ctx, cancel := context.WithCancel(context.Background())
	if err := dialer.l.PairDial(ctx, addr, nil, linktest.FakePairRun(dialer.peers, "acceptor")); err != nil {
		t.Fatalf("PairDial: %v", err)
	}
	dialer.waitUp(t, acceptorFP)
	acceptor.waitUp(t, dialerFP)
	cancel()

	received := make(chan string, 1)
	acceptor.l.HandleState(200, func(_ Fingerprint, f Frame) { received <- string(f.Payload) })
	if err := dialer.l.Send(acceptorFP, Frame{Kind: 200, Payload: []byte("after-cancel")}); err != nil {
		t.Fatalf("Send after cancel: %v", err)
	}
	select {
	case got := <-received:
		if got != "after-cancel" {
			t.Fatalf("state frame = %q", got)
		}
	case <-time.After(eventTimeout):
		t.Fatal("link died with the caller's context")
	}
}

func pairAcceptUncommitted() func(pairing.PairConn) error {
	return func(conn pairing.PairConn) error {
		fail := func(err error) error {
			_ = conn.Close()
			return err
		}
		ctx := context.Background()
		if err := pairExpect(ctx, conn, pairingpb.KindPairRequest); err != nil {
			return fail(err)
		}
		if err := conn.Send(ctx, pairingpb.KindPairChallenge, nil); err != nil {
			return fail(err)
		}
		if err := pairExpect(ctx, conn, pairingpb.KindPairConfirm); err != nil {
			return fail(err)
		}
		if err := conn.Send(ctx, pairingpb.KindPairDone, nil); err != nil {
			return fail(err)
		}
		kind, payload, err := conn.Receive(ctx)
		if err != nil {
			return fail(err)
		}
		if kind != linkpb.KindHello {
			return fail(fmt.Errorf("pairing hand-off frame kind %d, want %d", kind, linkpb.KindHello))
		}
		conn.Unread(kind, payload)
		return nil
	}
}

func pairExpect(ctx context.Context, conn pairing.PairConn, want uint32) error {
	kind, _, err := conn.Receive(ctx)
	if err != nil {
		return err
	}
	if kind != want {
		return fmt.Errorf("pairing frame kind %d, want %d", kind, want)
	}
	return nil
}

const pairRelay = "r1.example:17444"

// newRelayPairingAcceptor returns a listening Link whose pairing handshake
// accepts the dialer, and the listener's address.
func newRelayPairingAcceptor(t *testing.T, alias string) (*acceptTestLink, string) {
	t.Helper()
	acceptor, addr := newListeningAcceptor(t, alias)
	acceptor.peers.SetAccept(linktest.FakePairAccept(acceptor.peers, "dialer"))
	return acceptor, addr
}

// TestPairDialThroughRelayPairs checks that a relay address whose id matches the
// endpoint pairs and establishes the link through the relay.
func TestPairDialThroughRelayPairs(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	dialer := newAcceptTestLink(t, "b", relays)
	acceptor, addr := newRelayPairingAcceptor(t, "a")

	fpAcceptor := acceptor.peers.Fingerprint()
	id := relayIDFor(t, pairRelay, fpAcceptor)
	address := relayaddr.Format(pairRelay, id)
	registerProxy(t, relays, pairRelay, id, addr)

	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	if err := dialer.PairDial(ctx, address, nil, linktest.FakePairRun(dialer.peers, "acceptor")); err != nil {
		t.Fatalf("PairDial: %v", err)
	}
	waitEstablished(t, acceptor.Link, dialer.peers.Fingerprint())

	st := waitEstablished(t, dialer.Link, fpAcceptor)
	if st.Via != pairRelay {
		t.Fatalf("Via = %q, want %q", st.Via, pairRelay)
	}
	obs := dialer.peers.Observed(fpAcceptor)
	if len(obs.Connected) == 0 || obs.Connected[len(obs.Connected)-1] != address {
		t.Fatalf("ObserveConnected = %v, want the relay address last", obs.Connected)
	}
	if got := relays.UsableCount(pairRelay); got != 0 {
		t.Fatalf("Usable asked %d times, want 0", got)
	}
}

// TestPairDialThroughRelayExpectation checks that a matching id with an
// expectation the endpoint does not meet is a mismatch with the relay set.
func TestPairDialThroughRelayExpectation(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	dialer := newAcceptTestLink(t, "b", relays)
	acceptor, addr := newRelayPairingAcceptor(t, "a")

	fpAcceptor := acceptor.peers.Fingerprint()
	id := relayIDFor(t, pairRelay, fpAcceptor)
	address := relayaddr.Format(pairRelay, id)
	registerProxy(t, relays, pairRelay, id, addr)

	expect := []pairing.Fingerprint{linktest.NewFakePeers(t).Fingerprint()}
	runCalled := false
	err := dialer.PairDial(context.Background(), address, expect, func(pairing.PairConn) error {
		runCalled = true
		return nil
	})
	var mismatch *pairing.EndpointMismatchError
	if !errors.As(err, &mismatch) {
		t.Fatalf("PairDial error = %v, want *pairing.EndpointMismatchError", err)
	}
	if mismatch.Presented != fpAcceptor || mismatch.Relay != pairRelay {
		t.Fatalf("mismatch = %+v, want presented %s and relay %q", mismatch, fpAcceptor, pairRelay)
	}
	if errors.Is(err, pairing.ErrDialFailed) {
		t.Fatalf("mismatch error wrapped pairing.ErrDialFailed")
	}
	if runCalled {
		t.Fatal("PairDial called run after a mismatched endpoint")
	}
	if got := relays.UsableCount(pairRelay); got != 0 {
		t.Fatalf("Usable asked %d times, want 0", got)
	}
}

// TestPairDialThroughRelayWrongEndpoint checks REQ-relay-003: the relay joins
// the dial to another endpoint, which is a mismatch with the relay set and gets
// no client certificate.
func TestPairDialThroughRelayWrongEndpoint(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	dialer := newAcceptTestLink(t, "b", relays)
	fpTarget := linktest.NewFakePeers(t).Fingerprint()
	id := relayIDFor(t, pairRelay, fpTarget)
	address := relayaddr.Format(pairRelay, id)

	recorder := &relayTLSRecorder{id: linktest.NewIdentity(t)}
	relays.Register(pairRelay, id, func(c net.Conn) {
		recorder.serve(newBufferedWriteConn(c))
	})

	runCalled := false
	err := dialer.PairDial(context.Background(), address, nil, func(pairing.PairConn) error {
		runCalled = true
		return nil
	})
	var mismatch *pairing.EndpointMismatchError
	if !errors.As(err, &mismatch) {
		t.Fatalf("PairDial error = %v, want *pairing.EndpointMismatchError", err)
	}
	if mismatch.Presented != recorder.id.Fingerprint || mismatch.Relay != pairRelay {
		t.Fatalf("mismatch = %+v, want the impostor and relay %q", mismatch, pairRelay)
	}
	if errors.Is(err, pairing.ErrDialFailed) {
		t.Fatalf("mismatch error wrapped pairing.ErrDialFailed")
	}
	if runCalled {
		t.Fatal("PairDial called run after a mismatched endpoint")
	}
	waitFor(t, func() bool { return recorder.finished.Load() >= 1 })
	if got := recorder.clientCerts.Load(); got != 0 {
		t.Fatalf("impostor saw %d client certificates, want 0", got)
	}
}

// TestPairDialThroughRelayDialError checks that a relay client error is wrapped
// with pairing.ErrDialFailed but stays reachable through errors.As, and that the
// call does not retry.
func TestPairDialThroughRelayDialError(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	dialer := newAcceptTestLink(t, "b", relays)
	fpTarget := linktest.NewFakePeers(t).Fingerprint()
	id := relayIDFor(t, pairRelay, fpTarget)
	address := relayaddr.Format(pairRelay, id)

	want := &relayclient.Error{Reason: relayclient.KeyRejected, Relay: pairRelay}
	relays.SetDialError(pairRelay, want)

	runCalled := false
	err := dialer.PairDial(context.Background(), address, nil, func(pairing.PairConn) error {
		runCalled = true
		return nil
	})
	if !errors.Is(err, pairing.ErrDialFailed) {
		t.Fatalf("PairDial error = %v, want pairing.ErrDialFailed", err)
	}
	var relayErr *relayclient.Error
	if !errors.As(err, &relayErr) || relayErr != want {
		t.Fatalf("PairDial error = %v, want the *relayclient.Error unchanged", err)
	}
	if runCalled {
		t.Fatal("PairDial called run after a relay dial error")
	}
	if got := relays.DialCount(pairRelay); got != 1 {
		t.Fatalf("relay dialed %d times, want 1", got)
	}
}

// TestPairDialRejectsUnreachableRelayAddress checks that an unconfigured relay
// client and an unparseable relay address fail without connecting, wrapped with
// pairing.ErrDialFailed.
func TestPairDialRejectsUnreachableRelayAddress(t *testing.T) {
	fpTarget := linktest.NewFakePeers(t).Fingerprint()
	valid := relayaddr.Format(pairRelay, relayIDFor(t, pairRelay, fpTarget))

	t.Run("no relay client", func(t *testing.T) {
		dialer := newAcceptTestLink(t, "b", nil)
		err := dialer.PairDial(context.Background(), valid, nil, func(pairing.PairConn) error {
			t.Error("run called without a relay client")
			return nil
		})
		if !errors.Is(err, pairing.ErrDialFailed) {
			t.Fatalf("PairDial error = %v, want pairing.ErrDialFailed", err)
		}
		if want := "no relay client is available to dial " + valid; !strings.Contains(err.Error(), want) {
			t.Fatalf("PairDial error = %q, want it to contain %q", err, want)
		}
	})

	t.Run("unparseable relay address", func(t *testing.T) {
		relays := relaylinktest.NewFakeRelays()
		dialer := newAcceptTestLink(t, "b", relays)
		err := dialer.PairDial(context.Background(), "relay://r1.example:17444/short", nil, func(pairing.PairConn) error {
			t.Error("run called for an unparseable relay address")
			return nil
		})
		if !errors.Is(err, pairing.ErrDialFailed) {
			t.Fatalf("PairDial error = %v, want pairing.ErrDialFailed", err)
		}
		if got := relays.TotalDials(); got != 0 {
			t.Fatalf("relay dialed %d times in total, want 0", got)
		}
	})
}

const relayedLinkRelay = "r1.example:17444"

// relayedLinkPair joins two Links that never listen on TCP through one fake
// relay, pairing them with PairDial.
type relayedLinkPair struct {
	dialer   *acceptTestLink
	acceptor *acceptTestLink

	fpDialer   Fingerprint
	fpAcceptor Fingerprint

	mu    sync.Mutex
	conns []net.Conn
}

func newRelayedLinkPair(t *testing.T) *relayedLinkPair {
	t.Helper()
	relays := relaylinktest.NewFakeRelays()
	dialer := newAcceptTestLink(t, "b", relays)
	acceptor := newAcceptTestLink(t, "a", relays)
	acceptor.peers.SetAccept(linktest.FakePairAccept(acceptor.peers, "dialer"))
	acceptor.Start()
	dialer.Start()

	p := &relayedLinkPair{
		dialer:     dialer,
		acceptor:   acceptor,
		fpDialer:   dialer.peers.Fingerprint(),
		fpAcceptor: acceptor.peers.Fingerprint(),
	}
	id := relayIDFor(t, relayedLinkRelay, p.fpAcceptor)
	relays.Register(relayedLinkRelay, id, func(c net.Conn) {
		p.mu.Lock()
		p.conns = append(p.conns, c)
		p.mu.Unlock()
		acceptor.AcceptRelayed(c, relayclient.PurposeLink)
	})

	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	address := relayaddr.Format(relayedLinkRelay, id)
	if err := dialer.PairDial(ctx, address, nil, linktest.FakePairRun(dialer.peers, "acceptor")); err != nil {
		t.Fatalf("PairDial through the relay: %v", err)
	}
	p.waitEstablished(t)
	return p
}

func (p *relayedLinkPair) waitEstablished(t *testing.T) {
	t.Helper()
	waitFor(t, func() bool {
		return p.dialer.State(p.fpAcceptor).Phase == PhaseEstablished &&
			p.acceptor.State(p.fpDialer).Phase == PhaseEstablished
	})
}

func (p *relayedLinkPair) requireVia(t *testing.T) {
	t.Helper()
	if got := p.dialer.State(p.fpAcceptor).Via; got != relayedLinkRelay {
		t.Fatalf("dialer Via = %q, want %q", got, relayedLinkRelay)
	}
	if got := p.acceptor.State(p.fpDialer).Via; got != relayedLinkRelay {
		t.Fatalf("acceptor Via = %q, want %q", got, relayedLinkRelay)
	}
}

func (p *relayedLinkPair) closeFirstConn() {
	p.mu.Lock()
	c := p.conns[0]
	p.mu.Unlock()
	_ = c.Close()
}

func (p *relayedLinkPair) connCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.conns)
}

// TestRelayedLinkEstablishes checks that pairing through the relay establishes
// the link with Via the relay on both sides and no relay failure recorded.
func TestRelayedLinkEstablishes(t *testing.T) {
	p := newRelayedLinkPair(t)
	p.requireVia(t)

	if got := p.dialer.State(p.fpAcceptor).LastRelayFailure; got != (RelayFailure{}) {
		t.Fatalf("dialer LastRelayFailure = %+v, want none", got)
	}
}

// TestRelayedLinkReEstablishes checks that the dialer re-establishes a relayed
// link after it goes down, with no user action, and that the acceptor audits
// link_up and link_down.
func TestRelayedLinkReEstablishes(t *testing.T) {
	p := newRelayedLinkPair(t)
	if ev := p.acceptor.settings.WaitEvent(t, config.EventLinkUp); ev.Peer == nil || ev.Peer.Fingerprint != p.fpDialer {
		t.Fatalf("first link_up peer = %+v, want the dialer", ev.Peer)
	}

	p.closeFirstConn()
	if ev := p.acceptor.settings.WaitEvent(t, config.EventLinkDown); ev.Peer == nil || ev.Peer.Fingerprint != p.fpDialer {
		t.Fatalf("link_down peer = %+v, want the dialer", ev.Peer)
	}
	// The first wait after the interruption is only the offset, zero in this
	// harness, so the dialer redials at once.
	p.waitEstablished(t)
	p.requireVia(t)

	if got := p.dialer.State(p.fpAcceptor).LastRelayFailure; got != (RelayFailure{}) {
		t.Fatalf("LastRelayFailure after re-establishment = %+v, want none", got)
	}
	if got := p.connCount(); got < 2 {
		t.Fatalf("relay joined %d connections, want at least 2", got)
	}
	waitFor(t, func() bool { return eventCount(p.acceptor.settings, config.EventLinkUp) >= 2 })
}

func eventCount(s *linktest.FakeSettings, kind config.EventKind) int {
	n := 0
	for _, e := range s.Events() {
		if e.Event == kind {
			n++
		}
	}
	return n
}

// TestRelayedLinkFramesInOrder checks that frames sent each way arrive in order
// over the relayed link.
func TestRelayedLinkFramesInOrder(t *testing.T) {
	p := newRelayedLinkPair(t)

	const (
		toAcceptor FrameKind = 300
		toDialer   FrameKind = 301
	)
	acceptorGot := make(chan string, 3)
	dialerGot := make(chan string, 3)
	p.acceptor.HandleState(toAcceptor, func(_ Fingerprint, f Frame) {
		acceptorGot <- string(f.Payload)
	})
	p.dialer.HandleState(toDialer, func(_ Fingerprint, f Frame) {
		dialerGot <- string(f.Payload)
	})

	for i := 0; i < 3; i++ {
		if err := p.dialer.Send(p.fpAcceptor, Frame{Kind: toAcceptor, Payload: []byte(fmt.Sprintf("d%d", i))}); err != nil {
			t.Fatalf("dialer Send %d: %v", i, err)
		}
		if err := p.acceptor.Send(p.fpDialer, Frame{Kind: toDialer, Payload: []byte(fmt.Sprintf("a%d", i))}); err != nil {
			t.Fatalf("acceptor Send %d: %v", i, err)
		}
	}

	assertOrdered(t, acceptorGot, []string{"d0", "d1", "d2"})
	assertOrdered(t, dialerGot, []string{"a0", "a1", "a2"})
}

func assertOrdered(t *testing.T, got <-chan string, want []string) {
	t.Helper()
	for _, w := range want {
		select {
		case g := <-got:
			if g != w {
				t.Fatalf("received %q, want %q", g, w)
			}
		case <-time.After(eventTimeout):
			t.Fatalf("timed out waiting for %q", w)
		}
	}
}
