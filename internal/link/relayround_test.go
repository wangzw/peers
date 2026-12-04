package link

import (
	"crypto/tls"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/relayaddr"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/internal/testkit/linktest"
	"github.com/wangzw/peers/internal/testkit/relaylinktest"
)

const (
	roundRelayOne     = "r1.example:17444"
	roundRelayTwo     = "r2.example:17444"
	roundRelayThree   = "r3.example:17444"
	roundRelayFour    = "r4.example:17444"
	roundRendezvousID = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
)

// newListeningAcceptor returns an accepting Link with its TCP listener and the
// listener's address.
func newListeningAcceptor(t *testing.T, alias string) (*acceptTestLink, string) {
	t.Helper()
	acceptor := newAcceptTestLink(t, alias, nil)
	acceptor.Start()
	if err := acceptor.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("Listen: %v", err)
	}
	return acceptor, acceptor.Addr().String()
}

// failingDirectAddr returns a TCP address that accepts and immediately closes,
// so a TLS dial to it fails.
func failingDirectAddr(t *testing.T) string {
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
			_ = c.Close()
		}
	}()
	return ln.Addr().String()
}

// relayIDFor returns the rendezvous id of peer fp at relay.
func relayIDFor(t *testing.T, relay string, fp Fingerprint) string {
	t.Helper()
	id, err := relayaddr.ID(relay, fp)
	if err != nil {
		t.Fatalf("relayaddr.ID: %v", err)
	}
	return id
}

// relayCandidateFor returns the relay address of peer fp at relay.
func relayCandidateFor(t *testing.T, relay string, fp Fingerprint) string {
	t.Helper()
	return relayaddr.Format(relay, relayIDFor(t, relay, fp))
}

// registerProxy makes the relay join a dial to a TCP listener at target.
func registerProxy(t *testing.T, relays *relaylinktest.FakeRelays, relay, id, target string) {
	t.Helper()
	relays.Register(relay, id, func(c net.Conn) {
		upstream, err := net.Dial("tcp", target)
		if err != nil {
			_ = c.Close()
			return
		}
		go func() {
			_, _ = io.Copy(upstream, c)
			_ = upstream.Close()
		}()
		_, _ = io.Copy(c, upstream)
		_ = c.Close()
	})
}

func waitEstablished(t *testing.T, l *Link, peer Fingerprint) LinkState {
	t.Helper()
	var st LinkState
	waitFor(t, func() bool {
		st = l.State(peer)
		return st.Phase == PhaseEstablished
	})
	return st
}

func waitBackoff(t *testing.T, l *Link, peer Fingerprint, clock *linktest.FakeClock, want time.Duration) LinkState {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	var st LinkState
	for {
		st = l.State(peer)
		if st.Phase == PhaseBackoff && st.NextDial.Sub(clock.Now()) == want {
			return st
		}
		if time.Now().After(deadline) {
			t.Fatalf("backoff of %v not reached; state = %+v, now = %v", want, st, clock.Now())
		}
		time.Sleep(time.Millisecond)
	}
}

// TestDialRoundPrefersDirect checks REQ-relay-014: a reachable direct candidate
// is used without dialing the relay.
func TestDialRoundPrefersDirect(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	dialer := newAcceptTestLink(t, "b", relays)
	acceptor, addr := newListeningAcceptor(t, "a")
	acceptor.peers.Add(dialer.peers.Fingerprint(), pairing.RoleAcceptor, "b")

	fpAcceptor := acceptor.peers.Fingerprint()
	candidate := relayCandidateFor(t, roundRelayOne, fpAcceptor)
	registerProxy(t, relays, roundRelayOne, relayIDFor(t, roundRelayOne, fpAcceptor), addr)
	// The relay candidate comes first in pairing's order, so an implementation
	// that keeps relay candidates where pairing put them dials the relay.
	dialer.peers.Add(fpAcceptor, pairing.RoleDialer, "a", candidate, addr)
	dialer.Start()

	st := waitEstablished(t, dialer.Link, fpAcceptor)
	if st.Via != "" {
		t.Fatalf("Via = %q, want empty for a direct link", st.Via)
	}
	if got := relays.DialCount(roundRelayOne); got != 0 {
		t.Fatalf("relay dialed %d times, want 0", got)
	}
}

// TestDialRoundEstablishesThroughRelay checks REQ-relay-014: with every direct
// candidate failing, the link is established through the relay.
func TestDialRoundEstablishesThroughRelay(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	dialer := newAcceptTestLink(t, "b", relays)
	acceptor, addr := newListeningAcceptor(t, "a")
	acceptor.peers.Add(dialer.peers.Fingerprint(), pairing.RoleAcceptor, "b")

	fpAcceptor := acceptor.peers.Fingerprint()
	candidate := relayCandidateFor(t, roundRelayOne, fpAcceptor)
	registerProxy(t, relays, roundRelayOne, relayIDFor(t, roundRelayOne, fpAcceptor), addr)
	dialer.peers.Add(fpAcceptor, pairing.RoleDialer, "a", failingDirectAddr(t), candidate)
	dialer.Start()

	st := waitEstablished(t, dialer.Link, fpAcceptor)
	if st.Via != roundRelayOne {
		t.Fatalf("Via = %q, want %q", st.Via, roundRelayOne)
	}
	obs := dialer.peers.Observed(fpAcceptor)
	if len(obs.Connected) == 0 || obs.Connected[len(obs.Connected)-1] != candidate {
		t.Fatalf("ObserveConnected = %v, want the relay candidate last", obs.Connected)
	}
}

// observeGatePeers wraps FakePeers so its first ObserveConnected call announces
// itself and waits for the test to release it.
type observeGatePeers struct {
	*linktest.FakePeers
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (p *observeGatePeers) ObserveConnected(fp Fingerprint, address string) {
	p.once.Do(func() {
		close(p.entered)
		<-p.release
	})
	p.FakePeers.ObserveConnected(fp, address)
}

// TestDialRoundRecordsConnectedBeforeEstablished checks that an onUp
// subscriber cannot see the link established before the connection's address is
// recorded: the recording call is held, and an up notification that arrives
// meanwhile means the established state was published first.
func TestDialRoundRecordsConnectedBeforeEstablished(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	dialer := newAcceptTestLink(t, "b", relays)
	acceptor, addr := newListeningAcceptor(t, "a")
	acceptor.peers.Add(dialer.peers.Fingerprint(), pairing.RoleAcceptor, "b")

	fpAcceptor := acceptor.peers.Fingerprint()
	candidate := relayCandidateFor(t, roundRelayOne, fpAcceptor)
	registerProxy(t, relays, roundRelayOne, relayIDFor(t, roundRelayOne, fpAcceptor), addr)
	dialer.peers.Add(fpAcceptor, pairing.RoleDialer, "a", failingDirectAddr(t), candidate)

	gate := &observeGatePeers{
		FakePeers: dialer.peers,
		entered:   make(chan struct{}),
		release:   make(chan struct{}),
	}
	var releaseGate sync.Once
	release := func() { releaseGate.Do(func() { close(gate.release) }) }
	// Release the gate even when the test fails before its success-path close:
	// the dialing goroutine would otherwise stay blocked in ObserveConnected and
	// the link's Close would wait for it until the package timeout.
	t.Cleanup(release)
	dialer.Link.peers = gate
	up := make(chan struct{}, 1)
	dialer.Subscribe(func(Fingerprint, []byte) {
		select {
		case up <- struct{}{}:
		default:
		}
	}, func(Fingerprint) {})
	dialer.Start()

	select {
	case <-gate.entered:
	case <-time.After(eventTimeout):
		t.Fatal("the link never recorded a connected address")
	}
	select {
	case <-up:
		t.Fatalf("onUp ran before ObserveConnected returned; connected = %v", dialer.peers.Observed(fpAcceptor).Connected)
	case <-time.After(time.Second):
	}
	release()

	st := waitEstablished(t, dialer.Link, fpAcceptor)
	if st.Via != roundRelayOne {
		t.Fatalf("Via = %q, want %q", st.Via, roundRelayOne)
	}
	if obs := dialer.peers.Observed(fpAcceptor); len(obs.Connected) == 0 || obs.Connected[len(obs.Connected)-1] != candidate {
		t.Fatalf("ObserveConnected = %v, want the relay candidate last", obs.Connected)
	}
}

// TestDialRoundSkipsRelayCandidate checks REQ-relay-056, -034 and -053: an
// unusable relay, a missing relay client and an unparseable relay address are
// never dialed and leave LastRelayFailure unchanged.
func TestDialRoundSkipsRelayCandidate(t *testing.T) {
	fpPeer := linktest.NewFakePeers(t).Fingerprint()
	valid := relayaddr.Format(roundRelayOne, roundRendezvousID)
	invalid := "relay://r1.example:17444/short"

	t.Run("unusable relay", func(t *testing.T) {
		relays := relaylinktest.NewFakeRelays()
		relays.SetUsable(roundRelayOne, false)
		dialer := newAcceptTestLink(t, "b", relays)
		dialer.peers.Add(fpPeer, pairing.RoleDialer, "a", valid)
		dialer.Start()

		st := waitBackoff(t, dialer.Link, fpPeer, dialer.clock, time.Second)
		if st.LastFailure != FailUnreachable {
			t.Fatalf("LastFailure = %v, want unreachable", st.LastFailure)
		}
		if st.LastRelayFailure != (RelayFailure{}) {
			t.Fatalf("LastRelayFailure = %+v, want none", st.LastRelayFailure)
		}
		if got := relays.DialCount(roundRelayOne); got != 0 {
			t.Fatalf("relay dialed %d times, want 0", got)
		}
		if got := relays.UsableCount(roundRelayOne); got != 1 {
			t.Fatalf("Usable asked %d times, want 1", got)
		}
	})

	t.Run("no relay client", func(t *testing.T) {
		dialer := newAcceptTestLink(t, "b", nil)
		dialer.peers.Add(fpPeer, pairing.RoleDialer, "a", valid)
		dialer.Start()

		st := waitBackoff(t, dialer.Link, fpPeer, dialer.clock, time.Second)
		if st.LastRelayFailure != (RelayFailure{}) {
			t.Fatalf("LastRelayFailure = %+v, want none", st.LastRelayFailure)
		}
	})

	t.Run("unparseable relay address", func(t *testing.T) {
		relays := relaylinktest.NewFakeRelays()
		dialer := newAcceptTestLink(t, "b", relays)
		dialer.peers.Add(fpPeer, pairing.RoleDialer, "a", invalid)
		dialer.Start()

		st := waitBackoff(t, dialer.Link, fpPeer, dialer.clock, time.Second)
		if st.LastRelayFailure != (RelayFailure{}) {
			t.Fatalf("LastRelayFailure = %+v, want none", st.LastRelayFailure)
		}
		if got := relays.TotalDials(); got != 0 {
			t.Fatalf("relay dialed %d times in total, want 0", got)
		}
		if got := relays.UsableCount(roundRelayOne); got != 0 {
			t.Fatalf("Usable asked %d times, want 0", got)
		}
	})

	t.Run("skipped relay keeps the previous failure", func(t *testing.T) {
		relays := relaylinktest.NewFakeRelays()
		dialer := newAcceptTestLink(t, "b", relays)
		relays.SetDialError(roundRelayOne, &relayclient.Error{Reason: relayclient.UserLimit, Relay: roundRelayOne})
		relays.SetUsable(roundRelayTwo, false)
		dialer.peers.Add(fpPeer, pairing.RoleDialer, "a",
			relayCandidateFor(t, roundRelayOne, fpPeer),
			relayCandidateFor(t, roundRelayTwo, fpPeer))
		dialer.Start()

		st := waitBackoff(t, dialer.Link, fpPeer, dialer.clock, time.Second)
		want := RelayFailure{Reason: RelayFailUserLimit, Relay: roundRelayOne}
		if st.LastRelayFailure != want {
			t.Fatalf("LastRelayFailure = %+v, want the r1 outcome %+v", st.LastRelayFailure, want)
		}
		if got := relays.DialCount(roundRelayTwo); got != 0 {
			t.Fatalf("unusable relay dialed %d times, want 0", got)
		}
	})
}

// TestDialRoundWrongEndpoint checks REQ-relay-004: a relay that joins the dial
// to another endpoint is recorded as a wrong endpoint and receives no client
// certificate.
func TestDialRoundWrongEndpoint(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	dialer := newAcceptTestLink(t, "b", relays)
	fpPeer := linktest.NewFakePeers(t).Fingerprint()

	recorder := &relayTLSRecorder{id: linktest.NewIdentity(t)}
	relays.Register(roundRelayOne, relayIDFor(t, roundRelayOne, fpPeer), func(c net.Conn) {
		recorder.serve(newBufferedWriteConn(c))
	})
	dialer.peers.Add(fpPeer, pairing.RoleDialer, "a", relayCandidateFor(t, roundRelayOne, fpPeer))
	dialer.Start()

	st := waitBackoff(t, dialer.Link, fpPeer, dialer.clock, time.Second)
	if st.LastFailure != FailUnreachable {
		t.Fatalf("LastFailure = %v, want unreachable", st.LastFailure)
	}
	want := RelayFailure{Reason: RelayFailWrongEndpoint, Relay: roundRelayOne}
	if st.LastRelayFailure != want {
		t.Fatalf("LastRelayFailure = %+v, want %+v", st.LastRelayFailure, want)
	}
	waitFor(t, func() bool { return recorder.finished.Load() >= 1 })
	if got := recorder.clientCerts.Load(); got != 0 {
		t.Fatalf("impostor saw %d client certificates, want 0", got)
	}
}

// TestDialRoundBackoffGrowsAndRecovers checks REQ-relay-037 and -052: failed
// relay attempts grow the backoff from reconnect_min to reconnect_max, and once
// the relay joins the real peer the link is established with only the clock
// advancing.
func TestDialRoundBackoffGrowsAndRecovers(t *testing.T) {
	t.Run("wrong endpoint", func(t *testing.T) {
		relays := relaylinktest.NewFakeRelays()
		dialer := newAcceptTestLink(t, "b", relays)
		dialer.settings.SetReconnect(time.Second, 4*time.Second)
		acceptor, addr := newListeningAcceptor(t, "a")
		acceptor.peers.Add(dialer.peers.Fingerprint(), pairing.RoleAcceptor, "b")

		fpAcceptor := acceptor.peers.Fingerprint()
		id := relayIDFor(t, roundRelayOne, fpAcceptor)
		recorder := &relayTLSRecorder{id: linktest.NewIdentity(t)}
		relays.Register(roundRelayOne, id, func(c net.Conn) {
			recorder.serve(newBufferedWriteConn(c))
		})
		dialer.peers.Add(fpAcceptor, pairing.RoleDialer, "a", relayCandidateFor(t, roundRelayOne, fpAcceptor))
		dialer.Start()

		for _, want := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second} {
			st := waitBackoff(t, dialer.Link, fpAcceptor, dialer.clock, want)
			if st.LastRelayFailure.Reason != RelayFailWrongEndpoint {
				t.Fatalf("LastRelayFailure = %+v, want wrong endpoint", st.LastRelayFailure)
			}
			dialer.clock.Advance(want)
		}

		// Wait for the fourth round's backoff before replacing the relay: the
		// round it started after the third advance may still be trying the
		// impostor.
		if st := waitBackoff(t, dialer.Link, fpAcceptor, dialer.clock, 4*time.Second); st.LastRelayFailure.Reason != RelayFailWrongEndpoint {
			t.Fatalf("LastRelayFailure = %+v, want wrong endpoint", st.LastRelayFailure)
		}
		registerProxy(t, relays, roundRelayOne, id, addr)
		dialer.clock.Advance(4 * time.Second)

		st := waitEstablished(t, dialer.Link, fpAcceptor)
		if st.Via != roundRelayOne {
			t.Fatalf("Via = %q, want %q", st.Via, roundRelayOne)
		}
		if st.LastRelayFailure != (RelayFailure{}) {
			t.Fatalf("LastRelayFailure = %+v, want none after establishment", st.LastRelayFailure)
		}
	})

	t.Run("user limit", func(t *testing.T) {
		relays := relaylinktest.NewFakeRelays()
		dialer := newAcceptTestLink(t, "b", relays)
		dialer.settings.SetReconnect(time.Second, 4*time.Second)
		acceptor, addr := newListeningAcceptor(t, "a")
		acceptor.peers.Add(dialer.peers.Fingerprint(), pairing.RoleAcceptor, "b")

		fpAcceptor := acceptor.peers.Fingerprint()
		id := relayIDFor(t, roundRelayOne, fpAcceptor)
		registerProxy(t, relays, roundRelayOne, id, addr)
		relays.SetDialError(roundRelayOne, &relayclient.Error{Reason: relayclient.UserLimit, Relay: roundRelayOne})
		dialer.peers.Add(fpAcceptor, pairing.RoleDialer, "a", relayCandidateFor(t, roundRelayOne, fpAcceptor))
		dialer.Start()

		for _, want := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second} {
			st := waitBackoff(t, dialer.Link, fpAcceptor, dialer.clock, want)
			if st.LastRelayFailure.Reason != RelayFailUserLimit {
				t.Fatalf("LastRelayFailure = %+v, want user limit", st.LastRelayFailure)
			}
			dialer.clock.Advance(want)
		}

		// Wait for the fourth round's backoff before clearing the error: the
		// round it started after the third advance may still be dialing.
		if st := waitBackoff(t, dialer.Link, fpAcceptor, dialer.clock, 4*time.Second); st.LastRelayFailure.Reason != RelayFailUserLimit {
			t.Fatalf("LastRelayFailure = %+v, want user limit", st.LastRelayFailure)
		}
		relays.SetDialError(roundRelayOne, nil)
		dialer.clock.Advance(4 * time.Second)

		st := waitEstablished(t, dialer.Link, fpAcceptor)
		if st.Via != roundRelayOne {
			t.Fatalf("Via = %q, want %q", st.Via, roundRelayOne)
		}
		if st.LastRelayFailure != (RelayFailure{}) {
			t.Fatalf("LastRelayFailure = %+v, want none after establishment", st.LastRelayFailure)
		}
	})
}

// TestDialRoundRelayFailureReasons checks CannotJoin, TargetNotRegistered and an
// inner handshake failure, and that a later passed attempt through another
// relay resets the outcome.
func TestDialRoundRelayFailureReasons(t *testing.T) {
	t.Run("cannot join", func(t *testing.T) {
		relays := relaylinktest.NewFakeRelays()
		dialer := newAcceptTestLink(t, "b", relays)
		fpPeer := linktest.NewFakePeers(t).Fingerprint()
		relays.SetDialError(roundRelayOne, &relayclient.Error{Reason: relayclient.CannotJoin, Relay: roundRelayOne})
		dialer.peers.Add(fpPeer, pairing.RoleDialer, "a", relayCandidateFor(t, roundRelayOne, fpPeer))
		dialer.Start()

		st := waitBackoff(t, dialer.Link, fpPeer, dialer.clock, time.Second)
		want := RelayFailure{Reason: RelayFailCannotJoin, Relay: roundRelayOne}
		if st.LastRelayFailure != want {
			t.Fatalf("LastRelayFailure = %+v, want %+v", st.LastRelayFailure, want)
		}
	})

	t.Run("target not registered", func(t *testing.T) {
		relays := relaylinktest.NewFakeRelays()
		dialer := newAcceptTestLink(t, "b", relays)
		fpPeer := linktest.NewFakePeers(t).Fingerprint()
		dialer.peers.Add(fpPeer, pairing.RoleDialer, "a", relayCandidateFor(t, roundRelayOne, fpPeer))
		dialer.Start()

		st := waitBackoff(t, dialer.Link, fpPeer, dialer.clock, time.Second)
		if st.LastRelayFailure != (RelayFailure{}) {
			t.Fatalf("LastRelayFailure = %+v, want none", st.LastRelayFailure)
		}
	})

	t.Run("inner handshake failure", func(t *testing.T) {
		relays := relaylinktest.NewFakeRelays()
		dialer := newAcceptTestLink(t, "b", relays)
		fpPeer := linktest.NewFakePeers(t).Fingerprint()
		relays.Register(roundRelayOne, relayIDFor(t, roundRelayOne, fpPeer), func(c net.Conn) {
			_ = c.Close()
		})
		dialer.peers.Add(fpPeer, pairing.RoleDialer, "a", relayCandidateFor(t, roundRelayOne, fpPeer))
		dialer.Start()

		st := waitBackoff(t, dialer.Link, fpPeer, dialer.clock, time.Second)
		if st.LastRelayFailure != (RelayFailure{}) {
			t.Fatalf("LastRelayFailure = %+v, want none", st.LastRelayFailure)
		}
	})

	t.Run("a passed relay handshake then a failed Hello resets the outcome", func(t *testing.T) {
		relays := relaylinktest.NewFakeRelays()
		dialer := newAcceptTestLink(t, "b", relays)
		peer := linktest.NewIdentity(t)
		fpPeer := peer.Fingerprint

		relays.SetDialError(roundRelayOne, &relayclient.Error{Reason: relayclient.CannotJoin, Relay: roundRelayOne})
		relays.Register(roundRelayTwo, relayIDFor(t, roundRelayTwo, fpPeer), func(c net.Conn) {
			srv := tls.Server(newBufferedWriteConn(c), peer.TLSConfig())
			_ = srv.Handshake()
			_ = srv.Close()
		})
		dialer.peers.Add(fpPeer, pairing.RoleDialer, "a",
			relayCandidateFor(t, roundRelayOne, fpPeer),
			relayCandidateFor(t, roundRelayTwo, fpPeer))
		dialer.Start()

		st := waitBackoff(t, dialer.Link, fpPeer, dialer.clock, time.Second)
		if st.LastRelayFailure != (RelayFailure{}) {
			t.Fatalf("LastRelayFailure = %+v, want none after the passed handshake", st.LastRelayFailure)
		}
		if got := relays.DialCount(roundRelayTwo); got != 1 {
			t.Fatalf("r2 dialed %d times, want 1", got)
		}
	})

	t.Run("later passed attempt resets the outcome", func(t *testing.T) {
		relays := relaylinktest.NewFakeRelays()
		dialer := newAcceptTestLink(t, "b", relays)
		acceptor, addr := newListeningAcceptor(t, "a")
		acceptor.peers.Add(dialer.peers.Fingerprint(), pairing.RoleAcceptor, "b")

		fpAcceptor := acceptor.peers.Fingerprint()
		relays.SetDialError(roundRelayOne, &relayclient.Error{Reason: relayclient.CannotJoin, Relay: roundRelayOne})
		registerProxy(t, relays, roundRelayTwo, relayIDFor(t, roundRelayTwo, fpAcceptor), addr)
		dialer.peers.Add(fpAcceptor, pairing.RoleDialer, "a",
			relayCandidateFor(t, roundRelayOne, fpAcceptor),
			relayCandidateFor(t, roundRelayTwo, fpAcceptor))
		dialer.Start()

		st := waitEstablished(t, dialer.Link, fpAcceptor)
		if st.Via != roundRelayTwo {
			t.Fatalf("Via = %q, want %q", st.Via, roundRelayTwo)
		}
		if st.LastRelayFailure != (RelayFailure{}) {
			t.Fatalf("LastRelayFailure = %+v, want none after establishment", st.LastRelayFailure)
		}
	})
}

// TestDialRoundTriesEveryRelayCandidate checks REQ-broker-pairing-045: every
// direct candidate fails, the first three relays fail, and the fourth
// establishes the link.
func TestDialRoundTriesEveryRelayCandidate(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	dialer := newAcceptTestLink(t, "b", relays)
	acceptor, addr := newListeningAcceptor(t, "a")
	acceptor.peers.Add(dialer.peers.Fingerprint(), pairing.RoleAcceptor, "b")

	fpAcceptor := acceptor.peers.Fingerprint()
	candidates := make([]string, 0, 12)
	for i := 0; i < 8; i++ {
		candidates = append(candidates, failingDirectAddr(t))
	}
	for _, relay := range []string{roundRelayOne, roundRelayTwo, roundRelayThree} {
		relays.SetDialError(relay, &relayclient.Error{Reason: relayclient.UserLimit, Relay: relay})
		candidates = append(candidates, relayCandidateFor(t, relay, fpAcceptor))
	}
	relayFour := relayCandidateFor(t, roundRelayFour, fpAcceptor)
	registerProxy(t, relays, roundRelayFour, relayIDFor(t, roundRelayFour, fpAcceptor), addr)
	candidates = append(candidates, relayFour)
	dialer.peers.Add(fpAcceptor, pairing.RoleDialer, "a", candidates...)
	dialer.Start()

	st := waitEstablished(t, dialer.Link, fpAcceptor)
	if st.Via != roundRelayFour {
		t.Fatalf("Via = %q, want %q", st.Via, roundRelayFour)
	}
	for _, relay := range []string{roundRelayOne, roundRelayTwo, roundRelayThree} {
		if got := relays.DialCount(relay); got != 1 {
			t.Fatalf("%s dialed %d times, want 1", relay, got)
		}
	}
	if got := relays.DialCount(roundRelayFour); got != 1 {
		t.Fatalf("%s dialed %d times, want 1", roundRelayFour, got)
	}
}
