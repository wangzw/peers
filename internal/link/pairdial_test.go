package link

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/link/linkpb"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/pairing/pairingpb"
	"github.com/wangzw/peers/internal/testkit/linktest"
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
