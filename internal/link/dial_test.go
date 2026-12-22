package link

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"net"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/link/linkpb"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/internal/testkit/linktest"
	"github.com/wangzw/peers/internal/testkit/relaylinktest"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

// unreachableAddr is intercepted by dialContext and fails the dial, so a test
// that needs a failed dial does not depend on a port staying free.
const unreachableAddr = "127.0.0.1:1"

type dialEvent struct {
	up   bool
	peer Fingerprint
	salt []byte
}

type dialHarness struct {
	l        *Link
	peers    *linktest.FakePeers
	settings *linktest.FakeSettings
	clock    *linktest.FakeClock

	mu     sync.Mutex
	events []dialEvent
	dialed []string
}

func newDialHarness(t *testing.T) *dialHarness {
	t.Helper()
	return newDialHarnessWithClock(t, nil)
}

func newDialHarnessWithClock(t *testing.T, wrap func(*linktest.FakeClock) Clock) *dialHarness {
	t.Helper()
	peers := linktest.NewFakePeers(t)
	settings := linktest.NewFakeSettings("self")
	clock := linktest.NewFakeClock(time.Unix(1_700_000_000, 0))
	var linkClock Clock = clock
	if wrap != nil {
		linkClock = wrap(clock)
	}
	h := &dialHarness{peers: peers, settings: settings, clock: clock}
	l, err := New(Options{
		Peers:    peers,
		Settings: settings,
		Clock:    linkClock,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	h.l = l
	l.dialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		if address == unreachableAddr {
			return nil, &net.OpError{Op: "dial", Net: network, Err: errors.New("connection refused")}
		}
		return (&net.Dialer{}).DialContext(ctx, network, address)
	}
	l.Subscribe(h.onUp, h.onDown)

	t.Cleanup(l.notifier.stop)
	t.Cleanup(func() {
		for _, peer := range peers.Peers() {
			l.Drop(peer.Fingerprint)
		}
	})
	return h
}

func (h *dialHarness) onUp(peer Fingerprint, salt []byte) {
	h.mu.Lock()
	h.events = append(h.events, dialEvent{up: true, peer: peer, salt: append([]byte(nil), salt...)})
	h.mu.Unlock()
}

func (h *dialHarness) onDown(peer Fingerprint) {
	h.mu.Lock()
	h.events = append(h.events, dialEvent{peer: peer})
	h.mu.Unlock()
}

func (h *dialHarness) recordDial(address string) {
	h.mu.Lock()
	h.dialed = append(h.dialed, address)
	h.mu.Unlock()
}

func (h *dialHarness) start() {
	SetTestKnobs(h.l, TestKnobs{OnDial: h.recordDial})
	h.l.Start()
}

func (h *dialHarness) dialedAddrs() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.dialed...)
}

func (h *dialHarness) dialCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.dialed)
}

func (h *dialHarness) waitDialCount(t *testing.T, n int) {
	t.Helper()
	waitFor(t, func() bool { return h.dialCount() >= n })
}

func (h *dialHarness) waitEventCount(t *testing.T, n int) []dialEvent {
	t.Helper()
	waitFor(t, func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		return len(h.events) >= n
	})
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]dialEvent(nil), h.events...)
}

func (h *dialHarness) waitUp(t *testing.T, peer Fingerprint) []byte {
	t.Helper()
	waitFor(t, func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		for _, ev := range h.events {
			if ev.up && ev.peer == peer {
				return true
			}
		}
		return false
	})
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, ev := range h.events {
		if ev.up && ev.peer == peer {
			return ev.salt
		}
	}
	return nil
}

func (h *dialHarness) upCount(peer Fingerprint) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, ev := range h.events {
		if ev.up && ev.peer == peer {
			n++
		}
	}
	return n
}

func (h *dialHarness) downCount(peer Fingerprint) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, ev := range h.events {
		if !ev.up && ev.peer == peer {
			n++
		}
	}
	return n
}

func (h *dialHarness) state(peer Fingerprint) LinkState {
	return h.l.State(peer)
}

func (h *dialHarness) waitState(t *testing.T, peer Fingerprint, what string, cond func(LinkState) bool) LinkState {
	t.Helper()
	waitFor(t, func() bool { return cond(h.l.State(peer)) })
	st := h.l.State(peer)
	if !cond(st) {
		t.Fatalf("link state of %s: %+v (%s)", peer, st, what)
	}
	return st
}

func (h *dialHarness) waitWorkers(t *testing.T) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		h.l.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(eventTimeout):
		t.Fatalf("dial loop did not exit within %v", eventTimeout)
	}
}

func (h *dialHarness) hasEvent(kind config.EventKind) bool {
	for _, ev := range h.settings.Events() {
		if ev.Event == kind {
			return true
		}
	}
	return false
}

func serveAcceptor(t *testing.T, h *dialHarness) string {
	return serveAcceptorWith(t, h, nil)
}

func serveAcceptorWith(t *testing.T, h *dialHarness, onStream func(c *conn, tr *trackedConn)) string {
	t.Helper()
	raw, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	serveAcceptorOn(t, h, raw, onStream)
	return raw.Addr().String()
}

// serveAcceptorOn serves the acceptor on raw, so a test can wrap the listener
// to observe the connections the server accepts.
func serveAcceptorOn(t *testing.T, h *dialHarness, raw net.Listener, onStream func(c *conn, tr *trackedConn)) {
	t.Helper()
	if onStream == nil {
		onStream = func(c *conn, tr *trackedConn) {
			if delivered, ok := h.l.serveInbound(c, tr); ok {
				h.l.runConn(c, delivered)
			}
		}
	}
	ln := &trackingListener{Listener: raw, reg: h.l.unauth}
	srv := h.l.newGRPCServer(onStream)
	h.l.notifier.start()
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() {
		srv.Stop()
		_ = ln.Close()
	})
}

// fixedCandidatePeers delegates the Peers interface to Peers and returns addrs
// for every peer, so a test can drive an acceptor record through dialRound
// before pairing gives acceptor records candidate addresses.
type fixedCandidatePeers struct {
	*linktest.FakePeers
	addrs []string
}

func (p *fixedCandidatePeers) Candidates(pairing.Fingerprint) ([]string, []string, string) {
	return append([]string(nil), p.addrs...), nil, ""
}

// TestREQBrokerPairing085_AcceptorOpenerInstallsAndReportsOpenedHere checks
// that a dialer record, rejected before, answers an acceptor's opening Hello,
// installs it as opened by the peer, and that the opener records it as opened
// here and observes the connected address.
func TestREQBrokerPairing085_AcceptorOpenerInstallsAndReportsOpenedHere(t *testing.T) {
	responder := newDialHarness(t)
	opener := newDialHarness(t)
	addr := serveAcceptor(t, responder)

	fpResponder := responder.peers.Fingerprint()
	fpOpener := opener.peers.Fingerprint()
	responder.peers.Add(fpOpener, pairing.RoleDialer, "opener")
	opener.peers.Add(fpResponder, pairing.RoleAcceptor, "responder")
	opener.l.peers = &fixedCandidatePeers{FakePeers: opener.peers, addrs: []string{addr}}
	openerList := []config.AdvertisedAddr{
		{Kind: config.AdvertisedKindDirect, Addr: "198.51.100.16:17443"},
	}
	responderList := []config.AdvertisedAddr{
		{Kind: config.AdvertisedKindDirect, Addr: "198.51.100.17:17443"},
	}
	opener.settings.SetAdvertised(openerList)
	responder.settings.SetAdvertised(responderList)

	responder.l.mu.Lock()
	recR := responder.l.ensureRecord(fpOpener, pairing.RoleDialer, PhaseRejected)
	recR.lastFailure = FailNotAPeer
	responder.l.mu.Unlock()
	opener.l.mu.Lock()
	recO := opener.l.ensureRecord(fpResponder, pairing.RoleAcceptor, PhaseWaiting)
	opener.l.mu.Unlock()

	done := make(chan dialOutcome, 1)
	go func() {
		done <- opener.l.dialRound(context.Background(), recO)
	}()
	waitFor(t, func() bool {
		return responder.l.State(fpOpener).Phase == PhaseEstablished &&
			opener.l.State(fpResponder).Phase == PhaseEstablished
	})

	respState := responder.l.State(fpOpener)
	if respState.OpenedHere {
		t.Fatalf("answering side state = %+v, want OpenedHere false", respState)
	}
	if respState.Role != pairing.RoleDialer {
		t.Fatalf("answering side role = %v, want dialer", respState.Role)
	}
	openState := opener.l.State(fpResponder)
	if !openState.OpenedHere {
		t.Fatalf("opener state = %+v, want OpenedHere true", openState)
	}
	if openState.Role != pairing.RoleAcceptor {
		t.Fatalf("opener role = %v, want acceptor", openState.Role)
	}
	connected := opener.peers.Observed(fpResponder).Connected
	if len(connected) != 1 || connected[0] != addr {
		t.Fatalf("opener observed connected addresses = %v, want [%s]", connected, addr)
	}
	if got := responder.peers.Observed(fpOpener).Connected; len(got) != 0 {
		t.Fatalf("answering side observed connected addresses = %v, want none", got)
	}
	if lists := responder.peers.Observed(fpOpener).PeerAddresses; len(lists) != 1 || !reflect.DeepEqual(lists[0], openerList) {
		t.Fatalf("answering side observed peer addresses = %+v, want [%+v]", lists, openerList)
	}
	if lists := opener.peers.Observed(fpResponder).PeerAddresses; len(lists) != 1 || !reflect.DeepEqual(lists[0], responderList) {
		t.Fatalf("opener observed peer addresses = %+v, want [%+v]", lists, responderList)
	}

	opener.l.Drop(fpResponder)
	responder.l.Drop(fpOpener)
	select {
	case <-done:
	case <-time.After(eventTimeout):
		t.Fatal("dialRound did not return after the link closed")
	}
}

// TestOpenedHereFollowsOpener checks that a dialer-opened link reports
// OpenedHere true on the dialer and false on the acceptor.
func TestOpenedHereFollowsOpener(t *testing.T) {
	dialer := newDialHarness(t)
	acceptor := newDialHarness(t)
	addr := serveAcceptor(t, acceptor)

	dialerFP := dialer.peers.Fingerprint()
	acceptorFP := acceptor.peers.Fingerprint()
	linktest.Introduce(dialer.peers, acceptor.peers, "dialer", "acceptor", addr)
	dialer.start()
	dialer.waitUp(t, acceptorFP)
	acceptor.waitUp(t, dialerFP)

	if st := dialer.state(acceptorFP); !st.OpenedHere {
		t.Fatalf("dialer state = %+v, want OpenedHere true", st)
	}
	if st := acceptor.state(dialerFP); st.OpenedHere {
		t.Fatalf("acceptor state = %+v, want OpenedHere false", st)
	}
}

// TestREQBrokerPairing091_BothAcceptorsRefused checks that two acceptors end
// with no link and the opener records FailBothAcceptors.
func TestREQBrokerPairing091_BothAcceptorsRefused(t *testing.T) {
	responder := newDialHarness(t)
	opener := newDialHarness(t)
	addr := serveAcceptor(t, responder)

	fpResponder := responder.peers.Fingerprint()
	fpOpener := opener.peers.Fingerprint()
	responder.peers.Add(fpOpener, pairing.RoleAcceptor, "opener")
	opener.peers.Add(fpResponder, pairing.RoleAcceptor, "responder")
	opener.l.peers = &fixedCandidatePeers{FakePeers: opener.peers, addrs: []string{addr}}
	rec := newFailureRecorder()
	opener.l.OnFailure(rec.onFailure)
	opener.l.notifier.start()

	opener.l.mu.Lock()
	recO := opener.l.ensureRecord(fpResponder, pairing.RoleAcceptor, PhaseWaiting)
	opener.l.mu.Unlock()

	if outcome := opener.l.dialRound(context.Background(), recO); outcome != roundFailed {
		t.Fatalf("dialRound outcome = %v, want roundFailed", outcome)
	}
	if st := opener.l.State(fpResponder); st.LastFailure != FailBothAcceptors {
		t.Fatalf("opener state = %+v, want LastFailure FailBothAcceptors", st)
	}
	got := rec.next(t)
	if got.report.LastFailure != FailBothAcceptors {
		t.Fatalf("failure report = %+v, want FailBothAcceptors", got.report)
	}
	if st := responder.l.State(fpOpener); st.Phase == PhaseEstablished {
		t.Fatalf("answering acceptor installed the link: %+v", st)
	}
}

// TestAcceptorOpenerOldDialerRoleMismatchRecordsNoFailure checks that an
// acceptor's opening Hello refused with role mismatch without from_acceptor
// by an earlier-release dialer ends the round with nothing recorded.
func TestAcceptorOpenerOldDialerRoleMismatchRecordsNoFailure(t *testing.T) {
	oldPeer := newDialHarness(t)
	opener := newDialHarness(t)
	helloFromAcceptor := make(chan bool, 1)
	addr := serveAcceptorWith(t, oldPeer, func(c *conn, tr *trackedConn) {
		f, err := c.recv(context.Background())
		if err != nil {
			return
		}
		hello, err := decodeHello(f)
		if err != nil {
			return
		}
		helloFromAcceptor <- hello.GetFromAcceptor()
		if err := c.sendDirect(context.Background(), encodeReject(linkpb.RejectReason_REJECT_REASON_ROLE_MISMATCH)); err != nil {
			return
		}
		<-c.done()
	})

	fpOld := oldPeer.peers.Fingerprint()
	fpOpener := opener.peers.Fingerprint()
	oldPeer.peers.Add(fpOpener, pairing.RoleDialer, "opener")
	opener.peers.Add(fpOld, pairing.RoleAcceptor, "old")
	opener.l.peers = &fixedCandidatePeers{FakePeers: opener.peers, addrs: []string{addr}}
	recorder := newFailureRecorder()
	opener.l.OnFailure(recorder.onFailure)
	opener.l.notifier.start()

	opener.l.mu.Lock()
	recO := opener.l.ensureRecord(fpOld, pairing.RoleAcceptor, PhaseWaiting)
	opener.l.mu.Unlock()

	if outcome := opener.l.dialRound(context.Background(), recO); outcome != roundRejected {
		t.Fatalf("dialRound outcome = %v, want roundRejected", outcome)
	}
	select {
	case got := <-helloFromAcceptor:
		if !got {
			t.Fatal("acceptor's opening Hello did not set from_acceptor")
		}
	case <-time.After(eventTimeout):
		t.Fatal("the peer never received the opening Hello")
	}
	st := opener.l.State(fpOld)
	if st.Phase != PhaseWaiting || st.LastFailure != FailNone {
		t.Fatalf("opener state = %+v, want waiting with no failure", st)
	}
	assertNoFailureReported(t, opener.l, recorder, fpOld)
}

// TestFailDuplicateRecordsNoFailureOrNotification checks that a Reject with
// reason duplicate records no failure, posts no FailureReport and produces no
// link notification.
func TestFailDuplicateRecordsNoFailureOrNotification(t *testing.T) {
	server := newDialHarness(t)
	opener := newDialHarness(t)
	addr := serveAcceptorWith(t, server, func(c *conn, _ *trackedConn) {
		if _, err := c.recv(context.Background()); err != nil {
			return
		}
		if err := c.sendDirect(context.Background(), encodeReject(linkpb.RejectReason_REJECT_REASON_DUPLICATE)); err != nil {
			return
		}
		<-c.done()
	})
	server.peers.Add(opener.peers.Fingerprint(), pairing.RoleAcceptor, "opener")
	fpServer := server.peers.Fingerprint()
	opener.peers.Add(fpServer, pairing.RoleDialer, "server", addr)
	recorder := newFailureRecorder()
	opener.l.OnFailure(recorder.onFailure)
	opener.start()

	st := opener.waitState(t, fpServer, "backoff after duplicate", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && !st.NextDial.IsZero()
	})
	if st.LastFailure != FailNone {
		t.Fatalf("state after duplicate = %+v, want no failure recorded", st)
	}
	time.Sleep(100 * time.Millisecond)
	opener.mu.Lock()
	events := len(opener.events)
	opener.mu.Unlock()
	if events != 0 {
		t.Fatalf("duplicate produced %d link events, want none", events)
	}
	recorder.none(t, 100*time.Millisecond)
}

// TestOpenerClosesLosingConnectionAnsweredAfterWinnerInstalled checks that an
// opener whose Hello reply arrives after the one-link rule's winner was
// installed closes its new connection without installing it, recording no
// failure and posting no notification.
func TestOpenerClosesLosingConnectionAnsweredAfterWinnerInstalled(t *testing.T) {
	first := newDialHarness(t)
	second := newDialHarness(t)
	fpFirst := first.peers.Fingerprint()
	fpSecond := second.peers.Fingerprint()
	opener, server := first, second
	if bytes.Compare(fpFirst[:], fpSecond[:]) <= 0 {
		opener, server = second, first
	}
	helloSeen := make(chan struct{})
	sendAnswer := make(chan struct{})
	addr := serveAcceptorWith(t, server, func(c *conn, _ *trackedConn) {
		f, err := c.recv(context.Background())
		if err != nil {
			return
		}
		if f.GetKind() != linkpb.KindHello {
			return
		}
		close(helloSeen)
		<-sendAnswer
		if err := c.sendDirect(context.Background(), encodeHello(linkpb.ProtocolVersion, "server", hsNonce(0x7a), nil)); err != nil {
			return
		}
		<-c.done()
	})

	fpServer := server.peers.Fingerprint()
	opener.peers.Add(fpServer, pairing.RoleDialer, "server", addr)
	opener.l.notifier.start()
	recorder := newFailureRecorder()
	opener.l.OnFailure(recorder.onFailure)

	opener.l.mu.Lock()
	recO := opener.l.ensureRecord(fpServer, pairing.RoleDialer, PhaseDialing)
	opener.l.mu.Unlock()
	done := make(chan dialOutcome, 1)
	go func() {
		done <- opener.l.dialRound(context.Background(), recO)
	}()

	select {
	case <-helloSeen:
	case <-time.After(eventTimeout):
		t.Fatal("the server never received the opening Hello")
	}
	winner := newRecordConn(t, fpServer, pairing.RoleDialer)
	winner.openedHere = false
	delivered, ok := opener.l.install(fpServer, pairing.RoleDialer, winner, []byte("winner"), opener.l.dropGeneration(fpServer))
	if !ok {
		t.Fatal("winner install returned false")
	}
	<-delivered
	winner.markStateDone()
	opener.waitUp(t, fpServer)
	close(sendAnswer)

	select {
	case outcome := <-done:
		if outcome != roundRejected {
			t.Fatalf("dialRound outcome = %v, want roundRejected", outcome)
		}
	case <-time.After(eventTimeout):
		t.Fatal("dialRound did not return after its connection lost to the winner")
	}
	st := opener.l.State(fpServer)
	if st.Phase != PhaseEstablished || st.LastFailure != FailNone || st.OpenedHere {
		t.Fatalf("state after losing connection closed = %+v, want the winner unchanged", st)
	}
	opener.l.mu.Lock()
	got := opener.l.records[fpServer].conn
	opener.l.mu.Unlock()
	if got != winner {
		t.Fatal("the losing connection replaced the installed winner")
	}
	if events := opener.waitEventCount(t, 1); len(events) != 1 || !events[0].up {
		t.Fatalf("events = %+v, want only the winner's up", events)
	}
	recorder.none(t, 100*time.Millisecond)
}

// TestREQBrokerPairing019_StartDialsDialerPeersImmediately checks that Start
// dials every peer by its role: a dialer peer immediately, and an acceptor-side
// peer in its startup rounds, which make no attempt without a passing address.
func TestREQBrokerPairing019_StartDialsDialerPeersImmediately(t *testing.T) {
	dialer := newDialHarness(t)
	acceptor := newDialHarness(t)
	addr := serveAcceptor(t, acceptor)
	SetTestKnobs(dialer.l, TestKnobs{Offset: zeroOffset})

	dialerFP := dialer.peers.Fingerprint()
	acceptorFP := acceptor.peers.Fingerprint()
	dialer.peers.Add(acceptorFP, pairing.RoleDialer, "acceptor", addr)
	acceptor.peers.Add(dialerFP, pairing.RoleAcceptor, "dialer")

	otherFP := linktest.NewIdentity(t).Fingerprint
	dialer.peers.Add(otherFP, pairing.RoleAcceptor, "other")

	start := dialer.clock.Now()
	dialer.start()

	dialer.waitUp(t, acceptorFP)
	acceptor.waitUp(t, dialerFP)

	dialer.waitState(t, otherFP, "acceptor-side peer startup round", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.Equal(start.Add(30*time.Second))
	})
	addrs := dialer.dialedAddrs()
	if len(addrs) != 1 || addrs[0] != addr {
		t.Fatalf("dialed %v, want only %s", addrs, addr)
	}
}

// TestDialOrderUsesLastConnectedFirst checks that a dial round tries the last
// connected address first.
func TestDialOrderUsesLastConnectedFirst(t *testing.T) {
	dialer := newDialHarness(t)
	acceptor := newDialHarness(t)
	good := serveAcceptor(t, acceptor)
	bad := unreachableAddr

	dialerFP := dialer.peers.Fingerprint()
	acceptorFP := acceptor.peers.Fingerprint()
	dialer.peers.Add(acceptorFP, pairing.RoleDialer, "acceptor", bad, good)
	dialer.peers.SetCandidates(acceptorFP, []string{bad, good}, nil, good)
	acceptor.peers.Add(dialerFP, pairing.RoleAcceptor, "dialer")

	dialer.start()
	dialer.waitUp(t, acceptorFP)

	addrs := dialer.dialedAddrs()
	if len(addrs) == 0 || addrs[0] != good {
		t.Fatalf("first dialed address %v, want %s", addrs, good)
	}
}

// tlsRecorder is a plain TLS server that records what its clients present. The
// server side of link is out of scope here, so a test that needs to see the
// client's certificate uses this instead of a Link acceptor.
type tlsRecorder struct {
	addr        string
	handshakes  atomic.Int32
	finished    atomic.Int32
	completed   atomic.Int32
	clientCerts atomic.Int32
	bytesAfter  atomic.Int64
}

func startTLSRecorder(t *testing.T, id linktest.Identity) *tlsRecorder {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	r := &tlsRecorder{addr: ln.Addr().String()}
	go func() {
		for {
			raw, err := ln.Accept()
			if err != nil {
				return
			}
			go r.serve(raw, id)
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })
	return r
}

func (r *tlsRecorder) serve(raw net.Conn, id linktest.Identity) {
	defer r.finished.Add(1)
	defer func() { _ = raw.Close() }()
	_ = raw.SetDeadline(time.Now().Add(eventTimeout))
	tc := tls.Server(raw, id.TLSConfig())
	r.handshakes.Add(1)
	if err := tc.Handshake(); err != nil {
		return
	}
	if len(tc.ConnectionState().PeerCertificates) > 0 {
		r.clientCerts.Add(1)
	}
	r.completed.Add(1)
	buf := make([]byte, 4096)
	for {
		n, err := tc.Read(buf)
		if n > 0 {
			r.bytesAfter.Add(int64(n))
		}
		if err != nil {
			return
		}
	}
}

// TestFingerprintMismatchSkipsAddress checks that an address whose certificate
// fingerprint is not the peer's is abandoned before this side presents its
// certificate, and the next one is tried.
func TestFingerprintMismatchSkipsAddress(t *testing.T) {
	dialer := newDialHarness(t)
	target := newDialHarness(t)
	impostor := startTLSRecorder(t, linktest.NewIdentity(t))

	targetAddr := serveAcceptor(t, target)

	dialerFP := dialer.peers.Fingerprint()
	targetFP := target.peers.Fingerprint()
	dialer.peers.Add(targetFP, pairing.RoleDialer, "target", impostor.addr, targetAddr)
	target.peers.Add(dialerFP, pairing.RoleAcceptor, "dialer")

	dialer.start()
	dialer.waitUp(t, targetFP)

	waitFor(t, func() bool { return impostor.finished.Load() >= 1 })
	if n := impostor.handshakes.Load(); n < 1 {
		t.Fatalf("impostor saw %d handshakes, want at least 1", n)
	}
	if n := impostor.clientCerts.Load(); n != 0 {
		t.Fatalf("impostor saw %d client certificates, want 0", n)
	}
	if st := dialer.state(targetFP); st.Phase != PhaseEstablished {
		t.Fatalf("phase = %v, want established", st.Phase)
	}
}

// TestREQBrokerPairing053_RedialPresentsNoCertificateToAnotherHost checks that
// redialing a peer whose address now leads to another host presents no
// certificate and sends no frame, and that the link recovers once the address
// leads to the peer again.
func TestREQBrokerPairing053_RedialPresentsNoCertificateToAnotherHost(t *testing.T) {
	dialer := newDialHarness(t)
	target := newDialHarness(t)
	impostor := startTLSRecorder(t, linktest.NewIdentity(t))
	targetAddr := serveAcceptor(t, target)
	proxy := linktest.NewProxy(t, targetAddr)

	dialerFP := dialer.peers.Fingerprint()
	targetFP := target.peers.Fingerprint()
	dialer.peers.Add(targetFP, pairing.RoleDialer, "target", proxy.Addr())
	target.peers.Add(dialerFP, pairing.RoleAcceptor, "dialer")

	dialer.start()
	dialer.waitUp(t, targetFP)
	target.waitUp(t, dialerFP)

	proxy.Refuse()
	dialer.waitState(t, targetFP, "backoff after the link went down", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && !st.NextDial.IsZero()
	})

	// The peer's only candidate address now leads to another host.
	dialer.peers.SetCandidates(targetFP, []string{impostor.addr}, nil, "")

	for round := 1; round <= 2; round++ {
		st := dialer.waitState(t, targetFP, "backoff before a redial", func(st LinkState) bool {
			return st.Phase == PhaseBackoff && st.NextDial.After(dialer.clock.Now())
		})
		delay := st.NextDial.Sub(dialer.clock.Now())
		dialer.clock.WaitPending(t, 1)
		dialer.clock.Advance(delay)
		waitFor(t, func() bool { return impostor.handshakes.Load() >= int32(round) })
	}

	waitFor(t, func() bool { return impostor.finished.Load() >= 2 })
	if n := impostor.clientCerts.Load(); n != 0 {
		t.Fatalf("impostor saw %d client certificates across redials, want 0", n)
	}
	if n := impostor.bytesAfter.Load(); n != 0 {
		t.Fatalf("impostor read %d bytes after a handshake, want no stream", n)
	}
	if st := dialer.state(targetFP); st.Phase != PhaseDialing && st.Phase != PhaseBackoff {
		t.Fatalf("phase after redials = %v, want dialing or backoff", st.Phase)
	}

	// The address leads to the peer again; the link recovers with no call.
	dialer.peers.SetCandidates(targetFP, []string{targetAddr}, nil, "")
	st := dialer.waitState(t, targetFP, "backoff before recovery", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.After(dialer.clock.Now())
	})
	dialer.clock.WaitPending(t, 1)
	dialer.clock.Advance(st.NextDial.Sub(dialer.clock.Now()))
	waitFor(t, func() bool { return dialer.upCount(targetFP) >= 2 })
	if st := dialer.state(targetFP); st.Phase != PhaseEstablished {
		t.Fatalf("phase after recovery = %v, want established", st.Phase)
	}
}

// TestAllCandidatesFailBackoff checks that a round in which every candidate
// fails enters backoff, with the interval doubling and the timer armed for the
// published NextDial.
func TestAllCandidatesFailBackoff(t *testing.T) {
	dialer := newDialHarness(t)
	SetTestKnobs(dialer.l, TestKnobs{Offset: zeroOffset})
	fp := linktest.NewIdentity(t).Fingerprint
	addr := unreachableAddr
	dialer.peers.Add(fp, pairing.RoleDialer, "peer", addr)

	dialer.start()

	first := dialer.waitState(t, fp, "first backoff", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && !st.NextDial.IsZero()
	})
	if first.LastFailure != FailUnreachable {
		t.Fatalf("last failure = %v, want unreachable", first.LastFailure)
	}
	if want := dialer.clock.Now().Add(time.Second); !first.NextDial.Equal(want) {
		t.Fatalf("next dial = %v, want %v", first.NextDial, want)
	}

	dialer.clock.WaitPending(t, 1)
	dialer.clock.Advance(time.Second)
	dialer.waitDialCount(t, 2)

	second := dialer.waitState(t, fp, "second backoff", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.After(dialer.clock.Now())
	})
	if want := dialer.clock.Now().Add(2 * time.Second); !second.NextDial.Equal(want) {
		t.Fatalf("next dial = %v, want %v", second.NextDial, want)
	}

	dialer.clock.WaitPending(t, 1)
	earliest, ok := dialer.clock.Earliest()
	if !ok {
		t.Fatal("no pending backoff timer")
	}
	if !earliest.Equal(second.NextDial) {
		t.Fatalf("earliest timer deadline = %v, want next dial %v", earliest, second.NextDial)
	}
}

// delayedAfterFuncClock delays every timer registration, widening the window
// between a backoff becoming visible and its timer being armed.
type delayedAfterFuncClock struct {
	Clock
	delay time.Duration
}

func (c delayedAfterFuncClock) AfterFunc(d time.Duration, f func()) func() bool {
	time.Sleep(c.delay)
	return c.Clock.AfterFunc(d, f)
}

// TestBackoffTimerIsRegisteredWhenPhaseIsVisible checks that a dialer which
// publishes PhaseBackoff has already armed the timer that ends the backoff.
func TestBackoffTimerIsRegisteredWhenPhaseIsVisible(t *testing.T) {
	dialer := newDialHarnessWithClock(t, func(c *linktest.FakeClock) Clock {
		return delayedAfterFuncClock{Clock: c, delay: 250 * time.Millisecond}
	})
	SetTestKnobs(dialer.l, TestKnobs{Offset: zeroOffset})
	fp := linktest.NewIdentity(t).Fingerprint
	dialer.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)
	dialer.start()

	dialer.waitState(t, fp, "backoff published with its timer", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && !st.NextDial.IsZero()
	})
	before := dialer.dialCount()
	dialer.clock.Advance(time.Second)
	dialer.waitDialCount(t, before+1)
}

// TestKickEndsBackoff checks that Kick makes a dial loop in backoff dial at
// once.
func TestKickEndsBackoff(t *testing.T) {
	dialer := newDialHarness(t)
	fp := linktest.NewIdentity(t).Fingerprint
	dialer.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)

	dialer.start()
	dialer.waitState(t, fp, "backoff", func(st LinkState) bool {
		return st.Phase == PhaseBackoff
	})
	before := dialer.dialCount()

	dialer.l.Kick(fp)
	dialer.waitDialCount(t, before+1)
}

// TestREQBrokerPairing035_RejectedStopsRedialing checks that a peer rejecting
// with not-a-peer moves the link to rejected, audits it and stops dialing.
func TestREQBrokerPairing035_RejectedStopsRedialing(t *testing.T) {
	dialer := newDialHarness(t)
	acceptor := newDialHarness(t)
	addr := serveAcceptor(t, acceptor)

	acceptorFP := acceptor.peers.Fingerprint()
	dialer.peers.Add(acceptorFP, pairing.RoleDialer, "acceptor", addr)

	dialer.start()

	st := dialer.waitState(t, acceptorFP, "rejected", func(st LinkState) bool {
		return st.Phase == PhaseRejected
	})
	if st.LastFailure != FailNotAPeer {
		t.Fatalf("last failure = %v, want not_a_peer", st.LastFailure)
	}
	waitFor(t, func() bool { return dialer.hasEvent(config.EventRejectedByPeer) })
	ev := dialer.settings.Events()
	var found bool
	for _, e := range ev {
		if e.Event == config.EventRejectedByPeer {
			found = true
			if e.Peer == nil || e.Peer.Fingerprint != acceptorFP {
				t.Fatalf("rejected_by_peer peer = %+v, want %s", e.Peer, acceptorFP)
			}
		}
	}
	if !found {
		t.Fatal("no rejected_by_peer audit event")
	}

	before := dialer.dialCount()
	dialer.waitWorkers(t)
	if n := dialer.clock.Pending(); n != 0 {
		t.Fatalf("%d fake timers pending after the rejection, want none", n)
	}
	for i := 0; i < 3; i++ {
		dialer.clock.Advance(10 * time.Minute)
	}
	dialer.l.Kick(acceptorFP)
	if got := dialer.dialCount(); got != before {
		t.Fatalf("dialed %d more times after rejection, want none", got-before)
	}
}

// TestRoleMismatchBacksOff checks that a role mismatch puts the dialer into
// backoff and it dials again after the interval.
func TestRoleMismatchBacksOff(t *testing.T) {
	dialer := newDialHarness(t)
	SetTestKnobs(dialer.l, TestKnobs{Offset: zeroOffset})
	acceptor := newDialHarness(t)
	addr := serveAcceptor(t, acceptor)

	dialerFP := dialer.peers.Fingerprint()
	acceptorFP := acceptor.peers.Fingerprint()
	dialer.peers.Add(acceptorFP, pairing.RoleDialer, "acceptor", addr)
	acceptor.peers.Add(dialerFP, pairing.RoleDialer, "dialer")

	dialer.start()

	st := dialer.waitState(t, acceptorFP, "backoff", func(st LinkState) bool {
		return st.Phase == PhaseBackoff
	})
	if st.LastFailure != FailRoleMismatch {
		t.Fatalf("last failure = %v, want role_mismatch", st.LastFailure)
	}

	dialer.clock.WaitPending(t, 1)
	before := dialer.dialCount()
	dialer.clock.Advance(time.Second)
	dialer.waitDialCount(t, before+1)
}

// TestREQBrokerPairing018_ReconnectAfterOutage checks that a dialer backs off
// with connection_lost after an outage and reconnects after the interval.
func TestREQBrokerPairing018_ReconnectAfterOutage(t *testing.T) {
	dialer := newDialHarness(t)
	acceptor := newDialHarness(t)
	acceptorAddr := serveAcceptor(t, acceptor)
	proxy := linktest.NewProxy(t, acceptorAddr)

	dialerFP := dialer.peers.Fingerprint()
	acceptorFP := acceptor.peers.Fingerprint()
	dialer.peers.Add(acceptorFP, pairing.RoleDialer, "acceptor", proxy.Addr())
	acceptor.peers.Add(dialerFP, pairing.RoleAcceptor, "dialer")

	dialer.start()
	dialer.waitUp(t, acceptorFP)
	acceptor.waitUp(t, dialerFP)

	obs := dialer.peers.Observed(acceptorFP)
	if len(obs.Connected) == 0 || obs.Connected[len(obs.Connected)-1] != proxy.Addr() {
		t.Fatalf("connected addresses = %v, want last %s", obs.Connected, proxy.Addr())
	}

	proxy.CloseConns()
	waitFor(t, func() bool { return dialer.downCount(acceptorFP) >= 1 })

	st := dialer.waitState(t, acceptorFP, "backoff after outage", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && !st.NextDial.IsZero()
	})
	if st.LastFailure != FailConnectionLost {
		t.Fatalf("last failure = %v, want connection_lost", st.LastFailure)
	}
	offset := st.NextDial.Sub(dialer.clock.Now())
	if offset < 0 || offset >= time.Second/2 {
		t.Fatalf("first wait after the outage = %v, want an offset below %v", offset, time.Second/2)
	}

	dialer.clock.Advance(offset)
	waitFor(t, func() bool { return dialer.upCount(acceptorFP) >= 2 })
	if st := dialer.state(acceptorFP); st.Phase != PhaseEstablished {
		t.Fatalf("phase after reconnect = %v, want established", st.Phase)
	}
}

// TestBackoffCappedOverManyFailures checks that the backoff interval stays
// within the configured maximum over many failures.
func TestBackoffCappedOverManyFailures(t *testing.T) {
	dialer := newDialHarness(t)
	fp := linktest.NewIdentity(t).Fingerprint
	dialer.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)
	dialer.start()

	const max = 60 * time.Second
	for i := 0; i < 10; i++ {
		st := dialer.waitState(t, fp, "backoff", func(st LinkState) bool {
			return st.Phase == PhaseBackoff && st.NextDial.After(dialer.clock.Now())
		})
		d := st.NextDial.Sub(dialer.clock.Now())
		if d <= 0 || d >= max+max/2 {
			t.Fatalf("round %d backoff = %v, want within (0, %v)", i+1, d, max+max/2)
		}
		dialer.clock.Advance(d)
		dialer.waitDialCount(t, i+2)
	}
}

// TestBackoffReadsSettingsEachTime checks that a reconnect bound changed during
// a backoff applies to the next round.
func TestBackoffReadsSettingsEachTime(t *testing.T) {
	dialer := newDialHarness(t)
	SetTestKnobs(dialer.l, TestKnobs{Offset: zeroOffset})
	fp := linktest.NewIdentity(t).Fingerprint
	dialer.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)
	dialer.start()

	dialer.waitState(t, fp, "first backoff", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && !st.NextDial.IsZero()
	})
	dialer.settings.SetReconnect(3*time.Second, 60*time.Second)

	dialer.clock.WaitPending(t, 1)
	dialer.clock.Advance(time.Second)
	dialer.waitDialCount(t, 2)

	st := dialer.waitState(t, fp, "second backoff", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.After(dialer.clock.Now())
	})
	if want := dialer.clock.Now().Add(6 * time.Second); !st.NextDial.Equal(want) {
		t.Fatalf("next dial = %v, want %v", st.NextDial, want)
	}
}

// TestSuccessResetsBackoff checks that an established link resets the doubling
// backoff to the configured minimum.
func TestSuccessResetsBackoff(t *testing.T) {
	dialer := newDialHarness(t)
	SetTestKnobs(dialer.l, TestKnobs{Offset: zeroOffset})
	acceptor := newDialHarness(t)
	proxy := linktest.NewProxy(t, serveAcceptor(t, acceptor))

	acceptorFP := acceptor.peers.Fingerprint()
	dialerFP := dialer.peers.Fingerprint()
	dialer.peers.Add(acceptorFP, pairing.RoleDialer, "acceptor", unreachableAddr)
	acceptor.peers.Add(dialerFP, pairing.RoleAcceptor, "dialer")
	dialer.start()

	dialer.waitState(t, acceptorFP, "first backoff", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.After(dialer.clock.Now())
	})
	dialer.clock.WaitPending(t, 1)
	dialer.clock.Advance(time.Second)

	second := dialer.waitState(t, acceptorFP, "second backoff", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.After(dialer.clock.Now())
	})
	if want := dialer.clock.Now().Add(2 * time.Second); !second.NextDial.Equal(want) {
		t.Fatalf("second next dial = %v, want %v", second.NextDial, want)
	}

	dialer.peers.SetCandidates(acceptorFP, []string{proxy.Addr()}, nil, "")
	dialer.clock.WaitPending(t, 1)
	dialer.clock.Advance(2 * time.Second)
	dialer.waitUp(t, acceptorFP)
	acceptor.waitUp(t, dialerFP)

	before := dialer.dialCount()
	proxy.Refuse()
	waitFor(t, func() bool { return dialer.downCount(acceptorFP) >= 1 })

	// The first wait after the interruption is only the offset, zero here, so
	// the dialer redials at once; the wait after that round is
	// link.reconnect_min again, not the interval of the failed rounds before the
	// link came up.
	dialer.waitDialCount(t, before+1)
	if d := nextBackoff(t, dialer, acceptorFP); d != time.Second {
		t.Fatalf("next dial after success = %v, want %v (backoff not reset)", d, time.Second)
	}
}

// TestSuccessResetsBackoffOutsideTheGracePeriod checks that establishing a link
// drops the waits reached before it, which the waits inside the grace period
// cannot show: fail two rounds first, link, then cut with a short grace and
// check the first wait after the grace period is link.reconnect_min again.
func TestSuccessResetsBackoffOutsideTheGracePeriod(t *testing.T) {
	dialer := newDialHarness(t)
	SetTestKnobs(dialer.l, TestKnobs{Offset: zeroOffset})
	acceptor := newDialHarness(t)
	proxy := linktest.NewProxy(t, serveAcceptor(t, acceptor))

	fp := acceptor.peers.Fingerprint()
	dialer.peers.Add(fp, pairing.RoleDialer, "acceptor", unreachableAddr)
	acceptor.peers.Add(dialer.peers.Fingerprint(), pairing.RoleAcceptor, "dialer")
	dialer.start()

	// Two failed rounds take the doubling sequence to 2s, so the record's
	// backoff step is past zero before the link comes up.
	for i, want := range []time.Duration{time.Second, 2 * time.Second} {
		st := dialer.waitState(t, fp, "backoff before the link", func(st LinkState) bool {
			return st.Phase == PhaseBackoff && !st.NextDial.IsZero()
		})
		if d := st.NextDial.Sub(dialer.clock.Now()); d != want {
			t.Fatalf("wait %d before the link = %v, want %v", i+1, d, want)
		}
		before := dialer.dialCount()
		dialer.clock.Advance(want)
		dialer.waitDialCount(t, before+1)
	}

	st := dialer.waitState(t, fp, "third backoff", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.After(dialer.clock.Now())
	})
	if d := st.NextDial.Sub(dialer.clock.Now()); d != 4*time.Second {
		t.Fatalf("third wait before the link = %v, want 4s", d)
	}
	dialer.peers.SetCandidates(fp, []string{proxy.Addr()}, nil, "")
	dialer.clock.Advance(4 * time.Second)
	dialer.waitUp(t, fp)

	// A grace of 500ms lets the offset-only wait and one link.reconnect_min wait
	// pass inside it; the wait that starts after it must be link.reconnect_min,
	// not the 4s a sequence left at the second step would reach.
	dialer.settings.SetReconnectGrace(500 * time.Millisecond)
	proxy.Refuse()
	waitFor(t, func() bool { return dialer.downCount(fp) >= 1 })

	// The offset-only wait is zero here; consume the wait inside the 500ms grace,
	// then the wait after it starts after the grace and must be link.reconnect_min.
	advanceBackoff(t, dialer, fp)
	if d := advanceBackoff(t, dialer, fp); d != time.Second {
		t.Fatalf("first wait after the grace = %v, want %v (backoff not reset on success)", d, time.Second)
	}
}

// establishThenCut links h to acceptor through a fresh proxy and makes it
// refuse every connection, so every redial is refused; it returns the peer's
// fingerprint.
func establishThenCut(t *testing.T, h, acceptor *dialHarness) Fingerprint {
	t.Helper()
	proxy := linktest.NewProxy(t, serveAcceptor(t, acceptor))
	fp := acceptor.peers.Fingerprint()
	h.peers.Add(fp, pairing.RoleDialer, "acceptor", proxy.Addr())
	acceptor.peers.Add(h.peers.Fingerprint(), pairing.RoleAcceptor, "dialer")
	h.start()
	h.waitUp(t, fp)
	proxy.Refuse()
	waitFor(t, func() bool { return h.downCount(fp) >= 1 })
	return fp
}

// nextBackoff waits for the next armed backoff and returns its wait.
func nextBackoff(t *testing.T, h *dialHarness, fp Fingerprint) time.Duration {
	t.Helper()
	st := h.waitState(t, fp, "backoff", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.After(h.clock.Now())
	})
	return st.NextDial.Sub(h.clock.Now())
}

// advanceBackoff advances the clock to the next dial of the armed backoff, waits
// for the wait after that round to be armed, and returns the wait it passed.
func advanceBackoff(t *testing.T, h *dialHarness, fp Fingerprint) time.Duration {
	t.Helper()
	st := h.waitState(t, fp, "backoff", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.After(h.clock.Now())
	})
	d := st.NextDial.Sub(h.clock.Now())
	h.clock.Advance(d)
	waitFor(t, func() bool {
		next := h.state(fp)
		return next.Phase == PhaseBackoff && next.NextDial.After(st.NextDial)
	})
	return d
}

// TestRedialFirstWaitIsOnlyAnOffset checks that after an established link ends,
// the first wait is only a random offset below half of link.reconnect_min.
func TestRedialFirstWaitIsOnlyAnOffset(t *testing.T) {
	dialer := newDialHarness(t)
	acceptor := newDialHarness(t)
	fp := establishThenCut(t, dialer, acceptor)

	st := dialer.waitState(t, fp, "first backoff after the interruption", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && !st.NextDial.IsZero()
	})
	if d := st.NextDial.Sub(dialer.clock.Now()); d < 0 || d >= time.Second/2 {
		t.Fatalf("first wait after the interruption = %v, want less than %v", d, time.Second/2)
	}
}

// TestRedialWaitsReconnectMinWithinGrace checks that every wait after the first
// one, inside the default grace period, is link.reconnect_min plus an offset.
func TestRedialWaitsReconnectMinWithinGrace(t *testing.T) {
	dialer := newDialHarness(t)
	acceptor := newDialHarness(t)
	fp := establishThenCut(t, dialer, acceptor)

	first := nextBackoff(t, dialer, fp)
	before := dialer.dialCount()
	dialer.clock.Advance(first)
	dialer.waitDialCount(t, before+1)

	for i := 0; i < 2; i++ {
		d := nextBackoff(t, dialer, fp)
		if d < time.Second || d >= 3*time.Second/2 {
			t.Fatalf("wait %d inside the grace period = %v, want within [1s, 1.5s)", i+1, d)
		}
		before := dialer.dialCount()
		dialer.clock.Advance(d)
		dialer.waitDialCount(t, before+1)
	}
}

// TestRedialBackoffRestartsAfterGrace checks that once the default grace period
// has passed, the waits start at link.reconnect_min again and double up to
// link.reconnect_max.
func TestRedialBackoffRestartsAfterGrace(t *testing.T) {
	dialer := newDialHarness(t)
	acceptor := newDialHarness(t)
	dialer.settings.SetReconnect(10*time.Second, 40*time.Second)
	fp := establishThenCut(t, dialer, acceptor)
	graceEnd := dialer.clock.Now().Add(2 * time.Minute)

	for dialer.clock.Now().Before(graceEnd) {
		d := nextBackoff(t, dialer, fp)
		before := dialer.dialCount()
		dialer.clock.Advance(d)
		dialer.waitDialCount(t, before+1)
	}

	for i, interval := range []time.Duration{10 * time.Second, 20 * time.Second, 40 * time.Second, 40 * time.Second} {
		d := nextBackoff(t, dialer, fp)
		if d < interval || d >= interval*3/2 {
			t.Fatalf("wait %d after the grace period = %v, want within [%v, %v)", i+1, d, interval, interval*3/2)
		}
		before := dialer.dialCount()
		dialer.clock.Advance(d)
		dialer.waitDialCount(t, before+1)
	}
}

// TestRedialBackoffDoublesBeforeFirstLink checks that before the first link
// since Start the waits double from link.reconnect_min.
func TestRedialBackoffDoublesBeforeFirstLink(t *testing.T) {
	dialer := newDialHarness(t)
	fp := linktest.NewIdentity(t).Fingerprint
	dialer.settings.SetReconnect(time.Second, 8*time.Second)
	dialer.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)
	dialer.start()

	for i, interval := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 8 * time.Second} {
		d := nextBackoff(t, dialer, fp)
		if d < interval || d >= interval*3/2 {
			t.Fatalf("wait %d before the first link = %v, want within [%v, %v)", i+1, d, interval, interval*3/2)
		}
		before := dialer.dialCount()
		dialer.clock.Advance(d)
		dialer.waitDialCount(t, before+1)
	}
}

// halfOffset draws half of the bound the wait passes to the source.
func halfOffset(bound time.Duration) time.Duration { return bound / 2 }

// zeroOffset keeps the waits of a test deterministic.
func zeroOffset(time.Duration) time.Duration { return 0 }

// TestRedialOffsetsComeFromTheRandomSource checks that a wait is its interval
// plus the offset the replaceable random source returns.
func TestRedialOffsetsComeFromTheRandomSource(t *testing.T) {
	dialer := newDialHarness(t)
	acceptor := newDialHarness(t)
	SetTestKnobs(dialer.l, TestKnobs{Offset: halfOffset})
	dialer.settings.SetReconnect(4*time.Second, 64*time.Second)
	fp := establishThenCut(t, dialer, acceptor)

	if d := nextBackoff(t, dialer, fp); d != time.Second {
		t.Fatalf("first wait = %v, want the offset %v only", d, time.Second)
	}
	before := dialer.dialCount()
	dialer.clock.Advance(time.Second)
	dialer.waitDialCount(t, before+1)

	if d := nextBackoff(t, dialer, fp); d != 5*time.Second {
		t.Fatalf("second wait = %v, want interval %v plus offset %v", d, 4*time.Second, time.Second)
	}
}

// TestReconnectGraceSetThroughFakeSettings checks that a short grace period set
// on the fake ends the link.reconnect_min waits and restarts the doubling.
func TestReconnectGraceSetThroughFakeSettings(t *testing.T) {
	dialer := newDialHarness(t)
	acceptor := newDialHarness(t)
	SetTestKnobs(dialer.l, TestKnobs{Offset: halfOffset})
	dialer.settings.SetReconnect(time.Second, 8*time.Second)
	dialer.settings.SetReconnectGrace(2 * time.Second)
	fp := establishThenCut(t, dialer, acceptor)

	want := []time.Duration{
		250 * time.Millisecond,  // the interrupted wait: half of link.reconnect_min/2
		1250 * time.Millisecond, // inside the grace: link.reconnect_min plus half its half
		1250 * time.Millisecond, // the last wait that starts inside the 2s grace
		1250 * time.Millisecond, // outside it, the doubling starts again at link.reconnect_min
		2500 * time.Millisecond, // the second step of the doubling: 2s plus half its half
	}
	for i, w := range want {
		d := nextBackoff(t, dialer, fp)
		if d != w {
			t.Fatalf("wait %d = %v, want %v", i+1, d, w)
		}
		before := dialer.dialCount()
		dialer.clock.Advance(d)
		dialer.waitDialCount(t, before+1)
	}
}

// TestReconnectGraceChangeAppliesToTheNextInterruption checks that setting the
// grace period between two interruptions changes only the waits after the
// second one.
func TestReconnectGraceChangeAppliesToTheNextInterruption(t *testing.T) {
	dialer := newDialHarness(t)
	acceptor := newDialHarness(t)
	SetTestKnobs(dialer.l, TestKnobs{Offset: halfOffset})
	dialer.settings.SetReconnect(time.Second, 8*time.Second)
	// One acceptor listener serves both proxies. The first proxy refuses every
	// redial, so its address, still the dialer's last connected one, never
	// reaches the acceptor directly.
	target := serveAcceptor(t, acceptor)
	proxy := linktest.NewProxy(t, target)
	fp := acceptor.peers.Fingerprint()
	dialer.peers.Add(fp, pairing.RoleDialer, "acceptor", proxy.Addr())
	acceptor.peers.Add(dialer.peers.Fingerprint(), pairing.RoleAcceptor, "dialer")
	dialer.start()
	dialer.waitUp(t, fp)

	proxy.Refuse()
	waitFor(t, func() bool { return dialer.downCount(fp) >= 1 })

	// The default grace of 2 minutes keeps three later waits at
	// link.reconnect_min.
	advance := func() time.Duration {
		d := nextBackoff(t, dialer, fp)
		before := dialer.dialCount()
		dialer.clock.Advance(d)
		dialer.waitDialCount(t, before+1)
		return d
	}
	advance()
	for i := 0; i < 3; i++ {
		if d := advance(); d != 1250*time.Millisecond {
			t.Fatalf("wait %d of the first interruption = %v, want %v", i+1, d, 1250*time.Millisecond)
		}
	}

	proxy2 := linktest.NewProxy(t, target)
	dialer.peers.SetCandidates(fp, []string{proxy2.Addr()}, nil, "")
	advance()
	waitFor(t, func() bool { return dialer.upCount(fp) >= 2 })
	// The interruption below must be the one the test waits for: wait until
	// proxy2 carries the second link before closing it.
	proxy2.WaitAccepted(t, 1)

	dialer.settings.SetReconnectGrace(time.Second)
	proxy2.Refuse()
	waitFor(t, func() bool { return dialer.downCount(fp) >= 2 })

	advance()
	var doubled bool
	for i := 0; i < 4; i++ {
		if d := advance(); d >= 2500*time.Millisecond {
			doubled = true
		}
	}
	if !doubled {
		t.Fatal("no wait doubled after the second interruption, want the 1s grace to apply")
	}
}

// TestReconnectGraceIsReadAtTheInterruption checks that the grace period is
// stamped when the link goes down: shortening it while it runs leaves the
// waits at link.reconnect_min until the original end.
func TestReconnectGraceIsReadAtTheInterruption(t *testing.T) {
	dialer := newDialHarness(t)
	acceptor := newDialHarness(t)
	SetTestKnobs(dialer.l, TestKnobs{Offset: zeroOffset})
	dialer.settings.SetReconnect(time.Second, 8*time.Second)
	dialer.settings.SetReconnectGrace(10 * time.Second)
	proxy := linktest.NewProxy(t, serveAcceptor(t, acceptor))

	fp := acceptor.peers.Fingerprint()
	dialer.peers.Add(fp, pairing.RoleDialer, "acceptor", proxy.Addr())
	acceptor.peers.Add(dialer.peers.Fingerprint(), pairing.RoleAcceptor, "dialer")
	dialer.start()
	dialer.waitUp(t, fp)

	cutAt := dialer.clock.Now()
	proxy.Refuse()
	waitFor(t, func() bool { return dialer.downCount(fp) >= 1 })

	// One wait inside the grace period is consumed before the grace is
	// shortened; the offset-only first wait is zero here.
	advanceBackoff(t, dialer, fp)

	dialer.settings.SetReconnectGrace(time.Second)

	// The original end is ten seconds after the interruption, so every wait
	// that starts before it stays link.reconnect_min.
	for dialer.clock.Now().Before(cutAt.Add(10 * time.Second)) {
		d := advanceBackoff(t, dialer, fp)
		if d != time.Second {
			t.Fatalf("wait %v after the interruption = %v, want %v", dialer.clock.Now().Sub(cutAt), d, time.Second)
		}
	}
	if d := nextBackoff(t, dialer, fp); d != time.Second {
		t.Fatalf("first wait after the original grace = %v, want %v", d, time.Second)
	}
}

// randomSourceBytes returns a randRead stand-in that hands out values in turn,
// so a test can predict every draw the production path makes.
func randomSourceBytes(values ...uint64) func([]byte) (int, error) {
	var mu sync.Mutex
	i := 0
	return func(b []byte) (int, error) {
		mu.Lock()
		v := values[i%len(values)]
		i++
		mu.Unlock()
		clear(b)
		binary.LittleEndian.PutUint64(b, v)
		return len(b), nil
	}
}

// TestRedialOffsetsComeFromTheRandomSourceThroughAWait checks that the waits the
// dialer arms draw their offsets from the random source over the whole range,
// through the code a wait runs rather than a test-only helper.
func TestRedialOffsetsComeFromTheRandomSourceThroughAWait(t *testing.T) {
	dialer := newDialHarness(t)
	acceptor := newDialHarness(t)
	dialer.settings.SetReconnect(time.Second, 8*time.Second)
	const bound = time.Second / 2
	dialer.l.randRead = randomSourceBytes(0, uint64(bound)/4, uint64(bound)/2, 3*uint64(bound)/4)

	proxy := linktest.NewProxy(t, serveAcceptor(t, acceptor))
	fp := acceptor.peers.Fingerprint()
	dialer.peers.Add(fp, pairing.RoleDialer, "acceptor", proxy.Addr())
	acceptor.peers.Add(dialer.peers.Fingerprint(), pairing.RoleAcceptor, "dialer")
	dialer.start()
	dialer.waitUp(t, fp)
	proxy.Refuse()
	waitFor(t, func() bool { return dialer.downCount(fp) >= 1 })

	// Consume the first wait after the interruption; the waits measured below
	// all start inside the grace period. Teardown publishes PhaseBackoff before
	// waitBackoff publishes the time it ends, so skip that transient.
	st := dialer.waitState(t, fp, "first backoff", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && !st.NextDial.IsZero()
	})
	dialer.clock.Advance(st.NextDial.Sub(dialer.clock.Now()))
	waitFor(t, func() bool {
		next := dialer.state(fp)
		return next.Phase == PhaseBackoff && next.NextDial.After(st.NextDial)
	})

	// Every later wait inside the grace period is link.reconnect_min plus the
	// offset drawn above.
	var low, high bool
	for i := 0; i < 8; i++ {
		d := advanceBackoff(t, dialer, fp)
		offset := d - time.Second
		if offset < 0 || offset >= bound {
			t.Fatalf("wait %d = %v, want link.reconnect_min plus an offset in [0, %v)", i+1, d, bound)
		}
		if offset < bound/4 {
			low = true
		}
		if offset >= 3*bound/4 {
			high = true
		}
	}
	if !low || !high {
		t.Fatalf("offsets cover low=%v high=%v, want both over [0, %v)", low, high, bound)
	}
}

// TestRandomOffsetSpread checks that the replaceable source stays inside its
// bound and covers the range on both sides.
func TestRandomOffsetSpread(t *testing.T) {
	dialer := newDialHarness(t)
	const bound = 500 * time.Millisecond
	var low, high bool
	for i := 0; i < 1000; i++ {
		d := dialer.l.randomOffset(bound)
		if d < 0 || d >= bound {
			t.Fatalf("offset %v outside [0, %v)", d, bound)
		}
		if d < bound/4 {
			low = true
		}
		if d >= 3*bound/4 {
			high = true
		}
	}
	if !low || !high {
		t.Fatalf("offsets cover low=%v high=%v, want both", low, high)
	}
	if got := dialer.l.randomOffset(0); got != 0 {
		t.Fatalf("offset with zero bound = %v, want 0", got)
	}
	SetTestKnobs(dialer.l, TestKnobs{Offset: halfOffset})
	if got := dialer.l.randomOffset(8 * time.Second); got != 4*time.Second {
		t.Fatalf("offset from the replaced source = %v, want 4s", got)
	}
}

// TestPairDialRunsConnAfterDrop checks that a connection PairDial installed
// still runs after Drop removes the record, so Drop's down notification
// completes.
func TestPairDialRunsConnAfterDrop(t *testing.T) {
	dialer, acceptor, addr := pairHarness(t)
	acceptorFP := acceptor.peers.Fingerprint()

	// Drop the peer once the dial loop starts: startDialLoop has already taken
	// the record, and the goroutine it launched has not run the connection yet.
	var dropOnce sync.Once
	SetTestKnobs(dialer.l, TestKnobs{BeforeDialLoop: func() {
		dropOnce.Do(func() { dialer.l.Drop(acceptorFP) })
	}})

	if err := dialer.l.PairDial(context.Background(), addr, nil, linktest.FakePairRun(dialer.peers, "acceptor")); err != nil {
		t.Fatalf("PairDial: %v", err)
	}

	waitFor(t, func() bool { return dialer.downCount(acceptorFP) >= 1 })

	dialed := make(chan error, 1)
	go func() {
		dialed <- dialer.l.PairDial(context.Background(), addr, nil, linktest.FakePairRun(dialer.peers, "acceptor"))
	}()
	select {
	case err := <-dialed:
		if err != nil {
			t.Fatalf("second PairDial: %v", err)
		}
	case <-time.After(eventTimeout):
		t.Fatalf("second PairDial did not return within %v", eventTimeout)
	}
	waitFor(t, func() bool { return dialer.upCount(acceptorFP) >= 2 })

	closed := make(chan struct{})
	go func() {
		dialer.l.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(eventTimeout):
		t.Fatalf("Close did not return within %v", eventTimeout)
	}
}

// TestClosedDialLoopClosesInitialConnection checks that startDialLoop closes an
// initial connection Close never collected before running it.
func TestClosedDialLoopClosesInitialConnection(t *testing.T) {
	h := newDialHarness(t)
	var (
		c       *conn
		handled atomic.Bool
	)
	h.l.HandleState(200, func(Fingerprint, Frame) {
		handled.Store(true)
		c.closeAsync(FailConnectionLost)
	})
	h.l.Close()

	fp := Fingerprint{0xC1}
	c = newConn(nil, nil, peerIdentity{fp: fp}, 8)
	c.in <- &linkpb.Frame{Kind: 200}
	delivered := make(chan struct{})
	close(delivered)
	h.l.startDialLoop(fp, c, delivered, false)

	if handled.Load() {
		t.Fatal("state handler ran after Close returned")
	}
}

// TestStartDialLoopRunsInitialAfterDrop checks that startDialLoop runs an
// initial connection whose record Drop removed before the call: Drop's state
// handler only finishes once the connection runs, so its down notification
// depends on it.
func TestStartDialLoopRunsInitialAfterDrop(t *testing.T) {
	h := newRecordHarness(t)
	peer := Fingerprint{0xD1}
	c := newRecordConn(t, peer, pairing.RoleDialer)
	delivered, ok := h.l.install(peer, pairing.RoleDialer, c, []byte("salt"), h.l.dropGeneration(peer))
	if !ok {
		t.Fatal("install returned false")
	}

	h.l.Drop(peer)
	h.l.startDialLoop(peer, c, delivered, false)

	evs := h.waitCount(t, 2)
	if evs[1].up || evs[1].peer != peer {
		t.Fatalf("second event = %+v, want a down for the dropped peer", evs[1])
	}
}

// TestDropStopsDialLoop checks that Drop removes the record, stops the dial loop
// and cancels its timer.
func TestDropStopsDialLoop(t *testing.T) {
	dialer := newDialHarness(t)
	fp := linktest.NewIdentity(t).Fingerprint
	dialer.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)
	dialer.start()

	dialer.waitState(t, fp, "backoff", func(st LinkState) bool {
		return st.Phase == PhaseBackoff
	})
	before := dialer.dialCount()

	dialer.l.Drop(fp)
	if st := dialer.state(fp); st.Phase != PhaseNone {
		t.Fatalf("phase after Drop = %v, want none", st.Phase)
	}
	dialer.waitWorkers(t)
	if n := dialer.clock.Pending(); n != 0 {
		t.Fatalf("%d fake timers pending after Drop, want none", n)
	}
	dialer.clock.Advance(time.Hour)
	if got := dialer.dialCount(); got != before {
		t.Fatalf("dialed %d more times after Drop, want none", got-before)
	}
}

// TestDialRoundRelayFailureCauses checks that each relay client reason leaves
// the matching LastRelayFailure, carrying the limit and the quota reset time it
// names.
func TestDialRoundRelayFailureCauses(t *testing.T) {
	resets := time.Unix(1_700_003_600, 0)
	cases := []struct {
		name string
		err  *relayclient.Error
		want RelayFailure
	}{
		{
			name: "target not registered",
			err:  &relayclient.Error{Reason: relayclient.TargetNotRegistered, Relay: roundRelayOne},
			want: RelayFailure{Reason: RelayFailTargetNotRegistered, Relay: roundRelayOne},
		},
		{
			name: "relay full",
			err:  &relayclient.Error{Reason: relayclient.RelayFull, Relay: roundRelayOne},
			want: RelayFailure{Reason: RelayFailRelayFull, Relay: roundRelayOne},
		},
		{
			name: "quota exhausted",
			err:  &relayclient.Error{Reason: relayclient.QuotaExhausted, Relay: roundRelayOne, ResetsAt: resets},
			want: RelayFailure{Reason: RelayFailQuotaExhausted, Relay: roundRelayOne, Until: resets},
		},
		{
			name: "user limit with its value",
			err:  &relayclient.Error{Reason: relayclient.UserLimit, Relay: roundRelayOne, Limit: "relayed_connections", LimitValue: 32},
			want: RelayFailure{Reason: RelayFailUserLimit, Relay: roundRelayOne, Limit: "relayed connections", LimitValue: 32},
		},
		{
			name: "user limit names dials to this target per minute",
			err:  &relayclient.Error{Reason: relayclient.UserLimit, Relay: roundRelayOne, Limit: "dials_per_target_per_minute", LimitValue: 10},
			want: RelayFailure{Reason: RelayFailUserLimit, Relay: roundRelayOne, Limit: "dials to this target per minute", LimitValue: 10},
		},
		{
			name: "user limit with an unknown limit",
			err:  &relayclient.Error{Reason: relayclient.UserLimit, Relay: roundRelayOne, Limit: "not_a_limit"},
			want: RelayFailure{Reason: RelayFailUserLimit, Relay: roundRelayOne},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			relays := relaylinktest.NewFakeRelays()
			relays.SetDialError(roundRelayOne, tc.err)
			dialer := newAcceptTestLink(t, "b", relays)
			fp := linktest.NewFakePeers(t).Fingerprint()
			dialer.peers.Add(fp, pairing.RoleDialer, "a", relayCandidateFor(t, roundRelayOne, fp))
			dialer.Start()

			st := waitBackoff(t, dialer.Link, fp, dialer.clock, time.Second)
			if st.LastRelayFailure != tc.want {
				t.Fatalf("LastRelayFailure = %+v, want %+v", st.LastRelayFailure, tc.want)
			}
		})
	}
}

// TestRelayDialWaitCarried checks that a relay client error's DialWaitUntil is
// carried in LastRelayFailure and in the posted FailureReport for a user limit
// and a quota refusal, and left out for another reason.
func TestRelayDialWaitCarried(t *testing.T) {
	wait := time.Unix(1_700_000_600, 0)
	resets := time.Unix(1_700_003_600, 0)
	cases := []struct {
		name string
		err  *relayclient.Error
		want time.Time
	}{
		{
			name: "user limit",
			err:  &relayclient.Error{Reason: relayclient.UserLimit, Relay: roundRelayOne, Limit: "relayed_connections", DialWaitUntil: wait},
			want: wait,
		},
		{
			name: "quota exhausted",
			err:  &relayclient.Error{Reason: relayclient.QuotaExhausted, Relay: roundRelayOne, ResetsAt: resets, DialWaitUntil: wait},
			want: wait,
		},
		{
			name: "relay full carries no wait",
			err:  &relayclient.Error{Reason: relayclient.RelayFull, Relay: roundRelayOne, DialWaitUntil: wait},
			want: time.Time{},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			relays := relaylinktest.NewFakeRelays()
			dialer := newAcceptTestLink(t, "b", relays)
			fp := linktest.NewFakePeers(t).Fingerprint()
			relays.SetDialError(roundRelayOne, tc.err)
			rec := newFailureRecorder()
			dialer.OnFailure(rec.onFailure)
			dialer.peers.Add(fp, pairing.RoleDialer, "a", relayCandidateFor(t, roundRelayOne, fp))
			dialer.Start()

			st := waitBackoff(t, dialer.Link, fp, dialer.clock, time.Second)
			if st.LastRelayFailure.DialWaitUntil != tc.want {
				t.Fatalf("state DialWaitUntil = %v, want %v", st.LastRelayFailure.DialWaitUntil, tc.want)
			}
			got := rec.next(t)
			if got.report.LastRelayFailure.DialWaitUntil != tc.want {
				t.Fatalf("report DialWaitUntil = %v, want %v", got.report.LastRelayFailure.DialWaitUntil, tc.want)
			}
		})
	}
}

// closingRelays is a relay dialer whose returned connections report a relay
// close frame with the configured code once a test closes it, as the relay
// client reports a close the relay sent.
type closingRelays struct {
	*relaylinktest.FakeRelays
	code    int
	trigger chan struct{}
	mu      sync.Mutex
	conns   []*closingConn
}

func newClosingRelays(code int) *closingRelays {
	return &closingRelays{FakeRelays: relaylinktest.NewFakeRelays(), code: code, trigger: make(chan struct{})}
}

func (r *closingRelays) Dial(ctx context.Context, relay, id string, purpose relayclient.Purpose) (net.Conn, error) {
	c, err := r.FakeRelays.Dial(ctx, relay, id, purpose)
	if err != nil {
		return nil, err
	}
	return r.wrap(c), nil
}

// wrap records c so closeAll ends it and its reads report the configured close
// frame. The acceptor's connection comes from Register, not Dial, and is
// wrapped through it as well so both records see the close.
func (r *closingRelays) wrap(c net.Conn) net.Conn {
	cc := &closingConn{Conn: c, relays: r}
	r.mu.Lock()
	r.conns = append(r.conns, cc)
	r.mu.Unlock()
	return cc
}

// closeAll ends every connection Dial returned, whose reads then report the
// configured close frame.
func (r *closingRelays) closeAll() {
	close(r.trigger)
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, c := range r.conns {
		_ = c.Close()
	}
}

type closingConn struct {
	net.Conn
	relays *closingRelays
}

func (c *closingConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if err != nil {
		select {
		case <-c.relays.trigger:
			return 0, &relayclient.CloseError{Code: c.relays.code}
		default:
		}
	}
	return n, err
}

// newRelayedPairWith pairs two Links through one relay made with dialer,
// returning them with the dialer's link to the acceptor.
func newRelayedPairWith(t *testing.T, relays *closingRelays) (dialer, acceptor *acceptTestLink, fpDialer, fpAcceptor Fingerprint) {
	t.Helper()
	dialer = newAcceptTestLink(t, "b", relays)
	acceptor = newAcceptTestLink(t, "a", relays)
	acceptor.peers.SetAccept(linktest.FakePairAccept(acceptor.peers, "dialer"))
	acceptor.Start()
	dialer.Start()

	fpDialer = dialer.peers.Fingerprint()
	fpAcceptor = acceptor.peers.Fingerprint()
	id := relayIDFor(t, roundRelayOne, fpAcceptor)
	relays.Register(roundRelayOne, id, func(c net.Conn) { acceptor.AcceptRelayed(relays.wrap(c), relayclient.PurposeLink) })

	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	if err := dialer.PairDial(ctx, relayaddr.Format(roundRelayOne, id), nil, linktest.FakePairRun(dialer.peers, "acceptor")); err != nil {
		t.Fatalf("PairDial through the relay: %v", err)
	}
	waitFor(t, func() bool {
		return dialer.State(fpAcceptor).Phase == PhaseEstablished &&
			acceptor.State(fpDialer).Phase == PhaseEstablished
	})
	return dialer, acceptor, fpDialer, fpAcceptor
}

// establishRelayedDial establishes a dialer's link to a fresh acceptor through
// one relay whose proxy cut can end the link, and returns the failure recorder,
// the acceptor and the cut.
func establishRelayedDial(t *testing.T, relays *relaylinktest.FakeRelays) (dialer, acceptor *acceptTestLink, rec *failureRecorder, fp Fingerprint, cut *relayCut) {
	t.Helper()
	dialer = newAcceptTestLink(t, "b", relays)
	rec = newFailureRecorder()
	dialer.OnFailure(rec.onFailure)
	var addr string
	acceptor, addr = newListeningAcceptor(t, "a")
	acceptor.peers.Add(dialer.peers.Fingerprint(), pairing.RoleAcceptor, "b")
	fp = acceptor.peers.Fingerprint()
	cut = &relayCut{}
	cut.register(relays, roundRelayOne, relayIDFor(t, roundRelayOne, fp), addr)
	dialer.peers.Add(fp, pairing.RoleDialer, "a", relayCandidateFor(t, roundRelayOne, fp))
	dialer.Start()
	waitEstablished(t, dialer.Link, fp)
	return dialer, acceptor, rec, fp, cut
}

// TestRelayedDialsCarryLinkPurpose checks that a link dial through a relay
// passes the link connection type.
func TestRelayedDialsCarryLinkPurpose(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	establishRelayedDial(t, relays)
	purposes := relays.Purposes()
	if len(purposes) == 0 {
		t.Fatal("no relay dial was made")
	}
	for i, purpose := range purposes {
		if purpose != relayclient.PurposeLink {
			t.Fatalf("dial %d purpose = %q, want link", i, purpose)
		}
	}
}

// TestFailureReportNotRegisteredOnly checks when a round is reported as having
// found only unregistered targets.
func TestFailureReportNotRegisteredOnly(t *testing.T) {
	t.Run("every relay unregistered since before the interruption", func(t *testing.T) {
		relays := relaylinktest.NewFakeRelays()
		dialer, _, rec, _, cut := establishRelayedDial(t, relays)
		relays.SetRegisteredSince(roundRelayOne, dialer.clock.Now().Add(-time.Minute))
		relays.SetDialError(roundRelayOne, &relayclient.Error{Reason: relayclient.TargetNotRegistered, Relay: roundRelayOne})
		cut.cut()

		got := rec.next(t)
		if !got.report.NotRegisteredOnly {
			t.Fatalf("NotRegisteredOnly = false, report = %+v", got.report)
		}
		want := RelayFailure{Reason: RelayFailTargetNotRegistered, Relay: roundRelayOne}
		if got.report.LastRelayFailure != want {
			t.Fatalf("LastRelayFailure = %+v, want %+v", got.report.LastRelayFailure, want)
		}
	})

	twoRelayCases := []struct {
		name  string
		setup func(t *testing.T, dialer *acceptTestLink, relays *relaylinktest.FakeRelays, fp Fingerprint)
	}{
		{
			name: "one registration is zero",
			setup: func(t *testing.T, dialer *acceptTestLink, relays *relaylinktest.FakeRelays, fp Fingerprint) {
				relays.SetRegisteredSince(roundRelayOne, dialer.clock.Now().Add(-time.Minute))
			},
		},
		{
			name: "one registration began after the interruption",
			setup: func(t *testing.T, dialer *acceptTestLink, relays *relaylinktest.FakeRelays, fp Fingerprint) {
				relays.SetRegisteredSince(roundRelayOne, dialer.clock.Now().Add(-time.Minute))
				relays.SetRegisteredSince(roundRelayTwo, dialer.clock.Now().Add(time.Minute))
			},
		},
		{
			name: "one relay fails otherwise",
			setup: func(t *testing.T, dialer *acceptTestLink, relays *relaylinktest.FakeRelays, fp Fingerprint) {
				relays.SetRegisteredSince(roundRelayOne, dialer.clock.Now().Add(-time.Minute))
				relays.SetRegisteredSince(roundRelayTwo, dialer.clock.Now().Add(-time.Minute))
				relays.SetDialError(roundRelayTwo, &relayclient.Error{Reason: relayclient.UserLimit, Relay: roundRelayTwo})
			},
		},
	}
	for _, tc := range twoRelayCases {
		t.Run(tc.name, func(t *testing.T) {
			relays := relaylinktest.NewFakeRelays()
			dialer, _, rec, fp, cut := establishRelayedDial(t, relays)
			dialer.peers.SetCandidates(fp, []string{
				relayCandidateFor(t, roundRelayOne, fp),
				relayCandidateFor(t, roundRelayTwo, fp),
			}, nil, "")
			relays.SetDialError(roundRelayOne, &relayclient.Error{Reason: relayclient.TargetNotRegistered, Relay: roundRelayOne})
			relays.SetDialError(roundRelayTwo, &relayclient.Error{Reason: relayclient.TargetNotRegistered, Relay: roundRelayTwo})
			tc.setup(t, dialer, relays, fp)
			cut.cut()

			got := rec.next(t)
			if got.report.NotRegisteredOnly {
				t.Fatalf("NotRegisteredOnly = true, report = %+v", got.report)
			}
		})
	}

	t.Run("one target is unregistered and another fails after TLS", func(t *testing.T) {
		relays := relaylinktest.NewFakeRelays()
		dialer, acceptor, rec, fp, cut := establishRelayedDial(t, relays)
		dialer.peers.SetCandidates(fp, []string{
			relayCandidateFor(t, roundRelayOne, fp),
			relayCandidateFor(t, roundRelayTwo, fp),
		}, nil, "")
		// Both registrations began before the interruption, so only the
		// attempts' outcomes decide the result.
		relays.SetRegisteredSince(roundRelayOne, dialer.clock.Now().Add(-time.Minute))
		relays.SetRegisteredSince(roundRelayTwo, dialer.clock.Now().Add(-time.Minute))
		relays.SetDialError(roundRelayOne, &relayclient.Error{Reason: relayclient.TargetNotRegistered, Relay: roundRelayOne})
		// The second endpoint completes the TLS handshake and reads the client's
		// HTTP/2 preface, then closes before the Connect stream opens, so the
		// attempt gets past TLS and fails afterwards.
		relays.Register(roundRelayTwo, relayIDFor(t, roundRelayTwo, fp), func(c net.Conn) {
			srv := tls.Server(newBufferedWriteConn(c), acceptor.peers.TLSConfig())
			if err := srv.Handshake(); err != nil {
				_ = srv.Close()
				return
			}
			_ = srv.SetReadDeadline(time.Now().Add(eventTimeout))
			_, _ = io.ReadFull(srv, make([]byte, len("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")))
			_ = srv.Close()
		})
		cut.cut()

		got := rec.next(t)
		if got.report.NotRegisteredOnly {
			t.Fatalf("NotRegisteredOnly = true, report = %+v", got.report)
		}
	})

	t.Run("no relay was tried", func(t *testing.T) {
		relays := relaylinktest.NewFakeRelays()
		dialer, _, rec, fp, cut := establishRelayedDial(t, relays)
		dialer.peers.SetCandidates(fp, []string{
			relayCandidateFor(t, roundRelayOne, fp),
			relayCandidateFor(t, roundRelayTwo, fp),
		}, nil, "")
		relays.SetUsable(roundRelayOne, false)
		relays.SetUsable(roundRelayTwo, false)
		cut.cut()

		got := rec.next(t)
		if got.report.NotRegisteredOnly {
			t.Fatalf("NotRegisteredOnly = true, report = %+v", got.report)
		}
	})

	t.Run("round before the first link", func(t *testing.T) {
		relays := relaylinktest.NewFakeRelays()
		dialer := newAcceptTestLink(t, "b", relays)
		rec := newFailureRecorder()
		dialer.OnFailure(rec.onFailure)
		fp := linktest.NewFakePeers(t).Fingerprint()
		relays.SetRegisteredSince(roundRelayOne, dialer.clock.Now().Add(-time.Minute))
		dialer.peers.Add(fp, pairing.RoleDialer, "a", relayCandidateFor(t, roundRelayOne, fp))
		dialer.Start()

		got := rec.next(t)
		if got.report.NotRegisteredOnly {
			t.Fatalf("NotRegisteredOnly = true, report = %+v", got.report)
		}
		if got.report.LastRelayFailure.Reason != RelayFailTargetNotRegistered {
			t.Fatalf("LastRelayFailure = %+v, want target not registered", got.report.LastRelayFailure)
		}
	})
}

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

// TestDialRoundRechecksRelayUsableAfterSlotWait checks that a round waiting for
// a slot asks Relays.Usable again when its attempts start: a relay disabled
// while it waited is skipped and a relay enabled while it waited is dialed.
func TestDialRoundRechecksRelayUsableAfterSlotWait(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	dialer := newAcceptTestLink(t, "a", relays)
	SetTestKnobs(dialer.Link, TestKnobs{Offset: zeroOffset})
	dialer.settings.SetReconnect(time.Second, time.Second)
	dialer.settings.SetRedialFor(10 * time.Second)

	holderFP := linktest.NewFakePeers(t).Fingerprint()
	dialer.peers.Add(holderFP, pairing.RoleAcceptor, "holder")
	dialer.mu.Lock()
	holder := dialer.ensureRecord(holderFP, pairing.RoleAcceptor, PhaseWaiting)
	dialer.mu.Unlock()
	held := holdRoundSlots(t, dialer.Link, holder, roundSlotLimit)
	t.Cleanup(func() { releaseSlotReleases(held) })

	relays.SetUsable(roundRelayOne, true)
	relays.SetUsable(roundRelayTwo, false)
	relays.SetDialError(roundRelayOne, &relayclient.Error{Reason: relayclient.TargetNotRegistered, Relay: roundRelayOne})
	relays.SetDialError(roundRelayTwo, &relayclient.Error{Reason: relayclient.TargetNotRegistered, Relay: roundRelayTwo})
	dialer.Start()
	fp := linktest.NewFakePeers(t).Fingerprint()
	dialer.peers.Add(fp, pairing.RoleDialer, "peer",
		relayCandidateFor(t, roundRelayOne, fp),
		relayCandidateFor(t, roundRelayTwo, fp))
	// Track starts a round without the startup test, so both relays reach the
	// slot wait and only the recheck after it decides which one is dialed.
	dialer.Track(fp)
	waitFor(t, func() bool {
		_, waiters := slotCounts(dialer.Link)
		return waiters == 1
	})

	relays.SetUsable(roundRelayOne, false)
	relays.SetUsable(roundRelayTwo, true)
	held[0]()
	waitFor(t, func() bool { return dialer.State(fp).Phase == PhaseBackoff })
	if got := relays.DialCount(roundRelayOne); got != 0 {
		t.Fatalf("relay disabled during the slot wait was dialed %d times, want 0", got)
	}
	if got := relays.DialCount(roundRelayTwo); got != 1 {
		t.Fatalf("relay enabled during the slot wait was dialed %d times, want 1", got)
	}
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
		want := RelayFailure{Reason: RelayFailTargetNotRegistered, Relay: roundRelayOne}
		if st.LastRelayFailure != want {
			t.Fatalf("LastRelayFailure = %+v, want %+v", st.LastRelayFailure, want)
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

// dialOrder records the order in which a dialer tries addresses: direct ones
// from the OnDial knob and relay ones from recordingRelays.
type dialOrder struct {
	mu    sync.Mutex
	addrs []string
}

func (o *dialOrder) add(addr string) {
	o.mu.Lock()
	o.addrs = append(o.addrs, addr)
	o.mu.Unlock()
}

func (o *dialOrder) count() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.addrs)
}

func (o *dialOrder) from(n int) []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]string(nil), o.addrs[n:]...)
}

// recordingRelays records every relay dial in a dialOrder before delegating to
// the fake relay.
type recordingRelays struct {
	*relaylinktest.FakeRelays
	order *dialOrder
}

func (r *recordingRelays) Dial(ctx context.Context, relay, id string, purpose relayclient.Purpose) (net.Conn, error) {
	r.order.add(relayaddr.Format(relay, id))
	return r.FakeRelays.Dial(ctx, relay, id, purpose)
}

// relayCut registers a relay endpoint that joins dials to a TCP listener and
// keeps the relay-side connections so a test can end an established relayed
// link.
type relayCut struct {
	mu    sync.Mutex
	conns []net.Conn
}

func (c *relayCut) register(relays *relaylinktest.FakeRelays, relay, id, target string) {
	relays.Register(relay, id, func(conn net.Conn) {
		c.mu.Lock()
		c.conns = append(c.conns, conn)
		c.mu.Unlock()
		upstream, err := net.Dial("tcp", target)
		if err != nil {
			_ = conn.Close()
			return
		}
		go func() {
			_, _ = io.Copy(upstream, conn)
			_ = upstream.Close()
		}()
		_, _ = io.Copy(conn, upstream)
		_ = conn.Close()
	})
}

func (c *relayCut) cut() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, conn := range c.conns {
		_ = conn.Close()
	}
	c.conns = nil
}

// relayDialFixture establishes a relayed link between a dialer and an acceptor,
// records every address the dialer tries, and keeps what a test needs to end
// the link and observe the next round.
type relayDialFixture struct {
	dialer   *acceptTestLink
	acceptor *acceptTestLink
	fp       Fingerprint
	direct   string
	relay    string
	relays   *relaylinktest.FakeRelays
	order    *dialOrder
	cut      relayCut
}

func newRelayDialFixture(t *testing.T) *relayDialFixture {
	t.Helper()
	relays := relaylinktest.NewFakeRelays()
	order := &dialOrder{}
	dialer := newAcceptTestLink(t, "b", &recordingRelays{FakeRelays: relays, order: order})
	SetTestKnobs(dialer.Link, TestKnobs{OnDial: order.add})
	acceptor, addr := newListeningAcceptor(t, "a")
	acceptor.peers.Add(dialer.peers.Fingerprint(), pairing.RoleAcceptor, "b")

	f := &relayDialFixture{
		dialer:   dialer,
		acceptor: acceptor,
		fp:       acceptor.peers.Fingerprint(),
		direct:   failingDirectAddr(t),
		relays:   relays,
		order:    order,
	}
	f.relay = relayCandidateFor(t, roundRelayOne, f.fp)
	f.cut.register(relays, roundRelayOne, relayIDFor(t, roundRelayOne, f.fp), addr)
	dialer.peers.Add(f.fp, pairing.RoleDialer, "a", f.direct, f.relay)
	dialer.Start()
	waitEstablished(t, dialer.Link, f.fp)
	return f
}

// endLink makes every relay dial fail and closes the established relayed
// connection, so the next round fails at every candidate; it returns the
// position in the dial order where that round begins.
func (f *relayDialFixture) endLink() int {
	start := f.order.count()
	f.relays.SetDialError(roundRelayOne, &relayclient.Error{Reason: relayclient.UserLimit, Relay: roundRelayOne})
	f.cut.cut()
	return start
}

func (f *relayDialFixture) waitDials(t *testing.T, from, n int) []string {
	t.Helper()
	waitFor(t, func() bool { return f.order.count() >= from+n })
	return f.order.from(from)
}

// TestDialRoundLastLinkAddressFirstWithinGrace checks REQ-relay-014: a round
// that starts inside link.reconnect_grace tries the address of the last link
// first, even when it is a relay address, and tries it only once.
func TestDialRoundLastLinkAddressFirstWithinGrace(t *testing.T) {
	f := newRelayDialFixture(t)
	start := f.endLink()

	got := f.waitDials(t, start, 2)
	want := []string{f.relay, f.direct}
	if !slices.Equal(got, want) {
		t.Fatalf("dial order after the link ended = %v, want %v", got, want)
	}
}

// TestDialRoundGraceLastNotACandidateKeepsTodayOrder checks that a last
// connected relay address no longer among the candidates is not moved to the
// front of the round: the grace special case needs it to be a candidate, so the
// round keeps today's order, which still tries it first among the relay
// addresses.
func TestDialRoundGraceLastNotACandidateKeepsTodayOrder(t *testing.T) {
	f := newRelayDialFixture(t)
	start := f.order.count()
	otherDirect := failingDirectAddr(t)
	otherRelay := relayCandidateFor(t, roundRelayTwo, f.fp)
	f.dialer.peers.SetCandidates(f.fp, []string{otherDirect, otherRelay}, nil, f.relay)
	f.relays.SetDialError(roundRelayOne, &relayclient.Error{Reason: relayclient.UserLimit, Relay: roundRelayOne})
	f.relays.SetDialError(roundRelayTwo, &relayclient.Error{Reason: relayclient.UserLimit, Relay: roundRelayTwo})
	f.cut.cut()

	got := f.waitDials(t, start, 3)
	want := []string{otherDirect, f.relay, otherRelay}
	if !slices.Equal(got, want) {
		t.Fatalf("dial order = %v, want %v", got, want)
	}
}

// TestDialRoundGraceUnusableRelayKeepsOrder checks that a relay address the
// relay dialer reports unusable is not moved to the front of the round and is
// not dialed.
func TestDialRoundGraceUnusableRelayKeepsOrder(t *testing.T) {
	f := newRelayDialFixture(t)
	start := f.order.count()
	relayDials := f.relays.DialCount(roundRelayOne)
	f.relays.SetUsable(roundRelayOne, false)
	f.relays.SetDialError(roundRelayOne, &relayclient.Error{Reason: relayclient.UserLimit, Relay: roundRelayOne})
	f.cut.cut()

	got := f.waitDials(t, start, 1)
	if !slices.Equal(got, []string{f.direct}) {
		t.Fatalf("dial order = %v, want only the direct candidate", got)
	}
	if n := f.relays.DialCount(roundRelayOne); n != relayDials {
		t.Fatalf("relay dialed %d more times, want none while unusable", n-relayDials)
	}
}

// TestDialRoundOutsideGraceKeepsOrder checks that a round that starts after
// link.reconnect_grace has passed tries the direct candidates first.
func TestDialRoundOutsideGraceKeepsOrder(t *testing.T) {
	f := newRelayDialFixture(t)
	f.dialer.settings.SetReconnectGrace(500 * time.Millisecond)
	start := f.endLink()

	first := f.waitDials(t, start, 2)
	if !slices.Equal(first, []string{f.relay, f.direct}) {
		t.Fatalf("dial order inside the grace period = %v, want the relay first", first)
	}
	waitBackoff(t, f.dialer.Link, f.fp, f.dialer.clock, time.Second)

	next := f.order.count()
	f.dialer.clock.Advance(time.Second)
	second := f.waitDials(t, next, 2)
	want := []string{f.direct, f.relay}
	if !slices.Equal(second, want) {
		t.Fatalf("dial order outside the grace period = %v, want %v", second, want)
	}
}

// TestDialRoundClosesStaleConnectionBeforeHello checks that a dial round that
// finds an installed connection after TLS closes the new connection before any
// Hello, so the scripted responder receives no frame.
func TestDialRoundClosesStaleConnectionBeforeHello(t *testing.T) {
	server := newDialHarness(t)
	opener := newDialHarness(t)
	gotFrame := make(chan *linkpb.Frame, 1)
	addr := serveAcceptorWith(t, server, func(c *conn, _ *trackedConn) {
		f, err := c.recv(context.Background())
		if err == nil {
			gotFrame <- f
		}
		<-c.done()
	})
	server.peers.Add(opener.peers.Fingerprint(), pairing.RoleAcceptor, "opener")
	fpServer := server.peers.Fingerprint()
	opener.peers.Add(fpServer, pairing.RoleDialer, "server", addr)

	var once sync.Once
	SetTestKnobs(opener.l, TestKnobs{OnDial: func(string) {
		once.Do(func() {
			stale := newRecordConn(t, fpServer, pairing.RoleDialer)
			stale.markStateDone()
			opener.l.mu.Lock()
			rec := opener.l.records[fpServer]
			if rec != nil {
				rec.conn = stale
				rec.phase = PhaseEstablished
			}
			opener.l.mu.Unlock()
		})
	}})
	opener.l.mu.Lock()
	recO := opener.l.ensureRecord(fpServer, pairing.RoleDialer, PhaseWaiting)
	opener.l.mu.Unlock()

	if outcome := opener.l.dialRound(context.Background(), recO); outcome != roundRejected {
		t.Fatalf("dialRound outcome = %v, want roundRejected", outcome)
	}
	select {
	case f := <-gotFrame:
		t.Fatalf("the responder received frame kind %d, want no frame before Hello", f.GetKind())
	case <-time.After(200 * time.Millisecond):
	}
}

// TestStartupDialDialerDialsOnlyPassingCandidatesAndStops checks that every
// round of the redial window that began at Start applies the startup test and
// that the record stops when the window ends.
func TestStartupDialDialerDialsOnlyPassingCandidatesAndStops(t *testing.T) {
	h := refusingHarness(t)
	SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset, LocalNets: emptyLocalNets})
	h.settings.SetReconnect(time.Second, 4*time.Second)
	h.settings.SetRedialFor(10 * time.Second)
	fp := linktest.NewIdentity(t).Fingerprint
	h.peers.Add(fp, pairing.RoleDialer, "peer", "10.0.0.5:17443", unreachableAddr)

	start := h.clock.Now()
	h.start()
	h.waitDialCount(t, 1)
	st := h.waitState(t, fp, "backoff after round 1", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.Equal(start.Add(time.Second))
	})
	if !st.RedialUntil.Equal(start.Add(10 * time.Second)) {
		t.Fatalf("RedialUntil = %v, want %v", st.RedialUntil, start.Add(10*time.Second))
	}

	steps := []struct {
		advance time.Duration
		dials   int
		next    time.Time
	}{
		{time.Second, 2, start.Add(3 * time.Second)},
		{2 * time.Second, 3, start.Add(7 * time.Second)},
		{4 * time.Second, 4, start.Add(10 * time.Second)},
	}
	for _, step := range steps {
		h.clock.Advance(step.advance)
		h.waitDialCount(t, step.dials)
		h.waitState(t, fp, "backoff after the next round", func(st LinkState) bool {
			return st.Phase == PhaseBackoff && st.NextDial.Equal(step.next)
		})
	}
	// The wait after the fourth round would end at start+11s, but the window
	// ends at start+10s.
	h.clock.Advance(3 * time.Second)
	st = h.waitState(t, fp, "stopped at the window end", func(st LinkState) bool {
		return st.Phase == PhaseStopped
	})
	if !st.StoppedSince.Equal(start.Add(10 * time.Second)) {
		t.Fatalf("StoppedSince = %v, want %v", st.StoppedSince, start.Add(10*time.Second))
	}
	for _, addr := range h.dialedAddrs() {
		if addr != unreachableAddr {
			t.Fatalf("dialed %q, want only the address passing the startup test", addr)
		}
	}
	h.clock.Advance(time.Minute)
	time.Sleep(20 * time.Millisecond)
	if got := h.dialCount(); got != 4 {
		t.Fatalf("dial attempts after the window ended = %d, want 4", got)
	}
}

// TestStartupDialDialerTriesRelationshipAddress checks that an address recorded
// with the relationship passes the startup test and is dialed.
func TestStartupDialDialerTriesRelationshipAddress(t *testing.T) {
	h := refusingHarness(t)
	SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset, LocalNets: emptyLocalNets})
	h.settings.SetRedialFor(time.Second)
	fp := linktest.NewIdentity(t).Fingerprint
	const privateAddr = "10.9.8.7:17443"
	h.peers.Add(fp, pairing.RoleDialer, "peer")
	h.peers.SetCandidates(fp, []string{privateAddr}, []string{privateAddr}, "")

	h.start()
	h.waitDialCount(t, 1)
	if got := h.dialedAddrs(); len(got) != 1 || got[0] != privateAddr {
		t.Fatalf("dialed %v, want the relationship address %s", got, privateAddr)
	}
}
