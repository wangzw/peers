package link

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"reflect"
	"strings"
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

type hsEvent struct {
	up   bool
	peer Fingerprint
	salt []byte
}

type hsResult struct {
	delivered <-chan struct{}
	ok        bool
}

type hsPairFirst struct {
	kind    uint32
	payload []byte
	err     error
}

type hsDialResult struct {
	salt        []byte
	failure     FailReason
	peerVersion uint32
	err         error
}

type hsBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *hsBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *hsBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type handshakeHarness struct {
	l        *Link
	peers    *linktest.FakePeers
	settings *linktest.FakeSettings
	clock    *linktest.FakeClock
	log      *hsBuffer

	mu     sync.Mutex
	events []hsEvent
}

func newHandshakeHarness(t *testing.T) *handshakeHarness {
	t.Helper()
	return newHandshakeHarnessWith(t,
		linktest.NewFakePeers(t),
		linktest.NewFakeSettings("self"),
		linktest.NewFakeClock(time.Unix(1700000000, 0)))
}

func newHandshakeHarnessWith(t *testing.T, peers *linktest.FakePeers, settings *linktest.FakeSettings, clock *linktest.FakeClock) *handshakeHarness {
	t.Helper()
	logBuf := new(hsBuffer)
	l, err := New(Options{
		Peers:    peers,
		Settings: settings,
		Clock:    clock,
		Logger:   slog.New(slog.NewTextHandler(logBuf, nil)),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	h := &handshakeHarness{l: l, peers: peers, settings: settings, clock: clock, log: logBuf}
	l.Subscribe(h.onUp, h.onDown)
	l.notifier.start()
	t.Cleanup(l.notifier.stop)
	return h
}

func (h *handshakeHarness) onUp(peer Fingerprint, salt []byte) {
	h.mu.Lock()
	h.events = append(h.events, hsEvent{up: true, peer: peer, salt: append([]byte(nil), salt...)})
	h.mu.Unlock()
}

func (h *handshakeHarness) onDown(peer Fingerprint) {
	h.mu.Lock()
	h.events = append(h.events, hsEvent{peer: peer})
	h.mu.Unlock()
}

func (h *handshakeHarness) waitEvents(t *testing.T, n int) []hsEvent {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		h.mu.Lock()
		evs := append([]hsEvent(nil), h.events...)
		h.mu.Unlock()
		if len(evs) >= n {
			return evs
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d events, got %+v", n, evs)
		}
		time.Sleep(time.Millisecond)
	}
}

func (h *handshakeHarness) eventCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.events)
}

func (h *handshakeHarness) newConn(t *testing.T, fp Fingerprint) (c *conn, local, peer *pipeEnd) {
	t.Helper()
	return h.newConnFrom(t, fp, "127.0.0.1:1")
}

func (h *handshakeHarness) newConnFrom(t *testing.T, fp Fingerprint, remote string) (c *conn, local, peer *pipeEnd) {
	t.Helper()
	local, peer = newPipe(t)
	c = newConn(local, func() {}, peerIdentity{fp: fp, pub: make([]byte, 32), remote: remote}, 8)
	c.start()
	return c, local, peer
}

func (h *handshakeHarness) serve(c *conn, tr *trackedConn) <-chan hsResult {
	ch := make(chan hsResult, 1)
	go func() {
		delivered, ok := h.l.serveInbound(c, tr)
		ch <- hsResult{delivered: delivered, ok: ok}
	}()
	return ch
}

func waitHSResult(t *testing.T, ch <-chan hsResult) hsResult {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(eventTimeout):
		t.Fatal("serveInbound did not return")
		return hsResult{}
	}
}

func hsSend(t *testing.T, p *pipeEnd, f *linkpb.Frame) {
	t.Helper()
	if err := p.Send(f); err != nil {
		t.Fatalf("send frame: %v", err)
	}
}

func hsRecv(t *testing.T, p *pipeEnd) *linkpb.Frame {
	t.Helper()
	type result struct {
		f   *linkpb.Frame
		err error
	}
	ch := make(chan result, 1)
	go func() {
		f, err := p.Recv()
		ch <- result{f: f, err: err}
	}()
	select {
	case r := <-ch:
		if r.err != nil {
			t.Fatalf("recv frame: %v", r.err)
		}
		return r.f
	case <-time.After(eventTimeout):
		t.Fatal("timed out receiving a frame")
		return nil
	}
}

func hsWaitClosed(t *testing.T, c *conn) {
	t.Helper()
	select {
	case <-c.done():
	case <-time.After(eventTimeout):
		t.Fatal("connection was not closed")
	}
}

func hsNonce(b byte) []byte { return bytes.Repeat([]byte{b}, nonceSize) }

func hsAssertNotClosed(t *testing.T, c *conn) {
	t.Helper()
	select {
	case <-c.done():
		t.Fatal("connection closed before the linger deadline")
	default:
	}
}

func hsDial(t *testing.T, l *Link, c *conn) <-chan hsDialResult {
	t.Helper()
	ch := make(chan hsDialResult, 1)
	go func() {
		salt, failure, peerVersion, err := l.openerHandshake(c)
		ch <- hsDialResult{salt: salt, failure: failure, peerVersion: peerVersion, err: err}
	}()
	return ch
}

func waitHSDial(t *testing.T, ch <-chan hsDialResult) hsDialResult {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(eventTimeout):
		t.Fatal("openerHandshake did not return")
		return hsDialResult{}
	}
}

func hsAddAcceptor(peers *linktest.FakePeers, fp Fingerprint, alias string) {
	peers.Add(fp, pairing.RoleAcceptor, alias)
}

// TestREQBrokerPairing015_UnknownFingerprintRejected checks that an unknown
// peer is refused without learning the local alias or advertised addresses.
func TestREQBrokerPairing015_UnknownFingerprintRejected(t *testing.T) {
	h := newHandshakeHarness(t)
	peer := Fingerprint{0xA1}
	c, local, p := h.newConn(t, peer)
	res := h.serve(c, nil)

	hsSend(t, p, encodeHello(linkpb.ProtocolVersion, "stranger", hsNonce(1), nil))
	rej := hsRecv(t, p)
	if rej.GetKind() != linkpb.KindReject {
		t.Fatalf("first reply kind = %d, want reject", rej.GetKind())
	}
	reason, err := decodeReject(rej)
	if err != nil {
		t.Fatalf("decode reject: %v", err)
	}
	if reason != linkpb.RejectReason_REJECT_REASON_NOT_A_PEER {
		t.Fatalf("reject reason = %v, want not a peer", reason)
	}
	hsAssertNotClosed(t, c)

	h.clock.Advance(h.l.rejectLinger)
	hsWaitClosed(t, c)
	if got := len(local.sent()); got != 1 {
		t.Fatalf("link sent %d frames to the unknown peer, want exactly the reject", got)
	}

	if r := waitHSResult(t, res); r.ok {
		t.Fatal("unknown fingerprint was installed")
	}

	ev := h.settings.WaitEvent(t, config.EventConnectionRejected)
	if ev.Peer == nil || ev.Peer.Fingerprint != [32]byte(peer) {
		t.Fatalf("audit Peer = %+v, want fingerprint %x", ev.Peer, peer)
	}
	if obs := h.peers.Observed(peer); len(obs.Aliases) != 0 || len(obs.PeerAddresses) != 0 || len(obs.Connected) != 0 {
		t.Fatalf("unexpected observations of an unknown peer: %+v", obs)
	}
	if state := h.l.State(peer); state.Phase != PhaseNone {
		t.Fatalf("unknown peer state = %+v, want none", state)
	}
}

// TestUnknownFingerprintNonHelloFirstFrameRejected checks that an arbitrary
// first kind is answered the same way and leaves an audit record.
func TestUnknownFingerprintNonHelloFirstFrameRejected(t *testing.T) {
	h := newHandshakeHarness(t)
	peer := Fingerprint{0xA2}
	c, _, p := h.newConn(t, peer)
	res := h.serve(c, nil)

	hsSend(t, p, &linkpb.Frame{Kind: 200})
	rej := hsRecv(t, p)
	reason, err := decodeReject(rej)
	if err != nil {
		t.Fatalf("decode reject: %v", err)
	}
	if reason != linkpb.RejectReason_REJECT_REASON_NOT_A_PEER {
		t.Fatalf("reject reason = %v, want not a peer", reason)
	}

	h.clock.Advance(h.l.rejectLinger)
	hsWaitClosed(t, c)
	if r := waitHSResult(t, res); r.ok {
		t.Fatal("connection with an unknown peer was installed")
	}
	ev := h.settings.WaitEvent(t, config.EventConnectionRejected)
	if ev.Peer == nil || ev.Peer.Fingerprint != [32]byte(peer) {
		t.Fatalf("audit Peer = %+v, want fingerprint %x", ev.Peer, peer)
	}
}

// TestNothingSentBeforeFirstFrame checks that the accepting side stays silent
// until the peer identifies itself.
func TestNothingSentBeforeFirstFrame(t *testing.T) {
	h := newHandshakeHarness(t)
	peer := Fingerprint{0xA3}
	hsAddAcceptor(h.peers, peer, "peer")
	c, local, p := h.newConn(t, peer)
	res := h.serve(c, nil)

	select {
	case <-local.recvWaiting():
	case <-time.After(eventTimeout):
		t.Fatal("the link did not start reading the first frame")
	}
	if sent := local.sent(); len(sent) != 0 {
		t.Fatalf("the link sent %d frames before the first frame arrived", len(sent))
	}

	hsSend(t, p, encodeHello(linkpb.ProtocolVersion, "peer", hsNonce(2), nil))
	hello := hsRecv(t, p)
	if hello.GetKind() != linkpb.KindHello {
		t.Fatalf("reply kind = %d, want hello", hello.GetKind())
	}
	r := waitHSResult(t, res)
	if !r.ok {
		t.Fatal("handshake failed")
	}
	<-r.delivered
	h.waitEvents(t, 1)
}

// TestRoleMismatchRejected checks that a peer this Broker dials is not accepted
// as an inbound link.
func TestRoleMismatchRejected(t *testing.T) {
	h := newHandshakeHarness(t)
	peer := Fingerprint{0xA4}
	h.peers.Add(peer, pairing.RoleDialer, "peer")
	c, _, p := h.newConn(t, peer)
	res := h.serve(c, nil)

	hsSend(t, p, encodeHello(linkpb.ProtocolVersion, "peer", hsNonce(3), nil))
	rej := hsRecv(t, p)
	reason, err := decodeReject(rej)
	if err != nil {
		t.Fatalf("decode reject: %v", err)
	}
	if reason != linkpb.RejectReason_REJECT_REASON_ROLE_MISMATCH {
		t.Fatalf("reject reason = %v, want role mismatch", reason)
	}
	if !strings.Contains(h.log.String(), "dial") {
		t.Fatalf("role mismatch was not logged: %s", h.log.String())
	}

	h.clock.Advance(h.l.rejectLinger)
	hsWaitClosed(t, c)
	if r := waitHSResult(t, res); r.ok {
		t.Fatal("role mismatch was installed")
	}
	if evs := h.settings.Events(); len(evs) != 0 {
		t.Fatalf("role mismatch wrote audit events: %+v", evs)
	}
	if n := h.eventCount(); n != 0 {
		t.Fatalf("role mismatch produced %d notifications", n)
	}
}

// TestRejectLingerExitsWhenLinkCloses checks that closing the Link ends the
// reject linger goroutine and leaves no timer pending.
func TestRejectLingerExitsWhenLinkCloses(t *testing.T) {
	h := newHandshakeHarness(t)
	exited := make(chan struct{})
	var exitOnce sync.Once
	SetTestKnobs(h.l, TestKnobs{
		RejectLinger: time.Hour,
		OnRejectLingerExit: func() {
			exitOnce.Do(func() { close(exited) })
		},
	})

	peer := Fingerprint{0xB1}
	h.peers.Add(peer, pairing.RoleDialer, "peer")
	c, _, p := h.newConn(t, peer)
	res := h.serve(c, nil)

	hsSend(t, p, encodeHello(linkpb.ProtocolVersion, "peer", hsNonce(21), nil))
	rej := hsRecv(t, p)
	reason, err := decodeReject(rej)
	if err != nil {
		t.Fatalf("decode reject: %v", err)
	}
	if reason != linkpb.RejectReason_REJECT_REASON_ROLE_MISMATCH {
		t.Fatalf("reject reason = %v, want role mismatch", reason)
	}
	h.clock.WaitPending(t, 1)

	h.l.Close()

	select {
	case <-exited:
	case <-time.After(eventTimeout):
		t.Fatalf("reject linger goroutine did not exit within %v of Close", eventTimeout)
	}
	if n := h.clock.Pending(); n != 0 {
		t.Fatalf("%d timers still pending after the linger goroutine exited, want none", n)
	}
	hsWaitClosed(t, c)
	if r := waitHSResult(t, res); r.ok {
		t.Fatal("role mismatch was installed")
	}
}

// TestVersionMismatchRejected checks that the accepting side refuses a
// different protocol version, stays waiting, and records the peer's version.
func TestVersionMismatchRejected(t *testing.T) {
	h := newHandshakeHarness(t)
	peer := Fingerprint{0xA5}
	hsAddAcceptor(h.peers, peer, "peer")
	h.l.mu.Lock()
	h.l.ensureRecord(peer, pairing.RoleAcceptor, PhaseWaiting)
	h.l.mu.Unlock()

	c, _, p := h.newConn(t, peer)
	res := h.serve(c, nil)

	hsSend(t, p, encodeHello(linkpb.ProtocolVersion+1, "peer", hsNonce(4), nil))
	rej := hsRecv(t, p)
	reason, err := decodeReject(rej)
	if err != nil {
		t.Fatalf("decode reject: %v", err)
	}
	if reason != linkpb.RejectReason_REJECT_REASON_PROTOCOL_VERSION_INCOMPATIBLE {
		t.Fatalf("reject reason = %v, want version incompatible", reason)
	}
	if r := waitHSResult(t, res); r.ok {
		t.Fatal("version mismatch was installed")
	}

	state := h.l.State(peer)
	if state.Phase != PhaseWaiting {
		t.Fatalf("phase = %v, want waiting", state.Phase)
	}
	if state.LastFailure != FailVersionIncompatible {
		t.Fatalf("last failure = %v, want version incompatible", state.LastFailure)
	}
	if state.PeerVersion != linkpb.ProtocolVersion+1 {
		t.Fatalf("peer version = %d, want %d", state.PeerVersion, linkpb.ProtocolVersion+1)
	}
	logs := h.log.String()
	local := fmt.Sprintf("local=%d", linkpb.ProtocolVersion)
	peerVersion := fmt.Sprintf("peer_version=%d", linkpb.ProtocolVersion+1)
	if !strings.Contains(logs, "protocol version mismatch") ||
		!strings.Contains(logs, local) || !strings.Contains(logs, peerVersion) {
		t.Fatalf("version mismatch log does not name both versions: %s", logs)
	}
}

// TestREQBrokerConfig030_AcceptorHelloCarriesAddresses checks the acceptor's
// Hello content and that it hands the dialer's address list to the peer table.
func TestREQBrokerConfig030_AcceptorHelloCarriesAddresses(t *testing.T) {
	h := newHandshakeHarness(t)
	peer := Fingerprint{0xA6}
	hsAddAcceptor(h.peers, peer, "peer")
	advertised := []config.AdvertisedAddr{
		{Kind: config.AdvertisedKindDirect, Addr: "192.0.2.20:17443"},
		{Kind: config.AdvertisedKindDirect, Addr: "b.vpn.example:17443"},
	}
	h.settings.SetAlias("self")
	h.settings.SetAdvertised(advertised)

	c, _, p := h.newConn(t, peer)
	res := h.serve(c, nil)

	hsSend(t, p, encodeHello(linkpb.ProtocolVersion, "peer-alias", hsNonce(5), []config.AdvertisedAddr{
		{Kind: config.AdvertisedKindDirect, Addr: "198.51.100.9:1"},
	}))
	f := hsRecv(t, p)
	hello, err := decodeHello(f)
	if err != nil {
		t.Fatalf("decode hello: %v", err)
	}
	if hello.GetAlias() != "self" {
		t.Fatalf("hello alias = %q, want self", hello.GetAlias())
	}
	if len(hello.GetNonce()) != nonceSize {
		t.Fatalf("hello nonce is %d bytes, want %d", len(hello.GetNonce()), nonceSize)
	}
	if got := addrsFromPB(hello.GetAdvertisedAddresses()); !reflect.DeepEqual(got, advertised) {
		t.Fatalf("advertised addresses = %+v, want %+v", got, advertised)
	}

	obs := h.peers.Observed(peer)
	if len(obs.Aliases) != 1 || obs.Aliases[0] != "peer-alias" {
		t.Fatalf("observed aliases = %+v, want [peer-alias]", obs.Aliases)
	}
	dialerList := []config.AdvertisedAddr{
		{Kind: config.AdvertisedKindDirect, Addr: "198.51.100.9:1"},
	}
	if len(obs.PeerAddresses) != 1 || !reflect.DeepEqual(obs.PeerAddresses[0], dialerList) {
		t.Fatalf("observed peer addresses = %+v, want [%+v]", obs.PeerAddresses, dialerList)
	}

	r := waitHSResult(t, res)
	if !r.ok {
		t.Fatal("handshake failed")
	}
	<-r.delivered
	h.waitEvents(t, 1)
}

// TestSaltIsDialerNonceThenAcceptorNonce checks the salt order.
func TestSaltIsDialerNonceThenAcceptorNonce(t *testing.T) {
	h := newHandshakeHarness(t)
	peer := Fingerprint{0xA7}
	hsAddAcceptor(h.peers, peer, "peer")
	peerNonce := hsNonce(0x11)

	c, _, p := h.newConn(t, peer)
	res := h.serve(c, nil)
	hsSend(t, p, encodeHello(linkpb.ProtocolVersion, "peer", peerNonce, nil))
	hello, err := decodeHello(hsRecv(t, p))
	if err != nil {
		t.Fatalf("decode hello: %v", err)
	}
	r := waitHSResult(t, res)
	if !r.ok {
		t.Fatal("handshake failed")
	}
	<-r.delivered

	evs := h.waitEvents(t, 1)
	want := append(append([]byte(nil), peerNonce...), hello.GetNonce()...)
	if len(evs[0].salt) != 2*nonceSize {
		t.Fatalf("salt is %d bytes, want %d", len(evs[0].salt), 2*nonceSize)
	}
	if !bytes.Equal(evs[0].salt, want) {
		t.Fatalf("salt = %x, want %x", evs[0].salt, want)
	}
}

func pairHandshake(t *testing.T, h *handshakeHarness, peer Fingerprint) (hsPairFirst, <-chan hsResult) {
	t.Helper()
	firsts := make(chan hsPairFirst, 1)
	h.peers.SetAccept(func(conn pairing.PairConn) error {
		kind, payload, err := conn.Receive(context.Background())
		firsts <- hsPairFirst{kind: kind, payload: payload, err: err}
		if err != nil {
			_ = conn.Close()
			return err
		}
		conn.Unread(kind, payload)
		return linktest.FakePairAccept(h.peers, "acceptor")(conn)
	})

	c, _, p := h.newConn(t, peer)
	res := h.serve(c, nil)
	hsSend(t, p, &linkpb.Frame{Kind: pairingpb.KindPairRequest, Payload: []byte("request-payload")})

	var first hsPairFirst
	select {
	case first = <-firsts:
	case <-time.After(eventTimeout):
		t.Fatal("pairing Accept was not called")
	}

	challenge := hsRecv(t, p)
	if challenge.GetKind() != pairingpb.KindPairChallenge {
		t.Fatalf("frame after request has kind %d, want challenge", challenge.GetKind())
	}
	if challenge.GetRequestId() != 0 || challenge.GetIsReply() {
		t.Fatalf("challenge carries request fields: %+v", challenge)
	}

	hsSend(t, p, &linkpb.Frame{Kind: pairingpb.KindPairConfirm})
	done := hsRecv(t, p)
	if done.GetKind() != pairingpb.KindPairDone {
		t.Fatalf("frame after confirm has kind %d, want done", done.GetKind())
	}
	if done.GetRequestId() != 0 || done.GetIsReply() {
		t.Fatalf("done carries request fields: %+v", done)
	}

	hsSend(t, p, encodeHello(linkpb.ProtocolVersion, "dialer", hsNonce(6), nil))
	serverHello := hsRecv(t, p)
	if serverHello.GetKind() != linkpb.KindHello {
		t.Fatalf("server reply kind = %d, want hello", serverHello.GetKind())
	}
	return first, res
}

// TestPairRequestHandedToAccept checks that the first pairing frame reaches
// pairing unchanged and the connection becomes a link afterwards.
func TestPairRequestHandedToAccept(t *testing.T) {
	h := newHandshakeHarness(t)
	peer := Fingerprint{0xB1}

	first, res := pairHandshake(t, h, peer)
	if first.err != nil {
		t.Fatalf("accept receive: %v", first.err)
	}
	if first.kind != pairingpb.KindPairRequest {
		t.Fatalf("accept received kind %d, want pair request", first.kind)
	}
	if !bytes.Equal(first.payload, []byte("request-payload")) {
		t.Fatalf("accept received payload %q, want request-payload", first.payload)
	}

	r := waitHSResult(t, res)
	if !r.ok {
		t.Fatal("pairing connection was not installed")
	}
	<-r.delivered
	evs := h.waitEvents(t, 1)
	if !evs[0].up || evs[0].peer != peer || len(evs[0].salt) != 2*nonceSize {
		t.Fatalf("unexpected up event: %+v", evs[0])
	}
}

// TestPairRequestAcceptFailureCloses checks that a failed pairing leaves no
// connection and no audit event behind.
func TestPairRequestAcceptFailureCloses(t *testing.T) {
	h := newHandshakeHarness(t)
	peer := Fingerprint{0xB2}
	h.peers.SetAccept(func(pairing.PairConn) error { return errors.New("accept failed") })

	c, _, p := h.newConn(t, peer)
	res := h.serve(c, nil)
	hsSend(t, p, &linkpb.Frame{Kind: pairingpb.KindPairRequest})

	if r := waitHSResult(t, res); r.ok {
		t.Fatal("failed pairing was installed")
	}
	hsWaitClosed(t, c)
	if n := h.eventCount(); n != 0 {
		t.Fatalf("failed pairing produced %d notifications", n)
	}
	if evs := h.settings.Events(); len(evs) != 0 {
		t.Fatalf("failed pairing wrote audit events: %+v", evs)
	}
}

// TestPairRequestForKnownPeerStillGoesToPairing checks that re-pairing bypasses
// the normal Hello path.
func TestPairRequestForKnownPeerStillGoesToPairing(t *testing.T) {
	h := newHandshakeHarness(t)
	peer := Fingerprint{0xB3}
	hsAddAcceptor(h.peers, peer, "known")

	first, res := pairHandshake(t, h, peer)
	if first.kind != pairingpb.KindPairRequest || first.err != nil {
		t.Fatalf("accept first frame = %+v, want a pair request", first)
	}
	r := waitHSResult(t, res)
	if !r.ok {
		t.Fatal("known peer's pairing connection was not installed")
	}
	<-r.delivered
	if evs := h.waitEvents(t, 1); !evs[0].up {
		t.Fatalf("first event is not up: %+v", evs[0])
	}
}

// TestDropBetweenRoleLookupAndInstall checks that a Drop racing the handshake
// prevents the stale connection from being installed.
func TestDropBetweenRoleLookupAndInstall(t *testing.T) {
	h := newHandshakeHarness(t)
	peer := Fingerprint{0xB4}
	hsAddAcceptor(h.peers, peer, "peer")
	h.peers.SetRoleHook(func(fp Fingerprint) {
		h.l.Drop(fp)
	})

	c, _, p := h.newConn(t, peer)
	res := h.serve(c, nil)
	hsSend(t, p, encodeHello(linkpb.ProtocolVersion, "peer", hsNonce(7), nil))

	if r := waitHSResult(t, res); r.ok {
		t.Fatal("dropped peer's connection was installed")
	}
	hsWaitClosed(t, c)
	if n := h.eventCount(); n != 0 {
		t.Fatalf("dropped handshake produced %d notifications", n)
	}
	if state := h.l.State(peer); state.Phase != PhaseNone {
		t.Fatalf("state after Drop = %+v, want none", state)
	}
}

// TestDialerHandshakeOutcomes checks the result of every first reply the
// dialing side can receive.
func TestDialerHandshakeOutcomes(t *testing.T) {
	cases := []struct {
		name          string
		respond       func(t *testing.T, h *handshakeHarness, p *pipeEnd)
		wantFailure   FailReason
		wantVersion   uint32
		wantSaltBytes int
		wantLog       bool
	}{
		{
			name: "hello",
			respond: func(t *testing.T, h *handshakeHarness, p *pipeEnd) {
				hsSend(t, p, encodeHello(linkpb.ProtocolVersion, "acceptor", hsNonce(8), nil))
			},
			wantFailure:   FailNone,
			wantSaltBytes: 2 * nonceSize,
		},
		{
			name: "reject not a peer",
			respond: func(t *testing.T, h *handshakeHarness, p *pipeEnd) {
				hsSend(t, p, encodeReject(linkpb.RejectReason_REJECT_REASON_NOT_A_PEER))
			},
			wantFailure: FailNotAPeer,
		},
		{
			name: "reject role mismatch",
			respond: func(t *testing.T, h *handshakeHarness, p *pipeEnd) {
				hsSend(t, p, encodeReject(linkpb.RejectReason_REJECT_REASON_ROLE_MISMATCH))
			},
			wantFailure: FailRoleMismatch,
		},
		{
			name: "reject version incompatible",
			respond: func(t *testing.T, h *handshakeHarness, p *pipeEnd) {
				hsSend(t, p, encodeReject(linkpb.RejectReason_REJECT_REASON_PROTOCOL_VERSION_INCOMPATIBLE))
			},
			wantFailure: FailVersionIncompatible,
		},
		{
			name: "reject with no reason",
			respond: func(t *testing.T, h *handshakeHarness, p *pipeEnd) {
				hsSend(t, p, &linkpb.Frame{Kind: linkpb.KindReject})
			},
			wantFailure: FailProtocol,
		},
		{
			name: "hello with another version",
			respond: func(t *testing.T, h *handshakeHarness, p *pipeEnd) {
				hsSend(t, p, encodeHello(linkpb.ProtocolVersion+1, "acceptor", hsNonce(9), nil))
				rej := hsRecv(t, p)
				reason, err := decodeReject(rej)
				if err != nil {
					t.Fatalf("decode reject: %v", err)
				}
				if reason != linkpb.RejectReason_REJECT_REASON_PROTOCOL_VERSION_INCOMPATIBLE {
					t.Fatalf("dialer reply reason = %v, want version incompatible", reason)
				}
			},
			wantFailure: FailVersionIncompatible,
			wantVersion: linkpb.ProtocolVersion + 1,
			wantLog:     true,
		},
		{
			name: "silence",
			respond: func(t *testing.T, h *handshakeHarness, p *pipeEnd) {
				h.clock.WaitPending(t, 1)
				h.clock.Advance(h.l.helloTimeout)
			},
			wantFailure: FailConnectionLost,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHandshakeHarness(t)
			peer := Fingerprint{0xD1}
			c, _, p := h.newConn(t, peer)
			results := hsDial(t, h.l, c)

			clientHello := hsRecv(t, p)
			if clientHello.GetKind() != linkpb.KindHello {
				t.Fatalf("dialer's first frame kind = %d, want hello", clientHello.GetKind())
			}
			tc.respond(t, h, p)

			r := waitHSDial(t, results)
			if r.failure != tc.wantFailure {
				t.Fatalf("failure = %v, want %v (err %v)", r.failure, tc.wantFailure, r.err)
			}
			if r.peerVersion != tc.wantVersion {
				t.Fatalf("peer version = %d, want %d", r.peerVersion, tc.wantVersion)
			}
			if tc.wantLog {
				logs := h.log.String()
				local := fmt.Sprintf("local=%d", linkpb.ProtocolVersion)
				peerVersion := fmt.Sprintf("peer_version=%d", tc.wantVersion)
				if !strings.Contains(logs, "protocol version mismatch") ||
					!strings.Contains(logs, local) || !strings.Contains(logs, peerVersion) {
					t.Fatalf("dialer version mismatch log does not name both versions: %s", logs)
				}
			}
			if tc.wantFailure == FailNone {
				if r.err != nil {
					t.Fatalf("successful handshake returned %v", r.err)
				}
				if len(r.salt) != tc.wantSaltBytes {
					t.Fatalf("salt is %d bytes, want %d", len(r.salt), tc.wantSaltBytes)
				}
				obs := h.peers.Observed(peer)
				if len(obs.Aliases) != 1 || obs.Aliases[0] != "acceptor" {
					t.Fatalf("observed aliases = %+v, want [acceptor]", obs.Aliases)
				}
			} else if r.err == nil {
				t.Fatal("failed handshake returned no error")
			}
		})
	}
}

// TestDialerHelloCarriesAddressesAndObservesBeforeReturn checks the dialer's
// Hello content and that the acceptor's list reaches the peer table before the
// handshake returns.
func TestDialerHelloCarriesAddressesAndObservesBeforeReturn(t *testing.T) {
	h := newHandshakeHarness(t)
	advertised := []config.AdvertisedAddr{
		{Kind: config.AdvertisedKindDirect, Addr: "192.0.2.99:17443"},
	}
	h.settings.SetAdvertised(advertised)
	peer := Fingerprint{0xD2}
	c, _, p := h.newConn(t, peer)
	results := hsDial(t, h.l, c)

	hello, err := decodeHello(hsRecv(t, p))
	if err != nil {
		t.Fatalf("decode client hello: %v", err)
	}
	if got := addrsFromPB(hello.GetAdvertisedAddresses()); !reflect.DeepEqual(got, advertised) {
		t.Fatalf("dialer advertised addresses = %+v, want %+v", got, advertised)
	}
	if len(hello.GetNonce()) != nonceSize {
		t.Fatalf("dialer nonce is %d bytes, want %d", len(hello.GetNonce()), nonceSize)
	}

	want := []config.AdvertisedAddr{
		{Kind: config.AdvertisedKindDirect, Addr: "203.0.113.7:17443"},
		{Kind: "future", Addr: "x"},
		{Kind: config.AdvertisedKindRelay, Addr: relayTestAddr},
	}
	hsSend(t, p, encodeHello(linkpb.ProtocolVersion, "acceptor", hsNonce(10), want))

	r := waitHSDial(t, results)
	if r.failure != FailNone || r.err != nil {
		t.Fatalf("handshake failed: %+v", r)
	}

	obs := h.peers.Observed(peer)
	if len(obs.PeerAddresses) != 1 {
		t.Fatalf("acceptor address observations = %+v, want one", obs.PeerAddresses)
	}
	if !reflect.DeepEqual(obs.PeerAddresses[0], want) {
		t.Fatalf("observed acceptor addresses = %+v, want %+v", obs.PeerAddresses[0], want)
	}
	if len(obs.Aliases) != 1 || obs.Aliases[0] != "acceptor" {
		t.Fatalf("observed aliases = %+v, want [acceptor]", obs.Aliases)
	}
}

// TestServeInboundAuthenticatesTrackedConn checks the first-frame deadline is
// cancelled and the connection leaves the unauthenticated registry on success.
func TestServeInboundAuthenticatesTrackedConn(t *testing.T) {
	h := newHandshakeHarness(t)
	peer := Fingerprint{0xE1}
	hsAddAcceptor(h.peers, peer, "peer")

	raw, other := net.Pipe()
	t.Cleanup(func() {
		_ = other.Close()
		_ = raw.Close()
	})
	tr := h.l.unauth.track(raw)
	if n := h.l.unauth.count(); n != 1 {
		t.Fatalf("unauthenticated count = %d, want 1", n)
	}

	c, _, p := h.newConn(t, peer)
	res := h.serve(c, tr)
	hsSend(t, p, encodeHello(linkpb.ProtocolVersion, "peer", hsNonce(11), nil))
	if f := hsRecv(t, p); f.GetKind() != linkpb.KindHello {
		t.Fatalf("reply kind = %d, want hello", f.GetKind())
	}

	r := waitHSResult(t, res)
	if !r.ok {
		t.Fatal("handshake failed")
	}
	<-r.delivered
	if n := h.l.unauth.count(); n != 0 {
		t.Fatalf("unauthenticated count after handshake = %d, want 0", n)
	}
	if n := h.clock.Pending(); n != 0 {
		t.Fatalf("%d timers are still pending after authentication", n)
	}
}

// bufferedSendStream models the gRPC client transport: Send returns before the
// frame reaches the peer, and closing before the transport writes discards what
// is buffered.
type bufferedSendStream struct {
	incoming  chan *linkpb.Frame
	delivered chan *linkpb.Frame

	mu        sync.Mutex
	pending   []*linkpb.Frame
	aborted   bool
	closed    chan struct{}
	closeOnce sync.Once
}

func newBufferedSendStream() *bufferedSendStream {
	return &bufferedSendStream{
		incoming:  make(chan *linkpb.Frame, 1),
		delivered: make(chan *linkpb.Frame, 4),
		closed:    make(chan struct{}),
	}
}

func (s *bufferedSendStream) Send(f *linkpb.Frame) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.aborted {
		return errPipeClosed
	}
	s.pending = append(s.pending, f)
	return nil
}

func (s *bufferedSendStream) Recv() (*linkpb.Frame, error) {
	select {
	case f := <-s.incoming:
		return f, nil
	case <-s.closed:
		return nil, errPipeClosed
	}
}

func (s *bufferedSendStream) CloseSend() error {
	s.flush()
	return nil
}

func (s *bufferedSendStream) flush() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.aborted {
		s.pending = nil
		return
	}
	for _, f := range s.pending {
		s.delivered <- f
	}
	s.pending = nil
}

func (s *bufferedSendStream) abort() {
	s.mu.Lock()
	s.aborted = true
	s.pending = nil
	s.mu.Unlock()
	s.closeOnce.Do(func() { close(s.closed) })
}

// TestDialerVersionMismatchLingersUntilTheRejectIsWritten checks that the
// dialer's Reject for a version mismatch is flushed to the stream before the
// connection closes.
func TestDialerVersionMismatchLingersUntilTheRejectIsWritten(t *testing.T) {
	h := newHandshakeHarness(t)
	fp := Fingerprint{0xB7}
	stream := newBufferedSendStream()
	c := newConn(stream, stream.abort, peerIdentity{fp: fp, pub: make([]byte, 32), remote: "127.0.0.1:1"}, 8)
	c.start()

	stream.incoming <- encodeHello(linkpb.ProtocolVersion+1, "acceptor", hsNonce(2), nil)

	res := waitHSDial(t, hsDial(t, h.l, c))
	if res.failure != FailVersionIncompatible {
		t.Fatalf("failure = %v, want FailVersionIncompatible (err: %v)", res.failure, res.err)
	}
	if res.peerVersion != linkpb.ProtocolVersion+1 {
		t.Fatalf("peer version = %d, want %d", res.peerVersion, linkpb.ProtocolVersion+1)
	}

	c.closeAfterFailedHandshake(FailVersionIncompatible)

	stream.flush()

	deadline := time.After(eventTimeout)
	for {
		select {
		case f := <-stream.delivered:
			if f.GetKind() == linkpb.KindHello {
				continue
			}
			if f.GetKind() != linkpb.KindReject {
				t.Fatalf("the dialer sent frame kind %d after the Hello, want Reject", f.GetKind())
			}
			reason, err := decodeReject(f)
			if err != nil {
				t.Fatalf("decode the dialer's Reject: %v", err)
			}
			if reason != linkpb.RejectReason_REJECT_REASON_PROTOCOL_VERSION_INCOMPATIBLE {
				t.Fatalf("reject reason = %v, want PROTOCOL_VERSION_INCOMPATIBLE", reason)
			}
			return
		case <-deadline:
			t.Fatal("the accepting side never received the dialer's Reject: the dialer closed before the transport wrote it")
		}
	}
}

// TestKnownAcceptorNonHelloFirstFrameClosesSilently checks that a known peer
// whose first frame is not Hello is closed without a Reject or an audit event.
func TestKnownAcceptorNonHelloFirstFrameClosesSilently(t *testing.T) {
	h := newHandshakeHarness(t)
	peer := Fingerprint{0xF1}
	hsAddAcceptor(h.peers, peer, "peer")

	c, local, p := h.newConn(t, peer)
	res := h.serve(c, nil)

	hsSend(t, p, &linkpb.Frame{Kind: 200})

	if r := waitHSResult(t, res); r.ok {
		t.Fatal("a known peer's non-Hello first frame was installed")
	}
	if sent := local.sent(); len(sent) != 0 {
		t.Fatalf("the link sent %d frames to a known peer with a bad first frame: %+v", len(sent), sent)
	}
	if evs := h.settings.Events(); len(evs) != 0 {
		t.Fatalf("known peer's non-Hello first frame wrote audit events: %+v", evs)
	}
	hsWaitClosed(t, c)
}

// TestAcceptorMalformedHelloClosesSilently checks that a known peer's malformed
// Hello closes the connection without a Reject or an audit event.
func TestAcceptorMalformedHelloClosesSilently(t *testing.T) {
	h := newHandshakeHarness(t)
	peer := Fingerprint{0xF2}
	hsAddAcceptor(h.peers, peer, "peer")

	c, local, p := h.newConn(t, peer)
	res := h.serve(c, nil)

	// A 31-byte nonce is a valid protobuf Hello but a malformed handshake.
	hsSend(t, p, encodeHello(linkpb.ProtocolVersion, "peer", make([]byte, nonceSize-1), nil))

	if r := waitHSResult(t, res); r.ok {
		t.Fatal("a malformed Hello was installed")
	}
	if sent := local.sent(); len(sent) != 0 {
		t.Fatalf("the link answered a malformed Hello with %d frames: %+v", len(sent), sent)
	}
	if evs := h.settings.Events(); len(evs) != 0 {
		t.Fatalf("malformed Hello wrote audit events: %+v", evs)
	}
	hsWaitClosed(t, c)
}

// TestUnknownFingerprintMalformedHelloIsAudited checks that an unknown peer is
// recognised before its Hello is decoded, so a malformed Hello still produces
// the "not a peer" Reject and a connection_rejected audit event.
func TestUnknownFingerprintMalformedHelloIsAudited(t *testing.T) {
	h := newHandshakeHarness(t)
	peer := Fingerprint{0xF3}

	c, _, p := h.newConn(t, peer)
	res := h.serve(c, nil)

	hsSend(t, p, encodeHello(linkpb.ProtocolVersion, "stranger", make([]byte, nonceSize-1), nil))

	rej := hsRecv(t, p)
	if rej.GetKind() != linkpb.KindReject {
		t.Fatalf("first reply kind = %d, want reject", rej.GetKind())
	}
	reason, err := decodeReject(rej)
	if err != nil {
		t.Fatalf("decode reject: %v", err)
	}
	if reason != linkpb.RejectReason_REJECT_REASON_NOT_A_PEER {
		t.Fatalf("reject reason = %v, want not a peer", reason)
	}

	if r := waitHSResult(t, res); r.ok {
		t.Fatal("unknown fingerprint with a malformed Hello was installed")
	}
	ev := h.settings.WaitEvent(t, config.EventConnectionRejected)
	if ev.Peer == nil || ev.Peer.Fingerprint != [32]byte(peer) {
		t.Fatalf("audit Peer = %+v, want fingerprint %x", ev.Peer, peer)
	}
	if evs := h.settings.Events(); len(evs) != 1 {
		t.Fatalf("audit events = %+v, want exactly one connection_rejected", evs)
	}

	h.clock.Advance(h.l.rejectLinger)
	hsWaitClosed(t, c)
}

// TestRejectedConnectionsMergeBySource checks that rejections from one source
// with different certificates share one merge key and a detail naming the
// source.
func TestRejectedConnectionsMergeBySource(t *testing.T) {
	h := newHandshakeHarness(t)
	const remote = "203.0.113.7:4000"
	for _, peer := range []Fingerprint{{0xB1}, {0xB2}} {
		c, _, p := h.newConnFrom(t, peer, remote)
		res := h.serve(c, nil)
		hsSend(t, p, encodeHello(linkpb.ProtocolVersion, "stranger", hsNonce(7), nil))
		if rej := hsRecv(t, p); rej.GetKind() != linkpb.KindReject {
			t.Fatalf("first reply kind = %d, want reject", rej.GetKind())
		}
		h.clock.Advance(h.l.rejectLinger)
		hsWaitClosed(t, c)
		if r := waitHSResult(t, res); r.ok {
			t.Fatal("an unknown peer was installed")
		}
	}

	events := h.settings.Events()
	if len(events) != 2 {
		t.Fatalf("audit events = %+v, want two connection_rejected", events)
	}
	for _, ev := range events {
		if ev.Event != config.EventConnectionRejected {
			t.Errorf("audit kind = %q, want connection_rejected", ev.Event)
		}
		if ev.MergeKey != "203.0.113.7/32" {
			t.Errorf("merge key = %q, want the source prefix %q", ev.MergeKey, "203.0.113.7/32")
		}
		if ev.Detail != "not a peer from 203.0.113.7/32" {
			t.Errorf("detail = %q, want %q", ev.Detail, "not a peer from 203.0.113.7/32")
		}
		if ev.Peer == nil {
			t.Error("audit event carries no peer fingerprint")
		}
	}
}

// TestRejectedConnectionsMergeByIPv6Prefix checks that two addresses in one
// IPv6 /64 share one merge key.
func TestRejectedConnectionsMergeByIPv6Prefix(t *testing.T) {
	h := newHandshakeHarness(t)
	event := func(remote string) config.Event {
		t.Helper()
		c, _, p := h.newConnFrom(t, Fingerprint{0xC1}, remote)
		res := h.serve(c, nil)
		hsSend(t, p, encodeHello(linkpb.ProtocolVersion, "stranger", hsNonce(8), nil))
		hsRecv(t, p)
		h.clock.Advance(h.l.rejectLinger)
		hsWaitClosed(t, c)
		if r := waitHSResult(t, res); r.ok {
			t.Fatal("an unknown peer was installed")
		}
		return h.settings.WaitEvent(t, config.EventConnectionRejected)
	}

	first := event("[2001:db8:1:2::1]:4000")
	second := event("[2001:db8:1:2::abcd]:4000")
	const prefix = "2001:db8:1:2::/64"
	for _, ev := range []config.Event{first, second} {
		if ev.MergeKey != prefix {
			t.Errorf("merge key = %q, want %q", ev.MergeKey, prefix)
		}
		if ev.Detail != "not a peer from "+prefix {
			t.Errorf("detail = %q, want %q", ev.Detail, "not a peer from "+prefix)
		}
	}
}

// TestNonHelloFirstFrameRejectionNamesSource checks that a non-Hello first frame
// from an unknown peer also names the source in the audit record.
func TestNonHelloFirstFrameRejectionNamesSource(t *testing.T) {
	h := newHandshakeHarness(t)
	const remote = "203.0.113.9:4000"
	c, _, p := h.newConnFrom(t, Fingerprint{0xC2}, remote)
	res := h.serve(c, nil)
	hsSend(t, p, &linkpb.Frame{Kind: 200})
	hsRecv(t, p)
	h.clock.Advance(h.l.rejectLinger)
	hsWaitClosed(t, c)
	if r := waitHSResult(t, res); r.ok {
		t.Fatal("a connection with an unknown peer was installed")
	}
	ev := h.settings.WaitEvent(t, config.EventConnectionRejected)
	if ev.MergeKey != "203.0.113.9/32" {
		t.Errorf("merge key = %q, want %q", ev.MergeKey, "203.0.113.9/32")
	}
	if ev.Detail != "not a peer from 203.0.113.9/32" {
		t.Errorf("detail = %q, want %q", ev.Detail, "not a peer from 203.0.113.9/32")
	}
}

// TestRoleMismatchStillRejectsKnownDialer checks that a peer this Broker dials
// is still refused with a role mismatch, not a silent close or a "not a peer"
// audit.
func TestRoleMismatchStillRejectsKnownDialer(t *testing.T) {
	h := newHandshakeHarness(t)
	peer := Fingerprint{0xF4}
	h.peers.Add(peer, pairing.RoleDialer, "peer")

	c, _, p := h.newConn(t, peer)
	res := h.serve(c, nil)

	hsSend(t, p, encodeHello(linkpb.ProtocolVersion, "peer", hsNonce(12), nil))
	rej := hsRecv(t, p)
	reason, err := decodeReject(rej)
	if err != nil {
		t.Fatalf("decode reject: %v", err)
	}
	if reason != linkpb.RejectReason_REJECT_REASON_ROLE_MISMATCH {
		t.Fatalf("reject reason = %v, want role mismatch", reason)
	}
	if r := waitHSResult(t, res); r.ok {
		t.Fatal("role mismatch was installed")
	}
	if evs := h.settings.Events(); len(evs) != 0 {
		t.Fatalf("role mismatch wrote audit events: %+v", evs)
	}
}

// TestOpeningHelloWithoutFromAcceptorIsFromDialer checks that an opening Hello
// without from_acceptor reads as sent by the dialer.
func TestOpeningHelloWithoutFromAcceptorIsFromDialer(t *testing.T) {
	t.Run("acceptor accepts it", func(t *testing.T) {
		h := newHandshakeHarness(t)
		peer := Fingerprint{0x01, 0x41}
		hsAddAcceptor(h.peers, peer, "peer")
		c, _, p := h.newConn(t, peer)
		res := h.serve(c, nil)

		hsSend(t, p, encodeHello(linkpb.ProtocolVersion, "peer", hsNonce(0x51), nil))
		answer, err := decodeHello(hsRecv(t, p))
		if err != nil {
			t.Fatalf("decode answer: %v", err)
		}
		if answer.GetFromAcceptor() {
			t.Fatal("the answering Hello set from_acceptor")
		}
		r := waitHSResult(t, res)
		if !r.ok {
			t.Fatal("dialer's opening Hello without from_acceptor was refused by the acceptor")
		}
		<-r.delivered
	})
	t.Run("dialer refuses it as its own role", func(t *testing.T) {
		h := newHandshakeHarness(t)
		peer := Fingerprint{0x01, 0x42}
		h.peers.Add(peer, pairing.RoleDialer, "peer")
		c, _, p := h.newConn(t, peer)
		res := h.serve(c, nil)

		hsSend(t, p, encodeHello(linkpb.ProtocolVersion, "peer", hsNonce(0x52), nil))
		rej := hsRecv(t, p)
		reason, fromAcceptor, err := decodeRejectFrame(rej)
		if err != nil {
			t.Fatalf("decode reject: %v", err)
		}
		if reason != linkpb.RejectReason_REJECT_REASON_ROLE_MISMATCH {
			t.Fatalf("reject reason = %v, want role mismatch", reason)
		}
		if fromAcceptor {
			t.Fatal("the dialer's role-mismatch Reject set from_acceptor")
		}
		if r := waitHSResult(t, res); r.ok {
			t.Fatal("same-role connection was installed")
		}
	})
}

// TestInboundHelloFromAcceptorAnsweredByDialerRecord checks that a dialer
// record, including a rejected one, accepts an acceptor's opening Hello and
// records the connection as opened by the peer.
func TestInboundHelloFromAcceptorAnsweredByDialerRecord(t *testing.T) {
	for _, rejected := range []bool{false, true} {
		name := "waiting record"
		if rejected {
			name = "rejected record"
		}
		t.Run(name, func(t *testing.T) {
			h := newHandshakeHarness(t)
			peer := Fingerprint{0x01, 0x51}
			h.peers.Add(peer, pairing.RoleDialer, "peer")
			if rejected {
				h.l.mu.Lock()
				rec := h.l.ensureRecord(peer, pairing.RoleDialer, PhaseRejected)
				rec.lastFailure = FailNotAPeer
				h.l.mu.Unlock()
			}
			c, _, p := h.newConn(t, peer)
			res := h.serve(c, nil)

			hsSend(t, p, encodeHelloFrom(linkpb.ProtocolVersion, "peer", hsNonce(0x53), nil, true))
			answer, err := decodeHello(hsRecv(t, p))
			if err != nil {
				t.Fatalf("decode answer: %v", err)
			}
			if answer.GetFromAcceptor() {
				t.Fatal("the answering Hello set from_acceptor")
			}
			r := waitHSResult(t, res)
			if !r.ok {
				t.Fatal("acceptor's opening Hello was refused by the dialer")
			}
			<-r.delivered

			st := h.l.State(peer)
			if st.Phase != PhaseEstablished {
				t.Fatalf("phase = %v, want established", st.Phase)
			}
			if st.OpenedHere {
				t.Fatal("the answering side reported the connection as opened here")
			}
			if st.LastFailure != FailNone {
				t.Fatalf("last failure = %v, want none", st.LastFailure)
			}
			evs := h.waitEvents(t, 1)
			if !evs[0].up || evs[0].peer != peer {
				t.Fatalf("unexpected events: %+v", evs)
			}
		})
	}
}

// TestInboundAnswerOnEstablishedKeepsStateAndSend checks that an established
// record answering an opening Hello that replaces its connection keeps
// reporting Established, and Send succeeds, until the replacement installs.
func TestInboundAnswerOnEstablishedKeepsStateAndSend(t *testing.T) {
	h := newHandshakeHarness(t)
	self := h.peers.Fingerprint()
	peer := Fingerprint{}
	if bytes.Compare(self[:], peer[:]) <= 0 {
		t.Fatal("test fingerprint is not larger than the peer's")
	}
	h.peers.Add(peer, pairing.RoleDialer, "peer")
	installed := newRecordConn(t, peer, pairing.RoleDialer)
	installed.openedHere = true
	delivered, ok := h.l.install(peer, pairing.RoleDialer, installed, []byte("installed"), h.l.dropGeneration(peer))
	if !ok {
		t.Fatal("install returned false")
	}
	<-delivered
	installed.markStateDone()
	h.waitEvents(t, 1)

	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	SetTestKnobs(h.l, TestKnobs{AfterHelloSent: func() {
		close(entered)
		<-release
	}})

	c, _, p := h.newConn(t, peer)
	res := h.serve(c, nil)
	hsSend(t, p, encodeHelloFrom(linkpb.ProtocolVersion, "peer", hsNonce(0x73), nil, true))
	if answer := hsRecv(t, p); answer.GetKind() != linkpb.KindHello {
		t.Fatalf("answer kind = %d, want hello", answer.GetKind())
	}
	select {
	case <-entered:
	case <-time.After(eventTimeout):
		t.Fatal("the answering side never sent its Hello")
	}
	if st := h.l.State(peer); st.Phase != PhaseEstablished || !st.OpenedHere {
		t.Fatalf("state while answering = %+v, want the installed established link", st)
	}
	if err := h.l.Send(peer, Frame{Kind: 200, Payload: []byte("during-answer")}); err != nil {
		t.Fatalf("Send while answering = %v, want success", err)
	}
	unblock()
	r := waitHSResult(t, res)
	if !r.ok {
		t.Fatal("the smaller peer-opened connection did not replace the installed one")
	}
	<-r.delivered
	if st := h.l.State(peer); st.Phase != PhaseEstablished || st.OpenedHere {
		t.Fatalf("state after replacement = %+v, want established opened by the peer", st)
	}
	c.markStateDone()
}

// TestInboundAnswerFailureRestoresStoppedDialer checks that a stopped dialer
// record whose inbound answer fails returns to stopped, and KickRelay can then
// begin a new redial window.
func TestInboundAnswerFailureRestoresStoppedDialer(t *testing.T) {
	h := newHandshakeHarness(t)
	h.settings.SetReconnect(time.Second, 10*time.Second)
	h.settings.SetRedialFor(time.Minute)
	SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset})
	peer := Fingerprint{0x01, 0x74}
	h.peers.Add(peer, pairing.RoleDialer, "peer", relayCandidateFor(t, testRelayOne, peer))
	stoppedAt := h.clock.Now()
	h.l.mu.Lock()
	rec := h.l.ensureRecord(peer, pairing.RoleDialer, PhaseStopped)
	rec.stoppedSince = stoppedAt
	h.l.mu.Unlock()

	c, local, p := h.newConn(t, peer)
	local.blockSend = make(chan struct{})
	res := h.serve(c, nil)
	hsSend(t, p, encodeHelloFrom(linkpb.ProtocolVersion, "peer", hsNonce(0x74), nil, true))
	waitFor(t, func() bool { return h.l.State(peer).Phase == PhaseHandshaking })
	p.closeBoth()

	if r := waitHSResult(t, res); r.ok {
		t.Fatal("a closed opening connection was installed")
	}
	st := h.l.State(peer)
	if st.Phase != PhaseStopped || !st.StoppedSince.Equal(stoppedAt) || !st.RedialUntil.IsZero() {
		t.Fatalf("state after failed answer = %+v, want the stopped record unchanged", st)
	}

	h.l.KickRelay(testRelayOne)
	waitFor(t, func() bool {
		st := h.l.State(peer)
		return st.Phase == PhaseBackoff && !st.RedialUntil.IsZero()
	})
	st = h.l.State(peer)
	if !st.StoppedSince.IsZero() {
		t.Fatalf("restarted state keeps StoppedSince = %v, want zero", st.StoppedSince)
	}
	h.l.mu.Lock()
	if rec := h.l.records[peer]; rec != nil && rec.cancelLoop != nil {
		rec.cancelLoop()
	}
	h.l.mu.Unlock()
	waitLinkWorkers(t, h.l)
}

// TestInboundAnswerInterleavedWithOwnInstallKeepsEstablished checks that an own
// connection installed after the inbound duplicate check and before the answer
// leaves one link and no stuck handshaking phase when the inbound connection
// loses the one-link rule.
func TestInboundAnswerInterleavedWithOwnInstallKeepsEstablished(t *testing.T) {
	h := newHandshakeHarness(t)
	self := h.peers.Fingerprint()
	peer := hsAllFF()
	if bytes.Compare(self[:], peer[:]) >= 0 {
		t.Fatal("test fingerprint is not smaller than the peer's")
	}
	h.peers.Add(peer, pairing.RoleDialer, "peer")
	h.l.mu.Lock()
	h.l.ensureRecord(peer, pairing.RoleDialer, PhaseWaiting)
	h.l.mu.Unlock()

	c, local, p := h.newConn(t, peer)
	block := make(chan struct{})
	local.blockSend = block
	var once sync.Once
	unblock := func() { once.Do(func() { close(block) }) }
	defer unblock()
	res := h.serve(c, nil)
	hsSend(t, p, encodeHelloFrom(linkpb.ProtocolVersion, "peer", hsNonce(0x75), nil, true))
	waitFor(t, func() bool { return h.l.State(peer).Phase == PhaseHandshaking })

	own := newRecordConn(t, peer, pairing.RoleDialer)
	own.openedHere = true
	delivered, ok := h.l.install(peer, pairing.RoleDialer, own, []byte("own"), h.l.dropGeneration(peer))
	if !ok {
		t.Fatal("own connection was refused")
	}
	<-delivered
	own.markStateDone()
	if st := h.l.State(peer); st.Phase != PhaseEstablished || !st.OpenedHere {
		t.Fatalf("state after own install = %+v, want established opened here", st)
	}
	unblock()
	r := waitHSResult(t, res)
	if r.ok {
		t.Fatal("the larger peer-opened connection replaced the kept own connection")
	}
	hsWaitClosed(t, c)
	st := h.l.State(peer)
	if st.Phase != PhaseEstablished || !st.OpenedHere {
		t.Fatalf("state after losing inbound answer = %+v, want established opened here", st)
	}
	h.l.mu.Lock()
	got := h.l.records[peer].conn
	h.l.mu.Unlock()
	if got != own {
		t.Fatal("the losing inbound connection was installed")
	}
	time.Sleep(20 * time.Millisecond)
	if evs := h.waitEvents(t, 1); len(evs) != 1 || !evs[0].up {
		t.Fatalf("events = %+v, want only the own connection's up", evs)
	}
}

// TestStoppedDialerInboundLinkLossStartsWindow checks that a stopped dialer
// record that accepts an opening Hello clears stopped and starts a new window
// when the installed connection later ends.
func TestStoppedDialerInboundLinkLossStartsWindow(t *testing.T) {
	h := newHandshakeHarness(t)
	h.settings.SetReconnect(time.Second, 10*time.Second)
	h.settings.SetRedialFor(time.Minute)
	// A non-zero offset keeps the first round waiting after the link loss; a
	// zero offset runs its timer in another goroutine at once and can enter
	// dialing before the state is read.
	SetTestKnobs(h.l, TestKnobs{Offset: halfOffset})
	peer := Fingerprint{0x01, 0x76}
	h.peers.Add(peer, pairing.RoleDialer, "peer")
	h.l.mu.Lock()
	rec := h.l.ensureRecord(peer, pairing.RoleDialer, PhaseStopped)
	rec.stoppedSince = h.clock.Now()
	h.l.mu.Unlock()

	c, _, p := h.newConn(t, peer)
	res := h.serve(c, nil)
	hsSend(t, p, encodeHelloFrom(linkpb.ProtocolVersion, "peer", hsNonce(0x76), nil, true))
	if answer := hsRecv(t, p); answer.GetKind() != linkpb.KindHello {
		t.Fatalf("answer kind = %d, want hello", answer.GetKind())
	}
	r := waitHSResult(t, res)
	if !r.ok {
		t.Fatal("the opening connection from the acceptor was refused")
	}
	<-r.delivered
	st := h.l.State(peer)
	if st.Phase != PhaseEstablished || !st.StoppedSince.IsZero() || !st.RedialUntil.IsZero() {
		t.Fatalf("state after install = %+v, want established with cleared stopped and window", st)
	}
	c.markStateDone()
	c.closeAsync(FailConnectionLost)
	h.l.teardown(c)
	st = h.l.State(peer)
	if st.Phase != PhaseBackoff || st.RedialUntil.IsZero() {
		t.Fatalf("state after link loss = %+v, want backoff with a new window", st)
	}
	h.l.mu.Lock()
	if rec := h.l.records[peer]; rec != nil && rec.cancelLoop != nil {
		rec.cancelLoop()
	}
	h.l.mu.Unlock()
	waitLinkWorkers(t, h.l)
}

// TestInboundAnswerDuringBackoffWindowEndStopsRecord checks that a backoff
// record whose window ends while an inbound answer is pending enters stopped
// and stays stopped when the answer fails, rather than losing its dial loop.
func TestInboundAnswerDuringBackoffWindowEndStopsRecord(t *testing.T) {
	h := newDialHarness(t)
	h.settings.SetReconnect(time.Second, 10*time.Second)
	h.settings.SetRedialFor(time.Second)
	SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset})
	peer := Fingerprint{0x01, 0x79}
	h.peers.Add(peer, pairing.RoleDialer, "peer", unreachableAddr)
	start := h.clock.Now()
	h.start()
	waitFor(t, func() bool {
		st := h.l.State(peer)
		return st.Phase == PhaseBackoff && st.NextDial.Equal(start.Add(time.Second))
	})

	local, remote := newPipe(t)
	c := newConn(local, func() {}, peerIdentity{fp: peer, pub: make([]byte, 32), remote: "127.0.0.1:1"}, 8)
	c.start()
	local.blockSend = make(chan struct{})
	res := make(chan hsResult, 1)
	go func() {
		delivered, ok := h.l.serveInbound(c, nil)
		res <- hsResult{delivered: delivered, ok: ok}
	}()
	hsSend(t, remote, encodeHelloFrom(linkpb.ProtocolVersion, "peer", hsNonce(0x79), nil, true))
	waitFor(t, func() bool { return h.l.State(peer).Phase == PhaseHandshaking })

	h.clock.Advance(time.Second)
	waitFor(t, func() bool { return h.l.State(peer).Phase == PhaseStopped })
	remote.closeBoth()
	if r := waitHSResult(t, res); r.ok {
		t.Fatal("a closed inbound connection was installed")
	}
	st := h.l.State(peer)
	if st.Phase != PhaseStopped || !st.StoppedSince.Equal(start.Add(time.Second)) {
		t.Fatalf("state after failed answer = %+v, want stopped at the window end", st)
	}
	if !st.RedialUntil.IsZero() || !st.NextDial.IsZero() {
		t.Fatalf("stopped state keeps %+v, want zero RedialUntil and NextDial", st)
	}
	h.waitWorkers(t)
}

// TestStoppedInboundAnswerClearsKickToken checks that a Kick queued while a
// stopped record is marked for an inbound answer does not remain for a later
// window.
func TestStoppedInboundAnswerClearsKickToken(t *testing.T) {
	h := newHandshakeHarness(t)
	peer := Fingerprint{0x01, 0x7a}
	h.peers.Add(peer, pairing.RoleDialer, "peer")
	stoppedAt := h.clock.Now()
	h.l.mu.Lock()
	rec := h.l.ensureRecord(peer, pairing.RoleDialer, PhaseStopped)
	rec.stoppedSince = stoppedAt
	h.l.mu.Unlock()

	c, local, p := h.newConn(t, peer)
	local.blockSend = make(chan struct{})
	res := h.serve(c, nil)
	hsSend(t, p, encodeHelloFrom(linkpb.ProtocolVersion, "peer", hsNonce(0x7a), nil, true))
	waitFor(t, func() bool { return h.l.State(peer).Phase == PhaseHandshaking })
	h.l.Kick(peer)
	h.l.mu.Lock()
	queued := len(h.l.records[peer].kick)
	h.l.mu.Unlock()
	if queued != 1 {
		t.Fatalf("kick tokens during the answer = %d, want 1", queued)
	}

	p.closeBoth()
	if r := waitHSResult(t, res); r.ok {
		t.Fatal("a closed inbound connection was installed")
	}
	st := h.l.State(peer)
	if st.Phase != PhaseStopped || !st.StoppedSince.Equal(stoppedAt) {
		t.Fatalf("state after failed answer = %+v, want the stopped record unchanged", st)
	}
	h.l.mu.Lock()
	queued = len(h.l.records[peer].kick)
	h.l.mu.Unlock()
	if queued != 0 {
		t.Fatalf("kick tokens kept after restoring stopped = %d, want 0", queued)
	}
}

// TestStoppedInboundAnswerKeepsKickRelay checks that a KickRelay for a
// candidate relay that arrives while a stopped record is marked for an inbound
// answer starts a new window after the failed answer, without a stale Kick
// token skipping its first staggered wait.
func TestStoppedInboundAnswerKeepsKickRelay(t *testing.T) {
	h := newHandshakeHarness(t)
	h.settings.SetReconnect(time.Second, 10*time.Second)
	h.settings.SetRedialFor(time.Minute)
	SetTestKnobs(h.l, TestKnobs{Offset: halfOffset})
	peer := Fingerprint{0x01, 0x7b}
	h.peers.Add(peer, pairing.RoleDialer, "peer", relayCandidateFor(t, testRelayOne, peer))
	stoppedAt := h.clock.Now()
	h.l.mu.Lock()
	rec := h.l.ensureRecord(peer, pairing.RoleDialer, PhaseStopped)
	rec.stoppedSince = stoppedAt
	h.l.mu.Unlock()
	var dials atomic.Int32
	h.l.onDial = func(string) { dials.Add(1) }

	c, local, p := h.newConn(t, peer)
	local.blockSend = make(chan struct{})
	res := h.serve(c, nil)
	hsSend(t, p, encodeHelloFrom(linkpb.ProtocolVersion, "peer", hsNonce(0x7b), nil, true))
	waitFor(t, func() bool { return h.l.State(peer).Phase == PhaseHandshaking })
	h.l.Kick(peer)
	h.l.KickRelay(testRelayOne)

	p.closeBoth()
	if r := waitHSResult(t, res); r.ok {
		t.Fatal("a closed inbound connection was installed")
	}
	waitFor(t, func() bool {
		st := h.l.State(peer)
		return st.Phase == PhaseBackoff && !st.RedialUntil.IsZero()
	})
	st := h.l.State(peer)
	if !st.StoppedSince.IsZero() {
		t.Fatalf("restarted state keeps StoppedSince = %v, want zero", st.StoppedSince)
	}
	if !st.RedialUntil.After(stoppedAt) {
		t.Fatalf("RedialUntil = %v, want a new window after %v", st.RedialUntil, stoppedAt)
	}
	time.Sleep(20 * time.Millisecond)
	if n := dials.Load(); n != 0 {
		t.Fatalf("dial attempts before the staggered wait = %d, want 0", n)
	}
	h.l.mu.Lock()
	if rec := h.l.records[peer]; rec != nil && rec.cancelLoop != nil {
		rec.cancelLoop()
	}
	h.l.mu.Unlock()
	waitLinkWorkers(t, h.l)
}

// TestServeInboundSameRoleRejectedWithFromAcceptor checks that a connection
// claiming this side's own role is refused with role mismatch, with
// from_acceptor set when this side is the acceptor.
func TestServeInboundSameRoleRejectedWithFromAcceptor(t *testing.T) {
	t.Run("acceptor refuses another acceptor", func(t *testing.T) {
		h := newHandshakeHarness(t)
		peer := Fingerprint{0x01, 0x52}
		hsAddAcceptor(h.peers, peer, "peer")
		c, _, p := h.newConn(t, peer)
		res := h.serve(c, nil)

		hsSend(t, p, encodeHelloFrom(linkpb.ProtocolVersion, "peer", hsNonce(0x54), nil, true))
		rej := hsRecv(t, p)
		reason, fromAcceptor, err := decodeRejectFrame(rej)
		if err != nil {
			t.Fatalf("decode reject: %v", err)
		}
		if reason != linkpb.RejectReason_REJECT_REASON_ROLE_MISMATCH {
			t.Fatalf("reject reason = %v, want role mismatch", reason)
		}
		if !fromAcceptor {
			t.Fatal("acceptor's role-mismatch Reject did not set from_acceptor")
		}
		if r := waitHSResult(t, res); r.ok {
			t.Fatal("same-role acceptor connection was installed")
		}
	})
	t.Run("dialer refuses another dialer", func(t *testing.T) {
		h := newHandshakeHarness(t)
		peer := Fingerprint{0x01, 0x53}
		h.peers.Add(peer, pairing.RoleDialer, "peer")
		c, _, p := h.newConn(t, peer)
		res := h.serve(c, nil)

		hsSend(t, p, encodeHello(linkpb.ProtocolVersion, "peer", hsNonce(0x55), nil))
		rej := hsRecv(t, p)
		reason, fromAcceptor, err := decodeRejectFrame(rej)
		if err != nil {
			t.Fatalf("decode reject: %v", err)
		}
		if reason != linkpb.RejectReason_REJECT_REASON_ROLE_MISMATCH {
			t.Fatalf("reject reason = %v, want role mismatch", reason)
		}
		if fromAcceptor {
			t.Fatal("dialer's role-mismatch Reject set from_acceptor")
		}
		if r := waitHSResult(t, res); r.ok {
			t.Fatal("same-role dialer connection was installed")
		}
	})
}

// TestOpenerHandshakeRoleOutcomes checks the failure reason for every Reject
// received by an opener of either role and the from_acceptor bit it sends.
func TestOpenerHandshakeRoleOutcomes(t *testing.T) {
	cases := []struct {
		name               string
		openerRole         pairing.Role
		respond            *linkpb.Frame
		wantFailure        FailReason
		wantFromAcceptor   bool
		wantAnswerAccepted bool
	}{
		{
			name:             "dialer hello",
			openerRole:       pairing.RoleDialer,
			respond:          encodeHello(linkpb.ProtocolVersion, "acceptor", hsNonce(0x61), nil),
			wantFailure:      FailNone,
			wantFromAcceptor: false,
		},
		{
			name:             "acceptor hello",
			openerRole:       pairing.RoleAcceptor,
			respond:          encodeHello(linkpb.ProtocolVersion, "dialer", hsNonce(0x62), nil),
			wantFailure:      FailNone,
			wantFromAcceptor: true,
		},
		{
			name:             "dialer role mismatch",
			openerRole:       pairing.RoleDialer,
			respond:          encodeReject(linkpb.RejectReason_REJECT_REASON_ROLE_MISMATCH),
			wantFailure:      FailRoleMismatch,
			wantFromAcceptor: false,
		},
		{
			name:             "dialer role mismatch from acceptor",
			openerRole:       pairing.RoleDialer,
			respond:          encodeRejectFrom(linkpb.RejectReason_REJECT_REASON_ROLE_MISMATCH, true),
			wantFailure:      FailRoleMismatch,
			wantFromAcceptor: false,
		},
		{
			name:             "acceptor both acceptors",
			openerRole:       pairing.RoleAcceptor,
			respond:          encodeRejectFrom(linkpb.RejectReason_REJECT_REASON_ROLE_MISMATCH, true),
			wantFailure:      FailBothAcceptors,
			wantFromAcceptor: true,
		},
		{
			name:             "acceptor old dialer role mismatch",
			openerRole:       pairing.RoleAcceptor,
			respond:          encodeReject(linkpb.RejectReason_REJECT_REASON_ROLE_MISMATCH),
			wantFailure:      failOldDialerRoleMismatch,
			wantFromAcceptor: true,
		},
		{
			name:             "dialer duplicate",
			openerRole:       pairing.RoleDialer,
			respond:          encodeReject(linkpb.RejectReason_REJECT_REASON_DUPLICATE),
			wantFailure:      failDuplicate,
			wantFromAcceptor: false,
		},
		{
			name:             "acceptor duplicate",
			openerRole:       pairing.RoleAcceptor,
			respond:          encodeReject(linkpb.RejectReason_REJECT_REASON_DUPLICATE),
			wantFailure:      failDuplicate,
			wantFromAcceptor: true,
		},
		{
			name:             "acceptor not a peer",
			openerRole:       pairing.RoleAcceptor,
			respond:          encodeReject(linkpb.RejectReason_REJECT_REASON_NOT_A_PEER),
			wantFailure:      FailNotAPeer,
			wantFromAcceptor: true,
		},
		{
			name:             "acceptor version incompatible",
			openerRole:       pairing.RoleAcceptor,
			respond:          encodeReject(linkpb.RejectReason_REJECT_REASON_PROTOCOL_VERSION_INCOMPATIBLE),
			wantFailure:      FailVersionIncompatible,
			wantFromAcceptor: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHandshakeHarness(t)
			peer := Fingerprint{0x01, 0x61}
			c, _, p := h.newConn(t, peer)
			c.role = tc.openerRole
			results := hsDial(t, h.l, c)

			hello, err := decodeHello(hsRecv(t, p))
			if err != nil {
				t.Fatalf("decode opener Hello: %v", err)
			}
			if got := hello.GetFromAcceptor(); got != tc.wantFromAcceptor {
				t.Fatalf("opening Hello from_acceptor = %v, want %v", got, tc.wantFromAcceptor)
			}
			hsSend(t, p, tc.respond)

			r := waitHSDial(t, results)
			if r.failure != tc.wantFailure {
				t.Fatalf("failure = %v, want %v (err %v)", r.failure, tc.wantFailure, r.err)
			}
			if tc.wantFailure == FailNone {
				if r.err != nil {
					t.Fatalf("successful handshake returned %v", r.err)
				}
			} else if r.err == nil {
				t.Fatal("failed handshake returned no error")
			}
		})
	}
}

// TestOpenerSaltIsOpenerNonceThenAnswererNonce checks the salt order on the
// opener for both opener roles.
func TestOpenerSaltIsOpenerNonceThenAnswererNonce(t *testing.T) {
	for _, role := range []pairing.Role{pairing.RoleDialer, pairing.RoleAcceptor} {
		t.Run(role.String(), func(t *testing.T) {
			h := newHandshakeHarness(t)
			peer := Fingerprint{0x01, 0x62}
			c, _, p := h.newConn(t, peer)
			c.role = role
			results := hsDial(t, h.l, c)

			hello, err := decodeHello(hsRecv(t, p))
			if err != nil {
				t.Fatalf("decode opener Hello: %v", err)
			}
			answererNonce := hsNonce(0x63)
			hsSend(t, p, encodeHello(linkpb.ProtocolVersion, "peer", answererNonce, nil))

			r := waitHSDial(t, results)
			if r.failure != FailNone || r.err != nil {
				t.Fatalf("handshake failed: %+v", r)
			}
			want := append(append([]byte(nil), hello.GetNonce()...), answererNonce...)
			if !bytes.Equal(r.salt, want) {
				t.Fatalf("salt = %x, want opener nonce then answerer nonce %x", r.salt, want)
			}
		})
	}
}

// hsAllFF is the largest possible fingerprint, and hsZero is the smallest.
func hsAllFF() Fingerprint {
	var f Fingerprint
	for i := range f {
		f[i] = 0xFF
	}
	return f
}

// TestInboundOpeningHelloDuplicateRefused checks that an inbound opening Hello
// is answered Reject duplicate when the installed connection opened here is
// kept by the one-link rule, recording no failure and posting no notification.
func TestInboundOpeningHelloDuplicateRefused(t *testing.T) {
	h := newHandshakeHarness(t)
	self := h.peers.Fingerprint()
	peer := hsAllFF()
	if bytes.Compare(self[:], peer[:]) >= 0 {
		t.Fatal("test fingerprint is not smaller than the peer's")
	}
	h.peers.Add(peer, pairing.RoleDialer, "peer")
	recorder := newFailureRecorder()
	h.l.OnFailure(recorder.onFailure)

	installed := newRecordConn(t, peer, pairing.RoleDialer)
	installed.openedHere = true
	delivered, ok := h.l.install(peer, pairing.RoleDialer, installed, []byte("installed"), h.l.dropGeneration(peer))
	if !ok {
		t.Fatal("install returned false")
	}
	<-delivered
	installed.markStateDone()
	h.waitEvents(t, 1)

	c, _, p := h.newConn(t, peer)
	res := h.serve(c, nil)
	hsSend(t, p, encodeHelloFrom(linkpb.ProtocolVersion, "peer", hsNonce(0x71), nil, true))
	rej := hsRecv(t, p)
	reason, fromAcceptor, err := decodeRejectFrame(rej)
	if err != nil {
		t.Fatalf("decode reject: %v", err)
	}
	if reason != linkpb.RejectReason_REJECT_REASON_DUPLICATE {
		t.Fatalf("reject reason = %v, want duplicate", reason)
	}
	if fromAcceptor {
		t.Fatal("duplicate Reject set from_acceptor")
	}
	h.clock.Advance(h.l.rejectLinger)
	hsWaitClosed(t, c)
	if r := waitHSResult(t, res); r.ok {
		t.Fatal("the duplicate opening Hello was installed")
	}

	st := h.l.State(peer)
	if st.Phase != PhaseEstablished || st.LastFailure != FailNone || !st.OpenedHere {
		t.Fatalf("state after duplicate refusal = %+v, want the installed link unchanged", st)
	}
	h.l.mu.Lock()
	got := h.l.records[peer].conn
	h.l.mu.Unlock()
	if got != installed {
		t.Fatal("the duplicate refusal replaced the installed connection")
	}
	if n := h.eventCount(); n != 1 {
		t.Fatalf("duplicate refusal produced %d events, want the installed up only", n)
	}
	recorder.none(t, 100*time.Millisecond)
}

// TestInboundOpeningHelloFromSmallerSideReplacesInstalled checks that the
// larger side answers a peer-opened connection that the one-link rule keeps
// and replaces its own installed connection with it.
func TestInboundOpeningHelloFromSmallerSideReplacesInstalled(t *testing.T) {
	h := newHandshakeHarness(t)
	self := h.peers.Fingerprint()
	peer := Fingerprint{}
	if bytes.Compare(self[:], peer[:]) <= 0 {
		t.Fatal("test fingerprint is not larger than the peer's")
	}
	h.peers.Add(peer, pairing.RoleDialer, "peer")

	installed := newRecordConn(t, peer, pairing.RoleDialer)
	installed.openedHere = true
	delivered, ok := h.l.install(peer, pairing.RoleDialer, installed, []byte("installed"), h.l.dropGeneration(peer))
	if !ok {
		t.Fatal("install returned false")
	}
	<-delivered
	installed.markStateDone()
	h.waitEvents(t, 1)

	c, _, p := h.newConn(t, peer)
	res := h.serve(c, nil)
	hsSend(t, p, encodeHelloFrom(linkpb.ProtocolVersion, "peer", hsNonce(0x72), nil, true))
	if answer := hsRecv(t, p); answer.GetKind() != linkpb.KindHello {
		t.Fatalf("answer kind = %d, want hello", answer.GetKind())
	}
	r := waitHSResult(t, res)
	if !r.ok {
		t.Fatal("the peer-opened connection was not installed")
	}
	<-r.delivered
	evs := h.waitEvents(t, 3)
	if len(evs) != 3 || !evs[0].up || evs[1].up || !evs[2].up {
		t.Fatalf("events = %+v, want up, down, up", evs)
	}
	st := h.l.State(peer)
	if st.Phase != PhaseEstablished || st.OpenedHere {
		t.Fatalf("state = %+v, want established opened by the peer", st)
	}
	h.l.mu.Lock()
	got := h.l.records[peer].conn
	h.l.mu.Unlock()
	if got != c {
		t.Fatal("the peer-opened connection was not installed")
	}
	c.markStateDone()
}

// TestAcceptorOpenerHelloCarriesAddresses checks that the acceptor's opening
// Hello carries its list, that the dialer hands it to the peer table, and that
// the acceptor observes the dialer's list from the answer.
func TestAcceptorOpenerHelloCarriesAddresses(t *testing.T) {
	h := newHandshakeHarness(t)
	own := []config.AdvertisedAddr{
		{Kind: config.AdvertisedKindDirect, Addr: "198.51.100.14:17443"},
	}
	h.settings.SetAdvertised(own)
	peer := Fingerprint{0x01, 0x65}
	c, _, p := h.newConn(t, peer)
	c.role = pairing.RoleAcceptor
	results := hsDial(t, h.l, c)

	hello, err := decodeHello(hsRecv(t, p))
	if err != nil {
		t.Fatalf("decode opener Hello: %v", err)
	}
	if !hello.GetFromAcceptor() {
		t.Fatal("opening Hello did not set from_acceptor")
	}
	if got := addrsFromPB(hello.GetAdvertisedAddresses()); !reflect.DeepEqual(got, own) {
		t.Fatalf("opening Hello addresses = %+v, want %+v", got, own)
	}
	peerList := []config.AdvertisedAddr{
		{Kind: config.AdvertisedKindDirect, Addr: "198.51.100.15:17443"},
	}
	hsSend(t, p, encodeHello(linkpb.ProtocolVersion, "dialer", hsNonce(0x65), peerList))
	if r := waitHSDial(t, results); r.failure != FailNone || r.err != nil {
		t.Fatalf("handshake failed: %+v", r)
	}
	obs := h.peers.Observed(peer)
	if len(obs.PeerAddresses) != 1 || !reflect.DeepEqual(obs.PeerAddresses[0], peerList) {
		t.Fatalf("observed peer addresses = %+v, want [%+v]", obs.PeerAddresses, peerList)
	}
}

// TestAnswererSaltForAcceptorOpenerIsOpenerNonceThenOwn checks the salt order
// on the answering side of an acceptor's opening Hello.
func TestAnswererSaltForAcceptorOpenerIsOpenerNonceThenOwn(t *testing.T) {
	h := newHandshakeHarness(t)
	peer := Fingerprint{0x01, 0x63}
	h.peers.Add(peer, pairing.RoleDialer, "peer")
	c, _, p := h.newConn(t, peer)
	res := h.serve(c, nil)

	openerNonce := hsNonce(0x64)
	hsSend(t, p, encodeHelloFrom(linkpb.ProtocolVersion, "peer", openerNonce, nil, true))
	answer, err := decodeHello(hsRecv(t, p))
	if err != nil {
		t.Fatalf("decode answer: %v", err)
	}
	r := waitHSResult(t, res)
	if !r.ok {
		t.Fatal("handshake failed")
	}
	<-r.delivered
	evs := h.waitEvents(t, 1)
	want := append(append([]byte(nil), openerNonce...), answer.GetNonce()...)
	if !bytes.Equal(evs[0].salt, want) {
		t.Fatalf("salt = %x, want opener nonce then answerer nonce %x", evs[0].salt, want)
	}
}
