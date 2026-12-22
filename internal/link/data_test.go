package link

import (
	"bytes"
	"context"
	"errors"
	"net"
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

// dataInbox is a HandleDataOpen handler that records every accepted connection
// and returns nil.
type dataInbox struct {
	ch chan DataConn
}

func newDataInbox() *dataInbox { return &dataInbox{ch: make(chan DataConn, 32)} }

// acceptNow returns the next accepted connection.
func (b *dataInbox) acceptNow(t *testing.T) DataConn {
	t.Helper()
	select {
	case c := <-b.ch:
		return c
	case <-time.After(eventTimeout):
		t.Fatal("timed out waiting for an accepted file-transfer connection")
		return nil
	}
}

// recordingInbox registers itself as the handler and queues each accepted
// connection on ch.
func (b *dataInbox) register(l *Link) {
	l.HandleDataOpen(func(_ context.Context, c DataConn) error {
		b.ch <- c
		return nil
	})
}

// assertNoFileTransferRefusal fails when a path that the design does not audit
// wrote a file_transfer_refused record.
func assertNoFileTransferRefusal(t *testing.T, l *acceptTestLink) {
	t.Helper()
	for _, ev := range l.settings.Events() {
		if ev.Event == config.EventFileTransferRefused {
			t.Fatalf("an unaudited refusal wrote file_transfer_refused: %+v", ev)
		}
	}
}

// pairDirect listens on acceptor, pairs the two sides over a direct
// connection and waits until both links are established.
func pairDirect(t *testing.T, acceptor, dialer *acceptTestLink) string {
	t.Helper()
	if err := acceptor.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("Listen: %v", err)
	}
	addr := acceptor.Addr().String()
	linktest.Introduce(dialer.peers, acceptor.peers, dialer.settings.Alias(), acceptor.settings.Alias(), addr)
	acceptor.Start()
	dialer.Start()
	waitPairEstablished(t, acceptor, dialer)
	return addr
}

// pairRelayed pairs the two sides through relays and waits until both
// links are established.
func pairRelayed(t *testing.T, acceptor, dialer *acceptTestLink, relay string) {
	t.Helper()
	relays := acceptor.relaysFake()
	id, err := relayaddr.ID(relay, [32]byte(acceptor.peers.Fingerprint()))
	if err != nil {
		t.Fatalf("relay address: %v", err)
	}
	relays.RegisterPurpose(relay, id, func(c net.Conn, p relayclient.Purpose) {
		acceptor.AcceptRelayed(c, p)
	})
	linktest.IntroduceRelayed(dialer.peers, acceptor.peers, dialer.settings.Alias(), acceptor.settings.Alias(), relay)
	acceptor.Start()
	dialer.Start()
	waitPairEstablished(t, acceptor, dialer)
}

func waitPairEstablished(t *testing.T, acceptor, dialer *acceptTestLink) {
	t.Helper()
	fpA := acceptor.peers.Fingerprint()
	fpD := dialer.peers.Fingerprint()
	waitFor(t, func() bool {
		return acceptor.State(fpD).Phase == PhaseEstablished &&
			dialer.State(fpA).Phase == PhaseEstablished
	})
}

// acceptTestLink helpers for the relayed setups.

func (l *acceptTestLink) relaysFake() *relaylinktest.FakeRelays {
	fake, _ := l.relays.(*relaylinktest.FakeRelays)
	return fake
}

// installLinkWithOpener installs an established link record on l for peer with
// the given opener, so a test can route KindDataOpen by the link's opener
// without running a full handshake.
func installLinkWithOpener(t *testing.T, l *acceptTestLink, peer Fingerprint, role pairing.Role, openedHere bool) {
	t.Helper()
	c := newRecordConn(t, peer, role)
	c.openedHere = openedHere
	if _, ok := l.install(peer, role, c, []byte("installed"), l.dropGeneration(peer)); !ok {
		t.Fatal("install returned false")
	}
	c.markStateDone()
}

// rawServe starts serveInbound on a connection built over a new pipe whose
// remote is the given fingerprint, and returns the peer end.
func serveRaw(t *testing.T, l *acceptTestLink, fp Fingerprint, tr *trackedConn) (*conn, *pipeEnd, <-chan hsResult) {
	t.Helper()
	local, peer := newPipe(t)
	c := newConn(local, func() {}, peerIdentity{fp: fp, pub: make([]byte, 32), remote: "127.0.0.1:1"}, 8)
	c.start()
	ch := make(chan hsResult, 1)
	go func() {
		delivered, ok := l.serveInbound(c, tr)
		ch <- hsResult{delivered: delivered, ok: ok}
	}()
	return c, peer, ch
}

// trackedFor returns a tracked connection with the given purpose, tracked by
// l's unauthenticated registry so served paths can move it between pools.
func trackedFor(t *testing.T, l *acceptTestLink, purpose relayclient.Purpose) *trackedConn {
	t.Helper()
	local, remote := net.Pipe()
	t.Cleanup(func() {
		_ = local.Close()
		_ = remote.Close()
	})
	return l.unauth.trackRelayed(local, purpose)
}

// --- Opening ---------------------------------------------------------------

func TestOpenDataNotEstablished(t *testing.T) {
	l := newAcceptTestLink(t, "a", nil)
	peer := Fingerprint{0x11}

	if _, err := l.OpenData(context.Background(), peer, "offer"); !errors.Is(err, ErrNotEstablished) {
		t.Fatalf("OpenData with no peer = %v, want ErrNotEstablished", err)
	}

	l.peers.Add(peer, pairing.RoleDialer, "b")
	if _, err := l.OpenData(context.Background(), peer, "offer"); !errors.Is(err, ErrNotEstablished) {
		t.Fatalf("OpenData without an established link = %v, want ErrNotEstablished", err)
	}
}

// TestOpenDataOnAcceptorOpenedLink checks that both directions of a transfer
// work over a link the acceptor opened, and that the dialer's OpenData returns
// ErrNotOpener without dialing.
func TestOpenDataOnAcceptorOpenedLink(t *testing.T) {
	acceptor := newAcceptTestLink(t, "a", nil)
	dialer := newAcceptTestLink(t, "b", nil)
	if err := dialer.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("Listen: %v", err)
	}
	addr := dialer.Addr().String()
	fpAcceptor := acceptor.peers.Fingerprint()
	fpDialer := dialer.peers.Fingerprint()
	acceptor.peers.Add(fpDialer, pairing.RoleAcceptor, "dialer")
	dialer.peers.Add(fpAcceptor, pairing.RoleDialer, "acceptor")
	acceptor.Link.peers = &fixedCandidatePeers{FakePeers: acceptor.peers, addrs: []string{addr}}
	acceptor.notifier.start()
	dialer.notifier.start()

	acceptor.mu.Lock()
	rec := acceptor.ensureRecord(fpDialer, pairing.RoleAcceptor, PhaseWaiting)
	acceptor.mu.Unlock()
	dialer.mu.Lock()
	dialer.ensureRecord(fpAcceptor, pairing.RoleDialer, PhaseWaiting)
	dialer.mu.Unlock()
	done := make(chan dialOutcome, 1)
	go func() {
		done <- acceptor.dialRound(context.Background(), rec)
	}()
	waitFor(t, func() bool {
		return acceptor.State(fpDialer).Phase == PhaseEstablished &&
			dialer.State(fpAcceptor).Phase == PhaseEstablished
	})
	if !acceptor.State(fpDialer).OpenedHere || dialer.State(fpAcceptor).OpenedHere {
		t.Fatalf("opened flags: acceptor %+v, dialer %+v", acceptor.State(fpDialer), dialer.State(fpAcceptor))
	}

	inbox := newDataInbox()
	inbox.register(dialer.Link)
	var dialerDials atomic.Int32
	dialer.onDial = func(string) { dialerDials.Add(1) }
	if _, err := dialer.OpenData(context.Background(), fpAcceptor, "offer"); !errors.Is(err, ErrNotOpener) {
		t.Fatalf("dialer.OpenData = %v, want ErrNotOpener", err)
	}
	if n := dialerDials.Load(); n != 0 {
		t.Fatalf("dialer.OpenData dialed %d addresses, want none", n)
	}

	dc, err := acceptor.OpenData(context.Background(), fpDialer, "offer")
	if err != nil {
		t.Fatalf("acceptor.OpenData: %v", err)
	}
	t.Cleanup(func() { _ = dc.Close() })
	remote := inbox.acceptNow(t)
	assertRecords(t, dc, remote)

	acceptor.Drop(fpDialer)
	select {
	case <-done:
	case <-time.After(eventTimeout):
		t.Fatal("dialRound did not return after the link closed")
	}
}

func TestOpenDataDirect(t *testing.T) {
	acceptor := newAcceptTestLink(t, "a", nil)
	dialer := newAcceptTestLink(t, "b", nil)
	pairDirect(t, acceptor, dialer)
	fpA := acceptor.peers.Fingerprint()

	inbox := newDataInbox()
	inbox.register(acceptor.Link)

	dc, err := dialer.OpenData(context.Background(), fpA, "offer-1")
	if err != nil {
		t.Fatalf("OpenData: %v", err)
	}
	t.Cleanup(func() { _ = dc.Close() })
	if dc.Via() != "" {
		t.Fatalf("Via = %q, want empty for a direct connection", dc.Via())
	}
	if dc.Peer() != fpA || dc.OfferID() != "offer-1" {
		t.Fatalf("connection identity = %s/%q, want %s/offer-1", dc.Peer(), dc.OfferID(), fpA)
	}
	remote := inbox.acceptNow(t)

	assertRecords(t, dc, remote)
}

// assertRecords sends a record each way and checks it arrives.
func assertRecords(t *testing.T, a, b DataConn) {
	t.Helper()
	if err := a.Send([]byte("hello")); err != nil {
		t.Fatalf("Send: %v", err)
	}
	got, err := b.Recv()
	if err != nil {
		t.Fatalf("Recv: %v", err)
	}
	if !bytes.Equal(got, []byte("hello")) {
		t.Fatalf("record = %q, want hello", got)
	}
	if err := b.Send([]byte("world")); err != nil {
		t.Fatalf("Send back: %v", err)
	}
	got, err = a.Recv()
	if err != nil {
		t.Fatalf("Recv back: %v", err)
	}
	if !bytes.Equal(got, []byte("world")) {
		t.Fatalf("record = %q, want world", got)
	}
}

func TestOpenDataRelayed(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	acceptor := newAcceptTestLink(t, "a", relays)
	dialer := newAcceptTestLink(t, "b", relays)
	pairRelayed(t, acceptor, dialer, testRelayOne)
	fpA := acceptor.peers.Fingerprint()

	inbox := newDataInbox()
	inbox.register(acceptor.Link)

	dc, err := dialer.OpenData(context.Background(), fpA, "offer-2")
	if err != nil {
		t.Fatalf("OpenData: %v", err)
	}
	t.Cleanup(func() { _ = dc.Close() })
	if dc.Via() != testRelayOne {
		t.Fatalf("Via = %q, want %q", dc.Via(), testRelayOne)
	}
	remote := inbox.acceptNow(t)
	if got := dc.(*dataConn).c.id.remote; got == "" {
		t.Fatal("relayed connection has no remote")
	}
	assertRecords(t, dc, remote)

	purposes := relays.Purposes()
	if len(purposes) < 2 || purposes[0] != relayclient.PurposeLink || purposes[1] != relayclient.PurposeFile {
		t.Fatalf("relay dial purposes = %v, want a link dial then a file dial", purposes)
	}
}

func TestOpenDataRateLimited(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	acceptor := newAcceptTestLink(t, "a", relays)
	dialer := newAcceptTestLink(t, "b", relays)
	pairRelayed(t, acceptor, dialer, testRelayOne)
	fpA := acceptor.peers.Fingerprint()
	inbox := newDataInbox()
	inbox.register(acceptor.Link)

	relays.SetDialError(testRelayOne, &relayclient.Error{Reason: relayclient.Unreachable, Relay: testRelayOne})
	before := relays.DialCount(testRelayOne)
	for i := 0; i < dataAttemptBurst; i++ {
		if _, err := dialer.OpenData(context.Background(), fpA, "offer"); err == nil {
			t.Fatalf("attempt %d succeeded, want a dial error", i+1)
		}
	}
	if got := relays.DialCount(testRelayOne) - before; got != dataAttemptBurst {
		t.Fatalf("relay dialed %d times, want %d", got, dataAttemptBurst)
	}
	if _, err := dialer.OpenData(context.Background(), fpA, "offer"); !errors.Is(err, ErrDataRateLimited) {
		t.Fatalf("ninth attempt = %v, want ErrDataRateLimited", err)
	}
	if got := relays.DialCount(testRelayOne) - before; got != dataAttemptBurst {
		t.Fatalf("the rate-limited attempt dialed: %d dials", got)
	}

	// The bucket refills one token after its interval.
	dialer.clock.Advance(dataAttemptRefill)
	if _, err := dialer.OpenData(context.Background(), fpA, "offer"); errors.Is(err, ErrDataRateLimited) {
		t.Fatal("the bucket did not refill")
	}
}

func TestOpenDataFailedAttemptTriesNoOtherCandidate(t *testing.T) {
	acceptor := newAcceptTestLink(t, "a", nil)
	dialer := newAcceptTestLink(t, "b", nil)
	addr := pairDirect(t, acceptor, dialer)
	fpA := acceptor.peers.Fingerprint()

	// Configure a second, reachable candidate and stop listening: an OpenData
	// that failed over the link's path must not try it.
	acceptor2 := newAcceptTestLink(t, "x", nil)
	if err := acceptor2.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("Listen: %v", err)
	}
	alternate := acceptor2.Addr().String()
	dialer.peers.SetCandidates(fpA, []string{addr, alternate}, nil, addr)
	if err := acceptor.Listen(""); err != nil {
		t.Fatalf("stop listening: %v", err)
	}

	var mu sync.Mutex
	var dialed []string
	SetTestKnobs(dialer.Link, TestKnobs{OnDial: func(a string) {
		mu.Lock()
		dialed = append(dialed, a)
		mu.Unlock()
	}})

	if _, err := dialer.OpenData(context.Background(), fpA, "offer"); err == nil {
		t.Fatal("OpenData succeeded over a closed listener")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(dialed) != 1 || dialed[0] != addr {
		t.Fatalf("OpenData dialed %v, want only %q", dialed, addr)
	}
}

func TestOpenDataHandshakesSerialize(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	acceptor := newAcceptTestLink(t, "a", relays)
	dialer := newAcceptTestLink(t, "b", relays)
	pairRelayed(t, acceptor, dialer, testRelayOne)
	fpA := acceptor.peers.Fingerprint()

	release := make(chan struct{})
	var once sync.Once
	var entered sync.Mutex
	entries := 0
	acceptor.HandleDataOpen(func(ctx context.Context, c DataConn) error {
		entered.Lock()
		entries++
		first := entries == 1
		entered.Unlock()
		if first {
			<-release
		}
		return nil
	})

	firstDone := make(chan error, 1)
	go func() {
		dc, err := dialer.OpenData(context.Background(), fpA, "one")
		if dc != nil {
			_ = dc.Close()
		}
		firstDone <- err
	}()
	waitFor(t, func() bool {
		entered.Lock()
		defer entered.Unlock()
		return entries == 1
	})
	count := relays.DialCount(testRelayOne)

	secondDone := make(chan error, 1)
	go func() {
		dc, err := dialer.OpenData(context.Background(), fpA, "two")
		if dc != nil {
			_ = dc.Close()
		}
		secondDone <- err
	}()

	// The second handshake must wait for the first, so it does not dial.
	time.Sleep(100 * time.Millisecond)
	if got := relays.DialCount(testRelayOne); got != count {
		t.Fatalf("the second handshake dialed while the first waited: %d dials, want %d", got, count)
	}
	once.Do(func() { close(release) })
	if err := <-firstDone; err != nil {
		t.Fatalf("first OpenData: %v", err)
	}
	if err := <-secondDone; err != nil {
		t.Fatalf("second OpenData: %v", err)
	}
}

// TestOpenDataQueuedCheckNotOpener checks that an OpenData that waited for its
// turn returns ErrNotOpener without dialing when the link moved to a
// peer-opened connection while it waited.
func TestOpenDataQueuedCheckNotOpener(t *testing.T) {
	l := newAcceptTestLink(t, "a", nil)
	peer := Fingerprint{0x01, 0x77}
	installLinkWithOpener(t, l, peer, pairing.RoleAcceptor, true)
	var dials atomic.Int32
	l.onDial = func(string) { dials.Add(1) }

	dp, _ := l.dataPeerState(peer)
	dp.handshake <- struct{}{}
	l.dataMu.Lock()
	before := dp.tokens
	l.dataMu.Unlock()
	done := make(chan error, 1)
	go func() {
		dc, err := l.OpenData(context.Background(), peer, "offer")
		if dc != nil {
			_ = dc.Close()
		}
		done <- err
	}()
	waitFor(t, func() bool {
		l.dataMu.Lock()
		defer l.dataMu.Unlock()
		return dp.tokens < before
	})
	l.mu.Lock()
	rec := l.records[peer]
	rec.openedHere = false
	if rec.conn != nil {
		rec.conn.openedHere = false
	}
	l.mu.Unlock()
	<-dp.handshake
	select {
	case err := <-done:
		if !errors.Is(err, ErrNotOpener) {
			t.Fatalf("OpenData after queued opener change = %v, want ErrNotOpener", err)
		}
	case <-time.After(eventTimeout):
		t.Fatal("queued OpenData did not return")
	}
	if n := dials.Load(); n != 0 {
		t.Fatalf("queued OpenData dialed %d addresses, want none", n)
	}
}

func TestOpenDataRecordLimit(t *testing.T) {
	acceptor := newAcceptTestLink(t, "a", nil)
	dialer := newAcceptTestLink(t, "b", nil)
	pairDirect(t, acceptor, dialer)
	fpA := acceptor.peers.Fingerprint()
	inbox := newDataInbox()
	inbox.register(acceptor.Link)

	dc, err := dialer.OpenData(context.Background(), fpA, "offer")
	if err != nil {
		t.Fatalf("OpenData: %v", err)
	}
	t.Cleanup(func() { _ = dc.Close() })
	remote := inbox.acceptNow(t)

	if err := dc.Send(make([]byte, MaxDataRecord+1)); err == nil {
		t.Fatal("Send accepted a record above MaxDataRecord")
	}
	// The connection still carries a record within the limit.
	if err := dc.Send([]byte("ok")); err != nil {
		t.Fatalf("Send after a refused record: %v", err)
	}
	if got, err := remote.Recv(); err != nil || !bytes.Equal(got, []byte("ok")) {
		t.Fatalf("Recv = %q, %v, want ok", got, err)
	}

	// An oversized record from the peer closes the receiving connection.
	oversize := &linkpb.Frame{Kind: linkpb.KindData, Payload: make([]byte, MaxDataRecord+1)}
	if err := remote.(*dataConn).c.stream.Send(oversize); err != nil {
		t.Fatalf("send oversized frame: %v", err)
	}
	if _, err := dc.Recv(); err == nil {
		t.Fatal("Recv accepted an oversized record")
	}
	select {
	case <-dc.(*dataConn).c.done():
	case <-time.After(eventTimeout):
		t.Fatal("the connection stayed open after an oversized record")
	}
}

func TestOpenDataOtherFrameCloses(t *testing.T) {
	acceptor := newAcceptTestLink(t, "a", nil)
	dialer := newAcceptTestLink(t, "b", nil)
	pairDirect(t, acceptor, dialer)
	fpA := acceptor.peers.Fingerprint()
	inbox := newDataInbox()
	inbox.register(acceptor.Link)

	dc, err := dialer.OpenData(context.Background(), fpA, "offer")
	if err != nil {
		t.Fatalf("OpenData: %v", err)
	}
	remote := inbox.acceptNow(t)

	// A frame other than KindData after KindDataAccept closes the connection.
	if err := remote.(*dataConn).c.stream.Send(&linkpb.Frame{Kind: linkpb.KindHello}); err != nil {
		t.Fatalf("send non-KindData frame: %v", err)
	}
	if _, err := dc.Recv(); err == nil {
		t.Fatal("Recv accepted a non-KindData frame")
	}
	select {
	case <-dc.(*dataConn).c.done():
	case <-time.After(eventTimeout):
		t.Fatal("the connection stayed open after a non-KindData frame")
	}
}

func TestOpenDataLinkCarriesFrames(t *testing.T) {
	acceptor := newAcceptTestLink(t, "a", nil)
	dialer := newAcceptTestLink(t, "b", nil)
	pairDirect(t, acceptor, dialer)
	fpA := acceptor.peers.Fingerprint()
	inbox := newDataInbox()
	inbox.register(acceptor.Link)
	acceptor.HandleRequest(1000, func(_ context.Context, _ Fingerprint, f Frame) Frame {
		return Frame{Kind: 1001, Payload: append([]byte("reply:"), f.Payload...)}
	})

	dc, err := dialer.OpenData(context.Background(), fpA, "offer")
	if err != nil {
		t.Fatalf("OpenData: %v", err)
	}
	t.Cleanup(func() { _ = dc.Close() })
	remote := inbox.acceptNow(t)
	for i := 0; i < 8; i++ {
		if err := dc.Send([]byte("record")); err != nil {
			t.Fatalf("Send: %v", err)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	reply, sent, err := dialer.Request(ctx, fpA, Frame{Kind: 1000, Payload: []byte("ping")})
	if err != nil || !sent {
		t.Fatalf("Request = %v, sent %v", err, sent)
	}
	if string(reply.Payload) != "reply:ping" || reply.Kind != 1001 {
		t.Fatalf("reply = %d/%q", reply.Kind, reply.Payload)
	}
	for i := 0; i < 8; i++ {
		if got, err := remote.Recv(); err != nil || !bytes.Equal(got, []byte("record")) {
			t.Fatalf("record %d = %q, %v", i, got, err)
		}
	}
}

// --- Accepting -------------------------------------------------------------

func TestServeDataOpenAccepted(t *testing.T) {
	l := newAcceptTestLink(t, "a", relaylinktest.NewFakeRelays())
	peer := Fingerprint{0x21}
	l.peers.Add(peer, pairing.RoleAcceptor, "b")
	installLinkWithOpener(t, l, peer, pairing.RoleAcceptor, false)
	inbox := newDataInbox()
	inbox.register(l.Link)

	c, p, ch := serveRaw(t, l, peer, nil)
	hsSend(t, p, encodeDataOpen("offer-9"))
	if f := hsRecv(t, p); f.GetKind() != linkpb.KindDataAccept {
		t.Fatalf("answer kind = %d, want KindDataAccept", f.GetKind())
	}
	if r := waitHSResult(t, ch); r.ok {
		t.Fatal("serveInbound reported a link for a file-transfer connection")
	}
	dc := inbox.acceptNow(t)
	if dc.OfferID() != "offer-9" || dc.Peer() != peer || dc.Via() != "" {
		t.Fatalf("connection = %s/%q/%q", dc.Peer(), dc.OfferID(), dc.Via())
	}

	// The peer end may send records now.
	hsSend(t, p, &linkpb.Frame{Kind: linkpb.KindData, Payload: []byte("rec")})
	if got, err := dc.Recv(); err != nil || !bytes.Equal(got, []byte("rec")) {
		t.Fatalf("Recv = %q, %v", got, err)
	}
	_ = c
}

func TestServeDataOpenNoHandler(t *testing.T) {
	l := newAcceptTestLink(t, "a", relaylinktest.NewFakeRelays())
	peer := Fingerprint{0x22}
	l.peers.Add(peer, pairing.RoleAcceptor, "b")
	installLinkWithOpener(t, l, peer, pairing.RoleAcceptor, false)

	_, p, ch := serveRaw(t, l, peer, nil)
	hsSend(t, p, encodeDataOpen("offer"))
	reason, err := decodeReject(hsRecv(t, p))
	if err != nil || reason != linkpb.RejectReason_REJECT_REASON_REFUSED {
		t.Fatalf("reject = %v, %v, want refused", reason, err)
	}
	if r := waitHSResult(t, ch); r.ok {
		t.Fatal("an unhandled file-transfer connection became a link")
	}
	assertNoFileTransferRefusal(t, l)
}

func TestServeDataOpenRoleMismatch(t *testing.T) {
	t.Run("no established link", func(t *testing.T) {
		l := newAcceptTestLink(t, "a", relaylinktest.NewFakeRelays())
		peer := Fingerprint{0x23}
		l.peers.Add(peer, pairing.RoleDialer, "b")

		_, p, ch := serveRaw(t, l, peer, nil)
		hsSend(t, p, encodeDataOpen("offer"))
		f := hsRecv(t, p)
		reason, fromAcceptor, err := decodeRejectFrame(f)
		if err != nil || reason != linkpb.RejectReason_REJECT_REASON_ROLE_MISMATCH {
			t.Fatalf("reject = %v, %v, want role mismatch", reason, err)
		}
		if fromAcceptor {
			t.Fatal("dialer's role-mismatch Reject set from_acceptor")
		}
		waitHSResult(t, ch)

		ev := l.settings.WaitEvent(t, config.EventFileTransferRefused)
		if ev.Detail != detailRoleMismatch || ev.MergeKey != detailRoleMismatch {
			t.Fatalf("audit = %q/%q, want %q", ev.Detail, ev.MergeKey, detailRoleMismatch)
		}
		if ev.Peer == nil || ev.Peer.Fingerprint != peer {
			t.Fatalf("audit peer = %+v", ev.Peer)
		}
	})

	t.Run("this side opened the current connection", func(t *testing.T) {
		l := newAcceptTestLink(t, "a", relaylinktest.NewFakeRelays())
		peer := Fingerprint{0x2e}
		l.peers.Add(peer, pairing.RoleAcceptor, "b")
		installLinkWithOpener(t, l, peer, pairing.RoleAcceptor, true)

		_, p, ch := serveRaw(t, l, peer, nil)
		hsSend(t, p, encodeDataOpen("offer"))
		f := hsRecv(t, p)
		reason, fromAcceptor, err := decodeRejectFrame(f)
		if err != nil || reason != linkpb.RejectReason_REJECT_REASON_ROLE_MISMATCH {
			t.Fatalf("reject = %v, %v, want role mismatch", reason, err)
		}
		if !fromAcceptor {
			t.Fatal("acceptor's role-mismatch Reject did not set from_acceptor")
		}
		waitHSResult(t, ch)

		ev := l.settings.WaitEvent(t, config.EventFileTransferRefused)
		if ev.Detail != detailRoleMismatch || ev.MergeKey != detailRoleMismatch {
			t.Fatalf("audit = %q/%q, want %q", ev.Detail, ev.MergeKey, detailRoleMismatch)
		}
		if ev.Peer == nil || ev.Peer.Fingerprint != peer {
			t.Fatalf("audit peer = %+v", ev.Peer)
		}
	})
}

func TestServeDataOpenHandlerRefuses(t *testing.T) {
	cases := []struct {
		name   string
		err    error
		reason linkpb.RejectReason
	}{
		{"refused", RefuseData(DataRefused), linkpb.RejectReason_REJECT_REASON_REFUSED},
		{"busy", RefuseData(DataBusy), linkpb.RejectReason_REJECT_REASON_BUSY},
		{"plain error", errors.New("no stream"), linkpb.RejectReason_REJECT_REASON_REFUSED},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			l := newAcceptTestLink(t, "a", relaylinktest.NewFakeRelays())
			peer := Fingerprint{0x24}
			l.peers.Add(peer, pairing.RoleAcceptor, "b")
			installLinkWithOpener(t, l, peer, pairing.RoleAcceptor, false)
			l.HandleDataOpen(func(context.Context, DataConn) error { return tc.err })

			_, p, ch := serveRaw(t, l, peer, nil)
			hsSend(t, p, encodeDataOpen("offer"))
			reason, err := decodeReject(hsRecv(t, p))
			if err != nil || reason != tc.reason {
				t.Fatalf("reject = %v, %v, want %v", reason, err, tc.reason)
			}
			waitHSResult(t, ch)
			assertNoFileTransferRefusal(t, l)
		})
	}
}

func TestServeDataOpenUnknownFingerprint(t *testing.T) {
	l := newAcceptTestLink(t, "a", relaylinktest.NewFakeRelays())
	stranger := Fingerprint{0x25}

	_, p, ch := serveRaw(t, l, stranger, nil)
	hsSend(t, p, encodeDataOpen("offer"))
	reason, err := decodeReject(hsRecv(t, p))
	if err != nil || reason != linkpb.RejectReason_REJECT_REASON_NOT_A_PEER {
		t.Fatalf("reject = %v, %v, want not a peer", reason, err)
	}
	waitHSResult(t, ch)
	ev := l.settings.WaitEvent(t, config.EventConnectionRejected)
	if ev.Peer == nil || ev.Peer.Fingerprint != stranger {
		t.Fatalf("connection_rejected peer = %+v", ev.Peer)
	}
}

func TestServeDataOpenConnectionTypeMismatch(t *testing.T) {
	cases := []struct {
		name    string
		purpose relayclient.Purpose
		frame   func() *linkpb.Frame
	}{
		{"file connection with Hello", relayclient.PurposeFile, func() *linkpb.Frame {
			return encodeHello(linkpb.ProtocolVersion, "b", hsNonce(4), nil)
		}},
		{"link connection with KindDataOpen", relayclient.PurposeLink, func() *linkpb.Frame {
			return encodeDataOpen("offer")
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			l := newAcceptTestLink(t, "a", relaylinktest.NewFakeRelays())
			peer := Fingerprint{0x26}
			l.peers.Add(peer, pairing.RoleAcceptor, "b")
			tr := trackedFor(t, l, tc.purpose)

			c, p, ch := serveRaw(t, l, peer, tr)
			hsSend(t, p, tc.frame())
			waitHSResult(t, ch)
			select {
			case <-c.done():
			case <-time.After(eventTimeout):
				t.Fatal("the mismatched connection stayed open")
			}
			ev := l.settings.WaitEvent(t, config.EventFileTransferRefused)
			if ev.Detail != detailConnectionTypeMismatch || ev.MergeKey != detailConnectionTypeMismatch {
				t.Fatalf("audit = %q/%q, want %q", ev.Detail, ev.MergeKey, detailConnectionTypeMismatch)
			}
		})
	}
}

func TestServeDataOpenStalledTakesNoAdmitFile(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	l := newAcceptTestLink(t, "a", relays)
	peer := Fingerprint{0x27}
	l.peers.Add(peer, pairing.RoleAcceptor, "b")
	inbox := newDataInbox()
	inbox.register(l.Link)

	client, server := net.Pipe()
	t.Cleanup(func() { _ = client.Close() })
	l.AcceptRelayed(relaylinktest.RelayConn(server, testRelayOne), relayclient.PurposeFile)

	l.clock.WaitPending(t, 1)
	l.clock.Advance(l.firstFrameTimeout)
	awaitClosedConn(t, client)
	if n := relays.AdmitFileCalls(); n != 0 {
		t.Fatalf("a stalled file connection called AdmitFile %d times", n)
	}
}

func TestServeDataOpenAdmitFileFails(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	relays.SetAdmitFileError(errors.New("relay full"))
	l := newAcceptTestLink(t, "a", relays)
	peer := Fingerprint{0x28}
	l.peers.Add(peer, pairing.RoleAcceptor, "b")
	installLinkWithOpener(t, l, peer, pairing.RoleAcceptor, false)
	inbox := newDataInbox()
	inbox.register(l.Link)
	// A failure after the handler accepted still hands the connection to the
	// accepted callback, naming it as not admitted, so the transfer waiting for it
	// ends as a lost connection.
	accepted := make(chan DataConn, 1)
	admitted := make(chan bool, 1)
	l.HandleDataAccepted(func(c DataConn, ok bool) { accepted <- c; admitted <- ok })

	tr := trackedFor(t, l, relayclient.PurposeFile)
	c, p, ch := serveRaw(t, l, peer, tr)
	hsSend(t, p, encodeDataOpen("offer"))
	reason, err := decodeReject(hsRecv(t, p))
	if err != nil || reason != linkpb.RejectReason_REJECT_REASON_BUSY {
		t.Fatalf("reject = %v, %v, want busy", reason, err)
	}
	waitHSResult(t, ch)
	select {
	case got := <-accepted:
		if got == nil {
			t.Fatal("the accepted callback received no connection")
		}
		if <-admitted {
			t.Fatal("a connection whose AdmitFile failed was reported admitted")
		}
	case <-time.After(eventTimeout):
		t.Fatal("the accepted callback did not receive the connection")
	}
	l.clock.Advance(l.rejectLinger)
	select {
	case <-c.done():
	case <-time.After(eventTimeout):
		t.Fatal("the connection was not closed")
	}
	if n := relays.AdmitFileCalls(); n != 1 {
		t.Fatalf("AdmitFile calls = %d, want 1", n)
	}
	assertNoFileTransferRefusal(t, l)
}

// TestServeDataOpenDropDuringHandlerHandsOff checks that a Drop while the handler
// runs fails the accept: the accepted callback receives the connection with
// ok false, so the transfer waiting for it ends as a lost connection.
func TestServeDataOpenDropDuringHandlerHandsOff(t *testing.T) {
	l := newAcceptTestLink(t, "a", relaylinktest.NewFakeRelays())
	peer := Fingerprint{0x2c}
	l.peers.Add(peer, pairing.RoleAcceptor, "b")
	installLinkWithOpener(t, l, peer, pairing.RoleAcceptor, false)
	entered := make(chan struct{})
	release := make(chan struct{})
	l.HandleDataOpen(func(context.Context, DataConn) error {
		close(entered)
		<-release
		return nil
	})
	accepted := make(chan bool, 1)
	l.HandleDataAccepted(func(_ DataConn, ok bool) { accepted <- ok })

	_, p, ch := serveRaw(t, l, peer, nil)
	hsSend(t, p, encodeDataOpen("offer"))
	<-entered
	l.Drop(peer)
	close(release)
	waitHSResult(t, ch)
	select {
	case ok := <-accepted:
		if ok {
			t.Fatal("a connection dropped while the handler ran was reported admitted")
		}
	case <-time.After(eventTimeout):
		t.Fatal("the accepted callback was not called")
	}
}

// TestServeDataOpenAnswerWriteFails checks that a failure to write KindDataAccept
// fails the accept: the accepted callback receives the connection with ok false.
func TestServeDataOpenAnswerWriteFails(t *testing.T) {
	l := newAcceptTestLink(t, "a", relaylinktest.NewFakeRelays())
	peer := Fingerprint{0x2d}
	l.peers.Add(peer, pairing.RoleAcceptor, "b")
	installLinkWithOpener(t, l, peer, pairing.RoleAcceptor, false)
	entered := make(chan struct{})
	release := make(chan struct{})
	l.HandleDataOpen(func(context.Context, DataConn) error {
		close(entered)
		<-release
		return nil
	})
	accepted := make(chan bool, 1)
	l.HandleDataAccepted(func(_ DataConn, ok bool) { accepted <- ok })

	_, p, ch := serveRaw(t, l, peer, nil)
	hsSend(t, p, encodeDataOpen("offer"))
	<-entered
	// Break the connection so the answer's write fails.
	p.closeBoth()
	close(release)
	waitHSResult(t, ch)
	select {
	case ok := <-accepted:
		if ok {
			t.Fatal("a connection whose answer failed was reported admitted")
		}
	case <-time.After(eventTimeout):
		t.Fatal("the accepted callback was not called")
	}
}

func TestServeDataOpenCapOfEight(t *testing.T) {
	l := newAcceptTestLink(t, "a", relaylinktest.NewFakeRelays())
	peer := Fingerprint{0x29}
	l.peers.Add(peer, pairing.RoleAcceptor, "b")
	installLinkWithOpener(t, l, peer, pairing.RoleAcceptor, false)

	release := make(chan struct{})
	var mu sync.Mutex
	entries := 0
	l.HandleDataOpen(func(context.Context, DataConn) error {
		mu.Lock()
		entries++
		mu.Unlock()
		<-release
		return nil
	})

	var conns []*conn
	for i := 0; i < maxDataConnsPerPeer; i++ {
		c, p, _ := serveRaw(t, l, peer, nil)
		conns = append(conns, c)
		hsSend(t, p, encodeDataOpen("offer"))
	}
	waitFor(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return entries == maxDataConnsPerPeer
	})

	c, p, ch := serveRaw(t, l, peer, nil)
	hsSend(t, p, encodeDataOpen("offer"))
	reason, err := decodeReject(hsRecv(t, p))
	if err != nil || reason != linkpb.RejectReason_REJECT_REASON_BUSY {
		t.Fatalf("ninth connection = %v, %v, want busy", reason, err)
	}
	waitHSResult(t, ch)
	l.clock.Advance(l.rejectLinger)
	select {
	case <-c.done():
	case <-time.After(eventTimeout):
		t.Fatal("the refused connection stayed open")
	}

	close(release)
	for _, c := range conns {
		select {
		case <-c.done():
			t.Fatal("an established file-transfer connection closed")
		default:
		}
	}
	assertNoFileTransferRefusal(t, l)
}

// TestAcceptedFileConnsLeaveKnownPeerPool checks that accepted file-transfer
// connections leave the known-peer pool, so the link reconnects with eight open
// and a ninth is refused as busy.
func TestAcceptedFileConnsLeaveKnownPeerPool(t *testing.T) {
	acceptor := newAcceptTestLink(t, "a", nil)
	dialer := newAcceptTestLink(t, "b", nil)
	pairDirect(t, acceptor, dialer)
	fpA := acceptor.peers.Fingerprint()
	fpD := dialer.peers.Fingerprint()
	inbox := newDataInbox()
	inbox.register(acceptor.Link)

	var local, remote []DataConn
	for i := 0; i < maxDataConnsPerPeer; i++ {
		dc, err := dialer.OpenData(context.Background(), fpA, "offer")
		if err != nil {
			t.Fatalf("OpenData %d: %v", i+1, err)
		}
		local = append(local, dc)
		remote = append(remote, inbox.acceptNow(t))
	}
	// Let the attempt bucket refill, so the ninth attempt dials and the peer
	// refuses it.
	dialer.clock.Advance(dataAttemptRefill)
	if _, err := dialer.OpenData(context.Background(), fpA, "ninth"); err == nil {
		t.Fatal("the ninth OpenData succeeded with eight established")
	} else {
		var refused *DataRefusedError
		if !errors.As(err, &refused) || refused.Reason != DataBusy {
			t.Fatalf("ninth OpenData = %v, want a busy DataRefusedError", err)
		}
	}

	waitFor(t, func() bool {
		acceptor.unauth.mu.Lock()
		defer acceptor.unauth.mu.Unlock()
		return acceptor.unauth.known.Len() == 0
	})

	// End the link; the dialer redials. If the eight file connections still
	// counted toward the known-peer pool, the new link connection would evict one.
	acceptor.mu.Lock()
	if rec := acceptor.records[fpD]; rec != nil && rec.conn != nil {
		rec.conn.closeAsync(FailConnectionLost)
	}
	acceptor.mu.Unlock()
	waitFor(t, func() bool {
		return acceptor.State(fpD).Phase == PhaseEstablished && dialer.State(fpA).Phase == PhaseEstablished
	})

	for i := range local {
		assertRecords(t, local[i], remote[i])
	}
}

// --- Life beside the link --------------------------------------------------

func TestLinkDownKeepsDataConnDropAndCloseEndThem(t *testing.T) {
	t.Run("link down keeps it and Drop closes it", func(t *testing.T) {
		acceptor := newAcceptTestLink(t, "a", nil)
		dialer := newAcceptTestLink(t, "b", nil)
		pairDirect(t, acceptor, dialer)
		fpA := acceptor.peers.Fingerprint()
		fpD := dialer.peers.Fingerprint()
		inbox := newDataInbox()
		inbox.register(acceptor.Link)

		dc, err := dialer.OpenData(context.Background(), fpA, "offer")
		if err != nil {
			t.Fatalf("OpenData: %v", err)
		}
		remote := inbox.acceptNow(t)

		// End the link from the acceptor side; the file-transfer connection stays.
		acceptor.mu.Lock()
		if rec := acceptor.records[fpD]; rec != nil && rec.conn != nil {
			rec.conn.closeAsync(FailConnectionLost)
		}
		acceptor.mu.Unlock()
		assertRecords(t, dc, remote)

		dialer.Drop(fpA)
		select {
		case <-dc.(*dataConn).c.done():
		case <-time.After(eventTimeout):
			t.Fatal("Drop did not close the file-transfer connection")
		}
	})

	t.Run("Close closes it", func(t *testing.T) {
		acceptor := newAcceptTestLink(t, "a", nil)
		dialer := newAcceptTestLink(t, "b", nil)
		pairDirect(t, acceptor, dialer)
		fpA := acceptor.peers.Fingerprint()
		inbox := newDataInbox()
		inbox.register(acceptor.Link)

		dc, err := dialer.OpenData(context.Background(), fpA, "offer")
		if err != nil {
			t.Fatalf("OpenData: %v", err)
		}
		inbox.acceptNow(t)

		dialer.Close()
		select {
		case <-dc.(*dataConn).c.done():
		case <-time.After(eventTimeout):
			t.Fatal("Close did not close the file-transfer connection")
		}
	})
}

func TestCloseNewestDataConnThrough(t *testing.T) {
	l := newAcceptTestLink(t, "a", nil)
	fp := Fingerprint{0x30}
	mk := func(via string, seq uint64) *dataConn {
		dc := &dataConn{l: l.Link, c: newTestConn(t), peer: fp, via: via, seq: seq}
		l.dataMu.Lock()
		l.dataPeerLocked(fp, l.clock.Now()).conns[dc] = struct{}{}
		l.dataMu.Unlock()
		return dc
	}
	older := mk(testRelayOne, 1)
	newest := mk(testRelayOne, 3)
	other := mk(testRelayTwo, 5)
	pending := mk(testRelayOne, 0)

	l.closeNewestDataConnThrough(testRelayOne)
	select {
	case <-newest.c.done():
	default:
		t.Fatal("the newest connection through the relay stayed open")
	}
	for name, dc := range map[string]*dataConn{"older": older, "other relay": other, "pending": pending} {
		select {
		case <-dc.c.done():
			t.Fatalf("%s connection closed, want it open", name)
		default:
		}
	}
}

func newTestConn(t *testing.T) *conn {
	t.Helper()
	local, _ := newPipe(t)
	c := newConn(local, func() {}, peerIdentity{pub: make([]byte, 32)}, 8)
	c.start()
	return c
}

func TestRelayRefusalClosesNewestFileConnection(t *testing.T) {
	cases := []struct {
		name   string
		err    error
		closes bool
	}{
		{"user limit", &relayclient.Error{Reason: relayclient.UserLimit, Relay: testRelayOne}, true},
		{"target busy", &relayclient.Error{Reason: relayclient.CannotJoin, Relay: testRelayOne}, true},
		{"relay full", &relayclient.Error{Reason: relayclient.RelayFull, Relay: testRelayOne}, false},
		{"target not registered", &relayclient.Error{Reason: relayclient.TargetNotRegistered, Relay: testRelayOne}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			relays := relaylinktest.NewFakeRelays()
			acceptor := newAcceptTestLink(t, "a", relays)
			dialer := newAcceptTestLink(t, "b", relays)
			pairRelayed(t, acceptor, dialer, testRelayOne)
			fpA := acceptor.peers.Fingerprint()
			fpD := dialer.peers.Fingerprint()
			inbox := newDataInbox()
			inbox.register(acceptor.Link)

			first, err := dialer.OpenData(context.Background(), fpA, "one")
			if err != nil {
				t.Fatalf("OpenData: %v", err)
			}
			inbox.acceptNow(t)
			second, err := dialer.OpenData(context.Background(), fpA, "two")
			if err != nil {
				t.Fatalf("OpenData: %v", err)
			}
			inbox.acceptNow(t)

			// Fail the next relay attempt, then end the link. The dialer's
			// immediate round fails with the scripted reason.
			relays.SetDialError(testRelayOne, tc.err)
			before := relays.DialCount(testRelayOne)
			acceptor.mu.Lock()
			if rec := acceptor.records[fpD]; rec != nil && rec.conn != nil {
				rec.conn.closeAsync(FailConnectionLost)
			}
			acceptor.mu.Unlock()
			waitFor(t, func() bool { return relays.DialCount(testRelayOne) > before })

			closed := func(dc DataConn) bool {
				select {
				case <-dc.(*dataConn).c.done():
					return true
				default:
					return false
				}
			}
			if tc.closes {
				waitFor(t, func() bool { return closed(second) })
			} else {
				time.Sleep(100 * time.Millisecond)
				if closed(second) {
					t.Fatal("an unrelated relay failure closed a file-transfer connection")
				}
			}
			if closed(first) {
				t.Fatal("the older file-transfer connection was closed")
			}
		})
	}
}

// TestServeDataOpenStrangerNeverFileAudited checks that a stranger's connection
// is recorded only as connection_rejected: a KindDataOpen on a type-link
// connection, a Hello on a type-file connection and a PairRequest on a type-file
// connection never produce file_transfer_refused.
func TestServeDataOpenStrangerNeverFileAudited(t *testing.T) {
	cases := []struct {
		name    string
		purpose relayclient.Purpose
		frame   *linkpb.Frame
	}{
		{"link connection with KindDataOpen", relayclient.PurposeLink, encodeDataOpen("offer")},
		{"file connection with Hello", relayclient.PurposeFile, encodeHello(linkpb.ProtocolVersion, "b", hsNonce(9), nil)},
		{"file connection with PairRequest", relayclient.PurposeFile, &linkpb.Frame{Kind: pairingpb.KindPairRequest}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			l := newAcceptTestLink(t, "a", relaylinktest.NewFakeRelays())
			stranger := Fingerprint{0x40}
			tr := trackedFor(t, l, tc.purpose)
			_, p, ch := serveRaw(t, l, stranger, tr)
			hsSend(t, p, tc.frame)
			waitHSResult(t, ch)

			rejected := false
			for _, ev := range l.settings.Events() {
				if ev.Event == config.EventFileTransferRefused {
					t.Fatalf("a stranger produced file_transfer_refused: %+v", ev)
				}
				if ev.Event == config.EventConnectionRejected && ev.Peer != nil && ev.Peer.Fingerprint == stranger {
					rejected = true
				}
			}
			if !rejected {
				t.Fatal("the stranger produced no connection_rejected record")
			}
		})
	}
}

// TestServeDataOpenRefusalReleasesSlot checks that a refused handler returns the
// per-peer slot: more than the cap of refusals all answer refused rather than
// busy, and an accepting handler still finds room.
func TestServeDataOpenRefusalReleasesSlot(t *testing.T) {
	l := newAcceptTestLink(t, "a", relaylinktest.NewFakeRelays())
	peer := Fingerprint{0x41}
	l.peers.Add(peer, pairing.RoleAcceptor, "b")
	installLinkWithOpener(t, l, peer, pairing.RoleAcceptor, false)
	l.HandleDataOpen(func(context.Context, DataConn) error { return RefuseData(DataRefused) })

	for i := 0; i < maxDataConnsPerPeer+2; i++ {
		_, p, ch := serveRaw(t, l, peer, nil)
		hsSend(t, p, encodeDataOpen("offer"))
		reason, err := decodeReject(hsRecv(t, p))
		if err != nil || reason != linkpb.RejectReason_REJECT_REASON_REFUSED {
			t.Fatalf("refusal %d answered %v, %v; a leaked slot would make it busy", i+1, reason, err)
		}
		waitHSResult(t, ch)
	}

	l.HandleDataOpen(func(context.Context, DataConn) error { return nil })
	_, p, ch := serveRaw(t, l, peer, nil)
	hsSend(t, p, encodeDataOpen("offer"))
	if f := hsRecv(t, p); f.GetKind() != linkpb.KindDataAccept {
		t.Fatalf("accepting handler answered kind %d, want KindDataAccept", f.GetKind())
	}
	waitHSResult(t, ch)
}

// TestServeDataOpenAdmitFileFailureReleasesSlot checks that AdmitFile failures
// free their slot: eight failures leave room for a later accepted connection.
func TestServeDataOpenAdmitFileFailureReleasesSlot(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	relays.SetAdmitFileError(errors.New("at the cap"))
	l := newAcceptTestLink(t, "a", relays)
	peer := Fingerprint{0x42}
	l.peers.Add(peer, pairing.RoleAcceptor, "b")
	installLinkWithOpener(t, l, peer, pairing.RoleAcceptor, false)
	inbox := newDataInbox()
	inbox.register(l.Link)

	for i := 0; i < maxDataConnsPerPeer; i++ {
		tr := trackedFor(t, l, relayclient.PurposeFile)
		_, p, ch := serveRaw(t, l, peer, tr)
		hsSend(t, p, encodeDataOpen("offer"))
		reason, err := decodeReject(hsRecv(t, p))
		if err != nil || reason != linkpb.RejectReason_REJECT_REASON_BUSY {
			t.Fatalf("admission failure %d answered %v, %v, want busy", i+1, reason, err)
		}
		waitHSResult(t, ch)
	}

	relays.SetAdmitFileError(nil)
	tr := trackedFor(t, l, relayclient.PurposeFile)
	_, p, ch := serveRaw(t, l, peer, tr)
	hsSend(t, p, encodeDataOpen("offer"))
	if f := hsRecv(t, p); f.GetKind() != linkpb.KindDataAccept {
		t.Fatalf("after the failures the peer answered kind %d, want KindDataAccept", f.GetKind())
	}
	waitHSResult(t, ch)
	inbox.acceptNow(t)
}

// TestServeDataOpenRefusedAfterDrop checks that a Drop between the role lookup
// and the handler refuses the connection and the handler never runs.
func TestServeDataOpenRefusedAfterDrop(t *testing.T) {
	l := newAcceptTestLink(t, "a", relaylinktest.NewFakeRelays())
	peer := Fingerprint{0x43}
	l.peers.Add(peer, pairing.RoleAcceptor, "b")
	installLinkWithOpener(t, l, peer, pairing.RoleAcceptor, false)
	ran := make(chan struct{}, 1)
	l.HandleDataOpen(func(context.Context, DataConn) error {
		ran <- struct{}{}
		return nil
	})
	l.peers.SetRoleHook(func(fp Fingerprint) { l.Drop(fp) })

	_, p, ch := serveRaw(t, l, peer, nil)
	hsSend(t, p, encodeDataOpen("offer"))
	reason, err := decodeReject(hsRecv(t, p))
	if err != nil || reason != linkpb.RejectReason_REJECT_REASON_ROLE_MISMATCH {
		t.Fatalf("after Drop the answer = %v, %v, want role mismatch", reason, err)
	}
	waitHSResult(t, ch)
	select {
	case <-ran:
		t.Fatal("the handler ran after the peer was dropped")
	default:
	}
}

// TestOpenDataDropDuringHandshake checks that dropping the peer while OpenData
// waits for the answer aborts it with an error.
func TestOpenDataDropDuringHandshake(t *testing.T) {
	acceptor := newAcceptTestLink(t, "a", nil)
	dialer := newAcceptTestLink(t, "b", nil)
	pairDirect(t, acceptor, dialer)
	fpA := acceptor.peers.Fingerprint()

	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	acceptor.HandleDataOpen(func(context.Context, DataConn) error {
		entered <- struct{}{}
		<-release
		return nil
	})

	done := make(chan error, 1)
	go func() {
		dc, err := dialer.OpenData(context.Background(), fpA, "offer")
		if dc != nil {
			_ = dc.Close()
		}
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(eventTimeout):
		t.Fatal("the acceptor never saw the KindDataOpen")
	}
	dialer.Drop(fpA)
	close(release)

	select {
	case err := <-done:
		if !errors.Is(err, ErrNotEstablished) {
			t.Fatalf("OpenData after Drop = %v, want ErrNotEstablished", err)
		}
	case <-time.After(eventTimeout):
		t.Fatal("OpenData did not return after Drop")
	}
}

// TestOpenDataHandshakeWaitHonorsContext checks that a canceled context ends a
// wait for another handshake without dialing.
func TestOpenDataHandshakeWaitHonorsContext(t *testing.T) {
	acceptor := newAcceptTestLink(t, "a", nil)
	dialer := newAcceptTestLink(t, "b", nil)
	pairDirect(t, acceptor, dialer)
	fpA := acceptor.peers.Fingerprint()

	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	acceptor.HandleDataOpen(func(context.Context, DataConn) error {
		entered <- struct{}{}
		<-release
		return nil
	})

	firstDone := make(chan error, 1)
	go func() {
		dc, err := dialer.OpenData(context.Background(), fpA, "one")
		if dc != nil {
			_ = dc.Close()
		}
		firstDone <- err
	}()
	select {
	case <-entered:
	case <-time.After(eventTimeout):
		t.Fatal("the acceptor never saw the first KindDataOpen")
	}

	ctx, cancel := context.WithCancel(context.Background())
	secondDone := make(chan error, 1)
	go func() {
		dc, err := dialer.OpenData(ctx, fpA, "two")
		if dc != nil {
			_ = dc.Close()
		}
		secondDone <- err
	}()
	cancel()
	select {
	case err := <-secondDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("the waiting OpenData = %v, want context.Canceled", err)
		}
	case <-time.After(eventTimeout):
		t.Fatal("a canceled OpenData did not return")
	}
	close(release)
	if err := <-firstDone; err != nil {
		t.Fatalf("the first OpenData: %v", err)
	}
}

// TestClosedDataConnReleasesSlot checks that closing one of eight established
// connections frees its slot for a ninth.
func TestClosedDataConnReleasesSlot(t *testing.T) {
	acceptor := newAcceptTestLink(t, "a", nil)
	dialer := newAcceptTestLink(t, "b", nil)
	pairDirect(t, acceptor, dialer)
	fpA := acceptor.peers.Fingerprint()
	fpD := dialer.peers.Fingerprint()
	inbox := newDataInbox()
	inbox.register(acceptor.Link)

	var local []DataConn
	for i := 0; i < maxDataConnsPerPeer; i++ {
		dc, err := dialer.OpenData(context.Background(), fpA, "offer")
		if err != nil {
			t.Fatalf("OpenData %d: %v", i+1, err)
		}
		local = append(local, dc)
		inbox.acceptNow(t)
	}

	_ = local[0].Close()
	waitFor(t, func() bool {
		acceptor.dataMu.Lock()
		defer acceptor.dataMu.Unlock()
		dp := acceptor.dataPeers[fpD]
		return dp != nil && dp.slots < maxDataConnsPerPeer
	})
	// One more attempt token, then the ninth connection fits.
	dialer.clock.Advance(dataAttemptRefill)
	dc, err := dialer.OpenData(context.Background(), fpA, "ninth")
	if err != nil {
		t.Fatalf("OpenData after a slot was freed: %v", err)
	}
	t.Cleanup(func() { _ = dc.Close() })
	inbox.acceptNow(t)
}

// TestRefusalsKeepLinkEstablished checks that the link stays established through
// a file-transfer refusal and still carries frames.
func TestRefusalsKeepLinkEstablished(t *testing.T) {
	acceptor := newAcceptTestLink(t, "a", nil)
	dialer := newAcceptTestLink(t, "b", nil)
	pairDirect(t, acceptor, dialer)
	fpA := acceptor.peers.Fingerprint()
	fpD := dialer.peers.Fingerprint()
	acceptor.HandleDataOpen(func(context.Context, DataConn) error { return RefuseData(DataBusy) })
	acceptor.HandleRequest(1000, func(context.Context, Fingerprint, Frame) Frame {
		return Frame{Kind: 1001, Payload: []byte("ok")}
	})

	if _, err := dialer.OpenData(context.Background(), fpA, "offer"); err == nil {
		t.Fatal("OpenData succeeded although the handler refused")
	} else {
		var refused *DataRefusedError
		if !errors.As(err, &refused) || refused.Reason != DataBusy {
			t.Fatalf("OpenData = %v, want a busy DataRefusedError", err)
		}
	}
	if acceptor.State(fpD).Phase != PhaseEstablished || dialer.State(fpA).Phase != PhaseEstablished {
		t.Fatal("a file-transfer refusal ended the link")
	}
	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	reply, _, err := dialer.Request(ctx, fpA, Frame{Kind: 1000})
	if err != nil || string(reply.Payload) != "ok" {
		t.Fatalf("the link no longer carries frames: %v", err)
	}
}

// TestStrangersLeaveNoDataPeers checks that unknown fingerprints never create
// file-transfer state, whether they send a direct KindDataOpen or a first frame
// on a type-file connection.
func TestStrangersLeaveNoDataPeers(t *testing.T) {
	l := newAcceptTestLink(t, "a", relaylinktest.NewFakeRelays())
	strangers := []Fingerprint{{0x71}, {0x72}, {0x73}}
	for _, fp := range strangers {
		_, p, ch := serveRaw(t, l, fp, nil)
		hsSend(t, p, encodeDataOpen("offer"))
		waitHSResult(t, ch)

		tr := trackedFor(t, l, relayclient.PurposeFile)
		_, p2, ch2 := serveRaw(t, l, fp, tr)
		hsSend(t, p2, encodeHello(linkpb.ProtocolVersion, "b", hsNonce(1), nil))
		waitHSResult(t, ch2)
	}
	l.dataMu.Lock()
	n := len(l.dataPeers)
	l.dataMu.Unlock()
	if n != 0 {
		t.Fatalf("strangers left %d dataPeer entries", n)
	}
}

// TestDataConnSendBlocksUntilRead checks that Send blocks while the peer reads
// nothing and returns an error once the connection closes.
func TestDataConnSendBlocksUntilRead(t *testing.T) {
	local, peer := newPipe(t)
	fp := Fingerprint{0x51}
	c := newConn(local, func() { peer.closeBoth() }, peerIdentity{fp: fp, pub: make([]byte, 32), remote: "127.0.0.1:1"}, 8)
	c.start()
	c.startReader()
	dc := &dataConn{c: c, peer: fp, offerID: "offer"}
	local.blockSend = make(chan struct{})

	done := make(chan error, 1)
	go func() { done <- dc.Send(make([]byte, MaxDataRecord)) }()
	select {
	case err := <-done:
		t.Fatalf("Send returned %v while the peer read nothing", err)
	case <-time.After(150 * time.Millisecond):
	}
	select {
	case <-c.done():
		t.Fatal("the connection closed instead of blocking Send")
	default:
	}

	if err := dc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("the blocked Send returned nil after Close")
		}
	case <-time.After(eventTimeout):
		t.Fatal("the blocked Send did not return after Close")
	}
}

// TestDataConnSendBackpressure checks that a peer which stops reading blocks the
// sender well before 1025 records, without ErrQueueFull and without closing the
// connection.
func TestDataConnSendBackpressure(t *testing.T) {
	acceptor := newAcceptTestLink(t, "a", nil)
	dialer := newAcceptTestLink(t, "b", nil)
	pairDirect(t, acceptor, dialer)
	fpA := acceptor.peers.Fingerprint()
	inbox := newDataInbox()
	inbox.register(acceptor.Link)

	dc, err := dialer.OpenData(context.Background(), fpA, "offer")
	if err != nil {
		t.Fatalf("OpenData: %v", err)
	}
	defer func() { _ = dc.Close() }()
	_ = inbox.acceptNow(t) // never read from it

	const attempts = 1025
	record := make([]byte, 64<<10)
	var sent atomic.Int64
	done := make(chan error, 1)
	go func() {
		for i := 0; i < attempts; i++ {
			if err := dc.Send(record); err != nil {
				done <- err
				return
			}
			sent.Add(1)
		}
		done <- nil
	}()

	last := int64(-1)
	stable := 0
	deadline := time.Now().Add(eventTimeout)
	for {
		select {
		case err := <-done:
			t.Fatalf("all %d sends returned (error %v); a peer that reads nothing must block Send", attempts, err)
		default:
		}
		n := sent.Load()
		if n == last {
			stable++
		} else {
			stable = 0
			last = n
		}
		if stable >= 20 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("Send never blocked; %d records accepted", n)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if n := sent.Load(); n >= attempts {
		t.Fatalf("Send accepted all %d records without blocking", n)
	}
	select {
	case <-dc.(*dataConn).c.done():
		t.Fatal("the connection closed instead of back-pressuring Send")
	default:
	}

	_ = dc.Close()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("the blocked Send returned nil after Close")
		}
	case <-time.After(eventTimeout):
		t.Fatal("the blocked Send did not return after Close")
	}
}

// TestAcceptThenCloseDoesNotRegisterDeadConn checks that a connection closed in
// the window between KindDataAccept and markDataConnEstablished is not added to
// the registry or the slot count.
func TestAcceptThenCloseDoesNotRegisterDeadConn(t *testing.T) {
	acceptor := newAcceptTestLink(t, "a", nil)
	dialer := newAcceptTestLink(t, "b", nil)
	pairDirect(t, acceptor, dialer)
	fpA := acceptor.peers.Fingerprint()
	fpD := dialer.peers.Fingerprint()
	inbox := newDataInbox()
	inbox.register(acceptor.Link)

	hookDC := make(chan *dataConn, 1)
	SetTestKnobs(acceptor.Link, TestKnobs{AfterDataAccept: func(dc *dataConn) {
		hookDC <- dc
		_ = dc.Close()
		// Let the watcher release the connection before markDataConnEstablished
		// runs, which is the window under test.
		deadline := time.Now().Add(5 * time.Second)
		for {
			acceptor.dataMu.Lock()
			_, present := acceptor.dataPeers[fpD].conns[dc]
			acceptor.dataMu.Unlock()
			if !present || time.Now().After(deadline) {
				return
			}
			time.Sleep(time.Millisecond)
		}
	}})

	dc, err := dialer.OpenData(context.Background(), fpA, "offer")
	if dc != nil {
		t.Cleanup(func() { _ = dc.Close() })
	}
	_ = err // the close may reach the dialer before or after its answer

	var hookConn *dataConn
	select {
	case hookConn = <-hookDC:
	case <-time.After(eventTimeout):
		t.Fatal("the accept hook did not run")
	}
	// Let serveDataOpen finish the step after the hook.
	time.Sleep(50 * time.Millisecond)

	acceptor.dataMu.Lock()
	dp := acceptor.dataPeers[fpD]
	_, present := dp.conns[hookConn]
	slots := dp.slots
	acceptor.dataMu.Unlock()
	if present {
		t.Fatal("a connection closed after KindDataAccept was registered as established")
	}
	if slots != 0 {
		t.Fatalf("per-peer slots = %d after the only connection closed, want 0", slots)
	}
}

// TestServeDataOpenSendWaitsForAccept checks that a record the acceptor writes
// at once on acceptance never reaches the stream before KindDataAccept: without
// the gate the opener reads a KindData frame where it expects the answer.
func TestServeDataOpenSendWaitsForAccept(t *testing.T) {
	acceptor := newAcceptTestLink(t, "a", nil)
	dialer := newAcceptTestLink(t, "b", nil)
	pairDirect(t, acceptor, dialer)
	fpA := acceptor.peers.Fingerprint()

	acceptor.HandleDataOpen(func(_ context.Context, c DataConn) error {
		go func() { _ = c.Send([]byte("immediate")) }()
		return nil
	})
	for i := 0; i < 12; i++ {
		// Refill the per-peer attempt bucket, which the fake clock does not move.
		dialer.clock.Advance(10 * time.Second)
		dc, err := dialer.OpenData(context.Background(), fpA, "offer")
		if err != nil {
			t.Fatalf("round %d: OpenData: %v", i, err)
		}
		rec, err := dc.Recv()
		if err != nil || string(rec) != "immediate" {
			_ = dc.Close()
			t.Fatalf("round %d: Recv = %q, %v", i, rec, err)
		}
		_ = dc.Close()
		time.Sleep(2 * time.Millisecond)
	}
}
