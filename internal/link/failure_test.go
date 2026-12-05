package link

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/link/linkpb"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/internal/testkit/linktest"
	"github.com/wangzw/peers/internal/testkit/relaylinktest"
)

type failureRecord struct {
	peer   Fingerprint
	report FailureReport
}

// failureRecorder collects the reports delivered to one OnFailure callback.
type failureRecorder struct {
	ch chan failureRecord
}

func newFailureRecorder() *failureRecorder {
	return &failureRecorder{ch: make(chan failureRecord, 32)}
}

func (r *failureRecorder) onFailure(peer Fingerprint, report FailureReport) {
	r.ch <- failureRecord{peer: peer, report: report}
}

func (r *failureRecorder) next(t *testing.T) failureRecord {
	t.Helper()
	select {
	case rec := <-r.ch:
		return rec
	case <-time.After(eventTimeout):
		t.Fatal("no failure report was delivered")
		return failureRecord{}
	}
}

func (r *failureRecorder) none(t *testing.T, d time.Duration) {
	t.Helper()
	select {
	case rec := <-r.ch:
		t.Fatalf("unexpected failure report: peer %s, %+v", rec.peer, rec.report)
	case <-time.After(d):
	}
}

// waitLinkWorkers waits until every goroutine the Link started has exited. A
// dial round posts its report before its loop exits, and the notifier delivers
// in posting order, so a sentinel posted after this returns follows any report
// of that round.
func waitLinkWorkers(t *testing.T, l *Link) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		l.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(eventTimeout):
		t.Fatalf("the Link's goroutines did not exit within %v", eventTimeout)
	}
}

// assertNoFailureReported checks that no report has been posted. The sentinel
// it posts is queued behind anything posted earlier, and reports are delivered
// in posting order; real reports never set NotRegisteredOnly.
func assertNoFailureReported(t *testing.T, l *Link, r *failureRecorder, peer Fingerprint) {
	t.Helper()
	l.postFailure(peer, FailureReport{LastFailure: FailVersionIncompatible, NotRegisteredOnly: true})
	got := r.next(t)
	if got.peer != peer || !got.report.NotRegisteredOnly {
		t.Fatalf("unexpected failure report: peer %s, %+v", got.peer, got.report)
	}
}

func TestOnFailureReportsUnreachableRound(t *testing.T) {
	fp := linktest.NewFakePeers(t).Fingerprint()
	dialer := newAcceptTestLink(t, "b", nil)
	rec := newFailureRecorder()
	dialer.OnFailure(rec.onFailure)
	dialer.peers.Add(fp, pairing.RoleDialer, "a", failingDirectAddr(t))
	dialer.Start()

	got := rec.next(t)
	if got.peer != fp {
		t.Fatalf("report peer = %s, want %s", got.peer, fp)
	}
	if got.report.LastFailure != FailUnreachable {
		t.Fatalf("LastFailure = %v, want unreachable", got.report.LastFailure)
	}
	if got.report.LastRelayFailure != (RelayFailure{}) {
		t.Fatalf("LastRelayFailure = %+v, want none", got.report.LastRelayFailure)
	}
	if got.report.NotRegisteredOnly {
		t.Fatal("NotRegisteredOnly = true, want false")
	}
	rec.none(t, 200*time.Millisecond)
}

func TestOnFailureReportsHelloFailure(t *testing.T) {
	t.Run("role mismatch", func(t *testing.T) {
		acceptor, addr := newListeningAcceptor(t, "a")
		dialer := newAcceptTestLink(t, "b", nil)
		rec := newFailureRecorder()
		dialer.OnFailure(rec.onFailure)
		acceptor.peers.Add(dialer.peers.Fingerprint(), pairing.RoleDialer, "b")
		dialer.peers.Add(acceptor.peers.Fingerprint(), pairing.RoleDialer, "a", addr)
		dialer.Start()

		got := rec.next(t)
		if got.report.LastFailure != FailRoleMismatch {
			t.Fatalf("LastFailure = %v, want role mismatch", got.report.LastFailure)
		}
		rec.none(t, 200*time.Millisecond)
	})

	t.Run("version incompatible", func(t *testing.T) {
		acceptor := newAcceptTestLink(t, "a", nil)
		acceptor.protocolVersion = linkpb.ProtocolVersion + 1
		dialer := newAcceptTestLink(t, "b", nil)
		dialerRec := newFailureRecorder()
		acceptorRec := newFailureRecorder()
		dialer.OnFailure(dialerRec.onFailure)
		acceptor.OnFailure(acceptorRec.onFailure)
		// The acceptor holds the dialer as an acceptor-side peer before Start, so
		// the refused Hello finds a link record and posts a report.
		acceptor.peers.Add(dialer.peers.Fingerprint(), pairing.RoleAcceptor, "b")
		acceptor.Start()
		if err := acceptor.Listen("127.0.0.1:0"); err != nil {
			t.Fatalf("Listen: %v", err)
		}
		addr := acceptor.Addr().String()
		dialer.peers.Add(acceptor.peers.Fingerprint(), pairing.RoleDialer, "a", addr)
		dialer.Start()

		if got := dialerRec.next(t); got.report.LastFailure != FailVersionIncompatible {
			t.Fatalf("dialer LastFailure = %v, want version incompatible", got.report.LastFailure)
		}
		if got := acceptorRec.next(t); got.report.LastFailure != FailVersionIncompatible {
			t.Fatalf("acceptor LastFailure = %v, want version incompatible", got.report.LastFailure)
		}
		dialerRec.none(t, 200*time.Millisecond)
		acceptorRec.none(t, 200*time.Millisecond)
	})

	t.Run("not a peer", func(t *testing.T) {
		acceptor, addr := newListeningAcceptor(t, "a")
		dialer := newAcceptTestLink(t, "b", nil)
		rec := newFailureRecorder()
		dialer.OnFailure(rec.onFailure)
		dialer.peers.Add(acceptor.peers.Fingerprint(), pairing.RoleDialer, "a", addr)
		dialer.Start()

		got := rec.next(t)
		if got.report.LastFailure != FailNotAPeer {
			t.Fatalf("LastFailure = %v, want not a peer", got.report.LastFailure)
		}
		waitFor(t, func() bool { return dialer.State(got.peer).Phase == PhaseRejected })
		rec.none(t, 200*time.Millisecond)
	})
}

func TestOnFailureReportsPairDialHelloFailure(t *testing.T) {
	acceptor, addr := newListeningAcceptor(t, "a")
	dialer := newAcceptTestLink(t, "b", nil)
	dialer.settings.SetReconnect(time.Hour, time.Hour)
	rec := newFailureRecorder()
	dialer.OnFailure(rec.onFailure)
	// Start the notifier before pairing, as the Broker does; no peer is in the
	// table yet, so Start starts no dial loop.
	dialer.Start()

	fpAcceptor := acceptor.peers.Fingerprint()
	acceptor.peers.Add(dialer.peers.Fingerprint(), pairing.RoleDialer, "b")
	dialer.peers.Add(fpAcceptor, pairing.RoleDialer, "a", addr)

	if err := dialer.PairDial(context.Background(), addr, nil, func(pairing.PairConn) error { return nil }); err != nil {
		t.Fatalf("PairDial: %v", err)
	}

	got := rec.next(t)
	if got.peer != fpAcceptor {
		t.Fatalf("report peer = %s, want %s", got.peer, fpAcceptor)
	}
	if got.report.LastFailure != FailRoleMismatch {
		t.Fatalf("LastFailure = %v, want role mismatch", got.report.LastFailure)
	}
	rec.none(t, 200*time.Millisecond)
}

func TestOnFailureCarriesRelayFailure(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	dialer := newAcceptTestLink(t, "b", relays)
	fp := linktest.NewFakePeers(t).Fingerprint()
	relays.SetDialError(roundRelayOne, &relayclient.Error{Reason: relayclient.UserLimit, Relay: roundRelayOne})
	rec := newFailureRecorder()
	dialer.OnFailure(rec.onFailure)
	dialer.peers.Add(fp, pairing.RoleDialer, "a", relayCandidateFor(t, roundRelayOne, fp))
	dialer.Start()

	got := rec.next(t)
	if got.report.LastFailure != FailUnreachable {
		t.Fatalf("LastFailure = %v, want unreachable", got.report.LastFailure)
	}
	want := RelayFailure{Reason: RelayFailUserLimit, Relay: roundRelayOne}
	if got.report.LastRelayFailure != want {
		t.Fatalf("LastRelayFailure = %+v, want %+v", got.report.LastRelayFailure, want)
	}
}

// TestOnFailureIncomingVersionFailureNeedsNoConnection checks that an incoming
// Hello refused for an incompatible version is reported only when the peer has
// no installed connection: with one installed it describes no failed attempt to
// establish a link.
func TestOnFailureIncomingVersionFailureNeedsNoConnection(t *testing.T) {
	h := newHandshakeHarness(t)
	peer := Fingerprint{0xE2}
	hsAddAcceptor(h.peers, peer, "peer")
	h.l.mu.Lock()
	h.l.ensureRecord(peer, pairing.RoleAcceptor, PhaseWaiting)
	h.l.mu.Unlock()

	rec := newFailureRecorder()
	h.l.OnFailure(rec.onFailure)

	refuse := func() {
		c, _, p := h.newConn(t, peer)
		res := h.serve(c, nil)
		hsSend(t, p, encodeHello(linkpb.ProtocolVersion+1, "peer", hsNonce(0x31), nil))
		reason, err := decodeReject(hsRecv(t, p))
		if err != nil {
			t.Fatalf("decode reject: %v", err)
		}
		if reason != linkpb.RejectReason_REJECT_REASON_PROTOCOL_VERSION_INCOMPATIBLE {
			t.Fatalf("reject reason = %v, want version incompatible", reason)
		}
		if r := waitHSResult(t, res); r.ok {
			t.Fatal("version mismatch was installed")
		}
		h.clock.Advance(h.l.rejectLinger)
	}

	// No connection installed: the refused Hello is a failed attempt to
	// establish a link, so it is reported.
	refuse()
	got := rec.next(t)
	if got.peer != peer {
		t.Fatalf("report peer = %s, want %s", got.peer, peer)
	}
	if got.report.LastFailure != FailVersionIncompatible {
		t.Fatalf("LastFailure = %v, want version incompatible", got.report.LastFailure)
	}

	// A connection is installed: the refused Hello is not reported.
	installed, _, _ := h.newConn(t, peer)
	gen := h.l.dropGeneration(peer)
	delivered, ok := h.l.install(peer, pairing.RoleAcceptor, installed, []byte{0x01}, gen)
	if !ok {
		t.Fatal("installing the connection failed")
	}
	<-delivered

	refuse()
	assertNoFailureReported(t, h.l, rec, peer)
}

func TestOnFailurePostsNoneOnDroppedRecord(t *testing.T) {
	fp := linktest.NewFakePeers(t).Fingerprint()
	dialer := newAcceptTestLink(t, "b", nil)
	rec := newFailureRecorder()
	dialer.OnFailure(rec.onFailure)

	started := make(chan struct{}, 1)
	release := make(chan struct{})
	dialer.dialContext = func(context.Context, string, string) (net.Conn, error) {
		select {
		case started <- struct{}{}:
		default:
		}
		<-release
		return nil, errors.New("connection refused")
	}
	dialer.peers.Add(fp, pairing.RoleDialer, "a", "127.0.0.1:9")
	dialer.Start()

	select {
	case <-started:
	case <-time.After(eventTimeout):
		t.Fatal("the dial round never started")
	}
	dialer.Drop(fp)
	close(release)
	waitLinkWorkers(t, dialer.Link)
	assertNoFailureReported(t, dialer.Link, rec, fp)
}

func TestOnFailurePostsNoneOnClosedLink(t *testing.T) {
	fp := linktest.NewFakePeers(t).Fingerprint()
	dialer := newAcceptTestLink(t, "b", nil)
	rec := newFailureRecorder()
	dialer.OnFailure(rec.onFailure)

	started := make(chan struct{}, 1)
	dialer.dialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		select {
		case started <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	dialer.peers.Add(fp, pairing.RoleDialer, "a", "127.0.0.1:9")
	dialer.Start()

	select {
	case <-started:
	case <-time.After(eventTimeout):
		t.Fatal("the dial round never started")
	}
	dialer.Close()
	rec.none(t, 300*time.Millisecond)
}

func TestOnFailurePostsNoneOnCanceledLoop(t *testing.T) {
	fp := linktest.NewFakePeers(t).Fingerprint()
	dialer := newAcceptTestLink(t, "b", nil)
	rec := newFailureRecorder()
	dialer.OnFailure(rec.onFailure)

	started := make(chan struct{}, 1)
	release := make(chan struct{})
	dialer.dialContext = func(context.Context, string, string) (net.Conn, error) {
		select {
		case started <- struct{}{}:
		default:
		}
		<-release
		return nil, errors.New("connection refused")
	}
	dialer.peers.Add(fp, pairing.RoleDialer, "a", "127.0.0.1:9")
	dialer.Start()

	select {
	case <-started:
	case <-time.After(eventTimeout):
		t.Fatal("the dial round never started")
	}
	dialer.mu.Lock()
	if r := dialer.records[fp]; r != nil && r.cancelLoop != nil {
		r.cancelLoop()
	}
	dialer.mu.Unlock()
	close(release)
	waitLinkWorkers(t, dialer.Link)
	assertNoFailureReported(t, dialer.Link, rec, fp)
}

func TestOnFailurePostsNoneOnFailedDirectProbe(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	dialer := newProbeNode(t, "dialer", relays)
	acceptor := newProbeNode(t, "acceptor", relays)
	establishRelayed(t, dialer, acceptor, relays)

	rec := newFailureRecorder()
	dialer.OnFailure(rec.onFailure)
	var dials atomic.Int32
	dialer.onDial = func(string) { dials.Add(1) }

	dialer.clock.Advance(dialer.settings.DirectProbeInterval())
	waitFor(t, func() bool { return dials.Load() >= 1 })
	waitProbeArmed(t, dialer, dialer.settings.DirectProbeInterval())
	rec.none(t, 300*time.Millisecond)
}

func TestOnFailureReportBeforeUp(t *testing.T) {
	acceptor, addr := newListeningAcceptor(t, "a")
	dialer := newAcceptTestLink(t, "b", nil)
	dialer.settings.SetReconnect(time.Second, time.Minute)
	fpAcceptor := acceptor.peers.Fingerprint()
	acceptor.peers.Add(dialer.peers.Fingerprint(), pairing.RoleAcceptor, "b")
	dialer.peers.Add(fpAcceptor, pairing.RoleDialer, "a", addr)

	var first atomic.Bool
	dialer.dialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		if first.CompareAndSwap(false, true) {
			return nil, &net.OpError{Op: "dial", Net: network, Err: errors.New("connection refused")}
		}
		return (&net.Dialer{}).DialContext(ctx, network, address)
	}

	var mu sync.Mutex
	var order []string
	dialer.OnFailure(func(peer Fingerprint, _ FailureReport) {
		// A callback that runs under Link.mu would deadlock here.
		_ = dialer.State(peer)
		mu.Lock()
		order = append(order, "report")
		mu.Unlock()
	})
	up := make(chan struct{}, 1)
	dialer.Subscribe(func(Fingerprint, []byte) {
		mu.Lock()
		order = append(order, "up")
		mu.Unlock()
		select {
		case up <- struct{}{}:
		default:
		}
	}, func(Fingerprint) {})

	dialer.Start()
	st := waitBackoff(t, dialer.Link, fpAcceptor, dialer.clock, time.Second)
	dialer.clock.Advance(st.NextDial.Sub(dialer.clock.Now()))

	select {
	case <-up:
	case <-time.After(eventTimeout):
		t.Fatal("the link never came up")
	}
	mu.Lock()
	got := append([]string(nil), order...)
	mu.Unlock()
	if len(got) < 2 || got[0] != "report" || got[1] != "up" {
		t.Fatalf("delivery order = %v, want the report before up", got)
	}
}

// TestOnFailureReportHoldsTheUpEvent checks that the report is delivered on the
// notifier goroutine: with the report callback blocked, the next round still
// establishes and queues the up event, no onUp runs, and once the callback
// returns the order is report then up.
func TestOnFailureReportHoldsTheUpEvent(t *testing.T) {
	acceptor, addr := newListeningAcceptor(t, "a")
	dialer := newAcceptTestLink(t, "b", nil)
	dialer.settings.SetReconnect(time.Second, time.Minute)
	fpAcceptor := acceptor.peers.Fingerprint()
	acceptor.peers.Add(dialer.peers.Fingerprint(), pairing.RoleAcceptor, "b")
	dialer.peers.Add(fpAcceptor, pairing.RoleDialer, "a", addr)

	var first atomic.Bool
	dialer.dialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		if first.CompareAndSwap(false, true) {
			return nil, &net.OpError{Op: "dial", Net: network, Err: errors.New("connection refused")}
		}
		return (&net.Dialer{}).DialContext(ctx, network, address)
	}
	dials := make(chan struct{}, 8)
	dialer.onDial = func(string) {
		select {
		case dials <- struct{}{}:
		default:
		}
	}

	reportEntered := make(chan struct{})
	releaseReport := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseReport) }) }
	t.Cleanup(release)
	var mu sync.Mutex
	var order []string
	dialer.OnFailure(func(peer Fingerprint, _ FailureReport) {
		mu.Lock()
		order = append(order, "report")
		mu.Unlock()
		close(reportEntered)
		<-releaseReport
	})
	up := make(chan struct{}, 1)
	dialer.Subscribe(func(Fingerprint, []byte) {
		mu.Lock()
		order = append(order, "up")
		mu.Unlock()
		select {
		case up <- struct{}{}:
		default:
		}
	}, func(Fingerprint) {})

	dialer.Start()

	select {
	case <-dials:
	case <-time.After(eventTimeout):
		t.Fatal("the first round never dialed")
	}
	select {
	case <-reportEntered:
	case <-time.After(eventTimeout):
		t.Fatal("the report callback never ran")
	}

	// The backoff for the next round is armed while the report callback still
	// blocks, so the report did not run on the dial goroutine.
	dialer.clock.WaitPending(t, 1)
	dialer.clock.Advance(time.Second)
	select {
	case <-dials:
	case <-time.After(eventTimeout):
		t.Fatal("the next round did not start while the report callback was blocked")
	}

	// The up event of that round is queued behind the blocked report.
	waitFor(t, func() bool {
		dialer.notifier.mu.Lock()
		defer dialer.notifier.mu.Unlock()
		for _, ev := range dialer.notifier.queue {
			if ev.up && ev.peer == fpAcceptor {
				return true
			}
		}
		return false
	})
	select {
	case <-up:
		t.Fatal("onUp ran while the report callback was still blocked")
	case <-time.After(200 * time.Millisecond):
	}

	release()
	select {
	case <-up:
	case <-time.After(eventTimeout):
		t.Fatal("onUp never ran after the report callback was released")
	}
	mu.Lock()
	got := append([]string(nil), order...)
	mu.Unlock()
	if len(got) != 2 || got[0] != "report" || got[1] != "up" {
		t.Fatalf("delivery order = %v, want report then up", got)
	}
}

// TestOnFailureReportsOncePerRoundWithSeveralCandidates checks that a round
// that fails at every one of several candidate addresses delivers one report,
// not one per attempt.
func TestOnFailureReportsOncePerRoundWithSeveralCandidates(t *testing.T) {
	fp := linktest.NewFakePeers(t).Fingerprint()
	dialer := newAcceptTestLink(t, "b", nil)
	rec := newFailureRecorder()
	dialer.OnFailure(rec.onFailure)
	dialer.peers.Add(fp, pairing.RoleDialer, "a", failingDirectAddr(t), failingDirectAddr(t))
	dialer.Start()

	got := rec.next(t)
	if got.peer != fp {
		t.Fatalf("report peer = %s, want %s", got.peer, fp)
	}
	if got.report.LastFailure != FailUnreachable {
		t.Fatalf("LastFailure = %v, want unreachable", got.report.LastFailure)
	}
	rec.none(t, 200*time.Millisecond)
}
