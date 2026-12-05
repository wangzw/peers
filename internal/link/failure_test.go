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
	rec.none(t, 300*time.Millisecond)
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
	rec.none(t, 300*time.Millisecond)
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
