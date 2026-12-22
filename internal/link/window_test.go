package link

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/link/linkpb"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/internal/testkit/linktest"
)

// failingRelayDialer reports every relay usable and fails each dial.
type failingRelayDialer struct{ err error }

func (d failingRelayDialer) Dial(context.Context, string, string, relayclient.Purpose) (net.Conn, error) {
	return nil, d.err
}

func (failingRelayDialer) Usable(string) bool               { return true }
func (failingRelayDialer) RegisteredSince(string) time.Time { return time.Time{} }
func (failingRelayDialer) AdmitFile(net.Conn) error         { return nil }

// blockingRelayDialer reports every relay usable and holds each dial until
// released or canceled, then fails with err.
type blockingRelayDialer struct {
	started chan<- struct{}
	release <-chan struct{}
	err     error
}

func (d blockingRelayDialer) Dial(ctx context.Context, _, _ string, _ relayclient.Purpose) (net.Conn, error) {
	select {
	case d.started <- struct{}{}:
	default:
	}
	select {
	case <-d.release:
		return nil, d.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (blockingRelayDialer) Usable(string) bool               { return true }
func (blockingRelayDialer) RegisteredSince(string) time.Time { return time.Time{} }
func (blockingRelayDialer) AdmitFile(net.Conn) error         { return nil }

func drainFailureReports(r *failureRecorder) int {
	n := 0
	for {
		select {
		case <-r.ch:
			n++
		default:
			return n
		}
	}
}

// lockedBuffer is a goroutine-safe buffer for captured log output.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// lockProbeSettings reports a violation whenever Settings is read while the
// Link's mutex is held during the tested call, which would invert the
// config-to-link lock order. Settings reads by other goroutines are ignored.
type lockProbeSettings struct {
	*linktest.FakeSettings
	link        *Link
	inCall      atomic.Bool
	violations  atomic.Int32
	redialCalls atomic.Int32
	graceCalls  atomic.Int32
}

func (s *lockProbeSettings) probe() {
	if !s.inCall.Load() {
		return
	}
	if !s.link.mu.TryLock() {
		s.violations.Add(1)
		return
	}
	s.link.mu.Unlock()
}

func (s *lockProbeSettings) RedialFor() time.Duration {
	s.probe()
	s.redialCalls.Add(1)
	return s.FakeSettings.RedialFor()
}

func (s *lockProbeSettings) ReconnectGrace() time.Duration {
	s.probe()
	s.graceCalls.Add(1)
	return s.FakeSettings.ReconnectGrace()
}

// TestWindowDoesNotReadSettingsUnderLinkLock checks every caller that begins a
// window reads Settings before taking the link lock: Start, PairDial,
// KickRelay, teardown and Track.
func TestWindowDoesNotReadSettingsUnderLinkLock(t *testing.T) {
	calls := []struct {
		name string
		run  func(t *testing.T) *lockProbeSettings
	}{
		{
			name: "Start",
			run: func(t *testing.T) *lockProbeSettings {
				h := newDialHarness(t)
				probe := &lockProbeSettings{FakeSettings: h.settings, link: h.l}
				h.l.settings = probe
				SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset})
				h.settings.SetReconnect(time.Second, 10*time.Second)
				h.settings.SetRedialFor(5 * time.Second)
				fp := linktest.NewIdentity(t).Fingerprint
				h.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)
				probe.inCall.Store(true)
				defer probe.inCall.Store(false)
				h.start()
				waitFor(t, func() bool {
					st := h.state(fp)
					return st.Phase == PhaseBackoff && !st.RedialUntil.IsZero()
				})
				return probe
			},
		},
		{
			name: "PairDial",
			run: func(t *testing.T) *lockProbeSettings {
				acceptor, addr := newListeningAcceptor(t, "a")
				dialer := newAcceptTestLink(t, "b", nil)
				dialer.settings.SetReconnect(2*time.Second, 20*time.Second)
				dialer.settings.SetRedialFor(30 * time.Second)
				dialer.Start()
				fpAcceptor := acceptor.peers.Fingerprint()
				acceptor.peers.Add(dialer.peers.Fingerprint(), pairing.RoleDialer, "b")
				dialer.peers.Add(fpAcceptor, pairing.RoleDialer, "a", addr)
				probe := &lockProbeSettings{FakeSettings: dialer.settings, link: dialer.Link}
				dialer.Link.settings = probe
				probe.inCall.Store(true)
				defer probe.inCall.Store(false)
				if err := dialer.PairDial(context.Background(), addr, nil, func(pairing.PairConn) error { return nil }); err != nil {
					t.Fatalf("PairDial: %v", err)
				}
				return probe
			},
		},
		{
			name: "KickRelay",
			run: func(t *testing.T) *lockProbeSettings {
				h := newRecordHarness(t)
				probe := &lockProbeSettings{FakeSettings: h.settings, link: h.l}
				h.l.settings = probe
				SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset})
				h.settings.SetReconnect(2*time.Second, 20*time.Second)
				h.settings.SetRedialFor(30 * time.Second)
				fp := linktest.NewFakePeers(t).Fingerprint()
				h.peers.Add(fp, pairing.RoleDialer, "a", relayCandidateFor(t, roundRelayOne, fp))
				h.l.mu.Lock()
				h.l.ensureRecord(fp, pairing.RoleDialer, PhaseStopped)
				h.l.mu.Unlock()
				probe.inCall.Store(true)
				defer probe.inCall.Store(false)
				h.l.KickRelay(roundRelayOne)
				waitFor(t, func() bool {
					st := h.l.State(fp)
					return st.Phase == PhaseBackoff && !st.RedialUntil.IsZero()
				})
				return probe
			},
		},
		{
			name: "teardown",
			run: func(t *testing.T) *lockProbeSettings {
				h := newRecordHarness(t)
				t.Cleanup(h.l.Close)
				SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset})
				h.settings.SetReconnect(time.Second, 10*time.Second)
				h.settings.SetRedialFor(5 * time.Second)
				fp := linktest.NewIdentity(t).Fingerprint
				h.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)
				h.l.mu.Lock()
				h.l.ensureRecord(fp, pairing.RoleDialer, PhaseDialing)
				h.l.mu.Unlock()
				c := newRecordConn(t, fp, pairing.RoleDialer)
				delivered, ok := h.l.install(fp, pairing.RoleDialer, c, []byte("salt"), h.l.dropGeneration(fp))
				if !ok {
					t.Fatal("install returned false")
				}
				<-delivered
				c.closeAsync(FailConnectionLost)
				c.markStateDone()
				probe := &lockProbeSettings{FakeSettings: h.settings, link: h.l}
				h.l.settings = probe
				probe.inCall.Store(true)
				defer probe.inCall.Store(false)
				h.l.teardown(c)
				waitFor(t, func() bool {
					st := h.l.State(fp)
					return st.Phase == PhaseBackoff && !st.RedialUntil.IsZero()
				})
				return probe
			},
		},
		{
			name: "Track",
			run: func(t *testing.T) *lockProbeSettings {
				h := newDialHarness(t)
				SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset})
				h.settings.SetReconnect(time.Second, 10*time.Second)
				h.settings.SetRedialFor(5 * time.Second)
				h.start()
				probe := &lockProbeSettings{FakeSettings: h.settings, link: h.l}
				h.l.settings = probe
				fp := linktest.NewIdentity(t).Fingerprint
				h.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)
				probe.inCall.Store(true)
				defer probe.inCall.Store(false)
				h.l.Track(fp)
				waitFor(t, func() bool {
					st := h.state(fp)
					return st.Phase == PhaseBackoff && !st.RedialUntil.IsZero()
				})
				return probe
			},
		},
	}
	for _, call := range calls {
		t.Run(call.name, func(t *testing.T) {
			probe := call.run(t)
			if got := probe.violations.Load(); got != 0 {
				t.Fatalf("Settings were read %d times while holding the link lock", got)
			}
			if probe.redialCalls.Load() == 0 || probe.graceCalls.Load() == 0 {
				t.Fatalf("probe saw redial_for calls %d and reconnect_grace calls %d, want both read", probe.redialCalls.Load(), probe.graceCalls.Load())
			}
		})
	}
}

func stoppedLogRecords(buf interface{ String() string }) []map[string]any {
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if line == "" {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			continue
		}
		if rec["msg"] == "link: stopped redialing" {
			out = append(out, rec)
		}
	}
	return out
}

// TestRedialWindowStartDoublesWithoutGrace checks that the window that begins
// at Start redials at once and doubles its waits from link.reconnect_min with
// no reconnect grace period, and that State reports RedialUntil.
func TestRedialWindowStartDoublesWithoutGrace(t *testing.T) {
	dialer := newDialHarness(t)
	SetTestKnobs(dialer.l, TestKnobs{Offset: zeroOffset})
	dialer.settings.SetReconnect(time.Second, 4*time.Second)
	dialer.settings.SetRedialFor(30 * time.Second)
	fp := linktest.NewIdentity(t).Fingerprint
	dialer.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)

	start := dialer.clock.Now()
	dialer.start()

	for i, want := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 4 * time.Second} {
		st := dialer.waitState(t, fp, "backoff", func(st LinkState) bool {
			return st.Phase == PhaseBackoff && st.NextDial.After(dialer.clock.Now())
		})
		if got := st.NextDial.Sub(dialer.clock.Now()); got != want {
			t.Fatalf("wait %d = %v, want %v", i+1, got, want)
		}
		if !st.RedialUntil.Equal(start.Add(30 * time.Second)) {
			t.Fatalf("RedialUntil = %v, want %v", st.RedialUntil, start.Add(30*time.Second))
		}
		dialer.clock.Advance(want)
		waitFor(t, func() bool { return dialer.dialCount() >= i+2 })
	}
}

// TestRedialWindowStopsWhileWaiting checks that a window ends while the record
// waits between rounds: it enters stopped at the window's end, writes one run
// log, posts no FailureReport and starts no round after the end.
func TestRedialWindowStopsWhileWaiting(t *testing.T) {
	dialer := newDialHarness(t)
	SetTestKnobs(dialer.l, TestKnobs{Offset: zeroOffset})
	dialer.settings.SetReconnect(time.Second, 10*time.Second)
	dialer.settings.SetRedialFor(5 * time.Second)
	logs := &lockedBuffer{}
	dialer.l.logger = slog.New(slog.NewJSONHandler(logs, nil))
	rec := newFailureRecorder()
	dialer.l.OnFailure(rec.onFailure)
	fp := linktest.NewIdentity(t).Fingerprint
	dialer.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)

	start := dialer.clock.Now()
	dialer.start()

	// Rounds at 0s, 1s and 3s; the next wait would end at 7s and is capped to
	// the window's end at 5s.
	waitBackoffAt := func(want time.Time, rounds int) LinkState {
		t.Helper()
		waitFor(t, func() bool {
			st := dialer.state(fp)
			return st.Phase == PhaseBackoff && st.NextDial.Equal(want) && dialer.dialCount() >= rounds
		})
		return dialer.state(fp)
	}
	first := waitBackoffAt(start.Add(time.Second), 1)
	if got := first.NextDial.Sub(dialer.clock.Now()); got != time.Second {
		t.Fatalf("first wait = %v, want 1s", got)
	}
	dialer.clock.Advance(time.Second)
	second := waitBackoffAt(start.Add(3*time.Second), 2)
	if got := second.NextDial.Sub(dialer.clock.Now()); got != 2*time.Second {
		t.Fatalf("second wait = %v, want 2s", got)
	}
	dialer.clock.Advance(2 * time.Second)
	deadline := waitBackoffAt(start.Add(5*time.Second), 3)
	if !deadline.NextDial.After(dialer.clock.Now()) {
		t.Fatalf("capped NextDial = %v, want after now %v", deadline.NextDial, dialer.clock.Now())
	}
	if !deadline.RedialUntil.Equal(start.Add(5 * time.Second)) {
		t.Fatalf("RedialUntil = %v, want %v", deadline.RedialUntil, start.Add(5*time.Second))
	}
	if got := dialer.dialCount(); got != 3 {
		t.Fatalf("dial attempts before the window end = %d, want 3", got)
	}
	waitFor(t, func() bool { return len(rec.ch) >= 3 })
	if got := drainFailureReports(rec); got != 3 {
		t.Fatalf("failure reports before stopping = %d, want 3", got)
	}
	dialer.clock.Advance(2 * time.Second)
	waitFor(t, func() bool { return dialer.state(fp).Phase == PhaseStopped })
	st := dialer.state(fp)
	if !st.StoppedSince.Equal(start.Add(5 * time.Second)) {
		t.Fatalf("StoppedSince = %v, want %v", st.StoppedSince, start.Add(5*time.Second))
	}
	if !st.RedialUntil.IsZero() || !st.NextDial.IsZero() {
		t.Fatalf("stopped state keeps %+v, want zero RedialUntil and NextDial", st)
	}
	if got := dialer.dialCount(); got != 3 {
		t.Fatalf("dial attempts after stopping = %d, want 3", got)
	}
	rec.none(t, 100*time.Millisecond)

	lines := stoppedLogRecords(logs)
	if len(lines) != 1 {
		t.Fatalf("stopped redialing log records = %d, want 1:\n%s", len(lines), logs.String())
	}
	entry := lines[0]
	if entry["level"] != "INFO" {
		t.Errorf("log level = %v, want INFO", entry["level"])
	}
	if entry["peer"] != fp.String() {
		t.Errorf("log peer = %v, want %s", entry["peer"], fp)
	}
	if entry["alias"] != "peer" {
		t.Errorf("log alias = %v, want peer", entry["alias"])
	}
	if got, ok := entry["redial_for"].(float64); !ok || time.Duration(got) != 5*time.Second {
		t.Errorf("log redial_for = %v, want %v", entry["redial_for"], 5*time.Second)
	}
	if n := dialer.clock.Pending(); n != 0 {
		t.Errorf("%d fake timers pending after stopping, want 0", n)
	}

	dialer.l.Kick(fp)
	dialer.clock.Advance(30 * time.Second)
	if got := dialer.dialCount(); got != 3 {
		t.Fatalf("dial attempts after Kick on a stopped record = %d, want 3", got)
	}
	if st := dialer.state(fp); st.Phase != PhaseStopped || !st.StoppedSince.Equal(start.Add(5*time.Second)) {
		t.Fatalf("state after Kick = %+v, want the same stopped record", st)
	}
}

// TestRedialWindowStopsAfterRoundInProgress checks that a round in progress at
// the window's end finishes and then the record stops, posting exactly one
// failure report carrying its last failure and starting no round after the
// window.
func TestRedialWindowStopsAfterRoundInProgress(t *testing.T) {
	dialer := newDialHarness(t)
	SetTestKnobs(dialer.l, TestKnobs{Offset: zeroOffset})
	dialer.settings.SetReconnect(time.Second, 10*time.Second)
	dialer.settings.SetRedialFor(5 * time.Second)
	logs := &lockedBuffer{}
	dialer.l.logger = slog.New(slog.NewJSONHandler(logs, nil))
	rec := newFailureRecorder()
	dialer.l.OnFailure(rec.onFailure)
	fp := linktest.NewIdentity(t).Fingerprint
	dialer.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)

	started := make(chan struct{}, 1)
	release := make(chan struct{})
	dialer.l.dialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		select {
		case started <- struct{}{}:
		default:
		}
		<-release
		return nil, &net.OpError{Op: "dial", Net: network, Err: errors.New("connection refused")}
	}

	start := dialer.clock.Now()
	SetTestKnobs(dialer.l, TestKnobs{OnDial: dialer.recordDial})
	dialer.l.Start()
	select {
	case <-started:
	case <-time.After(eventTimeout):
		t.Fatal("the round never started")
	}
	st := dialer.state(fp)
	if st.Phase != PhaseDialing {
		t.Fatalf("phase during the round = %v, want dialing", st.Phase)
	}
	if !st.RedialUntil.Equal(start.Add(5 * time.Second)) {
		t.Fatalf("RedialUntil during the round = %v, want %v", st.RedialUntil, start.Add(5*time.Second))
	}

	dialer.clock.Advance(6 * time.Second)
	if st := dialer.state(fp); st.Phase == PhaseStopped {
		t.Fatal("the record stopped while its round was still in progress")
	}
	close(release)
	waitFor(t, func() bool { return dialer.state(fp).Phase == PhaseStopped })
	st = dialer.state(fp)
	if !st.StoppedSince.Equal(start.Add(6 * time.Second)) {
		t.Fatalf("StoppedSince = %v, want the round's end %v", st.StoppedSince, start.Add(6*time.Second))
	}
	if st.LastFailure != FailUnreachable {
		t.Fatalf("LastFailure = %v, want unreachable", st.LastFailure)
	}
	got := rec.next(t)
	if got.peer != fp || got.report.LastFailure != FailUnreachable ||
		got.report.LastRelayFailure != (RelayFailure{}) || got.report.NotRegisteredOnly {
		t.Fatalf("failure report for the round = peer %s, %+v; want unreachable with no relay failure", got.peer, got.report)
	}
	rec.none(t, 100*time.Millisecond)

	before := dialer.dialCount()
	dialer.clock.Advance(20 * time.Second)
	if got := dialer.dialCount(); got != before {
		t.Fatalf("dial attempts after stopping = %d, want %d", got, before)
	}
	if lines := stoppedLogRecords(logs); len(lines) != 1 {
		t.Fatalf("stopped redialing log records = %d, want 1:\n%s", len(lines), logs.String())
	}
}

// TestRedialWindowStoppedRoundPostsRelayFailure checks that a round that runs
// past the window's end and fails through a relay stops the record and posts
// one failure report carrying the round's LastFailure and LastRelayFailure.
func TestRedialWindowStoppedRoundPostsRelayFailure(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	relayErr := &relayclient.Error{Reason: relayclient.TargetNotRegistered, Relay: roundRelayOne}
	dialer := newAcceptTestLink(t, "b", blockingRelayDialer{started: started, release: release, err: relayErr})
	dialer.settings.SetReconnect(time.Second, 10*time.Second)
	dialer.settings.SetRedialFor(5 * time.Second)
	fp := linktest.NewFakePeers(t).Fingerprint()
	dialer.peers.Add(fp, pairing.RoleDialer, "a", relayCandidateFor(t, roundRelayOne, fp))
	rec := newFailureRecorder()
	dialer.OnFailure(rec.onFailure)

	start := dialer.clock.Now()
	dialer.Start()
	select {
	case <-started:
	case <-time.After(eventTimeout):
		t.Fatal("the round never reached the relay")
	}
	st := dialer.State(fp)
	if st.Phase != PhaseDialing {
		t.Fatalf("phase during the round = %v, want dialing", st.Phase)
	}
	if !st.RedialUntil.Equal(start.Add(5 * time.Second)) {
		t.Fatalf("RedialUntil during the round = %v, want %v", st.RedialUntil, start.Add(5*time.Second))
	}
	dialer.clock.Advance(6 * time.Second)
	if st := dialer.State(fp); st.Phase == PhaseStopped {
		t.Fatal("the record stopped while its round was still in progress")
	}
	close(release)
	waitFor(t, func() bool { return dialer.State(fp).Phase == PhaseStopped })
	st = dialer.State(fp)
	wantRelay := RelayFailure{Reason: RelayFailTargetNotRegistered, Relay: roundRelayOne}
	if st.LastFailure != FailUnreachable || st.LastRelayFailure != wantRelay {
		t.Fatalf("stopped state LastFailure = %v, LastRelayFailure = %+v; want unreachable and %+v", st.LastFailure, st.LastRelayFailure, wantRelay)
	}
	if !st.StoppedSince.Equal(start.Add(6 * time.Second)) {
		t.Fatalf("StoppedSince = %v, want the round's end %v", st.StoppedSince, start.Add(6*time.Second))
	}
	got := rec.next(t)
	if got.peer != fp || got.report.LastFailure != FailUnreachable ||
		got.report.LastRelayFailure != wantRelay || got.report.NotRegisteredOnly {
		t.Fatalf("failure report for the round = peer %s, %+v; want unreachable with %+v", got.peer, got.report, wantRelay)
	}
	rec.none(t, 100*time.Millisecond)
}

// TestRedialWindowVersionIncompatibleAfterWindowEndStops checks that a round
// ending in FailVersionIncompatible after the window's end leaves the record
// stopped and posts that round's failure report once.
func TestRedialWindowVersionIncompatibleAfterWindowEndStops(t *testing.T) {
	acceptor := newDialHarness(t)
	acceptor.l.protocolVersion = linkpb.ProtocolVersion + 1
	addr := serveAcceptor(t, acceptor)
	dialer := newDialHarness(t)
	SetTestKnobs(dialer.l, TestKnobs{Offset: zeroOffset, OnDial: dialer.recordDial})
	dialer.settings.SetReconnect(time.Second, 10*time.Second)
	dialer.settings.SetRedialFor(5 * time.Second)
	dialer.settings.SetDialTimeout(20 * time.Second)
	linktest.Introduce(dialer.peers, acceptor.peers, "dialer", "acceptor", addr)
	fp := acceptor.peers.Fingerprint()
	rec := newFailureRecorder()
	dialer.l.OnFailure(rec.onFailure)

	baseDial := dialer.l.dialContext
	held := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	dialer.l.dialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		once.Do(func() {
			close(held)
			<-release
		})
		return baseDial(ctx, network, address)
	}

	start := dialer.clock.Now()
	dialer.l.Start()
	select {
	case <-held:
	case <-time.After(eventTimeout):
		t.Fatal("the round never started")
	}
	st := dialer.state(fp)
	if st.Phase != PhaseDialing {
		t.Fatalf("phase during the round = %v, want dialing", st.Phase)
	}
	if !st.RedialUntil.Equal(start.Add(5 * time.Second)) {
		t.Fatalf("RedialUntil during the round = %v, want %v", st.RedialUntil, start.Add(5*time.Second))
	}
	dialer.clock.Advance(6 * time.Second)
	if st := dialer.state(fp); st.Phase == PhaseStopped {
		t.Fatal("the record stopped while its round was still in progress")
	}
	close(release)
	waitFor(t, func() bool { return dialer.state(fp).Phase == PhaseStopped })
	st = dialer.state(fp)
	if st.LastFailure != FailVersionIncompatible {
		t.Fatalf("LastFailure = %v, want version incompatible", st.LastFailure)
	}
	got := rec.next(t)
	if got.peer != fp || got.report.LastFailure != FailVersionIncompatible {
		t.Fatalf("failure report for the round = peer %s, %+v; want version incompatible", got.peer, got.report)
	}
	rec.none(t, 100*time.Millisecond)
}

// TestRedialWindowDoesNotStartRoundAtItsEnd checks that a wait that would end
// exactly at the window's end stops the record instead of starting a round.
func TestRedialWindowDoesNotStartRoundAtItsEnd(t *testing.T) {
	dialer := newDialHarness(t)
	SetTestKnobs(dialer.l, TestKnobs{Offset: zeroOffset})
	dialer.settings.SetReconnect(5*time.Second, 5*time.Second)
	dialer.settings.SetRedialFor(5 * time.Second)
	fp := linktest.NewIdentity(t).Fingerprint
	dialer.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)

	start := dialer.clock.Now()
	dialer.start()
	st := dialer.waitState(t, fp, "capped wait", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.Equal(start.Add(5*time.Second))
	})
	if !st.RedialUntil.Equal(start.Add(5 * time.Second)) {
		t.Fatalf("RedialUntil = %v, want %v", st.RedialUntil, start.Add(5*time.Second))
	}
	dialer.clock.Advance(5 * time.Second)
	waitFor(t, func() bool { return dialer.state(fp).Phase == PhaseStopped })
	if got := dialer.dialCount(); got != 1 {
		t.Fatalf("dial attempts = %d, want only the first round", got)
	}
}

// TestRedialWindowKickRelayRestartsStopped checks that KickRelay begins a new
// window for a stopped record whose candidates include the relay, with an
// offset round and waits doubling from link.reconnect_min, and leaves a stopped
// record without that relay stopped.
func TestRedialWindowKickRelayRestartsStopped(t *testing.T) {
	dialer := newAcceptTestLink(t, "b", failingRelayDialer{err: errors.New("no relay dial")})
	SetTestKnobs(dialer.Link, TestKnobs{Offset: halfOffset})
	dialer.settings.SetReconnect(2*time.Second, 20*time.Second)
	dialer.settings.SetRedialFor(30 * time.Second)
	fpA := linktest.NewFakePeers(t).Fingerprint()
	fpB := linktest.NewFakePeers(t).Fingerprint()
	dialer.peers.Add(fpA, pairing.RoleDialer, "a", relayCandidateFor(t, roundRelayOne, fpA))
	dialer.peers.Add(fpB, pairing.RoleDialer, "b", relayCandidateFor(t, roundRelayTwo, fpB))

	start := dialer.clock.Now()
	dialer.Start()
	// The first round fails at start, waits 2s + 0.5s (half of the 1s offset
	// bound) at 2.5s, then 4s + 1s at 7.5s, then 8s + 2s at 17.5s, and the
	// next wait of 16s + 4s would pass the window's end at 30s.
	advance := func(want time.Duration) {
		t.Helper()
		waitFor(t, func() bool {
			st := dialer.State(fpA)
			return st.Phase == PhaseBackoff && st.NextDial.Sub(dialer.clock.Now()) == want
		})
		dialer.clock.Advance(want)
	}
	advance(2500 * time.Millisecond) // 2s + 0.5s
	advance(5 * time.Second)         // 4s + 1s
	advance(10 * time.Second)        // 8s + 2s
	waitFor(t, func() bool {
		st := dialer.State(fpA)
		return st.Phase == PhaseBackoff && st.NextDial.Equal(start.Add(30*time.Second))
	})
	dialer.clock.Advance(12500 * time.Millisecond)
	waitFor(t, func() bool {
		return dialer.State(fpA).Phase == PhaseStopped && dialer.State(fpB).Phase == PhaseStopped
	})
	if got := dialer.State(fpB).StoppedSince; !got.Equal(start.Add(30 * time.Second)) {
		t.Fatalf("B StoppedSince = %v, want %v", got, start.Add(30*time.Second))
	}

	kickAt := dialer.clock.Now()
	dialer.KickRelay(roundRelayOne)

	waitFor(t, func() bool {
		st := dialer.State(fpA)
		return st.Phase == PhaseBackoff && !st.RedialUntil.IsZero()
	})
	st := dialer.State(fpA)
	if !st.RedialUntil.Equal(kickAt.Add(30 * time.Second)) {
		t.Fatalf("restarted RedialUntil = %v, want %v", st.RedialUntil, kickAt.Add(30*time.Second))
	}
	if got := st.NextDial.Sub(kickAt); got != 500*time.Millisecond {
		t.Fatalf("first wait after KickRelay = %v, want the offset %v", got, 500*time.Millisecond)
	}
	if b := dialer.State(fpB); b.Phase != PhaseStopped || !b.StoppedSince.Equal(start.Add(30*time.Second)) || !b.RedialUntil.IsZero() {
		t.Fatalf("record without the relay = %+v, want still stopped", b)
	}

	// The first round runs at the offset; the next wait starts at
	// link.reconnect_min and doubles, so the grace period is not applied.
	dialer.clock.Advance(500 * time.Millisecond)
	waitFor(t, func() bool {
		st := dialer.State(fpA)
		return st.Phase == PhaseBackoff && st.NextDial.After(kickAt.Add(500*time.Millisecond))
	})
	st = dialer.State(fpA)
	roundDone := kickAt.Add(500 * time.Millisecond)
	if got := st.NextDial.Sub(roundDone); got != 2500*time.Millisecond {
		t.Fatalf("wait after the restarted window's first round = %v, want 2.5s", got)
	}
	dialer.clock.Advance(2500 * time.Millisecond)
	waitFor(t, func() bool {
		st := dialer.State(fpA)
		return st.Phase == PhaseBackoff && st.NextDial.After(roundDone.Add(2500*time.Millisecond))
	})
	st = dialer.State(fpA)
	if got := st.NextDial.Sub(roundDone.Add(2500 * time.Millisecond)); got != 5*time.Second {
		t.Fatalf("second wait after the restarted window's first round = %v, want 5s", got)
	}
	if b := dialer.State(fpB); b.Phase != PhaseStopped {
		t.Fatalf("record without the relay left stopped state: %+v", b)
	}
}

// TestRedialForChangeAppliesToLaterWindows checks that changing link.redial_for
// does not move an open window's end, and that the next window reads the new
// value.
func TestRedialForChangeAppliesToLaterWindows(t *testing.T) {
	dialer := newDialHarness(t)
	SetTestKnobs(dialer.l, TestKnobs{Offset: zeroOffset})
	dialer.settings.SetReconnect(time.Second, 10*time.Second)
	dialer.settings.SetRedialFor(5 * time.Second)
	fp := linktest.NewIdentity(t).Fingerprint
	dialer.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr, relayCandidateFor(t, roundRelayOne, fp))

	start := dialer.clock.Now()
	dialer.start()
	dialer.settings.SetRedialFor(30 * time.Second)

	for _, wait := range []time.Duration{time.Second, 2 * time.Second} {
		st := dialer.waitState(t, fp, "backoff", func(st LinkState) bool {
			return st.Phase == PhaseBackoff && st.NextDial.After(dialer.clock.Now())
		})
		if !st.RedialUntil.Equal(start.Add(5 * time.Second)) {
			t.Fatalf("RedialUntil after the change = %v, want the original %v", st.RedialUntil, start.Add(5*time.Second))
		}
		dialer.clock.Advance(wait)
	}
	waitFor(t, func() bool {
		st := dialer.state(fp)
		return st.Phase == PhaseBackoff && st.NextDial.Equal(start.Add(5*time.Second))
	})
	dialer.clock.Advance(2 * time.Second)
	waitFor(t, func() bool { return dialer.state(fp).Phase == PhaseStopped })
	if got := dialer.state(fp).StoppedSince; !got.Equal(start.Add(5 * time.Second)) {
		t.Fatalf("StoppedSince = %v, want %v", got, start.Add(5*time.Second))
	}

	kickAt := dialer.clock.Now()
	dialer.l.KickRelay(roundRelayOne)
	waitFor(t, func() bool {
		st := dialer.state(fp)
		return st.Phase != PhaseStopped && !st.RedialUntil.IsZero()
	})
	if got := dialer.state(fp).RedialUntil; !got.Equal(kickAt.Add(30 * time.Second)) {
		t.Fatalf("new window's RedialUntil = %v, want %v", got, kickAt.Add(30*time.Second))
	}
}

// TestPairingWindowKicksBackoffRoundAtOnce checks that a pairing window that
// begins while the record's loop waits in backoff starts its first round at
// once without advancing the clock.
func TestPairingWindowKicksBackoffRoundAtOnce(t *testing.T) {
	acceptor, addr := newListeningAcceptor(t, "a")
	dialer := newAcceptTestLink(t, "b", nil)
	dialer.settings.SetReconnect(time.Hour, time.Hour)
	dialer.settings.SetRedialFor(time.Hour)
	var dials atomic.Int32
	dialer.onDial = func(string) { dials.Add(1) }
	fpAcceptor := acceptor.peers.Fingerprint()
	acceptor.peers.Add(dialer.peers.Fingerprint(), pairing.RoleDialer, "b")
	dialer.peers.Add(fpAcceptor, pairing.RoleDialer, "a", addr)
	dialer.Start()
	waitFor(t, func() bool {
		st := dialer.State(fpAcceptor)
		return st.Phase == PhaseBackoff && st.NextDial.After(dialer.clock.Now())
	})
	before := dials.Load()
	if err := dialer.PairDial(context.Background(), addr, nil, func(pairing.PairConn) error { return nil }); err != nil {
		t.Fatalf("PairDial: %v", err)
	}
	waitFor(t, func() bool { return dials.Load() >= before+2 })
}

// TestPairingWindowRestartsExitingLoop checks that a pairing window does not
// lose its kick to a loop that is leaving after a not-a-peer round or has
// already marked itself exiting: it starts a fresh loop and dials.
func TestPairingWindowRestartsExitingLoop(t *testing.T) {
	waitDials := func(t *testing.T, dials func() int32, want int32) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for dials() < want && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		if got := dials(); got < want {
			t.Fatalf("dial attempts = %d, want at least %d", got, want)
		}
	}

	t.Run("rejected record after not-a-peer", func(t *testing.T) {
		acceptor, addr := newListeningAcceptor(t, "a")
		dialer := newAcceptTestLink(t, "b", nil)
		dialer.settings.SetReconnect(time.Hour, time.Hour)
		dialer.settings.SetRedialFor(time.Hour)
		var dials atomic.Int32
		dialer.onDial = func(string) { dials.Add(1) }
		dialer.Start()
		fpAcceptor := acceptor.peers.Fingerprint()
		acceptor.peers.Add(dialer.peers.Fingerprint(), pairing.RoleDialer, "b")
		dialer.peers.Add(fpAcceptor, pairing.RoleDialer, "a", addr)
		dialer.mu.Lock()
		rec := dialer.ensureRecord(fpAcceptor, pairing.RoleDialer, PhaseRejected)
		rec.lastFailure = FailNotAPeer
		rec.cancelLoop = func() {}
		dialer.mu.Unlock()

		if err := dialer.PairDial(context.Background(), addr, nil, func(pairing.PairConn) error { return nil }); err != nil {
			t.Fatalf("PairDial: %v", err)
		}
		waitDials(t, dials.Load, 2)
	})

	t.Run("loop exiting", func(t *testing.T) {
		h := newDialHarness(t)
		SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset})
		h.settings.SetReconnect(time.Second, 10*time.Second)
		h.settings.SetRedialFor(5 * time.Second)
		fp := linktest.NewIdentity(t).Fingerprint
		h.start()
		h.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)
		cfg := h.l.readWindowConfig()
		h.l.mu.Lock()
		rec := h.l.ensureRecord(fp, pairing.RoleDialer, PhaseDialing)
		rec.cancelLoop = func() {}
		rec.loopExiting = true
		h.l.beginWindowLocked(rec, h.clock.Now(), windowPairing, cfg)
		h.l.mu.Unlock()
		waitDials(t, func() int32 { return int32(h.dialCount()) }, 1)
	})
}

// TestRedialWindowPairingCommit checks that a pairing commit that leaves the
// link down begins a window without grace whose first round starts at once.
func TestRedialWindowPairingCommit(t *testing.T) {
	acceptor, addr := newListeningAcceptor(t, "a")
	dialer := newAcceptTestLink(t, "b", nil)
	dialer.settings.SetReconnect(2*time.Second, 20*time.Second)
	dialer.settings.SetRedialFor(30 * time.Second)
	var dialsMu sync.Mutex
	dials := 0
	SetTestKnobs(dialer.Link, TestKnobs{OnDial: func(string) {
		dialsMu.Lock()
		dials++
		dialsMu.Unlock()
	}})
	dialer.Start()
	fpAcceptor := acceptor.peers.Fingerprint()
	// The acceptor holds this side as the dialer too, so it refuses the Hello
	// with role mismatch after the pairing handshake succeeded.
	acceptor.peers.Add(dialer.peers.Fingerprint(), pairing.RoleDialer, "b")
	dialer.peers.Add(fpAcceptor, pairing.RoleDialer, "a", addr)

	start := dialer.clock.Now()
	if err := dialer.PairDial(context.Background(), addr, nil, func(pairing.PairConn) error { return nil }); err != nil {
		t.Fatalf("PairDial: %v", err)
	}
	waitFor(t, func() bool {
		st := dialer.State(fpAcceptor)
		return st.Phase == PhaseBackoff && st.NextDial.After(dialer.clock.Now())
	})
	st := dialer.State(fpAcceptor)
	if !st.RedialUntil.Equal(start.Add(30 * time.Second)) {
		t.Fatalf("RedialUntil = %v, want %v", st.RedialUntil, start.Add(30*time.Second))
	}
	if got := st.NextDial.Sub(dialer.clock.Now()); got != 2*time.Second {
		t.Fatalf("wait after the window's first round = %v, want 2s (no grace)", got)
	}
	dialsMu.Lock()
	n := dials
	dialsMu.Unlock()
	if n < 2 {
		t.Fatalf("dial attempts = %d, want the pairing dial plus the immediate round", n)
	}
}

// TestInstallClearsStopped checks that installing a connection on a stopped
// record clears stoppedSince and redialUntil, and that its later teardown
// begins a new window.
func TestInstallClearsStopped(t *testing.T) {
	h := newRecordHarness(t)
	SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset})
	h.settings.SetReconnect(time.Second, time.Second)
	h.settings.SetRedialFor(time.Second)
	fp := linktest.NewIdentity(t).Fingerprint
	h.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)

	start := h.clock.Now()
	h.l.Start()
	waitFor(t, func() bool {
		st := h.l.State(fp)
		return st.Phase == PhaseBackoff && st.NextDial.Equal(start.Add(time.Second))
	})
	h.clock.Advance(time.Second)
	waitFor(t, func() bool { return h.l.State(fp).Phase == PhaseStopped })

	before := h.clock.Now()
	c := newRecordConn(t, fp, pairing.RoleDialer)
	delivered, ok := h.l.install(fp, pairing.RoleDialer, c, []byte("salt"), h.l.dropGeneration(fp))
	if !ok {
		t.Fatal("install returned false")
	}
	<-delivered
	st := h.l.State(fp)
	if st.Phase != PhaseEstablished {
		t.Fatalf("phase after install = %v, want established", st.Phase)
	}
	if !st.StoppedSince.IsZero() || !st.RedialUntil.IsZero() {
		t.Fatalf("state after install keeps %+v, want zero StoppedSince and RedialUntil", st)
	}

	c.closeAsync(FailConnectionLost)
	c.markStateDone()
	h.l.teardown(c)
	st = h.l.State(fp)
	if st.Phase != PhaseBackoff {
		t.Fatalf("phase after teardown = %v, want backoff", st.Phase)
	}
	if !st.RedialUntil.Equal(before.Add(time.Second)) {
		t.Fatalf("new window RedialUntil = %v, want %v", st.RedialUntil, before.Add(time.Second))
	}
	h.l.Drop(fp)
}

// TestDropAndCloseEndStoppedRecord checks that Drop forgets a stopped record
// and that Close returns with no timer left after it stopped.
func TestDropAndCloseEndStoppedRecord(t *testing.T) {
	stop := func(t *testing.T, h *dialHarness, fp Fingerprint) {
		t.Helper()
		start := h.clock.Now()
		h.start()
		waitFor(t, func() bool {
			st := h.state(fp)
			return st.Phase == PhaseBackoff && st.NextDial.Equal(start.Add(time.Second))
		})
		h.clock.Advance(time.Second)
		waitFor(t, func() bool { return h.state(fp).Phase == PhaseStopped })
	}

	t.Run("Drop", func(t *testing.T) {
		h := newDialHarness(t)
		SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset})
		h.settings.SetReconnect(time.Second, time.Second)
		h.settings.SetRedialFor(time.Second)
		fp := linktest.NewIdentity(t).Fingerprint
		h.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)
		stop(t, h, fp)

		h.l.Drop(fp)
		if st := h.state(fp); st.Phase != PhaseNone {
			t.Fatalf("phase after Drop = %v, want none", st.Phase)
		}
		h.waitWorkers(t)
		if n := h.clock.Pending(); n != 0 {
			t.Errorf("%d timers pending after Drop, want 0", n)
		}
	})

	t.Run("Close", func(t *testing.T) {
		h := newDialHarness(t)
		SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset})
		h.settings.SetReconnect(time.Second, time.Second)
		h.settings.SetRedialFor(time.Second)
		fp := linktest.NewIdentity(t).Fingerprint
		h.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)
		stop(t, h, fp)

		done := make(chan struct{})
		go func() {
			h.l.Close()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(eventTimeout):
			t.Fatal("Close did not return after the record stopped")
		}
		if n := h.clock.Pending(); n != 0 {
			t.Errorf("%d timers pending after Close, want 0", n)
		}
	})
}
