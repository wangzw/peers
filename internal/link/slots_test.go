package link

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/testkit/linktest"
	"github.com/wangzw/peers/internal/testkit/relaylinktest"
)

func holdRoundSlots(t *testing.T, l *Link, rec *record, n int) []func() {
	t.Helper()
	var rels []func()
	for i := 0; i < n; i++ {
		rel, ok := l.acquireRoundSlot(context.Background(), rec, time.Now())
		if !ok {
			t.Fatalf("acquireRoundSlot %d of %d returned false", i+1, n)
		}
		rels = append(rels, rel)
	}
	return rels
}

func releaseSlotReleases(rels []func()) {
	for i := len(rels) - 1; i >= 0; i-- {
		rels[i]()
	}
}

func slotCounts(l *Link) (held, waiters int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.roundSlots.held, len(l.roundSlots.waiters)
}

func holderRecord(t *testing.T, h *recordHarness) *record {
	t.Helper()
	fp := linktest.NewFakePeers(t).Fingerprint()
	h.peers.Add(fp, pairing.RoleAcceptor, "holder")
	h.l.mu.Lock()
	rec := h.l.ensureRecord(fp, pairing.RoleAcceptor, PhaseWaiting)
	h.l.mu.Unlock()
	return rec
}

// TestRoundSlotsAtMostFourInFlight checks that five or more concurrent rounds
// never have more than four attempts in flight, and that the waiting rounds
// proceed once slots are released by failed rounds.
func TestRoundSlotsAtMostFourInFlight(t *testing.T) {
	dialer := newDialHarness(t)
	SetTestKnobs(dialer.l, TestKnobs{Offset: zeroOffset})
	dialer.settings.SetRedialFor(10 * time.Minute)
	started := make(chan string, 16)
	release := make(chan struct{})
	var active, maxActive atomic.Int32
	dialer.l.dialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		cur := active.Add(1)
		for {
			m := maxActive.Load()
			if cur <= m || maxActive.CompareAndSwap(m, cur) {
				break
			}
		}
		select {
		case started <- address:
		default:
		}
		select {
		case <-release:
		case <-ctx.Done():
		}
		active.Add(-1)
		return nil, &net.OpError{Op: "dial", Net: network, Err: errors.New("connection refused")}
	}
	addrs := make([]string, 6)
	for i := range addrs {
		fp := linktest.NewIdentity(t).Fingerprint
		addrs[i] = "127.0.0.1:2" // every dial reaches dialContext, which refuses it
		dialer.peers.Add(fp, pairing.RoleDialer, "peer", addrs[i])
	}
	dialer.start()
	defer dialer.l.Close()

	for i := 0; i < 4; i++ {
		select {
		case <-started:
		case <-time.After(eventTimeout):
			t.Fatalf("only %d attempts started, want 4", i)
		}
	}
	select {
	case addr := <-started:
		t.Fatalf("a fifth attempt (%s) started while 4 slots were held", addr)
	case <-time.After(100 * time.Millisecond):
	}

	close(release)
	for i := 0; i < 2; i++ {
		select {
		case <-started:
		case <-time.After(eventTimeout):
			t.Fatalf("waiting rounds did not start after slots were released (%d of 2)", i)
		}
	}
	if got := maxActive.Load(); got > roundSlotLimit {
		t.Fatalf("most attempts in flight = %d, want at most %d", got, roundSlotLimit)
	}
	if _, waiters := slotCounts(dialer.l); waiters != 0 {
		t.Fatalf("waiters left = %d, want 0", waiters)
	}
}

// TestRoundSlotsServeEarliestDueFirst checks that waiting rounds are served in
// due-time order, ties in arrival order.
func TestRoundSlotsServeEarliestDueFirst(t *testing.T) {
	h := newRecordHarness(t)
	t.Cleanup(h.l.Close)
	holder := holderRecord(t, h)
	wp := linktest.NewFakePeers(t).Fingerprint()
	h.peers.Add(wp, pairing.RoleDialer, "waiter")
	h.l.mu.Lock()
	waiter := h.l.ensureRecord(wp, pairing.RoleDialer, PhaseBackoff)
	h.l.mu.Unlock()

	held := holdRoundSlots(t, h.l, holder, roundSlotLimit)
	t.Cleanup(func() { releaseSlotReleases(held) })
	if got, _ := slotCounts(h.l); got != roundSlotLimit {
		t.Fatalf("held slots = %d, want %d", got, roundSlotLimit)
	}

	base := h.clock.Now()
	order := []time.Duration{40 * time.Second, 10 * time.Second, 30 * time.Second, 20 * time.Second, 20 * time.Second}
	// The two 20-second waiters are order indices 3 and 4; the first one
	// arrives first and must be served first.
	want := []int{1, 3, 4, 2, 0}
	got := make(chan int, len(order))
	for i, d := range order {
		idx := i
		d := d
		arrived := i + 1
		go func() {
			rel, ok := h.l.acquireRoundSlot(context.Background(), waiter, base.Add(d))
			if !ok {
				got <- -1
				return
			}
			got <- idx
			rel()
		}()
		waitFor(t, func() bool {
			_, waiters := slotCounts(h.l)
			return waiters == arrived
		})
	}

	held[0]()
	held = held[1:]
	for i, w := range want {
		select {
		case idx := <-got:
			if idx != w {
				t.Fatalf("grant %d = order index %d, want %d", i+1, idx, w)
			}
		case <-time.After(eventTimeout):
			t.Fatalf("grant %d did not arrive", i+1)
		}
	}
	if got, waiters := slotCounts(h.l); got != roundSlotLimit-1 || waiters != 0 {
		t.Fatalf("slot counts after the chain = held %d, waiters %d; want %d/0", got, waiters, roundSlotLimit-1)
	}
	releaseSlotReleases(held)
	held = nil
	if got, waiters := slotCounts(h.l); got != 0 || waiters != 0 {
		t.Fatalf("slot counts after all releases = held %d, waiters %d; want 0/0", got, waiters)
	}
}

// TestRoundSlotsAbandonment checks every abandonment cause of a waiting
// acquisition: the redial window's end, an installed connection, Drop, a
// rebuilt record and Link.Close.
func TestRoundSlotsAbandonment(t *testing.T) {
	type setup struct {
		name    string
		redial  time.Duration
		trigger func(t *testing.T, h *recordHarness, waiter *record)
	}
	cases := []setup{
		{
			name:   "window ends",
			redial: 5 * time.Second,
			trigger: func(t *testing.T, h *recordHarness, waiter *record) {
				h.clock.Advance(5 * time.Second)
			},
		},
		{
			name: "connection installed",
			trigger: func(t *testing.T, h *recordHarness, waiter *record) {
				c := newRecordConn(t, waiter.fp, pairing.RoleDialer)
				delivered, ok := h.l.install(waiter.fp, pairing.RoleDialer, c, []byte("salt"), h.l.dropGeneration(waiter.fp))
				if !ok {
					t.Fatal("install returned false")
				}
				<-delivered
				t.Cleanup(func() {
					c.closeAsync(FailConnectionLost)
					c.markStateDone()
					h.l.teardown(c)
				})
			},
		},
		{
			name: "record dropped",
			trigger: func(t *testing.T, h *recordHarness, waiter *record) {
				h.l.Drop(waiter.fp)
			},
		},
		{
			name: "record rebuilt",
			trigger: func(t *testing.T, h *recordHarness, waiter *record) {
				c := newRecordConn(t, waiter.fp, pairing.RoleAcceptor)
				delivered, ok := h.l.install(waiter.fp, pairing.RoleAcceptor, c, []byte("salt"), h.l.dropGeneration(waiter.fp))
				if !ok {
					t.Fatal("install returned false")
				}
				<-delivered
				t.Cleanup(func() {
					c.closeAsync(FailConnectionLost)
					c.markStateDone()
					h.l.teardown(c)
				})
			},
		},
		{
			name: "link closed",
			trigger: func(t *testing.T, h *recordHarness, waiter *record) {
				h.l.Close()
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newRecordHarness(t)
			t.Cleanup(h.l.Close)
			holder := holderRecord(t, h)
			wp := linktest.NewFakePeers(t).Fingerprint()
			h.peers.Add(wp, pairing.RoleDialer, "waiter")
			h.l.mu.Lock()
			waiter := h.l.ensureRecord(wp, pairing.RoleDialer, PhaseBackoff)
			if tc.redial > 0 {
				waiter.redialUntil = h.clock.Now().Add(tc.redial)
			}
			h.l.mu.Unlock()

			held := holdRoundSlots(t, h.l, holder, roundSlotLimit)
			t.Cleanup(func() { releaseSlotReleases(held) })

			result := make(chan bool, 1)
			go func() {
				_, ok := h.l.acquireRoundSlot(context.Background(), waiter, h.clock.Now())
				result <- ok
			}()
			waitFor(t, func() bool {
				_, waiters := slotCounts(h.l)
				return waiters == 1
			})
			tc.trigger(t, h, waiter)
			select {
			case ok := <-result:
				if ok {
					t.Fatal("abandoned acquisition returned ok")
				}
			case <-time.After(eventTimeout):
				t.Fatalf("abandoned acquisition did not return")
			}
			if got, waiters := slotCounts(h.l); got != roundSlotLimit || waiters != 0 {
				t.Fatalf("slot counts = held %d, waiters %d; want %d/0", got, waiters, roundSlotLimit)
			}
		})
	}
}

// TestRoundSlotsStaleGrantedWaiterReleasesSlot checks that a waiter granted a
// slot whose record was deleted before it woke returns false and releases the
// slot back to the pool.
func TestRoundSlotsStaleGrantedWaiterReleasesSlot(t *testing.T) {
	h := newRecordHarness(t)
	t.Cleanup(h.l.Close)
	holder := holderRecord(t, h)
	held := holdRoundSlots(t, h.l, holder, roundSlotLimit)
	t.Cleanup(func() { releaseSlotReleases(held) })
	wp := linktest.NewFakePeers(t).Fingerprint()
	h.peers.Add(wp, pairing.RoleDialer, "waiter")
	h.l.mu.Lock()
	waiter := h.l.ensureRecord(wp, pairing.RoleDialer, PhaseBackoff)
	h.l.mu.Unlock()

	result := make(chan bool, 1)
	go func() {
		_, ok := h.l.acquireRoundSlot(context.Background(), waiter, h.clock.Now())
		result <- ok
	}()
	waitFor(t, func() bool {
		_, waiters := slotCounts(h.l)
		return waiters == 1
	})

	h.l.mu.Lock()
	h.l.releaseRoundSlotLocked()
	delete(h.l.records, wp)
	h.l.mu.Unlock()
	held = held[1:]

	select {
	case ok := <-result:
		if ok {
			t.Fatal("stale granted acquisition returned ok")
		}
	case <-time.After(eventTimeout):
		t.Fatal("stale granted acquisition did not return")
	}
	if got, waiters := slotCounts(h.l); got != roundSlotLimit-1 || waiters != 0 {
		t.Fatalf("slot counts = held %d, waiters %d; want %d/0", got, waiters, roundSlotLimit-1)
	}
}

// TestRoundSlotsWindowEndStopsRecord checks that a round waiting for a slot
// becomes stopped when its redial window ends, without taking a slot or
// dialing.
func TestRoundSlotsWindowEndStopsRecord(t *testing.T) {
	h := newRecordHarness(t)
	t.Cleanup(h.l.Close)
	SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset})
	h.settings.SetReconnect(time.Second, time.Second)
	h.settings.SetRedialFor(2 * time.Second)
	logs := &lockedBuffer{}
	h.l.logger = slog.New(slog.NewJSONHandler(logs, nil))
	failures := newFailureRecorder()
	h.l.OnFailure(failures.onFailure)

	holder := holderRecord(t, h)
	held := holdRoundSlots(t, h.l, holder, roundSlotLimit)
	t.Cleanup(func() { releaseSlotReleases(held) })

	fp := linktest.NewIdentity(t).Fingerprint
	h.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)
	var dials atomic.Int32
	SetTestKnobs(h.l, TestKnobs{OnDial: func(string) { dials.Add(1) }})
	start := h.clock.Now()
	cfg := h.l.readWindowConfig()
	h.l.mu.Lock()
	rec := h.l.ensureRecord(fp, pairing.RoleDialer, PhaseDialing)
	h.l.beginWindowLocked(rec, start, windowStart, cfg)
	h.l.mu.Unlock()

	waitFor(t, func() bool {
		_, waiters := slotCounts(h.l)
		return waiters == 1
	})
	h.clock.Advance(2 * time.Second)
	waitFor(t, func() bool { return h.l.State(fp).Phase == PhaseStopped })
	st := h.l.State(fp)
	if !st.StoppedSince.Equal(start.Add(2 * time.Second)) {
		t.Fatalf("StoppedSince = %v, want %v", st.StoppedSince, start.Add(2*time.Second))
	}
	if got := dials.Load(); got != 0 {
		t.Fatalf("dial attempts while waiting for a slot = %d, want 0", got)
	}
	if got, waiters := slotCounts(h.l); got != roundSlotLimit || waiters != 0 {
		t.Fatalf("slot counts = held %d, waiters %d; want %d/0", got, waiters, roundSlotLimit)
	}
	waitFor(t, func() bool { return len(stoppedLogRecords(logs)) >= 1 })
	if lines := stoppedLogRecords(logs); len(lines) != 1 {
		t.Fatalf("stopped redialing log records = %d, want 1:\n%s", len(lines), logs.String())
	}
	failures.none(t, 100*time.Millisecond)
}

// dialHarnessWithHeldSlots returns a dial harness with all four round slots
// already held by another record.
func dialHarnessWithHeldSlots(t *testing.T) *dialHarness {
	t.Helper()
	dialer := newDialHarness(t)
	SetTestKnobs(dialer.l, TestKnobs{Offset: zeroOffset})
	holderFP := linktest.NewFakePeers(t).Fingerprint()
	dialer.peers.Add(holderFP, pairing.RoleAcceptor, "holder")
	dialer.l.mu.Lock()
	holder := dialer.l.ensureRecord(holderFP, pairing.RoleAcceptor, PhaseWaiting)
	dialer.l.mu.Unlock()
	held := holdRoundSlots(t, dialer.l, holder, roundSlotLimit)
	t.Cleanup(func() { releaseSlotReleases(held) })
	return dialer
}

// TestRoundSlotsWindowEndDoesNotLosePairingWindow checks that a pairing window
// begun after the slot wait abandons at the redial window's end keeps the dial
// loop alive and starts a new round.
func TestRoundSlotsWindowEndDoesNotLosePairingWindow(t *testing.T) {
	h := newRecordHarness(t)
	t.Cleanup(h.l.Close)
	h.settings.SetReconnect(time.Second, 10*time.Second)
	h.settings.SetRedialFor(2 * time.Second)
	h.l.dialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		return nil, &net.OpError{Op: "dial", Net: network, Err: errors.New("connection refused")}
	}
	holder := holderRecord(t, h)
	held := holdRoundSlots(t, h.l, holder, roundSlotLimit)
	t.Cleanup(func() { releaseSlotReleases(held) })
	fp := linktest.NewIdentity(t).Fingerprint
	h.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)
	h.l.mu.Lock()
	rec := h.l.ensureRecord(fp, pairing.RoleDialer, PhaseDialing)
	h.l.mu.Unlock()

	var dials atomic.Int32
	hookCalled := make(chan struct{}, 1)
	SetTestKnobs(h.l, TestKnobs{
		Offset: zeroOffset,
		OnDial: func(string) { dials.Add(1) },
		AfterRoundSlotWait: func() {
			cfg := h.l.readWindowConfig()
			h.l.mu.Lock()
			h.l.beginWindowLocked(rec, h.clock.Now(), windowPairing, cfg)
			h.l.mu.Unlock()
			select {
			case hookCalled <- struct{}{}:
			default:
			}
		},
	})
	cfg := h.l.readWindowConfig()
	start := h.clock.Now()
	h.l.mu.Lock()
	h.l.beginWindowLocked(rec, start, windowStart, cfg)
	h.l.mu.Unlock()
	waitFor(t, func() bool {
		_, waiters := slotCounts(h.l)
		return waiters == 1
	})
	h.clock.Advance(2 * time.Second)
	select {
	case <-hookCalled:
	case <-time.After(eventTimeout):
		t.Fatal("the window end did not abandon the slot wait")
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		_, waiters := slotCounts(h.l)
		if waiters == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no new round started after the pairing window; phase %v", h.l.State(fp).Phase)
		}
		time.Sleep(time.Millisecond)
	}
	held[0]()
	held = held[1:]
	waitFor(t, func() bool { return dials.Load() >= 1 })
	if st := h.l.State(fp); st.Phase == PhaseStopped {
		t.Fatalf("record stopped instead of dialing: %+v", st)
	}
}

// TestRoundSlotsNoSlotWithoutAddress checks that a round with no address to try
// takes no slot, entering backoff without waiting even while all four slots are
// held, and that a round that succeeds releases its slot at install.
func TestRoundSlotsNoSlotWithoutAddress(t *testing.T) {
	t.Run("no candidates", func(t *testing.T) {
		dialer := dialHarnessWithHeldSlots(t)
		fp := linktest.NewIdentity(t).Fingerprint
		dialer.peers.Add(fp, pairing.RoleDialer, "peer")
		dialer.start()
		dialer.waitState(t, fp, "backoff without waiting for a slot", func(st LinkState) bool { return st.Phase == PhaseBackoff })
		if got := dialer.dialCount(); got != 0 {
			t.Fatalf("dial attempts = %d, want 0", got)
		}
		if got, waiters := slotCounts(dialer.l); got != roundSlotLimit || waiters != 0 {
			t.Fatalf("slot counts = held %d, waiters %d; want %d/0", got, waiters, roundSlotLimit)
		}
	})

	t.Run("only unusable relay", func(t *testing.T) {
		dialer := dialHarnessWithHeldSlots(t)
		fp := linktest.NewIdentity(t).Fingerprint
		dialer.peers.Add(fp, pairing.RoleDialer, "peer", relayCandidateFor(t, roundRelayOne, fp))
		dialer.start()
		dialer.waitState(t, fp, "backoff without waiting for a slot", func(st LinkState) bool { return st.Phase == PhaseBackoff })
		if got := dialer.dialCount(); got != 0 {
			t.Fatalf("dial attempts = %d, want 0", got)
		}
		if got, waiters := slotCounts(dialer.l); got != roundSlotLimit || waiters != 0 {
			t.Fatalf("slot counts = held %d, waiters %d; want %d/0", got, waiters, roundSlotLimit)
		}
	})

	t.Run("released on success", func(t *testing.T) {
		dialer := newDialHarness(t)
		SetTestKnobs(dialer.l, TestKnobs{Offset: zeroOffset})
		acceptor := newDialHarness(t)
		addr := serveAcceptor(t, acceptor)
		acceptorFP := acceptor.peers.Fingerprint()
		dialer.peers.Add(acceptorFP, pairing.RoleDialer, "acceptor", addr)
		acceptor.peers.Add(dialer.peers.Fingerprint(), pairing.RoleAcceptor, "dialer")

		h := newRecordHarnessWith(t, dialer.peers, dialer.settings, dialer.clock)
		t.Cleanup(h.l.Close)
		holder := holderRecord(t, h)
		held := holdRoundSlots(t, h.l, holder, roundSlotLimit-1)
		t.Cleanup(func() { releaseSlotReleases(held) })
		SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset})
		SetTestKnobs(h.l, TestKnobs{OnDial: dialer.recordDial})
		h.l.Start()
		waitFor(t, func() bool { return h.l.State(acceptorFP).Phase == PhaseEstablished })
		waitFor(t, func() bool {
			heldNow, _ := slotCounts(h.l)
			return heldNow == roundSlotLimit-1
		})
	})
}

// TestRoundSlotsProbeAndOpenDataTakeNoSlot checks that the direct probe and
// OpenData proceed while all 4 slots are held.
func TestRoundSlotsProbeAndOpenDataTakeNoSlot(t *testing.T) {
	t.Run("direct probe", func(t *testing.T) {
		relays := relaylinktest.NewFakeRelays()
		acceptor := newAcceptTestLink(t, "a", relays)
		dialer := newAcceptTestLink(t, "b", relays)
		dialer.settings.SetDirectProbeInterval(100 * time.Millisecond)
		pairRelayed(t, acceptor, dialer, testRelayOne)
		fpA := acceptor.peers.Fingerprint()

		waitFor(t, func() bool {
			dialer.mu.Lock()
			defer dialer.mu.Unlock()
			rec := dialer.records[fpA]
			return rec != nil && rec.probeStop != nil
		})
		const probeTarget = "127.0.0.1:9"
		dialer.peers.SetCandidates(fpA, []string{probeTarget}, nil, "")
		probed := make(chan string, 1)
		dialer.dialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
			if address == probeTarget {
				select {
				case probed <- address:
				default:
				}
			}
			return nil, &net.OpError{Op: "dial", Net: network, Err: errors.New("connection refused")}
		}
		holderFP := linktest.NewFakePeers(t).Fingerprint()
		dialer.peers.Add(holderFP, pairing.RoleAcceptor, "holder")
		dialer.mu.Lock()
		holder := dialer.ensureRecord(holderFP, pairing.RoleAcceptor, PhaseWaiting)
		dialer.mu.Unlock()
		held := holdRoundSlots(t, dialer.Link, holder, roundSlotLimit)
		t.Cleanup(func() { releaseSlotReleases(held) })

		dialer.clock.Advance(100 * time.Millisecond)
		select {
		case <-probed:
		case <-time.After(eventTimeout):
			t.Fatal("the direct probe did not run while all 4 slots were held")
		}
		if got, waiters := slotCounts(dialer.Link); got != roundSlotLimit || waiters != 0 {
			t.Fatalf("slot counts = held %d, waiters %d; want %d/0", got, waiters, roundSlotLimit)
		}
	})

	t.Run("OpenData", func(t *testing.T) {
		acceptor := newAcceptTestLink(t, "a", nil)
		dialer := newAcceptTestLink(t, "b", nil)
		pairDirect(t, acceptor, dialer)
		fpA := acceptor.peers.Fingerprint()
		holderFP := linktest.NewFakePeers(t).Fingerprint()
		dialer.peers.Add(holderFP, pairing.RoleAcceptor, "holder")
		dialer.mu.Lock()
		holder := dialer.ensureRecord(holderFP, pairing.RoleAcceptor, PhaseWaiting)
		dialer.mu.Unlock()
		held := holdRoundSlots(t, dialer.Link, holder, roundSlotLimit)
		t.Cleanup(func() { releaseSlotReleases(held) })

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_, err := dialer.OpenData(ctx, fpA, "offer")
		if errors.Is(err, context.DeadlineExceeded) {
			t.Fatal("OpenData waited for a round slot while all 4 were held")
		}
		var refused *DataRefusedError
		if !errors.As(err, &refused) {
			t.Fatalf("OpenData error = %v, want *DataRefusedError", err)
		}
		if got, waiters := slotCounts(dialer.Link); got != roundSlotLimit || waiters != 0 {
			t.Fatalf("slot counts = held %d, waiters %d; want %d/0", got, waiters, roundSlotLimit)
		}
	})
}
