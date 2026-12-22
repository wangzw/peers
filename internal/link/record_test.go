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
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/internal/testkit/linktest"
	"github.com/wangzw/peers/internal/testkit/relaylinktest"
)

var (
	_ Peers    = (*linktest.FakePeers)(nil)
	_ Settings = (*linktest.FakeSettings)(nil)
	_ Clock    = (*linktest.FakeClock)(nil)
)

type recordedEvent struct {
	up   bool
	peer Fingerprint
	salt []byte
}

type recordHarness struct {
	t        *testing.T
	l        *Link
	peers    *linktest.FakePeers
	settings *linktest.FakeSettings
	clock    *linktest.FakeClock

	mu     sync.Mutex
	events []recordedEvent
}

func newRecordHarness(t *testing.T) *recordHarness {
	t.Helper()
	return newRecordHarnessWith(t, linktest.NewFakePeers(t), linktest.NewFakeSettings("self"), linktest.NewFakeClock(time.Unix(1700000000, 0)))
}

func newRecordHarnessWith(t *testing.T, peers *linktest.FakePeers, settings *linktest.FakeSettings, clock *linktest.FakeClock) *recordHarness {
	t.Helper()
	l, err := New(Options{Peers: peers, Settings: settings, Clock: clock})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	h := &recordHarness{t: t, l: l, peers: peers, settings: settings, clock: clock}
	l.Subscribe(h.onUp, h.onDown)
	l.notifier.start()
	t.Cleanup(l.notifier.stop)
	return h
}

func (h *recordHarness) onUp(peer Fingerprint, salt []byte) {
	h.mu.Lock()
	h.events = append(h.events, recordedEvent{up: true, peer: peer, salt: append([]byte(nil), salt...)})
	h.mu.Unlock()
}

func (h *recordHarness) onDown(peer Fingerprint) {
	h.mu.Lock()
	h.events = append(h.events, recordedEvent{peer: peer})
	h.mu.Unlock()
}

func (h *recordHarness) snapshot() []recordedEvent {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]recordedEvent(nil), h.events...)
}

func (h *recordHarness) waitCount(t *testing.T, n int) []recordedEvent {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		evs := h.snapshot()
		if len(evs) >= n {
			return evs
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d events, got %+v", n, evs)
		}
		time.Sleep(time.Millisecond)
	}
}

func (h *recordHarness) kickChan(peer Fingerprint) chan struct{} {
	h.l.mu.Lock()
	defer h.l.mu.Unlock()
	rec := h.l.records[peer]
	if rec == nil {
		return nil
	}
	return rec.kick
}

func kickSignals(ch chan struct{}) int {
	if ch == nil {
		return 0
	}
	n := 0
	for {
		select {
		case <-ch:
			n++
		default:
			return n
		}
	}
}

func newRecordConn(t *testing.T, peer Fingerprint, role pairing.Role) *conn {
	t.Helper()
	a, _ := newPipe(t)
	c := newConn(a, func() {}, peerIdentity{fp: peer, pub: make([]byte, 32), remote: "127.0.0.1:1"}, 8)
	c.role = role
	return c
}

func waitAudit(t *testing.T, s *linktest.FakeSettings, kind config.EventKind, n int) []config.Event {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		var out []config.Event
		for _, e := range s.Events() {
			if e.Event == kind {
				out = append(out, e)
			}
		}
		if len(out) >= n {
			return out
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d %s events, got %d", n, kind, len(out))
		}
		time.Sleep(time.Millisecond)
	}
}

// TestInstallNotifiesUpWithSalt checks that install notifies an up event with
// the salt, sets the state and writes link_up.
func TestInstallNotifiesUpWithSalt(t *testing.T) {
	h := newRecordHarness(t)
	peer := Fingerprint{1}
	h.peers.Add(peer, pairing.RoleDialer, "hostX")
	c := newRecordConn(t, peer, pairing.RoleDialer)
	salt := []byte("salt-one")

	delivered, ok := h.l.install(peer, pairing.RoleDialer, c, salt, h.l.dropGeneration(peer))
	if !ok {
		t.Fatal("install returned false")
	}
	<-delivered

	evs := h.waitCount(t, 1)
	if len(evs) != 1 {
		t.Fatalf("got %d events, want 1: %+v", len(evs), evs)
	}
	if !evs[0].up || evs[0].peer != peer || string(evs[0].salt) != "salt-one" {
		t.Fatalf("unexpected up event: %+v", evs[0])
	}

	state := h.l.State(peer)
	if state.Phase != PhaseEstablished || state.Role != pairing.RoleDialer {
		t.Fatalf("state after install = %+v", state)
	}

	audits := waitAudit(t, h.settings, config.EventLinkUp, 1)
	if audits[0].MergeKey != "" {
		t.Fatalf("link_up MergeKey = %q, want empty", audits[0].MergeKey)
	}
	if audits[0].Peer == nil || audits[0].Peer.Fingerprint != [32]byte(peer) {
		t.Fatalf("link_up Peer = %+v", audits[0].Peer)
	}
	if audits[0].Peer.Alias != "hostX" {
		t.Fatalf("link_up Peer.Alias = %q, want the reported alias hostX", audits[0].Peer.Alias)
	}
}

// TestReplaceNotifiesDownThenUpOnce checks that replacing a connection posts
// the old down event then the new up event exactly once.
func TestReplaceNotifiesDownThenUpOnce(t *testing.T) {
	peers := linktest.NewFakePeers(t)
	settings := linktest.NewFakeSettings("self")
	clock := linktest.NewFakeClock(time.Unix(1700000000, 0))
	peer := Fingerprint{2}

	for i := 0; i < 200; i++ {
		h := newRecordHarnessWith(t, peers, settings, clock)
		salt1 := []byte{byte(i), 1}
		salt2 := []byte{byte(i), 2}

		c1 := newRecordConn(t, peer, pairing.RoleAcceptor)
		gen := h.l.dropGeneration(peer)
		delivered1, ok := h.l.install(peer, pairing.RoleAcceptor, c1, salt1, gen)
		if !ok {
			t.Fatalf("iteration %d: install c1 returned false", i)
		}
		<-delivered1

		c2 := newRecordConn(t, peer, pairing.RoleAcceptor)
		var (
			wg         sync.WaitGroup
			delivered2 <-chan struct{}
		)
		wg.Add(2)
		go func() {
			defer wg.Done()
			c1.closeAsync(FailConnectionLost)
			c1.markStateDone()
			h.l.teardown(c1)
		}()
		go func() {
			defer wg.Done()
			delivered2, _ = h.l.install(peer, pairing.RoleAcceptor, c2, salt2, gen)
		}()
		wg.Wait()
		if delivered2 == nil {
			t.Fatalf("iteration %d: install c2 returned false", i)
		}
		<-delivered2

		evs := h.waitCount(t, 3)
		if len(evs) != 3 {
			t.Fatalf("iteration %d: got %d events, want 3: %+v", i, len(evs), evs)
		}
		if !evs[0].up || string(evs[0].salt) != string(salt1) {
			t.Fatalf("iteration %d: first event = %+v", i, evs[0])
		}
		if evs[1].up {
			t.Fatalf("iteration %d: second event is not down: %+v", i, evs[1])
		}
		if !evs[2].up || string(evs[2].salt) != string(salt2) {
			t.Fatalf("iteration %d: third event = %+v", i, evs[2])
		}
		select {
		case <-c1.done():
		default:
			t.Fatalf("iteration %d: replaced connection is still open", i)
		}
	}
}

// TestInstallRoleSwitchPostsDownBeforeUp checks that an install of the other
// role, which replaces the record while the old connection's teardown has not
// run yet, still posts the old connection's down event exactly once before its
// up event.
func TestInstallRoleSwitchPostsDownBeforeUp(t *testing.T) {
	h := newRecordHarness(t)
	peer := Fingerprint{3}
	gen := h.l.dropGeneration(peer)

	c1 := newRecordConn(t, peer, pairing.RoleAcceptor)
	delivered1, ok := h.l.install(peer, pairing.RoleAcceptor, c1, []byte("one"), gen)
	if !ok {
		t.Fatal("install c1 returned false")
	}
	<-delivered1

	// End c1 without running its teardown, so the install that follows finds the
	// established connection still on the record and replaces the record itself.
	c1.closeAsync(FailConnectionLost)
	c1.markStateDone()

	c2 := newRecordConn(t, peer, pairing.RoleDialer)
	delivered2, ok := h.l.install(peer, pairing.RoleDialer, c2, []byte("two"), gen)
	if !ok {
		t.Fatal("install c2 returned false")
	}
	<-delivered2

	// The teardown of the replaced connection now sees the new record and does
	// nothing; the down event must already have been posted by the install.
	h.l.teardown(c1)

	evs := h.snapshot()
	if len(evs) != 3 {
		t.Fatalf("got %d events, want 3: %+v", len(evs), evs)
	}
	if !evs[0].up || string(evs[0].salt) != "one" {
		t.Fatalf("first event = %+v, want the first up", evs[0])
	}
	if evs[1].up {
		t.Fatalf("second event is not down: %+v", evs[1])
	}
	if !evs[2].up || string(evs[2].salt) != "two" {
		t.Fatalf("third event = %+v, want the second up", evs[2])
	}
	downs := 0
	for _, ev := range evs {
		if !ev.up {
			downs++
		}
	}
	if downs != 1 {
		t.Fatalf("%d down events, want exactly one", downs)
	}
	if st := h.l.State(peer); st.Role != pairing.RoleDialer || st.Phase != PhaseEstablished {
		t.Fatalf("state after the role switch = %+v, want an established dialer", st)
	}
}

// TestTeardownSetsWaitingOrBackoff checks that teardown leaves an acceptor
// waiting and a dialer in backoff and records the failure.
func TestTeardownSetsWaitingOrBackoff(t *testing.T) {
	h := newRecordHarness(t)

	acceptor := Fingerprint{3}
	cA := newRecordConn(t, acceptor, pairing.RoleAcceptor)
	dA, ok := h.l.install(acceptor, pairing.RoleAcceptor, cA, []byte("a"), h.l.dropGeneration(acceptor))
	if !ok {
		t.Fatal("install acceptor returned false")
	}
	<-dA
	cA.closeAsync(FailQueueFull)
	cA.markStateDone()
	h.l.teardown(cA)

	state := h.l.State(acceptor)
	if state.Phase != PhaseWaiting {
		t.Fatalf("acceptor phase after teardown = %v, want waiting", state.Phase)
	}
	if state.LastFailure != FailQueueFull {
		t.Fatalf("acceptor failure after teardown = %v", state.LastFailure)
	}

	dialer := Fingerprint{4}
	cB := newRecordConn(t, dialer, pairing.RoleDialer)
	dB, ok := h.l.install(dialer, pairing.RoleDialer, cB, []byte("b"), h.l.dropGeneration(dialer))
	if !ok {
		t.Fatal("install dialer returned false")
	}
	<-dB
	cB.closeAsync(FailConnectionLost)
	cB.markStateDone()
	h.l.teardown(cB)

	state = h.l.State(dialer)
	if state.Phase != PhaseBackoff {
		t.Fatalf("dialer phase after teardown = %v, want backoff", state.Phase)
	}
	if state.LastFailure != FailConnectionLost {
		t.Fatalf("dialer failure after teardown = %v", state.LastFailure)
	}

	if evs := h.waitCount(t, 4); len(evs) != 4 {
		t.Fatalf("got %d events, want 4: %+v", len(evs), evs)
	}

	downs := waitAudit(t, h.settings, config.EventLinkDown, 2)
	if downs[0].Detail != "queue_full" || downs[0].MergeKey != "" {
		t.Fatalf("first link_down = %+v", downs[0])
	}
	if downs[1].Detail != "connection_lost" || downs[1].MergeKey != "" {
		t.Fatalf("second link_down = %+v", downs[1])
	}
	if ups := waitAudit(t, h.settings, config.EventLinkUp, 2); len(ups) != 2 || ups[0].MergeKey != "" || ups[1].MergeKey != "" {
		t.Fatalf("link_up events = %+v", ups)
	}
}

// newOrderedRecordHarnesses returns two record harnesses ordered by
// fingerprint and their fingerprints, so tests can name the smaller and larger
// side of a pair.
func newOrderedRecordHarnesses(t *testing.T) (small, big *recordHarness, smallFP, bigFP Fingerprint) {
	t.Helper()
	p1 := linktest.NewFakePeers(t)
	p2 := linktest.NewFakePeers(t)
	c1 := linktest.NewFakeClock(time.Unix(1700000000, 0))
	c2 := linktest.NewFakeClock(time.Unix(1700000000, 0))
	h1 := newRecordHarnessWith(t, p1, linktest.NewFakeSettings("one"), c1)
	h2 := newRecordHarnessWith(t, p2, linktest.NewFakeSettings("two"), c2)
	f1, f2 := p1.Fingerprint(), p2.Fingerprint()
	if bytes.Compare(f1[:], f2[:]) > 0 {
		h1, h2 = h2, h1
		f1, f2 = f2, f1
	}
	return h1, h2, f1, f2
}

// currentConn returns the connection installed on h for peer, or nil.
func currentConn(h *recordHarness, peer Fingerprint) *conn {
	h.l.mu.Lock()
	defer h.l.mu.Unlock()
	rec := h.l.records[peer]
	if rec == nil {
		return nil
	}
	return rec.conn
}

// installForTest installs c on h and waits for its up notification; it reports
// false when install refused the connection. An accepted connection's state
// done is closed so a later replacement does not wait for a state handler.
func installForTest(t *testing.T, h *recordHarness, peer Fingerprint, role pairing.Role, c *conn, salt []byte) bool {
	t.Helper()
	delivered, ok := h.l.install(peer, role, c, salt, h.l.dropGeneration(peer))
	if !ok {
		return false
	}
	<-delivered
	c.markStateDone()
	return true
}

// TestOneLinkRuleKeepsSmallerOpener checks that when both sides open a
// connection to each other, every combination of install order ends with the
// connection opened by the side with the smaller fingerprint on both sides.
func TestOneLinkRuleKeepsSmallerOpener(t *testing.T) {
	cases := []struct {
		name               string
		smallInstallsSmall bool
		bigInstallsSmall   bool
	}{
		{"smaller opener first on both sides", true, true},
		{"larger opener first on both sides", false, false},
		{"smaller side keeps it, larger side replaces", true, false},
		{"smaller side replaces, larger side refuses", false, true},
	}
	roles := []struct {
		name      string
		smallRole pairing.Role
		bigRole   pairing.Role
	}{
		{"smaller side dialer", pairing.RoleDialer, pairing.RoleAcceptor},
		{"smaller side acceptor", pairing.RoleAcceptor, pairing.RoleDialer},
	}
	for _, role := range roles {
		for _, tc := range cases {
			t.Run(role.name+"/"+tc.name, func(t *testing.T) {
				small, big, smallFP, bigFP := newOrderedRecordHarnesses(t)
				small.peers.Add(bigFP, role.smallRole, "big")
				big.peers.Add(smallFP, role.bigRole, "small")

				smallOpenedOnSmall := newRecordConn(t, bigFP, role.smallRole)
				smallOpenedOnSmall.openedHere = true
				smallOpenedOnBig := newRecordConn(t, smallFP, role.bigRole)
				smallOpenedOnBig.openedHere = false
				bigOpenedOnSmall := newRecordConn(t, bigFP, role.smallRole)
				bigOpenedOnSmall.openedHere = false
				bigOpenedOnBig := newRecordConn(t, smallFP, role.bigRole)
				bigOpenedOnBig.openedHere = true

				smallSalt := []byte("opened-by-small")
				bigSalt := []byte("opened-by-big")
				if tc.smallInstallsSmall {
					if !installForTest(t, small, bigFP, role.smallRole, smallOpenedOnSmall, smallSalt) {
						t.Fatal("small side refused its own connection first")
					}
				} else if !installForTest(t, small, bigFP, role.smallRole, bigOpenedOnSmall, bigSalt) {
					t.Fatal("small side refused the big-opened connection first")
				}
				if tc.bigInstallsSmall {
					if !installForTest(t, big, smallFP, role.bigRole, smallOpenedOnBig, smallSalt) {
						t.Fatal("big side refused the small-opened connection first")
					}
				} else if !installForTest(t, big, smallFP, role.bigRole, bigOpenedOnBig, bigSalt) {
					t.Fatal("big side refused its own connection first")
				}

				if tc.smallInstallsSmall {
					if installForTest(t, small, bigFP, role.smallRole, bigOpenedOnSmall, bigSalt) {
						t.Fatal("small side installed the big-opened connection losing to the kept one")
					}
					bigOpenedOnSmall.closeAsync(FailConnectionLost)
				} else if !installForTest(t, small, bigFP, role.smallRole, smallOpenedOnSmall, smallSalt) {
					t.Fatal("small side did not replace the big-opened connection")
				}
				if tc.bigInstallsSmall {
					if installForTest(t, big, smallFP, role.bigRole, bigOpenedOnBig, bigSalt) {
						t.Fatal("big side installed the big-opened connection losing to the kept one")
					}
					bigOpenedOnBig.closeAsync(FailConnectionLost)
				} else if !installForTest(t, big, smallFP, role.bigRole, smallOpenedOnBig, smallSalt) {
					t.Fatal("big side did not replace the big-opened connection")
				}

				if got := currentConn(small, bigFP); got != smallOpenedOnSmall {
					t.Fatal("small side does not hold the connection opened by the smaller fingerprint")
				}
				if got := currentConn(big, smallFP); got != smallOpenedOnBig {
					t.Fatal("big side does not hold the connection opened by the smaller fingerprint")
				}
				smallState := small.l.State(bigFP)
				if !smallState.OpenedHere {
					t.Fatalf("small side OpenedHere = false, want true: %+v", smallState)
				}
				bigState := big.l.State(smallFP)
				if bigState.OpenedHere {
					t.Fatalf("big side OpenedHere = true, want false: %+v", bigState)
				}

				smallWant := 1
				if !tc.smallInstallsSmall {
					smallWant = 3
				}
				smallEvs := small.waitCount(t, smallWant)
				if len(smallEvs) != smallWant {
					t.Fatalf("small side events = %+v, want %d", smallEvs, smallWant)
				}
				if smallWant == 3 && (smallEvs[1].up || !smallEvs[2].up) {
					t.Fatalf("small side events = %+v, want up, down, up", smallEvs)
				}
				if got := string(smallEvs[len(smallEvs)-1].salt); got != string(smallSalt) {
					t.Fatalf("small side final salt = %q, want %q", got, smallSalt)
				}
				bigWant := 1
				if !tc.bigInstallsSmall {
					bigWant = 3
				}
				bigEvs := big.waitCount(t, bigWant)
				if len(bigEvs) != bigWant {
					t.Fatalf("big side events = %+v, want %d", bigEvs, bigWant)
				}
				if bigWant == 3 && (bigEvs[1].up || !bigEvs[2].up) {
					t.Fatalf("big side events = %+v, want up, down, up", bigEvs)
				}
				if got := string(bigEvs[len(bigEvs)-1].salt); got != string(smallSalt) {
					t.Fatalf("big side final salt = %q, want %q", got, smallSalt)
				}
			})
		}
	}
}

// TestOneLinkRuleSameOpenerNewerReplaces checks that a newer connection opened
// by the same side replaces the installed one.
func TestOneLinkRuleSameOpenerNewerReplaces(t *testing.T) {
	for _, openedHere := range []bool{true, false} {
		name := "opened by peer"
		if openedHere {
			name = "opened here"
		}
		t.Run(name, func(t *testing.T) {
			h := newRecordHarness(t)
			peer := Fingerprint{32}
			first := newRecordConn(t, peer, pairing.RoleAcceptor)
			first.openedHere = openedHere
			if !installForTest(t, h, peer, pairing.RoleAcceptor, first, []byte("first")) {
				t.Fatal("first connection was refused")
			}
			second := newRecordConn(t, peer, pairing.RoleAcceptor)
			second.openedHere = openedHere
			if !installForTest(t, h, peer, pairing.RoleAcceptor, second, []byte("second")) {
				t.Fatal("newer connection of the same opener did not replace the first")
			}
			if got := currentConn(h, peer); got != second {
				t.Fatal("the newer same-opener connection was not installed")
			}
			evs := h.waitCount(t, 3)
			if len(evs) != 3 || !evs[0].up || evs[1].up || !evs[2].up {
				t.Fatalf("events = %+v, want up, down, up", evs)
			}
			if string(evs[2].salt) != "second" {
				t.Fatalf("last up salt = %q, want second", evs[2].salt)
			}
		})
	}
}

// TestOneLinkRuleSmallerSideSeesKeptConnectionClosedThenOwnEstablishes checks
// the order where the smaller side installs the other side's connection first
// and then sees it closed, ending with one link and one down/up pair.
func TestOneLinkRuleSmallerSideSeesKeptConnectionClosedThenOwnEstablishes(t *testing.T) {
	small, _, _, bigFP := newOrderedRecordHarnesses(t)
	small.peers.Add(bigFP, pairing.RoleDialer, "big")

	peerOpened := newRecordConn(t, bigFP, pairing.RoleDialer)
	peerOpened.openedHere = false
	if !installForTest(t, small, bigFP, pairing.RoleDialer, peerOpened, []byte("peer-opened")) {
		t.Fatal("peer-opened connection was refused")
	}
	small.waitCount(t, 1)

	peerOpened.closeAsync(FailConnectionLost)
	small.l.teardown(peerOpened)
	waitFor(t, func() bool { return len(small.snapshot()) >= 2 })

	ownOpened := newRecordConn(t, bigFP, pairing.RoleDialer)
	ownOpened.openedHere = true
	if !installForTest(t, small, bigFP, pairing.RoleDialer, ownOpened, []byte("own-opened")) {
		t.Fatal("own connection did not install after the peer-opened connection ended")
	}
	evs := small.waitCount(t, 3)
	if len(evs) != 3 {
		t.Fatalf("events = %+v, want up, down, up", evs)
	}
	if !evs[0].up || evs[1].up || !evs[2].up {
		t.Fatalf("event order = %+v, want up, down, up", evs)
	}
	st := small.l.State(bigFP)
	if st.Phase != PhaseEstablished || !st.OpenedHere {
		t.Fatalf("final state = %+v, want established opened here", st)
	}

	small.l.mu.Lock()
	if rec := small.l.records[bigFP]; rec != nil && rec.cancelLoop != nil {
		rec.cancelLoop()
	}
	small.l.mu.Unlock()
	waitLinkWorkers(t, small.l)
}

// TestAcceptorTeardownReturnsToWaiting checks that an acceptor whose installed
// connection ends, whichever side opened it and whether it was lost normally,
// by a full send queue or by the inbound limit, returns to waiting with no next
// dial and no dial loop.
func TestAcceptorTeardownReturnsToWaiting(t *testing.T) {
	cases := []struct {
		name       string
		openedHere bool
		reason     FailReason
	}{
		{"peer opened, connection lost", false, FailConnectionLost},
		{"opened here, connection lost", true, FailConnectionLost},
		{"peer opened, send queue full", false, FailQueueFull},
		{"opened here, send queue full", true, FailQueueFull},
		{"peer opened, inbound limit", false, FailInboundLimit},
		{"opened here, inbound limit", true, FailInboundLimit},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newRecordHarness(t)
			peer := Fingerprint{33}
			c := newRecordConn(t, peer, pairing.RoleAcceptor)
			c.openedHere = tc.openedHere
			delivered, ok := h.l.install(peer, pairing.RoleAcceptor, c, []byte("salt"), h.l.dropGeneration(peer))
			if !ok {
				t.Fatal("install returned false")
			}
			<-delivered
			c.markStateDone()
			c.closeAsync(tc.reason)
			c.markStateDone()
			h.l.teardown(c)

			st := h.l.State(peer)
			if st.Phase != PhaseWaiting {
				t.Fatalf("phase = %v, want waiting", st.Phase)
			}
			if !st.NextDial.IsZero() {
				t.Fatalf("next dial = %v, want none", st.NextDial)
			}
			if st.OpenedHere {
				t.Fatal("OpenedHere is true after teardown")
			}
			if st.LastFailure != tc.reason {
				t.Fatalf("last failure = %v, want %v", st.LastFailure, tc.reason)
			}
			h.l.mu.Lock()
			rec := h.l.records[peer]
			cancel := rec.cancelLoop
			h.l.mu.Unlock()
			if cancel != nil {
				t.Fatal("an acceptor teardown started a dial loop")
			}
			if n := h.clock.Pending(); n != 0 {
				t.Fatalf("%d timers pending after the acceptor teardown, want none", n)
			}
		})
	}
}

// TestOneLinkRuleStaleConnectionAfterRestart checks that a stale connection
// left by a restart is replaced when the restarted side opened it, and kept
// when the other side opened it and has the smaller fingerprint.
func TestOneLinkRuleStaleConnectionAfterRestart(t *testing.T) {
	t.Run("opened by the restarted side is replaced", func(t *testing.T) {
		small, _, _, bigFP := newOrderedRecordHarnesses(t)
		stale := newRecordConn(t, bigFP, pairing.RoleAcceptor)
		stale.openedHere = false
		if !installForTest(t, small, bigFP, pairing.RoleAcceptor, stale, []byte("stale")) {
			t.Fatal("stale connection was refused")
		}
		fresh := newRecordConn(t, bigFP, pairing.RoleAcceptor)
		fresh.openedHere = false
		if !installForTest(t, small, bigFP, pairing.RoleAcceptor, fresh, []byte("fresh")) {
			t.Fatal("the restarted side's new connection did not replace its stale one")
		}
		if got := currentConn(small, bigFP); got != fresh {
			t.Fatal("the restarted side's new connection was not installed")
		}
		evs := small.waitCount(t, 3)
		if len(evs) != 3 || !evs[0].up || evs[1].up || !evs[2].up {
			t.Fatalf("events = %+v, want up, down, up", evs)
		}
	})

	t.Run("opened by the smaller other side is kept", func(t *testing.T) {
		small, big, smallFP, bigFP := newOrderedRecordHarnesses(t)
		smallStale := newRecordConn(t, bigFP, pairing.RoleAcceptor)
		smallStale.openedHere = true
		if !installForTest(t, small, bigFP, pairing.RoleAcceptor, smallStale, []byte("stale")) {
			t.Fatal("small side refused its stale connection")
		}
		smallNew := newRecordConn(t, bigFP, pairing.RoleAcceptor)
		smallNew.openedHere = false
		if installForTest(t, small, bigFP, pairing.RoleAcceptor, smallNew, []byte("new")) {
			t.Fatal("small side installed a new connection over the kept stale one")
		}
		smallNew.closeAsync(FailConnectionLost)

		bigStale := newRecordConn(t, smallFP, pairing.RoleAcceptor)
		bigStale.openedHere = false
		if !installForTest(t, big, smallFP, pairing.RoleAcceptor, bigStale, []byte("stale")) {
			t.Fatal("big side refused the stale connection")
		}
		bigNew := newRecordConn(t, smallFP, pairing.RoleAcceptor)
		bigNew.openedHere = true
		if installForTest(t, big, smallFP, pairing.RoleAcceptor, bigNew, []byte("new")) {
			t.Fatal("big side installed a new connection over the kept stale one")
		}
		bigNew.closeAsync(FailConnectionLost)

		if got := currentConn(small, bigFP); got != smallStale {
			t.Fatal("small side lost the kept stale connection")
		}
		if got := currentConn(big, smallFP); got != bigStale {
			t.Fatal("big side lost the kept stale connection")
		}
		if evs := small.waitCount(t, 1); len(evs) != 1 || !evs[0].up {
			t.Fatalf("small side events = %+v, want only the stale up", evs)
		}
		time.Sleep(20 * time.Millisecond)
		if evs := small.snapshot(); len(evs) != 1 {
			t.Fatalf("small side events = %+v, want no notification for the refused connection", evs)
		}
		if evs := big.waitCount(t, 1); len(evs) != 1 || !evs[0].up {
			t.Fatalf("big side events = %+v, want only the stale up", evs)
		}
		time.Sleep(20 * time.Millisecond)
		if evs := big.snapshot(); len(evs) != 1 {
			t.Fatalf("big side events = %+v, want no notification for the refused connection", evs)
		}
	})
}

// TestTeardownStartsDialLoopForDialer checks that a dialer record whose
// installed connection ends without a running loop starts its dial loop at
// teardown as after an interruption.
func TestTeardownStartsDialLoopForDialer(t *testing.T) {
	h := newRecordHarness(t)
	SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset})
	peer := Fingerprint{31}
	h.peers.Add(peer, pairing.RoleDialer, "peer", unreachableAddr)
	var dials atomic.Int32
	h.l.onDial = func(string) { dials.Add(1) }

	c := newRecordConn(t, peer, pairing.RoleDialer)
	d, ok := h.l.install(peer, pairing.RoleDialer, c, []byte("s"), h.l.dropGeneration(peer))
	if !ok {
		t.Fatal("install returned false")
	}
	<-d
	c.closeAsync(FailConnectionLost)
	c.markStateDone()
	h.l.teardown(c)

	waitFor(t, func() bool { return dials.Load() >= 1 })
	waitFor(t, func() bool {
		st := h.l.State(peer)
		return st.Phase == PhaseBackoff && !st.NextDial.IsZero()
	})
	h.l.mu.Lock()
	if rec := h.l.records[peer]; rec != nil && rec.cancelLoop != nil {
		rec.cancelLoop()
	}
	h.l.mu.Unlock()
	waitLinkWorkers(t, h.l)
}

// TestDropIsAsyncAndOrdered checks that Drop returns without waiting and the
// down event precedes a later install's up event.
func TestDropIsAsyncAndOrdered(t *testing.T) {
	h := newRecordHarness(t)
	peer := Fingerprint{5}
	role := pairing.RoleAcceptor

	c1 := newRecordConn(t, peer, role)
	d1, ok := h.l.install(peer, role, c1, []byte("one"), h.l.dropGeneration(peer))
	if !ok {
		t.Fatal("install c1 returned false")
	}
	<-d1

	var m sync.Mutex
	m.Lock()
	dropReturned := make(chan struct{})
	go func() {
		h.l.Drop(peer)
		close(dropReturned)
	}()
	select {
	case <-dropReturned:
	case <-time.After(eventTimeout):
		t.Fatal("Drop blocked while the caller held a lock")
	}

	gen := h.l.dropGeneration(peer)
	c2 := newRecordConn(t, peer, role)
	installed := make(chan bool, 1)
	go func() {
		_, ok := h.l.install(peer, role, c2, []byte("two"), gen)
		installed <- ok
	}()

	h.l.mu.Lock()
	dropping := h.l.dropping[peer] != nil
	h.l.mu.Unlock()
	if !dropping {
		t.Fatal("install ran without an in-flight Drop to wait for")
	}
	for _, ev := range h.snapshot() {
		if ev.peer == peer && !ev.up {
			t.Fatal("the drop's down event was posted before install was released")
		}
	}
	select {
	case <-installed:
		t.Fatal("install returned before Drop finished")
	case <-time.After(50 * time.Millisecond):
	}

	c1.markStateDone()
	m.Unlock()

	select {
	case ok := <-installed:
		if !ok {
			t.Fatal("install after Drop returned false")
		}
	case <-time.After(eventTimeout):
		t.Fatal("install did not finish after Drop")
	}

	evs := h.waitCount(t, 3)
	if len(evs) != 3 {
		t.Fatalf("got %d events, want 3: %+v", len(evs), evs)
	}
	if !evs[0].up || string(evs[0].salt) != "one" {
		t.Fatalf("first event = %+v", evs[0])
	}
	if evs[1].up {
		t.Fatalf("second event is not down: %+v", evs[1])
	}
	if !evs[2].up || string(evs[2].salt) != "two" {
		t.Fatalf("third event = %+v", evs[2])
	}
}

// TestInstallFailsAfterDropGeneration checks that install refuses a connection
// whose drop generation is stale.
func TestInstallFailsAfterDropGeneration(t *testing.T) {
	h := newRecordHarness(t)
	peer := Fingerprint{6}
	gen := h.l.dropGeneration(peer)
	h.l.Drop(peer)

	c := newRecordConn(t, peer, pairing.RoleAcceptor)
	if _, ok := h.l.install(peer, pairing.RoleAcceptor, c, []byte("x"), gen); ok {
		t.Fatal("install with a stale generation succeeded")
	}
}

// TestOnDownCallbackMayTakeLockHeldBySender checks that Drop does not block on
// a lock the onDown callback takes.
func TestOnDownCallbackMayTakeLockHeldBySender(t *testing.T) {
	h := newRecordHarness(t)
	peer := Fingerprint{7}
	var m sync.Mutex
	entered := make(chan struct{})
	h.l.Subscribe(
		func(Fingerprint, []byte) {},
		func(Fingerprint) {
			m.Lock()
			close(entered)
			m.Unlock()
		},
	)

	c := newRecordConn(t, peer, pairing.RoleDialer)
	d, ok := h.l.install(peer, pairing.RoleDialer, c, []byte("s"), h.l.dropGeneration(peer))
	if !ok {
		t.Fatal("install returned false")
	}
	<-d

	m.Lock()
	dropReturned := make(chan struct{})
	go func() {
		h.l.Drop(peer)
		close(dropReturned)
	}()
	select {
	case <-dropReturned:
	case <-time.After(eventTimeout):
		t.Fatal("Drop blocked while the caller held the callback's lock")
	}
	m.Unlock()
	c.markStateDone()

	select {
	case <-entered:
	case <-time.After(eventTimeout):
		t.Fatal("onDown was not called after Drop")
	}
}

// TestCallbacksMayCallLinkMethods checks that an onUp callback can call State,
// Kick and Drop without deadlocking.
func TestCallbacksMayCallLinkMethods(t *testing.T) {
	h := newRecordHarness(t)
	peer := Fingerprint{8}
	other := Fingerprint{9}
	done := make(chan struct{})
	h.l.Subscribe(
		func(Fingerprint, []byte) {
			_ = h.l.State(other)
			h.l.Kick(other)
			h.l.Drop(other)
			close(done)
		},
		func(Fingerprint) {},
	)

	c := newRecordConn(t, peer, pairing.RoleAcceptor)
	if _, ok := h.l.install(peer, pairing.RoleAcceptor, c, []byte("s"), h.l.dropGeneration(peer)); !ok {
		t.Fatal("install returned false")
	}
	select {
	case <-done:
	case <-time.After(eventTimeout):
		t.Fatal("onUp calling Link methods deadlocked")
	}
}

// TestNotificationsAreSerialAndOrdered checks that callbacks run one at a time
// in event order.
func TestNotificationsAreSerialAndOrdered(t *testing.T) {
	h := newRecordHarness(t)
	peers := []Fingerprint{{10}, {11}, {12}}

	block := make(chan struct{})
	entered := make(chan struct{}, 1)
	seen := make(chan Fingerprint, len(peers))
	h.l.Subscribe(
		func(peer Fingerprint, _ []byte) {
			if peer == peers[0] {
				entered <- struct{}{}
				<-block
			}
			seen <- peer
		},
		func(Fingerprint) {},
	)

	for i, peer := range peers {
		c := newRecordConn(t, peer, pairing.RoleAcceptor)
		if _, ok := h.l.install(peer, pairing.RoleAcceptor, c, []byte{byte(i)}, h.l.dropGeneration(peer)); !ok {
			t.Fatalf("install peer %d returned false", i)
		}
		if i == 0 {
			select {
			case <-entered:
			case <-time.After(eventTimeout):
				t.Fatal("first callback did not start")
			}
		}
	}
	select {
	case peer := <-seen:
		t.Fatalf("second callback delivered while the first still blocks: %v", peer)
	default:
	}

	close(block)
	for i, want := range peers {
		select {
		case got := <-seen:
			if got != want {
				t.Fatalf("event %d delivered for %v, want %v", i, got, want)
			}
		case <-time.After(eventTimeout):
			t.Fatalf("event %d was not delivered", i)
		}
	}
}

// TestKickSignalsOnlyADialerWait checks that Kick queues a dialer record in
// backoff, dialing or handshaking once, and does nothing for accept-side
// records, established links and rejected records.
func TestKickSignalsOnlyADialerWait(t *testing.T) {
	h := newRecordHarness(t)

	acceptor := Fingerprint{12}
	cA := newRecordConn(t, acceptor, pairing.RoleAcceptor)
	dA, ok := h.l.install(acceptor, pairing.RoleAcceptor, cA, []byte("a"), h.l.dropGeneration(acceptor))
	if !ok {
		t.Fatal("install acceptor returned false")
	}
	<-dA
	cA.closeAsync(FailConnectionLost)
	cA.markStateDone()
	h.l.teardown(cA)
	h.l.Kick(acceptor)
	if n := kickSignals(h.kickChan(acceptor)); n != 0 {
		t.Fatalf("Kick on an accept-side record sent %d signals", n)
	}

	// The dialer phases are the dialer's alone; an accept-side record in one of
	// them still takes no Kick.
	h.l.mu.Lock()
	h.l.records[acceptor].phase = PhaseDialing
	h.l.mu.Unlock()
	h.l.Kick(acceptor)
	if n := kickSignals(h.kickChan(acceptor)); n != 0 {
		t.Fatalf("Kick on an accept-side record in PhaseDialing sent %d signals", n)
	}

	established := Fingerprint{13}
	cE := newRecordConn(t, established, pairing.RoleDialer)
	dE, ok := h.l.install(established, pairing.RoleDialer, cE, []byte("e"), h.l.dropGeneration(established))
	if !ok {
		t.Fatal("install established returned false")
	}
	<-dE
	h.l.Kick(established)
	if n := kickSignals(h.kickChan(established)); n != 0 {
		t.Fatalf("Kick on an established link sent %d signals", n)
	}

	rejected := Fingerprint{14}
	h.l.mu.Lock()
	h.l.ensureRecord(rejected, pairing.RoleDialer, PhaseRejected)
	h.l.mu.Unlock()
	h.l.Kick(rejected)
	if n := kickSignals(h.kickChan(rejected)); n != 0 {
		t.Fatalf("Kick on a rejected record sent %d signals", n)
	}

	// A Kick during a round is kept for the wait after it, at most one.
	dialing := Fingerprint{16}
	h.l.mu.Lock()
	h.l.ensureRecord(dialing, pairing.RoleDialer, PhaseDialing)
	h.l.mu.Unlock()
	h.l.Kick(dialing)
	h.l.Kick(dialing)
	if n := kickSignals(h.kickChan(dialing)); n != 1 {
		t.Fatalf("two Kicks during a dialing round left %d signals, want 1", n)
	}
	h.l.mu.Lock()
	h.l.records[dialing].phase = PhaseHandshaking
	h.l.mu.Unlock()
	h.l.Kick(dialing)
	if n := kickSignals(h.kickChan(dialing)); n != 1 {
		t.Fatalf("a Kick during handshaking left %d signals, want 1", n)
	}

	backoff := Fingerprint{15}
	h.l.mu.Lock()
	h.l.ensureRecord(backoff, pairing.RoleDialer, PhaseBackoff)
	h.l.mu.Unlock()

	kicked := make(chan struct{})
	go func() {
		h.l.Kick(backoff)
		h.l.Kick(backoff)
		close(kicked)
	}()
	select {
	case <-kicked:
	case <-time.After(eventTimeout):
		t.Fatal("repeated Kick blocked")
	}
	if n := kickSignals(h.kickChan(backoff)); n != 1 {
		t.Fatalf("two Kicks in backoff left %d signals, want 1", n)
	}
}

// waitNotifierStopped waits until stop committed, so a blocked callback can be
// released without letting the next event go in-flight.
func waitNotifierStopped(t *testing.T, n *notifier) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		n.mu.Lock()
		stopped := n.stopped
		n.mu.Unlock()
		if stopped {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("notifier did not stop")
		}
		time.Sleep(time.Millisecond)
	}
}

// TestStopDiscardsAndReleasesWaiters checks that stop discards queued events,
// closes their delivered channels and runs no further callbacks.
func TestStopDiscardsAndReleasesWaiters(t *testing.T) {
	h := newRecordHarness(t)
	first := Fingerprint{16}
	second := Fingerprint{17}

	block := make(chan struct{})
	entered := make(chan struct{}, 1)
	var called atomicCount
	h.l.Subscribe(
		func(peer Fingerprint, _ []byte) {
			if peer == first {
				entered <- struct{}{}
				<-block
			}
			called.inc()
		},
		func(Fingerprint) {},
	)

	c1 := newRecordConn(t, first, pairing.RoleAcceptor)
	if _, ok := h.l.install(first, pairing.RoleAcceptor, c1, []byte("1"), h.l.dropGeneration(first)); !ok {
		t.Fatal("install first returned false")
	}
	select {
	case <-entered:
	case <-time.After(eventTimeout):
		t.Fatal("first callback did not start")
	}

	c2 := newRecordConn(t, second, pairing.RoleAcceptor)
	delivered, ok := h.l.install(second, pairing.RoleAcceptor, c2, []byte("2"), h.l.dropGeneration(second))
	if !ok {
		t.Fatal("install second returned false")
	}

	stopped := make(chan struct{})
	go func() {
		h.l.notifier.stop()
		close(stopped)
	}()
	waitNotifierStopped(t, h.l.notifier)
	close(block)

	select {
	case <-stopped:
	case <-time.After(eventTimeout):
		t.Fatal("stop did not return")
	}
	select {
	case <-delivered:
	default:
		t.Fatal("delivered of a discarded up event was not closed")
	}
	if n := called.get(); n != 1 {
		t.Fatalf("callbacks ran %d times after stop, want 1", n)
	}
}

type atomicCount struct {
	mu sync.Mutex
	n  int
}

func (c *atomicCount) inc() {
	c.mu.Lock()
	c.n++
	c.mu.Unlock()
}

func (c *atomicCount) get() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n
}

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
		// The acceptor holds the dialer as an acceptor-side peer without startup
		// rounds, so the refused Hello finds a link record and posts a report.
		acceptor.Start()
		acceptor.peers.Add(dialer.peers.Fingerprint(), pairing.RoleAcceptor, "b")
		acceptor.Track(dialer.peers.Fingerprint())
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
	round := rec.next(t)
	if round.peer != fpAcceptor {
		t.Fatalf("immediate round report peer = %s, want %s", round.peer, fpAcceptor)
	}
	if round.report.LastFailure != FailRoleMismatch {
		t.Fatalf("immediate round LastFailure = %v, want role mismatch", round.report.LastFailure)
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

const kickRedialTimeout = 10 * time.Second

// holdFirstDial replaces l's dialer with one that blocks the first attempt until
// release is called, then runs after. It reports when that attempt started.
func holdFirstDial(l *Link, after func(context.Context, string, string) (net.Conn, error)) (<-chan struct{}, func()) {
	held := make(chan struct{})
	release := make(chan struct{})
	var once atomic.Bool
	l.dialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		if once.CompareAndSwap(false, true) {
			close(held)
			<-release
		}
		return after(ctx, network, address)
	}
	return held, func() { close(release) }
}

func dialRefused(context.Context, string, string) (net.Conn, error) {
	return nil, &net.OpError{Op: "dial", Err: errors.New("connection refused")}
}

// waitDialWithoutAdvancing waits for h to dial want times while the fake clock
// stays still, and fails with reason when the next round does not start.
func waitDialWithoutAdvancing(t *testing.T, h *dialHarness, want int, reason string) {
	t.Helper()
	now := h.clock.Now()
	deadline := time.Now().Add(kickRedialTimeout)
	for h.dialCount() < want {
		if !h.clock.Now().Equal(now) {
			t.Fatalf("the clock advanced from %v to %v before the next round dialed", now, h.clock.Now())
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s (dialed %d times, want %d, with the clock still at %v)", reason, h.dialCount(), want, now)
		}
		time.Sleep(time.Millisecond)
	}
	if !h.clock.Now().Equal(now) {
		t.Fatalf("the next round dialed only after the clock advanced from %v to %v", now, h.clock.Now())
	}
}

// waitHeldDial waits for the first dial of a held round and checks that the
// record reports the round in progress.
func waitHeldDial(t *testing.T, h *dialHarness, held <-chan struct{}, fp Fingerprint) {
	t.Helper()
	select {
	case <-held:
	case <-time.After(eventTimeout):
		t.Fatal("the first dial did not start")
	}
	if st := h.state(fp); st.Phase != PhaseDialing {
		t.Fatalf("phase of the held round = %v, want dialing", st.Phase)
	}
}

// TestKickDuringDialingEndsTheWaitAfterTheRound checks that a Kick that arrives
// while a dial round holds the record in PhaseDialing is kept for the wait after
// that round, so the next round starts without the clock advancing.
func TestKickDuringDialingEndsTheWaitAfterTheRound(t *testing.T) {
	dialer := newDialHarness(t)
	fp := linktest.NewIdentity(t).Fingerprint
	dialer.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)
	held, release := holdFirstDial(dialer.l, dialRefused)
	dialer.start()

	waitHeldDial(t, dialer, held, fp)
	dialer.l.Kick(fp)
	release()

	waitDialWithoutAdvancing(t, dialer, 2,
		"a Kick during the round did not start the next round at once; the wait after the round ignored it")
}

// TestPairDialHelloFailureThenKickEndsTheWaitAfterTheRound checks that a Kick
// right after PairDial's Hello exchange fails, as Broker.Connect sends it, starts
// the first redial without the clock advancing.
func TestPairDialHelloFailureThenKickEndsTheWaitAfterTheRound(t *testing.T) {
	acceptor := newDialHarness(t)
	addr := serveAcceptor(t, acceptor)
	acceptor.peers.SetAccept(linktest.FakePairAccept(acceptor.peers, "dialer"))
	dialer := newDialHarness(t)
	// A protocol version the acceptor does not speak fails the Hello exchange and
	// leaves a dial loop that backs off.
	dialer.l.protocolVersion = linkpb.ProtocolVersion + 1
	acceptorFP := acceptor.peers.Fingerprint()
	// The acceptor must know the dialer, or it rejects with not-a-peer and PairDial
	// starts no dial loop.
	acceptor.peers.Add(dialer.peers.Fingerprint(), pairing.RoleAcceptor, "dialer")
	SetTestKnobs(dialer.l, TestKnobs{OnDial: dialer.recordDial})
	// The pairing records the acceptor without an address; keep the address for
	// the redial inside run, before PairDial returns.
	run := func(pc pairing.PairConn) error {
		if err := linktest.FakePairRun(dialer.peers, "acceptor")(pc); err != nil {
			return err
		}
		dialer.peers.SetCandidates(pc.PeerFingerprint(), []string{addr}, nil, "")
		return nil
	}

	if err := dialer.l.PairDial(context.Background(), addr, nil, run); err != nil {
		t.Fatalf("PairDial: %v", err)
	}
	before := dialer.dialCount()
	dialer.l.Kick(acceptorFP)

	waitDialWithoutAdvancing(t, dialer, before+1,
		"a Kick right after the pairing's Hello failed did not start the next round at once")
}

// TestKickDuringEstablishedRoundLeavesTheTeardownWaitUnchanged checks that a
// Kick that arrives while a round is in progress is discarded when that round
// establishes the link, so the wait after a later teardown is the one the same
// scenario gives with no Kick.
func TestKickDuringEstablishedRoundLeavesTheTeardownWaitUnchanged(t *testing.T) {
	withKick := teardownWaitAfterHeldRound(t, true)
	withoutKick := teardownWaitAfterHeldRound(t, false)
	if withKick != withoutKick {
		t.Fatalf("wait after the teardown = %v with a Kick during the round, %v without it", withKick, withoutKick)
	}
}

// teardownWaitAfterHeldRound holds a round open, optionally Kicks it, lets the
// round establish, tears the link down and returns the wait it published.
func teardownWaitAfterHeldRound(t *testing.T, kick bool) time.Duration {
	t.Helper()
	dialer := newDialHarness(t)
	acceptor := newDialHarness(t)
	proxy := linktest.NewProxy(t, serveAcceptor(t, acceptor))
	acceptorFP := acceptor.peers.Fingerprint()
	dialerFP := dialer.peers.Fingerprint()
	dialer.peers.Add(acceptorFP, pairing.RoleDialer, "acceptor", proxy.Addr())
	acceptor.peers.Add(dialerFP, pairing.RoleAcceptor, "dialer")

	// Both runs must draw the same offset to compare the teardown waits.
	SetTestKnobs(dialer.l, TestKnobs{Offset: halfOffset})
	held, release := holdFirstDial(dialer.l, (&net.Dialer{}).DialContext)
	dialer.start()
	waitHeldDial(t, dialer, held, acceptorFP)
	if kick {
		dialer.l.Kick(acceptorFP)
	}
	release()

	dialer.waitUp(t, acceptorFP)
	acceptor.waitUp(t, dialerFP)

	proxy.CloseConns()
	waitFor(t, func() bool { return dialer.downCount(acceptorFP) >= 1 })
	st := dialer.waitState(t, acceptorFP, "backoff after the teardown", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.After(dialer.clock.Now())
	})

	// A kept prompt would end this wait without the clock advancing and redial
	// through the proxy, which still listens.
	dialed := dialer.dialCount()
	time.Sleep(100 * time.Millisecond)
	if got := dialer.dialCount(); got != dialed {
		t.Fatalf("redialed %d times without the clock advancing after the teardown; the Kick from the established round was kept", got-dialed)
	}
	return st.NextDial.Sub(dialer.clock.Now())
}

// TestTwoKicksDuringOneRoundSkipOneWait checks that a second Kick during a round
// is dropped, so only the wait after that round is skipped and the wait after
// the next failed round is the usual one.
func TestTwoKicksDuringOneRoundSkipOneWait(t *testing.T) {
	dialer := newDialHarness(t)
	fp := linktest.NewIdentity(t).Fingerprint
	dialer.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)
	// A zero offset keeps the wait after the second round exact.
	SetTestKnobs(dialer.l, TestKnobs{Offset: zeroOffset})
	held, release := holdFirstDial(dialer.l, dialRefused)
	dialer.start()

	waitHeldDial(t, dialer, held, fp)
	dialer.l.Kick(fp)
	dialer.l.Kick(fp)
	release()

	// The single kept prompt skips the wait after the first round.
	waitDialWithoutAdvancing(t, dialer, 2,
		"the kept Kick did not skip the wait after the first round")

	st := dialer.waitState(t, fp, "backoff after the second round", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.After(dialer.clock.Now())
	})
	want := backoffDelay(1, dialer.settings.ReconnectMin(), dialer.settings.ReconnectMax())
	if got := st.NextDial.Sub(dialer.clock.Now()); got != want {
		t.Fatalf("wait after the second round = %v, want the usual %v; a second Kick from the first round was kept", got, want)
	}
}

func TestKickRelayEndsMatchingBackoff(t *testing.T) {
	fpKick := linktest.NewFakePeers(t).Fingerprint()
	fpOther := linktest.NewFakePeers(t).Fingerprint()
	fpAcceptor := linktest.NewFakePeers(t).Fingerprint()
	dialer := newAcceptTestLink(t, "b", nil)
	dialer.peers.Add(fpKick, pairing.RoleDialer, "kick", unreachableAddr, relayCandidateFor(t, roundRelayOne, fpKick))
	dialer.peers.Add(fpOther, pairing.RoleDialer, "other", unreachableAddr, relayCandidateFor(t, roundRelayTwo, fpOther))
	dialer.Start()
	dialer.peers.Add(fpAcceptor, pairing.RoleAcceptor, "acceptor")
	dialer.Track(fpAcceptor)

	kickState := waitBackoff(t, dialer.Link, fpKick, dialer.clock, time.Second)
	otherState := waitBackoff(t, dialer.Link, fpOther, dialer.clock, time.Second)

	SetTestKnobs(dialer.Link, TestKnobs{Offset: halfOffset})
	dialer.KickRelay(roundRelayOne)

	// Every offset is below link.reconnect_min/2, so advancing half the minimum
	// fires the kick of any matching record.
	dialer.clock.Advance(time.Second / 2)

	waitFor(t, func() bool {
		st := dialer.State(fpKick)
		return st.Phase == PhaseBackoff && st.NextDial.After(kickState.NextDial)
	})
	if got := dialer.State(fpOther); got.Phase != PhaseBackoff || !got.NextDial.Equal(otherState.NextDial) {
		t.Fatalf("peer with another relay = %+v, want its original backoff at %v", got, otherState.NextDial)
	}
	if got := dialer.State(fpAcceptor); got.Phase != PhaseWaiting {
		t.Fatalf("acceptor peer = %+v, want still waiting", got)
	}
}

func TestKickRelayLeavesDialerNotInBackoff(t *testing.T) {
	fp := linktest.NewFakePeers(t).Fingerprint()
	dialer := newAcceptTestLink(t, "b", nil)
	dialer.peers.Add(fp, pairing.RoleDialer, "a", unreachableAddr, relayCandidateFor(t, roundRelayOne, fp))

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
	var dials atomic.Int32
	second := make(chan struct{}, 1)
	dialer.onDial = func(string) {
		if dials.Add(1) >= 2 {
			select {
			case second <- struct{}{}:
			default:
			}
		}
	}
	dialer.Start()

	select {
	case <-started:
	case <-time.After(eventTimeout):
		t.Fatal("the dial round never started")
	}
	// The peer is dialing, not in backoff, so KickRelay does not select it.
	dialer.KickRelay(roundRelayOne)
	close(release)

	waitBackoff(t, dialer.Link, fp, dialer.clock, time.Second)
	dialer.clock.Advance(time.Second / 2)
	select {
	case <-second:
		t.Fatal("a peer that was not in backoff was kicked")
	case <-time.After(200 * time.Millisecond):
	}
}

func TestKickRelaySkipsPeerThatLeftBackoff(t *testing.T) {
	fp := linktest.NewFakePeers(t).Fingerprint()
	dialer := newAcceptTestLink(t, "b", nil)
	dialer.peers.Add(fp, pairing.RoleDialer, "a", unreachableAddr, relayCandidateFor(t, roundRelayOne, fp))

	dialer.Start()

	waitBackoff(t, dialer.Link, fp, dialer.clock, time.Second)
	// Any dial after this point starts a round the relay kick caused: the wait
	// is published only after the first round finished.
	second := make(chan struct{}, 1)
	dialer.onDial = func(string) {
		select {
		case second <- struct{}{}:
		default:
		}
	}
	// A non-zero offset keeps the kick pending past the phase change below; a
	// zero offset runs its timer in another goroutine at once.
	SetTestKnobs(dialer.Link, TestKnobs{Offset: halfOffset})
	dialer.KickRelay(roundRelayOne)

	// Simulate the peer starting a round before the kick's offset elapses.
	dialer.mu.Lock()
	dialer.records[fp].phase = PhaseDialing
	dialer.mu.Unlock()

	dialer.clock.Advance(time.Second / 2)
	select {
	case <-second:
		t.Fatal("a peer that left backoff was kicked")
	case <-time.After(200 * time.Millisecond):
	}
}

// TestKickRelayEndsBackoffAtItsOffset checks that the kick waits an offset from
// the replaceable source, below half of link.reconnect_min, before it ends the
// backoff.
func TestKickRelayEndsBackoffAtItsOffset(t *testing.T) {
	fp := linktest.NewFakePeers(t).Fingerprint()
	dialer := newAcceptTestLink(t, "b", nil)
	dialer.peers.Add(fp, pairing.RoleDialer, "a", unreachableAddr, relayCandidateFor(t, roundRelayOne, fp))
	dialer.Start()
	waitBackoff(t, dialer.Link, fp, dialer.clock, time.Second)

	dials := make(chan struct{}, 8)
	dialer.onDial = func(string) {
		select {
		case dials <- struct{}{}:
		default:
		}
	}
	// halfOffset halves the bound, so the kick waits link.reconnect_min/4.
	SetTestKnobs(dialer.Link, TestKnobs{Offset: halfOffset})
	dialer.KickRelay(roundRelayOne)

	dialer.clock.Advance(time.Second/4 - time.Millisecond)
	select {
	case <-dials:
		t.Fatal("the backoff ended before the kick's offset")
	case <-time.After(200 * time.Millisecond):
	}
	dialer.clock.Advance(time.Millisecond)
	select {
	case <-dials:
	case <-time.After(eventTimeout):
		t.Fatal("the backoff did not end at the kick's offset")
	}
}

// TestKickRelaySkipsAReplacedRecord checks that the kick acts only on the record
// it selected: a record recreated for the same peer before the offset elapses
// keeps its backoff.
func TestKickRelaySkipsAReplacedRecord(t *testing.T) {
	fp := linktest.NewFakePeers(t).Fingerprint()
	dialer := newAcceptTestLink(t, "b", nil)
	dialer.peers.Add(fp, pairing.RoleDialer, "a", unreachableAddr, relayCandidateFor(t, roundRelayOne, fp))
	dialer.Start()
	waitBackoff(t, dialer.Link, fp, dialer.clock, time.Second)

	SetTestKnobs(dialer.Link, TestKnobs{Offset: halfOffset})
	dialer.KickRelay(roundRelayOne)

	// Replace the record with a new one in backoff before the offset elapses.
	dialer.Drop(fp)
	dialer.mu.Lock()
	rec := dialer.ensureRecord(fp, pairing.RoleDialer, PhaseBackoff)
	dialer.mu.Unlock()

	// A timer at the same deadline is registered after the kick timer, so its
	// firing means the kick callback has run.
	fired := make(chan struct{})
	dialer.clock.AfterFunc(time.Second/4, func() { close(fired) })
	dialer.clock.Advance(time.Second / 4)
	select {
	case <-fired:
	case <-time.After(eventTimeout):
		t.Fatal("the kick timer never fired")
	}
	select {
	case <-rec.kick:
		t.Fatal("a record that replaced the armed one was kicked")
	default:
	}
}

// TestKickRelayKicksTheSameRecordBackInBackoff checks that a record that ran a
// whole round and published a new backoff between the kick and its offset is
// still kicked: the timer acts on the record, not on the wait it was in when
// the kick was armed.
func TestKickRelayKicksTheSameRecordBackInBackoff(t *testing.T) {
	fp := linktest.NewFakePeers(t).Fingerprint()
	dialer := newAcceptTestLink(t, "b", nil)
	dialer.peers.Add(fp, pairing.RoleDialer, "a", unreachableAddr, relayCandidateFor(t, roundRelayOne, fp))
	dialer.Start()
	st := waitBackoff(t, dialer.Link, fp, dialer.clock, time.Second)

	// halfOffset makes the kick wait link.reconnect_min/4.
	SetTestKnobs(dialer.Link, TestKnobs{Offset: halfOffset})
	dialer.KickRelay(roundRelayOne)

	var dials atomic.Int32
	dialer.onDial = func(string) { dials.Add(1) }
	// End the wait the record is in now and let it run a round: the failed dial
	// publishes a new backoff, later than the one the kick saw.
	dialer.Kick(fp)
	waitFor(t, func() bool {
		next := dialer.State(fp)
		return dials.Load() >= 1 && next.Phase == PhaseBackoff && next.NextDial.After(st.NextDial)
	})

	// The kick's offset is far below the new backoff, so only the kick ends it.
	dialer.clock.Advance(time.Second / 4)
	waitFor(t, func() bool { return dials.Load() >= 2 })
}

// TestKickRelayActsOnTheRecordItSelected checks that the kick is armed on the
// record KickRelay selected: a record that replaces it for the same peer before
// the offset is armed keeps its backoff.
func TestKickRelayActsOnTheRecordItSelected(t *testing.T) {
	fp := linktest.NewFakePeers(t).Fingerprint()
	dialer := newAcceptTestLink(t, "b", nil)
	dialer.peers.Add(fp, pairing.RoleDialer, "a", unreachableAddr, relayCandidateFor(t, roundRelayOne, fp))
	dialer.Start()
	waitBackoff(t, dialer.Link, fp, dialer.clock, time.Second)

	// Hold the offset draw to replace the record between the selection and the
	// arming.
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	SetTestKnobs(dialer.Link, TestKnobs{Offset: func(bound time.Duration) time.Duration {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
		return bound / 2
	}})
	kicked := make(chan struct{})
	go func() {
		dialer.KickRelay(roundRelayOne)
		close(kicked)
	}()
	select {
	case <-entered:
	case <-time.After(eventTimeout):
		t.Fatal("KickRelay did not draw its offset")
	}

	dialer.Drop(fp)
	dialer.mu.Lock()
	rec := dialer.ensureRecord(fp, pairing.RoleDialer, PhaseBackoff)
	dialer.mu.Unlock()
	close(release)
	select {
	case <-kicked:
	case <-time.After(eventTimeout):
		t.Fatal("KickRelay did not return")
	}

	// A timer at the same deadline is registered after the kick timer, so its
	// firing means the kick callback has run.
	fired := make(chan struct{})
	dialer.clock.AfterFunc(time.Second/4, func() { close(fired) })
	dialer.clock.Advance(time.Second / 4)
	select {
	case <-fired:
	case <-time.After(eventTimeout):
		t.Fatal("the kick timer never fired")
	}
	select {
	case <-rec.kick:
		t.Fatal("a record that replaced the selected one was kicked")
	default:
	}
}

func TestKickRelayAfterCloseDoesNothing(t *testing.T) {
	fp := linktest.NewFakePeers(t).Fingerprint()
	dialer := newAcceptTestLink(t, "b", nil)
	dialer.peers.Add(fp, pairing.RoleDialer, "a", unreachableAddr, relayCandidateFor(t, roundRelayOne, fp))
	dialer.Start()

	waitBackoff(t, dialer.Link, fp, dialer.clock, time.Second)
	// A non-zero offset keeps the timer pending until after Close; a zero offset
	// would run it before Close.
	SetTestKnobs(dialer.Link, TestKnobs{Offset: halfOffset})
	dialer.KickRelay(roundRelayOne)
	dialer.Close()

	// The timer armed before Close fires after it; it must do nothing.
	dialer.clock.Advance(time.Second / 2)
	dialer.KickRelay(roundRelayOne)
}
