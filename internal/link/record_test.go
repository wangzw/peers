package link

import (
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/testkit/linktest"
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
	cB := newRecordConn(t, backoff, pairing.RoleDialer)
	dB, ok := h.l.install(backoff, pairing.RoleDialer, cB, []byte("b"), h.l.dropGeneration(backoff))
	if !ok {
		t.Fatal("install backoff returned false")
	}
	<-dB
	cB.closeAsync(FailConnectionLost)
	cB.markStateDone()
	h.l.teardown(cB)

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
