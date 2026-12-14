package transfer

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// reportSink collects reports in the order OnEvent receives them.
type reportSink struct {
	mu       sync.Mutex
	list     []Event
	done     chan struct{}
	doneOnce sync.Once
	ch       chan Event
	want     int
}

func newReportSink(want int) *reportSink {
	return &reportSink{done: make(chan struct{}), ch: make(chan Event, 64), want: want}
}

func (s *reportSink) onEvent(ev Event) {
	s.mu.Lock()
	s.list = append(s.list, ev)
	n := len(s.list)
	s.mu.Unlock()
	select {
	case s.ch <- ev:
	default:
	}
	if n >= s.want {
		s.doneOnce.Do(func() { close(s.done) })
	}
}

// next returns the next report or fails the test after a timeout.
func (s *reportSink) next(t *testing.T) Event {
	t.Helper()
	select {
	case ev := <-s.ch:
		return ev
	case <-time.After(3 * time.Second):
		t.Fatal("report did not arrive")
		return Event{}
	}
}

func (s *reportSink) events() []Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Event(nil), s.list...)
}

func newTestEngine(onEvent func(Event)) *Engine {
	e := NewEngine(EngineConfig{OnEvent: onEvent})
	return e
}

func TestTransitionsReportInOrder(t *testing.T) {
	sink := newReportSink(2)
	e := newTestEngine(sink.onEvent)
	defer e.Close()

	e.mu.Lock()
	ent := &entry{offerID: "11111111-1111-4111-8111-111111111111", peer: "a@b", incoming: true, size: 3}
	e.addLocked(ent)
	e.transitionLocked(ent, StateOffered, KindOffered)
	e.transitionLocked(ent, StateCompleted, KindReceived)
	e.mu.Unlock()

	select {
	case <-sink.done:
	case <-time.After(2 * time.Second):
		t.Fatal("reports did not arrive")
	}

	got := sink.events()
	if len(got) != 2 {
		t.Fatalf("got %d reports, want 2", len(got))
	}
	if got[0].Kind != KindOffered || got[0].Transfer.State != StateOffered {
		t.Errorf("first report = %v/%v, want offered/offered", got[0].Kind, got[0].Transfer.State)
	}
	if got[1].Kind != KindReceived || got[1].Transfer.State != StateCompleted {
		t.Errorf("second report = %v/%v, want received/completed", got[1].Kind, got[1].Transfer.State)
	}
}

func TestNoReportForHashingOrTransferring(t *testing.T) {
	sink := newReportSink(1)
	e := newTestEngine(sink.onEvent)
	defer e.Close()

	e.mu.Lock()
	ent := &entry{offerID: "22222222-2222-4222-8222-222222222222", size: 1}
	e.addLocked(ent)
	e.transitionLocked(ent, StateHashing, 0)
	e.transitionLocked(ent, StateTransferring, 0)
	e.transitionLocked(ent, StateAccepted, KindAccepted)
	e.mu.Unlock()

	select {
	case <-sink.done:
	case <-time.After(2 * time.Second):
		t.Fatal("report did not arrive")
	}
	got := sink.events()
	if len(got) != 1 || got[0].Kind != KindAccepted {
		t.Fatalf("got %v, want one accepted report", got)
	}
}

func TestReentrantReportDoesNotDeadlock(t *testing.T) {
	e := NewEngine(EngineConfig{})
	e.cfg.OnEvent = func(Event) {
		// A report handler that calls back into the engine must not deadlock.
		_ = e.Transfers()
		_ = e.lookup("nope")
	}

	done := make(chan struct{})
	go func() {
		e.mu.Lock()
		ent := &entry{offerID: "33333333-3333-4333-8333-333333333333", size: 1}
		e.addLocked(ent)
		e.transitionLocked(ent, StateOffered, KindOffered)
		e.mu.Unlock()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("transition deadlocked")
	}
	e.Close()
}

func TestTransfersNewestFirst(t *testing.T) {
	e := newTestEngine(nil)
	defer e.Close()

	e.mu.Lock()
	for i, id := range []string{
		"44444444-4444-4444-8444-444444444444",
		"55555555-5555-4555-8555-555555555555",
		"66666666-6666-4666-8666-666666666666",
	} {
		ent := &entry{offerID: id, incoming: i%2 == 1, size: int64(i)}
		e.addLocked(ent)
	}
	e.mu.Unlock()

	list := e.Transfers()
	if len(list.Outgoing) != 2 || len(list.Incoming) != 1 {
		t.Fatalf("got outgoing=%d incoming=%d, want 2 and 1", len(list.Outgoing), len(list.Incoming))
	}
	// The last added outgoing entry is the newest.
	if list.Outgoing[0].OfferID != "66666666-6666-4666-8666-666666666666" {
		t.Errorf("newest outgoing = %s, want the last added", list.Outgoing[0].OfferID)
	}
}

func TestCloseDropsLaterReports(t *testing.T) {
	sink := newReportSink(1)
	e := newTestEngine(sink.onEvent)
	e.mu.Lock()
	ent := &entry{offerID: "77777777-7777-4777-8777-777777777777", size: 1}
	e.addLocked(ent)
	e.transitionLocked(ent, StateOffered, KindOffered)
	e.mu.Unlock()

	select {
	case <-sink.done:
	case <-time.After(2 * time.Second):
		t.Fatal("report did not arrive")
	}
	e.Close()

	e.mu.Lock()
	e.transitionLocked(ent, StateFailed, KindFailed)
	e.mu.Unlock()

	if got := len(sink.events()); got != 1 {
		t.Errorf("got %d reports after close, want 1", got)
	}
}

func TestCloseIdempotent(t *testing.T) {
	e := newTestEngine(nil)
	e.Close()
	e.Close()
}

func TestRandomUUIDCanonical(t *testing.T) {
	seen := make(map[string]bool)
	for i := 0; i < 100; i++ {
		id := randomUUID()
		if !ValidOfferID(id) {
			t.Fatalf("randomUUID() = %q, not a canonical lowercase UUID", id)
		}
		if id[14] != '4' {
			t.Errorf("uuid %q is not version 4", id)
		}
		if seen[id] {
			t.Fatalf("duplicate uuid %q", id)
		}
		seen[id] = true
	}
}

func TestSourceReleasedAtClose(t *testing.T) {
	sink := newReportSink(1)
	local := &fakeLocal{}
	e := newSendEngine(local, "a", sink)

	path := writeFile(t, 4)
	offer, err := e.SendFile(context.Background(), "bob@hostB", path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	sink.next(t)

	e.mu.Lock()
	src := e.entries[offer.OfferID].source
	e.mu.Unlock()
	if src == nil {
		t.Fatal("the source was dropped before Close")
	}
	e.Close()
	if err := src.f.Close(); !errors.Is(err, os.ErrClosed) {
		t.Errorf("source descriptor is still open after Close: %v", err)
	}
}

func TestCloseCancelsEngineContext(t *testing.T) {
	e := newTestEngine(nil)
	e.Close()
	if e.ctx.Err() == nil {
		t.Error("Close did not cancel the engine's context")
	}
}

func TestCloseWaitsQueuedReports(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var count int32
	e := NewEngine(EngineConfig{OnEvent: func(Event) {
		if atomic.AddInt32(&count, 1) == 1 {
			close(entered)
			<-release
		}
	}})

	e.mu.Lock()
	ent := &entry{offerID: "abcdefab-0000-4000-8000-000000000090", size: 1}
	e.addLocked(ent)
	e.transitionLocked(ent, StateOffered, KindOffered)
	e.transitionLocked(ent, StateCompleted, KindReceived)
	e.mu.Unlock()

	<-entered
	closeDone := make(chan struct{})
	go func() { e.Close(); close(closeDone) }()
	select {
	case <-closeDone:
		t.Fatal("Close returned while a report was blocked")
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	select {
	case <-closeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not return")
	}
	if got := atomic.LoadInt32(&count); got != 2 {
		t.Errorf("delivered %d reports, want the two queued ones before Close returned", got)
	}
	time.Sleep(50 * time.Millisecond)
	if got := atomic.LoadInt32(&count); got != 2 {
		t.Errorf("a report arrived after Close returned (%d)", got)
	}
}

func TestCloseWaitsSendOffer(t *testing.T) {
	local := &fakeLocal{}
	entered := make(chan struct{})
	release := make(chan struct{})
	local.setSend(func(req *localpb.SendRequest) error {
		if req.GetFile().GetOffer() != nil {
			close(entered)
			<-release
		}
		return nil
	})
	e := NewEngine(EngineConfig{
		Local:   func() (localpb.LocalClient, string, bool) { return local, "a", true },
		OnEvent: func(Event) {},
	})
	path := writeFile(t, 8)
	if _, err := e.SendFile(context.Background(), "bob@hostB", path, Options{}); err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	<-entered
	closeDone := make(chan struct{})
	go func() { e.Close(); close(closeDone) }()
	select {
	case <-closeDone:
		t.Fatal("Close returned before the in-flight send finished")
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	select {
	case <-closeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not return")
	}
}

func TestSendFileAndCloseRace(t *testing.T) {
	local := &fakeLocal{}
	e := NewEngine(EngineConfig{
		Local:   func() (localpb.LocalClient, string, bool) { return local, "a", true },
		OnEvent: func(Event) {},
	})
	paths := make([]string, 8)
	for i := range paths {
		paths[i] = writeFile(t, 8)
	}
	var wg sync.WaitGroup
	for _, p := range paths {
		wg.Add(1)
		go func(path string) {
			defer wg.Done()
			_, _ = e.SendFile(context.Background(), "bob@hostB", path, Options{})
		}(p)
	}
	e.Close()
	wg.Wait()
}

func TestContentMsgDroppedWhenTheTransferEnds(t *testing.T) {
	clock := newFakeClock()
	dir := filepath.Join(t.TempDir(), "inbox")
	aPolicy := policyAt("", 30*time.Minute, 5*time.Minute)
	bPolicy := policyAt(dir, 30*time.Minute, 5*time.Minute)
	aSink := newReportSink(4)
	bSink := newReportSink(2)
	aLocal := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) { return aPolicy, nil }}
	bLocal := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) { return bPolicy, nil }}
	aEng := NewEngine(EngineConfig{Local: func() (localpb.LocalClient, string, bool) { return aLocal, "a", true }, clock: clock, OnEvent: aSink.onEvent})
	bEng := NewEngine(EngineConfig{Local: func() (localpb.LocalClient, string, bool) { return bLocal, "b", true }, AcceptOffers: true, clock: clock, OnEvent: bSink.onEvent})
	t.Cleanup(aEng.Close)
	t.Cleanup(bEng.Close)
	const bAddr = "bob [bb]@" + testFingerprint
	aLocal.setSend(routeFunc(bEng, bAddr, true))
	bLocal.setSend(routeFunc(aEng, "alice@"+testFingerprint, true))

	path := writeFile(t, 32)
	offer, err := aEng.SendFile(context.Background(), bAddr, path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	aSink.next(t) // offer_sent
	bSink.next(t) // offered
	if _, err := bEng.AcceptFile(context.Background(), offer.OfferID); err != nil {
		t.Fatalf("AcceptFile: %v", err)
	}
	aSink.next(t) // accepted
	aSink.next(t) // completed
	bSink.next(t) // received

	aEng.mu.Lock()
	contentMsg := aEng.entries[offer.OfferID].contentMsg
	aEng.mu.Unlock()
	if contentMsg != nil {
		t.Error("the completed transfer still holds its inline content")
	}
}
