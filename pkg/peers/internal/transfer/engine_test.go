package transfer

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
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

// awaitPause waits for the test Broker to report the forwarded-record count a
// paused channel transfer stopped at.
func awaitPause(t *testing.T, paused <-chan int) int {
	t.Helper()
	select {
	case n := <-paused:
		return n
	case <-time.After(5 * time.Second):
		t.Fatal("the channel transfer did not reach a pause")
		return 0
	}
}

// awaitBytes waits until the engine's one transfer in the chosen direction
// reports want bytes.
func awaitBytes(t *testing.T, e *Engine, outgoing bool, want int64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		got := int64(-1)
		list := e.Transfers()
		from := list.Incoming
		if outgoing {
			from = list.Outgoing
		}
		if len(from) == 1 {
			got = from[0].Bytes
		}
		if got == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("bytes = %d, want %d (outgoing=%v)", got, want, outgoing)
		}
		time.Sleep(time.Millisecond)
	}
}

// TestTransfersReportChannelProgressMidway checks that a channel transfer that
// is underway reports the bytes each side verified: the receiver's verified
// offset and the sender's acknowledged offset, not zero until it ends.
func TestTransfersReportChannelProgressMidway(t *testing.T) {
	clock := newFakeClock()
	armed := &armingClock{fakeClock: clock, armed: make(chan time.Duration, 128)}
	paused := make(chan int, 2)
	proceed := make(chan struct{}, 2)
	stop := make(chan struct{})
	t.Cleanup(func() { close(stop) })
	gate := func(agent string, n int) {
		// Only the sender's direction is paused, and only after the first and
		// the third Data record; the receiver's Acks must keep flowing.
		if agent != "a" || (n != 2 && n != 4) {
			return
		}
		paused <- n
		select {
		case <-proceed:
		case <-stop:
		}
	}
	p := newChannelPair(t, armed, newScriptedSplice(&spliceOptions{gate: gate}))
	_, _, content := p.startChannelTransfer(t)

	// Start and one Data record reached the receiver, which verified the first
	// block and armed its Ack timer.
	if got := awaitPause(t, paused); got != 2 {
		t.Fatalf("the transfer paused after %d forwarded records, want 2", got)
	}
	awaitBytes(t, p.bEng, false, BlockSize)
	awaitArmed(t, armed, ackInterval)
	// One Ack interval moves the sender's acknowledged offset up to the
	// receiver's verified offset.
	armed.advance(ackInterval)
	awaitBytes(t, p.aEng, true, BlockSize)

	// Two more blocks reach the receiver, and a second Ack moves the sender; both
	// sides' counts rise.
	proceed <- struct{}{}
	if got := awaitPause(t, paused); got != 4 {
		t.Fatalf("the transfer paused after %d forwarded records, want 4", got)
	}
	awaitBytes(t, p.bEng, false, 3*BlockSize)
	awaitArmed(t, armed, ackInterval)
	armed.advance(ackInterval)
	awaitBytes(t, p.aEng, true, 3*BlockSize)

	proceed <- struct{}{}
	p.awaitBoth(t)

	want := int64(len(content))
	if incoming := p.bEng.Transfers().Incoming; len(incoming) != 1 || incoming[0].Bytes != want {
		t.Fatalf("incoming = %+v, want one completed transfer with %d bytes", incoming, want)
	}
	if outgoing := p.aEng.Transfers().Outgoing; len(outgoing) != 1 || outgoing[0].Bytes != want {
		t.Fatalf("outgoing = %+v, want one completed transfer with %d bytes", outgoing, want)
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

func TestCloseDropsQueuedReports(t *testing.T) {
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
	// Wait until closing has begun, so the queued report can only be dropped.
	deadline := time.Now().Add(2 * time.Second)
	for {
		e.mu.Lock()
		closing := e.closed
		e.mu.Unlock()
		if closing {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("Close did not begin")
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case <-closeDone:
		t.Fatal("Close returned while a report was blocked")
	default:
	}
	close(release)
	select {
	case <-closeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not return")
	}
	// The report in flight when closing began finishes; the one still queued is
	// dropped, so nothing reaches the program after it.
	if got := atomic.LoadInt32(&count); got != 1 {
		t.Errorf("delivered %d reports, want only the one in flight at the close", got)
	}
	time.Sleep(50 * time.Millisecond)
	if got := atomic.LoadInt32(&count); got != 1 {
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

func TestCloseDuringContentFailureFreesThePart(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "inbox")
	e, _, sink := newAcceptedReceiver(t, dir)
	defer e.Close()
	offerID, _, _ := acceptIncoming(t, e)
	sink.next(t) // offered

	entered := make(chan struct{})
	release := make(chan struct{})
	old := beforeContentFail
	beforeContentFail = func() {
		close(entered)
		<-release
	}
	defer func() { beforeContentFail = old }()

	wrong := make([]byte, 32)
	bad := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Content{Content: &localpb.FileContent{Token: wrong, Raw: []byte("x")}}}
	done := make(chan struct{})
	go func() {
		if after := e.Dispatch(&localpb.Delivery{File: bad, SenderUniqueAddress: "alice@" + testFingerprint}); after != nil {
			after()
		}
		close(done)
	}()
	<-entered

	// Closing begins while the failure is held: the failure then ends the
	// transfer and must free the part file itself, because Close classifies the
	// entry only after the deliveries drain.
	e.MarkClosing()
	close(release)
	<-done
	e.Close()

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("reading the receiving directory: %v", err)
	}
	for _, ent := range entries {
		if strings.HasPrefix(ent.Name(), partPrefix) {
			t.Errorf("part file %q left after a failure during Close", ent.Name())
		}
	}
}

func TestClosePublicationResultSharesTheBound(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "inbox")
	e, local, sink := newAcceptedReceiver(t, dir)
	offerID, token, _ := acceptIncoming(t, e)
	sink.next(t) // offered

	entered := make(chan struct{})
	release := make(chan struct{})
	old := beforePartFinish
	beforePartFinish = func() {
		close(entered)
		<-release
	}
	defer func() { beforePartFinish = old }()

	sendStarted := make(chan struct{})
	sendDone := make(chan struct{})
	var once sync.Once
	local.setSendCtx(func(ctx context.Context, req *localpb.SendRequest) error {
		if req.GetFile().GetResult() != nil {
			once.Do(func() { close(sendStarted) })
			<-ctx.Done()
			close(sendDone)
			return ctx.Err()
		}
		return nil
	})

	content := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Content{Content: &localpb.FileContent{Token: token, Raw: []byte("hello")}}}
	delivered := make(chan struct{})
	go func() {
		if after := e.Dispatch(&localpb.Delivery{File: content, SenderUniqueAddress: "alice@" + testFingerprint}); after != nil {
			after()
		}
		close(delivered)
	}()
	<-entered

	closed := make(chan struct{})
	go func() { e.Close(); close(closed) }()
	var deadline time.Time
	poll := time.Now().Add(2 * time.Second)
	for deadline.IsZero() {
		e.mu.Lock()
		if e.closeCtx != nil {
			deadline, _ = e.closeCtx.Deadline()
		}
		e.mu.Unlock()
		if time.Now().After(poll) {
			t.Fatal("Close did not start its bound")
		}
		time.Sleep(time.Millisecond)
	}
	time.Sleep(time.Second)
	close(release)
	select {
	case <-sendStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("the completed result was not sent")
	}
	select {
	case <-sendDone:
	case <-time.After(4 * time.Second):
		t.Fatal("the completed result outlived every bound")
	}
	if done := time.Now(); done.After(deadline.Add(300 * time.Millisecond)) {
		t.Errorf("the completed result ended %v after the closing bound", done.Sub(deadline))
	}
	<-closed
	<-delivered
}

func TestCloseSendsReceiverGoneAndCancelled(t *testing.T) {
	aSink := newReportSink(16)
	bSink := newReportSink(16)
	dir := filepath.Join(t.TempDir(), "inbox")
	aLocal := &fakeLocal{}
	bLocal := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return receivePolicy(dir), nil
	}}
	aEng := NewEngine(EngineConfig{Local: func() (localpb.LocalClient, string, bool) { return aLocal, "a", true }, OnEvent: aSink.onEvent})
	bEng := NewEngine(EngineConfig{Local: func() (localpb.LocalClient, string, bool) { return bLocal, "b", true }, AcceptOffers: true, OnEvent: bSink.onEvent})
	defer aEng.Close()
	const bAddr = "bob [bb]@" + testFingerprint
	route := routeFunc(bEng, bAddr, true)
	aLocal.setSend(func(req *localpb.SendRequest) error {
		if req.GetFile().GetContent() != nil {
			// Hold the content back, so the accepted transfer stays in progress.
			return nil
		}
		return route(req)
	})
	bLocal.setSend(routeFunc(aEng, "alice@"+testFingerprint, true))

	pending, err := aEng.SendFile(context.Background(), bAddr, writeFile(t, 8), Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	inProgress, err := aEng.SendFile(context.Background(), bAddr, writeFile(t, 8), Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	for i := 0; i < 2; i++ {
		if ev := aSink.next(t); ev.Kind != KindOfferSent {
			t.Fatalf("sender report = %v, want offer_sent", ev.Kind)
		}
		if ev := bSink.next(t); ev.Kind != KindOffered {
			t.Fatalf("receiver report = %v, want offered", ev.Kind)
		}
	}
	if _, err := bEng.AcceptFile(context.Background(), inProgress.OfferID); err != nil {
		t.Fatalf("AcceptFile: %v", err)
	}
	if ev := aSink.next(t); ev.Kind != KindAccepted {
		t.Fatalf("sender report = %v, want accepted", ev.Kind)
	}

	start := time.Now()
	bEng.Close()
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Errorf("Close took %v, want at most 2 seconds", elapsed)
	}

	states := make(map[string]Transfer)
	for _, tr := range aEng.Transfers().Outgoing {
		states[tr.OfferID] = tr
	}
	if tr, ok := states[pending.OfferID]; !ok || tr.State != StateDeclined || tr.Reason != "receiver_gone" {
		t.Errorf("pending offer = %+v, want declined with receiver_gone", tr)
	}
	if tr, ok := states[inProgress.OfferID]; !ok || tr.State != StateCancelled {
		t.Errorf("in-progress transfer = %+v, want cancelled", tr)
	}
}

func TestCloseDuringPublicationSendsCompleted(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "inbox")
	e, local, sink := newAcceptedReceiver(t, dir)
	offerID, token, _ := acceptIncoming(t, e)
	sink.next(t) // offered

	entered := make(chan struct{})
	release := make(chan struct{})
	old := beforePartFinish
	beforePartFinish = func() {
		close(entered)
		<-release
	}
	defer func() { beforePartFinish = old }()

	content := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Content{Content: &localpb.FileContent{Token: token, Raw: []byte("hello")}}}
	delivered := make(chan struct{})
	go func() {
		if after := e.Dispatch(&localpb.Delivery{File: content, SenderUniqueAddress: "alice@" + testFingerprint}); after != nil {
			after()
		}
		close(delivered)
	}()
	<-entered

	closed := make(chan struct{})
	go func() { e.Close(); close(closed) }()
	select {
	case <-closed:
		t.Fatal("Close returned before the publication finished")
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	select {
	case <-closed:
	case <-time.After(3 * time.Second):
		t.Fatal("Close did not return after the publication finished")
	}
	<-delivered

	var result *localpb.FileResult
	for _, req := range local.recordedSends() {
		if r := req.GetFile().GetResult(); r != nil {
			result = r
			if r.GetOutcome() == "cancelled" {
				t.Errorf("Close sent a cancelled result for a publishing transfer")
			}
		}
	}
	if result == nil || result.GetOutcome() != "completed" {
		t.Fatalf("result = %+v, want completed", result)
	}
	for _, ev := range sink.events() {
		if ev.Kind == KindReceived {
			t.Errorf("a received report was delivered after Close")
		}
	}
}

func TestCloseDoesNotWaitForASlowSend(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "inbox")
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return receivePolicy(dir), nil
	}}
	sink := newReportSink(1)
	e := newReceiveEngine(t, local, sink, true)
	offerID := "abcdefab-0000-4000-8000-000000000001"
	if after := e.Dispatch(offerDelivery(makeOffer(offerID, 5, deliveryInline), true)); after != nil {
		after()
	}
	sink.next(t) // offered

	local.setSendCtx(func(ctx context.Context, _ *localpb.SendRequest) error {
		<-ctx.Done()
		return ctx.Err()
	})
	start := time.Now()
	e.Close()
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Errorf("Close waited %v on a slow send, want the close bound to end it", elapsed)
	}
}

// twoPendingOffers admits two offers into a fresh receiver engine.
func twoPendingOffers(t *testing.T) (*Engine, *fakeLocal) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "inbox")
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return receivePolicy(dir), nil
	}}
	e := newReceiveEngine(t, local, newReportSink(2), true)
	for _, id := range []string{"abcdefab-0000-4000-8000-000000000011", "abcdefab-0000-4000-8000-000000000012"} {
		if after := e.Dispatch(offerDelivery(makeOffer(id, 5, deliveryInline), true)); after != nil {
			after()
		}
	}
	return e, local
}

func TestCloseSendsMessagesConcurrently(t *testing.T) {
	e, local := twoPendingOffers(t)
	var first sync.Once
	secondDone := make(chan struct{})
	local.setSendCtx(func(ctx context.Context, _ *localpb.SendRequest) error {
		block := false
		first.Do(func() { block = true })
		if block {
			<-ctx.Done()
			return ctx.Err()
		}
		close(secondDone)
		return nil
	})
	start := time.Now()
	closed := make(chan struct{})
	go func() { e.Close(); close(closed) }()
	select {
	case <-secondDone:
	case <-time.After(time.Second):
		t.Fatal("the second closing message waited for the blocked first one")
	}
	select {
	case <-closed:
	case <-time.After(4 * time.Second):
		t.Fatal("Close did not return within the bound")
	}
	if elapsed := time.Since(start); elapsed < 1500*time.Millisecond || elapsed > 3*time.Second {
		t.Errorf("Close took %v, want one bound of about two seconds", elapsed)
	}
	if got := len(local.recordedSends()); got != 2 {
		t.Errorf("got %d closing sends, want 2", got)
	}
}

func TestCloseSendsSlowMessagesWithinOneBound(t *testing.T) {
	e, local := twoPendingOffers(t)
	local.setSendCtx(func(ctx context.Context, _ *localpb.SendRequest) error {
		<-ctx.Done()
		return ctx.Err()
	})
	start := time.Now()
	e.Close()
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Errorf("Close took %v for two slow sends, want one bound of about two seconds", elapsed)
	}
}

func TestClosePublicationPastBoundSendsNothing(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "inbox")
	e, local, sink := newAcceptedReceiver(t, dir)
	offerID, token, _ := acceptIncoming(t, e)
	sink.next(t) // offered

	entered := make(chan struct{})
	release := make(chan struct{})
	old := beforePartFinish
	beforePartFinish = func() {
		close(entered)
		<-release
	}
	defer func() { beforePartFinish = old }()

	content := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Content{Content: &localpb.FileContent{Token: token, Raw: []byte("hello")}}}
	delivered := make(chan struct{})
	go func() {
		if after := e.Dispatch(&localpb.Delivery{File: content, SenderUniqueAddress: "alice@" + testFingerprint}); after != nil {
			after()
		}
		close(delivered)
	}()
	<-entered

	e.mu.Lock()
	ent := e.entries[offerID]
	e.mu.Unlock()
	closed := make(chan struct{})
	go func() { e.Close(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(4 * time.Second):
		t.Fatal("Close did not return within the bound")
	}

	close(release)
	<-delivered
	for _, req := range local.recordedSends() {
		if r := req.GetFile().GetResult(); r != nil {
			t.Errorf("Close sent the result %+v after its bound passed", r)
		}
	}
	e.mu.Lock()
	state := ent.state
	e.mu.Unlock()
	if state != StateCompleted {
		t.Errorf("the transfer ended %v, want completed", state)
	}
}

func TestContentMsgDroppedWhenTheTransferEnds(t *testing.T) {
	clock := newFakeClock()
	dir := filepath.Join(t.TempDir(), "inbox")
	aPolicy := policyAt(dir, 30*time.Minute, 5*time.Minute)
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
