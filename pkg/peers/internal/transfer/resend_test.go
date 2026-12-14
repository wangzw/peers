package transfer

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// waitSends waits until local recorded at least n sends.
func waitSends(t *testing.T, local *fakeLocal, n int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for len(local.recordedSends()) < n {
		if time.Now().After(deadline) {
			t.Fatalf("got %d sends, want at least %d", len(local.recordedSends()), n)
		}
		time.Sleep(time.Millisecond)
	}
}

// count returns how many timers the clock holds.
func (c *fakeClock) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.timers)
}

// waitTimers waits until the clock holds at least n timers.
func (c *fakeClock) waitTimers(t *testing.T, n int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for c.count() < n {
		if time.Now().After(deadline) {
			t.Fatalf("the clock holds %d timers, want at least %d", c.count(), n)
		}
		time.Sleep(time.Millisecond)
	}
}

// fileMessageKind names the file message a SendRequest carries.
func fileMessageKind(fm *localpb.FileMessage) string {
	switch {
	case fm.GetOffer() != nil:
		return "offer"
	case fm.GetAccept() != nil:
		return "accept"
	case fm.GetDecline() != nil:
		return "decline"
	case fm.GetContent() != nil:
		return "content"
	case fm.GetResult() != nil:
		return "result"
	}
	return ""
}

// sendsOfKind returns the sends carrying one kind of file message.
func sendsOfKind(local *fakeLocal, kind string) []*localpb.SendRequest {
	var out []*localpb.SendRequest
	for _, req := range local.recordedSends() {
		if fileMessageKind(req.GetFile()) == kind {
			out = append(out, req)
		}
	}
	return out
}

// flakyRoute fails the first n sends of each kind it names, retryably, and hands
// the rest to next.
type flakyRoute struct {
	mu   sync.Mutex
	left map[string]int
	next func(*localpb.SendRequest) error
}

func newFlakyRoute(failures map[string]int, next func(*localpb.SendRequest) error) *flakyRoute {
	left := make(map[string]int, len(failures))
	for k, v := range failures {
		left[k] = v
	}
	return &flakyRoute{left: left, next: next}
}

func (f *flakyRoute) send(req *localpb.SendRequest) error {
	kind := fileMessageKind(req.GetFile())
	f.mu.Lock()
	fail := f.left[kind] > 0
	if fail {
		f.left[kind]--
	}
	f.mu.Unlock()
	if fail {
		return peerstestErrorStatus(codes.Unavailable, localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN, "unknown")
	}
	if f.next != nil {
		return f.next(req)
	}
	return nil
}

func TestResendBackoffDoublesToCap(t *testing.T) {
	clock := newFakeClock()
	local := &fakeLocal{}
	local.setSend(newFlakyRoute(map[string]int{"offer": 1 << 20}, nil).send)
	e := NewEngine(EngineConfig{
		Local:   func() (localpb.LocalClient, string, bool) { return local, "a", true },
		clock:   clock,
		OnEvent: func(Event) {},
	})
	t.Cleanup(e.Close)

	path := writeFile(t, 4)
	start := clock.count()
	if _, err := e.SendFile(context.Background(), "bob@hostB", path, Options{}); err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	waitSends(t, local, 1)
	// The offer's lifetime and its first retry are both armed.
	clock.waitTimers(t, start+2)

	steps := []time.Duration{
		time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second,
		16 * time.Second, 30 * time.Second, 30 * time.Second,
	}
	for i, d := range steps {
		clock.advance(d - time.Millisecond)
		if got := len(sendsOfKind(local, "offer")); got != 1+i {
			t.Fatalf("after %v there were %d offer sends, want %d", d-time.Millisecond, got, 1+i)
		}
		clock.advance(time.Millisecond)
		if got := len(sendsOfKind(local, "offer")); got != 2+i {
			t.Fatalf("after %v there were %d offer sends, want %d", d, got, 2+i)
		}
	}
}

func TestResendStopsAtOfferLifetime(t *testing.T) {
	clock := newFakeClock()
	dir := filepath.Join(t.TempDir(), "inbox")
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return policyAt(dir, time.Minute, 5*time.Minute), nil
	}}
	local.setSend(newFlakyRoute(map[string]int{"offer": 1 << 20}, nil).send)
	sink := newReportSink(1)
	e := NewEngine(EngineConfig{
		Local:   func() (localpb.LocalClient, string, bool) { return local, "a", true },
		clock:   clock,
		OnEvent: sink.onEvent,
	})
	t.Cleanup(e.Close)

	path := writeFile(t, 4)
	if _, err := e.SendFile(context.Background(), "bob@hostB", path, Options{}); err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	waitSends(t, local, 1)
	// The retryable failure leaves the offer out and reports it.
	if ev := sink.next(t); ev.Kind != KindOfferSent {
		t.Fatalf("report = %v, want offer_sent", ev.Kind)
	}
	clock.advance(time.Minute)
	ev := sink.next(t)
	if ev.Kind != KindExpired || ev.Transfer.State != StateExpired {
		t.Fatalf("report = %v/%v, want expired/expired", ev.Kind, ev.Transfer.State)
	}
	before := len(sendsOfKind(local, "offer"))
	clock.advance(10 * time.Minute)
	if got := len(sendsOfKind(local, "offer")); got != before {
		t.Errorf("offer sends rose from %d to %d after the lifetime ended", before, got)
	}
}

// withOfferLifetime replaces an offer's own lifetime.
func withOfferLifetime(fm *localpb.FileMessage, d time.Duration) *localpb.FileMessage {
	fm.GetOffer().ExpiresInMs = uint64(d.Milliseconds())
	return fm
}

func TestAcceptResendsInBackground(t *testing.T) {
	clock := newFakeClock()
	dir := filepath.Join(t.TempDir(), "inbox")
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return policyAt(dir, 30*time.Minute, 5*time.Minute), nil
	}}
	local.setSend(newFlakyRoute(map[string]int{"accept": 1}, nil).send)
	sink := newReportSink(2)
	e := NewEngine(EngineConfig{
		Local:        func() (localpb.LocalClient, string, bool) { return local, "b", true },
		AcceptOffers: true,
		clock:        clock,
		OnEvent:      sink.onEvent,
	})
	t.Cleanup(e.Close)

	offerID := "abcdefab-0000-4000-8000-000000000001"
	if after := e.Dispatch(offerDelivery(withOfferLifetime(makeOfferWithData(offerID, []byte("hello"), deliveryInline), 30*time.Minute), true)); after != nil {
		after()
	}
	sink.next(t) // offered
	if _, err := e.AcceptFile(context.Background(), offerID); err != nil {
		t.Fatalf("AcceptFile: %v", err)
	}
	if got := len(sendsOfKind(local, "accept")); got != 1 {
		t.Fatalf("accept sends = %d, want the first attempt", got)
	}
	clock.advance(time.Second)
	accepts := sendsOfKind(local, "accept")
	if len(accepts) != 2 {
		t.Fatalf("accept sends after the first retry = %d, want 2", len(accepts))
	}
	if accepts[0].GetMessageId() != accepts[1].GetMessageId() {
		t.Errorf("accept resend used message id %q, want the first attempt's %q", accepts[1].GetMessageId(), accepts[0].GetMessageId())
	}
}

func TestNoResendAfterDefiniteRefusal(t *testing.T) {
	clock := newFakeClock()
	local := &fakeLocal{sendFn: func(*localpb.SendRequest) error {
		return peerstestErrorStatus(codes.InvalidArgument, localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "bad offer")
	}}
	sink := newReportSink(1)
	e := NewEngine(EngineConfig{
		Local:   func() (localpb.LocalClient, string, bool) { return local, "a", true },
		clock:   clock,
		OnEvent: sink.onEvent,
	})
	t.Cleanup(e.Close)

	path := writeFile(t, 4)
	if _, err := e.SendFile(context.Background(), "bob@hostB", path, Options{}); err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	sink.next(t) // expired
	clock.advance(time.Minute)
	if got := len(sendsOfKind(local, "offer")); got != 1 {
		t.Errorf("offer sends = %d, want only the refused attempt", got)
	}
}

func TestResendsKeepEachMessagesID(t *testing.T) {
	clock := newFakeClock()
	dir := filepath.Join(t.TempDir(), "inbox")
	aPolicy := policyAt(dir, 30*time.Minute, 5*time.Minute)
	bPolicy := policyAt(dir, 30*time.Minute, 5*time.Minute)
	aSink := newReportSink(16)
	bSink := newReportSink(16)
	aLocal := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) { return aPolicy, nil }}
	bLocal := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) { return bPolicy, nil }}
	aEng := NewEngine(EngineConfig{Local: func() (localpb.LocalClient, string, bool) { return aLocal, "a", true }, clock: clock, OnEvent: aSink.onEvent})
	bEng := NewEngine(EngineConfig{Local: func() (localpb.LocalClient, string, bool) { return bLocal, "b", true }, AcceptOffers: true, clock: clock, OnEvent: bSink.onEvent})
	t.Cleanup(aEng.Close)
	t.Cleanup(bEng.Close)
	const bAddr = "bob [bb]@" + testFingerprint
	aLocal.setSend(newFlakyRoute(map[string]int{"offer": 2, "content": 1}, routeFunc(bEng, bAddr, true)).send)
	bLocal.setSend(newFlakyRoute(map[string]int{"accept": 2, "result": 1}, routeFunc(aEng, "alice@"+testFingerprint, true)).send)

	path := writeFile(t, 16)
	start := clock.count()
	offer, err := aEng.SendFile(context.Background(), bAddr, path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	waitSends(t, aLocal, 1)
	clock.waitTimers(t, start+2)
	clock.advance(time.Second)     // the offer's second attempt
	clock.advance(2 * time.Second) // the offer's third attempt
	if ev := aSink.next(t); ev.Kind != KindOfferSent {
		t.Fatalf("sender report = %v, want offer_sent", ev.Kind)
	}
	if ev := bSink.next(t); ev.Kind != KindOffered {
		t.Fatalf("receiver report = %v, want offered", ev.Kind)
	}

	if _, err := bEng.AcceptFile(context.Background(), offer.OfferID); err != nil {
		t.Fatalf("AcceptFile: %v", err)
	}
	clock.advance(time.Second)     // the accept's second attempt
	clock.advance(2 * time.Second) // the accept's third attempt; the content's first fails
	if ev := aSink.next(t); ev.Kind != KindAccepted {
		t.Fatalf("sender report = %v, want accepted", ev.Kind)
	}
	clock.advance(time.Second) // the content's second attempt; the result's first fails
	clock.advance(time.Second) // the result's second attempt
	if ev := aSink.next(t); ev.Kind != KindCompleted {
		t.Fatalf("sender report = %v, want completed", ev.Kind)
	}

	assertSameID(t, "offer", sendsOfKind(aLocal, "offer"))
	assertSameID(t, "accept", sendsOfKind(bLocal, "accept"))
	assertSameID(t, "content", sendsOfKind(aLocal, "content"))
	assertSameID(t, "result", sendsOfKind(bLocal, "result"))
	ids := map[string]string{}
	for _, kind := range []string{"offer", "accept", "content", "result"} {
		var sends []*localpb.SendRequest
		if kind == "offer" || kind == "content" {
			sends = sendsOfKind(aLocal, kind)
		} else {
			sends = sendsOfKind(bLocal, kind)
		}
		ids[kind] = sends[0].GetMessageId()
	}
	seen := map[string]string{}
	for _, kind := range []string{"offer", "accept", "content", "result"} {
		if other, ok := seen[ids[kind]]; ok {
			t.Errorf("%s and %s share message id %q", kind, other, ids[kind])
		}
		seen[ids[kind]] = kind
	}
}

// assertSameID checks every send of one kind carries one message id.
func assertSameID(t *testing.T, kind string, sends []*localpb.SendRequest) {
	t.Helper()
	if len(sends) < 2 {
		t.Fatalf("%s sends = %d, want at least two", kind, len(sends))
	}
	for _, req := range sends[1:] {
		if req.GetMessageId() != sends[0].GetMessageId() {
			t.Errorf("%s resend used message id %q, want %q", kind, req.GetMessageId(), sends[0].GetMessageId())
		}
	}
}

func TestContentResendStopsAtResumeWindow(t *testing.T) {
	clock := newFakeClock()
	dir := filepath.Join(t.TempDir(), "inbox")
	aLocal := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return policyAt(dir, 30*time.Minute, 5*time.Second), nil
	}}
	aLocal.setSend(newFlakyRoute(map[string]int{"content": 1 << 20}, nil).send)
	sink := newReportSink(4)
	e := NewEngine(EngineConfig{
		Local:   func() (localpb.LocalClient, string, bool) { return aLocal, "a", true },
		clock:   clock,
		OnEvent: sink.onEvent,
	})
	t.Cleanup(e.Close)

	path := writeFile(t, 8)
	offer, err := e.SendFile(context.Background(), "bob@hostB", path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	sink.next(t) // offer_sent
	accept := &localpb.FileMessage{OfferId: offer.OfferID, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: make([]byte, 32)}}}
	if after := e.Dispatch(&localpb.Delivery{File: accept, SenderUniqueAddress: "bob@hostB"}); after != nil {
		after()
	}
	sink.next(t) // accepted
	clock.advance(5 * time.Second)
	ev := sink.next(t)
	if ev.Kind != KindFailed || ev.Transfer.Reason != "connection_lost" {
		t.Fatalf("report = %v/%q, want failed/connection_lost", ev.Kind, ev.Transfer.Reason)
	}
	before := len(sendsOfKind(aLocal, "content"))
	clock.advance(10 * time.Minute)
	if got := len(sendsOfKind(aLocal, "content")); got != before {
		t.Errorf("content sends rose from %d to %d after the resume window", before, got)
	}
}

func TestAutomaticDeclineResends(t *testing.T) {
	clock := newFakeClock()
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return nil, status.Error(codes.Unavailable, "policy runner down")
	}}
	local.setSend(newFlakyRoute(map[string]int{"decline": 1}, nil).send)
	sink := newReportSink(1)
	e := NewEngine(EngineConfig{
		Local:        func() (localpb.LocalClient, string, bool) { return local, "b", true },
		AcceptOffers: true,
		clock:        clock,
		OnEvent:      sink.onEvent,
	})
	t.Cleanup(e.Close)

	offerID := "abcdefab-0000-4000-8000-000000000024"
	fm := withOfferLifetime(makeOffer(offerID, 5, deliveryInline), 30*time.Minute)
	after := e.Dispatch(offerDelivery(fm, true))
	if after == nil {
		t.Fatal("the offer got no decline")
	}
	after()
	if got := len(sendsOfKind(local, "decline")); got != 1 {
		t.Fatalf("decline sends = %d, want the first attempt", got)
	}
	clock.advance(time.Second)
	declines := sendsOfKind(local, "decline")
	if len(declines) != 2 {
		t.Fatalf("decline sends = %d, want the first attempt and one retry", len(declines))
	}
	if declines[0].GetMessageId() != declines[1].GetMessageId() {
		t.Errorf("decline retry used message id %q, want %q", declines[1].GetMessageId(), declines[0].GetMessageId())
	}
	if got := declines[1].GetFile().GetDecline().GetReason(); got != "policy_unavailable" {
		t.Errorf("decline reason = %q, want policy_unavailable", got)
	}
}

func TestDeclineFirstSendPastLifetimeExpires(t *testing.T) {
	clock := newFakeClock()
	dir := filepath.Join(t.TempDir(), "inbox")
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return receivePolicy(dir), nil
	}}
	local.setSend(func(req *localpb.SendRequest) error {
		if req.GetFile().GetDecline() != nil {
			// The offer's lifetime passes while the first decline is in flight.
			clock.advance(10 * time.Second)
			return peerstestErrorStatus(codes.Unavailable, localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN, "unknown")
		}
		return nil
	})
	sink := newReportSink(2)
	e := NewEngine(EngineConfig{
		Local:        func() (localpb.LocalClient, string, bool) { return local, "b", true },
		AcceptOffers: true,
		clock:        clock,
		OnEvent:      sink.onEvent,
	})
	t.Cleanup(e.Close)

	offerID := "abcdefab-0000-4000-8000-000000000026"
	if after := e.Dispatch(offerDelivery(withOfferLifetime(makeOffer(offerID, 5, deliveryInline), 5*time.Second), true)); after != nil {
		after()
	}
	sink.next(t) // offered
	if err := e.DeclineFile(context.Background(), offerID, "no"); err != nil {
		t.Fatalf("DeclineFile: %v", err)
	}
	clock.advance(time.Millisecond)
	ev := sink.next(t)
	if ev.Kind != KindExpired || ev.Transfer.State != StateExpired {
		t.Fatalf("report = %v/%v, want expired/expired after the first send", ev.Kind, ev.Transfer.State)
	}
	if got := e.Transfers().Incoming[0].State; got != StateExpired {
		t.Errorf("state = %v, want expired", got)
	}
}

func TestDeclineResendsInBackground(t *testing.T) {
	clock := newFakeClock()
	dir := filepath.Join(t.TempDir(), "inbox")
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return receivePolicy(dir), nil
	}}
	local.setSend(newFlakyRoute(map[string]int{"decline": 1}, nil).send)
	sink := newReportSink(1)
	e := NewEngine(EngineConfig{
		Local:        func() (localpb.LocalClient, string, bool) { return local, "b", true },
		AcceptOffers: true,
		clock:        clock,
		OnEvent:      sink.onEvent,
	})
	t.Cleanup(e.Close)

	offerID := "abcdefab-0000-4000-8000-000000000021"
	if after := e.Dispatch(offerDelivery(withOfferLifetime(makeOffer(offerID, 5, deliveryInline), 30*time.Minute), true)); after != nil {
		after()
	}
	sink.next(t) // offered
	if err := e.DeclineFile(context.Background(), offerID, "no"); err != nil {
		t.Fatalf("DeclineFile: %v", err)
	}
	if got := e.Transfers().Incoming[0].State; got != StateOffered {
		t.Fatalf("state after a retryable decline = %v, want offered", got)
	}
	clock.advance(time.Second)
	declines := sendsOfKind(local, "decline")
	if len(declines) != 2 {
		t.Fatalf("decline sends = %d, want the first attempt and one retry", len(declines))
	}
	if declines[0].GetMessageId() != declines[1].GetMessageId() {
		t.Errorf("decline retry used message id %q, want %q", declines[1].GetMessageId(), declines[0].GetMessageId())
	}
	if got := e.Transfers().Incoming[0].State; got != StateDeclined {
		t.Errorf("state = %v, want declined once the decline arrived", got)
	}
}

func TestDeclineResendEndsExpired(t *testing.T) {
	clock := newFakeClock()
	dir := filepath.Join(t.TempDir(), "inbox")
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return receivePolicy(dir), nil
	}}
	local.setSend(newFlakyRoute(map[string]int{"decline": 1 << 20}, nil).send)
	sink := newReportSink(2)
	e := NewEngine(EngineConfig{
		Local:        func() (localpb.LocalClient, string, bool) { return local, "b", true },
		AcceptOffers: true,
		clock:        clock,
		OnEvent:      sink.onEvent,
	})
	t.Cleanup(e.Close)

	offerID := "abcdefab-0000-4000-8000-000000000022"
	if after := e.Dispatch(offerDelivery(withOfferLifetime(makeOffer(offerID, 5, deliveryInline), 5*time.Second), true)); after != nil {
		after()
	}
	sink.next(t) // offered
	if err := e.DeclineFile(context.Background(), offerID, "no"); err != nil {
		t.Fatalf("DeclineFile: %v", err)
	}
	clock.advance(4 * time.Second)
	if got := e.Transfers().Incoming[0].State; got != StateOffered {
		t.Fatalf("state after 4s = %v, want offered", got)
	}
	// The decline is still being retried; the offer's own lifetime must still
	// end it at its moment.
	clock.advance(999 * time.Millisecond)
	if got := e.Transfers().Incoming[0].State; got != StateOffered {
		t.Fatalf("state at 4.999s = %v, want offered", got)
	}
	clock.advance(time.Millisecond)
	ev := sink.next(t)
	if ev.Kind != KindExpired || ev.Transfer.State != StateExpired {
		t.Fatalf("report = %v/%v, want expired/expired at the offer's lifetime", ev.Kind, ev.Transfer.State)
	}
}

func TestCancelResendsInBackground(t *testing.T) {
	clock := newFakeClock()
	dir := filepath.Join(t.TempDir(), "inbox")
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return receivePolicy(dir), nil
	}}
	local.setSend(newFlakyRoute(map[string]int{"result": 1}, nil).send)
	sink := newReportSink(2)
	e := NewEngine(EngineConfig{
		Local:        func() (localpb.LocalClient, string, bool) { return local, "b", true },
		AcceptOffers: true,
		clock:        clock,
		OnEvent:      sink.onEvent,
	})
	t.Cleanup(e.Close)

	offerID := "abcdefab-0000-4000-8000-000000000023"
	if after := e.Dispatch(offerDelivery(withOfferLifetime(makeOffer(offerID, 5, deliveryInline), 30*time.Minute), true)); after != nil {
		after()
	}
	sink.next(t) // offered
	if err := e.CancelTransfer(context.Background(), offerID); err != nil {
		t.Fatalf("CancelTransfer: %v", err)
	}
	clock.advance(time.Second)
	results := sendsOfKind(local, "result")
	if len(results) != 2 {
		t.Fatalf("result sends = %d, want the first attempt and one retry", len(results))
	}
	if results[0].GetMessageId() != results[1].GetMessageId() {
		t.Errorf("cancel retry used message id %q, want %q", results[1].GetMessageId(), results[0].GetMessageId())
	}
	if got := e.Transfers().Incoming[0].State; got != StateCancelled {
		t.Errorf("state = %v, want cancelled", got)
	}
}

func TestCloseStopsResendTimersOfPrunedTransfers(t *testing.T) {
	clock := newFakeClock()
	dir := filepath.Join(t.TempDir(), "inbox")
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return policyAt(dir, 30*time.Minute, 2*time.Hour), nil
	}}
	local.setSend(newFlakyRoute(map[string]int{"result": 1 << 20}, nil).send)
	sink := newReportSink(2)
	e := NewEngine(EngineConfig{
		Local:        func() (localpb.LocalClient, string, bool) { return local, "b", true },
		AcceptOffers: true,
		clock:        clock,
		OnEvent:      sink.onEvent,
	})
	t.Cleanup(e.Close)

	offerID, token, _ := acceptIncoming(t, e)
	sink.next(t) // offered
	content := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Content{Content: &localpb.FileContent{Token: token, Raw: []byte("hello")}}}
	if after := e.Dispatch(&localpb.Delivery{File: content, SenderUniqueAddress: "alice@" + testFingerprint}); after != nil {
		after()
	}
	sink.next(t) // received

	clock.advance(61 * time.Minute)
	_ = e.Transfers()
	if e.lookup(offerID) != nil {
		t.Fatal("the finished transfer was not pruned")
	}
	if clock.pendingTimers() == 0 {
		t.Fatal("no result retry was armed before Close")
	}
	e.Close()
	e.mu.Lock()
	armed := len(e.resendTimers)
	e.mu.Unlock()
	if armed != 0 {
		t.Errorf("Close left %d resend timers armed for a pruned transfer", armed)
	}
}

func TestResendTimersReleasedWhenTheTransferEnds(t *testing.T) {
	clock := newFakeClock()
	dir := filepath.Join(t.TempDir(), "inbox")
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return receivePolicy(dir), nil
	}}
	local.setSend(newFlakyRoute(map[string]int{"decline": 1}, nil).send)
	sink := newReportSink(1)
	e := NewEngine(EngineConfig{
		Local:        func() (localpb.LocalClient, string, bool) { return local, "b", true },
		AcceptOffers: true,
		clock:        clock,
		OnEvent:      sink.onEvent,
	})
	t.Cleanup(e.Close)

	offerID := "abcdefab-0000-4000-8000-000000000025"
	if after := e.Dispatch(offerDelivery(withOfferLifetime(makeOffer(offerID, 5, deliveryInline), 30*time.Minute), true)); after != nil {
		after()
	}
	sink.next(t) // offered
	if err := e.DeclineFile(context.Background(), offerID, "no"); err != nil {
		t.Fatalf("DeclineFile: %v", err)
	}
	e.mu.Lock()
	armed := len(e.resendTimers)
	e.mu.Unlock()
	if armed != 1 {
		t.Fatalf("armed resend timers = %d, want 1 while the decline waits", armed)
	}
	clock.advance(time.Second)
	e.mu.Lock()
	armed = len(e.resendTimers)
	e.mu.Unlock()
	if armed != 0 {
		t.Errorf("armed resend timers = %d after the decline arrived, want none", armed)
	}
}

func TestResultResendStopsAtResumeWindow(t *testing.T) {
	clock := newFakeClock()
	dir := filepath.Join(t.TempDir(), "inbox")
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return policyAt(dir, 30*time.Minute, 5*time.Second), nil
	}}
	local.setSend(newFlakyRoute(map[string]int{"result": 1 << 20}, nil).send)
	sink := newReportSink(2)
	e := NewEngine(EngineConfig{
		Local:        func() (localpb.LocalClient, string, bool) { return local, "b", true },
		AcceptOffers: true,
		clock:        clock,
		OnEvent:      sink.onEvent,
	})
	t.Cleanup(e.Close)

	offerID, token, _ := acceptIncoming(t, e)
	sink.next(t) // offered
	content := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Content{Content: &localpb.FileContent{Token: token, Raw: []byte("hello")}}}
	if after := e.Dispatch(&localpb.Delivery{File: content, SenderUniqueAddress: "alice@" + testFingerprint}); after != nil {
		after()
	}
	sink.next(t) // received
	clock.advance(5 * time.Second)
	before := len(sendsOfKind(local, "result"))
	clock.advance(10 * time.Minute)
	if got := len(sendsOfKind(local, "result")); got != before {
		t.Errorf("result sends rose from %d to %d after the resume window", before, got)
	}
	if got := e.Transfers().Incoming[0].State; got != StateCompleted {
		t.Errorf("state = %v, want completed", got)
	}
}
