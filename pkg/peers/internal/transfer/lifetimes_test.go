package transfer

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// fakeClock is a clock whose time only moves when a test advances it.
type fakeClock struct {
	mu     sync.Mutex
	t      time.Time
	timers []*fakeTimer
}

// fakeTimer is one callback of a fakeClock.
type fakeTimer struct {
	c       *fakeClock
	at      time.Time
	f       func()
	stopped bool
	fired   bool
}

func newFakeClock() *fakeClock {
	return &fakeClock{t: time.Unix(1_700_000_000, 0)}
}

func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) afterFunc(d time.Duration, f func()) timer {
	c.mu.Lock()
	defer c.mu.Unlock()
	ft := &fakeTimer{c: c, at: c.t.Add(d), f: f}
	c.timers = append(c.timers, ft)
	return ft
}

func (t *fakeTimer) stop() {
	t.c.mu.Lock()
	t.stopped = true
	t.c.mu.Unlock()
}

// advance moves the clock forward by d and runs every callback that came due.
func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	now := c.t
	var due []*fakeTimer
	for _, t := range c.timers {
		if !t.stopped && !t.fired && !t.at.After(now) {
			t.fired = true
			due = append(due, t)
		}
	}
	c.mu.Unlock()
	for _, t := range due {
		t.f()
	}
}

// pendingTimers returns how many callbacks are armed and not yet fired.
func (c *fakeClock) pendingTimers() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, t := range c.timers {
		if !t.stopped && !t.fired {
			n++
		}
	}
	return n
}

// policyAt returns the test policy writing into dir, with the given lifetimes.
func policyAt(dir string, offerLifetime, resumeWindow time.Duration) *localpb.FilePolicy {
	p := receivePolicy(dir)
	p.OfferLifetime = durationpb.New(offerLifetime)
	p.ResumeWindow = durationpb.New(resumeWindow)
	return p
}

// twoEngines builds a sender and a receiver that deliver to each other, both on
// the given clock, with the given policies.
func twoEngines(t *testing.T, clock *fakeClock, aPolicy, bPolicy *localpb.FilePolicy) (aEng, bEng *Engine, aLocal, bLocal *fakeLocal, aSink, bSink *reportSink) {
	t.Helper()
	aSink = newReportSink(64)
	bSink = newReportSink(64)
	aLocal = &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) { return aPolicy, nil }}
	bLocal = &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) { return bPolicy, nil }}
	aEng = NewEngine(EngineConfig{
		Local:   func() (localpb.LocalClient, string, bool) { return aLocal, "a", true },
		clock:   clock,
		OnEvent: aSink.onEvent,
	})
	bEng = NewEngine(EngineConfig{
		Local:        func() (localpb.LocalClient, string, bool) { return bLocal, "b", true },
		AcceptOffers: true,
		clock:        clock,
		OnEvent:      bSink.onEvent,
	})
	const bAddr = "bob [bb]@" + testFingerprint
	aLocal.setSend(routeFunc(bEng, bAddr, true))
	bLocal.setSend(routeFunc(aEng, "alice@"+testFingerprint, true))
	t.Cleanup(aEng.Close)
	t.Cleanup(bEng.Close)
	return aEng, bEng, aLocal, bLocal, aSink, bSink
}

func TestDecidingPausesOfferExpiry(t *testing.T) {
	clock := newFakeClock()
	dir := filepath.Join(t.TempDir(), "inbox")
	entered := make(chan struct{})
	release := make(chan struct{})
	var mu sync.Mutex
	calls := 0
	local := &fakeLocal{}
	local.setPolicy(func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		mu.Lock()
		calls++
		n := calls
		mu.Unlock()
		if n == 2 {
			close(entered)
			<-release
			return nil, status.Error(codes.Unavailable, "policy runner down")
		}
		return policyAt(dir, 30*time.Minute, 5*time.Minute), nil
	})
	sink := newReportSink(2)
	e := NewEngine(EngineConfig{
		Local:        func() (localpb.LocalClient, string, bool) { return local, "b", true },
		AcceptOffers: true,
		clock:        clock,
		OnEvent:      sink.onEvent,
	})
	t.Cleanup(e.Close)

	offerID := "abcdefab-0000-4000-8000-000000000031"
	if after := e.Dispatch(offerDelivery(withOfferLifetime(makeOffer(offerID, 5, deliveryInline), 5*time.Second), true)); after != nil {
		after()
	}
	sink.next(t) // offered

	acceptErr := make(chan error, 1)
	go func() {
		_, err := e.AcceptFile(context.Background(), offerID)
		acceptErr <- err
	}()
	<-entered
	clock.advance(10 * time.Second)
	e.mu.Lock()
	state := e.entries[offerID].state
	e.mu.Unlock()
	if state != StateOffered {
		t.Fatalf("state while the decision was being made = %v, want offered", state)
	}
	close(release)
	if err := <-acceptErr; err == nil {
		t.Fatal("AcceptFile succeeded against a failing policy")
	}
	clock.advance(time.Millisecond)
	ev := sink.next(t)
	if ev.Kind != KindExpired || ev.Transfer.State != StateExpired {
		t.Fatalf("report = %v/%v, want expired/expired once the decision ended", ev.Kind, ev.Transfer.State)
	}
}

func TestResumeBoundSkippedDuringPublication(t *testing.T) {
	clock := newFakeClock()
	dir := filepath.Join(t.TempDir(), "inbox")
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return policyAt(dir, 30*time.Minute, time.Minute), nil
	}}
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

	advanced := make(chan struct{})
	go func() {
		clock.advance(2 * time.Minute)
		close(advanced)
	}()
	select {
	case <-advanced:
	case <-time.After(2 * time.Second):
		t.Fatal("the resume bound ended the transfer while its file was publishing")
	}
	select {
	case ev := <-sink.ch:
		t.Fatalf("report %v arrived while the file was publishing", ev.Kind)
	default:
	}
	e.mu.Lock()
	state := e.entries[offerID].state
	e.mu.Unlock()
	if state == StateFailed || state == StateExpired {
		t.Fatalf("state = %v while publishing, want it untouched", state)
	}
	close(release)
	<-delivered
	if ev := sink.next(t); ev.Kind != KindReceived || ev.Transfer.State != StateCompleted {
		t.Fatalf("report = %v/%v, want received/completed", ev.Kind, ev.Transfer.State)
	}
}

func TestPendingOfferExpiresAtOfferLifetime(t *testing.T) {
	clock := newFakeClock()
	dir := filepath.Join(t.TempDir(), "inbox")
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return policyAt(dir, 30*time.Minute, 5*time.Minute), nil
	}}
	sink := newReportSink(2)
	e := NewEngine(EngineConfig{
		Local:        func() (localpb.LocalClient, string, bool) { return local, "b", true },
		AcceptOffers: true,
		clock:        clock,
		OnEvent:      sink.onEvent,
	})
	t.Cleanup(e.Close)

	// The sending side gave the offer one minute; the receiver would keep it for
	// thirty, so the offer's own lifetime ends it first.
	offerID := "abcdefab-0000-4000-8000-000000000041"
	fm := withOfferLifetime(makeOffer(offerID, 5, deliveryInline), time.Minute)
	if after := e.Dispatch(offerDelivery(fm, true)); after != nil {
		after()
	}
	sink.next(t) // offered

	clock.advance(59 * time.Second)
	if got := e.Transfers().Incoming[0].State; got != StateOffered {
		t.Fatalf("state after 59s = %v, want offered", got)
	}
	clock.advance(2 * time.Second)
	ev := sink.next(t)
	if ev.Kind != KindExpired || ev.Transfer.State != StateExpired || ev.Transfer.Reason != "expired" {
		t.Fatalf("report = %v/%v/%q, want expired/expired/expired", ev.Kind, ev.Transfer.State, ev.Transfer.Reason)
	}
	if d := sendsOfKind(local, "decline"); len(d) != 1 || d[0].GetFile().GetDecline().GetReason() != "expired" {
		t.Errorf("declines = %+v, want one with expired", d)
	}
}

func TestPendingOfferExpiresAtReceiverLifetime(t *testing.T) {
	clock := newFakeClock()
	dir := filepath.Join(t.TempDir(), "inbox")
	aPolicy := policyAt("", 30*time.Minute, 5*time.Minute)
	bPolicy := policyAt(dir, time.Minute, 5*time.Minute)
	aEng, bEng, _, bLocal, aSink, bSink := twoEngines(t, clock, aPolicy, bPolicy)

	path := writeFile(t, 8)
	offer, err := aEng.SendFile(context.Background(), "bob [bb]@"+testFingerprint, path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	if ev := aSink.next(t); ev.Kind != KindOfferSent {
		t.Fatalf("sender report = %v, want offer_sent", ev.Kind)
	}
	if ev := bSink.next(t); ev.Kind != KindOffered {
		t.Fatalf("receiver report = %v, want offered", ev.Kind)
	}

	clock.advance(59 * time.Second)
	if got := bEng.Transfers().Incoming[0].State; got != StateOffered {
		t.Fatalf("state after 59s = %v, want offered", got)
	}

	before := len(bLocal.recordedSends())
	clock.advance(2 * time.Second)

	ev := bSink.next(t)
	if ev.Kind != KindExpired || ev.Transfer.State != StateExpired || ev.Transfer.Reason != "expired" {
		t.Fatalf("receiver report = %v/%v/%q, want expired/expired/expired", ev.Kind, ev.Transfer.State, ev.Transfer.Reason)
	}
	if ev.Source == nil || ev.Source.Name != "f.txt" {
		t.Errorf("expired report source = %+v, want the offer members", ev.Source)
	}
	sends := bLocal.recordedSends()
	if len(sends) != before+1 {
		t.Fatalf("receiver sent %d messages, want one decline", len(sends)-before)
	}
	if d := sends[len(sends)-1].GetFile().GetDecline(); d == nil || d.GetReason() != "expired" {
		t.Fatalf("receiver answer = %+v, want a decline with expired", sends[len(sends)-1].GetFile())
	}

	aEv := aSink.next(t)
	if aEv.Kind != KindDeclined || aEv.Transfer.Reason != "expired" {
		t.Fatalf("sender report = %v/%q, want declined with expired", aEv.Kind, aEv.Transfer.Reason)
	}

	if _, err := bEng.AcceptFile(context.Background(), offer.OfferID); err == nil {
		t.Fatal("AcceptFile on the expired offer succeeded")
	} else {
		var ee *Error
		if !errors.As(err, &ee) || ee.Code != "invalid_argument" ||
			!strings.Contains(ee.Text, "is expired, not waiting for a decision") {
			t.Errorf("AcceptFile error = %v, want the not-waiting text", err)
		}
	}
}

func TestPendingOfferExpiresAtSenderLifetime(t *testing.T) {
	clock := newFakeClock()
	dir := filepath.Join(t.TempDir(), "inbox")
	aPolicy := policyAt("", time.Minute, 5*time.Minute)
	bPolicy := policyAt(dir, 30*time.Minute, 5*time.Minute)
	aEng, _, aLocal, _, aSink, _ := twoEngines(t, clock, aPolicy, bPolicy)

	path := writeFile(t, 8)
	if _, err := aEng.SendFile(context.Background(), "bob [bb]@"+testFingerprint, path, Options{}); err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	aSink.next(t) // offer_sent
	before := len(aLocal.recordedSends())

	clock.advance(59 * time.Second)
	if got := aEng.Transfers().Outgoing[0].State; got != StateOffered {
		t.Fatalf("state after 59s = %v, want offered", got)
	}
	clock.advance(2 * time.Second)

	ev := aSink.next(t)
	if ev.Kind != KindExpired || ev.Transfer.State != StateExpired || ev.Transfer.Reason != "expired" {
		t.Fatalf("sender report = %v/%v/%q, want expired/expired/expired", ev.Kind, ev.Transfer.State, ev.Transfer.Reason)
	}
	if got := len(aLocal.recordedSends()); got != before {
		t.Errorf("sender sent %d messages on expiry, want none", got-before)
	}
}

func TestReceiveTokenExpiresAtResumeWindow(t *testing.T) {
	clock := newFakeClock()
	dir := filepath.Join(t.TempDir(), "inbox")
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return policyAt(dir, 30*time.Minute, time.Minute), nil
	}}
	sink := newReportSink(2)
	e := NewEngine(EngineConfig{
		Local:        func() (localpb.LocalClient, string, bool) { return local, "b", true },
		AcceptOffers: true,
		clock:        clock,
		OnEvent:      sink.onEvent,
	})
	t.Cleanup(e.Close)

	offerID := "abcdefab-0000-4000-8000-000000000001"
	if after := e.Dispatch(offerDelivery(makeOfferWithData(offerID, []byte("hello"), deliveryInline), true)); after != nil {
		after()
	}
	sink.next(t) // offered
	if _, err := e.AcceptFile(context.Background(), offerID); err != nil {
		t.Fatalf("AcceptFile: %v", err)
	}

	clock.advance(59 * time.Second)
	if got := e.Transfers().Incoming[0].State; got != StateAccepted {
		t.Fatalf("state after 59s = %v, want accepted", got)
	}

	before := len(local.recordedSends())
	clock.advance(2 * time.Second)
	ev := sink.next(t)
	if ev.Kind != KindExpired || ev.Transfer.State != StateExpired || ev.Transfer.Reason != "expired" {
		t.Fatalf("receiver report = %v/%v/%q, want expired/expired/expired", ev.Kind, ev.Transfer.State, ev.Transfer.Reason)
	}
	sends := local.recordedSends()
	if len(sends) != before+1 {
		t.Fatalf("receiver sent %d messages, want one expired result", len(sends)-before)
	}
	if r := sends[len(sends)-1].GetFile().GetResult(); r == nil || r.GetOutcome() != "expired" || r.GetReason() != "expired" {
		t.Fatalf("receiver answer = %+v, want an expired result", sends[len(sends)-1].GetFile())
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("reading the receiving directory: %v", err)
	}
	for _, ent := range entries {
		if strings.HasPrefix(ent.Name(), partPrefix) {
			t.Errorf("part file %q left after the token expired", ent.Name())
		}
	}
}

func TestSenderResumeWindowEndsAcceptedInline(t *testing.T) {
	clock := newFakeClock()
	aLocal := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return policyAt("", 30*time.Minute, time.Minute), nil
	}}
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
	// The receiver accepts but its result never arrives.
	accept := &localpb.FileMessage{OfferId: offer.OfferID, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: make([]byte, 32)}}}
	if after := e.Dispatch(&localpb.Delivery{File: accept, SenderUniqueAddress: "bob@hostB"}); after != nil {
		after()
	}
	if ev := sink.next(t); ev.Kind != KindAccepted {
		t.Fatalf("sender report = %v, want accepted", ev.Kind)
	}

	clock.advance(59 * time.Second)
	if got := e.Transfers().Outgoing[0].State; got != StateAccepted && got != StateTransferring {
		t.Fatalf("state after 59s = %v, want accepted or transferring", got)
	}
	before := len(aLocal.recordedSends())
	clock.advance(2 * time.Second)

	ev := sink.next(t)
	if ev.Kind != KindFailed || ev.Transfer.State != StateFailed || ev.Transfer.Reason != "connection_lost" {
		t.Fatalf("sender report = %v/%v/%q, want failed/failed/connection_lost", ev.Kind, ev.Transfer.State, ev.Transfer.Reason)
	}
	sends := aLocal.recordedSends()
	if len(sends) != before+1 {
		t.Fatalf("sender sent %d messages, want one failed result", len(sends)-before)
	}
	if r := sends[len(sends)-1].GetFile().GetResult(); r == nil || r.GetOutcome() != "failed" ||
		r.GetReason() != "connection_lost" || r.GetSecurityWarning() {
		t.Fatalf("sender answer = %+v, want a failed connection_lost result", sends[len(sends)-1].GetFile())
	}
}
