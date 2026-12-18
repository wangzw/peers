package transfer

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/peers/peerstest"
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

// isStopped reports whether the timer was stopped after it came due.
func (t *fakeTimer) isStopped() bool {
	t.c.mu.Lock()
	defer t.c.mu.Unlock()
	return t.stopped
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
	// Fire in due order, keeping creation order for equal deadlines.
	sort.SliceStable(due, func(i, j int) bool { return due[i].at.Before(due[j].at) })
	for _, t := range due {
		if t.isStopped() {
			continue
		}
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
	aPolicy := policyAt(dir, 30*time.Minute, 5*time.Minute)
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
	aPolicy := policyAt(dir, time.Minute, 5*time.Minute)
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
	dir := filepath.Join(t.TempDir(), "inbox")
	aLocal := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return policyAt(dir, 30*time.Minute, time.Minute), nil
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

// blockingReceiver answers a Transfer stream with Opened only when told.
type blockingReceiver struct {
	starts chan struct{}
}

func (b *blockingReceiver) handlers() peerstest.Handlers {
	return peerstest.Handlers{Transfer: func(stream localpb.Local_TransferServer) error {
		first, err := stream.Recv()
		if err != nil {
			return err
		}
		if first.GetOpen() == nil {
			return status.Error(codes.InvalidArgument, "a Transfer stream must open first")
		}
		if b.starts != nil {
			select {
			case b.starts <- struct{}{}:
			default:
			}
		}
		<-stream.Context().Done()
		return stream.Context().Err()
	}}
}

// channelSenderHandlers starts a channel send against an arbitrary Transfer answer.
func channelSenderHandlers(t *testing.T, h peerstest.Handlers, clock clock, policy *localpb.FilePolicy) (*Engine, *fakeLocal, *reportSink, string) {
	t.Helper()
	path, _ := writePatternFile(t, InlineMax+50_000)
	sink := newReportSink(8)
	if policy == nil {
		policy = testPolicy()
	}
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) { return policy, nil }}
	e := NewEngine(EngineConfig{
		Local:   func() (localpb.LocalClient, string, bool) { return local, "a", true },
		clock:   clock,
		OnEvent: sink.onEvent,
	})
	t.Cleanup(e.Close)
	recvPriv, recvPub := channelKeyPair(t)
	_ = recvPriv
	local.setTransferClient(dialTransferServer(t, h))

	offer, err := e.SendFile(context.Background(), "bob@hostB", path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	if ev := sink.next(t); ev.Kind != KindOfferSent {
		t.Fatalf("report = %v, want offer_sent", ev.Kind)
	}
	token := make([]byte, 32)
	accept := &localpb.FileMessage{OfferId: offer.OfferID, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: token, Key: recvPub}}}
	if after := e.Dispatch(&localpb.Delivery{File: accept, SenderUniqueAddress: "bob [bb]@" + testFingerprint}); after != nil {
		after()
	}
	if ev := sink.next(t); ev.Kind != KindAccepted {
		t.Fatalf("report = %v, want accepted", ev.Kind)
	}
	return e, local, sink, offer.OfferID
}

func TestChannelNoReadyExpires(t *testing.T) {
	clock := newFakeClock()
	e, local, _, offerID := channelSenderHandlers(t, (&blockingReceiver{}).handlers(), clock, nil)
	clock.advance(5 * time.Minute)
	awaitState(t, e, offerID, StateExpired, "expired")
	awaitResult(t, local, "expired", "expired", false)
}

func TestChannelNoReadyWithStartExpires(t *testing.T) {
	clock := newFakeClock()
	h := peerstest.Handlers{Transfer: func(stream localpb.Local_TransferServer) error {
		first, err := stream.Recv()
		if err != nil {
			return err
		}
		if first.GetOpen() == nil {
			return status.Error(codes.InvalidArgument, "a Transfer stream must open first")
		}
		if err := stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Opened{
			Opened: &localpb.TransferOpened{Path: localpb.TransferPath_TRANSFER_PATH_LOCAL},
		}}); err != nil {
			return err
		}
		// Take the Start and then never answer Ready.
		if _, err := stream.Recv(); err != nil {
			return err
		}
		<-stream.Context().Done()
		return nil
	}}
	policy := policyAt(filepath.Join(t.TempDir(), "inbox"), 30*time.Minute, 5*time.Minute)
	policy.StallTimeout = durationpb.New(30 * time.Minute)
	e, local, _, offerID := channelSenderHandlers(t, h, clock, policy)
	acceptedAt := clock.now()
	limit := acceptedAt.Add(5*time.Minute - time.Second)
	deadline := time.Now().Add(5 * time.Second)
	for clock.now().Before(limit) && time.Now().Before(deadline) {
		e.mu.Lock()
		ent := e.entries[offerID]
		done := ent.state.terminal()
		readyArmed := ent.conn != nil && ent.conn.readyTimer != nil
		reopenArmed := ent.conn == nil && ent.channelTimer != nil
		e.mu.Unlock()
		if done {
			t.Fatalf("the sender ended %v after its accept, before its resume window", clock.now().Sub(acceptedAt))
		}
		var step time.Duration
		switch {
		case readyArmed:
			step = 31 * time.Second
		case reopenArmed:
			step = 30 * time.Second
		default:
			time.Sleep(time.Millisecond)
			continue
		}
		if remaining := limit.Sub(clock.now()); step > remaining {
			step = remaining
		}
		clock.advance(step)
	}
	if clock.now().Before(limit) {
		clock.advance(limit.Sub(clock.now()))
	}
	e.mu.Lock()
	state := e.entries[offerID].state
	e.mu.Unlock()
	if state == StateExpired || state == StateFailed {
		t.Fatalf("the sender ended %v after its accept, before its resume window", clock.now().Sub(acceptedAt))
	}
	clock.advance(time.Second)
	awaitState(t, e, offerID, StateExpired, "expired")
	awaitResult(t, local, "expired", "expired", false)
}

func TestChannelReadyTimeoutReopens(t *testing.T) {
	clock := newFakeClock()
	path, _ := writePatternFile(t, InlineMax+50_000)
	sink := newReportSink(8)
	local := &fakeLocal{}
	e := NewEngine(EngineConfig{
		Local:   func() (localpb.LocalClient, string, bool) { return local, "a", true },
		clock:   clock,
		OnEvent: sink.onEvent,
	})
	t.Cleanup(e.Close)
	recvPriv, recvPub := channelKeyPair(t)
	starts := make(chan struct{}, 16)
	h := peerstest.Handlers{Transfer: func(stream localpb.Local_TransferServer) error {
		first, err := stream.Recv()
		if err != nil {
			return err
		}
		if first.GetOpen() == nil {
			return status.Error(codes.InvalidArgument, "a Transfer stream must open first")
		}
		if err := stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Opened{
			Opened: &localpb.TransferOpened{Path: localpb.TransferPath_TRANSFER_PATH_LOCAL},
		}}); err != nil {
			return err
		}
		if _, err := stream.Recv(); err != nil {
			return err
		}
		select {
		case starts <- struct{}{}:
		default:
		}
		<-stream.Context().Done()
		return stream.Context().Err()
	}}
	local.setTransferClient(dialTransferServer(t, h))
	_ = recvPriv
	offer, err := e.SendFile(context.Background(), "bob@hostB", path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	sink.next(t) // offer_sent
	token := make([]byte, 32)
	accept := &localpb.FileMessage{OfferId: offer.OfferID, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: token, Key: recvPub}}}
	if after := e.Dispatch(&localpb.Delivery{File: accept, SenderUniqueAddress: "bob [bb]@" + testFingerprint}); after != nil {
		after()
	}
	sink.next(t) // accepted

	select {
	case <-starts:
	case <-time.After(5 * time.Second):
		t.Fatal("the sender did not write its Start")
	}
	clock.advance(29 * time.Second)
	e.mu.Lock()
	startsCount := e.entries[offer.OfferID].starts
	e.mu.Unlock()
	if startsCount != 1 {
		t.Fatalf("starts = %d after 29 seconds, want the stream kept open", startsCount)
	}
	clock.advance(time.Second)
	deadline := time.Now().Add(5 * time.Second)
	for {
		e.mu.Lock()
		ent := e.entries[offer.OfferID]
		reopened := ent.starts >= 2 && ent.resumes >= 1
		e.mu.Unlock()
		if reopened {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the stream was not reopened after the Ready timeout")
		}
		clock.advance(time.Second)
		time.Sleep(time.Millisecond)
	}
}

func TestChannelStallEndsTransfer(t *testing.T) {
	clock := newFakeClock()
	p := newChannelPair(t, clock, newScriptedSplice(&spliceOptions{stall: true}))
	offerID, _, _ := p.startChannelTransfer(t)
	waitConn(t, p.aEng, offerID)
	waitConn(t, p.bEng, offerID)
	clock.advance(2 * time.Minute)
	awaitState(t, p.aEng, offerID, StateFailed, "connection_lost")
	awaitState(t, p.bEng, offerID, StateFailed, "connection_lost")
}

func TestChannelResumeWindowWithoutProgress(t *testing.T) {
	clock := newFakeClock()
	aDir := filepath.Join(t.TempDir(), "inbox-a")
	bDir := filepath.Join(t.TempDir(), "inbox-b")
	aPolicy := policyAt(aDir, 30*time.Minute, 5*time.Minute)
	aPolicy.StallTimeout = durationpb.New(10 * time.Minute)
	bPolicy := policyAt(bDir, 30*time.Minute, 5*time.Minute)
	bPolicy.StallTimeout = durationpb.New(10 * time.Minute)
	p := newChannelPairPolicy(t, clock, newScriptedSplice(&spliceOptions{dropAfter: 2, dropEvery: true}), bDir, aPolicy, bPolicy)
	offerID, _, _ := p.startChannelTransfer(t)
	acceptedAt := clock.now()
	for i := 0; i < 5; i++ {
		if !waitReopenOrEnd(t, p.aEng, offerID) || !waitReopenOrEnd(t, p.bEng, offerID) {
			break
		}
		clock.advance(20 * time.Second)
	}
	clock.advance(198 * time.Second)
	p.aEng.mu.Lock()
	state, reason := p.aEng.entries[offerID].state, p.aEng.entries[offerID].reason
	p.aEng.mu.Unlock()
	if state == StateFailed {
		t.Fatalf("the transfer failed after %v with %q, want the window to run from the accept", clock.now().Sub(acceptedAt), reason)
	}
	clock.advance(2 * time.Second)
	awaitState(t, p.aEng, offerID, StateFailed, "connection_lost")
	awaitState(t, p.bEng, offerID, StateFailed, "connection_lost")
	p.aEng.mu.Lock()
	ended := p.aEng.entries[offerID].ended
	p.aEng.mu.Unlock()
	if got := ended.Sub(acceptedAt); got != 5*time.Minute {
		t.Errorf("the transfer ended after %v, want files.resume_window from the accept", got)
	}
}

// TestChannelTokenClockNotMovedByStreams checks that repeated stream attempts
// leave the receiver's token expiry anchored to the accept.
func TestChannelTokenClockNotMovedByStreams(t *testing.T) {
	clock := newFakeClock()
	dir := filepath.Join(t.TempDir(), "inbox")
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return policyAt(dir, 30*time.Minute, 5*time.Minute), nil
	}}
	sink := newReportSink(8)
	e := newReceiveEngine(t, local, sink, true)
	e.clock = clock
	t.Cleanup(e.Close)

	_, pub := channelKeyPair(t)
	raw := channelRaw(InlineMax + 10)
	offerID := "55555555-5555-4555-8555-555555555555"
	fm := makeOfferWithData(offerID, raw, deliveryChannel)
	fm.GetOffer().Key = pub
	if after := e.Dispatch(offerDelivery(fm, true)); after != nil {
		after()
	}
	sink.next(t) // offered

	opens := make(chan struct{}, 16)
	h := peerstest.Handlers{Transfer: func(stream localpb.Local_TransferServer) error {
		first, err := stream.Recv()
		if err != nil {
			return err
		}
		if first.GetOpen() == nil {
			return status.Error(codes.InvalidArgument, "a Transfer stream must open first")
		}
		if err := stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Opened{
			Opened: &localpb.TransferOpened{Path: localpb.TransferPath_TRANSFER_PATH_LOCAL},
		}}); err != nil {
			return err
		}
		select {
		case opens <- struct{}{}:
		default:
		}
		return status.Error(codes.Unavailable, "no token")
	}}
	local.setTransferClient(dialTransferServer(t, h))
	if _, err := e.AcceptFile(context.Background(), offerID); err != nil {
		t.Fatalf("AcceptFile: %v", err)
	}
	acceptedAt := clock.now()
	select {
	case <-opens:
	case <-time.After(3 * time.Second):
		t.Fatal("the receiver did not open a stream")
	}
	for i := 0; i < 5; i++ {
		clock.advance(20 * time.Second)
		if !waitReopenOrEnd(t, e, offerID) {
			break
		}
	}
	clock.advance(198 * time.Second)
	e.mu.Lock()
	before := e.entries[offerID].state
	e.mu.Unlock()
	if before == StateExpired {
		t.Fatal("the token expired before its window ended")
	}
	clock.advance(2 * time.Second)
	awaitState(t, e, offerID, StateExpired, "expired")
	// A terminal state is set before the entry's resources are released;
	// the terminal report is enqueued only after release.
	if ev := sink.next(t); ev.Kind != KindExpired || ev.Transfer.State != StateExpired {
		t.Fatalf("receiver report = %v/%v, want expired/expired", ev.Kind, ev.Transfer.State)
	}
	e.mu.Lock()
	ended := e.entries[offerID].ended
	e.mu.Unlock()
	if got := ended.Sub(acceptedAt); got != 5*time.Minute {
		t.Errorf("the token expired after %v, want files.resume_window from the accept", got)
	}
	assertPartGone(t, dir)
}

func TestChannelTotalLifetimeSender(t *testing.T) {
	clock := newFakeClock()
	policy := testPolicy()
	policy.StallTimeout = durationpb.New(30 * time.Minute)
	script := newSenderScript()
	e, _, _, offerID := channelSenderWith(t, script, InlineMax+50_000, clock, policy)
	e.mu.Lock()
	key := e.entries[offerID].privateKey.PublicKey().Bytes()
	size := uint64(e.entries[offerID].size)
	e.mu.Unlock()
	more := make(chan struct{})
	script.set(key, 0, func(stream localpb.Local_TransferServer, session *sealSession) error {
		for {
			down, err := stream.Recv()
			if err != nil {
				return nil
			}
			rec, err := unmarshalRecord(down.GetRecord())
			if err != nil {
				return err
			}
			body, err := session.openSealed(rec.GetSealed())
			if err != nil {
				return err
			}
			if body.GetEnd() != nil {
				break
			}
		}
		<-more
		_, record, err := session.seal(&localpb.SealedBody{Body: &localpb.SealedBody_Ack{Ack: &localpb.TransferAck{Offset: size}}})
		if err != nil {
			return err
		}
		if err := stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Record{Record: record}}); err != nil {
			return err
		}
		for {
			if _, err := stream.Recv(); err != nil {
				return nil
			}
		}
	})

	deadline := time.Now().Add(5 * time.Second)
	for {
		e.mu.Lock()
		ent := e.entries[offerID]
		sent := ent != nil && ent.sentEnd == size
		e.mu.Unlock()
		if sent {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the sender did not send the whole file")
		}
		time.Sleep(time.Millisecond)
	}
	clock.advance(4 * time.Minute)
	close(more)
	deadline = time.Now().Add(5 * time.Second)
	for {
		e.mu.Lock()
		ent := e.entries[offerID]
		acked := ent != nil && ent.acked == size
		e.mu.Unlock()
		if acked {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the receiver's Ack did not arrive")
		}
		time.Sleep(time.Millisecond)
	}
	clock.advance(71 * time.Second)
	e.mu.Lock()
	state := e.entries[offerID].state
	e.mu.Unlock()
	if state == StateFailed {
		t.Fatal("the transfer failed before its total lifetime ended")
	}
	clock.advance(time.Second)
	awaitState(t, e, offerID, StateFailed, "connection_lost")
}

// lateReadyHarness answers each stream with Opened and one Start's worth of
// nothing: it never sends Ready, and counts the Starts it saw.
func lateReadyHarness(t *testing.T, clock clock, policy *localpb.FilePolicy) (*Engine, string, func() int) {
	t.Helper()
	path, _ := writePatternFile(t, InlineMax+50_000)
	sink := newReportSink(8)
	if policy == nil {
		policy = testPolicy()
	}
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) { return policy, nil }}
	e := NewEngine(EngineConfig{Local: func() (localpb.LocalClient, string, bool) { return local, "a", true }, clock: clock, OnEvent: sink.onEvent})
	t.Cleanup(e.Close)
	_, recvPub := channelKeyPair(t)
	starts := 0
	opens := 0
	var mu sync.Mutex
	h := peerstest.Handlers{Transfer: func(stream localpb.Local_TransferServer) error {
		first, err := stream.Recv()
		if err != nil {
			return err
		}
		if first.GetOpen() == nil {
			return status.Error(codes.InvalidArgument, "a Transfer stream must open first")
		}
		mu.Lock()
		opens++
		mu.Unlock()
		if err := stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Opened{
			Opened: &localpb.TransferOpened{Path: localpb.TransferPath_TRANSFER_PATH_LOCAL},
		}}); err != nil {
			return err
		}
		if _, err := stream.Recv(); err != nil {
			return err
		}
		mu.Lock()
		starts++
		mu.Unlock()
		<-stream.Context().Done()
		return nil
	}}
	local.setTransferClient(dialTransferServer(t, h))
	offer, err := e.SendFile(context.Background(), "bob@hostB", path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	sink.next(t) // offer_sent
	token := make([]byte, 32)
	accept := &localpb.FileMessage{OfferId: offer.OfferID, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: token, Key: recvPub}}}
	if after := e.Dispatch(&localpb.Delivery{File: accept, SenderUniqueAddress: "bob [bb]@" + testFingerprint}); after != nil {
		after()
	}
	sink.next(t) // accepted
	return e, offer.OfferID, func() int {
		mu.Lock()
		defer mu.Unlock()
		return starts
	}
}

// waitStarts waits until the sender wrote n Starts.
func waitStarts(t *testing.T, e *Engine, offerID string, n int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		e.mu.Lock()
		ent := e.entries[offerID]
		got := 0
		if ent != nil {
			got = ent.starts
		}
		e.mu.Unlock()
		if got >= n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the sender wrote %d Starts, want %d", got, n)
		}
		time.Sleep(time.Millisecond)
	}
}

// waitReadyTimer waits until the sender's open connection armed its Ready
// timeout, and reports false once the transfer ended.
func waitReadyTimer(t *testing.T, e *Engine, offerID string) bool {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		e.mu.Lock()
		ent := e.entries[offerID]
		if ent != nil && ent.state.terminal() {
			e.mu.Unlock()
			return false
		}
		armed := ent != nil && ent.conn != nil && ent.conn.readyTimer != nil
		e.mu.Unlock()
		if armed {
			return true
		}
		if time.Now().After(deadline) {
			e.mu.Lock()
			ent := e.entries[offerID]
			state, reason, startsN, resumes, conn := State(0), "", 0, 0, false
			if ent != nil {
				state, reason, startsN, resumes, conn = ent.state, ent.reason, ent.starts, ent.resumes, ent.conn != nil
			}
			e.mu.Unlock()
			t.Fatalf("the sender did not arm its Ready timeout (state=%v reason=%q starts=%d resumes=%d conn=%v)", state, reason, startsN, resumes, conn)
		}
		time.Sleep(time.Millisecond)
	}
}

// armingClock reports each timer the engine arms on the fake clock, so a test
// can wait for a state change the clock drives instead of sampling wall-clock
// time.
type armingClock struct {
	*fakeClock
	armed chan time.Duration
}

func (c *armingClock) afterFunc(d time.Duration, f func()) timer {
	select {
	case c.armed <- d:
	default:
	}
	return c.fakeClock.afterFunc(d, f)
}

// awaitArmed waits until the engine arms a timer due after d. The timeout only
// stops a stuck test; the wait itself ends on the engine's timer.
func awaitArmed(t *testing.T, c *armingClock, d time.Duration) {
	t.Helper()
	for {
		select {
		case got := <-c.armed:
			if got == d {
				return
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("the engine did not arm a timer due after %v", d)
		}
	}
}

func TestChannelLateReadyCountsOneResume(t *testing.T) {
	clock := newFakeClock()
	policy := policyAt(filepath.Join(t.TempDir(), "inbox"), 30*time.Minute, 60*time.Minute)
	policy.StallTimeout = durationpb.New(30 * time.Minute)
	e, offerID, startsCount := lateReadyHarness(t, clock, policy)
	waitStarts(t, e, offerID, 1)
	for round := 0; round < 40; round++ {
		if !waitReadyTimer(t, e, offerID) {
			break
		}
		clock.advance(31 * time.Second)
		if !waitReopenOrEnd(t, e, offerID) {
			break
		}
		// The reopen waits out the SDK's backoff, up to 30 seconds.
		clock.advance(30 * time.Second)
	}
	awaitState(t, e, offerID, StateFailed, "connection_lost")
	want := MaxResumes + 1
	if got := startsCount(); got != want {
		t.Errorf("the sender wrote %d Starts, want %d (a late Ready counts one resume)", got, want)
	}
}

func TestChannelSenderResumeWindowConnectionLost(t *testing.T) {
	clock := newFakeClock()
	path, _ := writePatternFile(t, InlineMax+50_000)
	sink := newReportSink(8)
	policy := policyAt(filepath.Join(t.TempDir(), "inbox"), 30*time.Minute, 5*time.Minute)
	policy.StallTimeout = durationpb.New(10 * time.Minute)
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) { return policy, nil }}
	e := NewEngine(EngineConfig{Local: func() (localpb.LocalClient, string, bool) { return local, "a", true }, clock: clock, OnEvent: sink.onEvent})
	t.Cleanup(e.Close)
	recvPriv, recvPub := channelKeyPair(t)
	var senderPub []byte
	acked := make(chan struct{}, 1)
	h := peerstest.Handlers{Transfer: func(stream localpb.Local_TransferServer) error {
		first, err := stream.Recv()
		if err != nil {
			return err
		}
		if first.GetOpen() == nil {
			return status.Error(codes.InvalidArgument, "a Transfer stream must open first")
		}
		if err := stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Opened{
			Opened: &localpb.TransferOpened{Path: localpb.TransferPath_TRANSFER_PATH_LOCAL},
		}}); err != nil {
			return err
		}
		down, err := stream.Recv()
		if err != nil {
			return err
		}
		rec, err := unmarshalRecord(down.GetRecord())
		if err != nil {
			return err
		}
		start := rec.GetStart()
		secret, err := agreeSecret(recvPriv, senderPub)
		if err != nil {
			return err
		}
		nonce := make([]byte, startNonceBytes)
		session, err := newSealSession(secret, start.GetOfferId(), start.GetNonce(), nonce, false)
		if err != nil {
			return err
		}
		resume, err := session.sealBody(&localpb.SealedBody{Body: &localpb.SealedBody_Resume{Resume: &localpb.TransferResume{}}})
		if err != nil {
			return err
		}
		ready, err := marshalRecord(&localpb.TransferRecord{Record: &localpb.TransferRecord_Ready{Ready: &localpb.TransferReady{Nonce: nonce, Resume: resume}}})
		if err != nil {
			return err
		}
		if err := stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Record{Record: ready}}); err != nil {
			return err
		}
		down, err = stream.Recv()
		if err != nil {
			return err
		}
		rec, err = unmarshalRecord(down.GetRecord())
		if err != nil {
			return err
		}
		if _, err := session.openSealed(rec.GetSealed()); err != nil {
			return err
		}
		_, ackRecord, err := session.seal(&localpb.SealedBody{Body: &localpb.SealedBody_Ack{Ack: &localpb.TransferAck{Offset: BlockSize}}})
		if err != nil {
			return err
		}
		if err := stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Record{Record: ackRecord}}); err != nil {
			return err
		}
		select {
		case acked <- struct{}{}:
		default:
		}
		for {
			if _, err := stream.Recv(); err != nil {
				return nil
			}
		}
	}}
	local.setTransferClient(dialTransferServer(t, h))
	offer, err := e.SendFile(context.Background(), "bob@hostB", path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	sink.next(t) // offer_sent
	e.mu.Lock()
	senderPub = e.entries[offer.OfferID].privateKey.PublicKey().Bytes()
	e.mu.Unlock()
	token := make([]byte, 32)
	accept := &localpb.FileMessage{OfferId: offer.OfferID, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: token, Key: recvPub}}}
	if after := e.Dispatch(&localpb.Delivery{File: accept, SenderUniqueAddress: "bob [bb]@" + testFingerprint}); after != nil {
		after()
	}
	sink.next(t) // accepted
	select {
	case <-acked:
	case <-time.After(5 * time.Second):
		t.Fatal("the receiver did not acknowledge progress")
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		e.mu.Lock()
		ent := e.entries[offer.OfferID]
		moved := ent.acked == BlockSize && ent.state == StateTransferring
		e.mu.Unlock()
		if moved {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the sender did not take the acknowledged progress")
		}
		time.Sleep(time.Millisecond)
	}
	clock.advance(5 * time.Minute)
	awaitState(t, e, offer.OfferID, StateFailed, "connection_lost")
}

func TestChannelBackoffWaitEndsWithTheTransfer(t *testing.T) {
	clock := newFakeClock()
	armed := &armingClock{fakeClock: clock, armed: make(chan time.Duration, 16)}
	e, offerID, _ := lateReadyHarness(t, armed, nil)
	// The first stream never sends Ready. Let its Ready timeout expire, then
	// wait on the engine's clock for the reopen backoff it arms.
	if !waitReadyTimer(t, e, offerID) {
		t.Fatal("the transfer ended before the sender armed its Ready timeout")
	}
	clock.advance(31 * time.Second)
	awaitArmed(t, armed, resendDelay(0))
	if err := e.CancelTransfer(context.Background(), offerID); err != nil {
		t.Fatalf("CancelTransfer: %v", err)
	}
	done := make(chan struct{})
	go func() {
		e.bg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the backoff wait outlived the transfer")
	}
}

// TestChannelTotalLifetimeReceiver checks that the receiver fails as
// connection_lost once the total lifetime passes.
func TestChannelTotalLifetimeReceiver(t *testing.T) {
	clock := newFakeClock()
	raw := channelRaw(InlineMax + 50_000)
	more := make(chan struct{})
	policy := receivePolicy(filepath.Join(t.TempDir(), "inbox2"))
	policy.StallTimeout = durationpb.New(30 * time.Minute)
	r := newChannelReceiverClock(t, clock, policy, raw, func(stream localpb.Local_TransferServer, session *sealSession) error {
		if err := sendData(t, stream, session, raw[:BlockSize], 0); err != nil {
			return err
		}
		<-more
		if err := sendDataAt(t, stream, session, BlockSize, raw[BlockSize:2*BlockSize]); err != nil {
			return err
		}
		for {
			if _, err := stream.Recv(); err != nil {
				return nil
			}
		}
	})
	r.waitVerified(t, BlockSize)
	clock.advance(4 * time.Minute)
	close(more)
	r.waitVerified(t, 2*BlockSize)
	// The total lifetime is 800000/65536 seconds plus files.resume_window.
	clock.advance(71 * time.Second)
	r.e.mu.Lock()
	state := r.e.entries[r.offerID].state
	r.e.mu.Unlock()
	if state == StateFailed {
		t.Fatal("the transfer failed before its total lifetime ended")
	}
	clock.advance(time.Second)
	deadline := time.Now().Add(5 * time.Second)
	for {
		r.e.mu.Lock()
		ent := r.e.entries[r.offerID]
		failed := ent.state == StateFailed && ent.reason == "connection_lost"
		r.e.mu.Unlock()
		if failed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the transfer outlived its total lifetime")
		}
		time.Sleep(time.Millisecond)
	}
	// A terminal state is set before the entry's resources are released;
	// the terminal report is enqueued only after release.
	if ev := r.sink.next(t); ev.Kind != KindFailed || ev.Transfer.State != StateFailed {
		t.Fatalf("receiver report = %v/%v, want failed/failed", ev.Kind, ev.Transfer.State)
	}
	assertPartGone(t, r.dir)
}

func TestResumeExpiredReleasesPartBeforeReport(t *testing.T) {
	t.Run("token_expired", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "inbox")
		e, _, sink := newAcceptedReceiver(t, dir)
		defer e.Close()
		offerID, _, _ := acceptIncoming(t, e)
		sink.next(t) // offered

		e.mu.Lock()
		ent := e.entries[offerID]
		e.mu.Unlock()
		ev := assertReportAfterPartRemoved(t, e, sink, ent, dir, KindExpired, func() {
			e.resumeExpired(ent)
		})
		if ev.Transfer.Reason != "expired" {
			t.Fatalf("report reason = %q, want expired", ev.Transfer.Reason)
		}
	})
	t.Run("connection_lost", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "inbox")
		e, _, sink := newAcceptedReceiver(t, dir)
		defer e.Close()
		offerID, _, _ := acceptIncoming(t, e)
		sink.next(t) // offered

		e.mu.Lock()
		ent := e.entries[offerID]
		e.transitionLocked(ent, StateTransferring, 0)
		e.mu.Unlock()
		ev := assertReportAfterPartRemoved(t, e, sink, ent, dir, KindFailed, func() {
			e.resumeExpired(ent)
		})
		if ev.Transfer.Reason != "connection_lost" {
			t.Fatalf("report reason = %q, want connection_lost", ev.Transfer.Reason)
		}
	})
}

func TestTotalExpiredReleasesPartBeforeReport(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "inbox")
	e, _, sink := newAcceptedReceiver(t, dir)
	defer e.Close()
	offerID, _, _ := acceptIncoming(t, e)
	sink.next(t) // offered

	e.mu.Lock()
	ent := e.entries[offerID]
	e.mu.Unlock()
	ev := assertReportAfterPartRemoved(t, e, sink, ent, dir, KindFailed, func() {
		e.totalExpired(ent)
	})
	if ev.Transfer.Reason != "connection_lost" {
		t.Fatalf("report reason = %q, want connection_lost", ev.Transfer.Reason)
	}
}
