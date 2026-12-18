package peers

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// TestDispatcherReportsEachOutcome checks that each outcome a handler returns
// is reported with the event's delivery identifier, and that an outcome it does
// not know is reported uncertain.
func TestDispatcherReportsEachOutcome(t *testing.T) {
	cases := []struct {
		name    string
		outcome Outcome
		want    localpb.DeliveryOutcome
	}{
		{"accepted", Accepted, localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED},
		{"not accepted", NotAccepted, localpb.DeliveryOutcome_DELIVERY_OUTCOME_NOT_ACCEPTED},
		{"uncertain", Uncertain, localpb.DeliveryOutcome_DELIVERY_OUTCOME_UNCERTAIN},
		{"unknown", Outcome(99), localpb.DeliveryOutcome_DELIVERY_OUTCOME_UNCERTAIN},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			entered := make(chan struct{}, 1)
			reports := make(chan *localpb.DeliveryReport, 8)
			d := newDispatcher(
				func(context.Context, Message) Outcome {
					entered <- struct{}{}
					return tc.outcome
				},
				func(r *localpb.DeliveryReport) { reports <- r },
				slog.New(slog.DiscardHandler),
			)
			d.dispatch(&localpb.Delivery{DeliveryId: 7, TimeLimitMs: 5000})

			select {
			case <-entered:
			case <-time.After(2 * time.Second):
				t.Fatal("the handler was not called")
			}
			var report *localpb.DeliveryReport
			select {
			case report = <-reports:
			case <-time.After(2 * time.Second):
				t.Fatal("no report for the delivery")
			}
			d.close()

			if report.DeliveryId != 7 {
				t.Errorf("delivery id = %d, want 7", report.DeliveryId)
			}
			if report.Outcome != tc.want {
				t.Errorf("outcome = %v, want %v", report.Outcome, tc.want)
			}
			if report.Detail != "" {
				t.Errorf("detail = %q, want empty", report.Detail)
			}
		})
	}
}

// TestDispatcherReportsUncertainAtTimeLimit checks that a handler still running
// at the time limit is reported uncertain at the limit exactly once, and that
// its later outcome is discarded.
func TestDispatcherReportsUncertainAtTimeLimit(t *testing.T) {
	release := make(chan struct{})
	delivered := make(chan struct{}, 1)
	reports := make(chan *localpb.DeliveryReport, 8)
	d := newDispatcher(
		func(context.Context, Message) Outcome {
			delivered <- struct{}{}
			<-release
			return Accepted
		},
		func(r *localpb.DeliveryReport) { reports <- r },
		slog.New(slog.DiscardHandler),
	)
	d.dispatch(&localpb.Delivery{DeliveryId: 11, TimeLimitMs: 1000})
	select {
	case <-delivered:
	case <-time.After(2 * time.Second):
		t.Fatal("the handler was not called")
	}

	var report *localpb.DeliveryReport
	select {
	case report = <-reports:
	case <-time.After(2 * time.Second):
		t.Fatal("no report before the deadline")
	}
	if report.DeliveryId != 11 {
		t.Errorf("delivery id = %d, want 11", report.DeliveryId)
	}
	if report.Outcome != localpb.DeliveryOutcome_DELIVERY_OUTCOME_UNCERTAIN {
		t.Errorf("outcome = %v, want uncertain", report.Outcome)
	}
	if report.Detail != "time limit reached" {
		t.Errorf("detail = %q, want %q", report.Detail, "time limit reached")
	}

	close(release)
	d.close()
	select {
	case extra := <-reports:
		t.Fatalf("got a second report %v", extra)
	case <-time.After(50 * time.Millisecond):
	}
}

// TestDispatcherEndsHandlerContextAtTimeLimit checks that the context handed to
// a handler ends about time_limit_ms after the delivery was dispatched.
func TestDispatcherEndsHandlerContextAtTimeLimit(t *testing.T) {
	const limit = 1000 * time.Millisecond
	elapsed := make(chan time.Duration, 1)
	release := make(chan struct{})
	reports := make(chan *localpb.DeliveryReport, 8)
	d := newDispatcher(
		func(ctx context.Context, _ Message) Outcome {
			start := time.Now()
			<-ctx.Done()
			elapsed <- time.Since(start)
			<-release
			return Accepted
		},
		func(r *localpb.DeliveryReport) { reports <- r },
		slog.New(slog.DiscardHandler),
	)
	d.dispatch(&localpb.Delivery{DeliveryId: 12, TimeLimitMs: uint32(limit / time.Millisecond)})

	select {
	case got := <-elapsed:
		if got < limit/2 {
			t.Errorf("handler context ended after %v, want about %v", got, limit)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("handler context did not end")
	}
	select {
	case report := <-reports:
		if report.Outcome != localpb.DeliveryOutcome_DELIVERY_OUTCOME_UNCERTAIN {
			t.Errorf("outcome = %v, want uncertain", report.Outcome)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no report")
	}
	close(release)
	d.close()
}

// TestDispatcherReportsPanicWithLog checks that a panicking handler is reported
// uncertain and that the panic is logged.
func TestDispatcherReportsPanicWithLog(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	panicked := make(chan struct{})
	reports := make(chan *localpb.DeliveryReport, 8)
	d := newDispatcher(
		func(context.Context, Message) Outcome {
			close(panicked)
			panic("boom-marker")
		},
		func(r *localpb.DeliveryReport) { reports <- r },
		logger,
	)
	d.dispatch(&localpb.Delivery{DeliveryId: 42, TimeLimitMs: 5000})
	select {
	case <-panicked:
	case <-time.After(2 * time.Second):
		t.Fatal("the handler was not called")
	}

	got := drainReports(reports)
	for len(got) == 0 {
		select {
		case report := <-reports:
			got = append(got, report)
		case <-time.After(2 * time.Second):
			t.Fatal("no report for the panicking handler")
		}
	}
	d.close()
	if len(got) != 1 {
		t.Fatalf("got %d reports, want 1", len(got))
	}
	if got[0].Outcome != localpb.DeliveryOutcome_DELIVERY_OUTCOME_UNCERTAIN {
		t.Errorf("outcome = %v, want uncertain", got[0].Outcome)
	}
	if got[0].Detail != "handler panicked" {
		t.Errorf("detail = %q, want %q", got[0].Detail, "handler panicked")
	}
	out := logs.String()
	if !strings.Contains(out, "delivery handler panicked") {
		t.Errorf("log does not name the panic: %s", out)
	}
	if !strings.Contains(out, "boom-marker") {
		t.Errorf("log does not carry the panic value: %s", out)
	}
}

// TestDispatcherReportsDeliveryAfterClose checks that a delivery dispatched
// after close is reported not accepted without calling the handler.
func TestDispatcherReportsDeliveryAfterClose(t *testing.T) {
	called := false
	reports := make(chan *localpb.DeliveryReport, 8)
	d := newDispatcher(
		func(context.Context, Message) Outcome { called = true; return Accepted },
		func(r *localpb.DeliveryReport) { reports <- r },
		slog.New(slog.DiscardHandler),
	)
	d.close()
	d.dispatch(&localpb.Delivery{DeliveryId: 9, TimeLimitMs: 5000})

	if called {
		t.Error("handler was called after close")
	}
	got := drainReports(reports)
	if len(got) != 1 {
		t.Fatalf("got %d reports, want 1", len(got))
	}
	if got[0].DeliveryId != 9 {
		t.Errorf("delivery id = %d, want 9", got[0].DeliveryId)
	}
	if got[0].Outcome != localpb.DeliveryOutcome_DELIVERY_OUTCOME_NOT_ACCEPTED {
		t.Errorf("outcome = %v, want not accepted", got[0].Outcome)
	}
	if got[0].Detail != "closing" {
		t.Errorf("detail = %q, want %q", got[0].Detail, "closing")
	}
}

// TestDispatcherCloseWaitsForPendingDeliveries checks that close returns only
// after a delivery dispatched before it has been reported.
func TestDispatcherCloseWaitsForPendingDeliveries(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	reports := make(chan *localpb.DeliveryReport, 8)
	d := newDispatcher(
		func(context.Context, Message) Outcome {
			close(started)
			<-release
			return Accepted
		},
		func(r *localpb.DeliveryReport) { reports <- r },
		slog.New(slog.DiscardHandler),
	)
	d.dispatch(&localpb.Delivery{DeliveryId: 3, TimeLimitMs: 5000})
	<-started

	closed := make(chan struct{})
	go func() {
		d.close()
		close(closed)
	}()
	select {
	case <-closed:
		t.Fatal("close returned before the pending delivery was reported")
	case <-time.After(50 * time.Millisecond):
	}

	close(release)
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("close did not return")
	}
	got := drainReports(reports)
	if len(got) != 1 {
		t.Fatalf("got %d reports, want 1", len(got))
	}
	if got[0].DeliveryId != 3 || got[0].Outcome != localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED {
		t.Errorf("report = %v, want delivery 3 accepted", got[0])
	}
}

// TestDispatcherDeliversInDispatchOrder checks that deliveries dispatched back
// to back reach the handler one at a time, in the order they were dispatched,
// and that their reports follow the same order.
func TestDispatcherDeliversInDispatchOrder(t *testing.T) {
	const rounds = 200
	for round := 0; round < rounds; round++ {
		gate := make(chan struct{})
		entered := make(chan string, 2)
		reports := make(chan *localpb.DeliveryReport, 2)
		d := newDispatcher(
			func(_ context.Context, dl Message) Outcome {
				<-gate
				entered <- dl.ID
				return Accepted
			},
			func(r *localpb.DeliveryReport) { reports <- r },
			slog.New(slog.DiscardHandler),
		)
		d.dispatch(&localpb.Delivery{DeliveryId: 1, MessageId: "1", TimeLimitMs: 5000})
		d.dispatch(&localpb.Delivery{DeliveryId: 2, MessageId: "2", TimeLimitMs: 5000})
		close(gate)

		got := make([]string, 0, 2)
		for len(got) < 2 {
			select {
			case id := <-entered:
				got = append(got, id)
			case <-time.After(2 * time.Second):
				t.Fatalf("round %d: only %v reached the handler", round, got)
			}
		}
		if got[0] != "1" || got[1] != "2" {
			t.Fatalf("round %d: handler order = %v, want [1 2]", round, got)
		}
		for want := uint64(1); want <= 2; want++ {
			select {
			case report := <-reports:
				if report.DeliveryId != want {
					t.Fatalf("round %d: report id = %d, want %d", round, report.DeliveryId, want)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("round %d: no report for delivery %d", round, want)
			}
		}
		d.close()
	}
}

// TestDispatcherDispatchDoesNotBlock checks that dispatch returns while the
// handler of an earlier delivery is still running.
func TestDispatcherDispatchDoesNotBlock(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	reports := make(chan *localpb.DeliveryReport, 2)
	d := newDispatcher(
		func(context.Context, Message) Outcome {
			close(started)
			<-release
			return Accepted
		},
		func(r *localpb.DeliveryReport) { reports <- r },
		slog.New(slog.DiscardHandler),
	)
	d.dispatch(&localpb.Delivery{DeliveryId: 1, TimeLimitMs: 5000})
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("the first handler did not start")
	}

	dispatched := make(chan struct{})
	go func() {
		d.dispatch(&localpb.Delivery{DeliveryId: 2, TimeLimitMs: 5000})
		close(dispatched)
	}()
	select {
	case <-dispatched:
	case <-time.After(2 * time.Second):
		t.Fatal("dispatch blocked while an earlier delivery ran")
	}

	close(release)
	d.close()
}

// TestDispatcherNotAcceptedPastTimeLimitWhileQueued checks that a delivery whose
// time limit passes while it waits behind an earlier one is reported not
// accepted, with a detail saying it waited past its time limit, and that its
// handler is not called.
func TestDispatcherNotAcceptedPastTimeLimitWhileQueued(t *testing.T) {
	const limit = 30 * time.Millisecond
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	secondCalled := make(chan struct{}, 1)
	reports := make(chan *localpb.DeliveryReport, 2)
	d := newDispatcher(
		func(_ context.Context, dl Message) Outcome {
			if dl.ID == "1" {
				close(firstStarted)
				<-releaseFirst
				return Accepted
			}
			secondCalled <- struct{}{}
			return Accepted
		},
		func(r *localpb.DeliveryReport) { reports <- r },
		slog.New(slog.DiscardHandler),
	)
	d.dispatch(&localpb.Delivery{DeliveryId: 1, MessageId: "1", TimeLimitMs: 5000})
	select {
	case <-firstStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("the first handler did not start")
	}

	queuedAt := time.Now()
	d.dispatch(&localpb.Delivery{DeliveryId: 2, MessageId: "2", TimeLimitMs: uint32(limit / time.Millisecond)})
	// Wait until the second delivery's time limit has certainly passed; this
	// waits on the limit itself, not for the code to catch up.
	<-time.After(time.Until(queuedAt.Add(limit + 50*time.Millisecond)))
	close(releaseFirst)

	got := map[uint64]*localpb.DeliveryReport{}
	for len(got) < 2 {
		select {
		case report := <-reports:
			got[report.DeliveryId] = report
		case <-time.After(2 * time.Second):
			t.Fatalf("got reports %v, want one for each delivery", got)
		}
	}
	first, ok := got[1]
	if !ok {
		t.Fatalf("no report for delivery 1, got %v", got)
	}
	if first.Outcome != localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED {
		t.Errorf("delivery 1 outcome = %v, want accepted", first.Outcome)
	}
	second, ok := got[2]
	if !ok {
		t.Fatalf("no report for delivery 2, got %v", got)
	}
	if second.Outcome != localpb.DeliveryOutcome_DELIVERY_OUTCOME_NOT_ACCEPTED {
		t.Errorf("delivery 2 outcome = %v, want not accepted", second.Outcome)
	}
	if !strings.Contains(second.Detail, "time limit") {
		t.Errorf("delivery 2 detail = %q, want it to say it waited past its time limit", second.Detail)
	}
	select {
	case <-secondCalled:
		t.Error("the handler was called for a delivery whose time limit passed while it waited")
	default:
	}
	d.close()
}

// TestDispatcherReportsNotAcceptedBeforeDeadline checks that a handler's
// not-accepted outcome before the time limit is the reported outcome.
func TestDispatcherReportsNotAcceptedBeforeDeadline(t *testing.T) {
	reports := make(chan *localpb.DeliveryReport, 1)
	d := newDispatcher(
		func(context.Context, Message) Outcome { return NotAccepted },
		func(r *localpb.DeliveryReport) { reports <- r },
		slog.New(slog.DiscardHandler),
	)
	d.dispatch(&localpb.Delivery{DeliveryId: 3, TimeLimitMs: 5000})
	select {
	case report := <-reports:
		if report.Outcome != localpb.DeliveryOutcome_DELIVERY_OUTCOME_NOT_ACCEPTED {
			t.Errorf("outcome = %v, want not accepted", report.Outcome)
		}
		if report.Detail != "" {
			t.Errorf("detail = %q, want empty", report.Detail)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no report")
	}
	d.close()
}

// TestDispatcherCloseSettlesQueuedWithoutCallingHandler checks that close waits
// for the delivery in progress and settles every queued delivery not accepted
// without calling its handler.
func TestDispatcherCloseSettlesQueuedWithoutCallingHandler(t *testing.T) {
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	called := make(chan string, 4)
	reports := make(chan *localpb.DeliveryReport, 4)
	d := newDispatcher(
		func(_ context.Context, dl Message) Outcome {
			called <- dl.ID
			if dl.ID == "1" {
				close(firstStarted)
				<-releaseFirst
			}
			return Accepted
		},
		func(r *localpb.DeliveryReport) { reports <- r },
		slog.New(slog.DiscardHandler),
	)
	d.dispatch(&localpb.Delivery{DeliveryId: 1, MessageId: "1", TimeLimitMs: 5000})
	select {
	case <-firstStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("the first handler did not start")
	}
	d.dispatch(&localpb.Delivery{DeliveryId: 2, MessageId: "2", TimeLimitMs: 5000})

	closed := make(chan struct{})
	go func() {
		d.close()
		close(closed)
	}()
	select {
	case <-closed:
		t.Fatal("close returned before the delivery in progress was released")
	case <-time.After(50 * time.Millisecond):
	}
	close(releaseFirst)
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("close did not return")
	}

	got := map[uint64]*localpb.DeliveryReport{}
	for len(got) < 2 {
		select {
		case report := <-reports:
			got[report.DeliveryId] = report
		case <-time.After(2 * time.Second):
			t.Fatalf("got reports %v, want one for each delivery", got)
		}
	}
	first, ok := got[1]
	if !ok {
		t.Fatalf("no report for delivery 1, got %v", got)
	}
	if first.Outcome != localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED {
		t.Errorf("delivery 1 outcome = %v, want accepted", first.Outcome)
	}
	second, ok := got[2]
	if !ok {
		t.Fatalf("no report for delivery 2, got %v", got)
	}
	if second.Outcome != localpb.DeliveryOutcome_DELIVERY_OUTCOME_NOT_ACCEPTED {
		t.Errorf("delivery 2 outcome = %v, want not accepted", second.Outcome)
	}
	if second.Detail != "closing" {
		t.Errorf("delivery 2 detail = %q, want %q", second.Detail, "closing")
	}
	for len(called) > 0 {
		if id := <-called; id == "2" {
			t.Error("the handler was called for a delivery settled by close")
		}
	}
}

// TestDispatcherPanicDoesNotStopQueue checks that a panicking handler is
// reported uncertain and that the next queued delivery still runs.
func TestDispatcherPanicDoesNotStopQueue(t *testing.T) {
	reports := make(chan *localpb.DeliveryReport, 2)
	d := newDispatcher(
		func(_ context.Context, dl Message) Outcome {
			if dl.ID == "1" {
				panic("queue-panic-marker")
			}
			return Accepted
		},
		func(r *localpb.DeliveryReport) { reports <- r },
		slog.New(slog.DiscardHandler),
	)
	d.dispatch(&localpb.Delivery{DeliveryId: 1, MessageId: "1", TimeLimitMs: 5000})
	d.dispatch(&localpb.Delivery{DeliveryId: 2, MessageId: "2", TimeLimitMs: 5000})

	got := map[uint64]*localpb.DeliveryReport{}
	for len(got) < 2 {
		select {
		case report := <-reports:
			got[report.DeliveryId] = report
		case <-time.After(2 * time.Second):
			t.Fatalf("got reports %v, want one for each delivery", got)
		}
	}
	first, ok := got[1]
	if !ok {
		t.Fatalf("no report for delivery 1, got %v", got)
	}
	if first.Outcome != localpb.DeliveryOutcome_DELIVERY_OUTCOME_UNCERTAIN {
		t.Errorf("panicking delivery outcome = %v, want uncertain", first.Outcome)
	}
	if first.Detail != "handler panicked" {
		t.Errorf("panicking delivery detail = %q, want %q", first.Detail, "handler panicked")
	}
	second, ok := got[2]
	if !ok {
		t.Fatalf("no report for delivery 2, got %v", got)
	}
	if second.Outcome != localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED {
		t.Errorf("delivery after the panic = %v, want accepted", second.Outcome)
	}
	d.close()
}

// TestDispatcherManyDeliveriesEachReportedOnce checks that many deliveries each
// get exactly one report.
func TestDispatcherManyDeliveriesEachReportedOnce(t *testing.T) {
	const n = 200
	reports := make(chan *localpb.DeliveryReport, n)
	d := newDispatcher(
		func(context.Context, Message) Outcome { return Accepted },
		func(r *localpb.DeliveryReport) { reports <- r },
		slog.New(slog.DiscardHandler),
	)
	for i := 0; i < n; i++ {
		d.dispatch(&localpb.Delivery{DeliveryId: uint64(i + 1), TimeLimitMs: 5000})
	}

	seen := make(map[uint64]int, n)
	for len(seen) < n {
		select {
		case report := <-reports:
			seen[report.DeliveryId]++
			if report.Outcome != localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED {
				t.Errorf("delivery %d: outcome = %v, want accepted", report.DeliveryId, report.Outcome)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("got %d reports, want %d", len(seen), n)
		}
	}
	d.close()
	for id, count := range seen {
		if count != 1 {
			t.Errorf("delivery %d: %d reports, want 1", id, count)
		}
	}
}

// TestDispatcherNeverLogsBody checks that neither the report nor a log record
// carries the message body or sender.
func TestDispatcherNeverLogsBody(t *testing.T) {
	const (
		body   = "body-marker-3f1c"
		sender = "sender-marker-8a2d"
	)
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	panicked := make(chan struct{})
	reports := make(chan *localpb.DeliveryReport, 8)
	d := newDispatcher(
		func(context.Context, Message) Outcome {
			close(panicked)
			panic("panic-marker")
		},
		func(r *localpb.DeliveryReport) { reports <- r },
		logger,
	)
	d.dispatch(&localpb.Delivery{DeliveryId: 5, Sender: sender, Text: body, TimeLimitMs: 5000})
	select {
	case <-panicked:
	case <-time.After(2 * time.Second):
		t.Fatal("the handler was not called")
	}

	var got []*localpb.DeliveryReport
	for len(got) == 0 {
		select {
		case report := <-reports:
			got = append(got, report)
		case <-time.After(2 * time.Second):
			t.Fatal("no report for the panicking handler")
		}
	}
	d.close()
	if len(got) != 1 {
		t.Fatalf("got %d reports, want 1", len(got))
	}
	for _, report := range got {
		if strings.Contains(report.Detail, body) || strings.Contains(report.Detail, sender) {
			t.Errorf("report detail carries the message: %q", report.Detail)
		}
	}
	out := logs.String()
	if strings.Contains(out, body) {
		t.Errorf("log carries the message body: %s", out)
	}
	if strings.Contains(out, sender) {
		t.Errorf("log carries the sender: %s", out)
	}
}

func drainReports(reports <-chan *localpb.DeliveryReport) []*localpb.DeliveryReport {
	var got []*localpb.DeliveryReport
	for {
		select {
		case report := <-reports:
			got = append(got, report)
		default:
			return got
		}
	}
}

// TestDispatcherHandsFileDeliveryToEngine checks that a file delivery goes to
// the file handler, never the text handler, is reported ACCEPTED, and runs the
// engine's answer after the report.
func TestDispatcherHandsFileDeliveryToEngine(t *testing.T) {
	reports := make(chan *localpb.DeliveryReport, 4)
	called := make(chan *localpb.Delivery, 1)
	after := make(chan struct{}, 1)
	d := newDispatcherWithAccepted(
		func(context.Context, Message) Outcome {
			t.Error("the text handler was called for a file delivery")
			return Accepted
		},
		nil,
		func(ev *localpb.Delivery) func() {
			called <- ev
			return func() { after <- struct{}{} }
		},
		func(r *localpb.DeliveryReport) { reports <- r },
		slog.New(slog.DiscardHandler),
	)
	defer d.close()

	fm := &localpb.FileMessage{OfferId: "11111111-1111-4111-8111-111111111111", Kind: &localpb.FileMessage_Result{Result: &localpb.FileResult{Outcome: "completed"}}}
	d.dispatch(&localpb.Delivery{DeliveryId: 5, TimeLimitMs: 5000, File: fm})

	select {
	case ev := <-called:
		if ev.GetFile().GetOfferId() != fm.GetOfferId() {
			t.Errorf("file handler got offer %q", ev.GetFile().GetOfferId())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the file handler was not called")
	}
	select {
	case r := <-reports:
		if r.GetDeliveryId() != 5 || r.GetOutcome() != localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED {
			t.Errorf("report = %+v, want delivery 5 ACCEPTED", r)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the file delivery was not reported")
	}
	select {
	case <-after:
	case <-time.After(2 * time.Second):
		t.Fatal("the engine's answer did not run")
	}
}
