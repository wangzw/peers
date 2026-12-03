package adapter

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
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
			reports := make(chan *localpb.DeliveryReport, 8)
			d := newDispatcher(
				func(context.Context, Delivery) Outcome { return tc.outcome },
				func(r *localpb.DeliveryReport) { reports <- r },
				slog.New(slog.DiscardHandler),
			)
			d.dispatch(&localpb.Delivery{DeliveryId: 7, TimeLimitMs: 5000})
			d.close()

			got := drainReports(reports)
			if len(got) != 1 {
				t.Fatalf("got %d reports, want 1", len(got))
			}
			if got[0].DeliveryId != 7 {
				t.Errorf("delivery id = %d, want 7", got[0].DeliveryId)
			}
			if got[0].Outcome != tc.want {
				t.Errorf("outcome = %v, want %v", got[0].Outcome, tc.want)
			}
			if got[0].Detail != "" {
				t.Errorf("detail = %q, want empty", got[0].Detail)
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
		func(context.Context, Delivery) Outcome {
			delivered <- struct{}{}
			<-release
			return Accepted
		},
		func(r *localpb.DeliveryReport) { reports <- r },
		slog.New(slog.DiscardHandler),
	)
	d.dispatch(&localpb.Delivery{DeliveryId: 11, TimeLimitMs: 30})
	<-delivered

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
	const limit = 60 * time.Millisecond
	elapsed := make(chan time.Duration, 1)
	release := make(chan struct{})
	reports := make(chan *localpb.DeliveryReport, 8)
	d := newDispatcher(
		func(ctx context.Context, _ Delivery) Outcome {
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
	reports := make(chan *localpb.DeliveryReport, 8)
	d := newDispatcher(
		func(context.Context, Delivery) Outcome { panic("boom-marker") },
		func(r *localpb.DeliveryReport) { reports <- r },
		logger,
	)
	d.dispatch(&localpb.Delivery{DeliveryId: 42, TimeLimitMs: 5000})
	d.close()

	got := drainReports(reports)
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
		func(context.Context, Delivery) Outcome { called = true; return Accepted },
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
		func(context.Context, Delivery) Outcome {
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

// TestDispatcherReportsInSettlementOrder checks that reports are made in the
// order the outcomes settle.
func TestDispatcherReportsInSettlementOrder(t *testing.T) {
	releases := []chan struct{}{make(chan struct{}), make(chan struct{}), make(chan struct{})}
	reports := make(chan *localpb.DeliveryReport, 8)
	d := newDispatcher(
		func(_ context.Context, dl Delivery) Outcome {
			<-releases[dl.ID]
			return Accepted
		},
		func(r *localpb.DeliveryReport) { reports <- r },
		slog.New(slog.DiscardHandler),
	)
	for i := range releases {
		d.dispatch(&localpb.Delivery{DeliveryId: uint64(i), TimeLimitMs: 5000})
	}

	for _, id := range []int{2, 0, 1} {
		close(releases[id])
		select {
		case report := <-reports:
			if report.DeliveryId != uint64(id) {
				t.Fatalf("report id = %d, want %d", report.DeliveryId, id)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("no report for delivery %d", id)
		}
	}
	d.close()
}

// TestDispatcherConcurrentDeliveries checks that many concurrent deliveries each
// get one report.
func TestDispatcherConcurrentDeliveries(t *testing.T) {
	const n = 200
	reports := make(chan *localpb.DeliveryReport, n)
	var started sync.WaitGroup
	started.Add(n)
	gate := make(chan struct{})
	d := newDispatcher(
		func(context.Context, Delivery) Outcome {
			started.Done()
			<-gate
			return Accepted
		},
		func(r *localpb.DeliveryReport) { reports <- r },
		slog.New(slog.DiscardHandler),
	)
	for i := 0; i < n; i++ {
		d.dispatch(&localpb.Delivery{DeliveryId: uint64(i + 1), TimeLimitMs: 5000})
	}

	allStarted := make(chan struct{})
	go func() {
		started.Wait()
		close(allStarted)
	}()
	select {
	case <-allStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("not every handler started")
	}

	close(gate)
	d.close()

	got := drainReports(reports)
	if len(got) != n {
		t.Fatalf("got %d reports, want %d", len(got), n)
	}
	seen := make(map[uint64]int, n)
	for _, report := range got {
		seen[report.DeliveryId]++
		if report.Outcome != localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED {
			t.Errorf("delivery %d: outcome = %v, want accepted", report.DeliveryId, report.Outcome)
		}
	}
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
	reports := make(chan *localpb.DeliveryReport, 8)
	d := newDispatcher(
		func(context.Context, Delivery) Outcome { panic("panic-marker") },
		func(r *localpb.DeliveryReport) { reports <- r },
		logger,
	)
	d.dispatch(&localpb.Delivery{DeliveryId: 5, Sender: sender, Text: body, TimeLimitMs: 5000})
	d.close()

	got := drainReports(reports)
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
