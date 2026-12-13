package peers

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// Message is one message a Broker hands to a Handler over a registration
// stream.
type Message struct {
	// ID is the message's canonical UUID.
	ID string
	// From is the sender's address, name@alias#<fingerprint prefix>.
	From string
	// Text is the message body as sent.
	Text string
}

// Outcome is a Handler's answer about one message.
type Outcome int

const (
	// Accepted means the program took responsibility for the message.
	Accepted Outcome = iota + 1
	// NotAccepted means the message certainly went nowhere, so the Broker may
	// hand it again.
	NotAccepted
	// Uncertain means anything else; the sender's result is Delivery unknown.
	Uncertain
)

const (
	detailClosing             = "closing"
	detailWaitedPastTimeLimit = "waited past its time limit"
	detailTimeLimitReached    = "time limit reached"
	detailHandlerPanicked     = "handler panicked"
)

// dispatcher hands one agent's messages to its handler one at a time, in the
// order dispatch was called.
type dispatcher struct {
	deliver  func(ctx context.Context, m Message) Outcome
	accepted func(ctx context.Context, m Message)
	file     func(ev *localpb.Delivery) func()
	report   func(*localpb.DeliveryReport)
	log      *slog.Logger

	mu      sync.Mutex
	closing bool
	queue   []*queuedDelivery

	wake       chan struct{}
	workerDone chan struct{}

	reportMu sync.Mutex
}

// queuedDelivery is one delivery waiting for its turn, with the time at which
// its report is due.
type queuedDelivery struct {
	ev       *localpb.Delivery
	deadline time.Time
}

func newDispatcher(deliver func(ctx context.Context, m Message) Outcome, report func(*localpb.DeliveryReport), log *slog.Logger) *dispatcher {
	return newDispatcherWithAccepted(deliver, nil, nil, report, log)
}

// newDispatcherWithAccepted builds a dispatcher that also calls accepted for
// each delivery it reports Accepted, before the report is sent, and hands a
// file delivery to file instead of deliver. file's returned function runs after
// the delivery is reported.
func newDispatcherWithAccepted(deliver func(ctx context.Context, m Message) Outcome, accepted func(ctx context.Context, m Message), file func(ev *localpb.Delivery) func(), report func(*localpb.DeliveryReport), log *slog.Logger) *dispatcher {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	d := &dispatcher{
		deliver:    deliver,
		accepted:   accepted,
		file:       file,
		report:     report,
		log:        log,
		wake:       make(chan struct{}, 1),
		workerDone: make(chan struct{}),
	}
	go d.run()
	return d
}

func (d *dispatcher) dispatch(ev *localpb.Delivery) {
	q := &queuedDelivery{
		ev:       ev,
		deadline: time.Now().Add(time.Duration(ev.TimeLimitMs) * time.Millisecond),
	}

	d.mu.Lock()
	if d.closing {
		d.mu.Unlock()
		d.settle(ev.DeliveryId, localpb.DeliveryOutcome_DELIVERY_OUTCOME_NOT_ACCEPTED, detailClosing)
		return
	}
	d.queue = append(d.queue, q)
	d.mu.Unlock()
	d.signal()
}

// run hands the queued deliveries to the handler one at a time. It ends once
// the dispatcher is closing and its queue is empty.
func (d *dispatcher) run() {
	defer close(d.workerDone)
	for {
		d.mu.Lock()
		if len(d.queue) == 0 {
			if d.closing {
				d.mu.Unlock()
				return
			}
			d.mu.Unlock()
			<-d.wake
			continue
		}
		q := d.queue[0]
		d.queue = d.queue[1:]
		closing := d.closing
		d.mu.Unlock()

		switch {
		case closing:
			d.settle(q.ev.DeliveryId, localpb.DeliveryOutcome_DELIVERY_OUTCOME_NOT_ACCEPTED, detailClosing)
		case !time.Now().Before(q.deadline):
			d.settle(q.ev.DeliveryId, localpb.DeliveryOutcome_DELIVERY_OUTCOME_NOT_ACCEPTED, detailWaitedPastTimeLimit)
		case q.ev.GetFile() != nil:
			d.handOffFile(q)
		default:
			d.handOff(q)
		}
	}
}

// handOffFile hands one file delivery to the engine and reports it accepted
// once the engine acted on it; the engine's answer runs after the report.
func (d *dispatcher) handOffFile(q *queuedDelivery) {
	ev := q.ev
	var after func()
	if d.file != nil {
		after = d.file(ev)
	}
	d.settle(ev.DeliveryId, localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED, "")
	if after != nil {
		go after()
	}
}

// handOff calls the handler for one delivery and reports its outcome, at the
// deadline when the handler has not returned by then.
func (d *dispatcher) handOff(q *queuedDelivery) {
	ev := q.ev
	m := Message{ID: ev.MessageId, From: ev.Sender, Text: ev.Text}
	ctx, cancel := context.WithDeadline(context.Background(), q.deadline)
	defer cancel()

	done := make(chan deliveryResult, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				d.log.Error("delivery handler panicked", "message_id", ev.MessageId, "panic", r)
				done <- deliveryResult{outcome: Uncertain, detail: detailHandlerPanicked}
			}
		}()
		done <- deliveryResult{outcome: d.deliver(ctx, m)}
	}()

	select {
	case r := <-done:
		d.reportOutcome(ctx, m, ev, r)
	case <-ctx.Done():
		// A handler that returned as the deadline passed still has its own
		// outcome reported.
		select {
		case r := <-done:
			d.reportOutcome(ctx, m, ev, r)
		default:
			d.settle(ev.DeliveryId, localpb.DeliveryOutcome_DELIVERY_OUTCOME_UNCERTAIN, detailTimeLimitReached)
		}
	}
}

// reportOutcome records an accepted message before its report is sent and then
// reports the handler's own outcome.
func (d *dispatcher) reportOutcome(ctx context.Context, m Message, ev *localpb.Delivery, r deliveryResult) {
	if r.outcome == Accepted && d.accepted != nil {
		d.accepted(ctx, m)
	}
	d.settle(ev.DeliveryId, protoOutcome(r.outcome), r.detail)
}

func (d *dispatcher) signal() {
	select {
	case d.wake <- struct{}{}:
	default:
	}
}

// markClosing makes every later dispatch report the delivery not accepted
// without calling the handler, and makes the worker settle the queued
// deliveries the same way. It does not wait for the delivery in progress.
func (d *dispatcher) markClosing() {
	d.mu.Lock()
	d.closing = true
	d.mu.Unlock()
	d.signal()
}

func (d *dispatcher) close() {
	d.markClosing()
	<-d.workerDone
}

type deliveryResult struct {
	outcome Outcome
	detail  string
}

func (d *dispatcher) settle(id uint64, outcome localpb.DeliveryOutcome, detail string) {
	d.reportMu.Lock()
	defer d.reportMu.Unlock()
	d.report(&localpb.DeliveryReport{DeliveryId: id, Outcome: outcome, Detail: detail})
}

func protoOutcome(o Outcome) localpb.DeliveryOutcome {
	switch o {
	case Accepted:
		return localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED
	case NotAccepted:
		return localpb.DeliveryOutcome_DELIVERY_OUTCOME_NOT_ACCEPTED
	default:
		return localpb.DeliveryOutcome_DELIVERY_OUTCOME_UNCERTAIN
	}
}
