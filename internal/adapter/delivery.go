package adapter

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
)

// Delivery is one message a Broker hands to an adapter over its registration
// stream.
type Delivery struct {
	// ID is the Broker's identifier of the delivery within its stream.
	ID uint64
	// MessageID is the message's canonical UUID.
	MessageID string
	// Sender is the sender's agent address as the receiving Broker sees it.
	Sender string
	// Text is the message body as sent.
	Text string
}

// Outcome is an adapter's answer about one delivery.
type Outcome int

const (
	// Accepted means the adapter handed the message on and is answerable for it.
	Accepted Outcome = iota + 1
	// NotAccepted means the message certainly was not handed on.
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

// dispatcher hands one registration's deliveries to its handler one at a time,
// in the order dispatch was called.
type dispatcher struct {
	deliver func(ctx context.Context, d Delivery) Outcome
	report  func(*localpb.DeliveryReport)
	log     *slog.Logger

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

func newDispatcher(deliver func(ctx context.Context, d Delivery) Outcome, report func(*localpb.DeliveryReport), log *slog.Logger) *dispatcher {
	if log == nil {
		log = slog.Default()
	}
	d := &dispatcher{
		deliver:    deliver,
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
		default:
			d.handOff(q)
		}
	}
}

// handOff calls the handler for one delivery and reports its outcome, at the
// deadline when the handler has not returned by then.
func (d *dispatcher) handOff(q *queuedDelivery) {
	ev := q.ev
	dl := Delivery{ID: ev.DeliveryId, MessageID: ev.MessageId, Sender: ev.Sender, Text: ev.Text}
	ctx, cancel := context.WithDeadline(context.Background(), q.deadline)
	defer cancel()

	done := make(chan deliveryResult, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				d.log.Error("delivery handler panicked", "delivery_id", ev.DeliveryId, "panic", r)
				done <- deliveryResult{outcome: Uncertain, detail: detailHandlerPanicked}
			}
		}()
		done <- deliveryResult{outcome: d.deliver(ctx, dl)}
	}()

	select {
	case r := <-done:
		d.settle(ev.DeliveryId, protoOutcome(r.outcome), r.detail)
	case <-ctx.Done():
		// A handler that returned as the deadline passed still has its own
		// outcome reported.
		select {
		case r := <-done:
			d.settle(ev.DeliveryId, protoOutcome(r.outcome), r.detail)
		default:
			d.settle(ev.DeliveryId, localpb.DeliveryOutcome_DELIVERY_OUTCOME_UNCERTAIN, detailTimeLimitReached)
		}
	}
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
