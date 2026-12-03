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

type dispatcher struct {
	deliver func(ctx context.Context, d Delivery) Outcome
	report  func(*localpb.DeliveryReport)
	log     *slog.Logger

	mu       sync.Mutex
	closing  bool
	wg       sync.WaitGroup
	reportMu sync.Mutex
}

func newDispatcher(deliver func(ctx context.Context, d Delivery) Outcome, report func(*localpb.DeliveryReport), log *slog.Logger) *dispatcher {
	if log == nil {
		log = slog.Default()
	}
	return &dispatcher{deliver: deliver, report: report, log: log}
}

func (d *dispatcher) dispatch(ev *localpb.Delivery) {
	deadline := time.Now().Add(time.Duration(ev.TimeLimitMs) * time.Millisecond)

	d.mu.Lock()
	if d.closing {
		d.mu.Unlock()
		d.settle(ev.DeliveryId, localpb.DeliveryOutcome_DELIVERY_OUTCOME_NOT_ACCEPTED, "closing")
		return
	}
	d.wg.Add(1)
	d.mu.Unlock()

	dl := Delivery{ID: ev.DeliveryId, MessageID: ev.MessageId, Sender: ev.Sender, Text: ev.Text}
	ctx, cancel := context.WithDeadline(context.Background(), deadline)

	go func() {
		defer d.wg.Done()
		defer cancel()

		done := make(chan deliveryResult, 1)
		go func() {
			defer func() {
				if r := recover(); r != nil {
					d.log.Error("delivery handler panicked", "delivery_id", ev.DeliveryId, "panic", r)
					done <- deliveryResult{outcome: Uncertain, detail: "handler panicked"}
				}
			}()
			done <- deliveryResult{outcome: d.deliver(ctx, dl)}
		}()

		select {
		case r := <-done:
			d.settle(ev.DeliveryId, protoOutcome(r.outcome), r.detail)
		case <-ctx.Done():
			d.settle(ev.DeliveryId, localpb.DeliveryOutcome_DELIVERY_OUTCOME_UNCERTAIN, "time limit reached")
		}
	}()
}

// markClosing makes every later dispatch report the delivery not accepted
// without calling the handler. It does not wait for the deliveries already
// dispatched.
func (d *dispatcher) markClosing() {
	d.mu.Lock()
	d.closing = true
	d.mu.Unlock()
}

func (d *dispatcher) close() {
	d.markClosing()
	d.wg.Wait()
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
