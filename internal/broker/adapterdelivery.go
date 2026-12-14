package broker

import (
	"context"
	"sync"
	"time"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// Event names for the delivery reports an adapter sends back.
const (
	EvDeliveryReport        = "delivery_report"
	EvDeliveryReportIgnored = "delivery_report_ignored"
)

const (
	// adapterHandoffGrace is the margin kept from an attempt's duration: the
	// adapter must report within the duration minus this grace, and an attempt
	// whose duration is not above it is not made.
	adapterHandoffGrace  = 250 * time.Millisecond
	adapterDeliveryLimit = 64
)

// adapterHandoff implements handoff for an agent registered through
// RegisterAgent. Each call chooses the earliest attached open registration.
type adapterHandoff struct {
	broker *Broker
	id     AgentID
	// uid is the account the snapshot was taken for; an agent of another
	// account that later holds id is not the one the delivery was resolved to.
	uid uint32
}

// Hand makes one delivery attempt against the agent's earliest open
// registration.
func (h adapterHandoff) Hand(ctx context.Context, sig, text, msgID string, duration time.Duration) handResult {
	if duration <= adapterHandoffGrace {
		return handNotWritten
	}
	h.broker.mu.Lock()
	a, ok := h.broker.agents[h.id]
	if !ok || a.caller.UID != h.uid {
		h.broker.mu.Unlock()
		return handGone
	}
	if len(a.regs) == 0 {
		h.broker.mu.Unlock()
		return handNotWritten
	}
	reg := a.regs[0]
	h.broker.mu.Unlock()
	return reg.hand(ctx, sig, text, msgID, duration)
}

// fileHandoffMessage is one file message to hand to an adapter.
type fileHandoffMessage struct {
	// Sig is the sender field this Broker composes.
	Sig string
	// MessageID is the delivery's message id.
	MessageID string
	// File is the file message; the delivery's text is then empty.
	File *localpb.FileMessage
	// SenderUniqueAddress is the sender's unique address with the sender's
	// Broker's full fingerprint, set on a file message.
	SenderUniqueAddress string
	// SenderFingerprint is the sender's Broker's full fingerprint: the link the
	// offer arrived on, or this Broker's own for a local offer.
	SenderFingerprint [32]byte
	// SenderID is the sending agent's full ID, set on an offer.
	SenderID string
	// SenderAllowed is set on an offer: whether files.accept_from admits the
	// sender. The hand-off evaluates it; callers do not set it.
	SenderAllowed bool
}

// HandFile makes one file delivery attempt against the agent's earliest open
// registration.
func (h adapterHandoff) HandFile(ctx context.Context, msg fileHandoffMessage, duration time.Duration) handResult {
	if duration <= adapterHandoffGrace {
		return handNotWritten
	}
	// An offer carries the evaluation of files.accept_from this Broker makes as it
	// hands it over; every other kind carries false, as before.
	if msg.File.GetOffer() != nil {
		msg.SenderAllowed = h.senderAllowed(msg.SenderFingerprint, msg.SenderID)
	}
	h.broker.mu.Lock()
	a, ok := h.broker.agents[h.id]
	if !ok || a.caller.UID != h.uid {
		h.broker.mu.Unlock()
		return handGone
	}
	if len(a.regs) == 0 {
		h.broker.mu.Unlock()
		return handNotWritten
	}
	reg := a.regs[0]
	h.broker.mu.Unlock()
	return reg.handFile(ctx, msg, duration)
}

// senderAllowed evaluates files.accept_from for the sender of an offer. A Broker
// without its policy admits no sender.
func (h adapterHandoff) senderAllowed(senderFP [32]byte, senderID string) bool {
	if h.broker == nil || h.broker.acceptFrom == nil {
		return false
	}
	return h.broker.acceptFrom.allows(senderFP, senderID)
}

// handedDelivery is one delivery attempt a registration has queued, and perhaps
// begun sending, and whose report it is waiting for. All fields except result
// are guarded by adapterReg.deliveryMu; result is written before done closes.
type handedDelivery struct {
	id      uint64
	done    chan struct{}
	result  handResult
	handed  bool
	settled bool
}

// hand makes one attempt: it queues the delivery and waits for the adapter's
// report, the attempt's duration or the caller's cancellation.
func (c *adapterReg) hand(ctx context.Context, sig, text, msgID string, duration time.Duration) handResult {
	p, ok := c.startDelivery(sig, text, msgID, duration)
	if !ok {
		return c.notStarted()
	}
	return c.waitDelivery(ctx, p, duration)
}

// handFile makes one file delivery attempt, like hand.
func (c *adapterReg) handFile(ctx context.Context, msg fileHandoffMessage, duration time.Duration) handResult {
	p, ok := c.startFileDelivery(msg, duration)
	if !ok {
		return c.notStarted()
	}
	return c.waitDelivery(ctx, p, duration)
}

func (c *adapterReg) notStarted() handResult {
	c.deliveryMu.Lock()
	gone := c.deliveryGone
	c.deliveryMu.Unlock()
	if gone {
		return handGone
	}
	return handNotWritten
}

func (c *adapterReg) waitDelivery(ctx context.Context, p *handedDelivery, duration time.Duration) handResult {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-p.done:
		return p.result
	case <-timer.C:
		return c.expireDelivery(p)
	case <-ctx.Done():
		return c.expireDelivery(p)
	}
}

// startDelivery records a text delivery attempt and queues its downstream event;
// ok is false when the registration has ended or the delivery limit is reached.
func (c *adapterReg) startDelivery(sig, text, msgID string, duration time.Duration) (*handedDelivery, bool) {
	return c.queueDelivery(&localpb.Delivery{
		MessageId: msgID,
		Sender:    sig,
		Text:      text,
	}, duration)
}

// startFileDelivery records a file delivery attempt and queues its downstream
// event.
func (c *adapterReg) startFileDelivery(msg fileHandoffMessage, duration time.Duration) (*handedDelivery, bool) {
	return c.queueDelivery(&localpb.Delivery{
		MessageId:           msg.MessageID,
		Sender:              msg.Sig,
		File:                msg.File,
		SenderUniqueAddress: msg.SenderUniqueAddress,
		SenderAllowed:       msg.SenderAllowed,
	}, duration)
}

// queueDelivery records a delivery attempt and queues it downstream; ok is false
// when the registration has ended or the delivery limit is reached.
func (c *adapterReg) queueDelivery(d *localpb.Delivery, duration time.Duration) (*handedDelivery, bool) {
	c.deliveryMu.Lock()
	defer c.deliveryMu.Unlock()
	if c.deliveryClosed || len(c.pending) >= adapterDeliveryLimit {
		return nil, false
	}
	id := c.nextDeliveryID
	c.nextDeliveryID++
	p := &handedDelivery{id: id, done: make(chan struct{})}
	c.pending[id] = p
	d.DeliveryId = id
	d.TimeLimitMs = uint32((duration - adapterHandoffGrace) / time.Millisecond)
	c.deliveries.push(&localpb.AgentDown{
		Event: &localpb.AgentDown_Delivery{Delivery: d},
	})
	return p, true
}

// markHanded marks the delivery with id as handed. It reports false when the
// attempt was already settled.
func (c *adapterReg) markHanded(id uint64) bool {
	c.deliveryMu.Lock()
	defer c.deliveryMu.Unlock()
	p, ok := c.pending[id]
	if !ok {
		return false
	}
	p.handed = true
	return true
}

// expireDelivery settles an attempt whose duration elapsed without a report: a
// handed attempt is uncertain, an unhanded one is not written.
func (c *adapterReg) expireDelivery(p *handedDelivery) handResult {
	c.deliveryMu.Lock()
	defer c.deliveryMu.Unlock()
	if p.settled {
		return p.result
	}
	result := handNotWritten
	if p.handed {
		result = handUncertain
	}
	c.settleLocked(p, result)
	return result
}

// settleReport settles the delivery named by a report; it reports whether the id
// named a handed and still pending delivery. An id the sender has not reached is
// unknown to the adapter, so a report for it changes nothing.
func (c *adapterReg) settleReport(id uint64, result handResult) bool {
	c.deliveryMu.Lock()
	defer c.deliveryMu.Unlock()
	p, ok := c.pending[id]
	if !ok || !p.handed {
		return false
	}
	c.settleLocked(p, result)
	return true
}

// settleDeliveries settles every attempt of a registration that is ending.
// Handed attempts are uncertain; queued ones are not handed, or gone when the
// agent leaves the table with this registration.
func (c *adapterReg) settleDeliveries(agentGone bool) {
	c.deliveryMu.Lock()
	defer c.deliveryMu.Unlock()
	c.deliveryClosed = true
	c.deliveryGone = agentGone
	for _, p := range c.pending {
		result := handNotWritten
		switch {
		case p.handed:
			result = handUncertain
		case agentGone:
			result = handGone
		}
		c.settleLocked(p, result)
	}
}

// settleLocked settles p with result and wakes its waiter. deliveryMu must be
// held.
func (c *adapterReg) settleLocked(p *handedDelivery, result handResult) {
	if p.settled {
		return
	}
	p.settled = true
	p.result = result
	delete(c.pending, p.id)
	// A frame the sender has not reached yet will never be sent, so it must not
	// stay queued behind a stalled stream.
	c.deliveries.drop(p.id)
	close(p.done)
}

// deliveryOutcomeResult maps an adapter's report to the hand-off result.
// UNSPECIFIED and unknown values are uncertain.
func deliveryOutcomeResult(outcome localpb.DeliveryOutcome) handResult {
	switch outcome {
	case localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED:
		return handWritten
	case localpb.DeliveryOutcome_DELIVERY_OUTCOME_NOT_ACCEPTED:
		return handNotWritten
	default:
		return handUncertain
	}
}

// reportDelivery applies one delivery report. A report for an unknown or settled
// id is ignored; its detail goes only to the Debug log.
func (b *Broker) reportDelivery(c *adapterReg, report *localpb.DeliveryReport) {
	if !c.settleReport(report.GetDeliveryId(), deliveryOutcomeResult(report.GetOutcome())) {
		b.log.Debug(EvDeliveryReportIgnored,
			"agent", shortID(c.id),
			"delivery_id", report.GetDeliveryId(),
			"detail", report.GetDetail(),
		)
		return
	}
	if detail := report.GetDetail(); detail != "" {
		b.log.Debug(EvDeliveryReport,
			"agent", shortID(c.id),
			"delivery_id", report.GetDeliveryId(),
			"outcome", report.GetOutcome().String(),
			"detail", detail,
		)
	}
}

// nextDown yields the next downstream frame: a queued registration event first,
// then a delivery. It stops when both queues are closed or the event backlog
// overflows.
func (c *adapterReg) nextDown() (*localpb.AgentDown, bool) {
	for {
		if down, ok, closed := c.out.popReady(); ok || closed {
			return down, ok
		}
		if down, ok, closed := c.deliveries.popReady(); ok || closed {
			return down, ok
		}
		select {
		case <-c.out.signal:
		case <-c.deliveries.signal:
		case <-c.out.stopped:
			return nil, false
		}
	}
}

// popReady removes the next queued registration event without blocking; closed
// reports that the queue is closed and holds no event.
func (q *agentDownQueue) popReady() (*localpb.AgentDown, bool, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.items) > 0 {
		down := q.items[0]
		q.items = q.items[1:]
		return down, true, false
	}
	return nil, false, q.closed
}

// deliveryQueue is a registration's delivery path. Deliveries never coalesce and
// do not count toward the registration's event backlog; the handed table bounds
// them instead.
type deliveryQueue struct {
	mu     sync.Mutex
	items  []*localpb.AgentDown
	closed bool
	signal chan struct{}
}

func newDeliveryQueue() *deliveryQueue {
	return &deliveryQueue{signal: make(chan struct{}, 1)}
}

func (q *deliveryQueue) push(down *localpb.AgentDown) {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return
	}
	q.items = append(q.items, down)
	q.mu.Unlock()
	select {
	case q.signal <- struct{}{}:
	default:
	}
}

func (q *deliveryQueue) popReady() (*localpb.AgentDown, bool, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.items) > 0 {
		down := q.items[0]
		q.items = q.items[1:]
		return down, true, false
	}
	return nil, false, q.closed
}

// drop removes the frame of a delivery that was settled before the sender
// reached it.
func (q *deliveryQueue) drop(id uint64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for i, down := range q.items {
		if d := down.GetDelivery(); d != nil && d.GetDeliveryId() == id {
			q.items = append(q.items[:i], q.items[i+1:]...)
			return
		}
	}
}

func (q *deliveryQueue) close() {
	q.mu.Lock()
	q.closed = true
	q.items = nil
	q.mu.Unlock()
	select {
	case q.signal <- struct{}{}:
	default:
	}
}
