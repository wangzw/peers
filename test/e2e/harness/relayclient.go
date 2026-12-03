package harness

import (
	"context"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/ctl"
)

// relayClientAnswerMargin keeps a control request alive longer than the wait it
// carries, so an open that reaches its bound is answered instead of cancelled
// as the answer is written.
const relayClientAnswerMargin = 5 * time.Second

// RelayClientLegSpec describes one leg for the scripted relay client on a node
// to open.
type RelayClientLegSpec struct {
	// Identity names the identity a Register uses; it is ignored for every
	// other kind.
	Identity string
	// Addr is the relay's host:port.
	Addr string
	// Fingerprint pins the relay leaf's SPKI fingerprint; empty trusts any
	// certificate.
	Fingerprint string
	// Kind is "register", "dial", "accept" or "none".
	Kind string
	// APIKey is the relay API key sent in ClientHello.
	APIKey string
	// ClaimedID is the rendezvous id a Register claims instead of the derived
	// one.
	ClaimedID string
	// DialID is the rendezvous id a Dial names.
	DialID string
	// JoinID is the join id an Accept answers.
	JoinID []byte
	// AutoAccept answers every JoinOffer on a registration leg.
	AutoAccept bool
	// PingInterval sends a Ping at that interval while the leg is registered.
	PingInterval time.Duration
	// Bound bounds the open; zero uses 15 seconds.
	Bound time.Duration
}

// RelayClientAnswer is the first protocol answer read on a leg.
type RelayClientAnswer struct {
	// Kind is "registered", "refused", "joined", "closed" or "none".
	Kind string
	// Reason is the refusal reason name, for "refused".
	Reason string
	// RetryAfter is the refusal's retry_after_ms.
	RetryAfter time.Duration
	// At is when the answer arrived.
	At time.Time
}

// RelayClientLeg reports one opened leg.
type RelayClientLeg struct {
	// Leg is the leg identifier.
	Leg string
	// Fingerprint is the SPKI fingerprint of the relay certificate presented.
	Fingerprint string
	// Answer is the first protocol answer.
	Answer RelayClientAnswer
}

// RelayClientEvent is one message a registered leg received after its first
// answer.
type RelayClientEvent struct {
	// Kind is "join_offer", "superseded" or "pong".
	Kind string
	// JoinID is the join id of a join_offer.
	JoinID []byte
	// At is when the message arrived.
	At time.Time
	// AcceptLeg is the leg opened to answer a join_offer.
	AcceptLeg string
	// AcceptAt is when that accept leg joined.
	AcceptAt time.Time
	// AcceptErr is why no accept leg joined.
	AcceptErr string
}

// RelayClientEvents reports a leg's events and its closure.
type RelayClientEvents struct {
	// Events are the messages received after the first answer.
	Events []RelayClientEvent
	// Closed reports whether the leg has closed.
	Closed bool
	// ClosedAt is when the leg closed.
	ClosedAt time.Time
}

// RelayClientPumpSpec describes one pump of a joined leg.
type RelayClientPumpSpec struct {
	// Duration is how long to write at full speed; zero or less stays silent.
	Duration time.Duration
}

// RelayClientStats reports the bytes a leg wrote and read.
type RelayClientStats struct {
	// BytesWritten is the number of bytes written.
	BytesWritten int64
	// BytesRead is the number of bytes read.
	BytesRead int64
	// FirstWrite and LastWrite bound the writes.
	FirstWrite, LastWrite time.Time
	// FirstRead and LastRead bound the reads.
	FirstRead, LastRead time.Time
}

// RelayClientIdentity creates or returns a named identity on node and returns
// its fingerprint.
func (c *Cluster) RelayClientIdentity(t testing.TB, node, name string) string {
	t.Helper()
	res, err := c.control(node).RelayClientIdentity(context.Background(), ctl.RelayClientIdentityRequest{Name: name})
	if err != nil {
		t.Fatalf("harness: node %s: creating relay client identity %q: %v", node, name, err)
		return ""
	}
	return res.Fingerprint
}

// RelayClientOpen opens one leg on node and returns its first answer.
func (c *Cluster) RelayClientOpen(t testing.TB, node string, spec RelayClientLegSpec) RelayClientLeg {
	t.Helper()
	bound := spec.Bound
	if bound <= 0 {
		bound = 15 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), bound+relayClientAnswerMargin)
	defer cancel()
	res, err := c.control(node).RelayClientOpen(ctx, ctl.RelayClientOpenRequest{
		Identity:       spec.Identity,
		Addr:           spec.Addr,
		Fingerprint:    spec.Fingerprint,
		Kind:           spec.Kind,
		APIKey:         spec.APIKey,
		ClaimedID:      spec.ClaimedID,
		DialID:         spec.DialID,
		JoinID:         spec.JoinID,
		AutoAccept:     spec.AutoAccept,
		PingIntervalMS: spec.PingInterval.Milliseconds(),
		BoundMS:        spec.Bound.Milliseconds(),
	})
	if err != nil {
		t.Fatalf("harness: node %s: opening relay client leg to %s: %v", node, spec.Addr, err)
		return RelayClientLeg{}
	}
	return RelayClientLeg{
		Leg:         res.Leg,
		Fingerprint: res.Fingerprint,
		Answer: RelayClientAnswer{
			Kind:       res.Answer.Kind,
			Reason:     res.Answer.Reason,
			RetryAfter: time.Duration(res.Answer.RetryAfterMS) * time.Millisecond,
			At:         res.Answer.At,
		},
	}
}

// RelayClientEvents returns the events a leg received and whether it closed.
func (c *Cluster) RelayClientEvents(t testing.TB, node, leg string) RelayClientEvents {
	t.Helper()
	res, err := c.control(node).RelayClientEvents(context.Background(), ctl.RelayClientEventsRequest{Leg: leg})
	if err != nil {
		t.Fatalf("harness: node %s: reading relay client leg %s events: %v", node, leg, err)
		return RelayClientEvents{}
	}
	events := make([]RelayClientEvent, 0, len(res.Events))
	for _, event := range res.Events {
		events = append(events, RelayClientEvent{
			Kind:      event.Kind,
			JoinID:    event.JoinID,
			At:        event.At,
			AcceptLeg: event.AcceptLeg,
			AcceptAt:  event.AcceptAt,
			AcceptErr: event.AcceptErr,
		})
	}
	return RelayClientEvents{Events: events, Closed: res.Closed, ClosedAt: res.ClosedAt}
}

// RelayClientPump writes bytes on a joined leg for spec.Duration.
func (c *Cluster) RelayClientPump(t testing.TB, node, leg string, spec RelayClientPumpSpec) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), spec.Duration+relayClientAnswerMargin)
	defer cancel()
	if err := c.control(node).RelayClientPump(ctx, ctl.RelayClientPumpRequest{
		Leg:        leg,
		DurationMS: spec.Duration.Milliseconds(),
	}); err != nil {
		t.Fatalf("harness: node %s: pumping relay client leg %s: %v", node, leg, err)
	}
}

// RelayClientStats reports the bytes a leg wrote and read.
func (c *Cluster) RelayClientStats(t testing.TB, node, leg string) RelayClientStats {
	t.Helper()
	res, err := c.control(node).RelayClientStats(context.Background(), ctl.RelayClientStatsRequest{Leg: leg})
	if err != nil {
		t.Fatalf("harness: node %s: reading relay client leg %s stats: %v", node, leg, err)
		return RelayClientStats{}
	}
	return RelayClientStats{
		BytesWritten: res.BytesWritten,
		BytesRead:    res.BytesRead,
		FirstWrite:   res.FirstWrite,
		LastWrite:    res.LastWrite,
		FirstRead:    res.FirstRead,
		LastRead:     res.LastRead,
	}
}

// RelayClientClose closes a leg.
func (c *Cluster) RelayClientClose(t testing.TB, node, leg string) {
	t.Helper()
	if err := c.control(node).RelayClientClose(context.Background(), ctl.RelayClientCloseRequest{Leg: leg}); err != nil {
		t.Fatalf("harness: node %s: closing relay client leg %s: %v", node, leg, err)
	}
}
