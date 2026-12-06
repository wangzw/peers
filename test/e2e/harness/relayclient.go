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

// RelayClientRequest describes the one HTTP request a leg of kind "request"
// sends.
type RelayClientRequest struct {
	// Method is the request method.
	Method string
	// Path is the request target.
	Path string
	// Header carries the request headers.
	Header map[string]string
	// Body is the request body.
	Body []byte
	// Raw, when set, is written as is instead of a request, for what no HTTP
	// client would send.
	Raw []byte
}

// RelayClientLegSpec describes one leg for the scripted relay client on a node
// to open.
type RelayClientLegSpec struct {
	// Identity names the identity a Register uses; it is ignored for every
	// other kind.
	Identity string
	// Addr is the relay's host:port.
	Addr string
	// Fingerprint is the relay protocol version 1 certificate pin. Version 2
	// pins no certificate, so setting it fails the test.
	Fingerprint string
	// Kind is "register", "dial", "accept", "request" or "none".
	Kind string
	// APIKey is the relay API key presented by the leg's requests; empty
	// presents none.
	APIKey string
	// ClaimedID is the rendezvous id a Register claims instead of the one
	// derived from the identity; empty derives it.
	ClaimedID string
	// DialID is the rendezvous id a Dial names.
	DialID string
	// AcceptID is the dial id an Accept answers.
	AcceptID string
	// AutoAccept answers every dial event on a registration leg with an accept
	// leg.
	AutoAccept bool
	// Keepalive sends a keepalive at that interval while the leg is registered;
	// zero sends none.
	Keepalive time.Duration
	// Bound bounds the whole open; zero uses 15 seconds.
	Bound time.Duration
	// Request is the request a leg of kind "request" sends.
	Request *RelayClientRequest
}

// RelayClientAnswer is the first protocol answer read on a leg.
type RelayClientAnswer struct {
	// Kind is "registered", "joined", "answered", "refused", "closed" or
	// "none".
	Kind string
	// Reason is the error code of a "refused" answer.
	Reason string
	// RetryAfter is the refusal's retry_after_ms.
	RetryAfter time.Duration
	// At is when the answer arrived or, for "none", when the bound expired.
	At time.Time
	// Status is the HTTP status of the answer read.
	Status int
	// Limit, Cause and CanonicalAddress are the refusal's fields.
	Limit, Cause, CanonicalAddress string
}

// RelayClientLeg reports one opened leg.
type RelayClientLeg struct {
	// Leg is the leg identifier.
	Leg string
	// Answer is the first protocol answer.
	Answer RelayClientAnswer
}

// RelayClientEvent is one event a registered leg received after its first
// answer.
type RelayClientEvent struct {
	// Kind is the event name: "heartbeat", "dial", "dial_cancelled",
	// "dial_refused", "superseded", "key_invalid" or "closing".
	Kind string
	// At is when the event arrived.
	At time.Time
	// DialID and DialerTag are the ids a "dial" carries.
	DialID, DialerTag string
	// Code is the code a "key_invalid" carries.
	Code string
	// Reason is the reason a "dial_cancelled" or "closing" carries.
	Reason string
	// Limit is the limit a "dial_refused" carries.
	Limit string
	// AcceptLeg is the leg opened to answer a "dial" under AutoAccept; empty
	// when the answer failed.
	AcceptLeg string
	// AcceptAt is when that accept leg joined.
	AcceptAt time.Time
	// AcceptErr is why no accept leg was opened or joined.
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
	if spec.Fingerprint != "" {
		t.Fatalf("harness: RelayClientLegSpec.Fingerprint is a relay protocol version 1 facility")
	}
	bound := spec.Bound
	if bound <= 0 {
		bound = 15 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), bound+relayClientAnswerMargin)
	defer cancel()
	res, err := c.control(node).RelayClientOpen(ctx, ctl.RelayClientOpenRequest{
		Identity:    spec.Identity,
		Addr:        spec.Addr,
		Kind:        spec.Kind,
		APIKey:      spec.APIKey,
		ClaimedID:   spec.ClaimedID,
		DialID:      spec.DialID,
		AcceptID:    spec.AcceptID,
		AutoAccept:  spec.AutoAccept,
		KeepaliveMS: spec.Keepalive.Milliseconds(),
		BoundMS:     spec.Bound.Milliseconds(),
		Request:     relayClientRequest(spec.Request),
	})
	if err != nil {
		t.Fatalf("harness: node %s: opening relay client leg to %s: %v", node, spec.Addr, err)
		return RelayClientLeg{}
	}
	return RelayClientLeg{
		Leg: res.Leg,
		Answer: RelayClientAnswer{
			Kind:             res.Answer.Kind,
			Reason:           res.Answer.Reason,
			RetryAfter:       time.Duration(res.Answer.RetryAfterMS) * time.Millisecond,
			At:               res.Answer.At,
			Status:           res.Answer.Status,
			Limit:            res.Answer.Limit,
			Cause:            res.Answer.Cause,
			CanonicalAddress: res.Answer.CanonicalAddress,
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
			At:        event.At,
			DialID:    event.DialID,
			DialerTag: event.DialerTag,
			Code:      event.Code,
			Reason:    event.Reason,
			Limit:     event.Limit,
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

// relayClientRequest converts a harness request to the control type.
func relayClientRequest(request *RelayClientRequest) *ctl.RelayClientRequest {
	if request == nil {
		return nil
	}
	return &ctl.RelayClientRequest{
		Method: request.Method,
		Path:   request.Path,
		Header: request.Header,
		Body:   request.Body,
		Raw:    request.Raw,
	}
}
