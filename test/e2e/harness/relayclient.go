package harness

import (
	"context"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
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
	// KeepOpen keeps the connection open after the answer instead of closing
	// it.
	KeepOpen bool
}

// RelayClientLegSpec describes one leg for the scripted relay client on a node
// to open.
type RelayClientLegSpec struct {
	// Identity names the identity a Register uses; it is ignored for every
	// other kind.
	Identity string
	// Addr is the relay's host:port.
	Addr string
	// Kind is "register", "dial", "accept", "decline", "connect", "nonce",
	// "replay", "request" or "none".
	Kind string
	// APIKey is the relay API key presented by the leg's requests; empty
	// presents none.
	APIKey string
	// ALPN lists the protocols the leg offers in TLS; empty offers http/1.1.
	ALPN []string
	// ClaimedID is the rendezvous id a Register claims instead of the one
	// derived from the identity; empty derives it.
	ClaimedID string
	// DialID is the rendezvous id a Dial names.
	DialID string
	// Purpose is the connection type a Dial declares; empty declares "link".
	Purpose string
	// NoPurpose leaves purpose out of a Dial's request.
	NoPurpose bool
	// AcceptID is the dial id an Accept or Decline answers.
	AcceptID string
	// DeclineReason is the reason a Decline states; empty states busy.
	DeclineReason string
	// NoData stops a Dial after its token answer without opening the data
	// connection.
	NoData bool
	// PublicKey is the public key a Register presents instead of the
	// identity's, raw bytes.
	PublicKey []byte
	// Nonce is the nonce a Register presents instead of one it obtains,
	// base64url.
	Nonce string
	// RecordRegistration asks a Register to record the registration request
	// it sends.
	RecordRegistration bool
	// Replay is a registration request body a Replay leg posts as given.
	Replay []byte
	// EndpointURL is the data-plane endpoint a Connect leg opens.
	EndpointURL string
	// Token is the relay token a Connect leg presents.
	Token string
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
	// Kind is "registered", "joined", "dialed", "answered", "refused",
	// "closed" or "none".
	Kind string
	// Reason is the error code of a "refused" answer.
	Reason string
	// RetryAfter is the refusal's retry_after_ms.
	RetryAfter time.Duration
	// At is when the answer arrived or, for "none", when the bound expired.
	At time.Time
	// Status is the HTTP status of the answer read.
	Status int
	// Close reports whether the answer states that the connection closes
	// after it.
	Close bool
	// Limit, Cause, CanonicalAddress and Detail are the refusal's fields.
	Limit, Cause, CanonicalAddress, Detail string
	// Supported is the refusal's supported protocol versions.
	Supported []int
	// Header and Body are the answer's headers and body.
	Header map[string][]string
	Body   []byte
	// Token is the relay token a Dial or Accept answer granted.
	Token string
	// Endpoints are the data-plane endpoints a Dial or Accept answer offered.
	Endpoints []relayproto.Endpoint
	// DialID is the dial id a Dial answer stated.
	DialID string
	// Nonce is the nonce a Nonce leg obtained.
	Nonce string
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
	// Purpose is the connection type a "dial" declares.
	Purpose string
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
	// CloseCode and CloseReason are the close a data connection received.
	CloseCode   uint16
	CloseReason string
}

// RelayClientSecrets reports every relay token and nonce a leg received.
type RelayClientSecrets struct {
	// Tokens are the relay tokens, in the order they were granted.
	Tokens []string
	// Nonces are the nonces, in the order they were obtained.
	Nonces []string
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
	// Keepalives is the number of keepalives the relay answered, and
	// LastKeepaliveStatus is the status of the latest one, zero while none was
	// answered.
	Keepalives          int
	LastKeepaliveStatus int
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

// relayClientOpenRequest builds the control request for one leg.
func relayClientOpenRequest(spec RelayClientLegSpec) ctl.RelayClientOpenRequest {
	return ctl.RelayClientOpenRequest{
		Identity:           spec.Identity,
		Addr:               spec.Addr,
		Kind:               spec.Kind,
		APIKey:             spec.APIKey,
		ALPN:               spec.ALPN,
		ClaimedID:          spec.ClaimedID,
		DialID:             spec.DialID,
		Purpose:            spec.Purpose,
		NoPurpose:          spec.NoPurpose,
		AcceptID:           spec.AcceptID,
		DeclineReason:      spec.DeclineReason,
		NoData:             spec.NoData,
		PublicKey:          spec.PublicKey,
		Nonce:              spec.Nonce,
		RecordRegistration: spec.RecordRegistration,
		Replay:             spec.Replay,
		EndpointURL:        spec.EndpointURL,
		Token:              spec.Token,
		AutoAccept:         spec.AutoAccept,
		KeepaliveMS:        spec.Keepalive.Milliseconds(),
		BoundMS:            spec.Bound.Milliseconds(),
		Request:            relayClientRequest(spec.Request),
	}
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
	res, err := c.control(node).RelayClientOpen(ctx, relayClientOpenRequest(spec))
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
			Close:            res.Answer.Close,
			Limit:            res.Answer.Limit,
			Cause:            res.Answer.Cause,
			CanonicalAddress: res.Answer.CanonicalAddress,
			Detail:           res.Answer.Detail,
			Supported:        res.Answer.Supported,
			Header:           res.Answer.Header,
			Body:             res.Answer.Body,
			Token:            res.Answer.Token,
			Endpoints:        res.Answer.Endpoints,
			DialID:           res.Answer.DialID,
			Nonce:            res.Answer.Nonce,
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
			Purpose:   event.Purpose,
			Code:      event.Code,
			Reason:    event.Reason,
			Limit:     event.Limit,
			AcceptLeg: event.AcceptLeg,
			AcceptAt:  event.AcceptAt,
			AcceptErr: event.AcceptErr,
		})
	}
	return RelayClientEvents{
		Events:      events,
		Closed:      res.Closed,
		ClosedAt:    res.ClosedAt,
		CloseCode:   res.CloseCode,
		CloseReason: res.CloseReason,
	}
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
		BytesWritten:        res.BytesWritten,
		BytesRead:           res.BytesRead,
		FirstWrite:          res.FirstWrite,
		LastWrite:           res.LastWrite,
		FirstRead:           res.FirstRead,
		LastRead:            res.LastRead,
		Keepalives:          res.Keepalives,
		LastKeepaliveStatus: res.LastKeepaliveStatus,
	}
}

// RelayClientClose closes a leg.
func (c *Cluster) RelayClientClose(t testing.TB, node, leg string) {
	t.Helper()
	if err := c.control(node).RelayClientClose(context.Background(), ctl.RelayClientCloseRequest{Leg: leg}); err != nil {
		t.Fatalf("harness: node %s: closing relay client leg %s: %v", node, leg, err)
	}
}

// RelayClientSetKeepalive starts, changes or stops a leg's keepalives; a
// non-positive interval stops them.
func (c *Cluster) RelayClientSetKeepalive(t testing.TB, node, leg string, interval time.Duration) {
	t.Helper()
	if err := c.control(node).RelayClientSetKeepalive(context.Background(), ctl.RelayClientKeepaliveRequest{
		Leg:        leg,
		IntervalMS: interval.Milliseconds(),
	}); err != nil {
		t.Fatalf("harness: node %s: setting relay client leg %s keepalive: %v", node, leg, err)
	}
}

// RelayClientSecrets reports every relay token and nonce a leg received.
func (c *Cluster) RelayClientSecrets(t testing.TB, node, leg string) RelayClientSecrets {
	t.Helper()
	res, err := c.control(node).RelayClientSecrets(context.Background(), ctl.RelayClientSecretsRequest{Leg: leg})
	if err != nil {
		t.Fatalf("harness: node %s: reading relay client leg %s secrets: %v", node, leg, err)
		return RelayClientSecrets{}
	}
	return RelayClientSecrets{Tokens: res.Tokens, Nonces: res.Nonces}
}

// RelayClientRegistration returns the registration request body a registering
// leg recorded.
func (c *Cluster) RelayClientRegistration(t testing.TB, node, leg string) []byte {
	t.Helper()
	res, err := c.control(node).RelayClientRegistration(context.Background(), ctl.RelayClientRegistrationRequest{Leg: leg})
	if err != nil {
		t.Fatalf("harness: node %s: reading relay client leg %s registration: %v", node, leg, err)
		return nil
	}
	return res.Data
}

// RelayClientWrite sends one binary message on a joined leg.
func (c *Cluster) RelayClientWrite(t testing.TB, node, leg string, payload []byte) {
	t.Helper()
	if err := c.control(node).RelayClientWrite(context.Background(), ctl.RelayClientWriteRequest{Leg: leg, Payload: payload}); err != nil {
		t.Fatalf("harness: node %s: writing on relay client leg %s: %v", node, leg, err)
	}
}

// RelayClientSend transfers exactly total bytes on a joined leg in messages of
// frameSize bytes each and returns the bytes written.
func (c *Cluster) RelayClientSend(t testing.TB, node, leg string, total int64, frameSize int) int64 {
	t.Helper()
	res, err := c.control(node).RelayClientSend(context.Background(), ctl.RelayClientSendRequest{
		Leg:       leg,
		Total:     total,
		FrameSize: frameSize,
	})
	if err != nil {
		t.Fatalf("harness: node %s: sending %d bytes on relay client leg %s: %v", node, total, leg, err)
		return 0
	}
	return res.Written
}

// RelayClientFlood sends messages of payloadSize bytes as fast as the leg
// allows for duration.
func (c *Cluster) RelayClientFlood(t testing.TB, node, leg string, payloadSize int, duration time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), duration+relayClientAnswerMargin)
	defer cancel()
	if err := c.control(node).RelayClientFlood(ctx, ctl.RelayClientFloodRequest{
		Leg:         leg,
		PayloadSize: payloadSize,
		DurationMS:  duration.Milliseconds(),
	}); err != nil {
		t.Fatalf("harness: node %s: flooding relay client leg %s: %v", node, leg, err)
	}
}

// RelayClientPing sends count Pings on a joined leg, spaced by interval.
func (c *Cluster) RelayClientPing(t testing.TB, node, leg string, interval time.Duration, count int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), interval*time.Duration(count)+relayClientAnswerMargin)
	defer cancel()
	if err := c.control(node).RelayClientPing(ctx, ctl.RelayClientPingRequest{
		Leg:        leg,
		IntervalMS: interval.Milliseconds(),
		Count:      count,
	}); err != nil {
		t.Fatalf("harness: node %s: pinging relay client leg %s: %v", node, leg, err)
	}
}

// RelayClientPongs reports how many Pongs a joined leg received.
func (c *Cluster) RelayClientPongs(t testing.TB, node, leg string) int {
	t.Helper()
	res, err := c.control(node).RelayClientPongs(context.Background(), ctl.RelayClientPongsRequest{Leg: leg})
	if err != nil {
		t.Fatalf("harness: node %s: reading relay client leg %s pongs: %v", node, leg, err)
		return 0
	}
	return res.Count
}

// RelayClientFragment sends one message in parts fragments on a joined leg.
func (c *Cluster) RelayClientFragment(t testing.TB, node, leg string, parts [][]byte) {
	t.Helper()
	if err := c.control(node).RelayClientFragment(context.Background(), ctl.RelayClientFragmentRequest{Leg: leg, Parts: parts}); err != nil {
		t.Fatalf("harness: node %s: fragmenting on relay client leg %s: %v", node, leg, err)
	}
}

// RelayClientFragmentsEndless sends empty continuation frames that never end
// the message for duration on a joined leg.
func (c *Cluster) RelayClientFragmentsEndless(t testing.TB, node, leg string, duration time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), duration+relayClientAnswerMargin)
	defer cancel()
	if err := c.control(node).RelayClientFragmentsEndless(ctx, ctl.RelayClientFragmentsEndlessRequest{
		Leg:        leg,
		DurationMS: duration.Milliseconds(),
	}); err != nil {
		t.Fatalf("harness: node %s: sending endless fragments on relay client leg %s: %v", node, leg, err)
	}
}

// relayClientRequest converts a harness request to the control type.
func relayClientRequest(request *RelayClientRequest) *ctl.RelayClientRequest {
	if request == nil {
		return nil
	}
	return &ctl.RelayClientRequest{
		Method:   request.Method,
		Path:     request.Path,
		Header:   request.Header,
		Body:     request.Body,
		Raw:      request.Raw,
		KeepOpen: request.KeepOpen,
	}
}
