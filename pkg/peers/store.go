package peers

import (
	"context"
	"errors"
	"time"
)

// Direction says whether a Record is a message the agent sent or accepted.
type Direction int

const (
	// Incoming records a message delivered to the handler and accepted.
	Incoming Direction = iota
	// Outgoing records a message the agent sent.
	Outgoing
)

// Record is one message an agent sent or accepted, as the Store receives it.
type Record struct {
	// Dir is Incoming or Outgoing.
	Dir Direction
	// At is the time of the send or of the acceptance, in UTC.
	At time.Time
	// ID is the message's canonical UUID for Incoming and empty for Outgoing.
	ID string
	// Peer is the sender's address for Incoming and the address passed to Send
	// for Outgoing.
	Peer string
	// Text is the message body.
	Text string
	// Result is Outgoing only: "sent" on success, "unknown" when the send
	// matches ErrDeliveryUnknown, and "not_sent" otherwise.
	Result string
	// Err is Outgoing only: nil when the send succeeded and otherwise the error
	// the send returned.
	Err error
}

// Result values of an outgoing Record.
const (
	resultSent    = "sent"
	resultUnknown = "unknown"
	resultNotSent = "not_sent"
)

// Store persists one agent's topics and its message records. A Store
// implements all three methods; one the program does not need may do nothing.
// A Store must not call back into the Agent or the Client.
//
// The SDK serializes the Store calls of one agent: LoadTopics, SaveTopics and
// AppendRecord never overlap with one another, so an implementation need not
// be safe for concurrent calls. The context passed to SaveTopics and
// AppendRecord is the call's or the delivery's with its cancellation removed,
// so a send cut off by the program's exit is still recorded.
type Store interface {
	// LoadTopics returns the topics to restore at the first registration.
	LoadTopics(ctx context.Context) ([]Topic, error)
	// SaveTopics replaces the saved topics with topics, the full membership.
	SaveTopics(ctx context.Context, topics []Topic) error
	// AppendRecord appends one sent or accepted message.
	AppendRecord(ctx context.Context, r Record) error
}

// mergeTopics returns the loaded topics followed by each requested topic whose
// name the loaded topics do not hold, and reports whether that added an entry.
func mergeTopics(loaded, requested []Topic) ([]Topic, bool) {
	merged := topicCopy(loaded)
	added := false
	for _, t := range requested {
		found := false
		for _, l := range merged {
			if l.Name == t.Name {
				found = true
				break
			}
		}
		if !found {
			merged = append(merged, t)
			added = true
		}
	}
	return merged, added
}

// membershipChanged saves the new membership of a plain agent when the agent
// has a Store, then hands the copy to AgentOptions.OnMembership. A session-bound
// agent's membership reaches the program through session values, and a Store
// error changes nothing.
func (a *Agent) membershipChanged(ctx context.Context, topics []Topic) {
	if a.opts.Session != nil {
		return
	}
	if a.store != nil {
		// Each receives its own slice, so a Store that holds or adjusts the
		// slice cannot change what OnMembership sees.
		saved := topicCopy(topics)
		if err := a.callStore(ctx, func(ctx context.Context) error {
			return a.store.SaveTopics(ctx, saved)
		}); err != nil {
			a.log.Warn("adapter: saving the agent's topics failed", "error", err)
		}
	}
	if a.opts.OnMembership != nil {
		a.opts.OnMembership(topics)
	}
}

// recordIncoming appends the record of a message the handler accepted.
func (a *Agent) recordIncoming(ctx context.Context, m Message) {
	a.appendRecord(ctx, Record{
		Dir:  Incoming,
		At:   time.Now().UTC(),
		ID:   m.ID,
		Peer: m.From,
		Text: m.Text,
	})
}

// recordOutgoing appends the record of one send and its result.
func (a *Agent) recordOutgoing(ctx context.Context, at time.Time, to, text string, err error) {
	r := Record{Dir: Outgoing, At: at.UTC(), Peer: to, Text: text, Err: err}
	switch {
	case err == nil:
		r.Result = resultSent
	case errors.Is(err, ErrDeliveryUnknown):
		r.Result = resultUnknown
	default:
		r.Result = resultNotSent
	}
	a.appendRecord(ctx, r)
}

// appendRecord calls AppendRecord when the agent has a Store. The call runs
// under the context's cancellation removed, and a failure is logged at Warn
// without changing the send result or the delivery's outcome.
func (a *Agent) appendRecord(ctx context.Context, r Record) {
	if a.store == nil {
		return
	}
	if err := a.callStore(ctx, func(ctx context.Context) error {
		return a.store.AppendRecord(ctx, r)
	}); err != nil {
		a.log.Warn("adapter: recording a message failed", "error", err)
	}
}

// callStore serializes one Store call with every other Store call of this
// agent and strips ctx's cancellation. It returns nil without a Store.
func (a *Agent) callStore(ctx context.Context, f func(context.Context) error) error {
	if a.store == nil {
		return nil
	}
	a.storeMu.Lock()
	defer a.storeMu.Unlock()
	return f(context.WithoutCancel(ctx))
}
