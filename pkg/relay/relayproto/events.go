package relayproto

import "time"

// Event is one event of a registration stream.
type Event interface {
	// EventName returns the event's name.
	EventName() string
}

// Names of the registration-stream events.
const (
	// EventRegistered reports that the registration is in effect.
	EventRegistered = "registered"
	// EventHeartbeat keeps the stream alive.
	EventHeartbeat = "heartbeat"
	// EventDial is a dial notification.
	EventDial = "dial"
	// EventDialCancelled reports that the dialer abandoned the dial.
	EventDialCancelled = "dial_cancelled"
	// EventDialRefused reports a dial refused at the target's relay user limit.
	EventDialRefused = "dial_refused"
	// EventSuperseded reports that another registration took effect.
	EventSuperseded = "superseded"
	// EventKeyInvalid reports that the registration's key is no longer valid.
	EventKeyInvalid = "key_invalid"
	// EventClosing reports that the relay is stopping.
	EventClosing = "closing"
)

// Registered is the data of the registered event.
type Registered struct {
	RegistrationID        string `json:"registration_id"`         // the registration's id, 16 bytes base64url
	RendezvousID          string `json:"rendezvous_id"`           // the registered rendezvous id
	Address               string `json:"address"`                 // the relay's canonical address
	HeartbeatIntervalMS   int64  `json:"heartbeat_interval_ms"`   // the interval between heartbeat events
	RegistrationTimeoutMS int64  `json:"registration_timeout_ms"` // the timeout after the last keepalive
}

// EventName returns "registered".
func (Registered) EventName() string { return EventRegistered }

// Heartbeat is the data of the heartbeat event.
type Heartbeat struct {
	Time time.Time `json:"time"` // the time of the event
}

// EventName returns "heartbeat".
func (Heartbeat) EventName() string { return EventHeartbeat }

// Dial is the data of the dial event.
type Dial struct {
	DialID      string     `json:"dial_id"`       // the dial's id, 16 bytes base64url
	DialerTag   string     `json:"dialer_tag"`    // the dialer's opaque tag, 16 bytes base64url
	ExpiresInMS int64      `json:"expires_in_ms"` // the time left to accept or decline, in milliseconds
	Endpoints   []Endpoint `json:"endpoints"`     // the endpoints the accept answer will carry
	Purpose     Purpose    `json:"purpose"`       // the connection type; required
}

// EventName returns "dial".
func (Dial) EventName() string { return EventDial }

// DialCancelled is the data of the dial_cancelled event.
type DialCancelled struct {
	DialID string `json:"dial_id"` // the cancelled dial's id
	Reason string `json:"reason"`  // ReasonDialerGone
}

// EventName returns "dial_cancelled".
func (DialCancelled) EventName() string { return EventDialCancelled }

// DialRefused is the data of the dial_refused event.
type DialRefused struct {
	Limit     Limit  `json:"limit"`      // the target relay user's limit that refused the dial
	DialerTag string `json:"dialer_tag"` // the dialer's opaque tag
}

// EventName returns "dial_refused".
func (DialRefused) EventName() string { return EventDialRefused }

// Superseded is the data of the superseded event; it encodes as an empty object.
type Superseded struct{}

// EventName returns "superseded".
func (Superseded) EventName() string { return EventSuperseded }

// KeyInvalid is the data of the key_invalid event.
type KeyInvalid struct {
	Code Code `json:"code"` // the key refusal's code
}

// EventName returns "key_invalid".
func (KeyInvalid) EventName() string { return EventKeyInvalid }

// Closing is the data of the closing event.
type Closing struct {
	Reason string `json:"reason"` // ReasonRelayStopping
}

// EventName returns "closing".
func (Closing) EventName() string { return EventClosing }
