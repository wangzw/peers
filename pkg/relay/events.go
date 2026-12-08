package relay

import (
	"net/netip"
	"time"
)

// EventSink receives the events the engine reports about finished objects and
// usage. Event is called from several goroutines; an implementation is safe
// for concurrent use, returns without blocking for long, and does not call
// back into the engine: a warning event is delivered while the warnings mutex
// is held, so calling Reconfigure from it would deadlock. A nil EventSink
// drops every event.
type EventSink interface {
	Event(Event)
}

// Event is one event reported through EventSink. Its implementations are the
// event types of this package; no other package can implement it.
type Event interface {
	isEvent()
}

// RelayedConnectionClosed reports a relayed connection that reached
// forwarding and has closed.
type RelayedConnectionClosed struct {
	DialID          string
	DialerUser      string
	DialerKeyID     string
	TargetUser      string
	TargetKeyID     string
	RendezvousID    string
	DialerClient    netip.Addr
	TargetClient    netip.Addr
	DialerProtocol  string
	TargetProtocol  string
	BytesFromDialer int64
	BytesFromTarget int64
	Duration        time.Duration
	Throttled       time.Duration
	CloseReason     string
}

// DialFailed reports a dial that was created but never reached forwarding.
// DeclineReason carries the target's reason when CloseReason is declined, and
// is empty otherwise.
type DialFailed struct {
	DialID        string
	DialerUser    string
	DialerKeyID   string
	TargetUser    string
	RendezvousID  string
	DialerClient  netip.Addr
	Duration      time.Duration
	CloseReason   string
	DeclineReason string
}

// RegistrationClosed reports a registration that has ended.
type RegistrationClosed struct {
	RegistrationID string
	User           string
	KeyID          string
	RendezvousID   string
	Client         netip.Addr
	Duration       time.Duration
	DialsNotified  int
	CloseReason    string
}

// RequestRefused reports a refused request of a known relay user.
type RequestRefused struct {
	User         string
	KeyID        string
	Endpoint     string
	Code         string
	Limit        string
	Cause        string
	RendezvousID string
	Client       netip.Addr
}

// RequestRefusalsSuppressed reports the refusals of one relay user that were
// not written individually.
type RequestRefusalsSuppressed struct {
	User  string
	Count int
}

// UnauthenticatedSummary reports the connections of one source that closed
// without a valid key or token, and why they closed. Sources is non-zero only
// on the line whose Source is the zero Addr, which sums the sources not
// written individually.
type UnauthenticatedSummary struct {
	Source              netip.Addr
	Sources             int
	Count               int
	Evicted             int
	RefusedAtAccept     int
	Deadline            int
	PeerClosed          int
	SourceLimit         int
	RelayFull           int
	TLSAlert            int
	TLSRelayV1          int
	TLSFailed           int
	NotHTTP             int
	BadRequest          int
	KeyMissing          int
	KeyUnknown          int
	TokenInvalid        int
	UntrustedForwarding int
}

// UsageLine reports one relay user's usage since the previous usage line.
type UsageLine struct {
	User                     string
	BytesSent                int64
	BytesSentTotal           int64
	RelayedConnections       int
	RelayedConnectionsOpened int
	Registrations            int
	Throttled                time.Duration
	QuotaUsed                *int64
}

// RelayUsageLine reports the relay's usage since the previous usage line.
type RelayUsageLine struct {
	BytesForwarded           int64
	BytesForwardedTotal      int64
	RelayedConnections       int
	RelayedConnectionsOpened int
	ThrottledConnections     int
}

// QuotaUsedUp reports that a relay user reached its traffic quota.
type QuotaUsedUp struct {
	User     string
	Quota    int64
	ResetsAt time.Time
}

// WarningRaised reports a warning the engine carries until it stops.
type WarningRaised struct {
	Code    string
	Message string
}

// WarningCleared reports that a warning no longer applies.
type WarningCleared struct {
	Code string
}

func (RelayedConnectionClosed) isEvent()   {}
func (DialFailed) isEvent()                {}
func (RegistrationClosed) isEvent()        {}
func (RequestRefused) isEvent()            {}
func (RequestRefusalsSuppressed) isEvent() {}
func (UnauthenticatedSummary) isEvent()    {}
func (UsageLine) isEvent()                 {}
func (RelayUsageLine) isEvent()            {}
func (QuotaUsedUp) isEvent()               {}
func (WarningRaised) isEvent()             {}
func (WarningCleared) isEvent()            {}
