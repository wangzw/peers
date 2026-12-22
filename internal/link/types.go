package link

import (
	"errors"
	"fmt"
	"time"

	"github.com/wangzw/peers/internal/pairing"
)

// Fingerprint identifies a peer by the SHA-256 digest of its certificate's
// SubjectPublicKeyInfo.
type Fingerprint = pairing.Fingerprint

// FrameKind is the kind field of a frame. Kinds below 200 are reserved for the
// link and pairing protocols; upper layers register their own kinds.
type FrameKind = uint32

// Frame is one frame exchanged with a peer; the request id and the reply flag
// are transport details not exposed to upper layers.
type Frame struct {
	// Kind is the frame kind, registered by the package that owns it.
	Kind FrameKind
	// Payload is the frame's encoded message.
	Payload []byte
}

// Phase is the phase of the link to one peer.
type Phase uint8

// Link phases; PhaseNone means there is no link record.
const (
	PhaseNone Phase = iota
	PhaseDialing
	PhaseWaiting
	PhaseHandshaking
	PhaseEstablished
	PhaseBackoff
	PhaseRejected
	PhaseStopped // dialer only: the redial window ended without a link
)

// FailReason is the reason a link attempt or an established link failed.
type FailReason uint8

// Failure reasons; FailNone means no failure.
const (
	FailNone FailReason = iota
	FailUnreachable
	FailRoleMismatch
	FailVersionIncompatible
	FailNotAPeer
	FailQueueFull
	FailConnectionLost
	FailProtocol
	FailInboundLimit
	FailBothAcceptors
)

// Unexported failure reasons start at 64 so they never collide with an
// exported FailReason value.
const (
	failDuplicate             FailReason = 65
	failOldDialerRoleMismatch FailReason = 66
)

// RelayFailReason is the outcome of the latest dial attempt through a relay;
// RelayFailNone for every other outcome.
type RelayFailReason uint8

// Relay failure outcomes.
const (
	// RelayFailNone means no attempt through a relay failed in a reported way.
	RelayFailNone RelayFailReason = iota
	// RelayFailWrongEndpoint means the endpoint reached through the relay is not
	// the peer.
	RelayFailWrongEndpoint
	// RelayFailUserLimit means the relay refused because this side's relay user
	// exceeded a limit.
	RelayFailUserLimit
	// RelayFailCannotJoin means the relay cannot join the connection at this
	// time.
	RelayFailCannotJoin
	// RelayFailTargetNotRegistered means the relay states that the target is not
	// registered there.
	RelayFailTargetNotRegistered
	// RelayFailRelayFull means the relay is full.
	RelayFailRelayFull
	// RelayFailQuotaExhausted means this side's relay user's traffic quota is
	// used up.
	RelayFailQuotaExhausted
)

// RelayFailure is the latest dial attempt through a relay.
type RelayFailure struct {
	// Reason is the attempt's outcome.
	Reason RelayFailReason
	// Relay is the relay's canonical host:port; empty with RelayFailNone.
	Relay string
	// Limit is the Broker's name for the limit, the relay client error's
	// LimitName(); RelayFailUserLimit only, empty when unknown.
	Limit string
	// LimitValue is the limit's value; zero when the relay has not reported it.
	LimitValue int64
	// Until is when a used-up quota resets; zero when unknown.
	Until time.Time
	// DialWaitUntil is the relay client error's DialWaitUntil;
	// RelayFailUserLimit and RelayFailQuotaExhausted only.
	DialWaitUntil time.Time
}

// FailureReport describes a dial round that ended in backoff, rejected or
// stopped, or an incoming Hello refused for an incompatible link protocol
// version.
type FailureReport struct {
	// LastFailure is the record's most recent failure.
	LastFailure FailReason
	// LastRelayFailure is this side's latest relay attempt outcome, whichever
	// its role.
	LastRelayFailure RelayFailure
	// NotRegisteredOnly is true when every attempt of the round failed and
	// every relay tried said the peer is not registered there while this
	// Broker's own registration at that relay had lasted since before the link
	// went down.
	NotRegisteredOnly bool
}

// LinkState is the state of the link to one peer.
type LinkState struct {
	// Phase is the current phase.
	Phase Phase
	// Role is this side's role in the pair.
	Role        pairing.Role
	LastFailure FailReason // most recent failure; reset to FailNone once established
	PeerVersion uint32     // peer's version when LastFailure is FailVersionIncompatible, 0 if unknown
	NextDial    time.Time  // PhaseBackoff only
	// Via is the relay's canonical host:port when the link is established
	// through a relay; PhaseEstablished only, empty when direct.
	Via string
	// LastRelayFailure is this side's latest attempt through a relay, whichever
	// its role; establishment resets it.
	LastRelayFailure RelayFailure
	// OpenedHere is true in PhaseEstablished when this side opened the
	// current connection.
	OpenedHere bool
	// RedialUntil is the end of the current redial window for a dialer in
	// PhaseDialing, PhaseHandshaking or PhaseBackoff; zero otherwise.
	RedialUntil time.Time
	// StoppedSince is set only in PhaseStopped.
	StoppedSince time.Time
}

// windowKind names what began a redial window. Only windowLinkLoss has the
// reconnect grace period; the others double their waits from link.reconnect_min.
type windowKind uint8

const (
	windowLinkLoss  windowKind = iota // the installed connection ended, or Track replaced an established link
	windowStart                       // Start, for a dialer record
	windowPairing                     // a pairing committed without an established link
	windowKickRelay                   // KickRelay on a stopped record
	windowTrack                       // Track replacing a peer without an established link (link-startup-dial-and-redial)
	windowRedial                      // Redial, for a dialer record (link-startup-dial-and-redial)
)

var (
	// ErrNotEstablished reports that no link to the peer is established. The
	// broker maps it to peer_unreachable.
	ErrNotEstablished = errors.New("no link to the peer is established")
	// ErrQueueFull reports that the bounded send queue is full; the link is
	// closed as a result.
	ErrQueueFull = fmt.Errorf("%w: send queue full", ErrNotEstablished)
	// ErrLinkDown reports that the link went down after the request was sent
	// and before the reply arrived.
	ErrLinkDown = errors.New("the link went down before the reply arrived")
	// ErrClosed reports use of a Link that has been closed.
	ErrClosed = errors.New("the link is closed")
	// ErrInvalidKind reports a frame kind reserved for link and pairing.
	ErrInvalidKind = errors.New("frame kind is reserved for link and pairing")
	// ErrFrameTooLarge reports a frame whose encoded form exceeds
	// MaxMessageSize; it is refused before queueing, so the link stays up.
	ErrFrameTooLarge = errors.New("frame is larger than the message limit")
	// ErrNotOpener reports that the peer opened the link's current connection;
	// OpenData returns it without dialing, and broker waits for the peer's
	// file-transfer connection instead.
	ErrNotOpener = errors.New("link: the peer opened the link's current connection")
	// ErrNoCandidates reports that no candidate address of the peer is known.
	ErrNoCandidates = errors.New("link: no address of the peer is known")
	// ErrEstablished reports that the link to the peer is established.
	ErrEstablished = errors.New("link: the link is established")
	// ErrNoRecord reports that the peer has no link record.
	ErrNoRecord = fmt.Errorf("%w: no link record for the peer", ErrNotEstablished)
)

// UnsupportedError reports that the peer does not support the request kind.
type UnsupportedError struct {
	// Kind is the request kind the peer refused.
	Kind FrameKind
}

// Error returns the message naming the unsupported request kind.
func (e *UnsupportedError) Error() string {
	return fmt.Sprintf("the peer does not support request kind %d", e.Kind)
}
