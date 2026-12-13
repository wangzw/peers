package transfer

import (
	"strconv"
	"time"
)

// State is where one transfer stands.
type State int

const (
	// StateHashing is an outgoing file being hashed after its checks passed.
	StateHashing State = iota + 1
	// StateOffered is an offer sent or received.
	StateOffered
	// StateAccepted is an offer the receiver accepted.
	StateAccepted
	// StateTransferring is a transfer moving its bytes.
	StateTransferring
	// StateCompleted is a transfer that verified and published its file.
	StateCompleted
	// StateFailed is a transfer that ended without a verified file.
	StateFailed
	// StateDeclined is an offer that was declined.
	StateDeclined
	// StateCancelled is a transfer either side cancelled.
	StateCancelled
	// StateExpired is an offer or accepted transfer that expired.
	StateExpired
)

// String returns the state's lowercase word.
func (s State) String() string {
	switch s {
	case StateHashing:
		return "hashing"
	case StateOffered:
		return "offered"
	case StateAccepted:
		return "accepted"
	case StateTransferring:
		return "transferring"
	case StateCompleted:
		return "completed"
	case StateFailed:
		return "failed"
	case StateDeclined:
		return "declined"
	case StateCancelled:
		return "cancelled"
	case StateExpired:
		return "expired"
	case 0:
		return "unknown"
	}
	return strconv.Itoa(int(s))
}

// terminal reports whether s ends the transfer.
func (s State) terminal() bool {
	switch s {
	case StateCompleted, StateFailed, StateDeclined, StateCancelled, StateExpired:
		return true
	}
	return false
}

// EventKind is the kind of change one Event reports. Its words are the SDK's
// FileEventKind words.
type EventKind int

const (
	// KindOffered is an incoming offer that passed the policy.
	KindOffered EventKind = iota + 1
	// KindOfferSent is an outgoing offer the Broker accepted.
	KindOfferSent
	// KindAccepted is an outgoing offer the other agent accepted.
	KindAccepted
	// KindDeclined is a declined offer.
	KindDeclined
	// KindReceived is an incoming file whose content verified and published.
	KindReceived
	// KindCompleted is an outgoing transfer that completed.
	KindCompleted
	// KindFailed is a transfer that failed.
	KindFailed
	// KindCancelled is a transfer either side cancelled.
	KindCancelled
	// KindExpired is a transfer that expired.
	KindExpired
)

// String returns the kind's lowercase word.
func (k EventKind) String() string {
	switch k {
	case KindOffered:
		return "offered"
	case KindOfferSent:
		return "offer_sent"
	case KindAccepted:
		return "accepted"
	case KindDeclined:
		return "declined"
	case KindReceived:
		return "received"
	case KindCompleted:
		return "completed"
	case KindFailed:
		return "failed"
	case KindCancelled:
		return "cancelled"
	case KindExpired:
		return "expired"
	case 0:
		return "unknown"
	}
	return strconv.Itoa(int(k))
}

// Transfer is one transfer's state, as the SDK's Transfer mirrors it.
type Transfer struct {
	OfferID, Peer, Name, SHA256, Reason, LocalPath string
	// Delivery is the offer's delivery: "inline" or "channel".
	Delivery    string
	Incoming    bool
	Size, Bytes int64
	State       State
	// Ended is the time the transfer reached a terminal state; zero while it
	// is active.
	Ended           time.Time
	SecurityWarning bool
}

// List holds an agent's active and finished transfers, newest first.
type List struct {
	Incoming []Transfer
	Outgoing []Transfer
}

// SourceInfo holds the other side's offer members a notice presents as
// unverified. They are the values the offer check accepted, otherwise the other
// side's claim.
type SourceInfo struct {
	SenderAddress, GivenPath, RealPath, Name, PathType string
	Size                                               int64
	SHA256                                             string
	Mode                                               uint32
	OwnerUID                                           uint32
	OwnerName, Modified, MediaType, Note, DeclineNote  string
	Expires                                            time.Time
	Reason                                             string
}

// LocalInfo holds the receiving side's items a notice presents.
type LocalInfo struct {
	ReceiveDir, Path string
	Mode             uint32
	Checked          bool
}

// Event is one report the engine hands to the SDK.
type Event struct {
	Kind     EventKind
	Transfer Transfer
	Source   *SourceInfo
	Local    *LocalInfo
}

// Options is the optional input of SendFile.
type Options struct {
	// Note is a free-text note sent with the offer.
	Note string
}

// Offer is what SendFile returns: the transfer it started.
type Offer struct {
	OfferID, Delivery string
	Size              int64
	State             State
}
