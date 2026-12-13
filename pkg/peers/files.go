package peers

import (
	"context"
	"fmt"
)

// FileHandler is optional: a Handler that also implements it learns of file
// transfers and accepts an offer only by calling AcceptFile; without it every
// offer that passes the policy is declined not_supported.
type FileHandler interface {
	HandleFile(ctx context.Context, e FileEvent)
}

// FileOptions is the optional input of SendFile.
type FileOptions struct {
	// Note is a free-text note sent with the offer.
	Note string
}

// FileOffer describes a file the SDK accepted to send, as SendFile returns it.
type FileOffer struct {
	// OfferID names the transfer.
	OfferID string
	// Delivery is "inline" or "channel".
	Delivery string
	// Size is the file's size in bytes.
	Size int64
	// State is TransferHashing when SendFile returns.
	State TransferState
}

// FileEvent reports one change in a transfer to a FileHandler.
type FileEvent struct {
	// Kind is what changed.
	Kind FileEventKind
	// Transfer describes the transfer the event is about.
	Transfer Transfer
	// Notice is the notice body, with the other side's strings quoted.
	Notice string
}

// FileEventKind is the kind of change a FileEvent reports.
type FileEventKind int

const (
	// FileOffered is an incoming offer.
	FileOffered FileEventKind = iota + 1
	// FileOfferSent is an outgoing offer that reached the other side.
	FileOfferSent
	// FileAccepted is an offer the receiver accepted.
	FileAccepted
	// FileDeclined is an offer the receiver declined, or the sender's offer
	// that a Broker refused busy over a pending-offer cap.
	FileDeclined
	// FileReceived is an incoming file whose content has arrived.
	FileReceived
	// FileCompleted is a transfer that completed.
	FileCompleted
	// FileFailed is a transfer that failed.
	FileFailed
	// FileCancelled is a transfer either side cancelled.
	FileCancelled
	// FileExpired is an offer that expired before it was accepted, or an
	// accepted transfer whose resume window ran out or whose other side
	// reported an expired result.
	FileExpired
)

// String returns the event kind's lowercase word; zero renders as "unknown"
// and an undefined value as its decimal number.
func (k FileEventKind) String() string {
	switch k {
	case FileOffered:
		return "offered"
	case FileOfferSent:
		return "offer_sent"
	case FileAccepted:
		return "accepted"
	case FileDeclined:
		return "declined"
	case FileReceived:
		return "received"
	case FileCompleted:
		return "completed"
	case FileFailed:
		return "failed"
	case FileCancelled:
		return "cancelled"
	case FileExpired:
		return "expired"
	}
	if k == 0 {
		return "unknown"
	}
	return fmt.Sprintf("%d", int(k))
}

// TransferState is where a transfer stands.
type TransferState int

const (
	// TransferHashing is a sender computing the file's checksums.
	TransferHashing TransferState = iota + 1
	// TransferOffered is an offer sent or received.
	TransferOffered
	// TransferAccepted is an offer the receiver accepted.
	TransferAccepted
	// TransferTransferring is a transfer moving its bytes.
	TransferTransferring
	// TransferCompleted is a transfer that completed.
	TransferCompleted
	// TransferFailed is a transfer that failed.
	TransferFailed
	// TransferDeclined is an offer that was declined.
	TransferDeclined
	// TransferCancelled is a transfer either side cancelled.
	TransferCancelled
	// TransferExpired is an offer that expired.
	TransferExpired
)

// String returns the state's lowercase word; zero renders as "unknown" and an
// undefined value as its decimal number.
func (s TransferState) String() string {
	switch s {
	case TransferHashing:
		return "hashing"
	case TransferOffered:
		return "offered"
	case TransferAccepted:
		return "accepted"
	case TransferTransferring:
		return "transferring"
	case TransferCompleted:
		return "completed"
	case TransferFailed:
		return "failed"
	case TransferDeclined:
		return "declined"
	case TransferCancelled:
		return "cancelled"
	case TransferExpired:
		return "expired"
	}
	if s == 0 {
		return "unknown"
	}
	return fmt.Sprintf("%d", int(s))
}

// Transfer describes one file transfer.
type Transfer struct {
	// OfferID names the transfer.
	OfferID string
	// Peer is the other agent's address.
	Peer string
	// Name is the sender's unverified claim of the file name.
	Name string
	// SHA256 is the file's hexadecimal SHA-256.
	SHA256 string
	// Reason is the failure, decline or cancel reason; empty when none.
	Reason string
	// LocalPath is the written path of a completed incoming transfer only.
	LocalPath string
	// Incoming is true for a transfer this side receives.
	Incoming bool
	// Size is the file's size in bytes.
	Size int64
	// Bytes is the number of bytes transferred so far.
	Bytes int64
	// State is where the transfer stands.
	State TransferState
	// SecurityWarning is set when a check failed in a way that suggests a
	// security risk.
	SecurityWarning bool
}

// TransferList holds the transfers an agent knows of, newest state each.
type TransferList struct {
	// Incoming lists transfers this side receives.
	Incoming []Transfer
	// Outgoing lists transfers this side sends.
	Outgoing []Transfer
}
