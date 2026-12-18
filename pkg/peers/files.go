package peers

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/wangzw/peers/pkg/peers/internal/transfer"
	"github.com/wangzw/peers/pkg/peers/localpb"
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
	// FileOfferSent is an outgoing offer its Broker accepted. It is reported at
	// most once per transfer and precedes the transfer's FileAccepted or
	// FileDeclined.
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
	// Delivery is the offer's delivery, "inline" or "channel".
	Delivery string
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
	// Ended is when the transfer reached a terminal state; zero while it is
	// active.
	Ended time.Time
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

// SendFile offers path to the agent at to, checks the file and returns the
// transfer in TransferHashing; hashing and sending the offer continue in the
// background. The file policy comes from the Broker each time. While the agent
// is not registered it returns an error matching ErrNotRegistered.
func (a *Agent) SendFile(ctx context.Context, to, path string, o FileOptions) (FileOffer, error) {
	if _, _, ok := a.registered(); !ok {
		return FileOffer{}, notRegisteredSDKError()
	}
	off, err := a.engine.SendFile(ctx, to, path, transfer.Options{Note: o.Note})
	if err != nil {
		return FileOffer{}, fileError(err)
	}
	return FileOffer{
		OfferID:  off.OfferID,
		Delivery: off.Delivery,
		Size:     off.Size,
		State:    fileState(off.State),
	}, nil
}

// AcceptFile accepts one incoming offer and returns the receiving directory
// once the first accept send was attempted. While the agent is not registered
// it returns an error matching ErrNotRegistered.
func (a *Agent) AcceptFile(ctx context.Context, offerID string) (string, error) {
	if _, _, ok := a.registered(); !ok {
		return "", notRegisteredSDKError()
	}
	dir, err := a.engine.AcceptFile(ctx, offerID)
	return dir, fileError(err)
}

// DeclineFile declines one incoming offer with a note. While the agent is not
// registered it returns an error matching ErrNotRegistered.
func (a *Agent) DeclineFile(ctx context.Context, offerID, note string) error {
	if _, _, ok := a.registered(); !ok {
		return notRegisteredSDKError()
	}
	return fileError(a.engine.DeclineFile(ctx, offerID, note))
}

// CancelTransfer cancels one transfer and tells the other side. While the
// agent is not registered it returns an error matching ErrNotRegistered.
func (a *Agent) CancelTransfer(ctx context.Context, offerID string) error {
	if _, _, ok := a.registered(); !ok {
		return notRegisteredSDKError()
	}
	return fileError(a.engine.CancelTransfer(ctx, offerID))
}

// Transfers returns the agent's active and finished transfers, newest first. It
// answers at any time, whether or not the agent is registered.
func (a *Agent) Transfers() TransferList {
	return fileList(a.engine.Transfers())
}

// dispatchFile hands one file delivery to the engine and returns the function
// to run after the delivery is reported.
func (a *Agent) dispatchFile(ev *localpb.Delivery) func() {
	if a.engine == nil {
		return nil
	}
	return a.engine.Dispatch(ev)
}

// handleFileEvent builds a FileEvent from one engine report and hands it to the
// program's FileHandler.
func (a *Agent) handleFileEvent(ev transfer.Event) {
	if a.fileHandler == nil {
		return
	}
	kind := fileEventKind(ev.Kind)
	t := fileTransfer(ev.Transfer)
	local := fileLocal(ev.Local)
	if local != nil {
		local.Tools = a.opts.FileNoticeTools
	}
	notice := fileNotice(kind, t, fileSource(ev.Source), local)
	a.fileHandler.HandleFile(context.Background(), FileEvent{Kind: kind, Transfer: t, Notice: notice})
}

// fileError maps an engine error to the SDK's error and a closed engine to
// ErrNotRegistered.
func fileError(err error) error {
	if err == nil {
		return nil
	}
	var te *transfer.Error
	if errors.As(err, &te) {
		return newLocalError(fileCode(te.Code), te.Text)
	}
	return notRegisteredSDKError()
}

// fileCode maps an engine error code's name to the SDK code.
func fileCode(name string) Code {
	switch name {
	case "invalid_argument":
		return CodeInvalidArgument
	case "not_found":
		return CodeNotFound
	case "quota_exceeded":
		return CodeQuotaExceeded
	}
	return CodeInternal
}

// fileState maps the engine's state to the SDK's.
func fileState(s transfer.State) TransferState {
	switch s {
	case transfer.StateHashing:
		return TransferHashing
	case transfer.StateOffered:
		return TransferOffered
	case transfer.StateAccepted:
		return TransferAccepted
	case transfer.StateTransferring:
		return TransferTransferring
	case transfer.StateCompleted:
		return TransferCompleted
	case transfer.StateFailed:
		return TransferFailed
	case transfer.StateDeclined:
		return TransferDeclined
	case transfer.StateCancelled:
		return TransferCancelled
	case transfer.StateExpired:
		return TransferExpired
	}
	return 0
}

// fileEventKind maps the engine's event kind to the SDK's.
func fileEventKind(k transfer.EventKind) FileEventKind {
	switch k {
	case transfer.KindOffered:
		return FileOffered
	case transfer.KindOfferSent:
		return FileOfferSent
	case transfer.KindAccepted:
		return FileAccepted
	case transfer.KindDeclined:
		return FileDeclined
	case transfer.KindReceived:
		return FileReceived
	case transfer.KindCompleted:
		return FileCompleted
	case transfer.KindFailed:
		return FileFailed
	case transfer.KindCancelled:
		return FileCancelled
	case transfer.KindExpired:
		return FileExpired
	}
	return 0
}

// fileTransfer maps the engine's transfer snapshot to the SDK's.
func fileTransfer(t transfer.Transfer) Transfer {
	return Transfer{
		OfferID:         t.OfferID,
		Peer:            t.Peer,
		Name:            t.Name,
		Delivery:        t.Delivery,
		SHA256:          t.SHA256,
		Reason:          t.Reason,
		LocalPath:       t.LocalPath,
		Incoming:        t.Incoming,
		Size:            t.Size,
		Bytes:           t.Bytes,
		State:           fileState(t.State),
		Ended:           t.Ended,
		SecurityWarning: t.SecurityWarning,
	}
}

// fileList maps the engine's transfer list to the SDK's.
func fileList(l transfer.List) TransferList {
	out := TransferList{
		Incoming: make([]Transfer, 0, len(l.Incoming)),
		Outgoing: make([]Transfer, 0, len(l.Outgoing)),
	}
	for _, t := range l.Incoming {
		out.Incoming = append(out.Incoming, fileTransfer(t))
	}
	for _, t := range l.Outgoing {
		out.Outgoing = append(out.Outgoing, fileTransfer(t))
	}
	return out
}

// fileSource maps the engine's source information to the notice's.
func fileSource(s *transfer.SourceInfo) *noticeSource {
	if s == nil {
		return nil
	}
	return &noticeSource{
		SenderAddress: s.SenderAddress,
		GivenPath:     s.GivenPath,
		RealPath:      s.RealPath,
		Name:          s.Name,
		PathType:      s.PathType,
		Size:          s.Size,
		SHA256:        s.SHA256,
		Mode:          s.Mode,
		OwnerUID:      s.OwnerUID,
		OwnerName:     s.OwnerName,
		Modified:      s.Modified,
		MediaType:     s.MediaType,
		Note:          s.Note,
		DeclineNote:   s.DeclineNote,
		Expires:       s.Expires,
		Reason:        s.Reason,
	}
}

// fileLocal maps the engine's local information to the notice's.
func fileLocal(l *transfer.LocalInfo) *noticeLocal {
	if l == nil {
		return nil
	}
	return &noticeLocal{
		ReceiveDir: l.ReceiveDir,
		Path:       l.Path,
		Mode:       l.Mode,
		Checked:    l.Checked,
	}
}
