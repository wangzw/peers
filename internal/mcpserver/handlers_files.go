package mcpserver

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/wangzw/peers/pkg/peers"
	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

const (
	// fileTransferRPCTimeout bounds send_file, accept_file, decline_file and
	// cancel_transfer. send_file returns once the policy and path checks pass,
	// so no file size reaches the limit.
	fileTransferRPCTimeout = 30 * time.Second
	// listTransfersRPCTimeout bounds list_transfers, which reads the engine's
	// memory.
	listTransfersRPCTimeout = 10 * time.Second
)

const (
	sendFileResult       = "The offer was accepted for sending; hashing and the offer continue in the background, and the outcome arrives as a notice from `peers file transfer`."
	acceptFileResult     = "Accepted; the file will be written in the receiving directory."
	declineFileResult    = "Declined."
	cancelTransferResult = "Cancelled."
	cancelNoChangeResult = "The transfer had already ended; nothing changed."
)

// fileAgent is the part of a session's *peers.Agent the file tools use. Tests
// substitute a fake.
type fileAgent interface {
	SendFile(ctx context.Context, to, path string, o peers.FileOptions) (peers.FileOffer, error)
	AcceptFile(ctx context.Context, offerID string) (string, error)
	DeclineFile(ctx context.Context, offerID, note string) error
	CancelTransfer(ctx context.Context, offerID string) error
	Transfers() peers.TransferList
}

// fileAgentAccess is the registration that can name the *peers.Agent its file
// tools act for.
type fileAgentAccess interface {
	FileAgent() fileAgent
}

// fileAgentFor returns the calling session's agent, or the not-registered text
// when no registration holds one.
func (h *handlers) fileAgentFor(ctx context.Context, tool string) (fileAgent, error) {
	access := h.accessFor(ctx)
	holder, ok := access.(fileAgentAccess)
	if !ok {
		return nil, toolError(openingPhrase(tool, callGeneric), registrationNotRegisteredMessage, localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED)
	}
	agent := holder.FileAgent()
	if agent == nil {
		return nil, toolError(openingPhrase(tool, callGeneric), registrationNotRegisteredMessage, localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED)
	}
	return agent, nil
}

// SendFile offers one file to another agent through the SDK's transfer engine.
func (h *handlers) SendFile(ctx context.Context, in SendFileIn) (SendFileOut, error) {
	if _, err := h.preflight(ctx, "send_file", callGeneric); err != nil {
		return SendFileOut{}, err
	}
	agent, err := h.fileAgentFor(ctx, "send_file")
	if err != nil {
		return SendFileOut{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, fileTransferRPCTimeout)
	defer cancel()
	offer, err := agent.SendFile(ctx, in.To, in.Path, peers.FileOptions{Note: in.Note})
	if err != nil {
		return SendFileOut{}, fileToolError("send_file", err)
	}
	return SendFileOut{
		OfferID:  offer.OfferID,
		Delivery: offer.Delivery,
		Size:     offer.Size,
		State:    offer.State.String(),
		Result:   sendFileResult,
	}, nil
}

// AcceptFile accepts one incoming offer.
func (h *handlers) AcceptFile(ctx context.Context, in AcceptFileIn) (AcceptFileOut, error) {
	if _, err := h.preflight(ctx, "accept_file", callGeneric); err != nil {
		return AcceptFileOut{}, err
	}
	agent, err := h.fileAgentFor(ctx, "accept_file")
	if err != nil {
		return AcceptFileOut{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, fileTransferRPCTimeout)
	defer cancel()
	directory, err := agent.AcceptFile(ctx, in.OfferID)
	if err != nil {
		return AcceptFileOut{}, fileToolError("accept_file", err)
	}
	return AcceptFileOut{OfferID: in.OfferID, Directory: directory, Result: acceptFileResult}, nil
}

// DeclineFile declines one incoming offer.
func (h *handlers) DeclineFile(ctx context.Context, in DeclineFileIn) (DeclineFileOut, error) {
	if _, err := h.preflight(ctx, "decline_file", callGeneric); err != nil {
		return DeclineFileOut{}, err
	}
	agent, err := h.fileAgentFor(ctx, "decline_file")
	if err != nil {
		return DeclineFileOut{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, fileTransferRPCTimeout)
	defer cancel()
	if err := agent.DeclineFile(ctx, in.OfferID, in.Note); err != nil {
		return DeclineFileOut{}, fileToolError("decline_file", err)
	}
	return DeclineFileOut{Result: declineFileResult}, nil
}

// CancelTransfer cancels one transfer in either direction. A transfer that had
// already ended and that the call left unchanged does not report a cancellation.
func (h *handlers) CancelTransfer(ctx context.Context, in CancelTransferIn) (CancelTransferOut, error) {
	if _, err := h.preflight(ctx, "cancel_transfer", callGeneric); err != nil {
		return CancelTransferOut{}, err
	}
	agent, err := h.fileAgentFor(ctx, "cancel_transfer")
	if err != nil {
		return CancelTransferOut{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, fileTransferRPCTimeout)
	defer cancel()
	before, had := transferState(agent.Transfers(), in.OfferID)
	if err := agent.CancelTransfer(ctx, in.OfferID); err != nil {
		return CancelTransferOut{}, fileToolError("cancel_transfer", err)
	}
	after, _ := transferState(agent.Transfers(), in.OfferID)
	if had && transferFinished(before) && before == after {
		return CancelTransferOut{Result: cancelNoChangeResult}, nil
	}
	return CancelTransferOut{Result: cancelTransferResult}, nil
}

// transferState returns the state of the transfer with offerID.
func transferState(list peers.TransferList, offerID string) (peers.TransferState, bool) {
	for _, t := range list.Incoming {
		if t.OfferID == offerID {
			return t.State, true
		}
	}
	for _, t := range list.Outgoing {
		if t.OfferID == offerID {
			return t.State, true
		}
	}
	return 0, false
}

// ListTransfers lists the calling agent's transfers, newest first, within the
// result's frame bound.
func (h *handlers) ListTransfers(ctx context.Context, _ NoArgs) (ListTransfersOut, error) {
	if _, err := h.preflight(ctx, "list_transfers", callGeneric); err != nil {
		return ListTransfersOut{}, err
	}
	agent, err := h.fileAgentFor(ctx, "list_transfers")
	if err != nil {
		return ListTransfersOut{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, listTransfersRPCTimeout)
	defer cancel()
	list, err := transfersWithin(ctx, agent)
	if err != nil {
		return ListTransfersOut{}, fileToolError("list_transfers", err)
	}
	return fitTransferList(list), nil
}

// deadlineTransfers is a test-only seam: a fake implements it to observe the
// list call's deadline. The production *peers.Agent answers from memory and
// has no such method.
type deadlineTransfers interface {
	transfersBy(ctx context.Context) peers.TransferList
}

// transfersWithin returns the engine's list under ctx. A double that observes
// the deadline answers directly; the engine's own answer is bounded by ctx
// even though it answers from memory.
func transfersWithin(ctx context.Context, agent fileAgent) (peers.TransferList, error) {
	if dt, ok := agent.(deadlineTransfers); ok {
		return dt.transfersBy(ctx), nil
	}
	done := make(chan peers.TransferList, 1)
	go func() { done <- agent.Transfers() }()
	select {
	case list := <-done:
		return list, nil
	case <-ctx.Done():
		return peers.TransferList{}, ctx.Err()
	}
}

// fileToolError renders an error the transfer engine returned, keeping the
// engine's text unchanged and naming its code.
func fileToolError(tool string, err error) error {
	if err == nil {
		return nil
	}
	var pe *peers.Error
	if errors.As(err, &pe) || errorDetail(err) != nil {
		return rpcError(tool, callGeneric, permNone, err)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return toolError(openingPhrase(tool, callGeneric), "the Broker did not answer: "+err.Error(), localpb.ErrorCode_ERROR_CODE_INTERNAL)
	}
	return toolError(openingPhrase(tool, callGeneric), err.Error(), localpb.ErrorCode_ERROR_CODE_INTERNAL)
}

// fitTransferList quotes each entry's strings and holds the encoded result to
// envelope.MaxFrameBytes. While it is over, the finished entry that ended
// earliest across both lists is left out first; once only active entries
// remain, the quoted fields are shortened by halving their limit until the
// result fits or no limit is left.
func fitTransferList(list peers.TransferList) ListTransfersOut {
	incoming := append([]peers.Transfer(nil), list.Incoming...)
	outgoing := append([]peers.Transfer(nil), list.Outgoing...)
	limit := envelope.MaxNoticeFieldBytes
	truncated := false
	for {
		out := ListTransfersOut{
			Incoming:  renderTransfers(incoming, limit),
			Outgoing:  renderTransfers(outgoing, limit),
			Truncated: truncated,
		}
		if encodedLen(out) <= envelope.MaxFrameBytes {
			return out
		}
		if dropOldestFinished(&incoming, &outgoing) {
			truncated = true
			continue
		}
		if limit == 0 {
			return out
		}
		limit /= 2
		truncated = true
	}
}

// renderTransfers converts one side's transfers to result entries, quoting every
// string the other side supplied with at most limit bytes.
func renderTransfers(transfers []peers.Transfer, limit int) []TransferOut {
	out := make([]TransferOut, 0, len(transfers))
	for _, t := range transfers {
		entry := TransferOut{
			OfferID:   t.OfferID,
			Peer:      quotedString(envelope.QuoteUntrustedMax(t.Peer, limit)),
			Name:      quotedString(envelope.QuoteUntrustedMax(t.Name, limit)),
			Size:      t.Size,
			Delivery:  t.Delivery,
			SHA256:    t.SHA256,
			State:     t.State.String(),
			Bytes:     t.Bytes,
			LocalPath: t.LocalPath,
		}
		if t.Reason != "" {
			entry.Reason = quotedString(envelope.QuoteUntrustedMax(t.Reason, limit))
		}
		out = append(out, entry)
	}
	return out
}

// finishedCandidate is one finished entry the frame bound may drop.
type finishedCandidate struct {
	incoming bool
	index    int
	ended    time.Time
}

// dropOldestFinished removes the finished entry that ended earliest across the
// two lists, so neither list's own order decides. A zero Ended, which a finished
// transfer should not have, loses to a set one; equal times drop the entry
// further from its head, ties going to the outgoing list. It reports whether it
// removed one.
func dropOldestFinished(incoming, outgoing *[]peers.Transfer) bool {
	best := finishedCandidate{index: -1}
	consider := func(entry peers.Transfer, incomingList bool, index int) {
		candidate := finishedCandidate{incoming: incomingList, index: index, ended: entry.Ended}
		if best.index < 0 || olderFinished(candidate, best) {
			best = candidate
		}
	}
	for i, t := range *incoming {
		if transferFinished(t.State) {
			consider(t, true, i)
		}
	}
	for i, t := range *outgoing {
		if transferFinished(t.State) {
			consider(t, false, i)
		}
	}
	if best.index < 0 {
		return false
	}
	if best.incoming {
		*incoming = append((*incoming)[:best.index], (*incoming)[best.index+1:]...)
	} else {
		*outgoing = append((*outgoing)[:best.index], (*outgoing)[best.index+1:]...)
	}
	return true
}

// olderFinished reports whether a is dropped before b.
func olderFinished(a, b finishedCandidate) bool {
	switch {
	case a.ended.IsZero() && !b.ended.IsZero():
		return false
	case !a.ended.IsZero() && b.ended.IsZero():
		return true
	case a.ended.Before(b.ended):
		return true
	case b.ended.Before(a.ended):
		return false
	}
	if a.index != b.index {
		return a.index > b.index
	}
	return !a.incoming && b.incoming
}

// transferFinished reports whether a transfer in this state is finished.
func transferFinished(state peers.TransferState) bool {
	switch state {
	case peers.TransferCompleted, peers.TransferFailed, peers.TransferDeclined,
		peers.TransferCancelled, peers.TransferExpired:
		return true
	}
	return false
}

// encodedLen returns the length of v's JSON encoding.
func encodedLen(v any) int {
	b, err := json.Marshal(v)
	if err != nil {
		return int(^uint(0) >> 1)
	}
	return len(b)
}
