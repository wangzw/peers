package mcpserver

import (
	"context"

	"github.com/wangzw/peers/pkg/peers"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// fileAgent is the part of a session's *peers.Agent the file tools use.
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

func fileToolsUnavailable(tool string) error {
	return toolError(openingPhrase(tool, callGeneric), "the file-transfer tools are not available yet", localpb.ErrorCode_ERROR_CODE_INTERNAL)
}

// SendFile is declared; its transfer engine call follows in a later change.
func (h *handlers) SendFile(context.Context, SendFileIn) (SendFileOut, error) {
	return SendFileOut{}, fileToolsUnavailable("send_file")
}

// AcceptFile is declared; its transfer engine call follows in a later change.
func (h *handlers) AcceptFile(context.Context, AcceptFileIn) (AcceptFileOut, error) {
	return AcceptFileOut{}, fileToolsUnavailable("accept_file")
}

// DeclineFile is declared; its transfer engine call follows in a later change.
func (h *handlers) DeclineFile(context.Context, DeclineFileIn) (DeclineFileOut, error) {
	return DeclineFileOut{}, fileToolsUnavailable("decline_file")
}

// CancelTransfer is declared; its transfer engine call follows in a later change.
func (h *handlers) CancelTransfer(context.Context, CancelTransferIn) (CancelTransferOut, error) {
	return CancelTransferOut{}, fileToolsUnavailable("cancel_transfer")
}

// ListTransfers is declared; its transfer engine call follows in a later change.
func (h *handlers) ListTransfers(context.Context, NoArgs) (ListTransfersOut, error) {
	return ListTransfersOut{}, fileToolsUnavailable("list_transfers")
}
