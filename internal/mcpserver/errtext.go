package mcpserver

import (
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

type callKind int

const (
	callGeneric callKind = iota
	callSend
	callConnect
	callRedial
)

type permNeed int

const (
	permNone permNeed = iota
	permRead
	permWrite
)

// Texts shown to the model. The local-state texts are format strings; the rest
// are used verbatim.
const (
	textStarting = "the connection to the Broker is still being set up; retry shortly"
	// textUnavailableNoReason is the whole sentence when no reason is known.
	textUnavailableNoReason = "the Broker is unavailable; retrying in the background."
	textVersionMismatch     = "%s. To fix it, %s"
	textNotRegistered       = "this session is not registered as an agent: %s"

	textNoInboxSocket = "the session had no inbox socket when this MCP server started; reconnect the MCP server with /mcp"
	textNoRecord      = "no Claude Code session record matches this session's inbox socket"
	textNameUnusable  = "this session cannot register because the session name %s"
	textSessionParked = "Claude Code moved this session's conversation to a background session; this session is not registered as an agent"
	textSessionEnded  = "this session has ended"
	// textNoCallIdentity is the explanation for a call without an identity when
	// the agent type supplies none of its own.
	textNoCallIdentity = "this tool call carried no session identity, so this session cannot register"

	textSendLost        = "lost contact with the Broker before it answered; the message may have been delivered, and sending it again may deliver it twice"
	textConnectLost     = "lost contact with the Broker before it answered. The pairing may still have completed; call list_brokers to check."
	textConnectPeerLost = "lost contact with the Broker before it answered. The link may still have been established; call list_brokers to check."
	textGenericLost     = "the Broker did not answer: %s"
	textPeerOffline     = "the other Broker is offline and refuses messages from other hosts; sending the same message again will not deliver it. Tell the other user by another means if you can."

	textNeedRead  = "The calling account needs read permission on the Broker's config file."
	textNeedWrite = "The calling account needs write permission on the Broker's config file."

	textNoDefaultTopic = "this session has no default topic; pass a topic in `name` to choose one"

	// The opencode agent type's not_registered texts.
	textOpencodeNoCallIdentity = "opencode sent no session id with this tool call, so this session cannot register; peers needs opencode 2.5.0 or later"
	textOpencodePrivateServer  = "this opencode session is served by a private server (started with --standalone, by opencode serve without --service, or through --server), which other agents cannot reach; start opencode without these options to receive messages"
	textOpencodeLookupFailed   = "the background service did not report the session's root, so this session did not register; call a tool again to retry"
)

func openingPhrase(tool string, kind callKind) string {
	switch kind {
	case callSend:
		return "Not sent"
	case callConnect, callRedial:
		return "Not connected"
	default:
		return tool + " failed"
	}
}

func openingPhraseForCode(tool string, kind callKind, code localpb.ErrorCode) string {
	if code == localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN {
		return "Delivery unknown"
	}
	return openingPhrase(tool, kind)
}

func toolError(phrase, body string, code localpb.ErrorCode) error {
	return fmt.Errorf("%s: %s (code: %s)", phrase, body, codeName(code))
}

// notRegisteredReason turns a not_registered reason into the sentence shown to
// the model; a non-empty detail from the Broker wins.
func notRegisteredReason(r localpb.NotRegisteredReason, detail string) string {
	if detail != "" {
		return detail
	}
	switch r {
	case localpb.NotRegisteredReason_NOT_REGISTERED_REASON_SESSION_RECORD_NOT_FOUND:
		return "no Claude Code session record matches this session's inbox socket"
	case localpb.NotRegisteredReason_NOT_REGISTERED_REASON_NAME_UNUSABLE:
		return "the session name is unusable (empty, or contains @ or *); rename the session"
	case localpb.NotRegisteredReason_NOT_REGISTERED_REASON_SOCKET_NOT_OWNED:
		return "the inbox socket is not owned by this account"
	case localpb.NotRegisteredReason_NOT_REGISTERED_REASON_SOCKET_PATH_MISSING:
		return "the session had no inbox socket when this MCP server started; reconnect the MCP server with /mcp"
	case localpb.NotRegisteredReason_NOT_REGISTERED_REASON_BROKER_DEGRADED:
		return "the Broker is running in a degraded, diagnostics-only mode; it cannot serve this call until the startup failure is fixed"
	case localpb.NotRegisteredReason_NOT_REGISTERED_REASON_ACCOUNT_HELPER_FAILED:
		return "the Broker's helper for this account failed to start or stopped responding; ask the administrator to check the Broker log"
	default:
		return "registration is still in progress"
	}
}

func rpcError(tool string, kind callKind, perm permNeed, err error) error {
	d := errorDetail(err)
	if d == nil {
		switch kind {
		case callSend:
			return toolError("Delivery unknown", textSendLost, localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN)
		case callConnect:
			return toolError("Not connected", textConnectLost, localpb.ErrorCode_ERROR_CODE_INTERNAL)
		case callRedial:
			return toolError("Not connected", textConnectPeerLost, localpb.ErrorCode_ERROR_CODE_INTERNAL)
		default:
			return toolError(openingPhrase(tool, kind), fmt.Sprintf(textGenericLost, rpcMessage(err)), localpb.ErrorCode_ERROR_CODE_INTERNAL)
		}
	}

	phrase := openingPhraseForCode(tool, kind, d.GetCode())
	body := phrase + ": " + stripResultPrefix(d.GetMessage())
	out := body + " (code: " + codeName(d.GetCode())
	if fp := d.GetOriginatingBrokerFingerprint(); len(fp) > 0 {
		out += "; reported by Broker " + hex.EncodeToString(fp)
	}
	out += ")"
	switch {
	case d.GetCode() == localpb.ErrorCode_ERROR_CODE_PERMISSION_DENIED && perm == permRead:
		out += ". " + textNeedRead
	case d.GetCode() == localpb.ErrorCode_ERROR_CODE_PERMISSION_DENIED && perm == permWrite:
		out += ". " + textNeedWrite
	case d.GetCode() == localpb.ErrorCode_ERROR_CODE_BROKER_OFFLINE:
		out += ". " + textPeerOffline
	}
	return errors.New(out)
}

// stripResultPrefix removes a result phrase the Broker already put on a
// message, so a message naming a different outcome does not keep its own.
func stripResultPrefix(message string) string {
	switch {
	case strings.HasPrefix(message, "Not sent: "):
		return strings.TrimPrefix(message, "Not sent: ")
	case strings.HasPrefix(message, "Delivery unknown: "):
		return strings.TrimPrefix(message, "Delivery unknown: ")
	case strings.HasPrefix(message, "Not connected: "):
		return strings.TrimPrefix(message, "Not connected: ")
	}
	return message
}

func errorDetail(err error) *localpb.ErrorDetail {
	s, _ := status.FromError(err)
	if s == nil {
		return nil
	}
	for _, detail := range s.Details() {
		if d, ok := detail.(*localpb.ErrorDetail); ok {
			return d
		}
	}
	return nil
}

func rpcMessage(err error) string {
	return status.Convert(err).Message()
}

// codeName returns the lower-case name of an error code; UNSPECIFIED and
// values outside the closed set are reported as internal.
func codeName(c localpb.ErrorCode) string {
	switch c {
	case localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT:
		return "invalid_argument"
	case localpb.ErrorCode_ERROR_CODE_TOO_LARGE:
		return "too_large"
	case localpb.ErrorCode_ERROR_CODE_NOT_FOUND:
		return "not_found"
	case localpb.ErrorCode_ERROR_CODE_AMBIGUOUS:
		return "ambiguous"
	case localpb.ErrorCode_ERROR_CODE_NOT_VISIBLE:
		return "not_visible"
	case localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE:
		return "peer_unreachable"
	case localpb.ErrorCode_ERROR_CODE_INBOX_UNWRITABLE:
		return "inbox_unwritable"
	case localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN:
		return "delivery_unknown"
	case localpb.ErrorCode_ERROR_CODE_PAIRING_REJECTED:
		return "pairing_rejected"
	case localpb.ErrorCode_ERROR_CODE_PERMISSION_DENIED:
		return "permission_denied"
	case localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED:
		return "not_registered"
	case localpb.ErrorCode_ERROR_CODE_VERSION_MISMATCH:
		return "version_mismatch"
	case localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED:
		return "quota_exceeded"
	case localpb.ErrorCode_ERROR_CODE_INTERNAL:
		return "internal"
	case localpb.ErrorCode_ERROR_CODE_BROKER_OFFLINE:
		return "broker_offline"
	case localpb.ErrorCode_ERROR_CODE_BROKER_DEGRADED:
		return "broker_degraded"
	case localpb.ErrorCode_ERROR_CODE_RELAY_FAILED:
		return "relay_failed"
	case localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST:
		return "connection_lost"
	case localpb.ErrorCode_ERROR_CODE_REFUSED:
		return "refused"
	case localpb.ErrorCode_ERROR_CODE_BUSY:
		return "busy"
	default:
		return "internal"
	}
}
