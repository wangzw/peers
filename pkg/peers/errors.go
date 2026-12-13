package peers

import (
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// Code identifies a Broker error; each value equals the number of one
// localpb.ErrorCode, so localpb.ErrorCode(c) converts.
type Code int

const (
	CodeUnspecified      Code = Code(localpb.ErrorCode_ERROR_CODE_UNSPECIFIED)
	CodeInvalidArgument  Code = Code(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT)
	CodeTooLarge         Code = Code(localpb.ErrorCode_ERROR_CODE_TOO_LARGE)
	CodeNotFound         Code = Code(localpb.ErrorCode_ERROR_CODE_NOT_FOUND)
	CodeAmbiguous        Code = Code(localpb.ErrorCode_ERROR_CODE_AMBIGUOUS)
	CodeNotVisible       Code = Code(localpb.ErrorCode_ERROR_CODE_NOT_VISIBLE)
	CodePeerUnreachable  Code = Code(localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE)
	CodeInboxUnwritable  Code = Code(localpb.ErrorCode_ERROR_CODE_INBOX_UNWRITABLE)
	CodeDeliveryUnknown  Code = Code(localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN)
	CodePairingRejected  Code = Code(localpb.ErrorCode_ERROR_CODE_PAIRING_REJECTED)
	CodePermissionDenied Code = Code(localpb.ErrorCode_ERROR_CODE_PERMISSION_DENIED)
	CodeNotRegistered    Code = Code(localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED)
	CodeVersionMismatch  Code = Code(localpb.ErrorCode_ERROR_CODE_VERSION_MISMATCH)
	CodeQuotaExceeded    Code = Code(localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED)
	CodeInternal         Code = Code(localpb.ErrorCode_ERROR_CODE_INTERNAL)
	CodeBrokerOffline    Code = Code(localpb.ErrorCode_ERROR_CODE_BROKER_OFFLINE)
	CodeBrokerDegraded   Code = Code(localpb.ErrorCode_ERROR_CODE_BROKER_DEGRADED)
	CodeRelayFailed      Code = Code(localpb.ErrorCode_ERROR_CODE_RELAY_FAILED)
	CodeConnectionLost   Code = Code(localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST)
	CodeRefused          Code = Code(localpb.ErrorCode_ERROR_CODE_REFUSED)
	CodeBusy             Code = Code(localpb.ErrorCode_ERROR_CODE_BUSY)
)

// String returns the code's name as the local interface spells it after
// ERROR_CODE_, lowercased; an unknown number renders as its decimal value.
func (c Code) String() string {
	switch c {
	case CodeUnspecified:
		return "unspecified"
	case CodeInvalidArgument:
		return "invalid_argument"
	case CodeTooLarge:
		return "too_large"
	case CodeNotFound:
		return "not_found"
	case CodeAmbiguous:
		return "ambiguous"
	case CodeNotVisible:
		return "not_visible"
	case CodePeerUnreachable:
		return "peer_unreachable"
	case CodeInboxUnwritable:
		return "inbox_unwritable"
	case CodeDeliveryUnknown:
		return "delivery_unknown"
	case CodePairingRejected:
		return "pairing_rejected"
	case CodePermissionDenied:
		return "permission_denied"
	case CodeNotRegistered:
		return "not_registered"
	case CodeVersionMismatch:
		return "version_mismatch"
	case CodeQuotaExceeded:
		return "quota_exceeded"
	case CodeInternal:
		return "internal"
	case CodeBrokerOffline:
		return "broker_offline"
	case CodeBrokerDegraded:
		return "broker_degraded"
	case CodeRelayFailed:
		return "relay_failed"
	case CodeConnectionLost:
		return "connection_lost"
	case CodeRefused:
		return "refused"
	case CodeBusy:
		return "busy"
	}
	return fmt.Sprintf("%d", int(c))
}

// Error is one Broker error. Code is its code; Reason is the Broker's
// not_registered reason while the agent is Waiting and is empty otherwise;
// Message is the Broker's text; Broker is the fingerprint of the Broker that
// produced it, in hexadecimal, when it came over a link; RelayReason names the
// relay failure for relay_failed.
type Error struct {
	Code        Code
	Reason      string
	Message     string
	Broker      string
	RelayReason string

	// st is the gRPC status the error was converted from; nil for an error the
	// SDK builds itself.
	st *status.Status
}

// Error returns the code's name followed by the Broker's message.
func (e *Error) Error() string {
	return e.Code.String() + ": " + e.Message
}

// Is reports whether target is the sentinel of e's code.
func (e *Error) Is(target error) bool {
	s, ok := target.(*sentinel)
	return ok && s.code == e.Code
}

// GRPCStatus returns the status the error was converted from, or one carrying
// an ErrorDetail built from the error's fields.
func (e *Error) GRPCStatus() *status.Status {
	if e.st != nil {
		return e.st
	}
	st := status.New(grpcCode(e.Code), e.Message)
	detail := &localpb.ErrorDetail{Code: localpb.ErrorCode(e.Code), Message: e.Message}
	if e.Broker != "" {
		if fp, err := hex.DecodeString(e.Broker); err == nil {
			detail.OriginatingBrokerFingerprint = fp
		}
	}
	if e.Code == CodeRelayFailed {
		detail.RelayReason = relayReasonValue(e.RelayReason)
	}
	if detailed, err := st.WithDetails(detail); err == nil {
		return detailed
	}
	return st
}

// sentinel is the value of a package-level Err* variable.
type sentinel struct {
	code Code
}

func (s *sentinel) Error() string { return s.code.String() }

// The sentinels below are the targets an *Error matches with errors.Is: each
// matches an error of its code and no other. ErrNotRegistered is also what
// WaitRegistered returns after Close.
var (
	// ErrNotFound matches an error of code not_found.
	ErrNotFound error = &sentinel{CodeNotFound}
	// ErrAmbiguous matches an error of code ambiguous.
	ErrAmbiguous error = &sentinel{CodeAmbiguous}
	// ErrNotVisible matches an error of code not_visible.
	ErrNotVisible error = &sentinel{CodeNotVisible}
	// ErrPeerUnreachable matches an error of code peer_unreachable.
	ErrPeerUnreachable error = &sentinel{CodePeerUnreachable}
	// ErrInboxUnwritable matches an error of code inbox_unwritable.
	ErrInboxUnwritable error = &sentinel{CodeInboxUnwritable}
	// ErrDeliveryUnknown matches an error of code delivery_unknown.
	ErrDeliveryUnknown error = &sentinel{CodeDeliveryUnknown}
	// ErrTooLarge matches an error of code too_large.
	ErrTooLarge error = &sentinel{CodeTooLarge}
	// ErrInvalidArgument matches an error of code invalid_argument.
	ErrInvalidArgument error = &sentinel{CodeInvalidArgument}
	// ErrNotRegistered matches an error of code not_registered.
	ErrNotRegistered error = &sentinel{CodeNotRegistered}
	// ErrVersionMismatch matches an error of code version_mismatch.
	ErrVersionMismatch error = &sentinel{CodeVersionMismatch}
	// ErrQuotaExceeded matches an error of code quota_exceeded.
	ErrQuotaExceeded error = &sentinel{CodeQuotaExceeded}
	// ErrBrokerOffline matches an error of code broker_offline.
	ErrBrokerOffline error = &sentinel{CodeBrokerOffline}
	// ErrBrokerDegraded matches an error of code broker_degraded.
	ErrBrokerDegraded error = &sentinel{CodeBrokerDegraded}
	// ErrRelayFailed matches an error of code relay_failed.
	ErrRelayFailed error = &sentinel{CodeRelayFailed}
	// ErrConnectionLost matches an error of code connection_lost.
	ErrConnectionLost error = &sentinel{CodeConnectionLost}
	// ErrRefused matches an error of code refused.
	ErrRefused error = &sentinel{CodeRefused}
	// ErrBusy matches an error of code busy.
	ErrBusy error = &sentinel{CodeBusy}
	// ErrInternal matches an error of code internal.
	ErrInternal error = &sentinel{CodeInternal}
	// ErrPairingRejected matches an error of code pairing_rejected.
	ErrPairingRejected error = &sentinel{CodePairingRejected}
	// ErrPermissionDenied matches an error of code permission_denied.
	ErrPermissionDenied error = &sentinel{CodePermissionDenied}
)

// newErrorFromDetail converts one wire error into an *Error, keeping st as the
// status GRPCStatus returns.
func newErrorFromDetail(d *localpb.ErrorDetail, st *status.Status) *Error {
	if d == nil {
		return &Error{Code: CodeInternal, st: st}
	}
	e := &Error{
		Code:    Code(d.GetCode()),
		Message: d.GetMessage(),
		Broker:  hex.EncodeToString(d.GetOriginatingBrokerFingerprint()),
		st:      st,
	}
	if d.GetCode() == localpb.ErrorCode_ERROR_CODE_RELAY_FAILED {
		e.RelayReason = relayReasonName(d.GetRelayReason())
	}
	return e
}

// errorFromStream converts err into an *Error when it carries one
// ErrorDetail.
func errorFromStream(err error) (*Error, *status.Status) {
	st, ok := status.FromError(err)
	if !ok || st == nil {
		return nil, nil
	}
	for _, detail := range st.Details() {
		if d, ok := detail.(*localpb.ErrorDetail); ok {
			return newErrorFromDetail(d, st), st
		}
	}
	return nil, nil
}

// newLocalError builds an SDK error for a local refusal.
func newLocalError(code Code, message string) *Error {
	return &Error{Code: code, Message: message}
}

// grpcCode maps a code to the gRPC code the Broker answers it with.
func grpcCode(code Code) codes.Code {
	switch code {
	case CodeInvalidArgument, CodeTooLarge:
		return codes.InvalidArgument
	case CodeNotFound:
		return codes.NotFound
	case CodeAmbiguous, CodeNotVisible, CodeNotRegistered, CodeVersionMismatch,
		CodePairingRejected, CodeBrokerOffline, CodeBrokerDegraded:
		return codes.FailedPrecondition
	case CodePermissionDenied:
		return codes.PermissionDenied
	case CodePeerUnreachable, CodeInboxUnwritable, CodeRelayFailed, CodeConnectionLost:
		return codes.Unavailable
	case CodeDeliveryUnknown:
		return codes.Unknown
	case CodeQuotaExceeded, CodeBusy:
		return codes.ResourceExhausted
	case CodeRefused:
		return codes.FailedPrecondition
	default:
		return codes.Internal
	}
}

// relayReasonName renders a relay failure reason as the local interface spells
// it after RELAY_FAILURE_REASON_, lowercased; the unspecified reason is empty.
func relayReasonName(r localpb.RelayFailureReason) string {
	if r == localpb.RelayFailureReason_RELAY_FAILURE_REASON_UNSPECIFIED {
		return ""
	}
	return strings.ToLower(strings.TrimPrefix(r.String(), "RELAY_FAILURE_REASON_"))
}

// relayReasonValue is relayReasonName's inverse.
func relayReasonValue(name string) localpb.RelayFailureReason {
	if name == "" {
		return localpb.RelayFailureReason_RELAY_FAILURE_REASON_UNSPECIFIED
	}
	if v, ok := localpb.RelayFailureReason_value["RELAY_FAILURE_REASON_"+strings.ToUpper(name)]; ok {
		return localpb.RelayFailureReason(v)
	}
	return localpb.RelayFailureReason_RELAY_FAILURE_REASON_UNSPECIFIED
}

// mapBrokerError converts an error carrying an ErrorDetail into an *Error and
// returns every other error unchanged.
func mapBrokerError(err error) error {
	if err == nil {
		return nil
	}
	if e, _ := errorFromStream(err); e != nil {
		return e
	}
	return err
}

// notRegisteredSDKError is the local refusal every typed operation returns
// while the agent is not registered.
func notRegisteredSDKError() error {
	return newLocalError(CodeNotRegistered, notRegisteredMessage)
}

// noTopicNameError is the local refusal a topic call with an empty name
// returns, before anything reaches the Broker.
func noTopicNameError() error {
	return newLocalError(CodeInvalidArgument, "this agent has no default topic; pass a topic name")
}

// errClientClosed reports a registration attempted through a closed Client.
var errClientClosed = errors.New("the client is closed")
