package broker

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// Error is a Local interface error carrying a wire error code and message.
type Error struct {
	// Code is the wire error code.
	Code localpb.ErrorCode
	// Message is the human-readable description.
	Message string
	// Origin is the fingerprint of the Broker the error was relayed from; it
	// is empty for a local error.
	Origin []byte
	// RelayReason is the relay failure reason; it is meaningful only with the
	// code relay_failed.
	RelayReason localpb.RelayFailureReason
}

// Error renders the code as its enum name after ERROR_CODE_, lowercased,
// followed by the message; an unknown numeric code renders as its decimal
// value.
func (e *Error) Error() string {
	return errorCodeName(e.Code) + ": " + e.Message
}

func errorCodeName(code localpb.ErrorCode) string {
	return strings.ToLower(strings.TrimPrefix(code.String(), "ERROR_CODE_"))
}

// Errorf returns an *Error with a formatted message.
func Errorf(code localpb.ErrorCode, format string, args ...any) *Error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...)}
}

// toStatus converts err into a gRPC status carrying one ErrorDetail: an *Error
// in the chain keeps its code, message and relay reason, context.Canceled maps
// to Canceled without a detail, and any other error becomes internal.
func toStatus(err error) error {
	if err == nil {
		return nil
	}

	var e *Error
	if errors.As(err, &e) {
		st := status.New(grpcCode(e.Code), e.Message)
		detailed, detailErr := st.WithDetails(&localpb.ErrorDetail{
			Code:                         e.Code,
			Message:                      e.Message,
			OriginatingBrokerFingerprint: e.Origin,
			RelayReason:                  e.RelayReason,
		})
		if detailErr != nil {
			return st.Err()
		}
		return detailed.Err()
	}

	if errors.Is(err, context.Canceled) {
		return status.Error(codes.Canceled, err.Error())
	}

	msg := "internal error: " + err.Error()
	st := status.New(codes.Internal, msg)
	detailed, detailErr := st.WithDetails(&localpb.ErrorDetail{
		Code:    localpb.ErrorCode_ERROR_CODE_INTERNAL,
		Message: msg,
	})
	if detailErr != nil {
		return st.Err()
	}
	return detailed.Err()
}

func grpcCode(code localpb.ErrorCode) codes.Code {
	switch code {
	case localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
		localpb.ErrorCode_ERROR_CODE_TOO_LARGE:
		return codes.InvalidArgument
	case localpb.ErrorCode_ERROR_CODE_NOT_FOUND:
		return codes.NotFound
	case localpb.ErrorCode_ERROR_CODE_AMBIGUOUS,
		localpb.ErrorCode_ERROR_CODE_NOT_VISIBLE,
		localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED,
		localpb.ErrorCode_ERROR_CODE_VERSION_MISMATCH,
		localpb.ErrorCode_ERROR_CODE_PAIRING_REJECTED,
		localpb.ErrorCode_ERROR_CODE_BROKER_OFFLINE,
		localpb.ErrorCode_ERROR_CODE_BROKER_DEGRADED:
		return codes.FailedPrecondition
	case localpb.ErrorCode_ERROR_CODE_PERMISSION_DENIED:
		return codes.PermissionDenied
	case localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE,
		localpb.ErrorCode_ERROR_CODE_INBOX_UNWRITABLE,
		localpb.ErrorCode_ERROR_CODE_RELAY_FAILED,
		localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST:
		return codes.Unavailable
	case localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN:
		return codes.Unknown
	case localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED,
		localpb.ErrorCode_ERROR_CODE_BUSY:
		return codes.ResourceExhausted
	case localpb.ErrorCode_ERROR_CODE_REFUSED:
		return codes.FailedPrecondition
	default:
		return codes.Internal
	}
}
