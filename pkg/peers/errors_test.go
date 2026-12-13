package peers

import (
	"errors"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// sentinelOfCode lists every code and the sentinel errors.Is matches for it.
func sentinelOfCode() []struct {
	code     localpb.ErrorCode
	sentinel error
} {
	return []struct {
		code     localpb.ErrorCode
		sentinel error
	}{
		{localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, ErrInvalidArgument},
		{localpb.ErrorCode_ERROR_CODE_TOO_LARGE, ErrTooLarge},
		{localpb.ErrorCode_ERROR_CODE_NOT_FOUND, ErrNotFound},
		{localpb.ErrorCode_ERROR_CODE_AMBIGUOUS, ErrAmbiguous},
		{localpb.ErrorCode_ERROR_CODE_NOT_VISIBLE, ErrNotVisible},
		{localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE, ErrPeerUnreachable},
		{localpb.ErrorCode_ERROR_CODE_INBOX_UNWRITABLE, ErrInboxUnwritable},
		{localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN, ErrDeliveryUnknown},
		{localpb.ErrorCode_ERROR_CODE_PAIRING_REJECTED, ErrPairingRejected},
		{localpb.ErrorCode_ERROR_CODE_PERMISSION_DENIED, ErrPermissionDenied},
		{localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED, ErrNotRegistered},
		{localpb.ErrorCode_ERROR_CODE_VERSION_MISMATCH, ErrVersionMismatch},
		{localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED, ErrQuotaExceeded},
		{localpb.ErrorCode_ERROR_CODE_INTERNAL, ErrInternal},
		{localpb.ErrorCode_ERROR_CODE_BROKER_OFFLINE, ErrBrokerOffline},
		{localpb.ErrorCode_ERROR_CODE_BROKER_DEGRADED, ErrBrokerDegraded},
		{localpb.ErrorCode_ERROR_CODE_RELAY_FAILED, ErrRelayFailed},
		{localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST, ErrConnectionLost},
		{localpb.ErrorCode_ERROR_CODE_REFUSED, ErrRefused},
		{localpb.ErrorCode_ERROR_CODE_BUSY, ErrBusy},
	}
}

// TestEveryCodeMatchesOnlyItsSentinel checks the conversion of every wire code
// and that errors.Is matches exactly its sentinel.
func TestEveryCodeMatchesOnlyItsSentinel(t *testing.T) {
	all := sentinelOfCode()
	for _, tc := range all {
		t.Run(tc.code.String(), func(t *testing.T) {
			detail := &localpb.ErrorDetail{
				Code:                         tc.code,
				Message:                      "the message",
				OriginatingBrokerFingerprint: []byte{0xab, 0xcd},
			}
			if tc.code == localpb.ErrorCode_ERROR_CODE_RELAY_FAILED {
				detail.RelayReason = localpb.RelayFailureReason_RELAY_FAILURE_REASON_UNREACHABLE
			}
			e := newErrorFromDetail(detail, nil)
			if !errors.Is(e, tc.sentinel) {
				t.Fatalf("errors.Is(%v, %v) = false", e, tc.sentinel)
			}
			if e.Code != Code(tc.code) || e.Message != "the message" || e.Broker != "abcd" {
				t.Fatalf("converted error = %+v", e)
			}
			if tc.code == localpb.ErrorCode_ERROR_CODE_RELAY_FAILED && e.RelayReason != "unreachable" {
				t.Fatalf("relay reason = %q, want unreachable", e.RelayReason)
			}
			if tc.code != localpb.ErrorCode_ERROR_CODE_RELAY_FAILED && e.RelayReason != "" {
				t.Fatalf("relay reason = %q, want empty for %v", e.RelayReason, tc.code)
			}
			for _, other := range all {
				if other.code == tc.code {
					continue
				}
				if errors.Is(e, other.sentinel) {
					t.Fatalf("%v matches %v as well", e, other.sentinel)
				}
			}
		})
	}
}

// TestUnspecifiedAndUnknownCodeMatchNoSentinel checks that codes without a
// sentinel match none.
func TestUnspecifiedAndUnknownCodeMatchNoSentinel(t *testing.T) {
	for _, code := range []localpb.ErrorCode{
		localpb.ErrorCode_ERROR_CODE_UNSPECIFIED,
		localpb.ErrorCode(99),
	} {
		e := newErrorFromDetail(&localpb.ErrorDetail{Code: code, Message: "m"}, nil)
		for _, tc := range sentinelOfCode() {
			if errors.Is(e, tc.sentinel) {
				t.Fatalf("code %v matches %v", code, tc.sentinel)
			}
		}
	}
}

// TestUnknownCodeKeepsItsNumber checks that a code the SDK does not know keeps
// the number the Broker sent.
func TestUnknownCodeKeepsItsNumber(t *testing.T) {
	e := newErrorFromDetail(&localpb.ErrorDetail{Code: localpb.ErrorCode(99), Message: "m"}, nil)
	if e.Code != Code(99) {
		t.Fatalf("converted code = %d, want 99", int(e.Code))
	}
	if got := e.Code.String(); got != "99" {
		t.Fatalf("the unknown code renders as %q, want %q", got, "99")
	}
}

// statusWithDetail builds a gRPC status carrying d.
func statusWithDetail(t *testing.T, d *localpb.ErrorDetail) *status.Status {
	t.Helper()
	st, err := status.New(codes.FailedPrecondition, d.GetMessage()).WithDetails(d)
	if err != nil {
		t.Fatalf("building the status: %v", err)
	}
	return st
}

// TestCodeString checks the name every code renders and the decimal fallback of
// an unknown one.
func TestCodeString(t *testing.T) {
	if got := CodeUnspecified.String(); got != "unspecified" {
		t.Errorf("CodeUnspecified.String() = %q, want %q", got, "unspecified")
	}
	for _, tc := range sentinelOfCode() {
		want := strings.ToLower(strings.TrimPrefix(tc.code.String(), "ERROR_CODE_"))
		if got := Code(tc.code).String(); got != want {
			t.Errorf("Code(%d).String() = %q, want %q", int(tc.code), got, want)
		}
	}
	if got := Code(99).String(); got != "99" {
		t.Fatalf("an unknown code renders as %q, want %q", got, "99")
	}
}

// TestErrorGRPCStatus checks that GRPCStatus keeps the status converted from
// and builds one carrying an ErrorDetail otherwise.
func TestErrorGRPCStatus(t *testing.T) {
	detail := &localpb.ErrorDetail{Code: localpb.ErrorCode_ERROR_CODE_NOT_FOUND, Message: "gone"}
	st := statusWithDetail(t, detail)
	e := newErrorFromDetail(detail, st)
	if got := e.GRPCStatus(); got != st {
		t.Fatalf("GRPCStatus = %v, want the converted status", got)
	}
	fromError, ok := status.FromError(e)
	if !ok {
		t.Fatal("status.FromError on a mapped error reported no status")
	}
	if !proto.Equal(fromError.Proto(), st.Proto()) {
		t.Fatalf("status.FromError = %v, want %v", fromError.Proto(), st.Proto())
	}

	built := &Error{Code: CodeQuotaExceeded, Message: "too many"}
	got := built.GRPCStatus()
	var found *localpb.ErrorDetail
	for _, d := range got.Details() {
		if ed, ok := d.(*localpb.ErrorDetail); ok {
			found = ed
		}
	}
	if found == nil || found.GetCode() != localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED || found.GetMessage() != "too many" {
		t.Fatalf("built status details = %+v", got.Details())
	}
}

// TestFileTransferErrorCodesGRPCStatus checks that each file-transfer code's
// error gives back the gRPC code the Broker maps it to.
func TestFileTransferErrorCodesGRPCStatus(t *testing.T) {
	cases := []struct {
		code Code
		want codes.Code
	}{
		{CodeConnectionLost, codes.Unavailable},
		{CodeRefused, codes.FailedPrecondition},
		{CodeBusy, codes.ResourceExhausted},
	}
	for _, tc := range cases {
		t.Run(tc.code.String(), func(t *testing.T) {
			e := &Error{Code: tc.code, Message: "m"}
			if got := e.GRPCStatus().Code(); got != tc.want {
				t.Errorf("GRPCStatus().Code() = %v, want %v", got, tc.want)
			}
		})
	}
}
