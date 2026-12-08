package broker

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/relayclient"
)

// TestConnectErrorMapping checks that each pairing error maps to the expected local error code and message.
func TestConnectErrorMapping(t *testing.T) {
	const address = "198.51.100.4:17443"

	tests := []struct {
		name       string
		err        error
		wantCode   localpb.ErrorCode
		wantMsg    string
		contains   []string
		notContain []string
	}{
		{
			name:     "invalid address",
			err:      pairing.ErrInvalidAddress,
			wantCode: localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
			contains: []string{address, "address:port", "relay://"},
		},
		{
			name:     "wrapped invalid address",
			err:      fmt.Errorf("x: %w", pairing.ErrInvalidAddress),
			wantCode: localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
		},
		{
			name:     "pairing error carries detail",
			err:      &pairing.PairingError{Reason: pairing.ReasonKeyInvalid, Detail: "the pairing key is invalid"},
			wantCode: localpb.ErrorCode_ERROR_CODE_PAIRING_REJECTED,
			wantMsg:  "the pairing key is invalid",
		},
		{
			name:     "wrapped pairing error",
			err:      fmt.Errorf("dial: %w", &pairing.PairingError{Reason: pairing.ReasonTimeout, Detail: "handshake timed out"}),
			wantCode: localpb.ErrorCode_ERROR_CODE_PAIRING_REJECTED,
			wantMsg:  "handshake timed out",
		},
		{
			name:     "pairing error without detail",
			err:      &pairing.PairingError{Reason: pairing.ReasonTryLater},
			wantCode: localpb.ErrorCode_ERROR_CODE_PAIRING_REJECTED,
			wantMsg:  "pairing was refused",
		},
		{
			name:     "generic pairing rejection",
			err:      fmt.Errorf("x: %w", pairing.ErrPairingRejected),
			wantCode: localpb.ErrorCode_ERROR_CODE_PAIRING_REJECTED,
			wantMsg:  "x: pairing rejected",
		},
		{
			name:     "protocol error is a rejection",
			err:      pairing.ErrProtocol,
			wantCode: localpb.ErrorCode_ERROR_CODE_PAIRING_REJECTED,
			contains: []string{"broke the pairing protocol"},
		},
		{
			name:     "peer unreachable names the address",
			err:      pairing.ErrPeerUnreachable,
			wantCode: localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE,
			contains: []string{address},
		},
		{
			name:     "wrapped peer unreachable",
			err:      fmt.Errorf("dial: %w", pairing.ErrPeerUnreachable),
			wantCode: localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE,
		},
		{
			name:     "peer table error is internal",
			err:      pairing.ErrStore,
			wantCode: localpb.ErrorCode_ERROR_CODE_INTERNAL,
		},
		{
			name:     "not open is internal",
			err:      pairing.ErrNotOpen,
			wantCode: localpb.ErrorCode_ERROR_CODE_INTERNAL,
		},
		{
			name:     "unknown error is internal and does not leak as rejection",
			err:      errors.New("boom"),
			wantCode: localpb.ErrorCode_ERROR_CODE_INTERNAL,
			contains: []string{"boom"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := connectError(address, tt.err)
			if got == nil {
				t.Fatalf("connectError(%v) = nil, want an *Error", tt.err)
			}
			if got.Code != tt.wantCode {
				t.Errorf("Code = %v, want %v", got.Code, tt.wantCode)
			}
			if tt.wantMsg != "" && got.Message != tt.wantMsg {
				t.Errorf("Message = %q, want %q", got.Message, tt.wantMsg)
			}
			for _, want := range tt.contains {
				if !strings.Contains(got.Message, want) {
					t.Errorf("Message = %q, want it to contain %q", got.Message, want)
				}
			}
			for _, bad := range tt.notContain {
				if strings.Contains(got.Message, bad) {
					t.Errorf("Message = %q, want it not to contain %q", got.Message, bad)
				}
			}
		})
	}
}

// TestConnectErrorDropsNotConnectedPrefix checks that a PairingError's detail is passed without its "Not connected: " prefix.
func TestConnectErrorDropsNotConnectedPrefix(t *testing.T) {
	err := &pairing.PairingError{Reason: pairing.ReasonVerificationFailed, Detail: "verification failed"}
	got := connectError("h(192.0.2.1:1)", err)
	if got == nil {
		t.Fatal("connectError returned nil")
	}
	if strings.Contains(got.Message, "Not connected") {
		t.Errorf("Message = %q, want no %q prefix", got.Message, "Not connected")
	}
	if got.Message != "verification failed" {
		t.Errorf("Message = %q, want %q", got.Message, "verification failed")
	}
}

// TestConnectErrorCanceledIsNil checks that a canceled call is left to toStatus.
func TestConnectErrorCanceledIsNil(t *testing.T) {
	for _, err := range []error{
		context.Canceled,
		fmt.Errorf("dial: %w", context.Canceled),
	} {
		if got := connectError("h:1", err); got != nil {
			t.Errorf("connectError(%v) = %v, want nil", err, got)
		}
	}
}

// TestConnectErrorRelayReasons checks that every relay client reason maps to
// relay_failed with the matching wire reason and the relay client's own text,
// whether the error is wrapped in ErrPeerUnreachable or returned bare.
func TestConnectErrorRelayReasons(t *testing.T) {
	tests := []struct {
		name   string
		reason relayclient.Reason
		want   localpb.RelayFailureReason
	}{
		{"unreachable", relayclient.Unreachable, localpb.RelayFailureReason_RELAY_FAILURE_REASON_UNREACHABLE},
		{"certificate unverified", relayclient.CertificateUnverified, localpb.RelayFailureReason_RELAY_FAILURE_REASON_CERTIFICATE_UNVERIFIED},
		{"key rejected", relayclient.KeyRejected, localpb.RelayFailureReason_RELAY_FAILURE_REASON_KEY_REJECTED},
		{"no key", relayclient.NoKey, localpb.RelayFailureReason_RELAY_FAILURE_REASON_NO_KEY},
		{"target not registered", relayclient.TargetNotRegistered, localpb.RelayFailureReason_RELAY_FAILURE_REASON_TARGET_NOT_REGISTERED},
		{"user limit", relayclient.UserLimit, localpb.RelayFailureReason_RELAY_FAILURE_REASON_USER_LIMIT},
		{"cannot join", relayclient.CannotJoin, localpb.RelayFailureReason_RELAY_FAILURE_REASON_CANNOT_JOIN},
		{"relay full", relayclient.RelayFull, localpb.RelayFailureReason_RELAY_FAILURE_REASON_RELAY_FULL},
		{"quota exhausted", relayclient.QuotaExhausted, localpb.RelayFailureReason_RELAY_FAILURE_REASON_QUOTA_EXHAUSTED},
		{"reason none is unspecified", relayclient.ReasonNone, localpb.RelayFailureReason_RELAY_FAILURE_REASON_UNSPECIFIED},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			relayErr := &relayclient.Error{Reason: tt.reason, Name: "lab", Relay: "relay.example:17444"}
			for _, err := range []error{
				fmt.Errorf("%w: %w", pairing.ErrPeerUnreachable, relayErr),
				error(relayErr),
			} {
				got := connectError("relay://relay.example:17444/abcdef", err)
				if got == nil {
					t.Fatalf("connectError(%v) = nil", err)
				}
				if got.Code != localpb.ErrorCode_ERROR_CODE_RELAY_FAILED {
					t.Errorf("Code = %v, want relay_failed", got.Code)
				}
				if got.RelayReason != tt.want {
					t.Errorf("RelayReason = %v, want %v", got.RelayReason, tt.want)
				}
				if got.Message != relayErr.Error() {
					t.Errorf("Message = %q, want the relay client text %q", got.Message, relayErr.Error())
				}
				if want := "relay_failed: " + relayErr.Error(); got.Error() != want {
					t.Errorf("Error() = %q, want %q", got.Error(), want)
				}
				st, ok := status.FromError(toStatus(got))
				if !ok || st.Code() != codes.Unavailable {
					t.Errorf("gRPC code = %v, want Unavailable", st.Code())
				}
				var detail *localpb.ErrorDetail
				for _, d := range st.Details() {
					if ed, ok := d.(*localpb.ErrorDetail); ok {
						detail = ed
					}
				}
				if detail == nil {
					t.Fatalf("status %v carries no ErrorDetail", st)
				}
				if detail.GetCode() != localpb.ErrorCode_ERROR_CODE_RELAY_FAILED || detail.GetRelayReason() != tt.want {
					t.Errorf("detail = (%v, %v), want (relay_failed, %v)", detail.GetCode(), detail.GetRelayReason(), tt.want)
				}
			}
		})
	}
}

// TestConnectErrorRelayStopped checks the two stop causes and that each decides
// the reason before Reason.
func TestConnectErrorRelayStopped(t *testing.T) {
	tests := []struct {
		name       string
		stopped    relayclient.StopCause
		wantReason localpb.RelayFailureReason
	}{
		{
			name:       "key rejected",
			stopped:    relayclient.StoppedKeyRejected,
			wantReason: localpb.RelayFailureReason_RELAY_FAILURE_REASON_KEY_REJECTED,
		},
		{
			name:       "superseded",
			stopped:    relayclient.StoppedSuperseded,
			wantReason: localpb.RelayFailureReason_RELAY_FAILURE_REASON_UNSPECIFIED,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			relayErr := &relayclient.Error{
				Reason:  relayclient.Unreachable,
				Stopped: tt.stopped,
				Name:    "lab",
				Relay:   "relay.example:17444",
			}
			got := connectError("relay://relay.example:17444/abcdef",
				fmt.Errorf("%w: %w", pairing.ErrPeerUnreachable, relayErr))
			if got == nil {
				t.Fatal("connectError = nil, want relay_failed")
			}
			if got.Code != localpb.ErrorCode_ERROR_CODE_RELAY_FAILED {
				t.Errorf("Code = %v, want relay_failed", got.Code)
			}
			if got.RelayReason != tt.wantReason {
				t.Errorf("RelayReason = %v, want %v", got.RelayReason, tt.wantReason)
			}
			if got.Message != relayErr.Error() {
				t.Errorf("Message = %q, want the relay client text %q", got.Message, relayErr.Error())
			}
		})
	}
}

// TestConnectErrorRelayWrongEndpoint checks that an EndpointMismatchError with
// a relay maps to wrong_endpoint, and one without a relay does not.
func TestConnectErrorRelayWrongEndpoint(t *testing.T) {
	relayErr := &pairing.EndpointMismatchError{Presented: fp(0x5a), Relay: "relay.example:17444"}
	got := connectError("relay://relay.example:17444/abcdef", relayErr)
	if got == nil {
		t.Fatal("connectError = nil, want relay_failed")
	}
	if got.Code != localpb.ErrorCode_ERROR_CODE_RELAY_FAILED {
		t.Errorf("Code = %v, want relay_failed", got.Code)
	}
	if got.RelayReason != localpb.RelayFailureReason_RELAY_FAILURE_REASON_WRONG_ENDPOINT {
		t.Errorf("RelayReason = %v, want wrong_endpoint", got.RelayReason)
	}
	if got.Message != relayErr.Error() {
		t.Errorf("Message = %q, want %q", got.Message, relayErr.Error())
	}

	direct := &pairing.EndpointMismatchError{Presented: fp(0x5a)}
	if got := connectError("198.51.100.4:17443", direct); got.Code == localpb.ErrorCode_ERROR_CODE_RELAY_FAILED {
		t.Errorf("an EndpointMismatchError without a relay = %v, want not relay_failed", got.Code)
	}
}

// TestConnectErrorRelayCanceled checks that a canceled chain carrying a relay
// error maps as the same chain without the relay error does today.
func TestConnectErrorRelayCanceled(t *testing.T) {
	relayErr := &relayclient.Error{Reason: relayclient.Unreachable, Name: "lab", Relay: "relay.example:17444"}
	withRelay := fmt.Errorf("%w: %w", pairing.ErrPeerUnreachable,
		fmt.Errorf("%w: %w", context.Canceled, relayErr))
	withoutRelay := fmt.Errorf("%w: %w", pairing.ErrPeerUnreachable, context.Canceled)

	got := connectError("relay://relay.example:17444/abcdef", withRelay)
	want := connectError("relay://relay.example:17444/abcdef", withoutRelay)
	if got == nil || want == nil {
		t.Fatalf("connectError = %v, want the canceled chain's mapping %v", got, want)
	}
	if got.Code != want.Code || got.Message != want.Message {
		t.Fatalf("connectError(canceled + relay) = (%v, %q), want (%v, %q)", got.Code, got.Message, want.Code, want.Message)
	}
	if got.Code == localpb.ErrorCode_ERROR_CODE_RELAY_FAILED {
		t.Errorf("Code = relay_failed, want the canceled chain's mapping")
	}
}

// TestConnectErrorPairingReasonWinsWithoutRelayError checks that a pairing
// reason stays pairing_rejected even for a relay address.
func TestConnectErrorPairingReasonWinsWithoutRelayError(t *testing.T) {
	got := connectError("relay://relay.example:17444/abcdef",
		&pairing.PairingError{Reason: pairing.ReasonKeyInvalid, Detail: "the pairing key is invalid"})
	if got == nil {
		t.Fatal("connectError = nil")
	}
	if got.Code != localpb.ErrorCode_ERROR_CODE_PAIRING_REJECTED {
		t.Errorf("Code = %v, want pairing_rejected", got.Code)
	}
}

// TestPairingKeyErrorNotListening checks that a Broker that neither listens
// nor holds a relay registration returns invalid_argument with the refusal
// text naming both, and a store failure returns internal.
func TestPairingKeyErrorNotListening(t *testing.T) {
	got := pairingKeyError(pairing.ErrNotListening, false)
	if got == nil {
		t.Fatal("pairingKeyError(ErrNotListening) = nil")
	}
	if got.Code != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Errorf("Code = %v, want invalid_argument", got.Code)
	}
	want := "this Broker neither listens (broker.listen is empty) nor holds a relay registration, so the other Broker cannot reach it"
	if got.Message != want {
		t.Errorf("Message = %q, want %q", got.Message, want)
	}
	for _, unwanted := range []string{"connect_broker", "local_alias"} {
		if strings.Contains(got.Message, unwanted) {
			t.Errorf("Message = %q, want it to carry no MCP name %q", got.Message, unwanted)
		}
	}

	got = pairingKeyError(fmt.Errorf("write key: %w", pairing.ErrStore), false)
	if got == nil {
		t.Fatal("pairingKeyError(ErrStore) = nil")
	}
	if got.Code != localpb.ErrorCode_ERROR_CODE_INTERNAL {
		t.Errorf("Code = %v, want internal", got.Code)
	}
	if !strings.Contains(got.Message, "creating a pairing key failed") {
		t.Errorf("Message = %q, want it to name the operation", got.Message)
	}
}

// TestPairingKeyErrorNotListeningEmbedded checks that an embedded Broker's
// refusal names the missing relay registration alone.
func TestPairingKeyErrorNotListeningEmbedded(t *testing.T) {
	got := pairingKeyError(pairing.ErrNotListening, true)
	if got == nil {
		t.Fatal("pairingKeyError(ErrNotListening, true) = nil")
	}
	if got.Code != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Errorf("Code = %v, want invalid_argument", got.Code)
	}
	want := "this embedded Broker holds no relay registration, so the other Broker cannot reach it"
	if got.Message != want {
		t.Errorf("Message = %q, want %q", got.Message, want)
	}
}

// TestUnpairErrorIsInternal checks that a peer table failure while unpairing is reported as internal and names the operation.
func TestUnpairErrorIsInternal(t *testing.T) {
	got := unpairError(pairing.ErrStore)
	if got == nil {
		t.Fatal("unpairError(ErrStore) = nil")
	}
	if got.Code != localpb.ErrorCode_ERROR_CODE_INTERNAL {
		t.Errorf("Code = %v, want internal", got.Code)
	}
	if !strings.Contains(got.Message, "unpairing failed") {
		t.Errorf("Message = %q, want it to name the operation", got.Message)
	}
}
