package broker

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/relayclient"
)

// connectError maps the error a pairing attempt returns to the local interface
// error code and message. It returns nil for context.Canceled, which toStatus
// reports as Canceled, so callers must pass the original error to toStatus.
func connectError(address string, err error) *Error {
	switch {
	case errors.Is(err, pairing.ErrInvalidAddress):
		return Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
			"invalid address %q: write it as address:port, a relay address relay://<host:port>/<rendezvous id>, or either inside hostname(...); an IPv6 address needs brackets", address)
	}

	// A relay error is wrapped in ErrPeerUnreachable, so this branch must come
	// before the generic unreachable one.
	if !errors.Is(err, context.Canceled) {
		var re *relayclient.Error
		if errors.As(err, &re) {
			return relayFailedError(relayFailureReason(re), re.Error())
		}
		var mismatch *pairing.EndpointMismatchError
		if errors.As(err, &mismatch) && mismatch.Relay != "" {
			return relayFailedError(localpb.RelayFailureReason_RELAY_FAILURE_REASON_WRONG_ENDPOINT, mismatch.Error())
		}
	}

	// A *PairingError unwraps to ErrPairingRejected, so it has to be checked
	// before the generic rejected branch; its message starts with "Not
	// connected: ", which mcpserver adds itself, so only Detail is used.
	var pe *pairing.PairingError
	if errors.As(err, &pe) {
		detail := pe.Detail
		if detail == "" {
			detail = "pairing was refused"
		}
		return Errorf(localpb.ErrorCode_ERROR_CODE_PAIRING_REJECTED, "%s", detail)
	}

	switch {
	case errors.Is(err, pairing.ErrPairingRejected):
		return Errorf(localpb.ErrorCode_ERROR_CODE_PAIRING_REJECTED, "%s", err.Error())
	case errors.Is(err, pairing.ErrProtocol):
		return Errorf(localpb.ErrorCode_ERROR_CODE_PAIRING_REJECTED,
			"the other side broke the pairing protocol: %v", err)
	case errors.Is(err, pairing.ErrPeerUnreachable):
		return Errorf(localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE,
			"cannot reach %s; check the address and that the other Broker is listening there", address)
	case errors.Is(err, context.Canceled):
		return nil
	default:
		return Errorf(localpb.ErrorCode_ERROR_CODE_INTERNAL, "pairing failed inside this Broker: %v", err)
	}
}

func relayFailedError(reason localpb.RelayFailureReason, description string) *Error {
	return &Error{
		Code:        localpb.ErrorCode_ERROR_CODE_RELAY_FAILED,
		Message:     description,
		RelayReason: reason,
	}
}

// relayFailureReason maps a relay client failure to the wire reason. A stopped
// relay decides before the reason, as its text does.
func relayFailureReason(e *relayclient.Error) localpb.RelayFailureReason {
	switch e.Stopped {
	case relayclient.StoppedKeyRejected:
		return localpb.RelayFailureReason_RELAY_FAILURE_REASON_KEY_REJECTED
	case relayclient.StoppedSuperseded:
		return localpb.RelayFailureReason_RELAY_FAILURE_REASON_UNSPECIFIED
	}
	switch e.Reason {
	case relayclient.Unreachable:
		return localpb.RelayFailureReason_RELAY_FAILURE_REASON_UNREACHABLE
	case relayclient.CertificateUnverified:
		return localpb.RelayFailureReason_RELAY_FAILURE_REASON_CERTIFICATE_UNVERIFIED
	case relayclient.KeyRejected:
		return localpb.RelayFailureReason_RELAY_FAILURE_REASON_KEY_REJECTED
	case relayclient.NoKey:
		return localpb.RelayFailureReason_RELAY_FAILURE_REASON_NO_KEY
	case relayclient.TargetNotRegistered:
		return localpb.RelayFailureReason_RELAY_FAILURE_REASON_TARGET_NOT_REGISTERED
	case relayclient.UserLimit:
		return localpb.RelayFailureReason_RELAY_FAILURE_REASON_USER_LIMIT
	case relayclient.CannotJoin:
		return localpb.RelayFailureReason_RELAY_FAILURE_REASON_CANNOT_JOIN
	case relayclient.RelayFull:
		return localpb.RelayFailureReason_RELAY_FAILURE_REASON_RELAY_FULL
	case relayclient.QuotaExhausted:
		return localpb.RelayFailureReason_RELAY_FAILURE_REASON_QUOTA_EXHAUSTED
	default:
		return localpb.RelayFailureReason_RELAY_FAILURE_REASON_UNSPECIFIED
	}
}

func relayReasonName(r localpb.RelayFailureReason) string {
	return strings.ToLower(strings.TrimPrefix(r.String(), "RELAY_FAILURE_REASON_"))
}

// invalidLifetimeError reports a refused pairing-key lifetime, naming the
// received duration and the bounds.
func invalidLifetimeError(d time.Duration) *Error {
	return Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
		"invalid lifetime %s: want %s", d, localpb.PairingKeyLifetimeRule)
}

func pairingKeyError(err error, embedded bool) *Error {
	if errors.Is(err, pairing.ErrNotListening) {
		if embedded {
			return Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
				"this embedded Broker holds no relay registration, so the other Broker cannot reach it")
		}
		return Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
			"this Broker neither listens (broker.listen is empty) nor holds a relay registration, so the other Broker cannot reach it")
	}
	return Errorf(localpb.ErrorCode_ERROR_CODE_INTERNAL, "creating a pairing key failed: %v", err)
}

func unpairError(err error) *Error {
	return Errorf(localpb.ErrorCode_ERROR_CODE_INTERNAL, "unpairing failed: %v", err)
}
