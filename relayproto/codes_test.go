package relayproto

import "testing"

// TestCodeStatus checks every protocol code's HTTP status and that an unknown
// code has none.
func TestCodeStatus(t *testing.T) {
	tests := []struct {
		code   Code
		status int
	}{
		{CodeKeyMissing, 401},
		{CodeKeyUnknown, 401},
		{CodeKeyRevoked, 401},
		{CodeUserDisabled, 403},
		{CodeAddressMismatch, 409},
		{CodeBadRequest, 400},
		{CodeRequestTooLarge, 413},
		{CodeBadRendezvousID, 400},
		{CodeNonceInvalid, 400},
		{CodeBadRegistration, 400},
		{CodeUserLimit, 429},
		{CodeDialRateLimited, 429},
		{CodeQuotaExhausted, 403},
		{CodeRelayFull, 503},
		{CodeTargetNotRegistered, 404},
		{CodeTargetUnavailable, 503},
		{CodeDialNotFound, 404},
		{CodeRegistrationNotFound, 404},
		{CodeTokenInvalid, 401},
		{CodeTokenExpired, 401},
		{CodeTokenUsed, 401},
		{CodePairTimeout, 503},
		{CodeRateLimited, 429},
		{CodeUnsupportedVersion, 404},
		{CodeNotFound, 404},
		{CodeMethodNotAllowed, 405},
		{CodeRelayStopping, 503},
	}
	for _, tt := range tests {
		if got := tt.code.Status(); got != tt.status {
			t.Errorf("%s.Status() = %d, want %d", tt.code, got, tt.status)
		}
	}
	for _, code := range []Code{"", "future_code", "relay-stop"} {
		if got := code.Status(); got != 0 {
			t.Errorf("%q.Status() = %d, want 0", code, got)
		}
	}
}

// TestCloseCodeReason checks every close code's reason string and that 1000 and
// an unknown code carry none.
func TestCloseCodeReason(t *testing.T) {
	tests := []struct {
		code   CloseCode
		reason string
	}{
		{CloseRelayStopping, "relay_stopping"},
		{CloseTextMessage, "text_message"},
		{CloseMessageTooBig, "message_too_big"},
		{ClosePeerClosed, "peer_closed"},
		{CloseIdleTimeout, "idle_timeout"},
		{CloseKeyInvalid, "key_invalid"},
		{CloseQuotaExhausted, "quota_exhausted"},
		{CloseProtocolError, "protocol_error"},
		{ClosePingTimeout, "ping_timeout"},
	}
	for _, tt := range tests {
		if got := tt.code.Reason(); got != tt.reason {
			t.Errorf("%d.Reason() = %q, want %q", tt.code, got, tt.reason)
		}
	}
	for _, code := range []CloseCode{CloseNormal, 0, 4999, 1005} {
		if got := code.Reason(); got != "" {
			t.Errorf("%d.Reason() = %q, want empty", code, got)
		}
	}
}
