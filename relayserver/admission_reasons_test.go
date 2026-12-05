package relayserver

import "testing"

// TestCloseReasonString checks the connection log's field name for every close
// reason.
func TestCloseReasonString(t *testing.T) {
	cases := map[closeReason]string{
		reasonNone:            "",
		reasonEvicted:         "evicted",
		reasonRefusedAtAccept: "refused_at_accept",
		reasonDeadline:        "deadline",
		reasonPeerClosed:      "peer_closed",
		reasonSourceLimit:     "source_limit",
		reasonRelayFull:       "relay_full",
		reasonTLSAlert:        "tls_alert",
		reasonTLSRelayV1:      "tls_relay_v1",
		reasonTLSFailed:       "tls_failed",
		reasonNotHTTP:         "not_http",
		reasonBadRequest:      "bad_request",
		reasonKeyMissing:      "key_missing",
		reasonKeyUnknown:      "key_unknown",
		reasonTokenInvalid:    "token_invalid",
	}
	for reason, want := range cases {
		if got := reason.String(); got != want {
			t.Fatalf("closeReason(%d).String() = %q, want %q", int(reason), got, want)
		}
	}
	if got := closeReason(200).String(); got != "" {
		t.Fatalf("an unknown closeReason.String() = %q, want empty", got)
	}
}

// TestNumCloseReasons checks the constant count and that reasonNone is the
// zero value, so that reasons[0] stays clear.
func TestNumCloseReasons(t *testing.T) {
	if numCloseReasons != 15 {
		t.Fatalf("numCloseReasons = %d, want 15", numCloseReasons)
	}
	if reasonNone != 0 {
		t.Fatalf("reasonNone = %d, want the zero value", reasonNone)
	}
	if reasonEvicted != 1 {
		t.Fatalf("reasonEvicted = %d, want 1", reasonEvicted)
	}
	if got := reasonNone.String(); got != "" {
		t.Fatalf("reasonNone.String() = %q, want empty", got)
	}
}
