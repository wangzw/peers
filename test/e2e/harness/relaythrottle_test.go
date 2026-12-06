package harness

import (
	"testing"
	"time"
)

// TestWaitRelayThrottledRecordReadsPastTheTransfer pins the fix for a flaky e2e
// wait. Once a transfer stops waiting, the relay's throttled_connections gauge
// is back to zero while the closed connection's record still carries its
// cumulative throttle time, so the wait must read the record. The record is one
// line of the version 2 connection log.
func TestWaitRelayThrottledRecordReadsPastTheTransfer(t *testing.T) {
	log := `{"time":"2026-12-03T10:00:00Z","level":"INFO","event":"relay: relayed connection closed","dial_id":"dial-1","dialer_user":"carol","dialer_key_id":"abcd1234","target_user":"dave","target_key_id":"efgh5678","rendezvous_id":"0123456789abcdef0123456789abcdef","dialer_client":"10.0.0.2","target_client":"10.0.0.3","bytes_from_dialer":1,"bytes_from_target":1,"duration":"2s","throttled":2000000000,"close_reason":"peer_closed"}`
	records, _, err := ParseRelayConnLog([]byte(log))
	if err != nil {
		t.Fatalf("ParseRelayConnLog: %v", err)
	}
	WaitRelayThrottledRecord(t, 300*time.Millisecond, "carol", "dave", func() []RelayConnRecord { return records })
}
