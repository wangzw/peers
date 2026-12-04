package harness

import (
	"testing"
	"time"
)

// TestWaitRelayThrottledRecordReadsPastTheTransfer pins the fix for a flaky e2e
// wait. Once a transfer stops waiting, the relay's throttled_connections gauge
// is back to zero while the closed connection's record still carries its
// cumulative throttle time, so the wait must read the record.
func TestWaitRelayThrottledRecordReadsPastTheTransfer(t *testing.T) {
	records := func() []RelayConnRecord {
		return []RelayConnRecord{{Kind: "relayed", User: "carol", PeerUser: "dave", Throttled: 2 * time.Second}}
	}
	WaitRelayThrottledRecord(t, 300*time.Millisecond, "carol", "dave", records)
}
