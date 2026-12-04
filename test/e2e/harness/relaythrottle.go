package harness

import (
	"strings"
	"testing"
	"time"
)

// WaitRelayThrottledRecord waits until records holds a relayed connection
// record for dialer and target with a non-zero throttle time. The relay writes
// that cumulative time into the record when the connection closes, so the wait
// does not depend on the connection still waiting for bandwidth; the status
// record's throttled_connections counts connections waiting now and falls back
// to zero once a transfer stops.
func WaitRelayThrottledRecord(t testing.TB, bound time.Duration, dialer, target string, records func() []RelayConnRecord) {
	t.Helper()
	Eventually(t, bound, "a relayed record for "+dialer+"/"+target+" with throttled time", func() (bool, string) {
		var seen []string
		for _, record := range records() {
			if record.Kind != "relayed" {
				continue
			}
			seen = append(seen, record.User+"/"+record.PeerUser)
			if record.User == dialer && record.PeerUser == target && record.Throttled > 0 {
				return true, ""
			}
		}
		return false, "relayed records are " + strings.Join(seen, ", ")
	})
}
