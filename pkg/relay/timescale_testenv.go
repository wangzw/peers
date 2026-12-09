//go:build peers_testenv

package relay

import (
	"os"
	"strconv"
	"time"
)

// relayTimeDivisorEnv names the test-build variable that divides the durations
// a relay engine measures in real time: the heartbeat and per-minute periods,
// the usage interval and the data-connection limits. A release build has no
// such variable.
const relayTimeDivisorEnv = "PEERS_TEST_RELAY_TIME_DIVISOR"

// newRelayTimeScale reads PEERS_TEST_RELAY_TIME_DIVISOR once, when a server is
// built, and returns the scale that divides the durations an end-to-end test
// waits out. An unset, empty, non-integer or below-2 value divides nothing and
// returns nil, whose scale method returns every duration unchanged. A quotient
// below one nanosecond becomes one nanosecond, so no timer is armed at zero.
func newRelayTimeScale() timeScaler {
	divisor := relayTimeDivisor()
	if divisor < 2 {
		return nil
	}
	return func(d time.Duration) time.Duration {
		if d <= 0 {
			return d
		}
		if scaled := d / time.Duration(divisor); scaled >= time.Nanosecond {
			return scaled
		}
		return time.Nanosecond
	}
}

// relayTimeDivisor reads PEERS_TEST_RELAY_TIME_DIVISOR, returning 1 when it
// names no integer of at least 2.
func relayTimeDivisor() int {
	n, err := strconv.Atoi(os.Getenv(relayTimeDivisorEnv))
	if err != nil || n < 2 {
		return 1
	}
	return n
}
