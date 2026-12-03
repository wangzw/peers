//go:build peers_testenv

package relay

import (
	"os"
	"strconv"
	"time"

	"github.com/wangzw/peers/internal/update"
)

// relayUpdateWaitDivisorEnv names the test-build variable that shortens every
// wait the relay's version check schedules.
const relayUpdateWaitDivisorEnv = "PEERS_TEST_RELAY_UPDATE_DIVISOR"

// relayUpdateAfterFunc wraps after so every wait the version check schedules
// is divided by the divisor that PEERS_TEST_RELAY_UPDATE_DIVISOR names. An
// unset, empty, non-integer or below-1 value returns after unchanged.
func relayUpdateAfterFunc(after func(time.Duration, func()) update.Timer) func(time.Duration, func()) update.Timer {
	divisor := relayUpdateWaitDivisor()
	if divisor < 2 {
		return after
	}
	return func(d time.Duration, f func()) update.Timer {
		return after(d/time.Duration(divisor), f)
	}
}

// relayUpdateWaitDivisor reads PEERS_TEST_RELAY_UPDATE_DIVISOR, returning 1
// when it names no integer of at least 1.
func relayUpdateWaitDivisor() int {
	n, err := strconv.Atoi(os.Getenv(relayUpdateWaitDivisorEnv))
	if err != nil || n < 1 {
		return 1
	}
	return n
}
