//go:build !peers_testenv

package relay

import (
	"time"

	"github.com/wangzw/peers/internal/update"
)

// relayUpdateAfterFunc returns after unchanged: a release build has no
// test-build seam for the version check's waits.
func relayUpdateAfterFunc(after func(time.Duration, func()) update.Timer) func(time.Duration, func()) update.Timer {
	return after
}
