//go:build !peers_testenv

package link

import "time"

// linkWaitDivisor returns the divisor a peers_testenv build applies to the
// link's backoff cap and direct probe interval; a release build divides nothing.
func linkWaitDivisor() int { return 1 }

// acceptorRoundScale returns d unchanged in a release build.
func acceptorRoundScale(d time.Duration) time.Duration { return d }
