//go:build !peers_testenv

package link

// linkWaitDivisor returns the divisor a peers_testenv build applies to the
// link's backoff cap and direct probe interval; a release build divides nothing.
func linkWaitDivisor() int { return 1 }
