//go:build !peers_testenv

package broker

import "context"

// holdHeadlessPairing returns true at once; only a peers_testenv build reads
// PEERS_TEST_HEADLESS_PAIR_HOLD.
func holdHeadlessPairing(context.Context) bool { return true }
