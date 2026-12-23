//go:build !peers_testenv

package broker

import "context"

// holdEmbeddedStart returns true at once; only a peers_testenv build reads
// PEERS_TEST_EMBEDDED_START_HOLD.
func holdEmbeddedStart(context.Context) bool { return true }
