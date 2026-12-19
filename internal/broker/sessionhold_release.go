//go:build !peers_testenv

package broker

import "context"

// holdSessionMemory returns at once; only a peers_testenv build reads
// PEERS_TEST_HOLD_SESSION_MEMORY.
func holdSessionMemory(context.Context) {}
