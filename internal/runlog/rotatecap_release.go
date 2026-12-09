//go:build !peers_testenv

package runlog

// runLogCap returns the size at which the run log rotates: 10 MiB.
func runLogCap() int64 { return 10 << 20 }
