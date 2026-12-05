//go:build !peers_testenv

package relayserver

// registeredWriteTestHook and afterFinishSnapshotTestHook have no effect in a
// release build; only a peers_testenv build can install one.
func registeredWriteTestHook() error { return nil }
