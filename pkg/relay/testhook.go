//go:build !peers_testenv

package relay

// registeredWriteTestHook, afterFinishSnapshotTestHook and
// afterDialsUnlockTestHook have no effect in a release build; only a
// peers_testenv build can install one.
func registeredWriteTestHook() error { return nil }

func afterFinishSnapshotTestHook() {}

func afterDialsUnlockTestHook() {}
