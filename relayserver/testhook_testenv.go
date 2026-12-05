//go:build peers_testenv

package relayserver

// registeredWriteTestHookFn, when set, runs at the start of the registered
// event write, after the registration is installed and before any byte is
// written. Returning an error makes the write fail.
var registeredWriteTestHookFn func() error

// afterFinishSnapshotTestHookFn, when set, runs in SetUsers's finish after it
// has taken its snapshot of registrations and dials and released the engine
// mutex, before it ends any of them.
var afterFinishSnapshotTestHookFn func()

// afterDialsUnlockTestHookFn, when set, runs in handleDials after the dial is
// recorded and the shared mutex is released, before its event is queued.
var afterDialsUnlockTestHookFn func()

// registeredWriteTestHook runs the write hook if a test installed one.
func registeredWriteTestHook() error {
	if registeredWriteTestHookFn != nil {
		return registeredWriteTestHookFn()
	}
	return nil
}

// afterFinishSnapshotTestHook runs the snapshot hook if a test installed one.
func afterFinishSnapshotTestHook() {
	if afterFinishSnapshotTestHookFn != nil {
		afterFinishSnapshotTestHookFn()
	}
}

// afterDialsUnlockTestHook runs the dial hook if a test installed one.
func afterDialsUnlockTestHook() {
	if afterDialsUnlockTestHookFn != nil {
		afterDialsUnlockTestHookFn()
	}
}

// setRegisteredWriteTestHook installs f for the next registered write and
// returns a function that restores the previous hook.
func setRegisteredWriteTestHook(f func() error) (restore func()) {
	old := registeredWriteTestHookFn
	registeredWriteTestHookFn = f
	return func() { registeredWriteTestHookFn = old }
}

// setAfterFinishSnapshotTestHook installs f for the next finish and returns a
// function that restores the previous hook.
func setAfterFinishSnapshotTestHook(f func()) (restore func()) {
	old := afterFinishSnapshotTestHookFn
	afterFinishSnapshotTestHookFn = f
	return func() { afterFinishSnapshotTestHookFn = old }
}

// setAfterDialsUnlockTestHook installs f for the next dial and returns a
// function that restores the previous hook.
func setAfterDialsUnlockTestHook(f func()) (restore func()) {
	old := afterDialsUnlockTestHookFn
	afterDialsUnlockTestHookFn = f
	return func() { afterDialsUnlockTestHookFn = old }
}
