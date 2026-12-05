//go:build peers_testenv

package relayserver

// registeredWriteTestHookFn, when set, runs at the start of the registered
// event write, after the registration is installed and before any byte is
// written. Returning an error makes the write fail.
var registeredWriteTestHookFn func() error

// registeredWriteTestHook runs the write hook if a test installed one.
func registeredWriteTestHook() error {
	if registeredWriteTestHookFn != nil {
		return registeredWriteTestHookFn()
	}
	return nil
}

// setRegisteredWriteTestHook installs f for the next registered write and
// returns a function that restores the previous hook.
func setRegisteredWriteTestHook(f func() error) (restore func()) {
	old := registeredWriteTestHookFn
	registeredWriteTestHookFn = f
	return func() { registeredWriteTestHookFn = old }
}
