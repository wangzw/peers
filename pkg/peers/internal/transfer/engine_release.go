//go:build !peers_testenv

package transfer

// testResendInline is false in a release build, which carries no test hooks.
func testResendInline() bool { return false }
