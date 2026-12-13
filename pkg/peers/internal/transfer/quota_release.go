//go:build !peers_testenv

package transfer

// testAvailableBytes is absent from a release build.
func testAvailableBytes() (uint64, bool) { return 0, false }
