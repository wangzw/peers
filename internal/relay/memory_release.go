//go:build !peers_testenv

package relay

// testMemoryOverride reports that a release build sets no memory override.
func testMemoryOverride() (int64, string, bool, error) {
	return 0, "", false, nil
}
