//go:build !peers_testenv

package inbox

// recordOpen records nothing in a release build; only a peers_testenv build
// writes PEERS_TEST_INBOX_OPEN_RECORD_FILE.
func recordOpen(string, int64, int64) {}
