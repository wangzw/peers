//go:build peers_testenv

package transfer

import "os"

// testResendInline reports whether PEERS_TEST_FILE_RESEND_INLINE asks the
// sending engine to send an inline transfer's content once more after the
// transfer completed.
func testResendInline() bool {
	return os.Getenv("PEERS_TEST_FILE_RESEND_INLINE") == "1"
}
