//go:build !peers_testenv

package transfer

// testLinkAtPublish is absent from a release build.
func testLinkAtPublish() (string, bool) { return "", false }

// testNoSpaceAfter is absent from a release build.
func testNoSpaceAfter() (uint64, bool) { return 0, false }
