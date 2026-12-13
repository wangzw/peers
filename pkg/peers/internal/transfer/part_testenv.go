//go:build peers_testenv

package transfer

import (
	"os"
	"strconv"
)

// testLinkAtPublish returns the file PEERS_TEST_FILE_LINK_AT_PUBLISH names, at
// which publication plants a symbolic link.
func testLinkAtPublish() (string, bool) {
	value := os.Getenv("PEERS_TEST_FILE_LINK_AT_PUBLISH")
	if value == "" {
		return "", false
	}
	return value, true
}

// testNoSpaceAfter returns PEERS_TEST_FILE_NO_SPACE_AFTER's byte count.
func testNoSpaceAfter() (uint64, bool) {
	value := os.Getenv("PEERS_TEST_FILE_NO_SPACE_AFTER")
	if value == "" {
		return 0, false
	}
	bytes, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		return 0, false
	}
	return bytes, true
}
