//go:build peers_testenv

package transfer

import (
	"os"
	"strconv"
	"sync"
)

var directTestChangeOnce sync.Once

// testDirectCopyChangeSource changes the source after the receiver verified
// limit bytes when PEERS_TEST_FILE_DIRECT_COPY_CHANGE_AFTER names that byte
// count, so an end-to-end test observes source_changed during a direct copy.
func testDirectCopyChangeSource(f *os.File, verified uint64) {
	value := os.Getenv("PEERS_TEST_FILE_DIRECT_COPY_CHANGE_AFTER")
	if value == "" || f == nil {
		return
	}
	limit, err := strconv.ParseUint(value, 10, 64)
	if err != nil || verified < limit {
		return
	}
	path, err := descriptorPath(f)
	if err != nil || path == "" {
		return
	}
	directTestChangeOnce.Do(func() {
		out, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
		if err != nil {
			return
		}
		_, _ = out.Write([]byte("x"))
		_ = out.Close()
	})
}

// testDirectCopyHashMismatch makes the receiver's final digest differ from the
// offer's when PEERS_TEST_FILE_DIRECT_COPY_HASH_MISMATCH is "1", so an
// end-to-end test observes checksum_mismatch and its security event.
func testDirectCopyHashMismatch(part *Part) {
	if os.Getenv("PEERS_TEST_FILE_DIRECT_COPY_HASH_MISMATCH") != "1" || part == nil || part.sum == nil {
		return
	}
	_, _ = part.sum.Write([]byte{0})
}
