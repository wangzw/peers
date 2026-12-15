//go:build peers_testenv

package transfer

import (
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	directTestChangeOnce sync.Once
	directTestPauseOnce  sync.Once
)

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

// testDirectCopyPause blocks the receiver after it verified limit bytes when
// PEERS_TEST_FILE_DIRECT_COPY_PAUSE_AFTER names that byte count, or
// limit:milliseconds, so an end-to-end test can end the receiving session or
// inspect the Broker while a direct copy runs.
func testDirectCopyPause(verified uint64) {
	value := os.Getenv("PEERS_TEST_FILE_DIRECT_COPY_PAUSE_AFTER")
	if value == "" {
		return
	}
	limitText, durationText, hasDuration := strings.Cut(value, ":")
	limit, err := strconv.ParseUint(limitText, 10, 64)
	if err != nil || verified < limit {
		return
	}
	delay := 15 * time.Second
	if hasDuration {
		ms, err := strconv.ParseInt(durationText, 10, 64)
		if err != nil || ms < 0 {
			return
		}
		delay = time.Duration(ms) * time.Millisecond
	}
	directTestPauseOnce.Do(func() { time.Sleep(delay) })
}

// testDirectCopyCompleted writes PEERS_TEST_FILE_DIRECT_COPY_DONE_MARKER after
// a direct copy publishes, proving the direct path ran.
func testDirectCopyCompleted() {
	path := os.Getenv("PEERS_TEST_FILE_DIRECT_COPY_DONE_MARKER")
	if path == "" {
		return
	}
	_ = os.WriteFile(path, []byte("direct"), 0o600)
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
