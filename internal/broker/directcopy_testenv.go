//go:build peers_testenv

package broker

import (
	"errors"
	"os"
	"strconv"
	"sync/atomic"
)

// forceSealedDirectCopy makes this Broker strip every local direct-copy accept
// block, so a conformance scenario exercises the sealed local path.
func forceSealedDirectCopy() bool {
	return os.Getenv("PEERS_TEST_FILE_FORCE_SEALED") == "1"
}

var testDropLocalOnce atomic.Bool

type testDropSink struct {
	inner recordSink
	limit int64
	total int64
}

func (s *testDropSink) put(b []byte) error {
	if !testDropLocalOnce.Load() {
		if s.total >= s.limit {
			if testDropLocalOnce.CompareAndSwap(false, true) {
				return errors.New("the test hook dropped the local transfer")
			}
		}
		s.total += int64(len(b))
	}
	return s.inner.put(b)
}

// testMaybeDropLocal drops the sender-to-receiver direction of the first local
// splice once PEERS_TEST_FILE_DROP_LOCAL_AFTER bytes have passed, so the
// adapters reopen their streams and resume from the receiver's verified offset.
func testMaybeDropLocal(dirs []fileDirection) []fileDirection {
	value := os.Getenv("PEERS_TEST_FILE_DROP_LOCAL_AFTER")
	if value == "" {
		return dirs
	}
	limit, err := strconv.ParseInt(value, 10, 64)
	if err != nil || limit <= 0 {
		return dirs
	}
	for i := range dirs {
		if dirs[i].towardReceiver {
			dirs[i].dst = &testDropSink{inner: dirs[i].dst, limit: limit}
		}
	}
	return dirs
}
