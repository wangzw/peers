//go:build peers_testenv

package relay

import (
	"os"
	"strings"
	"sync"
	"time"
)

// relayClockOffsetEnv names the test-build variable that holds the path of a
// file whose content is a Go duration added to the clock's now. A release build
// has no such variable.
const relayClockOffsetEnv = "PEERS_TEST_RELAY_CLOCK_OFFSET_FILE"

// defaultClock returns the engine's test-build clock: the system clock plus the
// offset a file names, so an end-to-end test can move the relay past a quota
// period boundary. With the variable unset or empty the system clock is
// returned unchanged.
func defaultClock() Clock {
	path := os.Getenv(relayClockOffsetEnv)
	if path == "" {
		return SystemClock()
	}
	return &offsetClock{base: SystemClock(), path: path}
}

// offsetClock wraps a Clock and adds the duration read from the file at path to
// Now. The file is read on every Now, and an unreadable file or content that is
// not a Go duration adds no offset.
type offsetClock struct {
	base Clock
	path string

	mu     sync.Mutex
	offset time.Duration
}

func (c *offsetClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.offset = readClockOffset(c.path)
	return c.base.Now().Add(c.offset)
}

func (c *offsetClock) NewTimer(d time.Duration) Timer {
	return c.base.NewTimer(d)
}

// readClockOffset reads a Go duration from the file at path, returning zero
// when the file cannot be read or does not hold a duration.
func readClockOffset(path string) time.Duration {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	d, err := time.ParseDuration(strings.TrimSpace(string(data)))
	if err != nil {
		return 0
	}
	return d
}
