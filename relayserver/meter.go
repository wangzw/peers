package relayserver

import (
	"errors"
	"sync"
	"time"
)

// UsageStore loads and saves the engine's usage counters. The engine calls it
// from its own goroutines, never under an engine lock; an implementation is
// safe for concurrent use and returns without blocking for long. A nil
// UsageStore counts without persistence: nothing is loaded and saves do
// nothing.
type UsageStore interface {
	// Load returns the counters to continue from. An error that wraps
	// ErrUsageRestored returns the counters restored from a backup with it;
	// an error that does not makes the engine start from zero.
	Load() (UsageSnapshot, error)
	// Save writes one snapshot. A failed Save leaves the changed counters
	// pending for the next call.
	Save(UsageSnapshot) error
}

// UsageSnapshot is the counters persisted between runs.
type UsageSnapshot struct {
	SavedAt time.Time
	Relay   RelayUsage
	Users   map[string]UserUsage
}

// RelayUsage is the relay-wide part of a UsageSnapshot.
type RelayUsage struct {
	Since                    time.Time
	BytesForwarded           int64
	RelayedConnectionsOpened int64
}

// UserUsage is one relay user's persisted counters.
type UserUsage struct {
	Since                    time.Time
	BytesSent                int64
	RelayedConnectionsOpened int64
	Throttled                time.Duration
	QuotaPeriodStart         time.Time
	QuotaUsed                int64
}

// ErrUsageRestored is wrapped by a UsageStore.Load error when the counters
// come from a backup because the primary record could not be read.
var ErrUsageRestored = errors.New("relayserver: usage restored from a backup")

// heldNow is the number of registrations and relayed connections a relay user
// holds at the moment of a usage emission.
type heldNow struct {
	registrations      int
	relayedConnections int
}

// meter counts usage per relay user and relay-wide. One mutex guards its
// counters; the store and the sink are called outside it.
type meter struct {
	mu    sync.Mutex
	store UsageStore
	sink  EventSink
	now   func() time.Time

	relay RelayUsage
	users map[string]*meterUser

	warningCode    string
	warningMessage string

	dirty bool

	waitingConnections int
}

type meterUser struct {
	usage UserUsage

	intervalBytes     int64
	intervalOpened    int64
	intervalThrottled time.Duration
	active            bool
}

func newMeter(store UsageStore, sink EventSink, now func() time.Time) *meter {
	return &meter{store: store, sink: sink, now: now}
}

func (m *meter) add(user string, n int64) {}

func (m *meter) opened(dialerUser, targetUser string) {}

func (m *meter) throttled(user string, d time.Duration) {}

func (m *meter) save() {}

func (m *meter) usage() UsageSnapshot { return UsageSnapshot{} }

func (m *meter) throttledNow() int { return 0 }

func (m *meter) active(user string) {}

func (m *meter) emitUsage(held map[string]heldNow, relayedConnections int) {}

func (m *meter) loadWarning() (code, message string) { return "", "" }

func (m *meter) retain(keep func(user string) bool) {}

func (m *meter) waiting(delta int) {}
