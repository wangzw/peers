package relayserver

import (
	"errors"
	"fmt"
	"sort"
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

	// saving is closed when the save in progress returns. A save that finds
	// one in progress waits for it instead of running a second Save.
	saving chan struct{}

	relay       RelayUsage
	users       map[string]*meterUser
	activeUsers map[string]bool
	gone        map[string]bool

	relayIntervalBytes  int64
	relayIntervalOpened int64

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
}

func newMeter(store UsageStore, sink EventSink, now func() time.Time) *meter {
	m := &meter{
		store:       store,
		sink:        sink,
		now:         now,
		users:       make(map[string]*meterUser),
		activeUsers: make(map[string]bool),
		gone:        make(map[string]bool),
	}
	var (
		snapshot UsageSnapshot
		err      error
	)
	if store != nil {
		snapshot, err = store.Load()
	}
	switch {
	case err == nil:
		m.adopt(snapshot)
	case errors.Is(err, ErrUsageRestored):
		m.adopt(snapshot)
		m.warningCode = "usage_restored"
		m.warningMessage = fmt.Sprintf("usage counters continued from the backup saved at %s: the saved usage could not be read (%v)",
			snapshot.SavedAt.UTC().Format(time.RFC3339), err)
	default:
		m.warningCode = "usage_reset"
		m.warningMessage = fmt.Sprintf("usage counters restarted from zero: the saved usage could not be loaded (%v)", err)
	}
	if m.relay.Since.IsZero() {
		m.relay.Since = now()
	}
	if m.warningCode != "" && m.sink != nil {
		m.sink.Event(WarningRaised{Code: m.warningCode, Message: m.warningMessage})
	}
	return m
}

func (m *meter) adopt(snapshot UsageSnapshot) {
	m.relay = snapshot.Relay
	for user, usage := range snapshot.Users {
		m.users[user] = &meterUser{usage: usage}
	}
	month := monthStart(m.now())
	for _, user := range m.users {
		if user.usage.QuotaPeriodStart.Before(month) {
			user.usage.QuotaUsed = 0
			user.usage.QuotaPeriodStart = month
		}
	}
}

func (m *meter) add(user string, n int64) {
	now := m.now()
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.gone[user] {
		u := m.userLocked(user, now)
		m.rollQuotaLocked(u, now)
		u.usage.BytesSent += n
		u.usage.QuotaUsed += n
		u.intervalBytes += n
	}
	m.relay.BytesForwarded += n
	m.relayIntervalBytes += n
	m.dirty = true
}

func (m *meter) opened(dialerUser, targetUser string) {
	now := m.now()
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.gone, dialerUser)
	delete(m.gone, targetUser)
	dialer := m.userLocked(dialerUser, now)
	dialer.usage.RelayedConnectionsOpened++
	dialer.intervalOpened++
	if targetUser == dialerUser {
		dialer.usage.RelayedConnectionsOpened++
		dialer.intervalOpened++
	} else {
		target := m.userLocked(targetUser, now)
		target.usage.RelayedConnectionsOpened++
		target.intervalOpened++
	}
	m.relay.RelayedConnectionsOpened++
	m.relayIntervalOpened++
	m.dirty = true
}

func (m *meter) throttled(user string, d time.Duration) {
	now := m.now()
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.gone[user] {
		return
	}
	u := m.userLocked(user, now)
	u.usage.Throttled += d
	u.intervalThrottled += d
	m.dirty = true
}

func (m *meter) save() {
	for {
		m.mu.Lock()
		if m.saving != nil {
			finished := m.saving
			m.mu.Unlock()
			<-finished
			continue
		}
		if !m.dirty || m.store == nil {
			m.mu.Unlock()
			return
		}
		now := m.now()
		m.rollQuotaLockedAll(now)
		snapshot := m.snapshotLocked(now)
		store := m.store
		m.dirty = false
		finished := make(chan struct{})
		m.saving = finished
		m.mu.Unlock()

		err := store.Save(snapshot)

		m.mu.Lock()
		if err != nil {
			m.dirty = true
		}
		m.saving = nil
		m.mu.Unlock()
		close(finished)
		return
	}
}

func (m *meter) usage() UsageSnapshot {
	now := m.now()
	m.mu.Lock()
	defer m.mu.Unlock()
	m.rollQuotaLockedAll(now)
	return m.snapshotLocked(now)
}

func (m *meter) throttledNow() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.waitingConnections
}

func (m *meter) active(user string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.gone, user)
	m.activeUsers[user] = true
}

func (m *meter) emitUsage(held map[string]heldNow, relayedConnections int) {
	now := m.now()
	m.mu.Lock()
	m.rollQuotaLockedAll(now)
	names := make(map[string]bool, len(m.users)+len(held)+len(m.activeUsers))
	for name := range m.users {
		names[name] = true
	}
	for name := range m.activeUsers {
		names[name] = true
	}
	for name := range held {
		names[name] = true
	}
	lines := make([]UsageLine, 0, len(names))
	for name := range names {
		heldNow := held[name]
		active := m.activeUsers[name]
		u := m.users[name]
		if u == nil {
			if !active && heldNow.registrations == 0 && heldNow.relayedConnections == 0 {
				continue
			}
			lines = append(lines, UsageLine{
				User:               name,
				RelayedConnections: heldNow.relayedConnections,
				Registrations:      heldNow.registrations,
			})
			delete(m.activeUsers, name)
			continue
		}
		if !active && u.intervalBytes == 0 && u.intervalOpened == 0 && u.intervalThrottled == 0 &&
			heldNow.registrations == 0 && heldNow.relayedConnections == 0 {
			continue
		}
		lines = append(lines, UsageLine{
			User:                     name,
			BytesSent:                u.intervalBytes,
			BytesSentTotal:           u.usage.BytesSent,
			RelayedConnections:       heldNow.relayedConnections,
			RelayedConnectionsOpened: int(u.intervalOpened),
			Registrations:            heldNow.registrations,
			Throttled:                u.intervalThrottled,
		})
		u.intervalBytes = 0
		u.intervalOpened = 0
		u.intervalThrottled = 0
		delete(m.activeUsers, name)
	}
	relayLine := RelayUsageLine{
		BytesForwarded:           m.relayIntervalBytes,
		BytesForwardedTotal:      m.relay.BytesForwarded,
		RelayedConnections:       relayedConnections,
		RelayedConnectionsOpened: int(m.relayIntervalOpened),
		ThrottledConnections:     m.waitingConnections,
	}
	m.relayIntervalBytes = 0
	m.relayIntervalOpened = 0
	sink := m.sink
	m.mu.Unlock()

	if sink == nil {
		return
	}
	sort.Slice(lines, func(i, j int) bool { return lines[i].User < lines[j].User })
	for _, line := range lines {
		sink.Event(line)
	}
	sink.Event(relayLine)
}

func (m *meter) loadWarning() (code, message string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.warningCode, m.warningMessage
}

func (m *meter) retain(keep func(user string) bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	// A reload is authoritative: forget the removals of earlier reloads, so the
	// table keeps only this reload's removals instead of growing without bound.
	clear(m.gone)
	for name := range m.users {
		if !keep(name) {
			delete(m.users, name)
			delete(m.activeUsers, name)
			m.gone[name] = true
			m.dirty = true
		}
	}
	for name := range m.activeUsers {
		if !keep(name) {
			delete(m.activeUsers, name)
			m.gone[name] = true
		}
	}
}

func (m *meter) waiting(delta int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.waitingConnections += delta
	if m.waitingConnections < 0 {
		m.waitingConnections = 0
	}
}

func (m *meter) userLocked(name string, now time.Time) *meterUser {
	u := m.users[name]
	if u == nil {
		u = &meterUser{}
		u.usage.QuotaPeriodStart = monthStart(now)
		m.users[name] = u
	}
	if u.usage.Since.IsZero() {
		u.usage.Since = now
	}
	return u
}

func (m *meter) rollQuotaLockedAll(now time.Time) {
	month := monthStart(now)
	for _, u := range m.users {
		if u.usage.QuotaPeriodStart.Before(month) {
			u.usage.QuotaUsed = 0
			u.usage.QuotaPeriodStart = month
			m.dirty = true
		}
	}
}

func (m *meter) rollQuotaLocked(u *meterUser, now time.Time) {
	month := monthStart(now)
	if u.usage.QuotaPeriodStart.Before(month) {
		u.usage.QuotaUsed = 0
		u.usage.QuotaPeriodStart = month
	}
}

func (m *meter) snapshotLocked(savedAt time.Time) UsageSnapshot {
	snapshot := UsageSnapshot{
		SavedAt: savedAt,
		Relay:   m.relay,
		Users:   make(map[string]UserUsage, len(m.users)),
	}
	for name, u := range m.users {
		snapshot.Users[name] = u.usage
	}
	return snapshot
}

func monthStart(t time.Time) time.Time {
	t = t.UTC()
	return time.Date(t.Year(), t.Month(), 1, 0, 0, 0, 0, time.UTC)
}
