package relay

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
// counters; the store, the sink, the quota limit source and the quota
// exhaustion callback are called outside it. The limit source is read before
// the mutex is taken, so the ledger mutex is never acquired while the meter's
// mutex is held.
type meter struct {
	mu    sync.Mutex
	store UsageStore
	sink  EventSink
	now   func() time.Time

	// limits returns the effective quota limit of a user. It is called without
	// m.mu held; nil means no quota and a month period.
	limits func(user string) quotaLimit
	// onQuotaExhausted reports a user whose quota is used up. emit asks the
	// caller to emit the period's QuotaUsedUp event now; closeConnections asks
	// it to close the user's established connections now, false while a counted
	// message crossing the quota is still being forwarded. It is called without
	// m.mu held.
	onQuotaExhausted func(user string, quota int64, resetsAt time.Time, emit, closeConnections bool)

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
	// quotaNotified reports that QuotaUsedUp was emitted for the current
	// period and quota.
	quotaNotified bool
	// quotaPending counts counted messages that crossed the quota and whose
	// forwarding has not yet completed. Closing the user's connections waits
	// until it returns to zero.
	quotaPending int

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
}

// quotaFor returns the normalized effective quota limit of user. It must be
// called without m.mu held.
func (m *meter) quotaFor(user string) quotaLimit {
	if m.limits == nil {
		return quotaLimit{period: QuotaPeriodMonth}
	}
	q := m.limits(user)
	if q.quota < 0 {
		q.quota = 0
	}
	switch q.period {
	case QuotaPeriodDay, QuotaPeriodWeek, QuotaPeriodMonth:
	default:
		q.period = QuotaPeriodMonth
	}
	return q
}

// limitsFor returns the normalized quota limit of every named user. It must be
// called without m.mu held.
func (m *meter) limitsFor(names []string) map[string]quotaLimit {
	out := make(map[string]quotaLimit, len(names))
	for _, name := range names {
		out[name] = m.quotaFor(name)
	}
	return out
}

// addResult reports how an add affected the user's quota.
type addResult struct {
	quota           int64
	resetsAt        time.Time
	exhaustedBefore bool
	exhaustedAfter  bool
	// crossed reports that this message moved the count from below the quota
	// to at or past it; the caller must forward it and then call finishCrossing,
	// including on any early return.
	crossed bool
	// pending reports that another counted message is still being forwarded, so
	// the caller must not close connections yet.
	pending bool
	// emit asks the caller to emit QuotaUsedUp now; it is set only when no
	// message is pending.
	emit bool
}

// add counts n bytes for user with the limit in force when the method is
// called.
func (m *meter) add(user string, n int64) {
	m.addCounted(user, n, m.quotaFor(user))
}

// addCounted checks and counts n bytes for user with lim, taking the time
// under m.mu. A message when the quota is already used up is not counted and
// returns exhaustedBefore. The message that brings the count to or past the
// quota is counted, marks the user's quota as having a forwarding message in
// flight, and returns crossed; the caller forwards it and then calls
// finishCrossing. No event is claimed for a crossing message until finishCrossing
// or a later check, so an early return cannot lose it.
func (m *meter) addCounted(user string, n int64, lim quotaLimit) addResult {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	var res addResult
	res.quota = lim.quota
	_, res.resetsAt = periodBounds(lim.period, now)
	if !m.gone[user] {
		u := m.userLocked(user, now, lim.period)
		m.rollQuotaLocked(u, now, lim)
		res.exhaustedBefore = lim.quota > 0 && u.usage.QuotaUsed >= lim.quota
		if res.exhaustedBefore {
			res.exhaustedAfter = true
			res.pending = u.quotaPending > 0
			if !res.pending && !u.quotaNotified {
				u.quotaNotified = true
				res.emit = true
			}
			return res
		}
		u.usage.BytesSent += n
		u.usage.QuotaUsed += n
		u.intervalBytes += n
		m.relay.BytesForwarded += n
		m.relayIntervalBytes += n
		m.dirty = true
		res.exhaustedAfter = lim.quota > 0 && u.usage.QuotaUsed >= lim.quota
		if res.exhaustedAfter {
			res.crossed = true
			u.quotaPending++
		}
		return res
	}
	m.relay.BytesForwarded += n
	m.relayIntervalBytes += n
	m.dirty = true
	return res
}

// finishCrossing records that a counted crossing message has finished its
// forwarding attempt, whether or not the write succeeded, and reports what the
// caller must do now. It takes the emission decision once per user and period
// and asks to close connections only when no other crossing message is still in
// flight.
func (m *meter) finishCrossing(user string, res addResult) (quota int64, resetsAt time.Time, emit, closeConnections bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	quota, resetsAt = res.quota, res.resetsAt
	u := m.users[user]
	if u == nil {
		return quota, resetsAt, true, true
	}
	if u.quotaPending > 0 {
		u.quotaPending--
	}
	if !u.quotaNotified {
		u.quotaNotified = true
		emit = true
	}
	return quota, resetsAt, emit, u.quotaPending == 0
}

// quotaState rolls user's quota with lim at the time read under m.mu and
// reports whether it is used up. It is called with the ledger mutex held and
// takes no callback: lim is the effective limit the ledger read. emit reports
// that this check is the first to find the quota used up in the period; it is
// false while a crossing message is still in flight, because finishCrossing
// takes the emission. pending reports that a crossing message is in flight, so
// the caller must not close connections yet. The roll and the reported reset
// time use the same time reading.
func (m *meter) quotaState(user string, lim quotaLimit) (exhausted bool, resetsAt time.Time, emit, pending bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	u := m.users[user]
	if u == nil {
		return false, time.Time{}, false, false
	}
	now := m.now()
	m.rollQuotaLocked(u, now, lim)
	if lim.quota <= 0 || u.usage.QuotaUsed < lim.quota {
		u.quotaNotified = false
		return false, time.Time{}, false, false
	}
	_, resetsAt = periodBounds(lim.period, now)
	pending = u.quotaPending > 0
	if !pending && !u.quotaNotified {
		u.quotaNotified = true
		emit = true
	}
	return true, resetsAt, emit, pending
}

func (m *meter) opened(dialerUser, targetUser string) {
	dialerLim := m.quotaFor(dialerUser)
	targetLim := dialerLim
	if targetUser != dialerUser {
		targetLim = m.quotaFor(targetUser)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	delete(m.gone, dialerUser)
	delete(m.gone, targetUser)
	dialer := m.userLocked(dialerUser, now, dialerLim.period)
	m.rollQuotaLocked(dialer, now, dialerLim)
	dialer.usage.RelayedConnectionsOpened++
	dialer.intervalOpened++
	if targetUser == dialerUser {
		dialer.usage.RelayedConnectionsOpened++
		dialer.intervalOpened++
	} else {
		target := m.userLocked(targetUser, now, targetLim.period)
		m.rollQuotaLocked(target, now, targetLim)
		target.usage.RelayedConnectionsOpened++
		target.intervalOpened++
	}
	m.relay.RelayedConnectionsOpened++
	m.relayIntervalOpened++
	m.dirty = true
}

func (m *meter) throttled(user string, d time.Duration) {
	lim := m.quotaFor(user)
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	if m.gone[user] {
		return
	}
	u := m.userLocked(user, now, lim.period)
	m.rollQuotaLocked(u, now, lim)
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
		names := m.userNamesLocked()
		m.mu.Unlock()
		lims := m.limitsFor(names)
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
		m.rollAllLocked(now, lims)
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
	snapshot, _ := m.usageAt()
	return snapshot
}

// usageAt returns the usage snapshot and the engine time it was taken at. The
// quota roll and the snapshot's saved time use the same time reading, taken
// under m.mu after the limits are read.
func (m *meter) usageAt() (UsageSnapshot, time.Time) {
	m.mu.Lock()
	names := m.userNamesLocked()
	m.mu.Unlock()
	lims := m.limitsFor(names)
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	m.rollAllLocked(now, lims)
	return m.snapshotLocked(now), now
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
	m.mu.Lock()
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
	m.mu.Unlock()

	list := make([]string, 0, len(names))
	for name := range names {
		list = append(list, name)
	}
	lims := m.limitsFor(list)

	m.mu.Lock()
	now := m.now()
	m.rollAllLocked(now, lims)
	lines := make([]UsageLine, 0, len(names))
	for name := range names {
		heldNow := held[name]
		active := m.activeUsers[name]
		lim := lims[name]
		u := m.users[name]
		if u == nil {
			if !active && heldNow.registrations == 0 && heldNow.relayedConnections == 0 {
				continue
			}
			line := UsageLine{
				User:               name,
				RelayedConnections: heldNow.relayedConnections,
				Registrations:      heldNow.registrations,
			}
			if lim.quota > 0 {
				zero := int64(0)
				line.QuotaUsed = &zero
			}
			lines = append(lines, line)
			delete(m.activeUsers, name)
			continue
		}
		if !active && u.intervalBytes == 0 && u.intervalOpened == 0 && u.intervalThrottled == 0 &&
			heldNow.registrations == 0 && heldNow.relayedConnections == 0 {
			continue
		}
		line := UsageLine{
			User:                     name,
			BytesSent:                u.intervalBytes,
			BytesSentTotal:           u.usage.BytesSent,
			RelayedConnections:       heldNow.relayedConnections,
			RelayedConnectionsOpened: int(u.intervalOpened),
			Registrations:            heldNow.registrations,
			Throttled:                u.intervalThrottled,
		}
		if lim.quota > 0 {
			used := u.usage.QuotaUsed
			line.QuotaUsed = &used
		}
		lines = append(lines, line)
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

// userNamesLocked returns the names of the meter's users. The caller holds
// m.mu.
func (m *meter) userNamesLocked() []string {
	names := make([]string, 0, len(m.users))
	for name := range m.users {
		names = append(names, name)
	}
	return names
}

func (m *meter) userLocked(name string, now time.Time, period QuotaPeriod) *meterUser {
	u := m.users[name]
	if u == nil {
		u = &meterUser{}
		u.usage.QuotaPeriodStart, _ = periodBounds(period, now)
		m.users[name] = u
	}
	if u.usage.Since.IsZero() {
		u.usage.Since = now
	}
	return u
}

// rollAllLocked rolls every user the limits map names. A user the map does not
// name keeps its stored period start. The caller holds m.mu.
func (m *meter) rollAllLocked(now time.Time, limits map[string]quotaLimit) {
	for name, u := range m.users {
		lim, ok := limits[name]
		if !ok {
			continue
		}
		m.rollQuotaLocked(u, now, lim)
	}
}

// rollQuotaLocked resets a user's quota count when the current period under
// the user's effective period differs from the stored period start. It reports
// whether it changed the stored counters. The caller holds m.mu.
func (m *meter) rollQuotaLocked(u *meterUser, now time.Time, lim quotaLimit) bool {
	changed := false
	start, _ := periodBounds(lim.period, now)
	if !u.usage.QuotaPeriodStart.Equal(start) {
		u.usage.QuotaUsed = 0
		u.usage.QuotaPeriodStart = start
		u.quotaNotified = false
		m.dirty = true
		changed = true
	}
	if lim.quota <= 0 || u.usage.QuotaUsed < lim.quota {
		u.quotaNotified = false
	}
	return changed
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
