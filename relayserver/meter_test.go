package relayserver

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

var meterBase = time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)

type testClock struct {
	now time.Time
}

func (c *testClock) Now() time.Time { return c.now }

type memoryUsageStore struct {
	mu           sync.Mutex
	loadSnapshot UsageSnapshot
	loadErr      error
	saves        []UsageSnapshot
	saveErr      error
	saveCalls    int
	onSave       func()
}

func (s *memoryUsageStore) Load() (UsageSnapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.loadSnapshot, s.loadErr
}

func (s *memoryUsageStore) Save(snapshot UsageSnapshot) error {
	s.mu.Lock()
	s.saveCalls++
	s.mu.Unlock()
	if s.onSave != nil {
		s.onSave()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.saveErr != nil {
		return s.saveErr
	}
	s.saves = append(s.saves, snapshot)
	return nil
}

func (s *memoryUsageStore) saved() []UsageSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]UsageSnapshot(nil), s.saves...)
}

func (s *memoryUsageStore) calls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.saveCalls
}

type recordingSink struct {
	mu      sync.Mutex
	events  []Event
	onEvent func()
}

func (s *recordingSink) Event(event Event) {
	if s.onEvent != nil {
		s.onEvent()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, event)
}

func (s *recordingSink) recorded() []Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Event(nil), s.events...)
}

func (s *recordingSink) reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = nil
}

func warningsOf(sink *recordingSink) []WarningRaised {
	var warnings []WarningRaised
	for _, event := range sink.recorded() {
		if warning, ok := event.(WarningRaised); ok {
			warnings = append(warnings, warning)
		}
	}
	return warnings
}

// TestMeterAddCountsUsage checks that bytes are counted against the user that
// sent them and against the relay total, and that a user's first count sets
// its since time.
func TestMeterAddCountsUsage(t *testing.T) {
	clock := &testClock{now: meterBase}
	m := newMeter(nil, nil, clock.Now)

	m.add("alice", 10)
	m.add("bob", 5)
	m.add("alice", 3)

	usage := m.usage()
	if got := usage.Users["alice"].BytesSent; got != 13 {
		t.Fatalf("alice bytes_sent = %d, want 13", got)
	}
	if got := usage.Users["bob"].BytesSent; got != 5 {
		t.Fatalf("bob bytes_sent = %d, want 5", got)
	}
	if got := usage.Relay.BytesForwarded; got != 18 {
		t.Fatalf("relay bytes_forwarded = %d, want 18", got)
	}
	if got := usage.Users["alice"].QuotaUsed; got != 13 {
		t.Fatalf("alice quota_used = %d, want 13", got)
	}
	if !usage.Users["alice"].Since.Equal(meterBase) {
		t.Fatalf("alice since = %v, want %v", usage.Users["alice"].Since, meterBase)
	}
	if !usage.Relay.Since.Equal(meterBase) {
		t.Fatalf("relay since = %v, want %v", usage.Relay.Since, meterBase)
	}
}

// TestMeterUsageIsCopy checks that a caller cannot change the meter's counters
// through the snapshot usage returns.
func TestMeterUsageIsCopy(t *testing.T) {
	clock := &testClock{now: meterBase}
	m := newMeter(nil, nil, clock.Now)
	m.add("alice", 10)

	usage := m.usage()
	if usage.Users == nil {
		t.Fatal("usage snapshot has no users map")
	}
	user := usage.Users["alice"]
	user.BytesSent = 0
	usage.Users["alice"] = user

	if got := m.usage().Users["alice"].BytesSent; got != 10 {
		t.Fatalf("alice bytes_sent after changing the copy = %d, want 10", got)
	}
}

// TestMeterOpenedCounts dialed and accepting users, twice for a user dialing
// its own registration, and the relay total once.
func TestMeterOpenedCounts(t *testing.T) {
	clock := &testClock{now: meterBase}
	m := newMeter(nil, nil, clock.Now)

	m.opened("alice", "bob")
	m.opened("alice", "alice")

	usage := m.usage()
	if got := usage.Users["alice"].RelayedConnectionsOpened; got != 3 {
		t.Fatalf("alice relayed_connections_opened = %d, want 3", got)
	}
	if got := usage.Users["bob"].RelayedConnectionsOpened; got != 1 {
		t.Fatalf("bob relayed_connections_opened = %d, want 1", got)
	}
	if got := usage.Relay.RelayedConnectionsOpened; got != 2 {
		t.Fatalf("relay relayed_connections_opened = %d, want 2", got)
	}
}

// TestMeterThrottledCounts records the time a user waited for bandwidth.
func TestMeterThrottledCounts(t *testing.T) {
	clock := &testClock{now: meterBase}
	m := newMeter(nil, nil, clock.Now)

	m.throttled("alice", 2*time.Second)
	m.throttled("alice", 500*time.Millisecond)

	if got := m.usage().Users["alice"].Throttled; got != 2500*time.Millisecond {
		t.Fatalf("alice throttled = %v, want 2.5s", got)
	}
}

// TestMeterLoadContinues checks that a successful load continues from the
// saved counters and raises no warning.
func TestMeterLoadContinues(t *testing.T) {
	clock := &testClock{now: meterBase}
	store := &memoryUsageStore{loadSnapshot: UsageSnapshot{
		SavedAt: meterBase.Add(-time.Hour),
		Relay:   RelayUsage{Since: meterBase.Add(-24 * time.Hour), BytesForwarded: 100, RelayedConnectionsOpened: 4},
		Users: map[string]UserUsage{
			"alice": {Since: meterBase.Add(-24 * time.Hour), BytesSent: 50, QuotaPeriodStart: meterBase.AddDate(0, 0, -5)},
		},
	}}
	sink := &recordingSink{}

	m := newMeter(store, sink, clock.Now)
	m.add("alice", 10)

	usage := m.usage()
	if got := usage.Users["alice"].BytesSent; got != 60 {
		t.Fatalf("alice bytes_sent = %d, want 60", got)
	}
	if got := usage.Relay.BytesForwarded; got != 110 {
		t.Fatalf("relay bytes_forwarded = %d, want 110", got)
	}
	if code, message := m.loadWarning(); code != "" || message != "" {
		t.Fatalf("load warning = (%q, %q), want none", code, message)
	}
	if got := warningsOf(sink); len(got) != 0 {
		t.Fatalf("warnings = %v, want none", got)
	}
}

// TestMeterLoadRestored checks that a restored backup continues from the
// returned snapshot, raises usage_restored once with the saved time, and keeps
// the warning for the meter's lifetime.
func TestMeterLoadRestored(t *testing.T) {
	clock := &testClock{now: meterBase}
	savedAt := meterBase.Add(-time.Hour).Truncate(time.Second)
	cause := errors.New("usage.json: unexpected end of JSON input")
	loadErr := fmt.Errorf("read usage.json: %w: %v", ErrUsageRestored, cause)
	store := &memoryUsageStore{
		loadSnapshot: UsageSnapshot{
			SavedAt: savedAt,
			Relay:   RelayUsage{Since: meterBase.Add(-24 * time.Hour), BytesForwarded: 100, RelayedConnectionsOpened: 4},
			Users: map[string]UserUsage{
				"alice": {Since: meterBase.Add(-24 * time.Hour), BytesSent: 50, QuotaPeriodStart: meterBase.AddDate(0, 0, -1)},
			},
		},
		loadErr: loadErr,
	}
	sink := &recordingSink{}

	m := newMeter(store, sink, clock.Now)
	m.add("alice", 10)
	m.save()
	m.emitUsage(nil, 0)

	usage := m.usage()
	if got := usage.Users["alice"].BytesSent; got != 60 {
		t.Fatalf("alice bytes_sent = %d, want 60", got)
	}
	if got := usage.Relay.BytesForwarded; got != 110 {
		t.Fatalf("relay bytes_forwarded = %d, want 110", got)
	}
	code, message := m.loadWarning()
	if code != "usage_restored" {
		t.Fatalf("warning code = %q, want usage_restored", code)
	}
	want := fmt.Sprintf("usage counters continued from the backup saved at %s: the saved usage could not be read (%v)", savedAt.UTC().Format(time.RFC3339), loadErr)
	if message != want {
		t.Fatalf("warning message = %q, want %q", message, want)
	}
	warnings := warningsOf(sink)
	if len(warnings) != 1 || warnings[0].Code != "usage_restored" || warnings[0].Message != want {
		t.Fatalf("warning events = %v, want one usage_restored with message %q", warnings, want)
	}
}

// TestMeterLoadReset checks that any other load error starts from zero, raises
// usage_reset once, and keeps the warning.
func TestMeterLoadReset(t *testing.T) {
	clock := &testClock{now: meterBase}
	loadErr := errors.New("usage.json: permission denied")
	store := &memoryUsageStore{loadErr: loadErr}
	sink := &recordingSink{}

	m := newMeter(store, sink, clock.Now)
	m.add("alice", 10)

	code, message := m.loadWarning()
	if code != "usage_reset" {
		t.Fatalf("warning code = %q, want usage_reset", code)
	}
	want := "usage counters restarted from zero: the saved usage could not be loaded (usage.json: permission denied)"
	if message != want {
		t.Fatalf("warning message = %q, want %q", message, want)
	}
	warnings := warningsOf(sink)
	if len(warnings) != 1 || warnings[0].Code != "usage_reset" || warnings[0].Message != want {
		t.Fatalf("warning events = %v, want one usage_reset with message %q", warnings, want)
	}
	if got := m.usage().Users["alice"].BytesSent; got != 10 {
		t.Fatalf("alice bytes_sent = %d, want 10 after starting from zero", got)
	}
}

// TestMeterSaveOnlyAfterChange checks that save writes only after a persisted
// counter changed, with the current time, and skips an unchanged snapshot.
func TestMeterSaveOnlyAfterChange(t *testing.T) {
	clock := &testClock{now: meterBase}
	store := &memoryUsageStore{}
	m := newMeter(store, nil, clock.Now)

	m.save()
	if got := store.saved(); len(got) != 0 {
		t.Fatalf("saves after no change = %d, want 0", len(got))
	}

	m.add("alice", 10)
	m.save()
	saves := store.saved()
	if len(saves) != 1 {
		t.Fatalf("saves after a change = %d, want 1", len(saves))
	}
	if !saves[0].SavedAt.Equal(meterBase) {
		t.Fatalf("saved_at = %v, want %v", saves[0].SavedAt, meterBase)
	}
	if got := saves[0].Users["alice"].BytesSent; got != 10 {
		t.Fatalf("saved alice bytes_sent = %d, want 10", got)
	}

	m.save()
	if got := store.saved(); len(got) != 1 {
		t.Fatalf("saves after no further change = %d, want 1", len(got))
	}

	clock.now = meterBase.Add(time.Hour)
	m.add("alice", 1)
	m.save()
	if got := store.saved(); len(got) != 2 {
		t.Fatalf("saves after a second change = %d, want 2", len(got))
	}
}

// TestMeterSaveRetriesAfterFailure checks that a failed save leaves the change
// pending for the next call.
func TestMeterSaveRetriesAfterFailure(t *testing.T) {
	clock := &testClock{now: meterBase}
	store := &memoryUsageStore{saveErr: errors.New("disk full")}
	m := newMeter(store, nil, clock.Now)

	m.add("alice", 10)
	m.save()
	if got := store.saved(); len(got) != 0 {
		t.Fatalf("saves after a failed save = %d, want 0", len(got))
	}

	store.mu.Lock()
	store.saveErr = nil
	store.mu.Unlock()
	m.save()
	saves := store.saved()
	if len(saves) != 1 {
		t.Fatalf("saves after the retry = %d, want 1", len(saves))
	}
	if got := saves[0].Users["alice"].BytesSent; got != 10 {
		t.Fatalf("saved alice bytes_sent = %d, want 10", got)
	}
}

// TestMeterSaveOutsideLock checks that Save may call back into the meter
// without deadlocking.
func TestMeterSaveOutsideLock(t *testing.T) {
	clock := &testClock{now: meterBase}
	store := &memoryUsageStore{}
	m := newMeter(store, nil, clock.Now)
	store.onSave = func() { _ = m.usage() }

	m.add("alice", 10)
	done := make(chan struct{})
	go func() {
		m.save()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("save did not return; the store was called under the meter's lock")
	}
	if got := store.calls(); got == 0 {
		t.Fatal("the store was never called")
	}
}

// TestMeterQuotaPeriod checks that quota counters restart at a new UTC month
// and when a loaded period start precedes the current month.
func TestMeterQuotaPeriod(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 1, 31, 23, 59, 0, 0, time.UTC)}
	m := newMeter(nil, nil, clock.Now)
	m.add("alice", 10)

	if got := m.usage().Users["alice"].QuotaPeriodStart; !got.Equal(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("quota_period_start = %v, want 2026-01-01T00:00:00Z", got)
	}

	clock.now = time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	m.add("alice", 5)
	usage := m.usage().Users["alice"]
	if got := usage.QuotaUsed; got != 5 {
		t.Fatalf("quota_used after the new month = %d, want 5", got)
	}
	if got := usage.QuotaPeriodStart; !got.Equal(clock.now) {
		t.Fatalf("quota_period_start after the new month = %v, want %v", got, clock.now)
	}

	clock.now = time.Date(2026, 3, 10, 12, 0, 0, 0, time.UTC)
	store := &memoryUsageStore{loadSnapshot: UsageSnapshot{Users: map[string]UserUsage{
		"bob": {QuotaPeriodStart: time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC), QuotaUsed: 50},
	}}}
	loaded := newMeter(store, nil, clock.Now)
	usage = loaded.usage().Users["bob"]
	if got := usage.QuotaUsed; got != 0 {
		t.Fatalf("loaded quota_used = %d, want 0", got)
	}
	if got := usage.QuotaPeriodStart; !got.Equal(time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("loaded quota_period_start = %v, want 2026-03-01T00:00:00Z", got)
	}
}

// TestMeterEmitUsage checks one usage line per active or holding user with the
// interval's deltas and totals, one relay line, and a fresh interval after.
func TestMeterEmitUsage(t *testing.T) {
	clock := &testClock{now: meterBase}
	sink := &recordingSink{}
	m := newMeter(nil, sink, clock.Now)

	m.active("alice")
	m.add("bob", 10)
	m.opened("bob", "carol")
	m.throttled("bob", time.Second)
	m.waiting(1)
	if got := m.throttledNow(); got != 1 {
		t.Fatalf("throttledNow = %d, want 1", got)
	}
	held := map[string]heldNow{
		"carol": {registrations: 2},
		"dave":  {},
	}

	m.emitUsage(held, 3)

	lines := make(map[string]UsageLine)
	var relay RelayUsageLine
	relaySeen := false
	for _, event := range sink.recorded() {
		switch line := event.(type) {
		case UsageLine:
			lines[line.User] = line
		case RelayUsageLine:
			relay = line
			relaySeen = true
		}
	}
	if !relaySeen {
		t.Fatal("no relay usage line")
	}
	if _, ok := lines["dave"]; ok {
		t.Fatal("dave holds nothing and was inactive but got a usage line")
	}
	alice, ok := lines["alice"]
	if !ok {
		t.Fatal("alice was marked active but got no usage line")
	}
	if alice.BytesSent != 0 || alice.BytesSentTotal != 0 {
		t.Fatalf("alice line = %+v, want zero bytes", alice)
	}
	bob, ok := lines["bob"]
	if !ok {
		t.Fatal("bob sent a byte but got no usage line")
	}
	if bob.BytesSent != 10 || bob.BytesSentTotal != 10 {
		t.Fatalf("bob line = %+v, want 10 sent and 10 total", bob)
	}
	if bob.RelayedConnectionsOpened != 1 || bob.Throttled != time.Second {
		t.Fatalf("bob line = %+v, want one opened and 1s throttled", bob)
	}
	if bob.QuotaUsed != nil {
		t.Fatalf("bob quota_used = %v, want nil without a quota", *bob.QuotaUsed)
	}
	carol, ok := lines["carol"]
	if !ok {
		t.Fatal("carol holds a registration but got no usage line")
	}
	if carol.Registrations != 2 {
		t.Fatalf("carol registrations = %d, want 2", carol.Registrations)
	}
	if carol.RelayedConnectionsOpened != 1 {
		t.Fatalf("carol relayed_connections_opened = %d, want 1", carol.RelayedConnectionsOpened)
	}
	if relay.BytesForwarded != 10 || relay.BytesForwardedTotal != 10 {
		t.Fatalf("relay line = %+v, want 10 forwarded", relay)
	}
	if relay.RelayedConnections != 3 || relay.RelayedConnectionsOpened != 1 || relay.ThrottledConnections != 1 {
		t.Fatalf("relay line = %+v, want 3 held, 1 opened, 1 throttled", relay)
	}

	sink.reset()
	m.emitUsage(map[string]heldNow{"carol": {registrations: 2}}, 0)
	for _, event := range sink.recorded() {
		switch line := event.(type) {
		case UsageLine:
			if line.User != "carol" {
				t.Fatalf("second interval emitted a line for %q, want only carol", line.User)
			}
			if line.BytesSent != 0 || line.RelayedConnectionsOpened != 0 || line.Throttled != 0 {
				t.Fatalf("carol second line = %+v, want zero deltas", line)
			}
		case RelayUsageLine:
			if line.BytesForwarded != 0 || line.RelayedConnectionsOpened != 0 {
				t.Fatalf("relay second line = %+v, want zero deltas", line)
			}
		}
	}

	clock.now = meterBase.Add(time.Hour)
	m.add("bob", 5)
	sink.reset()
	m.emitUsage(nil, 0)
	var bobLine UsageLine
	relaySeen = false
	for _, event := range sink.recorded() {
		switch line := event.(type) {
		case UsageLine:
			if line.User == "bob" {
				bobLine = line
			}
		case RelayUsageLine:
			relay = line
			relaySeen = true
		}
	}
	if !relaySeen {
		t.Fatal("no relay usage line in the third interval")
	}
	if bobLine.BytesSent != 5 || bobLine.BytesSentTotal != 15 {
		t.Fatalf("bob third line = %+v, want 5 in the interval and 15 in total", bobLine)
	}
	if relay.BytesForwarded != 5 || relay.BytesForwardedTotal != 15 {
		t.Fatalf("relay third line = %+v, want 5 in the interval and 15 in total", relay)
	}

	m.waiting(-1)
	if got := m.throttledNow(); got != 0 {
		t.Fatalf("throttledNow after the wait = %d, want 0", got)
	}
}

// TestMeterEmitUsageNil checks that an emission without a held map still
// writes the relay line and any active user's line.
func TestMeterEmitUsageNil(t *testing.T) {
	clock := &testClock{now: meterBase}
	sink := &recordingSink{}
	m := newMeter(nil, sink, clock.Now)
	m.active("alice")

	m.emitUsage(nil, 0)

	var sawUser, sawRelay bool
	for _, event := range sink.recorded() {
		switch event.(type) {
		case UsageLine:
			sawUser = true
		case RelayUsageLine:
			sawRelay = true
		}
	}
	if !sawUser || !sawRelay {
		t.Fatalf("usage lines: user=%v relay=%v, want both", sawUser, sawRelay)
	}
}

// TestMeterRetain checks that retain drops the rejected users' counters and
// that the next save writes the snapshot without them.
func TestMeterRetain(t *testing.T) {
	clock := &testClock{now: meterBase}
	store := &memoryUsageStore{}
	m := newMeter(store, nil, clock.Now)
	m.add("alice", 10)
	m.add("bob", 5)
	m.save()
	if got := store.saved(); len(got) != 1 {
		t.Fatalf("saves before retain = %d, want 1", len(got))
	}

	m.retain(func(user string) bool { return user == "alice" })

	usage := m.usage()
	if _, ok := usage.Users["bob"]; ok {
		t.Fatal("bob survived retain")
	}
	if got := usage.Users["alice"].BytesSent; got != 10 {
		t.Fatalf("alice bytes_sent = %d, want 10", got)
	}

	m.save()
	saves := store.saved()
	if len(saves) != 2 {
		t.Fatalf("saves after retain = %d, want 2", len(saves))
	}
	if _, ok := saves[1].Users["bob"]; ok {
		t.Fatal("bob was saved after retain")
	}
	if got := saves[1].Users["alice"].BytesSent; got != 10 {
		t.Fatalf("saved alice bytes_sent = %d, want 10", got)
	}
}

// TestMeterSaveConcurrent checks that saves run one at a time, so the snapshot
// taken after a later change is written after the one taken before it.
func TestMeterSaveConcurrent(t *testing.T) {
	clock := &testClock{now: meterBase}
	store := &memoryUsageStore{}
	firstEntered := make(chan struct{})
	secondEntered := make(chan struct{})
	releaseFirst := make(chan struct{})
	store.onSave = func() {
		switch store.calls() {
		case 1:
			close(firstEntered)
			<-releaseFirst
		case 2:
			close(secondEntered)
		}
	}
	m := newMeter(store, nil, clock.Now)
	m.add("alice", 1)

	firstDone := make(chan struct{})
	go func() {
		m.save()
		close(firstDone)
	}()
	select {
	case <-firstEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("the first save did not enter the store")
	}

	// The first Save is still in progress: no meter lock may be held across it,
	// so counting and reading the counters must not wait for it.
	counted := make(chan struct{})
	go func() {
		m.add("alice", 1)
		_ = m.usage()
		_ = m.throttledNow()
		close(counted)
	}()
	select {
	case <-counted:
	case <-time.After(5 * time.Second):
		t.Fatal("counting waited for the save in progress")
	}

	secondDone := make(chan struct{})
	go func() {
		m.save()
		close(secondDone)
	}()

	// While the first save holds the save in progress, the second may not
	// enter the store; an unserialized second save reaches it well within this
	// window.
	select {
	case <-secondEntered:
		close(releaseFirst)
		t.Fatal("the second save entered the store while the first was still saving")
	case <-time.After(500 * time.Millisecond):
	}
	close(releaseFirst)
	select {
	case <-firstDone:
	case <-time.After(5 * time.Second):
		t.Fatal("the first save did not return")
	}
	select {
	case <-secondDone:
	case <-time.After(5 * time.Second):
		t.Fatal("the second save did not return")
	}

	saves := store.saved()
	if len(saves) != 2 {
		t.Fatalf("saves = %d, want 2", len(saves))
	}
	if got := saves[len(saves)-1].Users["alice"].BytesSent; got != 2 {
		t.Fatalf("last saved alice bytes_sent = %d, want 2", got)
	}

	// A failed save leaves the change pending, so a save that waited for it
	// writes the count again, including a change made while the first was
	// failing.
	t.Run("first save fails", func(t *testing.T) {
		clock := &testClock{now: meterBase}
		store := &memoryUsageStore{saveErr: errors.New("disk full")}
		firstEntered := make(chan struct{})
		secondEntered := make(chan struct{})
		releaseFirst := make(chan struct{})
		store.onSave = func() {
			switch store.calls() {
			case 1:
				close(firstEntered)
				<-releaseFirst
			case 2:
				// The first Save failed; the retry that waited for it must
				// succeed.
				store.mu.Lock()
				store.saveErr = nil
				store.mu.Unlock()
				close(secondEntered)
			}
		}
		m := newMeter(store, nil, clock.Now)
		m.add("alice", 1)

		firstDone := make(chan struct{})
		go func() {
			m.save()
			close(firstDone)
		}()
		select {
		case <-firstEntered:
		case <-time.After(5 * time.Second):
			t.Fatal("the first save did not enter the store")
		}

		m.add("alice", 1)

		secondDone := make(chan struct{})
		go func() {
			m.save()
			close(secondDone)
		}()
		select {
		case <-secondEntered:
			t.Fatal("the second save entered the store while the first was still saving")
		case <-time.After(500 * time.Millisecond):
		}

		close(releaseFirst)
		select {
		case <-firstDone:
		case <-time.After(5 * time.Second):
			t.Fatal("the first save did not return")
		}
		select {
		case <-secondDone:
		case <-time.After(5 * time.Second):
			t.Fatal("the second save did not return")
		}

		saves := store.saved()
		if len(saves) != 1 {
			t.Fatalf("successful saves = %d, want 1", len(saves))
		}
		if got := saves[0].Users["alice"].BytesSent; got != 2 {
			t.Fatalf("saved alice bytes_sent = %d, want 2", got)
		}
	})

	// A change made after a save has started waiting for another is included
	// in the snapshot that save writes.
	t.Run("add while the second save waits", func(t *testing.T) {
		clock := &testClock{now: meterBase}
		store := &memoryUsageStore{}
		firstEntered := make(chan struct{})
		secondEntered := make(chan struct{})
		releaseFirst := make(chan struct{})
		store.onSave = func() {
			switch store.calls() {
			case 1:
				close(firstEntered)
				<-releaseFirst
			case 2:
				close(secondEntered)
			}
		}
		m := newMeter(store, nil, clock.Now)
		m.add("alice", 1)

		firstDone := make(chan struct{})
		go func() {
			m.save()
			close(firstDone)
		}()
		select {
		case <-firstEntered:
		case <-time.After(5 * time.Second):
			t.Fatal("the first save did not enter the store")
		}

		m.add("alice", 1)

		secondDone := make(chan struct{})
		go func() {
			m.save()
			close(secondDone)
		}()
		select {
		case <-secondEntered:
			t.Fatal("the second save entered the store while the first was still saving")
		case <-time.After(500 * time.Millisecond):
		}

		// The second save waits for the first to finish; a change made now
		// must appear in the snapshot it writes once it wakes.
		m.add("alice", 1)

		close(releaseFirst)
		select {
		case <-firstDone:
		case <-time.After(5 * time.Second):
			t.Fatal("the first save did not return")
		}
		select {
		case <-secondDone:
		case <-time.After(5 * time.Second):
			t.Fatal("the second save did not return")
		}

		saves := store.saved()
		if len(saves) != 2 {
			t.Fatalf("saves = %d, want 2", len(saves))
		}
		if got := saves[0].Users["alice"].BytesSent; got != 1 {
			t.Fatalf("first saved alice bytes_sent = %d, want 1", got)
		}
		if got := saves[len(saves)-1].Users["alice"].BytesSent; got != 3 {
			t.Fatalf("last saved alice bytes_sent = %d, want 3", got)
		}
	})
}

// TestMeterActiveNotPersisted checks that marking a user active reports it
// without creating a persisted entry before its first count.
func TestMeterActiveNotPersisted(t *testing.T) {
	clock := &testClock{now: meterBase}
	store := &memoryUsageStore{}
	sink := &recordingSink{}
	m := newMeter(store, sink, clock.Now)

	m.active("alice")
	if _, ok := m.usage().Users["alice"]; ok {
		t.Fatal("active created a persisted entry for a user that sent nothing")
	}
	m.emitUsage(nil, 0)
	var sawLine bool
	for _, event := range sink.recorded() {
		if line, ok := event.(UsageLine); ok && line.User == "alice" {
			sawLine = true
		}
	}
	if !sawLine {
		t.Fatal("the active user got no usage line")
	}
	if _, ok := m.usage().Users["alice"]; ok {
		t.Fatal("the emission persisted the active user")
	}
	m.save()
	if got := store.calls(); got != 0 {
		t.Fatalf("save calls = %d after only active marks, want 0", got)
	}
}

// TestMeterRetainStopsCounting checks that a retained-away user is not
// recreated by a direction still charging it, until it is opened again.
func TestMeterRetainStopsCounting(t *testing.T) {
	clock := &testClock{now: meterBase}
	m := newMeter(nil, nil, clock.Now)

	m.add("alice", 10)
	m.retain(func(user string) bool { return user != "alice" })
	m.add("alice", 5)
	m.throttled("alice", time.Second)
	if _, ok := m.usage().Users["alice"]; ok {
		t.Fatal("alice reappeared after retain through add or throttled")
	}

	m.opened("alice", "bob")
	alice, ok := m.usage().Users["alice"]
	if !ok {
		t.Fatal("alice did not reappear after opening a relayed connection")
	}
	if alice.BytesSent != 0 {
		t.Fatalf("alice bytes_sent = %d after retain, want 0", alice.BytesSent)
	}
	if alice.RelayedConnectionsOpened != 1 {
		t.Fatalf("alice relayed_connections_opened = %d, want 1", alice.RelayedConnectionsOpened)
	}
}

// TestMeterRetainBoundsGone checks that a source reload drops the removal marks
// of earlier reloads: a user removed by a reload is charged again once the next
// reload has run, so the table keeps only the latest reload's removals.
func TestMeterRetainBoundsGone(t *testing.T) {
	clock := &testClock{now: meterBase}
	m := newMeter(nil, nil, clock.Now)

	m.add("alice", 10)
	m.retain(func(user string) bool { return user != "alice" })
	m.add("alice", 5)
	if _, ok := m.usage().Users["alice"]; ok {
		t.Fatal("alice reappeared under the removal mark of the first reload")
	}

	m.retain(func(string) bool { return false })
	m.add("alice", 5)
	alice, ok := m.usage().Users["alice"]
	if !ok {
		t.Fatal("alice stayed removed after the next reload dropped the earlier mark")
	}
	if alice.BytesSent != 5 {
		t.Fatalf("alice bytes_sent = %d after the next reload, want 5", alice.BytesSent)
	}
}

// TestMeterWarningNotCleared checks that a load warning stays after usage
// emissions and is raised once.
func TestMeterWarningNotCleared(t *testing.T) {
	clock := &testClock{now: meterBase}
	store := &memoryUsageStore{loadErr: errors.New("boom")}
	sink := &recordingSink{}
	m := newMeter(store, sink, clock.Now)

	m.emitUsage(nil, 0)
	m.emitUsage(nil, 0)

	code, _ := m.loadWarning()
	if code != "usage_reset" {
		t.Fatalf("warning code = %q, want usage_reset", code)
	}
	raised := 0
	for _, event := range sink.recorded() {
		switch event := event.(type) {
		case WarningRaised:
			raised++
		case WarningCleared:
			t.Fatalf("warning cleared: %v", event)
		}
	}
	if raised != 1 {
		t.Fatalf("WarningRaised events = %d, want 1", raised)
	}
}

// TestMeterSinkOutsideLock checks that an event sink may read the meter from
// Event without deadlocking.
func TestMeterSinkOutsideLock(t *testing.T) {
	clock := &testClock{now: meterBase}
	sink := &recordingSink{}
	m := newMeter(nil, sink, clock.Now)
	m.active("alice")
	sink.onEvent = func() { _ = m.usage() }

	done := make(chan struct{})
	go func() {
		m.emitUsage(nil, 0)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("emitUsage did not return; the sink was called under the meter's lock")
	}
	lines := 0
	for _, event := range sink.recorded() {
		switch event.(type) {
		case UsageLine, RelayUsageLine:
			lines++
		}
	}
	if lines == 0 {
		t.Fatal("the sink received no usage line")
	}
}

// TestMeterConcurrentAdd checks that concurrent adds lose no count.
func TestMeterConcurrentAdd(t *testing.T) {
	clock := &testClock{now: meterBase}
	m := newMeter(nil, nil, clock.Now)

	const workers, adds = 8, 1000
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range adds {
				m.add("alice", 1)
			}
		}()
	}
	wg.Wait()

	usage := m.usage()
	want := int64(workers * adds)
	if got := usage.Users["alice"].BytesSent; got != want {
		t.Fatalf("alice bytes_sent = %d, want %d", got, want)
	}
	if got := usage.Relay.BytesForwarded; got != want {
		t.Fatalf("relay bytes_forwarded = %d, want %d", got, want)
	}
}
