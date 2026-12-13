package broker

import (
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
)

// useFileSecurity wraps tb's configuration so the Broker counts file events,
// and returns the state Status and ReportFileEvent share.
func (tb *testBroker) useFileSecurity() *fileSecurityState {
	state := newFileSecurityState(tb.clock.Now)
	tb.b.deps.Config = countingConfigSource{ConfigSource: tb.cfg, state: state}
	return state
}

// auditEventsOf returns the audit events the fake configuration recorded.
func auditEventsOf(cfg *fakeConfig) []config.Event {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	return append([]config.Event(nil), cfg.audits...)
}

func fileEvent(account string, target *config.TargetRef) config.Event {
	return config.Event{Event: config.EventFileTransferRefused, Account: account, Target: target}
}

// TestFileSecurityCounterChargesAccounts checks that an event is charged to its
// account or its target's, and that an event naming neither counts only toward
// the total.
func TestFileSecurityCounterChargesAccounts(t *testing.T) {
	now := time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)
	counter := newFileSecurityCounter(func() time.Time { return now })

	counter.record(fileEvent("alice", nil))
	counter.record(fileEvent("", &config.TargetRef{Address: "a", Account: "bob"}))
	counter.record(fileEvent("", nil))

	if got, _ := counter.count(true, ""); got != 3 {
		t.Errorf("all accounts = %d, want 3", got)
	}
	if got, _ := counter.count(false, "alice"); got != 1 {
		t.Errorf("alice = %d, want 1", got)
	}
	if got, _ := counter.count(false, "bob"); got != 1 {
		t.Errorf("bob = %d, want 1 (charged through the target)", got)
	}
	if got, _ := counter.count(false, "carol"); got != 0 {
		t.Errorf("carol = %d, want 0", got)
	}
}

// TestFileSecurityCounterCountsEachEvent checks that each recorded event counts
// once, whether or not config merges it into one audit record.
func TestFileSecurityCounterCountsEachEvent(t *testing.T) {
	now := time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)
	counter := newFileSecurityCounter(func() time.Time { return now })
	for i := 0; i < 30; i++ {
		counter.record(config.Event{Event: config.EventFileWriteRefused, Account: "alice", Detail: "/a"})
	}
	if got, _ := counter.count(false, "alice"); got != 30 {
		t.Errorf("count = %d, want 30", got)
	}
}

// windowSince returns the start of the earliest minute the window keeps at now.
func windowSince(now time.Time) time.Time {
	nowMinute := now.Unix() / 60
	return time.Unix((nowMinute-int64(fileSecuritySlots)+1)*60, 0).UTC()
}

// validSlots returns the valid slots and whether one holds minute.
func validSlots(counter *fileSecurityCounter, minute int64) (valid int, holds bool) {
	counter.mu.Lock()
	defer counter.mu.Unlock()
	for i := range counter.slots {
		slot := &counter.slots[i]
		if !slot.valid {
			continue
		}
		valid++
		if slot.minute == minute {
			holds = true
		}
	}
	return valid, holds
}

// TestFileSecurityCounterDropsEventsOlderThanADay checks the 24-hour window and
// the since value: the Broker's start within the first day, the start of the
// earliest minute kept afterwards.
func TestFileSecurityCounterDropsEventsOlderThanADay(t *testing.T) {
	start := time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)
	now := start
	counter := newFileSecurityCounter(func() time.Time { return now })
	counter.record(fileEvent("alice", nil))

	if got, since := counter.count(true, ""); got != 1 || !since.Equal(start) {
		t.Fatalf("within the first day: count %d since %v, want 1 since the start", got, since)
	}

	now = start.Add(25 * time.Hour)
	count, since := counter.count(true, "")
	if count != 0 {
		t.Errorf("count after 25 hours = %d, want 0", count)
	}
	if want := windowSince(now); !since.Equal(want) {
		t.Errorf("since after 25 hours = %v, want the earliest kept minute %v", since, want)
	}

	counter.record(fileEvent("alice", nil))
	if got, _ := counter.count(true, ""); got != 1 {
		t.Errorf("count after a new event = %d, want 1", got)
	}
}

// TestFileSecurityCounterKeepsWindowBuckets checks that a minute inside the
// window survives while the one at the start of the window does not: an event
// at t0+23h still counts at t0+25h.
func TestFileSecurityCounterKeepsWindowBuckets(t *testing.T) {
	start := time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)
	now := start
	counter := newFileSecurityCounter(func() time.Time { return now })
	counter.record(fileEvent("alice", nil))

	now = start.Add(23 * time.Hour)
	counter.record(fileEvent("alice", nil))

	now = start.Add(25 * time.Hour)
	if got, _ := counter.count(true, ""); got != 1 {
		t.Errorf("count at t0+25h = %d, want 1 (the t0+23h event)", got)
	}
}

// TestFileSecurityCounterPrunesWithoutCount checks that recording alone drops
// the bucket of an event 48 hours before, without any Status call.
func TestFileSecurityCounterPrunesWithoutCount(t *testing.T) {
	start := time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)
	now := start
	counter := newFileSecurityCounter(func() time.Time { return now })
	counter.record(fileEvent("alice", nil))
	firstMinute := start.Unix() / 60

	now = start.Add(48 * time.Hour)
	counter.record(fileEvent("alice", nil))

	valid, held := validSlots(counter, firstMinute)
	if held {
		t.Error("the 48-hour-old bucket is still held without a Status call")
	}
	if valid != 1 {
		t.Errorf("valid buckets without a Status call = %d, want 1", valid)
	}
}

// TestFileSecurityCounterBurstIsBounded checks that a large burst at one minute
// opens one bucket, not one per event, whatever the event rate.
func TestFileSecurityCounterBurstIsBounded(t *testing.T) {
	now := time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)
	counter := newFileSecurityCounter(func() time.Time { return now })
	accounts := []string{"alice", "bob", "carol"}
	for i := 0; i < 100000; i++ {
		counter.record(fileEvent(accounts[i%len(accounts)], nil))
	}

	counter.mu.Lock()
	bucket := &counter.slots[fileSecuritySlot(now.Unix()/60)]
	valid, accountsHeld := 0, len(bucket.accounts)
	for i := range counter.slots {
		if counter.slots[i].valid {
			valid++
		}
	}
	counter.mu.Unlock()
	if valid != 1 {
		t.Errorf("valid buckets after a burst = %d, want 1", valid)
	}
	if accountsHeld != len(accounts) {
		t.Errorf("the burst's minute holds %d accounts, want %d", accountsHeld, len(accounts))
	}
	if got, _ := counter.count(true, ""); got != 100000 {
		t.Errorf("count = %d, want 100000", got)
	}
}

// TestFileSecurityCounterForwardClockJump checks that a jump of years forward
// counts only the new event and reuses one slot, not one per skipped minute.
func TestFileSecurityCounterForwardClockJump(t *testing.T) {
	start := time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)
	now := start
	counter := newFileSecurityCounter(func() time.Time { return now })
	counter.record(fileEvent("alice", nil))

	now = start.AddDate(10, 0, 0)
	counter.record(fileEvent("bob", nil))

	if got, _ := counter.count(false, "alice"); got != 0 {
		t.Errorf("alice after a ten-year jump = %d, want 0", got)
	}
	if got, _ := counter.count(false, "bob"); got != 1 {
		t.Errorf("bob after a ten-year jump = %d, want 1", got)
	}
}

// TestFileSecurityCounterBackwardClockJump checks that a jump of more than a
// day backward counts only the new event and leaves the future bucket out
// rather than keeping it forever.
func TestFileSecurityCounterBackwardClockJump(t *testing.T) {
	start := time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)
	now := start
	counter := newFileSecurityCounter(func() time.Time { return now })
	counter.record(fileEvent("alice", nil))

	now = start.Add(-25 * time.Hour)
	counter.record(fileEvent("bob", nil))

	if got, _ := counter.count(false, "alice"); got != 0 {
		t.Errorf("the future event after a backward jump = %d, want 0", got)
	}
	if got, _ := counter.count(false, "bob"); got != 1 {
		t.Errorf("bob after a backward jump = %d, want 1", got)
	}
	if got, _ := counter.count(true, ""); got != 1 {
		t.Errorf("total after a backward jump = %d, want 1", got)
	}
}

// TestFileSecurityCounterIgnoresOtherEvents checks that a non-file event is not
// counted.
func TestFileSecurityCounterIgnoresOtherEvents(t *testing.T) {
	now := time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)
	counter := newFileSecurityCounter(func() time.Time { return now })
	counter.record(config.Event{Event: config.EventLinkUp})
	if got, _ := counter.count(true, ""); got != 0 {
		t.Errorf("count = %d, want 0", got)
	}
}

// TestFileReportLimiterBurstAndRefill checks the burst of ten reports, one
// regained every ten seconds, and that connections do not share a bucket.
func TestFileReportLimiterBurstAndRefill(t *testing.T) {
	now := time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)
	limiter := newFileReportLimiter(func() time.Time { return now })
	conn := &callerAuthInfo{}
	other := &callerAuthInfo{}

	for i := 0; i < 10; i++ {
		if !limiter.take(conn) {
			t.Fatalf("report %d refused within the burst", i+1)
		}
	}
	if limiter.take(conn) {
		t.Fatal("an eleventh report was accepted at once")
	}
	if !limiter.take(other) {
		t.Fatal("another connection's first report was refused")
	}

	now = now.Add(10 * time.Second)
	if !limiter.take(conn) {
		t.Fatal("the report after one refill was refused")
	}
	if limiter.take(conn) {
		t.Fatal("two reports were accepted after one refill")
	}
}

// TestFileReportLimiterBucketCap checks that the map holds at most 4096
// connections and that a new connection evicts an old bucket.
func TestFileReportLimiterBucketCap(t *testing.T) {
	now := time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)
	limiter := newFileReportLimiter(func() time.Time { return now })
	conns := make([]*callerAuthInfo, 4096)
	for i := range conns {
		conns[i] = &callerAuthInfo{}
		now = now.Add(time.Second)
		if !limiter.take(conns[i]) {
			t.Fatalf("connection %d's first report was refused", i)
		}
	}
	fresh := &callerAuthInfo{}
	if !limiter.take(fresh) {
		t.Fatal("a fresh connection's first report was refused at the cap")
	}

	limiter.mu.Lock()
	size := len(limiter.buckets)
	_, freshHeld := limiter.buckets[fresh]
	_, oldestHeld := limiter.buckets[conns[0]]
	_, newestHeld := limiter.buckets[conns[len(conns)-1]]
	limiter.mu.Unlock()
	if size != 4096 {
		t.Errorf("bucket count = %d, want 4096", size)
	}
	if !freshHeld {
		t.Error("the fresh connection's bucket was not stored")
	}
	if oldestHeld {
		t.Error("the oldest connection's bucket was not evicted")
	}
	if !newestHeld {
		t.Error("the newest connection's bucket was evicted before the oldest")
	}
}

// TestFileReportLimiterNilConnection checks that a context without a caller
// still yields a bounded bucket rather than a panic.
func TestFileReportLimiterNilConnection(t *testing.T) {
	now := time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)
	state := newFileSecurityState(func() time.Time { return now })
	for i := 0; i < fileReportBurst; i++ {
		if !state.takeReport(nil) {
			t.Fatalf("report %d refused", i+1)
		}
	}
	if state.takeReport(nil) {
		t.Fatal("an eleventh report was accepted")
	}
}
