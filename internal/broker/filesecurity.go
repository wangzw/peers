package broker

import (
	"sync"
	"time"

	"github.com/wangzw/peers/internal/config"
)

// fileSecurityWindow is the period the status count covers.
const fileSecurityWindow = 24 * time.Hour

// fileSecuritySlots is the number of minutes in the window, the number of ring
// slots the count keeps, one per minute and account.
const fileSecuritySlots = int(fileSecurityWindow / time.Minute)

// fileReportBurst is how many file event reports one local connection may make
// at once, and fileReportRefill how long one is regained.
const (
	fileReportBurst  = 10
	fileReportRefill = 10 * time.Second
)

// fileSecurityMinute is one minute's counted events: the total that also holds
// events naming no local agent, and the per-account counts.
type fileSecurityMinute struct {
	valid    bool
	minute   int64
	total    uint64
	accounts map[string]uint64
}

// fileSecurityCounter counts the file security events of the last 24 hours in
// memory, as a fixed ring of one bucket per minute and account. It is not
// persisted and starts empty when the Broker starts. A bucket is reused when
// its minute comes round again 24 hours later, so the memory is bounded by the
// window and the accounts whatever the event rate and however the clock jumps.
type fileSecurityCounter struct {
	mu    sync.Mutex
	now   func() time.Time
	start time.Time
	slots [fileSecuritySlots]fileSecurityMinute
}

func newFileSecurityCounter(now func() time.Time) *fileSecurityCounter {
	if now == nil {
		now = time.Now
	}
	return &fileSecurityCounter{now: now, start: now()}
}

// fileSecuritySlot returns the ring slot of a minute.
func fileSecuritySlot(minute int64) int {
	index := int(minute % int64(fileSecuritySlots))
	if index < 0 {
		index += fileSecuritySlots
	}
	return index
}

// record counts one file event, charged to the account in its account member
// or, for an event a peer triggered, to its target's account. An event that
// names neither counts only toward the total. A non-file event is ignored.
func (c *fileSecurityCounter) record(e config.Event) {
	if !isFileSecurityEvent(e.Event) {
		return
	}
	account := e.Account
	if account == "" && e.Target != nil {
		account = e.Target.Account
	}
	minute := c.now().Unix() / 60

	c.mu.Lock()
	slot := &c.slots[fileSecuritySlot(minute)]
	if !slot.valid || slot.minute != minute {
		slot.valid = true
		slot.minute = minute
		slot.total = 0
		for key := range slot.accounts {
			delete(slot.accounts, key)
		}
		if slot.accounts == nil {
			slot.accounts = make(map[string]uint64)
		}
	}
	slot.total++
	if account != "" {
		slot.accounts[account]++
	}
	c.mu.Unlock()
}

// count returns how many events happened in the window, and the start of the
// earliest minute the window keeps, or the Broker's start when that is later.
// allAccounts counts every account's events; otherwise it counts account's
// only. It sums only the slots inside the window and leaves the others for the
// ring to reuse.
func (c *fileSecurityCounter) count(allAccounts bool, account string) (uint64, time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()

	nowMinute := c.now().Unix() / 60
	oldest := nowMinute - int64(fileSecuritySlots) + 1

	var total, mine uint64
	for i := range c.slots {
		slot := &c.slots[i]
		if !slot.valid || slot.minute < oldest || slot.minute > nowMinute {
			continue
		}
		total += slot.total
		if account != "" {
			mine += slot.accounts[account]
		}
	}

	since := c.start
	if windowStart := time.Unix(oldest*60, 0).UTC(); windowStart.After(since) {
		since = windowStart
	}
	if allAccounts {
		return total, since
	}
	return mine, since
}

// isFileSecurityEvent reports whether kind is one of the file security events.
func isFileSecurityEvent(kind config.EventKind) bool {
	switch kind {
	case config.EventFileTokenRejected, config.EventFileContentMismatch,
		config.EventFileSendRefused, config.EventFileWriteRefused,
		config.EventFileTransferRefused:
		return true
	}
	return false
}

// fileReportBucket is one connection's remaining file event reports and when
// they were last refilled.
type fileReportBucket struct {
	tokens float64
	last   time.Time
}

// maxFileReportBuckets bounds the per-connection buckets; when it is reached
// the least recently refilled bucket is dropped.
const maxFileReportBuckets = 4096

// fileReportLimiter limits file event reports per local connection.
type fileReportLimiter struct {
	mu      sync.Mutex
	now     func() time.Time
	buckets map[*callerAuthInfo]fileReportBucket
}

func newFileReportLimiter(now func() time.Time) *fileReportLimiter {
	if now == nil {
		now = time.Now
	}
	return &fileReportLimiter{now: now, buckets: make(map[*callerAuthInfo]fileReportBucket)}
}

// take charges one report to conn's bucket and reports whether it may be made.
func (l *fileReportLimiter) take(conn *callerAuthInfo) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	now := l.now()
	b, held := l.buckets[conn]
	if !held {
		b = fileReportBucket{tokens: fileReportBurst, last: now}
	}
	if elapsed := now.Sub(b.last); elapsed > 0 {
		b.tokens += elapsed.Seconds() / fileReportRefill.Seconds()
		if b.tokens > fileReportBurst {
			b.tokens = fileReportBurst
		}
		b.last = now
	}
	if b.tokens < 1 {
		l.storeLocked(conn, b)
		return false
	}
	b.tokens--
	l.storeLocked(conn, b)
	return true
}

// storeLocked drops a full bucket, which needs no memory, and evicts the least
// recently refilled bucket when the map is full.
func (l *fileReportLimiter) storeLocked(conn *callerAuthInfo, b fileReportBucket) {
	if b.tokens >= fileReportBurst {
		delete(l.buckets, conn)
		return
	}
	if _, held := l.buckets[conn]; !held && len(l.buckets) >= maxFileReportBuckets {
		var oldest *callerAuthInfo
		var oldestAt time.Time
		for key, other := range l.buckets {
			if oldest == nil || other.last.Before(oldestAt) {
				oldest, oldestAt = key, other.last
			}
		}
		if oldest != nil {
			delete(l.buckets, oldest)
		}
	}
	l.buckets[conn] = b
}

// fileSecurityState carries the in-memory file security count and the per
// connection report limit. The Broker's counting ConfigSource holds it, so
// every file event the Broker audits is counted.
type fileSecurityState struct {
	counter *fileSecurityCounter
	reports *fileReportLimiter
}

func newFileSecurityState(now func() time.Time) *fileSecurityState {
	return &fileSecurityState{
		counter: newFileSecurityCounter(now),
		reports: newFileReportLimiter(now),
	}
}

func (s *fileSecurityState) record(e config.Event) { s.counter.record(e) }

func (s *fileSecurityState) takeReport(conn *callerAuthInfo) bool {
	return s.reports.take(conn)
}
