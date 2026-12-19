package broker

import (
	"testing"
	"time"
)

func testSessionKey(pid uint32, startedAtMs int64, sessionID string) sessionKey {
	return sessionKey{pid: pid, startedAtMs: startedAtMs, sessionID: sessionID}
}

func testSessionAgent(name string, uid uint32) *agent {
	return &agent{name: name, caller: Caller{UID: uid}, public: make(map[string]string)}
}

// TestSessionLookupRule1ContinuedFrom checks that rule 1 copies from the most
// recently updated entry of the continued session, breaking ties by seq, and
// stays within the reporting uid.
func TestSessionLookupRule1ContinuedFrom(t *testing.T) {
	tbl := newSessionTable()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	older := testSessionKey(10, 100, "S1")
	olderEntry := tbl.newLiveLocked(7, older, testSessionAgent("a", 7), nil, base.Add(time.Minute))
	tbl.endLocked(olderEntry, nil, base.Add(2*time.Minute))

	newer := testSessionKey(20, 200, "S1")
	newerEntry := tbl.newLiveLocked(7, newer, testSessionAgent("b", 7), nil, base.Add(2*time.Minute))

	if got := tbl.sourceLocked(7, testSessionKey(30, 300, "S2"), "S1", base.Add(3*time.Minute)); got != newerEntry {
		t.Fatalf("source = %v, want the most recently updated entry %v", got, newerEntry)
	}
	if got := tbl.sourceLocked(7, testSessionKey(30, 300, "S2"), "S1", base.Add(3*time.Minute)); got == olderEntry {
		t.Fatal("source chose the older entry")
	}

	otherUID := testSessionKey(40, 400, "S1")
	tbl.newLiveLocked(8, otherUID, testSessionAgent("other", 8), nil, base.Add(time.Hour))
	if got := tbl.sourceLocked(7, testSessionKey(30, 300, "S2"), "S1", base.Add(3*time.Minute)); got != newerEntry {
		t.Fatalf("source = %v, want %v without reaching another uid", got, newerEntry)
	}

	tieFirst := testSessionKey(50, 500, "S1")
	tbl.newLiveLocked(7, tieFirst, testSessionAgent("tie-first", 7), nil, base.Add(2*time.Hour))
	tieSecond := testSessionKey(60, 600, "S1")
	tieSecondEntry := tbl.newLiveLocked(7, tieSecond, testSessionAgent("tie-second", 7), nil, base.Add(2*time.Hour))
	if got := tbl.sourceLocked(7, testSessionKey(30, 300, "S2"), "S1", base.Add(3*time.Minute)); got != tieSecondEntry {
		t.Fatalf("source = %v, want the higher-seq entry of equal updatedAt %v", got, tieSecondEntry)
	}

	// The earlier-created entry has the later updatedAt, so updatedAt, not seq,
	// chooses the source.
	earlierCreated := testSessionKey(70, 700, "S3")
	earlierCreatedEntry := tbl.newLiveLocked(7, earlierCreated, testSessionAgent("earlier-created", 7), nil, base.Add(4*time.Hour))
	laterCreated := testSessionKey(71, 710, "S3")
	tbl.newLiveLocked(7, laterCreated, testSessionAgent("later-created", 7), nil, base.Add(3*time.Hour))
	if got := tbl.sourceLocked(7, testSessionKey(72, 720, "S4"), "S3", base.Add(5*time.Hour)); got != earlierCreatedEntry {
		t.Fatalf("source = %v, want the most recently updated earlier-created entry %v", got, earlierCreatedEntry)
	}
}

// TestSessionLookupRule1OwnSessionID checks that rule 1 with no continued
// session copies from another process with the key's session id, choosing the
// most recently updated entry.
func TestSessionLookupRule1OwnSessionID(t *testing.T) {
	tbl := newSessionTable()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	live := testSessionKey(10, 100, "S")
	liveEntry := tbl.newLiveLocked(7, live, testSessionAgent("live", 7), nil, base.Add(time.Minute))

	if got := tbl.sourceLocked(7, testSessionKey(20, 200, "S"), "", base.Add(2*time.Minute)); got != liveEntry {
		t.Fatalf("source = %v, want the live entry of another process %v", got, liveEntry)
	}
	if got := tbl.sourceLocked(7, testSessionKey(10, 101, "S"), "", base.Add(2*time.Minute)); got != liveEntry {
		t.Fatalf("source = %v with another startedAt = want %v", got, liveEntry)
	}
	if got := tbl.sourceLocked(7, live, "", base.Add(2*time.Minute)); got != nil {
		t.Fatalf("source = %v for the same process's live key, want no other-process entry", got)
	}
	if got := tbl.sourceLocked(8, testSessionKey(20, 200, "S"), "", base.Add(2*time.Minute)); got != nil {
		t.Fatalf("source = %v from another uid, want nil", got)
	}

	tieKey := testSessionKey(30, 300, "S")
	tieEntry := tbl.newLiveLocked(7, tieKey, testSessionAgent("tie", 7), nil, base.Add(time.Minute))
	if got := tbl.sourceLocked(7, testSessionKey(40, 400, "S"), "", base.Add(2*time.Minute)); got != tieEntry {
		t.Fatalf("source = %v, want the higher-seq entry of equal updatedAt %v", got, tieEntry)
	}

	// The earlier-created entry has the later updatedAt, so updatedAt, not seq,
	// chooses the source.
	earlierCreated := testSessionKey(50, 500, "S3")
	earlierCreatedEntry := tbl.newLiveLocked(7, earlierCreated, testSessionAgent("own-earlier", 7), nil, base.Add(4*time.Hour))
	laterCreated := testSessionKey(51, 510, "S3")
	tbl.newLiveLocked(7, laterCreated, testSessionAgent("own-later", 7), nil, base.Add(3*time.Hour))
	if got := tbl.sourceLocked(7, testSessionKey(52, 520, "S3"), "", base.Add(5*time.Hour)); got != earlierCreatedEntry {
		t.Fatalf("source = %v, want the most recently updated earlier-created entry %v", got, earlierCreatedEntry)
	}
}

// TestSessionLookupUnknownContinuedFromChecksRule2Only checks that an unknown
// continued_from does not fall back to the key's own session id.
func TestSessionLookupUnknownContinuedFromChecksRule2Only(t *testing.T) {
	tbl := newSessionTable()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	ownID := testSessionKey(10, 100, "Snew")
	tbl.newLiveLocked(7, ownID, testSessionAgent("other-process", 7), nil, base.Add(time.Hour))

	oldKey := testSessionKey(20, 200, "Sold")
	oldEntry := tbl.newLiveLocked(7, oldKey, testSessionAgent("same-process", 7), nil, base.Add(time.Minute))
	tbl.endLocked(oldEntry, nil, base.Add(2*time.Minute))

	report := testSessionKey(20, 200, "Snew")
	if got := tbl.sourceLocked(7, report, "missing", base.Add(3*time.Minute)); got != oldEntry {
		t.Fatalf("source = %v, want rule 2 entry %v", got, oldEntry)
	}

	noProcessEntry := testSessionKey(30, 300, "Snew")
	if got := tbl.sourceLocked(7, noProcessEntry, "missing", base.Add(3*time.Minute)); got != nil {
		t.Fatalf("source = %v, want nil because continued_from is unknown and rule 2 finds nothing", got)
	}
}

// TestSessionLookupRule2SameProcessEndedLast checks that rule 2 takes the entry
// that ended last for the key's pid and startedAt, ignores live entries and
// entries of another startedAt, and ignores expired entries.
func TestSessionLookupRule2SameProcessEndedLast(t *testing.T) {
	tbl := newSessionTable()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	moreRecentUpdated := testSessionKey(10, 100, "S1")
	moreRecentEntry := tbl.newLiveLocked(7, moreRecentUpdated, testSessionAgent("first", 7), nil, base.Add(10*time.Minute))
	tbl.endLocked(moreRecentEntry, nil, base.Add(11*time.Minute))

	endedLater := testSessionKey(10, 100, "S2")
	endedLaterEntry := tbl.newLiveLocked(7, endedLater, testSessionAgent("second", 7), nil, base.Add(1*time.Minute))
	tbl.endLocked(endedLaterEntry, nil, base.Add(12*time.Minute))

	liveEntry := tbl.newLiveLocked(7, testSessionKey(10, 100, "S3"), testSessionAgent("live", 7), nil, base.Add(20*time.Minute))
	_ = liveEntry

	report := testSessionKey(10, 100, "S4")
	if got := tbl.sourceLocked(7, report, "", base.Add(13*time.Minute)); got != endedLaterEntry {
		t.Fatalf("source = %v, want the entry that ended last %v", got, endedLaterEntry)
	}

	if got := tbl.sourceLocked(7, testSessionKey(10, 101, "S4"), "", base.Add(13*time.Minute)); got != nil {
		t.Fatalf("source = %v for another startedAt, want nil", got)
	}
	if got := tbl.sourceLocked(7, testSessionKey(11, 100, "S4"), "", base.Add(13*time.Minute)); got != nil {
		t.Fatalf("source = %v for another pid, want nil", got)
	}

	onlyLive := newSessionTable()
	onlyLive.newLiveLocked(7, testSessionKey(10, 100, "L1"), testSessionAgent("live", 7), nil, base)
	if got := onlyLive.sourceLocked(7, testSessionKey(10, 100, "L2"), "", base); got != nil {
		t.Fatalf("source = %v from a live entry, want nil", got)
	}

	expiredAt := endedLaterEntry.endedAt.Add(sessionEntryLifetime)
	if got := tbl.sourceLocked(7, report, "", expiredAt.Add(-time.Second)); got != endedLaterEntry {
		t.Fatalf("source one second before expiry = %v, want %v", got, endedLaterEntry)
	}
	if got := tbl.sourceLocked(7, report, "", expiredAt); got != nil {
		t.Fatalf("source at expiry = %v, want nil", got)
	}
}

// TestSessionLookupRule2OrdersByEndSeq checks that rule 2 chooses the entry
// that ended last by endSeq, not the highest seq and not the latest endedAt,
// including when endedAt values are equal.
func TestSessionLookupRule2OrdersByEndSeq(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	t.Run("seq order reversed by revive", func(t *testing.T) {
		tbl := newSessionTable()
		firstKey := testSessionKey(10, 100, "S1")
		first := tbl.newLiveLocked(7, firstKey, testSessionAgent("first", 7), nil, base)
		secondKey := testSessionKey(10, 100, "S2")
		second := tbl.newLiveLocked(7, secondKey, testSessionAgent("second", 7), nil, base)
		// End first, end second, then revive and end first again. Both endedAt
		// values are equal, so only endSeq orders them.
		tbl.endLocked(first, nil, base)
		tbl.endLocked(second, nil, base)
		revivedAgent := testSessionAgent("revived", 7)
		tbl.reviveLocked(first, revivedAgent)
		tbl.endLocked(first, nil, base)

		report := testSessionKey(10, 100, "S3")
		if got := tbl.sourceLocked(7, report, "", base); got != first {
			t.Fatalf("source = %v, want the entry that ended last %v", got, first)
		}
		// The first key's entry has the lower seq even though it ended last.
		if first.seq >= second.seq || first.endSeq <= second.endSeq {
			t.Fatalf("setup seq/endSeq = %d/%d and %d/%d, want first's seq lower and endSeq higher",
				first.seq, first.endSeq, second.seq, second.endSeq)
		}
	})

	t.Run("endedAt order reversed by endSeq", func(t *testing.T) {
		tbl := newSessionTable()
		firstKey := testSessionKey(10, 100, "S1")
		first := tbl.newLiveLocked(7, firstKey, testSessionAgent("first", 7), nil, base)
		secondKey := testSessionKey(10, 100, "S2")
		second := tbl.newLiveLocked(7, secondKey, testSessionAgent("second", 7), nil, base)
		// The entry that ends first has the later endedAt; endSeq still decides.
		tbl.endLocked(first, nil, base.Add(time.Hour))
		tbl.endLocked(second, nil, base)

		report := testSessionKey(10, 100, "S3")
		if got := tbl.sourceLocked(7, report, "", base.Add(2*time.Hour)); got != second {
			t.Fatalf("source = %v, want the entry that ended last by endSeq %v", got, second)
		}
	})
}

// TestSessionExpiryBoundarySevenDays checks the exact seven-day boundary on
// lookup and that a live entry never expires.
func TestSessionExpiryBoundarySevenDays(t *testing.T) {
	tb := newTestBroker(t)
	base := tb.clock.Now()
	const sevenDays = 7 * 24 * time.Hour

	k1 := testSessionKey(10, 100, "S1")
	k2 := testSessionKey(20, 200, "S1")
	liveKey := testSessionKey(30, 300, "S2")
	liveAgent := &agent{name: "live", caller: Caller{UID: 7}, public: make(map[string]string)}

	tb.b.mu.Lock()
	e1 := tb.b.sessions.newLiveLocked(7, k1, testSessionAgent("one", 7), []sessionTopic{{name: "repo"}}, base)
	tb.b.sessions.endLocked(e1, []sessionTopic{{name: "repo"}}, base)
	e2 := tb.b.sessions.newLiveLocked(7, k2, testSessionAgent("two", 7), []sessionTopic{{name: "repo"}}, base)
	tb.b.sessions.endLocked(e2, []sessionTopic{{name: "repo"}}, base)
	tb.b.sessions.newLiveLocked(7, liveKey, liveAgent, []sessionTopic{{name: "repo"}}, base)
	tb.b.mu.Unlock()

	tb.clock.Advance(sevenDays - time.Second)
	tb.b.mu.Lock()
	if got := tb.b.sessions.heldLocked(7, k2, tb.clock.Now()); got != e2 {
		tb.b.mu.Unlock()
		t.Fatalf("held one second before seven days = %v, want %v", got, e2)
	}
	if got := tb.b.sessions.sourceLocked(7, testSessionKey(40, 400, "S1"), "", tb.clock.Now()); got != e2 {
		tb.b.mu.Unlock()
		t.Fatalf("source one second before seven days = %v, want %v", got, e2)
	}
	tb.b.mu.Unlock()

	tb.clock.Advance(time.Second)
	tb.b.mu.Lock()
	defer tb.b.mu.Unlock()
	if got := tb.b.sessions.heldLocked(7, k2, tb.clock.Now()); got != nil {
		t.Fatalf("held at seven days = %v, want expired", got)
	}
	if got := tb.b.sessions.sourceLocked(7, testSessionKey(40, 400, "S1"), "", tb.clock.Now()); got != nil {
		t.Fatalf("source at seven days = %v, want expired entries skipped", got)
	}
	if got := tb.b.sessions.heldLocked(7, liveKey, tb.clock.Now()); got == nil {
		t.Fatal("a live session entry expired")
	}
	if _, ok := tb.b.sessions.byKey[sessionTableKey{uid: 7, key: k1}]; ok {
		t.Fatal("the expired entry remains indexed")
	}
	if _, ok := tb.b.sessions.byKey[sessionTableKey{uid: 7, key: k2}]; ok {
		t.Fatal("the expired entry removed by sourceLocked remains indexed")
	}
}

// TestSessionInsertMemory checks that E7 inserts only for a key with no held
// entry, copies the topics, and clamps updatedAt to now.
func TestSessionInsertMemory(t *testing.T) {
	tbl := newSessionTable()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	k := testSessionKey(10, 100, "S")
	topics := []sessionTopic{{name: "repo", public: true, description: "project"}}
	updatedAt := now.Add(-time.Hour)

	if !tbl.insertMemoryLocked(7, k, "memory", topics, updatedAt, now) {
		t.Fatal("insertMemoryLocked returned false for a key with no entry")
	}
	e := tbl.byKey[sessionTableKey{uid: 7, key: k}]
	if e == nil {
		t.Fatal("the memory entry was not indexed")
	}
	if e.name != "memory" || e.updatedAt != updatedAt || !e.endedAt.Equal(now) || e.agent != nil {
		t.Fatalf("entry = %+v, want name memory, updatedAt %s, endedAt %s and no agent", e, updatedAt, now)
	}
	if e.seq == 0 || e.endSeq == 0 {
		t.Fatalf("entry seq = %d, endSeq = %d, want both set", e.seq, e.endSeq)
	}
	if len(e.topics) != 1 || e.topics[0] != topics[0] {
		t.Fatalf("entry topics = %v, want %v", e.topics, topics)
	}
	topics[0].name = "mutated"
	if e.topics[0].name != "repo" {
		t.Fatal("the entry shares its topics slice with the caller")
	}

	if tbl.insertMemoryLocked(7, k, "again", nil, now, now.Add(time.Second)) {
		t.Fatal("insertMemoryLocked returned true for a held entry")
	}
	if got := tbl.byKey[sessionTableKey{uid: 7, key: k}]; got != e || got.name != "memory" {
		t.Fatalf("held entry changed to %+v, want unchanged %+v", got, e)
	}

	liveKey := testSessionKey(20, 200, "L")
	liveAgent := testSessionAgent("live", 7)
	liveEntry := tbl.newLiveLocked(7, liveKey, liveAgent, nil, now)
	if tbl.insertMemoryLocked(7, liveKey, "memory", nil, now, now) {
		t.Fatal("insertMemoryLocked returned true for a live entry")
	}
	if got := tbl.byKey[sessionTableKey{uid: 7, key: liveKey}]; got != liveEntry {
		t.Fatalf("live entry changed to %+v, want %+v", got, liveEntry)
	}

	futureTopics := []sessionTopic{{name: "future"}}
	futureKey := testSessionKey(30, 300, "F")
	if !tbl.insertMemoryLocked(7, futureKey, "future", futureTopics, now.Add(time.Hour), now) {
		t.Fatal("insertMemoryLocked returned false for a new key")
	}
	future := tbl.byKey[sessionTableKey{uid: 7, key: futureKey}]
	if !future.updatedAt.Equal(now) {
		t.Fatalf("clamped updatedAt = %s, want now %s", future.updatedAt, now)
	}

	expiresAt := now.Add(sessionEntryLifetime)
	if !tbl.insertMemoryLocked(7, k, "restored", []sessionTopic{{name: "restored"}}, expiresAt, expiresAt) {
		t.Fatal("insertMemoryLocked returned false for an expired entry")
	}
	restored := tbl.byKey[sessionTableKey{uid: 7, key: k}]
	if restored == e || len(restored.topics) != 1 || restored.topics[0].name != "restored" {
		t.Fatalf("restored entry = %+v, want a new entry with the memory's topics", restored)
	}
}

// TestSessionReviveHeldEntry checks that a held ended entry becomes live again
// under a new agent with its update time and sequence kept.
func TestSessionReviveHeldEntry(t *testing.T) {
	tbl := newSessionTable()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	k := testSessionKey(10, 100, "S")
	topics := []sessionTopic{{name: "repo", public: true, description: "project"}}

	first := testSessionAgent("first", 7)
	e := tbl.newLiveLocked(7, k, first, topics, base.Add(-time.Hour))
	tbl.endLocked(e, topics, base)
	seq := e.seq

	second := testSessionAgent("second", 7)
	tbl.reviveLocked(e, second)

	if e.agent != second || second.session != e {
		t.Fatalf("revived entry agent = %v, agent.session = %v, want second", e.agent, second.session)
	}
	if first.session != nil {
		t.Fatalf("the previous agent still points to the revived entry")
	}
	if !e.endedAt.IsZero() || e.endSeq != 0 {
		t.Fatalf("revived entry endedAt = %s, endSeq = %d, want zero", e.endedAt, e.endSeq)
	}
	if e.seq != seq || e.updatedAt != base.Add(-time.Hour) || e.name != "second" {
		t.Fatalf("revived entry = %+v, want seq %d, updatedAt %s and name second", e, seq, base.Add(-time.Hour))
	}
	if tbl.endedCount != 0 || tbl.memberships != 0 {
		t.Fatalf("ended counts after revive = %d entries, %d memberships, want 0", tbl.endedCount, tbl.memberships)
	}
	if got := tbl.heldLocked(7, k, base.Add(time.Hour)); got != e {
		t.Fatalf("heldLocked = %v, want revived entry %v", got, e)
	}
	if got := tbl.sourceLocked(7, testSessionKey(20, 200, "S"), "", base.Add(time.Hour)); got != e {
		t.Fatalf("sourceLocked = %v, want the live revived entry %v", got, e)
	}
}

// TestSessionReviveEvictedEntryStaysRemoved checks that reviveLocked does not
// revive an entry eviction removed from the indexes.
func TestSessionReviveEvictedEntryStaysRemoved(t *testing.T) {
	tbl := newSessionTable()
	tbl.endedPerUIDLimit = 1
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	evictedKey := testSessionKey(10, 100, "evicted")
	evicted := tbl.newLiveLocked(7, evictedKey, testSessionAgent("first", 7), nil, base)
	tbl.endLocked(evicted, nil, base)
	keptKey := testSessionKey(20, 200, "kept")
	kept := tbl.newLiveLocked(7, keptKey, testSessionAgent("second", 7), nil, base)
	tbl.endLocked(kept, nil, base)
	if tbl.byKey[sessionTableKey{uid: 7, key: evictedKey}] != nil {
		t.Fatal("setup did not evict the first ended entry")
	}

	agent := testSessionAgent("third", 7)
	if tbl.reviveLocked(evicted, agent) {
		t.Fatal("reviveLocked revived an entry evicted from the indexes")
	}
	if agent.session != nil || evicted.agent != nil {
		t.Fatalf("revived evicted entry changed state: agent.session %v entry.agent %v", agent.session, evicted.agent)
	}
	if got := tbl.byKey[sessionTableKey{uid: 7, key: keptKey}]; got != kept {
		t.Fatalf("byKey[kept] = %v, want kept entry %v", got, kept)
	}
	if got := tbl.byKey[sessionTableKey{uid: 7, key: evictedKey}]; got != nil {
		t.Fatalf("byKey[evicted] = %v, want nil", got)
	}
}

// TestSessionCapsEvictEndedFirst checks that each cap evicts the ended-first
// entry by endSeq, lowered on a test Broker, even when the victim has a higher
// seq than an entry kept and when endedAt values are equal.
func TestSessionCapsEvictEndedFirst(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	oneTopic := []sessionTopic{{name: "t"}}

	t.Run("per uid", func(t *testing.T) {
		tb := newTestBroker(t)
		tb.b.mu.Lock()
		defer tb.b.mu.Unlock()
		tb.b.sessions.endedPerUIDLimit = 2

		keepKey := testSessionKey(10, 100, "keep")
		keep := tb.b.sessions.newLiveLocked(1001, keepKey, testSessionAgent("keep", 1001), oneTopic, base)
		victimKey := testSessionKey(20, 200, "victim")
		victim := tb.b.sessions.newLiveLocked(1001, victimKey, testSessionAgent("victim", 1001), oneTopic, base)
		thirdKey := testSessionKey(30, 300, "third")
		third := tb.b.sessions.newLiveLocked(1001, thirdKey, testSessionAgent("third", 1001), oneTopic, base)
		otherKey := testSessionKey(1, 1, "other")
		other := tb.b.sessions.newLiveLocked(1002, otherKey, testSessionAgent("other", 1002), oneTopic, base)
		liveKey := testSessionKey(40, 400, "live")
		live := tb.b.sessions.newLiveLocked(1001, liveKey, testSessionAgent("live", 1001), nil, base)

		// victim was created after keep (higher seq) but ended first; all endedAt
		// values are equal, so endSeq is the only order.
		tb.b.sessions.endLocked(victim, oneTopic, base)
		tb.b.sessions.endLocked(keep, oneTopic, base)
		tb.b.sessions.endLocked(third, oneTopic, base)
		tb.b.sessions.endLocked(other, oneTopic, base)

		if got := tb.b.sessions.byKey[sessionTableKey{uid: 1001, key: victimKey}]; got != nil {
			t.Fatalf("per-uid cap kept the ended-first entry %v", got)
		}
		if got := tb.b.sessions.byKey[sessionTableKey{uid: 1001, key: keepKey}]; got != keep {
			t.Fatalf("per-uid cap removed the lower-seq later-ended entry: got %v, want %v", got, keep)
		}
		if got := tb.b.sessions.byKey[sessionTableKey{uid: 1001, key: thirdKey}]; got != third {
			t.Fatalf("per-uid cap removed the newest ended entry")
		}
		if got := tb.b.sessions.byKey[sessionTableKey{uid: 1002, key: otherKey}]; got != other {
			t.Fatalf("per-uid eviction removed another uid's entry: got %v, want %v", got, other)
		}
		if got := tb.b.sessions.byKey[sessionTableKey{uid: 1001, key: liveKey}]; got != live {
			t.Fatalf("per-uid eviction removed a live entry: got %v, want %v", got, live)
		}
		if keep.seq >= victim.seq || keep.endSeq <= victim.endSeq {
			t.Fatalf("setup seq/endSeq = keep %d/%d victim %d/%d, want keep's seq lower and endSeq higher",
				keep.seq, keep.endSeq, victim.seq, victim.endSeq)
		}
	})

	t.Run("per uid orders by endSeq not endedAt", func(t *testing.T) {
		tb := newTestBroker(t)
		tb.b.mu.Lock()
		defer tb.b.mu.Unlock()
		tb.b.sessions.endedPerUIDLimit = 1

		firstEndedKey := testSessionKey(10, 100, "first-ended")
		firstEnded := tb.b.sessions.newLiveLocked(1001, firstEndedKey, testSessionAgent("first-ended", 1001), oneTopic, base)
		lastEndedKey := testSessionKey(20, 200, "last-ended")
		lastEnded := tb.b.sessions.newLiveLocked(1001, lastEndedKey, testSessionAgent("last-ended", 1001), oneTopic, base)
		// The entry that ends first has the later endedAt.
		tb.b.sessions.endLocked(firstEnded, oneTopic, base.Add(time.Hour))
		tb.b.sessions.endLocked(lastEnded, oneTopic, base)

		if got := tb.b.sessions.byKey[sessionTableKey{uid: 1001, key: firstEndedKey}]; got != nil {
			t.Fatalf("per-uid cap kept the entry that ended first %v", got)
		}
		if got := tb.b.sessions.byKey[sessionTableKey{uid: 1001, key: lastEndedKey}]; got != lastEnded {
			t.Fatalf("per-uid cap evicted by endedAt instead of endSeq")
		}
	})

	t.Run("broker total", func(t *testing.T) {
		tb := newTestBroker(t)
		tb.b.mu.Lock()
		defer tb.b.mu.Unlock()
		tb.b.sessions.endedLimit = 2

		keepFirstKey := testSessionKey(1, 1, "keep-first")
		keepFirst := tb.b.sessions.newLiveLocked(1001, keepFirstKey, testSessionAgent("keep-first", 1001), oneTopic, base)
		victimKey := testSessionKey(2, 2, "victim")
		victim := tb.b.sessions.newLiveLocked(1002, victimKey, testSessionAgent("victim", 1002), oneTopic, base)
		keepSecondKey := testSessionKey(3, 3, "keep-second")
		keepSecond := tb.b.sessions.newLiveLocked(1001, keepSecondKey, testSessionAgent("keep-second", 1001), oneTopic, base)

		// EndedAt order is 1002, 1001, 1001: the first entry to end belongs to
		// another uid, and it has a higher seq than keepFirst.
		tb.b.sessions.endLocked(victim, oneTopic, base)
		tb.b.sessions.endLocked(keepSecond, oneTopic, base.Add(time.Second))
		tb.b.sessions.endLocked(keepFirst, oneTopic, base.Add(2*time.Second))

		if got := tb.b.sessions.byKey[sessionTableKey{uid: 1002, key: victimKey}]; got != nil {
			t.Fatalf("total cap kept the ended-first entry %v", got)
		}
		if got := tb.b.sessions.byKey[sessionTableKey{uid: 1001, key: keepFirstKey}]; got != keepFirst {
			t.Fatalf("total cap evicted keepFirst (seq lower than victim): got %v, want %v", got, keepFirst)
		}
		if got := tb.b.sessions.byKey[sessionTableKey{uid: 1001, key: keepSecondKey}]; got != keepSecond {
			t.Fatalf("total cap evicted keepSecond: got %v, want %v", got, keepSecond)
		}
		if keepFirst.seq >= victim.seq {
			t.Fatalf("setup seq = keepFirst %d, victim %d, want victim's seq higher", keepFirst.seq, victim.seq)
		}
	})

	t.Run("broker total orders by endSeq not endedAt", func(t *testing.T) {
		tb := newTestBroker(t)
		tb.b.mu.Lock()
		defer tb.b.mu.Unlock()
		tb.b.sessions.endedLimit = 1

		firstEndedKey := testSessionKey(1, 1, "first-ended")
		firstEnded := tb.b.sessions.newLiveLocked(1001, firstEndedKey, testSessionAgent("first-ended", 1001), oneTopic, base)
		lastEndedKey := testSessionKey(2, 2, "last-ended")
		lastEnded := tb.b.sessions.newLiveLocked(1002, lastEndedKey, testSessionAgent("last-ended", 1002), oneTopic, base)
		tb.b.sessions.endLocked(firstEnded, oneTopic, base.Add(time.Hour))
		tb.b.sessions.endLocked(lastEnded, oneTopic, base)

		if got := tb.b.sessions.byKey[sessionTableKey{uid: 1001, key: firstEndedKey}]; got != nil {
			t.Fatalf("total cap kept the entry that ended first %v", got)
		}
		if got := tb.b.sessions.byKey[sessionTableKey{uid: 1002, key: lastEndedKey}]; got != lastEnded {
			t.Fatalf("total cap evicted by endedAt instead of endSeq")
		}
	})

	t.Run("memberships", func(t *testing.T) {
		tb := newTestBroker(t)
		tb.b.mu.Lock()
		defer tb.b.mu.Unlock()
		tb.b.sessions.membershipLimit = 2

		keepKey := testSessionKey(1, 1, "keep")
		keep := tb.b.sessions.newLiveLocked(1001, keepKey, testSessionAgent("keep", 1001), oneTopic, base)
		victimKey := testSessionKey(2, 2, "victim")
		victimTopics := []sessionTopic{{name: "b"}, {name: "c"}}
		victim := tb.b.sessions.newLiveLocked(1002, victimKey, testSessionAgent("victim", 1002), victimTopics, base)
		secondKeepKey := testSessionKey(3, 3, "second-keep")
		secondKeep := tb.b.sessions.newLiveLocked(1003, secondKeepKey, testSessionAgent("second-keep", 1003), oneTopic, base)

		// victim was created after keep (higher seq) but ended first; all endedAt
		// values are equal.
		tb.b.sessions.endLocked(victim, victimTopics, base)
		tb.b.sessions.endLocked(keep, oneTopic, base)
		tb.b.sessions.endLocked(secondKeep, oneTopic, base)

		if got := tb.b.sessions.byKey[sessionTableKey{uid: 1002, key: victimKey}]; got != nil {
			t.Fatalf("membership cap kept the ended-first entry %v", got)
		}
		if got := tb.b.sessions.byKey[sessionTableKey{uid: 1001, key: keepKey}]; got != keep {
			t.Fatalf("membership cap evicted the lower-seq later-ended entry: got %v, want %v", got, keep)
		}
		if got := tb.b.sessions.byKey[sessionTableKey{uid: 1003, key: secondKeepKey}]; got != secondKeep {
			t.Fatalf("membership cap removed the newest entry")
		}
		if got := tb.b.sessions.memberships; got != 2 {
			t.Fatalf("ended memberships after eviction = %d, want 2", got)
		}
		if keep.seq >= victim.seq {
			t.Fatalf("setup seq = keep %d, victim %d, want victim's seq higher", keep.seq, victim.seq)
		}
	})

	t.Run("memberships orders by endSeq not endedAt", func(t *testing.T) {
		tb := newTestBroker(t)
		tb.b.mu.Lock()
		defer tb.b.mu.Unlock()
		tb.b.sessions.membershipLimit = 1

		firstEndedKey := testSessionKey(1, 1, "first-ended")
		firstEnded := tb.b.sessions.newLiveLocked(1001, firstEndedKey, testSessionAgent("first-ended", 1001), oneTopic, base)
		lastEndedKey := testSessionKey(2, 2, "last-ended")
		lastEnded := tb.b.sessions.newLiveLocked(1002, lastEndedKey, testSessionAgent("last-ended", 1002), oneTopic, base)
		tb.b.sessions.endLocked(firstEnded, oneTopic, base.Add(time.Hour))
		tb.b.sessions.endLocked(lastEnded, oneTopic, base)

		if got := tb.b.sessions.byKey[sessionTableKey{uid: 1001, key: firstEndedKey}]; got != nil {
			t.Fatalf("membership cap kept the entry that ended first %v", got)
		}
		if got := tb.b.sessions.byKey[sessionTableKey{uid: 1002, key: lastEndedKey}]; got != lastEnded {
			t.Fatalf("membership cap evicted by endedAt instead of endSeq")
		}
	})
}

// TestSessionTableUIDIsolation checks that entries of different uids are kept
// apart by key and process: a key held in one uid does not block a memory
// insert in another, and rule 2 never reaches across uids.
func TestSessionTableUIDIsolation(t *testing.T) {
	tbl := newSessionTable()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	sharedKey := testSessionKey(10, 100, "same")
	topics7 := []sessionTopic{{name: "seven"}}
	topics8 := []sessionTopic{{name: "eight"}}

	agent7 := testSessionAgent("seven", 7)
	e7 := tbl.newLiveLocked(7, sharedKey, agent7, topics7, base)
	if got := tbl.byKey[sessionTableKey{uid: 8, key: sharedKey}]; got != nil {
		t.Fatalf("uid 8 sees uid 7's live entry %v", got)
	}
	if !tbl.insertMemoryLocked(8, sharedKey, "eight", topics8, base, base) {
		t.Fatal("insertMemoryLocked returned false for uid 8 while uid 7 holds the same key")
	}
	e8 := tbl.byKey[sessionTableKey{uid: 8, key: sharedKey}]
	if e8 == nil || e8 == e7 {
		t.Fatalf("uid 8 entry = %v, want its own entry distinct from uid 7's %v", e8, e7)
	}
	if got := tbl.byKey[sessionTableKey{uid: 7, key: sharedKey}]; got != e7 {
		t.Fatalf("uid 7 entry changed to %v, want %v", got, e7)
	}

	// Give uid 8 a live entry for the same key, then end both entries. uid 7's
	// entry ends last, so a leak into uid 8's process index would make rule 2
	// choose uid 7's entry.
	agent8 := testSessionAgent("eight", 8)
	tbl.reviveLocked(e8, agent8)
	tbl.endLocked(e8, topics8, base.Add(time.Minute))
	tbl.endLocked(e7, topics7, base.Add(2*time.Minute))

	set8 := tbl.byProcess[sessionProcessIndex{uid: 8, pid: sharedKey.pid, startedAtMs: sharedKey.startedAtMs}]
	if _, leaked := set8[e7]; leaked {
		t.Fatal("uid 8's process index contains uid 7's entry")
	}
	report := testSessionKey(sharedKey.pid, sharedKey.startedAtMs, "other8")
	if got := tbl.sourceLocked(8, report, "", base.Add(3*time.Minute)); got != e8 {
		t.Fatalf("rule 2 for uid 8 = %v, want its own ended entry %v, not uid 7's %v", got, e8, e7)
	}
}

// TestSessionExpireCompactsEndedEntries checks that expiry removes every
// expired ended entry in one pass and updates every index and counter.
func TestSessionExpireCompactsEndedEntries(t *testing.T) {
	tbl := newSessionTable()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	expiredAt := now.Add(-sessionEntryLifetime)

	e1Key := testSessionKey(10, 100, "E1")
	e1 := tbl.newLiveLocked(7, e1Key, testSessionAgent("e1", 7), []sessionTopic{{name: "a"}, {name: "b"}}, now)
	e2Key := testSessionKey(11, 110, "E2")
	e2 := tbl.newLiveLocked(8, e2Key, testSessionAgent("e2", 8), []sessionTopic{{name: "c"}, {name: "d"}, {name: "e"}}, now)
	e3Key := testSessionKey(12, 120, "E3")
	e3 := tbl.newLiveLocked(7, e3Key, testSessionAgent("e3", 7), []sessionTopic{{name: "f"}}, now)
	liveKey := testSessionKey(13, 130, "L")
	live := tbl.newLiveLocked(9, liveKey, testSessionAgent("live", 9), nil, now)

	tbl.endLocked(e1, []sessionTopic{{name: "a"}, {name: "b"}}, expiredAt)
	tbl.endLocked(e2, []sessionTopic{{name: "c"}, {name: "d"}, {name: "e"}}, expiredAt.Add(time.Second))
	tbl.endLocked(e3, []sessionTopic{{name: "f"}}, expiredAt)

	tbl.expireLocked(now)

	for _, gone := range []*sessionEntry{e1, e3} {
		if got := tbl.byKey[sessionTableKey{uid: gone.uid, key: gone.key}]; got != nil {
			t.Fatalf("expired entry %v remains in byKey", got)
		}
		if set := tbl.bySession[sessionIDIndex{uid: gone.uid, sessionID: gone.key.sessionID}]; len(set) != 0 {
			t.Fatalf("expired entry remains in bySession: %v", set)
		}
		if set := tbl.byProcess[sessionProcessIndex{uid: gone.uid, pid: gone.key.pid, startedAtMs: gone.key.startedAtMs}]; len(set) != 0 {
			t.Fatalf("expired entry remains in byProcess: %v", set)
		}
	}
	if got := tbl.byKey[sessionTableKey{uid: 8, key: e2Key}]; got != e2 {
		t.Fatalf("kept ended entry = %v, want %v", got, e2)
	}
	if got := tbl.byKey[sessionTableKey{uid: 9, key: liveKey}]; got != live {
		t.Fatalf("live entry = %v, want %v", got, live)
	}
	if tbl.endedCount != 1 || len(tbl.ended) != 1 || tbl.ended[0] != e2 {
		t.Fatalf("ended list after expiry = %v (count %d), want only %v", tbl.ended, tbl.endedCount, e2)
	}
	if _, ok := tbl.endedByUID[7]; ok {
		t.Fatalf("endedByUID[7] = %d after expiry, want absent", tbl.endedByUID[7])
	}
	if got := tbl.endedByUID[8]; got != 1 {
		t.Fatalf("endedByUID[8] = %d, want 1", got)
	}
	if got := tbl.memberships; got != 3 {
		t.Fatalf("memberships after expiry = %d, want 3", got)
	}
}

// TestSessionEvictChecksOnlyChangedUID checks that a per-uid eviction pass
// checks only the uid whose ended set changed, while a later change to another
// over-cap uid trims that uid.
func TestSessionEvictChecksOnlyChangedUID(t *testing.T) {
	tb := newTestBroker(t)
	tb.b.mu.Lock()
	defer tb.b.mu.Unlock()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tb.b.sessions.endedPerUIDLimit = 3

	var uid7 []*sessionEntry
	for i := 1; i <= 3; i++ {
		k := testSessionKey(uint32(i), int64(i*100), "uid7")
		a := testSessionAgent("uid7", 7)
		e := tb.b.sessions.newLiveLocked(7, k, a, []sessionTopic{{name: "t"}}, base)
		tb.b.sessions.endLocked(e, []sessionTopic{{name: "t"}}, base.Add(time.Duration(i)*time.Second))
		uid7 = append(uid7, e)
	}
	tb.b.sessions.endedPerUIDLimit = 2

	uid8Key := testSessionKey(10, 1000, "uid8")
	if !tb.b.sessions.insertMemoryLocked(8, uid8Key, "uid8", nil, base, base) {
		t.Fatal("insertMemoryLocked for uid 8 returned false")
	}
	for i, e := range uid7 {
		if got := tb.b.sessions.byKey[sessionTableKey{uid: 7, key: e.key}]; got != e {
			t.Fatalf("uid 8 insert evicted uid 7 entry %d: got %v, want %v", i, got, e)
		}
	}
	if got := tb.b.sessions.byKey[sessionTableKey{uid: 8, key: uid8Key}]; got == nil {
		t.Fatal("uid 8 entry missing")
	}

	newKey := testSessionKey(20, 2000, "uid7-new")
	if !tb.b.sessions.insertMemoryLocked(7, newKey, "uid7-new", nil, base, base) {
		t.Fatal("insertMemoryLocked for uid 7 returned false")
	}
	for i := 0; i < 2; i++ {
		if got := tb.b.sessions.byKey[sessionTableKey{uid: 7, key: uid7[i].key}]; got != nil {
			t.Fatalf("uid 7 change kept ended-first entry %d: %v", i, got)
		}
	}
	if got := tb.b.sessions.byKey[sessionTableKey{uid: 7, key: uid7[2].key}]; got != uid7[2] {
		t.Fatalf("uid 7 change evicted its newest entry: got %v, want %v", got, uid7[2])
	}
	if got := tb.b.sessions.byKey[sessionTableKey{uid: 7, key: newKey}]; got == nil {
		t.Fatal("uid 7 change lost its new entry")
	}
	if got := tb.b.sessions.byKey[sessionTableKey{uid: 8, key: uid8Key}]; got == nil {
		t.Fatal("uid 7 change evicted uid 8's entry")
	}
}

// TestSessionValueLocked checks that a session value carries the live entry's
// session id, the agent's name, its membership with public flags and
// descriptions, and updatedAt in milliseconds; a plain agent has no value.
func TestSessionValueLocked(t *testing.T) {
	tb := newTestBroker(t)
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	a := &agent{
		id:     AgentID("session-agent"),
		name:   "worker",
		caller: Caller{UID: 7},
		public: map[string]string{"repo": "project repo"},
	}
	tb.topics.AgentChanged(a.id, Member{})
	if err := tb.topics.Join(a.id, "repo"); err != nil {
		t.Fatalf("Join repo: %v", err)
	}
	if err := tb.topics.Join(a.id, "secret"); err != nil {
		t.Fatalf("Join secret: %v", err)
	}

	tb.b.mu.Lock()
	tb.b.sessions.newLiveLocked(7, testSessionKey(10, 100, "S"), a, nil, base)
	value := tb.b.sessionValueLocked(a)
	plain := tb.b.sessionValueLocked(&agent{name: "plain"})
	tb.b.mu.Unlock()

	if value == nil {
		t.Fatal("sessionValueLocked returned nil for a session-bound agent")
	}
	if value.GetSessionId() != "S" || value.GetName() != "worker" {
		t.Fatalf("session value = %+v, want session id S and name worker", value)
	}
	if value.GetUpdatedAtMs() != base.UnixMilli() {
		t.Fatalf("updated_at_ms = %d, want %d", value.GetUpdatedAtMs(), base.UnixMilli())
	}
	topics := value.GetTopics()
	if len(topics) != 2 {
		t.Fatalf("topics = %v, want repo and secret", topics)
	}
	if got := topics[0]; got.GetName() != "repo" || !got.GetIsPublic() || got.GetDescription() != "project repo" {
		t.Fatalf("first topic = %+v, want public repo with its description", got)
	}
	if got := topics[1]; got.GetName() != "secret" || got.GetIsPublic() || got.GetDescription() != "" {
		t.Fatalf("second topic = %+v, want non-public secret", got)
	}
	if plain != nil {
		t.Fatalf("sessionValueLocked for a plain agent = %v, want nil", plain)
	}

	zeroAgent := testSessionAgent("zero", 7)
	tb.b.mu.Lock()
	tb.b.sessions.newLiveLocked(7, testSessionKey(20, 200, "Z"), zeroAgent, nil, time.Time{})
	zeroValue := tb.b.sessionValueLocked(zeroAgent)
	tb.b.mu.Unlock()
	if zeroValue.GetUpdatedAtMs() != 0 {
		t.Fatalf("updated_at_ms of a zero updatedAt = %d, want 0", zeroValue.GetUpdatedAtMs())
	}
}
