package broker

import (
	"time"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

const (
	maxEndedSessionsPerUID     = 256
	maxEndedSessions           = 65536
	maxEndedSessionMemberships = 65536
	sessionEntryLifetime       = 7 * 24 * time.Hour
	maxSessionReportTopics     = 512
)

type sessionKey struct {
	pid         uint32
	startedAtMs int64
	sessionID   string
}

type sessionTopic struct {
	name        string
	public      bool
	description string
}

// sessionEntry is one session table entry. Its fields are guarded by Broker.mu.
type sessionEntry struct {
	key  sessionKey
	uid  uint32
	name string
	// topics is the membership an ended entry keeps. A live entry's topics are
	// its agent's current membership and public flags, read through
	// entryTopicsLocked rather than this slice.
	topics    []sessionTopic
	updatedAt time.Time
	seq       uint64
	agent     *agent
	endedAt   time.Time
	endSeq    uint64
}

type sessionTableKey struct {
	uid uint32
	key sessionKey
}

type sessionIDIndex struct {
	uid       uint32
	sessionID string
}

type sessionProcessIndex struct {
	uid         uint32
	pid         uint32
	startedAtMs int64
}

// sessionTable holds the live and ended session entries of every uid, guarded
// by Broker.mu. ended holds ended entries in endSeq order.
type sessionTable struct {
	byKey       map[sessionTableKey]*sessionEntry
	bySession   map[sessionIDIndex]map[*sessionEntry]struct{}
	byProcess   map[sessionProcessIndex]map[*sessionEntry]struct{}
	ended       []*sessionEntry
	endedCount  int
	memberships int
	endedByUID  map[uint32]int
	nextSeq     uint64

	endedPerUIDLimit int
	endedLimit       int
	membershipLimit  int
}

func newSessionTable() *sessionTable {
	return &sessionTable{
		byKey:            make(map[sessionTableKey]*sessionEntry),
		bySession:        make(map[sessionIDIndex]map[*sessionEntry]struct{}),
		byProcess:        make(map[sessionProcessIndex]map[*sessionEntry]struct{}),
		endedByUID:       make(map[uint32]int),
		endedPerUIDLimit: maxEndedSessionsPerUID,
		endedLimit:       maxEndedSessions,
		membershipLimit:  maxEndedSessionMemberships,
	}
}

func (t *sessionTable) nextSeqLocked() uint64 {
	t.nextSeq++
	return t.nextSeq
}

func (t *sessionTable) addIndexesLocked(e *sessionEntry) {
	t.byKey[sessionTableKey{uid: e.uid, key: e.key}] = e

	sid := sessionIDIndex{uid: e.uid, sessionID: e.key.sessionID}
	set := t.bySession[sid]
	if set == nil {
		set = make(map[*sessionEntry]struct{})
		t.bySession[sid] = set
	}
	set[e] = struct{}{}

	pid := sessionProcessIndex{uid: e.uid, pid: e.key.pid, startedAtMs: e.key.startedAtMs}
	pset := t.byProcess[pid]
	if pset == nil {
		pset = make(map[*sessionEntry]struct{})
		t.byProcess[pid] = pset
	}
	pset[e] = struct{}{}
}

func (t *sessionTable) removeIndexesLocked(e *sessionEntry) {
	delete(t.byKey, sessionTableKey{uid: e.uid, key: e.key})

	sid := sessionIDIndex{uid: e.uid, sessionID: e.key.sessionID}
	if set := t.bySession[sid]; set != nil {
		delete(set, e)
		if len(set) == 0 {
			delete(t.bySession, sid)
		}
	}

	pid := sessionProcessIndex{uid: e.uid, pid: e.key.pid, startedAtMs: e.key.startedAtMs}
	if set := t.byProcess[pid]; set != nil {
		delete(set, e)
		if len(set) == 0 {
			delete(t.byProcess, pid)
		}
	}
}

func (t *sessionTable) addEndedLocked(e *sessionEntry) {
	t.ended = append(t.ended, e)
	t.endedCount++
	t.endedByUID[e.uid]++
	t.memberships += len(e.topics)
}

func (t *sessionTable) removeEndedLocked(e *sessionEntry) {
	found := false
	for i, x := range t.ended {
		if x == e {
			t.ended = append(t.ended[:i], t.ended[i+1:]...)
			found = true
			break
		}
	}
	if !found {
		return
	}
	t.endedCount--
	t.endedByUID[e.uid]--
	if t.endedByUID[e.uid] == 0 {
		delete(t.endedByUID, e.uid)
	}
	t.memberships -= len(e.topics)
}

func sessionEntryExpired(e *sessionEntry, now time.Time) bool {
	return e.agent == nil && !now.Before(e.endedAt.Add(sessionEntryLifetime))
}

// heldLocked returns the entry for k in uid's table while it is held: live, or
// ended less than sessionEntryLifetime ago. An expired entry is removed.
// Callers must hold Broker.mu.
func (t *sessionTable) heldLocked(uid uint32, k sessionKey, now time.Time) *sessionEntry {
	e := t.byKey[sessionTableKey{uid: uid, key: k}]
	if e == nil {
		return nil
	}
	if e.agent != nil {
		return e
	}
	if sessionEntryExpired(e, now) {
		t.expireLocked(now)
		return nil
	}
	return e
}

// sourceLocked returns the entry a key without a held entry takes a copy from,
// by rule 1 and then rule 2, or nil for rule 3. Callers must hold Broker.mu.
func (t *sessionTable) sourceLocked(uid uint32, k sessionKey, continuedFrom string, now time.Time) *sessionEntry {
	if continuedFrom != "" {
		if e := t.mostRecentlyUpdatedLocked(uid, continuedFrom, now, nil); e != nil {
			return e
		}
	} else {
		sameProcess := func(e *sessionEntry) bool {
			return e.key.pid == k.pid && e.key.startedAtMs == k.startedAtMs
		}
		if e := t.mostRecentlyUpdatedLocked(uid, k.sessionID, now, sameProcess); e != nil {
			return e
		}
	}
	return t.endedLastForProcessLocked(uid, k.pid, k.startedAtMs, now)
}

func (t *sessionTable) mostRecentlyUpdatedLocked(uid uint32, sessionID string, now time.Time, exclude func(*sessionEntry) bool) *sessionEntry {
	set := t.bySession[sessionIDIndex{uid: uid, sessionID: sessionID}]
	var best *sessionEntry
	var expired []*sessionEntry
	for e := range set {
		if sessionEntryExpired(e, now) {
			expired = append(expired, e)
			continue
		}
		if exclude != nil && exclude(e) {
			continue
		}
		if best == nil || e.updatedAt.After(best.updatedAt) || (e.updatedAt.Equal(best.updatedAt) && e.seq > best.seq) {
			best = e
		}
	}
	if len(expired) > 0 {
		t.expireLocked(now)
	}
	return best
}

func (t *sessionTable) endedLastForProcessLocked(uid uint32, pid uint32, startedAtMs int64, now time.Time) *sessionEntry {
	set := t.byProcess[sessionProcessIndex{uid: uid, pid: pid, startedAtMs: startedAtMs}]
	var best *sessionEntry
	var expired []*sessionEntry
	for e := range set {
		if sessionEntryExpired(e, now) {
			expired = append(expired, e)
			continue
		}
		if e.agent != nil {
			continue
		}
		if best == nil || e.endSeq > best.endSeq {
			best = e
		}
	}
	if len(expired) > 0 {
		t.expireLocked(now)
	}
	return best
}

// insertMemoryLocked inserts an ended entry for k with the memory's name and
// topics when k has no held entry, clamping updatedAt to now, and reports
// whether it inserted. Callers must hold Broker.mu.
func (t *sessionTable) insertMemoryLocked(uid uint32, k sessionKey, name string, topics []sessionTopic, updatedAt, now time.Time) bool {
	if t.heldLocked(uid, k, now) != nil {
		return false
	}
	if updatedAt.After(now) {
		updatedAt = now
	}
	e := &sessionEntry{
		key:       k,
		uid:       uid,
		name:      name,
		topics:    append([]sessionTopic(nil), topics...),
		updatedAt: updatedAt,
		seq:       t.nextSeqLocked(),
		endedAt:   now,
		endSeq:    t.nextSeqLocked(),
	}
	t.addIndexesLocked(e)
	t.addEndedLocked(e)
	t.evictLocked(uid)
	return true
}

// newLiveLocked makes a new live entry for k under a. Callers must hold
// Broker.mu.
func (t *sessionTable) newLiveLocked(uid uint32, k sessionKey, a *agent, topics []sessionTopic, updatedAt time.Time) *sessionEntry {
	e := &sessionEntry{
		key:       k,
		uid:       uid,
		topics:    append([]sessionTopic(nil), topics...),
		updatedAt: updatedAt,
		seq:       t.nextSeqLocked(),
		agent:     a,
	}
	if a != nil {
		e.name = a.name
		a.session = e
	}
	t.addIndexesLocked(e)
	return e
}

// reviveLocked makes a held ended entry live under a. It reports false and
// changes nothing when e is not indexed under its key, as an evicted entry is.
// Callers must hold Broker.mu.
func (t *sessionTable) reviveLocked(e *sessionEntry, a *agent) bool {
	if e == nil || e.agent != nil || t.byKey[sessionTableKey{uid: e.uid, key: e.key}] != e {
		return false
	}
	t.removeEndedLocked(e)
	e.agent = a
	e.endedAt = time.Time{}
	e.endSeq = 0
	if a != nil {
		e.name = a.name
		a.session = e
	}
	return true
}

// endLocked ends a live entry with the given topics and then evicts ended
// entries until the caps hold. Callers must hold Broker.mu.
func (t *sessionTable) endLocked(e *sessionEntry, topics []sessionTopic, now time.Time) {
	if e == nil || e.agent == nil {
		return
	}
	if e.agent.session == e {
		e.agent.session = nil
	}
	e.topics = append([]sessionTopic(nil), topics...)
	e.agent = nil
	e.endedAt = now
	e.endSeq = t.nextSeqLocked()
	t.addEndedLocked(e)
	t.evictLocked(e.uid)
}

// compactEndedLocked removes from t.ended every entry for which remove returns
// true, updating indexes and counts in one pass. Callers must hold Broker.mu.
func (t *sessionTable) compactEndedLocked(remove func(*sessionEntry) bool) {
	old := t.ended
	kept := old[:0]
	for _, e := range old {
		if remove(e) {
			t.removeIndexesLocked(e)
			t.endedCount--
			t.endedByUID[e.uid]--
			if t.endedByUID[e.uid] == 0 {
				delete(t.endedByUID, e.uid)
			}
			t.memberships -= len(e.topics)
			continue
		}
		kept = append(kept, e)
	}
	clear(old[len(kept):])
	t.ended = kept
}

// evictLocked removes ended entries until the caps hold, starting with the
// entry that ended first. The per-uid cap is checked only for uid, the user id
// whose ended set changed. Callers must hold Broker.mu.
func (t *sessionTable) evictLocked(uid uint32) {
	if excess := t.endedByUID[uid] - t.endedPerUIDLimit; excess > 0 {
		t.compactEndedLocked(func(e *sessionEntry) bool {
			if e.uid == uid && excess > 0 {
				excess--
				return true
			}
			return false
		})
	}
	excessCount := t.endedCount - t.endedLimit
	excessMemberships := t.memberships - t.membershipLimit
	if excessCount > 0 || excessMemberships > 0 {
		t.compactEndedLocked(func(e *sessionEntry) bool {
			if excessCount > 0 || excessMemberships > 0 {
				excessCount--
				excessMemberships -= len(e.topics)
				return true
			}
			return false
		})
	}
}

// expireLocked removes every ended entry that has reached its lifetime in one
// pass. Callers must hold Broker.mu.
func (t *sessionTable) expireLocked(now time.Time) {
	t.compactEndedLocked(func(e *sessionEntry) bool {
		return sessionEntryExpired(e, now)
	})
}

// entryTopicsLocked returns the topics an entry carries: the stored slice of
// an ended entry, or the agent's current membership with its public flags and
// descriptions for a live entry. Callers must hold Broker.mu.
func (b *Broker) entryTopicsLocked(e *sessionEntry) []sessionTopic {
	if e == nil {
		return nil
	}
	if e.agent == nil {
		return append([]sessionTopic(nil), e.topics...)
	}
	return b.agentSessionTopicsLocked(e.agent)
}

// agentSessionTopicsLocked returns a's current membership as session topics,
// with the public flags and descriptions from a.public. Callers must hold
// Broker.mu.
func (b *Broker) agentSessionTopicsLocked(a *agent) []sessionTopic {
	if a == nil {
		return nil
	}
	names := b.deps.Topics.TopicsOf(a.id)
	topics := make([]sessionTopic, 0, len(names))
	for _, name := range names {
		t := sessionTopic{name: name}
		if description, ok := a.public[name]; ok {
			t.public = true
			t.description = description
		}
		topics = append(topics, t)
	}
	return topics
}

// sessionValueLocked builds the session value of a's live entry. It returns nil
// for a plain agent. Callers must hold Broker.mu.
func (b *Broker) sessionValueLocked(a *agent) *localpb.SessionValue {
	if a == nil || a.session == nil {
		return nil
	}
	topics := make([]*localpb.SessionTopic, 0)
	for _, t := range b.agentSessionTopicsLocked(a) {
		st := &localpb.SessionTopic{Name: t.name, IsPublic: t.public, Description: t.description}
		topics = append(topics, st)
	}
	var updatedAtMs int64
	if !a.session.updatedAt.IsZero() {
		updatedAtMs = a.session.updatedAt.UnixMilli()
	}
	return &localpb.SessionValue{
		SessionId:   a.session.key.sessionID,
		Name:        a.name,
		Topics:      topics,
		UpdatedAtMs: updatedAtMs,
	}
}
