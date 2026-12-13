package broker

import (
	"encoding/hex"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// The offer table keeps one entry per direction for an offer between two local
// agents and one entry for an offer between a local agent and a peer, and a
// tombstone for every ended offer id (design-broker.md, "Core Data Structures").

type offerSide string

// localOfferSide is the side of an offer between two agents of this Broker.
const localOfferSide offerSide = "local"

type offerDir uint8

const (
	outgoing offerDir = iota + 1 // the local agent is the offering side
	incoming                     // the local agent is the receiving side
)

// offerKey identifies one entry or tombstone.
type offerKey struct {
	side    offerSide
	sender  string // a local agent's ID, or a peer agent's name and sender_id
	offerID string
	dir     offerDir
}

// offerEntry is one open offer.
type offerEntry struct {
	key            offerKey
	local          AgentID
	localAddress   string
	account        string
	other          string // the other agent's unique address
	delivery       string // "inline" or "channel"
	size           uint64
	name           string // the offered name's replacement form
	mediaType      string // the offer's media type
	state          string // "offered" or "accepted"
	offeredAt      time.Time
	acceptedAt     time.Time
	lastToReceiver time.Time
	offersUntil    time.Time
	// localTarget is the local agent an outgoing offer names, empty for a peer
	// target; the target's own entry is admitted separately when it is local.
	localTarget AgentID
	// pairedLocal is the other local agent of a local transfer, whose entry in
	// the opposite direction moves and ends with this one.
	pairedLocal AgentID
	// messageID is the message id the offer arrived under, so a resend under the
	// same id is answered from the deduplication table and a reused offer id
	// under another id is refused (I-03).
	messageID string
}

const (
	offerStateOffered  = "offered"
	offerStateAccepted = "accepted"
)

var errOfferConflict = errors.New("offer id already held")

// offerRuleError names the member a message broke against the offer table.
type offerRuleError struct{ member string }

func (e *offerRuleError) Error() string { return "offer table rule: " + e.member }

// offerRuleMember returns the failed member an apply error names, or "offer".
func offerRuleMember(err error) string {
	var re *offerRuleError
	if errors.As(err, &re) {
		return re.member
	}
	return "offer"
}

// Tombstone limits: an ended offer's tombstone is kept for an hour, at most
// 4096 per peer side and 65536 per Broker, the oldest dropped first. The two
// caps are variables only so tests can lower them.
const defaultTombstoneRetention = time.Hour

var (
	maxTombstonesPerSide = 4096
	maxTombstones        = 65536
)

// offerRecord is a local agent's current holder of an offer id: an open entry or
// the tombstone of an ended one.
type offerRecord struct {
	entry *offerEntry
	tomb  *offerTombstone
}

// offerTombstone is the record of an ended offer id.
type offerTombstone struct {
	key       offerKey
	offerID   string
	local     AgentID
	messageID string
	expires   time.Time
}

// offerSettings reads the file settings the table uses; the resume window is
// read at each check.
type offerSettings struct{ cfg ConfigSource }

func (s offerSettings) resumeWindow() time.Duration {
	v, err := s.cfg.Get("files.resume_window")
	if err != nil || v.Duration <= 0 {
		return 5 * time.Minute
	}
	return v.Duration
}

func (s offerSettings) offerLifetime() time.Duration {
	v, err := s.cfg.Get("files.offer_lifetime")
	if err != nil || v.Duration <= 0 {
		return 30 * time.Minute
	}
	return v.Duration
}

// offerTable is protected by mu, which sits below Broker.mu.
type offerTable struct {
	mu            sync.Mutex
	entries       map[offerKey]*offerEntry
	tombstones    map[offerKey]*offerTombstone
	localIDs      map[AgentID]map[string]*offerRecord
	tombOrder     []*offerTombstone
	tombBySide    map[offerSide]int
	now           func() time.Time
	resumeWindow  func() time.Duration
	offerLifetime func() time.Duration
	log           *slog.Logger
	pathOf        func(offerSide) string
	retention     func() time.Duration
}

func newOfferTable(now func() time.Time, resumeWindow, offerLifetime func() time.Duration, log *slog.Logger, pathOf func(offerSide) string) *offerTable {
	if now == nil {
		now = time.Now
	}
	if resumeWindow == nil {
		resumeWindow = func() time.Duration { return 5 * time.Minute }
	}
	if offerLifetime == nil {
		offerLifetime = func() time.Duration { return 30 * time.Minute }
	}
	return &offerTable{
		entries:       make(map[offerKey]*offerEntry),
		tombstones:    make(map[offerKey]*offerTombstone),
		localIDs:      make(map[AgentID]map[string]*offerRecord),
		tombBySide:    make(map[offerSide]int),
		now:           now,
		resumeWindow:  resumeWindow,
		offerLifetime: offerLifetime,
		log:           log,
		pathOf:        pathOf,
		retention:     tombstoneRetention,
	}
}

// offeredUntil returns when a new offered entry expires: the offer's own
// expires_in_ms, capped by this Broker's files.offer_lifetime (ruling 52a).
func (t *offerTable) offeredUntil(now time.Time, expiresMS uint64) time.Time {
	d := durationFromMillis(expiresMS)
	if life := t.offerLifetime(); life > 0 && d > life {
		d = life
	}
	return now.Add(d)
}

// admit adds an offered entry unless its id is already held as an entry or a
// tombstone for the same key or by the entry's local agent, or, for a local
// target, by that agent. #842 adds the caps here.
func (t *offerTable) admit(e offerEntry, now time.Time) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.expireLocked(now)

	if _, ok := t.entries[e.key]; ok {
		return errOfferConflict
	}
	if _, ok := t.tombstones[e.key]; ok {
		return errOfferConflict
	}
	if _, ok := t.heldByLocalLocked(e.local, e.key.offerID); ok {
		return errOfferConflict
	}
	if e.localTarget != "" && e.localTarget != e.local {
		if _, ok := t.heldByLocalLocked(e.localTarget, e.key.offerID); ok {
			return errOfferConflict
		}
	}

	if e.state == "" {
		e.state = offerStateOffered
	}
	if e.offeredAt.IsZero() {
		e.offeredAt = now
	}
	entry := e
	t.entries[entry.key] = &entry
	t.linkLocalLocked(entry.local, entry.key.offerID, &offerRecord{entry: &entry})
	return nil
}

// apply looks up the entry the message addresses and applies it: an accept moves
// an offered entry to accepted, inline content must match the entry's size, and a
// decline or result ends it with a tombstone. The caller has already checked the
// message's kind and its side (kindSideCheck). from is the direction of the
// addressed entry. It returns the entry as it was before an ending.
func (t *offerTable) apply(k offerKey, m *localpb.FileMessage, from offerDir, now time.Time) (*offerEntry, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.expireLocked(now)

	entry, ok := t.entries[k]
	if !ok || entry.key.dir != from {
		return nil, &offerRuleError{member: "offer_id"}
	}
	switch kind := m.GetKind().(type) {
	case *localpb.FileMessage_Accept:
		if entry.state != offerStateOffered {
			return nil, &offerRuleError{member: "offer"}
		}
		// Ruling 52d: an accept for a channel offer carries a 32-byte key and
		// one for an inline offer carries none.
		if entry.delivery == "channel" {
			if len(kind.Accept.GetKey()) != 32 {
				return nil, &offerRuleError{member: "key"}
			}
		} else if len(kind.Accept.GetKey()) != 0 {
			return nil, &offerRuleError{member: "key"}
		}
		entry.state = offerStateAccepted
		entry.acceptedAt = now
		entry.lastToReceiver = now
		t.mirrorAcceptedLocked(entry, now)
		return snapshotEntry(entry), nil
	case *localpb.FileMessage_Content:
		if entry.state != offerStateAccepted {
			return nil, &offerRuleError{member: "offer"}
		}
		// Ruling 52c: inline content's file part names the offer's name and
		// media type, and its raw has exactly the offered size.
		if member := contentMatchMember(m.GetContent(), entry); member != "" {
			return nil, &offerRuleError{member: member}
		}
		return snapshotEntry(entry), nil
	case *localpb.FileMessage_Decline:
		snap := snapshotEntry(entry)
		outcome := "declined"
		t.endLocked(entry, outcome, kind.Decline.GetReason(), 0, now)
		return snap, nil
	case *localpb.FileMessage_Result:
		snap := snapshotEntry(entry)
		t.endLocked(entry, kind.Result.GetOutcome(), kind.Result.GetReason(), kind.Result.GetBytes(), now)
		return snap, nil
	default:
		return nil, &offerRuleError{member: "kind"}
	}
}

// contentMatchMember names the member inline content differs from the offer on,
// or "" when it matches.
func contentMatchMember(c *localpb.FileContent, entry *offerEntry) string {
	if uint64(len(c.GetRaw())) != entry.size {
		return "raw"
	}
	if c.GetName() != entry.name {
		return "filename"
	}
	if c.GetMediaType() != entry.mediaType {
		return "media_type"
	}
	return ""
}

// entryFor returns local's open entry holding offerID.
func (t *offerTable) entryFor(local AgentID, offerID string) (*offerEntry, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.expireLocked(t.now())
	rec, ok := t.heldByLocalLocked(local, offerID)
	if !ok || rec.entry == nil {
		return nil, false
	}
	return snapshotEntry(rec.entry), true
}

// acceptedFor returns the accepted entry of local with other and offerID.
func (t *offerTable) acceptedFor(local AgentID, other, offerID string) (*offerEntry, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.expireLocked(t.now())
	rec, ok := t.heldByLocalLocked(local, offerID)
	if !ok || rec.entry == nil {
		return nil, false
	}
	if rec.entry.state != offerStateAccepted || rec.entry.other != other {
		return nil, false
	}
	return snapshotEntry(rec.entry), true
}

// passedToReceiver records that a record passed toward the receiving agent,
// resetting the entry's resume clock.
func (t *offerTable) passedToReceiver(k offerKey, now time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if entry, ok := t.entries[k]; ok {
		entry.lastToReceiver = now
	}
}

// endAgent ends every entry of local, keeping a tombstone for each; a local
// transfer's paired entry ends with it.
func (t *offerTable) endAgent(local AgentID, now time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.expireLocked(now)
	for _, entry := range t.entriesOfLocalLocked(local) {
		t.endLocked(entry, "cancelled", "cancelled", 0, now)
	}
}

// entriesOfLocalLocked returns local's open entries.
func (t *offerTable) entriesOfLocalLocked(local AgentID) []*offerEntry {
	var out []*offerEntry
	for _, entry := range t.entries {
		if entry.local == local {
			out = append(out, entry)
		}
	}
	return out
}

// expireLocked ends every entry past its deadline and drops expired tombstones.
func (t *offerTable) expireLocked(now time.Time) {
	t.pruneTombstonesLocked(now)
	for _, entry := range t.entries {
		if now.Before(t.deadlineLocked(entry)) {
			continue
		}
		t.endLocked(entry, "expired", "expired", 0, now)
	}
}

// deadlineLocked returns when entry ends by its own clocks: the offer's lifetime
// while offered, and once accepted the first of the resume window with no record
// toward the receiver and the entry's total lifetime.
func (t *offerTable) deadlineLocked(entry *offerEntry) time.Time {
	if entry.state == offerStateOffered {
		return entry.offersUntil
	}
	resume := entry.lastToReceiver.Add(t.resumeWindow())
	total := entry.acceptedAt.Add(saturatingAdd(durationForSize(entry.size), t.resumeWindow()))
	if total.Before(resume) {
		return total
	}
	return resume
}

// maxDuration is the largest time.Duration; derived durations saturate there
// instead of wrapping (ruling 52b).
const maxDuration = time.Duration(1<<63 - 1)

// durationFromMillis converts milliseconds, saturating at maxDuration.
func durationFromMillis(ms uint64) time.Duration {
	if ms > uint64(maxDuration/time.Millisecond) {
		return maxDuration
	}
	return time.Duration(ms) * time.Millisecond
}

// durationForSize returns the minimum time a file of size takes at 64 KiB per
// second, saturating at maxDuration.
func durationForSize(size uint64) time.Duration {
	ns := float64(size) / 65536 * float64(time.Second)
	if ns >= float64(maxDuration) {
		return maxDuration
	}
	return time.Duration(ns)
}

// saturatingAdd adds two non-negative durations, saturating at maxDuration.
func saturatingAdd(a, b time.Duration) time.Duration {
	if a < 0 || b < 0 || a > maxDuration-b {
		return maxDuration
	}
	return a + b
}

// mirrorAcceptedLocked moves a local transfer's paired entry to accepted too.
func (t *offerTable) mirrorAcceptedLocked(entry *offerEntry, now time.Time) {
	paired := t.pairedLocalLocked(entry)
	if paired == nil || paired.state != offerStateOffered {
		return
	}
	paired.state = offerStateAccepted
	paired.acceptedAt = now
	paired.lastToReceiver = now
}

// endLocked ends entry with a tombstone, ends the paired entry of a local
// transfer, and logs the finished transfer once.
func (t *offerTable) endLocked(entry *offerEntry, outcome, reason string, bytes uint64, now time.Time) {
	if _, ok := t.entries[entry.key]; !ok {
		return
	}
	paired := t.pairedLocalLocked(entry)
	t.endOneLocked(entry, now)
	if paired != nil {
		t.endOneLocked(paired, now)
	}
	t.logFinished(entry, outcome, reason, bytes, now)
}

// endOneLocked removes one entry and records its tombstone.
func (t *offerTable) endOneLocked(entry *offerEntry, now time.Time) {
	if _, ok := t.entries[entry.key]; !ok {
		return
	}
	delete(t.entries, entry.key)
	t.unlinkLocalLocked(entry.local, entry.key.offerID, entry)
	t.addTombstoneLocked(entry, now)
}

// pairedLocalLocked returns the other direction's entry of a local transfer.
func (t *offerTable) pairedLocalLocked(entry *offerEntry) *offerEntry {
	if entry.pairedLocal == "" || entry.pairedLocal == entry.local {
		return nil
	}
	want := outgoing
	if entry.key.dir == outgoing {
		want = incoming
	}
	rec, ok := t.heldByLocalLocked(entry.pairedLocal, entry.key.offerID)
	if !ok || rec.entry == nil || rec.entry.key.dir != want {
		return nil
	}
	return rec.entry
}

// addTombstoneLocked records entry's ended offer id and enforces the caps.
func (t *offerTable) addTombstoneLocked(entry *offerEntry, now time.Time) {
	retention := t.retention
	if retention == nil {
		retention = tombstoneRetention
	}
	tomb := &offerTombstone{
		key:       entry.key,
		offerID:   entry.key.offerID,
		local:     entry.local,
		messageID: entry.messageID,
		expires:   now.Add(retention()),
	}
	t.tombstones[tomb.key] = tomb
	t.tombOrder = append(t.tombOrder, tomb)
	t.tombBySide[entry.key.side]++
	t.linkLocalLocked(entry.local, entry.key.offerID, &offerRecord{tomb: tomb})
	t.pruneTombstonesLocked(now)
}

// pruneTombstonesLocked drops expired tombstones and the oldest ones over a cap.
func (t *offerTable) pruneTombstonesLocked(now time.Time) {
	kept := t.tombOrder[:0]
	for _, tomb := range t.tombOrder {
		if !tomb.expires.After(now) {
			t.dropTombstoneLocked(tomb)
			continue
		}
		kept = append(kept, tomb)
	}
	t.tombOrder = kept
	for len(t.tombstones) > maxTombstones || t.anySideOverCapLocked() {
		if len(t.tombOrder) == 0 {
			break
		}
		oldest := t.tombOrder[0]
		t.tombOrder = t.tombOrder[1:]
		t.dropTombstoneLocked(oldest)
	}
}

func (t *offerTable) anySideOverCapLocked() bool {
	for _, n := range t.tombBySide {
		if n > maxTombstonesPerSide {
			return true
		}
	}
	return false
}

// dropTombstoneLocked removes a tombstone from every index.
func (t *offerTable) dropTombstoneLocked(tomb *offerTombstone) {
	if held, ok := t.tombstones[tomb.key]; !ok || held != tomb {
		return
	}
	delete(t.tombstones, tomb.key)
	if n := t.tombBySide[tomb.key.side]; n > 1 {
		t.tombBySide[tomb.key.side] = n - 1
	} else {
		delete(t.tombBySide, tomb.key.side)
	}
	t.unlinkLocalRecordLocked(tomb.local, tomb.key.offerID, tomb)
}

// heldByLocalLocked returns the record holding offerID for local.
func (t *offerTable) heldByLocalLocked(local AgentID, offerID string) (*offerRecord, bool) {
	if m := t.localIDs[local]; m != nil {
		rec, ok := m[offerID]
		return rec, ok
	}
	return nil, false
}

func (t *offerTable) linkLocalLocked(local AgentID, offerID string, rec *offerRecord) {
	m := t.localIDs[local]
	if m == nil {
		m = make(map[string]*offerRecord)
		t.localIDs[local] = m
	}
	m[offerID] = rec
}

func (t *offerTable) unlinkLocalLocked(local AgentID, offerID string, entry *offerEntry) {
	if rec, ok := t.heldByLocalLocked(local, offerID); ok && rec.entry == entry {
		t.unlinkLocalRecordLocked(local, offerID, entry)
	}
}

func (t *offerTable) unlinkLocalRecordLocked(local AgentID, offerID string, holder any) {
	m := t.localIDs[local]
	if m == nil {
		return
	}
	rec, ok := m[offerID]
	if !ok {
		return
	}
	switch h := holder.(type) {
	case *offerEntry:
		if rec.entry != h {
			return
		}
	case *offerTombstone:
		if rec.tomb != h {
			return
		}
	}
	delete(m, offerID)
	if len(m) == 0 {
		delete(t.localIDs, local)
	}
}

// logFinished writes one run log line for an ended entry and never a file path,
// name or content.
func (t *offerTable) logFinished(entry *offerEntry, outcome, reason string, bytes uint64, now time.Time) {
	logger := t.log
	if logger == nil {
		logger = slog.Default()
	}
	sender, target := entry.other, entry.localAddress
	if entry.key.dir == outgoing {
		sender, target = entry.localAddress, entry.other
	}
	path := "local"
	if entry.key.side != localOfferSide && t.pathOf != nil {
		path = t.pathOf(entry.key.side)
	}
	duration := now.Sub(entry.offeredAt)
	if duration < 0 {
		duration = 0
	}
	logger.Info(EvFileTransferFinished,
		"offer_id", entry.key.offerID,
		"sender", sender,
		"target", target,
		"delivery", entry.delivery,
		"size", entry.size,
		"path", path,
		"outcome", outcome,
		"reason", reason,
		"bytes", bytes,
		"duration_ms", duration.Milliseconds(),
	)
}

// snapshotEntry returns a copy so a caller cannot mutate the table's entry.
func snapshotEntry(e *offerEntry) *offerEntry {
	c := *e
	return &c
}

// discard ends an entry and its local pair without writing a run log line: it
// undoes an admitted offer whose delivery failed before it became a transfer.
func (t *offerTable) discard(k offerKey, now time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	entry, ok := t.entries[k]
	if !ok {
		return
	}
	paired := t.pairedLocalLocked(entry)
	t.endOneLocked(entry, now)
	if paired != nil {
		t.endOneLocked(paired, now)
	}
}

// kindSideCheck reports whether a non-offer message may be sent by its side: a
// content comes from the offering side, an accept or decline from the receiving
// side, and a result from the side its outcome and reason allow (the "Sent by"
// table of design-broker.md). sourceIsLocal is true for a local agent's Send and
// false for a peer's DeliverRequest.
func kindSideCheck(m *localpb.FileMessage, entry offerEntry, sourceIsLocal bool) bool {
	offeringLocal := entry.key.dir == outgoing
	senderIsOffering := sourceIsLocal == offeringLocal
	switch kind := m.GetKind().(type) {
	case *localpb.FileMessage_Content:
		return senderIsOffering
	case *localpb.FileMessage_Accept, *localpb.FileMessage_Decline:
		return !senderIsOffering
	case *localpb.FileMessage_Result:
		switch kind.Result.GetOutcome() {
		case "completed":
			return !senderIsOffering
		case "failed":
			switch kind.Result.GetReason() {
			case "source_changed":
				return senderIsOffering
			case "token_rejected", "size_mismatch", "checksum_mismatch", "write_failed", "no_space":
				return !senderIsOffering
			default:
				return true // connection_lost or protocol_error: either side
			}
		default:
			return true // expired or cancelled: either side
		}
	case *localpb.FileMessage_Offer:
		return true
	default:
		return false
	}
}

// parseOfferSide returns the peer fingerprint a side names, or false for the
// local side and a malformed side.
func parseOfferSide(side offerSide) (pairing.Fingerprint, bool) {
	if side == localOfferSide {
		return pairing.Fingerprint{}, false
	}
	raw, err := hex.DecodeString(string(side))
	if err != nil || len(raw) != 32 {
		return pairing.Fingerprint{}, false
	}
	var fp pairing.Fingerprint
	copy(fp[:], raw)
	return fp, true
}
