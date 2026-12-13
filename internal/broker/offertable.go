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
// tombstone for every ended offer id.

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
	accountKey     uint32 // the account share this offer is charged to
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
	// same id goes out again after delivery_unknown.
	messageID string
	// answerMsgID and answerKind record the answer that moved this entry, so a
	// resend of that answer under the same message id is accepted in the new
	// state.
	answerMsgID string
	answerKind  string
	// reported marks the adapter report kinds the Broker accepted for this
	// offer, so each kind is recorded at most once.
	reported map[string]bool
}

const (
	offerStateOffered  = "offered"
	offerStateAccepted = "accepted"
)

var errOfferConflict = errors.New("offer id already held")

const (
	maxOffersPerAgentDir        = 64
	maxIncomingPerSendingBroker = 8
	maxIncomingPerPeerBroker    = 256
	maxOutgoingPerPeerBroker    = 256
	maxOffersPerAccount         = 256
	maxOffersTotal              = 4096
)

type offerCap uint8

const (
	capAgentOutgoing offerCap = iota + 1
	capAgentIncoming
	capSendingBrokerPerAgent
	capPeerIncoming
	capPeerOutgoing
	capAccount
	capTotal
)

func (c offerCap) String() string {
	switch c {
	case capAgentOutgoing:
		return "agent outgoing"
	case capAgentIncoming:
		return "agent incoming"
	case capSendingBrokerPerAgent:
		return "sending Broker per agent"
	case capPeerIncoming:
		return "peer incoming"
	case capPeerOutgoing:
		return "peer outgoing"
	case capAccount:
		return "account"
	case capTotal:
		return "total"
	}
	return "unknown"
}

// incomingOnly reports whether the cap can only be met by a receiving entry.
func (c offerCap) incomingOnly() bool {
	switch c {
	case capAgentIncoming, capSendingBrokerPerAgent, capPeerIncoming:
		return true
	}
	return false
}

// offerCapError reports an offer refused for meeting a cap; unlike
// errOfferConflict it is answered busy with no audit record.
type offerCapError struct{ cap offerCap }

func (e *offerCapError) Error() string { return "offer cap reached: " + e.cap.String() }

// offerRuleError names the member a message broke against the offer table.
type offerRuleError struct{ member string }

func (e *offerRuleError) Error() string { return "offer table rule: " + e.member }

// answerKindName names the answer a message is, or "" for an offer.
func answerKindName(m *localpb.FileMessage) string {
	switch m.GetKind().(type) {
	case *localpb.FileMessage_Accept:
		return "accept"
	case *localpb.FileMessage_Decline:
		return "decline"
	case *localpb.FileMessage_Content:
		return "content"
	case *localpb.FileMessage_Result:
		return "result"
	}
	return ""
}

// Tombstone limits: an ended offer's tombstone is kept for an hour, at most
// 4096 per peer side and 65536 per Broker. The two caps are variables only so
// tests can lower them.
const defaultTombstoneRetention = time.Hour

var (
	maxTombstonesPerSide = 4096
	maxTombstones        = 65536
)

// offerRecord is one holder of an offer id: an open entry or a tombstone.
type offerRecord struct {
	entry *offerEntry
	tomb  *offerTombstone
}

// offerTombstone is the record of an ended offer id.
type offerTombstone struct {
	key        offerKey
	offerID    string
	local      AgentID
	other      string
	messageID  string
	answerKind string
	expires    time.Time
}

// offerSettings reads the file settings the table uses.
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

// finishedTransfer is one ended entry's run log line, recorded under the lock
// and written after it is released.
type finishedTransfer struct {
	offerID  string
	side     offerSide
	sender   string
	target   string
	delivery string
	size     uint64
	bytes    uint64
	outcome  string
	reason   string
	duration time.Duration
}

// offerTable is protected by mu, which sits below Broker.mu. The lock is held
// only to read or change entries; no link, audit or logger call happens under it.
type offerTable struct {
	mu         sync.Mutex
	entries    map[offerKey]*offerEntry
	tombstones map[offerKey]*offerTombstone
	localIDs   map[AgentID]map[string]*offerRecord
	bySide     map[offerSide]map[string][]*offerRecord
	tombOrder  []*offerTombstone
	tombBySide map[offerSide]int
	// pending holds the entries an in-flight decline or result ended, so they
	// keep counting toward the caps until the hand-off's result is determined.
	pending       []*offerEntry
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
		bySide:        make(map[offerSide]map[string][]*offerRecord),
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
// expires_in_ms, capped by this Broker's files.offer_lifetime.
func (t *offerTable) offeredUntil(now time.Time, expiresMS uint64) time.Time {
	d := durationFromMillis(expiresMS)
	if life := t.offerLifetime(); life > 0 && d > life {
		d = life
	}
	return now.Add(d)
}

// admit adds an offered entry unless its id is already held for the same peer
// side, by the entry's local agent, or by a local target, with the local pair's
// counterpart excepted.
func (t *offerTable) admit(e offerEntry, now time.Time) error {
	t.mu.Lock()
	var finished []finishedTransfer
	t.expireLocked(now, &finished)
	err := t.admitLocked(e, now)
	t.mu.Unlock()
	t.logAll(finished)
	return err
}

// admitPair adds a local transfer's outgoing and receiving entries in one hold
// of the table's mutex. When the receiving entry is refused, the outgoing one is
// ended as a discard would end it, so a refused pair leaves no open entry.
func (t *offerTable) admitPair(out, in offerEntry, now time.Time) error {
	t.mu.Lock()
	var finished []finishedTransfer
	t.expireLocked(now, &finished)
	err := t.admitLocked(out, now)
	if err == nil {
		if err = t.admitLocked(in, now); err != nil {
			if entry, ok := t.entries[out.key]; ok {
				t.endOneLocked(entry, now)
			}
		}
	}
	t.mu.Unlock()
	t.logAll(finished)
	return err
}

func (t *offerTable) admitLocked(e offerEntry, now time.Time) error {
	if _, ok := t.entries[e.key]; ok {
		return errOfferConflict
	}
	if _, ok := t.tombstones[e.key]; ok {
		return errOfferConflict
	}
	if t.sideConflictLocked(e) {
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

	if met := t.capReachedLocked(e); met != 0 {
		return &offerCapError{cap: met}
	}

	if e.state == "" {
		e.state = offerStateOffered
	}
	if e.offeredAt.IsZero() {
		e.offeredAt = now
	}
	entry := e
	t.entries[entry.key] = &entry
	rec := &offerRecord{entry: &entry}
	t.linkLocalLocked(entry.local, entry.key.offerID, rec)
	t.linkSideLocked(entry.key.side, entry.key.offerID, rec)
	return nil
}

// countsTowardAccount reports whether an entry counts toward an account share
// and the Broker's total; a local transfer's receiving entry rides on its
// outgoing entry, so the transfer counts once.
func countsTowardAccount(e *offerEntry) bool {
	return e.key.side != localOfferSide || e.key.dir != incoming || e.pairedLocal == ""
}

// offerUsage holds the open-offer counts a candidate entry is checked against.
type offerUsage struct {
	agentOut, agentIn         int
	brokerIn, peerIn, peerOut int
	account, total            int
}

func (u *offerUsage) add(x *offerEntry, e offerEntry) {
	if countsTowardAccount(x) {
		u.total++
		if x.accountKey == e.accountKey {
			u.account++
		}
	}
	switch x.key.dir {
	case outgoing:
		if x.local == e.local {
			u.agentOut++
		}
		if e.key.side != localOfferSide && x.key.side == e.key.side {
			u.peerOut++
		}
	case incoming:
		if x.local == e.local {
			u.agentIn++
		}
		if e.key.side != localOfferSide && x.key.side == e.key.side {
			u.peerIn++
			if x.local == e.local {
				u.brokerIn++
			}
		}
	}
}

func (u offerUsage) reached(e offerEntry) offerCap {
	if e.key.dir == outgoing {
		switch {
		case u.agentOut >= maxOffersPerAgentDir:
			return capAgentOutgoing
		case e.key.side != localOfferSide && u.peerOut >= maxOutgoingPerPeerBroker:
			return capPeerOutgoing
		case u.account >= maxOffersPerAccount:
			return capAccount
		case u.total >= offerTotalCap():
			return capTotal
		}
		return 0
	}
	if u.agentIn >= maxOffersPerAgentDir {
		return capAgentIncoming
	}
	if e.key.side != localOfferSide {
		switch {
		case u.brokerIn >= maxIncomingPerSendingBroker:
			return capSendingBrokerPerAgent
		case u.peerIn >= maxIncomingPerPeerBroker:
			return capPeerIncoming
		case u.account >= maxOffersPerAccount:
			return capAccount
		case u.total >= offerTotalCap():
			return capTotal
		}
	}
	return 0
}

// capReachedLocked returns the first cap e would meet, or 0, reading the counts
// from the open entries and the entries whose answer is in flight.
func (t *offerTable) capReachedLocked(e offerEntry) offerCap {
	if e.key.dir == incoming && noIncomingOfferCaps() {
		return 0
	}
	var u offerUsage
	for _, x := range t.entries {
		u.add(x, e)
	}
	for _, x := range t.pending {
		u.add(x, e)
	}
	return u.reached(e)
}

// resumable reports whether k holds an entry admitted under messageID, so a
// resend after delivery_unknown goes out again without a second admission.
func (t *offerTable) resumable(k offerKey, messageID string) bool {
	t.mu.Lock()
	var finished []finishedTransfer
	t.expireLocked(t.now(), &finished)
	entry, ok := t.entries[k]
	res := ok && entry.messageID == messageID
	t.mu.Unlock()
	t.logAll(finished)
	return res
}

// resumableAnswer reports whether the entry was moved by the same answer under
// the same message id, so a resend is accepted in the new state.
func (t *offerTable) resumableAnswer(local AgentID, offerID, other, msgID, kind string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	rec, ok := t.heldByLocalLocked(local, offerID)
	if !ok {
		return false
	}
	if rec.entry != nil {
		return rec.entry.other == other && rec.entry.answerMsgID == msgID && rec.entry.answerKind == kind
	}
	return rec.tomb.other == other && rec.tomb.messageID == msgID && rec.tomb.answerKind == kind
}

// prepareAnswer validates an answer and moves its entry at the start of the
// hand-off, so a message that follows it at once finds the new state. It returns
// the entry's state before the move, and the paired entry's, for revoke after a
// definite failure.
func (t *offerTable) prepareAnswer(local AgentID, offerID, other string, m *localpb.FileMessage, sourceIsLocal bool, msgID string, now time.Time) (pre, paired *offerEntry, finish *finishedTransfer, failed string) {
	t.mu.Lock()
	var finished []finishedTransfer
	t.expireLocked(now, &finished)
	rec, ok := t.heldByLocalLocked(local, offerID)
	switch {
	case !ok || rec.entry == nil:
		failed = "offer_id"
	case rec.entry.other != other:
		failed = "offer_id"
	case !kindSideCheck(m, *rec.entry, sourceIsLocal):
		failed = "kind"
	default:
		failed = validateAnswerLocked(m, rec.entry)
	}
	if failed == "" {
		entry := rec.entry
		switch k := m.GetKind().(type) {
		case *localpb.FileMessage_Accept:
			pre = snapshotEntry(entry)
			if p := t.pairedLocalLocked(entry); p != nil {
				paired = snapshotEntry(p)
			}
			entry.answerMsgID = msgID
			entry.answerKind = answerKindName(m)
			entry.state = offerStateAccepted
			entry.acceptedAt = now
			entry.lastToReceiver = now
			t.mirrorAcceptedLocked(entry, now)
		case *localpb.FileMessage_Decline:
			pre = snapshotEntry(entry)
			if p := t.pairedLocalLocked(entry); p != nil {
				paired = snapshotEntry(p)
			}
			entry.answerMsgID = msgID
			entry.answerKind = answerKindName(m)
			finish = t.endFinalLocked(entry, "declined", k.Decline.GetReason(), 0, now)
			t.reservePendingLocked(pre, paired)
		case *localpb.FileMessage_Result:
			pre = snapshotEntry(entry)
			if p := t.pairedLocalLocked(entry); p != nil {
				paired = snapshotEntry(p)
			}
			entry.answerMsgID = msgID
			entry.answerKind = answerKindName(m)
			finish = t.endFinalLocked(entry, k.Result.GetOutcome(), k.Result.GetReason(), k.Result.GetBytes(), now)
			t.reservePendingLocked(pre, paired)
		case *localpb.FileMessage_Content:
			// Content changes no state and records no answer, so it never
			// overrides the answer that accepted the offer.
		}
	}
	t.mu.Unlock()
	t.logAll(finished)
	return pre, paired, finish, failed
}

// endsOwnEntry reports whether an answer of this kind ends its own entry, so
// only it is restored from, or cancelled through, its tombstone.
func endsOwnEntry(kind string) bool {
	return kind == "decline" || kind == "result"
}

// cancelAnswer ends the transfer an answer moved, after its target left before
// the answer reached it. The tombstones the answer left are rewritten to record
// the transfer's end rather than the answer, so a resend of the answer is not
// taken for the one that ended it, and the run log record is returned for the
// caller to write once. An answer that does not end its own entry is left to
// the registration's end, which already ended its entries and wrote their line.
func (t *offerTable) cancelAnswer(pre, paired *offerEntry, msgID, kind string, now time.Time) *finishedTransfer {
	if pre == nil || !endsOwnEntry(kind) {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, e := range []*offerEntry{pre, paired} {
		if e == nil {
			continue
		}
		if tomb, ok := t.tombstones[e.key]; ok && tomb.messageID == msgID && tomb.answerKind == kind {
			tomb.messageID = e.messageID
			tomb.answerKind = ""
		}
	}
	f := t.finishRecord(pre, "cancelled", "cancelled", 0, now)
	t.dropPendingLocked(pre)
	t.dropPendingLocked(paired)
	return &f
}

// reservePendingLocked keeps the entries an in-flight decline or result ended
// counting toward the caps until the hand-off's result is determined.
func (t *offerTable) reservePendingLocked(recs ...*offerEntry) {
	for _, rec := range recs {
		if rec != nil {
			t.pending = append(t.pending, rec)
		}
	}
}

// dropPendingLocked releases one entry's in-flight reservation.
func (t *offerTable) dropPendingLocked(rec *offerEntry) {
	if rec == nil {
		return
	}
	for i, held := range t.pending {
		if held == rec {
			t.pending = append(t.pending[:i], t.pending[i+1:]...)
			return
		}
	}
}

// completeEnd releases the reservation an ended entry's answer held, once its
// hand-off succeeded or its outcome became unknown; the tombstone remains.
func (t *offerTable) completeEnd(pre, paired *offerEntry) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.dropPendingLocked(pre)
	t.dropPendingLocked(paired)
}

// revoke restores an entry and its local pair to their state before an answer
// moved them, when that answer's hand-off failed definitely.
func (t *offerTable) revoke(pre, paired *offerEntry, msgID, kind string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.restoreLocked(pre, msgID, kind)
	t.restoreLocked(paired, msgID, kind)
	t.dropPendingLocked(pre)
	t.dropPendingLocked(paired)
}

func (t *offerTable) restoreLocked(pre *offerEntry, msgID, kind string) {
	if pre == nil {
		return
	}
	if entry, ok := t.entries[pre.key]; ok {
		if entry.answerMsgID != msgID || entry.answerKind != kind {
			return
		}
		*entry = *pre
		return
	}
	// Only a decline or a result ends its own entry, so only they may be
	// restored from a tombstone. An entry ended by a registration's end, by
	// expiry or by cancellation is never restored.
	if !endsOwnEntry(kind) {
		return
	}
	tomb, ok := t.tombstones[pre.key]
	if !ok || tomb.messageID != msgID || tomb.answerKind != kind {
		return
	}
	t.dropTombstoneLocked(tomb)
	e := *pre
	t.entries[e.key] = &e
	rec := &offerRecord{entry: &e}
	t.linkLocalLocked(e.local, e.key.offerID, rec)
	t.linkSideLocked(e.key.side, e.key.offerID, rec)
}

// validateAnswerLocked checks an answer's state and members against the entry.
func validateAnswerLocked(m *localpb.FileMessage, entry *offerEntry) string {
	switch kind := m.GetKind().(type) {
	case *localpb.FileMessage_Accept:
		if entry.state != offerStateOffered {
			return "offer"
		}
		if entry.delivery == "channel" {
			if len(kind.Accept.GetKey()) != 32 {
				return "key"
			}
		} else if len(kind.Accept.GetKey()) != 0 {
			return "key"
		}
	case *localpb.FileMessage_Decline:
		if entry.state != offerStateOffered {
			return "offer"
		}
	case *localpb.FileMessage_Content:
		if entry.state != offerStateAccepted {
			return "offer"
		}
		if member := contentMatchMember(m.GetContent(), entry); member != "" {
			return member
		}
	case *localpb.FileMessage_Result:
		switch entry.state {
		case offerStateAccepted:
		case offerStateOffered:
			if !resultEndsOffered(kind.Result) {
				return "offer"
			}
		default:
			return "offer"
		}
	default:
		return "kind"
	}
	return ""
}

// resultEndsOffered reports whether a result's outcome may end an entry that is
// still offered: a cancellation or expiry from either side, or the sending
// side's failure before any content.
func resultEndsOffered(r *localpb.FileResult) bool {
	switch r.GetOutcome() {
	case "cancelled", "expired":
		return true
	case "failed":
		switch r.GetReason() {
		case "connection_lost", "protocol_error", "source_changed":
			return true
		}
	}
	return false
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

// sideConflictLocked reports whether the offer id is held for the same peer
// side, except by the local pair's counterpart.
func (t *offerTable) sideConflictLocked(e offerEntry) bool {
	recs := t.bySide[e.key.side][e.key.offerID]
	if len(recs) == 0 {
		return false
	}
	if e.key.side == localOfferSide && e.pairedLocal != "" && len(recs) == 1 {
		ent := recs[0].entry
		if ent != nil && ent.local == e.pairedLocal && ent.pairedLocal == e.local && ent.key.dir != e.key.dir {
			return false
		}
	}
	return true
}

// acceptedFor returns the accepted entry of local with other and offerID.
func (t *offerTable) acceptedFor(local AgentID, other, offerID string) (*offerEntry, bool) {
	t.mu.Lock()
	var finished []finishedTransfer
	t.expireLocked(t.now(), &finished)
	rec, ok := t.heldByLocalLocked(local, offerID)
	var snap *offerEntry
	if ok && rec.entry != nil && rec.entry.state == offerStateAccepted && rec.entry.other == other {
		snap = snapshotEntry(rec.entry)
	}
	t.mu.Unlock()
	t.logAll(finished)
	return snap, snap != nil
}

// claimReport marks the adapter report kind reported once for the accepted
// incoming entry of local and offerID, returning a snapshot of it. It reports
// false for an offer the table does not hold that way or a kind already
// reported for it.
func (t *offerTable) claimReport(local AgentID, offerID, kind string) (*offerEntry, bool) {
	t.mu.Lock()
	var finished []finishedTransfer
	t.expireLocked(t.now(), &finished)
	rec, ok := t.heldByLocalLocked(local, offerID)
	var snap *offerEntry
	if ok && rec.entry != nil {
		entry := rec.entry
		if entry.key.dir == incoming && entry.state == offerStateAccepted {
			if entry.reported == nil {
				entry.reported = make(map[string]bool)
			}
			if !entry.reported[kind] {
				entry.reported[kind] = true
				snap = snapshotEntry(entry)
			}
		}
	}
	t.mu.Unlock()
	t.logAll(finished)
	return snap, snap != nil
}

// passedToReceiver records that a record passed toward the receiving agent,
// resetting the resume clock of both entries of a local transfer.
func (t *offerTable) passedToReceiver(k offerKey, now time.Time) {
	t.mu.Lock()
	var finished []finishedTransfer
	t.expireLocked(now, &finished)
	if entry, ok := t.entries[k]; ok {
		entry.lastToReceiver = now
		if paired := t.pairedLocalLocked(entry); paired != nil {
			paired.lastToReceiver = now
		}
	}
	t.mu.Unlock()
	t.logAll(finished)
}

// endAgent ends every entry of local, keeping a tombstone for each; a local
// transfer's paired entry ends with it.
func (t *offerTable) endAgent(local AgentID, now time.Time) {
	t.mu.Lock()
	var finished []finishedTransfer
	t.expireLocked(now, &finished)
	for _, entry := range t.entriesOfLocalLocked(local) {
		t.endLocked(entry, "cancelled", "cancelled", 0, now, &finished)
	}
	t.mu.Unlock()
	t.logAll(finished)
}

// discard ends an entry and its local pair without a run log line: it undoes an
// admitted offer whose delivery failed before it became a transfer.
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
func (t *offerTable) expireLocked(now time.Time, finished *[]finishedTransfer) {
	t.pruneTombstonesLocked(now)
	for _, entry := range t.entries {
		if now.Before(t.deadlineLocked(entry)) {
			continue
		}
		t.endLocked(entry, "expired", "expired", 0, now, finished)
	}
}

// deadlineLocked returns when entry ends by its own clocks.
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

// maxDuration is the largest time.Duration; derived durations saturate there.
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
	paired.answerMsgID = entry.answerMsgID
	paired.answerKind = entry.answerKind
}

// endLocked ends entry with a tombstone, ends the paired entry of a local
// transfer, and records one run log line.
func (t *offerTable) endLocked(entry *offerEntry, outcome, reason string, bytes uint64, now time.Time, finished *[]finishedTransfer) {
	if f := t.endFinalLocked(entry, outcome, reason, bytes, now); f != nil {
		*finished = append(*finished, *f)
	}
}

// endFinalLocked ends entry and its local pair and returns the run log record,
// without recording it; the caller writes it once the end is final.
func (t *offerTable) endFinalLocked(entry *offerEntry, outcome, reason string, bytes uint64, now time.Time) *finishedTransfer {
	if _, ok := t.entries[entry.key]; !ok {
		return nil
	}
	paired := t.pairedLocalLocked(entry)
	t.endOneLocked(entry, now)
	if paired != nil {
		paired.answerMsgID = entry.answerMsgID
		paired.answerKind = entry.answerKind
		t.endOneLocked(paired, now)
	}
	f := t.finishRecord(entry, outcome, reason, bytes, now)
	return &f
}

// endOneLocked removes one entry and records its tombstone.
func (t *offerTable) endOneLocked(entry *offerEntry, now time.Time) {
	if _, ok := t.entries[entry.key]; !ok {
		return
	}
	delete(t.entries, entry.key)
	t.unlinkLocalLocked(entry.local, entry.key.offerID, entry)
	t.unlinkSideLocked(entry.key.side, entry.key.offerID, entry)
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
	messageID, answerKind := entry.messageID, ""
	if entry.answerKind != "" {
		messageID = entry.answerMsgID
		answerKind = entry.answerKind
	}
	tomb := &offerTombstone{
		key:        entry.key,
		offerID:    entry.key.offerID,
		local:      entry.local,
		other:      entry.other,
		messageID:  messageID,
		answerKind: answerKind,
		expires:    now.Add(retention()),
	}
	t.tombstones[tomb.key] = tomb
	t.tombOrder = append(t.tombOrder, tomb)
	t.tombBySide[entry.key.side]++
	rec := &offerRecord{tomb: tomb}
	t.linkLocalLocked(entry.local, entry.key.offerID, rec)
	t.linkSideLocked(entry.key.side, entry.key.offerID, rec)
	t.pruneTombstonesLocked(now)
}

// pruneTombstonesLocked drops expired tombstones, then each side's oldest while
// that side is over its cap, then the oldest overall while the total is over. It
// rebuilds the order in at most three passes, so its cost is linear in the
// tombstones held rather than one lookup per drop.
func (t *offerTable) pruneTombstonesLocked(now time.Time) {
	live := t.tombOrder[:0]
	for _, tomb := range t.tombOrder {
		if !tomb.expires.After(now) {
			t.dropTombstoneMapsLocked(tomb)
			continue
		}
		live = append(live, tomb)
	}
	overSide := false
	for _, n := range t.tombBySide {
		if n > maxTombstonesPerSide {
			overSide = true
			break
		}
	}
	if overSide {
		drop := make(map[offerSide]int, len(t.tombBySide))
		for side, n := range t.tombBySide {
			if n > maxTombstonesPerSide {
				drop[side] = n - maxTombstonesPerSide
			}
		}
		kept := live[:0]
		for _, tomb := range live {
			if drop[tomb.key.side] > 0 {
				drop[tomb.key.side]--
				t.dropTombstoneMapsLocked(tomb)
				continue
			}
			kept = append(kept, tomb)
		}
		live = kept
	}
	if overTotal := len(live) - maxTombstones; overTotal > 0 {
		for _, tomb := range live[:overTotal] {
			t.dropTombstoneMapsLocked(tomb)
		}
		live = live[overTotal:]
	}
	t.tombOrder = live
}

// dropTombstoneMapsLocked removes a tombstone from the maps and indices that
// resolve it, leaving the drop order to the caller.
func (t *offerTable) dropTombstoneMapsLocked(tomb *offerTombstone) {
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
	t.unlinkSideLocked(tomb.key.side, tomb.key.offerID, tomb)
}

// dropTombstoneLocked removes a tombstone from every index, the drop order
// included.
func (t *offerTable) dropTombstoneLocked(tomb *offerTombstone) {
	if held, ok := t.tombstones[tomb.key]; !ok || held != tomb {
		return
	}
	t.dropTombstoneMapsLocked(tomb)
	t.removeFromTombOrderLocked(tomb)
}

// removeFromTombOrderLocked takes a tombstone out of the drop order, so a
// dropped tombstone is never counted for a cap.
func (t *offerTable) removeFromTombOrderLocked(tomb *offerTombstone) {
	for i, held := range t.tombOrder {
		if held == tomb {
			t.tombOrder = append(t.tombOrder[:i], t.tombOrder[i+1:]...)
			return
		}
	}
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

func (t *offerTable) linkSideLocked(side offerSide, offerID string, rec *offerRecord) {
	m := t.bySide[side]
	if m == nil {
		m = make(map[string][]*offerRecord)
		t.bySide[side] = m
	}
	m[offerID] = append(m[offerID], rec)
}

func (t *offerTable) unlinkSideLocked(side offerSide, offerID string, holder any) {
	m := t.bySide[side]
	if m == nil {
		return
	}
	recs := m[offerID]
	for i, rec := range recs {
		match := false
		switch h := holder.(type) {
		case *offerEntry:
			match = rec.entry == h
		case *offerTombstone:
			match = rec.tomb == h
		}
		if !match {
			continue
		}
		recs = append(recs[:i], recs[i+1:]...)
		break
	}
	if len(recs) == 0 {
		delete(m, offerID)
	} else {
		m[offerID] = recs
	}
	if len(m) == 0 {
		delete(t.bySide, side)
	}
}

// finishRecord captures one ended entry for the run log.
func (t *offerTable) finishRecord(entry *offerEntry, outcome, reason string, bytes uint64, now time.Time) finishedTransfer {
	sender, target := entry.other, entry.localAddress
	if entry.key.dir == outgoing {
		sender, target = entry.localAddress, entry.other
	}
	duration := now.Sub(entry.offeredAt)
	if duration < 0 {
		duration = 0
	}
	return finishedTransfer{
		offerID:  entry.key.offerID,
		side:     entry.key.side,
		sender:   sender,
		target:   target,
		delivery: entry.delivery,
		size:     entry.size,
		bytes:    bytes,
		outcome:  outcome,
		reason:   reason,
		duration: duration,
	}
}

// logAll writes the run log line of each finished transfer, outside the table's
// lock.
func (t *offerTable) logAll(finished []finishedTransfer) {
	for _, f := range finished {
		t.logFinished(f)
	}
}

func (t *offerTable) logFinished(f finishedTransfer) {
	logger := t.log
	if logger == nil {
		logger = slog.Default()
	}
	path := "local"
	if f.side != localOfferSide && t.pathOf != nil {
		path = t.pathOf(f.side)
	}
	logger.Info(EvFileTransferFinished,
		"offer_id", f.offerID,
		"sender", f.sender,
		"target", f.target,
		"delivery", f.delivery,
		"size", f.size,
		"path", path,
		"outcome", f.outcome,
		"reason", f.reason,
		"bytes", f.bytes,
		"duration_ms", f.duration.Milliseconds(),
	)
}

// snapshotEntry returns a copy so a caller cannot mutate the table's entry.
func snapshotEntry(e *offerEntry) *offerEntry {
	c := *e
	return &c
}

// kindSideCheck reports whether a non-offer message may be sent by its side.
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
