package broker

import (
	"encoding/hex"
	"errors"
	"log/slog"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/internal/link"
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
	key          offerKey
	local        AgentID
	localAddress string
	accountKey   uint32 // the account share this offer is charged to
	other        string // the other agent's unique address with its Broker's full 64-digit fingerprint
	delivery     string // "inline" or "channel"
	size         uint64
	name         string // the offered name's replacement form
	mediaType    string // the offer's media type
	state        string // "offered" or "accepted"
	offeredAt    time.Time
	acceptedAt   time.Time
	// lastToReceiver is the latest progress of the transfer: the accept time, a
	// record's arrival at the Broker, or the end of a wait for bandwidth tokens.
	lastToReceiver time.Time
	offersUntil    time.Time
	// path is how the transfer's last file-transfer connection ran: "direct",
	// "relayed" or "local"; empty before it joins and for an inline transfer.
	path string
	// end is closed when the entry ends, carrying the outcome, so a joined
	// transfer ends with it.
	end *transferEnd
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
	// directCopy records that the receiver asked for a direct copy and both
	// parties were eligible on this Broker, so the transfer may report
	// source_changed from the receiving side and verified progress.
	directCopy bool
	// directTransport records that the Broker handed the two adapters a direct
	// socketpair for this transfer.
	directTransport bool
	// directVerified is the highest verified offset a direct-copy or
	// direct-transport receiver reported to the Broker.
	directVerified uint64
	// removedHolder carries the holders of the local agent when it left the
	// table, copied to its tombstone.
	removedHolder    agentHolder
	hasRemovedHolder bool
}

const (
	offerStateOffered  = "offered"
	offerStateAccepted = "accepted"
)

// offerExpiryGrace is how long an offered entry stays held after its offer
// deadline as an expiring entry, so a late expiry from either side is answered
// without a refusal.
const offerExpiryGrace = 30 * time.Second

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

// transferEnd is closed when an entry ends, carrying the outcome a joined
// transfer reads after the channel closes and how its stream must end.
type transferEnd struct {
	done    chan struct{}
	outcome string
	kind    transferEndKind
	once    sync.Once
}

// transferEndKind tells a joined transfer how its stream ends.
type transferEndKind uint8

const (
	// endLost ends the stream as connection_lost: a completed or failed
	// transfer, an unregister, a discard, the Broker closing.
	endLost transferEndKind = iota
	// endCancelled ends the stream as Canceled.
	endCancelled
	// endExpired ends the stream as DeadlineExceeded.
	endExpired
)

func (e *transferEnd) end(outcome string, kind transferEndKind) {
	e.once.Do(func() {
		e.outcome = outcome
		e.kind = kind
		close(e.done)
	})
}

// status returns the status a joined stream ends with after the entry ended.
func (e *transferEnd) status() error {
	switch e.kind {
	case endCancelled:
		return status.Error(codes.Canceled, "the offer was cancelled")
	case endExpired:
		return status.Error(codes.DeadlineExceeded, "the offer expired")
	default:
		return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST, "the offer ended (%s)", e.outcome))
	}
}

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
	key             offerKey
	offerID         string
	local           AgentID
	other           string
	messageID       string
	answerKind      string
	expires         time.Time
	directCopy      bool
	directTransport bool
	// holder is the receiving agent's holders when it unregistered, so only its
	// adapter can read the ended status of a direct-copy offer after unregister.
	holder    agentHolder
	hasHolder bool
	// end carries how the entry ended, so a late progress report returns the
	// ended status of a direct-copy offer that is already gone from the table.
	end *transferEnd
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

func (s offerSettings) bandwidth() float64 {
	v, err := s.cfg.Get("files.bandwidth")
	if err != nil || v.Int <= 0 {
		return fileBandwidthDefault
	}
	return float64(v.Int)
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
	path     string // how a channel transfer's last connection ran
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
	bandwidth     func() float64
	log           *slog.Logger
	pathOf        func(offerSide) string
	retention     func() time.Duration
	// transfers joins an offer's Transfer streams with the peer's
	// file-transfer connection or with each other; it has its own mutex.
	transfers *fileJoins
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
		transfers:     newFileJoins(),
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
				t.endOneLocked(entry, "cancelled", endLost, now)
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
	if e.end == nil {
		e.end = newTransferEnd()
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
	expiring := ok && rec.entry != nil && t.expiringLocked(rec.entry, now)
	switch {
	case !ok || rec.entry == nil:
		failed = "offer_id"
	case rec.entry.other != other:
		failed = "offer_id"
	case !kindSideCheck(m, *rec.entry, sourceIsLocal):
		failed = "kind"
	default:
		failed = validateAnswerLocked(m, rec.entry, expiring)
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
			entry.directCopy = k.Accept.GetLocalDirectCopy() != nil
			t.mirrorAcceptedLocked(entry, now)
		case *localpb.FileMessage_Decline:
			pre = snapshotEntry(entry)
			if p := t.pairedLocalLocked(entry); p != nil {
				paired = snapshotEntry(p)
			}
			entry.answerMsgID = msgID
			entry.answerKind = answerKindName(m)
			finish = t.endFinalLocked(entry, "declined", k.Decline.GetReason(), 0, now, endLost)
			t.reservePendingLocked(pre, paired)
		case *localpb.FileMessage_Result:
			pre = snapshotEntry(entry)
			if p := t.pairedLocalLocked(entry); p != nil {
				paired = snapshotEntry(p)
			}
			entry.answerMsgID = msgID
			entry.answerKind = answerKindName(m)
			finish = t.endFinalLocked(entry, k.Result.GetOutcome(), k.Result.GetReason(), k.Result.GetBytes(), now, resultEndKind(k.Result.GetOutcome()))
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
		// An accept moved this entry without ending it, so a Transfer stream that
		// joined during the failed hand-off still watches the old transfer end.
		// Close that end as lost before installing a fresh one, so the joined stream
		// ends with the rollback instead of outliving its entry.
		if entry.end != nil {
			entry.end.end("the answer was not delivered", endLost)
		}
		entry.end = newTransferEnd()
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
	e.end = newTransferEnd()
	t.entries[e.key] = &e
	rec := &offerRecord{entry: &e}
	t.linkLocalLocked(e.local, e.key.offerID, rec)
	t.linkSideLocked(e.key.side, e.key.offerID, rec)
}

// newTransferEnd returns a transfer end no one has closed.
func newTransferEnd() *transferEnd {
	return &transferEnd{done: make(chan struct{})}
}

// expiringLocked reports whether entry is an offered entry in its 30-second
// expiring period, after its offer deadline and before its final deadline.
func (t *offerTable) expiringLocked(entry *offerEntry, now time.Time) bool {
	return entry.state == offerStateOffered && !now.Before(entry.offersUntil)
}

// validateAnswerLocked checks an answer's state and members against the entry.
// An expiring offered entry accepts only the receiving side's decline expired
// or either side's result expired or cancelled.
func validateAnswerLocked(m *localpb.FileMessage, entry *offerEntry, expiring bool) string {
	switch kind := m.GetKind().(type) {
	case *localpb.FileMessage_Accept:
		if entry.state != offerStateOffered || expiring {
			return "offer"
		}
		if kind.Accept.GetLocalDirectCopy() != nil && entry.delivery != "channel" {
			return "local_direct_copy"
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
		if expiring && kind.Decline.GetReason() != "expired" {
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
			if expiring {
				switch kind.Result.GetOutcome() {
				case "expired", "cancelled":
				default:
					return "offer"
				}
			} else if !resultEndsOffered(kind.Result) {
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

// acceptedBySide returns the accepted entry a peer's side holds for offerID.
func (t *offerTable) acceptedBySide(side offerSide, offerID string) (*offerEntry, bool) {
	t.mu.Lock()
	var finished []finishedTransfer
	t.expireLocked(t.now(), &finished)
	var snap *offerEntry
	for _, rec := range t.bySide[side][offerID] {
		if rec.entry != nil && rec.entry.state == offerStateAccepted {
			snap = snapshotEntry(rec.entry)
			break
		}
	}
	t.mu.Unlock()
	t.logAll(finished)
	return snap, snap != nil
}

// setPath records how a joined transfer runs on the entry and, for a local
// transfer, on its paired entry.
func (t *offerTable) setPath(k offerKey, path string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	entry, ok := t.entries[k]
	if !ok {
		return
	}
	entry.path = path
	if paired := t.pairedLocalLocked(entry); paired != nil {
		paired.path = path
	}
}

// setDirectTransport records that the Broker handed both local entries a
// direct socketpair, or clears the record when the handoff could not be
// completed.
func (t *offerTable) setDirectTransport(sender, receiver offerKey, on bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, k := range []offerKey{sender, receiver} {
		if entry, ok := t.entries[k]; ok {
			entry.directTransport = on
		}
	}
}

// directPairCurrent reports whether both local entries still exist, remain
// accepted and are inside their deadlines at now.
func (t *offerTable) directPairCurrent(sender, receiver offerKey, now time.Time) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, k := range []offerKey{sender, receiver} {
		entry, ok := t.entries[k]
		if !ok || entry.state != offerStateAccepted || !now.Before(t.deadlineLocked(entry)) {
			return false
		}
	}
	return true
}

// expireDirectPair ends any of the named entries whose deadline passed at now.
func (t *offerTable) expireDirectPair(keys []offerKey, now time.Time) {
	t.mu.Lock()
	var finished []finishedTransfer
	for _, k := range keys {
		if entry, ok := t.entries[k]; ok && !now.Before(t.deadlineLocked(entry)) {
			t.endLocked(entry, "expired", "expired", 0, now, &finished, endExpired)
		}
	}
	t.mu.Unlock()
	t.logAll(finished)
}

// deadlineOf returns when k's entry ends by its own clocks.
func (t *offerTable) deadlineOf(k offerKey) (time.Time, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	entry, ok := t.entries[k]
	if !ok {
		return time.Time{}, false
	}
	return t.deadlineLocked(entry), true
}

// expireAt ends k's entry when its deadline has passed, at the timer's call.
func (t *offerTable) expireAt(k offerKey, now time.Time) {
	t.mu.Lock()
	var finished []finishedTransfer
	if entry, ok := t.entries[k]; ok && !now.Before(t.deadlineLocked(entry)) {
		t.endLocked(entry, "expired", "expired", 0, now, &finished, endExpired)
	}
	t.mu.Unlock()
	t.logAll(finished)
}

// passedToReceiver records that a token-presenting record reached the Broker
// toward the receiving agent.
func (t *offerTable) passedToReceiver(k offerKey, end *transferEnd, now time.Time) error {
	return t.recordArrival([]offerKey{k}, end, now)
}

// recordArrival judges a record that reached the Broker against the deadline in
// force at its arrival for each named entry and its local pair, extending the
// progress of an entry still inside its deadline and ending one past it, so a
// late record in either direction never revives an entry. When every named entry
// is gone it returns the status that ended it, so the call does not race the
// watcher that ends the stream. It touches only the named entries, so the
// per-record work does not grow with the table.
func (t *offerTable) recordArrival(keys []offerKey, end *transferEnd, now time.Time) error {
	t.mu.Lock()
	var finished []finishedTransfer
	seen := make(map[offerKey]bool, len(keys)*2)
	var ended *transferEnd
	present := 0
	consider := func(k offerKey) {
		if seen[k] {
			return
		}
		seen[k] = true
		entry, ok := t.entries[k]
		if !ok {
			return
		}
		present++
		// Judge the record against the deadline in force at its arrival, before its
		// own arrival extends that deadline, so marking it started never makes it
		// late.
		if now.Before(t.deadlineLocked(entry)) {
			t.extendProgressLocked(entry, now)
			return
		}
		ended = entry.end
		t.endLocked(entry, "expired", "expired", 0, now, &finished, endExpired)
	}
	for _, k := range keys {
		consider(k)
		if entry, ok := t.entries[k]; ok {
			if paired := t.pairedLocalLocked(entry); paired != nil {
				consider(paired.key)
			}
		}
	}
	t.mu.Unlock()
	t.logAll(finished)
	if ended != nil {
		return ended.status()
	}
	if present == 0 {
		if end != nil {
			return end.status()
		}
		return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST, "the offer ended"))
	}
	return nil
}

// recordProgress extends the progress clock of each named entry and its local
// pair to at, so a wait for bandwidth ending keeps the progress bound from firing.
func (t *offerTable) recordProgress(keys []offerKey, at time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, k := range keys {
		entry, ok := t.entries[k]
		if !ok {
			continue
		}
		t.extendProgressLocked(entry, at)
		if paired := t.pairedLocalLocked(entry); paired != nil {
			t.extendProgressLocked(paired, at)
		}
	}
}

// setProgress sets each named entry's progress clock to at, forward or back, for
// a wait for bandwidth that ended early, so the clock does not stay at the
// planned end.
func (t *offerTable) setProgress(keys []offerKey, at time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, k := range keys {
		entry, ok := t.entries[k]
		if !ok {
			continue
		}
		entry.lastToReceiver = at
		if paired := t.pairedLocalLocked(entry); paired != nil {
			paired.lastToReceiver = at
		}
	}
}

// noteRemovedHolder records the holders of local on its open entries and its
// ended direct-copy tombstones, so the adapter can read the ended status after
// unregister.
func (t *offerTable) noteRemovedHolder(local AgentID, holder agentHolder) {
	t.mu.Lock()
	defer t.mu.Unlock()
	copied := agentHolder{UID: holder.UID, PIDs: append([]int32(nil), holder.PIDs...)}
	for _, entry := range t.entries {
		if entry.local == local {
			entry.removedHolder = copied
			entry.hasRemovedHolder = true
		}
	}
	for _, rec := range t.localIDs[local] {
		if rec.tomb != nil && (rec.tomb.directCopy || rec.tomb.directTransport) {
			rec.tomb.holder = copied
			rec.tomb.hasHolder = true
		}
	}
}

// reportProgressMissing handles a progress report when the receiving agent has
// left the table. Only an adapter that held the agent when it unregistered and
// only for an accepted incoming direct-copy offer returns the ended status; all
// other callers are refused.
func (t *offerTable) reportProgressMissing(local AgentID, offerID string, caller Caller, now time.Time) error {
	t.mu.Lock()
	var finished []finishedTransfer
	t.expireLocked(now, &finished)
	var err error
	rec, ok := t.heldByLocalLocked(local, offerID)
	switch {
	case ok && rec.entry != nil:
		entry := rec.entry
		if entry.key.side == localOfferSide && entry.key.dir == incoming && (entry.directCopy || entry.directTransport) &&
			entry.hasRemovedHolder && entry.removedHolder.matches(caller) {
			err = toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST, "the offer ended (cancelled)"))
		} else {
			err = toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_REFUSED, "agent %q is no longer registered", local))
		}
	case ok && rec.tomb != nil:
		tomb := rec.tomb
		if tomb.key.side == localOfferSide && tomb.key.dir == incoming && (tomb.directCopy || tomb.directTransport) &&
			tomb.hasHolder && tomb.holder.matches(caller) && tomb.end != nil {
			err = tomb.end.status()
		} else {
			err = toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_REFUSED, "agent %q is no longer registered", local))
		}
	default:
		err = toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_REFUSED, "agent %q is no longer registered", local))
	}
	t.mu.Unlock()
	t.logAll(finished)
	return err
}

// reportProgress records a direct-copy receiver's verified offset for the
// accepted incoming entry of local and its local pair, extending both progress
// clocks, and returns the ended status when the offer already ended. An offer
// that is not an accepted direct-copy incoming entry is refused.
func (t *offerTable) reportProgress(local AgentID, offerID string, verified uint64, caller Caller, now time.Time) error {
	t.mu.Lock()
	var finished []finishedTransfer
	t.expireLocked(now, &finished)
	var err error
	rec, ok := t.heldByLocalLocked(local, offerID)
	switch {
	case ok && rec.entry != nil:
		entry := rec.entry
		switch {
		case entry.hasRemovedHolder && !entry.removedHolder.matches(caller):
			err = toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_REFUSED,
				"agent %q is no longer registered", local))
		case entry.key.side != localOfferSide || entry.key.dir != incoming || (!entry.directCopy && !entry.directTransport):
			err = toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_REFUSED,
				"offer %s is not a direct transfer offer for this agent", offerID))
		case entry.state != offerStateAccepted:
			err = toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_REFUSED,
				"offer %s is not accepted", offerID))
		case verified > entry.size:
			err = toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
				"verified offset %d is beyond the offer size", verified))
		case verified < entry.directVerified:
			err = toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
				"verified offset %d is below the reported offset", verified))
		default:
			entry.directVerified = verified
			t.extendProgressLocked(entry, now)
			if paired := t.pairedLocalLocked(entry); paired != nil {
				paired.directVerified = verified
				t.extendProgressLocked(paired, now)
			}
		}
	case ok && rec.tomb != nil && rec.tomb.key.side == localOfferSide && rec.tomb.key.dir == incoming &&
		(rec.tomb.directCopy || rec.tomb.directTransport) && rec.tomb.end != nil:
		if rec.tomb.hasHolder && !rec.tomb.holder.matches(caller) {
			err = toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_REFUSED,
				"agent %q is no longer registered", local))
		} else {
			err = rec.tomb.end.status()
		}
	default:
		err = toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_REFUSED,
			"no direct transfer offer %s for this agent", offerID))
	}
	t.mu.Unlock()
	t.logAll(finished)
	return err
}

// extendProgressLocked moves entry's progress clock forward to at, never back.
func (t *offerTable) extendProgressLocked(entry *offerEntry, at time.Time) {
	if entry.lastToReceiver.Before(at) {
		entry.lastToReceiver = at
	}
}

// endAgent ends every entry of local, keeping a tombstone for each; a local
// transfer's paired entry ends with it.
func (t *offerTable) endAgent(local AgentID, now time.Time) {
	t.mu.Lock()
	var finished []finishedTransfer
	t.expireLocked(now, &finished)
	for _, entry := range t.entriesOfLocalLocked(local) {
		t.endLocked(entry, "cancelled", "cancelled", 0, now, &finished, endLost)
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
	t.endOneLocked(entry, "cancelled", endLost, now)
	if paired != nil {
		t.endOneLocked(paired, "cancelled", endLost, now)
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
		t.endLocked(entry, "expired", "expired", 0, now, finished, endExpired)
	}
}

// deadlineLocked returns when entry ends, the earlier of its total and progress
// bounds. The total bound is the accept time, the time the bytes the Broker's
// meter charges for the transfer take at the transfer rate, and one resume window
// as margin. The progress bound is one resume window after the entry's latest
// progress, which a record's arrival and the end of a wait for bandwidth extend,
// so a low files.bandwidth slows a transfer without ending it while it keeps
// progressing. An offered entry's deadline is its offer deadline plus the
// 30-second expiring period.
func (t *offerTable) deadlineLocked(entry *offerEntry) time.Time {
	if entry.state == offerStateOffered {
		return entry.offersUntil.Add(offerExpiryGrace)
	}
	total := entry.acceptedAt.Add(saturatingAdd(durationForSize(forwardedBytes(entry.size), t.transferRateFor(entry.key.side)), t.resumeWindow()))
	if (entry.directCopy || entry.directTransport) && entry.directVerified == entry.size {
		return total
	}
	progress := entry.lastToReceiver.Add(t.resumeWindow())
	if progress.Before(total) {
		return progress
	}
	return total
}

const (
	// senderDataCapExtra is how much file data the sender may carry beyond twice
	// the size: the record rules cap a transfer at 2*size + 64 MiB of file data.
	senderDataCapExtra = 64 << 20
	// maxTransferConnections is the first connection and its at most 16 resumes.
	maxTransferConnections = 17
)

// forwardedBytes returns an upper bound of the bytes the Broker's meter charges
// for a transfer of size over its whole life. The meter charges each record
// toward the receiving agent its length or 64 KiB, whichever is larger, so a data
// record costs up to link.MaxDataRecord (64 KiB plus 512 bytes). The sender's
// record rules cap the transfer at 2*size + 64 MiB of file data, and it may open
// at most 17 connections, each carrying a Start and an End charged at the 64 KiB
// minimum, so a low-bandwidth resume is never ended by the total bound before the
// sender's own caps do.
func forwardedBytes(size uint64) uint64 {
	data := 2*size + senderDataCapExtra
	dataRecords := (data + 65535) / 65536
	dataBytes := dataRecords * uint64(link.MaxDataRecord)
	control := uint64(maxTransferConnections) * 2 * fileToReceiverMin
	return dataBytes + control
}

// transferRateFor returns the rate an accepted entry's total bound assumes:
// 64 KiB per second for a transfer between two agents of this Broker, which
// files.bandwidth never limits, and otherwise the lower of 64 KiB per second
// and files.bandwidth.
func (t *offerTable) transferRateFor(side offerSide) float64 {
	if side == localOfferSide {
		return float64(fileToReceiverMin)
	}
	return t.transferRate()
}

// transferRate returns the lower of 64 KiB per second and files.bandwidth, the
// rate an accepted peer entry's derived duration assumes.
func (t *offerTable) transferRate() float64 {
	rate := float64(65536)
	if t.bandwidth != nil {
		if v := t.bandwidth(); v > 0 && v < rate {
			rate = v
		}
	}
	return rate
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

// durationForSize returns the minimum time a file of size takes at rate bytes
// per second, counting at least one record's minimum charge so a tiny file is
// not given a zero-length transfer, and saturating at maxDuration.
func durationForSize(size uint64, rate float64) time.Duration {
	if rate <= 0 {
		rate = 65536
	}
	effective := float64(size)
	if effective < fileToReceiverMin {
		effective = fileToReceiverMin
	}
	ns := effective / rate * float64(time.Second)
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
	paired.directCopy = entry.directCopy
	paired.directTransport = entry.directTransport
}

// endLocked ends entry with a tombstone, ends the paired entry of a local
// transfer, and records one run log line.
func (t *offerTable) endLocked(entry *offerEntry, outcome, reason string, bytes uint64, now time.Time, finished *[]finishedTransfer, kind transferEndKind) {
	if f := t.endFinalLocked(entry, outcome, reason, bytes, now, kind); f != nil {
		*finished = append(*finished, *f)
	}
}

// resultEndKind maps a result's outcome to how a joined stream ends.
func resultEndKind(outcome string) transferEndKind {
	switch outcome {
	case "cancelled":
		return endCancelled
	case "expired":
		return endExpired
	default:
		return endLost
	}
}

// endFinalLocked ends entry and its local pair and returns the run log record,
// without recording it; the caller writes it once the end is final.
func (t *offerTable) endFinalLocked(entry *offerEntry, outcome, reason string, bytes uint64, now time.Time, kind transferEndKind) *finishedTransfer {
	if _, ok := t.entries[entry.key]; !ok {
		return nil
	}
	paired := t.pairedLocalLocked(entry)
	t.endOneLocked(entry, outcome, kind, now)
	if paired != nil {
		paired.answerMsgID = entry.answerMsgID
		paired.answerKind = entry.answerKind
		t.endOneLocked(paired, outcome, kind, now)
	}
	f := t.finishRecord(entry, outcome, reason, bytes, now)
	return &f
}

// endOneLocked removes one entry, records its tombstone and ends its joined
// transfer with outcome and kind.
func (t *offerTable) endOneLocked(entry *offerEntry, outcome string, kind transferEndKind, now time.Time) {
	if _, ok := t.entries[entry.key]; !ok {
		return
	}
	if entry.end != nil {
		entry.end.end(outcome, kind)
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
		key:             entry.key,
		offerID:         entry.key.offerID,
		local:           entry.local,
		other:           entry.other,
		messageID:       messageID,
		answerKind:      answerKind,
		expires:         now.Add(retention()),
		directCopy:      entry.directCopy,
		directTransport: entry.directTransport,
		holder:          entry.removedHolder,
		hasHolder:       entry.hasRemovedHolder,
		end:             entry.end,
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
		path:     entry.path,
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
	path := f.path
	if path == "" {
		path = "local"
		if f.side != localOfferSide && t.pathOf != nil {
			path = t.pathOf(f.side)
		}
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
				// A direct-copy receiver reports source_changed from its own
				// reads of the sender's descriptor; the Broker records no
				// security event for it.
				return senderIsOffering || entry.directCopy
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
