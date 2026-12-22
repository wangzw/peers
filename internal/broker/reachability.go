package broker

import (
	"sync"
	"time"

	"github.com/wangzw/peers/internal/pairing"
)

// ReachState is a peer's reachability state.
type ReachState uint8

const (
	// ReachConnected means a link with the peer is established.
	ReachConnected ReachState = iota
	// ReachReconnecting means the peer's link went down and the reconnect grace
	// period has not passed.
	ReachReconnecting
	// ReachUnreachable means no link is established and no redial is expected to
	// succeed without a user action.
	ReachUnreachable
)

// Reachability is one snapshot of a peer's reachability record. Since is the
// time the state began, the zero time for ReachConnected. Refused reports that
// the latest refusal is one no redial can overcome.
type Reachability struct {
	State   ReachState
	Since   time.Time
	Reason  string
	Refused bool
}

// peerReachability is the read side of the reachability tracker.
type peerReachability interface {
	// Reachability returns a snapshot of peer's record; ok is false when peer is
	// not a committed peer. After the tracker stops, ok is also false for a
	// committed peer that has no record: no record is made after the stop.
	Reachability(peer pairing.Fingerprint) (Reachability, bool)
}

// reachabilityOps is the part of the tracker the Broker's peer management and
// readers use.
type reachabilityOps interface {
	peerReachability
	// PairingCommitted records a pairing this Broker just committed.
	PairingCommitted(peer pairing.Peer)
	// PeerLoaded records a peer this Broker loaded without a pairing handshake,
	// as a peer added from its card.
	PeerLoaded(peer pairing.Peer)
	// PairingUnpaired deletes a peer's record and ends the waits on it.
	PairingUnpaired(peer pairing.Fingerprint)
}

// reachabilitySource is the tracker as the delivery uses it.
type reachabilitySource interface {
	peerReachability
	// Unreachable returns a channel closed the next time peer's record becomes
	// unreachable or the peer is unpaired.
	Unreachable(peer pairing.Fingerprint) <-chan struct{}
	// PromptRedial starts a redial of peer when this side is the dialer, the
	// record is unreachable and the rate allows it. It does not wait.
	PromptRedial(peer pairing.Fingerprint)
}

// reachabilityLink is the part of link the tracker subscribes to and drives.
type reachabilityLink interface {
	Subscribe(onUp func(peer peerID, salt []byte), onDown func(peer peerID))
	OnFailure(f func(peer peerID, r PeerFailureReport))
	Status(peer peerID) PeerLinkStatus
	Kick(peer peerID)
}

// retainedRoster is the part of topic the tracker discards from.
type retainedRoster interface {
	// DiscardRetained deletes the retained roster of peer; a peer with none is a
	// no-op.
	DiscardRetained(peer pairing.Fingerprint)
}

// peerSource is the part of the peer table the tracker reads.
type peerSource interface {
	Peers() []pairing.Peer
	IsPeer(peer pairing.Fingerprint) bool
	Role(peer pairing.Fingerprint) pairing.Role
	// Peer returns the committed entry for peer; ok is false when peer is not a
	// committed peer.
	Peer(peer pairing.Fingerprint) (pairing.Peer, bool)
}

// reachabilityOptions builds a reachability tracker.
type reachabilityOptions struct {
	// Pairing supplies the committed peers and their roles; nil leaves every
	// fingerprint a non-peer.
	Pairing peerSource
	// Link supplies the events and the status the tracker reads, and the redial
	// the prompt starts; nil drops all of them.
	Link reachabilityLink
	// Roster discards a peer's retained roster when it becomes unreachable or is
	// unpaired; nil skips the discard.
	Roster retainedRoster
	// Clock schedules the grace timer; nil uses the system clock.
	Clock Clock
	// Grace returns the reconnect grace period, read each time a link goes down.
	Grace func() time.Duration
	// ReconnectMin returns the minimum redial spacing, read at each prompt.
	ReconnectMin func() time.Duration
	// removeEphemeral removes an ephemeral peer whose link stayed down for the
	// whole grace period; nil skips the removal.
	removeEphemeral func(fp pairing.Fingerprint, pairedAt time.Time)
}

const (
	// reachStartupReason is the reason of a peer with no link since the tracker
	// started.
	reachStartupReason = "no link has been established since this Broker started"
	// reachConnectionLostReason is the teardown reason when the link reports no
	// failure of its own.
	reachConnectionLostReason = "the connection was lost"
)

// reachRecord is one peer's reachability record. The tracker's mutex guards it.
type reachRecord struct {
	state   ReachState
	since   time.Time
	reason  string
	refused bool
	// gen advances on every transition, so a grace timer armed for an earlier
	// state does nothing.
	gen   uint64
	timer Timer
	// removalToken is replaced each time the removal timer is armed or stopped,
	// so a callback already due does nothing; removalTimer is that timer.
	removalToken uint64
	removalTimer Timer
}

func (r *reachRecord) snapshot() Reachability {
	return Reachability{State: r.state, Since: r.since, Reason: r.reason, Refused: r.refused}
}

func (r *reachRecord) stopTimer() {
	if r.timer != nil {
		r.timer.Stop()
		r.timer = nil
	}
}

func (r *reachRecord) arm(t *reachabilityTracker, peer peerID, grace time.Duration) {
	gen := r.gen
	r.timer = t.clock.AfterFunc(grace, func() { t.graceExpired(peer, gen) })
}

// stopRemoval stops the removal timer and replaces its token, so a callback
// already due does nothing.
func (r *reachRecord) stopRemoval() {
	if r.removalTimer != nil {
		r.removalTimer.Stop()
		r.removalTimer = nil
	}
	r.removalToken++
}

// reachabilityTracker holds one reachability record per peer. Its mutex is a
// leaf: link, topic and a waiting send are never called while it is held.
type reachabilityTracker struct {
	mu           sync.Mutex
	records      map[peerID]*reachRecord
	unreachCh    map[peerID]chan struct{}
	prompted     map[peerID]time.Time
	removalFired map[peerID]*reachRecord
	stopped      bool

	pairing         peerSource
	link            reachabilityLink
	roster          retainedRoster
	clock           Clock
	grace           func() time.Duration
	reconnectMin    func() time.Duration
	removeEphemeral func(fp pairing.Fingerprint, pairedAt time.Time)
}

// newReachabilityTracker builds the tracker and records every committed peer as
// unreachable since now. It subscribes to link before the link starts, so no
// event is missed.
func newReachabilityTracker(opts reachabilityOptions) *reachabilityTracker {
	clock := opts.Clock
	if clock == nil {
		clock = SystemClock()
	}
	if opts.Grace == nil {
		opts.Grace = func() time.Duration { return 0 }
	}
	if opts.ReconnectMin == nil {
		opts.ReconnectMin = func() time.Duration { return 0 }
	}
	t := &reachabilityTracker{
		records:         make(map[peerID]*reachRecord),
		unreachCh:       make(map[peerID]chan struct{}),
		prompted:        make(map[peerID]time.Time),
		removalFired:    make(map[peerID]*reachRecord),
		pairing:         opts.Pairing,
		link:            opts.Link,
		roster:          opts.Roster,
		clock:           clock,
		grace:           opts.Grace,
		reconnectMin:    opts.ReconnectMin,
		removeEphemeral: opts.removeEphemeral,
	}
	if opts.Pairing != nil {
		now := clock.Now()
		grace := t.grace()
		for _, peer := range opts.Pairing.Peers() {
			r := &reachRecord{
				state:  ReachUnreachable,
				since:  now,
				reason: reachStartupReason,
			}
			t.records[peer.Fingerprint] = r
			t.armRemovalForLocked(peer.Fingerprint, r, grace)
		}
	}
	if opts.Link != nil {
		opts.Link.Subscribe(t.onUp, t.onDown)
		opts.Link.OnFailure(t.onFailure)
	}
	return t
}

// Reachability returns a snapshot of peer's record; ok is false when peer is not
// a committed peer, and after a stop also when a committed peer has no record.
func (t *reachabilityTracker) Reachability(peer peerID) (Reachability, bool) {
	t.mu.Lock()
	if r := t.records[peer]; r != nil {
		out := r.snapshot()
		t.mu.Unlock()
		return out, true
	}
	t.mu.Unlock()

	if t.pairing == nil || !t.pairing.IsPeer(peer) {
		return Reachability{}, false
	}
	st := t.status(peer)
	now := t.clock.Now()
	grace := t.grace()
	notHeld := t.notHeldTextFor(st, peer)
	t.mu.Lock()
	// The peer may have been unpaired between the read above and this lock;
	// recheck so a late read does not commit a record for it.
	if t.pairing == nil || !t.pairing.IsPeer(peer) {
		t.mu.Unlock()
		return Reachability{}, false
	}
	r := t.records[peer]
	if r == nil {
		if t.stopped {
			t.mu.Unlock()
			return Reachability{}, false
		}
		r = t.commitLocked(peer, st.Phase == LinkEstablished, now, commitReason(st, notHeld), grace)
		t.armRemovalForLocked(peer, r, grace)
	}
	out := r.snapshot()
	t.mu.Unlock()
	return out, true
}

// PairingCommitted records a pairing this Broker just committed. An event that
// lands between the status read and the commit is newer than that status and
// keeps its own result, but the removal still belongs to the entry just
// committed, so the event's timer, armed for an earlier entry, is replaced.
func (t *reachabilityTracker) PairingCommitted(peer pairing.Peer) {
	gen, exists := t.recordGen(peer.Fingerprint)
	st := t.status(peer.Fingerprint)
	now := t.clock.Now()
	grace := t.grace()
	notHeld := ""
	if st.Failure == FailureNotAPeer && peer.FromCard && t.pairing != nil {
		peers := t.pairing.Peers()
		notHeld = notHeldDetail(peer, peers)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.stopped {
		return
	}
	if !sameRecord(t.records[peer.Fingerprint], gen, exists) {
		if r := t.records[peer.Fingerprint]; r != nil {
			r.stopRemoval()
			if r.state != ReachConnected {
				t.armRemovalLocked(peer.Fingerprint, r, grace)
			}
		}
		return
	}
	r := t.commitLocked(peer.Fingerprint, st.Phase == LinkEstablished, now, commitReason(st, notHeld), grace)
	t.armRemovalForLocked(peer.Fingerprint, r, grace)
}

// PeerLoaded records a peer this Broker loaded without a pairing handshake, as a
// peer added from its card. A peer with no record starts unreachable since now
// with the reason that no link has been established since this Broker started,
// as a peer loaded at Broker start does. An existing record keeps its state,
// since time and reason, which are the latest truth, except that a connected
// record becomes reconnecting because the replacement drops its link and arms
// the grace timer. The removal timer of the record is cleared, so a card
// replaces an ephemeral entry with a persistent one.
func (t *reachabilityTracker) PeerLoaded(peer pairing.Peer) {
	now := t.clock.Now()
	grace := t.grace()
	t.mu.Lock()
	if t.stopped {
		t.mu.Unlock()
		return
	}
	old := t.records[peer.Fingerprint]
	switch {
	case old == nil:
		t.loadedLocked(peer.Fingerprint, now)
	case old.state == ReachConnected:
		old.stopTimer()
		old.stopRemoval()
		old.gen++
		old.state = ReachReconnecting
		old.since = now
		old.reason = reachConnectionLostReason
		old.refused = false
		old.arm(t, peer.Fingerprint, grace)
	default:
		old.stopRemoval()
	}
	t.armRemovalForLocked(peer.Fingerprint, t.records[peer.Fingerprint], grace)
	t.mu.Unlock()
}

// loadedLocked creates the record of a peer with no prior record as unreachable
// since now with the startup reason.
func (t *reachabilityTracker) loadedLocked(peer peerID, now time.Time) *reachRecord {
	r := &reachRecord{
		gen:    1,
		state:  ReachUnreachable,
		since:  now,
		reason: reachStartupReason,
	}
	t.records[peer] = r
	return r
}

// recordGen returns peer's record generation and whether it has a record, for a
// caller to tell after its next lock whether an event changed the record.
func (t *reachabilityTracker) recordGen(peer peerID) (uint64, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if r := t.records[peer]; r != nil {
		return r.gen, true
	}
	return 0, false
}

// sameRecord reports whether r is the record a recordGen snapshot described: no
// record both times, or the same generation.
func sameRecord(r *reachRecord, gen uint64, exists bool) bool {
	if r == nil {
		return !exists
	}
	return exists && r.gen == gen
}

// PairingUnpaired deletes a peer's record and ends the waits on it.
func (t *reachabilityTracker) PairingUnpaired(peer peerID) {
	t.mu.Lock()
	if r := t.records[peer]; r != nil {
		r.stopTimer()
		r.stopRemoval()
		delete(t.records, peer)
	}
	t.endWaitsLocked(peer)
	delete(t.prompted, peer)
	t.mu.Unlock()
	if t.roster != nil {
		t.roster.DiscardRetained(peer)
	}
}

// Unreachable returns a channel closed the next time peer's record becomes
// unreachable or the peer is unpaired.
func (t *reachabilityTracker) Unreachable(peer peerID) <-chan struct{} {
	t.mu.Lock()
	defer t.mu.Unlock()
	ch := t.unreachCh[peer]
	if ch == nil {
		ch = make(chan struct{})
		t.unreachCh[peer] = ch
	}
	return ch
}

// PromptRedial starts a redial of peer when allowed. It does not wait.
func (t *reachabilityTracker) PromptRedial(peer peerID) {
	var role pairing.Role
	if t.pairing != nil {
		role = t.pairing.Role(peer)
	}
	if role != pairing.RoleDialer {
		return
	}
	if t.link != nil {
		switch t.status(peer).Phase {
		case LinkStopped, LinkRejected:
			return
		}
	}
	now := t.clock.Now()
	interval := t.reconnectMin()
	t.mu.Lock()
	r := t.records[peer]
	if r == nil || r.state != ReachUnreachable || r.refused {
		t.mu.Unlock()
		return
	}
	if last, ok := t.prompted[peer]; ok && now.Sub(last) < interval {
		t.mu.Unlock()
		return
	}
	t.prompted[peer] = now
	t.mu.Unlock()
	if t.link != nil {
		t.link.Kick(peer)
	}
}

func (t *reachabilityTracker) onUp(peer peerID, _ []byte) {
	if t.pairing == nil || !t.pairing.IsPeer(peer) {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.stopped {
		return
	}
	r := t.records[peer]
	if r == nil {
		r = &reachRecord{}
		t.records[peer] = r
	}
	r.stopTimer()
	r.stopRemoval()
	r.gen++
	r.state = ReachConnected
	r.since = time.Time{}
	r.reason = ""
	r.refused = false
}

func (t *reachabilityTracker) onDown(peer peerID) {
	if t.pairing == nil || !t.pairing.IsPeer(peer) {
		return
	}
	st := t.status(peer)
	reason := reasonText(st, t.notHeldTextFor(st, peer))
	if reason == "" {
		reason = reachConnectionLostReason
	}
	now := t.clock.Now()
	grace := t.grace()
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.stopped || t.pairing == nil || !t.pairing.IsPeer(peer) {
		return
	}
	r := t.records[peer]
	switch {
	case r == nil:
		r = t.commitLocked(peer, false, now, reason, grace)
	case r.state == ReachConnected:
		r.stopTimer()
		r.gen++
		r.state = ReachReconnecting
		r.since = now
		r.reason = reason
		r.refused = false
		r.arm(t, peer, grace)
	}
	t.armRemovalForLocked(peer, r, grace)
}

func (t *reachabilityTracker) onFailure(peer peerID, report PeerFailureReport) {
	if t.pairing == nil || !t.pairing.IsPeer(peer) {
		return
	}
	st := t.status(peer)
	detail := ""
	if report.Failure == FailureVersionIncompatible {
		detail = st.Detail
	}
	linkStatus := PeerLinkStatus{
		Failure:      report.Failure,
		RelayFailure: report.RelayFailure,
		Detail:       detail,
	}
	reason := reasonText(linkStatus, t.notHeldTextFor(linkStatus, peer))
	createReason := reason
	if createReason == "" {
		createReason = reachConnectionLostReason
	}
	now := t.clock.Now()
	grace := t.grace()
	var discard bool
	t.mu.Lock()
	if t.stopped || t.pairing == nil || !t.pairing.IsPeer(peer) {
		t.mu.Unlock()
		return
	}
	r := t.records[peer]
	if r == nil {
		r = t.commitLocked(peer, st.Phase == LinkEstablished, now, createReason, grace)
	}
	switch {
	case isRefusal(report.Failure):
		t.transitionUnreachableLocked(peer, r, now, reason, true)
		discard = true
	case report.NotRegisteredOnly && r.state == ReachReconnecting:
		text := reason
		if text == "" {
			text = r.reason
		}
		t.transitionUnreachableLocked(peer, r, now, text, false)
		discard = true
	default:
		if r.state != ReachConnected && reason != "" {
			r.reason = reason
		}
	}
	t.armRemovalForLocked(peer, r, grace)
	t.mu.Unlock()
	if discard && t.roster != nil {
		t.roster.DiscardRetained(peer)
	}
}

// graceExpired applies the grace timer of the record generation it was armed for.
func (t *reachabilityTracker) graceExpired(peer peerID, gen uint64) {
	var discard bool
	t.mu.Lock()
	r := t.records[peer]
	if !t.stopped && r != nil && r.gen == gen && r.state == ReachReconnecting {
		r.timer = nil
		r.gen++
		r.state = ReachUnreachable
		r.since = t.clock.Now()
		r.refused = false
		t.signalUnreachableLocked(peer)
		discard = true
	}
	t.mu.Unlock()
	if discard && t.roster != nil {
		t.roster.DiscardRetained(peer)
	}
}

func (t *reachabilityTracker) commitLocked(peer peerID, established bool, now time.Time, reason string, grace time.Duration) *reachRecord {
	gen := uint64(1)
	if old := t.records[peer]; old != nil {
		old.stopTimer()
		old.stopRemoval()
		gen = old.gen + 1
	}
	r := &reachRecord{gen: gen}
	t.records[peer] = r
	if established {
		r.state = ReachConnected
		return r
	}
	r.state = ReachReconnecting
	r.since = now
	r.reason = reason
	r.arm(t, peer, grace)
	return r
}

// armRemovalForLocked arms r's removal timer when r is not connected and has
// none armed, so every path that leaves an ephemeral peer without a link owns
// one timer. An armed timer keeps its deadline.
func (t *reachabilityTracker) armRemovalForLocked(peer peerID, r *reachRecord, grace time.Duration) {
	if r.state == ReachConnected || r.removalTimer != nil {
		return
	}
	t.armRemovalLocked(peer, r, grace)
}

// armRemovalLocked arms peer's removal timer for grace when the committed entry
// is ephemeral, keeping the entry's PairedAt so the removal applies to that
// entry alone. It replaces any removal timer the record already had.
func (t *reachabilityTracker) armRemovalLocked(peer peerID, r *reachRecord, grace time.Duration) {
	if t.pairing == nil {
		return
	}
	entry, ok := t.pairing.Peer(peer)
	if !ok || !entry.Ephemeral {
		return
	}
	r.stopRemoval()
	token := r.removalToken
	pairedAt := entry.PairedAt
	r.removalTimer = t.clock.AfterFunc(grace, func() {
		t.removalExpired(peer, r, token, pairedAt)
	})
}

// removalExpired runs the removal callback of the record and token it was armed
// for, after releasing the tracker's lock so the callback may call the tracker
// back. It notes the record the callback acts on, so the callback removes only
// that record even when a new pairing commits in between.
func (t *reachabilityTracker) removalExpired(peer peerID, r *reachRecord, token uint64, pairedAt time.Time) {
	t.mu.Lock()
	if t.records[peer] != r || r.removalToken != token {
		t.mu.Unlock()
		return
	}
	r.removalTimer = nil
	r.removalToken++
	remove := t.removeEphemeral
	t.removalFired[peer] = r
	t.mu.Unlock()
	if remove != nil {
		remove(peer, pairedAt)
	}
	t.mu.Lock()
	if t.removalFired[peer] == r {
		delete(t.removalFired, peer)
	}
	t.mu.Unlock()
}

// removalUnpaired deletes the record whose removal timer fired, and only while
// it is still that record: a pairing that committed since the firing keeps its
// own record. It reports whether it deleted the record.
func (t *reachabilityTracker) removalUnpaired(peer peerID) bool {
	t.mu.Lock()
	r := t.removalFired[peer]
	if r == nil || t.records[peer] != r {
		t.mu.Unlock()
		return false
	}
	r.stopTimer()
	r.stopRemoval()
	delete(t.records, peer)
	t.endWaitsLocked(peer)
	delete(t.prompted, peer)
	t.mu.Unlock()
	if t.roster != nil {
		t.roster.DiscardRetained(peer)
	}
	return true
}

// stop stops every timer and ignores later events, so no removal runs once the
// Broker shuts down.
func (t *reachabilityTracker) stop() {
	t.mu.Lock()
	t.stopped = true
	for _, r := range t.records {
		r.stopTimer()
		r.gen++
		r.stopRemoval()
	}
	t.mu.Unlock()
}

func (t *reachabilityTracker) transitionUnreachableLocked(peer peerID, r *reachRecord, since time.Time, reason string, refused bool) {
	r.stopTimer()
	r.gen++
	r.state = ReachUnreachable
	r.since = since
	r.reason = reason
	r.refused = refused
	t.signalUnreachableLocked(peer)
}

func (t *reachabilityTracker) signalUnreachableLocked(peer peerID) {
	if ch := t.unreachCh[peer]; ch != nil {
		close(ch)
	}
	t.unreachCh[peer] = make(chan struct{})
}

func (t *reachabilityTracker) endWaitsLocked(peer peerID) {
	if ch := t.unreachCh[peer]; ch != nil {
		close(ch)
		delete(t.unreachCh, peer)
	}
}

func (t *reachabilityTracker) status(peer peerID) PeerLinkStatus {
	if t.link == nil {
		return PeerLinkStatus{}
	}
	return t.link.Status(peer)
}

// notHeldText returns the not-held detail for peer when st is FailureNotAPeer
// and peer was added from its card; otherwise it returns the empty string. It
// reads the peer table, so callers run it without holding the tracker's lock.
func (t *reachabilityTracker) notHeldTextFor(st PeerLinkStatus, peer peerID) string {
	if st.Failure != FailureNotAPeer || t.pairing == nil {
		return ""
	}
	p, ok := t.pairing.Peer(peer)
	if !ok || !p.FromCard {
		return ""
	}
	return notHeldDetail(p, t.pairing.Peers())
}

// commitReason is the reason a just-committed pairing carries when its link is
// not established.
func commitReason(st PeerLinkStatus, notHeld string) string {
	if st.Phase == LinkEstablished {
		return ""
	}
	if text := reasonText(st, notHeld); text != "" {
		return text
	}
	return reachConnectionLostReason
}

// reasonText returns the reason a link state reports, in the precedence the
// reachability record uses: a refusal, then a relay failure, then the failure.
func reasonText(st PeerLinkStatus, notHeld string) string {
	switch st.Failure {
	case FailureNotAPeer, FailureRoleMismatch, FailureBothAcceptors, FailureVersionIncompatible:
		return peerStatusDetailFor(PeerLinkStatus{Failure: st.Failure, Detail: st.Detail}, false, notHeld)
	}
	if text := relayFailureText(st.RelayFailure); text != "" {
		return text
	}
	switch st.Failure {
	case FailureUnreachable:
		return "none of its addresses could be reached"
	case FailureConnectionLost:
		return reachConnectionLostReason
	case FailureQueueFull:
		return "the peer stopped reading and this Broker's send queue filled"
	case FailureProtocol:
		return "the peer broke the link protocol"
	case FailureInboundLimit:
		return peerStatusDetail(PeerLinkStatus{Failure: st.Failure}, false)
	default:
		return ""
	}
}

func isRefusal(failure LinkFailure) bool {
	switch failure {
	case FailureNotAPeer, FailureRoleMismatch, FailureBothAcceptors, FailureVersionIncompatible:
		return true
	default:
		return false
	}
}
