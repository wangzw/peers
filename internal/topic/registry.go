package topic

import (
	"encoding/hex"
	"log/slog"

	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/internal/topic/topicpb"
)

const (
	maxInboundDigests = 4096
	maxInboundMembers = 4096
	maxPeerMembers    = 4 * maxInboundMembers
)

// New registers the three frame handlers and the link subscription on t and
// returns a Registry. It must be called before t starts listening or dialing.
func New(t Transport, opts Options) *Registry {
	if opts.Self.IsZero() {
		panic("topic: Options.Self is required")
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	r := &Registry{
		t:            t,
		log:          logger,
		self:         opts.Self,
		retainOnDown: opts.RetainOnDown,
		local:        newLocalTable(),
		peers:        map[link.Fingerprint]*peerState{},
		retained:     map[link.Fingerprint]retainedRoster{},
	}
	t.HandleState(link.FrameKind(topicpb.KindTopicDigests), r.handleDigests)
	t.HandleState(link.FrameKind(topicpb.KindRoster), r.handleRoster)
	t.HandleState(link.FrameKind(topicpb.KindRosterDelta), r.handleDelta)
	t.Subscribe(r.onUp, r.onDown)
	return r
}

func (r *Registry) onUp(peer link.Fingerprint, salt []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if old, ok := r.peers[peer]; ok {
		r.retainLocked(peer, old)
	}
	ps := newPeerState(salt, r.self, peer, r.local.topicNames())
	r.peers[peer] = ps
	r.sendLatestLocked(peer, topicpb.KindTopicDigests, digestsMsg(ps.localDigests()))
}

func (r *Registry) onDown(peer link.Fingerprint) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if ps, ok := r.peers[peer]; ok {
		r.retainLocked(peer, ps)
	}
	delete(r.peers, peer)
}

func (r *Registry) handleDigests(peer link.Fingerprint, f link.Frame) {
	r.mu.Lock()
	defer r.mu.Unlock()
	ps, ok := r.peers[peer]
	if !ok {
		r.frameIgnored(peer, f)
		return
	}
	var msg topicpb.TopicDigests
	if err := decodeFrame(f, &msg); err != nil {
		r.frameDropped(peer, f, "decode", nil)
		return
	}
	if len(msg.Digests) > maxInboundDigests {
		r.frameDropped(peer, f, "too_many_digests", nil)
		return
	}
	set, err := parseDigests(&msg)
	if err != nil {
		r.frameDropped(peer, f, "digest_length", nil)
		return
	}
	ps.digestsArrived = true
	ps.setRemote(set)
	entered := ps.recompute()
	r.reconcileRetainedLocked(peer, ps)
	for _, d := range entered {
		r.sendRosterForLocked(peer, ps, d)
	}
}

func (r *Registry) handleRoster(peer link.Fingerprint, f link.Frame) {
	r.mu.Lock()
	defer r.mu.Unlock()
	ps, ok := r.peers[peer]
	if !ok {
		r.frameIgnored(peer, f)
		return
	}
	var msg topicpb.Roster
	if err := decodeFrame(f, &msg); err != nil {
		r.frameDropped(peer, f, "decode", nil)
		return
	}
	d, err := parseDigest(msg.Digest)
	if err != nil {
		r.frameDropped(peer, f, "unknown_digest", nil)
		return
	}
	if !ps.knowsRemote(d) {
		// A merged TopicDigests can overtake a roster queued before it, so this
		// is a legal arrival order.
		r.frameIgnored(peer, f)
		return
	}
	if _, ok := ps.shared[d]; !ok {
		r.frameIgnored(peer, f)
		return
	}
	if len(msg.Members) > maxInboundMembers {
		r.frameDropped(peer, f, "too_many_members", &d)
		r.rosterDroppedLocked(peer, ps, d)
		ps.checkRosterReady()
		return
	}
	members, dropped := membersFromWire(msg.Members)
	if dropped > 0 {
		r.membersDropped(peer, f, &d, dropped)
	}
	// A Roster replaces the entries under d, so only the peer-wide total remains
	// to be checked here.
	entries := entriesForRoster(members)
	if ps.rosterTotalExcept(d)+len(entries) > maxPeerMembers {
		r.frameDropped(peer, f, "peer_roster_full", &d)
		r.rosterDroppedLocked(peer, ps, d)
		ps.checkRosterReady()
		return
	}
	ps.rosters[d] = entries
	ps.rostered[d] = struct{}{}
	r.dropRetainedLocked(peer, ps.recvName[d])
	if len(r.retained[peer]) > 0 {
		r.enforceRetainedCapLocked(peer, ps.rosterTotal())
	}
	ps.checkRosterReady()
}

func (r *Registry) handleDelta(peer link.Fingerprint, f link.Frame) {
	r.mu.Lock()
	defer r.mu.Unlock()
	ps, ok := r.peers[peer]
	if !ok {
		r.frameIgnored(peer, f)
		return
	}
	var msg topicpb.RosterDelta
	if err := decodeFrame(f, &msg); err != nil {
		r.frameDropped(peer, f, "decode", nil)
		return
	}
	d, err := parseDigest(msg.Digest)
	if err != nil {
		r.frameDropped(peer, f, "unknown_digest", nil)
		return
	}
	if !ps.knowsRemote(d) {
		// A merged TopicDigests makes this a legal arrival order, not a protocol
		// fault.
		r.frameIgnored(peer, f)
		return
	}
	if _, ok := ps.shared[d]; !ok {
		r.frameIgnored(peer, f)
		return
	}
	if len(msg.Added) > maxInboundMembers || len(msg.Changed) > maxInboundMembers || len(msg.Removed) > maxInboundMembers {
		r.frameDropped(peer, f, "too_many_members", &d)
		return
	}
	added, droppedAdded := membersFromWire(msg.Added)
	changed, droppedChanged := membersFromWire(msg.Changed)
	removed := make([]memberKey, 0, len(msg.Removed))
	for _, k := range msg.Removed {
		if k == nil {
			continue
		}
		removed = append(removed, memberKey{Name: k.Name, Ref: k.Ref})
	}
	if dropped := droppedAdded + droppedChanged; dropped > 0 {
		r.membersDropped(peer, f, &d, dropped)
	}
	cur := ps.rosters[d]
	count := deltaResultCount(cur, added, removed, changed)
	if count > maxInboundMembers {
		r.frameDropped(peer, f, "roster_full", &d)
		return
	}
	if ps.rosterTotalExcept(d)+count > maxPeerMembers {
		r.frameDropped(peer, f, "peer_roster_full", &d)
		return
	}
	if cur == nil && count > 0 {
		cur = make(map[string]Member, count)
		ps.rosters[d] = cur
	}
	applyDeltaInPlace(cur, added, removed, changed)
	if len(r.retained[peer]) > 0 {
		r.enforceRetainedCapLocked(peer, ps.rosterTotal())
	}
}

// An illegal account is sanitized rather than dropping the entry, because the
// account is display-only.
func membersFromWire(list []*topicpb.Member) (members []Member, dropped int) {
	members = make([]Member, 0, len(list))
	for _, p := range list {
		m := memberFromWire(p)
		if !validMemberEntry(m) {
			dropped++
			continue
		}
		m.Account = SanitizeAccountName(m.Account)
		members = append(members, m)
	}
	return members, dropped
}

func (r *Registry) frameIgnored(peer link.Fingerprint, f link.Frame) {
	r.log.Debug("topic.frame_ignored", "peer", peer.String(), "kind", frameKind(f))
}

// membersDropped logs the number dropped but never the member name, previous
// name or Ref.
func (r *Registry) membersDropped(peer link.Fingerprint, f link.Frame, d *[32]byte, count int) {
	args := []any{"peer", peer.String(), "kind", frameKind(f), "reason", "invalid_member", "count", count}
	if d != nil {
		args = append(args, "digest", hex.EncodeToString(d[:8]))
	}
	r.log.Warn("topic.member_dropped", args...)
}

// frameDropped logs d, when not nil, by its first 8 bytes; topic names and
// member data are never logged.
func (r *Registry) frameDropped(peer link.Fingerprint, f link.Frame, reason string, d *[32]byte) {
	args := []any{"peer", peer.String(), "kind", frameKind(f), "reason", reason}
	if d != nil {
		args = append(args, "digest", hex.EncodeToString(d[:8]))
	}
	r.log.Warn("topic.frame_dropped", args...)
}

// TopicsOf returns the agent's topics in ascending order, or nil for an unknown
// agent.
func (r *Registry) TopicsOf(agent AgentID) []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.local.topicsOf(agent)
}

// Visible reports the local topic names that local and other share, ascending.
// ok is false when they share none.
func (r *Registry) Visible(local AgentID, other AgentRef) (shared []string, ok bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	shared = visible(r.local, r.peers, r.retained, local, other)
	return shared, len(shared) > 0
}

// VisibleAgents lists the agents visible to local.
func (r *Registry) VisibleAgents(local AgentID) []VisibleAgent {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return visibleAgents(r.local, r.peers, r.retained, local)
}

// RemoteMembers returns the peer's agents under the shared digests and, while
// retention is on, the retained topics that still have a local member.
func (r *Registry) RemoteMembers(peer link.Fingerprint) []Member {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return remoteMembers(r.local, r.peers[peer], r.retained[peer])
}

// HasRetainedRoster reports whether peer has a roster retained from a link
// that went down.
func (r *Registry) HasRetainedRoster(peer link.Fingerprint) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.retained[peer]) > 0
}

// DiscardRetained deletes the retained roster of peer at once; broker calls it
// when the peer becomes unreachable or is unpaired.
func (r *Registry) DiscardRetained(peer link.Fingerprint) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.retained, peer)
}

// RosterReady returns a channel closed once, on the peer's current link, the
// peer's TopicDigests has arrived and a Roster has arrived or been dropped for
// every topic in the resulting intersection; nil when no link is established.
func (r *Registry) RosterReady(peer link.Fingerprint) <-chan struct{} {
	r.mu.RLock()
	defer r.mu.RUnlock()
	ps, ok := r.peers[peer]
	if !ok {
		return nil
	}
	return ps.ready
}
