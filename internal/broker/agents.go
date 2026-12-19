package broker

import (
	"context"
	"sort"
	"time"

	"github.com/wangzw/peers/internal/topic"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// agent is one local agent, created by a RegisterAgent statement and identified
// by that statement's derived ID. Its registrations are ordered by attachment.
// All fields are guarded by Broker.mu.
type agent struct {
	id           AgentID
	ref          string
	caller       Caller
	accountKey   uint32
	name         string
	status       string
	refPinned    bool
	refMandatory bool
	// seq is the registration order; it starts at 1 and never repeats.
	seq         uint64
	prevName    string
	prevNameAt  time.Time
	prevTimer   Timer
	lastAddress string
	// lastUniqueAddress tracks the unique address announced last, so a change
	// of either address sends agent_changed.
	lastUniqueAddress string
	public            map[string]string
	// regs holds an agent's open registrations in attachment order.
	regs []*adapterReg
	// session is the live session entry of a session-bound agent; nil for a
	// plain agent.
	session *sessionEntry

	introduced bool
}

type agentSnapshot struct {
	ID               AgentID
	Name             string
	Ref              string
	RefPinned        bool
	RefMandatory     bool
	PrevName         string
	Address          string
	UniqueAddress    string
	Caller           Caller
	Hand             handoff
	NameOwnerUID     uint32
	NameOwned        bool
	PrevNameOwnerUID uint32
	PrevNameOwned    bool
}

func (b *Broker) lookupAgent(id AgentID) (agentSnapshot, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	a, ok := b.agents[id]
	if !ok {
		return agentSnapshot{}, false
	}
	snap := b.snapshotLocked(a)
	if b.nameOwnerPushPending {
		// A read may have expired a name and moved ownership; push the change
		// and take the snapshot again with the new refs.
		b.recomputeRefsLocked()
		b.nameOwnerPushPending = false
		if a, ok = b.agents[id]; ok {
			snap = b.snapshotLocked(a)
		}
	}
	return snap, true
}

func (b *Broker) allAgents() []agentSnapshot {
	b.mu.Lock()
	defer b.mu.Unlock()
	snapshot := func() []agentSnapshot {
		out := make([]agentSnapshot, 0, len(b.agents))
		for _, a := range b.agents {
			out = append(out, b.snapshotLocked(a))
		}
		sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
		return out
	}
	out := snapshot()
	if b.nameOwnerPushPending {
		// A snapshot may have expired a name and moved ownership; push the
		// change and rebuild so the caller sees the post-change refs.
		b.recomputeRefsLocked()
		b.nameOwnerPushPending = false
		out = snapshot()
	}
	return out
}

// snapshotLocked builds a's snapshot. Callers must hold Broker.mu.
func (b *Broker) snapshotLocked(a *agent) agentSnapshot {
	now := b.deps.Clock.Now()
	ownerUID, owned := b.nameOwnerOfLocked(a.name, now)
	var prevOwnerUID uint32
	var prevOwned bool
	if a.prevName != "" {
		prevOwnerUID, prevOwned = b.nameOwnerOfLocked(a.prevName, now)
	}
	needRef := b.nameNeedsRefLocked(a)
	return agentSnapshot{
		ID:               a.id,
		Name:             a.name,
		Ref:              a.ref,
		RefPinned:        a.refPinned,
		RefMandatory:     needRef,
		PrevName:         a.prevName,
		Address:          FormatDisplay(a.name, a.ref, b.localAlias(), needRef),
		UniqueAddress:    b.uniqueAddressOf(a),
		Caller:           a.caller,
		Hand:             adapterHandoff{broker: b, id: a.id, uid: a.caller.UID},
		NameOwnerUID:     ownerUID,
		NameOwned:        owned,
		PrevNameOwnerUID: prevOwnerUID,
		PrevNameOwned:    prevOwned,
	}
}

// agentHolder is the account and adapter processes that held an agent when it
// left the table, so a direct-copy receiver that lost its agent can still read
// the ended status of its offer.
type agentHolder struct {
	UID  uint32
	PIDs []int32
}

// matches reports whether caller is one of the holders.
func (h agentHolder) matches(c Caller) bool {
	if h.UID != c.UID {
		return false
	}
	for _, pid := range h.PIDs {
		if pid == c.PID {
			return true
		}
	}
	return false
}

// goneAgent is one agent that left the table, with the holders it had.
type goneAgent struct {
	id     AgentID
	holder agentHolder
}

// onUnregister registers a callback that runs outside Broker.mu whenever an
// agent leaves the table.
func (b *Broker) onUnregister(f func(id AgentID)) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.unregHooks = append(b.unregHooks, f)
}

// publicTopicSet returns the public topic declarations as a name-to-description
// map, taking the first description in Agent-ID order.
func (b *Broker) publicTopicSet() map[string]string {
	b.mu.Lock()
	defer b.mu.Unlock()
	ids := make([]AgentID, 0, len(b.agents))
	for id := range b.agents {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	out := make(map[string]string)
	for _, id := range ids {
		for name, description := range b.agents[id].public {
			if _, ok := out[name]; !ok {
				out[name] = description
			}
		}
	}
	return out
}

// agentFor resolves the agent named by an RPC for the caller that carries ctx.
func (b *Broker) agentFor(ctx context.Context, id string) (*agent, error) {
	caller, ok := CallerFrom(ctx)
	if !ok {
		return nil, Errorf(localpb.ErrorCode_ERROR_CODE_INTERNAL, "no caller identified on this connection")
	}
	if hook := agentCallMuWaitHook; hook != nil {
		hook("agentFor")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	a, ok := b.agents[AgentID(id)]
	if !ok || a.caller.UID != caller.UID {
		return nil, Errorf(localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED,
			"agent %q is not registered for this account", id)
	}
	return a, nil
}

// localAlias returns the effective alias. Once Config.Get fails during shutdown
// it keeps the last valid value so addresses still render. Callers must hold
// Broker.mu.
func (b *Broker) localAlias() string {
	v, err := b.deps.Config.Get("broker.alias")
	if err != nil {
		return b.lastAlias
	}
	if ValidAlias(v.String) {
		b.lastAlias = v.String
	}
	return v.String
}

// addressOf renders a's display address. Callers must hold Broker.mu.
func (b *Broker) addressOf(a *agent) string {
	return b.formatDisplayLocked(a, b.nameNeedsRefLocked(a))
}

// uniqueAddressOf renders a's unique address under this Broker's fingerprint.
// Callers must hold Broker.mu.
func (b *Broker) uniqueAddressOf(a *agent) string {
	var fp [32]byte
	if id, ok := b.selfFingerprint(); ok {
		fp = [32]byte(id)
	}
	return FormatUnique(a.name, a.ref, fp)
}

// senderFieldOf renders a's sender field under this Broker's alias and
// fingerprint. It returns the empty string where FormatSender reports not ok.
// Callers must hold Broker.mu.
func (b *Broker) senderFieldOf(a *agent) string {
	var fp [32]byte
	if id, ok := b.selfFingerprint(); ok {
		fp = [32]byte(id)
	}
	out, ok := FormatSender(a.name, a.ref, b.localAlias(), b.nameNeedsRefLocked(a), fp)
	if !ok {
		return ""
	}
	return out
}

// formatDisplayLocked renders a's address with the needRef decision already
// made. Callers must hold Broker.mu.
func (b *Broker) formatDisplayLocked(a *agent, needRef bool) string {
	return FormatDisplay(a.name, a.ref, b.localAlias(), needRef)
}

// nameNeedsRefLocked reports whether a's address must carry a ref. Callers must
// hold Broker.mu.
func (b *Broker) nameNeedsRefLocked(a *agent) bool {
	_, needRef := b.nameRefFlagsLocked(a, b.deps.Clock.Now())
	return needRef
}

// nameRefFlagsLocked returns whether a's name is owned by another account and
// whether its address must carry a ref. Callers must hold Broker.mu.
func (b *Broker) nameRefFlagsLocked(a *agent, now time.Time) (pinned, needRef bool) {
	owner, ok := b.nameOwnerOfLocked(a.name, now)
	if !ok {
		return false, b.nameCountLocked(a.name) > 1
	}
	if owner != a.caller.UID {
		return true, true
	}
	return false, b.ownerNameCountLocked(a.name, owner) > 1
}

// nameCountLocked returns how many agents carry name. Callers must hold
// Broker.mu.
func (b *Broker) nameCountLocked(name string) int {
	n := 0
	for _, a := range b.agents {
		if a.name == name {
			n++
		}
	}
	return n
}

// ownerNameCountLocked returns how many of uid's agents carry name. Callers
// must hold Broker.mu.
func (b *Broker) ownerNameCountLocked(name string, uid uint32) int {
	n := 0
	for _, a := range b.agents {
		if a.name == name && a.caller.UID == uid {
			n++
		}
	}
	return n
}

// recomputeRefsLocked recalculates every agent's ref and whether it must show
// one, then pushes the change to the topic table and to each registration
// stream; a newly seen agent is introduced with its initial roster entry and no
// agent_changed event. An agent whose name belongs to another account, or that
// cannot fit an address under any alias, keeps the full 12-character prefix of
// its ID. Callers must hold Broker.mu.
func (b *Broker) recomputeRefsLocked() {
	ids := make([]AgentID, 0, len(b.agents))
	for id := range b.agents {
		ids = append(ids, id)
	}
	refs := ComputeRefs(ids)
	now := b.deps.Clock.Now()
	for id, a := range b.agents {
		ref := refs[id]
		pinned, needRef := b.nameRefFlagsLocked(a, now)
		// A shortened name is accepted only with the full ref; use the longest
		// alias so the decision holds for every viewer. The sender field is 13
		// code points longer than the display address, so a name that fits the
		// display address but not the sender field also needs the full ref.
		if pinned || truncatedNeedsFullRef(a.name, ref, needRef) {
			ref = shortID(id)
		}
		member := b.memberLocked(a, ref, pinned)
		a.refPinned = pinned
		mandatoryChanged := a.refMandatory != needRef
		a.refMandatory = needRef
		if !a.introduced {
			a.ref = ref
			a.introduced = true
			a.lastAddress = b.formatDisplayLocked(a, needRef)
			a.lastUniqueAddress = b.uniqueAddressOf(a)
			b.deps.Topics.AgentChanged(id, member)
			continue
		}
		refChanged := a.ref != ref
		a.ref = ref
		address := b.formatDisplayLocked(a, needRef)
		unique := b.uniqueAddressOf(a)
		if refChanged || mandatoryChanged || address != a.lastAddress || unique != a.lastUniqueAddress {
			// The topic table must see the roster before a client can observe
			// the event on its stream.
			b.deps.Topics.AgentChanged(id, member)
			b.pushAgentChangedLocked(a)
		}
	}
}

// truncatedNeedsFullRef reports whether name shortened under the display
// address's budget or the longer sender field's must carry the full ref.
func truncatedNeedsFullRef(name, ref string, needRef bool) bool {
	return addressNameTruncates(name, ref, maxAddressAlias(), needRef) ||
		senderFieldTruncates(name, ref, maxAddressAlias(), needRef)
}

// memberLocked builds a's roster entry; pinned marks a name that belongs to
// another account. Callers must hold Broker.mu.
func (b *Broker) memberLocked(a *agent, ref string, pinned bool) Member {
	return Member{
		Name:        a.name,
		Ref:         ref,
		Status:      topicStatus(a.status),
		PrevName:    a.prevName,
		Account:     topic.SanitizeAccountName(callerAccount(a.caller)),
		RefRequired: pinned,
	}
}

// unregisterLocked removes a from the table recording the holders its current
// registrations state. Callers must hold Broker.mu.
func (b *Broker) unregisterLocked(a *agent) []func() {
	holder := agentHolder{UID: a.caller.UID, PIDs: []int32{a.caller.PID}}
	if len(a.regs) > 0 {
		holder.PIDs = holder.PIDs[:0]
		for _, r := range a.regs {
			holder.PIDs = append(holder.PIDs, r.caller.PID)
		}
	}
	return b.unregisterLockedWithHolder(a, holder)
}

// unregisterLockedWithHolder removes a from the table and its topic memberships,
// recording holder for its offers. Callers must hold Broker.mu.
func (b *Broker) unregisterLockedWithHolder(a *agent, holder agentHolder) []func() {
	if b.offers != nil {
		b.offers.noteRemovedHolder(a.id, holder)
	}
	delete(b.agents, a.id)
	b.releaseNameOwnerLocked(a.name, a.caller.UID, b.deps.Clock.Now())
	b.endSessionKeyLocked(a, b.deps.Clock.Now())
	b.deps.Topics.LeaveAll(a.id)

	names := make([]string, 0, len(a.public))
	for name := range a.public {
		names = append(names, name)
	}
	b.retireOrphanedPublicTopicsLocked(a, names)

	if a.prevTimer != nil {
		a.prevTimer.Stop()
		a.prevTimer = nil
	}

	b.recomputeRefsLocked()
	b.gone = append(b.gone, goneAgent{id: a.id, holder: holder})
	b.log.Info(EvAgentUnregistered, "agent", shortID(a.id), "name", a.name)
	return nil
}

// retireOrphanedPublicTopicsLocked retires the public topics in names that no
// other agent uses and clears them from a. Callers must hold Broker.mu.
func (b *Broker) retireOrphanedPublicTopicsLocked(a *agent, names []string) {
	for _, name := range names {
		if b.publicTopicInUseLocked(name) {
			continue
		}
		if b.deps.Directory != nil {
			b.deps.Directory.RetirePublicTopic(name)
		}
	}
	for _, name := range names {
		delete(a.public, name)
	}
}

// publicTopicInUseLocked reports whether any agent has declared the public
// topic name. Callers must hold Broker.mu.
func (b *Broker) publicTopicInUseLocked(name string) bool {
	for _, other := range b.agents {
		if _, ok := other.public[name]; ok {
			return true
		}
	}
	return false
}

// unlockAndNotify releases Broker.mu, which the caller must hold, then runs the
// watch stops and the unregistration hooks for agents that left the table.
func (b *Broker) unlockAndNotify(stops []func()) {
	gone := b.gone
	b.gone = nil
	b.mu.Unlock()
	for _, stop := range stops {
		stop()
	}
	for _, g := range gone {
		for _, f := range b.unregHooks {
			f(g.id)
		}
	}
}

// topicStatus maps an adapter's status to the value the topic table carries;
// unknown values become the empty string.
func topicStatus(s string) string {
	switch s {
	case "idle", "busy", "waiting", "shell":
		return s
	default:
		return ""
	}
}

func statusToProto(s string) localpb.AgentStatus {
	switch s {
	case "idle":
		return localpb.AgentStatus_AGENT_STATUS_IDLE
	case "busy":
		return localpb.AgentStatus_AGENT_STATUS_BUSY
	case "waiting":
		return localpb.AgentStatus_AGENT_STATUS_WAITING
	case "shell":
		return localpb.AgentStatus_AGENT_STATUS_SHELL
	default:
		return localpb.AgentStatus_AGENT_STATUS_UNSPECIFIED
	}
}

// shortID returns the first 12 characters of id, or id itself when shorter.
func shortID(id AgentID) string {
	if len(id) > 12 {
		return string(id[:12])
	}
	return string(id)
}
