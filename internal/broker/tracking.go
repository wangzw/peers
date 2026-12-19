package broker

import (
	"time"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// prevNameRetention is how long a renamed agent keeps advertising its previous
// name.
const prevNameRetention = 10 * time.Minute

// applyAgentStateLocked sets a's name and status from a report and announces
// every observable change: the topic table on a rename or status change, and
// agent_changed on every registration when the address or ref moves. Callers
// must hold Broker.mu.
func (b *Broker) applyAgentStateLocked(a *agent, name, status string) {
	oldName := a.name
	nameChanged := name != oldName
	statusChanged := status != a.status
	oldAddress := a.lastAddress
	oldUnique := a.lastUniqueAddress

	if nameChanged {
		a.prevName = oldName
		a.prevNameAt = b.deps.Clock.Now()
		if a.prevTimer != nil {
			a.prevTimer.Stop()
		}
		at := a.prevNameAt
		a.prevTimer = b.deps.Clock.AfterFunc(prevNameRetention, func() { b.expirePrevName(a, at) })
		a.name = name
		b.recordNameOwnerLocked(name, a.caller.UID, a.accountKey, a.prevNameAt)
		b.releaseNameOwnerLocked(oldName, a.caller.UID, a.prevNameAt)
		b.log.Info(EvAgentRenamed, "agent", shortID(a.id), "old_name", oldName, "new_name", name)
	}
	if statusChanged {
		a.status = status
	}

	// recomputeRefsLocked updates the topic table and queues agent_changed
	// together when a's rendered identity changes, and the roster it sends
	// already carries the new name, previous name and status. A rename changes
	// the unique address, which carries the whole name, so it always counts as
	// a push; a second notification would arrive after the event and read as a
	// later change.
	recomputePushed := false
	if nameChanged {
		b.recomputeRefsLocked()
		recomputePushed = a.lastAddress != oldAddress || a.lastUniqueAddress != oldUnique
	}
	if !recomputePushed {
		if nameChanged {
			// A rename recomputeRefsLocked did not push still moves the previous
			// name, so announce it here.
			b.deps.Topics.AgentChanged(a.id, b.memberLocked(a, a.ref, a.refPinned))
			b.pushAgentChangedLocked(a)
		} else if statusChanged {
			b.deps.Topics.AgentChanged(a.id, b.memberLocked(a, a.ref, a.refPinned))
		}
	}

	if nameChanged && a.session != nil {
		a.session.name = name
		if v := b.sessionValueLocked(a); v != nil {
			b.pushSessionValueLocked(a, v)
		}
	}
}

// expirePrevName clears the previous name of a once the retention window has
// passed; at is the prevNameAt the timer started with, so a later rename with its
// own timer is left alone.
func (b *Broker) expirePrevName(a *agent, at time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.agents[a.id] != a || a.prevName == "" || !a.prevNameAt.Equal(at) {
		return
	}
	a.prevName = ""
	a.prevTimer = nil
	b.deps.Topics.AgentChanged(a.id, b.memberLocked(a, a.ref, a.refPinned))
	b.pushAgentChangedLocked(a)
}

// pushAgentChangedLocked queues an agent_changed event on every registration of
// a and records the pushed address. Callers must hold Broker.mu.
func (b *Broker) pushAgentChangedLocked(a *agent) {
	address := b.addressOf(a)
	unique := b.uniqueAddressOf(a)
	a.lastAddress = address
	a.lastUniqueAddress = unique
	changed := &localpb.AgentChangedEvent{
		AgentId:            string(a.id),
		AgentAddress:       address,
		AgentUniqueAddress: unique,
		AgentSenderField:   b.senderFieldOf(a),
		Status:             statusToProto(a.status),
		PreviousName:       a.prevName,
	}
	down := &localpb.AgentDown{
		Event: &localpb.AgentDown_AgentChanged{AgentChanged: changed},
	}
	for _, r := range a.regs {
		r.out.push(down)
	}
}

// pushSessionValueLocked queues v as a session_value event on every open
// registration of a. Callers must hold Broker.mu.
func (b *Broker) pushSessionValueLocked(a *agent, v *localpb.SessionValue) {
	if a == nil || v == nil {
		return
	}
	for _, r := range a.regs {
		b.queueSessionValueLocked(r, v)
	}
}

// queueSessionValueLocked queues v as a session_value event on r. Callers must
// hold Broker.mu.
func (b *Broker) queueSessionValueLocked(r *adapterReg, v *localpb.SessionValue) {
	if r == nil || v == nil {
		return
	}
	r.out.push(&localpb.AgentDown{
		Event: &localpb.AgentDown_SessionValue{SessionValue: v},
	})
}
