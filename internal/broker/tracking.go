package broker

import (
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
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

	if nameChanged {
		// A rename can move either name between accounts, changing refs, pins
		// and the need for a ref for this agent and for every other agent
		// carrying either name; recomputeRefsLocked updates and pushes them.
		b.recomputeRefsLocked()
	}
	if nameChanged || statusChanged {
		// The topic table must see the new name, the previous name and the
		// status even when no ref changed.
		b.deps.Topics.AgentChanged(a.id, b.memberLocked(a, a.ref, a.refPinned))
		// A rename whose rendered address is unchanged still moves the previous
		// name, so announce it here.
		if nameChanged && a.lastAddress == oldAddress {
			b.pushAgentChangedLocked(a)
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
