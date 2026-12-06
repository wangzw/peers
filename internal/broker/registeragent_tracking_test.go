package broker

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
)

// TestRegisterAgentRenameUpdatesAddressAndPrevName checks that a name report
// moves the stream address and the topic table to the new name while keeping
// the previous one.
func TestRegisterAgentRenameUpdatesAddressAndPrevName(t *testing.T) {
	tb := newTestBroker(t)
	a := registerAgentAs(t, tb, nil, "api-worker",
		withStableID("api-1"), withStatus(localpb.AgentStatus_AGENT_STATUS_UNSPECIFIED))
	drainNotify(tb.topics.notify)

	a.rename("api-v2")

	event := a.changed(eventTimeout)
	if got := event.GetAgentAddress(); got != "api-v2@hostA" {
		t.Fatalf("agent_address = %q, want api-v2@hostA", got)
	}
	if got := event.GetPreviousName(); got != "api-worker" {
		t.Fatalf("previous_name = %q, want api-worker", got)
	}
	if got := event.GetAgentId(); got != string(a.id) {
		t.Fatalf("agent_id = %q, want %q", got, a.id)
	}

	call, ok := tb.topics.LastAgentChanged(a.id)
	if !ok {
		t.Fatal("the topic table did not see the rename")
	}
	if call.Name != "api-v2" || call.PrevName != "api-worker" || call.Status != "" {
		t.Fatalf("AgentChanged = %+v, want name api-v2, prev api-worker, empty status", call)
	}
}

// TestRegisterAgentRenameUpdatesTopicBeforeStreamEvent checks that the topic
// table is updated with the rename before a registration can observe its
// agent_changed: while the table's update is held back, no event arrives.
func TestRegisterAgentRenameUpdatesTopicBeforeStreamEvent(t *testing.T) {
	tb := newTestBroker(t)
	a := registerAgentAs(t, tb, nil, "api-worker",
		withStableID("api-1"), withStatus(localpb.AgentStatus_AGENT_STATUS_UNSPECIFIED))
	drainNotify(tb.topics.notify)

	gate := make(chan struct{})
	entered := make(chan struct{}, 2)
	tb.topics.blockAgentChanged = gate
	tb.topics.agentChangedEntered = entered
	release := sync.OnceFunc(func() { close(gate) })
	defer release()

	a.rename("api-v2")

	select {
	case <-entered:
	case <-time.After(eventTimeout):
		t.Fatal("the topic table never saw the rename")
	}
	// The table's update is still in progress, so the event that announces it
	// must not have been sent.
	a.expectNoChange(200 * time.Millisecond)
	release()

	event := a.changed(eventTimeout)
	if got := event.GetAgentAddress(); got != "api-v2@hostA" {
		t.Fatalf("agent_address = %q, want api-v2@hostA", got)
	}
	call, ok := tb.topics.LastAgentChanged(a.id)
	if !ok || call.Name != "api-v2" || call.PrevName != "api-worker" {
		t.Fatalf("AgentChanged = %+v, want name api-v2, prev api-worker", call)
	}
}

// TestRegisterAgentPrevNameExpiresAfterTenMinutes checks that the previous name
// is cleared and announced after the ten-minute retention window.
func TestRegisterAgentPrevNameExpiresAfterTenMinutes(t *testing.T) {
	tb := newTestBroker(t)
	a := registerAgentAs(t, tb, nil, "api-worker", withStableID("api-1"))
	drainNotify(tb.topics.notify)

	a.rename("api-v2")
	a.changed(eventTimeout)

	tb.clock.Advance(10*time.Minute - time.Nanosecond)
	if snap, ok := tb.b.lookupAgent(a.id); !ok || snap.PrevName != "api-worker" {
		t.Fatalf("previous name before the retention window ended = %q (present %v), want api-worker",
			snap.PrevName, ok)
	}

	tb.clock.Advance(time.Nanosecond)
	event := a.changed(eventTimeout)
	if got := event.GetPreviousName(); got != "" {
		t.Fatalf("previous_name after expiry = %q, want empty", got)
	}
	if got := event.GetAgentAddress(); got != "api-v2@hostA" {
		t.Fatalf("agent_address after expiry = %q, want api-v2@hostA", got)
	}

	call, ok := tb.topics.LastAgentChanged(a.id)
	if !ok || call.PrevName != "" {
		t.Fatalf("AgentChanged after expiry = %+v, want an empty previous name", call)
	}
}

// TestRegisterAgentSecondRenameRestartsPrevNameTimer checks that a second rename
// replaces the previous name and restarts its retention timer.
func TestRegisterAgentSecondRenameRestartsPrevNameTimer(t *testing.T) {
	tb := newTestBroker(t)
	a := registerAgentAs(t, tb, nil, "a", withStableID("api-1"))

	a.rename("b")
	a.changed(eventTimeout)
	tb.clock.Advance(5 * time.Minute)

	a.rename("c")
	event := a.changed(eventTimeout)
	if got := event.GetPreviousName(); got != "b" {
		t.Fatalf("previous_name = %q, want b", got)
	}

	// The timer of the first rename would fire here; the second must stop it.
	tb.clock.Advance(5 * time.Minute)
	if snap, ok := tb.b.lookupAgent(a.id); !ok || snap.PrevName != "b" {
		t.Fatalf("previous name ten minutes after the first rename = %q, want b", snap.PrevName)
	}
	a.expectNoChange(200 * time.Millisecond)

	tb.clock.Advance(5 * time.Minute)
	if event := a.changed(eventTimeout); event.GetPreviousName() != "" {
		t.Fatalf("previous_name after the second timer expired = %q, want empty", event.GetPreviousName())
	}
}

// TestRegisterAgentIDAndRefStableAcrossRename checks that a rename leaves the
// agent ID, ref, topic membership and status report path unchanged.
func TestRegisterAgentIDAndRefStableAcrossRename(t *testing.T) {
	tb := newTestBroker(t)
	a := registerAgentAs(t, tb, nil, "worker", withStableID("api-1"))

	if err := tb.topics.Join(a.id, "t1"); err != nil {
		t.Fatalf("Join: %v", err)
	}
	tb.b.mu.Lock()
	ref := tb.b.agents[a.id].ref
	tb.b.mu.Unlock()

	a.rename("worker2")
	a.changed(eventTimeout)
	drainNotify(tb.topics.notify)

	a.setStatus(localpb.AgentStatus_AGENT_STATUS_BUSY)

	select {
	case <-tb.topics.notify:
	case <-time.After(eventTimeout):
		t.Fatal("the status change did not reach the topic table")
	}
	call, ok := tb.topics.LastAgentChanged(a.id)
	if !ok || call.Status != "busy" {
		t.Fatalf("AgentChanged after a rename and a status change = %+v, want status busy", call)
	}

	// A status change alone moves neither the address nor the roster.
	a.expectNoChange(300 * time.Millisecond)

	snap, ok := tb.b.lookupAgent(a.id)
	if !ok {
		t.Fatal("the agent left the table")
	}
	if snap.ID != a.id {
		t.Fatalf("agent id = %s, want %s", snap.ID, a.id)
	}
	if snap.Ref != ref {
		t.Fatalf("ref = %q, want %q", snap.Ref, ref)
	}
	if snap.Name != "worker2" || snap.Address != "worker2@hostA" {
		t.Fatalf("snapshot = name %q address %q, want worker2 and worker2@hostA", snap.Name, snap.Address)
	}
	if topics := tb.topics.TopicsOf(a.id); len(topics) != 1 || topics[0] != "t1" {
		t.Fatalf("topics = %v, want [t1]", topics)
	}
}

// TestRegisterAgentRenameNotifiesTopicOnce checks that a rename reaches the
// topic table exactly once. A second notification would arrive after the
// agent_changed event that announces the same rename, so a reader that waits for
// the next notification could take the rename for a later status change.
func TestRegisterAgentRenameNotifiesTopicOnce(t *testing.T) {
	tb := newTestBroker(t)
	a := registerAgentAs(t, tb, nil, "worker", withStableID("api-1"))
	tb.topics.ResetCalls()

	a.rename("worker2")
	a.changed(eventTimeout)

	// One stream handles its reports in order, so once this status change
	// reaches the table every notification of the earlier rename has been
	// recorded.
	a.setStatus(localpb.AgentStatus_AGENT_STATUS_BUSY)
	waitForReg(t, "the status change to reach the topic table", func() bool {
		call, ok := tb.topics.LastAgentChanged(a.id)
		return ok && call.Status == "busy"
	})

	calls := tb.topics.AgentChangedCalls()
	if len(calls) != 2 {
		t.Fatalf("a rename and a status change made %d AgentChanged calls, want 2: %+v", len(calls), calls)
	}
	if calls[0].Name != "worker2" || calls[0].PrevName != "worker" {
		t.Fatalf("rename AgentChanged = %+v, want name worker2 and previous name worker", calls[0])
	}
	if calls[1].Status != "busy" {
		t.Fatalf("status AgentChanged = %+v, want status busy", calls[1])
	}
}

// TestRegisterAgentRenameAndStatusChangeNotifyOnce checks that one update that
// changes both the name and the status reaches the topic table once, carrying
// the new name and the new status.
func TestRegisterAgentRenameAndStatusChangeNotifyOnce(t *testing.T) {
	tb := newTestBroker(t)
	registerAgentAs(t, tb, nil, "worker", withStableID("api-1"))
	tb.topics.ResetCalls()

	// Re-registering the same stable identifier attaches to the same agent and
	// applies the stated name and status as one update.
	registerAgentAs(t, tb, nil, "worker2",
		withStableID("api-1"), withStatus(localpb.AgentStatus_AGENT_STATUS_BUSY))

	calls := tb.topics.AgentChangedCalls()
	if len(calls) != 1 {
		t.Fatalf("one update changing name and status made %d AgentChanged calls, want 1: %+v", len(calls), calls)
	}
	if calls[0].Name != "worker2" || calls[0].PrevName != "worker" || calls[0].Status != "busy" {
		t.Fatalf("AgentChanged = %+v, want name worker2, previous name worker, status busy", calls[0])
	}
}

// TestRegisterAgentRenameWithUnchangedAddressNotifiesTopic checks that a rename
// whose rendered display address is unchanged, because two long names shorten
// to the same address, still reaches the topic table once with the full new name
// and the previous name.
func TestRegisterAgentRenameWithUnchangedAddressNotifiesTopic(t *testing.T) {
	tb := newTestBroker(t)
	prefix := strings.Repeat("a", 60)
	oldName := prefix + "-one"
	newName := prefix + "-two"
	a := registerAgentAs(t, tb, nil, oldName, withStableID("api-1"))

	before, ok := tb.b.lookupAgent(a.id)
	if !ok {
		t.Fatal("the agent is not in the table")
	}
	tb.topics.ResetCalls()

	a.rename(newName)
	a.changed(eventTimeout)

	// One stream handles its reports in order, so once this status change
	// reaches the table every notification of the earlier rename has been
	// recorded.
	a.setStatus(localpb.AgentStatus_AGENT_STATUS_BUSY)
	waitForReg(t, "the status change to reach the topic table", func() bool {
		call, ok := tb.topics.LastAgentChanged(a.id)
		return ok && call.Status == "busy"
	})

	after, ok := tb.b.lookupAgent(a.id)
	if !ok {
		t.Fatal("the agent left the table")
	}
	if after.Address != before.Address {
		t.Fatalf("address after the rename = %q, want the unchanged %q", after.Address, before.Address)
	}

	calls := tb.topics.AgentChangedCalls()
	if len(calls) != 2 {
		t.Fatalf("the rename and the status change made %d AgentChanged calls, want 2: %+v", len(calls), calls)
	}
	if calls[0].Name != newName || calls[0].PrevName != oldName {
		t.Fatalf("rename AgentChanged = %+v, want name %q and previous name %q", calls[0], newName, oldName)
	}
	if calls[1].Status != "busy" {
		t.Fatalf("status AgentChanged = %+v, want status busy", calls[1])
	}
}

// TestRegisterAgentStatusChangeNotifiesTopicOnce checks that a status change
// alone reaches the topic table once.
func TestRegisterAgentStatusChangeNotifiesTopicOnce(t *testing.T) {
	tb := newTestBroker(t)
	a := registerAgentAs(t, tb, nil, "worker", withStableID("api-1"))
	tb.topics.ResetCalls()

	a.setStatus(localpb.AgentStatus_AGENT_STATUS_BUSY)
	waitForReg(t, "the status change to reach the topic table", func() bool {
		call, ok := tb.topics.LastAgentChanged(a.id)
		return ok && call.Status == "busy"
	})

	calls := tb.topics.AgentChangedCalls()
	if len(calls) != 1 {
		t.Fatalf("a status change made %d AgentChanged calls, want 1: %+v", len(calls), calls)
	}
	if calls[0].Status != "busy" {
		t.Fatalf("AgentChanged = %+v, want status busy", calls[0])
	}
}

// TestRegisterAgentStatusChangeReachesTopic checks that a status report reaches
// the topic table and that an unknown status becomes empty.
func TestRegisterAgentStatusChangeReachesTopic(t *testing.T) {
	tb := newTestBroker(t)
	a := registerAgentAs(t, tb, nil, "status", withStableID("api-1"))
	drainNotify(tb.topics.notify)

	a.setStatus(localpb.AgentStatus_AGENT_STATUS_BUSY)
	select {
	case <-tb.topics.notify:
	case <-time.After(eventTimeout):
		t.Fatal("the status change did not reach the topic table")
	}
	call, ok := tb.topics.LastAgentChanged(a.id)
	if !ok || call.Status != "busy" {
		t.Fatalf("AgentChanged = %+v, want status busy", call)
	}
	// A status change alone does not move the address, so no agent_changed.
	a.expectNoChange(300 * time.Millisecond)

	a.setStatus(localpb.AgentStatus(99))
	select {
	case <-tb.topics.notify:
	case <-time.After(eventTimeout):
		t.Fatal("the second status change did not reach the topic table")
	}
	if call, _ := tb.topics.LastAgentChanged(a.id); call.Status != "" {
		t.Fatalf("AgentChanged status = %q, want empty for an unknown status", call.Status)
	}
}

// TestRegisterAgentRenameChangesSiblingRefs checks that renaming one of two
// same-named agents drops the sibling's ref and announces both changes.
func TestRegisterAgentRenameChangesSiblingRefs(t *testing.T) {
	tb := newTestBroker(t)
	first := registerAgentAs(t, tb, nil, "w", withStableID("sibling-1"))
	second := registerAgentAs(t, tb, nil, "w", withStableID("sibling-2"))

	firstSnap, ok := tb.b.lookupAgent(first.id)
	if !ok {
		t.Fatal("the first agent is not in the table")
	}
	if firstSnap.Address == "w@hostA" {
		t.Fatalf("first address = %q, want a ref because both agents are named w", firstSnap.Address)
	}
	secondSnap, ok := tb.b.lookupAgent(second.id)
	if !ok {
		t.Fatal("the second agent is not in the table")
	}
	if secondSnap.Address == "w@hostA" {
		t.Fatalf("second address = %q, want a ref because both agents are named w", secondSnap.Address)
	}

	if event := first.changed(eventTimeout); event.GetAgentAddress() != firstSnap.Address {
		t.Fatalf("agent_changed at the second registration = %q, want %q",
			event.GetAgentAddress(), firstSnap.Address)
	}

	first.rename("v")

	event := first.changed(eventTimeout)
	if event.GetAgentAddress() != "v@hostA" || event.GetPreviousName() != "w" {
		t.Fatalf("renamed event = address %q previous %q, want v@hostA and w",
			event.GetAgentAddress(), event.GetPreviousName())
	}

	sibling := second.changed(eventTimeout)
	if sibling.GetAgentAddress() != "w@hostA" {
		t.Fatalf("sibling address = %q, want w@hostA after the other agent was renamed",
			sibling.GetAgentAddress())
	}
	if sibling.GetPreviousName() != "" {
		t.Fatalf("sibling previous_name = %q, want empty", sibling.GetPreviousName())
	}
}

// TestRegisterAgentConcurrentRenamesAndDisconnect checks that a rename reaches
// the adapter while a stream of further renames is still arriving and that
// disconnecting mid-stream leaves no agent and drops its topics once.
func TestRegisterAgentConcurrentRenamesAndDisconnect(t *testing.T) {
	tb := newTestBroker(t)
	a := registerAgentAs(t, tb, nil, "racing", withStableID("race-1"))

	done := make(chan struct{})
	go func() {
		defer close(done)
		// The disconnect ends the stream under this loop; the failed send is how
		// the loop learns the stream is gone.
		for i := 0; ; i++ {
			err := a.send(&localpb.AgentUp{
				Event: &localpb.AgentUp_NameReport{NameReport: &localpb.NameReport{Name: fmt.Sprintf("racing-%d", i)}},
			})
			if err != nil {
				return
			}
		}
	}()

	// Wait for a rename to reach the adapter while the loop is still sending.
	// Once the client cancels, the Broker discards the registration's unsent
	// events, so an agent_changed raised around the disconnect need not arrive.
	event := a.changed(eventTimeout)
	if event.GetAgentId() != string(a.id) {
		t.Fatalf("agent_changed agent_id = %q, want %q", event.GetAgentId(), a.id)
	}
	if event.GetPreviousName() == "" {
		t.Fatalf("agent_changed after the renames began carries no previous name: %+v", event)
	}

	a.cancel()
	<-done

	waitForReg(t, "the agent to unregister under concurrent renames", func() bool {
		return tb.lockedAgentCount() == 0
	})
	if calls := tb.topics.LeaveAllCalls(); len(calls) != 1 || calls[0].Agent != a.id {
		t.Fatalf("LeaveAll calls = %v, want one for %s", calls, a.id)
	}
}
