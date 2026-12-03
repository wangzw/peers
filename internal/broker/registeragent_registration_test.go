package broker

import (
	"os"
	"testing"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/testkit/socktest"
)

// agentDownQueueLen returns how many events wait in a RegisterAgent stream's
// queue.
func agentDownQueueLen(q *agentDownQueue) int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.items)
}

// agentDownQueueAddresses returns the addresses of the queued agent_changed
// events, in order.
func agentDownQueueAddresses(q *agentDownQueue) []string {
	q.mu.Lock()
	defer q.mu.Unlock()
	var out []string
	for _, item := range q.items {
		if changed := item.GetAgentChanged(); changed != nil {
			out = append(out, changed.GetAgentAddress())
		}
	}
	return out
}

// TestRegisterAgentQueueCoalescesAgentChanges checks that an agent_changed
// replaces an unsent one for the same agent while different agents stay
// separate.
func TestRegisterAgentQueueCoalescesAgentChanges(t *testing.T) {
	q := newAgentDownQueue()
	first := testAgentID("aaaaaa1")
	second := testAgentID("bbbbbb1")

	q.push(agentChangedDown(string(first), "one@hostA"))
	q.push(agentChangedDown(string(first), "two@hostA"))
	if n := agentDownQueueLen(q); n != 1 {
		t.Fatalf("queued events after two changes for one agent = %d, want 1", n)
	}
	if got := agentDownQueueAddresses(q); len(got) != 1 || got[0] != "two@hostA" {
		t.Fatalf("queued addresses = %v, want only two@hostA", got)
	}

	q.push(agentChangedDown(string(second), "other@hostA"))
	if n := agentDownQueueLen(q); n != 2 {
		t.Fatalf("queued events after a change for another agent = %d, want 2", n)
	}

	q.push(agentChangedDown(string(second), "other2@hostA"))
	if n := agentDownQueueLen(q); n != 2 {
		t.Fatalf("queued events after a second change for another agent = %d, want 2", n)
	}
	if got := agentDownQueueAddresses(q); len(got) != 2 || got[0] != "two@hostA" || got[1] != "other2@hostA" {
		t.Fatalf("queued addresses = %v, want [two@hostA other2@hostA]", got)
	}
}

// TestRegisterAgentQueueKeepsOtherEvents checks that coalescing touches only a
// trailing agent_changed, leaving other events in order.
func TestRegisterAgentQueueKeepsOtherEvents(t *testing.T) {
	q := newAgentDownQueue()
	first := testAgentID("aaaaaa2")

	q.push(&localpb.AgentDown{Event: &localpb.AgentDown_RegistrationComplete{
		RegistrationComplete: &localpb.RegistrationComplete{AgentId: string(first)},
	}})
	q.push(agentChangedDown(string(first), "renamed@hostA"))
	q.push(agentChangedDown(string(first), "renamed-again@hostA"))

	if n := agentDownQueueLen(q); n != 2 {
		t.Fatalf("queued events = %d, want the completion plus one merged change", n)
	}
	q.mu.Lock()
	head := q.items[0]
	q.mu.Unlock()
	if head.GetRegistrationComplete() == nil {
		t.Fatalf("queued head = %v, want registration_complete", head)
	}

	q.push(&localpb.AgentDown{Event: &localpb.AgentDown_NotRegistered{
		NotRegistered: &localpb.RegistrationProblem{},
	}})
	if n := agentDownQueueLen(q); n != 3 {
		t.Fatalf("queued events after a not_registered = %d, want 3", n)
	}
}

// TestRegisterAgentRefusesSymlinkedInboxSocket checks that the socket ownership
// check does not follow a symlink to a socket the caller's account owns.
func TestRegisterAgentRefusesSymlinkedInboxSocket(t *testing.T) {
	tb := newTestBroker(t)
	target := testInboxSocket(t)
	link := socktest.Path(t, "inbox.sock")
	if err := os.Symlink(target, link); err != nil {
		t.Fatalf("symlink %s -> %s: %v", link, target, err)
	}

	as := startAgentRegistration(t, tb.client, &localpb.Registration{
		Name: "bot", StableId: link, InboxSocketPath: link,
	})
	assertAgentRefusal(t, as.closeErr(eventTimeout),
		localpb.ErrorCode_ERROR_CODE_PERMISSION_DENIED, "the inbox socket does not belong to this account")
}

// TestRegisterAgentAutoJoinFromConfig checks that topics.auto_join sets the
// registration_complete auto-join value of an adapter registration.
func TestRegisterAgentAutoJoinFromConfig(t *testing.T) {
	tb := newTestBroker(t)
	tb.cfg.setValue("topics.auto_join", config.Value{Kind: config.KindBool, Bool: false})

	as := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "manual", StableId: "manual-1"})
	if as.complete(eventTimeout).GetAutoJoin() {
		t.Fatal("auto_join = true, want false")
	}
}

// TestRegisterAgentConcurrentAttachAndDisconnect checks that concurrent
// registrations with one statement share one agent and that only the last one
// ending removes it and leaves its topics once.
func TestRegisterAgentConcurrentAttachAndDisconnect(t *testing.T) {
	const n = 20
	tb := newTestBroker(t)
	streams := make([]*agentStream, n)
	for i := range streams {
		streams[i] = startAgentRegistration(t, tb.client, &localpb.Registration{Name: "crowd", StableId: "crowd-1"})
	}

	var id AgentID
	for i, as := range streams {
		complete := as.complete(eventTimeout)
		if i == 0 {
			id = AgentID(complete.GetAgentId())
		}
		if got := AgentID(complete.GetAgentId()); got != id {
			t.Fatalf("registration %d agent id = %s, want %s", i, got, id)
		}
	}
	if got := tb.lockedAgentCount(); got != 1 {
		t.Fatalf("agent count with %d registrations = %d, want 1", n, got)
	}
	registrationCount := func() int {
		tb.b.mu.Lock()
		defer tb.b.mu.Unlock()
		a, ok := tb.b.agents[id]
		if !ok {
			return 0
		}
		return len(a.regs)
	}
	waitForReg(t, "every registration to attach", func() bool { return registrationCount() == n })

	streams[0].cancel()
	waitForReg(t, "one registration to detach", func() bool { return registrationCount() == n-1 })
	if got := tb.lockedAgentCount(); got != 1 {
		t.Fatalf("agent count after one registration ended = %d, want 1", got)
	}
	if calls := tb.topics.LeaveAllCalls(); len(calls) != 0 {
		t.Fatalf("LeaveAll calls while a registration holds the agent = %d, want 0", len(calls))
	}

	for _, as := range streams[1:] {
		as.cancel()
	}
	waitForReg(t, "every registration to detach", func() bool { return tb.lockedAgentCount() == 0 })
	if calls := tb.topics.LeaveAllCalls(); len(calls) != 1 {
		t.Fatalf("LeaveAll calls = %d, want 1", len(calls))
	}
}
