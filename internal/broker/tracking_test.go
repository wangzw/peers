package broker

import (
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

func testSessionValue(id, name string) *localpb.SessionValue {
	return &localpb.SessionValue{SessionId: id, Name: name}
}

// TestPushSessionValueQueuesOnEveryRegistration checks that a session value is
// queued on every open registration of an agent and merges with an unsent one.
func TestPushSessionValueQueuesOnEveryRegistration(t *testing.T) {
	b := &Broker{}
	first := &adapterReg{out: newAgentDownQueue()}
	second := &adapterReg{out: newAgentDownQueue()}
	a := &agent{regs: []*adapterReg{first, second}}

	v1 := testSessionValue("S1", "one")
	b.pushSessionValueLocked(a, v1)
	for name, r := range map[string]*adapterReg{"first": first, "second": second} {
		if n := agentDownQueueLen(r.out); n != 1 {
			t.Fatalf("%s registration queued %d events, want 1", name, n)
		}
		if got := r.out.items[0].GetSessionValue(); got != v1 {
			t.Fatalf("%s registration queued session value %v, want %v", name, got, v1)
		}
	}

	v2 := testSessionValue("S2", "two")
	b.pushSessionValueLocked(a, v2)
	for name, r := range map[string]*adapterReg{"first": first, "second": second} {
		if n := agentDownQueueLen(r.out); n != 1 {
			t.Fatalf("%s registration queued %d events after a second value, want 1 merged event", name, n)
		}
		if got := r.out.items[0].GetSessionValue(); got != v2 {
			t.Fatalf("%s registration queued session value %v, want the latest %v", name, got, v2)
		}
	}
}

// TestQueueSessionValueQueuesOnOneRegistration checks that queueSessionValueLocked
// queues a value on one registration and ignores nil values.
func TestQueueSessionValueQueuesOnOneRegistration(t *testing.T) {
	b := &Broker{}
	r := &adapterReg{out: newAgentDownQueue()}
	b.queueSessionValueLocked(r, nil)
	if n := agentDownQueueLen(r.out); n != 0 {
		t.Fatalf("queued %d events for a nil session value, want 0", n)
	}
	v := testSessionValue("S", "worker")
	b.queueSessionValueLocked(r, v)
	if n := agentDownQueueLen(r.out); n != 1 {
		t.Fatalf("queued %d events after one value, want 1", n)
	}
	if got := r.out.items[0].GetSessionValue(); got != v {
		t.Fatalf("queued session value = %v, want %v", got, v)
	}
	b.pushSessionValueLocked(&agent{regs: []*adapterReg{r}}, nil)
	b.pushSessionValueLocked(nil, v)
	if n := agentDownQueueLen(r.out); n != 1 {
		t.Fatalf("queued %d events after nil pushes, want 1", n)
	}
}

// TestSessionBoundRenameSendsSessionValue checks E6: a rename updates the live
// entry's name and sends the value with the new name while keeping updatedAt,
// and a status report sends no value.
func TestSessionBoundRenameSendsSessionValue(t *testing.T) {
	tb := newTestBroker(t)
	as, a := startSessionTestStream(t, tb, "oldname")
	now := tb.clock.Now()
	oldUpdatedAt := now.Add(-time.Hour)
	installLiveSession(t, tb, a, testSessionKey(10, 100, "S"), []sessionTopic{{name: "t1"}}, oldUpdatedAt)

	as.sendName("newname")

	var changed bool
	var value *localpb.SessionValue
	for i := 0; i < 2; i++ {
		down := as.next(eventTimeout)
		switch {
		case down.GetAgentChanged() != nil:
			changed = true
		case down.GetSessionValue() != nil:
			value = down.GetSessionValue()
		default:
			t.Fatalf("unexpected downstream event %v after a rename", down)
		}
	}
	if !changed {
		t.Fatal("a rename sent no agent_changed event")
	}
	if value == nil {
		t.Fatal("a rename sent no session_value event")
	}
	if value.GetSessionId() != "S" || value.GetName() != "newname" {
		t.Fatalf("session value = %+v, want session id S and name newname", value)
	}
	if got := value.GetUpdatedAtMs(); got != oldUpdatedAt.UnixMilli() {
		t.Fatalf("updated_at_ms = %d, want unchanged %d", got, oldUpdatedAt.UnixMilli())
	}
	topics := sessionValueTopics(value)
	if len(topics) != 1 || topics["t1"] == nil {
		t.Fatalf("session value topics = %+v, want only t1", value.GetTopics())
	}

	tb.b.mu.Lock()
	entryName := a.session.name
	entryUpdatedAt := a.session.updatedAt
	tb.b.mu.Unlock()
	if entryName != "newname" {
		t.Fatalf("live entry name = %q, want newname", entryName)
	}
	if !entryUpdatedAt.Equal(oldUpdatedAt) {
		t.Fatalf("live entry updatedAt = %s, want unchanged %s", entryUpdatedAt, oldUpdatedAt)
	}

	as.sendStatus(localpb.AgentStatus_AGENT_STATUS_BUSY)
	as.expectNoEvent(150 * time.Millisecond)
}

// TestPlainAgentRenameSendsNoSessionValue checks that a plain agent's rename
// sends no session value.
func TestPlainAgentRenameSendsNoSessionValue(t *testing.T) {
	tb := newTestBroker(t)
	as, _ := startSessionTestStream(t, tb, "oldname")

	as.sendName("newname")

	down := as.next(eventTimeout)
	if down.GetAgentChanged() == nil {
		t.Fatalf("downstream event = %v, want agent_changed", down)
	}
	as.expectNoEvent(150 * time.Millisecond)
}
