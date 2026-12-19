package broker

import (
	"testing"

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
