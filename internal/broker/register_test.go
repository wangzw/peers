package broker

import (
	"context"
	"fmt"
	"testing"

	"github.com/wangzw/peers/pkg/peers/localpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const wantRegisterRefusalText = "This MCP server runs an older peers than the Broker. Add --agent-type claude-code to the peer MCP server's registration (claude mcp add) and reconnect it with /mcp, or restart the Broker if it is the one running the older peers."

func assertRegisterRefusal(t *testing.T, err error) {
	t.Helper()
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("status = %v (%v), want FailedPrecondition", status.Code(err), err)
	}
	detail := refusalDetail(t, err)
	if detail == nil {
		t.Fatalf("no ErrorDetail in %v", err)
	}
	if detail.GetCode() != localpb.ErrorCode_ERROR_CODE_VERSION_MISMATCH {
		t.Fatalf("code = %v, want version_mismatch", detail.GetCode())
	}
	if detail.GetMessage() != wantRegisterRefusalText {
		t.Fatalf("message = %q, want %q", detail.GetMessage(), wantRegisterRefusalText)
	}
}

// TestRegisterRefusesWithoutFrame checks that a Register stream that sends no
// frame ends at once with the version_mismatch refusal and registers nothing.
func TestRegisterRefusesWithoutFrame(t *testing.T) {
	tb := newTestBroker(t)
	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	stream, err := tb.client.Register(ctx)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	_, err = stream.Recv()
	assertRegisterRefusal(t, err)
	if got := tb.lockedAgentCount(); got != 0 {
		t.Fatalf("the agent table lists %d agents, want none", got)
	}
}

// TestRegisterRefusesAfterRequest checks that a Register stream that sends a
// RegisterRequest first is still refused at once and registers nothing.
func TestRegisterRefusesAfterRequest(t *testing.T) {
	tb := newTestBroker(t)
	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	stream, err := tb.client.Register(ctx)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	// The handler refuses without reading, so the stream may end before Send
	// returns; either way Recv reports the refusal.
	_ = stream.Send(&localpb.RegisterRequest{InboxSocketPath: "/tmp/refused.sock"})
	_, err = stream.Recv()
	assertRegisterRefusal(t, err)
	if got := tb.lockedAgentCount(); got != 0 {
		t.Fatalf("the agent table lists %d agents, want none", got)
	}
}

// TestRegisterOnRejectedConnectionRefused checks that a Register stream on a
// connection whose Hello was rejected still ends with version_mismatch. The
// rejection's own answer may come first, so only the code is fixed here.
func TestRegisterOnRejectedConnectionRefused(t *testing.T) {
	tb := newTestBroker(t)
	if _, err := callTestHello(t, tb.client, 2); err == nil {
		t.Fatal("Hello{2} succeeded, want a version mismatch")
	}
	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	stream, err := tb.client.Register(ctx)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	_, err = stream.Recv()
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("status = %v (%v), want FailedPrecondition", status.Code(err), err)
	}
	detail := refusalDetail(t, err)
	if detail == nil {
		t.Fatalf("no ErrorDetail in %v", err)
	}
	if detail.GetCode() != localpb.ErrorCode_ERROR_CODE_VERSION_MISMATCH {
		t.Fatalf("code = %v, want version_mismatch", detail.GetCode())
	}
}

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

func sessionValueDown(sessionID, name string, updatedAtMs int64) *localpb.AgentDown {
	return &localpb.AgentDown{
		Event: &localpb.AgentDown_SessionValue{
			SessionValue: &localpb.SessionValue{
				SessionId:   sessionID,
				Name:        name,
				UpdatedAtMs: updatedAtMs,
			},
		},
	}
}

func agentDownQueueSessionValues(q *agentDownQueue) []*localpb.SessionValue {
	q.mu.Lock()
	defer q.mu.Unlock()
	var out []*localpb.SessionValue
	for _, item := range q.items {
		if value := item.GetSessionValue(); value != nil {
			out = append(out, value)
		}
	}
	return out
}

// TestRegisterAgentQueueCoalescesSessionValues checks that consecutive unsent
// session_value events merge to the latest and never merge across other events.
func TestRegisterAgentQueueCoalescesSessionValues(t *testing.T) {
	q := newAgentDownQueue()
	id := string(testAgentID("aaaaaa3"))

	q.push(sessionValueDown("S1", "one", 1000))
	q.push(sessionValueDown("S2", "two", 2000))
	if n := agentDownQueueLen(q); n != 1 {
		t.Fatalf("queued events after two session values = %d, want 1", n)
	}
	if values := agentDownQueueSessionValues(q); len(values) != 1 || values[0].GetSessionId() != "S2" || values[0].GetName() != "two" {
		t.Fatalf("queued session values = %v, want only the latest", values)
	}

	q.push(agentChangedDown(id, "renamed@hostA"))
	q.push(sessionValueDown("S3", "three", 3000))
	q.push(sessionValueDown("S4", "four", 4000))
	if n := agentDownQueueLen(q); n != 3 {
		t.Fatalf("queued events after a pair of values behind agent_changed = %d, want 3", n)
	}
	values := agentDownQueueSessionValues(q)
	if len(values) != 2 || values[0].GetName() != "two" || values[1].GetName() != "four" {
		t.Fatalf("queued session values = %v, want two and four kept apart", values)
	}

	q.push(&localpb.AgentDown{Event: &localpb.AgentDown_NotRegistered{
		NotRegistered: &localpb.RegistrationProblem{},
	}})
	q.push(sessionValueDown("S5", "five", 5000))
	q.push(sessionValueDown("S6", "six", 6000))
	if n := agentDownQueueLen(q); n != 5 {
		t.Fatalf("queued events after values behind not_registered = %d, want 5", n)
	}
	values = agentDownQueueSessionValues(q)
	if len(values) != 3 || values[2].GetName() != "six" {
		t.Fatalf("queued session values = %v, want six after not_registered", values)
	}
}

// TestRegisterAgentQueueSessionValuesCountTowardBacklog checks that
// session_value events count toward the 64-event backlog and merge only when
// consecutive.
func TestRegisterAgentQueueSessionValuesCountTowardBacklog(t *testing.T) {
	q := newAgentDownQueue()
	for i := 0; i < registrationEventLimit/2; i++ {
		if !q.push(&localpb.AgentDown{Event: &localpb.AgentDown_NotRegistered{
			NotRegistered: &localpb.RegistrationProblem{},
		}}) {
			t.Fatalf("push %d was rejected before the limit", i)
		}
		if !q.push(sessionValueDown("S", fmt.Sprintf("value-%d", i), int64(i))) {
			t.Fatalf("session_value push %d was rejected before the limit", i)
		}
	}
	if n := agentDownQueueLen(q); n != registrationEventLimit {
		t.Fatalf("queued events = %d, want %d", n, registrationEventLimit)
	}
	if q.push(&localpb.AgentDown{Event: &localpb.AgentDown_NotRegistered{
		NotRegistered: &localpb.RegistrationProblem{},
	}}) {
		t.Fatal("a push past the event limit was accepted")
	}
	if !q.overflowInfo() {
		t.Fatal("the queue did not overflow past the event limit")
	}
}
