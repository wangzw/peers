package broker

import (
	"context"
	"github.com/wangzw/peers/internal/broker/localpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"testing"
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
