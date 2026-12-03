package broker

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/internal/broker/localpb"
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

// TestDegradedServiceRefusesRegister checks that the diagnostics-only service
// answers a Register stream with the same refusal.
func TestDegradedServiceRefusesRegister(t *testing.T) {
	state := &localpb.DegradedState{
		Level:  localpb.DegradedLevel_DEGRADED_LEVEL_DIAGNOSTICS_ONLY,
		Reason: "degraded",
	}
	path, _, _ := startTestDegradedService(t, state, "", false)
	client, _ := degradedClient(t, path)
	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	stream, err := client.Register(ctx)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	_, err = stream.Recv()
	assertRegisterRefusal(t, err)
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
