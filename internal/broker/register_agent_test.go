package broker

import (
	"context"
	"errors"
	"io"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/internal/broker/localpb"
)

// TestRegisterAgentAnsweredUnimplemented checks that a Broker assembled with the
// access interceptors answers RegisterAgent with Unimplemented: the rule lets
// the call reach the unimplemented stub rather than the interceptor's internal
// error.
func TestRegisterAgentAnsweredUnimplemented(t *testing.T) {
	_, client := newWiringServer(t, &wiringChecker{granted: true})

	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()

	stream, err := client.RegisterAgent(ctx)
	if err != nil {
		t.Fatalf("RegisterAgent: %v", err)
	}
	if err := stream.Send(&localpb.AgentUp{Event: &localpb.AgentUp_Registration{
		Registration: &localpb.Registration{Name: "alice", StableId: "stable-1"},
	}}); err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("Send: %v", err)
	}
	if _, err := stream.Recv(); status.Code(err) != codes.Unimplemented {
		t.Fatalf("Recv: code = %v, want Unimplemented (err: %v)", status.Code(err), err)
	}
}
