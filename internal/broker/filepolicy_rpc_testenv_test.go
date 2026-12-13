//go:build peers_testenv

package broker

import (
	"os"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// TestFilePolicyHookFailsTheCall checks that PEERS_TEST_FILE_POLICY_FAIL makes
// GetFilePolicy fail with Unavailable, and that an unset hook serves it.
func TestFilePolicyHookFailsTheCall(t *testing.T) {
	tb := newTestBroker(t)
	setFilePolicyValues(tb.cfg)
	agent := registerAgentAs(t, tb, nil, "alpha")
	ctx := accessCallerContext(uint32(os.Geteuid()), "u")

	t.Setenv(testFilePolicyFailEnv, "1")
	if _, err := tb.b.GetFilePolicy(ctx, &localpb.FilePolicyRequest{AgentId: string(agent.id)}); status.Code(err) != codes.Unavailable {
		t.Fatalf("GetFilePolicy with the hook = %v (code %v), want Unavailable", err, status.Code(err))
	}

	t.Setenv(testFilePolicyFailEnv, "")
	if _, err := tb.b.GetFilePolicy(ctx, &localpb.FilePolicyRequest{AgentId: string(agent.id)}); err != nil {
		t.Fatalf("GetFilePolicy without the hook: %v", err)
	}
}
