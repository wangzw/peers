//go:build !peers_testenv

package broker

import (
	"os"
	"testing"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// TestFilePolicyHookAbsent checks that a release build ignores
// PEERS_TEST_FILE_POLICY_FAIL.
func TestFilePolicyHookAbsent(t *testing.T) {
	tb := newTestBroker(t)
	setFilePolicyValues(tb.cfg)
	agent := registerAgentAs(t, tb, nil, "alpha")

	t.Setenv("PEERS_TEST_FILE_POLICY_FAIL", "1")
	if _, err := tb.b.GetFilePolicy(accessCallerContext(uint32(os.Geteuid()), "u"),
		&localpb.FilePolicyRequest{AgentId: string(agent.id)}); err != nil {
		t.Fatalf("a release build failed the policy request: %v", err)
	}
}
