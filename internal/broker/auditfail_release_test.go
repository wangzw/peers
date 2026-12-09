//go:build !peers_testenv

package broker

import "testing"

// TestAuditFailureAfterIgnoresTestOverrideInReleaseBuild checks that a release
// build never ends an audit stream early.
func TestAuditFailureAfterIgnoresTestOverrideInReleaseBuild(t *testing.T) {
	t.Setenv("PEERS_TEST_AUDIT_FAIL_AFTER", "1")
	if err := auditFailureAfter(10); err != nil {
		t.Fatalf("auditFailureAfter(10) = %v, want nil in a release build", err)
	}
}
