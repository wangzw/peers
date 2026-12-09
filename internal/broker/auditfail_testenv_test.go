//go:build peers_testenv

package broker

import (
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestAuditFailureAfterFailsAfterTheNamedCount checks that a peers_testenv build
// ends the audit stream with Unavailable once PEERS_TEST_AUDIT_FAIL_AFTER events
// have been sent.
func TestAuditFailureAfterFailsAfterTheNamedCount(t *testing.T) {
	t.Setenv(testAuditFailAfterEnv, "1")
	if err := auditFailureAfter(0); err != nil {
		t.Fatalf("auditFailureAfter(0) = %v, want nil before the named event", err)
	}
	err := auditFailureAfter(1)
	if code := status.Code(err); code != codes.Unavailable {
		t.Fatalf("auditFailureAfter(1) = %v (code %v), want an Unavailable error", err, code)
	}
}

// TestAuditFailureAfterFallsBackWhenInvalid checks that an unset, unparsable or
// non-positive hook keeps the stream complete.
func TestAuditFailureAfterFallsBackWhenInvalid(t *testing.T) {
	for _, value := range []string{"", "not-a-number", "0", "-1"} {
		t.Run(value, func(t *testing.T) {
			t.Setenv(testAuditFailAfterEnv, value)
			if err := auditFailureAfter(10); err != nil {
				t.Fatalf("auditFailureAfter(10) = %v for %q, want nil", err, value)
			}
		})
	}
}
