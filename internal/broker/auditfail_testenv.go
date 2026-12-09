//go:build peers_testenv

package broker

import (
	"fmt"
	"os"
	"strconv"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// testAuditFailAfterEnv names the test hook that ends an audit stream early, so
// an end-to-end test observes a stream that fails after its first event.
const testAuditFailAfterEnv = "PEERS_TEST_AUDIT_FAIL_AFTER"

// auditFailureAfter returns the error the audit stream ends with once
// eventsSent events have been sent: an Unavailable error when
// testAuditFailAfterEnv is a positive integer no greater than eventsSent, and
// nil otherwise.
func auditFailureAfter(eventsSent int) error {
	n, err := strconv.Atoi(os.Getenv(testAuditFailAfterEnv))
	if err != nil || n <= 0 || eventsSent < n {
		return nil
	}
	return status.Error(codes.Unavailable, fmt.Sprintf("the audit stream failed after %d events (%s)", eventsSent, testAuditFailAfterEnv))
}
