//go:build !peers_testenv

package broker

// auditFailureAfter never ends an audit stream early; only a peers_testenv
// build can, through PEERS_TEST_AUDIT_FAIL_AFTER.
func auditFailureAfter(int) error {
	return nil
}
