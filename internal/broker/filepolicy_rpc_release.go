//go:build !peers_testenv

package broker

// filePolicyFails is always false in a release build; only a peers_testenv
// build can fail the policy request, through PEERS_TEST_FILE_POLICY_FAIL.
func filePolicyFails() bool {
	return false
}
