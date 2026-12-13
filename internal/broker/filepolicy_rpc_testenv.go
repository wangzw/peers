//go:build peers_testenv

package broker

import "os"

// testFilePolicyFailEnv makes GetFilePolicy fail, so an end-to-end test can
// observe an adapter that finds the policy unavailable.
const testFilePolicyFailEnv = "PEERS_TEST_FILE_POLICY_FAIL"

func filePolicyFails() bool {
	return os.Getenv(testFilePolicyFailEnv) == "1"
}
