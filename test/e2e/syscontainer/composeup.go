package syscontainer

import (
	"net/netip"
	"strings"

	"github.com/wangzw/peers/test/e2e/harness"
)

// systemSubnetEnv is the compose variable that pins the project network's
// subnet; compose substitutes it when it creates the network.
const systemSubnetEnv = "PEERS_E2E_SYSTEM_SUBNET"

// retryComposeUp runs attempt until it succeeds, returns an error other than a
// subnet overlap, or reaches attempts; on an overlap it runs afterOverlap and
// tries again. It returns the last output and error.
func retryComposeUp(attempts int, attempt func() ([]byte, error), afterOverlap func()) ([]byte, error) {
	var out []byte
	var err error
	for i := 1; i <= attempts; i++ {
		out, err = attempt()
		if err == nil || !harness.SubnetOverlap(out) || i == attempts {
			return out, err
		}
		afterOverlap()
	}
	return out, err
}

// retryComposeUpRenewingSubnet runs up to attempts times and, on a subnet
// overlap, removes the failed project, reserves another subnet without releasing
// the old one, and rewrites the project's subnet in env and forward before the
// next attempt. The old subnets stay reserved; reserve keeps each new prefix's
// release, which runs after the network is removed.
func retryComposeUpRenewingSubnet(attempts int, env, forward *[]string,
	attempt func() ([]byte, error), down func(), reserve func() netip.Prefix) ([]byte, error) {
	return retryComposeUp(attempts, attempt, func() {
		down()
		renewed := reserve()
		*env = setSubnetEnvValue(*env, renewed)
		*forward = setSubnetEnvValue(*forward, renewed)
	})
}

// setSubnetEnvValue sets systemSubnetEnv in entries, replacing an existing
// value, and returns entries; it appends the entry when none is present.
func setSubnetEnvValue(entries []string, subnet netip.Prefix) []string {
	entry := systemSubnetEnv + "=" + subnet.String()
	for i := range entries {
		if strings.HasPrefix(entries[i], systemSubnetEnv+"=") {
			entries[i] = entry
			return entries
		}
	}
	return append(entries, entry)
}
