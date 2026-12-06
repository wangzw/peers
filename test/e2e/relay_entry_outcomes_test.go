//go:build e2e

package e2e

import (
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wangzw/peers/test/e2e/harness"
	"gopkg.in/yaml.v3"
)

// The relay's canonical address is the relay node's own name on the test
// network, which the network resolves and which differs from the address the
// first case writes. The acceptance's example uses relay.example.test:443; the
// test uses a name the network resolves because the accepted key case registers
// through the canonical spelling.
const (
	reoCanonical    = "relay1:17444"
	reoSpelledName  = "spelled"
	reoUnknownName  = "unknown"
	reoOffName      = "off"
	reoRegistration = "registration failed"
	reoAccepted     = "accepted its key"
	reoUnknownCause = "the relay does not know this key"
)

// TestRelayEntryCommandOutcomes checks the acceptance of REQ-broker-config-134:
// peers config relay add exits 1 and reports registration failed over an entry
// address that spells the relay otherwise than its canonical address, naming
// both addresses; it exits 1 over a key the relay rejects, reporting
// registration failed and the cause; and with --register=false it adds the
// entry with registration off and reports that the relay accepted its key.
func TestRelayEntryCommandOutcomes(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoRelay(2, 1))
	ca := c.CA(t)
	c.TrustCA(t, "hostA", ca.CertPEM())

	relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{Address: reoCanonical})
	relay.AddUser(t, "alice")
	key, _ := rcaIssueKey(t, relay, "alice")
	rsWaitKeys(t, relay, 1)

	hostA := c.Node("hostA")
	entryAddress := net.JoinHostPort(c.Addr("relay1", "net"), "17444")
	goodKeyFile := filepath.Join(hostA.AccountHome(), "relay.key")
	reoWriteKeyFile(t, hostA, goodKeyFile, key)
	unknownKeyFile := filepath.Join(hostA.AccountHome(), "unknown.key")
	reoWriteKeyFile(t, hostA, unknownKeyFile, rsUnissuedKey("z"))
	// The Broker must run, because a changing command waits for it to adopt the
	// change and reports the outcome of the new entry.
	rpfStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers))

	t.Run("address spelled otherwise than canonical", func(t *testing.T) {
		res := hostA.Exec(t, []string{"/usr/local/bin/peers", "config", "relay", "add", reoSpelledName,
			"--address", entryAddress, "--key-file", goodKeyFile}, nil)
		if res.ExitCode != 1 {
			t.Fatalf("peers config relay add exited %d, want 1: %s%s", res.ExitCode, res.Stdout, res.Stderr)
		}
		combined := res.Stdout + res.Stderr
		for _, phrase := range []string{reoSpelledName, entryAddress, reoCanonical, reoRegistration} {
			if !strings.Contains(combined, phrase) {
				t.Fatalf("the output %q does not state %q", combined, phrase)
			}
		}
	})

	t.Run("key the relay rejects", func(t *testing.T) {
		res := hostA.Exec(t, []string{"/usr/local/bin/peers", "config", "relay", "add", reoUnknownName,
			"--address", reoCanonical, "--key-file", unknownKeyFile}, nil)
		if res.ExitCode != 1 {
			t.Fatalf("peers config relay add exited %d, want 1: %s%s", res.ExitCode, res.Stdout, res.Stderr)
		}
		combined := res.Stdout + res.Stderr
		for _, phrase := range []string{reoRegistration, reoUnknownCause} {
			if !strings.Contains(combined, phrase) {
				t.Fatalf("the output %q does not state %q", combined, phrase)
			}
		}
	})

	t.Run("registration off", func(t *testing.T) {
		// The rejected-key subtest left an entry at this address, and one address
		// holds one entry, so remove it first.
		if res := hostA.Exec(t, []string{"/usr/local/bin/peers", "config", "relay", "remove", reoUnknownName}, nil); res.ExitCode != 0 {
			t.Fatalf("peers config relay remove %s exited %d: %s%s", reoUnknownName, res.ExitCode, res.Stdout, res.Stderr)
		}
		res := hostA.Exec(t, []string{"/usr/local/bin/peers", "config", "relay", "add", reoOffName,
			"--address", reoCanonical, "--key-file", goodKeyFile, "--register=false"}, nil)
		if res.ExitCode != 0 {
			t.Fatalf("peers config relay add exited %d, want 0: %s%s", res.ExitCode, res.Stdout, res.Stderr)
		}
		if combined := res.Stdout + res.Stderr; !strings.Contains(combined, reoAccepted) {
			t.Fatalf("the output %q does not state %q", combined, reoAccepted)
		}

		var doc struct {
			Relays map[string]struct {
				Address  string `yaml:"address"`
				Register bool   `yaml:"register"`
			} `yaml:"relays"`
		}
		if err := yaml.Unmarshal(hostA.ReadConfig(t), &doc); err != nil {
			t.Fatalf("decoding the configuration file: %v", err)
		}
		entry, ok := doc.Relays[reoOffName]
		if !ok {
			t.Fatalf("the configuration file has no relay entry %q", reoOffName)
		}
		if entry.Address != reoCanonical {
			t.Fatalf("the entry's address is %q, want %q", entry.Address, reoCanonical)
		}
		if entry.Register {
			t.Fatalf("the entry %q is set to register, want registration off", reoOffName)
		}
	})
}

// reoWriteKeyFile writes key to path on host with mode 0600 and checks the mode.
func reoWriteKeyFile(t *testing.T, host *harness.Node, path, key string) {
	t.Helper()
	script := fmt.Sprintf("umask 077; printf '%%s' '%s' > '%s'", key, path)
	if res := host.Exec(t, []string{"/bin/sh", "-c", script}, nil); res.ExitCode != 0 {
		t.Fatalf("writing %s exited %d: %s", path, res.ExitCode, res.Stderr)
	}
	res := host.Exec(t, []string{"stat", "-c", "%a", path}, nil)
	if got := strings.TrimSpace(res.Stdout); got != "600" {
		t.Fatalf("%s has mode %q, want 600", path, got)
	}
}
