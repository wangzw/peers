//go:build e2e

package e2e

import (
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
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

// TestRelayEntryWaitsThroughRetries checks the acceptance of REQ-broker-config-134
// that add waits through the Broker's retries: with the relay stopped, add keeps
// waiting after a failed attempt, says once on standard error that it waits for
// the next attempt, and reports the registration once the relay starts. Changing
// the entry to registration off with a key the relay does not know reports the
// stopped entry and exits 1 without waiting for the bound.
func TestRelayEntryWaitsThroughRetries(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoRelay(2, 1))
	ca := c.CA(t)
	c.TrustCA(t, "hostA", ca.CertPEM())

	relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{Address: reoCanonical})
	relay.AddUser(t, "alice")
	key, _ := rcaIssueKey(t, relay, "alice")
	rsWaitKeys(t, relay, 1)

	hostA := c.Node("hostA")
	goodKeyFile := filepath.Join(hostA.AccountHome(), "relay.key")
	reoWriteKeyFile(t, hostA, goodKeyFile, key)

	// The Broker runs with the default link timers, so the command waits through
	// the retries a production Broker makes.
	rpfStartBroker(t, hostA, harness.ConfigYAML("broker:\n  offline: false\n"))

	relay.Stop(t, syscall.SIGTERM)

	done := make(chan harness.ExecResult, 1)
	go func() {
		done <- hostA.ExecTimeout(t, []string{"/usr/local/bin/peers", "config", "relay", "add", "home",
			"--address", reoCanonical, "--key-file", goodKeyFile}, nil, 90*time.Second)
	}()

	// Wait for a second failed attempt. The command reads Status every second, so
	// by the time the next-attempt time has changed once it has seen a failure.
	var firstNext time.Time
	harness.Eventually(t, harness.EventTimeout, "the Broker to show a second failed attempt", func() (bool, string) {
		resp, detail := hostA.Oracle().Status(t)
		if detail != nil {
			return false, detail.GetMessage()
		}
		var entry *localpb.RelayInfo
		for _, info := range resp.GetRelays() {
			if info.GetName() == "home" {
				entry = info
			}
		}
		if entry == nil {
			return false, "the Broker lists no relay entry home"
		}
		state := localpb.RelayStateName(entry.GetState())
		ts := entry.GetWaitingUntil()
		if state != "registering" || entry.GetDetail() == "" || ts == nil {
			return false, fmt.Sprintf("relay home is %s (%s) with next attempt %v", state, entry.GetDetail(), ts)
		}
		next := ts.AsTime()
		if firstNext.IsZero() {
			firstNext = next
			return false, "the first failed attempt is showing"
		}
		return !next.Equal(firstNext), fmt.Sprintf("the next attempt is still at %v", next)
	})

	if start := relay.Start(t); !start.Running {
		t.Fatalf("the relay did not start again: exit code %d: %s", start.ExitCode, start.StderrLast)
	}

	var addRes harness.ExecResult
	select {
	case addRes = <-done:
	case <-time.After(100 * time.Second):
		t.Fatal("peers config relay add did not return within 100 seconds")
	}
	if addRes.ExitCode != 0 {
		t.Fatalf("peers config relay add exited %d, want 0: %s%s", addRes.ExitCode, addRes.Stdout, addRes.Stderr)
	}
	if !strings.Contains(addRes.Stdout, "The Broker adopted it; relay home is registered.") {
		t.Fatalf("the command output %q does not state the registration", addRes.Stdout)
	}
	stderrLines := strings.Split(strings.TrimSuffix(addRes.Stderr, "\n"), "\n")
	if strings.TrimSpace(addRes.Stderr) == "" || len(stderrLines) != 1 {
		t.Fatalf("standard error = %q, want exactly one line", addRes.Stderr)
	}
	if !strings.HasPrefix(stderrLines[0], "An attempt to register at relay home failed: ") || !strings.HasSuffix(stderrLines[0], "; waiting for the next attempt.") {
		t.Fatalf("the standard error line = %q, want the attempt-failed line", stderrLines[0])
	}

	// A key the relay does not know, with registration off, is refused on the
	// probe: the Broker stops using the relay and the command reports it.
	unknownKeyFile := filepath.Join(hostA.AccountHome(), "unknown.key")
	reoWriteKeyFile(t, hostA, unknownKeyFile, rsUnissuedKey("z"))
	res := hostA.ExecTimeout(t, []string{"/usr/local/bin/peers", "config", "relay", "change", "home",
		"--register=false", "--key-file", unknownKeyFile}, nil, 30*time.Second)
	if res.ExitCode != 1 {
		t.Fatalf("peers config relay change exited %d, want 1: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	for _, want := range []string{"The Broker adopted it; relay home is registration off: ", "the relay does not know this key"} {
		if !strings.Contains(res.Stdout, want) {
			t.Fatalf("the command output %q does not state %q", res.Stdout, want)
		}
	}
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
