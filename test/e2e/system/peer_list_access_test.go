//go:build e2e

package e2e

import (
	"fmt"
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

const (
	pl033SystemListen = "127.0.0.1:17461"
	pl033AliceListen  = "127.0.0.1:17462"
	pl033AdminListen  = "127.0.0.1:17463"
	pl033SystemAlias  = "peer-033-system"
	pl033P1Alias      = "peer-033-p1"
	pl033P2Alias      = "peer-033-p2"
	pl033NonReader    = "other"
	pl033FastLinks    = "link:\n  reconnect_min: 1s\n  reconnect_max: 2s\n  keepalive_interval: 2s\n  keepalive_timeout: 1s\n"
)

// TestREQBrokerDiscovery033_PeerListWithoutConfigRead checks that an account
// without read permission on the system Broker's configuration file still sees
// every peer with its status, one connected and one not.
func TestREQBrokerDiscovery033_PeerListWithoutConfigRead(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-096"))
		return
	}

	config := fmt.Sprintf("broker:\n  listen: %q\n  alias: %q\n%s", pl033SystemListen, pl033SystemAlias, pl033FastLinks)
	relayStatusWrite(t, "root", systemConfigPath, []byte(config), 0o600)
	installSystemService(t)
	syscontainer.WaitFor(t, "the system Broker socket "+systemSocket, func() bool {
		return pl033Exists(systemSocket)
	})

	writeAccountFile(t, "alice", "/home/alice/.peers/config.yaml",
		fmt.Sprintf("broker:\n  listen: %q\n  alias: %q\n%s", pl033AliceListen, pl033P1Alias, pl033FastLinks))
	// P1 stays up for the whole test; its cleanup stops it.
	syscontainer.StartUserBroker(t, "alice")
	writeAccountFile(t, "adminmember", "/home/adminmember/.peers/config.yaml",
		fmt.Sprintf("broker:\n  listen: %q\n  alias: %q\n%s", pl033AdminListen, pl033P2Alias, pl033FastLinks))
	p2 := syscontainer.StartUserBroker(t, "adminmember")

	for _, account := range []string{"alice", "adminmember"} {
		// A one-time key is invalid after one pairing, so each peer gets its
		// own.
		pl033Connect(t, account, pl033SystemListen, pl033KeyCreate(t, "root"))
	}
	pl033WaitPeers(t, map[string]string{pl033P1Alias: "connected", pl033P2Alias: "connected"})

	// P2 is made unreachable, and the system Broker notices.
	p2.Stop(t)
	harness.Eventually(t, harness.EventTimeout, "the stopped peer to leave connected", func() (bool, string) {
		fields := pl033List(t, "root")
		return fields[pl033P2Alias] != "connected", "P2 is " + fields[pl033P2Alias]
	})

	// The premise of the requirement: this account cannot read the
	// configuration file, and it may still list the peers.
	if res := syscontainer.RunAsProgram(t, pl033NonReader, nil, brokerProgram, "config", "get", "broker.alias"); res.ExitCode == 0 {
		t.Fatalf("%s reads the system configuration file:\n%s", pl033NonReader, res.Stdout)
	} else if !strings.Contains(res.Stdout+res.Stderr, "permission_denied") {
		t.Fatalf("config get as %s = %q, want permission_denied", pl033NonReader, res.Stdout+res.Stderr)
	}

	res := syscontainer.RunAs(t, pl033NonReader, nil, "broker", "list")
	if res.ExitCode != 0 {
		t.Fatalf("peers broker list as %s: exit %d\nstdout: %s\nstderr: %s",
			pl033NonReader, res.ExitCode, res.Stdout, res.Stderr)
	}
	fields := pl033Rows(t, res.Stdout)
	if got := fields[pl033P1Alias]; got != "connected" {
		t.Errorf("P1 reachability as %s = %q, want connected\n%s", pl033NonReader, got, res.Stdout)
	}
	if got := fields[pl033P2Alias]; got == "" || got == "connected" {
		t.Errorf("P2 reachability as %s = %q, want a state other than connected\n%s", pl033NonReader, got, res.Stdout)
	}
}

// pl033Exists reports whether path exists.
func pl033Exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// pl033KeyCreate creates a one-time pairing key on the Broker account selects.
func pl033KeyCreate(t *testing.T, account string) string {
	t.Helper()
	res := syscontainer.RunAs(t, account, nil, "key", "create")
	if res.ExitCode != 0 {
		t.Fatalf("peers key create as %s: exit %d\nstdout: %s\nstderr: %s",
			account, res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}
	for _, line := range strings.Split(res.Stdout, "\n") {
		if key := strings.TrimSpace(strings.TrimPrefix(line, "Key: ")); key != line && key != "" {
			return key
		}
	}
	t.Fatalf("peers key create as %s printed no key:\n%s", account, res.Stdout)
	return ""
}

// pl033Connect pairs the account's Broker with the Broker at address.
func pl033Connect(t *testing.T, account, address, key string) {
	t.Helper()
	res := syscontainer.RunAs(t, account, nil, "broker", "connect", address, "--key", key)
	if res.ExitCode != 0 {
		t.Fatalf("peers broker connect as %s: exit %d\nstdout: %s\nstderr: %s",
			account, res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}
}

// pl033WaitPeers waits until the root-selected system Broker reports each alias
// in its wanted reachability state.
func pl033WaitPeers(t *testing.T, want map[string]string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the paired peers to be connected", func() (bool, string) {
		fields := pl033List(t, "root")
		for alias, state := range want {
			if fields[alias] != state {
				return false, fmt.Sprintf("%s is %q (all %v)", alias, fields[alias], fields)
			}
		}
		return true, ""
	})
}

// pl033List returns each peer alias and its reachability, read as root.
func pl033List(t *testing.T, account string) map[string]string {
	t.Helper()
	res := syscontainer.RunAs(t, account, nil, "broker", "list")
	if res.ExitCode != 0 {
		t.Fatalf("peers broker list as %s: exit %d\nstdout: %s\nstderr: %s",
			account, res.ExitCode, res.Stdout, res.Stderr)
	}
	return pl033Rows(t, res.Stdout)
}

// pl033Cells splits one table line on the padding tabwriter writes.
var pl033Cells = regexp.MustCompile(`\s{2,}`)

// pl033Rows returns each alias and its REACHABILITY cell from a broker list
// table. Columns: ALIAS, FINGERPRINT, PEER, EPHEMERAL, STATUS, REACHABILITY.
func pl033Rows(t *testing.T, out string) map[string]string {
	t.Helper()
	rows := make(map[string]string)
	for _, line := range strings.Split(out, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "ALIAS") {
			continue
		}
		fields := pl033Cells.Split(trimmed, -1)
		if len(fields) < 6 {
			t.Fatalf("broker list line %q has %d cells, want at least 6", trimmed, len(fields))
		}
		rows[fields[0]] = fields[5]
	}
	return rows
}
