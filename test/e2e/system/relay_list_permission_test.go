//go:build e2e

package e2e

import (
	"fmt"
	"os"
	"os/user"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

const (
	rl039Listen    = "127.0.0.1:17464"
	rl039RelaysYML = "/etc/peers/relays.yaml"
	rl039Group     = "peers-admins"
	rl039Reader    = "peer"
	rl039NonReader = "other"
)

// TestREQBrokerDiscovery039_RelayListByPermission checks peers relay list on a
// system Broker for an account that may read relays.yaml and one that may not,
// while the Broker runs and after it stops.
func TestREQBrokerDiscovery039_RelayListByPermission(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-096"))
		return
	}

	r := relayStatusStartRelay(t, "")
	dead := relayStatusDeadAddr(t)
	config := fmt.Sprintf("broker:\n  listen: %q\nupdate:\n  check: false\n", rl039Listen)
	// REQ-broker-config-086 makes a relay entry without an API key invalid, so
	// R2 carries a key too; registration off keeps the Broker from using it.
	relays := fmt.Sprintf(`relays:
  r1:
    address: %q
    api_key: %q
    trust_self_signed: true
    register: true
  r2:
    address: %q
    api_key: %q
    register: false
`, r.addr, r.key, dead, r.key)
	rl039WriteGroupFile(t, systemConfigPath, config, 0o660)
	rl039WriteGroupFile(t, rl039RelaysYML, relays, 0o660)

	// The reader is in the administration group, so it may read relays.yaml;
	// the other account is not.
	if res := runCommandAs(t, "root", "usermod", "-aG", rl039Group, rl039Reader); res.ExitCode != 0 {
		t.Fatalf("adding %s to %s: exit %d\n%s%s", rl039Reader, rl039Group, res.ExitCode, res.Stdout, res.Stderr)
	}

	installSystemService(t)
	syscontainer.WaitFor(t, "the system Broker socket "+systemSocket, func() bool {
		_, err := os.Stat(systemSocket)
		return err == nil
	})
	rl039WaitRegistered(t)

	// The premise each case relies on.
	if res := syscontainer.RunAs(t, rl039Reader, nil, "relay", "list"); res.ExitCode != 0 {
		t.Fatalf("peers relay list as %s with a running Broker: exit %d\n%s%s",
			rl039Reader, res.ExitCode, res.Stdout, res.Stderr)
	}
	if res := syscontainer.RunAs(t, rl039NonReader, nil, "relay", "list"); res.ExitCode != 0 {
		// Expected only with no Broker; while one runs this account still lists.
		t.Fatalf("peers relay list as %s with a running Broker: exit %d\n%s%s",
			rl039NonReader, res.ExitCode, res.Stdout, res.Stderr)
	}

	t.Run("the file is readable", func(t *testing.T) {
		res := syscontainer.RunAs(t, rl039Reader, nil, "relay", "list")
		if res.ExitCode != 0 {
			t.Fatalf("peers relay list as %s: exit %d\n%s%s", rl039Reader, res.ExitCode, res.Stdout, res.Stderr)
		}
		for _, column := range []string{"REGISTER", "TRUST-SELF-SIGNED", "API-KEY", "STATE", "USER", "CONNECTIONS"} {
			if !strings.Contains(res.Stdout, column) {
				t.Errorf("the table of %s has no %s column:\n%s", rl039Reader, column, res.Stdout)
			}
		}
		rows := rl039Rows(t, res.Stdout)
		r1 := rl039RequireRow(t, rows, "r1")
		if r1[1] != r.addr || r1[2] != "true" || r1[3] != "true" || r1[4] != "set" || r1[5] != "registered" || r1[6] != "alice" {
			t.Errorf("the r1 row = %v, want its address, registration on, trust on, key set, registered and user alice", r1)
		}
		if !regexp.MustCompile(`^\d+/\d+$`).MatchString(r1[7]) {
			t.Errorf("the r1 connections cell = %q, want used/limit", r1[7])
		}
		// REQ-broker-config-086 refuses an entry without an API key, so R2
		// carries one and the column states that it is set.
		r2 := rl039RequireRow(t, rows, "r2")
		if r2[1] != dead || r2[2] != "false" || r2[3] != "false" || r2[4] != "set" || r2[5] != "registration off" || r2[6] != "-" || r2[7] != "-" {
			t.Errorf("the r2 row = %v, want its address, registration off, trust off, key set, registration off state and no user or connections", r2)
		}
		rl039RequireNoKey(t, rl039Reader, res.Stdout+res.Stderr, r.key)
	})

	t.Run("the file is not readable", func(t *testing.T) {
		if res := syscontainer.RunAsProgram(t, rl039NonReader, nil, brokerProgram, "config", "get", "broker.alias"); res.ExitCode == 0 {
			t.Fatalf("%s reads the system configuration file:\n%s", rl039NonReader, res.Stdout)
		}
		res := syscontainer.RunAs(t, rl039NonReader, nil, "relay", "list")
		if res.ExitCode != 0 {
			t.Fatalf("peers relay list as %s: exit %d\n%s%s", rl039NonReader, res.ExitCode, res.Stdout, res.Stderr)
		}
		for _, column := range []string{"NAME", "ADDRESS", "STATE", "USER", "CONNECTIONS", "DETAIL"} {
			if !strings.Contains(res.Stdout, column) {
				t.Errorf("the table of %s has no %s column:\n%s", rl039NonReader, column, res.Stdout)
			}
		}
		for _, column := range []string{"REGISTER", "TRUST-SELF-SIGNED", "API-KEY"} {
			if strings.Contains(res.Stdout, column) {
				t.Errorf("the table of %s has the %s column, which needs read permission:\n%s", rl039NonReader, column, res.Stdout)
			}
		}
		for _, want := range []string{rl039RelaysYML, "permission denied"} {
			if !strings.Contains(res.Stdout+res.Stderr, want) {
				t.Errorf("the output does not state %q:\n%s%s", want, res.Stdout, res.Stderr)
			}
		}
		rows := rl039Rows(t, res.Stdout)
		r1 := rl039RequireRow(t, rows, "r1")
		if r1[2] != "registered" || r1[3] != "alice" {
			t.Errorf("the r1 row = %v, want registered with user alice", r1)
		}
		r2 := rl039RequireRow(t, rows, "r2")
		if r2[2] != "registration off" {
			t.Errorf("the r2 row = %v, want registration off", r2)
		}
		rl039RequireNoKey(t, rl039NonReader, res.Stdout+res.Stderr, r.key)
	})

	t.Run("no Broker runs", func(t *testing.T) {
		if res := syscontainer.RunAsProgram(t, "root", nil, brokerProgram, "stop"); res.ExitCode != 0 {
			t.Fatalf("peers-broker stop: exit %d\n%s%s", res.ExitCode, res.Stdout, res.Stderr)
		}
		harness.Eventually(t, harness.EventTimeout, "the system Broker to stop answering", func() (bool, string) {
			res := syscontainer.RunAs(t, "root", nil, "broker", "list")
			return res.ExitCode != 0, res.Stdout + res.Stderr
		})

		readable := syscontainer.RunAs(t, rl039Reader, nil, "relay", "list")
		if readable.ExitCode != 0 {
			t.Fatalf("peers relay list as %s without a Broker: exit %d\n%s%s",
				rl039Reader, readable.ExitCode, readable.Stdout, readable.Stderr)
		}
		if !strings.Contains(readable.Stdout, "No Broker is running; the relay entries are shown with no state.") {
			t.Errorf("the output does not state that no Broker runs:\n%s", readable.Stdout)
		}
		for _, column := range []string{"REGISTER", "TRUST-SELF-SIGNED", "API-KEY"} {
			if !strings.Contains(readable.Stdout, column) {
				t.Errorf("the table of %s has no %s column:\n%s", rl039Reader, column, readable.Stdout)
			}
		}
		rows := rl039Rows(t, readable.Stdout)
		for _, name := range []string{"r1", "r2"} {
			row := rl039RequireRow(t, rows, name)
			if row[5] != "-" || row[6] != "-" || row[7] != "-" {
				t.Errorf("the %s row = %v without a Broker, want its state, user and connections as -", name, row)
			}
		}
		rl039RequireNoKey(t, rl039Reader, readable.Stdout+readable.Stderr, r.key)

		unreadable := syscontainer.RunAs(t, rl039NonReader, nil, "relay", "list")
		list := syscontainer.RunAs(t, rl039NonReader, nil, "broker", "list")
		if unreadable.ExitCode == 0 {
			t.Fatalf("peers relay list as %s without read permission and without a Broker succeeded:\n%s", rl039NonReader, unreadable.Stdout)
		}
		if list.ExitCode == 0 {
			t.Fatalf("peers broker list as %s without a Broker succeeded:\n%s", rl039NonReader, list.Stdout)
		}
		// Both commands fail the same way apart from the program name they
		// prefix the error with.
		got := strings.TrimPrefix(strings.TrimSpace(unreadable.Stderr), "peers relay list: ")
		want := strings.TrimPrefix(strings.TrimSpace(list.Stderr), "peers broker list: ")
		if !strings.Contains(got, "no Broker is available for this account") {
			t.Errorf("peers relay list fails %q, want the no-Broker text", got)
		}
		if got != want {
			t.Errorf("peers relay list fails %q but peers broker list fails %q", got, want)
		}
		rl039RequireNoKey(t, rl039NonReader, unreadable.Stdout+unreadable.Stderr, r.key)
	})
}

// rl039WriteGroupFile writes content to path owned by root and the
// administration group with mode.
func rl039WriteGroupFile(t *testing.T, path, content string, mode os.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("creating %s: %v", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, []byte(content), mode); err != nil {
		t.Fatalf("writing %s: %v", path, err)
	}
	g, err := user.LookupGroup(rl039Group)
	if err != nil {
		t.Fatalf("looking up group %s: %v", rl039Group, err)
	}
	gid, err := strconv.Atoi(g.Gid)
	if err != nil {
		t.Fatalf("group %s has a non-numeric gid %q", rl039Group, g.Gid)
	}
	if err := os.Chown(path, 0, gid); err != nil {
		t.Fatalf("chown %s: %v", path, err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatalf("chmod %s: %v", path, err)
	}
}

// rl039WaitRegistered waits until the reader's relay list shows R1 registered
// with the relay.
func rl039WaitRegistered(t *testing.T) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "relay r1 to register", func() (bool, string) {
		res := syscontainer.RunAs(t, rl039Reader, nil, "relay", "list")
		if res.ExitCode != 0 {
			return false, strings.TrimSpace(res.Stdout + res.Stderr)
		}
		rows, err := rl039Parse(res.Stdout)
		if err != nil {
			return false, err.Error()
		}
		row, ok := rows["r1"]
		if !ok || len(row) < 6 {
			return false, "no r1 row: " + res.Stdout
		}
		return row[5] == "registered", "r1 is " + row[5]
	})
}

// rl039Cells splits a table line on the padding tabwriter writes.
var rl039Cells = regexp.MustCompile(`\s{2,}`)

// rl039Parse returns each relay name and its cells from a peers relay list
// table, without failing the test, so a poll can retry.
func rl039Parse(out string) (map[string][]string, error) {
	rows := make(map[string][]string)
	for _, line := range strings.Split(out, "\n") {
		// The table rows carry the writer's two-space indent; the lines below
		// the table do not, and are not rows.
		if !strings.HasPrefix(line, "  ") {
			continue
		}
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "NAME") {
			continue
		}
		fields := rl039Cells.Split(trimmed, -1)
		if len(fields) < 6 {
			return nil, fmt.Errorf("table line %q has %d cells, want at least 6", trimmed, len(fields))
		}
		rows[fields[0]] = fields
	}
	return rows, nil
}

// rl039Rows parses a peers relay list table and fails the test on a bad line.
func rl039Rows(t *testing.T, out string) map[string][]string {
	t.Helper()
	rows, err := rl039Parse(out)
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	return rows
}

// rl039RequireRow returns the cells of one relay's row.
func rl039RequireRow(t *testing.T, rows map[string][]string, name string) []string {
	t.Helper()
	row, ok := rows[name]
	if !ok {
		t.Fatalf("the table has no %s row: %v", name, rows)
	}
	if len(row) < 4 {
		t.Fatalf("the %s row has %d cells, want at least 4: %v", name, len(row), row)
	}
	return row
}

// rl039RequireNoKey fails when text contains the relay API key.
func rl039RequireNoKey(t *testing.T, account, text, key string) {
	t.Helper()
	if strings.Contains(text, key) {
		t.Fatalf("the output of %s contains the relay API key", account)
	}
}
