//go:build e2e

package relayreg

import (
	"fmt"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/wangzw/peers/test/e2e/harness"
)

// relayUserSent returns the SENT cell of user's row in peers-relay user list,
// in bytes.
func relayUserSent(t *testing.T, rn *harness.RelayNode, user string) int64 {
	t.Helper()
	res := rn.Command(t, "user", "list")
	if res.ExitCode != 0 {
		t.Fatalf("peers-relay user list: exit code %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	line := rowWithField(res.Stdout, user)
	if line == "" {
		t.Fatalf("the listing has no row for %s:\n%s", user, res.Stdout)
	}
	fields := strings.Fields(line)
	// NAME STATE KEYS REGISTRATIONS CONNECTIONS SENT QUOTA NOTE; SENT is a
	// number and its unit, so it takes two fields.
	if len(fields) < 7 {
		t.Fatalf("the row for %s has %d fields: %q", user, len(fields), line)
	}
	if fields[5] == "-" {
		return 0
	}
	value, err := strconv.ParseFloat(fields[5], 64)
	if err != nil {
		t.Fatalf("the SENT value %q is not a number: %v", fields[5], err)
	}
	unit := map[string]float64{
		"B": 1, "KiB": 1 << 10, "MiB": 1 << 20, "GiB": 1 << 30,
		"TiB": 1 << 40, "PiB": 1 << 50, "EiB": 1 << 60,
	}[fields[6]]
	if unit == 0 {
		t.Fatalf("the SENT unit %q is unknown: %q", fields[6], line)
	}
	return int64(value * unit)
}

// TestREQRelay108_NamedDataDirectory checks that a relay whose configuration
// names its data directory keeps its tag key, certificate and usage there,
// leaves the default directory absent, names the directory in its status
// record, reads the saved usage from it, and keeps using it when the key
// changes while it runs.
func TestREQRelay108_NamedDataDirectory(t *testing.T) {
	const dataDirName = "relay-data"
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers:   2,
		Relays:    1,
		RelayMode: harness.RelayModeSelfSigned,
		RelaySpec: map[string]harness.RelayNodeSpec{
			"relay1": {DataDir: dataDirName},
		},
		Users: map[string][]string{"relay1": {"alice"}},
		UserEntries: map[string][]relayUserEntry{
			"hostA": {{Relay: "relay1", User: "alice", Name: "home", Register: true, TrustSelfSigned: true}},
			"hostB": {{Relay: "relay1", User: "alice", Name: "home", Register: true, TrustSelfSigned: true}},
		},
	})
	rn := rc.relay(t, "relay1")
	node := rc.c.Node("relay1")
	paths := rn.Paths()
	wantDir := filepath.Join(node.AccountHome(), dataDirName)
	if paths.DataDir != wantDir {
		t.Fatalf("the relay's data directory = %q, want %q", paths.DataDir, wantDir)
	}
	for _, name := range []string{"dialer-tag.key", "tls/cert.pem", "tls/key.pem"} {
		if res := node.Exec(t, []string{"test", "-e", filepath.Join(paths.DataDir, name)}, nil); res.ExitCode != 0 {
			t.Errorf("%s does not hold %s", paths.DataDir, name)
		}
	}
	defaults := relayPaths(t, "relay1", node, nil)
	if res := node.Exec(t, []string{"test", "-e", defaults.DataDir}, nil); res.ExitCode == 0 {
		t.Errorf("the default data directory %s exists, want it absent", defaults.DataDir)
	}
	if status := mustStatus(t, rn); status.DataDir != paths.DataDir {
		t.Errorf("the status record names data_dir %q, want %q", status.DataDir, paths.DataDir)
	}

	waitRelayState(t, rc.broker(t, "hostA"), "home", "registered", "")
	dialer := rc.peer(t, "hostA", "datadir108dialer")
	target := rc.peer(t, "hostB", "datadir108target")
	pairThroughRelay(t, rc.c, dialer, target, rn)
	alias := relayedPeerAlias(t, dialer.node)
	waitAgentVisible(t, dialer.sess, "datadir108target")
	payload := strings.Repeat("x", 4096)
	dialer.sess.Call(t, "send_message", map[string]any{
		"to":      "datadir108target@" + alias,
		"message": payload,
	}).MustOK(t)
	want := int64(len(payload))
	harness.Eventually(t, harness.EventTimeout, "the status record to count alice's bytes", func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		for _, record := range status.Usage {
			if record.User == "alice" {
				return record.BytesSent >= want, fmt.Sprintf("alice sent %d bytes", record.BytesSent)
			}
		}
		return false, "no usage entry for alice"
	})

	rn.Restart(t)
	if got := relayUserSent(t, rn, "alice"); got < want {
		t.Errorf("after the restart peers-relay user list shows %d bytes for alice, want at least %d", got, want)
	}

	rn.Stop(t, syscall.SIGTERM)
	if res := node.Exec(t, []string{"test", "-e", paths.UsageFile}, nil); res.ExitCode != 0 {
		t.Errorf("%s does not hold usage.json after the stop", paths.DataDir)
	}
	if got := relayUserSent(t, rn, "alice"); got < want {
		t.Errorf("with no relay running peers-relay user list shows %d bytes for alice, want at least %d", got, want)
	}

	start := rn.Start(t)
	if !start.Running {
		t.Fatalf("the relay did not start again: exit code %d: %s", start.ExitCode, start.StderrLast)
	}
	harness.Eventually(t, harness.EventTimeout, "the relay to serve again", func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Listen != "", fmt.Sprintf("listen %q", status.Listen)
	})
	other := filepath.Join(node.AccountHome(), "relay-data-two")
	rn.WriteConfig(t, "relay:\n  data_dir: "+other+"\n")
	harness.Eventually(t, harness.EventTimeout, "relay.data_dir to be pending a restart", func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		for _, key := range status.PendingRestart {
			if key == "relay.data_dir" {
				return true, ""
			}
		}
		return false, fmt.Sprintf("pending_restart is %v", status.PendingRestart)
	})
	if status := mustStatus(t, rn); status.DataDir != paths.DataDir {
		t.Errorf("the running relay switched data_dir to %q, want %q", status.DataDir, paths.DataDir)
	}
	if res := node.Exec(t, []string{"test", "-e", filepath.Join(paths.DataDir, "dialer-tag.key")}, nil); res.ExitCode != 0 {
		t.Errorf("%s lost its dialer tag key", paths.DataDir)
	}
	if res := node.Exec(t, []string{"test", "-e", other}, nil); res.ExitCode == 0 {
		t.Errorf("the next-start data directory %s was created, want it left absent", other)
	}
	rn.Stop(t, syscall.SIGTERM)
}

// TestREQRelay109_NamedDataDirectoryChecked checks that a data directory
// relay.data_dir names must exist and pass the data directory's owner and mode
// check, that a relative value makes the file invalid, and that the relay
// creates none of them.
func TestREQRelay109_NamedDataDirectoryChecked(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoRelay(2, 1))
	relayNode := c.Node("relay1")
	paths := relayPaths(t, "relay1", relayNode, nil)
	home := relayNode.AccountHome()
	if res := relayNode.Exec(t, []string{"mkdir", "-p", filepath.Dir(paths.ConfigFile)}, nil); res.ExitCode != 0 {
		t.Fatalf("creating the relay's directory: %s%s", res.Stdout, res.Stderr)
	}
	writeRelayUsers(t, relayNode, paths.UsersFile)
	relayAddr := net.JoinHostPort(c.Addr("relay1", "net"), "17444")
	config := func(dataDir string) string {
		return "relay:\n  address: \"" + relayAddr + "\"\n  data_dir: " + dataDir + "\n"
	}
	refuse := func(t *testing.T, dataDir string, mentions []string) {
		t.Helper()
		replaceFileAsAccount(t, relayNode.Exec, paths.ConfigFile, []byte(config(dataDir)), 0o600)
		start := c.StartRelayProc(t, "relay1", harness.RelayProcSpec{StatusFile: paths.StatusFile})
		if start.Running {
			c.SignalRelayProc(t, "relay1", syscall.SIGTERM)
			c.WaitRelayProc(t, "relay1", 0)
			t.Fatalf("the relay started with relay.data_dir %s", dataDir)
		}
		if start.ExitCode == 0 {
			t.Errorf("the relay exited with code 0, want nonzero")
		}
		for _, mention := range mentions {
			if !strings.Contains(start.StderrLast, mention) {
				t.Errorf("the failure %q does not name %q", start.StderrLast, mention)
			}
		}
	}

	t.Run("a missing directory", func(t *testing.T) {
		missing := filepath.Join(home, "relay-data-missing")
		refuse(t, missing, []string{missing, "relay.data_dir", "does not exist"})
		if res := relayNode.Exec(t, []string{"test", "-e", missing}, nil); res.ExitCode == 0 {
			t.Errorf("the relay created %s", missing)
		}
	})

	t.Run("a symbolic link", func(t *testing.T) {
		target := filepath.Join(home, "relay-data-target")
		link := filepath.Join(home, "relay-data-link")
		if res := relayNode.Exec(t, []string{"mkdir", "-m", "0700", "--", target}, nil); res.ExitCode != 0 {
			t.Fatalf("creating the link target: %s%s", res.Stdout, res.Stderr)
		}
		if res := relayNode.Exec(t, []string{"ln", "-s", "--", target, link}, nil); res.ExitCode != 0 {
			t.Fatalf("creating the symbolic link: %s%s", res.Stdout, res.Stderr)
		}
		refuse(t, link, []string{link, "symbolic link"})
	})

	t.Run("a directory of mode 0750", func(t *testing.T) {
		dir := filepath.Join(home, "relay-data-0750")
		if res := relayNode.Exec(t, []string{"mkdir", "-m", "0750", "--", dir}, nil); res.ExitCode != 0 {
			t.Fatalf("creating the data directory: %s%s", res.Stdout, res.Stderr)
		}
		if res := relayNode.Exec(t, []string{"chmod", "0750", "--", dir}, nil); res.ExitCode != 0 {
			t.Fatalf("setting the data directory mode: %s%s", res.Stdout, res.Stderr)
		}
		refuse(t, dir, []string{dir, "0750", "0700"})
	})

	t.Run("a relative path", func(t *testing.T) {
		refuse(t, "relay-data", []string{"relay.data_dir", "absolute"})
	})
}
