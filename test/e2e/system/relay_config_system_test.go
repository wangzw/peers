//go:build e2e

package e2e

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/wangzw/peers/test/e2e/syscontainer"
)

// rccRelayBinary is the relay program's link the system image installs.
const rccRelayBinary = "/usr/local/bin/peers-relay"

// TestREQRelay116_RelayConfigSystemFile checks the system-level acceptance of
// REQ-relay-116: as root, peers-relay config set writes /etc/peers/relay.yaml,
// keeping its owner, group, mode, comments and key order, validates the whole
// file before writing, and an ordinary account does not change the system file.
func TestREQRelay116_RelayConfigSystemFile(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-relay-116"))
		return
	}

	files := relayFilesFor(t, "root")
	_, relayGID := accountIDs(t, "peers-relay")
	const content = "# system relay configuration, edited by hand\n" +
		"relay:\n" +
		"  address: \"127.0.0.1:17444\"\n" +
		"  # the connection cap\n" +
		"  max_connections: 1024\n" +
		"  max_unauthenticated: 512\n"
	writeOwnedFile(t, files.Config, []byte(content), 0, relayGID, 0o640)

	set := rccRun(t, syscontainer.Command("root", nil, rccRelayBinary, "config", "set", "relay.max_connections", "2048"))
	want := "Changed relay.max_connections in the system-level relay configuration file " + files.Config + ": 1024 -> 2048\n"
	if set.ExitCode != 0 {
		t.Fatalf("peers-relay config set relay.max_connections as root: exit %d\nstdout: %s\nstderr: %s",
			set.ExitCode, set.Stdout, set.Stderr)
	}
	if set.Stdout != want {
		t.Errorf("peers-relay config set printed %q, want %q", set.Stdout, want)
	}

	uid, gid, mode := fileOwnerAndMode(t, files.Config)
	if uid != 0 || int(gid) != relayGID || mode != 0o640 {
		t.Errorf("the system configuration file is %d:%d with mode %#o, want 0:%d with mode 0640",
			uid, gid, mode, relayGID)
	}
	edited, err := os.ReadFile(files.Config)
	if err != nil {
		t.Fatalf("reading %s: %v", files.Config, err)
	}
	for _, phrase := range []string{
		"# system relay configuration, edited by hand",
		"  # the connection cap",
		"  max_connections: 2048",
	} {
		if !strings.Contains(string(edited), phrase) {
			t.Errorf("the set dropped %q:\n%s", phrase, edited)
		}
	}
	if strings.Index(string(edited), "address:") > strings.Index(string(edited), "max_connections:") {
		t.Errorf("the set changed the order of address and max_connections:\n%s", edited)
	}

	get := rccRun(t, syscontainer.Command("root", nil, rccRelayBinary, "config", "get", "relay.max_connections"))
	getLines := strings.Split(strings.TrimSuffix(get.Stdout, "\n"), "\n")
	if get.ExitCode != 0 || len(getLines) != 2 || getLines[0] != "relay.max_connections = 2048" ||
		!strings.HasPrefix(getLines[1], "    ") || strings.TrimSpace(getLines[1]) == "" {
		t.Errorf("peers-relay config get relay.max_connections as root = exit %d, stdout %q, stderr %q; want the new value and an indented description",
			get.ExitCode, get.Stdout, get.Stderr)
	}

	unchanged := append([]byte(nil), edited...)
	invalid := rccRun(t, syscontainer.Command("root", nil, rccRelayBinary, "config", "set", "relay.max_unauthenticated", "100000"))
	if invalid.ExitCode != 1 || invalid.Stdout != "" {
		t.Errorf("an invalid set as root = exit %d, stdout %q; want exit 1 and empty standard output",
			invalid.ExitCode, invalid.Stdout)
	}
	for _, key := range []string{"relay.max_unauthenticated", "relay.max_connections"} {
		if !strings.Contains(invalid.Stderr, key) {
			t.Errorf("the refusal of relay.max_unauthenticated does not name %q: %s", key, invalid.Stderr)
		}
	}
	afterInvalid, err := os.ReadFile(files.Config)
	if err != nil {
		t.Fatalf("reading %s: %v", files.Config, err)
	}
	if !bytes.Equal(unchanged, afterInvalid) {
		t.Errorf("an invalid set changed the system configuration file:\nbefore: %s\nafter: %s", unchanged, afterInvalid)
	}

	ordinary := rccRun(t, syscontainer.Command("peer", nil, rccRelayBinary, "config", "set", "relay.max_connections", "4096"))
	if ordinary.ExitCode == 0 {
		t.Errorf("an ordinary account changed the system-level configuration file")
	}
	afterOrdinary, err := os.ReadFile(files.Config)
	if err != nil {
		t.Fatalf("reading %s: %v", files.Config, err)
	}
	if !bytes.Equal(unchanged, afterOrdinary) {
		t.Errorf("a run as an ordinary account changed the system configuration file:\nbefore: %s\nafter: %s", unchanged, afterOrdinary)
	}
}

// rccRun runs cmd and returns its output and exit code; a command that cannot
// start fails the test.
func rccRun(t *testing.T, cmd *exec.Cmd) syscontainer.Result {
	t.Helper()
	var stdout, stderr strings.Builder
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	res := syscontainer.Result{Stdout: stdout.String(), Stderr: stderr.String()}
	if err == nil {
		return res
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("running %s: %v", strings.Join(cmd.Args, " "), err)
	}
	res.ExitCode = exitErr.ExitCode()
	return res
}
