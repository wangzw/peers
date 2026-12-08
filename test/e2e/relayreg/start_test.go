//go:build e2e

package relayreg

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
)

// TestREQRelay060_StartFailures checks that a relay without relay.address keeps
// running and names what it would refuse once the address is set, and that a
// relay with relay.address set refuses to start on a configuration its rules
// refuse, naming the item or file at fault.
func TestREQRelay060_StartFailures(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoRelay(2, 1))
	relayNode := c.Node("relay1")
	paths := relayPaths(t, "relay1", relayNode, nil)
	if res := relayNode.Exec(t, []string{"mkdir", "-p", filepath.Dir(paths.ConfigFile)}, nil); res.ExitCode != 0 {
		t.Fatalf("creating the relay's directory: %s%s", res.Stdout, res.Stderr)
	}
	writeRelayUsers(t, relayNode, paths.UsersFile)
	relayAddr := net.JoinHostPort(c.Addr("relay1", "net"), "17444")
	stopHolding := func(t *testing.T) {
		t.Helper()
		c.SignalRelayProc(t, "relay1", syscall.SIGTERM)
		c.WaitRelayProc(t, "relay1", 0)
	}
	assertNoListener := func(t *testing.T) {
		t.Helper()
		if c.TCPReachable(t, "hostA", relayAddr, 2*time.Second) {
			t.Errorf("the relay listens on %s", relayAddr)
		}
	}
	startHolding := func(t *testing.T, config string, mode uint32, mentions []string) {
		t.Helper()
		replaceFileAsAccount(t, relayNode.Exec, paths.ConfigFile, []byte(config), mode)
		start := c.StartRelayProc(t, "relay1", harness.RelayProcSpec{StatusFile: paths.StatusFile})
		if !start.Running {
			t.Fatalf("the holding relay did not keep running: exit code %d: %s", start.ExitCode, start.StderrLast)
		}
		defer stopHolding(t)
		assertNoListener(t)
		status, ok := relayStatusFile(t, relayNode, paths.StatusFile)
		if !ok {
			t.Fatalf("the holding relay wrote no status record")
		}
		warning := warningOf(status, "address_not_set")
		if warning == nil {
			t.Fatalf("the status record carries no address_not_set warning: %v", status.Warnings)
		}
		log := string(c.RelayProcLog(t, "relay1"))
		for _, mention := range mentions {
			// Both the status warning and the log carry each item; each is
			// asserted on its own so a log that drops it fails.
			if !strings.Contains(warning.Message, mention) {
				t.Errorf("the status warning %q does not name %q", warning.Message, mention)
			}
			if !strings.Contains(log, mention) {
				t.Errorf("the log does not name %q: %q", mention, log)
			}
		}
	}
	refuse := func(t *testing.T, config string, configMode, usersMode uint32, mentions []string) {
		t.Helper()
		replaceFileAsAccount(t, relayNode.Exec, paths.ConfigFile, []byte(config), configMode)
		replaceFileAsAccount(t, relayNode.Exec, paths.UsersFile, relayUsersTemplate(), usersMode)
		start := c.StartRelayProc(t, "relay1", harness.RelayProcSpec{StatusFile: paths.StatusFile})
		if start.Running {
			stopHolding(t)
			t.Fatalf("the relay started on a configuration it refuses")
		}
		if start.ExitCode == 0 {
			t.Errorf("the relay exited with code 0, want nonzero")
		}
		for _, mention := range mentions {
			if !strings.Contains(start.StderrLast, mention) {
				t.Errorf("the failure %q does not name %q", start.StderrLast, mention)
			}
		}
		assertNoListener(t)
		replaceFileAsAccount(t, relayNode.Exec, paths.UsersFile, relayUsersTemplate(), 0o600)
	}

	t.Run("holds without relay.address", func(t *testing.T) {
		startHolding(t, "relay: {}\n", 0o600, []string{"relay.address", "peers service install --relay"})
	})
	t.Run("holds and names a key it would refuse", func(t *testing.T) {
		startHolding(t, "relay:\n  max_connections: 100\n", 0o600,
			[]string{"relay.address", "relay.max_connections", "relay.max_unauthenticated"})
	})
	t.Run("holds and names the configuration file's mode", func(t *testing.T) {
		startHolding(t, "relay: {}\n", 0o644, []string{"relay.address", paths.ConfigFile, "0644", "0600"})
	})
	t.Run("refuses relay.address with port 0", func(t *testing.T) {
		refuse(t, "relay:\n  address: \"relay.example.test:0\"\n", 0o600, 0o600, []string{"relay.address", "between 1 and 65535"})
	})
	t.Run("refuses a writable users file", func(t *testing.T) {
		refuse(t, "relay:\n  address: \""+relayAddr+"\"\n", 0o600, 0o664, []string{paths.UsersFile, "0664", "0600"})
	})
	t.Run("refuses a writable configuration file", func(t *testing.T) {
		refuse(t, "relay:\n  address: \""+relayAddr+"\"\n", 0o644, 0o600, []string{paths.ConfigFile, "0644", "0600"})
	})
	// The held port makes the no-listener check meaningless, so this case runs
	// last.
	t.Run("refuses a listen port in use", func(t *testing.T) {
		c.HoldPort(t, "relay1", ":17444")
		replaceFileAsAccount(t, relayNode.Exec, paths.ConfigFile,
			[]byte("relay:\n  address: \""+relayAddr+"\"\n  listen: \":17444\"\n"), 0o600)
		start := c.StartRelayProc(t, "relay1", harness.RelayProcSpec{StatusFile: paths.StatusFile})
		if start.Running {
			stopHolding(t)
			t.Fatalf("the relay started on a listen address another process holds")
		}
		if start.ExitCode == 0 {
			t.Errorf("the relay exited with code 0, want nonzero")
		}
		for _, want := range []string{"relay.listen", "address already in use"} {
			if !strings.Contains(start.StderrLast, want) {
				t.Errorf("the failure %q does not name %q", start.StderrLast, want)
			}
		}
	})
}

// TestREQRelay067_ListenPort checks the default listen port and that a changed
// relay.listen is used after a restart, with a Broker entry naming it.
func TestREQRelay067_ListenPort(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers:   2,
		Relays:    1,
		Users:     map[string][]string{"relay1": {"alice"}},
		RelayMode: harness.RelayModeSelfSigned,
	})
	rn := rc.relay(t, "relay1")

	// The relay listens on 17444 by default when relay.address names a port:
	// start it on a configuration that sets the address on another port and
	// leaves relay.listen unset, so the listen port is the product's default
	// rather than one the harness wrote.
	rn.Stop(t, syscall.SIGTERM)
	configPath := rc.paths["relay1"].ConfigFile
	address := net.JoinHostPort(rc.c.Addr("relay1", "net"), "17447")
	listen := net.JoinHostPort(rc.c.Addr("relay1", "net"), "17444")
	defaultConfig := fmt.Sprintf("relay:\n  address: %q\n  tls: self_signed\n", address)
	replaceFileAsAccount(t, rc.c.Node("relay1").Exec, configPath, []byte(defaultConfig), 0o600)
	if res := rc.c.Node("relay1").Exec(t, []string{"grep", "-q", "listen:", configPath}, nil); res.ExitCode == 0 {
		t.Fatalf("the default listen configuration still sets relay.listen")
	}
	start := rn.Start(t)
	if !start.Running {
		t.Fatalf("the relay did not start on its default listen: exit code %d: %s", start.ExitCode, start.StderrLast)
	}
	waitRelayServing(t, rn)
	status, ok := rn.Status(t)
	if !ok {
		t.Fatalf("the relay has no status record")
	}
	if port := listenPort(t, status.Listen); port != "17444" {
		t.Errorf("the default listen port is %q, want 17444", port)
	}
	if !rc.c.TCPReachable(t, "hostA", listen, harness.EventTimeout) {
		t.Errorf("the default listen address %s is not reachable", listen)
	}

	if res := rc.c.Node("relay1").Exec(t, []string{"sh", "-c", `ss -ltn | grep -q ':17445 '`}, nil); res.ExitCode == 0 {
		t.Fatalf("port 17445 is already in use on the relay node")
	}
	// The Broker compares the entry's address with the relay's canonical one, so
	// both move to the new port.
	newAddr := net.JoinHostPort(rc.c.Addr("relay1", "net"), "17445")
	rn.WriteConfig(t, "relay:\n  address: \""+newAddr+"\"\n  listen: \":17445\"\n")
	rn.Restart(t)
	status, ok = rn.Status(t)
	if !ok {
		t.Fatalf("the relay has no status record after the restart")
	}
	if port := listenPort(t, status.Listen); port != "17445" {
		t.Errorf("the listen port is %q after the change, want 17445", port)
	}
	addr := newAddr
	if !rc.c.TCPReachable(t, "hostA", addr, harness.EventTimeout) {
		t.Fatalf("the relay does not listen on %s", addr)
	}

	entry := rn.Entry("home", rc.key(t, "relay1", "alice"), true)
	entry.Address = addr
	setRelayEntry(t, rc.broker(t, "hostA"), entry)
	waitRelayState(t, rc.broker(t, "hostA"), "home", "registered", "")
}

// TestREQRelay103_FilePermissionsChecked checks the user-level file permission
// rules: a relay does not start on a users file or a configuration file of the
// wrong mode, refuses a change written to a users file of the wrong mode and
// adopts it once the mode is restored, and refuses a symbolic-link users file.
func TestREQRelay103_FilePermissionsChecked(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoRelay(2, 1))
	relayNode := c.Node("relay1")
	paths := relayPaths(t, "relay1", relayNode, nil)
	if res := relayNode.Exec(t, []string{"mkdir", "-p", filepath.Dir(paths.ConfigFile)}, nil); res.ExitCode != 0 {
		t.Fatalf("creating the relay's directory: %s%s", res.Stdout, res.Stderr)
	}
	relayAddr := net.JoinHostPort(c.Addr("relay1", "net"), "17444")
	config := "relay:\n  address: \"" + relayAddr + "\"\n  listen: \":17444\"\n"
	oldKey := usersFileKey("alice", "old")
	newKey := usersFileKey("alice", "new")
	writeRelayUsersContent(t, relayNode, paths.UsersFile, oldKey, 0o600)
	owner, groupID := relayFileOwnerAndGID(t, relayNode, paths.UsersFile)
	ownerGroup := owner + ":" + groupID

	// A start with the users file writable by its group is refused, naming the
	// file, its owner and group, its current mode and the mode required.
	replaceFileAsAccount(t, relayNode.Exec, paths.ConfigFile, []byte(config), 0o600)
	writeRelayUsersContent(t, relayNode, paths.UsersFile, oldKey, 0o664)
	start := c.StartRelayProc(t, "relay1", harness.RelayProcSpec{StatusFile: paths.StatusFile})
	if start.Running {
		c.SignalRelayProc(t, "relay1", syscall.SIGTERM)
		c.WaitRelayProc(t, "relay1", 0)
		t.Fatalf("the relay started on a group-writable users file")
	}
	for _, want := range []string{paths.UsersFile, "0664", "0600", ownerGroup} {
		if !strings.Contains(start.StderrLast, want) {
			t.Errorf("the failure %q does not name %q", start.StderrLast, want)
		}
	}

	// A start with the configuration file at mode 0640 is refused, naming the
	// file, its owner and group, its current mode and the mode required.
	writeRelayUsersContent(t, relayNode, paths.UsersFile, oldKey, 0o600)
	replaceFileAsAccount(t, relayNode.Exec, paths.ConfigFile, []byte(config), 0o640)
	start = c.StartRelayProc(t, "relay1", harness.RelayProcSpec{StatusFile: paths.StatusFile})
	if start.Running {
		c.SignalRelayProc(t, "relay1", syscall.SIGTERM)
		c.WaitRelayProc(t, "relay1", 0)
		t.Fatalf("the relay started on a group-readable configuration file")
	}
	for _, want := range []string{paths.ConfigFile, "0640", "0600", ownerGroup} {
		if !strings.Contains(start.StderrLast, want) {
			t.Errorf("the failure %q does not name %q", start.StderrLast, want)
		}
	}

	// A change written to the users file at mode 0620 while the relay runs is
	// refused and shown in the status and the log; restoring mode 0600 makes it
	// adopted.
	replaceFileAsAccount(t, relayNode.Exec, paths.ConfigFile, []byte(config), 0o600)
	writeRelayUsersContent(t, relayNode, paths.UsersFile, oldKey, 0o600)
	start = c.StartRelayProc(t, "relay1", harness.RelayProcSpec{StatusFile: paths.StatusFile})
	if !start.Running {
		t.Fatalf("the relay did not start: exit code %d: %s", start.ExitCode, start.StderrLast)
	}
	stopped := false
	stopHolding := func() {
		if stopped {
			return
		}
		stopped = true
		c.SignalRelayProc(t, "relay1", syscall.SIGTERM)
		c.WaitRelayProc(t, "relay1", 0)
	}
	defer stopHolding()

	probeRelayKey(t, c, relayAddr, oldKey, "ok")
	writeRelayUsersContent2(t, relayNode, paths.UsersFile, oldKey, newKey, 0o620)
	harness.Eventually(t, harness.EventTimeout, "the wrong mode to appear in the status record", func() (bool, string) {
		status, ok := relayStatusFile(t, relayNode, paths.StatusFile)
		if !ok {
			return false, "no status record"
		}
		return strings.Contains(status.UsersError, paths.UsersFile) && strings.Contains(status.UsersError, "0620"), status.UsersError
	})
	// The status record and the log both state that the file was not adopted and
	// name it.
	status, _ := relayStatusFile(t, relayNode, paths.StatusFile)
	warning := warningOf(status, "users_not_adopted")
	if warning == nil {
		t.Errorf("the status record carries no users_not_adopted warning: %v", status.Warnings)
	} else if !strings.Contains(warning.Message, paths.UsersFile) || !strings.Contains(warning.Message, "adopted before") {
		t.Errorf("the users_not_adopted warning %q does not name %s and state it was not adopted", warning.Message, paths.UsersFile)
	}
	log := string(c.RelayProcLog(t, "relay1"))
	for _, want := range []string{paths.UsersFile, "not adopted", "0620"} {
		if !strings.Contains(log, want) {
			t.Errorf("the log does not state %q about the refused change", want)
		}
	}
	probeRelayKey(t, c, relayAddr, newKey, "key_unknown")

	writeRelayUsersContent2(t, relayNode, paths.UsersFile, oldKey, newKey, 0o600)
	harness.Eventually(t, harness.EventTimeout, "the restored mode to be adopted", func() (bool, string) {
		res := c.ProbeRelay(t, "hostA", harness.RelayProbe{
			Addr: relayAddr, TrustSelfSigned: true, KeyOnly: true, APIKey: newKey, Timeout: harness.EventTimeout,
		})
		return res.Answer == "ok", res.Answer
	})
	stopHolding()

	// A users file that is a symbolic link is refused at start.
	if res := relayNode.Exec(t, []string{"mv", paths.UsersFile, paths.UsersFile + ".real"}, nil); res.ExitCode != 0 {
		t.Fatalf("renaming the users file: %s%s", res.Stdout, res.Stderr)
	}
	if res := relayNode.Exec(t, []string{"ln", "-s", paths.UsersFile + ".real", paths.UsersFile}, nil); res.ExitCode != 0 {
		t.Fatalf("linking the users file: %s%s", res.Stdout, res.Stderr)
	}
	start = c.StartRelayProc(t, "relay1", harness.RelayProcSpec{StatusFile: paths.StatusFile})
	if start.Running {
		stopHolding()
		t.Fatalf("the relay started on a symbolic-link users file")
	}
	if !strings.Contains(start.StderrLast, paths.UsersFile) || !strings.Contains(start.StderrLast, "symbolic link") {
		t.Errorf("the failure %q does not name the symbolic-link users file", start.StderrLast)
	}
}

// TestREQRelay104_RemovedKeysTolerated checks that the two removed certificate
// keys are ignored with a warning per key in the log and the status record, and
// that any other unknown key still refuses the start.
func TestREQRelay104_RemovedKeysTolerated(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoRelay(2, 1))
	relayNode := c.Node("relay1")
	paths := relayPaths(t, "relay1", relayNode, nil)
	if res := relayNode.Exec(t, []string{"mkdir", "-p", filepath.Dir(paths.ConfigFile)}, nil); res.ExitCode != 0 {
		t.Fatalf("creating the relay's directory: %s%s", res.Stdout, res.Stderr)
	}
	relayAddr := net.JoinHostPort(c.Addr("relay1", "net"), "17444")
	writeRelayUsersContent(t, relayNode, paths.UsersFile, usersFileKey("alice", "old"), 0o600)
	config := "relay:\n  address: \"" + relayAddr + "\"\n  listen: \":17444\"\n" +
		"  tls_cert_file: \"/nonexistent/cert.pem\"\n  tls_key_file: \"/nonexistent/key.pem\"\n"
	replaceFileAsAccount(t, relayNode.Exec, paths.ConfigFile, []byte(config), 0o600)
	start := c.StartRelayProc(t, "relay1", harness.RelayProcSpec{StatusFile: paths.StatusFile})
	if !start.Running {
		t.Fatalf("the relay did not start with the removed keys: exit code %d: %s", start.ExitCode, start.StderrLast)
	}
	status, ok := relayStatusFile(t, relayNode, paths.StatusFile)
	if !ok {
		t.Fatalf("the relay has no status record")
	}
	wantKeys := []string{"relay.tls_cert_file", "relay.tls_key_file"}
	for _, key := range wantKeys {
		if !contains(status.ObsoleteKeys, key) {
			t.Errorf("the status record's obsolete keys %v do not hold %q", status.ObsoleteKeys, key)
		}
	}
	log := string(c.RelayProcLog(t, "relay1"))
	for _, key := range wantKeys {
		if !strings.Contains(log, key) {
			t.Errorf("the log does not name %q", key)
		}
	}
	if !strings.Contains(log, "configuration key no longer used and ignored") {
		t.Errorf("the log does not state that the key is no longer used")
	}
	c.SignalRelayProc(t, "relay1", syscall.SIGTERM)
	c.WaitRelayProc(t, "relay1", 0)

	// Any other unknown key refuses the start, naming it.
	replaceFileAsAccount(t, relayNode.Exec, paths.ConfigFile, []byte(config+"  example: 1\n"), 0o600)
	start = c.StartRelayProc(t, "relay1", harness.RelayProcSpec{StatusFile: paths.StatusFile})
	if start.Running {
		c.SignalRelayProc(t, "relay1", syscall.SIGTERM)
		c.WaitRelayProc(t, "relay1", 0)
		t.Fatalf("the relay started with the unknown key relay.example")
	}
	if !strings.Contains(start.StderrLast, "relay.example") {
		t.Errorf("the failure %q does not name relay.example", start.StderrLast)
	}
}

// usersFileKey returns a relay API key of the valid form derived from a label.
func usersFileKey(user, label string) string {
	sum := sha256.Sum256([]byte(user + "/" + label))
	text := hex.EncodeToString(sum[:])
	alphabet := "0123456789abcdefghjkmnpqrstvwxyz"
	out := make([]byte, 52)
	for i := range out {
		out[i] = alphabet[int(text[i%len(text)])%len(alphabet)]
	}
	return "prk_" + string(out)
}

// writeRelayUsersContent writes a users and keys file holding one key for user.
func writeRelayUsersContent(t testing.TB, node *harness.Node, path, key string, mode uint32) {
	writeRelayUsersContent2(t, node, path, key, "", mode)
}

// writeRelayUsersContent2 writes a users and keys file holding one or two keys
// for user.
func writeRelayUsersContent2(t testing.TB, node *harness.Node, path, first, second string, mode uint32) {
	t.Helper()
	var b strings.Builder
	b.WriteString("users:\n  alice:\n    keys:\n")
	for i, key := range []string{first, second} {
		if key == "" {
			continue
		}
		sum := sha256.Sum256([]byte(key))
		fmt.Fprintf(&b, "      - id: %q\n        hash: \"sha256:%s\"\n        created: 2026-12-06T00:00:00Z\n",
			fmt.Sprintf("k%07d", i), hex.EncodeToString(sum[:]))
	}
	replaceFileAsAccount(t, node.Exec, path, []byte(b.String()), mode)
}

// probeRelayKey probes GET /v2/me on the self-signed relay at addr with key and
// requires the given answer.
func probeRelayKey(t testing.TB, c *harness.Cluster, addr, key, want string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the relay to answer "+want, func() (bool, string) {
		res := c.ProbeRelay(t, "hostA", harness.RelayProbe{
			Addr: addr, TrustSelfSigned: true, KeyOnly: true, APIKey: key, Timeout: harness.EventTimeout,
		})
		return res.Answer == want, res.Answer
	})
}

// listenPort returns the port of a relay status record's listen value.
func listenPort(t testing.TB, listen string) string {
	t.Helper()
	_, port, err := net.SplitHostPort(listen)
	if err != nil {
		t.Fatalf("the status record's listen %q is not host:port: %v", listen, err)
	}
	return port
}

// relayFileOwnerAndGID returns the decimal owner uid and group id of path, as
// the relay's permission failure text names them.
func relayFileOwnerAndGID(t testing.TB, node *harness.Node, path string) (owner, groupID string) {
	t.Helper()
	// The permission text names the owner by its decimal uid and the group by its
	// decimal gid, because the user-level rule knows the uid, not the account name.
	res := node.Exec(t, []string{"sh", "-c", `id -u; stat -c %g "$1"`, "sh", path}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("reading the owner and group of %s: %s%s", path, res.Stdout, res.Stderr)
	}
	lines := strings.Split(strings.TrimSpace(res.Stdout), "\n")
	if len(lines) != 2 {
		t.Fatalf("the owner and group of %s read as %q", path, res.Stdout)
	}
	return strings.TrimSpace(lines[0]), strings.TrimSpace(lines[1])
}

// writeRelayUsers writes a users and keys file as the relay node's account.
func writeRelayUsers(t testing.TB, node *harness.Node, path string) {
	t.Helper()
	replaceFileAsAccount(t, node.Exec, path, relayUsersTemplate(), 0o600)
}

// relayStatusFile reads the status record at path as the node's account and
// reports false when it does not exist.
func relayStatusFile(t testing.TB, node *harness.Node, path string) (harness.RelayStatus, bool) {
	t.Helper()
	res := node.Exec(t, []string{"cat", path}, nil)
	if res.ExitCode != 0 {
		return harness.RelayStatus{}, false
	}
	status, err := harness.ParseRelayStatus([]byte(res.Stdout))
	if err != nil {
		t.Fatalf("parsing the status record %s: %v", path, err)
	}
	return status, true
}

// relayUsersTemplate returns the empty users and keys file.
func relayUsersTemplate() []byte {
	return []byte("users: {}\n")
}
