//go:build e2e

package relayreg

import (
	"net"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

// TestREQRelay060_StartFailures checks that a relay whose certificate or key is
// missing, absent from disk or mismatched does not run, does not listen, and
// names the item in its failure.
func TestREQRelay060_StartFailures(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoRelay(2, 1))
	relayNode := c.Node("relay1")
	paths := relayPaths(t, "relay1", relayNode, nil)
	if res := relayNode.Exec(t, []string{"mkdir", "-p", filepath.Dir(paths.ConfigFile)}, nil); res.ExitCode != 0 {
		t.Fatalf("creating the relay's directory: %s%s", res.Stdout, res.Stderr)
	}
	written := filepath.Join(relayNode.AccountHome(), ".peers", "present.crt")
	writtenKey := filepath.Join(relayNode.AccountHome(), ".peers", "present.key")
	leaf, err := c.CA(t).Issue(node.LeafOptions{Hosts: []string{c.Addr("relay1", "net"), "relay1"}})
	if err != nil {
		t.Fatalf("issuing the relay leaf: %v", err)
	}
	other, err := c.CA(t).Issue(node.LeafOptions{Hosts: []string{c.Addr("relay1", "net"), "relay1"}})
	if err != nil {
		t.Fatalf("issuing the second relay leaf: %v", err)
	}
	replaceFileAsAccount(t, relayNode.Exec, written, leaf.CertPEM, 0o644)
	replaceFileAsAccount(t, relayNode.Exec, writtenKey, leaf.KeyPEM, 0o600)

	cases := []struct {
		name     string
		config   string
		mentions []string
	}{
		{
			name:     "no certificate file",
			config:   "relay: {}\n",
			mentions: []string{"tls_cert_file"},
		},
		{
			name:     "no key file",
			config:   "relay:\n  tls_cert_file: " + written + "\n",
			mentions: []string{"tls_key_file"},
		},
		{
			name:     "certificate file that does not exist",
			config:   "relay:\n  tls_cert_file: " + written + ".missing\n  tls_key_file: " + writtenKey + "\n",
			mentions: []string{"tls_cert_file"},
		},
		{
			name:     "key that does not match",
			config:   "relay:\n  tls_cert_file: " + written + "\n  tls_key_file: " + writtenKey + ".other\n",
			mentions: []string{"tls_key_file"},
		},
	}
	replaceFileAsAccount(t, relayNode.Exec, writtenKey+".other", other.KeyPEM, 0o600)
	writeRelayUsers(t, relayNode, paths.UsersFile)

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			replaceFileAsAccount(t, relayNode.Exec, paths.ConfigFile, []byte(tc.config), 0o600)
			start := c.StartRelayProc(t, "relay1", harness.RelayProcSpec{StatusFile: paths.StatusFile})
			if start.Running {
				// A version 2 relay may start (or hold) where the version 1
				// expectation is a refusal; stop it so the next subtest starts
				// from no running relay.
				c.SignalRelayProc(t, "relay1", syscall.SIGTERM)
				c.WaitRelayProc(t, "relay1", 0)
				t.Fatalf("the relay started with %s", tc.name)
			}
			if start.ExitCode == 0 {
				t.Errorf("the relay exited with code 0, want nonzero")
			}
			if start.StderrLast == "" {
				t.Errorf("the failure names no reason")
			}
			for _, mention := range tc.mentions {
				if !strings.Contains(start.StderrLast, mention) {
					t.Errorf("the failure %q does not name %q", start.StderrLast, mention)
				}
			}
			addr := net.JoinHostPort(c.Addr("relay1", "net"), "17444")
			if c.TCPReachable(t, "hostA", addr, 2*time.Second) {
				t.Errorf("the relay listens on %s after failing to start", addr)
			}
		})
	}
}

// TestREQRelay067_ListenPort checks the default listen port and that a changed
// relay.listen is used after a restart, with a Broker entry naming it.
func TestREQRelay067_ListenPort(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice"}},
	})
	rn := rc.relay(t, "relay1")
	status, ok := rn.Status(t)
	if !ok {
		t.Fatalf("the relay has no status record")
	}
	if port := listenPort(t, status.Listen); port != "17444" {
		t.Errorf("the default listen port is %q, want 17444", port)
	}
	if !rc.c.TCPReachable(t, "hostA", rn.Address(), harness.EventTimeout) {
		t.Errorf("the default listen address %s is not reachable", rn.Address())
	}

	if res := rc.c.Node("relay1").Exec(t, []string{"sh", "-c", `ss -ltn | grep -q ':17445 '`}, nil); res.ExitCode == 0 {
		t.Fatalf("port 17445 is already in use on the relay node")
	}
	rn.WriteConfig(t, "relay:\n  listen: \":17445\"\n")
	rn.Restart(t)
	status, ok = rn.Status(t)
	if !ok {
		t.Fatalf("the relay has no status record after the restart")
	}
	if port := listenPort(t, status.Listen); port != "17445" {
		t.Errorf("the listen port is %q after the change, want 17445", port)
	}
	addr := net.JoinHostPort(rc.c.Addr("relay1", "net"), "17445")
	if !rc.c.TCPReachable(t, "hostA", addr, harness.EventTimeout) {
		t.Fatalf("the relay does not listen on %s", addr)
	}

	setRelayEntry(t, rc.broker(t, "hostA"), harness.RelayEntry{
		Name: "home", Address: addr, APIKey: rc.key(t, "relay1", "alice"), Register: true,
	})
	waitRelayState(t, rc.broker(t, "hostA"), "home", "registered", "")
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

// writeRelayUsers writes a users and keys file as the relay node's account.
func writeRelayUsers(t testing.TB, node *harness.Node, path string) {
	t.Helper()
	replaceFileAsAccount(t, node.Exec, path, relayUsersTemplate(), 0o600)
}

// relayUsersTemplate returns the empty users and keys file.
func relayUsersTemplate() []byte {
	return []byte("users: {}\n")
}
