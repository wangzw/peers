//go:build e2e

package e2e

import (
	"os"
	"os/user"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/wangzw/peers/test/e2e/syscontainer"
)

// TestREQBrokerConfig154_SystemRelaysFile checks that a relays.yaml the
// terminal creates for the system Broker copies the system configuration file's
// owner, group and mode, and that the system Broker reads its entries from
// there. The command runs as root inside the container, so it acts on the
// system Broker (REQ-broker-config-098).
func TestREQBrokerConfig154_SystemRelaysFile(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}

	// Write the system configuration file, then give it the peer account as its
	// non-root owner, with a group and mode other than the defaults, and remove
	// any relays.yaml a previous test left.
	if err := os.MkdirAll("/etc/peers", 0o755); err != nil {
		t.Fatalf("creating /etc/peers: %v", err)
	}
	if err := os.WriteFile("/etc/peers/config.yaml", []byte("broker:\n  alias: sys\n"), 0o600); err != nil {
		t.Fatalf("writing the configuration file: %v", err)
	}
	peerUser, err := user.Lookup("peer")
	if err != nil {
		t.Fatalf("looking up the peer account: %v", err)
	}
	peerUID64, err := strconv.ParseUint(peerUser.Uid, 10, 32)
	if err != nil {
		t.Fatalf("parsing the peer user id %q: %v", peerUser.Uid, err)
	}
	peerGID64, err := strconv.ParseUint(peerUser.Gid, 10, 32)
	if err != nil {
		t.Fatalf("parsing the peer group id %q: %v", peerUser.Gid, err)
	}
	peerUID, peerGID := int(peerUID64), int(peerGID64)
	if err := os.Chown("/etc/peers/config.yaml", peerUID, peerGID); err != nil {
		t.Fatalf("chown: %v", err)
	}
	if err := os.Chmod("/etc/peers/config.yaml", 0o640); err != nil {
		t.Fatalf("chmod: %v", err)
	}
	if err := os.Remove("/etc/peers/relays.yaml"); err != nil && !os.IsNotExist(err) {
		t.Fatalf("removing relays.yaml: %v", err)
	}
	const keyPath = "/tmp/relay-key-154"
	//tmp:allow a key file the CLI reads inside the container
	if err := os.WriteFile(keyPath, []byte(unissuedRelayKey()+"\n"), 0o600); err != nil {
		t.Fatalf("writing the key file: %v", err)
	}

	res := syscontainer.RunAs(t, "root", nil, "relay", "add", "home",
		"--address", "127.0.0.1:17449", "--key-file", keyPath, "--register=false")
	if res.ExitCode != 0 {
		t.Fatalf("relay add as root: exit %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	if !strings.Contains(res.Stdout, "No Broker is running; the change applies when the Broker starts.") {
		t.Errorf("relay add printed %q, want the no-Broker line", res.Stdout)
	}

	configInfo, err := os.Stat("/etc/peers/config.yaml")
	if err != nil {
		t.Fatalf("stat the configuration file: %v", err)
	}
	configStat, ok := configInfo.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatal("the configuration file has no owner information")
	}
	info, err := os.Stat("/etc/peers/relays.yaml")
	if err != nil {
		t.Fatalf("stat relays.yaml: %v", err)
	}
	if info.Mode().Perm() != configInfo.Mode().Perm() {
		t.Errorf("relays.yaml mode = %#o, want %#o from the configuration file", info.Mode().Perm(), configInfo.Mode().Perm())
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatal("relays.yaml has no owner information")
	}
	if st.Uid != configStat.Uid || st.Gid != configStat.Gid {
		t.Errorf("relays.yaml owner %d:%d, want the configuration file's %d:%d", st.Uid, st.Gid, configStat.Uid, configStat.Gid)
	}

	// REQ-broker-config-118: peers-broker run starts the system Broker as root.
	// It reads the entry from relays.yaml, so peers-broker status lists it.
	syscontainer.StartSystemBroker(t, "")
	status := syscontainer.RunAsProgram(t, "root", nil, brokerProgram, "status")
	if status.ExitCode != 0 {
		t.Fatalf("peers-broker status: exit %d: %s%s", status.ExitCode, status.Stdout, status.Stderr)
	}
	if !strings.Contains(status.Stdout, "home") || !strings.Contains(status.Stdout, "127.0.0.1:17449") {
		t.Errorf("peers-broker status does not list relays.yaml's entry:\n%s", status.Stdout)
	}
}
