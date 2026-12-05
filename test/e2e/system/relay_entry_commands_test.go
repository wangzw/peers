//go:build e2e

package e2e

import (
	"os"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/wangzw/peers/test/e2e/syscontainer"
)

const relayEntryCommandAccount = "diruser"

// TestREQBrokerConfig134_ChangeRefusedForNonOwner checks that an account that
// may write the system configuration file but does not own it cannot change a
// relay entry: peers config relay change fails, names the owner and writes
// nothing.
func TestREQBrokerConfig134_ChangeRefusedForNonOwner(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}

	config := "broker:\n  alias: sys\n" +
		"relays:\n  home:\n    address: 127.0.0.1:17449\n    api_key: " + unissuedRelayKey() + "\n    register: false\n"
	syscontainer.StartSystemBroker(t, config)

	// Hand the root-owned file to the account's group with a group-writable
	// mode, so the account may write it without owning it.
	gid := relayEntryCommandGroupGID(t)
	if err := os.Chown("/etc/peers/config.yaml", 0, gid); err != nil {
		t.Fatalf("chown: %v", err)
	}
	if err := os.Chmod("/etc/peers/config.yaml", 0o660); err != nil {
		t.Fatalf("chmod: %v", err)
	}
	before, err := os.ReadFile("/etc/peers/config.yaml")
	if err != nil {
		t.Fatalf("reading the configuration file: %v", err)
	}
	fileInfo, err := os.Stat("/etc/peers/config.yaml")
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	fileStat, ok := fileInfo.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatal("the configuration file has no owner information")
	}
	if fileStat.Uid != 0 {
		t.Fatalf("the configuration file owner uid = %d, want 0", fileStat.Uid)
	}

	// The change must alter the file, or the editor would have nothing to
	// replace and the owner rule would not apply; registration was false.
	res := syscontainer.RunAs(t, relayEntryCommandAccount, nil, "config", "relay", "change", "home", "--register")
	if res.ExitCode != 1 {
		t.Fatalf("config relay change as %s: exit %d, want 1\nstdout: %s\nstderr: %s",
			relayEntryCommandAccount, res.ExitCode, res.Stdout, res.Stderr)
	}
	for _, want := range []string{
		"/etc/peers/config.yaml is owned by root:",
		"with mode 0660, which peers config relay change cannot keep when it replaces the file",
	} {
		if !strings.Contains(res.Stdout+res.Stderr, want) {
			t.Errorf("the refusal does not state %q:\n%s%s", want, res.Stdout, res.Stderr)
		}
	}

	after, err := os.ReadFile("/etc/peers/config.yaml")
	if err != nil {
		t.Fatalf("rereading the configuration file: %v", err)
	}
	if string(after) != string(before) {
		t.Errorf("the refused change rewrote the configuration file:\nbefore:\n%s\nafter:\n%s", before, after)
	}
	info, err := os.Stat("/etc/peers/config.yaml")
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	if info.Mode().Perm() != 0o660 {
		t.Errorf("the configuration file mode = %#o, want 0660", info.Mode().Perm())
	}
}

// relayEntryCommandGroupGID returns the primary group id of the account the
// refusal test runs as, resolved through the container's account database.
func relayEntryCommandGroupGID(t *testing.T) int {
	t.Helper()
	out, err := syscontainer.Command("root", nil, "id", "-g", relayEntryCommandAccount).Output()
	if err != nil {
		t.Fatalf("reading the group of %s: %v", relayEntryCommandAccount, err)
	}
	gid, err := strconv.Atoi(strings.TrimSpace(string(out)))
	if err != nil {
		t.Fatalf("parsing the group id %q: %v", strings.TrimSpace(string(out)), err)
	}
	return gid
}

// unissuedRelayKey returns a relay API key of the valid form no relay issues.
func unissuedRelayKey() string {
	return "prk_0123456789abcdefghjkmnpqrstvwxyz0123456789abcdefghjk"
}
