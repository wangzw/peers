//go:build e2e

package e2e

import (
	"strconv"
	"strings"
	"testing"

	"github.com/wangzw/peers/test/e2e/syscontainer"
)

// TestRelayUsersFileReplacedSystemLevel checks REQ-relay-102 at system level:
// adding a relay user and issuing a key keep the users and keys file root's
// with the relay group and mode 0640, the relay account reads it and writes
// neither file, and a member of the Broker's admin group who is not root reads
// and writes neither.
func TestRelayUsersFileReplacedSystemLevel(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-088"))
		return
	}

	// The Broker service creates the admin group the last check needs.
	writeSystemListenConfig(t, relayControlSystemListen)
	mustRun(t, "root", nil, syscontainer.PeersBinary(), "service", "install")
	configureRelayV2(t, "root", relayInstallDefaultAddress)
	installed := runWithEnv(t, "root", nil, syscontainer.PeersBinary(), "service", "install", "--relay")
	if installed.ExitCode != 0 {
		t.Fatalf("service install --relay as root: exit %d\nstdout: %s\nstderr: %s",
			installed.ExitCode, strings.TrimSpace(installed.Stdout), strings.TrimSpace(installed.Stderr))
	}
	waitRelayRunning(t, "root", relayInstallVersion(t, "root", nil))

	issueRelayKey(t, "root", "relayadmin")

	files := relayFilesFor(t, "root")
	_, relayGID := accountIDs(t, "peers-relay")
	for _, path := range []string{files.Config, files.Users} {
		uid, gid, mode := fileOwnerAndMode(t, path)
		if uid != 0 || int(gid) != relayGID || mode != 0o640 {
			t.Errorf("%s is %d:%d with mode %#o, want 0:%d with mode 0640", path, uid, gid, mode, relayGID)
		}
	}

	if res := runWithEnv(t, "peers-relay", nil, "cat", files.Users); res.ExitCode != 0 {
		t.Errorf("the relay account cannot read the users file:\n%s", res.Stderr)
	}
	for _, path := range []string{files.Config, files.Users} {
		if res := runWithEnv(t, "peers-relay", nil, "sh", "-c", "echo x >> "+path); res.ExitCode == 0 {
			t.Errorf("the relay account can write %s", path)
		}
	}

	mustRun(t, "root", nil, "usermod", "-aG", systemAdminGroup, "peer")
	t.Cleanup(func() { _ = runWithEnv(t, "root", nil, "gpasswd", "-d", "peer", systemAdminGroup) })
	if res := runWithEnv(t, "peer", nil, "cat", files.Users); res.ExitCode == 0 {
		t.Errorf("a member of the admin group who is not root reads the users file")
	}
	if res := runWithEnv(t, "peer", nil, "sh", "-c", "echo x >> "+files.Users); res.ExitCode == 0 {
		t.Errorf("a member of the admin group who is not root writes the users file")
	}
}

// TestRelayFilePermissionsSystemLevel checks REQ-relay-103 at system level: with
// the users and keys file at mode 0644, or with its group other than the relay
// group, the relay does not start, and with the data directory not owned by the
// relay account it does not start either.
func TestRelayFilePermissionsSystemLevel(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-088"))
		return
	}

	configureRelayV2(t, "root", relayInstallDefaultAddress)
	installed := runWithEnv(t, "root", nil, syscontainer.PeersBinary(), "service", "install", "--relay")
	if installed.ExitCode != 0 {
		t.Fatalf("service install --relay as root: exit %d\nstdout: %s\nstderr: %s",
			installed.ExitCode, strings.TrimSpace(installed.Stdout), strings.TrimSpace(installed.Stderr))
	}
	version := relayInstallVersion(t, "root", nil)
	waitRelayRunning(t, "root", version)

	files := relayFilesFor(t, "root")
	_, relayGID := accountIDs(t, "peers-relay")
	restartExpectingFailure := func(t *testing.T, want ...string) {
		t.Helper()
		res := runWithEnv(t, "root", nil, syscontainer.PeersBinary(), "service", "restart", "--relay")
		if res.ExitCode == 0 {
			t.Fatalf("the relay restarted although its files were refused")
		}
		output := res.Stdout + res.Stderr
		for _, item := range want {
			if !strings.Contains(output, item) {
				t.Errorf("the failure does not name %q:\n%s", item, output)
			}
		}
	}
	restore := func(t *testing.T) {
		t.Helper()
		mustRun(t, "root", nil, "chown", "0:"+strconv.Itoa(relayGID), files.Users)
		mustRun(t, "root", nil, "chmod", "0640", files.Users)
		mustRun(t, "root", nil, "chown", "peers-relay:"+strconv.Itoa(relayGID), files.DataDir)
		mustRun(t, "root", nil, "chmod", "0700", files.DataDir)
	}

	t.Run("a users file at mode 0644", func(t *testing.T) {
		mustRun(t, "root", nil, "chmod", "0644", files.Users)
		t.Cleanup(func() { restore(t) })
		restartExpectingFailure(t, "mode 0640")
	})

	t.Run("a users file with another group", func(t *testing.T) {
		// The file stays readable by the relay account through a supplementary
		// group, so the start fails on the group rule, not on a read error.
		mustRun(t, "root", nil, "groupadd", "--system", "relay-extra")
		mustRun(t, "root", nil, "usermod", "-aG", "relay-extra", "peers-relay")
		mustRun(t, "root", nil, "chgrp", "relay-extra", files.Users)
		t.Cleanup(func() {
			restore(t)
			_ = runWithEnv(t, "root", nil, "gpasswd", "-d", "peers-relay", "relay-extra")
			_ = runWithEnv(t, "root", nil, "groupdel", "relay-extra")
		})
		restartExpectingFailure(t, "owner root", "group peers-relay", "mode 0640")
	})

	t.Run("a data directory not owned by the relay account", func(t *testing.T) {
		// The mode stays 0700, so only the owner rule can refuse the
		// directory. The refusal must name the owner it found, which the mode
		// rule does not produce.
		mustRun(t, "root", nil, "chown", "root:"+strconv.Itoa(relayGID), files.DataDir)
		t.Cleanup(func() { restore(t) })
		restartExpectingFailure(t, "is owned by 0:peers-relay")
	})
}
