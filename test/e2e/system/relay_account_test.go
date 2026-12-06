//go:build e2e

package e2e

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/wangzw/peers/test/e2e/syscontainer"
)

// relayAccountBinary copies the test binary to a path peers uninstall may
// remove, so the base /usr/local/bin/peers survives the uninstall.
func relayAccountBinary(t *testing.T) string {
	t.Helper()
	dst := "/usr/local/libexec/peers-relay-e2e/account/peers"
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		t.Fatalf("creating the relay account test binary directory: %v", err)
	}
	data, err := os.ReadFile(syscontainer.PeersBinary())
	if err != nil {
		t.Fatalf("reading %s: %v", syscontainer.PeersBinary(), err)
	}
	if err := os.WriteFile(dst, data, 0o755); err != nil {
		t.Fatalf("writing %s: %v", dst, err)
	}
	return dst
}

// requireNoRelayAccount fails when the image already carries the relay account
// or its group; the tests in this file run in the image built without them.
func requireNoRelayAccount(t *testing.T) {
	t.Helper()

	if res := runWithEnv(t, "root", nil, "id", "peers-relay"); res.ExitCode == 0 {
		t.Fatalf("the image already has the relay account:\n%s", res.Stdout)
	}
	if res := runWithEnv(t, "root", nil, "getent", "group", "peers-relay"); res.ExitCode == 0 {
		t.Fatalf("the image already has the relay group:\n%s", res.Stdout)
	}
}

// relayAccountPasswd returns the uid, gid and login shell of the relay account.
func relayAccountPasswd(t *testing.T) (uid, gid, shell string) {
	t.Helper()

	for _, line := range strings.Split(readFile(t, "/etc/passwd"), "\n") {
		if !strings.HasPrefix(line, "peers-relay:") {
			continue
		}
		fields := strings.Split(line, ":")
		if len(fields) < 7 {
			t.Fatalf("the relay account's passwd line is %q", line)
		}
		return fields[2], fields[3], fields[6]
	}
	t.Fatalf("no peers-relay account in /etc/passwd")
	return "", "", ""
}

// relayAccountPassword returns the password field of the relay account's shadow
// entry; a locked entry begins with "!" or is "*".
func relayAccountPassword(t *testing.T) string {
	t.Helper()

	for _, line := range strings.Split(readFile(t, "/etc/shadow"), "\n") {
		if !strings.HasPrefix(line, "peers-relay:") {
			continue
		}
		fields := strings.Split(line, ":")
		if len(fields) < 2 {
			t.Fatalf("the relay account's shadow line is %q", line)
		}
		return fields[1]
	}
	t.Fatalf("no peers-relay account in /etc/shadow")
	return ""
}

// TestRelayAccountCreatedAndPurged checks that installing the system-level relay
// creates the relay account and group, that the account can log in to nothing,
// that a purge removes what the installation created, and that an account and
// group that existed before stay.
func TestRelayAccountCreatedAndPurged(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-135"), syscontainer.WithoutRelayAccount())
		return
	}

	requireNoRelayAccount(t)
	groupsBefore := mustRun(t, "root", nil, "getent", "group").Stdout

	binary := relayAccountBinary(t)
	configureRelayV2(t, "root", relayInstallDefaultAddress)
	installed := runWithEnv(t, "root", nil, binary, "service", "install", "--relay")
	if installed.ExitCode != 0 {
		t.Fatalf("service install --relay as root: exit %d\nstdout: %s\nstderr: %s",
			installed.ExitCode, strings.TrimSpace(installed.Stdout), strings.TrimSpace(installed.Stderr))
	}
	waitRelayRunning(t, "root", relayInstallVersion(t, "root", nil))

	t.Run("REQ-broker-config-135: the installation creates the account and group", func(t *testing.T) {
		uid, gid, shell := relayAccountPasswd(t)
		if uid == "0" {
			t.Errorf("the relay account's user id is 0")
		}
		if shell != "/usr/sbin/nologin" && shell != "/usr/bin/false" {
			t.Errorf("the relay account's login shell is %q, want one that refuses logins", shell)
		}
		switch password := relayAccountPassword(t); {
		case password == "":
			t.Errorf("the relay account has an empty password")
		case !strings.HasPrefix(password, "!") && password != "*":
			t.Errorf("the relay account's password field %q is not locked", password)
		}
		group := mustRun(t, "root", nil, "getent", "group", "peers-relay").Stdout
		fields := strings.Split(strings.TrimSpace(group), ":")
		if len(fields) < 4 || fields[2] != gid {
			t.Errorf("the relay account's primary group is not the relay group: %q", group)
		}
		if len(fields) >= 4 && fields[3] != "" {
			t.Errorf("the relay group lists members %q, want no member besides the account's primary group", fields[3])
		}
		wantUID, err := strconv.Atoi(uid)
		if err != nil {
			t.Fatalf("the relay account's user id is not numeric: %q", uid)
		}
		pid, running := relayMainPID(t, "root")
		if !running {
			t.Fatalf("the relay service reports no main process")
		}
		if got := relayInstallProcessUID(t, pid); got != wantUID {
			t.Errorf("the relay runs as uid %d, want the created account's %d", got, wantUID)
		}
	})

	t.Run("REQ-broker-config-124: the group list gains only the relay group", func(t *testing.T) {
		groupsAfter := mustRun(t, "root", nil, "getent", "group").Stdout
		added := addedGroupLines(groupsBefore, groupsAfter)
		if len(added) != 1 || !strings.HasPrefix(added[0], "peers-relay:") {
			t.Errorf("the group list gained %q, want only the relay group", added)
		}
	})

	t.Run("REQ-broker-config-135: an uninstall without purge keeps the account and group, and a purge removes what the installation created", func(t *testing.T) {
		res := runWithAnswer(t, "root", nil, "\n", binary, "uninstall")
		if res.ExitCode != 0 {
			t.Fatalf("uninstall as root: exit %d\nstdout: %s\nstderr: %s",
				res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		if res := runWithEnv(t, "root", nil, "id", "peers-relay"); res.ExitCode != 0 {
			t.Fatalf("the account is gone after an uninstall without --purge")
		}
		if res := runWithEnv(t, "root", nil, "getent", "group", "peers-relay"); res.ExitCode != 0 {
			t.Fatalf("the group is gone after an uninstall without --purge")
		}

		// The uninstall removed the copy of the binary it ran; make a fresh one
		// for the reinstall and the purge.
		binary = relayAccountBinary(t)
		configureRelayV2(t, "root", relayInstallDefaultAddress)
		if res := runWithEnv(t, "root", nil, binary, "service", "install", "--relay"); res.ExitCode != 0 {
			t.Fatalf("reinstalling the relay: exit %d\nstdout: %s\nstderr: %s",
				res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		res = runWithEnv(t, "root", nil, binary, "uninstall", "--purge", "--yes")
		if res.ExitCode != 0 {
			t.Fatalf("uninstall --purge as root: exit %d\nstdout: %s\nstderr: %s",
				res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		if res := runWithEnv(t, "root", nil, "id", "peers-relay"); res.ExitCode == 0 {
			t.Errorf("the account survives a purge that removed what the installation created")
		}
		if res := runWithEnv(t, "root", nil, "getent", "group", "peers-relay"); res.ExitCode == 0 {
			t.Errorf("the group survives a purge that removed what the installation created")
		}
	})

	t.Run("REQ-broker-config-135: an account and group that existed before stay", func(t *testing.T) {
		binary = relayAccountBinary(t)
		mustRun(t, "root", nil, "groupadd", "--system", "peers-relay")
		mustRun(t, "root", nil, "useradd", "--system", "--gid", "peers-relay",
			"--home-dir", "/var/lib/peers-relay", "--no-create-home",
			"--shell", "/usr/sbin/nologin", "--comment", "peers relay", "peers-relay")

		configureRelayV2(t, "root", relayInstallDefaultAddress)
		if res := runWithEnv(t, "root", nil, binary, "service", "install", "--relay"); res.ExitCode != 0 {
			t.Fatalf("installing over the pre-existing account: exit %d\nstdout: %s\nstderr: %s",
				res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		res := runWithEnv(t, "root", nil, binary, "uninstall", "--purge", "--yes")
		if res.ExitCode != 0 {
			t.Fatalf("uninstall --purge as root: exit %d\nstdout: %s\nstderr: %s",
				res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		if res := runWithEnv(t, "root", nil, "id", "peers-relay"); res.ExitCode != 0 {
			t.Errorf("the pre-existing account was removed")
		}
		if res := runWithEnv(t, "root", nil, "getent", "group", "peers-relay"); res.ExitCode != 0 {
			t.Errorf("the pre-existing group was removed")
		}
	})
}

// TestRelayAccountReuseRefused checks that the installation refuses a relay
// account with user id 0 and a relay group with another member, naming the
// account or group and changing nothing.
func TestRelayAccountReuseRefused(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-135"), syscontainer.WithoutRelayAccount())
		return
	}

	files := relayFilesFor(t, "root")
	requireNothingInstalled := func(t *testing.T, groupsBefore string) {
		t.Helper()
		for _, path := range []string{files.Unit, files.Config, files.Users, "/var/lib/peers/relay-account", "/var/lib/peers-relay"} {
			if _, err := os.Lstat(path); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("%s exists after a refused installation: %v", path, err)
			}
		}
		groupsAfter := mustRun(t, "root", nil, "getent", "group").Stdout
		if groupsAfter != groupsBefore {
			t.Errorf("the refused installation changed the group list:\nbefore:\n%s\nafter:\n%s", groupsBefore, groupsAfter)
		}
	}

	t.Run("an account with user id 0", func(t *testing.T) {
		requireNoRelayAccount(t)
		mustRun(t, "root", nil, "groupadd", "--system", "relay-test-group")
		mustRun(t, "root", nil, "useradd", "-o", "-u", "0", "-g", "relay-test-group", "-M",
			"-s", "/usr/sbin/nologin", "peers-relay")
		t.Cleanup(func() {
			_ = runWithEnv(t, "root", nil, "userdel", "-f", "peers-relay")
			_ = runWithEnv(t, "root", nil, "groupdel", "relay-test-group")
		})

		groupsBefore := mustRun(t, "root", nil, "getent", "group").Stdout
		res := runWithEnv(t, "root", nil, syscontainer.PeersBinary(), "service", "install", "--relay")
		if res.ExitCode == 0 {
			t.Fatalf("service install --relay accepted an account with user id 0")
		}
		want := "cannot use the existing account peers-relay as the relay account: its user id is 0"
		if !strings.Contains(res.Stdout+res.Stderr, want) {
			t.Errorf("the refusal does not name the account and its user id:\n%s%s", res.Stdout, res.Stderr)
		}
		requireNothingInstalled(t, groupsBefore)
	})

	t.Run("a group with another member", func(t *testing.T) {
		requireNoRelayAccount(t)
		mustRun(t, "root", nil, "groupadd", "--system", "peers-relay")
		mustRun(t, "root", nil, "useradd", "--system", "--gid", "peers-relay",
			"--home-dir", "/var/lib/peers-relay", "--no-create-home",
			"--shell", "/usr/sbin/nologin", "--comment", "peers relay", "peers-relay")
		mustRun(t, "root", nil, "usermod", "-aG", "peers-relay", "peer")
		t.Cleanup(func() {
			_ = runWithEnv(t, "root", nil, "gpasswd", "-d", "peer", "peers-relay")
			_ = runWithEnv(t, "root", nil, "userdel", "-f", "peers-relay")
			_ = runWithEnv(t, "root", nil, "groupdel", "peers-relay")
		})

		groupsBefore := mustRun(t, "root", nil, "getent", "group").Stdout
		res := runWithEnv(t, "root", nil, syscontainer.PeersBinary(), "service", "install", "--relay")
		if res.ExitCode == 0 {
			t.Fatalf("service install --relay accepted a relay group with another member")
		}
		want := "cannot use the existing group peers-relay as the relay group: it has members other than peers-relay: peer"
		if !strings.Contains(res.Stdout+res.Stderr, want) {
			t.Errorf("the refusal does not name the group and its other member:\n%s%s", res.Stdout, res.Stderr)
		}
		requireNothingInstalled(t, groupsBefore)
	})
}
