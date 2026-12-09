//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

const (
	selfUpdateArchiveDir   = "/var/lib/peers-self-update-archive"
	selfUpdateBinary       = "/usr/local/bin/peers"
	selfUpdateConfigPath   = "/etc/peers/config.yaml"
	selfUpdateSystemSocket = "/run/peers/broker.sock"
	selfUpdateAdminGroup   = "peers-admins"
	// selfUpdateUserListen is the user Broker's address when the system Broker also
	// runs; the template would otherwise give both the same port.
	selfUpdateUserListen = "127.0.0.1:17463"

	// selfUpdateRestartBound covers systemd's RestartSec=5, the Broker's startup and
	// readiness, and the MCP server's reconnect window.
	selfUpdateRestartBound = 30 * time.Second
	// selfUpdateStatusRPCTimeout bounds one UpdateStatus call on a local socket;
	// the Broker answers in milliseconds, so the bound covers a loaded container
	// without hiding a hung call.
	selfUpdateStatusRPCTimeout = 5 * time.Second
)

func selfUpdateAPIEnv(fake *harness.FakeGitHub) []string {
	return []string{"PEERS_TEST_UPDATE_API=" + fake.URL()}
}

func selfUpdatePrepareArchive(t *testing.T, artifact string) string {
	t.Helper()

	if err := os.RemoveAll(selfUpdateArchiveDir); err != nil {
		t.Fatalf("clearing the archive directory %s: %v", selfUpdateArchiveDir, err)
	}
	if err := os.MkdirAll(selfUpdateArchiveDir, 0o755); err != nil {
		t.Fatalf("creating the archive directory %s: %v", selfUpdateArchiveDir, err)
	}

	syscontainer.CopyReleaseArtifact(t, artifact, filepath.Join(selfUpdateArchiveDir, "peers"), 0o755)
	staged := syscontainer.ArtifactPath(stagedArchiveRel(t))
	for _, file := range []struct {
		name string
		mode os.FileMode
	}{
		{"install.sh", 0o755},
		{"LICENSE", 0o644},
		{"README.md", 0o644},
	} {
		if err := copyInstallFile(filepath.Join(staged, file.name), filepath.Join(selfUpdateArchiveDir, file.name), file.mode); err != nil {
			t.Fatalf("building the release archive: %v", err)
		}
	}
	return selfUpdateArchiveDir
}

// selfUpdateInstallSystemServiceFrom installs the old release as the system
// service and, when the install script rejects --join-admin-group, performs the
// group grant itself.
func selfUpdateInstallSystemServiceFrom(t *testing.T, fake *harness.FakeGitHub, artifact, oldVersion string) {
	t.Helper()

	archive := selfUpdatePrepareArchive(t, artifact)

	args := []string{"./install.sh", "--system", "--no-mcp"}
	joinAdminGroup := selfUpdateInstallScriptJoinsAdminGroup(t)
	if joinAdminGroup {
		args = append(args, "--join-admin-group")
	}
	res := runInstallScriptAs(t, "root", syscontainer.SudoEnv(t, installAccount), archive, "sh", args...)
	if res.ExitCode != 0 {
		t.Fatalf("sh ./install.sh --system as root for %s: exit %d\nstdout: %s\nstderr: %s",
			installAccount, res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}
	if !joinAdminGroup {
		selfUpdateRunRoot(t, "chgrp", selfUpdateAdminGroup, selfUpdateConfigPath)
		selfUpdateRunRoot(t, "chmod", "0640", selfUpdateConfigPath)
	}

	selfUpdateSetSystemUnitEnv(t, fake.URL())
	harness.Eventually(t, selfUpdateRestartBound, "the system service to answer after the restart", func() (bool, string) {
		if state := selfUpdateUnitState(t, "root", nil, "peers.service"); state != "active" {
			return false, "peers.service is " + state
		}
		if _, err := os.Stat(selfUpdateSystemSocket); err != nil {
			return false, err.Error()
		}
		return true, ""
	})
	selfUpdateWaitBrokerVersion(t, selfUpdateSystemSocket, oldVersion)
}

func selfUpdateInstallScriptJoinsAdminGroup(t *testing.T) bool {
	t.Helper()

	path := filepath.Join(syscontainer.ArtifactPath(stagedArchiveRel(t)), "install.sh")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading the staged install script %s: %v", path, err)
	}
	return strings.Contains(string(data), "--join-admin-group")
}

// selfUpdateSetSystemUnitEnv writes a systemd drop-in that hands the fake API
// base to the system Broker; it stays in place across the update's restart.
func selfUpdateSetSystemUnitEnv(t *testing.T, apiURL string) {
	t.Helper()

	dir := filepath.Join("/etc/systemd/system", "peers.service.d")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("creating %s: %v", dir, err)
	}
	content := fmt.Sprintf("[Service]\nEnvironment=PEERS_TEST_UPDATE_API=%s\n", apiURL)
	path := filepath.Join(dir, "e2e-update-api.conf")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("writing %s: %v", path, err)
	}
	mustRun(t, "root", nil, "systemctl", "daemon-reload")
	mustRun(t, "root", nil, "systemctl", "restart", "peers.service")
}

// selfUpdateSetUserUnitEnv writes a user drop-in that hands the fake API base to
// the account's user Broker; it stays in place across the update's restart.
func selfUpdateSetUserUnitEnv(t *testing.T, account string, userEnv []string, apiURL string) {
	t.Helper()

	uid, gid, home := selfUpdatePasswd(t, account)
	dir := filepath.Join(home, ".config", "systemd", "user", "peers.service.d")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("creating %s: %v", dir, err)
	}
	if err := os.Chown(dir, int(uid), int(gid)); err != nil {
		t.Fatalf("chown %s: %v", dir, err)
	}
	content := fmt.Sprintf("[Service]\nEnvironment=PEERS_TEST_UPDATE_API=%s\n", apiURL)
	path := filepath.Join(dir, "e2e-update-api.conf")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("writing %s: %v", path, err)
	}
	if err := os.Chown(path, int(uid), int(gid)); err != nil {
		t.Fatalf("chown %s: %v", path, err)
	}

	mustRun(t, account, userEnv, "systemctl", "--user", "daemon-reload")
	mustRun(t, account, userEnv, "systemctl", "--user", "restart", "peers.service")
	harness.Eventually(t, selfUpdateRestartBound, "the user service to answer after the restart", func() (bool, string) {
		if state := selfUpdateUnitState(t, account, userEnv, "peers.service", "--user"); state != "active" {
			return false, "peers.service is " + state
		}
		if _, err := os.Stat(syscontainer.UserSocketPath(t, account)); err != nil {
			return false, err.Error()
		}
		return true, ""
	})
}

func selfUpdateSetupUserServiceFrom(t *testing.T, account, artifact string) (string, []string) {
	t.Helper()

	uid, gid, home := selfUpdatePasswd(t, account)
	target := filepath.Join(home, "bin", "peers")
	syscontainer.CopyReleaseArtifact(t, artifact, target, 0o755)
	dir := filepath.Dir(target)
	if err := os.Chown(dir, int(uid), int(gid)); err != nil {
		t.Fatalf("chown %s: %v", dir, err)
	}
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatalf("chmod %s: %v", dir, err)
	}
	if err := os.Chown(target, int(uid), int(gid)); err != nil {
		t.Fatalf("chown %s: %v", target, err)
	}
	selfUpdateWriteAccountConfig(t, filepath.Join(home, ".peers", "config.yaml"), uid, gid,
		fmt.Sprintf("broker:\n  listen: %q\nupdate:\n  check: false\n", selfUpdateUserListen))

	uidString := strconv.FormatUint(uint64(uid), 10)
	userEnv := []string{
		"XDG_RUNTIME_DIR=/run/user/" + uidString,
		"DBUS_SESSION_BUS_ADDRESS=unix:path=/run/user/" + uidString + "/bus",
	}
	waitUserManager(t, uid)

	install := runProgramAs(t, account, userEnv, target, brokerProgram, "install")
	if install.ExitCode != 0 {
		t.Fatalf("peers-broker install as %s: exit %d\nstdout: %s\nstderr: %s\njournal:\n%s",
			account, install.ExitCode, strings.TrimSpace(install.Stdout), strings.TrimSpace(install.Stderr),
			selfUpdateUserJournal(t, account, userEnv))
	}
	harness.Eventually(t, updateServiceBound, "the user service socket of "+account, func() (bool, string) {
		if _, err := os.Stat(syscontainer.UserSocketPath(t, account)); err != nil {
			return false, err.Error()
		}
		return true, ""
	})
	if pid := selfUpdateUserServiceMainPID(t, account, userEnv); pid == 0 {
		t.Fatalf("the user service of %s reports MainPID 0 after install\njournal:\n%s",
			account, selfUpdateUserJournal(t, account, userEnv))
	}
	return target, userEnv
}

// selfUpdateStopAndRemoveServices stops and removes the account's relay and
// Broker services from the binary at path. It tries the program names first and
// the old service command second, because path holds a working-tree build after
// one subtest and an earlier release after another.
func selfUpdateStopAndRemoveServices(t *testing.T, account string, env []string, path string) {
	t.Helper()

	if _, err := os.Stat(path); err != nil {
		return
	}
	steps := []struct {
		prog string
		new  []string
		old  []string
	}{
		{relayProgram, []string{"stop"}, []string{"service", "stop", "--relay"}},
		{brokerProgram, []string{"stop"}, []string{"service", "stop"}},
		{relayProgram, []string{"remove"}, []string{"service", "remove", "--relay"}},
		{brokerProgram, []string{"remove"}, []string{"service", "remove"}},
	}
	for _, step := range steps {
		if runProgramAs(t, account, env, path, step.prog, step.new...).ExitCode == 0 {
			continue
		}
		_ = runWithEnv(t, account, env, path, step.old...)
	}
}

func selfUpdateUserJournal(t *testing.T, account string, userEnv []string) string {
	t.Helper()

	res := runWithEnv(t, account, userEnv, "journalctl", "--user", "-u", "peers.service", "-n", "50", "--no-pager")
	return strings.TrimSpace(res.Stdout + res.Stderr)
}

func selfUpdateUserServiceMainPID(t *testing.T, account string, userEnv []string) int {
	t.Helper()

	res := runWithEnv(t, account, userEnv, "systemctl", "--user", "show", "--property", "MainPID", "--value", "peers.service")
	if res.ExitCode != 0 {
		t.Fatalf("systemctl --user show MainPID as %s: exit %d\nstderr: %s",
			account, res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	pid, err := strconv.Atoi(strings.TrimSpace(res.Stdout))
	if err != nil {
		t.Fatalf("MainPID %q of %s is not a number: %v", strings.TrimSpace(res.Stdout), account, err)
	}
	return pid
}

// selfUpdatePasswd reads uid, gid and home through getent, so it also sees
// accounts that exist only in the extrausers source.
func selfUpdatePasswd(t *testing.T, account string) (uint32, uint32, string) {
	t.Helper()

	res := runWithEnv(t, "peer", nil, "getent", "passwd", account)
	if res.ExitCode != 0 {
		t.Fatalf("getent passwd %s: exit %d\nstderr: %s", account, res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	fields := strings.Split(strings.TrimSpace(res.Stdout), ":")
	if len(fields) != 7 || fields[0] != account {
		t.Fatalf("getent passwd %s = %q, want seven fields", account, res.Stdout)
	}
	uid, err := strconv.ParseUint(fields[2], 10, 32)
	if err != nil {
		t.Fatalf("account %q has a non-numeric uid %q: %v", account, fields[2], err)
	}
	gid, err := strconv.ParseUint(fields[3], 10, 32)
	if err != nil {
		t.Fatalf("account %q has a non-numeric gid %q: %v", account, fields[3], err)
	}
	return uint32(uid), uint32(gid), fields[5]
}

func selfUpdateWriteAccountConfig(t *testing.T, path string, uid, gid uint32, content string) {
	t.Helper()

	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("creating %s: %v", dir, err)
	}
	if err := os.Chown(dir, int(uid), int(gid)); err != nil {
		t.Fatalf("chown %s: %v", dir, err)
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatalf("chmod %s: %v", dir, err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("writing %s: %v", path, err)
	}
	if err := os.Chown(path, int(uid), int(gid)); err != nil {
		t.Fatalf("chown %s: %v", path, err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		t.Fatalf("chmod %s: %v", path, err)
	}
}

func selfUpdateUnitState(t *testing.T, account string, env []string, unit string, scopeArgs ...string) string {
	t.Helper()

	args := append(append([]string{}, scopeArgs...), "is-active", unit)
	res := runWithEnv(t, account, env, "systemctl", args...)
	return strings.TrimSpace(res.Stdout)
}

func selfUpdateWaitBrokerVersion(t *testing.T, socket, want string) {
	t.Helper()

	harness.Eventually(t, selfUpdateRestartBound, "the Broker to report version "+want, func() (bool, string) {
		oracle, err := node.DialOracle(socket)
		if err != nil {
			return false, err.Error()
		}
		defer func() { _ = oracle.Close() }()
		ctx, cancel := context.WithTimeout(context.Background(), selfUpdateStatusRPCTimeout)
		defer cancel()
		resp, err := oracle.UpdateStatus(ctx)
		if err != nil {
			return false, err.Error()
		}
		got := resp.GetCurrentVersion()
		return got == want, fmt.Sprintf("the Broker reports %q", got)
	})
}

// selfUpdateWaitUserBrokerVersion reads as account, because a user Broker admits
// only that account's peer credentials.
func selfUpdateWaitUserBrokerVersion(t *testing.T, account, want string) {
	t.Helper()

	harness.Eventually(t, selfUpdateRestartBound, "the user Broker to report version "+want, func() (bool, string) {
		got, err := updateBrokerVersion(t, account)
		if err != nil {
			return false, err.Error()
		}
		return got == want, fmt.Sprintf("the user Broker reports %q", got)
	})
}

// REQ-update-038: the system-level update runs as root; this helper changes
// the group and mode of the system configuration file as root.
func selfUpdateRunRoot(t *testing.T, argv ...string) {
	t.Helper()

	cmd := syscontainer.Command("root", nil, argv[0], argv[1:]...)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%s: %v\n%s", strings.Join(argv, " "), err, strings.TrimSpace(string(out)))
	}
}
