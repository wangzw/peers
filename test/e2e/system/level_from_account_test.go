//go:build e2e

package e2e

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

const (
	levelTestBinary       = "/usr/local/bin/peers"
	levelTestUnitName     = "peers.service"
	levelTestSystemUnit   = "/etc/systemd/system/peers.service"
	levelTestUserUnit     = "/home/peer/.config/systemd/user/peers.service"
	levelTestSystemConfig = "/etc/peers/config.yaml"
	levelTestUserConfig   = "/home/peer/.peers/config.yaml"
	levelTestSystemAudit  = "/var/log/peers/audit.log"
	levelTestSystemListen = "127.0.0.1:17449"
	levelTestUserListen   = "127.0.0.1:17448"
	levelTestPeerListen   = "127.0.0.1:17447"
	levelTestUserAccount  = "peer"

	// The accounts and values REQ-broker-config-098 uses: an account with a
	// user Broker, one without, and root, with a different alias and advertised
	// address at each level.
	levelTestOtherAccount    = "other"
	levelTestPeerAccount     = "alice"
	levelTestAdminGroup      = "peers-admins"
	levelTestSystemAlias098  = "level-098-system"
	levelTestUserAlias098    = "level-098-user"
	levelTestPeerAlias098    = "level-098-peer"
	levelTestSystemAddress98 = "192.0.2.98:17443"
	levelTestUserAddress98   = "192.0.2.99:17443"

	// levelTestCommandBound bounds one peers invocation, so a build that still
	// accepts a level flag cannot leave a service run running forever.
	levelTestCommandBound = 60 * time.Second
)

// levelTestServiceCommands are the service subcommands REQ-broker-config-097
// covers; mcp is a hidden command and is checked beside them.
var levelTestServiceCommands = []string{
	"run", "install", "remove", "start", "stop", "restart", "status", "audit", "online", "offline",
}

// TestLevelFromAccount checks the level rule set by REQ-broker-config-097,
// -101, -104, -105, -107 and -120 on the Linux system container. It runs peers
// through syscontainer.RunAs and keeps its own helpers, so it does not depend
// on the ones the system end-to-end tests change in the same unit.
func TestLevelFromAccount(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-096"))
		return
	}

	levelTestStartUserManager(t)
	t.Cleanup(func() { levelTestCleanup(t) })

	// Only the system service exists at first, because REQ-broker-config-101
	// describes a host that has no user service.
	levelTestWriteAs(t, "root", levelTestSystemConfig,
		"broker:\n  listen: \""+levelTestSystemListen+"\"\n", 0o600, 0o755)
	levelTestInstallSystem(t)
	levelTestWaitFor(t, "the system Broker socket", "/run/peers/broker.sock")

	t.Run("REQ-broker-config-101", func(t *testing.T) {
		systemPID := levelTestSystemPID(t)
		systemUnit := levelTestRead(t, levelTestSystemUnit)

		for _, command := range []string{"start", "stop", "restart", "remove"} {
			res := levelTestBroker(t, levelTestUserAccount, nil, command)
			if res.ExitCode != 1 {
				t.Errorf("service %s as %s: exit %d, want 1\nstdout: %s\nstderr: %s",
					command, levelTestUserAccount, res.ExitCode,
					strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
				continue
			}
			for _, want := range []string{"installed at the system level", "sudo peers-broker " + command} {
				if !strings.Contains(res.Stderr, want) {
					t.Errorf("service %s stderr = %q, want it to contain %q",
						command, strings.TrimSpace(res.Stderr), want)
				}
			}
			if strings.Contains(res.Stdout+res.Stderr, "--system") {
				t.Errorf("service %s names --system:\nstdout: %s\nstderr: %s",
					command, res.Stdout, res.Stderr)
			}
		}

		if got := levelTestSystemPID(t); got != systemPID {
			t.Errorf("the system service MainPID = %d, want the unchanged %d", got, systemPID)
		}
		if got := levelTestRead(t, levelTestSystemUnit); got != systemUnit {
			t.Errorf("the system definition changed:\n%s", got)
		}
	})

	userEnv := levelTestUserEnv(t)
	levelTestWriteAs(t, levelTestUserAccount, levelTestUserConfig,
		"broker:\n  listen: \""+levelTestUserListen+"\"\n", 0o600, 0o700)
	levelTestInstallUser(t, userEnv)
	levelTestWaitFor(t, "the user Broker socket", levelTestUserSocket(t))

	t.Run("REQ-broker-config-120", func(t *testing.T) {
		systemExec := levelTestRun(t, "root", nil, "systemctl", "show", "--property", "ExecStart", "--value", levelTestUnitName)
		userExec := levelTestRun(t, levelTestUserAccount, userEnv, "systemctl", "--user", "show", "--property", "ExecStart", "--value", levelTestUnitName)
		for level, res := range map[string]syscontainer.Result{"system": systemExec, "user": userExec} {
			if res.ExitCode != 0 {
				t.Fatalf("%s systemctl show: exit %d\nstderr: %s", level, res.ExitCode, strings.TrimSpace(res.Stderr))
			}
			if !strings.Contains(res.Stdout, releaseBroker+" run --allow-degraded") {
				t.Errorf("the %s ExecStart does not start the Broker without a level:\n%s", level, res.Stdout)
			}
			for _, flag := range []string{"--system", "--user"} {
				if strings.Contains(res.Stdout, flag) {
					t.Errorf("the %s ExecStart carries %s:\n%s", level, flag, res.Stdout)
				}
			}
		}

		if uid := levelTestProcessUID(t, levelTestSystemPID(t)); uid != 0 {
			t.Errorf("the system Broker runs as uid %d, want 0", uid)
		}
		peerUID := syscontainer.AccountUID(t, levelTestUserAccount)
		if uid := levelTestProcessUID(t, levelTestUserPID(t, userEnv)); uid != peerUID {
			t.Errorf("the user Broker runs as uid %d, want %d", uid, peerUID)
		}
	})

	t.Run("REQ-broker-config-098", func(t *testing.T) {
		// Make the system configuration readable and writable by the
		// administration group, so the account without a user Broker and A
		// after its user Broker stops can use the system Broker.
		levelTestRequire(t, levelTestRun(t, "root", nil, "chgrp", levelTestAdminGroup, levelTestSystemConfig),
			"giving the system configuration to "+levelTestAdminGroup)
		levelTestRequire(t, levelTestRun(t, "root", nil, "chmod", "0660", levelTestSystemConfig),
			"making the system configuration group writable")
		for _, account := range []string{levelTestUserAccount, levelTestOtherAccount} {
			levelTestRequire(t, levelTestRun(t, "root", nil, "usermod", "-aG", levelTestAdminGroup, account),
				"adding "+account+" to "+levelTestAdminGroup)
		}

		// Different aliases and advertised addresses at the two levels tell the
		// two Brokers apart in every output below.
		levelTestSetConfig(t, "root", nil, "broker.alias", levelTestSystemAlias098)
		levelTestSetConfig(t, levelTestUserAccount, userEnv, "broker.alias", levelTestUserAlias098)
		levelTestSetConfig(t, "root", nil, "broker.advertise", levelTestSystemAddress98)
		levelTestSetConfig(t, levelTestUserAccount, userEnv, "broker.advertise", levelTestUserAddress98)

		// A's user Broker gets one peer of its own, so the peer list shows which
		// Broker answered: only A's Broker knows this peer.
		levelTestWriteAs(t, levelTestPeerAccount, "/home/alice/.peers/config.yaml",
			"broker:\n  listen: \""+levelTestPeerListen+"\"\n  alias: \""+levelTestPeerAlias098+"\"\n"+
				"link:\n  reconnect_min: 1s\n  reconnect_max: 2s\n  keepalive_interval: 2s\n  keepalive_timeout: 1s\n",
			0o600, 0o700)
		syscontainer.StartUserBroker(t, levelTestPeerAccount)
		key := levelTestPairingKey(t, levelTestUserAccount, userEnv)
		levelTestRequire(t, levelTestPeers(t, levelTestPeerAccount, nil,
			"broker", "connect", levelTestUserListen, "--key", key), "broker connect as "+levelTestPeerAccount)
		levelTestWaitPeerState(t, levelTestUserAccount, userEnv, levelTestPeerAlias098, "connected")

		for _, step := range []struct {
			account string
			env     []string
			alias   string
		}{
			{levelTestUserAccount, userEnv, levelTestUserAlias098},
			{levelTestOtherAccount, nil, levelTestSystemAlias098},
			{"root", nil, levelTestSystemAlias098},
		} {
			levelTestRequireConfigValue(t, step.account, step.env, "broker.alias", step.alias)
		}

		levelTestRequireBrokerList(t, levelTestUserAccount, userEnv, []string{levelTestPeerAlias098})
		for _, account := range []string{levelTestOtherAccount, "root"} {
			levelTestRequireBrokerList(t, account, nil, nil)
		}

		levelTestRequireKeyAddresses(t, levelTestUserAccount, userEnv, levelTestUserAddress98, levelTestSystemAddress98)
		for _, account := range []string{levelTestOtherAccount, "root"} {
			levelTestRequireKeyAddresses(t, account, nil, levelTestSystemAddress98, levelTestUserAddress98)
		}

		// A's user Broker stops but stays installed, so A now selects the
		// system Broker.
		levelTestRequire(t, levelTestBroker(t, levelTestUserAccount, userEnv, "stop"), "service stop as "+levelTestUserAccount)
		harness.Eventually(t, 15*time.Second, "the user Broker to stop", func() (bool, string) {
			pid := levelTestUserPID(t, userEnv)
			return pid == 0, fmt.Sprintf("MainPID = %d", pid)
		})
		levelTestRequireConfigValue(t, levelTestUserAccount, userEnv, "broker.alias", levelTestSystemAlias098)

		// Leave the user Broker running for the subtests that follow.
		levelTestRequire(t, levelTestBroker(t, levelTestUserAccount, userEnv, "start"), "service start as "+levelTestUserAccount)
		levelTestWaitFor(t, "the user Broker socket", levelTestUserSocket(t))
	})

	t.Run("REQ-broker-config-104", func(t *testing.T) {
		// Setup of REQ-broker-config-064: a directory at the audit log path makes
		// the audit step fail even for root.
		if err := os.RemoveAll(levelTestSystemAudit); err != nil {
			t.Fatalf("removing %s: %v", levelTestSystemAudit, err)
		}
		if err := os.Mkdir(levelTestSystemAudit, 0o755); err != nil {
			t.Fatalf("replacing %s with a directory: %v", levelTestSystemAudit, err)
		}
		t.Cleanup(func() {
			_ = os.RemoveAll(levelTestSystemAudit)
			_ = levelTestBroker(t, "root", nil, "restart")
		})

		res := levelTestBroker(t, "root", nil, "install")
		levelTestRequireDegraded(t, res, "install")
		if !strings.Contains(res.Stdout, "installed (system level, starts at boot)") {
			t.Errorf("install stdout does not name the system installation:\n%s", res.Stdout)
		}
		status := levelTestBroker(t, "root", nil, "status")
		for _, want := range []string{"degraded", "Fix:", "audit"} {
			if !strings.Contains(status.Stdout+status.Stderr, want) {
				t.Errorf("service status output does not contain %q:\nstdout: %s\nstderr: %s",
					want, status.Stdout, status.Stderr)
			}
		}

		// Restore a healthy Broker before the setup of REQ-broker-config-102.
		if err := os.RemoveAll(levelTestSystemAudit); err != nil {
			t.Fatalf("removing %s: %v", levelTestSystemAudit, err)
		}
		if restart := levelTestBroker(t, "root", nil, "restart"); restart.ExitCode != 0 {
			t.Fatalf("service restart after restoring the audit log: exit %d\nstderr: %s",
				restart.ExitCode, strings.TrimSpace(restart.Stderr))
		}

		// Setup of REQ-broker-config-102: stop the service and occupy its port.
		if stop := levelTestBroker(t, "root", nil, "stop"); stop.ExitCode != 0 {
			t.Fatalf("service stop before taking the port: exit %d\nstderr: %s",
				stop.ExitCode, strings.TrimSpace(stop.Stderr))
		}
		harness.Eventually(t, 15*time.Second, "the system service to stop", func() (bool, string) {
			pid := levelTestSystemPID(t)
			return pid == 0, fmt.Sprintf("MainPID = %d", pid)
		})
		listener, err := net.Listen("tcp", levelTestSystemListen)
		if err != nil {
			t.Fatalf("holding the system Broker's port %s: %v", levelTestSystemListen, err)
		}
		t.Cleanup(func() {
			_ = listener.Close()
			_ = levelTestBroker(t, "root", nil, "restart")
		})

		start := levelTestBroker(t, "root", nil, "start")
		levelTestRequireDegraded(t, start, "start")
		restart := levelTestBroker(t, "root", nil, "restart")
		levelTestRequireDegraded(t, restart, "restart")
		status = levelTestBroker(t, "root", nil, "status")
		for _, want := range []string{"Broker: degraded (local only):", "Fix:"} {
			if !strings.Contains(status.Stdout+status.Stderr, want) {
				t.Errorf("service status output does not contain %q:\nstdout: %s\nstderr: %s",
					want, status.Stdout, status.Stderr)
			}
		}
	})

	t.Run("REQ-broker-config-107", func(t *testing.T) {
		// Installed at the user level: the removal lines must match.
		levelTestInstallUser(t, userEnv)
		removed := levelTestBroker(t, levelTestUserAccount, userEnv, "remove")
		if removed.ExitCode != 0 {
			t.Fatalf("service remove as %s: exit %d\nstderr: %s",
				levelTestUserAccount, removed.ExitCode, strings.TrimSpace(removed.Stderr))
		}
		removeLine := levelTestRemovalLine(t, removed.Stdout)
		levelTestInstallUser(t, userEnv)
		uninstalled := levelTestPeers(t, levelTestUserAccount, userEnv, "uninstall", "--yes")
		uninstallLine := levelTestRemovalLine(t, uninstalled.Stdout)
		if removeLine != uninstallLine {
			t.Errorf("service remove prints %q but peers uninstall prints %q", removeLine, uninstallLine)
		}

		// Nothing installed at the user level. The system service must go too,
		// or service remove refuses with the system-level hint (REQ-101).
		if res := levelTestBroker(t, "root", nil, "remove"); res.ExitCode != 0 {
			t.Fatalf("service remove as root: exit %d\nstderr: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		t.Cleanup(func() {
			_ = levelTestBroker(t, "root", nil, "install")
		})

		nothing := levelTestBroker(t, levelTestUserAccount, userEnv, "remove")
		nothingLine := levelTestRemovalLine(t, nothing.Stdout)
		levelTestPlantUserInstallation(t)
		uninstalledNothing := levelTestRun(t, levelTestUserAccount, userEnv,
			"/home/peer/.local/bin/peers", "uninstall", "--yes")
		uninstalledNothingLine := levelTestRemovalLine(t, uninstalledNothing.Stdout)
		if nothingLine != uninstalledNothingLine {
			t.Errorf("service remove prints %q but peers uninstall prints %q", nothingLine, uninstalledNothingLine)
		}
	})

	t.Run("REQ-broker-config-097", func(t *testing.T) {
		levelTestInstallSystem(t)
		levelTestInstallUser(t, userEnv)

		systemPID := levelTestSystemPID(t)
		userPID := levelTestUserPID(t, userEnv)
		systemUnit := levelTestRead(t, levelTestSystemUnit)
		userUnit := levelTestRead(t, levelTestUserUnit)
		// broker.offline lives in these files, so their bytes cover both the
		// configuration file and the offline state.
		systemConfig := levelTestRead(t, levelTestSystemConfig)
		userConfig := levelTestRead(t, levelTestUserConfig)

		for _, account := range []string{levelTestUserAccount, "root"} {
			var env []string
			if account == levelTestUserAccount {
				env = userEnv
			}
			for _, command := range levelTestServiceCommands {
				for _, flag := range []string{"--system", "--user"} {
					res := levelTestBroker(t, account, env, command, flag)
					if res.ExitCode != 2 {
						t.Errorf("service %s %s as %s: exit %d, want 2\nstdout: %s\nstderr: %s",
							command, flag, account, res.ExitCode,
							strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
					}
				}
			}
			for _, flag := range []string{"--system", "--user"} {
				if res := levelTestPeers(t, account, env, "mcp", flag); res.ExitCode != 2 {
					t.Errorf("mcp %s as %s: exit %d, want 2\nstderr: %s",
						flag, account, res.ExitCode, strings.TrimSpace(res.Stderr))
				}
			}
		}

		clientHelp := [][]string{{"--help"}, {"mcp", "--help"}}
		brokerHelp := [][]string{{"--help"}}
		for _, command := range levelTestServiceCommands {
			brokerHelp = append(brokerHelp, []string{command, "--help"})
		}
		for _, args := range clientHelp {
			res := levelTestPeers(t, levelTestUserAccount, userEnv, args...)
			for _, flag := range []string{"--system", "--user"} {
				if strings.Contains(res.Stdout+res.Stderr, flag) {
					t.Errorf("help of %s lists %s:\nstdout: %s\nstderr: %s",
						strings.Join(args, " "), flag, res.Stdout, res.Stderr)
				}
			}
		}
		for _, args := range brokerHelp {
			res := levelTestBroker(t, levelTestUserAccount, userEnv, args...)
			for _, flag := range []string{"--system", "--user"} {
				if strings.Contains(res.Stdout+res.Stderr, flag) {
					t.Errorf("help of %s lists %s:\nstdout: %s\nstderr: %s",
						strings.Join(args, " "), flag, res.Stdout, res.Stderr)
				}
			}
		}

		if got := levelTestSystemPID(t); got != systemPID {
			t.Errorf("the system service MainPID = %d, want the unchanged %d", got, systemPID)
		}
		if got := levelTestUserPID(t, userEnv); got != userPID {
			t.Errorf("the user service MainPID = %d, want the unchanged %d", got, userPID)
		}
		if got := levelTestRead(t, levelTestSystemUnit); got != systemUnit {
			t.Errorf("the system definition changed:\n%s", got)
		}
		if got := levelTestRead(t, levelTestUserUnit); got != userUnit {
			t.Errorf("the user definition changed:\n%s", got)
		}
		if got := levelTestRead(t, levelTestSystemConfig); got != systemConfig {
			t.Errorf("the system configuration changed:\n%s", got)
		}
		if got := levelTestRead(t, levelTestUserConfig); got != userConfig {
			t.Errorf("the user configuration changed:\n%s", got)
		}

		// Standard input stays at the null device, so a helper cannot wait for
		// input.
		hiddenState := levelTestCaptureServiceState(t, userEnv)
		for _, account := range []string{levelTestUserAccount, "root"} {
			var env []string
			if account == levelTestUserAccount {
				env = userEnv
			}
			levelTestHiddenCommand(t, account, env, userEnv, hiddenState, 2, "internal")
			for _, flag := range []string{"--system", "--user"} {
				levelTestHiddenCommand(t, account, env, userEnv, hiddenState, 1, "internal", "post-update", flag)
				levelTestHiddenCommand(t, account, env, userEnv, hiddenState, 2, "internal", flag)
				levelTestHiddenCommand(t, account, env, userEnv, hiddenState, 2, "internal", "access-check", flag)
				levelTestHiddenCommand(t, account, env, userEnv, hiddenState, 2, "internal", "write-config", flag)
				levelTestHiddenCommand(t, account, env, userEnv, hiddenState, 2, "help", flag)
			}
		}

		// A completion command treats the flag as a word to complete, so its exit
		// status is not asserted.
		for _, account := range []string{levelTestUserAccount, "root"} {
			var env []string
			if account == levelTestUserAccount {
				env = userEnv
			}
			for _, flag := range []string{"--system", "--user"} {
				levelTestCompletionCommand(t, account, env, userEnv, hiddenState, "__complete", flag)
				levelTestCompletionCommand(t, account, env, userEnv, hiddenState, "__completeNoDesc", flag)
			}
		}
	})

	t.Run("REQ-broker-config-105", func(t *testing.T) {
		levelTestInstallSystem(t)
		// User level: the output names the level whose service changed.
		levelTestInstallUser(t, userEnv)
		for _, step := range []struct {
			command string
			want    string
		}{
			{"start", "The user-level Broker service has started.\n"},
			{"stop", "The user-level Broker service has stopped.\n"},
			{"restart", "The user-level Broker service has restarted.\n"},
			{"remove", "Removed the user-level Broker service (peers.service).\n"},
		} {
			res := levelTestBroker(t, levelTestUserAccount, userEnv, step.command)
			if res.ExitCode != 0 {
				t.Errorf("service %s as %s: exit %d\nstdout: %s\nstderr: %s",
					step.command, levelTestUserAccount, res.ExitCode,
					strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
				continue
			}
			if res.Stdout != step.want {
				t.Errorf("service %s stdout = %q, want %q", step.command, res.Stdout, step.want)
			}
		}
		levelTestInstallUser(t, userEnv)
		userUninstall := levelTestPeers(t, levelTestUserAccount, userEnv, "uninstall", "--yes")
		for _, want := range []string{"Removing the user-level installation.", "Removed the user-level Broker service (peers.service)."} {
			if !strings.Contains(userUninstall.Stdout, want) {
				t.Errorf("peers uninstall as %s stdout does not contain %q:\n%s",
					levelTestUserAccount, want, userUninstall.Stdout)
			}
		}

		// System level: the same, and the last uninstall removes the binary, so
		// it ends the test.
		for _, step := range []struct {
			command string
			want    string
		}{
			{"start", "The system-level Broker service has started.\n"},
			{"stop", "The system-level Broker service has stopped.\n"},
			{"restart", "The system-level Broker service has restarted.\n"},
			{"remove", "Removed the system-level Broker service (peers.service).\n"},
		} {
			res := levelTestBroker(t, "root", nil, step.command)
			if res.ExitCode != 0 {
				t.Errorf("service %s as root: exit %d\nstdout: %s\nstderr: %s",
					step.command, res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
				continue
			}
			if res.Stdout != step.want {
				t.Errorf("service %s stdout = %q, want %q", step.command, res.Stdout, step.want)
			}
		}
		levelTestInstallSystem(t)
		systemUninstall := levelTestPeers(t, "root", nil, "uninstall", "--yes")
		for _, want := range []string{"Removing the system-level installation.", "Removed the system-level Broker service (peers.service)."} {
			if !strings.Contains(systemUninstall.Stdout, want) {
				t.Errorf("peers uninstall as root stdout does not contain %q:\n%s", want, systemUninstall.Stdout)
			}
		}
	})
}

// levelTestRequireDegraded checks that a command left the Broker degraded with
// the one sentence REQ-broker-config-104 allows and exit code 3.
func levelTestRequireDegraded(t *testing.T, res syscontainer.Result, command string) {
	t.Helper()
	if res.ExitCode != 3 {
		t.Fatalf("service %s left a degraded Broker: exit %d, want 3\nstdout: %s\nstderr: %s",
			command, res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}
	want := "The Broker is running degraded; run sudo peers-broker status to see why and how to fix it."
	if got := strings.TrimSpace(res.Stderr); got != want {
		t.Errorf("service %s stderr = %q, want exactly %q", command, got, want)
	}
}

// levelTestRemovalLine returns the one line a removal prints about the service.
func levelTestRemovalLine(t *testing.T, stdout string) string {
	t.Helper()
	for _, line := range strings.Split(stdout, "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "Removed the ") || strings.HasPrefix(line, "No Broker service is installed at the ") {
			return line
		}
	}
	t.Fatalf("no service removal line in stdout %q", stdout)
	return ""
}

// broker.offline is a key in the configuration files, so their bytes cover it.
type levelTestServiceState struct {
	systemUnit   string
	userUnit     string
	systemConfig string
	userConfig   string
	systemPID    int
	userPID      int
}

func levelTestCaptureServiceState(t *testing.T, userEnv []string) levelTestServiceState {
	t.Helper()
	return levelTestServiceState{
		systemUnit:   levelTestRead(t, levelTestSystemUnit),
		userUnit:     levelTestRead(t, levelTestUserUnit),
		systemConfig: levelTestRead(t, levelTestSystemConfig),
		userConfig:   levelTestRead(t, levelTestUserConfig),
		systemPID:    levelTestSystemPID(t),
		userPID:      levelTestUserPID(t, userEnv),
	}
}

func levelTestRequireServiceStateUnchanged(t *testing.T, userEnv []string, before levelTestServiceState, what string) {
	t.Helper()
	after := levelTestCaptureServiceState(t, userEnv)
	if after.systemUnit != before.systemUnit {
		t.Errorf("%s changed the system definition:\n%s", what, after.systemUnit)
	}
	if after.userUnit != before.userUnit {
		t.Errorf("%s changed the user definition:\n%s", what, after.userUnit)
	}
	if after.systemConfig != before.systemConfig {
		t.Errorf("%s changed the system configuration:\n%s", what, after.systemConfig)
	}
	if after.userConfig != before.userConfig {
		t.Errorf("%s changed the user configuration:\n%s", what, after.userConfig)
	}
	if after.systemPID != before.systemPID {
		t.Errorf("%s changed the system service MainPID from %d to %d", what, before.systemPID, after.systemPID)
	}
	if after.userPID != before.userPID {
		t.Errorf("%s changed the user service MainPID from %d to %d", what, before.userPID, after.userPID)
	}
}

func levelTestHiddenCommand(t *testing.T, account string, env, userEnv []string, before levelTestServiceState, wantExit int, args ...string) {
	t.Helper()
	command := "peers " + strings.Join(args, " ")
	res := levelTestPeers(t, account, env, args...)
	if res.ExitCode != wantExit {
		t.Errorf("%s as %s: exit %d, want %d\nstdout: %s\nstderr: %s",
			command, account, res.ExitCode, wantExit,
			strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}
	levelTestRequireServiceStateUnchanged(t, userEnv, before, command+" as "+account)
}

func levelTestCompletionCommand(t *testing.T, account string, env, userEnv []string, before levelTestServiceState, args ...string) {
	t.Helper()
	_ = levelTestPeers(t, account, env, args...)
	command := "peers " + strings.Join(args, " ")
	levelTestRequireServiceStateUnchanged(t, userEnv, before, command+" as "+account)
}

// levelTestPlantUserInstallation gives the account a runnable installation
// binary and a peer MCP registration that names it, so peers uninstall reaches
// its service step on a host whose user service is not installed, as it would
// with a real installation.
func levelTestPlantUserInstallation(t *testing.T) {
	t.Helper()

	copyCmd := syscontainer.Command(levelTestUserAccount, nil, "sh", "-c",
		"mkdir -p \"$HOME/.local/bin\" && cp "+levelTestBinary+" \"$HOME/.local/bin/peers\" && chmod 0755 \"$HOME/.local/bin/peers\"")
	if out, err := copyCmd.CombinedOutput(); err != nil {
		t.Fatalf("copying the binary for %s: %v\n%s", levelTestUserAccount, err, strings.TrimSpace(string(out)))
	}

	resetImageClaudeState(t)
	writeImageClaudeRegistration(t, "/home/peer/.local/bin/peers")
}

func levelTestStartUserManager(t *testing.T) {
	t.Helper()
	uid := syscontainer.AccountUID(t, levelTestUserAccount)
	uidText := strconv.FormatUint(uint64(uid), 10)
	runtime := "/run/user/" + uidText
	harness.Eventually(t, 10*time.Second, "the user manager bus "+runtime+"/bus", func() (bool, string) {
		if _, err := os.Stat(runtime + "/bus"); err != nil {
			return false, err.Error()
		}
		return true, ""
	})
}

func levelTestCleanup(t *testing.T) {
	// The last subtest may have removed the binary, so cleanup talks to systemd
	// directly and ignores every error.
	uid := strconv.FormatUint(uint64(syscontainer.AccountUID(t, levelTestUserAccount)), 10)
	userEnv := []string{
		"XDG_RUNTIME_DIR=/run/user/" + uid,
		"DBUS_SESSION_BUS_ADDRESS=unix:path=/run/user/" + uid + "/bus",
	}
	commands := []struct {
		account string
		env     []string
		args    []string
	}{
		{levelTestUserAccount, userEnv, []string{"systemctl", "--user", "stop", levelTestUnitName}},
		{levelTestUserAccount, userEnv, []string{"systemctl", "--user", "disable", levelTestUnitName}},
		{"root", nil, []string{"systemctl", "stop", levelTestUnitName}},
		{"root", nil, []string{"systemctl", "disable", levelTestUnitName}},
		{"root", nil, []string{"systemctl", "daemon-reload"}},
	}
	for _, command := range commands {
		_ = syscontainer.Command(command.account, command.env, command.args[0], command.args[1:]...).Run()
	}
	_ = os.Remove(levelTestUserUnit)
	_ = os.Remove(levelTestSystemUnit)
}

func levelTestUserEnv(t *testing.T) []string {
	t.Helper()
	uid := strconv.FormatUint(uint64(syscontainer.AccountUID(t, levelTestUserAccount)), 10)
	return []string{
		"XDG_RUNTIME_DIR=/run/user/" + uid,
		"DBUS_SESSION_BUS_ADDRESS=unix:path=/run/user/" + uid + "/bus",
	}
}

func levelTestUserSocket(t *testing.T) string {
	t.Helper()
	return fmt.Sprintf("/tmp/peers-%d/broker.sock", syscontainer.AccountUID(t, levelTestUserAccount))
}

func levelTestInstallSystem(t *testing.T) {
	t.Helper()
	levelTestRequire(t, levelTestBroker(t, "root", nil, "install"), "service install as root")
}

func levelTestInstallUser(t *testing.T, env []string) {
	t.Helper()
	levelTestRequire(t, levelTestBroker(t, levelTestUserAccount, env, "install"),
		"service install as "+levelTestUserAccount)
}

func levelTestSystemPID(t *testing.T) int {
	t.Helper()
	res := levelTestRun(t, "root", nil, "systemctl", "show", "--property", "MainPID", "--value", levelTestUnitName)
	if res.ExitCode != 0 {
		t.Fatalf("systemctl show MainPID: exit %d\nstderr: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	return levelTestParsePID(t, res.Stdout)
}

func levelTestUserPID(t *testing.T, env []string) int {
	t.Helper()
	res := levelTestRun(t, levelTestUserAccount, env, "systemctl", "--user", "show", "--property", "MainPID", "--value", levelTestUnitName)
	if res.ExitCode != 0 {
		t.Fatalf("systemctl --user show MainPID: exit %d\nstderr: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	return levelTestParsePID(t, res.Stdout)
}

func levelTestParsePID(t *testing.T, text string) int {
	t.Helper()
	pid, err := strconv.Atoi(strings.TrimSpace(text))
	if err != nil {
		t.Fatalf("MainPID %q is not a number: %v", strings.TrimSpace(text), err)
	}
	return pid
}

// levelTestProcessUID reads a process's real user id from /proc.
func levelTestProcessUID(t *testing.T, pid int) uint32 {
	t.Helper()
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		t.Fatalf("reading the status of pid %d: %v", pid, err)
	}
	for _, line := range strings.Split(string(data), "\n") {
		value, ok := strings.CutPrefix(line, "Uid:")
		if !ok {
			continue
		}
		fields := strings.Fields(value)
		if len(fields) == 0 {
			break
		}
		uid, err := strconv.ParseUint(fields[0], 10, 32)
		if err != nil {
			t.Fatalf("parsing the uid of pid %d: %v", pid, err)
		}
		return uint32(uid)
	}
	t.Fatalf("pid %d has no Uid line", pid)
	return 0
}

func levelTestWriteAs(t *testing.T, account, path, content string, mode, dirMode os.FileMode) {
	t.Helper()
	cmd := syscontainer.Command(account, nil, "sh", "-c",
		fmt.Sprintf("mkdir -p %q && chmod %o %q && cat > %q && chmod %o %q",
			dirOf(path), dirMode.Perm(), dirOf(path), path, mode.Perm(), path))
	cmd.Stdin = strings.NewReader(content)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("writing %s as %s: %v\n%s", path, account, err, strings.TrimSpace(string(out)))
	}
}

func dirOf(path string) string {
	if i := strings.LastIndexByte(path, '/'); i > 0 {
		return path[:i]
	}
	return "."
}

func levelTestRead(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	return string(data)
}

func levelTestWaitFor(t *testing.T, what, path string) {
	t.Helper()
	syscontainer.WaitFor(t, what+" "+path, func() bool {
		_, err := os.Stat(path)
		return err == nil
	})
}

func levelTestRequire(t *testing.T, res syscontainer.Result, what string) {
	t.Helper()
	if res.ExitCode != 0 {
		t.Fatalf("%s: exit %d\nstdout: %s\nstderr: %s",
			what, res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}
}

func levelTestPeers(t *testing.T, account string, env []string, args ...string) syscontainer.Result {
	t.Helper()
	return levelTestRun(t, account, env, levelTestBinary, args...)
}

// levelTestBroker runs a peers-broker command as account, with the same bound
// as levelTestPeers.
func levelTestBroker(t *testing.T, account string, env []string, args ...string) syscontainer.Result {
	t.Helper()
	cmd := syscontainer.CommandProgram(account, env, levelTestBinary, brokerProgram, args...)
	var stdout, stderr strings.Builder
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("running peers-broker %s as %s: %v", strings.Join(args, " "), account, err)
	}

	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()

	var err error
	select {
	case err = <-done:
	case <-time.After(levelTestCommandBound):
		_ = cmd.Process.Kill()
		if waitErr := <-done; waitErr == nil {
			t.Fatalf("peers-broker %s as %s exited as it exceeded %s", strings.Join(args, " "), account, levelTestCommandBound)
		}
		t.Fatalf("peers-broker %s as %s did not exit within %s", strings.Join(args, " "), account, levelTestCommandBound)
	}

	result := syscontainer.Result{Stdout: stdout.String(), Stderr: stderr.String()}
	if err == nil {
		return result
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("running peers-broker %s as %s: %v", strings.Join(args, " "), account, err)
	}
	result.ExitCode = exitErr.ExitCode()
	return result
}

// levelTestSetConfig sets one configuration key through peers-broker and
// requires the change the terminal reports.
func levelTestSetConfig(t *testing.T, account string, env []string, key, value string) {
	t.Helper()
	res := levelTestBroker(t, account, env, "config", "set", key, value)
	levelTestRequire(t, res, "config set "+key+" as "+account)
	if !strings.Contains(res.Stdout, "Changed "+key+" on the ") {
		t.Fatalf("config set %s as %s printed %q, want it to state the change", key, account, res.Stdout)
	}
}

// levelTestRequireConfigValue requires peers-broker config get to give want.
func levelTestRequireConfigValue(t *testing.T, account string, env []string, key, want string) {
	t.Helper()
	res := levelTestBroker(t, account, env, "config", "get", key)
	levelTestRequire(t, res, "config get "+key+" as "+account)
	got := ""
	for _, line := range strings.Split(res.Stdout, "\n") {
		if value, ok := strings.CutPrefix(line, key+" = "); ok {
			got = value
			break
		}
	}
	if got != want {
		t.Fatalf("config get %s as %s = %q, want %q\nstdout: %s", key, account, got, want, res.Stdout)
	}
}

// levelTestPairingKey creates a one-time pairing key on the selected Broker and
// returns it.
func levelTestPairingKey(t *testing.T, account string, env []string) string {
	t.Helper()
	res := levelTestPeers(t, account, env, "key", "create")
	levelTestRequire(t, res, "key create as "+account)
	for _, line := range strings.Split(res.Stdout, "\n") {
		if key := strings.TrimSpace(strings.TrimPrefix(line, "Key: ")); key != line && key != "" {
			return key
		}
	}
	t.Fatalf("key create as %s printed no key:\n%s", account, res.Stdout)
	return ""
}

// levelTestBrokerEntry is the part of a `peers broker list --json` entry these
// checks read.
type levelTestBrokerEntry struct {
	Alias        string `json:"alias"`
	Reachability string `json:"reachability"`
}

// levelTestBrokerList returns the peers `peers broker list --json` reports for
// the Broker the account selects.
func levelTestBrokerList(t *testing.T, account string, env []string) []levelTestBrokerEntry {
	t.Helper()
	res := levelTestPeers(t, account, env, "broker", "list", "--json")
	levelTestRequire(t, res, "broker list --json as "+account)
	var doc struct {
		Brokers []levelTestBrokerEntry `json:"brokers"`
	}
	if err := json.Unmarshal([]byte(res.Stdout), &doc); err != nil {
		t.Fatalf("decoding broker list --json as %s: %v\n%s", account, err, res.Stdout)
	}
	return doc.Brokers
}

// levelTestRequireBrokerList requires the listed peers to carry exactly the
// wanted aliases, in any order.
func levelTestRequireBrokerList(t *testing.T, account string, env, want []string) {
	t.Helper()
	got := levelTestBrokerList(t, account, env)
	seen := make(map[string]bool, len(got))
	for _, entry := range got {
		seen[entry.Alias] = true
	}
	if len(got) != len(want) {
		t.Fatalf("broker list --json as %s lists %d peers, want %d: %v", account, len(got), len(want), got)
	}
	for _, alias := range want {
		if !seen[alias] {
			t.Fatalf("broker list --json as %s does not list %s: %v", account, alias, got)
		}
	}
}

// levelTestWaitPeerState waits until the account's Broker lists alias in the
// reachability state want.
func levelTestWaitPeerState(t *testing.T, account string, env []string, alias, want string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "peer "+alias+" to be "+want+" for "+account, func() (bool, string) {
		for _, entry := range levelTestBrokerList(t, account, env) {
			if entry.Alias == alias {
				return entry.Reachability == want, "reachability is " + entry.Reachability
			}
		}
		return false, "the peer is not listed"
	})
}

// levelTestRequireKeyAddresses requires key create to advertise only want and
// none of the addresses at the other level.
func levelTestRequireKeyAddresses(t *testing.T, account string, env []string, want string, unwanted ...string) {
	t.Helper()
	res := levelTestPeers(t, account, env, "key", "create")
	levelTestRequire(t, res, "key create as "+account)
	if !strings.Contains(res.Stdout, want) {
		t.Fatalf("key create as %s does not advertise %s:\n%s", account, want, res.Stdout)
	}
	for _, address := range unwanted {
		if strings.Contains(res.Stdout, address) {
			t.Fatalf("key create as %s advertises %s, which belongs to the other level:\n%s", account, address, res.Stdout)
		}
	}
}

// levelTestRun runs a command as account and returns its output; a command
// still running after levelTestCommandBound fails the test instead of hanging.
func levelTestRun(t *testing.T, account string, env []string, name string, args ...string) syscontainer.Result {
	t.Helper()
	cmd := syscontainer.Command(account, env, name, args...)
	var stdout, stderr strings.Builder
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("running %s as %s: %v", name, account, err)
	}

	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()

	var err error
	select {
	case err = <-done:
	case <-time.After(levelTestCommandBound):
		_ = cmd.Process.Kill()
		if waitErr := <-done; waitErr == nil {
			t.Fatalf("%s as %s exited as it exceeded %s", strings.Join(args, " "), account, levelTestCommandBound)
		}
		t.Fatalf("%s as %s did not exit within %s", strings.Join(args, " "), account, levelTestCommandBound)
	}

	result := syscontainer.Result{Stdout: stdout.String(), Stderr: stderr.String()}
	if err == nil {
		return result
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("running %s as %s: %v", name, account, err)
	}
	result.ExitCode = exitErr.ExitCode()
	return result
}
