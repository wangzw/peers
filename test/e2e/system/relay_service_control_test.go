//go:build e2e

package e2e

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

const (
	relayControlUserAccount  = "peer"
	relayControlSystemListen = "127.0.0.1:17449"
	relayControlUserListen   = "127.0.0.1:17448"

	// relayControlUserRelayListen keeps a user-level relay off the default
	// 17444 that a system-level relay on the same host binds.
	relayControlUserRelayListen = "127.0.0.1:17445"

	// relayControlSettle is how long a check watches for the Broker to write no
	// audit record after the relay's configuration changed.
	relayControlSettle = 3 * time.Second
)

// TestRelayServiceControl checks that the service control commands with --relay
// act on the system-level relay service while the Broker service keeps running.
func TestRelayServiceControl(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-088"))
		return
	}

	writeSystemListenConfig(t, relayControlSystemListen)
	mustRun(t, "root", nil, releaseBroker, "install")
	waitForSocket(t, systemSocket)
	relayControlInstallRelay(t, "root", "", releaseBinary)
	version := relayControlPeersVersion(t, releaseBinary)
	waitRelayRunning(t, "root", version)

	brokerPID := relayControlBrokerMainPID(t, "root")
	brokerUnit := readFile(t, relayControlBrokerUnitPath(t, "root"))
	requireBrokerUnchanged := func(t *testing.T) {
		t.Helper()
		if got := relayControlBrokerMainPID(t, "root"); got != brokerPID {
			t.Errorf("the Broker service MainPID = %d, want the unchanged %d", got, brokerPID)
		}
		if got := readFile(t, relayControlBrokerUnitPath(t, "root")); got != brokerUnit {
			t.Errorf("the Broker service unit changed:\n%s", got)
		}
	}

	t.Run("REQ-broker-config-113", func(t *testing.T) {
		pid, running := relayMainPID(t, "root")
		if !running || pid == 0 {
			t.Fatalf("the service manager reports the relay MainPID as %d (running %v)", pid, running)
		}
		res := relayControlRelayStatus(t, "root")
		if res.ExitCode != 0 {
			t.Fatalf("peers-relay status: exit %d\nstdout: %s\nstderr: %s",
				res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		for _, want := range []string{
			"Relay service, system level",
			fmt.Sprintf("running (pid %d)", pid),
			"peers " + version,
		} {
			if !strings.Contains(res.Stdout, want) {
				t.Errorf("status stdout = %q, want it to contain %q", strings.TrimSpace(res.Stdout), want)
			}
		}

		stopped := runWithEnv(t, "root", nil, releaseRelay, "stop")
		relayControlRequireLine(t, stopped, "The system-level relay service has stopped.\n")
		relayControlRequireRelayStoppedNow(t, "root")
		res = relayControlRelayStatus(t, "root")
		if res.ExitCode != 1 {
			t.Errorf("status after the stop: exit %d, want 1\nstdout: %s\nstderr: %s",
				res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		if want := "not running; start it with sudo peers-relay start"; !strings.Contains(res.Stdout, want) {
			t.Errorf("status stdout = %q, want it to contain %q", strings.TrimSpace(res.Stdout), want)
		}

		started := runWithEnv(t, "root", nil, releaseRelay, "start")
		relayControlRequireLine(t, started, "The system-level relay service has started.\n")
		relayControlRequireRelayRunningNow(t, "root", 0)
		requireBrokerUnchanged(t)
	})

	t.Run("REQ-broker-config-081", func(t *testing.T) {
		relayUnitBefore := readFile(t, relayFilesFor(t, "root").Unit)
		beforePID, running := relayMainPID(t, "root")
		if !running || beforePID == 0 {
			t.Fatalf("the relay service is not running at the start of the sequence")
		}

		stopped := runWithEnv(t, "root", nil, releaseRelay, "stop")
		relayControlRequireLine(t, stopped, "The system-level relay service has stopped.\n")
		relayControlRequireRelayStoppedNow(t, "root")
		requireBrokerUnchanged(t)
		if got := readFile(t, relayFilesFor(t, "root").Unit); got != relayUnitBefore {
			t.Errorf("stopping the relay changed its unit:\n%s", got)
		}

		started := runWithEnv(t, "root", nil, releaseRelay, "start")
		relayControlRequireLine(t, started, "The system-level relay service has started.\n")
		startedPID := relayControlRequireRelayRunningNow(t, "root", 0)
		requireBrokerUnchanged(t)

		restarted := runWithEnv(t, "root", nil, releaseRelay, "restart")
		relayControlRequireLine(t, restarted, "The system-level relay service has restarted.\n")
		newPID := relayControlRequireRelayRunningNow(t, "root", startedPID)
		requireBrokerUnchanged(t)

		res := relayControlRelayStatus(t, "root")
		if res.ExitCode != 0 {
			t.Errorf("status after the restart: exit %d\nstdout: %s\nstderr: %s",
				res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		if !strings.Contains(res.Stdout, "Relay service, system level") {
			t.Errorf("status stdout = %q, want it to name the system-level relay service", strings.TrimSpace(res.Stdout))
		}
		if !strings.Contains(res.Stdout, fmt.Sprintf("running (pid %d)", newPID)) && !strings.Contains(res.Stdout, "starting") {
			t.Errorf("status stdout = %q, want the running pid %d or the starting state", strings.TrimSpace(res.Stdout), newPID)
		}
		if got := readFile(t, relayFilesFor(t, "root").Unit); got != relayUnitBefore {
			t.Errorf("restarting the relay changed its unit:\n%s", got)
		}

		removed := runWithEnv(t, "root", nil, releaseRelay, "remove")
		relayControlRequireLine(t, removed, "Removed the system-level relay service (peers-relay.service).\n")
		relayControlWaitUnitGone(t, "root", relayUnitName)
		if pid, running := relayMainPID(t, "root"); running || pid != 0 {
			t.Errorf("the relay MainPID = %d (running %v) after the removal, want 0", pid, running)
		}
		requireBrokerUnchanged(t)
	})

	// The previous subtest removed the relay service; install it again so both
	// services run before the Broker is controlled.
	t.Run("REQ-broker-config-082", func(t *testing.T) {
		relayControlInstallRelay(t, "root", "", releaseBinary)
		waitRelayRunning(t, "root", version)

		relayPID, running := relayMainPID(t, "root")
		if !running || relayPID == 0 {
			t.Fatalf("the relay service is not running before the Broker is controlled")
		}
		relayUnit := readFile(t, relayFilesFor(t, "root").Unit)
		requireRelayUnchanged := func(t *testing.T) {
			t.Helper()
			if pid, running := relayMainPID(t, "root"); !running || pid != relayPID {
				t.Errorf("the relay service MainPID = %d (running %v), want the unchanged %d", pid, running, relayPID)
			}
			if got := readFile(t, relayFilesFor(t, "root").Unit); got != relayUnit {
				t.Errorf("the relay service unit changed:\n%s", got)
			}
		}

		for _, step := range []struct {
			name string
			args []string
		}{
			{"stop", []string{"stop"}},
			{"start", []string{"start"}},
			{"restart", []string{"restart"}},
			{"remove", []string{"remove"}},
		} {
			res := runWithEnv(t, "root", nil, releaseBroker, step.args...)
			if res.ExitCode != 0 {
				t.Fatalf("service %s of the Broker: exit %d\nstdout: %s\nstderr: %s",
					step.name, res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
			}
			requireRelayUnchanged(t)
		}
	})
}

// TestRelayServiceAlone checks that a host with only the relay service installed
// runs it, accepts a Broker's registration and reports that no Broker service is
// installed.
func TestRelayServiceAlone(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-088"))
		return
	}

	relayControlInstallRelay(t, "root", "", releaseBinary)
	version := relayControlPeersVersion(t, releaseBinary)
	waitRelayRunning(t, "root", version)

	key := issueRelayKey(t, "root", "alone-broker")
	startRegisteringBroker(t, relayControlUserAccount, relayControlUserListen, relayEntry{
		Name:            "alone",
		Address:         "127.0.0.1:17444",
		APIKey:          key,
		TrustSelfSigned: true,
	})
	waitRelayState(t, relayControlUserAccount, "alone", "registered", "")

	t.Run("REQ-broker-config-082", func(t *testing.T) {
		res := runWithEnv(t, "root", nil, releaseBroker, "status")
		if res.ExitCode != 1 {
			t.Fatalf("peers-broker status with only the relay service: exit %d, want 1\nstdout: %s\nstderr: %s",
				res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		want := "No Broker service is installed at the system level"
		if !strings.Contains(res.Stdout, want) {
			t.Errorf("status stdout = %q, want it to contain %q", strings.TrimSpace(res.Stdout), want)
		}
	})
}

// TestRelayServiceBothLevels checks that each --relay command acts only on the
// relay service of the caller's level and that a user-level command falls back
// to the sudo hint when only a system-level relay is installed.
func TestRelayServiceBothLevels(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-088"))
		return
	}
	relayControlStartUserManager(t)

	writeSystemListenConfig(t, relayControlSystemListen)
	mustRun(t, "root", nil, releaseBroker, "install")
	waitForSocket(t, systemSocket)
	relayControlInstallRelay(t, "root", "", releaseBinary)
	version := relayControlPeersVersion(t, releaseBinary)
	waitRelayRunning(t, "root", version)

	systemRelayPID, _ := relayMainPID(t, "root")
	systemRelayUnit := readFile(t, relayFilesFor(t, "root").Unit)
	systemBrokerPID := relayControlBrokerMainPID(t, "root")

	requireSystemRelayUnchanged := func(t *testing.T) {
		t.Helper()
		if pid, _ := relayMainPID(t, "root"); pid != systemRelayPID {
			t.Errorf("the system-level relay MainPID = %d, want the unchanged %d", pid, systemRelayPID)
		}
		if got := readFile(t, relayFilesFor(t, "root").Unit); got != systemRelayUnit {
			t.Errorf("the system-level relay unit changed:\n%s", got)
		}
		if got := relayControlBrokerMainPID(t, "root"); got != systemBrokerPID {
			t.Errorf("the system Broker service MainPID = %d, want the unchanged %d", got, systemBrokerPID)
		}
	}

	t.Run("REQ-broker-config-101", func(t *testing.T) {
		for _, command := range []string{"start", "stop", "restart", "remove"} {
			res := runWithEnv(t, relayControlUserAccount, relayUserEnv(t, relayControlUserAccount),
				releaseRelay, command)
			if res.ExitCode != 1 {
				t.Errorf("service %s as %s: exit %d, want 1\nstdout: %s\nstderr: %s",
					command, relayControlUserAccount, res.ExitCode,
					strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
				continue
			}
			want := "no relay service is installed at the user level, but one is installed at the system level; " +
				"run it with sudo: sudo peers-relay " + command
			if !strings.Contains(res.Stderr, want) {
				t.Errorf("service %s --relay stderr = %q, want it to contain %q",
					command, strings.TrimSpace(res.Stderr), want)
			}
			if strings.Contains(res.Stdout+res.Stderr, "--system") {
				t.Errorf("service %s --relay names --system:\nstdout: %s\nstderr: %s",
					command, res.Stdout, res.Stderr)
			}
		}
		requireSystemRelayUnchanged(t)
	})

	writeAccountFile(t, relayControlUserAccount, brokerConfigFile(t, relayControlUserAccount),
		fmt.Sprintf("broker:\n  listen: %q\n", relayControlUserListen))
	mustRun(t, relayControlUserAccount, relayUserEnv(t, relayControlUserAccount),
		releaseBroker, "install")
	waitForSocket(t, syscontainer.UserSocketPath(t, relayControlUserAccount))
	relayControlInstallRelay(t, relayControlUserAccount, relayControlUserRelayListen, releaseBinary)
	waitRelayRunning(t, relayControlUserAccount, version)

	userRelayUnit := readFile(t, relayFilesFor(t, relayControlUserAccount).Unit)
	userBrokerPID := relayControlBrokerMainPID(t, relayControlUserAccount)

	t.Run("REQ-broker-config-088", func(t *testing.T) {
		userEnv := relayUserEnv(t, relayControlUserAccount)

		// The ordinary account's commands act on its user-level relay and leave
		// the system-level relay alone.
		stopped := runWithEnv(t, relayControlUserAccount, userEnv, releaseRelay, "stop")
		relayControlRequireLine(t, stopped, "The user-level relay service has stopped.\n")
		relayControlRequireRelayStoppedNow(t, relayControlUserAccount)
		requireSystemRelayUnchanged(t)

		started := runWithEnv(t, relayControlUserAccount, userEnv, releaseRelay, "start")
		relayControlRequireLine(t, started, "The user-level relay service has started.\n")
		userStartedPID := relayControlRequireRelayRunningNow(t, relayControlUserAccount, 0)
		requireSystemRelayUnchanged(t)

		restarted := runWithEnv(t, relayControlUserAccount, userEnv, releaseRelay, "restart")
		relayControlRequireLine(t, restarted, "The user-level relay service has restarted.\n")
		relayControlRequireRelayRunningNow(t, relayControlUserAccount, userStartedPID)
		requireSystemRelayUnchanged(t)

		res := relayControlRelayStatus(t, relayControlUserAccount)
		if res.ExitCode != 0 {
			t.Errorf("status as %s: exit %d\nstdout: %s\nstderr: %s",
				relayControlUserAccount, res.ExitCode,
				strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		if want := "Relay service, user level"; !strings.Contains(res.Stdout, want) {
			t.Errorf("status stdout = %q, want it to contain %q", strings.TrimSpace(res.Stdout), want)
		}
		if got := readFile(t, relayFilesFor(t, relayControlUserAccount).Unit); got != userRelayUnit {
			t.Errorf("the user-level relay unit changed while controlling it:\n%s", got)
		}

		// While the user-level relay runs, root's commands through sudo act on
		// the system-level relay and must leave the user-level relay's main
		// process, its unit and its Broker unchanged.
		userRelayPID, running := relayMainPID(t, relayControlUserAccount)
		if !running || userRelayPID == 0 {
			t.Fatalf("the user-level relay is not running before root controls the system-level relay")
		}
		requireUserRelayUnchanged := func(t *testing.T) {
			t.Helper()
			if pid, running := relayMainPID(t, relayControlUserAccount); !running || pid != userRelayPID {
				t.Errorf("the user-level relay MainPID = %d (running %v), want the unchanged %d", pid, running, userRelayPID)
			}
			if got := readFile(t, relayFilesFor(t, relayControlUserAccount).Unit); got != userRelayUnit {
				t.Errorf("the user-level relay unit changed while root controlled the system-level relay:\n%s", got)
			}
			if got := relayControlBrokerMainPID(t, relayControlUserAccount); got != userBrokerPID {
				t.Errorf("the user Broker service MainPID = %d, want the unchanged %d", got, userBrokerPID)
			}
		}
		systemCommand := func(args ...string) syscontainer.Result {
			return runWithEnv(t, "root", syscontainer.SudoEnv(t, relayControlUserAccount), releaseRelay, args...)
		}

		systemStopped := systemCommand("stop")
		relayControlRequireLine(t, systemStopped, "The system-level relay service has stopped.\n")
		relayControlRequireRelayStoppedNow(t, "root")
		requireUserRelayUnchanged(t)

		systemStarted := systemCommand("start")
		relayControlRequireLine(t, systemStarted, "The system-level relay service has started.\n")
		systemStartedPID := relayControlRequireRelayRunningNow(t, "root", 0)
		requireUserRelayUnchanged(t)

		systemRestarted := systemCommand("restart")
		relayControlRequireLine(t, systemRestarted, "The system-level relay service has restarted.\n")
		relayControlRequireRelayRunningNow(t, "root", systemStartedPID)
		requireUserRelayUnchanged(t)

		systemStatus := systemCommand("status")
		if systemStatus.ExitCode != 0 {
			t.Errorf("status as root through sudo: exit %d\nstdout: %s\nstderr: %s",
				systemStatus.ExitCode, strings.TrimSpace(systemStatus.Stdout), strings.TrimSpace(systemStatus.Stderr))
		}
		if want := "Relay service, system level"; !strings.Contains(systemStatus.Stdout, want) {
			t.Errorf("status stdout = %q, want it to contain %q", strings.TrimSpace(systemStatus.Stdout), want)
		}
		requireUserRelayUnchanged(t)

		// Finally remove each service separately. Root's sudo remove acts on the
		// system-level relay while the user-level relay still runs, and must
		// leave that relay's main process, unit and Broker unchanged; removing
		// the user-level relay afterwards leaves the user Broker untouched.
		systemRemoved := systemCommand("remove")
		relayControlRequireLine(t, systemRemoved, "Removed the system-level relay service (peers-relay.service).\n")
		relayControlWaitUnitGone(t, "root", relayUnitName)
		requireUserRelayUnchanged(t)

		userRemoved := runWithEnv(t, relayControlUserAccount, userEnv, releaseRelay, "remove")
		relayControlRequireLine(t, userRemoved, "Removed the user-level relay service (peers-relay.service).\n")
		relayControlWaitUnitGone(t, relayControlUserAccount, relayUnitName)
		relayControlRequireUnitGone(t, "root", relayUnitName)
		if got := relayControlBrokerMainPID(t, relayControlUserAccount); got != userBrokerPID {
			t.Errorf("the user Broker service MainPID = %d, want the unchanged %d", got, userBrokerPID)
		}
	})
}

// TestRelayServiceStatus checks the relay service's status output: its kind and
// level, the absence of the Broker's tables and names, and the version and
// update line under a version check.
func TestRelayServiceStatus(t *testing.T) {
	if !syscontainer.InContainer() {
		updateStageAssets(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-088"))
		return
	}
	relayControlStartUserManager(t)

	relayControlInstallRelay(t, "root", "", releaseBinary)
	version := relayControlPeersVersion(t, releaseBinary)
	waitRelayRunning(t, "root", version)
	relayControlInstallRelay(t, relayControlUserAccount, relayControlUserRelayListen, releaseBinary)
	waitRelayRunning(t, relayControlUserAccount, version)

	key := issueRelayKey(t, "root", "status-broker")
	writeAccountFile(t, relayControlUserAccount, brokerConfigFile(t, relayControlUserAccount),
		fmt.Sprintf("broker:\n  listen: %q\n", relayControlUserListen))
	setBrokerRelayEntries(t, relayControlUserAccount, relayEntry{
		Name:            "office",
		Address:         "127.0.0.1:17444",
		APIKey:          key,
		TrustSelfSigned: true,
	})
	mustRun(t, relayControlUserAccount, relayUserEnv(t, relayControlUserAccount),
		releaseBroker, "install")
	waitForSocket(t, syscontainer.UserSocketPath(t, relayControlUserAccount))
	waitRelayState(t, relayControlUserAccount, "office", "registered", "")

	agent := syscontainer.NewSession(t, relayControlUserAccount, "relay-status-agent")
	relayControlWaitAgent(t, relayControlUserAccount, "relay-status-agent")

	t.Run("REQ-broker-config-108", func(t *testing.T) {
		user := relayControlRelayStatus(t, relayControlUserAccount)
		if user.ExitCode != 0 {
			t.Fatalf("peers-relay status as %s: exit %d\nstdout: %s\nstderr: %s",
				relayControlUserAccount, user.ExitCode, strings.TrimSpace(user.Stdout), strings.TrimSpace(user.Stderr))
		}
		if want := "Relay service, user level"; !strings.Contains(user.Stdout, want) {
			t.Errorf("user status stdout = %q, want it to contain %q", strings.TrimSpace(user.Stdout), want)
		}
		system := relayControlRelayStatus(t, "root")
		if system.ExitCode != 0 {
			t.Fatalf("peers-relay status as root: exit %d\nstdout: %s\nstderr: %s",
				system.ExitCode, strings.TrimSpace(system.Stdout), strings.TrimSpace(system.Stderr))
		}
		if want := "Relay service, system level"; !strings.Contains(system.Stdout, want) {
			t.Errorf("system status stdout = %q, want it to contain %q", strings.TrimSpace(system.Stdout), want)
		}
	})

	t.Run("REQ-broker-config-114", func(t *testing.T) {
		broker := relayControlBrokerStatus(t, relayControlUserAccount)
		if broker.ExitCode != 0 {
			t.Fatalf("peers-broker status as %s: exit %d\nstdout: %s\nstderr: %s",
				relayControlUserAccount, broker.ExitCode, strings.TrimSpace(broker.Stdout), strings.TrimSpace(broker.Stderr))
		}
		for _, want := range []string{"Agents (", "relay-status-agent@", "Relays (", "office"} {
			if !strings.Contains(broker.Stdout, want) {
				t.Errorf("the Broker status does not name %q:\n%s", want, broker.Stdout)
			}
		}

		relay := relayControlRelayStatus(t, relayControlUserAccount)
		if relay.ExitCode != 0 {
			t.Fatalf("peers-relay status as %s: exit %d\nstdout: %s\nstderr: %s",
				relayControlUserAccount, relay.ExitCode, strings.TrimSpace(relay.Stdout), strings.TrimSpace(relay.Stderr))
		}
		for _, unwanted := range []string{"Agents (", "Relays (", "relay-status-agent", "office"} {
			if strings.Contains(relay.Stdout, unwanted) {
				t.Errorf("the relay status names %q:\n%s", unwanted, relay.Stdout)
			}
		}
	})

	if err := agent.MCP.Close(); err != nil {
		t.Logf("closing the agent session: %v", err)
	}
	staged, fake := relayControlPrepareVersionCheck(t)

	t.Run("REQ-update-019", func(t *testing.T) {
		current := relayControlPeersVersion(t, staged)
		fake.SetRelease(harness.NewRelease(t, updateOldVersion, "linux", runtime.GOARCH, staged))
		relayControlRestartRelayForCheck(t, relayControlUserAccount, staged, current, fake)
		for _, res := range []syscontainer.Result{
			relayControlBrokerStatus(t, relayControlUserAccount),
			relayControlRelayStatus(t, relayControlUserAccount),
		} {
			if res.ExitCode != 0 {
				t.Fatalf("peers-broker or peers-relay status: exit %d\nstdout: %s\nstderr: %s",
					res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
			}
			relayControlRequireVersionLine(t, res, current)
		}

		fake.SetRelease(harness.NewRelease(t, updateNewVersion, "linux", runtime.GOARCH, staged))
		relayControlRestartRelayForCheck(t, relayControlUserAccount, staged, current, fake)
		// Wait for the check result to appear before reading the version line:
		// only once the record names an available version does a version line
		// that reported it instead of the running version differ.
		updateLine := "Update: " + updateNewVersion + " available (running " + current + "); run peers update"
		harness.Eventually(t, updateCheckArrivalBound, "the relay status to report the newer release", func() (bool, string) {
			res := relayControlRelayStatus(t, relayControlUserAccount)
			return strings.Contains(res.Stdout, updateLine), res.Stdout
		})
		for _, res := range []syscontainer.Result{
			relayControlBrokerStatus(t, relayControlUserAccount),
			relayControlRelayStatus(t, relayControlUserAccount),
		} {
			relayControlRequireVersionLine(t, res, current)
		}
	})

	t.Run("REQ-update-013", func(t *testing.T) {
		fake.SetRelease(harness.NewRelease(t, updateNewVersion, "linux", runtime.GOARCH, staged))
		relayControlRestartRelayForCheck(t, relayControlUserAccount, staged, updateOldVersion, fake)
		updateLine := "Update: " + updateNewVersion + " available (running " + updateOldVersion + "); run peers update"
		harness.Eventually(t, updateCheckArrivalBound, "the relay status to report the newer release", func() (bool, string) {
			res := relayControlRelayStatus(t, relayControlUserAccount)
			return strings.Contains(res.Stdout, updateLine), res.Stdout
		})
		res := relayControlRelayStatus(t, relayControlUserAccount)
		if res.ExitCode != 0 {
			t.Fatalf("peers-relay status with a newer release: exit %d\nstdout: %s\nstderr: %s",
				res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		for _, want := range []string{updateNewVersion, updateOldVersion, updateLine} {
			if !strings.Contains(res.Stdout, want) {
				t.Errorf("status stdout = %q, want it to contain %q", strings.TrimSpace(res.Stdout), want)
			}
		}

		// Point the release server at the running version and restart. Wait
		// until the relay's check has both reached the server and been written
		// to the status record (its updated_at lies after the request arrived),
		// so a check that has not run yet cannot pass for "no newer release".
		fake.SetRelease(harness.NewRelease(t, updateOldVersion, "linux", runtime.GOARCH, staged))
		fake.ResetRequests()
		mustRunProgram(t, relayControlUserAccount, relayUserEnv(t, relayControlUserAccount),
			staged, relayProgram, "restart")
		waitRelayRunning(t, relayControlUserAccount, updateOldVersion)
		var seen time.Time
		harness.Eventually(t, updateCheckArrivalBound, "the relay's version check", func() (bool, string) {
			if fake.Requests() > 0 {
				if seen.IsZero() {
					seen = time.Now()
				}
				return true, ""
			}
			return false, "no request reached the relay's release server"
		})
		harness.Eventually(t, updateCheckArrivalBound, "the relay status record to be written after the check",
			func() (bool, string) {
				status, ok := readRelayStatus(t, relayControlUserAccount)
				if !ok {
					return false, "no status record"
				}
				return status.UpdatedAt.After(seen), fmt.Sprintf("updated_at %s, want after %s", status.UpdatedAt, seen)
			})
		harness.Consistently(t, relayControlSettle, "the relay status to keep no update hint", func() (bool, string) {
			res := relayControlRelayStatus(t, relayControlUserAccount)
			if res.ExitCode != 0 {
				return false, fmt.Sprintf("exit %d: %s", res.ExitCode, strings.TrimSpace(res.Stdout))
			}
			if strings.Contains(res.Stdout, "Update:") {
				return false, res.Stdout
			}
			return true, ""
		})
	})
}

// TestRelayServiceStatusUsersWatchFailed checks that a user-level relay service
// whose users file watch fails prints the Warnings block and its reason.
func TestRelayServiceStatusUsersWatchFailed(t *testing.T) {
	if !syscontainer.InContainer() {
		updateStageAssets(t)
		syscontainer.Run(t, syscontainer.Systemd)
		return
	}
	relayControlStartUserManager(t)
	relayControlInstallRelay(t, relayControlUserAccount, relayControlUserRelayListen, releaseBinary)
	// The drop-in is written as the account itself; writeRelayUnitEnv has no
	// root branch, so this test needs no root run.
	env := relayUserEnv(t, relayControlUserAccount)
	writeRelayUnitEnv(t, relayControlUserAccount, "PEERS_TEST_RELAY_USERS_WATCH=fail")
	mustRun(t, relayControlUserAccount, env, "systemctl", "--user", "daemon-reload")
	mustRun(t, relayControlUserAccount, env, releaseRelay, "restart")

	harness.Eventually(t, relayReadyBound, "the failed users watch to show in peers-relay status", func() (bool, string) {
		res := relayControlRelayStatus(t, relayControlUserAccount)
		if res.ExitCode != 0 {
			return false, fmt.Sprintf("exit %d: %s", res.ExitCode, res.Stderr)
		}
		ok := strings.Contains(res.Stdout, "Warnings:") &&
			strings.Contains(res.Stdout, "watching the users and keys file has failed since ") &&
			strings.Contains(res.Stdout, "injected by PEERS_TEST_RELAY_USERS_WATCH")
		return ok, res.Stdout
	})
}

// relayApartInfoFile carries the relay address and key from role A to role B;
// relayApartAliasChangedFile tells role B the alias changed; and
// relayApartRegisteredFile tells role A that role B's Broker registered.
const (
	relayApartInfoFile         = "relay-apart-info"
	relayApartAliasChangedFile = "relay-apart-alias-changed"
	relayApartRegisteredFile   = "relay-apart-registered"
	relayApartRelayAddress     = "127.0.0.1:17444"
)

// TestRelayServiceConfigurationApart checks that changing one peers service's
// configuration leaves the other service's configuration, running process and
// relay registration as they were. It runs as peer on role A, which owns the
// relay and its Broker, and as other on role B, which runs the registering
// Broker.
func TestRelayServiceConfigurationApart(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.RunAccountPair(t, syscontainer.Systemd, e2ePairOptions,
			syscontainer.RoleOptions(syscontainer.RoleA, syscontainer.AsUser("peer")),
			syscontainer.RoleOptions(syscontainer.RoleB, syscontainer.AsUser("other")))
		return
	}
	switch syscontainer.PairRole() {
	case syscontainer.RoleA:
		relayApartHostA(t)
	case syscontainer.RoleB:
		relayApartHostB(t)
	default:
		t.Fatalf("the pair test runs in a pair container as role A or B")
	}
}

func relayApartHostA(t *testing.T) {
	defer syscontainer.PairGuard(t)()

	relayControlStartUserManager(t)
	relayControlInstallRelay(t, relayControlUserAccount, "", releaseBinary)
	version := relayControlPeersVersion(t, releaseBinary)
	waitRelayRunning(t, relayControlUserAccount, version)
	key := issueRelayKey(t, relayControlUserAccount, "apart-broker")
	syscontainer.PairWrite(t, relayApartInfoFile, []byte(relayApartRelayAddress+"\n"+key+"\n"))

	writeAccountFile(t, relayControlUserAccount, brokerConfigFile(t, relayControlUserAccount),
		fmt.Sprintf("broker:\n  listen: %q\n", relayControlUserListen))
	setBrokerRelayEntries(t, relayControlUserAccount, relayEntry{
		Name:            "home",
		Address:         relayApartRelayAddress,
		APIKey:          key,
		TrustSelfSigned: true,
	})
	mustRun(t, relayControlUserAccount, relayUserEnv(t, relayControlUserAccount),
		releaseBroker, "install")
	waitForSocket(t, syscontainer.UserSocketPath(t, relayControlUserAccount))
	waitRelayState(t, relayControlUserAccount, "home", "registered", "")

	brokerPID := relayControlBrokerMainPID(t, relayControlUserAccount)
	relayPID, _ := relayMainPID(t, relayControlUserAccount)
	configBefore := relayControlConfigList(t, relayControlUserAccount)
	auditPath := filepath.Join(accountHome(t, relayControlUserAccount), ".peers", "state", "audit.log")
	auditBefore := readFile(t, auditPath)

	t.Run("REQ-broker-config-091", func(t *testing.T) {
		defer syscontainer.PairGuard(t)()

		setRelayConfig(t, relayControlUserAccount, map[string]string{"update.check_interval": "2h"})
		harness.Consistently(t, relayControlSettle, "the Broker to keep its configuration, audit log and process",
			func() (bool, string) {
				if got := relayControlBrokerMainPID(t, relayControlUserAccount); got != brokerPID {
					return false, fmt.Sprintf("the Broker MainPID = %d, want the unchanged %d", got, brokerPID)
				}
				if got := relayControlConfigList(t, relayControlUserAccount); got != configBefore {
					return false, "the Broker's configuration changed:\n" + got
				}
				if got := readFile(t, auditPath); got != auditBefore {
					return false, "the Broker's audit log changed:\n" + got
				}
				return true, ""
			})

		setConfigKeys(t, relayControlUserAccount, brokerConfigFile(t, relayControlUserAccount),
			map[string]string{"broker.alias": "relay-apart"})
		harness.Eventually(t, relayStateBound, "the Broker to adopt the new alias", func() (bool, string) {
			res := runWithEnv(t, relayControlUserAccount, relayUserEnv(t, relayControlUserAccount),
				releaseBroker, "config", "get", "broker.alias")
			return strings.Contains(res.Stdout, "relay-apart"), res.Stdout
		})

		if pid, _ := relayMainPID(t, relayControlUserAccount); pid != relayPID {
			t.Errorf("the relay MainPID = %d after the Broker alias change, want the unchanged %d", pid, relayPID)
		}

		// A Broker registering after the alias change still reaches registered,
		// so the relay kept accepting registrations. other's Broker does it.
		syscontainer.PairWrite(t, relayApartAliasChangedFile, []byte("changed\n"))
		syscontainer.PairAwait(t, relayApartRegisteredFile, harness.EventTimeout)
		waitRelayState(t, relayControlUserAccount, "home", "registered", "")
	})
}

func relayApartHostB(t *testing.T) {
	defer syscontainer.PairGuard(t)()

	info := strings.Split(strings.TrimRight(string(syscontainer.PairAwait(t, relayApartInfoFile, harness.EventTimeout)), "\n"), "\n")
	if len(info) != 2 || info[0] == "" || info[1] == "" {
		t.Fatalf("the relay info is %q, want an address line and a key line", info)
	}
	relayAddr, key := info[0], info[1]
	waitUserManager(t, syscontainer.AccountUID(t, "other"))

	syscontainer.PairAwait(t, relayApartAliasChangedFile, harness.EventTimeout)
	startRegisteringBroker(t, "other", "127.0.0.1:17450", relayEntry{
		Name:            "apart-new",
		Address:         relayAddr,
		APIKey:          key,
		TrustSelfSigned: true,
	})
	waitRelayState(t, "other", "apart-new", "registered", "")
	syscontainer.PairWrite(t, relayApartRegisteredFile, []byte("registered\n"))
}

// relayControlStartUserManager waits for peer's systemd user manager, which
// linger starts at boot, and for its runtime directory and bus.
func relayControlStartUserManager(t *testing.T) {
	t.Helper()

	uid := syscontainer.AccountUID(t, relayControlUserAccount)
	waitUserManager(t, uid)
}

// relayControlPeersVersion returns the version exe reports without the "peers "
// prefix, running it as the ordinary account so a root run and a pair run both
// reach it.
func relayControlPeersVersion(t *testing.T, exe string) string {
	t.Helper()

	res := mustRun(t, relayControlUserAccount, nil, exe, "--version")
	return strings.TrimPrefix(strings.TrimSpace(res.Stdout), "peers ")
}

// relayControlInstallRelay writes the relay address, and when listen is not
// empty the listen address, into account's relay configuration, then installs
// the relay service of account's level with exe.
func relayControlInstallRelay(t *testing.T, account, listen, exe string) string {
	t.Helper()

	files := relayFilesFor(t, account)
	if account == "root" {
		if err := os.MkdirAll(filepath.Dir(files.Config), 0o755); err != nil {
			t.Fatalf("creating %s: %v", filepath.Dir(files.Config), err)
		}
	}
	address := listen
	if address == "" {
		address = relayInstallDefaultAddress
	}
	items := map[string]string{
		"relay.address": address,
		"relay.tls":     "self_signed",
	}
	if listen != "" {
		items["relay.listen"] = listen
	}
	setRelayConfig(t, account, items)
	if res := runProgramAs(t, account, relayUserEnv(t, account), exe, relayProgram, "install"); res.ExitCode != 0 {
		t.Fatalf("peers-relay install as %s: exit %d\nstdout: %s\nstderr: %s",
			account, res.ExitCode, res.Stdout, res.Stderr)
	}
	return ""
}

// relayControlRequireVersionLine checks that a status output's version line is
// exactly the one holding version, so a line that printed the available version
// instead fails.
func relayControlRequireVersionLine(t *testing.T, res syscontainer.Result, version string) {
	t.Helper()

	want := "  version:      peers " + version
	for _, line := range strings.Split(res.Stdout, "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "version:") {
			if line != want {
				t.Errorf("the status version line = %q, want %q", line, want)
			}
			return
		}
	}
	t.Errorf("the status output has no version line:\n%s", res.Stdout)
}

// relayControlRelayStatus runs peers-relay status as account.
func relayControlRelayStatus(t *testing.T, account string) syscontainer.Result {
	t.Helper()

	return runWithEnv(t, account, relayUserEnv(t, account), releaseRelay, "status")
}

// relayControlBrokerStatus runs peers-broker status as account.
func relayControlBrokerStatus(t *testing.T, account string) syscontainer.Result {
	t.Helper()

	return runWithEnv(t, account, relayUserEnv(t, account), releaseBroker, "status")
}

// relayControlConfigList runs peers-broker config list as account.
func relayControlConfigList(t *testing.T, account string) string {
	t.Helper()

	return mustRun(t, account, relayUserEnv(t, account), releaseBroker, "config", "list").Stdout
}

// relayControlBrokerUnitPath returns the systemd unit path of account's level.
func relayControlBrokerUnitPath(t *testing.T, account string) string {
	t.Helper()

	if account == "root" {
		return "/etc/systemd/system/peers.service"
	}
	return filepath.Join(accountHome(t, account), ".config", "systemd", "user", "peers.service")
}

// relayControlBrokerMainPID returns the main process id the service manager
// reports for account's Broker service.
func relayControlBrokerMainPID(t *testing.T, account string) int {
	t.Helper()

	args := []string{"show", "--property", "MainPID", "--value", "peers.service"}
	env := relayUserEnv(t, account)
	if account != "root" {
		args = append([]string{"--user"}, args...)
	}
	res := mustRun(t, account, env, "systemctl", args...)
	pid, err := strconv.Atoi(strings.TrimSpace(res.Stdout))
	if err != nil {
		t.Fatalf("MainPID %q of peers.service as %s is not a number: %v", strings.TrimSpace(res.Stdout), account, err)
	}
	return pid
}

// relayControlUnitLoadState returns systemd's LoadState for unit at account's
// level.
func relayControlUnitLoadState(t *testing.T, account, unit string) string {
	t.Helper()

	args := []string{"show", "--property", "LoadState", "--value", unit}
	env := relayUserEnv(t, account)
	if account != "root" {
		args = append([]string{"--user"}, args...)
	}
	res := runWithEnv(t, account, env, "systemctl", args...)
	if res.ExitCode != 0 {
		t.Fatalf("systemctl show LoadState of %s at the %s level: exit %d\nstdout: %s\nstderr: %s",
			unit, account, res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}
	return strings.TrimSpace(res.Stdout)
}

// relayControlWaitUnitGone waits until systemd no longer knows unit at account's
// level.
func relayControlWaitUnitGone(t *testing.T, account, unit string) {
	t.Helper()

	harness.Eventually(t, relayReadyBound, "systemd to forget "+unit+" at the "+account+" level", func() (bool, string) {
		state := relayControlUnitLoadState(t, account, unit)
		return state == "not-found", "LoadState = " + state
	})
}

// relayControlRequireUnitGone checks once that systemd does not know unit at
// account's level.
func relayControlRequireUnitGone(t *testing.T, account, unit string) {
	t.Helper()

	if state := relayControlUnitLoadState(t, account, unit); state != "not-found" {
		t.Errorf("systemd still knows %s at the %s level: LoadState = %s", unit, account, state)
	}
}

// relayControlRequireRelayRunningNow reads the relay service's main process and
// status right after start or restart returns, without polling: the service
// manager sets the main process before the command returns. old, when nonzero,
// must be replaced by a new process. The status record may not be written yet,
// so the running pid or the starting state is accepted. It returns the main
// process id.
func relayControlRequireRelayRunningNow(t *testing.T, account string, old int) int {
	t.Helper()

	pid, running := relayMainPID(t, account)
	if !running || pid <= 0 {
		t.Fatalf("the relay service at the %s level reports MainPID %d (running %v) after start", account, pid, running)
	}
	if old > 0 && pid == old {
		t.Errorf("the relay MainPID is still %d after restart, want a new process", old)
	}
	res := relayControlRelayStatus(t, account)
	if res.ExitCode != 0 {
		t.Errorf("status after start: exit %d\nstdout: %s\nstderr: %s",
			res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}
	if !strings.Contains(res.Stdout, fmt.Sprintf("running (pid %d)", pid)) && !strings.Contains(res.Stdout, "starting") {
		t.Errorf("status stdout = %q, want the running pid %d or the starting state", strings.TrimSpace(res.Stdout), pid)
	}
	return pid
}

// relayControlRequireRelayStoppedNow reads the relay service's main process and
// status right after stop returns, without polling.
func relayControlRequireRelayStoppedNow(t *testing.T, account string) {
	t.Helper()

	if pid, running := relayMainPID(t, account); running || pid != 0 {
		t.Errorf("the relay MainPID = %d (running %v) after stop, want 0", pid, running)
	}
	res := relayControlRelayStatus(t, account)
	if res.ExitCode != 1 {
		t.Errorf("status after stop: exit %d, want 1\nstdout: %s\nstderr: %s",
			res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}
	if !strings.Contains(res.Stdout, "not running; start it with") {
		t.Errorf("status stdout = %q, want the not-running state", strings.TrimSpace(res.Stdout))
	}
}

// relayControlRequireLine checks that a command succeeded and printed exactly
// want.
func relayControlRequireLine(t *testing.T, res syscontainer.Result, want string) {
	t.Helper()

	if res.ExitCode != 0 {
		t.Fatalf("exit %d, want 0\nstdout: %s\nstderr: %s",
			res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}
	if res.Stdout != want {
		t.Errorf("stdout = %q, want %q", res.Stdout, want)
	}
}

// relayControlWaitAgent waits until the Broker's status lists an agent by name.
func relayControlWaitAgent(t *testing.T, account, name string) {
	t.Helper()

	harness.Eventually(t, relayStateBound, "the agent "+name+" in the Broker's status", func() (bool, string) {
		res := relayControlBrokerStatus(t, account)
		return strings.Contains(res.Stdout, name+"@"), res.Stdout
	})
}

// relayControlPrepareVersionCheck replaces the e2e-version user services with a
// user Broker and relay from the staged release, points the relay's version
// check at fake, and returns the staged binary and fake.
func relayControlPrepareVersionCheck(t *testing.T) (string, *harness.FakeGitHub) {
	t.Helper()

	userEnv := relayUserEnv(t, relayControlUserAccount)
	mustRun(t, relayControlUserAccount, userEnv, releaseRelay, "remove")
	mustRun(t, relayControlUserAccount, userEnv, releaseBroker, "remove")
	mustRun(t, "root", nil, releaseRelay, "remove")
	harness.Eventually(t, relayReadyBound, "the user Broker socket to disappear", func() (bool, string) {
		_, err := os.Stat(syscontainer.UserSocketPath(t, relayControlUserAccount))
		return err != nil, "the socket still exists"
	})

	// The service install writes the program-name links beside the binary, so the
	// staged release is copied to the account's writable directory; the artifact
	// directory is mounted read-only.
	staged := filepath.Join(accountHome(t, relayControlUserAccount), "bin", "peers")
	uid, gid := accountIDs(t, relayControlUserAccount)
	if err := os.MkdirAll(filepath.Dir(staged), 0o755); err != nil {
		t.Fatalf("creating %s: %v", filepath.Dir(staged), err)
	}
	if err := os.Chown(filepath.Dir(staged), uid, gid); err != nil {
		t.Fatalf("chown %s: %v", filepath.Dir(staged), err)
	}
	syscontainer.CopyReleaseArtifact(t, updateOldArtifact, staged, 0o755)
	if err := os.Chown(staged, uid, gid); err != nil {
		t.Fatalf("chown %s: %v", staged, err)
	}
	fake := harness.StartFakeGitHub(t, harness.NewRelease(t, updateOldVersion, "linux", runtime.GOARCH, staged))

	mustRunProgram(t, relayControlUserAccount, userEnv, staged, brokerProgram, "install")
	waitForSocket(t, syscontainer.UserSocketPath(t, relayControlUserAccount))

	setRelayConfig(t, relayControlUserAccount, map[string]string{"update.check_interval": "1h"})
	mustRunProgram(t, relayControlUserAccount, userEnv, staged, relayProgram, "install")
	setRelayUnitEnv(t, relayControlUserAccount,
		"PEERS_TEST_UPDATE_API="+fake.URL(),
		"PEERS_TEST_UPDATE_INITIAL_DELAY="+updateInitialCheckDelay.String())
	mustRunProgram(t, relayControlUserAccount, userEnv, staged, relayProgram, "restart")
	waitRelayRunning(t, relayControlUserAccount, updateOldVersion)
	return staged, fake
}

// relayControlRestartRelayForCheck restarts the relay service at account's level
// and waits until its version check has reached fake.
func relayControlRestartRelayForCheck(t *testing.T, account, exe, version string, fake *harness.FakeGitHub) {
	t.Helper()

	fake.ResetRequests()
	mustRunProgram(t, account, relayUserEnv(t, account), exe, relayProgram, "restart")
	waitRelayRunning(t, account, version)
	harness.Eventually(t, updateCheckArrivalBound, "the relay's version check", func() (bool, string) {
		return fake.Requests() > 0, fmt.Sprintf("requests: %d", fake.Requests())
	})
}
