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
		syscontainer.Run(t, syscontainer.Systemd)
		return
	}

	writeSystemListenConfig(t, relayControlSystemListen)
	mustRun(t, "root", nil, releaseBinary, "service", "install")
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
			t.Fatalf("peers service status --relay: exit %d\nstdout: %s\nstderr: %s",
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

		stopped := runWithEnv(t, "root", nil, releaseBinary, "service", "stop", "--relay")
		relayControlRequireLine(t, stopped, "The system-level relay service has stopped.\n")
		relayControlWaitRelayStopped(t, "root")
		res = relayControlRelayStatus(t, "root")
		if res.ExitCode != 1 {
			t.Errorf("status after the stop: exit %d, want 1\nstdout: %s\nstderr: %s",
				res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		if want := "not running; start it with sudo peers service start --relay"; !strings.Contains(res.Stdout, want) {
			t.Errorf("status stdout = %q, want it to contain %q", strings.TrimSpace(res.Stdout), want)
		}

		started := runWithEnv(t, "root", nil, releaseBinary, "service", "start", "--relay")
		relayControlRequireLine(t, started, "The system-level relay service has started.\n")
		waitRelayRunning(t, "root", version)
		requireBrokerUnchanged(t)
	})

	t.Run("REQ-broker-config-081", func(t *testing.T) {
		relayUnitBefore := readFile(t, relayFilesFor(t, "root").Unit)
		beforePID, running := relayMainPID(t, "root")
		if !running || beforePID == 0 {
			t.Fatalf("the relay service is not running at the start of the sequence")
		}

		stopped := runWithEnv(t, "root", nil, releaseBinary, "service", "stop", "--relay")
		relayControlRequireLine(t, stopped, "The system-level relay service has stopped.\n")
		relayControlWaitRelayStopped(t, "root")
		requireBrokerUnchanged(t)
		if got := readFile(t, relayFilesFor(t, "root").Unit); got != relayUnitBefore {
			t.Errorf("stopping the relay changed its unit:\n%s", got)
		}

		started := runWithEnv(t, "root", nil, releaseBinary, "service", "start", "--relay")
		relayControlRequireLine(t, started, "The system-level relay service has started.\n")
		waitRelayRunning(t, "root", version)
		requireBrokerUnchanged(t)

		startedPID, _ := relayMainPID(t, "root")
		restarted := runWithEnv(t, "root", nil, releaseBinary, "service", "restart", "--relay")
		relayControlRequireLine(t, restarted, "The system-level relay service has restarted.\n")
		newPID := relayControlWaitNewRelayPID(t, "root", startedPID)
		waitRelayRunning(t, "root", version)
		requireBrokerUnchanged(t)

		res := relayControlRelayStatus(t, "root")
		if res.ExitCode != 0 {
			t.Errorf("status after the restart: exit %d\nstdout: %s\nstderr: %s",
				res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		for _, want := range []string{"Relay service, system level", fmt.Sprintf("running (pid %d)", newPID)} {
			if !strings.Contains(res.Stdout, want) {
				t.Errorf("status stdout = %q, want it to contain %q", strings.TrimSpace(res.Stdout), want)
			}
		}
		if got := readFile(t, relayFilesFor(t, "root").Unit); got != relayUnitBefore {
			t.Errorf("restarting the relay changed its unit:\n%s", got)
		}

		removed := runWithEnv(t, "root", nil, releaseBinary, "service", "remove", "--relay")
		relayControlRequireLine(t, removed, "Removed the system-level relay service (peers-relay.service).\n")
		relayControlWaitUnitGone(t, "root", relayUnitName)
		if pid, running := relayMainPID(t, "root"); running || pid != 0 {
			t.Errorf("the relay MainPID = %d (running %v) after the removal, want 0", pid, running)
		}
		requireBrokerUnchanged(t)
	})
}

// TestRelayServiceAlone checks that a host with only the relay service installed
// runs it, accepts a Broker's registration and reports that no Broker service is
// installed.
func TestRelayServiceAlone(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd)
		return
	}

	fingerprint := relayControlInstallRelay(t, "root", "", releaseBinary)
	version := relayControlPeersVersion(t, releaseBinary)
	waitRelayRunning(t, "root", version)

	key := issueRelayKey(t, "root", "alone-broker")
	startRegisteringBroker(t, relayControlUserAccount, relayControlUserListen, relayEntry{
		Name:        "alone",
		Address:     "127.0.0.1:17444",
		APIKey:      key,
		Fingerprint: fingerprint,
	})
	waitRelayState(t, relayControlUserAccount, "alone", "registered", "")

	t.Run("REQ-broker-config-082", func(t *testing.T) {
		res := runWithEnv(t, "root", nil, releaseBinary, "service", "status")
		if res.ExitCode != 1 {
			t.Fatalf("peers service status with only the relay service: exit %d, want 1\nstdout: %s\nstderr: %s",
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
		syscontainer.Run(t, syscontainer.Systemd)
		return
	}
	relayControlStartUserManager(t)

	writeSystemListenConfig(t, relayControlSystemListen)
	mustRun(t, "root", nil, releaseBinary, "service", "install")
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
				releaseBinary, "service", command, "--relay")
			if res.ExitCode != 1 {
				t.Errorf("service %s --relay as %s: exit %d, want 1\nstdout: %s\nstderr: %s",
					command, relayControlUserAccount, res.ExitCode,
					strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
				continue
			}
			want := "no relay service is installed at the user level, but one is installed at the system level; " +
				"run it with sudo: sudo peers service " + command + " --relay"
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
		releaseBinary, "service", "install")
	waitForSocket(t, syscontainer.UserSocketPath(t, relayControlUserAccount))
	relayControlInstallRelay(t, relayControlUserAccount, relayControlUserRelayListen, releaseBinary)
	waitRelayRunning(t, relayControlUserAccount, version)

	userRelayUnit := readFile(t, relayFilesFor(t, relayControlUserAccount).Unit)
	userBrokerPID := relayControlBrokerMainPID(t, relayControlUserAccount)

	t.Run("REQ-broker-config-088", func(t *testing.T) {
		userEnv := relayUserEnv(t, relayControlUserAccount)

		stopped := runWithEnv(t, relayControlUserAccount, userEnv, releaseBinary, "service", "stop", "--relay")
		relayControlRequireLine(t, stopped, "The user-level relay service has stopped.\n")
		relayControlWaitRelayStopped(t, relayControlUserAccount)
		requireSystemRelayUnchanged(t)

		started := runWithEnv(t, relayControlUserAccount, userEnv, releaseBinary, "service", "start", "--relay")
		relayControlRequireLine(t, started, "The user-level relay service has started.\n")
		waitRelayRunning(t, relayControlUserAccount, version)
		requireSystemRelayUnchanged(t)

		userStartedPID, _ := relayMainPID(t, relayControlUserAccount)
		restarted := runWithEnv(t, relayControlUserAccount, userEnv, releaseBinary, "service", "restart", "--relay")
		relayControlRequireLine(t, restarted, "The user-level relay service has restarted.\n")
		relayControlWaitNewRelayPID(t, relayControlUserAccount, userStartedPID)
		waitRelayRunning(t, relayControlUserAccount, version)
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

		removed := runWithEnv(t, relayControlUserAccount, userEnv, releaseBinary, "service", "remove", "--relay")
		relayControlRequireLine(t, removed, "Removed the user-level relay service (peers-relay.service).\n")
		relayControlWaitUnitGone(t, relayControlUserAccount, relayUnitName)
		requireSystemRelayUnchanged(t)

		systemStopped := runWithEnv(t, "root", nil, releaseBinary, "service", "stop", "--relay")
		relayControlRequireLine(t, systemStopped, "The system-level relay service has stopped.\n")
		relayControlWaitRelayStopped(t, "root")
		relayControlRequireUnitGone(t, relayControlUserAccount, relayUnitName)
		if got := relayControlBrokerMainPID(t, "root"); got != systemBrokerPID {
			t.Errorf("the system Broker service MainPID = %d, want the unchanged %d", got, systemBrokerPID)
		}

		systemStarted := runWithEnv(t, "root", nil, releaseBinary, "service", "start", "--relay")
		relayControlRequireLine(t, systemStarted, "The system-level relay service has started.\n")
		waitRelayRunning(t, "root", version)
		relayControlRequireUnitGone(t, relayControlUserAccount, relayUnitName)

		systemStartedPID, _ := relayMainPID(t, "root")
		systemRestarted := runWithEnv(t, "root", nil, releaseBinary, "service", "restart", "--relay")
		relayControlRequireLine(t, systemRestarted, "The system-level relay service has restarted.\n")
		relayControlWaitNewRelayPID(t, "root", systemStartedPID)
		waitRelayRunning(t, "root", version)

		res = relayControlRelayStatus(t, "root")
		if res.ExitCode != 0 {
			t.Errorf("status as root: exit %d\nstdout: %s\nstderr: %s",
				res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		if want := "Relay service, system level"; !strings.Contains(res.Stdout, want) {
			t.Errorf("status stdout = %q, want it to contain %q", strings.TrimSpace(res.Stdout), want)
		}

		systemRemoved := runWithEnv(t, "root", nil, releaseBinary, "service", "remove", "--relay")
		relayControlRequireLine(t, systemRemoved, "Removed the system-level relay service (peers-relay.service).\n")
		relayControlWaitUnitGone(t, "root", relayUnitName)
		relayControlRequireUnitGone(t, relayControlUserAccount, relayUnitName)
		if got := relayControlBrokerMainPID(t, "root"); got != systemBrokerPID {
			t.Errorf("the system Broker service MainPID = %d, want the unchanged %d", got, systemBrokerPID)
		}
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
		syscontainer.Run(t, syscontainer.Systemd)
		return
	}
	relayControlStartUserManager(t)

	systemFingerprint := relayControlInstallRelay(t, "root", "", releaseBinary)
	version := relayControlPeersVersion(t, releaseBinary)
	waitRelayRunning(t, "root", version)
	relayControlInstallRelay(t, relayControlUserAccount, relayControlUserRelayListen, releaseBinary)
	waitRelayRunning(t, relayControlUserAccount, version)

	key := issueRelayKey(t, "root", "status-broker")
	writeAccountFile(t, relayControlUserAccount, brokerConfigFile(t, relayControlUserAccount),
		fmt.Sprintf("broker:\n  listen: %q\n", relayControlUserListen))
	setBrokerRelayEntries(t, relayControlUserAccount, relayEntry{
		Name:        "office",
		Address:     "127.0.0.1:17444",
		APIKey:      key,
		Fingerprint: systemFingerprint,
	})
	mustRun(t, relayControlUserAccount, relayUserEnv(t, relayControlUserAccount),
		releaseBinary, "service", "install")
	waitForSocket(t, syscontainer.UserSocketPath(t, relayControlUserAccount))
	waitRelayState(t, relayControlUserAccount, "office", "registered", "")

	agent := syscontainer.NewSession(t, relayControlUserAccount, "relay-status-agent")
	relayControlWaitAgent(t, relayControlUserAccount, "relay-status-agent")

	t.Run("REQ-broker-config-108", func(t *testing.T) {
		user := relayControlRelayStatus(t, relayControlUserAccount)
		if user.ExitCode != 0 {
			t.Fatalf("status --relay as %s: exit %d\nstdout: %s\nstderr: %s",
				relayControlUserAccount, user.ExitCode, strings.TrimSpace(user.Stdout), strings.TrimSpace(user.Stderr))
		}
		if want := "Relay service, user level"; !strings.Contains(user.Stdout, want) {
			t.Errorf("user status stdout = %q, want it to contain %q", strings.TrimSpace(user.Stdout), want)
		}
		system := relayControlRelayStatus(t, "root")
		if system.ExitCode != 0 {
			t.Fatalf("status --relay as root: exit %d\nstdout: %s\nstderr: %s",
				system.ExitCode, strings.TrimSpace(system.Stdout), strings.TrimSpace(system.Stderr))
		}
		if want := "Relay service, system level"; !strings.Contains(system.Stdout, want) {
			t.Errorf("system status stdout = %q, want it to contain %q", strings.TrimSpace(system.Stdout), want)
		}
	})

	t.Run("REQ-broker-config-114", func(t *testing.T) {
		broker := relayControlBrokerStatus(t, relayControlUserAccount)
		if broker.ExitCode != 0 {
			t.Fatalf("peers service status as %s: exit %d\nstdout: %s\nstderr: %s",
				relayControlUserAccount, broker.ExitCode, strings.TrimSpace(broker.Stdout), strings.TrimSpace(broker.Stderr))
		}
		for _, want := range []string{"Agents (", "relay-status-agent@", "Relays (", "office"} {
			if !strings.Contains(broker.Stdout, want) {
				t.Errorf("the Broker status does not name %q:\n%s", want, broker.Stdout)
			}
		}

		relay := relayControlRelayStatus(t, relayControlUserAccount)
		if relay.ExitCode != 0 {
			t.Fatalf("status --relay as %s: exit %d\nstdout: %s\nstderr: %s",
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
				t.Fatalf("peers service status: exit %d\nstdout: %s\nstderr: %s",
					res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
			}
			if want := "peers " + current; !strings.Contains(res.Stdout, want) {
				t.Errorf("status stdout = %q, want it to contain %q", strings.TrimSpace(res.Stdout), want)
			}
		}

		fake.SetRelease(harness.NewRelease(t, updateNewVersion, "linux", runtime.GOARCH, staged))
		relayControlRestartRelayForCheck(t, relayControlUserAccount, staged, current, fake)
		for _, res := range []syscontainer.Result{
			relayControlBrokerStatus(t, relayControlUserAccount),
			relayControlRelayStatus(t, relayControlUserAccount),
		} {
			if want := "peers " + current; !strings.Contains(res.Stdout, want) {
				t.Errorf("status with a newer release stdout = %q, want it to contain %q",
					strings.TrimSpace(res.Stdout), want)
			}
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
			t.Fatalf("status --relay with a newer release: exit %d\nstdout: %s\nstderr: %s",
				res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		for _, want := range []string{updateNewVersion, updateOldVersion, updateLine} {
			if !strings.Contains(res.Stdout, want) {
				t.Errorf("status stdout = %q, want it to contain %q", strings.TrimSpace(res.Stdout), want)
			}
		}

		fake.SetRelease(harness.NewRelease(t, updateOldVersion, "linux", runtime.GOARCH, staged))
		relayControlRestartRelayForCheck(t, relayControlUserAccount, staged, updateOldVersion, fake)
		harness.Eventually(t, updateCheckArrivalBound, "the relay status to drop the update hint", func() (bool, string) {
			res := relayControlRelayStatus(t, relayControlUserAccount)
			return !strings.Contains(res.Stdout, "Update:"), res.Stdout
		})
	})
}

// TestRelayServiceConfigurationApart checks that changing one peers service's
// configuration leaves the other service's configuration, running process and
// relay registration as they were.
func TestRelayServiceConfigurationApart(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd)
		return
	}
	relayControlStartUserManager(t)

	fingerprint := relayControlInstallRelay(t, relayControlUserAccount, "", releaseBinary)
	version := relayControlPeersVersion(t, releaseBinary)
	waitRelayRunning(t, relayControlUserAccount, version)
	key := issueRelayKey(t, relayControlUserAccount, "apart-broker")

	writeAccountFile(t, relayControlUserAccount, brokerConfigFile(t, relayControlUserAccount),
		fmt.Sprintf("broker:\n  listen: %q\n", relayControlUserListen))
	setBrokerRelayEntries(t, relayControlUserAccount, relayEntry{
		Name:        "home",
		Address:     "127.0.0.1:17444",
		APIKey:      key,
		Fingerprint: fingerprint,
	})
	mustRun(t, relayControlUserAccount, relayUserEnv(t, relayControlUserAccount),
		releaseBinary, "service", "install")
	waitForSocket(t, syscontainer.UserSocketPath(t, relayControlUserAccount))
	waitRelayState(t, relayControlUserAccount, "home", "registered", "")

	brokerPID := relayControlBrokerMainPID(t, relayControlUserAccount)
	relayPID, _ := relayMainPID(t, relayControlUserAccount)
	configBefore := relayControlConfigList(t, relayControlUserAccount)
	auditPath := filepath.Join(accountHome(t, relayControlUserAccount), ".peers", "audit.log")
	auditBefore := readFile(t, auditPath)

	t.Run("REQ-broker-config-091", func(t *testing.T) {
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
				releaseBinary, "config", "get", "broker.alias")
			return strings.Contains(res.Stdout, "relay-apart"), res.Stdout
		})

		if pid, _ := relayMainPID(t, relayControlUserAccount); pid != relayPID {
			t.Errorf("the relay MainPID = %d after the Broker alias change, want the unchanged %d", pid, relayPID)
		}
		waitRelayState(t, relayControlUserAccount, "home", "registered", "")
	})
}

// relayControlStartUserManager starts peer's systemd user manager and waits for
// its runtime directory and bus.
func relayControlStartUserManager(t *testing.T) {
	t.Helper()

	uid := syscontainer.AccountUID(t, relayControlUserAccount)
	mustRun(t, "root", nil, "loginctl", "enable-linger", relayControlUserAccount)
	mustRun(t, "root", nil, "systemctl", "start", "user@"+strconv.FormatUint(uint64(uid), 10)+".service")
	waitUserManager(t, uid)
}

// relayControlPeersVersion returns the version exe reports without the "peers "
// prefix.
func relayControlPeersVersion(t *testing.T, exe string) string {
	t.Helper()

	res := mustRun(t, "root", nil, exe, "--version")
	return strings.TrimPrefix(strings.TrimSpace(res.Stdout), "peers ")
}

// relayControlInstallRelay writes a certificate and, when listen is not empty,
// the listen address into account's relay configuration, then installs the relay
// service of account's level with exe and returns the certificate fingerprint.
func relayControlInstallRelay(t *testing.T, account, listen, exe string) string {
	t.Helper()

	files := relayFilesFor(t, account)
	if account == "root" {
		if err := os.MkdirAll(filepath.Dir(files.Config), 0o755); err != nil {
			t.Fatalf("creating %s: %v", filepath.Dir(files.Config), err)
		}
	}
	certFile, keyFile, fingerprint := writeRelayCertificate(t, account, filepath.Join(filepath.Dir(files.Config), "tls"))
	items := map[string]string{
		"relay.tls_cert_file": certFile,
		"relay.tls_key_file":  keyFile,
	}
	if listen != "" {
		items["relay.listen"] = listen
	}
	setRelayConfig(t, account, items)
	mustRun(t, account, relayUserEnv(t, account), exe, "service", "install", "--relay")
	return fingerprint
}

// relayControlRelayStatus runs peers service status --relay as account.
func relayControlRelayStatus(t *testing.T, account string) syscontainer.Result {
	t.Helper()

	return runWithEnv(t, account, relayUserEnv(t, account), releaseBinary, "service", "status", "--relay")
}

// relayControlBrokerStatus runs peers service status as account.
func relayControlBrokerStatus(t *testing.T, account string) syscontainer.Result {
	t.Helper()

	return runWithEnv(t, account, relayUserEnv(t, account), releaseBinary, "service", "status")
}

// relayControlConfigList runs peers config list as account.
func relayControlConfigList(t *testing.T, account string) string {
	t.Helper()

	return mustRun(t, account, relayUserEnv(t, account), releaseBinary, "config", "list").Stdout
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

// relayControlWaitRelayStopped waits until the service manager reports no relay
// main process at account's level.
func relayControlWaitRelayStopped(t *testing.T, account string) {
	t.Helper()

	harness.Eventually(t, relayReadyBound, "the relay service at the "+account+" level to stop", func() (bool, string) {
		pid, running := relayMainPID(t, account)
		return !running && pid == 0, fmt.Sprintf("MainPID = %d, running = %t", pid, running)
	})
}

// relayControlWaitNewRelayPID waits for the relay service at account's level to
// run a main process different from old and returns it.
func relayControlWaitNewRelayPID(t *testing.T, account string, old int) int {
	t.Helper()

	var pid int
	harness.Eventually(t, relayReadyBound, "the relay service at the "+account+" level to get a new main process", func() (bool, string) {
		pid, _ = relayMainPID(t, account)
		return pid != 0 && pid != old, fmt.Sprintf("MainPID = %d, want a pid different from %d", pid, old)
	})
	return pid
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
	mustRun(t, relayControlUserAccount, userEnv, releaseBinary, "service", "remove", "--relay")
	mustRun(t, relayControlUserAccount, userEnv, releaseBinary, "service", "remove")
	mustRun(t, "root", nil, releaseBinary, "service", "remove", "--relay")
	harness.Eventually(t, relayReadyBound, "the user Broker socket to disappear", func() (bool, string) {
		_, err := os.Stat(syscontainer.UserSocketPath(t, relayControlUserAccount))
		return err != nil, "the socket still exists"
	})

	staged := updateStagedOldBinary()
	fake := harness.StartFakeGitHub(t, harness.NewRelease(t, updateOldVersion, "linux", runtime.GOARCH, staged))

	mustRun(t, relayControlUserAccount, userEnv, staged, "service", "install")
	waitForSocket(t, syscontainer.UserSocketPath(t, relayControlUserAccount))

	setRelayConfig(t, relayControlUserAccount, map[string]string{"update.check_interval": "1h"})
	mustRun(t, relayControlUserAccount, userEnv, staged, "service", "install", "--relay")
	setRelayUnitEnv(t, relayControlUserAccount,
		"PEERS_TEST_UPDATE_API="+fake.URL(),
		"PEERS_TEST_UPDATE_INITIAL_DELAY="+updateInitialCheckDelay.String())
	mustRun(t, relayControlUserAccount, userEnv, staged, "service", "restart", "--relay")
	waitRelayRunning(t, relayControlUserAccount, updateOldVersion)
	return staged, fake
}

// relayControlRestartRelayForCheck restarts the relay service at account's level
// and waits until its version check has reached fake.
func relayControlRestartRelayForCheck(t *testing.T, account, exe, version string, fake *harness.FakeGitHub) {
	t.Helper()

	fake.ResetRequests()
	mustRun(t, account, relayUserEnv(t, account), exe, "service", "restart", "--relay")
	waitRelayRunning(t, account, version)
	harness.Eventually(t, updateCheckArrivalBound, "the relay's version check", func() (bool, string) {
		return fake.Requests() > 0, fmt.Sprintf("requests: %d", fake.Requests())
	})
}
