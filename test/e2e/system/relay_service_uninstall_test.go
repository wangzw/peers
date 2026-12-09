//go:build e2e

package e2e

import (
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

const (
	// uninstallStopBound bounds a wait for a removed service's processes to
	// exit after the service manager stopped them.
	uninstallStopBound = 10 * time.Second

	// The relay uninstall tests install and then uninstall a copy of the
	// release binary. Each is named peers because peers uninstall only removes
	// a binary of that name, and each is a copy so removing it leaves
	// releaseBinary for the next subtest. The levels use different paths so a
	// relay left running by one subtest does not keep the other from replacing
	// its copy.
	relayUninstallUserBinary   = "/usr/local/libexec/peers-relay-e2e/user/peers"
	relayUninstallSystemBinary = "/usr/local/libexec/peers-relay-e2e/system/peers"
)

// TestUninstallREQBrokerConfig092RelayService checks that peers uninstall
// removes the relay service together with the Broker service at the level it
// acts on, keeps the relay's configuration and data, and removes a relay
// installed alone the same way.
func TestUninstallREQBrokerConfig092RelayService(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-088"))
		return
	}

	peerUID := syscontainer.AccountUID(t, "peer")
	env := uninstallUserEnv(peerUID)

	t.Run("REQ-broker-config-092: a user-level uninstall removes both services and keeps the relay's files", func(t *testing.T) {
		startUninstallUserManager(t, peerUID)
		binary := installRelayUninstallBinary(t, "peer")
		installRunningRelayForUninstall(t, "peer", env, nil)
		installUninstallUserService(t, env, binary)
		assertUninstallServiceRunning(t, "peer", relayUnitName)
		assertUninstallServiceRunning(t, "peer", "peers.service")

		files := relayFilesFor(t, "peer")
		res := runWithAnswer(t, "peer", env, "\n", binary, "uninstall")
		if res.ExitCode != 0 {
			t.Fatalf("uninstall as peer: exit %d\n%s", res.ExitCode, res.Stdout)
		}
		for _, want := range []string{
			"Removing the user-level installation.",
			"kept configuration, data and logs",
		} {
			if !strings.Contains(res.Stdout, want) {
				t.Errorf("output does not contain %q:\n%s", want, res.Stdout)
			}
		}
		assertUninstallRelayLineFirst(t, res.Stdout, "user",
			"Removed the user-level relay service (peers-relay.service).",
			"Removed the user-level Broker service (peers.service).")
		assertUninstallServiceUnknown(t, "peer", relayUnitName)
		assertUninstallServiceUnknown(t, "peer", "peers.service")
		waitUninstallProcessesGone(t, peerUID)
		for _, kept := range []string{files.Config, files.Users, files.DataDir} {
			requirePresent(t, kept)
		}
	})

	t.Run("REQ-broker-config-092: a user-level uninstall removes a relay installed alone", func(t *testing.T) {
		binary := installRelayUninstallBinary(t, "peer")
		installRunningRelayForUninstall(t, "peer", env, nil)
		files := relayFilesFor(t, "peer")

		res := runWithAnswer(t, "peer", env, "\n", binary, "uninstall")
		if res.ExitCode != 0 {
			t.Fatalf("uninstall as peer: exit %d\n%s", res.ExitCode, res.Stdout)
		}
		assertUninstallRelayLineFirst(t, res.Stdout, "user",
			"Removed the user-level relay service (peers-relay.service).",
			"No Broker service is installed at the user level; nothing was removed.")
		assertUninstallServiceUnknown(t, "peer", relayUnitName)
		waitUninstallProcessesGone(t, peerUID)
		for _, kept := range []string{files.Config, files.Users, files.DataDir} {
			requirePresent(t, kept)
		}
	})

	t.Run("REQ-broker-config-092: a system-level uninstall removes both services and keeps the relay's files", func(t *testing.T) {
		binary := installRelayUninstallBinary(t, "root")
		installRunningRelayForUninstall(t, "root", nil, nil)
		installUninstallSystemService(t, binary)
		assertUninstallServiceRunning(t, "root", relayUnitName)
		assertUninstallServiceRunning(t, "root", "peers.service")

		files := relayFilesFor(t, "root")
		res := runWithAnswer(t, "root", nil, "\n", binary, "uninstall")
		if res.ExitCode != 0 {
			t.Fatalf("uninstall as root: exit %d\n%s", res.ExitCode, res.Stdout)
		}
		for _, want := range []string{
			"Removing the system-level installation.",
			"kept configuration, data and logs",
		} {
			if !strings.Contains(res.Stdout, want) {
				t.Errorf("output does not contain %q:\n%s", want, res.Stdout)
			}
		}
		assertUninstallRelayLineFirst(t, res.Stdout, "system",
			"Removed the system-level relay service (peers-relay.service).",
			"Removed the system-level Broker service (peers.service).")
		assertUninstallServiceUnknown(t, "root", relayUnitName)
		assertUninstallServiceUnknown(t, "root", "peers.service")
		waitUninstallProcessesGone(t, 0)
		for _, kept := range []string{files.Config, files.Users, files.DataDir} {
			requirePresent(t, kept)
		}
	})

	t.Run("REQ-broker-config-092: a system-level uninstall removes a relay installed alone", func(t *testing.T) {
		binary := installRelayUninstallBinary(t, "root")
		installRunningRelayForUninstall(t, "root", nil, nil)
		files := relayFilesFor(t, "root")

		res := runWithAnswer(t, "root", nil, "\n", binary, "uninstall")
		if res.ExitCode != 0 {
			t.Fatalf("uninstall as root: exit %d\n%s", res.ExitCode, res.Stdout)
		}
		assertUninstallRelayLineFirst(t, res.Stdout, "system",
			"Removed the system-level relay service (peers-relay.service).",
			"No Broker service is installed at the system level; nothing was removed.")
		assertUninstallServiceUnknown(t, "root", relayUnitName)
		waitUninstallProcessesGone(t, 0)
		for _, kept := range []string{files.Config, files.Users, files.DataDir} {
			requirePresent(t, kept)
		}
	})
}

// TestUninstallREQBrokerConfig093RelayPurge checks that peers uninstall --purge
// removes the relay's configuration file, users and keys file and data
// directory at both levels, and that a relay installed again refuses a key
// issued before the purge.
func TestUninstallREQBrokerConfig093RelayPurge(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-088"))
		return
	}

	peerUID := syscontainer.AccountUID(t, "peer")

	t.Run("REQ-broker-config-093: --purge removes the user-level relay's files and the reinstalled relay refuses the earlier key", func(t *testing.T) {
		env := uninstallUserEnv(peerUID)
		startUninstallUserManager(t, peerUID)
		// The user relay listens apart from the system relay's default port, so
		// the system-level subtest can run in the same container.
		userRelay := map[string]string{"relay.listen": ":17445"}
		binary := installRelayUninstallBinary(t, "peer")
		installRunningRelayForUninstall(t, "peer", env, userRelay)
		files := relayFilesFor(t, "peer")
		installUninstallUserService(t, env, binary)
		key := issueRelayKey(t, "peer", "alice")
		if _, ok := readRelayStatus(t, "peer"); !ok {
			t.Fatalf("the user-level relay wrote no status record before the purge")
		}

		res := runWithEnv(t, "peer", env, binary, "uninstall", "--purge", "--yes")
		if res.ExitCode != 0 {
			t.Fatalf("uninstall --purge as peer: exit %d\nstdout: %s\nstderr: %s",
				res.ExitCode, res.Stdout, res.Stderr)
		}
		for _, gone := range []string{files.Config, files.Users, files.DataDir} {
			requireMissing(t, gone)
		}

		installRelayUninstallBinary(t, "peer")
		installRunningRelayForUninstall(t, "peer", env, userRelay)
		broker := startRegisteringBroker(t, "peer", ":17443", relayEntry{
			Name:            "home",
			Address:         "127.0.0.1:17445",
			APIKey:          key,
			TrustSelfSigned: true,
		})
		waitRelayState(t, "peer", "home", "registration failed", "relay rejected the API key")
		broker.Stop(t)
	})

	t.Run("REQ-broker-config-093: --purge removes the system-level relay's files and the reinstalled relay refuses the earlier key", func(t *testing.T) {
		binary := installRelayUninstallBinary(t, "root")
		installRunningRelayForUninstall(t, "root", nil, nil)
		files := relayFilesFor(t, "root")
		installUninstallSystemService(t, binary)
		key := issueRelayKey(t, "root", "alice")
		if _, ok := readRelayStatus(t, "root"); !ok {
			t.Fatalf("the system-level relay wrote no status record before the purge")
		}

		res := runWithEnv(t, "root", nil, binary, "uninstall", "--purge", "--yes")
		if res.ExitCode != 0 {
			t.Fatalf("uninstall --purge as root: exit %d\nstdout: %s\nstderr: %s",
				res.ExitCode, res.Stdout, res.Stderr)
		}
		for _, gone := range []string{files.Config, files.Users, files.DataDir} {
			requireMissing(t, gone)
		}

		installRelayUninstallBinary(t, "root")
		installRunningRelayForUninstall(t, "root", nil, nil)
		setBrokerRelayEntries(t, "root", relayEntry{
			Name:            "home",
			Address:         "127.0.0.1:17444",
			APIKey:          key,
			TrustSelfSigned: true,
		})
		installUninstallSystemService(t, relayUninstallBinaryFor("root"))
		waitRelayState(t, "root", "home", "registration failed", "relay rejected the API key")
	})
}

// relayUninstallBinaryFor returns the path of the copy the relay uninstall
// tests use at account's level.
func relayUninstallBinaryFor(account string) string {
	if account == "root" {
		return relayUninstallSystemBinary
	}
	return relayUninstallUserBinary
}

// installRelayUninstallBinary puts a fresh copy of the release binary at
// account's level path and returns it.
func installRelayUninstallBinary(t *testing.T, account string) string {
	t.Helper()

	path := relayUninstallBinaryFor(account)
	uid, gid := accountIDs(t, account)
	installUninstallBinary(t, releaseBinary, path, uint32(uid), uint32(gid))
	return path
}

// installRunningRelayForUninstall installs the relay service at account's
// level, sets its address and TLS mode, starts it, waits until it runs the
// binary's version and returns the certificate fingerprint.
// items sets further relay configuration keys, such as relay.listen.
func installRunningRelayForUninstall(t *testing.T, account string, env []string, items map[string]string) string {
	t.Helper()

	if res := runProgramAs(t, account, env, relayUninstallBinaryFor(account), relayProgram, "install"); res.ExitCode != 0 {
		t.Fatalf("peers-relay install as %s: exit %d\nstdout: %s\nstderr: %s",
			account, res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}
	address := relayInstallDefaultAddress
	if listen := items["relay.listen"]; listen != "" {
		// A listen address such as ":17445" leaves the host empty, which
		// relay.address refuses; the address Brokers use gets the loopback
		// host.
		if strings.HasPrefix(listen, ":") {
			address = "127.0.0.1" + listen
		} else {
			address = listen
		}
	}
	keys := map[string]string{
		"relay.address": address,
		"relay.tls":     "self_signed",
	}
	for key, value := range items {
		keys[key] = value
	}
	setRelayConfig(t, account, keys)
	if res := runProgramAs(t, account, env, relayUninstallBinaryFor(account), relayProgram, "start"); res.ExitCode != 0 {
		t.Fatalf("peers-relay start as %s: exit %d\nstdout: %s\nstderr: %s",
			account, res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}
	waitRelayRunning(t, account, uninstallBinaryVersion(t, account))
	status, _ := readRelayStatus(t, account)
	return status.CertificateFingerprint
}

// uninstallBinaryVersion returns the version peers reports without its name,
// the form the relay status record carries.
func uninstallBinaryVersion(t *testing.T, account string) string {
	t.Helper()

	res := mustRun(t, account, nil, releaseBinary, "--version")
	return strings.TrimPrefix(strings.TrimSpace(res.Stdout), "peers ")
}

// assertUninstallRelayLineFirst checks that out carries want and the relay's
// line before the Broker's.
func assertUninstallRelayLineFirst(t *testing.T, out, level, relayLine, brokerLine string) {
	t.Helper()

	relayIndex := strings.Index(out, relayLine)
	brokerIndex := strings.Index(out, brokerLine)
	if relayIndex < 0 {
		t.Errorf("output does not contain the relay line %q:\n%s", relayLine, out)
	}
	if brokerIndex < 0 {
		t.Errorf("output does not contain the Broker line %q:\n%s", brokerLine, out)
	}
	if relayIndex >= 0 && brokerIndex >= 0 && relayIndex > brokerIndex {
		t.Errorf("the %s-level relay line does not come before the Broker's:\n%s", level, out)
	}
}

// assertUninstallServiceRunning fails unless the service manager reports a
// main process for unit at account's level.
func assertUninstallServiceRunning(t *testing.T, account, unit string) {
	t.Helper()

	if pid, ok := uninstallServiceMainPID(t, account, unit); !ok || pid <= 0 {
		t.Fatalf("%s is not running at the %s level", unit, account)
	}
}

// assertUninstallServiceUnknown fails unless the service manager no longer
// knows unit at account's level.
func assertUninstallServiceUnknown(t *testing.T, account, unit string) {
	t.Helper()

	if state := uninstallServiceLoadState(t, account, unit); state != "not-found" {
		t.Errorf("%s at the %s level has LoadState %q after uninstall, want %q", unit, account, state, "not-found")
	}
}

func uninstallServiceMainPID(t *testing.T, account, unit string) (int, bool) {
	t.Helper()

	args := []string{"show", "--property", "MainPID", "--value", unit}
	env := relayUserEnv(t, account)
	if account != "root" {
		args = append([]string{"--user"}, args...)
	}
	res := runWithEnv(t, account, env, "systemctl", args...)
	if res.ExitCode != 0 {
		t.Fatalf("systemctl show MainPID of %s at the %s level: exit %d\nstdout: %s\nstderr: %s",
			unit, account, res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}
	pid, err := strconv.Atoi(strings.TrimSpace(res.Stdout))
	if err != nil || pid <= 0 {
		return 0, false
	}
	return pid, true
}

func uninstallServiceLoadState(t *testing.T, account, unit string) string {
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

// waitUninstallProcessesGone waits until no Broker or relay service process of
// uid runs any more.
func waitUninstallProcessesGone(t *testing.T, uid uint32) {
	t.Helper()

	harness.Eventually(t, uninstallStopBound, fmt.Sprintf("the service processes of uid %d to exit", uid), func() (bool, string) {
		brokers := uninstallServiceProcesses(uid, false)
		relays := uninstallServiceProcesses(uid, true)
		if len(brokers) == 0 && len(relays) == 0 {
			return true, ""
		}
		return false, fmt.Sprintf("Broker processes %v, relay processes %v", brokers, relays)
	})
}

// uninstallServiceProcesses returns the running peers service processes of uid,
// the relay's when relay is true and the Broker's otherwise.
func uninstallServiceProcesses(uid uint32, relay bool) []syscontainer.ProcInfo {
	program := brokerProgram
	if relay {
		program = relayProgram
	}
	var procs []syscontainer.ProcInfo
	for _, proc := range syscontainer.Pids(program, "run") {
		if proc.UID != uid {
			continue
		}
		procs = append(procs, proc)
	}
	return procs
}
