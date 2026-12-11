//go:build e2e

package e2e

import (
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

const (
	// relayInstallDefaultAddress is the relay's listen address with
	// relay.listen unset (design-relay "Configuration File").
	relayInstallDefaultAddress = "127.0.0.1:17444"

	// relayInstallAltAddress is the user-level relay's address when a case runs
	// relays at both levels in one container.
	relayInstallAltAddress = "127.0.0.1:17445"

	// relayInstallMovedAddress is the address TestRelayServiceListenPortSystemLevel
	// moves the system relay to.
	relayInstallMovedAddress = "127.0.0.1:17446"

	// relayInstallBrokerListen is the address of the foreground Broker that
	// registers at the relay; it stays apart from the Broker service's :17443.
	relayInstallBrokerListen = "127.0.0.1:17543"

	// relayInstallSecondBrokerListen is the address of the second user-level
	// Broker service, which would otherwise collide with the first on :17443.
	relayInstallSecondBrokerListen = "127.0.0.1:17447"

	// relayInstallBindCapability is CAP_NET_BIND_SERVICE, bit 10, the only
	// capability the system relay's unit grants.
	relayInstallBindCapability = uint64(1) << 10
)

// TestRelayServiceInstallUserLevel checks installing the relay service as an
// ordinary account: it runs at that account's level and accepts a Broker's
// registration, the Broker service is a separate installation, and the relay's
// definition and files carry the level's ownership and start command.
func TestRelayServiceInstallUserLevel(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsUser("peer"))
		return
	}

	const account = "peer"
	env := relayInstallStartUserManager(t, account)
	version := relayInstallVersion(t, account, env)
	files := relayFilesFor(t, account)

	// The relay starts at installation once its configuration sets
	// relay.address (design-service "Installing a Service").
	configureRelayV2(t, account, relayInstallDefaultAddress)

	installed := runWithEnv(t, account, env, releaseRelay, "install")
	if installed.ExitCode != 0 {
		t.Fatalf("service install as %s: exit %d\nstdout: %s\nstderr: %s",
			account, installed.ExitCode, strings.TrimSpace(installed.Stdout), strings.TrimSpace(installed.Stderr))
	}
	waitRelayRunning(t, account, version)

	t.Run("REQ-broker-config-080", func(t *testing.T) {
		relayInstallAssertNoBrokerService(t, account)
	})

	t.Run("REQ-broker-config-088", func(t *testing.T) {
		want := "peers " + version + " relay service installed (user level, starts at login)"
		if !strings.Contains(installed.Stdout, want) {
			t.Errorf("install stdout does not contain %q:\n%s", want, installed.Stdout)
		}
		if !strings.Contains(installed.Stdout, "peers-relay start") ||
			strings.Contains(installed.Stdout, "sudo peers-relay start") {
			t.Errorf("the user-level start command is not the account's:\n%s", installed.Stdout)
		}
	})

	t.Run("REQ-broker-config-120", func(t *testing.T) {
		exec := relayInstallUnitProperty(t, account, "ExecStart", relayUnitName)
		if !strings.Contains(exec, releaseRelay+" run") {
			t.Errorf("the relay ExecStart does not run the peers-relay link:\n%s", exec)
		}
		for _, flag := range []string{"--system", "--user"} {
			if strings.Contains(exec, flag) {
				t.Errorf("the relay ExecStart carries the level flag %s:\n%s", flag, exec)
			}
		}
	})

	t.Run("REQ-relay-063", func(t *testing.T) {
		wantUID := syscontainer.AccountUID(t, account)
		for _, path := range []string{files.Config, files.Users} {
			uid, _, mode := fileOwnerAndMode(t, path)
			if uid != wantUID {
				t.Errorf("%s owner = %d, want the account's uid %d", path, uid, wantUID)
			}
			if mode != 0o600 {
				t.Errorf("%s mode = %#o, want 0600", path, mode)
			}
		}
	})

	t.Run("REQ-relay-028", func(t *testing.T) {
		pid, running := relayMainPID(t, account)
		if !running {
			t.Fatalf("the relay service reports no main process")
		}
		if exe := relayInstallProcessExe(t, pid); exe != releaseBinary {
			t.Errorf("the relay's main process runs %s, want the installed %s", exe, releaseBinary)
		}
		status, ok := readRelayStatus(t, account)
		if !ok {
			t.Fatalf("the relay wrote no status record")
		}
		if status.TLS != "self_signed" {
			t.Errorf("the relay status record names TLS mode %q, want self_signed", status.TLS)
		}

		key := issueRelayKey(t, account, "relayuser")
		startRegisteringBroker(t, account, relayInstallBrokerListen, relayEntry{
			Name:            "relay",
			Address:         relayInstallDefaultAddress,
			APIKey:          key,
			TrustSelfSigned: true,
		})
		waitRelayState(t, account, "relay", "registered", "")
		relayInstallWaitRegistration(t, account)
	})

	t.Run("REQ-broker-config-090", func(t *testing.T) {
		broker := runWithEnv(t, account, env, releaseBroker, "install")
		if broker.ExitCode != 0 {
			t.Fatalf("installing the Broker service as %s: exit %d\nstdout: %s\nstderr: %s",
				account, broker.ExitCode, strings.TrimSpace(broker.Stdout), strings.TrimSpace(broker.Stderr))
		}

		brokerConfig := brokerConfigFile(t, account)
		brokerData := filepath.Join(accountHome(t, account), ".peers")
		for _, path := range []string{files.Config, files.Users} {
			if path == brokerConfig {
				t.Errorf("the relay file %s is the Broker's configuration file", path)
			}
			if filepath.Dir(path) != filepath.Dir(brokerConfig) {
				t.Errorf("the relay file %s does not lie in the level's configuration directory %s",
					path, filepath.Dir(brokerConfig))
			}
		}
		if files.DataDir == brokerData {
			t.Errorf("the relay data directory is the Broker's data directory %s", brokerData)
		}
		if !strings.HasPrefix(files.DataDir, brokerData+string(os.PathSeparator)) {
			t.Errorf("the relay data directory %s does not lie under the level's data directory %s",
				files.DataDir, brokerData)
		}
		if _, err := os.Stat(files.DataDir); err != nil {
			t.Errorf("the relay data directory %s: %v", files.DataDir, err)
		}
	})
}

// TestRelayServiceInstallUserLevelOtherBroker checks that a plain service
// install as another ordinary account installs the Broker service only, not a
// relay service, at that account's level. It stands for the second host of the
// REQ-broker-config-080 acceptance.
func TestRelayServiceInstallUserLevelOtherBroker(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsUser("other"))
		return
	}

	const account = "other"
	env := relayInstallStartUserManager(t, account)
	setConfigKeys(t, account, brokerConfigFile(t, account),
		map[string]string{"broker.listen": relayInstallSecondBrokerListen})
	broker := runWithEnv(t, account, env, releaseBroker, "install")
	if broker.ExitCode != 0 {
		t.Fatalf("service install as %s: exit %d\nstdout: %s\nstderr: %s",
			account, broker.ExitCode, strings.TrimSpace(broker.Stdout), strings.TrimSpace(broker.Stderr))
	}
	if !relayInstallUnitKnown(t, account, "peers.service") {
		t.Errorf("service install without --relay installed no Broker service for %s", account)
	}
	if got := relayInstallUnitProperty(t, account, "ActiveState", "peers.service"); got != "active" {
		t.Errorf("the %s Broker service ActiveState = %q, want %q", account, got, "active")
	}
	if relayInstallUnitKnown(t, account, relayUnitName) {
		t.Errorf("service install without --relay installed a relay service for %s", account)
	}
	if _, err := os.Stat(relayFilesFor(t, account).Unit); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the %s relay unit exists after an install without --relay: %v", account, err)
	}
}

// TestRelayServiceInstallSystemLevel checks installing the relay service as
// root: it runs at the system level as the relay account, accepts a Broker's
// registration, creates only the relay group and grants the admin group
// nothing on its files.
func TestRelayServiceInstallSystemLevel(t *testing.T) {
	if !syscontainer.InContainer() {
		// This test checks that the installation creates the relay group, so it
		// runs in the image built without the account and group.
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-135"), syscontainer.WithoutRelayAccount())
		return
	}

	version := relayInstallVersion(t, "root", nil)
	files := relayFilesFor(t, "root")

	if res := runWithEnv(t, "root", nil, "getent", "group", systemAdminGroup); res.ExitCode == 0 {
		t.Fatalf("the image already has a group %s before any installation:\n%s", systemAdminGroup, res.Stdout)
	}
	groupsBefore := mustRun(t, "root", nil, "getent", "group").Stdout

	// The system relay generates its self-signed certificate in its data
	// directory, which the unit lets it write.
	configureRelayV2(t, "root", relayInstallDefaultAddress)

	installed := runWithEnv(t, "root", nil, releaseRelay, "install")
	if installed.ExitCode != 0 {
		t.Fatalf("peers-relay install as root: exit %d\nstdout: %s\nstderr: %s",
			installed.ExitCode, strings.TrimSpace(installed.Stdout), strings.TrimSpace(installed.Stderr))
	}
	waitRelayRunning(t, "root", version)

	t.Run("REQ-broker-config-080", func(t *testing.T) {
		relayInstallAssertNoBrokerService(t, "root")

		key := issueRelayKey(t, "root", "relayadmin")
		startRegisteringBroker(t, "peer", relayInstallBrokerListen, relayEntry{
			Name:            "relay",
			Address:         relayInstallDefaultAddress,
			APIKey:          key,
			TrustSelfSigned: true,
		})
		waitRelayState(t, "peer", "relay", "registered", "")
		relayInstallWaitRegistration(t, "root")
	})

	t.Run("REQ-broker-config-088", func(t *testing.T) {
		want := "peers " + version + " relay service installed (system level, starts at boot)"
		if !strings.Contains(installed.Stdout, want) {
			t.Errorf("install stdout does not contain %q:\n%s", want, installed.Stdout)
		}
		if !strings.Contains(installed.Stdout, "sudo peers-relay start") {
			t.Errorf("the system-level start command does not name sudo:\n%s", installed.Stdout)
		}
		if _, running := relayMainPID(t, "root"); !running {
			t.Errorf("the system-level relay service is not running")
		}
	})

	t.Run("REQ-broker-config-124", func(t *testing.T) {
		groupsAfter := mustRun(t, "root", nil, "getent", "group").Stdout
		added := addedGroupLines(groupsBefore, groupsAfter)
		if len(added) != 1 || !strings.HasPrefix(added[0], "peers-relay:") {
			t.Errorf("the group list gained %q, want only the relay group", added)
		}
		relayUID, relayGID := accountIDs(t, "peers-relay")
		if relayUID == 0 {
			t.Fatalf("the relay account has user id 0")
		}
		groupLine := mustRun(t, "root", nil, "getent", "group", "peers-relay").Stdout
		fields := strings.Split(strings.TrimSpace(groupLine), ":")
		if len(fields) < 4 || fields[2] != strconv.Itoa(relayGID) {
			t.Errorf("the relay account's primary group is not the relay group: %q", groupLine)
		}
		if len(fields) >= 4 && fields[3] != "" {
			t.Errorf("the relay group lists members %q, want only the account's primary group", fields[3])
		}
		for _, path := range []string{files.Config, files.Users} {
			uid, gid, mode := fileOwnerAndMode(t, path)
			if uid != 0 || int(gid) != relayGID || mode != 0o640 {
				t.Errorf("%s is %d:%d with mode %#o, want 0:%d with mode 0640", path, uid, gid, mode, relayGID)
			}
		}
	})

	t.Run("REQ-broker-config-120", func(t *testing.T) {
		exec := relayInstallUnitProperty(t, "root", "ExecStart", relayUnitName)
		if !strings.Contains(exec, releaseRelay+" run") {
			t.Errorf("the relay ExecStart does not run the peers-relay link:\n%s", exec)
		}
		for _, flag := range []string{"--system", "--user"} {
			if strings.Contains(exec, flag) {
				t.Errorf("the relay ExecStart carries the level flag %s:\n%s", flag, exec)
			}
		}
	})

	t.Run("REQ-relay-062", func(t *testing.T) {
		relayUID, relayGID := accountIDs(t, "peers-relay")
		for _, path := range []string{files.Config, files.Users} {
			uid, gid, mode := fileOwnerAndMode(t, path)
			if uid != 0 || int(gid) != relayGID || mode != 0o640 {
				t.Errorf("%s is %d:%d with mode %#o, want 0:%d with mode 0640", path, uid, gid, mode, relayGID)
			}
		}
		if uid, gid, mode := fileOwnerAndMode(t, files.DataDir); int(uid) != relayUID || int(gid) != relayGID || mode != 0o700 {
			t.Errorf("%s is %d:%d with mode %#o, want %d:%d with mode 0700",
				files.DataDir, uid, gid, mode, relayUID, relayGID)
		}

		// The admin group exists only with the Broker service installed.
		installSystemService(t)
		mustRun(t, "root", nil, "usermod", "-aG", systemAdminGroup, "other")
		line := mustRun(t, "root", nil, "getent", "group", systemAdminGroup).Stdout
		if !strings.Contains(line, "other") {
			t.Fatalf("other is not in group %s after usermod:\n%s", systemAdminGroup, line)
		}
		for _, path := range []string{files.Config, files.Users} {
			if res := runWithEnv(t, "other", nil, "cat", path); res.ExitCode == 0 {
				t.Errorf("an admin-group member read %s:\n%s", path, res.Stdout)
			}
			if res := runWithEnv(t, "other", nil, "sh", "-c", "printf x >> "+path); res.ExitCode == 0 {
				t.Errorf("an admin-group member wrote %s", path)
			}
		}
	})

	t.Run("REQ-broker-config-090", func(t *testing.T) {
		brokerData := "/var/lib/peers"
		for _, path := range []string{files.Config, files.Users} {
			if path == systemConfigPath {
				t.Errorf("the relay file %s is the Broker's configuration file", path)
			}
			if filepath.Dir(path) != filepath.Dir(systemConfigPath) {
				t.Errorf("the relay file %s does not lie in the level's configuration directory %s",
					path, filepath.Dir(systemConfigPath))
			}
		}
		relayUID, relayGID := accountIDs(t, "peers-relay")
		if files.DataDir == brokerData || strings.HasPrefix(files.DataDir, brokerData+string(os.PathSeparator)) {
			t.Errorf("the relay data directory %s lies in the Broker's data directory %s", files.DataDir, brokerData)
		}
		if uid, gid, mode := fileOwnerAndMode(t, files.DataDir); int(uid) != relayUID || int(gid) != relayGID || mode != 0o700 {
			t.Errorf("%s is %d:%d with mode %#o, want %d:%d with mode 0700",
				files.DataDir, uid, gid, mode, relayUID, relayGID)
		}
		runtimeDir := "/run/peers-relay"
		if uid, gid, mode := fileOwnerAndMode(t, runtimeDir); int(uid) != relayUID || int(gid) != relayGID || mode != 0o700 {
			t.Errorf("%s is %d:%d with mode %#o, want %d:%d with mode 0700",
				runtimeDir, uid, gid, mode, relayUID, relayGID)
		}
		if res := runWithEnv(t, "peers-relay", nil, "ls", brokerData); res.ExitCode == 0 {
			t.Errorf("the relay account listed the Broker's data directory %s:\n%s", brokerData, res.Stdout)
		}
	})

	// This subtest removes the relay account, so it runs after every subtest
	// that needs the account or the relay.
	t.Run("REQ-broker-config-089", func(t *testing.T) {
		pid, running := relayMainPID(t, "root")
		if !running {
			t.Fatalf("the system relay service reports no main process")
		}
		relayUID, relayGID := accountIDs(t, "peers-relay")
		if relayUID == 0 {
			t.Fatalf("the relay account has user id 0")
		}
		if uid := relayInstallProcessUID(t, pid); uid != relayUID {
			t.Errorf("the system relay's main process runs as uid %d, want the relay account's %d", uid, relayUID)
		}
		if gid := relayInstallProcessGID(t, pid); gid != relayGID {
			t.Errorf("the system relay's main process runs with gid %d, want the relay group's %d", gid, relayGID)
		}
		for _, field := range []string{"CapEff", "CapPrm"} {
			if got := relayInstallProcessCapability(t, pid, field); got != relayInstallBindCapability {
				t.Errorf("%s of the relay process = %#x, want only CAP_NET_BIND_SERVICE (%#x)",
					field, got, relayInstallBindCapability)
			}
		}

		// A port below 1024 is what the capability is for: the restarted relay
		// must listen on 443, and the process doing it must still be the relay
		// account's.
		setRelayConfig(t, "root", map[string]string{"relay.listen": ":443"})
		res := runWithEnv(t, "root", nil, releaseRelay, "restart")
		if res.ExitCode != 0 {
			t.Fatalf("peers-relay restart after relay.listen :443: exit %d\nstdout: %s\nstderr: %s",
				res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		var restarted int
		harness.Eventually(t, relayReadyBound, "the restarted relay to listen on port 443", func() (bool, string) {
			current, running := relayMainPID(t, "root")
			if !running || current == 0 {
				return false, "the service manager reports no relay main process"
			}
			if current == pid {
				return false, fmt.Sprintf("relay MainPID is still %d", pid)
			}
			conn, err := net.DialTimeout("tcp", "127.0.0.1:443", time.Second)
			if err != nil {
				return false, err.Error()
			}
			_ = conn.Close()
			restarted = current
			return true, ""
		})
		if uid := relayInstallProcessUID(t, restarted); uid != relayUID {
			t.Errorf("the relay listening on port 443 runs as uid %d, want the relay account's %d", uid, relayUID)
		}
		for _, field := range []string{"CapEff", "CapPrm"} {
			if got := relayInstallProcessCapability(t, restarted, field); got != relayInstallBindCapability {
				t.Errorf("%s of the relay listening on port 443 = %#x, want only CAP_NET_BIND_SERVICE (%#x)",
					field, got, relayInstallBindCapability)
			}
		}

		// The definition keeps running the relay as the relay account, so the
		// start must refuse when that account no longer exists.
		if res := runWithEnv(t, "root", nil, releaseRelay, "stop"); res.ExitCode != 0 {
			t.Fatalf("peers-relay stop before removing the relay account: exit %d\nstdout: %s\nstderr: %s",
				res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		harness.Eventually(t, relayReadyBound, "the relay service to stop", func() (bool, string) {
			current, running := relayMainPID(t, "root")
			return !running, fmt.Sprintf("relay MainPID = %d", current)
		})
		if res := runWithEnv(t, "root", nil, "userdel", "peers-relay"); res.ExitCode != 0 {
			t.Fatalf("removing the relay account: exit %d\nstdout: %s\nstderr: %s",
				res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}

		res = runWithEnv(t, "root", nil, releaseRelay, "start")
		if res.ExitCode == 0 {
			t.Fatalf("peers-relay start succeeded with no relay account\nstdout: %s\nstderr: %s",
				strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		want := "cannot start the service: the relay account peers-relay does not exist; run sudo peers-relay install to create it"
		if combined := res.Stdout + res.Stderr; !strings.Contains(combined, want) {
			t.Errorf("the refusal does not state that the relay account is missing and that installing creates it:\n%s", combined)
		}
		if current, running := relayMainPID(t, "root"); running {
			t.Errorf("the relay runs with MainPID %d after a start that failed for the missing account", current)
		}
		if conn, err := net.DialTimeout("tcp", "127.0.0.1:443", time.Second); err == nil {
			_ = conn.Close()
			t.Errorf("a process listens on port 443 after a start that failed for the missing account")
		}
	})
}

// TestRelayServiceInstallWithoutCertificate checks REQ-broker-config-123 at
// both levels: an install without a certificate leaves the relay known and
// disabled, and setting the items and running the printed start command brings
// it up and lets a Broker register.
func TestRelayServiceInstallWithoutCertificate(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-088"))
		return
	}

	t.Run("REQ-broker-config-123 user level", func(t *testing.T) {
		const account = "peer"
		env := relayInstallStartUserManager(t, account)
		version := relayInstallVersion(t, account, env)
		files := relayFilesFor(t, account)

		installed := runWithEnv(t, account, env, releaseRelay, "install")
		if installed.ExitCode != 0 {
			t.Fatalf("peers-relay install as %s: exit %d\nstdout: %s\nstderr: %s",
				account, installed.ExitCode, strings.TrimSpace(installed.Stdout), strings.TrimSpace(installed.Stderr))
		}
		relayInstallAssertInstalledNotStarted(t, account, files, installed.Stdout)
		relayInstallAssertGeneratedFileOwnerAndMode(t, account, files)

		setRelayConfig(t, account, map[string]string{
			"relay.address": relayInstallAltAddress,
			"relay.tls":     "self_signed",
			"relay.listen":  relayInstallAltAddress,
		})

		started := relayInstallRunPrintedStart(t, account, env, installed.Stdout)
		if started.ExitCode != 0 {
			t.Fatalf("the printed start command as %s: exit %d\nstdout: %s\nstderr: %s",
				account, started.ExitCode, strings.TrimSpace(started.Stdout), strings.TrimSpace(started.Stderr))
		}
		if want := "The user-level relay service has started.\n"; started.Stdout != want {
			t.Errorf("start stdout = %q, want %q", started.Stdout, want)
		}
		waitRelayRunning(t, account, version)

		key := issueRelayKey(t, account, "relayuser")
		startRegisteringBroker(t, account, relayInstallBrokerListen, relayEntry{
			Name:            "relay",
			Address:         relayInstallAltAddress,
			APIKey:          key,
			TrustSelfSigned: true,
		})
		waitRelayState(t, account, "relay", "registered", "")
		relayInstallWaitRegistration(t, account)
	})

	t.Run("REQ-broker-config-123 system level", func(t *testing.T) {
		version := relayInstallVersion(t, "root", nil)
		files := relayFilesFor(t, "root")

		installed := runWithEnv(t, "root", nil, releaseRelay, "install")
		if installed.ExitCode != 0 {
			t.Fatalf("peers-relay install as root: exit %d\nstdout: %s\nstderr: %s",
				installed.ExitCode, strings.TrimSpace(installed.Stdout), strings.TrimSpace(installed.Stderr))
		}
		relayInstallAssertInstalledNotStarted(t, "root", files, installed.Stdout)
		relayInstallAssertGeneratedFileOwnerAndMode(t, "root", files)

		configureRelayV2(t, "root", relayInstallDefaultAddress)

		started := relayInstallRunPrintedStart(t, "root", nil, installed.Stdout)
		if started.ExitCode != 0 {
			t.Fatalf("the printed start command as root: exit %d\nstdout: %s\nstderr: %s",
				started.ExitCode, strings.TrimSpace(started.Stdout), strings.TrimSpace(started.Stderr))
		}
		if want := "The system-level relay service has started.\n"; started.Stdout != want {
			t.Errorf("start stdout = %q, want %q", started.Stdout, want)
		}
		waitRelayRunning(t, "root", version)

		key := issueRelayKey(t, "root", "relayadmin")
		startRegisteringBroker(t, "peer", relayInstallBrokerListen, relayEntry{
			Name:            "relay",
			Address:         relayInstallDefaultAddress,
			APIKey:          key,
			TrustSelfSigned: true,
		})
		waitRelayState(t, "peer", "relay", "registered", "")
		relayInstallWaitRegistration(t, "root")
	})
}

// TestRelayServiceListenPortSystemLevel checks REQ-relay-067 at system level:
// with relay.listen unset the relay binds 17444, and after the item names
// another port and the service restarts, the relay listens there and a Broker
// whose entry names that port registers.
func TestRelayServiceListenPortSystemLevel(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-088"))
		return
	}

	version := relayInstallVersion(t, "root", nil)
	configureRelayV2(t, "root", relayInstallDefaultAddress)

	installed := runWithEnv(t, "root", nil, releaseRelay, "install")
	if installed.ExitCode != 0 {
		t.Fatalf("peers-relay install as root: exit %d\nstdout: %s\nstderr: %s",
			installed.ExitCode, strings.TrimSpace(installed.Stdout), strings.TrimSpace(installed.Stderr))
	}
	waitRelayRunning(t, "root", version)

	t.Run("REQ-relay-067", func(t *testing.T) {
		status, ok := readRelayStatus(t, "root")
		if !ok {
			t.Fatalf("the relay wrote no status record")
		}
		if !strings.Contains(status.Listen, "17444") {
			t.Errorf("the relay status record names listen %q, want the default port 17444", status.Listen)
		}
		relayInstallWaitListening(t, relayInstallDefaultAddress)

		setRelayConfig(t, "root", map[string]string{
			"relay.listen":  relayInstallMovedAddress,
			"relay.address": relayInstallMovedAddress,
		})
		restarted := runWithEnv(t, "root", nil, releaseRelay, "restart")
		if restarted.ExitCode != 0 {
			t.Fatalf("peers-relay restart as root: exit %d\nstdout: %s\nstderr: %s",
				restarted.ExitCode, strings.TrimSpace(restarted.Stdout), strings.TrimSpace(restarted.Stderr))
		}
		waitRelayRunning(t, "root", version)

		status, ok = readRelayStatus(t, "root")
		if !ok {
			t.Fatalf("the relay wrote no status record after the restart")
		}
		if !strings.Contains(status.Listen, "17446") {
			t.Errorf("the relay status record names listen %q, want the configured 17446", status.Listen)
		}
		relayInstallWaitListening(t, relayInstallMovedAddress)

		key := issueRelayKey(t, "root", "relayadmin")
		startRegisteringBroker(t, "peer", relayInstallBrokerListen, relayEntry{
			Name:            "relay",
			Address:         relayInstallMovedAddress,
			APIKey:          key,
			TrustSelfSigned: true,
		})
		waitRelayState(t, "peer", "relay", "registered", "")
		relayInstallWaitRegistration(t, "root")
	})
}

// relayInstallVersion returns the version the installed peers binary reports.
func relayInstallVersion(t *testing.T, account string, env []string) string {
	t.Helper()

	res := mustRun(t, account, env, syscontainer.PeersBinary(), "--version")
	fields := strings.Fields(res.Stdout)
	if len(fields) != 2 || fields[0] != "peers" {
		t.Fatalf("peers --version as %s printed %q, want \"peers <version>\"",
			account, strings.TrimSpace(res.Stdout))
	}
	return fields[1]
}

// relayInstallStartUserManager waits for account's systemd user manager, which
// linger starts at boot, and returns the environment that reaches it.
func relayInstallStartUserManager(t *testing.T, account string) []string {
	t.Helper()

	uid := syscontainer.AccountUID(t, account)
	waitUserManager(t, uid)
	return relayUserEnv(t, account)
}

// relayInstallSystemctl runs systemctl at account's level; root is the system
// level and every other account its user level.
func relayInstallSystemctl(t *testing.T, account string, args ...string) syscontainer.Result {
	t.Helper()

	if account != "root" {
		args = append([]string{"--user"}, args...)
	}
	return runWithEnv(t, account, relayUserEnv(t, account), "systemctl", args...)
}

// relayInstallUnitKnown reports whether the service manager at account's level
// knows unit.
func relayInstallUnitKnown(t *testing.T, account, unit string) bool {
	t.Helper()
	return relayInstallSystemctl(t, account, "cat", unit).ExitCode == 0
}

// relayInstallUnitProperty returns one property of a unit the service manager
// at account's level knows.
func relayInstallUnitProperty(t *testing.T, account, property, unit string) string {
	t.Helper()

	res := relayInstallSystemctl(t, account, "show", "--property", property, "--value", unit)
	if res.ExitCode != 0 {
		t.Fatalf("systemctl show %s of %s at the %s level: exit %d\nstderr: %s",
			property, unit, relayInstallLevel(account), res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	return strings.TrimSpace(res.Stdout)
}

// relayInstallAssertNoBrokerService checks that no Broker service is installed
// at account's level.
func relayInstallAssertNoBrokerService(t *testing.T, account string) {
	t.Helper()

	if relayInstallUnitKnown(t, account, "peers.service") {
		t.Errorf("the Broker service is installed at the %s level", relayInstallLevel(account))
	}
	path := filepath.Join(accountHome(t, account), ".config", "systemd", "user", "peers.service")
	if account == "root" {
		path = filepath.Join("/etc/systemd/system", "peers.service")
	}
	if _, err := os.Stat(path); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the Broker unit %s exists at the %s level: %v", path, relayInstallLevel(account), err)
	}
}

// relayInstallAssertInstalledNotStarted checks the install without a
// certificate: the unit is known and disabled, no relay runs, and the output
// closes with the two lines of design-service "Worked Example".
func relayInstallAssertInstalledNotStarted(t *testing.T, account string, files relayFiles, stdout string) {
	t.Helper()

	if !relayInstallUnitKnown(t, account, relayUnitName) {
		t.Errorf("the service manager at the %s level does not know %s", relayInstallLevel(account), relayUnitName)
	}
	if res := relayInstallSystemctl(t, account, "is-enabled", relayUnitName); strings.TrimSpace(res.Stdout) != "disabled" {
		t.Errorf("systemctl is-enabled %s at the %s level = %q (exit %d), want disabled",
			relayUnitName, relayInstallLevel(account), strings.TrimSpace(res.Stdout), res.ExitCode)
	}
	if pid, running := relayMainPID(t, account); running {
		t.Errorf("a relay process runs with pid %d after an install without a certificate", pid)
	}
	if _, ok := readRelayStatus(t, account); ok {
		t.Errorf("a relay status record exists after an install without a certificate")
	}

	sudo := ""
	if account == "root" {
		sudo = "sudo "
	}
	want := "The relay service was not started: " + files.Config + " does not set relay.address.\n" +
		"Set relay.address there to the host:port Brokers use to reach this relay, then run " + sudo + "peers-relay start.\n"
	if !strings.HasSuffix(stdout, want) {
		t.Errorf("the install output does not end with %q:\n%s", want, stdout)
	}
}

// relayInstallAssertGeneratedFileOwnerAndMode checks the two files the install
// generates: they belong to the level's account and are mode 0600.
func relayInstallAssertGeneratedFileOwnerAndMode(t *testing.T, account string, files relayFiles) {
	t.Helper()

	wantUID := uint32(0)
	wantGID := uint32(0)
	wantMode := os.FileMode(0o600)
	var relayUID, relayGID int
	if account == "root" {
		relayUID, relayGID = accountIDs(t, "peers-relay")
		if relayUID == 0 {
			t.Fatalf("the relay account has user id 0")
		}
		wantGID = uint32(relayGID)
		wantMode = 0o640
	} else {
		wantUID = syscontainer.AccountUID(t, account)
	}
	for _, path := range []string{files.Config, files.Users} {
		uid, gid, mode := fileOwnerAndMode(t, path)
		if uid != wantUID {
			t.Errorf("%s owner = %d, want %d", path, uid, wantUID)
		}
		if account == "root" && gid != wantGID {
			t.Errorf("%s group = %d, want %d", path, gid, wantGID)
		}
		if mode != wantMode {
			t.Errorf("%s mode = %#o, want %#o", path, mode, wantMode)
		}
	}
	if account == "root" {
		uid, gid, mode := fileOwnerAndMode(t, files.DataDir)
		if int(uid) != relayUID || int(gid) != relayGID {
			t.Errorf("%s is owned by %d:%d, want %d:%d", files.DataDir, uid, gid, relayUID, relayGID)
		}
		if mode != 0o700 {
			t.Errorf("%s mode = %#o, want 0700", files.DataDir, mode)
		}
	}
}

// relayInstallRunPrintedStart runs the start command the relay install summary
// printed, as account.
func relayInstallRunPrintedStart(t *testing.T, account string, env []string, output string) syscontainer.Result {
	t.Helper()

	prog, args := printedCommandArgs(t, summaryValue(t, output, "start:"))
	name := releaseBinary
	switch prog {
	case brokerProgram:
		name = releaseBroker
	case relayProgram:
		name = releaseRelay
	}
	return runWithEnv(t, account, env, name, args...)
}

// relayInstallWaitRegistration waits until the relay's status record counts a
// registration.
func relayInstallWaitRegistration(t *testing.T, account string) {
	t.Helper()

	harness.Eventually(t, relayStateBound, "the relay status record to count a registration", func() (bool, string) {
		status, ok := readRelayStatus(t, account)
		if !ok {
			return false, "no status record"
		}
		return status.Registrations >= 1, fmt.Sprintf("registrations = %d", status.Registrations)
	})
}

// relayInstallWaitListening waits until a TCP connection to address succeeds.
func relayInstallWaitListening(t *testing.T, address string) {
	t.Helper()

	harness.Eventually(t, relayStateBound, "the relay to listen on "+address, func() (bool, string) {
		conn, err := net.DialTimeout("tcp", address, 2*time.Second)
		if err != nil {
			return false, err.Error()
		}
		_ = conn.Close()
		return true, ""
	})
}

// relayInstallProcessExe returns the executable a process runs, read from
// /proc.
func relayInstallProcessExe(t *testing.T, pid int) string {
	t.Helper()

	target, err := os.Readlink(fmt.Sprintf("/proc/%d/exe", pid))
	if err != nil {
		t.Fatalf("reading the executable of pid %d: %v", pid, err)
	}
	return target
}

// relayInstallProcessUID returns a process's real user id, read from /proc.
func relayInstallProcessUID(t *testing.T, pid int) int {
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
		uid, err := strconv.Atoi(fields[0])
		if err != nil {
			t.Fatalf("parsing the uid of pid %d: %v", pid, err)
		}
		return uid
	}
	t.Fatalf("pid %d has no Uid line", pid)
	return 0
}

// relayInstallProcessGID returns a process's real group id, read from /proc.
func relayInstallProcessGID(t *testing.T, pid int) int {
	t.Helper()

	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		t.Fatalf("reading the status of pid %d: %v", pid, err)
	}
	for _, line := range strings.Split(string(data), "\n") {
		value, ok := strings.CutPrefix(line, "Gid:")
		if !ok {
			continue
		}
		fields := strings.Fields(value)
		if len(fields) == 0 {
			break
		}
		gid, err := strconv.Atoi(fields[0])
		if err != nil {
			t.Fatalf("parsing the gid of pid %d: %v", pid, err)
		}
		return gid
	}
	t.Fatalf("pid %d has no Gid line", pid)
	return 0
}

// relayInstallProcessCapability returns one capability set of a process, such
// as CapEff or CapPrm, read from /proc/<pid>/status and parsed as a bit mask.
func relayInstallProcessCapability(t *testing.T, pid int, field string) uint64 {
	t.Helper()

	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		t.Fatalf("reading the status of pid %d: %v", pid, err)
	}
	for _, line := range strings.Split(string(data), "\n") {
		value, ok := strings.CutPrefix(line, field+":")
		if !ok {
			continue
		}
		got, err := strconv.ParseUint(strings.TrimSpace(value), 16, 64)
		if err != nil {
			t.Fatalf("parsing %s of pid %d: %v", field, pid, err)
		}
		return got
	}
	t.Fatalf("pid %d has no %s line", pid, field)
	return 0
}

// addedGroupLines returns the lines of after that before does not hold.
func addedGroupLines(before, after string) []string {
	known := make(map[string]bool)
	for _, line := range strings.Split(strings.TrimSpace(before), "\n") {
		known[line] = true
	}
	var added []string
	for _, line := range strings.Split(strings.TrimSpace(after), "\n") {
		if line != "" && !known[line] {
			added = append(added, line)
		}
	}
	return added
}

func relayInstallLevel(account string) string {
	if account == "root" {
		return "system"
	}
	return "user"
}

// TestRelayDefaultPortSystemLevel checks REQ-relay-067's derived listen port
// and the REQ-relay-110 and REQ-relay-111 acceptance: a system relay whose
// relay.address names no port listens on port 443, a port-less relay entry is
// stored and reported with port 443, and text for people writes it without the
// port.
func TestRelayDefaultPortSystemLevel(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-088"))
		return
	}

	const (
		account   = "peer"
		host      = "127.0.0.1"
		canonical = "127.0.0.1:443"
	)
	exe := syscontainer.PeersBinary()
	env := relayUserEnv(t, account)

	version := relayInstallVersion(t, "root", nil)
	configureRelayV2(t, "root", host)

	installed := runWithEnv(t, "root", nil, releaseRelay, "install")
	if installed.ExitCode != 0 {
		t.Fatalf("peers-relay install as root: exit %d\nstdout: %s\nstderr: %s",
			installed.ExitCode, strings.TrimSpace(installed.Stdout), strings.TrimSpace(installed.Stderr))
	}
	waitRelayRunning(t, "root", version)

	key := issueRelayKey(t, "root", "relayadmin")
	syscontainer.StartUserBroker(t, account)

	t.Run("REQ-relay-067", func(t *testing.T) {
		status, ok := readRelayStatus(t, "root")
		if !ok {
			t.Fatalf("the relay wrote no status record")
		}
		if !strings.HasSuffix(status.Listen, ":443") {
			t.Errorf("the relay status record names listen %q, want port 443", status.Listen)
		}
		relayInstallWaitListening(t, canonical)
	})

	t.Run("REQ-relay-110", func(t *testing.T) {
		added := runWithStdin(t, account, env, key+"\n", exe,
			"relay", "add", "r", "--address", host, "--key-file", "-", "--trust-self-signed")
		if added.ExitCode != 0 {
			t.Fatalf("relay add: exit %d\nstdout: %s\nstderr: %s", added.ExitCode, added.Stdout, added.Stderr)
		}
		want := fmt.Sprintf("Added relay entry r (%s) to the user-level Broker's relay entries file %s.", host, brokerRelaysFile(t, account))
		if !strings.Contains(added.Stdout, want) {
			t.Errorf("peers relay add output = %q, want it to contain %q", added.Stdout, want)
		}
		if got := relayDefaultPortConfigGet(t, account, env, "relays.r.address"); got != canonical {
			t.Errorf("relays.r.address = %q, want %q", got, canonical)
		}
		// peers-broker config get normalizes; the stored file is read directly too.
		data, readErr := os.ReadFile(brokerRelaysFile(t, account))
		if readErr != nil {
			t.Fatalf("read the Broker relay entries file: %v", readErr)
		}
		if !strings.Contains(string(data), "address: 127.0.0.1:443") {
			t.Errorf("the Broker relay entries file does not store address: 127.0.0.1:443:\n%s", data)
		}
		waitRelayState(t, account, "r", "registered", "")
		before := relayDefaultPortAdvertised(t, account, env)
		mustRun(t, account, env, exe, "relay", "change", "r", "--address", canonical)
		if got := relayDefaultPortConfigGet(t, account, env, "relays.r.address"); got != canonical {
			t.Errorf("relays.r.address after the change = %q, want %q", got, canonical)
		}
		if after := relayDefaultPortAdvertised(t, account, env); after != before {
			t.Errorf("the relay address changed from %q to %q", before, after)
		}
	})

	t.Run("REQ-relay-111", func(t *testing.T) {
		listed := mustRun(t, account, env, exe, "relay", "list")
		if got := relayDefaultPortField(t, listed.Stdout, "r", "ADDRESS"); got != host {
			t.Errorf("peers relay list ADDRESS = %q, want %q", got, host)
		}

		status := mustRun(t, account, env, releaseBroker, "status")
		if got := relayDefaultPortField(t, status.Stdout, "r", "ADDRESS"); got != host {
			t.Errorf("the Relays table ADDRESS = %q, want %q", got, host)
		}
		advertised := relayDefaultPortAdvertised(t, account, env)
		if !strings.HasPrefix(advertised, "relay://"+canonical+"/") {
			t.Errorf("the advertised relay address = %q, want it to start with relay://%s/", advertised, canonical)
		}

		relayStatus := mustRun(t, "root", nil, releaseRelay, "status")
		found := false
		for _, line := range strings.Split(relayStatus.Stdout, "\n") {
			if !strings.Contains(line, "address:") {
				continue
			}
			found = true
			if !strings.Contains(line, host) || strings.Contains(line, canonical) {
				t.Errorf("the relay service status address line = %q, want %q without the port", line, host)
			}
		}
		if !found {
			t.Errorf("the relay service status has no address line:\n%s", relayStatus.Stdout)
		}

		if got := relayDefaultPortConfigGet(t, account, env, "relays.r.address"); got != canonical {
			t.Errorf("config get relays.r.address = %q, want %q", got, canonical)
		}
	})
}

// relayDefaultPortConfigGet returns the value peers-broker config get prints.
func relayDefaultPortConfigGet(t *testing.T, account string, env []string, key string) string {
	t.Helper()

	// A relay entry's key has no description, so config get prints its value line
	// only.
	out := mustRun(t, account, env, releaseBroker, "config", "get", key).Stdout
	for _, line := range strings.Split(out, "\n") {
		if value, ok := strings.CutPrefix(line, key+" = "); ok {
			return value
		}
	}
	t.Fatalf("config get %s output = %q, want a key = value line", key, out)
	return ""
}

// relayDefaultPortAdvertised returns the relay address advertised through the
// default port, read from peers-broker status.
func relayDefaultPortAdvertised(t *testing.T, account string, env []string) string {
	t.Helper()

	res := mustRun(t, account, env, releaseBroker, "status")
	for _, field := range strings.Fields(res.Stdout) {
		if strings.HasPrefix(field, "relay://127.0.0.1:443/") {
			return field
		}
	}
	t.Fatalf("service status names no relay address relay://127.0.0.1:443/...:\n%s", res.Stdout)
	return ""
}

// relayDefaultPortField returns the column of the table row named name whose
// header is header, in a table command's output.
func relayDefaultPortField(t *testing.T, output, name, header string) string {
	t.Helper()

	index := -1
	for _, line := range strings.Split(output, "\n") {
		fields := strings.Fields(line)
		if index < 0 {
			for i, field := range fields {
				if field == header {
					index = i
					break
				}
			}
			continue
		}
		if len(fields) > index && fields[0] == name {
			return fields[index]
		}
	}
	t.Fatalf("output has no %s cell for row %q:\n%s", header, name, output)
	return ""
}

// runWithStdin runs name with args as account, with stdin as its standard
// input, and returns its result.
func runWithStdin(t *testing.T, account string, env []string, stdin, name string, args ...string) syscontainer.Result {
	t.Helper()

	cmd := syscontainer.Command(account, env, name, args...)
	cmd.Stdin = strings.NewReader(stdin)
	var stdout, stderr strings.Builder
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	res := syscontainer.Result{Stdout: stdout.String(), Stderr: stderr.String()}
	if err == nil {
		return res
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("running %s as %s: %v", name, account, err)
	}
	res.ExitCode = exitErr.ExitCode()
	return res
}
