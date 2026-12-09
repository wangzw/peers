//go:build e2e

package e2e

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/wangzw/peers/test/e2e/syscontainer"
)

const (
	systemUnitPath   = "/etc/systemd/system/peers.service"
	systemConfigPath = "/etc/peers/config.yaml"
	systemSocket     = "/run/peers/broker.sock"
	releaseBinary    = "/usr/local/bin/peers"
	releaseBroker    = "/usr/local/bin/peers-broker"
	releaseRelay     = "/usr/local/bin/peers-relay"
	brokerProgram    = "peers-broker"
	relayProgram     = "peers-relay"
	systemAdminGroup = "peers"
)

// systemBrokerProcs returns the running system Broker processes. A user Broker
// runs the same command without a level flag, so only uid 0 counts.
func systemBrokerProcs() []syscontainer.ProcInfo {
	procs := syscontainer.Pids(brokerProgram, "run")
	system := procs[:0]
	for _, proc := range procs {
		if proc.UID == 0 {
			system = append(system, proc)
		}
	}
	return system
}

// TestServiceInstall checks that service install writes and enables the
// unit and configuration and refuses unsuitable binaries.
func TestServiceInstall(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-096"))
		return
	}

	// The subtests share one container and pass state from one to the next;
	// install is idempotent, but the order cannot change because "existing system
	// configuration is kept" leaves a rewritten file that a later template
	// subtest would fail on.
	t.Run("root without a level flag installs the system installation", func(t *testing.T) {
		res := runCommandAs(t, "root", releaseBroker, "install")
		if res.ExitCode != 0 {
			t.Fatalf("service install as root: exit %d\nstdout: %s\nstderr: %s",
				res.ExitCode, res.Stdout, res.Stderr)
		}
		if want := "Broker service installed (system level, starts at boot)\n"; !strings.Contains(res.Stdout, want) {
			t.Errorf("summary does not report the system installation:\n%s", res.Stdout)
		}
		if content := readFile(t, systemUnitPath); !strings.Contains(content,
			"ExecStart="+releaseBroker+" run --allow-degraded") {
			t.Errorf("the installed unit is not the system one:\n%s", content)
		}
	})

	t.Run("system unit is written and enabled", func(t *testing.T) {
		installSystemService(t)

		content := readFile(t, systemUnitPath)
		for _, want := range []string{
			"ExecStart=" + releaseBroker + " run --allow-degraded",
			"Restart=always",
			"RestartSec=5",
			"NoNewPrivileges=yes",
			"WantedBy=multi-user.target",
		} {
			if !strings.Contains(content, want) {
				t.Errorf("unit file does not contain %q:\n%s", want, content)
			}
		}
		// Sandboxing directives would isolate the paths the helpers reach, so none may
		// be set; the unit's own comment names them, so only uncommented lines count.
		for _, line := range strings.Split(content, "\n") {
			line = strings.TrimSpace(line)
			if line == "" || strings.HasPrefix(line, "#") {
				continue
			}
			for _, directive := range []string{"ProtectHome=", "PrivateTmp=", "ProtectSystem="} {
				if strings.HasPrefix(line, directive) {
					t.Errorf("unit file sets %q, which isolates paths the helpers need:\n%s", line, content)
				}
			}
		}

		uid, _, mode := fileOwnerAndMode(t, systemUnitPath)
		if uid != 0 {
			t.Errorf("unit file owner = %d, want 0", uid)
		}
		if mode != 0o644 {
			t.Errorf("unit file mode = %#o, want 0644", mode)
		}

		enabled := runCommandAs(t, "root", "systemctl", "is-enabled", "peers.service")
		if state := strings.TrimSpace(enabled.Stdout); state != "enabled" {
			t.Errorf("systemctl is-enabled peers.service = %q (exit %d), want %q\nstderr: %s",
				state, enabled.ExitCode, "enabled", enabled.Stderr)
		}

		verify := runCommandAs(t, "root", "systemd-analyze", "verify", systemUnitPath)
		if verify.ExitCode != 0 || verify.Stdout != "" || verify.Stderr != "" {
			t.Errorf("systemd-analyze verify %s: exit %d\nstdout: %s\nstderr: %s",
				systemUnitPath, verify.ExitCode, verify.Stdout, verify.Stderr)
		}
	})

	t.Run("system configuration template is created", func(t *testing.T) {
		installSystemService(t)

		content := readFile(t, systemConfigPath)
		if strings.TrimSpace(content) == "" {
			t.Fatalf("%s is empty", systemConfigPath)
		}
		if !strings.Contains(content, "peers system Broker configuration") {
			t.Errorf("configuration file does not identify itself:\n%s", content)
		}

		uid, gid, mode := fileOwnerAndMode(t, systemConfigPath)
		if uid != 0 {
			t.Errorf("configuration file owner = %d, want 0", uid)
		}
		adminGroup, err := user.LookupGroup(systemAdminGroup)
		if err != nil {
			t.Fatalf("looking up group %s: %v", systemAdminGroup, err)
		}
		wantGID, err := strconv.ParseUint(adminGroup.Gid, 10, 32)
		if err != nil {
			t.Fatalf("parsing gid %q of group %s: %v", adminGroup.Gid, systemAdminGroup, err)
		}
		if uint64(gid) != wantGID {
			t.Errorf("configuration file group = %d, want %s (%d)", gid, systemAdminGroup, wantGID)
		}
		if mode != 0o660 {
			t.Errorf("configuration file mode = %#o, want 0660", mode)
		}
	})

	t.Run("existing system configuration is kept", func(t *testing.T) {
		const existing = "broker:\n  alias: kept\n"
		if err := os.MkdirAll(filepath.Dir(systemConfigPath), 0o755); err != nil {
			t.Fatalf("creating %s: %v", filepath.Dir(systemConfigPath), err)
		}
		if err := os.WriteFile(systemConfigPath, []byte(existing), 0o600); err != nil {
			t.Fatalf("writing %s: %v", systemConfigPath, err)
		}
		if err := os.Chmod(systemConfigPath, 0o600); err != nil {
			t.Fatalf("chmod %s: %v", systemConfigPath, err)
		}
		if err := os.Chown(systemConfigPath, 0, 0); err != nil {
			t.Fatalf("chown %s: %v", systemConfigPath, err)
		}

		installSystemService(t)

		if got := readFile(t, systemConfigPath); got != existing {
			t.Errorf("service install overwrote the existing configuration:\n got: %q\nwant: %q", got, existing)
		}
	})

	t.Run("refuses a binary in the temporary directory", func(t *testing.T) {
		dst := filepath.Join(t.TempDir(), "peers")
		copyBinary(t, dst)

		res := runCommandProgram(t, syscontainer.CommandProgram("root", nil, dst, brokerProgram, "install"))
		if res.ExitCode == 0 {
			t.Fatalf("service install accepted a binary under %s", os.TempDir())
		}
		if !strings.Contains(res.Stderr, "temporary directory") {
			t.Errorf("refusing a temporary-directory binary = exit %d, stderr %q, want a temporary-directory reason",
				res.ExitCode, strings.TrimSpace(res.Stderr))
		}
	})

	t.Run("accepts a binary another account owns", func(t *testing.T) {
		dir := tempDirOutsideTmp(t)
		if err := os.Chown(dir, 2000, 2000); err != nil {
			t.Fatalf("chown %s to other: %v", dir, err)
		}
		if err := os.Chmod(dir, 0o775); err != nil {
			t.Fatalf("chmod %s: %v", dir, err)
		}
		dst := filepath.Join(dir, "peers")
		copyBinary(t, dst)
		if err := os.Chown(dst, 2000, 2000); err != nil {
			t.Fatalf("chown %s to other: %v", dst, err)
		}
		t.Cleanup(func() { removeSystemService(t) })

		res := runCommandProgram(t, syscontainer.CommandProgram("root", nil, dst, brokerProgram, "install"))
		if res.ExitCode != 0 {
			t.Fatalf("service install refused a binary another account owns: exit %d\nstdout: %s\nstderr: %s",
				res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		if content := readFile(t, systemUnitPath); !strings.Contains(content, "ExecStart="+filepath.Join(dir, "peers-broker")+" run --allow-degraded") {
			t.Errorf("the installed unit does not name the binary:\n%s", content)
		}
	})

	t.Run("accepts a group-writable binary", func(t *testing.T) {
		dir := tempDirOutsideTmp(t)
		dst := filepath.Join(dir, "peers")
		copyBinary(t, dst)
		if err := os.Chmod(dst, 0o775); err != nil {
			t.Fatalf("chmod %s: %v", dst, err)
		}
		t.Cleanup(func() { removeSystemService(t) })

		res := runCommandProgram(t, syscontainer.CommandProgram("root", nil, dst, brokerProgram, "install"))
		if res.ExitCode != 0 {
			t.Fatalf("service install refused a group-writable binary: exit %d\nstdout: %s\nstderr: %s",
				res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		if content := readFile(t, systemUnitPath); !strings.Contains(content, "ExecStart="+filepath.Join(dir, "peers-broker")+" run --allow-degraded") {
			t.Errorf("the installed unit does not name the binary:\n%s", content)
		}
	})
}

// TestServiceUnitsVerify checks that the product's user-unit install writes a
// definition that starts the Broker through the program-name link and leaves
// systemd recording the unit as enabled and accepting it.
func TestServiceUnitsVerify(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd)
		return
	}

	peerUID := syscontainer.AccountUID(t, "peer")
	uid := strconv.FormatUint(uint64(peerUID), 10)
	userEnv := []string{
		"XDG_RUNTIME_DIR=/run/user/" + uid,
		"DBUS_SESSION_BUS_ADDRESS=unix:path=/run/user/" + uid + "/bus",
	}

	waitUserManager(t, peerUID)

	install := runWithEnv(t, "peer", userEnv, releaseBroker, "install")
	if install.ExitCode != 0 {
		t.Fatalf("peers-broker install as peer: exit %d\nstdout: %s\nstderr: %s",
			install.ExitCode, strings.TrimSpace(install.Stdout), strings.TrimSpace(install.Stderr))
	}

	assertUserUnitEnabled(t, userEnv)
	assertUserUnitVerifies(t, userEnv)

	unit := readFile(t, userUnitPath(t))
	if want := "ExecStart=" + releaseBroker + " run --allow-degraded"; !strings.Contains(unit, want) {
		t.Errorf("the user-level Broker definition does not start through the link, want %q in:\n%s", want, unit)
	}

	// Start the installed service through the link and wait until the user Broker
	// answers with this build's version, so a definition that cannot start fails.
	if res := runWithEnv(t, "peer", userEnv, releaseBroker, "start"); res.ExitCode != 0 {
		t.Fatalf("peers-broker start as peer: exit %d\nstdout: %s\nstderr: %s",
			res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}
	selfUpdateWaitUserBrokerVersion(t, "peer", relayInstallVersion(t, "peer", userEnv))
}

// TestSystemServiceUninstall checks that service remove stops the
// Broker, deletes the unit and keeps the configuration, and that a second
// removal succeeds.
func TestSystemServiceUninstall(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-096"))
		return
	}

	const configYAML = "broker:\n  alias: kept\n"
	if err := os.MkdirAll(filepath.Dir(systemConfigPath), 0o755); err != nil {
		t.Fatalf("creating %s: %v", filepath.Dir(systemConfigPath), err)
	}
	if err := os.WriteFile(systemConfigPath, []byte(configYAML), 0o600); err != nil {
		t.Fatalf("writing %s: %v", systemConfigPath, err)
	}
	if err := os.Chmod(systemConfigPath, 0o600); err != nil {
		t.Fatalf("chmod %s: %v", systemConfigPath, err)
	}
	if err := os.Chown(systemConfigPath, 0, 0); err != nil {
		t.Fatalf("chown %s: %v", systemConfigPath, err)
	}

	install := syscontainer.RunAsProgram(t, "root", nil, brokerProgram, "install")
	if install.ExitCode != 0 {
		t.Fatalf("service install: exit %d\nstdout: %s\nstderr: %s",
			install.ExitCode, strings.TrimSpace(install.Stdout), strings.TrimSpace(install.Stderr))
	}
	syscontainer.WaitFor(t, "the system Broker socket "+systemSocket, func() bool {
		_, err := os.Stat(systemSocket)
		return err == nil
	})

	res := syscontainer.RunAsProgram(t, "root", nil, brokerProgram, "remove")
	if res.ExitCode != 0 {
		t.Fatalf("service remove: exit %d\nstdout: %s\nstderr: %s",
			res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}

	active := runCommandAs(t, "root", "systemctl", "is-active", "peers.service")
	if state := strings.TrimSpace(active.Stdout); state != "inactive" && state != "failed" {
		t.Errorf("systemctl is-active peers.service = %q after uninstall, want inactive or failed", state)
	}
	if procs := systemBrokerProcs(); len(procs) != 0 {
		t.Errorf("system Broker still runs after uninstall: %v", procs)
	}
	if _, err := os.Stat(systemUnitPath); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("unit file still exists after uninstall: %v", err)
	}
	if got := readFile(t, systemConfigPath); got != configYAML {
		t.Errorf("configuration after uninstall = %q, want %q", got, configYAML)
	}

	again := syscontainer.RunAsProgram(t, "root", nil, brokerProgram, "remove")
	if again.ExitCode != 0 {
		t.Fatalf("second service remove: exit %d\nstdout: %s\nstderr: %s",
			again.ExitCode, strings.TrimSpace(again.Stdout), strings.TrimSpace(again.Stderr))
	}
	if !strings.Contains(again.Stdout, "nothing was removed") {
		t.Errorf("second uninstall stdout = %q, want it to say nothing is installed", again.Stdout)
	}
}

// TestSystemServiceUninstallAfterUnitFileRemoved checks that uninstall stops a
// Broker whose unit file was deleted while systemd still had it running.
func TestSystemServiceUninstallAfterUnitFileRemoved(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-096"))
		return
	}

	t.Cleanup(func() {
		_ = runCommandAs(t, "root", "systemctl", "stop", "peers.service")
		_ = runCommandAs(t, "root", "systemctl", "disable", "peers.service")
		_ = runCommandAs(t, "root", "systemctl", "daemon-reload")
		_ = os.Remove(systemUnitPath)
	})

	install := syscontainer.RunAsProgram(t, "root", nil, brokerProgram, "install")
	if install.ExitCode != 0 {
		t.Fatalf("service install: exit %d\nstdout: %s\nstderr: %s",
			install.ExitCode, strings.TrimSpace(install.Stdout), strings.TrimSpace(install.Stderr))
	}
	syscontainer.WaitFor(t, "the system Broker socket "+systemSocket, func() bool {
		_, err := os.Stat(systemSocket)
		return err == nil
	})

	enabledBefore := runCommandAs(t, "root", "systemctl", "is-enabled", "peers.service")
	activeBefore := runCommandAs(t, "root", "systemctl", "is-active", "peers.service")
	t.Logf("before removing the unit file: is-enabled=%q (exit %d) is-active=%q (exit %d)",
		strings.TrimSpace(enabledBefore.Stdout), enabledBefore.ExitCode,
		strings.TrimSpace(activeBefore.Stdout), activeBefore.ExitCode)

	if err := os.Remove(systemUnitPath); err != nil {
		t.Fatalf("removing %s: %v", systemUnitPath, err)
	}
	enabledAfter := runCommandAs(t, "root", "systemctl", "is-enabled", "peers.service")
	activeAfter := runCommandAs(t, "root", "systemctl", "is-active", "peers.service")
	t.Logf("after removing the unit file, before uninstall: is-enabled=%q (exit %d) is-active=%q (exit %d)",
		strings.TrimSpace(enabledAfter.Stdout), enabledAfter.ExitCode,
		strings.TrimSpace(activeAfter.Stdout), activeAfter.ExitCode)

	if procs := systemBrokerProcs(); len(procs) == 0 {
		t.Fatal("system Broker is not running after the unit file was removed; uninstall would have nothing to stop")
	}

	res := syscontainer.RunAsProgram(t, "root", nil, brokerProgram, "remove")
	t.Logf("uninstall: exit=%d stdout=%q stderr=%q", res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	if res.ExitCode != 0 {
		t.Fatalf("service remove: exit %d\nstdout: %s\nstderr: %s",
			res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}

	procs := systemBrokerProcs()
	if len(procs) != 0 {
		t.Errorf("system Broker still runs after uninstall: %v", procs)
	}
	active := runCommandAs(t, "root", "systemctl", "is-active", "peers.service")
	state := strings.TrimSpace(active.Stdout)
	t.Logf("after uninstall: is-active=%q (exit %d)", state, active.ExitCode)
	if state == "active" || state == "deactivating" {
		t.Errorf("systemctl is-active peers.service = %q after uninstall, want it stopped", state)
	}
}

// TestUserServiceUninstall stops the running user Broker, removes the unit
// file and keeps the account's configuration.
func TestUserServiceUninstall(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd)
		return
	}

	peerUID := syscontainer.AccountUID(t, "peer")
	uid := strconv.FormatUint(uint64(peerUID), 10)
	userEnv := []string{
		"XDG_RUNTIME_DIR=/run/user/" + uid,
		"DBUS_SESSION_BUS_ADDRESS=unix:path=/run/user/" + uid + "/bus",
	}
	socket := "/tmp/peers-" + uid + "/broker.sock"
	const configYAML = "broker:\n  listen: \":17445\"\n"
	writeAccountFile(t, "peer", "/home/peer/.peers/config.yaml", configYAML)

	waitUserManager(t, peerUID)

	install := runWithEnv(t, "peer", userEnv, releaseBroker, "install")
	if install.ExitCode != 0 {
		t.Fatalf("service install as peer: exit %d\nstdout: %s\nstderr: %s",
			install.ExitCode, strings.TrimSpace(install.Stdout), strings.TrimSpace(install.Stderr))
	}
	syscontainer.WaitFor(t, "the peer Broker socket "+socket, func() bool {
		_, err := os.Stat(socket)
		return err == nil
	})

	res := runWithEnv(t, "peer", userEnv, releaseBroker, "remove")
	if res.ExitCode != 0 {
		t.Fatalf("service remove as peer: exit %d\nstdout: %s\nstderr: %s",
			res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}

	active := runWithEnv(t, "peer", userEnv, "systemctl", "--user", "is-active", "peers.service")
	if state := strings.TrimSpace(active.Stdout); state != "inactive" && state != "failed" {
		t.Errorf("systemctl --user is-active peers.service = %q after uninstall, want inactive or failed", state)
	}
	if procs := peerBrokers(peerUID); len(procs) != 0 {
		t.Errorf("peer Broker still runs after uninstall: %v", procs)
	}
	if _, err := os.Stat(userUnitPath(t)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("user unit file still exists after uninstall: %v", err)
	}
	if got := readFile(t, "/home/peer/.peers/config.yaml"); got != configYAML {
		t.Errorf("configuration after uninstall = %q, want %q", got, configYAML)
	}

	again := runWithEnv(t, "peer", userEnv, releaseBroker, "remove")
	if again.ExitCode != 0 {
		t.Fatalf("second service remove as peer: exit %d\nstdout: %s\nstderr: %s",
			again.ExitCode, strings.TrimSpace(again.Stdout), strings.TrimSpace(again.Stderr))
	}
	if !strings.Contains(again.Stdout, "nothing was removed") {
		t.Errorf("second uninstall stdout = %q, want it to say nothing is installed", again.Stdout)
	}
}

func installSystemService(t *testing.T) syscontainer.Result {
	t.Helper()
	res := syscontainer.RunAsProgram(t, "root", nil, brokerProgram, "install")
	if res.ExitCode != 0 {
		t.Fatalf("peers-broker install: exit %d\nstdout: %s\nstderr: %s",
			res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}
	return res
}

// removeSystemService removes the system service so a later subtest sees none.
func removeSystemService(t *testing.T) {
	t.Helper()
	res := runCommandAs(t, "root", releaseBroker, "remove")
	if res.ExitCode != 0 {
		t.Fatalf("peers-broker remove: exit %d\nstdout: %s\nstderr: %s",
			res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}
}

func runCommandAs(t *testing.T, account, name string, args ...string) syscontainer.Result {
	t.Helper()
	cmd := syscontainer.Command(account, nil, name, args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()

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

// runCommandProgram runs a command built by syscontainer.CommandProgram, whose
// argv[0] names a program other than the executable's base name.
func runCommandProgram(t *testing.T, cmd *exec.Cmd) syscontainer.Result {
	t.Helper()
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()

	result := syscontainer.Result{Stdout: stdout.String(), Stderr: stderr.String()}
	if err == nil {
		return result
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("running %s: %v", strings.Join(cmd.Args, " "), err)
	}
	result.ExitCode = exitErr.ExitCode()
	return result
}

func readFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	return string(data)
}

func fileOwnerAndMode(t *testing.T, path string) (uid, gid uint32, mode os.FileMode) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("%s has no owner information", path)
	}
	return st.Uid, st.Gid, info.Mode().Perm()
}

func copyBinary(t *testing.T, dst string) {
	t.Helper()
	data, err := os.ReadFile(releaseBinary)
	if err != nil {
		t.Fatalf("reading %s: %v", releaseBinary, err)
	}
	if err := os.WriteFile(dst, data, 0o755); err != nil {
		t.Fatalf("writing %s: %v", dst, err)
	}
	if err := os.Chmod(dst, 0o755); err != nil {
		t.Fatalf("chmod %s: %v", dst, err)
	}
}

// tempDirOutsideTmp creates a directory outside the temporary directory so the
// temporary-directory check cannot mask the path check under test.
func tempDirOutsideTmp(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/var/lib", "peers-e2e-")
	if err != nil {
		t.Fatalf("creating a directory under /var/lib: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatalf("chmod %s: %v", dir, err)
	}
	return dir
}
