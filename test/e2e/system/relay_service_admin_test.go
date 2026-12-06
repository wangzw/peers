//go:build e2e

package e2e

import (
	"bytes"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

const (
	relayAdminAccount      = "peer"
	relayAdminOtherAccount = "other"
	relayAdminSystemListen = "127.0.0.1:17444"
	relayAdminUserListen   = "127.0.0.1:17445"

	// relayAdminCommandBound bounds one peers invocation whose level flag must
	// be refused, so a build that accepts it cannot run a relay forever.
	relayAdminCommandBound = 60 * time.Second
	// relayAdminStopBound bounds a foreground relay's exit after SIGTERM and
	// again after SIGKILL.
	relayAdminStopBound = 10 * time.Second
)

// TestRelayAdminByLevel checks REQ-relay-064 and REQ-relay-065: `peers relay`
// acts on the users and keys file of the level the account selects, and every
// changing command names that level and file.
func TestRelayAdminByLevel(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-119"))
		return
	}

	relayAdminStartUserManager(t)
	systemAddress, _ := relayAdminPrepareLevel(t, "root", relayAdminSystemListen)
	userAddress, _ := relayAdminPrepareLevel(t, relayAdminAccount, relayAdminUserListen)
	relayAdminStartRelay(t, "root")
	relayAdminStartRelay(t, relayAdminAccount)

	exe := syscontainer.PeersBinary()
	userEnv := relayUserEnv(t, relayAdminAccount)
	mustRun(t, "root", nil, exe, "relay", "user", "add", "admin-one")
	mustRun(t, relayAdminAccount, userEnv, exe, "relay", "user", "add", "admin-two")
	key1 := issueRelayKey(t, "root", "admin-one")
	key2 := issueRelayKey(t, relayAdminAccount, "admin-two")

	t.Run("REQ-relay-064", func(t *testing.T) {
		rootList := mustRun(t, "root", nil, exe, "relay", "user", "list")
		if !relayAdminListsUser(rootList.Stdout, "admin-one") {
			t.Errorf("the system-level listing does not show admin-one:\n%s", rootList.Stdout)
		}
		if relayAdminListsUser(rootList.Stdout, "admin-two") {
			t.Errorf("the system-level listing shows the user-level user admin-two:\n%s", rootList.Stdout)
		}
		userList := mustRun(t, relayAdminAccount, userEnv, exe, "relay", "user", "list")
		if !relayAdminListsUser(userList.Stdout, "admin-two") {
			t.Errorf("the user-level listing does not show admin-two:\n%s", userList.Stdout)
		}
		if relayAdminListsUser(userList.Stdout, "admin-one") {
			t.Errorf("the user-level listing shows the system-level user admin-one:\n%s", userList.Stdout)
		}

		// The relay account acts on the system-level file too: its group
		// permission lets it list the users, and it cannot change the file.
		relayList := mustRun(t, "peers-relay", nil, exe, "relay", "user", "list")
		if !relayAdminListsUser(relayList.Stdout, "admin-one") {
			t.Errorf("the relay account's listing does not show admin-one:\n%s", relayList.Stdout)
		}
		if relayAdminListsUser(relayList.Stdout, "admin-two") {
			t.Errorf("the relay account's listing shows the user-level user admin-two:\n%s", relayList.Stdout)
		}
		relayUsers := relayFilesFor(t, "root").Users
		relayBefore := relayAdminRead(t, relayUsers)
		if res := runWithEnv(t, "peers-relay", nil, exe, "relay", "user", "add", "relay-account"); res.ExitCode == 0 {
			t.Errorf("relay user add as the relay account succeeded:\nstdout: %s\nstderr: %s",
				strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		if relayAfter := relayAdminRead(t, relayUsers); relayAfter != relayBefore {
			t.Errorf("the refused change as the relay account rewrote the system-level users file:\nbefore:\n%s\nafter:\n%s", relayBefore, relayAfter)
		}

		key1Broker := startRegisteringBroker(t, relayAdminAccount, "127.0.0.1:17501",
			relayEntry{Name: "system", Address: systemAddress, APIKey: key1, TrustSelfSigned: true},
			relayEntry{Name: "user", Address: userAddress, APIKey: key1, TrustSelfSigned: true})
		waitRelayState(t, relayAdminAccount, "system", "registered", "")
		waitRelayState(t, relayAdminAccount, "user", "registration failed", "relay rejected the API key")
		key1Broker.Stop(t)

		key2Broker := startRegisteringBroker(t, relayAdminOtherAccount, "127.0.0.1:17502",
			relayEntry{Name: "system", Address: systemAddress, APIKey: key2, TrustSelfSigned: true},
			relayEntry{Name: "user", Address: userAddress, APIKey: key2, TrustSelfSigned: true})
		waitRelayState(t, relayAdminOtherAccount, "system", "registration failed", "relay rejected the API key")
		waitRelayState(t, relayAdminOtherAccount, "user", "registered", "")
		key2Broker.Stop(t)

		// The account in the Broker's admin group is not root and has no
		// user-level relay, so `peers relay` must leave the system file alone.
		install := mustRun(t, "root", nil, exe, "service", "install")
		group := relayAdminAdminGroup(t, install.Stdout)
		mustRun(t, "root", nil, "usermod", "-aG", group, relayAdminOtherAccount)
		if line := mustRun(t, "root", nil, "getent", "group", group).Stdout; !relayAdminGroupHasMember(line, relayAdminOtherAccount) {
			t.Fatalf("getent group %s = %q, want %s among its members", group, strings.TrimSpace(line), relayAdminOtherAccount)
		}

		systemUsers := relayFilesFor(t, "root").Users
		before := relayAdminRead(t, systemUsers)
		res := runWithEnv(t, relayAdminOtherAccount, nil, exe, "relay", "user", "add", "intruder")
		if res.ExitCode != 1 {
			t.Fatalf("relay user add as %s with no user-level relay: exit %d, want 1\nstdout: %s\nstderr: %s",
				relayAdminOtherAccount, res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		for _, want := range []string{
			"no user-level relay is installed for this account",
			relayFilesFor(t, relayAdminOtherAccount).Users,
			"install one with peers service install --relay",
		} {
			if !strings.Contains(res.Stderr, want) && !strings.Contains(res.Stdout, want) {
				t.Errorf("relay user add stderr = %q, want it to contain %q", strings.TrimSpace(res.Stderr), want)
			}
		}
		if after := relayAdminRead(t, systemUsers); after != before {
			t.Errorf("the system-level users file changed through an admin-group account:\nbefore:\n%s\nafter:\n%s", before, after)
		}
	})

	t.Run("REQ-relay-065", func(t *testing.T) {
		for _, account := range []string{"root", relayAdminAccount} {
			usersPath := relayFilesFor(t, account).Users
			env := relayUserEnv(t, account)
			level := "system-level"
			if account != "root" {
				level = "user-level"
			}

			content := relayAdminRead(t, usersPath)
			check := func(res syscontainer.Result, what string) {
				t.Helper()
				if res.ExitCode != 0 {
					t.Errorf("peers relay %s as %s: exit %d\nstdout: %s\nstderr: %s",
						what, account, res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
					return
				}
				if !strings.Contains(res.Stdout, level) {
					t.Errorf("peers relay %s as %s does not name the %s level:\n%s", what, account, level, res.Stdout)
				}
				if !strings.Contains(res.Stdout, usersPath) {
					t.Errorf("peers relay %s as %s does not name the users file %s:\n%s", what, account, usersPath, res.Stdout)
				}
				after := relayAdminRead(t, usersPath)
				if after == content {
					t.Errorf("peers relay %s as %s left %s unchanged", what, account, usersPath)
				}
				content = after
			}

			check(runWithEnv(t, account, env, exe, "relay", "user", "add", "changes"), "user add")
			check(runWithEnv(t, account, env, exe, "relay", "user", "disable", "changes"), "user disable")
			check(runWithEnv(t, account, env, exe, "relay", "user", "enable", "changes"), "user enable")
			issued := runWithEnv(t, account, env, exe, "relay", "key", "issue", "changes")
			check(issued, "key issue")
			id := relayAdminIssuedKeyID(t, issued.Stdout)
			check(runWithEnv(t, account, env, exe, "relay", "key", "revoke", id), "key revoke")
			check(runWithEnv(t, account, env, exe, "relay", "user", "remove", "changes"), "user remove")
		}
	})
}

// TestRelayServiceRunByAccount checks REQ-broker-config-119: `peers service
// run --relay` serves the level the account selects, with that level's users
// and keys file.
func TestRelayServiceRunByAccount(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-119"))
		return
	}

	relayAdminStartUserManager(t)
	systemAddress, _ := relayAdminPrepareLevel(t, "root", relayAdminSystemListen)
	userAddress, _ := relayAdminPrepareLevel(t, relayAdminAccount, relayAdminUserListen)
	key1 := issueRelayKey(t, "root", "system-key")
	key2 := issueRelayKey(t, relayAdminAccount, "user-key")

	t.Run("REQ-broker-config-119: a foreground run as root is refused", func(t *testing.T) {
		refused := relayAdminBoundedRun(t, "root", nil, "service", "run", "--relay")
		if refused.ExitCode == 0 {
			t.Fatalf("a foreground run as root served the system-level relay")
		}
		for _, want := range []string{
			"a system-level relay runs as account peers-relay",
			"sudo peers service start --relay",
			"sudo -u peers-relay peers service run --relay",
		} {
			if !strings.Contains(refused.Stdout+refused.Stderr, want) {
				t.Errorf("the root refusal does not name %q:\n%s%s", want, refused.Stdout, refused.Stderr)
			}
		}
		conn, err := net.DialTimeout("tcp", relayAdminSystemListen, 300*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			t.Errorf("something accepts on %s after the refused root run", relayAdminSystemListen)
		}
	})

	t.Run("REQ-broker-config-119", func(t *testing.T) {
		const relayAccount = "peers-relay"
		systemRelay := relayAdminStartForeground(t, relayAccount)
		relayAdminWaitForeground(t, relayAccount, systemRelay, "system", relayAdminSystemListen)

		key1Broker := startRegisteringBroker(t, relayAdminAccount, "127.0.0.1:17511",
			relayEntry{Name: "system", Address: systemAddress, APIKey: key1, TrustSelfSigned: true})
		waitRelayState(t, relayAdminAccount, "system", "registered", "")
		key1Broker.Stop(t)

		key2Broker := startRegisteringBroker(t, relayAdminOtherAccount, "127.0.0.1:17512",
			relayEntry{Name: "system", Address: systemAddress, APIKey: key2, TrustSelfSigned: true})
		waitRelayState(t, relayAdminOtherAccount, "system", "registration failed", "relay rejected the API key")
		key2Broker.Stop(t)

		relayAdminStopForeground(t, systemRelay)

		userRelay := relayAdminStartForeground(t, relayAdminAccount)
		relayAdminWaitForeground(t, relayAdminAccount, userRelay, "user", relayAdminUserListen)

		key2Broker = startRegisteringBroker(t, relayAdminAccount, "127.0.0.1:17511",
			relayEntry{Name: "user", Address: userAddress, APIKey: key2, TrustSelfSigned: true})
		waitRelayState(t, relayAdminAccount, "user", "registered", "")
		key2Broker.Stop(t)

		key1Broker = startRegisteringBroker(t, relayAdminOtherAccount, "127.0.0.1:17512",
			relayEntry{Name: "user", Address: userAddress, APIKey: key1, TrustSelfSigned: true})
		waitRelayState(t, relayAdminOtherAccount, "user", "registration failed", "relay rejected the API key")
		key1Broker.Stop(t)

		relayAdminStopForeground(t, userRelay)
	})
}

// TestRelayLevelFlagsRefused checks the relay half of REQ-broker-config-097:
// no service command accepts a level flag, and nothing changes.
func TestRelayLevelFlagsRefused(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-119"))
		return
	}

	relayAdminStartUserManager(t)
	relayAdminPrepareLevel(t, "root", relayAdminSystemListen)
	relayAdminPrepareLevel(t, relayAdminAccount, relayAdminUserListen)
	relayAdminStartRelay(t, "root")
	relayAdminStartRelay(t, relayAdminAccount)

	snapshot := relayAdminTakeSnapshot(t)

	t.Run("REQ-broker-config-097", func(t *testing.T) {
		serviceCommands := []string{"run", "install", "remove", "start", "stop", "restart", "status", "audit", "online", "offline"}
		for _, account := range []string{"root", relayAdminAccount} {
			env := relayUserEnv(t, account)
			for _, command := range serviceCommands {
				for _, flag := range []string{"--system", "--user"} {
					res := relayAdminBoundedRun(t, account, env, "service", command, "--relay", flag)
					if res.ExitCode != 2 {
						t.Errorf("peers service %s --relay %s as %s: exit %d, want 2\nstdout: %s\nstderr: %s",
							command, flag, account, res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
					}
				}
			}
		}

		userEnv := relayUserEnv(t, relayAdminAccount)
		helps := [][]string{{"service", "--help"}}
		for _, command := range serviceCommands {
			helps = append(helps, []string{"service", command, "--help"})
		}
		for _, args := range helps {
			res := relayAdminBoundedRun(t, relayAdminAccount, userEnv, args...)
			for _, flag := range []string{"--system", "--user"} {
				if strings.Contains(res.Stdout+res.Stderr, flag) {
					t.Errorf("help of peers %s lists %s:\nstdout: %s\nstderr: %s",
						strings.Join(args, " "), flag, res.Stdout, res.Stderr)
				}
			}
		}

		relayCommands := [][]string{
			{"relay", "user", "add", "probe"},
			{"relay", "user", "list"},
			{"relay", "user", "disable", "probe"},
			{"relay", "user", "enable", "probe"},
			{"relay", "user", "remove", "probe"},
			{"relay", "key", "issue", "probe"},
			{"relay", "key", "list"},
			{"relay", "key", "revoke", "00000000"},
		}
		for _, account := range []string{"root", relayAdminAccount} {
			env := relayUserEnv(t, account)
			for _, command := range relayCommands {
				for _, flag := range []string{"--system", "--user"} {
					args := append(append([]string{}, command...), flag)
					res := relayAdminBoundedRun(t, account, env, args...)
					if res.ExitCode != 2 {
						t.Errorf("peers %s as %s: exit %d, want 2\nstdout: %s\nstderr: %s",
							strings.Join(args, " "), account, res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
					}
				}
			}
		}

		relayAdminRequireSnapshot(t, snapshot)
	})
}

// relayAdminStartUserManager waits for the relay test account's user manager,
// which linger starts at boot, and for its bus.
func relayAdminStartUserManager(t *testing.T) {
	t.Helper()

	uid := syscontainer.AccountUID(t, relayAdminAccount)
	uidText := strconv.FormatUint(uint64(uid), 10)
	harness.Eventually(t, 10*time.Second, "the user manager bus /run/user/"+uidText+"/bus", func() (bool, string) {
		if _, err := os.Stat("/run/user/" + uidText + "/bus"); err != nil {
			return false, err.Error()
		}
		return true, ""
	})
}

// relayAdminPrepareLevel installs the relay service of account's level and
// configures its address and listen address for the self-signed TLS mode.
func relayAdminPrepareLevel(t *testing.T, account, listen string) (address, fingerprint string) {
	t.Helper()

	exe := syscontainer.PeersBinary()
	env := relayUserEnv(t, account)
	mustRun(t, account, env, exe, "service", "install", "--relay")

	setRelayConfig(t, account, map[string]string{
		"relay.address": listen,
		"relay.listen":  listen,
		"relay.tls":     "self_signed",
	})
	return listen, ""
}

// relayAdminStartRelay starts the installed relay service of account's level.
func relayAdminStartRelay(t *testing.T, account string) {
	t.Helper()

	mustRun(t, account, relayUserEnv(t, account), syscontainer.PeersBinary(), "service", "start", "--relay")
	waitRelayRunning(t, account, relayAdminVersion(t))
}

// relayAdminVersion is the version the test binary reports, which the relay's
// status record carries.
func relayAdminVersion(t *testing.T) string {
	t.Helper()

	res := mustRun(t, "root", nil, syscontainer.PeersBinary(), "--version")
	text := strings.TrimSpace(res.Stdout)
	version, ok := strings.CutPrefix(text, "peers ")
	if !ok {
		t.Fatalf("peers --version = %q, want it to name the version", text)
	}
	return version
}

// relayAdminProcess is a foreground relay started by a test.
type relayAdminProcess struct {
	cmd    *exec.Cmd
	exited chan struct{}
	err    error
	stdout *bytes.Buffer
	stderr *bytes.Buffer
}

// relayAdminStartForeground runs `peers service run --relay` as account.
func relayAdminStartForeground(t *testing.T, account string) *relayAdminProcess {
	t.Helper()

	cmd := syscontainer.Command(account, relayUserEnv(t, account), syscontainer.PeersBinary(), "service", "run", "--relay")
	p := &relayAdminProcess{
		cmd:    cmd,
		exited: make(chan struct{}),
		stdout: new(bytes.Buffer),
		stderr: new(bytes.Buffer),
	}
	cmd.Stdout = p.stdout
	cmd.Stderr = p.stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting the foreground relay as %s: %v", account, err)
	}
	go func() {
		p.err = cmd.Wait()
		close(p.exited)
	}()
	t.Cleanup(func() { relayAdminStopForeground(t, p) })
	return p
}

// relayAdminWaitForeground waits until the foreground relay's status record
// names its process, version, level and listen address.
func relayAdminWaitForeground(t *testing.T, account string, p *relayAdminProcess, level, listen string) {
	t.Helper()

	version := relayAdminVersion(t)
	harness.Eventually(t, relayReadyBound, "the foreground relay as "+account+" to run version "+version, func() (bool, string) {
		select {
		case <-p.exited:
			t.Fatalf("the foreground relay as %s exited: %v\n%s", account, p.err, strings.TrimSpace(p.stderr.String()))
		default:
		}
		status, ok := readRelayStatus(t, account)
		if !ok {
			return false, "no status record"
		}
		if status.PID != p.cmd.Process.Pid {
			return false, fmt.Sprintf("status record pid %d, process %d", status.PID, p.cmd.Process.Pid)
		}
		if status.Version != version {
			return false, fmt.Sprintf("status record version %q", status.Version)
		}
		if status.Level != level {
			return false, fmt.Sprintf("status record level %q", status.Level)
		}
		if status.Listen != listen {
			return false, fmt.Sprintf("status record listen %q", status.Listen)
		}
		return true, ""
	})
}

// relayAdminStopForeground terminates a foreground relay and waits for it.
func relayAdminStopForeground(t *testing.T, p *relayAdminProcess) {
	t.Helper()

	select {
	case <-p.exited:
		return
	default:
	}
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-p.exited:
		return
	case <-time.After(relayAdminStopBound):
	}
	_ = p.cmd.Process.Kill()
	select {
	case <-p.exited:
	case <-time.After(relayAdminStopBound):
		t.Logf("the foreground relay %d did not exit after SIGKILL", p.cmd.Process.Pid)
	}
}

// relayAdminListsUser reports whether a `peers relay user list` table has a row
// for name.
func relayAdminListsUser(stdout, name string) bool {
	for _, line := range strings.Split(stdout, "\n") {
		fields := strings.Fields(line)
		if len(fields) > 0 && fields[0] == name {
			return true
		}
	}
	return false
}

// relayAdminAdminGroup returns the admin group the system Broker installation
// names in its summary.
func relayAdminAdminGroup(t *testing.T, stdout string) string {
	t.Helper()

	for _, line := range strings.Split(stdout, "\n") {
		rest, ok := strings.CutPrefix(strings.TrimSpace(line), "admin group:")
		if !ok {
			continue
		}
		fields := strings.Fields(rest)
		if len(fields) > 0 {
			return fields[0]
		}
	}
	t.Fatalf("the system Broker installation summary names no admin group:\n%s", stdout)
	return ""
}

// relayAdminGroupHasMember reports whether a getent group line lists account.
func relayAdminGroupHasMember(line, account string) bool {
	fields := strings.Split(strings.TrimSpace(line), ":")
	if len(fields) < 4 {
		return false
	}
	for _, member := range strings.Split(fields[3], ",") {
		if member == account {
			return true
		}
	}
	return false
}

// relayAdminIssuedKeyID returns the key id from a `peers relay key issue`
// output line.
func relayAdminIssuedKeyID(t *testing.T, stdout string) string {
	t.Helper()

	const prefix = "Issued relay API key "
	for _, line := range strings.Split(stdout, "\n") {
		rest, ok := strings.CutPrefix(line, prefix)
		if !ok {
			continue
		}
		id, _, _ := strings.Cut(rest, " ")
		if id != "" {
			return id
		}
	}
	t.Fatalf("peers relay key issue printed no key id:\n%s", stdout)
	return ""
}

// relayAdminRead reads a file the test has just written or the service wrote.
func relayAdminRead(t *testing.T, path string) string {
	t.Helper()

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	return string(data)
}

// relayAdminBoundedRun runs a peers command as account and fails the test when
// it does not exit within relayAdminCommandBound.
func relayAdminBoundedRun(t *testing.T, account string, env []string, args ...string) syscontainer.Result {
	t.Helper()

	cmd := syscontainer.Command(account, env, syscontainer.PeersBinary(), args...)
	var stdout, stderr strings.Builder
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("running peers %s as %s: %v", strings.Join(args, " "), account, err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()

	var err error
	select {
	case err = <-done:
	case <-time.After(relayAdminCommandBound):
		_ = cmd.Process.Kill()
		t.Fatalf("peers %s as %s did not exit within %s: %v", strings.Join(args, " "), account, relayAdminCommandBound, <-done)
	}

	res := syscontainer.Result{Stdout: stdout.String(), Stderr: stderr.String()}
	if err == nil {
		return res
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("running peers %s as %s: %v", strings.Join(args, " "), account, err)
	}
	res.ExitCode = exitErr.ExitCode()
	return res
}

// relayAdminSnapshot is what a refused level flag must leave unchanged.
type relayAdminSnapshot struct {
	systemUnit, userUnit     string
	systemConfig, userConfig string
	systemUsers, userUsers   string
	systemPID, userPID       int
}

func relayAdminTakeSnapshot(t *testing.T) relayAdminSnapshot {
	t.Helper()

	systemFiles := relayFilesFor(t, "root")
	userFiles := relayFilesFor(t, relayAdminAccount)
	systemPID, systemRunning := relayMainPID(t, "root")
	userPID, userRunning := relayMainPID(t, relayAdminAccount)
	if !systemRunning || !userRunning {
		t.Fatalf("the relays are not running before the level-flag checks: system %d (%v), user %d (%v)",
			systemPID, systemRunning, userPID, userRunning)
	}
	return relayAdminSnapshot{
		systemUnit:   relayAdminRead(t, systemFiles.Unit),
		userUnit:     relayAdminRead(t, userFiles.Unit),
		systemConfig: relayAdminRead(t, systemFiles.Config),
		userConfig:   relayAdminRead(t, userFiles.Config),
		systemUsers:  relayAdminRead(t, systemFiles.Users),
		userUsers:    relayAdminRead(t, userFiles.Users),
		systemPID:    systemPID,
		userPID:      userPID,
	}
}

func relayAdminRequireSnapshot(t *testing.T, snapshot relayAdminSnapshot) {
	t.Helper()

	systemFiles := relayFilesFor(t, "root")
	userFiles := relayFilesFor(t, relayAdminAccount)
	for _, check := range []struct {
		what string
		path string
		want string
	}{
		{"the system relay unit", systemFiles.Unit, snapshot.systemUnit},
		{"the user relay unit", userFiles.Unit, snapshot.userUnit},
		{"the system relay configuration", systemFiles.Config, snapshot.systemConfig},
		{"the user relay configuration", userFiles.Config, snapshot.userConfig},
		{"the system users and keys file", systemFiles.Users, snapshot.systemUsers},
		{"the user users and keys file", userFiles.Users, snapshot.userUsers},
	} {
		if got := relayAdminRead(t, check.path); got != check.want {
			t.Errorf("%s changed:\nbefore:\n%s\nafter:\n%s", check.what, check.want, got)
		}
	}
	if pid, running := relayMainPID(t, "root"); !running || pid != snapshot.systemPID {
		t.Errorf("the system relay MainPID = %d (%v), want the unchanged %d", pid, running, snapshot.systemPID)
	}
	if pid, running := relayMainPID(t, relayAdminAccount); !running || pid != snapshot.userPID {
		t.Errorf("the user relay MainPID = %d (%v), want the unchanged %d", pid, running, snapshot.userPID)
	}
}
