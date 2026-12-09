//go:build e2e

package e2e

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"slices"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

const (
	sgBinary     = "/usr/local/bin/peers"
	sgConfigPath = "/etc/peers/config.yaml"
	sgSocketPath = "/run/peers/broker.sock"
	sgUsersGID   = 2001
	sgOtherUID   = 2000
	// sgRegisterBudget is the reconnect deadline after the user starts a Broker:
	// harness.RegistrationBackoffCap plus harness.EventTimeout.
	sgRegisterBudget = harness.RegistrationBackoffCap + harness.EventTimeout
)

// TestREQBrokerConfig027_GroupRestrictsUse checks that the system socket's group
// and mode let a peers-users member use it, while a non-member's session first
// reports that no Broker is available and then registers on the user's own
// Broker once the user starts it, never on the system Broker.
func TestREQBrokerConfig027_GroupRestrictsUse(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}

	syscontainer.StartSystemBroker(t,
		"broker:\n  local_socket_group: peers-users\n  local_socket_mode: \"0660\"\n")
	syscontainer.WaitFor(t, "the system socket to be 0660 peers-users", func() bool {
		mode, gid := sgSocketModeGID(t, sgSocketPath)
		return mode == 0o660 && gid == sgUsersGID
	})

	sgWriteOtherConfig(t)

	a := syscontainer.NewSession(t, "peer", "alpha")
	sgWaitRegistered(t, a)

	c := syscontainer.NewSession(t, "other", "charlie")
	mcpBefore := sgMCPPIDs(t, "other")
	if len(mcpBefore) == 0 {
		t.Fatal("other has no MCP server process after charlie started")
	}
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "other's session reports that no Broker is available", func(deadline time.Time) (bool, string) {
		text, isError, err := c.PollCall(t, deadline, "list_agents", map[string]any{})
		if err != nil {
			return false, err.Error()
		}
		if !isError {
			return false, "list_agents succeeded without a Broker"
		}
		for _, want := range []string{"no Broker is available", "peers-broker install", "peers-broker run"} {
			if !strings.Contains(text, want) {
				return false, text
			}
		}
		return true, ""
	})
	syscontainer.StartUserBroker(t, "other")
	// The wait takes the larger of sgRegisterBudget and ListAgentsWaitBound
	// because it polls list_agents, and one stalled poll can run for
	// ListAgentsPollBound.
	harness.EventuallyPoll(t, max(sgRegisterBudget, harness.ListAgentsWaitBound), "charlie registers on the Broker the user started", func(deadline time.Time) (bool, string) {
		_, isError, err := c.PollCall(t, deadline, "list_agents", map[string]any{})
		if err != nil {
			return false, err.Error()
		}
		if isError {
			return false, "list_agents still fails"
		}
		return true, ""
	})
	if got := sgMCPPIDs(t, "other"); !slices.Equal(got, mcpBefore) {
		t.Fatalf("the MCP server processes changed from %v to %v; the session reconnected instead of recovering", mcpBefore, got)
	}

	syscontainer.WaitFor(t, "the system Broker to list peer's agent", func() bool {
		res := syscontainer.RunAsProgram(t, "root", nil, brokerProgram, "status")
		return res.ExitCode == 0 && strings.Contains(res.Stdout, "alpha@")
	})

	// Registration has just completed, so one second is ample for a leaked
	// registration to appear.
	harness.Consistently(t, time.Second, "the system Broker never lists other's agent", func() (bool, string) {
		res := syscontainer.RunAsProgram(t, "root", nil, brokerProgram, "status")
		if res.ExitCode != 0 {
			return false, "status failed: " + res.Stderr
		}
		return !strings.Contains(res.Stdout, "charlie"), res.Stdout
	})

	syscontainer.WaitFor(t, "other's user Broker process", func() bool {
		return sgHasUserBroker(sgOtherUID)
	})

	sgAssertNotPermitted(t, "other", sgSocketPath)

	out, err := syscontainer.Command("root", nil, "ss", "-ltn").Output()
	if err != nil {
		t.Fatalf("syscontainer: ss -ltn: %v", err)
	}
	if !strings.Contains(string(out), ":17444") {
		t.Errorf("ss -ltn does not show other's Broker listening on 17444:\n%s", out)
	}
}

// TestSystemSocketGroupReappliedOnReload checks that changing the socket's
// group and mode in the configuration file takes effect on the socket that is
// already bound, without a restart.
func TestSystemSocketGroupReappliedOnReload(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}

	syscontainer.StartSystemBroker(t, "")
	syscontainer.WaitFor(t, "the default socket to be 0666 root", func() bool {
		mode, gid := sgSocketModeGID(t, sgSocketPath)
		return mode == 0o666 && gid == 0
	})

	sgWriteSystemConfig(t,
		"broker:\n  local_socket_group: peers-users\n  local_socket_mode: \"0660\"\n")

	syscontainer.WaitFor(t, "the reloaded socket to be 0660 peers-users", func() bool {
		mode, gid := sgSocketModeGID(t, sgSocketPath)
		return mode == 0o660 && gid == sgUsersGID
	})

	sgAssertNotPermitted(t, "other", sgSocketPath)
	if res := syscontainer.RunAsProgram(t, "peer",
		[]string{"PEERS_TEST_SOCKET=" + sgSocketPath}, brokerProgram, "status"); res.ExitCode != 0 {
		t.Errorf("status as peer through the reloaded system socket: exit %d\n%s", res.ExitCode, res.Stderr)
	}
}

// TestSystemSocketGroupUnknownRejected checks that an unknown group is refused
// both when it is set at run time and when it is used at startup.
func TestSystemSocketGroupUnknownRejected(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}

	// The startup failure runs first, because the account lock admits only one
	// Broker at a time.
	sgWriteSystemConfig(t, "broker:\n  local_socket_group: no-such-group\n")
	res := sgRun(t, 5*time.Second,
		syscontainer.CommandProgram("root", nil, sgBinary, brokerProgram, "run"))
	if res.ExitCode == 0 {
		t.Fatalf("the system Broker started with an unknown broker.local_socket_group; stdout:\n%s", res.Stdout)
	}
	if !strings.Contains(res.Stderr, "broker.local_socket_group") {
		t.Errorf("the startup error does not name broker.local_socket_group:\n%s", res.Stderr)
	}

	const valid = "broker:\n  local_socket_group: peers-users\n  local_socket_mode: \"0660\"\n"
	syscontainer.StartSystemBroker(t, valid)
	syscontainer.WaitFor(t, "the system socket to be 0660 peers-users", func() bool {
		mode, gid := sgSocketModeGID(t, sgSocketPath)
		return mode == 0o660 && gid == sgUsersGID
	})

	root := syscontainer.NewSession(t, "root", "admin")
	sgWaitConnected(t, root)

	text, isError := root.Call(t, "set_config",
		map[string]any{"key": "broker.local_socket_group", "value": "no-such-group"})
	if !isError {
		t.Fatalf("set_config accepted an unknown group: %s", text)
	}
	if !strings.Contains(text, "(code: invalid_argument)") {
		t.Errorf("set_config error = %q, want it to carry (code: invalid_argument)", text)
	}

	text, isError = root.Call(t, "get_config",
		map[string]any{"key": "broker.local_socket_group"})
	if isError {
		t.Fatalf("get_config after the refused set: %s", text)
	}
	var got struct {
		Entries []struct {
			Key   string `json:"key"`
			Value string `json:"value"`
		} `json:"entries"`
	}
	if err := json.Unmarshal([]byte(text), &got); err != nil {
		t.Fatalf("decoding get_config result %q: %v", text, err)
	}
	if len(got.Entries) != 1 || got.Entries[0].Value != "peers-users" {
		t.Errorf("broker.local_socket_group after the refused set = %q, want peers-users", text)
	}

	// The refused set is already complete, so a one-second observation is enough.
	harness.Consistently(t, time.Second, "the socket group stays peers-users", func() (bool, string) {
		mode, gid := sgSocketModeGID(t, sgSocketPath)
		return mode == 0o660 && gid == sgUsersGID,
			"mode " + mode.String() + " gid " + strconv.FormatUint(uint64(gid), 10)
	})
}

// TestREQBrokerConfig027_DeniedSystemSocketReportsNoPermission checks that an
// account outside the socket's group is told it may not connect, not that the
// installed service is stopped.
func TestREQBrokerConfig027_DeniedSystemSocketReportsNoPermission(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}

	syscontainer.StartSystemService(t,
		"broker:\n  local_socket_group: peers-users\n  local_socket_mode: \"0660\"\n")
	syscontainer.WaitFor(t, "the system socket to be 0660 peers-users", func() bool {
		mode, gid := sgSocketModeGID(t, sgSocketPath)
		return mode == 0o660 && gid == sgUsersGID
	})

	// other is not in peers-users, has no user Broker and names no test socket,
	// so selection reaches the system socket and the connect is refused.
	res := syscontainer.RunAsProgram(t, "other", nil, brokerProgram, "status")
	if res.ExitCode != 1 {
		t.Fatalf("status as other: exit %d, want 1\nstdout: %s\nstderr: %s",
			res.ExitCode, res.Stdout, res.Stderr)
	}
	if strings.Contains(res.Stdout, "not running") {
		t.Errorf("status as other reports the Broker as not running:\n%s", res.Stdout)
	}
	if !strings.Contains(strings.ToLower(res.Stdout), "permission") {
		t.Errorf("status as other does not say it has no permission:\n%s", res.Stdout)
	}
	if res.Stderr != "" {
		t.Errorf("status as other wrote to standard error: %q", res.Stderr)
	}

	// Every other command that talks to the Broker reports the same denial on
	// standard error, saying "cannot reach" once.
	list := syscontainer.RunAs(t, "other", nil, "broker", "list")
	if list.ExitCode != 1 {
		t.Fatalf("broker list as other: exit %d, want 1\nstdout: %s\nstderr: %s",
			list.ExitCode, list.Stdout, list.Stderr)
	}
	if list.Stdout != "" {
		t.Errorf("broker list as other wrote to standard output: %q", list.Stdout)
	}
	if !strings.Contains(list.Stderr, "permission denied") || !strings.Contains(list.Stderr, sgSocketPath) {
		t.Errorf("broker list as other does not name the permission and %s on standard error: %s", sgSocketPath, list.Stderr)
	}
	if n := strings.Count(list.Stderr, "cannot reach"); n > 1 {
		t.Errorf("broker list as other says %q %d times, want at most once: %s", "cannot reach", n, list.Stderr)
	}
}

// sgAssertNotPermitted requires the error to name the missing permission; a
// failure alone would not prove the group check produced it.
func sgAssertNotPermitted(t *testing.T, account, path string) {
	t.Helper()
	res := syscontainer.RunAsProgram(t, account, []string{"PEERS_TEST_SOCKET=" + path}, brokerProgram, "status")
	if res.ExitCode == 0 {
		t.Errorf("status as %s through the system socket succeeded; stdout:\n%s", account, res.Stdout)
		return
	}
	if !strings.Contains(res.Stderr, "may not connect") {
		t.Errorf("status as %s through the system socket does not explain the refusal:\n%s", account, res.Stderr)
	}
}

func sgSocketModeGID(t *testing.T, path string) (os.FileMode, uint32) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("syscontainer: stat %s: %v", path, err)
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("syscontainer: %s has no owner information", path)
	}
	return info.Mode().Perm(), uint32(stat.Gid)
}

func sgWriteSystemConfig(t *testing.T, yaml string) {
	t.Helper()
	if err := os.MkdirAll("/etc/peers", 0o755); err != nil {
		t.Fatalf("syscontainer: creating /etc/peers: %v", err)
	}
	if err := os.WriteFile(sgConfigPath, []byte(yaml), 0o600); err != nil {
		t.Fatalf("syscontainer: writing %s: %v", sgConfigPath, err)
	}
	if err := os.Chmod(sgConfigPath, 0o600); err != nil {
		t.Fatalf("syscontainer: chmod %s: %v", sgConfigPath, err)
	}
	if err := os.Chown(sgConfigPath, 0, 0); err != nil {
		t.Fatalf("syscontainer: chown %s: %v", sgConfigPath, err)
	}
}

func sgWriteOtherConfig(t *testing.T) {
	t.Helper()
	dir := "/home/other/.peers"
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("syscontainer: creating %s: %v", dir, err)
	}
	path := dir + "/config.yaml"
	if err := os.WriteFile(path, []byte("broker:\n  listen: \":17444\"\n"), 0o600); err != nil {
		t.Fatalf("syscontainer: writing %s: %v", path, err)
	}
	for _, p := range []string{dir, path} {
		if err := os.Chown(p, sgOtherUID, sgOtherUID); err != nil {
			t.Fatalf("syscontainer: chown %s: %v", p, err)
		}
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatalf("syscontainer: chmod %s: %v", dir, err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		t.Fatalf("syscontainer: chmod %s: %v", path, err)
	}
}

func sgMCPPIDs(t *testing.T, account string) []int {
	t.Helper()
	uid := syscontainer.AccountUID(t, account)
	var out []int
	for _, proc := range syscontainer.Pids("peers", "mcp") {
		if proc.UID == uid {
			out = append(out, proc.PID)
		}
	}
	sort.Ints(out)
	return out
}

func sgWaitRegistered(t *testing.T, session *syscontainer.Session) {
	t.Helper()
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "the session "+session.Account+" to register", func(deadline time.Time) (bool, string) {
		text, isError, err := session.PollCall(t, deadline, "list_agents", map[string]any{})
		if err != nil {
			return false, err.Error()
		}
		return !isError, text
	})
}

func sgWaitConnected(t *testing.T, session *syscontainer.Session) {
	t.Helper()
	harness.EventuallyPoll(t, harness.EventTimeout, "the MCP server of "+session.Account+" to reach its Broker",
		func(deadline time.Time) (bool, string) {
			text, isError, err := session.PollCall(t, deadline, "list_brokers", map[string]any{})
			if err != nil {
				return false, err.Error()
			}
			return !isError, text
		})
}

func sgHasUserBroker(uid uint32) bool {
	for _, proc := range syscontainer.Pids(brokerProgram, "run") {
		if proc.UID == uid {
			return true
		}
	}
	return false
}

func sgRun(t *testing.T, timeout time.Duration, cmd *exec.Cmd) syscontainer.Result {
	t.Helper()
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("syscontainer: starting %q: %v", cmd.Args, err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()

	select {
	case err := <-done:
		result := syscontainer.Result{Stdout: stdout.String(), Stderr: stderr.String()}
		if err != nil {
			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) {
				t.Fatalf("syscontainer: running %q: %v", cmd.Args, err)
			}
			result.ExitCode = exitErr.ExitCode()
		}
		return result
	case <-time.After(timeout):
		_ = cmd.Process.Kill()
		err := <-done
		t.Fatalf("syscontainer: %q did not exit within %s (wait: %v); stderr:\n%s",
			cmd.Args, timeout, err, strings.TrimSpace(stderr.String()))
		return syscontainer.Result{}
	}
}
