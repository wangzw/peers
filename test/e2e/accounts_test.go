//go:build e2e

package e2e

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

// TestOtherAccountRejected checks that a user Broker serves no other account,
// neither through the filesystem nor through the account check.
func TestOtherAccountRejected(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoSingle)
	host := c.Node("hostA")

	peerUID := accountsUID(t, host, "id", "-u")
	socket := fmt.Sprintf("/tmp/peers-%d/broker.sock", peerUID)

	start := host.StartBroker(t, harness.BrokerSpec{})
	if !start.Running {
		t.Fatalf("the peer Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}

	owner := host.StartSession(t, harness.SessionSpec{Name: "owner", StartMCP: true})
	defer owner.End(t)
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "the owner session is registered", func(deadline time.Time) (bool, string) {
		out, state := accountsListAgentsPoll(t, deadline, owner)
		if state != "" {
			return false, state
		}
		return accountsAddressName(out.Self) == "owner", out.Self
	})

	t.Run("REQ-broker-config-019 filesystem layer", func(t *testing.T) {
		status := accountsAsOther(t, c, "hostA",
			map[string]string{"PEERS_TEST_SOCKET": socket}, progname.Broker, "status")
		if status.ExitCode != 1 {
			t.Fatalf("peers-broker status as other exited %d, want 1\nstdout: %s\nstderr: %s",
				status.ExitCode, status.Stdout, status.Stderr)
		}
		if !strings.Contains(status.Stderr, "cannot reach the Broker") {
			t.Fatalf("peers-broker status as other did not report the Broker unreachable: %s", status.Stderr)
		}
		if !strings.Contains(status.Stderr, "may not connect to it") {
			t.Fatalf("peers-broker status as other did not report the filesystem denial: %s", status.Stderr)
		}

		audit := accountsAsOther(t, c, "hostA",
			map[string]string{"PEERS_TEST_SOCKET": socket}, progname.Broker, "audit")
		if audit.ExitCode != 1 {
			t.Fatalf("peers-broker audit as other exited %d, want 1\nstdout: %s\nstderr: %s",
				audit.ExitCode, audit.Stdout, audit.Stderr)
		}
		if !strings.Contains(audit.Stderr, "cannot reach the Broker") {
			t.Fatalf("peers-broker audit as other did not report the Broker unreachable: %s", audit.Stderr)
		}

		own := accountsAsOther(t, c, "hostA", nil, progname.Broker, "status")
		if own.ExitCode != 1 {
			t.Fatalf("peers-broker status as other without a socket entered %d, want 1\nstdout: %s\nstderr: %s",
				own.ExitCode, own.Stdout, own.Stderr)
		}
		if own.Stderr != "" {
			t.Fatalf("peers-broker status as other without a socket wrote to standard error: %q", own.Stderr)
		}
		if want := "No Broker service is installed at the user or system level; install one with peers-broker install.\n"; own.Stdout != want {
			t.Fatalf("peers-broker status as other without a socket printed %q, want %q", own.Stdout, want)
		}
	})

	t.Run("REQ-broker-config-019 credential layer", func(t *testing.T) {
		before := accountsAsOther(t, c, "hostA",
			map[string]string{"PEERS_TEST_SOCKET": socket}, progname.Broker, "status")
		if !strings.Contains(before.Stderr, "may not connect to it") {
			t.Fatalf("the filesystem layer did not deny the connection first: %s", before.Stderr)
		}

		// The peer account owns the runtime directory and the socket, so it
		// opens and restores their modes.
		runtimeDir := fmt.Sprintf("/tmp/peers-%d", peerUID)
		chmod := func(mode, path string) {
			t.Helper()
			if res := host.Exec(t, []string{"chmod", mode, path}, nil); res.ExitCode != 0 {
				t.Fatalf("chmod %s %s exited %d: %s", mode, path, res.ExitCode, res.Stderr)
			}
		}
		chmod("0711", runtimeDir)
		chmod("0666", socket)
		t.Cleanup(func() {
			for _, step := range [][2]string{{"0700", runtimeDir}, {"0600", socket}} {
				if res := host.Exec(t, []string{"chmod", step[0], step[1]}, nil); res.ExitCode != 0 {
					t.Errorf("restoring chmod %s %s exited %d: %s", step[0], step[1], res.ExitCode, res.Stderr)
				}
			}
		})

		after := accountsAsOther(t, c, "hostA",
			map[string]string{"PEERS_TEST_SOCKET": socket}, progname.Broker, "status")
		if after.ExitCode != 1 {
			t.Fatalf("peers-broker status as other exited %d after the filesystem was opened, want 1\nstdout: %s\nstderr: %s",
				after.ExitCode, after.Stdout, after.Stderr)
		}
		if !strings.Contains(after.Stderr, "cannot reach the Broker") {
			t.Fatalf("peers-broker status as other did not report the Broker unreachable: %s", after.Stderr)
		}
		if strings.Contains(after.Stderr, "may not connect to it") {
			t.Fatalf("peers-broker status still failed at the filesystem layer: %s", after.Stderr)
		}
		if !strings.Contains(after.Stderr, "not this account (2000)") {
			t.Fatalf("peers-broker status did not reject the other account's credentials: %s", after.Stderr)
		}

		intruder := accountsOneshotRejected(t, c, "hostA", socket, "intruder")
		if !strings.Contains(intruder.Text, "not this account (2000)") {
			t.Fatalf("the other account's list_agents did not report the credential rejection: %s", intruder.Text)
		}

		if log := host.BrokerLog(t); !accountsLogRecord(log, "local_connection_rejected", 2000) {
			t.Fatalf("the Broker log has no local_connection_rejected record carrying uid 2000:\n%s", log)
		}

		// The window is one second, twenty polls, which leaves room for a
		// registration that was still in flight after the command stopped the
		// MCP server process.
		harness.ConsistentlyPoll(t, 1*time.Second, harness.ListAgentsPollBound, "the intruder stays off the peer Broker", nil, func(deadline time.Time) harness.Observation {
			status, detail := host.Oracle().Status(t)
			if detail != nil {
				return harness.Observed(false, detail.GetMessage())
			}
			for _, agent := range status.Agents {
				if strings.Contains(agent.GetAddress(), "intruder") {
					return harness.Observed(false, "the Broker lists "+agent.GetAddress())
				}
			}
			out, state := accountsListAgentsPoll(t, deadline, owner)
			if state != "" {
				return harness.Unobservable(state)
			}
			for _, agent := range out.Agents {
				if strings.Contains(agent.Address, "intruder") {
					return harness.Observed(false, "the owner's list contains "+agent.Address)
				}
			}
			return harness.Observed(true, "")
		})
	})

	t.Run("REQ-broker-config-019 account paths", func(t *testing.T) {
		peerRun := func(argv ...string) string {
			t.Helper()
			res := host.Exec(t, argv, nil)
			if res.ExitCode != 0 {
				t.Fatalf("%v as peer exited %d: %s", argv, res.ExitCode, res.Stderr)
			}
			return strings.TrimSpace(res.Stdout)
		}
		otherRun := func(argv ...string) string {
			t.Helper()
			res := accountsAsOther(t, c, "hostA", nil, argv...)
			if res.ExitCode != 0 {
				t.Fatalf("%v as other exited %d: %s", argv, res.ExitCode, res.Stderr)
			}
			return strings.TrimSpace(res.Stdout)
		}

		if got := peerRun("stat", "-c", "%u", "/home/peer"); got != strconv.Itoa(peerUID) {
			t.Fatalf("/home/peer is owned by uid %s, want the peer uid %d", got, peerUID)
		}
		if got := otherRun("stat", "-c", "%u", "/home/other"); got != "2000" {
			t.Fatalf("/home/other is owned by uid %s, want 2000", got)
		}
		if got := otherRun("find", "/home/other", "-maxdepth", "2", "-name", "mcp-*.log"); got == "" {
			t.Fatalf("/home/other holds no MCP log; the other account's session did not use its own home")
		}
		if got := peerRun("find", "/home/peer", "-user", "2000"); got != "" {
			t.Fatalf("files of uid 2000 are under /home/peer: %s", got)
		}
		runtimeDir := fmt.Sprintf("/tmp/peers-%d", peerUID)
		if got := peerRun("stat", "-c", "%u %a", runtimeDir); got != fmt.Sprintf("%d 700", peerUID) {
			t.Fatalf("%s is %q, want a 0700 directory of uid %d", runtimeDir, got, peerUID)
		}
		if got := peerRun("find", runtimeDir, "-user", "2000"); got != "" {
			t.Fatalf("files of uid 2000 are under the peer runtime directory: %s", got)
		}
		if res := host.Exec(t, []string{"stat", "-c", "%u", "/tmp/peers-2000"}, nil); res.ExitCode == 0 {
			if got := strings.TrimSpace(res.Stdout); got != "2000" {
				t.Fatalf("/tmp/peers-2000 is owned by uid %s, want 2000", got)
			}
		}
	})
}

// accountsAsOther runs argv in nodeName as the other account, with that
// account's home directory in its environment.
func accountsAsOther(t *testing.T, c *harness.Cluster, nodeName string, env map[string]string, argv ...string) harness.ExecResult {
	t.Helper()
	full := make(map[string]string, len(env)+1)
	for name, value := range env {
		full[name] = value
	}
	full["HOME"] = "/home/other"
	return c.ExecAs(t, nodeName, "other", full, argv...)
}

func accountsOneshotRejected(t *testing.T, c *harness.Cluster, nodeName, socket, name string) node.ToolResult {
	t.Helper()
	var result node.ToolResult
	harness.Eventually(t, harness.EventTimeout, "oneshot-session reports the credential rejection", func() (bool, string) {
		// --env, not the process environment, carries the variables to the MCP
		// server process: oneshot-session builds that environment itself.
		out := accountsAsOther(t, c, nodeName, nil,
			"e2e-node", "oneshot-session", "--name", name, "--bin", "peers",
			"--env", "PEERS_TEST_SOCKET="+socket)
		if out.ExitCode != 0 {
			return false, fmt.Sprintf("oneshot-session exited %d: %s", out.ExitCode, out.Stderr)
		}
		if err := json.Unmarshal([]byte(out.Stdout), &result); err != nil {
			return false, fmt.Sprintf("decoding the ToolResult %q: %v", out.Stdout, err)
		}
		if !result.IsError {
			return false, "list_agents succeeded for the other account: " + result.Text
		}
		if strings.Contains(result.Text, "still being set up") {
			return false, result.Text
		}
		return true, ""
	})
	return result
}

func accountsLogRecord(data []byte, event string, uid int) bool {
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "{") {
			continue
		}
		var record struct {
			Event string `json:"event"`
			UID   *int   `json:"uid"`
		}
		if json.Unmarshal([]byte(line), &record) != nil {
			continue
		}
		if record.Event == event && record.UID != nil && *record.UID == uid {
			return true
		}
	}
	return false
}

func accountsUID(t *testing.T, host *harness.Node, argv ...string) int {
	t.Helper()
	res := host.Exec(t, argv, nil)
	if res.ExitCode != 0 {
		t.Fatalf("%v exited %d: %s", argv, res.ExitCode, res.Stderr)
	}
	uid, err := strconv.Atoi(strings.TrimSpace(res.Stdout))
	if err != nil {
		t.Fatalf("%v printed %q, not an account id", argv, res.Stdout)
	}
	return uid
}

func accountsListAgentsPoll(t *testing.T, deadline time.Time, s *harness.Session) (mcpserver.ListAgentsOut, string) {
	t.Helper()
	return pollDecode[mcpserver.ListAgentsOut](t, deadline, s, "list_agents", nil)
}

func accountsAddressName(address string) string {
	name, _, _ := strings.Cut(address, "@")
	return name
}
