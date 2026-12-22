//go:build e2e

package e2e

import (
	"encoding/json"
	"fmt"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/test/e2e/harness"
)

// TestDegradedRun checks --allow-degraded on a container: the fatal foreground
// failures, the two degraded levels, in-place recovery, and the listen backoff.
func TestDegradedRun(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoFlat(2))
	host := c.Node("hostA")
	brokerBin := progname.Path("/usr/local/bin/peers", progname.Broker)

	identity := filepath.Join(host.AccountHome(), ".peers", "identity.key")
	audit := filepath.Join(host.AccountHome(), ".peers", "state", "audit.log")

	drConfig := func(listen string) string {
		return harness.ConfigYAML("broker:\n  listen: \"" + listen + "\"")
	}
	drNoSocket := func(t *testing.T) {
		t.Helper()
		res := host.Exec(t, []string{"sh", "-c", `test ! -S "$PEERS_TEST_RUNTIME_ROOT/$(id -u)/broker.sock"`}, nil)
		if res.ExitCode != 0 {
			t.Fatalf("a local socket was left behind: %s", strings.TrimSpace(res.Stderr))
		}
	}
	drStop := func(t *testing.T) {
		t.Helper()
		if code := host.StopBroker(t, syscall.SIGTERM); code != 0 {
			t.Fatalf("the degraded Broker exited %d on SIGTERM, want 0", code)
		}
	}
	// drHoldPort holds addr on hostA and registers a cleanup that releases it.
	// The returned function releases it once, so a failure before the caller
	// releases it does not leave the port held for the next subtest.
	drHoldPort := func(t *testing.T, addr string) (release func()) {
		t.Helper()
		id := c.HoldPort(t, "hostA", addr)
		released := false
		release = func() {
			if released {
				return
			}
			released = true
			c.ReleasePort(t, "hostA", id)
		}
		t.Cleanup(release)
		return release
	}
	// drExec bounds every one-off command, so a Broker that stays in the
	// foreground fails instead of hanging.
	drExec := func(t *testing.T, argv []string, env map[string]string) harness.ExecResult {
		t.Helper()
		return host.ExecTimeout(t, argv, env, 30*time.Second)
	}
	drLastLine := func(stderr string) string {
		lines := strings.Split(strings.TrimRight(stderr, "\n"), "\n")
		return strings.TrimSpace(lines[len(lines)-1])
	}
	drWaitStatus := func(t *testing.T, what string, want func(*localpb.StatusResponse) bool, bound time.Duration) *localpb.StatusResponse {
		t.Helper()
		// The Broker replaces the service on its local socket when it leaves
		// diagnostics only for the full service or rebinds the socket, so a
		// status call can read a closed connection.
		return host.Oracle().EventuallyStatus(t, bound, what, func(resp *localpb.StatusResponse) (bool, string) {
			if !want(resp) {
				return false, fmt.Sprintf("degraded = %+v", resp.GetDegraded())
			}
			return true, ""
		})
	}

	t.Run("REQ-broker-config-056 foreground failures exit", func(t *testing.T) {
		t.Cleanup(func() { host.ReleaseBroker(t) })
		host.WriteConfig(t, "broker: [unclosed\n")
		res := drExec(t, []string{brokerBin, "run"}, nil)
		if res.ExitCode == 0 {
			t.Fatalf("a Broker with an unparsable configuration exited 0: %s", res.Stderr)
		}
		if last := drLastLine(res.Stderr); !strings.Contains(last, "parse error") {
			t.Fatalf("the last standard-error line is %q, want the parse failure", last)
		}
		drNoSocket(t)

		res = drExec(t, []string{brokerBin, "run", "--allow-degraded"}, nil)
		if res.ExitCode == 0 {
			t.Fatalf("a degraded Broker with an unparsable configuration exited 0: %s", res.Stderr)
		}
		if last := drLastLine(res.Stderr); !strings.Contains(last, "parse error") {
			t.Fatalf("the last standard-error line is %q, want the parse failure", last)
		}
		drNoSocket(t)

		host.WriteConfig(t, drConfig(":17443"))
		release := drHoldPort(t, ":17443")
		res = drExec(t, []string{brokerBin, "run"}, nil)
		if res.ExitCode != 4 {
			t.Fatalf("the Broker exited %d with 17443 held, want 4: %s", res.ExitCode, res.Stderr)
		}
		if last := drLastLine(res.Stderr); !strings.Contains(last, "unavailable") {
			t.Fatalf("the last standard-error line is %q, want the unavailable listen address", last)
		}
		drNoSocket(t)
		release()

		start := host.StartBroker(t, harness.BrokerSpec{})
		if !start.Running {
			t.Fatalf("the Broker used to create an identity did not start: exit %d: %s", start.ExitCode, start.StderrLast)
		}
		drStop(t)
		drChmod(t, host, identity, "000")
		t.Cleanup(func() { drChmod(t, host, identity, "600") })
		res = drExec(t, []string{brokerBin, "run"}, nil)
		if res.ExitCode == 0 {
			t.Fatalf("a Broker with an unreadable identity exited 0: %s", res.Stderr)
		}
		if last := drLastLine(res.Stderr); !strings.Contains(last, "identity") {
			t.Fatalf("the last standard-error line is %q, want the identity failure", last)
		}
		drNoSocket(t)
	})

	t.Run("REQ-broker-config-060 before-lock failures exit", func(t *testing.T) {
		t.Cleanup(func() { host.ReleaseBroker(t) })
		host.WriteConfig(t, drConfig(":17443"))
		first := host.StartBroker(t, harness.BrokerSpec{})
		if !first.Running {
			t.Fatalf("the first Broker did not start: exit %d: %s", first.ExitCode, first.StderrLast)
		}
		res := host.ExecProgram(t, []string{"/usr/local/bin/peers", "run", "--allow-degraded"}, progname.Broker, nil)
		if res.ExitCode != 3 {
			t.Fatalf("a second degraded Broker exited %d, want 3: %s", res.ExitCode, res.Stderr)
		}
		host.Oracle().Hello(t)
		drStop(t)
	})

	t.Run("REQ-broker-config-057 diagnostics entry and recovery", func(t *testing.T) {
		t.Cleanup(func() { host.ReleaseBroker(t) })
		drChmod(t, host, identity, "000")
		t.Cleanup(func() { drChmod(t, host, identity, "600") })
		host.WriteConfig(t, drConfig(":17443"))
		start := host.StartBroker(t, harness.BrokerSpec{Args: []string{"--allow-degraded"}})
		if !start.Running {
			t.Fatalf("the degraded Broker did not answer: exit %d: %s", start.ExitCode, start.StderrLast)
		}

		resp := drWaitStatus(t, "the Broker reports diagnostics only", func(s *localpb.StatusResponse) bool {
			return s.GetDegraded() != nil &&
				s.GetDegraded().GetLevel() == localpb.DegradedLevel_DEGRADED_LEVEL_DIAGNOSTICS_ONLY
		}, 10*time.Second)
		if !strings.Contains(resp.GetDegraded().GetReason(), "identity") {
			t.Fatalf("reason %q does not name the identity", resp.GetDegraded().GetReason())
		}

		_, detail := host.Oracle().ListBrokers(t)
		if detail == nil || detail.GetCode() != localpb.ErrorCode_ERROR_CODE_BROKER_DEGRADED {
			t.Fatalf("ListBrokers in diagnostics = %+v, want broker_degraded", detail)
		}

		drChmod(t, host, identity, "600")
		host.WriteConfig(t, drConfig(":17443"))
		drWaitStatus(t, "the Broker leaves degraded mode", func(s *localpb.StatusResponse) bool {
			return s.GetDegraded() == nil
		}, 30*time.Second)
		if res := host.Exec(t, []string{"kill", "-0", strconv.Itoa(start.PID)}, nil); res.ExitCode != 0 {
			t.Fatalf("the Broker process %d did not survive recovery", start.PID)
		}
		drStop(t)
	})

	t.Run("REQ-broker-config-059 diagnostics from the audit log", func(t *testing.T) {
		t.Cleanup(func() { host.ReleaseBroker(t) })
		if res := host.Exec(t, []string{"mkdir", "-m", "700", "-p", filepath.Dir(audit)}, nil); res.ExitCode != 0 {
			t.Fatalf("creating the state directory: %s", res.Stderr)
		}
		if res := host.Exec(t, []string{"rm", "-f", audit}, nil); res.ExitCode != 0 {
			t.Fatalf("removing the audit log: %s", res.Stderr)
		}
		if res := host.Exec(t, []string{"mkdir", audit}, nil); res.ExitCode != 0 {
			t.Fatalf("replacing the audit log with a directory: %s", res.Stderr)
		}
		t.Cleanup(func() { _ = host.Exec(t, []string{"rmdir", audit}, nil) })
		host.WriteConfig(t, drConfig(":17443"))

		start := host.StartBroker(t, harness.BrokerSpec{Args: []string{"--allow-degraded"}})
		if !start.Running {
			t.Fatalf("the degraded Broker did not answer: exit %d: %s", start.ExitCode, start.StderrLast)
		}
		resp := drWaitStatus(t, "the audit log failure is reported", func(s *localpb.StatusResponse) bool {
			return s.GetDegraded() != nil &&
				s.GetDegraded().GetLevel() == localpb.DegradedLevel_DEGRADED_LEVEL_DIAGNOSTICS_ONLY
		}, 10*time.Second)
		if !strings.Contains(resp.GetDegraded().GetReason(), "audit") {
			t.Fatalf("reason %q does not name the audit log", resp.GetDegraded().GetReason())
		}
		if !strings.Contains(resp.GetDegraded().GetFix(), audit) {
			t.Fatalf("fix %q does not name the audit log path", resp.GetDegraded().GetFix())
		}

		session := host.StartSession(t, harness.SessionSpec{Name: "diag", StartMCP: true})
		defer session.End(t)
		for _, call := range []struct {
			tool string
			args map[string]any
		}{
			{"list_agents", nil},
			{"send_message", map[string]any{"to": "nobody@hostA.peer", "message": "while degraded"}},
			{"get_config", nil},
		} {
			// Each tool has its own poll bound, so the wait is derived from
			// call.tool.
			harness.EventuallyPoll(t, harness.ToolWaitBound(call.tool), "the session reports "+call.tool+" as degraded", func(deadline time.Time) (bool, string) {
				r, err := session.PollCall(t, deadline, call.tool, call.args)
				if err != nil {
					return false, err.Error()
				}
				if !r.IsError || r.Code() != "broker_degraded" {
					return false, "result = " + r.Text
				}
				if !strings.Contains(r.Text, "audit") {
					return false, call.tool + " text does not carry the reason: " + r.Text
				}
				return true, ""
			})
		}

		status := drExec(t, []string{brokerBin, "status"}, nil)
		if status.ExitCode == 0 {
			t.Fatalf("peers-broker status exited 0 while diagnostics only: %s", status.Stdout)
		}
		if status.Stderr != "" {
			t.Fatalf("peers-broker status stderr = %q, want empty", status.Stderr)
		}
		wantLine := "Broker: degraded (diagnostics only): " + resp.GetDegraded().GetReason()
		if !strings.Contains(status.Stdout, wantLine) {
			t.Fatalf("status stdout = %q, want the line %q", status.Stdout, wantLine)
		}
		for _, want := range []string{audit, "Fix:"} {
			if !strings.Contains(status.Stdout, want) {
				t.Fatalf("status stdout = %q, want it to contain %q", status.Stdout, want)
			}
		}

		t.Run("REQ-broker-config-112 broker list fails and points to service status", func(t *testing.T) {
			res := drExec(t, []string{"/usr/local/bin/peers", "broker", "list"}, nil)
			if res.ExitCode == 0 {
				t.Fatalf("peers broker list exited 0 in diagnostics only:\nstdout: %s\nstderr: %s", res.Stdout, res.Stderr)
			}
			out := res.Stdout + res.Stderr
			if !strings.Contains(out, "peers-broker status") {
				t.Fatalf("peers broker list does not point to peers-broker status:\nstdout: %s\nstderr: %s", res.Stdout, res.Stderr)
			}
			if strings.Contains(out, "Fix:") {
				t.Fatalf("peers broker list prints the fix line:\nstdout: %s\nstderr: %s", res.Stdout, res.Stderr)
			}

			jsonRes := drExec(t, []string{"/usr/local/bin/peers", "broker", "list", "--json"}, nil)
			if jsonRes.ExitCode == 0 {
				t.Fatalf("peers broker list --json exited 0 in diagnostics only:\nstdout: %s\nstderr: %s",
					jsonRes.Stdout, jsonRes.Stderr)
			}
			if jsonRes.Stdout != "" {
				t.Fatalf("peers broker list --json wrote %q, want nothing", jsonRes.Stdout)
			}
			if jsonRes.Stderr != res.Stderr {
				t.Fatalf("standard error with --json = %q, want the text's %q", jsonRes.Stderr, res.Stderr)
			}
		})

		if res := host.Exec(t, []string{"rmdir", audit}, nil); res.ExitCode != 0 {
			t.Fatalf("fixing the audit log path: %s", res.Stderr)
		}
		host.WriteConfig(t, drConfig(":17443"))
		drWaitStatus(t, "the Broker leaves degraded mode", func(s *localpb.StatusResponse) bool {
			return s.GetDegraded() == nil
		}, 30*time.Second)

		harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "the same session lists agents after recovery", func(deadline time.Time) (bool, string) {
			r, err := session.PollCall(t, deadline, "list_agents", nil)
			if err != nil {
				return false, err.Error()
			}
			if r.IsError {
				return false, r.Text
			}
			return true, ""
		})
		drStop(t)
	})

	t.Run("REQ-broker-config-058 local only keeps local features", func(t *testing.T) {
		hostB := c.Node("hostB")
		t.Cleanup(func() { host.ReleaseBroker(t) })
		t.Cleanup(func() { hostB.ReleaseBroker(t) })
		aConfig := srConfig("broker:\n  listen: \":17443\"")
		bConfig := srConfig()

		startA := host.StartBroker(t, harness.BrokerSpec{ConfigYAML: aConfig})
		if !startA.Running {
			t.Fatalf("hostA's Broker did not start: exit %d: %s", startA.ExitCode, startA.StderrLast)
		}
		srStartBroker(t, hostB, bConfig)
		opA, opB := srOperator(t, host), srOperator(t, hostB)
		defer opA.End(t)
		defer opB.End(t)
		alpha := srSession(t, host, "alpha")
		defer alpha.End(t)
		beta := srSession(t, hostB, "beta")
		defer beta.End(t)
		// Pair first while hostA can listen: hostA dials hostB, so the link
		// survives hostA's restart local only and the topic roster can be
		// rebuilt.
		key := srCreateKey(t, opB)
		bAddr := net.JoinHostPort(c.Addr("hostB", "net"), "17443")
		srConnect(t, opA, bAddr, key.Key).MustOK(t)
		srWaitConnected(t, host, "hostB.peer", srRelinkBound)
		srWaitConnected(t, hostB, "hostA.peer", srRelinkBound)
		srWaitSessionVisible(t, alpha, "beta")

		if code := host.StopBroker(t, syscall.SIGTERM); code != 0 {
			t.Fatalf("hostA's healthy Broker exited %d", code)
		}
		drHoldPort(t, ":17443")
		start := host.StartBroker(t, harness.BrokerSpec{ConfigYAML: aConfig, Args: []string{"--allow-degraded"}})
		if !start.Running {
			t.Fatalf("the local-only Broker did not answer: exit %d: %s", start.ExitCode, start.StderrLast)
		}
		resp := drWaitStatus(t, "the Broker reports local only", func(s *localpb.StatusResponse) bool {
			return s.GetDegraded() != nil &&
				s.GetDegraded().GetLevel() == localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY
		}, 10*time.Second)
		for _, want := range []string{":17443", "broker.listen"} {
			if !strings.Contains(resp.GetDegraded().GetReason()+resp.GetDegraded().GetFix(), want) {
				t.Fatalf("degraded text %+v does not contain %q", resp.GetDegraded(), want)
			}
		}

		status := drExec(t, []string{brokerBin, "status"}, nil)
		if status.ExitCode != 0 {
			t.Fatalf("peers-broker status in local-only degradation: exit %d\nstdout: %s\nstderr: %s",
				status.ExitCode, status.Stdout, status.Stderr)
		}
		for _, want := range []string{"Broker: degraded (local only):", ":17443"} {
			if !strings.Contains(status.Stdout, want) {
				t.Fatalf("status stdout = %q, want it to contain %q", status.Stdout, want)
			}
		}

		t.Run("REQ-broker-config-111 broker list prints no state line", func(t *testing.T) {
			res := drExec(t, []string{"/usr/local/bin/peers", "broker", "list"}, nil)
			if res.ExitCode != 0 {
				t.Fatalf("peers broker list exited %d in local-only degradation\nstdout: %s\nstderr: %s",
					res.ExitCode, res.Stdout, res.Stderr)
			}
			if !strings.Contains(res.Stdout, "hostB.peer") {
				t.Fatalf("peers broker list does not list the other Broker:\n%s", res.Stdout)
			}
			for _, unwanted := range []string{"Broker: degraded", "Fix:"} {
				if strings.Contains(res.Stdout+res.Stderr, unwanted) {
					t.Fatalf("peers broker list prints %q:\nstdout: %s\nstderr: %s", unwanted, res.Stdout, res.Stderr)
				}
			}

			jsonRes := drExec(t, []string{"/usr/local/bin/peers", "broker", "list", "--json"}, nil)
			if jsonRes.ExitCode != 0 {
				t.Fatalf("peers broker list --json exited %d in local-only degradation\nstdout: %s\nstderr: %s",
					jsonRes.ExitCode, jsonRes.Stdout, jsonRes.Stderr)
			}
			if !strings.Contains(jsonRes.Stdout, "hostB.peer") {
				t.Fatalf("peers broker list --json does not list the other Broker:\n%s", jsonRes.Stdout)
			}
			var doc map[string]json.RawMessage
			if err := json.Unmarshal([]byte(strings.TrimSuffix(jsonRes.Stdout, "\n")), &doc); err != nil {
				t.Fatalf("peers broker list --json does not parse: %v\n%s", err, jsonRes.Stdout)
			}
			for _, unwanted := range []string{"local", "offline", "degraded"} {
				if _, ok := doc[unwanted]; ok {
					t.Fatalf("the document carries %q:\n%s", unwanted, jsonRes.Stdout)
				}
			}
		})

		ss := host.Exec(t, []string{"ss", "-ltnp"}, nil)
		if ss.ExitCode != 0 {
			t.Fatalf("ss -ltnp exited %d: %s", ss.ExitCode, strings.TrimSpace(ss.Stderr))
		}
		for _, line := range bpListenLines(ss.Stdout) {
			if strings.Contains(line, ":17443") && strings.Contains(line, "peers") {
				t.Fatalf("the local-only Broker still listens: %q", line)
			}
		}

		alphaOut := slWaitRegistered(t, alpha, "alpha")
		local := srSession(t, host, "local")
		defer local.End(t)
		slWaitVisible(t, alpha, "local")
		slJoin(t, alpha, "degraded-topic")
		harness.EventuallyPoll(t, harness.TopicCallWaitBound, "alpha lists the joined topic", func(deadline time.Time) (bool, string) {
			out, state := pollDecode[mcpserver.ListTopicsOut](t, deadline, alpha, "list_topics", nil)
			if state != "" {
				return false, state
			}
			for _, name := range out.Joined {
				if name == "degraded-topic" {
					return true, ""
				}
			}
			return false, fmt.Sprintf("joined topics are %v", out.Joined)
		})

		r := alpha.Call(t, "create_pairing_key", nil)
		if !r.IsError {
			t.Fatalf("create_pairing_key in local-only mode returned %q, want an error", r.Text)
		}
		for _, want := range []string{":17443", "broker.listen"} {
			if !strings.Contains(r.Text, want) {
				t.Fatalf("create_pairing_key text %q does not contain %q", r.Text, want)
			}
		}

		localAddress := "local@" + slAlias(t, alphaOut.Self)
		send := alpha.Call(t, "send_message", map[string]any{"to": localAddress, "message": "local only works"})
		send.MustOK(t)
		frame := local.WaitFrame(t, harness.EventTimeout)
		if body := slEnvelopeBody(t, frame.Content); body != "local only works" {
			t.Fatalf("the delivered message is %q", body)
		}

		srWaitConnected(t, host, "hostB.peer", srRelinkBound)
		// hostA is the dialer, so a cut makes the link unreachable while the
		// missing listener is not the cause; the error must not carry the
		// local-only reason, and the acceptor-side reason is unit-tested, since
		// a restarted local-only Broker has an empty topic roster.
		c.Cut(t, "hostA", "hostB")
		t.Cleanup(func() { c.Restore(t) })
		harness.Eventually(t, srRelinkBound, "hostA notices the cut", func() (bool, string) {
			if srPeerConnected(t, host, "hostB.peer") {
				return false, "hostA still reports the link connected"
			}
			return true, ""
		})
		unreachable := alpha.Call(t, "send_message", map[string]any{"to": "beta@hostB.peer", "message": "after the cut"})
		unreachable.MustCode(t, "peer_unreachable")
		if reason := resp.GetDegraded().GetReason(); strings.Contains(unreachable.Text, reason) {
			t.Fatalf("a dialer-side peer_unreachable carried the acceptor's degraded reason: %q", unreachable.Text)
		}
		c.Restore(t)
		srWaitConnected(t, host, "hostB.peer", srRelinkBound)

		host.WriteConfig(t, drConfig(":17445"))
		drWaitStatus(t, "the Broker leaves degraded mode after a listen change", func(s *localpb.StatusResponse) bool {
			return s.GetDegraded() == nil
		}, 30*time.Second)
		drStop(t)
	})

	t.Run("REQ-broker-config-061 recovery listens on the new port", func(t *testing.T) {
		t.Cleanup(func() { host.ReleaseBroker(t) })
		host.WriteConfig(t, drConfig(":17443"))
		release := drHoldPort(t, ":17443")
		start := host.StartBroker(t, harness.BrokerSpec{Args: []string{"--allow-degraded"}})
		if !start.Running {
			t.Fatalf("the local-only Broker did not answer: exit %d: %s", start.ExitCode, start.StderrLast)
		}
		drWaitStatus(t, "the Broker reports local only", func(s *localpb.StatusResponse) bool {
			return s.GetDegraded() != nil &&
				s.GetDegraded().GetLevel() == localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY
		}, 10*time.Second)

		host.WriteConfig(t, drConfig(":17447"))
		drWaitStatus(t, "the Broker leaves degraded mode after a listen change", func(s *localpb.StatusResponse) bool {
			return s.GetDegraded() == nil
		}, 30*time.Second)
		addr := net.JoinHostPort(c.Addr("hostA", "net"), "17447")
		harness.Eventually(t, 10*time.Second, "hostB reaches 17447 after recovery", func() (bool, string) {
			if !c.TCPReachable(t, "hostB", addr, 2*time.Second) {
				return false, "hostB cannot reach " + addr
			}
			return true, ""
		})
		if res := host.Exec(t, []string{"kill", "-0", strconv.Itoa(start.PID)}, nil); res.ExitCode != 0 {
			t.Fatalf("the Broker process %d did not survive recovery", start.PID)
		}
		release()
		drStop(t)
	})

	t.Run("REQ-broker-config-062 listen retry reaches the address", func(t *testing.T) {
		t.Cleanup(func() { host.ReleaseBroker(t) })
		host.WriteConfig(t, drConfig(":17443"))
		release := drHoldPort(t, ":17443")
		start := host.StartBroker(t, harness.BrokerSpec{Args: []string{"--allow-degraded"}})
		if !start.Running {
			t.Fatalf("the local-only Broker did not answer: exit %d: %s", start.ExitCode, start.StderrLast)
		}
		drWaitStatus(t, "the Broker reports local only", func(s *localpb.StatusResponse) bool {
			return s.GetDegraded() != nil &&
				s.GetDegraded().GetLevel() == localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY
		}, 10*time.Second)

		release()
		addr := net.JoinHostPort(c.Addr("hostA", "net"), "17443")
		harness.Eventually(t, 2*time.Minute, "hostB reaches 17443 after the port is released", func() (bool, string) {
			if !c.TCPReachable(t, "hostB", addr, 2*time.Second) {
				return false, "hostB cannot reach " + addr
			}
			resp, detail := host.Oracle().Status(t)
			if detail != nil {
				return false, detail.GetMessage()
			}
			if resp.GetDegraded() != nil {
				return false, "the Broker still reports degraded"
			}
			return true, ""
		})
		if res := host.Exec(t, []string{"kill", "-0", strconv.Itoa(start.PID)}, nil); res.ExitCode != 0 {
			t.Fatalf("the Broker process %d did not survive the retry", start.PID)
		}
		drStop(t)
	})
}

func drChmod(t *testing.T, host *harness.Node, path, mode string) {
	t.Helper()
	res := host.Exec(t, []string{"chmod", mode, path}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("chmod %s %s: %s", mode, path, res.Stderr)
	}
}
