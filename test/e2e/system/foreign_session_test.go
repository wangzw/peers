//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

const (
	registerClientRoleEnv = "PEERS_E2E_ROLE"
	// registerAgentClientRole is the test binary's role that states a
	// RegisterAgent registration and reports the outcome.
	registerAgentClientRole = "register-agent-client"
	// registerAgentBound bounds the role's wait for the Broker's answer; a
	// registration is answered at once, so the margin covers a slow start.
	registerAgentBound      = 13 * time.Second
	registerAgentCopiedPath = "/tmp/ap-e2e-register-agent-client"
)

// TestREQBrokerConfig020_ForeignSocketOwnerRejected checks that account B
// cannot register account A's session as an agent, whichever check refuses
// the statement: the inbox socket's owner (design-broker "Registration" step
// 3) or the account of the agent that already holds the identity (step 5).
func TestREQBrokerConfig020_ForeignSocketOwnerRejected(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}

	// The configuration file must exist for the root status read to be granted.
	syscontainer.StartSystemBroker(t, "broker:\n  alias: sys\n")

	observer := syscontainer.NewSession(t, "root", "observer")
	e2eSysWaitRegistered(t, observer)

	t.Run("session not registered", func(t *testing.T) {
		// A's session owns its inbox socket, but its MCP adapter never
		// registers. Step 3 refuses on the socket's owner alone.
		const socketPath = "/tmp/ap-agent-not-registered.sock"
		_ = os.Remove(socketPath)
		listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: socketPath, Net: "unix"})
		if err != nil {
			t.Fatalf("listening on %s: %v", socketPath, err)
		}
		t.Cleanup(func() {
			_ = listener.Close()
			_ = os.Remove(socketPath)
		})
		if err := os.Lchown(socketPath, int(syscontainer.AccountUID(t, "peer")), -1); err != nil {
			t.Fatalf("lchown %s to peer: %v", socketPath, err)
		}
		if st, err := os.Lstat(socketPath); err != nil || st.Sys().(*syscall.Stat_t).Uid != syscontainer.AccountUID(t, "peer") {
			t.Fatalf("the socket owner does not belong to peer: stat %v, err %v", st, err)
		}

		result := runRegisterAgentClient(t, "other", "not-registered", socketPath)
		assertForeignRegistrationRefused(t, result)

		assertStatusAccounts(t, []string{"root"})
		assertNoAgentFromAccount(t, observer, "other")
	})

	t.Run("session registered first", func(t *testing.T) {
		a := syscontainer.NewSession(t, "peer", "a1")
		e2eSysWaitRegistered(t, a)
		socketPath := filepath.Clean(a.Fake.SocketPath())

		// A's session holds the identity now. Hand the socket to B so the owner
		// check passes and step 5 refuses because A's account holds the agent.
		if err := os.Lchown(socketPath, int(syscontainer.AccountUID(t, "other")), -1); err != nil {
			t.Fatalf("lchown %s to other: %v", socketPath, err)
		}

		result := runRegisterAgentClient(t, "other", "a1", socketPath)
		assertForeignRegistrationRefused(t, result)

		assertStatusAccounts(t, []string{"peer", "root"})
		assertNoAgentFromAccount(t, observer, "other")
		assertNoAgentFromAccount(t, a, "other")
	})
}

// assertForeignRegistrationRefused checks the refusal both steps share.
func assertForeignRegistrationRefused(t *testing.T, result registerAgentResult) {
	t.Helper()

	if result.Event != "refused" {
		t.Fatalf("the foreign RegisterAgent reported %q (code %q, message %q), want a refusal",
			result.Event, result.Code, result.Message)
	}
	if want := localpb.ErrorCode_ERROR_CODE_PERMISSION_DENIED.String(); result.Code != want {
		t.Fatalf("the foreign RegisterAgent refusal code = %q, want %q", result.Code, want)
	}
	const wantMessage = "the inbox socket does not belong to this account"
	if result.Message != wantMessage {
		t.Fatalf("the foreign RegisterAgent refusal message = %q, want %q", result.Message, wantMessage)
	}
}

// assertStatusAccounts checks that the root status lists exactly the named
// accounts, which leaves no room for an agent created by account B's statement.
func assertStatusAccounts(t *testing.T, want []string) {
	t.Helper()

	st := syscontainer.RunAsProgram(t, "root", nil, brokerProgram, "status")
	if st.ExitCode != 0 {
		t.Fatalf("peers-broker status as root: exit %d\n%s\n%s", st.ExitCode, st.Stdout, st.Stderr)
	}
	got := statusAgentAccounts(t, st.Stdout)
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("the system Broker lists the accounts %v, want %v:\n%s", got, want, st.Stdout)
	}
}

// statusAgentAccounts returns the account column of every agent in a status
// output.
func statusAgentAccounts(t *testing.T, out string) []string {
	t.Helper()

	lines := strings.Split(out, "\n")
	for i, line := range lines {
		trimmed := strings.TrimSpace(line)
		if trimmed == "Agents: none" {
			return nil
		}
		if !strings.HasPrefix(trimmed, "Agents (") {
			continue
		}
		count, err := strconv.Atoi(strings.TrimSuffix(strings.TrimPrefix(trimmed, "Agents ("), "):"))
		if err != nil {
			t.Fatalf("parsing the agent count from %q: %v", trimmed, err)
		}
		// The line after the count is the table's header; the agent rows follow.
		if i+2+count > len(lines) {
			t.Fatalf("the status output promises %d agents but ends early:\n%s", count, out)
		}
		accounts := make([]string, 0, count)
		for _, row := range lines[i+2 : i+2+count] {
			fields := strings.Fields(row)
			if len(fields) < 2 {
				t.Fatalf("agent row %q has fewer than two columns:\n%s", row, out)
			}
			accounts = append(accounts, fields[1])
		}
		return accounts
	}
	t.Fatalf("the status output has no agent list:\n%s", out)
	return nil
}

// assertNoAgentFromAccount checks that one agent's list names no agent of the
// given account.
func assertNoAgentFromAccount(t *testing.T, session *syscontainer.Session, account string) {
	t.Helper()

	out, state := e2eSysListAgentsPoll(t, time.Now().Add(harness.ListAgentsWaitBound), session, nil)
	if state != "" {
		t.Fatalf("listing agents as %s: %s", session.Account, state)
	}
	for _, agent := range out.Agents {
		if agent.Account == account {
			t.Fatalf("%s's list names an agent of account %q: %s", session.Account, account, agent.Address)
		}
	}
}

type registerAgentResult struct {
	Event   string `json:"event"`
	Code    string `json:"code,omitempty"`
	Message string `json:"message,omitempty"`
}

// runRegisterAgentClient runs the RegisterAgent client role as account and
// returns the outcome it printed.
func runRegisterAgentClient(t *testing.T, account, name, inboxSocket string) registerAgentResult {
	t.Helper()

	exe := copyTestBinary(t)
	base := syscontainer.Command(account, []string{
		registerClientRoleEnv + "=" + registerAgentClientRole,
		"PEERS_TEST_SOCKET=" + e2eSystemSocketPath,
		"E2E_NAME=" + name,
		"E2E_SOCKET=" + inboxSocket,
	}, exe)

	ctx, cancel := context.WithTimeout(context.Background(), registerAgentBound+7*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, base.Path, base.Args[1:]...)
	cmd.Env = base.Env
	cmd.Dir = base.Dir
	cmd.SysProcAttr = base.SysProcAttr
	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("running the RegisterAgent client role as %s: %v\nstdout: %s\nstderr: %s",
			account, err, strings.TrimSpace(string(out)), strings.TrimSpace(stderr.String()))
	}
	line := strings.TrimSpace(strings.SplitN(string(out), "\n", 2)[0])
	var result registerAgentResult
	if err := json.Unmarshal([]byte(line), &result); err != nil {
		t.Fatalf("decoding the RegisterAgent client answer %q: %v", line, err)
	}
	return result
}

// copyTestBinary copies the running test binary to a path account B can
// execute.
func copyTestBinary(t *testing.T) string {
	t.Helper()

	in, err := os.Open(os.Args[0])
	if err != nil {
		t.Fatalf("opening the test binary %s: %v", os.Args[0], err)
	}
	defer func() { _ = in.Close() }()

	//tmp:allow the client binary another account executes inside the container
	out, err := os.OpenFile(registerAgentCopiedPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o755)
	if err != nil {
		t.Fatalf("creating %s: %v", registerAgentCopiedPath, err)
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		t.Fatalf("copying the test binary: %v", err)
	}
	if err := out.Close(); err != nil {
		t.Fatalf("closing %s: %v", registerAgentCopiedPath, err)
	}
	if err := os.Chmod(registerAgentCopiedPath, 0o755); err != nil {
		t.Fatalf("chmod %s: %v", registerAgentCopiedPath, err)
	}
	return registerAgentCopiedPath
}

// runRegisterAgentClientRole opens one RegisterAgent stream with the statement
// the role's environment names and reports whether it completed or was
// refused, with the refusal's code and text.
func runRegisterAgentClientRole() int {
	socket := os.Getenv("PEERS_TEST_SOCKET")
	inboxSocket := os.Getenv("E2E_SOCKET")
	name := os.Getenv("E2E_NAME")

	ctx, cancel := context.WithTimeout(context.Background(), registerAgentBound)
	defer cancel()

	conn, err := grpc.NewClient("unix://"+socket, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return failRegisterAgentClientRole("dial", err)
	}
	defer func() { _ = conn.Close() }()
	client := localpb.NewLocalClient(conn)

	if _, err := client.Hello(ctx, &localpb.HelloRequest{ProtocolVersion: localpb.ProtocolVersion}); err != nil {
		return failRegisterAgentClientRole("hello", err)
	}
	stream, err := client.RegisterAgent(ctx)
	if err != nil {
		return failRegisterAgentClientRole("register", err)
	}
	cleaned := filepath.Clean(inboxSocket)
	if err := stream.Send(&localpb.AgentUp{Event: &localpb.AgentUp_Registration{
		Registration: &localpb.Registration{
			Name:            name,
			StableId:        cleaned,
			InboxSocketPath: cleaned,
		},
	}}); err != nil {
		return failRegisterAgentClientRole("send", err)
	}

	down, err := stream.Recv()
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded {
			writeRegisterAgentClientResult(registerAgentResult{Event: "timeout"})
			return 1
		}
		if detail := node.ErrorDetailOf(err); detail != nil {
			writeRegisterAgentClientResult(registerAgentResult{
				Event:   "refused",
				Code:    detail.GetCode().String(),
				Message: detail.GetMessage(),
			})
			return 0
		}
		return failRegisterAgentClientRole("recv", err)
	}
	if down.GetRegistrationComplete() == nil {
		return failRegisterAgentClientRole("event", fmt.Errorf("unexpected first event %T", down.GetEvent()))
	}
	writeRegisterAgentClientResult(registerAgentResult{Event: "complete"})
	return 0
}

func failRegisterAgentClientRole(stage string, err error) int {
	writeRegisterAgentClientResult(registerAgentResult{
		Event:   "error",
		Message: stage + ": " + err.Error(),
	})
	return 1
}

func writeRegisterAgentClientResult(result registerAgentResult) {
	data, err := json.Marshal(result)
	if err != nil {
		fmt.Fprintf(os.Stderr, "register-agent-client: %v\n", err)
		return
	}
	fmt.Println(string(data))
}
