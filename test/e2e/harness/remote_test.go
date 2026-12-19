package harness

import (
	"encoding/json"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/ctl"
	"github.com/wangzw/peers/test/e2e/node"
)

// TestRemoteSessionExtraMCPArgs checks that a remote-backend session carries
// extra MCP arguments to its MCP server through both startSession and
// tryStartSession, after the base arguments.
func TestRemoteSessionExtraMCPArgs(t *testing.T) {
	executable, err := os.Executable()
	if err != nil {
		t.Fatalf("locating the test binary: %v", err)
	}
	dir := t.TempDir()
	agent := node.NewAgent(node.NewTB("remote-args", t.TempDir()), node.BaseEnv{Home: t.TempDir(), Path: os.Getenv("PATH")}, executable, dir)
	t.Cleanup(func() { _ = agent.Close() })

	socket := filepath.Join(newSocketTempDir(t, "ctl.sock"), "ctl.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatalf("listening on %s: %v", socket, err)
	}
	server := &http.Server{Handler: ctl.NewHandler(agent)}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })
	client := ctl.Dial(socket)
	t.Cleanup(client.Close)

	remote := &Node{impl: &remoteNode{t: t, name: "remote", client: client, homeDir: t.TempDir()}}

	extras := []string{"--embedded-broker", "--relay", "r1=relay1:443"}
	want := append(append([]string(nil), node.MCPArgs("")...), extras...)
	env := map[string]string{"E2E_HARNESS_STUB": "mcp", "GORACE": "atexit_sleep_ms=0"}

	started := remote.StartSession(t, SessionSpec{
		Name:         "start-session",
		StartMCP:     true,
		Env:          env,
		ExtraMCPArgs: extras,
	})
	if got := callEchoArgs(t, started); !slices.Equal(got, want) {
		t.Errorf("startSession stub arguments = %v, want %v", got, want)
	}

	tried, err := remote.TryStartSession(SessionSpec{
		Name:         "try-start-session",
		StartMCP:     true,
		Env:          env,
		ExtraMCPArgs: extras,
	})
	if err != nil {
		t.Fatalf("TryStartSession: %v", err)
	}
	if got := callEchoArgs(t, tried); !slices.Equal(got, want) {
		t.Errorf("tryStartSession stub arguments = %v, want %v", got, want)
	}
}

// TestRemoteSessionSpecRecordFields checks that the session spec's record
// fields reach the simulated session record through both startSession and
// tryStartSession.
func TestRemoteSessionSpecRecordFields(t *testing.T) {
	executable, err := os.Executable()
	if err != nil {
		t.Fatalf("locating the test binary: %v", err)
	}
	dir := t.TempDir()
	agent := node.NewAgent(node.NewTB("remote-fields", t.TempDir()), node.BaseEnv{Home: t.TempDir(), Path: os.Getenv("PATH")}, executable, dir)
	t.Cleanup(func() { _ = agent.Close() })

	socket := filepath.Join(newSocketTempDir(t, "ctl.sock"), "ctl.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatalf("listening on %s: %v", socket, err)
	}
	server := &http.Server{Handler: ctl.NewHandler(agent)}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })
	client := ctl.Dial(socket)
	t.Cleanup(client.Close)

	remote := &Node{impl: &remoteNode{t: t, name: "remote", client: client, homeDir: t.TempDir()}}

	started := time.UnixMilli(1766200001111)
	session := remote.StartSession(t, SessionSpec{
		Name:      "fields",
		PID:       4321,
		SessionID: "sess-remote",
		StartedAt: started,
		JobID:     "job-remote",
	})
	defer session.End(t)

	record := readSessionRecord(t, session.Fake().RecordPath())
	if got, want := record["pid"], float64(4321); got != want {
		t.Errorf("record pid = %v, want %v", got, want)
	}
	if got, want := record["sessionId"], "sess-remote"; got != want {
		t.Errorf("record sessionId = %v, want %v", got, want)
	}
	if got, want := record["startedAt"], float64(started.UnixMilli()); got != want {
		t.Errorf("record startedAt = %v, want %v", got, want)
	}
	if got, want := record["jobId"], "job-remote"; got != want {
		t.Errorf("record jobId = %v, want %v", got, want)
	}

	plain, err := remote.TryStartSession(SessionSpec{
		Name:        "plain",
		PID:         4322,
		SessionID:   "sess-remote-plain",
		NoStartedAt: true,
	})
	if err != nil {
		t.Fatalf("TryStartSession: %v", err)
	}
	defer plain.End(t)
	if plainRecord := readSessionRecord(t, plain.Fake().RecordPath()); plainRecord["startedAt"] != nil {
		t.Errorf("record startedAt = %v, want it absent with NoStartedAt", plainRecord["startedAt"])
	}
}

// TestRemoteFakeTranscriptOperations checks that the remote fake's SetJobID,
// AppendTranscript and AppendContinuedIn reach the simulated session's record
// and transcripts.
func TestRemoteFakeTranscriptOperations(t *testing.T) {
	executable, err := os.Executable()
	if err != nil {
		t.Fatalf("locating the test binary: %v", err)
	}
	dir := t.TempDir()
	agent := node.NewAgent(node.NewTB("remote-transcripts", t.TempDir()), node.BaseEnv{Home: t.TempDir(), Path: os.Getenv("PATH")}, executable, dir)
	t.Cleanup(func() { _ = agent.Close() })

	socket := filepath.Join(newSocketTempDir(t, "ctl.sock"), "ctl.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatalf("listening on %s: %v", socket, err)
	}
	server := &http.Server{Handler: ctl.NewHandler(agent)}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })
	client := ctl.Dial(socket)
	t.Cleanup(client.Close)

	remote := &Node{impl: &remoteNode{t: t, name: "remote", client: client, homeDir: t.TempDir()}}
	session := remote.StartSession(t, SessionSpec{Name: "fake-ops"})
	defer session.End(t)
	fake := session.Fake()

	fake.SetJobID("job-remote")
	record := readSessionRecord(t, fake.RecordPath())
	if got, want := record["jobId"], "job-remote"; got != want {
		t.Errorf("record jobId = %v, want %v", got, want)
	}

	firstMod := time.UnixMilli(1766200023456)
	fake.AppendTranscript("proj", "s1", []byte("hello\n"), firstMod)
	path := filepath.Join(fake.ConfigDir(), "projects", "proj", "s1.jsonl")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading transcript: %v", err)
	}
	if got, want := string(data), "hello\n"; got != want {
		t.Fatalf("transcript = %q, want %q", got, want)
	}
	stat, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat transcript: %v", err)
	}
	if got, want := stat.ModTime().UnixMilli(), firstMod.UnixMilli(); got != want {
		t.Errorf("transcript mod time = %d, want %d", got, want)
	}

	secondMod := time.UnixMilli(1766200024567)
	fake.AppendContinuedIn("proj", "s1", "s0", secondMod)
	data, err = os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading transcript after continued-in: %v", err)
	}
	want := "hello\n{\"type\":\"continued-in\",\"sessionId\":\"s1\",\"continuedInSessionId\":\"s0\"}\n"
	if got := string(data); got != want {
		t.Fatalf("transcript = %q, want %q", got, want)
	}
	stat, err = os.Stat(path)
	if err != nil {
		t.Fatalf("stat transcript after continued-in: %v", err)
	}
	if got, want := stat.ModTime().UnixMilli(), secondMod.UnixMilli(); got != want {
		t.Errorf("transcript mod time = %d, want %d", got, want)
	}
}

// TestRemoteCallKeepsTheNodeErrorAtTheToolBound checks that a tool call whose
// handler runs to its bound returns the node's own error naming the tool, not
// the control client's bare timeout, so the failure names where it stopped.
func TestRemoteCallKeepsTheNodeErrorAtTheToolBound(t *testing.T) {
	executable, err := os.Executable()
	if err != nil {
		t.Fatalf("locating the test binary: %v", err)
	}
	dir := t.TempDir()
	agent := node.NewAgent(node.NewTB("remote-bound", t.TempDir()), node.BaseEnv{Home: t.TempDir(), Path: os.Getenv("PATH")}, executable, dir)
	t.Cleanup(func() { _ = agent.Close() })

	socket := filepath.Join(newSocketTempDir(t, "ctl.sock"), "ctl.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatalf("listening on %s: %v", socket, err)
	}
	server := &http.Server{Handler: ctl.NewHandler(agent)}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })
	client := ctl.Dial(socket)
	t.Cleanup(client.Close)

	remote := &Node{impl: &remoteNode{t: t, name: "remote", client: client, homeDir: t.TempDir()}}
	s := remote.StartSession(t, SessionSpec{
		Name:     "bound",
		StartMCP: true,
		Env:      map[string]string{"E2E_HARNESS_STUB": "mcp", "GORACE": "atexit_sleep_ms=0"},
	})

	_, err = s.CallErrWithin(300*time.Millisecond, "block", nil)
	if err == nil {
		t.Fatal("CallErrWithin returned no error for a tool that outran its bound")
	}
	if !strings.Contains(err.Error(), `node: calling tool "block"`) {
		t.Fatalf("error %q does not carry the node's own error", err)
	}
}

// callEchoArgs asks the harness stub for its process arguments.
func callEchoArgs(t *testing.T, s *Session) []string {
	t.Helper()
	result := s.Call(t, "echo_args", nil)
	var out harnessStubEcho
	if err := json.Unmarshal(result.Structured, &out); err != nil {
		t.Fatalf("decoding echo_args result %q: %v", result.Structured, err)
	}
	return out.Args
}
