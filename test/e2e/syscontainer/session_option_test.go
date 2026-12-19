//go:build e2e

package syscontainer

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/wangzw/peers/internal/testkit/fakesession"
)

// TestSessionOptionFakeFields checks that the session record options set the
// simulated session's process id, session id, start time and job id, that
// WithoutStartedAt leaves startedAt out, and that the options reach the fake's
// record.
func TestSessionOptionFakeFields(t *testing.T) {
	started := time.UnixMilli(1766200000789)
	var cfg sessionConfig
	WithPID(4321)(&cfg)
	WithSessionID("sess-options")(&cfg)
	WithStartedAt(started)(&cfg)
	WithJobID("job-options")(&cfg)
	if cfg.pid != 4321 || cfg.sessionID != "sess-options" || !cfg.startedAt.Equal(started) || cfg.jobID != "job-options" {
		t.Fatalf("session config = %+v, want pid 4321, session id sess-options, startedAt %v and job job-options", cfg, started)
	}

	fake := fakesession.New(t, fakesession.Options{
		ConfigDir:   t.TempDir(),
		Name:        "options",
		PID:         cfg.pid,
		SessionID:   cfg.sessionID,
		StartedAt:   cfg.startedAt,
		NoStartedAt: cfg.noStartedAt,
		JobID:       cfg.jobID,
		NoBind:      true,
	})
	record := sessionOptionRecord(t, fake.RecordPath())
	if got, want := record["pid"], float64(4321); got != want {
		t.Errorf("record pid = %v, want %v", got, want)
	}
	if got, want := record["sessionId"], "sess-options"; got != want {
		t.Errorf("record sessionId = %v, want %v", got, want)
	}
	if got, want := record["startedAt"], float64(started.UnixMilli()); got != want {
		t.Errorf("record startedAt = %v, want %v", got, want)
	}
	if got, want := record["jobId"], "job-options"; got != want {
		t.Errorf("record jobId = %v, want %v", got, want)
	}

	var plain sessionConfig
	WithPID(4322)(&plain)
	WithSessionID("sess-plain")(&plain)
	WithoutStartedAt()(&plain)
	if !plain.noStartedAt {
		t.Fatal("WithoutStartedAt did not set noStartedAt")
	}
	plainFake := fakesession.New(t, fakesession.Options{
		ConfigDir:   t.TempDir(),
		Name:        "plain",
		PID:         plain.pid,
		SessionID:   plain.sessionID,
		StartedAt:   plain.startedAt,
		NoStartedAt: plain.noStartedAt,
		NoBind:      true,
	})
	plainRecord := sessionOptionRecord(t, plainFake.RecordPath())
	if _, ok := plainRecord["startedAt"]; ok {
		t.Errorf("record startedAt = %v, want it absent with WithoutStartedAt", plainRecord["startedAt"])
	}
}

func sessionOptionRecord(t *testing.T, path string) map[string]any {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading record %s: %v", path, err)
	}
	var record map[string]any
	if err := json.Unmarshal(data, &record); err != nil {
		t.Fatalf("decoding record %s: %v", path, err)
	}
	return record
}

// TestSessionOptionsWorkdirAndMeta checks the effects a Codex session needs: the
// MCP process runs in the chosen working directory, and the session's metadata
// reaches the server in _meta.
func TestSessionOptionsWorkdirAndMeta(t *testing.T) {
	const threadID = "11111111-2222-4333-8444-555555555555"
	var cfg sessionConfig
	WithWorkdir("/home/other/alpha")(&cfg)
	WithMeta(map[string]any{"threadId": threadID})(&cfg)

	cmd := exec.Command("true")
	applyWorkdir(cmd, cfg.workdir)
	if cmd.Dir != "/home/other/alpha" {
		t.Errorf("process working directory = %q, want /home/other/alpha", cmd.Dir)
	}

	var got map[string]any
	srv := mcp.NewServer(&mcp.Implementation{Name: "stub", Version: "0"}, nil)
	mcp.AddTool(srv, &mcp.Tool{Name: "echo"}, func(_ context.Context, req *mcp.CallToolRequest, _ struct{}) (*mcp.CallToolResult, any, error) {
		got = map[string]any(req.Params.Meta)
		return &mcp.CallToolResult{}, nil, nil
	})
	serverTransport, clientTransport := mcp.NewInMemoryTransports()
	ctx := context.Background()
	serverSession, err := srv.Connect(ctx, serverTransport, nil)
	if err != nil {
		t.Fatalf("connecting the stub server: %v", err)
	}
	defer func() { _ = serverSession.Close() }()
	client := mcp.NewClient(&mcp.Implementation{Name: "client", Version: "0"}, nil)
	clientSession, err := client.Connect(ctx, clientTransport, nil)
	if err != nil {
		t.Fatalf("connecting the stub client: %v", err)
	}
	defer func() { _ = clientSession.Close() }()
	if _, err := clientSession.CallTool(ctx, callToolParams(cfg.meta, "echo", nil)); err != nil {
		t.Fatalf("calling the stub tool: %v", err)
	}
	if got, _ := got["threadId"].(string); got != threadID {
		t.Errorf("the server received _meta threadId %q, want %q", got, threadID)
	}
}
