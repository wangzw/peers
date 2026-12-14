//go:build e2e

package syscontainer

import (
	"context"
	"os/exec"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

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
