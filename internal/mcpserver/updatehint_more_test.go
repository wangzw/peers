package mcpserver

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// TestHintTextNamesOnlyTheCommand checks the user and system forms and that
// neither names a tool.
func TestHintTextNamesOnlyTheCommand(t *testing.T) {
	for _, tc := range []struct {
		system bool
		want   string
	}{
		{false, wantHint},
		{true, wantSystemHint},
	} {
		got := hintText("0.1.1", "0.1.0", tc.system)
		if got != tc.want {
			t.Errorf("hintText(system=%v) = %q, want %q", tc.system, got, tc.want)
		}
		if strings.Contains(got, "update_broker") || strings.Contains(got, "tool") {
			t.Errorf("hintText(system=%v) = %q names a tool", tc.system, got)
		}
	}
}

// recordHandler captures the messages and attributes logged through it.
type recordHandler struct {
	mu    sync.Mutex
	lines []string
}

func (h *recordHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *recordHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.lines = append(h.lines, r.Message)
	r.Attrs(func(a slog.Attr) bool {
		h.lines = append(h.lines, a.String())
		return true
	})
	return nil
}

func (h *recordHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, a := range attrs {
		h.lines = append(h.lines, a.String())
	}
	return h
}

func (h *recordHandler) WithGroup(string) slog.Handler { return h }

func (h *recordHandler) messages() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.lines...)
}

// TestUpdateHintUsesFallbackCurrentVersion describes a Broker with no current
// version using this process's version.
func TestUpdateHintUsesFallbackCurrentVersion(t *testing.T) {
	u := &updateHint{
		source: func(context.Context) (updateStatus, error) {
			return updateStatus{AvailableVersion: "0.2.0"}, nil
		},
		fallbackCurrent: "0.1.0",
	}
	handler := u.middleware(func(context.Context, string, mcp.Request) (mcp.Result, error) {
		return &mcp.CallToolResult{}, nil
	})
	res, err := handler(context.Background(), toolsCallMethod, nil)
	if err != nil {
		t.Fatalf("middleware: %v", err)
	}
	call, ok := res.(*mcp.CallToolResult)
	if !ok || len(call.Content) == 0 {
		t.Fatalf("result = %+v, want the hint appended", res)
	}
	text, ok := call.Content[len(call.Content)-1].(*mcp.TextContent)
	if !ok || !strings.Contains(text.Text, "this Broker runs 0.1.0") {
		t.Fatalf("hint = %+v, want it to use the fallback current version", call.Content)
	}
}

// TestUpdateHintRecoversFromPanic logs a panicking source and keeps the tool
// result.
func TestUpdateHintRecoversFromPanic(t *testing.T) {
	handler := &recordHandler{}
	u := &updateHint{
		source: func(context.Context) (updateStatus, error) {
			panic("boom")
		},
		log: slog.New(handler),
	}
	next := func(context.Context, string, mcp.Request) (mcp.Result, error) {
		return &mcp.CallToolResult{}, nil
	}
	res, err := u.middleware(next)(context.Background(), toolsCallMethod, nil)
	if err != nil {
		t.Fatalf("middleware: %v", err)
	}
	call, ok := res.(*mcp.CallToolResult)
	if !ok || len(call.Content) != 0 {
		t.Fatalf("result = %+v, want the tool result without a hint", res)
	}
	want := "panic in the update check"
	for _, message := range handler.messages() {
		if message == want {
			return
		}
	}
	t.Fatalf("log messages = %v, want %q", handler.messages(), want)
}
