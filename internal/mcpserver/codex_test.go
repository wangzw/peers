package mcpserver

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/adapter"
	"github.com/wangzw/peers/internal/envelope"
)

const testCodexThreadID = "01a25b4f-00d0-7233-a5e2-79aed70adc77"

// TestCodexSpec checks that the Codex spec registers on the first tool call and
// carries the hooks that timing needs.
func TestCodexSpec(t *testing.T) {
	if codexSpec.name != AgentTypeCodex {
		t.Fatalf("spec name = %q, want %q", codexSpec.name, AgentTypeCodex)
	}
	if codexSpec.timing != registerOnFirstToolCall {
		t.Fatalf("spec timing = %v, want registerOnFirstToolCall", codexSpec.timing)
	}
	checkSpecHooks(t, codexSpec)
	if slices.Contains(SupportedAgentTypes(), AgentTypeCodex) {
		t.Fatalf("SupportedAgentTypes() offers %q before the agent type is accepted", AgentTypeCodex)
	}
}

// TestCodexSpecNewWriter checks that the spec builds the queue writer for a
// registered Codex identity, sharing the process's warning state, and that a
// delivery reaches the daemon's control socket.
func TestCodexSpecNewWriter(t *testing.T) {
	server, home := startFakeCodexSocket(t, func(msg map[string]any) any {
		switch msg["id"] {
		case "initialize":
			return rpcResult("initialize", map[string]any{"userAgent": "fake"})
		case float64(1):
			return rpcResult(float64(1), map[string]any{"queuedSubmission": map[string]any{"id": "sub-1"}})
		}
		return nil
	})
	log, _ := testLogger(t)
	env := typeEnv{
		getenv: func(name string) string {
			if name == "CODEX_HOME" {
				return home
			}
			return ""
		},
		workDir: "/work/billing",
	}
	id, ok := codexSpec.identityFromCall(map[string]any{"threadId": testCodexThreadID}, env)
	if !ok {
		t.Fatalf("identityFromCall(%q) did not find an identity", testCodexThreadID)
	}
	if codexSpec.newWriter == nil {
		t.Fatal("codexSpec has no newWriter, so a registered Codex identity has no delivery writer")
	}
	writer := codexSpec.newWriter(env, id, log)
	if writer == nil {
		t.Fatal("codexSpec.newWriter built a nil writer")
	}
	w, ok := writer.(*codexQueueWriter)
	if !ok {
		t.Fatalf("spec writer is %T, want *codexQueueWriter", writer)
	}
	if w.warnings != &codexProcessWarnings {
		t.Fatal("the spec writer does not share the process's warning state")
	}
	if out := writer.Write(codexTestContext(t), codexTestDelivery()); out != adapter.Accepted {
		t.Fatalf("delivery outcome = %v, want Accepted", out)
	}
	select {
	case <-server.queueAddReceived():
	default:
		t.Fatal("the delivery did not reach the queue writer's control socket")
	}
}

// TestCodexIdentityFromCall checks a canonical thread id becomes the stable
// identifier string and the working directory supplies the name.
func TestCodexIdentityFromCall(t *testing.T) {
	workDir := filepath.Join(t.TempDir(), "billing")
	if err := os.Mkdir(workDir, 0o755); err != nil {
		t.Fatal(err)
	}
	id, ok := codexSpec.identityFromCall(map[string]any{"threadId": testCodexThreadID}, typeEnv{workDir: workDir})
	if !ok {
		t.Fatalf("identityFromCall(%q) did not find an identity", testCodexThreadID)
	}
	if want := "codex:" + testCodexThreadID; id.stableID != want {
		t.Fatalf("stableID = %q, want %q", id.stableID, want)
	}
	if id.name != "billing" {
		t.Fatalf("name = %q, want billing", id.name)
	}
	if id.inboxSocketPath != "" {
		t.Fatalf("inboxSocketPath = %q, want empty", id.inboxSocketPath)
	}
	if id.status != nil {
		t.Fatalf("status = %v, want nil", id.status)
	}
}

// TestCodexIdentityFromCallUppercase checks an uppercase thread id is
// normalized to lowercase in the stable identifier string.
func TestCodexIdentityFromCallUppercase(t *testing.T) {
	upper := strings.ToUpper(testCodexThreadID)
	id, ok := codexSpec.identityFromCall(map[string]any{"threadId": upper}, typeEnv{})
	if !ok {
		t.Fatalf("identityFromCall(%q) did not find an identity", upper)
	}
	if want := "codex:" + testCodexThreadID; id.stableID != want {
		t.Fatalf("stableID = %q, want %q", id.stableID, want)
	}
}

// TestCodexIdentityFromCallMissing checks every value the spec must refuse.
func TestCodexIdentityFromCallMissing(t *testing.T) {
	cases := []struct {
		name string
		meta map[string]any
	}{
		{"no key", map[string]any{}},
		{"non-string", map[string]any{"threadId": 42}},
		{"session name", map[string]any{"threadId": "my-work-thread"}},
		{"empty string", map[string]any{"threadId": ""}},
		{"bad hyphen", map[string]any{"threadId": "01a25b4f00d0-7233-a5e2-79aed70adc77"}},
		{"non-hex", map[string]any{"threadId": "01a25b4f-00d0-7233-a5e2-79aed70adc7g"}},
		{"too short", map[string]any{"threadId": "01a25b4f-00d0-7233-a5e2-79aed70adc7"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if id, ok := codexSpec.identityFromCall(c.meta, typeEnv{}); ok {
				t.Fatalf("identityFromCall(%v) found %+v, want missing", c.meta, id)
			}
		})
	}
}

// TestCodexName checks the name rules: the base name is normalized and checked,
// and anything unusable falls back to codex.
func TestCodexName(t *testing.T) {
	root := t.TempDir()
	longName := strings.Repeat("a", 200)
	dirNames := []string{"API Service", "a@b", longName}
	for _, name := range dirNames {
		if err := os.Mkdir(filepath.Join(root, name), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	truncated := envelope.NormalizeName(longName)
	if len(truncated) != envelope.MaxNameBytes {
		t.Fatalf("NormalizeName of a 200-byte name gave %d bytes, want %d", len(truncated), envelope.MaxNameBytes)
	}
	cases := []struct {
		name    string
		workDir string
		want    string
	}{
		{"spaces and case", filepath.Join(root, "API Service"), "api-service"},
		{"at sign", filepath.Join(root, "a@b"), AgentTypeCodex},
		{"root", "/", AgentTypeCodex},
		{"unknown", "", AgentTypeCodex},
		{"too long", filepath.Join(root, longName), truncated},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := codexName(c.workDir); got != c.want {
				t.Fatalf("codexName(%q) = %q, want %q", c.workDir, got, c.want)
			}
		})
	}
}
