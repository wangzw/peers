package mcpserver

import (
	"path/filepath"
	"testing"
)

// TestClaudeCodeWriterUsesRawSocketPath checks that the writer receives the raw
// CLAUDE_CODE_MESSAGING_SOCKET value, not a cleaned path.
func TestClaudeCodeWriterUsesRawSocketPath(t *testing.T) {
	const raw = "/a//b/./s.sock"
	const token = "tok-raw"
	env := typeEnv{getenv: func(name string) string {
		switch name {
		case "CLAUDE_CODE_MESSAGING_SOCKET":
			return raw
		case "CLAUDE_CODE_MESSAGING_TOKEN":
			return token
		}
		return ""
	}}
	// The identity carries the cleaned path used for the registration statement.
	w := claudeCodeWriter(env, identity{inboxSocketPath: filepath.Clean(raw)}, writerTestLogger())
	sw, ok := w.(*sessionWriter)
	if !ok {
		t.Fatalf("writer is %T, want *sessionWriter", w)
	}
	if sw.socketPath != raw {
		t.Fatalf("socketPath = %q, want the raw value %q", sw.socketPath, raw)
	}
	if sw.token != token {
		t.Fatalf("token = %q, want %q", sw.token, token)
	}
}
