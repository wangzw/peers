package relay

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// captureStderr runs f with os.Stderr redirected to a pipe and returns what was
// written.
func captureStderr(t *testing.T, f func()) string {
	t.Helper()
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	old := os.Stderr
	os.Stderr = writer
	defer func() { os.Stderr = old }()
	f()
	_ = writer.Close()
	os.Stderr = old
	data, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// TestRunNilLoggerStartupFailure checks that the default run log writes one
// runlog record with event startup_failed and the error's text.
func TestRunNilLoggerStartupFailure(t *testing.T) {
	requireUserLevel(t)
	stubRelayMemory(t)
	dir := t.TempDir()
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	usersPath := filepath.Join(dir, "bad-users.yaml")
	if err := os.WriteFile(usersPath, []byte("users: hello\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	paths := testPaths(dir, configPath, usersPath)

	var runErr error
	out := captureStderr(t, func() {
		runErr = Run(context.Background(), Options{Paths: paths})
	})
	if runErr == nil {
		t.Fatal("Run = nil, want an invalid users file error")
	}
	if !strings.Contains(out, `"event":"startup_failed"`) {
		t.Errorf("the run log has no startup_failed event: %s", out)
	}
	if !strings.Contains(out, `"error":`) || !strings.Contains(out, usersPath) {
		t.Errorf("the startup_failed record does not carry the error: %s", out)
	}
}

// TestRunLoggerLevelGate checks that log.level filters the default run log as
// it filters a given one.
func TestRunLoggerLevelGate(t *testing.T) {
	write := func(level slog.Level) string {
		return captureStderr(t, func() {
			lv := new(slog.LevelVar)
			lv.Set(level)
			log := runLogger(nil, lv)
			log.Debug("a debug line")
			log.Info("an info line")
			log.Warn("a warn line")
		})
	}

	atInfo := write(slog.LevelInfo)
	if strings.Contains(atInfo, "a debug line") {
		t.Errorf("an info run log wrote a debug line: %s", atInfo)
	}
	for _, want := range []string{"an info line", "a warn line"} {
		if !strings.Contains(atInfo, want) {
			t.Errorf("an info run log did not write %q: %s", want, atInfo)
		}
	}

	atWarn := write(slog.LevelWarn)
	if strings.Contains(atWarn, "an info line") {
		t.Errorf("a warn run log wrote an info line: %s", atWarn)
	}
	if !strings.Contains(atWarn, "a warn line") {
		t.Errorf("a warn run log did not write the warn line: %s", atWarn)
	}
}
