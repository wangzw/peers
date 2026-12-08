package config

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// recordHandler is a slog.Handler that keeps every record it is given.
type recordHandler struct {
	mu      sync.Mutex
	records []slog.Record
}

func (h *recordHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *recordHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.records = append(h.records, r.Clone())
	return nil
}

func (h *recordHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *recordHandler) WithGroup(string) slog.Handler      { return h }

func (h *recordHandler) snapshot() []slog.Record {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]slog.Record(nil), h.records...)
}

func recordNamesKey(r slog.Record, key string) bool {
	if strings.Contains(r.Message, key) {
		return true
	}
	found := false
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == "key" && a.Value.Kind() == slog.KindString && a.Value.String() == key {
			found = true
			return false
		}
		return true
	})
	return found
}

// warnRecordsNaming counts the Warn records that name key.
func warnRecordsNaming(records []slog.Record, key string) int {
	n := 0
	for _, r := range records {
		if r.Level == slog.LevelWarn && recordNamesKey(r, key) {
			n++
		}
	}
	return n
}

// newEmbeddedTestCore builds a core for the embedded-loading tests without
// publishing it.
func newEmbeddedTestCore(t *testing.T, logger *slog.Logger) *core {
	t.Helper()
	c := newCore()
	c.mode = ModeEmbedded
	c.logger = logger
	c.hostname = func() (string, error) { return "hostA", nil }
	c.now = func() time.Time { return time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC) }
	t.Cleanup(c.close)
	return c
}

func writeEmbeddedConfig(t *testing.T, dir, body string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, "config.yaml"), []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
}

// TestLoadEmbeddedInMemory checks the in-memory form: every path is empty, the
// fixed keys read empty and nothing touches the home or runtime directory.
func TestLoadEmbeddedInMemory(t *testing.T) {
	installCoreForTest(t, nil)
	t.Cleanup(Close)

	base := t.TempDir()
	home := filepath.Join(base, "home")
	if err := os.Mkdir(home, 0o700); err != nil {
		t.Fatal(err)
	}
	runtime := filepath.Join(base, "runtime")
	oldRoot, oldHome := runtimeRoot, homeDirSource
	runtimeRoot = func(int) string { return runtime }
	homeDirSource = func() (string, error) { return home, nil }
	t.Cleanup(func() { runtimeRoot = oldRoot; homeDirSource = oldHome })

	if err := LoadEmbedded(EmbeddedOptions{Logger: slog.New(&recordHandler{})}); err != nil {
		t.Fatalf("LoadEmbedded() error = %v", err)
	}

	if got := Paths(); !got.InMemory || got.RuntimeDir != "" || got.ConfigFile != "" || got.DataDir != "" || got.AuditLog != "" {
		t.Errorf("Paths() = %+v, want PathSet{InMemory: true}", got)
	}
	for _, key := range embeddedFixedKeys {
		v, err := Get(key)
		if err != nil {
			t.Fatalf("Get(%q) error = %v", key, err)
		}
		if v.Kind == KindStringList {
			if len(v.Strings) != 0 {
				t.Errorf("Get(%q) = %v, want an empty list", key, v.Strings)
			}
			continue
		}
		if v.String != "" {
			t.Errorf("Get(%q) = %q, want the empty value", key, v.String)
		}
	}
	if got := ConfigDigest(); got != "" {
		t.Errorf("ConfigDigest() = %q, want empty", got)
	}
	if got := Relays(); got != nil {
		t.Errorf("Relays() = %v, want nil", got)
	}
	if entries, err := os.ReadDir(home); err != nil || len(entries) != 0 {
		t.Errorf("the home directory holds %d entries, err %v; want none", len(entries), err)
	}
	if _, err := os.Stat(runtime); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the runtime directory exists, err %v; want none", err)
	}
}

// TestLoadEmbeddedPersistDirAdoptsStoredValues checks the persistence
// directory's path set, adopted values, and the ignored fixed and static keys.
func TestLoadEmbeddedPersistDirAdoptsStoredValues(t *testing.T) {
	installCoreForTest(t, nil)
	t.Cleanup(Close)

	p := t.TempDir()
	writeEmbeddedConfig(t, p, `broker:
  public: true
  listen: 127.0.0.1:19000
  local_socket_mode: "0600"
log:
  level: debug
pairing:
  static_key: abcdefghijklmnop
`)

	rec := &recordHandler{}
	if err := LoadEmbedded(EmbeddedOptions{PersistDir: p, Logger: slog.New(rec)}); err != nil {
		t.Fatalf("LoadEmbedded() error = %v", err)
	}

	want := PathSet{
		DataDir:    p,
		ConfigFile: filepath.Join(p, "config.yaml"),
		AuditLog:   filepath.Join(p, "audit.log"),
	}
	if got := Paths(); got != want {
		t.Errorf("Paths() = %+v, want %+v", got, want)
	}
	if v, err := Get("broker.public"); err != nil || !v.Bool {
		t.Errorf("Get(broker.public) = %v, %v; want true", v, err)
	}
	if v, err := Get("log.level"); err != nil || v.String != "debug" {
		t.Errorf("Get(log.level) = %v, %v; want debug", v, err)
	}
	if v, err := Get("broker.listen"); err != nil || v.String != "" {
		t.Errorf("Get(broker.listen) = %v, %v; want the empty value", v, err)
	}
	if v, err := Get("broker.local_socket_mode"); err != nil || v.String != "" {
		t.Errorf("Get(broker.local_socket_mode) = %v, %v; want the empty value", v, err)
	}
	for _, key := range []string{"broker.listen", "broker.local_socket_mode", "pairing.static_key"} {
		if n := warnRecordsNaming(rec.snapshot(), key); n != 1 {
			t.Errorf("the logger recorded %d Warn lines naming %q, want 1", n, key)
		}
	}
}

// TestLoadEmbeddedAbsentConfigUsesDefaults checks that a persistence directory
// with no configuration file starts from the defaults.
func TestLoadEmbeddedAbsentConfigUsesDefaults(t *testing.T) {
	installCoreForTest(t, nil)
	t.Cleanup(Close)

	p := t.TempDir()
	if err := LoadEmbedded(EmbeddedOptions{PersistDir: p, Logger: slog.New(&recordHandler{})}); err != nil {
		t.Fatalf("LoadEmbedded() error = %v", err)
	}
	if v, err := Get("log.level"); err != nil || v.String != "info" {
		t.Errorf("Get(log.level) = %v, %v; want the default info", v, err)
	}
	if v, err := Get("broker.public"); err != nil || v.Bool {
		t.Errorf("Get(broker.public) = %v, %v; want the default false", v, err)
	}
	if v, err := Get("broker.local_socket_mode"); err != nil || v.String != "" {
		t.Errorf("Get(broker.local_socket_mode) = %v, %v; want the empty value", v, err)
	}
}

// TestLoadEmbeddedLogsOnlyThroughGivenLogger checks that no run-log line,
// including the ignored-key Warn lines, reaches slog.Default.
func TestLoadEmbeddedLogsOnlyThroughGivenLogger(t *testing.T) {
	installCoreForTest(t, nil)
	t.Cleanup(Close)

	oldDefault := slog.Default()
	defaultRec := &recordHandler{}
	slog.SetDefault(slog.New(defaultRec))
	t.Cleanup(func() { slog.SetDefault(oldDefault) })

	p := t.TempDir()
	writeEmbeddedConfig(t, p, "broker:\n  listen: 127.0.0.1:19000\n")
	rec := &recordHandler{}
	if err := LoadEmbedded(EmbeddedOptions{PersistDir: p, Logger: slog.New(rec)}); err != nil {
		t.Fatalf("LoadEmbedded() error = %v", err)
	}
	if n := warnRecordsNaming(rec.snapshot(), "broker.listen"); n != 1 {
		t.Errorf("the given logger recorded %d Warn lines, want 1", n)
	}
	if got := defaultRec.snapshot(); len(got) != 0 {
		t.Errorf("slog.Default recorded %d lines, want none", len(got))
	}
}

// TestLoadEmbeddedOnlyOnceAndAfterClose checks the singleton rule in both
// directions and loading again after Close.
func TestLoadEmbeddedOnlyOnceAndAfterClose(t *testing.T) {
	installCoreForTest(t, nil)
	t.Cleanup(Close)

	base := t.TempDir()
	oldRoot, oldHome := runtimeRoot, homeDirSource
	runtimeRoot = func(int) string { return filepath.Join(base, "runtime") }
	homeDirSource = func() (string, error) { return filepath.Join(base, "home"), nil }
	t.Cleanup(func() { runtimeRoot = oldRoot; homeDirSource = oldHome })

	logger := slog.New(&recordHandler{})
	if err := LoadEmbedded(EmbeddedOptions{Logger: logger}); err != nil {
		t.Fatalf("LoadEmbedded() error = %v", err)
	}
	if err := LoadEmbedded(EmbeddedOptions{Logger: logger}); !errors.Is(err, ErrAlreadyLoaded) {
		t.Fatalf("second LoadEmbedded() error = %v, want ErrAlreadyLoaded", err)
	}
	if err := Load(ModeUser, ""); !errors.Is(err, ErrAlreadyLoaded) {
		t.Fatalf("Load() after LoadEmbedded() error = %v, want ErrAlreadyLoaded", err)
	}
	Close()
	if err := LoadEmbedded(EmbeddedOptions{Logger: logger}); err != nil {
		t.Fatalf("LoadEmbedded() after Close error = %v", err)
	}
}

// TestLoadEmbeddedRefusedAfterLoad checks that LoadEmbedded is refused while a
// user Broker's configuration is loaded.
func TestLoadEmbeddedRefusedAfterLoad(t *testing.T) {
	installCoreForTest(t, nil)

	home := t.TempDir()
	c := newLoadTestCore(t, home, nil)
	if err := c.load(ModeUser, ""); err != nil {
		t.Fatalf("load(ModeUser) error = %v", err)
	}
	installCoreForTest(t, c)

	if err := LoadEmbedded(EmbeddedOptions{Logger: slog.New(&recordHandler{})}); !errors.Is(err, ErrAlreadyLoaded) {
		t.Fatalf("LoadEmbedded() after Load error = %v, want ErrAlreadyLoaded", err)
	}
	if currentCore() != c {
		t.Fatal("LoadEmbedded replaced the loaded core")
	}
}

// TestLoadEmbeddedNilLoggerPanics checks the required Logger.
func TestLoadEmbeddedNilLoggerPanics(t *testing.T) {
	installCoreForTest(t, nil)
	defer func() {
		if recover() == nil {
			t.Error("LoadEmbedded with a nil Logger did not panic")
		}
	}()
	_ = LoadEmbedded(EmbeddedOptions{})
}

// TestLoadEmbeddedRejectsRelativePersistDir checks the absolute-path rule.
func TestLoadEmbeddedRejectsRelativePersistDir(t *testing.T) {
	installCoreForTest(t, nil)
	t.Cleanup(Close)

	err := LoadEmbedded(EmbeddedOptions{PersistDir: "relative/dir", Logger: slog.New(&recordHandler{})})
	if !errors.Is(err, ErrInvalidValue) {
		t.Fatalf("LoadEmbedded() error = %v, want ErrInvalidValue", err)
	}
	if !strings.Contains(err.Error(), "--persist-dir") {
		t.Errorf("error %q does not name --persist-dir", err)
	}
	if currentCore() != nil {
		t.Fatal("LoadEmbedded published a core after the path error")
	}
}

// TestLoadEmbeddedRejectsInvalidStoredValue checks that an invalid value of an
// adopted key fails the load.
func TestLoadEmbeddedRejectsInvalidStoredValue(t *testing.T) {
	installCoreForTest(t, nil)
	t.Cleanup(Close)

	p := t.TempDir()
	writeEmbeddedConfig(t, p, "log:\n  level: trace\n")
	err := LoadEmbedded(EmbeddedOptions{PersistDir: p, Logger: slog.New(&recordHandler{})})
	if err == nil || !strings.Contains(err.Error(), "log.level") {
		t.Fatalf("LoadEmbedded() error = %v, want a failure naming log.level", err)
	}
	if currentCore() != nil {
		t.Fatal("LoadEmbedded published a core after a stored invalid value")
	}
}

// TestLoadEmbeddedUnreadableConfigIsDataUnavailable checks that a read failure
// of the persistence directory's configuration file matches ErrDataUnavailable.
func TestLoadEmbeddedUnreadableConfigIsDataUnavailable(t *testing.T) {
	rec := &recordHandler{}
	c := newEmbeddedTestCore(t, slog.New(rec))
	c.readFile = func(string) ([]byte, error) { return nil, errors.New("permission denied") }

	err := c.loadEmbedded(EmbeddedOptions{PersistDir: t.TempDir(), Logger: slog.New(rec)})
	if !errors.Is(err, ErrDataUnavailable) {
		t.Fatalf("loadEmbedded() error = %v, want ErrDataUnavailable", err)
	}
}
