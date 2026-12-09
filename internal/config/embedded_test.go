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

// TestLoadEmbeddedRelayOptionsInMemory checks that the startup options give the
// relay entries, canonicalized and in option order, without a file.
func TestLoadEmbeddedRelayOptionsInMemory(t *testing.T) {
	installCoreForTest(t, nil)
	t.Cleanup(Close)

	homeKey := testRelayKey("home")
	backupKey := testRelayKey("backup")
	err := LoadEmbedded(EmbeddedOptions{
		Relays: []RelayEntry{
			{Name: "home", Address: "Relay.Example.NET", APIKey: homeKey, Register: true},
			{Name: "backup", Address: "192.0.2.10:17445", APIKey: backupKey},
		},
		Logger: slog.New(&recordHandler{}),
	})
	if err != nil {
		t.Fatalf("LoadEmbedded() error = %v", err)
	}
	want := []RelayEntry{
		{Name: "home", Address: "relay.example.net:443", APIKey: homeKey, Register: true},
		{Name: "backup", Address: "192.0.2.10:17445", APIKey: backupKey},
	}
	if got := Relays(); !relaysEqual(got, want) {
		t.Errorf("Relays() = %+v, want %+v", got, want)
	}
	if !Paths().InMemory {
		t.Errorf("Paths() = %+v, want the in-memory set", Paths())
	}
}

// TestLoadEmbeddedRelayOptionsCreateConfigFile checks that the options are
// written to the persistence directory when it holds no configuration file,
// with mode 0600.
func TestLoadEmbeddedRelayOptionsCreateConfigFile(t *testing.T) {
	installCoreForTest(t, nil)
	t.Cleanup(Close)

	p := t.TempDir()
	key := testRelayKey("new")
	want := []RelayEntry{{Name: "new", Address: "new.example.net:443", APIKey: key, Register: true}}
	err := LoadEmbedded(EmbeddedOptions{
		PersistDir: p,
		Relays:     []RelayEntry{{Name: "new", Address: "new.example.net", APIKey: key, Register: true}},
		Logger:     slog.New(&recordHandler{}),
	})
	if err != nil {
		t.Fatalf("LoadEmbedded() error = %v", err)
	}
	if got := Relays(); !relaysEqual(got, want) {
		t.Errorf("Relays() = %+v, want %+v", got, want)
	}
	path := filepath.Join(p, "config.yaml")
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("cannot stat the written configuration file: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("configuration file mode = %o, want 0600", info.Mode().Perm())
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("cannot read the written configuration file: %v", err)
	}
	back, err := parseConfigFile(data)
	if err != nil {
		t.Fatalf("parseConfigFile() error = %v", err)
	}
	if !relaysEqual(back.relays, want) {
		t.Errorf("stored relays = %+v, want %+v", back.relays, want)
	}
}

// TestLoadEmbeddedRelayOptionsReplaceStored checks that the options replace the
// entries stored in the persistence directory as a whole, keeping the other
// configuration keys.
func TestLoadEmbeddedRelayOptionsReplaceStored(t *testing.T) {
	installCoreForTest(t, nil)
	t.Cleanup(Close)

	p := t.TempDir()
	writeEmbeddedConfig(t, p, "broker:\n  public: true\nrelays:\n  old:\n    address: old.example.net:17444\n    api_key: "+testRelayKey("old")+"\n")
	key := testRelayKey("new")
	want := []RelayEntry{{Name: "new", Address: "new.example.net:443", APIKey: key, Register: true}}
	err := LoadEmbedded(EmbeddedOptions{
		PersistDir: p,
		Relays:     []RelayEntry{{Name: "new", Address: "new.example.net", APIKey: key, Register: true}},
		Logger:     slog.New(&recordHandler{}),
	})
	if err != nil {
		t.Fatalf("LoadEmbedded() error = %v", err)
	}
	if got := Relays(); !relaysEqual(got, want) {
		t.Errorf("Relays() = %+v, want %+v", got, want)
	}
	data, err := os.ReadFile(filepath.Join(p, "config.yaml"))
	if err != nil {
		t.Fatalf("cannot read the configuration file: %v", err)
	}
	back, err := parseConfigFile(data)
	if err != nil {
		t.Fatalf("parseConfigFile() error = %v", err)
	}
	if !relaysEqual(back.relays, want) {
		t.Errorf("stored relays = %+v, want %+v", back.relays, want)
	}
	if v, err := Get("broker.public"); err != nil || !v.Bool {
		t.Errorf("Get(broker.public) = %v, %v; want true", v, err)
	}
	info, err := os.Stat(filepath.Join(p, "config.yaml"))
	if err != nil {
		t.Fatalf("cannot stat the configuration file: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("configuration file mode = %o, want 0600", info.Mode().Perm())
	}
}

// TestLoadEmbeddedStoredRelays checks that empty options apply the entries and
// keys the persistence directory stores.
func TestLoadEmbeddedStoredRelays(t *testing.T) {
	installCoreForTest(t, nil)
	t.Cleanup(Close)

	p := t.TempDir()
	key := testRelayKey("stored")
	writeEmbeddedConfig(t, p, "relays:\n  home:\n    address: Relay.Example.Net.:17444\n    api_key: "+key+"\n    trust_self_signed: true\n")
	if err := LoadEmbedded(EmbeddedOptions{PersistDir: p, Logger: slog.New(&recordHandler{})}); err != nil {
		t.Fatalf("LoadEmbedded() error = %v", err)
	}
	want := []RelayEntry{{Name: "home", Address: "relay.example.net:17444", APIKey: key, Register: true, TrustSelfSigned: true}}
	if got := Relays(); !relaysEqual(got, want) {
		t.Errorf("Relays() = %+v, want %+v", got, want)
	}
}

// TestLoadEmbeddedRelayOptionError checks that an invalid startup option fails
// the load, naming the option and the API key variable without the key's value.
func TestLoadEmbeddedRelayOptionError(t *testing.T) {
	installCoreForTest(t, nil)

	badKey := "prk_" + strings.Repeat("Z", 52)
	err := LoadEmbedded(EmbeddedOptions{
		Relays: []RelayEntry{{Name: "home", Address: "relay.example.net", APIKey: badKey}},
		Logger: slog.New(&recordHandler{}),
	})
	if !errors.Is(err, ErrInvalidValue) {
		t.Fatalf("LoadEmbedded() error = %v, want ErrInvalidValue", err)
	}
	for _, want := range []string{"--relay home", RelayKeyVariable("home")} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error does not name %q: %v", want, err)
		}
	}
	if strings.Contains(err.Error(), badKey) {
		t.Errorf("the error text carries the relay API key: %v", err)
	}
	if currentCore() != nil {
		t.Fatal("LoadEmbedded published a core after an invalid option")
	}
}

// TestLoadEmbeddedStoredRelayInvalid checks that an invalid stored entry fails
// the load naming its key and the configuration file.
func TestLoadEmbeddedStoredRelayInvalid(t *testing.T) {
	installCoreForTest(t, nil)

	p := t.TempDir()
	writeEmbeddedConfig(t, p, "relays:\n  home:\n    address: \"bad!host:17444\"\n    api_key: "+testRelayKey("home")+"\n")
	err := LoadEmbedded(EmbeddedOptions{PersistDir: p, Logger: slog.New(&recordHandler{})})
	if !errors.Is(err, ErrInvalidValue) {
		t.Fatalf("LoadEmbedded() error = %v, want ErrInvalidValue", err)
	}
	for _, want := range []string{"relays.home.address", filepath.Join(p, "config.yaml")} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error does not name %q: %v", want, err)
		}
	}
	if currentCore() != nil {
		t.Fatal("LoadEmbedded published a core after an invalid stored entry")
	}
}

// TestLoadEmbeddedPersistenceWriteFailuresAreDataUnavailable checks that a
// failed write into the persistence directory reports a data availability
// error, for the configuration file the startup relays go to and the audit log
// opened for the run.
func TestLoadEmbeddedPersistenceWriteFailuresAreDataUnavailable(t *testing.T) {
	t.Run("the configuration file write fails", func(t *testing.T) {
		rec := &recordHandler{}
		c := newEmbeddedTestCore(t, slog.New(rec))
		c.writeFile = func(string, []byte, Mode) error { return errors.New("disk full") }

		err := c.loadEmbedded(EmbeddedOptions{
			PersistDir: t.TempDir(),
			Relays:     []RelayEntry{{Name: "home", Address: "relay.example.net", APIKey: testRelayKey("home"), Register: true}},
			Logger:     slog.New(rec),
		})
		if !errors.Is(err, ErrDataUnavailable) {
			t.Fatalf("loadEmbedded() error = %v, want ErrDataUnavailable", err)
		}
	})

	t.Run("the audit log cannot be opened", func(t *testing.T) {
		rec := &recordHandler{}
		c := newEmbeddedTestCore(t, slog.New(rec))
		previous := auditCreateFile
		t.Cleanup(func() { auditCreateFile = previous })
		auditCreateFile = func(string) (*os.File, error) { return nil, errors.New("disk full") }

		err := c.loadEmbedded(EmbeddedOptions{PersistDir: t.TempDir(), Logger: slog.New(rec)})
		if !errors.Is(err, ErrDataUnavailable) {
			t.Fatalf("loadEmbedded() error = %v, want ErrDataUnavailable", err)
		}
	})
}

// TestLoadEmbeddedAdoptsAuditKeys checks that the audit keys in the
// persistence directory's configuration reach the writer, so P/audit.log
// rotates at the configured size and keeps the configured count.
func TestLoadEmbeddedAdoptsAuditKeys(t *testing.T) {
	scaleAuditSizeToKiB(t)
	rec := &recordHandler{}
	c := newEmbeddedTestCore(t, slog.New(rec))
	p := t.TempDir()
	writeEmbeddedConfig(t, p, "log:\n  audit_max_mib: 1\n  audit_keep: 1\n")
	if err := c.loadEmbedded(EmbeddedOptions{PersistDir: p, Logger: slog.New(rec)}); err != nil {
		t.Fatalf("loadEmbedded() error = %v", err)
	}

	base := auditTestClock(t)
	for i := 0; i < 300; i++ {
		c.auditAppend(Event{
			Time:   base.Add(time.Duration(i) * time.Second),
			Event:  EventLinkUp,
			Detail: rotationDetail(i),
		})
	}

	if _, err := os.Stat(filepath.Join(p, "audit.log.1")); err != nil {
		t.Fatalf("the adopted keys did not rotate P/audit.log: %v", err)
	}
	if _, err := os.Stat(filepath.Join(p, "audit.log.2")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("keep 1 left audit.log.2 in the persistence directory")
	}
}
