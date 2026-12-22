package config

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestSetListenKeepsDerivedAlias checks that a listen change is accepted
// without consulting the broker.alias validators and leaves the derived alias
// alone.
func TestSetListenKeepsDerivedAlias(t *testing.T) {
	c, path := newValueCore(t, "broker:\n  public: false\n", "")
	installCoreForTest(t, c)

	rejected := errors.New("alias equals a peer's effective alias")
	checks := 0
	Validate("broker.alias", func(old, new Value) error {
		checks++
		return rejected
	})

	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Set(Actor{}, "broker.listen", stringValue("127.0.0.1:27443")); err != nil {
		t.Fatalf("Set(broker.listen) error = %v, want nil", err)
	}
	if checks != 0 {
		t.Fatalf("the broker.alias validator ran %d times on a listen change, want 0", checks)
	}
	if v, _ := Get("broker.listen"); v.String != "127.0.0.1:27443" {
		t.Fatalf("broker.listen = %q after Set, want the new value", v.String)
	}
	if v, _ := Get("broker.alias"); v.String != "hostA.tester" {
		t.Fatalf("broker.alias = %q after Set, want the unchanged derived value", v.String)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(before) == string(after) {
		t.Fatal("the configuration file did not change after an accepted Set")
	}
}

// TestReloadListenKeepsDerivedAlias checks that a reloaded listen address leaves
// the derived alias alone without consulting its validators.
func TestReloadListenKeepsDerivedAlias(t *testing.T) {
	c, path := newValueCore(t, "broker:\n  listen: \":17443\"\n", "")
	installCoreForTest(t, c)
	var logs bytes.Buffer
	c.logger = slog.New(slog.NewTextHandler(&logs, nil))

	rejected := errors.New("alias equals a peer's effective alias")
	checks := 0
	Validate("broker.alias", func(old, new Value) error {
		checks++
		return rejected
	})

	writeConfigBody(t, path, "broker:\n  listen: \"127.0.0.1:27443\"\n")
	c.rescanOnce()

	if got := aliasOf(t, c); got != "hostA.tester" {
		t.Fatalf("broker.alias = %q after a listen reload, want the unchanged derived value hostA.tester", got)
	}
	if v, _ := Get("broker.listen"); v.String != "127.0.0.1:27443" {
		t.Fatalf("broker.listen = %q after the reload, want the new value", v.String)
	}
	if checks != 0 {
		t.Fatalf("the broker.alias validator ran %d times on a listen reload, want 0", checks)
	}
	if n := countEvent(t, c, EventConfigFileChanged, "broker.alias"); n != 0 {
		t.Fatalf("config_file_changed records for broker.alias = %d, want 0", n)
	}
}

// TestReloadRejectedDerivedAliasKeepsExplicitAlias checks that a rejected
// derived alias keeps the old explicit alias and the explicit flag.
func TestReloadRejectedDerivedAliasKeepsExplicitAlias(t *testing.T) {
	c, path := newValueCore(t, "broker:\n  listen: \":17443\"\n  alias: \"hostB\"\n", "")
	installCoreForTest(t, c)
	var logs bytes.Buffer
	c.logger = slog.New(slog.NewTextHandler(&logs, nil))

	rejected := errors.New("alias equals a peer's effective alias")
	Validate("broker.alias", func(old, new Value) error { return rejected })

	writeConfigBody(t, path, "broker:\n  listen: \"127.0.0.1:27443\"\n")
	c.rescanOnce()

	if got := aliasOf(t, c); got != "hostB" {
		t.Fatalf("broker.alias = %q after a rejected reload, want the old explicit value hostB", got)
	}
	if v, _ := Get("broker.listen"); v.String != ":17443" {
		t.Fatalf("broker.listen = %q after a rejected reload, want the old value", v.String)
	}
	if !c.explicitAlias {
		t.Fatal("explicitAlias = false after a rejected derivation, want the old explicit alias to stay in effect")
	}
	if !strings.Contains(logs.String(), "validator rejected the derived alias") {
		t.Fatalf("the rejected derived alias was not logged; log = %q", logs.String())
	}
	if n := countEvent(t, c, EventConfigFileChanged, "broker.alias"); n != 0 {
		t.Fatalf("config_file_changed records for broker.alias = %d, want 0", n)
	}
}

// TestReloadExplicitAliasValidatesConfiguredValue checks that a configured alias
// is validated and a rejection rolls back the alias and the listen group.
func TestReloadExplicitAliasValidatesConfiguredValue(t *testing.T) {
	c, path := newValueCore(t, "broker:\n  listen: \":17443\"\n", "")
	installCoreForTest(t, c)
	var logs bytes.Buffer
	c.logger = slog.New(slog.NewTextHandler(&logs, nil))

	rejected := errors.New("alias equals a peer's effective alias")
	var checkedOld, checkedNew string
	Validate("broker.alias", func(old, new Value) error {
		checkedOld, checkedNew = old.String, new.String
		if new.String == "hostB" {
			return rejected
		}
		return nil
	})

	writeConfigBody(t, path, "broker:\n  listen: \"127.0.0.1:27443\"\n  alias: \"hostB\"\n")
	c.rescanOnce()

	if checkedOld != "hostA.tester" || checkedNew != "hostB" {
		t.Fatalf("validator saw old = %q, new = %q; want the configured change hostA.tester -> hostB",
			checkedOld, checkedNew)
	}
	if got := aliasOf(t, c); got != "hostA.tester" {
		t.Fatalf("broker.alias = %q after a rejected reload, want the old derived value hostA.tester", got)
	}
	// Keeping the old alias rolls the listen address group back with it.
	if v, _ := Get("broker.listen"); v.String != ":17443" {
		t.Fatalf("broker.listen = %q after a rejected reload, want the old value", v.String)
	}
	if !strings.Contains(logs.String(), "validator rejected the reloaded alias") {
		t.Fatalf("the rejected configured alias was not logged; log = %q", logs.String())
	}
	if n := countEvent(t, c, EventConfigFileChanged, "broker.alias"); n != 0 {
		t.Fatalf("config_file_changed records for broker.alias = %d, want 0", n)
	}
}

type exitRecordingTicker struct {
	ch       chan time.Time
	interval time.Duration

	mu      sync.Mutex
	stopped int
	exited  chan struct{}
	once    sync.Once
}

func newExitRecordingTicker(d time.Duration) *exitRecordingTicker {
	return &exitRecordingTicker{ch: make(chan time.Time), interval: d, exited: make(chan struct{})}
}

func (t *exitRecordingTicker) C() <-chan time.Time { return t.ch }

func (t *exitRecordingTicker) Stop() {
	t.mu.Lock()
	t.stopped++
	t.mu.Unlock()
}

// tickerExited satisfies tickerExitReporter so the test can wait for the
// goroutine to exit.
func (t *exitRecordingTicker) tickerExited() {
	t.once.Do(func() { close(t.exited) })
}

func (t *exitRecordingTicker) stopCount() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.stopped
}

func startTestAddressTicker(t *testing.T, c *core, d time.Duration) (*exitRecordingTicker, func() []*exitRecordingTicker) {
	t.Helper()
	var mu sync.Mutex
	var created []*exitRecordingTicker
	c.mu.Lock()
	c.noBackground = false
	c.newTicker = func(d time.Duration) ticker {
		tick := newExitRecordingTicker(d)
		mu.Lock()
		created = append(created, tick)
		mu.Unlock()
		return tick
	}
	c.startAddressTickerLocked(d)
	c.mu.Unlock()

	mu.Lock()
	first := created[0]
	mu.Unlock()
	return first, func() []*exitRecordingTicker {
		mu.Lock()
		defer mu.Unlock()
		return append([]*exitRecordingTicker(nil), created...)
	}
}

func assertTickerReplaced(t *testing.T, old *exitRecordingTicker, created func() []*exitRecordingTicker, want time.Duration) {
	t.Helper()
	if got := old.stopCount(); got == 0 {
		t.Fatal("the old address ticker was not stopped")
	}
	select {
	case <-old.exited:
	case <-time.After(eventTimeout):
		t.Fatal("the old address ticker goroutine did not exit")
	}
	list := created()
	last := list[len(list)-1]
	if last.interval != want {
		t.Fatalf("restarted ticker interval = %s, want %s", last.interval, want)
	}
}

// TestConfigReloadEmptyFileKeepsValues checks that a reload of an empty file
// keeps every value and writes no audit record.
func TestConfigReloadEmptyFileKeepsValues(t *testing.T) {
	body := "broker:\n  listen: \"127.0.0.1:7777\"\n  public: true\npairing:\n  static_key: \"0123456789abcdef\"\n  max_failures: 9\n"
	c, path := newWatchCore(t, body, false, nil)

	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	c.rescanOnce()

	c.mu.Lock()
	listen := c.values["broker.listen"].String
	public := c.values["broker.public"].Bool
	secret := c.values["pairing.static_key"].String
	failures := c.values["pairing.max_failures"].Int
	c.mu.Unlock()

	if listen != "127.0.0.1:7777" {
		t.Errorf("broker.listen = %q after an empty reload, want 127.0.0.1:7777", listen)
	}
	if !public {
		t.Error("broker.public = false after an empty reload, want true")
	}
	if secret != "0123456789abcdef" {
		t.Errorf("pairing.static_key = %q after an empty reload, want the previous key", secret)
	}
	if failures != 9 {
		t.Errorf("pairing.max_failures = %d after an empty reload, want 9", failures)
	}
	if n := countEvent(t, c, EventConfigFileChanged, ""); n != 0 {
		t.Errorf("config_file_changed records after an empty reload = %d, want 0", n)
	}
}

// TestConfigSetWriteFailureRestoresOriginalBytes checks that a write that
// truncates and then fails restores the original bytes, keeps memory and the
// audit log, and records the hash of the file now on disk.
func TestConfigSetWriteFailureRestoresOriginalBytes(t *testing.T) {
	originalBody := "broker:\n  public: false\n  alias: old\n"
	c, path := newWatchCore(t, originalBody, false, nil)

	realWrite := c.writeFile
	calls := 0
	c.writeFile = func(p string, data []byte, mode Mode) error {
		calls++
		if calls == 1 {
			if err := os.WriteFile(p, nil, 0o600); err != nil {
				return err
			}
			return ErrFileWrite
		}
		return realWrite(p, data, mode)
	}

	before := countEvent(t, c, EventConfigFileChanged, "")
	c.mu.Lock()
	_, err := c.setLocked(Actor{}, "broker.public", boolValue(true))
	c.mu.Unlock()

	if !errors.Is(err, ErrFileWrite) {
		t.Fatalf("Set error = %v, want ErrFileWrite", err)
	}
	if calls != 2 {
		t.Fatalf("write attempts = %d, want 2 (the failed write and the restore)", calls)
	}
	disk, readErr := os.ReadFile(path)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if string(disk) != originalBody {
		t.Fatalf("file after a failed write =\n%s\nwant the original bytes:\n%s", disk, originalBody)
	}
	c.mu.Lock()
	public := c.values["broker.public"].Bool
	hash := c.lastFileHash
	c.mu.Unlock()
	if public {
		t.Error("broker.public = true in memory after a failed write, want false")
	}
	if hash != sha256.Sum256(disk) {
		t.Error("lastFileHash does not describe the file on disk after the failed write")
	}
	if n := countEvent(t, c, EventConfigSet, ""); n != 0 {
		t.Errorf("config_set records after a failed write = %d, want 0", n)
	}

	c.rescanOnce()
	if after := countEvent(t, c, EventConfigFileChanged, ""); after != before {
		t.Errorf("the reload adopted the file after the failed write: %d new config_file_changed records", after-before)
	}
	c.mu.Lock()
	public = c.values["broker.public"].Bool
	c.mu.Unlock()
	if public {
		t.Error("broker.public changed on the reload after a failed write")
	}
}

// TestConfigSetWriteFailureFailedRestoreDoesNotResetValues checks that a failed
// write whose restore also fails leaves the values in memory and lets no later
// reload adopt the empty file.
func TestConfigSetWriteFailureFailedRestoreDoesNotResetValues(t *testing.T) {
	body := "broker:\n  listen: \"127.0.0.1:7777\"\n  public: true\npairing:\n  max_failures: 9\n"
	c, path := newWatchCore(t, body, false, nil)

	c.writeFile = func(p string, data []byte, mode Mode) error {
		if err := os.WriteFile(p, nil, 0o600); err != nil {
			return err
		}
		return ErrFileWrite
	}

	c.mu.Lock()
	_, err := c.setLocked(Actor{}, "broker.public", boolValue(false))
	c.mu.Unlock()
	if !errors.Is(err, ErrFileWrite) {
		t.Fatalf("Set error = %v, want ErrFileWrite", err)
	}

	disk, readErr := os.ReadFile(path)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if len(disk) != 0 {
		t.Fatalf("the injected writer left %d bytes, want an empty file", len(disk))
	}

	c.mu.Lock()
	hash := c.lastFileHash
	listen := c.values["broker.listen"].String
	public := c.values["broker.public"].Bool
	failures := c.values["pairing.max_failures"].Int
	c.mu.Unlock()
	if hash != sha256.Sum256(disk) {
		t.Error("lastFileHash does not describe the empty file on disk")
	}
	if listen != "127.0.0.1:7777" || !public || failures != 9 {
		t.Fatalf("memory changed by the failed write: listen=%q public=%v max_failures=%d", listen, public, failures)
	}

	before := countEvent(t, c, EventConfigFileChanged, "")
	c.rescanOnce()
	if after := countEvent(t, c, EventConfigFileChanged, ""); after != before {
		t.Errorf("the reload adopted the empty file: %d new config_file_changed records", after-before)
	}
	c.mu.Lock()
	listen = c.values["broker.listen"].String
	public = c.values["broker.public"].Bool
	failures = c.values["pairing.max_failures"].Int
	c.mu.Unlock()
	if listen != "127.0.0.1:7777" || !public || failures != 9 {
		t.Fatalf("reload reset values after a failed write: listen=%q public=%v max_failures=%d", listen, public, failures)
	}
}

// TestConfigSetAdoptsPendingExternalChangeFirst checks that Set first adopts a
// pending external change with its audit record, then validates and writes its
// own key.
func TestConfigSetAdoptsPendingExternalChangeFirst(t *testing.T) {
	c, path := newWatchCore(t, "broker:\n  public: false\n  alias: old\n", false, nil)
	writeConfigBody(t, path, "broker:\n  public: true\n  alias: old\n")

	c.mu.Lock()
	_, err := c.setLocked(Actor{Account: "ana"}, "broker.alias", stringValue("new"))
	c.mu.Unlock()
	if err != nil {
		t.Fatalf("Set: %v", err)
	}

	c.mu.Lock()
	public := c.values["broker.public"].Bool
	alias := c.values["broker.alias"].String
	c.mu.Unlock()
	if !public {
		t.Error("broker.public = false after Set; the pending external change was swallowed")
	}
	if alias != "new" {
		t.Errorf("broker.alias = %q after Set, want new", alias)
	}
	if n := countEvent(t, c, EventConfigFileChanged, "broker.public"); n != 1 {
		t.Errorf("config_file_changed records for the adopted broker.public = %d, want 1", n)
	}

	data, readErr := os.ReadFile(path)
	if readErr != nil {
		t.Fatal(readErr)
	}
	back, parseErr := parseConfigFile(data)
	if parseErr != nil {
		t.Fatalf("the written file does not parse: %v", parseErr)
	}
	if !back.values["broker.public"].Bool || back.values["broker.alias"].String != "new" {
		t.Errorf("file holds public=%v alias=%q, want true/new", back.values["broker.public"].Bool, back.values["broker.alias"].String)
	}
}

// TestConfigReloadKeepsKeepalivePairTogether checks that a reload adopts a legal
// keepalive_interval/keepalive_timeout pair together.
func TestConfigReloadKeepsKeepalivePairTogether(t *testing.T) {
	c, path := newWatchCore(t, "link:\n  keepalive_interval: 15s\n  keepalive_timeout: 10s\n", false, nil)
	writeConfigBody(t, path, "link:\n  keepalive_interval: 5s\n  keepalive_timeout: 3s\n")
	c.rescanOnce()

	c.mu.Lock()
	interval := c.values["link.keepalive_interval"].Duration
	timeout := c.values["link.keepalive_timeout"].Duration
	c.mu.Unlock()
	if interval != 5*time.Second || timeout != 3*time.Second {
		t.Fatalf("keepalive pair = %s/%s after reload, want 5s/3s", interval, timeout)
	}
	for _, key := range []string{"link.keepalive_interval", "link.keepalive_timeout"} {
		if n := countEvent(t, c, EventConfigFileChanged, key); n != 1 {
			t.Errorf("config_file_changed records for %s = %d, want 1", key, n)
		}
	}
}

// TestConfigReloadKeepsReconnectPairTogether checks that an illegal reconnect
// pair leaves both members at their old values and writes no audit record.
func TestConfigReloadKeepsReconnectPairTogether(t *testing.T) {
	c, path := newWatchCore(t, "link:\n  reconnect_min: 1s\n  reconnect_max: 60s\n", false, nil)
	writeConfigBody(t, path, "link:\n  reconnect_min: 5s\n  reconnect_max: 3s\n")
	c.rescanOnce()

	c.mu.Lock()
	min := c.values["link.reconnect_min"].Duration
	max := c.values["link.reconnect_max"].Duration
	c.mu.Unlock()
	if min != time.Second || max != time.Minute {
		t.Fatalf("reconnect pair = %s/%s after an invalid reload, want 1s/1m", min, max)
	}
	for _, key := range []string{"link.reconnect_min", "link.reconnect_max"} {
		if n := countEvent(t, c, EventConfigFileChanged, key); n != 0 {
			t.Errorf("config_file_changed records for %s = %d, want 0", key, n)
		}
	}
}

// TestConfigReloadKeepsRedialPairTogether checks that a reload whose
// link.redial_for is below link.reconnect_grace leaves both members at their
// old values and writes no audit record.
func TestConfigReloadKeepsRedialPairTogether(t *testing.T) {
	c, path := newWatchCore(t, "link:\n  reconnect_grace: 2m\n  redial_for: 10m\n", false, nil)
	writeConfigBody(t, path, "link:\n  reconnect_grace: 5m\n  redial_for: 3m\n")
	c.rescanOnce()

	c.mu.Lock()
	grace := c.values["link.reconnect_grace"].Duration
	redial := c.values["link.redial_for"].Duration
	c.mu.Unlock()
	if grace != 2*time.Minute || redial != 10*time.Minute {
		t.Fatalf("redial pair = %s/%s after an invalid reload, want 10m/2m", redial, grace)
	}
	for _, key := range []string{"link.redial_for", "link.reconnect_grace"} {
		if n := countEvent(t, c, EventConfigFileChanged, key); n != 0 {
			t.Errorf("config_file_changed records for %s = %d, want 0", key, n)
		}
	}
}

// TestConfigReloadStopsOldAddressTicker checks that reloading a changed
// address_check_interval stops the previous ticker, lets its goroutine exit and
// starts one with the new interval.
func TestConfigReloadStopsOldAddressTicker(t *testing.T) {
	c, path := newWatchCore(t, "broker:\n  address_check_interval: 1m\n", false, nil)
	old, created := startTestAddressTicker(t, c, time.Minute)

	writeConfigBody(t, path, "broker:\n  address_check_interval: 2m\n")
	c.rescanOnce()

	c.mu.Lock()
	value := c.values["broker.address_check_interval"].Duration
	c.mu.Unlock()
	if value != 2*time.Minute {
		t.Fatalf("broker.address_check_interval = %s after reload, want 2m", value)
	}
	assertTickerReplaced(t, old, created, 2*time.Minute)
}

// TestConfigSetStopsOldAddressTicker checks that a Set that changes
// address_check_interval stops the previous ticker, lets its goroutine exit and
// starts one with the new interval.
func TestConfigSetStopsOldAddressTicker(t *testing.T) {
	c, _ := newWatchCore(t, "broker:\n  address_check_interval: 1m\n", false, nil)
	old, created := startTestAddressTicker(t, c, time.Minute)

	c.mu.Lock()
	_, err := c.setLocked(Actor{}, "broker.address_check_interval", durationValue(3*time.Minute))
	c.mu.Unlock()
	if err != nil {
		t.Fatalf("Set: %v", err)
	}
	assertTickerReplaced(t, old, created, 3*time.Minute)
}

// TestConfigClosedSetAndSecret checks that Set cannot change a closed core and
// Secret returns the empty string.
func TestConfigClosedSetAndSecret(t *testing.T) {
	c, _ := newWatchCore(t, "pairing:\n  static_key: \"0123456789abcdef\"\n", false, nil)
	c.close()

	if _, err := c.setLocked(Actor{}, "broker.public", boolValue(true)); !errors.Is(err, ErrNotLoaded) {
		t.Fatalf("Set after Close error = %v, want ErrNotLoaded", err)
	}
	if got := c.secretLocked("pairing.static_key"); got != "" {
		t.Fatalf("Secret after Close = %q, want empty", got)
	}
}

// digestOf returns the digest ConfigDigest reports for data.
func digestOf(data []byte) string {
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:])
}

// TestConfigDigestAfterLoad checks that Load reports the digest of the bytes it
// read, and the empty input's digest when the file is missing.
func TestConfigDigestAfterLoad(t *testing.T) {
	t.Run("file present", func(t *testing.T) {
		c, path := newRelayCore(t, relaySetBody)
		installCoreForTest(t, c)
		want := digestOf(readConfigBytes(t, path))
		got := ConfigDigest()
		if got != want {
			t.Fatalf("ConfigDigest() = %q, want %q", got, want)
		}
		if !strings.HasPrefix(got, "sha256:") || len(got) != len("sha256:")+64 {
			t.Fatalf("ConfigDigest() = %q, not sha256: and 64 hex digits", got)
		}
	})

	t.Run("file missing", func(t *testing.T) {
		c, path := newRelayLoadCore(t, relaySetBody)
		if err := os.Remove(path); err != nil {
			t.Fatalf("remove config file: %v", err)
		}
		if err := c.load(ModeUser, ""); err != nil {
			t.Fatalf("load with a missing file: %v", err)
		}
		installCoreForTest(t, c)
		want := digestOf(nil)
		if got := ConfigDigest(); got != want {
			t.Fatalf("ConfigDigest() = %q, want the empty input's digest %q", got, want)
		}
	})
}

// TestSetOnMissingConfigFileLogsNoError checks that setting a key on a Broker
// that started without a configuration file applies the value and writes the
// file without logging an error that the missing file is empty.
func TestSetOnMissingConfigFileLogsNoError(t *testing.T) {
	home := t.TempDir()
	c := newLoadTestCore(t, home, nil)
	rec := &recordHandler{}
	c.logger = slog.New(rec)
	if err := c.load(ModeUser, ""); err != nil {
		t.Fatalf("load() error = %v", err)
	}
	installCoreForTest(t, c)

	path := filepath.Join(home, ".peers", "config.yaml")
	if _, err := Set(Actor{Account: "ana"}, "broker.alias", stringValue("configured")); err != nil {
		t.Fatalf("Set(broker.alias): %v", err)
	}
	if v, err := Get("broker.alias"); err != nil || v.String != "configured" {
		t.Fatalf("Get(broker.alias) = %+v, %v, want configured", v, err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("the configuration file was not written: %v", err)
	}
	doc, err := parseConfigFile(data)
	if err != nil {
		t.Fatalf("written configuration file does not parse: %v", err)
	}
	if got := doc.values["broker.alias"].String; got != "configured" {
		t.Fatalf("broker.alias in file = %q, want configured", got)
	}
	c.rescanOnce()
	for _, r := range rec.snapshot() {
		if r.Level >= slog.LevelError {
			t.Errorf("Set logged %s: %s", r.Level, r.Message)
		}
	}
}

// TestConfigDigestAfterSet checks that a successful Set reports the digest of
// the bytes it wrote.
func TestConfigDigestAfterSet(t *testing.T) {
	c, path := newRelayCore(t, relaySetBody)
	installCoreForTest(t, c)

	if _, err := Set(Actor{}, "broker.alias", stringValue("other")); err != nil {
		t.Fatalf("Set(broker.alias): %v", err)
	}
	ncDrain(t, c)

	want := digestOf(readConfigBytes(t, path))
	if got := ConfigDigest(); got != want {
		t.Fatalf("ConfigDigest() after Set = %q, want the written bytes' digest %q", got, want)
	}
}

// TestConfigDigestAfterValidReload checks that a reload whose relays section is
// adopted reports the digest of the bytes it read.
func TestConfigDigestAfterValidReload(t *testing.T) {
	c, path := newRelayCore(t, relaySetBody)
	installCoreForTest(t, c)

	next := strings.Replace(relaySetBody, "extra:\n", "  office:\n    address: office.example.net:17447\n    api_key: "+relayTestSecret+"\n    register: false\nextra:\n", 1)
	ncWriteConfig(t, path, next)
	c.rescanOnce()
	ncDrain(t, c)

	want := digestOf(readConfigBytes(t, path))
	if got := ConfigDigest(); got != want {
		t.Fatalf("ConfigDigest() after reload = %q, want %q", got, want)
	}
}

// TestConfigDigestKeptAfterEmptyFile checks that an empty file seen by a reload,
// the truncation window of an in-place rewrite, keeps the adopted digest.
func TestConfigDigestKeptAfterEmptyFile(t *testing.T) {
	c, path := newRelayCore(t, relaySetBody)
	installCoreForTest(t, c)
	before := ConfigDigest()

	ncWriteConfig(t, path, "")
	c.rescanOnce()
	ncDrain(t, c)

	if got := ConfigDigest(); got != before {
		t.Fatalf("ConfigDigest() after an empty file = %q, want the previous %q", got, before)
	}
}

// TestConfigDigestKeptWhenReloadNotAdopted checks that an invalid relays.yaml,
// an unparsable file and a failed write leave the matching digest as it was.
func TestConfigDigestKeptWhenReloadNotAdopted(t *testing.T) {
	t.Run("invalid relays.yaml keeps the relays digest", func(t *testing.T) {
		c, path := newRelayCore(t, relaySetBody)
		installCoreForTest(t, c)
		before := RelaysDigest()

		ncWriteConfig(t, path, strings.Replace(relaySetBody, "api_key: "+relayTestSecret, "api_key: not-a-key", 1))
		c.rescanOnce()
		ncDrain(t, c)

		if got := RelaysDigest(); got != before {
			t.Fatalf("RelaysDigest() after an invalid relays.yaml = %q, want the previous %q", got, before)
		}
	})

	t.Run("unparsable file", func(t *testing.T) {
		c, path := newRelayCore(t, relaySetBody)
		installCoreForTest(t, c)
		before := ConfigDigest()

		ncWriteConfig(t, path, "relays: [unterminated\n")
		c.rescanOnce()
		ncDrain(t, c)

		if got := ConfigDigest(); got != before {
			t.Fatalf("ConfigDigest() after an unparsable file = %q, want the previous %q", got, before)
		}
	})

	t.Run("failed write", func(t *testing.T) {
		c, _ := newRelayCore(t, relaySetBody)
		installCoreForTest(t, c)
		before := ConfigDigest()

		c.writeFile = func(string, []byte, Mode) error { return errors.New("write failed") }
		if _, err := Set(Actor{}, "broker.alias", stringValue("other")); err == nil {
			t.Fatal("Set succeeded with a failing write")
		}
		ncDrain(t, c)

		if got := ConfigDigest(); got != before {
			t.Fatalf("ConfigDigest() after a failed write = %q, want the previous %q", got, before)
		}
	})
}

// TestRelaysDigestVisibleAfterRelaySubscriber checks that a new relays digest is
// not visible while a relay subscriber of the same adoption is still running.
func TestRelaysDigestVisibleAfterRelaySubscriber(t *testing.T) {
	c, path := newRelayCore(t, relaySetBody)
	installCoreForTest(t, c)
	before := RelaysDigest()

	started := make(chan struct{})
	release := make(chan struct{})
	SubscribeRelays(func(old, new []RelayEntry) {
		close(started)
		<-release
	})

	next := strings.Replace(relaySetBody, "address: Relay.Example.Net.:17444 # the relay host\n", "address: Relay.Example.Net.:17444 # the relay host\n    register: false\n", 1)
	ncWriteConfig(t, path, next)
	c.rescanOnce()

	select {
	case <-started:
	case <-time.After(eventTimeout):
		t.Fatal("the relay subscriber did not run")
	}
	if got := RelaysDigest(); got != before {
		t.Errorf("RelaysDigest() while the relay subscriber runs = %q, want the previous %q", got, before)
	}
	close(release)
	ncDrain(t, c)

	if got, want := RelaysDigest(), digestOf(readConfigBytes(t, c.paths.RelaysFile)); got != want {
		t.Fatalf("RelaysDigest() after the relay subscriber returns = %q, want %q", got, want)
	}
}

// TestREQBrokerConfig017_ReloadKeepsInvalid checks that a reload keeps a value
// failing the key's range check.
func TestREQBrokerConfig017_ReloadKeepsInvalid(t *testing.T) {
	c, path := newWatchCore(t, "pairing:\n  max_failures: 5\n", false, nil)

	writeConfigBody(t, path, "pairing:\n  max_failures: 0\n")
	c.rescanOnce()

	c.mu.Lock()
	got := c.values["pairing.max_failures"].Int
	c.mu.Unlock()
	if got != 5 {
		t.Fatalf("pairing.max_failures = %d after an invalid reload, want 5", got)
	}
	if n := countEvent(t, c, EventConfigFileChanged, "pairing.max_failures"); n != 0 {
		t.Fatalf("config_file_changed records = %d, want 0", n)
	}
}

// TestREQBrokerConfig017_ReloadAdoptsValid checks that a reload adopts a valid
// new value and records one audit event.
func TestREQBrokerConfig017_ReloadAdoptsValid(t *testing.T) {
	c, path := newWatchCore(t, "pairing:\n  max_failures: 5\n", false, nil)

	writeConfigBody(t, path, "pairing:\n  max_failures: 7\n")
	c.rescanOnce()

	c.mu.Lock()
	got := c.values["pairing.max_failures"].Int
	c.mu.Unlock()
	if got != 7 {
		t.Fatalf("pairing.max_failures = %d after a valid reload, want 7", got)
	}
	if n := countEvent(t, c, EventConfigFileChanged, "pairing.max_failures"); n != 1 {
		t.Fatalf("config_file_changed records = %d, want 1", n)
	}
}

// TestREQBrokerConfig017_ReloadKeepsInvalidAlias checks that a reload keeps the
// previous alias when the file's value is invalid.
func TestREQBrokerConfig017_ReloadKeepsInvalidAlias(t *testing.T) {
	c, path := newWatchCore(t, "broker:\n  alias: old\n", false, nil)

	writeConfigBody(t, path, "broker:\n  alias: this-alias-is-much-longer-than-twenty-four\n")
	c.rescanOnce()

	if got := aliasOf(t, c); got != "old" {
		t.Fatalf("alias = %q after an invalid reload, want old", got)
	}
	if n := countEvent(t, c, EventConfigFileChanged, "broker.alias"); n != 0 {
		t.Fatalf("config_file_changed records = %d, want 0", n)
	}
}

// TestConfigReloadListenUpdatesEffectiveAddress checks that a reloaded
// broker.listen replaces the effective listen address and the advertised list,
// while the default alias stays put.
func TestConfigReloadListenUpdatesEffectiveAddress(t *testing.T) {
	c, path := newWatchCore(t, "broker:\n  listen: 127.0.0.1:7777\n", false, nil)

	if got := advertisedAddrs(t, c); len(got) != 1 || got[0] != "127.0.0.1:7777" {
		t.Fatalf("initial advertised = %v, want [127.0.0.1:7777]", got)
	}

	writeConfigBody(t, path, "broker:\n  listen: 127.0.0.1:8888\n")
	c.rescanOnce()

	c.mu.Lock()
	stored := c.values["broker.listen"].String
	port := c.effectiveListen.port
	alias := c.values["broker.alias"].String
	c.mu.Unlock()

	if stored != "127.0.0.1:8888" {
		t.Fatalf("broker.listen = %q after reload, want 127.0.0.1:8888", stored)
	}
	if port != 8888 {
		t.Fatalf("effective listen port = %d after reload, want 8888", port)
	}
	if alias != "hostA.tester" {
		t.Fatalf("default alias = %q after reload, want the unchanged hostA.tester", alias)
	}
	if got := advertisedAddrs(t, c); len(got) != 1 || got[0] != "127.0.0.1:8888" {
		t.Fatalf("advertised = %v after reload, want [127.0.0.1:8888]", got)
	}
}

// recordingTicker is a ticker seam that records how often Stop is called and the
// interval it was created with; its channel is never written, so the address
// goroutine blocks until the core is closed.
type recordingTicker struct {
	ch       chan time.Time
	interval time.Duration
	stopped  int
}

func (t *recordingTicker) C() <-chan time.Time { return t.ch }
func (t *recordingTicker) Stop()               { t.stopped++ }

// TestConfigReloadIntervalRestartsTicker checks that a reloaded
// broker.address_check_interval restarts the address ticker with the new
// interval.
func TestConfigReloadIntervalRestartsTicker(t *testing.T) {
	c, path := newWatchCore(t, "broker:\n  address_check_interval: 1m\n", false, nil)

	var created []*recordingTicker
	c.mu.Lock()
	c.noBackground = false
	c.newTicker = func(d time.Duration) ticker {
		tick := &recordingTicker{ch: make(chan time.Time), interval: d}
		created = append(created, tick)
		return tick
	}
	c.mu.Unlock()

	writeConfigBody(t, path, "broker:\n  address_check_interval: 2m\n")
	c.rescanOnce()

	c.mu.Lock()
	value := c.values["broker.address_check_interval"].Duration
	running := c.addrTicker
	c.mu.Unlock()

	if value != 2*time.Minute {
		t.Fatalf("broker.address_check_interval = %s after reload, want 2m0s", value)
	}
	if len(created) != 1 {
		t.Fatalf("tickers started after reload = %d, want 1", len(created))
	}
	if created[0].interval != 2*time.Minute {
		t.Fatalf("restarted ticker interval = %s, want 2m0s", created[0].interval)
	}
	if running == nil {
		t.Fatal("addrTicker is nil after reload")
	}
}

func advertisedAddrs(t *testing.T, c *core) []string {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, 0, len(c.advertised))
	for _, addr := range c.advertised {
		out = append(out, addr.Addr)
	}
	return out
}

// TestConfigReloadInvalidStaticKeyDoesNotLeakToLog checks that a rejected static
// key keeps the old value, records no change and never appears in the log.
func TestConfigReloadInvalidStaticKeyDoesNotLeakToLog(t *testing.T) {
	c, path := newNCCore(t, "pairing:\n  static_key: \"0123456789abcdef\"\n", nil)
	var logs bytes.Buffer
	c.logger = slog.New(slog.NewTextHandler(&logs, nil))

	const badKey = "s3cr3t" // six characters: shorter than the 16-character minimum
	ncWriteConfig(t, path, "pairing:\n  static_key: \""+badKey+"\"\n")
	c.rescanOnce()

	logged := logs.String()
	if !strings.Contains(logged, "pairing.static_key") {
		t.Fatalf("the rejected reload was not logged; log = %q", logged)
	}
	if strings.Contains(logged, badKey) {
		t.Fatalf("the log leaked the static key value: %q", logged)
	}

	c.mu.Lock()
	kept := c.values["pairing.static_key"].String
	c.mu.Unlock()
	if kept != "0123456789abcdef" {
		t.Fatalf("pairing.static_key = %q after an invalid reload, want the previous key", kept)
	}

	events, err := c.readAudit(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read audit: %v", err)
	}
	for _, event := range events {
		if event.Event == EventConfigFileChanged && event.Key == "pairing.static_key" {
			t.Fatalf("an invalid static key produced a config_file_changed record: %+v", event)
		}
	}
}

// TestSetUsesTheBytesReloadRead checks that Set validates and writes back the
// bytes its reload read, not a second read of the file.
func TestSetUsesTheBytesReloadRead(t *testing.T) {
	c, path := newWatchCore(t, "broker:\n  public: false\n  alias: old\n", false, nil)

	external := "broker:\n  public: true\n  alias: old\n"
	realRead := c.readFile
	injected := false
	c.readFile = func(name string) ([]byte, error) {
		data, err := realRead(name)
		if err != nil || injected {
			return data, err
		}
		injected = true
		return data, os.WriteFile(name, []byte(external), 0o600)
	}

	before := countEvent(t, c, EventConfigFileChanged, "")
	c.mu.Lock()
	_, err := c.setLocked(Actor{}, "broker.alias", stringValue("new"))
	c.mu.Unlock()
	if err != nil {
		t.Fatalf("Set: %v", err)
	}
	if !injected {
		t.Fatal("the injected external write did not run; the read seam was not used")
	}

	disk, readErr := os.ReadFile(path)
	if readErr != nil {
		t.Fatal(readErr)
	}
	doc, parseErr := parseConfigFile(disk)
	if parseErr != nil {
		t.Fatalf("the written file does not parse: %v", parseErr)
	}

	c.mu.Lock()
	memPublic := c.values["broker.public"].Bool
	memAlias := c.values["broker.alias"].String
	hash := c.lastFileHash
	c.mu.Unlock()

	if memPublic != doc.values["broker.public"].Bool {
		t.Fatalf("broker.public = %v in memory but %v in the file; the file and memory diverged",
			memPublic, doc.values["broker.public"].Bool)
	}
	if memAlias != "new" || doc.values["broker.alias"].String != "new" {
		t.Fatalf("broker.alias = %q in memory and %q in the file, want new in both",
			memAlias, doc.values["broker.alias"].String)
	}
	if hash != sha256.Sum256(disk) {
		t.Error("lastFileHash does not describe the file on disk after Set")
	}

	c.rescanOnce()
	if after := countEvent(t, c, EventConfigFileChanged, ""); after != before {
		t.Errorf("a later reload adopted %d externally changed keys", after-before)
	}
	c.mu.Lock()
	after := c.values["broker.public"].Bool
	c.mu.Unlock()
	if after != memPublic {
		t.Errorf("broker.public = %v after a later reload, want %v", after, memPublic)
	}
}

// TestSetInitialReadFailureIsInternal checks that a configuration read failure
// at the start of Set is an internal error, not an invalid value.
func TestSetInitialReadFailureIsInternal(t *testing.T) {
	c, _ := newWatchCore(t, "broker:\n  public: false\n  alias: old\n", false, nil)

	injected := errors.New("injected read failure")
	c.readFile = func(string) ([]byte, error) { return nil, injected }

	c.mu.Lock()
	_, err := c.setLocked(Actor{}, "broker.public", boolValue(true))
	public := c.values["broker.public"].Bool
	c.mu.Unlock()

	if err == nil {
		t.Fatal("Set succeeded although the configuration file could not be read")
	}
	if errors.Is(err, ErrInvalidValue) {
		t.Fatalf("Set error = %v; a read failure must be internal, not invalid_argument", err)
	}
	if !errors.Is(err, injected) {
		t.Fatalf("Set error = %v; it does not carry the read failure", err)
	}
	if public {
		t.Error("broker.public = true in memory after a failed read")
	}
	if n := countEvent(t, c, EventConfigSet, ""); n != 0 {
		t.Errorf("config_set records after a failed read = %d, want 0", n)
	}
}

var apiTestMu sync.Mutex

func installCoreForTest(t *testing.T, c *core) {
	t.Helper()
	apiTestMu.Lock()
	global.mu.Lock()
	old := global.core
	global.core = c
	global.mu.Unlock()
	apiTestMu.Unlock()
	t.Cleanup(func() {
		apiTestMu.Lock()
		global.mu.Lock()
		global.core = old
		global.mu.Unlock()
		apiTestMu.Unlock()
	})
}

func newValueCore(t *testing.T, body, override string) (*core, string) {
	t.Helper()
	home := t.TempDir()
	c := newCore()
	c.skipDataCheck = true
	c.noBackground = true
	c.checkRuntime = func() (string, error) { return filepath.Join(home, "run"), nil }
	c.homeDir = func() (string, error) { return home, nil }
	c.hostname = func() (string, error) { return "hostA", nil }
	c.accountName = func() (string, error) { return "tester", nil }
	c.now = func() time.Time { return time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC) }
	c.routesSrc = watchTestRoutes{}
	dir := filepath.Join(home, ".peers")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := c.load(ModeUser, override); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.close)
	return c, path
}

// TestREQBrokerConfig001_GetAllEffectiveValues checks that All returns one
// sorted entry per key table entry and Get refuses an unknown key.
func TestREQBrokerConfig001_GetAllEffectiveValues(t *testing.T) {
	c, _ := newValueCore(t, "broker:\n  alias: configured\n  public: true\n", "")
	installCoreForTest(t, c)

	if v, err := Get("broker.alias"); err != nil || v.String != "configured" {
		t.Fatalf("Get(alias) = %+v, %v", v, err)
	}
	all := All()
	if len(all) != len(keyTable) {
		t.Fatalf("All returned %d entries, want %d", len(all), len(keyTable))
	}
	for i := 1; i < len(all); i++ {
		if all[i-1].Key >= all[i].Key {
			t.Fatalf("All is not sorted: %q before %q", all[i-1].Key, all[i].Key)
		}
	}
	if _, err := Get("no.such.key"); !errors.Is(err, ErrUnknownKey) {
		t.Fatalf("unknown key error = %v", err)
	}
}

// TestREQBrokerConfig002_SetPersistsAndUpdates checks that Set updates memory,
// the file and the config_set audit log.
func TestREQBrokerConfig002_SetPersistsAndUpdates(t *testing.T) {
	c, path := newValueCore(t, "", "")
	installCoreForTest(t, c)

	if _, err := Set(Actor{Account: "ana", Agent: "hostA/ana"}, "broker.public", boolValue(true)); err != nil {
		t.Fatal(err)
	}
	if v, err := Get("broker.public"); err != nil || !v.Bool {
		t.Fatalf("Get(public) = %+v, %v", v, err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	doc, err := parseConfigFile(data)
	if err != nil {
		t.Fatal(err)
	}
	if !doc.values["broker.public"].Bool {
		t.Fatalf("file does not contain the new value:\n%s", data)
	}
	if n := countEvent(t, c, EventConfigSet, "broker.public"); n != 1 {
		t.Fatalf("config_set records = %d, want 1", n)
	}
}

// TestREQBrokerConfig029_SetListenRejectedUnderOverride checks that Set refuses
// broker.listen while a startup override is in effect and changes neither the
// file nor the override.
func TestREQBrokerConfig029_SetListenRejectedUnderOverride(t *testing.T) {
	c, path := newValueCore(t, "broker:\n  listen: \":17443\"\n", ":17444")
	installCoreForTest(t, c)
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Set(Actor{}, "broker.listen", stringValue(":17445")); !errors.Is(err, ErrListenOverridden) {
		t.Fatalf("Set(listen) error = %v, want ErrListenOverridden", err)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(before) != string(after) {
		t.Fatalf("the file changed:\nbefore:\n%s\nafter:\n%s", before, after)
	}
	if v, _ := Get("broker.listen"); v.String != ":17444" {
		t.Fatalf("in-memory listen = %q, want the override", v.String)
	}
}

// TestREQBrokerConfig034_ValidatorFailureKeepsOld checks that a refused
// validation keeps the old value, the file and the audit log unchanged.
func TestREQBrokerConfig034_ValidatorFailureKeepsOld(t *testing.T) {
	c, path := newValueCore(t, "broker:\n  alias: old\n", "")
	installCoreForTest(t, c)
	rejected := errors.New("validator says no")
	Validate("broker.alias", func(old, new Value) error { return rejected })
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Set(Actor{}, "broker.alias", stringValue("new")); !errors.Is(err, ErrInvalidValue) {
		t.Fatalf("Set error = %v, want ErrInvalidValue", err)
	}
	if v, _ := Get("broker.alias"); v.String != "old" {
		t.Fatalf("alias = %q, want old", v.String)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(before) != string(after) {
		t.Fatal("the file changed after a rejected Set")
	}
	if n := countEvent(t, c, EventConfigSet, ""); n != 0 {
		t.Fatalf("config_set records = %d, want 0", n)
	}
}

// TestREQBrokerPairing030_SecretNotReturned checks that Get and All report only
// whether a secret is set and Secret returns its value.
func TestREQBrokerPairing030_SecretNotReturned(t *testing.T) {
	c, _ := newValueCore(t, "pairing:\n  static_key: \"0123456789abcdef\"\n", "")
	installCoreForTest(t, c)

	v, err := Get("pairing.static_key")
	if err != nil {
		t.Fatal(err)
	}
	if v.Kind != KindSecret || !v.SecretIsSet || v.String != "" {
		t.Fatalf("Get(secret) = %+v, want only SecretIsSet", v)
	}
	for _, entry := range All() {
		if entry.Key == "pairing.static_key" && entry.Value.String != "" {
			t.Fatalf("All leaked the secret: %+v", entry.Value)
		}
	}
	if got := Secret("pairing.static_key"); got != "0123456789abcdef" {
		t.Fatalf("Secret = %q", got)
	}
	if got := Secret("broker.alias"); got != "" {
		t.Fatalf("Secret(non-secret) = %q, want empty", got)
	}
}

// TestConfigSubscribeReceivesSetNotification checks that Set notifies a
// subscriber of the key with the new value.
func TestConfigSubscribeReceivesSetNotification(t *testing.T) {
	c, _ := newValueCore(t, "", "")
	installCoreForTest(t, c)
	got := make(chan Value, 1)
	Subscribe("broker.public", func(old, new Value) { got <- new })
	if _, err := Set(Actor{}, "broker.public", boolValue(true)); err != nil {
		t.Fatal(err)
	}
	select {
	case v := <-got:
		if !v.Bool {
			t.Fatalf("notification value = %+v", v)
		}
	case <-time.After(eventTimeout):
		t.Fatal("no notification arrived")
	}
}

// TestConfigCrossKeySetRejected checks that Set refuses link.reconnect_max
// below link.reconnect_min and keeps the old value.
func TestConfigCrossKeySetRejected(t *testing.T) {
	c, _ := newValueCore(t, "link:\n  reconnect_min: 1s\n  reconnect_max: 60s\n", "")
	installCoreForTest(t, c)
	if _, err := Set(Actor{}, "link.reconnect_max", durationValue(500*time.Millisecond)); !errors.Is(err, ErrInvalidValue) {
		t.Fatalf("Set error = %v, want ErrInvalidValue", err)
	}
	if v, _ := Get("link.reconnect_max"); v.Duration != time.Minute {
		t.Fatalf("reconnect_max = %s, want 1m", v.Duration)
	}
}

// TestConfigRedialForKeyAndCrossKeySet checks link.redial_for's default and
// that Set refuses a value violating link.redial_for >= link.reconnect_grace on
// whichever key of the pair is set, naming both keys and keeping the old value.
func TestConfigRedialForKeyAndCrossKeySet(t *testing.T) {
	c, _ := newValueCore(t, "", "")
	installCoreForTest(t, c)
	if v, err := Get("link.redial_for"); err != nil || v.Kind != KindDuration || v.Duration != 10*time.Minute {
		t.Fatalf("default link.redial_for = %+v, %v, want 10m", v, err)
	}

	_, err := Set(Actor{}, "link.redial_for", durationValue(time.Minute))
	if !errors.Is(err, ErrInvalidValue) {
		t.Fatalf("Set(link.redial_for, 1m) error = %v, want ErrInvalidValue", err)
	}
	for _, want := range []string{"link.redial_for", "link.reconnect_grace"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("Set(link.redial_for) error %q does not name %s", err, want)
		}
	}
	if !strings.HasPrefix(err.Error(), "invalid value: link.redial_for:") {
		t.Errorf("Set(link.redial_for) error = %q, want it raised on link.redial_for", err)
	}
	if v, _ := Get("link.redial_for"); v.Duration != 10*time.Minute {
		t.Fatalf("link.redial_for = %s after a refused Set, want 10m", v.Duration)
	}

	_, err = Set(Actor{}, "link.reconnect_grace", durationValue(15*time.Minute))
	if !errors.Is(err, ErrInvalidValue) {
		t.Fatalf("Set(link.reconnect_grace, 15m) error = %v, want ErrInvalidValue", err)
	}
	for _, want := range []string{"link.redial_for", "link.reconnect_grace"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("Set(link.reconnect_grace) error %q does not name %s", err, want)
		}
	}
	if !strings.HasPrefix(err.Error(), "invalid value: link.reconnect_grace:") {
		t.Errorf("Set(link.reconnect_grace) error = %q, want it raised on link.reconnect_grace", err)
	}
	if v, _ := Get("link.reconnect_grace"); v.Duration != 2*time.Minute {
		t.Fatalf("link.reconnect_grace = %s after a refused Set, want 2m", v.Duration)
	}

	if _, err := Set(Actor{}, "link.redial_for", durationValue(3*time.Minute)); err != nil {
		t.Fatalf("Set(link.redial_for, 3m): %v", err)
	}
	if _, err := Set(Actor{}, "link.reconnect_grace", durationValue(3*time.Minute)); err != nil {
		t.Fatalf("Set(link.reconnect_grace, 3m): %v", err)
	}
}

// TestConfigSetFailsWhenFileCannotBeParsed checks that Set fails and does not
// overwrite an unparseable file.
func TestConfigSetFailsWhenFileCannotBeParsed(t *testing.T) {
	c, path := newValueCore(t, "", "")
	installCoreForTest(t, c)
	if err := os.WriteFile(path, []byte("broker: [\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Set(Actor{}, "broker.public", boolValue(true)); err == nil {
		t.Fatal("Set succeeded over an unparseable file")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "broker: [\n" {
		t.Fatalf("Set overwrote the broken file:\n%s", data)
	}
}

// TestBrokerOfflineKey checks that broker.offline defaults to false and can be
// set through Set and through the configuration file.
func TestBrokerOfflineKey(t *testing.T) {
	t.Run("default and Set", func(t *testing.T) {
		c, path := newValueCore(t, "", "")
		installCoreForTest(t, c)

		v, err := Get("broker.offline")
		if err != nil {
			t.Fatalf("Get(broker.offline): %v", err)
		}
		if v.Kind != KindBool || v.Bool {
			t.Fatalf("default broker.offline = %+v, want a false bool", v)
		}

		if _, err := Set(Actor{Account: "ana", Agent: "hostA/ana"}, "broker.offline", boolValue(true)); err != nil {
			t.Fatalf("Set(broker.offline): %v", err)
		}
		if v, err := Get("broker.offline"); err != nil || v.Kind != KindBool || !v.Bool {
			t.Fatalf("Get(broker.offline) after Set = %+v, %v, want true", v, err)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		doc, err := parseConfigFile(data)
		if err != nil {
			t.Fatal(err)
		}
		if got, ok := doc.values["broker.offline"]; !ok || !got.Bool {
			t.Fatalf("file does not hold broker.offline: true:\n%s", data)
		}
		if n := countEvent(t, c, EventConfigSet, "broker.offline"); n != 1 {
			t.Fatalf("config_set records for broker.offline = %d, want 1", n)
		}
	})

	t.Run("from the configuration file", func(t *testing.T) {
		c, _ := newValueCore(t, "broker:\n  offline: true\n", "")
		installCoreForTest(t, c)

		if v, err := Get("broker.offline"); err != nil || v.Kind != KindBool || !v.Bool {
			t.Fatalf("Get(broker.offline) = %+v, %v, want true from the file", v, err)
		}
	})
}

// covRoutes is an address source whose result and failure the test sets
// between calls. callCount records how often the package enumerated it, so a
// test can prove a branch did or did not enumerate the default routes.
type covRoutes struct {
	mu    sync.Mutex
	addrs []netip.Addr
	err   error
	calls int
}

func (r *covRoutes) DefaultRouteAddresses() ([]netip.Addr, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	return append([]netip.Addr(nil), r.addrs...), r.err
}

func (r *covRoutes) set(addrs []netip.Addr, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.addrs = append([]netip.Addr(nil), addrs...)
	r.err = err
}

func (r *covRoutes) callCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

// covLogger replaces the core's logger with one writing to a buffer the test
// reads.
func covLogger(c *core) *bytes.Buffer {
	var buf bytes.Buffer
	c.logger = slog.New(slog.NewTextHandler(&buf, nil))
	return &buf
}

// covValue reads one key while holding the core lock.
func covValue(t *testing.T, c *core, key string) Value {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	v, err := c.getLocked(key)
	if err != nil {
		t.Fatalf("get %s: %v", key, err)
	}
	return v
}

// covAdvertised returns the advertised addresses in string form.
func covAdvertised(t *testing.T, c *core) []string {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, 0, len(c.advertised))
	for _, a := range c.advertised {
		out = append(out, a.Addr)
	}
	return out
}

// TestSecretReloadFailureKeepsValueAndLogs checks that a secret keeps its
// loaded value and logs the failure when the refresh read fails.
func TestSecretReloadFailureKeepsValueAndLogs(t *testing.T) {
	c, _ := newWatchCore(t, "pairing:\n  static_key: \"0123456789abcdef\"\n", false, nil)
	logs := covLogger(c)
	injected := errors.New("injected read failure")
	c.readFile = func(string) ([]byte, error) { return nil, injected }

	c.mu.Lock()
	got := c.secretLocked("pairing.static_key")
	c.mu.Unlock()

	if got != "0123456789abcdef" {
		t.Fatalf("Secret = %q after a failed refresh, want the loaded value", got)
	}
	if !strings.Contains(logs.String(), "cannot refresh the configuration for a secret") {
		t.Fatalf("the failed secret refresh was not logged; log = %q", logs.String())
	}
	if !strings.Contains(logs.String(), injected.Error()) {
		t.Fatalf("the log does not carry the read failure; log = %q", logs.String())
	}
}

// TestEmbeddedSecretAndGetDoNotReloadFile checks that a Secret or Get read on
// an embedded Broker never reloads the persistence directory's file: a change
// another writer makes during the run is not adopted, Secret returns the empty
// string and the read logs no Error.
func TestEmbeddedSecretAndGetDoNotReloadFile(t *testing.T) {
	for _, tc := range []struct {
		name    string
		persist bool
	}{
		{name: "without a persistence directory"},
		{name: "with a persistence directory", persist: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			installCoreForTest(t, nil)
			t.Cleanup(Close)

			handler := &recordHandler{}
			opts := EmbeddedOptions{Logger: slog.New(handler)}
			if tc.persist {
				opts.PersistDir = t.TempDir()
			}
			if err := LoadEmbedded(opts); err != nil {
				t.Fatalf("LoadEmbedded() error = %v", err)
			}
			if tc.persist {
				body := "pairing:\n  static_key: 0123456789abcdef\nbroker:\n  listen: 127.0.0.1:0\n"
				if err := os.WriteFile(filepath.Join(opts.PersistDir, "config.yaml"), []byte(body), 0o600); err != nil {
					t.Fatal(err)
				}
			}

			if got := Secret("pairing.static_key"); got != "" {
				t.Errorf("Secret(pairing.static_key) = %q, want the empty string", got)
			}
			if v, err := Get("broker.listen"); err != nil || v.String != "" {
				t.Errorf("Get(broker.listen) = %+v, %v; want the empty value", v, err)
			}
			for _, r := range handler.snapshot() {
				if r.Level >= slog.LevelError {
					t.Errorf("the read logged an Error record: %s", r.Message)
				}
			}
		})
	}
}

// TestSetRejectsWrongValueKind checks that a Set of the wrong value type is
// refused without changing memory, the file or the audit log.
func TestSetRejectsWrongValueKind(t *testing.T) {
	c, path := newWatchCore(t, "broker:\n  public: false\n", false, nil)
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	c.mu.Lock()
	_, setErr := c.setLocked(Actor{}, "broker.public", stringValue("true"))
	public := c.values["broker.public"].Bool
	c.mu.Unlock()

	if !errors.Is(setErr, ErrInvalidValue) {
		t.Fatalf("Set error = %v, want ErrInvalidValue", setErr)
	}
	if !strings.Contains(setErr.Error(), "type does not match the key") {
		t.Fatalf("Set error = %v, want the type mismatch text", setErr)
	}
	if public {
		t.Error("broker.public = true in memory after a rejected Set")
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Error("the configuration file changed after a rejected Set")
	}
	if n := countEvent(t, c, EventConfigSet, ""); n != 0 {
		t.Errorf("config_set records = %d, want 0", n)
	}
}

// TestSetListenRejectsCollidingDerivedAlias checks that changing broker.listen
// is refused when the derived alias collides with a peer.
func TestSetListenRejectsCollidingDerivedAlias(t *testing.T) {
	c, path := newWatchCore(t, "broker:\n  public: false\n", false, nil)
	installCoreForTest(t, c)

	// Change the hostname after loading so the derived alias differs from the
	// stored one.
	c.mu.Lock()
	c.hostname = func() (string, error) { return "hostB", nil }
	c.mu.Unlock()

	rejected := errors.New("derived alias collides with a peer")
	Validate("broker.alias", func(old, new Value) error {
		if new.String == "hostB.tester" {
			return rejected
		}
		return nil
	})

	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	_, setErr := Set(Actor{}, "broker.listen", stringValue("127.0.0.1:27443"))
	if !errors.Is(setErr, ErrInvalidValue) {
		t.Fatalf("Set(broker.listen) error = %v, want ErrInvalidValue", setErr)
	}
	if !strings.Contains(setErr.Error(), "broker.alias") {
		t.Fatalf("Set error = %v, want it to name broker.alias", setErr)
	}
	if v := covValue(t, c, "broker.listen"); v.String == "127.0.0.1:27443" {
		t.Error("broker.listen was committed although the derived alias was rejected")
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Error("the configuration file changed after a rejected Set")
	}
	if n := countEvent(t, c, EventConfigSet, ""); n != 0 {
		t.Errorf("config_set records = %d, want 0", n)
	}
}

// TestReloadInvalidListenTypeKeepsGroup checks that an invalidly typed
// broker.listen keeps the address and its whole cross-key group.
func TestReloadInvalidListenTypeKeepsGroup(t *testing.T) {
	c, path := newWatchCore(t, "broker:\n  listen: \":17443\"\n", false, nil)
	logs := covLogger(c)

	writeConfigBody(t, path, "broker:\n  listen: 27443\n")
	c.rescanOnce()

	if v := covValue(t, c, "broker.listen"); v.String != ":17443" {
		t.Fatalf("broker.listen = %q after an invalid reload, want the old value", v.String)
	}
	if !strings.Contains(logs.String(), "keeping the current value of an invalid key") {
		t.Fatalf("the invalid group member was not logged; log = %q", logs.String())
	}
	if !strings.Contains(logs.String(), "key=broker.listen") {
		t.Fatalf("the log does not name broker.listen; log = %q", logs.String())
	}
}

// TestReloadGroupValidatorRejectionKeepsListen checks that a validator
// rejecting a reloaded broker.listen keeps the old address.
func TestReloadGroupValidatorRejectionKeepsListen(t *testing.T) {
	c, path := newWatchCore(t, "broker:\n  listen: \":17443\"\n", false, nil)
	installCoreForTest(t, c)
	logs := covLogger(c)

	rejected := errors.New("address already taken")
	Validate("broker.listen", func(old, new Value) error { return rejected })

	writeConfigBody(t, path, "broker:\n  listen: \"127.0.0.1:27443\"\n")
	c.rescanOnce()

	if v := covValue(t, c, "broker.listen"); v.String != ":17443" {
		t.Fatalf("broker.listen = %q after a rejected reload, want the old value", v.String)
	}
	if !strings.Contains(logs.String(), "a validator rejected a reloaded value") {
		t.Fatalf("the rejected group member was not logged; log = %q", logs.String())
	}
}

// TestReloadCrossKeyGroupInvalidTypeRollsBack checks that a cross-key group
// with an invalid member type rolls back every member.
func TestReloadCrossKeyGroupInvalidTypeRollsBack(t *testing.T) {
	c, path := newWatchCore(t, "link:\n  reconnect_min: \"1s\"\n  reconnect_max: \"1m\"\n", false, nil)
	logs := covLogger(c)

	writeConfigBody(t, path, "link:\n  reconnect_min: 5\n  reconnect_max: \"2m\"\n")
	c.rescanOnce()

	if v := covValue(t, c, "link.reconnect_min"); v.Duration != time.Second {
		t.Fatalf("link.reconnect_min = %s after a rejected reload, want 1s", v.Duration)
	}
	if v := covValue(t, c, "link.reconnect_max"); v.Duration != time.Minute {
		t.Fatalf("link.reconnect_max = %s after a rejected reload, want the old 1m", v.Duration)
	}
	if !strings.Contains(logs.String(), "keeping a cross-key group; a member is invalid") {
		t.Fatalf("the invalid cross-key member was not logged; log = %q", logs.String())
	}
	if !strings.Contains(logs.String(), "must be a YAML string holding a duration") {
		t.Fatalf("the log does not carry the type error; log = %q", logs.String())
	}
}

// TestReloadCrossKeyGroupInvalidValueRollsBack checks that a cross-key group
// with an out-of-range member rolls back every member.
func TestReloadCrossKeyGroupInvalidValueRollsBack(t *testing.T) {
	c, path := newWatchCore(t, "link:\n  reconnect_min: \"1s\"\n  reconnect_max: \"1m\"\n", false, nil)
	logs := covLogger(c)

	writeConfigBody(t, path, "link:\n  reconnect_min: \"-5s\"\n  reconnect_max: \"2m\"\n")
	c.rescanOnce()

	if v := covValue(t, c, "link.reconnect_min"); v.Duration != time.Second {
		t.Fatalf("link.reconnect_min = %s after a rejected reload, want 1s", v.Duration)
	}
	if v := covValue(t, c, "link.reconnect_max"); v.Duration != time.Minute {
		t.Fatalf("link.reconnect_max = %s after a rejected reload, want the old 1m", v.Duration)
	}
	if !strings.Contains(logs.String(), "must be greater than 0") {
		t.Fatalf("the rejected value error was not logged; log = %q", logs.String())
	}
}

// TestReloadCrossKeyGroupValidatorRejectionRollsBack checks that a validator
// rejecting a cross-key member rolls back the group.
func TestReloadCrossKeyGroupValidatorRejectionRollsBack(t *testing.T) {
	c, path := newWatchCore(t, "link:\n  reconnect_min: \"1s\"\n  reconnect_max: \"1m\"\n", false, nil)
	installCoreForTest(t, c)
	logs := covLogger(c)

	rejected := errors.New("reconnect_min exceeds the peer limit")
	Validate("link.reconnect_min", func(old, new Value) error {
		if new.Duration == 2*time.Second {
			return rejected
		}
		return nil
	})

	writeConfigBody(t, path, "link:\n  reconnect_min: \"2s\"\n  reconnect_max: \"1m\"\n")
	c.rescanOnce()

	if v := covValue(t, c, "link.reconnect_min"); v.Duration != time.Second {
		t.Fatalf("link.reconnect_min = %s after a rejected reload, want 1s", v.Duration)
	}
	if !strings.Contains(logs.String(), "a validator rejected a member") {
		t.Fatalf("the rejected cross-key member was not logged; log = %q", logs.String())
	}
}

// TestReloadInvalidGenericKeyKeepsValue checks that an invalidly typed key
// keeps its current value on reload.
func TestReloadInvalidGenericKeyKeepsValue(t *testing.T) {
	c, path := newWatchCore(t, "pairing:\n  max_failures: 5\n", false, nil)
	logs := covLogger(c)

	writeConfigBody(t, path, "pairing:\n  max_failures: \"five\"\n")
	c.rescanOnce()

	if v := covValue(t, c, "pairing.max_failures"); v.Int != 5 {
		t.Fatalf("pairing.max_failures = %d after an invalid reload, want 5", v.Int)
	}
	if !strings.Contains(logs.String(), "keeping the current value of an invalid key") {
		t.Fatalf("the invalid key was not logged; log = %q", logs.String())
	}
	if !strings.Contains(logs.String(), "key=pairing.max_failures") {
		t.Fatalf("the log does not name the invalid key; log = %q", logs.String())
	}
}

// TestReloadGenericValidatorRejectionKeepsValue checks that a validator
// rejecting a reloaded value keeps the current value.
func TestReloadGenericValidatorRejectionKeepsValue(t *testing.T) {
	c, path := newWatchCore(t, "pairing:\n  max_failures: 5\n", false, nil)
	installCoreForTest(t, c)
	logs := covLogger(c)

	rejected := errors.New("max_failures is fixed for this deployment")
	Validate("pairing.max_failures", func(old, new Value) error {
		if new.Int == 9 {
			return rejected
		}
		return nil
	})

	writeConfigBody(t, path, "pairing:\n  max_failures: 9\n")
	c.rescanOnce()

	if v := covValue(t, c, "pairing.max_failures"); v.Int != 5 {
		t.Fatalf("pairing.max_failures = %d after a rejected reload, want 5", v.Int)
	}
	if !strings.Contains(logs.String(), "a validator rejected a reloaded value") {
		t.Fatalf("the rejected value was not logged; log = %q", logs.String())
	}
	if !strings.Contains(logs.String(), rejected.Error()) {
		t.Fatalf("the log does not carry the validator error; log = %q", logs.String())
	}
}

// TestReloadInvalidAliasKeepsCurrentAlias checks that an invalid broker.alias
// in the file keeps the current alias.
func TestReloadInvalidAliasKeepsCurrentAlias(t *testing.T) {
	c, path := newWatchCore(t, "broker:\n  alias: keepme\n", false, nil)
	logs := covLogger(c)

	writeConfigBody(t, path, "broker:\n  alias: 123\n")
	c.rescanOnce()

	if got := aliasOf(t, c); got != "keepme" {
		t.Fatalf("broker.alias = %q after an invalid reload, want the old value", got)
	}
	if !strings.Contains(logs.String(), "keeping the current alias; the file value is invalid") {
		t.Fatalf("the invalid alias was not logged; log = %q", logs.String())
	}
}

// TestReloadIgnoredListenLogsOnce checks that a broker.listen ignored under a
// command-line override is logged once across reloads.
func TestReloadIgnoredListenLogsOnce(t *testing.T) {
	c, path := newValueCore(t, "broker:\n  listen: \":17443\"\n  public: false\n", "127.0.0.1:19999")
	logs := covLogger(c)

	writeConfigBody(t, path, "broker:\n  listen: \":17444\"\n  public: true\n")
	c.rescanOnce()
	writeConfigBody(t, path, "broker:\n  listen: \":17444\"\n  public: false\n")
	c.rescanOnce()

	if v := covValue(t, c, "broker.listen"); v.String != "127.0.0.1:19999" {
		t.Fatalf("broker.listen = %q, want the command-line override", v.String)
	}
	if n := strings.Count(logs.String(), "ignoring broker.listen because the command line fixed the listen address"); n != 1 {
		t.Fatalf("the ignored listen was logged %d times, want once", n)
	}
}

// TestAddressConfigReportsBrokerAdvertiseErrors checks that addressConfig
// reports a portless broker.advertise_extra as an invalid value naming the key.
func TestAddressConfigReportsBrokerAdvertiseErrors(t *testing.T) {
	c, _ := newWatchCore(t, "", false, nil)

	values := map[string]Value{
		"broker.advertise":       stringValue(""),
		"broker.advertise_extra": stringListValue([]string{"example.com"}),
	}
	if _, _, err := c.addressConfig(values, listenAddr{}); !errors.Is(err, ErrInvalidValue) ||
		!strings.Contains(err.Error(), "broker.advertise_extra") {
		t.Fatalf("addressConfig with a portless extra = %v, want an invalid broker.advertise_extra error", err)
	}
}

// TestSetAdvertiseExtraReturnsAddressConfigError checks that Set refuses a
// portless broker.advertise_extra when broker.listen is empty, reporting
// ErrInvalidValue naming broker.advertise_extra.
func TestSetAdvertiseExtraReturnsAddressConfigError(t *testing.T) {
	c, _ := newWatchCore(t, "broker:\n  listen: \"\"\n", false, nil)
	installCoreForTest(t, c)

	_, err := Set(Actor{}, "broker.advertise_extra", stringListValue([]string{"example.com"}))
	if !errors.Is(err, ErrInvalidValue) {
		t.Fatalf("Set error = %v, want ErrInvalidValue", err)
	}
	if !strings.Contains(err.Error(), "broker.advertise_extra") {
		t.Fatalf("Set error = %v, want it to name broker.advertise_extra", err)
	}
}

// TestBuildAdvertisedKeepsPreviousRoutesWhenEnumerationFails checks that an
// enumeration failure keeps the previous route list.
func TestBuildAdvertisedKeepsPreviousRoutesWhenEnumerationFails(t *testing.T) {
	routes := &covRoutes{err: errors.New("no route table")}
	c, _ := newWatchCore(t, "", false, routes)
	logs := covLogger(c)

	preset := netip.MustParseAddr("192.0.2.10")
	c.mu.Lock()
	c.routes = []netip.Addr{preset}
	c.routesValid = false
	values := copyValues(c.values)
	effective := c.effectiveListen
	c.mu.Unlock()

	got, err := c.buildAdvertised(values, effective, true)
	if err != nil {
		t.Fatalf("buildAdvertised error = %v, want nil with the previous routes", err)
	}
	want := []AdvertisedAddr{{Kind: AdvertisedKindDirect, Addr: "192.0.2.10:17443"}}
	if !sameAddresses(got, want) {
		t.Fatalf("buildAdvertised = %v, want the previous route %v", got, want)
	}
	if !strings.Contains(logs.String(), "keeping the previous list") {
		t.Fatalf("the enumeration failure was not logged; log = %q", logs.String())
	}
}

// TestReevaluateAdvertisedDoesNothingAfterClose checks that re-evaluating the
// advertised addresses on a closed core changes nothing and enumerates no
// routes.
func TestReevaluateAdvertisedDoesNothingAfterClose(t *testing.T) {
	routes := &covRoutes{addrs: []netip.Addr{netip.MustParseAddr("192.0.2.10")}}
	c, _ := newWatchCore(t, "", false, routes)
	before := covAdvertised(t, c)
	calls := routes.callCount()

	c.close()
	c.reevaluateAdvertised()

	if after := covAdvertised(t, c); !slices.Equal(after, before) {
		t.Fatalf("advertised = %v after close, want the unchanged %v", after, before)
	}
	if got := routes.callCount(); got != calls {
		t.Fatalf("the routes were enumerated %d times after close, want %d", got-calls, 0)
	}
}

// TestReevaluateAdvertisedSkipsRoutesForSpecificListen checks that
// re-evaluating a specific listen address does not enumerate the default
// routes.
func TestReevaluateAdvertisedSkipsRoutesForSpecificListen(t *testing.T) {
	routes := &covRoutes{}
	c, _ := newWatchCore(t, "broker:\n  listen: \"203.0.113.5:17443\"\n", false, routes)
	calls := routes.callCount()

	c.reevaluateAdvertised()

	if got := routes.callCount(); got != calls {
		t.Fatalf("the routes were enumerated %d times, want 0 for a specific listen", got-calls)
	}
	want := []string{"203.0.113.5:17443"}
	if got := covAdvertised(t, c); !slices.Equal(got, want) {
		t.Fatalf("advertised = %v, want %v", got, want)
	}
}

// TestReevaluateAdvertisedKeepsListWhenRoutesFail checks that a route
// enumeration failure during re-evaluation keeps the current list.
func TestReevaluateAdvertisedKeepsListWhenRoutesFail(t *testing.T) {
	routes := &covRoutes{addrs: []netip.Addr{netip.MustParseAddr("192.0.2.10")}}
	c, _ := newWatchCore(t, "", false, routes)
	logs := covLogger(c)
	before := covAdvertised(t, c)

	routes.set(nil, errors.New("no route table"))
	c.reevaluateAdvertised()

	if after := covAdvertised(t, c); !slices.Equal(after, before) {
		t.Fatalf("advertised = %v after a route failure, want the unchanged %v", after, before)
	}
	if !strings.Contains(logs.String(), "cannot re-enumerate the default-route addresses") {
		t.Fatalf("the route failure was not logged; log = %q", logs.String())
	}
}

// TestReloadFromDiskDoesNothingAfterClose checks that reloading from disk on a
// closed core changes no value.
func TestReloadFromDiskDoesNothingAfterClose(t *testing.T) {
	c, path := newWatchCore(t, "broker:\n  alias: old\n", false, nil)
	c.close()

	writeConfigBody(t, path, "broker:\n  alias: new\n")
	c.reloadFromDisk()

	if got := aliasOf(t, c); got != "old" {
		t.Fatalf("broker.alias = %q after a reload on a closed core, want old", got)
	}
}

// TestStartAddressTickerSkippedWithoutBackground checks that the address
// ticker is started only with background work.
func TestStartAddressTickerSkippedWithoutBackground(t *testing.T) {
	c, _ := newWatchCore(t, "", false, nil)

	c.mu.Lock()
	c.startAddressTickerLocked(time.Minute)
	tick, done := c.addrTicker, c.addrTickerDone
	c.mu.Unlock()

	if tick != nil || done != nil {
		t.Fatalf("addrTicker = %v, addrTickerDone = %v, want both nil without background work", tick, done)
	}

	c.mu.Lock()
	c.noBackground = false
	c.startAddressTickerLocked(time.Minute)
	tick, done = c.addrTicker, c.addrTickerDone
	c.mu.Unlock()

	if tick == nil || done == nil {
		t.Fatalf("addrTicker = %v, addrTickerDone = %v, want both set with background work", tick, done)
	}
}

// TestAddressTickerTickReevaluatesAdvertised checks that an address-ticker
// tick re-evaluates and publishes the advertised addresses.
func TestAddressTickerTickReevaluatesAdvertised(t *testing.T) {
	routes := &covRoutes{addrs: []netip.Addr{netip.MustParseAddr("192.0.2.10")}}
	c, _ := newWatchCore(t, "", false, routes)
	installCoreForTest(t, c)

	tick, _ := startTestAddressTicker(t, c, time.Minute)
	changes := make(chan []AdvertisedAddr, 1)
	SubscribeAdvertised(func(old, new []AdvertisedAddr) { changes <- new })

	routes.set([]netip.Addr{netip.MustParseAddr("192.0.2.20")}, nil)
	select {
	case tick.ch <- time.Now():
	case <-time.After(eventTimeout):
		t.Fatal("the address ticker did not accept a tick")
	}

	select {
	case got := <-changes:
		if len(got) != 1 || got[0].Addr != "192.0.2.20:17443" {
			t.Fatalf("notification new = %v, want [192.0.2.20:17443]", got)
		}
	case <-time.After(eventTimeout):
		t.Fatal("the address ticker did not re-evaluate the advertised addresses")
	}
}

// TestSetWriteFailureRecordsEmptyHashWhenFileVanishes checks that a failed
// write whose file vanished records the hash of the missing file.
func TestSetWriteFailureRecordsEmptyHashWhenFileVanishes(t *testing.T) {
	c, path := newWatchCore(t, "broker:\n  public: false\n", false, nil)
	injected := errors.New("injected write failure")
	c.writeFile = func(name string, data []byte, mode Mode) error {
		_ = os.Remove(name)
		return injected
	}

	c.mu.Lock()
	_, err := c.setLocked(Actor{}, "broker.public", boolValue(true))
	hash := c.lastFileHash
	public := c.values["broker.public"].Bool
	c.mu.Unlock()

	if !errors.Is(err, injected) {
		t.Fatalf("Set error = %v, want the write failure", err)
	}
	if public {
		t.Error("broker.public = true in memory after a failed write")
	}
	if hash != sha256.Sum256(nil) {
		t.Error("lastFileHash does not describe the missing file after a failed write")
	}
	if _, statErr := os.Stat(path); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("os.Stat(%s) error = %v, want the file to be gone", path, statErr)
	}
}

// TestSetWriteFailureLogsUnreadableFileAfterWrite checks that a failed write
// that left an unreadable file logs the unreadable file and keeps the old
// hash.
func TestSetWriteFailureLogsUnreadableFileAfterWrite(t *testing.T) {
	c, _ := newWatchCore(t, "broker:\n  public: false\n", false, nil)
	logs := covLogger(c)
	c.mu.Lock()
	before := c.lastFileHash
	c.mu.Unlock()

	injected := errors.New("injected write failure")
	c.writeFile = func(name string, data []byte, mode Mode) error {
		_ = os.Remove(name)
		_ = os.Mkdir(name, 0o700)
		return injected
	}

	c.mu.Lock()
	_, err := c.setLocked(Actor{}, "broker.public", boolValue(true))
	hash := c.lastFileHash
	c.mu.Unlock()

	if !errors.Is(err, injected) {
		t.Fatalf("Set error = %v, want the write failure", err)
	}
	if hash != before {
		t.Error("lastFileHash changed after the failed write left an unreadable file")
	}
	if !strings.Contains(logs.String(), "cannot read the configuration file after a failed write") {
		t.Fatalf("the unreadable file after a failed write was not logged; log = %q", logs.String())
	}
}

type gapRoutes struct {
	mu    sync.Mutex
	addrs []netip.Addr
}

func (r *gapRoutes) DefaultRouteAddresses() ([]netip.Addr, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]netip.Addr(nil), r.addrs...), nil
}

func (r *gapRoutes) set(addrs ...netip.Addr) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.addrs = append([]netip.Addr(nil), addrs...)
}

func gapAddr(t *testing.T, s string) netip.Addr {
	t.Helper()
	a, err := netip.ParseAddr(s)
	if err != nil {
		t.Fatalf("parse %q: %v", s, err)
	}
	return a
}

func gapValue(t *testing.T, c *core, key string) Value {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	v, err := c.getLocked(key)
	if err != nil {
		t.Fatalf("get %s: %v", key, err)
	}
	return v
}

func gapEvent(t *testing.T, c *core, kind EventKind, key string) (Event, bool) {
	t.Helper()
	events, err := c.readAudit(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read audit: %v", err)
	}
	for _, e := range events {
		if e.Event == kind && e.Key == key {
			return e, true
		}
	}
	return Event{}, false
}

func gapExtraItems(n int) []string {
	out := make([]string, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, "extra"+string(rune('1'+i))+".example")
	}
	return out
}

// TestREQBrokerConfig017_ReloadAuditsEachAdoptedKey checks that a reload adopts
// a legal new value and audits it with the old and the new value.
func TestREQBrokerConfig017_ReloadAuditsEachAdoptedKey(t *testing.T) {
	c, path := newWatchCore(t, "log:\n  level: info\nsend:\n  link_retries: 5\n", false, nil)
	writeConfigBody(t, path, "log:\n  level: debug\nsend:\n  link_retries: 3\n")
	c.rescanOnce()

	level := gapValue(t, c, "log.level")
	if level.String != "debug" {
		t.Errorf("log.level = %q after reload, want debug", level.String)
	}
	retries := gapValue(t, c, "send.link_retries")
	if retries.Int != 3 {
		t.Errorf("send.link_retries = %d after reload, want 3", retries.Int)
	}

	levelEvent, ok := gapEvent(t, c, EventConfigFileChanged, "log.level")
	if !ok {
		t.Fatal("no config_file_changed record for log.level")
	}
	if levelEvent.Old == nil || levelEvent.Old.String != "info" {
		t.Errorf("log.level audit old = %+v, want info", levelEvent.Old)
	}
	if levelEvent.New == nil || levelEvent.New.String != "debug" {
		t.Errorf("log.level audit new = %+v, want debug", levelEvent.New)
	}
	retryEvent, ok := gapEvent(t, c, EventConfigFileChanged, "send.link_retries")
	if !ok {
		t.Fatal("no config_file_changed record for send.link_retries")
	}
	if retryEvent.Old == nil || retryEvent.Old.Int != 5 {
		t.Errorf("send.link_retries audit old = %+v, want 5", retryEvent.Old)
	}
	if retryEvent.New == nil || retryEvent.New.Int != 3 {
		t.Errorf("send.link_retries audit new = %+v, want 3", retryEvent.New)
	}
}

// TestREQBrokerConfig017_ReloadKeepsIllegalLogLevel checks that a reload keeps
// an illegal value and writes no audit record for it.
func TestREQBrokerConfig017_ReloadKeepsIllegalLogLevel(t *testing.T) {
	c, path := newWatchCore(t, "log:\n  level: info\n", false, nil)
	writeConfigBody(t, path, "log:\n  level: verbose\n")
	c.rescanOnce()

	if got := gapValue(t, c, "log.level"); got.String != "info" {
		t.Fatalf("log.level = %q after an invalid reload, want info", got.String)
	}
	if n := countEvent(t, c, EventConfigFileChanged, "log.level"); n != 0 {
		t.Fatalf("config_file_changed records for log.level = %d, want 0", n)
	}
}

// TestREQBrokerConfig017_OverrideExcludesListenOnReload checks that a startup
// listen override keeps broker.listen out of a reload while the other keys keep
// reloading.
func TestREQBrokerConfig017_OverrideExcludesListenOnReload(t *testing.T) {
	c, path := newValueCore(t, "log:\n  level: info\n", ":17444")
	writeConfigBody(t, path, "broker:\n  listen: \":17445\"\nlog:\n  level: debug\n")
	c.rescanOnce()

	c.mu.Lock()
	port := c.effectiveListen.port
	storedListen := c.values["broker.listen"].String
	level := c.values["log.level"].String
	c.mu.Unlock()

	if port != 17444 {
		t.Errorf("effective listen port = %d, want the 17444 override", port)
	}
	if storedListen != ":17444" {
		t.Errorf("broker.listen = %q, want the override value", storedListen)
	}
	if level != "debug" {
		t.Errorf("log.level = %q, want debug", level)
	}
	if n := countEvent(t, c, EventConfigFileChanged, "broker.listen"); n != 0 {
		t.Errorf("config_file_changed records for broker.listen = %d, want 0 under the override", n)
	}
	if n := countEvent(t, c, EventConfigFileChanged, "log.level"); n != 1 {
		t.Errorf("config_file_changed records for log.level = %d, want 1", n)
	}
}

// TestREQBrokerConfig017_ReloadKeepsTheListenGroupTogether checks that an
// invalid listen/advertise member keeps the whole group at its previous values.
func TestREQBrokerConfig017_ReloadKeepsTheListenGroupTogether(t *testing.T) {
	c, path := newWatchCore(t, "", false, nil)
	writeConfigBody(t, path, "broker:\n  listen: \":17444\"\n  advertise_extra:\n    - \":17445\"\n")
	c.rescanOnce()

	c.mu.Lock()
	port := c.effectiveListen.port
	stored := c.values["broker.listen"].String
	extra := copyValue(c.values["broker.advertise_extra"]).Strings
	c.mu.Unlock()

	if port != 17443 || stored != ":17443" {
		t.Errorf("listen = %q, effective port = %d, want both unchanged after an invalid sibling", stored, port)
	}
	if len(extra) != 0 {
		t.Errorf("broker.advertise_extra = %v, want unchanged (empty)", extra)
	}
	if n := countEvent(t, c, EventConfigFileChanged, "broker.listen"); n != 0 {
		t.Errorf("config_file_changed records for broker.listen = %d, want 0", n)
	}
}

// TestREQBrokerConfig017_ReloadAdoptsLegalListen checks that a reload adopts a
// legal broker.listen change into the effective listener and the advertised
// addresses while leaving the default alias unchanged.
func TestREQBrokerConfig017_ReloadAdoptsLegalListen(t *testing.T) {
	routes := &gapRoutes{}
	routes.set(gapAddr(t, "192.0.2.10"))
	c, path := newWatchCore(t, "", false, routes)

	writeConfigBody(t, path, "broker:\n  listen: \":17444\"\n")
	c.rescanOnce()

	c.mu.Lock()
	port := c.effectiveListen.port
	stored := c.values["broker.listen"].String
	alias := c.values["broker.alias"].String
	advertised := copyAddresses(c.advertised)
	c.mu.Unlock()

	if stored != ":17444" {
		t.Errorf("broker.listen = %q after reload, want :17444", stored)
	}
	if port != 17444 {
		t.Errorf("effective listen port = %d after adopting %q, want 17444", port, stored)
	}
	if alias != "hostA.tester" {
		t.Errorf("broker.alias = %q after the listen change, want the unchanged hostA.tester", alias)
	}
	if len(advertised) != 1 || advertised[0].Addr != "192.0.2.10:17444" {
		t.Errorf("advertised addresses = %v after the listen change, want [192.0.2.10:17444]", advertised)
	}
}

// TestREQTopics020_AutoJoinReload checks that a reload adopts a new
// topics.auto_join value and audits it.
func TestREQTopics020_AutoJoinReload(t *testing.T) {
	c, path := newWatchCore(t, "topics:\n  auto_join: true\n", false, nil)
	installCoreForTest(t, c)

	writeConfigBody(t, path, "topics:\n  auto_join: false\n")
	c.rescanOnce()

	v, err := Get("topics.auto_join")
	if err != nil {
		t.Fatal(err)
	}
	if v.Bool {
		t.Fatalf("topics.auto_join = true after reload, want false")
	}
	if n := countEvent(t, c, EventConfigFileChanged, "topics.auto_join"); n != 1 {
		t.Fatalf("config_file_changed records for topics.auto_join = %d, want 1", n)
	}
}

// TestREQBrokerPairing029_ReloadKeepsInvalidKey checks that a reload keeps the
// previous static key when the file value is invalid.
func TestREQBrokerPairing029_ReloadKeepsInvalidKey(t *testing.T) {
	c, path := newWatchCore(t, "pairing:\n  static_key: \"0123456789abcdef\"\n", false, nil)
	installCoreForTest(t, c)

	writeConfigBody(t, path, "pairing:\n  static_key: \"short\"\n")
	if got := Secret("pairing.static_key"); got != "0123456789abcdef" {
		t.Fatalf("Secret = %q after an invalid reload, want the previous key", got)
	}
	if n := countEvent(t, c, EventConfigFileChanged, "pairing.static_key"); n != 0 {
		t.Fatalf("config_file_changed records for pairing.static_key = %d, want 0", n)
	}
}

// TestREQBrokerPairing031_SetSecretRejected checks that Set refuses the secret
// key and changes neither the file, the memory value nor the audit log.
func TestREQBrokerPairing031_SetSecretRejected(t *testing.T) {
	c, path := newValueCore(t, "pairing:\n  static_key: \"0123456789abcdef\"\n", "")
	installCoreForTest(t, c)
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := Set(Actor{}, "pairing.static_key", secretValue("fedcba9876543210")); !errors.Is(err, ErrSecretKey) {
		t.Fatalf("Set(static_key) error = %v, want ErrSecretKey", err)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(before) != string(after) {
		t.Errorf("the config file changed after a rejected secret Set:\nbefore:\n%s\nafter:\n%s", before, after)
	}
	if n := countEvent(t, c, EventConfigSet, ""); n != 0 {
		t.Errorf("config_set records = %d, want 0", n)
	}
	if got := Secret("pairing.static_key"); got != "0123456789abcdef" {
		t.Errorf("Secret = %q, want the unchanged key", got)
	}
}

// TestREQBrokerPairing032_SecretReload checks that Secret returns a value
// replaced in the file without a separate reload and that the audit record
// keeps only the key.
func TestREQBrokerPairing032_SecretReload(t *testing.T) {
	c, path := newWatchCore(t, "pairing:\n  static_key: \"0123456789abcdef\"\n", false, nil)
	installCoreForTest(t, c)

	if got := Secret("pairing.static_key"); got != "0123456789abcdef" {
		t.Fatalf("Secret = %q, want the file value", got)
	}
	writeConfigBody(t, path, "pairing:\n  static_key: \"fedcba9876543210\"\n")
	if got := Secret("pairing.static_key"); got != "fedcba9876543210" {
		t.Fatalf("Secret = %q after the file changed, want fedcba9876543210", got)
	}

	e, ok := gapEvent(t, c, EventConfigFileChanged, "pairing.static_key")
	if !ok {
		t.Fatal("no config_file_changed record for pairing.static_key")
	}
	if e.Old != nil || e.New != nil {
		t.Errorf("secret audit old/new = %+v/%+v, want both nil", e.Old, e.New)
	}
}

// TestREQBrokerPairing033_SecretDelete checks that deleting the key from the
// file makes Secret return the empty string and Get report an unset secret.
func TestREQBrokerPairing033_SecretDelete(t *testing.T) {
	c, path := newWatchCore(t, "pairing:\n  static_key: \"0123456789abcdef\"\n", false, nil)
	installCoreForTest(t, c)

	if got := Secret("pairing.static_key"); got != "0123456789abcdef" {
		t.Fatalf("Secret = %q, want the file value", got)
	}
	writeConfigBody(t, path, "broker:\n  public: false\n")
	if got := Secret("pairing.static_key"); got != "" {
		t.Fatalf("Secret = %q after the key was deleted, want empty", got)
	}
	v, err := Get("pairing.static_key")
	if err != nil {
		t.Fatal(err)
	}
	if v.Kind != KindSecret || v.SecretIsSet {
		t.Fatalf("Get(static_key) = %+v, want an unset secret", v)
	}
	if n := countEvent(t, c, EventConfigFileChanged, "pairing.static_key"); n != 1 {
		t.Fatalf("config_file_changed records for pairing.static_key = %d, want 1", n)
	}
}

// TestREQBrokerDiscovery016_ReenumerateNotifies checks that re-enumeration
// replaces the advertised list and notifies the advertised-address subscribers.
func TestREQBrokerDiscovery016_ReenumerateNotifies(t *testing.T) {
	routes := &gapRoutes{}
	routes.set(gapAddr(t, "192.0.2.10"))
	c, _ := newWatchCore(t, "", false, routes)
	installCoreForTest(t, c)

	if got := Advertised(); len(got) != 1 || got[0].Addr != "192.0.2.10:17443" {
		t.Fatalf("initial advertised addresses = %v", got)
	}

	type change struct {
		old []AdvertisedAddr
		new []AdvertisedAddr
	}
	changes := make(chan change, 1)
	SubscribeAdvertised(func(old, new []AdvertisedAddr) {
		changes <- change{old: old, new: new}
	})

	routes.set(gapAddr(t, "192.0.2.20"))
	c.reevaluateAdvertised()

	select {
	case got := <-changes:
		if len(got.old) != 1 || got.old[0].Addr != "192.0.2.10:17443" {
			t.Errorf("notification old = %v, want [192.0.2.10:17443]", got.old)
		}
		if len(got.new) != 1 || got.new[0].Addr != "192.0.2.20:17443" {
			t.Errorf("notification new = %v, want [192.0.2.20:17443]", got.new)
		}
	case <-time.After(eventTimeout):
		t.Fatal("re-enumeration did not notify the advertised-address subscribers")
	}

	if got := Advertised(); len(got) != 1 || got[0].Addr != "192.0.2.20:17443" {
		t.Fatalf("advertised addresses = %v after re-enumeration", got)
	}
}

// TestREQBrokerConfig032_SetRejectsCombination checks that Set refuses an
// invalid listen/advertise combination and changes neither the file, memory nor
// the audit log.
func TestREQBrokerConfig032_SetRejectsCombination(t *testing.T) {
	c, path := newValueCore(t, "broker:\n  listen: \"203.0.113.5:17443\"\n", "")
	installCoreForTest(t, c)
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := Set(Actor{}, "broker.advertise", stringValue(":17444")); !errors.Is(err, ErrInvalidCombination) {
		t.Fatalf("Set(advertise=:17444) error = %v, want ErrInvalidCombination", err)
	}
	if v, _ := Get("broker.advertise"); v.String != "" {
		t.Errorf("broker.advertise = %q after a rejected Set, want empty", v.String)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(before) != string(after) {
		t.Errorf("the config file changed after a rejected combination:\nbefore:\n%s\nafter:\n%s", before, after)
	}
	if n := countEvent(t, c, EventConfigSet, ""); n != 0 {
		t.Errorf("config_set records = %d, want 0", n)
	}
}

// TestREQBrokerConfig032_ReloadRejectsCombination checks that a reload refuses
// an invalid listen/advertise combination and keeps the previous group.
func TestREQBrokerConfig032_ReloadRejectsCombination(t *testing.T) {
	c, path := newWatchCore(t, "", false, nil)
	writeConfigBody(t, path, "broker:\n  listen: \"\"\n  advertise: example.com\n")
	c.rescanOnce()

	listen := gapValue(t, c, "broker.listen")
	advertise := gapValue(t, c, "broker.advertise")
	if listen.String != ":17443" {
		t.Errorf("broker.listen = %q after a rejected reload, want :17443", listen.String)
	}
	if advertise.String != "" {
		t.Errorf("broker.advertise = %q after a rejected reload, want empty", advertise.String)
	}
	if n := countEvent(t, c, EventConfigFileChanged, ""); n != 0 {
		t.Errorf("config_file_changed records = %d, want 0", n)
	}
}

// TestREQBrokerConfig036_SetRejectsTooMany checks that Set refuses more than
// eight advertised addresses and changes neither the file, memory nor the audit
// log.
func TestREQBrokerConfig036_SetRejectsTooMany(t *testing.T) {
	c, path := newValueCore(t, "", "")
	installCoreForTest(t, c)
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := Set(Actor{}, "broker.advertise_extra", stringListValue(gapExtraItems(9))); !errors.Is(err, ErrTooManyAddresses) {
		t.Fatalf("Set(advertise_extra) error = %v, want ErrTooManyAddresses", err)
	}
	if v, _ := Get("broker.advertise_extra"); len(v.Strings) != 0 {
		t.Errorf("broker.advertise_extra = %v after a rejected Set, want empty", v.Strings)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(before) != string(after) {
		t.Errorf("the config file changed after a rejected Set:\nbefore:\n%s\nafter:\n%s", before, after)
	}
	if n := countEvent(t, c, EventConfigSet, ""); n != 0 {
		t.Errorf("config_set records = %d, want 0", n)
	}
}

// TestREQBrokerConfig036_ReloadRejectsTooMany checks that a reload refuses more
// than eight advertised addresses and keeps the previous list.
func TestREQBrokerConfig036_ReloadRejectsTooMany(t *testing.T) {
	c, path := newWatchCore(t, "", false, nil)
	var body strings.Builder
	body.WriteString("broker:\n  advertise_extra:\n")
	for _, item := range gapExtraItems(9) {
		body.WriteString("    - ")
		body.WriteString(item)
		body.WriteString("\n")
	}
	writeConfigBody(t, path, body.String())
	c.rescanOnce()

	extra := gapValue(t, c, "broker.advertise_extra")
	if len(extra.Strings) != 0 {
		t.Errorf("broker.advertise_extra = %v after a rejected reload, want empty", extra.Strings)
	}
	if n := countEvent(t, c, EventConfigFileChanged, ""); n != 0 {
		t.Errorf("config_file_changed records = %d, want 0", n)
	}
}

// TestREQBrokerConfig002_SetWriteFailureKeepsMemoryAndAudit checks that a
// failed write keeps the in-memory value and the file unchanged and writes no
// audit record.
func TestREQBrokerConfig002_SetWriteFailureKeepsMemoryAndAudit(t *testing.T) {
	c, path := newValueCore(t, "broker:\n  public: false\n", "")
	installCoreForTest(t, c)
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	c.writeFile = func(string, []byte, Mode) error { return ErrFileWrite }

	if _, err := Set(Actor{}, "broker.public", boolValue(true)); !errors.Is(err, ErrFileWrite) {
		t.Fatalf("Set error = %v, want ErrFileWrite", err)
	}
	if v, _ := Get("broker.public"); v.Bool {
		t.Errorf("broker.public = true after a failed write, want false")
	}
	if n := countEvent(t, c, EventConfigSet, ""); n != 0 {
		t.Errorf("config_set records = %d after a failed write, want 0", n)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(before) != string(after) {
		t.Errorf("the config file changed after a failed write")
	}
}

// TestREQBrokerConfig002_SetPersistsIntDurationStringList checks that Set
// persists int, duration and string-list values to memory and to the file.
func TestREQBrokerConfig002_SetPersistsIntDurationStringList(t *testing.T) {
	c, path := newValueCore(t, "", "")
	installCoreForTest(t, c)

	if _, err := Set(Actor{}, "send.link_retries", intValue(3)); err != nil {
		t.Fatal(err)
	}
	if _, err := Set(Actor{}, "send.request_timeout", durationValue(30*time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := Set(Actor{}, "broker.advertise_extra", stringListValue([]string{"a.example", "b.example"})); err != nil {
		t.Fatal(err)
	}

	if v, _ := Get("send.link_retries"); v.Kind != KindInt || v.Int != 3 {
		t.Errorf("send.link_retries = %+v, want int 3", v)
	}
	if v, _ := Get("send.request_timeout"); v.Kind != KindDuration || v.Duration != 30*time.Second {
		t.Errorf("send.request_timeout = %+v, want 30s", v)
	}
	if v, _ := Get("broker.advertise_extra"); v.Kind != KindStringList || len(v.Strings) != 2 || v.Strings[0] != "a.example" || v.Strings[1] != "b.example" {
		t.Errorf("broker.advertise_extra = %+v, want the two addresses", v)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	doc, err := parseConfigFile(data)
	if err != nil {
		t.Fatalf("the written file does not parse: %v\n%s", err, data)
	}
	if got := doc.values["send.link_retries"].Int; got != 3 {
		t.Errorf("file send.link_retries = %d, want 3", got)
	}
	if got := doc.values["send.request_timeout"].Duration; got != 30*time.Second {
		t.Errorf("file send.request_timeout = %s, want 30s", got)
	}
	if got := doc.values["broker.advertise_extra"].Strings; len(got) != 2 || got[0] != "a.example" || got[1] != "b.example" {
		t.Errorf("file broker.advertise_extra = %v, want the two addresses", got)
	}
}

// TestREQBrokerConfig002_SetUnknownKeyRejected checks that Set refuses an
// unknown key and changes nothing.
func TestREQBrokerConfig002_SetUnknownKeyRejected(t *testing.T) {
	c, path := newValueCore(t, "", "")
	installCoreForTest(t, c)
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := Set(Actor{}, "no.such.key", stringValue("x")); !errors.Is(err, ErrUnknownKey) {
		t.Fatalf("Set(unknown key) error = %v, want ErrUnknownKey", err)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(before) != string(after) {
		t.Errorf("the config file changed after an unknown-key Set")
	}
	if n := countEvent(t, c, EventConfigSet, ""); n != 0 {
		t.Errorf("config_set records = %d, want 0", n)
	}
}

// TestREQBrokerConfig106_SetSameValueIsNotAudited checks that a Set to the
// current value returns the old value and appends no config_set record.
func TestREQBrokerConfig106_SetSameValueIsNotAudited(t *testing.T) {
	c, _ := newValueCore(t, "broker:\n  public: false\n", "")
	installCoreForTest(t, c)

	old, err := Set(Actor{}, "broker.public", boolValue(false))
	if err != nil {
		t.Fatalf("same-value Set error = %v", err)
	}
	if old.Kind != KindBool || old.Bool {
		t.Errorf("same-value Set returned old = %+v, want false", old)
	}
	if n := countEvent(t, c, EventConfigSet, "broker.public"); n != 0 {
		t.Errorf("config_set records for an unchanged value = %d, want 0", n)
	}
}

// TestREQBrokerConfig106_UnchangedSetWritesAndNotifies checks that a Set to the
// value a key already has returns the value, writes the file and notifies the
// subscribers as before, and appends no config_set record.
func TestREQBrokerConfig106_UnchangedSetWritesAndNotifies(t *testing.T) {
	c, path := newValueCore(t, "broker:\n  public: false\n", "")
	installCoreForTest(t, c)

	writes := 0
	realWrite := c.writeFile
	c.writeFile = func(name string, data []byte, mode Mode) error {
		writes++
		return realWrite(name, data, mode)
	}

	notified := make(chan Value, 1)
	Subscribe("broker.public", func(old, new Value) { notified <- new })

	old, err := Set(Actor{Account: "ana", Agent: "hostA/ana"}, "broker.public", boolValue(false))
	if err != nil {
		t.Fatalf("same-value Set error = %v", err)
	}
	if old.Kind != KindBool || old.Bool {
		t.Errorf("same-value Set returned old = %+v, want false", old)
	}
	if writes != 1 {
		t.Errorf("write attempts = %d, want 1", writes)
	}
	select {
	case v := <-notified:
		if v.Kind != KindBool || v.Bool {
			t.Errorf("notification value = %+v, want false", v)
		}
	case <-time.After(eventTimeout):
		t.Error("a same-value Set notified no subscriber")
	}
	if n := countEvent(t, c, EventConfigSet, "broker.public"); n != 0 {
		t.Errorf("config_set records for an unchanged value = %d, want 0", n)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	doc, err := parseConfigFile(data)
	if err != nil {
		t.Fatalf("the written file does not parse: %v", err)
	}
	if got, ok := doc.values["broker.public"]; !ok || got.Bool {
		t.Errorf("file broker.public = %+v (present %v), want false", got, ok)
	}
}

// TestREQBrokerConfig106_ChangedSetIsAuditedOnce checks that a Set to another
// value appends exactly one config_set record.
func TestREQBrokerConfig106_ChangedSetIsAuditedOnce(t *testing.T) {
	c, _ := newValueCore(t, "broker:\n  public: false\n", "")
	installCoreForTest(t, c)

	old, err := Set(Actor{Account: "ana", Agent: "hostA/ana"}, "broker.public", boolValue(true))
	if err != nil {
		t.Fatalf("Set error = %v", err)
	}
	if old.Kind != KindBool || old.Bool {
		t.Errorf("Set returned old = %+v, want false", old)
	}
	if n := countEvent(t, c, EventConfigSet, "broker.public"); n != 1 {
		t.Errorf("config_set records for a changed value = %d, want 1", n)
	}
}

// TestREQBrokerConfig106_RepeatedSameOfflineValueIsAuditedOnce checks that
// setting broker.offline false, then true, then true again leaves one
// config_set record: only the run that changed the value is audited.
func TestREQBrokerConfig106_RepeatedSameOfflineValueIsAuditedOnce(t *testing.T) {
	c, _ := newValueCore(t, "", "")
	installCoreForTest(t, c)

	for i := 0; i < 2; i++ {
		if _, err := Set(Actor{Account: "ana"}, "broker.offline", boolValue(true)); err != nil {
			t.Fatalf("Set(broker.offline) run %d error = %v", i+1, err)
		}
	}
	if n := countEvent(t, c, EventConfigSet, "broker.offline"); n != 1 {
		t.Errorf("config_set records for broker.offline false -> true -> true = %d, want 1", n)
	}
}

// TestREQBrokerConfig006_SetWritesActorAccountOldNew checks that Set records
// the actor, the account and both the old and the new value in the config_set
// audit record.
func TestREQBrokerConfig006_SetWritesActorAccountOldNew(t *testing.T) {
	c, _ := newValueCore(t, "broker:\n  public: false\n", "")
	installCoreForTest(t, c)

	old, err := Set(Actor{Account: "ana", Agent: "hostA/ana"}, "broker.public", boolValue(true))
	if err != nil {
		t.Fatal(err)
	}
	if old.Kind != KindBool || old.Bool {
		t.Fatalf("Set returned old = %+v, want the previous false value", old)
	}

	e, ok := gapEvent(t, c, EventConfigSet, "broker.public")
	if !ok {
		t.Fatal("no config_set audit record for broker.public")
	}
	if e.Actor != "hostA/ana" {
		t.Errorf("audit actor = %q, want hostA/ana", e.Actor)
	}
	if e.Account != "ana" {
		t.Errorf("audit account = %q, want ana", e.Account)
	}
	if e.Old == nil || e.Old.Kind != KindBool || e.Old.Bool {
		t.Errorf("audit old = %+v, want a bool false value", e.Old)
	}
	if e.New == nil || e.New.Kind != KindBool || !e.New.Bool {
		t.Errorf("audit new = %+v, want a bool true value", e.New)
	}
}

type ncNoRoutes struct{}

func (ncNoRoutes) DefaultRouteAddresses() ([]netip.Addr, error) { return nil, nil }

type ncRoutes struct {
	mu    sync.Mutex
	addrs []netip.Addr
}

func (r *ncRoutes) DefaultRouteAddresses() ([]netip.Addr, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]netip.Addr(nil), r.addrs...), nil
}

func (r *ncRoutes) set(addrs ...netip.Addr) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.addrs = append([]netip.Addr(nil), addrs...)
}

func ncAddr(t *testing.T, s string) netip.Addr {
	t.Helper()
	addr, err := netip.ParseAddr(s)
	if err != nil {
		t.Fatalf("parse %q: %v", s, err)
	}
	return addr
}

func newNCCore(t *testing.T, body string, routes addressSource) (*core, string) {
	t.Helper()
	home := t.TempDir()
	c := newCore()
	c.skipDataCheck = true
	c.noBackground = true
	c.checkRuntime = func() (string, error) { return filepath.Join(home, "run"), nil }
	c.homeDir = func() (string, error) { return home, nil }
	c.hostname = func() (string, error) { return "hostA", nil }
	c.accountName = func() (string, error) { return "tester", nil }
	c.now = func() time.Time { return time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC) }
	c.routesSrc = ncNoRoutes{}
	if routes != nil {
		c.routesSrc = routes
	}
	dir := filepath.Join(home, ".peers")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := c.load(ModeUser, ""); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.close)
	return c, path
}

type ncKeyEvent struct {
	old Value
	new Value
}

type ncAdvEvent struct {
	old []AdvertisedAddr
	new []AdvertisedAddr
}

func ncSubscribeKey(c *core, key string, ch chan<- ncKeyEvent) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.subs[key] = append(c.subs[key], func(old, new Value) {
		ch <- ncKeyEvent{old: old, new: new}
	})
}

func ncSubscribeAdvertised(c *core, ch chan<- ncAdvEvent) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.advSubs = append(c.advSubs, func(old, new []AdvertisedAddr) {
		ch <- ncAdvEvent{old: old, new: new}
	})
}

// ncDrain enqueues a barrier callback and waits for it, so everything enqueued
// before the barrier has finished when it returns.
func ncDrain(t *testing.T, c *core) {
	t.Helper()
	done := make(chan struct{})
	c.notify.enqueue(func() { close(done) })
	select {
	case <-done:
	case <-time.After(eventTimeout):
		t.Fatal("the notification queue did not drain")
	}
}

func ncWaitKey(t *testing.T, ch <-chan ncKeyEvent) ncKeyEvent {
	t.Helper()
	select {
	case event := <-ch:
		return event
	case <-time.After(eventTimeout):
		t.Fatal("no key notification arrived")
		return ncKeyEvent{}
	}
}

func ncWaitAdvertised(t *testing.T, ch <-chan ncAdvEvent) ncAdvEvent {
	t.Helper()
	select {
	case event := <-ch:
		return event
	case <-time.After(eventTimeout):
		t.Fatal("no advertised-address notification arrived")
		return ncAdvEvent{}
	}
}

func ncAddrs(list []AdvertisedAddr) []string {
	out := make([]string, 0, len(list))
	for _, addr := range list {
		out = append(out, addr.Addr)
	}
	return out
}

func ncRequireAddrList(t *testing.T, got, want []AdvertisedAddr, what string) {
	t.Helper()
	gotAddrs := ncAddrs(got)
	if len(gotAddrs) != len(want) {
		t.Fatalf("%s = %v, want %v", what, gotAddrs, ncAddrs(want))
	}
	for i := range want {
		if gotAddrs[i] != want[i].Addr {
			t.Fatalf("%s = %v, want %v", what, gotAddrs, ncAddrs(want))
		}
	}
}

func ncSet(t *testing.T, c *core, key string, v Value) {
	t.Helper()
	c.mu.Lock()
	_, err := c.setLocked(Actor{}, key, v)
	c.mu.Unlock()
	if err != nil {
		t.Fatalf("Set(%s) error = %v", key, err)
	}
}

func ncWriteConfig(t *testing.T, path, body string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	writeRelaysSibling(t, path, body)
}

// TestConfigNotificationSetAdvertised checks that a Set on a listen-group key
// notifies the advertised-address subscribers with the old and new lists.
func TestConfigNotificationSetAdvertised(t *testing.T) {
	c, _ := newNCCore(t, "broker:\n  listen: 127.0.0.1:7777\n", nil)
	changes := make(chan ncAdvEvent, 4)
	ncSubscribeAdvertised(c, changes)

	ncSet(t, c, "broker.listen", stringValue("127.0.0.1:8888"))

	event := ncWaitAdvertised(t, changes)
	ncRequireAddrList(t, event.old, []AdvertisedAddr{{Kind: AdvertisedKindDirect, Addr: "127.0.0.1:7777"}}, "notification old list")
	ncRequireAddrList(t, event.new, []AdvertisedAddr{{Kind: AdvertisedKindDirect, Addr: "127.0.0.1:8888"}}, "notification new list")
}

// TestConfigNotificationSetUnrelatedKeyDoesNotNotifyAdvertised checks that a Set
// outside the address group sends no advertised-address notification.
func TestConfigNotificationSetUnrelatedKeyDoesNotNotifyAdvertised(t *testing.T) {
	c, _ := newNCCore(t, "broker:\n  listen: 127.0.0.1:7777\n", nil)
	changes := make(chan ncAdvEvent, 4)
	ncSubscribeAdvertised(c, changes)

	ncSet(t, c, "broker.public", boolValue(true))
	ncDrain(t, c)

	select {
	case event := <-changes:
		t.Fatalf("Set(broker.public) notified the advertised list: %+v", event)
	default:
	}
}

// TestConfigNotificationSetListenNotifiesDefaultAlias checks that a listen
// change sends no alias notification for a derived or an explicit alias.
func TestConfigNotificationSetListenNotifiesDefaultAlias(t *testing.T) {
	t.Run("default alias does not follow the listen port", func(t *testing.T) {
		c, _ := newNCCore(t, "broker:\n  listen: 127.0.0.1:7777\n", nil)
		alias := make(chan ncKeyEvent, 4)
		advertised := make(chan ncAdvEvent, 4)
		ncSubscribeKey(c, "broker.alias", alias)
		ncSubscribeAdvertised(c, advertised)

		ncSet(t, c, "broker.listen", stringValue("127.0.0.1:8888"))

		// The advertised notification is enqueued after the alias one, so
		// receiving it proves a stray alias notification would already have
		// been delivered.
		ncWaitAdvertised(t, advertised)
		select {
		case event := <-alias:
			t.Fatalf("a listener-independent alias was notified: old=%q new=%q", event.old.String, event.new.String)
		default:
		}
	})

	t.Run("explicit alias is not notified", func(t *testing.T) {
		c, _ := newNCCore(t, "broker:\n  alias: myalias\n  listen: 127.0.0.1:7777\n", nil)
		alias := make(chan ncKeyEvent, 4)
		advertised := make(chan ncAdvEvent, 4)
		ncSubscribeKey(c, "broker.alias", alias)
		ncSubscribeAdvertised(c, advertised)

		ncSet(t, c, "broker.listen", stringValue("127.0.0.1:8888"))

		// The advertised notification is enqueued after the alias one, so
		// receiving it proves a stray alias notification would already have
		// been delivered.
		ncWaitAdvertised(t, advertised)
		select {
		case event := <-alias:
			t.Fatalf("an unchanged explicit alias was notified: old=%q new=%q", event.old.String, event.new.String)
		default:
		}
	})
}

// TestConfigNotificationReloadAdvertised checks that an adopted reload of a
// listen-group key notifies the advertised-address subscribers.
func TestConfigNotificationReloadAdvertised(t *testing.T) {
	c, path := newNCCore(t, "broker:\n  listen: 127.0.0.1:7777\n", nil)
	changes := make(chan ncAdvEvent, 4)
	ncSubscribeAdvertised(c, changes)

	ncWriteConfig(t, path, "broker:\n  listen: 127.0.0.1:8888\n")
	c.rescanOnce()

	event := ncWaitAdvertised(t, changes)
	ncRequireAddrList(t, event.old, []AdvertisedAddr{{Kind: AdvertisedKindDirect, Addr: "127.0.0.1:7777"}}, "notification old list")
	ncRequireAddrList(t, event.new, []AdvertisedAddr{{Kind: AdvertisedKindDirect, Addr: "127.0.0.1:8888"}}, "notification new list")
}

// TestConfigNotificationReloadKey checks that an adopted reloaded value notifies
// its key subscribers.
func TestConfigNotificationReloadKey(t *testing.T) {
	c, path := newNCCore(t, "broker:\n  listen: 127.0.0.1:7777\n  public: false\n", nil)
	public := make(chan ncKeyEvent, 4)
	ncSubscribeKey(c, "broker.public", public)

	ncWriteConfig(t, path, "broker:\n  listen: 127.0.0.1:7777\n  public: true\n")
	c.rescanOnce()

	event := ncWaitKey(t, public)
	if event.old.Bool || !event.new.Bool {
		t.Fatalf("public notification old/new = %v/%v, want false/true", event.old.Bool, event.new.Bool)
	}
}

// TestConfigNotificationReloadUnchangedIsSilent checks that a reload changing no
// value notifies neither keys nor advertised addresses.
func TestConfigNotificationReloadUnchangedIsSilent(t *testing.T) {
	c, path := newNCCore(t, "broker:\n  listen: 127.0.0.1:7777\n  public: false\n", nil)
	public := make(chan ncKeyEvent, 4)
	advertised := make(chan ncAdvEvent, 4)
	ncSubscribeKey(c, "broker.public", public)
	ncSubscribeAdvertised(c, advertised)

	ncWriteConfig(t, path, "# no value changed\nbroker:\n  listen: 127.0.0.1:7777\n  public: false\n")
	c.rescanOnce()
	ncDrain(t, c)

	select {
	case event := <-public:
		t.Fatalf("a reload with no change notified broker.public: old=%+v new=%+v", event.old, event.new)
	default:
	}
	select {
	case event := <-advertised:
		t.Fatalf("a reload with an unchanged address list notified the subscribers: %+v", event)
	default:
	}
}

// TestConfigNotificationReevaluateAdvertised checks that periodic
// re-enumeration notifies a changed list and not an unchanged one.
func TestConfigNotificationReevaluateAdvertised(t *testing.T) {
	routes := &ncRoutes{}
	routes.set(ncAddr(t, "192.0.2.10"))
	c, _ := newNCCore(t, "broker:\n  listen: :17443\n", routes)
	changes := make(chan ncAdvEvent, 4)
	ncSubscribeAdvertised(c, changes)

	c.reevaluateAdvertised()
	ncDrain(t, c)
	select {
	case event := <-changes:
		t.Fatalf("an unchanged re-enumerated list was notified: %+v", event)
	default:
	}

	routes.set(ncAddr(t, "192.0.2.20"))
	c.reevaluateAdvertised()
	event := ncWaitAdvertised(t, changes)
	ncRequireAddrList(t, event.old, []AdvertisedAddr{{Kind: AdvertisedKindDirect, Addr: "192.0.2.10:17443"}}, "notification old list")
	ncRequireAddrList(t, event.new, []AdvertisedAddr{{Kind: AdvertisedKindDirect, Addr: "192.0.2.20:17443"}}, "notification new list")
}

// relaySetBody has one registering entry, one non-registering entry with an
// absent register field, an unknown section and comments to preserve.
const relaySetBody = `# top comment
broker:
  listen: 127.0.0.1:7777
relays:
  home:
    address: Relay.Example.Net.:17444 # the relay host
    api_key: ` + relayTestSecret + `
  backup:
    address: backup.example.net:17446
    api_key: ` + relayTestSecret + `
    trust_self_signed: false
    register: false
extra:
  keep: value
`

// newEmbeddedSetCore builds an embedded core, loads it with persistDir and
// installs it, so the exported Set runs against it.
func newEmbeddedSetCore(t *testing.T, persistDir string) *core {
	t.Helper()
	logger := slog.New(&recordHandler{})
	c := newEmbeddedTestCore(t, logger)
	if err := c.loadEmbedded(EmbeddedOptions{PersistDir: persistDir, Logger: logger}); err != nil {
		t.Fatalf("loadEmbedded() error = %v", err)
	}
	installCoreForTest(t, c)
	return c
}

// TestEmbeddedSetRefusesFixedKeys checks that Set refuses each address and
// local socket key of an embedded Broker with ErrEmbeddedFixed and the design's
// text, leaving memory and every file untouched.
func TestEmbeddedSetRefusesFixedKeys(t *testing.T) {
	c := newEmbeddedSetCore(t, "")
	writes := 0
	c.writeFile = func(string, []byte, Mode) error {
		writes++
		return errors.New("an in-memory embedded Broker writes no file")
	}
	before := All()

	for _, key := range embeddedFixedKeys {
		_, err := Set(Actor{Account: "ana", Agent: "hostA/ana"}, key, embeddedFixedValue(key))
		if !errors.Is(err, ErrEmbeddedFixed) {
			t.Fatalf("Set(%s) error = %v, want ErrEmbeddedFixed", key, err)
		}
		want := ErrEmbeddedFixed.Error() + "; " + key + " cannot be set"
		if err.Error() != want {
			t.Errorf("Set(%s) error text = %q, want %q", key, err.Error(), want)
		}
	}

	if writes != 0 {
		t.Errorf("Set called the write seam %d times, want 0", writes)
	}
	after := All()
	if !slices.EqualFunc(before, after, func(a, b Entry) bool { return a.Key == b.Key && valueEqual(a.Value, b.Value) }) {
		t.Errorf("the configuration changed after the refused Sets")
	}
}

// TestEmbeddedSetRefusesStaticKey checks that Set still refuses the
// pre-provisioned static key with ErrSecretKey on an embedded Broker.
func TestEmbeddedSetRefusesStaticKey(t *testing.T) {
	newEmbeddedSetCore(t, "")

	_, err := Set(Actor{}, "pairing.static_key", secretValue("abcdefghijklmnop"))
	if !errors.Is(err, ErrSecretKey) {
		t.Fatalf("Set(pairing.static_key) error = %v, want ErrSecretKey", err)
	}
	if errors.Is(err, ErrEmbeddedFixed) {
		t.Errorf("Set(pairing.static_key) matches ErrEmbeddedFixed, want only ErrSecretKey")
	}
	if v, err := Get("pairing.static_key"); err != nil || v.SecretIsSet {
		t.Errorf("Get(pairing.static_key) = %+v, %v; want the key unset", v, err)
	}
}

// TestEmbeddedSetInMemoryCommitsWithoutFile checks that an in-memory Set
// commits in memory, notifies the subscriber and touches no file.
func TestEmbeddedSetInMemoryCommitsWithoutFile(t *testing.T) {
	c := newEmbeddedSetCore(t, "")
	c.writeFile = func(string, []byte, Mode) error {
		t.Error("an in-memory embedded Broker must write no file")
		return errors.New("no file")
	}
	c.readFile = func(string) ([]byte, error) {
		t.Error("an in-memory embedded Broker must read no file")
		return nil, errors.New("no file")
	}

	notified := make(chan Value, 1)
	Subscribe("broker.alias", func(_, new Value) { notified <- new })

	if _, err := Set(Actor{}, "broker.alias", stringValue("mine")); err != nil {
		t.Fatalf("Set(broker.alias) error = %v", err)
	}
	if v, err := Get("broker.alias"); err != nil || v.String != "mine" {
		t.Errorf("Get(broker.alias) = %+v, %v; want mine", v, err)
	}
	select {
	case v := <-notified:
		if v.String != "mine" {
			t.Errorf("notification value = %+v, want mine", v)
		}
	case <-time.After(eventTimeout):
		t.Fatal("no broker.alias notification arrived")
	}
	if got := ConfigDigest(); got != "" {
		t.Errorf("ConfigDigest() = %q, want empty", got)
	}
}

// TestEmbeddedSetPersistDirWritesFile checks that a Set with a persistence
// directory writes P/config.yaml and a later load reads the value back.
func TestEmbeddedSetPersistDirWritesFile(t *testing.T) {
	installCoreForTest(t, nil)
	t.Cleanup(Close)

	p := t.TempDir()
	logger := slog.New(&recordHandler{})
	if err := LoadEmbedded(EmbeddedOptions{PersistDir: p, Logger: logger}); err != nil {
		t.Fatalf("LoadEmbedded() error = %v", err)
	}
	if _, err := Set(Actor{Account: "ana"}, "broker.public", boolValue(true)); err != nil {
		t.Fatalf("Set(broker.public) error = %v", err)
	}
	if v, err := Get("broker.public"); err != nil || !v.Bool {
		t.Errorf("Get(broker.public) = %+v, %v; want true", v, err)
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
	stored, err := parseConfigFile(data)
	if err != nil {
		t.Fatalf("parseConfigFile() error = %v", err)
	}
	if !stored.present["broker.public"] || !stored.values["broker.public"].Bool {
		t.Errorf("the stored broker.public = %+v, present %v; want true", stored.values["broker.public"], stored.present["broker.public"])
	}
	if got := ConfigDigest(); got != "" {
		t.Errorf("ConfigDigest() after Set = %q, want empty", got)
	}

	Close()
	if err := LoadEmbedded(EmbeddedOptions{PersistDir: p, Logger: logger}); err != nil {
		t.Fatalf("second LoadEmbedded() error = %v", err)
	}
	if v, err := Get("broker.public"); err != nil || !v.Bool {
		t.Errorf("Get(broker.public) after reloading = %+v, %v; want true", v, err)
	}
}

// TestEmbeddedSetDoesNotAdoptExternalChange checks that a change another writer
// makes to the persistence directory's file during the run is not adopted by a
// later Set.
func TestEmbeddedSetDoesNotAdoptExternalChange(t *testing.T) {
	installCoreForTest(t, nil)
	t.Cleanup(Close)

	p := t.TempDir()
	logger := slog.New(&recordHandler{})
	if err := LoadEmbedded(EmbeddedOptions{PersistDir: p, Logger: logger}); err != nil {
		t.Fatalf("LoadEmbedded() error = %v", err)
	}
	if v, err := Get("broker.public"); err != nil || v.Bool {
		t.Fatalf("Get(broker.public) = %+v, %v; want the default false", v, err)
	}

	if err := os.WriteFile(filepath.Join(p, "config.yaml"), []byte("broker:\n  public: true\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Set(Actor{}, "broker.alias", stringValue("mine")); err != nil {
		t.Fatalf("Set(broker.alias) error = %v", err)
	}
	if v, err := Get("broker.public"); err != nil || v.Bool {
		t.Errorf("Set adopted the external broker.public: %+v, %v; want false", v, err)
	}
}

// TestEmbeddedSetAddressCheckIntervalStartsNoTicker checks that setting the
// address check interval on an embedded Broker starts no address ticker.
func TestEmbeddedSetAddressCheckIntervalStartsNoTicker(t *testing.T) {
	c := newEmbeddedSetCore(t, "")

	if _, err := Set(Actor{}, "broker.address_check_interval", durationValue(2*time.Minute)); err != nil {
		t.Fatalf("Set(broker.address_check_interval) error = %v", err)
	}
	if c.addrTicker != nil || c.addrTickerDone != nil {
		t.Fatalf("addrTicker = %v, addrTickerDone = %v after Set, want both nil", c.addrTicker, c.addrTickerDone)
	}
}

// newEmbeddedAliasCore builds an in-memory embedded core with the given
// hostname and account lookup and loads it, without publishing it. The uid
// comes from the euid seam.
func newEmbeddedAliasCore(t *testing.T, hostname string, accountName func() (string, error), logger *slog.Logger) *core {
	t.Helper()
	c := newCore()
	c.mode = ModeEmbedded
	c.logger = logger
	c.hostname = func() (string, error) { return hostname, nil }
	c.accountName = accountName
	c.euid = func() int { return 4321 }
	c.now = func() time.Time { return time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC) }
	t.Cleanup(c.close)
	if err := c.loadEmbedded(EmbeddedOptions{Logger: logger}); err != nil {
		t.Fatalf("loadEmbedded() error = %v", err)
	}
	return c
}

// waitAliasNotification waits for one broker.alias notification and returns its
// value.
func waitAliasNotification(t *testing.T, ch <-chan Value) string {
	t.Helper()
	select {
	case v := <-ch:
		return v.String
	case <-time.After(eventTimeout):
		t.Fatal("no broker.alias notification arrived")
		return ""
	}
}

// waitNotificationBarrier sets another subscribed key and waits for its
// notification. The queue is ordered, so once it arrives no notification
// enqueued before it is still pending.
func waitNotificationBarrier(t *testing.T) {
	t.Helper()
	arrived := make(chan struct{}, 1)
	Subscribe("log.level", func(_, _ Value) { arrived <- struct{}{} })
	if _, err := Set(Actor{}, "log.level", stringValue("debug")); err != nil {
		t.Fatalf("Set(log.level) error = %v", err)
	}
	select {
	case <-arrived:
	case <-time.After(eventTimeout):
		t.Fatal("the barrier notification did not arrive")
	}
}

// TestREQEmbeddedBroker014_SetLocalFingerprintAddsSuffix checks that an
// embedded Broker's default alias gains the fingerprint suffix, changes with a
// new fingerprint, and notifies its broker.alias subscriber once per change.
func TestREQEmbeddedBroker014_SetLocalFingerprintAddsSuffix(t *testing.T) {
	logger := slog.New(&recordHandler{})
	c := newEmbeddedAliasCore(t, "runner1", func() (string, error) { return "ci", nil }, logger)
	installCoreForTest(t, c)

	if v, err := Get("broker.alias"); err != nil || v.String != "runner1.ci" {
		t.Fatalf("Get(broker.alias) before the fingerprint = %+v, %v; want runner1.ci", v, err)
	}

	notified := make(chan Value, 4)
	Subscribe("broker.alias", func(_, new Value) { notified <- new })

	SetLocalFingerprint([32]byte{0x3f, 0x9a, 0x2c})
	if got := waitAliasNotification(t, notified); got != "runner1.ci-3f9a2c" {
		t.Fatalf("first notification = %q, want runner1.ci-3f9a2c", got)
	}
	if v, err := Get("broker.alias"); err != nil || v.String != "runner1.ci-3f9a2c" {
		t.Fatalf("Get(broker.alias) after the fingerprint = %+v, %v; want runner1.ci-3f9a2c", v, err)
	}

	SetLocalFingerprint([32]byte{0x3f, 0x9a, 0x2d})
	if got := waitAliasNotification(t, notified); got != "runner1.ci-3f9a2d" {
		t.Fatalf("second notification = %q, want runner1.ci-3f9a2d", got)
	}
	waitNotificationBarrier(t)
	select {
	case v := <-notified:
		t.Fatalf("an unexpected extra notification arrived with %q", v.String)
	default:
	}
}

// TestREQEmbeddedBroker014_ExplicitAliasIsKept checks that a configured alias
// is kept whole and notifies nobody when SetLocalFingerprint runs.
func TestREQEmbeddedBroker014_ExplicitAliasIsKept(t *testing.T) {
	logger := slog.New(&recordHandler{})
	c := newEmbeddedAliasCore(t, "runner1", func() (string, error) { return "ci", nil }, logger)
	installCoreForTest(t, c)

	if _, err := Set(Actor{}, "broker.alias", stringValue("pinned")); err != nil {
		t.Fatalf("Set(broker.alias) error = %v", err)
	}
	notified := make(chan Value, 1)
	Subscribe("broker.alias", func(_, new Value) { notified <- new })

	SetLocalFingerprint([32]byte{0x3f, 0x9a, 0x2c})
	waitNotificationBarrier(t)
	select {
	case v := <-notified:
		t.Fatalf("SetLocalFingerprint notified the explicit alias with %q", v.String)
	default:
	}
	if v, err := Get("broker.alias"); err != nil || v.String != "pinned" {
		t.Fatalf("Get(broker.alias) = %+v, %v; want the explicit pinned alias", v, err)
	}
}

// TestREQEmbeddedBroker014_DefaultAliasAccountPart checks the account part of
// the embedded default alias: the account name for root too, and the uid with
// one Warn line when the lookup fails.
func TestREQEmbeddedBroker014_DefaultAliasAccountPart(t *testing.T) {
	t.Run("root uses the user form", func(t *testing.T) {
		logger := slog.New(&recordHandler{})
		c := newEmbeddedAliasCore(t, "runner1", func() (string, error) { return "root", nil }, logger)
		installCoreForTest(t, c)

		SetLocalFingerprint([32]byte{0x3f, 0x9a, 0x2c})
		if v, err := Get("broker.alias"); err != nil || v.String != "runner1.root-3f9a2c" {
			t.Fatalf("Get(broker.alias) = %+v, %v; want runner1.root-3f9a2c", v, err)
		}
	})

	t.Run("a failed lookup uses the uid with one Warn", func(t *testing.T) {
		h := &recordHandler{}
		logger := slog.New(h)
		c := newEmbeddedAliasCore(t, "runner1", func() (string, error) {
			return "", errors.New("account database unavailable")
		}, logger)
		installCoreForTest(t, c)

		before := len(h.snapshot())
		SetLocalFingerprint([32]byte{0x3f, 0x9a, 0x2c})
		want := "runner1.4321-3f9a2c"
		if v, err := Get("broker.alias"); err != nil || v.String != want {
			t.Fatalf("Get(broker.alias) = %+v, %v; want %s", v, err, want)
		}
		warns := 0
		for _, r := range h.snapshot()[before:] {
			if r.Level == slog.LevelWarn {
				warns++
			}
		}
		if warns != 1 {
			t.Fatalf("Warn lines during SetLocalFingerprint = %d, want 1", warns)
		}
	})
}

// TestIgnoredRelaysSectionReload checks that adding the relays section on a
// configuration reload writes the Warn line once and sets the path, removing it
// clears the path, and neither changes the entries or the relays digest.
func TestIgnoredRelaysSectionReload(t *testing.T) {
	c, configPath, relaysPath := newRelaysFileCore(t)
	writeRelaysTestFile(t, configPath, "broker:\n  listen: 127.0.0.1:7777\n")
	writeRelaysTestFile(t, relaysPath, relaysFileHomeBody())
	if err := c.load(ModeUser, ""); err != nil {
		t.Fatalf("load() error = %v", err)
	}
	installCoreForTest(t, c)
	beforeEntries := Relays()
	beforeDigest := RelaysDigest()

	rec := &recordHandler{}
	c.mu.Lock()
	c.logger = slog.New(rec)
	c.mu.Unlock()

	writeRelaysTestFile(t, configPath, "broker:\n  listen: 127.0.0.1:7777\nrelays:\n  legacy:\n    address: legacy.example.net:17444\n    api_key: "+relayTestSecret+"\n")
	c.rescanOnce()
	if got := IgnoredRelaysSection(); got != configPath {
		t.Errorf("IgnoredRelaysSection() after adding the section = %q, want %q", got, configPath)
	}
	if n := countIgnoredWarnings(rec.snapshot(), relaysPath); n != 1 {
		t.Errorf("%d Warn lines after adding the section, want 1", n)
	}

	writeRelaysTestFile(t, configPath, "broker:\n  listen: 127.0.0.1:7777\n")
	c.rescanOnce()
	if got := IgnoredRelaysSection(); got != "" {
		t.Errorf("IgnoredRelaysSection() after removing the section = %q, want empty", got)
	}
	if n := countIgnoredWarnings(rec.snapshot(), relaysPath); n != 1 {
		t.Errorf("%d Warn lines after removing the section, want still 1", n)
	}
	if got := Relays(); !relaysEqual(got, beforeEntries) {
		t.Errorf("entries changed from %+v to %+v", beforeEntries, got)
	}
	if got := RelaysDigest(); got != beforeDigest {
		t.Errorf("RelaysDigest() changed from %q to %q", beforeDigest, got)
	}
}

// TestInvalidRelaysFileReloadKeeps checks that a reload of an invalid relays.yaml
// keeps every current entry.
func TestInvalidRelaysFileReloadKeeps(t *testing.T) {
	invalid := "relays:\n  home:\n    address: \"bad!host:17444\"\n    api_key: " + relayTestSecret + "\n"
	c, configPath, relaysPath := newRelaysFileCore(t)
	writeRelaysTestFile(t, configPath, "broker:\n  listen: 127.0.0.1:7777\n")
	writeRelaysTestFile(t, relaysPath, relaysFileHomeBody())
	if err := c.load(ModeUser, ""); err != nil {
		t.Fatalf("load() error = %v", err)
	}
	before := relaysWithLock(c)

	writeRelaysTestFile(t, relaysPath, invalid)
	c.rescanOnce()
	after := relaysWithLock(c)
	if !relaysEqual(after, before) {
		t.Fatalf("entries changed from %+v to %+v", before, after)
	}
}

// TestRelaysFileReloadAdopts checks that a hand edit of relays.yaml, creating the
// missing file included, adopts the change, writes one audit record per changed
// relay key, notifies once, and moves the relays digest to the new bytes.
func TestRelaysFileReloadAdopts(t *testing.T) {
	c, configPath, relaysPath := newRelaysFileCore(t)
	writeRelaysTestFile(t, configPath, "broker:\n  listen: 127.0.0.1:7777\n")
	if err := c.load(ModeUser, ""); err != nil {
		t.Fatalf("load() error = %v", err)
	}
	installCoreForTest(t, c)
	beforeDigest := RelaysDigest()

	changes := make(chan []RelayEntry, 4)
	SubscribeRelays(func(old, new []RelayEntry) { changes <- new })

	writeRelaysTestFile(t, relaysPath, relaysFileHomeBody())
	c.rescanOnce()

	select {
	case next := <-changes:
		if len(next) != 1 || next[0].Name != "home" {
			t.Fatalf("notification = %+v, want the home entry", next)
		}
	case <-time.After(eventTimeout):
		t.Fatal("no relay notification arrived")
	}
	ncDrain(t, c)

	records := relayChangedEvents(t, c)
	for _, field := range []string{"address", "register", "trust_self_signed"} {
		if _, ok := records["relays.home."+field]; !ok {
			t.Errorf("no config_file_changed record for relays.home.%s: %v", field, records)
		}
	}
	if got, want := RelaysDigest(), digestString(readRelaysTestFile(t, relaysPath)); got != want {
		t.Errorf("RelaysDigest() = %q, want %q", got, want)
	}
	if beforeDigest == RelaysDigest() {
		t.Error("RelaysDigest() did not change after the file was created")
	}
	select {
	case extra := <-changes:
		t.Errorf("a second relay notification arrived: %+v", extra)
	default:
	}
}

// TestConfigEditLeavesRelays checks that a configuration file edit changes no
// relay entry and leaves the relays digest as it was.
func TestConfigEditLeavesRelays(t *testing.T) {
	c, configPath, relaysPath := newRelaysFileCore(t)
	writeRelaysTestFile(t, configPath, "broker:\n  public: false\n")
	writeRelaysTestFile(t, relaysPath, relaysFileHomeBody())
	if err := c.load(ModeUser, ""); err != nil {
		t.Fatalf("load() error = %v", err)
	}
	installCoreForTest(t, c)
	beforeEntries := Relays()
	beforeDigest := RelaysDigest()

	writeRelaysTestFile(t, configPath, "broker:\n  public: true\n")
	c.rescanOnce()
	ncDrain(t, c)

	if !relaysEqual(Relays(), beforeEntries) {
		t.Errorf("entries changed from %+v to %+v after a config edit", beforeEntries, Relays())
	}
	if got := RelaysDigest(); got != beforeDigest {
		t.Errorf("RelaysDigest() changed from %q to %q after a config edit", beforeDigest, got)
	}
}

// TestSetNamesRelaysFile checks that a relay key's Set refusal names relays.yaml
// and that a Set of another key keeps an ignored relays section in the
// configuration file.
func TestSetNamesRelaysFile(t *testing.T) {
	c, configPath, relaysPath := newRelaysFileCore(t)
	writeRelaysTestFile(t, configPath, "# keep me\nbroker:\n  public: false\nrelays:\n  legacy:\n    address: legacy.example.net:17444\n    api_key: "+relayTestSecret+"\n")
	writeRelaysTestFile(t, relaysPath, relaysFileHomeBody())
	if err := c.load(ModeUser, ""); err != nil {
		t.Fatalf("load() error = %v", err)
	}
	installCoreForTest(t, c)

	_, err := Set(Actor{}, "relays.home.register", boolValue(false))
	if !errors.Is(err, ErrRelayEntryReadOnly) {
		t.Fatalf("Set(relays.home.register) error = %v, want ErrRelayEntryReadOnly", err)
	}
	if want := relayRefusalText(relaysPath, "home", false); err.Error() != want {
		t.Errorf("refusal = %q, want %q", err.Error(), want)
	}

	relaysBefore := readRelaysTestFile(t, relaysPath)
	if _, err := Set(Actor{}, "broker.public", boolValue(true)); err != nil {
		t.Fatalf("Set(broker.public) error = %v", err)
	}
	ncDrain(t, c)
	configAfter := string(readRelaysTestFile(t, configPath))
	if !strings.Contains(configAfter, "relays:") || !strings.Contains(configAfter, "legacy:") {
		t.Errorf("Set removed the ignored relays section:\n%s", configAfter)
	}
	if got := readRelaysTestFile(t, relaysPath); !bytes.Equal(got, relaysBefore) {
		t.Error("Set wrote relays.yaml")
	}
}

// TestRelaysReloadAuditRecordsAPIKeyEnv checks the config_file_changed records
// for an entry that changes between api_key and api_key_env, changes variable,
// or is added and removed while naming a variable. The resolved key value stays
// the same, so only the variable field changes; env to key with the same key
// writes exactly one record carrying only the old variable.
func TestRelaysReloadAuditRecordsAPIKeyEnv(t *testing.T) {
	const (
		varA = "PEERS_KEY_HOME"
		varB = "PEERS_KEY_OTHER"
		varC = "PEERS_KEY_OFFICE"
	)
	key := relayTestSecret
	setRelayLookup(t, func(name string) (string, bool) {
		switch name {
		case varA, varB, varC:
			return key, true
		}
		return "", false
	})
	entry := func(name, address, field string) string {
		return "  " + name + ":\n    address: " + address + "\n    " + field + "\n"
	}
	homeKey := "relays:\n" + entry("home", "relay.example.net:17444", "api_key: "+key)
	homeEnvA := "relays:\n" + entry("home", "relay.example.net:17444", "api_key_env: "+varA)
	homeEnvB := "relays:\n" + entry("home", "relay.example.net:17444", "api_key_env: "+varB)
	officeEnv := entry("office", "office.example.net:17445", "api_key_env: "+varC)
	homeOfficeKey := homeKey + officeEnv
	homeOfficeEnv := homeEnvA + officeEnv

	setup := func(t *testing.T, body string) (*core, string) {
		t.Helper()
		c, configPath := newRelayCore(t, body)
		return c, filepath.Join(filepath.Dir(configPath), "relays.yaml")
	}
	reload := func(t *testing.T, c *core, relaysPath, body string) map[string]Event {
		t.Helper()
		writeRelaysTestFile(t, relaysPath, body)
		c.rescanOnce()
		ncDrain(t, c)
		return relayChangedEvents(t, c)
	}

	t.Run("key to variable", func(t *testing.T) {
		c, path := setup(t, homeKey)
		records := reload(t, c, path, homeEnvA)
		if len(records) != 1 {
			t.Fatalf("records = %v, want one record for relays.home.api_key_env", records)
		}
		record, ok := records["relays.home.api_key_env"]
		if !ok {
			t.Fatalf("records = %v, want relays.home.api_key_env", records)
		}
		if record.Old != nil || record.New == nil || record.New.Kind != KindString || record.New.String != varA {
			t.Errorf("api_key_env record = %+v, want only new %q", record, varA)
		}
	})

	t.Run("variable to key with the same key", func(t *testing.T) {
		c, path := setup(t, homeEnvA)
		records := reload(t, c, path, homeKey)
		if len(records) != 1 {
			t.Fatalf("records = %v, want one record for relays.home.api_key_env", records)
		}
		record, ok := records["relays.home.api_key_env"]
		if !ok {
			t.Fatalf("records = %v, want relays.home.api_key_env", records)
		}
		if record.Old == nil || record.Old.Kind != KindString || record.Old.String != varA || record.New != nil {
			t.Errorf("api_key_env record = %+v, want only old %q and no new value", record, varA)
		}
	})

	t.Run("variable to another variable with the same key", func(t *testing.T) {
		c, path := setup(t, homeEnvA)
		records := reload(t, c, path, homeEnvB)
		if len(records) != 1 {
			t.Fatalf("records = %v, want one record for relays.home.api_key_env", records)
		}
		record, ok := records["relays.home.api_key_env"]
		if !ok {
			t.Fatalf("records = %v, want relays.home.api_key_env", records)
		}
		if record.Old == nil || record.Old.String != varA || record.New == nil || record.New.String != varB {
			t.Errorf("api_key_env record = %+v, want old %q and new %q", record, varA, varB)
		}
	})

	t.Run("added entry naming a variable", func(t *testing.T) {
		c, path := setup(t, homeKey)
		records := reload(t, c, path, homeOfficeKey)
		if len(records) != 5 {
			t.Fatalf("%d records, want 5 for the added entry: %v", len(records), records)
		}
		record, ok := records["relays.office.api_key_env"]
		if !ok {
			t.Fatalf("records = %v, want relays.office.api_key_env", records)
		}
		if record.Old != nil || record.New == nil || record.New.String != varC {
			t.Errorf("added api_key_env record = %+v, want only new %q", record, varC)
		}
	})

	t.Run("removed entry naming a variable", func(t *testing.T) {
		c, path := setup(t, homeOfficeEnv)
		records := reload(t, c, path, homeEnvA)
		if len(records) != 5 {
			t.Fatalf("%d records, want 5 for the removed entry: %v", len(records), records)
		}
		record, ok := records["relays.office.api_key_env"]
		if !ok {
			t.Fatalf("records = %v, want relays.office.api_key_env", records)
		}
		if record.Old == nil || record.Old.String != varC || record.New != nil {
			t.Errorf("removed api_key_env record = %+v, want only old %q", record, varC)
		}
	})
}
