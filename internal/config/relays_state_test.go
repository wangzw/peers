package config

import (
	"bytes"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/relayaddr"
)

// newRelayLoadCore builds a core confined to a temporary home with the runtime
// and data checks replaced, and writes body as its configuration file without
// loading it.
func newRelayLoadCore(t *testing.T, body string) (*core, string) {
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
	t.Cleanup(c.close)
	return c, path
}

func newRelayCore(t *testing.T, body string) (*core, string) {
	t.Helper()
	c, path := newRelayLoadCore(t, body)
	if err := c.load(ModeUser, ""); err != nil {
		t.Fatalf("load() error = %v", err)
	}
	return c, path
}

func relayHomeConfig(apiKey string) string {
	return `
broker:
  listen: 127.0.0.1:7777
relays:
  home:
    address: Relay.Example.Net.:17444
    api_key: ` + apiKey + `
    trust_self_signed: true
`
}

func mustPanic(t *testing.T, what string, fn func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Fatalf("%s did not panic", what)
		}
	}()
	fn()
}

// TestRelaysLoadedValues checks that a loaded configuration gives the entries in
// file order with their stored forms and that Get, All, Secret and HasRelayKey
// read them.
func TestRelaysLoadedValues(t *testing.T) {
	body := `
broker:
  listen: 127.0.0.1:7777
relays:
  home:
    address: Relay.Example.Net.:17444
    api_key: ` + relayTestSecret + `
    trust_self_signed: true
  backup:
    address: 192.0.2.10:17445
    api_key: ` + relayTestSecret + `
    register: false
`
	c, _ := newRelayCore(t, body)
	installCoreForTest(t, c)

	entries := Relays()
	if len(entries) != 2 {
		t.Fatalf("Relays() returned %d entries, want 2", len(entries))
	}
	home := entries[0]
	if home.Name != "home" || home.Address != "relay.example.net:17444" || home.APIKey != relayTestSecret {
		t.Fatalf("first entry = %+v, want home with the canonical address", home)
	}
	if !home.TrustSelfSigned {
		t.Fatal("home trust_self_signed = false, want true")
	}
	if !home.Register {
		t.Fatal("home register = false, want the default true")
	}
	backup := entries[1]
	if backup.Name != "backup" || backup.Register {
		t.Fatalf("second entry = %+v, want backup with register false", backup)
	}

	for _, tc := range []struct {
		key  string
		kind ValueKind
		want string
	}{
		{"relays.home.address", KindString, "relay.example.net:17444"},
	} {
		v, err := Get(tc.key)
		if err != nil || v.Kind != tc.kind || v.String != tc.want {
			t.Errorf("Get(%s) = %+v, %v; want %+v", tc.key, v, err, tc.want)
		}
	}
	key, err := Get("relays.home.api_key")
	if err != nil || key.Kind != KindSecret || !key.SecretIsSet || key.String != "" {
		t.Fatalf("Get(api_key) = %+v, %v; want a set secret without its value", key, err)
	}
	register, err := Get("relays.home.register")
	if err != nil || register.Kind != KindBool || !register.Bool {
		t.Fatalf("Get(home.register) = %+v, %v; want true", register, err)
	}
	if v, err := Get("relays.home.trust_self_signed"); err != nil || v.Kind != KindBool || !v.Bool {
		t.Fatalf("Get(home.trust_self_signed) = %+v, %v; want true", v, err)
	}
	if v, err := Get("relays.backup.register"); err != nil || v.Bool {
		t.Fatalf("Get(backup.register) = %+v, %v; want false", v, err)
	}

	all := All()
	if want := len(keyTable) + 4*len(entries); len(all) != want {
		t.Fatalf("All returned %d entries, want %d", len(all), want)
	}
	byKey := make(map[string]Entry, len(all))
	for i, e := range all {
		byKey[e.Key] = e
		if i > 0 && all[i-1].Key >= e.Key {
			t.Fatalf("All is not sorted: %q before %q", all[i-1].Key, e.Key)
		}
	}
	for _, key := range []string{"relays.home.address", "relays.home.api_key", "relays.home.register", "relays.home.trust_self_signed", "relays.backup.address"} {
		if _, ok := byKey[key]; !ok {
			t.Errorf("All does not hold %s", key)
		}
	}
	if got := byKey["relays.home.api_key"]; got.Value.Kind != KindSecret || !got.Value.SecretIsSet || got.Value.String != "" {
		t.Errorf("All api_key = %+v, want a set secret without its value", got.Value)
	}

	if got := Secret("relays.home.api_key"); got != "" {
		t.Errorf("Secret(relay api_key) = %q, want the empty string", got)
	}

	if !HasRelayKey("Relay.Example.Net.:17444") {
		t.Error("HasRelayKey did not accept another spelling of the canonical address")
	}
	if !HasRelayKey("192.0.2.10:17445") {
		t.Error("HasRelayKey did not find the second relay")
	}
	if HasRelayKey("other.example:1234") {
		t.Error("HasRelayKey found an address no entry has")
	}
	if HasRelayKey("not a host") {
		t.Error("HasRelayKey accepted an address that cannot be canonicalized")
	}
}

// TestRelaysBeforeLoadAndAfterClose checks the exported functions in the
// unloaded state and after Close.
func TestRelaysBeforeLoadAndAfterClose(t *testing.T) {
	t.Run("before Load", func(t *testing.T) {
		installCoreForTest(t, nil)
		if Relays() != nil {
			t.Error("Relays() before Load did not return nil")
		}
		if HasRelayKey("relay.example.net:17444") {
			t.Error("HasRelayKey before Load did not return false")
		}
		SetLocalFingerprint(testFingerprint(1))
		mustPanic(t, "SubscribeRelays before Load", func() {
			SubscribeRelays(func(old, new []RelayEntry) {})
		})
	})

	t.Run("after Close", func(t *testing.T) {
		c, _ := newRelayCore(t, relayHomeConfig(relayTestSecret))
		installCoreForTest(t, c)
		SetLocalFingerprint(testFingerprint(1))
		before := copyAddresses(c.advertised)

		Close()

		if Relays() != nil {
			t.Error("Relays() after Close did not return nil")
		}
		if HasRelayKey("relay.example.net:17444") {
			t.Error("HasRelayKey after Close did not return false")
		}
		SetLocalFingerprint(testFingerprint(2))
		if !sameAddresses(before, c.advertised) {
			t.Errorf("SetLocalFingerprint after Close changed the advertised list from %v to %v", before, c.advertised)
		}
		mustPanic(t, "SubscribeRelays after Close", func() {
			SubscribeRelays(func(old, new []RelayEntry) {})
		})
	})
}

// TestSubscribeRelaysRefusesNil checks that SubscribeRelays refuses a nil
// callback on a loaded configuration.
func TestSubscribeRelaysRefusesNil(t *testing.T) {
	c, _ := newRelayCore(t, relayHomeConfig(relayTestSecret))
	installCoreForTest(t, c)

	if got := panicText(t, func() { SubscribeRelays(nil) }); !strings.Contains(got, "nil callback") {
		t.Fatalf("panic = %q, want it to name the nil callback", got)
	}
}

// TestRelaysLoadRefusesInvalid checks that Load refuses each invalid relay entry
// without putting its API key in the error text.
func TestRelaysLoadRefusesInvalid(t *testing.T) {
	entry := func(fields string) string {
		return "\nrelays:\n  home:\n" + fields
	}
	five := "\nrelays:\n"
	for _, name := range []string{"one", "two", "three", "four", "five"} {
		five += "  " + name + ":\n    address: " + name + ".example.net:17444\n    api_key: " + relayTestSecret + "\n"
	}
	for _, tc := range []struct {
		name    string
		body    string
		tooMany bool
		names   []string
	}{
		{name: "no address", body: entry("    api_key: " + relayTestSecret + "\n"), names: []string{"relays.home.address"}},
		{name: "no key", body: entry("    address: relay.example.net:17444\n"), names: []string{"relays.home.api_key"}},
		{name: "empty key", body: entry("    address: relay.example.net:17444\n    api_key: \"\"\n"), names: []string{"relays.home.api_key"}},
		{name: "bad address", body: entry("    address: \"bad!host:17444\"\n    api_key: " + relayTestSecret + "\n"), names: []string{"relays.home.address"}},
		{name: "non-bool register", body: entry("    address: relay.example.net:17444\n    api_key: " + relayTestSecret + "\n    register: maybe\n"), names: []string{"relays.home.register"}},
		{name: "duplicate address", body: entry("    address: relay.example.net:17444\n    api_key: "+relayTestSecret+"\n") + "  backup:\n    address: Relay.Example.NET:17444\n    api_key: " + relayTestSecret + "\n", names: []string{"relays"}},
		{name: "five registering", body: five, tooMany: true, names: []string{"relays"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := newRelayLoadCore(t, tc.body)
			err := c.load(ModeUser, "")
			if err == nil {
				t.Fatal("Load accepted an invalid relay section")
			}
			if tc.tooMany {
				if !errors.Is(err, ErrTooManyRelayAddresses) {
					t.Errorf("error = %v, want ErrTooManyRelayAddresses", err)
				}
			} else if !errors.Is(err, ErrInvalidValue) {
				t.Errorf("error = %v, want ErrInvalidValue", err)
			}
			for _, name := range tc.names {
				if !strings.Contains(err.Error(), name) {
					t.Errorf("error does not name %q: %v", name, err)
				}
			}
			if strings.Contains(tc.body, relayTestSecret) && strings.Contains(err.Error(), relayTestSecret) {
				t.Error("the error text carries the relay API key")
			}
		})
	}
}

// TestRelayGetErrorsAndValidationPanics checks that Get distinguishes a missing
// entry from a malformed key and that Validate and Subscribe refuse relay keys.
func TestRelayGetErrorsAndValidationPanics(t *testing.T) {
	c, _ := newRelayCore(t, relayHomeConfig(relayTestSecret))
	installCoreForTest(t, c)

	_, err := Get("relays.missing.address")
	if !errors.Is(err, ErrUnknownRelay) {
		t.Fatalf("Get(missing entry) error = %v, want ErrUnknownRelay", err)
	}
	if errors.Is(err, ErrUnknownKey) {
		t.Fatal("the unknown-relay error matches ErrUnknownKey")
	}
	want := `relay entry "missing" does not exist; relay entries are added and removed in the configuration file ` + c.paths.ConfigFile + `, where their API key is set`
	if err.Error() != want {
		t.Errorf("unknown-relay text = %q, want %q", err.Error(), want)
	}

	for _, key := range []string{"relays.Home.address", "relays.home", "relays.home.color", "relays.home.address.extra"} {
		if _, err := Get(key); !errors.Is(err, ErrUnknownKey) {
			t.Errorf("Get(%q) error = %v, want ErrUnknownKey", key, err)
		}
	}

	mustPanic(t, "Validate on a relay key", func() {
		Validate("relays.home.address", func(old, new Value) error { return nil })
	})
	mustPanic(t, "Subscribe on a relay key", func() {
		Subscribe("relays.home.address", func(old, new Value) {})
	})
}

// relayChangedEvents returns the config_file_changed records of keyed relay keys.
func relayChangedEvents(t *testing.T, c *core) map[string]Event {
	t.Helper()
	events, err := c.readAudit(time.Time{})
	if err != nil {
		t.Fatalf("read audit: %v", err)
	}
	out := make(map[string]Event)
	for _, e := range events {
		if e.Event == EventConfigFileChanged && strings.HasPrefix(e.Key, "relays.") {
			if _, dup := out[e.Key]; dup {
				t.Fatalf("two config_file_changed records for %s", e.Key)
			}
			out[e.Key] = e
		}
	}
	return out
}

// TestRelaysReloadApiKeyAuditNoLeak checks that replacing an API key writes one
// record with only its key and that neither value reaches the audit log, the run
// log or an error.
func TestRelaysReloadApiKeyAuditNoLeak(t *testing.T) {
	oldKey := testRelayKey("old")
	newKey := testRelayKey("new")
	c, path := newRelayCore(t, relayHomeConfig(oldKey))
	installCoreForTest(t, c)
	var logs bytes.Buffer
	c.logger = slog.New(slog.NewTextHandler(&logs, nil))

	ncWriteConfig(t, path, relayHomeConfig(newKey))
	c.rescanOnce()

	records := relayChangedEvents(t, c)
	if len(records) != 1 {
		t.Fatalf("%d relay config_file_changed records, want 1: %v", len(records), records)
	}
	record, ok := records["relays.home.api_key"]
	if !ok {
		t.Fatalf("no record for relays.home.api_key: %v", records)
	}
	if record.Old != nil || record.New != nil {
		t.Errorf("the api_key record carries old/new: %+v", record)
	}
	if got := Relays(); len(got) != 1 || got[0].APIKey != newKey {
		t.Errorf("Relays() = %+v after the reload, want the new key", got)
	}

	data, err := os.ReadFile(c.paths.AuditLog)
	if err != nil {
		t.Fatalf("read audit file: %v", err)
	}
	for _, value := range []string{oldKey, newKey} {
		if bytes.Contains(data, []byte(value)) {
			t.Errorf("the audit file carries the API key %q", value)
		}
		if strings.Contains(logs.String(), value) {
			t.Errorf("the run log carries the API key %q", value)
		}
	}
}

// TestRelaysReloadAuditRecords checks the records of an added entry, a removed
// entry and a changed register field.
func TestRelaysReloadAuditRecords(t *testing.T) {
	homeOnly := `
relays:
  home:
    address: relay.example.net:17444
    api_key: ` + relayTestSecret + `
`
	homeAndOffice := `
relays:
  home:
    address: relay.example.net:17444
    api_key: ` + relayTestSecret + `
  office:
    address: office.example.net:17445
    api_key: ` + relayTestSecret + `
    register: false
`

	t.Run("added entry", func(t *testing.T) {
		c, path := newRelayCore(t, homeOnly)
		ncWriteConfig(t, path, homeAndOffice)
		c.rescanOnce()

		records := relayChangedEvents(t, c)
		for _, field := range []string{"address", "register", "trust_self_signed"} {
			record, ok := records["relays.office."+field]
			if !ok {
				t.Fatalf("no record for relays.office.%s: %v", field, records)
			}
			if record.Old != nil || record.New == nil {
				t.Errorf("added office %s record = %+v, want only new", field, record)
			}
		}
		key, ok := records["relays.office.api_key"]
		if !ok || key.Old != nil || key.New != nil {
			t.Errorf("added office api_key record = %+v, want only the key", key)
		}
		if len(records) != 4 {
			t.Errorf("%d records, want 4: %v", len(records), records)
		}
		if _, rebuilt := records["relays.home.address"]; rebuilt {
			t.Error("an unchanged home key wrote a record")
		}
	})

	t.Run("removed entry", func(t *testing.T) {
		c, path := newRelayCore(t, homeAndOffice)
		ncWriteConfig(t, path, homeOnly)
		c.rescanOnce()

		records := relayChangedEvents(t, c)
		for _, field := range []string{"address", "register", "trust_self_signed"} {
			record, ok := records["relays.office."+field]
			if !ok {
				t.Fatalf("no record for relays.office.%s: %v", field, records)
			}
			if record.Old == nil || record.New != nil {
				t.Errorf("removed office %s record = %+v, want only old", field, record)
			}
		}
		key, ok := records["relays.office.api_key"]
		if !ok || key.Old != nil || key.New != nil {
			t.Errorf("removed office api_key record = %+v, want only the key", key)
		}
		if len(records) != 4 {
			t.Errorf("%d records, want 4: %v", len(records), records)
		}
	})

	t.Run("changed register", func(t *testing.T) {
		c, path := newRelayCore(t, homeOnly)
		off := strings.Replace(homeOnly, "    api_key: "+relayTestSecret+"\n", "    api_key: "+relayTestSecret+"\n    register: false\n", 1)
		ncWriteConfig(t, path, off)
		c.rescanOnce()

		records := relayChangedEvents(t, c)
		if len(records) != 1 {
			t.Fatalf("%d records, want 1: %v", len(records), records)
		}
		record, ok := records["relays.home.register"]
		if !ok {
			t.Fatalf("no record for relays.home.register: %v", records)
		}
		if record.Old == nil || record.New == nil || !record.Old.Bool || record.New.Bool {
			t.Errorf("register record = %+v, want old true and new false", record)
		}
		if got := relaysWithLock(c); len(got) != 1 || got[0].Register {
			t.Errorf("entries after the reload = %+v, want register false", got)
		}
	})

	t.Run("changed trust_self_signed", func(t *testing.T) {
		c, path := newRelayCore(t, homeOnly)
		on := strings.Replace(homeOnly, "    api_key: "+relayTestSecret+"\n", "    api_key: "+relayTestSecret+"\n    trust_self_signed: true\n", 1)
		ncWriteConfig(t, path, on)
		c.rescanOnce()

		records := relayChangedEvents(t, c)
		if len(records) != 1 {
			t.Fatalf("%d records, want 1: %v", len(records), records)
		}
		record, ok := records["relays.home.trust_self_signed"]
		if !ok {
			t.Fatalf("no record for relays.home.trust_self_signed: %v", records)
		}
		if record.Old == nil || record.New == nil || record.Old.Bool || !record.New.Bool {
			t.Errorf("trust_self_signed record = %+v, want old false and new true", record)
		}
		if got := relaysWithLock(c); len(got) != 1 || !got[0].TrustSelfSigned {
			t.Errorf("entries after the reload = %+v, want trust_self_signed true", got)
		}
	})
}

// TestRelaysReloadInvalidSectionKeepsEntries checks that an invalid relays
// section keeps every entry while another section's change is still adopted.
func TestRelaysReloadInvalidSectionKeepsEntries(t *testing.T) {
	base := `
broker:
  public: false
relays:
  home:
    address: relay.example.net:17444
    api_key: ` + relayTestSecret + `
`
	five := "broker:\n  public: true\nrelays:\n"
	for _, name := range []string{"one", "two", "three", "four", "five"} {
		five += "  " + name + ":\n    address: " + name + ".example.net:17444\n    api_key: " + relayTestSecret + "\n"
	}
	for _, tc := range []struct {
		name string
		body string
	}{
		{name: "five registering", body: five},
		{name: "entry losing its key", body: "broker:\n  public: true\nrelays:\n  home:\n    address: relay.example.net:17444\n"},
		{name: "duplicate address", body: "broker:\n  public: true\nrelays:\n  home:\n    address: relay.example.net:17444\n    api_key: " + relayTestSecret + "\n  office:\n    address: Relay.Example.NET:17444\n    api_key: " + relayTestSecret + "\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, path := newRelayCore(t, base)
			var logs bytes.Buffer
			c.logger = slog.New(slog.NewTextHandler(&logs, nil))

			ncWriteConfig(t, path, tc.body)
			c.rescanOnce()

			entries := relaysWithLock(c)
			if len(entries) != 1 || entries[0].Name != "home" {
				t.Fatalf("Relays = %+v, want the unchanged home entry", entries)
			}
			if v, err := c.getLocked("broker.public"); err != nil || !v.Bool {
				t.Fatalf("broker.public = %+v, %v; want the adopted true", v, err)
			}
			if !strings.Contains(logs.String(), "relays") {
				t.Fatalf("the rejected relay section was not logged; log = %q", logs.String())
			}
			if len(relayChangedEvents(t, c)) != 0 {
				t.Error("an invalid relays section wrote a relay config_file_changed record")
			}
		})
	}
}

// relaysWithLock reads the entries of c under its lock.
func relaysWithLock(c *core) []RelayEntry {
	c.mu.Lock()
	defer c.mu.Unlock()
	return copyRelays(c.relays)
}

// ncRelayOrderEvent records one notification in the order the notification
// queue delivered it; kind is "relay" or "advertised".
type ncRelayOrderEvent struct {
	kind      string
	relaysOld []RelayEntry
	relaysNew []RelayEntry
	addrsOld  []AdvertisedAddr
	addrsNew  []AdvertisedAddr
}

// ncSubscribeRelayAndAdvertised records relay and advertised notifications in
// one channel, so a test can assert which one the queue delivered first.
func ncSubscribeRelayAndAdvertised(c *core, ch chan<- ncRelayOrderEvent) {
	SubscribeRelays(func(old, new []RelayEntry) {
		ch <- ncRelayOrderEvent{kind: "relay", relaysOld: old, relaysNew: new}
	})
	c.mu.Lock()
	c.advSubs = append(c.advSubs, func(old, new []AdvertisedAddr) {
		ch <- ncRelayOrderEvent{kind: "advertised", addrsOld: old, addrsNew: new}
	})
	c.mu.Unlock()
}

func ncWaitRelayOrder(t *testing.T, ch <-chan ncRelayOrderEvent) ncRelayOrderEvent {
	t.Helper()
	select {
	case event := <-ch:
		return event
	case <-time.After(eventTimeout):
		t.Fatal("no notification arrived")
		return ncRelayOrderEvent{}
	}
}

// TestSubscribeRelays checks that an adopted change notifies the subscribers
// once with the old and new lists, that an unchanged reload is silent and that
// the relay notification precedes the advertised one.
func TestSubscribeRelays(t *testing.T) {
	c, path := newRelayCore(t, relayHomeConfig(relayTestSecret))
	installCoreForTest(t, c)

	type relayEvent struct{ old, new []RelayEntry }
	changes := make(chan relayEvent, 4)
	SubscribeRelays(func(old, new []RelayEntry) { changes <- relayEvent{old: old, new: new} })

	ncWriteConfig(t, path, strings.Replace(relayHomeConfig(relayTestSecret), "    api_key: "+relayTestSecret+"\n", "    api_key: "+relayTestSecret+"\n    register: false\n", 1))
	c.rescanOnce()

	select {
	case event := <-changes:
		if len(event.old) != 1 || !event.old[0].Register {
			t.Fatalf("notification old = %+v, want home registering", event.old)
		}
		if len(event.new) != 1 || event.new[0].Register {
			t.Fatalf("notification new = %+v, want home not registering", event.new)
		}
	case <-time.After(eventTimeout):
		t.Fatal("no relay notification arrived")
	}

	body := strings.Replace(relayHomeConfig(relayTestSecret), "  listen: 127.0.0.1:7777\n", "  listen: 127.0.0.1:7777\n  public: true\n", 1)
	body = strings.Replace(body, "    api_key: "+relayTestSecret+"\n", "    api_key: "+relayTestSecret+"\n    register: false\n", 1)
	ncWriteConfig(t, path, body)
	c.rescanOnce()
	ncDrain(t, c)
	select {
	case event := <-changes:
		t.Fatalf("a reload with equal entries notified the subscribers: %+v", event)
	default:
	}

	// With a fingerprint set, a register change moves a relay item, so the relay
	// notification must come before the advertised one, in one ordered record.
	SetLocalFingerprint(testFingerprint(5))
	ncDrain(t, c)
	events := make(chan ncRelayOrderEvent, 4)
	ncSubscribeRelayAndAdvertised(c, events)
	body = strings.Replace(body, "    register: false\n", "", 1)
	ncWriteConfig(t, path, body)
	c.rescanOnce()

	first := ncWaitRelayOrder(t, events)
	if first.kind != "relay" {
		t.Fatalf("first notification = %q, want the relay notification before the advertised one", first.kind)
	}
	second := ncWaitRelayOrder(t, events)
	if second.kind != "advertised" {
		t.Fatalf("second notification = %q, want the advertised notification after the relay one", second.kind)
	}
}

// TestAdvertisedRelayItems checks that relay items join the advertised list only
// after SetLocalFingerprint and follow the direct items.
func TestAdvertisedRelayItems(t *testing.T) {
	t.Run("before the fingerprint only direct", func(t *testing.T) {
		c, _ := newRelayCore(t, relayHomeConfig(relayTestSecret))
		installCoreForTest(t, c)
		got := Advertised()
		if len(got) != 1 || got[0].Kind != AdvertisedKindDirect || got[0].Addr != "127.0.0.1:7777" {
			t.Fatalf("Advertised() = %+v, want only the direct item", got)
		}
	})

	t.Run("after the fingerprint direct then relay", func(t *testing.T) {
		c, _ := newRelayCore(t, relayHomeConfig(relayTestSecret))
		installCoreForTest(t, c)
		changes := make(chan ncAdvEvent, 4)
		ncSubscribeAdvertised(c, changes)

		fp := testFingerprint(6)
		SetLocalFingerprint(fp)

		event := ncWaitAdvertised(t, changes)
		if len(event.new) != 2 || event.new[0].Kind != AdvertisedKindDirect || event.new[1].Kind != AdvertisedKindRelay {
			t.Fatalf("notification new list = %+v, want a direct item then a relay item", event.new)
		}
		got := Advertised()
		if len(got) != 2 || got[1].Kind != AdvertisedKindRelay {
			t.Fatalf("Advertised() = %+v, want a direct item then a relay item", got)
		}
		relay, _, err := relayaddr.Parse(got[1].Addr)
		if err != nil || relay != "relay.example.net:17444" {
			t.Errorf("relay item %q parses to %q, %v", got[1].Addr, relay, err)
		}
		if !relayaddr.Matches(got[1].Addr, fp) {
			t.Errorf("relay item %q does not carry the fingerprint's id", got[1].Addr)
		}

		// A direct recompute keeps the relay item after the new direct item.
		ncSet(t, c, "broker.listen", stringValue("127.0.0.1:8888"))
		ncDrain(t, c)
		got = Advertised()
		if len(got) != 2 || got[0].Addr != "127.0.0.1:8888" || got[1].Kind != AdvertisedKindRelay {
			t.Fatalf("Advertised() after a listen change = %+v, want the new direct item and the relay item", got)
		}
	})

	t.Run("a relay change keeps the direct items", func(t *testing.T) {
		c, path := newRelayCore(t, relayHomeConfig(relayTestSecret))
		installCoreForTest(t, c)
		SetLocalFingerprint(testFingerprint(9))

		ncWriteConfig(t, path, strings.Replace(relayHomeConfig(relayTestSecret), "    api_key: "+relayTestSecret+"\n", "    api_key: "+relayTestSecret+"\n    register: false\n", 1))
		c.rescanOnce()
		if got := Advertised(); len(got) != 1 || got[0].Kind != AdvertisedKindDirect {
			t.Fatalf("Advertised() = %+v after register false, want only the direct item", got)
		}

		ncWriteConfig(t, path, relayHomeConfig(relayTestSecret))
		c.rescanOnce()
		got := Advertised()
		if len(got) != 2 || got[0].Kind != AdvertisedKindDirect || got[1].Kind != AdvertisedKindRelay {
			t.Fatalf("Advertised() = %+v after register true, want the direct and relay items", got)
		}
	})

	t.Run("the address ticker keeps the relay items", func(t *testing.T) {
		routes := &ncRoutes{}
		routes.set(ncAddr(t, "192.0.2.10"))
		c, _ := newRelayLoadCore(t, `
broker:
  listen: ":17443"
relays:
  home:
    address: relay.example.net:17444
    api_key: `+relayTestSecret+`
`)
		c.routesSrc = routes
		if err := c.load(ModeUser, ""); err != nil {
			t.Fatal(err)
		}
		installCoreForTest(t, c)
		SetLocalFingerprint(testFingerprint(10))
		if got := Advertised(); len(got) != 2 || got[0].Addr != "192.0.2.10:17443" || got[1].Kind != AdvertisedKindRelay {
			t.Fatalf("Advertised() = %+v, want the route address and the relay item", got)
		}

		routes.set(ncAddr(t, "192.0.2.20"))
		c.reevaluateAdvertised()
		got := Advertised()
		if len(got) != 2 || got[0].Addr != "192.0.2.20:17443" || got[1].Kind != AdvertisedKindRelay {
			t.Fatalf("Advertised() = %+v after the ticker, want the new route address and the relay item", got)
		}
	})

	t.Run("a non-registering entry contributes nothing", func(t *testing.T) {
		c, _ := newRelayCore(t, `
broker:
  listen: 127.0.0.1:7777
relays:
  home:
    address: relay.example.net:17444
    api_key: `+relayTestSecret+`
    register: false
`)
		installCoreForTest(t, c)
		SetLocalFingerprint(testFingerprint(7))
		if got := Advertised(); len(got) != 1 || got[0].Kind != AdvertisedKindDirect {
			t.Fatalf("Advertised() = %+v, want only the direct item", got)
		}
	})

	t.Run("no listen gives only relay items", func(t *testing.T) {
		c, _ := newRelayCore(t, `
broker:
  listen: ""
relays:
  home:
    address: relay.example.net:17444
    api_key: `+relayTestSecret+`
`)
		installCoreForTest(t, c)
		SetLocalFingerprint(testFingerprint(8))
		got := Advertised()
		if len(got) != 1 || got[0].Kind != AdvertisedKindRelay {
			t.Fatalf("Advertised() = %+v, want only the relay item", got)
		}
	})
}
