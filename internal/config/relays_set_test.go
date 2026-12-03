package config

import (
	"errors"
	"os"
	"strings"
	"testing"
	"time"
)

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
    api_key: key-backup
    fingerprint: ""
    register: false
extra:
  keep: value
`

func readConfigDoc(t *testing.T, path string) configDocument {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read config file: %v", err)
	}
	doc, err := parseConfigFile(data)
	if err != nil {
		t.Fatalf("parse config file: %v\n%s", err, data)
	}
	return doc
}

func readConfigBytes(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read config file: %v", err)
	}
	return data
}

func configSetEvents(t *testing.T, c *core, key string) []Event {
	t.Helper()
	events, err := c.readAudit(time.Time{})
	if err != nil {
		t.Fatalf("read audit: %v", err)
	}
	var out []Event
	for _, e := range events {
		if e.Event == EventConfigSet && e.Key == key {
			out = append(out, e)
		}
	}
	return out
}

func requireRelayEntry(t *testing.T, name string, want RelayEntry) {
	t.Helper()
	for _, entry := range Relays() {
		if entry.Name == name {
			if entry != want {
				t.Fatalf("entry %q = %+v, want %+v", name, entry, want)
			}
			return
		}
	}
	t.Fatalf("no relay entry named %q", name)
}

// TestRelaySetPersistsStoredForm checks that Set writes a field under the
// entry's mapping in its stored form, keeps the rest of the file, writes the
// config_set record and updates memory.
func TestRelaySetPersistsStoredForm(t *testing.T) {
	t.Run("address is stored canonical and the old value returned", func(t *testing.T) {
		c, path := newRelayCore(t, relaySetBody)
		installCoreForTest(t, c)

		old, err := Set(Actor{Account: "ana", Agent: "hostA/ana"}, "relays.home.address", stringValue("Other.Example.NET.:17446"))
		if err != nil {
			t.Fatalf("Set(address) error = %v", err)
		}
		if old.Kind != KindString || old.String != "relay.example.net:17444" {
			t.Fatalf("Set(address) returned %+v, want the old canonical value", old)
		}
		if v, err := Get("relays.home.address"); err != nil || v.String != "other.example.net:17446" {
			t.Fatalf("Get(address) = %+v, %v; want the canonical new value", v, err)
		}

		doc := readConfigDoc(t, path)
		byName := relayEntriesByName(doc.relays)
		if got := byName["home"].Address; got != "other.example.net:17446" {
			t.Fatalf("file address = %q, want the canonical form", got)
		}
		if got := byName["backup"]; got.Address != "backup.example.net:17446" || got.Register || got.Fingerprint != "" {
			t.Fatalf("the other entry changed: %+v", got)
		}
		data := readConfigBytes(t, path)
		for _, kept := range []string{"# top comment", "# the relay host", "keep: value"} {
			if !strings.Contains(string(data), kept) {
				t.Errorf("the file lost %q:\n%s", kept, data)
			}
		}

		records := configSetEvents(t, c, "relays.home.address")
		if len(records) != 1 {
			t.Fatalf("%d config_set records, want 1: %v", len(records), records)
		}
		record := records[0]
		if record.Actor != "hostA/ana" || record.Account != "ana" {
			t.Errorf("config_set actor/account = %q/%q, want hostA/ana/ana", record.Actor, record.Account)
		}
		if record.Old == nil || record.Old.String != "relay.example.net:17444" {
			t.Errorf("config_set old = %+v, want the previous address", record.Old)
		}
		if record.New == nil || record.New.String != "other.example.net:17446" {
			t.Errorf("config_set new = %+v, want the new address", record.New)
		}
	})

	t.Run("fingerprint is appended lowercase", func(t *testing.T) {
		c, path := newRelayCore(t, relaySetBody)
		installCoreForTest(t, c)

		if _, err := Set(Actor{}, "relays.home.fingerprint", stringValue(relayHomeFingerprint)); err != nil {
			t.Fatalf("Set(fingerprint) error = %v", err)
		}
		want := strings.ToLower(relayHomeFingerprint)
		if v, err := Get("relays.home.fingerprint"); err != nil || v.String != want {
			t.Fatalf("Get(fingerprint) = %+v, %v; want the lowercase form", v, err)
		}
		doc := readConfigDoc(t, path)
		if got := relayEntriesByName(doc.relays)["home"].Fingerprint; got != want {
			t.Fatalf("file fingerprint = %q, want the lowercase form", got)
		}
		if !strings.Contains(string(readConfigBytes(t, path)), "fingerprint: "+want) {
			t.Errorf("the fingerprint was not appended to the entry")
		}
	})

	t.Run("register is appended", func(t *testing.T) {
		c, path := newRelayCore(t, relaySetBody)
		installCoreForTest(t, c)

		old, err := Set(Actor{}, "relays.backup.register", boolValue(true))
		if err != nil {
			t.Fatalf("Set(register) error = %v", err)
		}
		if old.Kind != KindBool || old.Bool {
			t.Fatalf("Set(register) returned %+v, want false", old)
		}
		requireRelayEntry(t, "backup", RelayEntry{Name: "backup", Address: "backup.example.net:17446", APIKey: "key-backup", Register: true})
		doc := readConfigDoc(t, path)
		if got := relayEntriesByName(doc.relays)["backup"]; !got.Register {
			t.Fatalf("file register = false, want true")
		}
	})
}

func relayEntriesByName(entries []RelayEntry) map[string]RelayEntry {
	out := make(map[string]RelayEntry, len(entries))
	for _, entry := range entries {
		out[entry.Name] = entry
	}
	return out
}

// TestRelaySetApiKeyRefused checks that every Set of a relay API key is refused
// before the file is read and changes nothing.
func TestRelaySetApiKeyRefused(t *testing.T) {
	c, path := newRelayCore(t, relaySetBody)
	installCoreForTest(t, c)

	beforeFile := readConfigBytes(t, path)
	beforeEntries := Relays()
	for _, v := range []string{"new-key", relayTestSecret, ""} {
		_, err := Set(Actor{}, "relays.home.api_key", stringValue(v))
		if !errors.Is(err, ErrSecretKey) {
			t.Fatalf("Set(api_key=%q) error = %v, want ErrSecretKey", v, err)
		}
		if strings.Contains(errString(err), v) && v != "" {
			t.Errorf("the error text carries the API key")
		}
	}
	if got := readConfigBytes(t, path); string(got) != string(beforeFile) {
		t.Error("the file changed after a refused API key Set")
	}
	afterEntries := Relays()
	if len(afterEntries) != len(beforeEntries) {
		t.Fatalf("Relays length changed from %d to %d", len(beforeEntries), len(afterEntries))
	}
	for i := range beforeEntries {
		if afterEntries[i] != beforeEntries[i] {
			t.Errorf("entry %d changed from %+v to %+v", i, beforeEntries[i], afterEntries[i])
		}
	}
	if n := countEvent(t, c, EventConfigSet, ""); n != 0 {
		t.Errorf("config_set records = %d, want 0", n)
	}
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// TestRelaySetUnknownEntry checks the unknown-relay error and that an entry
// added to the file during the debounce is adopted so a later Set succeeds.
func TestRelaySetUnknownEntry(t *testing.T) {
	t.Run("missing entry", func(t *testing.T) {
		c, path := newRelayCore(t, relaySetBody)
		installCoreForTest(t, c)
		before := readConfigBytes(t, path)

		_, err := Set(Actor{}, "relays.missing.register", boolValue(false))
		if !errors.Is(err, ErrUnknownRelay) {
			t.Fatalf("Set(missing entry) error = %v, want ErrUnknownRelay", err)
		}
		if errors.Is(err, ErrUnknownKey) {
			t.Fatal("the unknown-relay error matches ErrUnknownKey")
		}
		want := `relay entry "missing" does not exist; relay entries are added and removed in the configuration file ` + c.paths.ConfigFile + `, where their API key is set`
		if err.Error() != want {
			t.Errorf("unknown-relay text = %q, want %q", err.Error(), want)
		}
		if got := readConfigBytes(t, path); string(got) != string(before) {
			t.Error("the file changed after the refused Set")
		}
	})

	t.Run("entry removed from the file during the debounce", func(t *testing.T) {
		c, path := newRelayCore(t, relaySetBody)
		installCoreForTest(t, c)
		ncWriteConfig(t, path, strings.Replace(relaySetBody, "  backup:\n    address: backup.example.net:17446\n    api_key: key-backup\n    fingerprint: \"\"\n    register: false\n", "", 1))

		_, err := Set(Actor{}, "relays.backup.register", boolValue(true))
		if !errors.Is(err, ErrUnknownRelay) {
			t.Fatalf("Set(removed entry) error = %v, want ErrUnknownRelay", err)
		}
		for _, entry := range Relays() {
			if entry.Name == "backup" {
				t.Fatal("the removed entry is still in memory after the adopt")
			}
		}
	})

	t.Run("entry added to the file during the debounce", func(t *testing.T) {
		c, path := newRelayCore(t, relaySetBody)
		installCoreForTest(t, c)
		added := strings.Replace(relaySetBody, "extra:\n", "  office:\n    address: office.example.net:17447\n    api_key: key-office\n    register: false\nextra:\n", 1)
		ncWriteConfig(t, path, added)

		if _, err := Set(Actor{}, "relays.office.register", boolValue(true)); err != nil {
			t.Fatalf("Set(added entry) error = %v", err)
		}
		requireRelayEntry(t, "office", RelayEntry{Name: "office", Address: "office.example.net:17447", APIKey: "key-office", Register: true})
		if got := relayEntriesByName(readConfigDoc(t, path).relays)["office"]; !got.Register {
			t.Fatal("the file does not hold the added entry's new value")
		}
	})
}

// TestRelaySetCrossEntryRules checks that a duplicate address and a fifth
// registering entry are refused with the right error and change nothing.
func TestRelaySetCrossEntryRules(t *testing.T) {
	t.Run("another entry's address", func(t *testing.T) {
		c, path := newRelayCore(t, relaySetBody)
		installCoreForTest(t, c)
		before := readConfigBytes(t, path)

		_, err := Set(Actor{}, "relays.home.address", stringValue("Backup.Example.NET.:17446"))
		if !errors.Is(err, ErrInvalidValue) || !strings.Contains(err.Error(), "relays") {
			t.Fatalf("Set(duplicate address) error = %v, want ErrInvalidValue naming relays", err)
		}
		if got := readConfigBytes(t, path); string(got) != string(before) {
			t.Error("the file changed after the refused Set")
		}
		if n := countEvent(t, c, EventConfigSet, ""); n != 0 {
			t.Errorf("config_set records = %d, want 0", n)
		}
	})

	t.Run("fifth registering entry", func(t *testing.T) {
		body := "relays:\n"
		for _, name := range []string{"one", "two", "three", "four"} {
			body += "  " + name + ":\n    address: " + name + ".example.net:17441\n    api_key: key-" + name + "\n"
		}
		body += "  five:\n    address: five.example.net:17445\n    api_key: key-five\n    register: false\n"
		c, path := newRelayCore(t, body)
		installCoreForTest(t, c)
		before := readConfigBytes(t, path)

		_, err := Set(Actor{}, "relays.five.register", boolValue(true))
		if !errors.Is(err, ErrTooManyRelayAddresses) {
			t.Fatalf("Set(fifth register) error = %v, want ErrTooManyRelayAddresses", err)
		}
		if !strings.Contains(err.Error(), "relays") || !strings.Contains(err.Error(), "4") {
			t.Errorf("the error does not name relays and the cap: %v", err)
		}
		if got := readConfigBytes(t, path); string(got) != string(before) {
			t.Error("the file changed after the refused Set")
		}
		requireRelayEntry(t, "five", RelayEntry{Name: "five", Address: "five.example.net:17445", APIKey: "key-five", Register: false})
	})
}

// TestRelaySetInvalidValues checks that an invalid kind, fingerprint or address
// is refused naming the key and changes nothing.
func TestRelaySetInvalidValues(t *testing.T) {
	c, path := newRelayCore(t, relaySetBody)
	installCoreForTest(t, c)
	before := readConfigBytes(t, path)

	for _, tc := range []struct {
		key  string
		v    Value
		name string
	}{
		{"relays.home.fingerprint", stringValue("abc"), "relays.home.fingerprint"},
		{"relays.home.address", stringValue("bad!host:17444"), "relays.home.address"},
		{"relays.home.register", stringValue("true"), "relays.home.register"},
	} {
		_, err := Set(Actor{}, tc.key, tc.v)
		if !errors.Is(err, ErrInvalidValue) {
			t.Errorf("Set(%s) error = %v, want ErrInvalidValue", tc.key, err)
			continue
		}
		if !strings.Contains(err.Error(), tc.name) {
			t.Errorf("Set(%s) error does not name %q: %v", tc.key, tc.name, err)
		}
	}
	if got := readConfigBytes(t, path); string(got) != string(before) {
		t.Error("the file changed after a refused value")
	}
	if n := countEvent(t, c, EventConfigSet, ""); n != 0 {
		t.Errorf("config_set records = %d, want 0", n)
	}

	if _, err := Set(Actor{}, "relays.Home.address", stringValue("other.example.net:17448")); !errors.Is(err, ErrUnknownKey) {
		t.Errorf("Set(malformed relay key) error = %v, want ErrUnknownKey", err)
	}
}

// TestRelaySetInvalidRelaysSection checks that Set over a relays section the
// reload could not adopt reports that section's own error, not a file-write
// failure, and changes nothing.
func TestRelaySetInvalidRelaysSection(t *testing.T) {
	four := "relays:\n"
	for _, name := range []string{"one", "two", "three", "four"} {
		four += "  " + name + ":\n    address: " + name + ".example.net:17444\n    api_key: key-" + name + "\n"
	}
	for _, tc := range []struct {
		name   string
		body   string
		want   error
		naming string
	}{
		{
			name:   "a fifth registering entry",
			body:   four + "  five:\n    address: five.example.net:17444\n    api_key: key-five\n",
			want:   ErrTooManyRelayAddresses,
			naming: "relays",
		},
		{
			name:   "an entry losing its key",
			body:   strings.Replace(four, "    api_key: key-two\n", "", 1),
			want:   ErrInvalidValue,
			naming: "relays.two.api_key",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, path := newRelayCore(t, four)
			installCoreForTest(t, c)
			ncWriteConfig(t, path, tc.body)
			beforeFile := readConfigBytes(t, path)
			beforeEntries := Relays()

			_, err := Set(Actor{}, "relays.one.register", boolValue(false))
			if !errors.Is(err, tc.want) {
				t.Fatalf("Set over an invalid relays section error = %v, want %v", err, tc.want)
			}
			if errors.Is(err, ErrFileWrite) {
				t.Fatalf("Set reported a file-write error: %v", err)
			}
			if !strings.Contains(err.Error(), tc.naming) {
				t.Errorf("the error does not name %q: %v", tc.naming, err)
			}
			if got := readConfigBytes(t, path); string(got) != string(beforeFile) {
				t.Error("the file changed after the refused Set")
			}
			afterEntries := Relays()
			if len(afterEntries) != len(beforeEntries) {
				t.Fatalf("Relays length changed from %d to %d", len(beforeEntries), len(afterEntries))
			}
			for i := range beforeEntries {
				if afterEntries[i] != beforeEntries[i] {
					t.Errorf("entry %d changed from %+v to %+v", i, beforeEntries[i], afterEntries[i])
				}
			}
			if n := countEvent(t, c, EventConfigSet, ""); n != 0 {
				t.Errorf("config_set records = %d, want 0", n)
			}
		})
	}
}

// TestRelaySetNotifies checks the relay and advertised notifications, their
// order, and that an equal commit notifies neither.
func TestRelaySetNotifies(t *testing.T) {
	c, _ := newRelayCore(t, relaySetBody)
	installCoreForTest(t, c)

	SetLocalFingerprint(testFingerprint(3))
	ncDrain(t, c)

	events := make(chan ncRelayOrderEvent, 8)
	ncSubscribeRelayAndAdvertised(c, events)

	if _, err := Set(Actor{}, "relays.home.register", boolValue(false)); err != nil {
		t.Fatalf("Set(register) error = %v", err)
	}
	first := ncWaitRelayOrder(t, events)
	if first.kind != "relay" {
		t.Fatalf("first notification = %q, want the relay notification before the advertised one", first.kind)
	}
	if len(first.relaysOld) != 2 || !first.relaysOld[0].Register || first.relaysOld[1].Register {
		t.Fatalf("relay notification old = %+v, want home registering and backup not", first.relaysOld)
	}
	if len(first.relaysNew) != 2 || first.relaysNew[0].Register {
		t.Fatalf("relay notification new = %+v, want home not registering", first.relaysNew)
	}
	second := ncWaitRelayOrder(t, events)
	if second.kind != "advertised" {
		t.Fatalf("second notification = %q, want the advertised notification after the relay one", second.kind)
	}
	if len(second.addrsOld) != 2 || second.addrsOld[1].Kind != AdvertisedKindRelay {
		t.Fatalf("advertised notification old = %+v, want the relay item", second.addrsOld)
	}
	if len(second.addrsNew) != 1 || second.addrsNew[0].Kind != AdvertisedKindDirect {
		t.Fatalf("advertised notification new = %+v, want only the direct item", second.addrsNew)
	}

	// Same value: the file and audit are written, but the equal entries notify
	// no subscriber.
	if _, err := Set(Actor{}, "relays.home.register", boolValue(false)); err != nil {
		t.Fatalf("Set(same register) error = %v", err)
	}
	ncDrain(t, c)
	select {
	case event := <-events:
		t.Fatalf("an equal relay commit notified the subscribers: %+v", event)
	default:
	}

	// A fingerprint change of a non-registering entry notifies the relay
	// subscribers but not the advertised ones.
	if _, err := Set(Actor{}, "relays.home.fingerprint", stringValue(relayHomeFingerprint)); err != nil {
		t.Fatalf("Set(fingerprint) error = %v", err)
	}
	if event := ncWaitRelayOrder(t, events); event.kind != "relay" {
		t.Fatalf("notification = %q, want the relay notification", event.kind)
	}
	ncDrain(t, c)
	select {
	case event := <-events:
		t.Fatalf("a non-registering change notified the advertised list: %+v", event)
	default:
	}
}
