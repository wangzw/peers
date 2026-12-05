package config

import (
	"bytes"
	"errors"
	"log/slog"
	"strings"
	"testing"
)

// relayBody builds a one-entry relays section carrying relayTestSecret.
func relayBody(name, fields string) string {
	return "\nrelays:\n  " + name + ":\n    address: " + name + ".example.net:17444\n    api_key: " + relayTestSecret + "\n" + fields
}

// TestRelayTrustSelfSignedLoaded checks that a boolean trust_self_signed loads
// into the entry and is presented by Get and All as a boolean.
func TestRelayTrustSelfSignedLoaded(t *testing.T) {
	c, _ := newRelayCore(t, relayBody("home", "    trust_self_signed: true\n"))
	installCoreForTest(t, c)

	if got := Relays(); len(got) != 1 || !got[0].TrustSelfSigned {
		t.Fatalf("Relays() = %+v, want TrustSelfSigned true", got)
	}
	v, err := Get("relays.home.trust_self_signed")
	if err != nil || v.Kind != KindBool || !v.Bool {
		t.Fatalf("Get(trust_self_signed) = %+v, %v; want a true boolean", v, err)
	}
	var all *Entry
	for _, e := range All() {
		if e.Key == "relays.home.trust_self_signed" {
			e := e
			all = &e
		}
	}
	if all == nil || all.Value.Kind != KindBool || !all.Value.Bool {
		t.Fatalf("All() trust_self_signed = %+v, want a true boolean", all)
	}
}

// TestRelayTrustSelfSignedDefaultsFalse checks that an absent trust_self_signed
// is false.
func TestRelayTrustSelfSignedDefaultsFalse(t *testing.T) {
	c, _ := newRelayCore(t, relayBody("home", ""))
	installCoreForTest(t, c)

	if got := Relays(); len(got) != 1 || got[0].TrustSelfSigned {
		t.Fatalf("Relays() = %+v, want TrustSelfSigned false", got)
	}
	if v, err := Get("relays.home.trust_self_signed"); err != nil || v.Kind != KindBool || v.Bool {
		t.Fatalf("Get(trust_self_signed) = %+v, %v; want false", v, err)
	}
}

// TestRelayTrustSelfSignedInvalid checks that a non-boolean trust_self_signed
// makes the entry invalid, naming the key.
func TestRelayTrustSelfSignedInvalid(t *testing.T) {
	for _, value := range []string{"maybe", `"true"`, "0", "[true]"} {
		t.Run(value, func(t *testing.T) {
			c, _ := newRelayLoadCore(t, relayBody("home", "    trust_self_signed: "+value+"\n"))
			err := c.load(ModeUser, "")
			if !errors.Is(err, ErrInvalidValue) {
				t.Fatalf("load error = %v, want ErrInvalidValue", err)
			}
			if !strings.Contains(err.Error(), "relays.home.trust_self_signed") {
				t.Errorf("error does not name the key: %v", err)
			}
			if !strings.Contains(err.Error(), "must be a YAML boolean") {
				t.Errorf("error does not state the expected type: %v", err)
			}
		})
	}
}

// TestRelaysLoadChecksAPIKeyForm checks that a non-empty key the form check
// rejects fails the load, naming the key and not carrying its value.
func TestRelaysLoadChecksAPIKeyForm(t *testing.T) {
	const badKey = "relay-key-value-do-not-print-42"
	for _, body := range []string{
		relayBody("home", ""),
		"\nrelays:\n  home:\n    address: relay.example.net:17444\n    api_key: " + badKey + "\n",
	} {
		if body == relayBody("home", "") {
			continue // the valid baseline
		}
		c, _ := newRelayLoadCore(t, body)
		err := c.load(ModeUser, "")
		if !errors.Is(err, ErrInvalidValue) {
			t.Fatalf("load error = %v, want ErrInvalidValue", err)
		}
		if !strings.Contains(err.Error(), "relays.home.api_key") {
			t.Errorf("error does not name relays.home.api_key: %v", err)
		}
		if !strings.Contains(err.Error(), "prk_") {
			t.Errorf("error does not state the expected form: %v", err)
		}
		if strings.Contains(err.Error(), badKey) {
			t.Errorf("error carries the key's value: %v", err)
		}
	}
}

// TestRelaysReloadKeepsEntriesOnIllFormedKey checks that a reload whose relays
// section holds an ill-formed key keeps every entry in use.
func TestRelaysReloadKeepsEntriesOnIllFormedKey(t *testing.T) {
	c, path := newRelayCore(t, relayBody("home", ""))
	installCoreForTest(t, c)
	before := relaysWithLock(c)
	var logs bytes.Buffer
	c.logger = slog.New(slog.NewTextHandler(&logs, nil))

	ncWriteConfig(t, path, "\nrelays:\n  home:\n    address: relay.example.net:17444\n    api_key: not-a-key\n")
	c.rescanOnce()

	after := relaysWithLock(c)
	if len(after) != len(before) {
		t.Fatalf("entries changed from %+v to %+v", before, after)
	}
	for i := range before {
		if after[i] != before[i] {
			t.Errorf("entry %d changed from %+v to %+v", i, before[i], after[i])
		}
	}
}

// TestRelaysFingerprintObsoleteAtLoad checks that a fingerprint with any YAML
// value loads, is listed by ObsoleteKeys in file order and produces one Warn
// line per entry that has it.
func TestRelaysFingerprintObsoleteAtLoad(t *testing.T) {
	body := "\nrelays:\n  home:\n    address: home.example.net:17444\n    api_key: " + relayTestSecret + "\n    fingerprint: abc\n  office:\n    address: office.example.net:17445\n    api_key: " + relayTestSecret + "\n    fingerprint:\n      nested: value\n  backup:\n    address: backup.example.net:17446\n    api_key: " + relayTestSecret + "\n    fingerprint: 42\n"
	c, _ := newRelayLoadCore(t, body)
	var logs bytes.Buffer
	c.logger = slog.New(slog.NewTextHandler(&logs, nil))
	if err := c.load(ModeUser, ""); err != nil {
		t.Fatalf("load with fingerprint entries: %v", err)
	}
	installCoreForTest(t, c)

	want := []string{"relays.home.fingerprint", "relays.office.fingerprint", "relays.backup.fingerprint"}
	got := ObsoleteKeys()
	if len(got) != len(want) {
		t.Fatalf("ObsoleteKeys() = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("ObsoleteKeys()[%d] = %q, want %q", i, got[i], want[i])
		}
	}
	entries := Relays()
	if len(entries) != 3 {
		t.Fatalf("Relays() = %+v, want three entries", entries)
	}
	for i, name := range []string{"home", "office", "backup"} {
		if entries[i].Name != name {
			t.Errorf("Relays()[%d].Name = %q, want %q", i, entries[i].Name, name)
		}
	}
	if n := strings.Count(logs.String(), "is no longer used and is ignored"); n != 3 {
		t.Errorf("%d Warn lines, want 3:\n%s", n, logs.String())
	}
	for _, key := range want {
		if !strings.Contains(logs.String(), key) {
			t.Errorf("the run log does not name %s:\n%s", key, logs.String())
		}
	}
	if !strings.Contains(logs.String(), "relays.home.trust_self_signed") {
		t.Errorf("the Warn line does not name the trust control:\n%s", logs.String())
	}
}

// TestRelaysFingerprintObsoleteOnReload checks that adding a fingerprint to
// another entry on a reload writes one Warn line and updates ObsoleteKeys, but
// writes no audit record and notifies no relays subscriber, because the entries
// did not change.
func TestRelaysFingerprintObsoleteOnReload(t *testing.T) {
	start := "\nrelays:\n  home:\n    address: home.example.net:17444\n    api_key: " + relayTestSecret + "\n  office:\n    address: office.example.net:17445\n    api_key: " + relayTestSecret + "\n"
	c, path := newRelayCore(t, start)
	installCoreForTest(t, c)

	var logs bytes.Buffer
	c.logger = slog.New(slog.NewTextHandler(&logs, nil))

	changes := make(chan []RelayEntry, 4)
	SubscribeRelays(func(old, new []RelayEntry) { changes <- new })

	next := "\nrelays:\n  home:\n    address: home.example.net:17444\n    api_key: " + relayTestSecret + "\n  office:\n    address: office.example.net:17445\n    api_key: " + relayTestSecret + "\n    fingerprint: 42\n"
	ncWriteConfig(t, path, next)
	c.rescanOnce()
	ncDrain(t, c)

	if n := strings.Count(logs.String(), "is no longer used and is ignored"); n != 1 {
		t.Errorf("%d Warn lines on the reload, want 1:\n%s", n, logs.String())
	}
	if !strings.Contains(logs.String(), "relays.office.fingerprint") {
		t.Errorf("the Warn line does not name the added key:\n%s", logs.String())
	}
	got := ObsoleteKeys()
	want := []string{"relays.office.fingerprint"}
	if len(got) != len(want) || got[0] != want[0] {
		t.Fatalf("ObsoleteKeys() = %v, want %v", got, want)
	}
	select {
	case relayed := <-changes:
		t.Fatalf("an obsolete-key-only change notified the relays subscribers with %+v", relayed)
	default:
	}
	if records := relayChangedEvents(t, c); len(records) != 0 {
		t.Errorf("an obsolete-key-only change wrote records: %v", records)
	}
}

// TestRelaysFingerprintObsoleteOnReloadKeepsExisting checks that a reload that
// adds a fingerprint to another entry still writes one Warn line for every
// entry that has the field, not only for the newly added key.
func TestRelaysFingerprintObsoleteOnReloadKeepsExisting(t *testing.T) {
	start := "\nrelays:\n  home:\n    address: home.example.net:17444\n    api_key: " + relayTestSecret + "\n    fingerprint: abc\n  office:\n    address: office.example.net:17445\n    api_key: " + relayTestSecret + "\n"
	c, path := newRelayCore(t, start)
	installCoreForTest(t, c)

	var logs bytes.Buffer
	c.logger = slog.New(slog.NewTextHandler(&logs, nil))

	next := "\nrelays:\n  home:\n    address: home.example.net:17444\n    api_key: " + relayTestSecret + "\n    fingerprint: abc\n  office:\n    address: office.example.net:17445\n    api_key: " + relayTestSecret + "\n    fingerprint: def\n"
	ncWriteConfig(t, path, next)
	c.rescanOnce()
	ncDrain(t, c)

	if n := strings.Count(logs.String(), "is no longer used and is ignored"); n != 2 {
		t.Errorf("%d Warn lines on the reload, want 2, one per entry:\n%s", n, logs.String())
	}
	for _, key := range []string{"relays.home.fingerprint", "relays.office.fingerprint"} {
		if n := strings.Count(logs.String(), key); n != 1 {
			t.Errorf("%s named %d times, want once:\n%s", key, n, logs.String())
		}
	}
	got := ObsoleteKeys()
	want := []string{"relays.home.fingerprint", "relays.office.fingerprint"}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Errorf("ObsoleteKeys() = %v, want %v", got, want)
	}
}

// TestRelaysFingerprintNoWarnOnOtherSectionReload checks that a reload that
// changes no relay entry and no obsolete key writes no Warn line, although an
// entry still has a fingerprint.
func TestRelaysFingerprintNoWarnOnOtherSectionReload(t *testing.T) {
	start := "log:\n  level: info\n" + "\nrelays:\n  home:\n    address: home.example.net:17444\n    api_key: " + relayTestSecret + "\n    fingerprint: abc\n"
	c, path := newRelayCore(t, start)
	installCoreForTest(t, c)

	var logs bytes.Buffer
	c.logger = slog.New(slog.NewTextHandler(&logs, nil))

	ncWriteConfig(t, path, strings.Replace(start, "level: info", "level: debug", 1))
	c.rescanOnce()
	ncDrain(t, c)

	if n := strings.Count(logs.String(), "is no longer used and is ignored"); n != 0 {
		t.Errorf("%d Warn lines on a reload that changed another section, want none:\n%s", n, logs.String())
	}
}

// TestRelaysFingerprintNotConverted checks that a fingerprint is not treated as
// trust_self_signed.
func TestRelaysFingerprintNotConverted(t *testing.T) {
	c, _ := newRelayCore(t, "\nrelays:\n  home:\n    address: home.example.net:17444\n    api_key: "+relayTestSecret+"\n    fingerprint: "+strings.Repeat("ab", 32)+"\n")
	installCoreForTest(t, c)

	if got := Relays(); len(got) != 1 || got[0].TrustSelfSigned {
		t.Fatalf("Relays() = %+v, want TrustSelfSigned false", got)
	}
}

// TestRelaysFingerprintUnknownKey checks that fingerprint is an unknown key to
// Get, Set and ParseValue.
func TestRelaysFingerprintUnknownKey(t *testing.T) {
	c, _ := newRelayCore(t, "\nrelays:\n  home:\n    address: home.example.net:17444\n    api_key: "+relayTestSecret+"\n    fingerprint: abc\n")
	installCoreForTest(t, c)

	if _, err := Get("relays.home.fingerprint"); !errors.Is(err, ErrUnknownKey) {
		t.Errorf("Get(fingerprint) error = %v, want ErrUnknownKey", err)
	}
	if _, err := Set(Actor{}, "relays.home.fingerprint", stringValue("abc")); !errors.Is(err, ErrRelayEntryReadOnly) {
		t.Errorf("Set(fingerprint) error = %v, want ErrRelayEntryReadOnly", err)
	}
	if _, err := ParseValue("relays.home.fingerprint", "abc"); !errors.Is(err, ErrUnknownKey) {
		t.Errorf("ParseValue(fingerprint) error = %v, want ErrUnknownKey", err)
	}
}

// TestObsoleteKeysBeforeLoadAndAfterClose checks the unloaded states.
func TestObsoleteKeysBeforeLoadAndAfterClose(t *testing.T) {
	installCoreForTest(t, nil)
	if got := ObsoleteKeys(); got != nil {
		t.Errorf("ObsoleteKeys() before Load = %v, want nil", got)
	}
	c, _ := newRelayCore(t, "\nrelays:\n  home:\n    address: home.example.net:17444\n    api_key: "+relayTestSecret+"\n    fingerprint: abc\n")
	installCoreForTest(t, c)
	if got := ObsoleteKeys(); len(got) != 1 {
		t.Fatalf("ObsoleteKeys() = %v, want one key", got)
	}
	Close()
	if got := ObsoleteKeys(); got != nil {
		t.Errorf("ObsoleteKeys() after Close = %v, want nil", got)
	}
}

// TestRelaySetTrustSelfSignedRefused checks that Set refuses the trust control
// with the design's texts and changes neither the file nor memory.
func TestRelaySetTrustSelfSignedRefused(t *testing.T) {
	t.Run("existing entry", func(t *testing.T) {
		c, path := newRelayCore(t, relaySetBody)
		installCoreForTest(t, c)
		before := readConfigBytes(t, path)

		_, err := Set(Actor{}, "relays.home.trust_self_signed", boolValue(true))
		if !errors.Is(err, ErrRelayEntryReadOnly) {
			t.Fatalf("Set(trust_self_signed) error = %v, want ErrRelayEntryReadOnly", err)
		}
		want := "relay entries cannot be changed through set_config or peers config set; change this entry with peers config relay change home or remove it with peers config relay remove home at a terminal, or edit the configuration file " + c.paths.ConfigFile
		if err.Error() != want {
			t.Errorf("Set refusal = %q, want %q", err.Error(), want)
		}
		if got := readConfigBytes(t, path); string(got) != string(before) {
			t.Error("the file changed after the refused Set")
		}
		if v, gerr := Get("relays.home.trust_self_signed"); gerr != nil || v.Bool {
			t.Errorf("Get(trust_self_signed) = %+v, %v after the refusal; want false", v, gerr)
		}
		if n := countEvent(t, c, EventConfigSet, ""); n != 0 {
			t.Errorf("config_set records = %d, want 0", n)
		}
	})

	t.Run("no entry", func(t *testing.T) {
		c, path := newRelayCore(t, relaySetBody)
		installCoreForTest(t, c)
		before := readConfigBytes(t, path)

		_, err := Set(Actor{}, "relays.missing.trust_self_signed", boolValue(true))
		if !errors.Is(err, ErrRelayEntryReadOnly) {
			t.Fatalf("Set(trust_self_signed) error = %v, want ErrRelayEntryReadOnly", err)
		}
		want := "relay entries cannot be added through set_config or peers config set; add one with peers config relay add missing at a terminal, or in the configuration file " + c.paths.ConfigFile
		if err.Error() != want {
			t.Errorf("Set refusal = %q, want %q", err.Error(), want)
		}
		if got := readConfigBytes(t, path); string(got) != string(before) {
			t.Error("the file changed after the refused Set")
		}
	})
}

// TestRelayParseTrustSelfSigned checks the key's type through ParseValue.
func TestRelayParseTrustSelfSigned(t *testing.T) {
	v, err := ParseValue("relays.home.trust_self_signed", "true")
	if err != nil || v.Kind != KindBool || !v.Bool {
		t.Fatalf("ParseValue(trust_self_signed, true) = %+v, %v; want true", v, err)
	}
	if _, err := ParseValue("relays.home.trust_self_signed", "maybe"); !errors.Is(err, ErrInvalidValue) {
		t.Fatalf("ParseValue(trust_self_signed, maybe) error = %v, want ErrInvalidValue", err)
	}
}
