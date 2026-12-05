package config

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// relayTestSecret is a relay API key that no error text may carry.
const relayTestSecret = "relay-key-value-do-not-print-42"

// relaySectionNode parses body and returns its relays mapping, or nil when the
// section is absent.
func relaySectionNode(t *testing.T, body string) *yaml.Node {
	t.Helper()
	dec := yaml.NewDecoder(bytes.NewReader([]byte(body)))
	var doc yaml.Node
	if err := dec.Decode(&doc); err != nil {
		t.Fatalf("cannot parse the test YAML: %v", err)
	}
	root := &doc
	if root.Kind == yaml.DocumentNode {
		if len(root.Content) == 0 {
			return nil
		}
		root = root.Content[0]
	}
	n, ok := findSection(root, "relays")
	if !ok {
		return nil
	}
	return n
}

// TestParseRelayKey checks the relay key grammar.
func TestParseRelayKey(t *testing.T) {
	good := []struct {
		key   string
		name  string
		field string
	}{
		{"relays.home.address", "home", "address"},
		{"relays.a.api_key", "a", "api_key"},
		{"relays.0.fingerprint", "0", "fingerprint"},
		{"relays.home-2.register", "home-2", "register"},
	}
	for _, tc := range good {
		name, field, ok := parseRelayKey(tc.key)
		if !ok || name != tc.name || field != tc.field {
			t.Errorf("parseRelayKey(%q) = %q, %q, %v; want %q, %q, true", tc.key, name, field, ok, tc.name, tc.field)
		}
	}

	bad := []string{
		"broker.alias",
		"Relays.home.address",
		"relays.home",
		"relays..address",
		"relays.Home.address",
		"relays.-home.address",
		"relays." + strings.Repeat("a", 33) + ".address",
		"relays.home.nope",
		"relays.home.address.extra",
	}
	for _, key := range bad {
		if name, field, ok := parseRelayKey(key); ok {
			t.Errorf("parseRelayKey(%q) = %q, %q, true; want false", key, name, field)
		}
	}
}

// TestKeyPatterns checks the four patterns and their order.
func TestKeyPatterns(t *testing.T) {
	want := []string{
		"relays.<name>.address",
		"relays.<name>.api_key",
		"relays.<name>.fingerprint",
		"relays.<name>.register",
	}
	got := KeyPatterns()
	if len(got) != len(want) {
		t.Fatalf("KeyPatterns returned %d patterns, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("KeyPatterns()[%d] = %q, want %q", i, got[i], want[i])
		}
	}
}

// TestParseRelaysSectionReadsStoredForms checks file order, the stored forms
// and the defaults of a valid section.
func TestParseRelaysSectionReadsStoredForms(t *testing.T) {
	fingerprint := strings.Repeat("AB", 32)
	body := `
relays:
  home:
    address: Relay.Example.Net.:17444
    api_key: key-home
    fingerprint: ` + fingerprint + `
  backup:
    address: 192.0.2.10:17445
    api_key: key-backup
    register: false
`
	entries, _, err := parseRelaysSection(relaySectionNode(t, body))
	if err != nil {
		t.Fatalf("parseRelaysSection error = %v, want nil", err)
	}
	if len(entries) != 2 {
		t.Fatalf("parseRelaysSection returned %d entries, want 2", len(entries))
	}
	home := entries[0]
	if home.Name != "home" || home.Address != "relay.example.net:17444" || home.APIKey != "key-home" {
		t.Errorf("home entry = %+v, want name home, canonical address relay.example.net:17444", home)
	}
	if home.Fingerprint != strings.ToLower(fingerprint) {
		t.Errorf("home fingerprint = %q, want the lowercase form", home.Fingerprint)
	}
	if !home.Register {
		t.Error("home register = false, want the default true")
	}
	backup := entries[1]
	if backup.Name != "backup" || backup.Address != "192.0.2.10:17445" || backup.APIKey != "key-backup" {
		t.Errorf("backup entry = %+v, want name backup and address 192.0.2.10:17445", backup)
	}
	if backup.Register {
		t.Error("backup register = true, want the configured false")
	}
	if entries, _, err := parseRelaysSection(nil); err != nil || entries != nil {
		t.Fatalf("parseRelaysSection(nil) = %v, %v; want nil, nil", entries, err)
	}
}

// TestParseRelaysSectionRules checks every per-entry and cross-entry rule: the
// error names the key or relays, an entry error matches ErrInvalidValue, too
// many registering entries match ErrTooManyRelayAddresses, and no error text
// carries the entry's API key.
func TestParseRelaysSectionRules(t *testing.T) {
	withExtra := func(extra string) string {
		return "\nrelays:\n  home:\n    address: relay.example.net:17444\n    api_key: " + relayTestSecret + "\n" + extra
	}
	withAddress := func(address string) string {
		return "\nrelays:\n  home:\n    address: " + address + "\n    api_key: " + relayTestSecret + "\n"
	}
	five := `
relays:
  one:
    address: relay1.example.net:17444
    api_key: ` + relayTestSecret + `
  two:
    address: relay2.example.net:17444
    api_key: ` + relayTestSecret + `
  three:
    address: relay3.example.net:17444
    api_key: ` + relayTestSecret + `
  four:
    address: relay4.example.net:17444
    api_key: ` + relayTestSecret + `
  five:
    address: relay5.example.net:17444
    api_key: ` + relayTestSecret + `
`
	fourPlusOne := strings.Replace(five, "    api_key: "+relayTestSecret+"\n", "    api_key: "+relayTestSecret+"\n    register: false\n", 1)
	for _, tc := range []struct {
		name      string
		body      string
		wantKey   string
		tooMany   bool
		expectErr bool
	}{
		{name: "no address", body: "\nrelays:\n  home:\n    api_key: " + relayTestSecret + "\n", wantKey: "relays.home.address", expectErr: true},
		{name: "no key", body: "\nrelays:\n  home:\n    address: relay.example.net:17444\n", wantKey: "relays.home.api_key", expectErr: true},
		{name: "empty key", body: "\nrelays:\n  home:\n    address: relay.example.net:17444\n    api_key: \"\"\n", wantKey: "relays.home.api_key", expectErr: true},
		{name: "numeric key", body: "\nrelays:\n  home:\n    address: relay.example.net:17444\n    api_key: 12345\n", wantKey: "relays.home.api_key", expectErr: true},
		{name: "bad host", body: withAddress("\"bad!host:17444\""), wantKey: "relays.home.address", expectErr: true},
		{name: "missing port", body: withAddress("relay.example.net"), wantKey: "relays.home.address", expectErr: true},
		{name: "port zero", body: withAddress("relay.example.net:0"), wantKey: "relays.home.address", expectErr: true},
		{name: "short fingerprint", body: withExtra("    fingerprint: abc\n"), wantKey: "relays.home.fingerprint", expectErr: true},
		{name: "non-hex fingerprint", body: withExtra("    fingerprint: " + strings.Repeat("a", 63) + "g\n"), wantKey: "relays.home.fingerprint", expectErr: true},
		{name: "non-bool register", body: withExtra("    register: maybe\n"), wantKey: "relays.home.register", expectErr: true},
		{name: "non-mapping entry", body: "\nrelays:\n  home: yes\n", wantKey: "relays.home", expectErr: true},
		{name: "illegal name", body: "\nrelays:\n  Home:\n    address: relay.example.net:17444\n    api_key: " + relayTestSecret + "\n", wantKey: "relays.Home", expectErr: true},
		{name: "duplicate address", body: "\nrelays:\n  home:\n    address: Relay.Example.NET:17444\n    api_key: " + relayTestSecret + "\n  backup:\n    address: relay.example.net:17444\n    api_key: " + relayTestSecret + "\n", wantKey: "relays", expectErr: true},
		{name: "five registering", body: five, wantKey: "relays", tooMany: true, expectErr: true},
		{name: "four registering one not", body: fourPlusOne},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entries, _, err := parseRelaysSection(relaySectionNode(t, tc.body))
			if !tc.expectErr {
				if err != nil {
					t.Fatalf("parseRelaysSection error = %v, want nil", err)
				}
				if len(entries) != 5 {
					t.Fatalf("parseRelaysSection returned %d entries, want 5", len(entries))
				}
				return
			}
			if err == nil {
				t.Fatal("parseRelaysSection error = nil, want a refusal")
			}
			if !strings.Contains(err.Error(), tc.wantKey) {
				t.Errorf("error does not name %q", tc.wantKey)
			}
			if tc.tooMany {
				if !errors.Is(err, ErrTooManyRelayAddresses) {
					t.Error("error does not match ErrTooManyRelayAddresses")
				}
			} else if !errors.Is(err, ErrInvalidValue) {
				t.Error("error does not match ErrInvalidValue")
			}
			if strings.Contains(tc.body, relayTestSecret) && strings.Contains(err.Error(), relayTestSecret) {
				t.Error("the error text carries the entry's API key")
			}
		})
	}
}

// TestNormalizeRelayField checks the stored forms and the refusal of api_key.
func TestNormalizeRelayField(t *testing.T) {
	address, err := normalizeRelayField("home", "address", stringValue("Relay.Example.Net.:17444"))
	if err != nil || address.String != "relay.example.net:17444" {
		t.Fatalf("normalizeRelayField(address) = %+v, %v; want the canonical address", address, err)
	}
	fingerprint, err := normalizeRelayField("home", "fingerprint", stringValue(strings.Repeat("AB", 32)))
	if err != nil || fingerprint.String != strings.Repeat("ab", 32) {
		t.Fatalf("normalizeRelayField(fingerprint) = %+v, %v; want the lowercase form", fingerprint, err)
	}
	register, err := normalizeRelayField("home", "register", boolValue(true))
	if err != nil || !register.Bool {
		t.Fatalf("normalizeRelayField(register) = %+v, %v; want true", register, err)
	}
	if _, err := normalizeRelayField("home", "api_key", secretValue("shh")); !errors.Is(err, ErrSecretKey) {
		t.Fatalf("normalizeRelayField(api_key) error = %v, want ErrSecretKey", err)
	}
	if _, err := normalizeRelayField("home", "address", stringValue("relay.example.net:0")); !errors.Is(err, ErrInvalidValue) {
		t.Fatalf("normalizeRelayField(bad address) error = %v, want ErrInvalidValue", err)
	}
}

// TestRelaySentinels checks that the relay errors match their own sentinel and
// not ErrUnknownKey, and that the unknown-relay text is the design's message.
func TestRelaySentinels(t *testing.T) {
	err := &unknownRelayError{name: "home", path: "/etc/peers/config.yaml"}
	if !errors.Is(err, ErrUnknownRelay) {
		t.Error("the unknown-relay error does not match ErrUnknownRelay")
	}
	if errors.Is(err, ErrUnknownKey) {
		t.Error("the unknown-relay error matches ErrUnknownKey")
	}
	want := `relay entry "home" does not exist; relay entries are added and removed in the configuration file /etc/peers/config.yaml, where their API key is set`
	if err.Error() != want {
		t.Errorf("unknown-relay text = %q, want %q", err.Error(), want)
	}
	if errors.Is(ErrTooManyRelayAddresses, ErrUnknownKey) || errors.Is(ErrTooManyRelayAddresses, ErrUnknownRelay) {
		t.Error("ErrTooManyRelayAddresses matches another relay sentinel")
	}
}

// TestParseValueRelayKeys checks that ParseValue parses each relay field by its
// kind whether or not the entry exists, and refuses a malformed relay key.
func TestParseValueRelayKeys(t *testing.T) {
	address, err := ParseValue("relays.home.address", "relay.example.net:17444")
	if err != nil || address.Kind != KindString || address.String != "relay.example.net:17444" {
		t.Fatalf("ParseValue(address) = %+v, %v", address, err)
	}
	key, err := ParseValue("relays.home.api_key", "shh")
	if err != nil || key.Kind != KindSecret || key.String != "shh" || !key.SecretIsSet {
		t.Fatalf("ParseValue(api_key) = %+v, %v; want a set secret string", key, err)
	}
	fingerprint, err := ParseValue("relays.home.fingerprint", "abc")
	if err != nil || fingerprint.Kind != KindString || fingerprint.String != "abc" {
		t.Fatalf("ParseValue(fingerprint) = %+v, %v", fingerprint, err)
	}
	register, err := ParseValue("relays.home.register", "true")
	if err != nil || register.Kind != KindBool || !register.Bool {
		t.Fatalf("ParseValue(register) = %+v, %v; want true", register, err)
	}
	if _, err := ParseValue("relays.home.register", "maybe"); !errors.Is(err, ErrInvalidValue) {
		t.Fatalf("ParseValue(register, maybe) error = %v, want ErrInvalidValue", err)
	}
	if _, err := ParseValue("relays.home.address", "123"); !errors.Is(err, ErrInvalidValue) {
		t.Fatalf("ParseValue(address, 123) error = %v, want ErrInvalidValue", err)
	}
	for _, key := range []string{
		"relays.Home.address",
		"relays.home",
		"relays.home.color",
		"relays.home.address.extra",
	} {
		if _, err := ParseValue(key, "x"); !errors.Is(err, ErrUnknownKey) {
			t.Errorf("ParseValue(%q) error = %v, want ErrUnknownKey", key, err)
		}
	}
}
