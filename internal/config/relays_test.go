package config

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// relayTestSecret is a relay API key of the valid form that no error text may
// carry.
const relayTestSecret = "prk_" + "0123456789abcdefghjkmnpqrstvwxyz" + "0123456789abcdefghjk"

// testRelayKey returns a deterministic relay API key of the valid form for a
// seed, so tests can give each entry its own key without literals.
func testRelayKey(seed string) string {
	var b strings.Builder
	b.WriteString("prk_")
	for i := 0; i < len(seed) && b.Len() < 56; i++ {
		c := seed[i]
		switch {
		case c >= '0' && c <= '9':
			b.WriteByte(c)
		case c >= 'a' && c <= 'z' && strings.IndexByte("abcdefghjkmnpqrstvwxyz", c) >= 0:
			b.WriteByte(c)
		default:
			b.WriteByte('x')
		}
	}
	for b.Len() < 56 {
		b.WriteByte('0')
	}
	return b.String()
}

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
		{"relays.0.trust_self_signed", "0", "trust_self_signed"},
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
		"relays.<name>.register",
		"relays.<name>.trust_self_signed",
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
	homeKey := testRelayKey("home")
	backupKey := testRelayKey("backup")
	body := `
relays:
  home:
    address: Relay.Example.Net.:17444
    api_key: ` + homeKey + `
    trust_self_signed: true
  backup:
    address: 192.0.2.10:17445
    api_key: ` + backupKey + `
    register: false
`
	entries, obsolete, err := parseRelaysSection(relaySectionNode(t, body))
	if err != nil {
		t.Fatalf("parseRelaysSection error = %v, want nil", err)
	}
	if len(entries) != 2 {
		t.Fatalf("parseRelaysSection returned %d entries, want 2", len(entries))
	}
	if len(obsolete) != 0 {
		t.Errorf("parseRelaysSection reported obsolete keys %v, want none", obsolete)
	}
	home := entries[0]
	if home.Name != "home" || home.Address != "relay.example.net:17444" || home.APIKey != homeKey {
		t.Errorf("home entry = %+v, want name home, canonical address relay.example.net:17444", home)
	}
	if !home.TrustSelfSigned {
		t.Error("home trust_self_signed = false, want the configured true")
	}
	if !home.Register {
		t.Error("home register = false, want the default true")
	}
	backup := entries[1]
	if backup.Name != "backup" || backup.Address != "192.0.2.10:17445" || backup.APIKey != backupKey {
		t.Errorf("backup entry = %+v, want name backup and address 192.0.2.10:17445", backup)
	}
	if backup.Register {
		t.Error("backup register = true, want the configured false")
	}
	if entries, obsolete, err := parseRelaysSection(nil); err != nil || entries != nil || obsolete != nil {
		t.Fatalf("parseRelaysSection(nil) = %v, %v, %v; want nil, nil, nil", entries, obsolete, err)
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
		{name: "port zero", body: withAddress("relay.example.net:0"), wantKey: "relays.home.address", expectErr: true},
		{name: "non-bool trust_self_signed", body: withExtra("    trust_self_signed: maybe\n"), wantKey: "relays.home.trust_self_signed", expectErr: true},
		{name: "ill-formed key", body: "\nrelays:\n  home:\n    address: relay.example.net:17444\n    api_key: not-a-key\n", wantKey: "relays.home.api_key", expectErr: true},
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

// TestRelayAddressDefaultPort checks that an entry written without a port loads
// on port 443, that a bracketed IPv6 address takes the same default and a bare
// one is refused, and that two spellings of one address are one relay.
func TestRelayAddressDefaultPort(t *testing.T) {
	body := func(address string) string {
		return "\nrelays:\n  home:\n    address: \"" + address + "\"\n    api_key: " + relayTestSecret + "\n"
	}
	for _, tt := range []struct {
		name    string
		address string
		want    string
	}{
		{"host without a port", "relay.example.net", "relay.example.net:443"},
		{"bracketed IPv6 without a port", "[::1]", "[::1]:443"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			entries, _, err := parseRelaysSection(relaySectionNode(t, body(tt.address)))
			if err != nil {
				t.Fatalf("parseRelaysSection error = %v, want nil", err)
			}
			if len(entries) != 1 || entries[0].Address != tt.want {
				t.Fatalf("entries = %+v, want one entry with address %q", entries, tt.want)
			}
		})
	}
	t.Run("bare IPv6", func(t *testing.T) {
		_, _, err := parseRelaysSection(relaySectionNode(t, body("::1")))
		if err == nil {
			t.Fatal("parseRelaysSection accepted a bare IPv6 address")
		}
		if !errors.Is(err, ErrInvalidValue) {
			t.Errorf("error = %v, want ErrInvalidValue", err)
		}
		for _, want := range []string{"relays.home.address", "brackets"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("error %q does not name %q", err, want)
			}
		}
	})
	t.Run("same address in two spellings", func(t *testing.T) {
		two := "\nrelays:\n  home:\n    address: relay.example.net\n    api_key: " + relayTestSecret +
			"\n  backup:\n    address: relay.example.net:443\n    api_key: " + relayTestSecret + "\n"
		_, _, err := parseRelaysSection(relaySectionNode(t, two))
		if err == nil {
			t.Fatal("parseRelaysSection accepted two entries for one relay")
		}
		if !errors.Is(err, ErrInvalidValue) || !strings.Contains(err.Error(), "relays") {
			t.Errorf("error = %v, want an ErrInvalidValue naming relays", err)
		}
		if !strings.Contains(err.Error(), "same address relay.example.net") {
			t.Errorf("error %q does not name the address in display form", err)
		}
		if strings.Contains(err.Error(), ":443") {
			t.Errorf("error %q names the canonical address with its port", err)
		}
	})
}

// TestNormalizeRelayField checks the stored forms and the refusal of api_key.
func TestNormalizeRelayField(t *testing.T) {
	address, err := normalizeRelayField("home", "address", stringValue("Relay.Example.Net.:17444"))
	if err != nil || address.String != "relay.example.net:17444" {
		t.Fatalf("normalizeRelayField(address) = %+v, %v; want the canonical address", address, err)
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
	want := `relay entry "home" does not exist in /etc/peers/config.yaml; add it with peers config relay add home`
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
	trust, err := ParseValue("relays.home.trust_self_signed", "true")
	if err != nil || trust.Kind != KindBool || !trust.Bool {
		t.Fatalf("ParseValue(trust_self_signed) = %+v, %v; want true", trust, err)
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
