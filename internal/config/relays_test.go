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

	"github.com/wangzw/peers/pkg/relay/relayaddr"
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

// TestKeyPatterns checks the five patterns and their order.
func TestKeyPatterns(t *testing.T) {
	want := []string{
		"relays.<name>.address",
		"relays.<name>.api_key",
		"relays.<name>.api_key_env",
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
		{name: "no key", body: "\nrelays:\n  home:\n    address: relay.example.net:17444\n", wantKey: "relays.home", expectErr: true},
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
	want := `relay entry "home" does not exist in /etc/peers/config.yaml; add it with peers relay add home`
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

// relayRefusalText is the text of a Set refusal: the change text for an
// existing entry and the add text for a name with no entry.
func relayRefusalText(path, name string, add bool) string {
	if add {
		return "relay entries cannot be added through set_config or peers-broker config set; add one with peers relay add " + name + " at a terminal, or in the relay entries file " + path
	}
	return "relay entries cannot be changed through set_config or peers-broker config set; change this entry with peers relay change " + name + " or remove it with peers relay remove " + name + " at a terminal, or edit the relay entries file " + path
}

// requireRelaySetRefused runs one Set of a relay key and checks the refusal,
// its exact text and that the file, the entries and the audit log are unchanged.
func requireRelaySetRefused(t *testing.T, c *core, path, key, name string, add bool) {
	t.Helper()
	beforeFile := readConfigBytes(t, path)
	beforeEntries := Relays()
	beforeRecords := countEvent(t, c, EventConfigSet, "")

	_, err := Set(Actor{Account: "ana", Agent: "hostA/ana"}, key, boolValue(true))
	if !errors.Is(err, ErrRelayEntryReadOnly) {
		t.Fatalf("Set(%s) error = %v, want ErrRelayEntryReadOnly", key, err)
	}
	if errors.Is(err, ErrSecretKey) {
		t.Errorf("Set(%s) matches ErrSecretKey, want only ErrRelayEntryReadOnly", key)
	}
	if want := relayRefusalText(path, name, add); err.Error() != want {
		t.Errorf("Set(%s) refusal = %q, want %q", key, err.Error(), want)
	}
	if got := readConfigBytes(t, path); string(got) != string(beforeFile) {
		t.Errorf("the file changed after the refused Set(%s)", key)
	}
	afterEntries := Relays()
	if len(afterEntries) != len(beforeEntries) {
		t.Fatalf("Relays length changed from %d to %d after Set(%s)", len(beforeEntries), len(afterEntries), key)
	}
	for i := range beforeEntries {
		if afterEntries[i] != beforeEntries[i] {
			t.Errorf("entry %d changed from %+v to %+v after Set(%s)", i, beforeEntries[i], afterEntries[i], key)
		}
	}
	if got := countEvent(t, c, EventConfigSet, ""); got != beforeRecords {
		t.Errorf("config_set records = %d, want %d after Set(%s)", got, beforeRecords, key)
	}
}

// TestRelaySetRefusedForExistingEntry checks that Set refuses every key that
// begins with relays. for an entry that exists, including a field the package
// does not know, naming the changing commands.
func TestRelaySetRefusedForExistingEntry(t *testing.T) {
	for _, key := range []string{
		"relays.home.address",
		"relays.home.register",
		"relays.home.trust_self_signed",
		"relays.home.api_key",
		"relays.home.fingerprint",
		"relays.home.address.extra",
		"relays.home",
	} {
		t.Run(key, func(t *testing.T) {
			c, _ := newRelayCore(t, relaySetBody)
			installCoreForTest(t, c)
			requireRelaySetRefused(t, c, c.paths.RelaysFile, key, "home", false)
		})
	}
}

// TestRelaySetRefusedForMissingEntry checks that Set refuses every key under a
// name with no entry with the adding text.
func TestRelaySetRefusedForMissingEntry(t *testing.T) {
	for _, key := range []string{
		"relays.missing.address",
		"relays.missing.register",
		"relays.missing.api_key",
		"relays.missing.color",
		"relays.missing",
	} {
		t.Run(key, func(t *testing.T) {
			c, _ := newRelayCore(t, relaySetBody)
			installCoreForTest(t, c)
			requireRelaySetRefused(t, c, c.paths.RelaysFile, key, "missing", true)
		})
	}
}

// TestRelaySetRefusedBeforeReadingFile checks that the refusal comes before the
// file is read, so a read failure cannot change it.
func TestRelaySetRefusedBeforeReadingFile(t *testing.T) {
	c, _ := newRelayCore(t, relaySetBody)
	installCoreForTest(t, c)
	c.readFile = func(string) ([]byte, error) {
		return nil, errors.New("the configuration file must not be read")
	}

	_, err := Set(Actor{}, "relays.home.register", boolValue(false))
	if !errors.Is(err, ErrRelayEntryReadOnly) {
		t.Fatalf("Set(relays.home.register) error = %v, want ErrRelayEntryReadOnly", err)
	}
	if want := relayRefusalText(c.paths.RelaysFile, "home", false); err.Error() != want {
		t.Errorf("refusal = %q, want %q", err.Error(), want)
	}
}

// TestRelaySetRefusedBeforeValueChecks checks that an unset or mismatched value
// is refused by the relay rule rather than by the key's type.
func TestRelaySetRefusedBeforeValueChecks(t *testing.T) {
	c, path := newRelayCore(t, relaySetBody)
	installCoreForTest(t, c)
	beforeFile := readConfigBytes(t, path)

	for _, tc := range []struct {
		key string
		v   Value
	}{
		{"relays.home.address", boolValue(true)},
		{"relays.home.register", stringValue("true")},
		{"relays.home.address", Value{}},
	} {
		_, err := Set(Actor{}, tc.key, tc.v)
		if !errors.Is(err, ErrRelayEntryReadOnly) {
			t.Errorf("Set(%s, %+v) error = %v, want ErrRelayEntryReadOnly", tc.key, tc.v, err)
		}
		if errors.Is(err, ErrInvalidValue) {
			t.Errorf("Set(%s, %+v) matches ErrInvalidValue, want only ErrRelayEntryReadOnly", tc.key, tc.v)
		}
	}
	if got := readConfigBytes(t, path); string(got) != string(beforeFile) {
		t.Error("the file changed after a refused value")
	}
}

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
	writeRelaysSibling(t, path, body)
	t.Cleanup(c.close)
	return c, path
}

// writeRelaysSibling moves the relays section out of the configuration body the
// caller wrote: relays.yaml gets only that section, and the configuration file
// is rewritten without it, so a test body that carries a relays section gives
// its entries to the relays file the Broker now reads and leaves the
// configuration file without one.
func writeRelaysSibling(t *testing.T, configPath, body string) {
	t.Helper()
	relaysPath := filepath.Join(filepath.Dir(configPath), "relays.yaml")
	config, relays, ok := splitRelaysSection(body)
	if !ok {
		if err := os.Remove(relaysPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
		return
	}
	if err := os.WriteFile(configPath, []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(relaysPath, []byte(relays), 0o600); err != nil {
		t.Fatal(err)
	}
}

// splitRelaysSection splits a test body into the part before its top-level
// relays section and that section, which runs to the next top-level key or the
// end. ok is false when the body has no top-level relays key.
func splitRelaysSection(body string) (config, relays string, ok bool) {
	lines := strings.SplitAfter(body, "\n")
	start, end := -1, len(lines)
	for i, line := range lines {
		trimmed := strings.TrimRight(line, "\r\n")
		if trimmed == "relays:" {
			start = i
			continue
		}
		if start >= 0 && i > start && trimmed != "" && trimmed[0] != ' ' && trimmed[0] != '\t' && trimmed[0] != '#' {
			end = i
			break
		}
	}
	if start < 0 {
		return body, "", false
	}
	var cb, rb strings.Builder
	for i, line := range lines {
		if i >= start && i < end {
			rb.WriteString(line)
		} else {
			cb.WriteString(line)
		}
	}
	return cb.String(), rb.String(), true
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
		{name: "no key", body: entry("    address: relay.example.net:17444\n"), names: []string{"relays.home"}},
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
	want := `relay entry "missing" does not exist in ` + c.paths.RelaysFile + `; add it with peers relay add missing`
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
	events, err := c.readAudit(time.Time{}, 0)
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
		want := "relay entries cannot be changed through set_config or peers-broker config set; change this entry with peers relay change home or remove it with peers relay remove home at a terminal, or edit the relay entries file " + c.paths.RelaysFile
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
		want := "relay entries cannot be added through set_config or peers-broker config set; add one with peers relay add missing at a terminal, or in the relay entries file " + c.paths.RelaysFile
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

// TestValidRelayName checks the relay entry name grammar at both ends of the
// length bound and at each character rule.
func TestValidRelayName(t *testing.T) {
	valid := []string{
		"a",
		"0",
		"z9",
		"r1",
		"ci-relay",
		"a-b-c",
		"a-",
		"a--b",
		"0123456789",
		strings.Repeat("a", 32),
	}
	for _, name := range valid {
		if !ValidRelayName(name) {
			t.Errorf("ValidRelayName(%q) = false, want true", name)
		}
	}
	invalid := []string{
		"",
		"-",
		"-a",
		strings.Repeat("a", 33),
		"A",
		"`",
		"{",
		"é",
		"a_b",
		"a b",
		"a.b",
	}
	for _, name := range invalid {
		if ValidRelayName(name) {
			t.Errorf("ValidRelayName(%q) = true, want false", name)
		}
	}
}

// TestRelayKeyVariable checks the environment variable name of a relay entry's
// API key and that distinct valid names never share one.
func TestRelayKeyVariable(t *testing.T) {
	cases := []struct {
		name string
		want string
	}{
		{"r1", "PEERS_RELAY_API_KEY_R1"},
		{"ci-relay", "PEERS_RELAY_API_KEY_CI_RELAY"},
		{strings.Repeat("a", 32), "PEERS_RELAY_API_KEY_" + strings.Repeat("A", 32)},
	}
	for _, tc := range cases {
		if got := RelayKeyVariable(tc.name); got != tc.want {
			t.Errorf("RelayKeyVariable(%q) = %q, want %q", tc.name, got, tc.want)
		}
	}

	names := []string{"r1", "ci-relay", "a-b", "a-b-c", "ab-c", "a-bc", "0", strings.Repeat("a", 32)}
	seen := make(map[string]string, len(names))
	for _, name := range names {
		v := RelayKeyVariable(name)
		if other, ok := seen[v]; ok {
			t.Errorf("RelayKeyVariable(%q) and RelayKeyVariable(%q) both give %q", other, name, v)
		}
		seen[v] = name
	}
}

// TestNormalizeStartupRelayEntries checks canonical addresses, the missing-port
// default and option order.
func TestNormalizeStartupRelayEntries(t *testing.T) {
	homeKey := testRelayKey("home")
	backupKey := testRelayKey("backup")
	got, err := normalizeStartupRelayEntries([]RelayEntry{
		{Name: "home", Address: "Relay.Example.NET", APIKey: homeKey, Register: true},
		{Name: "backup", Address: "192.0.2.10:17445", APIKey: backupKey, Register: false, TrustSelfSigned: true},
	})
	if err != nil {
		t.Fatalf("normalizeStartupRelayEntries() error = %v", err)
	}
	want := []RelayEntry{
		{Name: "home", Address: "relay.example.net:443", APIKey: homeKey, Register: true},
		{Name: "backup", Address: "192.0.2.10:17445", APIKey: backupKey, Register: false, TrustSelfSigned: true},
	}
	if !relaysEqual(got, want) {
		t.Errorf("entries = %+v, want %+v", got, want)
	}
}

// TestNormalizeStartupRelayEntriesRefuses checks each invalid --relay option:
// the sentinel it wraps, the option it names and that no key value appears.
func TestNormalizeStartupRelayEntriesRefuses(t *testing.T) {
	key := testRelayKey("valid")
	badKey := "prk_" + strings.Repeat("Z", 52)
	five := make([]RelayEntry, 5)
	for i, name := range []string{"one", "two", "three", "four", "five"} {
		five[i] = RelayEntry{Name: name, Address: name + ".example.net:17444", APIKey: testRelayKey(name), Register: true}
	}
	cases := []struct {
		name    string
		in      []RelayEntry
		tooMany bool
		names   []string
	}{
		{
			name:  "bad name",
			in:    []RelayEntry{{Name: "Home", Address: "relay.example.net:17444", APIKey: key}},
			names: []string{"--relay Home"},
		},
		{
			name:  "bad key",
			in:    []RelayEntry{{Name: "home", Address: "relay.example.net:17444", APIKey: badKey}},
			names: []string{"--relay home", RelayKeyVariable("home")},
		},
		{
			name: "duplicate name",
			in: []RelayEntry{
				{Name: "home", Address: "relay.example.net:17444", APIKey: key},
				{Name: "home", Address: "other.example.net:17444", APIKey: testRelayKey("other")},
			},
			names: []string{"--relay home"},
		},
		{
			name: "duplicate address",
			in: []RelayEntry{
				{Name: "home", Address: "relay.example.net", APIKey: key},
				{Name: "backup", Address: "Relay.Example.NET:443", APIKey: testRelayKey("backup")},
			},
			names: []string{"--relay backup"},
		},
		{
			name:  "bad address",
			in:    []RelayEntry{{Name: "home", Address: "bad!host:17444", APIKey: key}},
			names: []string{"--relay home"},
		},
		{
			name:    "five registering",
			in:      five,
			tooMany: true,
			names:   []string{"--relay five"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := normalizeStartupRelayEntries(tc.in)
			if err == nil {
				t.Fatal("normalizeStartupRelayEntries accepted an invalid option")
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
			for _, entry := range tc.in {
				if entry.APIKey != "" && strings.Contains(err.Error(), entry.APIKey) {
					t.Errorf("the error text carries the relay API key of %q: %v", entry.Name, err)
				}
			}
		})
	}
}

// TestDocumentSetRelaysReplacesSection checks that setRelays replaces the
// relays section in order and that the encoded bytes round-trip with the other
// keys kept.
func TestDocumentSetRelaysReplacesSection(t *testing.T) {
	doc, err := parseConfigFile([]byte("broker:\n  public: true\nrelays:\n  old:\n    address: old.example.net:17444\n    api_key: " + testRelayKey("old") + "\n"))
	if err != nil {
		t.Fatalf("parseConfigFile() error = %v", err)
	}
	entries := []RelayEntry{
		{Name: "z", Address: "z.example.net:443", APIKey: testRelayKey("z"), Register: true},
		{Name: "a", Address: "a.example.net:17445", APIKey: testRelayKey("a"), TrustSelfSigned: true},
	}
	doc.setRelays(entries)
	data, err := doc.bytes()
	if err != nil {
		t.Fatalf("bytes() error = %v", err)
	}
	back, err := parseRelaysDocument(data)
	if err != nil {
		t.Fatalf("parseRelaysDocument(encoded) error = %v", err)
	}
	if !relaysEqual(back.relays, entries) {
		t.Errorf("encoded relays = %+v, want %+v", back.relays, entries)
	}
	if v, ok := back.values["broker.public"]; !ok || !v.Bool {
		t.Errorf("encoded broker.public = %+v, %v; want true", v, ok)
	}
}

// TestEmbeddedRelaySetRefused checks that Set refuses every relay key of an
// embedded Broker with the embedded text, changing no entry and writing no file.
func TestEmbeddedRelaySetRefused(t *testing.T) {
	c := newEmbeddedSetCore(t, "")
	writes := 0
	c.writeFile = func(string, []byte, Mode) error {
		writes++
		return errors.New("an in-memory embedded Broker writes no file")
	}
	before := Relays()

	for _, key := range []string{"relays.r1.address", "relays.home.register", "relays.r1"} {
		_, err := Set(Actor{Account: "ana", Agent: "hostA/ana"}, key, stringValue("relay.example.net:443"))
		if !errors.Is(err, ErrRelayEntryReadOnly) {
			t.Fatalf("Set(%s) error = %v, want ErrRelayEntryReadOnly", key, err)
		}
		if errors.Is(err, ErrSecretKey) || errors.Is(err, ErrInvalidValue) {
			t.Errorf("Set(%s) matches another sentinel, want only ErrRelayEntryReadOnly", key)
		}
		if err.Error() != embeddedRelayReadOnlyText {
			t.Errorf("Set(%s) refusal = %q, want %q", key, err.Error(), embeddedRelayReadOnlyText)
		}
	}

	if writes != 0 {
		t.Errorf("Set called the write seam %d times, want 0", writes)
	}
	if got := Relays(); !relaysEqual(got, before) {
		t.Errorf("Relays() = %+v, want %+v", got, before)
	}
}

// TestValidRelayKeyVariable checks the exported api_key_env rule against the
// grammar boundaries and key-shaped names, which the file parser and cmd/peers
// share.
func TestValidRelayKeyVariable(t *testing.T) {
	longest := "a" + strings.Repeat("B", 127)
	for _, name := range []string{"A", "_", "PEERS_KEY_HOME", longest} {
		if !ValidRelayKeyVariable(name) {
			t.Errorf("ValidRelayKeyVariable(%q) = false, want true", name)
		}
	}
	for _, name := range []string{"", "PEERS-KEY", "1ABC", strings.Repeat("A", 129), relayTestSecret} {
		if ValidRelayKeyVariable(name) {
			t.Errorf("ValidRelayKeyVariable(%q) = true, want false", name)
		}
	}
}

// TestRelayEntryAPIKeyEnvGrammar checks the api_key_env grammar at its edges,
// the exclusivity of api_key and api_key_env, and that a field outside the
// five is ignored.
func TestRelayEntryAPIKeyEnvGrammar(t *testing.T) {
	longest := "a" + strings.Repeat("B", 127)
	for _, variable := range []string{"A", "_", "PEERS_KEY_HOME", longest} {
		body := "\nrelays:\n  home:\n    address: relay.example.net:17444\n    api_key_env: " + variable + "\n"
		entries, _, err := parseRelaysSection(relaySectionNode(t, body))
		if err != nil {
			t.Errorf("api_key_env %q (%d characters) rejected: %v", variable, len(variable), err)
			continue
		}
		if len(entries) != 1 || entries[0].APIKeyEnv != variable || entries[0].APIKey != "" {
			t.Errorf("entry with api_key_env %q = %+v, want APIKeyEnv %q and no resolved key", variable, entries, variable)
		}
	}
	for _, variable := range []string{"PEERS-KEY", "1ABC", strings.Repeat("A", 129), ""} {
		body := "\nrelays:\n  home:\n    address: relay.example.net:17444\n    api_key_env: \"" + variable + "\"\n"
		_, _, err := parseRelaysSection(relaySectionNode(t, body))
		if err == nil {
			t.Errorf("api_key_env %q accepted, want a refusal", variable)
			continue
		}
		if !errors.Is(err, ErrInvalidValue) || !strings.Contains(err.Error(), "relays.home.api_key_env") {
			t.Errorf("api_key_env %q error = %v, want ErrInvalidValue naming relays.home.api_key_env", variable, err)
		}
	}

	keyShaped := "\nrelays:\n  home:\n    address: relay.example.net:17444\n    api_key_env: \"" + relayTestSecret + "\"\n"
	if _, _, err := parseRelaysSection(relaySectionNode(t, keyShaped)); err == nil || !errors.Is(err, ErrInvalidValue) || !strings.Contains(err.Error(), "relays.home.api_key_env") || strings.Contains(err.Error(), relayTestSecret) {
		t.Errorf("key-shaped api_key_env error = %v, want ErrInvalidValue naming relays.home.api_key_env without the name", err)
	}

	both := "\nrelays:\n  home:\n    address: relay.example.net:17444\n    api_key: " + relayTestSecret + "\n    api_key_env: PEERS_KEY_HOME\n"
	if _, _, err := parseRelaysSection(relaySectionNode(t, both)); err == nil || !errors.Is(err, ErrInvalidValue) || !strings.Contains(err.Error(), "relays.home") {
		t.Errorf("entry with both forms error = %v, want ErrInvalidValue naming relays.home", err)
	}
	neither := "\nrelays:\n  home:\n    address: relay.example.net:17444\n"
	if _, _, err := parseRelaysSection(relaySectionNode(t, neither)); err == nil || !errors.Is(err, ErrInvalidValue) || !strings.Contains(err.Error(), "relays.home") {
		t.Errorf("entry with neither form error = %v, want ErrInvalidValue naming relays.home", err)
	}
	extra := "\nrelays:\n  home:\n    address: relay.example.net:17444\n    api_key_env: PEERS_KEY_HOME\n    color: red\n"
	if entries, _, err := parseRelaysSection(relaySectionNode(t, extra)); err != nil || len(entries) != 1 {
		t.Errorf("entry with an extra field = %+v, %v; want it ignored", entries, err)
	}
}

// setRelayLookup replaces the process-environment seam for a test.
func setRelayLookup(t *testing.T, lookup func(string) (string, bool)) {
	t.Helper()
	old := lookupRelayEnv
	lookupRelayEnv = lookup
	t.Cleanup(func() { lookupRelayEnv = old })
}

// TestResolveRelayKeyVariables checks resolution of api_key_env through the
// seam for a set, unset, empty and malformed variable and for a nil lookup, and
// that errors name the entry and the variable and carry no value.
func TestResolveRelayKeyVariables(t *testing.T) {
	home := RelayEntry{Name: "home", Address: "relay.example.net:17444", APIKeyEnv: "PEERS_KEY_HOME"}
	direct := RelayEntry{Name: "other", Address: "relay.example.net:17445", APIKey: relayTestSecret}
	lookupCalled := false
	setRelayLookup(t, func(name string) (string, bool) {
		lookupCalled = true
		if name != "PEERS_KEY_HOME" {
			return "", false
		}
		return relayTestSecret, true
	})
	got, err := resolveRelayKeyVariables([]RelayEntry{direct, home}, lookupRelayEnv)
	if err != nil {
		t.Fatalf("resolveRelayKeyVariables error = %v", err)
	}
	if !lookupCalled {
		t.Error("the lookup seam was not called")
	}
	want := []RelayEntry{direct, {Name: "home", Address: "relay.example.net:17444", APIKey: relayTestSecret, APIKeyEnv: "PEERS_KEY_HOME"}}
	if !relaysEqual(got, want) {
		t.Errorf("resolved entries = %+v, want %+v", got, want)
	}

	const badValue = "bad-variable-value-42"
	for _, tc := range []struct {
		name   string
		lookup func(string) (string, bool)
		value  string
	}{
		{name: "unset", lookup: func(string) (string, bool) { return "", false }},
		{name: "empty", lookup: func(string) (string, bool) { return "", true }},
		{name: "malformed", lookup: func(string) (string, bool) { return badValue, true }, value: badValue},
		{name: "nil lookup", lookup: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := resolveRelayKeyVariables([]RelayEntry{home}, tc.lookup)
			if err == nil {
				t.Fatal("resolveRelayKeyVariables succeeded, want a refusal")
			}
			if !errors.Is(err, ErrRelayKeyVariable) || !errors.Is(err, ErrInvalidValue) {
				t.Errorf("error = %v, want ErrRelayKeyVariable and ErrInvalidValue", err)
			}
			for _, want := range []string{"relays.home.api_key_env", "PEERS_KEY_HOME"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not name %q", err.Error(), want)
				}
			}
			if tc.value != "" && strings.Contains(err.Error(), tc.value) {
				t.Errorf("error %q carries the variable's value", err.Error())
			}
		})
	}

	// An entry that stores api_key needs no lookup.
	setRelayLookup(t, nil)
	got, err = resolveRelayKeyVariables([]RelayEntry{direct}, lookupRelayEnv)
	if err != nil || !relaysEqual(got, []RelayEntry{direct}) {
		t.Errorf("direct entry resolution = %+v, %v; want it unchanged", got, err)
	}
}
