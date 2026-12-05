package config

import (
	"errors"
	"os"
	"testing"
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
    api_key: ` + relayTestSecret + `
    trust_self_signed: false
    register: false
extra:
  keep: value
`

func readConfigBytes(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read config file: %v", err)
	}
	return data
}

// relayRefusalText is the text of a Set refusal: the change text for an
// existing entry and the add text for a name with no entry.
func relayRefusalText(path, name string, add bool) string {
	if add {
		return "relay entries cannot be added through set_config or peers config set; add one with peers config relay add " + name + " at a terminal, or in the configuration file " + path
	}
	return "relay entries cannot be changed through set_config or peers config set; change this entry with peers config relay change " + name + " or remove it with peers config relay remove " + name + " at a terminal, or edit the configuration file " + path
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
			c, path := newRelayCore(t, relaySetBody)
			installCoreForTest(t, c)
			requireRelaySetRefused(t, c, path, key, "home", false)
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
			c, path := newRelayCore(t, relaySetBody)
			installCoreForTest(t, c)
			requireRelaySetRefused(t, c, path, key, "missing", true)
		})
	}
}

// TestRelaySetRefusedBeforeReadingFile checks that the refusal comes before the
// file is read, so a read failure cannot change it.
func TestRelaySetRefusedBeforeReadingFile(t *testing.T) {
	c, path := newRelayCore(t, relaySetBody)
	installCoreForTest(t, c)
	c.readFile = func(string) ([]byte, error) {
		return nil, errors.New("the configuration file must not be read")
	}

	_, err := Set(Actor{}, "relays.home.register", boolValue(false))
	if !errors.Is(err, ErrRelayEntryReadOnly) {
		t.Fatalf("Set(relays.home.register) error = %v, want ErrRelayEntryReadOnly", err)
	}
	if want := relayRefusalText(path, "home", false); err.Error() != want {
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
