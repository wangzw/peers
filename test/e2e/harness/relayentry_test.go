package harness

import (
	"testing"

	"gopkg.in/yaml.v3"
)

// mergedRelays decodes a configuration built through ConfigYAML and returns its
// relays section as name-to-fields.
func mergedRelays(t *testing.T, configYAML string) map[string]map[string]any {
	t.Helper()
	var doc map[string]any
	if err := yaml.Unmarshal([]byte(configYAML), &doc); err != nil {
		t.Fatalf("decoding the merged configuration: %v", err)
	}
	raw, ok := doc["relays"]
	if !ok {
		t.Fatalf("the merged configuration has no relays section:\n%s", configYAML)
	}
	relays, ok := raw.(map[string]any)
	if !ok {
		t.Fatalf("relays decoded as %T, not a mapping", raw)
	}
	out := make(map[string]map[string]any, len(relays))
	for name, entry := range relays {
		fields, ok := entry.(map[string]any)
		if !ok {
			t.Fatalf("relay %q decoded as %T, not a mapping", name, entry)
		}
		out[name] = fields
	}
	return out
}

// TestRelayEntriesYAMLWithoutFingerprint checks that an unpinned entry omits the
// fingerprint key and writes register false as false.
func TestRelayEntriesYAMLWithoutFingerprint(t *testing.T) {
	entry := RelayEntry{
		Name:     "home",
		Address:  "10.0.0.2:17444",
		APIKey:   "prk_example",
		Register: false,
	}
	relays := mergedRelays(t, ConfigYAML(FastTimers, RelayEntriesYAML(entry)))
	fields, ok := relays["home"]
	if !ok {
		t.Fatalf("the entry home is missing: %v", relays)
	}
	if len(fields) != 3 {
		t.Fatalf("the unpinned entry holds %d keys, want 3: %v", len(fields), fields)
	}
	if got := fields["address"]; got != entry.Address {
		t.Errorf("address = %v, want %q", got, entry.Address)
	}
	if got := fields["api_key"]; got != entry.APIKey {
		t.Errorf("api_key = %v, want %q", got, entry.APIKey)
	}
	if _, ok := fields["fingerprint"]; ok {
		t.Errorf("fingerprint is present for an unpinned entry: %v", fields)
	}
	register, ok := fields["register"].(bool)
	if !ok || register {
		t.Errorf("register = %v, want false", fields["register"])
	}
}

// TestRelayEntriesYAMLWithFingerprint checks that a pinned entry writes its
// fingerprint and register true.
func TestRelayEntriesYAMLWithFingerprint(t *testing.T) {
	entry := RelayEntry{
		Name:        "remote",
		Address:     "relay.example.net:17444",
		APIKey:      "prk_example",
		Fingerprint: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
		Register:    true,
	}
	relays := mergedRelays(t, ConfigYAML(FastTimers, RelayEntriesYAML(entry)))
	fields, ok := relays["remote"]
	if !ok {
		t.Fatalf("the entry remote is missing: %v", relays)
	}
	if len(fields) != 4 {
		t.Fatalf("the pinned entry holds %d keys, want 4: %v", len(fields), fields)
	}
	if got := fields["fingerprint"]; got != entry.Fingerprint {
		t.Errorf("fingerprint = %v, want %q", got, entry.Fingerprint)
	}
	register, ok := fields["register"].(bool)
	if !ok || !register {
		t.Errorf("register = %v, want true", fields["register"])
	}
	if got := fields["address"]; got != entry.Address {
		t.Errorf("address = %v, want %q", got, entry.Address)
	}
	if got := fields["api_key"]; got != entry.APIKey {
		t.Errorf("api_key = %v, want %q", got, entry.APIKey)
	}
}

// TestRelayEntriesYAMLTwoEntries checks that two entries merge with the fast
// timers into one configuration holding both.
func TestRelayEntriesYAMLTwoEntries(t *testing.T) {
	first := RelayEntry{Name: "one", Address: "10.0.0.2:17444", APIKey: "prk_first", Register: true}
	second := RelayEntry{
		Name:        "two",
		Address:     "10.0.0.3:17444",
		APIKey:      "prk_second",
		Fingerprint: "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210",
		Register:    false,
	}
	configYAML := ConfigYAML(FastTimers, RelayEntriesYAML(first, second))
	relays := mergedRelays(t, configYAML)
	if len(relays) != 2 {
		t.Fatalf("the configuration holds %d entries, want 2: %v", len(relays), relays)
	}
	if got := relays["one"]["api_key"]; got != first.APIKey {
		t.Errorf("one.api_key = %v, want %q", got, first.APIKey)
	}
	if got := relays["two"]["api_key"]; got != second.APIKey {
		t.Errorf("two.api_key = %v, want %q", got, second.APIKey)
	}
	if got := relays["two"]["fingerprint"]; got != second.Fingerprint {
		t.Errorf("two.fingerprint = %v, want %q", got, second.Fingerprint)
	}
	var doc map[string]any
	if err := yaml.Unmarshal([]byte(configYAML), &doc); err != nil {
		t.Fatalf("decoding the merged configuration: %v", err)
	}
	if _, ok := doc["link"]; !ok {
		t.Errorf("the fast timers were lost in the merge:\n%s", configYAML)
	}
}
