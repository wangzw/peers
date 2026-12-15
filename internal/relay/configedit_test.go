package relay

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/wangzw/peers/internal/relay/relayusers"
)

// withoutConfigListenProbe replaces the listen probe with one that always
// succeeds, for a test whose change reaches the probe without testing it.
func withoutConfigListenProbe(t *testing.T) {
	t.Helper()
	old := configSetProbeAddr
	configSetProbeAddr = func(string) error { return nil }
	t.Cleanup(func() { configSetProbeAddr = old })
}

// configEntriesByKey indexes entries by key and fails on a duplicate.
func configEntriesByKey(t *testing.T, entries []ConfigEntry) map[string]ConfigEntry {
	t.Helper()
	byKey := make(map[string]ConfigEntry, len(entries))
	for _, entry := range entries {
		if _, dup := byKey[entry.Key]; dup {
			t.Fatalf("entry %s appears twice", entry.Key)
		}
		byKey[entry.Key] = entry
	}
	return byKey
}

// checkConfigEntry asserts that entries holds key with the value and type.
func checkConfigEntry(t *testing.T, entries map[string]ConfigEntry, key string, want any) {
	t.Helper()
	entry, ok := entries[key]
	if !ok {
		t.Fatalf("no entry for %s", key)
	}
	if !reflect.DeepEqual(entry.Value, want) {
		t.Errorf("%s value = %#v, want %#v", key, entry.Value, want)
	}
}

// readRelayTestFile reads path for a test.
func readRelayTestFile(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return data
}

// fixedConfigKeyCount returns the number of fixed keys in the key table.
func fixedConfigKeyCount() int {
	count := 0
	for i := range configKeyTable {
		if _, perUser := userLimitLeaf(configKeyTable[i].name); !perUser {
			count++
		}
	}
	return count
}

// TestListConfigValues checks that list gives every fixed key with its default
// or derived value and every per-user limit the file sets, sorted by key.
func TestListConfigValues(t *testing.T) {
	t.Run("template", func(t *testing.T) {
		path := writeRelayConfig(t, string(ConfigTemplate()))
		entries, err := ListConfigValues(path, "/srv/level-data")
		if err != nil {
			t.Fatalf("ListConfigValues: %v", err)
		}
		if len(entries) != fixedConfigKeyCount() {
			t.Fatalf("list returned %d entries, want %d", len(entries), fixedConfigKeyCount())
		}
		for i := 1; i < len(entries); i++ {
			if entries[i-1].Key >= entries[i].Key {
				t.Errorf("entries are not sorted: %s then %s", entries[i-1].Key, entries[i].Key)
			}
		}
		byKey := configEntriesByKey(t, entries)
		checkConfigEntry(t, byKey, "relay.address", "")
		checkConfigEntry(t, byKey, "relay.tls", "self_signed")
		checkConfigEntry(t, byKey, "relay.listen", ":443")
		checkConfigEntry(t, byKey, "relay.data_dir", "/srv/level-data")
		checkConfigEntry(t, byKey, "relay.trusted_gateways", []string{})
		checkConfigEntry(t, byKey, "relay.max_connections", int64(2048))
		checkConfigEntry(t, byKey, "relay.heartbeat_interval", "15s")
		checkConfigEntry(t, byKey, "limits.registrations", int64(64))
		checkConfigEntry(t, byKey, "limits.control_connections", int64(256))
		checkConfigEntry(t, byKey, "limits.link_connection_bandwidth", int64(1048576))
		checkConfigEntry(t, byKey, "limits.file_connection_bandwidth", int64(524288))
		checkConfigEntry(t, byKey, "limits.quota", int64(0))
		checkConfigEntry(t, byKey, "limits.quota_period", "month")
		checkConfigEntry(t, byKey, "log.level", "info")
		checkConfigEntry(t, byKey, "update.check", true)
		checkConfigEntry(t, byKey, "update.check_interval", "24h0m0s")
		if byKey["relay.trusted_gateways"].Type != ConfigTypeStringList {
			t.Errorf("relay.trusted_gateways type = %q, want %q", byKey["relay.trusted_gateways"].Type, ConfigTypeStringList)
		}
		if got, want := byKey["relay.max_connections"].Doc, configKeySpecs["relay.max_connections"].doc; got != want || got == "" {
			t.Errorf("relay.max_connections doc = %q, want %q", got, want)
		}
		if byKey["relay.max_connections"].Type != ConfigTypeInt {
			t.Errorf("relay.max_connections type = %q, want %q", byKey["relay.max_connections"].Type, ConfigTypeInt)
		}
		if byKey["relay.heartbeat_interval"].Type != ConfigTypeDuration {
			t.Errorf("relay.heartbeat_interval type = %q, want %q", byKey["relay.heartbeat_interval"].Type, ConfigTypeDuration)
		}
		if byKey["update.check"].Type != ConfigTypeBool {
			t.Errorf("update.check type = %q, want %q", byKey["update.check"].Type, ConfigTypeBool)
		}
		if byKey["limits.quota"].Type != ConfigTypeInt {
			t.Errorf("limits.quota type = %q, want %q", byKey["limits.quota"].Type, ConfigTypeInt)
		}
		if byKey["limits.quota_period"].Type != ConfigTypeString {
			t.Errorf("limits.quota_period type = %q, want %q", byKey["limits.quota_period"].Type, ConfigTypeString)
		}
		for key := range byKey {
			if strings.Contains(key, "tls_cert_file") || strings.Contains(key, "tls_key_file") {
				t.Errorf("list returned the obsolete key %s", key)
			}
		}
	})

	t.Run("quota overrides including explicit zero", func(t *testing.T) {
		path := writeRelayConfig(t, `limits:
  quota: 10485760
  quota_period: day
user_limits:
  alice:
    quota: 0
  bob:
    quota_period: week
`)
		entries, err := ListConfigValues(path, "/srv/level-data")
		if err != nil {
			t.Fatalf("ListConfigValues: %v", err)
		}
		if got := len(entries); got != fixedConfigKeyCount()+2 {
			t.Fatalf("list returned %d entries, want %d", got, fixedConfigKeyCount()+2)
		}
		byKey := configEntriesByKey(t, entries)
		checkConfigEntry(t, byKey, "limits.quota", int64(10485760))
		checkConfigEntry(t, byKey, "limits.quota_period", "day")
		checkConfigEntry(t, byKey, "user_limits.alice.quota", int64(0))
		checkConfigEntry(t, byKey, "user_limits.bob.quota_period", "week")
		if _, ok := byKey["user_limits.alice.quota_period"]; ok {
			t.Error("list returned a per-user quota period the file does not set")
		}
		if _, ok := byKey["user_limits.bob.quota"]; ok {
			t.Error("list returned a per-user quota the file does not set")
		}

		entry, err := GetConfigValue(path, "/srv/level-data", "user_limits.alice.quota")
		if err != nil {
			t.Fatalf("GetConfigValue(user_limits.alice.quota): %v", err)
		}
		if !reflect.DeepEqual(entry.Value, int64(0)) {
			t.Errorf("user_limits.alice.quota = %#v, want 0", entry.Value)
		}
		entry, err = GetConfigValue(path, "/srv/level-data", "user_limits.carol.quota")
		if err != nil {
			t.Fatalf("GetConfigValue(user_limits.carol.quota): %v", err)
		}
		if !reflect.DeepEqual(entry.Value, int64(10485760)) {
			t.Errorf("user_limits.carol.quota = %#v, want the effective 10485760", entry.Value)
		}
		entry, err = GetConfigValue(path, "/srv/level-data", "user_limits.carol.quota_period")
		if err != nil {
			t.Fatalf("GetConfigValue(user_limits.carol.quota_period): %v", err)
		}
		if !reflect.DeepEqual(entry.Value, "day") {
			t.Errorf("user_limits.carol.quota_period = %#v, want the effective day", entry.Value)
		}
	})

	t.Run("per-user limits", func(t *testing.T) {
		path := writeRelayConfig(t, `relay:
  address: relay.example.test:17444
user_limits:
  alice:
    registrations: 128
    bandwidth: 2097152
`)
		entries, err := ListConfigValues(path, "/srv/level-data")
		if err != nil {
			t.Fatalf("ListConfigValues: %v", err)
		}
		if len(entries) != fixedConfigKeyCount()+2 {
			t.Fatalf("list returned %d entries, want %d", len(entries), fixedConfigKeyCount()+2)
		}
		byKey := configEntriesByKey(t, entries)
		checkConfigEntry(t, byKey, "user_limits.alice.registrations", int64(128))
		checkConfigEntry(t, byKey, "user_limits.alice.bandwidth", int64(2097152))
		checkConfigEntry(t, byKey, "relay.address", "relay.example.test:17444")
		checkConfigEntry(t, byKey, "limits.control_connections", int64(256))
		if _, ok := byKey["user_limits.alice.relayed_connections"]; ok {
			t.Error("list returned a per-user limit the file does not set")
		}
		if got, want := byKey["user_limits.alice.registrations"].Doc, configKeySpecs["user_limits.<user>.registrations"].doc; got != want || got == "" {
			t.Errorf("user_limits.alice.registrations doc = %q, want %q", got, want)
		}
	})

	t.Run("canonical address", func(t *testing.T) {
		path := writeRelayConfig(t, "relay:\n  address: Relay.Example.Test\n")
		entries, err := ListConfigValues(path, "/srv/level-data")
		if err != nil {
			t.Fatalf("ListConfigValues: %v", err)
		}
		checkConfigEntry(t, configEntriesByKey(t, entries), "relay.address", "relay.example.test:443")
	})

	t.Run("every error in file order", func(t *testing.T) {
		path := writeRelayConfig(t, "relay:\n  nosuch: 1\n  alsomissing: 2\n")
		_, err := ListConfigValues(path, "/srv/level-data")
		if err == nil {
			t.Fatal("ListConfigValues = nil error")
		}
		first := strings.Index(err.Error(), "relay.nosuch")
		second := strings.Index(err.Error(), "relay.alsomissing")
		if first < 0 || second < 0 {
			t.Fatalf("error = %q, want both keys", err)
		}
		if first > second {
			t.Errorf("errors are not in file order: %q", err)
		}
	})
}

// TestConfigKeyNames checks that completion gets every fixed key, sorted, and no
// per-user limit key.
func TestConfigKeyNames(t *testing.T) {
	names := ConfigKeyNames()
	if len(names) != fixedConfigKeyCount() {
		t.Fatalf("ConfigKeyNames returned %d names, want %d", len(names), fixedConfigKeyCount())
	}
	for i := 1; i < len(names); i++ {
		if names[i-1] >= names[i] {
			t.Errorf("names are not sorted: %s then %s", names[i-1], names[i])
		}
	}
	for _, name := range names {
		if strings.HasPrefix(name, "user_limits.") {
			t.Errorf("ConfigKeyNames returned the per-user key %s", name)
		}
	}
}

// TestGetConfigValue checks that get returns one key's value and refuses an
// unknown, obsolete or quota key with its own reason.
func TestGetConfigValue(t *testing.T) {
	path := writeRelayConfig(t, string(ConfigTemplate()))
	for key, want := range map[string]any{
		"relay.address":                    "",
		"relay.listen":                     ":443",
		"relay.data_dir":                   "/srv/level-data",
		"limits.registrations":             int64(64),
		"limits.link_connection_bandwidth": int64(1048576),
		"limits.file_connection_bandwidth": int64(524288),
		"limits.quota":                     int64(0),
		"limits.quota_period":              "month",
	} {
		entry, err := GetConfigValue(path, "/srv/level-data", key)
		if err != nil {
			t.Fatalf("GetConfigValue(%s): %v", key, err)
		}
		if entry.Key != key {
			t.Errorf("GetConfigValue(%s) key = %q", key, entry.Key)
		}
		if entry.Doc != configKeySpecs[key].doc || entry.Doc == "" {
			t.Errorf("GetConfigValue(%s) doc = %q, want %q", key, entry.Doc, configKeySpecs[key].doc)
		}
		if !reflect.DeepEqual(entry.Value, want) {
			t.Errorf("GetConfigValue(%s) = %#v, want %#v", key, entry.Value, want)
		}
	}

	for key, want := range map[string][]string{
		"relay.nosuch":        {"unknown configuration key"},
		"relay.tls_cert_file": {"no longer used"},
		"relay.tls_key_file":  {"no longer used"},
	} {
		if _, err := GetConfigValue(path, "/srv/level-data", key); err == nil {
			t.Errorf("GetConfigValue(%s) = nil error", key)
		} else {
			for _, sub := range want {
				if !strings.Contains(err.Error(), sub) {
					t.Errorf("GetConfigValue(%s) error = %q, want %q", key, err, sub)
				}
			}
		}
	}

	perUser := writeRelayConfig(t, "relay:\n  address: relay.example.test:17444\nuser_limits:\n  alice:\n    registrations: 128\n")
	entry, err := GetConfigValue(perUser, "/srv/level-data", "user_limits.alice.registrations")
	if err != nil {
		t.Fatalf("GetConfigValue(per-user): %v", err)
	}
	if !reflect.DeepEqual(entry.Value, int64(128)) {
		t.Errorf("per-user value = %#v, want 128", entry.Value)
	}
	if got, want := entry.Doc, configKeySpecs["user_limits.<user>.registrations"].doc; got != want || got == "" {
		t.Errorf("per-user doc = %q, want %q", got, want)
	}
}

// TestSetConfigValueKinds checks that set parses every value kind and writes a
// file the loader reads back with the new value.
func TestSetConfigValueKinds(t *testing.T) {
	withoutConfigListenProbe(t)
	cases := []struct {
		key, value string
		want       any
	}{
		{"relay.address", "Relay.Example.Test", "relay.example.test:443"},
		{"relay.tls", "off", "off"},
		{"relay.listen", "127.0.0.1:17444", "127.0.0.1:17444"},
		{"relay.data_dir", "/srv/relay-data", "/srv/relay-data"},
		{"relay.trusted_gateways", "[127.0.0.1, 10.0.0.0/8]", []string{"127.0.0.1/32", "10.0.0.0/8"}},
		{"relay.client_address_header", "X-Real-IP", "X-Real-IP"},
		{"relay.max_connections", "4096", int64(4096)},
		{"relay.max_unauthenticated", "1024", int64(1024)},
		{"relay.max_unauthenticated_per_source", "8", int64(8)},
		{"relay.max_relayed_connections", "256", int64(256)},
		{"relay.bandwidth", "33554432", int64(33554432)},
		{"relay.handshake_timeout", "20s", "20s"},
		{"relay.heartbeat_interval", "20s", "20s"},
		{"relay.registration_timeout", "90s", "1m30s"},
		{"relay.stream_write_timeout", "40s", "40s"},
		{"relay.accept_timeout", "20s", "20s"},
		{"relay.token_lifetime", "15s", "15s"},
		{"relay.pair_timeout", "10s", "10s"},
		{"relay.idle_timeout", "3m", "3m0s"},
		{"relay.usage_log_interval", "20m", "20m0s"},
		{"limits.registrations", "128", int64(128)},
		{"limits.relayed_connections", "64", int64(64)},
		{"limits.control_connections", "512", int64(512)},
		{"limits.attempts_per_minute", "1200", int64(1200)},
		{"limits.dials_per_target_per_minute", "240", int64(240)},
		{"limits.bandwidth", "2097152", int64(2097152)},
		{"limits.link_connection_bandwidth", "4194304", int64(4194304)},
		{"limits.file_connection_bandwidth", "131072", int64(131072)},
		{"limits.quota", "10485760", int64(10485760)},
		{"limits.quota_period", "day", "day"},
		{"log.level", "debug", "debug"},
		{"update.check", "false", false},
		{"update.check_interval", "12h", "12h0m0s"},
		{"user_limits.alice.registrations", "128", int64(128)},
		{"user_limits.alice.link_connection_bandwidth", "3145728", int64(3145728)},
		{"user_limits.alice.file_connection_bandwidth", "262144", int64(262144)},
		{"user_limits.alice.quota", "0", int64(0)},
		{"user_limits.alice.quota_period", "week", "week"},
	}
	for _, tc := range cases {
		t.Run(strings.ReplaceAll(tc.key, ".", "_"), func(t *testing.T) {
			path := writeRelayConfig(t, string(ConfigTemplate()))
			change, err := SetConfigValue(path, "/srv/level-data", tc.key, tc.value)
			if err != nil {
				t.Fatalf("SetConfigValue(%s, %s): %v", tc.key, tc.value, err)
			}
			if !reflect.DeepEqual(change.New, tc.want) {
				t.Errorf("change.New = %#v, want %#v", change.New, tc.want)
			}
			entry, err := GetConfigValue(path, "/srv/level-data", tc.key)
			if err != nil {
				t.Fatalf("GetConfigValue(%s): %v", tc.key, err)
			}
			if !reflect.DeepEqual(entry.Value, tc.want) {
				t.Errorf("value after set = %#v, want %#v", entry.Value, tc.want)
			}
		})
	}
}

// relayCommentLines returns the comment lines of a file with their original
// indentation, in order.
func relayCommentLines(content string) []string {
	var lines []string
	for _, line := range strings.Split(content, "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "#") {
			lines = append(lines, line)
		}
	}
	return lines
}

// relayKeyLines returns the configuration keys of a file, in order, as full
// names.
func relayKeyLines(content string) []string {
	sections := map[string]bool{"relay": true, "limits": true, "user_limits": true, "log": true, "update": true}
	var out []string
	section := ""
	for _, line := range strings.Split(content, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		colon := strings.IndexByte(trimmed, ':')
		if colon <= 0 {
			continue
		}
		name := strings.TrimSpace(trimmed[:colon])
		rest := strings.TrimSpace(trimmed[colon+1:])
		if rest == "" && sections[name] {
			section = name
			continue
		}
		full := section + "." + name
		if section == "user_limits" {
			full = "user_limits.<user>." + name
		}
		if _, ok := configKeySpecs[full]; ok {
			out = append(out, full)
		}
	}
	return out
}

// TestSetConfigValueKeepsTemplate checks that a set on the installed template
// keeps every comment line with its original indentation and the order of every
// key.
func TestSetConfigValueKeepsTemplate(t *testing.T) {
	withoutConfigListenProbe(t)
	path := writeRelayConfig(t, string(ConfigTemplate()))
	before := string(readRelayTestFile(t, path))
	if _, err := SetConfigValue(path, "/srv/level-data", "relay.tls", "off"); err != nil {
		t.Fatalf("SetConfigValue: %v", err)
	}
	after := string(readRelayTestFile(t, path))

	if got, want := relayCommentLines(after), relayCommentLines(before); !reflect.DeepEqual(got, want) {
		t.Errorf("comment lines changed:\n got %v\nwant %v", got, want)
	}
	if got, want := relayKeyLines(after), relayKeyLines(before); !reflect.DeepEqual(got, want) {
		t.Errorf("key order changed:\n got %v\nwant %v", got, want)
	}
}

// TestSetConfigValueFillsPlaceholders checks that a set fills in a commented
// placeholder line and adds a key where its section or user is absent.
func TestSetConfigValueFillsPlaceholders(t *testing.T) {
	withoutConfigListenProbe(t)
	t.Run("relay.address", func(t *testing.T) {
		path := writeRelayConfig(t, string(ConfigTemplate()))
		if _, err := SetConfigValue(path, "/srv/level-data", "relay.address", "relay.example.test:17444"); err != nil {
			t.Fatalf("SetConfigValue: %v", err)
		}
		content := string(readRelayTestFile(t, path))
		if strings.Contains(content, "# address: relay.example.test") {
			t.Error("the commented address placeholder line is still there")
		}
		cfg, err := LoadConfig(path)
		if err != nil {
			t.Fatalf("LoadConfig: %v", err)
		}
		if cfg.address != "relay.example.test:17444" {
			t.Errorf("address = %q, want relay.example.test:17444", cfg.address)
		}
	})

	t.Run("limits.control_connections", func(t *testing.T) {
		path := writeRelayConfig(t, string(ConfigTemplate()))
		if _, err := SetConfigValue(path, "/srv/level-data", "limits.control_connections", "300"); err != nil {
			t.Fatalf("SetConfigValue: %v", err)
		}
		content := string(readRelayTestFile(t, path))
		if strings.Contains(content, "# control_connections: 256") {
			t.Error("the commented control_connections placeholder line is still there")
		}
		cfg, err := LoadConfig(path)
		if err != nil {
			t.Fatalf("LoadConfig: %v", err)
		}
		if cfg.limits.controlConnections != 300 {
			t.Errorf("control_connections = %d, want 300", cfg.limits.controlConnections)
		}
	})

	t.Run("new user_limits user", func(t *testing.T) {
		path := writeRelayConfig(t, string(ConfigTemplate()))
		if _, err := SetConfigValue(path, "/srv/level-data", "user_limits.alice.registrations", "128"); err != nil {
			t.Fatalf("SetConfigValue: %v", err)
		}
		content := string(readRelayTestFile(t, path))
		if !strings.HasSuffix(content, "user_limits:\n  alice:\n    registrations: 128\n") {
			t.Errorf("the user_limits section is not at the end of the file:\n%s", content)
		}
		cfg, err := LoadConfig(path)
		if err != nil {
			t.Fatalf("LoadConfig: %v", err)
		}
		if got := cfg.userLimits["alice"].registrations; got != 128 {
			t.Errorf("alice.registrations = %d, want 128", got)
		}
	})
}

// TestSetConfigValueRecordsAnUnchangedEffectiveValue checks that a set whose
// effective value already matched is still written, so an absent key set to its
// default and an address set to its canonical form are recorded.
func TestSetConfigValueRecordsAnUnchangedEffectiveValue(t *testing.T) {
	t.Run("missing key set to its default", func(t *testing.T) {
		path := writeRelayConfig(t, string(ConfigTemplate()))
		before := readRelayTestFile(t, path)
		if _, err := SetConfigValue(path, "/srv/level-data", "limits.control_connections", "256"); err != nil {
			t.Fatalf("SetConfigValue: %v", err)
		}
		after := readRelayTestFile(t, path)
		if reflect.DeepEqual(after, before) {
			t.Fatal("the file did not change; setting the missing key to its default was not recorded")
		}
		if strings.Contains(string(after), "# control_connections: 256") {
			t.Error("the commented control_connections placeholder line is still there")
		}
		cfg, err := LoadConfig(path)
		if err != nil {
			t.Fatalf("LoadConfig: %v", err)
		}
		if cfg.limits.controlConnections != 256 {
			t.Errorf("control_connections = %d, want 256", cfg.limits.controlConnections)
		}
	})

	t.Run("address set to its canonical form", func(t *testing.T) {
		path := writeRelayConfig(t, string(ConfigTemplate()))
		if _, err := SetConfigValue(path, "/srv/level-data", "relay.address", "Relay.Example.Test"); err != nil {
			t.Fatalf("SetConfigValue(address): %v", err)
		}
		before := readRelayTestFile(t, path)
		if _, err := SetConfigValue(path, "/srv/level-data", "relay.address", "relay.example.test:443"); err != nil {
			t.Fatalf("SetConfigValue(canonical address): %v", err)
		}
		after := readRelayTestFile(t, path)
		if reflect.DeepEqual(after, before) {
			t.Fatal("the file did not change; setting the address to its canonical form was not recorded")
		}
		if !strings.Contains(string(after), "address: relay.example.test:443") {
			t.Errorf("the file does not record the canonical address:\n%s", after)
		}
	})
}

// TestSetConfigValueSkipsAnUnchangedWrite checks that a set whose encoded bytes
// equal the file's writes nothing, leaving the file's inode in place.
func TestSetConfigValueSkipsAnUnchangedWrite(t *testing.T) {
	path := writeRelayConfig(t, string(ConfigTemplate()))
	if _, err := SetConfigValue(path, "/srv/level-data", "log.level", "debug"); err != nil {
		t.Fatalf("SetConfigValue: %v", err)
	}
	before := readRelayTestFile(t, path)
	beforeInfo, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := SetConfigValue(path, "/srv/level-data", "log.level", "debug"); err != nil {
		t.Fatalf("SetConfigValue (same value): %v", err)
	}
	afterInfo, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if after := readRelayTestFile(t, path); !reflect.DeepEqual(after, before) {
		t.Error("the second set changed the file's bytes")
	}
	if !os.SameFile(beforeInfo, afterInfo) {
		t.Error("the second set replaced the file though its bytes were unchanged")
	}
}

// TestSetConfigValueProbesAChangedListen checks that a changed effective listen
// address is probed before the file is replaced, so an address another process
// holds is refused with the installation's wording and the file stays
// byte-identical.
func TestSetConfigValueProbesAChangedListen(t *testing.T) {
	occupant, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = occupant.Close() }()

	path := writeRelayConfig(t, string(ConfigTemplate()))
	before := readRelayTestFile(t, path)
	_, err = SetConfigValue(path, "/srv/level-data", "relay.listen", occupant.Addr().String())
	if err == nil {
		t.Fatal("SetConfigValue succeeded on an address another listener holds")
	}
	for _, want := range []string{"cannot use relay.listen", occupant.Addr().String(), "the address is already in use", "peers-relay install again"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error = %q, want it to contain %q", err, want)
		}
	}
	if after := readRelayTestFile(t, path); !reflect.DeepEqual(after, before) {
		t.Errorf("the file changed although the probe failed:\n%s", after)
	}
}

// TestSetConfigValueSkipsProbeForAnUnchangedListen checks that a set leaving the
// effective listen address alone succeeds while another listener holds it, as a
// running relay holds the port it serves on.
func TestSetConfigValueSkipsProbeForAnUnchangedListen(t *testing.T) {
	occupant, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = occupant.Close() }()

	content := strings.Replace(string(ConfigTemplate()), "  # listen: \":17444\"", "  listen: \""+occupant.Addr().String()+"\"", 1)
	path := writeRelayConfig(t, content)
	if _, err := SetConfigValue(path, "/srv/level-data", "log.level", "debug"); err != nil {
		t.Fatalf("SetConfigValue(log.level) = %v, want nil while the listen address is unchanged", err)
	}
}

// TestSetConfigValueReturnsTheWrittenDigest checks that a change carries the
// digest of the bytes the file holds after it.
func TestSetConfigValueReturnsTheWrittenDigest(t *testing.T) {
	path := writeRelayConfig(t, string(ConfigTemplate()))
	change, err := SetConfigValue(path, "/srv/level-data", "log.level", "debug")
	if err != nil {
		t.Fatalf("SetConfigValue: %v", err)
	}
	want := relayusers.Digest(readRelayTestFile(t, path))
	if change.Digest != want {
		t.Errorf("Digest = %q, want %q", change.Digest, want)
	}
}

// TestSetConfigValueValidation checks that an invalid value or a broken
// cross-key rule writes nothing and names the key.
func TestSetConfigValueValidation(t *testing.T) {
	cases := []struct {
		name, key, value string
		want             []string
	}{
		{"cross key", "relay.max_unauthenticated", "999999", []string{"relay.max_unauthenticated", "relay.max_connections", "must not exceed"}},
		{"duration range", "relay.heartbeat_interval", "1s", []string{"relay.heartbeat_interval", "must be at least 5s"}},
		{"malformed list", "relay.trusted_gateways", "[not-an-ip]", []string{"relay.trusted_gateways", "is not an IP address or prefix"}},
		{"wrong type", "relay.max_connections", "many", []string{"relay.max_connections", "must be a YAML integer"}},
		{"below one", "limits.file_connection_bandwidth", "0", []string{"limits.file_connection_bandwidth", "must be greater than 0"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := writeRelayConfig(t, string(ConfigTemplate()))
			before := readRelayTestFile(t, path)
			if _, err := SetConfigValue(path, "/srv/level-data", tc.key, tc.value); err == nil {
				t.Fatalf("SetConfigValue(%s, %s) = nil error", tc.key, tc.value)
			} else {
				for _, sub := range tc.want {
					if !strings.Contains(err.Error(), sub) {
						t.Errorf("error = %q, want %q", err, sub)
					}
				}
			}
			if after := readRelayTestFile(t, path); !reflect.DeepEqual(after, before) {
				t.Error("the file changed after a refused set")
			}
		})
	}
}

// TestSetConfigValueInvalidFile checks that a set refuses a file whose other
// key is invalid, and accepts one that makes the file valid.
func TestSetConfigValueInvalidFile(t *testing.T) {
	path := writeRelayConfig(t, "relay:\n  max_connections: 0\n")
	before := readRelayTestFile(t, path)
	_, err := SetConfigValue(path, "/srv/level-data", "relay.client_address_header", "X-Real-IP")
	if err == nil {
		t.Fatal("set on a file with an invalid key = nil error")
	}
	if !strings.Contains(err.Error(), "relay.max_connections") {
		t.Errorf("error = %q, want the invalid key", err)
	}
	if after := readRelayTestFile(t, path); !reflect.DeepEqual(after, before) {
		t.Error("the file changed after a refused set")
	}

	if _, err := SetConfigValue(path, "/srv/level-data", "relay.max_connections", "1024"); err != nil {
		t.Fatalf("set that makes the file valid: %v", err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatalf("LoadConfig after the fix: %v", err)
	}
	if cfg.maxConns != 1024 {
		t.Errorf("max_connections = %d, want 1024", cfg.maxConns)
	}
}

// TestSetConfigValueKeepsMode checks that a replaced file keeps its mode and
// that a temporary file already owned by the file's owner and group is not
// chowned.
func TestSetConfigValueKeepsMode(t *testing.T) {
	withoutConfigListenProbe(t)
	for _, mode := range []os.FileMode{0o640, 0o600} {
		path := writeRelayConfig(t, string(ConfigTemplate()))
		if err := os.Chmod(path, mode); err != nil {
			t.Fatal(err)
		}
		original := configSetFchown
		chowned := false
		configSetFchown = func(fd, uid, gid int) error {
			chowned = true
			return original(fd, uid, gid)
		}
		_, err := SetConfigValue(path, "/srv/level-data", "relay.tls", "off")
		configSetFchown = original
		if err != nil {
			t.Fatalf("SetConfigValue with mode %#o: %v", mode, err)
		}
		if chowned {
			t.Error("fchown was called though the temporary file already had the file's owner and group")
		}
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if got := info.Mode().Perm(); got != mode {
			t.Errorf("mode after set = %#o, want %#o", got, mode)
		}
	}
}

// TestReplaceRelayConfigBytesChownsOnlyWhenOwnerOrGroupDiffer checks the
// ownership comparison directly: a temporary file already owned by the
// replaced file's owner and group is not chowned, and one that differs in
// either the owner or the group is given the replaced file's ids.
func TestReplaceRelayConfigBytesChownsOnlyWhenOwnerOrGroupDiffer(t *testing.T) {
	cases := []struct {
		name    string
		change  func(*unix.Stat_t)
		wantOwn bool
	}{
		{"same owner and group", func(*unix.Stat_t) {}, false},
		{"other owner", func(st *unix.Stat_t) { st.Uid++ }, true},
		{"other group", func(st *unix.Stat_t) { st.Gid++ }, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "relay.yaml")
			if err := os.WriteFile(path, []byte("old\n"), 0o640); err != nil {
				t.Fatal(err)
			}
			var st unix.Stat_t
			if err := unix.Stat(path, &st); err != nil {
				t.Fatal(err)
			}
			tc.change(&st)
			called := false
			var gotUID, gotGID int
			original := configSetFchown
			configSetFchown = func(_, uid, gid int) error {
				called = true
				gotUID, gotGID = uid, gid
				return nil
			}
			t.Cleanup(func() { configSetFchown = original })

			if err := replaceRelayConfigBytes(path, []byte("new\n"), st); err != nil {
				t.Fatalf("replaceRelayConfigBytes: %v", err)
			}
			if called != tc.wantOwn {
				t.Fatalf("fchown called = %v, want %v", called, tc.wantOwn)
			}
			if tc.wantOwn && (gotUID != int(st.Uid) || gotGID != int(st.Gid)) {
				t.Errorf("fchown saw uid %d gid %d, want %d %d", gotUID, gotGID, st.Uid, st.Gid)
			}
			if got := string(readRelayTestFile(t, path)); got != "new\n" {
				t.Errorf("file = %q, want the new content", got)
			}
		})
	}
}

// checkNoRelayTempFiles fails when dir holds a temporary write file.
func checkNoRelayTempFiles(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), ".tmp") {
			t.Errorf("temporary file %s left behind", entry.Name())
		}
	}
}

// TestReplaceRelayConfigBytesFchownFailure checks that a fchown the replacement
// needs, because the file's owner differs, leaves the original file and no
// temporary file.
func TestReplaceRelayConfigBytesFchownFailure(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "relay.yaml")
	if err := os.WriteFile(path, []byte("old\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var st unix.Stat_t
	if err := unix.Stat(path, &st); err != nil {
		t.Fatal(err)
	}
	st.Uid++
	original := configSetFchown
	configSetFchown = func(int, int, int) error { return os.ErrPermission }
	t.Cleanup(func() { configSetFchown = original })

	err := replaceRelayConfigBytes(path, []byte("new\n"), st)
	if err == nil {
		t.Fatal("replaceRelayConfigBytes with a failing fchown = nil error")
	}
	for _, sub := range []string{path, "owner", "group", "mode"} {
		if !strings.Contains(err.Error(), sub) {
			t.Errorf("error = %q, want %q", err, sub)
		}
	}
	if got := string(readRelayTestFile(t, path)); got != "old\n" {
		t.Errorf("the original file changed to %q", got)
	}
	checkNoRelayTempFiles(t, dir)
}

// TestSetConfigValueFchmodFailure checks that a failing fchmod leaves the
// original file and no temporary file.
func TestSetConfigValueFchmodFailure(t *testing.T) {
	withoutConfigListenProbe(t)
	path := writeRelayConfig(t, string(ConfigTemplate()))
	before := readRelayTestFile(t, path)
	original := configSetFchmod
	configSetFchmod = func(fd int, mode uint32) error { return os.ErrPermission }
	defer func() { configSetFchmod = original }()
	_, err := SetConfigValue(path, "/srv/level-data", "relay.tls", "off")
	if err == nil {
		t.Fatal("SetConfigValue with a failing fchmod = nil error")
	}
	for _, sub := range []string{path, "owner", "group", "mode"} {
		if !strings.Contains(err.Error(), sub) {
			t.Errorf("error = %q, want %q", err, sub)
		}
	}
	if after := readRelayTestFile(t, path); !reflect.DeepEqual(after, before) {
		t.Error("the original file changed")
	}
	checkNoRelayTempFiles(t, filepath.Dir(path))
}

// TestSetConfigValueSymlink checks that a symbolic link at the path is refused
// by list, get and set.
func TestSetConfigValueSymlink(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "real.yaml")
	if err := os.WriteFile(target, ConfigTemplate(), 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "relay.yaml")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	before := readRelayTestFile(t, target)
	for name, run := range map[string]func() error{
		"list": func() error { _, err := ListConfigValues(link, "/x"); return err },
		"get":  func() error { _, err := GetConfigValue(link, "/x", "relay.tls"); return err },
		"set":  func() error { _, err := SetConfigValue(link, "/x", "relay.tls", "off"); return err },
	} {
		err := run()
		if err == nil {
			t.Errorf("%s on a symbolic link = nil error", name)
		} else if !strings.Contains(err.Error(), "symbolic link") {
			t.Errorf("%s error = %q, want a symbolic link", name, err)
		}
	}
	if after := readRelayTestFile(t, target); !reflect.DeepEqual(after, before) {
		t.Error("the symbolic link's target changed")
	}
}

// TestSetConfigValueMissingFile checks that a missing file names the install
// command.
func TestSetConfigValueMissingFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "relay.yaml")
	for name, run := range map[string]func() error{
		"list": func() error { _, err := ListConfigValues(path, "/x"); return err },
		"get":  func() error { _, err := GetConfigValue(path, "/x", "relay.tls"); return err },
		"set":  func() error { _, err := SetConfigValue(path, "/x", "relay.tls", "off"); return err },
	} {
		err := run()
		if err == nil {
			t.Errorf("%s on a missing file = nil error", name)
		} else if !strings.Contains(err.Error(), "peers-relay install") {
			t.Errorf("%s error = %q, want peers-relay install", name, err)
		}
	}
}

// TestConfigValuePermissions checks that list and get need read permission and
// set write permission on the file.
func TestConfigValuePermissions(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads and writes any file; the permission cases need an ordinary account")
	}
	unreadable := writeRelayConfig(t, string(ConfigTemplate()))
	if err := os.Chmod(unreadable, 0o000); err != nil {
		t.Fatal(err)
	}
	for name, run := range map[string]func() error{
		"list": func() error { _, err := ListConfigValues(unreadable, "/x"); return err },
		"get":  func() error { _, err := GetConfigValue(unreadable, "/x", "relay.tls"); return err },
	} {
		err := run()
		if err == nil {
			t.Errorf("%s without read permission = nil error", name)
		} else if !strings.Contains(err.Error(), unreadable) {
			t.Errorf("%s error = %q, want the file", name, err)
		}
	}

	readOnly := writeRelayConfig(t, string(ConfigTemplate()))
	if err := os.Chmod(readOnly, 0o400); err != nil {
		t.Fatal(err)
	}
	before := readRelayTestFile(t, readOnly)
	_, err := SetConfigValue(readOnly, "/x", "relay.tls", "off")
	if err == nil {
		t.Fatal("set without write permission = nil error")
	}
	if !strings.Contains(err.Error(), readOnly) {
		t.Errorf("set error = %q, want the file", err)
	}
	if after := readRelayTestFile(t, readOnly); !reflect.DeepEqual(after, before) {
		t.Error("the read-only file changed")
	}
}

// TestConfigNextStartKeys checks that exactly the four keys apply at the next
// start and that set reports them.
func TestConfigNextStartKeys(t *testing.T) {
	withoutConfigListenProbe(t)
	want := map[string]bool{
		"relay.address": true, "relay.tls": true, "relay.listen": true, "relay.data_dir": true,
	}
	for i := range configKeyTable {
		name := configKeyTable[i].name
		if _, ok := userLimitLeaf(name); ok {
			continue
		}
		if got := isNextStartKey(name); got != want[name] {
			t.Errorf("isNextStartKey(%s) = %v, want %v", name, got, want[name])
		}
	}

	for key, value := range map[string]string{
		"relay.address":  "relay.example.test:17444",
		"relay.tls":      "off",
		"relay.listen":   "127.0.0.1:17444",
		"relay.data_dir": "/srv/relay-data",
	} {
		path := writeRelayConfig(t, string(ConfigTemplate()))
		change, err := SetConfigValue(path, "/srv/level-data", key, value)
		if err != nil {
			t.Fatalf("SetConfigValue(%s): %v", key, err)
		}
		if !change.NextStart {
			t.Errorf("SetConfigValue(%s) NextStart = false, want true", key)
		}
	}

	path := writeRelayConfig(t, string(ConfigTemplate()))
	change, err := SetConfigValue(path, "/srv/level-data", "log.level", "debug")
	if err != nil {
		t.Fatalf("SetConfigValue(log.level): %v", err)
	}
	if change.NextStart {
		t.Error("SetConfigValue(log.level) NextStart = true, want false")
	}
}

// TestSetConfigValueConcurrent checks that two concurrent sets of different keys
// both end in the file.
func TestSetConfigValueConcurrent(t *testing.T) {
	path := writeRelayConfig(t, string(ConfigTemplate()))
	var wg sync.WaitGroup
	errs := make([]error, 2)
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, errs[0] = SetConfigValue(path, "/srv/level-data", "relay.max_connections", "4096")
	}()
	go func() {
		defer wg.Done()
		_, errs[1] = SetConfigValue(path, "/srv/level-data", "log.level", "debug")
	}()
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("set %d: %v", i, err)
		}
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.maxConns != 4096 {
		t.Errorf("max_connections = %d, want 4096", cfg.maxConns)
	}
	if cfg.logLevel != "debug" {
		t.Errorf("log.level = %q, want debug", cfg.logLevel)
	}
}

// TestSetConfigValueWaitsForLock checks that a set waits while another
// descriptor holds an exclusive or shared flock and returns once it is
// released. It asserts no elapsed time, only that the set had not returned
// before the release and does return after it.
func TestSetConfigValueWaitsForLock(t *testing.T) {
	for _, mode := range []int{unix.LOCK_EX, unix.LOCK_SH} {
		mode := mode
		t.Run(fmt.Sprintf("mode %d", mode), func(t *testing.T) {
			path := writeRelayConfig(t, string(ConfigTemplate()))
			holder, err := os.Open(path)
			if err != nil {
				t.Fatalf("open holder: %v", err)
			}
			defer func() { _ = holder.Close() }()
			if err := unix.Flock(int(holder.Fd()), mode); err != nil {
				t.Fatalf("flock: %v", err)
			}
			done := make(chan error, 1)
			go func() {
				_, err := SetConfigValue(path, "/srv/level-data", "log.level", "debug")
				done <- err
			}()
			select {
			case err := <-done:
				t.Fatalf("SetConfigValue returned %v while the lock was held", err)
			case <-time.After(100 * time.Millisecond):
			}
			if err := unix.Flock(int(holder.Fd()), unix.LOCK_UN); err != nil {
				t.Fatalf("unlock: %v", err)
			}
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("SetConfigValue after release = %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("SetConfigValue did not return after the lock was released")
			}
		})
	}
}

// TestSetConfigValueReopensAfterReplacement checks that a set whose path was
// replaced after it locked reopens and edits the new file.
func TestSetConfigValueReopensAfterReplacement(t *testing.T) {
	path := writeRelayConfig(t, string(ConfigTemplate()))
	calls := 0
	original := configSetAfterLock
	configSetAfterLock = func() {
		calls++
		if calls > 1 {
			return
		}
		replacement := filepath.Join(filepath.Dir(path), "replacement.yaml")
		if err := os.WriteFile(replacement, []byte("relay:\n  tls: off\n"), 0o600); err != nil {
			t.Errorf("write replacement: %v", err)
			return
		}
		if err := os.Rename(replacement, path); err != nil {
			t.Errorf("rename replacement: %v", err)
		}
	}
	t.Cleanup(func() { configSetAfterLock = original })

	if _, err := SetConfigValue(path, "/srv/level-data", "log.level", "debug"); err != nil {
		t.Fatalf("SetConfigValue: %v", err)
	}
	if calls < 2 {
		t.Errorf("the set did not reopen (after-lock hook calls %d)", calls)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if got := string(cfg.tls); got != "off" {
		t.Errorf("relay.tls = %q, want off: the replacement was lost", got)
	}
	if cfg.logLevel != "debug" {
		t.Errorf("log.level = %q, want debug", cfg.logLevel)
	}
}

// TestSetConfigValueGivesUpAfterReopenings checks that a path replaced on every
// open is refused after three reopenings.
func TestSetConfigValueGivesUpAfterReopenings(t *testing.T) {
	path := writeRelayConfig(t, string(ConfigTemplate()))
	calls := 0
	original := configSetAfterLock
	configSetAfterLock = func() {
		calls++
		replacement := filepath.Join(filepath.Dir(path), fmt.Sprintf("replacement-%d.yaml", calls))
		if err := os.WriteFile(replacement, []byte("relay:\n  tls: off\n"), 0o600); err != nil {
			t.Errorf("write replacement: %v", err)
			return
		}
		if err := os.Rename(replacement, path); err != nil {
			t.Errorf("rename replacement: %v", err)
		}
	}
	t.Cleanup(func() { configSetAfterLock = original })

	_, err := SetConfigValue(path, "/srv/level-data", "log.level", "debug")
	if err == nil || !strings.Contains(err.Error(), "another writer kept replacing it; try again") {
		t.Fatalf("SetConfigValue = %v, want the other-writer text", err)
	}
	if calls != 4 {
		t.Errorf("the set called the after-lock hook %d times, want the first lock and exactly three reopenings", calls)
	}
}
