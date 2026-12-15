package relay

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/relay/relayusers"
	"github.com/wangzw/peers/internal/testkit/refpage"
	relayserver "github.com/wangzw/peers/pkg/relay"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

func loadRelayConfig(t *testing.T, content string) Config {
	t.Helper()
	cfg, err := LoadConfig(writeRelayConfig(t, content))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	return cfg
}

// configValueText renders a configuration value the way the reference page
// shows its default.
func configValueText(t *testing.T, c Config, name string) string {
	t.Helper()
	switch name {
	case "relay.tls":
		return string(c.tls)
	case "relay.client_address_header":
		return c.header
	case "relay.max_connections":
		return strconv.Itoa(c.maxConns)
	case "relay.max_unauthenticated":
		return strconv.Itoa(c.maxUnauth)
	case "relay.max_unauthenticated_per_source":
		return strconv.Itoa(c.maxUnAuthPS)
	case "relay.max_relayed_connections":
		return strconv.Itoa(c.maxRelayed)
	case "relay.bandwidth":
		return strconv.FormatInt(c.bandwidth, 10)
	case "relay.handshake_timeout":
		return shortestDuration(c.handshake)
	case "relay.heartbeat_interval":
		return shortestDuration(c.heartbeat)
	case "relay.registration_timeout":
		return shortestDuration(c.registration)
	case "relay.stream_write_timeout":
		return shortestDuration(c.streamWrite)
	case "relay.accept_timeout":
		return shortestDuration(c.accept)
	case "relay.token_lifetime":
		return shortestDuration(c.tokenLifetime)
	case "relay.pair_timeout":
		return shortestDuration(c.pair)
	case "relay.idle_timeout":
		return shortestDuration(c.idle)
	case "relay.usage_log_interval":
		return shortestDuration(c.usageLog)
	case "limits.registrations":
		return strconv.Itoa(c.limits.registrations)
	case "limits.relayed_connections":
		return strconv.Itoa(c.limits.relayedConnections)
	case "limits.attempts_per_minute":
		return strconv.Itoa(c.limits.attemptsPerMinute)
	case "limits.dials_per_target_per_minute":
		return strconv.Itoa(c.limits.dialsPerTarget)
	case "limits.bandwidth":
		return strconv.FormatInt(c.limits.bandwidth, 10)
	case "limits.link_connection_bandwidth":
		return strconv.FormatInt(c.limits.linkConnectionBandwidth, 10)
	case "limits.file_connection_bandwidth":
		return strconv.FormatInt(c.limits.fileConnectionBandwidth, 10)
	case "limits.quota":
		return strconv.FormatInt(c.limits.quota, 10)
	case "limits.quota_period":
		return string(c.limits.quotaPeriod)
	case "log.level":
		return c.logLevel
	case "update.check":
		return strconv.FormatBool(c.updateCheck)
	case "update.check_interval":
		return shortestDuration(c.updateCheckPeriod)
	}
	t.Fatalf("no default text for key %s", name)
	return ""
}

// checkDefaults asserts that cfg holds every default of the key table and that
// the file sets no address.
func checkDefaults(t *testing.T, cfg Config) {
	t.Helper()
	for _, spec := range configKeyTable {
		if spec.empty || spec.derived {
			continue
		}
		if got := configValueText(t, cfg, spec.name); got != spec.def {
			t.Errorf("%s default = %q, want %q", spec.name, got, spec.def)
		}
	}
	if cfg.AddressSet() {
		t.Error("AddressSet = true for a file with no relay.address, want false")
	}
}

// TestConfigDefaults checks that an empty or comment-only file gives every
// default of the key table and reports no address.
func TestConfigDefaults(t *testing.T) {
	for name, content := range map[string]string{
		"empty":         "",
		"comment only":  "# nothing but a comment\n\n",
		"blank lines":   "\n\n",
		"trailing tabs": "# comment\r\n",
	} {
		t.Run(name, func(t *testing.T) {
			checkDefaults(t, loadRelayConfig(t, content))
			if got := loadRelayConfig(t, content).Listen(); got != ":443" {
				t.Errorf("Listen = %q, want :443", got)
			}
		})
	}
}

// TestConfigListen checks the mode-dependent default and that Listen returns the
// value the file sets.
func TestConfigListen(t *testing.T) {
	t.Run("off default", func(t *testing.T) {
		cfg := loadRelayConfig(t, "relay:\n  tls: off\n")
		if got := cfg.Listen(); got != "127.0.0.1:17444" {
			t.Errorf("Listen = %q, want 127.0.0.1:17444", got)
		}
	})
	t.Run("self_signed default without an address", func(t *testing.T) {
		if got := loadRelayConfig(t, "relay:\n  tls: self_signed\n").Listen(); got != ":443" {
			t.Errorf("Listen = %q, want :443", got)
		}
	})
	t.Run("self_signed default with a port-less address", func(t *testing.T) {
		cfg := loadRelayConfig(t, "relay:\n  address: \"relay.example.test\"\n")
		if got := cfg.Listen(); got != ":443" {
			t.Errorf("Listen = %q, want :443", got)
		}
	})
	t.Run("self_signed default with a bracketed IPv6 host", func(t *testing.T) {
		cfg := loadRelayConfig(t, "relay:\n  address: \"[::1]\"\n")
		if got := cfg.Listen(); got != ":443" {
			t.Errorf("Listen = %q, want :443", got)
		}
	})
	for _, address := range []string{"relay.example.test:17444", "relay.example.test:8443", "relay.example.test:443"} {
		t.Run("self_signed default with the address "+address, func(t *testing.T) {
			cfg := loadRelayConfig(t, "relay:\n  address: \""+address+"\"\n")
			if got := cfg.Listen(); got != ":17444" {
				t.Errorf("Listen = %q, want :17444", got)
			}
		})
	}
	for _, value := range []string{":17444", "127.0.0.1:0", "localhost:9000", "[::1]:17444", "0.0.0.0:17444"} {
		t.Run("set "+value, func(t *testing.T) {
			cfg := loadRelayConfig(t, "relay:\n  listen: \""+value+"\"\n")
			if got := cfg.Listen(); got != value {
				t.Errorf("Listen = %q, want %q", got, value)
			}
		})
	}
	t.Run("set listen wins over a port-less address", func(t *testing.T) {
		cfg := loadRelayConfig(t, "relay:\n  address: \"relay.example.test\"\n  listen: \"127.0.0.1:18080\"\n")
		if got := cfg.Listen(); got != "127.0.0.1:18080" {
			t.Errorf("Listen = %q, want 127.0.0.1:18080", got)
		}
	})
}

// TestConfigAddressDefaultPort checks that a port-less relay.address is
// accepted and recorded on port 443, and that an address naming a port is
// marked as naming one.
func TestConfigAddressDefaultPort(t *testing.T) {
	cfg := loadRelayConfig(t, "relay:\n  address: \"Relay.Example.Test\"\n")
	if !cfg.AddressSet() {
		t.Fatal("AddressSet = false, want true")
	}
	if cfg.address != "relay.example.test:443" {
		t.Errorf("address = %q, want relay.example.test:443", cfg.address)
	}
	if cfg.addressHasPort {
		t.Error("addressHasPort = true for an address that names no port")
	}
	cfg = loadRelayConfig(t, "relay:\n  address: \"relay.example.test:443\"\n")
	if !cfg.addressHasPort {
		t.Error("addressHasPort = false for an address that names a port")
	}
}

// TestConfigEveryKeyLoads checks that a file holding every key of the table
// loads, that it sets the canonical address and that it keeps the set listen
// value.
func TestConfigEveryKeyLoads(t *testing.T) {
	content := `relay:
  address: "Relay.Example.Test:443"
  tls: off
  listen: "127.0.0.1:0"
  trusted_gateways: ["192.0.2.10", "10.0.0.0/8", "fd00::/8"]
  client_address_header: X-Real-IP
  max_connections: 4096
  max_unauthenticated: 1024
  max_unauthenticated_per_source: 8
  max_relayed_connections: 256
  bandwidth: 33554432
  handshake_timeout: 20s
  heartbeat_interval: 30s
  registration_timeout: 90s
  stream_write_timeout: 40s
  accept_timeout: 20s
  token_lifetime: 30s
  pair_timeout: 15s
  idle_timeout: 3m
  usage_log_interval: 30m
limits:
  registrations: 32
  relayed_connections: 16
  control_connections: 128
  attempts_per_minute: 300
  dials_per_target_per_minute: 60
  bandwidth: 524288
user_limits:
  alice:
    registrations: 8
    relayed_connections: 4
    control_connections: 32
    attempts_per_minute: 75
    dials_per_target_per_minute: 15
    bandwidth: 131072
log:
  level: debug
update:
  check: false
  check_interval: 2h
`
	cfg := loadRelayConfig(t, content)
	if !cfg.AddressSet() {
		t.Error("AddressSet = false, want true")
	}
	canonical, err := relayaddr.Canonical("Relay.Example.Test:443")
	if err != nil {
		t.Fatalf("Canonical: %v", err)
	}
	if cfg.address != canonical {
		t.Errorf("address = %q, want the canonical %q", cfg.address, canonical)
	}
	if got := cfg.Listen(); got != "127.0.0.1:0" {
		t.Errorf("Listen = %q, want 127.0.0.1:0", got)
	}
	if cfg.tls != relayserver.ModeOff {
		t.Errorf("tls = %q, want off", cfg.tls)
	}
	if len(cfg.trusted) != 3 {
		t.Errorf("trusted gateways = %v, want 3", cfg.trusted)
	}
	if cfg.header != "X-Real-IP" {
		t.Errorf("header = %q, want X-Real-IP", cfg.header)
	}
}

// TestConfigValueRules checks that every out-of-bound value and every value of
// the wrong YAML type is refused, naming the path, key and line.
func TestConfigValueRules(t *testing.T) {
	cases := []struct {
		name    string
		content string
		key     string
		reason  string
	}{
		{"zero max_connections", "relay:\n  max_connections: 0\n", "relay.max_connections", "must be greater than 0"},
		{"zero max_unauthenticated", "relay:\n  max_unauthenticated: 0\n", "relay.max_unauthenticated", "must be greater than 0"},
		{"zero max_unauthenticated_per_source", "relay:\n  max_unauthenticated_per_source: 0\n", "relay.max_unauthenticated_per_source", "must be greater than 0"},
		{"zero max_relayed_connections", "relay:\n  max_relayed_connections: 0\n", "relay.max_relayed_connections", "must be greater than 0"},
		{"negative bandwidth", "relay:\n  bandwidth: -5\n", "relay.bandwidth", "must be greater than 0"},
		{"zero registrations", "limits:\n  registrations: 0\n", "limits.registrations", "must be greater than 0"},
		{"zero control connections", "limits:\n  control_connections: 0\n", "limits.control_connections", "must be greater than 0"},
		{"zero dials", "limits:\n  dials_per_target_per_minute: 0\n", "limits.dials_per_target_per_minute", "must be greater than 0"},
		{"zero limits bandwidth", "limits:\n  bandwidth: -1\n", "limits.bandwidth", "must be greater than 0"},
		{"zero link connection bandwidth", "limits:\n  link_connection_bandwidth: 0\n", "limits.link_connection_bandwidth", "must be greater than 0"},
		{"negative file connection bandwidth", "limits:\n  file_connection_bandwidth: -1\n", "limits.file_connection_bandwidth", "must be greater than 0"},
		{"zero user link connection bandwidth", "user_limits:\n  alice:\n    link_connection_bandwidth: 0\n", "user_limits.alice.link_connection_bandwidth", "must be greater than 0"},
		{"zero user file connection bandwidth", "user_limits:\n  alice:\n    file_connection_bandwidth: -1\n", "user_limits.alice.file_connection_bandwidth", "must be greater than 0"},
		{"zero handshake", "relay:\n  handshake_timeout: 0s\n", "relay.handshake_timeout", "must be greater than 0"},
		{"short heartbeat", "relay:\n  heartbeat_interval: 4s\n", "relay.heartbeat_interval", "must be at least 5s"},
		{"long heartbeat", "relay:\n  heartbeat_interval: 61s\n", "relay.heartbeat_interval", "must be at most 1m"},
		{"short usage interval", "relay:\n  usage_log_interval: 59s\n", "relay.usage_log_interval", "must be at least 1m"},
		{"short check interval", "update:\n  check_interval: 59m\n", "update.check_interval", "must be at least 1h"},
		{"zero idle", "relay:\n  idle_timeout: 0s\n", "relay.idle_timeout", "must be greater than 0"},
		{"invalid tls", "relay:\n  tls: maybe\n", "relay.tls", "must be self_signed or off"},
		{"invalid address", "relay:\n  address: \"relay.example.test:0\"\n", "relay.address", "between 1 and 65535"},
		{"port too large", "relay:\n  listen: \":65536\"\n", "relay.listen", "between 0 and 65535"},
		{"invalid header", "relay:\n  client_address_header: \"bad header\"\n", "relay.client_address_header", "must be an HTTP header name"},
		{"gateways not a list", "relay:\n  trusted_gateways: 192.0.2.10\n", "relay.trusted_gateways", "must be a YAML list"},
		{"invalid gateway", "relay:\n  trusted_gateways: [\"nope\"]\n", "relay.trusted_gateways", "is not an IP address or prefix"},
		{"quoted integer", "relay:\n  max_connections: \"10\"\n", "relay.max_connections", "must be a YAML integer"},
		{"integer duration", "relay:\n  handshake_timeout: 10\n", "relay.handshake_timeout", "must be a YAML string holding a duration"},
		{"invalid duration", "relay:\n  idle_timeout: soon\n", "relay.idle_timeout", "must be a duration"},
		{"quoted boolean", "update:\n  check: \"true\"\n", "update.check", "must be a YAML boolean"},
		{"invalid log level", "log:\n  level: verbose\n", "log.level", "must be one of debug, info, warn, error"},
		{"empty listen", "relay:\n  listen: \"\"\n", "relay.listen", "missing value"},
		{"relay.example", "relay:\n  example: 1\n", "relay.example", "unknown key"},
		{"negative quota", "limits:\n  quota: -1\n", "limits.quota", "must be 0 or greater"},
		{"invalid quota period", "limits:\n  quota_period: year\n", "limits.quota_period", "must be day, week or month"},
		{"negative user quota", "user_limits:\n  alice:\n    quota: -1\n", "user_limits.alice.quota", "must be 0 or greater"},
		{"invalid user quota period", "user_limits:\n  alice:\n    quota_period: year\n", "user_limits.alice.quota_period", "must be day, week or month"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := writeRelayConfig(t, tc.content)
			_, err := LoadConfig(path)
			if err == nil {
				t.Fatalf("LoadConfig accepted %q", tc.content)
			}
			msg := err.Error()
			if !strings.HasPrefix(msg, path+": ") {
				t.Errorf("error %q does not begin with the file path", msg)
			}
			if !strings.Contains(msg, tc.key+" at line ") {
				t.Errorf("error %q does not name %q with its line", msg, tc.key)
			}
			if !strings.Contains(msg, tc.reason) {
				t.Errorf("error %q does not contain %q", msg, tc.reason)
			}
		})
	}
}

// TestConfigQuotaKeys checks that the four traffic quota keys load, that a
// per-user override replaces the global value in both directions including an
// explicit quota of 0, that an invalid period names the key, and that a reload
// reporting the changes lists the quota keys.
func TestConfigQuotaKeys(t *testing.T) {
	cfg := loadRelayConfig(t, `limits:
  quota: 10485760
  quota_period: day
user_limits:
  alice:
    quota: 0
  bob:
    quota_period: week
`)
	global := cfg.relayLimits("carol")
	if global.Quota != 10485760 || global.QuotaPeriod != relayserver.QuotaPeriodDay {
		t.Errorf("carol's limits = quota %d period %q, want 10485760 day", global.Quota, global.QuotaPeriod)
	}
	alice := cfg.relayLimits("alice")
	if alice.Quota != 0 || alice.QuotaPeriod != relayserver.QuotaPeriodDay {
		t.Errorf("alice's limits = quota %d period %q, want 0 day (explicit zero overrides the global quota)", alice.Quota, alice.QuotaPeriod)
	}
	bob := cfg.relayLimits("bob")
	if bob.Quota != 10485760 || bob.QuotaPeriod != relayserver.QuotaPeriodWeek {
		t.Errorf("bob's limits = quota %d period %q, want 10485760 week", bob.Quota, bob.QuotaPeriod)
	}

	t.Run("explicit zero override in the other direction", func(t *testing.T) {
		cfg := loadRelayConfig(t, `limits:
  quota: 0
user_limits:
  alice:
    quota: 2048
`)
		if got := cfg.relayLimits("alice").Quota; got != 2048 {
			t.Errorf("alice's quota = %d, want 2048", got)
		}
		if got := cfg.relayLimits("bob").Quota; got != 0 {
			t.Errorf("bob's quota = %d, want 0", got)
		}
	})

	t.Run("invalid period names the key", func(t *testing.T) {
		path := writeRelayConfig(t, "limits:\n  quota_period: year\n")
		_, err := LoadConfig(path)
		if err == nil {
			t.Fatal("LoadConfig accepted an invalid quota period")
		}
		msg := err.Error()
		if !strings.Contains(msg, "limits.quota_period at line 2") || !strings.Contains(msg, "must be day, week or month") {
			t.Errorf("error = %q, want the key, its line and the allowed periods", msg)
		}
	})

	t.Run("unknown quota key keeps its reason", func(t *testing.T) {
		path := writeRelayConfig(t, "limits:\n  quota_bytes: 1\n")
		_, err := LoadConfig(path)
		if err == nil {
			t.Fatal("LoadConfig accepted an unknown key")
		}
		if msg := err.Error(); !strings.Contains(msg, "limits.quota_bytes at line 2: unknown key") {
			t.Errorf("error %q does not keep the unknown-key reason", msg)
		}
	})

	t.Run("reload reports the quota changes", func(t *testing.T) {
		old := loadRelayConfig(t, "limits:\n  quota: 0\n")
		now := loadRelayConfig(t, `limits:
  quota: 10485760
  quota_period: day
user_limits:
  alice:
    quota: 0
`)
		changes := map[string][2]any{}
		for _, change := range configChanges(old, now) {
			changes[change.key] = [2]any{change.old, change.new}
		}
		if got := changes["limits.quota"]; got != [2]any{int64(0), int64(10485760)} {
			t.Errorf("limits.quota change = %v, want 0 -> 10485760", got)
		}
		if got := changes["limits.quota_period"]; got != [2]any{"month", "day"} {
			t.Errorf("limits.quota_period change = %v, want month -> day", got)
		}
		if got := changes["user_limits.alice.quota"]; got != [2]any{int64(0), int64(0)} {
			t.Errorf("user_limits.alice.quota change = %v, want 0 -> 0", got)
		}
	})

	t.Run("reload adopts the quota configuration", func(t *testing.T) {
		path := writeRelayConfig(t, "relay:\n  address: relay.example.test:17444\n  tls: off\nlimits:\n  quota: 1\n")
		var buf bytes.Buffer
		file := &relayusers.File{}
		cfg := loadRelayConfig(t, "relay:\n  address: relay.example.test:17444\n  tls: off\nlimits:\n  quota: 1\n")
		p := &program{configPath: path, mode: relayserver.ModeOff, startCfg: cfg, loggedWarnings: map[string]string{}}
		p.log = testRelayLog(&buf)
		p.cfg.Store(&cfg)
		srv, err := relayserver.New(cfg.engineConfig(nil), relayserver.Deps{
			Users:        newRelayUserSource(file),
			Limits:       configLimitSource{cfg: &p.cfg},
			DialerTagKey: [32]byte{1},
		})
		if err != nil {
			t.Fatalf("relayserver.New: %v", err)
		}
		p.server = srv
		w := &configWatcher{
			prog:  p,
			paths: Paths{ConfigFile: path},
			rule:  fileRuleFor(LevelUser, os.Geteuid()),
			log:   p.log,
		}
		w.applyConfig()
		configError, _, _, _ := p.configStatus()
		if configError != "" {
			t.Errorf("config_error = %q, want none", configError)
		}
		if got := p.cfg.Load().relayLimits("alice").Quota; got != 1 {
			t.Errorf("adopted quota = %d, want 1", got)
		}
	})
}

// TestConfigCrossKeyRules checks that each rule spanning two keys refuses the
// file naming both keys.
func TestConfigCrossKeyRules(t *testing.T) {
	cases := []struct {
		name    string
		content string
		both    []string
	}{
		{
			"max_unauthenticated over max_connections",
			"relay:\n  max_connections: 10\n  max_unauthenticated: 20\n",
			[]string{"relay.max_unauthenticated", "relay.max_connections"},
		},
		{
			"registration below twice heartbeat",
			"relay:\n  heartbeat_interval: 20s\n  registration_timeout: 30s\n",
			[]string{"relay.registration_timeout", "relay.heartbeat_interval"},
		},
		{
			"token below pair timeout",
			"relay:\n  token_lifetime: 5s\n  pair_timeout: 10s\n",
			[]string{"relay.token_lifetime", "relay.pair_timeout"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := LoadConfig(writeRelayConfig(t, tc.content))
			if err == nil {
				t.Fatalf("LoadConfig accepted %q", tc.content)
			}
			for _, key := range tc.both {
				if !strings.Contains(err.Error(), key) {
					t.Errorf("error %q does not name %q", err, key)
				}
			}
		})
	}
}

// TestConfigStructure checks that each structural defect and each unknown
// section, key or user_limits entry is refused.
func TestConfigStructure(t *testing.T) {
	deep := ""
	indent := ""
	for i := 0; i < 34; i++ {
		deep += indent + "k:\n"
		indent += "  "
	}
	cases := []struct {
		name    string
		content string
		want    string
	}{
		{"anchor", "relay: &r\n  listen: \":17444\"\n", "anchors and aliases"},
		{"alias", "limits: &l\n  registrations: 64\nlog: *l\n", "anchors and aliases"},
		{"merge key", "relay:\n  <<: {listen: \":17444\"}\n", "merge keys"},
		{"duplicate key", "relay:\n  listen: \":17444\"\n  listen: \":17445\"\n", "duplicate key"},
		{"two documents", "relay:\n  listen: \":17444\"\n---\nrelay:\n  listen: \":17445\"\n", "multiple YAML documents"},
		{"non-mapping section", "relay: 3\n", "section must be a mapping"},
		{"non-mapping top level", "- a\n", "top level must be a mapping"},
		{"unknown section", "foo:\n  bar: 1\n", "unknown section"},
		{"unknown user limit", "user_limits:\n  alice:\n    nope: 1\n", "user_limits.alice.nope at line 3: unknown key"},
		{"invalid user name", "user_limits:\n  Alice:\n    registrations: 10\n", "user_limits.Alice at line 2: invalid relay user name"},
		{"user limits not mapping", "user_limits:\n  alice: 3\n", "user_limits.alice at line 2: must be a mapping"},
		{"too deep", deep, "nesting is deeper than 32 levels"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := writeRelayConfig(t, tc.content)
			_, err := LoadConfig(path)
			if err == nil {
				t.Fatalf("LoadConfig accepted %q", tc.content)
			}
			if msg := err.Error(); !strings.HasPrefix(msg, path+": ") || !strings.Contains(msg, tc.want) {
				t.Errorf("error = %q, want prefix %q and %q", msg, path+": ", tc.want)
			}
		})
	}

	t.Run("over one MiB", func(t *testing.T) {
		path := writeRelayConfig(t, strings.Repeat("#\n", 600000))
		if _, err := LoadConfig(path); err == nil || !strings.Contains(err.Error(), "larger than 1 MiB") {
			t.Fatalf("LoadConfig error = %v, want the 1 MiB error", err)
		}
	})
}

// TestConfigMissingFile checks that a missing configuration file is an error
// wrapping os.ErrNotExist.
func TestConfigMissingFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing.yaml")
	_, err := LoadConfig(path)
	if err == nil {
		t.Fatal("LoadConfig accepted a missing file")
	}
	if !errors.Is(err, os.ErrNotExist) {
		t.Errorf("error %v does not wrap os.ErrNotExist", err)
	}
	if !strings.HasPrefix(err.Error(), path+": ") {
		t.Errorf("error %q does not begin with the file path", err)
	}
	if got := strings.Count(err.Error(), path); got != 1 {
		t.Errorf("error %q names the path %d times, want 1", err, got)
	}
}

// TestConfigUserLimits checks that a user_limits override replaces only the
// limit it names, that control_connections stays derived when unset, and that
// other users keep the limits block.
func TestConfigUserLimits(t *testing.T) {
	cfg := loadRelayConfig(t, `limits:
  registrations: 64
  relayed_connections: 32
  attempts_per_minute: 600
  dials_per_target_per_minute: 120
  bandwidth: 1048576
  link_connection_bandwidth: 2097152
  file_connection_bandwidth: 262144
user_limits:
  alice:
    registrations: 5
  bob:
    bandwidth: 8192
    file_connection_bandwidth: 4096
  empty: {}
`)
	if got, want := cfg.limitsFor("alice"), (limitSet{registrations: 5, relayedConnections: 32, attemptsPerMinute: 600, dialsPerTarget: 120, bandwidth: 1048576, linkConnectionBandwidth: 2097152, fileConnectionBandwidth: 262144, quotaPeriod: relayserver.QuotaPeriodMonth}); got != want {
		t.Errorf("limitsFor(alice) = %+v, want %+v", got, want)
	}
	if got, want := cfg.limitsFor("bob"), (limitSet{registrations: 64, relayedConnections: 32, attemptsPerMinute: 600, dialsPerTarget: 120, bandwidth: 8192, linkConnectionBandwidth: 2097152, fileConnectionBandwidth: 4096, quotaPeriod: relayserver.QuotaPeriodMonth}); got != want {
		t.Errorf("limitsFor(bob) = %+v, want %+v", got, want)
	}
	if got := cfg.relayLimits("bob"); got.FileConnectionBandwidth != 4096 || got.LinkConnectionBandwidth != 2097152 {
		t.Errorf("relayLimits(bob) connection bandwidth = %d, %d; want 2097152, 4096", got.LinkConnectionBandwidth, got.FileConnectionBandwidth)
	}
	if got := cfg.relayLimits("carol"); got.LinkConnectionBandwidth != 2097152 || got.FileConnectionBandwidth != 262144 {
		t.Errorf("relayLimits(carol) connection bandwidth = %d, %d; want the limits block's 2097152, 262144", got.LinkConnectionBandwidth, got.FileConnectionBandwidth)
	}
	if got := cfg.limitsFor("empty"); got != cfg.limits {
		t.Errorf("limitsFor(empty) = %+v, want the limits block %+v", got, cfg.limits)
	}
	if got := cfg.limitsFor("carol"); got != cfg.limits {
		t.Errorf("limitsFor(carol) = %+v, want the limits block %+v", got, cfg.limits)
	}
	if cfg.limits.controlConnections != 0 {
		t.Errorf("control_connections = %d, want 0 (derived by the engine)", cfg.limits.controlConnections)
	}
	if got := cfg.relayLimits("alice").ControlConnections; got != 0 {
		t.Errorf("control connections for alice = %d, want 0 so the engine derives four times registrations", got)
	}
}

// TestConfigObsoleteKeys checks that the two obsolete keys load and are listed
// for the warning.
func TestConfigObsoleteKeys(t *testing.T) {
	cfg := loadRelayConfig(t, "relay:\n  tls_cert_file: /etc/peers/relay.crt\n  tls_key_file: /etc/peers/relay.key\n")
	if got := cfg.obsolete; len(got) != 2 || got[0] != "relay.tls_cert_file" || got[1] != "relay.tls_key_file" {
		t.Errorf("obsolete = %v, want both keys in file order", got)
	}
	msg := obsoleteKeysMessage(cfg.obsolete, "/p/relay.yaml")
	if want := "no longer used and ignored: relay.tls_cert_file, relay.tls_key_file; remove them from /p/relay.yaml"; msg != want {
		t.Errorf("obsoleteKeysMessage = %q, want %q", msg, want)
	}
}

// TestAddressSetInFile checks that the parse-only query reports whether a file
// sets relay.address whatever the validation of its other keys, and refuses
// only a file it cannot read or that does not parse.
func TestAddressSetInFile(t *testing.T) {
	cases := []struct {
		name string
		body string
		set  bool
		err  bool
	}{
		{name: "set", body: "relay:\n  address: relay.example.test:17444\n", set: true},
		{name: "unset", body: "relay:\n  tls: off\n"},
		{name: "empty", body: ""},
		{name: "set to a value the rules refuse", body: "relay:\n  address: not an address\n", set: true},
		{name: "unset with an unknown key", body: "relay:\n  example: 1\n"},
		{name: "unset with a cross-key error", body: "relay:\n  max_connections: 1\n"},
		{name: "alias", body: "relay: &r\n  tls: off\nlimits: *r\n", err: true},
		{name: "two documents", body: "relay:\n  tls: off\n---\nrelay:\n  tls: off\n", err: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := writeRelayConfig(t, tc.body)
			set, err := AddressSetInFile(path)
			if tc.err {
				if err == nil {
					t.Fatalf("AddressSetInFile = %v, nil error, want an error", set)
				}
				return
			}
			if err != nil {
				t.Fatalf("AddressSetInFile: %v", err)
			}
			if set != tc.set {
				t.Errorf("AddressSetInFile = %v, want %v", set, tc.set)
			}
		})
	}
	if _, err := AddressSetInFile(filepath.Join(t.TempDir(), "missing.yaml")); err == nil {
		t.Error("AddressSetInFile(missing) = nil error, want the read error")
	}
}

// TestConfigTemplate checks that the installer's template names every key of
// the table once, holds no obsolete key and no quota key, loads with no
// address, and states the default listen port and the address example.
func TestConfigTemplate(t *testing.T) {
	template := string(ConfigTemplate())
	cfg, err := LoadConfig(writeRelayConfig(t, template))
	if err != nil {
		t.Fatalf("ConfigTemplate does not load: %v", err)
	}
	checkDefaults(t, cfg)

	counts := templateKeyCounts(template)
	for _, spec := range configKeyTable {
		if got := counts[spec.name]; got != 1 {
			t.Errorf("key %s is named %d times in the template, want 1", spec.name, got)
		}
	}
	for _, absent := range []string{"tls_cert_file", "tls_key_file"} {
		if strings.Contains(template, absent) {
			t.Errorf("the template holds %q", absent)
		}
	}
	for _, want := range []string{
		"quota: 0\n",
		"quota_period: month\n",
		"Payload bytes each relay user may send through the relay in one calendar quota period (day from 00:00 UTC, week from Monday 00:00 UTC, month from the first day 00:00 UTC); 0 means no quota.",
		"Calendar period the traffic quota covers, in UTC: day from 00:00, week from Monday 00:00 or month from the first day 00:00.",
		"#     quota: 10485760\n",
		"#     quota_period: day\n",
	} {
		if !strings.Contains(template, want) {
			t.Errorf("the template does not hold %q", want)
		}
	}
	for _, want := range []string{
		"# address: relay.example.test\n",
		"# The address Brokers use to reach this relay, as host or host:port; the port defaults to 443.",
		"with a self-signed certificate on port 443 when relay.address names no port\n# and on port 17444 when it names one",
		"Change this file by editing it or with the peers-relay config set command.",
	} {
		if !strings.Contains(template, want) {
			t.Errorf("the template does not hold %q", want)
		}
	}
}

// TestConfigKeyDescriptions checks that every key of the table carries the
// description the text output of config list and config get prints below it.
func TestConfigKeyDescriptions(t *testing.T) {
	for i := range configKeyTable {
		if strings.TrimSpace(configKeyTable[i].doc) == "" {
			t.Errorf("key %s has no description", configKeyTable[i].name)
		}
	}
}

// TestConfigKeyTemplateNames checks that the template names every key of the
// table under its section and leaf, so a key added to the table without a
// template explanation is caught.
func TestConfigKeyTemplateNames(t *testing.T) {
	counts := templateKeyCounts(string(ConfigTemplate()))
	for i := range configKeyTable {
		if counts[configKeyTable[i].name] == 0 {
			t.Errorf("key %s is not named in the template", configKeyTable[i].name)
		}
	}
}

// templateKeyCounts counts the key lines of the template, commented or not,
// by the section they appear in.
func templateKeyCounts(template string) map[string]int {
	configSections := map[string]bool{"relay": true, "limits": true, "user_limits": true, "log": true, "update": true}
	counts := make(map[string]int)
	section := ""
	for _, line := range strings.Split(template, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		candidate := trimmed
		if strings.HasPrefix(candidate, "#") {
			candidate = strings.TrimSpace(candidate[1:])
		}
		colon := strings.IndexByte(candidate, ':')
		if colon <= 0 {
			continue
		}
		name := strings.TrimSpace(candidate[:colon])
		rest := strings.TrimSpace(candidate[colon+1:])
		if rest == "" && configSections[name] {
			section = name
			continue
		}
		full := section + "." + name
		if section == "user_limits" {
			full = "user_limits.<user>." + name
		}
		if _, ok := configKeySpecs[full]; ok {
			counts[full]++
		}
	}
	return counts
}

// TestConfigGatewayParsing checks that a bare address becomes a full-length
// prefix and a prefix is masked.
func TestConfigGatewayParsing(t *testing.T) {
	cfg := loadRelayConfig(t, "relay:\n  trusted_gateways: [\"192.0.2.10\", \"2001:db8::1\", \"10.1.2.0/16\"]\n")
	want := []string{"192.0.2.10/32", "2001:db8::1/128", "10.1.0.0/16"}
	if len(cfg.trusted) != len(want) {
		t.Fatalf("trusted = %v, want %v", cfg.trusted, want)
	}
	for i, prefix := range cfg.trusted {
		if prefix.String() != want[i] {
			t.Errorf("trusted[%d] = %s, want %s", i, prefix, want[i])
		}
	}
}

// TestCrossKeyErrorOmitsAnUnsetKeyLine checks that a cross-key error for a key
// the file does not set names no line, in the LoadConfig error and in the
// holding warning.
func TestCrossKeyErrorOmitsAnUnsetKeyLine(t *testing.T) {
	path := writeRelayConfig(t, "relay:\n  max_connections: 1\n")
	_, err := LoadConfig(path)
	if err == nil {
		t.Fatal("LoadConfig = nil, want a cross-key error")
	}
	msg := err.Error()
	if strings.Contains(msg, "line 0") {
		t.Errorf("LoadConfig error = %q, want no line for the unset key", msg)
	}
	for _, want := range []string{"relay.max_connections", "relay.max_unauthenticated", "does not set", "must not exceed"} {
		if !strings.Contains(msg, want) {
			t.Errorf("LoadConfig error %q does not name %q", msg, want)
		}
	}

	warning := addressNotSetMessage(path, false, []error{err}, "")
	if strings.Contains(warning, "line 0") {
		t.Errorf("address_not_set warning = %q, want no line for the unset key", warning)
	}
}

// TestReferencePageRelayConfiguration checks that relay-configuration.md agrees
// with the relay's key table in both languages.
func TestReferencePageRelayConfiguration(t *testing.T) {
	for _, lang := range refpage.Langs {
		t.Run(lang, func(t *testing.T) {
			src := refpage.Read(t, lang, "relay-configuration")
			for _, problem := range checkRelayConfigurationPage(src, lang) {
				t.Error(problem)
			}
		})
	}
}

// TestReferencePageRelayConfigurationFixtures checks that each planted page
// defect is reported, in both languages.
func TestReferencePageRelayConfigurationFixtures(t *testing.T) {
	fixtures := []struct {
		name  string
		plant func(*testing.T, []byte) []byte
		key   string
		want  func(refpage.Vocabulary) string
	}{
		{
			name: "missing key row",
			plant: func(t *testing.T, src []byte) []byte {
				return dropRelayConfigurationRow(t, src, "relay.max_connections")
			},
			key:  "relay.max_connections",
			want: func(refpage.Vocabulary) string { return "missing key row" },
		},
		{
			name: "extra key row",
			plant: func(t *testing.T, src []byte) []byte {
				return insertRelayConfigurationRow(t, src, "relay.max_connections",
					"| `relay.nonexistent` | string | `x` | at once | Not a key. |")
			},
			key:  "relay.nonexistent",
			want: func(refpage.Vocabulary) string { return "unexpected key row" },
		},
		{
			name: "duration default changed",
			plant: func(t *testing.T, src []byte) []byte {
				return setRelayConfigurationDefault(t, src, "relay.handshake_timeout", "`30s`")
			},
			key:  "relay.handshake_timeout",
			want: func(refpage.Vocabulary) string { return "10s" },
		},
		{
			name: "integer default changed",
			plant: func(t *testing.T, src []byte) []byte {
				return setRelayConfigurationDefault(t, src, "relay.max_connections", "`20000`")
			},
			key:  "relay.max_connections",
			want: func(refpage.Vocabulary) string { return "2048" },
		},
		{
			name: "empty word replaced by a code span",
			plant: func(t *testing.T, src []byte) []byte {
				return setRelayConfigurationDefault(t, src, "relay.address", "`none`")
			},
			key:  "relay.address",
			want: func(words refpage.Vocabulary) string { return words.Empty },
		},
		{
			name: "duplicate key row",
			plant: func(t *testing.T, src []byte) []byte {
				return insertRelayConfigurationRow(t, src, "relay.listen",
					"| `relay.listen` | string | `:17444` | at once | Duplicate. |")
			},
			key:  "relay.listen",
			want: func(refpage.Vocabulary) string { return "duplicate key row" },
		},
	}
	for _, lang := range refpage.Langs {
		words, _ := refpage.Words(lang)
		for _, fixture := range fixtures {
			t.Run(lang+"/"+fixture.name, func(t *testing.T) {
				src := fixture.plant(t, refpage.Read(t, lang, "relay-configuration"))
				problems := checkRelayConfigurationPage(src, lang)
				if len(problems) != 1 {
					t.Fatalf("got %d problems, want 1: %v", len(problems), problems)
				}
				problem := problems[0]
				if problem.lang != lang {
					t.Errorf("problem names language %q, want %q", problem.lang, lang)
				}
				if problem.key != fixture.key {
					t.Errorf("problem names key %q, want %q", problem.key, fixture.key)
				}
				if want := fixture.want(words); !strings.Contains(problem.item, want) {
					t.Errorf("problem item %q does not mention %q", problem.item, want)
				}
			})
		}
	}
}

type relayReferenceProblem struct {
	lang string
	key  string
	item string
}

func (p relayReferenceProblem) String() string {
	return fmt.Sprintf("%s: key %q: %s", p.lang, p.key, p.item)
}

// checkRelayConfigurationPage returns every disagreement between the relay
// configuration page src and the key table in lang, each naming the language,
// the key and the item.
func checkRelayConfigurationPage(src []byte, lang string) []relayReferenceProblem {
	words, ok := refpage.Words(lang)
	if !ok {
		return []relayReferenceProblem{{lang: lang, item: fmt.Sprintf("unknown language %q", lang)}}
	}
	rows, err := refpage.FirstTable(src)
	if err != nil {
		return []relayReferenceProblem{{lang: lang, item: err.Error()}}
	}
	cells := make(map[string]string, len(rows))
	var problems []relayReferenceProblem
	for _, row := range rows {
		if len(row) < 3 {
			return []relayReferenceProblem{{lang: lang, item: fmt.Sprintf("table row has %d cells, want at least 3", len(row))}}
		}
		key, ok := refpage.CodeSpan(row[0])
		if !ok {
			return []relayReferenceProblem{{lang: lang, key: row[0], item: "key cell is not one code span"}}
		}
		if _, dup := cells[key]; dup {
			problems = append(problems, relayReferenceProblem{lang: lang, key: key, item: "duplicate key row"})
			continue
		}
		cells[key] = row[2]
	}
	known := make(map[string]bool, len(configKeyTable))
	for i := range configKeyTable {
		known[configKeyTable[i].name] = true
	}
	for i := range configKeyTable {
		spec := &configKeyTable[i]
		cell, ok := cells[spec.name]
		if !ok {
			problems = append(problems, relayReferenceProblem{lang: lang, key: spec.name, item: "missing key row"})
			continue
		}
		switch {
		case spec.empty:
			if cell != words.Empty {
				problems = append(problems, relayReferenceProblem{
					lang: lang, key: spec.name,
					item: fmt.Sprintf("default %q, want the empty word %q", cell, words.Empty),
				})
			}
		case spec.derived:
			if cell != words.Derived {
				problems = append(problems, relayReferenceProblem{
					lang: lang, key: spec.name,
					item: fmt.Sprintf("default %q, want the derived word %q", cell, words.Derived),
				})
			}
		default:
			got, ok := refpage.CodeSpan(cell)
			if !ok || got != spec.def {
				problems = append(problems, relayReferenceProblem{
					lang: lang, key: spec.name,
					item: fmt.Sprintf("default %q, want the code span %q", cell, spec.def),
				})
			}
		}
	}
	for key := range cells {
		if !known[key] {
			problems = append(problems, relayReferenceProblem{lang: lang, key: key, item: "unexpected key row"})
		}
	}
	sort.Slice(problems, func(i, j int) bool {
		if problems[i].key != problems[j].key {
			return problems[i].key < problems[j].key
		}
		return problems[i].item < problems[j].item
	})
	return problems
}

func relayConfigurationRow(line string) (key string, cells []string, ok bool) {
	line = strings.TrimSpace(line)
	if !strings.HasPrefix(line, "|") {
		return "", nil, false
	}
	cells = strings.Split(strings.Trim(line, "|"), "|")
	for i := range cells {
		cells[i] = strings.TrimSpace(cells[i])
	}
	if len(cells) < 3 {
		return "", nil, false
	}
	key, isSpan := refpage.CodeSpan(cells[0])
	if !isSpan {
		return "", nil, false
	}
	return key, cells, true
}

func dropRelayConfigurationRow(t *testing.T, src []byte, key string) []byte {
	t.Helper()
	lines := strings.Split(string(src), "\n")
	for i, line := range lines {
		if k, _, ok := relayConfigurationRow(line); ok && k == key {
			lines = append(lines[:i:i], lines[i+1:]...)
			return []byte(strings.Join(lines, "\n"))
		}
	}
	t.Fatalf("relay configuration page has no row for %q", key)
	return nil
}

func insertRelayConfigurationRow(t *testing.T, src []byte, afterKey, row string) []byte {
	t.Helper()
	lines := strings.Split(string(src), "\n")
	for i, line := range lines {
		if k, _, ok := relayConfigurationRow(line); ok && k == afterKey {
			out := make([]string, 0, len(lines)+1)
			out = append(out, lines[:i+1]...)
			out = append(out, row)
			out = append(out, lines[i+1:]...)
			return []byte(strings.Join(out, "\n"))
		}
	}
	t.Fatalf("relay configuration page has no row for %q", afterKey)
	return nil
}

func setRelayConfigurationDefault(t *testing.T, src []byte, key, cell string) []byte {
	t.Helper()
	lines := strings.Split(string(src), "\n")
	for i, line := range lines {
		k, cells, ok := relayConfigurationRow(line)
		if !ok || k != key {
			continue
		}
		cells[2] = cell
		lines[i] = "| " + strings.Join(cells, " | ") + " |"
		return []byte(strings.Join(lines, "\n"))
	}
	t.Fatalf("relay configuration page has no row for %q", key)
	return nil
}

// TestDataDirKey checks that relay.data_dir accepts an absolute path, is
// cleaned, and refuses empty, relative and tilde values naming the key and
// line.
func TestDataDirKey(t *testing.T) {
	cfg, err := LoadConfig(writeRelayConfig(t, `relay:
  address: relay.example.test:17444
  data_dir: /srv/peers-relay/./data
`))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	dir, set := cfg.DataDir()
	if !set || dir != "/srv/peers-relay/data" {
		t.Fatalf("DataDir() = %q, %v; want /srv/peers-relay/data, true", dir, set)
	}
	for _, value := range []string{`""`, `relative/path`, `"~/data"`} {
		path := writeRelayConfig(t, "relay:\n  address: relay.example.test:17444\n  data_dir: "+value+"\n")
		if _, err := LoadConfig(path); err == nil {
			t.Fatalf("data_dir %s was accepted", value)
		} else if text := err.Error(); !strings.Contains(text, "relay.data_dir") || !strings.Contains(text, "line 3") || !strings.Contains(text, "must be an absolute path") {
			t.Fatalf("data_dir %s refusal = %q, want the key, the line and the reason", value, err)
		}
	}
}

// TestDataDirInFile checks the reader used by the purge and the status
// command: a missing file sets nothing, unset leaves it unset, set returns the
// directory, and an unreadable or invalid file is an error.
func TestDataDirInFile(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing.yaml")
	if dir, set, err := DataDirInFile(missing); err != nil || set || dir != "" {
		t.Fatalf("DataDirInFile(missing) = %q, %v, %v; want \"\", false, nil", dir, set, err)
	}
	unset := writeRelayConfig(t, "relay:\n  address: relay.example.test:17444\n")
	if dir, set, err := DataDirInFile(unset); err != nil || set || dir != "" {
		t.Fatalf("DataDirInFile(unset) = %q, %v, %v", dir, set, err)
	}
	set := writeRelayConfig(t, "relay:\n  data_dir: /srv/relay-data\n")
	if dir, got, err := DataDirInFile(set); err != nil || !got || dir != "/srv/relay-data" {
		t.Fatalf("DataDirInFile(set) = %q, %v, %v", dir, got, err)
	}
	invalid := writeRelayConfig(t, "relay:\n  data_dir: relative\n")
	if _, _, err := DataDirInFile(invalid); err == nil {
		t.Fatal("DataDirInFile(invalid) = nil error")
	}
	if os.Geteuid() == 0 {
		t.Skip("root reads a mode-0000 file; the unreadable case needs an ordinary account")
	}
	unreadable := filepath.Join(t.TempDir(), "unreadable.yaml")
	if err := os.WriteFile(unreadable, []byte("relay:\n  data_dir: /x\n"), 0o000); err != nil {
		t.Fatal(err)
	}
	if _, _, err := DataDirInFile(unreadable); err == nil {
		t.Fatal("DataDirInFile(unreadable) = nil error")
	}
}

// writeRelayConfig writes content as a relay.yaml in a fresh directory and
// returns the path.
func writeRelayConfig(t *testing.T, content string) string {
	t.Helper()
	dir := t.TempDir()
	return writeRelayFile(t, dir, "relay.yaml", content)
}
