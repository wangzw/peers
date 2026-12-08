package relay

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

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
		{"limits.quota", "limits:\n  quota: 1\n", "limits.quota", "the traffic quota is not implemented in this release"},
		{"limits.quota_period", "limits:\n  quota_period: day\n", "limits.quota_period", "the traffic quota is not implemented in this release"},
		{"user quota", "user_limits:\n  alice:\n    quota: 1\n", "user_limits.alice.quota", "the traffic quota is not implemented in this release"},
		{"user quota_period", "user_limits:\n  alice:\n    quota_period: day\n", "user_limits.alice.quota_period", "the traffic quota is not implemented in this release"},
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

// quotaReasonText is the reason a configuration file setting a key of the
// traffic quota is refused.
const quotaReasonText = "the traffic quota is not implemented in this release"

// TestConfigQuotaKeys checks that each key of the traffic quota is refused with
// its own reason in the form of the unknown-key error, that another unknown key
// keeps the unknown-key reason, and that a reload with a quota key is not
// adopted and sets config_error.
func TestConfigQuotaKeys(t *testing.T) {
	cases := []struct {
		name    string
		content string
		key     string
	}{
		{"limits.quota", "limits:\n  quota: 10485760\n", "limits.quota"},
		{"limits.quota_period", "limits:\n  quota_period: day\n", "limits.quota_period"},
		{"user quota", "user_limits:\n  alice:\n    quota: 10485760\n", "user_limits.alice.quota"},
		{"user quota_period", "user_limits:\n  alice:\n    quota_period: day\n", "user_limits.alice.quota_period"},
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
			if !strings.Contains(msg, quotaReasonText) {
				t.Errorf("error %q does not contain the quota reason", msg)
			}
			if strings.Contains(msg, "unknown key") {
				t.Errorf("error %q uses the unknown-key reason", msg)
			}
		})
	}

	t.Run("another unknown key keeps its reason", func(t *testing.T) {
		path := writeRelayConfig(t, "limits:\n  quota_bytes: 1\n")
		_, err := LoadConfig(path)
		if err == nil {
			t.Fatal("LoadConfig accepted an unknown key")
		}
		msg := err.Error()
		if !strings.Contains(msg, "limits.quota_bytes at line 2: unknown key") {
			t.Errorf("error %q does not keep the unknown-key reason", msg)
		}
		if strings.Contains(msg, quotaReasonText) {
			t.Errorf("error %q used the quota reason for an unknown key", msg)
		}
	})

	t.Run("reload is not adopted", func(t *testing.T) {
		path := writeRelayConfig(t, "limits:\n  quota: 1\n")
		var buf bytes.Buffer
		p := &program{configPath: path}
		p.log = testRelayLog(&buf)
		w := &configWatcher{
			prog:  p,
			paths: Paths{ConfigFile: path},
			rule:  fileRuleFor(LevelUser, os.Geteuid()),
			log:   p.log,
		}
		w.applyConfig()
		configError, _, _ := p.configStatus()
		if want := "limits.quota at line 2: " + quotaReasonText; !strings.Contains(configError, want) {
			t.Errorf("config_error = %q, want it to contain %q", configError, want)
		}
		if _, pending, _ := p.configStatus(); len(pending) != 0 {
			t.Errorf("pending_restart = %v, want none", pending)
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
user_limits:
  alice:
    registrations: 5
  bob:
    bandwidth: 8192
  empty: {}
`)
	if got, want := cfg.limitsFor("alice"), (limitSet{registrations: 5, relayedConnections: 32, attemptsPerMinute: 600, dialsPerTarget: 120, bandwidth: 1048576}); got != want {
		t.Errorf("limitsFor(alice) = %+v, want %+v", got, want)
	}
	if got, want := cfg.limitsFor("bob"), (limitSet{registrations: 64, relayedConnections: 32, attemptsPerMinute: 600, dialsPerTarget: 120, bandwidth: 8192}); got != want {
		t.Errorf("limitsFor(bob) = %+v, want %+v", got, want)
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
	for _, absent := range []string{"tls_cert_file", "tls_key_file", "quota"} {
		if strings.Contains(template, absent) {
			t.Errorf("the template holds %q", absent)
		}
	}
	for _, want := range []string{
		"# address: relay.example.test\n",
		"# The address Brokers use to reach this relay, as host or host:port; the port defaults to 443.",
		"with a self-signed certificate on port 443 when relay.address names no port\n# and on port 17444 when it names one",
	} {
		if !strings.Contains(template, want) {
			t.Errorf("the template does not hold %q", want)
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
