package relay

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func writeRelayConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "relay.yaml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func loadRelayConfig(t *testing.T, content string) Config {
	t.Helper()
	cfg, err := LoadConfig(writeRelayConfig(t, content))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	return cfg
}

func shortestDuration(d time.Duration) string {
	s := d.String()
	if strings.HasSuffix(s, "m0s") {
		s = strings.TrimSuffix(s, "0s")
	}
	if strings.HasSuffix(s, "h0m") {
		s = strings.TrimSuffix(s, "0m")
	}
	return s
}

// defaultText renders a configuration value the way the reference page shows
// its default.
func defaultText(t *testing.T, c Config, name string) string {
	t.Helper()
	switch name {
	case "relay.listen":
		return c.listen
	case "relay.max_connections":
		return strconv.Itoa(c.maxConnections)
	case "relay.max_unauthenticated_per_source":
		return strconv.Itoa(c.maxUnauthenticatedPerSource)
	case "relay.handshake_timeout":
		return shortestDuration(c.handshakeTimeout)
	case "relay.idle_timeout":
		return shortestDuration(c.idleTimeout)
	case "limits.registrations":
		return strconv.Itoa(c.limits.registrations)
	case "limits.relayed_connections":
		return strconv.Itoa(c.limits.relayedConnections)
	case "limits.attempts_per_minute":
		return strconv.Itoa(c.limits.attemptsPerMinute)
	case "limits.bandwidth":
		return strconv.Itoa(c.limits.bandwidth)
	case "log.level":
		return c.logLevel
	case "update.check":
		return strconv.FormatBool(c.updateCheck)
	case "update.check_interval":
		return shortestDuration(c.updateCheckInterval)
	}
	t.Fatalf("no default text for key %s", name)
	return ""
}

// checkDefaults asserts that cfg holds every default of design-relay's key
// table, that no certificate is named and that Listen reports the default.
func checkDefaults(t *testing.T, cfg Config) {
	t.Helper()
	for _, spec := range configKeyTable {
		if spec.empty || spec.derived {
			continue
		}
		if got := defaultText(t, cfg, spec.name); got != spec.def {
			t.Errorf("%s default = %q, want %q", spec.name, got, spec.def)
		}
	}
	if cfg.CertificateNamed() {
		t.Error("CertificateNamed = true, want false")
	}
	if got := cfg.Listen(); got != ":17444" {
		t.Errorf("Listen = %q, want :17444", got)
	}
}

// TestConfigDefaults checks that an empty or comment-only file gives every
// default of the key table.
func TestConfigDefaults(t *testing.T) {
	for name, content := range map[string]string{
		"empty":         "",
		"comment only":  "# nothing but a comment\n\n",
		"blank lines":   "\n\n",
		"trailing tabs": "# comment\r\n",
	} {
		t.Run(name, func(t *testing.T) {
			checkDefaults(t, loadRelayConfig(t, content))
		})
	}
}

// TestConfigListen checks that Listen returns the relay.listen value the file
// sets.
func TestConfigListen(t *testing.T) {
	for _, value := range []string{":17444", "127.0.0.1:0", "localhost:9000", "[::1]:17444", "0.0.0.0:17444"} {
		t.Run(value, func(t *testing.T) {
			cfg := loadRelayConfig(t, "relay:\n  listen: \""+value+"\"\n")
			if got := cfg.Listen(); got != value {
				t.Errorf("Listen = %q, want %q", got, value)
			}
		})
	}
}

// TestConfigBoundsAndTypes checks that every out-of-bound value and every
// value of the wrong YAML type is refused, naming the path, key and line.
func TestConfigBoundsAndTypes(t *testing.T) {
	cases := []struct {
		name    string
		content string
		key     string
		reason  string
	}{
		{"zero max_connections", "relay:\n  max_connections: 0\n", "relay.max_connections", "must be greater than 0"},
		{"negative max_connections", "relay:\n  max_connections: -1\n", "relay.max_connections", "must be greater than 0"},
		{"zero max_unauthenticated", "relay:\n  max_unauthenticated_per_source: 0\n", "relay.max_unauthenticated_per_source", "must be greater than 0"},
		{"zero registrations", "limits:\n  registrations: 0\n", "limits.registrations", "must be greater than 0"},
		{"negative bandwidth", "limits:\n  bandwidth: -5\n", "limits.bandwidth", "must be greater than 0"},
		{"zero handshake", "relay:\n  handshake_timeout: 0s\n", "relay.handshake_timeout", "must be greater than 0"},
		{"zero idle", "relay:\n  idle_timeout: 0s\n", "relay.idle_timeout", "must be greater than 0"},
		{"short check interval", "update:\n  check_interval: 59m\n", "update.check_interval", "must be at least 1h"},
		{"relative certificate", "relay:\n  tls_cert_file: relay.crt\n", "relay.tls_cert_file", "must be an absolute path"},
		{"relative key", "relay:\n  tls_key_file: relay.key\n", "relay.tls_key_file", "must be an absolute path"},
		{"port too large", "relay:\n  listen: \":65536\"\n", "relay.listen", "between 0 and 65535"},
		{"quoted integer", "relay:\n  max_connections: \"10\"\n", "relay.max_connections", "must be a YAML integer"},
		{"integer duration", "relay:\n  handshake_timeout: 10\n", "relay.handshake_timeout", "must be a YAML string holding a duration"},
		{"invalid duration", "relay:\n  idle_timeout: soon\n", "relay.idle_timeout", "must be a duration"},
		{"quoted boolean", "update:\n  check: \"true\"\n", "update.check", "must be a YAML boolean"},
		{"invalid log level", "log:\n  level: verbose\n", "log.level", "must be one of debug, info, warn, error"},
		{"empty listen", "relay:\n  listen: \"\"\n", "relay.listen", "missing value"},
		{"null certificate", "relay:\n  tls_cert_file:\n", "relay.tls_cert_file", "missing value"},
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
		{"unknown key", "relay:\n  nope: 1\n", "relay.nope at line 2: unknown key"},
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

// TestConfigDirectoryNamesPathOnce checks that a directory, which opens but
// cannot be read, is reported with its path once.
func TestConfigDirectoryNamesPathOnce(t *testing.T) {
	dir := t.TempDir()
	_, err := LoadConfig(dir)
	if err == nil {
		t.Fatal("LoadConfig accepted a directory")
	}
	if got := strings.Count(err.Error(), dir); got != 1 {
		t.Errorf("error %q names the path %d times, want 1", err, got)
	}
}

// TestConfigUserLimits checks that a user_limits override replaces only the
// limit it names and that other users keep the limits block.
func TestConfigUserLimits(t *testing.T) {
	cfg := loadRelayConfig(t, `limits:
  registrations: 64
  relayed_connections: 1024
  attempts_per_minute: 120
  bandwidth: 4194304
user_limits:
  alice:
    registrations: 5
  bob:
    bandwidth: 8192
  empty: {}
`)
	if got, want := cfg.limitsFor("alice"), (limitSet{registrations: 5, relayedConnections: 1024, attemptsPerMinute: 120, bandwidth: 4194304}); got != want {
		t.Errorf("limitsFor(alice) = %+v, want %+v", got, want)
	}
	if got, want := cfg.limitsFor("bob"), (limitSet{registrations: 64, relayedConnections: 1024, attemptsPerMinute: 120, bandwidth: 8192}); got != want {
		t.Errorf("limitsFor(bob) = %+v, want %+v", got, want)
	}
	if got := cfg.limitsFor("empty"); got != cfg.limits {
		t.Errorf("limitsFor(empty) = %+v, want the limits block %+v", got, cfg.limits)
	}
	if got := cfg.limitsFor("carol"); got != cfg.limits {
		t.Errorf("limitsFor(carol) = %+v, want the limits block %+v", got, cfg.limits)
	}
}

// TestConfigTemplate checks that the installer's template loads to the
// defaults and names every key of the table once.
func TestConfigTemplate(t *testing.T) {
	template := ConfigTemplate()
	cfg, err := LoadConfig(writeRelayConfig(t, string(template)))
	if err != nil {
		t.Fatalf("ConfigTemplate does not load: %v", err)
	}
	checkDefaults(t, cfg)

	counts := templateKeyCounts(string(template))
	for _, spec := range configKeyTable {
		if got := counts[spec.name]; got != 1 {
			t.Errorf("key %s is named %d times in the template, want 1", spec.name, got)
		}
	}
	if strings.Contains(string(template), "443") {
		t.Error("the template mentions port 443")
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
