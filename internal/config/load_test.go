package config

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

type fixedRoutes struct {
	addrs []netip.Addr
	err   error
}

func (f fixedRoutes) DefaultRouteAddresses() ([]netip.Addr, error) {
	return f.addrs, f.err
}

func oneRoute(t *testing.T, addr string) addressSource {
	t.Helper()
	return fixedRoutes{addrs: []netip.Addr{netip.MustParseAddr(addr)}}
}

// newLoadTestCore builds a core confined to home with the runtime and data
// directory checks replaced, so nothing touches the host. The data directory
// exists when the caller has not created it, because the state directory's
// parent must exist for the audit log the skipped data check leaves to Load.
func newLoadTestCore(t *testing.T, home string, routes addressSource) *core {
	t.Helper()
	dataDir := filepath.Join(home, ".peers")
	if _, err := os.Lstat(dataDir); errors.Is(err, os.ErrNotExist) {
		if err := os.Mkdir(dataDir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	c := newCore()
	c.skipDataCheck = true
	c.noBackground = true
	c.checkRuntime = func() (string, error) { return home, nil }
	c.homeDir = func() (string, error) { return home, nil }
	c.euid = func() int { return os.Geteuid() }
	c.hostname = func() (string, error) { return "hostA", nil }
	c.accountName = func() (string, error) { return "tester", nil }
	c.now = func() time.Time { return time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC) }
	c.routesSrc = watchTestRoutes{}
	if routes != nil {
		c.routesSrc = routes
	}
	t.Cleanup(c.close)
	return c
}

func writeLoadTestConfig(t *testing.T, home, body string) string {
	t.Helper()
	dir := filepath.Join(home, ".peers")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// TestLoadDefaults checks that loading an absent configuration file yields the
// defaults, the default alias and the default-route advertised address.
func TestLoadDefaults(t *testing.T) {
	home := t.TempDir()
	c := newLoadTestCore(t, home, oneRoute(t, "192.0.2.20"))
	if err := c.load(ModeUser, ""); err != nil {
		t.Fatalf("load() error = %v", err)
	}

	if got := c.values["broker.listen"].String; got != ":17443" {
		t.Errorf("broker.listen = %q, want :17443", got)
	}
	if want := (listenAddr{set: true, all: true, port: 17443}); c.effectiveListen != want {
		t.Errorf("effectiveListen = %+v, want %+v", c.effectiveListen, want)
	}
	if got := c.values["broker.alias"].String; got != "hostA.tester" {
		t.Errorf("broker.alias = %q, want hostA.tester", got)
	}
	want := []AdvertisedAddr{{Kind: AdvertisedKindDirect, Addr: "192.0.2.20:17443"}}
	if !sameAddresses(c.advertised, want) {
		t.Errorf("advertised = %+v, want %+v", c.advertised, want)
	}
	if wantPath := filepath.Join(home, ".peers", "config.yaml"); c.paths.ConfigFile != wantPath {
		t.Errorf("ConfigFile = %q, want %q", c.paths.ConfigFile, wantPath)
	}
	if c.audit == nil {
		t.Error("audit log was not opened")
	}
}

// TestREQBrokerConfig028_DefaultAndEmptyListen checks that the default
// configuration listens on every address at port 17443 and that an explicitly
// empty listen address listens on nothing.
func TestREQBrokerConfig028_DefaultAndEmptyListen(t *testing.T) {
	t.Run("default", func(t *testing.T) {
		home := t.TempDir()
		c := newLoadTestCore(t, home, oneRoute(t, "192.0.2.20"))
		if err := c.load(ModeUser, ""); err != nil {
			t.Fatalf("load() error = %v", err)
		}
		if !c.effectiveListen.set || !c.effectiveListen.all || c.effectiveListen.port != 17443 {
			t.Fatalf("effectiveListen = %+v, want every address at 17443", c.effectiveListen)
		}
	})

	t.Run("empty disables listening", func(t *testing.T) {
		home := t.TempDir()
		writeLoadTestConfig(t, home, "broker:\n  listen: \"\"\n")
		c := newLoadTestCore(t, home, fixedRoutes{err: errors.New("routes must not be enumerated")})
		if err := c.load(ModeUser, ""); err != nil {
			t.Fatalf("load() error = %v", err)
		}
		if c.effectiveListen.set {
			t.Fatalf("effectiveListen = %+v, want not listening", c.effectiveListen)
		}
		if len(c.advertised) != 0 {
			t.Fatalf("advertised = %+v, want an empty list", c.advertised)
		}
		if got := c.values["broker.alias"].String; got != "hostA.tester" {
			t.Fatalf("broker.alias = %q, want hostA.tester", got)
		}
	})
}

// TestREQBrokerConfig025_ListenOverride checks that a listen override replaces
// the configured value for this run and is never written back to the file.
func TestREQBrokerConfig025_ListenOverride(t *testing.T) {
	home := t.TempDir()
	path := writeLoadTestConfig(t, home, "broker:\n  listen: \":17443\"\n")
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	c := newLoadTestCore(t, home, oneRoute(t, "192.0.2.20"))
	if err := c.load(ModeUser, ":17444"); err != nil {
		t.Fatalf("load() error = %v", err)
	}
	if c.effectiveListen.port != 17444 {
		t.Fatalf("effectiveListen.port = %d, want 17444", c.effectiveListen.port)
	}
	if got := c.values["broker.listen"].String; got != ":17444" {
		t.Fatalf("broker.listen = %q, want the override :17444", got)
	}
	if len(c.advertised) != 1 || c.advertised[0].Addr != "192.0.2.20:17444" {
		t.Fatalf("advertised = %+v, want the override port", c.advertised)
	}
	if c.lastIgnoredListen != ":17443" {
		t.Fatalf("lastIgnoredListen = %q, want the file value :17443", c.lastIgnoredListen)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Fatalf("the config file changed after load with an override:\nbefore %q\nafter  %q", before, after)
	}
}

// TestREQBrokerConfig025_OverrideSkipsInvalidFileListen checks that under an
// override the file's broker.listen is not validated.
func TestREQBrokerConfig025_OverrideSkipsInvalidFileListen(t *testing.T) {
	home := t.TempDir()
	writeLoadTestConfig(t, home, "broker:\n  listen: 123\n")

	c := newLoadTestCore(t, home, oneRoute(t, "192.0.2.20"))
	if err := c.load(ModeUser, ":17444"); err != nil {
		t.Fatalf("load() with override error = %v, want nil", err)
	}
	if got := c.values["broker.listen"].String; got != ":17444" {
		t.Fatalf("broker.listen = %q, want :17444", got)
	}

	plain := newLoadTestCore(t, home, oneRoute(t, "192.0.2.20"))
	err := plain.load(ModeUser, "")
	if err == nil {
		t.Fatal("load() without an override accepted a non-string broker.listen")
	}
	if !errors.Is(err, ErrInvalidValue) {
		t.Fatalf("load() error = %v, want ErrInvalidValue", err)
	}
}

// TestLoadRejectsInvalidValue checks that loading refuses an invalid value and
// names the key.
func TestLoadRejectsInvalidValue(t *testing.T) {
	home := t.TempDir()
	writeLoadTestConfig(t, home, "log:\n  level: verbose\n")
	c := newLoadTestCore(t, home, oneRoute(t, "192.0.2.20"))
	err := c.load(ModeUser, "")
	if err == nil {
		t.Fatal("load() accepted an unknown log level")
	}
	if !errors.Is(err, ErrInvalidValue) {
		t.Fatalf("load() error = %v, want ErrInvalidValue", err)
	}
	if !strings.Contains(err.Error(), "log.level") {
		t.Fatalf("load() error = %v, want it to name log.level", err)
	}
}

// TestLoadRejectsCrossKeyRules checks that loading refuses values that violate
// a cross-key rule and names the offending key.
func TestLoadRejectsCrossKeyRules(t *testing.T) {
	tests := []struct {
		name string
		body string
		key  string
	}{
		{
			name: "reconnect_max below reconnect_min",
			body: "link:\n  reconnect_max: 500ms\n",
			key:  "link.reconnect_max",
		},
		{
			name: "keepalive_timeout not below the interval",
			body: "link:\n  keepalive_timeout: 15s\n",
			key:  "link.keepalive_timeout",
		},
		{
			name: "redial_for below reconnect_grace",
			body: "link:\n  redial_for: 30s\n",
			key:  "link.redial_for",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			home := t.TempDir()
			writeLoadTestConfig(t, home, tc.body)
			c := newLoadTestCore(t, home, oneRoute(t, "192.0.2.20"))
			err := c.load(ModeUser, "")
			if err == nil {
				t.Fatal("load() accepted values that violate a cross-key rule")
			}
			if !errors.Is(err, ErrInvalidValue) {
				t.Fatalf("load() error = %v, want ErrInvalidValue", err)
			}
			if !strings.Contains(err.Error(), tc.key) {
				t.Fatalf("load() error = %v, want it to name %s", err, tc.key)
			}
		})
	}
}

// TestREQBrokerConfig032_StartupRejectsCombination checks that an illegal
// listen/advertise combination stops startup with ErrInvalidCombination.
func TestREQBrokerConfig032_StartupRejectsCombination(t *testing.T) {
	tests := []struct {
		name string
		body string
	}{
		{
			name: "specific listener with a port-only advertise",
			body: "broker:\n  listen: \"127.0.0.1:17443\"\n  advertise: \":18443\"\n",
		},
		{
			name: "not listening with advertise set",
			body: "broker:\n  listen: \"\"\n  advertise: \"a.example:443\"\n",
		},
		{
			name: "not listening with advertise_extra set",
			body: "broker:\n  listen: \"\"\n  advertise_extra: [a.example]\n",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			home := t.TempDir()
			writeLoadTestConfig(t, home, tc.body)
			c := newLoadTestCore(t, home, oneRoute(t, "192.0.2.20"))
			err := c.load(ModeUser, "")
			if err == nil {
				t.Fatal("load() accepted an illegal combination")
			}
			if !errors.Is(err, ErrInvalidCombination) {
				t.Fatalf("load() error = %v, want ErrInvalidCombination", err)
			}
		})
	}
}

// TestLoadREQBrokerConfig036_TooManyConfigured checks that more than eight
// configured addresses are rejected at startup.
func TestLoadREQBrokerConfig036_TooManyConfigured(t *testing.T) {
	var body strings.Builder
	body.WriteString("broker:\n  advertise_extra:\n")
	for i := 0; i < 9; i++ {
		body.WriteString("    - host")
		body.WriteString(string(rune('a' + i)))
		body.WriteString(".example\n")
	}
	home := t.TempDir()
	writeLoadTestConfig(t, home, body.String())
	c := newLoadTestCore(t, home, oneRoute(t, "192.0.2.20"))
	err := c.load(ModeUser, "")
	if err == nil {
		t.Fatal("load() accepted nine configured addresses")
	}
	if !errors.Is(err, ErrTooManyAddresses) {
		t.Fatalf("load() error = %v, want ErrTooManyAddresses", err)
	}
}

// TestLoadREQBrokerConfig030_PortOnly checks that with a port-only advertise
// the default-route addresses carry the configured port.
func TestLoadREQBrokerConfig030_PortOnly(t *testing.T) {
	home := t.TempDir()
	writeLoadTestConfig(t, home, "broker:\n  advertise: \":18443\"\n")
	c := newLoadTestCore(t, home, oneRoute(t, "192.0.2.20"))
	if err := c.load(ModeUser, ""); err != nil {
		t.Fatalf("load() error = %v", err)
	}
	want := []AdvertisedAddr{{Kind: AdvertisedKindDirect, Addr: "192.0.2.20:18443"}}
	if !sameAddresses(c.advertised, want) {
		t.Fatalf("advertised = %+v, want %+v", c.advertised, want)
	}
}

// TestREQBrokerConfig033_ExtraAppended checks that advertise_extra entries are
// appended and an entry without a port takes the advertise or listen port.
func TestREQBrokerConfig033_ExtraAppended(t *testing.T) {
	tests := []struct {
		name string
		body string
		want []AdvertisedAddr
	}{
		{
			name: "extra after the default-route address",
			body: "broker:\n  advertise_extra: [b.vpn.example]\n",
			want: []AdvertisedAddr{
				{Kind: AdvertisedKindDirect, Addr: "192.0.2.20:17443"},
				{Kind: AdvertisedKindDirect, Addr: "b.vpn.example:17443"},
			},
		},
		{
			name: "extra takes the advertise port",
			body: "broker:\n  advertise: \":18443\"\n  advertise_extra: [b.vpn.example]\n",
			want: []AdvertisedAddr{
				{Kind: AdvertisedKindDirect, Addr: "192.0.2.20:18443"},
				{Kind: AdvertisedKindDirect, Addr: "b.vpn.example:18443"},
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			home := t.TempDir()
			writeLoadTestConfig(t, home, tc.body)
			c := newLoadTestCore(t, home, oneRoute(t, "192.0.2.20"))
			if err := c.load(ModeUser, ""); err != nil {
				t.Fatalf("load() error = %v", err)
			}
			if !sameAddresses(c.advertised, tc.want) {
				t.Fatalf("advertised = %+v, want %+v", c.advertised, tc.want)
			}
		})
	}
}

// TestREQBrokerConfig031_HostAddresses checks that a host in broker.advertise
// becomes the first entry and a bare host takes the listen port.
func TestREQBrokerConfig031_HostAddresses(t *testing.T) {
	tests := []struct {
		name string
		body string
		want []AdvertisedAddr
	}{
		{
			name: "host and port",
			body: "broker:\n  advertise: \"a.example:443\"\n",
			want: []AdvertisedAddr{{Kind: AdvertisedKindDirect, Addr: "a.example:443"}},
		},
		{
			name: "host only uses the listen port",
			body: "broker:\n  advertise: \"a.example\"\n",
			want: []AdvertisedAddr{{Kind: AdvertisedKindDirect, Addr: "a.example:17443"}},
		},
		{
			name: "IPv6 host keeps its brackets",
			body: "broker:\n  advertise: \"[2001:db8::1]:443\"\n",
			want: []AdvertisedAddr{{Kind: AdvertisedKindDirect, Addr: "[2001:db8::1]:443"}},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			home := t.TempDir()
			writeLoadTestConfig(t, home, tc.body)
			c := newLoadTestCore(t, home, fixedRoutes{err: errors.New("routes must not be enumerated")})
			if err := c.load(ModeUser, ""); err != nil {
				t.Fatalf("load() error = %v", err)
			}
			if !sameAddresses(c.advertised, tc.want) {
				t.Fatalf("advertised = %+v, want %+v", c.advertised, tc.want)
			}
		})
	}
}

// TestLoadRoutesFailureOnlyWhenNeeded checks that a route enumeration failure
// does not stop startup and that a combination needing routes starts with an
// empty advertised list and a log entry.
func TestLoadRoutesFailureOnlyWhenNeeded(t *testing.T) {
	t.Run("a configured host does not need the default route", func(t *testing.T) {
		home := t.TempDir()
		writeLoadTestConfig(t, home, "broker:\n  advertise: \"a.example:443\"\n")
		c := newLoadTestCore(t, home, fixedRoutes{err: errors.New("no route table")})
		if err := c.load(ModeUser, ""); err != nil {
			t.Fatalf("load() error = %v, want nil", err)
		}
	})

	t.Run("a route failure starts with an empty list and is logged", func(t *testing.T) {
		home := t.TempDir()
		var logs bytes.Buffer
		c := newLoadTestCore(t, home, fixedRoutes{err: errors.New("no route table")})
		c.logger = slog.New(slog.NewTextHandler(&logs, nil))
		if err := c.load(ModeUser, ""); err != nil {
			t.Fatalf("load() error = %v, want nil: a route failure must not stop startup", err)
		}
		if len(c.advertised) != 0 {
			t.Fatalf("advertised = %+v, want an empty list", c.advertised)
		}
		if !strings.Contains(logs.String(), "default route") {
			t.Fatalf("log = %q, want an error naming the default route", logs.String())
		}
	})
}

type flakyLoadRoutes struct {
	mu    sync.Mutex
	addrs []netip.Addr
	err   error
}

func (f *flakyLoadRoutes) DefaultRouteAddresses() ([]netip.Addr, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]netip.Addr(nil), f.addrs...), f.err
}

func (f *flakyLoadRoutes) recover(addrs ...netip.Addr) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.addrs = append([]netip.Addr(nil), addrs...)
	f.err = nil
}

// TestLoadRoutesEmptyThenFilledByReenumeration checks that re-enumeration
// fills in the addresses that startup left empty.
func TestLoadRoutesEmptyThenFilledByReenumeration(t *testing.T) {
	home := t.TempDir()
	routes := &flakyLoadRoutes{err: errors.New("no route table")}
	c := newLoadTestCore(t, home, routes)
	if err := c.load(ModeUser, ""); err != nil {
		t.Fatalf("load() error = %v, want nil", err)
	}
	if len(c.advertised) != 0 {
		t.Fatalf("advertised = %+v, want an empty list after the route failure", c.advertised)
	}

	routes.recover(netip.MustParseAddr("192.0.2.20"))
	c.reevaluateAdvertised()

	want := []AdvertisedAddr{{Kind: AdvertisedKindDirect, Addr: "192.0.2.20:17443"}}
	if !sameAddresses(c.advertised, want) {
		t.Fatalf("advertised = %+v, want %+v", c.advertised, want)
	}
}

// TestLoadAlias checks that a configured alias is kept and that without one the
// default combines the hostname and account.
func TestLoadAlias(t *testing.T) {
	t.Run("a configured alias is kept", func(t *testing.T) {
		home := t.TempDir()
		writeLoadTestConfig(t, home, "broker:\n  alias: build-box\n")
		c := newLoadTestCore(t, home, oneRoute(t, "192.0.2.20"))
		if err := c.load(ModeUser, ""); err != nil {
			t.Fatalf("load() error = %v", err)
		}
		if !c.explicitAlias {
			t.Error("explicitAlias = false, want true")
		}
		if got := c.values["broker.alias"].String; got != "build-box" {
			t.Fatalf("broker.alias = %q, want build-box", got)
		}
		if got := c.effectiveAlias(); got != "build-box" {
			t.Fatalf("effectiveAlias() = %q, want build-box", got)
		}
	})

	t.Run("without a configured alias the default combines hostname and account", func(t *testing.T) {
		home := t.TempDir()
		c := newLoadTestCore(t, home, oneRoute(t, "192.0.2.20"))
		if err := c.load(ModeUser, ""); err != nil {
			t.Fatalf("load() error = %v", err)
		}
		if c.explicitAlias {
			t.Error("explicitAlias = true, want false")
		}
		if got := c.effectiveAlias(); got != "hostA.tester" {
			t.Fatalf("effectiveAlias() = %q, want hostA.tester", got)
		}
	})
}

// TestREQBrokerConfig023_LoadDoesNotRequireWritePermission checks that a
// write-protected configuration file does not stop startup.
func TestREQBrokerConfig023_LoadDoesNotRequireWritePermission(t *testing.T) {
	home := t.TempDir()
	path := writeLoadTestConfig(t, home, "broker:\n  alias: build-box\n")
	if err := os.Chmod(path, 0o400); err != nil {
		t.Fatal(err)
	}
	c := newLoadTestCore(t, home, oneRoute(t, "192.0.2.20"))
	if err := c.load(ModeUser, ""); err != nil {
		t.Fatalf("load() error = %v, want nil for a read-only config file", err)
	}
	if got := c.effectiveAlias(); got != "build-box" {
		t.Fatalf("effectiveAlias() = %q, want build-box", got)
	}
}

// TestLoadCreatesAuditLogWith0600 checks that loading creates the audit log
// with mode 0600.
func TestLoadCreatesAuditLogWith0600(t *testing.T) {
	home := t.TempDir()
	c := newLoadTestCore(t, home, oneRoute(t, "192.0.2.20"))
	if err := c.load(ModeUser, ""); err != nil {
		t.Fatalf("load() error = %v", err)
	}
	info, err := os.Stat(c.paths.AuditLog)
	if err != nil {
		t.Fatalf("audit log stat error = %v", err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Fatalf("audit log mode = %#o, want 0600", got)
	}
}

// TestLoadCreatesMissingUserDirectory checks that loading the user form creates
// a missing data directory with the permission the Broker requires.
func TestLoadCreatesMissingUserDirectory(t *testing.T) {
	base := t.TempDir()
	home := filepath.Join(base, "home")
	if err := os.Mkdir(home, 0o755); err != nil {
		t.Fatal(err)
	}
	dataDir := filepath.Join(home, ".peers")
	if _, err := os.Lstat(dataDir); !os.IsNotExist(err) {
		t.Fatalf("%s exists before the load", dataDir)
	}

	oldRoot := runtimeRoot
	runtimeRoot = func(int) string { return filepath.Join(base, "runtime") }
	t.Cleanup(func() { runtimeRoot = oldRoot })

	c := newCore()
	c.noBackground = true
	c.checkRuntime = func() (string, error) { return "", nil }
	c.homeDir = func() (string, error) { return home, nil }
	c.euid = func() int { return os.Geteuid() }
	c.hostname = func() (string, error) { return "hostA", nil }
	c.accountName = func() (string, error) { return "tester", nil }
	c.routesSrc = fixedRoutes{}
	t.Cleanup(c.close)

	if err := c.load(ModeUser, ""); err != nil {
		t.Fatalf("load() error = %v", err)
	}

	info, err := os.Lstat(dataDir)
	if err != nil {
		t.Fatalf("lstat %s: %v", dataDir, err)
	}
	if !info.IsDir() {
		t.Fatalf("%s is not a directory", dataDir)
	}
	if perm := info.Mode().Perm(); perm != 0o700 {
		t.Fatalf("%s mode = %#o, want 0700", dataDir, perm)
	}
}

// TestLoadReportsPathResolutionFailure checks that a home directory that cannot
// be determined is reported and no paths are published.
func TestLoadReportsPathResolutionFailure(t *testing.T) {
	base := t.TempDir()
	old := runtimeRoot
	runtimeRoot = func(int) string { return filepath.Join(base, "run") }
	t.Cleanup(func() { runtimeRoot = old })

	c := newLoadTestCore(t, t.TempDir(), oneRoute(t, "192.0.2.20"))
	c.homeDir = func() (string, error) { return "", errors.New("no home directory") }

	err := c.load(ModeUser, "")
	if err == nil {
		t.Fatal("load succeeded without a home directory")
	}
	if !strings.Contains(err.Error(), "cannot determine the home directory") {
		t.Fatalf("load error = %v, want it to name the home directory", err)
	}
	if c.paths.ConfigFile != "" {
		t.Fatalf("paths were published after path resolution failed: %+v", c.paths)
	}
}

// TestLoadReportsRuntimeCheckFailure checks that a failed runtime directory
// check is returned from load.
func TestLoadReportsRuntimeCheckFailure(t *testing.T) {
	c := newLoadTestCore(t, t.TempDir(), oneRoute(t, "192.0.2.20"))
	sentinel := errors.New("runtime directory unavailable")
	c.checkRuntime = func() (string, error) { return "", sentinel }

	if err := c.load(ModeUser, ""); !errors.Is(err, sentinel) {
		t.Fatalf("load error = %v, want the runtime check error", err)
	}
}

// TestCheckRuntimeForLoadCreatesThePreferredDirectory checks that the default
// runtime check creates the preferred runtime directory with its mode.
func TestCheckRuntimeForLoadCreatesThePreferredDirectory(t *testing.T) {
	base := t.TempDir()
	old := runtimeRoot
	runtimeRoot = func(int) string { return filepath.Join(base, "run") }
	t.Cleanup(func() { runtimeRoot = old })

	c := newCore()
	if err := c.checkRuntimeForLoad(); err != nil {
		t.Fatalf("checkRuntimeForLoad: %v", err)
	}
	info, err := os.Stat(filepath.Join(base, "run"))
	if err != nil {
		t.Fatalf("the runtime directory was not created: %v", err)
	}
	if !info.IsDir() {
		t.Fatalf("the runtime path is a %v, want a directory", info.Mode())
	}
	want := os.FileMode(0o700)
	if os.Geteuid() == 0 {
		want = 0o755
	}
	if got := info.Mode().Perm(); got != want {
		t.Fatalf("runtime directory mode = %04o, want %04o", got, want)
	}
}

// TestLoadRejectsInvalidListenValues checks that a listen value that is not
// host:port is refused from both the command-line override and the file.
func TestLoadRejectsInvalidListenValues(t *testing.T) {
	t.Run("override", func(t *testing.T) {
		c := newLoadTestCore(t, t.TempDir(), oneRoute(t, "192.0.2.20"))
		err := c.load(ModeUser, "not-a-host-port")
		if !errors.Is(err, ErrInvalidValue) || !strings.Contains(err.Error(), "broker.listen") {
			t.Fatalf("load error = %v, want an invalid broker.listen error", err)
		}
	})

	t.Run("configured", func(t *testing.T) {
		home := t.TempDir()
		writeLoadTestConfig(t, home, "broker:\n  listen: not-a-host-port\n")
		c := newLoadTestCore(t, home, oneRoute(t, "192.0.2.20"))
		err := c.load(ModeUser, "")
		if !errors.Is(err, ErrInvalidValue) || !strings.Contains(err.Error(), "broker.listen") {
			t.Fatalf("load error = %v, want an invalid broker.listen error", err)
		}
	})
}

// dataLoadCore builds a user-mode core that really prepares the data directory
// under home.
func dataLoadCore(t *testing.T, home string) *core {
	t.Helper()
	c := newLoadTestCore(t, home, oneRoute(t, "192.0.2.20"))
	c.skipDataCheck = false
	return c
}

// TestLoadClassifiesDataDirectoryFailure checks that an unusable data directory
// makes Load report a DataUnavailableError matching both the sentinel and the
// concrete cause.
func TestLoadClassifiesDataDirectoryFailure(t *testing.T) {
	home := t.TempDir()
	// A symbolic link at the data directory is refused for every account.
	dataDir := filepath.Join(home, ".peers")
	target := filepath.Join(home, "target")
	if err := os.Mkdir(target, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, dataDir); err != nil {
		t.Fatal(err)
	}
	c := dataLoadCore(t, home)

	err := c.load(ModeUser, "")
	if !errors.Is(err, ErrDataUnavailable) {
		t.Fatalf("load error = %v, want ErrDataUnavailable", err)
	}
	if !errors.Is(err, ErrNotOwned) {
		t.Fatalf("load error = %v, want ErrNotOwned", err)
	}
	if !strings.Contains(err.Error(), dataDir) {
		t.Errorf("load error = %v, want it to name %s", err, dataDir)
	}
	var de *DataUnavailableError
	if !errors.As(err, &de) {
		t.Fatalf("load error %T is not a *DataUnavailableError", err)
	}
	if de.Paths.DataDir != filepath.Join(home, ".peers") {
		t.Errorf("Paths.DataDir = %q", de.Paths.DataDir)
	}
	if de.Err == nil {
		t.Fatal("DataUnavailableError carries no cause")
	}
}

// errorTextWithoutPaths removes the resolved paths from a DataUnavailableError's
// text, so a check that no configuration value leaks does not mistake a path for
// one; longer paths go first because the others live under them.
func errorTextWithoutPaths(err error, paths PathSet) string {
	text := err.Error()
	for _, p := range []string{paths.AuditLog, paths.StateDir, paths.ConfigFile, paths.DataDir, paths.RuntimeDir} {
		if p != "" {
			text = strings.ReplaceAll(text, p, "")
		}
	}
	return text
}

// TestLoadCarriesSocketSettingsOnAuditFailure checks that an unopenable audit
// log still carries the loaded socket settings and keeps them out of the error
// text.
func TestLoadCarriesSocketSettingsOnAuditFailure(t *testing.T) {
	// A fixed "0660" in the home directory makes a check that mistakes a path
	// for a configuration value fail deterministically rather than only when a
	// random temporary name happens to contain the digits.
	home := filepath.Join(t.TempDir(), "home-0660")
	if err := os.MkdirAll(home, 0o700); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(home, ".peers")
	if err := os.MkdirAll(filepath.Join(dir, "state", "audit.log"), 0o700); err != nil {
		t.Fatal(err)
	}
	body := "broker:\n  local_socket_group: agents\n  local_socket_mode: \"0660\"\n"
	if err := os.WriteFile(filepath.Join(dir, "config.yaml"), []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	c := dataLoadCore(t, home)

	err := c.load(ModeUser, "")
	if !errors.Is(err, ErrDataUnavailable) {
		t.Fatalf("load error = %v, want ErrDataUnavailable", err)
	}
	var de *DataUnavailableError
	if !errors.As(err, &de) {
		t.Fatalf("load error %T is not a *DataUnavailableError", err)
	}
	if !strings.Contains(err.Error(), de.Paths.AuditLog) {
		t.Errorf("error text %q does not name the audit log %s", err, de.Paths.AuditLog)
	}
	if de.LocalSocketGroup != "agents" || de.LocalSocketMode != "0660" {
		t.Errorf("socket settings = %q/%q, want agents/0660", de.LocalSocketGroup, de.LocalSocketMode)
	}
	if text := errorTextWithoutPaths(err, de.Paths); strings.Contains(text, "agents") || strings.Contains(text, "0660") {
		t.Errorf("error text %q names a configuration value", err)
	}
}

// TestLoadReportsParseErrorBeforeDataUnavailable checks that an unparsable
// configuration is reported as a configuration error even when the data
// directory is also unusable.
func TestLoadReportsParseErrorBeforeDataUnavailable(t *testing.T) {
	home := t.TempDir()
	dir := filepath.Join(home, ".peers")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "config.yaml"), []byte("broker: [unclosed\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	// A symbolic link at the state directory is refused for every account.
	if err := os.Symlink(t.TempDir(), filepath.Join(dir, "state")); err != nil {
		t.Fatal(err)
	}
	c := dataLoadCore(t, home)

	err := c.load(ModeUser, "")
	if err == nil {
		t.Fatal("load succeeded on an unparsable configuration")
	}
	if errors.Is(err, ErrDataUnavailable) {
		t.Fatalf("load error = %v, want a configuration error", err)
	}
}

// TestLoadCanBeRetriedAfterDataUnavailable checks that the same core loads
// successfully once the data directory becomes available.
func TestLoadCanBeRetriedAfterDataUnavailable(t *testing.T) {
	home := t.TempDir()
	// A symbolic link at the state directory is refused whatever account runs
	// the load, so the first attempt fails for root as it does for an
	// unprivileged account.
	dataDir := filepath.Join(home, ".peers")
	if err := os.Mkdir(dataDir, 0o700); err != nil {
		t.Fatal(err)
	}
	stateLink := filepath.Join(dataDir, "state")
	if err := os.Symlink(t.TempDir(), stateLink); err != nil {
		t.Fatal(err)
	}
	c := dataLoadCore(t, home)
	if err := c.load(ModeUser, ""); !errors.Is(err, ErrDataUnavailable) {
		t.Fatalf("first load error = %v, want ErrDataUnavailable", err)
	}
	if err := os.Remove(stateLink); err != nil {
		t.Fatal(err)
	}

	if err := c.load(ModeUser, ""); err != nil {
		t.Fatalf("second load: %v", err)
	}
	if c.audit == nil {
		t.Error("the retried load did not open the audit log")
	}
}

// systemLoadTestCore builds a system-mode core whose fixed paths live under
// root. The returned configure function replaces the system path set.
func systemLoadTestCore(t *testing.T, root string, paths *PathSet) *core {
	t.Helper()
	c := newLoadTestCore(t, t.TempDir(), oneRoute(t, "192.0.2.20"))
	c.skipDataCheck = false
	c.euid = func() int { return 0 }
	c.systemPaths = func() PathSet { return *paths }
	return c
}

// TestLoadCreatesMissingStateDirectory checks that Load creates a missing
// state directory with mode 0700 whatever the umask, for the user and system
// levels.
func TestLoadCreatesMissingStateDirectory(t *testing.T) {
	for _, mask := range []int{0o027, 0o077} {
		t.Run(fmt.Sprintf("user umask %03o", mask), func(t *testing.T) {
			old := syscall.Umask(mask)
			t.Cleanup(func() { syscall.Umask(old) })
			home := t.TempDir()
			dataDir := filepath.Join(home, ".peers")
			if err := os.Mkdir(dataDir, 0o700); err != nil {
				t.Fatal(err)
			}
			c := dataLoadCore(t, home)
			if err := c.load(ModeUser, ""); err != nil {
				t.Fatalf("load() error = %v", err)
			}
			assertDirMode(t, filepath.Join(dataDir, "state"), 0o700)
		})
	}

	t.Run("system", func(t *testing.T) {
		old := syscall.Umask(0o077)
		t.Cleanup(func() { syscall.Umask(old) })
		withDirOwner(t, 0)
		root := t.TempDir()
		dataDir := filepath.Join(root, "var", "lib", "peers")
		paths := PathSet{
			ConfigFile: filepath.Join(root, "etc", "peers", "config.yaml"),
			RelaysFile: filepath.Join(root, "etc", "peers", "relays.yaml"),
			DataDir:    dataDir,
			StateDir:   filepath.Join(dataDir, "state"),
			AuditLog:   filepath.Join(root, "var", "log", "peers", "audit.log"),
		}
		c := systemLoadTestCore(t, root, &paths)
		if err := c.load(ModeSystem, ""); err != nil {
			t.Fatalf("load() error = %v", err)
		}
		assertDirMode(t, paths.StateDir, 0o700)
		assertDirMode(t, paths.DataDir, 0o700)
	})
}

// TestLoadRepairsLooseUserPaths checks that Load tightens a loose user data
// directory, state directory, configuration file and relay entries file, logs
// one mode_repaired line for each, and repairs nothing on a second Load.
func TestLoadRepairsLooseUserPaths(t *testing.T) {
	home := t.TempDir()
	dataDir := filepath.Join(home, ".peers")
	stateDir := filepath.Join(dataDir, "state")
	mkdir(t, dataDir, 0o755)
	mkdir(t, stateDir, 0o755)
	configFile := writeLoadTestConfig(t, home, "broker:\n  alias: loose\n")
	if err := os.Chmod(configFile, 0o644); err != nil {
		t.Fatal(err)
	}
	relaysFile := filepath.Join(dataDir, "relays.yaml")
	if err := os.WriteFile(relaysFile, []byte("relays: {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(relaysFile, 0o644); err != nil {
		t.Fatal(err)
	}

	rec := &recordHandler{}
	c := dataLoadCore(t, home)
	c.logger = slog.New(rec)
	if err := c.load(ModeUser, ""); err != nil {
		t.Fatalf("load() error = %v", err)
	}
	assertDirMode(t, dataDir, 0o700)
	assertDirMode(t, stateDir, 0o700)
	assertFilePerm(t, configFile, 0o600)
	assertFilePerm(t, relaysFile, 0o600)

	repairs := ownedModeRepairedRecords(rec.snapshot())
	if len(repairs) != 4 {
		t.Fatalf("mode_repaired records = %d, want one for each of 4 paths", len(repairs))
	}
	want := map[string][2]string{
		dataDir:    {"0755", "0700"},
		stateDir:   {"0755", "0700"},
		configFile: {"0644", "0600"},
		relaysFile: {"0644", "0600"},
	}
	for _, r := range repairs {
		attrs := ownedRecordAttrs(r)
		w, ok := want[attrs["path"]]
		if !ok {
			t.Errorf("unexpected mode_repaired path %q", attrs["path"])
			continue
		}
		if attrs["old_mode"] != w[0] || attrs["new_mode"] != w[1] {
			t.Errorf("mode_repaired %s = %s -> %s, want %s -> %s", attrs["path"], attrs["old_mode"], attrs["new_mode"], w[0], w[1])
		}
	}

	rec2 := &recordHandler{}
	c2 := dataLoadCore(t, home)
	c2.logger = slog.New(rec2)
	if err := c2.load(ModeUser, ""); err != nil {
		t.Fatalf("second load() error = %v", err)
	}
	if got := len(ownedModeRepairedRecords(rec2.snapshot())); got != 0 {
		t.Fatalf("second load wrote %d mode_repaired records, want none", got)
	}
}

// TestLoadRefusesOwnedDataAndStatePaths checks that a symbolic link, a regular
// file or another account's ownership at the data or state directory fails Load
// as an unavailable data directory wrapping ErrNotOwned and naming the path.
func TestLoadRefusesOwnedDataAndStatePaths(t *testing.T) {
	cases := []struct {
		name  string
		setup func(t *testing.T, home string) (path string)
	}{
		{"data symbolic link", func(t *testing.T, home string) string {
			target := filepath.Join(home, "target")
			mkdir(t, target, 0o700)
			path := filepath.Join(home, ".peers")
			symlink(t, target, path)
			return path
		}},
		{"data regular file", func(t *testing.T, home string) string {
			path := filepath.Join(home, ".peers")
			writeFile(t, path)
			return path
		}},
		{"data another owner", func(t *testing.T, home string) string {
			path := filepath.Join(home, ".peers")
			mkdir(t, path, 0o700)
			old := ownedEUID
			ownedEUID = func() int { return os.Geteuid() + 1 }
			t.Cleanup(func() { ownedEUID = old })
			return path
		}},
		{"state symbolic link", func(t *testing.T, home string) string {
			dataDir := filepath.Join(home, ".peers")
			mkdir(t, dataDir, 0o700)
			target := filepath.Join(home, "target")
			mkdir(t, target, 0o700)
			path := filepath.Join(dataDir, "state")
			symlink(t, target, path)
			return path
		}},
		{"state regular file", func(t *testing.T, home string) string {
			dataDir := filepath.Join(home, ".peers")
			mkdir(t, dataDir, 0o700)
			path := filepath.Join(dataDir, "state")
			writeFile(t, path)
			return path
		}},
		{"state another owner", func(t *testing.T, home string) string {
			dataDir := filepath.Join(home, ".peers")
			mkdir(t, dataDir, 0o700)
			stateDir := filepath.Join(dataDir, "state")
			mkdir(t, stateDir, 0o700)
			old := ownedEUID
			calls := 0
			ownedEUID = func() int {
				calls++
				if calls == 1 {
					return os.Geteuid()
				}
				return os.Geteuid() + 1
			}
			t.Cleanup(func() { ownedEUID = old })
			return stateDir
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			home := t.TempDir()
			wantPath := tc.setup(t, home)
			c := dataLoadCore(t, home)
			err := c.load(ModeUser, "")
			if !errors.Is(err, ErrDataUnavailable) {
				t.Fatalf("load error = %v, want ErrDataUnavailable", err)
			}
			if !errors.Is(err, ErrNotOwned) {
				t.Fatalf("load error = %v, want ErrNotOwned", err)
			}
			if !strings.Contains(err.Error(), wantPath) {
				t.Errorf("load error = %v, want it to name %s", err, wantPath)
			}
		})
	}
}

// TestLoadRefusesOtherOwnersDataDirectoryOnPermissionDenied checks that a
// configuration read refused with EACCES, as when the data directory belongs to
// another account, fails Load as an unavailable data directory wrapping
// ErrNotOwned and naming the directory.
func TestLoadRefusesOtherOwnersDataDirectoryOnPermissionDenied(t *testing.T) {
	home := t.TempDir()
	dataDir := filepath.Join(home, ".peers")
	if err := os.Mkdir(dataDir, 0o700); err != nil {
		t.Fatal(err)
	}
	c := dataLoadCore(t, home)
	c.readFile = func(string) ([]byte, error) { return nil, fs.ErrPermission }
	old := ownedEUID
	ownedEUID = func() int { return os.Geteuid() + 1 }
	t.Cleanup(func() { ownedEUID = old })

	err := c.load(ModeUser, "")
	if !errors.Is(err, ErrDataUnavailable) {
		t.Fatalf("load error = %v, want ErrDataUnavailable", err)
	}
	if !errors.Is(err, ErrNotOwned) {
		t.Fatalf("load error = %v, want ErrNotOwned", err)
	}
	if !strings.Contains(err.Error(), dataDir) {
		t.Errorf("load error = %v, want it to name %s", err, dataDir)
	}
}

// TestLoadStateDirectoryCreationFailureIsDataUnavailable checks that a state
// directory that cannot be created fails Load as an unavailable data directory.
func TestLoadStateDirectoryCreationFailureIsDataUnavailable(t *testing.T) {
	withDirOwner(t, 0)
	root := t.TempDir()
	dataDir := filepath.Join(root, "var", "lib", "peers")
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		t.Fatal(err)
	}
	blocker := filepath.Join(dataDir, "blocker")
	writeFile(t, blocker)
	stateDir := filepath.Join(blocker, "state")
	paths := PathSet{
		ConfigFile: filepath.Join(root, "etc", "peers", "config.yaml"),
		RelaysFile: filepath.Join(root, "etc", "peers", "relays.yaml"),
		DataDir:    dataDir,
		StateDir:   stateDir,
		AuditLog:   filepath.Join(root, "var", "log", "peers", "audit.log"),
	}
	c := systemLoadTestCore(t, root, &paths)
	err := c.load(ModeSystem, "")
	if !errors.Is(err, ErrDataUnavailable) {
		t.Fatalf("load error = %v, want ErrDataUnavailable", err)
	}
	if !strings.Contains(err.Error(), stateDir) {
		t.Errorf("load error = %v, want it to name %s", err, stateDir)
	}
}

// TestLoadSystemLeavesConfigMode checks that a system Load leaves a
// root-owned configuration file with its configured group and mode.
func TestLoadSystemLeavesConfigMode(t *testing.T) {
	withDirOwner(t, 0)
	root := t.TempDir()
	configDir := filepath.Join(root, "etc", "peers")
	if err := os.MkdirAll(configDir, 0o755); err != nil {
		t.Fatal(err)
	}
	configFile := filepath.Join(configDir, "config.yaml")
	if err := os.WriteFile(configFile, []byte("broker:\n  alias: system\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(configFile, 0o660); err != nil {
		t.Fatal(err)
	}
	dataDir := filepath.Join(root, "var", "lib", "peers")
	paths := PathSet{
		ConfigFile: configFile,
		RelaysFile: filepath.Join(configDir, "relays.yaml"),
		DataDir:    dataDir,
		StateDir:   filepath.Join(dataDir, "state"),
		AuditLog:   filepath.Join(root, "var", "log", "peers", "audit.log"),
	}
	rec := &recordHandler{}
	c := systemLoadTestCore(t, root, &paths)
	c.logger = slog.New(rec)
	if err := c.load(ModeSystem, ""); err != nil {
		t.Fatalf("load() error = %v", err)
	}
	assertFilePerm(t, configFile, 0o660)
	for _, r := range ownedModeRepairedRecords(rec.snapshot()) {
		if ownedRecordAttrs(r)["path"] == configFile {
			t.Errorf("system Load repaired %s, want it unchanged", configFile)
		}
	}
}

type gapNoRoutes struct{}

func (gapNoRoutes) DefaultRouteAddresses() ([]netip.Addr, error) { return nil, nil }

func newGapCore(t *testing.T, body, override string) (*core, string, error) {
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
	c.routesSrc = gapNoRoutes{}
	dir := filepath.Join(home, ".peers")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	err := c.load(ModeUser, override)
	if err == nil {
		t.Cleanup(c.close)
	}
	return c, path, err
}

// TestREQBrokerPairing029_StartupRejectsInvalidKey checks that startup rejects
// a static key outside 16 to 128 characters and never names its value.
func TestREQBrokerPairing029_StartupRejectsInvalidKey(t *testing.T) {
	cases := []struct {
		name    string
		key     string
		wantErr bool
	}{
		{"absent", "", false},
		{"15 characters", "0123456789abcde", true},
		{"16 characters", "0123456789abcdef", false},
		{"128 characters", strings.Repeat("a", 128), false},
		{"129 characters", strings.Repeat("a", 129), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body := ""
			if tc.key != "" {
				body = "pairing:\n  static_key: \"" + tc.key + "\"\n"
			}
			_, _, err := newGapCore(t, body, "")
			if tc.wantErr {
				if !errors.Is(err, ErrInvalidValue) {
					t.Fatalf("Load error = %v, want ErrInvalidValue", err)
				}
				if tc.key != "" && strings.Contains(err.Error(), tc.key) {
					t.Errorf("Load error leaks the static key value: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Load error = %v, want nil", err)
			}
		})
	}
}

type hashTestRoutes struct{}

func (hashTestRoutes) DefaultRouteAddresses() ([]netip.Addr, error) {
	return []netip.Addr{netip.MustParseAddr("192.0.2.20")}, nil
}

// TestLoadStoresHashOfTheBytesItParsed checks that load publishes the same
// hash the parsed document carries.
func TestLoadStoresHashOfTheBytesItParsed(t *testing.T) {
	home := t.TempDir()
	body := "broker:\n  alias: hashed\n"
	dir := filepath.Join(home, ".peers")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "config.yaml"), []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}

	c := newCore()
	c.skipDataCheck = true
	c.noBackground = true
	c.checkRuntime = func() (string, error) { return home, nil }
	c.homeDir = func() (string, error) { return home, nil }
	c.hostname = func() (string, error) { return "hostA", nil }
	c.accountName = func() (string, error) { return "tester", nil }
	c.now = func() time.Time { return time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC) }
	c.routesSrc = hashTestRoutes{}
	t.Cleanup(c.close)

	if err := c.load(ModeUser, ""); err != nil {
		t.Fatalf("load() error = %v", err)
	}
	if c.file == nil {
		t.Fatal("load did not retain the parsed document")
	}
	if got, want := c.lastFileHash, sha256.Sum256([]byte(body)); got != want {
		t.Fatalf("lastFileHash = %x, want %x", got, want)
	}
	if c.lastFileHash != c.file.contentHash {
		t.Fatalf("lastFileHash = %x, document hash = %x", c.lastFileHash, c.file.contentHash)
	}
}

// TestLoadReadsRelaysFileOnly checks that the entries come from relays.yaml
// alone: a configuration file without a relays section, and a relays.yaml with
// entries, give those entries and the file's digest; a missing relays.yaml gives
// no entry and the digest of the empty input.
func TestLoadReadsRelaysFileOnly(t *testing.T) {
	t.Run("entries from relays.yaml", func(t *testing.T) {
		c, configPath, relaysPath := newRelaysFileCore(t)
		writeRelaysTestFile(t, configPath, "broker:\n  listen: 127.0.0.1:7777\n")
		writeRelaysTestFile(t, relaysPath, relaysFileHomeBody())
		if err := c.load(ModeUser, ""); err != nil {
			t.Fatalf("load() error = %v", err)
		}
		installCoreForTest(t, c)

		entries := Relays()
		if len(entries) != 1 || entries[0].Name != "home" || entries[0].Address != "relay.example.net:17444" {
			t.Fatalf("Relays() = %+v, want the home entry", entries)
		}
		if got, want := RelaysDigest(), digestString(readRelaysTestFile(t, relaysPath)); got != want {
			t.Errorf("RelaysDigest() = %q, want %q", got, want)
		}
		if got := IgnoredRelaysSection(); got != "" {
			t.Errorf("IgnoredRelaysSection() = %q, want empty", got)
		}
	})

	t.Run("missing relays.yaml", func(t *testing.T) {
		c, configPath, _ := newRelaysFileCore(t)
		writeRelaysTestFile(t, configPath, "broker:\n  listen: 127.0.0.1:7777\n")
		if err := c.load(ModeUser, ""); err != nil {
			t.Fatalf("load() error = %v", err)
		}
		installCoreForTest(t, c)
		if got := Relays(); got != nil {
			t.Errorf("Relays() = %+v, want none", got)
		}
		if got, want := RelaysDigest(), digestString(nil); got != want {
			t.Errorf("RelaysDigest() = %q, want the empty input's digest %q", got, want)
		}
	})
}

// TestIgnoredRelaysSection checks that a relays section in the configuration
// file is ignored: only relays.yaml's entries are used, the section's entries
// are neither used nor validated whatever its shape, the path is reported, one
// Warn line names relays.yaml, neither file is written, and the loaded
// configuration document keeps none of the section's entries or API keys.
func TestIgnoredRelaysSection(t *testing.T) {
	section := "# a comment\nbroker:\n  listen: 127.0.0.1:7777\nrelays:\n  legacy:\n    address: legacy.example.net:17444\n    api_key: " + relayTestSecret + "\n"
	invalid := "broker:\n  listen: 127.0.0.1:7777\nrelays:\n  legacy:\n    address: \"bad!host:17444\"\n    api_key: " + relayTestSecret + "\n"
	scalar := "broker:\n  listen: 127.0.0.1:7777\nrelays: 5\n"
	nullSection := "broker:\n  listen: 127.0.0.1:7777\nrelays:\n"

	cases := []struct {
		name   string
		config string
		relays string
		want   []string
	}{
		{name: "with relays.yaml", config: section, relays: relaysFileHomeBody(), want: []string{"home"}},
		{name: "without relays.yaml", config: section, want: nil},
		{name: "invalid section", config: invalid, want: nil},
		{name: "scalar section", config: scalar, want: nil},
		{name: "null section", config: nullSection, want: nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, configPath, relaysPath := newRelaysFileCore(t)
			rec := &recordHandler{}
			c.logger = slog.New(rec)
			writeRelaysTestFile(t, configPath, tc.config)
			if tc.relays != "" {
				writeRelaysTestFile(t, relaysPath, tc.relays)
			}
			configBefore := readRelaysTestFile(t, configPath)

			if err := c.load(ModeUser, ""); err != nil {
				t.Fatalf("load() error = %v, want the ignored section to start", err)
			}
			installCoreForTest(t, c)
			entries := Relays()
			if len(entries) != len(tc.want) {
				t.Fatalf("Relays() = %+v, want %v", entries, tc.want)
			}
			for i, name := range tc.want {
				if entries[i].Name != name {
					t.Errorf("entry %d = %q, want %q", i, name, entries[i].Name)
				}
			}
			if got := IgnoredRelaysSection(); got != configPath {
				t.Errorf("IgnoredRelaysSection() = %q, want %q", got, configPath)
			}
			if n := countIgnoredWarnings(rec.snapshot(), relaysPath); n != 1 {
				t.Errorf("%d Warn lines naming relays.yaml, want 1", n)
			}
			if got := readRelaysTestFile(t, configPath); !bytes.Equal(got, configBefore) {
				t.Error("Load wrote the configuration file")
			}
			if c.file.relaysParsed || len(c.file.relays) != 0 {
				t.Errorf("the loaded configuration document holds the ignored section's entries: %+v", c.file.relays)
			}
		})
	}
}

// TestInvalidRelaysFileLoad checks that an invalid relays.yaml fails the load
// naming the file and the key.
func TestInvalidRelaysFileLoad(t *testing.T) {
	invalid := "relays:\n  home:\n    address: \"bad!host:17444\"\n    api_key: " + relayTestSecret + "\n"
	c, configPath, relaysPath := newRelaysFileCore(t)
	writeRelaysTestFile(t, configPath, "broker:\n  listen: 127.0.0.1:7777\n")
	writeRelaysTestFile(t, relaysPath, invalid)
	err := c.load(ModeUser, "")
	if !errors.Is(err, ErrInvalidValue) {
		t.Fatalf("load() error = %v, want ErrInvalidValue", err)
	}
	for _, want := range []string{relaysPath, "relays.home.address"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error does not name %q: %v", want, err)
		}
	}
}
