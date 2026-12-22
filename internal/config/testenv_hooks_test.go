//go:build peers_testenv

package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestTestRuntimeRoot checks that the test runtime root places root under
// "root" and other accounts under their euid.
func TestTestRuntimeRoot(t *testing.T) {
	if got, want := testRuntimeRoot("/r", 1000), "/r/1000"; got != want {
		t.Errorf("testRuntimeRoot(%q, 1000) = %q, want %q", "/r", got, want)
	}
	if got, want := testRuntimeRoot("/r", 0), "/r/root"; got != want {
		t.Errorf("testRuntimeRoot(%q, 0) = %q, want %q", "/r", got, want)
	}
}

// TestTestLogSizeScale checks that PEERS_TEST_LOG_SIZE_KIB=1 reads the audit
// size unit as KiB and any other value leaves it at MiB.
func TestTestLogSizeScale(t *testing.T) {
	old := auditSizeUnit
	t.Cleanup(func() { auditSizeUnit = old })

	for _, tc := range []struct {
		value string
		want  int64
	}{
		{"", 1 << 20},
		{"1", 1 << 10},
		{"0", 1 << 20},
		{"2", 1 << 20},
	} {
		t.Run("value "+tc.value, func(t *testing.T) {
			auditSizeUnit = 1 << 20
			t.Setenv("PEERS_TEST_LOG_SIZE_KIB", tc.value)
			applyTestLogSize()
			if auditSizeUnit != tc.want {
				t.Errorf("auditSizeUnit with PEERS_TEST_LOG_SIZE_KIB=%q = %d, want %d", tc.value, auditSizeUnit, tc.want)
			}
		})
	}
}

// TestTestLogSizeScaleRotatesAtTheKiBLimit checks that the scale reaches the
// writer: with the variable the file rotates at the KiB limit, and without it
// the same records do not reach the MiB limit.
func TestTestLogSizeScaleRotatesAtTheKiBLimit(t *testing.T) {
	old := auditSizeUnit
	t.Cleanup(func() { auditSizeUnit = old })

	rotates := func(t *testing.T, value string) bool {
		t.Helper()
		auditSizeUnit = 1 << 20
		t.Setenv("PEERS_TEST_LOG_SIZE_KIB", value)
		applyTestLogSize()
		base := auditTestClock(t)
		path := filepath.Join(t.TempDir(), "audit.log")
		log := openFixedClockAudit(t, path, base)
		log.limits = func() auditLimits { return auditLimits{maxBytes: auditSizeUnit, keep: 2} }
		for i := 0; i < 60; i++ {
			if err := log.append(Event{
				Time:   base.Add(time.Duration(i) * time.Second),
				Event:  EventLinkUp,
				Detail: rotationDetail(i),
			}); err != nil {
				t.Fatalf("append %d: %v", i, err)
			}
		}
		_, err := os.Stat(filepath.Join(filepath.Dir(path), "audit.log.1"))
		return err == nil
	}

	if !rotates(t, "1") {
		t.Error("with PEERS_TEST_LOG_SIZE_KIB=1 the writer did not rotate at the 1 KiB limit")
	}
	if rotates(t, "") {
		t.Error("without PEERS_TEST_LOG_SIZE_KIB the writer rotated before the 1 MiB limit")
	}
}

// TestTestSystemRootRedirectsSystemPaths checks that PEERS_TEST_SYSTEM_ROOT
// places the system level's configuration file, relay entries file, data
// directory and audit log under the named root, keeping their relative layout,
// and that a root without a configuration file yields no system configuration.
func TestTestSystemRootRedirectsSystemPaths(t *testing.T) {
	root := t.TempDir()
	configFile := filepath.Join(root, "etc", "peers", "config.yaml")
	if err := os.MkdirAll(filepath.Dir(configFile), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(configFile, []byte("broker:\n  alias: test-system\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PEERS_TEST_SYSTEM_ROOT", root)

	c := newLoadTestCore(t, t.TempDir(), nil)
	c.mode = ModeSystem
	paths, err := c.resolvePaths()
	if err != nil {
		t.Fatalf("resolvePaths: %v", err)
	}
	for name, tc := range map[string]struct{ got, want string }{
		"ConfigFile": {paths.ConfigFile, filepath.Join(root, "etc", "peers", "config.yaml")},
		"RelaysFile": {paths.RelaysFile, filepath.Join(root, "etc", "peers", "relays.yaml")},
		"DataDir":    {paths.DataDir, filepath.Join(root, "var", "lib", "peers")},
		"StateDir":   {paths.StateDir, filepath.Join(root, "var", "lib", "peers", "state")},
		"AuditLog":   {paths.AuditLog, filepath.Join(root, "var", "log", "peers", "audit.log")},
	} {
		if tc.got != tc.want {
			t.Fatalf("%s = %q, want %q; PEERS_TEST_SYSTEM_ROOT is not in effect", name, tc.got, tc.want)
		}
	}

	system, _, err := BrokerDataDirs()
	if err != nil {
		t.Fatalf("BrokerDataDirs: %v", err)
	}
	if want := filepath.Join(root, "var", "lib", "peers"); system != want {
		t.Errorf("BrokerDataDirs() system = %q, want %q", system, want)
	}
	files, err := RelayFilesFor(ModeSystem)
	if err != nil {
		t.Fatalf("RelayFilesFor(ModeSystem): %v", err)
	}
	wantFiles := RelayFiles{
		ConfigFile: filepath.Join(root, "etc", "peers", "config.yaml"),
		RelaysFile: filepath.Join(root, "etc", "peers", "relays.yaml"),
	}
	if files != wantFiles {
		t.Errorf("RelayFilesFor(ModeSystem) = %+v, want %+v", files, wantFiles)
	}

	if err := c.load(ModeSystem, ""); err != nil {
		t.Fatalf("load: %v", err)
	}
	if got := c.values["broker.alias"].String; got != "test-system" {
		t.Errorf("broker.alias = %q, want the alias from the root's system configuration", got)
	}

	empty := t.TempDir()
	t.Setenv("PEERS_TEST_SYSTEM_ROOT", empty)
	emptyCore := newLoadTestCore(t, t.TempDir(), nil)
	emptyCore.mode = ModeSystem
	emptyPaths, err := emptyCore.resolvePaths()
	if err != nil {
		t.Fatalf("resolvePaths under an empty root: %v", err)
	}
	if want := filepath.Join(empty, "etc", "peers", "config.yaml"); emptyPaths.ConfigFile != want {
		t.Fatalf("ConfigFile under an empty root = %q, want %q", emptyPaths.ConfigFile, want)
	}
	if err := emptyCore.load(ModeSystem, ""); err != nil {
		t.Fatalf("load under an empty root: %v", err)
	}
	if got := emptyCore.values["broker.alias"].String; got != "hostA" {
		t.Errorf("broker.alias = %q, want the default hostA; an empty root holds no system configuration", got)
	}
}

// TestTestSystemRootMustBeAbsolute checks that a relative PEERS_TEST_SYSTEM_ROOT
// is refused.
func TestTestSystemRootMustBeAbsolute(t *testing.T) {
	t.Setenv("PEERS_TEST_SYSTEM_ROOT", "relative/root")
	defer func() {
		if recover() == nil {
			t.Error("a relative PEERS_TEST_SYSTEM_ROOT was accepted")
		}
	}()
	c := newLoadTestCore(t, t.TempDir(), nil)
	c.mode = ModeSystem
	_, _ = c.resolvePaths()
}

// TestTestEnvHooksInstalled checks that the environment hooks redirect the
// runtime directory and home directory when the selectors are set.
func TestTestEnvHooksInstalled(t *testing.T) {
	root := os.Getenv("PEERS_TEST_RUNTIME_ROOT")
	home := os.Getenv("PEERS_TEST_HOME")
	if root == "" || home == "" {
		t.Skip("PEERS_TEST_RUNTIME_ROOT and PEERS_TEST_HOME are not set")
	}
	if got, want := runtimeDirPath(1000), filepath.Join(root, "1000"); got != want {
		t.Errorf("runtimeDirPath(1000) = %q, want %q", got, want)
	}
	got, err := homeDirSource()
	if err != nil {
		t.Fatalf("homeDirSource() error = %v", err)
	}
	if got != home {
		t.Errorf("homeDirSource() = %q, want %q", got, home)
	}
}

// TestTestAcceptFromMinPrefix checks that PEERS_TEST_ACCEPT_FROM_MIN_PREFIX, a
// number from 1 to 11, lowers the shortest fingerprint prefix files.accept_from
// accepts and that any other value leaves 12.
func TestTestAcceptFromMinPrefix(t *testing.T) {
	old := acceptFromMinPrefix
	t.Cleanup(func() { acceptFromMinPrefix = old })

	for _, tc := range []struct {
		value string
		want  int
	}{
		{"", 12},
		{"1", 1},
		{"2", 2},
		{"11", 11},
		{"0", 12},
		{"12", 12},
		{"-1", 12},
		{"x", 12},
	} {
		t.Run("value "+tc.value, func(t *testing.T) {
			acceptFromMinPrefix = 12
			t.Setenv("PEERS_TEST_ACCEPT_FROM_MIN_PREFIX", tc.value)
			applyTestAcceptFromMinPrefix()
			if acceptFromMinPrefix != tc.want {
				t.Errorf("acceptFromMinPrefix with PEERS_TEST_ACCEPT_FROM_MIN_PREFIX=%q = %d, want %d", tc.value, acceptFromMinPrefix, tc.want)
			}
		})
	}

	t.Setenv("PEERS_TEST_ACCEPT_FROM_MIN_PREFIX", "2")
	applyTestAcceptFromMinPrefix()
	if err := checkAcceptFromEntry("*@ab"); err != nil {
		t.Errorf("a 2-digit prefix was refused with the variable at 2: %v", err)
	}

	t.Setenv("PEERS_TEST_ACCEPT_FROM_MIN_PREFIX", "")
	applyTestAcceptFromMinPrefix()
	if err := checkAcceptFromEntry("*@ab"); err == nil {
		t.Error("a 2-digit prefix passed the form check without the variable")
	}
}
