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
