package config

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/accountdb"
)

// TestNewCoreUsesHomeDirSource checks that newCore reads the home directory
// through the homeDirSource seam.
func TestNewCoreUsesHomeDirSource(t *testing.T) {
	old := homeDirSource
	t.Cleanup(func() { homeDirSource = old })

	homeDirSource = func() (string, error) { return "/seam/home", nil }

	got, err := newCore().homeDir()
	if err != nil {
		t.Fatalf("homeDir() error = %v, want nil", err)
	}
	if got != "/seam/home" {
		t.Fatalf("homeDir() = %q, want %q", got, "/seam/home")
	}
}

// TestHomeDirSourceDefaultsToAccountHomeDir checks that the homeDirSource seam
// defaults to accountHomeDir.
func TestHomeDirSourceDefaultsToAccountHomeDir(t *testing.T) {
	gotSource, errSource := homeDirSource()
	gotAccount, errAccount := accountHomeDir()
	if gotSource != gotAccount {
		t.Fatalf("homeDirSource() = %q, accountHomeDir() = %q", gotSource, gotAccount)
	}
	if (errSource == nil) != (errAccount == nil) {
		t.Fatalf("homeDirSource() error = %v, accountHomeDir() error = %v", errSource, errAccount)
	}
}

// TestHomeDirUsesTheAccountDatabase checks that HomeDir returns the account
// database's home even when HOME names another directory.
func TestHomeDirUsesTheAccountDatabase(t *testing.T) {
	accountHome := t.TempDir()
	t.Setenv("HOME", t.TempDir())
	old := lookupAccount
	lookupAccount = func(uint32) (accountdb.User, error) {
		return accountdb.User{Home: accountHome}, nil
	}
	t.Cleanup(func() { lookupAccount = old })

	got, err := HomeDir()
	if err != nil {
		t.Fatalf("HomeDir() error = %v", err)
	}
	if got != accountHome {
		t.Fatalf("HomeDir() = %q, want the account database home %q", got, accountHome)
	}
}

// TestHomeDirFallsBackToHome checks that HomeDir returns HOME when the account
// database has no entry.
func TestHomeDirFallsBackToHome(t *testing.T) {
	envHome := t.TempDir()
	t.Setenv("HOME", envHome)
	old := lookupAccount
	lookupAccount = func(uint32) (accountdb.User, error) {
		return accountdb.User{}, errors.New("no account database entry")
	}
	t.Cleanup(func() { lookupAccount = old })

	got, err := HomeDir()
	if err != nil {
		t.Fatalf("HomeDir() error = %v", err)
	}
	if got != envHome {
		t.Fatalf("HomeDir() = %q, want the HOME fallback %q", got, envHome)
	}
}

// TestAccountHomeDirFallsBackToUserHomeDir checks that an account database
// lookup failure falls back to HOME.
func TestAccountHomeDirFallsBackToUserHomeDir(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	covSwapLookupAccount(t, func(uint32) (accountdb.User, error) {
		return accountdb.User{}, errors.New("no account database entry")
	})

	got, err := accountHomeDir()
	if err != nil {
		t.Fatalf("accountHomeDir() error = %v, want nil", err)
	}
	if got != home {
		t.Fatalf("accountHomeDir() = %q, want the HOME fallback %q", got, home)
	}
}

// TestRunningAccountNameReturnsLookedUpName checks that the running account
// name comes from the account database entry for the effective uid.
func TestRunningAccountNameReturnsLookedUpName(t *testing.T) {
	want := uint32(os.Geteuid())
	covSwapLookupAccount(t, func(uid uint32) (accountdb.User, error) {
		if uid != want {
			t.Errorf("lookupAccount uid = %d, want the effective uid %d", uid, want)
		}
		return accountdb.User{Name: "alice", UID: uid}, nil
	})

	got, err := runningAccountName()
	if err != nil {
		t.Fatalf("runningAccountName() error = %v, want nil", err)
	}
	if got != "alice" {
		t.Fatalf("runningAccountName() = %q, want alice", got)
	}
}

// TestRunningAccountNameReturnsLookupError checks that a failed account
// database lookup is returned as the error and yields no name.
func TestRunningAccountNameReturnsLookupError(t *testing.T) {
	injected := errors.New("account database unavailable")
	covSwapLookupAccount(t, func(uint32) (accountdb.User, error) {
		return accountdb.User{}, injected
	})

	got, err := runningAccountName()
	if !errors.Is(err, injected) {
		t.Fatalf("runningAccountName() error = %v, want %v", err, injected)
	}
	if got != "" {
		t.Fatalf("runningAccountName() = %q after a lookup failure, want empty", got)
	}
}

// covSwapLookupAccount replaces the account-database seam for one test.
func covSwapLookupAccount(t *testing.T, fn func(uint32) (accountdb.User, error)) {
	t.Helper()
	old := lookupAccount
	lookupAccount = fn
	t.Cleanup(func() { lookupAccount = old })
}

// TestAuditLimitValuesApplyTheSizeUnit checks that the rotation size is the
// key value times the size unit.
func TestAuditLimitValuesApplyTheSizeUnit(t *testing.T) {
	scaleAuditSizeToKiB(t)
	c := newCore()
	c.auditMaxMiB.Store(1)
	c.auditKeep.Store(3)

	if got, want := c.auditLimitValues(), (auditLimits{maxBytes: 1 << 10, keep: 3}); got != want {
		t.Errorf("auditLimitValues() = %+v, want %+v", got, want)
	}
}

// writeAuditRecords appends n records through the core's audit path.
func writeAuditRecords(c *core, base time.Time, from, n int) {
	for i := 0; i < n; i++ {
		c.auditAppend(Event{
			Time:   base.Add(time.Duration(from+i) * time.Second),
			Event:  EventLinkUp,
			Detail: rotationDetail(from + i),
		})
	}
}

// TestAuditLimitKeysApplyAtTheNextWrite checks that a limit key changed
// through Set or adopted from the file applies to the next write, without a
// restart.
func TestAuditLimitKeysApplyAtTheNextWrite(t *testing.T) {
	scaleAuditSizeToKiB(t)
	base := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	const config = "log:\n  audit_max_mib: 4\n  audit_keep: 1\n"

	newCore := func(t *testing.T) (*core, string) {
		t.Helper()
		home := t.TempDir()
		writeLoadTestConfig(t, home, config)
		c := newLoadTestCore(t, home, oneRoute(t, "192.0.2.20"))
		if err := c.load(ModeUser, ""); err != nil {
			t.Fatalf("load() error = %v", err)
		}
		return c, filepath.Dir(c.paths.AuditLog)
	}

	t.Run("set", func(t *testing.T) {
		c, dir := newCore(t)
		writeAuditRecords(c, base, 0, 300)
		if _, err := os.Stat(filepath.Join(dir, "audit.log.1")); err != nil {
			t.Fatalf("the loaded keys did not rotate: %v", err)
		}
		if _, err := os.Stat(filepath.Join(dir, "audit.log.2")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("keep 1 left audit.log.2")
		}

		c.mu.Lock()
		_, err := c.setLocked(Actor{}, "log.audit_keep", intValue(3))
		c.mu.Unlock()
		if err != nil {
			t.Fatalf("setLocked(log.audit_keep) error = %v", err)
		}

		writeAuditRecords(c, base, 300, 600)
		if _, err := os.Stat(filepath.Join(dir, "audit.log.3")); err != nil {
			t.Errorf("the keep change made through Set did not apply at the next write: %v", err)
		}
	})

	t.Run("reload", func(t *testing.T) {
		c, dir := newCore(t)
		writeAuditRecords(c, base, 0, 300)
		if _, err := os.Stat(filepath.Join(dir, "audit.log.1")); err != nil {
			t.Fatalf("the loaded keys did not rotate: %v", err)
		}

		writeLoadTestConfig(t, filepath.Dir(filepath.Dir(filepath.Dir(c.paths.AuditLog))), "log:\n  audit_max_mib: 4\n  audit_keep: 3\n")
		c.reloadFromDisk()

		writeAuditRecords(c, base, 300, 600)
		if _, err := os.Stat(filepath.Join(dir, "audit.log.3")); err != nil {
			t.Errorf("the keep change adopted from the file did not apply at the next write: %v", err)
		}
	})
}

// TestAuditLimitKeyChangeWhileWriting checks that changing a limit key while
// the audit log is written deadlocks nothing; the writer reads the values
// without core.mu.
func TestAuditLimitKeyChangeWhileWriting(t *testing.T) {
	scaleAuditSizeToKiB(t)
	home := t.TempDir()
	c := newLoadTestCore(t, home, oneRoute(t, "192.0.2.20"))
	if err := c.load(ModeUser, ""); err != nil {
		t.Fatalf("load() error = %v", err)
	}
	c.mu.Lock()
	_, err := c.setLocked(Actor{}, "log.audit_max_mib", intValue(1))
	c.mu.Unlock()
	if err != nil {
		t.Fatalf("setLocked(log.audit_max_mib) error = %v", err)
	}

	base := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		writeAuditRecords(c, base, 0, 400)
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			c.mu.Lock()
			_, err := c.setLocked(Actor{Agent: "test"}, "log.audit_keep", intValue(int64(1+i%3)))
			c.mu.Unlock()
			if err != nil {
				t.Errorf("setLocked(log.audit_keep) error = %v", err)
				return
			}
		}
	}()
	wg.Wait()
}
