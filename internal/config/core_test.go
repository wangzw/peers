package config

import (
	"errors"
	"os"
	"testing"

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
