package config

import (
	"errors"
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
