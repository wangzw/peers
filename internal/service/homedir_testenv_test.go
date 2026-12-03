//go:build peers_testenv

package service

import (
	"errors"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/config"
)

// TestDefaultOptionsHomeFromTheAccountDatabase checks that DefaultOptions and
// the user-level PostUpdateOptions take the home directory from the account
// database even when HOME names another directory.
func TestDefaultOptionsHomeFromTheAccountDatabase(t *testing.T) {
	accountHome := t.TempDir()
	t.Setenv("HOME", t.TempDir())
	t.Cleanup(config.SetHomeDirSourceForTest(func() (string, error) { return accountHome, nil }))

	opts, err := DefaultOptions(LevelUser)
	if err != nil {
		t.Fatalf("DefaultOptions(LevelUser): %v", err)
	}
	if opts.Home != accountHome {
		t.Errorf("DefaultOptions(LevelUser).Home = %q, want the account database home %q", opts.Home, accountHome)
	}

	post, err := PostUpdateOptions(false)
	if err != nil {
		t.Fatalf("PostUpdateOptions(false): %v", err)
	}
	if post.Home != accountHome {
		t.Errorf("PostUpdateOptions(false).Home = %q, want the account database home %q", post.Home, accountHome)
	}
}

// TestDefaultOptionsHomeDirFailure checks that a home directory that cannot be
// located is reported with the existing wording, and that the system level still
// needs none.
func TestDefaultOptionsHomeDirFailure(t *testing.T) {
	t.Cleanup(config.SetHomeDirSourceForTest(func() (string, error) {
		return "", errors.New("no home directory")
	}))

	if _, err := DefaultOptions(LevelUser); err == nil || !strings.Contains(err.Error(), "cannot locate the home directory") {
		t.Fatalf("DefaultOptions(LevelUser) error = %v, want the home directory failure", err)
	}
	if _, err := PostUpdateOptions(false); err == nil || !strings.Contains(err.Error(), "cannot locate the home directory") {
		t.Fatalf("PostUpdateOptions(false) error = %v, want the home directory failure", err)
	}

	opts, err := PostUpdateOptions(true)
	if err != nil {
		t.Fatalf("PostUpdateOptions(true): %v", err)
	}
	if opts.Home != "" {
		t.Errorf("PostUpdateOptions(true).Home = %q, want empty", opts.Home)
	}
}
