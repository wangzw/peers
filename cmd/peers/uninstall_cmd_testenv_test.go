//go:build peers_testenv

package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/service"
)

// TestUninstallPurgesTheAccountDatabaseHome checks that peers uninstall
// --purge --yes at the user level removes the data directory under the account
// database's home and leaves the one under HOME untouched when the two differ.
func TestUninstallPurgesTheAccountDatabaseHome(t *testing.T) {
	accountHome := t.TempDir()
	envHome := t.TempDir()
	t.Setenv("HOME", envHome)
	t.Cleanup(config.SetHomeDirSourceForTest(func() (string, error) { return accountHome, nil }))

	accountData := filepath.Join(accountHome, ".peers")
	envData := filepath.Join(envHome, ".peers")
	for _, dir := range []string{accountData, envData} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}

	withUninstallSeams(t, uninstallSeams{
		installed: func(opts service.Options) (bool, error) {
			return opts.Level == service.LevelUser, nil
		},
		serviceBinary: func(service.Options) (string, bool, error) { return "", false, nil },
		uninstallSvc:  func(service.Options) (service.Result, error) { return service.Result{}, nil },
		removeRuntime: func(service.Options) ([]string, error) { return nil, nil },
		// The test asserts the real purge on the temporary directories it sets
		// up, so the production function is named rather than left to fall
		// through to a default.
		purgeData:     service.PurgeData,
		otherAccounts: func(service.Options) ([]string, error) { return nil, nil },
		removeMCP:     func(string, []string) (string, error) { return "removed", nil },
		mcpLookup:     func(string) mcpRegistration { return mcpRegistration{} },
		executable:    func() (string, error) { return "/usr/local/bin/peers", nil },
		evalSymlinks:  func(path string) (string, error) { return path, nil },
		getenv:        func(string) string { return "" },
		fileOwner:     func(string) (uint32, error) { return uint32(os.Geteuid()), nil },
		systemInstalled: func(service.Options) bool {
			return false
		},
	})

	a, stdout, stderr, _ := newDispatchApp("dev")
	a.deps.euid = func() int { return 1000 }
	if got := a.runClient(context.Background(), []string{"uninstall", "--purge", "--yes"}); got != exitOK {
		t.Fatalf("run(uninstall --purge --yes) = %d, want %d\nstdout: %s\nstderr: %s", got, exitOK, stdout, stderr)
	}
	if _, err := os.Stat(accountData); !os.IsNotExist(err) {
		t.Errorf("the account database's data directory %s was not removed: %v", accountData, err)
	}
	if _, err := os.Stat(envData); err != nil {
		t.Errorf("the data directory under HOME %s was removed: %v", envData, err)
	}
}
