package config

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// TestChatDirReturnsTheAccountsChatDirectory checks that ChatDir joins the home
// directory given through the seam with .peers/chat.
func TestChatDirReturnsTheAccountsChatDirectory(t *testing.T) {
	old := homeDirSource
	t.Cleanup(func() { homeDirSource = old })
	homeDirSource = func() (string, error) { return "/seam/home", nil }

	got, err := ChatDir()
	if err != nil {
		t.Fatalf("ChatDir() error = %v, want nil", err)
	}
	want := filepath.Join("/seam/home", ".peers", "chat")
	if got != want {
		t.Fatalf("ChatDir() = %q, want %q", got, want)
	}
}

// TestChatDirReportsHomeDirectoryFailures checks that ChatDir reports the user
// form's two home-directory failure texts.
func TestChatDirReportsHomeDirectoryFailures(t *testing.T) {
	old := homeDirSource
	t.Cleanup(func() { homeDirSource = old })

	boom := errors.New("no account entry")
	homeDirSource = func() (string, error) { return "", boom }
	_, err := ChatDir()
	if err == nil || err.Error() != "cannot determine the home directory: no account entry" {
		t.Fatalf("ChatDir() error = %v, want the home-lookup failure", err)
	}
	if !errors.Is(err, boom) {
		t.Fatalf("ChatDir() error = %v, want it to wrap the seam error", err)
	}

	homeDirSource = func() (string, error) { return "", nil }
	_, err = ChatDir()
	if err == nil || err.Error() != "the account has no home directory" {
		t.Fatalf("ChatDir() error = %v, want the empty-home failure", err)
	}
}

// chatDirTestHome points the home and runtime seams at a temporary tree and
// returns the home directory.
func chatDirTestHome(t *testing.T) string {
	t.Helper()
	base := t.TempDir()
	home := filepath.Join(base, "home")
	if err := os.MkdirAll(home, 0o700); err != nil {
		t.Fatal(err)
	}
	oldRoot := runtimeRoot
	oldHome := homeDirSource
	runtimeRoot = func(int) string { return filepath.Join(base, "runtime") }
	homeDirSource = func() (string, error) { return home, nil }
	t.Cleanup(func() {
		runtimeRoot = oldRoot
		homeDirSource = oldHome
	})
	return home
}

// TestChatDirIsIndependentOfLoad checks that ChatDir returns the same directory
// before Load and after a user-mode Load.
func TestChatDirIsIndependentOfLoad(t *testing.T) {
	installCoreForTest(t, nil)
	t.Cleanup(Close)
	if err := takeAccountInitErr(); err != nil {
		t.Fatalf("a previous test left an account-init error: %v", err)
	}
	home := chatDirTestHome(t)
	want := filepath.Join(home, ".peers", "chat")

	if got, err := ChatDir(); err != nil || got != want {
		t.Fatalf("ChatDir() before Load = %q, %v, want %q, nil", got, err, want)
	}
	if err := Load(ModeUser, ""); err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if got, err := ChatDir(); err != nil || got != want {
		t.Fatalf("ChatDir() after Load = %q, %v, want %q, nil", got, err, want)
	}
}

// TestChatDirReadsTheHomeSourceNotTheLoadedCore checks that ChatDir follows the
// home seam rather than the home the loaded core captured.
func TestChatDirReadsTheHomeSourceNotTheLoadedCore(t *testing.T) {
	installCoreForTest(t, nil)
	t.Cleanup(Close)
	if err := takeAccountInitErr(); err != nil {
		t.Fatalf("a previous test left an account-init error: %v", err)
	}
	chatDirTestHome(t)
	if err := Load(ModeUser, ""); err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	other := t.TempDir()
	homeDirSource = func() (string, error) { return other, nil }
	got, err := ChatDir()
	if err != nil {
		t.Fatalf("ChatDir() error = %v", err)
	}
	want := filepath.Join(other, ".peers", "chat")
	if got != want {
		t.Fatalf("ChatDir() = %q, want %q from the home source", got, want)
	}
}
