package relay

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relayusers"
)

// usersFileWith writes a users and keys file with alice and bob and returns its
// path.
func usersFileWith(t *testing.T, dir string, includeBob bool) string {
	t.Helper()
	body := fmt.Sprintf(`users:
  alice:
    keys:
      - id: %s
        hash: "%s"
`, aliceKeyID, relayusers.HashKey(aliceKey))
	if includeBob {
		body += fmt.Sprintf(`  bob:
    keys:
      - id: %s
        hash: "%s"
`, bobKeyID, relayusers.HashKey(bobKey))
	}
	return writeRelayFile(t, dir, "relay-users.yaml", body)
}

// TestUsersWatchAdoptsChange checks that a users file edit is adopted and the
// new key authenticates.
func TestUsersWatchAdoptsChange(t *testing.T) {
	dir := t.TempDir()
	usersPath := usersFileWith(t, dir, false)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)
	run := startTestRun(t, Options{Paths: paths})
	client := newV2Client(t, run.addr, "off")

	initial := readStatus(t, paths.StatusFile).UsersDigest
	if err := os.WriteFile(usersPath, []byte(fmt.Sprintf(`users:
  alice:
    keys:
      - id: %s
        hash: "%s"
  bob:
    keys:
      - id: %s
        hash: "%s"
`, aliceKeyID, relayusers.HashKey(aliceKey), bobKeyID, relayusers.HashKey(bobKey))), 0o600); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, "the relay to adopt the added user", func() bool {
		status, _ := client.me(bobKey)
		return status == 200
	})
	waitFor(t, 6*time.Second, "the new digest in the status record", func() bool {
		return readStatusNoFail(paths.StatusFile).UsersDigest != initial
	})
	run.stop(t)
}

// TestUsersWatchRejectsInvalidFile checks that an invalid edit sets users_error
// and keeps the adopted content, and that restoring the file clears it.
func TestUsersWatchRejectsInvalidFile(t *testing.T) {
	dir := t.TempDir()
	usersPath := usersFileWith(t, dir, false)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)
	run := startTestRun(t, Options{Paths: paths})
	client := newV2Client(t, run.addr, "off")

	initial := readStatus(t, paths.StatusFile).UsersDigest
	if err := os.WriteFile(usersPath, []byte("users: hello\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, "users_error", func() bool {
		return readStatusNoFail(paths.StatusFile).UsersError != ""
	})
	if got := readStatus(t, paths.StatusFile).UsersDigest; got != initial {
		t.Errorf("users_digest after an invalid file = %q, want the previous %q", got, initial)
	}
	if status, _ := client.me(aliceKey); status != 200 {
		t.Errorf("GET /v2/me = %d, want 200 while the previous file stays adopted", status)
	}

	if err := os.WriteFile(usersPath, []byte(fmt.Sprintf(`users:
  alice:
    keys:
      - id: %s
        hash: "%s"
`, aliceKeyID, relayusers.HashKey(aliceKey))), 0o600); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, "users_error to clear", func() bool {
		return readStatusNoFail(paths.StatusFile).UsersError == ""
	})
	run.stop(t)
}

// TestUsersWatchRejectsModeChange checks that a users file whose mode the full
// rule refuses is not adopted and sets users_error and users_not_adopted.
func TestUsersWatchRejectsModeChange(t *testing.T) {
	dir := t.TempDir()
	usersPath := usersFileWith(t, dir, false)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)
	run := startTestRun(t, Options{Paths: paths})

	initial := readStatus(t, paths.StatusFile).UsersDigest
	if err := os.Chmod(usersPath, 0o664); err != nil {
		t.Fatal(err)
	}
	// Touch the file so the watch reports it.
	if err := os.WriteFile(usersPath, []byte(fmt.Sprintf(`users:
  alice:
    keys:
      - id: %s
        hash: "%s"
`, aliceKeyID, relayusers.HashKey(aliceKey))), 0o664); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, "users_error from the mode change", func() bool {
		return readStatusNoFail(paths.StatusFile).UsersError != ""
	})
	st := readStatus(t, paths.StatusFile)
	if st.UsersDigest != initial {
		t.Errorf("users_digest = %q, want the previous %q", st.UsersDigest, initial)
	}
	if !hasWarning(st.Warnings, "users_not_adopted") {
		t.Errorf("warnings = %v, want users_not_adopted", st.Warnings)
	}
	run.stop(t)
}
