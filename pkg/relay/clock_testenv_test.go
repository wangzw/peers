//go:build peers_testenv

package relay

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestClockOffsetFile checks that a peers_testenv build reads the clock offset
// file on every Now, follows a change to its content, and treats a missing,
// unreadable or invalid file as no offset.
func TestClockOffsetFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "offset")
	t.Setenv(relayClockOffsetEnv, path)
	c := defaultClock()

	before := time.Now()
	if got := c.Now(); got.Before(before.Add(-time.Second)) || got.After(before.Add(time.Second)) {
		t.Fatalf("missing file offset moved Now to %v, want about %v", got, before)
	}

	if err := os.WriteFile(path, []byte("2h30m"), 0o600); err != nil {
		t.Fatal(err)
	}
	before = time.Now()
	got := c.Now()
	want := before.Add(2*time.Hour + 30*time.Minute)
	if got.Before(want.Add(-2*time.Second)) || got.After(want.Add(2*time.Second)) {
		t.Fatalf("Now with 2h30m offset = %v, want about %v", got, want)
	}

	// A changed file is read again on the next Now.
	if err := os.WriteFile(path, []byte("24h\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	before = time.Now()
	got = c.Now()
	want = before.Add(24 * time.Hour)
	if got.Before(want.Add(-2*time.Second)) || got.After(want.Add(2*time.Second)) {
		t.Fatalf("Now after changing the offset to 24h = %v, want about %v", got, want)
	}

	// Invalid content adds no offset.
	if err := os.WriteFile(path, []byte("tomorrow"), 0o600); err != nil {
		t.Fatal(err)
	}
	before = time.Now()
	if got := c.Now(); got.Before(before.Add(-time.Second)) || got.After(before.Add(time.Second)) {
		t.Fatalf("Now with invalid content = %v, want about %v", got, before)
	}

	// An unset variable returns the system clock unchanged.
	t.Setenv(relayClockOffsetEnv, "")
	before = time.Now()
	if got := defaultClock().Now(); got.Before(before.Add(-time.Second)) || got.After(before.Add(time.Second)) {
		t.Fatalf("unset variable moved Now to %v, want about %v", got, before)
	}
}
