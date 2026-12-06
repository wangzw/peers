package relaytest

import "testing"

// TestNew checks that New returns a relay whose Close is idempotent.
func TestNew(t *testing.T) {
	r := New(t, Options{})
	if r == nil {
		t.Fatal("New returned nil")
	}
	r.Close()
	r.Close()
}
