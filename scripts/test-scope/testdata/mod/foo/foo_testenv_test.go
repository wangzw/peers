//go:build peers_testenv

package foo

import "testing"

// TestTaggedHook is declared only under peers_testenv, so the reader must
// assign it to the testenv round rather than the unit round.
func TestTaggedHook(t *testing.T) {}
