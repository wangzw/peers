package foo

import "testing"

func TestMain(m *testing.M) {
	m.Run()
}

func TestGood(t *testing.T) {}

// TestBroken calls an undefined symbol, so the package does not type-check. The
// test name must still be readable from the declaration without compiling.
func TestBroken(t *testing.T) {
	undefinedSymbol()
}
