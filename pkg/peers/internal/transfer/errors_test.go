package transfer

import "testing"

// TestErrorReturnsText checks that the engine error renders its Text.
func TestErrorReturnsText(t *testing.T) {
	e := &Error{Code: "not_found", Text: "no transfer 123"}
	if got := e.Error(); got != e.Text {
		t.Fatalf("Error() = %q, want %q", got, e.Text)
	}
}
