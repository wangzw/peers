package service

import (
	"strings"
	"testing"
)

// TestDegradedErrorIncludesReason checks that DegradedError.Error names the
// level and reason.
func TestDegradedErrorIncludesReason(t *testing.T) {
	err := (&DegradedError{State: DegradedState{
		Level:  DegradedDiagnosticsOnly,
		Reason: "data directory is not writable",
	}})
	msg := err.Error()
	for _, want := range []string{"degraded", "diagnostics only", "data directory is not writable"} {
		if !strings.Contains(msg, want) {
			t.Errorf("Error() = %q, does not contain %q", msg, want)
		}
	}
}

// TestDegradedErrorWithoutReason checks that DegradedError.Error without a
// reason is a non-empty sentence without a dangling colon.
func TestDegradedErrorWithoutReason(t *testing.T) {
	err := (&DegradedError{})
	if got := err.Error(); got == "" || strings.HasSuffix(got, ": ") {
		t.Errorf("Error() = %q, want a non-empty sentence without a dangling reason", got)
	}
}
