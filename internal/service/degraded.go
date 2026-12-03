package service

// DegradedLevel is the degree of degradation a degraded Broker reports.
type DegradedLevel int

// The degraded levels a Status response can carry; the zero value is
// unspecified.
const (
	DegradedLocalOnly       DegradedLevel = 1
	DegradedDiagnosticsOnly DegradedLevel = 2
)

// DegradedState is the Status a degraded Broker reports, as the service
// commands print it.
type DegradedState struct {
	// Level is the degraded degree: local only or diagnostics only.
	Level DegradedLevel
	// Step names the startup step that failed.
	Step string
	// Reason is why the step failed.
	Reason string
	// Fix tells the operator how to fix the failure.
	Fix string
}

// DegradedError reports that the service is installed and running but the
// Broker runs degraded. Install, Start and Restart return it together with a
// complete Result; the service is left running.
type DegradedError struct {
	// State is the degraded status to print.
	State DegradedState
}

// Error names the degraded level and reason.
func (e *DegradedError) Error() string {
	msg := "the Broker is running degraded"
	if e.State.Level != 0 {
		msg += " (" + degradedLevelLabel(e.State.Level) + ")"
	}
	if e.State.Reason != "" {
		msg += ": " + e.State.Reason
	}
	return msg
}

func degradedLevelLabel(level DegradedLevel) string {
	switch level {
	case DegradedLocalOnly:
		return "local only"
	case DegradedDiagnosticsOnly:
		return "diagnostics only"
	default:
		return "unspecified"
	}
}
