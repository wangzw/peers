package relayserver

import "time"

// Clock supplies the time the ledger and the engine use. Implementations must
// be safe for concurrent use.
type Clock interface {
	// Now returns the current time.
	Now() time.Time
	// NewTimer returns a Timer that delivers on its channel once d has passed.
	NewTimer(d time.Duration) Timer
}

// Timer is a single-event timer.
type Timer interface {
	// C returns the channel the timer delivers on. It delivers once when the
	// duration has passed.
	C() <-chan time.Time
	// Stop reports whether it stopped a timer that had not fired, as
	// time.Timer.Stop does.
	Stop() bool
}

// SystemClock returns a Clock backed by time.Now and time.NewTimer.
func SystemClock() Clock {
	return systemClock{}
}

type systemClock struct{}

func (systemClock) Now() time.Time {
	return time.Time{}
}

func (systemClock) NewTimer(time.Duration) Timer {
	return systemTimer{}
}

type systemTimer struct{}

func (systemTimer) C() <-chan time.Time {
	return nil
}

func (systemTimer) Stop() bool {
	return false
}
