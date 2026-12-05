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
	return time.Now()
}

func (systemClock) NewTimer(d time.Duration) Timer {
	return systemTimer{t: time.NewTimer(d)}
}

type systemTimer struct {
	t *time.Timer
}

func (s systemTimer) C() <-chan time.Time {
	return s.t.C
}

func (s systemTimer) Stop() bool {
	return s.t.Stop()
}
