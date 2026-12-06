package relayclient

import (
	"math/rand/v2"
	"time"
)

// relayWaitCap is the most a wait the relay states may delay the Broker. It
// serves registration, probe and dial waits alike.
const relayWaitCap = 10 * time.Minute

// waitInput is one registration wait computation.
type waitInput struct {
	// Failures is the number of consecutive failed attempts recorded so far.
	Failures int
	// AfterLoss reports that this is the first attempt after the registration
	// was lost; such an attempt waits only a random offset.
	AfterLoss bool
	// Loss is when the registration was last lost; zero when it was not lost.
	Loss time.Time
	// Failure is the latest failure, nil when there is none.
	Failure *Error
	// Stated is the wait the relay stated, uncapped; zero when none.
	Stated time.Duration
	// Min, Max and Grace are link.reconnect_min, link.reconnect_max and
	// link.reconnect_grace.
	Min, Max, Grace time.Duration
	// Now is the current time.
	Now time.Time
}

// waitOutcome is the result of a registration wait computation.
type waitOutcome struct {
	// Next is when the next attempt is due; zero when the attempt is immediate.
	Next time.Time
	// RelayAsked is the uncapped time the relay asked the Broker to wait until;
	// zero when the relay stated none or the wait was not used.
	RelayAsked time.Time
	// Capped reports whether the stated wait exceeded relayWaitCap.
	Capped bool
	// Failures is the failure count to record for the next attempt.
	Failures int
}

// nextWait computes the wait before the next registration attempt and the
// failure count that follows it.
func nextWait(in waitInput, rnd *rand.Rand) waitOutcome {
	return waitOutcome{}
}

// text returns the waiting sentence that ends a relay's detail; it is empty
// when no attempt is scheduled.
func (o waitOutcome) text() string {
	return ""
}
