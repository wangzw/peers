package relayclient

import (
	"math/rand/v2"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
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
	// A fresh record makes its first attempt at once.
	if in.Failure == nil && !in.AfterLoss {
		return waitOutcome{Failures: in.Failures}
	}
	// The first attempt after a lost registration follows after only an offset.
	if in.AfterLoss {
		return waitOutcome{Next: in.Now.Add(offset(rnd, in.Min)), Failures: 0}
	}
	base := in.Min
	failures := in.Failures
	if in.Loss.IsZero() || in.Now.Sub(in.Loss) >= in.Grace {
		base = growBase(in.Failures, in.Min, in.Max)
		failures = in.Failures + 1
	}
	// A limit refusal, a full relay, a certificate failure, an unsupported
	// version and a bad registration wait reconnect_max from the first attempt.
	if waitsMax(in.Failure) {
		base = in.Max
	}
	var asked time.Time
	capped := false
	if in.Stated > 0 {
		asked = in.Now.Add(in.Stated)
		cappedStated := cappedWait(in.Stated)
		capped = cappedStated < in.Stated
		if cappedStated > base {
			base = cappedStated
		}
	}
	return waitOutcome{
		Next:       in.Now.Add(base + offset(rnd, base)),
		RelayAsked: asked,
		Capped:     capped,
		Failures:   failures,
	}
}

// text returns the waiting sentence that ends a relay's detail; it is empty
// when no attempt is scheduled.
func (o waitOutcome) text() string {
	if o.Next.IsZero() {
		return ""
	}
	next := o.Next.UTC().Format(time.RFC3339)
	if o.RelayAsked.IsZero() {
		return "; next attempt at " + next
	}
	text := "; the relay asked to wait until " + o.RelayAsked.UTC().Format(time.RFC3339) +
		"; next attempt at " + next
	if o.Capped {
		text += " (the wait the relay asked for is capped at 10 minutes)"
	}
	return text
}

// growBase returns reconnect_min doubled once per failure, clamped to
// reconnect_max.
func growBase(failures int, min, max time.Duration) time.Duration {
	base := min
	for i := 0; i < failures; i++ {
		if base >= max {
			return max
		}
		// Compare by subtraction so the doubling never overflows.
		if base > max-base {
			return max
		}
		base *= 2
	}
	if base > max {
		return max
	}
	return base
}

// waitsMax reports whether the failure makes the next wait reconnect_max, the
// grace period included.
func waitsMax(f *Error) bool {
	if f == nil {
		return false
	}
	switch f.Reason {
	case UserLimit, RelayFull, CertificateUnverified:
		return true
	}
	switch f.Code {
	case string(relayproto.CodeUnsupportedVersion), string(relayproto.CodeBadRegistration):
		return true
	}
	return false
}

// cappedWait returns d capped at relayWaitCap.
func cappedWait(d time.Duration) time.Duration {
	if d > relayWaitCap {
		return relayWaitCap
	}
	return d
}

// offset returns a duration drawn uniformly from [0, base/2).
func offset(rnd *rand.Rand, base time.Duration) time.Duration {
	half := base / 2
	if half <= 0 {
		return 0
	}
	return time.Duration(rnd.Int64N(int64(half)))
}
