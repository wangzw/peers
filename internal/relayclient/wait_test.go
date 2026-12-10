package relayclient

import (
	"math/rand/v2"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
)

const (
	waitTestMin   = time.Second
	waitTestMax   = time.Minute
	waitTestGrace = 20 * time.Second
)

// waitTestRand returns a deterministic random source.
func waitTestRand() *rand.Rand { return rand.New(rand.NewPCG(1, 2)) }

// waitTestNow is the fixed current time of the wait tests.
var waitTestNow = time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)

// checkWaitOffset fails unless the wait is the base plus an offset in
// [0, base/2).
func checkWaitOffset(t *testing.T, out waitOutcome, now time.Time, base time.Duration) {
	t.Helper()
	got := out.Next.Sub(now)
	if got < base || got >= base+base/2 {
		t.Fatalf("wait = %v, want the base %v plus an offset in [0, %v)", got, base, base/2)
	}
}

// TestWaitFreshImmediate checks that a fresh record's first attempt is
// immediate and shows no waiting text.
func TestWaitFreshImmediate(t *testing.T) {
	out := nextWait(waitInput{
		Min: waitTestMin, Max: waitTestMax, Grace: waitTestGrace, Now: waitTestNow,
	}, waitTestRand())
	if !out.Next.IsZero() {
		t.Errorf("Next = %v, want zero (immediate)", out.Next)
	}
	if !out.RelayAsked.IsZero() {
		t.Errorf("RelayAsked = %v, want zero", out.RelayAsked)
	}
	if out.Capped {
		t.Error("Capped = true, want false")
	}
	if out.Failures != 0 {
		t.Errorf("Failures = %d, want 0", out.Failures)
	}
	if text := out.text(); text != "" {
		t.Errorf("text = %q, want empty", text)
	}
}

// TestWaitAfterLossOffset checks that the first attempt after a loss waits only
// an offset in [0, reconnect_min/2) and resets the failure count.
func TestWaitAfterLossOffset(t *testing.T) {
	rnd := waitTestRand()
	for i := 0; i < 200; i++ {
		out := nextWait(waitInput{
			AfterLoss: true,
			Loss:      waitTestNow,
			Min:       waitTestMin, Max: waitTestMax, Grace: waitTestGrace, Now: waitTestNow,
		}, rnd)
		wait := out.Next.Sub(waitTestNow)
		if wait < 0 || wait >= waitTestMin/2 {
			t.Fatalf("wait = %v, want an offset in [0, %v)", wait, waitTestMin/2)
		}
		if out.Failures != 0 {
			t.Fatalf("Failures = %d, want 0", out.Failures)
		}
		if !out.RelayAsked.IsZero() || out.Capped {
			t.Fatalf("RelayAsked = %v, Capped = %v, want zero and false", out.RelayAsked, out.Capped)
		}
	}
}

// TestWaitWithinGrace checks that every attempt within the grace period waits
// reconnect_min and does not grow the failure count.
func TestWaitWithinGrace(t *testing.T) {
	for _, failures := range []int{0, 1, 5, 100} {
		out := nextWait(waitInput{
			Failures: failures,
			Loss:     waitTestNow.Add(-5 * time.Second),
			Failure:  &Error{Reason: Unreachable},
			Min:      waitTestMin, Max: waitTestMax, Grace: waitTestGrace, Now: waitTestNow,
		}, waitTestRand())
		checkWaitOffset(t, out, waitTestNow, waitTestMin)
		if out.Failures != failures {
			t.Errorf("failures = %d: Failures = %d, want unchanged %d", failures, out.Failures, failures)
		}
	}
}

// TestWaitOutsideGraceDoubles checks that after the grace period the base
// doubles from reconnect_min to reconnect_max and the count grows.
func TestWaitOutsideGraceDoubles(t *testing.T) {
	tests := []struct {
		failures int
		base     time.Duration
	}{
		{0, time.Second},
		{1, 2 * time.Second},
		{5, 32 * time.Second},
		{6, time.Minute},
		{100, time.Minute},
	}
	for _, tt := range tests {
		out := nextWait(waitInput{
			Failures: tt.failures,
			Loss:     waitTestNow.Add(-30 * time.Second),
			Failure:  &Error{Reason: Unreachable},
			Min:      waitTestMin, Max: waitTestMax, Grace: waitTestGrace, Now: waitTestNow,
		}, waitTestRand())
		checkWaitOffset(t, out, waitTestNow, tt.base)
		if out.Failures != tt.failures+1 {
			t.Errorf("failures = %d: Failures = %d, want %d", tt.failures, out.Failures, tt.failures+1)
		}
	}
}

// TestWaitMaxIntervalCauses checks that a limit refusal, a full relay, a
// certificate failure, an unsupported version and a bad registration use
// reconnect_max, within the grace period too.
func TestWaitMaxIntervalCauses(t *testing.T) {
	failures := []struct {
		name    string
		failure *Error
	}{
		{"user limit", &Error{Reason: UserLimit}},
		{"relay full", &Error{Reason: RelayFull}},
		{"certificate", &Error{Reason: CertificateUnverified}},
		{"unsupported version", &Error{Reason: Unreachable, Code: string(relayproto.CodeUnsupportedVersion)}},
		{"bad registration", &Error{Reason: Unreachable, Code: string(relayproto.CodeBadRegistration)}},
	}
	for _, failure := range failures {
		t.Run(failure.name, func(t *testing.T) {
			// Within the grace period the base is still reconnect_max.
			within := nextWait(waitInput{
				Failures: 0,
				Loss:     waitTestNow.Add(-5 * time.Second),
				Failure:  failure.failure,
				Min:      waitTestMin, Max: waitTestMax, Grace: waitTestGrace, Now: waitTestNow,
			}, waitTestRand())
			checkWaitOffset(t, within, waitTestNow, waitTestMax)
			if within.Failures != 0 {
				t.Errorf("within grace: Failures = %d, want 0", within.Failures)
			}
			// Outside it the base is reconnect_max as well.
			outside := nextWait(waitInput{
				Failures: 2,
				Loss:     waitTestNow.Add(-30 * time.Second),
				Failure:  failure.failure,
				Min:      waitTestMin, Max: waitTestMax, Grace: waitTestGrace, Now: waitTestNow,
			}, waitTestRand())
			checkWaitOffset(t, outside, waitTestNow, waitTestMax)
			if outside.Failures != 3 {
				t.Errorf("outside grace: Failures = %d, want 3", outside.Failures)
			}
		})
	}
}

// TestWaitStatedAboveBase checks that a stated wait above the base becomes the
// base, with the offset drawn from the new base.
func TestWaitStatedAboveBase(t *testing.T) {
	out := nextWait(waitInput{
		Failures: 0,
		Loss:     waitTestNow.Add(-30 * time.Second),
		Failure:  &Error{Reason: Unreachable},
		Stated:   90 * time.Second,
		Min:      waitTestMin, Max: waitTestMax, Grace: waitTestGrace, Now: waitTestNow,
	}, waitTestRand())
	checkWaitOffset(t, out, waitTestNow, 90*time.Second)
	if !out.RelayAsked.Equal(waitTestNow.Add(90 * time.Second)) {
		t.Errorf("RelayAsked = %v, want %v", out.RelayAsked, waitTestNow.Add(90*time.Second))
	}
	if out.Capped {
		t.Error("Capped = true, want false")
	}
}

// TestWaitStatedCapped checks that a stated wait of a day is capped at ten
// minutes, while RelayAsked keeps the uncapped time.
func TestWaitStatedCapped(t *testing.T) {
	out := nextWait(waitInput{
		Failures: 0,
		Loss:     waitTestNow.Add(-30 * time.Second),
		Failure:  &Error{Reason: Unreachable},
		Stated:   24 * time.Hour,
		Min:      waitTestMin, Max: waitTestMax, Grace: waitTestGrace, Now: waitTestNow,
	}, waitTestRand())
	checkWaitOffset(t, out, waitTestNow, relayWaitCap())
	if !out.RelayAsked.Equal(waitTestNow.Add(24 * time.Hour)) {
		t.Errorf("RelayAsked = %v, want %v", out.RelayAsked, waitTestNow.Add(24*time.Hour))
	}
	if !out.Capped {
		t.Error("Capped = false, want true")
	}
}

// TestWaitStatedBelowBase checks that a stated wait below the base changes the
// wait not at all, while RelayAsked still names the stated time.
func TestWaitStatedBelowBase(t *testing.T) {
	out := nextWait(waitInput{
		Failures: 5,
		Loss:     waitTestNow.Add(-30 * time.Second),
		Failure:  &Error{Reason: Unreachable},
		Stated:   3 * time.Second,
		Min:      waitTestMin, Max: waitTestMax, Grace: waitTestGrace, Now: waitTestNow,
	}, waitTestRand())
	checkWaitOffset(t, out, waitTestNow, 32*time.Second)
	if !out.RelayAsked.Equal(waitTestNow.Add(3 * time.Second)) {
		t.Errorf("RelayAsked = %v, want %v", out.RelayAsked, waitTestNow.Add(3*time.Second))
	}
	if out.Capped {
		t.Error("Capped = true, want false")
	}
}

// TestWaitStatedWithMaxInterval checks that a stated wait above reconnect_max
// lengthens a max-interval wait.
func TestWaitStatedWithMaxInterval(t *testing.T) {
	out := nextWait(waitInput{
		Failures: 0,
		Loss:     waitTestNow.Add(-5 * time.Second),
		Failure:  &Error{Reason: UserLimit},
		Stated:   90 * time.Second,
		Min:      waitTestMin, Max: waitTestMax, Grace: waitTestGrace, Now: waitTestNow,
	}, waitTestRand())
	checkWaitOffset(t, out, waitTestNow, 90*time.Second)
}

// TestWaitAfterLossIgnoresStated checks that the first attempt after a loss
// waits only its offset, whatever wait the relay stated.
func TestWaitAfterLossIgnoresStated(t *testing.T) {
	out := nextWait(waitInput{
		AfterLoss: true,
		Loss:      waitTestNow,
		Stated:    24 * time.Hour,
		Min:       waitTestMin, Max: waitTestMax, Grace: waitTestGrace, Now: waitTestNow,
	}, waitTestRand())
	wait := out.Next.Sub(waitTestNow)
	if wait < 0 || wait >= waitTestMin/2 {
		t.Fatalf("wait = %v, want an offset in [0, %v)", wait, waitTestMin/2)
	}
	if !out.RelayAsked.IsZero() || out.Capped {
		t.Fatalf("RelayAsked = %v, Capped = %v, want zero and false", out.RelayAsked, out.Capped)
	}
}

// TestWaitMinAboveMax checks that a reconnect_min above reconnect_max is
// clamped to reconnect_max.
func TestWaitMinAboveMax(t *testing.T) {
	for _, failures := range []int{0, 1, 10} {
		out := nextWait(waitInput{
			Failures: failures,
			Loss:     waitTestNow.Add(-30 * time.Second),
			Failure:  &Error{Reason: Unreachable},
			Min:      2 * time.Minute, Max: time.Minute, Grace: waitTestGrace, Now: waitTestNow,
		}, waitTestRand())
		checkWaitOffset(t, out, waitTestNow, time.Minute)
	}
}

// TestWaitOffsetRange checks that every wait carries an offset in [0, base/2)
// over many draws.
func TestWaitOffsetRange(t *testing.T) {
	rnd := waitTestRand()
	for i := 0; i < 500; i++ {
		out := nextWait(waitInput{
			Failures: 3,
			Loss:     waitTestNow.Add(-30 * time.Second),
			Failure:  &Error{Reason: Unreachable},
			Min:      waitTestMin, Max: waitTestMax, Grace: waitTestGrace, Now: waitTestNow,
		}, rnd)
		checkWaitOffset(t, out, waitTestNow, 8*time.Second)
	}
}

// TestWaitText checks the waiting text with and without a stated wait and with
// the cap.
func TestWaitText(t *testing.T) {
	next := time.Date(2026, 12, 6, 12, 0, 30, 0, time.UTC)
	asked := time.Date(2026, 12, 6, 12, 0, 10, 0, time.UTC)
	tests := []struct {
		name string
		out  waitOutcome
		want string
	}{
		{name: "no next attempt", out: waitOutcome{}, want: ""},
		{
			name: "no stated wait",
			out:  waitOutcome{Next: next},
			want: "; next attempt at 2026-12-06T12:00:30Z",
		},
		{
			name: "stated wait",
			out:  waitOutcome{Next: next, RelayAsked: asked},
			want: "; the relay asked to wait until 2026-12-06T12:00:10Z; next attempt at 2026-12-06T12:00:30Z",
		},
		{
			name: "capped",
			out:  waitOutcome{Next: next, RelayAsked: asked, Capped: true},
			want: "; the relay asked to wait until 2026-12-06T12:00:10Z; next attempt at 2026-12-06T12:00:30Z (the wait the relay asked for is capped at 10 minutes)",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.out.text(); got != tt.want {
				t.Errorf("text = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestWaitTextRendersUTC checks that a time outside UTC is shown in UTC.
func TestWaitTextRendersUTC(t *testing.T) {
	zone := time.FixedZone("plus2", 2*60*60)
	next := time.Date(2026, 12, 6, 14, 0, 30, 0, zone)
	out := waitOutcome{Next: next}
	if got, want := out.text(), "; next attempt at 2026-12-06T12:00:30Z"; got != want {
		t.Errorf("text = %q, want %q", got, want)
	}
}
