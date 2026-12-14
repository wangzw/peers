//go:build peers_testenv

package transfer

import (
	"testing"
	"time"
)

// finishOne adds and finishes one incoming transfer on e.
func finishOne(e *Engine, id string) {
	e.mu.Lock()
	finishLocked(e, id, true, StateCompleted)
	e.mu.Unlock()
}

func TestFinishedRetentionHookReplacesTheHour(t *testing.T) {
	t.Setenv("PEERS_TEST_FILE_FINISHED_RETENTION", "1m")
	clock := newFakeClock()
	e := NewEngine(EngineConfig{clock: clock})
	t.Cleanup(e.Close)

	finishOne(e, "44444444-4444-4444-8444-444444444444")
	clock.advance(59 * time.Second)
	if got := len(e.Transfers().Incoming); got != 1 {
		t.Fatalf("after 59 seconds the list holds %d transfers, want 1", got)
	}
	clock.advance(2 * time.Second)
	if got := len(e.Transfers().Incoming); got != 0 {
		t.Errorf("after 61 seconds the list holds %d transfers, want none", got)
	}
}

func TestFinishedRetentionHookKeepsTheHourForAnUnusableValue(t *testing.T) {
	for _, value := range []string{"", "0s", "-5m", "not-a-duration"} {
		t.Run(value, func(t *testing.T) {
			t.Setenv("PEERS_TEST_FILE_FINISHED_RETENTION", value)
			clock := newFakeClock()
			e := NewEngine(EngineConfig{clock: clock})
			t.Cleanup(e.Close)

			finishOne(e, "55555555-5555-4555-8555-555555555555")
			clock.advance(59 * time.Minute)
			if got := len(e.Transfers().Incoming); got != 1 {
				t.Fatalf("after 59 minutes the list holds %d transfers, want 1", got)
			}
			clock.advance(2 * time.Minute)
			if got := len(e.Transfers().Incoming); got != 0 {
				t.Errorf("after 61 minutes the list holds %d transfers, want none", got)
			}
		})
	}
}
