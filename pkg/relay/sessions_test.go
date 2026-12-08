package relay

import (
	"context"
	"errors"
	"testing"
	"time"
)

// TestSessionsForceCloseRunsCloseFunctions checks that a Shutdown whose context
// has already ended force-closes the long-lived connections that cancellation
// alone does not reach.
func TestSessionsForceCloseRunsCloseFunctions(t *testing.T) {
	s := newSessions()
	closed := make(chan struct{})
	var id uint64
	var ok bool
	id, ok = s.enter(func() {
		s.leave(id)
		close(closed)
	})
	if !ok {
		t.Fatal("sessions.enter refused")
	}
	s.stop()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	start := time.Now()
	err := s.wait(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("wait returned %v, want context.Canceled", err)
	}
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("the force-close function did not run")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("wait took %v, want well under the force-close grace", elapsed)
	}
}
