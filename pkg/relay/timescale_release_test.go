//go:build !peers_testenv

package relay

import (
	"context"
	"testing"
	"time"
)

// TestRelayTimeScaleReleaseKeepsEveryDuration checks that a release build
// ignores PEERS_TEST_RELAY_TIME_DIVISOR: New installs no scale, so the
// durations stay at their release constants and configuration values.
func TestRelayTimeScaleReleaseKeepsEveryDuration(t *testing.T) {
	t.Setenv("PEERS_TEST_RELAY_TIME_DIVISOR", "10")
	scale := newRelayTimeScale()
	if got := scale.scale(time.Minute); got != time.Minute {
		t.Fatalf("the scale of 1m = %v, want 1m", got)
	}
	if got := scale.scale(controlFrameWindow); got != controlFrameWindow {
		t.Fatalf("the scale of the control-frame window = %v, want %v", got, controlFrameWindow)
	}
	sides := sideInfo{}
	if got := sides.pingEvery(); got != defaultPingInterval {
		t.Fatalf("pingEvery() = %v, want %v", got, defaultPingInterval)
	}
	if got := sides.frameLimit(); got != defaultFrameTimeout {
		t.Fatalf("frameLimit() = %v, want %v", got, defaultFrameTimeout)
	}
	if got := sides.writeLimit(); got != defaultDataWriteTimeout {
		t.Fatalf("writeLimit() = %v, want %v", got, defaultDataWriteTimeout)
	}
	if got := sides.idleLimit(); got != defaultIdleTimeout {
		t.Fatalf("idleLimit() = %v, want %v", got, defaultIdleTimeout)
	}
	if got := scale.scale(validConfig().TokenLifetime); got != validConfig().TokenLifetime {
		t.Fatalf("the scale of the token lifetime = %v, want the release %v", got, validConfig().TokenLifetime)
	}
}

// TestRelayTimeScaleReleaseKeepsTheMinuteLoop checks that a server a release
// build's New returns ignores PEERS_TEST_RELAY_TIME_DIVISOR even when the
// variable is set: its per-minute loop arms a timer of one real minute.
func TestRelayTimeScaleReleaseKeepsTheMinuteLoop(t *testing.T) {
	t.Setenv("PEERS_TEST_RELAY_TIME_DIVISOR", "10")
	srv, _, clock, _, _ := newRoutingServer(t)
	t.Cleanup(func() {
		if err := srv.Shutdown(context.Background()); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})
	srv.ensureStarted()
	clock.WaitArmedFor(t, time.Minute)
}
