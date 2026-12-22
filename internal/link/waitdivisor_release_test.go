//go:build !peers_testenv

package link

import (
	"bytes"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
)

// TestLinkWaitDivisorIgnoredInReleaseBuild checks that a release build applies
// no divisor to the backoff cap or the direct probe interval.
func TestLinkWaitDivisorIgnoredInReleaseBuild(t *testing.T) {
	t.Setenv("PEERS_TEST_LINK_WAIT_DIVISOR", "6")
	var buf bytes.Buffer
	s := newTestConfigSettings(map[string]config.Value{
		"link.reconnect_min":         {Kind: config.KindDuration, Duration: time.Second},
		"link.reconnect_max":         {Kind: config.KindDuration, Duration: time.Minute},
		"link.direct_probe_interval": {Kind: config.KindDuration, Duration: 5 * time.Minute},
	}, &buf)
	if got, want := s.ReconnectMax(), time.Minute; got != want {
		t.Fatalf("ReconnectMax() = %v in a release build, want the configured %v", got, want)
	}
	if got, want := s.DirectProbeInterval(), 5*time.Minute; got != want {
		t.Fatalf("DirectProbeInterval() = %v in a release build, want the configured %v", got, want)
	}
	if got := acceptorRoundScale(15 * time.Second); got != 15*time.Second {
		t.Fatalf("acceptorRoundScale(15s) = %v in a release build, want 15s", got)
	}
}
