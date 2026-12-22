//go:build peers_testenv

package link

import (
	"bytes"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/testkit/linktest"
)

// TestLinkWaitDivisorReadsEnvironment checks the divisor a peers_testenv build
// reads: a decimal integer of at least 2, and 1 for anything else.
func TestLinkWaitDivisorReadsEnvironment(t *testing.T) {
	for _, tc := range []struct {
		value string
		want  int
	}{
		{"6", 6},
		{"10", 10},
		{"", 1},
		{"abc", 1},
		{"0", 1},
		{"1", 1},
		{"-3", 1},
	} {
		t.Run(tc.value, func(t *testing.T) {
			t.Setenv(testLinkWaitDivisorEnv, tc.value)
			if got := linkWaitDivisor(); got != tc.want {
				t.Fatalf("linkWaitDivisor() = %d for %q, want %d", got, tc.value, tc.want)
			}
		})
	}
}

// TestConfigSettingsDividesConfiguredWaits checks that a peers_testenv build
// divides the backoff cap and the direct probe interval by the divisor.
func TestConfigSettingsDividesConfiguredWaits(t *testing.T) {
	t.Setenv(testLinkWaitDivisorEnv, "6")
	var buf bytes.Buffer
	s := newTestConfigSettings(map[string]config.Value{
		"link.reconnect_min":         {Kind: config.KindDuration, Duration: time.Second},
		"link.reconnect_max":         {Kind: config.KindDuration, Duration: time.Minute},
		"link.direct_probe_interval": {Kind: config.KindDuration, Duration: 5 * time.Minute},
	}, &buf)
	if got, want := s.ReconnectMax(), 10*time.Second; got != want {
		t.Errorf("ReconnectMax() = %v, want %v", got, want)
	}
	if got, want := s.DirectProbeInterval(), 50*time.Second; got != want {
		t.Errorf("DirectProbeInterval() = %v, want %v", got, want)
	}
}

// TestConfigSettingsDirectProbeIntervalKeepsZero checks that a zero direct probe
// interval stays zero under a divisor.
func TestConfigSettingsDirectProbeIntervalKeepsZero(t *testing.T) {
	t.Setenv(testLinkWaitDivisorEnv, "6")
	var buf bytes.Buffer
	s := newTestConfigSettings(map[string]config.Value{
		"link.direct_probe_interval": {Kind: config.KindDuration, Duration: 0},
	}, &buf)
	if got := s.DirectProbeInterval(); got != 0 {
		t.Fatalf("DirectProbeInterval() for 0 = %v, want 0", got)
	}
}

// TestConfigSettingsDirectProbeIntervalFloors checks that a positive direct
// probe interval never rounds down to zero, which would turn the probe off.
func TestConfigSettingsDirectProbeIntervalFloors(t *testing.T) {
	t.Setenv(testLinkWaitDivisorEnv, "1000000")
	var buf bytes.Buffer
	s := newTestConfigSettings(map[string]config.Value{
		"link.direct_probe_interval": {Kind: config.KindDuration, Duration: time.Second},
	}, &buf)
	if got, want := s.DirectProbeInterval(), time.Millisecond; got != want {
		t.Fatalf("DirectProbeInterval() = %v, want the %v floor", got, want)
	}
}

// TestConfigSettingsReconnectMaxFloor checks that a divisor stops at
// link.reconnect_min.
func TestConfigSettingsReconnectMaxFloor(t *testing.T) {
	t.Setenv(testLinkWaitDivisorEnv, "100")
	var buf bytes.Buffer
	s := newTestConfigSettings(map[string]config.Value{
		"link.reconnect_min": {Kind: config.KindDuration, Duration: 2 * time.Second},
		"link.reconnect_max": {Kind: config.KindDuration, Duration: time.Minute},
	}, &buf)
	if got, want := s.ReconnectMax(), 2*time.Second; got != want {
		t.Fatalf("ReconnectMax() = %v, want the reconnect_min floor %v", got, want)
	}
}

// TestAcceptorRoundsUseDividedTimes checks that the divisor divides an
// acceptor's second and third round times and their offset bound, but not the
// first round's offset bound.
func TestAcceptorRoundsUseDividedTimes(t *testing.T) {
	t.Setenv(testLinkWaitDivisorEnv, "10")
	h := refusingHarness(t)
	var mu sync.Mutex
	var bounds []time.Duration
	SetTestKnobs(h.l, TestKnobs{Offset: func(bound time.Duration) time.Duration {
		mu.Lock()
		bounds = append(bounds, bound)
		mu.Unlock()
		return 0
	}})
	fp := linktest.NewIdentity(t).Fingerprint
	h.peers.Add(fp, pairing.RoleAcceptor, "dialer", unreachableAddr)

	start := h.clock.Now()
	h.start()
	h.waitDialCount(t, 1)
	mu.Lock()
	gotBounds := append([]time.Duration(nil), bounds...)
	mu.Unlock()
	counts := map[time.Duration]int{}
	for _, b := range gotBounds {
		counts[b]++
	}
	if counts[500*time.Millisecond] != 1 || counts[1500*time.Millisecond] != 2 || len(gotBounds) != 3 {
		t.Fatalf("offset bounds = %v, want one 500ms and two 1500ms", gotBounds)
	}
	h.waitState(t, fp, "backoff after round 1", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.Equal(start.Add(3*time.Second))
	})

	h.clock.Advance(3 * time.Second)
	h.waitDialCount(t, 2)
	h.waitState(t, fp, "backoff after round 2", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.Equal(start.Add(12*time.Second))
	})

	h.clock.Advance(9 * time.Second)
	h.waitDialCount(t, 3)
	h.waitState(t, fp, "waiting after round 3", func(st LinkState) bool {
		return st.Phase == PhaseWaiting && st.NextDial.IsZero()
	})
}

// TestConfigSettingsKeepsConfiguredWaitsWithoutDivisor checks that an unset or
// invalid divisor leaves the configured values in place.
func TestConfigSettingsKeepsConfiguredWaitsWithoutDivisor(t *testing.T) {
	for _, value := range []string{"", "abc", "0", "1", "-3"} {
		t.Run(value, func(t *testing.T) {
			t.Setenv(testLinkWaitDivisorEnv, value)
			var buf bytes.Buffer
			s := newTestConfigSettings(map[string]config.Value{
				"link.reconnect_min":         {Kind: config.KindDuration, Duration: time.Second},
				"link.reconnect_max":         {Kind: config.KindDuration, Duration: time.Minute},
				"link.direct_probe_interval": {Kind: config.KindDuration, Duration: 5 * time.Minute},
			}, &buf)
			if got, want := s.ReconnectMax(), time.Minute; got != want {
				t.Errorf("ReconnectMax() = %v for %q, want %v", got, value, want)
			}
			if got, want := s.DirectProbeInterval(), 5*time.Minute; got != want {
				t.Errorf("DirectProbeInterval() = %v for %q, want %v", got, value, want)
			}
		})
	}
}
