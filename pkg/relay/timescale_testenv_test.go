//go:build peers_testenv

package relay

import (
	"math"
	"net/http/httptest"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// waitArmedForSet blocks until a timer of every duration in want has been
// armed since the last call, discarding the other durations. It fails the test
// when one is missing within a bounded real time.
func waitArmedForSet(t *testing.T, c *fakeClock, want ...time.Duration) {
	t.Helper()
	missing := map[time.Duration]bool{}
	for _, d := range want {
		missing[d] = true
	}
	timeout := time.After(2 * time.Second)
	for len(missing) > 0 {
		select {
		case got := <-c.arms:
			delete(missing, got)
		case <-timeout:
			t.Fatalf("no timer of %v was armed within 2 seconds", missing)
		}
	}
}

// TestRelayTimeDivisorParses checks that the variable divides only when it
// names an integer of at least 2.
func TestRelayTimeDivisorParses(t *testing.T) {
	cases := []struct {
		name  string
		value string
		want  int
	}{
		{"empty", "", 1},
		{"text", "abc", 1},
		{"negative", "-5", 1},
		{"zero", "0", 1},
		{"one", "1", 1},
		{"ten", "10", 10},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(relayTimeDivisorEnv, tc.value)
			if got := relayTimeDivisor(); got != tc.want {
				t.Fatalf("relayTimeDivisor() = %d, want %d", got, tc.want)
			}
			want := time.Minute
			if tc.want >= 2 {
				want = time.Minute / time.Duration(tc.want)
			}
			if got := newRelayTimeScale().scale(time.Minute); got != want {
				t.Fatalf("the scale of 1m = %v, want %v", got, want)
			}
		})
	}
	t.Run("unset", func(t *testing.T) {
		t.Setenv(relayTimeDivisorEnv, "10")
		if err := os.Unsetenv(relayTimeDivisorEnv); err != nil {
			t.Fatalf("unsetting %s: %v", relayTimeDivisorEnv, err)
		}
		if got := relayTimeDivisor(); got != 1 {
			t.Fatalf("relayTimeDivisor() = %d without the variable, want 1", got)
		}
		if got := newRelayTimeScale().scale(time.Minute); got != time.Minute {
			t.Fatalf("the scale of 1m = %v without the variable, want 1m", got)
		}
	})
}

// TestRelayTimeScaleFloorsAtOneNanosecond checks that the largest divisor New
// accepts still arms a timer at one nanosecond rather than at zero.
func TestRelayTimeScaleFloorsAtOneNanosecond(t *testing.T) {
	t.Setenv(relayTimeDivisorEnv, strconv.Itoa(math.MaxInt))
	if got := newRelayTimeScale().scale(time.Minute); got != time.Nanosecond {
		t.Fatalf("the scale of 1m at the largest divisor = %v, want 1ns", got)
	}
}

// TestRelayTimeScaleDividesDataLimits checks that the data-connection limits
// and the control-frame window are divided, and the idle timeout is not.
func TestRelayTimeScaleDividesDataLimits(t *testing.T) {
	t.Setenv(relayTimeDivisorEnv, "10")
	scale := newRelayTimeScale()
	sides := sideInfo{timeScale: scale}
	if got, want := sides.pingEvery(), defaultPingInterval/10; got != want {
		t.Fatalf("pingEvery() = %v, want %v", got, want)
	}
	if got, want := sides.frameLimit(), defaultFrameTimeout/10; got != want {
		t.Fatalf("frameLimit() = %v, want %v", got, want)
	}
	if got, want := sides.writeLimit(), defaultDataWriteTimeout/10; got != want {
		t.Fatalf("writeLimit() = %v, want %v", got, want)
	}
	if got, want := sides.idleLimit(), defaultIdleTimeout; got != want {
		t.Fatalf("idleLimit() = %v, want the undivided %v", got, want)
	}
	overriding := sideInfo{pingInterval: 20 * time.Second, frameTimeout: 40 * time.Second, writeTimeout: 50 * time.Second, timeScale: scale}
	if got, want := overriding.pingEvery(), 2*time.Second; got != want {
		t.Fatalf("overridden pingEvery() = %v, want %v", got, want)
	}
	if got, want := overriding.frameLimit(), 4*time.Second; got != want {
		t.Fatalf("overridden frameLimit() = %v, want %v", got, want)
	}
	if got, want := overriding.writeLimit(), 5*time.Second; got != want {
		t.Fatalf("overridden writeLimit() = %v, want %v", got, want)
	}
	if got, want := scale.scale(controlFrameWindow), controlFrameWindow/10; got != want {
		t.Fatalf("the control-frame window = %v, want %v", got, want)
	}
}

// TestDividedRelayWaits checks that a server built under the factor runs the
// per-minute and usage loops at their divided periods, advertises the divided
// heartbeat in registered, and leaves the registration timeout undivided.
func TestDividedRelayWaits(t *testing.T) {
	t.Setenv(relayTimeDivisorEnv, "10")
	srv, _, clock, _, _ := newRoutingServer(t)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	cfg := srv.config()

	waitArmedForSet(t, clock, time.Minute/10, cfg.UsageLogInterval/10)

	f := newRegFixture(t, cfg.Address, 120)
	body := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), routingKey), f.rid)
	resp, reader := openRegistration(t, ts, routingKey, body)
	defer func() { _ = resp.Body.Close() }()
	data := readSSEEvent(t, reader, relayproto.EventRegistered)
	event, err := relayproto.DecodeEvent(relayproto.EventRegistered, data)
	if err != nil {
		t.Fatalf("decode registered: %v", err)
	}
	registered, ok := event.(relayproto.Registered)
	if !ok {
		t.Fatalf("registered event has type %T", event)
	}
	if got, want := registered.HeartbeatIntervalMS, (cfg.HeartbeatInterval / 10).Milliseconds(); got != want {
		t.Fatalf("heartbeat_interval_ms = %d, want %d", got, want)
	}
	if got, want := registered.RegistrationTimeoutMS, cfg.RegistrationTimeout.Milliseconds(); got != want {
		t.Fatalf("registration_timeout_ms = %d, want the undivided %d", got, want)
	}
	waitArmedForSet(t, clock, cfg.HeartbeatInterval/10, cfg.RegistrationTimeout)
}

// TestDividedRelayKeepsTokenLifetime checks that a data-connection token's
// lifetime is not divided: under the factor, the token New issues expires after
// the configured TokenLifetime.
func TestDividedRelayKeepsTokenLifetime(t *testing.T) {
	t.Setenv(relayTimeDivisorEnv, "10")
	srv, ts, _, clock, _ := newDialServer(t)
	defer ts.Close()
	dialerToken, _, _, cleanup := acceptedDial(t, srv, ts, 95)
	defer cleanup()
	parsed, err := parseToken(dialerToken)
	if err != nil {
		t.Fatalf("parsing the dialer token: %v", err)
	}
	want := clock.Now().Add(srv.config().TokenLifetime)
	if !parsed.expiry.Equal(want) {
		t.Fatalf("the token expires at %v, want the undivided %v", parsed.expiry, want)
	}
}
