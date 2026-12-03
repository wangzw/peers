package relayclient

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/internal/relayaddr"
	"github.com/wangzw/peers/internal/testkit/linktest"
	"github.com/wangzw/peers/internal/testkit/relaytest"
)

// regRefusedAddress is a loopback address no process listens on, so a dial to
// it is refused at once.
const regRefusedAddress = "127.0.0.1:1"

type regCloser struct {
	closed bool
}

func (c *regCloser) Close() error {
	c.closed = true
	return nil
}

// regWaitFor fails the test when cond stays false for ten seconds.
func regWaitFor(t testing.TB, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// regWaitState waits until the named record is in want and returns it.
func regWaitState(t testing.TB, c *Client, name string, want State) Status {
	t.Helper()
	var got Status
	regWaitFor(t, fmt.Sprintf("record %q to become %v", name, want), func() bool {
		got = statusOf(t, c, name)
		return got.State == want
	})
	return got
}

// regFailureCount returns the record's consecutive failure count.
func regFailureCount(t testing.TB, c *Client, name string) int {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, rec := range c.records {
		if rec.entry.Name == name {
			return rec.failures
		}
	}
	t.Fatalf("no record named %q", name)
	return 0
}

// regWaitFailures waits until the record has recorded want consecutive
// failures.
func regWaitFailures(t testing.TB, c *Client, name string, want int) {
	t.Helper()
	regWaitFor(t, fmt.Sprintf("record %q to record %d failures", name, want), func() bool {
		return regFailureCount(t, c, name) == want
	})
}

// regNextWait returns the duration until the first fake-clock timer whose
// deadline is after after.
func regNextWait(t testing.TB, clock *linktest.FakeClock, after time.Time) time.Duration {
	t.Helper()
	var deadline time.Time
	regWaitFor(t, "the next registration wait", func() bool {
		e, ok := clock.Earliest()
		if ok && e.After(after) {
			deadline = e
			return true
		}
		return false
	})
	return deadline.Sub(clock.Now())
}

// regCheckWait checks that got is base plus a jitter in [0, base/2).
func regCheckWait(t testing.TB, got, base time.Duration) {
	t.Helper()
	if got < base || got >= base+base/2 {
		t.Fatalf("wait %v is outside [%v, %v)", got, base, base+base/2)
	}
}

// regNewClient builds a client around settings and an identity.
func regNewClient(t testing.TB, settings *fakeSettings, mutate func(*Options)) (*Client, *linktest.FakeClock, *testIdentity) {
	t.Helper()
	identity := newTestIdentity(t)
	c, clock, _ := newTestClient(t, settings, func(o *Options) {
		o.Identity = identity
		if mutate != nil {
			mutate(o)
		}
	})
	return c, clock, identity
}

// regNewRelayClient builds a client that trusts the fake relay's certificate.
func regNewRelayClient(t testing.TB, r *relaytest.Relay, settings *fakeSettings, mutate func(*Options)) (*Client, *linktest.FakeClock, *testIdentity) {
	t.Helper()
	return regNewClient(t, settings, func(o *Options) {
		o.RootCAs = r.RootCAs()
		if mutate != nil {
			mutate(o)
		}
	})
}

// TestRegStartRegisters checks that Start registers at once and that an entry
// with registration off opens no leg.
func TestRegStartRegisters(t *testing.T) {
	t.Run("registers", func(t *testing.T) {
		r := relaytest.New(t, relaytest.Options{Keys: []string{"k1"}})
		settings := newFakeSettings(relayEntry("home", r.Addr(), "k1", true))
		c, _, identity := regNewRelayClient(t, r, settings, nil)
		c.Start()

		regWaitState(t, c, "home", Registered)
		legs := r.Legs()
		if len(legs) != 1 {
			t.Fatalf("relay recorded %d legs, want 1", len(legs))
		}
		if legs[0].Kind != relaytest.KindRegister {
			t.Errorf("leg kind = %v, want register", legs[0].Kind)
		}
		if legs[0].APIKey != "k1" {
			t.Errorf("leg API key = %q, want k1", legs[0].APIKey)
		}
		id, err := relayaddr.ID(r.Addr(), identity.Fingerprint())
		if err != nil {
			t.Fatalf("relayaddr.ID: %v", err)
		}
		if legs[0].RendezvousID != id {
			t.Errorf("registration id = %q, want %q", legs[0].RendezvousID, id)
		}
		if !c.AnyRegistered() {
			t.Error("AnyRegistered() = false after registering")
		}
		regWaitFor(t, "the relay to hold the registration", func() bool { return r.Registered(id) })
	})

	t.Run("registration off", func(t *testing.T) {
		r := relaytest.New(t, relaytest.Options{})
		settings := newFakeSettings(relayEntry("off", r.Addr(), "k1", false))
		c, _, _ := regNewRelayClient(t, r, settings, nil)
		c.Start()
		if got := statusOf(t, c, "off").State; got != RegistrationOff {
			t.Errorf("state = %v, want registration off", got)
		}
		if legs := r.Legs(); len(legs) != 0 {
			t.Errorf("opened %d legs for an entry with registration off", len(legs))
		}
	})
}

// TestRegLostLegReregisters checks that a registration leg the relay drops
// makes the record registering with the closed-connection detail, waits
// reconnect_min plus an offset, and registers again.
func TestRegLostLegReregisters(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{Keys: []string{"k1"}})
	settings := newFakeSettings(relayEntry("home", r.Addr(), "k1", true))
	c, clock, identity := regNewRelayClient(t, r, settings, nil)
	c.Start()
	regWaitState(t, c, "home", Registered)
	id, err := relayaddr.ID(r.Addr(), identity.Fingerprint())
	if err != nil {
		t.Fatalf("relayaddr.ID: %v", err)
	}

	r.DropRegistrations()
	st := regWaitState(t, c, "home", Registering)
	if want := "relay unreachable: the relay closed the connection"; st.Detail != want {
		t.Errorf("detail = %q, want %q", st.Detail, want)
	}
	regWaitFailures(t, c, "home", 1)
	wait := regNextWait(t, clock, clock.Now())
	regCheckWait(t, wait, settings.ReconnectMin())

	clock.Advance(wait)
	regWaitState(t, c, "home", Registered)
	legs := r.Legs()
	if len(legs) < 2 {
		t.Fatalf("relay recorded %d legs after re-registering, want 2", len(legs))
	}
	if legs[1].Kind != relaytest.KindRegister || legs[1].APIKey != "k1" {
		t.Errorf("second leg = %+v, want a register leg with k1", legs[1])
	}
	if got := statusOf(t, c, "home").Detail; got != "" {
		t.Errorf("detail = %q after registering again, want empty", got)
	}
	regWaitFor(t, "the relay to hold the registration again", func() bool { return r.Registered(id) })
}

// TestRegKeepaliveMissingPong checks that a missing Pong after the keepalive
// timeout makes the record registering with its detail and a next attempt.
func TestRegKeepaliveMissingPong(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{Keys: []string{"k1"}})
	settings := newFakeSettings(relayEntry("home", r.Addr(), "k1", true))
	c, clock, _ := regNewRelayClient(t, r, settings, nil)
	c.Start()
	regWaitState(t, c, "home", Registered)
	// The keepalive timer is armed after the record enters registered.
	clock.WaitPending(t, 1)

	r.SetPong(false)
	clock.Advance(settings.KeepaliveInterval())
	clock.WaitPending(t, 2)
	clock.Advance(settings.KeepaliveTimeout())

	st := regWaitState(t, c, "home", Registering)
	want := fmt.Sprintf("relay unreachable: no keepalive answer from the relay within %s", settings.KeepaliveTimeout())
	if st.Detail != want {
		t.Errorf("detail = %q, want %q", st.Detail, want)
	}
	regWaitFailures(t, c, "home", 1)
	wait := regNextWait(t, clock, clock.Now())
	regCheckWait(t, wait, settings.ReconnectMin())

	r.SetPong(true)
	clock.Advance(wait)
	r.WaitLegs(t, 2)
	regWaitState(t, c, "home", Registered)
}

// TestRegKeepaliveIntervalPerPing checks that a changed keepalive interval
// applies to the ping scheduled after the next ping.
func TestRegKeepaliveIntervalPerPing(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{Keys: []string{"k1"}})
	settings := newFakeSettings(relayEntry("home", r.Addr(), "k1", true))
	c, clock, _ := regNewRelayClient(t, r, settings, nil)
	c.Start()
	regWaitState(t, c, "home", Registered)
	// The keepalive timer is armed after the record enters registered.
	clock.WaitPending(t, 1)

	first := settings.KeepaliveInterval()
	settings.SetKeepalive(40*time.Second, 10*time.Second)
	clock.Advance(first)
	next := clock.Now().Add(40 * time.Second)
	regWaitFor(t, "the next ping at the new interval", func() bool {
		e, ok := clock.Earliest()
		return ok && e.Equal(next) && clock.Pending() == 1
	})
}

// TestRegUnreachableWaitsGrow checks that unreachable relays schedule waits
// that grow from reconnect_min to reconnect_max, and that different random
// seeds schedule different waits.
func TestRegUnreachableWaitsGrow(t *testing.T) {
	settings := newFakeSettings(relayEntry("home", regRefusedAddress, "k1", true))
	c, clock, _ := newTestClient(t, settings, nil)
	c.Start()

	bases := []time.Duration{
		time.Second,
		2 * time.Second,
		4 * time.Second,
		8 * time.Second,
		16 * time.Second,
		32 * time.Second,
		time.Minute,
	}
	var last time.Time
	for i, base := range bases {
		regWaitFailures(t, c, "home", i+1)
		wait := regNextWait(t, clock, last)
		regCheckWait(t, wait, base)
		last = clock.Now().Add(wait)
		if i < len(bases)-1 {
			clock.Advance(wait)
		}
	}
}

// TestRegUnreachableWaitsDifferBySeed checks that two random seeds give two
// different first waits.
func TestRegUnreachableWaitsDifferBySeed(t *testing.T) {
	newSeeded := func(seed uint64) (*Client, *linktest.FakeClock) {
		settings := newFakeSettings(relayEntry("home", regRefusedAddress, "k1", true))
		c, clock, _ := newTestClient(t, settings, func(o *Options) {
			o.Rand = rand.New(rand.NewPCG(seed, seed))
		})
		c.Start()
		return c, clock
	}
	c1, clock1 := newSeeded(11)
	c2, clock2 := newSeeded(22)
	regWaitFailures(t, c1, "home", 1)
	regWaitFailures(t, c2, "home", 1)
	first := regNextWait(t, clock1, time.Time{})
	second := regNextWait(t, clock2, time.Time{})
	if first == second {
		t.Fatalf("two seeds scheduled the same wait %v", first)
	}
}

// TestRegSettingsChangeAppliesToNextWait checks that reconnect_min and
// reconnect_max changed between failures shape the next wait.
func TestRegSettingsChangeAppliesToNextWait(t *testing.T) {
	settings := newFakeSettings(relayEntry("home", regRefusedAddress, "k1", true))
	c, clock, _ := newTestClient(t, settings, nil)
	c.Start()
	regWaitFailures(t, c, "home", 1)
	first := regNextWait(t, clock, time.Time{})
	regCheckWait(t, first, settings.ReconnectMin())

	settings.SetReconnect(2*time.Second, 10*time.Second)
	clock.Advance(first)
	regWaitFailures(t, c, "home", 2)
	regCheckWait(t, regNextWait(t, clock, clock.Now()), 4*time.Second)
}

// TestRegRefusalLimits checks that USER_LIMIT and UNAVAILABLE refusals show the
// limit detail and wait at reconnect_max, honouring a longer stated wait.
func TestRegRefusalLimits(t *testing.T) {
	cases := []struct {
		name   string
		reason relaypb.RefuseReason
		retry  time.Duration
		base   time.Duration
	}{
		{"user limit", relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT, 0, time.Minute},
		{"user limit with stated wait", relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT, 90 * time.Second, 90 * time.Second},
		{"unavailable", relaypb.RefuseReason_REFUSE_REASON_UNAVAILABLE, 0, time.Minute},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := relaytest.New(t, relaytest.Options{Keys: []string{"k1"}})
			r.RefuseNext(relaytest.KindRegister, tc.reason, tc.retry)
			settings := newFakeSettings(relayEntry("home", r.Addr(), "k1", true))
			c, clock, _ := regNewRelayClient(t, r, settings, nil)
			c.Start()

			regWaitFailures(t, c, "home", 1)
			st := statusOf(t, c, "home")
			if st.State != Registering {
				t.Errorf("state = %v, want registering", st.State)
			}
			if want := "relay refused: limit exceeded"; st.Detail != want {
				t.Errorf("detail = %q, want %q", st.Detail, want)
			}
			regCheckWait(t, regNextWait(t, clock, time.Time{}), tc.base)
		})
	}
}

// TestRegCertificateFailure checks that an unverified relay certificate leaves
// registering with its detail, waits at reconnect_max, and sends no key.
func TestRegCertificateFailure(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{Keys: []string{"k1"}})
	settings := newFakeSettings(relayEntry("home", r.Addr(), "k1", true))
	c, clock, _ := newTestClient(t, settings, nil)
	c.Start()

	legs := r.WaitLegs(t, 1)
	if legs[0].Kind != relaytest.KindNone || legs[0].APIKey != "" {
		t.Errorf("leg = %+v, want a kind-none leg with no key", legs[0])
	}
	regWaitFailures(t, c, "home", 1)
	st := statusOf(t, c, "home")
	if st.State != Registering {
		t.Errorf("state = %v, want registering", st.State)
	}
	if !strings.HasPrefix(st.Detail, "relay certificate could not be verified: ") {
		t.Errorf("detail = %q, want a certificate failure", st.Detail)
	}
	if strings.Contains(st.Detail, "k1") {
		t.Errorf("detail contains the API key: %q", st.Detail)
	}
	regCheckWait(t, regNextWait(t, clock, time.Time{}), settings.ReconnectMax())
}

// TestRegKeyRejectedStops checks that a rejected key stops the record with the
// stop detail and opens no further leg.
func TestRegKeyRejectedStops(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{Keys: []string{"k1"}})
	settings := newFakeSettings(relayEntry("home", r.Addr(), "bad", true))
	c, clock, _ := regNewRelayClient(t, r, settings, nil)
	c.Start()

	st := regWaitState(t, c, "home", RegistrationFailed)
	want := "relay rejected the API key; this relay is not used until its entry in the configuration file changes or the Broker restarts"
	if st.Detail != want {
		t.Errorf("detail = %q, want %q", st.Detail, want)
	}
	if c.AnyRegistered() {
		t.Error("AnyRegistered() = true after a rejected key")
	}
	if c.Usable(r.Addr()) {
		t.Error("Usable() = true after a rejected key")
	}
	regWaitFor(t, "the registration loop to end", func() bool { return clock.Pending() == 0 })
	clock.Advance(90 * time.Second)
	if legs := r.Legs(); len(legs) != 1 {
		t.Errorf("relay saw %d legs after the stop, want 1", len(legs))
	}
	if got := statusOf(t, c, "home").State; got != RegistrationFailed {
		t.Errorf("state = %v after advancing past reconnect_max, want registration failed", got)
	}
}

// TestRegSupersededCurrentLeg checks that Superseded on the current
// registration leg stops the record with the supersession detail.
func TestRegSupersededCurrentLeg(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{Keys: []string{"k1"}})
	settings := newFakeSettings(relayEntry("home", r.Addr(), "k1", true))
	c, clock, identity := regNewRelayClient(t, r, settings, nil)
	c.Start()
	regWaitState(t, c, "home", Registered)
	id, err := relayaddr.ID(r.Addr(), identity.Fingerprint())
	if err != nil {
		t.Fatalf("relayaddr.ID: %v", err)
	}
	if !r.Supersede(id) {
		t.Fatal("the fake relay held no registration to supersede")
	}

	st := regWaitState(t, c, "home", RegistrationFailed)
	want := "registration superseded by another registration under the same identity; this relay is not used until its entry in the configuration file changes or the Broker restarts"
	if st.Detail != want {
		t.Errorf("detail = %q, want %q", st.Detail, want)
	}
	regWaitFor(t, "the registration loop to end", func() bool { return clock.Pending() == 0 })
	clock.Advance(90 * time.Second)
	if legs := r.Legs(); len(legs) != 1 {
		t.Errorf("relay saw %d legs after the supersession, want 1", len(legs))
	}
}

// TestRegSupersededStaleLeg checks that Superseded on a leg the record no
// longer uses changes nothing.
func TestRegSupersededStaleLeg(t *testing.T) {
	settings := newFakeSettings(relayEntry("home", regRefusedAddress, "k1", true))
	c, _, _ := newTestClient(t, settings, nil)
	_, gen, _, ok := c.current("home")
	if !ok {
		t.Fatal("no record named home")
	}
	current := &regCloser{}
	stale := &regCloser{}
	c.registered("home", gen, current)

	if c.superseded("home", gen, stale) {
		t.Error("superseded applied to a leg the record no longer uses")
	}
	if got := statusOf(t, c, "home").State; got != Registered {
		t.Errorf("state = %v after a stale supersession, want registered", got)
	}
	if !c.superseded("home", gen, current) {
		t.Error("superseded did not apply to the current leg")
	}
	if got := statusOf(t, c, "home").State; got != RegistrationFailed {
		t.Errorf("state = %v after the current leg was superseded, want registration failed", got)
	}
}

// TestRegReconfigureAfterStopRegisters checks that a changed key after a stop
// registers at once.
func TestRegReconfigureAfterStopRegisters(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{Keys: []string{"k1"}})
	settings := newFakeSettings(relayEntry("home", r.Addr(), "bad", true))
	c, _, _ := regNewRelayClient(t, r, settings, nil)
	c.Start()
	regWaitState(t, c, "home", RegistrationFailed)

	c.Reconfigure([]config.RelayEntry{relayEntry("home", r.Addr(), "k1", true)})
	regWaitState(t, c, "home", Registered)
	legs := r.Legs()
	if len(legs) < 2 {
		t.Fatalf("relay recorded %d legs after the reconfigure, want 2", len(legs))
	}
	if legs[1].Kind != relaytest.KindRegister || legs[1].APIKey != "k1" {
		t.Errorf("second leg = %+v, want a register leg with k1", legs[1])
	}
}

// TestRegReconfigureLegs checks that turning registration off or removing an
// entry closes its leg, and that turning it on registers again.
func TestRegReconfigureLegs(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{Keys: []string{"k1"}})
	entry := relayEntry("home", r.Addr(), "k1", true)
	settings := newFakeSettings(entry)
	c, _, identity := regNewRelayClient(t, r, settings, nil)
	c.Start()
	regWaitState(t, c, "home", Registered)
	id, err := relayaddr.ID(r.Addr(), identity.Fingerprint())
	if err != nil {
		t.Fatalf("relayaddr.ID: %v", err)
	}
	regWaitFor(t, "the relay to hold the registration", func() bool { return r.Registered(id) })

	off := entry
	off.Register = false
	c.Reconfigure([]config.RelayEntry{off})
	regWaitFor(t, "the relay to see the leg close", func() bool { return !r.Registered(id) })
	if got := statusOf(t, c, "home").State; got != RegistrationOff {
		t.Errorf("state = %v, want registration off", got)
	}

	c.Reconfigure([]config.RelayEntry{entry})
	r.WaitLegs(t, 2)
	regWaitState(t, c, "home", Registered)
	regWaitFor(t, "the relay to hold the registration again", func() bool { return r.Registered(id) })

	c.Reconfigure(nil)
	regWaitFor(t, "the relay to see the entry removed", func() bool { return !r.Registered(id) })
	if states := c.States(); len(states) != 0 {
		t.Errorf("States() returned %d records after removing the entry", len(states))
	}
}

// TestRegOtherRefusalAndSilence checks that an unexpected refusal is
// unreachable with the refusal logged, a 15-second silence is unreachable
// with its detail, and an unexpected answer loses the leg.
func TestRegOtherRefusalAndSilence(t *testing.T) {
	t.Run("bad request", func(t *testing.T) {
		r := relaytest.New(t, relaytest.Options{Keys: []string{"k1"}})
		r.RefuseNext(relaytest.KindRegister, relaypb.RefuseReason_REFUSE_REASON_BAD_REQUEST, 0)
		settings := newFakeSettings(relayEntry("home", r.Addr(), "k1", true))
		logger, captured := newLogCapture()
		c, clock, _ := regNewRelayClient(t, r, settings, func(o *Options) { o.Logger = logger })
		c.Start()

		regWaitFailures(t, c, "home", 1)
		if want := "relay unreachable: the relay refused the request"; statusOf(t, c, "home").Detail != want {
			t.Errorf("detail = %q, want %q", statusOf(t, c, "home").Detail, want)
		}
		regCheckWait(t, regNextWait(t, clock, time.Time{}), settings.ReconnectMin())
		log := captured.String()
		if !strings.Contains(log, "BAD_REQUEST") {
			t.Errorf("log does not name the refusal: %q", log)
		}
		if !strings.Contains(log, "home") {
			t.Errorf("log does not name the relay: %q", log)
		}
		if strings.Contains(log, "k1") {
			t.Errorf("log contains the API key: %q", log)
		}
	})

	t.Run("answer timeout", func(t *testing.T) {
		r := relaytest.New(t, relaytest.Options{Keys: []string{"k1"}})
		r.StallNext(relaytest.KindRegister)
		settings := newFakeSettings(relayEntry("home", r.Addr(), "k1", true))
		c, clock, _ := regNewRelayClient(t, r, settings, nil)
		c.Start()

		r.WaitLegs(t, 1)
		answerAt := testStart.Add(15 * time.Second)
		regWaitFor(t, "the answer timer", func() bool {
			e, ok := clock.Earliest()
			return ok && e.Equal(answerAt)
		})
		clock.Advance(15 * time.Second)
		regWaitFailures(t, c, "home", 1)
		if want := "relay unreachable: no answer from the relay within 15s"; statusOf(t, c, "home").Detail != want {
			t.Errorf("detail = %q, want %q", statusOf(t, c, "home").Detail, want)
		}
		regCheckWait(t, regNextWait(t, clock, clock.Now()), settings.ReconnectMin())
	})

	t.Run("unexpected answer", func(t *testing.T) {
		r := relaytest.New(t, relaytest.Options{Manual: true})
		settings := newFakeSettings(relayEntry("home", r.Addr(), "k1", true))
		c, clock, _ := regNewRelayClient(t, r, settings, nil)
		c.Start()

		manual := r.Next(t)
		if err := manual.VerifyRegistration(); err != nil {
			t.Fatalf("VerifyRegistration: %v", err)
		}
		if err := manual.Send(&relaypb.ServerMessage{Message: &relaypb.ServerMessage_Joined{Joined: &relaypb.Joined{}}}); err != nil {
			t.Fatalf("send Joined: %v", err)
		}
		regWaitFailures(t, c, "home", 1)
		if want := "relay unreachable: unexpected message from the relay"; statusOf(t, c, "home").Detail != want {
			t.Errorf("detail = %q, want %q", statusOf(t, c, "home").Detail, want)
		}
		regCheckWait(t, regNextWait(t, clock, time.Time{}), settings.ReconnectMin())
	})
}

// TestRegJoinOfferHook checks that a join offer on the registered leg calls the
// hook with the entry, generation and join id, and is ignored without a hook.
func TestRegJoinOfferHook(t *testing.T) {
	registeredMessage := &relaypb.ServerMessage{Message: &relaypb.ServerMessage_Registered{Registered: &relaypb.Registered{}}}
	joinOfferMessage := func(id []byte) *relaypb.ServerMessage {
		return &relaypb.ServerMessage{Message: &relaypb.ServerMessage_JoinOffer{JoinOffer: &relaypb.JoinOffer{JoinId: id}}}
	}

	t.Run("hook called", func(t *testing.T) {
		r := relaytest.New(t, relaytest.Options{Manual: true})
		settings := newFakeSettings(relayEntry("home", r.Addr(), "k1", true))
		type offer struct {
			name string
			gen  uint64
			id   []byte
		}
		calls := make(chan offer, 1)
		c, _, _ := regNewRelayClient(t, r, settings, nil)
		c.joinOffer = func(e config.RelayEntry, gen uint64, ctx context.Context, id []byte) {
			calls <- offer{name: e.Name, gen: gen, id: append([]byte(nil), id...)}
		}
		c.Start()
		manual := r.Next(t)
		if err := manual.VerifyRegistration(); err != nil {
			t.Fatalf("VerifyRegistration: %v", err)
		}
		if err := manual.Send(registeredMessage); err != nil {
			t.Fatalf("send Registered: %v", err)
		}
		regWaitState(t, c, "home", Registered)
		_, gen, _, _ := c.current("home")

		joinID := []byte("0123456789abcdef")
		if err := manual.Send(joinOfferMessage(joinID)); err != nil {
			t.Fatalf("send JoinOffer: %v", err)
		}
		select {
		case got := <-calls:
			if got.name != "home" || got.gen != gen || !bytes.Equal(got.id, joinID) {
				t.Errorf("hook called with %+v, want home, generation %d, join id %x", got, gen, joinID)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("the join offer hook was not called")
		}
	})

	t.Run("no hook", func(t *testing.T) {
		r := relaytest.New(t, relaytest.Options{Manual: true})
		settings := newFakeSettings(relayEntry("home", r.Addr(), "k1", true))
		c, clock, _ := regNewRelayClient(t, r, settings, nil)
		c.joinOffer = nil
		c.Start()
		manual := r.Next(t)
		if err := manual.VerifyRegistration(); err != nil {
			t.Fatalf("VerifyRegistration: %v", err)
		}
		if err := manual.Send(registeredMessage); err != nil {
			t.Fatalf("send Registered: %v", err)
		}
		regWaitState(t, c, "home", Registered)
		// The keepalive timer is armed after the record enters registered.
		clock.WaitPending(t, 1)

		if err := manual.Send(joinOfferMessage([]byte("0123456789abcdef"))); err != nil {
			t.Fatalf("send JoinOffer: %v", err)
		}
		clock.Advance(settings.KeepaliveInterval())
		message := manual.Recv(t)
		if message.GetPing() == nil {
			t.Errorf("message after the join offer = %v, want a Ping", message)
		}
	})
}

// TestRegClose checks that Close returns while the loop waits and while it is
// registered, and closes the registration leg.
func TestRegClose(t *testing.T) {
	t.Run("while waiting", func(t *testing.T) {
		settings := newFakeSettings(relayEntry("home", regRefusedAddress, "k1", true))
		c, clock, _ := newTestClient(t, settings, nil)
		c.Start()
		regWaitFailures(t, c, "home", 1)
		regWaitFor(t, "the wait timer", func() bool {
			_, ok := clock.Earliest()
			return ok
		})

		done := make(chan struct{})
		go func() {
			c.Close()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("Close did not return while the loop was waiting")
		}
		if pending := clock.Pending(); pending != 0 {
			t.Errorf("%d timers pending after Close, want 0", pending)
		}
	})

	t.Run("while registered", func(t *testing.T) {
		r := relaytest.New(t, relaytest.Options{Keys: []string{"k1"}})
		settings := newFakeSettings(relayEntry("home", r.Addr(), "k1", true))
		c, _, identity := regNewRelayClient(t, r, settings, nil)
		c.Start()
		regWaitState(t, c, "home", Registered)
		id, err := relayaddr.ID(r.Addr(), identity.Fingerprint())
		if err != nil {
			t.Fatalf("relayaddr.ID: %v", err)
		}
		regWaitFor(t, "the relay to hold the registration", func() bool { return r.Registered(id) })

		done := make(chan struct{})
		go func() {
			c.Close()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("Close did not return while registered")
		}
		regWaitFor(t, "the relay to see the leg close", func() bool { return !r.Registered(id) })
	})
}
