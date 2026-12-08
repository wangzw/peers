package relayclient

import (
	"net"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/testkit/relaytest"
	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// attemptCounter records the times handed to OnAttemptWait.
type attemptCounter struct {
	mu    sync.Mutex
	times []time.Time
}

func (c *attemptCounter) add(when time.Time) {
	c.mu.Lock()
	c.times = append(c.times, when)
	c.mu.Unlock()
}

func (c *attemptCounter) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.times)
}

// TestOnAttemptWaitCountsEachRegistrationAttempt checks that the hook fires once
// per registration attempt and not for a probe wait or a registration-off wait.
func TestOnAttemptWaitCountsEachRegistrationAttempt(t *testing.T) {
	settings := func(e config.RelayEntry) *fakeSettings {
		return &fakeSettings{relays: []config.RelayEntry{e}, min: 40 * time.Millisecond, max: 80 * time.Millisecond, grace: 200 * time.Millisecond, dial: 2 * time.Second}
	}

	t.Run("matches the registration attempts", func(t *testing.T) {
		r := relaytest.New(t, relaytest.Options{})
		refusal := relayproto.ErrorBody{Error: relayproto.ErrorObject{Code: relayproto.CodeUserLimit, Limit: relayproto.LimitRegistrations}}
		r.RefuseNext("/v2/nonces", refusal)
		r.RefuseNext("/v2/nonces", refusal)
		counter := &attemptCounter{}
		c, err := New(Options{
			Identity:      relaytest.NewIdentity(t),
			Settings:      settings(config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}),
			OnAccepted:    func(net.Conn) {},
			RootCAs:       r.RootCAs(),
			OnAttemptWait: counter.add,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		t.Cleanup(c.Close)
		c.Start()
		waitFor(t, 6*time.Second, "registered after the refused nonces", func() bool { return stateOf(c) == Registered })
		attempts := countPath(r, "POST", "/v2/nonces")
		waitFor(t, 3*time.Second, "one hook call per registration attempt", func() bool {
			return counter.count() == attempts
		})
		if attempts < 3 {
			t.Fatalf("registration attempts = %d, want at least the two refusals and the success", attempts)
		}
	})

	t.Run("no call for a probe wait", func(t *testing.T) {
		r := relaytest.New(t, relaytest.Options{})
		refusal := relayproto.ErrorBody{Error: relayproto.ErrorObject{Code: relayproto.CodeUserLimit, Limit: relayproto.LimitRegistrations}}
		for i := 0; i < 30; i++ {
			r.RefuseNext("/v2/me", refusal)
		}
		counter := &attemptCounter{}
		c, err := New(Options{
			Identity:      relaytest.NewIdentity(t),
			Settings:      settings(config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}),
			OnAccepted:    func(net.Conn) {},
			RootCAs:       r.RootCAs(),
			OnAttemptWait: counter.add,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		t.Cleanup(c.Close)
		c.Start()
		waitFor(t, 3*time.Second, "several refused probes", func() bool { return countPath(r, "GET", "/v2/me") >= 3 })
		if got := counter.count(); got != 0 {
			t.Fatalf("OnAttemptWait fired %d times for probe waits", got)
		}
	})

	t.Run("no call for a registration-off wait", func(t *testing.T) {
		r := relaytest.New(t, relaytest.Options{})
		counter := &attemptCounter{}
		c, err := New(Options{
			Identity:      relaytest.NewIdentity(t),
			Settings:      settings(config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: false}),
			OnAccepted:    func(net.Conn) {},
			RootCAs:       r.RootCAs(),
			OnAttemptWait: counter.add,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		t.Cleanup(c.Close)
		c.Start()
		waitFor(t, 5*time.Second, "facts", func() bool {
			st := c.States()
			return len(st) == 1 && st[0].Facts != nil
		})
		time.Sleep(300 * time.Millisecond)
		if got := counter.count(); got != 0 {
			t.Fatalf("OnAttemptWait fired %d times for a probe-only record", got)
		}
	})
}
