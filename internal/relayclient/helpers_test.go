package relayclient

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/testkit/relaytest"
)

// validKey returns a relay API key of the accepted form.
func validKey(seed string) string {
	filler := "0"
	if seed != "" {
		filler = seed[:1]
	}
	return "prk_" + strings.Repeat(filler, 52)
}

// fakeSettings is a Settings over a fixed set of entries and timings.
type fakeSettings struct {
	relays []config.RelayEntry
	min    time.Duration
	max    time.Duration
	grace  time.Duration
	dial   time.Duration
}

func (f *fakeSettings) Relays() []config.RelayEntry { return f.relays }
func (f *fakeSettings) ReconnectMin() time.Duration { return f.min }
func (f *fakeSettings) ReconnectMax() time.Duration { return f.max }
func (f *fakeSettings) ReconnectGrace() time.Duration {
	return f.grace
}
func (f *fakeSettings) DialTimeout() time.Duration { return f.dial }

// newTestClient builds a Client against the relay with one entry.
func newTestClient(t *testing.T, r *relaytest.Relay, entry config.RelayEntry, identity *relaytest.Identity, onRegistered func(string)) *Client {
	t.Helper()
	settings := &fakeSettings{
		relays: []config.RelayEntry{entry},
		min:    40 * time.Millisecond,
		max:    80 * time.Millisecond,
		grace:  200 * time.Millisecond,
		dial:   2 * time.Second,
	}
	c, err := New(Options{
		Identity:     identity,
		Settings:     settings,
		OnAccepted:   func(net.Conn) {},
		RootCAs:      r.RootCAs(),
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
		OnRegistered: onRegistered,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(c.Close)
	return c
}

// relaytestDialerTag returns the dialer tag the fake relay shows a target for a
// dial from dialerUser to targetUser. relayserver.dialerTag derives it as the
// first 16 HMAC-SHA256 bytes over the two users under the tag key, base64url;
// relaytest supplies that key in its server. Both are unexported, so this
// reproduces the derivation.
func relaytestDialerTag(dialerUser, targetUser string) string {
	var key [32]byte
	copy(key[:], "relaytest-dialer-tag-key")
	h := hmac.New(sha256.New, key[:])
	h.Write([]byte("peers relay dialer tag"))
	h.Write([]byte{0})
	h.Write([]byte(dialerUser))
	h.Write([]byte{0})
	h.Write([]byte(targetUser))
	sum := h.Sum(nil)
	return base64.RawURLEncoding.EncodeToString(sum[:16])
}

// closeOnce returns a function that closes ch on its first call, so a test can
// release a held gate on its success path and again from a cleanup.
func closeOnce(ch chan struct{}) func() {
	var once sync.Once
	return func() { once.Do(func() { close(ch) }) }
}

// waitFor polls cond until it is true or the timeout passes.
func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// stateOf returns the first relay's state.
func stateOf(c *Client) State {
	states := c.States()
	if len(states) == 0 {
		return 0
	}
	return states[0].State
}

// fakeClock is a controllable Clock for tests.
type fakeClock struct {
	mu     sync.Mutex
	now    time.Time
	timers []*fakeTimer
	seq    uint64
}

type fakeTimer struct {
	at      time.Time
	seq     uint64
	fn      func()
	stopped bool
}

func newFakeClock() *fakeClock { return &fakeClock{now: time.Now()} }

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) AfterFunc(d time.Duration, fn func()) func() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if d < 0 {
		d = 0
	}
	t := &fakeTimer{at: c.now.Add(d), fn: fn, seq: c.seq}
	c.seq++
	c.timers = append(c.timers, t)
	return func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		if t.stopped {
			return false
		}
		t.stopped = true
		return true
	}
}

// Advance moves the clock forward and runs every timer now due.
func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	var due []*fakeTimer
	kept := c.timers[:0]
	for _, t := range c.timers {
		if !t.stopped && !t.at.After(c.now) {
			due = append(due, t)
			continue
		}
		kept = append(kept, t)
	}
	c.timers = kept
	c.mu.Unlock()
	for _, t := range due {
		t.fn()
	}
}

// newTestClientWithClock builds a Client against the relay with the given clock
// and OnAccepted.
func newTestClientWithClock(t *testing.T, r *relaytest.Relay, entry config.RelayEntry, identity *relaytest.Identity, onAccepted func(net.Conn), clk Clock) *Client {
	t.Helper()
	if onAccepted == nil {
		onAccepted = func(net.Conn) {}
	}
	settings := &fakeSettings{
		relays: []config.RelayEntry{entry},
		min:    40 * time.Millisecond,
		max:    80 * time.Millisecond,
		grace:  200 * time.Millisecond,
		dial:   2 * time.Second,
	}
	c, err := New(Options{
		Identity:   identity,
		Settings:   settings,
		OnAccepted: onAccepted,
		RootCAs:    r.RootCAs(),
		Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
		Clock:      clk,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(c.Close)
	return c
}
