package relayclient

import (
	"io"
	"log/slog"
	"net"
	"strings"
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
