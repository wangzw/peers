package relayclient

import (
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/testkit/relaytest"
	"github.com/wangzw/peers/relayaddr"
	"github.com/wangzw/peers/relayproto"
)

// countRegistrations returns how many registration requests the relay received.
func countRegistrations(r *relaytest.Relay) int {
	n := 0
	for _, req := range r.Requests() {
		if req.Method == "POST" && req.Path == "/v2/registrations" {
			n++
		}
	}
	return n
}

// TestRecordRegisters checks that a record probes, registers and reports
// registered with an empty detail.
func TestRecordRegisters(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	identity := relaytest.NewIdentity(t)
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	var mu sync.Mutex
	calls := 0
	var seen string
	c := newTestClient(t, r, entry, identity, func(relay string) {
		mu.Lock()
		calls++
		seen = relay
		mu.Unlock()
	})
	c.Start()
	waitFor(t, 5*time.Second, "registered", func() bool { return stateOf(c) == Registered })
	st := c.States()[0]
	if st.Detail != "" {
		t.Errorf("detail = %q, want empty", st.Detail)
	}
	if st.RegisteredSince.IsZero() {
		t.Error("RegisteredSince is zero")
	}
	if !c.AnyRegistered() {
		t.Error("AnyRegistered = false")
	}
	if !c.Usable(entry.Address) {
		t.Error("Usable = false for a registered record")
	}
	if c.RegisteredSince(entry.Address).IsZero() {
		t.Error("RegisteredSince(address) is zero")
	}
	mu.Lock()
	n, addr := calls, seen
	mu.Unlock()
	if n != 1 {
		t.Errorf("OnRegistered called %d times, want 1", n)
	}
	if addr != r.Addr() {
		t.Errorf("OnRegistered relay = %q, want %q", addr, r.Addr())
	}
}

// TestRegistrationOffProbes checks that an entry with registration off probes
// and reports registration off with facts.
func TestRegistrationOffProbes(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	identity := relaytest.NewIdentity(t)
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: false}
	c := newTestClient(t, r, entry, identity, nil)
	c.Start()
	waitFor(t, 5*time.Second, "facts", func() bool {
		st := c.States()
		return len(st) == 1 && st[0].Facts != nil
	})
	st := c.States()[0]
	if st.State != RegistrationOff {
		t.Errorf("state = %v, want registration off", st.State)
	}
	if st.Facts.User != "default" {
		t.Errorf("facts user = %q, want default", st.Facts.User)
	}
	if countRegistrations(r) != 0 {
		t.Error("a registration request was sent for an entry with registration off")
	}
}

// TestKeyRefusalHalts checks that a key refusal on the probe halts the record
// with its cause.
func TestKeyRefusalHalts(t *testing.T) {
	key := validKey("a")
	r := relaytest.New(t, relaytest.Options{Users: []relaytest.User{{
		Name: "home", Keys: []relaytest.Key{{ID: "aaaaaaaa", Secret: key, State: relaytest.KeyRevoked}},
	}}})
	identity := relaytest.NewIdentity(t)
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: key, Register: true}
	c := newTestClient(t, r, entry, identity, nil)
	c.Start()
	waitFor(t, 5*time.Second, "registration failed", func() bool { return stateOf(c) == RegistrationFailed })
	st := c.States()[0]
	if !strings.Contains(st.Detail, "the key was revoked") {
		t.Errorf("detail = %q, want the revocation cause", st.Detail)
	}
	if c.Usable(entry.Address) {
		t.Error("Usable = true for a stopped record")
	}
}

// TestStalledStreamRecovers checks that a stream with no event for three
// heartbeat intervals is lost and the record registers again.
func TestStalledStreamRecovers(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{Durations: relaytest.Durations{
		HeartbeatInterval:   5 * time.Second,
		RegistrationTimeout: 10 * time.Second,
	}})
	identity := relaytest.NewIdentity(t)
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := newTestClient(t, r, entry, identity, nil)
	c.Start()
	waitFor(t, 6*time.Second, "registered", func() bool { return stateOf(c) == Registered })
	before := countRegistrations(r)
	r.StallRegistrations()
	waitFor(t, 22*time.Second, "a fresh registration attempt after the loss", func() bool {
		return countRegistrations(r) > before
	})
	waitFor(t, 6*time.Second, "registered again", func() bool { return stateOf(c) == Registered })
}

// TestOnRegisteredCalledAgainAfterRegistrationLoss checks that OnRegistered runs
// a second time, with the entry's address, when a record registers again after
// losing its registration.
func TestOnRegisteredCalledAgainAfterRegistrationLoss(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	identity := relaytest.NewIdentity(t)
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	var mu sync.Mutex
	var calls []string
	c := newTestClient(t, r, entry, identity, func(relay string) {
		mu.Lock()
		calls = append(calls, relay)
		mu.Unlock()
	})
	c.Start()
	waitFor(t, 5*time.Second, "registered", func() bool { return stateOf(c) == Registered })
	mu.Lock()
	n := len(calls)
	mu.Unlock()
	if n != 1 {
		t.Fatalf("OnRegistered called %d times after the first registration, want 1", n)
	}
	r.Restart(t)
	waitFor(t, 10*time.Second, "OnRegistered a second time", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(calls) >= 2
	})
	waitFor(t, 5*time.Second, "registered again", func() bool { return stateOf(c) == Registered })
	mu.Lock()
	got := append([]string(nil), calls...)
	mu.Unlock()
	if len(got) != 2 {
		t.Fatalf("OnRegistered called %d times, want 2", len(got))
	}
	for i, addr := range got {
		if addr != r.Addr() {
			t.Errorf("OnRegistered call %d relay = %q, want the entry address %q", i+1, addr, r.Addr())
		}
	}
}

// TestSupersededHalts checks that a superseded event on the current stream
// halts the record.
func TestSupersededHalts(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	identity := relaytest.NewIdentity(t)
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := newTestClient(t, r, entry, identity, nil)
	c.Start()
	waitFor(t, 5*time.Second, "registered", func() bool { return stateOf(c) == Registered })
	rendezvous, err := relayaddr.ID(entry.Address, identity.Fingerprint())
	if err != nil {
		t.Fatalf("derive the rendezvous id: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if r.Supersede(rendezvous) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	waitFor(t, 5*time.Second, "registration failed", func() bool { return stateOf(c) == RegistrationFailed })
	if detail := c.States()[0].Detail; !strings.Contains(detail, "superseded") {
		t.Errorf("detail = %q, want the supersession text", detail)
	}
}

// TestAddressMismatchStopsRegistration checks that a canonical address other
// than the entry's stops registration but leaves the record usable.
func TestAddressMismatchStopsRegistration(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	r.WrongFormNext("/v2/me", "address", "relay.example.test:443")
	identity := relaytest.NewIdentity(t)
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := newTestClient(t, r, entry, identity, nil)
	c.Start()
	waitFor(t, 5*time.Second, "registration failed", func() bool { return stateOf(c) == RegistrationFailed })
	if detail := c.States()[0].Detail; !strings.Contains(detail, "the two must match") {
		t.Errorf("detail = %q, want the address-mismatch text", detail)
	}
	if !c.Usable(entry.Address) {
		t.Error("Usable = false after only a registration stop")
	}
}

// TestCloseReturns checks that Close returns after the record's goroutines exit.
func TestCloseReturns(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	identity := relaytest.NewIdentity(t)
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := newTestClient(t, r, entry, identity, nil)
	c.Start()
	waitFor(t, 5*time.Second, "registered", func() bool { return stateOf(c) == Registered })
	done := make(chan struct{})
	go func() {
		c.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Close did not return within 10 seconds")
	}
	if len(c.States()) != 0 {
		t.Error("States is not empty after Close")
	}
}

// countMe returns how many GET /v2/me requests the relay received.
func countMe(r *relaytest.Relay) int {
	n := 0
	for _, req := range r.Requests() {
		if req.Method == "GET" && req.Path == "/v2/me" {
			n++
		}
	}
	return n
}

// TestProbeAfterDataConnClose checks that a 4002 close starts a GET /v2/me
// probe. The spliced data connection itself is exercised by the dial and accept
// items; here the close hook is called directly.
func TestProbeAfterDataConnClose(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	identity := relaytest.NewIdentity(t)
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := newTestClient(t, r, entry, identity, nil)
	c.Start()
	waitFor(t, 5*time.Second, "registered", func() bool { return stateOf(c) == Registered })
	before := countMe(r)
	rec := c.find(entry.Address)
	if rec == nil {
		t.Fatal("no record for the entry")
	}
	rec.dataConnClosed(int(relayproto.CloseKeyInvalid))
	waitFor(t, 5*time.Second, "a probe after the 4002 close", func() bool { return countMe(r) > before })
}
