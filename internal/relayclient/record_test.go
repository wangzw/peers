package relayclient

import (
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/testkit/relaytest"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/pkg/relay/relayproto"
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
	if st.Stopped != StoppedKeyRejected {
		t.Errorf("stopped = %v, want StoppedKeyRejected", st.Stopped)
	}
	if c.Usable(entry.Address) {
		t.Error("Usable = true for a stopped record")
	}
}

// TestKeyRefusalOnRegistrationAttemptHalts checks that a key refusal on the
// registration request, after the probe succeeded, stops the record with the
// stop cause.
func TestKeyRefusalOnRegistrationAttemptHalts(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	r.RefuseNext("/v2/registrations", relayproto.ErrorBody{Error: relayproto.ErrorObject{Code: relayproto.CodeKeyRevoked}})
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := newTestClient(t, r, entry, relaytest.NewIdentity(t), nil)
	c.Start()
	waitFor(t, 5*time.Second, "registration failed", func() bool { return stateOf(c) == RegistrationFailed })
	st := c.States()[0]
	if st.Stopped != StoppedKeyRejected {
		t.Errorf("stopped = %v, want StoppedKeyRejected", st.Stopped)
	}
	if !strings.Contains(st.Detail, "the key was revoked") {
		t.Errorf("detail = %q, want the revocation cause", st.Detail)
	}
}

// TestRegistrationOffKeyRefusalStops checks that a key refusal on the probe of an
// entry with registration off stops the record and reports the stop.
func TestRegistrationOffKeyRefusalStops(t *testing.T) {
	key := validKey("a")
	r := relaytest.New(t, relaytest.Options{Users: []relaytest.User{{
		Name: "home", Keys: []relaytest.Key{{ID: "aaaaaaaa", Secret: key, State: relaytest.KeyRevoked}},
	}}})
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: key, Register: false}
	c := newTestClient(t, r, entry, relaytest.NewIdentity(t), nil)
	c.Start()
	waitFor(t, 5*time.Second, "the stopped off entry", func() bool {
		st := c.States()
		return len(st) == 1 && st[0].Stopped == StoppedKeyRejected
	})
	st := c.States()[0]
	if st.State != RegistrationOff {
		t.Errorf("state = %v, want registration off", st.State)
	}
	if !strings.Contains(st.Detail, "the key was revoked") {
		t.Errorf("detail = %q, want the revocation cause", st.Detail)
	}
}

// TestUnreachableRelayIsNotStopped checks that a relay that cannot be reached
// keeps retrying without reporting a stop.
func TestUnreachableRelayIsNotStopped(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	entry := config.RelayEntry{Name: "home", Address: "127.0.0.1:1", APIKey: validKey("a"), Register: true}
	c := newTestClient(t, r, entry, relaytest.NewIdentity(t), nil)
	c.Start()
	waitFor(t, 10*time.Second, "a failed attempt that keeps retrying", func() bool {
		st := c.States()
		return len(st) == 1 && st[0].State == Registering && st[0].Detail != ""
	})
	if st := c.States()[0]; st.Stopped != NotStopped {
		t.Errorf("stopped = %v, want NotStopped for an unreachable relay", st.Stopped)
	}
}

// TestStalledStreamRecovers checks that a stream with no event for three
// heartbeat intervals is lost and the record registers again.
func TestStalledStreamRecovers(t *testing.T) {
	const heartbeat = 5 * time.Second
	r := relaytest.New(t, relaytest.Options{Durations: relaytest.Durations{
		HeartbeatInterval:   heartbeat,
		RegistrationTimeout: 10 * time.Second,
	}})
	identity := relaytest.NewIdentity(t)
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := newTestClient(t, r, entry, identity, nil)
	c.Start()
	waitFor(t, 6*time.Second, "registered", func() bool { return stateOf(c) == Registered })
	before := countRegistrations(r)
	// The record loses the registration after three silent intervals, waits, and
	// opens a new registration within one registration timeout; the margin covers
	// the polling and the new registration.
	budget := 3*heartbeat + registrationTimeout + 3*time.Second
	r.StallRegistrations()
	waitFor(t, budget, "a fresh registration attempt after the loss", func() bool {
		return countRegistrations(r) > before
	})
	waitFor(t, budget, "registered again", func() bool { return stateOf(c) == Registered })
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
	if stopped := c.States()[0].Stopped; stopped != StoppedSuperseded {
		t.Errorf("stopped = %v, want StoppedSuperseded", stopped)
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
	if stopped := c.States()[0].Stopped; stopped != NotStopped {
		t.Errorf("stopped = %v, want NotStopped for an address mismatch", stopped)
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

// TestStatesUsageIsCopied checks that a State's usage shares no pointer with
// the record: mutating a returned value leaves the next States unchanged.
func TestStatesUsageIsCopied(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := newTestClient(t, r, entry, relaytest.NewIdentity(t), nil)
	c.Start()
	waitFor(t, 5*time.Second, "registered", func() bool { return stateOf(c) == Registered })
	rec := c.find(entry.Address)
	if rec == nil {
		t.Fatal("no record for the entry")
	}
	rec.mu.Lock()
	hasFacts := rec.facts != nil
	rec.mu.Unlock()
	if !hasFacts {
		t.Fatal("the registered record has no facts")
	}
	used := int64(7)
	resets := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	wantUsed, wantResets := used, resets
	rec.mu.Lock()
	rec.facts.Usage.QuotaUsed = &used
	rec.facts.Usage.QuotaResetsAt = &resets
	rec.mu.Unlock()

	first := c.States()[0]
	if first.Facts == nil || first.Facts.Usage.QuotaUsed == nil || first.Facts.Usage.QuotaResetsAt == nil {
		t.Fatal("the first state lacks the usage pointers")
	}
	*first.Facts.Usage.QuotaUsed = 999
	*first.Facts.Usage.QuotaResetsAt = resets.Add(time.Hour)

	second := c.States()[0]
	if second.Facts == nil || second.Facts.Usage.QuotaUsed == nil || second.Facts.Usage.QuotaResetsAt == nil {
		t.Fatal("the second state lacks the usage pointers")
	}
	if *second.Facts.Usage.QuotaUsed != wantUsed {
		t.Errorf("quota used = %d after mutating a state, want %d", *second.Facts.Usage.QuotaUsed, wantUsed)
	}
	if !second.Facts.Usage.QuotaResetsAt.Equal(wantResets) {
		t.Errorf("quota resets at = %v after mutating a state, want %v", *second.Facts.Usage.QuotaResetsAt, wantResets)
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
