package relayclient

import (
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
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
	t.Parallel()
	const heartbeat = 5 * time.Second
	clk := relaytest.NewClock(time.Now())
	r := relaytest.New(t, relaytest.Options{Clock: clk, Durations: relaytest.Durations{
		HeartbeatInterval: heartbeat,
		// Longer than the silence deadline, so only the silence rule can end the
		// stalled registration.
		RegistrationTimeout: 60 * time.Second,
	}})
	identity := relaytest.NewIdentity(t)
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := newTestClientWithClock(t, r, entry, identity, nil, clk)
	armed := watchLiveArmed(c)
	c.Start()
	waitFor(t, 6*time.Second, "registered", func() bool { return stateOf(c) == Registered })
	waitLiveArmed(t, armed)
	before := countRegistrations(r)
	// The record loses the registration three silent intervals after its last
	// event; advance to one second past that deadline. The wait before the next
	// attempt is a shorter timer armed after the loss, so the poll below advances
	// the clock until that attempt is armed.
	r.StallRegistrations()
	clk.Advance(3*heartbeat + time.Second)
	waitFor(t, 3*time.Second, "the registration loss after three silent intervals", func() bool {
		return stateOf(c) != Registered
	})
	waitFor(t, 3*time.Second, "a fresh registration attempt after the loss", func() bool {
		clk.Advance(200 * time.Millisecond)
		return countRegistrations(r) > before
	})
	waitFor(t, 3*time.Second, "registered again", func() bool { return stateOf(c) == Registered })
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

// TestAddressMismatchDetailShowsTheStartupOption checks that a client whose
// entries came from startup options shows the startup-option mismatch detail in
// the registration-failed status, and that the zero value keeps the
// configuration-file detail.
func TestAddressMismatchDetailShowsTheStartupOption(t *testing.T) {
	tests := []struct {
		name   string
		source EntrySource
		want   string
	}{
		{"startup option", EntryFromStartupOption, "check that relay.example.test is the relay you intend, and only then change the address in its --relay option and restart the session" + replacementEnd},
		{"config file", EntryFromConfigFile, "check that relay.example.test is the relay you intend, and only then change the entry with peers relay change home --address relay.example.test"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := relaytest.New(t, relaytest.Options{})
			r.WrongFormNext("/v2/me", "address", "relay.example.test:443")
			identity := relaytest.NewIdentity(t)
			entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
			c := newTestClientWithSource(t, r, entry, identity, nil, tt.source)
			c.Start()
			waitFor(t, 5*time.Second, "registration failed", func() bool { return stateOf(c) == RegistrationFailed })
			if detail := c.States()[0].Detail; !strings.Contains(detail, tt.want) {
				t.Errorf("detail = %q, want %q", detail, tt.want)
			}
		})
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

// newClientFor builds a Client against entry with the given roots, settings,
// clock and logger.
func newClientFor(t *testing.T, entry config.RelayEntry, roots *x509.CertPool, identity *relaytest.Identity, settings *fakeSettings, clk Clock, logger *slog.Logger) *Client {
	t.Helper()
	if settings == nil {
		settings = fastSettings()
	}
	settings.relays = []config.RelayEntry{entry}
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	c, err := New(Options{
		Identity:   identity,
		Settings:   settings,
		OnAccepted: func(net.Conn, Purpose) {},
		RootCAs:    roots,
		Clock:      clk,
		Logger:     logger,
		LookupEnv:  emptyEnv,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(c.Close)
	return c
}

// emptyEnv reports no environment variable, so a proxy variable set on the
// machine running the tests changes no result.
func emptyEnv(string) (string, bool) { return "", false }

// fastSettings returns the fast timings the tests use.
func fastSettings() *fakeSettings {
	return &fakeSettings{min: 40 * time.Millisecond, max: 80 * time.Millisecond, grace: 200 * time.Millisecond, dial: 2 * time.Second}
}

const (
	registrationsRoute = "/v2/registrations"
	keepaliveRoute     = "/v2/registrations/{registration_id}/keepalive"
)

// registerOnce starts c and waits for the relay to report registered.
func registerOnce(t *testing.T, c *Client) {
	t.Helper()
	c.Start()
	waitFor(t, 6*time.Second, "registered", func() bool { return stateOf(c) == Registered })
}

// countRoute counts received requests with the method whose path ends in suffix.
func countRoute(r *relaytest.Relay, method, suffix string) int {
	n := 0
	for _, req := range r.Requests() {
		if req.Method == method && strings.HasSuffix(req.Path, suffix) {
			n++
		}
	}
	return n
}

// TestNonceInvalidTwiceFailsAttempt checks that two nonce_invalid registration
// answers fail the attempt with a wait instead of retrying for ever.
func TestNonceInvalidTwiceFailsAttempt(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	body := relayproto.ErrorBody{Error: relayproto.ErrorObject{Code: relayproto.CodeNonceInvalid}}
	r.RefuseNext(registrationsRoute, body)
	r.RefuseNext(registrationsRoute, body)
	clk := newFakeClock()
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := newTestClientWithClock(t, r, entry, relaytest.NewIdentity(t), nil, clk)
	c.Start()
	waitFor(t, 3*time.Second, "a failure detail after two nonce_invalid answers", func() bool {
		st := c.States()
		return len(st) == 1 && strings.Contains(st[0].Detail, "nonce_invalid") && !st[0].NextAttempt.IsZero()
	})
}

// TestFirstEventNotRegistered checks that a 200 event stream whose first event is
// not registered fails the attempt as a protocol error.
func TestFirstEventNotRegistered(t *testing.T) {
	const nonce = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA" // 32 zero bytes, base64url
	handler := http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case relayproto.PathMe:
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(relayproto.MeResponse{
				Address: req.Host, User: "home", KeyID: "aaaaaaaa",
				Limits: relayproto.MeLimits{QuotaPeriod: relayproto.QuotaPeriodMonth},
			})
		case relayproto.PathNonces:
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(relayproto.NonceResponse{Nonce: nonce, ExpiresInMS: 30000})
		case relayproto.PathRegistrations:
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = fmt.Fprint(w, "event: heartbeat\ndata: {\"time\":\"2026-01-01T00:00:00Z\"}\n\n")
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			<-req.Context().Done()
		}
	})
	srv := startRelayServer(t, handler)
	clk := newFakeClock()
	entry := config.RelayEntry{Name: "home", Address: srv.addr, APIKey: validKey("a"), Register: true}
	c := newClientFor(t, entry, srv.roots, relaytest.NewIdentity(t), fastSettings(), clk, nil)
	c.Start()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		st := c.States()
		if len(st) == 1 && strings.Contains(st[0].Detail, "first event was not registered") {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("detail = %q, want the first-event protocol error", c.States()[0].Detail)
}

// TestKeepaliveRegistrationNotFoundLosesRegistration checks that a keepalive
// answered registration_not_found ends the registration and a new attempt
// follows.
func TestKeepaliveRegistrationNotFoundLosesRegistration(t *testing.T) {
	t.Parallel()
	r := relaytest.New(t, relaytest.Options{Durations: relaytest.Durations{
		HeartbeatInterval:   5 * time.Second,
		RegistrationTimeout: 10 * time.Second,
	}})
	clk := newFakeClock()
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := newTestClientWithClock(t, r, entry, relaytest.NewIdentity(t), nil, clk)
	armed := watchLiveArmed(c)
	registerOnce(t, c)
	waitLiveArmed(t, armed)
	r.RefuseNext(keepaliveRoute, relayproto.ErrorBody{Error: relayproto.ErrorObject{Code: relayproto.CodeRegistrationNotFound}})
	// The next heartbeat starts the keepalive the relay answers with the loss.
	clk.Advance(5 * time.Second)
	waitFor(t, 3*time.Second, "the registration to be lost", func() bool { return stateOf(c) == Registering })
	before := countRoute(r, "POST", "/registrations")
	clk.Advance(200 * time.Millisecond)
	waitFor(t, 3*time.Second, "a new registration attempt", func() bool { return countRoute(r, "POST", "/registrations") > before })
}

// TestKeepaliveKeyRefusalHalts checks that a keepalive answered with a key
// refusal halts the record with that cause.
func TestKeepaliveKeyRefusalHalts(t *testing.T) {
	t.Parallel()
	r := relaytest.New(t, relaytest.Options{Durations: relaytest.Durations{
		HeartbeatInterval:   5 * time.Second,
		RegistrationTimeout: 60 * time.Second,
	}})
	clk := newFakeClock()
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := newTestClientWithClock(t, r, entry, relaytest.NewIdentity(t), nil, clk)
	armed := watchLiveArmed(c)
	registerOnce(t, c)
	waitLiveArmed(t, armed)
	r.RefuseNext(keepaliveRoute, relayproto.ErrorBody{Error: relayproto.ErrorObject{Code: relayproto.CodeKeyRevoked}})
	clk.Advance(5 * time.Second)
	waitFor(t, 3*time.Second, "the halt from the refused keepalive", func() bool { return stateOf(c) == RegistrationFailed })
	if detail := c.States()[0].Detail; !strings.Contains(detail, "the key was revoked") {
		t.Errorf("detail = %q, want the revocation cause", detail)
	}
}

// TestClosingEventLosesRegistration checks that a closing event ends the
// registration as a loss and a new attempt follows.
func TestClosingEventLosesRegistration(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	clk := newFakeClock()
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := newTestClientWithClock(t, r, entry, relaytest.NewIdentity(t), nil, clk)
	registerOnce(t, c)
	if !r.InjectEvent(relayproto.EventClosing, relayproto.Closing{Reason: relayproto.ReasonRelayStopping}) {
		t.Fatal("no open stream to inject the closing event on")
	}
	waitFor(t, 3*time.Second, "the registration loss", func() bool { return stateOf(c) == Registering })
	before := countRoute(r, "POST", "/registrations")
	clk.Advance(200 * time.Millisecond)
	waitFor(t, 4*time.Second, "a new registration attempt", func() bool { return countRoute(r, "POST", "/registrations") > before })
}

// TestStreamLineOverLimit checks that an event line over 8 KiB ends the stream
// as a protocol error.
func TestStreamLineOverLimit(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	r.OversizeLineNext(9000)
	clk := newFakeClock()
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := newTestClientWithClock(t, r, entry, relaytest.NewIdentity(t), nil, clk)
	c.Start()
	waitFor(t, 4*time.Second, "a protocol-error loss from the oversize line", func() bool {
		st := c.States()
		return len(st) == 1 && strings.Contains(st[0].Detail, "protocol error (line)")
	})
}

// TestStreamWrongFormEventValue checks that an event whose value fails its form
// ends the stream.
func TestStreamWrongFormEventValue(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	r.WrongFormNext(registrationsRoute, "heartbeat.time", 12345)
	clk := newFakeClock()
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := newTestClientWithClock(t, r, entry, relaytest.NewIdentity(t), nil, clk)
	registerOnce(t, c)
	if !r.InjectEvent(relayproto.EventHeartbeat, relayproto.Heartbeat{Time: time.Now().UTC()}) {
		t.Fatal("no open stream to inject the heartbeat on")
	}
	waitFor(t, 3*time.Second, "a protocol-error loss from the wrong-form event", func() bool {
		st := c.States()
		return len(st) == 1 && strings.Contains(st[0].Detail, "protocol error")
	})
}

// TestStatedWaitShowsInDetailAndStatus checks that a relay-stated wait appears in
// the detail and in Status.
func TestStatedWaitShowsInDetailAndStatus(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	retry := int64(3000)
	r.RefuseNext("/v2/nonces", relayproto.ErrorBody{Error: relayproto.ErrorObject{
		Code: relayproto.CodeUserLimit, Limit: relayproto.LimitRegistrations, RetryAfterMS: &retry,
	}})
	clk := newFakeClock()
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := newTestClientWithClock(t, r, entry, relaytest.NewIdentity(t), nil, clk)
	c.Start()
	waitFor(t, 3*time.Second, "a stated wait in the detail", func() bool {
		st := c.States()
		if len(st) != 1 {
			return false
		}
		return strings.Contains(st[0].Detail, "the relay asked to wait until") &&
			strings.Contains(st[0].Detail, "next attempt at") &&
			!st[0].RelayAsked.IsZero() && !st[0].NextAttempt.IsZero()
	})
}

// TestDialRefusedSetsNoticeAndRateLimitsWarn checks that dial_refused sets the
// notice and writes at most one Warn line a minute, counting the suppressed
// lines.
func TestDialRefusedSetsNoticeAndRateLimitsWarn(t *testing.T) {
	// A long heartbeat keeps the two-minute clock advance well inside the
	// client's three-heartbeat silence window, so only the log limit is tested.
	r := relaytest.New(t, relaytest.Options{Durations: relaytest.Durations{
		HeartbeatInterval:   60 * time.Second,
		RegistrationTimeout: 10 * time.Minute,
	}})
	logs := &lockedBuffer{}
	clk := newFakeClock()
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := newClientFor(t, entry, r.RootCAs(), relaytest.NewIdentity(t), fastSettings(), clk,
		slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelWarn})))
	registerOnce(t, c)
	refuse := func() {
		t.Helper()
		if !r.InjectEvent(relayproto.EventDialRefused, relayproto.DialRefused{
			Limit: relayproto.LimitRelayedConnections, DialerTag: strings.Repeat("A", 22),
		}) {
			t.Fatalf("no open stream to inject dial_refused on")
		}
	}
	for i := 0; i < 3; i++ {
		refuse()
	}
	waitFor(t, 3*time.Second, "the notice", func() bool {
		st := c.States()
		return len(st) == 1 && strings.Contains(st[0].Notice, "a dial to this Broker was refused")
	})
	waitFor(t, 3*time.Second, "one Warn line", func() bool {
		return strings.Count(logs.String(), "dial to this Broker was refused") == 1
	})
	// Wait until the stream reader has processed the other two refusals and
	// counted them as suppressed, so advancing the clock cannot turn them into
	// lines of their own.
	rec := c.find(entry.Address)
	waitFor(t, 3*time.Second, "the two suppressed refusals", func() bool {
		rec.mu.Lock()
		defer rec.mu.Unlock()
		lim := rec.logLimits["dial_refused"]
		return lim != nil && lim.suppressed == 2
	})
	// The next line after the minute carries the suppressed count.
	clk.Advance(2 * time.Minute)
	refuse()
	waitFor(t, 3*time.Second, "the suppressed count on the next line", func() bool {
		return strings.Count(logs.String(), "dial to this Broker was refused") == 2 &&
			strings.Contains(logs.String(), "2 similar lines suppressed")
	})
}

// TestDialRefusedNoticeKeptForOneHour checks that a dial_refused notice names
// the event's time, stays for exactly one hour after the latest refusal, and
// starts that hour again at a second refusal within it (REQ-broker-config-137).
func TestDialRefusedNoticeKeptForOneHour(t *testing.T) {
	// A long heartbeat keeps the client's three-heartbeat silence window well
	// past the advance the second case makes, so its second refusal lands on
	// the first stream.
	newNoticeClient := func(t *testing.T, clk *fakeClock) (*relaytest.Relay, *Client) {
		t.Helper()
		r := relaytest.New(t, relaytest.Options{Durations: relaytest.Durations{
			HeartbeatInterval:   60 * time.Second,
			RegistrationTimeout: 10 * time.Minute,
		}})
		entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
		c := newClientFor(t, entry, r.RootCAs(), relaytest.NewIdentity(t), fastSettings(), clk, nil)
		registerOnce(t, c)
		return r, c
	}
	refuse := func(t *testing.T, r *relaytest.Relay) {
		t.Helper()
		if !r.InjectEvent(relayproto.EventDialRefused, relayproto.DialRefused{
			Limit: relayproto.LimitRelayedConnections, DialerTag: strings.Repeat("A", 22),
		}) {
			t.Fatalf("no open stream to inject dial_refused on")
		}
	}
	// notice returns the single relay's notice; a record count other than one
	// fails rather than reading as an empty notice.
	notice := func(t *testing.T, c *Client) string {
		t.Helper()
		st := c.States()
		if len(st) != 1 {
			t.Fatalf("States() returned %d records, want 1", len(st))
		}
		return st[0].Notice
	}

	t.Run("the hour runs from the refusal", func(t *testing.T) {
		clk := newFakeClock()
		r, c := newNoticeClient(t, clk)
		at := clk.Now()
		want := noticeText(at, relayproto.LimitRelayedConnections)
		refuse(t, r)
		waitFor(t, 3*time.Second, "the notice", func() bool { return notice(t, c) == want })

		// A heartbeat a minute after the refusal makes the record's latest
		// event newer than the refusal; the hour must still run from the
		// refusal, not from that later event.
		clk.Advance(time.Minute)
		beat := clk.Now()
		rec := c.find(r.Addr())
		// The event's time must be UTC: the protocol decoder rejects an offset.
		if !r.InjectEvent(relayproto.EventHeartbeat, relayproto.Heartbeat{Time: beat.UTC()}) {
			t.Fatalf("no open stream to inject the heartbeat on")
		}
		waitFor(t, 3*time.Second, "the heartbeat to become the latest event", func() bool {
			rec.mu.Lock()
			defer rec.mu.Unlock()
			return rec.lastEvent.Equal(beat)
		})

		clk.Advance(time.Hour - time.Minute)
		if got := notice(t, c); got != want {
			t.Fatalf("notice one hour after the refusal = %q, want %q", got, want)
		}
		clk.Advance(time.Second)
		if got := notice(t, c); got != "" {
			t.Fatalf("notice one second past the hour = %q, want empty", got)
		}
	})

	t.Run("a second refusal restarts the hour", func(t *testing.T) {
		clk := newFakeClock()
		r, c := newNoticeClient(t, clk)
		first := clk.Now()
		refuse(t, r)
		waitFor(t, 3*time.Second, "the first notice", func() bool {
			return notice(t, c) == noticeText(first, relayproto.LimitRelayedConnections)
		})

		// Stay inside the silence window so the first stream carries the
		// second refusal.
		clk.Advance(90 * time.Second)
		second := clk.Now()
		refuse(t, r)
		want := noticeText(second, relayproto.LimitRelayedConnections)
		waitFor(t, 3*time.Second, "the second notice", func() bool { return notice(t, c) == want })

		// One hour after the second refusal is past one hour after the first,
		// so a notice still shown here restarted with the second.
		clk.Advance(time.Hour)
		if got := notice(t, c); got != want {
			t.Fatalf("notice one hour after the second refusal = %q, want %q", got, want)
		}
		clk.Advance(time.Second)
		if got := notice(t, c); got != "" {
			t.Fatalf("notice one second past the second hour = %q, want empty", got)
		}
	})
}

// TestReconfigureChangedEntryResumesHalted checks that a changed entry resumes a
// halted record.
func TestReconfigureChangedEntryResumesHalted(t *testing.T) {
	keyA, keyB := validKey("a"), validKey("b")
	r := relaytest.New(t, relaytest.Options{Users: []relaytest.User{{
		Name: "home",
		Keys: []relaytest.Key{
			{ID: "aaaaaaaa", Secret: keyA, State: relaytest.KeyRevoked},
			{ID: "bbbbbbbb", Secret: keyB, State: relaytest.KeyValid},
		},
	}}})
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: keyA, Register: true}
	c := newTestClient(t, r, entry, relaytest.NewIdentity(t), nil)
	c.Start()
	waitFor(t, 5*time.Second, "registration failed from the revoked key", func() bool { return stateOf(c) == RegistrationFailed })
	changed := entry
	changed.APIKey = keyB
	c.Reconfigure([]config.RelayEntry{changed})
	waitFor(t, 6*time.Second, "registered after the entry changed", func() bool { return stateOf(c) == Registered })
}

// TestAddressMismatchFromRegistration checks that an address_mismatch refusal of
// the registration sets the registration stop with its detail.
func TestAddressMismatchFromRegistration(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	r.RefuseNext(registrationsRoute, relayproto.ErrorBody{Error: relayproto.ErrorObject{
		Code: relayproto.CodeAddressMismatch, CanonicalAddress: "relay.example.test:443",
	}})
	clk := newFakeClock()
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := newTestClientWithClock(t, r, entry, relaytest.NewIdentity(t), nil, clk)
	c.Start()
	waitFor(t, 3*time.Second, "the registration stop", func() bool {
		st := c.States()
		return len(st) == 1 && st[0].State == RegistrationFailed &&
			strings.Contains(st[0].Detail, "the two must match") &&
			strings.Contains(st[0].Detail, "address is relay.example.test;")
	})
}

// TestSilenceDetectedAtThreeHeartbeats checks that a registration with no event
// is lost when three heartbeat intervals pass, not up to four: the fake clock
// advances just past three intervals and the loss follows at once.
func TestSilenceDetectedAtThreeHeartbeats(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{Durations: relaytest.Durations{
		HeartbeatInterval:   5 * time.Second,
		RegistrationTimeout: 60 * time.Second,
	}})
	clk := newFakeClock()
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := newTestClientWithClock(t, r, entry, relaytest.NewIdentity(t), nil, clk)
	armed := watchLiveArmed(c)
	registerOnce(t, c)
	waitLiveArmed(t, armed)
	clk.Advance(16 * time.Second)
	waitFor(t, 1500*time.Millisecond, "the registration loss at three heartbeats", func() bool {
		return stateOf(c) != Registered
	})
}

// TestHeldKeepaliveDoesNotDelaySilence checks that a keepalive whose answer is
// held cannot park the live loop: with the stream stalled as in the end-to-end
// test, so only the silence rule can declare the loss, three heartbeat
// intervals after the last event the registration is lost even while a
// keepalive is in flight.
func TestHeldKeepaliveDoesNotDelaySilence(t *testing.T) {
	t.Parallel()
	const heartbeat = 5 * time.Second
	clk := relaytest.NewClock(time.Now())
	r := relaytest.New(t, relaytest.Options{Clock: clk, Durations: relaytest.Durations{
		HeartbeatInterval:   heartbeat,
		RegistrationTimeout: 60 * time.Second,
	}})
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := newTestClientWithClock(t, r, entry, relaytest.NewIdentity(t), nil, clk)
	armed := watchLiveArmed(c)
	registerOnce(t, c)
	waitLiveArmed(t, armed)

	// The first keepalive proves the registration live; then stall the stream,
	// as the end-to-end test does, so no heartbeat event can move the silence
	// deadline and only the rule under test can declare the loss. Waiting for
	// the heartbeat that comes with the same advance puts the last stream event
	// at the clock's current reading.
	clk.Advance(heartbeat)
	waitFor(t, time.Second, "the first keepalive", func() bool {
		return countRoute(r, "POST", "/keepalive") > 0
	})
	rec := c.find(entry.Address)
	waitFor(t, time.Second, "the heartbeat at the client", func() bool {
		rec.mu.Lock()
		defer rec.mu.Unlock()
		return !rec.lastEvent.Before(clk.Now())
	})
	r.StallRegistrations()

	release := r.HoldNextKeepaliveAnswer()
	t.Cleanup(release)
	clk.Advance(heartbeat)
	waitFor(t, time.Second, "the held keepalive", func() bool {
		return countRoute(r, "POST", "/keepalive") >= 2
	})

	// The silence deadline is three heartbeats after the last event at T+5, so
	// advance to one second past it, as the test did with a real-time wait.
	clk.Advance(2*heartbeat + time.Second)
	waitFor(t, time.Second, "the loss after three heartbeats with a keepalive in flight", func() bool {
		return stateOf(c) != Registered
	})
}

// TestKeyInvalidOnStreamHalts checks that a key_invalid event on the stream
// halts the record and stops its keepalives and registrations.
func TestKeyInvalidOnStreamHalts(t *testing.T) {
	t.Parallel()
	const heartbeat = 5 * time.Second
	clk := relaytest.NewClock(time.Now())
	r := relaytest.New(t, relaytest.Options{Clock: clk, Durations: relaytest.Durations{
		HeartbeatInterval:   heartbeat,
		RegistrationTimeout: 60 * time.Second,
	}})
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := newTestClientWithClock(t, r, entry, relaytest.NewIdentity(t), nil, clk)
	armed := watchLiveArmed(c)
	registerOnce(t, c)
	waitLiveArmed(t, armed)
	// A keepalive before the event proves the interval below covers one.
	clk.Advance(heartbeat)
	waitFor(t, time.Second, "a keepalive before the event", func() bool {
		return countRoute(r, "POST", "/keepalive") > 0
	})
	// Inject key_invalid without revoking the key at the engine, so only the
	// stream arm can halt the record.
	before := len(r.Requests())
	if !r.InjectEvent(relayproto.EventKeyInvalid, relayproto.KeyInvalid{Code: relayproto.CodeKeyRevoked}) {
		t.Fatal("no open stream to inject key_invalid on")
	}
	waitFor(t, 5*time.Second, "the halt from key_invalid", func() bool { return stateOf(c) == RegistrationFailed })
	if detail := c.States()[0].Detail; !strings.Contains(detail, "the key was revoked") {
		t.Errorf("detail = %q, want the revocation cause", detail)
	}
	clk.Advance(heartbeat + time.Second)
	time.Sleep(time.Second)
	for _, req := range r.Requests()[before:] {
		if req.Method == "POST" && strings.HasSuffix(req.Path, "/keepalive") {
			t.Fatalf("a keepalive reached the relay after the key_invalid event")
		}
		if req.Method == "POST" && req.Path == registrationsRoute {
			t.Fatalf("a registration reached the relay after the key_invalid event")
		}
	}
}

// TestLaterRegisteredEventIsProtocolError checks that a second registered event
// on a live stream ends the attempt as a protocol error instead of being
// ignored. A fake clock keeps the record from registering again, so the loss
// stays visible in the detail.
func TestLaterRegisteredEventIsProtocolError(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	clk := newFakeClock()
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := newTestClientWithClock(t, r, entry, relaytest.NewIdentity(t), nil, clk)
	registerOnce(t, c)
	if !r.InjectEvent(relayproto.EventRegistered, relayproto.Registered{
		RegistrationID:        "AAAAAAAAAAAAAAAAAAAAAA",
		RendezvousID:          "0123456789abcdefghjkmnpqrstvwxyz",
		Address:               r.Addr(),
		HeartbeatIntervalMS:   15000,
		RegistrationTimeoutMS: 45000,
	}) {
		t.Fatal("no open stream to inject a registered event on")
	}
	waitFor(t, 3*time.Second, "the protocol error from a later registered event", func() bool {
		st := c.States()
		return len(st) == 1 && st[0].State != Registered && strings.Contains(st[0].Detail, "protocol error")
	})
}

// newTestClient builds a Client against the relay with one entry.
func newTestClient(t *testing.T, r *relaytest.Relay, entry config.RelayEntry, identity *relaytest.Identity, onRegistered func(string)) *Client {
	t.Helper()
	return newTestClientWithSource(t, r, entry, identity, onRegistered, EntryFromConfigFile)
}

// newTestClientWithSource builds a Client against the relay with one entry and
// the given entry source.
func newTestClientWithSource(t *testing.T, r *relaytest.Relay, entry config.RelayEntry, identity *relaytest.Identity, onRegistered func(string), source EntrySource) *Client {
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
		OnAccepted:   func(net.Conn, Purpose) {},
		RootCAs:      r.RootCAs(),
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
		OnRegistered: onRegistered,
		EntrySource:  source,
		LookupEnv:    emptyEnv,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(c.Close)
	return c
}

// newTestClientWithClock builds a Client against the relay with the given clock
// and OnAccepted.
func newTestClientWithClock(t *testing.T, r *relaytest.Relay, entry config.RelayEntry, identity *relaytest.Identity, onAccepted func(net.Conn, Purpose), clk Clock) *Client {
	t.Helper()
	if onAccepted == nil {
		onAccepted = func(net.Conn, Purpose) {}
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
		LookupEnv:  emptyEnv,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(c.Close)
	return c
}

func newFakeClock() *fakeClock { return &fakeClock{now: time.Now()} }

// watchLiveArmed returns c's live-arming channel; it must be called before
// Start. The channel receives once each time a record's live loop has armed its
// heartbeat and silence timers on the client clock.
func watchLiveArmed(c *Client) <-chan struct{} {
	c.liveArmed = make(chan struct{}, 8)
	return c.liveArmed
}

// waitLiveArmed waits for a live loop to have armed its timers, so a test
// advances the injected clock only after the arm.
func waitLiveArmed(t *testing.T, armed <-chan struct{}) {
	t.Helper()
	select {
	case <-armed:
	case <-time.After(2 * time.Second):
		t.Fatal("the live loop armed no timer within 2 seconds")
	}
}

// stateOf returns the first relay's state.
func stateOf(c *Client) State {
	states := c.States()
	if len(states) == 0 {
		return 0
	}
	return states[0].State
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

// validKey returns a relay API key of the accepted form.
func validKey(seed string) string {
	filler := "0"
	if seed != "" {
		filler = seed[:1]
	}
	return "prk_" + strings.Repeat(filler, 52)
}

// TestFileCapLockedIsOneBeforeFacts checks the cap is one until GET /v2/me has
// answered and half the reported limit afterwards.
func TestFileCapLockedIsOneBeforeFacts(t *testing.T) {
	rec := &record{}
	if got := rec.fileCapLocked(); got != 1 {
		t.Fatalf("cap before a GET /v2/me answer = %d, want 1", got)
	}
	rec.facts = &RelayFacts{Limits: relayproto.MeLimits{RelayedConnections: 18}}
	if got := rec.fileCapLocked(); got != 9 {
		t.Fatalf("cap with 18 relayed connections = %d, want 9", got)
	}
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
