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
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/testkit/relaytest"
	"github.com/wangzw/peers/pkg/relay/relayproto"
)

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
		OnAccepted: func(net.Conn) {},
		RootCAs:    roots,
		Clock:      clk,
		Logger:     logger,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(c.Close)
	return c
}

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
	r := relaytest.New(t, relaytest.Options{Durations: relaytest.Durations{
		HeartbeatInterval:   5 * time.Second,
		RegistrationTimeout: 10 * time.Second,
	}})
	clk := newFakeClock()
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := newTestClientWithClock(t, r, entry, relaytest.NewIdentity(t), nil, clk)
	registerOnce(t, c)
	r.RefuseNext(keepaliveRoute, relayproto.ErrorBody{Error: relayproto.ErrorObject{Code: relayproto.CodeRegistrationNotFound}})
	waitFor(t, 8*time.Second, "the registration to be lost", func() bool { return stateOf(c) == Registering })
	before := countRoute(r, "POST", "/registrations")
	clk.Advance(200 * time.Millisecond)
	waitFor(t, 4*time.Second, "a new registration attempt", func() bool { return countRoute(r, "POST", "/registrations") > before })
}

// TestKeepaliveKeyRefusalHalts checks that a keepalive answered with a key
// refusal halts the record with that cause.
func TestKeepaliveKeyRefusalHalts(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{Durations: relaytest.Durations{
		HeartbeatInterval:   5 * time.Second,
		RegistrationTimeout: 60 * time.Second,
	}})
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := newTestClient(t, r, entry, relaytest.NewIdentity(t), nil)
	registerOnce(t, c)
	r.RefuseNext(keepaliveRoute, relayproto.ErrorBody{Error: relayproto.ErrorObject{Code: relayproto.CodeKeyRevoked}})
	waitFor(t, 8*time.Second, "the halt from the refused keepalive", func() bool { return stateOf(c) == RegistrationFailed })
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
	registerOnce(t, c)
	clk.Advance(16 * time.Second)
	waitFor(t, 1500*time.Millisecond, "the registration loss at three heartbeats", func() bool {
		return stateOf(c) != Registered
	})
}

// TestKeyInvalidOnStreamHalts checks that a key_invalid event on the stream
// halts the record and stops its keepalives and registrations.
func TestKeyInvalidOnStreamHalts(t *testing.T) {
	const heartbeat = 5 * time.Second
	r := relaytest.New(t, relaytest.Options{Durations: relaytest.Durations{
		HeartbeatInterval:   heartbeat,
		RegistrationTimeout: 60 * time.Second,
	}})
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := newTestClient(t, r, entry, relaytest.NewIdentity(t), nil)
	registerOnce(t, c)
	// A keepalive before the event proves the interval below covers one.
	waitFor(t, 2*heartbeat, "a keepalive before the event", func() bool {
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
	time.Sleep(heartbeat + time.Second)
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
