package relayserver

import (
	"bufio"
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
)

func drainStream(t *testing.T, reader *bufio.Reader) {
	t.Helper()
	if _, err := io.Copy(io.Discard, reader); err != nil {
		t.Fatalf("draining the stream: %v", err)
	}
}

func TestRegistrationSuccessAndHeartbeat(t *testing.T) {
	srv, _, clock, _, _ := newRoutingServer(t)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 10)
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
	if registered.RendezvousID != f.rid || registered.Address != cfg.Address {
		t.Fatalf("registered = %+v", registered)
	}
	if registered.HeartbeatIntervalMS != cfg.HeartbeatInterval.Milliseconds() {
		t.Fatalf("heartbeat_interval_ms = %d", registered.HeartbeatIntervalMS)
	}
	if registered.RegistrationTimeoutMS != cfg.RegistrationTimeout.Milliseconds() {
		t.Fatalf("registration_timeout_ms = %d", registered.RegistrationTimeoutMS)
	}

	clock.WaitArmedFor(t, cfg.HeartbeatInterval)
	clock.Advance(cfg.HeartbeatInterval)
	heartbeat := readSSEEvent(t, reader, relayproto.EventHeartbeat)
	if _, err := relayproto.DecodeEvent(relayproto.EventHeartbeat, heartbeat); err != nil {
		t.Fatalf("decode heartbeat: %v", err)
	}
}

func TestSupersession(t *testing.T) {
	srv, _, _, sink, _ := newRoutingServer(t)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 11)

	body := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), routingKey), f.rid)
	resp1, reader1 := openRegistration(t, ts, routingKey, body)
	defer func() { _ = resp1.Body.Close() }()
	readSSEEvent(t, reader1, relayproto.EventRegistered)

	body = f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), routingKey), f.rid)
	resp2, reader2 := openRegistration(t, ts, routingKey, body)
	defer func() { _ = resp2.Body.Close() }()
	readSSEEvent(t, reader2, relayproto.EventRegistered)

	readSSEEvent(t, reader1, relayproto.EventSuperseded)
	drainStream(t, reader1)

	if snap := srv.Snapshot(); snap.Registrations != 1 {
		t.Fatalf("registrations after supersession = %d", snap.Registrations)
	}
	found := false
	for _, event := range sink.recorded() {
		if e, ok := event.(RegistrationClosed); ok && e.CloseReason == regSuperseded {
			found = true
		}
	}
	if !found {
		t.Fatal("no RegistrationClosed with superseded was reported")
	}
}

func TestKeepalive(t *testing.T) {
	srv, users, clock, _, _ := newRoutingServer(t)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	cfg := srv.config()
	bobKey := "prk_" + strings.Repeat("b", 52)
	users.add(keyHash(bobKey), KeyInfo{User: "bob", KeyID: "wxyz2345", State: KeyValid})

	f := newRegFixture(t, cfg.Address, 12)
	body := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), routingKey), f.rid)
	resp, reader := openRegistration(t, ts, routingKey, body)
	defer func() { _ = resp.Body.Close() }()
	data := readSSEEvent(t, reader, relayproto.EventRegistered)
	event, _ := relayproto.DecodeEvent(relayproto.EventRegistered, data)
	regID := event.(relayproto.Registered).RegistrationID

	rec := doRequest(srv.Handler(), http.MethodPost, relayproto.PathRegistrations+"/"+regID+"/keepalive", routingKey, "", nil)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("keepalive status = %d", rec.Code)
	}
	// Another user's key is refused.
	rec = doRequest(srv.Handler(), http.MethodPost, relayproto.PathRegistrations+"/"+regID+"/keepalive", bobKey, "", nil)
	if rec.Code != 404 {
		t.Fatalf("foreign keepalive status = %d", rec.Code)
	}

	clock.WaitArmedFor(t, cfg.RegistrationTimeout)
	clock.Advance(cfg.RegistrationTimeout + time.Second)
	drainStream(t, reader)
	rec = doRequest(srv.Handler(), http.MethodPost, relayproto.PathRegistrations+"/"+regID+"/keepalive", routingKey, "", nil)
	if rec.Code != 404 {
		t.Fatalf("keepalive after the timeout status = %d", rec.Code)
	}
}

// TestKeepaliveWithinSpacingIgnored checks that a keepalive sent within the
// five-second spacing does not restart the registration timeout, so the
// registration still ends at its original deadline.
func TestKeepaliveWithinSpacingIgnored(t *testing.T) {
	srv, _, clock, _, _ := newRoutingServer(t)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 80)
	body := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), routingKey), f.rid)
	resp, reader := openRegistration(t, ts, routingKey, body)
	defer func() { _ = resp.Body.Close() }()
	data := readSSEEvent(t, reader, relayproto.EventRegistered)
	event, err := relayproto.DecodeEvent(relayproto.EventRegistered, data)
	if err != nil {
		t.Fatalf("decode registered: %v", err)
	}
	regID := event.(relayproto.Registered).RegistrationID

	clock.WaitArmedFor(t, cfg.RegistrationTimeout)
	// Four seconds is within the five-second spacing the design states, so this
	// keepalive must not restart the registration timeout.
	clock.Advance(4 * time.Second)
	if rec := doRequest(srv.Handler(), http.MethodPost, relayproto.PathRegistrations+"/"+regID+"/keepalive", routingKey, "", nil); rec.Code != http.StatusNoContent {
		t.Fatalf("keepalive within the spacing status = %d", rec.Code)
	}
	// Go past the original deadline: an ignored keepalive leaves it in place,
	// so the registration must have ended.
	clock.Advance(cfg.RegistrationTimeout - 4*time.Second + time.Second)
	waitFor(t, func() bool { return srv.Snapshot().Registrations == 0 })
	rec := doRequest(srv.Handler(), http.MethodPost, relayproto.PathRegistrations+"/"+regID+"/keepalive", routingKey, "", nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("keepalive after the original deadline status = %d: the keepalive within the spacing moved the deadline", rec.Code)
	}
}

// stallingWriter is a ResponseWriter whose first write (the registered event)
// succeeds and whose later writes block until the write deadline and then fail,
// as a client that stopped reading makes the connection do. A write with no
// deadline blocks until the test releases it, as a real connection would.
type stallingWriter struct {
	mu       sync.Mutex
	header   http.Header
	deadline time.Time
	writes   int
	released chan struct{}
}

func (w *stallingWriter) Header() http.Header { return w.header }
func (w *stallingWriter) WriteHeader(int)     {}
func (w *stallingWriter) Flush()              {}
func (w *stallingWriter) SetWriteDeadline(t time.Time) error {
	w.mu.Lock()
	w.deadline = t
	w.mu.Unlock()
	return nil
}

func (w *stallingWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	n := w.writes
	w.writes++
	deadline := w.deadline
	w.mu.Unlock()
	if n == 0 {
		return len(p), nil
	}
	if deadline.IsZero() {
		<-w.released
		return 0, os.ErrDeadlineExceeded
	}
	for time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	return 0, os.ErrDeadlineExceeded
}

// TestRegistrationStreamWriteTimeout checks that a registration stream whose
// client stops reading ends with write_timeout once a write passes
// StreamWriteTimeout.
func TestRegistrationStreamWriteTimeout(t *testing.T) {
	srv, _, clock, sink, _ := newRoutingServer(t)
	cfg := srv.config()
	cfg.StreamWriteTimeout = 50 * time.Millisecond
	if err := srv.Reconfigure(cfg); err != nil {
		t.Fatalf("Reconfigure: %v", err)
	}
	f := newRegFixture(t, cfg.Address, 81)
	body := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), routingKey), f.rid)
	req := httptest.NewRequest(http.MethodPost, relayproto.PathRegistrations, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+routingKey)
	w := &stallingWriter{header: http.Header{}, released: make(chan struct{})}
	t.Cleanup(func() { close(w.released) })
	handler := srv.Handler()
	done := make(chan struct{})
	go func() {
		handler.ServeHTTP(w, req)
		close(done)
	}()

	clock.WaitArmedFor(t, cfg.HeartbeatInterval)
	clock.Advance(cfg.HeartbeatInterval)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("the registration did not end after the write deadline")
	}
	found := false
	for _, event := range sink.recorded() {
		if closed, ok := event.(RegistrationClosed); ok && closed.CloseReason == regWriteTimeout {
			found = true
		}
	}
	if !found {
		t.Fatal("no RegistrationClosed with write_timeout was reported")
	}
}

func TestRegistrationTimeout(t *testing.T) {
	srv, _, clock, sink, _ := newRoutingServer(t)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 13)
	body := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), routingKey), f.rid)
	resp, reader := openRegistration(t, ts, routingKey, body)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	clock.WaitArmedFor(t, cfg.RegistrationTimeout)
	clock.Advance(cfg.RegistrationTimeout + time.Second)
	drainStream(t, reader)

	if snap := srv.Snapshot(); snap.Registrations != 0 {
		t.Fatalf("registrations after the timeout = %d", snap.Registrations)
	}
	found := false
	for _, event := range sink.recorded() {
		if e, ok := event.(RegistrationClosed); ok && e.CloseReason == regKeepaliveTimeout {
			found = true
		}
	}
	if !found {
		t.Fatal("no RegistrationClosed with keepalive_timeout was reported")
	}
}
