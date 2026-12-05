package relayserver

import (
	"bufio"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/relayproto"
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
