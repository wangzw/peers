package relayserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
)

func TestSetUsersRevokesRequest(t *testing.T) {
	srv, _, _, _, _ := newRoutingServer(t)
	next := newMemUsers()
	next.add(keyHash(routingKey), KeyInfo{User: "alice", KeyID: "abcd1234", State: KeyRevoked})
	finish := srv.SetUsers(next)
	rec := doRequest(srv.Handler(), http.MethodGet, relayproto.PathMe, routingKey, "", nil)
	if body := decodeError(t, rec); rec.Code != 401 || body.Error.Code != relayproto.CodeKeyRevoked {
		t.Fatalf("status %d code %q", rec.Code, body.Error.Code)
	}
	finish()
	finish()
}

func TestSetUsersFinishRegistration(t *testing.T) {
	srv, users, _, _, _ := newRoutingServer(t)
	users.add(keyHash(bobKey), KeyInfo{User: "bob", KeyID: "wxyz2345", State: KeyValid})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 40)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, f)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	next := newMemUsers()
	next.add(keyHash(bobKey), KeyInfo{User: "bob", KeyID: "wxyz2345", State: KeyRevoked})
	finish := srv.SetUsers(next)
	finish()

	data := readSSEEvent(t, reader, relayproto.EventKeyInvalid)
	event, err := relayproto.DecodeEvent(relayproto.EventKeyInvalid, data)
	if err != nil {
		t.Fatalf("decode key_invalid: %v", err)
	}
	if got := event.(relayproto.KeyInvalid).Code; got != relayproto.CodeKeyRevoked {
		t.Fatalf("key_invalid code = %q", got)
	}
}

func TestSetUsersFinishWaitingDialer(t *testing.T) {
	srv, _, _, _, _ := newDialServer(t)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	cfg := srv.config()
	target := newRegFixture(t, cfg.Address, 41)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	dialCh := startDialPerforming(context.Background(), ts, routingKey, target.rid)
	readSSEEvent(t, reader, relayproto.EventDial)

	next := newMemUsers()
	next.add(keyHash(routingKey), KeyInfo{User: "alice", KeyID: "abcd1234", State: KeyRevoked})
	next.add(keyHash(bobKey), KeyInfo{User: "bob", KeyID: "wxyz2345", State: KeyValid})
	finish := srv.SetUsers(next)
	finish()

	call := <-dialCh
	if call.err != nil {
		t.Fatalf("dial: %v", call.err)
	}
	var body relayproto.ErrorBody
	if err := json.Unmarshal(call.body, &body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if call.status != 401 || body.Error.Code != relayproto.CodeKeyRevoked {
		t.Fatalf("dial status %d code %q", call.status, body.Error.Code)
	}
}

func TestUsageWarnings(t *testing.T) {
	cases := []struct {
		name string
		load error
		code string
	}{
		{name: "reset", load: errors.New("usage.json: permission denied"), code: "usage_reset"},
		{name: "restored", load: fmt.Errorf("read backup: %w", ErrUsageRestored), code: "usage_restored"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := &memoryUsageStore{loadErr: tc.load}
			sink := &recordingSink{}
			deps := validDeps()
			deps.Usage = store
			deps.Events = sink
			srv, err := New(validConfig(), deps)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			snap := srv.Snapshot()
			found := false
			for _, warning := range snap.Warnings {
				if warning.Code == tc.code {
					found = true
				}
			}
			if !found {
				t.Fatalf("Snapshot warnings = %+v", snap.Warnings)
			}
			raised := 0
			for _, event := range sink.recorded() {
				if warning, ok := event.(WarningRaised); ok && warning.Code == tc.code {
					raised++
				}
			}
			if raised != 1 {
				t.Fatalf("WarningRaised for %s = %d", tc.code, raised)
			}
		})
	}
}

func TestWarningsRaisedAndCleared(t *testing.T) {
	srv, _, clock, sink, _ := newRoutingServer(t)
	// An untrusted peer carrying a forwarding header.
	doRequest(srv.Handler(), http.MethodGet, relayproto.PathInfo, "", "", map[string]string{"X-Forwarded-For": "203.0.113.5"})
	srv.syncWarnings()
	clock.Advance(11 * time.Minute)
	srv.syncWarnings()
	raised, cleared := 0, 0
	for _, event := range sink.recorded() {
		switch e := event.(type) {
		case WarningRaised:
			if e.Code == "untrusted_forwarding" {
				raised++
			}
		case WarningCleared:
			if e.Code == "untrusted_forwarding" {
				cleared++
			}
		}
	}
	if raised != 1 {
		t.Fatalf("untrusted_forwarding raised %d times, want 1", raised)
	}
	if cleared != 1 {
		t.Fatalf("untrusted_forwarding cleared %d times, want 1", cleared)
	}

	// connection_caps is raised and cleared by Reconfigure.
	bad := validConfig()
	bad.MaxRelayedConnections = 2000
	if err := srv.Reconfigure(bad); err != nil {
		t.Fatalf("Reconfigure on: %v", err)
	}
	good := validConfig()
	if err := srv.Reconfigure(good); err != nil {
		t.Fatalf("Reconfigure off: %v", err)
	}
	raised, cleared = 0, 0
	for _, event := range sink.recorded() {
		switch e := event.(type) {
		case WarningRaised:
			if e.Code == "connection_caps" {
				raised++
			}
		case WarningCleared:
			if e.Code == "connection_caps" {
				cleared++
			}
		}
	}
	if raised != 1 || cleared != 1 {
		t.Fatalf("connection_caps raised %d cleared %d", raised, cleared)
	}
}

func TestReconfigureApplies(t *testing.T) {
	srv, _, _, _, _ := newRoutingServer(t)
	changed := validConfig()
	changed.MaxRelayedConnections = 100
	changed.HeartbeatInterval = 10 * time.Second
	changed.RegistrationTimeout = 20 * time.Second
	if err := srv.Reconfigure(changed); err != nil {
		t.Fatalf("Reconfigure: %v", err)
	}
	if snap := srv.Snapshot(); snap.MaxRelayedConnections != 100 {
		t.Fatalf("MaxRelayedConnections = %d", snap.MaxRelayedConnections)
	}
	if got := srv.config().HeartbeatInterval; got != 10*time.Second {
		t.Fatalf("HeartbeatInterval = %v", got)
	}
}

func TestSnapshotCounts(t *testing.T) {
	srv, _, _, _, _ := newDialServer(t)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	cfg := srv.config()
	target := newRegFixture(t, cfg.Address, 42)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	if snap := srv.Snapshot(); snap.Registrations != 1 {
		t.Fatalf("Registrations = %d", snap.Registrations)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	startDialPerforming(ctx, ts, routingKey, target.rid)
	readSSEEvent(t, reader, relayproto.EventDial)
	snap := srv.Snapshot()
	if snap.PendingDials != 1 {
		t.Fatalf("PendingDials = %d", snap.PendingDials)
	}
	if snap.RelayedConnections != 1 {
		t.Fatalf("RelayedConnections = %d", snap.RelayedConnections)
	}
}

func TestShutdownClosesRegistration(t *testing.T) {
	srv, _, _, _, _ := newRoutingServer(t)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 43)
	resp, reader := openTargetRegistration(t, srv, ts, routingKey, f)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	done := make(chan error, 1)
	go func() { done <- srv.Shutdown(context.Background()) }()
	data := readSSEEvent(t, reader, relayproto.EventClosing)
	event, err := relayproto.DecodeEvent(relayproto.EventClosing, data)
	if err != nil {
		t.Fatalf("decode closing: %v", err)
	}
	if event.(relayproto.Closing).Reason != relayproto.ReasonRelayStopping {
		t.Fatalf("closing reason = %q", event.(relayproto.Closing).Reason)
	}
	if err := <-done; err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
}
