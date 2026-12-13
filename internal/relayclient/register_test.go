package relayclient

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/testkit/relaytest"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// roundTripFunc answers a request without a connection.
type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// TestRegistrationCarriesPort443 checks that an entry whose canonical address
// carries port 443 registers at that address, the port included, in the request
// URL, the request body and the rendezvous id derived from it.
func TestRegistrationCarriesPort443(t *testing.T) {
	const address = "127.0.0.1:443"
	identity := relaytest.NewIdentity(t)
	c, err := New(Options{
		Identity: identity,
		Settings: &fakeSettings{
			relays: []config.RelayEntry{{Name: "r", Address: address, APIKey: validKey("a"), Register: true}},
			dial:   2 * time.Second,
		},
		OnAccepted: func(net.Conn, Purpose) {},
		Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(c.Close)

	var request *http.Request
	var body []byte
	fake := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		request = req.Clone(req.Context())
		body, _ = io.ReadAll(req.Body)
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
			Body:       io.NopCloser(strings.NewReader("")),
			Request:    req,
		}, nil
	})}
	r := c.records[0]
	r.http = &httpClients{stream: fake, request: fake}

	nonce := base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	stream, derr := r.openRegistration(context.Background(), nonce)
	if derr != nil {
		t.Fatalf("openRegistration: %v", derr)
	}
	_ = stream.Close()

	if request == nil {
		t.Fatal("no registration request was sent")
	}
	if got := request.URL.Host; got != address {
		t.Errorf("registration URL host = %q, want %q", got, address)
	}
	var registration relayproto.RegistrationRequest
	if err := json.Unmarshal(body, &registration); err != nil {
		t.Fatalf("decoding the registration body: %v", err)
	}
	if registration.Address != address {
		t.Errorf("registration address = %q, want %q", registration.Address, address)
	}
	want, err := relayaddr.ID(address, identity.Fingerprint())
	if err != nil {
		t.Fatalf("relayaddr.ID: %v", err)
	}
	if registration.RendezvousID != want {
		t.Errorf("rendezvous id = %q, want %q", registration.RendezvousID, want)
	}
}

// TestKeepaliveAndSilenceFollowTheClientClock checks that the live loop's
// heartbeat runs on the client's clock: one advance of one interval produces
// one keepalive, and three further silent intervals lose the registration, each
// within a second of real time. The relay shares the clock, so its heartbeats
// advance with the client's and the silence deadline can be counted in silent
// intervals.
func TestKeepaliveAndSilenceFollowTheClientClock(t *testing.T) {
	const heartbeat = 5 * time.Second
	clock := relaytest.NewClock(time.Now())
	r := relaytest.New(t, relaytest.Options{Clock: clock, Durations: relaytest.Durations{
		HeartbeatInterval:   heartbeat,
		RegistrationTimeout: 60 * time.Second,
	}})
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := newTestClientWithClock(t, r, entry, relaytest.NewIdentity(t), nil, clock)
	armed := watchLiveArmed(c)
	registerOnce(t, c)
	waitLiveArmed(t, armed)
	rec := c.find(entry.Address)

	clock.Advance(heartbeat)
	waitFor(t, time.Second, "one keepalive after one heartbeat interval", func() bool {
		return countRoute(r, "POST", "/keepalive") == 1
	})
	// The relay's heartbeat advanced with the clock too; wait for the client to
	// take it before stalling, so the silence deadline counts from that event.
	waitFor(t, time.Second, "the heartbeat at the client", func() bool {
		rec.mu.Lock()
		defer rec.mu.Unlock()
		return !rec.lastEvent.Before(clock.Now())
	})
	r.StallRegistrations()
	clock.Advance(3 * heartbeat)
	waitFor(t, time.Second, "the registration loss after three silent heartbeats", func() bool {
		return stateOf(c) != Registered
	})
}
