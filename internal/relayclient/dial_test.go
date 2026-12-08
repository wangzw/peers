package relayclient

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/testkit/relaytest"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// countRequests returns how many received requests have the method and path.
func countRequests(r *relaytest.Relay, method, path string) int {
	n := 0
	for _, req := range r.Requests() {
		if req.Method == method && req.Path == path {
			n++
		}
	}
	return n
}

// dialerClient builds a registration-off client for an entry at the relay.
func dialerClient(t *testing.T, r *relaytest.Relay, name string) *Client {
	t.Helper()
	entry := config.RelayEntry{Name: name, Address: r.Addr(), APIKey: validKey(name), Register: false}
	c := newTestClient(t, r, entry, relaytest.NewIdentity(t), nil)
	c.Start()
	waitFor(t, 5*time.Second, "facts", func() bool {
		st := c.States()
		return len(st) == 1 && st[0].Facts != nil
	})
	return c
}

// asRelayError returns err as *Error.
func asRelayError(t *testing.T, err error) *Error {
	t.Helper()
	var e *Error
	if !errors.As(err, &e) {
		t.Fatalf("error is %T, want *relayclient.Error: %v", err, err)
	}
	return e
}

// TestDialNoKey checks that an address with no entry fails NoKey.
func TestDialNoKey(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	c := dialerClient(t, r, "dialer")
	_, err := c.Dial(context.Background(), "relay.example.test:443", "id")
	e := asRelayError(t, err)
	if e.Reason != NoKey {
		t.Fatalf("reason = %v, want NoKey", e.Reason)
	}
}

// TestDialNoKeyNamesTheEntryByAnotherSpelling checks the NoKey text when an
// entry learned that its relay states another address.
func TestDialNoKeyNamesTheEntryByAnotherSpelling(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	r.WrongFormNext("/v2/me", "address", "relay.example.test:443")
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: false}
	c := newTestClient(t, r, entry, relaytest.NewIdentity(t), nil)
	c.Start()
	waitFor(t, 5*time.Second, "facts", func() bool {
		st := c.States()
		return len(st) == 1 && st[0].Facts != nil && st[0].Facts.Canonical == "relay.example.test:443"
	})
	_, err := c.Dial(context.Background(), "relay.example.test:443", "id")
	e := asRelayError(t, err)
	if e.Reason != NoKey {
		t.Fatalf("reason = %v, want NoKey", e.Reason)
	}
	if !strings.Contains(e.Error(), "addresses must match") || !strings.Contains(e.Error(), "home") {
		t.Fatalf("text = %q, want the spelling variant naming the entry", e.Error())
	}
}

// TestDialStoppedRecord checks that a stopped record fails at once without a
// request.
func TestDialStoppedRecord(t *testing.T) {
	key := validKey("a")
	r := relaytest.New(t, relaytest.Options{Users: []relaytest.User{{
		Name: "home", Keys: []relaytest.Key{{ID: "aaaaaaaa", Secret: key, State: relaytest.KeyRevoked}},
	}}})
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: key, Register: true}
	c := newTestClient(t, r, entry, relaytest.NewIdentity(t), nil)
	c.Start()
	waitFor(t, 5*time.Second, "registration failed", func() bool { return stateOf(c) == RegistrationFailed })
	before := countRequests(r, "POST", "/v2/dials")
	_, err := c.Dial(context.Background(), r.Addr(), "id")
	e := asRelayError(t, err)
	if e.Stopped != StoppedKeyRejected || e.Reason != KeyRejected {
		t.Fatalf("error = %+v, want a key-rejected stop", e)
	}
	if got := countRequests(r, "POST", "/v2/dials"); got != before {
		t.Fatalf("a dial request was sent to a stopped relay")
	}
}

// TestDialUserLimitSetsRecordWait checks that a stated wait sets the record's
// dial wait and a second dial fails at once.
func TestDialUserLimitSetsRecordWait(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	c := dialerClient(t, r, "dialer")
	retry := int64(3000)
	r.RefuseNext("/v2/dials", relayproto.ErrorBody{Error: relayproto.ErrorObject{
		Code: relayproto.CodeUserLimit, Limit: relayproto.LimitRelayedConnections, RetryAfterMS: &retry,
	}})
	_, err := c.Dial(context.Background(), r.Addr(), "id")
	if e := asRelayError(t, err); e.Reason != UserLimit {
		t.Fatalf("reason = %v, want UserLimit", e.Reason)
	}
	before := countRequests(r, "POST", "/v2/dials")
	_, err = c.Dial(context.Background(), r.Addr(), "id")
	e := asRelayError(t, err)
	if e.RetryAfter <= 0 {
		t.Fatalf("second dial RetryAfter = %v, want a remaining wait", e.RetryAfter)
	}
	if got := countRequests(r, "POST", "/v2/dials"); got != before {
		t.Fatalf("a dial request was sent during the record's dial wait")
	}
	if st := c.States()[0]; st.DialWaitUntil.IsZero() || !strings.Contains(st.Detail, "wait until") {
		t.Fatalf("status shows no dial wait: detail=%q until=%v", st.Detail, st.DialWaitUntil)
	}
}

// TestDialRateLimitedWaitsPerID checks that dial_rate_limited waits only for the
// id it named.
func TestDialRateLimitedWaitsPerID(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	c := dialerClient(t, r, "dialer")
	retry := int64(3000)
	r.RefuseNext("/v2/dials", relayproto.ErrorBody{Error: relayproto.ErrorObject{
		Code: relayproto.CodeDialRateLimited, RetryAfterMS: &retry,
	}})
	_, err := c.Dial(context.Background(), r.Addr(), "idA")
	if e := asRelayError(t, err); e.Reason != UserLimit || e.Limit != limitDialsPerTargetPerMinute {
		t.Fatalf("error = %+v, want the per-target limit", e)
	}
	before := countRequests(r, "POST", "/v2/dials")
	_, err = c.Dial(context.Background(), r.Addr(), "idA")
	if e := asRelayError(t, err); e.RetryAfter <= 0 {
		t.Fatalf("id A's second dial RetryAfter = %v, want a remaining wait", e.RetryAfter)
	}
	if got := countRequests(r, "POST", "/v2/dials"); got != before {
		t.Fatalf("a dial request was sent during id A's dial wait")
	}
	_, _ = c.Dial(context.Background(), r.Addr(), "idB")
	if got := countRequests(r, "POST", "/v2/dials"); got != before+1 {
		t.Fatalf("id B's dial did not reach the relay: %d requests, want %d", got, before+1)
	}
}

// TestDialRelayFullChangesNothing checks that relay_full sets no wait, so a
// later dial reaches the relay again.
func TestDialRelayFullChangesNothing(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	c := dialerClient(t, r, "dialer")
	r.RefuseNext("/v2/dials", relayproto.ErrorBody{Error: relayproto.ErrorObject{
		Code: relayproto.CodeRelayFull, Limit: relayproto.LimitMaxRelayedConnections,
	}})
	_, err := c.Dial(context.Background(), r.Addr(), "id")
	if e := asRelayError(t, err); e.Reason != RelayFull {
		t.Fatalf("reason = %v, want RelayFull", e.Reason)
	}
	before := countRequests(r, "POST", "/v2/dials")
	_, _ = c.Dial(context.Background(), r.Addr(), "id")
	if got := countRequests(r, "POST", "/v2/dials"); got != before+1 {
		t.Fatalf("a later dial did not reach the relay: %d requests, want %d", got, before+1)
	}
}

// TestDialTargetDeclined checks that a dial the target declines fails CannotJoin
// with the decline cause. The target declines unsupported_protocol when the dial
// event offers no usable endpoint.
func TestDialTargetDeclined(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	targetIdentity := relaytest.NewIdentity(t)
	targetEntry := config.RelayEntry{Name: "target", Address: r.Addr(), APIKey: validKey("b"), Register: true}
	target := newTestClient(t, r, targetEntry, targetIdentity, nil)
	target.Start()
	waitFor(t, 6*time.Second, "target registered", func() bool { return stateOf(target) == Registered })

	id, err := relayaddr.ID(r.Addr(), targetIdentity.Fingerprint())
	if err != nil {
		t.Fatalf("derive the rendezvous id: %v", err)
	}
	r.SetDialEventEndpoints(relayproto.Endpoint{Protocol: "unknown", URL: "wss://" + r.Addr() + relayproto.PathConnect})
	c := dialerClient(t, r, "dialer")
	_, derr := c.Dial(context.Background(), r.Addr(), id)
	e := asRelayError(t, derr)
	if e.Reason != CannotJoin || !strings.Contains(e.Error(), "the target declined") {
		t.Fatalf("error = %q, want the target-declined cause", e.Error())
	}
}

// TestDialNoUsableAnswerEndpoint checks that a 200 dial answer with no usable
// endpoint fails relay unreachable without opening a data connection.
func TestDialNoUsableAnswerEndpoint(t *testing.T) {
	cases := []struct {
		name string
		ep   func(addr string) relayproto.Endpoint
	}{
		{"unknown protocol", func(addr string) relayproto.Endpoint {
			return relayproto.Endpoint{Protocol: "unknown", URL: "wss://" + addr + relayproto.PathConnect}
		}},
		{"another host", func(string) relayproto.Endpoint {
			return relayproto.Endpoint{Protocol: relayproto.ProtocolWebSocket, URL: "wss://other.example.test:443" + relayproto.PathConnect}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := relaytest.New(t, relaytest.Options{})
			targetIdentity := relaytest.NewIdentity(t)
			target := newTestClient(t, r, config.RelayEntry{Name: "target", Address: r.Addr(), APIKey: validKey("b"), Register: true}, targetIdentity, nil)
			target.Start()
			waitFor(t, 6*time.Second, "target registered", func() bool { return stateOf(target) == Registered })
			id, err := relayaddr.ID(r.Addr(), targetIdentity.Fingerprint())
			if err != nil {
				t.Fatalf("derive the rendezvous id: %v", err)
			}
			c := dialerClient(t, r, "dialer")
			r.SetDialAnswerEndpoints(tc.ep(r.Addr()))
			_, derr := c.Dial(context.Background(), r.Addr(), id)
			e := asRelayError(t, derr)
			if e.Reason != Unreachable || !strings.Contains(e.Error(), "no supported data-plane protocol") {
				t.Fatalf("error = %q, want the no-supported-protocol cause", e.Error())
			}
		})
	}
}

// TestDialCancelledContext checks that a cancelled context ends the request.
func TestDialCancelledContext(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	c := dialerClient(t, r, "dialer")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.Dial(ctx, r.Addr(), "id"); err == nil {
		t.Fatal("Dial with a cancelled context returned no error")
	}
}
