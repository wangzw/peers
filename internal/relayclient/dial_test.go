package relayclient

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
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

// TestDialPurposeAndFileCap checks that Dial sends the given connection type,
// link connections are not counted, dialed file connections share the cap
// across peers, and a file dial at the cap fails FileConnectionsFull without a
// request.
func TestDialPurposeAndFileCap(t *testing.T) {
	dKey := validKey("d")
	tKey := validKey("t")
	r := relaytest.New(t, relaytest.Options{Users: []relaytest.User{
		{Name: "dialer", Keys: []relaytest.Key{{ID: "bbbbbbbb", Secret: dKey}}, Limits: relaytest.Limits{RelayedConnections: 4}},
		{Name: "target", Keys: []relaytest.Key{{ID: "aaaaaaaa", Secret: tKey}}},
	}})
	closeAccepted := func(c net.Conn, purpose Purpose) { _ = c.Close() }
	registerTarget := func(name string) string {
		t.Helper()
		identity := relaytest.NewIdentity(t)
		entry := config.RelayEntry{Name: name, Address: r.Addr(), APIKey: tKey, Register: true}
		c := newAcceptClient(t, r, entry, identity, closeAccepted, nil)
		startTarget(t, c)
		id, err := relayaddr.ID(r.Addr(), identity.Fingerprint())
		if err != nil {
			t.Fatalf("derive the rendezvous id: %v", err)
		}
		return id
	}
	idA := registerTarget("target-a")
	idB := registerTarget("target-b")

	dialer := newTestClient(t, r, config.RelayEntry{Name: "dialer", Address: r.Addr(), APIKey: dKey, Register: false}, relaytest.NewIdentity(t), nil)
	dialer.Start()
	waitFor(t, 5*time.Second, "dialer facts", func() bool {
		st := dialer.States()
		return len(st) == 1 && st[0].Facts != nil
	})

	lastDialPurpose := func() relayproto.Purpose {
		var purpose relayproto.Purpose
		for _, req := range r.Requests() {
			if req.Method == "POST" && req.Path == "/v2/dials" {
				purpose = req.Purpose
			}
		}
		return purpose
	}

	link, err := dialer.Dial(context.Background(), r.Addr(), idA, PurposeLink)
	if err != nil {
		t.Fatalf("link dial: %v", err)
	}
	defer func() { _ = link.Close() }()
	if got := lastDialPurpose(); got != PurposeLink {
		t.Fatalf("dial request purpose = %q, want link", got)
	}

	f1, err := dialer.Dial(context.Background(), r.Addr(), idA, PurposeFile)
	if err != nil {
		t.Fatalf("first file dial: %v", err)
	}
	defer func() { _ = f1.Close() }()
	if got := lastDialPurpose(); got != PurposeFile {
		t.Fatalf("dial request purpose = %q, want file", got)
	}
	f2, err := dialer.Dial(context.Background(), r.Addr(), idB, PurposeFile)
	if err != nil {
		t.Fatalf("second file dial to another peer: %v", err)
	}
	defer func() { _ = f2.Close() }()

	before := countRequests(r, "POST", "/v2/dials")
	_, derr := dialer.Dial(context.Background(), r.Addr(), idA, PurposeFile)
	e := asRelayError(t, derr)
	if e.Reason != FileConnectionsFull {
		t.Fatalf("reason = %v, want FileConnectionsFull", e.Reason)
	}
	if !strings.Contains(e.Error(), "half of its relayed connections limit") || !strings.Contains(e.Error(), "holds 2") {
		t.Fatalf("text = %q, want the file-transfer cap sentence", e.Error())
	}
	if got := countRequests(r, "POST", "/v2/dials"); got != before {
		t.Fatalf("the relay saw %d dial requests at the cap, want %d", got, before)
	}
	if aerr := dialer.AdmitFile(f1); aerr == nil {
		t.Fatal("AdmitFile accepted a dialed connection")
	} else {
		var re *Error
		if errors.As(aerr, &re) && re.Reason == FileConnectionsFull {
			t.Fatal("AdmitFile on a dialed connection returned FileConnectionsFull")
		}
	}

	// Closing one dialed file connection frees a slot.
	_ = f1.Close()
	f3, err := dialer.Dial(context.Background(), r.Addr(), idB, PurposeFile)
	if err != nil {
		t.Fatalf("file dial after a slot was freed: %v", err)
	}
	_ = f3.Close()
}

// TestDialNoKey checks that an address with no entry fails NoKey.
func TestDialNoKey(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	c := dialerClient(t, r, "dialer")
	_, err := c.Dial(context.Background(), "relay.example.test:443", "id", PurposeLink)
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
	_, err := c.Dial(context.Background(), "relay.example.test:443", "id", PurposeLink)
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
	_, err := c.Dial(context.Background(), r.Addr(), "id", PurposeLink)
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
	_, err := c.Dial(context.Background(), r.Addr(), "id", PurposeLink)
	if e := asRelayError(t, err); e.Reason != UserLimit {
		t.Fatalf("reason = %v, want UserLimit", e.Reason)
	}
	before := countRequests(r, "POST", "/v2/dials")
	_, err = c.Dial(context.Background(), r.Addr(), "id", PurposeLink)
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
	_, err := c.Dial(context.Background(), r.Addr(), "idA", PurposeLink)
	if e := asRelayError(t, err); e.Reason != UserLimit || e.Limit != limitDialsPerTargetPerMinute {
		t.Fatalf("error = %+v, want the per-target limit", e)
	}
	before := countRequests(r, "POST", "/v2/dials")
	_, err = c.Dial(context.Background(), r.Addr(), "idA", PurposeLink)
	if e := asRelayError(t, err); e.RetryAfter <= 0 {
		t.Fatalf("id A's second dial RetryAfter = %v, want a remaining wait", e.RetryAfter)
	}
	if got := countRequests(r, "POST", "/v2/dials"); got != before {
		t.Fatalf("a dial request was sent during id A's dial wait")
	}
	_, _ = c.Dial(context.Background(), r.Addr(), "idB", PurposeLink)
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
	_, err := c.Dial(context.Background(), r.Addr(), "id", PurposeLink)
	if e := asRelayError(t, err); e.Reason != RelayFull {
		t.Fatalf("reason = %v, want RelayFull", e.Reason)
	}
	before := countRequests(r, "POST", "/v2/dials")
	_, _ = c.Dial(context.Background(), r.Addr(), "id", PurposeLink)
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
	_, derr := c.Dial(context.Background(), r.Addr(), id, PurposeLink)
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
			_, derr := c.Dial(context.Background(), r.Addr(), id, PurposeLink)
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
	if _, err := c.Dial(ctx, r.Addr(), "id", PurposeLink); err == nil {
		t.Fatal("Dial with a cancelled context returned no error")
	}
}

// TestDialQuotaExhaustedSetsWaitUntilResetsAt checks that quota_exhausted waits
// until resets_at (capped at ten minutes) and a second dial fails at once.
func TestDialQuotaExhaustedSetsWaitUntilResetsAt(t *testing.T) {
	t.Run("three minutes", func(t *testing.T) {
		r := relaytest.New(t, relaytest.Options{})
		c := dialerClient(t, r, "dialer")
		resets := time.Now().Add(3 * time.Minute).UTC().Truncate(time.Second)
		r.RefuseNext("/v2/dials", relayproto.ErrorBody{Error: relayproto.ErrorObject{
			Code: relayproto.CodeQuotaExhausted, ResetsAt: &resets,
		}})
		_, err := c.Dial(context.Background(), r.Addr(), "id", PurposeLink)
		if e := asRelayError(t, err); e.Reason != QuotaExhausted {
			t.Fatalf("reason = %v, want QuotaExhausted", e.Reason)
		}
		before := countRequests(r, "POST", "/v2/dials")
		_, err = c.Dial(context.Background(), r.Addr(), "id", PurposeLink)
		if e := asRelayError(t, err); e.RetryAfter <= 0 {
			t.Fatalf("second dial RetryAfter = %v, want a remaining wait", e.RetryAfter)
		}
		if got := countRequests(r, "POST", "/v2/dials"); got != before {
			t.Fatalf("a dial request was sent during the quota wait")
		}
		if st := c.States()[0]; st.DialWaitUntil.IsZero() || st.DialWaitUntil.After(resets.Add(2*time.Second)) || st.DialWaitUntil.Before(resets.Add(-2*time.Second)) {
			t.Fatalf("DialWaitUntil = %v, want about %v", st.DialWaitUntil, resets)
		}
	})
	t.Run("capped at ten minutes", func(t *testing.T) {
		r := relaytest.New(t, relaytest.Options{})
		c := dialerClient(t, r, "dialer")
		resets := time.Now().Add(time.Hour).UTC().Truncate(time.Second)
		r.RefuseNext("/v2/dials", relayproto.ErrorBody{Error: relayproto.ErrorObject{
			Code: relayproto.CodeQuotaExhausted, ResetsAt: &resets,
		}})
		_, err := c.Dial(context.Background(), r.Addr(), "id", PurposeLink)
		if e := asRelayError(t, err); e.Reason != QuotaExhausted {
			t.Fatalf("reason = %v, want QuotaExhausted", e.Reason)
		}
		st := c.States()[0]
		if st.DialWaitUntil.After(time.Now().Add(11 * time.Minute)) {
			t.Fatalf("DialWaitUntil = %v, want the ten-minute cap", st.DialWaitUntil)
		}
	})
}

// TestDialTargetNotRegisteredChangesNothing checks that target_not_registered
// sets no wait, so a later dial reaches the relay again.
func TestDialTargetNotRegisteredChangesNothing(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	c := dialerClient(t, r, "dialer")
	r.RefuseNext("/v2/dials", relayproto.ErrorBody{Error: relayproto.ErrorObject{Code: relayproto.CodeTargetNotRegistered}})
	_, err := c.Dial(context.Background(), r.Addr(), "id", PurposeLink)
	if e := asRelayError(t, err); e.Reason != TargetNotRegistered {
		t.Fatalf("reason = %v, want TargetNotRegistered", e.Reason)
	}
	before := countRequests(r, "POST", "/v2/dials")
	_, _ = c.Dial(context.Background(), r.Addr(), "id", PurposeLink)
	if got := countRequests(r, "POST", "/v2/dials"); got != before+1 {
		t.Fatalf("a later dial did not reach the relay: %d requests, want %d", got, before+1)
	}
}

// TestDialStatedWaitOfADayIsCapped checks that a stated wait of one day is capped
// at ten minutes.
func TestDialStatedWaitOfADayIsCapped(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	c := dialerClient(t, r, "dialer")
	retry := int64((24 * time.Hour) / time.Millisecond)
	r.RefuseNext("/v2/dials", relayproto.ErrorBody{Error: relayproto.ErrorObject{
		Code: relayproto.CodeUserLimit, Limit: relayproto.LimitRelayedConnections, RetryAfterMS: &retry,
	}})
	_, err := c.Dial(context.Background(), r.Addr(), "id", PurposeLink)
	e := asRelayError(t, err)
	if e.Reason != UserLimit {
		t.Fatalf("reason = %v, want UserLimit", e.Reason)
	}
	if e.RetryAfter != 10*time.Minute {
		t.Fatalf("RetryAfter = %v, want the ten-minute cap", e.RetryAfter)
	}
	if st := c.States()[0]; st.DialWaitUntil.After(time.Now().Add(11 * time.Minute)) {
		t.Fatalf("DialWaitUntil = %v, want the ten-minute cap", st.DialWaitUntil)
	}
}

// TestDialRegistrationOffClearsFailureOnSuccess checks that a registration-off
// entry shows its latest dial failure and clears it on a successful dial.
func TestDialRegistrationOffClearsFailureOnSuccess(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	targetIdentity := relaytest.NewIdentity(t)
	held := make(chan net.Conn, 1)
	targetEntry := config.RelayEntry{Name: "target", Address: r.Addr(), APIKey: validKey("b"), Register: true}
	target := newAcceptClient(t, r, targetEntry, targetIdentity, func(c net.Conn, purpose Purpose) { held <- c }, nil)
	registerOnce(t, target)
	id, err := relayaddr.ID(r.Addr(), targetIdentity.Fingerprint())
	if err != nil {
		t.Fatalf("derive the rendezvous id: %v", err)
	}
	dialer := dialerClient(t, r, "dialer")

	// A dial answer with no usable endpoint fails and is shown.
	r.SetDialAnswerEndpoints(relayproto.Endpoint{Protocol: "unknown", URL: "wss://" + r.Addr() + relayproto.PathConnect})
	if _, derr := dialer.Dial(context.Background(), r.Addr(), id, PurposeLink); derr == nil {
		t.Fatal("the failing dial returned no error")
	}
	waitFor(t, 3*time.Second, "the latest dial failure in the detail", func() bool {
		st := dialer.States()
		return len(st) == 1 && strings.Contains(st[0].Detail, "the latest dial through this relay failed")
	})

	// A successful dial clears it.
	conn, derr := dialer.Dial(context.Background(), r.Addr(), id, PurposeLink)
	if derr != nil {
		t.Fatalf("the successful Dial failed: %v", derr)
	}
	defer func() { _ = conn.Close() }()
	select {
	case targetConn := <-held:
		defer func() { _ = targetConn.Close() }()
	case <-time.After(5 * time.Second):
		t.Fatal("OnAccepted was not called for the successful dial")
	}
	waitFor(t, 3*time.Second, "the detail to be cleared", func() bool {
		st := dialer.States()
		return len(st) == 1 && st[0].Detail == ""
	})
}

// TestDialCancelledWhileInFlight checks that cancelling the context while the
// dial request is held ends the dial.
func TestDialCancelledWhileInFlight(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	c := dialerClient(t, r, "dialer")
	release := r.HoldNextDialAnswer()
	t.Cleanup(release)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := c.Dial(ctx, r.Addr(), "id", PurposeLink)
		done <- err
	}()
	waitFor(t, 3*time.Second, "the dial request in flight", func() bool { return countRequests(r, "POST", "/v2/dials") > 0 })
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("Dial with a cancelled in-flight request returned no error")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Dial did not return after its context was cancelled")
	}
	release()
}

// dialResult carries a Dial's outcome off the dialing goroutine.
type dialResult struct {
	conn net.Conn
	err  error
}

// runHeldDial starts a Dial and waits until its request reaches held.
func runHeldDial(t *testing.T, c *Client, r *relaytest.Relay, held *heldProbeTransport) <-chan dialResult {
	t.Helper()
	done := make(chan dialResult, 1)
	go func() {
		conn, err := c.Dial(context.Background(), r.Addr(), "dial-id", PurposeLink)
		done <- dialResult{conn: conn, err: err}
	}()
	select {
	case <-held.entered:
	case <-time.After(6 * time.Second):
		t.Fatal("the dial did not reach the held transport")
	}
	return done
}

// heldDialTransport arms a held transport for POST /v2/dials, after the
// watches that must see the connection it opens.
func heldDialTransport(t *testing.T, rec *record) *heldProbeTransport {
	t.Helper()
	held := &heldProbeTransport{
		base:    rec.http.request.Transport,
		match:   func(req *http.Request) bool { return req.URL.Path == relayproto.PathDials },
		entered: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	rec.http.request.Transport = held
	held.armed.Store(true)
	return held
}

// waitCloseDone waits for a Close started by the test to return.
func waitCloseDone(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(6 * time.Second):
		t.Fatalf("%s did not return", what)
	}
}

// TestCloseClosesReplacedRecordDialPool checks that Close closes the connection
// a dial opens through a record a Reconfigure replaced.
func TestCloseClosesReplacedRecordDialPool(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a")}
	c := clientWithRoots(t, entry, relaytest.NewIdentity(t), r.RootCAs(), 2*time.Second, nil)
	rec := c.find(entry.Address)
	if rec == nil {
		t.Fatal("no record for the entry")
	}
	dialed := watchRequestDials(t, rec)
	held := heldDialTransport(t, rec)
	c.Start()
	waitFor(t, 6*time.Second, "the record's first probe", func() bool {
		rec.mu.Lock()
		defer rec.mu.Unlock()
		return rec.facts != nil
	})
	// Registered after the client, so this cleanup runs before Close; otherwise
	// an early failure leaves the dial in flight and Close hangs.
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(held.release) }) }
	t.Cleanup(release)
	heldDial := runHeldDial(t, c, r, held)

	reconfigured := make(chan struct{})
	go func() {
		c.Reconfigure(nil)
		close(reconfigured)
	}()
	waitFor(t, 3*time.Second, "the replaced record stopping", func() bool { return rec.isStopping() })
	closeDone := make(chan struct{})
	go func() {
		c.Close()
		close(closeDone)
	}()

	release()
	var res dialResult
	select {
	case res = <-heldDial:
	case <-time.After(6 * time.Second):
		t.Fatal("the dial did not return after its request was released")
	}
	if res.conn != nil {
		t.Cleanup(func() { _ = res.conn.Close() })
	}
	waitCloseDone(t, reconfigured, "Reconfigure")
	waitCloseDone(t, closeDone, "Close")
	assertClosedConns(t, dialed(), "the replaced record's dial")
}

// TestCloseClosesHaltedRecordDialPool checks that Close closes the connection
// a dial opens through a current record whose loop has exited after a
// registration stop.
func TestCloseClosesHaltedRecordDialPool(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := clientWithRoots(t, entry, relaytest.NewIdentity(t), r.RootCAs(), 2*time.Second, nil)
	rec := c.find(entry.Address)
	if rec == nil {
		t.Fatal("no record for the entry")
	}
	dialed := watchRequestDials(t, rec)
	held := heldDialTransport(t, rec)
	c.Start()
	waitFor(t, 6*time.Second, "registered", func() bool { return stateOf(c) == Registered })
	rec.setRegistrationStop("relay.invalid:443")
	waitFor(t, 3*time.Second, "the halted record's loop to exit", func() bool {
		return rec.isHalted() && !hasFrame("relayclient.(*record).run")
	})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(held.release) }) }
	t.Cleanup(release)
	heldDial := runHeldDial(t, c, r, held)

	closeDone := make(chan struct{})
	go func() {
		c.Close()
		close(closeDone)
	}()
	// Release only once Close has returned or its goroutine is in the halted
	// record's shutdown, where it waits for the dial before closing the pool;
	// a release while Close is elsewhere would let a fix that never waits pass.
	waitFor(t, 6*time.Second, "Close to return or wait in the halted record's shutdown", func() bool {
		select {
		case <-closeDone:
			return true
		default:
			return closeParkedInShutdown()
		}
	})
	release()
	var res dialResult
	select {
	case res = <-heldDial:
	case <-time.After(6 * time.Second):
		t.Fatal("the dial did not return after its request was released")
	}
	if res.conn != nil {
		t.Cleanup(func() { _ = res.conn.Close() })
	}
	waitCloseDone(t, closeDone, "Close")
	assertClosedConns(t, dialed(), "the halted record's dial")
}

// TestDialCancelledByClose checks that Close cancels a dial in flight: Close
// returns and the dial fails as a canceled request.
func TestDialCancelledByClose(t *testing.T) {
	checkDialCancelledByShutdown(t, true)
}

// TestDialCancelledByReconfigure checks that Reconfigure cancels a dial in
// flight on the record it replaces: Reconfigure returns and the dial fails as a
// canceled request.
func TestDialCancelledByReconfigure(t *testing.T) {
	checkDialCancelledByShutdown(t, false)
}

// checkDialCancelledByShutdown holds a dial's answer and shuts the record down,
// by Close when byClose is set and by Reconfigure otherwise.
func checkDialCancelledByShutdown(t *testing.T, byClose bool) {
	r := relaytest.New(t, relaytest.Options{})
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a")}
	c := clientWithRoots(t, entry, relaytest.NewIdentity(t), r.RootCAs(), 2*time.Second, nil)
	release := r.HoldNextDialAnswer()
	t.Cleanup(release)
	dialDone := make(chan error, 1)
	go func() {
		_, err := c.Dial(context.Background(), r.Addr(), "dial-id", PurposeLink)
		dialDone <- err
	}()
	waitFor(t, 6*time.Second, "the dial request in flight", func() bool {
		return countRequests(r, "POST", relayproto.PathDials) > 0
	})

	done := make(chan struct{})
	if byClose {
		go func() {
			c.Close()
			close(done)
		}()
	} else {
		go func() {
			c.Reconfigure(nil)
			close(done)
		}()
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		if byClose {
			t.Fatal("Close did not return while the dial was in flight")
		}
		t.Fatal("Reconfigure did not return while the dial was in flight")
	}
	select {
	case err := <-dialDone:
		if err == nil {
			t.Fatal("the cancelled dial returned no error")
		}
		if e := asRelayError(t, err); e.Reason != Unreachable {
			t.Fatalf("reason = %v, want Unreachable", e.Reason)
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error %q does not wrap context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the dial did not return after the record's shutdown")
	}
}

// TestDialOnStoppingRecordSendsNoRequest checks that a Dial on a record that is
// shutting down fails as a canceled request would and sends no request.
func TestDialOnStoppingRecordSendsNoRequest(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a")}
	c := clientWithRoots(t, entry, relaytest.NewIdentity(t), r.RootCAs(), 2*time.Second, nil)
	rec := c.find(entry.Address)
	if rec == nil {
		t.Fatal("no record for the entry")
	}
	held := &heldProbeTransport{
		base:    rec.http.request.Transport,
		match:   func(req *http.Request) bool { return req.URL.Path == relayproto.PathMe },
		entered: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	rec.http.request.Transport = held
	held.armed.Store(true)
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(held.release) }) }
	t.Cleanup(release)
	c.Start()
	select {
	case <-held.entered:
	case <-time.After(6 * time.Second):
		t.Fatal("the record's probe did not reach the held transport")
	}
	closeDone := make(chan struct{})
	go func() {
		c.Close()
		close(closeDone)
	}()
	waitFor(t, 3*time.Second, "the record stopping", func() bool { return rec.isStopping() })

	_, err := c.Dial(context.Background(), r.Addr(), "dial-id", PurposeLink)
	if err == nil {
		t.Fatal("Dial on a stopping record returned no error")
	}
	e := asRelayError(t, err)
	if e.Reason != Unreachable {
		t.Fatalf("reason = %v, want Unreachable, the failure of a canceled request", e.Reason)
	}
	if got := countPath(r, "POST", relayproto.PathDials); got != 0 {
		t.Fatalf("the refused dial sent %d request(s)", got)
	}

	release()
	waitCloseDone(t, closeDone, "Close")
}

// assertClosedConns fails for every connection that stayed open.
func assertClosedConns(t *testing.T, conns []*dialedConn, what string) {
	t.Helper()
	if len(conns) == 0 {
		t.Fatalf("%s opened no connection", what)
	}
	for i, conn := range conns {
		if !conn.closed.Load() {
			t.Fatalf("connection %d of %s stayed open after Close returned", i, what)
		}
	}
}

// TestDialWaitUntilRecordWait checks that a refusal that starts the record's
// dial wait returns the wait's end, capped at ten minutes, and that a later
// dial held by the wait returns the same instant.
func TestDialWaitUntilRecordWait(t *testing.T) {
	retry := int64((24 * time.Hour) / time.Millisecond)
	within := time.Now().Add(3 * time.Minute).UTC().Truncate(time.Second)
	beyond := time.Now().Add(time.Hour).UTC().Truncate(time.Second)
	cases := []struct {
		name string
		body relayproto.ErrorObject
	}{
		{"user_limit with a one-day wait", relayproto.ErrorObject{
			Code: relayproto.CodeUserLimit, Limit: relayproto.LimitRelayedConnections, RetryAfterMS: &retry,
		}},
		{"quota_exhausted within the cap", relayproto.ErrorObject{
			Code: relayproto.CodeQuotaExhausted, ResetsAt: &within,
		}},
		{"quota_exhausted beyond the cap", relayproto.ErrorObject{
			Code: relayproto.CodeQuotaExhausted, ResetsAt: &beyond,
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := relaytest.New(t, relaytest.Options{})
			c := dialerClient(t, r, "dialer")
			r.RefuseNext(relayproto.PathDials, relayproto.ErrorBody{Error: tc.body})
			refusedAt := time.Now()
			_, err := c.Dial(context.Background(), r.Addr(), "id", PurposeLink)
			e := asRelayError(t, err)
			if e.DialWaitUntil.IsZero() {
				t.Fatalf("DialWaitUntil = %v, want the wait's end", e.DialWaitUntil)
			}
			if e.DialWaitUntil.After(refusedAt.Add(10*time.Minute + time.Second)) {
				t.Fatalf("DialWaitUntil = %v, want no later than the refusal plus ten minutes", e.DialWaitUntil)
			}
			if held := c.States()[0].DialWaitUntil; !e.DialWaitUntil.Equal(held) {
				t.Fatalf("error DialWaitUntil = %v, want the record's %v", e.DialWaitUntil, held)
			}
			_, err = c.Dial(context.Background(), r.Addr(), "id", PurposeLink)
			held := asRelayError(t, err)
			if !held.DialWaitUntil.Equal(e.DialWaitUntil) {
				t.Fatalf("held dial DialWaitUntil = %v, want %v", held.DialWaitUntil, e.DialWaitUntil)
			}
		})
	}
}

// TestDialWaitUntilRendezvousIDWait checks that dial_rate_limited's per-id wait
// carries its end in the refusal and in the next dial to that id, while the
// record's own dial wait stays unset.
func TestDialWaitUntilRendezvousIDWait(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	c := dialerClient(t, r, "dialer")
	retry := int64(3000)
	r.RefuseNext(relayproto.PathDials, relayproto.ErrorBody{Error: relayproto.ErrorObject{
		Code: relayproto.CodeDialRateLimited, RetryAfterMS: &retry,
	}})
	refusedAt := time.Now()
	_, err := c.Dial(context.Background(), r.Addr(), "idA", PurposeLink)
	e := asRelayError(t, err)
	if e.DialWaitUntil.IsZero() {
		t.Fatalf("DialWaitUntil = %v, want the id wait's end", e.DialWaitUntil)
	}
	if e.DialWaitUntil.After(refusedAt.Add(10*time.Minute + time.Second)) {
		t.Fatalf("DialWaitUntil = %v, want no later than the refusal plus ten minutes", e.DialWaitUntil)
	}
	if st := c.States()[0]; !st.DialWaitUntil.IsZero() {
		t.Fatalf("record DialWaitUntil = %v, want none for a per-id wait", st.DialWaitUntil)
	}
	_, err = c.Dial(context.Background(), r.Addr(), "idA", PurposeLink)
	held := asRelayError(t, err)
	if !held.DialWaitUntil.Equal(e.DialWaitUntil) {
		t.Fatalf("held dial DialWaitUntil = %v, want %v", held.DialWaitUntil, e.DialWaitUntil)
	}
}

// TestDialWaitUntilWithoutWait checks that a refusal that sets no dial wait
// leaves DialWaitUntil zero.
func TestDialWaitUntilWithoutWait(t *testing.T) {
	cases := []struct {
		name string
		body relayproto.ErrorObject
	}{
		{"user_limit without a stated wait", relayproto.ErrorObject{
			Code: relayproto.CodeUserLimit, Limit: relayproto.LimitRelayedConnections,
		}},
		{"relay_full", relayproto.ErrorObject{
			Code: relayproto.CodeRelayFull, Limit: relayproto.LimitMaxRelayedConnections,
		}},
		{"target_not_registered", relayproto.ErrorObject{Code: relayproto.CodeTargetNotRegistered}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := relaytest.New(t, relaytest.Options{})
			c := dialerClient(t, r, "dialer")
			r.RefuseNext(relayproto.PathDials, relayproto.ErrorBody{Error: tc.body})
			_, err := c.Dial(context.Background(), r.Addr(), "id", PurposeLink)
			if e := asRelayError(t, err); !e.DialWaitUntil.IsZero() {
				t.Fatalf("DialWaitUntil = %v, want zero", e.DialWaitUntil)
			}
		})
	}
}

// startCertSwitchServer starts a TLS server for 127.0.0.1 that presents a
// trusted certificate, and a self-signed one for every handshake after it
// answers a request with answer. It returns the server's address and the pool
// that trusts the first certificate.
func startCertSwitchServer(t testing.TB, answer func(http.ResponseWriter, *http.Request)) (string, *x509.CertPool) {
	t.Helper()
	ca := newVerifyCA(t)
	trusted := ca.leafWithKey(t, []net.IP{net.ParseIP("127.0.0.1")})
	self := selfSignedTLS(t, []net.IP{net.ParseIP("127.0.0.1")})
	var mu sync.Mutex
	cert := trusted
	ts := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		cert = self
		mu.Unlock()
		answer(w, r)
	}))
	ts.Config.ErrorLog = log.New(io.Discard, "", 0)
	ts.TLS = &tls.Config{GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
		mu.Lock()
		defer mu.Unlock()
		return &tls.Config{
			Certificates: []tls.Certificate{cert},
			NextProtos:   []string{"http/1.1"},
		}, nil
	}}
	ts.StartTLS()
	t.Cleanup(ts.Close)
	return ts.Listener.Addr().String(), ca.roots
}

// TestDialDataConnRefusalNamesTheStartupOption checks that a data connection's
// certificate refusal gives the startup-option remedy when the client's
// entries came from startup options.
func TestDialDataConnRefusalNamesTheStartupOption(t *testing.T) {
	addr, roots := startCertSwitchServer(t, func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(relayproto.DialResponse{
			DialID:      strings.Repeat("a", 22),
			Token:       relayproto.TokenPrefix + strings.Repeat("a", 78),
			ExpiresInMS: 60000,
			Endpoints: []relayproto.Endpoint{{
				Protocol: relayproto.ProtocolWebSocket,
				URL:      "wss://" + r.Host + relayproto.PathConnect,
			}},
			Address: r.Host,
		})
	})
	entry := config.RelayEntry{Name: "home", Address: addr, APIKey: validKey("a")}
	c, err := New(Options{
		Identity:    relaytest.NewIdentity(t),
		Settings:    &fakeSettings{relays: []config.RelayEntry{entry}, dial: 2 * time.Second},
		OnAccepted:  func(net.Conn, Purpose) {},
		RootCAs:     roots,
		EntrySource: EntryFromStartupOption,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(c.Close)
	_, derr := c.Dial(context.Background(), addr, "id", PurposeLink)
	e := asRelayError(t, derr)
	if e.Reason != CertificateUnverified {
		t.Fatalf("reason = %v, want CertificateUnverified: %v", e.Reason, derr)
	}
	if got := e.Error(); !strings.Contains(got, selfSignedStartupSentence) {
		t.Errorf("text = %q, want the startup-option remedy %q", got, selfSignedStartupSentence)
	}
}

// dialSourceCases pairs each entry source with a test name.
var dialSourceCases = []struct {
	name   string
	source EntrySource
}{
	{"config file", EntryFromConfigFile},
	{"startup option", EntryFromStartupOption},
}

// TestDialNoKeyRecordsEntrySource checks that a NoKey failure records where the
// client's entries came from and gives that source's text.
func TestDialNoKeyRecordsEntrySource(t *testing.T) {
	want := map[EntrySource]string{
		EntryFromConfigFile: "no API key for the relay named in the address: relay.example.test has no entry in relays.yaml; add one with peers relay add",
		EntryFromStartupOption: "no API key for the relay named in the address: relay.example.test has no --relay option in the session's MCP server configuration; " +
			"add one, with its key in its PEERS_RELAY_API_KEY_<NAME> variable, and restart the session; " +
			"a --relay option replaces every relay entry stored in the session's persistence directory",
	}
	for _, tt := range dialSourceCases {
		t.Run(tt.name, func(t *testing.T) {
			c, err := New(Options{
				Identity:    relaytest.NewIdentity(t),
				Settings:    &fakeSettings{},
				OnAccepted:  func(net.Conn, Purpose) {},
				EntrySource: tt.source,
			})
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			t.Cleanup(c.Close)
			_, derr := c.Dial(context.Background(), "relay.example.test:443", "id", PurposeLink)
			e := asRelayError(t, derr)
			if e.Reason != NoKey {
				t.Fatalf("reason = %v, want NoKey", e.Reason)
			}
			if got := e.source; got != tt.source {
				t.Errorf("source = %v, want %v", got, tt.source)
			}
			if got := e.Error(); got != want[tt.source] {
				t.Errorf("text = %q, want %q", got, want[tt.source])
			}
		})
	}
}

// TestDialStartupOptionPersistDirTexts checks the texts a client with a
// persistence directory gives: NoKey names the between-sessions add command,
// and a key-refused stored entry whose api_key_env is not the default variable
// names that variable and the between-sessions change command in Dial and in
// the status detail.
func TestDialStartupOptionPersistDirTexts(t *testing.T) {
	const persistDir = "/checkout/persist"
	c, err := New(Options{
		Identity:    relaytest.NewIdentity(t),
		Settings:    &fakeSettings{},
		OnAccepted:  func(net.Conn, Purpose) {},
		EntrySource: EntryFromStartupOption,
		PersistDir:  persistDir,
		LookupEnv:   emptyEnv,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(c.Close)
	_, derr := c.Dial(context.Background(), "relay.example.test:443", "id", PurposeLink)
	e := asRelayError(t, derr)
	wantNoKey := "no API key for the relay named in the address: relay.example.test has no --relay option in the session's MCP server configuration; " +
		"add one, with its key in its PEERS_RELAY_API_KEY_<NAME> variable, and restart the session; " +
		"between sessions, peers relay add <entry name> --address <host:port> --dir " + persistDir + " adds a stored entry, its key in PEERS_RELAY_API_KEY_<NAME>"
	if got := e.Error(); got != wantNoKey {
		t.Errorf("NoKey text = %q, want %q", got, wantNoKey)
	}

	r := relaytest.New(t, relaytest.Options{})
	entry := config.RelayEntry{Name: "ci", Address: r.Addr(), APIKey: validKey("a"), APIKeyEnv: "CI_RELAY_KEY", Register: true}
	settings := &fakeSettings{
		relays: []config.RelayEntry{entry},
		min:    40 * time.Millisecond,
		max:    80 * time.Millisecond,
		grace:  200 * time.Millisecond,
		dial:   2 * time.Second,
	}
	c2, err := New(Options{
		Identity:    relaytest.NewIdentity(t),
		Settings:    settings,
		OnAccepted:  func(net.Conn, Purpose) {},
		RootCAs:     r.RootCAs(),
		EntrySource: EntryFromStartupOption,
		PersistDir:  persistDir,
		LookupEnv:   emptyEnv,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(c2.Close)
	registerOnce(t, c2)
	if !r.InjectEvent(relayproto.EventKeyInvalid, relayproto.KeyInvalid{Code: relayproto.CodeKeyRevoked}) {
		t.Fatal("no open stream to inject key_invalid on")
	}
	waitFor(t, 5*time.Second, "registration failed", func() bool { return stateOf(c2) == RegistrationFailed })
	_, derr = c2.Dial(context.Background(), r.Addr(), "id", PurposeLink)
	e = asRelayError(t, derr)
	tail := "; this relay is not used until the session restarts with a new key in CI_RELAY_KEY or a new --relay option for it; " +
		"between sessions, peers relay change ci --dir " + persistDir + " changes the stored entry"
	want := "relay rejected the API key: relay ci (" + relayaddr.Display(r.Addr()) + "): the key was revoked" + tail
	if got := e.Error(); got != want {
		t.Errorf("Dial text = %q, want %q", got, want)
	}
	if got := c2.States()[0].Detail; got != "relay rejected the API key: the key was revoked"+tail {
		t.Errorf("status detail = %q, want the same tail with CI_RELAY_KEY", got)
	}
	if strings.Contains(e.Error(), "PEERS_RELAY_API_KEY_CI") {
		t.Errorf("Dial text %q names the default variable instead of CI_RELAY_KEY", e.Error())
	}
}

// TestDialStoppedRecordRecordsEntrySource checks that a key-rejected stop
// records where the entries came from, and that Dial and the status detail give
// that source's text.
func TestDialStoppedRecordRecordsEntrySource(t *testing.T) {
	for _, tt := range dialSourceCases {
		t.Run(tt.name, func(t *testing.T) {
			r := relaytest.New(t, relaytest.Options{})
			entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
			c := newTestClientWithSource(t, r, entry, relaytest.NewIdentity(t), nil, tt.source)
			registerOnce(t, c)
			if !r.InjectEvent(relayproto.EventKeyInvalid, relayproto.KeyInvalid{Code: relayproto.CodeKeyRevoked}) {
				t.Fatal("no open stream to inject key_invalid on")
			}
			waitFor(t, 5*time.Second, "registration failed", func() bool { return stateOf(c) == RegistrationFailed })
			_, err := c.Dial(context.Background(), r.Addr(), "id", PurposeLink)
			e := asRelayError(t, err)
			if e.Stopped != StoppedKeyRejected || e.Reason != KeyRejected {
				t.Fatalf("error = %+v, want a key-rejected stop", e)
			}
			if got := e.source; got != tt.source {
				t.Errorf("Dial error source = %v, want %v", got, tt.source)
			}
			label := "relay home (" + relayaddr.Display(r.Addr()) + ")"
			tail := map[EntrySource]string{
				EntryFromConfigFile:    "; this relay is not used until its entry changes, with peers relay change home or in relays.yaml, or the Broker restarts",
				EntryFromStartupOption: "; this relay is not used until the session restarts with a new key in PEERS_RELAY_API_KEY_HOME or a new --relay option for it; a --relay option replaces every relay entry stored in the session's persistence directory",
			}[tt.source]
			if got, want := e.Error(), "relay rejected the API key: "+label+": the key was revoked"+tail; got != want {
				t.Errorf("Dial text = %q, want %q", got, want)
			}
			if got, want := c.States()[0].Detail, "relay rejected the API key: the key was revoked"+tail; got != want {
				t.Errorf("status detail = %q, want %q", got, want)
			}
		})
	}
}

// TestDialSupersededRecordRecordsEntrySource checks that a stop after a
// supersession records where the entries came from, and that Dial and the
// status detail give that source's text.
func TestDialSupersededRecordRecordsEntrySource(t *testing.T) {
	for _, tt := range dialSourceCases {
		t.Run(tt.name, func(t *testing.T) {
			r := relaytest.New(t, relaytest.Options{})
			identity := relaytest.NewIdentity(t)
			entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
			c := newTestClientWithSource(t, r, entry, identity, nil, tt.source)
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
			_, err = c.Dial(context.Background(), r.Addr(), "id", PurposeLink)
			e := asRelayError(t, err)
			if e.Stopped != StoppedSuperseded {
				t.Fatalf("stopped = %v, want StoppedSuperseded", e.Stopped)
			}
			if got := e.source; got != tt.source {
				t.Errorf("Dial error source = %v, want %v", got, tt.source)
			}
			detail := map[EntrySource]string{
				EntryFromConfigFile:    "its registration was superseded by another registration under the same identity; it is used again when its entry changes, with peers relay change home or in relays.yaml, or the Broker restarts",
				EntryFromStartupOption: "its registration was superseded by another registration under the same identity; it is used again when the session restarts",
			}[tt.source]
			label := "relay home (" + relayaddr.Display(r.Addr()) + ")"
			if got, want := e.Error(), label+" is not used: "+detail; got != want {
				t.Errorf("Dial text = %q, want %q", got, want)
			}
			if got := c.States()[0].Detail; got != detail {
				t.Errorf("status detail = %q, want %q", got, detail)
			}
		})
	}
}
