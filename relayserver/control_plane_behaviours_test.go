package relayserver

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/pkg/relay/relayws"
)

// usageFor returns the snapshot record for user, or false.
func usageFor(snap Snapshot, user string) (UsageRecord, bool) {
	for _, record := range snap.Usage {
		if record.User == user {
			return record, true
		}
	}
	return UsageRecord{}, false
}

// TestSetUsersDropsDepartedUsersUsage checks that adopting a source that no
// longer holds a relay user drops that user's usage counters.
func TestSetUsersDropsDepartedUsersUsage(t *testing.T) {
	srv, _, _, _, _ := newRoutingServer(t)
	srv.meter.add("bob", 5)
	if _, ok := usageFor(srv.Snapshot(), "bob"); !ok {
		t.Fatal("bob has no usage before the adoption")
	}

	next := newMemUsers()
	next.add(keyHash(routingKey), KeyInfo{User: "alice", KeyID: "abcd1234", State: KeyValid})
	finish := srv.SetUsers(next)
	finish()

	if _, ok := usageFor(srv.Snapshot(), "bob"); ok {
		t.Fatal("bob's usage was kept after a source that does not hold bob was adopted")
	}
}

// errorOf decodes an error body from a response.
func errorOf(t *testing.T, resp *http.Response) relayproto.ErrorBody {
	t.Helper()
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	decoded, err := relayproto.DecodeErrorBody(body)
	if err != nil {
		t.Fatalf("decode error body %q: %v", body, err)
	}
	return decoded
}

// userLimits is a mutable per-user LimitSource for tests that change a limit
// between a dial and its splice.
type userLimits struct {
	mu     sync.Mutex
	byUser map[string]Limits
	def    Limits
}

func newUserLimits() *userLimits {
	return &userLimits{byUser: map[string]Limits{}, def: DefaultLimits()}
}

func (u *userLimits) LimitsFor(user string) Limits {
	u.mu.Lock()
	defer u.mu.Unlock()
	if limits, ok := u.byUser[user]; ok {
		return limits
	}
	return u.def
}

func (u *userLimits) set(user string, limits Limits) {
	u.mu.Lock()
	u.byUser[user] = limits
	u.mu.Unlock()
}

// TestReconfigureAppliesRelayLimit checks that a Reconfigure lowering the
// relay-wide relayed-connection ceiling refuses the next dial as relay_full.
func TestReconfigureAppliesRelayLimit(t *testing.T) {
	srv, ts, _, clock, _ := newDialServer(t)
	defer ts.Close()
	cfg := srv.config()
	cfg.MaxRelayedConnections = 1
	if err := srv.Reconfigure(cfg); err != nil {
		t.Fatalf("Reconfigure: %v", err)
	}
	target := newRegFixture(t, srv.config().Address, 81)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)
	dialerToken, targetToken := dialAcceptOn(t, srv, ts, reader, target.rid)
	first, second := openBoth(t, ts, dialerToken, targetToken)
	defer func() { _ = first.Close() }()
	defer func() { _ = second.Close() }()

	call := advanceUntilResult(t, clock, startDialPerforming(context.Background(), ts, routingKey, target.rid))
	if call.err != nil {
		t.Fatalf("dial: %v", call.err)
	}
	body, err := relayproto.DecodeErrorBody(call.body)
	if err != nil {
		t.Fatalf("decode dial answer %q: %v", call.body, err)
	}
	if body.Error.Code != relayproto.CodeRelayFull || body.Error.Limit != relayproto.LimitMaxRelayedConnections {
		t.Fatalf("dial after Reconfigure: status %d code %q limit %q, want relay_full max_relayed_connections", call.status, body.Error.Code, body.Error.Limit)
	}
}

// TestRunMinuteSavesUsage checks that the per-minute loop writes usage to the
// store.
func TestRunMinuteSavesUsage(t *testing.T) {
	srv, _, clock, _, store := newRoutingServer(t)
	_, errCh := serveOn(t, srv)
	defer shutdownServe(t, srv, errCh)
	clock.WaitArmedFor(t, time.Minute)
	srv.meter.add("alice", 5)
	before := store.calls()
	clock.Advance(time.Minute)
	waitFor(t, func() bool { return store.calls() > before })
}

// TestKeepaliveResetsRegistrationTimeout checks that a keepalive outside the
// five-second spacing restarts the registration timeout, so the registration
// outlives its original deadline.
func TestKeepaliveResetsRegistrationTimeout(t *testing.T) {
	srv, _, clock, _, _ := newRoutingServer(t)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 82)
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
	// Six seconds is past the five-second spacing the design states, so this
	// keepalive must restart the registration timeout.
	clock.Advance(6 * time.Second)
	rec := doRequest(srv.Handler(), http.MethodPost, relayproto.PathRegistrations+"/"+regID+"/keepalive", routingKey, "", nil)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("keepalive status = %d", rec.Code)
	}
	// The keepalive must arm a fresh RegistrationTimeout; without the reset no
	// such timer appears and the wait below fails.
	clock.WaitArmedFor(t, cfg.RegistrationTimeout)
	// Go past the original deadline but not the reset one: only the reset keeps
	// the registration open here.
	clock.Advance(cfg.RegistrationTimeout - 6*time.Second + time.Second)
	rec = doRequest(srv.Handler(), http.MethodPost, relayproto.PathRegistrations+"/"+regID+"/keepalive", routingKey, "", nil)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("keepalive after the original deadline status = %d, the reset did not hold the registration open", rec.Code)
	}
}

// TestAuthenticatedNotFoundClosesConnection checks that an authenticated 404
// closes the connection after its answer.
func TestAuthenticatedNotFoundClosesConnection(t *testing.T) {
	srv, _, _, _, _ := newRoutingServer(t)
	addr, errCh := serveOn(t, srv)
	defer shutdownServe(t, srv, errCh)
	conn, br := dialServe(t, addr)
	defer func() { _ = conn.Close() }()
	unknown := strings.Repeat("a", 22)
	if _, err := io.WriteString(conn, "POST "+relayproto.PathRegistrations+"/"+unknown+"/keepalive HTTP/1.1\r\nHost: relay.example\r\nAuthorization: Bearer "+routingKey+"\r\nContent-Length: 0\r\n\r\n"); err != nil {
		t.Fatalf("write request: %v", err)
	}
	resp := readHTTP(t, br, http.MethodPost)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", resp.StatusCode)
	}
	_ = drainResponse(t, resp)
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := br.ReadByte(); !errors.Is(err, io.EOF) {
		t.Fatalf("the connection stayed open after an authenticated 404: %v", err)
	}
}

// dialAcceptOn dials one registration, accepts it and returns both data tokens.
func dialAcceptOn(t *testing.T, srv *Server, ts *httptest.Server, reader *bufio.Reader, rid string) (string, string) {
	t.Helper()
	dialCh := startDialPerforming(context.Background(), ts, routingKey, rid)
	dialData := readSSEEvent(t, reader, relayproto.EventDial)
	event, err := relayproto.DecodeEvent(relayproto.EventDial, dialData)
	if err != nil {
		t.Fatalf("decode dial: %v", err)
	}
	notification := event.(relayproto.Dial)
	rec := doRequest(srv.Handler(), http.MethodPost, relayproto.PathDials+"/"+notification.DialID+"/accept", bobKey, "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("accept status = %d: %s", rec.Code, rec.Body.String())
	}
	accept, err := relayproto.DecodeAcceptResponse(rec.Body.Bytes())
	if err != nil {
		t.Fatalf("decode accept: %v", err)
	}
	call := <-dialCh
	if call.status != http.StatusOK {
		t.Fatalf("dial status = %d: %s", call.status, call.body)
	}
	dialResp, err := relayproto.DecodeDialResponse(call.body)
	if err != nil {
		t.Fatalf("decode dial answer: %v", err)
	}
	return dialResp.Token, accept.Token
}

// openBoth opens both data connections and returns them once joined.
func openBoth(t *testing.T, ts *httptest.Server, dialerToken, targetToken string) (*relayws.Conn, *relayws.Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	results := make(chan dataResult, 2)
	go func() { results <- openDataConn(ctx, ts, dialerToken) }()
	go func() { results <- openDataConn(ctx, ts, targetToken) }()
	first, second := <-results, <-results
	if first.err != nil {
		t.Fatalf("first data connection: %v", first.err)
	}
	if second.err != nil {
		t.Fatalf("second data connection: %v", second.err)
	}
	return first.conn, second.conn
}

// TestDialRefusedNotifiesRegistration checks that a dial refused because the
// target holds the most relayed connections writes dial_refused on the target's
// registration stream.
func TestDialRefusedNotifiesRegistration(t *testing.T) {
	srv, ts, _, clock, _ := newDialServer(t)
	defer ts.Close()
	limits := newUserLimits()
	srv.ledger.setLimits(limits)
	target := newRegFixture(t, srv.config().Address, 83)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	// Take the target's one relayed connection, then cap the target at one
	// while the dialer keeps its headroom.
	dialerToken, targetToken := dialAcceptOn(t, srv, ts, reader, target.rid)
	first, second := openBoth(t, ts, dialerToken, targetToken)
	defer func() { _ = first.Close() }()
	defer func() { _ = second.Close() }()
	// Let the first connection's handshake share window expire, so the second
	// dial is refused by the target's relayed-connection limit rather than its
	// share of the target.
	clock.Advance(handshakeWindow + time.Second)
	limits.set("bob", Limits{RelayedConnections: 1})

	// A second dial to the capped target is refused and the target is told.
	startDialPerforming(context.Background(), ts, routingKey, target.rid)
	data := readSSEEvent(t, reader, relayproto.EventDialRefused)
	event, err := relayproto.DecodeEvent(relayproto.EventDialRefused, data)
	if err != nil {
		t.Fatalf("decode dial_refused: %v", err)
	}
	if event.(relayproto.DialRefused).Limit != relayproto.LimitRelayedConnections {
		t.Fatalf("dial_refused limit = %q", event.(relayproto.DialRefused).Limit)
	}
}

// TestExpiredTokenRefused checks that a data connection presenting a token past
// its expiry is refused token_expired.
func TestExpiredTokenRefused(t *testing.T) {
	env := newServeDialEnv(t)
	_, targetToken, err := benchmarkDial(env.srv, 0)
	if err != nil {
		t.Fatalf("seed dial: %v", err)
	}
	env.clock.Advance(env.srv.config().TokenLifetime + time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	result := openDataConnAddr(ctx, env.addr, targetToken)
	if result.err == nil {
		_ = result.conn.Close()
		t.Fatal("an expired token completed the data-connection handshake")
	}
	if result.resp == nil || result.resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status = %v, want 401 token_expired", result.resp)
	}
	if body := errorOf(t, result.resp); body.Error.Code != relayproto.CodeTokenExpired {
		t.Fatalf("code = %q, want token_expired", body.Error.Code)
	}
}

// TestSpliceRefusalTargetBusy checks that a splice refused because the target
// reached its relayed-connection limit answers both data connections
// target_unavailable target_busy.
func TestSpliceRefusalTargetBusy(t *testing.T) {
	env := newServeDialEnv(t)
	limits := newUserLimits()
	env.srv.ledger.setLimits(limits)
	regResp, reader, rid := env.register(t, 86)
	defer func() { _ = regResp.Body.Close() }()

	// One relayed connection already counts against the target.
	dialerToken, targetToken := env.dialAccept(t, reader, rid)
	first, second := env.spliceData(t, dialerToken, targetToken)
	defer func() { _ = first.Close() }()
	defer func() { _ = second.Close() }()

	// Keep headroom for the second dial to pass its checks, then lower the
	// target's ceiling before its data connections splice.
	limits.set("bob", Limits{RelayedConnections: 4})
	secondDialer, secondTarget := env.dialAccept(t, reader, rid)
	limits.set("bob", Limits{RelayedConnections: 1})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	results := make(chan dataResult, 2)
	go func() { results <- openDataConnAddr(ctx, env.addr, secondDialer) }()
	go func() { results <- openDataConnAddr(ctx, env.addr, secondTarget) }()
	for i := 0; i < 2; i++ {
		result := <-results
		if result.err == nil {
			_ = result.conn.Close()
			t.Fatal("a data connection was accepted past the target's relayed-connection limit")
		}
		if result.resp == nil || result.resp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("status = %v, want 503 target_busy", result.resp)
		}
		body := errorOf(t, result.resp)
		if body.Error.Code != relayproto.CodeTargetUnavailable || body.Error.Cause != relayproto.CauseTargetBusy {
			t.Fatalf("code = %q cause = %q, want target_unavailable target_busy", body.Error.Code, body.Error.Cause)
		}
	}
}

// selfDialAdmissionWait bounds how long a test waits for a same-user dial to be
// refused at the request before taking the relay to have admitted it.
const selfDialAdmissionWait = 2 * time.Second

// acceptSelfDial accepts the dial the registration just received and returns
// its two data tokens and the admitted dial's answer.
func acceptSelfDial(t *testing.T, ts *httptest.Server, reader *bufio.Reader, key string, dialCh <-chan dialCall) (string, string, dialCall) {
	t.Helper()
	data := readSSEEvent(t, reader, relayproto.EventDial)
	event, err := relayproto.DecodeEvent(relayproto.EventDial, data)
	if err != nil {
		t.Fatalf("decode dial: %v", err)
	}
	notification := event.(relayproto.Dial)

	req, err := http.NewRequest(http.MethodPost, ts.URL+relayproto.PathDials+"/"+notification.DialID+"/accept", nil)
	if err != nil {
		t.Fatalf("new accept request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+key)
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatalf("accept request: %v", err)
	}
	acceptBody, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("accept status = %d: %s", resp.StatusCode, acceptBody)
	}
	accept, err := relayproto.DecodeAcceptResponse(acceptBody)
	if err != nil {
		t.Fatalf("decode accept: %v", err)
	}

	call := <-dialCh
	if call.err != nil {
		t.Fatalf("dial request: %v", call.err)
	}
	if call.status != http.StatusOK {
		t.Fatalf("dial status = %d: %s", call.status, call.body)
	}
	dialResp, err := relayproto.DecodeDialResponse(call.body)
	if err != nil {
		t.Fatalf("decode dial response: %v", err)
	}
	return dialResp.Token, accept.Token, call
}

// joinDataConn opens both data connections of an accepted dial and returns them
// joined, failing the test when either is refused.
func joinDataConn(t *testing.T, ts *httptest.Server, dialerToken, targetToken string) (*relayws.Conn, *relayws.Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	results := make(chan dataResult, 2)
	go func() { results <- openDataConn(ctx, ts, dialerToken) }()
	go func() { results <- openDataConn(ctx, ts, targetToken) }()
	first, second := <-results, <-results
	if first.err != nil {
		t.Fatalf("first data connection: %v", first.err)
	}
	if second.err != nil {
		t.Fatalf("second data connection: %v", second.err)
	}
	return first.conn, second.conn
}

// joinRefusal opens both data connections of an accepted dial and returns the
// refusal both received, failing the test when either is joined.
func joinRefusal(t *testing.T, ts *httptest.Server, dialerToken, targetToken string) relayproto.ErrorObject {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	results := make(chan dataResult, 2)
	go func() { results <- openDataConn(ctx, ts, dialerToken) }()
	go func() { results <- openDataConn(ctx, ts, targetToken) }()
	var refusal relayproto.ErrorObject
	for i := 0; i < 2; i++ {
		result := <-results
		if result.err == nil {
			_ = result.conn.Close()
			t.Fatal("a data connection joined a dial that was expected to be refused")
		}
		if result.resp == nil {
			t.Fatalf("data connection %d: %v", i+1, result.err)
		}
		refusal = errorOf(t, result.resp).Error
	}
	return refusal
}

// admitSelfDial starts and accepts a same-user dial without joining its data
// connections, returning its tokens.
func admitSelfDial(t *testing.T, ts *httptest.Server, reader *bufio.Reader, key, rid string) (string, string) {
	t.Helper()
	dialCh := startDialPerforming(context.Background(), ts, key, rid)
	dialerToken, targetToken, _ := acceptSelfDial(t, ts, reader, key, dialCh)
	return dialerToken, targetToken
}

// joinSelfDial dials a registration of the same relay user, joins both data
// connections and returns them open, so their counts stay held.
func joinSelfDial(t *testing.T, ts *httptest.Server, reader *bufio.Reader, key, rid string) (*relayws.Conn, *relayws.Conn) {
	t.Helper()
	dialCh := startDialPerforming(context.Background(), ts, key, rid)
	dialerToken, targetToken, _ := acceptSelfDial(t, ts, reader, key, dialCh)
	return joinDataConn(t, ts, dialerToken, targetToken)
}

// selfDialOutcome starts a dial to a registration of the same relay user. When
// the relay refuses the dial at the request it returns that answer. Otherwise
// it accepts the dial and opens both data connections, returning the join's
// refusal, so a test can report what the dialer saw in its place.
func selfDialOutcome(t *testing.T, ts *httptest.Server, reader *bufio.Reader, key, rid string) (dialCall, *relayproto.ErrorObject) {
	t.Helper()
	dialCh := startDialPerforming(context.Background(), ts, key, rid)
	select {
	case call := <-dialCh:
		return call, nil
	case <-time.After(selfDialAdmissionWait):
	}

	dialerToken, targetToken, call := acceptSelfDial(t, ts, reader, key, dialCh)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	results := make(chan dataResult, 2)
	go func() { results <- openDataConn(ctx, ts, dialerToken) }()
	go func() { results <- openDataConn(ctx, ts, targetToken) }()
	var join relayproto.ErrorObject
	for i := 0; i < 2; i++ {
		result := <-results
		if result.err == nil {
			_ = result.conn.Close()
			t.Fatal("a data connection joined a dial that was expected to be refused")
		}
		if result.resp == nil {
			t.Fatalf("data connection %d: %v", i+1, result.err)
		}
		join = errorOf(t, result.resp).Error
	}
	return call, &join
}

// wantSelfDialRefused checks that a same-user dial was refused at the request
// with 429 user_limit naming relayed_connections, or reports the join refusal
// the relay gave instead.
func wantSelfDialRefused(t *testing.T, call dialCall, join *relayproto.ErrorObject) {
	t.Helper()
	if join != nil {
		t.Fatalf("the dial was admitted and its join refused with %q cause %q, want the dial refused 429 user_limit naming relayed_connections", join.Code, join.Cause)
	}
	if call.err != nil {
		t.Fatalf("dial request: %v", call.err)
	}
	if call.status != http.StatusTooManyRequests {
		t.Fatalf("dial status = %d, want 429: %s", call.status, call.body)
	}
	body, err := relayproto.DecodeErrorBody(call.body)
	if err != nil {
		t.Fatalf("decode dial error %q: %v", call.body, err)
	}
	if body.Error.Code != relayproto.CodeUserLimit || body.Error.Limit != relayproto.LimitRelayedConnections {
		t.Fatalf("dial refusal = code %q limit %q, want user_limit naming relayed_connections", body.Error.Code, body.Error.Limit)
	}
}

// TestSelfDialBeyondTheLimit checks REQ-relay-094 and REQ-relay-024: a dial
// whose dialer and target are the same relay user is refused at the request,
// naming the limit on relayed connections, when joining it would put the user
// past that limit counting both sides.
func TestSelfDialBeyondTheLimit(t *testing.T) {
	t.Run("limit one", func(t *testing.T) {
		srv, ts, _, _, _ := newDialServer(t)
		defer ts.Close()
		limits := newUserLimits()
		limits.set("bob", Limits{RelayedConnections: 1})
		srv.ledger.setLimits(limits)
		target := newRegFixture(t, srv.config().Address, 90)
		resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
		defer func() { _ = resp.Body.Close() }()
		readSSEEvent(t, reader, relayproto.EventRegistered)

		call, join := selfDialOutcome(t, ts, reader, bobKey, target.rid)
		wantSelfDialRefused(t, call, join)
	})
	t.Run("one slot left", func(t *testing.T) {
		srv, ts, _, _, _ := newDialServer(t)
		defer ts.Close()
		limits := newUserLimits()
		limits.set("bob", Limits{RelayedConnections: 3})
		srv.ledger.setLimits(limits)
		target := newRegFixture(t, srv.config().Address, 91)
		resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
		defer func() { _ = resp.Body.Close() }()
		readSSEEvent(t, reader, relayproto.EventRegistered)
		first, second := joinSelfDial(t, ts, reader, bobKey, target.rid)
		defer func() { _ = first.Close() }()
		defer func() { _ = second.Close() }()

		call, join := selfDialOutcome(t, ts, reader, bobKey, target.rid)
		wantSelfDialRefused(t, call, join)
	})
	t.Run("two dials waiting for the splice", func(t *testing.T) {
		srv, ts, _, _, _ := newDialServer(t)
		defer ts.Close()
		limits := newUserLimits()
		limits.set("bob", Limits{RelayedConnections: 4})
		srv.ledger.setLimits(limits)
		target := newRegFixture(t, srv.config().Address, 93)
		resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
		defer func() { _ = resp.Body.Close() }()
		readSSEEvent(t, reader, relayproto.EventRegistered)

		dialerOne, targetOne := admitSelfDial(t, ts, reader, bobKey, target.rid)
		dialerTwo, targetTwo := admitSelfDial(t, ts, reader, bobKey, target.rid)

		dialCh := startDialPerforming(context.Background(), ts, bobKey, target.rid)
		select {
		case call := <-dialCh:
			wantSelfDialRefused(t, call, nil)
		case <-time.After(selfDialAdmissionWait):
			// The relay admitted the third dial: show that an earlier admitted
			// dial is refused at the splice in its place.
			acceptSelfDial(t, ts, reader, bobKey, dialCh)
			first, second := joinDataConn(t, ts, dialerOne, targetOne)
			defer func() { _ = first.Close() }()
			defer func() { _ = second.Close() }()
			refusal := joinRefusal(t, ts, dialerTwo, targetTwo)
			t.Fatalf("a second admitted same-user dial was refused at the splice with %q cause %q, want the third dial refused at the request", refusal.Code, refusal.Cause)
		}

		first, second := joinDataConn(t, ts, dialerOne, targetOne)
		defer func() { _ = first.Close() }()
		defer func() { _ = second.Close() }()
		third, fourth := joinDataConn(t, ts, dialerTwo, targetTwo)
		defer func() { _ = third.Close() }()
		defer func() { _ = fourth.Close() }()
	})
	t.Run("REQ-relay-094 acceptance", func(t *testing.T) {
		srv, ts, _, _, _ := newDialServer(t)
		defer ts.Close()
		limits := newUserLimits()
		limits.set("bob", Limits{RelayedConnections: 4})
		srv.ledger.setLimits(limits)
		target := newRegFixture(t, srv.config().Address, 92)
		resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
		defer func() { _ = resp.Body.Close() }()
		readSSEEvent(t, reader, relayproto.EventRegistered)
		for i := 0; i < 2; i++ {
			first, second := joinSelfDial(t, ts, reader, bobKey, target.rid)
			defer func() { _ = first.Close() }()
			defer func() { _ = second.Close() }()
		}

		call, join := selfDialOutcome(t, ts, reader, bobKey, target.rid)
		wantSelfDialRefused(t, call, join)
	})
}

// TestRelayedConnectionClosedCountsDialerBytes checks that a relayed connection
// reports the bytes the dialer sent in RelayedConnectionClosed.
func TestRelayedConnectionClosedCountsDialerBytes(t *testing.T) {
	env := newServeDialEnv(t)
	regResp, reader, rid := env.register(t, 87)
	defer func() { _ = regResp.Body.Close() }()
	dialerToken, targetToken := env.dialAccept(t, reader, rid)

	type opened struct {
		conn   *relayws.Conn
		dialer bool
		err    error
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ch := make(chan opened, 2)
	go func() { r := openDataConnAddr(ctx, env.addr, dialerToken); ch <- opened{r.conn, true, r.err} }()
	go func() { r := openDataConnAddr(ctx, env.addr, targetToken); ch <- opened{r.conn, false, r.err} }()
	var dialerConn, targetConn *relayws.Conn
	for i := 0; i < 2; i++ {
		got := <-ch
		if got.err != nil {
			t.Fatalf("open data connection: %v", got.err)
		}
		if got.dialer {
			dialerConn = got.conn
		} else {
			targetConn = got.conn
		}
	}
	defer func() { _ = dialerConn.Close() }()
	defer func() { _ = targetConn.Close() }()
	payload := []byte("from the dialer")
	if err := dialerConn.WriteBinary(payload); err != nil {
		t.Fatalf("write: %v", err)
	}
	if got := readBinaryFrame(t, targetConn); !bytes.Equal(got, payload) {
		t.Fatalf("forwarded %q", got)
	}
	_ = dialerConn.WriteClose(1000, "")

	var closed RelayedConnectionClosed
	waitFor(t, func() bool {
		for _, event := range env.sink.recorded() {
			if ev, ok := event.(RelayedConnectionClosed); ok {
				closed = ev
				return true
			}
		}
		return false
	})
	if closed.BytesFromDialer != int64(len(payload)) {
		t.Fatalf("BytesFromDialer = %d, want %d", closed.BytesFromDialer, len(payload))
	}
}

// TestTextFrameClosesWithTextMessage checks that a text frame on a data
// connection makes the adapter report errFrameText, which the forwarder maps to
// the text_message close.
func TestTextFrameClosesWithTextMessage(t *testing.T) {
	conn := newFrameConn(t, maskedFrame(0x81, []byte("hello")))
	defer func() { _ = conn.Close() }()
	dc := newWSDataConn(conn)
	if _, err := dc.ReadMessage(make([]byte, relayws.MaxMessage)); !errors.Is(err, errFrameText) {
		t.Fatalf("ReadMessage on a text frame = %v, want errFrameText", err)
	}
}

// maskedFrame builds one masked client-to-server frame with the given opcode.
func maskedFrame(opcode byte, payload []byte) []byte {
	mask := [4]byte{0x11, 0x22, 0x33, 0x44}
	out := []byte{opcode, 0x80 | byte(len(payload))}
	out = append(out, mask[:]...)
	for i, b := range payload {
		out = append(out, b^mask[i%4])
	}
	return out
}

// newFrameConn builds a server-side relayws connection whose read side yields
// frame.
func newFrameConn(t *testing.T, frame []byte) *relayws.Conn {
	t.Helper()
	w := &frameReaderWriter{header: http.Header{}, r: bytes.NewReader(frame), conn: newGateConn()}
	conn, err := relayws.Accept(w, upgradeRequest(), relayws.ServerOptions{Subprotocol: relayproto.Subprotocol})
	if err != nil {
		t.Fatalf("Accept: %v", err)
	}
	if err := conn.Complete(); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	return conn
}

// frameReaderWriter answers a WebSocket upgrade over a canned reader.
type frameReaderWriter struct {
	header http.Header
	r      io.Reader
	conn   net.Conn
}

func (w *frameReaderWriter) Header() http.Header       { return w.header }
func (w *frameReaderWriter) Write([]byte) (int, error) { return 0, nil }
func (w *frameReaderWriter) WriteHeader(int)           {}
func (w *frameReaderWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return w.conn, bufio.NewReadWriter(bufio.NewReader(w.r), bufio.NewWriter(io.Discard)), nil
}
