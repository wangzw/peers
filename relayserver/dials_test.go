package relayserver

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
)

const bobKey = "prk_cccccccccccccccccccccccccccccccccccccccccccccccccccc"

type dialCall struct {
	status int
	body   []byte
	err    error
}

func newDialServer(t *testing.T) (*Server, *httptest.Server, *memUsers, *fakeClock, *recordingSink) {
	t.Helper()
	srv, users, clock, sink, _ := newRoutingServer(t)
	users.add(keyHash(bobKey), KeyInfo{User: "bob", KeyID: "wxyz2345", State: KeyValid})
	return srv, httptest.NewServer(srv.Handler()), users, clock, sink
}

// startDialPerforming starts a dial request and returns its result channel.
func startDialPerforming(ctx context.Context, ts *httptest.Server, key, rid string) <-chan dialCall {
	ch := make(chan dialCall, 1)
	go func() {
		body := `{"rendezvous_id":"` + rid + `"}`
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+relayproto.PathDials, strings.NewReader(body))
		if err != nil {
			ch <- dialCall{err: err}
			return
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+key)
		resp, err := ts.Client().Do(req)
		if err != nil {
			ch <- dialCall{err: err}
			return
		}
		defer func() { _ = resp.Body.Close() }()
		data, _ := io.ReadAll(resp.Body)
		ch <- dialCall{status: resp.StatusCode, body: data}
	}()
	return ch
}

// awaitDialCall reads a dial result, failing the test when it does not arrive
// within sseReadTimeout.
func awaitDialCall(t *testing.T, ch <-chan dialCall) dialCall {
	t.Helper()
	select {
	case call := <-ch:
		return call
	case <-time.After(sseReadTimeout):
		t.Fatalf("the dial did not finish within %v", sseReadTimeout)
		return dialCall{}
	}
}

// openTargetRegistration registers the fixture under key and returns its reader.
func openTargetRegistration(t *testing.T, srv *Server, ts *httptest.Server, key string, f regFixture) (*http.Response, *bufio.Reader) {
	t.Helper()
	cfg := srv.config()
	body := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), key), f.rid)
	return openRegistration(t, ts, key, body)
}

func TestDialSuccess(t *testing.T) {
	srv, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	cfg := srv.config()
	target := newRegFixture(t, cfg.Address, 20)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	dialCh := startDialPerforming(context.Background(), ts, routingKey, target.rid)
	dialData := readSSEEvent(t, reader, relayproto.EventDial)
	event, err := relayproto.DecodeEvent(relayproto.EventDial, dialData)
	if err != nil {
		t.Fatalf("decode dial: %v", err)
	}
	notification := event.(relayproto.Dial)
	if len(notification.Endpoints) != 1 || notification.Endpoints[0].Protocol != relayproto.ProtocolWebSocket {
		t.Fatalf("dial endpoints = %+v", notification.Endpoints)
	}

	rec := doRequest(srv.Handler(), http.MethodPost, relayproto.PathDials+"/"+notification.DialID+"/accept", bobKey, "", nil)
	if rec.Code != 200 {
		t.Fatalf("accept status = %d: %s", rec.Code, rec.Body.String())
	}
	accept, err := relayproto.DecodeAcceptResponse(rec.Body.Bytes())
	if err != nil {
		t.Fatalf("decode accept: %v", err)
	}

	call := <-dialCh
	if call.err != nil {
		t.Fatalf("dial request: %v", call.err)
	}
	if call.status != 200 {
		t.Fatalf("dial status = %d: %s", call.status, call.body)
	}
	dialResp, err := relayproto.DecodeDialResponse(call.body)
	if err != nil {
		t.Fatalf("decode dial answer: %v", err)
	}
	if dialResp.DialID != notification.DialID {
		t.Fatalf("dial id = %q", dialResp.DialID)
	}
	if dialResp.Address != cfg.Address {
		t.Fatalf("address = %q", dialResp.Address)
	}

	dialerParsed, err := parseToken(dialResp.Token)
	if err != nil || !dialerParsed.verify(srv.macKey, "alice", "abcd1234") {
		t.Fatalf("the dialer token does not verify: %v", err)
	}
	targetParsed, err := parseToken(accept.Token)
	if err != nil || !targetParsed.verify(srv.macKey, "bob", "wxyz2345") {
		t.Fatalf("the target token does not verify: %v", err)
	}
}

func TestDialNotRegistered(t *testing.T) {
	_, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	ch := startDialPerforming(context.Background(), ts, routingKey, strings.Repeat("a", 32))
	call := <-ch
	if call.err != nil {
		t.Fatalf("dial: %v", call.err)
	}
	if call.status != 404 {
		t.Fatalf("status = %d: %s", call.status, call.body)
	}
	var body relayproto.ErrorBody
	_ = json.Unmarshal(call.body, &body)
	if body.Error.Code != relayproto.CodeTargetNotRegistered {
		t.Fatalf("code = %q", body.Error.Code)
	}
}

// TestDialEndpointUsesWSS checks that the endpoint list of a dial names the
// connect path over wss at the relay's canonical address.
func TestDialEndpointUsesWSS(t *testing.T) {
	srv, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	cfg := srv.config()
	target := newRegFixture(t, cfg.Address, 85)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	startDialPerforming(ctx, ts, routingKey, target.rid)
	data := readSSEEvent(t, reader, relayproto.EventDial)
	event, err := relayproto.DecodeEvent(relayproto.EventDial, data)
	if err != nil {
		t.Fatalf("decode dial: %v", err)
	}
	endpoints := event.(relayproto.Dial).Endpoints
	if len(endpoints) != 1 {
		t.Fatalf("endpoints = %+v", endpoints)
	}
	want := "wss://" + cfg.Address + relayproto.PathConnect
	if endpoints[0].URL != want {
		t.Fatalf("endpoint URL = %q, want %q", endpoints[0].URL, want)
	}
}

// countRemainingEvents reads SSE events until the stream ends and returns how
// many of each it saw.
func countRemainingEvents(t *testing.T, reader *bufio.Reader) map[string]int {
	t.Helper()
	done := make(chan map[string]int, 1)
	go func() {
		counts := map[string]int{}
		name := ""
		for {
			line, err := reader.ReadString('\n')
			if err != nil {
				done <- counts
				return
			}
			line = strings.TrimRight(line, "\r\n")
			switch {
			case strings.HasPrefix(line, "event: "):
				name = strings.TrimPrefix(line, "event: ")
			case strings.HasPrefix(line, "data: "):
			case line == "":
				if name != "" {
					counts[name]++
					name = ""
				}
			}
		}
	}()
	select {
	case counts := <-done:
		return counts
	case <-time.After(sseReadTimeout):
		t.Fatalf("the registration stream did not end within %v", sseReadTimeout)
		return nil
	}
}

// TestDialRefusedNotifiesRegistrationOncePerMinute checks that a dial refused
// at the target's limit writes dial_refused at most once per minute per limit.
func TestDialRefusedNotifiesRegistrationOncePerMinute(t *testing.T) {
	srv, ts, _, clock, _ := newDialServer(t)
	defer ts.Close()
	cfg := srv.config()
	// A long registration timeout keeps the registration alive across the minute
	// below without keepalives.
	cfg.RegistrationTimeout = 5 * time.Minute
	cfg.IdleTimeout = 10 * time.Minute
	if err := srv.Reconfigure(cfg); err != nil {
		t.Fatalf("Reconfigure: %v", err)
	}
	limits := newUserLimits()
	srv.ledger.setLimits(limits)
	target := newRegFixture(t, cfg.Address, 86)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	// Hold one relayed connection so a later dial is refused at the target's
	// limit, then let the handshake share expire so the refusal is the limit's.
	dialerToken, targetToken := dialAcceptOn(t, srv, ts, reader, target.rid)
	first, second := openBoth(t, ts, dialerToken, targetToken)
	defer func() { _ = first.Close() }()
	defer func() { _ = second.Close() }()
	clock.Advance(handshakeWindow + time.Second)
	limits.set("bob", Limits{RelayedConnections: 1})

	// The first refusal is written.
	if call := awaitDialCall(t, startDialPerforming(context.Background(), ts, routingKey, target.rid)); call.status != http.StatusServiceUnavailable {
		t.Fatalf("first refused dial status = %d", call.status)
	}
	readSSEEvent(t, reader, relayproto.EventDialRefused)

	// Just under a minute later, a second refusal is still suppressed.
	clock.Advance(time.Minute - time.Second)
	if call := awaitDialCall(t, startDialPerforming(context.Background(), ts, routingKey, target.rid)); call.status != http.StatusServiceUnavailable {
		t.Fatalf("second refused dial status = %d", call.status)
	}

	// Past the minute a refusal is written again.
	clock.Advance(2 * time.Second)
	if call := awaitDialCall(t, startDialPerforming(context.Background(), ts, routingKey, target.rid)); call.status != http.StatusServiceUnavailable {
		t.Fatalf("third refused dial status = %d", call.status)
	}

	// Replace the registration so its stream ends after its queued events, then
	// count the dial_refused events written after the first was read: exactly
	// one, from the third dial.
	body := target.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), bobKey), target.rid)
	secondResp, secondReader := openRegistration(t, ts, bobKey, body)
	defer func() { _ = secondResp.Body.Close() }()
	readSSEEvent(t, secondReader, relayproto.EventRegistered)
	if counts := countRemainingEvents(t, reader); counts[relayproto.EventDialRefused] != 1 {
		t.Fatalf("dial_refused events after the first = %d, want 1; the second refusal was not suppressed", counts[relayproto.EventDialRefused])
	}
}

func TestDialBadRendezvousID(t *testing.T) {
	srv, _, _, _, _ := newDialServer(t)
	rec := doRequest(srv.Handler(), http.MethodPost, relayproto.PathDials, routingKey, `{"rendezvous_id":"short"}`, nil)
	if body := decodeError(t, rec); rec.Code != 400 || body.Error.Code != relayproto.CodeBadRendezvousID {
		t.Fatalf("status %d code %q", rec.Code, body.Error.Code)
	}
}

func TestDialTargetShare(t *testing.T) {
	srv, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	srv.ledger.setLimits(fixedLimits{limits: Limits{RelayedConnections: 2}})
	cfg := srv.config()
	target := newRegFixture(t, cfg.Address, 21)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	startDialPerforming(ctx, ts, routingKey, target.rid)
	readSSEEvent(t, reader, relayproto.EventDial)

	second := <-startDialPerforming(context.Background(), ts, routingKey, target.rid)
	if second.err != nil {
		t.Fatalf("second dial: %v", second.err)
	}
	if second.status != 429 {
		t.Fatalf("second dial status = %d: %s", second.status, second.body)
	}
	var body relayproto.ErrorBody
	_ = json.Unmarshal(second.body, &body)
	if body.Error.Limit != relayproto.LimitTargetShare {
		t.Fatalf("limit = %q", body.Error.Limit)
	}
}

// advanceUntilResult advances the fake clock until a dial result appears.
func advanceUntilResult(t *testing.T, clock *fakeClock, ch <-chan dialCall) dialCall {
	t.Helper()
	for i := 0; i < 40; i++ {
		clock.Advance(500 * time.Millisecond)
		select {
		case call := <-ch:
			return call
		default:
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("the dial did not finish within the advanced time")
	return dialCall{}
}

func TestDialAcceptTimeout(t *testing.T) {
	srv, ts, _, clock, _ := newDialServer(t)
	defer ts.Close()
	cfg := srv.config()
	target := newRegFixture(t, cfg.Address, 22)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	dialCh := startDialPerforming(context.Background(), ts, routingKey, target.rid)
	readSSEEvent(t, reader, relayproto.EventDial)
	call := advanceUntilResult(t, clock, dialCh)
	if call.err != nil {
		t.Fatalf("dial: %v", call.err)
	}
	if call.status != 503 {
		t.Fatalf("status = %d: %s", call.status, call.body)
	}
	var body relayproto.ErrorBody
	_ = json.Unmarshal(call.body, &body)
	if body.Error.Cause != relayproto.CauseNoAnswer {
		t.Fatalf("cause = %q", body.Error.Cause)
	}
}

func TestDialDecline(t *testing.T) {
	srv, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	cfg := srv.config()
	target := newRegFixture(t, cfg.Address, 23)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	dialCh := startDialPerforming(context.Background(), ts, routingKey, target.rid)
	dialData := readSSEEvent(t, reader, relayproto.EventDial)
	event, _ := relayproto.DecodeEvent(relayproto.EventDial, dialData)

	rec := doRequest(srv.Handler(), http.MethodPost, relayproto.PathDials+"/"+event.(relayproto.Dial).DialID+"/decline", bobKey, `{"reason":"busy"}`, nil)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("decline status = %d", rec.Code)
	}
	call := <-dialCh
	if call.status != 503 {
		t.Fatalf("dial status = %d: %s", call.status, call.body)
	}
	var body relayproto.ErrorBody
	_ = json.Unmarshal(call.body, &body)
	if body.Error.Cause != relayproto.CauseDeclined {
		t.Fatalf("cause = %q", body.Error.Cause)
	}
}

func TestDialAbandoned(t *testing.T) {
	srv, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	cfg := srv.config()
	target := newRegFixture(t, cfg.Address, 24)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	ctx, cancel := context.WithCancel(context.Background())
	startDialPerforming(ctx, ts, routingKey, target.rid)
	readSSEEvent(t, reader, relayproto.EventDial)
	cancel()
	data := readSSEEvent(t, reader, relayproto.EventDialCancelled)
	event, err := relayproto.DecodeEvent(relayproto.EventDialCancelled, data)
	if err != nil {
		t.Fatalf("decode dial_cancelled: %v", err)
	}
	if event.(relayproto.DialCancelled).Reason != relayproto.ReasonDialerGone {
		t.Fatalf("reason = %q", event.(relayproto.DialCancelled).Reason)
	}
}

func TestAcceptUnknownDial(t *testing.T) {
	srv, _, _, _, _ := newDialServer(t)
	rec := doRequest(srv.Handler(), http.MethodPost, relayproto.PathDials+"/"+strings.Repeat("a", 22)+"/accept", bobKey, "", nil)
	if body := decodeError(t, rec); rec.Code != 404 || body.Error.Code != relayproto.CodeDialNotFound {
		t.Fatalf("status %d code %q", rec.Code, body.Error.Code)
	}
}
