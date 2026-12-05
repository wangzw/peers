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

	"github.com/wangzw/peers/relayproto"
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
