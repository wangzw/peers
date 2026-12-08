package relaytest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/pkg/relay/relayws"
)

// TestRefuseNextCarriesFields checks that a refusal carries its error object's
// fields and acts on the next matching request only.
func TestRefuseNextCarriesFields(t *testing.T) {
	r := New(t, Options{})
	p := newProtoPeer(t, r, protoKey("a"))
	retry := int64(5000)
	r.RefuseNext(tplMe, relayproto.ErrorBody{Error: relayproto.ErrorObject{
		Code: relayproto.CodeUserLimit, Limit: relayproto.LimitRegistrations, RetryAfterMS: &retry,
	}})
	resp, body := p.do(http.MethodGet, relayproto.PathMe, nil, "")
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429", resp.StatusCode)
	}
	var eb relayproto.ErrorBody
	if err := json.Unmarshal(body, &eb); err != nil {
		t.Fatalf("decode the refusal: %v", err)
	}
	if eb.Error.Code != relayproto.CodeUserLimit || eb.Error.Limit != relayproto.LimitRegistrations {
		t.Errorf("refusal = %+v, want user_limit registrations", eb.Error)
	}
	if eb.Error.RetryAfterMS == nil || *eb.Error.RetryAfterMS != 5000 {
		t.Errorf("retry_after_ms = %v, want 5000", eb.Error.RetryAfterMS)
	}
	if resp2, _ := p.do(http.MethodGet, relayproto.PathMe, nil, ""); resp2.StatusCode != http.StatusOK {
		t.Errorf("second status = %d, want 200", resp2.StatusCode)
	}
}

// TestWrongFormRegisteredAddress checks that a wrong-form value lands in a
// registration-stream event field.
func TestWrongFormRegisteredAddress(t *testing.T) {
	r := New(t, Options{})
	r.WrongFormNext(tplRegistrations, "registered.address", "not-an-address")
	p := newProtoPeer(t, r, protoKey("a"))
	data := p.registerWithData()
	var reg relayproto.Registered
	if err := json.Unmarshal([]byte(data), &reg); err != nil {
		t.Fatalf("decode registered: %v", err)
	}
	if reg.Address != "not-an-address" {
		t.Errorf("registered.address = %q, want the injected value", reg.Address)
	}
}

// TestWrongFormKeyInvalidCode checks that a wrong-form value lands in a
// key_invalid event's code.
func TestWrongFormKeyInvalidCode(t *testing.T) {
	key := protoKey("a")
	r := New(t, Options{Users: []User{{Name: "home", Keys: []Key{{ID: "aaaaaaaa", Secret: key}}}}})
	r.WrongFormNext(tplRegistrations, "key_invalid.code", "not-a-code")
	p := newProtoPeer(t, r, key)
	p.register()
	r.SetKeyState("home", "aaaaaaaa", KeyRevoked)
	name, data, ok := p.eventWithin(3 * time.Second)
	if !ok || name != relayproto.EventKeyInvalid {
		t.Fatalf("event = %q, want key_invalid", name)
	}
	var ki relayproto.KeyInvalid
	if err := json.Unmarshal([]byte(data), &ki); err != nil {
		t.Fatalf("decode key_invalid: %v", err)
	}
	if string(ki.Code) != "not-a-code" {
		t.Errorf("key_invalid.code = %q, want the injected value", ki.Code)
	}
}

// TestWrongFormDialerTag checks that a wrong-form value lands in a dial event's
// dialer_tag.
func TestWrongFormDialerTag(t *testing.T) {
	r := New(t, Options{})
	r.WrongFormNext(tplRegistrations, "dial.dialer_tag", "not-a-tag")
	target := newProtoPeer(t, r, protoKey("a"))
	target.register()
	_, ev := dialAndAccept(t, newProtoPeer(t, r, protoKey("b")), target)
	if ev.DialerTag != "not-a-tag" {
		t.Errorf("dial.dialer_tag = %q, want the injected value", ev.DialerTag)
	}
}

// TestOversizeLine checks that the stream can send a line over the client's
// bound.
func TestOversizeLine(t *testing.T) {
	r := New(t, Options{})
	r.OversizeLineNext(9 << 10)
	p := newProtoPeer(t, r, protoKey("a"))
	p.register()
	lengths := make(chan int, 16)
	go func() {
		for {
			line, err := p.reader.ReadString('\n')
			if err != nil {
				return
			}
			lengths <- len(line)
		}
	}()
	deadline := time.After(3 * time.Second)
	for {
		select {
		case n := <-lengths:
			if n > 8<<10 {
				return
			}
		case <-deadline:
			t.Fatal("no line over 8 KiB arrived")
		}
	}
}

// TestSupersedeEvent checks that Supersede sends a superseded event on the
// registration.
func TestSupersedeEvent(t *testing.T) {
	r := New(t, Options{})
	p := newProtoPeer(t, r, protoKey("a"))
	p.register()
	if !r.Supersede(p.rendezvous) {
		t.Fatal("Supersede reported no registration")
	}
	if name, _, ok := p.eventWithin(2 * time.Second); !ok || name != relayproto.EventSuperseded {
		t.Fatalf("event = %q, want superseded", name)
	}
}

// TestHoldNextDialAnswer checks that a dial answer is held until the release is
// called.
func TestHoldNextDialAnswer(t *testing.T) {
	r := New(t, Options{})
	target := newProtoPeer(t, r, protoKey("a"))
	target.register()
	dialer := newProtoPeer(t, r, protoKey("b"))
	release := r.HoldNextDialAnswer()
	t.Cleanup(release)
	ch := dialer.dialAsync(target.rendezvous)
	// The target accepts, so the engine produces the dialer's answer, which the
	// hold keeps back.
	name, data, ok := target.eventWithin(2 * time.Second)
	if !ok || name != relayproto.EventDial {
		t.Fatalf("target event = %q, want dial", name)
	}
	var ev relayproto.Dial
	_ = json.Unmarshal([]byte(data), &ev)
	target.accept(ev.DialID)
	select {
	case <-ch:
		t.Fatal("the dial answer arrived while held")
	case <-time.After(dialHoldTimeout):
	}
	release()
	select {
	case out := <-ch:
		if out.err != nil || out.status != http.StatusOK {
			t.Fatalf("dial answer status %d, err %v", out.status, out.err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the dial answer did not arrive after release")
	}
}

// TestDropNextDialEvent checks that a dial's answer is delivered but no dial
// notification reaches the target.
func TestDropNextDialEvent(t *testing.T) {
	r := New(t, Options{Durations: Durations{AcceptTimeout: 2 * time.Second}})
	target := newProtoPeer(t, r, protoKey("a"))
	target.register()
	r.DropNextDialEvent()
	dialer := newProtoPeer(t, r, protoKey("b"))
	_ = dialer.dialAsync(target.rendezvous)
	if name, _, ok := target.eventWithin(500 * time.Millisecond); ok && name == relayproto.EventDial {
		t.Fatal("a dial notification reached the target after DropNextDialEvent")
	}
}

// TestSetDialAnswerAndEventEndpointsSeparately checks that the answer and the
// dial notification carry the endpoints set for each.
func TestSetDialAnswerAndEventEndpointsSeparately(t *testing.T) {
	t.Run("answer", func(t *testing.T) {
		r := New(t, Options{})
		target := newProtoPeer(t, r, protoKey("a"))
		target.register()
		answerEndpoints := []relayproto.Endpoint{{Protocol: "unknown", URL: "wss://other.example:443/v2/connect"}}
		r.SetDialAnswerEndpoints(answerEndpoints...)
		answer, ev := dialAndAccept(t, newProtoPeer(t, r, protoKey("b")), target)
		if len(answer.Endpoints) != 1 || answer.Endpoints[0] != answerEndpoints[0] {
			t.Errorf("answer endpoints = %+v, want the set value", answer.Endpoints)
		}
		if len(ev.Endpoints) == 0 || ev.Endpoints[0] == answerEndpoints[0] {
			t.Errorf("dial event endpoints = %+v, want the engine's default", ev.Endpoints)
		}
	})
	t.Run("event", func(t *testing.T) {
		r := New(t, Options{})
		target := newProtoPeer(t, r, protoKey("a"))
		target.register()
		eventEndpoints := []relayproto.Endpoint{{Protocol: "unknown", URL: "wss://other.example:443/v2/connect"}}
		r.SetDialEventEndpoints(eventEndpoints...)
		answer, ev := dialAndAccept(t, newProtoPeer(t, r, protoKey("b")), target)
		if len(ev.Endpoints) != 1 || ev.Endpoints[0] != eventEndpoints[0] {
			t.Errorf("dial event endpoints = %+v, want the set value", ev.Endpoints)
		}
		if len(answer.Endpoints) == 0 || answer.Endpoints[0] == eventEndpoints[0] {
			t.Errorf("answer endpoints = %+v, want the engine's default", answer.Endpoints)
		}
	})
}

// dialAndAccept dials the target, reads its dial event and accepts it, and
// returns the dial answer and the event.
func dialAndAccept(t *testing.T, dialer, target *protoPeer) (relayproto.DialResponse, relayproto.Dial) {
	t.Helper()
	ch := dialer.dialAsync(target.rendezvous)
	name, data, ok := target.eventWithin(2 * time.Second)
	if !ok || name != relayproto.EventDial {
		t.Fatalf("target event = %q, want dial", name)
	}
	var ev relayproto.Dial
	if err := json.Unmarshal([]byte(data), &ev); err != nil {
		t.Fatalf("decode the dial event: %v", err)
	}
	target.accept(ev.DialID)
	select {
	case out := <-ch:
		if out.err != nil || out.status != http.StatusOK {
			t.Fatalf("dial answer status %d, err %v", out.status, out.err)
		}
		return out.answer, ev
	case <-time.After(3 * time.Second):
		t.Fatal("the dial answer did not arrive")
	}
	return relayproto.DialResponse{}, relayproto.Dial{}
}

// TestSetKeyStateStates checks each key state the relay can adopt.
func TestSetKeyStateStates(t *testing.T) {
	key := protoKey("a")
	r := New(t, Options{Users: []User{{Name: "home", Keys: []Key{{ID: "aaaaaaaa", Secret: key}}}}})
	p := newProtoPeer(t, r, key)
	if resp, _ := p.do(http.MethodGet, relayproto.PathMe, nil, ""); resp.StatusCode != http.StatusOK {
		t.Fatalf("valid key status = %d, want 200", resp.StatusCode)
	}
	r.SetKeyState("home", "aaaaaaaa", KeyRevoked)
	if code := meRefusalCode(t, p); code != string(relayproto.CodeKeyRevoked) {
		t.Errorf("revoked code = %q, want key_revoked", code)
	}
	r.SetKeyState("home", "aaaaaaaa", UserDisabled)
	if code := meRefusalCode(t, p); code != string(relayproto.CodeUserDisabled) {
		t.Errorf("disabled code = %q, want user_disabled", code)
	}
	r.SetKeyState("home", "aaaaaaaa", KeyValid)
	if resp, _ := p.do(http.MethodGet, relayproto.PathMe, nil, ""); resp.StatusCode != http.StatusOK {
		t.Errorf("revalidated key status = %d, want 200", resp.StatusCode)
	}
}

// meRefusalCode returns the error code of a GET /v2/me refusal.
func meRefusalCode(t *testing.T, p *protoPeer) string {
	t.Helper()
	resp, body := p.do(http.MethodGet, relayproto.PathMe, nil, "")
	if resp.StatusCode == http.StatusOK {
		return ""
	}
	var eb relayproto.ErrorBody
	if err := json.Unmarshal(body, &eb); err != nil {
		t.Fatalf("decode the refusal: %v", err)
	}
	return string(eb.Error.Code)
}

// TestKeyRevokedClosesSpliceWith4002 checks that revoking a key closes a
// spliced data connection with 4002.
func TestKeyRevokedClosesSpliceWith4002(t *testing.T) {
	key := protoKey("a")
	r := New(t, Options{Users: []User{{Name: "home", Keys: []Key{{ID: "aaaaaaaa", Secret: key}}}}})
	target := newProtoPeer(t, r, key)
	target.register()
	dialer := newProtoPeer(t, r, key)
	_, targetWS, _ := splice(t, dialer, target)
	r.SetKeyState("home", "aaaaaaaa", KeyRevoked)
	buf := make([]byte, 64)
	frame, err := targetWS.NextFrame(buf)
	if err != nil {
		t.Fatalf("read the close frame: %v", err)
	}
	if frame.Kind != relayws.FrameClose || frame.Code != uint16(relayproto.CloseKeyInvalid) {
		t.Fatalf("frame = kind %v code %d, want close 4002", frame.Kind, frame.Code)
	}
}

// TestSetUsersRemovesUser checks that SetUsers drops a removed relay user.
func TestSetUsersRemovesUser(t *testing.T) {
	key := protoKey("a")
	r := New(t, Options{Users: []User{{Name: "home", Keys: []Key{{ID: "aaaaaaaa", Secret: key}}}}})
	r.SetUsers(User{Name: "other", Keys: []Key{{ID: "bbbbbbbb", Secret: protoKey("b")}}})
	if r.srv.users.HasUser("home") {
		t.Error("HasUser(home) = true after SetUsers removed it")
	}
	p := newProtoPeer(t, r, key)
	if code := meRefusalCode(t, p); code != string(relayproto.CodeKeyUnknown) {
		t.Errorf("removed key code = %q, want key_unknown", code)
	}
}

// TestRestartRefusesOldToken checks that a token from before a restart is
// refused as token_invalid.
func TestRestartRefusesOldToken(t *testing.T) {
	r := New(t, Options{})
	target := newProtoPeer(t, r, protoKey("a"))
	target.register()
	dialer := newProtoPeer(t, r, protoKey("b"))
	_, _, answer := splice(t, dialer, target)
	r.Restart(t)
	_, err := dialer.connect(answer.Token)
	if err == nil {
		t.Fatal("the old token was accepted after the restart")
	}
	ce, ok := err.(*connectError)
	if !ok {
		t.Fatalf("error = %v, want a data-connection refusal", err)
	}
	if code := ce.code(); code != string(relayproto.CodeTokenInvalid) {
		t.Errorf("refusal code = %q, want token_invalid", code)
	}
}

// TestStallRegistrations checks that StallRegistrations stops the heartbeats of
// the streams open at the call.
func TestStallRegistrations(t *testing.T) {
	r := New(t, Options{Durations: Durations{
		HeartbeatInterval:   5 * time.Second,
		RegistrationTimeout: 60 * time.Second,
	}})
	p := newProtoPeer(t, r, protoKey("a"))
	p.register()
	if name, _, ok := p.eventWithin(7 * time.Second); !ok || name != relayproto.EventHeartbeat {
		t.Fatalf("event before the stall = %q, want heartbeat", name)
	}
	r.StallRegistrations()
	if name, _, ok := p.eventWithin(6 * time.Second); ok {
		t.Fatalf("event %q arrived after the stall", name)
	}
}

// TestManualModeContextEnds checks that a cancelled request ends the exchange in
// manual mode.
func TestManualModeContextEnds(t *testing.T) {
	r := New(t, Options{Manual: true})
	p := newProtoPeer(t, r, protoKey("a"))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+p.addr+relayproto.PathMe, nil)
		resp, err := p.client.Do(req)
		if resp != nil {
			_ = resp.Body.Close()
		}
		done <- err
	}()
	rr := r.Next(t) // the test does not answer; cancelling the request ends it
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("the request ended with %v, want context.Canceled", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the manual exchange did not end when the request context was cancelled")
	}
	select {
	case <-rr.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("the manual handler stayed blocked after the request context was cancelled")
	}
}
