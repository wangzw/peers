package relayserver

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// registrationClosedFor returns the RegistrationClosed recorded for rid.
func registrationClosedFor(sink *recordingSink, rid string) (RegistrationClosed, bool) {
	for _, event := range sink.recorded() {
		if ev, ok := event.(RegistrationClosed); ok && ev.RendezvousID == rid {
			return ev, true
		}
	}
	return RegistrationClosed{}, false
}

// TestDialEndedBeforeNotificationIsNoAnswer checks that a dial whose event is
// still in the registration's queue when the registration ends is answered
// no_answer at once, without waiting for the accept deadline.
func TestDialEndedBeforeNotificationIsNoAnswer(t *testing.T) {
	env, gate := newGatedServeDialEnv(t)
	defer stopGatedServe(t, env, gate)
	regResp, _, rid := env.register(t, 96)
	defer func() { _ = regResp.Body.Close() }()

	// Hold a heartbeat write so the stream cannot drain the queue.
	gate.arm()
	env.clock.Advance(env.srv.config().HeartbeatInterval)
	select {
	case <-gate.blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("the heartbeat write was not held")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dialCh := startDialAtAddr(ctx, env.addr, routingKey, rid)
	waitFor(t, func() bool {
		env.srv.ledger.mu.Lock()
		defer env.srv.ledger.mu.Unlock()
		for _, d := range env.srv.dials {
			if d.rendezvousID == rid {
				return true
			}
		}
		return false
	})
	env.srv.ledger.mu.Lock()
	reg := env.srv.regsByRendezvous[rid]
	env.srv.ledger.mu.Unlock()
	if reg == nil {
		t.Fatal("the registration is not installed")
	}
	env.srv.stopRegistration(reg, regSuperseded)

	call := <-dialCh
	if call.status != http.StatusServiceUnavailable {
		t.Fatalf("dial status = %d: %s", call.status, call.body)
	}
	var body relayproto.ErrorBody
	if err := json.Unmarshal(call.body, &body); err != nil || body.Error.Cause != relayproto.CauseNoAnswer {
		t.Fatalf("cause = %q (%v), want no_answer", body.Error.Cause, err)
	}
	// The dial's event never reached the stream, so the registration closed
	// with no notified dial.
	closed, ok := registrationClosedFor(env.sink, rid)
	if !ok {
		t.Fatal("no RegistrationClosed event for the registration")
	}
	if closed.DialsNotified != 0 {
		t.Fatalf("DialsNotified = %d, want 0", closed.DialsNotified)
	}
}

// TestRegistrationClosedCountsWrittenDials checks that a dial whose event the
// target read is counted in the RegistrationClosed event when the registration
// ends.
func TestRegistrationClosedCountsWrittenDials(t *testing.T) {
	srv, ts, _, _, sink := newDialServer(t)
	defer ts.Close()
	cfg := srv.config()
	target := newRegFixture(t, cfg.Address, 111)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dialCh := startDialPerforming(ctx, ts, routingKey, target.rid)
	readSSEEvent(t, reader, relayproto.EventDial)

	srv.ledger.mu.Lock()
	reg := srv.regsByRendezvous[target.rid]
	srv.ledger.mu.Unlock()
	if reg == nil {
		t.Fatal("the registration is not installed")
	}
	srv.stopRegistration(reg, regSuperseded)

	closed, ok := registrationClosedFor(sink, target.rid)
	if !ok {
		t.Fatal("no RegistrationClosed event for the registration")
	}
	if closed.DialsNotified != 1 {
		t.Fatalf("DialsNotified = %d, want 1", closed.DialsNotified)
	}
	cancel()
	<-dialCh
}

// TestDialAbandonedBeforeNotificationSendsNothing checks that a dial abandoned
// while its event is still queued is neither written to the target nor counted
// as notified, and that the target receives no dial_cancelled for a dial it
// never saw.
func TestDialAbandonedBeforeNotificationSendsNothing(t *testing.T) {
	env, gate := newGatedServeDialEnv(t)
	defer stopGatedServe(t, env, gate)
	regResp, _, rid := env.register(t, 112)
	defer func() { _ = regResp.Body.Close() }()

	// Hold the next write so the dial's event stays in the queue.
	gate.arm()
	env.clock.Advance(env.srv.config().HeartbeatInterval)
	select {
	case <-gate.blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("the heartbeat write was not held")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dialCh := startDialAtAddr(ctx, env.addr, routingKey, rid)
	waitFor(t, func() bool {
		env.srv.ledger.mu.Lock()
		defer env.srv.ledger.mu.Unlock()
		for _, d := range env.srv.dials {
			if d.rendezvousID == rid {
				return true
			}
		}
		return false
	})
	env.srv.ledger.mu.Lock()
	reg := env.srv.regsByRendezvous[rid]
	env.srv.ledger.mu.Unlock()
	if reg == nil {
		t.Fatal("the registration is not installed")
	}

	cancel()
	select {
	case <-dialCh:
	case <-time.After(5 * time.Second):
		t.Fatal("the abandoned dial request did not return")
	}

	// The server must have ended the dial before the write is released, or the
	// stream can write the queued event as notified.
	waitFor(t, func() bool { return sinkDialFailed(env.sink, relayproto.ReasonDialerGone) })

	gate.releaseAll()
	// The stream drops the queued dial event and returns its count.
	waitFor(t, func() bool {
		env.srv.ledger.mu.Lock()
		defer env.srv.ledger.mu.Unlock()
		return reg.dialsNotified == 0
	})
	// Drain the queue before ending the registration, so a dial_cancelled sent
	// for an unnotified dial would be read below.
	waitFor(t, func() bool { return len(reg.queue) == 0 })
	env.srv.stopRegistration(reg, regSuperseded)
	closed, ok := registrationClosedFor(env.sink, rid)
	if !ok {
		t.Fatal("no RegistrationClosed event for the registration")
	}
	if closed.DialsNotified != 0 {
		t.Fatalf("DialsNotified = %d, want 0", closed.DialsNotified)
	}

	rest, err := io.ReadAll(regResp.Body)
	if err != nil {
		t.Fatalf("read the rest of the stream: %v", err)
	}
	for _, line := range strings.Split(string(rest), "\n") {
		switch strings.TrimSpace(line) {
		case "event: " + relayproto.EventDial, "event: " + relayproto.EventDialCancelled:
			t.Fatalf("the target received %q", strings.TrimSpace(line))
		}
	}
}

// TestDialAbandonedInQueueBeforeRegistrationEndCountsZero checks that a dial
// abandoned while its event is still queued is not reported as notified when
// the registration ends before the stream dequeues it.
func TestDialAbandonedInQueueBeforeRegistrationEndCountsZero(t *testing.T) {
	env, gate := newGatedServeDialEnv(t)
	defer stopGatedServe(t, env, gate)
	regResp, _, rid := env.register(t, 114)
	defer func() { _ = regResp.Body.Close() }()

	// Hold a heartbeat write so the stream cannot drain the queue.
	gate.arm()
	env.clock.Advance(env.srv.config().HeartbeatInterval)
	select {
	case <-gate.blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("the heartbeat write was not held")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dialCh := startDialAtAddr(ctx, env.addr, routingKey, rid)
	waitFor(t, func() bool {
		env.srv.ledger.mu.Lock()
		defer env.srv.ledger.mu.Unlock()
		for _, d := range env.srv.dials {
			if d.rendezvousID == rid {
				return true
			}
		}
		return false
	})
	env.srv.ledger.mu.Lock()
	reg := env.srv.regsByRendezvous[rid]
	env.srv.ledger.mu.Unlock()
	if reg == nil {
		t.Fatal("the registration is not installed")
	}

	cancel()
	select {
	case <-dialCh:
	case <-time.After(5 * time.Second):
		t.Fatal("the abandoned dial request did not return")
	}
	waitFor(t, func() bool { return sinkDialFailed(env.sink, relayproto.ReasonDialerGone) })

	// The stream is still held before the queued event, so ending the
	// registration here must not report the dial as notified.
	env.srv.stopRegistration(reg, regSuperseded)
	closed, ok := registrationClosedFor(env.sink, rid)
	if !ok {
		t.Fatal("no RegistrationClosed event for the registration")
	}
	if closed.DialsNotified != 0 {
		t.Fatalf("DialsNotified = %d, want 0", closed.DialsNotified)
	}
}

// TestDialBeingWrittenSurvivesRegistrationEnd checks that a dial marked
// notified before its event's write is left for its accept deadline when the
// registration ends during that write, rather than being answered no_answer.
func TestDialBeingWrittenSurvivesRegistrationEnd(t *testing.T) {
	env, gate := newGatedServeDialEnv(t)
	defer stopGatedServe(t, env, gate)
	regResp, reader, rid := env.register(t, 113)
	defer func() { _ = regResp.Body.Close() }()

	// Hold the dial event's write.
	gate.arm()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dialCh := startDialAtAddr(ctx, env.addr, routingKey, rid)
	select {
	case <-gate.blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("the dial write was not held")
	}

	env.srv.ledger.mu.Lock()
	reg := env.srv.regsByRendezvous[rid]
	env.srv.ledger.mu.Unlock()
	if reg == nil {
		t.Fatal("the registration is not installed")
	}
	// The dial was marked notified before the write, so ending the registration
	// leaves it for its accept deadline.
	env.srv.stopRegistration(reg, regSuperseded)
	select {
	case call := <-dialCh:
		t.Fatalf("the dial was answered before its event was written: %d %s", call.status, call.body)
	case <-time.After(100 * time.Millisecond):
	}
	closed, ok := registrationClosedFor(env.sink, rid)
	if !ok {
		t.Fatal("no RegistrationClosed event for the registration")
	}
	if closed.DialsNotified != 1 {
		t.Fatalf("DialsNotified = %d, want 1", closed.DialsNotified)
	}

	gate.releaseAll()
	data := readSSEEvent(t, reader, relayproto.EventDial)
	if _, err := relayproto.DecodeEvent(relayproto.EventDial, data); err != nil {
		t.Fatalf("decode dial: %v", err)
	}
	cancel()
	<-dialCh
}

// TestDialSurvivesSupersessionUntilAccept checks that a dial whose event the
// target has already seen is not ended when its registration is superseded, and
// that the same user's key can still accept it before the deadline.
func TestDialSurvivesSupersessionUntilAccept(t *testing.T) {
	srv, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	cfg := srv.config()
	target := newRegFixture(t, cfg.Address, 97)

	respA, readerA := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = respA.Body.Close() }()
	readSSEEvent(t, readerA, relayproto.EventRegistered)
	srv.ledger.mu.Lock()
	aID := srv.regsByRendezvous[target.rid].id
	srv.ledger.mu.Unlock()

	dialCh := startDialPerforming(context.Background(), ts, routingKey, target.rid)
	dialData := readSSEEvent(t, readerA, relayproto.EventDial)
	event, err := relayproto.DecodeEvent(relayproto.EventDial, dialData)
	if err != nil {
		t.Fatalf("decode dial: %v", err)
	}
	notification := event.(relayproto.Dial)

	respB, readerB := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = respB.Body.Close() }()
	readSSEEvent(t, readerB, relayproto.EventRegistered)
	readSSEEvent(t, readerA, relayproto.EventSuperseded)
	_ = respA.Body.Close()
	// Wait until the relay's own stopRegistration has run, so the accept below
	// exercises the surviving dial rather than racing the superseded stream.
	waitFor(t, func() bool {
		srv.ledger.mu.Lock()
		defer srv.ledger.mu.Unlock()
		_, still := srv.regsByID[aID]
		return !still
	})

	rec := doRequest(srv.Handler(), http.MethodPost, relayproto.PathDials+"/"+notification.DialID+"/accept", bobKey, "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("accept status = %d: %s", rec.Code, rec.Body.String())
	}
	call := <-dialCh
	if call.status != http.StatusOK {
		t.Fatalf("dial status = %d: %s", call.status, call.body)
	}
}

// TestDialAfterSupersessionWaitsForAcceptTimeout checks that a dial whose
// registration was superseded after the target saw it waits for its accept
// deadline before it is answered no_answer.
func TestDialAfterSupersessionWaitsForAcceptTimeout(t *testing.T) {
	srv, ts, _, clock, _ := newDialServer(t)
	defer ts.Close()
	cfg := srv.config()
	target := newRegFixture(t, cfg.Address, 98)

	respA, readerA := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = respA.Body.Close() }()
	readSSEEvent(t, readerA, relayproto.EventRegistered)
	srv.ledger.mu.Lock()
	aID := srv.regsByRendezvous[target.rid].id
	srv.ledger.mu.Unlock()
	dialCh := startDialPerforming(context.Background(), ts, routingKey, target.rid)
	readSSEEvent(t, readerA, relayproto.EventDial)

	respB, readerB := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = respB.Body.Close() }()
	readSSEEvent(t, readerB, relayproto.EventRegistered)
	readSSEEvent(t, readerA, relayproto.EventSuperseded)
	_ = respA.Body.Close()
	// Wait until the relay's own stopRegistration has run; only then is a dial
	// answered early if the surviving dial is not kept.
	waitFor(t, func() bool {
		srv.ledger.mu.Lock()
		defer srv.ledger.mu.Unlock()
		_, still := srv.regsByID[aID]
		return !still
	})

	select {
	case call := <-dialCh:
		t.Fatalf("the dial was answered before its accept deadline: %d %s", call.status, call.body)
	case <-time.After(100 * time.Millisecond):
	}
	call := advanceUntilResult(t, clock, dialCh)
	if call.status != http.StatusServiceUnavailable {
		t.Fatalf("dial status = %d: %s", call.status, call.body)
	}
	var body relayproto.ErrorBody
	if err := json.Unmarshal(call.body, &body); err != nil || body.Error.Cause != relayproto.CauseNoAnswer {
		t.Fatalf("cause = %q (%v), want no_answer", body.Error.Cause, err)
	}
}

// TestStopRegistrationRelayStoppingAnswersRelayStopping checks that a waiting
// dial that never reached the stream is answered relay_stopping, not no_answer,
// when the registration ends because the relay stops.
func TestStopRegistrationRelayStoppingAnswersRelayStopping(t *testing.T) {
	env, gate := newGatedServeDialEnv(t)
	defer stopGatedServe(t, env, gate)
	regResp, _, rid := env.register(t, 99)
	defer func() { _ = regResp.Body.Close() }()

	gate.arm()
	env.clock.Advance(env.srv.config().HeartbeatInterval)
	select {
	case <-gate.blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("the heartbeat write was not held")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dialCh := startDialAtAddr(ctx, env.addr, routingKey, rid)
	waitFor(t, func() bool {
		env.srv.ledger.mu.Lock()
		defer env.srv.ledger.mu.Unlock()
		for _, d := range env.srv.dials {
			if d.rendezvousID == rid {
				return true
			}
		}
		return false
	})
	env.srv.ledger.mu.Lock()
	reg := env.srv.regsByRendezvous[rid]
	env.srv.ledger.mu.Unlock()
	env.srv.stopRegistration(reg, regRelayStopping)

	call := <-dialCh
	if call.status != http.StatusServiceUnavailable {
		t.Fatalf("dial status = %d: %s", call.status, call.body)
	}
	var body relayproto.ErrorBody
	if err := json.Unmarshal(call.body, &body); err != nil || body.Error.Code != relayproto.CodeRelayStopping {
		t.Fatalf("code = %q (%v), want relay_stopping", body.Error.Code, err)
	}
	waitFor(t, func() bool { return sinkDialFailed(env.sink, relayproto.ReasonRelayStopping) })
}

// TestDialFailedRegistrationKeyInvalid checks that a waiting dial whose
// target's registration key becomes invalid is answered no_answer but reported
// as key_invalid in the relay's log.
func TestDialFailedRegistrationKeyInvalid(t *testing.T) {
	srv, ts, _, _, sink := newDialServer(t)
	defer ts.Close()
	cfg := srv.config()
	target := newRegFixture(t, cfg.Address, 100)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	dialCh := startDialPerforming(context.Background(), ts, routingKey, target.rid)
	readSSEEvent(t, reader, relayproto.EventDial)

	revoked := newMemUsers()
	revoked.add(keyHash(routingKey), KeyInfo{User: "alice", KeyID: "abcd1234", State: KeyValid})
	revoked.add(keyHash(bobKey), KeyInfo{User: "bob", KeyID: "wxyz2345", State: KeyRevoked})
	finish := srv.SetUsers(revoked)
	finish()

	call := <-dialCh
	if call.status != http.StatusServiceUnavailable {
		t.Fatalf("dial status = %d: %s", call.status, call.body)
	}
	var body relayproto.ErrorBody
	if err := json.Unmarshal(call.body, &body); err != nil || body.Error.Cause != relayproto.CauseNoAnswer {
		t.Fatalf("cause = %q (%v), want no_answer", body.Error.Cause, err)
	}
	waitFor(t, func() bool { return sinkDialFailed(sink, "key_invalid") })
}

// TestDeclineReasonReachesTheLog checks that the decline reason is carried on
// the dial failed line, with a missing or other reason read as busy.
func TestDeclineReasonReachesTheLog(t *testing.T) {
	cases := []struct {
		name string
		body string
		want string
	}{
		{name: "busy", body: `{"reason":"busy"}`, want: "busy"},
		{name: "unsupported_protocol", body: `{"reason":"unsupported_protocol"}`, want: "unsupported_protocol"},
		{name: "missing", body: ``, want: "busy"},
		{name: "other", body: `{"reason":"other"}`, want: "busy"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv, ts, _, _, sink := newDialServer(t)
			defer ts.Close()
			cfg := srv.config()
			target := newRegFixture(t, cfg.Address, 101)
			resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
			defer func() { _ = resp.Body.Close() }()
			readSSEEvent(t, reader, relayproto.EventRegistered)

			dialCh := startDialPerforming(context.Background(), ts, routingKey, target.rid)
			dialData := readSSEEvent(t, reader, relayproto.EventDial)
			event, err := relayproto.DecodeEvent(relayproto.EventDial, dialData)
			if err != nil {
				t.Fatalf("decode dial: %v", err)
			}
			dialID := event.(relayproto.Dial).DialID
			rec := doRequest(srv.Handler(), http.MethodPost, relayproto.PathDials+"/"+dialID+"/decline", bobKey, tc.body, nil)
			if rec.Code != http.StatusNoContent {
				t.Fatalf("decline status = %d", rec.Code)
			}
			<-dialCh
			var failed DialFailed
			waitFor(t, func() bool {
				var ok bool
				failed, ok = dialFailedEvent(sink, "declined")
				return ok
			})
			if failed.DeclineReason != tc.want {
				t.Fatalf("decline reason = %q, want %q", failed.DeclineReason, tc.want)
			}
		})
	}
}

// TestDialFailedCarriesDialerClient checks that a dial failed before any data
// connection carries the address the dial request came from.
func TestDialFailedCarriesDialerClient(t *testing.T) {
	srv, ts, _, _, sink := newDialServer(t)
	defer ts.Close()
	cfg := srv.config()
	target := newRegFixture(t, cfg.Address, 102)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	dialCh := startDialPerforming(context.Background(), ts, routingKey, target.rid)
	dialData := readSSEEvent(t, reader, relayproto.EventDial)
	event, err := relayproto.DecodeEvent(relayproto.EventDial, dialData)
	if err != nil {
		t.Fatalf("decode dial: %v", err)
	}
	dialID := event.(relayproto.Dial).DialID
	rec := doRequest(srv.Handler(), http.MethodPost, relayproto.PathDials+"/"+dialID+"/decline", bobKey, `{"reason":"busy"}`, nil)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("decline status = %d", rec.Code)
	}
	<-dialCh
	var failed DialFailed
	waitFor(t, func() bool {
		var ok bool
		failed, ok = dialFailedEvent(sink, "declined")
		return ok
	})
	want := netip.MustParseAddr("127.0.0.1")
	if failed.DialerClient != want {
		t.Fatalf("dialer client = %v, want %v", failed.DialerClient, want)
	}
}

// dialFailedEvent returns the first DialFailed with the given close reason.
func dialFailedEvent(sink *recordingSink, reason string) (DialFailed, bool) {
	for _, event := range sink.recorded() {
		if ev, ok := event.(DialFailed); ok && ev.CloseReason == reason {
			return ev, true
		}
	}
	return DialFailed{}, false
}

// countDialFailed counts the DialFailed events with the given close reason.
func countDialFailed(sink *recordingSink, reason string) int {
	n := 0
	for _, event := range sink.recorded() {
		if ev, ok := event.(DialFailed); ok && ev.CloseReason == reason {
			n++
		}
	}
	return n
}

// countRequestRefused counts the RequestRefused events with the given code and
// cause.
func countRequestRefused(sink *recordingSink, code, cause string) int {
	n := 0
	for _, event := range sink.recorded() {
		if ev, ok := event.(RequestRefused); ok && ev.Code == code && ev.Cause == cause {
			n++
		}
	}
	return n
}

// TestDialQueueFullReportsEachEventOnce checks that a dial refused because the
// event queue is full produces exactly one dial failed line and exactly one
// refused-request line.
func TestDialQueueFullReportsEachEventOnce(t *testing.T) {
	env, gate := newGatedServeDialEnv(t)
	defer stopGatedServe(t, env, gate)
	regResp, _, rid := env.register(t, 107)
	defer func() { _ = regResp.Body.Close() }()

	// Hold the next stream write so the queue stays full.
	gate.arm()
	env.clock.Advance(env.srv.config().HeartbeatInterval)
	select {
	case <-gate.blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("the heartbeat write was not held")
	}
	env.srv.ledger.mu.Lock()
	reg := env.srv.regsByRendezvous[rid]
	env.srv.ledger.mu.Unlock()
	if reg == nil {
		t.Fatal("the registration is not installed")
	}
	for i := 0; i < cap(reg.queue); i++ {
		if !reg.send(streamEvent{name: relayproto.EventHeartbeat, data: relayproto.Heartbeat{Time: env.clock.Now()}}) {
			t.Fatalf("queue send %d was refused before the queue was full", i)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dialCh := startDialAtAddr(ctx, env.addr, routingKey, rid)
	var call dialCall
	select {
	case call = <-dialCh:
	case <-time.After(5 * time.Second):
		t.Fatal("the dial was not answered")
	}
	if call.status != http.StatusServiceUnavailable {
		t.Fatalf("dial status = %d: %s", call.status, call.body)
	}
	waitFor(t, func() bool { return countDialFailed(env.sink, "queue_full") > 0 })
	if n := countDialFailed(env.sink, "queue_full"); n != 1 {
		t.Fatalf("dial failed lines with queue_full = %d, want 1", n)
	}
	if n := countRequestRefused(env.sink, string(relayproto.CodeTargetUnavailable), relayproto.CauseNoAnswer); n != 1 {
		t.Fatalf("refused-request lines = %d, want 1", n)
	}
}

// TestDialFailedQueueFull checks that a dial whose event cannot be queued is
// answered no_answer and reported DialFailed with close_reason queue_full.
func TestDialFailedQueueFull(t *testing.T) {
	env, gate := newGatedServeDialEnv(t)
	defer stopGatedServe(t, env, gate)
	regResp, _, rid := env.register(t, 82)
	defer func() { _ = regResp.Body.Close() }()

	// Hold the next stream write (a heartbeat) so runRegistration stops draining
	// the queue, then fill the queue to its bound.
	gate.arm()
	env.clock.Advance(env.srv.config().HeartbeatInterval)
	select {
	case <-gate.blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("the heartbeat write was not held")
	}
	env.srv.ledger.mu.Lock()
	reg := env.srv.regsByRendezvous[rid]
	env.srv.ledger.mu.Unlock()
	if reg == nil {
		t.Fatal("the registration is not installed")
	}
	for i := 0; i < cap(reg.queue); i++ {
		if !reg.send(streamEvent{name: relayproto.EventHeartbeat, data: relayproto.Heartbeat{Time: env.clock.Now()}}) {
			t.Fatalf("queue send %d was refused before the queue was full", i)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dialCh := startDialAtAddr(ctx, env.addr, routingKey, rid)
	var call dialCall
	select {
	case call = <-dialCh:
	case <-time.After(5 * time.Second):
		t.Fatal("the dial was not answered")
	}
	if call.status != http.StatusServiceUnavailable {
		t.Fatalf("dial status = %d: %s", call.status, call.body)
	}
	var failed DialFailed
	waitFor(t, func() bool {
		var ok bool
		failed, ok = dialFailedEvent(env.sink, "queue_full")
		return ok
	})
	if failed.DialerClient != netip.MustParseAddr("127.0.0.1") {
		t.Fatalf("dialer client = %v, want 127.0.0.1", failed.DialerClient)
	}
}

// TestDialFailedWaitingKeyInvalid checks that a dial waiting when the dialer's
// key is revoked is answered key_invalid and reported DialFailed with
// close_reason key_invalid.
func TestDialFailedWaitingKeyInvalid(t *testing.T) {
	srv, ts, _, _, sink := newDialServer(t)
	defer ts.Close()
	cfg := srv.config()
	target := newRegFixture(t, cfg.Address, 83)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	dialCh := startDialPerforming(context.Background(), ts, routingKey, target.rid)
	readSSEEvent(t, reader, relayproto.EventDial)

	revoked := newMemUsers()
	revoked.add(keyHash(routingKey), KeyInfo{User: "alice", KeyID: "abcd1234", State: KeyRevoked})
	revoked.add(keyHash(bobKey), KeyInfo{User: "bob", KeyID: "wxyz2345", State: KeyValid})
	finish := srv.SetUsers(revoked)
	finish()

	call := <-dialCh
	if call.status != http.StatusUnauthorized && call.status != http.StatusForbidden {
		t.Fatalf("dial status = %d: %s", call.status, call.body)
	}
	var failed DialFailed
	waitFor(t, func() bool {
		var ok bool
		failed, ok = dialFailedEvent(sink, "key_invalid")
		return ok
	})
	if failed.DialerClient != netip.MustParseAddr("127.0.0.1") {
		t.Fatalf("dialer client = %v, want 127.0.0.1", failed.DialerClient)
	}
}

// TestDialFailedRelayStopping checks that a dial waiting when Shutdown begins is
// answered relay_stopping and reported DialFailed with close_reason
// relay_stopping. The registration's stream is held in a heartbeat write so it
// cannot end the registration, and with it the dial as no_answer, before the
// waiting dialer sees the stop.
func TestDialFailedRelayStopping(t *testing.T) {
	env, gate := newGatedServeDialEnv(t)
	defer stopGatedServe(t, env, gate)
	regResp, _, rid := env.register(t, 84)
	defer func() { _ = regResp.Body.Close() }()

	gate.arm()
	env.clock.Advance(env.srv.config().HeartbeatInterval)
	select {
	case <-gate.blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("the heartbeat write was not held")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dialCh := startDialAtAddr(ctx, env.addr, routingKey, rid)
	// Let the dial reach the registry before Shutdown closes the listener, so
	// the request is served rather than refused at connect.
	waitFor(t, func() bool {
		env.srv.ledger.mu.Lock()
		defer env.srv.ledger.mu.Unlock()
		for _, d := range env.srv.dials {
			if d.rendezvousID == rid {
				return true
			}
		}
		return false
	})
	done := make(chan error, 1)
	go func() { done <- env.srv.Shutdown(context.Background()) }()

	call := <-dialCh
	if call.err != nil {
		t.Fatalf("dial request: %v", call.err)
	}
	if call.status != http.StatusServiceUnavailable {
		t.Fatalf("dial status = %d: %s", call.status, call.body)
	}
	var body relayproto.ErrorBody
	if err := decodeErrorBody(call.body, &body); err != nil {
		t.Fatalf("decode dial answer: %v", err)
	}
	if body.Error.Code != relayproto.CodeRelayStopping {
		t.Fatalf("code = %q, want relay_stopping", body.Error.Code)
	}
	var failed DialFailed
	waitFor(t, func() bool {
		var ok bool
		failed, ok = dialFailedEvent(env.sink, relayproto.ReasonRelayStopping)
		return ok
	})
	if failed.DialerClient != netip.MustParseAddr("127.0.0.1") {
		t.Fatalf("dialer client = %v, want 127.0.0.1", failed.DialerClient)
	}
	gate.releaseAll()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Shutdown did not return")
	}
}
