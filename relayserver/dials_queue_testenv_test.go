//go:build peers_testenv

package relayserver

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// TestDialQueueFullEndedElsewhereReportsOneDialFailed ends the registration
// between the dial's recording and its queue send, and checks that the sink
// holds exactly one DialFailed for the dial and that the dialer is answered with
// the same reason.
func TestDialQueueFullEndedElsewhereReportsOneDialFailed(t *testing.T) {
	env, gate := newGatedServeDialEnv(t)
	defer stopGatedServe(t, env, gate)
	regResp, _, rid := env.register(t, 110)
	defer func() { _ = regResp.Body.Close() }()

	// Hold the next stream write and fill the queue so the dial's send fails.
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

	var dialID string
	restore := setAfterDialsUnlockTestHook(func() {
		env.srv.ledger.mu.Lock()
		for _, d := range env.srv.dials {
			dialID = d.id
		}
		env.srv.ledger.mu.Unlock()
		env.srv.stopRegistration(reg, regRelayStopping)
	})
	defer restore()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dialCh := startDialAtAddr(ctx, env.addr, routingKey, rid)
	var call dialCall
	select {
	case call = <-dialCh:
	case <-time.After(5 * time.Second):
		t.Fatal("the dial was not answered")
	}
	if dialID == "" {
		t.Fatal("the dial hook did not see the dial")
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
	n := 0
	for _, event := range env.sink.recorded() {
		if ev, ok := event.(DialFailed); ok && ev.DialID == dialID {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("DialFailed lines for the dial = %d, want 1", n)
	}
}
