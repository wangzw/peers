package relayclient

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/testkit/relaytest"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/pkg/relay/relayproto"
)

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
		_, err := c.Dial(context.Background(), r.Addr(), "id")
		if e := asRelayError(t, err); e.Reason != QuotaExhausted {
			t.Fatalf("reason = %v, want QuotaExhausted", e.Reason)
		}
		before := countRequests(r, "POST", "/v2/dials")
		_, err = c.Dial(context.Background(), r.Addr(), "id")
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
		_, err := c.Dial(context.Background(), r.Addr(), "id")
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
	_, err := c.Dial(context.Background(), r.Addr(), "id")
	if e := asRelayError(t, err); e.Reason != TargetNotRegistered {
		t.Fatalf("reason = %v, want TargetNotRegistered", e.Reason)
	}
	before := countRequests(r, "POST", "/v2/dials")
	_, _ = c.Dial(context.Background(), r.Addr(), "id")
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
	_, err := c.Dial(context.Background(), r.Addr(), "id")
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
	target := newAcceptClient(t, r, targetEntry, targetIdentity, func(c net.Conn) { held <- c }, nil)
	registerOnce(t, target)
	id, err := relayaddr.ID(r.Addr(), targetIdentity.Fingerprint())
	if err != nil {
		t.Fatalf("derive the rendezvous id: %v", err)
	}
	dialer := dialerClient(t, r, "dialer")

	// A dial answer with no usable endpoint fails and is shown.
	r.SetDialAnswerEndpoints(relayproto.Endpoint{Protocol: "unknown", URL: "wss://" + r.Addr() + relayproto.PathConnect})
	if _, derr := dialer.Dial(context.Background(), r.Addr(), id); derr == nil {
		t.Fatal("the failing dial returned no error")
	}
	waitFor(t, 3*time.Second, "the latest dial failure in the detail", func() bool {
		st := dialer.States()
		return len(st) == 1 && strings.Contains(st[0].Detail, "the latest dial through this relay failed")
	})

	// A successful dial clears it.
	conn, derr := dialer.Dial(context.Background(), r.Addr(), id)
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
		_, err := c.Dial(ctx, r.Addr(), "id")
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
