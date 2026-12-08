package relayclient

import (
	"context"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/testkit/relaytest"
	"github.com/wangzw/peers/pkg/relay/relayproto"
)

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
			_, err := c.Dial(context.Background(), r.Addr(), "id")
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
			_, err = c.Dial(context.Background(), r.Addr(), "id")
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
	_, err := c.Dial(context.Background(), r.Addr(), "idA")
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
	_, err = c.Dial(context.Background(), r.Addr(), "idA")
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
			_, err := c.Dial(context.Background(), r.Addr(), "id")
			if e := asRelayError(t, err); !e.DialWaitUntil.IsZero() {
				t.Fatalf("DialWaitUntil = %v, want zero", e.DialWaitUntil)
			}
		})
	}
}
