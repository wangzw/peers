package broker

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/runlog"
)

func newWriteInboxDelivery(t *testing.T, settings sendSettings) (*delivery, *bytes.Buffer) {
	t.Helper()
	var level slog.LevelVar
	buf := &bytes.Buffer{}
	d := newDelivery(deliveryDeps{
		Settings: newFakeSettings(settings, "hostA"),
		Log:      runlog.NewLogger(buf, &level),
	})
	return d, buf
}

func writeInboxHandoffTarget(name string, h handoff) agentView {
	return handTestAgent(name, name, uint32(os.Geteuid()), h)
}

// TestHandoffWritten checks that an accepted hand-off succeeds after one call
// and passes the signature, body and message id through.
func TestHandoffWritten(t *testing.T) {
	const msgID = "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6b"
	hand := newScriptedHandoff(handWritten)
	d, _ := newWriteInboxDelivery(t, sendSettings{
		InboxRetries: 2,
		InboxBackoff: time.Millisecond,
		InboxTimeout: time.Second,
	})
	target := writeInboxHandoffTarget("api-worker", hand)

	got := d.writeInbox(context.Background(), time.Now().Add(time.Second), target, "api-worker@hostA", "hello", msgID)
	if got != written {
		t.Fatalf("outcome = %v, want written", got)
	}
	calls := hand.Calls()
	if len(calls) != 1 {
		t.Fatalf("calls = %d, want 1", len(calls))
	}
	if calls[0].Sig != "api-worker@hostA" || calls[0].Text != "hello" || calls[0].MsgID != msgID {
		t.Fatalf("call = %+v, want the signature, body and message id passed through", calls[0])
	}
}

// TestHandoffRetriesNotWritten checks that a hand-off the adapter did not accept
// is retried InboxRetries more times with the backoff between calls.
func TestHandoffRetriesNotWritten(t *testing.T) {
	const (
		retries = 2
		backoff = 5 * time.Millisecond
	)
	hand := newScriptedHandoff(handNotWritten, handNotWritten, handNotWritten)
	d, _ := newWriteInboxDelivery(t, sendSettings{
		InboxRetries: retries,
		InboxBackoff: backoff,
		InboxTimeout: time.Second,
	})
	target := writeInboxHandoffTarget("api-worker", hand)

	got := d.writeInbox(context.Background(), time.Now().Add(2*time.Second), target, "sig", "text", "msg")
	if got != notWritten {
		t.Fatalf("outcome = %v, want notWritten", got)
	}
	calls := hand.Calls()
	if len(calls) != retries+1 {
		t.Fatalf("calls = %d, want %d", len(calls), retries+1)
	}
	for i := 1; i < len(calls); i++ {
		if gap := calls[i].At.Sub(calls[i-1].At); gap < backoff {
			t.Fatalf("gap between calls %d and %d = %v, want at least %v", i-1, i, gap, backoff)
		}
	}
}

// TestHandoffRecoversOnRetry checks that a later accepted hand-off succeeds
// after one the adapter did not accept.
func TestHandoffRecoversOnRetry(t *testing.T) {
	hand := newScriptedHandoff(handNotWritten, handWritten)
	d, _ := newWriteInboxDelivery(t, sendSettings{
		InboxRetries: 2,
		InboxBackoff: time.Millisecond,
		InboxTimeout: time.Second,
	})
	target := writeInboxHandoffTarget("api-worker", hand)

	got := d.writeInbox(context.Background(), time.Now().Add(time.Second), target, "sig", "text", "msg")
	if got != written {
		t.Fatalf("outcome = %v, want written", got)
	}
	if n := hand.Count(); n != 2 {
		t.Fatalf("calls = %d, want 2", n)
	}
}

// TestHandoffUncertainNoRetry checks that an uncertain hand-off is never
// retried, so the adapter cannot receive two copies.
func TestHandoffUncertainNoRetry(t *testing.T) {
	hand := newScriptedHandoff(handUncertain)
	d, _ := newWriteInboxDelivery(t, sendSettings{
		InboxRetries: 5,
		InboxBackoff: time.Millisecond,
		InboxTimeout: time.Second,
	})
	target := writeInboxHandoffTarget("api-worker", hand)

	got := d.writeInbox(context.Background(), time.Now().Add(time.Second), target, "sig", "text", "msg")
	if got != uncertain {
		t.Fatalf("outcome = %v, want uncertain", got)
	}
	if n := hand.Count(); n != 1 {
		t.Fatalf("calls = %d, want 1", n)
	}
}

// TestHandoffGoneNoRetry checks that an agent gone before or during the hand-off
// is not retried.
func TestHandoffGoneNoRetry(t *testing.T) {
	hand := newScriptedHandoff(handGone)
	d, _ := newWriteInboxDelivery(t, sendSettings{
		InboxRetries: 5,
		InboxBackoff: time.Millisecond,
		InboxTimeout: time.Second,
	})
	target := writeInboxHandoffTarget("api-worker", hand)

	got := d.writeInbox(context.Background(), time.Now().Add(time.Second), target, "sig", "text", "msg")
	if got != gone {
		t.Fatalf("outcome = %v, want gone", got)
	}
	if n := hand.Count(); n != 1 {
		t.Fatalf("calls = %d, want 1", n)
	}
}

// TestHandoffDurationCappedByRemaining checks that one hand-off never gets more
// time than send.inbox_timeout or than is left before the deadline.
func TestHandoffDurationCappedByRemaining(t *testing.T) {
	t.Run("inbox timeout is smaller", func(t *testing.T) {
		const timeout = time.Second
		hand := newScriptedHandoff(handWritten)
		d, _ := newWriteInboxDelivery(t, sendSettings{
			InboxRetries: 2,
			InboxBackoff: time.Millisecond,
			InboxTimeout: timeout,
		})
		target := writeInboxHandoffTarget("api-worker", hand)

		if got := d.writeInbox(context.Background(), time.Now().Add(time.Hour), target, "sig", "text", "msg"); got != written {
			t.Fatalf("outcome = %v, want written", got)
		}
		calls := hand.Calls()
		if len(calls) != 1 {
			t.Fatalf("calls = %d, want 1", len(calls))
		}
		if calls[0].Duration != timeout {
			t.Fatalf("duration = %v, want %v", calls[0].Duration, timeout)
		}
	})

	t.Run("time left is smaller", func(t *testing.T) {
		hand := newScriptedHandoff(handWritten)
		d, _ := newWriteInboxDelivery(t, sendSettings{
			InboxRetries: 2,
			InboxBackoff: time.Millisecond,
			InboxTimeout: time.Hour,
		})
		target := writeInboxHandoffTarget("api-worker", hand)

		if got := d.writeInbox(context.Background(), time.Now().Add(eventTimeout), target, "sig", "text", "msg"); got != written {
			t.Fatalf("outcome = %v, want written", got)
		}
		calls := hand.Calls()
		if len(calls) != 1 {
			t.Fatalf("calls = %d, want 1", len(calls))
		}
		if dur := calls[0].Duration; dur <= 0 || dur > eventTimeout {
			t.Fatalf("duration = %v, want in (0, %v]", dur, eventTimeout)
		}
	})
}

// TestHandoffStopsAtDeadline checks that no hand-off starts at or after the
// deadline.
func TestHandoffStopsAtDeadline(t *testing.T) {
	hand := newScriptedHandoff(handWritten)
	d, _ := newWriteInboxDelivery(t, sendSettings{
		InboxRetries: 10,
		InboxBackoff: time.Millisecond,
		InboxTimeout: time.Second,
	})
	target := writeInboxHandoffTarget("api-worker", hand)

	got := d.writeInbox(context.Background(), time.Now().Add(-time.Second), target, "sig", "text", "msg")
	if got != notWritten {
		t.Fatalf("outcome = %v, want notWritten", got)
	}
	if n := hand.Count(); n != 0 {
		t.Fatalf("calls = %d, want 0", n)
	}
}
