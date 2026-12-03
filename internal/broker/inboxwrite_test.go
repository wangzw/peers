package broker

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/inbox"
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

func writeInboxTarget(name string, w inboxWriter) agentView {
	return agentView{Name: name, Session: inbox.Session{}, Inbox: w}
}

func writeInboxHandoffTarget(name string, h handoff) agentView {
	return agentView{Name: name, Session: inbox.Session{}, Hand: h}
}

// TestWriteInboxSuccess checks that a first successful write returns written
// after one call and passes the message id through.
func TestWriteInboxSuccess(t *testing.T) {
	const msgID = "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6b"
	rec := newRecordingInbox()
	d, _ := newWriteInboxDelivery(t, sendSettings{
		InboxRetries: 2,
		InboxBackoff: time.Millisecond,
		InboxTimeout: time.Second,
	})
	target := writeInboxTarget("api-worker", rec)

	got := d.writeInbox(context.Background(), time.Now().Add(time.Second), target, "api-worker@hostA", "hello", msgID)
	if got != written {
		t.Fatalf("outcome = %v, want written", got)
	}
	calls := rec.Calls()
	if len(calls) != 1 {
		t.Fatalf("calls = %d, want 1", len(calls))
	}
	if calls[0].MsgID != msgID {
		t.Fatalf("MsgID = %q, want %q", calls[0].MsgID, msgID)
	}
}

// TestWriteInboxRetriesNotWritten checks that a certainly-not-written failure is
// retried InboxRetries more times with the backoff between calls.
func TestWriteInboxRetriesNotWritten(t *testing.T) {
	const (
		retries = 2
		backoff = 5 * time.Millisecond
	)
	rec := newRecordingInbox(inbox.ErrNotWritten, inbox.ErrNotWritten, inbox.ErrNotWritten)
	d, _ := newWriteInboxDelivery(t, sendSettings{
		InboxRetries: retries,
		InboxBackoff: backoff,
		InboxTimeout: time.Second,
	})
	target := writeInboxTarget("api-worker", rec)

	start := time.Now()
	got := d.writeInbox(context.Background(), start.Add(2*time.Second), target, "sig", "text", "msg")
	if got != notWritten {
		t.Fatalf("outcome = %v, want notWritten", got)
	}
	calls := rec.Calls()
	if len(calls) != retries+1 {
		t.Fatalf("calls = %d, want %d", len(calls), retries+1)
	}
	for i := 1; i < len(calls); i++ {
		if gap := calls[i].At.Sub(calls[i-1].At); gap < backoff {
			t.Fatalf("gap between calls %d and %d = %v, want at least %v", i-1, i, gap, backoff)
		}
	}
}

// TestWriteInboxRecoversOnRetry checks that a retry after ErrNotWritten can still
// succeed.
func TestWriteInboxRecoversOnRetry(t *testing.T) {
	rec := newRecordingInbox(inbox.ErrNotWritten, nil)
	d, _ := newWriteInboxDelivery(t, sendSettings{
		InboxRetries: 2,
		InboxBackoff: time.Millisecond,
		InboxTimeout: time.Second,
	})
	target := writeInboxTarget("api-worker", rec)

	got := d.writeInbox(context.Background(), time.Now().Add(time.Second), target, "sig", "text", "msg")
	if got != written {
		t.Fatalf("outcome = %v, want written", got)
	}
	if n := rec.Count(); n != 2 {
		t.Fatalf("calls = %d, want 2", n)
	}
}

// TestWriteInboxUncertainNoRetry checks that a possibly-written frame is never
// retried, so the target does not receive two copies.
func TestWriteInboxUncertainNoRetry(t *testing.T) {
	rec := newRecordingInbox(inbox.ErrUncertain)
	d, _ := newWriteInboxDelivery(t, sendSettings{
		InboxRetries: 5,
		InboxBackoff: time.Millisecond,
		InboxTimeout: time.Second,
	})
	target := writeInboxTarget("api-worker", rec)

	got := d.writeInbox(context.Background(), time.Now().Add(time.Second), target, "sig", "text", "msg")
	if got != uncertain {
		t.Fatalf("outcome = %v, want uncertain", got)
	}
	if n := rec.Count(); n != 1 {
		t.Fatalf("calls = %d, want 1", n)
	}
}

// TestWriteInboxStopsAtDeadline checks that no write starts at or after the
// deadline.
func TestWriteInboxStopsAtDeadline(t *testing.T) {
	t.Run("deadline already passed", func(t *testing.T) {
		rec := newRecordingInbox()
		d, _ := newWriteInboxDelivery(t, sendSettings{
			InboxRetries: 10,
			InboxBackoff: time.Millisecond,
			InboxTimeout: time.Second,
		})
		target := writeInboxTarget("api-worker", rec)

		got := d.writeInbox(context.Background(), time.Now().Add(-time.Second), target, "sig", "text", "msg")
		if got != notWritten {
			t.Fatalf("outcome = %v, want notWritten", got)
		}
		if n := rec.Count(); n != 0 {
			t.Fatalf("calls = %d, want 0", n)
		}
	})

	t.Run("attempts stay before the deadline", func(t *testing.T) {
		rec := newRecordingInbox(inbox.ErrNotWritten)
		d, _ := newWriteInboxDelivery(t, sendSettings{
			InboxRetries: 10,
			InboxBackoff: 20 * time.Millisecond,
			InboxTimeout: time.Second,
		})
		target := writeInboxTarget("api-worker", rec)

		// The deadline is the package fallback rather than a short window, so a
		// loaded runner still reaches the first attempt.
		deadline := time.Now().Add(eventTimeout)
		got := d.writeInbox(context.Background(), deadline, target, "sig", "text", "msg")
		if got != notWritten {
			t.Fatalf("outcome = %v, want notWritten", got)
		}
		calls := rec.Calls()
		if len(calls) == 0 {
			t.Fatal("no call was made before the deadline")
		}
		for i, call := range calls {
			if !call.At.Before(deadline) {
				t.Fatalf("call %d at %v, want before the deadline %v", i, call.At, deadline)
			}
		}
	})
}

// TestWriteInboxTimeoutCappedByRemaining checks that one attempt never gets more
// time than is left before the deadline.
func TestWriteInboxTimeoutCappedByRemaining(t *testing.T) {
	rec := newRecordingInbox()
	d, _ := newWriteInboxDelivery(t, sendSettings{
		InboxRetries: 2,
		InboxBackoff: time.Millisecond,
		InboxTimeout: time.Hour,
	})
	target := writeInboxTarget("api-worker", rec)

	// The remaining time is far below InboxTimeout, so a cap that used the
	// configured timeout instead of the time left fails.
	got := d.writeInbox(context.Background(), time.Now().Add(eventTimeout), target, "sig", "text", "msg")
	if got != written {
		t.Fatalf("outcome = %v, want written", got)
	}
	calls := rec.Calls()
	if len(calls) != 1 {
		t.Fatalf("calls = %d, want 1", len(calls))
	}
	if timeout := calls[0].Timeout; timeout <= 0 || timeout > eventTimeout {
		t.Fatalf("timeout = %v, want in (0, %v]", timeout, eventTimeout)
	}
}

// TestWriteInboxBadSignature checks that a signature defect is reported as not
// written, logged and not retried.
func TestWriteInboxBadSignature(t *testing.T) {
	rec := newRecordingInbox(inbox.ErrBadSignature)
	d, buf := newWriteInboxDelivery(t, sendSettings{
		InboxRetries: 2,
		InboxBackoff: time.Millisecond,
		InboxTimeout: time.Second,
	})
	target := writeInboxTarget("api-worker", rec)

	got := d.writeInbox(context.Background(), time.Now().Add(time.Second), target, "sig", "text", "msg")
	if got != notWritten {
		t.Fatalf("outcome = %v, want notWritten", got)
	}
	if n := rec.Count(); n != 1 {
		t.Fatalf("calls = %d, want 1", n)
	}
	if log := buf.String(); !strings.Contains(log, "bad_signature") {
		t.Fatalf("log = %q, want it to contain %q", log, "bad_signature")
	}
}

// TestWriteInboxUsesTargetsBackend checks that the write goes through the target's
// own backend.
func TestWriteInboxUsesTargetsBackend(t *testing.T) {
	first := newRecordingInbox()
	second := newRecordingInbox()
	d, _ := newWriteInboxDelivery(t, sendSettings{
		InboxRetries: 2,
		InboxBackoff: time.Millisecond,
		InboxTimeout: time.Second,
	})

	got := d.writeInbox(context.Background(), time.Now().Add(time.Second), writeInboxTarget("first", first), "sig", "text", "msg")
	if got != written {
		t.Fatalf("outcome = %v, want written", got)
	}
	if n := first.Count(); n != 1 {
		t.Fatalf("first backend calls = %d, want 1", n)
	}
	if n := second.Count(); n != 0 {
		t.Fatalf("second backend calls = %d, want 0", n)
	}

	got = d.writeInbox(context.Background(), time.Now().Add(time.Second), writeInboxTarget("second", second), "sig", "text", "msg")
	if got != written {
		t.Fatalf("second target outcome = %v, want written", got)
	}
	if n := first.Count(); n != 1 {
		t.Fatalf("first backend calls after the second target = %d, want 1", n)
	}
	if n := second.Count(); n != 1 {
		t.Fatalf("second backend calls = %d, want 1", n)
	}
}

// TestWriteInboxNilBackend checks that a snapshot without a backend is reported
// as not written and logged instead of crashing.
func TestWriteInboxNilBackend(t *testing.T) {
	d, buf := newWriteInboxDelivery(t, sendSettings{
		InboxRetries: 2,
		InboxBackoff: time.Millisecond,
		InboxTimeout: time.Second,
	})
	target := agentView{Name: "api-worker", Session: inbox.Session{}}

	got := d.writeInbox(context.Background(), time.Now().Add(time.Second), target, "sig", "text", "msg")
	if got != notWritten {
		t.Fatalf("outcome = %v, want notWritten", got)
	}
	if log := buf.String(); !strings.Contains(log, "no_inbox_writer") {
		t.Fatalf("log = %q, want it to contain %q", log, "no_inbox_writer")
	}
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
