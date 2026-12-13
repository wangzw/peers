package broker

import (
	"context"
	"time"
)

type writeOutcome int

const (
	// written means the adapter accepted the message.
	written writeOutcome = iota
	// notWritten means the adapter certainly did not accept the message, so
	// retrying is safe.
	notWritten
	// uncertain means the message may have been accepted. Retrying could deliver
	// the message twice, so it is never retried.
	uncertain
	// gone means the agent left the table before or during the attempt; the
	// message was certainly not delivered and is not retried.
	gone
)

func (d *delivery) writeInbox(ctx context.Context, deadline time.Time, target agentView, sig, text, msgID string) writeOutcome {
	return d.writeWith(ctx, deadline, func(opCtx context.Context, timeout time.Duration) handResult {
		return target.Hand.Hand(opCtx, sig, text, msgID, timeout)
	})
}

// writeFileInbox hands a file message to target, retrying like writeInbox. An
// adapter that cannot take a file message is not written.
func (d *delivery) writeFileInbox(ctx context.Context, deadline time.Time, target agentView, msg fileHandoffMessage) writeOutcome {
	fh, ok := target.Hand.(fileHandoff)
	if !ok {
		return notWritten
	}
	return d.writeWith(ctx, deadline, func(opCtx context.Context, timeout time.Duration) handResult {
		return fh.HandFile(opCtx, msg, timeout)
	})
}

// writeWith runs the inbox retry loop around one hand-off attempt.
func (d *delivery) writeWith(ctx context.Context, deadline time.Time, hand func(context.Context, time.Duration) handResult) writeOutcome {
	settings := d.deps.Settings.Send()

	for attempt := 0; attempt <= settings.InboxRetries; attempt++ {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return notWritten
		}

		opCtx, cancel := context.WithDeadline(ctx, deadline)
		outcome := hand(opCtx, min(settings.InboxTimeout, remaining))
		cancel()
		switch outcome {
		case handWritten:
			return written
		case handUncertain:
			return uncertain
		case handGone:
			return gone
		}
		// handNotWritten: retry until the configured attempts are used up.
		if attempt == settings.InboxRetries || !waitInboxBackoff(ctx, deadline, settings.InboxBackoff) {
			return notWritten
		}
	}
	return notWritten
}

// waitInboxBackoff waits one retry backoff or until the deadline or the context
// ends, and reports whether another attempt may start.
func waitInboxBackoff(ctx context.Context, deadline time.Time, backoff time.Duration) bool {
	timer := time.NewTimer(min(backoff, time.Until(deadline)))
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}
