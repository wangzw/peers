package broker

import (
	"context"
	"errors"
	"time"

	"github.com/wangzw/peers/internal/inbox"
)

type writeOutcome int

const (
	// written means the frame was written and the receiver closed the
	// connection.
	written writeOutcome = iota
	// notWritten means nothing reached the session, so retrying is safe.
	notWritten
	// uncertain means the frame may have been received. Retrying could deliver
	// the message twice, so it is never retried.
	uncertain
	// gone means the agent left the table before or during the attempt; the
	// message was certainly not delivered and is not retried.
	gone
)

func (d *delivery) writeInbox(ctx context.Context, deadline time.Time, target agentView, sig, text, msgID string) writeOutcome {
	settings := d.deps.Settings.Send()

	for attempt := 0; attempt <= settings.InboxRetries; attempt++ {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return notWritten
		}

		if target.Hand != nil {
			opCtx, cancel := context.WithDeadline(ctx, deadline)
			outcome := target.Hand.Hand(opCtx, sig, text, msgID, min(settings.InboxTimeout, remaining))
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
			continue
		}

		if target.Inbox == nil {
			d.logInboxError("no_inbox_writer", target)
			return notWritten
		}

		opCtx, cancel := context.WithDeadline(ctx, deadline)
		err := target.Inbox.Deliver(opCtx, target.Session, sig, text, msgID, min(settings.InboxTimeout, remaining))
		cancel()

		switch {
		case err == nil:
			return written
		case errors.Is(err, inbox.ErrUncertain):
			return uncertain
		case errors.Is(err, inbox.ErrBadSignature):
			// This Broker generates the signature, so a bad one is a defect
			// rather than a transient failure; retrying would repeat it.
			d.logInboxError("bad_signature", target)
			return notWritten
		case errors.Is(err, inbox.ErrNotWritten):
			if attempt == settings.InboxRetries || !waitInboxBackoff(ctx, deadline, settings.InboxBackoff) {
				return notWritten
			}
		default:
			return uncertain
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

func (d *delivery) logInboxError(event string, target agentView) {
	d.logger().Error(event, "target", target.Name)
}
