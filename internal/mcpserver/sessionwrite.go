package mcpserver

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/wangzw/peers/internal/adapter"
	"github.com/wangzw/peers/internal/inbox"
)

type deliverFunc func(ctx context.Context, socketPath, sig, text, msgID, token string, timeout time.Duration) error

type sessionWriter struct {
	socketPath string
	token      string
	deliver    deliverFunc
	log        *slog.Logger
}

func newSessionWriter(socketPath, token string, deliver deliverFunc, log *slog.Logger) *sessionWriter {
	if log == nil {
		log = slog.Default()
	}
	return &sessionWriter{socketPath: socketPath, token: token, deliver: deliver, log: log}
}

// Write answers one delivery; it satisfies deliveryWriter.
func (w *sessionWriter) Write(ctx context.Context, d adapter.Delivery) adapter.Outcome {
	return w.write(ctx, d)
}

func (w *sessionWriter) write(ctx context.Context, d adapter.Delivery) adapter.Outcome {
	if ctx.Err() != nil {
		return adapter.NotAccepted
	}

	var timeout time.Duration
	if deadline, ok := ctx.Deadline(); ok {
		timeout = time.Until(deadline)
		if timeout < 0 {
			timeout = 0
		}
	}

	err := w.deliver(ctx, w.socketPath, d.Sender, d.Text, d.MessageID, w.token, timeout)
	switch {
	case err == nil:
		return adapter.Accepted
	case errors.Is(err, inbox.ErrNotWritten):
		return adapter.NotAccepted
	case errors.Is(err, inbox.ErrBadSignature):
		w.log.Error("a delivery signature would be altered by the receiver", "delivery_id", d.ID, "message_id", d.MessageID)
		return adapter.NotAccepted
	default:
		return adapter.Uncertain
	}
}
