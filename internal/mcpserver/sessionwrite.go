package mcpserver

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/wangzw/peers/internal/inbox"
	"github.com/wangzw/peers/pkg/peers"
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
func (w *sessionWriter) Write(ctx context.Context, d peers.Message) peers.Outcome {
	return w.write(ctx, d)
}

func (w *sessionWriter) write(ctx context.Context, d peers.Message) peers.Outcome {
	if ctx.Err() != nil {
		return peers.NotAccepted
	}

	var timeout time.Duration
	if deadline, ok := ctx.Deadline(); ok {
		timeout = time.Until(deadline)
		if timeout < 0 {
			timeout = 0
		}
	}

	err := w.deliver(ctx, w.socketPath, d.From, d.Text, d.ID, w.token, timeout)
	switch {
	case err == nil:
		return peers.Accepted
	case errors.Is(err, inbox.ErrNotWritten):
		return peers.NotAccepted
	case errors.Is(err, inbox.ErrBadSignature):
		w.log.Error("a delivery signature would be altered by the receiver", "message_id", d.ID)
		return peers.NotAccepted
	default:
		return peers.Uncertain
	}
}
