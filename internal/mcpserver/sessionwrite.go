package mcpserver

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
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

// newNoticeID returns a canonical UUID for one file-transfer notice, so each
// notice is a distinct message in the session. crypto/rand never fails on
// supported platforms.
func newNoticeID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic("mcpserver: crypto/rand failed: " + err.Error())
	}
	b[6] = b[6]&0x0f | 0x40 // version 4
	b[8] = b[8]&0x3f | 0x80 // RFC 4122 variant
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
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
