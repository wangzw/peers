package relay

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
)

// connKind is the kind a connection log line records.
type connKind string

const (
	connKindRegistration connKind = "registration"
	connKindRelayed      connKind = "relayed"
	connKindRefused      connKind = "refused"
)

// close_reason values of an authenticated leg or relayed connection.
const (
	closePeerClosed       = "peer_closed"
	closeIdleTimeout      = "idle_timeout"
	closeHandshakeTimeout = "handshake_timeout"
	closeSuperseded       = "superseded"
	closeKeyInvalid       = "key_invalid"
	closeRelayStopping    = "relay_stopping"
	closeProtocolError    = "protocol_error"
)

// connClosed is the record of one closed leg or relayed connection. It has no
// field for an API key, its hash, a registration signature or a relayed byte.
type connClosed struct {
	kind         connKind
	user         string
	keyID        string
	peerUser     string
	peerKeyID    string
	rendezvousID string
	source       string
	bytesUp      int64
	bytesDown    int64
	duration     time.Duration
	throttled    time.Duration
	closeReason  string
}

// refusedCloseReason returns the close_reason of a refused authenticated leg:
// "refused_" and the lowercase refusal reason.
func refusedCloseReason(reason relaypb.RefuseReason) string {
	name := strings.TrimPrefix(reason.String(), "REFUSE_REASON_")
	return "refused_" + strings.ToLower(name)
}

// connLog writes the relay's connection log. It is safe for concurrent use.
type connLog struct {
	log   *slog.Logger
	clock func() time.Time

	mu        sync.Mutex
	unauthed  map[string]int
	lastFlush time.Time
}

// newConnLog returns a connection log writing through log and reading the time
// from clock.
func newConnLog(log *slog.Logger, clock func() time.Time) *connLog {
	return &connLog{
		log:       log,
		clock:     clock,
		unauthed:  make(map[string]int),
		lastFlush: clock(),
	}
}

// closed writes one relay: connection closed line at Info for r.
func (l *connLog) closed(r connClosed) {
	l.log.LogAttrs(context.Background(), slog.LevelInfo, "relay: connection closed", r.attrs()...)
}

// attrs renders r as the attributes of its connection log line. String fields
// that are empty are omitted; the peer fields are written only for a relayed
// connection.
func (r connClosed) attrs() []slog.Attr {
	attrs := []slog.Attr{slog.String("kind", string(r.kind))}
	attrs = appendString(attrs, "user", r.user)
	attrs = appendString(attrs, "key_id", r.keyID)
	if r.kind == connKindRelayed {
		attrs = appendString(attrs, "peer_user", r.peerUser)
		attrs = appendString(attrs, "peer_key_id", r.peerKeyID)
	}
	attrs = appendString(attrs, "rendezvous_id", r.rendezvousID)
	attrs = appendString(attrs, "source", r.source)
	attrs = append(attrs,
		slog.Int64("bytes_up", r.bytesUp),
		slog.Int64("bytes_down", r.bytesDown),
		slog.Duration("duration", r.duration),
		slog.Duration("throttled", r.throttled),
		slog.String("close_reason", r.closeReason),
	)
	return attrs
}

func appendString(attrs []slog.Attr, key, value string) []slog.Attr {
	if value == "" {
		return attrs
	}
	return append(attrs, slog.String(key, value))
}

// unauthenticated counts one leg from source that closes without a valid key.
func (l *connLog) unauthenticated(source string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.unauthed[source]++
}

// flushIfDue writes the unauthenticated lines when a minute has passed since
// the last write and does nothing otherwise.
func (l *connLog) flushIfDue() {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.clock()
	if now.Sub(l.lastFlush) < time.Minute {
		return
	}
	l.lastFlush = now
	l.writeUnauthenticated()
}

// flush writes the unauthenticated counts not yet written and clears them.
func (l *connLog) flush() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.writeUnauthenticated()
}

// writeUnauthenticated writes one line per source with its count. The caller
// holds l.mu.
func (l *connLog) writeUnauthenticated() {
	if len(l.unauthed) == 0 {
		return
	}
	for source, count := range l.unauthed {
		l.log.LogAttrs(context.Background(), slog.LevelInfo, "relay: unauthenticated connections",
			slog.String("source", source), slog.Int("count", count))
	}
	l.unauthed = make(map[string]int)
}
