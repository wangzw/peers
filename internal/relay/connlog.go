package relay

import (
	"context"
	"log/slog"
	"net/netip"
	"strings"
	"sync"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/relayserver"
)

// connLogSink writes the relay engine's events as the connection log's lines.
// The engine calls Event from several goroutines.
type connLogSink struct {
	log *slog.Logger
}

func newConnLogSink(log *slog.Logger) *connLogSink {
	return &connLogSink{log: log}
}

// Event writes the line of one engine event. An event of a type the sink does
// not know writes nothing.
func (s *connLogSink) Event(e relayserver.Event) {
	switch e := e.(type) {
	case relayserver.RelayedConnectionClosed:
		s.relayedConnectionClosed(e)
	case relayserver.DialFailed:
		s.dialFailed(e)
	case relayserver.RegistrationClosed:
		s.registrationClosed(e)
	case relayserver.RequestRefused:
		s.requestRefused(e)
	case relayserver.RequestRefusalsSuppressed:
		s.requestRefusalsSuppressed(e)
	case relayserver.UnauthenticatedSummary:
		s.unauthenticatedSummary(e)
	case relayserver.UsageLine:
		s.usageLine(e)
	case relayserver.RelayUsageLine:
		s.relayUsageLine(e)
	case relayserver.QuotaUsedUp:
		s.quotaUsedUp(e)
	case relayserver.WarningRaised:
		s.warningRaised(e)
	case relayserver.WarningCleared:
		s.warningCleared(e)
	}
}

// relayedConnectionClosed writes the line of one closed relayed connection.
func (s *connLogSink) relayedConnectionClosed(e relayserver.RelayedConnectionClosed) {
	var attrs []slog.Attr
	attrs = appendString(attrs, "dial_id", e.DialID)
	attrs = appendString(attrs, "dialer_user", e.DialerUser)
	attrs = appendString(attrs, "dialer_key_id", e.DialerKeyID)
	attrs = appendString(attrs, "target_user", e.TargetUser)
	attrs = appendString(attrs, "target_key_id", e.TargetKeyID)
	attrs = appendString(attrs, "rendezvous_id", e.RendezvousID)
	attrs = appendString(attrs, "dialer_client", addrText(e.DialerClient))
	attrs = appendString(attrs, "target_client", addrText(e.TargetClient))
	attrs = appendString(attrs, "dialer_protocol", e.DialerProtocol)
	attrs = appendString(attrs, "target_protocol", e.TargetProtocol)
	attrs = append(attrs,
		slog.Int64("bytes_from_dialer", e.BytesFromDialer),
		slog.Int64("bytes_from_target", e.BytesFromTarget),
		slog.String("duration", e.Duration.String()),
		slog.String("throttled", e.Throttled.String()),
	)
	attrs = appendString(attrs, "close_reason", e.CloseReason)
	s.log.LogAttrs(context.Background(), slog.LevelInfo, "relay: relayed connection closed", attrs...)
}

// dialFailed writes the line of one dial that never reached forwarding.
func (s *connLogSink) dialFailed(e relayserver.DialFailed) {
	var attrs []slog.Attr
	attrs = appendString(attrs, "dial_id", e.DialID)
	attrs = appendString(attrs, "dialer_user", e.DialerUser)
	attrs = appendString(attrs, "dialer_key_id", e.DialerKeyID)
	attrs = appendString(attrs, "target_user", e.TargetUser)
	attrs = appendString(attrs, "rendezvous_id", e.RendezvousID)
	attrs = appendString(attrs, "dialer_client", addrText(e.DialerClient))
	attrs = append(attrs, slog.String("duration", e.Duration.String()))
	attrs = appendString(attrs, "close_reason", e.CloseReason)
	attrs = appendString(attrs, "decline_reason", e.DeclineReason)
	s.log.LogAttrs(context.Background(), slog.LevelInfo, "relay: dial failed", attrs...)
}

// registrationClosed writes the line of one registration that ended.
func (s *connLogSink) registrationClosed(e relayserver.RegistrationClosed) {
	var attrs []slog.Attr
	attrs = appendString(attrs, "registration_id", e.RegistrationID)
	attrs = appendString(attrs, "user", e.User)
	attrs = appendString(attrs, "key_id", e.KeyID)
	attrs = appendString(attrs, "rendezvous_id", e.RendezvousID)
	attrs = appendString(attrs, "client", addrText(e.Client))
	attrs = append(attrs,
		slog.String("duration", e.Duration.String()),
		slog.Int("dials_notified", e.DialsNotified),
	)
	attrs = appendString(attrs, "close_reason", e.CloseReason)
	s.log.LogAttrs(context.Background(), slog.LevelInfo, "relay: registration closed", attrs...)
}

// requestRefused writes the line of one refused request of a known relay user.
func (s *connLogSink) requestRefused(e relayserver.RequestRefused) {
	var attrs []slog.Attr
	attrs = appendString(attrs, "user", e.User)
	attrs = appendString(attrs, "key_id", e.KeyID)
	attrs = appendString(attrs, "endpoint", e.Endpoint)
	attrs = appendString(attrs, "code", e.Code)
	attrs = appendString(attrs, "limit", e.Limit)
	attrs = appendString(attrs, "cause", e.Cause)
	attrs = appendString(attrs, "rendezvous_id", e.RendezvousID)
	attrs = appendString(attrs, "client", addrText(e.Client))
	s.log.LogAttrs(context.Background(), slog.LevelInfo, "relay: request refused", attrs...)
}

// requestRefusalsSuppressed writes the line that sums one relay user's refusals
// that were not written individually.
func (s *connLogSink) requestRefusalsSuppressed(e relayserver.RequestRefusalsSuppressed) {
	var attrs []slog.Attr
	attrs = appendString(attrs, "user", e.User)
	attrs = append(attrs, slog.Int("count", e.Count))
	s.log.LogAttrs(context.Background(), slog.LevelInfo, "relay: request refusals suppressed", attrs...)
}

// unauthenticatedSummary writes the line of one source's connections that
// closed without a valid key or token, or the line that sums the sources not
// written individually.
func (s *connLogSink) unauthenticatedSummary(e relayserver.UnauthenticatedSummary) {
	var attrs []slog.Attr
	if e.Source.IsValid() {
		attrs = append(attrs, slog.String("source", sourceText(e.Source)))
	} else {
		attrs = append(attrs, slog.String("source", "other"))
	}
	if e.Sources > 0 {
		attrs = append(attrs, slog.Int("sources", e.Sources))
	}
	attrs = append(attrs, slog.Int("count", e.Count))
	attrs = appendCount(attrs, "evicted", e.Evicted)
	attrs = appendCount(attrs, "refused_at_accept", e.RefusedAtAccept)
	attrs = appendCount(attrs, "deadline", e.Deadline)
	attrs = appendCount(attrs, "peer_closed", e.PeerClosed)
	attrs = appendCount(attrs, "source_limit", e.SourceLimit)
	attrs = appendCount(attrs, "relay_full", e.RelayFull)
	attrs = appendCount(attrs, "tls_alert", e.TLSAlert)
	attrs = appendCount(attrs, "tls_relay_v1", e.TLSRelayV1)
	attrs = appendCount(attrs, "tls_failed", e.TLSFailed)
	attrs = appendCount(attrs, "not_http", e.NotHTTP)
	attrs = appendCount(attrs, "bad_request", e.BadRequest)
	attrs = appendCount(attrs, "key_missing", e.KeyMissing)
	attrs = appendCount(attrs, "key_unknown", e.KeyUnknown)
	attrs = appendCount(attrs, "token_invalid", e.TokenInvalid)
	attrs = appendCount(attrs, "untrusted_forwarding", e.UntrustedForwarding)
	s.log.LogAttrs(context.Background(), slog.LevelInfo, "relay: unauthenticated connections", attrs...)
}

// usageLine writes the line of one relay user's usage since the previous line.
func (s *connLogSink) usageLine(e relayserver.UsageLine) {
	var attrs []slog.Attr
	attrs = appendString(attrs, "user", e.User)
	attrs = append(attrs,
		slog.Int64("bytes_sent", e.BytesSent),
		slog.Int64("bytes_sent_total", e.BytesSentTotal),
		slog.Int("relayed_connections", e.RelayedConnections),
		slog.Int("relayed_connections_opened", e.RelayedConnectionsOpened),
		slog.Int("registrations", e.Registrations),
		slog.String("throttled", e.Throttled.String()),
	)
	if e.QuotaUsed != nil {
		attrs = append(attrs, slog.Int64("quota_used", *e.QuotaUsed))
	}
	s.log.LogAttrs(context.Background(), slog.LevelInfo, "relay: usage", attrs...)
}

// relayUsageLine writes the line of the relay's usage since the previous line.
func (s *connLogSink) relayUsageLine(e relayserver.RelayUsageLine) {
	attrs := []slog.Attr{
		slog.Int64("bytes_forwarded", e.BytesForwarded),
		slog.Int64("bytes_forwarded_total", e.BytesForwardedTotal),
		slog.Int("relayed_connections", e.RelayedConnections),
		slog.Int("relayed_connections_opened", e.RelayedConnectionsOpened),
		slog.Int("throttled_connections", e.ThrottledConnections),
	}
	s.log.LogAttrs(context.Background(), slog.LevelInfo, "relay: relay usage", attrs...)
}

// quotaUsedUp writes the line of one relay user that reached its traffic quota.
func (s *connLogSink) quotaUsedUp(e relayserver.QuotaUsedUp) {
	var attrs []slog.Attr
	attrs = appendString(attrs, "user", e.User)
	attrs = append(attrs,
		slog.Int64("quota", e.Quota),
		slog.String("resets_at", e.ResetsAt.UTC().Format(time.RFC3339)),
	)
	s.log.LogAttrs(context.Background(), slog.LevelInfo, "relay: quota used up", attrs...)
}

// warningRaised writes the line of one warning the engine raised.
func (s *connLogSink) warningRaised(e relayserver.WarningRaised) {
	s.log.LogAttrs(context.Background(), slog.LevelWarn, "relay: warning",
		slog.String("code", e.Code),
		slog.String("message", e.Message),
	)
}

// warningCleared writes the line of one warning the engine cleared.
func (s *connLogSink) warningCleared(e relayserver.WarningCleared) {
	s.log.LogAttrs(context.Background(), slog.LevelInfo, "relay: warning cleared",
		slog.String("code", e.Code),
	)
}

// addrText returns a as an IP address without a port, or the empty string when
// the event carries no address.
func addrText(a netip.Addr) string {
	if !a.IsValid() {
		return ""
	}
	return a.Unmap().String()
}

// sourceText returns a as the source of a connection: an IPv4 address, or the
// /64 prefix of an IPv6 address.
func sourceText(a netip.Addr) string {
	a = a.Unmap()
	if a.Is4() {
		return a.String()
	}
	return netip.PrefixFrom(a, 64).Masked().String()
}

// appendCount appends a reason count only when it is not zero.
func appendCount(attrs []slog.Attr, key string, count int) []slog.Attr {
	if count == 0 {
		return attrs
	}
	return append(attrs, slog.Int(key, count))
}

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

// unauthenticatedSource is the pending count of one source's legs that closed
// without a valid key, and the counts of those whose TLS handshake failed, per
// reason.
type unauthenticatedSource struct {
	count   int
	reasons map[string]int
}

// connLog writes the relay's connection log. It is safe for concurrent use.
type connLog struct {
	log   *slog.Logger
	clock func() time.Time

	mu        sync.Mutex
	unauthed  map[string]*unauthenticatedSource
	lastFlush time.Time
}

// newConnLog returns a connection log writing through log and reading the time
// from clock.
func newConnLog(log *slog.Logger, clock func() time.Time) *connLog {
	return &connLog{
		log:       log,
		clock:     clock,
		unauthed:  make(map[string]*unauthenticatedSource),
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
// reason, when not empty, is why its TLS handshake failed.
func (l *connLog) unauthenticated(source, reason string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	entry := l.unauthed[source]
	if entry == nil {
		entry = &unauthenticatedSource{reasons: make(map[string]int)}
		l.unauthed[source] = entry
	}
	entry.count++
	if reason != "" {
		entry.reasons[reason]++
	}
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

// writeUnauthenticated writes one line per source with its count and the
// non-zero counts of its failed TLS handshakes by reason. The caller holds
// l.mu.
func (l *connLog) writeUnauthenticated() {
	if len(l.unauthed) == 0 {
		return
	}
	for source, entry := range l.unauthed {
		attrs := []slog.Attr{slog.String("source", source), slog.Int("count", entry.count)}
		for _, reason := range tlsReasons {
			if count := entry.reasons[reason]; count > 0 {
				attrs = append(attrs, slog.Int(reason, count))
			}
		}
		l.log.LogAttrs(context.Background(), slog.LevelInfo, "relay: unauthenticated connections", attrs...)
	}
	l.unauthed = make(map[string]*unauthenticatedSource)
}
