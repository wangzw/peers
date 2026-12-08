package relay

import (
	"context"
	"log/slog"
	"net/netip"
	"time"

	relayserver "github.com/wangzw/peers/pkg/relay"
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

// appendString appends key with value unless value is empty.
func appendString(attrs []slog.Attr, key, value string) []slog.Attr {
	if value == "" {
		return attrs
	}
	return append(attrs, slog.String(key, value))
}

// appendCount appends a reason count only when it is not zero.
func appendCount(attrs []slog.Attr, key string, count int) []slog.Attr {
	if count == 0 {
		return attrs
	}
	return append(attrs, slog.Int(key, count))
}
