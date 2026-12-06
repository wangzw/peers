package relay

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/internal/relay/relayusers"
	"github.com/wangzw/peers/relayserver"
)

// connLogDecode reads every JSON line in buf and resets it.
func connLogDecode(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var lines []map[string]any
	dec := json.NewDecoder(buf)
	dec.UseNumber()
	for {
		var line map[string]any
		if err := dec.Decode(&line); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			t.Fatalf("decode log line: %v", err)
		}
		lines = append(lines, line)
	}
	buf.Reset()
	return lines
}

func connLogString(t *testing.T, line map[string]any, key string) string {
	t.Helper()
	value, ok := line[key]
	if !ok {
		t.Fatalf("line has no %q attribute: %v", key, line)
	}
	s, ok := value.(string)
	if !ok {
		t.Fatalf("line attribute %q is %T, want string", key, value)
	}
	return s
}

func connLogInt(t *testing.T, line map[string]any, key string) int64 {
	t.Helper()
	value, ok := line[key]
	if !ok {
		t.Fatalf("line has no %q attribute: %v", key, line)
	}
	number, ok := value.(json.Number)
	if !ok {
		t.Fatalf("line attribute %q is %T, want number", key, value)
	}
	n, err := number.Int64()
	if err != nil {
		t.Fatalf("line attribute %q = %q, want integer: %v", key, number, err)
	}
	return n
}

func connLogAbsent(t *testing.T, line map[string]any, key string) {
	t.Helper()
	if value, ok := line[key]; ok {
		t.Errorf("line has unexpected %q attribute %v", key, value)
	}
}

// TestConnLogClosedWritesFields checks that each kind writes the fields of the
// connection log table and that the peer fields appear only on a relayed line.
func TestConnLogClosedWritesFields(t *testing.T) {
	cases := []struct {
		name     string
		record   connClosed
		wantPeer bool
	}{
		{
			name: "registration",
			record: connClosed{
				kind:         connKindRegistration,
				user:         "alice",
				keyID:        "7k2m9x4q",
				rendezvousID: "rid",
				source:       "192.0.2.7:1234",
				bytesUp:      12,
				bytesDown:    34,
				duration:     3 * time.Second,
				closeReason:  closeIdleTimeout,
			},
		},
		{
			name: "relayed",
			record: connClosed{
				kind:         connKindRelayed,
				user:         "alice",
				keyID:        "7k2m9x4q",
				peerUser:     "bob",
				peerKeyID:    "5r8n3p6z",
				rendezvousID: "rid",
				source:       "192.0.2.7:1234",
				bytesUp:      12,
				bytesDown:    34,
				duration:     3 * time.Second,
				throttled:    250 * time.Millisecond,
				closeReason:  closePeerClosed,
			},
			wantPeer: true,
		},
		{
			name: "refused",
			record: connClosed{
				kind:         connKindRefused,
				user:         "alice",
				keyID:        "7k2m9x4q",
				rendezvousID: "rid",
				source:       "192.0.2.7:1234",
				bytesUp:      12,
				bytesDown:    34,
				duration:     3 * time.Second,
				closeReason:  refusedCloseReason(relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT),
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			l := newConnLog(slog.New(slog.NewJSONHandler(&buf, nil)), func() time.Time {
				return time.Unix(0, 0)
			})
			l.closed(tc.record)

			lines := connLogDecode(t, &buf)
			if len(lines) != 1 {
				t.Fatalf("wrote %d lines, want 1", len(lines))
			}
			line := lines[0]
			if got := connLogString(t, line, "msg"); got != "relay: connection closed" {
				t.Errorf("msg = %q, want %q", got, "relay: connection closed")
			}
			if got := connLogString(t, line, "level"); got != "INFO" {
				t.Errorf("level = %q, want INFO", got)
			}
			if got := connLogString(t, line, "kind"); got != string(tc.record.kind) {
				t.Errorf("kind = %q, want %q", got, tc.record.kind)
			}
			if got := connLogString(t, line, "user"); got != tc.record.user {
				t.Errorf("user = %q, want %q", got, tc.record.user)
			}
			if got := connLogString(t, line, "key_id"); got != tc.record.keyID {
				t.Errorf("key_id = %q, want %q", got, tc.record.keyID)
			}
			if got := connLogString(t, line, "rendezvous_id"); got != tc.record.rendezvousID {
				t.Errorf("rendezvous_id = %q, want %q", got, tc.record.rendezvousID)
			}
			if got := connLogString(t, line, "source"); got != tc.record.source {
				t.Errorf("source = %q, want %q", got, tc.record.source)
			}
			if got := connLogInt(t, line, "bytes_up"); got != tc.record.bytesUp {
				t.Errorf("bytes_up = %d, want %d", got, tc.record.bytesUp)
			}
			if got := connLogInt(t, line, "bytes_down"); got != tc.record.bytesDown {
				t.Errorf("bytes_down = %d, want %d", got, tc.record.bytesDown)
			}
			if got := connLogInt(t, line, "duration"); got != int64(tc.record.duration) {
				t.Errorf("duration = %d, want %d", got, tc.record.duration)
			}
			if got := connLogInt(t, line, "throttled"); got != int64(tc.record.throttled) {
				t.Errorf("throttled = %d, want %d", got, tc.record.throttled)
			}
			if got := connLogString(t, line, "close_reason"); got != tc.record.closeReason {
				t.Errorf("close_reason = %q, want %q", got, tc.record.closeReason)
			}
			if tc.wantPeer {
				if got := connLogString(t, line, "peer_user"); got != tc.record.peerUser {
					t.Errorf("peer_user = %q, want %q", got, tc.record.peerUser)
				}
				if got := connLogString(t, line, "peer_key_id"); got != tc.record.peerKeyID {
					t.Errorf("peer_key_id = %q, want %q", got, tc.record.peerKeyID)
				}
			} else {
				connLogAbsent(t, line, "peer_user")
				connLogAbsent(t, line, "peer_key_id")
			}
		})
	}
}

// TestConnLogClosedOmitsEmptyFields checks that a kind with no value for a
// string field writes no attribute for it.
func TestConnLogClosedOmitsEmptyFields(t *testing.T) {
	var buf bytes.Buffer
	l := newConnLog(slog.New(slog.NewJSONHandler(&buf, nil)), func() time.Time {
		return time.Unix(0, 0)
	})
	l.closed(connClosed{
		kind:        connKindRefused,
		user:        "alice",
		keyID:       "7k2m9x4q",
		source:      "192.0.2.7:1234",
		closeReason: closeHandshakeTimeout,
	})

	lines := connLogDecode(t, &buf)
	if len(lines) != 1 {
		t.Fatalf("wrote %d lines, want 1", len(lines))
	}
	connLogAbsent(t, lines[0], "rendezvous_id")
	connLogAbsent(t, lines[0], "peer_user")
	connLogAbsent(t, lines[0], "peer_key_id")
}

// TestConnLogUnauthenticatedAggregation checks that unauthenticated legs are
// written once a minute per source, that an empty minute writes nothing, and
// that the remainder is written on flush.
func TestConnLogUnauthenticatedAggregation(t *testing.T) {
	var buf bytes.Buffer
	now := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	l := newConnLog(slog.New(slog.NewJSONHandler(&buf, nil)), func() time.Time { return now })

	l.unauthenticated("192.0.2.7/32", "")
	l.unauthenticated("192.0.2.7/32", "")
	l.unauthenticated("2001:db8::/64", "")

	now = now.Add(30 * time.Second)
	l.flushIfDue()
	if lines := connLogDecode(t, &buf); len(lines) != 0 {
		t.Fatalf("flushed %d lines before the minute passed, want 0", len(lines))
	}

	now = now.Add(30 * time.Second)
	l.flushIfDue()
	lines := connLogDecode(t, &buf)
	if len(lines) != 2 {
		t.Fatalf("wrote %d lines for two sources, want 2", len(lines))
	}
	counts := make(map[string]int64)
	for _, line := range lines {
		if got := connLogString(t, line, "msg"); got != "relay: unauthenticated connections" {
			t.Errorf("msg = %q, want %q", got, "relay: unauthenticated connections")
		}
		if got := connLogString(t, line, "level"); got != "INFO" {
			t.Errorf("level = %q, want INFO", got)
		}
		for _, reason := range tlsReasons {
			connLogAbsent(t, line, reason)
		}
		counts[connLogString(t, line, "source")] = connLogInt(t, line, "count")
	}
	if got := counts["192.0.2.7/32"]; got != 2 {
		t.Errorf("count for 192.0.2.7/32 = %d, want 2", got)
	}
	if got := counts["2001:db8::/64"]; got != 1 {
		t.Errorf("count for 2001:db8::/64 = %d, want 1", got)
	}

	now = now.Add(time.Minute)
	l.flushIfDue()
	if lines := connLogDecode(t, &buf); len(lines) != 0 {
		t.Fatalf("wrote %d lines for an empty minute, want 0", len(lines))
	}

	l.unauthenticated("192.0.2.9/32", "")
	l.flush()
	lines = connLogDecode(t, &buf)
	if len(lines) != 1 {
		t.Fatalf("wrote %d lines on flush, want 1", len(lines))
	}
	if got := connLogString(t, lines[0], "source"); got != "192.0.2.9/32" {
		t.Errorf("source = %q, want 192.0.2.9/32", got)
	}
	if got := connLogInt(t, lines[0], "count"); got != 1 {
		t.Errorf("count = %d, want 1", got)
	}
}

// TestConnLogUnauthenticatedReasons checks that the unauthenticated line
// counts failed TLS handshakes per reason, omits zero reasons in field order,
// keeps sources apart and clears the counts after a write.
func TestConnLogUnauthenticatedReasons(t *testing.T) {
	var buf bytes.Buffer
	now := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	l := newConnLog(slog.New(slog.NewJSONHandler(&buf, nil)), func() time.Time { return now })

	l.unauthenticated("192.0.2.7/32", tlsNoALPN)
	l.unauthenticated("192.0.2.7/32", tlsNoALPN)
	l.unauthenticated("192.0.2.7/32", tlsTimeout)
	l.unauthenticated("192.0.2.7/32", "")
	l.unauthenticated("2001:db8::/64", tlsAlert)

	now = now.Add(time.Minute)
	l.flushIfDue()
	raw := buf.String()
	lines := connLogDecode(t, &buf)
	if len(lines) != 2 {
		t.Fatalf("wrote %d lines for two sources, want 2", len(lines))
	}
	bySource := make(map[string]map[string]any, len(lines))
	for _, line := range lines {
		if got := connLogString(t, line, "msg"); got != "relay: unauthenticated connections" {
			t.Errorf("msg = %q, want relay: unauthenticated connections", got)
		}
		bySource[connLogString(t, line, "source")] = line
	}

	v4 := bySource["192.0.2.7/32"]
	if v4 == nil {
		t.Fatal("no line for 192.0.2.7/32")
	}
	if got := connLogInt(t, v4, "count"); got != 4 {
		t.Errorf("count for 192.0.2.7/32 = %d, want 4", got)
	}
	if got := connLogInt(t, v4, tlsNoALPN); got != 2 {
		t.Errorf("%s for 192.0.2.7/32 = %d, want 2", tlsNoALPN, got)
	}
	if got := connLogInt(t, v4, tlsTimeout); got != 1 {
		t.Errorf("%s for 192.0.2.7/32 = %d, want 1", tlsTimeout, got)
	}
	for _, reason := range []string{tlsUnsupportedVersion, tlsNotTLS, tlsAlert, tlsPeerClosed, tlsOther} {
		connLogAbsent(t, v4, reason)
	}

	v6 := bySource["2001:db8::/64"]
	if v6 == nil {
		t.Fatal("no line for 2001:db8::/64")
	}
	if got := connLogInt(t, v6, "count"); got != 1 {
		t.Errorf("count for 2001:db8::/64 = %d, want 1", got)
	}
	if got := connLogInt(t, v6, tlsAlert); got != 1 {
		t.Errorf("%s for 2001:db8::/64 = %d, want 1", tlsAlert, got)
	}
	connLogAbsent(t, v6, tlsNoALPN)

	v4raw := ""
	for _, line := range strings.Split(raw, "\n") {
		if strings.Contains(line, `"192.0.2.7/32"`) {
			v4raw = line
		}
	}
	if v4raw == "" {
		t.Fatal("no raw line for 192.0.2.7/32")
	}
	order := []string{`"source":"192.0.2.7/32"`, `"count"`, `"tls_no_alpn"`, `"tls_timeout"`}
	for i := 1; i < len(order); i++ {
		before := strings.Index(v4raw, order[i-1])
		after := strings.Index(v4raw, order[i])
		if before < 0 || after < 0 || before > after {
			t.Errorf("field %s does not follow %s in %s", order[i], order[i-1], v4raw)
		}
	}

	now = now.Add(time.Minute)
	l.flushIfDue()
	if lines := connLogDecode(t, &buf); len(lines) != 0 {
		t.Fatalf("wrote %d lines after the counts were cleared, want 0", len(lines))
	}

	l.unauthenticated("192.0.2.9/32", tlsPeerClosed)
	l.flush()
	lines = connLogDecode(t, &buf)
	if len(lines) != 1 {
		t.Fatalf("wrote %d lines on flush, want 1", len(lines))
	}
	if got := connLogString(t, lines[0], "source"); got != "192.0.2.9/32" {
		t.Errorf("source = %q, want 192.0.2.9/32", got)
	}
	if got := connLogInt(t, lines[0], "count"); got != 1 {
		t.Errorf("count = %d, want 1", got)
	}
	if got := connLogInt(t, lines[0], tlsPeerClosed); got != 1 {
		t.Errorf("%s = %d, want 1", tlsPeerClosed, got)
	}
}

// TestConnLogNeverWritesKey checks that a line built from a leg authenticated
// with a known key holds neither the key nor its hash.
func TestConnLogNeverWritesKey(t *testing.T) {
	key := "prk_" + strings.Repeat("0", 52)
	hash := relayusers.HashKey(key)
	file := &relayusers.File{Users: []relayusers.User{{
		Name: "alice",
		Keys: []relayusers.Key{{ID: "7k2m9x4q", Hash: hash}},
	}}}
	owner := file.KeySet()[keyHash(key)]

	var buf bytes.Buffer
	l := newConnLog(slog.New(slog.NewJSONHandler(&buf, nil)), func() time.Time {
		return time.Unix(0, 0)
	})
	l.closed(connClosed{
		kind:        connKindRegistration,
		user:        owner.User,
		keyID:       owner.KeyID,
		source:      "192.0.2.7:1234",
		duration:    time.Second,
		closeReason: closeRelayStopping,
	})

	out := buf.String()
	if strings.Contains(out, key) {
		t.Errorf("connection log holds the API key: %s", out)
	}
	if strings.Contains(out, hash) {
		t.Errorf("connection log holds the key hash: %s", out)
	}
}

// TestConnLogRefusedCloseReason checks the close_reason of every relay refusal.
func TestConnLogRefusedCloseReason(t *testing.T) {
	cases := []struct {
		reason relaypb.RefuseReason
		want   string
	}{
		{relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED, "refused_key_rejected"},
		{relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT, "refused_user_limit"},
		{relaypb.RefuseReason_REFUSE_REASON_UNAVAILABLE, "refused_unavailable"},
		{relaypb.RefuseReason_REFUSE_REASON_TARGET_NOT_REGISTERED, "refused_target_not_registered"},
		{relaypb.RefuseReason_REFUSE_REASON_BAD_REGISTRATION, "refused_bad_registration"},
		{relaypb.RefuseReason_REFUSE_REASON_PROTOCOL_VERSION, "refused_protocol_version"},
		{relaypb.RefuseReason_REFUSE_REASON_BAD_REQUEST, "refused_bad_request"},
		{relaypb.RefuseReason_REFUSE_REASON_JOIN_EXPIRED, "refused_join_expired"},
	}
	for _, tc := range cases {
		if got := refusedCloseReason(tc.reason); got != tc.want {
			t.Errorf("refusedCloseReason(%v) = %q, want %q", tc.reason, got, tc.want)
		}
	}
}

// testRendezvousID is a well-formed rendezvous id: 32 lowercase Crockford
// Base32 characters.
const testRendezvousID = "0123456789abcdefghjkmnpqrstvwxyz"

// int64Ptr returns a pointer to v, for an event field that is a *int64.
func int64Ptr(v int64) *int64 { return &v }

// newTestConnLogSink returns a connection log sink writing JSON lines to buf.
func newTestConnLogSink(buf *bytes.Buffer) *connLogSink {
	return newConnLogSink(slog.New(slog.NewJSONHandler(buf, nil)))
}

// TestConnLogSinkEventLines checks that each engine event writes one line with
// its message, level and documented fields, and no other attribute, so the
// line carries nothing the event has no field for and leaves out every reason
// count that is zero.
func TestConnLogSinkEventLines(t *testing.T) {
	cases := []struct {
		name  string
		event relayserver.Event
		msg   string
		level string
		strs  map[string]string
		ints  map[string]int64
	}{
		{
			name: "relayed connection closed",
			event: relayserver.RelayedConnectionClosed{
				DialID:          "d1",
				DialerUser:      "alice",
				DialerKeyID:     "7k2m9x4q",
				TargetUser:      "bob",
				TargetKeyID:     "5r8n3p6z",
				RendezvousID:    testRendezvousID,
				DialerClient:    netip.MustParseAddr("192.0.2.7"),
				TargetClient:    netip.MustParseAddr("2001:db8::1"),
				DialerProtocol:  "websocket",
				TargetProtocol:  "websocket",
				BytesFromDialer: 12,
				BytesFromTarget: 34,
				Duration:        3 * time.Second,
				Throttled:       250 * time.Millisecond,
				CloseReason:     "peer_closed",
			},
			msg:   "relay: relayed connection closed",
			level: "INFO",
			strs: map[string]string{
				"dial_id": "d1", "dialer_user": "alice", "dialer_key_id": "7k2m9x4q",
				"target_user": "bob", "target_key_id": "5r8n3p6z", "rendezvous_id": testRendezvousID,
				"dialer_client": "192.0.2.7", "target_client": "2001:db8::1",
				"dialer_protocol": "websocket", "target_protocol": "websocket",
				"duration": "3s", "throttled": "250ms", "close_reason": "peer_closed",
			},
			ints: map[string]int64{"bytes_from_dialer": 12, "bytes_from_target": 34},
		},
		{
			name: "dial failed",
			event: relayserver.DialFailed{
				DialID:        "d2",
				DialerUser:    "alice",
				DialerKeyID:   "7k2m9x4q",
				TargetUser:    "bob",
				RendezvousID:  testRendezvousID,
				DialerClient:  netip.MustParseAddr("192.0.2.7"),
				Duration:      2 * time.Second,
				CloseReason:   "declined",
				DeclineReason: "busy",
			},
			msg:   "relay: dial failed",
			level: "INFO",
			strs: map[string]string{
				"dial_id": "d2", "dialer_user": "alice", "dialer_key_id": "7k2m9x4q",
				"target_user": "bob", "rendezvous_id": testRendezvousID,
				"dialer_client": "192.0.2.7", "duration": "2s", "close_reason": "declined",
				"decline_reason": "busy",
			},
			ints: map[string]int64{},
		},
		{
			name: "registration closed",
			event: relayserver.RegistrationClosed{
				RegistrationID: "r1",
				User:           "alice",
				KeyID:          "7k2m9x4q",
				RendezvousID:   testRendezvousID,
				Client:         netip.MustParseAddr("192.0.2.7"),
				Duration:       5 * time.Second,
				DialsNotified:  3,
				CloseReason:    "stream_closed",
			},
			msg:   "relay: registration closed",
			level: "INFO",
			strs: map[string]string{
				"registration_id": "r1", "user": "alice", "key_id": "7k2m9x4q",
				"rendezvous_id": testRendezvousID, "client": "192.0.2.7",
				"duration": "5s", "close_reason": "stream_closed",
			},
			ints: map[string]int64{"dials_notified": 3},
		},
		{
			name: "request refused with a limit",
			event: relayserver.RequestRefused{
				User:         "alice",
				KeyID:        "7k2m9x4q",
				Endpoint:     "registrations",
				Code:         "user_limit",
				Limit:        "registrations",
				RendezvousID: testRendezvousID,
				Client:       netip.MustParseAddr("192.0.2.7"),
			},
			msg:   "relay: request refused",
			level: "INFO",
			strs: map[string]string{
				"user": "alice", "key_id": "7k2m9x4q", "endpoint": "registrations",
				"code": "user_limit", "limit": "registrations",
				"rendezvous_id": testRendezvousID, "client": "192.0.2.7",
			},
			ints: map[string]int64{},
		},
		{
			name: "request refused with a cause",
			event: relayserver.RequestRefused{
				User:         "alice",
				KeyID:        "7k2m9x4q",
				Endpoint:     "accept",
				Code:         "target_unavailable",
				Cause:        "target_busy",
				RendezvousID: testRendezvousID,
				Client:       netip.MustParseAddr("192.0.2.7"),
			},
			msg:   "relay: request refused",
			level: "INFO",
			strs: map[string]string{
				"user": "alice", "key_id": "7k2m9x4q", "endpoint": "accept",
				"code": "target_unavailable", "cause": "target_busy",
				"rendezvous_id": testRendezvousID, "client": "192.0.2.7",
			},
			ints: map[string]int64{},
		},
		{
			name:  "request refusals suppressed",
			event: relayserver.RequestRefusalsSuppressed{User: "alice", Count: 12},
			msg:   "relay: request refusals suppressed",
			level: "INFO",
			strs:  map[string]string{"user": "alice"},
			ints:  map[string]int64{"count": 12},
		},
		{
			name: "unauthenticated IPv4 source",
			event: relayserver.UnauthenticatedSummary{
				Source:              netip.MustParseAddr("192.0.2.7"),
				Count:               4,
				Evicted:             1,
				Deadline:            2,
				RelayFull:           1,
				UntrustedForwarding: 3,
			},
			msg:   "relay: unauthenticated connections",
			level: "INFO",
			strs:  map[string]string{"source": "192.0.2.7"},
			ints: map[string]int64{
				"count": 4, "evicted": 1, "deadline": 2, "relay_full": 1,
				"untrusted_forwarding": 3,
			},
		},
		{
			name: "unauthenticated IPv6 source",
			event: relayserver.UnauthenticatedSummary{
				Source: netip.MustParseAddr("2001:db8::1"),
				Count:  2,
			},
			msg:   "relay: unauthenticated connections",
			level: "INFO",
			strs:  map[string]string{"source": "2001:db8::/64"},
			ints:  map[string]int64{"count": 2},
		},
		{
			name: "unauthenticated summed sources",
			event: relayserver.UnauthenticatedSummary{
				Sources:  7,
				Count:    40,
				Deadline: 40,
			},
			msg:   "relay: unauthenticated connections",
			level: "INFO",
			strs:  map[string]string{"source": "other"},
			ints:  map[string]int64{"sources": 7, "count": 40, "deadline": 40},
		},
		{
			name: "usage line",
			event: relayserver.UsageLine{
				User:                     "alice",
				BytesSent:                1000,
				BytesSentTotal:           5000,
				RelayedConnections:       2,
				RelayedConnectionsOpened: 1,
				Registrations:            3,
				Throttled:                1500 * time.Millisecond,
			},
			msg:   "relay: usage",
			level: "INFO",
			strs:  map[string]string{"user": "alice", "throttled": "1.5s"},
			ints: map[string]int64{
				"bytes_sent": 1000, "bytes_sent_total": 5000,
				"relayed_connections": 2, "relayed_connections_opened": 1,
				"registrations": 3,
			},
		},
		{
			name: "usage line with a quota",
			event: relayserver.UsageLine{
				User:      "alice",
				QuotaUsed: int64Ptr(4096),
			},
			msg:   "relay: usage",
			level: "INFO",
			strs:  map[string]string{"user": "alice", "throttled": "0s"},
			ints: map[string]int64{
				"bytes_sent": 0, "bytes_sent_total": 0,
				"relayed_connections": 0, "relayed_connections_opened": 0,
				"registrations": 0, "quota_used": 4096,
			},
		},
		{
			name: "relay usage line",
			event: relayserver.RelayUsageLine{
				BytesForwarded:           100,
				BytesForwardedTotal:      900,
				RelayedConnections:       4,
				RelayedConnectionsOpened: 2,
				ThrottledConnections:     1,
			},
			msg:   "relay: relay usage",
			level: "INFO",
			strs:  map[string]string{},
			ints: map[string]int64{
				"bytes_forwarded": 100, "bytes_forwarded_total": 900,
				"relayed_connections": 4, "relayed_connections_opened": 2,
				"throttled_connections": 1,
			},
		},
		{
			name: "quota used up",
			event: relayserver.QuotaUsedUp{
				User:     "alice",
				Quota:    1000000,
				ResetsAt: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC),
			},
			msg:   "relay: quota used up",
			level: "INFO",
			strs:  map[string]string{"user": "alice", "resets_at": "2026-12-01T00:00:00Z"},
			ints:  map[string]int64{"quota": 1000000},
		},
		{
			name:  "warning raised",
			event: relayserver.WarningRaised{Code: "connection_caps", Message: "the relay reduces its connection caps"},
			msg:   "relay: warning",
			level: "WARN",
			strs:  map[string]string{"code": "connection_caps", "message": "the relay reduces its connection caps"},
			ints:  map[string]int64{},
		},
		{
			name:  "warning cleared",
			event: relayserver.WarningCleared{Code: "connection_caps"},
			msg:   "relay: warning cleared",
			level: "INFO",
			strs:  map[string]string{"code": "connection_caps"},
			ints:  map[string]int64{},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			newTestConnLogSink(&buf).Event(tc.event)

			lines := connLogDecode(t, &buf)
			if len(lines) != 1 {
				t.Fatalf("wrote %d lines, want 1", len(lines))
			}
			line := lines[0]
			if got := connLogString(t, line, "msg"); got != tc.msg {
				t.Errorf("msg = %q, want %q", got, tc.msg)
			}
			if got := connLogString(t, line, "level"); got != tc.level {
				t.Errorf("level = %q, want %q", got, tc.level)
			}
			for key, want := range tc.strs {
				if got := connLogString(t, line, key); got != want {
					t.Errorf("%s = %q, want %q", key, got, want)
				}
			}
			for key, want := range tc.ints {
				if got := connLogInt(t, line, key); got != want {
					t.Errorf("%s = %d, want %d", key, got, want)
				}
			}

			// The line carries the JSON handler's time, level and msg and the
			// documented fields and nothing else, so no value the event has no
			// field for can appear and no zero reason count is written.
			want := map[string]bool{"time": true, "level": true, "msg": true}
			for key := range tc.strs {
				want[key] = true
			}
			for key := range tc.ints {
				want[key] = true
			}
			for key := range want {
				if _, ok := line[key]; !ok {
					t.Errorf("line has no %q attribute: %v", key, line)
				}
			}
			for key := range line {
				if !want[key] {
					t.Errorf("line has unexpected %q attribute %v", key, line[key])
				}
			}
		})
	}
}

// TestConnLogSinkDropsRefusedRendezvousID checks that a refusal of a malformed
// rendezvous id, which the engine reports with no rendezvous id, writes no
// rendezvous_id field: the line carries no value the relay refused.
func TestConnLogSinkDropsRefusedRendezvousID(t *testing.T) {
	var buf bytes.Buffer
	newTestConnLogSink(&buf).Event(relayserver.RequestRefused{
		User:     "alice",
		KeyID:    "7k2m9x4q",
		Endpoint: "registrations",
		Code:     "bad_rendezvous_id",
		Client:   netip.MustParseAddr("192.0.2.7"),
	})

	lines := connLogDecode(t, &buf)
	if len(lines) != 1 {
		t.Fatalf("wrote %d lines, want 1", len(lines))
	}
	connLogAbsent(t, lines[0], "rendezvous_id")
}

// TestConnLogSinkIgnoresUnknownEvent checks that an event the sink does not
// know writes no line.
func TestConnLogSinkIgnoresUnknownEvent(t *testing.T) {
	var buf bytes.Buffer
	sink := newTestConnLogSink(&buf)
	sink.Event(nil)
	sink.Event((*relayserver.RelayedConnectionClosed)(nil))
	if buf.Len() != 0 {
		t.Fatalf("wrote %q for an event the sink does not know, want nothing", buf.String())
	}
}

// TestConnLogSinkWritesNoSecret checks that a line carries only the fields of
// the event it is given: a value the event does not hold never appears, and a
// value a field holds appears in that field alone. A sink that serialized the
// whole event, added an attribute of its own or copied a key or hash from
// somewhere else fails.
func TestConnLogSinkWritesNoSecret(t *testing.T) {
	key := "prk_" + strings.Repeat("0", 52)
	hash := relayusers.HashKey(key)
	marker := "prt_" + strings.Repeat("1", 43)

	var buf bytes.Buffer
	newTestConnLogSink(&buf).Event(relayserver.RegistrationClosed{
		RegistrationID: "r1",
		User:           "alice",
		KeyID:          "7k2m9x4q",
		RendezvousID:   testRendezvousID,
		Client:         netip.MustParseAddr("192.0.2.7"),
		Duration:       time.Second,
		DialsNotified:  2,
		CloseReason:    marker,
	})

	lines := decodedLines(buf.Bytes())
	if len(lines) != 1 {
		t.Fatalf("lines = %d, want 1:\n%s", len(lines), buf.String())
	}
	if got, _ := lines[0]["close_reason"].(string); got != marker {
		t.Errorf("close_reason = %q, want the event's value %q", got, marker)
	}
	documented := map[string]bool{
		"time": true, "level": true, "msg": true, "registration_id": true,
		"user": true, "key_id": true, "rendezvous_id": true, "client": true,
		"duration": true, "dials_notified": true, "close_reason": true,
	}
	for attribute := range lines[0] {
		if !documented[attribute] {
			t.Errorf("the line carries attribute %q, which the event's documented fields do not name", attribute)
		}
	}

	out := buf.String()
	for _, value := range []string{key, hash} {
		if strings.Contains(out, value) {
			t.Errorf("the line holds %q, which the event does not carry: %s", value, out)
		}
	}
}

// TestConnLogCloseReasons checks the close reasons of the design's list.
func TestConnLogCloseReasons(t *testing.T) {
	cases := []struct {
		got  string
		want string
	}{
		{closePeerClosed, "peer_closed"},
		{closeIdleTimeout, "idle_timeout"},
		{closeHandshakeTimeout, "handshake_timeout"},
		{closeSuperseded, "superseded"},
		{closeKeyInvalid, "key_invalid"},
		{closeRelayStopping, "relay_stopping"},
		{closeProtocolError, "protocol_error"},
	}
	for _, tc := range cases {
		if tc.got != tc.want {
			t.Errorf("close reason constant %q, want %q", tc.got, tc.want)
		}
	}
}
