package relay

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/internal/relay/relayusers"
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
