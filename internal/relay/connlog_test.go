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

	"github.com/wangzw/peers/internal/relay/relayusers"
	relayserver "github.com/wangzw/peers/pkg/relay"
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
