package harness

import (
	"strings"
	"testing"
	"time"
)

// TestParseRelayStatus checks that every field of a status record decodes and
// that an unknown field is ignored.
func TestParseRelayStatus(t *testing.T) {
	data := `{
		"pid": 4321,
		"version": "v0.8.0",
		"available_version": "v0.9.0",
		"level": "user",
		"started_at": "2026-12-03T10:00:00Z",
		"updated_at": "2026-12-03T10:00:05Z",
		"listen": "10.0.0.1:17444",
		"certificate_fingerprint": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
		"certificate_not_after": "2026-12-04T10:00:00Z",
		"users": 2,
		"keys": 3,
		"users_watch": "failed: injected",
		"users_watch_failed_since": "2026-12-03T10:00:02Z",
		"registrations": 4,
		"relayed_connections": 5,
		"throttled_connections": 6,
		"unknown_field": true
	}`
	status, err := ParseRelayStatus([]byte(data))
	if err != nil {
		t.Fatalf("ParseRelayStatus: %v", err)
	}
	if status.PID != 4321 || status.Version != "v0.8.0" || status.AvailableVersion != "v0.9.0" {
		t.Errorf("identity fields = %+v", status)
	}
	if status.Level != "user" || status.Listen != "10.0.0.1:17444" {
		t.Errorf("level/listen = %q/%q", status.Level, status.Listen)
	}
	wantStarted := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	wantUpdated := time.Date(2026, 12, 3, 10, 0, 5, 0, time.UTC)
	wantNotAfter := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
	if !status.StartedAt.Equal(wantStarted) || !status.UpdatedAt.Equal(wantUpdated) || !status.CertificateNotAfter.Equal(wantNotAfter) {
		t.Errorf("times = %v/%v/%v", status.StartedAt, status.UpdatedAt, status.CertificateNotAfter)
	}
	if status.CertificateFingerprint != "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef" {
		t.Errorf("fingerprint = %q", status.CertificateFingerprint)
	}
	if status.Users != 2 || status.Keys != 3 || status.Registrations != 4 || status.RelayedConnections != 5 || status.ThrottledConnections != 6 {
		t.Errorf("counters = %d/%d/%d/%d/%d", status.Users, status.Keys, status.Registrations, status.RelayedConnections, status.ThrottledConnections)
	}
	if status.UsersWatch != "failed: injected" {
		t.Errorf("users_watch = %q, want failed: injected", status.UsersWatch)
	}
	if want := time.Date(2026, 12, 3, 10, 0, 2, 0, time.UTC); !status.UsersWatchFailedSince.Equal(want) {
		t.Errorf("users_watch_failed_since = %v, want %v", status.UsersWatchFailedSince, want)
	}
}

// TestParseRelayStatusErrors checks that a missing or mistyped required field
// is an error naming that field, and that a non-object is refused.
func TestParseRelayStatusErrors(t *testing.T) {
	required := []string{"pid", "version", "level", "updated_at"}
	complete := `{"pid":1,"version":"v","level":"user","updated_at":"2026-12-03T10:00:00Z"}`
	for _, name := range required {
		var kept []string
		for _, field := range strings.Split(strings.Trim(complete, "{}"), ",") {
			if !strings.HasPrefix(field, `"`+name+`"`) {
				kept = append(kept, field)
			}
		}
		_, err := ParseRelayStatus([]byte("{" + strings.Join(kept, ",") + "}"))
		if err == nil || !strings.Contains(err.Error(), `"`+name+`"`) {
			t.Errorf("missing %s: err = %v", name, err)
		}
	}

	mistyped := map[string]string{
		"pid":        `{"pid":"1","version":"v","level":"user","updated_at":"2026-12-03T10:00:00Z"}`,
		"version":    `{"pid":1,"version":2,"level":"user","updated_at":"2026-12-03T10:00:00Z"}`,
		"level":      `{"pid":1,"version":"v","level":true,"updated_at":"2026-12-03T10:00:00Z"}`,
		"updated_at": `{"pid":1,"version":"v","level":"user","updated_at":"yesterday"}`,
	}
	for name, data := range mistyped {
		_, err := ParseRelayStatus([]byte(data))
		if err == nil || !strings.Contains(err.Error(), `"`+name+`"`) {
			t.Errorf("mistyped %s: err = %v", name, err)
		}
	}

	for _, data := range []string{`[1,2]`, `"record"`, `null`} {
		if _, err := ParseRelayStatus([]byte(data)); err == nil {
			t.Errorf("ParseRelayStatus(%s) succeeded; want an error", data)
		}
	}
}

// TestParseRelayConnLog checks that a mixed log yields the matching records in
// order with every table field, both duration forms, and the whole object.
func TestParseRelayConnLog(t *testing.T) {
	data := strings.Join([]string{
		"starting relay",
		`{"time":"2026-12-03T09:59:59Z","level":"INFO","event":"broker_started"}`,
		`[1,2,3]`,
		`{"time":"2026-12-03T10:00:00.123456789Z","level":"INFO","event":"relay: connection closed","kind":"relayed","user":"alice","key_id":"abcd1234","peer_user":"bob","peer_key_id":"efgh5678","rendezvous_id":"0123456789abcdef0123456789abcdef","source":"10.0.0.2:54321","bytes_up":100,"bytes_down":200,"duration":1500000000,"throttled":"250ms","close_reason":"peer_closed","other":"kept"}`,
		"",
		`{"time":"2026-12-03T10:00:01Z","level":"INFO","event":"relay: unauthenticated connections","source":"10.0.0.3:1111","count":4}`,
		`{"time":"2026-12-03T10:00:02Z","level":"INFO","event":"relay: connection closed","kind":"registration","user":"carol","key_id":"ijkl9012","rendezvous_id":"fedcba9876543210fedcba9876543210","source":"10.0.0.4:2222","bytes_up":7,"bytes_down":8,"duration":"2s","throttled":0,"close_reason":"peer_closed"}`,
	}, "\n")

	records, unauth, err := ParseRelayConnLog([]byte(data))
	if err != nil {
		t.Fatalf("ParseRelayConnLog: %v", err)
	}
	if len(records) != 2 {
		t.Fatalf("records = %d; want 2", len(records))
	}
	first := records[0]
	if first.Kind != "relayed" || first.User != "alice" || first.KeyID != "abcd1234" ||
		first.PeerUser != "bob" || first.PeerKeyID != "efgh5678" ||
		first.RendezvousID != "0123456789abcdef0123456789abcdef" ||
		first.Source != "10.0.0.2:54321" || first.CloseReason != "peer_closed" {
		t.Errorf("first record text fields = %+v", first)
	}
	wantTime := time.Date(2026, 12, 3, 10, 0, 0, 123456789, time.UTC)
	if !first.Time.Equal(wantTime) {
		t.Errorf("first time = %v; want %v", first.Time, wantTime)
	}
	if first.BytesUp != 100 || first.BytesDown != 200 {
		t.Errorf("first bytes = %d/%d", first.BytesUp, first.BytesDown)
	}
	if first.Duration != 1500*time.Millisecond || first.Throttled != 250*time.Millisecond {
		t.Errorf("first durations = %v/%v", first.Duration, first.Throttled)
	}
	if first.Fields["other"] != "kept" {
		t.Errorf("Fields does not hold the whole record: %v", first.Fields)
	}
	second := records[1]
	if second.Duration != 2*time.Second || second.Throttled != 0 {
		t.Errorf("second durations = %v/%v", second.Duration, second.Throttled)
	}
	if len(unauth) != 1 {
		t.Fatalf("unauthenticated records = %d; want 1", len(unauth))
	}
	if unauth[0].Source != "10.0.0.3:1111" || unauth[0].Count != 4 {
		t.Errorf("unauthenticated record = %+v", unauth[0])
	}
	wantUnauthTime := time.Date(2026, 12, 3, 10, 0, 1, 0, time.UTC)
	if !unauth[0].Time.Equal(wantUnauthTime) {
		t.Errorf("unauthenticated record time = %v; want %v", unauth[0].Time, wantUnauthTime)
	}
}

// TestParseRelayConnLogErrors checks that a matching line missing kind or
// close_reason, or carrying a mistyped field, is an error naming the line and
// the field.
func TestParseRelayConnLogErrors(t *testing.T) {
	cases := []struct {
		name  string
		log   string
		line  string
		field string
	}{
		{
			name:  "missing kind",
			log:   `{"event":"relay: connection closed","close_reason":"peer_closed"}`,
			line:  "line 1",
			field: `"kind"`,
		},
		{
			name:  "missing close_reason",
			log:   `{"event":"relay: connection closed","kind":"relayed"}`,
			line:  "line 1",
			field: `"close_reason"`,
		},
		{
			name:  "mistyped bytes_up",
			log:   `{"event":"relay: connection closed","kind":"relayed","close_reason":"peer_closed","bytes_up":"12"}`,
			line:  "line 1",
			field: `"bytes_up"`,
		},
		{
			name:  "mistyped duration on the second line",
			log:   "plain text\n" + `{"event":"relay: connection closed","kind":"relayed","close_reason":"peer_closed","duration":"soon"}`,
			line:  "line 2",
			field: `"duration"`,
		},
		{
			name:  "mistyped unauth count",
			log:   "plain text\n" + `{"event":"relay: unauthenticated connections","source":"10.0.0.3:1111","count":"many"}`,
			line:  "line 2",
			field: `"count"`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := ParseRelayConnLog([]byte(tc.log))
			if err == nil {
				t.Fatalf("ParseRelayConnLog succeeded; want an error")
			}
			if !strings.Contains(err.Error(), tc.line) || !strings.Contains(err.Error(), tc.field) {
				t.Errorf("err = %v; want it to name %s and %s", err, tc.line, tc.field)
			}
		})
	}
}
