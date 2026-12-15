package harness

import (
	"strings"
	"testing"
	"time"
)

// TestParseRelayStatus checks that every field of a version 2 status record
// decodes and that an unknown field is ignored.
func TestParseRelayStatus(t *testing.T) {
	data := `{
		"pid": 4321,
		"version": "v0.9.0",
		"available_version": "v0.9.1",
		"level": "user",
		"started_at": "2026-12-03T10:00:00Z",
		"updated_at": "2026-12-03T10:00:05Z",
		"listen": "10.0.0.1:17444",
		"address": "10.0.0.1:17444#0123456789abcdef",
		"tls": "self_signed",
		"self_signed_not_after": "2026-12-04T10:00:00Z",
		"protocol_versions": [2],
		"users": 2,
		"keys": 3,
		"users_digest": "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
		"users_watch": "failed: injected",
		"users_watch_failed_since": "2026-12-03T10:00:02Z",
		"users_checked_at": "2026-12-03T10:00:04Z",
		"users_error": "the users file on disk is not adopted",
		"config_error": "relay.listen is invalid",
		"pending_restart": ["relay.tls", "relay.max_connections"],
		"obsolete_keys": ["relay.cert_file"],
		"connections": 7,
		"unauthenticated": 8,
		"evictions": 9,
		"registrations": 4,
		"pending_dials": 10,
		"relayed_connections": 5,
		"max_relayed_connections": 2048,
		"throttled_connections": 6,
		"relay_throttled_connections": 1,
		"bytes_forwarded": 98765432100,
		"memory": {"available": 1073741824, "source": "cgroup", "required": 3145728, "share": 50, "per_relayed_connection": 1572864},
		"warnings": [
			{"code": "memory_caps", "message": "the required memory exceeds the share"},
			{"code": "users_watch_failed", "message": "the users file watch failed"}
		],
		"usage": [
			{"user": "alice", "registrations": 1, "relayed_connections": 2, "control_connections": 3, "bytes_sent": 123456789, "relayed_connections_opened": 37, "throttled_ms": 5120, "since": "2026-11-01T08:00:00Z", "quota": 10485760, "quota_used": 2345678, "quota_resets_at": "2027-01-01T00:00:00Z"}
		],
		"certificate_fingerprint": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
		"unknown_field": true
	}`
	status, err := ParseRelayStatus([]byte(data))
	if err != nil {
		t.Fatalf("ParseRelayStatus: %v", err)
	}
	if status.PID != 4321 || status.Version != "v0.9.0" || status.AvailableVersion != "v0.9.1" {
		t.Errorf("identity fields = %+v", status)
	}
	if status.Level != "user" || status.Listen != "10.0.0.1:17444" {
		t.Errorf("level/listen = %q/%q", status.Level, status.Listen)
	}
	if status.Address != "10.0.0.1:17444#0123456789abcdef" {
		t.Errorf("address = %q", status.Address)
	}
	if status.TLS != "self_signed" {
		t.Errorf("tls = %q", status.TLS)
	}
	wantStarted := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	wantUpdated := time.Date(2026, 12, 3, 10, 0, 5, 0, time.UTC)
	wantNotAfter := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
	if !status.StartedAt.Equal(wantStarted) || !status.UpdatedAt.Equal(wantUpdated) || !status.SelfSignedNotAfter.Equal(wantNotAfter) {
		t.Errorf("times = %v/%v/%v", status.StartedAt, status.UpdatedAt, status.SelfSignedNotAfter)
	}
	if len(status.ProtocolVersions) != 1 || status.ProtocolVersions[0] != 2 {
		t.Errorf("protocol_versions = %v", status.ProtocolVersions)
	}
	if status.Users != 2 || status.Keys != 3 || status.Registrations != 4 || status.RelayedConnections != 5 || status.ThrottledConnections != 6 {
		t.Errorf("counters = %d/%d/%d/%d/%d", status.Users, status.Keys, status.Registrations, status.RelayedConnections, status.ThrottledConnections)
	}
	if status.Connections != 7 || status.Unauthenticated != 8 || status.Evictions != 9 || status.PendingDials != 10 {
		t.Errorf("connection counters = %d/%d/%d/%d", status.Connections, status.Unauthenticated, status.Evictions, status.PendingDials)
	}
	if status.MaxRelayedConnections != 2048 || status.RelayThrottledConnections != 1 || status.BytesForwarded != 98765432100 {
		t.Errorf("relayed counters = %d/%d/%d", status.MaxRelayedConnections, status.RelayThrottledConnections, status.BytesForwarded)
	}
	if status.UsersDigest != "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef" {
		t.Errorf("users_digest = %q", status.UsersDigest)
	}
	if status.UsersWatch != "failed: injected" {
		t.Errorf("users_watch = %q, want failed: injected", status.UsersWatch)
	}
	if want := time.Date(2026, 12, 3, 10, 0, 2, 0, time.UTC); !status.UsersWatchFailedSince.Equal(want) {
		t.Errorf("users_watch_failed_since = %v, want %v", status.UsersWatchFailedSince, want)
	}
	if want := time.Date(2026, 12, 3, 10, 0, 4, 0, time.UTC); !status.UsersCheckedAt.Equal(want) {
		t.Errorf("users_checked_at = %v, want %v", status.UsersCheckedAt, want)
	}
	if status.UsersError != "the users file on disk is not adopted" || status.ConfigError != "relay.listen is invalid" {
		t.Errorf("errors = %q/%q", status.UsersError, status.ConfigError)
	}
	if len(status.PendingRestart) != 2 || status.PendingRestart[0] != "relay.tls" || status.PendingRestart[1] != "relay.max_connections" {
		t.Errorf("pending_restart = %v", status.PendingRestart)
	}
	if len(status.ObsoleteKeys) != 1 || status.ObsoleteKeys[0] != "relay.cert_file" {
		t.Errorf("obsolete_keys = %v", status.ObsoleteKeys)
	}
	wantMemory := RelayMemory{Available: 1073741824, Source: "cgroup", Required: 3145728, Share: 50, PerRelayedConnection: 1572864}
	if status.Memory != wantMemory {
		t.Errorf("memory = %+v, want %+v", status.Memory, wantMemory)
	}
	if len(status.Warnings) != 2 {
		t.Fatalf("warnings = %v; want 2", status.Warnings)
	}
	if status.Warnings[0] != (RelayWarning{Code: "memory_caps", Message: "the required memory exceeds the share"}) {
		t.Errorf("warnings[0] = %+v", status.Warnings[0])
	}
	if status.Warnings[1] != (RelayWarning{Code: "users_watch_failed", Message: "the users file watch failed"}) {
		t.Errorf("warnings[1] = %+v", status.Warnings[1])
	}
	if len(status.Usage) != 1 {
		t.Fatalf("usage = %v; want 1", status.Usage)
	}
	wantUsage := RelayUsageRecord{
		User:                     "alice",
		Registrations:            1,
		RelayedConnections:       2,
		ControlConnections:       3,
		BytesSent:                123456789,
		RelayedConnectionsOpened: 37,
		ThrottledMS:              5120,
		Since:                    time.Date(2026, 11, 1, 8, 0, 0, 0, time.UTC),
		Quota:                    10485760,
		QuotaUsed:                2345678,
		QuotaResetsAt:            time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC),
	}
	if status.Usage[0] != wantUsage {
		t.Errorf("usage = %+v, want %+v", status.Usage[0], wantUsage)
	}
}

// TestParseRelayStatusHolding checks that a holding record, which carries only
// the shared fields, parses, and that its address_not_set warning names each
// key that fails validation.
func TestParseRelayStatusHolding(t *testing.T) {
	data := `{"pid":1,"version":"v0.9.0","level":"user","updated_at":"2026-12-03T10:00:00Z","protocol_versions":[2],"warnings":[{"code":"address_not_set","message":"relay.address is not set; set it in relay.yaml"}]}`
	status, err := ParseRelayStatus([]byte(data))
	if err != nil {
		t.Fatalf("ParseRelayStatus: %v", err)
	}
	if status.Listen != "" || status.Address != "" {
		t.Errorf("holding record has listen %q address %q; want both empty", status.Listen, status.Address)
	}
	if len(status.Warnings) != 1 || status.Warnings[0].Code != "address_not_set" {
		t.Fatalf("warnings = %v", status.Warnings)
	}

	unnamed := `{"pid":1,"version":"v0.9.0","level":"user","updated_at":"2026-12-03T10:00:00Z","protocol_versions":[2],"warnings":[{"code":"address_not_set","message":"relay.address is not set and relay.max_connections is below 512"}]}`
	status, err = ParseRelayStatus([]byte(unnamed))
	if err != nil {
		t.Fatalf("ParseRelayStatus: %v", err)
	}
	if len(status.Warnings) != 1 || !strings.Contains(status.Warnings[0].Message, "relay.max_connections") {
		t.Errorf("warnings = %v; want the message to name relay.max_connections", status.Warnings)
	}
}

// TestParseRelayStatusErrors checks that a missing or mistyped required field
// is an error naming that field, that a mistyped optional field is named, and
// that a non-object is refused.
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
		"pid":               `{"pid":"1","version":"v","level":"user","updated_at":"2026-12-03T10:00:00Z"}`,
		"version":           `{"pid":1,"version":2,"level":"user","updated_at":"2026-12-03T10:00:00Z"}`,
		"level":             `{"pid":1,"version":"v","level":true,"updated_at":"2026-12-03T10:00:00Z"}`,
		"updated_at":        `{"pid":1,"version":"v","level":"user","updated_at":"yesterday"}`,
		"protocol_versions": `{"pid":1,"version":"v","level":"user","updated_at":"2026-12-03T10:00:00Z","protocol_versions":"2"}`,
		"memory":            `{"pid":1,"version":"v","level":"user","updated_at":"2026-12-03T10:00:00Z","memory":5}`,
		"warnings":          `{"pid":1,"version":"v","level":"user","updated_at":"2026-12-03T10:00:00Z","warnings":{"code":"x"}}`,
		"usage":             `{"pid":1,"version":"v","level":"user","updated_at":"2026-12-03T10:00:00Z","usage":"none"}`,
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

// TestParseRelayConnLog checks that each version 2 message yields a record of
// its kind with its fields, in order, that both duration forms decode, and
// that a line of another event is skipped.
func TestParseRelayConnLog(t *testing.T) {
	data := strings.Join([]string{
		"starting relay",
		`{"time":"2026-12-03T09:59:59Z","level":"INFO","event":"broker_started"}`,
		`[1,2,3]`,
		`{"time":"2026-12-03T10:00:00.123456789Z","level":"INFO","event":"relay: relayed connection closed","dial_id":"dial-1","dialer_user":"alice","dialer_key_id":"abcd1234","target_user":"bob","target_key_id":"efgh5678","rendezvous_id":"0123456789abcdef0123456789abcdef","dialer_client":"10.0.0.2","target_client":"10.0.0.3","dialer_protocol":"websocket","target_protocol":"websocket","bytes_from_dialer":100,"bytes_from_target":200,"duration":1500000000,"throttled":"250ms","close_reason":"peer_closed","other":"kept"}`,
		`{"time":"2026-12-03T10:00:01Z","level":"INFO","event":"relay: dial failed","dial_id":"dial-2","dialer_user":"carol","dialer_key_id":"ijkl9012","target_user":"dave","rendezvous_id":"fedcba9876543210fedcba9876543210","dialer_client":"10.0.0.4","duration":"2s","close_reason":"no_answer"}`,
		`{"time":"2026-12-03T10:00:02Z","level":"INFO","event":"relay: registration closed","registration_id":"reg-1","user":"erin","key_id":"mnop3456","rendezvous_id":"01234567890123456789012345678901","client":"10.0.0.5","duration":"3s","dials_notified":2,"close_reason":"stream_closed"}`,
		`{"time":"2026-12-03T10:00:03Z","level":"INFO","event":"relay: request refused","user":"frank","key_id":"qrst7890","endpoint":"dials","code":"key_revoked","limit":"registrations","rendezvous_id":"0123456789abcdef0123456789abcdef","client":"10.0.0.6"}`,
		`{"time":"2026-12-03T10:00:04Z","level":"INFO","event":"relay: request refused","user":"frank","key_id":"qrst7890","endpoint":"dials","code":"target_unavailable","cause":"target_busy","rendezvous_id":"0123456789abcdef0123456789abcdef","client":"10.0.0.6"}`,
		`{"time":"2026-12-03T10:00:05Z","level":"INFO","event":"relay: request refusals suppressed","user":"frank","count":7}`,
		`{"time":"2026-12-03T10:00:06Z","level":"INFO","event":"relay: usage","user":"alice","bytes_sent":1000,"bytes_sent_total":9000,"relayed_connections":2,"relayed_connections_opened":3,"registrations":1,"throttled":"1.5s","quota_used":42}`,
		`{"time":"2026-12-03T10:00:07Z","level":"INFO","event":"relay: relay usage","bytes_forwarded":100,"bytes_forwarded_total":5000,"relayed_connections":2,"relayed_connections_opened":3,"throttled_connections":1}`,
		`{"time":"2026-12-03T10:00:08Z","level":"INFO","event":"relay: unauthenticated connections","source":"10.0.0.7","count":4,"evicted":1,"peer_closed":2,"key_unknown":1,"untrusted_forwarding":3}`,
		`{"time":"2026-12-03T10:00:09Z","level":"INFO","event":"relay: unauthenticated connections","source":"other","count":9,"sources":12}`,
		`{"time":"2026-12-03T10:00:10Z","level":"INFO","event":"relay: connection closed","kind":"relayed","close_reason":"peer_closed"}`,
		"",
	}, "\n")

	records, unauth, err := ParseRelayConnLog([]byte(data))
	if err != nil {
		t.Fatalf("ParseRelayConnLog: %v", err)
	}
	if len(records) != 8 {
		t.Fatalf("records = %d; want 8: %+v", len(records), records)
	}

	relayed := records[0]
	if relayed.Kind != "relayed" || relayed.User != "alice" || relayed.KeyID != "abcd1234" ||
		relayed.PeerUser != "bob" || relayed.PeerKeyID != "efgh5678" ||
		relayed.RendezvousID != "0123456789abcdef0123456789abcdef" ||
		relayed.Source != "10.0.0.2" || relayed.TargetSource != "10.0.0.3" ||
		relayed.DialID != "dial-1" || relayed.CloseReason != "peer_closed" {
		t.Errorf("relayed record text fields = %+v", relayed)
	}
	wantTime := time.Date(2026, 12, 3, 10, 0, 0, 123456789, time.UTC)
	if !relayed.Time.Equal(wantTime) {
		t.Errorf("relayed time = %v; want %v", relayed.Time, wantTime)
	}
	if relayed.BytesUp != 100 || relayed.BytesDown != 200 {
		t.Errorf("relayed bytes = %d/%d", relayed.BytesUp, relayed.BytesDown)
	}
	if relayed.Duration != 1500*time.Millisecond || relayed.Throttled != 250*time.Millisecond {
		t.Errorf("relayed durations = %v/%v", relayed.Duration, relayed.Throttled)
	}
	if relayed.Fields["other"] != "kept" {
		t.Errorf("Fields does not hold the whole record: %v", relayed.Fields)
	}

	dialFailed := records[1]
	if dialFailed.Kind != "dial_failed" || dialFailed.DialID != "dial-2" || dialFailed.User != "carol" ||
		dialFailed.KeyID != "ijkl9012" || dialFailed.PeerUser != "dave" || dialFailed.Source != "10.0.0.4" ||
		dialFailed.RendezvousID != "fedcba9876543210fedcba9876543210" || dialFailed.CloseReason != "no_answer" {
		t.Errorf("dial_failed record = %+v", dialFailed)
	}
	if dialFailed.Duration != 2*time.Second {
		t.Errorf("dial_failed duration = %v", dialFailed.Duration)
	}

	registration := records[2]
	if registration.Kind != "registration" || registration.User != "erin" || registration.KeyID != "mnop3456" ||
		registration.Source != "10.0.0.5" || registration.RendezvousID != "01234567890123456789012345678901" ||
		registration.CloseReason != "stream_closed" {
		t.Errorf("registration record = %+v", registration)
	}
	if registration.Duration != 3*time.Second {
		t.Errorf("registration duration = %v", registration.Duration)
	}
	if got := registration.Fields["dials_notified"]; got != float64(2) {
		t.Errorf("registration dials_notified = %v", got)
	}

	refused := records[3]
	if refused.Kind != "refused" || refused.User != "frank" || refused.KeyID != "qrst7890" ||
		refused.Endpoint != "dials" || refused.Code != "key_revoked" || refused.Limit != "registrations" ||
		refused.Source != "10.0.0.6" || refused.RendezvousID != "0123456789abcdef0123456789abcdef" {
		t.Errorf("refused record = %+v", refused)
	}
	if refused.Cause != "" {
		t.Errorf("refused record cause = %q; want empty", refused.Cause)
	}

	refusedCause := records[4]
	if refusedCause.Kind != "refused" || refusedCause.Code != "target_unavailable" ||
		refusedCause.Cause != "target_busy" || refusedCause.Limit != "" {
		t.Errorf("refused-with-cause record = %+v", refusedCause)
	}

	suppressed := records[5]
	if suppressed.Kind != "refusals_suppressed" || suppressed.User != "frank" || suppressed.Count != 7 {
		t.Errorf("refusals_suppressed record = %+v", suppressed)
	}

	usage := records[6]
	if usage.Kind != "usage" || usage.User != "alice" || usage.Throttled != 1500*time.Millisecond {
		t.Errorf("usage record = %+v", usage)
	}
	if got := usage.Fields["bytes_sent"]; got != float64(1000) {
		t.Errorf("usage bytes_sent = %v", got)
	}

	relayUsage := records[7]
	if relayUsage.Kind != "relay_usage" {
		t.Errorf("relay_usage record = %+v", relayUsage)
	}
	if got := relayUsage.Fields["bytes_forwarded"]; got != float64(100) {
		t.Errorf("relay usage bytes_forwarded = %v", got)
	}

	if len(unauth) != 2 {
		t.Fatalf("unauthenticated records = %d; want 2", len(unauth))
	}
	first := unauth[0]
	if first.Source != "10.0.0.7" || first.Count != 4 || first.UntrustedForwarding != 3 {
		t.Errorf("unauthenticated record = %+v", first)
	}
	wantReasons := map[string]int{"evicted": 1, "peer_closed": 2, "key_unknown": 1}
	if len(first.Reasons) != len(wantReasons) {
		t.Errorf("reasons = %v; want %v", first.Reasons, wantReasons)
	}
	for reason, want := range wantReasons {
		if first.Reasons[reason] != want {
			t.Errorf("reason %s = %d; want %d", reason, first.Reasons[reason], want)
		}
	}
	wantUnauthTime := time.Date(2026, 12, 3, 10, 0, 8, 0, time.UTC)
	if !first.Time.Equal(wantUnauthTime) {
		t.Errorf("unauthenticated record time = %v; want %v", first.Time, wantUnauthTime)
	}
	second := unauth[1]
	if second.Source != "other" || second.Count != 9 || second.Sources != 12 {
		t.Errorf("summed unauthenticated record = %+v", second)
	}
}

// TestParseRelayConnLogErrors checks that a matching line with a mistyped
// field is an error naming the line and the field.
func TestParseRelayConnLogErrors(t *testing.T) {
	cases := []struct {
		name  string
		log   string
		line  string
		field string
	}{
		{
			name:  "mistyped relayed bytes",
			log:   `{"event":"relay: relayed connection closed","dialer_user":"alice","bytes_from_dialer":"12"}`,
			line:  "line 1",
			field: `"bytes_from_dialer"`,
		},
		{
			name:  "mistyped duration on the second line",
			log:   "plain text\n" + `{"event":"relay: registration closed","user":"erin","duration":"soon"}`,
			line:  "line 2",
			field: `"duration"`,
		},
		{
			name:  "mistyped unauth count",
			log:   "plain text\n" + `{"event":"relay: unauthenticated connections","source":"10.0.0.7","count":"many"}`,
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
