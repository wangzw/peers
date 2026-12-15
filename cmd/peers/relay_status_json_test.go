package main

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/service"
	"github.com/wangzw/peers/internal/testkit/refpage"
)

// runRelayStatusJSON runs the relay status --json over view at euid and
// returns its standard output, standard error and exit code.
func runRelayStatusJSON(t *testing.T, euid int, view service.RelayView) (string, string, int) {
	t.Helper()
	setServiceSeams(t,
		func(level service.Level) (service.Options, error) { return service.Options{Level: level}, nil },
		nil, nil)
	setDescribeRelaySeam(t, func(service.Options) (service.RelayView, error) { return view, nil })
	a, stdout, stderr, stub := newDispatchApp("dev")
	stub.euid = func() int { return euid }
	code := a.runRelay(context.Background(), []string{"status", "--json"})
	return stdout.String(), stderr.String(), code
}

// TestRelayStatusJSONDocuments checks the one-line document and the exit code
// each relay condition writes.
func TestRelayStatusJSONDocuments(t *testing.T) {
	running := relayStatusRecord()

	stale := relayStatusRecord()
	stale.AvailableVersion = "0.9.0"

	holding := relayStatusRecord()
	holding.Listen = ""
	holding.Address = ""
	holding.AvailableVersion = "0.9.0"
	holding.Warnings = []service.RelayWarning{
		{Code: "address_not_set", Message: "relay.address is not set; the relay runs and serves nothing"},
	}

	const unreadable = "the status record cannot be read: owned by another account"

	cases := []struct {
		name     string
		view     service.RelayView
		wantCode int
		want     string
	}{
		{
			name:     "running",
			view:     service.RelayView{Condition: service.RelayRunning, PID: 4242, Record: running},
			wantCode: exitOK,
			want: `{"format":1,"service":"relay","level":"user","state":"running","pid":4242,"stale":false,"record":{` +
				`"pid":4242,"version":"0.8.0","started_at":"2026-12-03T10:00:00Z","updated_at":"2026-12-03T10:05:00Z",` +
				`"listen":":17444","address":"relay.example.com:17444","tls":"self_signed",` +
				`"self_signed_not_after":"2027-03-03T00:00:00Z","obsolete_keys":[],"config_error":"","users_error":"",` +
				`"users":2,"keys":3,"connections":5,` +
				`"unauthenticated":1,"evictions":0,"registrations":4,"pending_dials":0,"relayed_connections":1,` +
				`"max_relayed_connections":512,"throttled_connections":0,"relay_throttled_connections":0,` +
				`"bytes_forwarded":1258291,"memory":{"per_relayed_connection":245760},"usage":[` +
				`{"user":"alice","registrations":1,"relayed_connections":2,"control_connections":3,"bytes_sent":2048,` +
				`"relayed_connections_opened":0,"throttled_ms":0},` +
				`{"user":"bob","registrations":0,"relayed_connections":0,"control_connections":0,"bytes_sent":0,` +
				`"relayed_connections_opened":0,"throttled_ms":0}],"warnings":[]}}` + "\n",
		},
		{
			name:     "running and stale with an available version",
			view:     service.RelayView{Condition: service.RelayRunning, PID: 4242, Record: stale, Stale: true},
			wantCode: exitOK,
			want: `{"format":1,"service":"relay","level":"user","state":"running","pid":4242,"stale":true,"record":{` +
				`"pid":4242,"version":"0.8.0","available_version":"0.9.0","started_at":"2026-12-03T10:00:00Z",` +
				`"updated_at":"2026-12-03T10:05:00Z","listen":":17444","address":"relay.example.com:17444",` +
				`"tls":"self_signed","self_signed_not_after":"2027-03-03T00:00:00Z",` +
				`"obsolete_keys":[],"config_error":"","users_error":"","users":2,"keys":3,"connections":5,` +
				`"unauthenticated":1,"evictions":0,"registrations":4,"pending_dials":0,"relayed_connections":1,` +
				`"max_relayed_connections":512,"throttled_connections":0,"relay_throttled_connections":0,` +
				`"bytes_forwarded":1258291,"memory":{"per_relayed_connection":245760},"usage":[` +
				`{"user":"alice","registrations":1,"relayed_connections":2,"control_connections":3,"bytes_sent":2048,` +
				`"relayed_connections_opened":0,"throttled_ms":0},` +
				`{"user":"bob","registrations":0,"relayed_connections":0,"control_connections":0,"bytes_sent":0,` +
				`"relayed_connections_opened":0,"throttled_ms":0}],"warnings":[]}}` + "\n",
		},
		{
			name:     "holding",
			view:     service.RelayView{Condition: service.RelayHolding, PID: 4242, Record: holding},
			wantCode: exitFailure,
			want: `{"format":1,"service":"relay","level":"user","state":"holding","pid":4242,"stale":false,"record":{` +
				`"pid":4242,"version":"0.8.0","available_version":"0.9.0","started_at":"2026-12-03T10:00:00Z",` +
				`"updated_at":"2026-12-03T10:05:00Z","obsolete_keys":[],"config_error":"","users_error":"",` +
				`"warnings":[{"code":"address_not_set",` +
				`"message":"relay.address is not set; the relay runs and serves nothing"}]}}` + "\n",
		},
		{
			name:     "record unreadable",
			view:     service.RelayView{Condition: service.RelayRecordUnreadable, PID: 4242, ReadError: errors.New(unreadable)},
			wantCode: exitFailure,
			want:     `{"format":1,"service":"relay","level":"user","state":"record_unreadable","pid":4242,"detail":"` + unreadable + `"}` + "\n",
		},
		{
			name:     "starting",
			view:     service.RelayView{Condition: service.RelayStarting, PID: 4242},
			wantCode: exitOK,
			want:     `{"format":1,"service":"relay","level":"user","state":"starting","pid":4242}` + "\n",
		},
		{
			name:     "not running",
			view:     service.RelayView{Condition: service.RelayNotRunning},
			wantCode: exitFailure,
			want:     `{"format":1,"service":"relay","level":"user","state":"not_running"}` + "\n",
		},
		{
			name:     "not installed",
			view:     service.RelayView{Condition: service.RelayNotInstalled},
			wantCode: exitFailure,
			want:     `{"format":1,"service":"relay","level":"user","state":"not_installed"}` + "\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stdout, stderr, code := runRelayStatusJSON(t, 1000, tc.view)
			if code != tc.wantCode {
				t.Fatalf("run(peers-relay status --json) = %d, want %d (stderr %q)", code, tc.wantCode, stderr)
			}
			if stderr != "" {
				t.Fatalf("stderr = %q, want empty", stderr)
			}
			if stdout != tc.want {
				t.Fatalf("stdout = %q, want %q", stdout, tc.want)
			}
		})
	}
}

// TestRelayStatusJSONUsageQuota checks that usage records of a user with a
// quota carry quota, quota_used and quota_resets_at, and a user without one
// carries none of them.
func TestRelayStatusJSONUsageQuota(t *testing.T) {
	record := relayStatusRecord()
	record.Usage = []service.RelayUserUsage{
		{
			User:               "alice",
			Registrations:      1,
			RelayedConnections: 2,
			BytesSent:          2048,
			Quota:              10485760,
			QuotaUsed:          2048,
			QuotaResetsAt:      time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC),
		},
		{User: "bob"},
	}
	stdout, stderr, code := runRelayStatusJSON(t, 1000,
		service.RelayView{Condition: service.RelayRunning, PID: 4242, Record: record})
	if code != exitOK || stderr != "" {
		t.Fatalf("run = %d (stderr %q), want 0 with empty stderr", code, stderr)
	}
	var doc struct {
		Record struct {
			Usage []map[string]json.RawMessage `json:"usage"`
		} `json:"record"`
	}
	if err := json.Unmarshal([]byte(stdout), &doc); err != nil {
		t.Fatalf("decode %q: %v", stdout, err)
	}
	if len(doc.Record.Usage) != 2 {
		t.Fatalf("usage holds %d records, want 2", len(doc.Record.Usage))
	}
	alice := doc.Record.Usage[0]
	for key, want := range map[string]int64{"quota": 10485760, "quota_used": 2048} {
		raw, ok := alice[key]
		if !ok {
			t.Fatalf("alice's JSON usage record has no %q member", key)
		}
		var got int64
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatalf("%s is not an integer: %v", key, err)
		}
		if got != want {
			t.Errorf("%s = %d, want %d", key, got, want)
		}
	}
	var resets string
	if err := json.Unmarshal(alice["quota_resets_at"], &resets); err != nil {
		t.Fatalf("quota_resets_at is not a string: %v", err)
	}
	if resets != "2027-01-01T00:00:00Z" {
		t.Errorf("quota_resets_at = %q, want 2027-01-01T00:00:00Z", resets)
	}
	for _, key := range []string{"quota", "quota_used", "quota_resets_at"} {
		if _, ok := doc.Record.Usage[1][key]; ok {
			t.Errorf("bob's JSON usage record holds %q without a quota", key)
		}
	}
}

// TestRelayStatusJSONRecordWarnings checks the record's obsolete keys and
// adoption errors, present with their values and in their empty form for a
// record that carries none.
func TestRelayStatusJSONRecordWarnings(t *testing.T) {
	withValues := relayStatusRecord()
	withValues.ObsoleteKeys = []string{"relay.tls_cert_file", "relay.tls_key_file"}
	withValues.ConfigError = "/p/relay.yaml: line 1: bad"
	withValues.UsersError = "/p/users.yaml: line 2: bad"

	cases := []struct {
		name       string
		record     service.RelayStatus
		wantKeys   []string
		wantConfig string
		wantUsers  string
	}{
		{
			name:       "with values",
			record:     withValues,
			wantKeys:   []string{"relay.tls_cert_file", "relay.tls_key_file"},
			wantConfig: "/p/relay.yaml: line 1: bad",
			wantUsers:  "/p/users.yaml: line 2: bad",
		},
		{
			name:     "without values",
			record:   relayStatusRecord(),
			wantKeys: []string{},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stdout, stderr, code := runRelayStatusJSON(t, 1000,
				service.RelayView{Condition: service.RelayRunning, PID: 4242, Record: tc.record})
			if code != exitOK || stderr != "" {
				t.Fatalf("run = %d (stderr %q), want 0 with empty stderr", code, stderr)
			}
			var doc struct {
				Record map[string]json.RawMessage `json:"record"`
			}
			if err := json.Unmarshal([]byte(stdout), &doc); err != nil {
				t.Fatalf("decode %q: %v", stdout, err)
			}
			for _, name := range []string{"obsolete_keys", "config_error", "users_error"} {
				if _, ok := doc.Record[name]; !ok {
					t.Fatalf("record member %q is missing from %q", name, stdout)
				}
			}
			var keys []string
			if err := json.Unmarshal(doc.Record["obsolete_keys"], &keys); err != nil {
				t.Fatalf("decode obsolete_keys %q: %v", doc.Record["obsolete_keys"], err)
			}
			if !slices.Equal(keys, tc.wantKeys) {
				t.Errorf("obsolete_keys = %v, want %v", keys, tc.wantKeys)
			}
			var config, users string
			if err := json.Unmarshal(doc.Record["config_error"], &config); err != nil {
				t.Fatalf("decode config_error %q: %v", doc.Record["config_error"], err)
			}
			if err := json.Unmarshal(doc.Record["users_error"], &users); err != nil {
				t.Fatalf("decode users_error %q: %v", doc.Record["users_error"], err)
			}
			if config != tc.wantConfig || users != tc.wantUsers {
				t.Errorf("config_error, users_error = %q, %q, want %q, %q", config, users, tc.wantConfig, tc.wantUsers)
			}
		})
	}
}

// TestRelayStatusJSONSystemLevel checks that the document names the level the
// text names.
func TestRelayStatusJSONSystemLevel(t *testing.T) {
	stdout, _, code := runRelayStatusJSON(t, 0, service.RelayView{Condition: service.RelayStarting, PID: 7})
	if code != exitOK {
		t.Fatalf("run(peers-relay status --json) = %d, want %d", code, exitOK)
	}
	if want := `"level":"system"`; !strings.Contains(stdout, want) {
		t.Fatalf("stdout = %q, want it to contain %q", stdout, want)
	}
}

// TestRelayStatusJSONRoundTripsRecordText checks that text the record supplies
// with control and format characters decodes back to the exact text.
func TestRelayStatusJSONRoundTripsRecordText(t *testing.T) {
	const text = "a\x00b\tc\nd e f"
	record := relayStatusRecord()
	record.Version = text
	record.Listen = text
	record.DataDir = text
	record.Address = "relay.example.com:17444"
	record.Warnings = []service.RelayWarning{{Code: "w", Message: text}}

	stdout, stderr, code := runRelayStatusJSON(t, 1000,
		service.RelayView{Condition: service.RelayRunning, PID: 4242, Record: record})
	if code != exitOK || stderr != "" {
		t.Fatalf("run = %d (stderr %q), want 0 with empty stderr", code, stderr)
	}
	var doc struct {
		Record struct {
			Version  string `json:"version"`
			Listen   string `json:"listen"`
			DataDir  string `json:"data_dir"`
			Warnings []struct {
				Message string `json:"message"`
			} `json:"warnings"`
		} `json:"record"`
	}
	if err := json.Unmarshal([]byte(stdout), &doc); err != nil {
		t.Fatalf("decode %q: %v", stdout, err)
	}
	if doc.Record.Version != text || doc.Record.Listen != text || doc.Record.DataDir != text {
		t.Errorf("record text = %q, %q, %q, want %q", doc.Record.Version, doc.Record.Listen, doc.Record.DataDir, text)
	}
	if len(doc.Record.Warnings) != 1 || doc.Record.Warnings[0].Message != text {
		t.Errorf("warning message = %+v, want %q", doc.Record.Warnings, text)
	}
	if strings.Contains(stdout, "\x00") || strings.Contains(stdout, " ") {
		t.Errorf("stdout carries a raw control or separator character: %q", stdout)
	}
}

// TestRelayStatusJSONConfigDigest checks that a serving relay's configuration
// digest appears in the record object, and that a holding record leaves it out.
func TestRelayStatusJSONConfigDigest(t *testing.T) {
	running := relayStatusRecord()
	running.ConfigDigest = "sha256:0123456789abcdef"
	holding := relayStatusRecord()
	holding.Listen = ""
	holding.ConfigDigest = "sha256:0123456789abcdef"

	for _, tc := range []struct {
		name     string
		view     service.RelayView
		want     string
		wantCode int
	}{
		{
			name:     "serving",
			view:     service.RelayView{Condition: service.RelayRunning, PID: 4242, Record: running},
			want:     "sha256:0123456789abcdef",
			wantCode: exitOK,
		},
		{
			name:     "holding",
			view:     service.RelayView{Condition: service.RelayHolding, PID: 4242, Record: holding},
			wantCode: exitFailure,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stdout, stderr, code := runRelayStatusJSON(t, 1000, tc.view)
			if code != tc.wantCode {
				t.Fatalf("run = %d (stderr %q), want %d", code, stderr, tc.wantCode)
			}
			var doc struct {
				Record struct {
					ConfigDigest string `json:"config_digest"`
				} `json:"record"`
			}
			if err := json.Unmarshal([]byte(stdout), &doc); err != nil {
				t.Fatalf("decode %q: %v", stdout, err)
			}
			if doc.Record.ConfigDigest != tc.want {
				t.Errorf("config_digest = %q, want %q", doc.Record.ConfigDigest, tc.want)
			}
		})
	}
}

// TestRelayStatusJSONRecordMembersMatchStatusRecordPage checks that every
// member of the record object is spelled as the status record file page spells
// the same field.
func TestRelayStatusJSONRecordMembersMatchStatusRecordPage(t *testing.T) {
	fields := statusRecordPageFields(t)

	stdout, stderr, code := runRelayStatusJSON(t, 1000,
		service.RelayView{Condition: service.RelayRunning, PID: 4242, Record: relayStatusRecord()})
	if code != exitOK || stderr != "" {
		t.Fatalf("run = %d (stderr %q), want 0 with empty stderr", code, stderr)
	}
	var doc struct {
		Record map[string]json.RawMessage `json:"record"`
	}
	if err := json.Unmarshal([]byte(stdout), &doc); err != nil {
		t.Fatalf("decode %q: %v", stdout, err)
	}
	for name := range doc.Record {
		if !fields[name] {
			t.Errorf("record member %q is not a field the status record file page lists", name)
		}
	}
}

// statusRecordPageFields returns the field names of the status record file
// page's table, read from the page rather than retyped.
func statusRecordPageFields(t *testing.T) map[string]bool {
	t.Helper()
	lines := strings.Split(string(refpage.Read(t, "en", "files")), "\n")
	fields := map[string]bool{}
	inSection := false
	for _, line := range lines {
		if strings.HasPrefix(line, "#") {
			inSection = strings.TrimSpace(line) == "### Status record file"
			continue
		}
		if !inSection || !strings.HasPrefix(line, "|") {
			continue
		}
		cell := line
		if end := strings.Index(line[1:], "|"); end >= 0 {
			cell = line[:end+1]
		}
		for _, span := range strings.Split(cell, "`") {
			if len(span) > 0 && !strings.ContainsAny(span, " |") {
				fields[span] = true
			}
		}
	}
	return fields
}

// TestRelayStatusJSONNotInstalledErrorKeepsStandardError checks that a user
// level whose system level has the relay fails on standard error with empty
// standard output, as the text does.
func TestRelayStatusJSONNotInstalledErrorKeepsStandardError(t *testing.T) {
	setServiceSeams(t,
		func(level service.Level) (service.Options, error) { return service.Options{Level: level}, nil },
		nil, nil)
	setDescribeRelaySeam(t, func(service.Options) (service.RelayView, error) {
		return service.RelayView{}, &service.NotInstalledError{
			Command: "status", Kind: service.KindRelay, Level: service.LevelUser, AtSystemLevel: true,
		}
	})
	a, stdout, stderr, stub := newDispatchApp("dev")
	stub.euid = func() int { return 1000 }
	if got := a.runRelay(context.Background(), []string{"status", "--json"}); got != exitFailure {
		t.Fatalf("run(peers-relay status --json) = %d, want %d", got, exitFailure)
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout = %q, want empty", stdout.String())
	}
	want := "peers-relay status: no relay service is installed at the user level, but one is installed at the system level; run it with sudo: sudo peers-relay status\n"
	if stderr.String() != want {
		t.Fatalf("stderr = %q, want %q", stderr.String(), want)
	}
}
