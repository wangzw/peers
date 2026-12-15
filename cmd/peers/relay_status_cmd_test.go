package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay"
	"github.com/wangzw/peers/internal/service"
)

func setDescribeRelaySeam(t *testing.T, fn func(service.Options) (service.RelayView, error)) {
	t.Helper()
	previous := describeRelayFn
	describeRelayFn = fn
	t.Cleanup(func() { describeRelayFn = previous })
}

// relayStatusRecord is the record every running case prints.
func relayStatusRecord() service.RelayStatus {
	return service.RelayStatus{
		PID:                       4242,
		Version:                   "0.8.0",
		Listen:                    ":17444",
		Address:                   "relay.example.com:17444",
		TLS:                       "self_signed",
		SelfSignedNotAfter:        time.Date(2027, 3, 3, 0, 0, 0, 0, time.UTC),
		StartedAt:                 time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC),
		UpdatedAt:                 time.Date(2026, 12, 3, 10, 5, 0, 0, time.UTC),
		Users:                     2,
		Keys:                      3,
		Connections:               5,
		Unauthenticated:           1,
		Evictions:                 0,
		Registrations:             4,
		PendingDials:              0,
		RelayedConnections:        1,
		MaxRelayedConnections:     512,
		ThrottledConnections:      0,
		RelayThrottledConnections: 0,
		BytesForwarded:            1258291,
		Memory: service.RelayMemory{
			Available:            335544320,
			Source:               "cgroup",
			Required:             192937984,
			Share:                50,
			PerRelayedConnection: 245760,
		},
		Usage: []service.RelayUserUsage{
			{
				User:               "alice",
				Registrations:      1,
				RelayedConnections: 2,
				ControlConnections: 3,
				BytesSent:          2048,
			},
			{User: "bob"},
		},
	}
}

// relayUsageBlock is the Usage section every running case prints for the record
// of relayStatusRecord.
const relayUsageBlock = "\n" +
	"Usage (2):\n" +
	"  USER   REGISTRATIONS  CONNECTIONS  SENT   QUOTA\n" +
	"  alice  1              2            2 KiB  -\n" +
	"  bob    0              0            0 B    -\n"

// TestRelayStatusMapsKindAndLevel checks that the relay status reaches
// DescribeRelay with the relay kind at the account's level.
func TestRelayStatusMapsKindAndLevel(t *testing.T) {
	cases := []struct {
		euid int
		want service.Level
	}{
		{1000, service.LevelUser},
		{0, service.LevelSystem},
	}
	for _, tc := range cases {
		t.Run(tc.want.String(), func(t *testing.T) {
			var captured service.Options
			setServiceSeams(t,
				func(level service.Level) (service.Options, error) {
					return service.Options{Level: level}, nil
				},
				nil,
				nil,
			)
			setDescribeRelaySeam(t, func(opts service.Options) (service.RelayView, error) {
				captured = opts
				return service.RelayView{Condition: service.RelayStarting}, nil
			})

			a, _, stderr, stub := newDispatchApp("dev")
			stub.euid = func() int { return tc.euid }
			if got := a.runRelay(context.Background(), []string{"status"}); got != exitOK {
				t.Fatalf("run(peers-relay status) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
			}
			if captured.Kind != service.KindRelay {
				t.Errorf("Kind = %v, want KindRelay", captured.Kind)
			}
			if captured.Level != tc.want {
				t.Errorf("Level = %v, want %v", captured.Level, tc.want)
			}
		})
	}
}

// TestRelayStatusPrintsRelayRunning checks the block printed for a relay that a
// status record describes, at both levels, with the stale note and the update
// line.
func TestRelayStatusPrintsRelayRunning(t *testing.T) {
	userBlock := "Relay service, user level\n" +
		"  state:        running (pid 4242)\n" +
		"  version:      peers 0.8.0\n" +
		"  address:      relay.example.com:17444\n" +
		"  tls:          self_signed (self-signed certificate valid until 2027-03-03T00:00:00Z)\n" +
		"  listen:       :17444\n" +
		"  started:      2026-12-03T10:00:00Z\n" +
		"  users:        2 (3 API keys)\n" +
		"  connections:  5 (1 unauthenticated; 0 evicted since start)\n" +
		"  registrations: 4\n" +
		"  pending dials: 0\n" +
		"  relayed connections: 1 of 512 (0 waiting for bandwidth, 0 of them for the relay-wide limit)\n" +
		"  bytes forwarded: 1.2 MiB\n" +
		"  memory:       240 KiB per relayed connection\n" +
		relayUsageBlock
	systemBlock := "Relay service, system level\n" +
		"  state:        running (pid 4242)\n" +
		"  version:      peers 0.8.0\n" +
		"  address:      relay.example.com:17444\n" +
		"  tls:          self_signed (self-signed certificate valid until 2027-03-03T00:00:00Z)\n" +
		"  listen:       :17444\n" +
		"  started:      2026-12-03T10:00:00Z\n" +
		"  users:        2 (3 API keys)\n" +
		"  connections:  5 (1 unauthenticated; 0 evicted since start)\n" +
		"  registrations: 4\n" +
		"  pending dials: 0\n" +
		"  relayed connections: 1 of 512 (0 waiting for bandwidth, 0 of them for the relay-wide limit)\n" +
		"  bytes forwarded: 1.2 MiB\n" +
		"  memory:       240 KiB per relayed connection\n" +
		relayUsageBlock

	stale := relayStatusRecord()
	stale.AvailableVersion = "0.9.0"

	cases := []struct {
		name    string
		euid    int
		view    service.RelayView
		want    string
		wantOut int
	}{
		{
			name:    "user running",
			euid:    1000,
			view:    service.RelayView{Condition: service.RelayRunning, PID: 4242, Record: relayStatusRecord()},
			want:    userBlock,
			wantOut: exitOK,
		},
		{
			name: "user running with a stale record and an update",
			euid: 1000,
			view: service.RelayView{Condition: service.RelayRunning, PID: 4242, Record: stale, Stale: true},
			want: "Relay service, user level\n" +
				"  state:        running (pid 4242)\n" +
				"  note:         the relay has not updated its status since 2026-12-03T10:05:00Z\n" +
				"  version:      peers 0.8.0\n" +
				"  address:      relay.example.com:17444\n" +
				"  tls:          self_signed (self-signed certificate valid until 2027-03-03T00:00:00Z)\n" +
				"  listen:       :17444\n" +
				"  started:      2026-12-03T10:00:00Z\n" +
				"  users:        2 (3 API keys)\n" +
				"  connections:  5 (1 unauthenticated; 0 evicted since start)\n" +
				"  registrations: 4\n" +
				"  pending dials: 0\n" +
				"  relayed connections: 1 of 512 (0 waiting for bandwidth, 0 of them for the relay-wide limit)\n" +
				"  bytes forwarded: 1.2 MiB\n" +
				"  memory:       240 KiB per relayed connection\n" +
				relayUsageBlock +
				"\n" +
				"Update: 0.9.0 available (running 0.8.0); run peers update\n",
			wantOut: exitOK,
		},
		{
			name:    "system running with an update",
			euid:    0,
			view:    service.RelayView{Condition: service.RelayRunning, PID: 4242, Record: stale},
			want:    systemBlock + "\n" + "Update: 0.9.0 available (running 0.8.0); run sudo peers update\n",
			wantOut: exitOK,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			setServiceSeams(t,
				func(level service.Level) (service.Options, error) {
					return service.Options{Level: level}, nil
				},
				nil,
				nil,
			)
			setDescribeRelaySeam(t, func(service.Options) (service.RelayView, error) { return tc.view, nil })

			a, stdout, stderr, stub := newDispatchApp("dev")
			stub.euid = func() int { return tc.euid }
			if got := a.runRelay(context.Background(), []string{"status"}); got != tc.wantOut {
				t.Fatalf("run(peers-relay status) = %d, want %d (stderr %q)", got, tc.wantOut, stderr.String())
			}
			if stdout.String() != tc.want {
				t.Fatalf("stdout = %q, want %q", stdout.String(), tc.want)
			}
			if stderr.Len() != 0 {
				t.Fatalf("stderr = %q, want empty", stderr.String())
			}
		})
	}
}

// runRelayStatus runs the relay status over a view at euid, checks the
// exit code, the printed block and an empty standard error, and returns the
// printed block.
func runRelayStatus(t *testing.T, view service.RelayView, euid, wantCode int, wantOut string) string {
	t.Helper()
	setServiceSeams(t,
		func(level service.Level) (service.Options, error) { return service.Options{Level: level}, nil },
		nil, nil)
	setDescribeRelaySeam(t, func(service.Options) (service.RelayView, error) { return view, nil })
	a, stdout, stderr, stub := newDispatchApp("dev")
	stub.euid = func() int { return euid }
	if got := a.runRelay(context.Background(), []string{"status"}); got != wantCode {
		t.Fatalf("run(peers-relay status) = %d, want %d (stderr %q)", got, wantCode, stderr.String())
	}
	if stdout.String() != wantOut {
		t.Fatalf("stdout = %q, want %q", stdout.String(), wantOut)
	}
	if stderr.Len() != 0 {
		t.Fatalf("stderr = %q, want empty", stderr.String())
	}
	return stdout.String()
}

// servingLines builds the block of a serving relay with the given address, tls
// line and pending-restart value; an empty address, tls line or pending-restart
// value omits its line.
func servingLines(address, tlsLine, pendingRestart string) string {
	lines := "Relay service, user level\n" +
		"  state:        running (pid 4242)\n" +
		"  version:      peers 0.8.0\n"
	if address != "" {
		lines += "  address:      " + address + "\n"
	}
	if tlsLine != "" {
		lines += "  tls:          " + tlsLine + "\n"
	}
	lines += "  listen:       :17444\n" +
		"  started:      2026-12-03T10:00:00Z\n" +
		"  users:        2 (3 API keys)\n" +
		"  connections:  5 (1 unauthenticated; 0 evicted since start)\n" +
		"  registrations: 4\n" +
		"  pending dials: 0\n" +
		"  relayed connections: 1 of 512 (0 waiting for bandwidth, 0 of them for the relay-wide limit)\n" +
		"  bytes forwarded: 1.2 MiB\n" +
		"  memory:       240 KiB per relayed connection\n"
	if pendingRestart != "" {
		lines += "  pending restart: " + pendingRestart + "\n"
	}
	return lines
}

// TestRelayStatusPrintsServingFields checks the address line, the tls line in
// each deployment mode, its validity date, and the pending restart line.
func TestRelayStatusPrintsServingFields(t *testing.T) {
	const dateTLS = "self_signed (self-signed certificate valid until 2027-03-03T00:00:00Z)"
	cases := []struct {
		name           string
		mutate         func(*service.RelayStatus)
		address        string
		tlsLine        string
		pendingRestart string
	}{
		{
			name:    "self_signed with a validity date",
			mutate:  func(*service.RelayStatus) {},
			address: "relay.example.com:17444",
			tlsLine: dateTLS,
		},
		{
			name:    "self_signed without a validity date",
			mutate:  func(r *service.RelayStatus) { r.SelfSignedNotAfter = time.Time{} },
			address: "relay.example.com:17444",
			tlsLine: "self_signed",
		},
		{
			name:    "off behind a gateway",
			mutate:  func(r *service.RelayStatus) { r.TLS = "off"; r.SelfSignedNotAfter = time.Time{} },
			address: "relay.example.com:17444",
			tlsLine: "off",
		},
		{
			name:    "no address",
			mutate:  func(r *service.RelayStatus) { r.Address = "" },
			address: "",
			tlsLine: dateTLS,
		},
		{
			name:    "no tls",
			mutate:  func(r *service.RelayStatus) { r.TLS = "" },
			address: "relay.example.com:17444",
			tlsLine: "",
		},
		{
			name: "pending restart",
			mutate: func(r *service.RelayStatus) {
				r.PendingRestart = []string{"relay.tls", "relay.listen"}
			},
			address:        "relay.example.com:17444",
			tlsLine:        dateTLS,
			pendingRestart: "relay.tls, relay.listen (take effect at the next start)",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			record := relayStatusRecord()
			tc.mutate(&record)
			runRelayStatus(t,
				service.RelayView{Condition: service.RelayRunning, PID: 4242, Record: record},
				1000, exitOK, servingLines(tc.address, tc.tlsLine, tc.pendingRestart)+relayUsageBlock)
		})
	}
}

// TestRelayStatusPrintsQuotaUsage checks that the Usage section's QUOTA column
// shows the used bytes and the limit while the user has a quota, and "-" for a
// user without one.
func TestRelayStatusPrintsQuotaUsage(t *testing.T) {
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
	usageBlock := "\n" +
		"Usage (2):\n" +
		"  USER   REGISTRATIONS  CONNECTIONS  SENT   QUOTA\n" +
		"  alice  1              2            2 KiB  2 KiB / 10 MiB\n" +
		"  bob    0              0            0 B    -\n"
	runRelayStatus(t,
		service.RelayView{Condition: service.RelayRunning, PID: 4242, Record: record},
		1000, exitOK, servingLines("relay.example.com:17444",
			"self_signed (self-signed certificate valid until 2027-03-03T00:00:00Z)", "")+usageBlock)
}

// TestRelayStatusPrintsWarnings checks that each warning is printed as its
// message under Warnings in record order, and that no block appears without
// warnings.
func TestRelayStatusPrintsWarnings(t *testing.T) {
	block := servingLines("relay.example.com:17444",
		"self_signed (self-signed certificate valid until 2027-03-03T00:00:00Z)", "")
	cases := []struct {
		name     string
		warnings []service.RelayWarning
		want     string
	}{
		{name: "none", want: block + relayUsageBlock},
		{
			name: "users watch failed",
			warnings: []service.RelayWarning{
				{Code: "users_watch_failed", Message: "watching the users and keys file has failed since 2026-12-03T10:04:00Z: injected; the relay reads the file every 2 seconds"},
			},
			want: block + "\n" +
				"Warnings:\n" +
				"  watching the users and keys file has failed since 2026-12-03T10:04:00Z: injected; the relay reads the file every 2 seconds\n" +
				relayUsageBlock,
		},
		{
			name: "several in record order",
			warnings: []service.RelayWarning{
				{Code: "plain_http_exposed", Message: "relay.address is set without TLS"},
				{Code: "address_not_set", Message: "relay.address is not set; the relay runs and serves nothing"},
			},
			want: block + "\n" +
				"Warnings:\n" +
				"  relay.address is set without TLS\n" +
				"  relay.address is not set; the relay runs and serves nothing\n" +
				relayUsageBlock,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			record := relayStatusRecord()
			record.Warnings = tc.warnings
			runRelayStatus(t,
				service.RelayView{Condition: service.RelayRunning, PID: 4242, Record: record},
				1000, exitOK, tc.want)
		})
	}
}

// TestRelayStatusPrintsHolding checks the holding block and its exit code, with
// the stale note and the update line.
func TestRelayStatusPrintsHolding(t *testing.T) {
	record := relayStatusRecord()
	record.Listen = ""
	record.Address = ""
	record.Warnings = []service.RelayWarning{
		{Code: "address_not_set", Message: "relay.address is not set; the relay runs and serves nothing"},
	}
	update := "\nUpdate: 0.9.0 available (running 0.8.0); run peers update\n"
	warnings := "\nWarnings:\n  relay.address is not set; the relay runs and serves nothing\n"
	record.AvailableVersion = "0.9.0"

	runRelayStatus(t,
		service.RelayView{Condition: service.RelayHolding, PID: 4242, Record: record},
		1000, exitFailure,
		"Relay service, user level\n"+
			"  state:        running (pid 4242), not serving\n"+
			"  version:      peers 0.8.0\n"+
			"  started:      2026-12-03T10:00:00Z\n"+
			warnings+update)

	runRelayStatus(t,
		service.RelayView{Condition: service.RelayHolding, PID: 4242, Record: record, Stale: true},
		1000, exitFailure,
		"Relay service, user level\n"+
			"  state:        running (pid 4242), not serving\n"+
			"  note:         the relay has not updated its status since 2026-12-03T10:05:00Z\n"+
			"  version:      peers 0.8.0\n"+
			"  started:      2026-12-03T10:00:00Z\n"+
			warnings+update)

	// A holding record may carry an address and pending-restart keys; neither
	// line belongs to the holding block.
	guarded := relayStatusRecord()
	guarded.Listen = ""
	guarded.Address = "relay.example.com:17444"
	guarded.PendingRestart = []string{"relay.tls"}
	guarded.AvailableVersion = "0.9.0"
	runRelayStatus(t,
		service.RelayView{Condition: service.RelayHolding, PID: 4242, Record: guarded},
		1000, exitFailure,
		"Relay service, user level\n"+
			"  state:        running (pid 4242), not serving\n"+
			"  version:      peers 0.8.0\n"+
			"  started:      2026-12-03T10:00:00Z\n"+
			update)
}

// TestRelayStatusPrintsRecordUnreadable checks the unreadable-record block, its
// reader reason and its exit code, and that no other line is printed.
func TestRelayStatusPrintsRecordUnreadable(t *testing.T) {
	reason := "/run/peers/relay-status.json is owned by user 1000, not by the account reading it (0); the status record must be owned by the account that reads it"
	runRelayStatus(t,
		service.RelayView{Condition: service.RelayRecordUnreadable, PID: 4242, ReadError: errors.New(reason)},
		1000, exitFailure,
		"Relay service, user level\n"+
			"  state:        running (pid 4242); its status record cannot be read: "+reason+"\n")
}

// TestRelayStatusEscapesRecordText checks that the address and a warning message
// taken from the record are escaped, and that the output names no certificate
// fingerprint.
func TestRelayStatusEscapesRecordText(t *testing.T) {
	record := relayStatusRecord()
	record.Version = "0.8.0\tx"
	record.Address = "relay.example.com\x1b[31m"
	record.Warnings = []service.RelayWarning{
		{Code: "w", Message: "line\nbreak sep"},
	}
	want := "Relay service, user level\n" +
		"  state:        running (pid 4242)\n" +
		"  version:      peers 0.8.0 x\n" +
		"  address:      relay.example.com\\x1b[31m\n" +
		"  tls:          self_signed (self-signed certificate valid until 2027-03-03T00:00:00Z)\n" +
		"  listen:       :17444\n" +
		"  started:      2026-12-03T10:00:00Z\n" +
		"  users:        2 (3 API keys)\n" +
		"  connections:  5 (1 unauthenticated; 0 evicted since start)\n" +
		"  registrations: 4\n" +
		"  pending dials: 0\n" +
		"  relayed connections: 1 of 512 (0 waiting for bandwidth, 0 of them for the relay-wide limit)\n" +
		"  bytes forwarded: 1.2 MiB\n" +
		"  memory:       240 KiB per relayed connection\n" +
		"\n" +
		"Warnings:\n" +
		"  line break sep\n" +
		relayUsageBlock
	out := runRelayStatus(t,
		service.RelayView{Condition: service.RelayRunning, PID: 4242, Record: record},
		1000, exitOK, want)
	if strings.Contains(out, "fingerprint") || strings.Contains(out, "certificate:") {
		t.Errorf("the output names a certificate fingerprint:\n%s", out)
	}
}

// TestRelayStatusPrintsUsageNone checks that a running relay whose record lists
// no relay user prints "Usage: none" and no table.
func TestRelayStatusPrintsUsageNone(t *testing.T) {
	record := relayStatusRecord()
	record.Usage = nil
	setServiceSeams(t,
		func(level service.Level) (service.Options, error) { return service.Options{Level: level}, nil },
		nil, nil)
	setDescribeRelaySeam(t, func(service.Options) (service.RelayView, error) {
		return service.RelayView{Condition: service.RelayRunning, PID: 4242, Record: record}, nil
	})
	a, stdout, stderr, stub := newDispatchApp("dev")
	stub.euid = func() int { return 1000 }
	if got := a.runRelay(context.Background(), []string{"status"}); got != exitOK {
		t.Fatalf("run(peers-relay status) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	if want := "\nUsage: none\n"; !strings.HasSuffix(stdout.String(), want) {
		t.Fatalf("stdout = %q, want it to end with %q", stdout.String(), want)
	}
	if strings.Contains(stdout.String(), "USER") {
		t.Fatalf("stdout = %q, want no usage table", stdout.String())
	}
}

// TestRelayStatusEscapesUsageUserNames checks that a relay user name with
// control characters is printed escaped on one line rather than taken from the
// record verbatim.
func TestRelayStatusEscapesUsageUserNames(t *testing.T) {
	record := relayStatusRecord()
	record.Usage = []service.RelayUserUsage{
		{User: "a\x1b[31mb", Registrations: 1},
		{User: "evil\nname", Registrations: 2},
	}
	setServiceSeams(t,
		func(level service.Level) (service.Options, error) { return service.Options{Level: level}, nil },
		nil, nil)
	setDescribeRelaySeam(t, func(service.Options) (service.RelayView, error) {
		return service.RelayView{Condition: service.RelayRunning, PID: 4242, Record: record}, nil
	})
	a, stdout, stderr, stub := newDispatchApp("dev")
	stub.euid = func() int { return 1000 }
	if got := a.runRelay(context.Background(), []string{"status"}); got != exitOK {
		t.Fatalf("run(peers-relay status) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	if !strings.Contains(stdout.String(), `a\x1b[31mb`) {
		t.Fatalf("stdout = %q, want the control character shown as an escape", stdout.String())
	}
	if strings.ContainsRune(stdout.String(), 0x1b) {
		t.Fatalf("stdout = %q, want no raw ESC byte", stdout.String())
	}
	if !strings.Contains(stdout.String(), "evil name") {
		t.Fatalf("stdout = %q, want the line break shown as a space", stdout.String())
	}
	if got, want := strings.Count(stdout.String(), "\n"), 19; got != want {
		t.Fatalf("stdout has %d lines, want %d: %q", got, want, stdout.String())
	}
}

// TestRelayStatusPrintsStartingAndNotRunning checks the two states that are not
// described by a status record, and their exit codes.
func TestRelayStatusPrintsStartingAndNotRunning(t *testing.T) {
	cases := []struct {
		name string
		euid int
		view service.RelayView
		want string
		code int
	}{
		{
			name: "user starting",
			euid: 1000,
			view: service.RelayView{Condition: service.RelayStarting, PID: 4242},
			want: "Relay service, user level\n  state:        starting\n",
			code: exitOK,
		},
		{
			name: "system starting",
			euid: 0,
			view: service.RelayView{Condition: service.RelayStarting, PID: 4242},
			want: "Relay service, system level\n  state:        starting\n",
			code: exitOK,
		},
		{
			name: "user not running",
			euid: 1000,
			view: service.RelayView{Condition: service.RelayNotRunning},
			want: "Relay service, user level\n  state:        not running; start it with peers-relay start\n",
			code: exitFailure,
		},
		{
			name: "system not running",
			euid: 0,
			view: service.RelayView{Condition: service.RelayNotRunning},
			want: "Relay service, system level\n  state:        not running; start it with sudo peers-relay start\n",
			code: exitFailure,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			setServiceSeams(t,
				func(level service.Level) (service.Options, error) {
					return service.Options{Level: level}, nil
				},
				nil,
				nil,
			)
			setDescribeRelaySeam(t, func(service.Options) (service.RelayView, error) { return tc.view, nil })

			a, stdout, stderr, stub := newDispatchApp("dev")
			stub.euid = func() int { return tc.euid }
			if got := a.runRelay(context.Background(), []string{"status"}); got != tc.code {
				t.Fatalf("run(peers-relay status) = %d, want %d (stderr %q)", got, tc.code, stderr.String())
			}
			if stdout.String() != tc.want {
				t.Fatalf("stdout = %q, want %q", stdout.String(), tc.want)
			}
			if stderr.Len() != 0 {
				t.Fatalf("stderr = %q, want empty", stderr.String())
			}
		})
	}
}

// TestRelayStatusNotInstalled checks the line printed when no relay service is
// installed, and that it exits 1.
func TestRelayStatusNotInstalled(t *testing.T) {
	cases := []struct {
		name string
		euid int
		want string
	}{
		{
			name: "user level",
			euid: 1000,
			want: "No relay service is installed at the user level; install one with peers-relay install.\n",
		},
		{
			name: "system level",
			euid: 0,
			want: "No relay service is installed at the system level; install one with sudo peers-relay install.\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			setServiceSeams(t,
				func(level service.Level) (service.Options, error) {
					return service.Options{Level: level}, nil
				},
				nil,
				nil,
			)
			setDescribeRelaySeam(t, func(service.Options) (service.RelayView, error) {
				return service.RelayView{Condition: service.RelayNotInstalled}, nil
			})

			a, stdout, stderr, stub := newDispatchApp("dev")
			stub.euid = func() int { return tc.euid }
			if got := a.runRelay(context.Background(), []string{"status"}); got != exitFailure {
				t.Fatalf("run(peers-relay status) = %d, want %d", got, exitFailure)
			}
			if stdout.String() != tc.want {
				t.Fatalf("stdout = %q, want %q", stdout.String(), tc.want)
			}
			if stderr.Len() != 0 {
				t.Fatalf("stderr = %q, want empty", stderr.String())
			}
		})
	}
}

// TestRelayStatusUserLevelWithSystemService checks that the system-level hint of
// the control commands reaches standard error.
func TestRelayStatusUserLevelWithSystemService(t *testing.T) {
	setServiceSeams(t,
		func(level service.Level) (service.Options, error) {
			return service.Options{Level: level}, nil
		},
		nil,
		nil,
	)
	setDescribeRelaySeam(t, func(service.Options) (service.RelayView, error) {
		return service.RelayView{}, &service.NotInstalledError{
			Command: "status", Kind: service.KindRelay, Level: service.LevelUser, AtSystemLevel: true,
		}
	})

	a, stdout, stderr, _ := newDispatchApp("dev")
	if got := a.runRelay(context.Background(), []string{"status"}); got != exitFailure {
		t.Fatalf("run(peers-relay status) = %d, want %d", got, exitFailure)
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout = %q, want empty", stdout.String())
	}
	want := "peers-relay status: no relay service is installed at the user level, but one is installed at the system level; run it with sudo: sudo peers-relay status\n"
	if stderr.String() != want {
		t.Fatalf("stderr = %q, want %q", stderr.String(), want)
	}
}

// TestRelayStatusError checks that a failure to read the relay reaches standard
// error and exits 1.
func TestRelayStatusError(t *testing.T) {
	setServiceSeams(t,
		func(level service.Level) (service.Options, error) {
			return service.Options{Level: level}, nil
		},
		nil,
		nil,
	)
	setDescribeRelaySeam(t, func(service.Options) (service.RelayView, error) {
		return service.RelayView{}, errors.New("cannot read the relay status record: permission denied")
	})

	a, stdout, stderr, _ := newDispatchApp("dev")
	if got := a.runRelay(context.Background(), []string{"status"}); got != exitFailure {
		t.Fatalf("run(peers-relay status) = %d, want %d", got, exitFailure)
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout = %q, want empty", stdout.String())
	}
	if want := "peers-relay status: cannot read the relay status record: permission denied\n"; stderr.String() != want {
		t.Fatalf("stderr = %q, want %q", stderr.String(), want)
	}
}

// relayStatusOptionsForFile returns the options seam for a test that writes a
// status record file: the relay paths name statusFile and the service manager
// reports the test process as the installed, running main process, so
// relayServiceOptions binds the real ReadStatus hook and DescribeRelay reads the
// file through it.
func relayStatusOptionsForFile(t *testing.T, root, statusFile string) func(service.Level) (service.Options, error) {
	t.Helper()
	return func(level service.Level) (service.Options, error) {
		return service.Options{
			Kind:  service.KindRelay,
			Level: level,
			GOOS:  "linux",
			EUID:  0,
			UID:   0,
			Home:  t.TempDir(),
			Root:  root,
			Run: func(name string, args ...string) ([]byte, error) {
				if name != "systemctl" {
					return nil, errors.New("unexpected command " + name)
				}
				for _, arg := range args {
					if arg == "--property" {
						return []byte(strconv.Itoa(os.Getpid()) + "\n"), nil
					}
				}
				return []byte("enabled"), nil
			},
			Relay: service.RelayHooks{
				Paths: func(int) service.RelayPaths {
					return service.RelayPaths{StatusFile: statusFile}
				},
			},
		}, nil
	}
}

// writeRelayStatusRecord writes a version 2 status record for the test process
// under root at statusFile and returns the file's rooted path.
func writeRelayStatusRecord(t *testing.T, root, statusFile string, mutate func(*relay.Status)) string {
	t.Helper()
	notAfter := time.Date(2027, 3, 3, 0, 0, 0, 0, time.UTC)
	record := relay.Status{
		PID:                   os.Getpid(),
		Version:               "0.9.0",
		Level:                 "system",
		StartedAt:             time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC),
		UpdatedAt:             time.Now().UTC(),
		Listen:                ":17444",
		Address:               "relay.example.com:17444",
		TLS:                   "self_signed",
		SelfSignedNotAfter:    &notAfter,
		Users:                 2,
		Keys:                  3,
		Connections:           5,
		Unauthenticated:       1,
		Registrations:         4,
		RelayedConnections:    1,
		MaxRelayedConnections: 512,
	}
	if mutate != nil {
		mutate(&record)
	}
	data, err := json.Marshal(record)
	if err != nil {
		t.Fatalf("marshal the status record: %v", err)
	}
	path := filepath.Join(root, statusFile)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("create the status record directory: %v", err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("write the status record: %v", err)
	}
	return path
}

// runRelayStatusFile runs the relay status without the DescribeRelay seam,
// so the record is read from the file through relayServiceOptions' real
// ReadStatus hook.
func runRelayStatusFile(t *testing.T, root, statusFile string) (string, int) {
	t.Helper()
	setServiceSeams(t, relayStatusOptionsForFile(t, root, statusFile), nil, nil)
	a, stdout, stderr, stub := newDispatchApp("dev")
	stub.euid = func() int { return 0 }
	code := a.runRelay(context.Background(), []string{"status"})
	if stderr.Len() != 0 {
		t.Fatalf("stderr = %q, want empty", stderr.String())
	}
	return stdout.String(), code
}

// TestRelayStatusReadsTheRecordFile checks that a serving relay's block comes
// from a version 2 status record file read through the real ReadStatus hook.
func TestRelayStatusReadsTheRecordFile(t *testing.T) {
	root := t.TempDir()
	const statusFile = "/run/peers/relay-status.json"
	writeRelayStatusRecord(t, root, statusFile, nil)

	out, code := runRelayStatusFile(t, root, statusFile)
	if code != exitOK {
		t.Fatalf("run(peers-relay status) = %d, want %d", code, exitOK)
	}
	wantLines := []string{
		"Relay service, system level",
		fmt.Sprintf("state:        running (pid %d)", os.Getpid()),
		"version:      peers 0.9.0",
		"address:      relay.example.com:17444",
		"tls:          self_signed (self-signed certificate valid until 2027-03-03T00:00:00Z)",
		"listen:       :17444",
		"users:        2 (3 API keys)",
		"connections:  5 (1 unauthenticated; 0 evicted since start)",
		"registrations: 4",
		"pending dials: 0",
		"relayed connections: 1 of 512 (0 waiting for bandwidth, 0 of them for the relay-wide limit)",
	}
	for _, want := range wantLines {
		if !strings.Contains(out, want+"\n") {
			t.Errorf("stdout = %q, want a line %q", out, want)
		}
	}
}

// TestRelayStatusReadsAnUnreadableRecordFile checks that a record file the
// reader refuses is shown as unreadable, naming its path, and exits 1.
func TestRelayStatusReadsAnUnreadableRecordFile(t *testing.T) {
	root := t.TempDir()
	const statusFile = "/run/peers/relay-status.json"
	path := writeRelayStatusRecord(t, root, statusFile, nil)
	if err := os.Chmod(path, 0o666); err != nil {
		t.Fatalf("chmod the status record: %v", err)
	}

	out, code := runRelayStatusFile(t, root, statusFile)
	if code != exitFailure {
		t.Fatalf("run(peers-relay status) = %d, want %d", code, exitFailure)
	}
	if !strings.Contains(out, fmt.Sprintf("state:        running (pid %d); its status record cannot be read:", os.Getpid())) {
		t.Errorf("stdout = %q, want the unreadable-record state", out)
	}
	if !strings.Contains(out, path) {
		t.Errorf("stdout = %q, want it to name the record's path %q", out, path)
	}
	if !strings.Contains(out, "has mode 0666") {
		t.Errorf("stdout = %q, want it to name the refused permission", out)
	}
}

// TestRelayStatusPrintsEveryWarningCode checks that each warning code of P4
// section 7.2 and the holding warning prints its message as a line under
// Warnings.
func TestRelayStatusPrintsEveryWarningCode(t *testing.T) {
	messages := []struct{ code, message string }{
		{"memory_caps", "relay.max_relayed_connections 512 and relay.max_connections 2048 need about 184 MiB, more than half of the 320 MiB available to the relay (cgroup); lower relay.max_relayed_connections to 292 or give the relay more memory"},
		{"connection_caps", "relay.max_relayed_connections 512 and relay.max_connections 2048 may refuse relayed connections as relay_full before relay.max_relayed_connections is reached"},
		{"plain_http_exposed", "relay.listen :17444 is not a loopback address and relay.tls is off; the hop from the gateway must be the loopback interface or a network that encrypts it"},
		{"untrusted_forwarding", "12 requests carried forwarding headers from an untrusted peer, the most recent from 203.0.113.9"},
		{"obsolete_keys", "relay.tls_cert_file and relay.tls_key_file are no longer used and ignored"},
		{"users_watch_failed", "watching the users and keys file has failed since 2026-12-03T10:04:00Z: injected; the relay reads the file every 2 seconds"},
		{"users_not_adopted", "the users and keys file /etc/peers/relay-users.yaml could not be read; the relay keeps the users and keys file it adopted before"},
		{"config_not_adopted", "the configuration file /etc/peers/relay.yaml could not be read; the relay keeps the configuration it adopted before"},
		{"usage_restored", "the usage file was unreadable at start; counters continued from the backup saved at 2026-12-03T10:00:00Z"},
		{"usage_reset", "the usage file and its backup were unreadable at start; counters restarted from zero"},
	}
	for _, tc := range messages {
		t.Run(tc.code, func(t *testing.T) {
			record := relayStatusRecord()
			record.Warnings = []service.RelayWarning{{Code: tc.code, Message: tc.message}}
			out := relayStatusOutput(t,
				service.RelayView{Condition: service.RelayRunning, PID: 4242, Record: record}, 1000)
			if want := "Warnings:\n  " + tc.message + "\n"; !strings.Contains(out, want) {
				t.Errorf("stdout = %q, want it to contain %q", out, want)
			}
		})
	}

	t.Run("holding address_not_set", func(t *testing.T) {
		record := relayStatusRecord()
		record.Listen = ""
		record.Address = ""
		message := "relay.address is not set in /etc/peers/relay.yaml, so the relay serves nothing: set it to the host:port Brokers use to reach this relay"
		record.Warnings = []service.RelayWarning{{Code: "address_not_set", Message: message}}
		out := relayStatusOutput(t,
			service.RelayView{Condition: service.RelayHolding, PID: 4242, Record: record}, 1000)
		if want := "  state:        running (pid 4242), not serving\n"; !strings.Contains(out, want) {
			t.Errorf("stdout = %q, want it to contain %q", out, want)
		}
		if want := "Warnings:\n  " + message + "\n"; !strings.Contains(out, want) {
			t.Errorf("stdout = %q, want it to contain %q", out, want)
		}
	})
}

// relayStatusOutput runs the relay status over an injected view and
// returns the printed block.
func relayStatusOutput(t *testing.T, view service.RelayView, euid int) string {
	t.Helper()
	setServiceSeams(t,
		func(level service.Level) (service.Options, error) { return service.Options{Level: level}, nil },
		nil, nil)
	setDescribeRelaySeam(t, func(service.Options) (service.RelayView, error) { return view, nil })
	a, stdout, stderr, stub := newDispatchApp("dev")
	stub.euid = func() int { return euid }
	_ = a.runRelay(context.Background(), []string{"status"})
	if stderr.Len() != 0 {
		t.Fatalf("stderr = %q, want empty", stderr.String())
	}
	return stdout.String()
}

// TestRelayStatusEscapesEachRecordField checks every field taken from the record
// whose escaping the output relies on: listen, pending restart, available
// version, the reader's error and the tls mode.
func TestRelayStatusEscapesEachRecordField(t *testing.T) {
	cases := []struct {
		name string
		view func() service.RelayView
		want string
		raw  string
	}{
		{
			name: "listen",
			view: func() service.RelayView {
				record := relayStatusRecord()
				record.Listen = ":17444\x1b]x"
				return service.RelayView{Condition: service.RelayRunning, PID: 4242, Record: record}
			},
			want: "  listen:       :17444\\x1b]x\n",
			raw:  "\x1b",
		},
		{
			name: "pending restart",
			view: func() service.RelayView {
				record := relayStatusRecord()
				record.PendingRestart = []string{"relay.tls\x07"}
				return service.RelayView{Condition: service.RelayRunning, PID: 4242, Record: record}
			},
			want: "  pending restart: relay.tls\\x07 (take effect at the next start)\n",
			raw:  "\x07",
		},
		{
			name: "available version",
			view: func() service.RelayView {
				record := relayStatusRecord()
				record.AvailableVersion = "0.9.0\x07"
				return service.RelayView{Condition: service.RelayRunning, PID: 4242, Record: record}
			},
			want: "Update: 0.9.0\\x07 available (running 0.8.0); run peers update\n",
			raw:  "\x07",
		},
		{
			name: "update running version",
			view: func() service.RelayView {
				record := relayStatusRecord()
				record.AvailableVersion = "0.9.0"
				record.Version = "0.8.0\x1b"
				return service.RelayView{Condition: service.RelayRunning, PID: 4242, Record: record}
			},
			want: "Update: 0.9.0 available (running 0.8.0\\x1b); run peers update\n",
			raw:  "\x1b",
		},
		{
			name: "tls mode",
			view: func() service.RelayView {
				record := relayStatusRecord()
				record.TLS = "self_signed\x07"
				return service.RelayView{Condition: service.RelayRunning, PID: 4242, Record: record}
			},
			want: "  tls:          self_signed\\x07\n",
			raw:  "\x07",
		},
		{
			name: "data directory",
			view: func() service.RelayView {
				record := relayStatusRecord()
				record.DataDir = "/srv/relay\x1b]x"
				return service.RelayView{Condition: service.RelayRunning, PID: 4242, Record: record}
			},
			want: "  data dir:     /srv/relay\\x1b]x\n",
			raw:  "\x1b",
		},
		{
			name: "reader error",
			view: func() service.RelayView {
				return service.RelayView{
					Condition: service.RelayRecordUnreadable,
					PID:       4242,
					ReadError: errors.New("/run/peers/relay-status.json is \x1b damaged"),
				}
			},
			want: "  state:        running (pid 4242); its status record cannot be read: /run/peers/relay-status.json is \\x1b damaged\n",
			raw:  "\x1b",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out := relayStatusOutput(t, tc.view(), 1000)
			if !strings.Contains(out, tc.want) {
				t.Errorf("stdout = %q, want it to contain %q", out, tc.want)
			}
			if strings.Contains(out, tc.raw) {
				t.Errorf("stdout = %q, want the raw control character escaped", out)
			}
		})
	}
}

// TestRelayStatusPrintsTheDataDir checks that the block names the data
// directory after listen when the record carries one and omits the line when it
// does not.
func TestRelayStatusPrintsTheDataDir(t *testing.T) {
	record := relayStatusRecord()
	view := service.RelayView{Condition: service.RelayRunning, PID: 4242, Record: record}
	if out := relayStatusOutput(t, view, 1000); strings.Contains(out, "data dir:") {
		t.Errorf("output = %q, want no data dir line without the field", out)
	}

	record.DataDir = "/srv/peers-relay"
	view.Record = record
	out := relayStatusOutput(t, view, 1000)
	want := "  listen:       :17444\n  data dir:     /srv/peers-relay\n"
	if !strings.Contains(out, want) {
		t.Errorf("output = %q, want the data dir line after listen %q", out, want)
	}
}

// TestRelayStatusDoesNotContactTheBroker checks that the relay status reads the
// relay only and never the Broker.
func TestRelayStatusDoesNotContactTheBroker(t *testing.T) {
	setServiceSeams(t,
		func(level service.Level) (service.Options, error) {
			return service.Options{Level: level}, nil
		},
		nil,
		nil,
	)
	setDescribeRelaySeam(t, func(service.Options) (service.RelayView, error) {
		return service.RelayView{Condition: service.RelayStarting}, nil
	})

	stub := &termcmdStub{}
	a, stdout, stderr := newTermcmdApp(stub)
	if got := a.runRelay(context.Background(), []string{"status"}); got != exitOK {
		t.Fatalf("peers-relay status = %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	if stub.statusCalls != 0 {
		t.Fatalf("runStatus called %d times, want 0", stub.statusCalls)
	}
	if !strings.Contains(stdout.String(), "Relay service, user level") {
		t.Fatalf("stdout = %q, want the relay header", stdout.String())
	}
}

// TestRelayStatusReadsRecordsInEachState checks the output and exit code of
// records read from files through the real ReadStatus hook: an off deployment
// mode, a holding relay, a stale record and a missing record.
func TestRelayStatusReadsRecordsInEachState(t *testing.T) {
	const statusFile = "/run/peers/relay-status.json"

	t.Run("off mode", func(t *testing.T) {
		root := t.TempDir()
		writeRelayStatusRecord(t, root, statusFile, func(r *relay.Status) {
			r.TLS = "off"
			r.SelfSignedNotAfter = nil
		})
		out, code := runRelayStatusFile(t, root, statusFile)
		if code != exitOK {
			t.Fatalf("run(peers-relay status) = %d, want %d", code, exitOK)
		}
		if want := "  tls:          off\n"; !strings.Contains(out, want) {
			t.Errorf("stdout = %q, want a line %q", out, want)
		}
	})

	t.Run("holding", func(t *testing.T) {
		root := t.TempDir()
		writeRelayStatusRecord(t, root, statusFile, func(r *relay.Status) {
			r.Listen = ""
			r.Address = ""
		})
		out, code := runRelayStatusFile(t, root, statusFile)
		if code != exitFailure {
			t.Fatalf("run(peers-relay status) = %d, want %d", code, exitFailure)
		}
		if want := fmt.Sprintf("state:        running (pid %d), not serving\n", os.Getpid()); !strings.Contains(out, want) {
			t.Errorf("stdout = %q, want a line %q", out, want)
		}
	})

	t.Run("stale record", func(t *testing.T) {
		root := t.TempDir()
		writeRelayStatusRecord(t, root, statusFile, func(r *relay.Status) {
			r.UpdatedAt = time.Now().Add(-30 * time.Second)
		})
		out, code := runRelayStatusFile(t, root, statusFile)
		if code != exitOK {
			t.Fatalf("run(peers-relay status) = %d, want %d", code, exitOK)
		}
		if want := "  note:         the relay has not updated its status since "; !strings.Contains(out, want) {
			t.Errorf("stdout = %q, want a line %q", out, want)
		}
	})

	t.Run("missing", func(t *testing.T) {
		root := t.TempDir()
		out, code := runRelayStatusFile(t, root, statusFile)
		if code != exitOK {
			t.Fatalf("run(peers-relay status) = %d, want %d", code, exitOK)
		}
		if want := "  state:        starting\n"; !strings.Contains(out, want) {
			t.Errorf("stdout = %q, want a line %q", out, want)
		}
	})
}

// TestRelayStatusDefaultPortAddress checks that the address line drops :443 and
// that the listen line keeps the bound address.
func TestRelayStatusDefaultPortAddress(t *testing.T) {
	record := relayStatusRecord()
	record.Address = "relay.example.com:443"
	var buf bytes.Buffer
	a := &app{stdout: &buf}
	a.printRelayServiceStatus(service.RelayView{Condition: service.RelayRunning, PID: 4242, Record: record}, service.LevelUser)
	out := buf.String()
	if !strings.Contains(out, "  address:      relay.example.com\n") {
		t.Errorf("stdout = %q, want the address line with the host alone", out)
	}
	if strings.Contains(out, "relay.example.com:443") {
		t.Errorf("stdout = %q, want the address line without the port", out)
	}
	if !strings.Contains(out, "  listen:       "+record.Listen+"\n") {
		t.Errorf("stdout = %q, want the listen line with %q", out, record.Listen)
	}
}
