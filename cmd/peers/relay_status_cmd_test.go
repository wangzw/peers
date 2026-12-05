package main

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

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
		PID:                    4242,
		Version:                "0.8.0",
		Listen:                 ":17444",
		StartedAt:              time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC),
		UpdatedAt:              time.Date(2026, 12, 3, 10, 5, 0, 0, time.UTC),
		CertificateNotAfter:    time.Date(2027, 3, 3, 0, 0, 0, 0, time.UTC),
		CertificateFingerprint: "SHA256:abc",
		Users:                  2,
		Keys:                   3,
		Registrations:          4,
		RelayedConnections:     5,
		ThrottledConnections:   6,
	}
}

// TestRelayStatusMapsKindAndLevel checks that service status --relay reaches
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
			if got := a.run(context.Background(), []string{"service", "status", "--relay"}); got != exitOK {
				t.Fatalf("run(service status --relay) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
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
		"  listen:       :17444\n" +
		"  certificate:  SHA256:abc (expires 2027-03-03T00:00:00Z)\n" +
		"  started:      2026-12-03T10:00:00Z\n" +
		"  users:        2 (3 API keys)\n" +
		"  registrations: 4\n" +
		"  relayed connections: 5 (6 held to a bandwidth limit)\n"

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
				"  listen:       :17444\n" +
				"  certificate:  SHA256:abc (expires 2027-03-03T00:00:00Z)\n" +
				"  started:      2026-12-03T10:00:00Z\n" +
				"  users:        2 (3 API keys)\n" +
				"  registrations: 4\n" +
				"  relayed connections: 5 (6 held to a bandwidth limit)\n" +
				"\n" +
				"Update: 0.9.0 available (running 0.8.0); run peers update\n",
			wantOut: exitOK,
		},
		{
			name: "system running with an update",
			euid: 0,
			view: service.RelayView{Condition: service.RelayRunning, PID: 4242, Record: stale},
			want: "Relay service, system level\n" +
				"  state:        running (pid 4242)\n" +
				"  version:      peers 0.8.0\n" +
				"  listen:       :17444\n" +
				"  certificate:  SHA256:abc (expires 2027-03-03T00:00:00Z)\n" +
				"  started:      2026-12-03T10:00:00Z\n" +
				"  users:        2 (3 API keys)\n" +
				"  registrations: 4\n" +
				"  relayed connections: 5 (6 held to a bandwidth limit)\n" +
				"\n" +
				"Update: 0.9.0 available (running 0.8.0); run sudo peers update\n",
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
			if got := a.run(context.Background(), []string{"service", "status", "--relay"}); got != tc.wantOut {
				t.Fatalf("run(service status --relay) = %d, want %d (stderr %q)", got, tc.wantOut, stderr.String())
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

// TestRelayStatusPrintsUsersWatchWarning checks the Warnings block of a failed
// users watch and its absence for a working or absent value.
func TestRelayStatusPrintsUsersWatchWarning(t *testing.T) {
	block := "Relay service, user level\n" +
		"  state:        running (pid 4242)\n" +
		"  version:      peers 0.8.0\n" +
		"  listen:       :17444\n" +
		"  certificate:  SHA256:abc (expires 2027-03-03T00:00:00Z)\n" +
		"  started:      2026-12-03T10:00:00Z\n" +
		"  users:        2 (3 API keys)\n" +
		"  registrations: 4\n" +
		"  relayed connections: 5 (6 held to a bandwidth limit)\n"
	failedSince := time.Date(2026, 12, 3, 10, 4, 0, 0, time.UTC)
	cases := []struct {
		name  string
		watch string
		want  string
	}{
		{
			name:  "failed",
			watch: "failed: injected by the test",
			want: block + "\n" +
				"Warnings:\n" +
				"  watching the users and keys file has failed since 2026-12-03T10:04:00Z: injected by the test; the relay reads the file every 2 seconds\n",
		},
		{name: "ok", watch: "ok", want: block},
		{name: "absent", watch: "", want: block},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			record := relayStatusRecord()
			record.UsersWatch = tc.watch
			record.UsersWatchFailedSince = failedSince
			setServiceSeams(t,
				func(level service.Level) (service.Options, error) { return service.Options{Level: level}, nil },
				nil, nil)
			setDescribeRelaySeam(t, func(service.Options) (service.RelayView, error) {
				return service.RelayView{Condition: service.RelayRunning, PID: 4242, Record: record}, nil
			})
			a, stdout, stderr, stub := newDispatchApp("dev")
			stub.euid = func() int { return 1000 }
			if got := a.run(context.Background(), []string{"service", "status", "--relay"}); got != exitOK {
				t.Fatalf("run(service status --relay) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
			}
			if stdout.String() != tc.want {
				t.Fatalf("stdout = %q, want %q", stdout.String(), tc.want)
			}
		})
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
			want: "Relay service, user level\n  state:        not running; start it with peers service start --relay\n",
			code: exitFailure,
		},
		{
			name: "system not running",
			euid: 0,
			view: service.RelayView{Condition: service.RelayNotRunning},
			want: "Relay service, system level\n  state:        not running; start it with sudo peers service start --relay\n",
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
			if got := a.run(context.Background(), []string{"service", "status", "--relay"}); got != tc.code {
				t.Fatalf("run(service status --relay) = %d, want %d (stderr %q)", got, tc.code, stderr.String())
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
			want: "No relay service is installed at the user level; install one with peers service install --relay.\n",
		},
		{
			name: "system level",
			euid: 0,
			want: "No relay service is installed at the system level; install one with sudo peers service install --relay.\n",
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
			if got := a.run(context.Background(), []string{"service", "status", "--relay"}); got != exitFailure {
				t.Fatalf("run(service status --relay) = %d, want %d", got, exitFailure)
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
	if got := a.run(context.Background(), []string{"service", "status", "--relay"}); got != exitFailure {
		t.Fatalf("run(service status --relay) = %d, want %d", got, exitFailure)
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout = %q, want empty", stdout.String())
	}
	want := "peers service status: no relay service is installed at the user level, but one is installed at the system level; run it with sudo: sudo peers service status --relay\n"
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
	if got := a.run(context.Background(), []string{"service", "status", "--relay"}); got != exitFailure {
		t.Fatalf("run(service status --relay) = %d, want %d", got, exitFailure)
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout = %q, want empty", stdout.String())
	}
	if want := "peers service status: cannot read the relay status record: permission denied\n"; stderr.String() != want {
		t.Fatalf("stderr = %q, want %q", stderr.String(), want)
	}
}

// TestRelayStatusDoesNotContactTheBroker checks that status --relay reads the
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
	if got := runService(a, "status", "--relay"); got != exitOK {
		t.Fatalf("service status --relay = %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	if stub.statusCalls != 0 {
		t.Fatalf("runStatus called %d times, want 0", stub.statusCalls)
	}
	if !strings.Contains(stdout.String(), "Relay service, user level") {
		t.Fatalf("stdout = %q, want the relay header", stdout.String())
	}
}
