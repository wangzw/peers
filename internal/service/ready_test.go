package service

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
)

// TestBrokerReady checks the Broker probe's answers for an absent Broker, a
// foreign one, a ready one, a degraded one and a status read failure.
func TestBrokerReady(t *testing.T) {
	degraded := DegradedState{Level: DegradedLocalOnly, Step: "listen", Reason: "address already in use", Fix: "change broker.listen"}
	answering := func(pid int) func(string) (int, bool) {
		return func(string) (int, bool) { return pid, true }
	}
	notAnswering := func(string) (int, bool) { return 0, false }

	cases := []struct {
		name            string
		probe           func(string) (int, bool)
		status          func(string) (DegradedState, bool, error)
		mainPID         int
		want            ReadyState
		wantErr         []string
		wantStatusCalls int
	}{
		{
			name:    "socket does not answer",
			probe:   notAnswering,
			status:  func(string) (DegradedState, bool, error) { return DegradedState{}, false, errors.New("unused") },
			mainPID: 4242,
			want:    ReadyState{},
		},
		{
			name:    "another process answers",
			probe:   answering(6666),
			status:  func(string) (DegradedState, bool, error) { return DegradedState{}, false, errors.New("unused") },
			mainPID: 4242,
			wantErr: []string{"not the service's process", "service pid 4242", "socket peer pid 6666", "stop it"},
		},
		{
			name:    "service pid zero",
			probe:   answering(6666),
			status:  func(string) (DegradedState, bool, error) { return DegradedState{}, false, errors.New("unused") },
			mainPID: 0,
			wantErr: []string{"not the service's process", "service pid 0", "socket peer pid 6666"},
		},
		{
			name:            "ready",
			probe:           answering(4242),
			status:          func(string) (DegradedState, bool, error) { return DegradedState{}, false, nil },
			mainPID:         4242,
			want:            ReadyState{Ready: true},
			wantStatusCalls: 1,
		},
		{
			name:            "degraded",
			probe:           answering(4242),
			status:          func(string) (DegradedState, bool, error) { return degraded, true, nil },
			mainPID:         4242,
			want:            ReadyState{Ready: true, Degraded: &degraded},
			wantStatusCalls: 1,
		},
		{
			name:  "status fails",
			probe: answering(4242),
			status: func(string) (DegradedState, bool, error) {
				return DegradedState{}, false, errors.New("connection reset")
			},
			mainPID:         4242,
			wantErr:         []string{"cannot read the status of the running service", "connection reset"},
			wantStatusCalls: 1,
		},
		{
			name:    "no status probe",
			probe:   answering(4242),
			status:  nil,
			mainPID: 4242,
			wantErr: []string{"no Broker status probe was given"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := baseOptions(t)
			opts.Probe = tc.probe
			statusCalls := 0
			var status func(string) (DegradedState, bool, error)
			if tc.status != nil {
				status = func(path string) (DegradedState, bool, error) {
					statusCalls++
					if want := localSocketPath(opts); path != want {
						t.Errorf("status path = %q, want %q", path, want)
					}
					return tc.status(path)
				}
			}
			ready := BrokerReady(opts, status)

			state, err := ready(context.Background(), tc.mainPID)
			if len(tc.wantErr) > 0 {
				if err == nil {
					t.Fatalf("BrokerReady error = nil, want %v", tc.wantErr)
				}
				for _, want := range tc.wantErr {
					if !strings.Contains(err.Error(), want) {
						t.Errorf("error %q does not contain %q", err, want)
					}
				}
			} else if err != nil {
				t.Fatalf("BrokerReady: %v", err)
			}
			if state.Ready != tc.want.Ready {
				t.Errorf("Ready = %v, want %v", state.Ready, tc.want.Ready)
			}
			switch {
			case tc.want.Degraded == nil && state.Degraded != nil:
				t.Errorf("Degraded = %+v, want nil", *state.Degraded)
			case tc.want.Degraded != nil && (state.Degraded == nil || *state.Degraded != *tc.want.Degraded):
				t.Errorf("Degraded = %+v, want %+v", state.Degraded, *tc.want.Degraded)
			}
			if statusCalls != tc.wantStatusCalls {
				t.Errorf("status calls = %d, want %d", statusCalls, tc.wantStatusCalls)
			}
		})
	}
}

// TestWaitReadyReturnsAtOnce checks that a probe reporting ready ends the wait
// on the first poll.
func TestWaitReadyReturnsAtOnce(t *testing.T) {
	opts := baseOptions(t)
	opts.Run = func(name string, args ...string) ([]byte, error) {
		if slices.Contains(args, "--property") {
			return []byte("4242\n"), nil
		}
		return nil, nil
	}
	opts.Ready = func(context.Context, int) (ReadyState, error) { return ReadyState{Ready: true}, nil }

	state, err := waitReady(opts, "", time.Now())
	if err != nil {
		t.Fatalf("waitReady: %v", err)
	}
	if !state.Ready {
		t.Errorf("ReadyState = %+v, want ready", state)
	}
}

// TestWaitReadyPollsUntilReady checks that an unanswered probe is asked again
// until it reports ready.
func TestWaitReadyPollsUntilReady(t *testing.T) {
	opts := baseOptions(t)
	opts.ReadyTimeout = 500 * time.Millisecond
	opts.Run = func(name string, args ...string) ([]byte, error) {
		if slices.Contains(args, "--property") {
			return []byte("4242\n"), nil
		}
		return nil, nil
	}
	calls := 0
	opts.Ready = func(context.Context, int) (ReadyState, error) {
		calls++
		if calls < 2 {
			return ReadyState{}, nil
		}
		return ReadyState{Ready: true}, nil
	}

	if _, err := waitReady(opts, "", time.Now()); err != nil {
		t.Fatalf("waitReady: %v", err)
	}
	if calls < 2 {
		t.Errorf("Ready calls = %d, want the wait to poll again", calls)
	}
}

// TestWaitReadyReportsTheLastProbeError checks that a probe error is retried
// and reported with the run log hint when the bound passes.
func TestWaitReadyReportsTheLastProbeError(t *testing.T) {
	opts := baseOptions(t)
	opts.ReadyTimeout = 20 * time.Millisecond
	opts.Run = func(name string, args ...string) ([]byte, error) {
		if slices.Contains(args, "--property") {
			return []byte("4242\n"), nil
		}
		return nil, nil
	}
	opts.Ready = func(context.Context, int) (ReadyState, error) {
		return ReadyState{}, errors.New("connection reset")
	}

	_, err := waitReady(opts, "", time.Now())
	if err == nil {
		t.Fatal("waitReady succeeded although the probe kept failing")
	}
	want := "connection reset; check the service log: journalctl --user -u peers.service"
	if !strings.Contains(err.Error(), want) {
		t.Errorf("error = %q, want it to contain %q", err, want)
	}
}

// TestWaitReadyCallsReadyOnlyForAReportedMainPID checks that the probe is not
// called before the service manager reports a main process.
func TestWaitReadyCallsReadyOnlyForAReportedMainPID(t *testing.T) {
	opts := baseOptions(t)
	opts.ReadyTimeout = 20 * time.Millisecond
	calls := 0
	opts.Ready = func(context.Context, int) (ReadyState, error) {
		calls++
		return ReadyState{Ready: true}, nil
	}
	opts.Run = func(name string, args ...string) ([]byte, error) {
		if slices.Contains(args, "--property") {
			return []byte("0\n"), nil
		}
		return []byte("ActiveState=failed\nSubState=failed\nExecMainStatus=1\n"), nil
	}

	_, err := waitReady(opts, "", time.Now())
	if err == nil {
		t.Fatal("waitReady succeeded although the service manager reported no main pid")
	}
	if calls != 0 {
		t.Errorf("Ready calls = %d, want none before a main pid is reported", calls)
	}
	if !strings.Contains(err.Error(), "the service manager reports") {
		t.Errorf("error = %q, want the service manager state", err)
	}
}

// TestWaitReadyPassesTheMainPIDAndBoundsTheContext checks that the probe gets
// the service manager's pid and a context bounded by the wait.
func TestWaitReadyPassesTheMainPIDAndBoundsTheContext(t *testing.T) {
	opts := baseOptions(t)
	opts.ReadyTimeout = time.Second
	opts.Run = func(name string, args ...string) ([]byte, error) {
		if slices.Contains(args, "--property") {
			return []byte("4242\n"), nil
		}
		return nil, nil
	}
	var got int
	opts.Ready = func(ctx context.Context, mainPID int) (ReadyState, error) {
		got = mainPID
		if _, ok := ctx.Deadline(); !ok {
			t.Error("Ready context has no deadline")
		}
		return ReadyState{Ready: true}, nil
	}

	if _, err := waitReady(opts, "", time.Now()); err != nil {
		t.Fatalf("waitReady: %v", err)
	}
	if got != 4242 {
		t.Errorf("Ready mainPID = %d, want 4242", got)
	}
}

// TestWaitReadyKeepsTheLastProbeError checks that a probe error survives later
// polls that report nothing, so the timeout names it.
func TestWaitReadyKeepsTheLastProbeError(t *testing.T) {
	opts := baseOptions(t)
	opts.ReadyTimeout = 30 * time.Millisecond
	opts.Run = func(name string, args ...string) ([]byte, error) {
		switch {
		case slices.Contains(args, "--property"):
			return []byte("4242\n"), nil
		case slices.Contains(args, "ActiveState"):
			return []byte("ActiveState=failed\nSubState=failed\nExecMainStatus=1\n"), nil
		}
		return nil, nil
	}
	calls := 0
	opts.Ready = func(context.Context, int) (ReadyState, error) {
		calls++
		if calls == 1 {
			return ReadyState{}, errors.New("connection reset")
		}
		return ReadyState{}, nil
	}

	_, err := waitReady(opts, "", time.Now())
	if err == nil {
		t.Fatal("waitReady succeeded although the probe never reported ready")
	}
	if !strings.Contains(err.Error(), "connection reset") {
		t.Errorf("error = %q, want it to keep the probe's last error", err)
	}
}

// TestWaitReadyDefaultBound checks that an unset ReadyTimeout bounds the probe's
// context by readyBound.
func TestWaitReadyDefaultBound(t *testing.T) {
	opts := baseOptions(t)
	opts.ReadyTimeout = 0
	opts.Run = func(name string, args ...string) ([]byte, error) {
		if slices.Contains(args, "--property") {
			return []byte("4242\n"), nil
		}
		return nil, nil
	}
	var left time.Duration
	opts.Ready = func(ctx context.Context, _ int) (ReadyState, error) {
		deadline, ok := ctx.Deadline()
		if !ok {
			t.Fatal("Ready context has no deadline")
		}
		left = time.Until(deadline)
		return ReadyState{Ready: true}, nil
	}

	if _, err := waitReady(opts, "", time.Now()); err != nil {
		t.Fatalf("waitReady: %v", err)
	}
	if left < readyBound-time.Second || left > readyBound {
		t.Errorf("Ready context deadline is %v away, want about %v", left, readyBound)
	}
}

// TestRelayReadyNilHooks checks that a missing relay hook is an error naming the
// hook, not a panic.
func TestRelayReadyNilHooks(t *testing.T) {
	cases := []struct {
		name  string
		hooks RelayHooks
		want  string
	}{
		{name: "no hooks", want: "the Paths relay hook is not set"},
		{name: "no status reader", hooks: RelayHooks{Paths: relayPathsForTest}, want: "the ReadStatus relay hook is not set"},
		{
			name: "no version 1 files",
			hooks: RelayHooks{
				Paths:      relayPathsForTest,
				ReadStatus: relayRecordReader(RelayStatus{}, fs.ErrNotExist),
			},
			want: "the V1StatusFiles relay hook is not set",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := baseOptions(t)
			opts.Kind = KindRelay
			opts.Relay = tc.hooks

			state, err := RelayReady(opts)(context.Background(), os.Getpid())
			if err == nil {
				t.Fatalf("RelayReady = %+v, nil, want an error naming the %s hook", state, tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error = %q, want it to name the %s hook", err, tc.want)
			}
		})
	}
}

// TestRelayReadyFindsAVersion1Record checks that the readiness probe reads a
// relay holding under a version 1 definition, that the level's record wins over
// it, and that a refused version 1 record is the probe's error.
func TestRelayReadyFindsAVersion1Record(t *testing.T) {
	livePID := os.Getpid()
	const v1Path = "/run/peers/v1-relay-status.json"

	t.Run("record at a version 1 path", func(t *testing.T) {
		opts := baseOptions(t)
		opts.Kind = KindRelay
		var asked string
		opts.Relay = RelayHooks{
			Paths:      relayPathsForTest,
			ReadStatus: relayRecordReader(RelayStatus{}, fs.ErrNotExist),
			V1StatusFiles: func(Level) []V1StatusFile {
				return []V1StatusFile{v1StatusFile(v1Path, RelayStatus{PID: livePID}, nil, &asked)}
			},
		}

		state, err := RelayReady(opts)(context.Background(), livePID)
		if err != nil {
			t.Fatalf("RelayReady: %v", err)
		}
		if !state.Ready {
			t.Errorf("Ready = false, want the version 1 record to describe the main process")
		}
		if want := rooted(opts, v1Path); asked != want {
			t.Errorf("version 1 record read = %q, want %q", asked, want)
		}
	})

	t.Run("level record wins", func(t *testing.T) {
		opts := baseOptions(t)
		opts.Kind = KindRelay
		v1Reads := 0
		opts.Relay = RelayHooks{
			Paths:      relayPathsForTest,
			ReadStatus: relayRecordReader(RelayStatus{PID: livePID}, nil),
			V1StatusFiles: func(Level) []V1StatusFile {
				return []V1StatusFile{{
					Path: v1Path,
					Read: func(string) (RelayStatus, error) {
						v1Reads++
						return RelayStatus{PID: livePID}, nil
					},
				}}
			},
		}

		state, err := RelayReady(opts)(context.Background(), livePID)
		if err != nil {
			t.Fatalf("RelayReady: %v", err)
		}
		if !state.Ready {
			t.Errorf("Ready = false, want the level's record to describe the main process")
		}
		if v1Reads != 0 {
			t.Errorf("version 1 record read %d times, want none once the level's record described the relay", v1Reads)
		}
	})

	t.Run("refused version 1 record", func(t *testing.T) {
		opts := baseOptions(t)
		opts.Kind = KindRelay
		refused := &fs.PathError{Op: "open", Path: v1Path, Err: fs.ErrPermission}
		opts.Relay = RelayHooks{
			Paths:         relayPathsForTest,
			ReadStatus:    relayRecordReader(RelayStatus{}, fs.ErrNotExist),
			V1StatusFiles: func(Level) []V1StatusFile { return []V1StatusFile{v1StatusFile(v1Path, RelayStatus{}, refused, nil)} },
		}

		_, err := RelayReady(opts)(context.Background(), livePID)
		if err == nil {
			t.Fatal("RelayReady succeeded although the version 1 record was refused")
		}
		if !strings.Contains(err.Error(), "cannot read the relay status record") || !strings.Contains(err.Error(), "permission denied") {
			t.Errorf("error = %q, want the reader's refusal", err)
		}
	})
}

// TestWaitReadyReportsTheStartupFailure checks that a timeout with no probe
// answer reports the service's last startup_failed record.
func TestWaitReadyReportsTheStartupFailure(t *testing.T) {
	const reason = "listen tcp :17443: bind: address already in use"
	opts := baseOptions(t)
	opts.ReadyTimeout = 20 * time.Millisecond
	opts.Run = func(name string, args ...string) ([]byte, error) {
		switch {
		case name == "journalctl":
			return []byte(fmt.Sprintf(`{"time":%q,"event":"startup_failed","error":%q}`,
				time.Now().UTC().Format(time.RFC3339Nano), reason)), nil
		case slices.Contains(args, "--property"):
			return []byte("0\n"), nil
		}
		return nil, nil
	}

	_, err := waitReady(opts, "", time.Now())
	if err == nil || !strings.Contains(err.Error(), "startup_failed record says: "+reason) {
		t.Fatalf("waitReady error = %v, want the startup_failed reason", err)
	}
}
