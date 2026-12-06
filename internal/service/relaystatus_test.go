package service

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

func relayPathsForTest(int) RelayPaths {
	return RelayPaths{StatusFile: "/run/peers/relay-status.json"}
}

func relayRecordReader(record RelayStatus, err error) func(string) (RelayStatus, error) {
	return func(string) (RelayStatus, error) { return record, err }
}

func exitedPID(t *testing.T) int {
	t.Helper()
	cmd := exec.Command("sh", "-c", "exit 0")
	if err := cmd.Start(); err != nil {
		t.Fatalf("start child: %v", err)
	}
	pid := cmd.Process.Pid
	if err := cmd.Wait(); err != nil {
		t.Fatalf("wait child: %v", err)
	}
	return pid
}

func relayLevelName(system bool) string {
	if system {
		return "system"
	}
	return "user"
}

// TestRelayReady checks the relay readiness probe for a missing record, an
// unreadable one, a record of another process, a record of a dead main process
// and a record of a live main process.
func TestRelayReady(t *testing.T) {
	livePID := os.Getpid()
	deadPID := exitedPID(t)
	record := RelayStatus{PID: livePID, Version: "0.8.0"}

	cases := []struct {
		name      string
		record    RelayStatus
		readErr   error
		mainPID   int
		wantReady bool
		wantErr   []string
	}{
		{
			name:    "missing record",
			readErr: &fs.PathError{Op: "open", Path: "status", Err: fs.ErrNotExist},
			mainPID: livePID,
		},
		{
			name:    "unreadable record",
			readErr: &fs.PathError{Op: "open", Path: "status", Err: fs.ErrPermission},
			mainPID: livePID,
			wantErr: []string{"cannot read the relay status record", "permission denied"},
		},
		{
			name:    "another process",
			record:  RelayStatus{PID: livePID},
			mainPID: livePID + 1,
		},
		{
			name:    "dead main process",
			record:  RelayStatus{PID: deadPID},
			mainPID: deadPID,
		},
		{
			name:      "live main process",
			record:    record,
			mainPID:   livePID,
			wantReady: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := baseOptions(t)
			opts.Kind = KindRelay
			var gotPath string
			opts.Relay = RelayHooks{
				Paths: relayPathsForTest,
				ReadStatus: func(path string) (RelayStatus, error) {
					gotPath = path
					if tc.readErr != nil {
						return RelayStatus{}, tc.readErr
					}
					return tc.record, nil
				},
			}

			state, err := RelayReady(opts)(context.Background(), tc.mainPID)
			if len(tc.wantErr) > 0 {
				if err == nil {
					t.Fatalf("RelayReady error = nil, want %v", tc.wantErr)
				}
				for _, want := range tc.wantErr {
					if !strings.Contains(err.Error(), want) {
						t.Errorf("error %q does not contain %q", err, want)
					}
				}
			} else if err != nil {
				t.Fatalf("RelayReady: %v", err)
			}
			if state.Ready != tc.wantReady {
				t.Errorf("Ready = %v, want %v", state.Ready, tc.wantReady)
			}
			if state.Degraded != nil {
				t.Errorf("Degraded = %+v, want nil for the relay", *state.Degraded)
			}
			if want := rooted(opts, "/run/peers/relay-status.json"); gotPath != want {
				t.Errorf("ReadStatus path = %q, want %q", gotPath, want)
			}
		})
	}
}

// TestDescribeRelayNilHooks checks that describing a running relay without its
// status hooks is an error naming the hook, not a panic.
func TestDescribeRelayNilHooks(t *testing.T) {
	opts := linuxRelayOptions(t, false, strconv.Itoa(os.Getpid()))
	writeInstalledUnit(t, opts)
	opts.Relay = RelayHooks{}

	_, err := DescribeRelay(opts)
	if err == nil {
		t.Fatal("DescribeRelay succeeded without the relay hooks")
	}
	if !strings.Contains(err.Error(), "Paths") {
		t.Errorf("error = %q, want it to name the Paths hook", err)
	}
}

func linuxRelayOptions(t *testing.T, system bool, mainPID string) Options {
	t.Helper()
	opts := baseOptions(t)
	opts.Kind = KindRelay
	if system {
		opts.Level = LevelSystem
		opts.EUID = 0
		opts.UID = 0
	}
	opts.Run = func(name string, args ...string) ([]byte, error) {
		if name == "systemctl" && slices.Contains(args, "--property") {
			if mainPID == "" {
				return nil, errors.New("systemctl show failed")
			}
			return []byte(mainPID + "\n"), nil
		}
		return nil, errors.New("unit is not enabled")
	}
	opts.Relay = RelayHooks{
		Paths:      relayPathsForTest,
		ReadStatus: relayRecordReader(RelayStatus{}, fs.ErrNotExist),
	}
	return opts
}

// TestDescribeRelayLinux checks every relay condition at both levels on Linux.
func TestDescribeRelayLinux(t *testing.T) {
	livePID := os.Getpid()
	deadPID := exitedPID(t)
	record := relayStatusRecord(t, livePID)

	for _, system := range []bool{false, true} {
		t.Run(relayLevelName(system), func(t *testing.T) {
			t.Run("not installed", func(t *testing.T) {
				opts := linuxRelayOptions(t, system, "")
				view, err := DescribeRelay(opts)
				if err != nil {
					t.Fatalf("DescribeRelay: %v", err)
				}
				if view.Condition != RelayNotInstalled {
					t.Errorf("Condition = %v, want RelayNotInstalled", view.Condition)
				}
			})

			t.Run("stopped", func(t *testing.T) {
				opts := linuxRelayOptions(t, system, "0")
				writeInstalledUnit(t, opts)
				view, err := DescribeRelay(opts)
				if err != nil {
					t.Fatalf("DescribeRelay: %v", err)
				}
				if view.Condition != RelayNotRunning {
					t.Errorf("Condition = %v, want RelayNotRunning", view.Condition)
				}
			})

			t.Run("disabled", func(t *testing.T) {
				opts := linuxRelayOptions(t, system, "0")
				writeInstalledUnit(t, opts)
				view, err := DescribeRelay(opts)
				if err != nil {
					t.Fatalf("DescribeRelay: %v", err)
				}
				if view.Condition != RelayNotRunning {
					t.Errorf("Condition = %v, want RelayNotRunning", view.Condition)
				}
			})

			t.Run("starting without a record", func(t *testing.T) {
				opts := linuxRelayOptions(t, system, strconv.Itoa(livePID))
				writeInstalledUnit(t, opts)
				view, err := DescribeRelay(opts)
				if err != nil {
					t.Fatalf("DescribeRelay: %v", err)
				}
				if view.Condition != RelayStarting || view.PID != livePID {
					t.Errorf("view = %+v, want RelayStarting at pid %d", view, livePID)
				}
			})

			t.Run("starting with another process's record", func(t *testing.T) {
				opts := linuxRelayOptions(t, system, strconv.Itoa(livePID))
				writeInstalledUnit(t, opts)
				opts.Relay.ReadStatus = relayRecordReader(RelayStatus{PID: livePID + 1}, nil)
				view, err := DescribeRelay(opts)
				if err != nil {
					t.Fatalf("DescribeRelay: %v", err)
				}
				if view.Condition != RelayStarting || view.PID != livePID {
					t.Errorf("view = %+v, want RelayStarting at pid %d", view, livePID)
				}
			})

			t.Run("starting with a dead process's record", func(t *testing.T) {
				opts := linuxRelayOptions(t, system, strconv.Itoa(deadPID))
				writeInstalledUnit(t, opts)
				opts.Relay.ReadStatus = relayRecordReader(RelayStatus{PID: deadPID}, nil)
				view, err := DescribeRelay(opts)
				if err != nil {
					t.Fatalf("DescribeRelay: %v", err)
				}
				if view.Condition != RelayStarting || view.PID != deadPID {
					t.Errorf("view = %+v, want RelayStarting at pid %d", view, deadPID)
				}
			})

			t.Run("running", func(t *testing.T) {
				opts := linuxRelayOptions(t, system, strconv.Itoa(livePID))
				writeInstalledUnit(t, opts)
				opts.Now = func() time.Time { return record.UpdatedAt.Add(5 * time.Second) }
				opts.Relay.ReadStatus = relayRecordReader(record, nil)
				view, err := DescribeRelay(opts)
				if err != nil {
					t.Fatalf("DescribeRelay: %v", err)
				}
				if view.Condition != RelayRunning || view.PID != livePID {
					t.Fatalf("view = %+v, want RelayRunning at pid %d", view, livePID)
				}
				if !reflect.DeepEqual(view.Record, record) {
					t.Errorf("Record = %+v, want %+v", view.Record, record)
				}
				if view.Stale {
					t.Errorf("Stale = true for a record updated 5 seconds ago")
				}
			})

			t.Run("stale boundary", func(t *testing.T) {
				for _, tc := range []struct {
					name string
					ago  time.Duration
					want bool
				}{
					{"29 seconds", 29 * time.Second, false},
					{"exactly 30 seconds", 30 * time.Second, false},
					{"over 30 seconds", 30*time.Second + time.Nanosecond, true},
					{"31 seconds", 31 * time.Second, true},
				} {
					t.Run(tc.name, func(t *testing.T) {
						opts := linuxRelayOptions(t, system, strconv.Itoa(livePID))
						writeInstalledUnit(t, opts)
						opts.Now = func() time.Time { return record.UpdatedAt.Add(tc.ago) }
						opts.Relay.ReadStatus = relayRecordReader(record, nil)
						view, err := DescribeRelay(opts)
						if err != nil {
							t.Fatalf("DescribeRelay: %v", err)
						}
						if view.Stale != tc.want {
							t.Errorf("Stale = %v, want %v for a record %v old", view.Stale, tc.want, tc.ago)
						}
					})
				}
			})
		})
	}

	t.Run("user level with a system-level relay", func(t *testing.T) {
		opts := linuxRelayOptions(t, false, "")
		systemOpts := opts
		systemOpts.Level = LevelSystem
		systemOpts.EUID = 0
		systemOpts.UID = 0
		writeInstalledUnit(t, systemOpts)

		view, err := DescribeRelay(opts)
		var notInstalled *NotInstalledError
		if !errors.As(err, &notInstalled) {
			t.Fatalf("DescribeRelay = %+v, %v, want a *NotInstalledError", view, err)
		}
		if notInstalled.Command != "status" || notInstalled.Kind != KindRelay || notInstalled.Level != LevelUser || !notInstalled.AtSystemLevel {
			t.Errorf("NotInstalledError = %+v, want status/relay/user with AtSystemLevel", notInstalled)
		}
		const want = "no relay service is installed at the user level, but one is installed at the system level; run it with sudo: sudo peers service status --relay"
		if got := err.Error(); got != want {
			t.Errorf("error = %q, want %q", got, want)
		}
	})

	t.Run("service manager failure", func(t *testing.T) {
		opts := linuxRelayOptions(t, false, strconv.Itoa(os.Getpid()))
		writeInstalledUnit(t, opts)
		opts.Run = func(name string, args ...string) ([]byte, error) {
			if slices.Contains(args, "--property") {
				return []byte("show failed"), errors.New("exit status 1")
			}
			return nil, errors.New("unit is not enabled")
		}

		_, err := DescribeRelay(opts)
		if err == nil || !strings.Contains(err.Error(), "cannot show the relay service status") {
			t.Fatalf("DescribeRelay error = %v, want it to name the command", err)
		}
		if !strings.Contains(err.Error(), "systemctl --user show") {
			t.Errorf("error = %q, want it to name the systemctl query", err)
		}
	})

	t.Run("unsupported platform", func(t *testing.T) {
		opts := linuxRelayOptions(t, false, "")
		opts.GOOS = "freebsd"
		if _, err := DescribeRelay(opts); err == nil || !strings.Contains(err.Error(), "cannot show the relay service status") {
			t.Errorf("DescribeRelay error = %v, want it to name the command", err)
		}
	})
}

func describeDarwinRelayOptions(t *testing.T, system bool) (Options, *darwinFake) {
	t.Helper()
	opts := baseOptions(t)
	opts.Kind = KindRelay
	opts.GOOS = "darwin"
	opts.Home = "/Users/alice"
	opts.UID = 501
	opts.EUID = 501
	if system {
		opts.Level = LevelSystem
		opts.EUID = 0
		opts.UID = 0
	}
	fake := &darwinFake{t: t, label: RelayLabel, unloadedAt: -1}
	opts.Run = fake.run
	opts.Relay = RelayHooks{
		Paths:      relayPathsForTest,
		ReadStatus: relayRecordReader(RelayStatus{}, fs.ErrNotExist),
	}
	return opts, fake
}

// TestDescribeRelayDarwin checks every relay condition at both levels on macOS.
func TestDescribeRelayDarwin(t *testing.T) {
	livePID := os.Getpid()
	record := relayStatusRecord(t, livePID)

	for _, system := range []bool{false, true} {
		t.Run(relayLevelName(system), func(t *testing.T) {
			t.Run("not installed", func(t *testing.T) {
				opts, _ := describeDarwinRelayOptions(t, system)
				view, err := DescribeRelay(opts)
				if err != nil {
					t.Fatalf("DescribeRelay: %v", err)
				}
				if view.Condition != RelayNotInstalled {
					t.Errorf("Condition = %v, want RelayNotInstalled", view.Condition)
				}
			})

			t.Run("stopped or disabled", func(t *testing.T) {
				opts, _ := describeDarwinRelayOptions(t, system)
				writeInstalledUnit(t, opts)
				view, err := DescribeRelay(opts)
				if err != nil {
					t.Fatalf("DescribeRelay: %v", err)
				}
				if view.Condition != RelayNotRunning {
					t.Errorf("Condition = %v, want RelayNotRunning", view.Condition)
				}
			})

			t.Run("starting without a record", func(t *testing.T) {
				opts, fake := describeDarwinRelayOptions(t, system)
				writeInstalledUnit(t, opts)
				fake.loaded = true
				fake.pid = livePID
				view, err := DescribeRelay(opts)
				if err != nil {
					t.Fatalf("DescribeRelay: %v", err)
				}
				if view.Condition != RelayStarting || view.PID != livePID {
					t.Errorf("view = %+v, want RelayStarting at pid %d", view, livePID)
				}
			})

			t.Run("starting with another process's record", func(t *testing.T) {
				opts, fake := describeDarwinRelayOptions(t, system)
				writeInstalledUnit(t, opts)
				fake.loaded = true
				fake.pid = livePID
				opts.Relay.ReadStatus = relayRecordReader(RelayStatus{PID: livePID + 1}, nil)
				view, err := DescribeRelay(opts)
				if err != nil {
					t.Fatalf("DescribeRelay: %v", err)
				}
				if view.Condition != RelayStarting || view.PID != livePID {
					t.Errorf("view = %+v, want RelayStarting at pid %d", view, livePID)
				}
			})

			t.Run("running", func(t *testing.T) {
				opts, fake := describeDarwinRelayOptions(t, system)
				writeInstalledUnit(t, opts)
				fake.loaded = true
				fake.pid = livePID
				opts.Now = func() time.Time { return record.UpdatedAt.Add(5 * time.Second) }
				opts.Relay.ReadStatus = relayRecordReader(record, nil)
				view, err := DescribeRelay(opts)
				if err != nil {
					t.Fatalf("DescribeRelay: %v", err)
				}
				if view.Condition != RelayRunning || view.PID != livePID {
					t.Fatalf("view = %+v, want RelayRunning at pid %d", view, livePID)
				}
				if !reflect.DeepEqual(view.Record, record) {
					t.Errorf("Record = %+v, want %+v", view.Record, record)
				}
				if view.Stale {
					t.Errorf("Stale = true for a record updated 5 seconds ago")
				}
			})

			t.Run("stale", func(t *testing.T) {
				opts, fake := describeDarwinRelayOptions(t, system)
				writeInstalledUnit(t, opts)
				fake.loaded = true
				fake.pid = livePID
				opts.Now = func() time.Time { return record.UpdatedAt.Add(31 * time.Second) }
				opts.Relay.ReadStatus = relayRecordReader(record, nil)
				view, err := DescribeRelay(opts)
				if err != nil {
					t.Fatalf("DescribeRelay: %v", err)
				}
				if !view.Stale {
					t.Errorf("Stale = false for a record 31 seconds old")
				}
			})
		})
	}

	t.Run("user level with a system-level relay", func(t *testing.T) {
		opts, _ := describeDarwinRelayOptions(t, false)
		systemOpts := opts
		systemOpts.Level = LevelSystem
		systemOpts.EUID = 0
		systemOpts.UID = 0
		writeInstalledUnit(t, systemOpts)

		view, err := DescribeRelay(opts)
		var notInstalled *NotInstalledError
		if !errors.As(err, &notInstalled) {
			t.Fatalf("DescribeRelay = %+v, %v, want a *NotInstalledError", view, err)
		}
		if notInstalled.Command != "status" || notInstalled.Kind != KindRelay || notInstalled.Level != LevelUser || !notInstalled.AtSystemLevel {
			t.Errorf("NotInstalledError = %+v, want status/relay/user with AtSystemLevel", notInstalled)
		}
	})
}

// TestDescribeRelayHoldingAndUnreadable checks the holding and unreadable-record
// conditions, both read from the level's path.
func TestDescribeRelayHoldingAndUnreadable(t *testing.T) {
	livePID := os.Getpid()
	holding := relayStatusRecord(t, livePID)
	holding.Listen = ""

	t.Run("holding", func(t *testing.T) {
		opts := linuxRelayOptions(t, false, strconv.Itoa(livePID))
		writeInstalledUnit(t, opts)
		opts.Now = func() time.Time { return holding.UpdatedAt.Add(5 * time.Second) }
		opts.Relay.ReadStatus = relayRecordReader(holding, nil)
		view, err := DescribeRelay(opts)
		if err != nil {
			t.Fatalf("DescribeRelay: %v", err)
		}
		if view.Condition != RelayHolding || view.PID != livePID {
			t.Fatalf("view = %+v, want RelayHolding at pid %d", view, livePID)
		}
		if !reflect.DeepEqual(view.Record, holding) {
			t.Errorf("Record = %+v, want %+v", view.Record, holding)
		}
		if view.Stale {
			t.Errorf("Stale = true for a holding record updated 5 seconds ago")
		}
	})

	t.Run("holding and stale", func(t *testing.T) {
		opts := linuxRelayOptions(t, false, strconv.Itoa(livePID))
		writeInstalledUnit(t, opts)
		opts.Now = func() time.Time { return holding.UpdatedAt.Add(31 * time.Second) }
		opts.Relay.ReadStatus = relayRecordReader(holding, nil)
		view, err := DescribeRelay(opts)
		if err != nil {
			t.Fatalf("DescribeRelay: %v", err)
		}
		if view.Condition != RelayHolding {
			t.Fatalf("Condition = %v, want RelayHolding", view.Condition)
		}
		if !view.Stale {
			t.Errorf("Stale = false for a holding record 31 seconds old")
		}
	})

	t.Run("unreadable record", func(t *testing.T) {
		opts := linuxRelayOptions(t, false, strconv.Itoa(livePID))
		writeInstalledUnit(t, opts)
		refused := &fs.PathError{Op: "open", Path: "/run/peers/relay-status.json", Err: fs.ErrPermission}
		opts.Relay.ReadStatus = relayRecordReader(RelayStatus{}, refused)
		view, err := DescribeRelay(opts)
		if err != nil {
			t.Fatalf("DescribeRelay: %v", err)
		}
		if view.Condition != RelayRecordUnreadable || view.PID != livePID {
			t.Fatalf("view = %+v, want RelayRecordUnreadable at pid %d", view, livePID)
		}
		if view.ReadError == nil || !strings.Contains(view.ReadError.Error(), "permission denied") {
			t.Errorf("ReadError = %v, want the reader's refusal", view.ReadError)
		}
	})
}

func relayStatusRecord(t *testing.T, pid int) RelayStatus {
	t.Helper()
	return RelayStatus{
		PID:                    pid,
		Version:                "0.8.0",
		AvailableVersion:       "0.8.1",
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
