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
	return RelayPaths{StatusFile: "/run/peers-relay/relay-status.json"}
}

func relayRecordReader(record RelayStatus, err error) func(string) (RelayStatus, error) {
	return func(string) (RelayStatus, error) { return record, err }
}

// noV1StatusFiles is the version 1 status files hook of a level without any.
func noV1StatusFiles(Level) []V1StatusFile { return nil }

// v1StatusFile returns a version 1 status file whose reader records the path it
// is given and returns record and err.
func v1StatusFile(path string, record RelayStatus, err error, asked *string) V1StatusFile {
	return V1StatusFile{
		Path: path,
		Read: func(given string) (RelayStatus, error) {
			if asked != nil {
				*asked = given
			}
			return record, err
		},
	}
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
				Paths:         relayPathsForTest,
				V1StatusFiles: noV1StatusFiles,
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
			if want := rooted(opts, "/run/peers-relay/relay-status.json"); gotPath != want {
				t.Errorf("ReadStatus path = %q, want %q", gotPath, want)
			}
		})
	}
}

// TestDescribeRelayNilHooks checks that describing a running relay without a
// status hook is an error naming the hook, not a panic, in the order the hooks
// are needed.
func TestDescribeRelayNilHooks(t *testing.T) {
	cases := []struct {
		name  string
		hooks RelayHooks
		want  string
	}{
		{name: "no hooks", want: "the Paths relay hook is not set"},
		{
			name:  "no status reader",
			hooks: RelayHooks{Paths: relayPathsForTest},
			want:  "the ReadStatus relay hook is not set",
		},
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
			opts := linuxRelayOptions(t, false, strconv.Itoa(os.Getpid()))
			writeInstalledUnit(t, opts)
			opts.Relay = tc.hooks

			_, err := DescribeRelay(opts)
			if err == nil {
				t.Fatalf("DescribeRelay succeeded without the %q hook", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error = %q, want it to contain %q", err, tc.want)
			}
		})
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
		Paths:         relayPathsForTest,
		ReadStatus:    relayRecordReader(RelayStatus{}, fs.ErrNotExist),
		V1StatusFiles: noV1StatusFiles,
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
		const want = "no relay service is installed at the user level, but one is installed at the system level; run it with sudo: sudo peers-relay status"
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
		Paths:         relayPathsForTest,
		ReadStatus:    relayRecordReader(RelayStatus{}, fs.ErrNotExist),
		V1StatusFiles: noV1StatusFiles,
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

// TestDescribeRelayFindsAVersion1Record checks the level's record lookup: a
// record at a version 1 path describes the relay when the level's path has
// none, the level's record wins over the version 1 one, a path named twice is
// read once (also when the repeated name is the level's own path), and a
// refused version 1 record is the unreadable condition.
func TestDescribeRelayFindsAVersion1Record(t *testing.T) {
	livePID := os.Getpid()
	holding := relayStatusRecord(t, livePID)
	holding.Listen = ""
	serving := relayStatusRecord(t, livePID)
	const v1Path = "/run/peers/v1-relay-status.json"

	t.Run("holding record at a version 1 path", func(t *testing.T) {
		opts := linuxRelayOptions(t, false, strconv.Itoa(livePID))
		writeInstalledUnit(t, opts)
		opts.Now = func() time.Time { return holding.UpdatedAt.Add(5 * time.Second) }
		var asked string
		opts.Relay.V1StatusFiles = func(Level) []V1StatusFile {
			return []V1StatusFile{v1StatusFile(v1Path, holding, nil, &asked)}
		}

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
		if want := rooted(opts, v1Path); asked != want {
			t.Errorf("version 1 record read = %q, want %q", asked, want)
		}
	})

	t.Run("level record wins", func(t *testing.T) {
		opts := linuxRelayOptions(t, false, strconv.Itoa(livePID))
		writeInstalledUnit(t, opts)
		opts.Now = func() time.Time { return serving.UpdatedAt.Add(5 * time.Second) }
		opts.Relay.ReadStatus = relayRecordReader(serving, nil)
		v1Reads := 0
		opts.Relay.V1StatusFiles = func(Level) []V1StatusFile {
			return []V1StatusFile{{
				Path: v1Path,
				Read: func(string) (RelayStatus, error) {
					v1Reads++
					return holding, nil
				},
			}}
		}

		view, err := DescribeRelay(opts)
		if err != nil {
			t.Fatalf("DescribeRelay: %v", err)
		}
		if view.Condition != RelayRunning {
			t.Fatalf("Condition = %v, want RelayRunning", view.Condition)
		}
		if v1Reads != 0 {
			t.Errorf("version 1 record read %d times, want none once the level's record describes the relay", v1Reads)
		}
	})

	t.Run("a path named twice is read once", func(t *testing.T) {
		opts := linuxRelayOptions(t, false, strconv.Itoa(livePID))
		writeInstalledUnit(t, opts)
		v1Reads := 0
		// The first read names another process, so the lookup would move on to
		// the second, equal path were it not read only once.
		opts.Relay.V1StatusFiles = func(Level) []V1StatusFile {
			return []V1StatusFile{
				{
					Path: v1Path,
					Read: func(string) (RelayStatus, error) {
						v1Reads++
						return RelayStatus{PID: livePID + 1}, nil
					},
				},
				{
					Path: v1Path,
					Read: func(string) (RelayStatus, error) {
						v1Reads++
						return holding, nil
					},
				},
			}
		}

		view, err := DescribeRelay(opts)
		if err != nil {
			t.Fatalf("DescribeRelay: %v", err)
		}
		if v1Reads != 1 {
			t.Errorf("version 1 record read %d times, want once", v1Reads)
		}
		if view.Condition != RelayStarting {
			t.Errorf("Condition = %v, want RelayStarting from the only read", view.Condition)
		}
	})

	t.Run("refused version 1 record", func(t *testing.T) {
		opts := linuxRelayOptions(t, false, strconv.Itoa(livePID))
		writeInstalledUnit(t, opts)
		refused := &fs.PathError{Op: "open", Path: v1Path, Err: fs.ErrPermission}
		opts.Relay.V1StatusFiles = func(Level) []V1StatusFile {
			return []V1StatusFile{v1StatusFile(v1Path, RelayStatus{}, refused, nil)}
		}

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

	t.Run("a version 1 path equal to the level path is read once", func(t *testing.T) {
		opts := linuxRelayOptions(t, false, strconv.Itoa(livePID))
		writeInstalledUnit(t, opts)
		paths := opts.Relay.Paths(opts.EUID)
		v1Reads := 0
		opts.Relay.V1StatusFiles = func(Level) []V1StatusFile {
			return []V1StatusFile{{
				Path: paths.StatusFile,
				Read: func(string) (RelayStatus, error) {
					v1Reads++
					return holding, nil
				},
			}}
		}

		view, err := DescribeRelay(opts)
		if err != nil {
			t.Fatalf("DescribeRelay: %v", err)
		}
		if v1Reads != 0 {
			t.Errorf("version 1 record read %d times, want none for a path equal to the level's", v1Reads)
		}
		if view.Condition != RelayStarting {
			t.Errorf("Condition = %v, want RelayStarting from the unread level path", view.Condition)
		}
	})
}

// TestDescribeRelayUsageQuotaFields checks that a running relay's status
// record keeps each relay user's quota, quota used and quota reset time in the
// view, and leaves them zero for a user without a quota.
func TestDescribeRelayUsageQuotaFields(t *testing.T) {
	livePID := os.Getpid()
	record := relayStatusRecord(t, livePID)
	resets := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	record.Usage = []RelayUserUsage{
		{User: "alice", BytesSent: 2048, Quota: 10485760, QuotaUsed: 4096, QuotaResetsAt: resets},
		{User: "bob"},
	}
	opts := linuxRelayOptions(t, false, strconv.Itoa(livePID))
	writeInstalledUnit(t, opts)
	opts.Now = func() time.Time { return record.UpdatedAt.Add(5 * time.Second) }
	opts.Relay.ReadStatus = relayRecordReader(record, nil)
	view, err := DescribeRelay(opts)
	if err != nil {
		t.Fatalf("DescribeRelay: %v", err)
	}
	if view.Condition != RelayRunning {
		t.Fatalf("Condition = %v, want RelayRunning", view.Condition)
	}
	if got, want := view.Record.Usage, record.Usage; !reflect.DeepEqual(got, want) {
		t.Errorf("usage = %+v, want %+v", got, want)
	}
}

func relayStatusRecord(t *testing.T, pid int) RelayStatus {
	t.Helper()
	return RelayStatus{
		PID:                  pid,
		Version:              "0.8.0",
		AvailableVersion:     "0.8.1",
		Listen:               ":17444",
		StartedAt:            time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC),
		UpdatedAt:            time.Date(2026, 12, 3, 10, 5, 0, 0, time.UTC),
		Users:                2,
		Keys:                 3,
		Registrations:        4,
		RelayedConnections:   5,
		ThrottledConnections: 6,
	}
}
