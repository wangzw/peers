package service

import (
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestReadRelayReport checks the report the update procedure reads from the
// relay status record for every way the record can fail to describe a live
// relay process.
func TestReadRelayReport(t *testing.T) {
	livePID := os.Getpid()
	deadPID := exitedPID(t)

	cases := []struct {
		name    string
		record  RelayStatus
		readErr error
		wantErr []string
		want    RelayReport
	}{
		{
			name:    "missing record",
			readErr: &fs.PathError{Op: "open", Path: "status", Err: fs.ErrNotExist},
			wantErr: []string{"cannot read the relay status record"},
		},
		{
			name:    "unreadable record",
			readErr: &fs.PathError{Op: "open", Path: "status", Err: fs.ErrPermission},
			wantErr: []string{"cannot read the relay status record", "permission denied"},
		},
		{
			name:    "no process id",
			record:  RelayStatus{PID: 0, Version: "0.8.0"},
			wantErr: []string{"names no process"},
		},
		{
			name:    "dead process",
			record:  RelayStatus{PID: deadPID, Version: "0.8.0"},
			wantErr: []string{"is not running"},
		},
		{
			name:   "live process",
			record: RelayStatus{PID: livePID, Version: "v0.8.0"},
			want:   RelayReport{PID: livePID, Version: "0.8.0"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := baseOptions(t)
			opts.Kind = KindRelay
			opts.Relay = RelayHooks{
				Paths:         relayPathsForTest,
				V1StatusFiles: noV1StatusFiles,
				ReadStatus: func(string) (RelayStatus, error) {
					return tc.record, tc.readErr
				},
			}

			got, err := ReadRelayReport(opts)
			if len(tc.wantErr) > 0 {
				if err == nil {
					t.Fatalf("ReadRelayReport error = nil, want %v", tc.wantErr)
				}
				for _, want := range tc.wantErr {
					if !strings.Contains(err.Error(), want) {
						t.Errorf("error %q does not contain %q", err, want)
					}
				}
				return
			}
			if err != nil {
				t.Fatalf("ReadRelayReport: %v", err)
			}
			if got != tc.want {
				t.Errorf("ReadRelayReport = %+v, want %+v", got, tc.want)
			}
		})
	}
}

// TestReadRelayReportReadsTheRootedStatusFile checks that the record is read at
// the hooks' status file under the options' filesystem root, at the options'
// effective uid.
func TestReadRelayReportReadsTheRootedStatusFile(t *testing.T) {
	opts := baseOptions(t)
	opts.Kind = KindRelay
	opts.EUID = 4242
	paths := RelayPaths{StatusFile: "/run/peers/relay-status.json"}
	var gotPath string
	opts.Relay = RelayHooks{
		Paths: func(euid int) RelayPaths {
			if euid != opts.EUID {
				t.Errorf("Paths euid = %d, want %d", euid, opts.EUID)
			}
			return paths
		},
		V1StatusFiles: noV1StatusFiles,
		ReadStatus: func(statusFile string) (RelayStatus, error) {
			gotPath = statusFile
			return RelayStatus{PID: os.Getpid(), Version: "0.8.0"}, nil
		},
	}

	if _, err := ReadRelayReport(opts); err != nil {
		t.Fatalf("ReadRelayReport: %v", err)
	}
	if want := filepath.Join(opts.Root, paths.StatusFile); gotPath != want {
		t.Errorf("status file read = %q, want %q", gotPath, want)
	}
}

// TestReadRelayReportRefusesMissingHooks checks that absent relay hooks are an
// error, not a panic.
func TestReadRelayReportRefusesMissingHooks(t *testing.T) {
	cases := []struct {
		name  string
		hooks RelayHooks
		want  string
	}{
		{
			name: "no paths hook",
			hooks: RelayHooks{
				ReadStatus: func(string) (RelayStatus, error) { return RelayStatus{}, nil },
			},
			want: "the Paths relay hook is not set",
		},
		{
			name: "no status reader",
			hooks: RelayHooks{
				Paths: relayPathsForTest,
			},
			want: "the ReadStatus relay hook is not set",
		},
		{
			name: "no version 1 files hook",
			hooks: RelayHooks{
				Paths:      relayPathsForTest,
				ReadStatus: func(string) (RelayStatus, error) { return RelayStatus{}, nil },
			},
			want: "the V1StatusFiles relay hook is not set",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := baseOptions(t)
			opts.Kind = KindRelay
			opts.Relay = tc.hooks

			_, err := ReadRelayReport(opts)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("ReadRelayReport error = %v, want it to contain %q", err, tc.want)
			}
		})
	}
}

// TestReadRelayReportKeepsTheVersion checks that a version without a leading v
// is reported unchanged.
func TestReadRelayReportKeepsTheVersion(t *testing.T) {
	opts := baseOptions(t)
	opts.Kind = KindRelay
	opts.Relay = RelayHooks{
		Paths:         relayPathsForTest,
		V1StatusFiles: noV1StatusFiles,
		ReadStatus:    relayRecordReader(RelayStatus{PID: os.Getpid(), Version: "0.8.0"}, nil),
	}

	got, err := ReadRelayReport(opts)
	if err != nil {
		t.Fatalf("ReadRelayReport: %v", err)
	}
	if got.Version != "0.8.0" {
		t.Errorf("Version = %q, want %q", got.Version, "0.8.0")
	}
}

// TestReadRelayReportFindsAVersion1Record checks that the report reads a relay
// holding under a version 1 definition, that the level's record wins over it,
// and that without a live process the report keeps reporting the level's path.
func TestReadRelayReportFindsAVersion1Record(t *testing.T) {
	livePID := os.Getpid()
	deadPID := exitedPID(t)
	const v1Path = "/run/peers/v1-relay-status.json"

	t.Run("live process at a version 1 path", func(t *testing.T) {
		opts := baseOptions(t)
		opts.Kind = KindRelay
		var asked string
		opts.Relay = RelayHooks{
			Paths:      relayPathsForTest,
			ReadStatus: relayRecordReader(RelayStatus{}, fs.ErrNotExist),
			V1StatusFiles: func(Level) []V1StatusFile {
				return []V1StatusFile{v1StatusFile(v1Path, RelayStatus{PID: livePID, Version: "v0.9.0"}, nil, &asked)}
			},
		}

		got, err := ReadRelayReport(opts)
		if err != nil {
			t.Fatalf("ReadRelayReport: %v", err)
		}
		if want := (RelayReport{PID: livePID, Version: "0.9.0"}); got != want {
			t.Errorf("ReadRelayReport = %+v, want %+v", got, want)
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
			ReadStatus: relayRecordReader(RelayStatus{PID: livePID, Version: "v0.8.0"}, nil),
			V1StatusFiles: func(Level) []V1StatusFile {
				return []V1StatusFile{{
					Path: v1Path,
					Read: func(string) (RelayStatus, error) {
						v1Reads++
						return RelayStatus{PID: livePID, Version: "v0.9.0"}, nil
					},
				}}
			},
		}

		got, err := ReadRelayReport(opts)
		if err != nil {
			t.Fatalf("ReadRelayReport: %v", err)
		}
		if want := (RelayReport{PID: livePID, Version: "0.8.0"}); got != want {
			t.Errorf("ReadRelayReport = %+v, want the level's %+v", got, want)
		}
		if v1Reads != 0 {
			t.Errorf("version 1 record read %d times, want none once the level's record named a live process", v1Reads)
		}
	})

	t.Run("no live process reports the level's path failure", func(t *testing.T) {
		opts := baseOptions(t)
		opts.Kind = KindRelay
		opts.Relay = RelayHooks{
			Paths:      relayPathsForTest,
			ReadStatus: relayRecordReader(RelayStatus{}, &fs.PathError{Op: "open", Path: "status", Err: fs.ErrNotExist}),
			V1StatusFiles: func(Level) []V1StatusFile {
				return []V1StatusFile{v1StatusFile(v1Path, RelayStatus{PID: deadPID, Version: "v0.9.0"}, nil, nil)}
			},
		}

		_, err := ReadRelayReport(opts)
		if err == nil {
			t.Fatal("ReadRelayReport succeeded without a live process")
		}
		if !strings.Contains(err.Error(), "cannot read the relay status record /run/peers-relay/relay-status.json") {
			t.Errorf("error = %q, want the level's path in it", err)
		}
	})
}
