package broker

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/runlog"
)

// newPersistDir returns a fresh persistence directory with mode 0700; t.TempDir
// itself is 0775 in some environments.
func newPersistDir(t *testing.T) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "persist")
	if err := os.Mkdir(p, 0o700); err != nil {
		t.Fatalf("mkdir persistence dir: %v", err)
	}
	return p
}

func wantPersistDirUnusable(t *testing.T, err error) string {
	t.Helper()
	if err == nil {
		t.Fatal("err = nil, want an unusable error")
	}
	if !errors.Is(err, ErrPersistDirUnusable) {
		t.Fatalf("err = %v, want it to match ErrPersistDirUnusable", err)
	}
	if errors.Is(err, ErrPersistDirInUse) {
		t.Fatalf("err = %v, also matches ErrPersistDirInUse", err)
	}
	return err.Error()
}

func wantPersistDirInUse(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil || !errors.Is(err, ErrPersistDirInUse) {
		t.Fatalf("err = %v, want ErrPersistDirInUse", err)
	}
	if got := err.Error(); got != want {
		t.Fatalf("error = %q, want %q", got, want)
	}
}

// captureDefaultLogger installs a run-log logger as slog.Default and returns
// its buffer, for mode_repaired lines written before a configuration loads.
func captureDefaultLogger(t *testing.T) *syncBuffer {
	t.Helper()
	buf := &syncBuffer{}
	level := new(slog.LevelVar)
	level.Set(slog.LevelDebug)
	previous := slog.Default()
	slog.SetDefault(runlog.NewLogger(buf, level))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return buf
}

func modeRepairedRecords(t *testing.T, buf *syncBuffer) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, rec := range decodeLogLines(t, buf.String()) {
		if rec["event"] == "mode_repaired" {
			out = append(out, rec)
		}
	}
	return out
}

func assertPerm(t *testing.T, path string, want os.FileMode) {
	t.Helper()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	if got := fi.Mode().Perm(); got != want {
		t.Errorf("%s mode = %#o, want %#o", path, got, want)
	}
}

// TestPersistDirCreatesMissing checks that a missing persistence directory is
// created with mode 0700, P/state with mode 0700, and P/state/lock with mode
// 0600 holding the holder kind and this pid; no P/lock is created.
func TestPersistDirCreatesMissing(t *testing.T) {
	captureDefaultLogger(t)
	p := filepath.Join(t.TempDir(), "persist")
	lock, err := openPersistDir(p, "", "")
	if err != nil {
		t.Fatalf("openPersistDir: %v", err)
	}
	defer lock.Release()

	assertPerm(t, p, 0o700)
	stateDir := filepath.Join(p, "state")
	assertPerm(t, stateDir, 0o700)
	lockPath := filepath.Join(stateDir, "lock")
	assertPerm(t, lockPath, 0o600)
	data, err := os.ReadFile(lockPath)
	if err != nil {
		t.Fatalf("read holder record: %v", err)
	}
	if got, want := string(data), fmt.Sprintf("mcp %d\n", os.Getpid()); got != want {
		t.Errorf("holder record = %q, want %q", got, want)
	}
	if _, err := os.Lstat(filepath.Join(p, "lock")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("P/lock exists after start: %v", err)
	}
}

// TestPersistDirCreatesMissingParentFails checks that a missing parent is
// refused, a missing P without allowCreate is refused, and a relative path is
// refused.
func TestPersistDirCreatesMissingParentFails(t *testing.T) {
	t.Run("missing parent", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "absent", "persist")
		_, err := openPersistDir(p, "", "")
		if msg := wantPersistDirUnusable(t, err); !strings.Contains(msg, "cannot be created") {
			t.Errorf("error = %q, want it to name the failed creation", msg)
		}
	})
	t.Run("missing P without create", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "persist")
		_, err := openPersistDirAs(p, "", "", persistHolderCommand, false)
		if msg := wantPersistDirUnusable(t, err); !strings.Contains(msg, "does not exist") {
			t.Errorf("error = %q, want it to say P does not exist", msg)
		}
		if _, err := os.Lstat(p); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("P was created: %v", err)
		}
	})
	t.Run("relative path", func(t *testing.T) {
		_, err := openPersistDirAs("relative/persist", "", "", persistHolderCommand, false)
		if msg := wantPersistDirUnusable(t, err); !strings.Contains(msg, "must be an absolute path") {
			t.Errorf("error = %q, want it to say the path must be absolute", msg)
		}
	})
}

// TestPersistDirRefusesSymbolicLink checks that P itself being a symbolic link
// is refused and nothing is created in the target.
func TestPersistDirRefusesSymbolicLink(t *testing.T) {
	realDir := newPersistDir(t)
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(realDir, link); err != nil {
		t.Fatal(err)
	}
	_, err := openPersistDirAs(link, "", "", persistHolderCommand, false)
	if msg := wantPersistDirUnusable(t, err); !strings.Contains(msg, "is a symbolic link") {
		t.Errorf("error = %q, want it to name the symbolic link", msg)
	}
	if _, err := os.Lstat(filepath.Join(realDir, "state")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the target was touched: %v", err)
	}
}

// TestPersistDirRefusesNotDirectory checks that a regular file at P is refused
// unchanged.
func TestPersistDirRefusesNotDirectory(t *testing.T) {
	p := filepath.Join(t.TempDir(), "file")
	const content = "x"
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := openPersistDir(p, "", "")
	if msg := wantPersistDirUnusable(t, err); !strings.Contains(msg, "is not a directory") {
		t.Errorf("error = %q, want it to say P is not a directory", msg)
	}
	if data, readErr := os.ReadFile(p); readErr != nil || string(data) != content {
		t.Errorf("the file changed: %q, %v", data, readErr)
	}
}

// TestPersistDirRefusesAnotherOwner checks that a directory owned by a different
// uid than the session's is refused. The session's uid is stubbed so the test
// needs no root and passes under any account.
func TestPersistDirRefusesAnotherOwner(t *testing.T) {
	p := newPersistDir(t)
	fi, err := os.Stat(p)
	if err != nil {
		t.Fatalf("stat P: %v", err)
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatal("P has no file identity")
	}
	old := persistDirEuid
	persistDirEuid = func() int { return int(st.Uid) + 1 }
	t.Cleanup(func() { persistDirEuid = old })

	_, err = openPersistDir(p, "", "")
	if msg := wantPersistDirUnusable(t, err); !strings.Contains(msg, "owned by uid") || !strings.Contains(msg, "not by this session's uid") {
		t.Errorf("error = %q, want it to name the other owner", msg)
	}
}

// TestPersistDirRefusesDataDirectory checks the system and user data directory
// refusals by file identity, whatever the spelling.
func TestPersistDirRefusesDataDirectory(t *testing.T) {
	t.Run("the system Broker's data directory", func(t *testing.T) {
		dataDir := newPersistDir(t)
		_, err := openPersistDir(dataDir, dataDir, "")
		if msg := wantPersistDirUnusable(t, err); !strings.Contains(msg, "system Broker's data directory") {
			t.Errorf("error = %q, want it to name the system Broker", msg)
		}
	})

	t.Run("the user Broker's data directory", func(t *testing.T) {
		dataDir := newPersistDir(t)
		_, err := openPersistDir(dataDir, "", dataDir)
		if msg := wantPersistDirUnusable(t, err); !strings.Contains(msg, "user Broker's data directory") {
			t.Errorf("error = %q, want it to name the user Broker", msg)
		}
	})

	t.Run("another spelling of the data directory", func(t *testing.T) {
		root := t.TempDir()
		dataDir := filepath.Join(root, "data")
		if err := os.Mkdir(dataDir, 0o700); err != nil {
			t.Fatal(err)
		}
		spelling := filepath.Join(root, "data", "..", "data")
		_, err := openPersistDir(spelling, dataDir, "")
		if msg := wantPersistDirUnusable(t, err); !strings.Contains(msg, "system Broker's data directory") {
			t.Errorf("error = %q, want the same directory refused", msg)
		}
	})

	t.Run("a symlinked parent resolving to the data directory", func(t *testing.T) {
		root := t.TempDir()
		dataDir := filepath.Join(root, "data")
		if err := os.Mkdir(dataDir, 0o700); err != nil {
			t.Fatal(err)
		}
		link := filepath.Join(root, "link")
		if err := os.Symlink(root, link); err != nil {
			t.Fatal(err)
		}
		p := filepath.Join(link, "data")
		_, err := openPersistDir(p, dataDir, "")
		if msg := wantPersistDirUnusable(t, err); !strings.Contains(msg, "system Broker's data directory") {
			t.Errorf("error = %q, want the resolved directory refused", msg)
		}
	})

	t.Run("a data directory that does not exist matches nothing", func(t *testing.T) {
		p := newPersistDir(t)
		absent := filepath.Join(t.TempDir(), "absent")
		lock, err := openPersistDir(p, absent, absent)
		if err != nil {
			t.Fatalf("openPersistDir: %v", err)
		}
		lock.Release()
	})

	t.Run("an empty data directory is not compared", func(t *testing.T) {
		p := newPersistDir(t)
		lock, err := openPersistDir(p, "", "")
		if err != nil {
			t.Fatalf("openPersistDir: %v", err)
		}
		lock.Release()
	})
}

// TestPersistDirRepairsModes checks that a loose P, P/state, P/state/lock,
// P/config.yaml and P/relays.yaml are tightened with one mode_repaired line
// per path while another file and a .git directory keep their modes.
func TestPersistDirRepairsModes(t *testing.T) {
	logs := captureDefaultLogger(t)
	p := newPersistDir(t)
	if err := os.Chmod(p, 0o755); err != nil {
		t.Fatal(err)
	}
	stateDir := filepath.Join(p, "state")
	if err := os.Mkdir(stateDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(stateDir, 0o755); err != nil {
		t.Fatal(err)
	}
	lockPath := filepath.Join(stateDir, "lock")
	if err := os.WriteFile(lockPath, []byte("mcp 7\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	configPath := filepath.Join(p, "config.yaml")
	const configText = "broker:\n  alias: loose\n"
	if err := os.WriteFile(configPath, []byte(configText), 0o644); err != nil {
		t.Fatal(err)
	}
	relaysPath := filepath.Join(p, "relays.yaml")
	const relaysText = "relays: {}\n"
	if err := os.WriteFile(relaysPath, []byte(relaysText), 0o644); err != nil {
		t.Fatal(err)
	}
	other := filepath.Join(p, "other.txt")
	if err := os.WriteFile(other, []byte("keep"), 0o644); err != nil {
		t.Fatal(err)
	}
	gitDir := filepath.Join(p, ".git")
	if err := os.Mkdir(gitDir, 0o755); err != nil {
		t.Fatal(err)
	}
	gitConfig := filepath.Join(gitDir, "config")
	if err := os.WriteFile(gitConfig, []byte("git"), 0o644); err != nil {
		t.Fatal(err)
	}

	lock, err := openPersistDir(p, "", "")
	if err != nil {
		t.Fatalf("openPersistDir: %v", err)
	}
	defer lock.Release()

	assertPerm(t, p, 0o700)
	assertPerm(t, stateDir, 0o700)
	assertPerm(t, lockPath, 0o600)
	assertPerm(t, configPath, 0o600)
	assertPerm(t, relaysPath, 0o600)
	assertPerm(t, other, 0o644)
	assertPerm(t, gitDir, 0o755)
	assertPerm(t, gitConfig, 0o644)
	if data, err := os.ReadFile(configPath); err != nil || string(data) != configText {
		t.Errorf("config.yaml changed: %q, %v", data, err)
	}
	if data, err := os.ReadFile(relaysPath); err != nil || string(data) != relaysText {
		t.Errorf("relays.yaml changed: %q, %v", data, err)
	}

	records := modeRepairedRecords(t, logs)
	want := map[string][2]any{
		p:          {"0755", "0700"},
		stateDir:   {"0755", "0700"},
		lockPath:   {"0644", "0600"},
		configPath: {"0644", "0600"},
		relaysPath: {"0644", "0600"},
	}
	if len(records) != len(want) {
		t.Fatalf("mode_repaired records = %d, want %d: %s", len(records), len(want), logs.String())
	}
	for _, rec := range records {
		path, _ := rec["path"].(string)
		mode, ok := want[path]
		if !ok {
			t.Errorf("unexpected mode_repaired path %q", path)
			continue
		}
		if rec["old_mode"] != mode[0] || rec["new_mode"] != mode[1] {
			t.Errorf("mode_repaired %s = %v -> %v, want %v -> %v", path, rec["old_mode"], rec["new_mode"], mode[0], mode[1])
		}
	}
}

// TestOwnedReasonExtractsConfigRefusal checks the ownedReason branch that reads
// a config.ErrNotOwned refusal for a state directory path, and passes any
// other error text through unchanged.
func TestOwnedReasonExtractsConfigRefusal(t *testing.T) {
	base := t.TempDir()
	target := filepath.Join(base, "target")
	if err := os.Mkdir(target, 0o700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(base, "state")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	if _, err := config.OpenOwned(link, true, os.O_RDONLY); err == nil {
		t.Fatal("config.OpenOwned succeeded on a symbolic link")
	} else if !errors.Is(err, config.ErrNotOwned) {
		t.Fatalf("config.OpenOwned error = %v, want ErrNotOwned", err)
	} else if got, want := ownedReason(err, link), "a symbolic link"; got != want {
		t.Errorf("ownedReason(symlink) = %q, want %q", got, want)
	}

	file := filepath.Join(base, "file")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := config.OpenOwned(file, true, os.O_RDONLY); err == nil {
		t.Fatal("config.OpenOwned succeeded on a regular file as a directory")
	} else if got, want := ownedReason(err, file), "not a directory"; got != want {
		t.Errorf("ownedReason(regular file) = %q, want %q", got, want)
	}

	other := errors.New("some other error")
	if got := ownedReason(other, file); got != other.Error() {
		t.Errorf("ownedReason(other) = %q, want %q", got, other.Error())
	}
}

// TestPersistDirLockOnDirectory checks that the lock is an flock on P itself:
// a second flock on another descriptor of P fails while no P/lock exists.
func TestPersistDirLockOnDirectory(t *testing.T) {
	p := newPersistDir(t)
	captureDefaultLogger(t)
	lock, err := openPersistDir(p, "", "")
	if err != nil {
		t.Fatalf("openPersistDir: %v", err)
	}
	defer lock.Release()

	f, err := os.Open(p)
	if err != nil {
		t.Fatalf("open P: %v", err)
	}
	defer func() { _ = f.Close() }()
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); !errors.Is(err, unix.EWOULDBLOCK) {
		t.Fatalf("second flock on P = %v, want EWOULDBLOCK", err)
	}
	if _, err := os.Lstat(filepath.Join(p, "lock")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("P/lock exists: %v", err)
	}

	lock.Release()
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		t.Fatalf("flock after release = %v, want success", err)
	}
}

// TestPersistDirInUseTexts checks the in-use texts for a session or command
// caller against an mcp or dir holder and an unknown holder, and that a held P
// is not repaired before the lock is refused.
func TestPersistDirInUseTexts(t *testing.T) {
	pid := os.Getpid()
	cases := []struct {
		name      string
		caller    string
		holder    string
		holderPID int
		want      func(p string) string
	}{
		{
			name:      "session sees mcp",
			caller:    persistHolderSession,
			holder:    persistHolderSession,
			holderPID: pid,
			want: func(p string) string {
				return fmt.Sprintf("the persistence directory %s is in use by the embedded Broker of MCP server process %d; start this session with another persistence directory or none", p, pid)
			},
		},
		{
			name:      "session sees dir",
			caller:    persistHolderSession,
			holder:    persistHolderCommand,
			holderPID: pid,
			want: func(p string) string {
				return fmt.Sprintf("the persistence directory %s is in use by a peers command given --dir, process %d; start this session when it ends", p, pid)
			},
		},
		{
			name:      "command sees mcp",
			caller:    persistHolderCommand,
			holder:    persistHolderSession,
			holderPID: pid,
			want: func(p string) string {
				return fmt.Sprintf("the persistence directory %s is in use by the embedded Broker of MCP server process %d; end that session first", p, pid)
			},
		},
		{
			name:      "command sees dir",
			caller:    persistHolderCommand,
			holder:    persistHolderCommand,
			holderPID: pid,
			want: func(p string) string {
				return fmt.Sprintf("the persistence directory %s is in use by a peers command given --dir, process %d; retry when it ends", p, pid)
			},
		},
		{
			name:      "session sees another process",
			caller:    persistHolderSession,
			holder:    "",
			holderPID: 0,
			want: func(p string) string {
				return fmt.Sprintf("the persistence directory %s is in use by another process; start this session with another persistence directory or none", p)
			},
		},
		{
			name:      "command sees another process",
			caller:    persistHolderCommand,
			holder:    "",
			holderPID: 0,
			want: func(p string) string {
				return fmt.Sprintf("the persistence directory %s is in use by another process", p)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := newPersistDir(t)
			holderKind := tc.holder
			if holderKind == "" {
				holderKind = persistHolderSession
			}
			first, err := openPersistDirAs(p, "", "", holderKind, true)
			if err != nil {
				t.Fatalf("first open: %v", err)
			}
			defer first.Release()
			if tc.holder == "" {
				holderPath := filepath.Join(p, "state", "lock")
				if err := os.Remove(holderPath); err != nil {
					t.Fatalf("remove holder record: %v", err)
				}
				if err := os.Remove(filepath.Join(p, "state")); err != nil {
					t.Fatalf("remove state directory: %v", err)
				}
			} else if tc.holder != holderKind {
				if err := os.WriteFile(filepath.Join(p, "state", "lock"), []byte(fmt.Sprintf("%s %d\n", tc.holder, tc.holderPID)), 0o600); err != nil {
					t.Fatalf("write holder record: %v", err)
				}
			}
			if err := os.Chmod(p, 0o755); err != nil {
				t.Fatal(err)
			}
			logs := captureDefaultLogger(t)
			_, err = openPersistDirAs(p, "", "", tc.caller, false)
			wantPersistDirInUse(t, err, tc.want(p))
			assertPerm(t, p, 0o755)
			if recs := modeRepairedRecords(t, logs); len(recs) != 0 {
				t.Errorf("a refused start wrote %d mode_repaired lines, want none: %s", len(recs), logs.String())
			}
		})
	}
}

// TestPersistDirHolderRecordFormats checks that anything other than one line
// "mcp <pid>" or "dir <pid>" with pid above 1 gives the another-process text.
func TestPersistDirHolderRecordFormats(t *testing.T) {
	for _, content := range []string{
		"",
		"mcp 1\n",
		"dir 0\n",
		"mcp  12\n",
		"bogus 12\n",
		"mcp 12\nextra\n",
		"mcp 999999999999999999999999999\n",
	} {
		t.Run(strconv.Quote(content), func(t *testing.T) {
			p := newPersistDir(t)
			first, err := openPersistDir(p, "", "")
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer first.Release()
			if err := os.WriteFile(filepath.Join(p, "state", "lock"), []byte(content), 0o600); err != nil {
				t.Fatalf("write holder record: %v", err)
			}
			_, err = openPersistDirAs(p, "", "", persistHolderCommand, false)
			wantPersistDirInUse(t, err, fmt.Sprintf("the persistence directory %s is in use by another process", p))
		})
	}
}

// TestPersistDirStaleRecordOverwritten checks that the next holder replaces the
// holder record, leaving exactly its own line.
func TestPersistDirStaleRecordOverwritten(t *testing.T) {
	captureDefaultLogger(t)
	p := newPersistDir(t)
	first, err := openPersistDir(p, "", "")
	if err != nil {
		t.Fatalf("first open: %v", err)
	}
	first.Release()

	lockPath := filepath.Join(p, "state", "lock")
	if err := os.WriteFile(lockPath, []byte("mcp 123456\n"), 0o600); err != nil {
		t.Fatalf("write stale record: %v", err)
	}
	next, err := openPersistDirAs(p, "", "", persistHolderCommand, false)
	if err != nil {
		t.Fatalf("second open: %v", err)
	}
	defer next.Release()

	data, err := os.ReadFile(lockPath)
	if err != nil {
		t.Fatalf("read holder record: %v", err)
	}
	if got, want := string(data), fmt.Sprintf("dir %d\n", os.Getpid()); got != want {
		t.Errorf("holder record = %q, want exactly %q", got, want)
	}
}

// TestPersistDirStateDirRefusals checks that P/state as a symbolic link or a
// file fails the start with the state directory text, leaves P as it was and
// releases the lock.
func TestPersistDirStateDirRefusals(t *testing.T) {
	t.Run("symbolic link", func(t *testing.T) {
		p := newPersistDir(t)
		target := filepath.Join(t.TempDir(), "target")
		if err := os.Mkdir(target, 0o700); err != nil {
			t.Fatal(err)
		}
		stateDir := filepath.Join(p, "state")
		if err := os.Symlink(target, stateDir); err != nil {
			t.Fatal(err)
		}
		_, err := openPersistDir(p, "", "")
		want := fmt.Sprintf("the state directory %s is a symbolic link; move it aside or remove it, and the next start creates a new one", stateDir)
		if msg := wantPersistDirUnusable(t, err); msg != want {
			t.Errorf("error = %q, want %q", msg, want)
		}
		assertPerm(t, p, 0o700)
		if entries, err := os.ReadDir(target); err != nil || len(entries) != 0 {
			t.Errorf("the link target changed: %v, %v", entries, err)
		}
		if f, err := os.Open(p); err != nil {
			t.Fatalf("open P: %v", err)
		} else {
			if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
				t.Errorf("the lock was not released: %v", err)
			}
			_ = f.Close()
		}
	})

	t.Run("regular file", func(t *testing.T) {
		p := newPersistDir(t)
		stateDir := filepath.Join(p, "state")
		const content = "not a directory\n"
		if err := os.WriteFile(stateDir, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := openPersistDir(p, "", "")
		want := fmt.Sprintf("the state directory %s is not a directory; move it aside or remove it, and the next start creates a new one", stateDir)
		if msg := wantPersistDirUnusable(t, err); msg != want {
			t.Errorf("error = %q, want %q", msg, want)
		}
		if data, readErr := os.ReadFile(stateDir); readErr != nil || string(data) != content {
			t.Errorf("P/state changed: %q, %v", data, readErr)
		}
	})
}

// TestPersistDirConfigSymlinkRefused checks that a symbolic link at P/config.yaml
// fails the start naming the file and leaves the link target unchanged.
func TestPersistDirConfigSymlinkRefused(t *testing.T) {
	p := newPersistDir(t)
	target := filepath.Join(t.TempDir(), "config-target")
	const content = "broker:\n  alias: x\n"
	if err := os.WriteFile(target, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	configPath := filepath.Join(p, "config.yaml")
	if err := os.Symlink(target, configPath); err != nil {
		t.Fatal(err)
	}
	_, err := openPersistDir(p, "", "")
	if msg := wantPersistDirUnusable(t, err); !strings.Contains(msg, configPath) {
		t.Errorf("error = %q, want it to name %s", msg, configPath)
	}
	if data, readErr := os.ReadFile(target); readErr != nil || string(data) != content {
		t.Errorf("the link target changed: %q, %v", data, readErr)
	}
}
