package runlog

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

const (
	runLogChildMode     = "PEERS_RUNLOG_TEST_CHILD"
	runLogChildIdentity = "PEERS_RUNLOG_TEST_IDENTITY"
)

// openTestTarget opens path for append and returns its descriptor, which the
// test owns until it ends.
func openTestTarget(t *testing.T, path string, mode uint32) int {
	t.Helper()
	fd, err := syscall.Open(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, mode)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	t.Cleanup(func() { _ = syscall.Close(fd) })
	return fd
}

// newTestRotatingWriter returns a writer over a file in a fresh temp directory,
// with the given cap and three generations, so a test rotates on descriptors it
// opened rather than the process's own.
func newTestRotatingWriter(t *testing.T, size int64) (*rotatingWriter, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "broker.log")
	fd := openTestTarget(t, path, 0o640)
	return &rotatingWriter{path: path, cap: size, generations: 3, targets: []int{fd}}, path
}

func assertNoGeneration(t *testing.T, path string) {
	t.Helper()
	for n := 1; n <= 4; n++ {
		if _, err := os.Stat(path + "." + strconv.Itoa(n)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("generation .%d exists beside %s, want none", n, path)
		}
	}
}

func readFileBytes(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return data
}

// readGenerations returns the kept files oldest first: .3, .2, .1 and the
// current file, skipping generations that do not exist.
func readGenerations(t *testing.T, path string) [][]byte {
	t.Helper()
	var all [][]byte
	for _, n := range []int{3, 2, 1} {
		data, err := os.ReadFile(path + "." + strconv.Itoa(n))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			t.Fatalf("read generation .%d: %v", n, err)
		}
		all = append(all, data)
	}
	return append(all, readFileBytes(t, path))
}

// fakeClock is a time source a test moves by hand.
type fakeClock struct{ t time.Time }

func (c *fakeClock) now() time.Time          { return c.t }
func (c *fakeClock) advance(d time.Duration) { c.t = c.t.Add(d) }

// countRotateFailedEvents returns how many run_log_rotate_failed records data
// holds and fails when any of them is not an ERROR record.
func countRotateFailedEvents(t *testing.T, data []byte) int {
	t.Helper()
	count := 0
	for _, line := range bytes.Split(data, []byte("\n")) {
		var rec struct {
			Level string `json:"level"`
			Event string `json:"event"`
		}
		if json.Unmarshal(line, &rec) != nil || rec.Event != "run_log_rotate_failed" {
			continue
		}
		count++
		if rec.Level != "ERROR" {
			t.Errorf("run_log_rotate_failed record level = %q, want ERROR", rec.Level)
		}
	}
	return count
}

// withoutRotateFailedLines removes the run_log_rotate_failed records from data,
// leaving the log lines written before and after them.
func withoutRotateFailedLines(t *testing.T, data []byte) []byte {
	t.Helper()
	var out bytes.Buffer
	for _, line := range bytes.SplitAfter(data, []byte("\n")) {
		line = bytes.TrimSpace(line)
		if len(line) == 0 {
			continue
		}
		var rec struct {
			Event string `json:"event"`
		}
		if json.Unmarshal(line, &rec) == nil && rec.Event == "run_log_rotate_failed" {
			continue
		}
		out.Write(line)
		out.WriteByte('\n')
	}
	return out.Bytes()
}

// TestRotatingWriterKeepsByteOrderAcrossGenerations checks that repeated
// rotation keeps name, .1, .2 and .3, each within the cap, holding a contiguous
// tail of everything written.
func TestRotatingWriterKeepsByteOrderAcrossGenerations(t *testing.T) {
	const size = 64
	rw, path := newTestRotatingWriter(t, size)

	var written []byte
	for i := 0; i < 300; i++ {
		line := []byte(fmt.Sprintf("record-%03d\n", i))
		if _, err := rw.Write(line); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
		written = append(written, line...)
	}

	gens := readGenerations(t, path)
	if len(gens) != 4 {
		t.Fatalf("kept files = %d, want the current file and .1-.3", len(gens))
	}
	for i, gen := range gens {
		if int64(len(gen)) > size {
			t.Errorf("kept file %d is %d bytes, above the %d cap", i, len(gen), size)
		}
	}
	kept := bytes.Join(gens, nil)
	if !bytes.HasSuffix(written, kept) {
		t.Fatalf("the kept files are not a contiguous tail of the writes: kept %d of %d bytes", len(kept), len(written))
	}
	if len(kept) == len(written) {
		t.Fatal("no bytes were dropped after 300 records; the cap was not exercised")
	}
	if _, err := os.Stat(path + ".4"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("generation .4 exists beside %s, want none", path)
	}
}

// TestRotatingWriterNeverRotatesEmptyFile checks that a write into an empty
// file does not rotate.
func TestRotatingWriterNeverRotatesEmptyFile(t *testing.T) {
	rw, path := newTestRotatingWriter(t, 10)
	if _, err := rw.Write([]byte("12345")); err != nil {
		t.Fatalf("write: %v", err)
	}
	assertNoGeneration(t, path)
	if got := string(readFileBytes(t, path)); got != "12345" {
		t.Fatalf("file = %q, want the write", got)
	}
}

// TestRotatingWriterWritesOversizedWriteWhole checks that a single write larger
// than the cap is written whole.
func TestRotatingWriterWritesOversizedWriteWhole(t *testing.T) {
	rw, path := newTestRotatingWriter(t, 10)
	big := bytes.Repeat([]byte("x"), 100)
	n, err := rw.Write(big)
	if err != nil {
		t.Fatalf("write: %v", err)
	}
	if n != len(big) {
		t.Fatalf("wrote %d bytes, want %d", n, len(big))
	}
	assertNoGeneration(t, path)
	if got := readFileBytes(t, path); !bytes.Equal(got, big) {
		t.Fatalf("file = %d bytes, want the %d-byte write whole", len(got), len(big))
	}
}

// TestRotatingWriterPreservesMode checks that the new file keeps the old
// file's mode past a restrictive umask.
func TestRotatingWriterPreservesMode(t *testing.T) {
	old := syscall.Umask(0o077)
	defer syscall.Umask(old)

	rw, path := newTestRotatingWriter(t, 10)
	if err := os.Chmod(path, 0o640); err != nil {
		t.Fatalf("chmod: %v", err)
	}

	if _, err := rw.Write([]byte("12345")); err != nil {
		t.Fatalf("write: %v", err)
	}
	if _, err := rw.Write([]byte("67890ABC")); err != nil {
		t.Fatalf("write: %v", err)
	}

	info, err := os.Lstat(path)
	if err != nil {
		t.Fatalf("lstat: %v", err)
	}
	if got, want := info.Mode().Perm(), os.FileMode(0o640); got != want {
		t.Errorf("new file mode = %o, want the old %o", got, want)
	}
}

// TestRotatingWriterTargetsFollowNewFile checks that the writer's descriptor
// points at the new current file after a rotation.
func TestRotatingWriterTargetsFollowNewFile(t *testing.T) {
	rw, path := newTestRotatingWriter(t, 10)
	if _, err := rw.Write([]byte("12345")); err != nil {
		t.Fatalf("write: %v", err)
	}
	if _, err := rw.Write([]byte("67890ABC")); err != nil {
		t.Fatalf("write: %v", err)
	}

	var fd syscall.Stat_t
	if err := syscall.Fstat(rw.targets[0], &fd); err != nil {
		t.Fatalf("fstat: %v", err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("stat of %s is %T, want *syscall.Stat_t", path, info.Sys())
	}
	if fd.Dev != st.Dev || fd.Ino != st.Ino {
		t.Fatalf("descriptor identity %d:%d does not match the new %s (%d:%d)", fd.Dev, fd.Ino, path, st.Dev, st.Ino)
	}
	if got := string(readFileBytes(t, path+".1")); got != "12345" {
		t.Errorf("generation .1 = %q, want the first write", got)
	}
}

// TestRotatingWriterCountsExternalBytes checks that bytes another writer put on
// the descriptor count towards the cap.
func TestRotatingWriterCountsExternalBytes(t *testing.T) {
	rw, path := newTestRotatingWriter(t, 10)
	if _, err := syscall.Write(rw.targets[0], []byte("12345678")); err != nil {
		t.Fatalf("external write: %v", err)
	}
	if _, err := rw.Write([]byte("ABCD")); err != nil {
		t.Fatalf("write: %v", err)
	}
	if got := string(readFileBytes(t, path+".1")); got != "12345678" {
		t.Errorf("generation .1 = %q, want the external write", got)
	}
	if got := string(readFileBytes(t, path)); got != "ABCD" {
		t.Errorf("current file = %q, want the write that followed", got)
	}
}

// TestRotatingWriterFailedRotationKeepsWritingAndRateLimits checks that a
// failed rotation step leaves the writer on its current descriptor, that it
// retries at most once a minute, and that it writes one run_log_rotate_failed
// event per minute.
func TestRotatingWriterFailedRotationKeepsWritingAndRateLimits(t *testing.T) {
	rw, path := newTestRotatingWriter(t, 10)
	clock := &fakeClock{t: time.Unix(1_700_000_000, 0)}
	rw.now = clock.now

	renames := 0
	restore := rotateRename
	rotateRename = func(string, string) error {
		renames++
		return errors.New("injected rename failure")
	}
	t.Cleanup(func() { rotateRename = restore })

	if _, err := rw.Write([]byte("first\n")); err != nil {
		t.Fatalf("first write: %v", err)
	}
	var before syscall.Stat_t
	if err := syscall.Fstat(rw.targets[0], &before); err != nil {
		t.Fatalf("fstat before: %v", err)
	}
	if _, err := rw.Write([]byte("second\n")); err != nil {
		t.Fatalf("write after the failed rotation: %v", err)
	}
	var after syscall.Stat_t
	if err := syscall.Fstat(rw.targets[0], &after); err != nil {
		t.Fatalf("fstat after: %v", err)
	}
	if before.Dev != after.Dev || before.Ino != after.Ino {
		t.Fatalf("descriptor moved after the failed rotation, want the current file")
	}
	if data := readFileBytes(t, path); !bytes.Contains(data, []byte("second\n")) {
		t.Fatalf("the write after the failed rotation did not reach the current file: %q", data)
	}
	if renames != 1 {
		t.Fatalf("rename step ran %d times in the failed rotation, want 1", renames)
	}
	if got := countRotateFailedEvents(t, readFileBytes(t, path)); got != 1 {
		t.Fatalf("run_log_rotate_failed events after the failure = %d, want 1", got)
	}

	for _, d := range []time.Duration{time.Second, 29 * time.Second, 29 * time.Second} {
		clock.advance(d)
		if _, err := rw.Write([]byte("within the minute\n")); err != nil {
			t.Fatalf("write within the minute: %v", err)
		}
	}
	if renames != 1 {
		t.Fatalf("rename step ran %d times within the minute, want no retry", renames)
	}
	if got := countRotateFailedEvents(t, readFileBytes(t, path)); got != 1 {
		t.Fatalf("run_log_rotate_failed events within the minute = %d, want 1", got)
	}

	clock.advance(time.Second)
	if _, err := rw.Write([]byte("after the minute\n")); err != nil {
		t.Fatalf("write after the minute: %v", err)
	}
	if renames != 2 {
		t.Fatalf("rename step ran %d times after the minute, want the one retry", renames)
	}
	if got := countRotateFailedEvents(t, readFileBytes(t, path)); got != 2 {
		t.Fatalf("run_log_rotate_failed events after the minute = %d, want 2", got)
	}

	clock.advance(30 * time.Second)
	if _, err := rw.Write([]byte("within the next minute\n")); err != nil {
		t.Fatalf("write within the next minute: %v", err)
	}
	if renames != 2 {
		t.Fatalf("rename step ran %d times within the next minute, want no retry", renames)
	}
	if got := countRotateFailedEvents(t, readFileBytes(t, path)); got != 2 {
		t.Fatalf("run_log_rotate_failed events within the next minute = %d, want 2", got)
	}
}

// TestRotatingWriterResumesPartialRotationWithoutShiftingAgain checks that a
// retry after the shift succeeded and a later step failed keeps the
// generations continuous instead of shifting them a second time.
func TestRotatingWriterResumesPartialRotationWithoutShiftingAgain(t *testing.T) {
	for _, tc := range []struct {
		name   string
		inject func(t *testing.T, path string)
	}{
		{
			name: "renaming the current file fails",
			inject: func(t *testing.T, path string) {
				restore := rotateRename
				failed := false
				rotateRename = func(oldpath, newpath string) error {
					if !failed && oldpath == path {
						failed = true
						return errors.New("injected rename failure")
					}
					return restore(oldpath, newpath)
				}
				t.Cleanup(func() { rotateRename = restore })
			},
		},
		{
			name: "creating the new file fails",
			inject: func(t *testing.T, path string) {
				restore := rotateCreate
				failed := false
				rotateCreate = func(name string, mode os.FileMode) (*os.File, error) {
					if !failed {
						failed = true
						return nil, errors.New("injected create failure")
					}
					return restore(name, mode)
				}
				t.Cleanup(func() { rotateCreate = restore })
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rw, path := newTestRotatingWriter(t, 7)
			clock := &fakeClock{t: time.Unix(1_700_000_000, 0)}
			rw.now = clock.now
			if err := os.WriteFile(path, []byte("four\n"), 0o640); err != nil {
				t.Fatalf("seed current file: %v", err)
			}
			for name, content := range map[string]string{".1": "one\n", ".2": "two\n", ".3": "three\n"} {
				if err := os.WriteFile(path+name, []byte(content), 0o640); err != nil {
					t.Fatalf("seed %s: %v", name, err)
				}
			}
			tc.inject(t, path)

			if _, err := rw.Write([]byte("FIVE\n")); err != nil {
				t.Fatalf("write that fails the rotation: %v", err)
			}
			clock.advance(2 * time.Minute)
			if _, err := rw.Write([]byte("SIX\n")); err != nil {
				t.Fatalf("write that resumes the rotation: %v", err)
			}

			want := map[string]string{".1": "four\nFIVE\n", ".2": "one\n", ".3": "two\n", "": "SIX\n"}
			for name, content := range want {
				got := withoutRotateFailedLines(t, readFileBytes(t, path+name))
				if string(got) != content {
					t.Errorf("%s content = %q, want %q", nameOrCurrent(name), got, content)
				}
			}
			if _, err := os.Stat(path + ".4"); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("generation .4 exists beside %s, want none", path)
			}
			kept := withoutRotateFailedLines(t, bytes.Join(readGenerations(t, path), nil))
			full := []byte("three\ntwo\none\nfour\nFIVE\nSIX\n")
			if !bytes.HasSuffix(full, kept) {
				t.Errorf("kept files %q are not a contiguous tail of %q", kept, full)
			}
		})
	}
}

// TestRotatingWriterRecoversFromPostCreateFailure checks that a rotation step
// failing after the exclusive create does not wedge the writer: the next
// rotation reuses the file the previous attempt already switched a target to,
// or creates a fresh one when no target points at it, so the old content stays
// in .1 and later writes reach the current file.
func TestRotatingWriterRecoversFromPostCreateFailure(t *testing.T) {
	for _, tc := range []struct {
		name       string
		failTarget int
		writes     []string
		want       map[string]string
	}{
		{
			name:       "duplicating onto the current target fails",
			failTarget: 0,
			writes:     []string{"FIVE\n", "SIX\n"},
			want:       map[string]string{".1": "four\nFIVE\n", ".2": "one\n", ".3": "two\n", "": "SIX\n"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rw, path := newTestRotatingWriter(t, 7)
			rw.targets = append(rw.targets, openTestTarget(t, path+".stdout", 0o640))
			clock := &fakeClock{t: time.Unix(1_700_000_000, 0)}
			rw.now = clock.now
			if err := os.WriteFile(path, []byte("four\n"), 0o640); err != nil {
				t.Fatalf("seed current file: %v", err)
			}
			for name, content := range map[string]string{".1": "one\n", ".2": "two\n", ".3": "three\n"} {
				if err := os.WriteFile(path+name, []byte(content), 0o640); err != nil {
					t.Fatalf("seed %s: %v", name, err)
				}
			}

			restore := rotateDup
			failed := false
			rotateDup = func(fd, target int) error {
				if !failed && target == rw.targets[tc.failTarget] {
					failed = true
					return errors.New("injected dup failure")
				}
				return restore(fd, target)
			}
			t.Cleanup(func() { rotateDup = restore })

			for i, text := range tc.writes {
				if i > 0 {
					clock.advance(2 * time.Minute)
				}
				if _, err := rw.Write([]byte(text)); err != nil {
					t.Fatalf("write %q: %v", text, err)
				}
			}

			for name, content := range tc.want {
				got := withoutRotateFailedLines(t, readFileBytes(t, path+name))
				if string(got) != content {
					t.Errorf("%s content = %q, want %q", nameOrCurrent(name), got, content)
				}
			}
			var fd, named syscall.Stat_t
			if err := syscall.Fstat(rw.targets[0], &fd); err != nil {
				t.Fatalf("fstat the current target: %v", err)
			}
			info, err := os.Stat(path)
			if err != nil {
				t.Fatalf("stat %s: %v", path, err)
			}
			st, ok := info.Sys().(*syscall.Stat_t)
			if !ok {
				t.Fatalf("stat of %s is %T, want *syscall.Stat_t", path, info.Sys())
			}
			named = *st
			if fd.Dev != named.Dev || fd.Ino != named.Ino {
				t.Errorf("the current target identity %d:%d does not match %s (%d:%d)", fd.Dev, fd.Ino, path, named.Dev, named.Ino)
			}
			if _, err := os.Stat(path + ".4"); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("generation .4 exists beside %s, want none", path)
			}
		})
	}
}

// TestRotatingWriterRetriesUnfinishedStageAfterTheInterval checks that a rotation
// whose duplication onto a second target failed resumes at the first write after
// the retry interval even though that write stays well within the cap, so the
// late target follows the current file instead of lagging on the previous one
// until the file grows to the cap.
func TestRotatingWriterRetriesUnfinishedStageAfterTheInterval(t *testing.T) {
	const capSize = 4096
	rw, path := newTestRotatingWriter(t, capSize)
	rw.targets = append(rw.targets, openTestTarget(t, path+".stdout", 0o640))
	clock := &fakeClock{t: time.Unix(1_700_000_000, 0)}
	rw.now = clock.now

	// The seed leaves one record's worth of room, so the first write passes the
	// cap while the failure record and the writes after it stay far below it.
	seed := strings.Repeat("x", capSize-7) + "\n"
	if err := os.WriteFile(path, []byte(seed), 0o640); err != nil {
		t.Fatalf("seed current file: %v", err)
	}
	for name, content := range map[string]string{".1": "one\n", ".2": "two\n", ".3": "three\n"} {
		if err := os.WriteFile(path+name, []byte(content), 0o640); err != nil {
			t.Fatalf("seed %s: %v", name, err)
		}
	}

	restore := rotateDup
	failed := false
	rotateDup = func(fd, target int) error {
		if !failed && target == rw.targets[1] {
			failed = true
			return errors.New("injected dup failure")
		}
		return restore(fd, target)
	}
	t.Cleanup(func() { rotateDup = restore })

	first := "first-write\n"
	if _, err := rw.Write([]byte(first)); err != nil {
		t.Fatalf("write that fails the duplication: %v", err)
	}
	clock.advance(2 * time.Minute)
	second := "next\n"
	if _, err := rw.Write([]byte(second)); err != nil {
		t.Fatalf("write that resumes the rotation: %v", err)
	}

	var current, late syscall.Stat_t
	if err := syscall.Fstat(rw.targets[0], &current); err != nil {
		t.Fatalf("fstat the current target: %v", err)
	}
	if err := syscall.Fstat(rw.targets[1], &late); err != nil {
		t.Fatalf("fstat the second target: %v", err)
	}
	if current.Dev != late.Dev || current.Ino != late.Ino {
		t.Fatalf("the second target %d:%d did not follow the current file %d:%d after the retry", late.Dev, late.Ino, current.Dev, current.Ino)
	}
	if got := withoutRotateFailedLines(t, readFileBytes(t, path)); string(got) != first+second {
		t.Errorf("current file = %q, want %q", got, first+second)
	}
	if got := withoutRotateFailedLines(t, readFileBytes(t, path+".1")); string(got) != seed {
		t.Errorf(".1 = %q, want the previous current file", got)
	}

	// The next rotation past the cap shifts the current file whole, so the two
	// writes become a generation instead of accumulating in the new file.
	clock.advance(2 * time.Minute)
	third := strings.Repeat("y", capSize)
	if _, err := rw.Write([]byte(third)); err != nil {
		t.Fatalf("write past the cap: %v", err)
	}
	if got := withoutRotateFailedLines(t, readFileBytes(t, path+".1")); string(got) != first+second {
		t.Errorf(".1 after the next rotation = %q, want %q", got, first+second)
	}
	if got := readFileBytes(t, path); !bytes.Equal(got, []byte(third)) {
		t.Errorf("current file after the next rotation is %d bytes, want the %d-byte write whole", len(got), len(third))
	}
	if _, err := os.Stat(path + ".4"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("generation .4 exists beside %s, want none", path)
	}
}

func nameOrCurrent(name string) string {
	if name == "" {
		return "current file"
	}
	return name
}

// TestServiceOutputInert checks that ServiceOutput returns its writer when the
// variable is unset or names something other than descriptor 2's file.
func TestServiceOutputInert(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "broker.log")
	if err := os.WriteFile(logPath, nil, 0o600); err != nil {
		t.Fatalf("write log: %v", err)
	}
	otherPath := filepath.Join(dir, "other.log")
	if err := os.WriteFile(otherPath, nil, 0o600); err != nil {
		t.Fatalf("write other: %v", err)
	}
	linkPath := filepath.Join(dir, "link.log")
	if err := os.Symlink(logPath, linkPath); err != nil {
		t.Fatalf("symlink: %v", err)
	}

	for _, tc := range []struct {
		name  string
		value string
	}{
		{"unset", ""},
		{"another file", otherPath},
		{"symbolic link", linkPath},
		{"directory", dir},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("PEERS_RUN_LOG", tc.value)
			if got := ServiceOutput(os.Stderr); got != os.Stderr {
				t.Fatalf("ServiceOutput engaged with %s, want the given writer", tc.name)
			}
		})
	}
}

// TestServiceOutputIgnoresOtherWriters checks that a writer other than the
// process's standard error is returned unchanged even when the variable names
// its file.
func TestServiceOutputIgnoresOtherWriters(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "broker.log")
	if err := os.WriteFile(logPath, nil, 0o600); err != nil {
		t.Fatalf("write log: %v", err)
	}
	t.Setenv("PEERS_RUN_LOG", logPath)

	var buf bytes.Buffer
	if got := ServiceOutput(&buf); got != &buf {
		t.Fatal("ServiceOutput engaged for a buffer")
	}
	f, err := os.OpenFile(filepath.Join(dir, "other.log"), os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatalf("open other: %v", err)
	}
	defer func() { _ = f.Close() }()
	if got := ServiceOutput(f); got != f {
		t.Fatal("ServiceOutput engaged for another file")
	}
}

// TestServiceOutputSubprocess re-executes the test binary with descriptor 2 on
// a file, so ServiceOutput meets its activation conditions on the real
// descriptor rather than on a writer a test replaced.
func TestServiceOutputSubprocess(t *testing.T) {
	if mode := os.Getenv(runLogChildMode); mode != "" {
		runLogChild(t, mode)
		return
	}

	t.Run("rotates through descriptors 1 and 2", func(t *testing.T) {
		dir := t.TempDir()
		logPath := filepath.Join(dir, "broker.log")
		identityPath := filepath.Join(dir, "identity")
		logFile, err := os.OpenFile(logPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o640)
		if err != nil {
			t.Fatalf("open log: %v", err)
		}
		defer func() { _ = logFile.Close() }()

		runChild(t, "rotate", logFile, logFile,
			"PEERS_RUN_LOG="+logPath,
			runLogChildIdentity+"="+identityPath,
		)

		data := readFileBytes(t, logPath)
		if !bytes.Contains(data, []byte("line-199\n")) {
			t.Fatalf("the last record is not in %s: %s", logPath, data)
		}
		for _, n := range []string{"1", "2", "3"} {
			if _, err := os.Stat(logPath + "." + n); err != nil {
				t.Errorf("generation .%s is missing: %v", n, err)
			}
		}
		if _, err := os.Stat(logPath + ".4"); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("generation .4 exists, want none")
		}

		info, err := os.Stat(logPath)
		if err != nil {
			t.Fatalf("stat log: %v", err)
		}
		st, ok := info.Sys().(*syscall.Stat_t)
		if !ok {
			t.Fatalf("stat of %s is %T, want *syscall.Stat_t", logPath, info.Sys())
		}
		want := fmt.Sprintf("%d %d", st.Dev, st.Ino)
		lines := strings.Split(strings.TrimSpace(string(readFileBytes(t, identityPath))), "\n")
		if len(lines) != 2 {
			t.Fatalf("child identity lines = %q, want 2", lines)
		}
		for i, line := range lines {
			if line != want {
				t.Errorf("descriptor %d identity = %q, want %q (the current file)", i+1, line, want)
			}
		}
	})

	t.Run("leaves descriptor 1 on its own file", func(t *testing.T) {
		dir := t.TempDir()
		logPath := filepath.Join(dir, "broker.log")
		otherPath := filepath.Join(dir, "stdout.log")
		identityPath := filepath.Join(dir, "identity")
		logFile, err := os.OpenFile(logPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o640)
		if err != nil {
			t.Fatalf("open log: %v", err)
		}
		defer func() { _ = logFile.Close() }()
		otherFile, err := os.OpenFile(otherPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o640)
		if err != nil {
			t.Fatalf("open stdout file: %v", err)
		}
		defer func() { _ = otherFile.Close() }()

		runChild(t, "split", otherFile, logFile,
			"PEERS_RUN_LOG="+logPath,
			runLogChildIdentity+"="+identityPath,
		)

		logInfo, err := os.Stat(logPath)
		if err != nil {
			t.Fatalf("stat log: %v", err)
		}
		logStat, ok := logInfo.Sys().(*syscall.Stat_t)
		if !ok {
			t.Fatalf("stat of %s is %T, want *syscall.Stat_t", logPath, logInfo.Sys())
		}
		otherInfo, err := os.Stat(otherPath)
		if err != nil {
			t.Fatalf("stat stdout file: %v", err)
		}
		otherStat, ok := otherInfo.Sys().(*syscall.Stat_t)
		if !ok {
			t.Fatalf("stat of %s is %T, want *syscall.Stat_t", otherPath, otherInfo.Sys())
		}
		lines := strings.Split(strings.TrimSpace(string(readFileBytes(t, identityPath))), "\n")
		if len(lines) != 2 {
			t.Fatalf("child identity lines = %q, want 2", lines)
		}
		if want := fmt.Sprintf("%d %d", otherStat.Dev, otherStat.Ino); lines[0] != want {
			t.Errorf("descriptor 1 identity = %q, want %q (its own file)", lines[0], want)
		}
		if want := fmt.Sprintf("%d %d", logStat.Dev, logStat.Ino); lines[1] != want {
			t.Errorf("descriptor 2 identity = %q, want %q (the current file)", lines[1], want)
		}
		if data := readFileBytes(t, otherPath); bytes.Contains(data, []byte("line-")) {
			t.Errorf("the run log was written to descriptor 1's file: %q", data)
		}
	})

	for _, tc := range []struct {
		name   string
		target string
		pipe   bool
	}{
		{"another file", "other", false},
		{"symbolic link", "symlink", false},
		{"directory", "directory", false},
		{"descriptor 2 is a pipe", "logfile", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			logPath := filepath.Join(dir, "broker.log")
			logFile, err := os.OpenFile(logPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o640)
			if err != nil {
				t.Fatalf("open log: %v", err)
			}
			defer func() { _ = logFile.Close() }()
			otherPath := filepath.Join(dir, "other.log")
			if err := os.WriteFile(otherPath, nil, 0o600); err != nil {
				t.Fatalf("write other: %v", err)
			}
			linkPath := filepath.Join(dir, "link.log")
			if err := os.Symlink(logPath, linkPath); err != nil {
				t.Fatalf("symlink: %v", err)
			}

			target := map[string]string{
				"other":     otherPath,
				"symlink":   linkPath,
				"directory": dir,
				"logfile":   logPath,
			}[tc.target]

			stderr := logFile
			if tc.pipe {
				reader, writer, err := os.Pipe()
				if err != nil {
					t.Fatalf("pipe: %v", err)
				}
				defer func() { _ = reader.Close() }()
				defer func() { _ = writer.Close() }()
				stderr = writer
			}
			identityPath := filepath.Join(dir, "identity")
			runChild(t, "inert", logFile, stderr,
				"PEERS_RUN_LOG="+target,
				runLogChildIdentity+"="+identityPath,
			)
			if got := strings.TrimSpace(string(readFileBytes(t, identityPath))); got != "inert" {
				t.Errorf("child identity = %q, want inert", got)
			}
		})
	}
}

// runChild runs the test binary's child branch with descriptor 1 on stdout and
// descriptor 2 on stderr.
func runChild(t *testing.T, mode string, stdout, stderr *os.File, extra ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestServiceOutputSubprocess$")
	cmd.Env = append(childEnvironment(), append([]string{runLogChildMode + "=" + mode}, extra...)...)
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("child %q failed: %v", mode, err)
	}
}

// childEnvironment drops the child-only variables an outer test may have set so
// each child sees only its own.
func childEnvironment() []string {
	var env []string
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "PEERS_RUN_LOG=") ||
			strings.HasPrefix(kv, runLogChildMode+"=") ||
			strings.HasPrefix(kv, runLogChildIdentity+"=") {
			continue
		}
		env = append(env, kv)
	}
	return env
}

// runLogChild is the child half of TestServiceOutputSubprocess. It ends with
// os.Exit so the test framework writes no PASS line into the run log.
func runLogChild(t *testing.T, mode string) {
	t.Helper()
	switch mode {
	case "rotate", "split":
		out := ServiceOutput(os.Stderr)
		rw, ok := out.(*rotatingWriter)
		if !ok {
			t.Fatalf("ServiceOutput did not engage for %s", os.Getenv("PEERS_RUN_LOG"))
		}
		wantTargets := 2
		if mode == "split" {
			wantTargets = 1
		}
		if len(rw.targets) != wantTargets {
			t.Fatalf("targets = %v, want %d descriptors", rw.targets, wantTargets)
		}
		rw.cap = 64
		rw.generations = 3
		for i := 0; i < 200; i++ {
			if _, err := fmt.Fprintf(rw, "line-%03d\n", i); err != nil {
				t.Fatalf("write %d: %v", i, err)
			}
		}
		writeChildIdentity(t, descriptorIdentity(t, 1)+"\n"+descriptorIdentity(t, 2)+"\n")
	default:
		if got := ServiceOutput(os.Stderr); got != os.Stderr {
			t.Fatalf("ServiceOutput engaged with %s", os.Getenv("PEERS_RUN_LOG"))
		}
		writeChildIdentity(t, "inert\n")
	}
	os.Exit(0)
}

func descriptorIdentity(t *testing.T, fd int) string {
	t.Helper()
	var st syscall.Stat_t
	if err := syscall.Fstat(fd, &st); err != nil {
		t.Fatalf("fstat %d: %v", fd, err)
	}
	return fmt.Sprintf("%d %d", st.Dev, st.Ino)
}

func writeChildIdentity(t *testing.T, text string) {
	t.Helper()
	path := os.Getenv(runLogChildIdentity)
	if path == "" {
		t.Fatal("no identity file was named")
	}
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatalf("write identity: %v", err)
	}
}
