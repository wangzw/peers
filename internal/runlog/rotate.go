package runlog

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"syscall"
	"time"
)

// runLogGenerations is how many rotated run-log files the writer keeps beside
// the current file.
const runLogGenerations = 3

// rotateRetryInterval bounds how often a failed rotation is retried and how
// often its failure is written to the run log.
const rotateRetryInterval = time.Minute

// ServiceOutput returns the writer the run log writes through. It returns w
// unchanged unless w is the process's standard error and PEERS_RUN_LOG names a
// regular file that descriptor 2 writes to; only then does it return a writer
// that rotates that file.
func ServiceOutput(w io.Writer) io.Writer {
	f, ok := w.(*os.File)
	if !ok || f != os.Stderr {
		return w
	}
	path := os.Getenv("PEERS_RUN_LOG")
	if path == "" {
		return w
	}
	named, err := os.Lstat(path)
	if err != nil || !named.Mode().IsRegular() {
		return w
	}
	open, err := os.Stderr.Stat()
	if err != nil || !open.Mode().IsRegular() || !os.SameFile(named, open) {
		return w
	}
	targets := []int{2}
	if sameFileDescriptors(1, 2) {
		targets = append(targets, 1)
	}
	return &rotatingWriter{
		path:        path,
		cap:         runLogCap(),
		generations: runLogGenerations,
		targets:     targets,
	}
}

// sameFileDescriptors reports whether two descriptors refer to the same file.
func sameFileDescriptors(a, b int) bool {
	var sa, sb syscall.Stat_t
	if err := syscall.Fstat(a, &sa); err != nil {
		return false
	}
	if err := syscall.Fstat(b, &sb); err != nil {
		return false
	}
	return sa.Dev == sb.Dev && sa.Ino == sb.Ino
}

// rotateStage is how far a rotation got before a step failed, so the next
// write resumes there instead of shifting a generation twice.
type rotateStage int

const (
	rotateIdle rotateStage = iota
	// rotateShifted: the generations are shifted; renaming the current file remains.
	rotateShifted
	// rotateRenamed: the current file is renamed to .1; creating the next remains.
	rotateRenamed
)

// rotateRename, rotateCreate and rotateDup are a rotation's steps; they are
// seams for the failed-step paths.
var (
	rotateRename = os.Rename
	rotateCreate = func(path string, mode os.FileMode) (*os.File, error) {
		return os.OpenFile(path,
			os.O_WRONLY|os.O_CREATE|os.O_EXCL|os.O_APPEND|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, mode)
	}
	rotateDup = dupOnto
)

// rotatingWriter writes to the first of its target descriptors and, before a
// write would push a non-empty file past cap, renames the file to the first
// generation, creates a new one, and duplicates it onto every target.
type rotatingWriter struct {
	path        string
	cap         int64
	generations int
	targets     []int
	now         func() time.Time

	stage   rotateStage
	retryAt time.Time
}

func (w *rotatingWriter) clock() time.Time {
	if w.now != nil {
		return w.now()
	}
	return time.Now()
}

// Write rotates when the file is not empty and the write would pass the cap,
// then writes p whole. A failed rotation keeps writing to the file it holds and
// is retried at most once a minute, at the first write after that interval.
func (w *rotatingWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	now := w.clock()
	if w.rotationPending(now, len(p)) {
		if err := w.rotate(); err != nil {
			w.retryAt = now.Add(rotateRetryInterval)
			w.logFailure(err)
		} else {
			w.retryAt = time.Time{}
		}
	}
	return w.write(p)
}

// rotationPending reports whether this write should rotate. An unfinished
// rotation is retried at the first write past its retry time whatever that
// write's size, so the descriptors it left behind are switched again without
// waiting for the cap. Otherwise a rotation begins once the write would pass
// the cap on a file that already holds something.
func (w *rotatingWriter) rotationPending(now time.Time, n int) bool {
	if now.Before(w.retryAt) {
		return false
	}
	if w.stage != rotateIdle {
		return true
	}
	return w.rotationDue(n)
}

// rotationDue reports whether writing n more bytes would pass the cap on a file
// that already holds something.
func (w *rotatingWriter) rotationDue(n int) bool {
	var st syscall.Stat_t
	if err := syscall.Fstat(w.targets[0], &st); err != nil {
		return false
	}
	return st.Size > 0 && st.Size+int64(n) > w.cap
}

// rotate shifts the generations, renames the current file to the first
// generation, and creates and switches to a new current file with the old
// file's mode and owner. A failed step leaves the stage so the next attempt
// continues there.
func (w *rotatingWriter) rotate() error {
	var st syscall.Stat_t
	if err := syscall.Fstat(w.targets[0], &st); err != nil {
		return err
	}
	switch w.stage {
	case rotateIdle:
		if err := w.shiftGenerations(); err != nil {
			return err
		}
		w.stage = rotateShifted
		fallthrough
	case rotateShifted:
		// A missing current file is tolerated: rotation creates the next one
		// either way.
		if err := rotateRename(w.path, generationPath(w.path, 1)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		w.stage = rotateRenamed
		fallthrough
	case rotateRenamed:
		if err := w.createRotated(&st); err != nil {
			return err
		}
		w.stage = rotateIdle
	}
	return nil
}

// shiftGenerations renames each generation to the next one, from the highest
// down, tolerating a generation that does not exist.
func (w *rotatingWriter) shiftGenerations() error {
	for k := w.generations - 1; k >= 1; k-- {
		err := rotateRename(generationPath(w.path, k), generationPath(w.path, k+1))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

// createRotated opens the file rotation continues in, gives it the replaced
// file's mode and owner, and duplicates it onto every target. A step that fails
// after the create removes that file again, so the next attempt's exclusive
// create does not find it.
func (w *rotatingWriter) createRotated(st *syscall.Stat_t) error {
	f, err := rotateCreate(w.path, os.FileMode(st.Mode&0o7777))
	if errors.Is(err, os.ErrExist) {
		f, err = w.reuseCreated()
	}
	if err != nil {
		return err
	}
	fd := int(f.Fd())
	if err := syscall.Fchmod(fd, uint32(st.Mode)&0o7777); err != nil {
		w.discardCreated(f)
		return err
	}
	var created syscall.Stat_t
	if err := syscall.Fstat(fd, &created); err != nil {
		w.discardCreated(f)
		return err
	}
	if created.Uid != st.Uid || created.Gid != st.Gid {
		if err := syscall.Fchown(fd, int(st.Uid), int(st.Gid)); err != nil {
			w.discardCreated(f)
			return err
		}
	}
	// Descriptors 1 and 2 stay without close-on-exec, as launchd left them.
	for _, target := range w.targets {
		if err := rotateDup(fd, target); err != nil {
			w.discardCreated(f)
			return err
		}
	}
	// The descriptors are switched, so the rotation is complete even if closing
	// the staging descriptor fails.
	_ = f.Close()
	return nil
}

// reuseCreated opens the file an earlier attempt created and switched a target
// to before a later step failed, so the retry continues in it instead of
// failing on the exclusive create. It refuses a file no target points at, since
// that one is not the writer's.
func (w *rotatingWriter) reuseCreated() (*os.File, error) {
	f, err := os.OpenFile(w.path, os.O_WRONLY|os.O_APPEND|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	var opened syscall.Stat_t
	if err := syscall.Fstat(int(f.Fd()), &opened); err != nil {
		_ = f.Close()
		return nil, err
	}
	for _, target := range w.targets {
		var t syscall.Stat_t
		if err := syscall.Fstat(target, &t); err == nil && t.Dev == opened.Dev && t.Ino == opened.Ino {
			return f, nil
		}
	}
	_ = f.Close()
	return nil, fmt.Errorf("%w: %s", os.ErrExist, w.path)
}

// discardCreated removes the file createRotated opened when a later step fails,
// unless a target was already switched to it, in which case the retry reuses it.
// It removes only while the path still names that file; another process may
// have replaced it in between.
func (w *rotatingWriter) discardCreated(f *os.File) {
	var created, named syscall.Stat_t
	if err := syscall.Fstat(int(f.Fd()), &created); err == nil && !w.targetShares(created) {
		if err := syscall.Lstat(w.path, &named); err == nil &&
			named.Dev == created.Dev && named.Ino == created.Ino {
			_ = os.Remove(w.path)
		}
	}
	_ = f.Close()
}

// targetShares reports whether any target already refers to created.
func (w *rotatingWriter) targetShares(created syscall.Stat_t) bool {
	for _, target := range w.targets {
		var t syscall.Stat_t
		if err := syscall.Fstat(target, &t); err == nil && t.Dev == created.Dev && t.Ino == created.Ino {
			return true
		}
	}
	return false
}

// generationPath returns the path of the n-th rotated generation of the log at
// path.
func generationPath(path string, n int) string {
	return path + "." + strconv.Itoa(n)
}

// write sends p to the first target descriptor in full.
func (w *rotatingWriter) write(p []byte) (int, error) {
	written := 0
	for written < len(p) {
		n, err := syscall.Write(w.targets[0], p[written:])
		if n > 0 {
			written += n
		}
		if err != nil {
			if errors.Is(err, syscall.EINTR) {
				continue
			}
			return written, err
		}
		if n == 0 {
			return written, io.ErrShortWrite
		}
	}
	return written, nil
}

// logFailure writes the run_log_rotate_failed record. It is called only when a
// rotation attempt is allowed, so the retry interval keeps it to one a minute.
func (w *rotatingWriter) logFailure(err error) {
	now := w.clock()
	record, merr := json.Marshal(struct {
		Time  string `json:"time"`
		Level string `json:"level"`
		Event string `json:"event"`
		Error string `json:"error"`
	}{
		Time:  now.UTC().Format(time.RFC3339Nano),
		Level: "ERROR",
		Event: "run_log_rotate_failed",
		Error: err.Error(),
	})
	if merr != nil {
		return
	}
	_, _ = w.write(append(record, '\n'))
}
