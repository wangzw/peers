package config

import (
	"bufio"
	"bytes"
	"container/heap"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"
)

// auditSizeUnit is the byte size of the log.audit_max_mib unit. The
// peers_testenv build replaces it with 1 KiB when PEERS_TEST_LOG_SIZE_KIB is 1.
var auditSizeUnit int64 = 1 << 20

const (
	auditFileMode os.FileMode = 0o600
	// auditDirMode is only the fallback for the audit log's parent directory;
	// Load creates that directory with the mode the deployment needs, so this
	// value matters only when the directory disappears in between.
	auditDirMode os.FileMode = 0o700

	auditMergeWindow       = 10 * time.Minute
	auditMaxPendingWindows = 256
	auditOverflowDetail    = "other sources"
	auditTimeLayout        = "2006-01-02T15:04:05.000000000Z"
	// auditMaxFileDetailBytes bounds a file event's detail, which the writer
	// composes.
	auditMaxFileDetailBytes = 1024
)

var errAuditClosed = errors.New("the audit log is closed")

// auditLimits is the rotation size and generation count in effect for one
// write.
type auditLimits struct {
	maxBytes int64
	keep     int
}

// auditRotateStage is how far a rotation got before a step failed, so the next
// write resumes at the failed step instead of shifting a generation twice.
type auditRotateStage int

const (
	rotateIdle auditRotateStage = iota
	// rotateRemoved: the generations at or beyond keep are gone; the shifts remain.
	rotateRemoved
	// rotateShifted: every generation is shifted; renaming the current file remains.
	rotateShifted
	// rotateRenamed: the current file is renamed to .1; creating the next remains.
	rotateRenamed
)

type auditTimer interface {
	Stop()
}

type realAuditTimer struct{ timer *time.Timer }

func (t realAuditTimer) Stop() { t.timer.Stop() }

func newRealAuditTimer(d time.Duration, f func()) auditTimer {
	return realAuditTimer{timer: time.AfterFunc(d, f)}
}

type pendingAudit struct {
	key         string
	event       Event
	started     time.Time
	occurrences uint64
	summary     bool
	file        bool
	index       int
}

func (p *pendingAudit) deadline() time.Time {
	return p.started.Add(auditMergeWindow)
}

func (p *pendingAudit) withinMergeWindow(t time.Time) bool {
	return !t.Before(p.started) && t.Sub(p.started) <= auditMergeWindow
}

type auditExpiryHeap []*pendingAudit

func (h auditExpiryHeap) Len() int { return len(h) }

func (h auditExpiryHeap) Less(i, j int) bool {
	di, dj := h[i].deadline(), h[j].deadline()
	if !di.Equal(dj) {
		return di.Before(dj)
	}
	if h[i].summary != h[j].summary {
		return !h[i].summary
	}
	return h[i].key < h[j].key
}

func (h auditExpiryHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}

func (h *auditExpiryHeap) Push(x any) {
	window := x.(*pendingAudit)
	window.index = len(*h)
	*h = append(*h, window)
}

func (h *auditExpiryHeap) Pop() any {
	old := *h
	n := len(old)
	window := old[n-1]
	old[n-1] = nil
	window.index = -1
	*h = old[:n-1]
	return window
}

// auditLog serializes access to the audit file with its own mutex, independent
// of core.mu because Audit may run while a configuration change holds core.mu.
type auditLog struct {
	mu sync.Mutex
	// file is the audit file; nil for an embedded Broker without a persistence
	// directory, whose records are written as run-log events instead.
	file   *os.File
	path   string
	now    func() time.Time
	logger *slog.Logger
	closed bool
	// ensureStateDir creates the state directory of a log kept there; nil for
	// a log outside a state directory, such as the system audit log.
	ensureStateDir func() error
	// repairModes reports whether OpenOwned repairs a loose mode on the audit
	// log and its generations: true for a log in the state directory, false for
	// the system audit log.
	repairModes bool

	// limits returns the rotation limits; nil turns rotation off, as in the
	// one-shot AppendAudit helper.
	limits      func() auditLimits
	rotateStage auditRotateStage
	// rotateShiftNext is the generation the next shift step starts from; the
	// generations above it already moved.
	rotateShiftNext int
	// rotateFailedAt limits the failure event to once a minute.
	rotateFailedAt time.Time

	// afterFunc schedules the window-expiry callback; tests replace it to fire
	// the callback on command.
	afterFunc func(time.Duration, func()) auditTimer

	pending     map[string]*pendingAudit
	summary     map[EventKind]*pendingAudit
	fileWindows map[string]*pendingAudit
	expiry      auditExpiryHeap
	timer       auditTimer
	timerDue    time.Time
	// timerGen identifies the current timer, so a callback from a stopped or
	// replaced timer does nothing.
	timerGen uint64

	// scannedWindows counts the windows the expiry code examines; it is guarded
	// by mu and lets a test prove an append does not scan every open window.
	scannedWindows uint64
}

func openAudit(path string, now func() time.Time, logger *slog.Logger) (*auditLog, error) {
	return openAuditWithDirMode(path, auditDirMode, now, logger)
}

func openAuditWithDirMode(path string, dirMode os.FileMode, now func() time.Time, logger *slog.Logger) (*auditLog, error) {
	return openAuditAt(path, dirMode, nil, now, logger)
}

// openAuditForPaths opens the audit log of a loaded PathSet. A log in the
// state directory ensures that directory first, and recreates it before
// reopening a removed log.
func openAuditForPaths(paths PathSet, now func() time.Time, logger *slog.Logger) (*auditLog, error) {
	if !paths.InMemory && paths.StateDir != "" && filepath.Dir(paths.AuditLog) == paths.StateDir {
		return openAuditAt(paths.AuditLog, auditDirMode, func() error {
			return ensureStateDir(paths, logger)
		}, now, logger)
	}
	return openAudit(paths.AuditLog, now, logger)
}

func openAuditAt(path string, dirMode os.FileMode, ensureStateDir func() error, now func() time.Time, logger *slog.Logger) (*auditLog, error) {
	if path == "" {
		return nil, errors.New("the audit log path is empty")
	}
	if now == nil {
		now = time.Now
	}
	if logger == nil {
		logger = slog.Default()
	}
	if ensureStateDir != nil {
		if err := ensureStateDir(); err != nil {
			return nil, fmt.Errorf("cannot create the audit log directory %s: %w", filepath.Dir(path), err)
		}
	} else if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, dirMode); err != nil {
			return nil, fmt.Errorf("cannot create the audit log directory %s: %w", dir, err)
		}
	}
	repair := ensureStateDir != nil
	file, err := auditCreateFile(path, logger, repair)
	if err != nil {
		return nil, fmt.Errorf("cannot open the audit log %s: %w", path, err)
	}
	if err := terminatePartialLine(file); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("cannot repair the audit log %s: %w", path, err)
	}
	return &auditLog{
		file:           file,
		path:           path,
		now:            now,
		logger:         logger,
		afterFunc:      newRealAuditTimer,
		ensureStateDir: ensureStateDir,
		repairModes:    repair,
		pending:        make(map[string]*pendingAudit),
		summary:        make(map[EventKind]*pendingAudit),
		fileWindows:    make(map[string]*pendingAudit),
	}, nil
}

// newMemoryAudit builds the audit log of an embedded Broker without a
// persistence directory. It merges in the same windows as the file log and
// writes each record, a window's summary included, as a run-log event instead of
// a file line.
func newMemoryAudit(now func() time.Time, logger *slog.Logger) *auditLog {
	if now == nil {
		now = time.Now
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &auditLog{
		now:         now,
		logger:      logger,
		afterFunc:   newRealAuditTimer,
		pending:     make(map[string]*pendingAudit),
		summary:     make(map[EventKind]*pendingAudit),
		fileWindows: make(map[string]*pendingAudit),
	}
}

// auditCreateFile creates or opens the current audit file; a seam for the open.
var auditCreateFile = createOrOpenAuditFile

// auditOpenAttempts bounds the opens of one audit file when the ownership
// check sees the path change while it was being opened. A rotation renames the
// current file and creates the next, so the next attempt reaches the current
// generation; a path that keeps changing is still refused with ErrNotOwned.
const auditOpenAttempts = 3

// auditOpenFile opens an audit file through OpenOwned when repair is set, so a
// log in the state directory gets the ownership checks and mode repair; a log
// outside the state directory, such as the system audit log, gets the checks
// without changing its mode. A changed path is retried because a concurrent
// rotation renames the current audit file; every other refusal is returned
// without retrying.
func auditOpenFile(path string, flag int, logger *slog.Logger, repair bool) (*os.File, error) {
	var err error
	for attempt := 0; attempt < auditOpenAttempts; attempt++ {
		var file *os.File
		if repair {
			file, err = openOwned(path, false, flag, logger)
		} else {
			file, err = OpenOwnedUnrepaired(path, false, flag)
		}
		if err == nil {
			return file, nil
		}
		if !errors.Is(err, errOwnedChanged) {
			return nil, err
		}
	}
	return nil, err
}

// auditCreateExclusive creates the audit file exclusively, refusing an existing
// symbolic link or another account's file.
var auditCreateExclusive = func(path string, logger *slog.Logger, repair bool) (*os.File, error) {
	return auditOpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL|os.O_APPEND, logger, repair)
}

var auditChmodFile = func(file *os.File, mode os.FileMode) error { return file.Chmod(mode) }

// auditOpenExistingFile opens the audit file the exclusive create found already
// present, repairing a loose mode only for a log in the state directory; a seam
// for a rotation that renames it away between the two opens.
var auditOpenExistingFile = func(path string, logger *slog.Logger, repair bool) (*os.File, error) {
	return auditOpenFile(path, os.O_RDWR|os.O_APPEND, logger, repair)
}

// auditRotateOpenFile creates or opens the file a rotation continues in and
// the file recreated when the audit log disappears. It is a seam for the
// failed-create path.
var auditRotateOpenFile = func(path string, mode os.FileMode, logger *slog.Logger, repair bool) (*os.File, error) {
	return auditOpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, logger, repair)
}

// auditRenameFile is the rename a rotation step uses; a seam for the
// failed-rename path.
var auditRenameFile = os.Rename

// auditOpenGeneration opens a rotated audit file; a seam so a test can count
// the files a limited read opens.
var auditOpenGeneration = func(path string, logger *slog.Logger, repair bool) (*os.File, error) {
	return auditOpenFile(path, os.O_RDONLY, logger, repair)
}

// auditCreateAttempts bounds the exclusive-create retries of one open. A
// rotation renames the current file away and creates the next one, so an open
// that finds the file gone between its exclusive create and its plain open
// retries the create and writes to whichever generation is current.
const auditCreateAttempts = 3

// The explicit chmod corrects a restrictive umask; OpenOwned checks the type,
// owner and mode of an existing file and repairs a loose mode for a log in the
// state directory.
func createOrOpenAuditFile(path string, logger *slog.Logger, repair bool) (*os.File, error) {
	var missed error
	for attempt := 0; attempt < auditCreateAttempts; attempt++ {
		file, err := auditCreateExclusive(path, logger, repair)
		if err == nil {
			if chmodErr := auditChmodFile(file, auditFileMode); chmodErr != nil {
				_ = file.Close()
				return nil, chmodErr
			}
			return file, nil
		}
		if errors.Is(err, os.ErrNotExist) {
			missed = err
			continue
		}
		if !errors.Is(err, os.ErrExist) {
			return nil, err
		}
		file, err = auditOpenExistingFile(path, logger, repair)
		if err == nil {
			return file, nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		missed = err
	}
	return nil, missed
}

func terminatePartialLine(file *os.File) error {
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if info.Size() == 0 {
		return nil
	}
	last := make([]byte, 1)
	if _, err := file.ReadAt(last, info.Size()-1); err != nil {
		return err
	}
	if last[0] == '\n' {
		return nil
	}
	_, err = file.Write([]byte{'\n'})
	return err
}

func (a *auditLog) append(e Event) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return errAuditClosed
	}
	if !validEventKind(e.Event) {
		a.logger.Error("config_audit_unknown_kind", "audit_event", string(e.Event))
		return fmt.Errorf("unknown audit event kind %q", e.Event)
	}
	if e.Time.IsZero() {
		e.Time = a.now()
	}
	e.Count = 0
	if isFileEventKind(e.Event) {
		e.Detail = cutAuditDetail(e.Detail)
	}
	if e.Event == EventConfigSet || e.Event == EventConfigFileChanged {
		if spec, ok := lookupKey(e.Key); ok && spec.Secret {
			e.Old = nil
			e.New = nil
		}
	}
	if e.Old != nil && e.Old.Kind == KindSecret {
		e.Old = nil
	}
	if e.New != nil && e.New.Kind == KindSecret {
		e.New = nil
	}
	if key, mergeable := auditMergeKey(e); mergeable {
		a.mergeLocked(key, e)
		return nil
	}
	return a.writeEventLocked(e)
}

func (a *auditLog) mergeLocked(key string, e Event) {
	a.flushExpiredLocked(a.now())
	file := isFileEventKind(e.Event)
	if file {
		if pending, ok := a.fileWindows[key]; ok {
			if pending.withinMergeWindow(e.Time) {
				pending.occurrences++
				return
			}
			a.closeWindowLocked(pending)
		}
		a.openWindowLocked(&pendingAudit{key: key, event: e, started: e.Time, occurrences: 1, file: true})
		a.rescheduleLocked()
		return
	}
	if pending, ok := a.pending[key]; ok {
		if pending.withinMergeWindow(e.Time) {
			pending.occurrences++
			return
		}
		a.closeWindowLocked(pending)
	}
	if len(a.pending) < auditMaxPendingWindows {
		a.openWindowLocked(&pendingAudit{key: key, event: e, started: e.Time, occurrences: 1})
		a.rescheduleLocked()
		return
	}
	a.mergeSummaryLocked(e.Event, e)
}

func (a *auditLog) mergeSummaryLocked(kind EventKind, e Event) {
	if pending, ok := a.summary[kind]; ok {
		if pending.withinMergeWindow(e.Time) {
			pending.occurrences++
			return
		}
		a.closeWindowLocked(pending)
	}
	event := e
	event.Peer = nil
	event.Detail = auditOverflowDetail
	event.MergeKey = ""
	a.openWindowLocked(&pendingAudit{
		key:         string(kind),
		event:       event,
		started:     e.Time,
		occurrences: 1,
		summary:     true,
	})
	a.logger.Warn("config_audit_merge_overflow",
		"audit_event", string(kind), "limit", auditMaxPendingWindows)
	a.rescheduleLocked()
}

func (a *auditLog) openWindowLocked(window *pendingAudit) {
	switch {
	case window.summary:
		a.summary[EventKind(window.key)] = window
	case window.file:
		a.fileWindows[window.key] = window
	default:
		a.pending[window.key] = window
	}
	heap.Push(&a.expiry, window)
}

func (a *auditLog) closeWindowLocked(window *pendingAudit) {
	a.forgetWindowLocked(window)
	a.writePendingLocked(window)
}

func (a *auditLog) forgetWindowLocked(window *pendingAudit) {
	a.deleteWindowKeyLocked(window)
	if window.index >= 0 {
		heap.Remove(&a.expiry, window.index)
	}
}

// deleteWindowKeyLocked removes a window from its table without touching the
// heap, for callers that already popped its entry.
func (a *auditLog) deleteWindowKeyLocked(window *pendingAudit) {
	switch {
	case window.summary:
		delete(a.summary, EventKind(window.key))
	case window.file:
		delete(a.fileWindows, window.key)
	default:
		delete(a.pending, window.key)
	}
}

func (a *auditLog) flushExpiredLocked(now time.Time) {
	for len(a.expiry) > 0 {
		window := a.expiry[0]
		a.scannedWindows++
		if now.Before(window.deadline()) {
			break
		}
		heap.Pop(&a.expiry)
		a.deleteWindowKeyLocked(window)
		a.writePendingLocked(window)
	}
	a.rescheduleLocked()
}

func (a *auditLog) writePendingLocked(pending *pendingAudit) {
	event := pending.event
	event.MergeKey = ""
	if pending.occurrences > 1 {
		event.Count = pending.occurrences
	}
	_ = a.writeEventLocked(event)
}

func (a *auditLog) writeEventLocked(e Event) error {
	e.MergeKey = ""
	if a.file == nil {
		return a.writeRunLogLocked(e)
	}
	line, err := encodeEvent(e)
	if err != nil {
		a.logger.Error("config_audit_encode_failed", "audit_event", string(e.Event), "err", err)
		return err
	}
	if err := a.ensureCurrentFileLocked(); err != nil {
		a.logger.Error("config: cannot append audit record", "path", a.path, "err", err)
		return err
	}
	if a.limits != nil {
		a.rotateIfNeededLocked(len(line))
	}
	if _, err := a.file.Write(line); err != nil {
		a.logger.Error("config: cannot append audit record", "path", a.path, "err", err)
		return err
	}
	return nil
}

// ensureCurrentFileLocked compares the path of the audit log with its held
// descriptor before a write. When the path is missing or names another inode it
// recreates the state directory when the log lives there, opens a new current
// file as rotation does and switches the descriptor, so the record goes to the
// file at the path rather than to the removed one. A failure is returned as a
// failed audit write.
func (a *auditLog) ensureCurrentFileLocked() error {
	// A rotation whose create failed keeps the path missing and retries only
	// the create on each write; the held descriptor stays in use meanwhile, so
	// the record is written to the renamed file instead of being dropped. When
	// that renamed file itself was unlinked, as when the state directory was
	// removed, create the directory and a new current file instead.
	if a.rotateStage != rotateIdle {
		info, err := a.file.Stat()
		if err != nil {
			return err
		}
		linked := true
		if st, ok := info.Sys().(*syscall.Stat_t); ok && st.Nlink == 0 {
			linked = false
		}
		if linked {
			return nil
		}
	}
	heldInfo, err := a.file.Stat()
	if err != nil {
		return err
	}
	pathInfo, lerr := os.Lstat(a.path)
	if lerr == nil && os.SameFile(heldInfo, pathInfo) {
		return nil
	}
	if lerr != nil && !errors.Is(lerr, fs.ErrNotExist) {
		return lerr
	}
	if a.ensureStateDir != nil {
		if err := a.ensureStateDir(); err != nil {
			return err
		}
	}
	file, err := a.newCurrentFileLocked(heldInfo)
	if err != nil {
		return err
	}
	if err := terminatePartialLine(file); err != nil {
		_ = file.Close()
		return err
	}
	old := a.file
	a.file = file
	a.rotateStage = rotateIdle
	a.rotateShiftNext = 0
	if err := old.Close(); err != nil {
		a.logger.Error("config: cannot close the replaced audit log", "path", a.path, "err", err)
	}
	return nil
}

// rotateIfNeededLocked rotates the audit file before a line of lineLen bytes
// is appended when the limits ask for it. A rotation step that fails leaves the
// descriptor held so far in use, so no record is lost, and the next write
// resumes at the failed step.
func (a *auditLog) rotateIfNeededLocked(lineLen int) {
	if a.rotateStage != rotateIdle {
		a.resumeRotationLocked()
		return
	}
	limits := a.limits()
	if limits.maxBytes <= 0 || limits.keep < 1 {
		return
	}
	info, err := a.file.Stat()
	if err != nil {
		a.rotationFailedLocked(err)
		return
	}
	if info.Size() == 0 || info.Size()+int64(lineLen) <= limits.maxBytes {
		return
	}
	if err := a.removeGenerationsLocked(limits.keep); err != nil {
		a.rotationFailedLocked(err)
		return
	}
	a.rotateShiftNext = limits.keep - 1
	a.rotateStage = rotateRemoved
	a.resumeRotationLocked()
}

// resumeRotationLocked continues a rotation at the step after its last
// successful one and finishes it, or reports the step that failed.
func (a *auditLog) resumeRotationLocked() {
	switch a.rotateStage {
	case rotateRemoved:
		if err := a.shiftGenerationsLocked(); err != nil {
			a.rotationFailedLocked(err)
			return
		}
		a.rotateStage = rotateShifted
		fallthrough
	case rotateShifted:
		generation := filepath.Join(filepath.Dir(a.path), auditGenerationName(filepath.Base(a.path), 1))
		if err := auditRenameFile(a.path, generation); err != nil {
			a.rotationFailedLocked(err)
			return
		}
		a.rotateStage = rotateRenamed
		fallthrough
	case rotateRenamed:
		a.createRotatedLocked()
	}
}

// removeGenerationsLocked removes every generation at or beyond keep.
func (a *auditLog) removeGenerationsLocked(keep int) error {
	dir := filepath.Dir(a.path)
	base := filepath.Base(a.path)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("cannot list %s: %w", dir, err)
	}
	for _, entry := range entries {
		n, ok := auditGenerationNumber(entry.Name(), base)
		if !ok || n < keep || entry.IsDir() {
			continue
		}
		if err := os.Remove(filepath.Join(dir, entry.Name())); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

// shiftGenerationsLocked renames each generation to the next one, from the
// highest down. It records the generation the next attempt starts from, so a
// retry resumes at the failed step: a source that already moved would otherwise
// be renamed a second time, because the step below it recreates its name.
func (a *auditLog) shiftGenerationsLocked() error {
	dir := filepath.Dir(a.path)
	base := filepath.Base(a.path)
	for k := a.rotateShiftNext; k >= 1; k-- {
		from := filepath.Join(dir, auditGenerationName(base, k))
		if _, err := os.Lstat(from); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				a.rotateShiftNext = k - 1
				continue
			}
			a.rotateShiftNext = k
			return err
		}
		if err := auditRenameFile(from, filepath.Join(dir, auditGenerationName(base, k+1))); err != nil {
			a.rotateShiftNext = k
			return err
		}
		a.rotateShiftNext = k - 1
	}
	return nil
}

// newCurrentFileLocked creates or opens the current audit file through
// OpenOwned, giving it the replaced file's mode, owner and group.
func (a *auditLog) newCurrentFileLocked(oldInfo os.FileInfo) (*os.File, error) {
	mode := oldInfo.Mode().Perm()
	file, err := auditRotateOpenFile(a.path, mode, a.logger, a.repairModes)
	if err != nil {
		return nil, err
	}
	if err := auditChmodFile(file, mode); err != nil {
		_ = file.Close()
		return nil, err
	}
	newInfo, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	oldStat, oldOK := oldInfo.Sys().(*syscall.Stat_t)
	newStat, newOK := newInfo.Sys().(*syscall.Stat_t)
	if oldOK && newOK && (oldStat.Uid != newStat.Uid || oldStat.Gid != newStat.Gid) {
		if err := file.Chown(int(oldStat.Uid), int(oldStat.Gid)); err != nil {
			_ = file.Close()
			return nil, fmt.Errorf("cannot keep the owner of %s: %w", a.path, err)
		}
	}
	return file, nil
}

// createRotatedLocked opens the file rotation continues in, giving it the
// replaced file's mode, owner and group, and switches the descriptor.
func (a *auditLog) createRotatedLocked() {
	oldInfo, err := a.file.Stat()
	if err != nil {
		a.rotationFailedLocked(err)
		return
	}
	file, err := a.newCurrentFileLocked(oldInfo)
	if err != nil {
		a.rotationFailedLocked(err)
		return
	}
	old := a.file
	a.file = file
	a.rotateStage = rotateIdle
	if err := old.Close(); err != nil {
		a.logger.Error("config: cannot close the rotated audit log", "path", a.path, "err", err)
	}
}

// rotationFailedLocked keeps the held descriptor in use and reports the failure
// at most once a minute, without entering degraded run.
func (a *auditLog) rotationFailedLocked(err error) {
	now := a.now()
	if !a.rotateFailedAt.IsZero() && now.Sub(a.rotateFailedAt) < time.Minute {
		return
	}
	a.rotateFailedAt = now
	a.logger.Error("config_audit_rotate_failed", "path", a.path, "err", err)
}

func auditGenerationName(base string, n int) string {
	return base + "." + strconv.Itoa(n)
}

// auditGenerationNumber reports whether name is base followed by a decimal
// number without a leading zero, and that number.
func auditGenerationNumber(name, base string) (int, bool) {
	prefix := base + "."
	if !strings.HasPrefix(name, prefix) {
		return 0, false
	}
	digits := name[len(prefix):]
	if digits == "" || digits[0] == '0' {
		return 0, false
	}
	n := 0
	for i := 0; i < len(digits); i++ {
		if digits[i] < '0' || digits[i] > '9' {
			return 0, false
		}
		n = n*10 + int(digits[i]-'0')
		if n > 1<<30 {
			return 0, false
		}
	}
	return n, true
}

// auditRunLogMessage is the run-log event an embedded Broker without a
// persistence directory writes each audit record as.
const auditRunLogMessage = "audit"

// writeRunLogLocked reports e as a run-log event carrying the record's fields.
// It calls the handler's Handle directly at INFO, without Enabled, so log.level
// never filters an audit record out.
func (a *auditLog) writeRunLogLocked(e Event) error {
	record := slog.NewRecord(e.Time, slog.LevelInfo, auditRunLogMessage, 0)
	record.AddAttrs(auditRunLogAttrs(e)...)
	if err := a.logger.Handler().Handle(context.Background(), record); err != nil {
		a.logger.Error("config_audit_runlog_failed", "audit_event", string(e.Event), "err", err)
		return err
	}
	return nil
}

// auditRunLogAttrs returns the fields of e as run-log attributes, following the
// audit file's field names. The audit kind goes under "audit_event" because
// runlog takes a string "event" attribute as the line's own event name, and no
// field uses a key runlog reserves: "time", "level", "event" or "message".
func auditRunLogAttrs(e Event) []slog.Attr {
	attrs := []slog.Attr{slog.String("audit_event", string(e.Event))}
	if e.Actor != "" {
		attrs = append(attrs, slog.String("actor", e.Actor))
	}
	if e.Account != "" {
		attrs = append(attrs, slog.String("account", e.Account))
	}
	if e.Peer != nil {
		peer := []any{slog.String("fingerprint", hex.EncodeToString(e.Peer.Fingerprint[:]))}
		if e.Peer.Alias != "" {
			peer = append(peer, slog.String("alias", e.Peer.Alias))
		}
		attrs = append(attrs, slog.Group("peer", peer...))
	}
	if e.Target != nil && (e.Target.Address != "" || e.Target.Account != "") {
		var target []any
		if e.Target.Address != "" {
			target = append(target, slog.String("address", e.Target.Address))
		}
		if e.Target.Account != "" {
			target = append(target, slog.String("account", e.Target.Account))
		}
		attrs = append(attrs, slog.Group("target", target...))
	}
	if e.Key != "" {
		attrs = append(attrs, slog.String("key", e.Key))
	}
	if e.Old != nil {
		attrs = append(attrs, auditRunLogValueAttr("old", *e.Old))
	}
	if e.New != nil {
		attrs = append(attrs, auditRunLogValueAttr("new", *e.New))
	}
	if e.Count > 0 {
		attrs = append(attrs, slog.Uint64("count", e.Count))
	}
	if e.Detail != "" {
		attrs = append(attrs, slog.String("detail", e.Detail))
	}
	return attrs
}

func auditRunLogValueAttr(name string, v Value) slog.Attr {
	var kind, value string
	switch v.Kind {
	case KindString:
		kind, value = "string", v.String
	case KindBool:
		return slog.Group(name, slog.String("kind", "bool"), slog.Bool("value", v.Bool))
	case KindInt:
		return slog.Group(name, slog.String("kind", "int"), slog.Int64("value", v.Int))
	case KindDuration:
		kind, value = "duration", v.Duration.String()
	case KindStringList:
		return slog.Group(name, slog.String("kind", "string_list"), slog.Any("value", v.Strings))
	default:
		return slog.Group(name, slog.String("kind", "unset"))
	}
	return slog.Group(name, slog.String("kind", kind), slog.String("value", value))
}

func (a *auditLog) rescheduleLocked() {
	if a.closed || len(a.expiry) == 0 {
		a.stopTimerLocked()
		return
	}
	// The heap root is the only window this examines; count it so the scan test
	// sees a fallback to a full-table scan.
	a.scannedWindows++
	earliest := a.expiry[0].deadline()
	if a.timer != nil && a.timerDue.Equal(earliest) {
		return
	}
	a.stopTimerLocked()
	delay := earliest.Sub(a.now())
	if delay < 0 {
		delay = 0
	}
	gen := a.timerGen
	a.timer = a.afterFunc(delay, func() { a.expire(gen) })
	a.timerDue = earliest
}

func (a *auditLog) stopTimerLocked() {
	if a.timer != nil {
		a.timer.Stop()
	}
	a.timer = nil
	a.timerDue = time.Time{}
	a.timerGen++
}

// expire clears the fired timer before flushing: an early firing can find no
// window due, and rescheduleLocked must then see no timer and arm one for the
// remaining time. A callback from a stopped or replaced timer carries a stale
// generation and returns.
func (a *auditLog) expire(gen uint64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed || gen != a.timerGen {
		return
	}
	a.timer = nil
	a.timerDue = time.Time{}
	a.flushExpiredLocked(a.now())
}

func (a *auditLog) orderedPendingLocked() []*pendingAudit {
	keys := make([]string, 0, len(a.pending))
	for key := range a.pending {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	windows := make([]*pendingAudit, 0, len(a.pending)+len(a.summary)+len(a.fileWindows))
	for _, key := range keys {
		windows = append(windows, a.pending[key])
	}
	kinds := make([]string, 0, len(a.summary))
	for kind := range a.summary {
		kinds = append(kinds, string(kind))
	}
	sort.Strings(kinds)
	for _, kind := range kinds {
		windows = append(windows, a.summary[EventKind(kind)])
	}
	fileKeys := make([]string, 0, len(a.fileWindows))
	for key := range a.fileWindows {
		fileKeys = append(fileKeys, key)
	}
	sort.Strings(fileKeys)
	for _, key := range fileKeys {
		windows = append(windows, a.fileWindows[key])
	}
	return windows
}

// Filtering compares a merged window's first event time, so a window that
// opened before since is omitted even if a later event in it falls after since.
// The kept generations are read newest first and the read stops as soon as an
// older one cannot change the result.
func (a *auditLog) read(since time.Time, limit int) ([]Event, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return nil, errAuditClosed
	}
	if a.file == nil {
		return nil, nil
	}
	if _, err := a.file.Seek(0, io.SeekStart); err != nil {
		return nil, fmt.Errorf("cannot seek in the audit log %s: %w", a.path, err)
	}
	heldInfo, err := a.file.Stat()
	if err != nil {
		return nil, fmt.Errorf("cannot stat the audit log %s: %w", a.path, err)
	}
	current, oldest, err := a.readRecordsLocked(a.file, a.path)
	if err != nil {
		return nil, fmt.Errorf("cannot read the audit log %s: %w", a.path, err)
	}
	events := make([]Event, 0, len(current)+len(a.expiry))
	events = appendRecordsWithin(events, current, since)
	for _, pending := range a.orderedPendingLocked() {
		event := pending.event
		if pending.occurrences > 1 {
			event.Count = pending.occurrences
		}
		if since.IsZero() || !event.Time.Before(since) {
			events = append(events, event)
		}
	}
	for _, path := range a.auditGenerationPathsLocked() {
		if auditReadCanStop(events, oldest, since, limit) {
			break
		}
		file, err := auditOpenGeneration(path, a.logger, a.repairModes)
		if err != nil {
			// A missing generation or a symbolic link of that name is not read.
			continue
		}
		info, statErr := file.Stat()
		if statErr == nil && os.SameFile(heldInfo, info) {
			// A failed create leaves the held descriptor named like a
			// generation; the current-file read above already returned its
			// records, so reading it again would return each one twice.
			_ = file.Close()
			continue
		}
		records, recordOldest, err := a.readRecordsLocked(file, path)
		_ = file.Close()
		if err != nil {
			a.logger.Error("config: cannot read a rotated audit log", "path", path, "err", err)
			continue
		}
		events = appendRecordsWithin(events, records, since)
		if recordOldest != (time.Time{}) && (oldest.IsZero() || recordOldest.Before(oldest)) {
			oldest = recordOldest
		}
	}
	sort.SliceStable(events, func(i, j int) bool {
		return events[i].Time.Before(events[j].Time)
	})
	if limit > 0 && len(events) > limit {
		events = events[len(events)-limit:]
	}
	// MergeKey is an in-memory grouping aid, never part of a returned record.
	for index := range events {
		events[index].MergeKey = ""
	}
	return events, nil
}

// appendRecordsWithin appends the records at or after since.
func appendRecordsWithin(events, records []Event, since time.Time) []Event {
	for _, event := range records {
		if since.IsZero() || !event.Time.Before(since) {
			events = append(events, event)
		}
	}
	return events
}

// readRecordsLocked decodes the records of one audit file, line by line, and
// returns them with the oldest record time.
func (a *auditLog) readRecordsLocked(file *os.File, path string) ([]Event, time.Time, error) {
	reader := bufio.NewReader(file)
	var events []Event
	var oldest time.Time
	for {
		line, err := reader.ReadBytes('\n')
		if len(bytes.TrimSpace(line)) > 0 {
			event, decodeErr := decodeEvent(line)
			if decodeErr != nil {
				a.logger.Error("config: skipping unreadable audit record", "path", path, "err", decodeErr)
			} else {
				events = append(events, event)
				if oldest.IsZero() || event.Time.Before(oldest) {
					oldest = event.Time
				}
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return events, oldest, nil
			}
			return events, oldest, err
		}
	}
}

// auditGenerationPathsLocked lists the rotated files beside the audit log,
// newest first.
func (a *auditLog) auditGenerationPathsLocked() []string {
	dir := filepath.Dir(a.path)
	base := filepath.Base(a.path)
	entries, err := os.ReadDir(dir)
	if err != nil {
		a.logger.Error("config: cannot list the audit log directory", "path", dir, "err", err)
		return nil
	}
	type generation struct {
		number int
		path   string
	}
	var generations []generation
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		number, ok := auditGenerationNumber(entry.Name(), base)
		if !ok {
			continue
		}
		generations = append(generations, generation{number, filepath.Join(dir, entry.Name())})
	}
	sort.Slice(generations, func(i, j int) bool { return generations[i].number < generations[j].number })
	paths := make([]string, len(generations))
	for i, generation := range generations {
		paths[i] = generation.path
	}
	return paths
}

// auditReadCanStop reports whether no older generation can change the result:
// its records are more than the merge window older than what the read stops
// at, the window being the latitude records have to be written out of order.
func auditReadCanStop(events []Event, oldest, since time.Time, limit int) bool {
	if oldest.IsZero() {
		return false
	}
	if !since.IsZero() && oldest.Before(since.Add(-auditMergeWindow)) {
		return true
	}
	if limit <= 0 || len(events) < limit {
		return false
	}
	times := make([]time.Time, len(events))
	for i, event := range events {
		times[i] = event.Time
	}
	sort.Slice(times, func(i, j int) bool { return times[i].Before(times[j]) })
	limitTime := times[len(times)-limit]
	return oldest.Before(limitTime.Add(-auditMergeWindow))
}

func (a *auditLog) close() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return nil
	}
	a.closed = true
	a.stopTimerLocked()
	for len(a.expiry) > 0 {
		window := heap.Pop(&a.expiry).(*pendingAudit)
		a.deleteWindowKeyLocked(window)
		a.writePendingLocked(window)
	}
	if a.file == nil {
		return nil
	}
	return a.file.Close()
}

// flush writes every open merge window now, as its expiry would, and forgets
// it. The log stays open, so a later mergeable event opens a new window.
func (a *auditLog) flush() {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return
	}
	for len(a.expiry) > 0 {
		window := heap.Pop(&a.expiry).(*pendingAudit)
		a.deleteWindowKeyLocked(window)
		a.writePendingLocked(window)
	}
	a.stopTimerLocked()
}

func auditMergeKey(e Event) (string, bool) {
	switch e.Event {
	case EventConnectionRejected:
		// Prefer the caller's source over the fingerprint: a stranger can change
		// its certificate on every connection and defeat the merge.
		if e.MergeKey != "" {
			return "connection_rejected:" + e.MergeKey, true
		}
		if e.Peer != nil {
			var zero [32]byte
			if e.Peer.Fingerprint != zero {
				return "connection_rejected:" + hex.EncodeToString(e.Peer.Fingerprint[:]), true
			}
		}
		return "", false
	case EventPairingFailed:
		if e.MergeKey == "" {
			return "", false
		}
		return "pairing_failed:" + e.MergeKey + ":" + e.Detail, true
	case EventAddressListRefused, EventCardInvalid:
		// The caller names the source: peer:<fingerprint> for a refused list,
		// publisher:<fingerprint> for an invalid card. An event without one is
		// written as it arrives.
		if e.MergeKey == "" {
			return "", false
		}
		return string(e.Event) + ":" + e.MergeKey + ":" + e.Detail, true
	case EventFileTokenRejected, EventFileContentMismatch, EventFileSendRefused,
		EventFileWriteRefused, EventFileTransferRefused:
		key := string(e.Event)
		if e.Peer != nil {
			account := ""
			if e.Target != nil {
				account = e.Target.Account
			}
			key += ":" + hex.EncodeToString(e.Peer.Fingerprint[:]) + ":" + account
		} else {
			key += ":" + e.Account
		}
		return key + ":" + e.MergeKey, true
	default:
		return "", false
	}
}

// isFileEventKind reports whether kind is one of the file security events,
// whose windows are kept apart from the ordinary ones.
func isFileEventKind(kind EventKind) bool {
	switch kind {
	case EventFileTokenRejected, EventFileContentMismatch, EventFileSendRefused,
		EventFileWriteRefused, EventFileTransferRefused:
		return true
	}
	return false
}

// cutAuditDetail cuts s to auditMaxFileDetailBytes bytes on a character
// boundary.
func cutAuditDetail(s string) string {
	if len(s) <= auditMaxFileDetailBytes {
		return s
	}
	cut := auditMaxFileDetailBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

func validEventKind(kind EventKind) bool {
	return allEventKinds[kind]
}

type wireEvent struct {
	Time    string      `json:"time"`
	Event   EventKind   `json:"event"`
	Actor   string      `json:"actor,omitempty"`
	Account string      `json:"account,omitempty"`
	Peer    *wirePeer   `json:"peer,omitempty"`
	Target  *wireTarget `json:"target,omitempty"`
	Key     string      `json:"key,omitempty"`
	Old     *wireValue  `json:"old,omitempty"`
	New     *wireValue  `json:"new,omitempty"`
	Count   uint64      `json:"count,omitempty"`
	Detail  string      `json:"detail,omitempty"`
}

type wirePeer struct {
	Fingerprint string `json:"fingerprint"`
	Alias       string `json:"alias,omitempty"`
}

type wireTarget struct {
	Address string `json:"address"`
	Account string `json:"account"`
}

type wireValue struct {
	Kind  string          `json:"kind"`
	Value json.RawMessage `json:"value,omitempty"`
}

func encodeEvent(e Event) ([]byte, error) {
	wire := wireEvent{
		Time:    e.Time.UTC().Format(auditTimeLayout),
		Event:   e.Event,
		Actor:   e.Actor,
		Account: e.Account,
		Key:     e.Key,
		Count:   e.Count,
		Detail:  e.Detail,
	}
	if e.Peer != nil {
		wire.Peer = &wirePeer{
			Fingerprint: hex.EncodeToString(e.Peer.Fingerprint[:]),
			Alias:       e.Peer.Alias,
		}
	}
	if e.Target != nil && (e.Target.Address != "" || e.Target.Account != "") {
		wire.Target = &wireTarget{Address: e.Target.Address, Account: e.Target.Account}
	}
	if e.Old != nil {
		value, err := encodeValue(*e.Old)
		if err != nil {
			return nil, err
		}
		wire.Old = value
	}
	if e.New != nil {
		value, err := encodeValue(*e.New)
		if err != nil {
			return nil, err
		}
		wire.New = value
	}
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(wire); err != nil {
		return nil, err
	}
	return buffer.Bytes(), nil
}

func encodeValue(v Value) (*wireValue, error) {
	switch v.Kind {
	case KindString:
		return marshalWireValue("string", v.String)
	case KindBool:
		return marshalWireValue("bool", v.Bool)
	case KindInt:
		return marshalWireValue("int", v.Int)
	case KindDuration:
		return marshalWireValue("duration", v.Duration.String())
	case KindStringList:
		values := v.Strings
		if values == nil {
			values = []string{}
		}
		return marshalWireValue("string_list", values)
	case KindSecret:
		return nil, errors.New("a secret value cannot be written to the audit log")
	default:
		return nil, fmt.Errorf("unknown value kind %d", v.Kind)
	}
}

func marshalWireValue(kind string, plain any) (*wireValue, error) {
	data, err := json.Marshal(plain)
	if err != nil {
		return nil, err
	}
	return &wireValue{Kind: kind, Value: data}, nil
}

func decodeEvent(line []byte) (Event, error) {
	var wire wireEvent
	if err := json.Unmarshal(line, &wire); err != nil {
		return Event{}, err
	}
	if wire.Time == "" {
		return Event{}, errors.New("audit record has no time")
	}
	when, err := time.Parse(time.RFC3339Nano, wire.Time)
	if err != nil {
		return Event{}, err
	}
	if !validEventKind(wire.Event) {
		return Event{}, fmt.Errorf("unknown audit event kind %q", wire.Event)
	}
	event := Event{
		Time:    when,
		Event:   wire.Event,
		Actor:   wire.Actor,
		Account: wire.Account,
		Key:     wire.Key,
		Count:   wire.Count,
		Detail:  wire.Detail,
	}
	if wire.Peer != nil {
		fingerprint, err := hex.DecodeString(wire.Peer.Fingerprint)
		if err != nil {
			return Event{}, err
		}
		if len(fingerprint) != len(PeerRef{}.Fingerprint) {
			return Event{}, fmt.Errorf("audit peer fingerprint has %d bytes", len(fingerprint))
		}
		peer := PeerRef{Alias: wire.Peer.Alias}
		copy(peer.Fingerprint[:], fingerprint)
		event.Peer = &peer
	}
	if wire.Target != nil {
		event.Target = &TargetRef{Address: wire.Target.Address, Account: wire.Target.Account}
	}
	if wire.Old != nil {
		value, err := decodeValue(*wire.Old)
		if err != nil {
			return Event{}, err
		}
		event.Old = &value
	}
	if wire.New != nil {
		value, err := decodeValue(*wire.New)
		if err != nil {
			return Event{}, err
		}
		event.New = &value
	}
	return event, nil
}

func decodeValue(wire wireValue) (Value, error) {
	switch wire.Kind {
	case "string":
		var value string
		if err := json.Unmarshal(wire.Value, &value); err != nil {
			return Value{}, err
		}
		return Value{Kind: KindString, String: value}, nil
	case "bool":
		var value bool
		if err := json.Unmarshal(wire.Value, &value); err != nil {
			return Value{}, err
		}
		return Value{Kind: KindBool, Bool: value}, nil
	case "int":
		var value int64
		if err := json.Unmarshal(wire.Value, &value); err != nil {
			return Value{}, err
		}
		return Value{Kind: KindInt, Int: value}, nil
	case "duration":
		var text string
		if err := json.Unmarshal(wire.Value, &text); err != nil {
			return Value{}, err
		}
		duration, err := time.ParseDuration(text)
		if err != nil {
			return Value{}, err
		}
		return Value{Kind: KindDuration, Duration: duration}, nil
	case "string_list":
		var values []string
		if err := json.Unmarshal(wire.Value, &values); err != nil {
			return Value{}, err
		}
		return Value{Kind: KindStringList, Strings: values}, nil
	case "secret":
		return Value{}, errors.New("audit record contains a secret value")
	default:
		return Value{}, fmt.Errorf("unknown audit value kind %q", wire.Kind)
	}
}

// auditAppend may run while a configuration change holds core.mu, so it reads
// the audit pointer and the closed mark under auditMu; Close clears the pointer
// and sets the mark under the same lock, so an event that arrives after it is
// reported instead of opening a fresh log.
func (c *core) auditAppend(e Event) {
	c.auditMu.RLock()
	log := c.audit
	closed := c.auditClosed
	c.auditMu.RUnlock()
	if closed {
		c.loggerOr().Error("config_audit_closed", "audit_event", string(e.Event))
		return
	}
	if log == nil && c.paths.InMemory {
		log = c.openMemoryAudit()
	}
	if log == nil {
		c.loggerOr().Error("config_audit_not_open", "audit_event", string(e.Event))
		return
	}
	if err := log.append(e); errors.Is(err, errAuditClosed) {
		c.loggerOr().Error("config_audit_closed", "audit_event", string(e.Event))
	}
}

// openMemoryAudit returns the audit log of an embedded Broker without a
// persistence directory, creating it on first use. Load opens no audit file
// there, so the first record creates the log; later records reuse it and merge
// in its windows. It returns nil once the core has closed, so a caller that
// outlives Close cannot reopen a log the process will never flush.
func (c *core) openMemoryAudit() *auditLog {
	c.auditMu.Lock()
	defer c.auditMu.Unlock()
	if c.auditClosed {
		return nil
	}
	if c.audit == nil {
		c.audit = newMemoryAudit(c.now, c.loggerOr())
	}
	return c.audit
}

func (c *core) loggerOr() *slog.Logger {
	if c.logger != nil {
		return c.logger
	}
	return defaultLogger()
}

func (c *core) readAudit(since time.Time, limit int) ([]Event, error) {
	// An embedded Broker without a persistence directory has no audit file, and
	// its records are run-log events, so it reads back no record.
	if c.paths.InMemory {
		return nil, nil
	}
	c.auditMu.RLock()
	log := c.audit
	c.auditMu.RUnlock()
	if log == nil {
		return nil, ErrNotLoaded
	}
	return log.read(since, limit)
}

// flushAudit writes every open merge window now and leaves the audit log open.
func (c *core) flushAudit() {
	c.auditMu.RLock()
	log := c.audit
	c.auditMu.RUnlock()
	if log == nil {
		return
	}
	log.flush()
}
