package update

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode"
	"unicode/utf8"

	"golang.org/x/sys/unix"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/internal/service"
)

// RunOptions describes one run of the update procedure for the caller's level.
type RunOptions struct {
	Level   service.Level // the service level the update acts on
	Version string        // the version this binary runs, without the v prefix
	Target  string        // the running executable, symbolic links resolved
	// Confirm asks the question and reports the user's answer; it writes to
	// standard error. A false answer or an error cancels the update before
	// anything changes.
	Confirm func(question string) (bool, error)
	// Stdout and Stderr receive the procedure's output and warnings.
	Stdout, Stderr io.Writer
	API            string       // the GitHub API base URL; empty means APIBase()
	Client         *http.Client // the HTTP client; nil means http.DefaultClient
	GOOS, GOARCH   string       // the target platform; both required
	// LockPath is the lock that admits one update per level at a time. Empty
	// means update.lock in config.RuntimeDir(os.Geteuid()), which Run creates
	// with config.CheckRuntimeDir() first.
	LockPath string
	// Wait bounds the wait for each restarted service to report the new
	// version. Zero means 60 seconds, or PEERS_TEST_UPDATE_WAIT in a
	// peers_testenv build.
	Wait time.Duration
	// Signals carries SIGINT, SIGTERM and SIGHUP; nil watches none.
	Signals <-chan os.Signal
	// Services holds the kinds at the level, in restart order; this release
	// has the Broker service only.
	Services []ServiceOps
	// SystemBinaries reports the binaries the installed system-level
	// definitions start, with symbolic links resolved; Run asks it only at the
	// user level.
	SystemBinaries func() ([]string, error)
	// SaveDefinitions saves the definitions of the level so a failed update can
	// restore them.
	SaveDefinitions func() (SavedDefinitions, error)
	// DefinitionsLoaded checks that the service manager loaded the rewritten
	// definitions; nil off Linux.
	DefinitionsLoaded func() error
	// RemovedPathServices reports other accounts' user-level service definitions
	// whose command path the installed release no longer accepts, together with
	// what the check could not do. cmd/peers sets it only at the system level;
	// nil means no check.
	RemovedPathServices func(ctx context.Context) (definitions []service.RemovedPathDefinition, problems []service.RemovedPathProblem)
}

// ServiceOps is the update procedure's handle on one service kind at the
// caller's level.
type ServiceOps struct {
	Kind      string                                    // the <kind> of every output line: "Broker"
	Installed func() (bool, error)                      // whether the service is installed
	Binary    func() (path string, ok bool, err error)  // the binary the definition starts, with symlinks resolved
	MainPID   func() (pid int, running bool)            // the service manager's main process id and whether it runs
	Restart   func() error                              // issues the restart only
	Probe     func(ctx context.Context) (Report, error) // the service's report; an error means nothing answered yet
	// RestartPossible reports whether this session can restart the service;
	// nil means the question is not asked. Run asks it for a service that was
	// running at the inventory.
	RestartPossible func() error
}

// Report is a service's answer to a version probe.
type Report struct {
	PID      int    // the process that answered
	Version  string // the version reported, without the v prefix
	Degraded bool   // the Broker runs degraded
}

// SavedDefinitions is the saved definitions of one level that a failed update
// restores.
type SavedDefinitions interface{ Restore() error }

// Outcome is what a successful Run reports.
type Outcome struct {
	Degraded bool // updated, and a restarted Broker runs degraded
}

const (
	// postUpdateBound is how long the post-update step may take.
	postUpdateBound = 30 * time.Second
	// postUpdateBoundText spells postUpdateBound in the failure line.
	postUpdateBoundText = "30 seconds"
	// removedPathBound is how long the removed-path check may take.
	removedPathBound = 10 * time.Second
	// removedPathBoundText spells removedPathBound in the note line.
	removedPathBoundText = "10 seconds"
	// removedPathGraceBound is how long the procedure waits past
	// removedPathBound for the check to return the findings it already has.
	removedPathGraceBound = time.Second
	// versionBound bounds the version query of a failed rollback.
	versionBound = 5 * time.Second
	// updatePollInterval is how often the procedure asks a restarted service
	// for its version.
	updatePollInterval = 250 * time.Millisecond
	// defaultUpdateWait is how long the procedure waits for each restarted
	// service to report the new version.
	defaultUpdateWait = 60 * time.Second
	// updateLockName is the lock file's name in the level's runtime directory.
	updateLockName = "update.lock"
	// rollbackLinkPrefix is the name prefix of the old binary's hard link.
	rollbackLinkPrefix = ".peers-rollback-"
	// stepWaitDelay bounds how long Wait waits for a command's output pipes
	// after the command or its process group has been killed. It is far longer
	// than a normally exiting step needs, so a slow pipe close under load does
	// not turn a successful step into a WaitDelay failure; the process-group
	// kill ends any descendant that would otherwise hold the pipes open.
	stepWaitDelay = time.Second
)

// These are variables so a test can shorten or observe them.
var (
	postUpdateTimeout = postUpdateBound
	// removedPathTimeout bounds the removed-path check; a test shortens it.
	removedPathTimeout = removedPathBound
	// removedPathGrace bounds the wait past removedPathTimeout for the check's
	// return; a test shortens it.
	removedPathGrace = removedPathGraceBound
	updateWaitTick   = updatePollInterval
	// postUpdateCommand builds the post-update step's command; a test replaces
	// it to record the program name and path it is given.
	postUpdateCommand = progname.Command
)

var errUpdateLockHeld = errors.New("the update lock is held")

// Run performs the whole update of o.Level in this process. A nil error means
// the update succeeded, with Outcome describing the restarted services; any
// other error names the failure and, after the replacement, the result of the
// rollback.
func Run(ctx context.Context, o RunOptions) (Outcome, error) {
	r := &run{
		o:       o,
		level:   o.Level.String(),
		current: strings.TrimPrefix(o.Version, "v"),
		stdout:  o.Stdout,
		stderr:  o.Stderr,
	}
	if r.stdout == nil {
		r.stdout = io.Discard
	}
	if r.stderr == nil {
		r.stderr = io.Discard
	}
	return r.run(ctx)
}

type run struct {
	o       RunOptions
	level   string
	current string
	stdout  io.Writer
	stderr  io.Writer

	preCtx context.Context
	cancel context.CancelFunc
	sigs   *signalWatcher

	services []*serviceState
	backup   string
	saved    SavedDefinitions
	staged   *Staged
	release  Release
	// leftovers are the files an earlier update left beside the target, recorded
	// once after the update lock is taken.
	leftovers []string

	restarted []int
	degraded  bool
	outside   *outsideBroker
	canceled  bool

	rollingBack bool
	lock        *updateLock
}

type serviceState struct {
	ops       ServiceOps
	installed bool
	binary    string
	binaryOK  bool
	running   bool
	mainPID   int
}

type outsideBroker struct {
	pid     int
	version string
}

func (r *run) run(ctx context.Context) (Outcome, error) {
	r.preCtx, r.cancel = context.WithCancel(ctx)
	defer r.cancel()
	r.sigs = newSignalWatcher(r.o.Signals, r.cancel)
	defer r.sigs.stop()

	if !IsReleaseVersion(r.current) {
		return Outcome{}, fmt.Errorf("version %q is not a release build; only release builds can update themselves", r.o.Version)
	}
	if err := r.interrupted(); err != nil {
		return Outcome{}, err
	}

	if err := r.takeInventory(); err != nil {
		return Outcome{}, err
	}
	if err := r.interrupted(); err != nil {
		return Outcome{}, err
	}
	if err := r.checkIdentity(); err != nil {
		return Outcome{}, err
	}
	if err := r.checkRestartPossible(); err != nil {
		return Outcome{}, err
	}

	lockPath, err := r.lockPath()
	if err != nil {
		return Outcome{}, err
	}
	r.lock, err = acquireUpdateLock(lockPath)
	if err != nil {
		if errors.Is(err, errUpdateLockHeld) {
			return Outcome{}, fmt.Errorf("another peers update of the %s level is running", r.level)
		}
		return Outcome{}, err
	}
	defer r.lock.release()

	r.noteLeftovers()
	succeeded := false
	defer func() {
		if !succeeded {
			r.reportLeftoversLeftInPlace()
		}
	}()

	release, err := Latest(r.preCtx, r.o.Client, r.api())
	if err != nil {
		// Stop the watcher first: the caller's context may have been cancelled
		// by the same signal, and taking the signal after the watcher stopped
		// reads it from the channel even when the goroutine has not recorded it.
		r.sigs.stop()
		if sigErr := r.interrupted(); sigErr != nil {
			return Outcome{}, sigErr
		}
		return Outcome{}, err
	}
	r.release = release
	if err := r.interrupted(); err != nil {
		return Outcome{}, err
	}

	if !Newer(r.current, release.Version) {
		r.reportUpToDate()
		r.reportRemovedPathServices()
		return Outcome{}, nil
	}

	if err := r.confirmAndPrint(release); err != nil {
		return Outcome{}, err
	} else if r.canceled {
		return Outcome{}, nil
	}

	if err := r.stage(release); err != nil {
		r.sigs.stop()
		if sigErr := r.interrupted(); sigErr != nil {
			return Outcome{}, sigErr
		}
		return Outcome{}, err
	}
	defer r.staged.Discard()
	if err := r.interrupted(); err != nil {
		r.removeBackup()
		return Outcome{}, err
	}

	// From here on every failure or the first signal rolls back.
	r.sigs.stop()
	if err := r.interrupted(); err != nil {
		r.removeBackup()
		return Outcome{}, err
	}
	signal.Ignore(syscall.SIGPIPE)
	if err := r.staged.Commit(); err != nil {
		return Outcome{}, r.rollback(err)
	}
	if err := r.postUpdateStep(); err != nil {
		return Outcome{}, r.rollback(err)
	}
	if err := r.interrupted(); err != nil {
		return Outcome{}, r.rollback(err)
	}
	if err := r.loadedCheck(); err != nil {
		return Outcome{}, r.rollback(err)
	}
	if err := r.interrupted(); err != nil {
		return Outcome{}, r.rollback(err)
	}
	if err := r.restartServices(); err != nil {
		return Outcome{}, r.rollback(err)
	}
	if err := r.interrupted(); err != nil {
		return Outcome{}, r.rollback(err)
	}
	if err := r.waitForReports(r.restarted, release.Version); err != nil {
		return Outcome{}, r.rollback(err)
	}
	if err := r.interrupted(); err != nil {
		return Outcome{}, r.rollback(err)
	}

	r.removeBackup()
	r.removeLeftovers()
	succeeded = true
	r.reportSuccess()
	r.reportRemovedPathServices()
	return Outcome{Degraded: r.degraded}, nil
}

func (r *run) api() string {
	if r.o.API != "" {
		return r.o.API
	}
	return APIBase()
}

// interrupted reports the first signal that reached the procedure, or nil. A
// signal during the rollback is ignored.
func (r *run) interrupted() error {
	if r.rollingBack {
		return nil
	}
	if sig := r.sigs.take(); sig != nil {
		return fmt.Errorf("interrupted by %s", signalName(sig))
	}
	return nil
}

func (r *run) takeInventory() error {
	for _, ops := range r.o.Services {
		st := &serviceState{ops: ops}
		installed, err := ops.Installed()
		if err != nil {
			return err
		}
		st.installed = installed
		binary, ok, err := ops.Binary()
		if err != nil {
			return err
		}
		st.binary, st.binaryOK = binary, ok
		st.mainPID, st.running = ops.MainPID()
		r.services = append(r.services, st)
	}

	for _, st := range r.services {
		if !isBroker(st.ops.Kind) {
			continue
		}
		report, err := st.ops.Probe(r.preCtx)
		if err != nil {
			break
		}
		if !st.running || report.PID != st.mainPID {
			r.outside = &outsideBroker{pid: report.PID, version: report.Version}
		}
		break
	}
	return nil
}

func (r *run) checkIdentity() error {
	if r.o.Level != service.LevelSystem {
		system, err := r.o.SystemBinaries()
		if err != nil {
			return err
		}
		for _, binary := range system {
			if sameFile(binary, r.o.Target) {
				return errors.New("the system-level installation is updated as root; run sudo peers update")
			}
		}
	}
	for _, st := range r.services {
		if !st.installed || !st.binaryOK {
			continue
		}
		if !sameFile(st.binary, r.o.Target) {
			client, err := progname.ClientBinary(st.binary)
			if err != nil {
				client = st.binary
			}
			return fmt.Errorf("the %s-level %s service starts %s, not %s; run %s update",
				r.level, st.ops.Kind, client, r.o.Target, client)
		}
	}
	return checkTargetDirWritable(filepath.Dir(r.o.Target))
}

func (r *run) checkRestartPossible() error {
	for _, st := range r.services {
		if !st.running || st.ops.RestartPossible == nil {
			continue
		}
		if err := st.ops.RestartPossible(); err != nil {
			return fmt.Errorf("the %s-level %s service cannot be restarted from this session: %v; run peers update in a terminal of the account's graphical login session",
				r.level, st.ops.Kind, err)
		}
	}
	return nil
}

// removeWriteProbe removes the write probe checkTargetDirWritable wrote. It is
// a variable so a test can simulate a concurrent update's sweep removing the
// probe first.
var removeWriteProbe = removeIfPresent

func checkTargetDirWritable(dir string) error {
	f, err := os.CreateTemp(dir, ".peers-update-check-*")
	if err != nil {
		return fmt.Errorf("cannot write to %s: %v; run peers update as an account that can write it", dir, pathReason(err))
	}
	name := f.Name()
	closeErr := f.Close()
	removeErr := removeWriteProbe(name)
	if closeErr != nil {
		return fmt.Errorf("cannot write to %s: %v; run peers update as an account that can write it", dir, pathReason(closeErr))
	}
	if removeErr != nil {
		return fmt.Errorf("cannot remove the probe file in %s: %w", dir, removeErr)
	}
	return nil
}

func pathReason(err error) error {
	var pathErr *os.PathError
	if errors.As(err, &pathErr) {
		return pathErr.Err
	}
	return err
}

func sameFile(a, b string) bool {
	ai, err := os.Stat(a)
	if err != nil {
		return filepath.Clean(a) == filepath.Clean(b)
	}
	bi, err := os.Stat(b)
	if err != nil {
		return filepath.Clean(a) == filepath.Clean(b)
	}
	return os.SameFile(ai, bi)
}

func (r *run) lockPath() (string, error) {
	if r.o.LockPath != "" {
		return r.o.LockPath, nil
	}
	if err := config.CheckRuntimeDir(); err != nil {
		return "", err
	}
	return filepath.Join(config.RuntimeDir(os.Geteuid()), updateLockName), nil
}

// noteLeftovers records the files an earlier update left beside the target, so
// the run can remove them after a success or report them otherwise. It runs
// once, after the update lock, before the run creates any state of its own.
func (r *run) noteLeftovers() {
	files, err := leftoverFiles(r.o.Target)
	if err != nil {
		return
	}
	r.leftovers = files
}

// reportLeftoversLeftInPlace prints the line for every recorded rollback link,
// leaving staged and probe files unreported.
func (r *run) reportLeftoversLeftInPlace() {
	for _, path := range r.leftovers {
		if !isRollbackLink(path) {
			continue
		}
		_, _ = fmt.Fprintf(r.stderr, "peers update: %s is left from an earlier peers update that did not finish; it was left in place\n", path)
	}
}

// removeLeftovers removes the recorded leftovers after a successful update. It
// reports a rollback link it removed or could not remove; a failed removal does
// not fail the update. Every recorded path is a regular file found before the
// run made its own backup link, so the sweep never removes the run's set-aside.
func (r *run) removeLeftovers() {
	for _, path := range r.leftovers {
		if err := removeIfPresent(path); err != nil {
			_, _ = fmt.Fprintf(r.stderr, "peers update: %s was left from an earlier peers update that did not finish; it could not be removed: %v\n", path, pathReason(err))
			continue
		}
		if isRollbackLink(path) {
			_, _ = fmt.Fprintf(r.stderr, "peers update: %s was left from an earlier peers update that did not finish; removed\n", path)
		}
	}
}

func (r *run) reportUpToDate() {
	_, _ = fmt.Fprintf(r.stdout, "peers %s is up to date\n", r.current)
	for _, st := range r.services {
		if !st.running {
			continue
		}
		report, err := st.ops.Probe(r.preCtx)
		if err != nil {
			continue
		}
		if report.PID != st.mainPID {
			continue
		}
		if report.Version != "" && Newer(report.Version, r.current) {
			_, _ = fmt.Fprintf(r.stdout, "The %s-level %s service runs peers %s; restart it with %s.\n",
				r.level, st.ops.Kind, strings.TrimPrefix(report.Version, "v"), r.restartCommand(st.ops.Kind))
		}
	}
}

// reportRemovedPathServices runs the removed-path check under its bound and
// prints its findings on standard output and its problems on standard error.
// At the bound the check returns what it found so far; the run waits a short
// grace for that return, prints the findings it got and then the bound note,
// and prints only the note when nothing returns within the grace. It never
// fails the update or changes its outcome.
func (r *run) reportRemovedPathServices() {
	if r.o.RemovedPathServices == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), removedPathTimeout)
	defer cancel()

	type checked struct {
		definitions []service.RemovedPathDefinition
		problems    []service.RemovedPathProblem
	}
	done := make(chan checked, 1)
	go func() {
		definitions, problems := r.o.RemovedPathServices(ctx)
		done <- checked{definitions: definitions, problems: problems}
	}()

	select {
	case result := <-done:
		r.reportRemovedPathResult(result.definitions, result.problems)
		// The check may have returned at or after the bound; its findings
		// print either way, with the note.
		if ctx.Err() != nil {
			r.reportRemovedPathBound()
		}
	case <-ctx.Done():
		select {
		case result := <-done:
			r.reportRemovedPathResult(result.definitions, result.problems)
		case <-time.After(removedPathGrace):
		}
		r.reportRemovedPathBound()
	}
}

func (r *run) reportRemovedPathResult(definitions []service.RemovedPathDefinition, problems []service.RemovedPathProblem) {
	for _, problem := range problems {
		r.reportRemovedPathProblem(problem)
	}
	for _, definition := range definitions {
		r.reportRemovedPathDefinition(definition)
	}
}

func (r *run) reportRemovedPathBound() {
	_, _ = fmt.Fprintf(r.stderr, "peers update: the check of other accounts' user-level services did not finish within %s\n", removedPathBoundText)
}

func (r *run) reportRemovedPathProblem(problem service.RemovedPathProblem) {
	if problem.Path == "" {
		_, _ = fmt.Fprintf(r.stderr, "peers update: cannot list the accounts to check their user-level services: %s\n", problem.Reason)
		return
	}
	_, _ = fmt.Fprintf(r.stderr, "peers update: cannot check %s of account %s: %s\n", problem.Path, problem.Account, problem.Reason)
}

func (r *run) reportRemovedPathDefinition(definition service.RemovedPathDefinition) {
	_, _ = fmt.Fprintf(r.stdout, "The user-level %s service of account %s starts %s with a command path the installed release no longer accepts; it fails at its next start until %s runs %s install.\n",
		definition.Kind, definition.Account, sanitizeTerminalText(definition.Binary), definition.Account, definition.Program)
}

// sanitizeTerminalText escapes s so it occupies one terminal line.
func sanitizeTerminalText(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			fmt.Fprintf(&b, `\x%02x`, s[i])
			i++
			continue
		}
		switch {
		case r == '\t' || r == '\n' || r == '\r' || r == 0x2028 || r == 0x2029:
			b.WriteByte(' ')
		case unicode.IsControl(r) || unicode.Is(unicode.Cf, r):
			switch {
			case r < 0x100:
				fmt.Fprintf(&b, `\x%02x`, r)
			case r <= 0xFFFF:
				fmt.Fprintf(&b, `\u%04x`, r)
			default:
				fmt.Fprintf(&b, `\U%08x`, r)
			}
		default:
			b.WriteString(s[i : i+size])
		}
		i += size
	}
	return b.String()
}

func (r *run) restartCommand(kind string) string {
	command := "peers-relay restart"
	if isBroker(kind) {
		command = "peers-broker restart"
	}
	if r.o.Level == service.LevelSystem {
		return "sudo " + command
	}
	return command
}

func (r *run) confirmAndPrint(release Release) error {
	_, _ = fmt.Fprintf(r.stdout, "peers %s is installed at the %s level; %s is available.\n", r.current, r.level, release.Version)
	if release.URL != "" {
		_, _ = fmt.Fprintf(r.stdout, "Release: %s\n", release.URL)
	}
	ok, err := r.o.Confirm("Update? [y/N] ")
	if err != nil {
		return err
	}
	if !ok {
		_, _ = fmt.Fprintln(r.stdout, "Update canceled; nothing was changed.")
		r.canceled = true
	}
	return nil
}

func (r *run) stage(release Release) error {
	backup, err := backupTarget(r.o.Target)
	if err != nil {
		return err
	}
	r.backup = backup

	saved, err := r.o.SaveDefinitions()
	if err != nil {
		r.removeBackup()
		return err
	}
	r.saved = saved

	staged, err := Stage(r.preCtx, StageOptions{
		Target:  r.o.Target,
		Version: release.Version,
		API:     r.o.API,
		Client:  r.o.Client,
		GOOS:    r.o.GOOS,
		GOARCH:  r.o.GOARCH,
	})
	if err != nil {
		r.removeBackup()
		return err
	}
	r.staged = staged
	return nil
}

func (r *run) removeBackup() {
	if r.backup == "" {
		return
	}
	_ = os.Remove(r.backup)
	r.backup = ""
}

func (r *run) postUpdateStep() error {
	ctx, cancel := context.WithTimeout(context.Background(), postUpdateTimeout)
	defer cancel()

	cmd := postUpdateCommand(ctx, r.o.Target, progname.Client, "internal", "post-update")
	cmd.Dir = "/"
	cmd.Stdout = io.Discard
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	ownProcessGroup(cmd)
	err := cmd.Run()
	if err == nil {
		return nil
	}
	if ctx.Err() == context.DeadlineExceeded {
		return errors.New("the post-update step did not finish within " + postUpdateBoundText)
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) && exitErr.ExitCode() == 2 && !goPanicReported(stderr.Bytes()) {
		return nil
	}
	message := fmt.Sprintf("the post-update step failed: %v", err)
	if text := singleLine(stderr.String()); text != "" {
		message += " (stderr: " + text + ")"
	}
	return errors.New(message)
}

// ownProcessGroup puts cmd in a process group of its own and kills the whole
// group when ctx ends, so a descendant cannot keep the output pipes open after
// the command's deadline and stretch the wait.
func ownProcessGroup(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.WaitDelay = stepWaitDelay
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return os.ErrProcessDone
		}
		//procsig:allow the whole group of the command must die, not only its leader
		return unix.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
}

// goPanicReported reports whether stderr carries a Go runtime panic: a line
// beginning "panic: " or a goroutine stack trace.
func goPanicReported(stderr []byte) bool {
	for _, line := range strings.Split(string(stderr), "\n") {
		if strings.HasPrefix(line, "panic: ") || strings.HasPrefix(line, "goroutine ") {
			return true
		}
	}
	return false
}

func (r *run) loadedCheck() error {
	if r.o.DefinitionsLoaded == nil {
		return nil
	}
	if err := r.o.DefinitionsLoaded(); err != nil {
		return fmt.Errorf("the service manager did not load the rewritten definition: %w", err)
	}
	return nil
}

func (r *run) restartServices() error {
	for i, st := range r.services {
		if !st.running {
			continue
		}
		if err := r.interrupted(); err != nil {
			return err
		}
		r.restarted = append(r.restarted, i)
		if err := st.ops.Restart(); err != nil {
			return fmt.Errorf("restarting the %s-level %s service failed: %w", r.level, st.ops.Kind, err)
		}
	}
	return nil
}

// waitForReports polls the services at idx until each reports want from its
// main process, or fails. It reports whether a restarted Broker runs degraded.
func (r *run) waitForReports(idx []int, want string) error {
	if len(idx) == 0 {
		return nil
	}
	wait := r.wait()
	deadline := time.Now().Add(wait)
	expected := make(map[int]int, len(idx))
	done := make(map[int]bool, len(idx))

	for {
		if err := r.interrupted(); err != nil {
			return err
		}
		for _, i := range idx {
			if done[i] {
				continue
			}
			st := r.services[i]
			pid, running := st.ops.MainPID()
			if expected[i] == 0 {
				if !running || pid <= 0 {
					continue
				}
				expected[i] = pid
			} else if !running || pid != expected[i] {
				return fmt.Errorf("the %s-level %s service is not running after its restart", r.level, st.ops.Kind)
			}
			report, err := st.ops.Probe(context.Background())
			if err != nil {
				continue
			}
			if report.PID != expected[i] {
				continue
			}
			if strings.TrimPrefix(report.Version, "v") != strings.TrimPrefix(want, "v") {
				return fmt.Errorf("the %s-level %s service started peers %s, not peers %s",
					r.level, st.ops.Kind, strings.TrimPrefix(report.Version, "v"), strings.TrimPrefix(want, "v"))
			}
			done[i] = true
			if want == r.release.Version && isBroker(st.ops.Kind) && report.Degraded {
				r.degraded = true
			}
		}
		remaining := 0
		for _, i := range idx {
			if !done[i] {
				remaining++
			}
		}
		if remaining == 0 {
			return nil
		}
		if !time.Now().Before(deadline) {
			for _, i := range idx {
				if !done[i] {
					st := r.services[i]
					return fmt.Errorf("the %s-level %s service did not report peers %s within %s",
						r.level, st.ops.Kind, strings.TrimPrefix(want, "v"), humanDuration(wait))
				}
			}
		}
		time.Sleep(updateWaitTick)
	}
}

func (r *run) wait() time.Duration {
	if r.o.Wait > 0 {
		return r.o.Wait
	}
	return defaultUpdateWaitDuration()
}

func (r *run) rollback(cause error) error {
	r.rollingBack = true
	lines := []string{cause.Error()}

	if err := restoreTarget(r.backup, r.o.Target); err != nil {
		r.backup = ""
		return joinLines(append(lines, r.rollbackFailure(err, nil)...))
	}
	r.backup = ""

	if r.saved != nil {
		err := r.saved.Restore()
		if err != nil {
			var restoreErr *service.RestoreError
			errors.As(err, &restoreErr)
			reason := err
			if restoreErr != nil {
				switch {
				case restoreErr.Err != nil:
					reason = fmt.Errorf("the service definitions could not be restored: %v", restoreErr.Err)
				case restoreErr.Reload != nil:
					reason = fmt.Errorf("the service manager did not reload the restored service definitions: %v", restoreErr.Reload)
				}
			}
			return joinLines(append(lines, r.rollbackFailure(reason, restoreErr)...))
		}
	}

	for _, i := range r.restarted {
		st := r.services[i]
		if err := st.ops.Restart(); err != nil {
			reason := fmt.Errorf("restarting the %s-level %s service failed: %w", r.level, st.ops.Kind, err)
			return joinLines(append(lines, r.rollbackFailure(reason, nil)...))
		}
	}

	if len(r.restarted) > 0 {
		if err := r.waitForReports(r.restarted, r.current); err != nil {
			return joinLines(append(lines, r.rollbackFailure(err, nil)...))
		}
	}

	return joinLines(append(lines, r.rollbackLine()))
}

func (r *run) rollbackLine() string {
	if len(r.restarted) == 0 {
		return fmt.Sprintf("Rolled back to peers %s: the binary and the service definitions were restored.", r.current)
	}
	names := make([]string, len(r.restarted))
	for i, idx := range r.restarted {
		names[i] = fmt.Sprintf("the %s-level %s service", r.level, r.services[idx].ops.Kind)
	}
	verb := "run"
	if len(names) == 1 {
		verb = "runs"
	}
	return fmt.Sprintf("Rolled back to peers %s: the binary and the service definitions were restored; %s %s peers %s again.",
		r.current, joinAnd(names), verb, r.current)
}

func (r *run) rollbackFailure(cause error, restoreErr *service.RestoreError) []string {
	lines := []string{"Rollback failed: " + cause.Error()}
	lines = append(lines, r.binaryStateLine())
	if restoreErr != nil {
		for _, path := range restoreErr.Paths {
			lines = append(lines, fmt.Sprintf("The service definition at %s could not be restored.", path))
		}
		if restoreErr.Err != nil && restoreErr.Reload != nil {
			lines = append(lines, fmt.Sprintf("The service manager did not reload the restored service definitions: %v.", restoreErr.Reload))
		}
	}
	lines = append(lines, r.runningStateLine())
	return lines
}

func (r *run) binaryStateLine() string {
	version, err := binaryVersion(r.o.Target)
	if err != nil {
		return fmt.Sprintf("The version of the binary at %s cannot be determined: %v.", r.o.Target, err)
	}
	return fmt.Sprintf("The binary at %s is peers %s.", r.o.Target, version)
}

func (r *run) runningStateLine() string {
	var notRunning []string
	for _, st := range r.services {
		if !st.running {
			continue
		}
		if _, running := st.ops.MainPID(); !running {
			notRunning = append(notRunning, fmt.Sprintf("the %s-level %s service", r.level, st.ops.Kind))
		}
	}
	if len(notRunning) > 0 {
		return "Not running: " + strings.Join(notRunning, ", ") + "."
	}
	return fmt.Sprintf("Every peers service of the %s level that was running when the update started is running.", r.level)
}

func (r *run) reportSuccess() {
	_, _ = fmt.Fprintf(r.stdout, "Installed peers %s at %s.\n", r.release.Version, r.o.Target)
	brokerRestarted := false
	for _, st := range r.services {
		if !st.installed {
			continue
		}
		if st.running {
			_, _ = fmt.Fprintf(r.stdout, "Restarted the %s-level %s service; it runs peers %s.\n", r.level, st.ops.Kind, r.release.Version)
			if isBroker(st.ops.Kind) {
				brokerRestarted = true
			}
		} else {
			_, _ = fmt.Fprintf(r.stdout, "The %s-level %s service is not running and was not started; it runs peers %s when next started.\n", r.level, st.ops.Kind, r.release.Version)
		}
	}
	if brokerRestarted {
		_, _ = fmt.Fprintln(r.stdout, "Sessions that are already open keep the old MCP server until they are reopened; this Broker's connections recover automatically.")
	}
	if r.outside != nil {
		_, _ = fmt.Fprintf(r.stdout, "A Broker started outside the service manager (pid %d) still runs peers %s; restart it to run %s.\n",
			r.outside.pid, strings.TrimPrefix(r.outside.version, "v"), r.release.Version)
	}
}

func binaryVersion(path string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), versionBound)
	defer cancel()
	cmd := exec.CommandContext(ctx, path, "--version")
	ownProcessGroup(cmd)
	out, err := cmd.Output()
	if err != nil {
		return "", err
	}
	text := strings.TrimSpace(string(out))
	if !strings.HasPrefix(text, "peers ") {
		return "", fmt.Errorf("it reported %q", text)
	}
	return strings.TrimPrefix(text, "peers "), nil
}

func isBroker(kind string) bool {
	return strings.EqualFold(kind, "Broker")
}

func singleLine(text string) string {
	return strings.Join(strings.Fields(text), " ")
}

func humanDuration(d time.Duration) string {
	seconds := int64(d / time.Second)
	if seconds <= 1 {
		return "1 second"
	}
	return fmt.Sprintf("%d seconds", seconds)
}

func joinAnd(parts []string) string {
	switch len(parts) {
	case 0:
		return ""
	case 1:
		return parts[0]
	case 2:
		return parts[0] + " and " + parts[1]
	default:
		return strings.Join(parts[:len(parts)-1], ", ") + " and " + parts[len(parts)-1]
	}
}

func joinLines(lines []string) error {
	return errors.New(strings.Join(lines, "\n"))
}

func signalName(sig os.Signal) string {
	switch sig {
	case syscall.SIGINT:
		return "SIGINT"
	case syscall.SIGTERM:
		return "SIGTERM"
	case syscall.SIGHUP:
		return "SIGHUP"
	default:
		return sig.String()
	}
}

type signalWatcher struct {
	ch      <-chan os.Signal
	done    chan struct{}
	stopped chan struct{}
	cancel  context.CancelFunc

	stopOnce sync.Once
	mu       sync.Mutex
	first    os.Signal
}

func newSignalWatcher(ch <-chan os.Signal, cancel context.CancelFunc) *signalWatcher {
	w := &signalWatcher{
		ch:      ch,
		done:    make(chan struct{}),
		stopped: make(chan struct{}),
		cancel:  cancel,
	}
	if ch == nil {
		close(w.stopped)
	} else {
		go w.watch()
	}
	return w
}

func (w *signalWatcher) watch() {
	select {
	case sig := <-w.ch:
		w.record(sig)
	case <-w.done:
	}
	close(w.stopped)
}

func (w *signalWatcher) record(sig os.Signal) {
	w.mu.Lock()
	if w.first != nil {
		w.mu.Unlock()
		return
	}
	w.first = sig
	w.mu.Unlock()
	if w.cancel != nil {
		w.cancel()
	}
}

func (w *signalWatcher) take() os.Signal {
	w.mu.Lock()
	first := w.first
	w.mu.Unlock()
	if first != nil {
		return first
	}
	if w.ch == nil {
		return nil
	}
	select {
	case sig := <-w.ch:
		w.record(sig)
		return sig
	default:
		return nil
	}
}

// stop ends the watching goroutine and waits for it to record any signal it
// already took, so from here on take is the only reader of the channel.
func (w *signalWatcher) stop() {
	w.stopOnce.Do(func() {
		close(w.done)
		<-w.stopped
	})
}

type updateLock struct {
	file *os.File
}

func acquireUpdateLock(path string) (*updateLock, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, fmt.Errorf("cannot open the update lock %s: %w", path, err)
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, unix.EWOULDBLOCK) {
			return nil, errUpdateLockHeld
		}
		return nil, fmt.Errorf("cannot lock %s: %w", path, err)
	}
	return &updateLock{file: f}, nil
}

func (l *updateLock) release() {
	if l == nil || l.file == nil {
		return
	}
	_ = unix.Flock(int(l.file.Fd()), unix.LOCK_UN)
	_ = l.file.Close()
	l.file = nil
}
