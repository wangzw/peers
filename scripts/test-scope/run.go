package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"time"
)

// scopeSignals are the signals the runner relays to a running go test. Each
// invocation runs in its own process group, so the terminal delivers these to
// the runner alone; relaying them stops the test binary with the runner.
var scopeSignals = []os.Signal{os.Interrupt, syscall.SIGTERM, syscall.SIGHUP, syscall.SIGQUIT}

// errStopRequested refuses a start once a signal has asked the plan to stop.
var errStopRequested = errors.New("stop requested before the invocation started")

// tally is the count one invocation reports and the runner sums. Packages is a
// set, so the summed "in <m> packages" counts a package only once even when the
// unit and testenv rounds or split named invocations name it several times.
type tally struct {
	Named    int      `json:"named"`
	Packages []string `json:"packages"`
	Ran      int      `json:"ran"`
}

// pidBox holds the process group of the running invocation and the stop
// request. It serializes the group's id with signal delivery, so a signal that
// arrives while the child is starting waits until its group is recorded and one
// that arrives as it ends finds no group to signal.
type pidBox struct {
	mu      sync.Mutex
	pgid    int
	stopped chan struct{}
	once    sync.Once
}

func newPidBox() *pidBox {
	return &pidBox{stopped: make(chan struct{})}
}

// starting runs start with the box held, so a signal cannot slip between the
// child starting and its process group being recorded. A stop request recorded
// before this point refuses the start: the signal that recorded it found no
// group, and a child started afterwards would run with no signal to stop it. A
// failed start records no group.
func (b *pidBox) starting(start func() (int, error)) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.stopRequested() {
		return 0, errStopRequested
	}
	pgid, err := start()
	if err != nil {
		b.pgid = 0
		return 0, err
	}
	b.pgid = pgid
	return pgid, nil
}

// finish clears the group under the lock once the invocation's leader has
// exited, before it is reaped. Until the leader is reaped its pid, which is
// also the group id, cannot be reused, so a signal that arrives before this
// runs reaches only this group and one that arrives afterwards finds none.
func (b *pidBox) finish() {
	b.mu.Lock()
	b.pgid = 0
	b.mu.Unlock()
}

// signal records a stop request and sends sig to the running child's process
// group, or sends nothing when none is recorded. Both happen under the lock, so
// a start that follows refuses and a start already in progress records its
// group before the signal is sent.
func (b *pidBox) signal(sig syscall.Signal) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.once.Do(func() { close(b.stopped) })
	sendGroupSignal(b.pgid, sig)
}

// requestStop records a stop request for a signal that is not a syscall.Signal.
func (b *pidBox) requestStop() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.once.Do(func() { close(b.stopped) })
}

// stopRequested reports whether a stop has been requested. Reading a closed
// channel is safe without the lock.
func (b *pidBox) stopRequested() bool {
	select {
	case <-b.stopped:
		return true
	default:
		return false
	}
}

// sendGroupSignal sends sig to the process group led by pgid, so go run, the
// test binary and anything either started stop together. procsig.SendSignal
// refuses the negative pid a group signal needs, so this is the direct call its
// exemption marker covers.
func sendGroupSignal(pgid int, sig syscall.Signal) {
	if pgid <= 1 {
		return
	}
	//procsig:allow signals the invocation's process group so the test binary stops with go run
	_ = syscall.Kill(-pgid, sig)
}

// sigRelay forwards a signal to the running invocation's process group and
// records in the box that a stop was requested. It reads the signals main
// notified on until stop closes quit. A nil relay never stops the plan.
type sigRelay struct {
	sigs <-chan os.Signal
	box  *pidBox
	quit chan struct{}
}

func newSigRelay(sigs <-chan os.Signal) *sigRelay {
	return &sigRelay{sigs: sigs, box: newPidBox(), quit: make(chan struct{})}
}

// start runs the relay in the background.
func (r *sigRelay) start() { go r.loop() }

// stop ends the relay's loop.
func (r *sigRelay) stop() { close(r.quit) }

func (r *sigRelay) loop() {
	for {
		select {
		case <-r.quit:
			return
		case sig := <-r.sigs:
			r.handle(sig)
		}
	}
}

// handle forwards sig to the invocation's group and records the stop, so the
// plan ends after the current invocation and realReporter can remove its
// temporary directory.
func (r *sigRelay) handle(sig os.Signal) {
	if s, ok := sig.(syscall.Signal); ok {
		r.box.signal(s)
		return
	}
	r.box.requestStop()
}

// stopRequested reports whether a signal has recorded a stop request.
func (r *sigRelay) stopRequested() bool {
	if r == nil {
		return false
	}
	return r.box.stopRequested()
}

// execFunc starts one planned go test invocation. It begins the child in its own
// process group and records that group in box so a relayed signal reaches the
// test binary. It returns the go test -json stream and a function that waits for
// the invocation and reports its status.
type execFunc func(inv Invocation, box *pidBox) (stream io.Reader, wait func() error, err error)

// reportFunc turns one invocation's stream into the report written to w, checks
// the invocation's expectations, and returns its tally.
type reportFunc func(w io.Writer, label string, progress bool, stream io.Reader, expects []expectation) (tally, error)

// roundSpec is one round the runner prints and runs.
type roundSpec struct {
	round     Round
	plan      roundPlan
	label     string
	progress  bool
	noEntries string // printed when the round has no invocation
}

// hasUnitEntry reports whether the scope names any unit entry. test-scope runs
// the unit and testenv rounds for it; without one it says so and runs nothing.
func hasUnitEntry(cs *checkedScope) bool {
	return cs.unitAll || len(cs.unitWhole) > 0 || len(cs.unitNamed) > 0 || len(cs.testenvNamed) > 0
}

// runPlan prints the scope, runs every planned invocation, and ends with the
// scope summary line. It runs every invocation even after one fails, as make
// test runs both rounds, and returns nonzero when any of them failed or a
// signal stopped it. A signal on relay stops the run after the current
// invocation and refuses the next one; a nil relay wants no signal handling.
func runPlan(scopeText string, specs []roundSpec, start execFunc, report reportFunc, out io.Writer, relay *sigRelay) int {
	if !strings.HasSuffix(scopeText, "\n") {
		scopeText += "\n"
	}
	_, _ = fmt.Fprint(out, scopeText)

	box := newPidBox()
	if relay != nil {
		box = relay.box
	}

	status := 0
	anyRun := false
	interrupted := false
	pkgSet := map[string]bool{}
	var sums tally
	for _, spec := range specs {
		if len(spec.plan.invocations) == 0 {
			if spec.noEntries != "" {
				_, _ = fmt.Fprintln(out, spec.noEntries)
			}
			continue
		}
		roundRan := 0
		for _, inv := range spec.plan.invocations {
			anyRun = true
			printInvocation(out, inv)
			stream, wait, err := start(inv, box)
			if err != nil {
				_, _ = fmt.Fprintf(out, "scope: %s %s: %v\n", inv.Round, strings.Join(inv.Packages, " "), err)
				status = 1
			} else {
				t, rerr := report(out, spec.label, spec.progress, stream, inv.Expectations)
				// Drain whatever the report did not read, so a report that
				// returned before starting its reader cannot leave go test
				// blocked on a full pipe.
				_, _ = io.Copy(io.Discard, stream)
				werr := wait()
				sums.Named += t.Named
				for _, p := range t.Packages {
					pkgSet[p] = true
				}
				sums.Ran += t.Ran
				roundRan += t.Ran
				if rerr != nil || werr != nil {
					status = 1
				}
			}
			if relay.stopRequested() {
				interrupted = true
				break
			}
		}
		if spec.plan.minOne && roundRan == 0 {
			_, _ = fmt.Fprintf(out, "scope: %s ran no test\n", spec.round)
			status = 1
		}
		if interrupted {
			break
		}
	}

	sums.Packages = make([]string, 0, len(pkgSet))
	for p := range pkgSet {
		sums.Packages = append(sums.Packages, p)
	}
	if interrupted {
		status = 1
	}
	if anyRun {
		_, _ = fmt.Fprintf(out, "scope: named %d tests in %d packages, ran %d tests\n", sums.Named, len(sums.Packages), sums.Ran)
	}
	return status
}

// printInvocation prints the one line that names an invocation's round,
// packages and number of named tests.
func printInvocation(w io.Writer, inv Invocation) {
	line := fmt.Sprintf("scope: %s %s", inv.Round, strings.Join(inv.Packages, " "))
	if inv.Named > 0 {
		line += fmt.Sprintf(" (%d named tests)", inv.Named)
	}
	if inv.SameNameNote != "" {
		line += "; " + inv.SameNameNote
	}
	_, _ = fmt.Fprintln(w, line)
}

// realExecer starts go test, wrapping the testenv round in tempdir-run so the
// hook tests get the runtime root and home make test gives them.
type realExecer struct {
	Dir string
}

func (e realExecer) start(inv Invocation, box *pidBox) (io.Reader, func() error, error) {
	var cmd *exec.Cmd
	if inv.Tempdir {
		args := []string{"run", "./scripts/tempdir-run", "-env", "PEERS_TEST_RUNTIME_ROOT", "-env", "PEERS_TEST_HOME", "--", "go", "test"}
		cmd = exec.Command("go", append(args, inv.Args...)...)
	} else {
		cmd = exec.Command("go", append([]string{"test"}, inv.Args...)...)
	}
	cmd.Dir = e.Dir
	// Its own process group, so a relayed signal reaches the test binary go
	// (or go run) started and not only go itself.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	stream, err := cmd.StdoutPipe()
	if err != nil {
		return nil, nil, err
	}
	cmd.Stderr = os.Stderr
	if _, err := box.starting(func() (int, error) {
		if err := cmd.Start(); err != nil {
			return 0, err
		}
		return cmd.Process.Pid, nil
	}); err != nil {
		return nil, nil, err
	}
	wait := func() error {
		// Wait until the leader has exited without reaping it, so its pid,
		// which is also the group id, cannot be reused while the box still
		// records it; then clear the group under the lock and only then reap
		// the leader.
		aerr := awaitExit(cmd.Process.Pid, stream)
		box.finish()
		werr := cmd.Wait()
		if aerr != nil && werr == nil {
			return aerr
		}
		return werr
	}
	return stream, wait, nil
}

// report timing: the report process is bounded so a stuck testreport cannot
// hold the run, and its pipes are bounded so a stuck reader cannot hold Wait.
const (
	// defaultReportTimeout bounds the report process of the unit and testenv
	// rounds, whose go test keeps its ten-minute default timeout. The e2e round
	// derives its bound from the run's -timeout instead, because E2E_TIMEOUT may
	// exceed any fixed default.
	defaultReportTimeout = 2 * time.Hour
	// reportTimeoutMargin is added to an invocation's go test -timeout to bound
	// its report process, so testreport outlives the child go test the -timeout
	// stops and prints the summary before it is killed.
	reportTimeoutMargin = 10 * time.Minute
	// reportWaitDelay bounds the time Wait spends on the report's pipes after
	// the process exits or is killed.
	reportWaitDelay = 10 * time.Second
)

// e2eReportTimeout returns the report process bound for an e2e go test stopped by
// -timeout goTimeout. It must outlast the child, so a raised E2E_TIMEOUT does not
// kill testreport mid-run. A zero goTimeout means go test has no timeout; the
// report keeps the default bound rather than shrinking below it.
func e2eReportTimeout(goTimeout time.Duration) time.Duration {
	if goTimeout <= 0 {
		return defaultReportTimeout
	}
	return goTimeout + reportTimeoutMargin
}

// realReporter runs scripts/testreport over the stream, giving it the
// invocation's expectations and collecting its tally. Timeout bounds the report
// process; zero uses defaultReportTimeout. WaitDelay bounds the wait for the
// report's pipes; zero uses reportWaitDelay.
type realReporter struct {
	Dir       string
	Timeout   time.Duration
	WaitDelay time.Duration
}

func (r realReporter) report(w io.Writer, label string, progress bool, stream io.Reader, expects []expectation) (tally, error) {
	dir, err := os.MkdirTemp("", "test-scope")
	if err != nil {
		return tally{}, err
	}
	defer func() { _ = os.RemoveAll(dir) }()

	expectPath := dir + "/expect"
	if err := os.WriteFile(expectPath, []byte(expectFile(expects)), 0o644); err != nil {
		return tally{}, err
	}
	tallyPath := dir + "/tally"

	args := []string{"run", "./scripts/testreport", "-label", label, "-expect", expectPath, "-tally", tallyPath}
	if progress {
		args = append(args, "-progress")
	}
	args = append(args, "-")
	timeout := r.Timeout
	if timeout <= 0 {
		timeout = defaultReportTimeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", args...)
	cmd.Dir = r.Dir
	cmd.Stdin = stream
	cmd.Stdout = w
	cmd.Stderr = os.Stderr
	waitDelay := r.WaitDelay
	if waitDelay <= 0 {
		waitDelay = reportWaitDelay
	}
	cmd.WaitDelay = min(waitDelay, timeout)
	runErr := cmd.Run()

	t := tally{}
	if data, err := os.ReadFile(tallyPath); err == nil {
		if jerr := json.Unmarshal(data, &t); jerr != nil {
			return tally{}, jerr
		}
	}
	if runErr != nil {
		return t, runErr
	}
	return t, nil
}

// expectFile renders expectations as testreport reads them: a package per line,
// or a package and a test name.
func expectFile(expects []expectation) string {
	var b strings.Builder
	for _, e := range expects {
		if e.test == "" {
			b.WriteString(e.pkg + "\n")
		} else {
			b.WriteString(e.pkg + " " + e.test + "\n")
		}
	}
	return b.String()
}
