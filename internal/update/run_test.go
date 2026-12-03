package update

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/wangzw/peers/internal/service"
)

const (
	runOldVersion = "0.1.0"
	runNewVersion = "0.2.0"
)

// runServer is a release server that serves the latest lookup, the tag lookup
// and the two downloads, counting the requests it answers.
type runServer struct {
	*httptest.Server
	requests    atomic.Int64
	tagRequests atomic.Int64
	downloads   atomic.Int64

	mu       sync.Mutex
	onLatest func()
}

func (s *runServer) setOnLatest(f func()) {
	s.mu.Lock()
	s.onLatest = f
	s.mu.Unlock()
}

func (s *runServer) latestHook() func() {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.onLatest
}

func newRunServer(t *testing.T, latest string, archive []byte, checksums string) *runServer {
	t.Helper()
	s := &runServer{}
	mux := http.NewServeMux()
	mux.HandleFunc("/repos/wangzw/peers/releases/latest", func(w http.ResponseWriter, _ *http.Request) {
		s.requests.Add(1)
		if hook := s.latestHook(); hook != nil {
			hook()
		}
		payload := map[string]any{
			"tag_name": "v" + latest,
			"html_url": s.URL + "/releases/v" + latest,
		}
		_ = json.NewEncoder(w).Encode(payload)
	})
	mux.HandleFunc("/repos/wangzw/peers/releases/tags/v"+latest, func(w http.ResponseWriter, _ *http.Request) {
		s.requests.Add(1)
		s.tagRequests.Add(1)
		payload := map[string]any{
			"tag_name": "v" + latest,
			"html_url": s.URL + "/releases/v" + latest,
			"assets": []map[string]string{
				{"name": testArchiveName(latest), "browser_download_url": s.URL + "/download/archive"},
				{"name": checksumsAsset, "browser_download_url": s.URL + "/download/checksums"},
			},
		}
		_ = json.NewEncoder(w).Encode(payload)
	})
	mux.HandleFunc("/download/archive", func(w http.ResponseWriter, _ *http.Request) {
		s.requests.Add(1)
		s.downloads.Add(1)
		_, _ = w.Write(archive)
	})
	mux.HandleFunc("/download/checksums", func(w http.ResponseWriter, _ *http.Request) {
		s.requests.Add(1)
		s.downloads.Add(1)
		_, _ = w.Write([]byte(checksums))
	})
	s.Server = httptest.NewTLSServer(mux)
	t.Cleanup(s.Close)
	return s
}

// fakeService stands in for one ServiceOps. Its zero value reports an installed,
// running Broker whose definition starts the target.
type fakeService struct {
	kind       string
	installed  bool
	installErr error
	binary     string
	binaryOK   bool
	binaryErr  error

	running  bool
	pid      int
	version  string
	degraded bool

	probeErr       error
	outsidePID     int
	outsideVersion string

	restartErrs []error
	after       []fakeRestart
	restarted   int

	restartPossibleErr   error
	restartPossibleCalls int
	noRestartPossible    bool

	mainPIDFn func() (int, bool)
	restartFn func() error
	probeFn   func(context.Context) (Report, error)
}

func (f *fakeService) restartPossible() error {
	f.restartPossibleCalls++
	return f.restartPossibleErr
}

type fakeRestart struct {
	pid     int
	version string
	running bool
}

func (f *fakeService) mainPID() (int, bool) {
	if f.mainPIDFn != nil {
		return f.mainPIDFn()
	}
	return f.pid, f.running
}

func (f *fakeService) Restart() error {
	if f.restartFn != nil {
		return f.restartFn()
	}
	i := f.restarted
	f.restarted++
	if i < len(f.restartErrs) && f.restartErrs[i] != nil {
		return f.restartErrs[i]
	}
	if len(f.after) > 0 {
		j := i
		if j >= len(f.after) {
			j = len(f.after) - 1
		}
		f.pid, f.version, f.running = f.after[j].pid, f.after[j].version, f.after[j].running
	}
	return nil
}

func (f *fakeService) Probe(ctx context.Context) (Report, error) {
	if f.probeFn != nil {
		return f.probeFn(ctx)
	}
	if f.probeErr != nil {
		return Report{}, f.probeErr
	}
	if f.outsidePID != 0 {
		return Report{PID: f.outsidePID, Version: f.outsideVersion, Degraded: f.degraded}, nil
	}
	if !f.running {
		return Report{}, errors.New("nothing answered")
	}
	return Report{PID: f.pid, Version: f.version, Degraded: f.degraded}, nil
}

func (f *fakeService) ops() ServiceOps {
	ops := ServiceOps{
		Kind:      f.kind,
		Installed: func() (bool, error) { return f.installed, f.installErr },
		Binary:    func() (string, bool, error) { return f.binary, f.binaryOK, f.binaryErr },
		MainPID:   f.mainPID,
		Restart:   f.Restart,
		Probe:     f.Probe,
	}
	if !f.noRestartPossible {
		ops.RestartPossible = f.restartPossible
	}
	return ops
}

type fakeSavedDefinitions struct {
	calls int
	err   error
}

func (s *fakeSavedDefinitions) Restore() error {
	s.calls++
	return s.err
}

type runHarness struct {
	t        *testing.T
	dir      string
	target   string
	original []byte
	latest   string
	server   *runServer

	svc   *fakeService
	extra []*fakeService

	saved       *fakeSavedDefinitions
	loadedCalls int
	loadedErr   error

	stdout, stderr bytes.Buffer
	signals        chan os.Signal
	ctx            context.Context

	confirmAnswer bool
	confirmErr    error
	confirmHook   func()

	loadedHook func()

	systemBinaries    []string
	systemBinariesErr error
	saveErr           error

	lockPath string
	wait     time.Duration
	level    service.Level
	version  string
	goos     string
	goarch   string
}

func newRunHarness(t *testing.T, latest, step string) *runHarness {
	t.Helper()
	h := &runHarness{
		t:             t,
		dir:           t.TempDir(),
		latest:        latest,
		level:         service.LevelUser,
		version:       runOldVersion,
		confirmAnswer: true,
		wait:          2 * time.Second,
		goos:          "linux",
		goarch:        "amd64",
	}
	h.target = filepath.Join(h.dir, binaryName)
	h.original = []byte("#!/bin/sh\necho \"peers " + runOldVersion + "\"\n")
	if err := os.WriteFile(h.target, h.original, 0o700); err != nil {
		t.Fatalf("writing the target: %v", err)
	}
	if err := os.Chmod(h.target, 0o700); err != nil {
		t.Fatalf("chmod the target: %v", err)
	}
	h.signals = make(chan os.Signal, 4)
	h.lockPath = filepath.Join(t.TempDir(), "update.lock")
	h.saved = &fakeSavedDefinitions{}
	h.svc = &fakeService{
		kind:      "Broker",
		installed: true,
		binary:    h.target,
		binaryOK:  true,
		running:   true,
		pid:       100,
		version:   runOldVersion,
	}
	h.useRelease(latest, step)
	return h
}

// useRelease rebuilds the release server and the binary it serves. The step is
// the post-update step's shell body; {dir} expands to the target's directory.
func (h *runHarness) useRelease(latest, step string) {
	h.t.Helper()
	h.latest = latest
	step = strings.ReplaceAll(step, "{dir}", h.dir)
	script := []byte("#!/bin/sh\n" +
		"if [ \"$1\" = \"--version\" ]; then echo \"peers " + latest + "\"; exit 0; fi\n" +
		step + "\n")
	archive := tarGz(h.t, tarEntry{name: binaryName, body: script, mode: 0o755})
	h.server = newRunServer(h.t, latest, archive, checksumsFor(archive, testArchiveName(latest)))
}

func (h *runHarness) services() []ServiceOps {
	ops := []ServiceOps{h.svc.ops()}
	for _, extra := range h.extra {
		ops = append(ops, extra.ops())
	}
	return ops
}

func (h *runHarness) options() RunOptions {
	return RunOptions{
		Level:   h.level,
		Version: h.version,
		Target:  h.target,
		Confirm: func(string) (bool, error) {
			if h.confirmHook != nil {
				h.confirmHook()
			}
			return h.confirmAnswer, h.confirmErr
		},
		Stdout:          &h.stdout,
		Stderr:          &h.stderr,
		API:             h.server.URL,
		Client:          h.server.Client(),
		GOOS:            h.goos,
		GOARCH:          h.goarch,
		LockPath:        h.lockPath,
		Wait:            h.wait,
		Signals:         h.signals,
		Services:        h.services(),
		SystemBinaries:  func() ([]string, error) { return h.systemBinaries, h.systemBinariesErr },
		SaveDefinitions: func() (SavedDefinitions, error) { return h.saved, h.saveErr },
		DefinitionsLoaded: func() error {
			if h.loadedHook != nil {
				h.loadedHook()
			}
			h.loadedCalls++
			return h.loadedErr
		},
	}
}

func (h *runHarness) run() (Outcome, error) {
	h.t.Helper()
	ctx := h.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	return Run(ctx, h.options())
}

func (h *runHarness) assertOriginalTarget() {
	h.t.Helper()
	got, err := os.ReadFile(h.target)
	if err != nil {
		h.t.Fatalf("reading the target: %v", err)
	}
	if !bytes.Equal(got, h.original) {
		h.t.Errorf("target = %q, want the original binary", got)
	}
}

func (h *runHarness) assertReplacedTarget() {
	h.t.Helper()
	got, err := os.ReadFile(h.target)
	if err != nil {
		h.t.Fatalf("reading the target: %v", err)
	}
	if bytes.Equal(got, h.original) {
		h.t.Error("the target was not replaced")
	}
	if !bytes.HasPrefix(got, []byte("#!/bin/sh")) {
		h.t.Errorf("target = %q, want the released script", got)
	}
}

func (h *runHarness) assertNoLeftovers() {
	h.t.Helper()
	assertNoStagedFile(h.t, h.dir)
	assertNoRollbackFiles(h.t, h.dir)
}

func TestRunRefusesNonReleaseBuild(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.version = "dev"

	_, err := h.run()
	want := `version "dev" is not a release build; only release builds can update themselves`
	if err == nil || err.Error() != want {
		t.Fatalf("Run() error = %v, want %q", err, want)
	}
	if got := h.server.requests.Load(); got != 0 {
		t.Errorf("release server received %d requests, want 0", got)
	}
	h.assertOriginalTarget()
	h.assertNoLeftovers()
}

func TestRunRefusesUserLevelSystemBinary(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.systemBinaries = []string{h.target}

	_, err := h.run()
	want := "the system-level installation is updated as root; run sudo peers update"
	if err == nil || err.Error() != want {
		t.Fatalf("Run() error = %v, want %q", err, want)
	}
	if got := h.server.requests.Load(); got != 0 {
		t.Errorf("release server received %d requests, want 0", got)
	}
	h.assertOriginalTarget()
}

// TestRunFailsOnAnUnreadableSystemDefinition checks that a system-level
// definition that cannot be read fails the update before the question and any
// request, leaving the target unchanged. The injected error is the one reading
// a definition path that is a directory produces, which even root cannot read
// as a file, so the case does not depend on the account running it.
func TestRunFailsOnAnUnreadableSystemDefinition(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	readErr := errors.New("cannot read /etc/systemd/system/peers.service: is a directory")
	h.systemBinariesErr = readErr
	asked := false
	h.confirmHook = func() { asked = true }

	_, err := h.run()
	if !errors.Is(err, readErr) {
		t.Fatalf("Run() error = %v, want the definition error", err)
	}
	if asked {
		t.Error("the update asked the question")
	}
	if got := h.server.requests.Load(); got != 0 {
		t.Errorf("release server received %d requests, want 0", got)
	}
	h.assertOriginalTarget()
}

func TestRunRefusesDefinitionStartingAnotherBinary(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.svc.binary = "/opt/old/peers"

	_, err := h.run()
	want := fmt.Sprintf("the user-level Broker service starts /opt/old/peers, not %s; run /opt/old/peers update", h.target)
	if err == nil || err.Error() != want {
		t.Fatalf("Run() error = %v, want %q", err, want)
	}
	if got := h.server.requests.Load(); got != 0 {
		t.Errorf("release server received %d requests, want 0", got)
	}
}

// TestRunRefusesAServiceThisSessionCannotRestart checks that a running service
// whose restart this session cannot perform stops the update before the lock
// and before any request.
func TestRunRefusesAServiceThisSessionCannotRestart(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.svc.restartPossibleErr = errors.New(`the session is "Background", not a graphical login session`)

	_, err := h.run()
	want := `the user-level Broker service cannot be restarted from this session: the session is "Background", not a graphical login session; run peers update in a terminal of the account's graphical login session`
	if err == nil || err.Error() != want {
		t.Fatalf("Run() error = %v, want %q", err, want)
	}
	if got := h.server.requests.Load(); got != 0 {
		t.Errorf("release server received %d requests, want 0", got)
	}
	if _, err := os.Stat(h.lockPath); !os.IsNotExist(err) {
		t.Errorf("the update lock file exists after the refusal: %v", err)
	}
	h.assertOriginalTarget()
	h.assertNoLeftovers()
}

// TestRunAsksARunningServiceWhetherItCanBeRestarted checks that the procedure
// asks a running service and proceeds when the answer is yes.
func TestRunAsksARunningServiceWhetherItCanBeRestarted(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.svc.after = []fakeRestart{{pid: 200, version: runNewVersion, running: true}}

	if _, err := h.run(); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if h.svc.restartPossibleCalls != 1 {
		t.Errorf("RestartPossible asked %d times, want 1", h.svc.restartPossibleCalls)
	}
}

// TestRunDoesNotAskAStoppedServiceWhetherItCanBeRestarted checks that a service
// stopped at the inventory is not asked.
func TestRunDoesNotAskAStoppedServiceWhetherItCanBeRestarted(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.svc.running = false
	h.svc.pid = 0
	h.svc.restartPossibleErr = errors.New("a stopped service was asked")

	if _, err := h.run(); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if h.svc.restartPossibleCalls != 0 {
		t.Errorf("RestartPossible asked %d times, want 0", h.svc.restartPossibleCalls)
	}
}

// TestRunDoesNotAskWithoutARestartPossibleFunction checks that a nil
// RestartPossible leaves the question unasked.
func TestRunDoesNotAskWithoutARestartPossibleFunction(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.svc.noRestartPossible = true
	h.svc.after = []fakeRestart{{pid: 200, version: runNewVersion, running: true}}

	if _, err := h.run(); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if h.svc.restartPossibleCalls != 0 {
		t.Errorf("RestartPossible asked %d times, want 0", h.svc.restartPossibleCalls)
	}
}

func TestRunRefusesUnwritableTargetDirectory(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.svc.installed = false
	blocker := filepath.Join(h.dir, "blocked")
	if err := os.WriteFile(blocker, []byte("not a directory"), 0o600); err != nil {
		t.Fatalf("writing the blocker: %v", err)
	}
	h.target = filepath.Join(blocker, binaryName)

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	for _, want := range []string{"cannot write to " + blocker, "run peers update as an account that can write it"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("Run() error = %v, want it to contain %q", err, want)
		}
	}
	if got := h.server.requests.Load(); got != 0 {
		t.Errorf("release server received %d requests, want 0", got)
	}
}

func TestRunRefusesHeldLock(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	file, err := os.OpenFile(h.lockPath, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatalf("opening the lock: %v", err)
	}
	t.Cleanup(func() { _ = file.Close() })
	if err := unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		t.Fatalf("taking the lock: %v", err)
	}
	t.Cleanup(func() { _ = unix.Flock(int(file.Fd()), unix.LOCK_UN) })

	_, runErr := h.run()
	want := "another peers update of the user level is running"
	if runErr == nil || runErr.Error() != want {
		t.Fatalf("Run() error = %v, want %q", runErr, want)
	}
	if got := h.server.requests.Load(); got != 0 {
		t.Errorf("release server received %d requests, want 0", got)
	}
	h.assertOriginalTarget()
}

func TestRunReportsLeftoverLinkAndLeavesIt(t *testing.T) {
	h := newRunHarness(t, runOldVersion, "")
	link := filepath.Join(h.dir, rollbackLinkPrefix+"leftover")
	if err := os.WriteFile(link, []byte("old binary"), 0o600); err != nil {
		t.Fatalf("writing the leftover link: %v", err)
	}

	outcome, err := h.run()
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if outcome.Degraded {
		t.Error("Outcome.Degraded = true, want false")
	}
	wantErrLine := fmt.Sprintf("peers update: %s is left from an earlier peers update that did not finish; it was left in place\n", link)
	if got := h.stderr.String(); !strings.Contains(got, wantErrLine) {
		t.Errorf("stderr = %q, want it to contain %q", got, wantErrLine)
	}
	if _, err := os.Stat(link); err != nil {
		t.Errorf("the leftover link was removed: %v", err)
	}
	if got := h.stdout.String(); !strings.HasPrefix(got, "peers 0.1.0 is up to date\n") {
		t.Errorf("stdout = %q, want the up-to-date line", got)
	}
}

func TestRunUpToDateReportsAnOlderRunningVersion(t *testing.T) {
	h := newRunHarness(t, runOldVersion, "")
	h.svc.version = "0.0.9"

	outcome, err := h.run()
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	want := "peers 0.1.0 is up to date\n" +
		"The user-level Broker service runs peers 0.0.9; restart it with peers service restart.\n"
	if got := h.stdout.String(); got != want {
		t.Errorf("stdout = %q, want %q", got, want)
	}
	if outcome.Degraded {
		t.Error("Outcome.Degraded = true, want false")
	}
}

func TestRunRefusedQuestionChangesNothing(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.confirmAnswer = false

	outcome, err := h.run()
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if outcome.Degraded {
		t.Error("Outcome.Degraded = true, want false")
	}
	want := "peers 0.1.0 is installed at the user level; 0.2.0 is available.\n" +
		"Release: " + h.server.URL + "/releases/v0.2.0\n" +
		"Update canceled; nothing was changed.\n"
	if got := h.stdout.String(); got != want {
		t.Errorf("stdout = %q, want %q", got, want)
	}
	if got := h.server.tagRequests.Load(); got != 0 {
		t.Errorf("tag endpoint received %d requests, want 0", got)
	}
	if h.saved.calls != 0 {
		t.Errorf("Restore called %d times, want 0", h.saved.calls)
	}
	h.assertOriginalTarget()
	h.assertNoLeftovers()
}

func TestRunConfirmErrorIsReturnedBeforeStaging(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.confirmErr = errors.New("standard input is not a terminal; add --yes")

	_, err := h.run()
	if err == nil || err.Error() != h.confirmErr.Error() {
		t.Fatalf("Run() error = %v, want %q", err, h.confirmErr)
	}
	if got := h.server.tagRequests.Load(); got != 0 {
		t.Errorf("tag endpoint received %d requests, want 0", got)
	}
	h.assertOriginalTarget()
	h.assertNoLeftovers()
}

func TestRunStagingFailureChangesNothing(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	// Serve checksums that do not match the archive.
	h.server = newRunServer(t, runNewVersion, releaseArchive(t, runNewVersion),
		checksumsFor([]byte("another archive"), testArchiveName(runNewVersion)))

	_, err := h.run()
	if err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("Run() error = %v, want a checksum failure", err)
	}
	if h.svc.restarted != 0 {
		t.Errorf("the service was restarted %d times, want 0", h.svc.restarted)
	}
	if h.saved.calls != 0 {
		t.Errorf("Restore called %d times, want 0", h.saved.calls)
	}
	if h.loadedCalls != 0 {
		t.Errorf("DefinitionsLoaded called %d times, want 0", h.loadedCalls)
	}
	h.assertOriginalTarget()
	h.assertNoLeftovers()
	if strings.Contains(h.stdout.String(), "Installed peers") {
		t.Errorf("stdout = %q, want no success line", h.stdout.String())
	}
}

func TestRunSuccessWithRunningBroker(t *testing.T) {
	step := "printf '%s' \"$*\" > {dir}/step-args\n" +
		"pwd > {dir}/step-cwd\n" +
		"read -r _ _ _ _ pgid _ < /proc/$$/stat; echo \"$pgid $$\" > {dir}/step-pgid"
	h := newRunHarness(t, runNewVersion, step)
	h.svc.after = []fakeRestart{{pid: 200, version: runNewVersion, running: true}}

	outcome, err := h.run()
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if outcome.Degraded {
		t.Error("Outcome.Degraded = true, want false")
	}
	want := "peers 0.1.0 is installed at the user level; 0.2.0 is available.\n" +
		"Release: " + h.server.URL + "/releases/v0.2.0\n" +
		"Installed peers 0.2.0 at " + h.target + ".\n" +
		"Restarted the user-level Broker service; it runs peers 0.2.0.\n" +
		"Sessions that are already open keep the old MCP server until they are reopened; this Broker's connections recover automatically.\n"
	if got := h.stdout.String(); got != want {
		t.Errorf("stdout = %q, want %q", got, want)
	}
	if h.svc.restarted != 1 {
		t.Errorf("the service was restarted %d times, want 1", h.svc.restarted)
	}
	if h.loadedCalls != 1 {
		t.Errorf("DefinitionsLoaded called %d times, want 1", h.loadedCalls)
	}
	if h.saved.calls != 0 {
		t.Errorf("Restore called %d times, want 0", h.saved.calls)
	}
	h.assertReplacedTarget()
	h.assertNoLeftovers()

	if got := h.stepFile("step-args"); got != "internal post-update" {
		t.Errorf("the post-update step received the arguments %q, want only its subcommand", got)
	}
	if got := h.stepFile("step-cwd"); got != "/\n" {
		t.Errorf("the post-update step ran in %q, want /", got)
	}
	pgid, pid := h.stepProcess(t)
	if pgid == 0 || pgid != pid {
		t.Errorf("the post-update step ran in process group %d, want its own process %d", pgid, pid)
	}
}

func (h *runHarness) stepFile(name string) string {
	h.t.Helper()
	data, err := os.ReadFile(filepath.Join(h.dir, name))
	if err != nil {
		h.t.Fatalf("reading %s: %v", name, err)
	}
	return string(data)
}

func (h *runHarness) stepProcess(t *testing.T) (pgid, pid int) {
	t.Helper()
	fields := strings.Fields(h.stepFile("step-pgid"))
	if len(fields) != 2 {
		t.Fatalf("step-pgid = %q, want two fields", h.stepFile("step-pgid"))
	}
	if _, err := fmt.Sscan(fields[0], &pgid); err != nil {
		t.Fatalf("parsing the process group: %v", err)
	}
	if _, err := fmt.Sscan(fields[1], &pid); err != nil {
		t.Fatalf("parsing the process id: %v", err)
	}
	return pgid, pid
}

func TestRunSuccessWithStoppedBroker(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.svc.running = false
	h.svc.pid = 0

	_, err := h.run()
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	want := "peers 0.1.0 is installed at the user level; 0.2.0 is available.\n" +
		"Release: " + h.server.URL + "/releases/v0.2.0\n" +
		"Installed peers 0.2.0 at " + h.target + ".\n" +
		"The user-level Broker service is not running and was not started; it runs peers 0.2.0 when next started.\n"
	if got := h.stdout.String(); got != want {
		t.Errorf("stdout = %q, want %q", got, want)
	}
	if h.svc.restarted != 0 {
		t.Errorf("the stopped service was restarted %d times, want 0", h.svc.restarted)
	}
	h.assertReplacedTarget()
}

func TestRunWithNothingInstalled(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.svc.installed = false
	h.svc.running = false
	h.svc.pid = 0

	_, err := h.run()
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	want := "peers 0.1.0 is installed at the user level; 0.2.0 is available.\n" +
		"Release: " + h.server.URL + "/releases/v0.2.0\n" +
		"Installed peers 0.2.0 at " + h.target + ".\n"
	if got := h.stdout.String(); got != want {
		t.Errorf("stdout = %q, want %q", got, want)
	}
	if h.svc.restarted != 0 {
		t.Errorf("the service was restarted %d times, want 0", h.svc.restarted)
	}
	h.assertReplacedTarget()
}

func TestRunDegradedOutcome(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.svc.degraded = true
	h.svc.after = []fakeRestart{{pid: 200, version: runNewVersion, running: true}}

	outcome, err := h.run()
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if !outcome.Degraded {
		t.Error("Outcome.Degraded = false, want true")
	}
}

func TestRunReportsAnOutsideBroker(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.svc.running = false
	h.svc.pid = 0
	h.svc.outsidePID = 999
	h.svc.outsideVersion = "0.0.8"

	_, err := h.run()
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	want := "A Broker started outside the service manager (pid 999) still runs peers 0.0.8; restart it to run 0.2.0.\n"
	if got := h.stdout.String(); !strings.HasSuffix(got, want) {
		t.Errorf("stdout = %q, want it to end with %q", got, want)
	}
	if h.svc.restarted != 0 {
		t.Errorf("the service was restarted %d times, want 0", h.svc.restarted)
	}
}

func TestRunSuccessReportsEveryInstalledService(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.svc.after = []fakeRestart{{pid: 200, version: runNewVersion, running: true}}
	relay := &fakeService{kind: "relay", installed: true, binary: h.target, binaryOK: true}
	h.extra = []*fakeService{relay}

	_, err := h.run()
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	want := "peers 0.1.0 is installed at the user level; 0.2.0 is available.\n" +
		"Release: " + h.server.URL + "/releases/v0.2.0\n" +
		"Installed peers 0.2.0 at " + h.target + ".\n" +
		"Restarted the user-level Broker service; it runs peers 0.2.0.\n" +
		"The user-level relay service is not running and was not started; it runs peers 0.2.0 when next started.\n" +
		"Sessions that are already open keep the old MCP server until they are reopened; this Broker's connections recover automatically.\n"
	if got := h.stdout.String(); got != want {
		t.Errorf("stdout = %q, want %q", got, want)
	}
	if relay.restarted != 0 {
		t.Errorf("the stopped relay service was restarted %d times, want 0", relay.restarted)
	}
}

func TestRunUpToDateNamesTheRelayRestartCommand(t *testing.T) {
	h := newRunHarness(t, runOldVersion, "")
	relay := &fakeService{
		kind:      "relay",
		installed: true,
		binary:    h.target,
		binaryOK:  true,
		running:   true,
		pid:       200,
		version:   "0.0.8",
	}
	h.extra = []*fakeService{relay}

	_, err := h.run()
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	want := "peers 0.1.0 is up to date\n" +
		"The user-level relay service runs peers 0.0.8; restart it with peers service restart --relay.\n"
	if got := h.stdout.String(); got != want {
		t.Errorf("stdout = %q, want %q", got, want)
	}
}

func TestRunReleasesTheLock(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.svc.after = []fakeRestart{{pid: 200, version: runNewVersion, running: true}}

	if _, err := h.run(); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	file, err := os.OpenFile(h.lockPath, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatalf("opening the lock: %v", err)
	}
	defer func() { _ = file.Close() }()
	if err := unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		t.Errorf("the update lock is still held after Run returned: %v", err)
	}
	_ = unix.Flock(int(file.Fd()), unix.LOCK_UN)
}

// TestRunRefusesUserLevelSystemBinaryThroughALink checks that a system
// definition that starts a symbolic link or a hard link to the target is
// recognized as the same file, not compared as two path strings.
func TestRunRefusesUserLevelSystemBinaryThroughALink(t *testing.T) {
	for _, tc := range []struct {
		name string
		link func(oldname, newname string) error
	}{
		{"symlink", os.Symlink},
		{"hard link", os.Link},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newRunHarness(t, runNewVersion, "")
			linked := filepath.Join(h.dir, "linked-peers")
			if err := tc.link(h.target, linked); err != nil {
				t.Fatalf("linking the target: %v", err)
			}
			h.systemBinaries = []string{linked}

			_, err := h.run()
			want := "the system-level installation is updated as root; run sudo peers update"
			if err == nil || err.Error() != want {
				t.Fatalf("Run() error = %v, want %q", err, want)
			}
			if got := h.server.requests.Load(); got != 0 {
				t.Errorf("release server received %d requests, want 0", got)
			}
			h.assertOriginalTarget()
		})
	}
}

// TestRunSignalDuringLookupReportsTheSignal checks that a signal which cancels
// the caller's context while the release lookup runs is reported as the
// signal, not as a cancelled context.
func TestRunSignalDuringLookupReportsTheSignal(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h.ctx = ctx
	h.server.setOnLatest(func() {
		h.signals <- syscall.SIGINT
		cancel()
	})

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	if first := strings.Split(err.Error(), "\n")[0]; first != "interrupted by SIGINT" {
		t.Fatalf("first line = %q, want %q", first, "interrupted by SIGINT")
	}
	if got := h.server.tagRequests.Load(); got != 0 {
		t.Errorf("tag endpoint received %d requests, want 0", got)
	}
	h.assertOriginalTarget()
	h.assertNoLeftovers()
}
