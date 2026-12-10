package update

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/internal/service"
	"golang.org/x/sys/unix"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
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

	removedPath      func(ctx context.Context) ([]service.RemovedPathDefinition, []service.RemovedPathProblem)
	removedPathCalls int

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
		RemovedPathServices: h.removedPathServices(),
	}
}

// removedPathServices wraps the harness's fake check to count its calls. A nil
// fake leaves the option nil, so Run checks nothing.
func (h *runHarness) removedPathServices() func(context.Context) ([]service.RemovedPathDefinition, []service.RemovedPathProblem) {
	if h.removedPath == nil {
		return nil
	}
	return func(ctx context.Context) ([]service.RemovedPathDefinition, []service.RemovedPathProblem) {
		h.removedPathCalls++
		return h.removedPath(ctx)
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

// TestCheckIdentityFollowsServiceBinaryLink checks that the identity check
// compares a service definition's program-name link with the client binary by
// file identity, and that a refusal names the resolved target, not the link.
func TestCheckIdentityFollowsServiceBinaryLink(t *testing.T) {
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(dir, progname.Client)
	if err := os.WriteFile(target, []byte("binary"), 0o755); err != nil {
		t.Fatal(err)
	}
	linkedTarget := filepath.Join(dir, progname.Broker)
	if err := os.Symlink(progname.Client, linkedTarget); err != nil {
		t.Fatal(err)
	}
	other := filepath.Join(dir, "other")
	if err := os.WriteFile(other, []byte("binary"), 0o755); err != nil {
		t.Fatal(err)
	}
	otherLink := filepath.Join(t.TempDir(), progname.Relay)
	if err := os.Symlink(other, otherLink); err != nil {
		t.Fatal(err)
	}

	newIdentityRun := func(binary string) *run {
		return &run{
			o: RunOptions{
				Level:          service.LevelUser,
				Target:         target,
				SystemBinaries: func() ([]string, error) { return nil, nil },
			},
			level: "user",
			services: []*serviceState{{
				ops:       ServiceOps{Kind: "Broker"},
				installed: true,
				binaryOK:  true,
				binary:    binary,
			}},
		}
	}

	if err := newIdentityRun(linkedTarget).checkIdentity(); err != nil {
		t.Errorf("checkIdentity refused a link to the target: %v", err)
	}
	err = newIdentityRun(otherLink).checkIdentity()
	if err == nil {
		t.Fatal("checkIdentity accepted a link to another file")
	}
	if strings.Contains(err.Error(), otherLink) {
		t.Errorf("error %q names the link path, want the resolved path", err)
	}
	if !strings.Contains(err.Error(), other) {
		t.Errorf("error %q does not name the resolved path %q", err, other)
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
	staged := filepath.Join(h.dir, ".peers-update-24680")
	probe := filepath.Join(h.dir, ".peers-update-check-13579")
	for _, path := range []string{link, staged, probe} {
		if err := os.WriteFile(path, []byte("old binary"), 0o600); err != nil {
			t.Fatalf("writing the leftover %s: %v", path, err)
		}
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
	if got := strings.Count(h.stderr.String(), "it was left in place"); got != 1 {
		t.Errorf("stderr names a left-in-place leftover %d times, want 1", got)
	}
	for _, path := range []string{link, staged, probe} {
		if _, err := os.Stat(path); err != nil {
			t.Errorf("the leftover %s was removed: %v", path, err)
		}
		if strings.Contains(h.stderr.String(), path) && path != link {
			t.Errorf("stderr = %q, want no line naming %s", h.stderr.String(), path)
		}
	}
	if got := h.stdout.String(); !strings.HasPrefix(got, "peers 0.1.0 is up to date\n") {
		t.Errorf("stdout = %q, want the up-to-date line", got)
	}
}

// plantLeftovers writes a file for each name in dir and returns the paths.
func plantLeftovers(t *testing.T, dir string, names ...string) []string {
	t.Helper()
	paths := make([]string, len(names))
	for i, name := range names {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte("leftover"), 0o600); err != nil {
			t.Fatalf("planting %s: %v", name, err)
		}
		paths[i] = path
	}
	return paths
}

// assertLeftoversRemain fails when any of paths is gone.
func assertLeftoversRemain(t *testing.T, paths ...string) {
	t.Helper()
	for _, path := range paths {
		if _, err := os.Stat(path); err != nil {
			t.Errorf("the leftover %s is gone: %v", path, err)
		}
	}
}

// assertLeftoverLine fails unless stderr contains want exactly once.
func assertLeftoverLine(t *testing.T, stderr, want string) {
	t.Helper()
	if got := strings.Count(stderr, want); got != 1 {
		t.Errorf("stderr contains %q %d times, want 1:\n%s", want, got, stderr)
	}
}

// TestRunSuccessRemovesLeftovers checks that a successful update removes the
// rollback link, staged file and probe file an earlier update left, reports the
// link it removed, and leaves no line for the others.
func TestRunSuccessRemovesLeftovers(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.svc.after = []fakeRestart{{pid: 200, version: runNewVersion, running: true}}
	paths := plantLeftovers(t, h.dir,
		rollbackLinkPrefix+"planted", ".peers-update-123456", ".peers-update-check-789")
	link, staged, probe := paths[0], paths[1], paths[2]

	_, err := h.run()
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	for _, path := range []string{link, staged, probe} {
		if _, statErr := os.Stat(path); !os.IsNotExist(statErr) {
			t.Errorf("%s was not removed: %v", path, statErr)
		}
	}
	h.assertReplacedTarget()
	h.assertNoLeftovers()
	assertLeftoverLine(t, h.stderr.String(),
		fmt.Sprintf("peers update: %s was left from an earlier peers update that did not finish; removed\n", link))
	if strings.Contains(h.stderr.String(), "it was left in place") {
		t.Errorf("stderr = %q, want no left-in-place line on success", h.stderr.String())
	}
	for _, path := range []string{staged, probe} {
		if strings.Contains(h.stderr.String(), path) {
			t.Errorf("stderr = %q, want no line naming %s", h.stderr.String(), path)
		}
	}
}

// TestRunDeclinedQuestionLeavesLeftovers checks that declining the update
// removes nothing and reports the rollback link without naming the others.
func TestRunDeclinedQuestionLeavesLeftovers(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.confirmAnswer = false
	paths := plantLeftovers(t, h.dir,
		rollbackLinkPrefix+"kept", ".peers-update-1234", ".peers-update-check-5678")

	_, err := h.run()
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	assertLeftoversRemain(t, paths...)
	assertLeftoverLine(t, h.stderr.String(),
		fmt.Sprintf("peers update: %s is left from an earlier peers update that did not finish; it was left in place\n", paths[0]))
	for _, path := range paths[1:] {
		if strings.Contains(h.stderr.String(), path) {
			t.Errorf("stderr = %q, want no line naming %s", h.stderr.String(), path)
		}
	}
}

// TestRunStagingFailureLeavesLeftovers checks that a failed download removes
// nothing and reports the rollback link.
func TestRunStagingFailureLeavesLeftovers(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.server = newRunServer(t, runNewVersion, releaseArchive(t, runNewVersion),
		checksumsFor([]byte("another archive"), testArchiveName(runNewVersion)))
	paths := plantLeftovers(t, h.dir,
		rollbackLinkPrefix+"kept", ".peers-update-1234", ".peers-update-check-5678")

	_, err := h.run()
	if err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("Run() error = %v, want a checksum failure", err)
	}
	assertLeftoversRemain(t, paths...)
	h.assertOriginalTarget()
	assertLeftoverLine(t, h.stderr.String(),
		fmt.Sprintf("peers update: %s is left from an earlier peers update that did not finish; it was left in place\n", paths[0]))
}

// TestRunRollbackLeavesLeftovers checks that a failed post-update step restores
// the binary, leaves the leftovers, and reports the rollback link.
func TestRunRollbackLeavesLeftovers(t *testing.T) {
	h := newRunHarness(t, runNewVersion, `echo "boom" >&2; exit 1`)
	paths := plantLeftovers(t, h.dir,
		rollbackLinkPrefix+"kept", ".peers-update-1234", ".peers-update-check-5678")

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	lines := strings.Split(err.Error(), "\n")
	want := []string{
		"the post-update step failed: exit status 1 (stderr: boom)",
		"Rolled back to peers 0.1.0: the binary and the service definitions were restored.",
	}
	if len(lines) != len(want) {
		t.Fatalf("error = %q, want %d lines", err, len(want))
	}
	for i := range want {
		if lines[i] != want[i] {
			t.Errorf("line %d = %q, want %q", i+1, lines[i], want[i])
		}
	}
	assertLeftoversRemain(t, paths...)
	h.assertOriginalTarget()
	assertLeftoverLine(t, h.stderr.String(),
		fmt.Sprintf("peers update: %s is left from an earlier peers update that did not finish; it was left in place\n", paths[0]))
}

// TestRunRollbackFailureLeavesLeftovers checks that a rollback that itself
// fails leaves the planted leftovers in place.
func TestRunRollbackFailureLeavesLeftovers(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "exit 1")
	h.saved.err = &service.RestoreError{Err: errors.New("permission denied")}
	paths := plantLeftovers(t, h.dir,
		rollbackLinkPrefix+"kept", ".peers-update-1234", ".peers-update-check-5678")

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	if !strings.Contains(err.Error(), "Rollback failed: the service definitions could not be restored: permission denied") {
		t.Errorf("error = %q, want the rollback failure", err)
	}
	assertLeftoversRemain(t, paths...)
	assertLeftoverLine(t, h.stderr.String(),
		fmt.Sprintf("peers update: %s is left from an earlier peers update that did not finish; it was left in place\n", paths[0]))
}

// TestRunKeepsNamesOutsideTheLeftoverPatterns checks that a successful update
// removes no name other than the three exact patterns.
func TestRunKeepsNamesOutsideTheLeftoverPatterns(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.svc.after = []fakeRestart{{pid: 200, version: runNewVersion, running: true}}
	paths := plantLeftovers(t, h.dir,
		".peers-update-abc", ".peers-update-check", ".peers-config-1", ".peers-install-1", "peers-old")

	_, err := h.run()
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	assertLeftoversRemain(t, paths...)
	for _, path := range paths {
		if strings.Contains(h.stderr.String(), path) {
			t.Errorf("stderr = %q, want no line naming %s", h.stderr.String(), path)
		}
	}
}

// TestRunPrintsTheLeftoverLineOnceOnAFailedLookup checks that the report is
// printed at the outcome, not also at the lock.
func TestRunPrintsTheLeftoverLineOnceOnAFailedLookup(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	link := filepath.Join(h.dir, rollbackLinkPrefix+"kept")
	if err := os.WriteFile(link, []byte("leftover"), 0o600); err != nil {
		t.Fatalf("planting the link: %v", err)
	}
	h.server.Close()

	if _, err := h.run(); err == nil {
		t.Fatal("Run() = nil, want a lookup error")
	}
	assertLeftoverLine(t, h.stderr.String(),
		fmt.Sprintf("peers update: %s is left from an earlier peers update that did not finish; it was left in place\n", link))
	if _, err := os.Stat(link); err != nil {
		t.Errorf("the link was removed: %v", err)
	}
}

// TestRemoveLeftoversReportsOneItCannotRemove checks that a removal failure is
// reported and leaves the update's success alone. The lister ignores
// directories, so the recorded path is driven directly; a non-empty directory
// refuses removal under any account, root included.
func TestRemoveLeftoversReportsOneItCannotRemove(t *testing.T) {
	unremovable := filepath.Join(t.TempDir(), rollbackLinkPrefix+"dir")
	if err := os.Mkdir(unremovable, 0o700); err != nil {
		t.Fatalf("creating %s: %v", unremovable, err)
	}
	if err := os.WriteFile(filepath.Join(unremovable, "child"), []byte("x"), 0o600); err != nil {
		t.Fatalf("writing the child: %v", err)
	}
	var stderr bytes.Buffer
	r := &run{stderr: &stderr, leftovers: []string{unremovable}}

	r.removeLeftovers()

	want := fmt.Sprintf("peers update: %s was left from an earlier peers update that did not finish; it could not be removed: ", unremovable)
	if got := stderr.String(); !strings.Contains(got, want) {
		t.Errorf("stderr = %q, want it to contain %q", got, want)
	}
	if strings.Contains(stderr.String(), "; removed") {
		t.Errorf("stderr = %q, want no removed line for a failed removal", stderr.String())
	}
	if _, err := os.Stat(unremovable); err != nil {
		t.Errorf("the entry was removed: %v", err)
	}
}

// TestCheckTargetDirWritableToleratesAVanishedProbe checks that a write probe a
// concurrent update's sweep removes between the check and its own removal does
// not fail the check.
func TestCheckTargetDirWritableToleratesAVanishedProbe(t *testing.T) {
	original := removeWriteProbe
	t.Cleanup(func() { removeWriteProbe = original })
	calls := 0
	removeWriteProbe = func(path string) error {
		calls++
		if err := os.Remove(path); err != nil {
			t.Fatalf("simulating the concurrent sweep of %s: %v", path, err)
		}
		return removeIfPresent(path)
	}

	if err := checkTargetDirWritable(t.TempDir()); err != nil {
		t.Errorf("checkTargetDirWritable() = %v, want nil", err)
	}
	if calls != 1 {
		t.Errorf("the probe removal seam was called %d times, want 1", calls)
	}
}

// TestCheckTargetDirWritableRemovesItsProbe checks that the check removes the
// probe it wrote through the production removal, leaving no probe file behind.
func TestCheckTargetDirWritableRemovesItsProbe(t *testing.T) {
	dir := t.TempDir()

	if err := checkTargetDirWritable(dir); err != nil {
		t.Fatalf("checkTargetDirWritable() = %v, want nil", err)
	}
	assertNoStagedFile(t, dir)
}

func TestRunUpToDateReportsAnOlderRunningVersion(t *testing.T) {
	h := newRunHarness(t, runOldVersion, "")
	h.svc.version = "0.0.9"

	outcome, err := h.run()
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	want := "peers 0.1.0 is up to date\n" +
		"The user-level Broker service runs peers 0.0.9; restart it with peers-broker restart.\n"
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
		"echo \"$(ps -o pgid= -p $$ | tr -d ' ') $$\" > {dir}/step-pgid"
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
		"The user-level relay service runs peers 0.0.8; restart it with peers-relay restart.\n"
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

// newRelayService returns a fake relay entry for h that is installed and running
// and whose definition starts the harness's target at version.
func newRelayService(h *runHarness, version string) *fakeService {
	return &fakeService{
		kind:      "relay",
		installed: true,
		binary:    h.target,
		binaryOK:  true,
		running:   true,
		pid:       200,
		version:   version,
	}
}

// TestRunRestartsTheRelayAfterTheBroker checks that a running relay restarts
// after the Broker, with no wait between the restarts, and that both report the
// new version from their main processes.
func TestRunRestartsTheRelayAfterTheBroker(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	relay := newRelayService(h, runOldVersion)
	h.extra = []*fakeService{relay}

	var order []string
	h.svc.restartFn = func() error {
		order = append(order, "Broker")
		h.svc.pid, h.svc.version, h.svc.running = 300, runNewVersion, true
		return nil
	}
	relay.restartFn = func() error {
		order = append(order, "relay")
		relay.pid, relay.version, relay.running = 400, runNewVersion, true
		return nil
	}

	if _, err := h.run(); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if got := strings.Join(order, ","); got != "Broker,relay" {
		t.Errorf("restart order = %q, want Broker then relay", got)
	}
	want := "peers 0.1.0 is installed at the user level; 0.2.0 is available.\n" +
		"Release: " + h.server.URL + "/releases/v0.2.0\n" +
		"Installed peers 0.2.0 at " + h.target + ".\n" +
		"Restarted the user-level Broker service; it runs peers 0.2.0.\n" +
		"Restarted the user-level relay service; it runs peers 0.2.0.\n" +
		"Sessions that are already open keep the old MCP server until they are reopened; this Broker's connections recover automatically.\n"
	if got := h.stdout.String(); got != want {
		t.Errorf("stdout = %q, want %q", got, want)
	}
	h.assertReplacedTarget()
	h.assertNoLeftovers()
}

// TestRunSystemLevelRestartsTheRelay checks the system-level relay line.
func TestRunSystemLevelRestartsTheRelay(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.level = service.LevelSystem
	relay := newRelayService(h, runOldVersion)
	h.extra = []*fakeService{relay}
	h.svc.after = []fakeRestart{{pid: 300, version: runNewVersion, running: true}}
	relay.after = []fakeRestart{{pid: 400, version: runNewVersion, running: true}}

	if _, err := h.run(); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	for _, want := range []string{
		"Restarted the system-level Broker service; it runs peers 0.2.0.\n",
		"Restarted the system-level relay service; it runs peers 0.2.0.\n",
	} {
		if !strings.Contains(h.stdout.String(), want) {
			t.Errorf("stdout = %q, want it to contain %q", h.stdout.String(), want)
		}
	}
}

// TestRunUpToDateSystemLevelNamesTheRelayWithSudo checks that the up-to-date
// relay restart line carries sudo for a system-level relay.
func TestRunUpToDateSystemLevelNamesTheRelayWithSudo(t *testing.T) {
	h := newRunHarness(t, runOldVersion, "")
	h.level = service.LevelSystem
	relay := newRelayService(h, "0.0.8")
	h.extra = []*fakeService{relay}

	if _, err := h.run(); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	want := "peers 0.1.0 is up to date\n" +
		"The system-level relay service runs peers 0.0.8; restart it with sudo peers-relay restart.\n"
	if got := h.stdout.String(); got != want {
		t.Errorf("stdout = %q, want %q", got, want)
	}
}

// TestRunRelayAnotherVersionFailsAtOnce checks that a relay that reports
// another version right after its restart fails the update, and that the
// rollback restarts both services.
func TestRunRelayAnotherVersionFailsAtOnce(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	relay := newRelayService(h, runOldVersion)
	h.extra = []*fakeService{relay}
	h.svc.after = []fakeRestart{
		{pid: 300, version: runNewVersion, running: true},
		{pid: 300, version: runOldVersion, running: true},
	}
	relay.after = []fakeRestart{
		{pid: 400, version: "9.9.9", running: true},
		{pid: 500, version: runOldVersion, running: true},
	}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	lines := strings.Split(err.Error(), "\n")
	if lines[0] != "the user-level relay service started peers 9.9.9, not peers 0.2.0" {
		t.Errorf("first line = %q", lines[0])
	}
	wantRollback := "Rolled back to peers 0.1.0: the binary and the service definitions were restored; the user-level Broker service and the user-level relay service run peers 0.1.0 again."
	if lines[len(lines)-1] != wantRollback {
		t.Errorf("last line = %q, want %q", lines[len(lines)-1], wantRollback)
	}
	if h.svc.restarted != 2 {
		t.Errorf("the Broker was restarted %d times, want 2", h.svc.restarted)
	}
	if relay.restarted != 2 {
		t.Errorf("the relay was restarted %d times, want 2", relay.restarted)
	}
	h.assertOriginalTarget()
}

// TestRunRelayExitAfterRestartFails checks that a relay which exits after its
// restart fails the update.
func TestRunRelayExitAfterRestartFails(t *testing.T) {
	fastTick(t)
	h := newRunHarness(t, runNewVersion, "")
	relay := newRelayService(h, runOldVersion)
	h.extra = []*fakeService{relay}
	h.svc.after = []fakeRestart{
		{pid: 300, version: runNewVersion, running: true},
		{pid: 300, version: runOldVersion, running: true},
	}
	relayRestarts, newPolls := 0, 0
	relay.restartFn = func() error { relayRestarts++; return nil }
	relay.mainPIDFn = func() (int, bool) {
		switch relayRestarts {
		case 0:
			return 200, true
		case 1:
			newPolls++
			if newPolls == 1 {
				return 400, true
			}
			return 400, false
		default:
			return 500, true
		}
	}
	relay.probeFn = func(context.Context) (Report, error) {
		switch relayRestarts {
		case 0:
			return Report{PID: 200, Version: runOldVersion}, nil
		case 1:
			return Report{}, errors.New("not ready")
		default:
			return Report{PID: 500, Version: runOldVersion}, nil
		}
	}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	lines := strings.Split(err.Error(), "\n")
	if lines[0] != "the user-level relay service is not running after its restart" {
		t.Errorf("first line = %q", lines[0])
	}
	if !strings.Contains(err.Error(), "Rolled back to peers 0.1.0") {
		t.Errorf("error = %q, want the rollback line", err)
	}
	h.assertOriginalTarget()
}

// TestRunRelayWaitRequiresItsMainProcess checks that the wait accepts only the
// restarted relay's main process and names the relay when the deadline passes.
func TestRunRelayWaitRequiresItsMainProcess(t *testing.T) {
	fastTick(t)
	h := newRunHarness(t, runNewVersion, "")
	h.wait = 50 * time.Millisecond
	relay := newRelayService(h, runOldVersion)
	h.extra = []*fakeService{relay}
	h.svc.after = []fakeRestart{
		{pid: 300, version: runNewVersion, running: true},
		{pid: 300, version: runOldVersion, running: true},
	}
	relayRestarts := 0
	relay.restartFn = func() error { relayRestarts++; return nil }
	relay.mainPIDFn = func() (int, bool) {
		if relayRestarts == 0 {
			return 200, true
		}
		if relayRestarts == 1 {
			return 400, true
		}
		return 500, true
	}
	relay.probeFn = func(context.Context) (Report, error) {
		switch relayRestarts {
		case 0:
			return Report{PID: 200, Version: runOldVersion}, nil
		case 1:
			return Report{PID: 999, Version: runNewVersion}, nil
		default:
			return Report{PID: 500, Version: runOldVersion}, nil
		}
	}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want the wait to reject the other process's report")
	}
	lines := strings.Split(err.Error(), "\n")
	if lines[0] != "the user-level relay service did not report peers 0.2.0 within 1 second" {
		t.Errorf("first line = %q", lines[0])
	}
	if !strings.Contains(err.Error(), "Rolled back to peers 0.1.0") {
		t.Errorf("error = %q, want the rollback line", err)
	}
	h.assertOriginalTarget()
}

// TestRunBrokerRestartFailureLeavesTheRelayUntouched checks that a failure
// before the relay's restart was issued does not restart the relay.
func TestRunBrokerRestartFailureLeavesTheRelayUntouched(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	relay := newRelayService(h, runOldVersion)
	h.extra = []*fakeService{relay}
	h.svc.restartErrs = []error{errors.New("systemctl restart peers.service failed")}
	h.svc.after = []fakeRestart{{pid: 300, version: runOldVersion, running: true}}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	if !strings.HasPrefix(err.Error(), "restarting the user-level Broker service failed:") {
		t.Errorf("error = %q, want the Broker's restart failure first", err)
	}
	if relay.restarted != 0 {
		t.Errorf("the relay was restarted %d times, want 0", relay.restarted)
	}
}

// TestRunRelayRollbackFailureListsItNotRunning checks that a failed rollback
// reports the relay among the services that are not running and repeats no
// step.
func TestRunRelayRollbackFailureListsItNotRunning(t *testing.T) {
	fastTick(t)
	h := newRunHarness(t, runNewVersion, "")
	h.wait = 50 * time.Millisecond
	relay := newRelayService(h, runOldVersion)
	h.extra = []*fakeService{relay}
	h.svc.after = []fakeRestart{
		{pid: 300, version: runNewVersion, running: true},
		{pid: 300, version: runOldVersion, running: true},
	}
	relayRestarts := 0
	relay.restartFn = func() error { relayRestarts++; return nil }
	relay.mainPIDFn = func() (int, bool) {
		switch relayRestarts {
		case 0:
			return 200, true
		case 1:
			return 400, true
		default:
			return 0, false
		}
	}
	relay.probeFn = func(context.Context) (Report, error) {
		switch relayRestarts {
		case 0:
			return Report{PID: 200, Version: runOldVersion}, nil
		case 1:
			return Report{PID: 400, Version: "9.9.9"}, nil
		default:
			return Report{}, errors.New("not running")
		}
	}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	if !strings.Contains(err.Error(), "Not running: the user-level relay service.") {
		t.Errorf("error = %q, want the relay in the not-running line", err)
	}
	if relayRestarts != 2 {
		t.Errorf("the relay was restarted %d times, want 2 (the update's and the rollback's)", relayRestarts)
	}
	h.assertOriginalTarget()
}

// TestRunStoppedRelayIsNotRestarted checks that a stopped relay stays stopped
// and gets its line.
func TestRunStoppedRelayIsNotRestarted(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	relay := newRelayService(h, "")
	relay.running, relay.pid = false, 0
	h.extra = []*fakeService{relay}
	h.svc.after = []fakeRestart{{pid: 300, version: runNewVersion, running: true}}

	if _, err := h.run(); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if relay.restarted != 0 {
		t.Errorf("the stopped relay was restarted %d times, want 0", relay.restarted)
	}
	want := "The user-level relay service is not running and was not started; it runs peers 0.2.0 when next started.\n"
	if !strings.Contains(h.stdout.String(), want) {
		t.Errorf("stdout = %q, want it to contain %q", h.stdout.String(), want)
	}
}

// TestRunRelayRunningWithStoppedBrokerRestartsItAlone checks that a running
// relay restarts alone, with no session line, when the Broker is stopped.
func TestRunRelayRunningWithStoppedBrokerRestartsItAlone(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.svc.running, h.svc.pid = false, 0
	relay := newRelayService(h, runOldVersion)
	h.extra = []*fakeService{relay}
	relay.after = []fakeRestart{{pid: 400, version: runNewVersion, running: true}}

	if _, err := h.run(); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if h.svc.restarted != 0 {
		t.Errorf("the stopped Broker was restarted %d times, want 0", h.svc.restarted)
	}
	if relay.restarted != 1 {
		t.Errorf("the relay was restarted %d times, want 1", relay.restarted)
	}
	out := h.stdout.String()
	if !strings.Contains(out, "Restarted the user-level relay service; it runs peers 0.2.0.\n") {
		t.Errorf("stdout = %q, want the relay restart line", out)
	}
	if strings.Contains(out, "Restarted the user-level Broker service") {
		t.Errorf("stdout = %q, want no Broker restart line", out)
	}
	if strings.Contains(out, "Sessions that are already open") {
		t.Errorf("stdout = %q, want no session line", out)
	}
}

// TestRunRefusesRelayDefinitionStartingAnotherBinary checks that a relay
// definition naming another binary is refused before any request.
func TestRunRefusesRelayDefinitionStartingAnotherBinary(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	relay := newRelayService(h, runOldVersion)
	relay.binary = "/opt/old/peers"
	h.extra = []*fakeService{relay}

	_, err := h.run()
	want := fmt.Sprintf("the user-level relay service starts /opt/old/peers, not %s; run /opt/old/peers update", h.target)
	if err == nil || err.Error() != want {
		t.Fatalf("Run() error = %v, want %q", err, want)
	}
	if got := h.server.requests.Load(); got != 0 {
		t.Errorf("release server received %d requests, want 0", got)
	}
}

// TestRunStagingFailureTouchesNoRelayOperation checks that a staging failure
// restarts no relay.
func TestRunStagingFailureTouchesNoRelayOperation(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	relay := newRelayService(h, runOldVersion)
	h.extra = []*fakeService{relay}
	h.server = newRunServer(t, runNewVersion, releaseArchive(t, runNewVersion),
		checksumsFor([]byte("another archive"), testArchiveName(runNewVersion)))

	_, err := h.run()
	if err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("Run() error = %v, want a checksum failure", err)
	}
	if relay.restarted != 0 {
		t.Errorf("the relay was restarted %d times, want 0", relay.restarted)
	}
	h.assertOriginalTarget()
}

// fastTick shortens the version poll for tests that need more than one poll.
func fastTick(t *testing.T) {
	t.Helper()
	previous := updateWaitTick
	updateWaitTick = 5 * time.Millisecond
	t.Cleanup(func() { updateWaitTick = previous })
}

// TestPostUpdateStepUsesClientProgramName checks that the step runs the target
// binary as argv[0] peers, whatever the target file is called.
func TestPostUpdateStepUsesClientProgramName(t *testing.T) {
	for _, name := range []string{"peers", ".peers-update-x"} {
		t.Run(name, func(t *testing.T) {
			var gotPath, gotArgv0 string
			previous := postUpdateCommand
			t.Cleanup(func() { postUpdateCommand = previous })
			postUpdateCommand = func(ctx context.Context, client, prog string, args ...string) *exec.Cmd {
				built := progname.Command(ctx, client, prog, args...)
				gotPath, gotArgv0 = built.Path, built.Args[0]
				return exec.CommandContext(ctx, "/bin/sh", "-c", "exit 0")
			}

			r := &run{o: RunOptions{Target: filepath.Join(t.TempDir(), name)}}
			if err := r.postUpdateStep(); err != nil {
				t.Fatalf("postUpdateStep: %v", err)
			}
			if gotArgv0 != progname.Client {
				t.Errorf("argv[0] = %q, want %q", gotArgv0, progname.Client)
			}
			if gotPath != r.o.Target {
				t.Errorf("path = %q, want %q", gotPath, r.o.Target)
			}
		})
	}
}

func TestRunPostUpdateStepFailureRollsBack(t *testing.T) {
	h := newRunHarness(t, runNewVersion, `echo "the definition could not be written" >&2; exit 1`)
	link := filepath.Join(h.dir, progname.Broker)
	if err := os.Symlink(filepath.Base(h.target), link); err != nil {
		t.Fatalf("planting the program-name link: %v", err)
	}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	lines := strings.Split(err.Error(), "\n")
	want := []string{
		"the post-update step failed: exit status 1 (stderr: the definition could not be written)",
		"Rolled back to peers 0.1.0: the binary and the service definitions were restored.",
	}
	if len(lines) != len(want) {
		t.Fatalf("error = %q, want %d lines", err, len(want))
	}
	for i := range want {
		if lines[i] != want[i] {
			t.Errorf("line %d = %q, want %q", i+1, lines[i], want[i])
		}
	}
	if h.saved.calls != 1 {
		t.Errorf("Restore called %d times, want 1", h.saved.calls)
	}
	if h.svc.restarted != 0 {
		t.Errorf("the service was restarted %d times, want 0", h.svc.restarted)
	}
	h.assertOriginalTarget()
	h.assertNoLeftovers()
	if got, err := os.Readlink(link); err != nil || got != filepath.Base(h.target) {
		t.Errorf("the planted link after rollback = (%q, %v), want target %q", got, err, filepath.Base(h.target))
	}
	if strings.Contains(h.stdout.String(), "Installed peers") {
		t.Errorf("stdout = %q, want no success line", h.stdout.String())
	}
}

func TestRunPostUpdateStepTimeoutRollsBack(t *testing.T) {
	previous := postUpdateTimeout
	postUpdateTimeout = 50 * time.Millisecond
	t.Cleanup(func() { postUpdateTimeout = previous })

	// The shell starts sleep without exec, so sleep is a descendant that keeps
	// the step's pipes open; the deadline must still end the wait promptly.
	h := newRunHarness(t, runNewVersion, "sleep 5")

	started := time.Now()
	_, err := h.run()
	elapsed := time.Since(started)
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	if elapsed > time.Second {
		t.Errorf("Run() returned after %s, want within 1 second", elapsed)
	}
	lines := strings.Split(err.Error(), "\n")
	want := "the post-update step did not finish within 30 seconds"
	if lines[0] != want {
		t.Errorf("first line = %q, want %q", lines[0], want)
	}
	if len(lines) != 2 || lines[1] != "Rolled back to peers 0.1.0: the binary and the service definitions were restored." {
		t.Errorf("error = %q, want the rollback line second", err)
	}
	h.assertOriginalTarget()
}

// TestOwnProcessGroupWaitsForASlowDescendant checks that a command whose main
// process exits normally is not reported as a wait-delay failure while a
// descendant finishes writing to the output pipes. Under load those pipes can
// take longer than a very short WaitDelay to close, and ErrWaitDelay would make
// a successful post-update step look like a failed one.
func TestOwnProcessGroupWaitsForASlowDescendant(t *testing.T) {
	cmd := exec.CommandContext(context.Background(), "/bin/sh", "-c", "(sleep 0.3) & exit 0")
	cmd.Stdout = io.Discard
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	ownProcessGroup(cmd)

	start := time.Now()
	err := cmd.Run()
	if err != nil {
		t.Fatalf("Run() = %v, want nil after the descendant closed the pipes", err)
	}
	if elapsed := time.Since(start); elapsed < 250*time.Millisecond {
		t.Fatalf("Run() returned after %v, want it to wait for the descendant", elapsed)
	}
}

// TestRunPostUpdateStepPanicRollsBack checks that exit status 2 carrying a Go
// runtime panic is a failed step, not an absent one.
func TestRunPostUpdateStepPanicRollsBack(t *testing.T) {
	h := newRunHarness(t, runNewVersion,
		`echo "panic: unexpected call" >&2; echo "goroutine 1 [running]:" >&2; exit 2`)

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	lines := strings.Split(err.Error(), "\n")
	want := "the post-update step failed: exit status 2 (stderr: panic: unexpected call goroutine 1 [running]:)"
	if lines[0] != want {
		t.Errorf("first line = %q, want %q", lines[0], want)
	}
	if len(lines) != 2 || lines[1] != "Rolled back to peers 0.1.0: the binary and the service definitions were restored." {
		t.Errorf("error = %q, want the rollback line second", err)
	}
	if h.saved.calls != 1 {
		t.Errorf("Restore called %d times, want 1", h.saved.calls)
	}
	h.assertOriginalTarget()
	if strings.Contains(h.stdout.String(), "Installed peers") {
		t.Errorf("stdout = %q, want no success line", h.stdout.String())
	}
}

func TestRunPostUpdateStepExitTwoCountsAsNoStep(t *testing.T) {
	h := newRunHarness(t, runNewVersion, `echo "usage: peers internal post-update" >&2; exit 2`)
	h.svc.after = []fakeRestart{{pid: 200, version: runNewVersion, running: true}}

	_, err := h.run()
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if h.svc.restarted != 1 {
		t.Errorf("the service was restarted %d times, want 1", h.svc.restarted)
	}
	h.assertReplacedTarget()
}

func TestRunLoadedCheckFailureRollsBack(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.loadedErr = errors.New("NeedDaemonReload=yes")

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	lines := strings.Split(err.Error(), "\n")
	want := "the service manager did not load the rewritten definition: NeedDaemonReload=yes"
	if lines[0] != want {
		t.Errorf("first line = %q, want %q", lines[0], want)
	}
	if h.saved.calls != 1 {
		t.Errorf("Restore called %d times, want 1", h.saved.calls)
	}
	if h.svc.restarted != 0 {
		t.Errorf("the service was restarted %d times, want 0", h.svc.restarted)
	}
	h.assertOriginalTarget()
}

func TestRunRestartFailureRollsBack(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.svc.restartErrs = []error{errors.New("systemctl restart peers.service failed")}
	h.svc.after = []fakeRestart{
		{pid: 200, version: runNewVersion, running: true},
		{pid: 300, version: runOldVersion, running: true},
	}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	lines := strings.Split(err.Error(), "\n")
	if lines[0] != "restarting the user-level Broker service failed: systemctl restart peers.service failed" {
		t.Errorf("first line = %q", lines[0])
	}
	wantLine := "Rolled back to peers 0.1.0: the binary and the service definitions were restored; the user-level Broker service runs peers 0.1.0 again."
	if len(lines) < 2 {
		t.Fatalf("error = %q, want the rollback line second", err)
	}
	if lines[1] != wantLine {
		t.Errorf("second line = %q, want %q", lines[1], wantLine)
	}
	if h.svc.restarted != 2 {
		t.Errorf("the service was restarted %d times, want 2 (the failed restart and the rollback)", h.svc.restarted)
	}
	if h.saved.calls != 1 {
		t.Errorf("Restore called %d times, want 1", h.saved.calls)
	}
	h.assertOriginalTarget()
}

func TestRunAnotherVersionRollsBack(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.svc.after = []fakeRestart{
		{pid: 200, version: "9.9.9", running: true},
		{pid: 300, version: runOldVersion, running: true},
	}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	lines := strings.Split(err.Error(), "\n")
	if lines[0] != "the user-level Broker service started peers 9.9.9, not peers 0.2.0" {
		t.Errorf("first line = %q", lines[0])
	}
	if !strings.HasPrefix(lines[len(lines)-1], "Rolled back to peers 0.1.0: ") {
		t.Errorf("last line = %q, want the rollback line", lines[len(lines)-1])
	}
	h.assertOriginalTarget()
}

func TestRunServiceExitAfterRestartRollsBack(t *testing.T) {
	fastTick(t)
	h := newRunHarness(t, runNewVersion, "")
	restarts := 0
	newPolls := 0
	h.svc.restartFn = func() error {
		restarts++
		return nil
	}
	h.svc.mainPIDFn = func() (int, bool) {
		switch restarts {
		case 0:
			return 100, true
		case 1:
			newPolls++
			if newPolls == 1 {
				return 200, true
			}
			return 200, false
		default:
			return 300, true
		}
	}
	h.svc.probeFn = func(context.Context) (Report, error) {
		switch restarts {
		case 0:
			return Report{PID: 100, Version: runOldVersion}, nil
		case 1:
			return Report{}, errors.New("not ready")
		default:
			return Report{PID: 300, Version: runOldVersion}, nil
		}
	}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	lines := strings.Split(err.Error(), "\n")
	if lines[0] != "the user-level Broker service is not running after its restart" {
		t.Errorf("first line = %q", lines[0])
	}
	if !strings.Contains(err.Error(), "Rolled back to peers 0.1.0") {
		t.Errorf("error = %q, want the rollback line", err)
	}
	h.assertOriginalTarget()
}

func TestRunWaitTimeoutRollsBack(t *testing.T) {
	fastTick(t)
	h := newRunHarness(t, runNewVersion, "")
	h.wait = 50 * time.Millisecond
	restarts := 0
	h.svc.restartFn = func() error {
		restarts++
		return nil
	}
	h.svc.mainPIDFn = func() (int, bool) {
		switch restarts {
		case 0:
			return 100, true
		case 1:
			return 200, true
		default:
			return 300, true
		}
	}
	h.svc.probeFn = func(context.Context) (Report, error) {
		switch restarts {
		case 0:
			return Report{PID: 100, Version: runOldVersion}, nil
		case 1:
			return Report{}, errors.New("not ready")
		default:
			return Report{PID: 300, Version: runOldVersion}, nil
		}
	}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	lines := strings.Split(err.Error(), "\n")
	if lines[0] != "the user-level Broker service did not report peers 0.2.0 within 1 second" {
		t.Errorf("first line = %q", lines[0])
	}
	if !strings.Contains(err.Error(), "Rolled back to peers 0.1.0") {
		t.Errorf("error = %q, want the rollback line", err)
	}
	h.assertOriginalTarget()
}

// TestRunWaitRejectsAReportFromAnotherProcess checks that the wait accepts a
// report only from the restarted service's main process: another process that
// answers the new version does not complete the update.
func TestRunWaitRejectsAReportFromAnotherProcess(t *testing.T) {
	fastTick(t)
	h := newRunHarness(t, runNewVersion, "")
	h.wait = 100 * time.Millisecond
	restarts := 0
	h.svc.restartFn = func() error {
		restarts++
		if restarts == 1 {
			h.svc.pid, h.svc.version, h.svc.running = 200, runNewVersion, true
		} else {
			h.svc.pid, h.svc.version, h.svc.running = 300, runOldVersion, true
		}
		return nil
	}
	h.svc.probeFn = func(context.Context) (Report, error) {
		switch restarts {
		case 0:
			return Report{PID: 100, Version: runOldVersion}, nil
		case 1:
			return Report{PID: 999, Version: runNewVersion}, nil
		default:
			return Report{PID: 300, Version: runOldVersion}, nil
		}
	}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want the wait to reject the other process's report")
	}
	lines := strings.Split(err.Error(), "\n")
	if lines[0] != "the user-level Broker service did not report peers 0.2.0 within 1 second" {
		t.Errorf("first line = %q", lines[0])
	}
	if !strings.Contains(err.Error(), "Rolled back to peers 0.1.0") {
		t.Errorf("error = %q, want the rollback line", err)
	}
	if strings.Contains(h.stdout.String(), "Installed peers") {
		t.Errorf("stdout = %q, want no success line", h.stdout.String())
	}
	h.assertOriginalTarget()
}

func TestRunSignalDuringWaitRollsBack(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	restarts := 0
	h.svc.restartFn = func() error {
		restarts++
		if restarts == 1 {
			h.svc.pid, h.svc.version, h.svc.running = 200, runNewVersion, true
			h.signals <- syscall.SIGINT
			return nil
		}
		h.svc.pid, h.svc.version, h.svc.running = 300, runOldVersion, true
		return nil
	}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	lines := strings.Split(err.Error(), "\n")
	if lines[0] != "interrupted by SIGINT" {
		t.Errorf("first line = %q, want the interrupted line", lines[0])
	}
	if lines[len(lines)-1] != "Rolled back to peers 0.1.0: the binary and the service definitions were restored; the user-level Broker service runs peers 0.1.0 again." {
		t.Errorf("last line = %q, want the rollback line", lines[len(lines)-1])
	}
	if h.saved.calls != 1 {
		t.Errorf("Restore called %d times, want 1", h.saved.calls)
	}
	if strings.Contains(h.stdout.String(), "Installed peers") {
		t.Errorf("stdout = %q, want no success line", h.stdout.String())
	}
	h.assertOriginalTarget()
}

func TestRunSecondSignalDuringRollbackIsIgnored(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	restarts := 0
	h.svc.restartFn = func() error {
		restarts++
		if restarts == 1 {
			h.svc.pid, h.svc.version, h.svc.running = 200, runNewVersion, true
			h.signals <- syscall.SIGINT
			return nil
		}
		h.svc.pid, h.svc.version, h.svc.running = 300, runOldVersion, true
		h.signals <- syscall.SIGTERM
		return nil
	}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	lines := strings.Split(err.Error(), "\n")
	if lines[0] != "interrupted by SIGINT" {
		t.Errorf("first line = %q, want the first signal", lines[0])
	}
	want := "Rolled back to peers 0.1.0: the binary and the service definitions were restored; the user-level Broker service runs peers 0.1.0 again."
	if lines[len(lines)-1] != want {
		t.Errorf("last line = %q, want the rollback line", lines[len(lines)-1])
	}
}

func TestRunSignalBeforeReplacementChangesNothing(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.signals <- syscall.SIGTERM

	_, err := h.run()
	if err == nil || err.Error() != "interrupted by SIGTERM" {
		t.Fatalf("Run() error = %v, want the interrupted line", err)
	}
	if got := h.server.downloads.Load(); got != 0 {
		t.Errorf("the release server served %d downloads, want 0", got)
	}
	if h.saved.calls != 0 {
		t.Errorf("Restore called %d times, want 0", h.saved.calls)
	}
	h.assertOriginalTarget()
	h.assertNoLeftovers()
}

// TestRunSignalAfterLoadedCheckRollsBack checks that a signal that arrives
// after the loaded check still rolls back when no service is running.
func TestRunSignalAfterLoadedCheckRollsBack(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.svc.running = false
	h.svc.pid = 0
	h.loadedHook = func() { h.signals <- syscall.SIGINT }

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	lines := strings.Split(err.Error(), "\n")
	if lines[0] != "interrupted by SIGINT" {
		t.Errorf("first line = %q, want %q", lines[0], "interrupted by SIGINT")
	}
	want := "Rolled back to peers 0.1.0: the binary and the service definitions were restored."
	if len(lines) != 2 || lines[1] != want {
		t.Errorf("error = %q, want the rollback line second", err)
	}
	if strings.Contains(h.stdout.String(), "Installed peers") {
		t.Errorf("stdout = %q, want no success line", h.stdout.String())
	}
	h.assertOriginalTarget()
	h.assertNoLeftovers()
}

// TestRunSignalDuringConfirmLeavesNoResidue checks that a signal received at the
// question stops the update before anything is staged and leaves no file behind.
func TestRunSignalDuringConfirmLeavesNoResidue(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.confirmHook = func() { h.signals <- syscall.SIGINT }

	_, err := h.run()
	if err == nil || err.Error() != "interrupted by SIGINT" {
		t.Fatalf("Run() error = %v, want %q", err, "interrupted by SIGINT")
	}
	if h.saved.calls != 0 {
		t.Errorf("Restore called %d times, want 0", h.saved.calls)
	}
	h.assertOriginalTarget()
	h.assertNoLeftovers()
	if strings.Contains(h.stdout.String(), "Installed peers") {
		t.Errorf("stdout = %q, want no success line", h.stdout.String())
	}
}

// TestRunMultiServiceRollbackRestartsBoth checks that a failure restarting the
// second service rolls back both services and names them together.
func TestRunMultiServiceRollbackRestartsBoth(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.svc.after = []fakeRestart{
		{pid: 200, version: runNewVersion, running: true},
		{pid: 300, version: runOldVersion, running: true},
	}
	relay := &fakeService{
		kind:        "relay",
		installed:   true,
		binary:      h.target,
		binaryOK:    true,
		running:     true,
		pid:         400,
		version:     runOldVersion,
		restartErrs: []error{errors.New("relay restart failed")},
		after: []fakeRestart{
			{pid: 401, version: runNewVersion, running: true},
			{pid: 402, version: runOldVersion, running: true},
		},
	}
	h.extra = []*fakeService{relay}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	lines := strings.Split(err.Error(), "\n")
	if lines[0] != "restarting the user-level relay service failed: relay restart failed" {
		t.Errorf("first line = %q", lines[0])
	}
	want := "Rolled back to peers 0.1.0: the binary and the service definitions were restored; the user-level Broker service and the user-level relay service run peers 0.1.0 again."
	if len(lines) < 2 || lines[1] != want {
		t.Errorf("second line = %q, want %q", lines[1], want)
	}
	if h.svc.restarted != 2 {
		t.Errorf("the Broker service was restarted %d times, want 2", h.svc.restarted)
	}
	if relay.restarted != 2 {
		t.Errorf("the relay service was restarted %d times, want 2", relay.restarted)
	}
	h.assertOriginalTarget()
}

// TestRunRollbackStopsAtTheFailedService checks that when the first service's
// update restart fails, the second is not restarted during the update.
func TestRunRollbackStopsAtTheFailedService(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.svc.restartErrs = []error{errors.New("broker restart failed")}
	h.svc.after = []fakeRestart{
		{pid: 200, version: runNewVersion, running: true},
		{pid: 300, version: runOldVersion, running: true},
	}
	relay := &fakeService{
		kind:      "relay",
		installed: true,
		binary:    h.target,
		binaryOK:  true,
		running:   true,
		pid:       400,
		version:   runOldVersion,
	}
	h.extra = []*fakeService{relay}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	if relay.restarted != 0 {
		t.Errorf("the relay service was restarted %d times, want 0", relay.restarted)
	}
	if h.svc.restarted != 2 {
		t.Errorf("the Broker service was restarted %d times, want 2", h.svc.restarted)
	}
}

func TestRunRollbackFailureReportsState(t *testing.T) {
	h := newRunHarness(t, runNewVersion, `rm -f "{dir}"/.peers-rollback-*; exit 1`)

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	lines := strings.Split(err.Error(), "\n")
	if lines[0] != "the post-update step failed: exit status 1" {
		t.Errorf("first line = %q", lines[0])
	}
	if !strings.HasPrefix(lines[1], "Rollback failed: restoring ") {
		t.Errorf("second line = %q, want the rollback failure", lines[1])
	}
	if !strings.Contains(err.Error(), "The binary at "+h.target+" is peers 0.2.0.") {
		t.Errorf("error = %q, want the actual binary version", err)
	}
	if !strings.Contains(err.Error(), "Every peers service of the user level that was running when the update started is running.") {
		t.Errorf("error = %q, want the actual service state", err)
	}
	if len(lines) != 4 {
		t.Errorf("error has %d lines, want 4:\n%s", len(lines), err)
	}
	if strings.Contains(h.stdout.String(), "Installed peers") {
		t.Errorf("stdout = %q, want no success line", h.stdout.String())
	}
}

func TestRunRollbackFailureReportsNotRunning(t *testing.T) {
	h := newRunHarness(t, runNewVersion, `rm -f "{dir}"/.peers-rollback-*; exit 1`)
	calls := 0
	h.svc.mainPIDFn = func() (int, bool) {
		calls++
		if calls == 1 {
			return 100, true
		}
		return 0, false
	}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	if !strings.Contains(err.Error(), "Not running: the user-level Broker service.") {
		t.Errorf("error = %q, want the not-running line", err)
	}
}

func TestRunRestoreFailureReportsPaths(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "exit 1")
	h.saved.err = &service.RestoreError{
		Paths: []string{"/etc/systemd/system/peers.service"},
		Err:   errors.New("permission denied"),
	}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	if !strings.Contains(err.Error(), "Rollback failed: the service definitions could not be restored: permission denied") {
		t.Errorf("error = %q, want the restore failure", err)
	}
	if !strings.Contains(err.Error(), "The service definition at /etc/systemd/system/peers.service could not be restored.") {
		t.Errorf("error = %q, want the unrestored definition line", err)
	}
}

func TestRunRollbackRestartFailureReportsState(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.svc.after = []fakeRestart{{pid: 200, version: "9.9.9", running: true}}
	h.svc.restartErrs = []error{nil, errors.New("rollback restart failed")}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	if !strings.Contains(err.Error(), "Rollback failed: restarting the user-level Broker service failed: rollback restart failed") {
		t.Errorf("error = %q, want the rollback restart failure", err)
	}
	if !strings.Contains(err.Error(), "The binary at "+h.target+" is peers 0.1.0.") {
		t.Errorf("error = %q, want the restored binary's version", err)
	}
	if h.saved.calls != 1 {
		t.Errorf("Restore called %d times, want 1", h.saved.calls)
	}
	if h.svc.restarted != 2 {
		t.Errorf("the service was restarted %d times, want 2 (no retry of the failed rollback restart)", h.svc.restarted)
	}
}

func TestRunRollbackWaitFailureReportsState(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.svc.after = []fakeRestart{
		{pid: 200, version: "9.9.9", running: true},
		{pid: 300, version: runNewVersion, running: true},
	}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	want := "Rollback failed: the user-level Broker service started peers 0.2.0, not peers 0.1.0"
	if !strings.Contains(err.Error(), want) {
		t.Errorf("error = %q, want %q", err, want)
	}
}

func TestRunRestoreReloadFailureReportsReload(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "exit 1")
	h.saved.err = &service.RestoreError{Reload: errors.New("daemon-reload failed")}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	want := "Rollback failed: the service manager did not reload the restored service definitions: daemon-reload failed"
	if !strings.Contains(err.Error(), want) {
		t.Errorf("error = %q, want %q", err, want)
	}
	if got := strings.Count(err.Error(), "did not reload the restored service definitions"); got != 1 {
		t.Errorf("error = %q, want the reload failure reported once", err)
	}
}

// TestRunSucceedsWhenTheRestartedBrokerSpeaksAnotherProtocolVersion checks that
// when the restarted service's probe reports the new version, Run succeeds
// promptly and prints no rollback line.
func TestRunSucceedsWhenTheRestartedBrokerSpeaksAnotherProtocolVersion(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.wait = 30 * time.Second
	h.svc.after = []fakeRestart{{pid: 200, version: runNewVersion, running: true}}
	h.svc.probeFn = func(context.Context) (Report, error) {
		if !h.svc.running {
			return Report{}, errors.New("the service did not answer")
		}
		return Report{PID: h.svc.pid, Version: runNewVersion}, nil
	}

	start := time.Now()
	outcome, err := h.run()
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if outcome.Degraded {
		t.Error("Outcome.Degraded = true, want false")
	}
	want := "Installed peers " + runNewVersion + " at " + h.target + ".\n"
	if got := h.stdout.String(); !strings.Contains(got, want) {
		t.Errorf("stdout = %q, want it to contain %q", got, want)
	}
	if got := h.stdout.String() + h.stderr.String(); strings.Contains(got, "Rolled back") {
		t.Errorf("output = %q, want no rollback line", got)
	}
	if elapsed >= h.wait/2 {
		t.Errorf("Run took %v, want well under the %v wait bound", elapsed, h.wait)
	}
}

// removedPathLine is the notice Run prints for one finding.
func removedPathLine(account string, kind service.Kind, binary, program string) string {
	return fmt.Sprintf("The user-level %s service of account %s starts %s with a command path the installed release no longer accepts; it fails at its next start until %s runs %s install.\n",
		kind, account, binary, account, program)
}

// TestRunPrintsRemovedPathServicesAfterSuccess checks that the findings follow
// every success line, the session line and the outside-Broker line included, in
// the order the check returned them.
func TestRunPrintsRemovedPathServicesAfterSuccess(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.level = service.LevelSystem
	h.svc.after = []fakeRestart{{pid: 200, version: runNewVersion, running: true}}
	h.svc.probeFn = func(context.Context) (Report, error) {
		if h.svc.restarted == 0 {
			return Report{PID: 999, Version: "0.0.8"}, nil
		}
		return Report{PID: h.svc.pid, Version: h.svc.version}, nil
	}
	h.removedPath = func(context.Context) ([]service.RemovedPathDefinition, []service.RemovedPathProblem) {
		return []service.RemovedPathDefinition{
			{Account: "alice", Kind: service.KindBroker, Binary: "/opt/peers", Program: "peers-broker"},
			{Account: "bob", Kind: service.KindRelay, Binary: "/opt/peers", Program: "peers-relay"},
		}, nil
	}

	if _, err := h.run(); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if h.removedPathCalls != 1 {
		t.Errorf("the removed-path check ran %d times, want 1", h.removedPathCalls)
	}
	session := "Sessions that are already open keep the old MCP server until they are reopened; this Broker's connections recover automatically.\n"
	outside := "A Broker started outside the service manager (pid 999) still runs peers 0.0.8; restart it to run 0.2.0.\n"
	alice := removedPathLine("alice", service.KindBroker, "/opt/peers", "peers-broker")
	bob := removedPathLine("bob", service.KindRelay, "/opt/peers", "peers-relay")
	if got, want := h.stdout.String(), session+outside+alice+bob; !strings.HasSuffix(got, want) {
		t.Errorf("stdout = %q, want it to end with %q", got, want)
	}
}

// TestRunEscapesRemovedPathBinary checks that a definition's first word is
// printed as one line, with a line break, a carriage return and an escape
// character escaped, so another account cannot forge output lines on root's
// terminal.
func TestRunEscapesRemovedPathBinary(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.svc.after = []fakeRestart{{pid: 200, version: runNewVersion, running: true}}
	h.removedPath = func(context.Context) ([]service.RemovedPathDefinition, []service.RemovedPathProblem) {
		return []service.RemovedPathDefinition{
			{Account: "ivan", Kind: service.KindBroker, Binary: "/opt/pe\rs\nx\x1b[31m", Program: "peers-broker"},
		}, nil
	}

	if _, err := h.run(); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	out := h.stdout.String()
	if strings.ContainsRune(out, '\r') || strings.ContainsRune(out, '\x1b') {
		t.Errorf("stdout = %q, want no raw carriage return or escape character", out)
	}
	var notices []string
	for _, line := range strings.Split(out, "\n") {
		if strings.HasPrefix(line, "The user-level Broker service of account ivan") {
			notices = append(notices, line)
		}
	}
	want := removedPathLine("ivan", service.KindBroker, "/opt/pe s x\\x1b[31m", "peers-broker")
	if len(notices) != 1 || notices[0]+"\n" != want {
		t.Errorf("stdout = %q, want one line %q", out, strings.TrimSuffix(want, "\n"))
	}
}

// TestRunPrintsRemovedPathServicesUpToDate checks that an up-to-date run adds
// the findings after the up-to-date line and its restart hints.
func TestRunPrintsRemovedPathServicesUpToDate(t *testing.T) {
	h := newRunHarness(t, runOldVersion, "")
	h.svc.version = "0.0.8"
	h.removedPath = func(context.Context) ([]service.RemovedPathDefinition, []service.RemovedPathProblem) {
		return []service.RemovedPathDefinition{
			{Account: "carol", Kind: service.KindBroker, Binary: "/opt/peers", Program: "peers-broker"},
		}, nil
	}

	if _, err := h.run(); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	hint := "The user-level Broker service runs peers 0.0.8; restart it with peers-broker restart.\n"
	line := removedPathLine("carol", service.KindBroker, "/opt/peers", "peers-broker")
	if got, want := h.stdout.String(), hint+line; !strings.HasSuffix(got, want) {
		t.Errorf("stdout = %q, want it to end with %q", got, want)
	}
}

// TestRunCallsRemovedPathCheckOnlyWhenItSucceeds checks that Run calls the
// check only after a success, never after a cancel, a refusal, a failed lookup,
// a staging failure or a rollback, and never with a nil check.
func TestRunCallsRemovedPathCheckOnlyWhenItSucceeds(t *testing.T) {
	afterRestart := func(h *runHarness) {
		h.svc.after = []fakeRestart{{pid: 200, version: runNewVersion, running: true}}
	}
	tests := []struct {
		name        string
		step        string
		lookupFails bool
		nilCheck    bool
		wantCalls   int
		setup       func(h *runHarness)
	}{
		{name: "success", wantCalls: 1, setup: afterRestart},
		{name: "cancel", setup: func(h *runHarness) { h.confirmAnswer = false }},
		{name: "refusal", setup: func(h *runHarness) { h.version = "dev" }},
		{name: "failed lookup", lookupFails: true},
		{name: "staging failure", setup: func(h *runHarness) {
			h.server = newRunServer(h.t, runNewVersion, releaseArchive(h.t, runNewVersion),
				checksumsFor([]byte("another archive"), testArchiveName(runNewVersion)))
		}},
		{name: "rollback", step: "exit 1"},
		{name: "nil check", nilCheck: true, setup: afterRestart},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := newRunHarness(t, runNewVersion, tc.step)
			if !tc.nilCheck {
				h.removedPath = func(context.Context) ([]service.RemovedPathDefinition, []service.RemovedPathProblem) {
					return nil, nil
				}
			}
			if tc.setup != nil {
				tc.setup(h)
			}
			if tc.lookupFails {
				o := h.options()
				o.API = failingLookupURL(t)
				_, _ = Run(context.Background(), o)
			} else {
				_, _ = h.run()
			}
			if h.removedPathCalls != tc.wantCalls {
				t.Errorf("the removed-path check ran %d times, want %d", h.removedPathCalls, tc.wantCalls)
			}
			if tc.nilCheck {
				if got := h.stderr.String(); got != "" {
					t.Errorf("stderr = %q, want empty", got)
				}
				if got := h.stdout.String(); strings.Contains(got, "a command path the installed release no longer accepts") {
					t.Errorf("stdout = %q, want no notice", got)
				}
			}
		})
	}
}

// failingLookupURL returns an API base URL whose latest-release lookup fails.
func failingLookupURL(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

// TestRunPrintsRemovedPathProblemsOnStderr checks that the problems go to
// standard error and leave standard output carrying only the success lines.
func TestRunPrintsRemovedPathProblemsOnStderr(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.svc.after = []fakeRestart{{pid: 200, version: runNewVersion, running: true}}
	h.removedPath = func(context.Context) ([]service.RemovedPathDefinition, []service.RemovedPathProblem) {
		return nil, []service.RemovedPathProblem{
			{Reason: "getent failed"},
			{Account: "dave", Path: "/home/dave/.config/systemd/user/peers.service", Reason: "permission denied"},
		}
	}

	if _, err := h.run(); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	wantStderr := "peers update: cannot list the accounts to check their user-level services: getent failed\n" +
		"peers update: cannot check /home/dave/.config/systemd/user/peers.service of account dave: permission denied\n"
	if got := h.stderr.String(); got != wantStderr {
		t.Errorf("stderr = %q, want %q", got, wantStderr)
	}
	if got := h.stdout.String(); strings.Contains(got, "peers update:") {
		t.Errorf("stdout = %q, want no notes there", got)
	}
}

// TestRunStopsWaitingForRemovedPathCheckAtItsBound checks that a check that
// outlives the bound and its grace is abandoned and its note printed, leaving
// the run's outcome and error unchanged.
func TestRunStopsWaitingForRemovedPathCheckAtItsBound(t *testing.T) {
	oldTimeout := removedPathTimeout
	oldGrace := removedPathGrace
	removedPathTimeout = 25 * time.Millisecond
	removedPathGrace = 50 * time.Millisecond
	t.Cleanup(func() {
		removedPathTimeout = oldTimeout
		removedPathGrace = oldGrace
	})

	h := newRunHarness(t, runNewVersion, "")
	h.svc.after = []fakeRestart{{pid: 200, version: runNewVersion, running: true}}
	unblock := make(chan struct{})
	h.removedPath = func(context.Context) ([]service.RemovedPathDefinition, []service.RemovedPathProblem) {
		<-unblock
		return []service.RemovedPathDefinition{{Account: "erin"}}, nil
	}

	start := time.Now()
	_, err := h.run()
	elapsed := time.Since(start)
	close(unblock)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if elapsed > 2*time.Second {
		t.Errorf("Run took %v, want it to stop at the bound", elapsed)
	}
	wantNote := "peers update: the check of other accounts' user-level services did not finish within 10 seconds\n"
	if got := h.stderr.String(); got != wantNote {
		t.Errorf("stderr = %q, want %q", got, wantNote)
	}
	if got := h.stdout.String(); strings.Contains(got, "account erin") {
		t.Errorf("stdout = %q, want no finding from the abandoned check", got)
	}
}

// TestRunPrintsRemovedPathServicesFoundAtTheBound checks that the findings and
// problems the check returns after the deadline still print, followed by the
// bound note.
func TestRunPrintsRemovedPathServicesFoundAtTheBound(t *testing.T) {
	oldTimeout := removedPathTimeout
	oldGrace := removedPathGrace
	removedPathTimeout = 25 * time.Millisecond
	removedPathGrace = 2 * time.Second
	t.Cleanup(func() {
		removedPathTimeout = oldTimeout
		removedPathGrace = oldGrace
	})

	h := newRunHarness(t, runNewVersion, "")
	h.svc.after = []fakeRestart{{pid: 200, version: runNewVersion, running: true}}
	h.removedPath = func(ctx context.Context) ([]service.RemovedPathDefinition, []service.RemovedPathProblem) {
		<-ctx.Done()
		return []service.RemovedPathDefinition{
			{Account: "gina", Kind: service.KindBroker, Binary: "/opt/peers", Program: "peers-broker"},
		}, []service.RemovedPathProblem{
			{Account: "henry", Path: "/home/henry/.config/systemd/user/peers.service", Reason: "permission denied"},
		}
	}

	if _, err := h.run(); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if got := h.stdout.String(); !strings.Contains(got, removedPathLine("gina", service.KindBroker, "/opt/peers", "peers-broker")) {
		t.Errorf("stdout = %q, want the finding the check returned at the bound", got)
	}
	wantStderr := "peers update: cannot check /home/henry/.config/systemd/user/peers.service of account henry: permission denied\n" +
		"peers update: the check of other accounts' user-level services did not finish within 10 seconds\n"
	if got := h.stderr.String(); got != wantStderr {
		t.Errorf("stderr = %q, want %q", got, wantStderr)
	}
}

// TestRunDegradedOutcomeWithRemovedPathServices checks that the notice leaves a
// degraded outcome degraded.
func TestRunDegradedOutcomeWithRemovedPathServices(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.svc.degraded = true
	h.svc.after = []fakeRestart{{pid: 200, version: runNewVersion, running: true}}
	h.removedPath = func(context.Context) ([]service.RemovedPathDefinition, []service.RemovedPathProblem) {
		return []service.RemovedPathDefinition{
			{Account: "frank", Kind: service.KindBroker, Binary: "/opt/peers", Program: "peers-broker"},
		}, nil
	}

	outcome, err := h.run()
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if !outcome.Degraded {
		t.Error("Outcome.Degraded = false, want true")
	}
	if got := h.stdout.String(); !strings.Contains(got, removedPathLine("frank", service.KindBroker, "/opt/peers", "peers-broker")) {
		t.Errorf("stdout = %q, want the notice", got)
	}
}
