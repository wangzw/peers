//go:build conformance

package conformance

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/test/conformance/lineproto"
)

// language is the suite's extension point: its name as CONFORMANCE_LANGUAGES
// spells it, a build step run once per run that yields a program directory on
// the host, the driver's command and arguments relative to that directory, and
// the search path entries the driver may have, relative to it.
type language struct {
	name          string
	driverCommand string
	driverArgs    []string
	pathEntries   []string
	build         func(testing.TB, buildRequest) (string, error)

	once sync.Once
	dir  string
	err  error
}

// buildRequest is what a language's build step needs: the run's mode and the
// target platform.
type buildRequest struct {
	mode   string
	goos   string
	goarch string
}

// programPlaceholder is replaced by the program directory in a driver's
// arguments and search path entries.
const programPlaceholder = "{program}"

// programDir returns the language's program directory, building it once per
// run. A failure is returned with the build's output and fails every scenario
// of that language while the others run.
func (l *language) programDir(tb testing.TB, mode string) (string, error) {
	l.once.Do(func() {
		l.dir, l.err = l.build(tb, buildRequest{mode: mode, goos: targetGOOS(mode), goarch: runtime.GOARCH})
	})
	return l.dir, l.err
}

func targetGOOS(mode string) string {
	if mode == modeContainer {
		return "linux"
	}
	return runtime.GOOS
}

// registeredLanguages lists the languages the suite knows.
var registeredLanguages = []*language{
	{
		name:          "go",
		driverCommand: "go-driver",
		build:         buildGoDriver,
	},
	pythonLanguage,
}

// buildGoDriver builds the Go driver without peers_testenv for the target
// platform and checks that it carries no test hook.
func buildGoDriver(_ testing.TB, b buildRequest) (string, error) {
	root, err := moduleRoot()
	if err != nil {
		return "", err
	}
	dir, err := newRunDir("conformance-go-")
	if err != nil {
		return "", err
	}
	out := filepath.Join(dir, "go-driver")
	if err := goBuild(root, "./test/conformance/drivers/go", out, b.goos, b.goarch); err != nil {
		return "", err
	}
	data, err := os.ReadFile(out)
	if err != nil {
		return "", fmt.Errorf("reading %s: %w", out, err)
	}
	if err := checkReleaseBinary("the Go driver", data); err != nil {
		return "", err
	}
	return dir, nil
}

// checkReleaseBinary reports whether the bytes of a released binary hold the
// test hook marker, which a release build must not contain.
func checkReleaseBinary(name string, data []byte) error {
	if bytes.Contains(data, []byte("PEERS_TEST_")) {
		return fmt.Errorf("%s contains PEERS_TEST_, so it is not a release build", name)
	}
	return nil
}

var (
	releasePeers binaryBuild
	testenvPeers binaryBuild
)

// binaryBuild builds one binary once per run.
type binaryBuild struct {
	once sync.Once
	path string
	err  error
}

// peersPath returns the peers binary a Broker of the run's mode runs. The
// container mode runs the release build, and the host mode and the
// version-mismatch scenario run a peers_testenv build.
func peersPath(mode string, testenv bool) (string, error) {
	b := &releasePeers
	if testenv {
		b = &testenvPeers
	}
	b.once.Do(func() {
		b.path, b.err = buildPeers(mode, testenv)
	})
	return b.path, b.err
}

func buildPeers(mode string, testenv bool) (string, error) {
	root, err := moduleRoot()
	if err != nil {
		return "", err
	}
	dir, err := newRunDir("conformance-peers-")
	if err != nil {
		return "", err
	}
	out := filepath.Join(dir, "peers")
	var tags []string
	if testenv {
		tags = []string{"peers_testenv"}
	}
	if err := goBuild(root, "./cmd/peers", out, targetGOOS(mode), runtime.GOARCH, tags...); err != nil {
		return "", err
	}
	if !testenv {
		data, err := os.ReadFile(out)
		if err != nil {
			return "", fmt.Errorf("reading %s: %w", out, err)
		}
		if err := checkReleaseBinary("peers", data); err != nil {
			return "", err
		}
	}
	return out, nil
}

// goBuild builds one package for goos/goarch with CGO disabled and a trimmed
// path, the form every suite artifact and the Broker take.
func goBuild(root, pkg, out, goos, goarch string, tags ...string) error {
	args := []string{"build", "-trimpath", "-o", out}
	if len(tags) > 0 {
		args = append(args, "-tags", strings.Join(tags, ","))
	}
	args = append(args, pkg)
	cmd := exec.Command("go", args...)
	cmd.Dir = root
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0", "GOOS="+goos, "GOARCH="+goarch)
	if data, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("go build %s for %s/%s: %w\n%s", pkg, goos, goarch, err, data)
	}
	return nil
}

var (
	moduleRootOnce sync.Once
	moduleRootPath string
	moduleRootErr  error
)

func moduleRoot() (string, error) {
	moduleRootOnce.Do(func() {
		out, err := exec.Command("go", "env", "GOMOD").Output()
		if err != nil {
			moduleRootErr = fmt.Errorf("go env GOMOD: %w", err)
			return
		}
		gomod := strings.TrimSpace(string(out))
		if gomod == "" || gomod == os.DevNull {
			moduleRootErr = errors.New("the suite runs outside a Go module")
			return
		}
		moduleRootPath = filepath.Dir(gomod)
	})
	return moduleRootPath, moduleRootErr
}

// runDirs holds every temporary directory this run created, removed when the
// test binary ends.
var runDirs struct {
	mu   sync.Mutex
	dirs []string
}

func newRunDir(prefix string) (string, error) {
	dir, err := os.MkdirTemp("", prefix)
	if err != nil {
		return "", fmt.Errorf("creating a temporary directory: %w", err)
	}
	runDirs.mu.Lock()
	runDirs.dirs = append(runDirs.dirs, dir)
	runDirs.mu.Unlock()
	return dir, nil
}

func removeRunDirectories() {
	runDirs.mu.Lock()
	dirs := runDirs.dirs
	runDirs.dirs = nil
	runDirs.mu.Unlock()
	for _, dir := range dirs {
		_ = os.RemoveAll(dir)
	}
}

// scenario is one scenario's environment: a fresh container or fresh host
// directories, with the languages' drivers and a Broker started on demand.
type scenario struct {
	t      *testing.T
	lang   *language
	mode   string
	work   string
	copied map[string]bool

	// container mode
	containerID string
	image       string
	uids        map[string]int

	// host mode
	runtimeRoot string
	home        string
	peers       string

	// brokerSocket is the socket of the scenario's most recently started
	// Broker, which a driver given --socket names.
	brokerSocket string
}

// newScenario returns a fresh environment for one scenario and language.
func newScenario(t *testing.T, lang *language) *scenario {
	t.Helper()
	if run.mode == modeHost && os.Geteuid() == 0 {
		t.Skipf("the host mode skips every scenario as root: peers-broker run as root is the system Broker (REQ-broker-config-118)")
	}
	s := &scenario{t: t, lang: lang, mode: run.mode, copied: map[string]bool{}, uids: map[string]int{}}
	if run.mode == modeContainer {
		s.setupContainer()
	} else {
		s.setupHost()
	}
	// The image is built before the language's build step, so a Python build
	// container can start from it and an image failure fails the scenario here.
	if _, err := lang.programDir(t, run.mode); err != nil {
		t.Fatalf("building the %s driver: %v", lang.name, err)
	}
	t.Cleanup(s.close)
	return s
}

// Mode returns the run's mode.
func (s *scenario) Mode() string { return s.mode }

// RequireContainer skips the scenario when it needs the container's accounts
// and system Broker and the run is in the host mode.
func (s *scenario) RequireContainer() {
	s.t.Helper()
	if s.mode != modeContainer {
		s.t.Skipf("this scenario needs the container's accounts and system Broker, so it runs in the container mode only")
	}
}

// EnsureLanguage returns the language's program directory in this scenario,
// building and copying it on first use.
func (s *scenario) EnsureLanguage(lang *language) (string, error) {
	dir, err := lang.programDir(s.t, s.mode)
	if err != nil {
		return "", err
	}
	if s.mode == modeHost {
		return dir, nil
	}
	containerPath := programRoot + "/" + lang.name
	if s.copied[lang.name] {
		return containerPath, nil
	}
	if err := s.copyIntoContainer(dir, containerPath); err != nil {
		return "", err
	}
	s.copied[lang.name] = true
	return containerPath, nil
}

// Exec runs argv as account and returns its combined output.
func (s *scenario) Exec(account string, argv ...string) (string, error) {
	if s.mode == modeContainer {
		return s.containerExec(account, argv...)
	}
	cmd := exec.Command(argv[0], argv[1:]...)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// ReadFile reads path as account.
func (s *scenario) ReadFile(account, path string) ([]byte, error) {
	if s.mode == modeContainer {
		return s.containerReadFile(account, path)
	}
	return os.ReadFile(path)
}

// WriteFile writes data to path as account, creating the parent directory.
func (s *scenario) WriteFile(account, path string, data []byte) error {
	if s.mode == modeContainer {
		return s.containerWriteFile(account, path, data)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o600)
}

// brokerOptions configures one Broker start.
type brokerOptions struct {
	// Level is levelUser (the default) or levelSystem.
	Level string
	// Config holds configuration keys to write before the start, such as
	// "broker.max_agents_per_account".
	Config map[string]string
	// Args are extra arguments to peers-broker run, such as --allow-degraded.
	Args []string
	// Socket, when set, is the socket the Broker is expected to bind, for a
	// scenario that makes the account's preferred runtime directory unusable.
	Socket string
	// ProtocolVersion, when nonzero, runs the peers_testenv build with
	// PEERS_TEST_LOCAL_PROTOCOL_VERSION set.
	ProtocolVersion uint32
}

const (
	levelUser   = "user"
	levelSystem = "system"
)

// brokerHandle is one running Broker.
type brokerHandle struct {
	s    *scenario
	opts brokerOptions

	level   string
	account string
	socket  string
	config  string

	hostCmd *exec.Cmd
	pidFile string
	logFile string
	running bool
}

// StartBroker starts a Broker and waits for its socket.
func (s *scenario) StartBroker(opts brokerOptions) *brokerHandle {
	s.t.Helper()
	level := opts.Level
	if level == "" {
		level = levelUser
	}
	h := &brokerHandle{s: s, opts: opts, level: level, config: brokerConfig(opts.Config)}
	if level == levelSystem {
		h.account = "root"
		h.socket = s.systemSocketPath()
	} else {
		h.account = "conformance"
		h.socket = s.userSocketPath()
	}
	if opts.Socket != "" {
		h.socket = opts.Socket
	}
	if err := s.startBroker(h); err != nil {
		s.t.Fatalf("starting the %s Broker: %v", level, err)
	}
	s.brokerSocket = h.socket
	s.t.Cleanup(h.Stop)
	return h
}

// startBroker starts one Broker in the run's mode.
func (s *scenario) startBroker(h *brokerHandle) error {
	if s.mode == modeContainer {
		return s.startContainerBroker(h)
	}
	return s.startHostBroker(h)
}

// stopBroker ends one Broker in the run's mode.
func (s *scenario) stopBroker(h *brokerHandle) error {
	if s.mode == modeContainer {
		return s.stopContainerBroker(h)
	}
	return s.stopHostBroker(h)
}

// Stop ends the Broker. It is idempotent.
func (h *brokerHandle) Stop() {
	if !h.running {
		return
	}
	h.running = false
	if err := h.s.stopBroker(h); err != nil {
		h.s.t.Logf("stopping the %s Broker: %v", h.level, err)
	}
}

// Restart stops the Broker and starts it again with the same options.
func (h *brokerHandle) Restart() {
	h.Stop()
	if err := h.s.startBroker(h); err != nil {
		h.s.t.Fatalf("restarting the %s Broker: %v", h.level, err)
	}
}

// SocketPath returns the Broker's local socket.
func (h *brokerHandle) SocketPath() string { return h.socket }

// brokerConfig renders the configuration every Broker the suite starts has:
// no TCP listener and no update check, with the scenario's extra keys.
func brokerConfig(extra map[string]string) string {
	values := map[string]string{
		"broker.listen": `""`,
		"update.check":  "false",
	}
	for key, value := range extra {
		values[key] = value
	}
	sections := map[string]map[string]string{}
	for key, value := range values {
		parts := strings.SplitN(key, ".", 2)
		if sections[parts[0]] == nil {
			sections[parts[0]] = map[string]string{}
		}
		sections[parts[0]][parts[1]] = value
	}
	names := make([]string, 0, len(sections))
	for name := range sections {
		names = append(names, name)
	}
	sort.Strings(names)

	var b strings.Builder
	for _, name := range names {
		b.WriteString(name + ":\n")
		leaves := make([]string, 0, len(sections[name]))
		for leaf := range sections[name] {
			leaves = append(leaves, leaf)
		}
		sort.Strings(leaves)
		for _, leaf := range leaves {
			b.WriteString("  " + leaf + ": " + sections[name][leaf] + "\n")
		}
	}
	return b.String()
}

// userSocketPath returns the socket of the account's user Broker in this
// scenario.
func (s *scenario) userSocketPath() string {
	if s.mode == modeHost {
		return filepath.Join(s.runtimeRoot, runtimeDirName(), "broker.sock")
	}
	uid, err := s.uidOf("conformance")
	if err != nil {
		s.t.Fatalf("reading the conformance account's uid: %v", err)
	}
	return "/tmp/peers-" + strconv.Itoa(uid) + "/broker.sock"
}

// systemSocketPath returns the system Broker's socket, which the container
// image places at the root account's runtime directory.
func (s *scenario) systemSocketPath() string {
	return "/run/peers/broker.sock"
}

// runtimeDirName returns the account component of a runtime directory the way
// the product names it: "root" for uid 0, else the decimal uid.
func runtimeDirName() string {
	if os.Geteuid() == 0 {
		return "root"
	}
	return strconv.Itoa(os.Geteuid())
}

// accountName returns the account a driver and Broker run as in this mode.
func (s *scenario) accountName() string {
	if s.mode == modeContainer {
		return "conformance"
	}
	if u, err := user.Current(); err == nil {
		return u.Username
	}
	return ""
}

// forEachLanguage runs scenario as <scenario>/<language> subtests for the
// selected languages, in parallel.
func forEachLanguage(t *testing.T, scenario string, fn func(*testing.T, *language)) {
	for _, lang := range run.languages {
		lang := lang
		t.Run(scenario+"/"+lang.name, func(t *testing.T) {
			t.Parallel()
			fn(t, lang)
		})
	}
}

// forEachPair runs scenario as <scenario>/<sender>-<receiver> subtests for
// every ordered pair of the selected languages, in parallel.
func forEachPair(t *testing.T, scenario string, fn func(*testing.T, *language, *language)) {
	for _, sender := range run.languages {
		for _, receiver := range run.languages {
			sender, receiver := sender, receiver
			t.Run(scenario+"/"+sender.name+"-"+receiver.name, func(t *testing.T) {
				t.Parallel()
				fn(t, sender, receiver)
			})
		}
	}
}

// TestConformanceRunner checks the runner itself: the two variables, the
// release-binary check, a driver that writes a non-JSON line, and a smoke
// scenario in which two Go drivers register and one sends to the other.
func TestConformanceRunner(t *testing.T) {
	t.Run("mode", testSelectMode)
	t.Run("languages", testSelectLanguages)
	t.Run("prebuilt wheel", testPrebuiltWheel)
	t.Run("release binary", testCheckReleaseBinary)
	t.Run("non-JSON line", testNonJSONDriver)
	t.Run("protocol rules", testDriverProtocolRules)
	t.Run("cleanup violation", testCleanupViolation)
	t.Run("smoke", testRunnerSmoke)
}

func testSelectMode(t *testing.T) {
	tests := []struct {
		value           string
		dockerAvailable bool
		want            string
		wantErr         bool
	}{
		{"", true, modeContainer, false},
		{"", false, modeHost, false},
		{modeContainer, true, modeContainer, false},
		{modeContainer, false, "", true},
		{modeHost, false, modeHost, false},
		{"bogus", true, "", true},
	}
	for _, tt := range tests {
		got, err := selectMode(tt.value, tt.dockerAvailable)
		if (err != nil) != tt.wantErr {
			t.Errorf("selectMode(%q, %v) error = %v, want error %v", tt.value, tt.dockerAvailable, err, tt.wantErr)
			continue
		}
		if got != tt.want {
			t.Errorf("selectMode(%q, %v) = %q, want %q", tt.value, tt.dockerAvailable, got, tt.want)
		}
	}
}

func testSelectLanguages(t *testing.T) {
	got, err := selectLanguages("", registeredLanguages)
	if err != nil || len(got) != len(registeredLanguages) {
		t.Errorf("selectLanguages(\"\") = %v, %v; want every registered language", got, err)
	}
	got, err = selectLanguages("go", registeredLanguages)
	if err != nil || len(got) != 1 || got[0].name != "go" {
		t.Errorf("selectLanguages(\"go\") = %v, %v; want go alone", got, err)
	}
	got, err = selectLanguages("python", registeredLanguages)
	if err != nil || len(got) != 1 || got[0].name != "python" {
		t.Errorf("selectLanguages(\"python\") = %v, %v; want python alone", got, err)
	}
	got, err = selectLanguages("go,python", registeredLanguages)
	if err != nil || len(got) != 2 || got[0].name != "go" || got[1].name != "python" {
		t.Errorf("selectLanguages(\"go,python\") = %v, %v; want go then python", got, err)
	}
	for _, value := range []string{"typescript", "go,", "go,go", "bogus"} {
		if _, err := selectLanguages(value, registeredLanguages); err == nil {
			t.Errorf("selectLanguages(%q) accepted the value, want an error", value)
		}
	}
}

// testPrebuiltWheel checks that a CONFORMANCE_PYTHON_WHEEL value is refused
// before any scenario unless it names an absolute peers_sdk wheel.
func testPrebuiltWheel(t *testing.T) {
	if err := checkPrebuiltWheel(""); err != nil {
		t.Errorf("checkPrebuiltWheel(\"\") = %v, want no error", err)
	}
	if err := checkPrebuiltWheel("peers_sdk-0.0.0.dev0-py3-none-any.whl"); err == nil {
		t.Error("checkPrebuiltWheel accepted a relative path")
	}
	if err := checkPrebuiltWheel(filepath.Join(t.TempDir(), "peers_sdk-0.0.0.dev0-py3-none-any.whl")); err == nil {
		t.Error("checkPrebuiltWheel accepted a missing file")
	}
	dir := t.TempDir()
	notWheel := filepath.Join(dir, "peers_sdk-0.0.0.dev0-py3-none-any.whl.txt")
	if err := os.WriteFile(notWheel, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := checkPrebuiltWheel(notWheel); err == nil {
		t.Error("checkPrebuiltWheel accepted a file that is not a wheel")
	}
	wheel := filepath.Join(dir, "peers_sdk-0.0.0.dev0-py3-none-any.whl")
	if err := os.WriteFile(wheel, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := checkPrebuiltWheel(wheel); err != nil {
		t.Errorf("checkPrebuiltWheel(%q) = %v, want no error", wheel, err)
	}
}

func testCheckReleaseBinary(t *testing.T) {
	if err := checkReleaseBinary("a binary", []byte("ordinary bytes")); err != nil {
		t.Errorf("checkReleaseBinary refused a clean binary: %v", err)
	}
	if err := checkReleaseBinary("a binary", []byte("x PEERS_TEST_SOCKET y")); err == nil {
		t.Error("checkReleaseBinary accepted a binary holding PEERS_TEST_")
	}
}

func testNonJSONDriver(t *testing.T) {
	lang := findLanguage(registeredLanguages, "go")
	s := newScenario(t, lang)
	raw := s.StartRawDriver([]string{"sh", "-c", `printf 'not json\n'`}, nil)
	if _, err := raw.do(lineproto.Command{Cmd: "state", ID: "1"}); err == nil {
		t.Fatal("a driver that wrote a non-JSON line produced no error")
	}
}

// testDriverProtocolRules checks the protocol rules the runner enforces: a
// fatal event, a repeated result, a result no command asked for, an unknown
// event name, an answer written just before the exit, and a driver that exits
// before answering.
func testDriverProtocolRules(t *testing.T) {
	lang := findLanguage(registeredLanguages, "go")
	s := newScenario(t, lang)
	run := func(script string) *driverHandle {
		raw := s.StartRawDriver([]string{"sh", "-c", script}, nil)
		raw.expectProtocolViolation()
		return raw
	}
	requires := func(t *testing.T, err error, want string) {
		t.Helper()
		if err == nil {
			t.Fatalf("the runner reported no error, want one naming %q", want)
		}
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the runner's error = %q, want it to name %q", err, want)
		}
	}
	waitProtocolError := func(t *testing.T, raw *driverHandle, want string) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for {
			if err := raw.protocolError(); err != nil {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the protocol error = %q, want it to name %q", err, want)
				}
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("the runner recorded no protocol error naming %q", want)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}

	t.Run("fatal", func(t *testing.T) {
		raw := run(`read line; printf '{"event":"fatal","error":"boom"}\n'; sleep 2`)
		_, err := raw.do(lineproto.Command{Cmd: "state", ID: "fixed"})
		requires(t, err, "fatal event")
	})
	t.Run("repeated result", func(t *testing.T) {
		raw := run(`read line; printf '{"event":"result","id":"fixed","ok":true}\n{"event":"result","id":"fixed","ok":true}\n'; sleep 2`)
		if _, err := raw.do(lineproto.Command{Cmd: "state", ID: "fixed"}); err != nil {
			t.Fatalf("the first result of a repeated pair was refused: %v", err)
		}
		waitProtocolError(t, raw, "second result")
	})
	t.Run("unasked result", func(t *testing.T) {
		raw := run(`read line; printf '{"event":"result","id":"other","ok":true}\n'; sleep 2`)
		_, err := raw.do(lineproto.Command{Cmd: "state", ID: "fixed"})
		requires(t, err, "no command used")
	})
	t.Run("unknown event", func(t *testing.T) {
		raw := run(`read line; printf '{"event":"bogus"}\n'; sleep 2`)
		_, err := raw.do(lineproto.Command{Cmd: "state", ID: "fixed"})
		requires(t, err, "unknown event")
	})
	t.Run("answer then exit", func(t *testing.T) {
		for i := 0; i < 20; i++ {
			raw := run(`read line; printf '{"event":"result","id":"fixed","ok":true}\n'; exit 0`)
			result, err := raw.do(lineproto.Command{Cmd: "state", ID: "fixed"})
			if err != nil {
				t.Fatalf("round %d: the result written before the exit was not returned: %v", i, err)
			}
			if !result.OK || result.ID != "fixed" {
				t.Fatalf("round %d: result = %+v, want the command's answer", i, result)
			}
		}
	})
	t.Run("answer then fatal", func(t *testing.T) {
		raw := run(`read line; printf '{"event":"result","id":"fixed","ok":true}\n{"event":"fatal","error":"late"}\n'; exit 0`)
		if _, err := raw.do(lineproto.Command{Cmd: "state", ID: "fixed"}); err != nil {
			t.Fatalf("the answer before the fatal event was not returned: %v", err)
		}
		waitProtocolError(t, raw, "fatal event")
		_, err := raw.expect(func(lineproto.Event) bool { return false }, 100*time.Millisecond)
		requires(t, err, "fatal event")
		// Exit must fail for the same protocol violation.
		requires(t, raw.exit(), "fatal event")
	})
	t.Run("early exit", func(t *testing.T) {
		raw := run(`read line; exit 0`)
		start := time.Now()
		_, err := raw.do(lineproto.Command{Cmd: "state", ID: "fixed"})
		elapsed := time.Since(start)
		requires(t, err, "exited")
		if elapsed > 10*time.Second {
			t.Errorf("the runner took %s to notice the exit, want less than 10s", elapsed)
		}
	})
}

// testCleanupViolation checks that a protocol violation nobody waited for is
// reported by the driver's cleanup: a child test binary runs the violation and
// must fail with its message.
func testCleanupViolation(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("locating the test binary: %v", err)
	}
	cmd := exec.Command(exe, "-test.run=^TestConformanceCleanupViolation$", "-test.v", "-test.timeout=3m")
	cmd.Env = append(os.Environ(),
		"CONFORMANCE_CLEANUP_VIOLATION=1",
		"CONFORMANCE_MODE=host",
		"CONFORMANCE_LANGUAGES=go",
	)
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("the cleanup did not report the protocol violation; output:\n%s", out)
	}
	if !strings.Contains(string(out), "broke the line protocol") || !strings.Contains(string(out), "fatal event") {
		t.Errorf("the child's output does not report the violation:\n%s", out)
	}
}

// TestConformanceCleanupViolation is run only by testCleanupViolation: it
// leaves a fatal event unobserved, so the driver's cleanup must fail it.
func TestConformanceCleanupViolation(t *testing.T) {
	if os.Getenv("CONFORMANCE_CLEANUP_VIOLATION") != "1" {
		t.Skip("run only by the runner's cleanup test")
	}
	lang := findLanguage(registeredLanguages, "go")
	s := newScenario(t, lang)
	raw := s.StartRawDriver([]string{"sh", "-c", `read line; printf '{"event":"result","id":"fixed","ok":true}\n{"event":"fatal","error":"cleanup-boom"}\n'; exit 0`}, nil)
	if _, err := raw.do(lineproto.Command{Cmd: "state", ID: "fixed"}); err != nil {
		t.Fatalf("the answer before the fatal event was not returned: %v", err)
	}
	// Nothing else: the cleanup has to report the fatal event.
}

func testRunnerSmoke(t *testing.T) {
	lang := findLanguage(registeredLanguages, "go")
	s := newScenario(t, lang)
	s.StartBroker(brokerOptions{})

	withSocket := s.mode == modeHost
	alpha := s.StartDriver(lang, driverOptions{Socket: withSocket})
	beta := s.StartDriver(lang, driverOptions{Socket: withSocket})

	alpha.Do(lineproto.Command{Cmd: "register", ID: "a-register", Name: "alpha", StableID: "alpha-1", Handler: "accept"})
	beta.Do(lineproto.Command{Cmd: "register", ID: "b-register", Name: "beta", StableID: "beta-1", Handler: "accept"})
	alpha.Do(lineproto.Command{Cmd: "wait_registered", ID: "a-wait", TimeoutMS: 15000})
	beta.Do(lineproto.Command{Cmd: "wait_registered", ID: "b-wait", TimeoutMS: 15000})
	alpha.Do(lineproto.Command{Cmd: "join", ID: "a-join", Topic: "smoke", TimeoutMS: 10000})
	beta.Do(lineproto.Command{Cmd: "join", ID: "b-join", Topic: "smoke", TimeoutMS: 10000})

	state := alpha.Do(lineproto.Command{Cmd: "state", ID: "a-state"})
	if state.Phase != "registered" || state.Address == "" {
		t.Fatalf("alpha's state = %+v, want registered with an address", state)
	}
	betaState := beta.Do(lineproto.Command{Cmd: "state", ID: "b-state"})
	if betaState.Address == "" {
		t.Fatalf("beta's state = %+v, want a registered address", betaState)
	}
	send := beta.Do(lineproto.Command{Cmd: "send", ID: "b-send", To: state.Address, Text: "hello", TimeoutMS: 30000})
	if !send.OK {
		t.Fatalf("beta's send to alpha = %+v, want ok", send)
	}
	message := alpha.Expect(func(ev lineproto.Event) bool {
		return ev.Event == "message" && ev.Text == "hello"
	}, 15*time.Second)
	if !fromMatches(message.From, betaState.Address) {
		t.Errorf("alpha's message came from %q, want %q with its Broker prefix", message.From, betaState.Address)
	}
	stateSeen := false
	for _, ev := range alpha.Events() {
		if ev.Event == "state" && ev.Phase == "registered" {
			stateSeen = true
		}
	}
	if !stateSeen {
		t.Errorf("alpha reported no registered state")
	}

	alpha.Exit()
	beta.Exit()
}

// close removes what the scenario started. Every driver and Broker has its own
// cleanup, which runs before this one.
func (s *scenario) close() {
	if s.mode == modeContainer {
		s.removeContainer()
		return
	}
	if s.runtimeRoot != "" {
		_ = os.RemoveAll(s.runtimeRoot)
	}
}
