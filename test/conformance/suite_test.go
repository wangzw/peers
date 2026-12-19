//go:build conformance

package conformance

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/peers/peerstest"
	"github.com/wangzw/peers/test/conformance/lineproto"
)

// runtimeLine is one release line of a language's runtime, such as a Node.js
// version: the name it gives a subtest and the search path entries it puts
// before the driver.
type runtimeLine struct {
	name        string
	pathEntries []string
}

// language is the suite's extension point: its name as CONFORMANCE_LANGUAGES
// spells it, a build step run once per run that yields a program directory on
// the host, the driver's command and arguments relative to that directory, and
// the search path entries the driver may have, relative to it.
type language struct {
	name          string
	driverCommand string
	// driverOnPath makes driverCommand a command name the driver's search path
	// resolves, such as node on a runtime line, rather than a path under the
	// program directory.
	driverOnPath bool
	driverArgs   []string
	pathEntries  []string
	lines        func(mode string) ([]runtimeLine, error)
	build        func(testing.TB, buildRequest) (string, error)

	// state is shared by every copy of the entry, so the build and the line
	// resolution each run once per run.
	state *languageState
	// runLine is the runtime line this selection runs on, empty for a language
	// without lines.
	runLine string
}

// languageState is what every copy of a language entry shares.
type languageState struct {
	buildOnce sync.Once
	dir       string
	err       error

	linesOnce sync.Once
	lines     []runtimeLine
	linesErr  error
}

var languageStateMu sync.Mutex

// sharedState returns the state every copy of this language shares, creating
// it on first use.
func (l *language) sharedState() *languageState {
	languageStateMu.Lock()
	defer languageStateMu.Unlock()
	if l.state == nil {
		l.state = &languageState{}
	}
	return l.state
}

// resolvedLines returns the language's runtime lines in the run's mode, or one
// unnamed line carrying its search path entries for a language without lines.
// It resolves and checks them once per run.
func (l *language) resolvedLines(mode string) ([]runtimeLine, error) {
	if l.lines == nil {
		return []runtimeLine{{pathEntries: l.pathEntries}}, nil
	}
	state := l.sharedState()
	state.linesOnce.Do(func() {
		state.lines, state.linesErr = l.lines(mode)
		if state.linesErr != nil {
			return
		}
		if len(state.lines) == 0 {
			state.linesErr = fmt.Errorf("the %s entry names no runtime lines", l.name)
			return
		}
		seen := map[string]bool{}
		for _, line := range state.lines {
			if line.name == "" {
				state.linesErr = fmt.Errorf("the %s entry has a runtime line with no name", l.name)
				return
			}
			if seen[line.name] {
				state.linesErr = fmt.Errorf("the %s entry names the runtime line %q twice", l.name, line.name)
				return
			}
			seen[line.name] = true
		}
	})
	return state.lines, state.linesErr
}

// onLine returns this language as a selection on line. A language with lines
// takes that line's search path entries; a language without lines keeps its own
// entries and records only the line's name for the container label.
func (l *language) onLine(line runtimeLine) *language {
	copy := *l
	copy.state = l.sharedState()
	copy.runLine = line.name
	if l.lines != nil {
		copy.pathEntries = line.pathEntries
	}
	return &copy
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
	state := l.sharedState()
	state.buildOnce.Do(func() {
		state.dir, state.err = l.build(tb, buildRequest{mode: mode, goos: targetGOOS(mode), goarch: runtime.GOARCH})
	})
	return state.dir, state.err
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
	typeScriptLanguage,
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

// FileMode returns the permission bits of path as account.
func (s *scenario) FileMode(account, path string) (uint32, error) {
	if s.mode == modeContainer {
		out, err := s.Exec(account, "stat", "-c", "%a", path)
		if err != nil {
			return 0, err
		}
		text := strings.TrimSpace(out)
		mode, err := strconv.ParseUint(text, 8, 32)
		if err != nil {
			return 0, fmt.Errorf("parsing the mode %q of %s: %w", text, path, err)
		}
		return uint32(mode), nil
	}
	info, err := os.Stat(path)
	if err != nil {
		return 0, err
	}
	return uint32(info.Mode().Perm()), nil
}

// dirNamesOrAbsent returns the names directly inside dir as account, or no
// names when dir does not exist yet.
func (s *scenario) dirNamesOrAbsent(account, dir string) ([]string, error) {
	if s.mode == modeContainer {
		out, err := s.Exec(account, "sh", "-c", `if [ -d "$1" ]; then ls -A "$1"; fi`, "sh", dir)
		if err != nil {
			return nil, err
		}
		return nonEmptyLines(out), nil
	}
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names, nil
}

// auditRecord is one event of the Broker's audit document.
type auditRecord struct {
	Time    string `json:"time"`
	Event   string `json:"event"`
	Actor   string `json:"actor"`
	Account string `json:"account"`
	Peer    *struct {
		Fingerprint string `json:"fingerprint"`
		Alias       string `json:"alias"`
	} `json:"peer"`
	Target *struct {
		Address string `json:"address"`
		Account string `json:"account"`
	} `json:"target"`
	Key    string `json:"key"`
	Count  uint64 `json:"count"`
	Detail string `json:"detail"`
}

// auditDocument is the JSON document peers-broker audit --json prints.
type auditDocument struct {
	Format int           `json:"format"`
	Events []auditRecord `json:"events"`
}

// brokerAudit returns the audit records of a running user Broker.
func (s *scenario) brokerAudit(h *brokerHandle) ([]auditRecord, error) {
	if h.level != levelUser {
		return nil, fmt.Errorf("the suite reads the audit log of a user Broker only")
	}
	var out []byte
	var err error
	if s.mode == modeContainer {
		var text string
		text, err = s.Exec("conformance", "env", "HOME=/home/conformance", programRoot+"/bin/peers-broker", "audit", "--json")
		out = []byte(text)
	} else {
		cmd := exec.Command(s.peers)
		cmd.Args = []string{"peers-broker", "audit", "--json"}
		cmd.Dir = s.work
		cmd.Env = []string{
			"HOME=" + s.home,
			"PATH=/usr/local/bin:/usr/bin:/bin",
			"PEERS_TEST_RUNTIME_ROOT=" + s.runtimeRoot,
			"PEERS_TEST_HOME=" + s.home,
		}
		out, err = cmd.CombinedOutput()
	}
	if err != nil {
		return nil, fmt.Errorf("peers-broker audit --json: %w: %s", err, strings.TrimSpace(string(out)))
	}
	trimmed := bytes.TrimSpace(out)
	if len(trimmed) == 0 {
		return nil, nil
	}
	var doc auditDocument
	if err := json.Unmarshal(trimmed, &doc); err != nil {
		return nil, fmt.Errorf("decoding the audit document %q: %w", trimmed, err)
	}
	if doc.Format != 1 {
		return nil, fmt.Errorf("the audit document's format = %d, want 1", doc.Format)
	}
	return doc.Events, nil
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
	// ForceSealed runs the peers_testenv build with
	// PEERS_TEST_FILE_FORCE_SEALED=1, so local accepts lose their direct-copy
	// block and use the sealed path.
	ForceSealed bool
	// DropLocalAfter runs the peers_testenv build with
	// PEERS_TEST_FILE_DROP_LOCAL_AFTER=bytes, dropping the first local splice
	// once that many sender-to-receiver bytes passed.
	DropLocalAfter int64
	// ForceDirectTransport runs the peers_testenv build with
	// PEERS_TEST_FILE_FORCE_DIRECT_TRANSPORT=1, stripping local direct-copy
	// blocks so a same-uid transfer takes the direct-transport handoff.
	ForceDirectTransport bool
	// HandoffFail runs the peers_testenv build with
	// PEERS_TEST_FILE_HANDOFF_FAIL=1, so a direct-transport handoff fails
	// before content and the transfer falls back to the sealed splice.
	HandoffFail bool
	// RecordMarker names a file the peers_testenv Broker marks when it forwards
	// a record, so a conformance scenario can prove a direct transfer used no
	// Broker record.
	RecordMarker string
	// RecordDump names a file the peers_testenv Broker appends a bounded prefix
	// of forwarded records to, so a scenario can check sealed records hold no
	// plaintext.
	RecordDump string
	// DirectDump names a file the peers_testenv Broker writes a bounded prefix of
	// direct-socket bytes to, so a scenario can check the direct socket holds no
	// plaintext.
	DirectDump string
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
	// env is the environment the Broker runs with, and binary its peers-broker
	// path in the container mode; SetConfig uses both.
	env    []string
	binary string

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

// SetConfig runs peers-broker config set <key> <value> as the Broker's account
// with the Broker's environment and returns the command's output and error. It
// fails the test for a system Broker without running any command.
func (h *brokerHandle) SetConfig(key, value string) (string, error) {
	if h.level == levelSystem {
		h.s.t.Fatalf("SetConfig cannot change the configuration of the system Broker")
	}
	if h.s.mode == modeContainer {
		args := []string{"exec", "-u", h.account}
		for _, entry := range h.env {
			args = append(args, "-e", entry)
		}
		args = append(args, h.s.containerID, h.binary, "config", "set", key, value)
		return h.s.docker(args...)
	}
	cmd := exec.Command(h.s.peers)
	cmd.Args = []string{"peers-broker", "config", "set", key, value}
	cmd.Dir = h.s.work
	cmd.Env = h.env
	out, err := cmd.CombinedOutput()
	return string(out), err
}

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
// selected languages, in parallel; a language with runtime lines adds the line
// as a further component.
func forEachLanguage(t *testing.T, scenario string, fn func(*testing.T, *language)) {
	forEachLanguageIn(t, run.languages, scenario, fn)
}

// forEachLanguageIn is forEachLanguage over languages.
func forEachLanguageIn(t *testing.T, languages []*language, scenario string, fn func(*testing.T, *language)) {
	for _, lang := range languages {
		lang := lang
		lines, err := lang.resolvedLines(run.mode)
		if err != nil {
			t.Run(scenario+"/"+lang.name, func(t *testing.T) {
				t.Fatalf("preparing the %s runtime lines: %v", lang.name, err)
			})
			continue
		}
		for _, line := range lines {
			selection := lang.onLine(line)
			t.Run(languageSubtestName(scenario, lang, line), func(t *testing.T) {
				t.Parallel()
				fn(t, selection)
			})
		}
	}
}

func languageSubtestName(scenario string, lang *language, line runtimeLine) string {
	name := scenario + "/" + lang.name
	if line.name != "" {
		name += "/" + line.name
	}
	return name
}

// forEachPair runs scenario as <scenario>/<sender>-<receiver> subtests for
// every ordered pair of the selected languages, in parallel; a pair that
// involves a language with runtime lines runs once per line, with every side of
// a language on the same line.
func forEachPair(t *testing.T, scenario string, fn func(*testing.T, *language, *language)) {
	forEachPairIn(t, run.languages, scenario, fn)
}

// forEachPairIn is forEachPair over languages.
func forEachPairIn(t *testing.T, languages []*language, scenario string, fn func(*testing.T, *language, *language)) {
	for _, sender := range languages {
		for _, receiver := range languages {
			sender, receiver := sender, receiver
			base := scenario + "/" + sender.name + "-" + receiver.name
			runs, err := pairRuns(sender, receiver, run.mode)
			if err != nil {
				t.Run(base, func(t *testing.T) {
					t.Fatalf("preparing the %s pair's runtime lines: %v", base, err)
				})
				continue
			}
			for _, pair := range runs {
				senderSelection := sender.onLine(pair.senderLine)
				receiverSelection := receiver.onLine(pair.receiverLine)
				name := base
				if pair.lineName != "" {
					name += "/" + pair.lineName
				}
				t.Run(name, func(t *testing.T) {
					t.Parallel()
					fn(t, senderSelection, receiverSelection)
				})
			}
		}
	}
}

type pairRun struct {
	lineName     string
	senderLine   runtimeLine
	receiverLine runtimeLine
}

// pairRuns returns the runtime lines one ordered pair runs on: each line of the
// language that has lines, with a language without lines on its only line. The
// two languages of a pair that both have lines must name the same lines, so no
// pair mixes two lines of one language.
func pairRuns(sender, receiver *language, mode string) ([]pairRun, error) {
	senderLines, err := sender.resolvedLines(mode)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", sender.name, err)
	}
	receiverLines, err := receiver.resolvedLines(mode)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", receiver.name, err)
	}
	senderHasLines := sender.lines != nil
	receiverHasLines := receiver.lines != nil
	switch {
	case !senderHasLines && !receiverHasLines:
		return []pairRun{{senderLine: senderLines[0], receiverLine: receiverLines[0]}}, nil
	case !senderHasLines:
		runs := make([]pairRun, 0, len(receiverLines))
		for _, line := range receiverLines {
			// The sender keeps its own search path entries but runs on the
			// receiver's line, which labels the shared scenario container.
			runs = append(runs, pairRun{lineName: line.name, senderLine: line, receiverLine: line})
		}
		return runs, nil
	case !receiverHasLines:
		runs := make([]pairRun, 0, len(senderLines))
		for _, line := range senderLines {
			runs = append(runs, pairRun{lineName: line.name, senderLine: line, receiverLine: line})
		}
		return runs, nil
	default:
		if len(senderLines) != len(receiverLines) {
			return nil, fmt.Errorf("%s has %d runtime lines and %s has %d, so the pair cannot share a line", sender.name, len(senderLines), receiver.name, len(receiverLines))
		}
		runs := make([]pairRun, 0, len(senderLines))
		for i, senderLine := range senderLines {
			if senderLine.name != receiverLines[i].name {
				return nil, fmt.Errorf("%s's runtime line %q does not match %s's %q", sender.name, senderLine.name, receiver.name, receiverLines[i].name)
			}
			runs = append(runs, pairRun{lineName: senderLine.name, senderLine: senderLine, receiverLine: receiverLines[i]})
		}
		return runs, nil
	}
}

// TestConformanceRunner checks the runner itself: the two variables, the
// prebuilt inputs, the release-binary check, the runtime lines, a driver that
// writes a non-JSON line, the image's TypeScript parts, the TypeScript language
// entry and its build, and a smoke scenario in which two drivers register and
// one sends to the other.
func TestConformanceRunner(t *testing.T) {
	t.Run("mode", testSelectMode)
	t.Run("languages", testSelectLanguages)
	t.Run("prebuilt wheel", testPrebuiltWheel)
	t.Run("prebuilt tarball", testPrebuiltTarball)
	t.Run("release binary", testCheckReleaseBinary)
	t.Run("go build info", testGoBuildInfo)
	t.Run("runtime lines", testRuntimeLines)
	t.Run("non-JSON line", testNonJSONDriver)
	t.Run("protocol rules", testDriverProtocolRules)
	t.Run("forwarding driver launch", testForwardingDriverLaunch)
	t.Run("one agent per forwarding driver", testForwardingDriverSecondRegister)
	t.Run("forwarding driver do refuses second register", testForwardingDriverSecondRegisterDo)
	t.Run("system Broker SetConfig", testSystemBrokerSetConfig)
	t.Run("cleanup violation", testCleanupViolation)
	t.Run("typescript image", testTypeScriptImage)
	t.Run("typescript entry", testTypeScriptEntry)
	t.Run("typescript host node floor", testTypeScriptHostNodeFloor)
	t.Run("typescript old host node", testTypeScriptOldHostNode)
	t.Run("typescript tarball check", testTypeScriptTarballCheck)
	t.Run("typescript non-JSON line", testTypeScriptNonJSON)
	t.Run("typescript build failure", testTypeScriptBuildFailure)
	t.Run("typescript tarball refused", testTypeScriptTarballRefused)
	t.Run("typescript prebuilt tarball refused", testTypeScriptPrebuiltTarballRefused)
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
	got, err = selectLanguages("typescript", registeredLanguages)
	if err != nil || len(got) != 1 || got[0].name != "typescript" {
		t.Errorf("selectLanguages(\"typescript\") = %v, %v; want typescript alone", got, err)
	}
	for _, value := range []string{"go,", "go,go", "bogus"} {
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

// testForwardingDriverLaunch checks the driver launch spec of a forwarding
// start and of an ordinary start without starting either driver.
func testForwardingDriverLaunch(t *testing.T) {
	probe := &language{
		name:          "probe",
		driverCommand: "probe-driver",
		driverArgs:    []string{"{program}/run"},
		build: func(testing.TB, buildRequest) (string, error) {
			return "/program", nil
		},
	}
	s := newScenario(t, probe)
	const dir = "/program"
	socket := s.userSocketPath()

	forward := s.driverLaunchSpec(probe, dir, driverOptions{Forward: true})
	if len(forward.argv) < 2 || forward.argv[len(forward.argv)-2] != "--forward" || forward.argv[len(forward.argv)-1] != socket {
		t.Errorf("the forwarding driver's argv = %v, want it to end in --forward %s", forward.argv, socket)
	}
	tmpdir := envValue(forward.env, "TMPDIR")
	if tmpdir == "" {
		t.Fatalf("the forwarding driver's environment %v holds no TMPDIR", forward.env)
	}
	if path := filepath.Join(tmpdir, "fwd.sock"); len(path) > peerstest.MaxSocketPath {
		t.Errorf("the forwarding socket path %q is %d bytes, over %d", path, len(path), peerstest.MaxSocketPath)
	}
	second := s.driverLaunchSpec(probe, dir, driverOptions{Forward: true})
	secondTMPDIR := envValue(second.env, "TMPDIR")
	if secondTMPDIR == "" {
		t.Fatalf("the second forwarding driver's environment %v holds no TMPDIR", second.env)
	}
	if secondTMPDIR == tmpdir {
		t.Errorf("two forwarding drivers share TMPDIR %q, want a fresh directory for each", tmpdir)
	}
	if s.mode == modeContainer {
		for _, tmp := range []string{tmpdir, secondTMPDIR} {
			out, err := s.containerExec("conformance", "stat", "-c", "%U %a", tmp)
			if err != nil {
				t.Fatalf("stat of the forwarding driver's TMPDIR %s: %v", tmp, err)
			}
			if got := strings.TrimSpace(out); got != "conformance 700" {
				t.Errorf("stat -c '%%U %%a' %s = %q, want %q", tmp, got, "conformance 700")
			}
		}
	}

	plain := s.driverLaunchSpec(probe, dir, driverOptions{Socket: true})
	if got := envValue(plain.env, "TMPDIR"); got != "" {
		t.Errorf("a driver started without Forward got TMPDIR=%q, want none", got)
	}
	wantPlain := []string{filepath.Join(dir, probe.driverCommand), "/program/run", "--socket", socket}
	if !reflect.DeepEqual(plain.argv, wantPlain) {
		t.Errorf("a driver started without Forward has argv %v, want %v", plain.argv, wantPlain)
	}

	directed := s.driverLaunchSpec(probe, dir, driverOptions{Dir: "/work/repo"})
	if directed.work != "/work/repo" {
		t.Errorf("a driver started with Dir has working directory %q, want /work/repo", directed.work)
	}
}

// testForwardingDriverSecondRegister checks that a forwarding driver refuses a
// second register command: a child test binary runs the second register and
// must fail with the runner's message.
func testForwardingDriverSecondRegister(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("locating the test binary: %v", err)
	}
	cmd := exec.Command(exe, "-test.run=^TestConformanceForwardSecondRegister$", "-test.v", "-test.timeout=3m")
	childEnv := setEnv(os.Environ(), "CONFORMANCE_MODE", "host")
	childEnv = setEnv(childEnv, "CONFORMANCE_LANGUAGES", "go")
	cmd.Env = setEnv(childEnv, "CONFORMANCE_FORWARD_SECOND_REGISTER", "1")
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("a second register on a forwarding driver did not fail the test; output:\n%s", out)
	}
	if !strings.Contains(string(out), "forwarding driver") {
		t.Errorf("the child's output does not name the forwarding driver:\n%s", out)
	}
}

// TestConformanceForwardSecondRegister is run only by
// testForwardingDriverSecondRegister: it sends a second register to a
// forwarding driver, which must fail the test.
func TestConformanceForwardSecondRegister(t *testing.T) {
	if os.Getenv("CONFORMANCE_FORWARD_SECOND_REGISTER") != "1" {
		t.Skip("run only by the runner's forwarding driver test")
	}
	s := &scenario{t: t, mode: modeHost}
	raw := s.StartRawDriver([]string{"sh", "-c", `read line; printf '{"event":"result","id":"r1","ok":true}\n'; read line; exit 0`}, nil)
	raw.forward = true
	if _, err := raw.do(lineproto.Command{Cmd: "register", ID: "r1"}); err != nil {
		t.Fatalf("the first register failed: %v", err)
	}
	raw.Do(lineproto.Command{Cmd: "register", ID: "r2", Agent: "b"})
	t.Fatal("the forwarding driver accepted a second register")
}

// testForwardingDriverSecondRegisterDo checks that do returns an error for a
// second register on a forwarding driver without recording the command.
func testForwardingDriverSecondRegisterDo(t *testing.T) {
	s := &scenario{t: t, mode: modeHost}
	raw := s.StartRawDriver([]string{"sh", "-c", `read line; printf '{"event":"result","id":"r1","ok":true}\n'; read line; exit 0`}, nil)
	raw.forward = true
	if _, err := raw.do(lineproto.Command{Cmd: "register", ID: "r1"}); err != nil {
		t.Fatalf("the first register failed: %v", err)
	}
	raw.mu.Lock()
	beforeCommands, beforeSent := len(raw.commands), raw.sent["r2"]
	raw.mu.Unlock()
	_, err := raw.do(lineproto.Command{Cmd: "register", ID: "r2", Agent: "b"})
	if err == nil {
		t.Fatal("do accepted a second register on a forwarding driver")
	}
	if !strings.Contains(err.Error(), "forwarding driver") {
		t.Errorf("do's error = %q, want it to name the forwarding driver", err)
	}
	raw.mu.Lock()
	afterCommands, afterSent := len(raw.commands), raw.sent["r2"]
	raw.mu.Unlock()
	if afterCommands != beforeCommands || beforeSent || afterSent {
		t.Errorf("do recorded the refused register: commands %d -> %d, sent %v -> %v", beforeCommands, afterCommands, beforeSent, afterSent)
	}
}

// testSystemBrokerSetConfig checks that SetConfig fails the test for a system
// Broker without running any docker command: a child test binary calls it and
// must fail with the runner's message.
func testSystemBrokerSetConfig(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("locating the test binary: %v", err)
	}
	fakeBin := t.TempDir()
	marker := filepath.Join(t.TempDir(), "docker-called")
	// TestMain probes docker version for selectMode, so the fake answers that
	// probe silently and records any other command.
	script := "#!/bin/sh\nif [ \"$1\" = version ]; then exit 0; fi\nprintf '%s\\n' \"$*\" >> " + shellQuote(marker) + "\nexit 0\n"
	if err := os.WriteFile(filepath.Join(fakeBin, "docker"), []byte(script), 0o755); err != nil {
		t.Fatalf("writing the fake docker: %v", err)
	}
	cmd := exec.Command(exe, "-test.run=^TestConformanceSystemBrokerSetConfig$", "-test.v", "-test.timeout=1m")
	childEnv := setEnv(os.Environ(), "PATH", fakeBin+string(filepath.ListSeparator)+os.Getenv("PATH"))
	childEnv = setEnv(childEnv, "CONFORMANCE_MODE", "host")
	childEnv = setEnv(childEnv, "CONFORMANCE_LANGUAGES", "go")
	cmd.Env = setEnv(childEnv, "CONFORMANCE_SYSTEM_BROKER_SETCONFIG", "1")
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("SetConfig against the system Broker did not fail the test; output:\n%s", out)
	}
	if !strings.Contains(string(out), "system Broker") {
		t.Errorf("the child's output does not name the system Broker:\n%s", out)
	}
	if data, err := os.ReadFile(marker); err == nil {
		t.Errorf("SetConfig ran a docker command for the system Broker: %s", data)
	} else if !errors.Is(err, os.ErrNotExist) {
		t.Errorf("reading the docker marker: %v", err)
	}
}

// TestConformanceSystemBrokerSetConfig is run only by
// testSystemBrokerSetConfig: it calls SetConfig on a system Broker, which must
// fail the test before running any command.
func TestConformanceSystemBrokerSetConfig(t *testing.T) {
	if os.Getenv("CONFORMANCE_SYSTEM_BROKER_SETCONFIG") != "1" {
		t.Skip("run only by the runner's system Broker SetConfig test")
	}
	s := &scenario{t: t, mode: modeContainer, containerID: "system-broker-test", work: t.TempDir()}
	h := &brokerHandle{s: s, level: levelSystem, account: "root", binary: "/opt/conformance/bin/peers-broker"}
	if _, err := h.SetConfig("broker.session_scan_interval", "5s"); err != nil {
		t.Fatalf("SetConfig returned %v for the system Broker without failing the test", err)
	}
	t.Fatal("SetConfig returned without failing the test")
}

// envValue returns the value of name in env, or "" when it is absent.
func envValue(env []string, name string) string {
	prefix := name + "="
	for _, entry := range env {
		if value, ok := strings.CutPrefix(entry, prefix); ok {
			return value
		}
	}
	return ""
}

// setEnv returns a copy of env with name set to value, replacing earlier
// entries of the same name.
func setEnv(env []string, name, value string) []string {
	prefix := name + "="
	out := make([]string, 0, len(env)+1)
	for _, entry := range env {
		if !strings.HasPrefix(entry, prefix) {
			out = append(out, entry)
		}
	}
	return append(out, prefix+value)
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

// testRuntimeLines checks how the runner expands a language's runtime lines,
// without Docker.
func testRuntimeLines(t *testing.T) {
	t.Run("language names", testRuntimeLineNames)
	t.Run("pair names", testRuntimePairNames)
	t.Run("mixed pairs", testRuntimeMixedPairs)
	t.Run("build once", testRuntimeLineBuildOnce)
	t.Run("search path", testRuntimeLineSearchPath)
	t.Run("no lines", testRuntimeNoLines)
	t.Run("container label", testRuntimeLineContainerLabel)
	t.Run("host node line", testRuntimeLineHostNode)
}

// lineTestLanguage returns a test-only language with two runtime lines whose
// build step counts its calls when builds is not nil.
func lineTestLanguage(builds *atomic.Int32) *language {
	return &language{
		name:          "lin",
		driverCommand: "lin-driver",
		lines: func(string) ([]runtimeLine, error) {
			return []runtimeLine{
				{name: "line1", pathEntries: []string{"line1/bin"}},
				{name: "line2", pathEntries: []string{"line2/bin"}},
			}, nil
		},
		build: func(testing.TB, buildRequest) (string, error) {
			if builds != nil {
				builds.Add(1)
			}
			return "", nil
		},
	}
}

// plainTestLanguage returns a test-only language without runtime lines.
func plainTestLanguage() *language {
	return &language{
		name:          "plain",
		driverCommand: "plain-driver",
		pathEntries:   []string{"bin"},
		build: func(testing.TB, buildRequest) (string, error) {
			return "", nil
		},
	}
}

func lineSuffix(name string) string {
	return name[strings.LastIndex(name, "/")+1:]
}

// testRuntimeLineNames checks that a two-line language runs each scenario once
// per line, as a subtest of its own.
func testRuntimeLineNames(t *testing.T) {
	lang := lineTestLanguage(nil)
	var mu sync.Mutex
	var names []string
	forEachLanguageIn(t, []*language{lang}, "scenario", func(t *testing.T, got *language) {
		mu.Lock()
		names = append(names, t.Name())
		mu.Unlock()
		if got.runLine != "line1" && got.runLine != "line2" {
			t.Errorf("the subtest ran the runtime line %q, want line1 or line2", got.runLine)
		}
	})
	t.Cleanup(func() {
		mu.Lock()
		defer mu.Unlock()
		want := []string{"scenario/lin/line1", "scenario/lin/line2"}
		if len(names) != len(want) {
			t.Errorf("forEachLanguage made %d subtests (%v), want %d", len(names), names, len(want))
			return
		}
		sort.Strings(names)
		for i := range want {
			if !strings.HasSuffix(names[i], want[i]) {
				t.Errorf("subtest %q does not end with %q", names[i], want[i])
			}
		}
	})
}

// testRuntimePairNames checks that a pair of a two-line language runs once per
// line, with both sides on the same line.
func testRuntimePairNames(t *testing.T) {
	lang := lineTestLanguage(nil)
	type seen struct {
		name             string
		sender, receiver string
	}
	var mu sync.Mutex
	var got []seen
	forEachPairIn(t, []*language{lang}, "scenario", func(t *testing.T, sender, receiver *language) {
		mu.Lock()
		got = append(got, seen{name: t.Name(), sender: sender.runLine, receiver: receiver.runLine})
		mu.Unlock()
	})
	t.Cleanup(func() {
		mu.Lock()
		defer mu.Unlock()
		want := []string{"scenario/lin-lin/line1", "scenario/lin-lin/line2"}
		if len(got) != len(want) {
			t.Errorf("forEachPair made %d subtests, want %d", len(got), len(want))
			return
		}
		sort.Slice(got, func(i, j int) bool { return got[i].name < got[j].name })
		for i := range want {
			if !strings.HasSuffix(got[i].name, want[i]) {
				t.Errorf("subtest %q does not end with %q", got[i].name, want[i])
				continue
			}
			line := lineSuffix(want[i])
			if got[i].sender != line || got[i].receiver != line {
				t.Errorf("the pair on %s ran the sender on %q and the receiver on %q, want both on %s", line, got[i].sender, got[i].receiver, line)
			}
		}
	})
}

// testRuntimeMixedPairs checks a two-line language paired with a language
// without lines: the pair runs once per line, and the language without lines
// runs on that line's label while keeping its own search path.
func testRuntimeMixedPairs(t *testing.T) {
	line := lineTestLanguage(nil)
	plain := plainTestLanguage()
	type seen struct {
		name                     string
		sender, receiver         string
		senderPath, receiverPath string
	}
	var mu sync.Mutex
	var got []seen
	forEachPairIn(t, []*language{line, plain}, "scenario", func(t *testing.T, sender, receiver *language) {
		mu.Lock()
		got = append(got, seen{
			name:         t.Name(),
			sender:       sender.runLine,
			receiver:     receiver.runLine,
			senderPath:   driverPath(sender, "/program", "/runtime"),
			receiverPath: driverPath(receiver, "/program", "/runtime"),
		})
		mu.Unlock()
	})
	t.Cleanup(func() {
		mu.Lock()
		defer mu.Unlock()
		want := []string{
			"scenario/lin-lin/line1", "scenario/lin-lin/line2",
			"scenario/lin-plain/line1", "scenario/lin-plain/line2",
			"scenario/plain-lin/line1", "scenario/plain-lin/line2",
			"scenario/plain-plain",
		}
		if len(got) != len(want) {
			t.Errorf("forEachPair made %d subtests, want %d: %v", len(got), len(want), got)
			return
		}
		bySuffix := map[string]seen{}
		for _, s := range got {
			for _, w := range want {
				if strings.HasSuffix(s.name, w) {
					bySuffix[w] = s
				}
			}
		}
		const plainPath = "/program/bin:/runtime"
		for _, w := range want {
			s, ok := bySuffix[w]
			if !ok {
				t.Errorf("no subtest ending with %q was made", w)
				continue
			}
			if w == "scenario/plain-plain" {
				if s.sender != "" || s.receiver != "" {
					t.Errorf("a pair of a language without lines ran %q and %q, want no line", s.sender, s.receiver)
				}
				continue
			}
			line := lineSuffix(w)
			linePath := "/program/" + line + "/bin:/runtime"
			if s.sender != line || s.receiver != line {
				t.Errorf("the pair on %s ran the sender on %q and the receiver on %q, want both on %s", line, s.sender, s.receiver, line)
			}
			switch {
			case strings.HasPrefix(w, "scenario/lin-lin/"):
				if s.senderPath != linePath || s.receiverPath != linePath {
					t.Errorf("the %s pair's search paths = %q and %q, want both %q", w, s.senderPath, s.receiverPath, linePath)
				}
			case strings.HasPrefix(w, "scenario/lin-plain/"):
				if s.senderPath != linePath || s.receiverPath != plainPath {
					t.Errorf("the %s pair's search paths = %q and %q, want %q and %q", w, s.senderPath, s.receiverPath, linePath, plainPath)
				}
			case strings.HasPrefix(w, "scenario/plain-lin/"):
				if s.senderPath != plainPath || s.receiverPath != linePath {
					t.Errorf("the %s pair's search paths = %q and %q, want %q and %q", w, s.senderPath, s.receiverPath, plainPath, linePath)
				}
			}
		}
	})
}

// testRuntimeLineBuildOnce checks that the build step runs once for every line.
func testRuntimeLineBuildOnce(t *testing.T) {
	var builds atomic.Int32
	lang := lineTestLanguage(&builds)
	forEachLanguageIn(t, []*language{lang}, "scenario", func(t *testing.T, got *language) {
		if _, err := got.programDir(t, run.mode); err != nil {
			t.Errorf("building the %s driver on %s: %v", got.name, got.runLine, err)
		}
	})
	t.Cleanup(func() {
		if got := builds.Load(); got != 1 {
			t.Errorf("the build step ran %d times for two runtime lines, want once", got)
		}
	})
}

// testRuntimeLineSearchPath checks that each line puts only its own search path
// entries before the driver.
func testRuntimeLineSearchPath(t *testing.T) {
	lang := lineTestLanguage(nil)
	var mu sync.Mutex
	paths := map[string]string{}
	forEachLanguageIn(t, []*language{lang}, "scenario", func(t *testing.T, got *language) {
		mu.Lock()
		paths[got.runLine] = driverPath(got, "/program", "/runtime")
		mu.Unlock()
	})
	t.Cleanup(func() {
		mu.Lock()
		defer mu.Unlock()
		for _, line := range []string{"line1", "line2"} {
			want := "/program/" + line + "/bin:/runtime"
			if paths[line] != want {
				t.Errorf("the %s driver's search path = %q, want %q", line, paths[line], want)
			}
		}
	})
}

// testRuntimeNoLines checks that a language without lines keeps today's subtest
// names and search path.
func testRuntimeNoLines(t *testing.T) {
	plain := plainTestLanguage()
	var mu sync.Mutex
	var languageNames, pairNames, paths []string
	forEachLanguageIn(t, []*language{plain}, "scenario", func(t *testing.T, got *language) {
		mu.Lock()
		languageNames = append(languageNames, t.Name())
		paths = append(paths, driverPath(got, "/program", "/runtime"))
		mu.Unlock()
		if got.runLine != "" {
			t.Errorf("a language without lines ran the runtime line %q, want none", got.runLine)
		}
	})
	forEachPairIn(t, []*language{plain}, "scenario", func(t *testing.T, sender, receiver *language) {
		mu.Lock()
		pairNames = append(pairNames, t.Name())
		mu.Unlock()
		if sender.runLine != "" || receiver.runLine != "" {
			t.Errorf("a pair of a language without lines ran %q and %q, want no line", sender.runLine, receiver.runLine)
		}
	})
	t.Cleanup(func() {
		mu.Lock()
		defer mu.Unlock()
		if len(languageNames) != 1 || !strings.HasSuffix(languageNames[0], "scenario/plain") {
			t.Errorf("forEachLanguage names = %v, want one ending in scenario/plain", languageNames)
		}
		if len(pairNames) != 1 || !strings.HasSuffix(pairNames[0], "scenario/plain-plain") {
			t.Errorf("forEachPair names = %v, want one ending in scenario/plain-plain", pairNames)
		}
		for _, path := range paths {
			if path != "/program/bin:/runtime" {
				t.Errorf("a language without lines got the search path %q, want /program/bin:/runtime", path)
			}
		}
	})
}

// testRuntimeLineContainerLabel checks that a container records its runtime
// line, and a language without lines records none.
func testRuntimeLineContainerLabel(t *testing.T) {
	withLine := containerRunArgs("image", "name", "line1", 90)
	if !hasArgPair(withLine, "--label", "peers-conformance-line=line1") {
		t.Errorf("the container arguments do not record the runtime line: %v", withLine)
	}
	if !hasArgPair(withLine, "--label", "peers-conformance-run="+runID()) {
		t.Errorf("the container arguments do not record the run: %v", withLine)
	}
	withoutLine := containerRunArgs("image", "name", "", 90)
	for i := 0; i+1 < len(withoutLine); i++ {
		if withoutLine[i] == "--label" && strings.HasPrefix(withoutLine[i+1], "peers-conformance-line=") {
			t.Errorf("a language without lines got the label %q", withoutLine[i+1])
		}
	}
}

func hasArgPair(args []string, name, value string) bool {
	for i := 0; i+1 < len(args); i++ {
		if args[i] == name && args[i+1] == value {
			return true
		}
	}
	return false
}

// testRuntimeLineHostNode checks the host mode's one line, named from the
// node --version of the binary it is given, and in the host mode the line the
// caller's search path resolves; the container mode never reads the host's
// node.
func testRuntimeLineHostNode(t *testing.T) {
	dir := t.TempDir()
	node := filepath.Join(dir, "node")
	if err := os.WriteFile(node, []byte("#!/bin/sh\nprintf 'v22.9.0\\n'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	line, err := nodeLineAt(node)
	if err != nil {
		t.Fatalf("nodeLineAt(%q) = %v", node, err)
	}
	if line.name != "node22" {
		t.Errorf("the node line's name = %q, want node22", line.name)
	}
	if len(line.pathEntries) != 1 || line.pathEntries[0] != dir {
		t.Errorf("the node line's search path = %v, want [%s]", line.pathEntries, dir)
	}

	bad := filepath.Join(dir, "bad")
	if err := os.WriteFile(bad, []byte("#!/bin/sh\nprintf 'not a version\\n'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := nodeLineAt(bad); err == nil {
		t.Error("nodeLineAt accepted output that is not a version")
	}
	failing := filepath.Join(dir, "failing")
	if err := os.WriteFile(failing, []byte("#!/bin/sh\necho boom >&2\nexit 3\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := nodeLineAt(failing); err == nil || !strings.Contains(err.Error(), "boom") {
		t.Errorf("nodeLineAt of a failing node = %v, want the command's output", err)
	}

	if run.mode == modeHost {
		if _, err := exec.LookPath("node"); err == nil {
			line, err := hostNodeLine()
			if err != nil {
				t.Errorf("hostNodeLine with node on the search path: %v", err)
			} else if !strings.HasPrefix(line.name, "node") || len(line.pathEntries) != 1 {
				t.Errorf("hostNodeLine = %+v, want a node<major> line with one search path entry", line)
			}
		}
	}
}

// testRunnerSmoke runs one smoke scenario per selected language and runtime
// line: two drivers register, one sends to the other, and the other receives
// the message.
func testRunnerSmoke(t *testing.T) {
	forEachLanguage(t, "smoke", func(t *testing.T, lang *language) {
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
	})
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
