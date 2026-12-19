//go:build conformance

package conformance

import (
	"bytes"
	"context"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/test/realagent/driver"
)

// programRoot is the fixed path a language's program directory and the Broker
// take inside a scenario container.
const programRoot = "/opt/conformance"

// runID names this run's containers for the test log.
var (
	runIDOnce sync.Once
	runIDText string
)

func runID() string {
	runIDOnce.Do(func() {
		runIDText = fmt.Sprintf("%d-%d", os.Getpid(), time.Now().UnixNano())
	})
	return runIDText
}

// dockerfilePath returns the path of conformance.Dockerfile next to this file.
func dockerfilePath() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(file), "conformance.Dockerfile")
}

// conformanceImageLock serializes the image's inspect-and-build, so parallel
// scenarios starting on a cold Docker daemon build it once instead of racing
// to build the same content tag.
var conformanceImageLock sync.Mutex

// conformanceContextFiles are the lock files the build context carries, from
// which the image fills its Python wheelhouse and its npm cache. The Go driver
// needs no context.
var conformanceContextFiles = []string{
	"sdk/python/requirements-dev.txt",
	"sdk/typescript/package.json",
	"sdk/typescript/package-lock.json",
}

// conformanceImage builds the scenario image through the content-tagged entry,
// once per Docker daemon. The context holds the SDKs' lock files, so a changed
// lock file changes the tag.
func conformanceImage(tb testing.TB) string {
	tb.Helper()
	conformanceImageLock.Lock()
	defer conformanceImageLock.Unlock()
	root, err := moduleRoot()
	if err != nil {
		tb.Fatalf("locating the module root: %v", err)
	}
	contextDir := tb.TempDir()
	for _, rel := range conformanceContextFiles {
		data, err := os.ReadFile(filepath.Join(root, rel))
		if err != nil {
			tb.Fatalf("reading %s for the build context: %v", rel, err)
		}
		name := filepath.Base(rel)
		if err := os.WriteFile(filepath.Join(contextDir, name), data, 0o644); err != nil {
			tb.Fatalf("writing the build context's %s: %v", name, err)
		}
	}
	return driver.BuildImageContext(tb, dockerfilePath(), contextDir, "peers-conformance")
}

// setupContainer builds the image, starts this scenario's container and copies
// the Broker and the language's driver in.
func (s *scenario) setupContainer() {
	s.image = conformanceImage(s.t)
	s.containerID = s.startContainer()
	s.work = programRoot + "/work"
	peers, err := peersPath(s.mode, false)
	if err != nil {
		s.t.Fatalf("building peers: %v", err)
	}
	for _, name := range []string{"peers", "peers-broker"} {
		if err := s.copyFileIntoContainer(peers, programRoot+"/bin/"+name); err != nil {
			s.t.Fatalf("copying %s into the container: %v", name, err)
		}
	}
}

// startContainer starts this scenario's container: no network, no added
// capability, the image's ordinary account, and a main process that ends when
// the test binary's deadline passes. The container is removed by its id from
// the moment it exists, so a later setup failure leaves nothing behind.
func (s *scenario) startContainer() string {
	s.t.Helper()
	seconds := int64(3600)
	if deadline, ok := s.t.Deadline(); ok {
		seconds = int64(time.Until(deadline).Seconds()) + 60
		if seconds < 60 {
			seconds = 60
		}
	}
	name := "peers-conformance-" + runID() + "-" + strconv.FormatInt(time.Now().UnixNano(), 10)
	args := containerRunArgs(s.image, name, s.lang.runLine, seconds)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", args...).Output()
	if err != nil {
		s.t.Fatalf("starting the conformance container: %v\n%s", err, out)
	}
	s.containerID = strings.TrimSpace(string(out))
	s.t.Cleanup(s.removeContainer)
	return s.containerID
}

// containerRunArgs returns the docker run arguments of one scenario container:
// no network, no added capability, a main process that ends when the test
// binary's deadline passes, and labels naming the run and, when the selection
// runs on one, the runtime line.
func containerRunArgs(image, name, line string, seconds int64) []string {
	args := []string{
		"run", "-d", "--rm", "--init",
		"--network", "none", "--cap-drop", "NET_RAW",
		"--name", name,
		"--label", "peers-conformance-run=" + runID(),
	}
	if line != "" {
		args = append(args, "--label", "peers-conformance-line="+line)
	}
	return append(args, image, "sleep", strconv.FormatInt(seconds, 10))
}

// removeContainer removes this scenario's container by its recorded id. It is
// idempotent, so both the early cleanup and the scenario's own cleanup may call
// it.
func (s *scenario) removeContainer() {
	if s.containerID == "" {
		return
	}
	id := s.containerID
	s.containerID = ""
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if out, err := exec.CommandContext(ctx, "docker", "rm", "-f", id).CombinedOutput(); err != nil {
		s.t.Logf("removing container %s: %v\n%s", id, err, out)
	}
}

// docker runs one docker command and returns its combined output.
func (s *scenario) docker(args ...string) (string, error) {
	cmd := exec.Command("docker", args...)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// containerExec runs argv as account in this scenario's container and returns
// its combined output.
func (s *scenario) containerExec(account string, argv ...string) (string, error) {
	args := append([]string{"exec", "-u", account, s.containerID}, argv...)
	out, err := s.docker(args...)
	if err != nil {
		return out, fmt.Errorf("docker exec -u %s %v: %w: %s", account, argv, err, strings.TrimSpace(out))
	}
	return out, nil
}

// containerForwardTMPDIR creates a fresh directory under the container's /tmp
// for one forwarding driver's socket and returns its path.
func (s *scenario) containerForwardTMPDIR() string {
	dir := "/tmp/conformance-forward-" + strconv.FormatInt(time.Now().UnixNano(), 10)
	if out, err := s.containerExec("conformance", "mkdir", "-m", "0700", "-p", dir); err != nil {
		s.t.Fatalf("creating the forwarding driver's TMPDIR %s: %v: %s", dir, err, strings.TrimSpace(out))
	}
	return dir
}

// containerReadFile reads path as account.
func (s *scenario) containerReadFile(account, path string) ([]byte, error) {
	out, err := s.containerExec(account, "cat", path)
	if err != nil {
		return nil, err
	}
	return []byte(out), nil
}

// containerWriteFile writes data to path as account, creating the parent
// directory.
func (s *scenario) containerWriteFile(account, path string, data []byte) error {
	cmd := exec.Command("docker", "exec", "-i", "-u", account, s.containerID,
		"sh", "-c", `mkdir -p "$(dirname "$1")" && cat > "$1"`, "sh", path)
	cmd.Stdin = bytes.NewReader(data)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("writing %s as %s: %w: %s", path, account, err, strings.TrimSpace(string(out)))
	}
	return nil
}

// copyIntoContainer copies a host directory's contents to dest in this
// scenario's container.
func (s *scenario) copyIntoContainer(dir, dest string) error {
	if out, err := s.containerExec("conformance", "mkdir", "-p", dest); err != nil {
		return fmt.Errorf("creating %s: %w: %s", dest, err, out)
	}
	if out, err := s.docker("cp", dir+"/.", s.containerID+":"+dest); err != nil {
		return fmt.Errorf("copying %s into %s: %w: %s", dir, dest, err, out)
	}
	return nil
}

// copyFileIntoContainer copies one host file to dest in this scenario's
// container.
func (s *scenario) copyFileIntoContainer(file, dest string) error {
	if out, err := s.docker("cp", file, s.containerID+":"+dest); err != nil {
		return fmt.Errorf("copying %s into %s: %w: %s", file, dest, err, out)
	}
	return nil
}

// uidOf returns an account's uid in this scenario's container.
func (s *scenario) uidOf(account string) (int, error) {
	if uid, ok := s.uids[account]; ok {
		return uid, nil
	}
	out, err := s.containerExec(account, "id", "-u")
	if err != nil {
		return 0, err
	}
	uid, err := strconv.Atoi(strings.TrimSpace(out))
	if err != nil {
		return 0, fmt.Errorf("reading the uid of %s from %q: %w", account, out, err)
	}
	s.uids[account] = uid
	return uid, nil
}

// startContainerBroker writes the configuration and starts the Broker as its
// account, then waits for the socket.
func (s *scenario) startContainerBroker(h *brokerHandle) error {
	if h.level == levelUser {
		if _, err := s.containerExec("conformance", "mkdir", "-m", "0700", "-p", "/home/conformance/.peers"); err != nil {
			return err
		}
		if err := s.containerWriteFile("conformance", "/home/conformance/.peers/config.yaml", []byte(h.config)); err != nil {
			return err
		}
	}

	binary := programRoot + "/bin/peers-broker"
	env := []string{"HOME=/home/conformance"}
	if h.opts.ProtocolVersion != 0 || h.opts.ForceSealed || h.opts.DropLocalAfter > 0 || h.opts.ForceDirectTransport || h.opts.HandoffFail ||
		h.opts.RecordMarker != "" || h.opts.RecordDump != "" || h.opts.DirectDump != "" {
		testenv, err := peersPath(s.mode, true)
		if err != nil {
			return err
		}
		binary = programRoot + "/testenv/peers-broker"
		if err := s.copyFileIntoContainer(testenv, binary); err != nil {
			return err
		}
		if h.opts.ProtocolVersion != 0 {
			env = append(env, "PEERS_TEST_LOCAL_PROTOCOL_VERSION="+strconv.Itoa(int(h.opts.ProtocolVersion)))
		}
		if h.opts.ForceSealed {
			env = append(env, "PEERS_TEST_FILE_FORCE_SEALED=1")
		}
		if h.opts.DropLocalAfter > 0 {
			env = append(env, "PEERS_TEST_FILE_DROP_LOCAL_AFTER="+strconv.FormatInt(h.opts.DropLocalAfter, 10))
		}
		if h.opts.ForceDirectTransport {
			env = append(env, "PEERS_TEST_FILE_FORCE_DIRECT_TRANSPORT=1")
		}
		if h.opts.HandoffFail {
			env = append(env, "PEERS_TEST_FILE_HANDOFF_FAIL=1")
		}
		if h.opts.RecordMarker != "" {
			env = append(env, "PEERS_TEST_FILE_BROKER_RECORD_MARKER="+h.opts.RecordMarker)
		}
		if h.opts.RecordDump != "" {
			env = append(env, "PEERS_TEST_FILE_BROKER_RECORD_DUMP="+h.opts.RecordDump)
		}
		if h.opts.DirectDump != "" {
			env = append(env, "PEERS_TEST_FILE_DIRECT_SOCKET_DUMP="+h.opts.DirectDump)
		}
	}

	h.binary = binary
	h.pidFile = "/tmp/peers-broker-" + strconv.FormatInt(time.Now().UnixNano(), 10) + ".pid"
	h.logFile = "/tmp/peers-broker-" + strconv.FormatInt(time.Now().UnixNano(), 10) + ".log"
	command := shellQuote(binary) + " run"
	for _, arg := range h.opts.Args {
		command += " " + shellQuote(arg)
	}
	script := "echo $$ > " + shellQuote(h.pidFile) + "; exec " + command + " > " + shellQuote(h.logFile) + " 2>&1"
	if h.level == levelSystem {
		h.env = []string{"HOME=/root"}
		// The only root use in the suite: the system Broker runs as root.
		//rootreq:allow REQ-broker-config-118 the system Broker runs as root
		cmd := exec.Command("docker", "exec", "-d", "-u", "root", "-e", "HOME=/root", s.containerID, "sh", "-c", script)
		if out, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("starting the system Broker: %w: %s", err, strings.TrimSpace(string(out)))
		}
	} else {
		h.env = append([]string(nil), env...)
		args := []string{"exec", "-d", "-u", h.account}
		for _, e := range env {
			args = append(args, "-e", e)
		}
		args = append(args, s.containerID, "sh", "-c", script)
		if out, err := s.docker(args...); err != nil {
			return fmt.Errorf("starting the user Broker: %w: %s", err, strings.TrimSpace(out))
		}
	}
	if err := s.waitForContainerSocket(h.socket, 30*time.Second); err != nil {
		if log, readErr := s.containerReadFile("conformance", h.logFile); readErr == nil {
			return fmt.Errorf("%w; the Broker wrote:\n%s", err, log)
		}
		return err
	}
	h.running = true
	return nil
}

// stopContainerBroker ends a user Broker by the pid recorded at its start and
// waits for that process to be gone. The system Broker is left to the
// container's removal, so no later docker command reaches it as root.
func (s *scenario) stopContainerBroker(h *brokerHandle) error {
	if h.level == levelSystem {
		return nil
	}
	pidData, err := s.containerReadFile(h.account, h.pidFile)
	if err != nil {
		return err
	}
	pid := strings.TrimSpace(string(pidData))
	if pid == "" {
		return fmt.Errorf("the Broker's pid file %s is empty", h.pidFile)
	}
	_, _ = s.signalContainerProcess(h.account, "TERM", pid)
	if s.waitForContainerProcessGone(h.account, pid, 10*time.Second) {
		return nil
	}
	_, _ = s.signalContainerProcess(h.account, "KILL", pid)
	if s.waitForContainerProcessGone(h.account, pid, 5*time.Second) {
		return nil
	}
	logData, _ := s.containerReadFile(h.account, h.logFile)
	return fmt.Errorf("the Broker process %s is still running; it wrote:\n%s", pid, logData)
}

// signalContainerProcess sends one signal to pid through the container's shell,
// whose kill builtin is the only one the image carries.
func (s *scenario) signalContainerProcess(account, signal, pid string) (string, error) {
	return s.containerExec(account, "sh", "-c", "kill -"+signal+` "$1"`, "sh", pid)
}

// waitForContainerProcessGone reports whether pid stopped being a live process
// of account within timeout.
func (s *scenario) waitForContainerProcessGone(account, pid string, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for {
		if _, err := s.signalContainerProcess(account, "0", pid); err != nil {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (s *scenario) waitForContainerSocket(path string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		if _, err := s.containerExec("conformance", "test", "-S", path); err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("the Broker's socket %s did not appear within %s", path, timeout)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// shellQuote quotes s for a POSIX shell.
func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// testTypeScriptImage checks the image's TypeScript parts in a container of it:
// both Node.js release lines report their pinned versions, the Node.js 22
// headers node-gyp builds the addon against are present, and npm ci of the
// SDK's lock file from the image's cache succeeds with the network off.
func testTypeScriptImage(t *testing.T) {
	if run.mode != modeContainer {
		t.Skip("the image's Node.js lines are checked in the container mode, whose image this test builds")
	}
	if findLanguage(run.languages, "typescript") == nil {
		t.Skip("CONFORMANCE_LANGUAGES does not include typescript, so this check is skipped")
	}
	if err := driver.DockerAvailable(); err != nil {
		t.Skipf("the image is checked when a Docker daemon is reachable: %v", err)
	}
	image := conformanceImage(t)
	seconds := int64(600)
	if deadline, ok := t.Deadline(); ok {
		seconds = int64(time.Until(deadline).Seconds()) + 60
		if seconds < 60 {
			seconds = 60
		}
	}
	name := "peers-conformance-ts-image-" + runID() + "-" + strconv.FormatInt(time.Now().UnixNano(), 10)
	startCtx, cancelStart := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancelStart()
	out, err := exec.CommandContext(startCtx, "docker", containerRunArgs(image, name, "", seconds)...).Output()
	if err != nil {
		t.Fatalf("starting the TypeScript image container: %v\n%s", err, out)
	}
	id := strings.TrimSpace(string(out))
	t.Cleanup(func() {
		rmCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if out, err := exec.CommandContext(rmCtx, "docker", "rm", "-f", id).CombinedOutput(); err != nil {
			t.Logf("removing container %s: %v\n%s", id, err, out)
		}
	})

	execAs := func(argv ...string) (string, error) {
		cmd := exec.Command("docker", append([]string{"exec", "-u", "conformance", id}, argv...)...)
		out, err := cmd.CombinedOutput()
		return string(out), err
	}
	versions := nodeVersionsFromImage(t)
	dirs := make([]string, 0, len(versions))
	for dir := range versions {
		dirs = append(dirs, dir)
	}
	sort.Strings(dirs)
	if len(dirs) == 0 {
		t.Fatal("conformance.Dockerfile names no Node.js version")
	}
	for _, dir := range dirs {
		out, err := execAs(dir+"/bin/node", "--version")
		if err != nil {
			t.Fatalf("%s/bin/node --version: %v\n%s", dir, err, out)
		}
		if got := strings.TrimSpace(out); got != versions[dir] {
			t.Errorf("%s/bin/node --version = %q, want %q from conformance.Dockerfile", dir, got, versions[dir])
		}
	}
	if out, err := execAs("test", "-f", "/opt/node22/include/node/node_api.h"); err != nil {
		t.Errorf("/opt/node22/include/node/node_api.h is missing: %v\n%s", err, out)
	}

	root, err := moduleRoot()
	if err != nil {
		t.Fatalf("locating the module root: %v", err)
	}
	if err := copyTypeScriptSources(t, id, filepath.Join(root, "sdk/typescript"), programRoot+"/typescript-src"); err != nil {
		t.Fatalf("copying the TypeScript SDK's sources into the container: %v", err)
	}
	cmd := exec.Command("docker", "exec", "-u", "conformance",
		"-e", "PATH=/opt/node22/bin:/usr/local/bin:/usr/bin:/bin",
		"-w", programRoot+"/typescript-src",
		id, "/opt/node22/bin/npm", "ci", "--offline", "--ignore-scripts")
	out, err = cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("npm ci --offline --ignore-scripts from the image's cache: %v\n%s", err, out)
	}
}

// nodeVersionsFromImage returns the Node.js versions conformance.Dockerfile
// pins, keyed by the /opt directory the image unpacks each into, so the check
// reads them from the image's definition rather than from Go constants.
func nodeVersionsFromImage(t testing.TB) map[string]string {
	t.Helper()
	root, err := moduleRoot()
	if err != nil {
		t.Fatalf("locating the module root: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(root, "test/conformance/conformance.Dockerfile"))
	if err != nil {
		t.Fatalf("reading conformance.Dockerfile: %v", err)
	}
	re := regexp.MustCompile(`"(\d+\.\d+\.\d+)": \{`)
	versions := map[string]string{}
	for _, match := range re.FindAllStringSubmatch(string(data), -1) {
		major, _, _ := strings.Cut(match[1], ".")
		versions["/opt/node"+major] = "v" + match[1]
	}
	return versions
}

// copyTypeScriptSources copies source's regular files into dest in the
// container as the conformance account, leaving out the installed and build
// directories npm ci recreates.
func copyTypeScriptSources(t *testing.T, containerID, source, dest string) error {
	t.Helper()
	return filepath.WalkDir(source, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if path != source && typeScriptSourceSkipDir(entry.Name()) {
				return filepath.SkipDir
			}
			return nil
		}
		if !entry.Type().IsRegular() {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(source, path)
		if err != nil {
			return err
		}
		cmd := exec.Command("docker", "exec", "-i", "-u", "conformance", containerID,
			"sh", "-c", `mkdir -p "$(dirname "$1")" && cat > "$1"`, "sh", dest+"/"+filepath.ToSlash(rel))
		cmd.Stdin = bytes.NewReader(data)
		if out, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("writing %s: %w: %s", rel, err, strings.TrimSpace(string(out)))
		}
		return nil
	})
}

// typeScriptSourceSkipDir reports whether a directory holds only what npm ci
// fills.
func typeScriptSourceSkipDir(name string) bool {
	switch name {
	case "node_modules", "dist", "prebuilds", "build", "coverage":
		return true
	}
	return false
}
