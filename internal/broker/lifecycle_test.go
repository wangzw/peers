package broker

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/runlog"
	"github.com/wangzw/peers/internal/testkit/socktest"
)

// blockingListener blocks Accept until Close, so a test can serve a Broker
// without a Unix socket.
type blockingListener struct {
	closed chan struct{}
	once   sync.Once
}

func newBlockingListener() *blockingListener { return &blockingListener{closed: make(chan struct{})} }

func (l *blockingListener) Accept() (net.Conn, error) {
	<-l.closed
	return nil, net.ErrClosed
}

func (l *blockingListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

func (l *blockingListener) Addr() net.Addr { return &net.UnixAddr{Name: "stub", Net: "unix"} }

// beforeCloseComponent records both its shutdown hooks so a test can order them.
type beforeCloseComponent struct {
	name  string
	order *orderLog
}

func (c *beforeCloseComponent) Name() string                         { return c.name }
func (c *beforeCloseComponent) Start(context.Context, *Broker) error { return nil }
func (c *beforeCloseComponent) Stop()                                { c.order.add(c.name + ".Stop") }
func (c *beforeCloseComponent) beforeLinkClose()                     { c.order.add(c.name + ".beforeLinkClose") }

// closeOrderConfig records Close in an order log; other calls forward to the
// embedded fake.
type closeOrderConfig struct {
	*fakeConfig
	order *orderLog
}

func (c closeOrderConfig) Close() {
	c.order.add("config.Close")
	c.fakeConfig.Close()
}

func newLifecycleTestBroker(t *testing.T) *Broker {
	t.Helper()
	b, err := New(Deps{
		Config: newFakeConfig(t.TempDir()),
		Topics: newFakeTopics(),
		Logger: quietLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(b.Stop)
	return b
}

// TestAssembleRunsAssemblersThenNew checks that assemble runs the assemblers in
// order and builds the Broker afterwards.
func TestAssembleRunsAssemblersThenNew(t *testing.T) {
	order := &orderLog{}
	one := &orderComponent{name: "one", order: order}
	mk := func(name string, comps []Component) Assembler {
		return &fakeAssembler{name: name, fn: func(context.Context, ConfigSource, *Deps, *Assembly) ([]Component, error) {
			order.add(name)
			return comps, nil
		}}
	}
	cfg := newFakeConfig(t.TempDir())
	asm := &Assembly{}
	lc := newBrokerLifecycle(cfg, Deps{Config: cfg, Topics: newFakeTopics(), Logger: quietLogger()}, asm)

	step, err := lc.assemble(context.Background(), []Assembler{mk("first", []Component{one}), mk("second", nil)})
	if err != nil {
		t.Fatalf("assemble: %v (step %q)", err, step)
	}
	if step != "" {
		t.Errorf("step = %q, want empty", step)
	}
	if got, want := order.list(), []string{"first", "second"}; !equalStrings(got, want) {
		t.Errorf("assembler order = %v, want %v", got, want)
	}
	if lc.broker == nil {
		t.Error("assemble built no Broker")
	}
	if len(lc.assembled) != 1 || lc.assembled[0] != one {
		t.Errorf("assembled = %v, want just one", lc.assembled)
	}
}

// TestAssembleFailureNamesStepAndKeepsComponents checks that a failing assembler
// reports its step and leaves the earlier components for unwind.
func TestAssembleFailureNamesStepAndKeepsComponents(t *testing.T) {
	one := &orderComponent{name: "one", order: &orderLog{}}
	good := &fakeAssembler{name: "first", fn: func(context.Context, ConfigSource, *Deps, *Assembly) ([]Component, error) {
		return []Component{one}, nil
	}}
	bad := &fakeAssembler{name: "second", fn: func(context.Context, ConfigSource, *Deps, *Assembly) ([]Component, error) {
		return nil, errors.New("open identity: permission denied")
	}}
	cfg := newFakeConfig(t.TempDir())
	lc := newBrokerLifecycle(cfg, Deps{Config: cfg, Topics: newFakeTopics(), Logger: quietLogger()}, &Assembly{})

	step, err := lc.assemble(context.Background(), []Assembler{good, bad})
	if step != "assemblers" {
		t.Errorf("step = %q, want %q", step, "assemblers")
	}
	if err == nil || !strings.Contains(err.Error(), "second") || !strings.Contains(err.Error(), "permission denied") {
		t.Fatalf("error = %v, want it to name second and the cause", err)
	}
	if len(lc.assembled) != 1 || lc.assembled[0] != one {
		t.Errorf("assembled = %v, want the earlier component kept for unwind", lc.assembled)
	}
}

// TestAssembleSystemWiringFailsClosed checks that system mode without the system
// assembler's checker reports the wiring step before New.
func TestAssembleSystemWiringFailsClosed(t *testing.T) {
	cfg := newFakeConfig(t.TempDir())
	lc := newBrokerLifecycle(cfg, Deps{Config: cfg, Topics: newFakeTopics(), Logger: quietLogger()}, &Assembly{System: true})

	step, err := lc.assemble(context.Background(), nil)
	if step != "assemblers" {
		t.Errorf("step = %q, want %q", step, "assemblers")
	}
	if err == nil || !strings.Contains(err.Error(), "no config assembler ran") {
		t.Fatalf("error = %v, want the wiring failure", err)
	}
}

// TestStartComponentsStopsPendingOnFailure checks that a failing component stops
// the started and the remaining pending ones first, in reverse, before unwind
// stops the delivery handlers, and that each stops once.
func TestStartComponentsStopsPendingOnFailure(t *testing.T) {
	order := &orderLog{}
	one := &orderComponent{name: "one", order: order}
	two := &orderComponent{name: "two", order: order, startErr: errors.New("boom")}
	three := &orderComponent{name: "three", order: order}
	cfg := closeOrderConfig{fakeConfig: newFakeConfig(t.TempDir()), order: order}
	d := &delivery{stopFunc: func() { order.add("delivery.stop") }}
	lc := newBrokerLifecycle(cfg, Deps{Config: cfg, Delivery: d, Logger: quietLogger()}, &Assembly{})
	lc.broker = newLifecycleTestBroker(t)
	lc.loaded = true

	err := lc.startComponents(context.Background(), []Component{one, two, three})
	if err == nil || !strings.Contains(err.Error(), "two") {
		t.Fatalf("error = %v, want it to name two", err)
	}

	lc.unwind()
	want := []string{
		"one.Start",
		"two.Start",
		"one.Stop",
		"three.Stop",
		"two.Stop",
		"delivery.stop",
		"config.Close",
	}
	if got := order.list(); !equalStrings(got, want) {
		t.Fatalf("unwind order = %v, want %v", got, want)
	}
}

func TestUnwindStopsBrokerHandoffListener(t *testing.T) {
	dir := socktest.Dir(t)
	cfg := newFakeConfig(dir)
	lc := newBrokerLifecycle(cfg, Deps{Config: cfg, Topics: newFakeTopics(), Logger: quietLogger()}, &Assembly{})
	lc.loaded = true
	if step, err := lc.assemble(context.Background(), nil); err != nil {
		t.Fatalf("assemble: %v (step %q)", err, step)
	}
	if lc.broker == nil || lc.broker.handoff == nil {
		t.Fatal("assemble created no Broker handoff listener")
	}
	sockPath := filepath.Join(dir, handoffSocketName)
	if _, err := os.Stat(sockPath); err != nil {
		t.Fatalf("handoff listener path %s: %v", sockPath, err)
	}
	lc.unwind()
	if _, err := os.Stat(sockPath); !os.IsNotExist(err) {
		t.Fatalf("handoff listener path %s still exists after unwind: %v", sockPath, err)
	}
	if lc.broker != nil {
		t.Fatal("unwind left the Broker attached")
	}
}

// TestServeBrokerStartsLink checks that serveBroker serves the local interface
// and starts the link, and reports no listen address itself.
func TestServeBrokerStartsLink(t *testing.T) {
	order := &orderLog{}
	runner := newFakeRunner(order)
	serveBroker(newLifecycleTestBroker(t), &Assembly{Runner: runner}, quietLogger(), newBlockingListener())
	if got := order.list(); countString(got, "Start") != 1 || len(got) != 1 {
		t.Fatalf("order = %v, want only Start", got)
	}
}

// TestAfterReadyRunsInOrderAndStopsOnError checks that afterReadyComponents runs
// the post-ready components in order and stops at the first failure.
func TestAfterReadyRunsInOrderAndStopsOnError(t *testing.T) {
	order := &orderLog{}
	p1 := &orderComponent{name: "p1", order: order, afterReady: true}
	p2 := &orderComponent{name: "p2", order: order, afterReady: true}
	b := newLifecycleTestBroker(t)
	deps := Deps{Logger: quietLogger()}

	if err := afterReadyComponents(context.Background(), context.Background(), b, deps, []Component{p1, p2}); err != nil {
		t.Fatalf("afterReadyComponents: %v", err)
	}
	if got, want := order.list(), []string{"p1.AfterReady", "p2.AfterReady"}; !equalStrings(got, want) {
		t.Fatalf("order = %v, want %v", got, want)
	}

	errOrder := &orderLog{}
	q1 := &orderComponent{name: "q1", order: errOrder, afterReady: true}
	q2 := &orderComponent{name: "q2", order: errOrder, afterReady: true, afterReadyErr: errors.New("boom")}
	q3 := &orderComponent{name: "q3", order: errOrder, afterReady: true}
	if err := afterReadyComponents(context.Background(), context.Background(), b, deps, []Component{q1, q2, q3}); err == nil {
		t.Fatal("afterReadyComponents succeeded, want the failure")
	}
	if got, want := errOrder.list(), []string{"q1.AfterReady", "q2.AfterReady"}; !equalStrings(got, want) {
		t.Fatalf("order = %v, want %v (q3 must not run)", got, want)
	}
}

// TestShutdownBrokerRunsInOrder checks the shared shutdown order.
func TestShutdownBrokerRunsInOrder(t *testing.T) {
	order := &orderLog{}
	cfg := closeOrderConfig{fakeConfig: newFakeConfig(t.TempDir()), order: order}
	b := newLifecycleTestBroker(t)
	runner := newFakeRunner(order)
	asm := &Assembly{Runner: runner}
	relay := &beforeCloseComponent{name: "relay", order: order}
	other := &orderComponent{name: "other", order: order}
	d := &delivery{stopFunc: func() { order.add("delivery.stop") }}
	deps := Deps{Delivery: d, Logger: quietLogger()}

	shutdownBroker(cfg, deps, b, asm, []Component{relay, other}, func() { order.add("closeLocal") })

	got := order.list()
	want := []string{
		"relay.beforeLinkClose",
		"delivery.stop",
		"Close",
		"other.Stop",
		"relay.Stop",
		"closeLocal",
		"config.Close",
	}
	if !equalStrings(got, want) {
		t.Fatalf("shutdown order = %v, want %v", got, want)
	}
	if b.ctx.Err() == nil {
		t.Error("shutdown stopped no local server")
	}
}

// TestRunShutdownDoesNotFlushAudit checks that the shared shutdown Run uses
// never calls FlushAudit.
func TestRunShutdownDoesNotFlushAudit(t *testing.T) {
	order := &orderLog{}
	cfg := &embeddedOrderConfig{fakeConfig: newFakeConfig(t.TempDir()), order: order}
	b := newLifecycleTestBroker(t)
	shutdownBroker(cfg, Deps{Logger: quietLogger()}, b, &Assembly{}, nil, nil)
	if got := order.list(); !equalStrings(got, []string{"config.Close"}) {
		t.Fatalf("shutdown calls = %v, want only config.Close", got)
	}
}

// dataDirConfig is a fakeConfig whose Paths reports dataDir as the data
// directory, so a test can exercise the start-path sweep.
type dataDirConfig struct {
	*fakeConfig
	dataDir  string
	stateDir string
}

func (c *dataDirConfig) Paths() config.PathSet {
	p := c.fakeConfig.Paths()
	p.DataDir = c.dataDir
	p.StateDir = c.stateDir
	return p
}

// staleTempNames are one temporary of each module's pattern the start sweep must
// remove; keptTempNames are near-misses it must leave alone.
var (
	staleTempNames = []string{
		"directory.json.tmp-0123456789abcdef",
		".peers.json.tmp-0123456789abcdef",
		".identity.key-123456",
		".identity.crt-123456",
		".name-owners.json.tmp-123456",
	}
	keptTempNames = []string{
		"directory.json.tmp-0123456789abcdeZ",
		"directory.json.tmp-0123",
		".peers-config-123456",
		".peers-install-123456",
		".session-abc.json",
		".name-owners.json.tmp-",
	}
)

// plantTempFiles writes each name into dir as a regular file.
func plantTempFiles(t *testing.T, dir string, names []string) {
	t.Helper()
	for _, name := range names {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("x"), 0o600); err != nil {
			t.Fatalf("plant %s: %v", name, err)
		}
	}
}

// assertTempFiles checks that exactly the names that should be present are.
func assertTempFiles(t *testing.T, dir string, names []string, wantPresent bool) {
	t.Helper()
	for _, name := range names {
		_, err := os.Stat(filepath.Join(dir, name))
		present := err == nil
		if present == wantPresent {
			continue
		}
		if wantPresent {
			t.Errorf("%s was removed, want it kept", name)
		} else {
			t.Errorf("%s remains, want it removed", name)
		}
	}
}

// captureLogger returns the buffer and the run logger a test reads events from.
func captureLogger() (*syncBuffer, *slog.Logger) {
	buf := &syncBuffer{}
	level := new(slog.LevelVar)
	return buf, runlog.NewLogger(buf, level)
}

// TestSweepStaleTempsRemovesPendingTemporaries checks that the start step
// removes one temporary of each module's pattern and leaves every near-miss.
func TestSweepStaleTempsRemovesPendingTemporaries(t *testing.T) {
	dir := t.TempDir()
	plantTempFiles(t, dir, staleTempNames)
	plantTempFiles(t, dir, keptTempNames)
	logs, logger := captureLogger()
	cfg := &dataDirConfig{fakeConfig: newFakeConfig(t.TempDir()), dataDir: dir}
	lc := newBrokerLifecycle(cfg, Deps{Logger: logger}, &Assembly{})

	lc.sweepStaleTemps()

	assertTempFiles(t, dir, staleTempNames, false)
	assertTempFiles(t, dir, keptTempNames, true)
	if logsHaveEvent(t, logs.String(), EvStaleTempsSweepFailed) {
		t.Errorf("the sweep logged a failure: %s", logs.String())
	}
}

// TestSweepStaleTempsEmptyDataDirDoesNothing checks that an empty data directory
// calls no module sweep.
func TestSweepStaleTempsEmptyDataDirDoesNothing(t *testing.T) {
	var dirs []string
	cfg := &dataDirConfig{fakeConfig: newFakeConfig(t.TempDir()), dataDir: ""}
	lc := newBrokerLifecycle(cfg, Deps{Logger: quietLogger()}, &Assembly{})
	lc.staleTempSweeps = []staleTempSweep{{
		module: "probe",
		remove: func(dir string) error {
			dirs = append(dirs, dir)
			return nil
		},
	}}

	lc.sweepStaleTemps()

	if len(dirs) != 0 {
		t.Fatalf("the sweep ran on %d directories %v for an empty data directory, want none", len(dirs), dirs)
	}
}

// TestSweepStaleTempsFailureIsLogged checks that a sweep that cannot read the
// data directory logs a Warn for each module and does not stop the start.
func TestSweepStaleTempsFailureIsLogged(t *testing.T) {
	dataFile := filepath.Join(t.TempDir(), "data")
	if err := os.WriteFile(dataFile, []byte("x"), 0o600); err != nil {
		t.Fatalf("write data file: %v", err)
	}
	logs, logger := captureLogger()
	cfg := &dataDirConfig{fakeConfig: newFakeConfig(t.TempDir()), dataDir: dataFile}
	lc := newBrokerLifecycle(cfg, Deps{Logger: logger}, &Assembly{})

	lc.sweepStaleTemps()

	if got := countString(logEvents(t, logs.String()), EvStaleTempsSweepFailed); got != 3 {
		t.Errorf("sweep failure events = %d, want 3 (one per module); log: %s", got, logs.String())
	}
}

// TestSweepStaleTempsStateDirectory checks that the start sweep also removes
// directory and name-owner temporaries from the state directory and leaves
// their near-misses.
func TestSweepStaleTempsStateDirectory(t *testing.T) {
	dataDir := t.TempDir()
	stateDir := filepath.Join(dataDir, "state")
	if err := os.Mkdir(stateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	pairingStale := []string{".peers.json.tmp-0123456789abcdef", ".identity.key-123456", ".identity.crt-123456"}
	stateStale := []string{"directory.json.tmp-0123456789abcdef", ".name-owners.json.tmp-123456"}
	plantTempFiles(t, dataDir, pairingStale)
	plantTempFiles(t, stateDir, stateStale)
	plantTempFiles(t, stateDir, keptTempNames)
	logs, logger := captureLogger()
	cfg := &dataDirConfig{fakeConfig: newFakeConfig(t.TempDir()), dataDir: dataDir, stateDir: stateDir}
	lc := newBrokerLifecycle(cfg, Deps{Logger: logger}, &Assembly{})

	lc.sweepStaleTemps()

	assertTempFiles(t, dataDir, pairingStale, false)
	assertTempFiles(t, stateDir, stateStale, false)
	assertTempFiles(t, stateDir, keptTempNames, true)
	if logsHaveEvent(t, logs.String(), EvStaleTempsSweepFailed) {
		t.Errorf("the sweep logged a failure: %s", logs.String())
	}
}

// TestSweepStaleTempsMissingStateDirSkips checks that a missing state directory
// is skipped without calling the sweeps or logging a failure.
func TestSweepStaleTempsMissingStateDirSkips(t *testing.T) {
	dataDir := t.TempDir()
	stateDir := filepath.Join(dataDir, "missing-state")
	var dirs []string
	logs, logger := captureLogger()
	cfg := &dataDirConfig{fakeConfig: newFakeConfig(t.TempDir()), dataDir: dataDir, stateDir: stateDir}
	lc := newBrokerLifecycle(cfg, Deps{Logger: logger}, &Assembly{})
	lc.staleTempSweeps = []staleTempSweep{{
		module: "probe",
		remove: func(dir string) error {
			dirs = append(dirs, dir)
			return nil
		},
	}}

	lc.sweepStaleTemps()

	if len(dirs) != 1 || dirs[0] != dataDir {
		t.Fatalf("sweep directories = %v, want only %s", dirs, dataDir)
	}
	if logsHaveEvent(t, logs.String(), EvStaleTempsSweepFailed) {
		t.Errorf("the sweep logged a failure for a missing state directory: %s", logs.String())
	}
}

// TestWarnStateFiles checks the state_file_ignored lines for harmless files an
// earlier release left in the data directory, and that they are left untouched.
func TestWarnStateFiles(t *testing.T) {
	names := []string{
		"audit.log", "audit.log.1", "audit.log.x", "audit.log.0", "audit.log.01",
		"directory.json", "name-owners.json", "other",
	}
	t.Run("user level", func(t *testing.T) {
		dataDir := t.TempDir()
		stateDir := filepath.Join(dataDir, "state")
		before := make(map[string][]byte, len(names))
		for _, name := range names {
			content := []byte("original-" + name)
			if err := os.WriteFile(filepath.Join(dataDir, name), content, 0o600); err != nil {
				t.Fatal(err)
			}
			before[name] = content
		}
		logs, logger := captureLogger()
		cfg := &pathsConfig{
			fakeConfig: newFakeConfig(t.TempDir()),
			paths: config.PathSet{
				DataDir:  dataDir,
				StateDir: stateDir,
				AuditLog: filepath.Join(stateDir, "audit.log"),
			},
		}
		lc := newBrokerLifecycle(cfg, Deps{Logger: logger}, &Assembly{})

		lc.warnStateFiles()

		var got []map[string]any
		for _, rec := range decodeLogLines(t, logs.String()) {
			if rec["event"] == EvStateFileIgnored {
				got = append(got, rec)
			}
		}
		want := []string{"audit.log", "audit.log.1", "directory.json", "name-owners.json"}
		if len(got) != len(want) {
			t.Fatalf("state_file_ignored lines = %d, want %d: %s", len(got), len(want), logs.String())
		}
		for i, name := range want {
			if got[i]["level"] != "WARN" {
				t.Errorf("line %d level = %v, want WARN", i, got[i]["level"])
			}
			if got[i]["file"] != filepath.Join(dataDir, name) {
				t.Errorf("line %d file = %v, want %s", i, got[i]["file"], filepath.Join(dataDir, name))
			}
			if got[i]["state_dir"] != stateDir {
				t.Errorf("line %d state_dir = %v, want %s", i, got[i]["state_dir"], stateDir)
			}
		}
		for _, name := range names {
			after, err := os.ReadFile(filepath.Join(dataDir, name))
			if err != nil {
				t.Fatalf("read %s after the warning: %v", name, err)
			}
			if string(after) != string(before[name]) {
				t.Errorf("%s changed: %q -> %q", name, before[name], after)
			}
		}
	})

	t.Run("system level", func(t *testing.T) {
		dataDir := t.TempDir()
		stateDir := filepath.Join(dataDir, "state")
		plant := []string{"audit.log", "audit.log.1", "directory.json", "name-owners.json"}
		for _, name := range plant {
			if err := os.WriteFile(filepath.Join(dataDir, name), []byte("x"), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		logs, logger := captureLogger()
		cfg := &pathsConfig{
			fakeConfig: newFakeConfig(t.TempDir()),
			paths: config.PathSet{
				DataDir:  dataDir,
				StateDir: stateDir,
				AuditLog: "/var/log/peers/audit.log",
			},
		}
		lc := newBrokerLifecycle(cfg, Deps{Logger: logger}, &Assembly{})

		lc.warnStateFiles()

		var got []string
		for _, rec := range decodeLogLines(t, logs.String()) {
			if rec["event"] == EvStateFileIgnored {
				got = append(got, rec["file"].(string))
			}
		}
		want := []string{filepath.Join(dataDir, "directory.json"), filepath.Join(dataDir, "name-owners.json")}
		if !equalStrings(got, want) {
			t.Fatalf("state_file_ignored files = %v, want %v", got, want)
		}
	})

	t.Run("in-memory embedded Broker", func(t *testing.T) {
		logs, logger := captureLogger()
		cfg := &pathsConfig{
			fakeConfig: newFakeConfig(t.TempDir()),
			paths:      config.PathSet{InMemory: true},
		}
		lc := newBrokerLifecycle(cfg, Deps{Logger: logger}, &Assembly{})

		lc.warnStateFiles()

		if logs.String() != "" {
			t.Fatalf("in-memory Broker logged: %s", logs.String())
		}
	})
}

// logEvents returns the event name of every run-log line in raw.
func logEvents(t *testing.T, raw string) []string {
	t.Helper()
	var events []string
	for _, rec := range decodeLogLines(t, raw) {
		if s, ok := rec["event"].(string); ok {
			events = append(events, s)
		}
	}
	return events
}
