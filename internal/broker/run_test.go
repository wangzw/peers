package broker

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"github.com/wangzw/peers/internal/accountdb"
	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/testkit/socktest"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// orderLog records startup and shutdown events so an assertion does not depend
// on which goroutine observed them.
type orderLog struct {
	mu      sync.Mutex
	entries []string
}

func (o *orderLog) add(s string) {
	o.mu.Lock()
	o.entries = append(o.entries, s)
	o.mu.Unlock()
}

func (o *orderLog) list() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]string(nil), o.entries...)
}

// fakeRunner is the LinkRunner the assemblers install and records its calls.
type fakeRunner struct {
	order     *orderLog
	listenErr error
	started   chan struct{} // closed by Start; tests wait on it when they need the call to have happened
}

var _ LinkRunner = (*fakeRunner)(nil)

func newFakeRunner(order *orderLog) *fakeRunner { return &fakeRunner{order: order} }

func (r *fakeRunner) Listen(address string) error {
	r.order.add("Listen " + address)
	return r.listenErr
}

func (r *fakeRunner) Start() {
	r.order.add("Start")
	if r.started != nil {
		close(r.started)
	}
}

func (r *fakeRunner) Close() { r.order.add("Close") }

// runWaitBound bounds every wait for Run to reach its next step or return; it
// only fires when Run is stuck, so it covers one account lookup plus the fallback.
const runWaitBound = accountdb.LookupBound + eventTimeout

// TestRunWaitBoundCoversAccountLookup checks that runWaitBound is
// accountdb.LookupBound plus the package fallback.
func TestRunWaitBoundCoversAccountLookup(t *testing.T) {
	if want := accountdb.LookupBound + eventTimeout; runWaitBound != want {
		t.Fatalf("runWaitBound = %v, want %v (accountdb.LookupBound %v plus the %v package fallback)", runWaitBound, want, accountdb.LookupBound, eventTimeout)
	}
}

func (r *fakeRunner) waitStarted(t *testing.T) {
	t.Helper()
	select {
	case <-r.started:
	case <-time.After(runWaitBound):
		t.Fatal("link Start was not called")
	}
}

type orderedReady struct {
	w     io.WriteCloser
	order *orderLog
}

func (r *orderedReady) Write(p []byte) (int, error) {
	r.order.add("ready " + strings.TrimSpace(string(p)))
	return r.w.Write(p)
}

func (r *orderedReady) Close() error { return r.w.Close() }

// orderComponent records Start and Stop; AfterReady records only when
// afterReady is set.
type orderComponent struct {
	name           string
	order          *orderLog
	startErr       error
	afterReady     bool
	afterReadyErr  error
	afterReadyDone chan struct{}
	captured       chan *Broker
}

var _ PostReadyComponent = (*orderComponent)(nil)

func (c *orderComponent) Name() string { return c.name }

func (c *orderComponent) Start(_ context.Context, b *Broker) error {
	c.order.add(c.name + ".Start")
	if c.captured != nil {
		c.captured <- b
	}
	return c.startErr
}

func (c *orderComponent) Stop() { c.order.add(c.name + ".Stop") }

func (c *orderComponent) AfterReady(context.Context) error {
	if c.afterReady {
		c.order.add(c.name + ".AfterReady")
	}
	if c.afterReadyDone != nil {
		close(c.afterReadyDone)
	}
	return c.afterReadyErr
}

type fakeAssembler struct {
	name string
	fn   func(ctx context.Context, cfg ConfigSource, deps *Deps, asm *Assembly) ([]Component, error)
}

var _ Assembler = (*fakeAssembler)(nil)

func (a *fakeAssembler) Name() string { return a.name }

func (a *fakeAssembler) Assemble(ctx context.Context, cfg ConfigSource, deps *Deps, asm *Assembly) ([]Component, error) {
	return a.fn(ctx, cfg, deps, asm)
}

type checkErrConfig struct {
	ConfigSource
	err error
}

func (c checkErrConfig) CheckRuntimeDir() error { return c.err }

type runTest struct {
	t      *testing.T
	ctx    context.Context
	cancel context.CancelFunc
	dir    string
	cfg    *fakeConfig
	topics *fakeTopics
	logs   *syncBuffer
	opts   RunOptions

	readyR *os.File
	readyW *os.File
	reader *bufio.Reader
	ticks  chan time.Time
	checks chan struct{}

	done    chan error
	started bool
	waited  bool
}

func newRunTest(t *testing.T, mutate ...func(*runTest)) *runTest {
	t.Helper()
	return newRunTestAt(t, socktest.Dir(t), mutate...)
}

func newRunTestAt(t *testing.T, dir string, mutate ...func(*runTest)) *runTest {
	t.Helper()
	cfg := newFakeConfig(dir)
	topics := newFakeTopics()
	logs := &syncBuffer{}
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	rt := &runTest{
		t:      t,
		ctx:    ctx,
		cancel: cancel,
		dir:    dir,
		cfg:    cfg,
		topics: topics,
		logs:   logs,
		readyR: r,
		readyW: w,
		reader: bufio.NewReader(r),
		ticks:  make(chan time.Time, 4),
		checks: make(chan struct{}, 4),
	}
	rt.opts = RunOptions{
		LogOutput:  logs,
		Ready:      w,
		Assemblers: []Assembler{},
		Deps: Deps{
			Config: cfg,
			Topics: topics,
			// A non-root euid keeps every run test on the user form unless a
			// test injects 0 for the system form. The local interface admits
			// only the same account, so the test client presents that uid.
			Geteuid:      func() int { return 1000 },
			ReadPeerCred: func(net.Conn) (Caller, error) { return Caller{UID: 1000}, nil },
		},
		checkTick:  rt.ticks,
		afterCheck: func() { rt.checks <- struct{}{} },
	}
	for _, m := range mutate {
		m(rt)
	}
	t.Cleanup(rt.stop)
	return rt
}

// socketOwner returns the uid of the file at path.
func socketOwner(t *testing.T, path string) uint32 {
	t.Helper()
	fi, err := os.Lstat(path)
	if err != nil {
		t.Fatalf("Lstat %s: %v", path, err)
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("Lstat %s: no owner information", path)
	}
	return st.Uid
}

func (rt *runTest) start() {
	rt.t.Helper()
	rt.started = true
	rt.done = make(chan error, 1)
	go func() { rt.done <- Run(rt.ctx, rt.opts) }()
}

func (rt *runTest) socketPath() string { return filepath.Join(rt.dir, "broker.sock") }

func (rt *runTest) readyLine() string {
	rt.t.Helper()
	if err := rt.readyR.SetReadDeadline(time.Now().Add(runWaitBound)); err != nil {
		rt.t.Fatalf("SetReadDeadline: %v", err)
	}
	line, err := rt.reader.ReadString('\n')
	if err != nil {
		rt.t.Fatalf("read readiness line: %v", err)
	}
	return line
}

func (rt *runTest) waitErr() error {
	rt.t.Helper()
	select {
	case err := <-rt.done:
		rt.waited = true
		return err
	case <-time.After(runWaitBound):
		rt.t.Fatal("Run did not return")
		return nil
	}
}

func (rt *runTest) stop() {
	rt.cancel()
	if rt.started && !rt.waited {
		select {
		case err := <-rt.done:
			_ = err
			rt.waited = true
		case <-time.After(runWaitBound):
			rt.t.Errorf("Run did not return after cancel")
		}
	}
	_ = rt.readyR.Close()
	_ = rt.readyW.Close()
}

func helloAt(t *testing.T, sock string, version uint32) (*localpb.HelloResponse, error) {
	t.Helper()
	cc, err := grpc.NewClient("unix://"+sock, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer func() { _ = cc.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	return localpb.NewLocalClient(cc).Hello(ctx, &localpb.HelloRequest{ProtocolVersion: version})
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func indexOf(list []string, want string) int {
	for i, s := range list {
		if s == want {
			return i
		}
	}
	return -1
}

func countString(list []string, want string) int {
	n := 0
	for _, s := range list {
		if s == want {
			n++
		}
	}
	return n
}

func logsHaveEvent(t *testing.T, raw string, event string) bool {
	t.Helper()
	for _, rec := range decodeLogLines(t, raw) {
		if rec["event"] == event {
			return true
		}
	}
	return false
}

// TestRunWritesOKAfterSocketBound checks that Run writes ok and closes the pipe
// after binding the socket.
func TestRunWritesOKAfterSocketBound(t *testing.T) {
	rt := newRunTest(t)
	rt.start()

	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q, want %q", got, "ok\n")
	}
	fi, err := os.Stat(rt.socketPath())
	if err != nil {
		t.Fatalf("stat broker.sock: %v", err)
	}
	if got := fi.Mode().Perm(); got != 0o600 {
		t.Errorf("socket mode = %o, want 600", got)
	}
	if _, err := helloAt(t, rt.socketPath(), localpb.ProtocolVersion); err != nil {
		t.Fatalf("Hello after ok: %v", err)
	}

	if err := rt.readyR.SetReadDeadline(time.Now().Add(eventTimeout)); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}
	if _, err := rt.reader.ReadString('\n'); !errors.Is(err, io.EOF) {
		t.Fatalf("read after ok = %v, want EOF (the pipe must be closed)", err)
	}
}

// TestRunSecondInstanceFails checks that a second Run on the same runtime
// directory fails with ErrAlreadyRunning and leaves the first serving.
func TestRunSecondInstanceFails(t *testing.T) {
	first := newRunTest(t)
	first.start()
	if got := first.readyLine(); got != "ok\n" {
		t.Fatalf("first readiness line = %q", got)
	}
	before, err := os.Stat(first.socketPath())
	if err != nil {
		t.Fatalf("stat broker.sock: %v", err)
	}

	second := newRunTestAt(t, first.dir, func(rt *runTest) {
		rt.opts.Listen = "127.0.0.1:17444"
	})
	second.start()
	err = second.waitErr()
	if !errors.Is(err, ErrAlreadyRunning) {
		t.Fatalf("second Run error = %v, want ErrAlreadyRunning", err)
	}
	if got := second.readyLine(); got != err.Error()+"\n" {
		t.Errorf("second readiness line = %q, want %q", got, err.Error()+"\n")
	}

	if _, err := helloAt(t, first.socketPath(), localpb.ProtocolVersion); err != nil {
		t.Fatalf("first Broker stopped serving: %v", err)
	}
	after, err := os.Stat(first.socketPath())
	if err != nil {
		t.Fatalf("stat broker.sock after second Run: %v", err)
	}
	if !os.SameFile(before, after) {
		t.Error("the second Run replaced the first instance's socket")
	}
}

// TestRunSentinels checks the sentinel error Run returns for runtime-directory
// and configuration failures.
func TestRunSentinels(t *testing.T) {
	t.Run("runtime dir", func(t *testing.T) {
		rt := newRunTest(t)
		rt.opts.Deps.Config = checkErrConfig{ConfigSource: rt.cfg, err: errors.New("permission denied")}
		rt.start()

		err := rt.waitErr()
		if !errors.Is(err, ErrRuntimeDir) {
			t.Fatalf("Run error = %v, want ErrRuntimeDir", err)
		}
		if got := rt.readyLine(); got != err.Error()+"\n" {
			t.Errorf("readiness line = %q, want %q", got, err.Error()+"\n")
		}
	})

	loadErr := func() error { return fmt.Errorf("%w: broker.listen: bad", config.ErrInvalidValue) }
	cases := []struct {
		name    string
		listen  string
		loadErr error
		want    error
	}{
		{name: "invalid listen", listen: "x", loadErr: loadErr(), want: ErrInvalidListen},
		{name: "listen error without override", listen: "", loadErr: loadErr(), want: ErrInvalidConfig},
		{name: "other load error", listen: "", loadErr: errors.New("yaml"), want: ErrInvalidConfig},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rt := newRunTest(t, func(rt *runTest) { rt.opts.Listen = tc.listen })
			rt.cfg.loadErr = tc.loadErr
			rt.start()

			err := rt.waitErr()
			if !errors.Is(err, tc.want) {
				t.Fatalf("Run error = %v, want %v", err, tc.want)
			}
			if got := rt.readyLine(); got != err.Error()+"\n" {
				t.Errorf("readiness line = %q, want %q", got, err.Error()+"\n")
			}
		})
	}
}

func swapAfterListen(hook func()) func() {
	prev := afterListen
	afterListen = hook
	return func() { afterListen = prev }
}

// waitForLocalSocketOrRunError waits for the socket to accept a connection,
// failing with Run's error when Run returns first.
func waitForLocalSocketOrRunError(t *testing.T, rt *runTest, sock string) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("unix", sock, 50*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return
		}
		select {
		case runErr := <-rt.done:
			rt.waited = true
			t.Fatalf("Run returned before the local socket answered: %v", runErr)
		default:
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("the local socket %s did not answer", sock)
}

// TestRunRebindsSocketRemovedAfterListen checks that a full startup recovers
// when the socket file is removed between ListenUnix and the chmod that
// follows it.
func TestRunRebindsSocketRemovedAfterListen(t *testing.T) {
	rt := newRunTest(t)
	sock := rt.socketPath()
	var removed atomic.Bool
	defer swapAfterListen(func() {
		if !removed.Swap(true) {
			_ = os.Remove(sock)
		}
	})()
	rt.start()

	waitForLocalSocketOrRunError(t, rt, sock)
	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q, want ok", got)
	}
	if !removed.Load() {
		t.Fatal("the test seam never removed the socket")
	}
	mode, _ := socketPerms(t, sock)
	if mode != 0o600 {
		t.Fatalf("socket mode = %04o, want 0600", mode)
	}
	if uid := socketOwner(t, sock); uid != uint32(os.Geteuid()) {
		t.Fatalf("socket owner = %d, want the binding process's %d", uid, os.Geteuid())
	}
	if !logsHaveEvent(t, rt.logs.String(), EvLocalSocketBindRetry) {
		t.Errorf("the log has no %s event", EvLocalSocketBindRetry)
	}
	if !logsHaveEvent(t, rt.logs.String(), EvLocalSocketRebound) {
		t.Errorf("the log has no %s event", EvLocalSocketRebound)
	}

	rt.cancel()
	if err := rt.waitErr(); err != nil {
		t.Fatalf("Run after cancel: %v", err)
	}
}

// TestRunListensBeforeOKAndStartsAfter checks that Run binds the link before
// writing ok and starts link after, and closes link before stopping components.
func TestRunListensBeforeOKAndStartsAfter(t *testing.T) {
	order := &orderLog{}
	runner := newFakeRunner(order)
	runner.started = make(chan struct{})
	rt := newRunTest(t, func(rt *runTest) {
		rt.cfg.setValue("broker.listen", config.Value{Kind: config.KindString, String: "127.0.0.1:17443"})
		rt.opts.Assemblers = []Assembler{&fakeAssembler{name: "link", fn: func(_ context.Context, _ ConfigSource, _ *Deps, asm *Assembly) ([]Component, error) {
			asm.Runner = runner
			return nil, nil
		}}}
		rt.opts.Components = []Component{&orderComponent{name: "C", order: order}}
		rt.opts.Ready = &orderedReady{w: rt.readyW, order: order}
	})
	rt.start()

	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q", got)
	}
	runner.waitStarted(t)
	want := []string{"C.Start", "Listen 127.0.0.1:17443", "ready ok", "Start"}
	if got := order.list(); !equalStrings(got, want) {
		t.Fatalf("startup order = %v, want %v", got, want)
	}

	rt.cancel()
	if err := rt.waitErr(); err != nil {
		t.Fatalf("Run error = %v, want nil", err)
	}
	got := order.list()
	closeIdx, stopIdx := indexOf(got, "Close"), indexOf(got, "C.Stop")
	if closeIdx < 0 || stopIdx < 0 {
		t.Fatalf("shutdown order = %v, want both Close and C.Stop", got)
	}
	if closeIdx > stopIdx {
		t.Errorf("shutdown order = %v, want link Close before C.Stop", got)
	}
}

// TestRunEmptyListenSkipsListen checks that an empty broker.listen skips the
// bind but still starts link.
func TestRunEmptyListenSkipsListen(t *testing.T) {
	order := &orderLog{}
	runner := newFakeRunner(order)
	runner.started = make(chan struct{})
	rt := newRunTest(t, func(rt *runTest) {
		rt.opts.Assemblers = []Assembler{&fakeAssembler{name: "link", fn: func(_ context.Context, _ ConfigSource, _ *Deps, asm *Assembly) ([]Component, error) {
			asm.Runner = runner
			return nil, nil
		}}}
	})
	rt.start()
	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q", got)
	}
	runner.waitStarted(t)

	got := order.list()
	for _, e := range got {
		if strings.HasPrefix(e, "Listen ") {
			t.Errorf("order = %v, want no Listen for an empty broker.listen", got)
		}
	}
	if indexOf(got, "Start") < 0 {
		t.Errorf("order = %v, want link Start", got)
	}
}

// TestRunListenFailure checks that a bind failure aborts startup, cleans up and
// releases the lock.
func TestRunListenFailure(t *testing.T) {
	order := &orderLog{}
	runner := newFakeRunner(order)
	runner.listenErr = errors.New("address already in use")
	rt := newRunTest(t, func(rt *runTest) {
		rt.cfg.setValue("broker.listen", config.Value{Kind: config.KindString, String: "127.0.0.1:17443"})
		rt.opts.Assemblers = []Assembler{&fakeAssembler{name: "link", fn: func(_ context.Context, _ ConfigSource, _ *Deps, asm *Assembly) ([]Component, error) {
			asm.Runner = runner
			return nil, nil
		}}}
		rt.opts.Components = []Component{&orderComponent{name: "C", order: order}}
	})
	rt.start()

	err := rt.waitErr()
	if !errors.Is(err, ErrListenUnavailable) {
		t.Fatalf("Run error = %v, want ErrListenUnavailable", err)
	}
	for _, want := range []string{"127.0.0.1:17443", "address already in use"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error = %q, want it to contain %q", err, want)
		}
	}
	if got := rt.readyLine(); got != err.Error()+"\n" {
		t.Errorf("readiness line = %q, want %q", got, err.Error()+"\n")
	}
	if _, statErr := os.Stat(rt.socketPath()); !os.IsNotExist(statErr) {
		t.Errorf("broker.sock exists after a listen failure")
	}
	if n := countString(order.list(), "C.Stop"); n != 1 {
		t.Errorf("C.Stop called %d times, want 1", n)
	}
	if indexOf(order.list(), "Close") < 0 {
		t.Errorf("order = %v, want link Close", order.list())
	}
	lock, lockErr := AcquireAccountLock(rt.cfg.AccountLock())
	if lockErr != nil {
		t.Fatalf("the lock was not released: %v", lockErr)
	}
	lock.Release()
}

// TestRunAssemblersRunAfterLoadBeforeNew checks that assemblers run after
// Config.Load and their Deps changes reach New.
func TestRunAssemblersRunAfterLoadBeforeNew(t *testing.T) {
	replacement := newFakeTopics()
	captured := make(chan *Broker, 1)
	sawLoad := false
	rt := newRunTest(t, func(rt *runTest) {
		rt.opts.Assemblers = []Assembler{&fakeAssembler{name: "swap", fn: func(_ context.Context, _ ConfigSource, deps *Deps, _ *Assembly) ([]Component, error) {
			sawLoad = len(rt.cfg.LoadCalls()) > 0
			deps.Topics = replacement
			return nil, nil
		}}}
		rt.opts.Components = []Component{&orderComponent{name: "C", order: &orderLog{}, captured: captured}}
	})
	rt.start()
	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q", got)
	}

	var b *Broker
	select {
	case b = <-captured:
	case <-time.After(eventTimeout):
		t.Fatal("the component Start was not called")
	}
	if !sawLoad {
		t.Error("the assembler ran before Config.Load")
	}
	if b.deps.Topics != replacement {
		t.Error("the assembler's Deps change did not reach New")
	}
}

// TestRunAssemblerOrderAndAssembly checks that assemblers run in order and
// share the Assembly, and that their components start in order and stop in
// reverse order.
func TestRunAssemblerOrderAndAssembly(t *testing.T) {
	order := &orderLog{}
	p := &pairing.Pairing{}
	secondSawSame := false
	asm1 := &fakeAssembler{name: "a1", fn: func(_ context.Context, _ ConfigSource, _ *Deps, asm *Assembly) ([]Component, error) {
		asm.Pairing = p
		order.add("a1")
		return []Component{&orderComponent{name: "X1", order: order}}, nil
	}}
	asm2 := &fakeAssembler{name: "a2", fn: func(_ context.Context, _ ConfigSource, _ *Deps, asm *Assembly) ([]Component, error) {
		secondSawSame = asm.Pairing == p
		order.add("a2")
		return []Component{&orderComponent{name: "X2", order: order}}, nil
	}}
	rt := newRunTest(t, func(rt *runTest) {
		rt.opts.Assemblers = []Assembler{asm1, asm2}
		rt.opts.Components = []Component{&orderComponent{name: "Y", order: order}}
	})
	rt.start()
	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q", got)
	}
	if !secondSawSame {
		t.Error("the second assembler did not see the first assembler's Assembly")
	}
	wantStart := []string{"a1", "a2", "X1.Start", "X2.Start", "Y.Start"}
	if got := order.list(); !equalStrings(got, wantStart) {
		t.Fatalf("startup order = %v, want %v", got, wantStart)
	}

	rt.cancel()
	if err := rt.waitErr(); err != nil {
		t.Fatalf("Run error = %v, want nil", err)
	}
	got := order.list()
	wantStop := []string{"Y.Stop", "X2.Stop", "X1.Stop"}
	if len(got) < len(wantStop) || !equalStrings(got[len(got)-len(wantStop):], wantStop) {
		t.Errorf("shutdown order = %v, want it to end with %v", got, wantStop)
	}
}

// TestRunAssemblerFailureStopsEarlier checks that an assembler failure stops
// earlier components and releases the lock.
func TestRunAssemblerFailureStopsEarlier(t *testing.T) {
	order := &orderLog{}
	asm1 := &fakeAssembler{name: "first", fn: func(context.Context, ConfigSource, *Deps, *Assembly) ([]Component, error) {
		return []Component{&orderComponent{name: "X", order: order}}, nil
	}}
	asm2 := &fakeAssembler{name: "second", fn: func(context.Context, ConfigSource, *Deps, *Assembly) ([]Component, error) {
		return nil, errors.New("open identity: permission denied")
	}}
	rt := newRunTest(t, func(rt *runTest) {
		rt.opts.Assemblers = []Assembler{asm1, asm2}
	})
	rt.start()

	err := rt.waitErr()
	if err == nil {
		t.Fatal("Run succeeded, want the assembler error")
	}
	for _, want := range []string{"second", "open identity: permission denied"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error = %q, want it to contain %q", err, want)
		}
	}
	if got := rt.readyLine(); got != err.Error()+"\n" {
		t.Errorf("readiness line = %q, want %q", got, err.Error()+"\n")
	}
	list := order.list()
	if n := countString(list, "X.Stop"); n != 1 {
		t.Errorf("X.Stop called %d times, want 1", n)
	}
	if indexOf(list, "X.Start") >= 0 {
		t.Errorf("order = %v, want X never started", list)
	}
	if _, statErr := os.Stat(rt.socketPath()); !os.IsNotExist(statErr) {
		t.Errorf("broker.sock exists after an assembler failure")
	}
	lock, lockErr := AcquireAccountLock(rt.cfg.AccountLock())
	if lockErr != nil {
		t.Fatalf("the lock was not released: %v", lockErr)
	}
	lock.Release()
}

// TestRunNilAssemblersUsesDefaults checks that a nil RunOptions.Assemblers
// selects the default assemblers.
func TestRunNilAssemblersUsesDefaults(t *testing.T) {
	rt := newRunTest(t, func(rt *runTest) { rt.opts.Assemblers = nil })
	rt.start()
	// The default peer assembler fails on the fake configuration, and the line
	// naming it proves Run used the defaults rather than starting with none.
	got := rt.readyLine()
	if !strings.HasPrefix(got, "pairing and link: ") {
		t.Fatalf("readiness line = %q, want the default assembler's failure", got)
	}
	if !strings.Contains(got, "loading identity and peer table") {
		t.Fatalf("readiness line = %q, want it to name loading identity and peer table", got)
	}
	rt.cancel()
	if err := rt.waitErr(); err == nil {
		t.Fatal("Run error = nil, want the default assembler's failure")
	}
}

// TestRunPassesLinkProtocolVersion checks that each assembler sees
// RunOptions.LinkProtocolVersion.
func TestRunPassesLinkProtocolVersion(t *testing.T) {
	for _, version := range []uint32{9, 0} {
		t.Run(fmt.Sprintf("version %d", version), func(t *testing.T) {
			seen := make(chan uint32, 2)
			mk := func(name string) Assembler {
				return &fakeAssembler{name: name, fn: func(_ context.Context, _ ConfigSource, _ *Deps, asm *Assembly) ([]Component, error) {
					seen <- asm.LinkProtocolVersion
					return nil, nil
				}}
			}
			rt := newRunTest(t, func(rt *runTest) {
				rt.opts.LinkProtocolVersion = version
				rt.opts.Assemblers = []Assembler{mk("a1"), mk("a2")}
			})
			rt.start()
			if got := rt.readyLine(); got != "ok\n" {
				t.Fatalf("readiness line = %q", got)
			}
			for i := 0; i < 2; i++ {
				select {
				case got := <-seen:
					if got != version {
						t.Errorf("assembler %d saw LinkProtocolVersion %d, want %d", i, got, version)
					}
				case <-time.After(eventTimeout):
					t.Fatal("an assembler did not run")
				}
			}
		})
	}
}

// TestRunComponentFailureReportsReason checks that a component start failure
// names the component and stops the started ones.
func TestRunComponentFailureReportsReason(t *testing.T) {
	order := &orderLog{}
	c1 := &orderComponent{name: "C1", order: order}
	c2 := &orderComponent{name: "C2", order: order, startErr: errors.New("boom")}
	rt := newRunTest(t, func(rt *runTest) {
		rt.opts.Components = []Component{c1, c2}
	})
	rt.start()

	err := rt.waitErr()
	if err == nil {
		t.Fatal("Run succeeded, want the component error")
	}
	for _, want := range []string{"C2", "boom"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error = %q, want it to contain %q", err, want)
		}
	}
	if got := rt.readyLine(); got != err.Error()+"\n" {
		t.Errorf("readiness line = %q, want %q", got, err.Error()+"\n")
	}
	list := order.list()
	if n := countString(list, "C1.Stop"); n != 1 {
		t.Errorf("C1.Stop called %d times, want 1", n)
	}
	if n := countString(list, "C2.Stop"); n != 1 {
		t.Errorf("C2.Stop called %d times, want 1", n)
	}
	if _, statErr := os.Stat(rt.socketPath()); !os.IsNotExist(statErr) {
		t.Errorf("broker.sock exists after a component failure")
	}
	lock, lockErr := AcquireAccountLock(rt.cfg.AccountLock())
	if lockErr != nil {
		t.Fatalf("the lock was not released: %v", lockErr)
	}
	lock.Release()
}

// TestRunPassesListenOverride checks that Run passes the listen override to Load
// in user mode.
func TestRunPassesListenOverride(t *testing.T) {
	rt := newRunTest(t, func(rt *runTest) { rt.opts.Listen = "127.0.0.1:0" })
	rt.start()
	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q", got)
	}

	calls := rt.cfg.LoadCalls()
	if len(calls) != 1 {
		t.Fatalf("Load called %d times, want 1", len(calls))
	}
	if calls[0].Mode != config.ModeUser {
		t.Errorf("Load mode = %v, want config.ModeUser", calls[0].Mode)
	}
	if calls[0].ListenOverride != "127.0.0.1:0" {
		t.Errorf("ListenOverride = %q, want %q", calls[0].ListenOverride, "127.0.0.1:0")
	}
}

// TestRunPostReadyAfterOK checks that AfterReady runs after the readiness write
// and link Start.
func TestRunPostReadyAfterOK(t *testing.T) {
	order := &orderLog{}
	runner := newFakeRunner(order)
	done := make(chan struct{})
	p := &orderComponent{name: "P", order: order, afterReady: true, afterReadyDone: done}
	rt := newRunTest(t, func(rt *runTest) {
		rt.opts.Assemblers = []Assembler{&fakeAssembler{name: "link", fn: func(_ context.Context, _ ConfigSource, _ *Deps, asm *Assembly) ([]Component, error) {
			asm.Runner = runner
			return nil, nil
		}}}
		rt.opts.Components = []Component{p}
		rt.opts.Ready = &orderedReady{w: rt.readyW, order: order}
	})
	rt.start()
	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q", got)
	}

	select {
	case <-done:
	case <-time.After(eventTimeout):
		t.Fatal("AfterReady was not called")
	}
	list := order.list()
	readyIdx := indexOf(list, "ready ok")
	startIdx := indexOf(list, "Start")
	afterIdx := indexOf(list, "P.AfterReady")
	if readyIdx < 0 || startIdx < 0 || afterIdx < 0 {
		t.Fatalf("order = %v, want ready ok, Start and P.AfterReady", list)
	}
	if readyIdx > afterIdx {
		t.Errorf("order = %v, want the readiness write before AfterReady", list)
	}
	if startIdx > afterIdx {
		t.Errorf("order = %v, want link Start before AfterReady", list)
	}
}

// TestRunRebindsMissingSocket checks that the periodic check rebinds a removed
// socket.
func TestRunRebindsMissingSocket(t *testing.T) {
	rt := newRunTest(t)
	rt.start()
	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q", got)
	}

	if err := os.Remove(rt.socketPath()); err != nil {
		t.Fatalf("remove broker.sock: %v", err)
	}
	rt.ticks <- time.Now()
	select {
	case <-rt.checks:
	case <-time.After(eventTimeout):
		t.Fatal("the periodic check did not run")
	}

	if _, err := helloAt(t, rt.socketPath(), localpb.ProtocolVersion); err != nil {
		t.Fatalf("Hello after rebind: %v", err)
	}
	if !logsHaveEvent(t, rt.logs.String(), EvLocalSocketRebound) {
		t.Errorf("the log has no %s event", EvLocalSocketRebound)
	}
}

// TestRunExitsWhenLockReplaced checks that Run returns ErrLockLost when the lock
// file is replaced.
func TestRunExitsWhenLockReplaced(t *testing.T) {
	rt := newRunTest(t)
	rt.start()
	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q", got)
	}

	lockPath := rt.cfg.AccountLock()
	if err := os.Remove(lockPath); err != nil {
		t.Fatalf("remove lock: %v", err)
	}
	if err := os.WriteFile(lockPath, []byte("replacement"), 0o600); err != nil {
		t.Fatalf("replace lock: %v", err)
	}
	rt.ticks <- time.Now()

	err := rt.waitErr()
	if !errors.Is(err, ErrLockLost) {
		t.Fatalf("Run error = %v, want ErrLockLost", err)
	}
	if _, statErr := os.Stat(rt.socketPath()); !os.IsNotExist(statErr) {
		t.Errorf("broker.sock exists after the lock was lost")
	}
}

// TestRunReplacesStaleSocket checks that Run replaces a leftover socket file.
func TestRunReplacesStaleSocket(t *testing.T) {
	rt := newRunTest(t)
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: rt.socketPath(), Net: "unix"})
	if err != nil {
		t.Fatalf("create stale socket: %v", err)
	}
	ln.SetUnlinkOnClose(false)
	if err := ln.Close(); err != nil {
		t.Fatalf("close stale socket: %v", err)
	}

	rt.start()
	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q", got)
	}
	if _, err := helloAt(t, rt.socketPath(), localpb.ProtocolVersion); err != nil {
		t.Fatalf("Hello after replacing the stale socket: %v", err)
	}
}

// TestRunShutdownOnCancel checks that cancelling Run removes the socket, keeps
// the lock file and closes the configuration once.
func TestRunShutdownOnCancel(t *testing.T) {
	rt := newRunTest(t)
	rt.start()
	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q", got)
	}

	rt.cancel()
	if err := rt.waitErr(); err != nil {
		t.Fatalf("Run error = %v, want nil", err)
	}
	if _, err := os.Stat(rt.socketPath()); !os.IsNotExist(err) {
		t.Errorf("broker.sock still exists after shutdown")
	}
	if _, err := os.Stat(rt.cfg.AccountLock()); err != nil {
		t.Errorf("the account lock file was removed: %v", err)
	}
	lock, err := AcquireAccountLock(rt.cfg.AccountLock())
	if err != nil {
		t.Fatalf("the lock is still held after shutdown: %v", err)
	}
	lock.Release()
	if got := rt.cfg.CloseCount(); got != 1 {
		t.Errorf("Config.Close called %d times, want 1", got)
	}
	if calls := rt.cfg.sourceCallOrder(); slices.Contains(calls, "FlushAudit") {
		t.Errorf("config calls = %v, want Run's shutdown to call no FlushAudit", calls)
	}
}

// TestRunLogIsJSON checks that the run log has one JSON object per line with
// broker_started and broker_stopping.
func TestRunLogIsJSON(t *testing.T) {
	rt := newRunTest(t, func(rt *runTest) { rt.opts.Version = "v9.9.9" })
	rt.start()
	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q", got)
	}
	rt.cancel()
	if err := rt.waitErr(); err != nil {
		t.Fatalf("Run error = %v, want nil", err)
	}

	records := decodeLogLines(t, rt.logs.String())
	var sawStarted, sawStopping bool
	for _, rec := range records {
		switch rec["event"] {
		case EvBrokerStarted:
			sawStarted = true
			if rec["version"] != "v9.9.9" {
				t.Errorf("broker_started version = %v, want v9.9.9", rec["version"])
			}
			if _, ok := rec["time"]; !ok {
				t.Errorf("broker_started has no time field: %v", rec)
			}
		case EvBrokerStopping:
			sawStopping = true
		}
	}
	if !sawStarted {
		t.Error("the log has no broker_started event")
	}
	if !sawStopping {
		t.Error("the log has no broker_stopping event")
	}
}

// TestRunLogFileDoesNotEngageForGivenOutput checks that a given LogOutput
// receives the events unchanged and rotates no file, even when PEERS_RUN_LOG
// names one, because that writer is not the process's standard error.
func TestRunLogFileDoesNotEngageForGivenOutput(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "broker.log")
	if err := os.WriteFile(logPath, nil, 0o600); err != nil {
		t.Fatalf("write run log: %v", err)
	}
	t.Setenv("PEERS_RUN_LOG", logPath)

	rt := newRunTest(t)
	rt.start()
	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q", got)
	}
	rt.cancel()
	if err := rt.waitErr(); err != nil {
		t.Fatalf("Run error = %v, want nil", err)
	}
	if !logsHaveEvent(t, rt.logs.String(), EvBrokerStarted) {
		t.Fatalf("the given LogOutput has no broker_started: %s", rt.logs.String())
	}
	if _, err := os.Stat(logPath + ".1"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a given LogOutput created the generation %s.1", logPath)
	}
}

// brokerRunLogChild marks the re-executed child of
// TestRunLogFileEngagesForNilOutput.
const brokerRunLogChild = "PEERS_RUNLOG_BROKER_CHILD"

// TestRunLogFileEngagesForNilOutput checks in a subprocess, where descriptor 2
// is a file, that Run with a nil LogOutput engages the rotating writer: a file
// already at the cap rotates when the first record is written. The in-process
// test above only exercises the inert case, because go test gives the process a
// pipe as standard error.
func TestRunLogFileEngagesForNilOutput(t *testing.T) {
	if os.Getenv(brokerRunLogChild) == "1" {
		captured := make(chan *Broker, 1)
		rt := newRunTest(t, func(rt *runTest) {
			rt.opts.LogOutput = nil
			rt.opts.Components = []Component{&orderComponent{name: "C", order: &orderLog{}, captured: captured}}
		})
		rt.start()
		if got := rt.readyLine(); got != "ok\n" {
			t.Fatalf("readiness line = %q, want ok", got)
		}
		var b *Broker
		select {
		case b = <-captured:
		case <-time.After(eventTimeout):
			t.Fatal("the component Start was not called")
		}
		b.Logger().Info("run-log-child-probe")
		rt.cancel()
		if err := rt.waitErr(); err != nil {
			t.Fatalf("Run after cancel: %v", err)
		}
		os.Exit(0)
	}

	logPath := filepath.Join(t.TempDir(), "broker.log")
	logFile, err := os.OpenFile(logPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o640)
	if err != nil {
		t.Fatalf("open run log: %v", err)
	}
	defer func() { _ = logFile.Close() }()
	// Start the child with the file already at the cap, so its first record
	// rotates the file launchd (here, the parent) created.
	if err := logFile.Truncate(10 << 20); err != nil {
		t.Fatalf("fill run log: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestRunLogFileEngagesForNilOutput$")
	cmd.Env = append(childRunLogEnvironment(), brokerRunLogChild+"=1", "PEERS_RUN_LOG="+logPath)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	if err := cmd.Run(); err != nil {
		t.Fatalf("child with a nil LogOutput failed: %v", err)
	}
	if _, err := os.Stat(logPath + ".1"); err != nil {
		t.Fatalf("the nil LogOutput did not engage the rotating writer: stat %s.1: %v", logPath, err)
	}
	data, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("read %s: %v", logPath, err)
	}
	if !bytes.Contains(data, []byte("run-log-child-probe")) && !bytes.Contains(data, []byte(EvBrokerStarted)) {
		t.Fatalf("the current file carries neither the child's record nor broker_started: %s", data)
	}
}

// childRunLogEnvironment drops the run-log variables the parent may carry so
// the child sees only the ones the test sets.
func childRunLogEnvironment() []string {
	var env []string
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "PEERS_RUN_LOG=") || strings.HasPrefix(kv, brokerRunLogChild+"=") {
			continue
		}
		env = append(env, kv)
	}
	return env
}

// TestRunLogLevelFollowsConfig checks that a log.level change takes effect.
func TestRunLogLevelFollowsConfig(t *testing.T) {
	captured := make(chan *Broker, 1)
	rt := newRunTest(t, func(rt *runTest) {
		rt.opts.Components = []Component{&orderComponent{name: "C", order: &orderLog{}, captured: captured}}
	})
	rt.start()
	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q", got)
	}

	var b *Broker
	select {
	case b = <-captured:
	case <-time.After(eventTimeout):
		t.Fatal("the component Start was not called")
	}
	rt.cfg.setValue("log.level", config.Value{Kind: config.KindString, String: "debug"})
	if !b.Logger().Enabled(context.Background(), slog.LevelDebug) {
		t.Error("a log.level change to debug did not take effect")
	}
}

// TestRunSetsDefaultLogger checks that Run installs its logger as the process
// default so other packages log through it.
func TestRunSetsDefaultLogger(t *testing.T) {
	previous := slog.Default()
	t.Cleanup(func() { slog.SetDefault(previous) })

	rt := newRunTest(t)
	rt.start()
	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q", got)
	}

	slog.Info("probe")
	rt.cancel()
	if err := rt.waitErr(); err != nil {
		t.Fatalf("Run error = %v, want nil", err)
	}
	if !logsHaveEvent(t, rt.logs.String(), "probe") {
		t.Fatalf("the process default logger did not write probe to LogOutput: %s", rt.logs.String())
	}
}

func diagnosticsLoadErr(rt *runTest) error {
	audit := filepath.Join(rt.dir, "audit.log")
	return &config.DataUnavailableError{
		Paths: config.PathSet{
			RuntimeDir: rt.dir,
			ConfigFile: filepath.Join(rt.dir, "config.yaml"),
			DataDir:    filepath.Join(rt.dir, "data"),
			AuditLog:   audit,
		},
		LocalSocketMode: "0666",
		Err:             fmt.Errorf("config: cannot open audit log %s: permission denied", audit),
	}
}

func waitForAnswer(t *testing.T, sock string) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("unix", sock, 50*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("the local socket %s did not answer", sock)
}

func localClient(t *testing.T, sock string) localpb.LocalClient {
	t.Helper()
	cc, err := grpc.NewClient("unix://"+sock, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	return localpb.NewLocalClient(cc)
}

func statusAt(t *testing.T, sock string) (*localpb.StatusResponse, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	return localClient(t, sock).Status(ctx, &localpb.StatusRequest{})
}

func waitForStatus(t *testing.T, sock string, check func(*localpb.StatusResponse) bool) *localpb.StatusResponse {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	var last error
	for time.Now().Before(deadline) {
		resp, err := statusAt(t, sock)
		if err == nil && check(resp) {
			return resp
		}
		last = err
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("status did not reach the expected state (last error: %v)", last)
	return nil
}

// TestRunDataUnavailableEntersDiagnosticsAndRecovers checks that an unavailable
// data directory enters diagnostics only and recovers on retry.
func TestRunDataUnavailableEntersDiagnosticsAndRecovers(t *testing.T) {
	rt := newRunTest(t, func(rt *runTest) {
		rt.opts.AllowDegraded = true
		rt.opts.Version = "1.2.3"
	})
	rt.cfg.setLoadErr(diagnosticsLoadErr(rt))
	rt.start()

	sock := rt.socketPath()
	waitForAnswer(t, sock)

	resp := waitForStatus(t, sock, func(s *localpb.StatusResponse) bool {
		return s.GetDegraded() != nil
	})
	if resp.GetDegraded().GetLevel() != localpb.DegradedLevel_DEGRADED_LEVEL_DIAGNOSTICS_ONLY {
		t.Fatalf("level = %v, want diagnostics_only", resp.GetDegraded().GetLevel())
	}
	if resp.GetCurrentVersion() != "1.2.3" {
		t.Errorf("current version = %q", resp.GetCurrentVersion())
	}
	if len(resp.GetAgents()) != 0 || len(resp.GetFingerprint()) != 0 || len(resp.GetAdvertisedAddresses()) != 0 {
		t.Errorf("diagnostics Status carried more than the version, fault and alias: %+v", resp)
	}
	if got := resp.GetAlias(); got != "" {
		t.Errorf("alias = %q, want empty when the configuration load failed", got)
	}

	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	_, err := localClient(t, sock).ListAgents(ctx, &localpb.ListAgentsRequest{})
	cancel()
	if detail := errorDetailOf(t, err); detail.GetCode() != localpb.ErrorCode_ERROR_CODE_BROKER_DEGRADED {
		t.Errorf("ListAgents code = %v, want broker_degraded", detail.GetCode())
	}

	rt.cfg.setLoadErr(nil)
	rt.ticks <- time.Now()
	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q, want ok", got)
	}
	waitForStatus(t, sock, func(s *localpb.StatusResponse) bool { return s.GetDegraded() == nil })

	ctx, cancel = context.WithTimeout(context.Background(), eventTimeout)
	_, err = localClient(t, sock).ListBrokers(ctx, &localpb.ListBrokersRequest{})
	cancel()
	if err != nil {
		t.Fatalf("ListBrokers after recovery: %v", err)
	}

	rt.cancel()
	if err := rt.waitErr(); err != nil {
		t.Fatalf("Run after cancel: %v", err)
	}
	lock, err := AcquireAccountLock(rt.cfg.AccountLock())
	if err != nil {
		t.Fatalf("the lock was not released: %v", err)
	}
	lock.Release()
}

func linkAssembler(runner LinkRunner) Assembler {
	return &fakeAssembler{name: "link", fn: func(_ context.Context, _ ConfigSource, _ *Deps, asm *Assembly) ([]Component, error) {
		asm.Runner = runner
		return nil, nil
	}}
}

// TestRunDiagnosticsToLocalOnlyToNormal checks that a fixed data directory and
// a bindable address carry a degraded run from diagnostics only through local
// only back to normal.
func TestRunDiagnosticsToLocalOnlyToNormal(t *testing.T) {
	runner := newFakeRunner(&orderLog{})
	runner.listenErr = errors.New("address already in use")
	rt := newRunTest(t, func(rt *runTest) {
		rt.opts.AllowDegraded = true
		rt.opts.Assemblers = []Assembler{linkAssembler(runner)}
	})
	rt.cfg.setValue("broker.listen", config.Value{Kind: config.KindString, String: "127.0.0.1:17443"})
	rt.cfg.setLoadErr(diagnosticsLoadErr(rt))
	rt.start()

	sock := rt.socketPath()
	waitForAnswer(t, sock)
	waitForStatus(t, sock, func(s *localpb.StatusResponse) bool { return s.GetDegraded() != nil })

	rt.cfg.setLoadErr(nil)
	rt.ticks <- time.Now()
	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q, want ok", got)
	}
	waitForStatus(t, sock, func(s *localpb.StatusResponse) bool {
		return s.GetDegraded() != nil &&
			s.GetDegraded().GetLevel() == localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY
	})

	waitSubscribed(t, rt.cfg, "broker.listen")
	runner.listenErr = nil
	rt.cfg.setValue("broker.listen", config.Value{Kind: config.KindString, String: "127.0.0.1:18000"})
	waitForStatus(t, sock, func(s *localpb.StatusResponse) bool { return s.GetDegraded() == nil })

	rt.cancel()
	if err := rt.waitErr(); err != nil {
		t.Fatalf("Run after cancel: %v", err)
	}
}

// TestRunListenFailureEntersLocalOnly checks that a listen bind failure with
// --allow-degraded enters local only and recovers after a broker.listen change.
func TestRunListenFailureEntersLocalOnly(t *testing.T) {
	runner := newFakeRunner(&orderLog{})
	runner.listenErr = errors.New("address already in use")
	rt := newRunTest(t, func(rt *runTest) {
		rt.opts.AllowDegraded = true
		rt.opts.Assemblers = []Assembler{linkAssembler(runner)}
	})
	rt.cfg.setValue("broker.listen", config.Value{Kind: config.KindString, String: "127.0.0.1:17443"})
	rt.start()

	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q, want ok on a local-only start", got)
	}
	sock := rt.socketPath()
	resp := waitForStatus(t, sock, func(s *localpb.StatusResponse) bool { return s.GetDegraded() != nil })
	if resp.GetDegraded().GetLevel() != localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY {
		t.Fatalf("level = %v, want local_only", resp.GetDegraded().GetLevel())
	}

	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	_, err := localClient(t, sock).CreatePairingKey(ctx, &localpb.CreatePairingKeyRequest{})
	cancel()
	if detail := errorDetailOf(t, err); detail.GetCode() != localpb.ErrorCode_ERROR_CODE_BROKER_DEGRADED {
		t.Errorf("CreatePairingKey code = %v, want broker_degraded", detail.GetCode())
	}

	waitSubscribed(t, rt.cfg, "broker.listen")
	runner.listenErr = nil
	rt.cfg.setValue("broker.listen", config.Value{Kind: config.KindString, String: "127.0.0.1:18000"})
	waitForStatus(t, sock, func(s *localpb.StatusResponse) bool { return s.GetDegraded() == nil })

	rt.cancel()
	if err := rt.waitErr(); err != nil {
		t.Fatalf("Run after cancel: %v", err)
	}
}

// TestRunDiagnosticsRetryKeepsRunningOnBadConfig checks that a diagnostics-only
// Broker stays up when the configuration becomes invalid on retry.
func TestRunDiagnosticsRetryKeepsRunningOnBadConfig(t *testing.T) {
	rt := newRunTest(t, func(rt *runTest) {
		rt.opts.AllowDegraded = true
	})
	rt.cfg.setLoadErr(diagnosticsLoadErr(rt))
	rt.start()

	sock := rt.socketPath()
	waitForAnswer(t, sock)
	waitForStatus(t, sock, func(s *localpb.StatusResponse) bool {
		return s.GetDegraded() != nil && strings.Contains(s.GetDegraded().GetReason(), "audit")
	})

	rt.cfg.setLoadErr(fmt.Errorf("%w: broker.listen: bad", config.ErrInvalidValue))
	rt.ticks <- time.Now()
	waitForStatus(t, sock, func(s *localpb.StatusResponse) bool {
		return s.GetDegraded() != nil && strings.Contains(s.GetDegraded().GetReason(), "broker.listen")
	})
	select {
	case err := <-rt.done:
		t.Fatalf("Run exited on an invalid retry configuration: %v", err)
	default:
	}

	rt.cfg.setLoadErr(nil)
	rt.ticks <- time.Now()
	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q, want ok", got)
	}
	waitForStatus(t, sock, func(s *localpb.StatusResponse) bool { return s.GetDegraded() == nil })

	rt.cancel()
	if err := rt.waitErr(); err != nil {
		t.Fatalf("Run after cancel: %v", err)
	}
}

// TestRunDataUnavailableWithoutAllowDegradedExits checks that a data-directory
// failure stays fatal without --allow-degraded.
func TestRunDataUnavailableWithoutAllowDegradedExits(t *testing.T) {
	rt := newRunTest(t)
	rt.cfg.setLoadErr(diagnosticsLoadErr(rt))
	rt.start()
	err := rt.waitErr()
	if !errors.Is(err, config.ErrDataUnavailable) {
		t.Fatalf("Run error = %v, want the data-unavailable class", err)
	}
	if !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("Run error = %v, want the configuration-failure shape", err)
	}
	lock, lockErr := AcquireAccountLock(rt.cfg.AccountLock())
	if lockErr != nil {
		t.Fatalf("the lock was not released: %v", lockErr)
	}
	lock.Release()
}

// TestRunAssemblerDataUnavailableDegrades checks that an assembler's
// data-directory failure becomes diagnostics only with the failing step named.
func TestRunAssemblerDataUnavailableDegrades(t *testing.T) {
	rt := newRunTest(t, func(rt *runTest) {
		rt.opts.AllowDegraded = true
		rt.opts.Assemblers = []Assembler{&fakeAssembler{name: "pairing", fn: func(_ context.Context, _ ConfigSource, _ *Deps, _ *Assembly) ([]Component, error) {
			return nil, wrapDataUnavailable(dataKindIdentity, errors.New("open identity.key: permission denied"))
		}}}
	})
	rt.start()
	sock := rt.socketPath()
	waitForAnswer(t, sock)
	resp := waitForStatus(t, sock, func(s *localpb.StatusResponse) bool {
		return s.GetDegraded() != nil &&
			s.GetDegraded().GetLevel() == localpb.DegradedLevel_DEGRADED_LEVEL_DIAGNOSTICS_ONLY &&
			s.GetDegraded().GetStep() == "identity"
	})
	if got := resp.GetAlias(); got != "hostA" {
		t.Errorf("alias = %q, want the alias captured after Load", got)
	}
	rt.cancel()
	if err := rt.waitErr(); err != nil {
		t.Fatalf("Run after cancel: %v", err)
	}
}

// TestRunDiagnosticsReentryClearsAlias checks that a retry that fails to load
// the configuration clears the alias captured by the attempt before it, so the
// diagnostics reply never shows an alias from a configuration that is no longer
// loaded.
func TestRunDiagnosticsReentryClearsAlias(t *testing.T) {
	var failIdentity atomic.Bool
	failIdentity.Store(true)
	rt := newRunTest(t, func(rt *runTest) {
		rt.opts.AllowDegraded = true
		rt.opts.Assemblers = []Assembler{&fakeAssembler{name: "pairing", fn: func(_ context.Context, _ ConfigSource, _ *Deps, _ *Assembly) ([]Component, error) {
			if failIdentity.Load() {
				return nil, wrapDataUnavailable(dataKindIdentity, errors.New("open identity.key: permission denied"))
			}
			return nil, nil
		}}}
	})
	rt.start()

	sock := rt.socketPath()
	waitForAnswer(t, sock)
	resp := waitForStatus(t, sock, func(s *localpb.StatusResponse) bool {
		return s.GetDegraded() != nil &&
			s.GetDegraded().GetLevel() == localpb.DegradedLevel_DEGRADED_LEVEL_DIAGNOSTICS_ONLY &&
			s.GetDegraded().GetStep() == "identity"
	})
	if got := resp.GetAlias(); got != "hostA" {
		t.Fatalf("alias before the retry = %q, want hostA", got)
	}

	rt.cfg.setLoadErr(fmt.Errorf("%w: broker.listen: bad", config.ErrInvalidValue))
	rt.ticks <- time.Now()
	resp = waitForStatus(t, sock, func(s *localpb.StatusResponse) bool {
		return s.GetDegraded() != nil && strings.Contains(s.GetDegraded().GetReason(), "broker.listen")
	})
	if got := resp.GetAlias(); got != "" {
		t.Errorf("alias after a retry that failed to load the configuration = %q, want empty", got)
	}

	rt.cancel()
	if err := rt.waitErr(); err != nil {
		t.Fatalf("Run after cancel: %v", err)
	}
}

// TestRunAssemblerNonDataFailureStaysFatal checks that an assembly failure not
// related to the data directory stays fatal with --allow-degraded.
func TestRunAssemblerNonDataFailureStaysFatal(t *testing.T) {
	rt := newRunTest(t, func(rt *runTest) {
		rt.opts.AllowDegraded = true
		rt.opts.Assemblers = []Assembler{&fakeAssembler{name: "pairing", fn: func(_ context.Context, _ ConfigSource, _ *Deps, _ *Assembly) ([]Component, error) {
			return nil, errors.New("wiring exploded")
		}}}
	})
	rt.start()
	err := rt.waitErr()
	if err == nil || !strings.Contains(err.Error(), "wiring exploded") {
		t.Fatalf("Run error = %v, want the assembly failure", err)
	}
	if errors.Is(err, config.ErrDataUnavailable) {
		t.Fatalf("a non-data failure was classified as data unavailable: %v", err)
	}
	lock, lockErr := AcquireAccountLock(rt.cfg.AccountLock())
	if lockErr != nil {
		t.Fatalf("the lock was not released: %v", lockErr)
	}
	lock.Release()
}

// TestRunBeforeLockFailureExitsWithAllowDegraded checks that a failure before
// the account lock exits even with --allow-degraded.
func TestRunBeforeLockFailureExitsWithAllowDegraded(t *testing.T) {
	rt := newRunTest(t, func(rt *runTest) {
		rt.opts.AllowDegraded = true
		rt.opts.Deps.Config = checkErrConfig{ConfigSource: rt.cfg, err: errors.New("permission denied")}
	})
	rt.start()
	if err := rt.waitErr(); !errors.Is(err, ErrRuntimeDir) {
		t.Fatalf("Run error = %v, want ErrRuntimeDir", err)
	}
}

// TestRunLowPortIsListenFailure checks that a refused low port is reported as a
// listen failure carrying ErrLowPortDenied.
func TestRunLowPortIsListenFailure(t *testing.T) {
	runner := newFakeRunner(&orderLog{})
	rt := newRunTest(t, func(rt *runTest) {
		rt.opts.Assemblers = []Assembler{linkAssembler(runner)}
	})
	rt.cfg.setValue("broker.listen", config.Value{Kind: config.KindString, String: "127.0.0.1:80"})
	rt.cfg.lowPortErr = config.ErrLowPortDenied
	rt.start()
	err := rt.waitErr()
	if !errors.Is(err, ErrListenUnavailable) {
		t.Fatalf("Run error = %v, want ErrListenUnavailable", err)
	}
	if !errors.Is(err, config.ErrLowPortDenied) {
		t.Fatalf("Run error = %v, want it to carry ErrLowPortDenied", err)
	}
	lock, lockErr := AcquireAccountLock(rt.cfg.AccountLock())
	if lockErr != nil {
		t.Fatalf("the lock was not released: %v", lockErr)
	}
	lock.Release()
}

// TestRunLowPortDegradesLocallyAndRecovers checks that a refused low port enters
// local only and recovers once the address is bindable.
func TestRunLowPortDegradesLocallyAndRecovers(t *testing.T) {
	runner := newFakeRunner(&orderLog{})
	rt := newRunTest(t, func(rt *runTest) {
		rt.opts.AllowDegraded = true
		rt.opts.Assemblers = []Assembler{linkAssembler(runner)}
	})
	rt.cfg.setValue("broker.listen", config.Value{Kind: config.KindString, String: "127.0.0.1:80"})
	rt.cfg.lowPortErr = config.ErrLowPortDenied
	rt.start()

	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q, want ok", got)
	}
	sock := rt.socketPath()
	waitForStatus(t, sock, func(s *localpb.StatusResponse) bool {
		return s.GetDegraded() != nil &&
			s.GetDegraded().GetLevel() == localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY
	})

	waitSubscribed(t, rt.cfg, "broker.listen")
	rt.cfg.lowPortErr = nil
	rt.cfg.setValue("broker.listen", config.Value{Kind: config.KindString, String: "127.0.0.1:18000"})
	waitForStatus(t, sock, func(s *localpb.StatusResponse) bool { return s.GetDegraded() == nil })

	rt.cancel()
	if err := rt.waitErr(); err != nil {
		t.Fatalf("Run after cancel: %v", err)
	}
}

// assertFatalStartup checks that Run exited fatally, bound no local socket and
// released the account lock.
func assertFatalStartup(t *testing.T, rt *runTest, want error) {
	t.Helper()
	err := rt.waitErr()
	if err == nil {
		t.Fatal("Run succeeded, want a fatal startup failure")
	}
	if want != nil && !errors.Is(err, want) {
		t.Fatalf("Run error = %v, want %v", err, want)
	}
	if _, statErr := os.Stat(rt.socketPath()); !os.IsNotExist(statErr) {
		t.Errorf("broker.sock exists, want no socket (stat error %v)", statErr)
	}
	lock, lockErr := AcquireAccountLock(rt.cfg.AccountLock())
	if lockErr != nil {
		t.Fatalf("the lock was not released: %v", lockErr)
	}
	lock.Release()
}

// TestRunConfigFailuresStayFatalWithAllowDegraded checks that a configuration
// that cannot be parsed or validated still exits with --allow-degraded.
func TestRunConfigFailuresStayFatalWithAllowDegraded(t *testing.T) {
	t.Run("parse error", func(t *testing.T) {
		rt := newRunTest(t, func(rt *runTest) { rt.opts.AllowDegraded = true })
		rt.cfg.setLoadErr(errors.New("config file parse error: yaml: line 1: did not find expected node content"))
		rt.start()
		assertFatalStartup(t, rt, ErrInvalidConfig)
	})
	t.Run("invalid value", func(t *testing.T) {
		rt := newRunTest(t, func(rt *runTest) { rt.opts.AllowDegraded = true })
		rt.cfg.setLoadErr(fmt.Errorf("%w: log.level: unknown level", config.ErrInvalidValue))
		rt.start()
		assertFatalStartup(t, rt, ErrInvalidConfig)
	})
}

// TestRunUnknownSocketGroupStaysFatalWithAllowDegraded checks that a system
// Broker exits when broker.local_socket_group names a group that does not exist.
func TestRunUnknownSocketGroupStaysFatalWithAllowDegraded(t *testing.T) {
	name := "peers-no-such-group-" + strconv.FormatInt(time.Now().UnixNano(), 10)
	rt := newRunTest(t, func(rt *runTest) {
		rt.opts.AllowDegraded = true
		rt.opts.Deps.Geteuid = func() int { return 0 }
		rt.cfg.setValue("broker.local_socket_group", config.Value{Kind: config.KindString, String: name})
		rt.cfg.setValue("broker.local_socket_mode", config.Value{Kind: config.KindString, String: "0660"})
	})
	rt.start()
	err := rt.waitErr()
	if err == nil || !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("Run error = %v, want ErrInvalidConfig", err)
	}
	if !strings.Contains(err.Error(), "broker.local_socket_group") {
		t.Fatalf("Run error = %v, want it to name broker.local_socket_group", err)
	}
	if _, statErr := os.Stat(rt.socketPath()); !os.IsNotExist(statErr) {
		t.Errorf("broker.sock exists, want no socket (stat error %v)", statErr)
	}
	lock, lockErr := AcquireAccountLock(rt.cfg.AccountLock())
	if lockErr != nil {
		t.Fatalf("the lock was not released: %v", lockErr)
	}
	lock.Release()
}

// TestRunDegradedReasonHidesConfigValues checks that a diagnostics-only retry
// failing on an invalid value reports the key and class, never the value.
func TestRunDegradedReasonHidesConfigValues(t *testing.T) {
	rt := newRunTest(t, func(rt *runTest) {
		rt.opts.AllowDegraded = true
	})
	rt.cfg.setLoadErr(diagnosticsLoadErr(rt))
	rt.start()

	sock := rt.socketPath()
	waitForAnswer(t, sock)
	waitForStatus(t, sock, func(s *localpb.StatusResponse) bool { return s.GetDegraded() != nil })

	rt.cfg.setLoadErr(fmt.Errorf("%w: broker.advertise: host %q contains an invalid character",
		config.ErrInvalidValue, "bad!host"))
	rt.ticks <- time.Now()
	resp := waitForStatus(t, sock, func(s *localpb.StatusResponse) bool {
		return s.GetDegraded() != nil && strings.Contains(s.GetDegraded().GetReason(), "broker.advertise")
	})
	if reason := resp.GetDegraded().GetReason(); strings.Contains(reason, "bad!host") {
		t.Fatalf("degraded reason %q contains the configured value", reason)
	}

	rt.cancel()
	if err := rt.waitErr(); err != nil {
		t.Fatalf("Run after cancel: %v", err)
	}
}

// recordRunner is a LinkRunner whose Listen blocks on request and records every
// address in order.
type recordRunner struct {
	mu     sync.Mutex
	calls  []string
	errs   map[string]error
	blocks map[string]chan struct{}
}

func newRecordRunner() *recordRunner {
	return &recordRunner{errs: make(map[string]error), blocks: make(map[string]chan struct{})}
}

func (r *recordRunner) Listen(address string) error {
	r.mu.Lock()
	r.calls = append(r.calls, address)
	err := r.errs[address]
	block := r.blocks[address]
	r.mu.Unlock()
	if block != nil {
		<-block
	}
	return err
}

func (r *recordRunner) Start() {}
func (r *recordRunner) Close() {}

func (r *recordRunner) setErr(address string, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.errs[address] = err
}

func (r *recordRunner) blockOn(address string) chan struct{} {
	ch := make(chan struct{})
	r.mu.Lock()
	defer r.mu.Unlock()
	r.blocks[address] = ch
	return ch
}

func (r *recordRunner) addresses() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.calls...)
}

func (r *recordRunner) waitCall(t *testing.T, n int, what string) string {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for time.Now().Before(deadline) {
		addresses := r.addresses()
		if len(addresses) > n {
			return addresses[n]
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s (calls: %v)", what, r.addresses())
	return ""
}

// TestRunLocalOnlyRecoveryReconcilesAddressChange checks that a broker.listen
// change that arrives while the retry of the original address is in progress is
// re-read on recovery, with the last bind at the new address.
func TestRunLocalOnlyRecoveryReconcilesAddressChange(t *testing.T) {
	const (
		addrA = "127.0.0.1:17443"
		addrB = "127.0.0.1:18000"
	)
	runner := newRecordRunner()
	runner.setErr(addrA, errors.New("address already in use"))
	rt := newRunTest(t, func(rt *runTest) {
		rt.opts.AllowDegraded = true
		rt.opts.Assemblers = []Assembler{linkAssembler(runner)}
	})
	rt.cfg.setValue("broker.listen", config.Value{Kind: config.KindString, String: addrA})
	rt.start()

	sock := rt.socketPath()
	waitForStatus(t, sock, func(s *localpb.StatusResponse) bool {
		return s.GetDegraded() != nil && strings.Contains(s.GetDegraded().GetReason(), addrA)
	})

	release := runner.blockOn(addrA)
	runner.setErr(addrA, nil)
	if got := runner.waitCall(t, 1, "the retry at the original address"); got != addrA {
		t.Fatalf("retry address = %q, want %q", got, addrA)
	}
	rt.cfg.setValue("broker.listen", config.Value{Kind: config.KindString, String: addrB})
	close(release)

	waitForStatus(t, sock, func(s *localpb.StatusResponse) bool { return s.GetDegraded() == nil })
	addresses := runner.addresses()
	if len(addresses) == 0 || addresses[len(addresses)-1] != addrB {
		t.Fatalf("bound addresses = %v, want the last bind at %s", addresses, addrB)
	}

	rt.cancel()
	if err := rt.waitErr(); err != nil {
		t.Fatalf("Run after cancel: %v", err)
	}
}

// TestRunLocalOnlyRecoveryCatchesChangeAfterUnsuppress checks that a
// broker.listen change delivered between lifting suppression and the final read
// is still bound.
func TestRunLocalOnlyRecoveryCatchesChangeAfterUnsuppress(t *testing.T) {
	const (
		addrA = "127.0.0.1:17443"
		addrB = "127.0.0.1:18000"
	)
	runner := newRecordRunner()
	runner.setErr(addrA, errors.New("address already in use"))
	rt := newRunTest(t, func(rt *runTest) {
		rt.opts.AllowDegraded = true
		rt.opts.Assemblers = []Assembler{linkAssembler(runner)}
		rt.opts.afterUnsuppress = func() {
			rt.cfg.setValueQuietly("broker.listen", config.Value{Kind: config.KindString, String: addrB})
		}
	})
	rt.cfg.setValue("broker.listen", config.Value{Kind: config.KindString, String: addrA})
	rt.start()

	sock := rt.socketPath()
	waitForStatus(t, sock, func(s *localpb.StatusResponse) bool {
		return s.GetDegraded() != nil && strings.Contains(s.GetDegraded().GetReason(), addrA)
	})

	runner.setErr(addrA, nil)
	rt.cfg.fireKey("broker.listen",
		config.Value{Kind: config.KindString, String: addrA},
		config.Value{Kind: config.KindString, String: addrA})

	waitForStatus(t, sock, func(s *localpb.StatusResponse) bool { return s.GetDegraded() == nil })
	addresses := runner.addresses()
	if len(addresses) == 0 || addresses[len(addresses)-1] != addrB {
		t.Fatalf("bound addresses = %v, want the quiet change at %s to be bound", addresses, addrB)
	}

	rt.cancel()
	if err := rt.waitErr(); err != nil {
		t.Fatalf("Run after cancel: %v", err)
	}
}

// TestRunRecoveryFailureNamesTheNewAddress checks that a rebind failure during
// recovery reports the address that failed and says the old listener still
// serves.
func TestRunRecoveryFailureNamesTheNewAddress(t *testing.T) {
	const (
		addrA = "127.0.0.1:17443"
		addrB = "127.0.0.1:18000"
	)
	runner := newRecordRunner()
	runner.setErr(addrA, errors.New("address already in use"))
	failures := make(chan [2]string, 4)
	rt := newRunTest(t, func(rt *runTest) {
		rt.opts.AllowDegraded = true
		rt.opts.Assemblers = []Assembler{linkAssembler(runner)}
		rt.opts.afterUnsuppress = func() {
			rt.cfg.setValueQuietly("broker.listen", config.Value{Kind: config.KindString, String: addrB})
		}
		rt.opts.afterListenFailure = func(addr, bound string) {
			failures <- [2]string{addr, bound}
		}
	})
	rt.cfg.setValue("broker.listen", config.Value{Kind: config.KindString, String: addrA})
	rt.start()

	sock := rt.socketPath()
	waitForStatus(t, sock, func(s *localpb.StatusResponse) bool {
		return s.GetDegraded() != nil && strings.Contains(s.GetDegraded().GetReason(), addrA)
	})

	runner.setErr(addrA, nil)
	runner.setErr(addrB, errors.New("permission denied"))
	rt.cfg.fireKey("broker.listen",
		config.Value{Kind: config.KindString, String: addrA},
		config.Value{Kind: config.KindString, String: addrA})

	deadline := time.After(eventTimeout)
	for {
		select {
		case got := <-failures:
			if got[1] != addrA {
				continue
			}
			if got[0] != addrB {
				t.Fatalf("failure reported address %q, want the new address %q", got[0], addrB)
			}
		case <-deadline:
			t.Fatal("the reconcile failure was not reported")
		}
		break
	}
	resp := waitForStatus(t, sock, func(s *localpb.StatusResponse) bool {
		return s.GetDegraded() != nil &&
			strings.Contains(s.GetDegraded().GetReason(), addrB) &&
			strings.Contains(s.GetDegraded().GetReason(), "permission denied")
	})
	reason := resp.GetDegraded().GetReason()
	if strings.Contains(reason, "listen address "+addrA+" is unavailable") {
		t.Fatalf("reason %q still names the old address as unavailable", reason)
	}
	if !strings.Contains(reason, "previous address "+addrA+" is still bound") {
		t.Fatalf("reason %q does not say the old listener still serves", reason)
	}

	rt.cancel()
	if err := rt.waitErr(); err != nil {
		t.Fatalf("Run after cancel: %v", err)
	}
}

// TestRunLocalOnlyReasonFollowsRetry checks that the reported reason follows a
// later bind failure at a different address or for a different reason.
func TestRunLocalOnlyReasonFollowsRetry(t *testing.T) {
	const (
		addrA = "127.0.0.1:17443"
		addrB = "127.0.0.1:18000"
	)
	runner := newRecordRunner()
	runner.setErr(addrA, errors.New("address already in use"))
	rt := newRunTest(t, func(rt *runTest) {
		rt.opts.AllowDegraded = true
		rt.opts.Assemblers = []Assembler{linkAssembler(runner)}
	})
	rt.cfg.setValue("broker.listen", config.Value{Kind: config.KindString, String: addrA})
	rt.start()

	sock := rt.socketPath()
	waitForStatus(t, sock, func(s *localpb.StatusResponse) bool {
		return s.GetDegraded() != nil && strings.Contains(s.GetDegraded().GetReason(), addrA)
	})

	runner.setErr(addrB, errors.New("permission denied"))
	rt.cfg.setValue("broker.listen", config.Value{Kind: config.KindString, String: addrB})
	waitForStatus(t, sock, func(s *localpb.StatusResponse) bool {
		return s.GetDegraded() != nil &&
			strings.Contains(s.GetDegraded().GetReason(), addrB) &&
			strings.Contains(s.GetDegraded().GetReason(), "permission denied")
	})

	rt.cancel()
	if err := rt.waitErr(); err != nil {
		t.Fatalf("Run after cancel: %v", err)
	}
}

// TestRunComponentStartFailureStopsAllComponents checks that a failing Start
// stops the failing component and every component not started yet.
func TestRunComponentStartFailureStopsAllComponents(t *testing.T) {
	order := &orderLog{}
	one := &orderComponent{name: "one", order: order}
	two := &orderComponent{name: "two", order: order, startErr: errors.New("boom")}
	three := &orderComponent{name: "three", order: order}
	rt := newRunTest(t, func(rt *runTest) {
		rt.opts.Components = []Component{one, two, three}
	})
	rt.start()

	err := rt.waitErr()
	if err == nil || !strings.Contains(err.Error(), "two") {
		t.Fatalf("Run error = %v, want the failing component", err)
	}
	entries := order.list()
	for _, want := range []string{"one.Stop", "two.Stop", "three.Stop"} {
		if !slices.Contains(entries, want) {
			t.Fatalf("startup order %v does not contain %s", entries, want)
		}
	}
}

// TestRunDiagnosticsRebindsRemovedSocket checks that the periodic socket check
// rebinds a removed socket while diagnostics only.
func TestRunDiagnosticsRebindsRemovedSocket(t *testing.T) {
	rt := newRunTest(t, func(rt *runTest) { rt.opts.AllowDegraded = true })
	rt.cfg.setLoadErr(diagnosticsLoadErr(rt))
	rt.start()

	sock := rt.socketPath()
	waitForAnswer(t, sock)
	if err := os.Remove(sock); err != nil {
		t.Fatalf("removing the socket: %v", err)
	}
	rt.ticks <- time.Now()
	waitForAnswer(t, sock)

	resp := waitForStatus(t, sock, func(s *localpb.StatusResponse) bool { return s.GetDegraded() != nil })
	if resp.GetDegraded().GetLevel() != localpb.DegradedLevel_DEGRADED_LEVEL_DIAGNOSTICS_ONLY {
		t.Fatalf("level = %v, want diagnostics_only", resp.GetDegraded().GetLevel())
	}

	rt.cancel()
	if err := rt.waitErr(); err != nil {
		t.Fatalf("Run after cancel: %v", err)
	}
}

// TestRunDiagnosticsRebindsSocketRemovedAfterListen checks that entering
// diagnostics only recovers when the socket file is removed between ListenUnix
// and the chmod that follows.
func TestRunDiagnosticsRebindsSocketRemovedAfterListen(t *testing.T) {
	rt := newRunTest(t, func(rt *runTest) { rt.opts.AllowDegraded = true })
	rt.cfg.setLoadErr(diagnosticsLoadErr(rt))
	sock := rt.socketPath()
	var removed atomic.Bool
	defer swapAfterListen(func() {
		if !removed.Swap(true) {
			_ = os.Remove(sock)
		}
	})()
	rt.start()

	waitForLocalSocketOrRunError(t, rt, sock)
	resp := waitForStatus(t, sock, func(s *localpb.StatusResponse) bool { return s.GetDegraded() != nil })
	if !removed.Load() {
		t.Fatal("the test seam never removed the socket")
	}
	mode, _ := socketPerms(t, sock)
	if mode != 0o600 {
		t.Fatalf("socket mode = %04o, want 0600", mode)
	}
	if uid := socketOwner(t, sock); uid != uint32(os.Geteuid()) {
		t.Fatalf("socket owner = %d, want the binding process's %d", uid, os.Geteuid())
	}
	if resp.GetDegraded().GetLevel() != localpb.DegradedLevel_DEGRADED_LEVEL_DIAGNOSTICS_ONLY {
		t.Fatalf("level = %v, want diagnostics_only", resp.GetDegraded().GetLevel())
	}

	rt.cancel()
	if err := rt.waitErr(); err != nil {
		t.Fatalf("Run after cancel: %v", err)
	}
}

// TestRunDiagnosticsReappliesSocketPermissions checks that a changed socket mode
// takes effect on the next retry while diagnostics only.
func TestRunDiagnosticsReappliesSocketPermissions(t *testing.T) {
	rt := newRunTest(t, func(rt *runTest) {
		rt.opts.AllowDegraded = true
		rt.opts.Deps.Geteuid = func() int { return 0 }
	})
	rt.cfg.setLoadErr(diagnosticsLoadErr(rt))
	rt.start()

	sock := rt.socketPath()
	waitForStatus(t, sock, func(s *localpb.StatusResponse) bool { return s.GetDegraded() != nil })
	if mode, _ := socketPerms(t, sock); mode != 0o666 {
		t.Fatalf("socket mode = %04o, want the configured 0666", mode)
	}

	de := diagnosticsLoadErr(rt).(*config.DataUnavailableError)
	de.LocalSocketMode = "0640"
	rt.cfg.setLoadErr(de)
	rt.ticks <- time.Now()
	waitForReg(t, "the socket mode to follow the retry configuration", func() bool {
		mode, _ := socketPerms(t, sock)
		return mode == 0o640
	})

	rt.cancel()
	if err := rt.waitErr(); err != nil {
		t.Fatalf("Run after cancel: %v", err)
	}
}

// TestRunDiagnosticsReasonChangeLogsUpdate checks that only the first entry
// writes degraded_entered and a later reason writes degraded_reason_changed.
func TestRunDiagnosticsReasonChangeLogsUpdate(t *testing.T) {
	rt := newRunTest(t, func(rt *runTest) { rt.opts.AllowDegraded = true })
	rt.cfg.setLoadErr(diagnosticsLoadErr(rt))
	rt.start()

	sock := rt.socketPath()
	waitForAnswer(t, sock)
	waitForStatus(t, sock, func(s *localpb.StatusResponse) bool {
		return s.GetDegraded() != nil && strings.Contains(s.GetDegraded().GetReason(), "audit")
	})

	rt.cfg.setLoadErr(fmt.Errorf("%w: broker.advertise: invalid", config.ErrInvalidValue))
	rt.ticks <- time.Now()
	waitForStatus(t, sock, func(s *localpb.StatusResponse) bool {
		return s.GetDegraded() != nil && strings.Contains(s.GetDegraded().GetReason(), "broker.advertise")
	})

	// The status reports the new reason before the log entry is written, so
	// wait for the entry.
	waitForReg(t, "the degraded_reason_changed entry", func() bool {
		return strings.Contains(rt.logs.String(), EvDegradedReasonChanged)
	})

	logs := rt.logs.String()
	if got := strings.Count(logs, EvDegradedEntered); got != 1 {
		t.Errorf("degraded_entered appears %d times, want 1", got)
	}
	if got := strings.Count(logs, EvDegradedReasonChanged); got != 1 {
		t.Errorf("degraded_reason_changed appears %d times, want 1", got)
	}
	if got := strings.Count(logs, EvStartupFailed); got != 1 {
		t.Errorf("startup_failed appears %d times, want only the first entry", got)
	}

	rt.cancel()
	if err := rt.waitErr(); err != nil {
		t.Fatalf("Run after cancel: %v", err)
	}
}

// TestRunDiagnosticsToLocalOnlyLogsFinalLevel checks that moving from
// diagnostics to local only writes no fieldless degraded_left and records the
// level that remains.
func TestRunDiagnosticsToLocalOnlyLogsFinalLevel(t *testing.T) {
	runner := newRecordRunner()
	runner.setErr("127.0.0.1:17443", errors.New("address already in use"))
	rt := newRunTest(t, func(rt *runTest) {
		rt.opts.AllowDegraded = true
		rt.opts.Assemblers = []Assembler{linkAssembler(runner)}
	})
	rt.cfg.setValue("broker.listen", config.Value{Kind: config.KindString, String: "127.0.0.1:17443"})
	rt.cfg.setLoadErr(diagnosticsLoadErr(rt))
	rt.start()

	sock := rt.socketPath()
	waitForAnswer(t, sock)
	waitForStatus(t, sock, func(s *localpb.StatusResponse) bool { return s.GetDegraded() != nil })

	rt.cfg.setLoadErr(nil)
	rt.ticks <- time.Now()
	waitForStatus(t, sock, func(s *localpb.StatusResponse) bool {
		return s.GetDegraded() != nil &&
			s.GetDegraded().GetLevel() == localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY
	})

	// The status reaches local only before the second entry is written, so
	// wait for it.
	waitForReg(t, "the local-only degraded_entered entry", func() bool {
		return strings.Count(rt.logs.String(), EvDegradedEntered) >= 2
	})

	logs := rt.logs.String()
	if strings.Contains(logs, EvDegradedLeft) {
		t.Errorf("degraded_left was written while local-only remains:\n%s", logs)
	}
	if got := strings.Count(logs, EvDegradedEntered); got != 2 {
		t.Errorf("degraded_entered appears %d times, want diagnostics then local only", got)
	}

	rt.cancel()
	if err := rt.waitErr(); err != nil {
		t.Fatalf("Run after cancel: %v", err)
	}
}

func waitSubscribed(t *testing.T, cfg *fakeConfig, key string) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for time.Now().Before(deadline) {
		cfg.mu.Lock()
		n := 0
		for _, k := range cfg.subscribedKeys {
			if k == key {
				n++
			}
		}
		cfg.mu.Unlock()
		if n > 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("no subscriber was registered for %s", key)
}

// TestRunRefusesWhenFallbackLockIsHeld checks that Run refuses to start when a
// Broker already holds the account lock at the fallback runtime directory.
func TestRunRefusesWhenFallbackLockIsHeld(t *testing.T) {
	base := t.TempDir()
	preferred := filepath.Join(base, "preferred")
	fallback := filepath.Join(base, "fallback")
	for _, dir := range []string{preferred, fallback} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatalf("mkdir %s: %v", dir, err)
		}
	}

	// The fallback Broker is running and holds its account lock.
	running, err := AcquireAccountLock(filepath.Join(fallback, "broker.lock"))
	if err != nil {
		t.Fatalf("AcquireAccountLock at the fallback: %v", err)
	}
	t.Cleanup(running.Release)

	rt := newRunTestAt(t, preferred, func(rt *runTest) {
		rt.cfg.lockCandidates = []string{
			filepath.Join(preferred, "broker.lock"),
			filepath.Join(fallback, "broker.lock"),
		}
	})
	rt.start()
	err = rt.waitErr()
	if !errors.Is(err, ErrAlreadyRunning) {
		t.Fatalf("Run error = %v, want ErrAlreadyRunning", err)
	}
	if !strings.Contains(err.Error(), "account lock") {
		t.Errorf("Run error = %q, want it to name the account lock", err)
	}
	if got := rt.readyLine(); got != err.Error()+"\n" {
		t.Errorf("readiness line = %q, want %q", got, err.Error()+"\n")
	}
}

// TestCheckTicksReturnsStoppableTicker checks that an injected channel comes
// back with a nil ticker while a real ticker comes back non-nil and stoppable.
func TestCheckTicksReturnsStoppableTicker(t *testing.T) {
	injected := make(chan time.Time)
	tick, ticker := checkTicks(injected)
	if tick != injected {
		t.Fatalf("checkTicks(injected) channel = %v, want the injected channel", tick)
	}
	if ticker != nil {
		t.Fatalf("checkTicks(injected) ticker = %v, want nil", ticker)
	}

	tick, ticker = checkTicks(nil)
	if ticker == nil {
		t.Fatal("checkTicks(nil) ticker = nil; Run cannot stop the real ticker, so it leaks")
	}
	if tick != ticker.C {
		t.Fatalf("checkTicks(nil) channel = %v, want the ticker's own channel %v", tick, ticker.C)
	}
	// Stop is what Run defers; it must be callable on the returned ticker.
	ticker.Stop()
}

// TestRunSetsListenOverride checks that Run copies RunOptions.Listen into
// Deps.ListenOverride after Load.
func TestRunSetsListenOverride(t *testing.T) {
	cases := []struct {
		name   string
		listen string
	}{
		{name: "given", listen: "127.0.0.1:0"},
		{name: "empty", listen: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			seen := make(chan string, 1)
			rt := newRunTest(t, func(rt *runTest) {
				rt.opts.Listen = tc.listen
				rt.opts.Assemblers = []Assembler{&fakeAssembler{name: "capture", fn: func(_ context.Context, _ ConfigSource, deps *Deps, _ *Assembly) ([]Component, error) {
					seen <- deps.ListenOverride
					return nil, nil
				}}}
			})
			rt.start()
			if got := rt.readyLine(); got != "ok\n" {
				t.Fatalf("readiness line = %q", got)
			}

			select {
			case got := <-seen:
				if got != tc.listen {
					t.Errorf("Deps.ListenOverride = %q, want %q", got, tc.listen)
				}
			default:
				t.Fatal("the assembler did not see the Deps")
			}
		})
	}
}

// listenOnceRunner is both the link a configuration change reaches and the
// LinkRunner Run drives; afterBind and onClose place a change at a precise point.
type listenOnceRunner struct {
	mu        sync.Mutex
	bound     []string
	listened  map[string]bool
	closed    bool
	afterBind func()
	onClose   func()
}

func (r *listenOnceRunner) Listen(address string) error {
	r.mu.Lock()
	r.bound = append(r.bound, address)
	if r.closed {
		r.mu.Unlock()
		return link.ErrClosed
	}
	if r.listened[address] {
		r.mu.Unlock()
		return fmt.Errorf("listen tcp %s: %w", address, syscall.EADDRINUSE)
	}
	if r.listened == nil {
		r.listened = make(map[string]bool)
	}
	r.listened[address] = true
	hook := r.afterBind
	r.afterBind = nil
	r.mu.Unlock()
	if hook != nil {
		hook()
	}
	return nil
}

func (r *listenOnceRunner) binds() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.bound...)
}

func (*listenOnceRunner) Start() {}

func (r *listenOnceRunner) Close() {
	r.mu.Lock()
	r.closed = true
	hook := r.onClose
	r.mu.Unlock()
	if hook != nil {
		hook()
	}
}

func (*listenOnceRunner) AnnounceAlias()     {}
func (*listenOnceRunner) AnnounceAddresses() {}
func (*listenOnceRunner) Reissue()           {}

type listenChangeComponent struct {
	cfg *fakeConfig
}

func (*listenChangeComponent) Name() string { return "listen-change" }

func (c *listenChangeComponent) Start(context.Context, *Broker) error {
	c.cfg.setValue("broker.listen", config.Value{Kind: config.KindString, String: "127.0.0.1:17444"})
	return nil
}

func (*listenChangeComponent) Stop() {}

// TestRunListenChangeBeforeReadyDoesNotBindTwice checks that a broker.listen
// change delivered before Run's startup bind is not bound twice.
func TestRunListenChangeBeforeReadyDoesNotBindTwice(t *testing.T) {
	runner := &listenOnceRunner{}
	rt := newRunTest(t, func(rt *runTest) {
		rt.cfg.setValue("broker.listen", config.Value{Kind: config.KindString, String: "127.0.0.1:17443"})
		rt.opts.Assemblers = []Assembler{&fakeAssembler{name: "link", fn: func(_ context.Context, _ ConfigSource, _ *Deps, asm *Assembly) ([]Component, error) {
			asm.Runner = runner
			return nil, nil
		}}}
		rt.opts.Components = []Component{
			&configComponent{cfg: rt.cfg, link: runner, cards: runner},
			&listenChangeComponent{cfg: rt.cfg},
		}
	})
	rt.start()

	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q, want %q", got, "ok\n")
	}
	if got, want := runner.binds(), []string{"127.0.0.1:17444"}; !equalStrings(got, want) {
		t.Fatalf("Listen addresses = %v, want %v", got, want)
	}
}

// readyBarrier runs AfterReady after the config component, so a test can observe
// the binds it produced.
type readyBarrier struct{ done chan struct{} }

func (*readyBarrier) Name() string { return "ready-barrier" }

func (*readyBarrier) Start(context.Context, *Broker) error { return nil }

func (*readyBarrier) Stop() {}

func (b *readyBarrier) AfterReady(context.Context) error {
	close(b.done)
	return nil
}

// asyncListenConfig delivers broker.listen notifications from a goroutine after
// release.
type asyncListenConfig struct {
	*fakeConfig
	release chan struct{}
	done    chan struct{}
}

func (c *asyncListenConfig) Subscribe(key string, onChange func(old, new config.Value)) {
	if key != "broker.listen" {
		c.fakeConfig.Subscribe(key, onChange)
		return
	}
	c.fakeConfig.Subscribe(key, func(old, new config.Value) {
		go func() {
			<-c.release
			onChange(old, new)
			close(c.done)
		}()
	})
}

func waitBarrier(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(eventTimeout):
		t.Fatal("the config component's AfterReady did not run")
	}
}

// TestRunListenChangeDuringStartupIsReboundAfterReady checks that a change
// arriving before the config component is ready is applied in AfterReady.
func TestRunListenChangeDuringStartupIsReboundAfterReady(t *testing.T) {
	const (
		startup = "127.0.0.1:17443"
		changed = "127.0.0.1:17444"
	)
	runner := &listenOnceRunner{}
	ready := make(chan struct{})
	rt := newRunTest(t, func(rt *runTest) {
		rt.cfg.setValue("broker.listen", config.Value{Kind: config.KindString, String: startup})
		runner.afterBind = func() {
			rt.cfg.setValue("broker.listen", config.Value{Kind: config.KindString, String: changed})
		}
		rt.opts.Assemblers = []Assembler{&fakeAssembler{name: "link", fn: func(_ context.Context, _ ConfigSource, _ *Deps, asm *Assembly) ([]Component, error) {
			asm.Runner = runner
			return nil, nil
		}}}
		rt.opts.Components = []Component{
			&configComponent{cfg: rt.cfg, link: runner, cards: runner},
			&readyBarrier{done: ready},
		}
	})
	rt.start()

	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q, want %q", got, "ok\n")
	}
	waitBarrier(t, ready)

	binds := runner.binds()
	if len(binds) == 0 || binds[len(binds)-1] != changed {
		t.Fatalf("Listen addresses = %v, want the last one %q", binds, changed)
	}
}

// TestRunLateListenNotificationDoesNotRebindTwice checks that a late notification
// for an already bound address does not rebind or log an error.
func TestRunLateListenNotificationDoesNotRebindTwice(t *testing.T) {
	const (
		startup = "127.0.0.1:17443"
		changed = "127.0.0.1:17444"
	)
	runner := &listenOnceRunner{}
	ready := make(chan struct{})
	var async *asyncListenConfig
	rt := newRunTest(t, func(rt *runTest) {
		async = &asyncListenConfig{fakeConfig: rt.cfg, release: make(chan struct{}), done: make(chan struct{})}
		rt.opts.Deps.Config = async
		rt.cfg.setValue("broker.listen", config.Value{Kind: config.KindString, String: startup})
		runner.afterBind = func() {
			async.setValue("broker.listen", config.Value{Kind: config.KindString, String: changed})
		}
		rt.opts.Assemblers = []Assembler{&fakeAssembler{name: "link", fn: func(_ context.Context, _ ConfigSource, _ *Deps, asm *Assembly) ([]Component, error) {
			asm.Runner = runner
			return nil, nil
		}}}
		rt.opts.Components = []Component{
			&configComponent{cfg: async, link: runner, cards: runner},
			&readyBarrier{done: ready},
		}
	})
	rt.start()

	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q, want %q", got, "ok\n")
	}
	waitBarrier(t, ready)

	if got, want := runner.binds(), []string{startup, changed}; !equalStrings(got, want) {
		t.Fatalf("Listen addresses = %v, want %v", got, want)
	}

	close(async.release)
	select {
	case <-async.done:
	case <-time.After(eventTimeout):
		t.Fatal("the late notification was not delivered")
	}

	for _, rec := range decodeLogLines(t, rt.logs.String()) {
		if rec["event"] == "listen_rebind_failed" && rec["level"] == "ERROR" {
			t.Errorf("late notification logged an error-level listen_rebind_failed: %v", rec)
		}
	}
}

// TestRunListenChangeDuringShutdownLogsNoError checks that a change during
// shutdown logs ErrClosed at debug, not as an error.
func TestRunListenChangeDuringShutdownLogsNoError(t *testing.T) {
	const (
		startup = "127.0.0.1:17443"
		changed = "127.0.0.1:17444"
	)
	runner := &listenOnceRunner{}
	ready := make(chan struct{})
	rt := newRunTest(t, func(rt *runTest) {
		rt.cfg.setValue("broker.listen", config.Value{Kind: config.KindString, String: startup})
		rt.cfg.setValue("log.level", config.Value{Kind: config.KindString, String: "debug"})
		runner.onClose = func() {
			rt.cfg.setValue("broker.listen", config.Value{Kind: config.KindString, String: changed})
		}
		rt.opts.Assemblers = []Assembler{&fakeAssembler{name: "link", fn: func(_ context.Context, _ ConfigSource, _ *Deps, asm *Assembly) ([]Component, error) {
			asm.Runner = runner
			return nil, nil
		}}}
		rt.opts.Components = []Component{
			&configComponent{cfg: rt.cfg, link: runner, cards: runner},
			&readyBarrier{done: ready},
		}
	})
	rt.start()

	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q, want %q", got, "ok\n")
	}
	waitBarrier(t, ready)

	rt.cancel()
	if err := rt.waitErr(); err != nil {
		t.Fatalf("Run error = %v, want nil", err)
	}

	var sawDebug bool
	for _, rec := range decodeLogLines(t, rt.logs.String()) {
		if rec["event"] != "listen_rebind_failed" {
			continue
		}
		if rec["level"] == "ERROR" {
			t.Errorf("shutdown change logged an error-level listen_rebind_failed: %v", rec)
		}
		if rec["level"] == "DEBUG" {
			sawDebug = true
		}
	}
	if !sawDebug {
		t.Error("the shutdown change did not log a debug-level listen_rebind_failed")
	}
}

// waitingRunner is a LinkRunner whose Close waits for a frame handler, bounded
// by closeWait.
type waitingRunner struct {
	order       *orderLog
	handlerDone <-chan struct{}
}

// closeWait is the package fallback, so a stuck shutdown fails the
// elapsed-time assertion instead of hanging.
const closeWait = eventTimeout

func (*waitingRunner) Listen(string) error { return nil }
func (r *waitingRunner) Start()            { r.order.add("Start") }
func (r *waitingRunner) Close() {
	r.order.add("Close")
	select {
	case <-r.handlerDone:
	case <-time.After(closeWait):
		r.order.add("CloseTimedOut")
	}
}

// TestRunShutdownStopsBlockedDelivery checks that shutdown returns without
// waiting for a delivery handler blocked in a hand-off that gets no report.
func TestRunShutdownStopsBlockedDelivery(t *testing.T) {
	peer := fakenetPeer(20)
	sender := remoteMember{Name: "api-worker", Ref: "1a2b3c"}
	topics := &deliveryTopics{
		local:  make(map[string][]string),
		remote: map[peerID][]deliveryRemoteEntry{peer: {{Member: sender, Topics: []string{"t1"}}}},
	}
	peers := &deliveryPeers{
		aliases:   map[string]peerID{},
		effective: map[peerID]string{peer: "hostA"},
	}
	settings := newFakeSettings(sendSettings{
		RequestTimeout: time.Hour,
		InboxBackoff:   time.Millisecond,
		InboxTimeout:   time.Hour,
		DedupeWindow:   time.Minute,
		InboxRetries:   0,
	}, "hostA")

	agents := &agentTableAdapter{}
	d := newDelivery(deliveryDeps{
		Agents:   agents,
		Topics:   topics,
		Peers:    peers,
		Link:     newFakeNet(t).end(fakenetPeer(10)),
		Settings: settings,
		Log:      quietLogger(),
	})

	handlerDone := make(chan struct{})
	runner := &waitingRunner{order: &orderLog{}, handlerDone: handlerDone}
	rt := newRunTest(t, func(rt *runTest) {
		rt.opts.Assemblers = []Assembler{&fakeAssembler{
			name: "delivery-test",
			fn: func(_ context.Context, _ ConfigSource, deps *Deps, asm *Assembly) ([]Component, error) {
				deps.Delivery = d
				asm.Runner = runner
				return []Component{&deliveryComponent{agents: agents, inbound: d.inbound}}, nil
			},
		}}
	})
	rt.start()
	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q, want %q", got, "ok\n")
	}

	client := dialRunLocal(t, rt.socketPath())
	stream := startAgentRegistration(t, client, &localpb.Registration{Name: "frontend", StableId: "target-1"})
	targetID := stream.complete(eventTimeout).GetAgentId()
	topics.local[targetID] = []string{"t1"}

	frame, err := encodeDeliverRequest(deliverRequest{
		MessageID:  receiveMsgID,
		SenderName: sender.Name,
		SenderRef:  sender.Ref,
		TargetName: "frontend",
		TargetRef:  targetID[:6],
		Remaining:  time.Hour,
		Text:       "hello",
	})
	if err != nil {
		t.Fatalf("encodeDeliverRequest: %v", err)
	}

	replies := make(chan link.Frame, 1)
	go func() {
		replies <- d.handleDeliver(context.Background(), peer, frame)
		close(handlerDone)
	}()
	// The attempt must be handed and unanswered before shutdown, so it settles
	// as uncertain rather than not written.
	stream.delivery(eventTimeout)

	rt.cancel()
	done := make(chan error, 1)
	go func() { done <- rt.waitErr() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run error = %v, want nil", err)
		}
	case <-time.After(eventTimeout):
		t.Fatal("Run did not return after cancel: shutdown waited for the hand-off")
	}

	// A cancelled attempt does not prove nothing reached the adapter, so the
	// request must report delivery_unknown.
	select {
	case reply := <-replies:
		wantReceiveError(t, reply, localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN, "Delivery unknown:")
	case <-time.After(eventTimeout):
		t.Fatal("the delivery handler did not return after shutdown")
	}
}

func dialRunLocal(t *testing.T, sock string) localpb.LocalClient {
	t.Helper()
	cc, err := grpc.NewClient("unix://"+sock, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	return localpb.NewLocalClient(cc)
}

// TestRunShutdownWaitsForRegisterAgentHandlers checks that Run returns only
// after an in-flight RegisterAgent handler has removed its agent from the table.
func TestRunShutdownWaitsForRegisterAgentHandlers(t *testing.T) {
	captured := make(chan *Broker, 1)
	rt := newRunTest(t, func(rt *runTest) {
		rt.opts.Components = []Component{&orderComponent{
			name:     "capture",
			order:    &orderLog{},
			captured: captured,
		}}
	})
	rt.start()
	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q, want %q", got, "ok\n")
	}

	var b *Broker
	select {
	case b = <-captured:
	case <-time.After(eventTimeout):
		t.Fatal("the component never received the Broker")
	}

	client := dialRunLocal(t, rt.socketPath())
	stream := startAgentRegistration(t, client, &localpb.Registration{Name: "frontend", StableId: "target-1"})
	targetID := AgentID(stream.complete(eventTimeout).GetAgentId())

	// Keep the handler in flight after it removes the agent: the unregistration
	// hook runs outside the lock, so only WaitForHandlers can keep Run waiting.
	removed := make(chan struct{})
	release := make(chan struct{})
	var once, releaseOnce sync.Once
	releaseHandler := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseHandler()
	b.onUnregister(func(id AgentID) {
		if id != targetID {
			return
		}
		once.Do(func() { close(removed) })
		<-release
	})

	rt.cancel()
	select {
	case <-removed:
	case <-time.After(eventTimeout):
		t.Fatal("the RegisterAgent handler did not remove its agent")
	}
	select {
	case err := <-rt.done:
		rt.waited = true
		t.Fatalf("Run returned while the RegisterAgent handler was still in flight: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	releaseHandler()

	var err error
	select {
	case err = <-rt.done:
		rt.waited = true
	case <-time.After(eventTimeout):
		t.Fatal("Run did not return after the handler finished")
	}
	if err != nil {
		t.Fatalf("Run error = %v, want nil", err)
	}

	b.mu.Lock()
	_, alive := b.agents[targetID]
	count := len(b.agents)
	b.mu.Unlock()
	if alive || count != 0 {
		t.Fatalf("agents after Run returned = %d, target present = %v; want the handler's removal complete", count, alive)
	}
	_ = stream.closeErr(eventTimeout)
}

// TestRunLogsRuntimeDirFallback checks that the run log names the taken runtime
// directory, its owner and the fallback path.
func TestRunLogsRuntimeDirFallback(t *testing.T) {
	rt := newRunTest(t, func(rt *runTest) {
		rt.cfg.runtimeFallback = &config.RuntimeDirFallback{
			TakenPath: "/tmp/peers-1000",
			OwnerUID:  1001,
		}
	})
	rt.start()
	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q", got)
	}

	logs := rt.logs.String()
	for _, want := range []string{EvRuntimeDirFallback, `"taken":"/tmp/peers-1000"`, `"owner_uid":1001`, `"path":"` + rt.dir + `"`} {
		if !strings.Contains(logs, want) {
			t.Errorf("logs = %q, want it to contain %q", logs, want)
		}
	}
}

type recordingAssembler struct {
	seen chan uint32
}

var _ Assembler = (*recordingAssembler)(nil)

func (a *recordingAssembler) Name() string { return "rec" }

func (a *recordingAssembler) Assemble(_ context.Context, _ ConfigSource, _ *Deps, asm *Assembly) ([]Component, error) {
	a.seen <- asm.LinkProtocolVersion
	return nil, nil
}

// TestRunPassesProtocolVersions checks that Run passes the local protocol
// version to Hello and the link protocol version to the assemblers.
func TestRunPassesProtocolVersions(t *testing.T) {
	rec := &recordingAssembler{seen: make(chan uint32, 1)}
	rt := newRunTest(t, func(rt *runTest) {
		rt.opts.LocalProtocolVersion = 3
		rt.opts.LinkProtocolVersion = 4
		rt.opts.Assemblers = []Assembler{rec}
	})
	rt.start()

	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q, want %q", got, "ok\n")
	}
	select {
	case got := <-rec.seen:
		if got != 4 {
			t.Fatalf("assembler saw LinkProtocolVersion %d, want 4", got)
		}
	case <-time.After(eventTimeout):
		t.Fatal("the assembler did not run")
	}

	resp, err := helloAt(t, rt.socketPath(), 3)
	if err != nil {
		t.Fatalf("Hello{3}: %v", err)
	}
	if got := resp.GetProtocolVersion(); got != 3 {
		t.Fatalf("Hello{3} answered version %d, want 3", got)
	}

	_, err = helloAt(t, rt.socketPath(), localpb.ProtocolVersion)
	wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_VERSION_MISMATCH)
}

// TestPeriodicCheckRefreshesRuntimeTimestamps checks that a periodic check
// refreshes the timestamps of the account lock, the runtime directory and the
// local socket.
func TestPeriodicCheckRefreshesRuntimeTimestamps(t *testing.T) {
	rt := newRunTest(t)
	rt.start()
	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q", got)
	}

	targets := []string{
		rt.cfg.lockPath,
		rt.dir,
		rt.socketPath(),
	}
	old := time.Now().Add(-30 * 24 * time.Hour)
	for _, path := range targets {
		if err := os.Chtimes(path, old, old); err != nil {
			t.Fatalf("Chtimes %s: %v", path, err)
		}
	}
	before := make(map[string]time.Time, len(targets))
	for _, path := range targets {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatalf("stat %s: %v", path, err)
		}
		before[path] = info.ModTime()
	}

	rt.ticks <- time.Now()
	select {
	case <-rt.checks:
	case <-time.After(runWaitBound):
		t.Fatal("the periodic check did not run")
	}

	for _, path := range targets {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatalf("stat %s after the check: %v", path, err)
		}
		if !info.ModTime().After(before[path]) {
			t.Errorf("%s modification time = %v after the check, want later than %v", path, info.ModTime(), before[path])
		}
	}
}

// TestPeriodicCheckTouchFailureDoesNotExit checks that a failed refresh is
// logged once and the Broker keeps serving.
func TestPeriodicCheckTouchFailureDoesNotExit(t *testing.T) {
	rt := newRunTest(t, func(rt *runTest) {
		rt.opts.touchLock = func(*AccountLock, time.Time) error {
			return errors.New("injected touch failure")
		}
	})
	rt.start()
	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q", got)
	}

	rt.ticks <- time.Now()
	select {
	case <-rt.checks:
	case <-time.After(runWaitBound):
		t.Fatal("the periodic check did not run")
	}

	rt.ticks <- time.Now()
	select {
	case <-rt.checks:
	case err := <-rt.done:
		rt.waited = true
		t.Fatalf("Run returned after a failed timestamp refresh: %v", err)
	case <-time.After(runWaitBound):
		t.Fatal("the periodic check did not run after a failed timestamp refresh")
	}
	if logs := rt.logs.String(); strings.Count(logs, EvAccountLockTouchFailed) != 1 {
		t.Errorf("logs = %q, want exactly one %s record", logs, EvAccountLockTouchFailed)
	}
}

// TestRuntimeTimestampRefresherLogsEachTargetOnceAndRecovery checks that each
// target's failure is logged once and a recovery is logged when it clears.
func TestRuntimeTimestampRefresherLogsEachTargetOnceAndRecovery(t *testing.T) {
	dir := t.TempDir()
	lockPath := filepath.Join(dir, "broker.lock")
	lock, err := AcquireAccountLock(lockPath)
	if err != nil {
		t.Fatalf("AcquireAccountLock: %v", err)
	}
	defer lock.Release()

	var logs strings.Builder
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	now := time.Now()
	missingDir := filepath.Join(dir, "missing-dir")
	missingSock := filepath.Join(dir, "missing.sock")
	touch := func(*AccountLock, time.Time) error { return nil }
	r := &runtimeTimestampRefresher{}

	r.refresh(lock, lockPath, missingDir, missingSock, now, touch, logger)
	r.refresh(lock, lockPath, missingDir, missingSock, now.Add(time.Second), touch, logger)

	if got := strings.Count(logs.String(), EvRuntimeDirTouchFailed); got != 1 {
		t.Errorf("%s records = %d, want 1; logs = %q", EvRuntimeDirTouchFailed, got, logs.String())
	}
	if got := strings.Count(logs.String(), EvLocalSocketTouchFailed); got != 1 {
		t.Errorf("%s records = %d, want 1; logs = %q", EvLocalSocketTouchFailed, got, logs.String())
	}
	if strings.Contains(logs.String(), EvAccountLockTouchFailed) {
		t.Errorf("logs = %q, want no account lock failure when its refresh succeeds", logs.String())
	}

	if err := os.Mkdir(missingDir, 0o700); err != nil {
		t.Fatal(err)
	}
	r.refresh(lock, lockPath, missingDir, missingSock, now.Add(2*time.Second), touch, logger)
	if got := strings.Count(logs.String(), EvRuntimeDirTouchRecovered); got != 1 {
		t.Errorf("%s records = %d, want 1; logs = %q", EvRuntimeDirTouchRecovered, got, logs.String())
	}
	if got := strings.Count(logs.String(), EvRuntimeDirTouchFailed); got != 1 {
		t.Errorf("%s records = %d after recovery, want 1; logs = %q", EvRuntimeDirTouchFailed, got, logs.String())
	}
	if got := strings.Count(logs.String(), EvLocalSocketTouchFailed); got != 1 {
		t.Errorf("%s records = %d, want 1; logs = %q", EvLocalSocketTouchFailed, got, logs.String())
	}
}

// TestRuntimeTimestampRefresherLockFailureDeduplicatesAndRecovers checks that a
// repeated account lock failure is logged once and its recovery once.
func TestRuntimeTimestampRefresherLockFailureDeduplicatesAndRecovers(t *testing.T) {
	var logs strings.Builder
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	now := time.Now()
	fail := true
	touch := func(*AccountLock, time.Time) error {
		if fail {
			return errors.New("injected touch failure")
		}
		return nil
	}
	r := &runtimeTimestampRefresher{}

	r.refresh(nil, "/lock", "", "", now, touch, logger)
	r.refresh(nil, "/lock", "", "", now.Add(time.Second), touch, logger)
	if got := strings.Count(logs.String(), EvAccountLockTouchFailed); got != 1 {
		t.Errorf("%s records = %d, want 1; logs = %q", EvAccountLockTouchFailed, got, logs.String())
	}

	fail = false
	r.refresh(nil, "/lock", "", "", now.Add(2*time.Second), touch, logger)
	if got := strings.Count(logs.String(), EvAccountLockTouchRecovered); got != 1 {
		t.Errorf("%s records = %d, want 1; logs = %q", EvAccountLockTouchRecovered, got, logs.String())
	}
	if got := strings.Count(logs.String(), EvAccountLockTouchFailed); got != 1 {
		t.Errorf("%s records = %d after recovery, want 1; logs = %q", EvAccountLockTouchFailed, got, logs.String())
	}
}

// listenBoundComponent records its Start, the listen-bound address and its
// AfterReady in an order log.
type listenBoundComponent struct {
	name  string
	order *orderLog
}

func (c *listenBoundComponent) Name() string { return c.name }
func (c *listenBoundComponent) Start(context.Context, *Broker) error {
	c.order.add(c.name + ".Start")
	return nil
}
func (c *listenBoundComponent) Stop() {}
func (c *listenBoundComponent) listenBound(address string) {
	c.order.add("listenBound " + address)
}
func (c *listenBoundComponent) AfterReady(context.Context) error {
	c.order.add(c.name + ".AfterReady")
	return nil
}

// TestNotifyListenBoundReportsToComponents checks that the listen-bound hook
// reaches each component that implements it.
func TestNotifyListenBoundReportsToComponents(t *testing.T) {
	order := &orderLog{}
	c := &listenBoundComponent{name: "lb", order: order}
	notifyListenBound([]Component{c}, "127.0.0.1:17443")
	if got, want := order.list(), []string{"listenBound 127.0.0.1:17443"}; !equalStrings(got, want) {
		t.Fatalf("order = %v, want %v", got, want)
	}
}

// TestRunSweepsStaleTemporariesBeforeAssemblers checks that Run, holding the
// account lock, removes the dead process's temporaries before the first
// assembler runs and leaves every near-miss.
func TestRunSweepsStaleTemporariesBeforeAssemblers(t *testing.T) {
	dataDir := t.TempDir()
	plantTempFiles(t, dataDir, staleTempNames)
	plantTempFiles(t, dataDir, keptTempNames)
	var swept atomic.Bool
	asm := &fakeAssembler{name: "check", fn: func(context.Context, ConfigSource, *Deps, *Assembly) ([]Component, error) {
		for _, name := range staleTempNames {
			if _, err := os.Stat(filepath.Join(dataDir, name)); err == nil {
				return nil, fmt.Errorf("%s survived the start-path sweep", name)
			}
		}
		swept.Store(true)
		return nil, nil
	}}
	rt := newRunTest(t, func(rt *runTest) {
		rt.opts.Deps.Config = &dataDirConfig{fakeConfig: rt.cfg, dataDir: dataDir}
		rt.opts.Assemblers = []Assembler{asm}
	})

	rt.start()
	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q, want ok", got)
	}
	if !swept.Load() {
		t.Fatal("the first assembler did not run")
	}
	assertTempFiles(t, dataDir, keptTempNames, true)
}

// TestRunWarnsStateFilesBeforeAssemblers checks that Run warns about a state
// file left in the data directory before the first assembler runs.
func TestRunWarnsStateFilesBeforeAssemblers(t *testing.T) {
	dataDir := t.TempDir()
	stateDir := filepath.Join(dataDir, "state")
	leftover := filepath.Join(dataDir, "directory.json")
	if err := os.WriteFile(leftover, []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	var ran atomic.Bool
	rt := newRunTest(t, func(rt *runTest) {
		base := rt.cfg.Paths()
		rt.opts.Deps.Config = &pathsConfig{
			fakeConfig: rt.cfg,
			paths: config.PathSet{
				RuntimeDir: base.RuntimeDir,
				ConfigFile: base.ConfigFile,
				RelaysFile: base.RelaysFile,
				DataDir:    dataDir,
				StateDir:   stateDir,
				AuditLog:   filepath.Join(stateDir, "audit.log"),
			},
		}
		rt.opts.Assemblers = []Assembler{&fakeAssembler{name: "check", fn: func(_ context.Context, _ ConfigSource, deps *Deps, _ *Assembly) ([]Component, error) {
			deps.Logger.Info("first_assembler_started")
			ran.Store(true)
			return nil, nil
		}}}
	})
	rt.start()
	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q, want ok", got)
	}
	rt.cancel()
	if err := rt.waitErr(); err != nil {
		t.Fatalf("Run error = %v, want nil", err)
	}
	if !ran.Load() {
		t.Fatal("the first assembler did not run")
	}
	warnIdx, asmIdx := -1, -1
	for i, rec := range decodeLogLines(t, rt.logs.String()) {
		switch rec["event"] {
		case EvStateFileIgnored:
			if warnIdx < 0 {
				warnIdx = i
			}
			if rec["file"] != leftover {
				t.Errorf("state_file_ignored file = %v, want %s", rec["file"], leftover)
			}
			if rec["state_dir"] != stateDir {
				t.Errorf("state_file_ignored state_dir = %v, want %s", rec["state_dir"], stateDir)
			}
		case "first_assembler_started":
			asmIdx = i
		}
	}
	if warnIdx < 0 {
		t.Fatalf("the run log has no %s event: %s", EvStateFileIgnored, rt.logs.String())
	}
	if asmIdx < 0 {
		t.Fatalf("the run log has no assembler event: %s", rt.logs.String())
	}
	if warnIdx > asmIdx {
		t.Fatalf("state_file_ignored at line %d comes after the first assembler at line %d", warnIdx, asmIdx)
	}
}

// TestRunWarnsStateFilesOnceAcrossDegradedRetries checks that a diagnostics
// retry does not repeat state_file_ignored.
func TestRunWarnsStateFilesOnceAcrossDegradedRetries(t *testing.T) {
	dataDir := t.TempDir()
	stateDir := filepath.Join(dataDir, "state")
	if err := os.WriteFile(filepath.Join(dataDir, "directory.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	retried := make(chan struct{}, 1)
	asm := &fakeAssembler{name: "check", fn: func(context.Context, ConfigSource, *Deps, *Assembly) ([]Component, error) {
		if calls.Add(1) == 2 {
			retried <- struct{}{}
		}
		return nil, wrapDataUnavailable(dataKindDirectory, errors.New("state directory refused"))
	}}
	rt := newRunTest(t, func(rt *runTest) {
		rt.opts.AllowDegraded = true
		base := rt.cfg.Paths()
		rt.opts.Deps.Config = &pathsConfig{
			fakeConfig: rt.cfg,
			paths: config.PathSet{
				RuntimeDir: base.RuntimeDir,
				ConfigFile: base.ConfigFile,
				RelaysFile: base.RelaysFile,
				DataDir:    dataDir,
				StateDir:   stateDir,
				AuditLog:   filepath.Join(stateDir, "audit.log"),
			},
		}
		rt.opts.Assemblers = []Assembler{asm}
	})
	rt.start()
	sock := rt.socketPath()
	waitForAnswer(t, sock)
	waitForStatus(t, sock, func(s *localpb.StatusResponse) bool {
		return s.GetDegraded() != nil && s.GetDegraded().GetStep() == "state directory"
	})
	rt.ticks <- time.Now()
	select {
	case <-retried:
	case <-time.After(runWaitBound):
		t.Fatal("the diagnostics retry did not run the assembler a second time")
	}
	rt.cancel()
	if err := rt.waitErr(); err != nil {
		t.Fatalf("Run after cancel: %v", err)
	}
	if got := countString(logEvents(t, rt.logs.String()), EvStateFileIgnored); got != 1 {
		t.Fatalf("state_file_ignored events = %d, want 1; log: %s", got, rt.logs.String())
	}
}

// TestRunKeepsTemporariesWithoutTheAccountLock checks that a Run that fails to
// take the account lock removes nothing.
func TestRunKeepsTemporariesWithoutTheAccountLock(t *testing.T) {
	first := newRunTest(t)
	first.start()
	if got := first.readyLine(); got != "ok\n" {
		t.Fatalf("first readiness line = %q", got)
	}

	dataDir := t.TempDir()
	plantTempFiles(t, dataDir, staleTempNames)
	second := newRunTestAt(t, first.dir, func(rt *runTest) {
		rt.opts.Deps.Config = &dataDirConfig{fakeConfig: rt.cfg, dataDir: dataDir}
	})
	second.start()
	if err := second.waitErr(); !errors.Is(err, ErrAlreadyRunning) {
		t.Fatalf("second Run error = %v, want ErrAlreadyRunning", err)
	}
	assertTempFiles(t, dataDir, staleTempNames, true)
}
