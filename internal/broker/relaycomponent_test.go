package broker

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
)

// fakeRelayClient records the lifecycle calls relayComponent makes.
type fakeRelayClient struct {
	order  *orderLog // nil: no order recording
	starts atomic.Int32
	closes atomic.Int32
}

func newFakeRelayClient(order *orderLog) *fakeRelayClient { return &fakeRelayClient{order: order} }

func (f *fakeRelayClient) Start() {
	f.starts.Add(1)
	if f.order != nil {
		f.order.add("relay.Start")
	}
}

func (f *fakeRelayClient) Close() {
	f.closes.Add(1)
	if f.order != nil {
		f.order.add("relay.Close")
	}
}

func (*fakeRelayClient) AnyRegistered() bool { return false }

func (f *fakeRelayClient) startCount() int { return int(f.starts.Load()) }
func (f *fakeRelayClient) closeCount() int { return int(f.closes.Load()) }

// relayRunRunner is a LinkRunner that records into the same order log as the
// fake client; a test may change whether Listen succeeds while the retrier
// runs.
type relayRunRunner struct {
	order   *orderLog
	started chan struct{}

	mu        sync.Mutex
	listenErr error
}

func newRelayRunRunner(order *orderLog) *relayRunRunner {
	return &relayRunRunner{order: order, started: make(chan struct{})}
}

func (r *relayRunRunner) Listen(address string) error {
	r.mu.Lock()
	err := r.listenErr
	r.mu.Unlock()
	r.order.add("Listen " + address)
	return err
}

func (r *relayRunRunner) Start() {
	r.order.add("Start")
	close(r.started)
}

func (r *relayRunRunner) Close() { r.order.add("Close") }

func (r *relayRunRunner) setListenErr(err error) {
	r.mu.Lock()
	r.listenErr = err
	r.mu.Unlock()
}

func (r *relayRunRunner) waitStarted(t *testing.T) {
	t.Helper()
	select {
	case <-r.started:
	case <-time.After(runWaitBound):
		t.Fatal("link Start was not called")
	}
}

// waitOrderEntry waits until the order log contains want.
func waitOrderEntry(t *testing.T, order *orderLog, want string) {
	t.Helper()
	deadline := time.Now().Add(runWaitBound)
	for time.Now().Before(deadline) {
		if indexOf(order.list(), want) >= 0 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("order %v never contained %q", order.list(), want)
}

func relayComponentRunTest(t *testing.T, client *fakeRelayClient, runner LinkRunner) *runTest {
	t.Helper()
	return newRunTest(t, func(rt *runTest) {
		rt.opts.Assemblers = []Assembler{linkAssembler(runner)}
		rt.opts.Components = []Component{newRelayComponent(client)}
	})
}

// TestRelayComponentStartsOnSecondCondition checks that the client starts once,
// whichever of AfterReady and listenBound arrives second, and that the
// component's Start does not start it.
func TestRelayComponentStartsOnSecondCondition(t *testing.T) {
	cases := map[string][]string{
		"after ready first":  {"AfterReady", "listenBound"},
		"listen bound first": {"listenBound", "AfterReady"},
	}
	for name, steps := range cases {
		t.Run(name, func(t *testing.T) {
			client := newFakeRelayClient(nil)
			c := newRelayComponent(client)
			if err := c.Start(context.Background(), nil); err != nil {
				t.Fatalf("Start: %v", err)
			}
			if got := client.startCount(); got != 0 {
				t.Fatalf("the client started %d times after the component Start, want 0", got)
			}
			for i, step := range steps {
				switch step {
				case "AfterReady":
					if err := c.AfterReady(context.Background()); err != nil {
						t.Fatalf("AfterReady: %v", err)
					}
				case "listenBound":
					c.listenBound("127.0.0.1:1")
				}
				want := 0
				if i == 1 {
					want = 1
				}
				if got := client.startCount(); got != want {
					t.Fatalf("after %s the client started %d times, want %d", step, got, want)
				}
			}
			if got := client.closeCount(); got != 0 {
				t.Errorf("the client closed %d times before shutdown, want 0", got)
			}
		})
	}
}

// TestRelayComponentConcurrentConditionsStartOnce checks that conditions
// arriving from two goroutines start the client exactly once.
func TestRelayComponentConcurrentConditionsStartOnce(t *testing.T) {
	for i := 0; i < 50; i++ {
		client := newFakeRelayClient(nil)
		c := newRelayComponent(client)
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			_ = c.AfterReady(context.Background())
		}()
		go func() {
			defer wg.Done()
			<-start
			c.listenBound("")
		}()
		close(start)
		wg.Wait()
		if got := client.startCount(); got != 1 {
			t.Fatalf("iteration %d: the client started %d times, want 1", i, got)
		}
	}
}

// TestRelayComponentNoStartAfterShutdown checks that neither condition starts
// the client after the shutdown hook, and that Stop and the hook together close
// it once.
func TestRelayComponentNoStartAfterShutdown(t *testing.T) {
	client := newFakeRelayClient(nil)
	c := newRelayComponent(client)

	c.beforeLinkClose()
	if err := c.AfterReady(context.Background()); err != nil {
		t.Fatalf("AfterReady: %v", err)
	}
	c.listenBound("127.0.0.1:1")
	if got := client.startCount(); got != 0 {
		t.Fatalf("the client started %d times after shutdown, want 0", got)
	}
	if got := client.closeCount(); got != 1 {
		t.Fatalf("the shutdown hook closed the client %d times, want 1", got)
	}

	c.Stop()
	c.beforeLinkClose()
	if got := client.closeCount(); got != 1 {
		t.Errorf("Stop and the hook closed the client %d times, want 1", got)
	}
}

// TestRelayComponentRunStartsAfterLink checks that a normal run starts the
// client once after link Start and closes it before link Close.
func TestRelayComponentRunStartsAfterLink(t *testing.T) {
	order := &orderLog{}
	runner := newRelayRunRunner(order)
	client := newFakeRelayClient(order)
	rt := relayComponentRunTest(t, client, runner)
	rt.cfg.setValue("broker.listen", config.Value{Kind: config.KindString, String: "127.0.0.1:17443"})
	rt.start()

	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q, want ok", got)
	}
	runner.waitStarted(t)
	waitOrderEntry(t, order, "relay.Start")

	entries := order.list()
	if n := countString(entries, "relay.Start"); n != 1 {
		t.Fatalf("the client started %d times, want 1 (%v)", n, entries)
	}
	if startIdx, relayIdx := indexOf(entries, "Start"), indexOf(entries, "relay.Start"); relayIdx < startIdx {
		t.Fatalf("order %v: the client started before link Start", entries)
	}

	rt.cancel()
	if err := rt.waitErr(); err != nil {
		t.Fatalf("Run error = %v, want nil", err)
	}
	entries = order.list()
	closeIdx, relayCloseIdx := indexOf(entries, "Close"), indexOf(entries, "relay.Close")
	if relayCloseIdx < 0 || closeIdx < 0 || relayCloseIdx > closeIdx {
		t.Fatalf("order %v: want the client to close before link Close", entries)
	}
	if got := client.closeCount(); got != 1 {
		t.Errorf("the client closed %d times, want 1", got)
	}
}

// TestRelayComponentRunEmptyListenStartsAfterLink checks that an empty
// broker.listen still starts the client once after link Start.
func TestRelayComponentRunEmptyListenStartsAfterLink(t *testing.T) {
	order := &orderLog{}
	runner := newRelayRunRunner(order)
	client := newFakeRelayClient(order)
	rt := relayComponentRunTest(t, client, runner)
	rt.start()

	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q, want ok", got)
	}
	runner.waitStarted(t)
	waitOrderEntry(t, order, "relay.Start")

	entries := order.list()
	if n := countString(entries, "relay.Start"); n != 1 {
		t.Fatalf("the client started %d times, want 1 (%v)", n, entries)
	}
	if startIdx, relayIdx := indexOf(entries, "Start"), indexOf(entries, "relay.Start"); relayIdx < startIdx {
		t.Fatalf("order %v: the client started before link Start", entries)
	}

	rt.cancel()
	if err := rt.waitErr(); err != nil {
		t.Fatalf("Run error = %v, want nil", err)
	}
	if got := client.closeCount(); got != 1 {
		t.Errorf("the client closed %d times, want 1", got)
	}
}

// TestRelayComponentRunLocalOnlyStartsAfterBind checks that local-only
// degradation starts the client only once the retrier binds.
func TestRelayComponentRunLocalOnlyStartsAfterBind(t *testing.T) {
	order := &orderLog{}
	runner := newRelayRunRunner(order)
	runner.setListenErr(errors.New("address already in use"))
	client := newFakeRelayClient(order)
	afterReady := make(chan struct{})
	rt := newRunTest(t, func(rt *runTest) {
		rt.opts.AllowDegraded = true
		rt.opts.Assemblers = []Assembler{linkAssembler(runner)}
		rt.opts.Components = []Component{
			newRelayComponent(client),
			&orderComponent{name: "sentinel", order: order, afterReady: true, afterReadyDone: afterReady},
		}
	})
	rt.cfg.setValue("broker.listen", config.Value{Kind: config.KindString, String: "127.0.0.1:17443"})
	rt.start()

	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q, want ok", got)
	}
	select {
	case <-afterReady:
	case <-time.After(runWaitBound):
		t.Fatal("AfterReady did not run")
	}
	if got := client.startCount(); got != 0 {
		t.Fatalf("the client started %d times while the bind kept failing, want 0", got)
	}
	waitSubscribed(t, rt.cfg, "broker.listen")

	runner.setListenErr(nil)
	rt.cfg.setValue("broker.listen", config.Value{Kind: config.KindString, String: "127.0.0.1:18000"})
	waitOrderEntry(t, order, "relay.Start")
	if got := client.startCount(); got != 1 {
		t.Fatalf("the client started %d times after the bind succeeded, want 1", got)
	}

	rt.cancel()
	if err := rt.waitErr(); err != nil {
		t.Fatalf("Run error = %v, want nil", err)
	}
	entries := order.list()
	closeIdx, relayCloseIdx := indexOf(entries, "Close"), indexOf(entries, "relay.Close")
	if relayCloseIdx < 0 || closeIdx < 0 || relayCloseIdx > closeIdx {
		t.Fatalf("order %v: want the client to close before link Close", entries)
	}
}

// TestRelayComponentRunLocalOnlyCloseWithoutStart checks that a local-only run
// that never binds closes the client before link Close without starting it.
func TestRelayComponentRunLocalOnlyCloseWithoutStart(t *testing.T) {
	order := &orderLog{}
	runner := newRelayRunRunner(order)
	runner.setListenErr(errors.New("address already in use"))
	client := newFakeRelayClient(order)
	rt := relayComponentRunTest(t, client, runner)
	rt.opts.AllowDegraded = true
	rt.cfg.setValue("broker.listen", config.Value{Kind: config.KindString, String: "127.0.0.1:17443"})
	rt.start()

	if got := rt.readyLine(); got != "ok\n" {
		t.Fatalf("readiness line = %q, want ok", got)
	}
	rt.cancel()
	if err := rt.waitErr(); err != nil {
		t.Fatalf("Run error = %v, want nil", err)
	}
	if got := client.startCount(); got != 0 {
		t.Errorf("the client started %d times, want 0", got)
	}
	if got := client.closeCount(); got != 1 {
		t.Errorf("the client closed %d times, want 1", got)
	}
	entries := order.list()
	closeIdx, relayCloseIdx := indexOf(entries, "Close"), indexOf(entries, "relay.Close")
	if relayCloseIdx < 0 || closeIdx < 0 || relayCloseIdx > closeIdx {
		t.Fatalf("order %v: want the client to close before link Close", entries)
	}
}

// TestRelayComponentRunAssemblerFailureCloses checks that an assembler failing
// after the relay component was assembled closes the client without starting
// it.
func TestRelayComponentRunAssemblerFailureCloses(t *testing.T) {
	client := newFakeRelayClient(nil)
	first := &fakeAssembler{name: "relay", fn: func(context.Context, ConfigSource, *Deps, *Assembly) ([]Component, error) {
		return []Component{newRelayComponent(client)}, nil
	}}
	second := &fakeAssembler{name: "fail", fn: func(context.Context, ConfigSource, *Deps, *Assembly) ([]Component, error) {
		return nil, errors.New("boom")
	}}
	rt := newRunTest(t, func(rt *runTest) {
		rt.opts.Assemblers = []Assembler{first, second}
	})
	rt.start()

	err := rt.waitErr()
	if err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("Run error = %v, want the assembler failure", err)
	}
	if got := client.startCount(); got != 0 {
		t.Errorf("the client started %d times, want 0", got)
	}
	if got := client.closeCount(); got != 1 {
		t.Errorf("the client closed %d times, want 1", got)
	}
}

// TestRelayComponentRunComponentFailureCloses checks that a component failing
// after the relay component started closes the client without starting it.
func TestRelayComponentRunComponentFailureCloses(t *testing.T) {
	order := &orderLog{}
	client := newFakeRelayClient(nil)
	relay := newRelayComponent(client)
	failing := &orderComponent{name: "fail", order: order, startErr: errors.New("boom")}
	rt := newRunTest(t, func(rt *runTest) {
		rt.opts.Components = []Component{relay, failing}
	})
	rt.start()

	err := rt.waitErr()
	if err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("Run error = %v, want the component failure", err)
	}
	if got := client.startCount(); got != 0 {
		t.Errorf("the client started %d times, want 0", got)
	}
	if got := client.closeCount(); got != 1 {
		t.Errorf("the client closed %d times, want 1", got)
	}
}
