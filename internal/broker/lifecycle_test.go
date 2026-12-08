package broker

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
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

// listenBoundComponent records the address the listen-bound hook reports to it.
type listenBoundComponent struct {
	name  string
	order *orderLog
}

func (c *listenBoundComponent) Name() string                         { return c.name }
func (c *listenBoundComponent) Start(context.Context, *Broker) error { return nil }
func (c *listenBoundComponent) Stop()                                {}
func (c *listenBoundComponent) listenBound(address string)           { c.order.add("listenBound " + address) }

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
