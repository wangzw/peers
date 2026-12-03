package broker

import (
	"context"
	"sync"
)

// relayLifecycle is the relay client's process lifecycle, as relayComponent
// drives it. Start begins the client's registrations; Close stops them and is
// safe to call more than once and before Start.
type relayLifecycle interface {
	Start()
	Close()
	AnyRegistered() bool
}

// beforeLinkCloseComponent is a started component whose work must stop before
// Run closes link.
type beforeLinkCloseComponent interface {
	beforeLinkClose()
}

// relayComponent starts the relay client once link has started and the listen
// address has been bound, whichever is reported second, and closes it before
// link closes.
type relayComponent struct {
	client relayLifecycle

	mu      sync.Mutex
	ready   bool
	bound   bool
	started bool
	closed  bool
}

var (
	_ Component           = (*relayComponent)(nil)
	_ PostReadyComponent  = (*relayComponent)(nil)
	_ listenBoundReporter = (*relayComponent)(nil)
)

// newRelayComponent returns a component that drives c's lifecycle.
func newRelayComponent(c relayLifecycle) *relayComponent {
	return &relayComponent{client: c}
}

func (*relayComponent) Name() string { return "relay client" }

// Start does nothing: the client starts from AfterReady and listenBound.
func (*relayComponent) Start(context.Context, *Broker) error { return nil }

// AfterReady records that link has started and starts the client if the listen
// address is already bound.
func (c *relayComponent) AfterReady(context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ready = true
	c.maybeStart()
	return nil
}

// listenBound records the bound address and starts the client if link has
// already started.
func (c *relayComponent) listenBound(string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.bound = true
	c.maybeStart()
}

// Stop closes the client. Close is idempotent, so Stop and the shutdown hook
// together close it once.
func (c *relayComponent) Stop() { c.close() }

// AnyRegistered reports whether the client holds a relay registration. It is
// false once the component has closed, when the Broker holds none.
func (c *relayComponent) AnyRegistered() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return !c.closed && c.client.AnyRegistered()
}

// beforeLinkClose closes the client before Run closes link.
func (c *relayComponent) beforeLinkClose() { c.close() }

// maybeStart starts the client when both conditions hold. The client never
// calls back into the component, so holding mu across Start is safe.
func (c *relayComponent) maybeStart() {
	if !c.ready || !c.bound || c.started || c.closed {
		return
	}
	c.started = true
	c.client.Start()
}

func (c *relayComponent) close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	c.closed = true
	c.client.Close()
}
