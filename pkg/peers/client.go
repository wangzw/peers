package peers

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/pkg/peers/localclient"
)

const (
	maxStreamsPerConn = 64
	maxStableIDBytes  = 512
)

// ClientOptions configures a Client.
type ClientOptions struct {
	// Program names the program in error texts; "" means "this program".
	Program string
	// Dial reaches the embedded Broker; nil selects this account's Broker.
	Dial func(ctx context.Context) (net.Conn, error)
	// Connector, when set, is used as is and Program and Dial are ignored.
	Connector *localclient.Connector
	// Logger receives the SDK's warnings; nil discards them.
	Logger *slog.Logger
	// NeverSend lists absolute paths every agent of this Client never sends,
	// beside the Broker's files.never_send.
	NeverSend []string
}

// Client holds every registration one program keeps with one Broker. It places
// each new stream on a live connection with room for it and opens a further
// connection only when none has room.
type Client struct {
	conn *localclient.Connector
	log  *slog.Logger
	// neverSend is ClientOptions.NeverSend, passed to each agent's engine.
	neverSend []string

	// wait pauses between registration attempts; nil sleeps on a real timer.
	wait func(ctx context.Context, d time.Duration) error

	mu     sync.Mutex
	closed bool
	conns  []*clientConn
	agents map[*Agent]struct{}

	// gate serializes the Connector calls. A call such as the version-mismatch
	// wait can last until the Broker goes away, so a second handle waits for the
	// gate in a way its own ctx can end instead of queueing behind that call.
	gate chan struct{}
	// onGateWait, when set, runs just before a caller waits for the gate; tests
	// use it to know the wait has begun.
	onGateWait func()
	// beforeStart, when set, runs just before a registration's agent goroutines
	// start; tests use it to check that the client lock is held then. It is nil
	// in production.
	beforeStart func()
}

type clientConn struct {
	conn    *localclient.Conn
	streams int
	// dead means the connection may carry no new stream; it is closed when its
	// last stream ends.
	dead bool
}

// NewClient returns a Client configured by o.
func NewClient(o ClientOptions) *Client {
	conn := o.Connector
	if conn == nil {
		caller := o.Program
		if caller == "" {
			caller = "this program"
		}
		conn = localclient.NewConnectorWith(localclient.ConnectorOptions{
			Caller:       caller,
			EmbeddedDial: o.Dial,
		})
	}
	log := o.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &Client{conn: conn, log: log, neverSend: append([]string(nil), o.NeverSend...), agents: make(map[*Agent]struct{}), gate: make(chan struct{}, 1)}
}

// Register starts one agent and returns it without waiting for the Broker. It
// returns an error, and starts nothing, for a local check the Broker would
// refuse: a name envelope.CheckName refuses, a stable identifier string outside
// 1 to 512 bytes of UTF-8 without control or format characters, a Session set
// with non-empty Topics, a SessionMemory set without a Session, a SessionMemory
// whose session id is not 1 to 256 bytes of UTF-8 without control or format
// characters, or a failed Store.LoadTopics of a plain agent. When a plain agent
// has a Store, its topics are the loaded ones followed by each
// AgentOptions.Topics entry whose name the loaded topics do not hold, and that
// merge is saved once when it adds an entry. A session-bound agent calls
// neither Store.LoadTopics nor Store.SaveTopics. SessionMemory is deep-copied,
// so a later change to the caller's value does not reach the agent.
func (c *Client) Register(o AgentOptions, h Handler) (*Agent, error) {
	if err := envelope.CheckName(o.Name); err != nil {
		return nil, err
	}
	if err := checkStableID(o.StableID); err != nil {
		return nil, err
	}
	sessionBound := o.Session != nil
	if sessionBound && len(o.Topics) > 0 {
		return nil, errSessionWithTopics()
	}
	if !sessionBound && o.SessionMemory != nil {
		return nil, errMemoryWithoutSession()
	}
	if err := checkSessionMemory(o.SessionMemory); err != nil {
		return nil, err
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, errClientClosed
	}
	c.mu.Unlock()

	if o.SessionMemory != nil {
		memory := cloneSessionValue(*o.SessionMemory)
		o.SessionMemory = &memory
	}

	if !sessionBound && o.Store != nil {
		loaded, err := o.Store.LoadTopics(context.Background())
		if err != nil {
			return nil, fmt.Errorf("loading the agent's topics: %w", err)
		}
		topics, added := mergeTopics(loaded, o.Topics)
		o.Topics = topics
		if added {
			if err := o.Store.SaveTopics(context.Background(), topics); err != nil {
				c.log.Warn("adapter: saving the agent's topics failed", "error", err)
			}
		}
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, errClientClosed
	}
	a := newAgent(c, o, h)
	c.agents[a] = struct{}{}
	// Start the agent under the lock, so a concurrent Close that has already
	// marked the client closed cannot return before the agent's goroutines start.
	if c.beforeStart != nil {
		c.beforeStart()
	}
	a.start()
	c.mu.Unlock()

	return a, nil
}

// Close closes every agent registered through the client and makes a later
// Register fail. It is idempotent.
func (c *Client) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	agents := make([]*Agent, 0, len(c.agents))
	for a := range c.agents {
		agents = append(agents, a)
	}
	c.agents = nil
	c.mu.Unlock()

	for _, a := range agents {
		a.Close()
	}
	return nil
}

// forgetAgent drops a closed agent from the set Client.Close walks.
func (c *Client) forgetAgent(a *Agent) {
	c.mu.Lock()
	delete(c.agents, a)
	c.mu.Unlock()
}

// checkStableID enforces the stable identifier string's rule.
func checkStableID(id string) error {
	if len(id) == 0 || len(id) > maxStableIDBytes || !utf8.ValidString(id) {
		return newLocalError(CodeInvalidArgument, stableIDRuleText)
	}
	for _, r := range id {
		if unicode.IsControl(r) || unicode.Is(unicode.Cf, r) {
			return newLocalError(CodeInvalidArgument, stableIDRuleText)
		}
	}
	return nil
}

const stableIDRuleText = "the stable identifier string must be 1 to 512 bytes of UTF-8 without control or format characters"

// acquire places one stream on a live connection with room, or opens a further
// connection when none has room. Opening and closing streams serialize on c.mu;
// Connect runs outside c.mu behind the Connector gate.
func (c *Client) acquire(ctx context.Context) (*clientConn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.mu.Lock()
	if cc := c.pick(); cc != nil {
		c.mu.Unlock()
		return cc, nil
	}
	c.mu.Unlock()

	if err := c.enterGate(ctx); err != nil {
		return nil, err
	}
	defer c.leaveGate()

	c.mu.Lock()
	if cc := c.pick(); cc != nil {
		c.mu.Unlock()
		return cc, nil
	}
	c.mu.Unlock()

	conn, err := c.conn.Connect(ctx)
	if err != nil {
		return nil, err
	}
	cc := &clientConn{conn: conn, streams: 1}
	c.mu.Lock()
	c.conns = append(c.conns, cc)
	c.mu.Unlock()
	return cc, nil
}

// pick returns a connection with room for one more stream and counts the
// stream on it; the caller holds c.mu.
func (c *Client) pick() *clientConn {
	for _, cc := range c.conns {
		if !cc.dead && cc.streams < maxStreamsPerConn {
			cc.streams++
			return cc
		}
	}
	return nil
}

func (c *Client) enterGate(ctx context.Context) error {
	select {
	case c.gate <- struct{}{}:
		return nil
	default:
	}
	if c.onGateWait != nil {
		c.onGateWait()
	}
	select {
	case c.gate <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *Client) leaveGate() { <-c.gate }

// waitMismatch waits for the connection kept after a version mismatch to end.
// The wait holds the gate; another handle's wait for the gate ends with its ctx.
func (c *Client) waitMismatch(ctx context.Context) {
	if err := c.enterGate(ctx); err != nil {
		return
	}
	defer c.leaveGate()
	_ = c.conn.WaitMismatchEnd(ctx)
}

// lost classifies a connection that ended without an ErrorDetail. It holds the
// gate like every other Connector call and ends with ctx.
func (c *Client) lost(ctx context.Context) *localclient.Unavailable {
	if err := c.enterGate(ctx); err != nil {
		return &localclient.Unavailable{Phase: localclient.PhaseUnavailable}
	}
	defer c.leaveGate()
	return c.conn.Lost(ctx)
}

// release records that one stream on cc ended. A connection that carries no
// stream any more is closed and forgotten.
func (c *Client) release(cc *clientConn, dead bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if dead {
		cc.dead = true
	}
	cc.streams--
	if cc.streams > 0 {
		return
	}
	for i, other := range c.conns {
		if other == cc {
			c.conns = append(c.conns[:i], c.conns[i+1:]...)
			break
		}
	}
	_ = cc.conn.CC.Close()
}

func (c *Client) waitFor(ctx context.Context, d time.Duration) bool {
	if c.wait != nil {
		return c.wait(ctx, d) == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}
