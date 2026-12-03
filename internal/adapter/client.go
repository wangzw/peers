package adapter

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/wangzw/peers/internal/localclient"
)

const maxStreamsPerConn = 64

// Client holds every registration one adapter process keeps with one Broker.
// It places each new stream on a live connection with room for it and opens a
// further connection only when none has room.
type Client struct {
	conn *localclient.Connector
	log  *slog.Logger

	// wait pauses between registration attempts; nil sleeps on a real timer.
	wait func(ctx context.Context, d time.Duration) error

	mu    sync.Mutex
	conns []*clientConn

	// gate serializes the Connector calls. A wait that cannot be interrupted,
	// such as the version-mismatch wait, holds the gate, so a second handle
	// waits for the gate in a way its own ctx can end instead of blocking on
	// the Connector's mutex.
	gate chan struct{}
	// onGateWait, when set, runs just before a caller waits for the gate; tests
	// use it to know the wait has begun.
	onGateWait func()
}

type clientConn struct {
	conn    *localclient.Conn
	streams int
	// dead means the connection may carry no new stream; it is closed when its
	// last stream ends.
	dead bool
}

// NewClient returns a Client that registers through conn. A nil log uses
// slog.Default().
func NewClient(conn *localclient.Connector, log *slog.Logger) *Client {
	if log == nil {
		log = slog.Default()
	}
	return &Client{conn: conn, log: log, gate: make(chan struct{}, 1)}
}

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
	c.conn.WaitMismatchEnd(ctx)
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
