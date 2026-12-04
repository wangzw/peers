package node

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"
)

// ForwardSpec describes a forwarder to start: it accepts TCP connections on
// Listen and dials Upstream for each one.
type ForwardSpec struct {
	// Listen is the TCP address to accept connections on; a port of 0 picks
	// one, and Addr reports it.
	Listen string
	// Upstream is the TCP address each accepted connection is dialed to. The
	// forwarder dials it itself, so the upstream end sees the forwarder's
	// address as its peer, as it saw the router's address under MASQUERADE.
	Upstream string
}

// ForwardConn is one connection a forwarder accepted and relayed.
type ForwardConn struct {
	// Remote is the downstream peer's address as the forwarder saw it.
	Remote string
	// UpstreamLocal is the local address of the connection dialed to the
	// upstream, which is the address the upstream end sees as its peer.
	UpstreamLocal string
	// Accepted is when the downstream connection was accepted.
	Accepted time.Time
	// Up and Down are the bytes copied from the downstream to the upstream and
	// back.
	Up   int64
	Down int64
	// Open is true while the upstream is being dialed and, once connected,
	// until either direction ends by a half-close, a full close or a reset. It
	// is false after a failed dial.
	Open bool
}

// Forwarder accepts TCP connections on one address and copies each to an
// upstream address it dials itself, through the stream core, so half-closes
// and resets pass through. One node agent may run several forwarders by id.
type Forwarder struct {
	listener net.Listener
	upstream string
	ctx      context.Context
	cancel   context.CancelFunc
	dial     forwardDialFunc
	accept   forwardAcceptFunc
	done     chan struct{}
	doneOnce sync.Once
	wg       sync.WaitGroup

	mu     sync.Mutex
	closed bool
	conns  []*forwardConn
}

// forwardDialFunc dials the upstream for one connection.
type forwardDialFunc func(context.Context, string, string) (net.Conn, error)

// forwardAcceptFunc accepts one downstream connection from the listener.
type forwardAcceptFunc func(net.Listener) (net.Conn, error)

// StartForwarder listens on spec.Listen and forwards every accepted
// connection to spec.Upstream until Close is called.
func StartForwarder(spec ForwardSpec) (*Forwarder, error) {
	return startForwarder(spec, nil, nil)
}

// startForwarder is StartForwarder with hooks for dialing and accepting, which
// the package's tests use to hold a dial or fail an accept.
func startForwarder(spec ForwardSpec, dial forwardDialFunc, accept forwardAcceptFunc) (*Forwarder, error) {
	if _, _, err := net.SplitHostPort(spec.Upstream); err != nil {
		return nil, fmt.Errorf("node: forwarder: upstream %q is not a host:port: %w", spec.Upstream, err)
	}
	listener, err := net.Listen("tcp", spec.Listen)
	if err != nil {
		return nil, fmt.Errorf("node: forwarder: listen on %s: %w", spec.Listen, err)
	}
	if dial == nil {
		dial = func(ctx context.Context, network, addr string) (net.Conn, error) {
			d := net.Dialer{Timeout: dialTimeout}
			return d.DialContext(ctx, network, addr)
		}
	}
	if accept == nil {
		accept = func(l net.Listener) (net.Conn, error) { return l.Accept() }
	}
	ctx, cancel := context.WithCancel(context.Background())
	f := &Forwarder{
		listener: listener,
		upstream: spec.Upstream,
		ctx:      ctx,
		cancel:   cancel,
		dial:     dial,
		accept:   accept,
		done:     make(chan struct{}),
	}
	f.wg.Add(1)
	go func() {
		defer f.wg.Done()
		f.acceptLoop()
	}()
	return f, nil
}

// Addr returns the address the forwarder listens on.
func (f *Forwarder) Addr() string { return f.listener.Addr().String() }

func (f *Forwarder) acceptLoop() {
	var backoff time.Duration
	for {
		downstream, err := f.accept(f.listener)
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			// A transient error such as EMFILE ends this Accept, not the
			// forwarder; wait a little longer each time and try again.
			if backoff == 0 {
				backoff = 5 * time.Millisecond
			} else if backoff < time.Second {
				backoff *= 2
				if backoff > time.Second {
					backoff = time.Second
				}
			}
			select {
			case <-time.After(backoff):
			case <-f.done:
				return
			}
			continue
		}
		backoff = 0
		fc := f.addConn(downstream)
		if fc == nil {
			_ = downstream.Close()
			continue
		}
		f.wg.Add(1)
		go func() {
			defer f.wg.Done()
			f.forward(downstream, fc)
		}()
	}
}

// addConn records an accepted connection in accept order, returning nil when
// the forwarder has closed.
func (f *Forwarder) addConn(downstream net.Conn) *forwardConn {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return nil
	}
	fc := &forwardConn{
		remote:     downstream.RemoteAddr().String(),
		accepted:   time.Now(),
		downstream: downstream,
		dialing:    true,
	}
	f.conns = append(f.conns, fc)
	return fc
}

// forward dials the upstream for one accepted connection and copies bytes both
// ways until the stream ends. A failed upstream dial ends the downstream
// connection with a reset instead of an orderly close.
func (f *Forwarder) forward(downstream net.Conn, fc *forwardConn) {
	upstream, err := f.dialUpstream()
	if err != nil {
		fc.setDialFailed()
		resetConn(downstream)
		return
	}
	fc.setUpstreamLocal(upstream.LocalAddr().String())
	s := newStream(downstream, upstream, -1)
	fc.setStream(s)
	if fc.takeResetPending() {
		s.reset(endA)
		s.reset(endB)
	}
	s.start()
	s.wait()
	s.close()
}

func (f *Forwarder) dialUpstream() (net.Conn, error) {
	return f.dial(f.ctx, "tcp", f.upstream)
}

// Conns lists one record per accepted connection in accept order.
func (f *Forwarder) Conns() []ForwardConn {
	f.mu.Lock()
	conns := append([]*forwardConn(nil), f.conns...)
	f.mu.Unlock()
	out := make([]ForwardConn, 0, len(conns))
	for _, fc := range conns {
		out = append(out, fc.snapshot())
	}
	return out
}

// ResetConns resets every connection whose two directions have not both ended
// on both sides and returns how many it reset. A connection still dialing is
// marked and reset as soon as its dial succeeds. Connections accepted later are
// still forwarded.
func (f *Forwarder) ResetConns() int {
	f.mu.Lock()
	conns := append([]*forwardConn(nil), f.conns...)
	f.mu.Unlock()
	count := 0
	for _, fc := range conns {
		s, marked := fc.resetTarget()
		if marked {
			count++
			continue
		}
		if s == nil || bothEnded(s) {
			continue
		}
		s.reset(endA)
		s.reset(endB)
		count++
	}
	return count
}

// Close stops accepting and ends every open connection. It is idempotent.
func (f *Forwarder) Close() error {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return nil
	}
	f.closed = true
	conns := append([]*forwardConn(nil), f.conns...)
	f.mu.Unlock()

	f.cancel()
	f.doneOnce.Do(func() { close(f.done) })
	_ = f.listener.Close()
	for _, fc := range conns {
		fc.close()
	}
	f.wg.Wait()
	return nil
}

// openStream reports whether neither direction of s has ended.
func openStream(s *stream) bool {
	return s.endReason(dirUp) == nil && s.endReason(dirDown) == nil
}

// bothEnded reports whether both directions of s have ended.
func bothEnded(s *stream) bool {
	return s.endReason(dirUp) != nil && s.endReason(dirDown) != nil
}

// forwardConn is one accepted connection and the upstream connection it was
// forwarded to.
type forwardConn struct {
	remote     string
	accepted   time.Time
	downstream net.Conn

	mu            sync.Mutex
	upstreamLocal string
	stream        *stream
	dialing       bool
	resetPending  bool
}

func (fc *forwardConn) setUpstreamLocal(addr string) {
	fc.mu.Lock()
	fc.upstreamLocal = addr
	fc.mu.Unlock()
}

func (fc *forwardConn) setStream(s *stream) {
	fc.mu.Lock()
	fc.stream = s
	fc.dialing = false
	fc.mu.Unlock()
}

// setDialFailed marks the connection as failed to dial, so its record stops
// reading as still dialing.
func (fc *forwardConn) setDialFailed() {
	fc.mu.Lock()
	fc.dialing = false
	fc.mu.Unlock()
}

// resetTarget takes the connection's stream when it is connected, or marks a
// connection still dialing for a reset and reports that it did. Both happen
// under one lock, so a dial that finishes between them cannot be skipped.
func (fc *forwardConn) resetTarget() (*stream, bool) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	if fc.stream != nil {
		return fc.stream, false
	}
	if fc.dialing && !fc.resetPending {
		fc.resetPending = true
		return nil, true
	}
	return nil, false
}

// takeResetPending reports whether a reset was requested while the connection
// was dialing.
func (fc *forwardConn) takeResetPending() bool {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	pending := fc.resetPending
	fc.resetPending = false
	return pending
}

func (fc *forwardConn) streamSnapshot() *stream {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	return fc.stream
}

// close ends the connection. A connection still dialing has no stream yet, so
// its downstream end is closed directly.
func (fc *forwardConn) close() {
	if s := fc.streamSnapshot(); s != nil {
		s.close()
		return
	}
	_ = fc.downstream.Close()
}

func (fc *forwardConn) snapshot() ForwardConn {
	fc.mu.Lock()
	upstreamLocal, s, dialing := fc.upstreamLocal, fc.stream, fc.dialing
	fc.mu.Unlock()
	out := ForwardConn{
		Remote:        fc.remote,
		UpstreamLocal: upstreamLocal,
		Accepted:      fc.accepted,
	}
	if s == nil {
		out.Open = dialing
		return out
	}
	out.Up = s.bytesUp()
	out.Down = s.bytesDown()
	out.Open = openStream(s)
	return out
}
