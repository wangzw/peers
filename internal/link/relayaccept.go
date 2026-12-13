package link

import (
	"net"
	"sync"

	"github.com/wangzw/peers/internal/relayclient"
)

// AcceptRelayed hands a relayed connection that the relay client joined to the
// inbound path. It returns at once and closes c when it does not admit it: a
// file-transfer connection, which no relayed path carries yet, with no relay
// client configured, or after Close. An admitted connection is tracked in the
// unauthenticated registry here, with its connection type, so its first-frame
// deadline and the connection caps count from this call, and is then queued for
// the gRPC server on the same path a TCP connection takes.
func (l *Link) AcceptRelayed(c net.Conn, purpose relayclient.Purpose) {
	if c == nil {
		return
	}
	if purpose == relayclient.PurposeFile {
		_ = c.Close()
		return
	}

	l.mu.Lock()
	if l.closed || l.relays == nil {
		l.mu.Unlock()
		_ = c.Close()
		return
	}
	ln := l.relayLis
	if ln == nil {
		ln = newRelayListener()
		l.relayLis = ln
		server := l.server
		l.wg.Add(1)
		go func() {
			defer l.wg.Done()
			_ = server.Serve(ln)
		}()
	}
	l.mu.Unlock()

	t := l.unauth.trackRelayed(c, purpose)
	if !ln.push(t) {
		_ = t.Close()
	}
}

// relayListener serves the connections AcceptRelayed queued for the gRPC server.
// Its connections are already tracked, so Accept returns them without tracking
// them again.
type relayListener struct {
	mu     sync.Mutex
	queue  []net.Conn
	closed bool
	wake   chan struct{}
	done   chan struct{}
}

func newRelayListener() *relayListener {
	return &relayListener{
		wake: make(chan struct{}, 1),
		done: make(chan struct{}),
	}
}

// push queues c and returns false when the listener is closed, leaving c with
// the caller.
func (l *relayListener) push(c net.Conn) bool {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return false
	}
	l.queue = append(l.queue, c)
	l.mu.Unlock()

	select {
	case l.wake <- struct{}{}:
	default:
	}
	return true
}

func (l *relayListener) Accept() (net.Conn, error) {
	for {
		l.mu.Lock()
		if len(l.queue) > 0 {
			c := l.queue[0]
			l.queue[0] = nil
			l.queue = l.queue[1:]
			l.mu.Unlock()
			return c, nil
		}
		closed := l.closed
		done := l.done
		l.mu.Unlock()
		if closed {
			return nil, net.ErrClosed
		}
		select {
		case <-l.wake:
		case <-done:
		}
	}
}

// Close stops the listener and closes every connection still queued.
func (l *relayListener) Close() error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil
	}
	l.closed = true
	queued := l.queue
	l.queue = nil
	close(l.done)
	l.mu.Unlock()

	for _, c := range queued {
		_ = c.Close()
	}
	return nil
}

func (l *relayListener) Addr() net.Addr { return relayListenerAddr{} }

type relayListenerAddr struct{}

func (relayListenerAddr) Network() string { return "relay" }
func (relayListenerAddr) String() string  { return "relay" }
