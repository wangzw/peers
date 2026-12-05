package relayserver

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/relayproto"
)

// writeGate blocks the first write after arm until it is released.
type writeGate struct {
	mu      sync.Mutex
	armed   bool
	blocked chan struct{}
	release chan struct{}
}

func newWriteGate() *writeGate {
	return &writeGate{blocked: make(chan struct{}), release: make(chan struct{})}
}

// arm makes the first write after the call block.
func (g *writeGate) arm() {
	g.mu.Lock()
	g.armed = true
	g.mu.Unlock()
}

// wait blocks the first write after arm until release.
func (g *writeGate) wait() {
	g.mu.Lock()
	if !g.armed {
		g.mu.Unlock()
		return
	}
	g.armed = false
	close(g.blocked)
	g.mu.Unlock()
	<-g.release
}

// releaseUnblocked lets every blocked and later write through.
func (g *writeGate) releaseUnblocked() {
	select {
	case <-g.release:
	default:
		close(g.release)
	}
}

// gatedListener wraps accepted connections so their next write can be held.
type gatedListener struct {
	net.Listener
	gate *writeGate
}

func (l *gatedListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &gatedConn{Conn: c, gate: l.gate}, nil
}

type gatedConn struct {
	net.Conn
	gate *writeGate
}

func (c *gatedConn) Write(p []byte) (int, error) {
	c.gate.wait()
	return c.Conn.Write(p)
}

// sessionsStopped reports whether the engine refuses new long-lived
// connections, which Shutdown arranges just after it marks itself stopped.
func sessionsStopped(s *Server) bool {
	s.sessions.mu.Lock()
	defer s.sessions.mu.Unlock()
	return s.sessions.closed
}


// startDialAt starts a dial against a served address and returns its result.
func startDialAt(ctx context.Context, client *http.Client, addr, key, rid string) <-chan dialCall {
	ch := make(chan dialCall, 1)
	go func() {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+addr+relayproto.PathDials, strings.NewReader(`{"rendezvous_id":"`+rid+`"}`))
		if err != nil {
			ch <- dialCall{err: err}
			return
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+key)
		resp, err := client.Do(req)
		if err != nil {
			ch <- dialCall{err: err}
			return
		}
		defer func() { _ = resp.Body.Close() }()
		body, _ := io.ReadAll(resp.Body)
		ch <- dialCall{status: resp.StatusCode, body: body}
	}()
	return ch
}

