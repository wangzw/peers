package relayserver

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// pairGate blocks the first write after arm until releaseAll, so a test can
// time an action against a write that is held mid-flight. It is local to this
// file so the tests it serves also compile against the pre-fix tree, where the
// registration-order gate does not exist.
type pairGate struct {
	mu      sync.Mutex
	armed   bool
	blocked chan struct{}
	release chan struct{}
}

func newPairGate() *pairGate {
	return &pairGate{blocked: make(chan struct{}), release: make(chan struct{})}
}

func (g *pairGate) arm() {
	g.mu.Lock()
	g.armed = true
	g.mu.Unlock()
}

func (g *pairGate) wait() {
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

func (g *pairGate) releaseAll() {
	select {
	case <-g.release:
	default:
		close(g.release)
	}
}

type pairGatedListener struct {
	net.Listener
	gate *pairGate
}

func (l *pairGatedListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &pairGatedConn{Conn: c, gate: l.gate}, nil
}

type pairGatedConn struct {
	net.Conn
	gate *pairGate
}

func (c *pairGatedConn) Write(p []byte) (int, error) {
	c.gate.wait()
	return c.Conn.Write(p)
}

// newGatedServeDialEnv starts a served engine whose connection writes can be
// held, with an alice (dialer) and a bob (target) key.
func newGatedServeDialEnv(t *testing.T) (*serveDialEnv, *pairGate) {
	t.Helper()
	users := newMemUsers()
	users.add(keyHash(routingKey), KeyInfo{User: "alice", KeyID: "abcd1234", State: KeyValid})
	users.add(keyHash(bobKey), KeyInfo{User: "bob", KeyID: "wxyz2345", State: KeyValid})
	sink := &recordingSink{}
	store := &memoryUsageStore{}
	clock := newFakeClock(time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC))
	srv, err := New(validConfig(), Deps{
		Users:        users,
		Limits:       fixedLimits{limits: DefaultLimits()},
		Usage:        store,
		Events:       sink,
		DialerTagKey: [32]byte{1},
		Clock:        clock,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	base, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	gate := newPairGate()
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(&pairGatedListener{Listener: base, gate: gate}) }()
	env := &serveDialEnv{
		srv:    srv,
		addr:   base.Addr().String(),
		client: &http.Client{},
		errCh:  errCh,
		sink:   sink,
		store:  store,
		clock:  clock,
	}
	return env, gate
}

// stopGatedServe releases the gate, stops the engine and checks Serve returns.
func stopGatedServe(t *testing.T, env *serveDialEnv, gate *pairGate) {
	t.Helper()
	gate.releaseAll()
	if err := env.srv.Shutdown(context.Background()); err != nil {
		t.Errorf("Shutdown: %v", err)
	}
	select {
	case err := <-env.errCh:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("Serve returned %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Error("Serve did not return after Shutdown")
	}
}

// sinkDialFailed reports whether the sink recorded a DialFailed with reason.
func sinkDialFailed(sink *recordingSink, reason string) bool {
	for _, event := range sink.recorded() {
		if ev, ok := event.(DialFailed); ok && ev.CloseReason == reason {
			return true
		}
	}
	return false
}

// startDialAtAddr starts a dial request against a served address.
func startDialAtAddr(ctx context.Context, addr, key, rid string) <-chan dialCall {
	ch := make(chan dialCall, 1)
	go func() {
		client := &http.Client{}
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
		body := make([]byte, 0, 256)
		buf := make([]byte, 256)
		for {
			n, err := resp.Body.Read(buf)
			body = append(body, buf[:n]...)
			if err != nil {
				break
			}
		}
		ch <- dialCall{status: resp.StatusCode, body: body}
	}()
	return ch
}

// startDataConns opens both data connections concurrently and returns a channel
// that carries both results. It does not wait for the handshakes, so a test can
// hold the 101 write while the clients are still blockied reading it.
func startDataConns(ctx context.Context, addr, dialerToken, targetToken string) <-chan dataResult {
	results := make(chan dataResult, 2)
	go func() { results <- openDataConnAddr(ctx, addr, dialerToken) }()
	go func() { results <- openDataConnAddr(ctx, addr, targetToken) }()
	return results
}

// decodeErrorBody unmarshals a relayproto.ErrorBody.
func decodeErrorBody(data []byte, body *relayproto.ErrorBody) error {
	decoded, err := relayproto.DecodeErrorBody(data)
	if err != nil {
		return err
	}
	*body = decoded
	return nil
}
