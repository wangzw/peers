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

	"github.com/wangzw/peers/pkg/relay/relayproto"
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

// TestShutdownBeforeRegistrationStreamStartsSendsClosing checks that a
// registration whose client has already read registered still receives a
// closing event when Shutdown begins after authentication and before
// runRegistration. The registered write is held so Shutdown lands in that
// window; the client must read closing(relay_stopping) before EOF.
func TestShutdownBeforeRegistrationStreamStartsSendsClosing(t *testing.T) {
	users := newMemUsers()
	users.add(keyHash(routingKey), KeyInfo{User: "alice", KeyID: "abcd1234", State: KeyValid})
	users.add(keyHash(bobKey), KeyInfo{User: "bob", KeyID: "wxyz2345", State: KeyValid})
	srv, err := New(validConfig(), Deps{
		Users:        users,
		Limits:       fixedLimits{limits: DefaultLimits()},
		DialerTagKey: [32]byte{1},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	base, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	gate := newWriteGate()
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(&gatedListener{Listener: base, gate: gate}) }()
	defer func() {
		gate.releaseUnblocked()
		_ = srv.Shutdown(context.Background())
		select {
		case err := <-errCh:
			if err != nil && !errors.Is(err, http.ErrServerClosed) {
				t.Errorf("Serve returned %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("Serve did not return")
		}
	}()
	addr := base.Addr().String()
	client := &http.Client{Transport: &http.Transport{}}

	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 16)
	nonceReq, _ := http.NewRequest(http.MethodPost, "http://"+addr+relayproto.PathNonces, nil)
	nonceReq.Header.Set("Authorization", "Bearer "+bobKey)
	nonceResp, err := client.Do(nonceReq)
	if err != nil {
		t.Fatalf("nonce: %v", err)
	}
	nonceBody, _ := io.ReadAll(nonceResp.Body)
	_ = nonceResp.Body.Close()
	nonce, err := relayproto.DecodeNonce(nonceBody)
	if err != nil {
		t.Fatalf("decode nonce: %v", err)
	}
	body := f.registrationBody(t, cfg.Address, nonce.Nonce, f.rid)

	regClient := &http.Client{Transport: &http.Transport{}}
	gate.arm()
	respCh := make(chan *http.Response, 1)
	regErr := make(chan error, 1)
	go func() {
		req, err := http.NewRequest(http.MethodPost, "http://"+addr+relayproto.PathRegistrations, bytes.NewReader(body))
		if err != nil {
			regErr <- err
			return
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "text/event-stream")
		req.Header.Set("Authorization", "Bearer "+bobKey)
		resp, err := regClient.Do(req)
		if err != nil {
			regErr <- err
			return
		}
		respCh <- resp
	}()
	select {
	case <-gate.blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("the registered event was not held at the write")
	}

	shutdownDone := make(chan error, 1)
	go func() { shutdownDone <- srv.Shutdown(context.Background()) }()
	deadline := time.Now().Add(5 * time.Second)
	for !sessionsStopped(srv) {
		if time.Now().After(deadline) {
			t.Fatal("Shutdown did not stop new long-lived connections")
		}
		time.Sleep(time.Millisecond)
	}
	gate.releaseUnblocked()

	var resp *http.Response
	select {
	case resp = <-respCh:
	case err := <-regErr:
		t.Fatalf("registration request: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("the registration request did not return")
	}
	defer func() { _ = resp.Body.Close() }()
	reader := bufio.NewReader(resp.Body)
	readSSEEvent(t, reader, relayproto.EventRegistered)
	data := readSSEEvent(t, reader, relayproto.EventClosing)
	event, err := relayproto.DecodeEvent(relayproto.EventClosing, data)
	if err != nil {
		t.Fatalf("decode closing: %v", err)
	}
	if reason := event.(relayproto.Closing).Reason; reason != relayproto.ReasonRelayStopping {
		t.Fatalf("closing reason = %q, want %q", reason, relayproto.ReasonRelayStopping)
	}
	select {
	case err := <-shutdownDone:
		if err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Shutdown did not return")
	}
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

// TestRegistrationInstalledBeforeRegisteredWrite checks that a dial sent while
// the registered event is being written finds the registration and is queued
// behind it, so the registration is installed before the event leaves.
func TestRegistrationInstalledBeforeRegisteredWrite(t *testing.T) {
	users := newMemUsers()
	users.add(keyHash(routingKey), KeyInfo{User: "alice", KeyID: "abcd1234", State: KeyValid})
	users.add(keyHash(bobKey), KeyInfo{User: "bob", KeyID: "wxyz2345", State: KeyValid})
	srv, err := New(validConfig(), Deps{
		Users:        users,
		Limits:       fixedLimits{limits: DefaultLimits()},
		DialerTagKey: [32]byte{1},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	base, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	gate := newWriteGate()
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(&gatedListener{Listener: base, gate: gate}) }()
	defer func() {
		gate.releaseUnblocked()
		_ = srv.Shutdown(context.Background())
		select {
		case err := <-errCh:
			if err != nil && !errors.Is(err, http.ErrServerClosed) {
				t.Errorf("Serve returned %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("Serve did not return")
		}
	}()
	addr := base.Addr().String()
	client := &http.Client{Transport: &http.Transport{}}

	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 15)
	// The nonce is bound to the registering user.
	nonceReq, _ := http.NewRequest(http.MethodPost, "http://"+addr+relayproto.PathNonces, nil)
	nonceReq.Header.Set("Authorization", "Bearer "+bobKey)
	nonceResp, err := client.Do(nonceReq)
	if err != nil {
		t.Fatalf("nonce: %v", err)
	}
	nonceBody, _ := io.ReadAll(nonceResp.Body)
	_ = nonceResp.Body.Close()
	if nonceResp.StatusCode != http.StatusCreated {
		t.Fatalf("nonce status = %d", nonceResp.StatusCode)
	}
	nonce, err := relayproto.DecodeNonce(nonceBody)
	if err != nil {
		t.Fatalf("decode nonce: %v", err)
	}
	body := f.registrationBody(t, cfg.Address, nonce.Nonce, f.rid)

	regClient := &http.Client{Transport: &http.Transport{}}
	gate.arm()
	type regResult struct {
		resp *http.Response
		err  error
	}
	regCh := make(chan regResult, 1)
	go func() {
		req, err := http.NewRequest(http.MethodPost, "http://"+addr+relayproto.PathRegistrations, bytes.NewReader(body))
		if err != nil {
			regCh <- regResult{err: err}
			return
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "text/event-stream")
		req.Header.Set("Authorization", "Bearer "+bobKey)
		resp, err := regClient.Do(req)
		regCh <- regResult{resp: resp, err: err}
	}()
	select {
	case <-gate.blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("the registered event was not held at the write")
	}

	// The dial is sent while the registered write is held. The registration is
	// installed before that write, so the dial finds it.
	dialCtx, dialCancel := context.WithCancel(context.Background())
	defer dialCancel()
	dialCh := startDialAt(dialCtx, client, addr, routingKey, f.rid)
	select {
	case call := <-dialCh:
		t.Fatalf("the dial answered %d while the registered event was being written", call.status)
	case <-time.After(200 * time.Millisecond):
	}

	gate.releaseUnblocked()
	var rr regResult
	select {
	case rr = <-regCh:
	case <-time.After(5 * time.Second):
		t.Fatal("the registration request did not return")
	}
	if rr.err != nil {
		t.Fatalf("registration request: %v", rr.err)
	}
	defer func() { _ = rr.resp.Body.Close() }()
	reader := bufio.NewReader(rr.resp.Body)
	readSSEEvent(t, reader, relayproto.EventRegistered)
	data := readSSEEvent(t, reader, relayproto.EventDial)
	dialCancel()
	if _, err := relayproto.DecodeEvent(relayproto.EventDial, data); err != nil {
		t.Fatalf("decode dial: %v", err)
	}
	<-dialCh
}
