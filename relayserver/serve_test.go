package relayserver

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"testing"

	"github.com/wangzw/peers/relayproto"
)

// serveOn starts the engine on a loopback listener.
func serveOn(t *testing.T, srv *Server) (string, <-chan error) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(l) }()
	return l.Addr().String(), errCh
}

func TestServeInfoAndShutdown(t *testing.T) {
	srv, _, _, _, _ := newRoutingServer(t)
	addr, errCh := serveOn(t, srv)

	resp, err := http.Get("http://" + addr + relayproto.PathInfo)
	if err != nil {
		t.Fatalf("get info: %v", err)
	}
	if resp.StatusCode != 200 {
		t.Fatalf("info status = %d", resp.StatusCode)
	}
	_ = resp.Body.Close()

	if err := srv.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if err := <-errCh; !errors.Is(err, http.ErrServerClosed) {
		t.Fatalf("Serve returned %v, want ErrServerClosed", err)
	}
	l2, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = l2.Close() }()
	if err := srv.Serve(l2); !errors.Is(err, http.ErrServerClosed) {
		t.Fatalf("second Serve returned %v, want ErrServerClosed", err)
	}
}

func TestServeAuthenticatedRequest(t *testing.T) {
	srv, _, _, _, _ := newRoutingServer(t)
	addr, _ := serveOn(t, srv)
	defer func() { _ = srv.Shutdown(context.Background()) }()

	req, _ := http.NewRequest(http.MethodPost, "http://"+addr+relayproto.PathNonces, nil)
	req.Header.Set("Authorization", "Bearer "+routingKey)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("nonce request: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("nonce status = %d", resp.StatusCode)
	}
}

func TestServeRelayFull(t *testing.T) {
	cfg := validConfig()
	cfg.MaxConnections = 1
	cfg.MaxUnauthenticated = 1
	srv, err := New(cfg, validDeps())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	addr, _ := serveOn(t, srv)
	defer func() { _ = srv.Shutdown(context.Background()) }()

	first, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("first connection: %v", err)
	}
	defer func() { _ = first.Close() }()

	second, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("second connection: %v", err)
	}
	defer func() { _ = second.Close() }()
	if _, err := second.Write([]byte("GET /v2/info HTTP/1.1\r\nHost: relay.example\r\n\r\n")); err != nil {
		t.Fatalf("write request: %v", err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(second), &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("relay_full status = %d", resp.StatusCode)
	}
	var body relayproto.ErrorBody
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if body.Error.Code != relayproto.CodeRelayFull || body.Error.Limit != relayproto.LimitMaxConnections {
		t.Fatalf("relay_full body = %+v", body.Error)
	}
}
