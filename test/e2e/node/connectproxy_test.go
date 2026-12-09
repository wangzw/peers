package node

import (
	"bufio"
	"bytes"
	"encoding/base64"
	"io"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"
)

// startEchoListener starts a TCP listener that echoes what it reads, and stops
// it at cleanup.
func startEchoListener(t *testing.T) net.Listener {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening for the echo upstream: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer func() { _ = conn.Close() }()
				_, _ = io.Copy(conn, conn)
			}()
		}
	}()
	return listener
}

// startTestConnectProxy starts a connect proxy and stops it at cleanup.
func startTestConnectProxy(t *testing.T, cfg ConnectProxyConfig) *ConnectProxy {
	t.Helper()
	if cfg.Listen == "" {
		cfg.Listen = "127.0.0.1:0"
	}
	proxy, err := StartConnectProxy(cfg)
	if err != nil {
		t.Fatalf("starting the connect proxy: %v", err)
	}
	t.Cleanup(func() { _ = proxy.Close() })
	return proxy
}

// dialConnectProxy opens one CONNECT through proxy and returns its status code
// and the reader over the connection after the answer's header block.
func dialConnectProxy(t *testing.T, addr, target, auth string) (int, net.Conn, *bufio.Reader) {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dialing the proxy at %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("setting the connection deadline: %v", err)
	}
	var req strings.Builder
	req.WriteString("CONNECT " + target + " HTTP/1.1\r\nHost: " + target + "\r\n")
	if auth != "" {
		req.WriteString("Proxy-Authorization: " + auth + "\r\n")
	}
	req.WriteString("\r\n")
	if _, err := io.WriteString(conn, req.String()); err != nil {
		t.Fatalf("writing the CONNECT: %v", err)
	}
	reader := bufio.NewReader(conn)
	line, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("reading the status line: %v", err)
	}
	fields := strings.Fields(line)
	if len(fields) < 2 || !strings.HasPrefix(fields[0], "HTTP/") {
		t.Fatalf("status line = %q, want an HTTP status line", line)
	}
	status, err := strconv.Atoi(fields[1])
	if err != nil {
		t.Fatalf("status code in %q: %v", line, err)
	}
	for {
		header, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("reading the answer's headers: %v", err)
		}
		if header == "\r\n" || header == "\n" {
			break
		}
	}
	return status, conn, reader
}

func TestConnectProxyTunnelsBothWays(t *testing.T) {
	echo := startEchoListener(t)
	proxy := startTestConnectProxy(t, ConnectProxyConfig{})
	status, conn, reader := dialConnectProxy(t, proxy.Addr(), echo.Addr().String(), "")
	if status != 200 {
		t.Fatalf("status = %d, want 200", status)
	}
	payload := []byte("hello through the tunnel")
	if _, err := conn.Write(payload); err != nil {
		t.Fatalf("writing through the tunnel: %v", err)
	}
	got := make([]byte, len(payload))
	if _, err := io.ReadFull(reader, got); err != nil {
		t.Fatalf("reading the echo: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Errorf("echo = %q, want %q", got, payload)
	}
	records := proxy.Connects()
	if len(records) != 1 {
		t.Fatalf("connect records = %+v, want one", records)
	}
	if want := (ConnectRecord{Target: echo.Addr().String(), Status: 200}); records[0] != want {
		t.Errorf("record = %+v, want %+v", records[0], want)
	}
}

func TestConnectProxyRequiresAuth(t *testing.T) {
	const credentials = "user:pass"
	echo := startEchoListener(t)
	proxy := startTestConnectProxy(t, ConnectProxyConfig{RequireAuth: credentials})

	t.Run("no credentials", func(t *testing.T) {
		status, _, _ := dialConnectProxy(t, proxy.Addr(), echo.Addr().String(), "")
		if status != 407 {
			t.Fatalf("status = %d, want 407", status)
		}
	})
	t.Run("wrong credentials", func(t *testing.T) {
		wrong := "Basic " + base64.StdEncoding.EncodeToString([]byte("user:wrong"))
		status, _, _ := dialConnectProxy(t, proxy.Addr(), echo.Addr().String(), wrong)
		if status != 407 {
			t.Fatalf("status = %d, want 407", status)
		}
	})
	t.Run("right credentials", func(t *testing.T) {
		right := "Basic " + base64.StdEncoding.EncodeToString([]byte(credentials))
		status, conn, reader := dialConnectProxy(t, proxy.Addr(), echo.Addr().String(), right)
		if status != 200 {
			t.Fatalf("status = %d, want 200", status)
		}
		if _, err := conn.Write([]byte("x")); err != nil {
			t.Fatalf("writing through the tunnel: %v", err)
		}
		got := make([]byte, 1)
		if _, err := io.ReadFull(reader, got); err != nil {
			t.Fatalf("reading the echo: %v", err)
		}
		if got[0] != 'x' {
			t.Errorf("echo = %q, want %q", got, "x")
		}
	})

	records := proxy.Connects()
	if len(records) != 3 {
		t.Fatalf("connect records = %+v, want three", records)
	}
	wantCredentials := []bool{false, true, true}
	for i, want := range wantCredentials {
		if records[i].HasCredentials != want {
			t.Errorf("record %d HasCredentials = %v, want %v", i, records[i].HasCredentials, want)
		}
	}
}

func TestConnectProxyAnswersAStatus(t *testing.T) {
	proxy := startTestConnectProxy(t, ConnectProxyConfig{Status: 403})
	status, _, _ := dialConnectProxy(t, proxy.Addr(), "relay.example.net:443", "")
	if status != 403 {
		t.Fatalf("status = %d, want 403", status)
	}
	records := proxy.Connects()
	if len(records) != 1 {
		t.Fatalf("connect records = %+v, want one", records)
	}
	if want := (ConnectRecord{Target: "relay.example.net:443", Status: 403}); records[0] != want {
		t.Errorf("record = %+v, want %+v", records[0], want)
	}
}

func TestConnectProxyRedirects(t *testing.T) {
	const target = "relay.example.net:443"
	echo := startEchoListener(t)
	proxy := startTestConnectProxy(t, ConnectProxyConfig{Redirect: map[string]string{target: echo.Addr().String()}})
	status, conn, reader := dialConnectProxy(t, proxy.Addr(), target, "")
	if status != 200 {
		t.Fatalf("status = %d, want 200", status)
	}
	if _, err := conn.Write([]byte("redirected")); err != nil {
		t.Fatalf("writing through the tunnel: %v", err)
	}
	got := make([]byte, len("redirected"))
	if _, err := io.ReadFull(reader, got); err != nil {
		t.Fatalf("reading the echo: %v", err)
	}
	if string(got) != "redirected" {
		t.Errorf("echo = %q, want the redirected tunnel's bytes", got)
	}
	records := proxy.Connects()
	if len(records) != 1 || records[0].Target != target || records[0].Status != 200 {
		t.Errorf("connect records = %+v, want one CONNECT for %q answered 200", records, target)
	}
}

func TestConnectProxyRejectsNonConnect(t *testing.T) {
	proxy := startTestConnectProxy(t, ConnectProxyConfig{})
	conn, err := net.Dial("tcp", proxy.Addr())
	if err != nil {
		t.Fatalf("dialing the proxy: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := io.WriteString(conn, "GET / HTTP/1.1\r\nHost: relay.example.net\r\n\r\n"); err != nil {
		t.Fatalf("writing the request: %v", err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	buf := make([]byte, 1)
	if _, err := conn.Read(buf); err == nil {
		t.Error("the proxy answered a request that is not a CONNECT")
	}
	if records := proxy.Connects(); len(records) != 0 {
		t.Errorf("connect records = %+v, want none", records)
	}
}
