package ctl_test

import (
	"bufio"
	"encoding/base64"
	"io"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/ctl"
)

// ctlConnectEchoUpstream starts a TCP listener that echoes what it reads, and
// stops it at cleanup.
func ctlConnectEchoUpstream(t *testing.T) net.Listener {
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

// ctlDialConnect opens one CONNECT through addr and returns its status code and
// the reader over the connection after the answer's header block.
func ctlDialConnect(t *testing.T, addr, target, auth string) (int, net.Conn, *bufio.Reader) {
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

func TestCtlConnectProxyTunnels(t *testing.T) {
	_, client := newTestAgent(t)
	ctx := t.Context()
	echo := ctlConnectEchoUpstream(t)
	res, err := client.ConnectProxyStart(ctx, ctl.ConnectProxyStartRequest{ID: "p", Listen: "127.0.0.1:0"})
	if err != nil {
		t.Fatalf("starting the connect proxy: %v", err)
	}

	status, conn, reader := ctlDialConnect(t, res.Addr, echo.Addr().String(), "")
	if status != 200 {
		t.Fatalf("status = %d, want 200", status)
	}
	payload := []byte("through the tunnel")
	if _, err := conn.Write(payload); err != nil {
		t.Fatalf("writing through the tunnel: %v", err)
	}
	got := make([]byte, len(payload))
	if _, err := io.ReadFull(reader, got); err != nil {
		t.Fatalf("reading the echo: %v", err)
	}
	if string(got) != string(payload) {
		t.Errorf("echo = %q, want %q", got, payload)
	}

	records, err := client.ConnectProxyConnects(ctx, ctl.ConnectProxyIDRequest{ID: "p"})
	if err != nil {
		t.Fatalf("reading the connect records: %v", err)
	}
	if len(records.Connects) != 1 {
		t.Fatalf("connect records = %+v, want one", records.Connects)
	}
	if want := (ctl.ConnectProxyConnect{Target: echo.Addr().String(), Status: 200}); records.Connects[0] != want {
		t.Errorf("record = %+v, want %+v", records.Connects[0], want)
	}

	if _, err := client.ConnectProxyStart(ctx, ctl.ConnectProxyStartRequest{ID: "p", Listen: "127.0.0.1:0"}); err == nil {
		t.Fatal("starting connect proxy p a second time succeeded")
	}
	if _, err := client.ConnectProxyConnects(ctx, ctl.ConnectProxyIDRequest{ID: "missing"}); err == nil {
		t.Fatal("ConnectProxyConnects on an unknown id succeeded")
	}
	if err := client.ConnectProxyStop(ctx, ctl.ConnectProxyIDRequest{ID: "missing"}); err == nil {
		t.Fatal("ConnectProxyStop on an unknown id succeeded")
	}
	if err := client.ConnectProxyStop(ctx, ctl.ConnectProxyIDRequest{ID: "p"}); err != nil {
		t.Fatalf("stopping the connect proxy: %v", err)
	}
}

func TestCtlConnectProxyRequiresAuth(t *testing.T) {
	_, client := newTestAgent(t)
	ctx := t.Context()
	res, err := client.ConnectProxyStart(ctx, ctl.ConnectProxyStartRequest{ID: "p", Listen: "127.0.0.1:0", RequireAuth: "user:pass"})
	if err != nil {
		t.Fatalf("starting the connect proxy: %v", err)
	}
	status, _, _ := ctlDialConnect(t, res.Addr, "relay.example.net:443", "")
	if status != 407 {
		t.Fatalf("status without credentials = %d, want 407", status)
	}
	wrong := "Basic " + base64.StdEncoding.EncodeToString([]byte("user:wrong"))
	status, _, _ = ctlDialConnect(t, res.Addr, "relay.example.net:443", wrong)
	if status != 407 {
		t.Fatalf("status with wrong credentials = %d, want 407", status)
	}
	records, err := client.ConnectProxyConnects(ctx, ctl.ConnectProxyIDRequest{ID: "p"})
	if err != nil {
		t.Fatalf("reading the connect records: %v", err)
	}
	want := []bool{false, true}
	if len(records.Connects) != len(want) {
		t.Fatalf("connect records = %+v, want %d", records.Connects, len(want))
	}
	for i, got := range want {
		if records.Connects[i].HasCredentials != got {
			t.Errorf("record %d HasCredentials = %v, want %v", i, records.Connects[i].HasCredentials, got)
		}
	}
}
