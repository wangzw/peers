package relayws

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"
)

type scripted struct {
	addr string
	req  chan string
}

func newScripted(t *testing.T, handle func(req string, c net.Conn)) *scripted {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	s := &scripted{addr: ln.Addr().String(), req: make(chan string, 1)}
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer func() { _ = c.Close() }()
		r := readHTTPHead(c)
		s.req <- r
		handle(r, c)
	}()
	return s
}

func dialRaw(t *testing.T, addr string) net.Conn {
	t.Helper()
	nc, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = nc.Close() })
	return nc
}

func mustURL(t *testing.T, s string) *url.URL {
	t.Helper()
	u, err := url.Parse(s)
	if err != nil {
		t.Fatal(err)
	}
	return u
}

func requestLine(req string) string {
	line, _, _ := strings.Cut(req, "\r\n")
	return line
}

func headerValue(req, name string) string {
	for _, line := range strings.Split(req, "\r\n") {
		k, v, ok := strings.Cut(line, ":")
		if ok && strings.EqualFold(strings.TrimSpace(k), name) {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func headerPresent(req, name string) bool {
	for _, line := range strings.Split(req, "\r\n") {
		k, _, ok := strings.Cut(line, ":")
		if ok && strings.EqualFold(strings.TrimSpace(k), name) {
			return true
		}
	}
	return false
}

func response101(key, extra string) string {
	return "HTTP/1.1 101 Switching Protocols\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Accept: " + testAccept(key) + "\r\n" +
		"Sec-WebSocket-Protocol: " + testSubprotocol + "\r\n" +
		extra +
		"\r\n"
}

func TestClientHandshake(t *testing.T) {
	s := newScripted(t, func(req string, c net.Conn) {
		key := headerValue(req, "Sec-WebSocket-Key")
		_, _ = c.Write([]byte(response101(key, "")))
	})
	nc := dialRaw(t, s.addr)
	header := http.Header{
		"Authorization": {"Bearer test-token"},
		"X-Custom":      {"yes"},
	}
	conn, resp, err := Client(context.Background(), nc, ClientRequest{
		URL:         mustURL(t, "ws://"+s.addr+"/v2/connect"),
		Subprotocol: testSubprotocol,
		Header:      header,
	})
	if err != nil {
		t.Fatalf("Client: %v", err)
	}
	if conn == nil {
		t.Fatal("Client returned no Conn")
	}
	if resp == nil || resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("response = %+v, want 101", resp)
	}
	_ = conn.Close()

	req := <-s.req
	if got, want := requestLine(req), "GET /v2/connect HTTP/1.1"; got != want {
		t.Errorf("request line = %q, want %q", got, want)
	}
	for _, tc := range []struct{ name, want string }{
		{"Host", s.addr},
		{"Upgrade", "websocket"},
		{"Connection", "Upgrade"},
		{"Sec-WebSocket-Version", "13"},
		{"Sec-WebSocket-Protocol", testSubprotocol},
		{"Authorization", "Bearer test-token"},
		{"X-Custom", "yes"},
	} {
		if got := headerValue(req, tc.name); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.name, got, tc.want)
		}
	}
	key, err := base64.StdEncoding.DecodeString(headerValue(req, "Sec-WebSocket-Key"))
	if err != nil || len(key) != 16 {
		t.Errorf("Sec-WebSocket-Key decodes to %d bytes, %v; want 16, nil", len(key), err)
	}
	if headerPresent(req, "Origin") {
		t.Errorf("request carries an Origin header:\n%s", req)
	}
	if headerPresent(req, "Sec-WebSocket-Extensions") {
		t.Errorf("request offers an extension:\n%s", req)
	}
}

func TestClientNon101(t *testing.T) {
	s := newScripted(t, func(req string, c net.Conn) {
		_, _ = c.Write([]byte("HTTP/1.1 503 Service Unavailable\r\n" +
			"Content-Length: 11\r\n" +
			"X-Reason: busy\r\n\r\n" +
			"error-body!"))
	})
	nc := dialRaw(t, s.addr)
	conn, resp, err := Client(context.Background(), nc, ClientRequest{
		URL:         mustURL(t, "ws://"+s.addr+"/v2/connect"),
		Subprotocol: testSubprotocol,
	})
	if conn != nil {
		t.Errorf("Client returned a Conn for a non-101 answer")
	}
	if !errors.Is(err, ErrHandshake) {
		t.Fatalf("Client error = %v, want ErrHandshake", err)
	}
	if resp == nil || resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("response = %+v, want a 503", resp)
	}
	body, _ := io.ReadAll(resp.Body)
	if string(body) != "error-body!" {
		t.Errorf("body = %q, want %q", body, "error-body!")
	}
	assertStillOpen(t, nc)
}

func TestClientNon101BodyLimited(t *testing.T) {
	big := bytes.Repeat([]byte("a"), 5000)
	s := newScripted(t, func(req string, c net.Conn) {
		_, _ = c.Write([]byte("HTTP/1.1 500 Internal Server Error\r\nContent-Length: 5000\r\n\r\n"))
		_, _ = c.Write(big)
	})
	nc := dialRaw(t, s.addr)
	_, resp, err := Client(context.Background(), nc, ClientRequest{
		URL:         mustURL(t, "ws://"+s.addr+"/v2/connect"),
		Subprotocol: testSubprotocol,
	})
	if !errors.Is(err, ErrHandshake) || resp == nil {
		t.Fatalf("Client = (%v, %v), want a response and ErrHandshake", resp, err)
	}
	body, _ := io.ReadAll(resp.Body)
	if len(body) != 4<<10 {
		t.Errorf("body length = %d, want %d", len(body), 4<<10)
	}
	assertStillOpen(t, nc)
}

func TestClientRefusalBodyChunked(t *testing.T) {
	stall := make(chan struct{})
	defer close(stall)
	s := newScripted(t, func(req string, c net.Conn) {
		_, _ = c.Write([]byte("HTTP/1.1 503 Service Unavailable\r\n" +
			"Transfer-Encoding: chunked\r\n\r\n" +
			"5\r\nhello\r\n0\r\n\r\n"))
		<-stall
	})
	nc := dialRaw(t, s.addr)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	_, resp, err := Client(ctx, nc, ClientRequest{
		URL:         mustURL(t, "ws://"+s.addr+"/v2/connect"),
		Subprotocol: testSubprotocol,
	})
	if !errors.Is(err, ErrHandshake) {
		t.Fatalf("Client error = %v, want ErrHandshake", err)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Client waited for the peer to close instead of the chunked terminator: %v", err)
	}
	if resp == nil {
		t.Fatal("Client returned no response")
	}
	body, _ := io.ReadAll(resp.Body)
	if string(body) != "hello" {
		t.Errorf("body = %q, want the decoded chunked body %q", body, "hello")
	}
	assertStillOpen(t, nc)
}

func TestClientRefusalBodyChunkedStalled(t *testing.T) {
	stall := make(chan struct{})
	defer close(stall)
	s := newScripted(t, func(req string, c net.Conn) {
		_, _ = c.Write([]byte("HTTP/1.1 503 Service Unavailable\r\n" +
			"Transfer-Encoding: chunked\r\n\r\n" +
			"5\r\nhel"))
		<-stall
	})
	nc := dialRaw(t, s.addr)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, resp, err := Client(ctx, nc, ClientRequest{
		URL:         mustURL(t, "ws://"+s.addr+"/v2/connect"),
		Subprotocol: testSubprotocol,
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Client error = %v, want context.DeadlineExceeded", err)
	}
	if resp == nil {
		t.Errorf("Client returned no response")
	}
	assertStillOpen(t, nc)
}

func TestClientRefusalBodyNoBodyStatus(t *testing.T) {
	for _, status := range []string{"100 Continue", "204 No Content", "304 Not Modified"} {
		t.Run(status, func(t *testing.T) {
			stall := make(chan struct{})
			defer close(stall)
			s := newScripted(t, func(req string, c net.Conn) {
				_, _ = c.Write([]byte("HTTP/1.1 " + status + "\r\nContent-Length: 5\r\n\r\nhello"))
				<-stall
			})
			nc := dialRaw(t, s.addr)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, resp, err := Client(ctx, nc, ClientRequest{
				URL:         mustURL(t, "ws://"+s.addr+"/v2/connect"),
				Subprotocol: testSubprotocol,
			})
			if !errors.Is(err, ErrHandshake) {
				t.Fatalf("Client error = %v, want ErrHandshake", err)
			}
			if resp == nil {
				t.Fatal("Client returned no response")
			}
			body, _ := io.ReadAll(resp.Body)
			if len(body) != 0 {
				t.Errorf("body = %q, want an empty body", body)
			}
			assertStillOpen(t, nc)
		})
	}
}

func TestClientRejects101(t *testing.T) {
	cases := []struct {
		name string
		resp func(key string) string
	}{
		{
			name: "missing subprotocol",
			resp: func(key string) string {
				return "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + testAccept(key) + "\r\n\r\n"
			},
		},
		{
			name: "wrong accept",
			resp: func(string) string {
				return "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + testAccept("other") + "\r\nSec-WebSocket-Protocol: " + testSubprotocol + "\r\n\r\n"
			},
		},
		{
			name: "extension header",
			resp: func(key string) string {
				return response101(key, "Sec-WebSocket-Extensions: permessage-deflate\r\n")
			},
		},
		{
			name: "wrong upgrade",
			resp: func(key string) string {
				return "HTTP/1.1 101 Switching Protocols\r\nUpgrade: h2c\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + testAccept(key) + "\r\nSec-WebSocket-Protocol: " + testSubprotocol + "\r\n\r\n"
			},
		},
		{
			name: "missing connection",
			resp: func(key string) string {
				return "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: " + testAccept(key) + "\r\nSec-WebSocket-Protocol: " + testSubprotocol + "\r\n\r\n"
			},
		},
		{
			name: "subprotocol wrong case",
			resp: func(key string) string {
				return "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + testAccept(key) + "\r\nSec-WebSocket-Protocol: " + strings.ToUpper(testSubprotocol) + "\r\n\r\n"
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := newScripted(t, func(req string, c net.Conn) {
				_, _ = c.Write([]byte(tc.resp(headerValue(req, "Sec-WebSocket-Key"))))
			})
			nc := dialRaw(t, s.addr)
			conn, resp, err := Client(context.Background(), nc, ClientRequest{
				URL:         mustURL(t, "ws://"+s.addr+"/v2/connect"),
				Subprotocol: testSubprotocol,
			})
			if conn != nil {
				t.Errorf("Client returned a Conn")
			}
			if !errors.Is(err, ErrHandshake) {
				t.Fatalf("Client error = %v, want ErrHandshake", err)
			}
			if resp == nil || resp.StatusCode != http.StatusSwitchingProtocols {
				t.Errorf("response = %+v, want the parsed 101", resp)
			}
			assertStillOpen(t, nc)
		})
	}
}

func TestClientHeaderBound(t *testing.T) {
	t.Run("default", func(t *testing.T) {
		s := newScripted(t, func(req string, c net.Conn) {
			key := headerValue(req, "Sec-WebSocket-Key")
			_, _ = c.Write([]byte(response101(key, "X-Big: "+strings.Repeat("a", 9000)+"\r\n")))
		})
		nc := dialRaw(t, s.addr)
		_, resp, err := Client(context.Background(), nc, ClientRequest{
			URL:         mustURL(t, "ws://"+s.addr+"/v2/connect"),
			Subprotocol: testSubprotocol,
		})
		if !errors.Is(err, ErrHandshake) {
			t.Fatalf("Client error = %v, want ErrHandshake", err)
		}
		if resp != nil {
			t.Errorf("Client returned a response over the header bound")
		}
		assertStillOpen(t, nc)
	})

	t.Run("set", func(t *testing.T) {
		s := newScripted(t, func(req string, c net.Conn) {
			key := headerValue(req, "Sec-WebSocket-Key")
			_, _ = c.Write([]byte(response101(key, "")))
		})
		nc := dialRaw(t, s.addr)
		_, resp, err := Client(context.Background(), nc, ClientRequest{
			URL:                    mustURL(t, "ws://"+s.addr+"/v2/connect"),
			Subprotocol:            testSubprotocol,
			MaxResponseHeaderBytes: 32,
		})
		if !errors.Is(err, ErrHandshake) {
			t.Fatalf("Client error = %v, want ErrHandshake", err)
		}
		if resp != nil {
			t.Errorf("Client returned a response over the header bound")
		}
		assertStillOpen(t, nc)
	})
}

func TestClientContext(t *testing.T) {
	t.Run("deadline", func(t *testing.T) {
		stall := make(chan struct{})
		defer close(stall)
		s := newScripted(t, func(req string, c net.Conn) { <-stall })
		nc := dialRaw(t, s.addr)
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		_, _, err := Client(ctx, nc, ClientRequest{
			URL:         mustURL(t, "ws://"+s.addr+"/v2/connect"),
			Subprotocol: testSubprotocol,
		})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Client error = %v, want context.DeadlineExceeded", err)
		}
		assertStillOpen(t, nc)
	})

	t.Run("cancel", func(t *testing.T) {
		stall := make(chan struct{})
		defer close(stall)
		s := newScripted(t, func(req string, c net.Conn) { <-stall })
		nc := dialRaw(t, s.addr)
		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			time.Sleep(50 * time.Millisecond)
			cancel()
		}()
		_, _, err := Client(ctx, nc, ClientRequest{
			URL:         mustURL(t, "ws://"+s.addr+"/v2/connect"),
			Subprotocol: testSubprotocol,
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Client error = %v, want context.Canceled", err)
		}
		assertStillOpen(t, nc)
	})
}

func assertStillOpen(t *testing.T, nc net.Conn) {
	t.Helper()
	_ = nc.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
	_, err := nc.Read(make([]byte, 1))
	_ = nc.SetReadDeadline(time.Time{})
	if err != nil && errors.Is(err, net.ErrClosed) {
		t.Errorf("connection is closed, want Client to leave it open")
	}
}

type countingConn struct {
	*bufferConn
	reads  int
	writes int
}

func (c *countingConn) Read(p []byte) (int, error) {
	c.reads++
	return c.bufferConn.Read(p)
}

func (c *countingConn) Write(p []byte) (int, error) {
	c.writes++
	return c.bufferConn.Write(p)
}

func TestClientRejectsBadRequest(t *testing.T) {
	base := func() ClientRequest {
		return ClientRequest{
			URL:         mustURL(t, "ws://example.test/v2/connect"),
			Subprotocol: testSubprotocol,
		}
	}
	cases := []struct {
		name string
		rel  func(*ClientRequest)
	}{
		{name: "nil URL", rel: func(r *ClientRequest) { r.URL = nil }},
		{name: "URL without host", rel: func(r *ClientRequest) { r.URL = &url.URL{Path: "/"} }},
		{name: "empty subprotocol", rel: func(r *ClientRequest) { r.Subprotocol = "" }},
		{name: "Host header", rel: func(r *ClientRequest) { r.Header = http.Header{"Host": {"other"}} }},
		{name: "Upgrade header", rel: func(r *ClientRequest) { r.Header = http.Header{"Upgrade": {"h2c"}} }},
		{name: "Connection header", rel: func(r *ClientRequest) { r.Header = http.Header{"Connection": {"close"}} }},
		{name: "Sec-WebSocket header", rel: func(r *ClientRequest) { r.Header = http.Header{"Sec-WebSocket-Key": {"x"}} }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := base()
			tc.rel(&req)
			cc := &countingConn{bufferConn: newBufferConn(nil)}
			if _, _, err := Client(context.Background(), cc, req); err == nil {
				t.Fatalf("Client accepted a bad request")
			}
			if cc.reads != 0 || cc.writes != 0 {
				t.Errorf("Client did I/O before rejecting the request: %d reads, %d writes", cc.reads, cc.writes)
			}
		})
	}
}

func TestClientErrorsCarryNoValues(t *testing.T) {
	const (
		token  = "SECRET-TOKEN"
		header = "HEADER-SECRET"
		body   = "BODY-SECRET"
	)
	s := newScripted(t, func(req string, c net.Conn) {
		_, _ = c.Write([]byte("HTTP/1.1 401 Unauthorized\r\n" +
			"X-Secret: " + header + "\r\n" +
			"Content-Length: " + "11" + "\r\n\r\n" +
			"BODY-SECRET"))
	})
	nc := dialRaw(t, s.addr)
	_, _, err := Client(context.Background(), nc, ClientRequest{
		URL:         mustURL(t, "ws://"+s.addr+"/v2/connect"),
		Subprotocol: testSubprotocol,
		Header:      http.Header{"Authorization": {"Bearer " + token}},
	})
	if err == nil {
		t.Fatal("Client accepted a 401 answer")
	}
	for _, secret := range []string{token, header, body} {
		if strings.Contains(err.Error(), secret) {
			t.Errorf("error text quotes %q: %v", secret, err)
		}
	}
	assertStillOpen(t, nc)
}

func TestClientSuccessClearsDeadline(t *testing.T) {
	late := []byte{0x82, 0x04, 'l', 'a', 't', 'e'}
	s := newScripted(t, func(req string, c net.Conn) {
		key := headerValue(req, "Sec-WebSocket-Key")
		_, _ = c.Write([]byte(response101(key, "")))
		time.Sleep(150 * time.Millisecond)
		_, _ = c.Write(late)
	})
	nc := dialRaw(t, s.addr)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	conn, _, err := Client(ctx, nc, ClientRequest{
		URL:         mustURL(t, "ws://"+s.addr+"/v2/connect"),
		Subprotocol: testSubprotocol,
	})
	if err != nil {
		t.Fatalf("Client: %v", err)
	}
	time.Sleep(150 * time.Millisecond)
	if err := conn.WriteBinary([]byte("after")); err != nil {
		t.Fatalf("WriteBinary after the handshake deadline: %v", err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 64)
	frame, err := conn.NextFrame(buf)
	if err != nil || frame.Kind != FrameBinary || string(buf[:frame.N]) != "late" {
		t.Fatalf("frame after the handshake deadline = (%+v, %v), payload %q", frame, err, buf[:frame.N])
	}
}
