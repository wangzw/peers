package relayws

import (
	"bufio"
	"bytes"
	"crypto/sha1"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const (
	testSubprotocol = "peers-relay.test"
	testKey         = "dGhlIHNhbXBsZSBub25jZQ=="
	testGUID        = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
)

func testAccept(key string) string {
	sum := sha1.Sum([]byte(key + testGUID))
	return base64.StdEncoding.EncodeToString(sum[:])
}

func validUpgradeRequest() *http.Request {
	r := httptest.NewRequest(http.MethodGet, "http://example.test/v2/connect", nil)
	r.Header.Set("Upgrade", "websocket")
	r.Header.Set("Connection", "Upgrade")
	r.Header.Set("Sec-WebSocket-Version", "13")
	r.Header.Set("Sec-WebSocket-Key", testKey)
	r.Header.Set("Sec-WebSocket-Protocol", testSubprotocol)
	return r
}

type testAddr struct{}

func (testAddr) Network() string { return "mem" }
func (testAddr) String() string  { return "mem" }

type bufferConn struct {
	r *bytes.Reader
	w bytes.Buffer
}

func newBufferConn(data []byte) *bufferConn {
	return &bufferConn{r: bytes.NewReader(data)}
}

func (c *bufferConn) Read(p []byte) (int, error)       { return c.r.Read(p) }
func (c *bufferConn) Write(p []byte) (int, error)      { return c.w.Write(p) }
func (c *bufferConn) Close() error                     { return nil }
func (c *bufferConn) LocalAddr() net.Addr              { return testAddr{} }
func (c *bufferConn) RemoteAddr() net.Addr             { return testAddr{} }
func (c *bufferConn) SetDeadline(time.Time) error      { return nil }
func (c *bufferConn) SetReadDeadline(time.Time) error  { return nil }
func (c *bufferConn) SetWriteDeadline(time.Time) error { return nil }

func acceptedConn() *Conn {
	nc := newBufferConn(nil)
	c := newConn(nc, bufio.NewReader(nc), bufio.NewWriter(nc), false)
	c.acceptKey = testKey
	c.subprotocol = testSubprotocol
	return c
}

func readHTTPHead(c net.Conn) string {
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	defer func() { _ = c.SetReadDeadline(time.Time{}) }()
	var b bytes.Buffer
	one := make([]byte, 1)
	for !bytes.HasSuffix(b.Bytes(), []byte("\r\n\r\n")) {
		if _, err := c.Read(one); err != nil {
			break
		}
		b.WriteByte(one[0])
		if b.Len() > 1<<20 {
			break
		}
	}
	return b.String()
}

const validRequestText = "GET /v2/connect HTTP/1.1\r\n" +
	"Host: example.test\r\n" +
	"Upgrade: websocket\r\n" +
	"Connection: Upgrade\r\n" +
	"Sec-WebSocket-Version: 13\r\n" +
	"Sec-WebSocket-Key: " + testKey + "\r\n" +
	"Sec-WebSocket-Protocol: " + testSubprotocol + "\r\n" +
	"Origin: http://example.test\r\n" +
	"Sec-WebSocket-Extensions: permessage-deflate\r\n" +
	"\r\n"

func TestAcceptComplete(t *testing.T) {
	type accepted struct {
		c   *Conn
		err error
	}
	ready := make(chan accepted, 1)
	proceed := make(chan struct{})
	done := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := Accept(w, r, ServerOptions{Subprotocol: testSubprotocol})
		ready <- accepted{c, err}
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		<-proceed
		if err := c.Complete(); err != nil {
			t.Errorf("Complete: %v", err)
		}
		<-done
		_ = c.Close()
	}))
	defer srv.Close()
	defer close(done)

	conn, err := net.Dial("tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := conn.Write([]byte(validRequestText)); err != nil {
		t.Fatal(err)
	}
	if res := <-ready; res.err != nil {
		t.Fatalf("Accept: %v", res.err)
	}

	_ = conn.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	n, err := conn.Read(make([]byte, 1))
	var ne net.Error
	if n != 0 || !errors.As(err, &ne) || !ne.Timeout() {
		t.Fatalf("read before Complete = (%d, %v), want a timeout", n, err)
	}
	_ = conn.SetReadDeadline(time.Time{})
	close(proceed)

	head := readHTTPHead(conn)
	for _, want := range []string{
		"HTTP/1.1 101 Switching Protocols\r\n",
		"Upgrade: websocket\r\n",
		"Connection: Upgrade\r\n",
		"Sec-WebSocket-Accept: " + testAccept(testKey) + "\r\n",
		"Sec-WebSocket-Protocol: " + testSubprotocol + "\r\n",
	} {
		if !strings.Contains(head, want) {
			t.Errorf("response head missing %q:\n%s", want, head)
		}
	}
	if strings.Contains(strings.ToLower(head), "sec-websocket-extensions") {
		t.Errorf("response head carries an extension header:\n%s", head)
	}
}

func TestAcceptFailures(t *testing.T) {
	cases := []struct {
		name   string
		rel    func(r *http.Request)
		want   string
		hijack bool
	}{
		{name: "method", rel: func(r *http.Request) { r.Method = http.MethodPost }, want: "method"},
		{name: "http version", rel: func(r *http.Request) { r.ProtoMajor, r.ProtoMinor = 1, 0 }, want: "HTTP version"},
		{name: "upgrade absent", rel: func(r *http.Request) { r.Header.Del("Upgrade") }, want: "Upgrade header"},
		{name: "upgrade wrong", rel: func(r *http.Request) { r.Header.Set("Upgrade", "h2c") }, want: "Upgrade header"},
		{name: "connection absent", rel: func(r *http.Request) { r.Header.Del("Connection") }, want: "Connection header"},
		{name: "connection wrong", rel: func(r *http.Request) { r.Header.Set("Connection", "keep-alive") }, want: "Connection header"},
		{name: "version wrong", rel: func(r *http.Request) { r.Header.Set("Sec-WebSocket-Version", "12") }, want: "Sec-WebSocket-Version header"},
		{name: "key not base64", rel: func(r *http.Request) { r.Header.Set("Sec-WebSocket-Key", "not base64!") }, want: "Sec-WebSocket-Key header"},
		{name: "key short", rel: func(r *http.Request) {
			r.Header.Set("Sec-WebSocket-Key", base64.StdEncoding.EncodeToString(make([]byte, 8)))
		}, want: "Sec-WebSocket-Key header"},
		{name: "subprotocol absent", rel: func(r *http.Request) { r.Header.Del("Sec-WebSocket-Protocol") }, want: "Sec-WebSocket-Protocol header"},
		{name: "subprotocol other", rel: func(r *http.Request) { r.Header.Set("Sec-WebSocket-Protocol", "other") }, want: "Sec-WebSocket-Protocol header"},
		{name: "subprotocol wrong case", rel: func(r *http.Request) {
			r.Header.Set("Sec-WebSocket-Protocol", strings.ToUpper(testSubprotocol))
		}, want: "Sec-WebSocket-Protocol header"},
		{
			name: "upgrade case and list",
			rel: func(r *http.Request) {
				r.Header.Set("Upgrade", "H2C, WebSocket")
				r.Header.Set("Connection", "keep-alive, Upgrade")
			},
			want:   "hijack",
			hijack: true,
		},
		{
			name: "repeated header lines",
			rel: func(r *http.Request) {
				r.Header.Add("Upgrade", "h2c")
				r.Header.Add("Connection", "keep-alive")
			},
			want:   "hijack",
			hijack: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := validUpgradeRequest()
			tc.rel(req)
			w := httptest.NewRecorder()
			_, err := Accept(w, req, ServerOptions{Subprotocol: testSubprotocol})
			if !errors.Is(err, ErrHandshake) {
				t.Fatalf("Accept error = %v, want ErrHandshake", err)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("Accept error = %v, want the %s check", err, tc.want)
			}
			if tc.hijack {
				if w.Code != http.StatusOK {
					t.Errorf("Accept wrote a response through w: %d", w.Code)
				}
			} else if strings.Contains(err.Error(), "hijack") {
				t.Errorf("Accept error = %v, failed at the hijack check instead of %s", err, tc.want)
			}
			w.WriteHeader(http.StatusBadRequest)
			if w.Code != http.StatusBadRequest {
				t.Errorf("w is not usable after a failed Accept")
			}
		})
	}
}

func TestAcceptFailedCheckAnswersThroughWriter(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, err := Accept(w, r, ServerOptions{Subprotocol: testSubprotocol})
		if err != nil {
			if !errors.Is(err, ErrHandshake) {
				t.Errorf("Accept error = %v, want ErrHandshake", err)
			}
			w.WriteHeader(http.StatusBadRequest)
			_, _ = fmt.Fprint(w, "refused")
			return
		}
	}))
	defer srv.Close()

	conn, err := net.Dial("tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	req := strings.Replace(validRequestText, "Sec-WebSocket-Protocol: "+testSubprotocol+"\r\n", "", 1)
	if _, err := conn.Write([]byte(req)); err != nil {
		t.Fatal(err)
	}
	head := readHTTPHead(conn)
	if !strings.HasPrefix(head, "HTTP/1.1 400 ") {
		t.Fatalf("response = %q, want a 400", head)
	}
	body := make([]byte, 7)
	if _, err := conn.Read(body); err != nil {
		t.Fatalf("read body: %v", err)
	}
	if string(body) != "refused" {
		t.Fatalf("body = %q, want %q", body, "refused")
	}
}

func TestCompleteState(t *testing.T) {
	c := acceptedConn()
	if err := c.Complete(); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	if err := c.Complete(); !errors.Is(err, ErrState) {
		t.Errorf("second Complete = %v, want ErrState", err)
	}
	if err := c.Refuse(http.StatusServiceUnavailable, nil, nil); !errors.Is(err, ErrState) {
		t.Errorf("Refuse after Complete = %v, want ErrState", err)
	}
	clientNC := newBufferConn(nil)
	client := newConn(clientNC, bufio.NewReader(clientNC), nil, true)
	if err := client.Complete(); !errors.Is(err, ErrState) {
		t.Errorf("Complete on a client Conn = %v, want ErrState", err)
	}
}

func TestCompleteWritesHandshake(t *testing.T) {
	nc := newBufferConn(nil)
	c := newConn(nc, bufio.NewReader(nc), bufio.NewWriter(nc), false)
	c.acceptKey = testKey
	c.subprotocol = testSubprotocol
	if err := c.Complete(); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	head := nc.w.String()
	for _, want := range []string{
		"101 Switching Protocols",
		"Sec-WebSocket-Accept: " + testAccept(testKey),
		"Sec-WebSocket-Protocol: " + testSubprotocol,
	} {
		if !strings.Contains(head, want) {
			t.Errorf("handshake missing %q:\n%s", want, head)
		}
	}
}

func TestRefuse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := Accept(w, r, ServerOptions{Subprotocol: testSubprotocol})
		if err != nil {
			t.Errorf("Accept: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if err := c.Refuse(100, nil, []byte("ignored")); err == nil {
			t.Errorf("Refuse(100) succeeded")
		}
		header := http.Header{
			"X-Refused":      {"yes"},
			"Connection":     {"keep-alive"},
			"Content-Length": {"999"},
		}
		if err := c.Refuse(http.StatusServiceUnavailable, header, []byte("busy")); err != nil {
			t.Errorf("Refuse: %v", err)
		}
	}))
	defer srv.Close()

	conn, err := net.Dial("tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := conn.Write([]byte(validRequestText)); err != nil {
		t.Fatal(err)
	}
	head := readHTTPHead(conn)
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	defer func() { _ = conn.SetReadDeadline(time.Time{}) }()
	for _, want := range []string{
		"HTTP/1.1 503 ",
		"X-Refused: yes\r\n",
		"Content-Length: 4\r\n",
		"Connection: close\r\n",
	} {
		if !strings.Contains(head, want) {
			t.Errorf("refusal missing %q:\n%s", want, head)
		}
	}
	if strings.Contains(strings.ToLower(head), "keep-alive") {
		t.Errorf("refusal kept the caller's Connection value:\n%s", head)
	}
	body := make([]byte, 4)
	if _, err := conn.Read(body); err != nil {
		t.Fatalf("read body: %v", err)
	}
	if string(body) != "busy" {
		t.Fatalf("body = %q, want %q", body, "busy")
	}
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := conn.Read(make([]byte, 1)); err == nil {
		t.Errorf("connection is still open after Refuse")
	}
}

func TestRefuseState(t *testing.T) {
	c := acceptedConn()
	if err := c.Refuse(http.StatusServiceUnavailable, nil, nil); err != nil {
		t.Fatalf("Refuse: %v", err)
	}
	if err := c.Refuse(http.StatusServiceUnavailable, nil, nil); !errors.Is(err, ErrState) {
		t.Errorf("second Refuse = %v, want ErrState", err)
	}
	if err := c.Complete(); !errors.Is(err, ErrState) {
		t.Errorf("Complete after Refuse = %v, want ErrState", err)
	}
}

func TestRefuseRejectsStatus(t *testing.T) {
	c := acceptedConn()
	for _, status := range []int{101, 199, 600} {
		if err := c.Refuse(status, nil, nil); err == nil {
			t.Errorf("Refuse(%d) succeeded", status)
		}
		if c.nc.(*bufferConn).w.Len() != 0 {
			t.Errorf("Refuse(%d) wrote output", status)
		}
	}
	if err := c.Refuse(http.StatusBadRequest, nil, nil); err != nil {
		t.Fatalf("Refuse after rejected statuses: %v", err)
	}
}

func TestRefuseThenClose(t *testing.T) {
	result := make(chan error, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := Accept(w, r, ServerOptions{Subprotocol: testSubprotocol})
		if err != nil {
			result <- err
			return
		}
		if err := c.Refuse(http.StatusServiceUnavailable, nil, []byte("busy")); err != nil {
			result <- err
			return
		}
		result <- c.Close()
	}))
	defer srv.Close()

	conn, err := net.Dial("tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := conn.Write([]byte(validRequestText)); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("Close after Refuse = %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the handler did not finish")
	}
}

func TestCloseEveryState(t *testing.T) {
	for _, role := range []string{"server", "client"} {
		for _, state := range []connState{stateAccepted, stateOpen, stateCloseSent, stateRefused, stateClosed} {
			t.Run(role+"/"+stateName(state), func(t *testing.T) {
				nc := newBufferConn(nil)
				c := newConn(nc, bufio.NewReader(nc), bufio.NewWriter(nc), role == "client")
				c.state = state
				if err := c.Close(); err != nil {
					t.Errorf("first Close = %v, want nil", err)
				}
				if err := c.Close(); err != nil {
					t.Errorf("second Close = %v, want nil", err)
				}
			})
		}
	}
}

func stateName(state connState) string {
	switch state {
	case stateAccepted:
		return "accepted"
	case stateOpen:
		return "open"
	case stateCloseSent:
		return "close-sent"
	case stateRefused:
		return "refused"
	case stateClosed:
		return "closed"
	}
	return "unknown"
}

type deadlineConn struct {
	*bufferConn
	readDeadline  time.Time
	writeDeadline time.Time
}

func (c *deadlineConn) SetDeadline(t time.Time) error {
	c.readDeadline = t
	c.writeDeadline = t
	return nil
}
func (c *deadlineConn) SetReadDeadline(t time.Time) error  { c.readDeadline = t; return nil }
func (c *deadlineConn) SetWriteDeadline(t time.Time) error { c.writeDeadline = t; return nil }

type deadlineRecorder struct {
	*httptest.ResponseRecorder
	nc *deadlineConn
}

func (r *deadlineRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return r.nc, bufio.NewReadWriter(bufio.NewReader(r.nc), bufio.NewWriter(r.nc)), nil
}

func TestAcceptClearsDeadline(t *testing.T) {
	future := time.Now().Add(time.Hour)
	nc := &deadlineConn{bufferConn: newBufferConn(nil), readDeadline: future, writeDeadline: future}
	w := &deadlineRecorder{ResponseRecorder: httptest.NewRecorder(), nc: nc}
	c, err := Accept(w, validUpgradeRequest(), ServerOptions{Subprotocol: testSubprotocol})
	if err != nil {
		t.Fatalf("Accept: %v", err)
	}
	defer func() { _ = c.Close() }()
	if !nc.readDeadline.IsZero() {
		t.Errorf("Accept left the read deadline at %v, want it cleared", nc.readDeadline)
	}
	if !nc.writeDeadline.IsZero() {
		t.Errorf("Accept left the write deadline at %v, want it cleared", nc.writeDeadline)
	}
}
