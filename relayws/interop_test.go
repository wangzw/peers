package relayws

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"golang.org/x/net/websocket"
)

type relaywsServer struct {
	srv   *httptest.Server
	conns chan *Conn
	done  chan struct{}
}

func newRelaywsServer(t *testing.T) *relaywsServer {
	t.Helper()
	f := &relaywsServer{conns: make(chan *Conn, 1), done: make(chan struct{})}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := Accept(w, r, ServerOptions{Subprotocol: testSubprotocol})
		if err != nil {
			t.Errorf("Accept: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if err := c.Complete(); err != nil {
			t.Errorf("Complete: %v", err)
			return
		}
		f.conns <- c
		<-f.done
		_ = c.Close()
	}))
	t.Cleanup(func() {
		close(f.done)
		f.srv.Close()
	})
	return f
}

func (f *relaywsServer) dialXNet(t *testing.T) *websocket.Conn {
	t.Helper()
	ws, err := websocket.Dial("ws://"+f.srv.Listener.Addr().String()+"/v2/connect", testSubprotocol, "http://example.test/")
	if err != nil {
		t.Fatalf("websocket.Dial: %v", err)
	}
	t.Cleanup(func() { _ = ws.Close() })
	return ws
}

func (f *relaywsServer) accept(t *testing.T) *Conn {
	t.Helper()
	select {
	case c := <-f.conns:
		return c
	case <-time.After(5 * time.Second):
		t.Fatal("no relayws connection reached the server")
		return nil
	}
}

type xNetServer struct {
	srv   *httptest.Server
	conns chan *websocket.Conn
	done  chan struct{}
	tls   bool
}

func newXNetServer(t *testing.T, useTLS bool) *xNetServer {
	t.Helper()
	f := &xNetServer{conns: make(chan *websocket.Conn, 1), done: make(chan struct{}), tls: useTLS}
	handler := websocket.Server{Handler: func(ws *websocket.Conn) {
		f.conns <- ws
		<-f.done
	}}
	if useTLS {
		f.srv = httptest.NewTLSServer(handler)
	} else {
		f.srv = httptest.NewServer(handler)
	}
	t.Cleanup(func() {
		close(f.done)
		f.srv.Close()
	})
	return f
}

func (f *xNetServer) dialRelayws(t *testing.T) *Conn {
	t.Helper()
	addr := f.srv.Listener.Addr().String()
	var (
		nc  net.Conn
		err error
	)
	if f.tls {
		nc, err = tls.Dial("tcp", addr, &tls.Config{InsecureSkipVerify: true})
	} else {
		nc, err = net.Dial("tcp", addr)
	}
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = nc.Close() })
	c, _, err := Client(context.Background(), nc, ClientRequest{
		URL:         mustURL(t, "ws://"+addr+"/ws"),
		Subprotocol: testSubprotocol,
	})
	if err != nil {
		t.Fatalf("Client: %v", err)
	}
	return c
}

func (f *xNetServer) accept(t *testing.T) *websocket.Conn {
	t.Helper()
	select {
	case ws := <-f.conns:
		return ws
	case <-time.After(5 * time.Second):
		t.Fatal("no WebSocket connection reached the x/net server")
		return nil
	}
}

func xnetReadN(t *testing.T, ws *websocket.Conn, n int) []byte {
	t.Helper()
	if err := ws.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("x/net SetReadDeadline: %v", err)
	}
	defer func() { _ = ws.SetReadDeadline(time.Time{}) }()
	buf := make([]byte, n)
	read := 0
	for read < n {
		got, err := ws.Read(buf[read:])
		if err != nil {
			t.Fatalf("x/net Read: %v", err)
		}
		read += got
	}
	return buf
}

func payloadOfSize(size int) []byte {
	payload := make([]byte, size)
	for i := range payload {
		payload[i] = byte(i*7 + 3)
	}
	return payload
}

func nextFrameWithin(t *testing.T, c *Conn, buf []byte) (Frame, error) {
	t.Helper()
	if err := c.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}
	frame, err := c.NextFrame(buf)
	_ = c.SetReadDeadline(time.Time{})
	return frame, err
}

func exchangeBinary(t *testing.T, c *Conn, ws *websocket.Conn) {
	t.Helper()
	for _, size := range []int{1, 100, 4096, MaxMessage} {
		payload := payloadOfSize(size)
		if err := c.WriteBinary(payload); err != nil {
			t.Fatalf("WriteBinary(%d): %v", size, err)
		}
		if got := xnetReadN(t, ws, size); !bytes.Equal(got, payload) {
			t.Fatalf("relayws -> x/net at %d bytes: payload differs", size)
		}
		ws.PayloadType = websocket.BinaryFrame
		if _, err := ws.Write(payload); err != nil {
			t.Fatalf("x/net Write(%d): %v", size, err)
		}
		buf := make([]byte, MaxMessage)
		frame, err := nextFrameWithin(t, c, buf)
		if err != nil {
			t.Fatalf("NextFrame(%d): %v", size, err)
		}
		if frame.Kind != FrameBinary || !frame.Fin || frame.N != size || !bytes.Equal(buf[:frame.N], payload) {
			t.Fatalf("x/net -> relayws at %d bytes: frame %+v", size, frame)
		}
	}
}

func TestInteropBinaryServerRole(t *testing.T) {
	f := newRelaywsServer(t)
	ws := f.dialXNet(t)
	c := f.accept(t)
	exchangeBinary(t, c, ws)
}

func TestInteropBinaryClientRole(t *testing.T) {
	f := newXNetServer(t, false)
	c := f.dialRelayws(t)
	ws := f.accept(t)
	exchangeBinary(t, c, ws)
	ws.PayloadType = websocket.BinaryFrame
	if _, err := ws.Write([]byte("from the peer")); err != nil {
		t.Fatalf("x/net Write: %v", err)
	}
	buf := make([]byte, 64)
	frame, err := nextFrameWithin(t, c, buf)
	if err != nil || frame.Kind != FrameBinary || string(buf[:frame.N]) != "from the peer" {
		t.Fatalf("client-role read = (%+v, %v), payload %q", frame, err, buf[:frame.N])
	}
}

func TestInteropPing(t *testing.T) {
	f := newRelaywsServer(t)
	ws := f.dialXNet(t)
	c := f.accept(t)

	go func() { _, _ = ws.Read(make([]byte, 1)) }()
	if err := c.WritePing([]byte("probe")); err != nil {
		t.Fatalf("WritePing: %v", err)
	}
	buf := make([]byte, 64)
	frame, err := nextFrameWithin(t, c, buf)
	if err != nil || frame.Kind != FramePong || string(buf[:frame.N]) != "probe" {
		t.Fatalf("Pong = (%+v, %v), payload %q", frame, err, buf[:frame.N])
	}

	ws.PayloadType = websocket.PingFrame
	if _, err := ws.Write([]byte("from peer")); err != nil {
		t.Fatalf("x/net Ping: %v", err)
	}
	frame, err = nextFrameWithin(t, c, buf)
	if err != nil || frame.Kind != FramePing || string(buf[:frame.N]) != "from peer" {
		t.Fatalf("Ping = (%+v, %v), payload %q", frame, err, buf[:frame.N])
	}
}

func TestInteropClose(t *testing.T) {
	f := newRelaywsServer(t)
	ws := f.dialXNet(t)
	c := f.accept(t)

	if err := c.WriteClose(4000, "peer_closed"); err != nil {
		t.Fatalf("WriteClose: %v", err)
	}
	if err := ws.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("x/net SetReadDeadline: %v", err)
	}
	if _, err := ws.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("x/net Read after a close = %v, want io.EOF", err)
	}
	if err := ws.SetReadDeadline(time.Time{}); err != nil {
		t.Fatalf("x/net SetReadDeadline: %v", err)
	}
	if err := ws.Close(); err != nil {
		t.Fatalf("x/net Close: %v", err)
	}
	buf := make([]byte, 64)
	frame, err := nextFrameWithin(t, c, buf)
	if err != nil {
		t.Fatalf("NextFrame: %v", err)
	}
	if frame.Kind != FrameClose || frame.Code != 1000 {
		t.Fatalf("peer close = %+v, want FrameClose with code 1000", frame)
	}
}

func TestInteropText(t *testing.T) {
	f := newRelaywsServer(t)
	ws := f.dialXNet(t)
	c := f.accept(t)

	ws.PayloadType = websocket.TextFrame
	if _, err := ws.Write([]byte("hello")); err != nil {
		t.Fatalf("x/net Write: %v", err)
	}
	buf := make([]byte, 64)
	frame, err := nextFrameWithin(t, c, buf)
	if err != nil || frame.Kind != FrameText || string(buf[:frame.N]) != "hello" {
		t.Fatalf("text = (%+v, %v), payload %q", frame, err, buf[:frame.N])
	}
}

func TestInteropTooBig(t *testing.T) {
	f := newRelaywsServer(t)
	ws := f.dialXNet(t)
	c := f.accept(t)

	ws.PayloadType = websocket.BinaryFrame
	if _, err := ws.Write(make([]byte, MaxMessage+1)); err != nil {
		t.Fatalf("x/net Write: %v", err)
	}
	if _, err := nextFrameWithin(t, c, make([]byte, MaxMessage)); !errors.Is(err, ErrMessageTooBig) {
		t.Fatalf("NextFrame = %v, want ErrMessageTooBig", err)
	}
}

func TestInteropTLS(t *testing.T) {
	f := newXNetServer(t, true)
	c := f.dialRelayws(t)
	ws := f.accept(t)

	payload := payloadOfSize(2048)
	if err := c.WriteBinary(payload); err != nil {
		t.Fatalf("WriteBinary: %v", err)
	}
	if got := xnetReadN(t, ws, len(payload)); !bytes.Equal(got, payload) {
		t.Fatalf("relayws -> x/net over TLS: payload differs")
	}
	ws.PayloadType = websocket.BinaryFrame
	if _, err := ws.Write(payload); err != nil {
		t.Fatalf("x/net Write: %v", err)
	}
	buf := make([]byte, MaxMessage)
	frame, err := nextFrameWithin(t, c, buf)
	if err != nil || frame.Kind != FrameBinary || !bytes.Equal(buf[:frame.N], payload) {
		t.Fatalf("x/net -> relayws over TLS = (%+v, %v)", frame, err)
	}
}
