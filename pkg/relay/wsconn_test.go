package relay

import (
	"bufio"
	"bytes"
	"encoding/base64"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/pkg/relay/relayws"
)

func TestCloseCodeFor(t *testing.T) {
	cases := map[closeCause]relayproto.CloseCode{
		causePeerClosed:     relayproto.ClosePeerClosed,
		causeIdleTimeout:    relayproto.CloseIdleTimeout,
		causePingTimeout:    relayproto.ClosePingTimeout,
		causeKeyInvalid:     relayproto.CloseKeyInvalid,
		causeQuotaExhausted: relayproto.CloseQuotaExhausted,
		causeProtocolError:  relayproto.CloseProtocolError,
		causeMessageTooBig:  relayproto.CloseMessageTooBig,
		causeTextMessage:    relayproto.CloseTextMessage,
		causeRelayStopping:  relayproto.CloseRelayStopping,
		causeWriteTimeout:   relayproto.ClosePeerClosed,
		causeSelfClosed:     relayproto.ClosePeerClosed,
	}
	for cause, want := range cases {
		if got := closeCodeFor(cause); got != want {
			t.Errorf("closeCodeFor(%v) = %d, want %d", cause, got, want)
		}
	}
}

// gateConn is a net.Conn whose writes block while blocked is set, until a write
// deadline passes or the connection closes.
type gateConn struct {
	mu       sync.Mutex
	blocked  bool
	deadline time.Time
	closed   bool
	entries  int
	changed  chan struct{}
}

func newGateConn() *gateConn { return &gateConn{changed: make(chan struct{})} }

func (c *gateConn) notifyLocked() {
	close(c.changed)
	c.changed = make(chan struct{})
}

// setBlocked makes later writes block and resets the entered-write count.
func (c *gateConn) setBlocked(blocked bool) {
	c.mu.Lock()
	c.blocked = blocked
	c.entries = 0
	c.notifyLocked()
	c.mu.Unlock()
}

// entered reports the number of writes that have reached the gate.
func (c *gateConn) entered() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.entries
}

func (c *gateConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	c.entries++
	for c.blocked && !c.closed {
		deadline := c.deadline
		if !deadline.IsZero() && !time.Now().Before(deadline) {
			c.mu.Unlock()
			return 0, os.ErrDeadlineExceeded
		}
		changed := c.changed
		c.mu.Unlock()
		if deadline.IsZero() {
			<-changed
		} else {
			timer := time.NewTimer(time.Until(deadline))
			select {
			case <-changed:
				timer.Stop()
			case <-timer.C:
			}
		}
		c.mu.Lock()
	}
	if c.closed {
		c.mu.Unlock()
		return 0, net.ErrClosed
	}
	c.mu.Unlock()
	return len(p), nil
}

func (c *gateConn) Read([]byte) (int, error) { return 0, io.EOF }

func (c *gateConn) Close() error {
	c.mu.Lock()
	c.closed = true
	c.notifyLocked()
	c.mu.Unlock()
	return nil
}

func (c *gateConn) LocalAddr() net.Addr  { return dummyAddr("local") }
func (c *gateConn) RemoteAddr() net.Addr { return dummyAddr("remote") }

func (c *gateConn) SetDeadline(time.Time) error { return nil }

func (c *gateConn) SetReadDeadline(time.Time) error { return nil }

func (c *gateConn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	c.deadline = t
	c.notifyLocked()
	c.mu.Unlock()
	return nil
}

type dummyAddr string

func (a dummyAddr) Network() string { return string(a) }
func (a dummyAddr) String() string  { return string(a) }

// hijackableWriter answers a WebSocket upgrade over the gateConn.
type hijackableWriter struct {
	header http.Header
	conn   net.Conn
}

func (w *hijackableWriter) Header() http.Header       { return w.header }
func (w *hijackableWriter) Write([]byte) (int, error) { return 0, nil }
func (w *hijackableWriter) WriteHeader(int)           {}
func (w *hijackableWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return w.conn, bufio.NewReadWriter(bufio.NewReader(strings.NewReader("")), bufio.NewWriter(w.conn)), nil
}

func upgradeRequest() *http.Request {
	req := httptest.NewRequest(http.MethodGet, relayproto.PathConnect, nil)
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Connection", "upgrade")
	req.Header.Set("Sec-WebSocket-Version", "13")
	req.Header.Set("Sec-WebSocket-Key", base64.StdEncoding.EncodeToString(make([]byte, 16)))
	req.Header.Set("Sec-WebSocket-Protocol", relayproto.Subprotocol)
	return req
}

// TestCloseUnblocksStalledWrite checks that closing a data connection returns
// while one of its writes is stalled on a peer that stopped reading, and that
// the stalled write returns an error.
func TestCloseUnblocksStalledWrite(t *testing.T) {
	gate := newGateConn()
	conn, err := relayws.Accept(&hijackableWriter{header: http.Header{}, conn: gate}, upgradeRequest(), relayws.ServerOptions{Subprotocol: relayproto.Subprotocol})
	if err != nil {
		t.Fatalf("Accept: %v", err)
	}
	if err := conn.Complete(); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	dc := newWSDataConn(conn)

	gate.setBlocked(true)
	writeErr := make(chan error, 1)
	go func() { writeErr <- dc.WriteMessage([]byte("payload")) }()
	deadline := time.Now().Add(2 * time.Second)
	for gate.entered() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if gate.entered() == 0 {
		t.Fatal("the write never reached the connection")
	}

	closeDone := make(chan error, 1)
	go func() { closeDone <- dc.Close(causeKeyInvalid) }()
	select {
	case err := <-closeDone:
		_ = err
	case <-time.After(2 * time.Second):
		t.Fatal("Close blocked behind the stalled write")
	}
	select {
	case err := <-writeErr:
		if err == nil {
			t.Fatal("the stalled write returned nil")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the stalled write did not return")
	}

	if err := dc.Close(causePeerClosed); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

// TestTextFrameClosesWithTextMessage checks that a text frame on a data
// connection makes the adapter report errFrameText, which the forwarder maps to
// the text_message close.
func TestTextFrameClosesWithTextMessage(t *testing.T) {
	conn := newFrameConn(t, maskedFrame(0x81, []byte("hello")))
	defer func() { _ = conn.Close() }()
	dc := newWSDataConn(conn)
	if _, err := dc.ReadMessage(make([]byte, relayws.MaxMessage)); !errors.Is(err, errFrameText) {
		t.Fatalf("ReadMessage on a text frame = %v, want errFrameText", err)
	}
}

// maskedFrame builds one masked client-to-server frame with the given opcode.
func maskedFrame(opcode byte, payload []byte) []byte {
	mask := [4]byte{0x11, 0x22, 0x33, 0x44}
	out := []byte{opcode, 0x80 | byte(len(payload))}
	out = append(out, mask[:]...)
	for i, b := range payload {
		out = append(out, b^mask[i%4])
	}
	return out
}

// newFrameConn builds a server-side relayws connection whose read side yields
// frame.
func newFrameConn(t *testing.T, frame []byte) *relayws.Conn {
	t.Helper()
	w := &frameReaderWriter{header: http.Header{}, r: bytes.NewReader(frame), conn: newGateConn()}
	conn, err := relayws.Accept(w, upgradeRequest(), relayws.ServerOptions{Subprotocol: relayproto.Subprotocol})
	if err != nil {
		t.Fatalf("Accept: %v", err)
	}
	if err := conn.Complete(); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	return conn
}

// frameReaderWriter answers a WebSocket upgrade over a canned reader.
type frameReaderWriter struct {
	header http.Header
	r      io.Reader
	conn   net.Conn
}

func (w *frameReaderWriter) Header() http.Header       { return w.header }
func (w *frameReaderWriter) Write([]byte) (int, error) { return 0, nil }
func (w *frameReaderWriter) WriteHeader(int)           {}
func (w *frameReaderWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return w.conn, bufio.NewReadWriter(bufio.NewReader(w.r), bufio.NewWriter(io.Discard)), nil
}
