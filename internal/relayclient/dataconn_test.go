package relayclient

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha1"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/pkg/relay/relayws"
)

// startDataServer starts a TLS server that accepts one WebSocket upgrade on
// /v2/connect and hands the completed connection to handler.
func startDataServer(t testing.TB, handler func(*relayws.Conn)) *relayTestServer {
	t.Helper()
	return startRelayServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != relayproto.PathConnect {
			http.NotFound(w, r)
			return
		}
		conn, err := relayws.Accept(w, r, relayws.ServerOptions{Subprotocol: relayproto.Subprotocol})
		if err != nil {
			http.Error(w, "not an upgrade", http.StatusBadRequest)
			return
		}
		if err := conn.Complete(); err != nil {
			return
		}
		if handler != nil {
			handler(conn)
		}
		_ = conn.Close()
	}))
}

// startRawDataServer starts a TLS server that answers the upgrade itself,
// writing the 101 (with the subprotocol when withSubprotocol is set) and then
// handing the raw connection to write, which may send frames no conforming
// server can.
func startRawDataServer(t testing.TB, withSubprotocol bool, write func(net.Conn)) *relayTestServer {
	t.Helper()
	return startRelayServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hijacker, ok := w.(http.Hijacker)
		if !ok {
			return
		}
		nc, _, err := hijacker.Hijack()
		if err != nil {
			return
		}
		defer func() { _ = nc.Close() }()
		var head strings.Builder
		head.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n")
		fmt.Fprintf(&head, "Sec-WebSocket-Accept: %s\r\n", websocketAcceptKey(r.Header.Get("Sec-WebSocket-Key")))
		if withSubprotocol {
			fmt.Fprintf(&head, "Sec-WebSocket-Protocol: %s\r\n", relayproto.Subprotocol)
		}
		head.WriteString("\r\n")
		if _, err := io.WriteString(nc, head.String()); err != nil {
			return
		}
		write(nc)
	}))
}

// websocketAcceptKey computes the Sec-WebSocket-Accept value RFC 6455 defines.
func websocketAcceptKey(key string) string {
	sum := sha1.Sum([]byte(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	return base64.StdEncoding.EncodeToString(sum[:])
}

// dialTestDataConn opens a data connection to the server and closes it when the
// test ends.
func dialTestDataConn(t testing.TB, srv *relayTestServer, tag string, onRelayClose func(int)) net.Conn {
	t.Helper()
	conn, err := dialDataConn(context.Background(), srv.entry(), proxyRoute{}, "prt_test", tag, srv.roots, EntryFromConfigFile, "", "", 5*time.Second, onRelayClose)
	if err != nil {
		t.Fatalf("dialDataConn: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func TestDataConnWritesChunks(t *testing.T) {
	payload := bytes.Repeat([]byte("x"), 70<<10)
	type frameRecord struct {
		kind relayws.FrameKind
		n    int
		data []byte
	}
	var mu sync.Mutex
	var frames []frameRecord
	done := make(chan struct{})
	srv := startDataServer(t, func(conn *relayws.Conn) {
		defer close(done)
		buf := make([]byte, relayws.MaxMessage)
		remaining := len(payload)
		for remaining > 0 {
			f, err := conn.NextFrame(buf)
			if err != nil {
				return
			}
			rec := frameRecord{kind: f.Kind, n: f.N}
			if f.Kind == relayws.FrameBinary {
				rec.data = append([]byte(nil), buf[:f.N]...)
				remaining -= f.N
			}
			mu.Lock()
			frames = append(frames, rec)
			mu.Unlock()
		}
	})
	conn := dialTestDataConn(t, srv, "", nil)
	n, err := conn.Write(payload)
	if err != nil {
		t.Fatalf("Write: %v", err)
	}
	if n != len(payload) {
		t.Fatalf("Write reported %d bytes, want %d", n, len(payload))
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the server did not receive the messages")
	}
	mu.Lock()
	got := append([]frameRecord(nil), frames...)
	mu.Unlock()
	if len(got) != 3 {
		t.Fatalf("wrote %d messages, want 3", len(got))
	}
	var joined []byte
	for _, f := range got {
		if f.kind != relayws.FrameBinary {
			t.Fatalf("message kind = %v, want binary", f.kind)
		}
		if f.n == 0 || f.n > relayws.MaxMessage {
			t.Fatalf("message size = %d, want 1 to %d", f.n, relayws.MaxMessage)
		}
		joined = append(joined, f.data...)
	}
	if !bytes.Equal(joined, payload) {
		t.Fatal("the messages do not carry the written bytes")
	}
}

func TestDataConnReadsAcrossMessages(t *testing.T) {
	first := bytes.Repeat([]byte("a"), 100)
	second := bytes.Repeat([]byte("b"), 200)
	srv := startDataServer(t, func(conn *relayws.Conn) {
		_ = conn.WriteBinary(first)
		_ = conn.WriteBinary(second)
	})
	conn := dialTestDataConn(t, srv, "", nil)
	want := append(append([]byte(nil), first...), second...)
	got := make([]byte, len(want))
	for read := 0; read < len(got); {
		size := 7
		if size > len(got)-read {
			size = len(got) - read
		}
		n, err := conn.Read(got[read : read+size])
		if err != nil {
			t.Fatalf("Read at %d: %v", read, err)
		}
		read += n
	}
	if !bytes.Equal(got, want) {
		t.Fatal("Read did not return the two messages across their boundary")
	}
}

func TestDataConnReadsMaxMessageWhole(t *testing.T) {
	payload := bytes.Repeat([]byte("z"), relayws.MaxMessage)
	srv := startDataServer(t, func(conn *relayws.Conn) {
		_ = conn.WriteBinary(payload)
	})
	conn := dialTestDataConn(t, srv, "", nil)
	got := make([]byte, len(payload))
	if _, err := io.ReadFull(conn, got); err != nil {
		t.Fatalf("ReadFull of a %d-byte message: %v (wraps io.ErrShortBuffer: %v)", len(payload), err, errors.Is(err, io.ErrShortBuffer))
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("Read did not return the whole message")
	}
}

func TestDataConnAnswersPingAndIgnoresPong(t *testing.T) {
	pong := make(chan []byte, 1)
	srv := startDataServer(t, func(conn *relayws.Conn) {
		_ = conn.WritePing([]byte("hi"))
		_ = conn.WritePong([]byte("ignore"))
		_ = conn.WriteBinary([]byte("payload"))
		buf := make([]byte, 32)
		for {
			f, err := conn.NextFrame(buf)
			if err != nil {
				return
			}
			if f.Kind == relayws.FramePong {
				pong <- append([]byte(nil), buf[:f.N]...)
				return
			}
		}
	})
	conn := dialTestDataConn(t, srv, "", nil)
	got := make([]byte, len("payload"))
	if _, err := io.ReadFull(conn, got); err != nil {
		t.Fatalf("Read: %v", err)
	}
	if string(got) != "payload" {
		t.Fatalf("Read = %q, want the binary payload", got)
	}
	select {
	case p := <-pong:
		if string(p) != "hi" {
			t.Fatalf("Pong payload = %q, want hi", p)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the client sent no Pong")
	}
}

func TestDataConnClosesOnFaults(t *testing.T) {
	tests := []struct {
		name     string
		send     func(nc net.Conn)
		wantCode int
	}{
		{"text message", func(nc net.Conn) { writeRawFrame(nc, 0x81, []byte("hello")) }, 1003},
		{"oversize message", func(nc net.Conn) { writeRawOversize(nc, relayws.MaxMessage+1) }, 1009},
		{"masked frame", func(nc net.Conn) { writeRawMaskedFrame(nc, 0x82, []byte("hi")) }, 1002},
		{"reserved bit", func(nc net.Conn) { writeRawFrame(nc, 0x82|0x40, []byte("hi")) }, 1002},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			closed := make(chan int, 1)
			srv := startRawDataServer(t, true, func(nc net.Conn) {
				tt.send(nc)
				code, err := readClientClose(nc)
				if err != nil {
					closed <- -1
					return
				}
				closed <- code
			})
			conn := dialTestDataConn(t, srv, "", nil)
			if _, err := conn.Read(make([]byte, 8)); err == nil {
				t.Fatal("Read returned no error for the fault")
			}
			select {
			case got := <-closed:
				if got != tt.wantCode {
					t.Fatalf("the client closed with %d, want %d", got, tt.wantCode)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("the client sent no close frame")
			}
		})
	}
}

func TestDataConnRelayCloseReturnsCloseError(t *testing.T) {
	tests := []struct {
		code       uint16
		reason     string
		wantReason string
	}{
		{4001, "idle_timeout", "idle_timeout"},
		{4999, "whatever", ""},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprintf("code %d", tt.code), func(t *testing.T) {
			srv := startDataServer(t, func(conn *relayws.Conn) {
				_ = conn.WriteClose(tt.code, tt.reason)
				buf := make([]byte, 32)
				_, _ = conn.NextFrame(buf)
			})
			conn := dialTestDataConn(t, srv, "", nil)
			_, err := conn.Read(make([]byte, 4))
			var closeErr *CloseError
			if !errors.As(err, &closeErr) {
				t.Fatalf("Read error = %v, want *CloseError", err)
			}
			if closeErr.Code != int(tt.code) || closeErr.Reason != tt.wantReason {
				t.Fatalf("CloseError = %+v, want code %d and reason %q", closeErr, tt.code, tt.wantReason)
			}
		})
	}
}

func TestDataConnNon101MapsToReason(t *testing.T) {
	srv := startRelayServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, `{"error":{"code":"token_invalid"}}`)
	}))
	_, err := dialDataConn(context.Background(), srv.entry(), proxyRoute{}, "prt_test", "", srv.roots, EntryFromConfigFile, "", "", 5*time.Second, nil)
	if err == nil {
		t.Fatal("dialDataConn accepted a non-101 answer")
	}
	if !strings.Contains(err.Error(), "protocol error (token_invalid)") {
		t.Fatalf("error = %q, want protocol error (token_invalid)", err)
	}
}

func TestDataConnMapsDataPlaneRefusals(t *testing.T) {
	tests := []struct {
		name   string
		status int
		body   string
		want   string
	}{
		{"token_invalid", 401, `{"error":{"code":"token_invalid"}}`, "protocol error (token_invalid)"},
		{"token_expired", 401, `{"error":{"code":"token_expired"}}`, "the data connection started too late"},
		{"token_used", 401, `{"error":{"code":"token_used"}}`, "the data connection was already taken"},
		{"pair_timeout", 503, `{"error":{"code":"pair_timeout"}}`, "the other side did not connect"},
		{"target busy", 503, `{"error":{"code":"target_unavailable","cause":"target_busy"}}`, "the target is at a limit of its relay user"},
		{"target silent", 503, `{"error":{"code":"target_unavailable","cause":"no_answer"}}`, "the target did not answer"},
		{"target declined", 503, `{"error":{"code":"target_unavailable","cause":"declined"}}`, "the target declined"},
		{"relay stopping", 503, `{"error":{"code":"relay_stopping"}}`, "the relay is stopping"},
		{"bad request", 400, `{"error":{"code":"bad_request"}}`, "protocol error (bad_request)"},
		{"unsupported version", 404, `{"error":{"code":"unsupported_version","supported":[2]}}`, "does not speak relay protocol version 2"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := startRelayServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tt.status)
				_, _ = io.WriteString(w, tt.body)
			}))
			_, err := dialDataConn(context.Background(), srv.entry(), proxyRoute{}, "prt_test", "", srv.roots, EntryFromConfigFile, "", "", 5*time.Second, nil)
			if err == nil {
				t.Fatalf("dialDataConn accepted the %s refusal", tt.name)
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error = %q, want %q", err, tt.want)
			}
		})
	}
}

func TestDataConn101WithoutSubprotocolIsProtocolError(t *testing.T) {
	srv := startRawDataServer(t, false, func(nc net.Conn) {
		_ = nc.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, _ = io.Copy(io.Discard, nc)
	})
	_, err := dialDataConn(context.Background(), srv.entry(), proxyRoute{}, "prt_test", "", srv.roots, EntryFromConfigFile, "", "", 5*time.Second, nil)
	if err == nil {
		t.Fatal("dialDataConn accepted a 101 without the subprotocol")
	}
	if !strings.Contains(err.Error(), "protocol error (handshake)") {
		t.Fatalf("error = %q, want protocol error (handshake)", err)
	}
}

func TestDataConnCertificateRefusedSendsNoRequest(t *testing.T) {
	reached := make(chan struct{}, 1)
	srv := startRelayServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached <- struct{}{}
	}))
	other := newVerifyCA(t)
	_, err := dialDataConn(context.Background(), srv.entry(), proxyRoute{}, "prt_test", "", other.roots, EntryFromConfigFile, "", "", 5*time.Second, nil)
	var relayErr *Error
	if !errors.As(err, &relayErr) {
		t.Fatalf("dialDataConn error = %v, want *Error", err)
	}
	if relayErr.Reason != CertificateUnverified {
		t.Fatalf("reason = %v, want CertificateUnverified", relayErr.Reason)
	}
	if !strings.HasPrefix(err.Error(), "relay certificate could not be verified") {
		t.Fatalf("error = %q, want the certificate reason first", err)
	}
	select {
	case <-reached:
		t.Fatal("the relay received a request after the certificate was refused")
	case <-time.After(200 * time.Millisecond):
	}
}

func TestDataConnRemoteAddr(t *testing.T) {
	srv := startDataServer(t, nil)
	conn := dialTestDataConn(t, srv, "", nil)
	addr := conn.RemoteAddr()
	if addr.Network() != "relay" {
		t.Fatalf("RemoteAddr().Network() = %q, want relay", addr.Network())
	}
	if want := "relay://" + srv.addr; addr.String() != want {
		t.Fatalf("RemoteAddr() = %q, want %q", addr, want)
	}
	if _, ok := conn.LocalAddr().(*net.TCPAddr); !ok {
		t.Fatalf("LocalAddr() = %T, want *net.TCPAddr", conn.LocalAddr())
	}
	tagged := dialTestDataConn(t, srv, "abcdefghijklmnopqrstuv", nil)
	if want := "relay://" + srv.addr + "#abcdefghijklmnopqrstuv"; tagged.RemoteAddr().String() != want {
		t.Fatalf("tagged RemoteAddr() = %q, want %q", tagged.RemoteAddr(), want)
	}
}

func TestDataConnCloseSends1000WithinOneSecond(t *testing.T) {
	closed := make(chan int, 1)
	srv := startDataServer(t, func(conn *relayws.Conn) {
		buf := make([]byte, 32)
		for {
			f, err := conn.NextFrame(buf)
			if err != nil {
				closed <- -1
				return
			}
			if f.Kind == relayws.FrameClose {
				closed <- int(f.Code)
				return
			}
		}
	})
	conn, err := dialDataConn(context.Background(), srv.entry(), proxyRoute{}, "prt_test", "", srv.roots, EntryFromConfigFile, "", "", 5*time.Second, nil)
	if err != nil {
		t.Fatalf("dialDataConn: %v", err)
	}
	start := time.Now()
	if err := conn.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if waited := time.Since(start); waited > 2*time.Second {
		t.Fatalf("Close waited %v, want at most one second", waited)
	}
	select {
	case got := <-closed:
		if got != 1000 {
			t.Fatalf("the client closed with %d, want 1000", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the client sent no close frame")
	}
}

func TestDataConnRelayCloseCallsHook(t *testing.T) {
	hooked := make(chan int, 1)
	srv := startDataServer(t, func(conn *relayws.Conn) {
		_ = conn.WriteClose(4002, "key_invalid")
		buf := make([]byte, 32)
		_, _ = conn.NextFrame(buf)
	})
	conn := dialTestDataConn(t, srv, "", func(code int) { hooked <- code })
	_, _ = conn.Read(make([]byte, 1))
	select {
	case code := <-hooked:
		if code != 4002 {
			t.Fatalf("hook got code %d, want 4002", code)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the hook was not called")
	}
}

func TestDataConnDeadlines(t *testing.T) {
	srv := startDataServer(t, func(conn *relayws.Conn) {
		buf := make([]byte, 32)
		for {
			if _, err := conn.NextFrame(buf); err != nil {
				return
			}
		}
	})
	conn := dialTestDataConn(t, srv, "", nil)
	if err := conn.SetReadDeadline(time.Now().Add(50 * time.Millisecond)); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}
	_, err := conn.Read(make([]byte, 4))
	var netErr net.Error
	if !errors.As(err, &netErr) || !netErr.Timeout() {
		t.Fatalf("Read error = %v, want a timeout", err)
	}
}

// writeRawFrame writes one unmasked frame with a short payload.
func writeRawFrame(nc net.Conn, b0 byte, payload []byte) {
	_, _ = nc.Write(append([]byte{b0, byte(len(payload))}, payload...))
}

// writeRawOversize writes a binary frame header announcing size bytes, which
// exceeds the client's message bound, without the payload.
func writeRawOversize(nc net.Conn, size int) {
	header := []byte{0x82, 126, byte(size >> 8), byte(size)}
	_, _ = nc.Write(header)
}

// writeRawMaskedFrame writes one masked frame, which a server must not send.
func writeRawMaskedFrame(nc net.Conn, b0 byte, payload []byte) {
	key := [4]byte{1, 2, 3, 4}
	masked := make([]byte, len(payload))
	for i := range payload {
		masked[i] = payload[i] ^ key[i&3]
	}
	frame := []byte{b0, 0x80 | byte(len(payload)), key[0], key[1], key[2], key[3]}
	_, _ = nc.Write(append(frame, masked...))
}

// readClientClose reads one close frame the client sent, unmasking it, and
// returns its code.
func readClientClose(nc net.Conn) (int, error) {
	_ = nc.SetReadDeadline(time.Now().Add(2 * time.Second))
	br := bufio.NewReader(nc)
	var first [2]byte
	if _, err := io.ReadFull(br, first[:]); err != nil {
		return -1, err
	}
	if first[0]&0x0f != 0x8 {
		return -1, fmt.Errorf("opcode %#x is not close", first[0]&0x0f)
	}
	masked := first[1]&0x80 != 0
	length := int(first[1] & 0x7f)
	if length == 126 {
		var ext [2]byte
		if _, err := io.ReadFull(br, ext[:]); err != nil {
			return -1, err
		}
		length = int(binary.BigEndian.Uint16(ext[:]))
	}
	if length > 125 {
		return -1, fmt.Errorf("close payload of %d bytes", length)
	}
	var key [4]byte
	if masked {
		if _, err := io.ReadFull(br, key[:]); err != nil {
			return -1, err
		}
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(br, payload); err != nil {
		return -1, err
	}
	if masked {
		for i := range payload {
			payload[i] ^= key[i&3]
		}
	}
	if len(payload) < 2 {
		return 0, nil
	}
	return int(binary.BigEndian.Uint16(payload[:2])), nil
}

// TestDataConnCloseUnblocksWrite checks that calling Close while a Write is
// blocked on a relay that stopped reading makes the Write return an error, and
// that Close then returns itself.
func TestDataConnCloseUnblocksWrite(t *testing.T) {
	release := make(chan struct{})
	srv := startRawDataServer(t, true, func(nc net.Conn) { <-release })
	releaseOnce := closeOnce(release)
	conn := dialTestDataConn(t, srv, "", nil)
	// Cleanups run last registered first, so releasing the relay before the
	// connection's cleanup lets a Close stuck behind the blocked Write finish and
	// keeps the cleanup from waiting on it.
	t.Cleanup(releaseOnce)

	writeDone := make(chan error, 1)
	go func() {
		_, err := conn.Write(bytes.Repeat([]byte("a"), 8<<20))
		writeDone <- err
	}()

	// The relay never reads, so the Write fills the socket and blocks. Failing a
	// Write that returns early keeps that precondition explicit.
	select {
	case err := <-writeDone:
		t.Fatalf("Write returned before Close, with %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	closeDone := make(chan time.Duration, 1)
	go func() {
		start := time.Now()
		_ = conn.Close()
		closeDone <- time.Since(start)
	}()

	// hangBound only catches a hang, so it sits far above any scheduling delay.
	const hangBound = 15 * time.Second
	select {
	case err := <-writeDone:
		if err == nil {
			t.Fatal("Close did not interrupt the blocked Write")
		}
	case <-time.After(hangBound):
		t.Fatal("Close did not unblock the Write")
	}
	var closeElapsed time.Duration
	select {
	case closeElapsed = <-closeDone:
	case <-time.After(hangBound):
		t.Fatal("Close did not return after unblocking the Write")
	}

	// closeBound holds Close to a ceiling well above scheduling latency but
	// below hangBound.
	const closeBound = 10 * time.Second
	if closeElapsed > closeBound {
		t.Fatalf("Close took %v, want at most one second plus scheduling margin", closeElapsed)
	}
	releaseOnce()
}

// closeBoundBehindStuckWrite bounds how long the close paths may take behind a
// Write that no deadline wakes, with room for scheduling.
const closeBoundBehindStuckWrite = 5 * time.Second

// stuckWriteConn is a net.Conn whose Write blocks once armed and whose deadline
// methods do nothing, so only closing the connection releases the write.
type stuckWriteConn struct {
	net.Conn
	armed   <-chan struct{}
	blocked chan struct{}
	once    sync.Once
}

func (c *stuckWriteConn) Write(p []byte) (int, error) {
	select {
	case <-c.armed:
		c.once.Do(func() { close(c.blocked) })
	default:
	}
	return c.Conn.Write(p)
}

func (c *stuckWriteConn) SetDeadline(time.Time) error      { return nil }
func (c *stuckWriteConn) SetReadDeadline(time.Time) error  { return nil }
func (c *stuckWriteConn) SetWriteDeadline(time.Time) error { return nil }

// startStuckWriteDataConn returns a data connection over an in-memory
// connection whose Write blocks after the opening handshake, and a channel
// closed once that Write holds the write lock.
func startStuckWriteDataConn(t testing.TB) (*dataConn, <-chan struct{}) {
	t.Helper()
	clientSide, relaySide := net.Pipe()
	armed := make(chan struct{})
	blocked := make(chan struct{})
	release := make(chan struct{})
	t.Cleanup(func() {
		close(release)
		_ = relaySide.Close()
		_ = clientSide.Close()
	})
	go serveStuckWriteUpgrade(relaySide, release)
	nc := &stuckWriteConn{Conn: clientSide, armed: armed, blocked: blocked}
	target := &url.URL{Scheme: "wss", Host: "relay.test", Path: relayproto.PathConnect}
	ws, resp, err := relayws.Client(context.Background(), nc, relayws.ClientRequest{
		URL:         target,
		Subprotocol: relayproto.Subprotocol,
	})
	if err != nil {
		t.Fatalf("opening the in-memory WebSocket: %v", err)
	}
	if resp == nil || resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("opening the in-memory WebSocket: response %v", resp)
	}
	close(armed)
	return &dataConn{
		ws:      ws,
		tcp:     nc,
		addr:    Addr{Relay: "relay.test"},
		readBuf: make([]byte, relayws.MaxMessage),
	}, blocked
}

// serveStuckWriteUpgrade answers the opening handshake on nc and then stops
// reading until release closes.
func serveStuckWriteUpgrade(nc net.Conn, release <-chan struct{}) {
	br := bufio.NewReader(nc)
	key := ""
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			return
		}
		if line == "\r\n" {
			break
		}
		name, value, ok := strings.Cut(line, ":")
		if ok && strings.EqualFold(strings.TrimSpace(name), "Sec-WebSocket-Key") {
			key = strings.TrimSpace(value)
		}
	}
	_, _ = fmt.Fprintf(nc, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\nSec-WebSocket-Protocol: %s\r\n\r\n",
		websocketAcceptKey(key), relayproto.Subprotocol)
	<-release
}

// startStuckWrite blocks a Write on conn and returns it once it holds the write
// lock, with a channel that carries its error.
func startStuckWrite(t *testing.T, conn *dataConn, blocked <-chan struct{}) <-chan error {
	t.Helper()
	writeDone := make(chan error, 1)
	go func() {
		_, err := conn.Write(bytes.Repeat([]byte("a"), 8<<20))
		writeDone <- err
	}()
	select {
	case <-blocked:
	case <-time.After(closeBoundBehindStuckWrite):
		t.Fatal("the Write did not block")
	}
	return writeDone
}

// TestDataConnCloseBoundedBehindStuckWrite checks that Close returns within the
// bound and unblocks a Write that no deadline wakes.
func TestDataConnCloseBoundedBehindStuckWrite(t *testing.T) {
	conn, blocked := startStuckWriteDataConn(t)
	writeDone := startStuckWrite(t, conn, blocked)

	closeDone := make(chan error, 1)
	go func() { closeDone <- conn.Close() }()
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close returned %v", err)
		}
	case <-time.After(closeBoundBehindStuckWrite):
		t.Fatal("Close did not return within the bound behind a stuck Write")
	}
	select {
	case err := <-writeDone:
		if err == nil {
			t.Fatal("Close did not interrupt the stuck Write")
		}
	case <-time.After(closeBoundBehindStuckWrite):
		t.Fatal("the stuck Write did not return")
	}
}

// TestDataConnShutdownBoundedBehindStuckWrite checks the same bound and the same
// release for shutdown.
func TestDataConnShutdownBoundedBehindStuckWrite(t *testing.T) {
	conn, blocked := startStuckWriteDataConn(t)
	writeDone := startStuckWrite(t, conn, blocked)

	shutdownDone := make(chan struct{})
	go func() {
		conn.shutdown(uint16(relayproto.CloseNormal), "")
		close(shutdownDone)
	}()
	select {
	case <-shutdownDone:
	case <-time.After(closeBoundBehindStuckWrite):
		t.Fatal("shutdown did not return within the bound behind a stuck Write")
	}
	select {
	case err := <-writeDone:
		if err == nil {
			t.Fatal("shutdown did not interrupt the stuck Write")
		}
	case <-time.After(closeBoundBehindStuckWrite):
		t.Fatal("the stuck Write did not return")
	}
}

// fullSendBufferConn is a net.Conn whose writes pass through to a pipe until it
// is armed. After that it accepts one write, the close frame, and then blocks
// every later write until the write deadline passes, like a socket whose send
// buffer is full. Reads pass through, so the peer is the one that never reads.
type fullSendBufferConn struct {
	nc net.Conn

	mu       sync.Mutex
	armed    bool
	accepted bool
	deadline time.Time
	changed  chan struct{}
	closed   chan struct{}
}

func newFullSendBufferConn(nc net.Conn) *fullSendBufferConn {
	return &fullSendBufferConn{nc: nc, changed: make(chan struct{}), closed: make(chan struct{})}
}

// arm makes the next write fill the buffer and every later write block.
func (c *fullSendBufferConn) arm() {
	c.mu.Lock()
	c.armed = true
	c.mu.Unlock()
}

// writeAccepted reports whether the one write after arm was taken.
func (c *fullSendBufferConn) writeAccepted() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.accepted
}

func (c *fullSendBufferConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	if !c.armed {
		c.mu.Unlock()
		return c.nc.Write(p)
	}
	if !c.accepted {
		c.accepted = true
		c.mu.Unlock()
		return len(p), nil
	}
	for {
		deadline, changed := c.deadline, c.changed
		c.mu.Unlock()
		if err := waitUntilFullBufferAllowsWrite(c.closed, changed, deadline); err != nil {
			return 0, err
		}
		c.mu.Lock()
	}
}

// waitUntilFullBufferAllowsWrite blocks until deadline passes, the deadline
// changes, or the connection closes. A zero deadline means no limit.
func waitUntilFullBufferAllowsWrite(closed, changed <-chan struct{}, deadline time.Time) error {
	if deadline.IsZero() {
		select {
		case <-changed:
			return nil
		case <-closed:
			return net.ErrClosed
		}
	}
	wait := time.Until(deadline)
	if wait <= 0 {
		return os.ErrDeadlineExceeded
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
		return os.ErrDeadlineExceeded
	case <-changed:
		return nil
	case <-closed:
		return net.ErrClosed
	}
}

func (c *fullSendBufferConn) Read(p []byte) (int, error) { return c.nc.Read(p) }

func (c *fullSendBufferConn) SetDeadline(t time.Time) error {
	if err := c.nc.SetDeadline(t); err != nil {
		return err
	}
	return c.SetWriteDeadline(t)
}

func (c *fullSendBufferConn) SetReadDeadline(t time.Time) error { return c.nc.SetReadDeadline(t) }

func (c *fullSendBufferConn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	c.deadline = t
	close(c.changed)
	c.changed = make(chan struct{})
	c.mu.Unlock()
	return c.nc.SetWriteDeadline(t)
}

func (c *fullSendBufferConn) Close() error {
	c.mu.Lock()
	select {
	case <-c.closed:
	default:
		close(c.closed)
	}
	c.mu.Unlock()
	return c.nc.Close()
}

func (c *fullSendBufferConn) LocalAddr() net.Addr  { return c.nc.LocalAddr() }
func (c *fullSendBufferConn) RemoteAddr() net.Addr { return c.nc.RemoteAddr() }

// serveCloseFrameUpgrade answers the opening handshake over TLS, sends one close
// frame to the client, and then stops reading until release closes.
func serveCloseFrameUpgrade(nc net.Conn, release <-chan struct{}) {
	defer func() { _ = nc.Close() }()
	br := bufio.NewReader(nc)
	key := ""
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			return
		}
		if line == "\r\n" {
			break
		}
		name, value, ok := strings.Cut(line, ":")
		if ok && strings.EqualFold(strings.TrimSpace(name), "Sec-WebSocket-Key") {
			key = strings.TrimSpace(value)
		}
	}
	if _, err := fmt.Fprintf(nc, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\nSec-WebSocket-Protocol: %s\r\n\r\n",
		websocketAcceptKey(key), relayproto.Subprotocol); err != nil {
		return
	}
	writeRawFrame(nc, 0x88, []byte{0x03, 0xe8})
	<-release
}

// startFullSendBufferDataConn returns a data connection whose TLS send buffer
// accepts the close frame and then fills, over a pipe whose peer never reads.
func startFullSendBufferDataConn(t testing.TB) (*dataConn, *fullSendBufferConn) {
	t.Helper()
	ca := newVerifyCA(t)
	cert := ca.leafWithKey(t, []net.IP{net.ParseIP("127.0.0.1")})
	serverRaw, clientRaw := net.Pipe()
	buffered := newFullSendBufferConn(clientRaw)
	release := make(chan struct{})
	t.Cleanup(func() {
		close(release)
		_ = buffered.Close()
		_ = serverRaw.Close()
	})
	go func() {
		server := tls.Server(serverRaw, &tls.Config{Certificates: []tls.Certificate{cert}})
		defer func() { _ = server.Close() }()
		if err := server.Handshake(); err != nil {
			return
		}
		serveCloseFrameUpgrade(server, release)
	}()
	tlsConn := tls.Client(buffered, &tls.Config{RootCAs: ca.roots, ServerName: "127.0.0.1"})
	target := &url.URL{Scheme: "wss", Host: "relay.test", Path: relayproto.PathConnect}
	ws, resp, err := relayws.Client(context.Background(), tlsConn, relayws.ClientRequest{
		URL:         target,
		Subprotocol: relayproto.Subprotocol,
	})
	if err != nil {
		t.Fatalf("opening the WebSocket over TLS: %v", err)
	}
	if resp == nil || resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("opening the WebSocket over TLS: response %v", resp)
	}
	buffered.arm()
	return &dataConn{
		ws:      ws,
		tcp:     tlsConn,
		addr:    Addr{Relay: "relay.test"},
		readBuf: make([]byte, relayws.MaxMessage),
	}, buffered
}

// TestDataConnCloseBoundedWithFullSendBuffer checks that Close returns within
// its bound when no write is in flight and the send buffer is full, so the TLS
// close_notify alert cannot be written.
func TestDataConnCloseBoundedWithFullSendBuffer(t *testing.T) {
	conn, buffered := startFullSendBufferDataConn(t)
	start := time.Now()
	err := conn.Close()
	elapsed := time.Since(start)
	if !buffered.writeAccepted() {
		t.Fatal("the close frame was not written into the send buffer")
	}
	// The bound sits above the one-second close-frame wait and well below the
	// five-second deadline tls.Conn.Close sets for close_notify.
	const bound = 2 * closeFrameWait
	if elapsed > bound {
		t.Fatalf("Close took %v with a full send buffer, want at most %v (Close returned %v)", elapsed, bound, err)
	}
	if err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// TestDataConnRelayClosedBoundedBehindStuckWrite checks the same bound and the
// same release for relayClosed.
func TestDataConnRelayClosedBoundedBehindStuckWrite(t *testing.T) {
	conn, blocked := startStuckWriteDataConn(t)
	writeDone := startStuckWrite(t, conn, blocked)

	closedDone := make(chan error, 1)
	go func() {
		closedDone <- conn.relayClosed(relayws.Frame{Kind: relayws.FrameClose, Code: uint16(relayproto.CloseNormal)})
	}()
	select {
	case err := <-closedDone:
		var closeErr *CloseError
		if !errors.As(err, &closeErr) {
			t.Fatalf("relayClosed returned %v, want a *CloseError", err)
		}
	case <-time.After(closeBoundBehindStuckWrite):
		t.Fatal("relayClosed did not return within the bound behind a stuck Write")
	}
	select {
	case err := <-writeDone:
		if err == nil {
			t.Fatal("relayClosed did not interrupt the stuck Write")
		}
	case <-time.After(closeBoundBehindStuckWrite):
		t.Fatal("the stuck Write did not return")
	}
}
