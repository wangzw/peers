package node

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"os"
	"syscall"
	"testing"
	"time"
)

// tcpConnPair returns two ends of a fresh loopback TCP connection. Both are
// closed at cleanup.
func tcpConnPair(t *testing.T) (net.Conn, net.Conn) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening on loopback: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })

	type acceptResult struct {
		conn net.Conn
		err  error
	}
	accepted := make(chan acceptResult, 1)
	go func() {
		conn, err := listener.Accept()
		accepted <- acceptResult{conn: conn, err: err}
	}()

	dialed, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatalf("dialing loopback: %v", err)
	}
	result := <-accepted
	if result.err != nil {
		_ = dialed.Close()
		t.Fatalf("accepting loopback: %v", result.err)
	}
	t.Cleanup(func() {
		_ = dialed.Close()
		_ = result.conn.Close()
	})
	return dialed, result.conn
}

// newStreamPair starts a stream between two loopback TCP pairs and returns it
// with the controller end of each pair: ctlA talks to endA and ctlB to endB.
func newStreamPair(t *testing.T, recordLimit int) (*stream, net.Conn, net.Conn) {
	t.Helper()
	ctlA, endA := tcpConnPair(t)
	endB, ctlB := tcpConnPair(t)
	s := newStream(endA, endB, recordLimit)
	s.start()
	t.Cleanup(func() {
		s.close()
		s.wait()
	})
	return s, ctlA, ctlB
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// TestStreamHalfClose checks that a half-close in each direction reaches the
// far side as EOF and that both directions count their bytes.
func TestStreamHalfClose(t *testing.T) {
	s, ctlA, ctlB := newStreamPair(t, -1)

	if _, err := ctlA.Write([]byte("hello")); err != nil {
		t.Fatalf("writing up: %v", err)
	}
	got := make([]byte, len("hello"))
	_ = ctlB.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.ReadFull(ctlB, got); err != nil {
		t.Fatalf("reading up: %v", err)
	}
	if string(got) != "hello" {
		t.Fatalf("up carried %q, want %q", got, "hello")
	}

	if err := ctlA.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatalf("half-closing up: %v", err)
	}
	buf := make([]byte, 1)
	_ = ctlB.SetReadDeadline(time.Now().Add(5 * time.Second))
	if n, err := ctlB.Read(buf); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("up half-close: read = (%d, %v), want (0, EOF)", n, err)
	}
	waitFor(t, "the up direction to report EOF", func() bool {
		return errors.Is(s.endReason(dirUp), io.EOF)
	})

	_ = ctlB.SetReadDeadline(time.Time{})
	if _, err := ctlB.Write([]byte("world")); err != nil {
		t.Fatalf("writing down: %v", err)
	}
	got = make([]byte, len("world"))
	_ = ctlA.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.ReadFull(ctlA, got); err != nil {
		t.Fatalf("reading down: %v", err)
	}
	if string(got) != "world" {
		t.Fatalf("down carried %q, want %q", got, "world")
	}

	if err := ctlB.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatalf("half-closing down: %v", err)
	}
	_ = ctlA.SetReadDeadline(time.Now().Add(5 * time.Second))
	if n, err := ctlA.Read(buf); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("down half-close: read = (%d, %v), want (0, EOF)", n, err)
	}

	waitFor(t, "the up byte count", func() bool { return s.bytesUp() == int64(len("hello")) })
	waitFor(t, "the down byte count", func() bool { return s.bytesDown() == int64(len("world")) })
}

// TestStreamResetSendsRST checks that resetting one end is seen by its peer as
// ECONNRESET rather than EOF.
func TestStreamResetSendsRST(t *testing.T) {
	s, _, ctlB := newStreamPair(t, -1)

	s.reset(endB)

	_ = ctlB.SetReadDeadline(time.Now().Add(5 * time.Second))
	n, err := ctlB.Read(make([]byte, 1))
	if n != 0 {
		t.Fatalf("read %d bytes after reset, want none", n)
	}
	if !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("read error = %v, want ECONNRESET", err)
	}
	waitFor(t, "the down direction to report a non-EOF error", func() bool {
		err := s.endReason(dirDown)
		return err != nil && !errors.Is(err, io.EOF)
	})
}

// TestStreamReadErrorResetsOtherEnd checks that a source that fails with a
// reset resets the other end and that its direction reports a non-EOF error.
func TestStreamReadErrorResetsOtherEnd(t *testing.T) {
	s, ctlA, ctlB := newStreamPair(t, -1)

	if err := ctlB.(*net.TCPConn).SetLinger(0); err != nil {
		t.Fatalf("setting linger: %v", err)
	}
	if err := ctlB.Close(); err != nil {
		t.Fatalf("closing the resetting end: %v", err)
	}

	_ = ctlA.SetReadDeadline(time.Now().Add(5 * time.Second))
	if n, err := ctlA.Read(make([]byte, 1)); n != 0 || !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("far end read = (%d, %v), want ECONNRESET", n, err)
	}
	waitFor(t, "the down direction to report a non-EOF error", func() bool {
		err := s.endReason(dirDown)
		return err != nil && !errors.Is(err, io.EOF)
	})
}

// TestStreamStallHoldsAndDeliversInOrder checks that a stall delivers nothing
// before it is released, counts what it holds, and then delivers the data and
// the EOF in order.
func TestStreamStallHoldsAndDeliversInOrder(t *testing.T) {
	s, ctlA, ctlB := newStreamPair(t, -1)

	s.stall()
	if _, err := ctlA.Write([]byte("abc")); err != nil {
		t.Fatalf("writing during stall: %v", err)
	}
	waitFor(t, "the stalled bytes to be held", func() bool { return s.bytesHeld() == 3 })
	if err := ctlA.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatalf("half-closing during stall: %v", err)
	}
	waitFor(t, "the up direction to report EOF", func() bool {
		return errors.Is(s.endReason(dirUp), io.EOF)
	})

	_ = ctlB.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	n, err := ctlB.Read(make([]byte, 1))
	if err == nil || n != 0 {
		t.Fatalf("read before unstall = (%d, %v), want a timeout", n, err)
	}
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("read before unstall = %v, want a timeout", err)
	}
	_ = ctlB.SetReadDeadline(time.Time{})

	s.unstall()

	got := make([]byte, 3)
	_ = ctlB.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.ReadFull(ctlB, got); err != nil {
		t.Fatalf("reading after unstall: %v", err)
	}
	if string(got) != "abc" {
		t.Fatalf("stalled bytes = %q, want %q", got, "abc")
	}
	if n, err := ctlB.Read(make([]byte, 1)); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("EOF after unstall: read = (%d, %v), want (0, EOF)", n, err)
	}
	waitFor(t, "the held bytes to clear", func() bool { return s.bytesHeld() == 0 })
}

// TestStreamStallHoldsDownDirection checks that a stall also holds the second
// direction's data and EOF until unstall.
func TestStreamStallHoldsDownDirection(t *testing.T) {
	s, ctlA, ctlB := newStreamPair(t, -1)

	s.stall()
	if _, err := ctlB.Write([]byte("xyz")); err != nil {
		t.Fatalf("writing down during stall: %v", err)
	}
	if err := ctlB.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatalf("half-closing down during stall: %v", err)
	}
	waitFor(t, "the down direction to report EOF", func() bool {
		return errors.Is(s.endReason(dirDown), io.EOF)
	})

	_ = ctlA.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	if n, err := ctlA.Read(make([]byte, 1)); n != 0 || !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("down read before unstall = (%d, %v), want a timeout", n, err)
	}
	_ = ctlA.SetReadDeadline(time.Time{})

	s.unstall()

	if got := readN(t, ctlA, 3); got != "xyz" {
		t.Fatalf("down read after unstall = %q", got)
	}
	_ = ctlA.SetReadDeadline(time.Now().Add(5 * time.Second))
	if n, err := ctlA.Read(make([]byte, 1)); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("down EOF after unstall = (%d, %v)", n, err)
	}
}

// TestStreamRecordLimit checks that a direction records up to its limit,
// counts past it without storing, and that Scan searches what was recorded.
func TestStreamRecordLimit(t *testing.T) {
	s, ctlA, ctlB := newStreamPair(t, 4)

	if _, err := ctlA.Write([]byte("0123456789")); err != nil {
		t.Fatalf("writing: %v", err)
	}
	_ = ctlB.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.ReadFull(ctlB, make([]byte, 10)); err != nil {
		t.Fatalf("reading: %v", err)
	}
	waitFor(t, "the byte count to reach 10", func() bool { return s.bytesUp() == 10 })

	if got := s.recorded(dirUp); string(got) != "0123" {
		t.Fatalf("recorded up = %q, want %q", got, "0123")
	}
	got := s.scan([][]byte{[]byte("0123"), []byte("4567")})
	if !got[0] || got[1] {
		t.Fatalf("scan = %v, want [true false]", got)
	}
}

// TestStreamScanSearchesBothDirections checks that Scan finds a needle in
// either recorded direction.
func TestStreamScanSearchesBothDirections(t *testing.T) {
	s, ctlA, ctlB := newStreamPair(t, 0)

	if _, err := ctlA.Write([]byte("alpha")); err != nil {
		t.Fatalf("writing up: %v", err)
	}
	if _, err := ctlB.Write([]byte("bravo")); err != nil {
		t.Fatalf("writing down: %v", err)
	}
	_ = ctlA.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.ReadFull(ctlA, make([]byte, 5)); err != nil {
		t.Fatalf("reading down: %v", err)
	}
	_ = ctlB.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.ReadFull(ctlB, make([]byte, 5)); err != nil {
		t.Fatalf("reading up: %v", err)
	}

	got := s.scan([][]byte{[]byte("alpha"), []byte("bravo"), []byte("charlie")})
	if !got[0] || !got[1] || got[2] {
		t.Fatalf("scan = %v, want [true true false]", got)
	}
}

// TestStreamTLSRecords checks that both directions of a real crypto/tls
// session recorded over loopback parse as TLS records.
func TestStreamTLSRecords(t *testing.T) {
	cert, err := NewSelfSignedCert()
	if err != nil {
		t.Fatalf("generating a certificate: %v", err)
	}
	s, ctlA, ctlB := newStreamPair(t, 0)

	client := tls.Client(ctlA, &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS13})
	server := tls.Server(ctlB, &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	serverErr := make(chan error, 1)
	go func() { serverErr <- server.HandshakeContext(ctx) }()
	if err := client.HandshakeContext(ctx); err != nil {
		t.Fatalf("client handshake: %v", err)
	}
	if err := <-serverErr; err != nil {
		t.Fatalf("server handshake: %v", err)
	}

	_ = server.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := client.Write([]byte("ping")); err != nil {
		t.Fatalf("writing ping: %v", err)
	}
	if _, err := io.ReadFull(server, make([]byte, 4)); err != nil {
		t.Fatalf("reading ping: %v", err)
	}
	_ = client.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := server.Write([]byte("pong")); err != nil {
		t.Fatalf("writing pong: %v", err)
	}
	if _, err := io.ReadFull(client, make([]byte, 4)); err != nil {
		t.Fatalf("reading pong: %v", err)
	}

	for _, dir := range []streamDir{dirUp, dirDown} {
		records, err := parseTLSRecords(s.recorded(dir))
		if err != nil {
			t.Fatalf("parsing direction %d: %v", dir, err)
		}
		if len(records) == 0 {
			t.Fatalf("direction %d recorded no TLS record", dir)
		}
		for _, record := range records {
			if record.Type < 20 || record.Type > 23 {
				t.Fatalf("direction %d record type = %d, want 20 to 23", dir, record.Type)
			}
		}
	}
}

// TestParseTLSRecordsRejectsPlaintext checks that bytes that are not a TLS
// record are rejected, including a header whose version and length look valid.
func TestParseTLSRecordsRejectsPlaintext(t *testing.T) {
	plain := []byte("GET / HTTP/1.1\r\nHost: example\r\n\r\n")
	if _, err := parseTLSRecords(plain); err == nil {
		t.Fatalf("parsed plaintext %q as TLS", plain)
	}

	notRecord := []byte{0x00, 0x03, 0x03, 0x00, 0x00}
	if _, err := parseTLSRecords(notRecord); err == nil {
		t.Fatalf("parsed the non-record header % x as TLS", notRecord)
	}
}

// TestParseTLSRecordsValidatesHeaders checks the version, length and trailing
// byte checks, and that a recording short of one complete record is an error.
func TestParseTLSRecordsValidatesHeaders(t *testing.T) {
	valid := []byte{23, 0x03, 0x03, 0x00, 0x03, 'a', 'b', 'c'}
	records, err := parseTLSRecords(valid)
	if err != nil {
		t.Fatalf("parsing a valid record: %v", err)
	}
	if len(records) != 1 || records[0].Type != 23 || records[0].Length != 3 {
		t.Fatalf("records = %+v, want one application-data record of length 3", records)
	}

	// A complete record may be followed by a valid header prefix or by a
	// truncated record body.
	prefix := append(append([]byte(nil), valid...), 0x17, 0x03)
	if records, err := parseTLSRecords(prefix); err != nil || len(records) != 1 {
		t.Fatalf("a complete record followed by a header prefix: records=%d, err=%v", len(records), err)
	}
	truncated := append(append([]byte(nil), valid...), 0x17, 0x03, 0x03, 0x00, 0x10, 'x')
	if records, err := parseTLSRecords(truncated); err != nil || len(records) != 1 {
		t.Fatalf("a complete record followed by a truncated body: records=%d, err=%v", len(records), err)
	}

	if _, err := parseTLSRecords([]byte{0x16, 0x03, 0x05, 0x00, 0x01, 0x00}); err == nil {
		t.Fatal("parsed a record with version 0x0305")
	}
	oversized := append([]byte{0x17, 0x03, 0x03, 0x50, 0x00}, make([]byte, 0x5000)...)
	if _, err := parseTLSRecords(oversized); err == nil {
		t.Fatal("parsed a record declaring 0x5000 bytes")
	}
	trailing := append(append([]byte(nil), valid...), []byte("GET ")...)
	if _, err := parseTLSRecords(trailing); err == nil {
		t.Fatal("parsed a valid record followed by trailing plaintext")
	}
	if _, err := parseTLSRecords([]byte("hi")); err == nil {
		t.Fatal("parsed two trailing bytes as a record")
	}
	if _, err := parseTLSRecords(nil); err == nil {
		t.Fatal("parsed an empty recording as a record")
	}
	if _, err := parseTLSRecords([]byte{0x17, 0x03, 0x03, 0x00, 0x10, 'x'}); err == nil {
		t.Fatal("parsed a first record that is truncated")
	}
}
