package link

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/link/linkpb"
	"github.com/wangzw/peers/internal/testkit/linktest"
	"golang.org/x/net/http2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// eventTimeout is the fallback bound for a wait that would never complete; it
// must not be shorter than the product's default keepalive interval plus
// timeout (15s + 10s), the values linktest.FakeSettings returns.
const eventTimeout = 15*time.Second + 10*time.Second

// largePayloadTimeout derives the large-payload guard from the product's
// keepalive liveness bound so a slow transfer the product still considers alive
// is not failed.
func largePayloadTimeout(settings *linktest.FakeSettings) time.Duration {
	return settings.KeepaliveInterval() + settings.KeepaliveTimeout()
}

// authReadyTimeout bounds the wait for the server to finish authenticating a
// stream; the success path never spends it.
const authReadyTimeout = 30 * time.Second

// transportTestLink bundles a Link with the fakes behind it.
type transportTestLink struct {
	*Link
	peers    *linktest.FakePeers
	settings *linktest.FakeSettings
	clock    *linktest.FakeClock
}

func newTransportTestLink(t *testing.T) *transportTestLink {
	t.Helper()
	return newTransportTestLinkWithLogger(t, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func newTransportTestLinkWithLogger(t *testing.T, logger *slog.Logger) *transportTestLink {
	t.Helper()
	peers := linktest.NewFakePeers(t)
	settings := linktest.NewFakeSettings("test")
	clock := linktest.NewFakeClock(time.Unix(1_700_000_000, 0))
	l, err := New(Options{
		Peers:    peers,
		Settings: settings,
		Clock:    clock,
		Logger:   logger,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return &transportTestLink{Link: l, peers: peers, settings: settings, clock: clock}
}

func startTransportServer(t *testing.T, l *Link, onStream func(*conn, *trackedConn)) string {
	t.Helper()
	raw, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	ln := &trackingListener{Listener: raw, reg: l.unauth}
	srv := l.newGRPCServer(onStream)
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() {
		srv.Stop()
		_ = ln.Close()
	})
	return raw.Addr().String()
}

func dialTestConnection(t *testing.T, l *Link, addr string) (*tls.Conn, peerIdentity) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	tc, id, err := l.dialTLS(ctx, addr, nil)
	if err != nil {
		t.Fatalf("dialTLS: %v", err)
	}
	t.Cleanup(func() { _ = tc.Close() })
	return tc, id
}

func openTestStream(t *testing.T, l *Link, addr string) (*conn, peerIdentity) {
	t.Helper()
	tc, id := dialTestConnection(t, l, addr)
	c, err := l.openClientStream(tc, id, addr)
	if err != nil {
		t.Fatalf("openClientStream: %v", err)
	}
	t.Cleanup(func() { c.closeAsync(FailConnectionLost) })
	return c, id
}

// TestDialTLSReturnsServerIdentity checks that dialTLS returns the server's
// fingerprint and negotiates TLS 1.3.
func TestDialTLSReturnsServerIdentity(t *testing.T) {
	server := newTransportTestLink(t)
	addr := startTransportServer(t, server.Link, func(*conn, *trackedConn) {})
	client := newTransportTestLink(t)

	tc, id := dialTestConnection(t, client.Link, addr)
	if want := server.peers.Fingerprint(); id.fp != want {
		t.Fatalf("dialTLS fingerprint = %s, want server identity %s", id.fp, want)
	}
	if got := tc.ConnectionState().Version; got != tls.VersionTLS13 {
		t.Fatalf("negotiated TLS version = %#x, want TLS 1.3", got)
	}
	if len(id.pub) != 32 {
		t.Fatalf("identity public key has %d bytes, want 32", len(id.pub))
	}
}

// TestServerSeesClientIdentity checks that the server reads the client's
// fingerprint from the handshake.
func TestServerSeesClientIdentity(t *testing.T) {
	server := newTransportTestLink(t)
	seen := make(chan peerIdentity, 1)
	addr := startTransportServer(t, server.Link, func(c *conn, _ *trackedConn) {
		seen <- c.id
	})
	client := newTransportTestLink(t)

	openTestStream(t, client.Link, addr)

	select {
	case id := <-seen:
		if want := client.peers.Fingerprint(); id.fp != want {
			t.Fatalf("server saw %s, want client identity %s", id.fp, want)
		}
	case <-time.After(eventTimeout):
		t.Fatal("server did not accept the stream")
	}
}

// TestServerRejectsClientWithoutCertificate checks that a client presenting no
// certificate is disconnected before onStream runs.
func TestServerRejectsClientWithoutCertificate(t *testing.T) {
	server := newTransportTestLink(t)
	called := make(chan struct{}, 1)
	addr := startTransportServer(t, server.Link, func(*conn, *trackedConn) {
		called <- struct{}{}
	})

	raw, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = raw.Close() })
	tc := tls.Client(raw, &tls.Config{
		MinVersion:         tls.VersionTLS13,
		MaxVersion:         tls.VersionTLS13,
		InsecureSkipVerify: true,
	})
	// The TLS layer only requests a client certificate, so the handshake itself
	// may succeed; the server must then reject the connection for having no
	// peer certificate.
	_ = tc.Handshake()
	_ = tc.SetReadDeadline(time.Now().Add(eventTimeout))
	// A close shows up as EOF or a reset; a read timeout would mean the server
	// kept the connection open, so it must fail rather than count as a close.
	_, err = tc.Read(make([]byte, 1))
	var netErr net.Error
	switch {
	case err == nil:
		t.Fatal("server kept a certificate-less connection open")
	case errors.As(err, &netErr) && netErr.Timeout():
		t.Fatal("the certificate-less connection stayed open: the read timed out instead of closing")
	}

	// The TLS handshake already ended, so onStream cannot run after this point.
	select {
	case <-called:
		t.Fatal("onStream ran for a certificate-less client")
	default:
	}
}

// TestServerRejectsTLS12 checks that a TLS 1.2 handshake fails and onStream
// never runs.
func TestServerRejectsTLS12(t *testing.T) {
	server := newTransportTestLink(t)
	called := make(chan struct{}, 1)
	addr := startTransportServer(t, server.Link, func(*conn, *trackedConn) {
		called <- struct{}{}
	})
	client := newTransportTestLink(t)

	raw, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = raw.Close() })
	tc := tls.Client(raw, &tls.Config{
		Certificates:       []tls.Certificate{client.peers.Identity().Cert},
		MinVersion:         tls.VersionTLS12,
		MaxVersion:         tls.VersionTLS12,
		InsecureSkipVerify: true,
	})
	if err := tc.Handshake(); err == nil {
		t.Fatal("TLS 1.2 handshake succeeded against a TLS 1.3 server")
	}

	// The TLS handshake already failed, so onStream cannot run after this point.
	select {
	case <-called:
		t.Fatal("onStream ran for a TLS 1.2 client")
	default:
	}
}

// TestFramesRoundTripOverGRPC checks that frames travel both ways over the gRPC
// stream.
func TestFramesRoundTripOverGRPC(t *testing.T) {
	server := newTransportTestLink(t)
	received := make(chan []*linkpb.Frame, 1)
	addr := startTransportServer(t, server.Link, func(c *conn, tr *trackedConn) {
		// This handler stands in for serveInbound; mark the connection
		// authenticated so the pre-authentication read budget is off.
		if tr != nil {
			tr.authenticated()
		}
		ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
		defer cancel()
		frames := make([]*linkpb.Frame, 0, 3)
		for i := 0; i < 3; i++ {
			f, err := c.recv(ctx)
			if err != nil {
				return
			}
			frames = append(frames, f)
		}
		received <- frames
		for i := 0; i < 3; i++ {
			_ = c.sendDirect(ctx, &linkpb.Frame{Kind: 201, Payload: []byte{byte(i)}})
		}
	})
	client := newTransportTestLink(t)
	c, _ := openTestStream(t, client.Link, addr)

	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	for i := 0; i < 3; i++ {
		if err := c.sendDirect(ctx, &linkpb.Frame{Kind: 200, Payload: []byte{byte(i)}}); err != nil {
			t.Fatalf("client send %d: %v", i, err)
		}
	}

	var frames []*linkpb.Frame
	select {
	case frames = <-received:
	case <-time.After(eventTimeout):
		t.Fatal("server did not receive the frames")
	}
	for i, f := range frames {
		if f.GetKind() != 200 || !bytes.Equal(f.GetPayload(), []byte{byte(i)}) {
			t.Fatalf("server frame %d = kind %d payload %v", i, f.GetKind(), f.GetPayload())
		}
	}

	for i := 0; i < 3; i++ {
		f, err := c.recv(ctx)
		if err != nil {
			t.Fatalf("client recv %d: %v", i, err)
		}
		if f.GetKind() != 201 || !bytes.Equal(f.GetPayload(), []byte{byte(i)}) {
			t.Fatalf("server->client frame %d = kind %d payload %v", i, f.GetKind(), f.GetPayload())
		}
	}
}

// TestSecondStreamOnSameTransportRejected checks that a second stream on one
// connection fails and never reaches onStream.
func TestSecondStreamOnSameTransportRejected(t *testing.T) {
	server := newTransportTestLink(t)
	started := make(chan struct{}, 2)
	addr := startTransportServer(t, server.Link, func(*conn, *trackedConn) {
		started <- struct{}{}
	})
	client := newTransportTestLink(t)

	tc, id := dialTestConnection(t, client.Link, addr)
	cc, err := client.newGRPCClientConn(tc, id, addr)
	if err != nil {
		t.Fatalf("newGRPCClientConn: %v", err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	cli := linkpb.NewLinkClient(cc)

	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	first, err := cli.Connect(ctx)
	if err != nil {
		t.Fatalf("first Connect: %v", err)
	}
	_ = first
	select {
	case <-started:
	case <-time.After(eventTimeout):
		t.Fatal("first stream did not reach the server")
	}

	// The gRPC client takes the waiting branch and holds for a slot until this
	// context ends, so the deadline is how the expected path terminates.
	secondCtx, secondCancel := context.WithTimeout(context.Background(), time.Second)
	defer secondCancel()
	second, err := cli.Connect(secondCtx)
	if err == nil {
		_, err = second.Recv()
	}
	if err == nil {
		t.Fatal("second Connect stream was served")
	}

	select {
	case <-started:
		t.Fatal("second stream reached the server")
	default:
	}
}

// TestDialTimeoutUsesClock checks that dialTLS is canceled when the injected
// clock advances past the dial timeout.
func TestDialTimeoutUsesClock(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	var (
		mu    sync.Mutex
		conns []net.Conn
	)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, c)
			mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		<-done
		mu.Lock()
		for _, c := range conns {
			_ = c.Close()
		}
		mu.Unlock()
	})

	client := newTransportTestLink(t)
	const dialTimeout = 3 * time.Second
	client.settings.SetDialTimeout(dialTimeout)

	result := make(chan error, 1)
	go func() {
		_, _, err := client.dialTLS(context.Background(), ln.Addr().String(), nil)
		result <- err
	}()

	client.clock.WaitPending(t, 1)
	client.clock.Advance(dialTimeout)

	select {
	case err := <-result:
		if err == nil {
			t.Fatal("dialTLS succeeded against a server that never handshakes")
		}
	case <-time.After(eventTimeout):
		t.Fatal("dialTLS did not return after the dial timeout")
	}
}

// TestOnDialHookCalled checks that dialTLS calls the onDial test hook with the
// address.
func TestOnDialHookCalled(t *testing.T) {
	server := newTransportTestLink(t)
	addr := startTransportServer(t, server.Link, func(*conn, *trackedConn) {})
	client := newTransportTestLink(t)

	called := make(chan string, 1)
	SetTestKnobs(client.Link, TestKnobs{OnDial: func(address string) { called <- address }})
	dialTestConnection(t, client.Link, addr)

	select {
	case got := <-called:
		if got != addr {
			t.Fatalf("onDial address = %q, want %q", got, addr)
		}
	case <-time.After(eventTimeout):
		t.Fatal("onDial hook was not called")
	}
}

// TestLargePayloadRoundTrip checks that a 1.5 MiB frame survives a round trip
// once the connection is authenticated.
func TestLargePayloadRoundTrip(t *testing.T) {
	const payloadSize = 1572864
	payload := make([]byte, payloadSize)
	if _, err := rand.Read(payload); err != nil {
		t.Fatalf("random payload: %v", err)
	}

	server := newTransportTestLink(t)
	guard := largePayloadTimeout(server.settings)
	serverReceived := make(chan []byte, 1)
	serverFailed := make(chan error, 1)
	// authenticated is closed once the handler has marked the connection
	// authenticated, so the client can wait before it sends the large frame.
	authenticated := make(chan struct{})
	addr := startTransportServer(t, server.Link, func(c *conn, tr *trackedConn) {
		// This handler stands in for serveInbound; mark the connection
		// authenticated so a 1.5 MiB frame is not charged to the
		// pre-authentication read budget.
		if tr != nil {
			tr.authenticated()
		}
		close(authenticated)
		ctx, cancel := context.WithTimeout(context.Background(), guard)
		defer cancel()
		f, err := c.recv(ctx)
		if err != nil {
			serverFailed <- err
			return
		}
		serverReceived <- append([]byte(nil), f.GetPayload()...)
		echoCtx, echoCancel := context.WithTimeout(context.Background(), guard)
		defer echoCancel()
		_ = c.sendDirect(echoCtx, &linkpb.Frame{Kind: 200, Payload: payload})
	})
	client := newTransportTestLink(t)
	c, _ := openTestStream(t, client.Link, addr)

	// The reader goroutine charges bytes independently, so wait for the
	// handler's authentication before sending the large frame; removing this
	// wait restores the race.
	select {
	case <-authenticated:
	case <-time.After(authReadyTimeout):
		t.Fatal("server did not finish authenticating the stream")
	}

	// Each phase gets its own deadline so a slow send cannot consume the time
	// the reply is later given.
	sendCtx, sendCancel := context.WithTimeout(context.Background(), guard)
	defer sendCancel()
	if err := c.sendDirect(sendCtx, &linkpb.Frame{Kind: 200, Payload: payload}); err != nil {
		t.Fatalf("send large frame: %v", err)
	}
	select {
	case got := <-serverReceived:
		if !bytes.Equal(got, payload) {
			t.Fatal("server received a different payload")
		}
	case err := <-serverFailed:
		t.Fatalf("server did not receive the large frame: %v", err)
	case <-time.After(guard):
		t.Fatal("server did not receive the large frame")
	}

	replyCtx, replyCancel := context.WithTimeout(context.Background(), guard)
	defer replyCancel()
	reply, err := c.recv(replyCtx)
	if err != nil {
		t.Fatalf("receive large reply: %v", err)
	}
	if !bytes.Equal(reply.GetPayload(), payload) {
		t.Fatal("client received a different payload")
	}
}

// TestOversizedFrameRejectedBySender checks that sending a frame above the
// message limit fails with ResourceExhausted and never reaches the server.
func TestOversizedFrameRejectedBySender(t *testing.T) {
	server := newTransportTestLink(t)
	serverDone := make(chan *linkpb.Frame, 1)
	started := make(chan struct{})
	addr := startTransportServer(t, server.Link, func(c *conn, _ *trackedConn) {
		close(started)
		f, err := c.recv(context.Background())
		if err != nil {
			f = nil
		}
		serverDone <- f
	})
	client := newTransportTestLink(t)
	c, _ := openTestStream(t, client.Link, addr)
	select {
	case <-started:
	case <-time.After(eventTimeout):
		t.Fatal("server handler did not start")
	}

	err := c.stream.Send(&linkpb.Frame{Kind: 200, Payload: make([]byte, 4<<20+1)})
	if err == nil {
		t.Fatal("sending a frame above the message limit succeeded")
	}
	if code := status.Code(err); code != codes.ResourceExhausted {
		t.Fatalf("oversized send error code = %v (%v), want ResourceExhausted", code, err)
	}

	c.closeAsync(FailConnectionLost)
	select {
	case f := <-serverDone:
		if f != nil {
			t.Fatalf("server received an oversized frame of %d payload bytes", len(f.GetPayload()))
		}
	case <-time.After(eventTimeout):
		t.Fatal("server handler did not finish")
	}
}

// TestAbortDoesNotBlock checks that abort returns while the gRPC client
// connection close is still in progress.
func TestAbortDoesNotBlock(t *testing.T) {
	server := newTransportTestLink(t)
	started := make(chan struct{}, 1)
	recvErr := make(chan error, 1)
	addr := startTransportServer(t, server.Link, func(c *conn, _ *trackedConn) {
		started <- struct{}{}
		_, err := c.recv(context.Background())
		recvErr <- err
	})
	client := newTransportTestLink(t)

	closeStarted := make(chan struct{})
	release := make(chan struct{})
	client.closeClientConn = func(*grpc.ClientConn) error {
		close(closeStarted)
		select {
		case <-release:
		case <-time.After(eventTimeout):
			t.Error("abort waited for the client connection close")
		}
		return nil
	}

	c, _ := openTestStream(t, client.Link, addr)

	select {
	case <-started:
	case <-time.After(eventTimeout):
		t.Fatal("server did not accept the stream")
	}

	c.abort()

	select {
	case <-closeStarted:
	case <-time.After(eventTimeout):
		t.Fatal("abort did not close the client connection")
	}
	close(release)

	select {
	case err := <-recvErr:
		if err == nil {
			t.Fatal("peer received no error after the abort")
		}
	case <-time.After(eventTimeout):
		t.Fatal("peer did not notice the abort")
	}
}

// TestConnectDoesNotStartAfterClose checks that a stream arriving during Close
// is refused without calling onStream.
func TestConnectDoesNotStartAfterClose(t *testing.T) {
	server := newTransportTestLink(t)
	entered := make(chan struct{})
	release := make(chan struct{})
	server.onConnect = func() {
		close(entered)
		<-release
	}
	called := make(chan struct{}, 1)
	addr := startTransportServer(t, server.Link, func(*conn, *trackedConn) {
		called <- struct{}{}
	})

	client := newTransportTestLink(t)
	tc, id := dialTestConnection(t, client.Link, addr)
	cc, err := client.newGRPCClientConn(tc, id, addr)
	if err != nil {
		t.Fatalf("newGRPCClientConn: %v", err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	stream, err := linkpb.NewLinkClient(cc).Connect(ctx)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}

	select {
	case <-entered:
	case <-time.After(eventTimeout):
		t.Fatal("Connect handler did not start")
	}

	closed := make(chan struct{})
	go func() {
		server.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(eventTimeout):
		t.Fatal("Close blocked")
	}
	close(release)

	// The status is sent only after the handler decided, so checking called
	// here is race free.
	if _, err := stream.Recv(); status.Code(err) != codes.Unavailable {
		t.Fatalf("client stream error = %v, want Unavailable", err)
	}
	select {
	case <-called:
		t.Fatal("onStream ran for a stream that arrived after Close")
	default:
	}
}

// TestServerOversizedFrameRejected checks that the server's send of a frame
// above the message limit fails locally with ResourceExhausted.
func TestServerOversizedFrameRejected(t *testing.T) {
	server := newTransportTestLink(t)
	sendErr := make(chan error, 1)
	addr := startTransportServer(t, server.Link, func(c *conn, _ *trackedConn) {
		ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
		defer cancel()
		sendErr <- c.sendDirect(ctx, &linkpb.Frame{Kind: 200, Payload: make([]byte, 4<<20+1)})
	})
	client := newTransportTestLink(t)
	openTestStream(t, client.Link, addr)

	select {
	case err := <-sendErr:
		if err == nil {
			t.Fatal("server sent a frame above the 4 MiB message limit")
		}
		if code := status.Code(err); code != codes.ResourceExhausted {
			t.Fatalf("oversized server send error code = %v (%v), want ResourceExhausted", code, err)
		}
	case <-time.After(eventTimeout):
		t.Fatal("server send did not return")
	}
}

type recordingSendStream struct {
	sent atomic.Bool
}

func (s *recordingSendStream) Send(*linkpb.Frame) error {
	s.sent.Store(true)
	return nil
}

func (s *recordingSendStream) Recv() (*linkpb.Frame, error) { return nil, io.EOF }

func frameOfEncodedSize(t *testing.T, size int) *linkpb.Frame {
	t.Helper()
	payload := size
	for i := 0; i < 8; i++ {
		f := &linkpb.Frame{Kind: 200, Payload: make([]byte, payload)}
		n := proto.Size(f)
		if n == size {
			return f
		}
		payload -= n - size
	}
	t.Fatalf("could not build a frame of exactly %d bytes", size)
	return nil
}

// TestFrameSizeLimit checks that an encoded frame exactly at the limit reaches
// the transport and one byte more is refused.
func TestFrameSizeLimit(t *testing.T) {
	atLimit := frameOfEncodedSize(t, MaxMessageSize)
	stream := new(recordingSendStream)
	c := newConn(stream, nil, peerIdentity{}, 8)
	if err := c.sendDirect(context.Background(), atLimit); err != nil {
		t.Fatalf("sendDirect at the limit: %v", err)
	}
	if !stream.sent.Load() {
		t.Fatal("a frame at the limit did not reach the transport")
	}

	overLimit := frameOfEncodedSize(t, MaxMessageSize+1)
	stream = new(recordingSendStream)
	c = newConn(stream, nil, peerIdentity{}, 8)
	err := c.sendDirect(context.Background(), overLimit)
	if code := status.Code(err); code != codes.ResourceExhausted {
		t.Fatalf("oversized send error code = %v (%v), want ResourceExhausted", code, err)
	}
	if stream.sent.Load() {
		t.Fatal("an oversized frame reached the transport")
	}
}

// TestOversizedFrameRejectedWithoutTransport checks that the limit is enforced
// before the transport even when the connection is closing.
func TestOversizedFrameRejectedWithoutTransport(t *testing.T) {
	stream := new(recordingSendStream)
	c := newConn(stream, nil, peerIdentity{}, 8)
	c.closeAsync(FailConnectionLost)

	err := c.sendDirect(context.Background(), &linkpb.Frame{Kind: 200, Payload: make([]byte, MaxMessageSize+1)})
	if code := status.Code(err); code != codes.ResourceExhausted {
		t.Fatalf("oversized send error code = %v (%v), want ResourceExhausted", code, err)
	}
	if stream.sent.Load() {
		t.Fatal("the oversized frame reached the transport")
	}
}

type untrackedServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *untrackedServerStream) Context() context.Context     { return s.ctx }
func (s *untrackedServerStream) Send(*linkpb.Frame) error     { return nil }
func (s *untrackedServerStream) Recv() (*linkpb.Frame, error) { return nil, io.EOF }

// TestConnectRejectsUntrackedStream checks that a stream whose transport is not
// tracked is refused with Internal instead of served.
func TestConnectRejectsUntrackedStream(t *testing.T) {
	l := newTransportTestLink(t)
	called := make(chan struct{}, 1)
	srv := &linkServer{link: l.Link, onStream: func(c *conn, _ *trackedConn) {
		called <- struct{}{}
		c.closeAsync(FailConnectionLost)
	}}
	ctx := peer.NewContext(context.Background(), &peer.Peer{
		AuthInfo: serverAuthInfo{id: peerIdentity{fp: Fingerprint{9}}},
	})

	err := srv.Connect(&untrackedServerStream{ctx: ctx})
	if code := status.Code(err); code != codes.Internal {
		t.Fatalf("Connect error code = %v (%v), want Internal", code, err)
	}
	select {
	case <-called:
		t.Fatal("onStream ran for a stream without a tracked connection")
	default:
	}
}

// rawHTTP2Client is a hand-written HTTP/2 client that sends PING frames without
// opening a stream.
type rawHTTP2Client struct {
	conn   *tls.Conn
	framer *http2.Framer
}

// dialRawHTTP2 performs the TLS handshake and the HTTP/2 preface with an
// identity, acknowledges the server's SETTINGS and opens no stream; ALPN is
// restricted to h2.
func dialRawHTTP2(t *testing.T, addr string) *rawHTTP2Client {
	t.Helper()
	cfg := linktest.NewIdentity(t).TLSConfig()
	cfg.NextProtos = []string{"h2"}

	raw, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial keepalive server: %v", err)
	}
	tc := tls.Client(raw, cfg)
	t.Cleanup(func() { _ = tc.Close() })

	if err := tc.SetDeadline(time.Now().Add(eventTimeout)); err != nil {
		t.Fatalf("set connection deadline: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	if err := tc.HandshakeContext(ctx); err != nil {
		t.Fatalf("TLS handshake: %v", err)
	}

	c := &rawHTTP2Client{conn: tc, framer: http2.NewFramer(tc, tc)}
	if _, err := io.WriteString(tc, http2.ClientPreface); err != nil {
		t.Fatalf("write client preface: %v", err)
	}
	if err := c.framer.WriteSettings(); err != nil {
		t.Fatalf("write client SETTINGS: %v", err)
	}
	c.awaitServerSettings(t)
	return c
}

func (c *rawHTTP2Client) awaitServerSettings(t *testing.T) {
	t.Helper()
	for {
		f, err := c.framer.ReadFrame()
		if err != nil {
			t.Fatalf("read server SETTINGS: %v", err)
		}
		sf, ok := f.(*http2.SettingsFrame)
		if !ok || sf.IsAck() {
			continue
		}
		if err := c.framer.WriteSettingsAck(); err != nil {
			t.Fatalf("ack server SETTINGS: %v", err)
		}
		return
	}
}

func (c *rawHTTP2Client) awaitPingAck(t *testing.T, data [8]byte) {
	t.Helper()
	for {
		f, err := c.framer.ReadFrame()
		if err != nil {
			t.Fatalf("read frame while waiting for PING ACK: %v", err)
		}
		switch f := f.(type) {
		case *http2.PingFrame:
			if f.IsAck() && f.Data == data {
				return
			}
		case *http2.GoAwayFrame:
			t.Fatalf("server sent GOAWAY before acknowledging a probe: code %v debug %q", f.ErrCode, f.DebugData())
		}
	}
}

// TestEnforcementAllowsProbesWithoutStream checks that the configured
// enforcement policy accepts probes without an active stream.
func TestEnforcementAllowsProbesWithoutStream(t *testing.T) {
	server := newTransportTestLink(t)
	SetTestKnobs(server.Link, TestKnobs{EnforcementMinTime: time.Microsecond})
	addr := startTransportServer(t, server.Link, func(*conn, *trackedConn) {
		t.Error("a keepalive probe opened a stream")
	})
	client := dialRawHTTP2(t, addr)

	for i := uint64(0); i < 10; i++ {
		var data [8]byte
		binary.BigEndian.PutUint64(data[:], i)
		if err := client.conn.SetDeadline(time.Now().Add(eventTimeout)); err != nil {
			t.Fatalf("set connection deadline: %v", err)
		}
		if err := client.framer.WritePing(false, data); err != nil {
			t.Fatalf("write PING %d: %v", i, err)
		}
		client.awaitPingAck(t, data)
	}
}

// TestEnforcementStillRejectsFlood checks that a probe flood still ends in
// GOAWAY with ENHANCE_YOUR_CALM and too_many_pings.
func TestEnforcementStillRejectsFlood(t *testing.T) {
	server := newTransportTestLink(t)
	SetTestKnobs(server.Link, TestKnobs{EnforcementMinTime: time.Hour})
	addr := startTransportServer(t, server.Link, func(*conn, *trackedConn) {
		t.Error("a keepalive flood opened a stream")
	})
	client := dialRawHTTP2(t, addr)

	if err := client.conn.SetDeadline(time.Now().Add(eventTimeout)); err != nil {
		t.Fatalf("set connection deadline: %v", err)
	}

	var data [8]byte
	for i := uint64(0); i < 20; i++ {
		binary.BigEndian.PutUint64(data[:], i)
		if err := client.framer.WritePing(false, data); err != nil {
			break
		}
	}

	for {
		f, err := client.framer.ReadFrame()
		if err != nil {
			t.Fatalf("read frames after a PING flood without seeing GOAWAY: %v", err)
		}
		ga, ok := f.(*http2.GoAwayFrame)
		if !ok {
			continue
		}
		if ga.ErrCode != http2.ErrCodeEnhanceYourCalm {
			t.Fatalf("GOAWAY code = %v, want %v", ga.ErrCode, http2.ErrCodeEnhanceYourCalm)
		}
		if got := string(ga.DebugData()); got != "too_many_pings" {
			t.Fatalf("GOAWAY debug data = %q, want %q", got, "too_many_pings")
		}
		return
	}
}

// TestProductionPolicyToleratesFifteenSecondProbes checks that the enforcement
// minimum tolerates peer probe intervals of ten and fifteen seconds.
func TestProductionPolicyToleratesFifteenSecondProbes(t *testing.T) {
	l := newTransportTestLink(t).Link

	if got := l.enforcementMinTime; got > 10*time.Second {
		t.Fatalf("enforcement MinTime = %v, want <= 10s (gRPC's minimum client probe interval)", got)
	}
	if got := l.enforcementMinTime; got >= 15*time.Second {
		t.Fatalf("enforcement MinTime = %v, want < 15s (default link.keepalive_interval)", got)
	}

	opts := l.serverOptions()
	if len(opts) == 0 {
		t.Fatal("serverOptions returned no options")
	}
	srv := grpc.NewServer(opts...)
	srv.Stop()
}

// TestClientKeepaliveFromSettings checks that a dialed link probes at the
// configured interval and timeout, and that it does so without an active
// stream.
func TestClientKeepaliveFromSettings(t *testing.T) {
	tl := newTransportTestLink(t)
	tl.settings.SetKeepalive(20*time.Second, 7*time.Second)

	got := tl.clientKeepalive()
	want := keepalive.ClientParameters{
		Time:                20 * time.Second,
		Timeout:             7 * time.Second,
		PermitWithoutStream: true,
	}
	if got != want {
		t.Fatalf("clientKeepalive() = %+v, want %+v", got, want)
	}
}
