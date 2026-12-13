package relay

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/pkg/relay/relayws"
)

type dataResult struct {
	conn *relayws.Conn
	resp *http.Response
	err  error
}

// openDataConn opens one data connection with a token.
func openDataConn(ctx context.Context, ts *httptest.Server, token string) dataResult {
	raw, err := net.Dial("tcp", ts.Listener.Addr().String())
	if err != nil {
		return dataResult{err: err}
	}
	req := relayws.ClientRequest{
		URL:         &url.URL{Scheme: "http", Host: ts.Listener.Addr().String(), Path: relayproto.PathConnect},
		Subprotocol: relayproto.Subprotocol,
		Header:      http.Header{},
	}
	req.Header.Set("Authorization", "Bearer "+token)
	conn, resp, err := relayws.Client(ctx, raw, req)
	if err != nil {
		_ = raw.Close()
		return dataResult{resp: resp, err: err}
	}
	return dataResult{conn: conn}
}

// acceptedDial completes a link dial and returns both tokens.
func acceptedDial(t *testing.T, srv *Server, ts *httptest.Server, seed byte) (string, string, string, func()) {
	t.Helper()
	return acceptedDialWithPurpose(t, srv, ts, seed, relayproto.PurposeLink)
}

// acceptedDialWithPurpose completes a dial of the given connection type and
// returns both tokens.
func acceptedDialWithPurpose(t *testing.T, srv *Server, ts *httptest.Server, seed byte, purpose relayproto.Purpose) (string, string, string, func()) {
	t.Helper()
	cfg := srv.config()
	target := newRegFixture(t, cfg.Address, seed)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	readSSEEvent(t, reader, relayproto.EventRegistered)
	dialCh := startDialWithPurpose(context.Background(), ts, routingKey, target.rid, purpose)
	dialData := readSSEEvent(t, reader, relayproto.EventDial)
	event, err := relayproto.DecodeEvent(relayproto.EventDial, dialData)
	if err != nil {
		t.Fatalf("decode dial: %v", err)
	}
	notification := event.(relayproto.Dial)
	rec := doRequest(srv.Handler(), http.MethodPost, relayproto.PathDials+"/"+notification.DialID+"/accept", bobKey, "", nil)
	if rec.Code != 200 {
		t.Fatalf("accept status = %d: %s", rec.Code, rec.Body.String())
	}
	accept, err := relayproto.DecodeAcceptResponse(rec.Body.Bytes())
	if err != nil {
		t.Fatalf("decode accept: %v", err)
	}
	call := <-dialCh
	if call.status != 200 {
		t.Fatalf("dial status = %d: %s", call.status, call.body)
	}
	dialResp, err := relayproto.DecodeDialResponse(call.body)
	if err != nil {
		t.Fatalf("decode dial answer: %v", err)
	}
	return dialResp.Token, accept.Token, notification.DialID, func() { _ = resp.Body.Close() }
}

func TestSpliceExchangeAndClose(t *testing.T) {
	srv, ts, _, _, sink := newDialServer(t)
	defer ts.Close()
	dialerToken, targetToken, _, cleanup := acceptedDial(t, srv, ts, 30)
	defer cleanup()

	results := make(chan dataResult, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() { results <- openDataConn(ctx, ts, dialerToken) }()
	go func() { results <- openDataConn(ctx, ts, targetToken) }()
	first, second := <-results, <-results
	if first.err != nil {
		t.Fatalf("first data connection: %v", first.err)
	}
	if second.err != nil {
		t.Fatalf("second data connection: %v", second.err)
	}
	defer func() { _ = first.conn.Close() }()
	defer func() { _ = second.conn.Close() }()

	// Identify which conn is which by writing from each and reading on the other.
	_ = first.conn.WriteBinary([]byte("from-first"))
	_ = second.conn.WriteBinary([]byte("from-second"))
	got := map[string][]byte{
		string(readBinaryFrame(t, first.conn)):  nil,
		string(readBinaryFrame(t, second.conn)): nil,
	}
	if _, ok := got["from-second"]; !ok {
		t.Fatalf("the first connection read %v", got)
	}
	if _, ok := got["from-first"]; !ok {
		t.Fatalf("the second connection read %v", got)
	}

	// A side that sends a close gives the other side 4000.
	if err := first.conn.WriteClose(1000, ""); err != nil {
		t.Fatalf("write close: %v", err)
	}
	_ = second.conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	frame := readFrameUntilClose(t, second.conn)
	if frame != relayproto.ClosePeerClosed {
		t.Fatalf("the surviving side got close code %d, want %d", frame, relayproto.ClosePeerClosed)
	}

	waitFor(t, func() bool {
		for _, event := range sink.recorded() {
			if _, ok := event.(RelayedConnectionClosed); ok {
				return true
			}
		}
		return false
	})
}

// readBinaryFrame reads frames until a binary message and returns its payload.
func readBinaryFrame(t *testing.T, conn *relayws.Conn) []byte {
	t.Helper()
	buf := make([]byte, relayws.MaxMessage)
	for {
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		frame, err := conn.NextFrame(buf)
		if err != nil {
			t.Fatalf("read frame: %v", err)
		}
		switch frame.Kind {
		case relayws.FrameBinary:
			return append([]byte(nil), buf[:frame.N]...)
		case relayws.FramePing:
			_ = conn.WritePong(buf[:frame.N])
		}
	}
}

// readFrameUntilClose reads frames until a close frame and returns its code.
func readFrameUntilClose(t *testing.T, conn *relayws.Conn) relayproto.CloseCode {
	t.Helper()
	buf := make([]byte, relayws.MaxMessage)
	for {
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		frame, err := conn.NextFrame(buf)
		if err != nil {
			t.Fatalf("read frame: %v", err)
		}
		switch frame.Kind {
		case relayws.FrameClose:
			return relayproto.CloseCode(frame.Code)
		case relayws.FramePing:
			_ = conn.WritePong(buf[:frame.N])
		}
	}
}

// waitFor waits up to two seconds for cond.
func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("the condition did not hold within two seconds")
}

func TestConnectTokenUsed(t *testing.T) {
	srv, ts, _, clock, _ := newDialServer(t)
	defer ts.Close()
	dialerToken, _, dialID, cleanup := acceptedDial(t, srv, ts, 31)
	defer cleanup()
	_ = dialID

	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()
	firstCh := make(chan dataResult, 1)
	go func() { firstCh <- openDataConn(ctx1, ts, dialerToken) }()
	time.Sleep(20 * time.Millisecond)

	ctx2, cancel2 := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel2()
	second := openDataConn(ctx2, ts, dialerToken)
	if second.err == nil {
		t.Fatal("the second use of a token was accepted")
	}
	if second.resp == nil || second.resp.StatusCode != 401 {
		t.Fatalf("second use status = %v", second.resp)
	}
	body, _ := io.ReadAll(second.resp.Body)
	decoded, err := relayproto.DecodeErrorBody(body)
	if err != nil || decoded.Error.Code != relayproto.CodeTokenUsed {
		t.Fatalf("second use code = %v (%v)", decoded.Error.Code, err)
	}

	// Let the first connection's pairing timeout so its handler returns.
	cancel1()
	for i := 0; i < 40; i++ {
		clock.Advance(500 * time.Millisecond)
		select {
		case <-firstCh:
			return
		default:
		}
		time.Sleep(time.Millisecond)
	}
}

func TestPairTimeout(t *testing.T) {
	srv, ts, _, clock, _ := newDialServer(t)
	defer ts.Close()
	dialerToken, _, _, cleanup := acceptedDial(t, srv, ts, 32)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	ch := make(chan dataResult, 1)
	go func() { ch <- openDataConn(ctx, ts, dialerToken) }()

	var result dataResult
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		clock.Advance(500 * time.Millisecond)
		select {
		case result = <-ch:
			goto done
		default:
		}
		time.Sleep(time.Millisecond)
	}
done:
	if result.err == nil {
		t.Fatal("a lone data connection completed the handshake")
	}
	if result.resp == nil || result.resp.StatusCode != 503 {
		t.Fatalf("status = %v", result.resp)
	}
	body, _ := io.ReadAll(result.resp.Body)
	decoded, err := relayproto.DecodeErrorBody(body)
	if err != nil || decoded.Error.Code != relayproto.CodePairTimeout {
		t.Fatalf("code = %v (%v)", decoded.Error.Code, err)
	}
}

func TestConnectNotUpgrade(t *testing.T) {
	srv, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	dialerToken, _, dialID, cleanup := acceptedDial(t, srv, ts, 33)
	defer cleanup()

	req, _ := http.NewRequest(http.MethodGet, ts.URL+relayproto.PathConnect, nil)
	req.Header.Set("Authorization", "Bearer "+dialerToken)
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != 400 {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	body, _ := io.ReadAll(resp.Body)
	decoded, err := relayproto.DecodeErrorBody(body)
	if err != nil || decoded.Error.Code != relayproto.CodeBadRequest {
		t.Fatalf("code = %v (%v)", decoded.Error.Code, err)
	}

	srv.ledger.mu.Lock()
	d := srv.dials[dialID]
	taken := d != nil && d.dialerConn != nil
	srv.ledger.mu.Unlock()
	if taken {
		t.Fatal("a non-upgrade request took the token's slot")
	}
}

// TestSplicedConnectionBandwidthByPurpose checks that the forwarder of a splice
// charges a direction at the rate of the connection type the dialer sent.
func TestSplicedConnectionBandwidthByPurpose(t *testing.T) {
	tests := []struct {
		name         string
		purpose      relayproto.Purpose
		freeMessages int
		wait         time.Duration
	}{
		{"link at 1 KiB/s", relayproto.PurposeLink, 1, time.Second},
		{"file at 2 KiB/s", relayproto.PurposeFile, 2, 500 * time.Millisecond},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			srv, ts, _, clock, _ := newDialServer(t)
			defer ts.Close()
			limits := newUserLimits()
			for _, user := range []string{"alice", "bob"} {
				limits.set(user, Limits{Bandwidth: 1 << 30, LinkConnectionBandwidth: 1024, FileConnectionBandwidth: 2048})
			}
			srv.ledger.setLimits(limits)

			dialerToken, targetToken, _, cleanup := acceptedDialWithPurpose(t, srv, ts, 34, test.purpose)
			defer cleanup()

			results := make(chan dataResult, 2)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			go func() { results <- openDataConn(ctx, ts, dialerToken) }()
			go func() { results <- openDataConn(ctx, ts, targetToken) }()
			first, second := <-results, <-results
			if first.err != nil || second.err != nil {
				t.Fatalf("data connections: %v, %v", first.err, second.err)
			}
			defer func() { _ = first.conn.Close() }()
			defer func() { _ = second.conn.Close() }()

			payload := make([]byte, 1024)
			for i := 0; i < test.freeMessages; i++ {
				if err := first.conn.WriteBinary(payload); err != nil {
					t.Fatalf("write message %d: %v", i, err)
				}
				if got := readBinaryFrame(t, second.conn); len(got) != len(payload) {
					t.Fatalf("message %d = %d bytes, want %d", i, len(got), len(payload))
				}
			}
			if err := first.conn.WriteBinary(payload); err != nil {
				t.Fatalf("write waiting message: %v", err)
			}
			clock.WaitArmedFor(t, test.wait)
			clock.Advance(test.wait)
			if got := readBinaryFrame(t, second.conn); len(got) != len(payload) {
				t.Fatalf("waiting message = %d bytes, want %d", len(got), len(payload))
			}
		})
	}
}
