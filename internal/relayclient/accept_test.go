package relayclient

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/testkit/relaytest"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// acceptRoute and declineRoute are the route templates the fake relay scripts
// by.
const (
	acceptRoute  = "/v2/dials/{dial_id}/accept"
	declineRoute = "/v2/dials/{dial_id}/decline"
)

// lockedBuffer is a log sink safe to read while the client writes.
type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// newAcceptClient builds a Client with a real OnAccepted and an optional log
// handler.
func newAcceptClient(t *testing.T, r *relaytest.Relay, entry config.RelayEntry, identity *relaytest.Identity, onAccepted func(net.Conn), handler slog.Handler) *Client {
	t.Helper()
	if onAccepted == nil {
		onAccepted = func(net.Conn) {}
	}
	if handler == nil {
		handler = slog.NewTextHandler(io.Discard, nil)
	}
	settings := &fakeSettings{
		relays: []config.RelayEntry{entry},
		min:    40 * time.Millisecond,
		max:    80 * time.Millisecond,
		grace:  200 * time.Millisecond,
		dial:   2 * time.Second,
	}
	c, err := New(Options{
		Identity:   identity,
		Settings:   settings,
		OnAccepted: onAccepted,
		RootCAs:    r.RootCAs(),
		Logger:     slog.New(handler),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(c.Close)
	return c
}

// usableDialEvent returns a dial event whose single endpoint is usable.
func usableDialEvent(t *testing.T, relayAddr, id, tag string) relayproto.Dial {
	t.Helper()
	return relayproto.Dial{
		DialID: id, DialerTag: tag, ExpiresInMS: 5000,
		Endpoints: []relayproto.Endpoint{{Protocol: relayproto.ProtocolWebSocket, URL: "wss://" + relayAddr + relayproto.PathConnect}},
	}
}

// countSuffix counts received requests with the method whose path ends in suffix.
func countSuffix(r *relaytest.Relay, method, suffix string) int {
	n := 0
	for _, req := range r.Requests() {
		if req.Method == method && strings.HasSuffix(req.Path, suffix) {
			n++
		}
	}
	return n
}

// startTarget starts a client for a registering target entry and waits for it.
func startTarget(t *testing.T, c *Client) {
	t.Helper()
	c.Start()
	waitFor(t, 6*time.Second, "target registered", func() bool { return stateOf(c) == Registered })
}

// TestAcceptHandsOffConnection checks that an accepted dial delivers a data
// connection to OnAccepted, carries bytes both ways, and tags its remote
// address.
func TestAcceptHandsOffConnection(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	targetIdentity := relaytest.NewIdentity(t)
	accepted := make(chan net.Conn, 4)
	target := newAcceptClient(t, r, config.RelayEntry{Name: "target", Address: r.Addr(), APIKey: validKey("b"), Register: true}, targetIdentity,
		func(c net.Conn) { accepted <- c }, nil)
	startTarget(t, target)

	id, err := relayaddr.ID(r.Addr(), targetIdentity.Fingerprint())
	if err != nil {
		t.Fatalf("derive the rendezvous id: %v", err)
	}
	dialer := newTestClient(t, r, config.RelayEntry{Name: "dialer", Address: r.Addr(), APIKey: validKey("c"), Register: false}, relaytest.NewIdentity(t), nil)
	dialer.Start()
	waitFor(t, 5*time.Second, "dialer facts", func() bool {
		st := dialer.States()
		return len(st) == 1 && st[0].Facts != nil
	})

	conn, derr := dialer.Dial(context.Background(), r.Addr(), id)
	if derr != nil {
		t.Fatalf("Dial: %v", derr)
	}
	defer func() { _ = conn.Close() }()
	var targetConn net.Conn
	select {
	case targetConn = <-accepted:
	case <-time.After(5 * time.Second):
		t.Fatal("OnAccepted was not called")
	}
	defer func() { _ = targetConn.Close() }()

	if got := conn.RemoteAddr().String(); got != "relay://"+r.Addr() {
		t.Errorf("dialer remote = %q, want relay://%s", got, r.Addr())
	}
	if got, want := targetConn.RemoteAddr().String(), "relay://"+r.Addr()+"#"+relaytestDialerTag("default", "default"); got != want {
		t.Errorf("target remote = %q, want %q", got, want)
	}

	msg := []byte("hello over the relay")
	if _, err := conn.Write(msg); err != nil {
		t.Fatalf("dialer write: %v", err)
	}
	_ = targetConn.SetReadDeadline(time.Now().Add(3 * time.Second))
	got := make([]byte, len(msg))
	if _, err := io.ReadFull(targetConn, got); err != nil {
		t.Fatalf("target read: %v", err)
	}
	if string(got) != string(msg) {
		t.Errorf("target read %q, want %q", got, msg)
	}

	back := []byte("back")
	if _, err := targetConn.Write(back); err != nil {
		t.Fatalf("target write: %v", err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	gotBack := make([]byte, len(back))
	if _, err := io.ReadFull(conn, gotBack); err != nil {
		t.Fatalf("dialer read: %v", err)
	}
	if string(gotBack) != string(back) {
		t.Errorf("dialer read %q, want %q", gotBack, back)
	}
}

// TestAcceptBudgetDeclinesBusy checks each budget half on its own: the next
// dial is declined busy with that reason, without reserving an accept.
func TestAcceptBudgetDeclinesBusy(t *testing.T) {
	cases := []struct {
		name     string
		accepts  int
		tagCount int
	}{
		{"per dialer tag", acceptsPerTag, acceptsPerTag},
		{"per record", acceptsPerRecord, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := relaytest.New(t, relaytest.Options{})
			target := newAcceptClient(t, r, config.RelayEntry{Name: "target", Address: r.Addr(), APIKey: validKey("b"), Register: true}, relaytest.NewIdentity(t), nil, nil)
			startTarget(t, target)
			rec := target.find(r.Addr())
			if rec == nil {
				t.Fatal("no record for the target")
			}
			rec.mu.Lock()
			rec.accepts = tc.accepts
			if tc.tagCount > 0 {
				rec.acceptsByTag["tag"] = tc.tagCount
			}
			rec.mu.Unlock()

			rec.onDial(usableDialEvent(t, r.Addr(), "dl", "tag"))
			waitFor(t, 3*time.Second, "a busy decline", func() bool { return len(declineReasons(r)) > 0 })
			if reasons := declineReasons(r); len(reasons) != 1 || reasons[0] != relayproto.DeclineBusy {
				t.Fatalf("decline reasons = %v, want [busy]", reasons)
			}
			if got := countSuffix(r, "POST", "/accept"); got != 0 {
				t.Errorf("accept requests = %d, want 0", got)
			}
			rec.mu.Lock()
			pending := len(rec.pendingAccepts)
			accepts := rec.accepts
			rec.mu.Unlock()
			if pending != 0 {
				t.Errorf("pendingAccepts = %d, want 0 on a busy decline", pending)
			}
			if accepts != tc.accepts {
				t.Errorf("accepts = %d, want the unchanged %d", accepts, tc.accepts)
			}
		})
	}
}

// TestAcceptNoUsableEndpointDeclines checks that a dial with no usable endpoint
// is declined unsupported_protocol with a Warn line and no accept.
func TestAcceptNoUsableEndpointDeclines(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	logs := &lockedBuffer{}
	target := newAcceptClient(t, r, config.RelayEntry{Name: "target", Address: r.Addr(), APIKey: validKey("b"), Register: true}, relaytest.NewIdentity(t), nil,
		slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	startTarget(t, target)
	rec := target.find(r.Addr())
	if rec == nil {
		t.Fatal("no record for the target")
	}
	before := countSuffix(r, "POST", "/decline")
	rec.onDial(relayproto.Dial{
		DialID: "dl", DialerTag: "tag", ExpiresInMS: 5000,
		Endpoints: []relayproto.Endpoint{{Protocol: "unknown", URL: "wss://" + r.Addr() + relayproto.PathConnect}},
	})
	waitFor(t, 3*time.Second, "an unsupported-protocol decline", func() bool { return countSuffix(r, "POST", "/decline") > before })
	if got := countSuffix(r, "POST", "/accept"); got != 0 {
		t.Errorf("accept requests = %d, want 0", got)
	}
	if !strings.Contains(logs.String(), "no supported data-plane protocol") {
		t.Errorf("log = %q, want the unsupported-protocol cause", logs.String())
	}
}

// TestAcceptKeyRefusalHalts checks that a key refusal on an accept halts the
// record.
func TestAcceptKeyRefusalHalts(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	target := newAcceptClient(t, r, config.RelayEntry{Name: "target", Address: r.Addr(), APIKey: validKey("b"), Register: true}, relaytest.NewIdentity(t), nil, nil)
	startTarget(t, target)
	rec := target.find(r.Addr())
	if rec == nil {
		t.Fatal("no record for the target")
	}
	r.RefuseNext(acceptRoute, relayproto.ErrorBody{Error: relayproto.ErrorObject{Code: relayproto.CodeKeyRevoked}})
	rec.onDial(usableDialEvent(t, r.Addr(), "dl", "tag"))
	waitFor(t, 3*time.Second, "the record to halt", func() bool { return stateOf(target) == RegistrationFailed })
	if detail := target.States()[0].Detail; !strings.Contains(detail, "the key was revoked") {
		t.Errorf("detail = %q, want the revocation cause", detail)
	}
}

// TestCancelAccept checks that a dial_cancelled cancels an accept that has not
// yet opened its data connection.
func TestCancelAccept(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	target := newAcceptClient(t, r, config.RelayEntry{Name: "target", Address: r.Addr(), APIKey: validKey("b"), Register: false}, relaytest.NewIdentity(t), nil, nil)
	rec := target.find(r.Addr())
	if rec == nil {
		t.Fatal("no record for the target")
	}
	cancelled := make(chan struct{})
	var once sync.Once
	rec.mu.Lock()
	rec.pendingAccepts["dl"] = &pendingAccept{cancel: func() { once.Do(func() { close(cancelled) }) }}
	rec.mu.Unlock()
	rec.cancelAccept("dl")
	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("cancelAccept did not cancel the pending accept")
	}
	// An unknown id changes nothing.
	rec.cancelAccept("other")
}
