package relayclient

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/testkit/relaytest"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/pkg/relay/relayws"
)

// acceptRoute and declineRoute are the route templates the fake relay scripts
// by.
const (
	acceptRoute  = "/v2/dials/{dial_id}/accept"
	declineRoute = "/v2/dials/{dial_id}/decline"
)

// relaytestDialerTag returns the dialer tag the fake relay shows a target for a
// dial from dialerUser to targetUser. relay.dialerTag derives it as the
// first 16 HMAC-SHA256 bytes over the two users under the tag key, base64url;
// relaytest supplies that key in its server. Both are unexported, so this
// reproduces the derivation.
func relaytestDialerTag(dialerUser, targetUser string) string {
	var key [32]byte
	copy(key[:], "relaytest-dialer-tag-key")
	h := hmac.New(sha256.New, key[:])
	h.Write([]byte("peers relay dialer tag"))
	h.Write([]byte{0})
	h.Write([]byte(dialerUser))
	h.Write([]byte{0})
	h.Write([]byte(targetUser))
	sum := h.Sum(nil)
	return base64.RawURLEncoding.EncodeToString(sum[:16])
}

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
func newAcceptClient(t *testing.T, r *relaytest.Relay, entry config.RelayEntry, identity *relaytest.Identity, onAccepted func(net.Conn, Purpose), handler slog.Handler) *Client {
	t.Helper()
	return newAcceptClientWithClock(t, r, entry, identity, onAccepted, handler, nil)
}

// newAcceptClientWithClock builds a Client with clk as its Clock.
func newAcceptClientWithClock(t *testing.T, r *relaytest.Relay, entry config.RelayEntry, identity *relaytest.Identity, onAccepted func(net.Conn, Purpose), handler slog.Handler, clk Clock) *Client {
	t.Helper()
	if onAccepted == nil {
		onAccepted = func(net.Conn, Purpose) {}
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
		Clock:      clk,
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
		DialID: id, DialerTag: tag, ExpiresInMS: 5000, Purpose: PurposeLink,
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
	type handoff struct {
		conn    net.Conn
		purpose Purpose
	}
	accepted := make(chan handoff, 4)
	target := newAcceptClient(t, r, config.RelayEntry{Name: "target", Address: r.Addr(), APIKey: validKey("b"), Register: true}, targetIdentity,
		func(c net.Conn, purpose Purpose) { accepted <- handoff{c, purpose} }, nil)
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

	conn, derr := dialer.Dial(context.Background(), r.Addr(), id, PurposeLink)
	if derr != nil {
		t.Fatalf("Dial: %v", derr)
	}
	defer func() { _ = conn.Close() }()
	var h handoff
	select {
	case h = <-accepted:
	case <-time.After(5 * time.Second):
		t.Fatal("OnAccepted was not called")
	}
	targetConn := h.conn
	if h.purpose != PurposeLink {
		t.Errorf("OnAccepted purpose = %q, want link", h.purpose)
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

// TestAcceptFileAdmissionAndCap checks that a file dial hands over its type, an
// accepted file connection takes no slot before AdmitFile, the admission after
// the cap fails FileConnectionsFull, and a file dial is declined busy once the
// admitted connections reach the cap shared across peers.
func TestAcceptFileAdmissionAndCap(t *testing.T) {
	tKey := validKey("t")
	dialerKeys := map[string]string{"da": validKey("a"), "db": validKey("b"), "dc": validKey("c"), "dd": validKey("d")}
	users := []relaytest.User{
		{Name: "target", Keys: []relaytest.Key{{ID: "tttttttt", Secret: tKey}}, Limits: relaytest.Limits{RelayedConnections: 4}},
		{Name: "da", Keys: []relaytest.Key{{ID: "aaaaaaaa", Secret: dialerKeys["da"]}}},
		{Name: "db", Keys: []relaytest.Key{{ID: "bbbbbbbb", Secret: dialerKeys["db"]}}},
		{Name: "dc", Keys: []relaytest.Key{{ID: "cccccccc", Secret: dialerKeys["dc"]}}},
		{Name: "dd", Keys: []relaytest.Key{{ID: "dddddddd", Secret: dialerKeys["dd"]}}},
	}
	r := relaytest.New(t, relaytest.Options{Users: users})
	targetIdentity := relaytest.NewIdentity(t)
	type handoff struct {
		conn    net.Conn
		purpose Purpose
	}
	accepted := make(chan handoff, 8)
	target := newAcceptClient(t, r, config.RelayEntry{Name: "target", Address: r.Addr(), APIKey: tKey, Register: true}, targetIdentity,
		func(c net.Conn, purpose Purpose) { accepted <- handoff{c, purpose} }, nil)
	startTarget(t, target)

	id, err := relayaddr.ID(r.Addr(), targetIdentity.Fingerprint())
	if err != nil {
		t.Fatalf("derive the rendezvous id: %v", err)
	}
	newDialer := func(name string) *Client {
		c := newTestClient(t, r, config.RelayEntry{Name: name, Address: r.Addr(), APIKey: dialerKeys[name], Register: false}, relaytest.NewIdentity(t), nil)
		c.Start()
		waitFor(t, 5*time.Second, name+" facts", func() bool {
			st := c.States()
			return len(st) == 1 && st[0].Facts != nil
		})
		return c
	}
	da, db, dc, dd := newDialer("da"), newDialer("db"), newDialer("dc"), newDialer("dd")

	handoffOf := func() handoff {
		t.Helper()
		select {
		case h := <-accepted:
			return h
		case <-time.After(8 * time.Second):
			t.Fatal("OnAccepted was not called")
			return handoff{}
		}
	}
	dialFile := func(c *Client) handoff {
		t.Helper()
		conn, derr := c.Dial(context.Background(), r.Addr(), id, PurposeFile)
		if derr != nil {
			t.Fatalf("file dial: %v", derr)
		}
		t.Cleanup(func() { _ = conn.Close() })
		h := handoffOf()
		if h.purpose != PurposeFile {
			t.Fatalf("OnAccepted purpose = %q, want file", h.purpose)
		}
		return h
	}

	// All three file dials are accepted while the target admits none, so the
	// target holds no slot when any of them is handed over.
	first := dialFile(da)
	second := dialFile(db)
	third := dialFile(dc)
	if err := target.AdmitFile(first.conn); err != nil {
		t.Fatalf("AdmitFile(first): %v", err)
	}
	if err := target.AdmitFile(second.conn); err != nil {
		t.Fatalf("AdmitFile(second): %v", err)
	}
	// The first two admissions filled the two slots; admitting the third meets
	// the cap and fails without taking it.
	var re *Error
	if aerr := target.AdmitFile(third.conn); !errors.As(aerr, &re) || re.Reason != FileConnectionsFull {
		t.Fatalf("AdmitFile(third) = %v, want FileConnectionsFull", aerr)
	}
	// The target now holds both slots: a file dial from another peer is
	// declined busy.
	if _, derr := dd.Dial(context.Background(), r.Addr(), id, PurposeFile); derr == nil {
		t.Fatal("a file dial succeeded at the target's cap")
	}
	waitFor(t, 5*time.Second, "busy decline", func() bool {
		for _, reason := range declineReasons(r) {
			if reason == relayproto.DeclineBusy {
				return true
			}
		}
		return false
	})
	// Closing an admitted connection frees its slot, so a dial from a further
	// peer is accepted and admitted.
	_ = first.conn.Close()
	fourth := dialFile(dd)
	if err := target.AdmitFile(fourth.conn); err != nil {
		t.Fatalf("AdmitFile(fourth): %v", err)
	}
	_ = second.conn.Close()
	_ = third.conn.Close()
	_ = fourth.conn.Close()
}

// TestDialEventWithoutPurposeIsProtocolError checks that a dial event without a
// defined connection type ends the registration stream and hands nothing to
// OnAccepted.
func TestDialEventWithoutPurposeIsProtocolError(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	targetIdentity := relaytest.NewIdentity(t)
	accepted := make(chan Purpose, 1)
	target := newAcceptClient(t, r, config.RelayEntry{Name: "target", Address: r.Addr(), APIKey: validKey("b"), Register: true}, targetIdentity,
		func(c net.Conn, purpose Purpose) { _ = c.Close(); accepted <- purpose }, nil)
	startTarget(t, target)

	before := countSuffix(r, "POST", "/v2/registrations")
	ok := r.InjectEvent(relayproto.EventDial, relayproto.Dial{
		DialID:      strings.Repeat("a", 22),
		DialerTag:   strings.Repeat("b", 22),
		ExpiresInMS: 5000,
		Endpoints:   []relayproto.Endpoint{{Protocol: relayproto.ProtocolWebSocket, URL: "wss://" + r.Addr() + relayproto.PathConnect}},
	})
	if !ok {
		t.Fatal("no registration stream to inject the dial event on")
	}
	select {
	case <-accepted:
		t.Fatal("a dial event without a purpose was handed to OnAccepted")
	case <-time.After(500 * time.Millisecond):
	}
	waitFor(t, 8*time.Second, "re-registration after the protocol error", func() bool {
		return countSuffix(r, "POST", "/v2/registrations") > before
	})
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

// declineReasons returns the reasons of the decline requests the relay received.
func declineReasons(r *relaytest.Relay) []relayproto.DeclineReason {
	var out []relayproto.DeclineReason
	for _, req := range r.Requests() {
		if req.Method != "POST" || !strings.HasSuffix(req.Path, "/decline") || len(req.Body) == 0 {
			continue
		}
		var body relayproto.DeclineRequest
		if json.Unmarshal(req.Body, &body) == nil {
			out = append(out, body.Reason)
		}
	}
	return out
}

// targetBudget returns a target record's accepts in flight and per-tag counts.
func targetBudget(t *testing.T, c *Client, addr string) (accepts int, tags []int) {
	t.Helper()
	rec := c.find(addr)
	if rec == nil {
		t.Fatal("no record for the target")
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	for _, n := range rec.acceptsByTag {
		tags = append(tags, n)
	}
	return rec.accepts, tags
}

// TestAcceptBudgetReleasedAfterHandoff checks that an accept in flight is
// counted until the handoff and released afterwards.
func TestAcceptBudgetReleasedAfterHandoff(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	targetIdentity := relaytest.NewIdentity(t)
	held := make(chan net.Conn, 1)
	target := newAcceptClient(t, r, config.RelayEntry{Name: "target", Address: r.Addr(), APIKey: validKey("b"), Register: true}, targetIdentity,
		func(c net.Conn, purpose Purpose) { held <- c }, nil)
	startTarget(t, target)
	id, err := relayaddr.ID(r.Addr(), targetIdentity.Fingerprint())
	if err != nil {
		t.Fatalf("derive the rendezvous id: %v", err)
	}
	release := r.HoldNextAcceptAnswer()
	t.Cleanup(release)
	dialer := dialerClient(t, r, "dialer")
	go func() { _, _ = dialer.Dial(context.Background(), r.Addr(), id, PurposeLink) }()
	waitFor(t, 6*time.Second, "an accept request in flight", func() bool { return countSuffix(r, "POST", "/accept") > 0 })
	if accepts, tags := targetBudget(t, target, r.Addr()); accepts != 1 || len(tags) != 1 || tags[0] != 1 {
		t.Fatalf("in flight accepts = %d, tags = %v, want 1 and [1]", accepts, tags)
	}
	release()
	select {
	case tc := <-held:
		if got, want := tc.RemoteAddr().String(), "relay://"+r.Addr()+"#"+relaytestDialerTag("default", "default"); got != want {
			t.Fatalf("accepted remote = %q, want %q", got, want)
		}
		_ = tc.Close()
	case <-time.After(6 * time.Second):
		t.Fatal("OnAccepted was not called after the released accept")
	}
	waitFor(t, 3*time.Second, "the budget released after the handoff", func() bool {
		accepts, tags := targetBudget(t, target, r.Addr())
		return accepts == 0 && len(tags) == 0
	})
}

// TestFiveDialOneTagDeclinesBusy checks that a fifth dial for one dialer tag,
// with four accepts held open, is declined busy. The dial events are crafted so
// the engine's pending-dial limits do not interfere; the accepts are the real
// accept path, reserving and holding an accept request each.
func TestFiveDialOneTagDeclinesBusy(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	target := newAcceptClient(t, r, config.RelayEntry{Name: "target", Address: r.Addr(), APIKey: validKey("b"), Register: true}, relaytest.NewIdentity(t), nil, nil)
	startTarget(t, target)
	rec := target.find(r.Addr())
	if rec == nil {
		t.Fatal("no record for the target")
	}
	var releases []func()
	for i := 0; i < 4; i++ {
		releases = append(releases, r.HoldNextAcceptAnswer())
	}
	for _, rl := range releases {
		t.Cleanup(rl)
	}
	for i := 0; i < 4; i++ {
		rec.onDial(usableDialEvent(t, r.Addr(), "held"+string(rune('a'+i)), "tag"))
	}
	waitFor(t, 6*time.Second, "four held accepts", func() bool { return countSuffix(r, "POST", "/accept") >= 4 })

	rec.onDial(usableDialEvent(t, r.Addr(), "fifth", "tag"))
	waitFor(t, 4*time.Second, "a busy decline for the fifth dial", func() bool { return len(declineReasons(r)) > 0 })
	if reasons := declineReasons(r); len(reasons) != 1 || reasons[0] != relayproto.DeclineBusy {
		t.Fatalf("decline reasons = %v, want [busy]", reasons)
	}
	if got := countSuffix(r, "POST", "/accept"); got != 4 {
		t.Fatalf("accept requests = %d, want the four held ones only", got)
	}
	for _, release := range releases {
		release()
	}
}

// TestDialCancelledThroughStreamCancelsHeldAccept checks that a dial_cancelled
// event on the registration stream ends a held accept: after the held answer is
// released the accept must not open a data connection or keep its budget, and
// the test fails if the dial_cancelled handling is removed.
func TestDialCancelledThroughStreamCancelsHeldAccept(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	targetIdentity := relaytest.NewIdentity(t)
	handed := make(chan struct{}, 1)
	target := newAcceptClient(t, r, config.RelayEntry{Name: "target", Address: r.Addr(), APIKey: validKey("b"), Register: true}, targetIdentity,
		func(c net.Conn, purpose Purpose) {
			_ = c.Close()
			select {
			case handed <- struct{}{}:
			default:
			}
		}, nil)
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
	release := r.HoldNextAcceptAnswer()
	t.Cleanup(release)
	go func() { _, _ = dialer.Dial(context.Background(), r.Addr(), id, PurposeLink) }()
	waitFor(t, 5*time.Second, "the held accept request", func() bool { return countSuffix(r, "POST", "/accept") > 0 })
	rec := target.find(r.Addr())
	if rec == nil {
		t.Fatal("no record for the target")
	}
	rec.mu.Lock()
	dialID := ""
	for k := range rec.pendingAccepts {
		dialID = k
	}
	rec.mu.Unlock()
	if dialID == "" {
		t.Fatal("no pending accept to cancel")
	}
	if !r.CancelDial(dialID) {
		t.Fatal("no open stream to inject dial_cancelled on")
	}
	// Wait for the client to process the event before releasing, so the accept's
	// context is cancelled when its data connection would be opened.
	waitFor(t, 3*time.Second, "the dial_cancelled event to cancel the held accept", func() bool {
		rec.mu.Lock()
		p := rec.pendingAccepts[dialID]
		rec.mu.Unlock()
		return p == nil || p.ctx.Err() != nil
	})
	// Release the answer: with the cancellation handled the accept ends without a
	// data connection. Without the dial_cancelled handling the accept proceeds with
	// the engine's real token and dials /v2/connect, which this test would see.
	release()
	waitFor(t, 4*time.Second, "the accept budget released", func() bool {
		rec.mu.Lock()
		defer rec.mu.Unlock()
		return rec.accepts == 0 && len(rec.pendingAccepts) == 0
	})
	// The target must not hand a connection to OnAccepted: with the cancellation
	// handled its accept ends without one. The dialer opens its own data
	// connection from the dial answer the engine still produced, so the check is
	// on the target's delivery, not the relay's /v2/connect count.
	select {
	case <-handed:
		t.Fatal("a cancelled accept handed a connection to OnAccepted")
	case <-time.After(300 * time.Millisecond):
	}
}

// TestAcceptContextCancelledAfterHandoffs hands off several accepts through
// relaytest and checks that each accept's context is cancelled afterwards, so a
// releaseAccept that stops cancelling fails it.
func TestAcceptContextCancelledAfterHandoffs(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	targetIdentity := relaytest.NewIdentity(t)
	handed := make(chan string, 4)
	target := newAcceptClient(t, r, config.RelayEntry{Name: "target", Address: r.Addr(), APIKey: validKey("b"), Register: true}, targetIdentity,
		func(c net.Conn, purpose Purpose) { handed <- c.RemoteAddr().String(); _ = c.Close() }, nil)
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
	const n = 2
	var releases []func()
	for i := 0; i < n; i++ {
		releases = append(releases, r.HoldNextAcceptAnswer())
	}
	for _, rl := range releases {
		t.Cleanup(rl)
	}
	for i := 0; i < n; i++ {
		go func() { _, _ = dialer.Dial(context.Background(), r.Addr(), id, PurposeLink) }()
	}
	waitFor(t, 6*time.Second, "the held accept requests", func() bool { return countSuffix(r, "POST", "/accept") >= n })
	rec := target.find(r.Addr())
	if rec == nil {
		t.Fatal("no record for the target")
	}
	rec.mu.Lock()
	dones := make([]<-chan struct{}, 0, n)
	for _, p := range rec.pendingAccepts {
		dones = append(dones, p.ctx.Done())
	}
	rec.mu.Unlock()
	if len(dones) != n {
		t.Fatalf("pending accepts = %d, want %d", len(dones), n)
	}
	for _, release := range releases {
		release()
	}
	wantRemote := "relay://" + r.Addr() + "#" + relaytestDialerTag("default", "default")
	for i := 0; i < n; i++ {
		select {
		case remote := <-handed:
			if remote != wantRemote {
				t.Fatalf("OnAccepted remote = %q, want %q", remote, wantRemote)
			}
		case <-time.After(8 * time.Second):
			t.Fatal("OnAccepted was not called for every handoff")
		}
	}
	for _, done := range dones {
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("an accept context was not cancelled after its handoff")
		}
	}
}

// TestSeventeenthAcceptDeclinesBusy fills the record-wide budget with sixteen
// real accepts held open (four per tag over four tags) and checks that the
// seventeenth dial is declined busy.
func TestSeventeenthAcceptDeclinesBusy(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	target := newAcceptClient(t, r, config.RelayEntry{Name: "target", Address: r.Addr(), APIKey: validKey("b"), Register: true}, relaytest.NewIdentity(t), nil, nil)
	startTarget(t, target)
	rec := target.find(r.Addr())
	if rec == nil {
		t.Fatal("no record for the target")
	}
	var releases []func()
	for i := 0; i < 16; i++ {
		releases = append(releases, r.HoldNextAcceptAnswer())
	}
	for _, rl := range releases {
		t.Cleanup(rl)
	}
	for tag := 0; tag < 4; tag++ {
		for j := 0; j < 4; j++ {
			id := "d" + string(rune('a'+tag)) + string(rune('a'+j))
			rec.onDial(usableDialEvent(t, r.Addr(), id, "t"+string(rune('a'+tag))))
		}
	}
	waitFor(t, 8*time.Second, "sixteen held accepts", func() bool { return countSuffix(r, "POST", "/accept") >= 16 })
	rec.onDial(usableDialEvent(t, r.Addr(), "seventeenth", "te"))
	waitFor(t, 4*time.Second, "a busy decline for the seventeenth dial", func() bool { return len(declineReasons(r)) > 0 })
	if reasons := declineReasons(r); len(reasons) != 1 || reasons[0] != relayproto.DeclineBusy {
		t.Fatalf("decline reasons = %v, want [busy]", reasons)
	}
	if got := countSuffix(r, "POST", "/accept"); got != 16 {
		t.Fatalf("accept requests = %d, want the sixteen held ones only", got)
	}
	for _, release := range releases {
		release()
	}
}

// TestDataConn4003CloseProbesRecord checks that a data connection closed with
// 4003 makes the record start a GET /v2/me probe. The engine cannot produce a
// 4003 close, so a relayws.Accept server sends it and the record's own close
// hook is used.
func TestDataConn4003CloseProbesRecord(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: false}
	c := newTestClient(t, r, entry, relaytest.NewIdentity(t), nil)
	c.Start()
	waitFor(t, 5*time.Second, "facts", func() bool {
		st := c.States()
		return len(st) == 1 && st[0].Facts != nil
	})
	rec := c.find(r.Addr())
	if rec == nil {
		t.Fatal("no record for the entry")
	}
	before := countMe(r)
	srv := startDataServer(t, func(conn *relayws.Conn) {
		_ = conn.WriteClose(uint16(relayproto.CloseQuotaExhausted), relayproto.CloseQuotaExhausted.Reason())
		buf := make([]byte, 32)
		_, _ = conn.NextFrame(buf)
	})
	conn := dialTestDataConn(t, srv, "", rec.dataConnClosed)
	_, _ = conn.Read(make([]byte, 1))
	waitFor(t, 4*time.Second, "a probe after the 4003 close", func() bool { return countMe(r) > before })
}

// TestHaltCancelsAcceptInFlight checks that a key_invalid event on the stream
// ends an accept whose answer is held: OnAccepted is not called and the budget
// is released once the answer is released.
func TestHaltCancelsAcceptInFlight(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	targetIdentity := relaytest.NewIdentity(t)
	handed := make(chan net.Conn, 1)
	target := newAcceptClient(t, r, config.RelayEntry{Name: "target", Address: r.Addr(), APIKey: validKey("b"), Register: true}, targetIdentity,
		func(c net.Conn, purpose Purpose) { handed <- c }, nil)
	startTarget(t, target)
	id, err := relayaddr.ID(r.Addr(), targetIdentity.Fingerprint())
	if err != nil {
		t.Fatalf("derive the rendezvous id: %v", err)
	}
	release := r.HoldNextAcceptAnswer()
	t.Cleanup(release)
	dialer := dialerClient(t, r, "dialer")
	go func() { _, _ = dialer.Dial(context.Background(), r.Addr(), id, PurposeLink) }()
	waitFor(t, 6*time.Second, "the held accept request", func() bool { return countSuffix(r, "POST", "/accept") > 0 })
	if !r.InjectEvent(relayproto.EventKeyInvalid, relayproto.KeyInvalid{Code: relayproto.CodeKeyRevoked}) {
		t.Fatal("no open stream to inject key_invalid on")
	}
	waitFor(t, 5*time.Second, "the record to halt", func() bool { return stateOf(target) == RegistrationFailed })
	release()
	rec := target.find(r.Addr())
	if rec == nil {
		t.Fatal("no record for the target")
	}
	waitFor(t, 3*time.Second, "the accept budget released", func() bool {
		rec.mu.Lock()
		defer rec.mu.Unlock()
		return rec.accepts == 0 && len(rec.pendingAccepts) == 0
	})
	// acceptDial releases its budget after a handoff returns, so a delivered
	// connection is already in handed here.
	select {
	case conn := <-handed:
		_ = conn.Close()
		t.Fatal("a halted accept handed a connection to OnAccepted")
	default:
	}
}

// TestAcceptContextReleased checks that an accept's context is cancelled when
// the accept ends.
func TestAcceptContextReleased(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	rec := &record{
		pendingAccepts: map[string]*pendingAccept{"dl": {cancel: cancel}},
		accepts:        1,
		acceptsByTag:   map[string]int{"t": 1},
	}
	rec.releaseAccept(relayproto.Dial{DialID: "dl", DialerTag: "t"})
	if ctx.Err() == nil {
		t.Fatal("releaseAccept did not cancel the accept's context")
	}
	if len(rec.pendingAccepts) != 0 || rec.accepts != 0 || len(rec.acceptsByTag) != 0 {
		t.Fatalf("releaseAccept left state: pending=%d accepts=%d tags=%v", len(rec.pendingAccepts), rec.accepts, rec.acceptsByTag)
	}
}

// TestAcceptDeliveryAfterCloseClosesTheConnection checks that an accept whose
// delivery starts after Close began closes the data connection it opened and
// calls no OnAccepted, through the accept's own request and data connection
// rather than a direct call of deliverAccepted.
//
// The accept runs on a context the test owns: Close cancels every record's
// context, which ends a production accept before its data connection, so only
// an accept the test keeps alive reaches delivery after Close. Its held answer
// is the seam between the request it sends and the data connection it opens.
func TestAcceptDeliveryAfterCloseClosesTheConnection(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	targetIdentity := relaytest.NewIdentity(t)
	accepted := make(chan net.Conn, 1)
	target := newAcceptClient(t, r, config.RelayEntry{Name: "target", Address: r.Addr(), APIKey: validKey("b"), Register: true}, targetIdentity,
		func(conn net.Conn, purpose Purpose) { accepted <- conn }, nil)
	startTarget(t, target)
	rec := target.find(r.Addr())
	if rec == nil {
		t.Fatal("no record for the target")
	}
	id, err := relayaddr.ID(r.Addr(), targetIdentity.Fingerprint())
	if err != nil {
		t.Fatalf("derive the rendezvous id: %v", err)
	}

	// The record's own accept only names the dial's id: the catcher fails it so
	// the dial stays unanswered for the test's accept.
	catcher := &acceptIDCatcher{base: rec.http.request.Transport, seen: make(chan struct{}, 1)}
	rec.http.request.Transport = catcher
	dialer := dialerClient(t, r, "dialer")
	dialed := make(chan dialResult, 1)
	go func() {
		conn, derr := dialer.Dial(context.Background(), r.Addr(), id, PurposeLink)
		dialed <- dialResult{conn: conn, err: derr}
	}()
	select {
	case <-catcher.seen:
	case <-time.After(8 * time.Second):
		t.Fatal("the record did not try to accept the dial")
	}
	dialID := catcher.dialID()
	if dialID == "" {
		t.Fatal("the caught accept named no dial")
	}
	rec.http.request.Transport = catcher.base

	releaseAnswer := r.HoldNextAcceptAnswer()
	t.Cleanup(releaseAnswer)
	acceptCtx, cancelAccept := context.WithCancel(context.Background())
	t.Cleanup(cancelAccept)
	acceptDone := make(chan struct{})
	go func() {
		defer close(acceptDone)
		rec.acceptDial(acceptCtx, relayproto.Dial{DialID: dialID, DialerTag: "tag"})
	}()
	waitFor(t, 6*time.Second, "the accept request in flight", func() bool {
		return countSuffix(r, "POST", "/accept") >= 1
	})

	closed := make(chan struct{})
	go func() {
		target.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(6 * time.Second):
		releaseAnswer()
		t.Fatal("Close did not return")
	}
	releaseAnswer()

	select {
	case <-acceptDone:
	case <-time.After(8 * time.Second):
		t.Fatal("the accept did not finish after its answer was released")
	}
	select {
	case conn := <-accepted:
		_ = conn.Close()
		t.Fatal("OnAccepted ran for a delivery that started after Close")
	default:
	}

	var res dialResult
	select {
	case res = <-dialed:
	case <-time.After(8 * time.Second):
		t.Fatal("the dialer's Dial did not return after the accept")
	}
	if res.err != nil {
		t.Fatalf("the dialer's Dial failed: %v", res.err)
	}
	t.Cleanup(func() { _ = res.conn.Close() })
	_ = res.conn.SetReadDeadline(time.Now().Add(6 * time.Second))
	if _, err := res.conn.Read(make([]byte, 1)); err == nil {
		t.Fatal("the accepted data connection stayed open after Close")
	} else if ne, ok := err.(net.Error); ok && ne.Timeout() {
		t.Fatal("the accepted data connection stayed open after Close")
	}
}

// acceptIDCatcher records the dial id of the record's accept request and fails
// that request, so a test can answer the dial itself.
type acceptIDCatcher struct {
	base http.RoundTripper

	mu   sync.Mutex
	id   string
	seen chan struct{}
}

func (c *acceptIDCatcher) RoundTrip(req *http.Request) (*http.Response, error) {
	if !strings.HasSuffix(req.URL.Path, "/accept") {
		return c.base.RoundTrip(req)
	}
	c.mu.Lock()
	c.id = strings.TrimSuffix(strings.TrimPrefix(req.URL.Path, relayproto.PathDials+"/"), "/accept")
	c.mu.Unlock()
	select {
	case c.seen <- struct{}{}:
	default:
	}
	return nil, errors.New("the test caught the accept request")
}

func (c *acceptIDCatcher) CloseIdleConnections() {
	if closeIdler, ok := c.base.(interface{ CloseIdleConnections() }); ok {
		closeIdler.CloseIdleConnections()
	}
}

func (c *acceptIDCatcher) dialID() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.id
}

// TestAcceptDataConnRefusalNamesTheStartupOption checks that a data connection's
// certificate refusal on the accept path gives the startup-option remedy when
// the client's entries came from startup options.
func TestAcceptDataConnRefusalNamesTheStartupOption(t *testing.T) {
	addr, roots := startCertSwitchServer(t, func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(relayproto.AcceptResponse{
			Token:       relayproto.TokenPrefix + strings.Repeat("a", 78),
			ExpiresInMS: 60000,
			Endpoints: []relayproto.Endpoint{{
				Protocol: relayproto.ProtocolWebSocket,
				URL:      "wss://" + r.Host + relayproto.PathConnect,
			}},
		})
	})
	entry := config.RelayEntry{Name: "target", Address: addr, APIKey: validKey("b")}
	logs := &lockedBuffer{}
	c, err := New(Options{
		Identity:    relaytest.NewIdentity(t),
		Settings:    &fakeSettings{relays: []config.RelayEntry{entry}, dial: 2 * time.Second},
		OnAccepted:  func(net.Conn, Purpose) {},
		RootCAs:     roots,
		Logger:      slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		EntrySource: EntryFromStartupOption,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(c.Close)
	rec := c.find(addr)
	if rec == nil {
		t.Fatal("no record for the entry")
	}
	rec.acceptDial(context.Background(), relayproto.Dial{DialID: strings.Repeat("a", 22), DialerTag: "tag"})
	if got := logs.String(); !strings.Contains(got, selfSignedStartupSentence) {
		t.Errorf("log = %q, want the startup-option remedy %q", got, selfSignedStartupSentence)
	}
}
