package relayclient

import (
	"context"
	"encoding/json"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/testkit/relaytest"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/pkg/relay/relayws"
)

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
		func(c net.Conn) { held <- c }, nil)
	startTarget(t, target)
	id, err := relayaddr.ID(r.Addr(), targetIdentity.Fingerprint())
	if err != nil {
		t.Fatalf("derive the rendezvous id: %v", err)
	}
	release := r.HoldNextAcceptAnswer()
	t.Cleanup(release)
	dialer := dialerClient(t, r, "dialer")
	go func() { _, _ = dialer.Dial(context.Background(), r.Addr(), id) }()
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
		func(c net.Conn) {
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
	go func() { _, _ = dialer.Dial(context.Background(), r.Addr(), id) }()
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
		func(c net.Conn) { handed <- c.RemoteAddr().String(); _ = c.Close() }, nil)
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
		go func() { _, _ = dialer.Dial(context.Background(), r.Addr(), id) }()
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
		func(c net.Conn) { handed <- c }, nil)
	startTarget(t, target)
	id, err := relayaddr.ID(r.Addr(), targetIdentity.Fingerprint())
	if err != nil {
		t.Fatalf("derive the rendezvous id: %v", err)
	}
	release := r.HoldNextAcceptAnswer()
	t.Cleanup(release)
	dialer := dialerClient(t, r, "dialer")
	go func() { _, _ = dialer.Dial(context.Background(), r.Addr(), id) }()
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
