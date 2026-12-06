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
	"github.com/wangzw/peers/relayaddr"
	"github.com/wangzw/peers/relayproto"
	"github.com/wangzw/peers/relayws"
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
	dialer := dialerClient(t, r, "dialer")
	go func() { _, _ = dialer.Dial(context.Background(), r.Addr(), id) }()
	waitFor(t, 6*time.Second, "an accept request in flight", func() bool { return countSuffix(r, "POST", "/accept") > 0 })
	if accepts, tags := targetBudget(t, target, r.Addr()); accepts != 1 || len(tags) != 1 || tags[0] != 1 {
		t.Fatalf("in flight accepts = %d, tags = %v, want 1 and [1]", accepts, tags)
	}
	release()
	select {
	case tc := <-held:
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
// event on the registration stream cancels a held accept.
func TestDialCancelledThroughStreamCancelsHeldAccept(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	accepted := make(chan net.Conn, 1)
	target := newAcceptClient(t, r, config.RelayEntry{Name: "target", Address: r.Addr(), APIKey: validKey("b"), Register: true}, relaytest.NewIdentity(t),
		func(c net.Conn) { accepted <- c }, nil)
	startTarget(t, target)
	rec := target.find(r.Addr())
	if rec == nil {
		t.Fatal("no record for the target")
	}
	release := r.HoldNextAcceptAnswer()
	rec.onDial(usableDialEvent(t, r.Addr(), "cancelme", "tag"))
	waitFor(t, 5*time.Second, "the held accept request", func() bool { return countSuffix(r, "POST", "/accept") > 0 })
	if !r.CancelDial("cancelme") {
		t.Fatal("no open stream to inject dial_cancelled on")
	}
	select {
	case c := <-accepted:
		_ = c.Close()
		t.Fatal("a cancelled accept was handed off")
	case <-time.After(time.Second):
	}
	release()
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
