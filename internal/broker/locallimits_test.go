package broker

import (
	"context"
	"log/slog"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/internal/accountdb"
	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/runlog"
)

// These pin the local interface limit event names as literals, so a change to
// the product constants fails the test.
const (
	connectionLimitEventName = "local_connection_limit_reached"
	registerLimitEventName   = "register_limit_reached"
)

// withLocalLimits lowers the local interface limits for one test; run it before
// newTestBroker.
func withLocalLimits(t *testing.T, conns, streams int) {
	t.Helper()
	withLocalTotalLimit(t, conns, streams, maxLocalConnectionsTotal)
}

// withLocalTotalLimit also sets the Broker-wide connection total; run it before
// newTestBroker.
func withLocalTotalLimit(t *testing.T, conns, streams, total int) {
	t.Helper()
	oldConns, oldStreams, oldTotal := localConnLimit, localStreamLimit, localTotalConnLimit
	localConnLimit, localStreamLimit, localTotalConnLimit = conns, streams, total
	t.Cleanup(func() {
		localConnLimit, localStreamLimit, localTotalConnLimit = oldConns, oldStreams, oldTotal
	})
}

func limitLogRecords(t *testing.T, tb *testBroker, name string) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, rec := range tb.logLines(t) {
		if rec["event"] == name {
			out = append(out, rec)
		}
	}
	return out
}

func (l *accountLimit) count(uid uint32) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.counts[uid]
}

// TestAccountLimitCountsPerAccount checks that slots are counted per account
// key and a refusal is logged at most once per account per minute.
func TestAccountLimitCountsPerAccount(t *testing.T) {
	var logs syncBuffer
	l := newAccountLimit(1, connectionLimitEventName, runlog.NewLogger(&logs, new(slog.LevelVar)))
	now := time.Unix(1000, 0)
	l.now = func() time.Time { return now }

	if !l.acquire(1000, 1000) {
		t.Fatal("uid 1000 was refused its first slot")
	}
	if !l.acquire(1001, 1001) {
		t.Fatal("uid 1001 was refused a slot while uid 1000 held one")
	}
	for i := 0; i < 3; i++ {
		if l.acquire(1000, 1000) {
			t.Fatal("uid 1000 got a slot past the limit")
		}
	}
	if got := l.count(1000); got != 1 {
		t.Fatalf("uid 1000 holds %d slots, want 1", got)
	}
	if got := l.count(1001); got != 1 {
		t.Fatalf("uid 1001 holds %d slots, want 1", got)
	}

	l.release(1000)
	now = now.Add(overLimitLogInterval)
	if !l.acquire(1000, 1000) {
		t.Fatal("uid 1000 was refused a slot after releasing one")
	}
	if l.acquire(1000, 1000) {
		t.Fatal("uid 1000 got a slot past the limit after reacquiring")
	}

	records := 0
	for _, rec := range decodeLogLines(t, logs.String()) {
		if rec["event"] == connectionLimitEventName {
			records++
		}
	}
	if records != 2 {
		t.Fatalf("%s records = %d, want 2 (one per minute)", connectionLimitEventName, records)
	}
}

// TestAccountLimitLogsOncePerMinute checks that many refusals within a minute
// write one log record.
func TestAccountLimitLogsOncePerMinute(t *testing.T) {
	var logs syncBuffer
	l := newAccountLimit(1, connectionLimitEventName, runlog.NewLogger(&logs, new(slog.LevelVar)))
	now := time.Unix(1000, 0)
	l.now = func() time.Time { return now }

	if !l.acquire(1000, 1000) {
		t.Fatal("uid 1000 was refused its first slot")
	}
	for i := 0; i < 100; i++ {
		if l.acquire(1000, 1000) {
			t.Fatal("uid 1000 got a slot past the limit")
		}
	}
	records := limitLogRecordsText(t, logs.String(), connectionLimitEventName)
	if records != 1 {
		t.Fatalf("%s records = %d, want 1 within one minute", connectionLimitEventName, records)
	}
}

func limitLogRecordsText(t *testing.T, raw, name string) int {
	t.Helper()
	n := 0
	for _, rec := range decodeLogLines(t, raw) {
		if rec["event"] == name {
			n++
		}
	}
	return n
}

// TestLocalConnectionLimitRefusesExtraConnection checks that a connection past
// the account limit is refused during the handshake and logged once.
func TestLocalConnectionLimitRefusesExtraConnection(t *testing.T) {
	withLocalLimits(t, 2, maxLocalStreams)
	tb := newTestBroker(t)
	uid := uint32(os.Geteuid())

	first := newCredClient(t, tb.sock)
	second := newCredClient(t, tb.sock)
	if err := callHello(t, first); err != nil {
		t.Fatalf("first connection: %v", err)
	}
	if err := callHello(t, second); err != nil {
		t.Fatalf("second connection: %v", err)
	}

	for i := 0; i < 2; i++ {
		cc := newCredClient(t, tb.sock)
		err := callHello(t, cc)
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("extra connection %d: err = %v (code %v), want the handshake refused",
				i+1, err, status.Code(err))
		}
	}

	records := limitLogRecords(t, tb, connectionLimitEventName)
	if len(records) != 1 {
		t.Fatalf("%s records = %d, want 1 for one over-limit episode", connectionLimitEventName, len(records))
	}
	if got := records[0]["level"]; got != "WARN" {
		t.Errorf("log level = %v, want WARN", got)
	}
	if got := records[0]["uid"]; got != float64(uid) {
		t.Errorf("log uid = %v, want %d", got, uid)
	}
	if got := records[0]["limit"]; got != float64(2) {
		t.Errorf("log limit = %v, want 2", got)
	}
}

// TestLocalConnectionSlotReturnsOnClose checks that closing a connection
// returns its account's slot.
func TestLocalConnectionSlotReturnsOnClose(t *testing.T) {
	withLocalLimits(t, 1, maxLocalStreams)
	tb := newTestBroker(t)

	first := newCredClient(t, tb.sock)
	if err := callHello(t, first); err != nil {
		t.Fatalf("first connection: %v", err)
	}

	second := newCredClient(t, tb.sock)
	if err := callHello(t, second); status.Code(err) != codes.Unavailable {
		t.Fatalf("second connection: err = %v (code %v), want the handshake refused", err, status.Code(err))
	}

	if err := first.Close(); err != nil {
		t.Fatalf("close the first connection: %v", err)
	}
	waitForReg(t, "the connection slot to return", func() bool {
		cc := newCredClient(t, tb.sock)
		if err := callHello(t, cc); err != nil {
			_ = cc.Close()
			return false
		}
		return true
	})
}

// TestLocalStreamLimitHoldsExtraStreams checks that a second stream on a
// connection limited to one waits for the first to end.
func TestLocalStreamLimitHoldsExtraStreams(t *testing.T) {
	withLocalLimits(t, maxLocalConnections, 1)
	tb := newTestBroker(t)
	if err := callHello(t, tb.conn); err != nil {
		t.Fatalf("warm up: %v", err)
	}

	held := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "bot", StableId: "room-1"})
	held.complete(eventTimeout)

	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	if _, err := tb.client.RegisterAgent(ctx); err == nil {
		t.Fatal("a second concurrent stream opened on a connection limited to one")
	} else if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("second stream: err = %v (code %v), want it held until the deadline", err, status.Code(err))
	}

	held.cancel()
	nextCtx, nextCancel := context.WithTimeout(context.Background(), eventTimeout)
	defer nextCancel()
	next, err := tb.client.RegisterAgent(nextCtx)
	if err != nil {
		t.Fatalf("a stream after the held one ended: %v", err)
	}
	_ = next.CloseSend()
}

func stubAccountDB(t *testing.T, known map[uint32]string) {
	t.Helper()
	resetUsernameCache(t)
	lookupUsername = func(uid uint32) (accountdb.User, error) {
		if name, ok := known[uid]; ok {
			return accountdb.User{Name: name, UID: uid}, nil
		}
		return accountdb.User{}, accountdb.ErrNotFound
	}
}

func credSequence(t *testing.T, uids ...uint32) func(net.Conn) (Caller, error) {
	t.Helper()
	var mu sync.Mutex
	next := 0
	return func(net.Conn) (Caller, error) {
		mu.Lock()
		uid := uids[len(uids)-1]
		if next < len(uids) {
			uid = uids[next]
		}
		next++
		mu.Unlock()
		return Caller{UID: uid, Username: usernameFor(uid)}, nil
	}
}

func allowEveryCaller(Caller) bool { return true }

// TestGlobalConnectionLimitRefusesExtraConnection checks that a connection past
// the Broker-wide total is refused even when no account reached its own limit.
func TestGlobalConnectionLimitRefusesExtraConnection(t *testing.T) {
	withLocalTotalLimit(t, maxLocalConnections, maxLocalStreams, 2)
	stubAccountDB(t, map[uint32]string{1000: "alice", 1001: "bob", 1002: "carol"})
	tb := newTestBroker(t, func(d *Deps) {
		d.AllowCaller = allowEveryCaller
		d.ReadPeerCred = credSequence(t, 1000, 1001, 1002)
	})

	if err := callHello(t, tb.conn); err != nil {
		t.Fatalf("first connection: %v", err)
	}
	second := newCredClient(t, tb.sock)
	if err := callHello(t, second); err != nil {
		t.Fatalf("second connection: %v", err)
	}
	third := newCredClient(t, tb.sock)
	if err := callHello(t, third); status.Code(err) != codes.Unavailable {
		t.Fatalf("third connection: err = %v (code %v), want the handshake refused", err, status.Code(err))
	}

	records := limitLogRecords(t, tb, connectionLimitEventName)
	if len(records) != 1 {
		t.Fatalf("%s records = %d, want 1", connectionLimitEventName, len(records))
	}
	if got := records[0]["scope"]; got != "broker" {
		t.Errorf("log scope = %v, want broker", got)
	}
	if got := records[0]["limit"]; got != float64(2) {
		t.Errorf("log limit = %v, want 2", got)
	}
}

// TestUnknownUIDsShareConnectionQuota checks that uids with no account entry
// share one connection quota while a real account keeps its own.
func TestUnknownUIDsShareConnectionQuota(t *testing.T) {
	withLocalLimits(t, 2, maxLocalStreams)
	stubAccountDB(t, map[uint32]string{1000: "alice"})
	tb := newTestBroker(t, func(d *Deps) {
		d.AllowCaller = allowEveryCaller
		d.ReadPeerCred = credSequence(t, 300001, 300002, 300003, 1000)
	})

	if err := callHello(t, tb.conn); err != nil {
		t.Fatalf("first unknown-uid connection: %v", err)
	}
	second := newCredClient(t, tb.sock)
	if err := callHello(t, second); err != nil {
		t.Fatalf("second unknown-uid connection: %v", err)
	}
	third := newCredClient(t, tb.sock)
	if err := callHello(t, third); status.Code(err) != codes.Unavailable {
		t.Fatalf("third unknown-uid connection: err = %v (code %v), want the handshake refused", err, status.Code(err))
	}
	known := newCredClient(t, tb.sock)
	if err := callHello(t, known); err != nil {
		t.Fatalf("known account connection: %v, want it accepted while the unknown bucket is full", err)
	}
}

// TestCountedConnReleasesOnce checks that closing a connection more than once
// returns its account's slot only once.
func TestCountedConnReleasesOnce(t *testing.T) {
	client, server := net.Pipe()
	defer func() { _ = server.Close() }()
	releases := 0
	conn := &countedConn{Conn: client, release: func() { releases++ }}
	_ = conn.Close()
	_ = conn.Close()
	if releases != 1 {
		t.Fatalf("a connection closed twice released its slot %d times, want 1", releases)
	}
}
