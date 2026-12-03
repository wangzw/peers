package relayclient

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/internal/relayaddr"
	"github.com/wangzw/peers/internal/testkit/linktest"
	"github.com/wangzw/peers/internal/testkit/relaytest"
)

type dialResult struct {
	conn net.Conn
	err  error
}

// dialRelay returns a manual fake relay whose legs the test answers.
func dialRelay(t *testing.T) *relaytest.Relay {
	t.Helper()
	return relaytest.New(t, relaytest.Options{Manual: true})
}

// dialEntryFor returns an entry that points a client at relay.
func dialEntryFor(relay *relaytest.Relay, register bool) config.RelayEntry {
	return config.RelayEntry{Name: "home", Address: relay.Addr(), APIKey: "key-1", Register: register}
}

// dialClientOn returns a client that trusts relay and has the entries, plus
// its fake clock.
func dialClientOn(t *testing.T, relay *relaytest.Relay, entries ...config.RelayEntry) (*Client, *linktest.FakeClock) {
	t.Helper()
	c, clock, _ := newTestClient(t, newFakeSettings(entries...), func(o *Options) {
		o.RootCAs = relay.RootCAs()
	})
	return c, clock
}

// dialBegin starts Dial in a goroutine and returns its result channel.
func dialBegin(c *Client, ctx context.Context, relay string) <-chan dialResult {
	ch := make(chan dialResult, 1)
	go func() {
		conn, err := c.Dial(ctx, relay, "target-id")
		ch <- dialResult{conn: conn, err: err}
	}()
	return ch
}

// dialAwait waits for a started Dial and fails t after a safety timeout.
func dialAwait(t *testing.T, ch <-chan dialResult) dialResult {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for Dial")
		return dialResult{}
	}
}

// dialCheckError returns err as an *Error, failing t otherwise.
func dialCheckError(t *testing.T, err error) *Error {
	t.Helper()
	var e *Error
	if !errors.As(err, &e) {
		t.Fatalf("error %v is not a *Error", err)
	}
	return e
}

func dialJoinedMessage() *relaypb.ServerMessage {
	return &relaypb.ServerMessage{Message: &relaypb.ServerMessage_Joined{Joined: &relaypb.Joined{}}}
}

func dialRefusedMessage(reason relaypb.RefuseReason, retryAfter time.Duration) *relaypb.ServerMessage {
	refused := &relaypb.Refused{Reason: reason}
	if retryAfter > 0 {
		refused.RetryAfterMs = uint32(retryAfter / time.Millisecond)
	}
	return &relaypb.ServerMessage{Message: &relaypb.ServerMessage_Refused{Refused: refused}}
}

// dialExpectClosed checks that the client closed leg, so the relay reads EOF
// within a second.
func dialExpectClosed(t *testing.T, leg *relaytest.Leg) {
	t.Helper()
	conn := leg.Conn()
	if err := conn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatalf("set the relay leg's deadline: %v", err)
	}
	buf := make([]byte, 1)
	n, err := conn.Read(buf)
	if n != 0 {
		t.Fatalf("the relay read %d bytes after the dial ended, want none", n)
	}
	if !errors.Is(err, io.EOF) {
		t.Fatalf("the relay read after the dial ended: %v, want EOF", err)
	}
}

// TestDialNoEntry checks that a relay without an entry is NoKey and opens no
// connection.
func TestDialNoEntry(t *testing.T) {
	relay := dialRelay(t)
	c, _ := dialClientOn(t, relay)

	conn, err := c.Dial(context.Background(), relay.Addr(), "target-id")
	if conn != nil {
		t.Error("Dial returned a connection for a relay without an entry")
	}
	e := dialCheckError(t, err)
	if e.Reason != NoKey || e.Name != "" {
		t.Errorf("unconfigured relay = %+v, want NoKey with an empty name", e)
	}
	if e.Relay != relay.Addr() {
		t.Errorf("unconfigured relay's Relay = %q, want %q", e.Relay, relay.Addr())
	}

	conn, err = c.Dial(context.Background(), "not an address", "target-id")
	if conn != nil {
		t.Error("Dial returned a connection for a non-canonicalizable relay")
	}
	e = dialCheckError(t, err)
	if e.Reason != NoKey || e.Relay != "not an address" {
		t.Errorf("non-canonicalizable relay = %+v, want NoKey with the argument as given", e)
	}
	if legs := relay.Legs(); len(legs) != 0 {
		t.Errorf("the relay recorded %d connections, want none", len(legs))
	}
}

// TestDialJoined checks a joined dial: the request, the returned connection's
// address and bytes in both directions.
func TestDialJoined(t *testing.T) {
	relay := dialRelay(t)
	c, _ := dialClientOn(t, relay, dialEntryFor(relay, false))
	ch := dialBegin(c, context.Background(), relay.Addr())

	leg := relay.Next(t)
	hello := leg.Hello()
	if hello.GetDial() == nil {
		t.Fatalf("the leg carried %T, want a Dial request", hello.GetRequest())
	}
	if got := hello.GetDial().GetRendezvousId(); got != "target-id" {
		t.Errorf("the Dial names %q, want target-id", got)
	}
	if hello.GetApiKey() != "key-1" {
		t.Errorf("the Dial carries API key %q, want key-1", hello.GetApiKey())
	}
	if err := leg.Send(dialJoinedMessage()); err != nil {
		t.Fatalf("send Joined: %v", err)
	}

	res := dialAwait(t, ch)
	if res.err != nil {
		t.Fatalf("Dial: %v", res.err)
	}
	conn := res.conn
	defer func() { _ = conn.Close() }()

	addr := conn.RemoteAddr()
	if addr.Network() != "relay" || addr.String() != "relay://"+relay.Addr() {
		t.Errorf("RemoteAddr() = (%q, %q), want (relay, %q)", addr.Network(), addr.String(), "relay://"+relay.Addr())
	}

	deadline := time.Now().Add(10 * time.Second)
	if err := conn.SetDeadline(deadline); err != nil {
		t.Fatalf("set the joined connection's deadline: %v", err)
	}
	if err := leg.Conn().SetDeadline(deadline); err != nil {
		t.Fatalf("set the relay leg's deadline: %v", err)
	}
	if _, err := leg.Conn().Write([]byte("from-relay")); err != nil {
		t.Fatalf("write from the relay: %v", err)
	}
	fromRelay := make([]byte, len("from-relay"))
	if _, err := io.ReadFull(conn, fromRelay); err != nil {
		t.Fatalf("read at the client: %v", err)
	}
	if string(fromRelay) != "from-relay" {
		t.Errorf("client read %q, want from-relay", fromRelay)
	}
	if _, err := conn.Write([]byte("from-client")); err != nil {
		t.Fatalf("write from the client: %v", err)
	}
	fromClient := make([]byte, len("from-client"))
	if _, err := io.ReadFull(leg.Conn(), fromClient); err != nil {
		t.Fatalf("read at the relay: %v", err)
	}
	if string(fromClient) != "from-client" {
		t.Errorf("relay read %q, want from-client", fromClient)
	}
}

// TestDialDetail checks how dial failures and successes set the detail of an
// entry with registration off and leave an entry set to register unchanged.
func TestDialDetail(t *testing.T) {
	const failed = "the latest dial through this relay failed: "

	t.Run("registration off", func(t *testing.T) {
		relay := dialRelay(t)
		c, _ := dialClientOn(t, relay, dialEntryFor(relay, false))

		ch := dialBegin(c, context.Background(), relay.Addr())
		leg := relay.Next(t)
		if err := leg.Send(dialRefusedMessage(relaypb.RefuseReason_REFUSE_REASON_TARGET_NOT_REGISTERED, 0)); err != nil {
			t.Fatalf("send a refusal: %v", err)
		}
		res := dialAwait(t, ch)
		if e := dialCheckError(t, res.err); e.Reason != TargetNotRegistered {
			t.Fatalf("reason = %v, want TargetNotRegistered", e.Reason)
		}
		want := failed + "target not registered at the relay: relay home (" + relay.Addr() + ")"
		if got := statusOf(t, c, "home").Detail; got != want {
			t.Errorf("detail after a failure = %q, want %q", got, want)
		}

		ch = dialBegin(c, context.Background(), relay.Addr())
		leg = relay.Next(t)
		if err := leg.Send(dialJoinedMessage()); err != nil {
			t.Fatalf("send Joined: %v", err)
		}
		res = dialAwait(t, ch)
		if res.err != nil {
			t.Fatalf("Dial: %v", res.err)
		}
		_ = res.conn.Close()
		if got := statusOf(t, c, "home").Detail; got != "" {
			t.Errorf("detail after a success = %q, want empty", got)
		}

		ch = dialBegin(c, context.Background(), relay.Addr())
		leg = relay.Next(t)
		if err := leg.Send(dialRefusedMessage(relaypb.RefuseReason_REFUSE_REASON_TARGET_NOT_REGISTERED, 0)); err != nil {
			t.Fatalf("send a refusal: %v", err)
		}
		dialAwait(t, ch)
		c.Reconfigure([]config.RelayEntry{{Name: "home", Address: relay.Addr(), APIKey: "key-2", Register: false}})
		if got := statusOf(t, c, "home").Detail; got != "" {
			t.Errorf("detail after a changed entry = %q, want empty", got)
		}
	})

	t.Run("registration on", func(t *testing.T) {
		relay := dialRelay(t)
		c, _ := dialClientOn(t, relay, dialEntryFor(relay, true))
		ch := dialBegin(c, context.Background(), relay.Addr())
		leg := relay.Next(t)
		if err := leg.Send(dialRefusedMessage(relaypb.RefuseReason_REFUSE_REASON_TARGET_NOT_REGISTERED, 0)); err != nil {
			t.Fatalf("send a refusal: %v", err)
		}
		res := dialAwait(t, ch)
		if e := dialCheckError(t, res.err); e.Reason != TargetNotRegistered {
			t.Fatalf("reason = %v, want TargetNotRegistered", e.Reason)
		}
		st := statusOf(t, c, "home")
		if st.State != Registering || st.Detail != "" {
			t.Errorf("record after a failed dial = (%v, %q), want (registering, empty)", st.State, st.Detail)
		}
	})

	t.Run("caller cancellation", func(t *testing.T) {
		relay := dialRelay(t)
		c, _ := dialClientOn(t, relay, dialEntryFor(relay, false))

		ch := dialBegin(c, context.Background(), relay.Addr())
		leg := relay.Next(t)
		if err := leg.Send(dialRefusedMessage(relaypb.RefuseReason_REFUSE_REASON_TARGET_NOT_REGISTERED, 0)); err != nil {
			t.Fatalf("send a refusal: %v", err)
		}
		dialAwait(t, ch)
		want := statusOf(t, c, "home").Detail

		ctx, cancel := context.WithCancel(context.Background())
		ch = dialBegin(c, ctx, relay.Addr())
		relay.Next(t)
		cancel()
		res := dialAwait(t, ch)
		e := dialCheckError(t, res.err)
		if e.Reason != Unreachable || !errors.Is(e.Cause, context.Canceled) {
			t.Errorf("cancelled dial = %+v, want Unreachable with context.Canceled", e)
		}
		if got := statusOf(t, c, "home").Detail; got != want {
			t.Errorf("detail after a cancellation = %q, want %q", got, want)
		}
	})
}

// TestDialRefusalMapping checks the reason each refusal maps to and that no
// error text carries the API key.
func TestDialRefusalMapping(t *testing.T) {
	tests := []struct {
		name       string
		reason     relaypb.RefuseReason
		retryAfter time.Duration
		want       Reason
		wantRetry  time.Duration
		wantCause  string
	}{
		{"key rejected", relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED, 0, KeyRejected, 0, ""},
		{"user limit", relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT, 0, UserLimit, 0, ""},
		{"user limit with a wait", relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT, 7 * time.Second, UserLimit, 7 * time.Second, ""},
		{"unavailable", relaypb.RefuseReason_REFUSE_REASON_UNAVAILABLE, 0, CannotJoin, 0, ""},
		{"target not registered", relaypb.RefuseReason_REFUSE_REASON_TARGET_NOT_REGISTERED, 0, TargetNotRegistered, 0, ""},
		{"bad registration", relaypb.RefuseReason_REFUSE_REASON_BAD_REGISTRATION, 0, Unreachable, 0, "the relay refused the request"},
		{"bad request", relaypb.RefuseReason_REFUSE_REASON_BAD_REQUEST, 0, Unreachable, 0, "the relay refused the request"},
		{"protocol version", relaypb.RefuseReason_REFUSE_REASON_PROTOCOL_VERSION, 0, Unreachable, 0, "the relay refused the request"},
		{"join expired", relaypb.RefuseReason_REFUSE_REASON_JOIN_EXPIRED, 0, Unreachable, 0, "the relay refused the request"},
		{"unspecified", relaypb.RefuseReason_REFUSE_REASON_UNSPECIFIED, 0, Unreachable, 0, "the relay refused the request"},
		{"unknown", relaypb.RefuseReason(99), 0, Unreachable, 0, "the relay refused the request"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			relay := dialRelay(t)
			c, _ := dialClientOn(t, relay, dialEntryFor(relay, false))
			ch := dialBegin(c, context.Background(), relay.Addr())
			leg := relay.Next(t)
			if err := leg.Send(dialRefusedMessage(tt.reason, tt.retryAfter)); err != nil {
				t.Fatalf("send a refusal: %v", err)
			}
			res := dialAwait(t, ch)
			if res.conn != nil {
				t.Error("Dial returned a connection for a refusal")
			}
			e := dialCheckError(t, res.err)
			if e.Reason != tt.want {
				t.Errorf("reason = %v, want %v", e.Reason, tt.want)
			}
			if e.Stopped != NotStopped {
				t.Errorf("Stopped = %v, want NotStopped", e.Stopped)
			}
			if e.RetryAfter != tt.wantRetry {
				t.Errorf("RetryAfter = %v, want %v", e.RetryAfter, tt.wantRetry)
			}
			if tt.wantCause == "" {
				if e.Cause != nil {
					t.Errorf("Cause = %v, want none", e.Cause)
				}
			} else if e.Cause == nil || e.Cause.Error() != tt.wantCause {
				t.Errorf("Cause = %v, want %q", e.Cause, tt.wantCause)
			}
			if text := e.Error(); strings.Contains(text, "key-1") {
				t.Errorf("error text %q carries the API key", text)
			}
		})
	}
}

// TestDialKeyRejectedStops checks that a rejected key on a dial leg stops the
// record and that the next dial fails without connecting.
func TestDialKeyRejectedStops(t *testing.T) {
	t.Run("registration off", func(t *testing.T) {
		relay := dialRelay(t)
		c, _ := dialClientOn(t, relay, dialEntryFor(relay, false))
		ch := dialBegin(c, context.Background(), relay.Addr())
		leg := relay.Next(t)
		if err := leg.Send(dialRefusedMessage(relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED, 0)); err != nil {
			t.Fatalf("send a refusal: %v", err)
		}
		res := dialAwait(t, ch)
		if e := dialCheckError(t, res.err); e.Reason != KeyRejected || e.Stopped != NotStopped {
			t.Fatalf("first dial = %+v, want KeyRejected without a stop", e)
		}
		st := statusOf(t, c, "home")
		if st.State != RegistrationOff {
			t.Errorf("state = %v, want registration off", st.State)
		}
		const wantDetail = "dialing through this relay has stopped: relay rejected the API key; it resumes when this relay's entry in the configuration file changes or the Broker restarts"
		if st.Detail != wantDetail {
			t.Errorf("detail = %q, want %q", st.Detail, wantDetail)
		}
		if c.Usable(relay.Addr()) {
			t.Error("Usable() = true for a stopped relay")
		}
		before := len(relay.Legs())
		conn, err := c.Dial(context.Background(), relay.Addr(), "target-id")
		if conn != nil {
			t.Error("a stopped relay returned a connection")
		}
		e := dialCheckError(t, err)
		if e.Reason != KeyRejected || e.Stopped != StoppedKeyRejected {
			t.Errorf("second dial = %+v, want the stop after a rejected key", e)
		}
		want := "relay rejected the API key: relay home (" + relay.Addr() + ") is not used until its entry in the configuration file changes or the Broker restarts"
		if err.Error() != want {
			t.Errorf("stop text = %q, want %q", err.Error(), want)
		}
		if got := len(relay.Legs()); got != before {
			t.Errorf("the relay recorded %d connections, want %d", got, before)
		}
	})

	t.Run("registration on", func(t *testing.T) {
		relay := dialRelay(t)
		c, _ := dialClientOn(t, relay, dialEntryFor(relay, true))
		ch := dialBegin(c, context.Background(), relay.Addr())
		leg := relay.Next(t)
		if err := leg.Send(dialRefusedMessage(relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED, 0)); err != nil {
			t.Fatalf("send a refusal: %v", err)
		}
		dialAwait(t, ch)
		st := statusOf(t, c, "home")
		if st.State != RegistrationFailed {
			t.Errorf("state = %v, want registration failed", st.State)
		}
		const wantDetail = "relay rejected the API key; this relay is not used until its entry in the configuration file changes or the Broker restarts"
		if st.Detail != wantDetail {
			t.Errorf("detail = %q, want %q", st.Detail, wantDetail)
		}
		conn, err := c.Dial(context.Background(), relay.Addr(), "target-id")
		if conn != nil {
			t.Error("a stopped relay returned a connection")
		}
		if e := dialCheckError(t, err); e.Stopped != StoppedKeyRejected {
			t.Errorf("second dial = %+v, want the stop after a rejected key", e)
		}
	})
}

// TestDialUserLimitWait checks that a user-limit refusal with a stated wait
// makes the relay unusable and the dial fail with the remaining wait.
func TestDialUserLimitWait(t *testing.T) {
	relay := dialRelay(t)
	c, clock := dialClientOn(t, relay, dialEntryFor(relay, false))
	ch := dialBegin(c, context.Background(), relay.Addr())
	leg := relay.Next(t)
	if err := leg.Send(dialRefusedMessage(relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT, 30*time.Second)); err != nil {
		t.Fatalf("send a refusal: %v", err)
	}
	res := dialAwait(t, ch)
	if e := dialCheckError(t, res.err); e.Reason != UserLimit || e.RetryAfter != 30*time.Second {
		t.Fatalf("dial = %+v, want UserLimit with 30s", e)
	}
	if c.Usable(relay.Addr()) {
		t.Error("Usable() = true during a dial wait")
	}
	before := len(relay.Legs())
	_, err := c.Dial(context.Background(), relay.Addr(), "target-id")
	if e := dialCheckError(t, err); e.Reason != UserLimit || e.RetryAfter != 30*time.Second {
		t.Errorf("dial during the wait = %+v, want UserLimit with 30s", e)
	}
	if got := len(relay.Legs()); got != before {
		t.Errorf("the relay recorded %d connections during the wait, want %d", got, before)
	}
	clock.Advance(10 * time.Second)
	_, err = c.Dial(context.Background(), relay.Addr(), "target-id")
	if e := dialCheckError(t, err); e.Reason != UserLimit || e.RetryAfter != 20*time.Second {
		t.Errorf("dial after 10s = %+v, want UserLimit with 20s", e)
	}
	clock.Advance(20 * time.Second)
	if !c.Usable(relay.Addr()) {
		t.Error("Usable() = false after the dial wait ended")
	}
}

// TestDialKeyRejectedAfterReconfigure checks that a refusal on a replaced
// record's leg does not stop the fresh record.
func TestDialKeyRejectedAfterReconfigure(t *testing.T) {
	relay := dialRelay(t)
	entry := dialEntryFor(relay, false)
	c, _ := dialClientOn(t, relay, entry)
	ch := dialBegin(c, context.Background(), relay.Addr())
	leg := relay.Next(t)

	changed := entry
	changed.APIKey = "key-2"
	c.Reconfigure([]config.RelayEntry{changed})

	if err := leg.Send(dialRefusedMessage(relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED, 0)); err != nil {
		t.Fatalf("send a refusal: %v", err)
	}
	res := dialAwait(t, ch)
	if e := dialCheckError(t, res.err); e.Reason != KeyRejected {
		t.Fatalf("dial = %+v, want KeyRejected", e)
	}
	st := statusOf(t, c, "home")
	if st.State != RegistrationOff || st.Detail != "" {
		t.Errorf("fresh record = (%v, %q), want (registration off, empty)", st.State, st.Detail)
	}
	if !c.Usable(relay.Addr()) {
		t.Error("Usable() = false for the fresh record")
	}
}

// TestDialAnswerTimeout checks that the answer wait ends at 15 seconds on the
// fake clock.
func TestDialAnswerTimeout(t *testing.T) {
	relay := dialRelay(t)
	c, clock := dialClientOn(t, relay, dialEntryFor(relay, false))
	ch := dialBegin(c, context.Background(), relay.Addr())
	relay.Next(t)
	clock.WaitPending(t, 1)
	clock.Advance(answerTimeout + time.Second)

	res := dialAwait(t, ch)
	e := dialCheckError(t, res.err)
	if e.Reason != Unreachable {
		t.Errorf("reason = %v, want Unreachable", e.Reason)
	}
	if e.Cause == nil || e.Cause.Error() != "no answer from the relay within 15s" {
		t.Errorf("cause = %v, want the answer timeout", e.Cause)
	}
}

// TestDialContext checks that an expired caller deadline and a cancellation
// while the leg is open end the dial.
func TestDialContext(t *testing.T) {
	t.Run("expired deadline", func(t *testing.T) {
		relay := dialRelay(t)
		c, _ := dialClientOn(t, relay, dialEntryFor(relay, false))
		ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		defer cancel()
		conn, err := c.Dial(ctx, relay.Addr(), "target-id")
		if conn != nil {
			t.Error("Dial returned a connection with an expired deadline")
		}
		e := dialCheckError(t, err)
		if e.Reason != Unreachable || !errors.Is(e.Cause, context.DeadlineExceeded) {
			t.Errorf("dial = %+v, want Unreachable with context.DeadlineExceeded", e)
		}
		if legs := relay.Legs(); len(legs) != 0 {
			t.Errorf("the relay recorded %d connections, want none", len(legs))
		}
	})

	t.Run("cancelled while opening", func(t *testing.T) {
		relay := dialRelay(t)
		c, _ := dialClientOn(t, relay, dialEntryFor(relay, false))
		ctx, cancel := context.WithCancel(context.Background())
		ch := dialBegin(c, ctx, relay.Addr())
		relay.Next(t)
		cancel()
		res := dialAwait(t, ch)
		if res.conn != nil {
			t.Error("Dial returned a connection after cancellation")
		}
		e := dialCheckError(t, res.err)
		if e.Reason != Unreachable || !errors.Is(e.Cause, context.Canceled) {
			t.Errorf("cancelled dial = %+v, want Unreachable with context.Canceled", e)
		}
	})
}

// TestDialClose checks that Close aborts a dial being opened, leaves a
// returned connection open, and makes a later dial fail without connecting.
func TestDialClose(t *testing.T) {
	t.Run("aborts an opening dial", func(t *testing.T) {
		relay := dialRelay(t)
		c, _ := dialClientOn(t, relay, dialEntryFor(relay, false))
		ch := dialBegin(c, context.Background(), relay.Addr())
		relay.Next(t)
		c.Close()
		res := dialAwait(t, ch)
		if res.conn != nil {
			t.Error("Dial returned a connection after Close")
		}
		e := dialCheckError(t, res.err)
		if e.Reason != Unreachable || !errors.Is(e.Cause, context.Canceled) {
			t.Errorf("dial after Close = %+v, want Unreachable with context.Canceled", e)
		}
	})

	t.Run("leaves a returned connection open", func(t *testing.T) {
		relay := dialRelay(t)
		c, _ := dialClientOn(t, relay, dialEntryFor(relay, false))
		ch := dialBegin(c, context.Background(), relay.Addr())
		leg := relay.Next(t)
		if err := leg.Send(dialJoinedMessage()); err != nil {
			t.Fatalf("send Joined: %v", err)
		}
		res := dialAwait(t, ch)
		if res.err != nil {
			t.Fatalf("Dial: %v", res.err)
		}
		conn := res.conn
		defer func() { _ = conn.Close() }()
		c.Close()

		deadline := time.Now().Add(10 * time.Second)
		if err := conn.SetDeadline(deadline); err != nil {
			t.Fatalf("set the joined connection's deadline: %v", err)
		}
		if err := leg.Conn().SetDeadline(deadline); err != nil {
			t.Fatalf("set the relay leg's deadline: %v", err)
		}
		if _, err := leg.Conn().Write([]byte("still-open")); err != nil {
			t.Fatalf("write from the relay after Close: %v", err)
		}
		buf := make([]byte, len("still-open"))
		if _, err := io.ReadFull(conn, buf); err != nil {
			t.Fatalf("read from the returned connection after Close: %v", err)
		}
		if string(buf) != "still-open" {
			t.Errorf("read %q, want still-open", buf)
		}
	})

	t.Run("after close", func(t *testing.T) {
		relay := dialRelay(t)
		c, _ := dialClientOn(t, relay, dialEntryFor(relay, false))
		c.Close()
		conn, err := c.Dial(context.Background(), relay.Addr(), "target-id")
		if conn != nil {
			t.Error("Dial after Close returned a connection")
		}
		e := dialCheckError(t, err)
		if e.Reason != Unreachable || e.Cause == nil || e.Cause.Error() != "relay client closed" {
			t.Errorf("dial after Close = %+v, want Unreachable with relay client closed", e)
		}
		if legs := relay.Legs(); len(legs) != 0 {
			t.Errorf("the relay recorded %d connections, want none", len(legs))
		}
	})
}

// TestDialUnexpectedAnswer checks that a server message other than Joined or
// Refused is an unreachable dial.
func TestDialUnexpectedAnswer(t *testing.T) {
	relay := dialRelay(t)
	c, _ := dialClientOn(t, relay, dialEntryFor(relay, false))
	ch := dialBegin(c, context.Background(), relay.Addr())
	leg := relay.Next(t)
	if err := leg.Send(&relaypb.ServerMessage{Message: &relaypb.ServerMessage_Pong{Pong: &relaypb.Pong{}}}); err != nil {
		t.Fatalf("send a Pong: %v", err)
	}
	res := dialAwait(t, ch)
	if res.conn != nil {
		t.Error("Dial returned a connection for an unexpected answer")
	}
	e := dialCheckError(t, res.err)
	if e.Reason != Unreachable || e.Cause == nil || e.Cause.Error() != errUnexpected.Error() {
		t.Errorf("dial = %+v, want Unreachable with %q", e, errUnexpected)
	}
}

// TestDialClosesFailedLeg checks that a dial that ends in a refusal or an
// unexpected answer closes its leg, so the relay reads EOF.
func TestDialClosesFailedLeg(t *testing.T) {
	t.Run("refused", func(t *testing.T) {
		relay := dialRelay(t)
		c, _ := dialClientOn(t, relay, dialEntryFor(relay, false))
		ch := dialBegin(c, context.Background(), relay.Addr())
		leg := relay.Next(t)
		if err := leg.Send(dialRefusedMessage(relaypb.RefuseReason_REFUSE_REASON_TARGET_NOT_REGISTERED, 0)); err != nil {
			t.Fatalf("send a refusal: %v", err)
		}
		if res := dialAwait(t, ch); res.err == nil {
			t.Fatal("Dial succeeded for a refusal")
		}
		dialExpectClosed(t, leg)
	})

	t.Run("unexpected answer", func(t *testing.T) {
		relay := dialRelay(t)
		c, _ := dialClientOn(t, relay, dialEntryFor(relay, false))
		ch := dialBegin(c, context.Background(), relay.Addr())
		leg := relay.Next(t)
		if err := leg.Send(&relaypb.ServerMessage{Message: &relaypb.ServerMessage_Pong{Pong: &relaypb.Pong{}}}); err != nil {
			t.Fatalf("send a Pong: %v", err)
		}
		if res := dialAwait(t, ch); res.err == nil {
			t.Fatal("Dial succeeded for an unexpected answer")
		}
		dialExpectClosed(t, leg)
	})
}

// TestDialTimeoutIsNotCancellation checks that the dial timeout is reported as
// its own failure rather than the caller's cancellation, and that an entry with
// registration off records the detail.
func TestDialTimeoutIsNotCancellation(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = listener.Close() }()
	var mu sync.Mutex
	var conns []net.Conn
	t.Cleanup(func() {
		mu.Lock()
		defer mu.Unlock()
		for _, conn := range conns {
			_ = conn.Close()
		}
	})
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, conn)
			mu.Unlock()
		}
	}()

	addr, err := relayaddr.Canonical(listener.Addr().String())
	if err != nil {
		t.Fatalf("canonicalize %q: %v", listener.Addr(), err)
	}
	entry := config.RelayEntry{Name: "home", Address: addr, APIKey: "key-1"}
	settings := newFakeSettings(entry)
	c, clock, _ := newTestClient(t, settings, nil)

	ch := dialBegin(c, context.Background(), addr)
	clock.WaitPending(t, 1)
	clock.Advance(settings.DialTimeout())

	res := dialAwait(t, ch)
	if res.conn != nil {
		t.Error("Dial returned a connection after the dial timeout")
	}
	e := dialCheckError(t, res.err)
	if e.Reason != Unreachable {
		t.Errorf("reason = %v, want Unreachable", e.Reason)
	}
	if errors.Is(e.Cause, context.Canceled) {
		t.Errorf("cause = %v, want a timeout, not the caller's cancellation", e.Cause)
	}
	const failed = "the latest dial through this relay failed: relay unreachable"
	if got := statusOf(t, c, "home").Detail; !strings.HasPrefix(got, failed) {
		t.Errorf("detail = %q, want a prefix %q", got, failed)
	}
}

// TestDialCertificateAndAbsentListener checks the certificate and connection
// failures and that a failed certificate sends no ClientHello.
func TestDialCertificateAndAbsentListener(t *testing.T) {
	t.Run("certificate", func(t *testing.T) {
		relay := dialRelay(t)
		entry := dialEntryFor(relay, false)
		entry.Fingerprint = strings.Repeat("00", 32)
		c, _, _ := newTestClient(t, newFakeSettings(entry), func(o *Options) {
			o.RootCAs = relay.RootCAs()
		})
		conn, err := c.Dial(context.Background(), relay.Addr(), "target-id")
		if conn != nil {
			t.Error("Dial returned a connection with an unverifiable certificate")
		}
		if e := dialCheckError(t, err); e.Reason != CertificateUnverified {
			t.Errorf("reason = %v, want CertificateUnverified", e.Reason)
		}
		legs := relay.WaitLegs(t, 1)
		if legs[0].Kind != relaytest.KindNone || legs[0].APIKey != "" {
			t.Errorf("the relay recorded %+v, want no ClientHello and no key", legs[0])
		}
		if got := len(relay.Legs()); got != 1 {
			t.Errorf("the relay recorded %d connections, want 1", got)
		}
	})

	t.Run("absent listener", func(t *testing.T) {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		addr, err := relayaddr.Canonical(listener.Addr().String())
		_ = listener.Close()
		if err != nil {
			t.Fatalf("canonicalize %q: %v", listener.Addr(), err)
		}
		entry := config.RelayEntry{Name: "home", Address: addr, APIKey: "key-1"}
		c, _, _ := newTestClient(t, newFakeSettings(entry), nil)
		conn, err := c.Dial(context.Background(), addr, "target-id")
		if conn != nil {
			t.Error("Dial returned a connection with no listener")
		}
		if e := dialCheckError(t, err); e.Reason != Unreachable {
			t.Errorf("reason = %v, want Unreachable", e.Reason)
		}
	})
}

// TestDialReasonTextsDistinct checks that every reason's text differs.
func TestDialReasonTextsDistinct(t *testing.T) {
	const (
		relayAddr = "relay.example.net:17444"
		entryName = "home"
	)
	errorsByReason := map[string]*Error{
		"unreachable":           {Reason: Unreachable, Relay: relayAddr, Name: entryName, Cause: errors.New("boom")},
		"certificate":           {Reason: CertificateUnverified, Relay: relayAddr, Name: entryName, Cause: errors.New("bad certificate")},
		"key rejected":          {Reason: KeyRejected, Relay: relayAddr, Name: entryName},
		"no key":                {Reason: NoKey, Relay: relayAddr},
		"target not registered": {Reason: TargetNotRegistered, Relay: relayAddr, Name: entryName},
		"user limit":            {Reason: UserLimit, Relay: relayAddr, Name: entryName, RetryAfter: 30 * time.Second},
		"cannot join":           {Reason: CannotJoin, Relay: relayAddr, Name: entryName},
		"stopped after key":     {Reason: KeyRejected, Stopped: StoppedKeyRejected, Relay: relayAddr, Name: entryName},
		"stopped superseded":    {Reason: ReasonNone, Stopped: StoppedSuperseded, Relay: relayAddr, Name: entryName},
	}
	seen := make(map[string]string, len(errorsByReason))
	for name, e := range errorsByReason {
		text := e.Error()
		if other, ok := seen[text]; ok {
			t.Errorf("%s and %s share the text %q", name, other, text)
		}
		seen[text] = name
	}
}

// TestDialRefusalLog checks that a refusal the Broker cannot cause is logged
// with the relay's name and the enum name, without the API key.
func TestDialRefusalLog(t *testing.T) {
	relay := dialRelay(t)
	logger, buffer := newLogCapture()
	entry := dialEntryFor(relay, false)
	c, _, _ := newTestClient(t, newFakeSettings(entry), func(o *Options) {
		o.RootCAs = relay.RootCAs()
		o.Logger = logger
	})
	ch := dialBegin(c, context.Background(), relay.Addr())
	leg := relay.Next(t)
	if err := leg.Send(dialRefusedMessage(relaypb.RefuseReason_REFUSE_REASON_BAD_REQUEST, 0)); err != nil {
		t.Fatalf("send a refusal: %v", err)
	}
	res := dialAwait(t, ch)
	if e := dialCheckError(t, res.err); e.Reason != Unreachable {
		t.Fatalf("reason = %v, want Unreachable", e.Reason)
	}
	log := buffer.String()
	if !strings.Contains(log, "REFUSE_REASON_BAD_REQUEST") {
		t.Errorf("log %q does not name the refusal", log)
	}
	if !strings.Contains(log, "home") {
		t.Errorf("log %q does not name the relay", log)
	}
	if strings.Contains(log, "key-1") {
		t.Errorf("log %q carries the API key", log)
	}
}

// TestDialFailureFallback checks that dialFailure wraps an error that is not
// an *Error as Unreachable.
func TestDialFailureFallback(t *testing.T) {
	cause := errors.New("boom")
	e := dialFailure(cause)
	if e.Reason != Unreachable || !errors.Is(e.Cause, cause) {
		t.Errorf("dialFailure = %+v, want Unreachable with the cause", e)
	}
}
