package relayclient

import (
	"bytes"
	"context"
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/internal/testkit/linktest"
	"github.com/wangzw/peers/internal/testkit/relaytest"
)

// joinAcceptor collects the connections OnAccepted receives.
type joinAcceptor struct {
	conns chan net.Conn
}

func joinNewAcceptor() *joinAcceptor {
	return &joinAcceptor{conns: make(chan net.Conn, maxAcceptLegs+1)}
}

func (a *joinAcceptor) accept(conn net.Conn) { a.conns <- conn }

func (a *joinAcceptor) wait(t testing.TB) net.Conn {
	t.Helper()
	select {
	case conn := <-a.conns:
		return conn
	case <-time.After(10 * time.Second):
		t.Fatal("join: OnAccepted was not called")
		return nil
	}
}

func (a *joinAcceptor) none(t testing.TB) {
	t.Helper()
	select {
	case conn := <-a.conns:
		_ = conn.Close()
		t.Error("join: OnAccepted was called")
	default:
	}
}

func joinClient(t testing.TB, addr, apiKey string, roots *x509.CertPool, onAccepted func(net.Conn)) (*Client, *linktest.FakeClock) {
	t.Helper()
	c, clock, _ := newTestClient(t, newFakeSettings(relayEntry("home", addr, apiKey, true)), func(o *Options) {
		o.RootCAs = roots
		o.OnAccepted = onAccepted
	})
	return c, clock
}

func joinCurrent(t testing.TB, c *Client) (config.RelayEntry, uint64, context.Context) {
	t.Helper()
	e, gen, ctx, ok := c.current("home")
	if !ok {
		t.Fatal("join: no record named home")
	}
	return e, gen, ctx
}

// joinWaitAccepts waits until the record holds want accept legs.
func joinWaitAccepts(t testing.TB, c *Client, want int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		c.mu.Lock()
		got := -1
		for _, rec := range c.records {
			if rec.entry.Name == "home" {
				got = rec.accepts
				break
			}
		}
		c.mu.Unlock()
		if got == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("join: accept slots = %d, want %d", got, want)
		}
		time.Sleep(time.Millisecond)
	}
}

// joinWaitClosed reads from the relay side of a manual leg and fails unless the
// client closed it.
func joinWaitClosed(t testing.TB, leg *relaytest.Leg) {
	t.Helper()
	conn := leg.Conn()
	_ = conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	_, err := conn.Read(make([]byte, 1))
	if err == nil {
		t.Fatal("join: the accept leg carried data")
	}
	if ne, ok := err.(net.Error); ok && ne.Timeout() {
		t.Fatal("join: the accept leg was not closed")
	}
}

func joinJoinedMessage() *relaypb.ServerMessage {
	return &relaypb.ServerMessage{Message: &relaypb.ServerMessage_Joined{Joined: &relaypb.Joined{}}}
}

func joinRefusedMessage(reason relaypb.RefuseReason) *relaypb.ServerMessage {
	return &relaypb.ServerMessage{Message: &relaypb.ServerMessage_Refused{Refused: &relaypb.Refused{Reason: reason}}}
}

// TestJoinAnswerJoined checks the accept leg's key, join id and protocol
// version, and the joined connection OnAccepted receives.
func TestJoinAnswerJoined(t *testing.T) {
	relay := relaytest.New(t, relaytest.Options{Manual: true})
	acceptor := joinNewAcceptor()
	c, _ := joinClient(t, relay.Addr(), "join-key", relay.RootCAs(), acceptor.accept)
	e, gen, ctx := joinCurrent(t, c)
	joinID := []byte("0123456789abcdef")
	c.answerJoinOffer(e, gen, ctx, joinID)

	leg := relay.Next(t)
	hello := leg.Hello()
	if got := hello.GetApiKey(); got != "join-key" {
		t.Errorf("accept leg API key = %q, want %q", got, "join-key")
	}
	if got := hello.GetProtocolVersion(); got != relaypb.ProtocolVersion {
		t.Errorf("protocol version = %d, want %d", got, relaypb.ProtocolVersion)
	}
	accept := hello.GetAccept()
	if accept == nil {
		t.Fatalf("request = %v, want Accept", hello.GetRequest())
	}
	if !bytes.Equal(accept.GetJoinId(), joinID) {
		t.Errorf("join id = %x, want %x", accept.GetJoinId(), joinID)
	}

	if err := leg.Send(joinJoinedMessage()); err != nil {
		t.Fatalf("send Joined: %v", err)
	}
	conn := acceptor.wait(t)
	defer func() { _ = conn.Close() }()
	if got := conn.RemoteAddr().Network(); got != "relay" {
		t.Errorf("RemoteAddr().Network() = %q, want relay", got)
	}
	if got, want := conn.RemoteAddr().String(), "relay://"+relay.Addr(); got != want {
		t.Errorf("RemoteAddr().String() = %q, want %q", got, want)
	}

	fromRelay := []byte("from the relay")
	_ = conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	if _, err := leg.Conn().Write(fromRelay); err != nil {
		t.Fatalf("write from the relay: %v", err)
	}
	got := make([]byte, len(fromRelay))
	if _, err := io.ReadFull(conn, got); err != nil {
		t.Fatalf("read on the joined connection: %v", err)
	}
	if !bytes.Equal(got, fromRelay) {
		t.Errorf("read %q, want %q", got, fromRelay)
	}

	fromClient := []byte("from the client")
	_ = conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
	if _, err := conn.Write(fromClient); err != nil {
		t.Fatalf("write on the joined connection: %v", err)
	}
	_ = leg.Conn().SetReadDeadline(time.Now().Add(10 * time.Second))
	got = make([]byte, len(fromClient))
	if _, err := io.ReadFull(leg.Conn(), got); err != nil {
		t.Fatalf("read on the relay side: %v", err)
	}
	if !bytes.Equal(got, fromClient) {
		t.Errorf("relay read %q, want %q", got, fromClient)
	}
}

// TestJoinAcceptSlots checks that eight open accept legs block a ninth and that
// a freed slot accepts the next offer.
func TestJoinAcceptSlots(t *testing.T) {
	relay := relaytest.New(t, relaytest.Options{Manual: true})
	acceptor := joinNewAcceptor()
	c, _ := joinClient(t, relay.Addr(), "key", relay.RootCAs(), acceptor.accept)
	e, gen, ctx := joinCurrent(t, c)

	legs := make([]*relaytest.Leg, 0, maxAcceptLegs)
	for i := 0; i < maxAcceptLegs; i++ {
		c.answerJoinOffer(e, gen, ctx, []byte(fmt.Sprintf("%016d", i)))
		legs = append(legs, relay.Next(t))
	}
	if got := len(relay.Legs()); got != maxAcceptLegs {
		t.Fatalf("relay recorded %d legs, want %d", got, maxAcceptLegs)
	}

	c.answerJoinOffer(e, gen, ctx, []byte("0123456789abcdef"))
	if got := len(relay.Legs()); got != maxAcceptLegs {
		t.Errorf("a ninth offer reached the relay: %d legs, want %d", got, maxAcceptLegs)
	}

	if err := legs[0].Send(joinRefusedMessage(relaypb.RefuseReason_REFUSE_REASON_JOIN_EXPIRED)); err != nil {
		t.Fatalf("send JOIN_EXPIRED: %v", err)
	}
	joinWaitAccepts(t, c, maxAcceptLegs-1)

	c.answerJoinOffer(e, gen, ctx, []byte("fedcba9876543210"))
	next := relay.Next(t)
	accept := next.Hello().GetAccept()
	if accept == nil {
		t.Fatalf("request = %v, want Accept", next.Hello().GetRequest())
	}
	if got, want := accept.GetJoinId(), []byte("fedcba9876543210"); !bytes.Equal(got, want) {
		t.Errorf("join id = %x, want %x", got, want)
	}
}

// TestJoinAcceptFailures checks that a rejected key stops the record and that
// every other accept leg failure leaves the record unchanged.
func TestJoinAcceptFailures(t *testing.T) {
	const apiKey = "join-secret-key"
	joinID := []byte("0123456789abcdef")

	t.Run("key rejected stops the record", func(t *testing.T) {
		relay := relaytest.New(t, relaytest.Options{Manual: true})
		acceptor := joinNewAcceptor()
		c, _ := joinClient(t, relay.Addr(), apiKey, relay.RootCAs(), acceptor.accept)
		e, gen, ctx := joinCurrent(t, c)
		c.answerJoinOffer(e, gen, ctx, joinID)
		if err := relay.Next(t).Send(joinRefusedMessage(relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED)); err != nil {
			t.Fatalf("send KEY_REJECTED: %v", err)
		}
		joinWaitAccepts(t, c, 0)
		got := statusOf(t, c, "home")
		want := "relay rejected the API key; this relay is not used until its entry in the configuration file changes or the Broker restarts"
		if got.State != RegistrationFailed || got.Detail != want {
			t.Errorf("record = %+v, want registration failed with the key detail", got)
		}
		if strings.Contains(got.Detail, apiKey) {
			t.Error("detail carries the API key")
		}
		acceptor.none(t)
	})

	t.Run("join expired changes nothing", func(t *testing.T) {
		relay := relaytest.New(t, relaytest.Options{Manual: true})
		acceptor := joinNewAcceptor()
		c, _ := joinClient(t, relay.Addr(), apiKey, relay.RootCAs(), acceptor.accept)
		e, gen, ctx := joinCurrent(t, c)
		c.answerJoinOffer(e, gen, ctx, joinID)
		if err := relay.Next(t).Send(joinRefusedMessage(relaypb.RefuseReason_REFUSE_REASON_JOIN_EXPIRED)); err != nil {
			t.Fatalf("send JOIN_EXPIRED: %v", err)
		}
		joinWaitAccepts(t, c, 0)
		if got := statusOf(t, c, "home"); got.State != Registering || got.Detail != "" {
			t.Errorf("record = %+v, want registering with an empty detail", got)
		}
		acceptor.none(t)
	})

	t.Run("silence changes nothing", func(t *testing.T) {
		relay := relaytest.New(t, relaytest.Options{Manual: true})
		acceptor := joinNewAcceptor()
		c, clock := joinClient(t, relay.Addr(), apiKey, relay.RootCAs(), acceptor.accept)
		e, gen, ctx := joinCurrent(t, c)
		c.answerJoinOffer(e, gen, ctx, joinID)
		_ = relay.Next(t)
		clock.WaitPending(t, 1)
		clock.Advance(answerTimeout)
		joinWaitAccepts(t, c, 0)
		if got := statusOf(t, c, "home"); got.State != Registering || got.Detail != "" {
			t.Errorf("record = %+v, want registering with an empty detail", got)
		}
		acceptor.none(t)
	})

	t.Run("unreachable relay changes nothing", func(t *testing.T) {
		relay := relaytest.New(t, relaytest.Options{Manual: true})
		addr := relay.Addr()
		roots := relay.RootCAs()
		relay.Close()
		acceptor := joinNewAcceptor()
		c, _ := joinClient(t, addr, apiKey, roots, acceptor.accept)
		e, gen, ctx := joinCurrent(t, c)
		c.answerJoinOffer(e, gen, ctx, joinID)
		joinWaitAccepts(t, c, 0)
		if got := statusOf(t, c, "home"); got.State != Registering || got.Detail != "" {
			t.Errorf("record = %+v, want registering with an empty detail", got)
		}
		acceptor.none(t)
	})
}

// TestJoinAcceptCanceled checks that an open accept leg is closed without a
// handoff when its record is replaced, removed or stopped, or the client closes.
func TestJoinAcceptCanceled(t *testing.T) {
	joinID := []byte("0123456789abcdef")
	tests := []struct {
		name   string
		cancel func(t *testing.T, c *Client, gen uint64, addr string)
	}{
		{"replaced", func(t *testing.T, c *Client, gen uint64, addr string) {
			c.Reconfigure([]config.RelayEntry{relayEntry("home", addr, "key-2", true)})
		}},
		{"removed", func(t *testing.T, c *Client, gen uint64, addr string) {
			c.Reconfigure(nil)
		}},
		{"stopped", func(t *testing.T, c *Client, gen uint64, addr string) {
			c.stop("home", gen, StoppedKeyRejected)
		}},
		{"closed", func(t *testing.T, c *Client, gen uint64, addr string) {
			c.Close()
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			relay := relaytest.New(t, relaytest.Options{Manual: true})
			acceptor := joinNewAcceptor()
			c, _ := joinClient(t, relay.Addr(), "key", relay.RootCAs(), acceptor.accept)
			e, gen, ctx := joinCurrent(t, c)
			c.answerJoinOffer(e, gen, ctx, joinID)
			leg := relay.Next(t)
			tt.cancel(t, c, gen, relay.Addr())
			joinWaitClosed(t, leg)
			acceptor.none(t)
		})
	}
}

// TestJoinOnAcceptedCallsStates checks that OnAccepted may call States without
// deadlocking.
func TestJoinOnAcceptedCallsStates(t *testing.T) {
	relay := relaytest.New(t, relaytest.Options{Manual: true})
	accepted := make(chan net.Conn, 1)
	var client *Client
	client, _ = joinClient(t, relay.Addr(), "key", relay.RootCAs(), func(conn net.Conn) {
		client.States()
		accepted <- conn
	})
	e, gen, ctx := joinCurrent(t, client)
	client.answerJoinOffer(e, gen, ctx, []byte("0123456789abcdef"))
	if err := relay.Next(t).Send(joinJoinedMessage()); err != nil {
		t.Fatalf("send Joined: %v", err)
	}
	select {
	case conn := <-accepted:
		_ = conn.Close()
	case <-time.After(10 * time.Second):
		t.Fatal("join: OnAccepted calling States did not finish")
	}
}
