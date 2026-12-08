package relayserver

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// TestShutdownForceClosesStalledRegistration checks that a Shutdown whose
// context has already ended force-closes a registration stream that is stuck in
// a write because its client stopped reading. The stream's registered close
// function sets its write deadline, which cancellation alone does not do.
func TestShutdownForceClosesStalledRegistration(t *testing.T) {
	srv, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 106)
	body := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), bobKey), f.rid)

	raw, err := net.Dial("tcp", ts.Listener.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = raw.Close() }()
	if tcp, ok := raw.(*net.TCPConn); ok {
		_ = tcp.SetReadBuffer(2048)
	}
	if _, err := fmt.Fprintf(raw, "POST %s HTTP/1.1\r\nHost: relay.example\r\nAuthorization: Bearer %s\r\nContent-Type: application/json\r\nAccept: text/event-stream\r\nContent-Length: %d\r\n\r\n", relayproto.PathRegistrations, bobKey, len(body)); err != nil {
		t.Fatalf("write request: %v", err)
	}
	if _, err := raw.Write(body); err != nil {
		t.Fatalf("write body: %v", err)
	}
	// The client never reads the response.

	waitFor(t, func() bool {
		srv.ledger.mu.Lock()
		defer srv.ledger.mu.Unlock()
		return srv.regsByRendezvous[f.rid] != nil
	})
	srv.ledger.mu.Lock()
	reg := srv.regsByRendezvous[f.rid]
	srv.ledger.mu.Unlock()
	if reg == nil {
		t.Fatal("the registration is not installed")
	}

	// Fill the stream until the server's write to the unread socket blocks.
	payload := strings.Repeat("x", 4000)
	idle := time.Now()
	blocked := false
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); {
		if reg.send(streamEvent{name: relayproto.EventHeartbeat, data: payload}) {
			idle = time.Now()
		} else if time.Since(idle) > 300*time.Millisecond {
			blocked = true
			break
		}
		time.Sleep(time.Millisecond)
	}
	if !blocked {
		t.Fatal("the registration stream did not stall")
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	start := time.Now()
	err = srv.Shutdown(ctx)
	elapsed := time.Since(start)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Shutdown returned %v, want context.Canceled", err)
	}
	if elapsed >= 2*time.Second {
		t.Fatalf("Shutdown took %v, want well under the force-close grace", elapsed)
	}
	// The registration must have ended, not merely be abandoned by the client.
	select {
	case <-reg.done:
	default:
		t.Fatal("the registration stream did not end")
	}

	// The connection must be closed, so a read now reaches EOF or an error.
	_ = raw.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 4096)
	for {
		if _, rerr := raw.Read(buf); rerr != nil {
			break
		}
	}
}
