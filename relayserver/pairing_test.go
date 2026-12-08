package relayserver

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/pkg/relay/relayws"
)

// TestRevocationDuringPairingWriteClosesKeyInvalid holds the first 101 write of
// a pair, revokes the target's key while the write is held, and requires both
// data connections to close with 4002 once the write is released. The pair's
// cancel must exist from the moment it is paired, or the revocation cannot
// reach the connection that is being answered.
func TestRevocationDuringPairingWriteClosesKeyInvalid(t *testing.T) {
	env, gate := newGatedServeDialEnv(t)
	defer stopGatedServe(t, env, gate)
	regResp, reader, rid := env.register(t, 80)
	defer func() { _ = regResp.Body.Close() }()
	dialerToken, targetToken := env.dialAccept(t, reader, rid)

	gate.arm()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	results := startDataConns(ctx, env.addr, dialerToken, targetToken)
	select {
	case <-gate.blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("the pair's 101 was not held at the write")
	}

	revoked := newMemUsers()
	revoked.add(keyHash(routingKey), KeyInfo{User: "alice", KeyID: "abcd1234", State: KeyValid})
	revoked.add(keyHash(bobKey), KeyInfo{User: "bob", KeyID: "wxyz2345", State: KeyRevoked})
	finish := env.srv.SetUsers(revoked)
	finish()
	gate.releaseAll()

	first, second := <-results, <-results
	if first.err != nil || second.err != nil {
		t.Fatalf("data connections: %v, %v", first.err, second.err)
	}
	defer func() { _ = first.conn.Close() }()
	defer func() { _ = second.conn.Close() }()
	for i, conn := range []*relayws.Conn{first.conn, second.conn} {
		if code := readFrameUntilClose(t, conn); code != relayproto.CloseKeyInvalid {
			t.Fatalf("data connection %d closed with %d, want %d", i, code, relayproto.CloseKeyInvalid)
		}
	}
}

// TestShutdownDuringPairingWriteClosesRelayStopping holds the first 101 write of
// a pair, starts Shutdown while the write is held, and requires both data
// connections to close with 1001 once the write is released.
func TestShutdownDuringPairingWriteClosesRelayStopping(t *testing.T) {
	env, gate := newGatedServeDialEnv(t)
	defer func() {
		gate.releaseAll()
		select {
		case err := <-env.errCh:
			if err != nil && !errors.Is(err, http.ErrServerClosed) {
				t.Errorf("Serve returned %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("Serve did not return")
		}
	}()
	regResp, reader, rid := env.register(t, 81)
	defer func() { _ = regResp.Body.Close() }()
	dialerToken, targetToken := env.dialAccept(t, reader, rid)

	gate.arm()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	results := startDataConns(ctx, env.addr, dialerToken, targetToken)
	select {
	case <-gate.blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("the pair's 101 was not held at the write")
	}

	done := make(chan error, 1)
	go func() { done <- env.srv.Shutdown(context.Background()) }()
	gate.releaseAll()

	first, second := <-results, <-results
	if first.err != nil || second.err != nil {
		t.Fatalf("data connections: %v, %v", first.err, second.err)
	}
	defer func() { _ = first.conn.Close() }()
	defer func() { _ = second.conn.Close() }()
	for i, conn := range []*relayws.Conn{first.conn, second.conn} {
		if code := readFrameUntilClose(t, conn); code != relayproto.CloseRelayStopping {
			t.Fatalf("data connection %d closed with %d, want %d", i, code, relayproto.CloseRelayStopping)
		}
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Shutdown did not return")
	}
}
