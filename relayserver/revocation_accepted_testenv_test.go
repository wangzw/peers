//go:build peers_testenv

package relayserver

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// TestDialAcceptedAfterFinishSnapshotIsEnded checks that a dial the target
// accepts after finish took its snapshot is still ended when a key it recorded
// is revoked, so its tokens cannot pair and forward.
func TestDialAcceptedAfterFinishSnapshotIsEnded(t *testing.T) {
	srv, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	defer func() { _ = srv.Shutdown(context.Background()) }()
	cfg := srv.config()
	target := newRegFixture(t, cfg.Address, 104)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	dialCh := startDialPerforming(context.Background(), ts, routingKey, target.rid)
	dialData := readSSEEvent(t, reader, relayproto.EventDial)
	event, err := relayproto.DecodeEvent(relayproto.EventDial, dialData)
	if err != nil {
		t.Fatalf("decode dial: %v", err)
	}
	dialID := event.(relayproto.Dial).DialID

	reached := make(chan struct{})
	allow := make(chan struct{})
	releaseAllow := onceCloser(allow)
	defer releaseAllow()
	restore := setAfterFinishSnapshotTestHook(func() {
		close(reached)
		<-allow
	})
	defer restore()

	revoked := newMemUsers()
	revoked.add(keyHash(routingKey), KeyInfo{User: "alice", KeyID: "abcd1234", State: KeyRevoked})
	revoked.add(keyHash(bobKey), KeyInfo{User: "bob", KeyID: "wxyz2345", State: KeyValid})
	finishDone := make(chan struct{})
	go func() {
		finish := srv.SetUsers(revoked)
		finish()
		close(finishDone)
	}()
	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		t.Fatal("finish did not reach the after-snapshot hook")
	}

	// The target accepts the waiting dial while finish is held after its
	// snapshot, so the dial is not in the accepted list finish collected.
	rec := doRequest(srv.Handler(), http.MethodPost, relayproto.PathDials+"/"+dialID+"/accept", bobKey, "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("accept status = %d: %s", rec.Code, rec.Body.String())
	}
	accept, err := relayproto.DecodeAcceptResponse(rec.Body.Bytes())
	if err != nil {
		t.Fatalf("decode accept: %v", err)
	}
	call := <-dialCh
	if call.status != http.StatusOK {
		t.Fatalf("dial status = %d: %s", call.status, call.body)
	}
	dialResp, err := relayproto.DecodeDialResponse(call.body)
	if err != nil {
		t.Fatalf("decode dial answer: %v", err)
	}

	releaseAllow()
	select {
	case <-finishDone:
	case <-time.After(5 * time.Second):
		t.Fatal("finish did not return")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for i, token := range []string{dialResp.Token, accept.Token} {
		result := openDataConn(ctx, ts, token)
		if result.err == nil {
			_ = result.conn.Close()
			t.Fatalf("data connection %d paired after the dial's key was revoked", i)
		}
		if result.resp == nil || result.resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("data connection %d status = %v, want 401", i, result.resp)
		}
		_ = result.resp.Body.Close()
	}
	if got := srv.Snapshot().RelayedConnections; got != 0 {
		t.Fatalf("RelayedConnections = %d, want 0", got)
	}
}
