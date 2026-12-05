//go:build peers_testenv

package relayserver

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/relayproto"
	"github.com/wangzw/peers/relayws"
)

// registrationCounts reads the held registration counts of two users.
func registrationCounts(srv *Server, first, second string) (int, int) {
	srv.ledger.mu.Lock()
	defer srv.ledger.mu.Unlock()
	return srv.ledger.held(first).registrations, srv.ledger.held(second).registrations
}

// onceCloser returns a function that closes ch at most once, so a test that
// fails while a hook is holding a handler still releases it before the server
// closes its connections.
func onceCloser(ch chan struct{}) func() {
	var once sync.Once
	return func() { once.Do(func() { close(ch) }) }
}

// asyncRegistration is the result of opening a registration stream.
type asyncRegistration struct {
	resp   *http.Response
	reader *bufio.Reader
	err    error
}

// openRegistrationAsync opens a registration stream in a goroutine. It is used
// when the registered write is held by a hook, so the caller cannot block on the
// response before releasing the hook.
func openRegistrationAsync(tsURL, key string, body []byte) <-chan asyncRegistration {
	ch := make(chan asyncRegistration, 1)
	go func() {
		req, err := http.NewRequest(http.MethodPost, tsURL+relayproto.PathRegistrations, bytes.NewReader(body))
		if err != nil {
			ch <- asyncRegistration{err: err}
			return
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "text/event-stream")
		req.Header.Set("Authorization", "Bearer "+key)
		resp, err := (&http.Client{}).Do(req)
		if err != nil {
			ch <- asyncRegistration{err: err}
			return
		}
		ch <- asyncRegistration{resp: resp, reader: bufio.NewReader(resp.Body)}
	}()
	return ch
}

// TestSupersessionCrossUserImmediateRelease holds the superseding user's
// registered write and checks that the old user's count is released and the new
// user's count taken while the write is held, not after the old stream ends.
func TestSupersessionCrossUserImmediateRelease(t *testing.T) {
	srv, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	defer func() { _ = srv.Shutdown(context.Background()) }()
	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 91)

	aliceBody := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), routingKey), f.rid)
	aliceResp, aliceReader := openRegistration(t, ts, routingKey, aliceBody)
	defer func() { _ = aliceResp.Body.Close() }()
	readSSEEvent(t, aliceReader, relayproto.EventRegistered)
	if a, _ := registrationCounts(srv, "alice", "bob"); a != 1 {
		t.Fatalf("alice registrations = %d before the takeover, want 1", a)
	}

	reached := make(chan struct{})
	allow := make(chan struct{})
	releaseAllow := onceCloser(allow)
	defer releaseAllow()
	restore := setRegisteredWriteTestHook(func() error {
		close(reached)
		<-allow
		return nil
	})
	defer restore()

	bobBody := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), bobKey), f.rid)
	bobCh := openRegistrationAsync(ts.URL, bobKey, bobBody)
	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		t.Fatal("the superseding registered write was not held")
	}
	if a, b := registrationCounts(srv, "alice", "bob"); a != 0 || b != 1 {
		t.Fatalf("during the takeover alice=%d bob=%d, want alice=0 bob=1", a, b)
	}

	releaseAllow()
	bob := <-bobCh
	if bob.err != nil {
		t.Fatalf("bob registration: %v", bob.err)
	}
	defer func() { _ = bob.resp.Body.Close() }()
	readSSEEvent(t, bob.reader, relayproto.EventRegistered)
	readSSEEvent(t, aliceReader, relayproto.EventSuperseded)
	if a, b := registrationCounts(srv, "alice", "bob"); a != 0 || b != 1 {
		t.Fatalf("after the takeover alice=%d bob=%d, want alice=0 bob=1", a, b)
	}
}

// TestSupersessionFailedWriteRestoresOldCount makes the superseding user's
// registered write fail after the old user's count was released, and checks that
// the rollback restores the old registration's count and releases the new one.
func TestSupersessionFailedWriteRestoresOldCount(t *testing.T) {
	srv, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	defer func() { _ = srv.Shutdown(context.Background()) }()
	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 92)

	aliceBody := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), routingKey), f.rid)
	aliceResp, aliceReader := openRegistration(t, ts, routingKey, aliceBody)
	defer func() { _ = aliceResp.Body.Close() }()
	readSSEEvent(t, aliceReader, relayproto.EventRegistered)

	reached := make(chan struct{})
	allow := make(chan struct{})
	releaseAllow := onceCloser(allow)
	defer releaseAllow()
	var failWrite bool
	restore := setRegisteredWriteTestHook(func() error {
		close(reached)
		<-allow
		if failWrite {
			return errors.New("forced registered write failure")
		}
		return nil
	})
	defer restore()

	bobBody := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), bobKey), f.rid)
	bobCh := openRegistrationAsync(ts.URL, bobKey, bobBody)
	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		t.Fatal("the superseding registered write was not held")
	}
	// The immediate release the failing write must roll back.
	if a, b := registrationCounts(srv, "alice", "bob"); a != 0 || b != 1 {
		t.Fatalf("during the takeover alice=%d bob=%d, want alice=0 bob=1", a, b)
	}

	failWrite = true
	releaseAllow()
	bob := <-bobCh
	if bob.err == nil && bob.resp != nil {
		// A failed write surfaces as an empty 200; the counts are what matter.
		_ = bob.resp.Body.Close()
	}

	waitFor(t, func() bool {
		a, b := registrationCounts(srv, "alice", "bob")
		return a == 1 && b == 0
	})
	if a, b := registrationCounts(srv, "alice", "bob"); a != 1 || b != 0 {
		t.Fatalf("after the failed write alice=%d bob=%d, want alice=1 bob=0", a, b)
	}
	srv.ledger.mu.Lock()
	live := srv.regsByRendezvous[f.rid]
	srv.ledger.mu.Unlock()
	if live == nil || live.user != "alice" {
		t.Fatalf("the restored registration is %+v, want alice's", live)
	}
}
