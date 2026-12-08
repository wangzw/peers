//go:build peers_testenv

package relayserver

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/pkg/relay/relayws"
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

// TestEndAcceptedDialPairedCancels checks that a dial that pairs between the
// finish snapshot and endAcceptedDial is cancelled with key_invalid instead of
// having its in-use reservation released.
func TestEndAcceptedDialPairedCancels(t *testing.T) {
	srv, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	defer func() { _ = srv.Shutdown(context.Background()) }()
	dialerToken, targetToken, dialID, cleanup := acceptedDial(t, srv, ts, 93)
	defer cleanup()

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

	// Pair both data connections while finish is paused after its snapshot.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	results := make(chan dataResult, 2)
	go func() { results <- openDataConn(ctx, ts, dialerToken) }()
	go func() { results <- openDataConn(ctx, ts, targetToken) }()
	waitFor(t, func() bool {
		srv.ledger.mu.Lock()
		d := srv.dials[dialID]
		paired := d != nil && d.paired
		srv.ledger.mu.Unlock()
		return paired
	})

	releaseAllow()
	select {
	case <-finishDone:
	case <-time.After(5 * time.Second):
		t.Fatal("finish did not return")
	}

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

// TestSupersessionWindowOldRegistrationEnds checks that a same-user takeover
// whose old registration ends while the new registered write is held leaves the
// user holding one count and the new registration live.
func TestSupersessionWindowOldRegistrationEnds(t *testing.T) {
	srv, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	defer func() { _ = srv.Shutdown(context.Background()) }()
	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 111)

	oldBody := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), routingKey), f.rid)
	oldResp, oldReader := openRegistration(t, ts, routingKey, oldBody)
	defer func() { _ = oldResp.Body.Close() }()
	readSSEEvent(t, oldReader, relayproto.EventRegistered)
	srv.ledger.mu.Lock()
	oldID := srv.regsByRendezvous[f.rid].id
	srv.ledger.mu.Unlock()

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

	newBody := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), routingKey), f.rid)
	newCh := openRegistrationAsync(ts.URL, routingKey, newBody)
	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		t.Fatal("the superseding registered write was not held")
	}

	// End the old registration inside the takeover window.
	_ = oldResp.Body.Close()
	waitFor(t, func() bool {
		srv.ledger.mu.Lock()
		defer srv.ledger.mu.Unlock()
		_, still := srv.regsByID[oldID]
		return !still
	})
	if held, _ := registrationCounts(srv, "alice", "bob"); held != 1 {
		t.Fatalf("alice registrations = %d after the old one ended, want 1", held)
	}

	releaseAllow()
	next := <-newCh
	if next.err != nil {
		t.Fatalf("new registration: %v", next.err)
	}
	defer func() { _ = next.resp.Body.Close() }()
	readSSEEvent(t, next.reader, relayproto.EventRegistered)
	if held, _ := registrationCounts(srv, "alice", "bob"); held != 1 {
		t.Fatalf("alice registrations = %d after the takeover, want 1", held)
	}
	srv.ledger.mu.Lock()
	live := srv.regsByRendezvous[f.rid]
	srv.ledger.mu.Unlock()
	if live == nil || live.stopped {
		t.Fatalf("the live registration is %+v, want the new one", live)
	}
}

// TestSupersessionChainFailedWriteEndsOrphanSameUser checks the same-user
// three-way chain: the middle registered write fails and the first registration
// is superseded, leaving one live registration and one count.
func TestSupersessionChainFailedWriteEndsOrphanSameUser(t *testing.T) {
	srv, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	defer func() { _ = srv.Shutdown(context.Background()) }()
	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 112)

	firstBody := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), routingKey), f.rid)
	firstResp, firstReader := openRegistration(t, ts, routingKey, firstBody)
	defer func() { _ = firstResp.Body.Close() }()
	readSSEEvent(t, firstReader, relayproto.EventRegistered)
	srv.ledger.mu.Lock()
	firstID := srv.regsByRendezvous[f.rid].id
	srv.ledger.mu.Unlock()

	var calls int32
	reached := make(chan struct{})
	allow := make(chan struct{})
	releaseAllow := onceCloser(allow)
	defer releaseAllow()
	restore := setRegisteredWriteTestHook(func() error {
		if atomic.AddInt32(&calls, 1) == 1 {
			close(reached)
			<-allow
			return errors.New("forced registered write failure")
		}
		return nil
	})
	defer restore()

	secondBody := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), routingKey), f.rid)
	secondCh := openRegistrationAsync(ts.URL, routingKey, secondBody)
	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		t.Fatal("the second registered write was not held")
	}

	thirdBody := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), routingKey), f.rid)
	third := <-openRegistrationAsync(ts.URL, routingKey, thirdBody)
	if third.err != nil {
		t.Fatalf("third registration: %v", third.err)
	}
	defer func() { _ = third.resp.Body.Close() }()
	readSSEEvent(t, third.reader, relayproto.EventRegistered)
	waitFor(t, func() bool {
		srv.ledger.mu.Lock()
		defer srv.ledger.mu.Unlock()
		reg := srv.regsByRendezvous[f.rid]
		return reg != nil && reg.id != firstID
	})

	releaseAllow()
	second := <-secondCh
	if second.err == nil && second.resp != nil {
		_ = second.resp.Body.Close()
	}
	readSSEEvent(t, firstReader, relayproto.EventSuperseded)
	waitFor(t, func() bool {
		srv.ledger.mu.Lock()
		defer srv.ledger.mu.Unlock()
		_, still := srv.regsByID[firstID]
		return !still
	})

	srv.ledger.mu.Lock()
	held := srv.ledger.held("alice").registrations
	live := 0
	for _, r := range srv.regsByID {
		if r.user == "alice" && !r.stopped {
			live++
		}
	}
	srv.ledger.mu.Unlock()
	if held != live || held != 1 {
		t.Fatalf("held registrations = %d for %d live, want 1", held, live)
	}
}
