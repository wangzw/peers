//go:build peers_testenv

package relayserver

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"
)

// TestDroppedRegistrationAnswersDialNoAnswer checks that a dial that reached a
// registration whose registered write then failed is answered no_answer and
// reported with close_reason no_answer, not queue_full.
func TestDroppedRegistrationAnswersDialNoAnswer(t *testing.T) {
	srv, ts, _, _, sink := newDialServer(t)
	defer ts.Close()
	defer func() { _ = srv.Shutdown(context.Background()) }()
	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 108)

	reached := make(chan struct{})
	allow := make(chan struct{})
	releaseAllow := onceCloser(allow)
	defer releaseAllow()
	restore := setRegisteredWriteTestHook(func() error {
		close(reached)
		<-allow
		return errors.New("forced registered write failure")
	})
	defer restore()

	body := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), bobKey), f.rid)
	bobCh := openRegistrationAsync(ts.URL, bobKey, body)
	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		t.Fatal("the registered write was not held")
	}

	dialCh := startDialPerforming(context.Background(), ts, routingKey, f.rid)
	waitFor(t, func() bool {
		srv.ledger.mu.Lock()
		defer srv.ledger.mu.Unlock()
		for _, d := range srv.dials {
			if d.rendezvousID == f.rid {
				return true
			}
		}
		return false
	})

	releaseAllow()
	bob := <-bobCh
	if bob.err == nil && bob.resp != nil {
		_ = bob.resp.Body.Close()
	}

	call := <-dialCh
	if call.status != http.StatusServiceUnavailable {
		t.Fatalf("dial status = %d: %s", call.status, call.body)
	}
	waitFor(t, func() bool { return sinkDialFailed(sink, "no_answer") })
	if sinkDialFailed(sink, "queue_full") {
		t.Fatal("the dropped registration's dial was reported queue_full")
	}
}
