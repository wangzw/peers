package directory

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/directory/directorypb"
)

// TestFetchRequeuesANewerVersionAnnouncedWhileInFlight checks that a version
// announced while an older request for the same identifier is in flight is
// requested once more when that request ends, because the reply in flight
// predates the announcement.
func TestFetchRequeuesANewerVersionAnnouncedWhileInFlight(t *testing.T) {
	net := newFakeNet()
	b := newReconcileNode(t, net, 1)
	p := newReconcileNode(t, net, 2)

	net.Connect(p.fp, b.fp)
	net.Settle(t)

	requestKind := directorypb.KindRecordRequest
	peerEndpoint := net.Endpoint(p.fp)
	peerEndpoint.mu.Lock()
	serve := peerEndpoint.requestHandlers[requestKind]
	peerEndpoint.mu.Unlock()
	if serve == nil {
		t.Fatal("peer has no record request handler")
	}

	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	peerEndpoint.HandleRequest(requestKind, func(ctx context.Context, from Fingerprint, payload []byte) (uint32, []byte) {
		// The reply is taken when the request arrives; a later announcement
		// cannot change what this request carries.
		kind, reply := serve(ctx, from, payload)
		once.Do(func() { close(started) })
		<-release
		return kind, reply
	})

	v1 := reconcileCard(t, 200, 1, "hostX")
	reconcileInject(t, p, v1)
	b.d.handleRecordList(p.fp, reconcileListPayload(t, v1.recordVersion()))
	select {
	case <-started:
	case <-time.After(eventTimeout):
		t.Fatal("B never sent the record request")
	}

	v2 := reconcileCard(t, 200, 2, "hostX")
	reconcileInject(t, p, v2)
	b.d.handleRecordList(p.fp, reconcileListPayload(t, v2.recordVersion()))
	close(release)

	reconcileAwait(t, net, "B to request the newer version again", func() bool {
		return refetchRequestsFor(t, b.ep, p.fp, v1.id) >= 2
	})
}
