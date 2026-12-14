//go:build peers_testenv

package transfer

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// completeInlineTransfer runs one inline transfer between two engines and
// leaves the sender's transfer completed.
func completeInlineTransfer(t *testing.T) (aLocal, bLocal *fakeLocal, aSink, bSink *reportSink, dir, offerID string) {
	t.Helper()
	dir = filepath.Join(t.TempDir(), "inbox")
	aSink = newReportSink(4)
	bSink = newReportSink(2)
	aLocal = &fakeLocal{}
	bLocal = &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return receivePolicy(dir), nil
	}}
	aEng := NewEngine(EngineConfig{Local: func() (localpb.LocalClient, string, bool) { return aLocal, "a", true }, OnEvent: aSink.onEvent})
	bEng := NewEngine(EngineConfig{Local: func() (localpb.LocalClient, string, bool) { return bLocal, "b", true }, AcceptOffers: true, OnEvent: bSink.onEvent})
	t.Cleanup(aEng.Close)
	t.Cleanup(bEng.Close)
	const bAddr = "bob [bb]@" + testFingerprint
	aLocal.setSend(routeFunc(bEng, bAddr, true))
	bLocal.setSend(routeFunc(aEng, "alice@"+testFingerprint, true))

	path := writeFile(t, 64)
	offer, err := aEng.SendFile(context.Background(), bAddr, path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	aSink.next(t) // offer_sent
	bSink.next(t) // offered
	if _, err := bEng.AcceptFile(context.Background(), offer.OfferID); err != nil {
		t.Fatalf("AcceptFile: %v", err)
	}
	aSink.next(t) // accepted
	aSink.next(t) // completed
	bSink.next(t) // received
	return aLocal, bLocal, aSink, bSink, dir, offer.OfferID
}

func TestResendInlineHookSendsContentAgain(t *testing.T) {
	t.Setenv("PEERS_TEST_FILE_RESEND_INLINE", "1")
	aLocal, bLocal, _, _, dir, _ := completeInlineTransfer(t)

	deadline := time.Now().Add(3 * time.Second)
	for len(sendsOfKind(aLocal, "content")) < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("content sends = %d, want the transfer's content and the hook's resend", len(sendsOfKind(aLocal, "content")))
		}
		time.Sleep(time.Millisecond)
	}
	contents := sendsOfKind(aLocal, "content")
	if len(contents) != 2 {
		t.Fatalf("content sends = %d, want 2", len(contents))
	}
	if contents[0].GetMessageId() != contents[1].GetMessageId() {
		t.Errorf("the hook used message id %q, want the content's original %q", contents[1].GetMessageId(), contents[0].GetMessageId())
	}
	if got := len(bLocal.recordedReports()); got != 0 {
		t.Errorf("the repeated content made %d FileEvent reports, want none", got)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("reading the receiving directory: %v", err)
	}
	if len(entries) != 1 {
		t.Errorf("receiving directory holds %d entries, want one file", len(entries))
	}
}

func TestResendInlineHookSendIsBounded(t *testing.T) {
	t.Setenv("PEERS_TEST_FILE_RESEND_INLINE", "1")
	dir := filepath.Join(t.TempDir(), "inbox")
	aSink := newReportSink(4)
	bSink := newReportSink(2)
	aLocal := &fakeLocal{}
	bLocal := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return receivePolicy(dir), nil
	}}
	aEng := NewEngine(EngineConfig{Local: func() (localpb.LocalClient, string, bool) { return aLocal, "a", true }, OnEvent: aSink.onEvent})
	bEng := NewEngine(EngineConfig{Local: func() (localpb.LocalClient, string, bool) { return bLocal, "b", true }, AcceptOffers: true, OnEvent: bSink.onEvent})
	t.Cleanup(bEng.Close)
	const bAddr = "bob [bb]@" + testFingerprint
	route := routeFunc(bEng, bAddr, true)
	var mu sync.Mutex
	contents := 0
	aLocal.setSendCtx(func(ctx context.Context, req *localpb.SendRequest) error {
		if req.GetFile().GetContent() != nil {
			mu.Lock()
			contents++
			n := contents
			mu.Unlock()
			if n == 2 {
				<-ctx.Done()
				return ctx.Err()
			}
		}
		return route(req)
	})
	bLocal.setSend(routeFunc(aEng, "alice@"+testFingerprint, true))

	path := writeFile(t, 16)
	offer, err := aEng.SendFile(context.Background(), bAddr, path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	aSink.next(t) // offer_sent
	bSink.next(t) // offered
	accepted := make(chan error, 1)
	go func() {
		_, err := bEng.AcceptFile(context.Background(), offer.OfferID)
		accepted <- err
	}()
	select {
	case err := <-accepted:
		if err != nil {
			t.Fatalf("AcceptFile: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("AcceptFile waited on the blocked hook send")
	}
	start := time.Now()
	aEng.Close()
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Errorf("Close took %v with a blocked hook send", elapsed)
	}
}
