//go:build !peers_testenv

package transfer

import (
	"context"
	"os"
	"path/filepath"
	"testing"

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

func TestResendInlineHookAbsentInRelease(t *testing.T) {
	t.Setenv("PEERS_TEST_FILE_RESEND_INLINE", "1")
	aLocal, _, _, _, dir, _ := completeInlineTransfer(t)

	contents := sendsOfKind(aLocal, "content")
	if len(contents) != 1 {
		t.Fatalf("content sends = %d, a release build must send the content once", len(contents))
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("reading the receiving directory: %v", err)
	}
	if len(entries) != 1 {
		t.Errorf("receiving directory holds %d entries, want one file", len(entries))
	}
}
