//go:build peers_testenv

package broker

import (
	"context"
	"strings"
	"testing"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// TestOfferCheckHook checks that PEERS_TEST_NO_OFFER_CHECK turns the offer check
// off for offers delivered to local agents.
func TestOfferCheckHook(t *testing.T) {
	t.Setenv(testNoOfferCheckEnv, "1")
	if !skipOfferCheckToLocalAgents() {
		t.Fatal("skipOfferCheckToLocalAgents = false with the hook set")
	}
	t.Setenv(testNoOfferCheckEnv, "")
	if skipOfferCheckToLocalAgents() {
		t.Fatal("skipOfferCheckToLocalAgents = true without the hook")
	}
}

// TestOfferCheckHookAtDelivery checks the hook where it is read: an offer that
// fails the check reaches the adapter with the hook set, while a malformed
// non-offer is still refused.
func TestOfferCheckHookAtDelivery(t *testing.T) {
	f, target, hand, audit := newFileReceiveFixture(t)
	senderID := "222222" + strings.Repeat("0", 58)
	sender := remoteMember{Name: "sender", Ref: "222222"}

	t.Setenv(testNoOfferCheckEnv, "1")
	bad := fullOffer("11111111-2222-4333-8444-555555555551")
	bad.GetOffer().Name = "a/b"
	bad.GetOffer().Path = "/x/a/b"
	frame := f.fileDeliverFrame(t, sender, senderID, target, bad, receiveMsgID)
	if detail, err := decodeDeliverResult(f.d.handleDeliver(context.Background(), f.peer, frame)); detail != nil || err != nil {
		t.Fatalf("request with the hook set = %v %v, want delivered", detail, err)
	}
	if len(hand.FileCalls()) != 1 {
		t.Fatalf("the adapter took %d offers with the hook set, want 1", len(hand.FileCalls()))
	}

	// Every other check stays: a decline with a 4097-byte note is still refused.
	decline := &localpb.FileMessage{OfferId: "11111111-2222-4333-8444-555555555552", Kind: &localpb.FileMessage_Decline{Decline: &localpb.FileDecline{
		Reason: "declined", Note: strings.Repeat("n", 4097),
	}}}
	frame = f.fileDeliverFrame(t, sender, senderID, target, decline, "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a7c")
	detail, _ := decodeDeliverResult(f.d.handleDeliver(context.Background(), f.peer, frame))
	if detail == nil || detail.GetCode() != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Fatalf("a malformed decline with the hook set = %v, want invalid_argument", detail)
	}
	if len(hand.FileCalls()) != 1 {
		t.Fatalf("the adapter took a malformed decline")
	}
	if len(audit.Events()) != 1 {
		t.Fatalf("audit events = %d, want 1 for the malformed decline", len(audit.Events()))
	}

	// Without the hook the same malformed offer is refused.
	t.Setenv(testNoOfferCheckEnv, "")
	bad2 := fullOffer("11111111-2222-4333-8444-555555555553")
	bad2.GetOffer().Name = "a/b"
	bad2.GetOffer().Path = "/x/a/b"
	frame = f.fileDeliverFrame(t, sender, senderID, target, bad2, "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a7d")
	detail, _ = decodeDeliverResult(f.d.handleDeliver(context.Background(), f.peer, frame))
	if detail == nil || detail.GetCode() != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Fatalf("a malformed offer without the hook = %v, want invalid_argument", detail)
	}
}
