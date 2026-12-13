package peers

import (
	"context"
	"testing"
)

// TestFileEventKindValuesAndWords checks each kind's value and lowercase word,
// and that zero and an undefined value still render.
func TestFileEventKindValuesAndWords(t *testing.T) {
	cases := []struct {
		kind FileEventKind
		word string
	}{
		{FileOffered, "offered"},
		{FileOfferSent, "offer_sent"},
		{FileAccepted, "accepted"},
		{FileDeclined, "declined"},
		{FileReceived, "received"},
		{FileCompleted, "completed"},
		{FileFailed, "failed"},
		{FileCancelled, "cancelled"},
		{FileExpired, "expired"},
	}
	for i, tc := range cases {
		if got, want := int(tc.kind), i+1; got != want {
			t.Errorf("%s value = %d, want %d", tc.word, got, want)
		}
		if got := tc.kind.String(); got != tc.word {
			t.Errorf("%d.String() = %q, want %q", int(tc.kind), got, tc.word)
		}
	}
	if got := FileEventKind(0).String(); got != "unknown" {
		t.Errorf("zero kind renders as %q, want %q", got, "unknown")
	}
	if got := FileEventKind(99).String(); got != "99" {
		t.Errorf("undefined kind renders as %q, want %q", got, "99")
	}
}

// TestTransferStateValuesAndWords checks each state's value and lowercase word,
// and that zero and an undefined value still render.
func TestTransferStateValuesAndWords(t *testing.T) {
	cases := []struct {
		state TransferState
		word  string
	}{
		{TransferHashing, "hashing"},
		{TransferOffered, "offered"},
		{TransferAccepted, "accepted"},
		{TransferTransferring, "transferring"},
		{TransferCompleted, "completed"},
		{TransferFailed, "failed"},
		{TransferDeclined, "declined"},
		{TransferCancelled, "cancelled"},
		{TransferExpired, "expired"},
	}
	for i, tc := range cases {
		if got, want := int(tc.state), i+1; got != want {
			t.Errorf("%s value = %d, want %d", tc.word, got, want)
		}
		if got := tc.state.String(); got != tc.word {
			t.Errorf("%d.String() = %q, want %q", int(tc.state), got, tc.word)
		}
	}
	if got := TransferState(0).String(); got != "unknown" {
		t.Errorf("zero state renders as %q, want %q", got, "unknown")
	}
	if got := TransferState(99).String(); got != "99" {
		t.Errorf("undefined state renders as %q, want %q", got, "99")
	}
}

// TestFileTransferTypesShape checks that the declared types carry the members
// the contract fixes.
func TestFileTransferTypesShape(t *testing.T) {
	var _ FileHandler = fileHandlerFunc(nil)
	offer := FileOffer{OfferID: "id", Delivery: "inline", Size: 3, State: TransferHashing}
	if offer.OfferID != "id" || offer.Delivery != "inline" || offer.Size != 3 || offer.State != TransferHashing {
		t.Fatalf("FileOffer members = %+v", offer)
	}
	tr := Transfer{
		OfferID: "id", Peer: "p", Name: "n", SHA256: "s", Reason: "r", LocalPath: "/l",
		Incoming: true, Size: 1, Bytes: 1, State: TransferCompleted, SecurityWarning: true,
	}
	if tr.OfferID != "id" || tr.Peer != "p" || tr.Name != "n" || tr.SHA256 != "s" ||
		tr.Reason != "r" || tr.LocalPath != "/l" || !tr.Incoming || tr.Size != 1 ||
		tr.Bytes != 1 || tr.State != TransferCompleted || !tr.SecurityWarning {
		t.Fatalf("Transfer members = %+v", tr)
	}
	list := TransferList{Incoming: []Transfer{tr}, Outgoing: nil}
	if len(list.Incoming) != 1 || list.Outgoing != nil {
		t.Fatalf("TransferList members = %+v", list)
	}
}

type fileHandlerFunc func(context.Context, FileEvent)

func (f fileHandlerFunc) HandleFile(ctx context.Context, e FileEvent) {
	if f != nil {
		f(ctx, e)
	}
}
