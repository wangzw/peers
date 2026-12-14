package transfer

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// finishLocked adds one transfer in a terminal state and leaves it with the
// entry's ended time set by the engine's clock.
func finishLocked(e *Engine, id string, incoming bool, state State) {
	ent := &entry{offerID: id, incoming: incoming, size: 1}
	e.addLocked(ent)
	e.transitionLocked(ent, state, 0)
}

func TestFinishedTransferLeavesNoEarlierThanAnHour(t *testing.T) {
	clock := newFakeClock()
	e := NewEngine(EngineConfig{clock: clock})
	t.Cleanup(e.Close)

	e.mu.Lock()
	finishLocked(e, "11111111-1111-4111-8111-111111111111", true, StateCompleted)
	e.mu.Unlock()

	clock.advance(59 * time.Minute)
	if got := len(e.Transfers().Incoming); got != 1 {
		t.Fatalf("after 59 minutes the list holds %d finished transfers, want 1", got)
	}
	clock.advance(2 * time.Minute)
	if got := len(e.Transfers().Incoming); got != 0 {
		t.Errorf("after 61 minutes the list holds %d finished transfers, want none", got)
	}
}

func TestFinishedListKeepsNewestHundred(t *testing.T) {
	clock := newFakeClock()
	e := NewEngine(EngineConfig{clock: clock})
	t.Cleanup(e.Close)

	var first, last string
	e.mu.Lock()
	for i := 0; i < 101; i++ {
		id := randomUUID()
		if i == 0 {
			first = id
		}
		if i == 100 {
			last = id
		}
		finishLocked(e, id, i%2 == 0, StateCompleted)
	}
	e.mu.Unlock()

	got := e.Transfers()
	total := len(got.Incoming) + len(got.Outgoing)
	if total != 100 {
		t.Errorf("the list holds %d finished transfers, want 100", total)
	}
	seen := make(map[string]bool)
	for _, tr := range append(append([]Transfer(nil), got.Incoming...), got.Outgoing...) {
		seen[tr.OfferID] = true
	}
	if seen[first] {
		t.Errorf("the oldest finished transfer %s is still listed", first)
	}
	if !seen[last] {
		t.Errorf("the newest finished transfer %s is not listed", last)
	}
}

func TestActiveTransfersAreNeverPruned(t *testing.T) {
	clock := newFakeClock()
	e := NewEngine(EngineConfig{clock: clock})
	t.Cleanup(e.Close)

	e.mu.Lock()
	active := &entry{offerID: "22222222-2222-4222-8222-222222222222", incoming: true, size: 1, state: StateOffered}
	e.addLocked(active)
	e.mu.Unlock()

	clock.advance(2 * time.Hour)
	if got := len(e.Transfers().Incoming); got != 1 {
		t.Errorf("the list holds %d transfers, want the active one", got)
	}
}

func TestFinishedIDBlocksAnOfferOnlyWithinRetention(t *testing.T) {
	clock := newFakeClock()
	dir := filepath.Join(t.TempDir(), "inbox")
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return receivePolicy(dir), nil
	}}
	sink := newReportSink(1)
	e := NewEngine(EngineConfig{
		Local:        func() (localpb.LocalClient, string, bool) { return local, "b", true },
		AcceptOffers: true,
		clock:        clock,
		OnEvent:      sink.onEvent,
	})
	t.Cleanup(e.Close)

	offerID := "33333333-3333-4333-8333-333333333333"
	e.mu.Lock()
	finishLocked(e, offerID, true, StateCompleted)
	e.mu.Unlock()

	// Within the hour the id still names a listed transfer.
	if after := e.Dispatch(offerDelivery(makeOffer(offerID, 5, deliveryInline), true)); after != nil {
		after()
	}
	sends := local.recordedSends()
	if len(sends) != 1 {
		t.Fatalf("got %d sends, want one invalid_argument decline", len(sends))
	}
	if d := sends[0].GetFile().GetDecline(); d == nil || d.GetReason() != "invalid_argument" {
		t.Fatalf("answer = %+v, want an invalid_argument decline", sends[0].GetFile())
	}

	// Once the transfer left the list, the id is free again.
	clock.advance(61 * time.Minute)
	if got := len(e.Transfers().Incoming); got != 0 {
		t.Fatalf("the list still holds the finished transfer after 61 minutes")
	}
	if after := e.Dispatch(offerDelivery(makeOffer(offerID, 5, deliveryInline), true)); after != nil {
		after()
	}
	if ev := sink.next(t); ev.Kind != KindOffered {
		t.Fatalf("report = %v, want offered once the id is free", ev.Kind)
	}
}
