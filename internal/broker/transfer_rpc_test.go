package broker

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

const transferTestOffer = "6f1e6c1e-3f2a-4b8c-9d7e-1a2b3c4d5e6f"

func transferOpen(agentID, offerID, peer string) *localpb.TransferUp {
	return &localpb.TransferUp{Msg: &localpb.TransferUp_Open{Open: &localpb.TransferOpen{
		AgentId:     agentID,
		OfferId:     offerID,
		PeerAddress: peer,
	}}}
}

func transferRecord(b []byte) *localpb.TransferUp {
	return &localpb.TransferUp{Msg: &localpb.TransferUp_Record{Record: b}}
}

func sendTransferUp(t *testing.T, client localpb.LocalClient, up *localpb.TransferUp) localpb.Local_TransferClient {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	stream, err := client.Transfer(ctx)
	if err != nil {
		t.Fatalf("Transfer: %v", err)
	}
	if err := stream.Send(up); err != nil {
		t.Fatalf("send: %v", err)
	}
	return stream
}

func transferStreamEnd(t *testing.T, stream localpb.Local_TransferClient) *localpb.ErrorDetail {
	t.Helper()
	if _, err := stream.Recv(); err == nil {
		t.Fatal("the stream carried a message, want it to end")
	} else {
		return errorDetailOf(t, err)
	}
	return nil
}

func admitTransferEntry(t *testing.T, tb *testBroker, e offerEntry) {
	t.Helper()
	if err := tb.b.offers.admit(e, tb.clock.Now()); err != nil {
		t.Fatalf("admit: %v", err)
	}
}

func peerSide(b byte) offerSide {
	return offerSide(strings.Repeat(string([]byte{b}), 64))
}

func requireOneRefusal(t *testing.T, tb *testBroker) config.Event {
	t.Helper()
	events := auditsOf(tb.cfg, config.EventFileTransferRefused)
	if len(events) != 1 {
		t.Fatalf("file_transfer_refused records = %d, want 1: %+v", len(events), events)
	}
	return events[0]
}

// TestTransferRefusesRecordFirst checks that a stream whose first message is a
// record ends invalid_argument and is audited.
func TestTransferRefusesRecordFirst(t *testing.T) {
	tb := newTestBroker(t)
	stream := sendTransferUp(t, tb.client, transferRecord([]byte("start")))
	detail := transferStreamEnd(t, stream)
	if detail.Code != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Fatalf("code = %v, want invalid_argument", detail.Code)
	}
	ev := requireOneRefusal(t, tb)
	if ev.MergeKey != transferReasonInvalid {
		t.Errorf("MergeKey = %q, want %q", ev.MergeKey, transferReasonInvalid)
	}
	if !strings.Contains(ev.Detail, "open") {
		t.Errorf("Detail = %q, want it to name the missing open", ev.Detail)
	}
}

// TestTransferRefusesUnheldOffer checks that an offer the table does not hold
// ends refused, audited with the agent as actor and target.
func TestTransferRefusesUnheldOffer(t *testing.T) {
	tb := newTestBroker(t)
	a := registerAgentAs(t, tb, nil, "alice")
	stream := sendTransferUp(t, tb.client, transferOpen(string(a.id), transferTestOffer, a.uniqueAddress))
	detail := transferStreamEnd(t, stream)
	if detail.Code != localpb.ErrorCode_ERROR_CODE_REFUSED {
		t.Fatalf("code = %v, want refused", detail.Code)
	}
	ev := requireOneRefusal(t, tb)
	if ev.MergeKey != transferReasonRefused {
		t.Errorf("MergeKey = %q, want %q", ev.MergeKey, transferReasonRefused)
	}
	if ev.Actor != a.uniqueAddress {
		t.Errorf("Actor = %q, want %q", ev.Actor, a.uniqueAddress)
	}
	if ev.Target == nil || ev.Target.Address != a.uniqueAddress {
		t.Errorf("Target = %+v, want the agent's unique address", ev.Target)
	}
}

// TestTransferRefusesOfferedNotAccepted checks that an entry still offered does
// not serve a stream.
func TestTransferRefusesOfferedNotAccepted(t *testing.T) {
	tb := newTestBroker(t)
	a := registerAgentAs(t, tb, nil, "alice")
	now := tb.clock.Now()
	admitTransferEntry(t, tb, offerEntry{
		key:          offerKey{side: peerSide(0x11), sender: string(a.id), offerID: transferTestOffer, dir: incoming},
		local:        a.id,
		localAddress: a.uniqueAddress,
		accountKey:   1,
		other:        a.uniqueAddress,
		delivery:     "channel",
		size:         1,
		state:        offerStateOffered,
		offeredAt:    now,
		offersUntil:  now.Add(time.Hour),
	})
	stream := sendTransferUp(t, tb.client, transferOpen(string(a.id), transferTestOffer, a.uniqueAddress))
	detail := transferStreamEnd(t, stream)
	if detail.Code != localpb.ErrorCode_ERROR_CODE_REFUSED {
		t.Fatalf("code = %v, want refused", detail.Code)
	}
	if ev := requireOneRefusal(t, tb); ev.MergeKey != transferReasonRefused {
		t.Errorf("MergeKey = %q, want refused", ev.MergeKey)
	}
}

// TestTransferRefusesMalformedOfferID checks that a non-canonical offer id is a
// malformed message and ends invalid_argument, audited as such.
func TestTransferRefusesMalformedOfferID(t *testing.T) {
	tb := newTestBroker(t)
	a := registerAgentAs(t, tb, nil, "alice")
	stream := sendTransferUp(t, tb.client, transferOpen(string(a.id), "not-a-uuid", a.uniqueAddress))
	detail := transferStreamEnd(t, stream)
	if detail.Code != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Fatalf("code = %v, want invalid_argument", detail.Code)
	}
	ev := requireOneRefusal(t, tb)
	if ev.MergeKey != transferReasonInvalid {
		t.Errorf("MergeKey = %q, want %q", ev.MergeKey, transferReasonInvalid)
	}
	if !strings.Contains(ev.Detail, "malformed offer id") {
		t.Errorf("Detail = %q, want the malformed offer id text", ev.Detail)
	}
}

// TestTransferRefusesOtherAccountsAgent checks that an agent of another account
// is refused with the caller's account alone in the audit record.
func TestTransferRefusesOtherAccountsAgent(t *testing.T) {
	tb := newTestBroker(t)
	tb.b.mu.Lock()
	tb.b.agents["otheraccount"] = &agent{
		id:     "otheraccount",
		name:   "bob",
		ref:    "123456",
		caller: Caller{UID: uint32(os.Getuid()) + 1, PID: 1},
	}
	tb.b.mu.Unlock()

	stream := sendTransferUp(t, tb.client, transferOpen("otheraccount", transferTestOffer, "bob@peer"))
	detail := transferStreamEnd(t, stream)
	if detail.Code != localpb.ErrorCode_ERROR_CODE_REFUSED {
		t.Fatalf("code = %v, want refused", detail.Code)
	}
	ev := requireOneRefusal(t, tb)
	if ev.Actor != "" || ev.Target != nil {
		t.Errorf("actor = %q, target = %+v, want both empty", ev.Actor, ev.Target)
	}
	if ev.Account == "" {
		t.Error("Account is empty, want the caller's account")
	}
}

// TestTransferRefusesAnotherAdaptersStream checks that an accepted offer is
// still refused when another process holds the agent: the entry exists, but the
// caller is not the adapter that registered the agent.
func TestTransferRefusesAnotherAdaptersStream(t *testing.T) {
	tb := newTestBroker(t)
	a := registerAgentAs(t, tb, nil, "alice")
	peer := "bob@" + strings.Repeat("ab", 32)
	now := tb.clock.Now()
	admitTransferEntry(t, tb, offerEntry{
		key:            offerKey{side: peerSide(0x33), sender: string(a.id), offerID: transferTestOffer, dir: outgoing},
		local:          a.id,
		localAddress:   a.uniqueAddress,
		accountKey:     1,
		other:          peer,
		delivery:       "channel",
		size:           1,
		state:          offerStateAccepted,
		offeredAt:      now,
		acceptedAt:     now,
		lastToReceiver: now,
		offersUntil:    now.Add(time.Hour),
	})

	// The agent is now held by another process of the same account.
	other := int32(os.Getpid()) + 1
	tb.b.mu.Lock()
	held := tb.b.agents[a.id]
	held.caller.PID = other
	for _, reg := range held.regs {
		reg.caller.PID = other
	}
	tb.b.mu.Unlock()

	stream := sendTransferUp(t, tb.client, transferOpen(string(a.id), transferTestOffer, peer))
	detail := transferStreamEnd(t, stream)
	if detail.Code != localpb.ErrorCode_ERROR_CODE_REFUSED {
		t.Fatalf("code = %v, want refused", detail.Code)
	}
	ev := requireOneRefusal(t, tb)
	if ev.Actor != a.uniqueAddress {
		t.Errorf("Actor = %q, want the agent of the caller's account", ev.Actor)
	}
}

// TestTransferRefusesEmptyMessage checks that a TransferUp with neither an open
// nor a record ends invalid_argument.
func TestTransferRefusesEmptyMessage(t *testing.T) {
	tb := newTestBroker(t)
	stream := sendTransferUp(t, tb.client, &localpb.TransferUp{})
	detail := transferStreamEnd(t, stream)
	if detail.Code != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Fatalf("code = %v, want invalid_argument", detail.Code)
	}
}

// TestTransferRefusalMergeKeyIsTheReason checks that refusals of different
// offers carry the reason alone in MergeKey, so they merge.
func TestTransferRefusalMergeKeyIsTheReason(t *testing.T) {
	tb := newTestBroker(t)
	a := registerAgentAs(t, tb, nil, "alice")
	for _, id := range []string{transferTestOffer, "7a2b3c4d-5e6f-4a1b-8c9d-0e1f2a3b4c5d"} {
		stream := sendTransferUp(t, tb.client, transferOpen(string(a.id), id, a.uniqueAddress))
		transferStreamEnd(t, stream)
	}
	events := auditsOf(tb.cfg, config.EventFileTransferRefused)
	if len(events) != 2 {
		t.Fatalf("records = %d, want 2", len(events))
	}
	for _, ev := range events {
		if ev.MergeKey != transferReasonRefused {
			t.Errorf("MergeKey = %q, want the reason alone", ev.MergeKey)
		}
	}
}

// TestAcceptedOfferPassesTheTableCheck checks that an accepted entry between the
// agent and the peer it names clears the stream's check: the stream reaches the
// transfer body rather than ending refused.
func TestAcceptedOfferPassesTheTableCheck(t *testing.T) {
	tb := newTestBroker(t)
	a := registerAgentAs(t, tb, nil, "alice")
	peer := "bob@" + strings.Repeat("ab", 32)
	now := tb.clock.Now()
	admitTransferEntry(t, tb, offerEntry{
		key:            offerKey{side: peerSide(0x22), sender: string(a.id), offerID: transferTestOffer, dir: outgoing},
		local:          a.id,
		localAddress:   a.uniqueAddress,
		accountKey:     1,
		other:          peer,
		delivery:       "channel",
		size:           1,
		state:          offerStateAccepted,
		offeredAt:      now,
		acceptedAt:     now,
		lastToReceiver: now,
		offersUntil:    now.Add(time.Hour),
	})
	stream := sendTransferUp(t, tb.client, transferOpen(string(a.id), transferTestOffer, peer))
	detail := transferStreamEnd(t, stream)
	if detail.Code == localpb.ErrorCode_ERROR_CODE_REFUSED {
		t.Fatal("an accepted offer was refused")
	}
	if events := auditsOf(tb.cfg, config.EventFileTransferRefused); len(events) != 0 {
		t.Fatalf("an accepted stream wrote a refusal: %+v", events)
	}
}
