package broker

import (
	"context"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

func callerContextWith(c Caller) context.Context {
	return peer.NewContext(context.Background(), &peer.Peer{AuthInfo: &callerAuthInfo{caller: c}})
}

func agentCallerContext(t *testing.T, tb *testBroker, id AgentID) context.Context {
	t.Helper()
	snap, ok := tb.b.lookupAgent(id)
	if !ok {
		t.Fatalf("agent %q is not registered", id)
	}
	return callerContextWith(snap.Caller)
}

func admitDirectCopyLocalPair(t *testing.T, tb *testBroker, a, b *testAdapter, offerID string, size uint64) (outKey, inKey offerKey) {
	t.Helper()
	admitLocalPairSize(t, tb.b, a.id, b.id, a.uniqueAddress, b.uniqueAddress, offerID, size)
	outKey = offerKey{side: localOfferSide, sender: string(a.id), offerID: offerID, dir: outgoing}
	inKey = offerKey{side: localOfferSide, sender: string(a.id), offerID: offerID, dir: incoming}
	tb.b.offers.mu.Lock()
	if e := tb.b.offers.entries[outKey]; e != nil {
		e.directCopy = true
	}
	if e := tb.b.offers.entries[inKey]; e != nil {
		e.directCopy = true
	}
	tb.b.offers.mu.Unlock()
	return outKey, inKey
}

func TestReportFileProgressExtendsOfferAndPair(t *testing.T) {
	tb := newTransferBroker(t)
	a := registerAgentAs(t, tb, nil, "alice")
	b := registerAgentAs(t, tb, nil, "bob")
	const offerID = "11111111-2222-4333-8444-555555555601"
	const size = 1000
	outKey, inKey := admitDirectCopyLocalPair(t, tb, a, b, offerID, size)
	ctx := agentCallerContext(t, tb, b.id)
	now := tb.clock.Now().Add(10 * time.Second)
	tb.clock.Advance(10 * time.Second)

	resp, err := tb.b.ReportFileProgress(ctx, &localpb.ReportFileProgressRequest{
		AgentId:        string(b.id),
		OfferId:        offerID,
		VerifiedOffset: 512,
	})
	if err != nil || resp == nil {
		t.Fatalf("ReportFileProgress = %v, %v; want the empty answer", resp, err)
	}
	tb.b.offers.mu.Lock()
	for _, key := range []offerKey{outKey, inKey} {
		e := tb.b.offers.entries[key]
		if e == nil {
			tb.b.offers.mu.Unlock()
			t.Fatalf("entry %+v ended", key)
		}
		if !e.lastToReceiver.Equal(now) {
			t.Errorf("entry %+v progress = %v, want %v", key, e.lastToReceiver, now)
		}
	}
	if got := tb.b.offers.entries[inKey].directVerified; got != 512 {
		t.Errorf("directVerified = %d, want 512", got)
	}
	tb.b.offers.mu.Unlock()

	// A repeat at the same offset still extends progress; a lower offset or one
	// past the size is refused without changing it.
	tb.clock.Advance(time.Second)
	now = tb.clock.Now()
	if _, err := tb.b.ReportFileProgress(ctx, &localpb.ReportFileProgressRequest{AgentId: string(b.id), OfferId: offerID, VerifiedOffset: 512}); err != nil {
		t.Fatalf("repeated offset: %v", err)
	}
	for _, offset := range []uint64{256, size + 1} {
		if _, err := tb.b.ReportFileProgress(ctx, &localpb.ReportFileProgressRequest{AgentId: string(b.id), OfferId: offerID, VerifiedOffset: offset}); err == nil {
			t.Fatalf("offset %d accepted", offset)
		} else if detail := errorDetailOf(t, err); detail.GetCode() != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
			t.Fatalf("offset %d code = %v, want invalid_argument", offset, detail.GetCode())
		}
	}
	tb.b.offers.mu.Lock()
	if got := tb.b.offers.entries[inKey].directVerified; got != 512 {
		t.Errorf("directVerified after refusals = %d, want 512", got)
	}
	if got := tb.b.offers.entries[outKey].lastToReceiver; !got.Equal(now) {
		t.Errorf("outgoing progress = %v, want %v after the repeated report", got, now)
	}
	tb.b.offers.mu.Unlock()
}

func TestReportFileProgressRefusesWrongCallerAndOffer(t *testing.T) {
	tb := newTransferBroker(t)
	a := registerAgentAs(t, tb, nil, "alice")
	b := registerAgentAs(t, tb, nil, "bob")
	const offerID = "11111111-2222-4333-8444-555555555602"
	admitDirectCopyLocalPair(t, tb, a, b, offerID, 1000)
	ctxB := agentCallerContext(t, tb, b.id)
	ctxA := agentCallerContext(t, tb, a.id)
	snapB, _ := tb.b.lookupAgent(b.id)

	refused := func(name string, ctx context.Context, agentID, id string, want localpb.ErrorCode) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			_, err := tb.b.ReportFileProgress(ctx, &localpb.ReportFileProgressRequest{
				AgentId:        agentID,
				OfferId:        id,
				VerifiedOffset: 1,
			})
			if err == nil {
				t.Fatal("accepted")
			}
			if detail := errorDetailOf(t, err); detail.GetCode() != want {
				t.Fatalf("code = %v, want %v (%v)", detail.GetCode(), want, err)
			}
		})
	}
	refused("bad offer id", ctxB, string(b.id), "not-a-uuid", localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT)
	refused("unknown offer", ctxB, string(b.id), "11111111-2222-4333-8444-555555555699", localpb.ErrorCode_ERROR_CODE_REFUSED)
	refused("sender side reports", ctxA, string(a.id), offerID, localpb.ErrorCode_ERROR_CODE_REFUSED)
	otherUID := snapB.Caller
	otherUID.UID++
	refused("agent of another account", callerContextWith(otherUID), string(b.id), offerID, localpb.ErrorCode_ERROR_CODE_REFUSED)
	otherPID := snapB.Caller
	otherPID.PID++
	refused("agent held by another adapter", callerContextWith(otherPID), string(b.id), offerID, localpb.ErrorCode_ERROR_CODE_REFUSED)
	otherAgent := callerContextWith(snapB.Caller)
	refused("agent id of another agent", otherAgent, string(a.id), offerID, localpb.ErrorCode_ERROR_CODE_REFUSED)

	t.Run("offer without direct copy", func(t *testing.T) {
		plain := newTransferBroker(t)
		pa := registerAgentAs(t, plain, nil, "alice")
		pb := registerAgentAs(t, plain, nil, "bob")
		const plainID = "11111111-2222-4333-8444-555555555603"
		admitLocalPairSize(t, plain.b, pa.id, pb.id, pa.uniqueAddress, pb.uniqueAddress, plainID, 1000)
		_, err := plain.b.ReportFileProgress(agentCallerContext(t, plain, pb.id), &localpb.ReportFileProgressRequest{
			AgentId: string(pb.id), OfferId: plainID, VerifiedOffset: 1,
		})
		if err == nil || errorDetailOf(t, err).GetCode() != localpb.ErrorCode_ERROR_CODE_REFUSED {
			t.Fatalf("non-direct offer progress error = %v, want refused", err)
		}
	})
}

func TestReportFileProgressReturnsEndedStatus(t *testing.T) {
	const offerID = "11111111-2222-4333-8444-555555555604"
	req := func(agent AgentID) *localpb.ReportFileProgressRequest {
		return &localpb.ReportFileProgressRequest{AgentId: string(agent), OfferId: offerID, VerifiedOffset: 1}
	}
	t.Run("cancelled", func(t *testing.T) {
		tb := newTransferBroker(t)
		a := registerAgentAs(t, tb, nil, "alice")
		b := registerAgentAs(t, tb, nil, "bob")
		_, inKey := admitDirectCopyLocalPair(t, tb, a, b, offerID, 1000)
		endEntryCancelled(t, tb.b, inKey, tb.clock.Now())
		_, err := tb.b.ReportFileProgress(agentCallerContext(t, tb, b.id), req(b.id))
		if status.Code(err) != codes.Canceled {
			t.Fatalf("ended status = %v, want Canceled", err)
		}
	})
	t.Run("expired", func(t *testing.T) {
		tb := newTransferBroker(t)
		a := registerAgentAs(t, tb, nil, "alice")
		b := registerAgentAs(t, tb, nil, "bob")
		admitDirectCopyLocalPair(t, tb, a, b, offerID, 1000)
		tb.clock.Advance(6 * time.Minute)
		_, err := tb.b.ReportFileProgress(agentCallerContext(t, tb, b.id), req(b.id))
		if status.Code(err) != codes.DeadlineExceeded {
			t.Fatalf("ended status = %v, want DeadlineExceeded", err)
		}
	})
	t.Run("unregistered", func(t *testing.T) {
		tb := newTransferBroker(t)
		a := registerAgentAs(t, tb, nil, "alice")
		b := registerAgentAs(t, tb, nil, "bob")
		admitDirectCopyLocalPair(t, tb, a, b, offerID, 1000)
		ctx := agentCallerContext(t, tb, b.id)
		tb.b.offers.endAgent(b.id, tb.clock.Now())
		_, err := tb.b.ReportFileProgress(ctx, req(b.id))
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("ended status = %v, want Unavailable", err)
		}
		if detail := errorDetailOf(t, err); detail.GetCode() != localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST {
			t.Fatalf("detail code = %v, want connection_lost", detail.GetCode())
		}
	})
}

// TestReportFileProgressAfterRealUnregister checks that once the receiving
// agent's last registration ends and the Broker removes it from the agent
// table, an adapter that held that agent still gets the offer's ended status,
// while another account or another adapter is refused.
func TestReportFileProgressAfterRealUnregister(t *testing.T) {
	tb := newTransferBroker(t)
	a := registerAgentAs(t, tb, nil, "alice")
	b := registerAgentAs(t, tb, nil, "bob")
	const offerID = "11111111-2222-4333-8444-555555555605"
	admitDirectCopyLocalPair(t, tb, a, b, offerID, 1000)
	ctxB := agentCallerContext(t, tb, b.id)
	snapB, _ := tb.b.lookupAgent(b.id)

	b.cancel()
	deadline := time.Now().Add(2 * time.Second)
	for tb.b.agentInTable(b.id) {
		if time.Now().After(deadline) {
			t.Fatal("the agent did not leave the table after its registration ended")
		}
		time.Sleep(time.Millisecond)
	}
	// Wait for the unregister hook to end the offer entries so the tombstone
	// carries the ended status and the owner record.
	deadline = time.Now().Add(2 * time.Second)
	for {
		if _, ok := tb.b.offers.entryFor(b.id, offerID); !ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the unregistered agent's offer entry did not end")
		}
		time.Sleep(time.Millisecond)
	}

	req := &localpb.ReportFileProgressRequest{AgentId: string(b.id), OfferId: offerID, VerifiedOffset: 1}
	_, err := tb.b.ReportFileProgress(ctxB, req)
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("ended status after unregister = %v, want Unavailable", err)
	}
	if detail := errorDetailOf(t, err); detail.GetCode() != localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST {
		t.Fatalf("detail code = %v, want connection_lost", detail.GetCode())
	}

	otherAdapter := snapB.Caller
	otherAdapter.PID++
	if _, err := tb.b.ReportFileProgress(callerContextWith(otherAdapter), req); err == nil {
		t.Fatal("another adapter was answered after unregister")
	} else if detail := errorDetailOf(t, err); detail.GetCode() != localpb.ErrorCode_ERROR_CODE_REFUSED {
		t.Fatalf("another adapter error code = %v, want refused", detail.GetCode())
	}
	otherAccount := snapB.Caller
	otherAccount.UID++
	if _, err := tb.b.ReportFileProgress(callerContextWith(otherAccount), req); err == nil {
		t.Fatal("another account was answered after unregister")
	} else if detail := errorDetailOf(t, err); detail.GetCode() != localpb.ErrorCode_ERROR_CODE_REFUSED {
		t.Fatalf("another account error code = %v, want refused", detail.GetCode())
	}

	// A repeated report from the holder still gets the same ended status.
	if _, err := tb.b.ReportFileProgress(ctxB, req); status.Code(err) != codes.Unavailable {
		t.Fatalf("repeated ended status = %v, want Unavailable", err)
	}
}

// TestReportFileProgressSecondPIDReregister checks that another adapter of the
// same account that registers the same AgentID after the holder unregistered
// is refused, since it is not one of the recorded holders of the offer.
func TestReportFileProgressSecondPIDReregister(t *testing.T) {
	var nextPID atomic.Int32
	nextPID.Store(101)
	uid := uint32(os.Geteuid())
	tb := newTransferBroker(t, func(d *Deps) {
		d.ReadPeerCred = func(net.Conn) (Caller, error) {
			return Caller{UID: uid, PID: nextPID.Add(1) - 1}, nil
		}
	})
	a := registerAgentAs(t, tb, nil, "alice")
	b := registerAgentAs(t, tb, nil, "bob", withStableID("receiver-stable"))
	const offerID = "11111111-2222-4333-8444-555555555606"
	admitDirectCopyLocalPair(t, tb, a, b, offerID, 1000)
	snapB, _ := tb.b.lookupAgent(b.id)

	b.cancel()
	deadline := time.Now().Add(2 * time.Second)
	for tb.b.agentInTable(b.id) {
		if time.Now().After(deadline) {
			t.Fatal("the agent did not leave the table after its registration ended")
		}
		time.Sleep(time.Millisecond)
	}
	deadline = time.Now().Add(2 * time.Second)
	for {
		if _, ok := tb.b.offers.entryFor(b.id, offerID); !ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the unregistered agent's offer entry did not end")
		}
		time.Sleep(time.Millisecond)
	}

	p2Client := tb.newClient(t)
	p2 := registerAgentAs(t, tb, p2Client, "bob", withStableID("receiver-stable"))
	if p2.id != b.id {
		t.Fatalf("second adapter AgentID = %q, want the original %q", p2.id, b.id)
	}
	snapP2, ok := tb.b.lookupAgent(p2.id)
	if !ok {
		t.Fatal("the second adapter's registration is not in the agent table")
	}
	if snapP2.Caller.PID == snapB.Caller.PID {
		t.Fatalf("both adapters have PID %d, want distinct adapters", snapB.Caller.PID)
	}
	req := &localpb.ReportFileProgressRequest{AgentId: string(p2.id), OfferId: offerID, VerifiedOffset: 1}
	_, err := tb.b.ReportFileProgress(callerContextWith(snapP2.Caller), req)
	if err == nil {
		t.Fatal("the second adapter was answered for an offer its PID did not hold")
	}
	if detail := errorDetailOf(t, err); detail.GetCode() != localpb.ErrorCode_ERROR_CODE_REFUSED {
		t.Fatalf("second adapter error code = %v, want refused", detail.GetCode())
	}
}

// TestReportFileProgressOpenEntryHolder checks that an open direct-copy entry
// whose agent left the table answers only the recorded holder with the ended
// status and refuses another caller; the recorded holder's open progress path
// also keeps working.
func TestReportFileProgressOpenEntryHolder(t *testing.T) {
	f := newOfferTableFixture(t)
	const id = "11111111-2222-4333-8444-555555555607"
	in := f.localEntry(id, incoming, offerTestB, offerTestA)
	in.delivery = "channel"
	in.size = 100
	in.state = offerStateAccepted
	in.acceptedAt = f.now
	in.lastToReceiver = f.now
	in.directCopy = true
	if err := f.table.admit(in, f.now); err != nil {
		t.Fatalf("admit: %v", err)
	}
	f.table.noteRemovedHolder(offerTestB, agentHolder{UID: 1000, PIDs: []int32{101}})

	holder := Caller{UID: 1000, PID: 101}
	other := Caller{UID: 1000, PID: 102}
	err := f.table.reportProgressMissing(offerTestB, id, holder, f.now)
	if err == nil {
		t.Fatal("holder reportProgressMissing succeeded on an open entry")
	}
	if detail := errorDetailOf(t, err); detail.GetCode() != localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST {
		t.Fatalf("holder open-entry status code = %v, want connection_lost", detail.GetCode())
	}
	err = f.table.reportProgressMissing(offerTestB, id, other, f.now)
	if err == nil {
		t.Fatal("other caller reportProgressMissing succeeded")
	}
	if detail := errorDetailOf(t, err); detail.GetCode() != localpb.ErrorCode_ERROR_CODE_REFUSED {
		t.Fatalf("other caller open-entry error code = %v, want refused", detail.GetCode())
	}
	err = f.table.reportProgress(offerTestB, id, 50, other, f.now)
	if err == nil {
		t.Fatal("other caller reportProgress succeeded")
	}
	if detail := errorDetailOf(t, err); detail.GetCode() != localpb.ErrorCode_ERROR_CODE_REFUSED {
		t.Fatalf("other caller progress error code = %v, want refused", detail.GetCode())
	}
	f.table.mu.Lock()
	got := f.table.entries[in.key].directVerified
	f.table.mu.Unlock()
	if got != 0 {
		t.Fatalf("directVerified after refused progress = %d, want 0", got)
	}
	if err := f.table.reportProgress(offerTestB, id, 50, holder, f.now); err != nil {
		t.Fatalf("holder reportProgress: %v", err)
	}
	f.table.mu.Lock()
	got = f.table.entries[in.key].directVerified
	f.table.mu.Unlock()
	if got != 50 {
		t.Fatalf("directVerified after holder progress = %d, want 50", got)
	}
}
