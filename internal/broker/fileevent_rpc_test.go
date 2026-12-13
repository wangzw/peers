package broker

import (
	"context"
	"encoding/hex"
	"os"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/peer"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

const testReportOfferID = "11111111-2222-4333-8444-555555555551"

// admitAcceptedIncoming admits an accepted incoming entry for local and returns
// its key.
func admitAcceptedIncoming(t *testing.T, tb *testBroker, local AgentID, offerID string, side offerSide, other string) offerKey {
	t.Helper()
	now := tb.clock.Now()
	key := offerKey{side: side, sender: "peer [cccccc]@" + testFingerprint, offerID: offerID, dir: incoming}
	err := tb.b.offers.admit(offerEntry{
		key:            key,
		local:          local,
		localAddress:   string(local) + " [aaaaaa]@" + testFingerprint,
		account:        "bob",
		other:          other,
		delivery:       "inline",
		size:           1,
		state:          offerStateAccepted,
		offeredAt:      now,
		acceptedAt:     now,
		lastToReceiver: now,
		offersUntil:    now.Add(time.Hour),
	}, now)
	if err != nil {
		t.Fatalf("admit accepted entry: %v", err)
	}
	return key
}

// admitOtherEntry admits an entry in the given state and direction.
func admitOtherEntry(t *testing.T, tb *testBroker, local AgentID, offerID string, dir offerDir, state string) {
	t.Helper()
	now := tb.clock.Now()
	err := tb.b.offers.admit(offerEntry{
		key:          offerKey{side: offerSide(testFingerprint), sender: "peer", offerID: offerID, dir: dir},
		local:        local,
		localAddress: string(local) + " [aaaaaa]@" + testFingerprint,
		account:      "bob",
		other:        "peer-address",
		delivery:     "inline",
		size:         1,
		state:        state,
		offeredAt:    now,
		offersUntil:  now.Add(time.Hour),
	}, now)
	if err != nil {
		t.Fatalf("admit entry: %v", err)
	}
}

// reportContext returns a caller context and the caller's username.
func reportContext(t *testing.T, tb *testBroker) (context.Context, string) {
	t.Helper()
	return accessCallerContext(uint32(os.Geteuid()), statusCurrentUsername(t)), statusCurrentUsername(t)
}

func fileReportRequest(agent AgentID, kind localpb.AuditEventKind, offerID, detail string) *localpb.FileEventRequest {
	return &localpb.FileEventRequest{AgentId: string(agent), Kind: kind, OfferId: offerID, Detail: detail}
}

// TestReportFileSendAndWriteRefused checks the record of a local refusal: the
// agent as actor and account, the agent as target and the resolved path as
// detail.
func TestReportFileSendAndWriteRefused(t *testing.T) {
	tb := newTestBroker(t)
	state := tb.useFileSecurity()
	agent := registerAgentAs(t, tb, nil, "alpha")
	ctx, username := reportContext(t, tb)
	snap, _ := tb.b.lookupAgent(agent.id)

	for _, kind := range []localpb.AuditEventKind{
		localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_SEND_REFUSED,
		localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_WRITE_REFUSED,
	} {
		if _, err := tb.b.ReportFileEvent(ctx, fileReportRequest(agent.id, kind, "", "/home/u/secret")); err != nil {
			t.Fatalf("ReportFileEvent(%s): %v", kind, err)
		}
	}

	events := auditEventsOf(tb.cfg)
	if len(events) != 2 {
		t.Fatalf("audit events = %d, want 2", len(events))
	}
	for i, want := range []config.EventKind{config.EventFileSendRefused, config.EventFileWriteRefused} {
		ev := events[i]
		if ev.Event != want {
			t.Errorf("event %d kind = %s, want %s", i, ev.Event, want)
		}
		if ev.Actor != snap.UniqueAddress {
			t.Errorf("event %d actor = %q, want %q", i, ev.Actor, snap.UniqueAddress)
		}
		if ev.Account != username {
			t.Errorf("event %d account = %q, want %q", i, ev.Account, username)
		}
		if ev.Target == nil || ev.Target.Address != snap.UniqueAddress || ev.Target.Account != username {
			t.Errorf("event %d target = %+v, want %s (%s)", i, ev.Target, snap.UniqueAddress, username)
		}
		if ev.Peer != nil {
			t.Errorf("event %d carries a peer for a local refusal", i)
		}
		if ev.Detail != "/home/u/secret" {
			t.Errorf("event %d detail = %q, want the resolved path", i, ev.Detail)
		}
	}
	if count, _ := state.counter.count(true, ""); count != 2 {
		t.Errorf("count = %d, want 2", count)
	}
}

// TestReportFileTokenRejected checks that a token report is accepted only for
// an accepted incoming offer, once per offer and kind, with the peer from the
// table and no actor or account.
func TestReportFileTokenRejected(t *testing.T) {
	tb := newTestBroker(t)
	state := tb.useFileSecurity()
	agent := registerAgentAs(t, tb, nil, "alpha")
	ctx, username := reportContext(t, tb)
	snap, _ := tb.b.lookupAgent(agent.id)

	peerFP := fp(2)
	tb.b.deps.Pairing = &fakePairing{peers: []pairing.Peer{{Fingerprint: peerFP, Alias: "hostB"}}}
	side := offerSide(hex.EncodeToString(peerFP[:]))
	admitAcceptedIncoming(t, tb, agent.id, testReportOfferID, side, "peer-other")

	req := fileReportRequest(agent.id, localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED, testReportOfferID, "evil/path name")
	if _, err := tb.b.ReportFileEvent(ctx, req); err != nil {
		t.Fatalf("ReportFileEvent: %v", err)
	}
	if _, err := tb.b.ReportFileEvent(ctx, req); errorDetailOf(t, err).Code != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Fatalf("a second report for one offer and kind = %v, want invalid_argument", err)
	}

	mismatch := fileReportRequest(agent.id, localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH, testReportOfferID, "")
	if _, err := tb.b.ReportFileEvent(ctx, mismatch); err != nil {
		t.Fatalf("ReportFileEvent(content mismatch): %v", err)
	}

	events := auditEventsOf(tb.cfg)
	if len(events) != 2 {
		t.Fatalf("audit events = %d, want 2", len(events))
	}
	first := events[0]
	if first.Event != config.EventFileTokenRejected {
		t.Errorf("kind = %s, want file_token_rejected", first.Event)
	}
	if first.Actor != "" || first.Account != "" {
		t.Errorf("peer-triggered event carries actor %q and account %q, want both empty", first.Actor, first.Account)
	}
	if first.Target == nil || first.Target.Address != snap.UniqueAddress || first.Target.Account != username {
		t.Errorf("target = %+v, want %s (%s)", first.Target, snap.UniqueAddress, username)
	}
	if first.Peer == nil || first.Peer.Fingerprint != peerFP || first.Peer.Alias != "hostB" {
		t.Errorf("peer = %+v, want the Broker that made the offer", first.Peer)
	}
	if want := "token_rejected; offer " + testReportOfferID; first.Detail != want {
		t.Errorf("detail = %q, want %q", first.Detail, want)
	}
	if strings.Contains(first.Detail, "evil") {
		t.Errorf("detail = %q carries the request's detail", first.Detail)
	}
	if first.MergeKey != "token_rejected" {
		t.Errorf("MergeKey = %q, want token_rejected", first.MergeKey)
	}
	if count, _ := state.counter.count(true, ""); count != 2 {
		t.Errorf("count = %d, want 2", count)
	}
}

// TestReportFileLocalOfferHasNoPeer checks that a report for an offer between
// two local agents carries no peer.
func TestReportFileLocalOfferHasNoPeer(t *testing.T) {
	tb := newTestBroker(t)
	tb.useFileSecurity()
	agent := registerAgentAs(t, tb, nil, "alpha")
	ctx, _ := reportContext(t, tb)

	admitAcceptedIncoming(t, tb, agent.id, testReportOfferID, localOfferSide, "sender-address")
	if _, err := tb.b.ReportFileEvent(ctx, fileReportRequest(agent.id,
		localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH, testReportOfferID, "")); err != nil {
		t.Fatalf("ReportFileEvent: %v", err)
	}
	events := auditEventsOf(tb.cfg)
	if len(events) != 1 || events[0].Peer != nil {
		t.Fatalf("a local offer's event = %+v, want one with no peer", events)
	}
}

// TestReportFileRefusesUnknownAndWrongStateOffers checks that an offer the
// Broker never carried, an offered entry and an outgoing entry are refused.
func TestReportFileRefusesUnknownAndWrongStateOffers(t *testing.T) {
	tb := newTestBroker(t)
	tb.useFileSecurity()
	agent := registerAgentAs(t, tb, nil, "alpha")
	ctx, _ := reportContext(t, tb)

	expectInvalid := func(err error, what string) {
		t.Helper()
		if code := errorDetailOf(t, err).Code; code != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
			t.Errorf("%s = %v (code %v), want invalid_argument", what, err, code)
		}
	}

	_, err := tb.b.ReportFileEvent(ctx, fileReportRequest(agent.id,
		localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED, "99999999-9999-4999-8999-999999999999", ""))
	expectInvalid(err, "a report for an unknown offer")

	admitOtherEntry(t, tb, agent.id, "22222222-2222-4222-8222-222222222221", incoming, offerStateOffered)
	_, err = tb.b.ReportFileEvent(ctx, fileReportRequest(agent.id,
		localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED, "22222222-2222-4222-8222-222222222221", ""))
	expectInvalid(err, "a report for an offered entry")

	admitOtherEntry(t, tb, agent.id, "22222222-2222-4222-8222-222222222222", outgoing, offerStateAccepted)
	_, err = tb.b.ReportFileEvent(ctx, fileReportRequest(agent.id,
		localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED, "22222222-2222-4222-8222-222222222222", ""))
	expectInvalid(err, "a report for an outgoing entry")

	if events := auditEventsOf(tb.cfg); len(events) != 0 {
		t.Errorf("refused reports wrote %d audit events, want none", len(events))
	}
}

// TestReportFileRefusesOtherAccounts checks that another account's agent is
// answered not_registered and nothing is recorded.
func TestReportFileRefusesOtherAccounts(t *testing.T) {
	tb := newTestBroker(t)
	tb.useFileSecurity()
	agent := registerAgentAs(t, tb, nil, "alpha")
	tb.b.mu.Lock()
	tb.b.agents[agent.id].caller.UID = 4242
	tb.b.mu.Unlock()

	_, err := tb.b.ReportFileEvent(accessCallerContext(1000, "u"), fileReportRequest(agent.id,
		localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_SEND_REFUSED, "", "/x"))
	detail := errorDetailOf(t, err)
	if detail.Code != localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED {
		t.Errorf("code = %v, want NOT_REGISTERED", detail.Code)
	}
	if events := auditEventsOf(tb.cfg); len(events) != 0 {
		t.Errorf("a refused report wrote %d audit events", len(events))
	}
}

// TestReportFileValidation checks that an unknown kind and a detail over 1024
// bytes are refused and recorded nowhere.
func TestReportFileValidation(t *testing.T) {
	tb := newTestBroker(t)
	tb.useFileSecurity()
	agent := registerAgentAs(t, tb, nil, "alpha")
	ctx, _ := reportContext(t, tb)

	for _, kind := range []localpb.AuditEventKind{
		localpb.AuditEventKind_AUDIT_EVENT_KIND_UNSPECIFIED,
		localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TRANSFER_REFUSED,
		localpb.AuditEventKind_AUDIT_EVENT_KIND_LINK_UP,
	} {
		_, err := tb.b.ReportFileEvent(ctx, fileReportRequest(agent.id, kind, "", ""))
		if code := errorDetailOf(t, err).Code; code != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
			t.Errorf("a report of kind %s = %v (code %v), want invalid_argument", kind, err, code)
		}
	}
	_, err := tb.b.ReportFileEvent(ctx, fileReportRequest(agent.id,
		localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_SEND_REFUSED, "", strings.Repeat("a", 1025)))
	if code := errorDetailOf(t, err).Code; code != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Errorf("a 1025-byte detail = %v (code %v), want invalid_argument", err, code)
	}
	if _, err := tb.b.ReportFileEvent(ctx, fileReportRequest(agent.id,
		localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_SEND_REFUSED, "", strings.Repeat("a", 1024))); err != nil {
		t.Fatalf("a 1024-byte detail was refused: %v", err)
	}
	if events := auditEventsOf(tb.cfg); len(events) != 1 {
		t.Errorf("audit events = %d, want only the accepted report", len(events))
	}
}

// TestReportFileRateLimit checks the burst of ten reports, one regained after
// ten seconds on the Broker's clock, and that a refused report is not counted.
func TestReportFileRateLimit(t *testing.T) {
	tb := newTestBroker(t)
	state := tb.useFileSecurity()
	agent := registerAgentAs(t, tb, nil, "alpha")
	ctx, _ := reportContext(t, tb)
	req := fileReportRequest(agent.id, localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_WRITE_REFUSED, "", "/x")

	for i := 0; i < 10; i++ {
		if _, err := tb.b.ReportFileEvent(ctx, req); err != nil {
			t.Fatalf("report %d: %v", i+1, err)
		}
	}
	if _, err := tb.b.ReportFileEvent(ctx, req); errorDetailOf(t, err).Code != localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED {
		t.Fatalf("an eleventh report = %v, want quota_exceeded", err)
	}
	if count, _ := state.counter.count(true, ""); count != 10 {
		t.Errorf("count = %d, want 10", count)
	}

	tb.clock.Advance(10 * time.Second)
	if _, err := tb.b.ReportFileEvent(ctx, req); err != nil {
		t.Fatalf("the report after one refill: %v", err)
	}
	if _, err := tb.b.ReportFileEvent(ctx, req); errorDetailOf(t, err).Code != localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED {
		t.Fatalf("a second report after one refill = %v, want quota_exceeded", err)
	}
	if count, _ := state.counter.count(true, ""); count != 11 {
		t.Errorf("count = %d, want 11", count)
	}
}

// TestReportFileRateLimitPerConnection checks that two connections of one
// account have separate buckets, so exhausting one leaves the other free.
func TestReportFileRateLimitPerConnection(t *testing.T) {
	tb := newTestBroker(t)
	tb.useFileSecurity()
	agent := registerAgentAs(t, tb, nil, "alpha")
	uid := uint32(os.Geteuid())
	infoA := &callerAuthInfo{caller: Caller{UID: uid, Username: statusCurrentUsername(t)}}
	infoB := &callerAuthInfo{caller: Caller{UID: uid, Username: statusCurrentUsername(t)}}
	ctxA := peer.NewContext(context.Background(), &peer.Peer{AuthInfo: infoA})
	ctxB := peer.NewContext(context.Background(), &peer.Peer{AuthInfo: infoB})
	req := fileReportRequest(agent.id, localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_WRITE_REFUSED, "", "/x")

	for i := 0; i < 10; i++ {
		if _, err := tb.b.ReportFileEvent(ctxA, req); err != nil {
			t.Fatalf("connection A report %d: %v", i+1, err)
		}
	}
	if _, err := tb.b.ReportFileEvent(ctxA, req); errorDetailOf(t, err).Code != localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED {
		t.Fatalf("connection A's eleventh report = %v, want quota_exceeded", err)
	}
	if _, err := tb.b.ReportFileEvent(ctxB, req); err != nil {
		t.Fatalf("connection B's first report was refused although only A was exhausted: %v", err)
	}
}

// TestReportFileMalformedOfferID checks that a report naming an offer id that is
// not a UUID is refused and records nothing.
func TestReportFileMalformedOfferID(t *testing.T) {
	tb := newTestBroker(t)
	tb.useFileSecurity()
	agent := registerAgentAs(t, tb, nil, "alpha")
	ctx, _ := reportContext(t, tb)

	_, err := tb.b.ReportFileEvent(ctx, fileReportRequest(agent.id,
		localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED, "x y", ""))
	if code := errorDetailOf(t, err).Code; code != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Fatalf("a malformed offer id = %v (code %v), want invalid_argument", err, code)
	}
	if events := auditEventsOf(tb.cfg); len(events) != 0 {
		t.Errorf("a malformed offer id wrote %d audit events", len(events))
	}
}

// TestFileReportDetail checks that a report's detail names its reason and offer
// id, and a malformed offer id in fixed text rather than as received.
func TestFileReportDetail(t *testing.T) {
	if got := fileReportDetail("token_rejected", testReportOfferID); got != "token_rejected; offer "+testReportOfferID {
		t.Errorf("detail = %q, want the reason and offer id", got)
	}
	got := fileReportDetail("token_rejected", "x y")
	if want := "token_rejected; malformed offer id"; got != want {
		t.Errorf("detail = %q, want %q", got, want)
	}
	if strings.Contains(got, "x y") {
		t.Errorf("detail = %q carries the malformed offer id", got)
	}
}
