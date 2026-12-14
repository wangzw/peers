package broker

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/pairing"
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

// sendTransferUpTimeout starts a stream whose context ends after timeout, so a
// stream wrongly admitted does not wait for its partner forever.
func sendTransferUpTimeout(t *testing.T, client localpb.LocalClient, up *localpb.TransferUp, timeout time.Duration) localpb.Local_TransferClient {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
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

// fullUniqueAddress returns the unique address unique with this Broker's full
// fingerprint in place of the 12-digit prefix.
func fullUniqueAddress(t *testing.T, tb *testBroker, unique string) string {
	t.Helper()
	addr, err := ParseAddress(unique)
	if err != nil {
		t.Fatalf("ParseAddress(%q): %v", unique, err)
	}
	self, ok := tb.b.selfFingerprint()
	if !ok {
		t.Fatal("the test Broker has no fingerprint")
	}
	return FormatUniqueFull(addr.Name, addr.Ref, [32]byte(self))
}

// admitAcceptedLocalPair admits the two entries of an accepted local transfer,
// with the other side recorded in the full-fingerprint form.
func admitAcceptedLocalPair(t *testing.T, tb *testBroker, a, b *testAdapter) {
	t.Helper()
	now := tb.clock.Now()
	one := func(dir offerDir, local AgentID, localAddress, other string, paired AgentID) {
		admitTransferEntry(t, tb, offerEntry{
			key:            offerKey{side: localOfferSide, sender: string(a.id), offerID: transferTestOffer, dir: dir},
			local:          local,
			localAddress:   localAddress,
			accountKey:     1,
			other:          other,
			delivery:       "channel",
			size:           1,
			state:          offerStateAccepted,
			offeredAt:      now,
			acceptedAt:     now,
			lastToReceiver: now,
			offersUntil:    now.Add(time.Hour),
			pairedLocal:    paired,
		})
	}
	one(outgoing, a.id, a.uniqueAddress, fullUniqueAddress(t, tb, b.uniqueAddress), b.id)
	one(incoming, b.id, b.uniqueAddress, fullUniqueAddress(t, tb, a.uniqueAddress), a.id)
}

// joinTestTopic puts the given local agents in one shared topic so a send's to
// can see them.
func joinTestTopic(t *testing.T, tb *testBroker, ids ...AgentID) {
	t.Helper()
	for _, id := range ids {
		if err := tb.topics.Join(id, "file-transfer-test"); err != nil {
			t.Fatalf("Join(%s): %v", id, err)
		}
	}
}

// TestTransferResolvesPeerAddressLikeTo checks that peer_address takes the send
// path's to resolution: the 12-digit unique and display forms open the accepted
// transfer, while a bare name two agents share, a ref whose agent grew a longer
// ref, and an address naming another agent are refused and audited.
func TestTransferResolvesPeerAddressLikeTo(t *testing.T) {
	cases := []struct {
		name string
		peer func(a *testAdapter) string
	}{
		{"12-digit unique address", func(a *testAdapter) string { return a.uniqueAddress }},
		{"display address", func(a *testAdapter) string { return a.address }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tb := newTransferBroker(t, func(d *Deps) {
				d.Pairing = &fingerprintPairing{fakePairing: &fakePairing{}, fingerprint: fp(0x01)}
			})
			a := registerAgentAs(t, tb, nil, "alice")
			b := registerAgentAs(t, tb, nil, "bob")
			joinTestTopic(t, tb, a.id, b.id)
			admitAcceptedLocalPair(t, tb, a, b)

			aStream := sendTransferUp(t, tb.client, transferOpen(string(a.id), transferTestOffer, tc.peer(b)))
			bStream := sendTransferUp(t, tb.client, transferOpen(string(b.id), transferTestOffer, tc.peer(a)))
			if got := recvTransferOpened(t, aStream); got != localpb.TransferPath_TRANSFER_PATH_LOCAL {
				t.Fatalf("sender path = %v, want local", got)
			}
			if got := recvTransferOpened(t, bStream); got != localpb.TransferPath_TRANSFER_PATH_LOCAL {
				t.Fatalf("receiver path = %v, want local", got)
			}
		})
	}

	t.Run("another agent refused", func(t *testing.T) {
		tb := newTransferBroker(t, func(d *Deps) {
			d.Pairing = &fingerprintPairing{fakePairing: &fakePairing{}, fingerprint: fp(0x01)}
		})
		a := registerAgentAs(t, tb, nil, "alice")
		b := registerAgentAs(t, tb, nil, "bob")
		c := registerAgentAs(t, tb, nil, "carol")
		joinTestTopic(t, tb, a.id, b.id, c.id)
		admitAcceptedLocalPair(t, tb, a, b)

		stream := sendTransferUp(t, tb.client, transferOpen(string(a.id), transferTestOffer, c.address))
		detail := transferStreamEnd(t, stream)
		if detail.Code != localpb.ErrorCode_ERROR_CODE_REFUSED {
			t.Fatalf("code = %v, want refused", detail.Code)
		}
		ev := requireOneRefusal(t, tb)
		if ev.MergeKey != transferReasonRefused {
			t.Errorf("MergeKey = %q, want refused", ev.MergeKey)
		}
	})

	t.Run("bare name matching two agents refused", func(t *testing.T) {
		tb := newTransferBroker(t, func(d *Deps) {
			d.Pairing = &fingerprintPairing{fakePairing: &fakePairing{}, fingerprint: fp(0x01)}
		})
		a := registerAgentAs(t, tb, nil, "alice")
		first := registerAgentAs(t, tb, nil, "bob")
		second := registerAgentAs(t, tb, nil, "bob")
		joinTestTopic(t, tb, a.id, first.id, second.id)
		admitAcceptedLocalPair(t, tb, a, first)

		stream := sendTransferUpTimeout(t, tb.client, transferOpen(string(a.id), transferTestOffer, "bob@hostA"), 2*time.Second)
		detail := transferStreamEnd(t, stream)
		if detail.Code != localpb.ErrorCode_ERROR_CODE_REFUSED {
			t.Fatalf("code = %v, want refused", detail.Code)
		}
		ev := requireOneRefusal(t, tb)
		if ev.MergeKey != transferReasonRefused {
			t.Errorf("MergeKey = %q, want refused", ev.MergeKey)
		}
	})

	t.Run("ref grown on the newer agent refused", func(t *testing.T) {
		peerFP := fp(0x02)
		tb := newTransferBroker(t, func(d *Deps) {
			d.Pairing = &fingerprintPairing{
				fakePairing: &fakePairing{peers: []pairing.Peer{{Fingerprint: peerFP, Alias: "hostB"}}},
				fingerprint: fp(0x01),
			}
		})
		a := registerAgentAs(t, tb, nil, "alice")
		joinTestTopic(t, tb, a.id)
		tb.topics.SetRemote([32]byte(peerFP),
			[]Member{{Name: "bob", Ref: "a1b2c3e"}},
			map[string][]string{"bob": {"file-transfer-test"}})
		now := tb.clock.Now()
		admitTransferEntry(t, tb, offerEntry{
			key:            offerKey{side: offerSide(peerFP.String()), sender: string(a.id), offerID: transferTestOffer, dir: outgoing},
			local:          a.id,
			localAddress:   a.uniqueAddress,
			accountKey:     1,
			other:          FormatUniqueFull("bob", "a1b2c3", [32]byte(peerFP)),
			delivery:       "channel",
			size:           1,
			state:          offerStateAccepted,
			offeredAt:      now,
			acceptedAt:     now,
			lastToReceiver: now,
			offersUntil:    now.Add(time.Hour),
		})

		peerAddress := "bob [a1b2c3]@" + FingerprintPrefix([32]byte(peerFP))
		stream := sendTransferUpTimeout(t, tb.client, transferOpen(string(a.id), transferTestOffer, peerAddress), 2*time.Second)
		detail := transferStreamEnd(t, stream)
		if detail.Code != localpb.ErrorCode_ERROR_CODE_REFUSED {
			t.Fatalf("code = %v, want refused", detail.Code)
		}
		ev := requireOneRefusal(t, tb)
		if ev.MergeKey != transferReasonRefused {
			t.Errorf("MergeKey = %q, want refused", ev.MergeKey)
		}
		if want := "refused; offer " + transferTestOffer; ev.Detail != want {
			t.Errorf("audit detail = %q, want %q", ev.Detail, want)
		}
	})

	t.Run("old ref resolves the current agent when the entry records it", func(t *testing.T) {
		peerFP := fp(0x02)
		tb := newTestBroker(t, func(d *Deps) {
			d.Pairing = &fingerprintPairing{
				fakePairing: &fakePairing{peers: []pairing.Peer{{Fingerprint: peerFP, Alias: "hostB"}}},
				fingerprint: fp(0x01),
			}
		})
		a := registerAgentAs(t, tb, nil, "alice")
		joinTestTopic(t, tb, a.id)
		tb.topics.SetRemote([32]byte(peerFP),
			[]Member{{Name: "bob", Ref: "a1b2c3e"}},
			map[string][]string{"bob": {"file-transfer-test"}})
		now := tb.clock.Now()
		admitTransferEntry(t, tb, offerEntry{
			key:            offerKey{side: offerSide(peerFP.String()), sender: string(a.id), offerID: transferTestOffer, dir: outgoing},
			local:          a.id,
			localAddress:   a.uniqueAddress,
			accountKey:     1,
			other:          FormatUniqueFull("bob", "a1b2c3e", [32]byte(peerFP)),
			delivery:       "channel",
			size:           1,
			state:          offerStateAccepted,
			offeredAt:      now,
			acceptedAt:     now,
			lastToReceiver: now,
			offersUntil:    now.Add(time.Hour),
		})

		peerAddress := "bob [a1b2c3]@" + FingerprintPrefix([32]byte(peerFP))
		stream := sendTransferUpTimeout(t, tb.client, transferOpen(string(a.id), transferTestOffer, peerAddress), 2*time.Second)
		detail := transferStreamEnd(t, stream)
		if detail == nil || detail.GetCode() != localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE {
			t.Fatalf("detail = %v, want the peer body's peer_unreachable", detail)
		}
		if got, want := detail.GetMessage(), "no link to the other agent's Broker"; got != want {
			t.Fatalf("message = %q, want %q", got, want)
		}
		if events := auditsOf(tb.cfg, config.EventFileTransferRefused); len(events) != 0 {
			t.Fatalf("an accepted stream wrote a refusal: %+v", events)
		}
	})
}

// TestTransferRosterUnavailableIsPeerUnreachable checks that a peer address
// that cannot resolve because the peer's roster is not available ends the
// stream peer_unreachable without a refusal record: after the link's down time
// passed link.reconnect_grace and the retained roster was discarded, and on a
// reconnected link before RosterReady. Once the roster is ready the address
// resolves and the stream reaches the transfer body.
func TestTransferRosterUnavailableIsPeerUnreachable(t *testing.T) {
	peerFP := fp(0x07)
	tb := newTransferBroker(t, func(d *Deps) {
		d.Pairing = &fingerprintPairing{
			fakePairing: &fakePairing{peers: []pairing.Peer{{Fingerprint: peerFP, Alias: "hostB"}}},
			fingerprint: fp(0x01),
		}
	})
	a := registerAgentAs(t, tb, nil, "alice")
	joinTestTopic(t, tb, a.id)
	peer := FormatUniqueFull("bob", "bbbbbb", [32]byte(peerFP))
	now := tb.clock.Now()
	admitTransferEntry(t, tb, offerEntry{
		key:            offerKey{side: offerSide(peerFP.String()), sender: string(a.id), offerID: transferTestOffer, dir: outgoing},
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
	wantUnavailable := func(detail *localpb.ErrorDetail) {
		t.Helper()
		if detail == nil || detail.GetCode() != localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE {
			t.Fatalf("detail = %v, want peer_unreachable", detail)
		}
		if !strings.Contains(detail.GetMessage(), "roster") {
			t.Fatalf("message = %q, want it to name the unavailable roster", detail.GetMessage())
		}
	}

	// Link down past the grace period and the retained roster discarded.
	tb.topics.SetRemote([32]byte(peerFP), nil, nil)
	tb.topics.setRosterState(peerFP, nil, false)
	stream := sendTransferUpTimeout(t, tb.client, transferOpen(string(a.id), transferTestOffer, peer), 2*time.Second)
	wantUnavailable(transferStreamEnd(t, stream))

	// Reconnected, before the new link's RosterReady, even with a retained match.
	open := make(chan struct{})
	tb.topics.SetRemote([32]byte(peerFP),
		[]Member{{Name: "bob", Ref: "bbbbbb"}},
		map[string][]string{"bob": {"file-transfer-test"}})
	tb.topics.setRosterState(peerFP, open, true)
	stream = sendTransferUpTimeout(t, tb.client, transferOpen(string(a.id), transferTestOffer, peer), 2*time.Second)
	wantUnavailable(transferStreamEnd(t, stream))

	// Roster ready: the address resolves and the stream reaches the body.
	close(open)
	stream = sendTransferUpTimeout(t, tb.client, transferOpen(string(a.id), transferTestOffer, peer), 2*time.Second)
	detail := transferStreamEnd(t, stream)
	if detail == nil || detail.GetCode() != localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE ||
		detail.GetMessage() != "no link to the other agent's Broker" {
		t.Fatalf("detail after roster recovery = %v, want the transfer body's peer_unreachable", detail)
	}
	if events := auditsOf(tb.cfg, config.EventFileTransferRefused); len(events) != 0 {
		t.Fatalf("roster unavailability wrote refusals: %+v", events)
	}
}

// TestTransferRefusesRecordFirst checks that a stream whose first message is a
// record ends invalid_argument and is audited.
func TestTransferRefusesRecordFirst(t *testing.T) {
	tb := newTransferBroker(t)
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
	tb := newTransferBroker(t)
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
	tb := newTransferBroker(t)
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
	tb := newTransferBroker(t)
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
	tb := newTransferBroker(t)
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
	tb := newTransferBroker(t)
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
	tb := newTransferBroker(t)
	stream := sendTransferUp(t, tb.client, &localpb.TransferUp{})
	detail := transferStreamEnd(t, stream)
	if detail.Code != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Fatalf("code = %v, want invalid_argument", detail.Code)
	}
}

// TestTransferRefusalMergeKeyIsTheReason checks that refusals of different
// offers carry the reason alone in MergeKey, so they merge.
func TestTransferRefusalMergeKeyIsTheReason(t *testing.T) {
	tb := newTransferBroker(t)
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
	peerFP := fp(0x07)
	tb := newTransferBroker(t, func(d *Deps) {
		d.Pairing = &fakePairing{peers: []pairing.Peer{{Fingerprint: peerFP, Alias: "hostB"}}, fingerprint: fp(0x0a)}
	})
	a := registerAgentAs(t, tb, nil, "alice")
	peer := peerAddress(t, tb, peerFP, "bob", "bbbbbb")
	now := tb.clock.Now()
	admitTransferEntry(t, tb, offerEntry{
		key:            offerKey{side: offerSide(peerFP.String()), sender: string(a.id), offerID: transferTestOffer, dir: outgoing},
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
