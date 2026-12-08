package broker

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"

	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/pairing"
)

const rpcTestMsgID = "8d7c6b5a-4f3e-4d2c-9b1a-0f9e8d7c6b5a"

func newRPCDelivery(agents localAgents, topics visibility, peers peerTable, settings settingsSource) *delivery {
	return newDelivery(deliveryDeps{
		Agents:   agents,
		Topics:   topics,
		Peers:    peers,
		Link:     newWaitLink(),
		Settings: settings,
		Log:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		NewID:    func() string { return rpcTestMsgID },
	})
}

func emptyDeliveryPeerTable() *deliveryPeers {
	return &deliveryPeers{
		aliases:   make(map[string]peerID),
		roles:     make(map[peerID]pairing.Role),
		effective: make(map[peerID]string),
		self:      fakenetPeer(7),
		selfAlias: "hostA",
	}
}

func emptyDeliveryTopics() *deliveryTopics {
	return &deliveryTopics{
		local:  make(map[string][]string),
		remote: make(map[peerID][]deliveryRemoteEntry),
	}
}

// TestSendRPCErrorDetails checks that an unknown alias is reported as not_found through exactly one ErrorDetail with no originating fingerprint.
func TestSendRPCErrorDetails(t *testing.T) {
	tb := newTestBroker(t, func(d *Deps) {
		d.Delivery = newRPCDelivery(newFakeAgents(), emptyDeliveryTopics(), emptyDeliveryPeerTable(),
			newFakeSettings(defaultSendSettings(), "hostA"))
	})
	caller := registerAgentAs(t, tb, nil, "api-worker")

	_, err := tb.client.Send(context.Background(), &localpb.SendRequest{
		AgentId:   string(caller.id),
		ToAddress: "nobody@unknown",
		Message:   "hello",
	})
	detail := wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_NOT_FOUND)
	if got := len(status.Convert(err).Details()); got != 1 {
		t.Fatalf("status carries %d details, want exactly 1", got)
	}
	if len(detail.GetOriginatingBrokerFingerprint()) != 0 {
		t.Fatalf("originating fingerprint = %x, want empty for a local error", detail.GetOriginatingBrokerFingerprint())
	}
}

// TestSendRPCUnregistered checks that a call from an unregistered agent is refused with not_registered.
func TestSendRPCUnregistered(t *testing.T) {
	tb := newTestBroker(t)

	_, err := tb.client.Send(context.Background(), &localpb.SendRequest{
		AgentId:   "not-a-registered-agent",
		ToAddress: "someone@hostA",
		Message:   "hello",
	})
	wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED)
}

// TestSendRPCWithoutDelivery checks that a Broker without delivery assembled reports internal instead of panicking.
func TestSendRPCWithoutDelivery(t *testing.T) {
	tb := newTestBroker(t)
	caller := registerAgentAs(t, tb, nil, "api-worker")

	_, err := tb.client.Send(context.Background(), &localpb.SendRequest{
		AgentId:   string(caller.id),
		ToAddress: "someone@hostA",
		Message:   "hello",
	})
	wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_INTERNAL)
}

// TestSendRPCLocalEndToEnd checks that the Send RPC reaches the target registration through the real agent table and topic adapters.
func TestSendRPCLocalEndToEnd(t *testing.T) {
	var adapter *agentTableAdapter
	tb := newTestBroker(t, func(d *Deps) {
		adapter = &agentTableAdapter{}
		d.Delivery = newRPCDelivery(adapter, topicVisibility{d.Topics}, emptyDeliveryPeerTable(),
			newFakeSettings(defaultSendSettings(), "hostA"))
	})
	adapter.setBroker(tb.b)

	caller := registerAgentAs(t, tb, nil, "api-worker")
	target := registerAgentAs(t, tb, nil, "frontend")
	joinSameTopic(t, tb, string(caller.id), string(target.id))

	resp, err := tb.client.Send(context.Background(), &localpb.SendRequest{
		AgentId:   string(caller.id),
		ToAddress: target.address,
		Message:   "hello from the rpc",
	})
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	if resp == nil {
		t.Fatal("Send returned a nil response")
	}

	delivery := target.waitDelivery(eventTimeout)
	if delivery.GetMessageId() != rpcTestMsgID {
		t.Fatalf("delivery message_id = %q, want %q", delivery.GetMessageId(), rpcTestMsgID)
	}
	if delivery.GetSender() != "api-worker@hostA#070000000000" {
		t.Fatalf("delivery sender = %q, want %q", delivery.GetSender(), "api-worker@hostA#070000000000")
	}
	if !bytes.Contains([]byte(delivery.GetText()), []byte("hello from the rpc")) {
		t.Fatalf("delivery text %q does not carry the message", delivery.GetText())
	}
}

// TestSendRPCRemotePeerError checks that the peer's origin fingerprint is carried back to the caller unchanged.
func TestSendRPCRemotePeerError(t *testing.T) {
	peer := fp(9)
	var d *delivery
	tb := newTestBroker(t, func(deps *Deps) {
		peers := emptyDeliveryPeerTable()
		peers.aliases["hostB"] = peer
		peers.roles[peer] = pairing.RoleDialer
		peers.effective[peer] = "hostB"
		d = newRPCDelivery(newFakeAgents(), emptyDeliveryTopics(), peers,
			newFakeSettings(defaultSendSettings(), "hostA"))
		deps.Delivery = d
	})
	caller := registerAgentAs(t, tb, nil, "api-worker")

	d.toPeer = func(context.Context, peerSend) error {
		return &Error{
			Code:    localpb.ErrorCode_ERROR_CODE_INBOX_UNWRITABLE,
			Message: "Not sent: the target session did not accept the message",
			Origin:  append([]byte(nil), peer[:]...),
		}
	}

	_, err := tb.client.Send(context.Background(), &localpb.SendRequest{
		AgentId:   string(caller.id),
		ToAddress: "frontend@hostB",
		Message:   "hello",
	})
	detail := wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_INBOX_UNWRITABLE)
	if !bytes.Equal(detail.GetOriginatingBrokerFingerprint(), peer[:]) {
		t.Fatalf("originating fingerprint = %x, want %x", detail.GetOriginatingBrokerFingerprint(), peer[:])
	}
}

// TestPeerUnreachableReasonOnlyForAcceptor checks that only an acceptor-side
// peer_unreachable gains the local-only degraded reason.
func TestPeerUnreachableReasonOnlyForAcceptor(t *testing.T) {
	b := degradedTestBroker(t)
	newUnreachable := func() error {
		return notSent(localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE,
			"Broker %s has been unreachable since 2026-01-02T03:04:05Z; latest reason: none of its addresses could be reached", "hostA.peer")
	}
	usePeers := func(role pairing.Role, known bool) {
		var peers []pairing.Peer
		if known {
			peers = []pairing.Peer{{Alias: "hostA.peer", Fingerprint: fp(7), Role: role}}
		}
		b.deps.Pairing = &fingerprintPairing{fakePairing: &fakePairing{peers: peers}, fingerprint: fp(1)}
		b.deps.Delivery = &delivery{deps: deliveryDeps{Peers: fakeSendPeers{alias: "hostA.peer", role: role, known: known}}}
	}

	reason := "listen address :17443 is unavailable: address already in use"
	b.setDegraded(&localpb.DegradedState{
		Level:  localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY,
		Reason: reason,
	})

	usePeers(pairing.RoleAcceptor, true)
	if got := b.decoratePeerUnreachable(newUnreachable(), "a1@hostA.peer").Error(); !strings.HasSuffix(got, reason) {
		t.Fatalf("acceptor error %q does not end with the degraded reason %q", got, reason)
	}

	usePeers(pairing.RoleDialer, true)
	if got := b.decoratePeerUnreachable(newUnreachable(), "a1@hostA.peer").Error(); strings.Contains(got, reason) {
		t.Fatalf("dialer error gained the acceptor's degraded reason: %q", got)
	}

	usePeers(pairing.RoleAcceptor, false)
	if got := b.decoratePeerUnreachable(newUnreachable(), "a1@hostA.peer").Error(); strings.Contains(got, reason) {
		t.Fatalf("unknown alias gained the degraded reason: %q", got)
	}
	b.deps.Delivery = nil
	if got := b.decoratePeerUnreachable(newUnreachable(), "a1@hostA.peer").Error(); strings.Contains(got, reason) {
		t.Fatalf("no peer table gained the degraded reason: %q", got)
	}

	usePeers(pairing.RoleAcceptor, true)
	b.setDegraded(nil)
	if got := b.decoratePeerUnreachable(newUnreachable(), "a1@hostA.peer").Error(); strings.Contains(got, reason) {
		t.Fatalf("normal run altered the error: %q", got)
	}
	b.setDegraded(&localpb.DegradedState{
		Level:  localpb.DegradedLevel_DEGRADED_LEVEL_DIAGNOSTICS_ONLY,
		Reason: reason,
	})
	if got := b.decoratePeerUnreachable(newUnreachable(), "a1@hostA.peer").Error(); strings.Contains(got, reason) {
		t.Fatalf("diagnostics-only run altered the error: %q", got)
	}

	b.setDegraded(&localpb.DegradedState{
		Level:  localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY,
		Reason: reason,
	})
	notFound := notSent(localpb.ErrorCode_ERROR_CODE_NOT_FOUND, "no Broker is known")
	if got := b.decoratePeerUnreachable(notFound, "a1@hostA.peer").Error(); strings.Contains(got, reason) {
		t.Fatalf("not_found gained the degraded reason: %q", got)
	}
}

type fakeSendPeers struct {
	alias string
	role  pairing.Role
	known bool
}

func (f fakeSendPeers) Alias(peerID) (string, bool) { return f.alias, f.known }

func (f fakeSendPeers) Role(peerID) pairing.Role { return f.role }
