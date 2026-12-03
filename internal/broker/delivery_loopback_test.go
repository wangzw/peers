package broker

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/deliverpb"
	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/runlog"
)

type loopbackFixture struct {
	t        *testing.T
	link     *loopbackLink
	sender   *delivery
	receiver *delivery
	caller   agentView
	target   agentView
	hand     *scriptedHandoff
}

func loopbackSettings(alias string) *fakeSettings {
	return newFakeSettings(sendSettings{
		RequestTimeout: 3 * time.Second,
		LinkBackoff:    5 * time.Millisecond,
		InboxBackoff:   5 * time.Millisecond,
		InboxTimeout:   2 * time.Second,
		DedupeWindow:   time.Minute,
		LinkRetries:    3,
		InboxRetries:   2,
	}, alias)
}

func quietLogger() *slog.Logger {
	var level slog.LevelVar
	return runlog.NewLogger(&bytes.Buffer{}, &level)
}

func newLoopbackFixture(t *testing.T) *loopbackFixture {
	t.Helper()

	senderID, receiverID := fakenetPeer(1), fakenetPeer(2)
	link := newLoopbackLink(t, senderID)

	caller := handTestAgent("api-worker", "caller-1", uint32(os.Geteuid()), nil)
	hand := newScriptedHandoff(handWritten)
	target := handTestAgent("frontend", "target-1", uint32(os.Geteuid()), hand)

	senderTopics := &deliveryTopics{
		local: map[string][]string{caller.ID: {"t1"}},
		remote: map[peerID][]deliveryRemoteEntry{
			receiverID: {{Member: remoteMember{Name: target.Name, Ref: target.Ref}, Topics: []string{"t1"}}},
		},
	}
	senderPeers := &deliveryPeers{
		aliases:   map[string]peerID{"hostB": receiverID},
		roles:     map[peerID]pairing.Role{receiverID: pairing.RoleDialer},
		effective: map[peerID]string{receiverID: "hostB"},
	}
	sender := newDelivery(deliveryDeps{
		Agents:   newFakeAgents(caller),
		Topics:   senderTopics,
		Peers:    senderPeers,
		Link:     link,
		Settings: loopbackSettings("hostA"),
		Log:      quietLogger(),
	})

	receiverAgents := newFakeAgents(target)
	receiverAgents.rereadErr = map[string]error{target.ID: nil}
	receiverTopics := &deliveryTopics{
		local: map[string][]string{target.ID: {"t1"}},
		remote: map[peerID][]deliveryRemoteEntry{
			senderID: {{Member: remoteMember{Name: caller.Name, Ref: caller.Ref}, Topics: []string{"t1"}}},
		},
	}
	receiverPeers := &deliveryPeers{
		aliases:   make(map[string]peerID),
		roles:     map[peerID]pairing.Role{senderID: pairing.RoleAcceptor},
		effective: map[peerID]string{senderID: "hostA"},
	}
	receiver := newDelivery(deliveryDeps{
		Agents:   receiverAgents,
		Topics:   receiverTopics,
		Peers:    receiverPeers,
		Link:     link,
		Settings: loopbackSettings("hostB"),
		Log:      quietLogger(),
	})
	receiver.register()

	return &loopbackFixture{
		t:        t,
		link:     link,
		sender:   sender,
		receiver: receiver,
		caller:   caller,
		target:   target,
		hand:     hand,
	}
}

func (f *loopbackFixture) send(text string) error {
	f.t.Helper()
	return f.sender.Send(context.Background(), f.caller, "frontend@hostB", text)
}

// setSendSettings replaces both ends' settings; a size-limit test calls it to
// take a budget larger than the fixture default.
func (f *loopbackFixture) setSendSettings(settings sendSettings) {
	f.sender.deps.Settings.(*fakeSettings).SetSettings(settings)
	f.receiver.deps.Settings.(*fakeSettings).SetSettings(settings)
}

// TestLoopbackDeliver checks that a message reaches the simulated adapter across
// a real gRPC stream with the sender's address as the signature.
func TestLoopbackDeliver(t *testing.T) {
	f := newLoopbackFixture(t)

	if err := f.send("hello over gRPC"); err != nil {
		t.Fatalf("Send = %v, want nil", err)
	}

	// The hand-off must already be recorded when Send returns: the reply is sent
	// only after the hand-off returns.
	calls := f.hand.Calls()
	if len(calls) != 1 {
		t.Fatalf("target took %d hand-offs, want 1", len(calls))
	}
	if calls[0].Sig != "api-worker@hostA" {
		t.Fatalf("signature = %q, want %q: the sender's address on the receiver",
			calls[0].Sig, "api-worker@hostA")
	}
	if !strings.Contains(calls[0].Text, "hello over gRPC") {
		t.Fatalf("text = %q, want it to contain the message", calls[0].Text)
	}
}

// TestLoopbackMaxSizeMessage checks that a message whose longest-signature frame
// is exactly the 1 000 000-byte limit survives the real gRPC path.
func TestLoopbackMaxSizeMessage(t *testing.T) {
	f := newLoopbackFixture(t)
	settings := f.sender.deps.Settings.(*fakeSettings).Send()
	settings.RequestTimeout = eventTimeout
	settings.InboxTimeout = eventTimeout
	f.setSendSettings(settings)

	text := sendTextAtLimit(t, f.caller.Name, f.caller.Ref)
	if err := f.send(text); err != nil {
		t.Fatalf("Send at the limit = %v, want nil", err)
	}

	calls := f.hand.Calls()
	if len(calls) != 1 {
		t.Fatalf("target took %d hand-offs, want 1", len(calls))
	}
	if !strings.Contains(calls[0].Text, text) {
		t.Fatalf("text of %d bytes does not contain the full %d-byte message",
			len(calls[0].Text), len(text))
	}
}

// TestLoopbackResendAfterStreamClose checks that a request whose reply is lost is
// resent under the same message id and the receiver takes one hand-off.
func TestLoopbackResendAfterStreamClose(t *testing.T) {
	f := newLoopbackFixture(t)

	var mu sync.Mutex
	var ids []string
	var calls int
	f.link.HandleRequest(link.FrameKind(deliverpb.KindDeliver),
		func(ctx context.Context, p peerID, fr link.Frame) link.Frame {
			req, err := decodeDeliverRequest(fr)
			if err == nil {
				mu.Lock()
				ids = append(ids, req.MessageID)
				mu.Unlock()
			}
			reply := f.receiver.handleDeliver(ctx, p, fr)
			mu.Lock()
			calls++
			first := calls == 1
			mu.Unlock()
			if first {
				f.link.closeStream()
			}
			return reply
		})

	if err := f.send("resend me"); err != nil {
		t.Fatalf("Send = %v, want nil after the resend", err)
	}

	mu.Lock()
	gotIDs, gotCalls := append([]string(nil), ids...), calls
	mu.Unlock()
	if gotCalls != 2 {
		t.Fatalf("receiver handled %d requests, want 2: the first must be resent", gotCalls)
	}
	if len(gotIDs) != 2 {
		t.Fatalf("decoded %d message ids, want 2", len(gotIDs))
	}
	if gotIDs[0] != gotIDs[1] {
		t.Fatalf("message ids after the resend = %q and %q, want the same id", gotIDs[0], gotIDs[1])
	}

	handCalls := f.hand.Calls()
	if len(handCalls) != 1 {
		t.Fatalf("target took %d hand-offs, want 1: the resend must hit the dedupe table", len(handCalls))
	}
	if handCalls[0].MsgID != gotIDs[0] {
		t.Fatalf("hand-off msg_id = %q, want the request id %q", handCalls[0].MsgID, gotIDs[0])
	}
}
