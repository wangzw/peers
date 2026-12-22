package broker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"github.com/wangzw/peers/internal/broker/deliverpb"
	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/runlog"
	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"google.golang.org/protobuf/proto"
	"log/slog"
	"os"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const sendTestMsgID = "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6b"

type sendAgents struct {
	mu    sync.Mutex
	views map[string]agentView
}

func newSendAgents() *sendAgents {
	return &sendAgents{views: make(map[string]agentView)}
}

func (a *sendAgents) put(v agentView) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.views[v.ID] = v
}

func (a *sendAgents) Lookup(id string) (agentView, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	v, ok := a.views[id]
	return v, ok
}

func (a *sendAgents) All() []agentView {
	a.mu.Lock()
	defer a.mu.Unlock()
	views := make([]agentView, 0, len(a.views))
	for _, v := range a.views {
		views = append(views, v)
	}
	return views
}

var _ localAgents = (*sendAgents)(nil)

type sendFixture struct {
	t        *testing.T
	delivery *delivery
	agents   *sendAgents
	topics   *deliveryTopics
	peers    *deliveryPeers
	settings *fakeSettings
	log      *bytes.Buffer
	next     int
}

func defaultSendSettings() sendSettings {
	return sendSettings{
		RequestTimeout: 2 * time.Second,
		InboxBackoff:   5 * time.Millisecond,
		InboxTimeout:   time.Second,
		DedupeWindow:   time.Minute,
		InboxRetries:   2,
	}
}

func newSendFixture(t *testing.T, settings sendSettings, alias string) *sendFixture {
	t.Helper()
	agents := newSendAgents()
	topics := &deliveryTopics{
		local:  make(map[string][]string),
		remote: make(map[peerID][]deliveryRemoteEntry),
	}
	peers := &deliveryPeers{
		aliases:   make(map[string]peerID),
		roles:     make(map[peerID]pairing.Role),
		effective: make(map[peerID]string),
		self:      fakenetPeer(90),
		selfAlias: alias,
	}
	cfg := newFakeSettings(settings, alias)
	buf := &bytes.Buffer{}
	var level slog.LevelVar
	d := newDelivery(deliveryDeps{
		Agents:   agents,
		Topics:   topics,
		Peers:    peers,
		Settings: cfg,
		Log:      runlog.NewLogger(buf, &level),
		NewID:    func() string { return sendTestMsgID },
	})
	return &sendFixture{
		t:        t,
		delivery: d,
		agents:   agents,
		topics:   topics,
		peers:    peers,
		settings: cfg,
		log:      buf,
	}
}

func (f *sendFixture) caller(name string) agentView {
	f.next++
	v := handTestAgent(name, fmt.Sprintf("caller-%s-%d", name, f.next), uint32(os.Geteuid()), nil)
	v.Address = FormatUnique(v.Name, v.Ref, [32]byte(f.peers.self))
	v.Account = "alice"
	f.agents.put(v)
	return v
}

func (f *sendFixture) share(id string, topics ...string) {
	f.topics.local[id] = topics
}

func (f *sendFixture) addPeer(alias string, p peerID) {
	f.peers.aliases[alias] = p
	f.peers.roles[p] = pairing.RoleDialer
	f.peers.effective[p] = alias
}

func sendTextAtLimit(t *testing.T, name, ref string) string {
	t.Helper()
	base := MaxSendFrameSize(name, ref, "")
	if base > envelope.MaxFrameBytes {
		t.Fatalf("empty body already encodes to %d bytes, above the %d limit", base, envelope.MaxFrameBytes)
	}
	text := strings.Repeat("x", envelope.MaxFrameBytes-base)
	if got := MaxSendFrameSize(name, ref, text); got != envelope.MaxFrameBytes {
		t.Fatalf("MaxSendFrameSize at the boundary = %d, want %d", got, envelope.MaxFrameBytes)
	}
	return text
}

// TestSendLocalDelivers checks that a same-host send returns only after the target accepted the hand-off, with the sender's address as its signature.
func TestSendLocalDelivers(t *testing.T) {
	f := newSendFixture(t, defaultSendSettings(), "hostA")
	caller := f.caller("api-worker")
	hand := newScriptedHandoff(handWritten)
	target := f.addHandTarget("frontend", hand)
	f.share(caller.ID, "t1")
	f.share(target.ID, "t1")

	if err := f.delivery.Send(context.Background(), caller, "frontend@hostA", "hello there"); err != nil {
		t.Fatalf("Send: %v", err)
	}
	calls := hand.Calls()
	if len(calls) != 1 {
		t.Fatalf("target took %d hand-offs after Send returned, want 1", len(calls))
	}
	if !strings.Contains(calls[0].Text, "hello there") {
		t.Fatalf("text = %q, want it to contain the body", calls[0].Text)
	}
	if calls[0].Sig != "api-worker@hostA#5a0000000000" {
		t.Fatalf("signature = %q, want %q", calls[0].Sig, "api-worker@hostA#5a0000000000")
	}
}

// TestSendLocalDuplicateSenderHasRef checks that the caller's signature carries its ref when another local Agent shares its name, even one not visible through the shared topic.
func TestSendLocalDuplicateSenderHasRef(t *testing.T) {
	f := newSendFixture(t, defaultSendSettings(), "hostA")
	caller := f.caller("api-worker")
	duplicate := f.addHandTarget("api-worker", newScriptedHandoff())
	hand := newScriptedHandoff(handWritten)
	target := f.addHandTarget("frontend", hand)
	f.share(caller.ID, "t1")
	f.share(duplicate.ID, "t2")
	f.share(target.ID, "t1")

	caller.RefMandatory = true
	f.agents.put(caller)

	if err := f.delivery.Send(context.Background(), caller, "frontend@hostA", "hi"); err != nil {
		t.Fatalf("Send: %v", err)
	}
	calls := hand.Calls()
	if len(calls) != 1 {
		t.Fatalf("target took %d hand-offs, want 1", len(calls))
	}
	want := "api-worker [" + caller.Ref + "]@hostA#5a0000000000"
	if calls[0].Sig != want {
		t.Fatalf("signature = %q, want %q", calls[0].Sig, want)
	}
}

// TestSendLocalSignatureUsesLocalAlias checks that a same-host signature names the receiver's alias for this Broker, not an address the caller typed.
func TestSendLocalSignatureUsesLocalAlias(t *testing.T) {
	f := newSendFixture(t, defaultSendSettings(), "lab-a")
	caller := f.caller("api-worker")
	hand := newScriptedHandoff(handWritten)
	target := f.addHandTarget("frontend", hand)
	f.share(caller.ID, "t1")
	f.share(target.ID, "t1")

	if err := f.delivery.Send(context.Background(), caller, "frontend@lab-a", "hi"); err != nil {
		t.Fatalf("Send: %v", err)
	}
	calls := hand.Calls()
	if len(calls) != 1 {
		t.Fatal("the target took no hand-off")
	}
	if calls[0].Sig != "api-worker@lab-a#5a0000000000" {
		t.Fatalf("signature = %q, want %q", calls[0].Sig, "api-worker@lab-a#5a0000000000")
	}
}

// TestSendLocalNotVisible checks that two local Agents without a shared topic cannot send, and nothing reaches the target.
func TestSendLocalNotVisible(t *testing.T) {
	f := newSendFixture(t, defaultSendSettings(), "hostA")
	caller := f.caller("api-worker")
	hand := newScriptedHandoff()
	target := f.addHandTarget("frontend", hand)
	f.share(caller.ID, "t1")
	f.share(target.ID, "t2")

	err := f.delivery.Send(context.Background(), caller, "frontend@hostA", "hi")
	if got := errorCode(err); got != localpb.ErrorCode_ERROR_CODE_NOT_VISIBLE {
		t.Fatalf("code = %v, want not_visible", got)
	}
	if got := hand.Count(); got != 0 {
		t.Fatalf("target took %d hand-offs, want 0", got)
	}
}

// TestSendEmptyMessage checks that an empty body is rejected before anything is sent.
func TestSendEmptyMessage(t *testing.T) {
	f := newSendFixture(t, defaultSendSettings(), "hostA")
	caller := f.caller("api-worker")

	err := f.delivery.Send(context.Background(), caller, "frontend@hostA", "")
	if got := errorCode(err); got != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Fatalf("code = %v, want invalid_argument", got)
	}
}

// TestSendTooLargeBoundary checks the inclusive limit on the longest signature for a local and a remote target, and that an oversized message sends no request and writes nothing.
func TestSendTooLargeBoundary(t *testing.T) {
	t.Run("local", func(t *testing.T) {
		settings := defaultSendSettings()
		settings.RequestTimeout = eventTimeout
		settings.InboxTimeout = eventTimeout
		f := newSendFixture(t, settings, "hostA")
		caller := f.caller("api-worker")
		hand := newScriptedHandoff(handWritten)
		target := f.addHandTarget("frontend", hand)
		f.share(caller.ID, "t1")
		f.share(target.ID, "t1")

		text := sendTextAtLimit(t, caller.Name, caller.Ref)
		if err := f.delivery.Send(context.Background(), caller, "frontend@hostA", text); err != nil {
			t.Fatalf("Send at the limit: %v", err)
		}
		if got := hand.Count(); got != 1 {
			t.Fatalf("target took %d hand-offs at the limit, want 1", got)
		}

		err := f.delivery.Send(context.Background(), caller, "frontend@hostA", text+"x")
		if got := errorCode(err); got != localpb.ErrorCode_ERROR_CODE_TOO_LARGE {
			t.Fatalf("code = %v, want too_large", got)
		}
		if got := hand.Count(); got != 1 {
			t.Fatalf("target took %d hand-offs after the oversized send, want 1", got)
		}
	})

	t.Run("remote", func(t *testing.T) {
		settings := defaultSendSettings()
		settings.RequestTimeout = eventTimeout
		settings.InboxTimeout = eventTimeout
		f := newSendFixture(t, settings, "hostA")
		caller := f.caller("api-worker")
		peer := fakenetPeer(20)
		f.addPeer("hostB", peer)
		var mu sync.Mutex
		var calls []peerSend
		f.delivery.toPeer = func(_ context.Context, r peerSend) error {
			mu.Lock()
			defer mu.Unlock()
			calls = append(calls, r)
			return nil
		}

		text := sendTextAtLimit(t, caller.Name, caller.Ref)
		if err := f.delivery.Send(context.Background(), caller, "frontend@hostB", text); err != nil {
			t.Fatalf("Send at the limit: %v", err)
		}
		mu.Lock()
		sent := len(calls)
		mu.Unlock()
		if sent != 1 {
			t.Fatalf("remote dispatches = %d, want 1", sent)
		}

		err := f.delivery.Send(context.Background(), caller, "frontend@hostB", text+"x")
		if got := errorCode(err); got != localpb.ErrorCode_ERROR_CODE_TOO_LARGE {
			t.Fatalf("code = %v, want too_large", got)
		}
		mu.Lock()
		sent = len(calls)
		mu.Unlock()
		if sent != 1 {
			t.Fatalf("remote dispatches after the oversized send = %d, want 1", sent)
		}
	})
}

// TestSendUnknownAlias checks that an alias naming neither this Broker nor a peer is reported as not found, not treated as local.
func TestSendUnknownAlias(t *testing.T) {
	f := newSendFixture(t, defaultSendSettings(), "hostA")
	caller := f.caller("api-worker")
	hand := newScriptedHandoff()
	target := f.addHandTarget("frontend", hand)
	f.share(caller.ID, "t1")
	f.share(target.ID, "t1")

	err := f.delivery.Send(context.Background(), caller, "frontend@nowhere", "hi")
	if got := errorCode(err); got != localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
		t.Fatalf("code = %v, want not_found", got)
	}
	if got := hand.Count(); got != 0 {
		t.Fatalf("target took %d hand-offs, want 0", got)
	}
}

// TestSendMalformedAddress checks that an address outside the grammar is reported as invalid rather than as an unknown Agent.
func TestSendMalformedAddress(t *testing.T) {
	f := newSendFixture(t, defaultSendSettings(), "hostA")
	caller := f.caller("api-worker")

	err := f.delivery.Send(context.Background(), caller, "no-at", "hi")
	if got := errorCode(err); got != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Fatalf("code = %v, want invalid_argument", got)
	}
}

// TestSendRemoteDispatch checks that a peer alias dispatches one peerSend whose budget starts at the send and whose message id is a UUID.
func TestSendRemoteDispatch(t *testing.T) {
	f := newSendFixture(t, defaultSendSettings(), "hostA")
	caller := f.caller("api-worker")
	peer := fakenetPeer(20)
	f.addPeer("hostB", peer)

	var got peerSend
	called := 0
	f.delivery.toPeer = func(_ context.Context, r peerSend) error {
		got = r
		called++
		return nil
	}

	before := time.Now()
	err := f.delivery.Send(context.Background(), caller, "frontend@hostB", "hi")
	after := time.Now()
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	if called != 1 {
		t.Fatalf("remote dispatches = %d, want 1", called)
	}
	if got.Peer != peer {
		t.Fatalf("peer = %x, want %x", got.Peer, peer)
	}
	if got.Caller.ID != caller.ID {
		t.Fatalf("caller = %q, want %q", got.Caller.ID, caller.ID)
	}
	if got.Addr.Name != "frontend" || got.Addr.Alias != "hostB" {
		t.Fatalf("addr = %+v, want frontend@hostB", got.Addr)
	}
	if !isUUID(got.MessageID) {
		t.Fatalf("message id = %q, want a UUID", got.MessageID)
	}
	timeout := defaultSendSettings().RequestTimeout
	earliest := before.Add(timeout)
	latest := after.Add(timeout)
	if got.Budget.Deadline.Before(earliest) || got.Budget.Deadline.After(latest) {
		t.Fatalf("deadline = %v, want between %v and %v", got.Budget.Deadline, earliest, latest)
	}
	if got.Text != "hi" {
		t.Fatalf("text = %q, want %q", got.Text, "hi")
	}
}

// TestSendLocalInboxUnwritable checks that a target that does not accept the hand-off is reported as not written within the send budget.
func TestSendLocalInboxUnwritable(t *testing.T) {
	settings := defaultSendSettings()
	settings.RequestTimeout = 500 * time.Millisecond
	settings.InboxTimeout = 100 * time.Millisecond
	settings.InboxBackoff = 10 * time.Millisecond
	f := newSendFixture(t, settings, "hostA")
	caller := f.caller("api-worker")
	target := f.addHandTarget("frontend", newScriptedHandoff(handNotWritten))
	f.share(caller.ID, "t1")
	f.share(target.ID, "t1")

	start := time.Now()
	err := f.delivery.Send(context.Background(), caller, "frontend@hostA", "hi")
	elapsed := time.Since(start)
	if got := errorCode(err); got != localpb.ErrorCode_ERROR_CODE_INBOX_UNWRITABLE {
		t.Fatalf("code = %v, want inbox_unwritable", got)
	}
	if elapsed > settings.RequestTimeout+500*time.Millisecond {
		t.Fatalf("Send took %v, want at most %v", elapsed, settings.RequestTimeout+500*time.Millisecond)
	}
}

// TestSendLocalUncertain checks that an uncertain hand-off is reported as an unknown result, not as not sent.
func TestSendLocalUncertain(t *testing.T) {
	settings := defaultSendSettings()
	settings.RequestTimeout = 500 * time.Millisecond
	settings.InboxTimeout = 50 * time.Millisecond
	f := newSendFixture(t, settings, "hostA")
	caller := f.caller("api-worker")
	target := f.addHandTarget("frontend", newScriptedHandoff(handUncertain))
	f.share(caller.ID, "t1")
	f.share(target.ID, "t1")

	err := f.delivery.Send(context.Background(), caller, "frontend@hostA", "hi")
	if got := errorCode(err); got != localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN {
		t.Fatalf("code = %v, want delivery_unknown", got)
	}
	var e *Error
	if !errors.As(err, &e) || !strings.HasPrefix(e.Message, "Delivery unknown") {
		t.Fatalf("message = %q, want it to start with Delivery unknown", e.Message)
	}
}

// TestSendLocalTargetEnded checks that a target that left the table is reported as not writable and nothing is handed off.
func TestSendLocalTargetEnded(t *testing.T) {
	f := newSendFixture(t, defaultSendSettings(), "hostA")
	caller := f.caller("api-worker")
	hand := newScriptedHandoff(handWritten)
	target := f.addHandTarget("frontend", hand)
	f.share(caller.ID, "t1")
	f.share(target.ID, "t1")
	target.Hand = newScriptedHandoff(handGone)
	f.agents.put(target)

	err := f.delivery.Send(context.Background(), caller, "frontend@hostA", "hi")
	if got := errorCode(err); got != localpb.ErrorCode_ERROR_CODE_INBOX_UNWRITABLE {
		t.Fatalf("code = %v, want inbox_unwritable", got)
	}
	if got := hand.Count(); got != 0 {
		t.Fatalf("target took %d hand-offs, want 0", got)
	}
}

// TestSendLocalRefRequiredWhenDuplicate checks that two same-named local Agents make a bare name ambiguous, and a ref selects one.
func TestSendLocalRefRequiredWhenDuplicate(t *testing.T) {
	f := newSendFixture(t, defaultSendSettings(), "hostA")
	caller := f.caller("api-worker")
	firstHand := newScriptedHandoff(handWritten)
	first := f.addHandTarget("worker", firstHand)
	secondHand := newScriptedHandoff(handWritten)
	second := f.addHandTarget("worker", secondHand)
	if first.Ref == second.Ref {
		t.Fatalf("both duplicates have ref %q; the test cannot disambiguate", first.Ref)
	}
	f.share(caller.ID, "t1")
	f.share(first.ID, "t1")
	f.share(second.ID, "t1")

	err := f.delivery.Send(context.Background(), caller, "worker@hostA", "hi")
	if got := errorCode(err); got != localpb.ErrorCode_ERROR_CODE_AMBIGUOUS {
		t.Fatalf("code = %v, want ambiguous", got)
	}
	if firstHand.Count() != 0 || secondHand.Count() != 0 {
		t.Fatal("an ambiguous send took a hand-off")
	}

	if err := f.delivery.Send(context.Background(), caller, "worker ["+second.Ref+"]@hostA", "hi"); err != nil {
		t.Fatalf("Send with ref: %v", err)
	}
	if got := firstHand.Count(); got != 0 {
		t.Fatalf("the other duplicate took %d hand-offs, want 0", got)
	}
	if got := secondHand.Count(); got != 1 {
		t.Fatalf("the addressed duplicate took %d hand-offs, want 1", got)
	}

	if strings.HasPrefix(first.ID, second.ID[:8]) {
		t.Fatalf("both duplicates share the eight-character ID prefix %q; the test cannot disambiguate", second.ID[:8])
	}
	before := secondHand.Count()
	if err := f.delivery.Send(context.Background(), caller, "worker ["+second.ID[:8]+"]@hostA", "hi"); err != nil {
		t.Fatalf("Send with an ID-prefix ref: %v", err)
	}
	if got := secondHand.Count(); got != before+1 {
		t.Fatalf("the addressed duplicate took %d hand-offs, want %d", got, before+1)
	}
	if got := firstHand.Count(); got != 0 {
		t.Fatalf("the other duplicate took %d hand-offs, want 0", got)
	}
}

// TestSendLogsWithoutBody checks that one send log line names the event, the message id and the result, and never the body.
func TestSendLogsWithoutBody(t *testing.T) {
	const body = "TOPSECRET-BODY"
	f := newSendFixture(t, defaultSendSettings(), "hostA")
	caller := f.caller("api-worker")
	hand := newScriptedHandoff(handWritten)
	target := f.addHandTarget("frontend", hand)
	f.share(caller.ID, "t1")
	f.share(target.ID, "t1")

	if err := f.delivery.Send(context.Background(), caller, "frontend@hostA", body); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if got := hand.Count(); got != 1 {
		t.Fatal("the target took no hand-off")
	}

	logged := f.log.String()
	for _, want := range []string{`"event":"send"`, sendTestMsgID, `"result":"delivered"`} {
		if !strings.Contains(logged, want) {
			t.Fatalf("log = %q, want it to contain %q", logged, want)
		}
	}
	if strings.Contains(logged, body) {
		t.Fatalf("log = %q, want it to omit the message body", logged)
	}
}

// addHandTarget puts a target whose delivery goes through one handoff into the
// fixture.
func (f *sendFixture) addHandTarget(name string, h handoff) agentView {
	f.next++
	v := handTestAgent(name, fmt.Sprintf("target-%s-%d", name, f.next), uint32(os.Geteuid()), h)
	v.Address = FormatUnique(v.Name, v.Ref, [32]byte(f.peers.self))
	v.Account = "bob"
	f.agents.put(v)
	return v
}

// TestHandoffSendLocalOutcomes checks that a same-host send turns each hand-off
// outcome into the design's result code and text.
func TestHandoffSendLocalOutcomes(t *testing.T) {
	const (
		notWrittenText = "Not sent: frontend did not accept the message"
		uncertainText  = "Delivery unknown: frontend did not confirm the message; it may have been delivered"
		goneText       = "Not sent: frontend is no longer registered"
	)
	tests := []struct {
		name     string
		results  []handResult
		wantCode localpb.ErrorCode
		wantText string
		wantCall int
	}{
		{
			name:     "written",
			results:  []handResult{handWritten},
			wantCode: localpb.ErrorCode_ERROR_CODE_UNSPECIFIED,
			wantCall: 1,
		},
		{
			name:     "not written",
			results:  []handResult{handNotWritten, handNotWritten, handNotWritten},
			wantCode: localpb.ErrorCode_ERROR_CODE_INBOX_UNWRITABLE,
			wantText: notWrittenText,
			wantCall: 3,
		},
		{
			name:     "uncertain",
			results:  []handResult{handUncertain},
			wantCode: localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN,
			wantText: uncertainText,
			wantCall: 1,
		},
		{
			name:     "gone",
			results:  []handResult{handGone},
			wantCode: localpb.ErrorCode_ERROR_CODE_INBOX_UNWRITABLE,
			wantText: goneText,
			wantCall: 1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newSendFixture(t, defaultSendSettings(), "hostA")
			caller := f.caller("api-worker")
			hand := newScriptedHandoff(tc.results...)
			target := f.addHandTarget("frontend", hand)
			f.share(caller.ID, "t1")
			f.share(target.ID, "t1")

			err := f.delivery.Send(context.Background(), caller, "frontend@hostA", "hi")
			if tc.wantText == "" {
				if err != nil {
					t.Fatalf("Send = %v, want success", err)
				}
			} else {
				if got := errorCode(err); got != tc.wantCode {
					t.Fatalf("code = %v, want %v", got, tc.wantCode)
				}
				var e *Error
				if !errors.As(err, &e) || e.Message != tc.wantText {
					t.Fatalf("message = %v, want %q", err, tc.wantText)
				}
			}
			if got := hand.Count(); got != tc.wantCall {
				t.Fatalf("hand-off calls = %d, want %d", got, tc.wantCall)
			}
		})
	}

	t.Run("call arguments", func(t *testing.T) {
		f := newSendFixture(t, defaultSendSettings(), "hostA")
		caller := f.caller("api-worker")
		hand := newScriptedHandoff(handWritten)
		target := f.addHandTarget("frontend", hand)
		f.share(caller.ID, "t1")
		f.share(target.ID, "t1")

		if err := f.delivery.Send(context.Background(), caller, "frontend@hostA", "hi"); err != nil {
			t.Fatalf("Send: %v", err)
		}
		calls := hand.Calls()
		if len(calls) != 1 {
			t.Fatalf("calls = %d, want 1", len(calls))
		}
		call := calls[0]
		if call.Sig != "api-worker@hostA#5a0000000000" || call.Text != "hi" || call.MsgID != sendTestMsgID {
			t.Fatalf("call = %+v, want the caller's address, body and generated message id", call)
		}
		if settings := defaultSendSettings(); call.Duration != settings.InboxTimeout {
			t.Fatalf("duration = %v, want %v", call.Duration, settings.InboxTimeout)
		}
	})
}

// TestHandoffSendLocalTargetRemoved checks that a target whose record vanished
// before the hand-off is reported as no longer registered and receives nothing.
func TestHandoffSendLocalTargetRemoved(t *testing.T) {
	f := newSendFixture(t, defaultSendSettings(), "hostA")
	caller := f.caller("api-worker")
	hand := newScriptedHandoff(handWritten)
	target := f.addHandTarget("frontend", hand)
	f.share(caller.ID, "t1")
	f.share(target.ID, "t1")
	target.Hand = newScriptedHandoff(handGone)
	f.agents.put(target)

	err := f.delivery.Send(context.Background(), caller, "frontend@hostA", "hi")
	if got := errorCode(err); got != localpb.ErrorCode_ERROR_CODE_INBOX_UNWRITABLE {
		t.Fatalf("code = %v, want inbox_unwritable", got)
	}
	var e *Error
	if !errors.As(err, &e) || e.Message != "Not sent: frontend is no longer registered" {
		t.Fatalf("message = %v, want the no-longer-registered text", err)
	}
	if n := hand.Count(); n != 0 {
		t.Fatalf("hand-off calls = %d, want 0", n)
	}
}

// TestHandoffSendLocalDisambiguator checks that the no-longer-registered text
// names a target by the address's name part, which carries its disambiguator.
func TestHandoffSendLocalDisambiguator(t *testing.T) {
	f := newSendFixture(t, defaultSendSettings(), "hostA")
	caller := f.caller("api-worker")
	hand := newScriptedHandoff(handWritten)
	target := f.addHandTarget("frontend", hand)
	target.RefMandatory = true
	f.agents.put(target)
	f.share(caller.ID, "t1")
	f.share(target.ID, "t1")
	target.Hand = newScriptedHandoff(handGone)
	f.agents.put(target)

	err := f.delivery.Send(context.Background(), caller, "frontend ["+target.Ref+"]@hostA", "hi")
	want := "Not sent: frontend [" + target.Ref + "] is no longer registered"
	var e *Error
	if !errors.As(err, &e) || e.Message != want {
		t.Fatalf("message = %v, want %q", err, want)
	}
}

// reachSendFixture sends from one Broker to one peer with the reachability and
// roster fakes in place.
type reachSendFixture struct {
	t        *testing.T
	net      *fakeNet
	self     peerID
	peer     peerID
	d        *delivery
	topics   *deliveryTopics
	peers    *deliveryPeers
	settings *fakeSettings
	reach    *fakeReachability
	roster   *fakeRoster
	caller   agentView
	clock    *fakeClock
}

func newReachSendFixture(t *testing.T, role pairing.Role, timeout time.Duration) *reachSendFixture {
	t.Helper()
	net := newFakeNet(t)
	self, peer := fakenetPeer(10), fakenetPeer(20)
	topics := &deliveryTopics{
		local:  make(map[string][]string),
		remote: make(map[peerID][]deliveryRemoteEntry),
	}
	peers := &deliveryPeers{
		aliases:   map[string]peerID{"hostB": peer},
		roles:     map[peerID]pairing.Role{peer: role},
		effective: map[peerID]string{peer: "hostB"},
		self:      self,
		selfAlias: "hostA",
	}
	settings := newFakeSettings(sendSettings{
		RequestTimeout: timeout,
		InboxBackoff:   time.Millisecond,
		InboxTimeout:   time.Second,
		DedupeWindow:   time.Minute,
		InboxRetries:   2,
	}, "hostA")
	reach := newFakeReachability()
	roster := newFakeRoster()
	clock := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	d := newDelivery(deliveryDeps{
		Topics:       topics,
		Peers:        peers,
		Link:         net.end(self),
		Settings:     settings,
		Reachability: reach,
		Roster:       roster,
		WaiterClock:  clock,
	})
	caller := agentView{ID: "1a2b3c" + strings.Repeat("0", 58), Name: "api-worker", Ref: "1a2b3c"}
	topics.local[caller.ID] = []string{"t1"}
	return &reachSendFixture{
		t:        t,
		net:      net,
		self:     self,
		peer:     peer,
		d:        d,
		topics:   topics,
		peers:    peers,
		settings: settings,
		reach:    reach,
		roster:   roster,
		caller:   caller,
		clock:    clock,
	}
}

func (f *reachSendFixture) member(m remoteMember, shared ...string) {
	f.topics.remote[f.peer] = append(f.topics.remote[f.peer], deliveryRemoteEntry{
		Member: m,
		Topics: shared,
	})
}

func (f *reachSendFixture) handle(fn func(context.Context, peerID, link.Frame) link.Frame) {
	f.net.end(f.peer).HandleRequest(link.FrameKind(deliverpb.KindDeliver), fn)
}

func (f *reachSendFixture) send() error {
	return f.d.Send(context.Background(), f.caller, "frontend@hostB", "hello")
}

func reachSendSince() time.Time {
	return time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
}

func reachSendUnreachable(reason string, refused bool) Reachability {
	return Reachability{State: ReachUnreachable, Since: reachSendSince(), Reason: reason, Refused: refused}
}

func requireReachSendError(t *testing.T, err error) *Error {
	t.Helper()
	if err == nil {
		t.Fatal("Send = nil, want an error")
	}
	return requireSendPeerError(t, err)
}

// TestReachSendUnreachableReturnsAtOnce checks that an unreachable record
// answers at once with the description, suffix and redial the clauses specify.
func TestReachSendUnreachableReturnsAtOnce(t *testing.T) {
	const unreachable = "none of its addresses could be reached"
	tests := []struct {
		name       string
		role       pairing.Role
		reason     string
		refused    bool
		wantSuffix string
		wantKicks  int
	}{
		{"dialer", pairing.RoleDialer, unreachable, false, "; this Broker keeps trying to reconnect", 1},
		{"acceptor", pairing.RoleAcceptor, unreachable, false, "; this Broker is waiting for it to connect", 0},
		{"refusal", pairing.RoleDialer, reachNotAPeerText, true, "", 0},
		{"both acceptors", pairing.RoleAcceptor, reachBothAcceptorsText, true, "", 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newReachSendFixture(t, tc.role, 2*time.Second)
			f.reach.Set(f.peer, reachSendUnreachable(tc.reason, tc.refused))

			start := time.Now()
			err := f.send()
			elapsed := time.Since(start)

			e := requireReachSendError(t, err)
			if e.Code != localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE {
				t.Fatalf("Code = %v, want PEER_UNREACHABLE", e.Code)
			}
			want := "Not sent: Broker hostB has been unreachable since " +
				reachSendSince().Format(time.RFC3339) + "; latest reason: " + tc.reason + tc.wantSuffix
			if e.Message != want {
				t.Fatalf("Message = %q, want %q", e.Message, want)
			}
			if len(e.Origin) != 0 {
				t.Fatalf("Origin = %x, want empty for a local error", e.Origin)
			}
			if elapsed > 500*time.Millisecond {
				t.Fatalf("elapsed = %v, want the send to return at once", elapsed)
			}
			if got := f.reach.Kicks(); len(got) != tc.wantKicks {
				t.Fatalf("redial prompts = %d, want %d", len(got), tc.wantKicks)
			}
			if got := f.clock.createdTimers(); got != 0 {
				t.Fatalf("timers = %d, want none: an unreachable record is not waited for", got)
			}
			if n := len(f.net.requests(f.self, f.peer)); n != 0 {
				t.Fatalf("requests = %d, want 0", n)
			}
		})
	}
}

// TestReachSendRedialPromptRateLimited checks that a real tracker prompts the
// dialer once per link.reconnect_min and never for an acceptor.
func TestReachSendRedialPromptRateLimited(t *testing.T) {
	f := newReachSendFixture(t, pairing.RoleDialer, 2*time.Second)
	clock := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	events := newFakeLinkEvents()
	tr := newReachabilityTracker(reachabilityOptions{
		Pairing:      &fakePairing{peers: []pairing.Peer{{Fingerprint: f.peer, Alias: "hostB", Role: pairing.RoleDialer}}},
		Link:         events,
		Clock:        clock,
		Grace:        func() time.Duration { return testReconnectGrace },
		ReconnectMin: func() time.Duration { return testReconnectMin },
	})
	f.d.deps.Reachability = tr

	_ = f.send()
	_ = f.send()
	if got := len(events.Kicks()); got != 1 {
		t.Fatalf("kicks after two sends = %d, want 1 within one reconnect_min", got)
	}
	clock.Advance(testReconnectMin)
	_ = f.send()
	if got := len(events.Kicks()); got != 2 {
		t.Fatalf("kicks after reconnect_min = %d, want 2", got)
	}

	acceptor := newReachSendFixture(t, pairing.RoleAcceptor, 2*time.Second)
	acceptorEvents := newFakeLinkEvents()
	acceptor.d.deps.Reachability = newReachabilityTracker(reachabilityOptions{
		Pairing:      &fakePairing{peers: []pairing.Peer{{Fingerprint: acceptor.peer, Alias: "hostB", Role: pairing.RoleAcceptor}}},
		Link:         acceptorEvents,
		Clock:        newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)),
		Grace:        func() time.Duration { return testReconnectGrace },
		ReconnectMin: func() time.Duration { return testReconnectMin },
	})
	_ = acceptor.send()
	if got := len(acceptorEvents.Kicks()); got != 0 {
		t.Fatalf("acceptor kicks = %d, want 0", got)
	}
}

// TestReachSendReconnectingLinkReturns checks that a send to a reconnecting peer
// is delivered once the link comes up and never prompts a redial itself.
func TestReachSendReconnectingLinkReturns(t *testing.T) {
	f := newReachSendFixture(t, pairing.RoleDialer, 2*time.Second)
	f.reach.Set(f.peer, Reachability{State: ReachReconnecting, Since: reachSendSince(), Reason: reachConnectionLostText})
	f.member(remoteMember{Name: "frontend", Ref: "abc123"}, "t1")
	f.handle(deliveredAnswer(t, nil))

	done := make(chan error, 1)
	go func() { done <- f.send() }()
	waitForRegistrations(t, f.d.waiter, f.peer, 1)
	f.net.setUp(f.self, f.peer, true)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Send = %v, want nil once the link returns", err)
		}
	case <-time.After(eventTimeout):
		t.Fatal("Send did not finish once the link returned")
	}
	if got := f.reach.Kicks(); len(got) != 0 {
		t.Fatalf("redial prompts = %d, want 0: the send does not prompt a redial", len(got))
	}
	if got := f.net.kicks(f.self, f.peer); got != 0 {
		t.Fatalf("link kicks = %d, want 0", got)
	}
}

// TestReachSendUnreachableWhileWaiting checks that a send waiting for the link
// returns at once when the record turns unreachable, with the unreachable text.
func TestReachSendUnreachableWhileWaiting(t *testing.T) {
	f := newReachSendFixture(t, pairing.RoleAcceptor, 2*time.Second)
	f.reach.Set(f.peer, Reachability{State: ReachReconnecting, Since: reachSendSince(), Reason: reachConnectionLostText})

	done := make(chan error, 1)
	go func() { done <- f.send() }()
	waitForRegistrations(t, f.d.waiter, f.peer, 1)

	f.reach.Set(f.peer, reachSendUnreachable("none of its addresses could be reached", false))
	f.reach.SignalUnreachable(f.peer)

	select {
	case err := <-done:
		e := requireReachSendError(t, err)
		want := "Not sent: Broker hostB has been unreachable since " + reachSendSince().Format(time.RFC3339) +
			"; latest reason: none of its addresses could be reached; this Broker is waiting for it to connect"
		if e.Message != want {
			t.Fatalf("Message = %q, want %q", e.Message, want)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Send did not return when the record turned unreachable")
	}
}

// TestReachSendBudgetNotWritten checks the two descriptions of a budget that
// ends before the request was ever written.
func TestReachSendBudgetNotWritten(t *testing.T) {
	tests := []struct {
		name  string
		state ReachState
		want  string
	}{
		{"reconnecting", ReachReconnecting, "Not sent: the link to Broker hostB is reconnecting and was not restored within 150ms; retry shortly"},
		{"connected", ReachConnected, "Not sent: the link to Broker hostB did not carry the request within 150ms; retry shortly"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newReachSendFixture(t, pairing.RoleAcceptor, 150*time.Millisecond)
			f.reach.Set(f.peer, Reachability{State: tc.state, Since: reachSendSince(), Reason: reachConnectionLostText})

			start := time.Now()
			err := f.send()
			elapsed := time.Since(start)

			e := requireReachSendError(t, err)
			if e.Code != localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE {
				t.Fatalf("Code = %v, want PEER_UNREACHABLE", e.Code)
			}
			if e.Message != tc.want {
				t.Fatalf("Message = %q, want %q", e.Message, tc.want)
			}
			if elapsed < 100*time.Millisecond || elapsed > time.Second {
				t.Fatalf("elapsed = %v, want about the 150ms budget", elapsed)
			}
		})
	}
}

// TestReachSendNoReplyAfterWrite checks that a written request whose budget ends
// without a reply is unknown with the no-reply description.
func TestReachSendNoReplyAfterWrite(t *testing.T) {
	f := newReachSendFixture(t, pairing.RoleAcceptor, 150*time.Millisecond)
	f.net.setUp(f.self, f.peer, true)
	f.reach.Set(f.peer, Reachability{State: ReachConnected})
	f.member(remoteMember{Name: "frontend", Ref: "abc123"}, "t1")
	f.handle(func(ctx context.Context, _ peerID, _ link.Frame) link.Frame {
		<-ctx.Done()
		return link.Frame{}
	})

	err := f.send()
	e := requireReachSendError(t, err)
	if e.Code != localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN {
		t.Fatalf("Code = %v, want DELIVERY_UNKNOWN", e.Code)
	}
	if !strings.HasPrefix(e.Message, "Delivery unknown: no reply from hostB within ") ||
		!strings.HasSuffix(e.Message, "; the message may have been delivered") {
		t.Fatalf("Message = %q, want the no-reply description", e.Message)
	}
	if strings.Contains(e.Message, "unreadable reply") {
		t.Fatalf("Message = %q, want no unreadable-reply text", e.Message)
	}
}

// TestReachSendUnreachableAfterWrite checks that a written request returns at
// once with the unknown result when the record turns unreachable.
func TestReachSendUnreachableAfterWrite(t *testing.T) {
	f := newReachSendFixture(t, pairing.RoleAcceptor, 2*time.Second)
	f.net.setUp(f.self, f.peer, true)
	f.reach.Set(f.peer, Reachability{State: ReachConnected})
	f.member(remoteMember{Name: "frontend", Ref: "abc123"}, "t1")
	written := make(chan struct{}, 1)
	f.handle(func(ctx context.Context, _ peerID, _ link.Frame) link.Frame {
		written <- struct{}{}
		<-ctx.Done()
		return link.Frame{}
	})

	done := make(chan error, 1)
	go func() { done <- f.send() }()
	select {
	case <-written:
	case <-time.After(eventTimeout):
		t.Fatal("the request was never written")
	}

	f.reach.Set(f.peer, reachSendUnreachable("none of its addresses could be reached", false))
	f.reach.SignalUnreachable(f.peer)

	select {
	case err := <-done:
		e := requireReachSendError(t, err)
		if e.Code != localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN {
			t.Fatalf("Code = %v, want DELIVERY_UNKNOWN", e.Code)
		}
		if !strings.HasPrefix(e.Message, "Delivery unknown: no reply from hostB within ") {
			t.Fatalf("Message = %q, want the no-reply description", e.Message)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Send did not return when the record turned unreachable after the write")
	}
}

// gatedTopics withholds the remote members until the test opens the gate.
type gatedTopics struct {
	mu   sync.Mutex
	base *deliveryTopics
	open bool
}

func (g *gatedTopics) VisibleLocal(a, b string) bool { return g.base.VisibleLocal(a, b) }

func (g *gatedTopics) VisibleRemote(local string, peer peerID, name, ref string) bool {
	return g.base.VisibleRemote(local, peer, name, ref)
}

func (g *gatedTopics) RemoteMembers(peer peerID) []remoteMember {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.open {
		return nil
	}
	return g.base.RemoteMembers(peer)
}

func (g *gatedTopics) setOpen(open bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.open = open
}

// TestReachSendWaitsForRoster checks that an established link with no roster
// ready yet waits and then resolves against the arrived roster.
func TestReachSendWaitsForRoster(t *testing.T) {
	f := newReachSendFixture(t, pairing.RoleDialer, 2*time.Second)
	f.net.setUp(f.self, f.peer, true)
	f.reach.Set(f.peer, Reachability{State: ReachConnected})
	f.member(remoteMember{Name: "frontend", Ref: "abc123"}, "t1")
	gate := &gatedTopics{base: f.topics}
	f.d.deps.Topics = gate
	ready := f.roster.SetReady(f.peer)
	f.handle(deliveredAnswer(t, nil))

	go func() {
		time.Sleep(50 * time.Millisecond)
		gate.setOpen(true)
		close(ready)
	}()

	if err := f.send(); err != nil {
		t.Fatalf("Send = %v, want nil once the roster arrives", err)
	}
}

// TestReachSendRosterBudgetResolvesArrived checks that a budget ending while the
// roster has not arrived resolves against what has arrived instead of not_found.
func TestReachSendRosterBudgetResolvesArrived(t *testing.T) {
	f := newReachSendFixture(t, pairing.RoleDialer, 150*time.Millisecond)
	f.net.setUp(f.self, f.peer, true)
	f.reach.Set(f.peer, Reachability{State: ReachConnected})
	f.member(remoteMember{Name: "frontend", Ref: "abc123"}, "t1")
	gate := &gatedTopics{base: f.topics, open: true}
	f.d.deps.Topics = gate
	f.roster.SetReady(f.peer)
	f.handle(deliveredAnswer(t, nil))

	start := time.Now()
	err := f.send()
	elapsed := time.Since(start)

	// The budget ended while the roster was missing, so the send must resolve
	// against what has arrived and write the request: the outcome is delivered
	// or delivery_unknown, never not_found or a not-sent result.
	if err != nil {
		e := requireReachSendError(t, err)
		if e.Code != localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN {
			t.Fatalf("Send = %q, want delivery_unknown after resolving against the arrived roster", e.Message)
		}
	}
	if elapsed < 100*time.Millisecond {
		t.Fatalf("elapsed = %v, want the send to wait for the roster within the budget", elapsed)
	}
}

// newReachBroker builds a Broker whose delivery sends to one peer with the given
// role and reachability fake.
func newReachBroker(t *testing.T, role pairing.Role, timeout time.Duration) (*testBroker, *fakeReachability, peerID) {
	t.Helper()
	peer := fp(20)
	reach := newFakeReachability()
	settings := newFakeSettings(sendSettings{
		RequestTimeout: timeout,
		InboxBackoff:   time.Millisecond,
		InboxTimeout:   time.Second,
		DedupeWindow:   time.Minute,
		InboxRetries:   2,
	}, "hostA")
	peers := &deliveryPeers{
		aliases:   map[string]peerID{"hostB": peer},
		roles:     map[peerID]pairing.Role{peer: role},
		effective: map[peerID]string{peer: "hostB"},
		self:      fp(90),
		selfAlias: "hostA",
	}
	tb := newTestBroker(t, func(deps *Deps) {
		deps.Pairing = &fakePairing{
			peers:       []pairing.Peer{{Fingerprint: peer, Alias: "hostB", Role: role}},
			fingerprint: fp(90),
		}
		deps.Delivery = newDelivery(deliveryDeps{
			Agents:       newFakeAgents(),
			Topics:       emptyDeliveryTopics(),
			Peers:        peers,
			Link:         newWaitLink(),
			Settings:     settings,
			Reachability: reach,
		})
	})
	return tb, reach, peer
}

func sendViaBroker(t *testing.T, tb *testBroker, ctx context.Context, callerID string) error {
	t.Helper()
	_, err := tb.client.Send(ctx, &localpb.SendRequest{
		AgentId:   callerID,
		ToAddress: "frontend@hostB",
		Message:   "hello",
	})
	return err
}

// TestReachSendCallDeadline checks that the send ends one second before an
// earlier call deadline and reports that budget.
func TestReachSendCallDeadline(t *testing.T) {
	tb, reach, peer := newReachBroker(t, pairing.RoleAcceptor, 5*time.Second)
	reach.Set(peer, Reachability{State: ReachReconnecting, Since: reachSendSince(), Reason: reachConnectionLostText})
	caller := registerAgentAs(t, tb, nil, "api-worker")

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	start := time.Now()
	err := sendViaBroker(t, tb, ctx, string(caller.id))
	elapsed := time.Since(start)

	detail := wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE)
	// The server's deadline is a few microseconds earlier than the client's, so
	// the budget rounds to just under one second.
	pattern := regexp.MustCompile(`^Not sent: the link to Broker hostB is reconnecting and was not restored within (1s|9\d\dms|1000ms); retry shortly$`)
	if !pattern.MatchString(detail.GetMessage()) {
		t.Fatalf("Message = %q, want the budget one second before the call deadline", detail.GetMessage())
	}
	if elapsed < 800*time.Millisecond || elapsed > 1500*time.Millisecond {
		t.Fatalf("elapsed = %v, want about one second before the call deadline", elapsed)
	}
}

// TestReachSendDelayCountsTowardBudget checks that time spent before the
// delivery starts, such as waiting for Broker.mu, counts toward the budget.
func TestReachSendDelayCountsTowardBudget(t *testing.T) {
	tb, reach, peer := newReachBroker(t, pairing.RoleAcceptor, time.Second)
	reach.Set(peer, Reachability{State: ReachReconnecting, Since: reachSendSince(), Reason: reachConnectionLostText})
	caller := registerAgentAs(t, tb, nil, "api-worker")

	tb.b.mu.Lock()
	done := make(chan error, 1)
	start := time.Now()
	go func() { done <- sendViaBroker(t, tb, context.Background(), string(caller.id)) }()
	time.Sleep(250 * time.Millisecond)
	tb.b.mu.Unlock()

	err := <-done
	elapsed := time.Since(start)
	detail := wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE)
	if !strings.HasSuffix(detail.GetMessage(), "within 1s; retry shortly") {
		t.Fatalf("Message = %q, want the 1s budget", detail.GetMessage())
	}
	if elapsed > 1150*time.Millisecond {
		t.Fatalf("elapsed = %v, want the 250ms delay to count toward the 1s budget", elapsed)
	}
}

// TestReachSendSharedAlias checks that an unreachable Broker behind a shared
// alias is skipped and named in a not_found description in fingerprint order.
func TestReachSendSharedAlias(t *testing.T) {
	first := mustFP(t, "6e604bee"+strings.Repeat("11", 28))
	second := mustFP(t, "6e604bee"+strings.Repeat("22", 28))
	entry := func(ref string) []deliveryRemoteEntry {
		return []deliveryRemoteEntry{{Member: remoteMember{Name: "frontend", Ref: ref}, Topics: []string{"t1"}}}
	}
	newFixture := func(t *testing.T, members map[peerID][]deliveryRemoteEntry) (*sendFixture, *[]peerSend, *fakeReachability, agentView) {
		t.Helper()
		f, calls := newResolveFixture(t)
		reach := newFakeReachability()
		f.delivery.deps.Reachability = reach
		f.peers.effective[first] = "hostB"
		f.peers.effective[second] = "hostB"
		f.peers.roles[first] = pairing.RoleDialer
		f.peers.roles[second] = pairing.RoleDialer
		for peer, entries := range members {
			f.topics.remote[peer] = entries
		}
		caller := f.caller("api-worker")
		f.share(caller.ID, "t1")
		return f, calls, reach, caller
	}

	t.Run("candidates skipped", func(t *testing.T) {
		f, calls, reach, caller := newFixture(t, map[peerID][]deliveryRemoteEntry{first: entry("111111")})
		reach.Set(first, reachSendUnreachable("none of its addresses could be reached", false))
		reach.Set(second, Reachability{State: ReachConnected})

		err := f.delivery.Send(context.Background(), caller, "frontend@hostB", "hi")
		e := requireReachSendError(t, err)
		if e.Code != localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
			t.Fatalf("Code = %v, want NOT_FOUND", e.Code)
		}
		suffix := "; Broker hostB (" + first.String() + ") has been unreachable since " +
			reachSendSince().Format(time.RFC3339) + ", so its agents are not known"
		if !strings.HasSuffix(e.Message, suffix) {
			t.Fatalf("Message = %q, want the suffix %q", e.Message, suffix)
		}
		if len(*calls) != 0 {
			t.Fatalf("dispatches = %d, want 0: the unreachable Broker's candidates are skipped", len(*calls))
		}
	})

	t.Run("delivered from the reachable one", func(t *testing.T) {
		f, calls, reach, caller := newFixture(t, map[peerID][]deliveryRemoteEntry{
			first:  entry("111111"),
			second: entry("222222"),
		})
		reach.Set(first, reachSendUnreachable("none of its addresses could be reached", false))
		reach.Set(second, Reachability{State: ReachConnected})

		if err := f.delivery.Send(context.Background(), caller, "frontend@hostB", "hi"); err != nil {
			t.Fatalf("Send = %v, want delivery through the reachable Broker", err)
		}
		if len(*calls) != 1 || (*calls)[0].Peer != second {
			t.Fatalf("dispatches = %+v, want one to %x", *calls, second)
		}
	})

	t.Run("one suffix per unreachable Broker in fingerprint order", func(t *testing.T) {
		f, calls, reach, caller := newFixture(t, map[peerID][]deliveryRemoteEntry{})
		reach.Set(first, reachSendUnreachable("none of its addresses could be reached", false))
		reach.Set(second, reachSendUnreachable(reachConnectionLostText, false))

		err := f.delivery.Send(context.Background(), caller, "frontend@hostB", "hi")
		e := requireReachSendError(t, err)
		if e.Code != localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
			t.Fatalf("Code = %v, want NOT_FOUND", e.Code)
		}
		firstSuffix := "; Broker hostB (" + first.String() + ") has been unreachable since " +
			reachSendSince().Format(time.RFC3339) + ", so its agents are not known"
		secondSuffix := "; Broker hostB (" + second.String() + ") has been unreachable since " +
			reachSendSince().Format(time.RFC3339) + ", so its agents are not known"
		if !strings.HasSuffix(e.Message, firstSuffix+secondSuffix) {
			t.Fatalf("Message = %q, want both suffixes in fingerprint order", e.Message)
		}
		if len(*calls) != 0 {
			t.Fatalf("dispatches = %d, want 0", len(*calls))
		}
	})
}

// TestReachSendDegradedAcceptorReason checks that the local-only reason is still
// appended to a peer_unreachable for an acceptor.
func TestReachSendDegradedAcceptorReason(t *testing.T) {
	tb, reach, peer := newReachBroker(t, pairing.RoleAcceptor, 200*time.Millisecond)
	reach.Set(peer, reachSendUnreachable("none of its addresses could be reached", false))
	caller := registerAgentAs(t, tb, nil, "api-worker")

	const reason = "listen address :17443 is unavailable: address already in use"
	tb.b.setDegraded(&localpb.DegradedState{
		Level:  localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY,
		Reason: reason,
	})

	err := sendViaBroker(t, tb, context.Background(), string(caller.id))
	detail := wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE)
	want := "Not sent: Broker hostB has been unreachable since " + reachSendSince().Format(time.RFC3339) +
		"; latest reason: none of its addresses could be reached; this Broker is waiting for it to connect; " + reason
	if detail.GetMessage() != want {
		t.Fatalf("Message = %q, want %q", detail.GetMessage(), want)
	}
}

// newResolveFixture builds a send fixture whose peer calls are recorded instead
// of delivered.
func newResolveFixture(t *testing.T) (*sendFixture, *[]peerSend) {
	t.Helper()
	f := newSendFixture(t, defaultSendSettings(), "hostA")
	var calls []peerSend
	f.delivery.toPeer = func(_ context.Context, r peerSend) error {
		calls = append(calls, r)
		return nil
	}
	return f, &calls
}

// TestSendResolvesBrokerByPrefixLengths checks that 8, 12 and 64 lowercase hex
// digits after "@" name a peer by fingerprint prefix.
func TestSendResolvesBrokerByPrefixLengths(t *testing.T) {
	peer := fakenetPeer(20)
	for _, n := range []int{8, 12, 64} {
		t.Run(fmt.Sprintf("%d hex digits", n), func(t *testing.T) {
			f, calls := newResolveFixture(t)
			caller := f.caller("api-worker")
			f.addPeer("hostB", peer)

			err := f.delivery.Send(context.Background(), caller, "frontend@"+peer.String()[:n], "hi")
			if err != nil {
				t.Fatalf("Send by %d-digit prefix: %v", n, err)
			}
			if len(*calls) != 1 || (*calls)[0].Peer != peer {
				t.Fatalf("dispatches = %+v, want one to %x", *calls, peer)
			}
		})
	}
}

// TestSendSevenHexDigitsNameNoBroker checks that a seven-digit prefix is an
// alias, names no Broker and is not found.
func TestSendSevenHexDigitsNameNoBroker(t *testing.T) {
	f, calls := newResolveFixture(t)
	caller := f.caller("api-worker")
	peer := fakenetPeer(20)
	f.addPeer("hostB", peer)

	err := f.delivery.Send(context.Background(), caller, "frontend@"+peer.String()[:7], "hi")
	if got := errorCode(err); got != localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
		t.Fatalf("code = %v, want not_found", got)
	}
	if len(*calls) != 0 {
		t.Fatalf("dispatches = %d, want 0", len(*calls))
	}
}

// TestSendNonPeerPrefixNotFound checks that a fingerprint prefix of a Broker
// that is not a peer names no Broker.
func TestSendNonPeerPrefixNotFound(t *testing.T) {
	f, calls := newResolveFixture(t)
	caller := f.caller("api-worker")
	f.addPeer("hostB", fakenetPeer(20))
	stranger := fakenetPeer(99)

	err := f.delivery.Send(context.Background(), caller, "frontend@"+stranger.String()[:8], "hi")
	if got := errorCode(err); got != localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
		t.Fatalf("code = %v, want not_found", got)
	}
	if len(*calls) != 0 {
		t.Fatalf("dispatches = %d, want 0", len(*calls))
	}
}

// TestSendOwnPrefixReachesLocalAgent checks that this Broker's prefix takes the
// local path.
func TestSendOwnPrefixReachesLocalAgent(t *testing.T) {
	f := newSendFixture(t, defaultSendSettings(), "hostA")
	caller := f.caller("api-worker")
	hand := newScriptedHandoff(handWritten)
	target := f.addHandTarget("frontend", hand)
	f.share(caller.ID, "t1")
	f.share(target.ID, "t1")
	self := fakenetPeer(90)

	if err := f.delivery.Send(context.Background(), caller, "frontend@"+self.String()[:8], "hi"); err != nil {
		t.Fatalf("Send to this Broker's prefix: %v", err)
	}
	if hand.Count() != 1 {
		t.Fatalf("hand-off calls = %d, want 1", hand.Count())
	}
}

// TestSendAmbiguousBrokerPrefix checks that a prefix naming two Brokers is
// ambiguous and lists each as alias and full fingerprint.
func TestSendAmbiguousBrokerPrefix(t *testing.T) {
	f, calls := newResolveFixture(t)
	caller := f.caller("api-worker")
	first := mustFP(t, "6e604bee"+strings.Repeat("11", 28))
	second := mustFP(t, "6e604bee"+strings.Repeat("22", 28))
	f.addPeer("hostB", first)
	f.addPeer("hostC", second)

	err := f.delivery.Send(context.Background(), caller, "frontend@6e604bee", "hi")
	if got := errorCode(err); got != localpb.ErrorCode_ERROR_CODE_AMBIGUOUS {
		t.Fatalf("code = %v, want ambiguous", got)
	}
	for _, want := range []string{"matches several Brokers", "hostB (" + first.String() + ")", "hostC (" + second.String() + ")"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error = %q, want it to contain %q", err, want)
		}
	}
	if len(*calls) != 0 {
		t.Fatalf("dispatches = %d, want 0", len(*calls))
	}
}

// TestSendAliasEqualToAnotherPrefixIsAmbiguous checks that a value that is one
// Broker's alias and another's prefix is ambiguous even when only one has the
// agent.
func TestSendAliasEqualToAnotherPrefixIsAmbiguous(t *testing.T) {
	f, calls := newResolveFixture(t)
	caller := f.caller("api-worker")
	byAlias := mustFP(t, "ab"+strings.Repeat("11", 31))
	byPrefix := mustFP(t, "6e604bee"+strings.Repeat("22", 28))
	f.addPeer("6e604bee", byAlias)
	f.addPeer("hostC", byPrefix)
	// Only the Broker matched by prefix hosts the agent; the ambiguity is
	// decided at the Broker reference, before any agent is selected.
	f.share(caller.ID, "t1")
	f.topics.remote[byPrefix] = []deliveryRemoteEntry{{
		Member: remoteMember{Name: "frontend", Ref: "aaaaaa"},
		Topics: []string{"t1"},
	}}

	err := f.delivery.Send(context.Background(), caller, "frontend@6e604bee", "hi")
	if got := errorCode(err); got != localpb.ErrorCode_ERROR_CODE_AMBIGUOUS {
		t.Fatalf("code = %v, want ambiguous", got)
	}
	if len(*calls) != 0 {
		t.Fatalf("dispatches = %d, want 0", len(*calls))
	}
}

// TestSendBrokerAfterHash checks that a sender field names its Broker by the
// prefix after "#", and that a non-prefix suffix names no Broker.
func TestSendBrokerAfterHash(t *testing.T) {
	peer := fakenetPeer(20)

	t.Run("prefix reaches the peer", func(t *testing.T) {
		f, calls := newResolveFixture(t)
		caller := f.caller("api-worker")
		f.addPeer("hostB", peer)
		to := "frontend@" + "anything" + "#" + peer.String()[:8]
		if err := f.delivery.Send(context.Background(), caller, to, "hi"); err != nil {
			t.Fatalf("Send(%q): %v", to, err)
		}
		if len(*calls) != 1 || (*calls)[0].Peer != peer {
			t.Fatalf("dispatches = %+v, want one to %x", *calls, peer)
		}
	})

	t.Run("non-prefix names no Broker", func(t *testing.T) {
		f, calls := newResolveFixture(t)
		caller := f.caller("api-worker")
		f.addPeer("hostB", peer)
		err := f.delivery.Send(context.Background(), caller, "frontend@hostB#hostB", "hi")
		if got := errorCode(err); got != localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
			t.Fatalf("code = %v, want not_found", got)
		}
		if !strings.Contains(err.Error(), `no Broker is known as "hostB#hostB"`) {
			t.Fatalf("error = %q, want the whole reference text", err)
		}
		if len(*calls) != 0 {
			t.Fatalf("dispatches = %d, want 0", len(*calls))
		}
	})
}

// TestSendDisplayAddressOverSharedAlias checks that a display address whose
// alias names two Brokers delivers when one agent matches, is ambiguous, listing
// unique addresses, when two do, and fails with not_found when no agent matches.
func TestSendDisplayAddressOverSharedAlias(t *testing.T) {
	first := mustFP(t, "6e604bee"+strings.Repeat("11", 28))
	second := mustFP(t, "6e604bee"+strings.Repeat("22", 28))
	newFixture := func(t *testing.T, members map[peerID][]deliveryRemoteEntry) (*sendFixture, *[]peerSend, agentView) {
		t.Helper()
		f, calls := newResolveFixture(t)
		f.peers.effective[first] = "hostB"
		f.peers.effective[second] = "hostB"
		f.peers.roles[first] = pairing.RoleDialer
		f.peers.roles[second] = pairing.RoleDialer
		for peer, entries := range members {
			f.topics.remote[peer] = entries
		}
		caller := f.caller("api-worker")
		f.share(caller.ID, "t1")
		return f, calls, caller
	}
	member := func(ref string) []deliveryRemoteEntry {
		return []deliveryRemoteEntry{{Member: remoteMember{Name: "frontend", Ref: ref}, Topics: []string{"t1"}}}
	}
	// wantOwner, wantByRef and wantPrevName are the descriptions the single-Broker
	// path gives for a visible candidate it skipped, with the shared alias's where.
	wantOwner := `Not sent: no agent named "worker" on the Brokers known as "hostB": the name belongs to another account; an agent of a different account is reached only by its full address with a disambiguator`
	wantByRef := `Not sent: worker does not name the agent with ref abcdef123456 on the Brokers known as "hostB"`
	wantPrevName := `Not sent: worker is now worker3 [abcdef123456]@` + FingerprintPrefix([32]byte(first)) +
		` on the Brokers known as "hostB"`

	t.Run("one agent matches", func(t *testing.T) {
		f, calls, caller := newFixture(t, map[peerID][]deliveryRemoteEntry{first: member("111111")})
		if err := f.delivery.Send(context.Background(), caller, "frontend@hostB", "hi"); err != nil {
			t.Fatalf("Send: %v", err)
		}
		if len(*calls) != 1 || (*calls)[0].Peer != first {
			t.Fatalf("dispatches = %+v, want one to %x", *calls, first)
		}
	})

	t.Run("two agents match", func(t *testing.T) {
		f, calls, caller := newFixture(t, map[peerID][]deliveryRemoteEntry{
			first:  member("111111"),
			second: member("222222"),
		})
		err := f.delivery.Send(context.Background(), caller, "frontend@hostB", "hi")
		if got := errorCode(err); got != localpb.ErrorCode_ERROR_CODE_AMBIGUOUS {
			t.Fatalf("code = %v, want ambiguous", got)
		}
		var e *Error
		if !errors.As(err, &e) {
			t.Fatalf("error = %T %v, want *Error", err, err)
		}
		want := "Not sent: frontend@hostB is ambiguous: frontend [111111]@" + FingerprintPrefix([32]byte(first)) +
			", frontend [222222]@" + FingerprintPrefix([32]byte(second))
		if e.Message != want {
			t.Fatalf("message = %q, want %q", e.Message, want)
		}
		if len(*calls) != 0 {
			t.Fatalf("dispatches = %d, want 0", len(*calls))
		}
	})

	t.Run("no agent matches", func(t *testing.T) {
		f, calls, caller := newFixture(t, map[peerID][]deliveryRemoteEntry{})
		err := f.delivery.Send(context.Background(), caller, "backend@hostB", "hi")
		var e *Error
		if !errors.As(err, &e) {
			t.Fatalf("error = %T %v, want *Error", err, err)
		}
		if e.Code != localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
			t.Fatalf("code = %v, want not_found", e.Code)
		}
		want := `Not sent: no agent named "backend" on the Brokers known as "hostB": hostB (` +
			first.String() + `), hostB (` + second.String() + `); agents are visible only to agents they share a topic with`
		if e.Message != want {
			t.Fatalf("message = %q, want %q", e.Message, want)
		}
		if len(*calls) != 0 {
			t.Fatalf("dispatches = %d, want 0", len(*calls))
		}
	})

	t.Run("a visible agent of another account", func(t *testing.T) {
		// This Broker and one peer share the alias hostB. The name belongs to
		// account 1001, but the visible worker is account 1002's.
		f, calls := newResolveFixture(t)
		f.peers.selfAlias = "hostB"
		f.peers.effective[first] = "hostB"
		f.peers.roles[first] = pairing.RoleDialer
		caller := f.caller("api-worker")
		f.share(caller.ID, "t1")
		worker := handTestAgent("worker", "target-worker-other", 1002, nil)
		worker.NameOwned = true
		worker.NameOwnerUID = 1001
		f.agents.put(worker)
		f.share(worker.ID, "t1")

		err := f.delivery.Send(context.Background(), caller, "worker@hostB", "hi")
		var e *Error
		if !errors.As(err, &e) {
			t.Fatalf("error = %T %v, want *Error", err, err)
		}
		if e.Code != localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
			t.Fatalf("code = %v, want not_found", e.Code)
		}
		if e.Message != wantOwner {
			t.Fatalf("message = %q, want %q", e.Message, wantOwner)
		}
		if !strings.Contains(f.log.String(), EvDeliveryRefusedOwner) {
			t.Fatalf("log = %q, want a %s record", f.log.String(), EvDeliveryRefusedOwner)
		}
		if len(*calls) != 0 {
			t.Fatalf("dispatches = %d, want 0", len(*calls))
		}
	})

	t.Run("a visible match that requires a ref", func(t *testing.T) {
		f, calls, caller := newFixture(t, map[peerID][]deliveryRemoteEntry{
			first: {{Member: remoteMember{Name: "worker", Ref: "abcdef123456", RefRequired: true}, Topics: []string{"t1"}}},
		})
		err := f.delivery.Send(context.Background(), caller, "worker@hostB", "hi")
		var e *Error
		if !errors.As(err, &e) {
			t.Fatalf("error = %T %v, want *Error", err, err)
		}
		if e.Code != localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
			t.Fatalf("code = %v, want not_found", e.Code)
		}
		if e.Message != wantOwner {
			t.Fatalf("message = %q, want %q", e.Message, wantOwner)
		}
		if len(*calls) != 0 {
			t.Fatalf("dispatches = %d, want 0", len(*calls))
		}
	})

	t.Run("a ref a visible candidate holds under another name", func(t *testing.T) {
		f, calls, caller := newFixture(t, map[peerID][]deliveryRemoteEntry{
			first: {{Member: remoteMember{Name: "worker2", Ref: "abcdef123456"}, Topics: []string{"t1"}}},
		})
		err := f.delivery.Send(context.Background(), caller, "worker [abcdef123456]@hostB", "hi")
		var e *Error
		if !errors.As(err, &e) {
			t.Fatalf("error = %T %v, want *Error", err, err)
		}
		if e.Code != localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
			t.Fatalf("code = %v, want not_found", e.Code)
		}
		if e.Message != wantByRef {
			t.Fatalf("message = %q, want %q", e.Message, wantByRef)
		}
		if len(*calls) != 0 {
			t.Fatalf("dispatches = %d, want 0", len(*calls))
		}
	})

	t.Run("a visible candidate whose previous name is the name sent to", func(t *testing.T) {
		f, calls, caller := newFixture(t, map[peerID][]deliveryRemoteEntry{
			first: {{Member: remoteMember{Name: "worker3", Ref: "abcdef123456", PrevName: "worker"}, Topics: []string{"t1"}}},
		})
		err := f.delivery.Send(context.Background(), caller, "worker@hostB", "hi")
		var e *Error
		if !errors.As(err, &e) {
			t.Fatalf("error = %T %v, want *Error", err, err)
		}
		if e.Code != localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
			t.Fatalf("code = %v, want not_found", e.Code)
		}
		if e.Message != wantPrevName {
			t.Fatalf("message = %q, want %q", e.Message, wantPrevName)
		}
		if len(*calls) != 0 {
			t.Fatalf("dispatches = %d, want 0", len(*calls))
		}
	})

	t.Run("a visible candidate that requires a ref whose previous name is the name sent to", func(t *testing.T) {
		// The single-Broker path skips a ref-required candidate when it collects
		// previous-name matches, so the shared alias must give the plain text too.
		f, calls, caller := newFixture(t, map[peerID][]deliveryRemoteEntry{
			first: {{Member: remoteMember{Name: "worker3", Ref: "abcdef123456", PrevName: "worker", RefRequired: true}, Topics: []string{"t1"}}},
		})
		err := f.delivery.Send(context.Background(), caller, "worker@hostB", "hi")
		var e *Error
		if !errors.As(err, &e) {
			t.Fatalf("error = %T %v, want *Error", err, err)
		}
		if e.Code != localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
			t.Fatalf("code = %v, want not_found", e.Code)
		}
		want := `Not sent: no agent named "worker" on the Brokers known as "hostB": hostB (` +
			first.String() + `), hostB (` + second.String() + `); agents are visible only to agents they share a topic with`
		if e.Message != want {
			t.Fatalf("message = %q, want %q", e.Message, want)
		}
		if len(*calls) != 0 {
			t.Fatalf("dispatches = %d, want 0", len(*calls))
		}
	})
}

// recordingAudit collects the audit records a test's Broker writes.
type recordingAudit struct {
	mu     sync.Mutex
	events []config.Event
}

func (r *recordingAudit) Audit(e config.Event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, e)
}

func (r *recordingAudit) Events() []config.Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]config.Event(nil), r.events...)
}

const fileSendMsgID = "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6b"

// newFileSendFixture builds a send fixture with an offer table and a recording
// audit sink.
func newFileSendFixture(t *testing.T) (*sendFixture, *recordingAudit) {
	t.Helper()
	f := newSendFixture(t, defaultSendSettings(), "hostA")
	audit := &recordingAudit{}
	f.delivery.deps.Audit = audit
	logger := slog.New(slog.NewJSONHandler(f.log, nil))
	f.delivery.deps.Offers = newOfferTable(
		func() time.Time { return time.Now() },
		func() time.Duration { return 5 * time.Minute },
		func() time.Duration { return 30 * time.Minute },
		logger,
		func(offerSide) string { return "direct" },
	)
	return f, audit
}

func (f *sendFixture) sendFile(caller agentView, to string, file *localpb.FileMessage, msgID string) error {
	return f.delivery.sendWithin(context.Background(), caller, to, "", file, msgID,
		f.delivery.budgetAt(context.Background(), time.Now()))
}

// TestSendFileLocalOffer checks that an offer reaches the target as a file
// delivery and admits one entry per direction.
func TestSendFileLocalOffer(t *testing.T) {
	f, audit := newFileSendFixture(t)
	sender := f.addHandTarget("api-worker", newScriptedHandoff())
	targetHand := newScriptedHandoff()
	target := f.addHandTarget("frontend", targetHand)
	f.share(sender.ID, "t1")
	f.share(target.ID, "t1")

	offer := fullOffer("11111111-2222-4333-8444-555555555555")
	if err := f.sendFile(sender, "frontend@hostA", offer, fileSendMsgID); err != nil {
		t.Fatalf("sendFile: %v", err)
	}
	calls := targetHand.FileCalls()
	if len(calls) != 1 {
		t.Fatalf("target took %d file hand-offs, want 1", len(calls))
	}
	got := calls[0].Msg
	if !proto.Equal(got.File, offer) {
		t.Fatalf("delivery file = %v, want the offer", got.File)
	}
	if want := FormatUniqueFull(sender.Name, sender.Ref, [32]byte(f.peers.self)); got.SenderUniqueAddress != want {
		t.Fatalf("sender unique address = %q, want the full-fingerprint %q", got.SenderUniqueAddress, want)
	}
	if got.SenderFingerprint != [32]byte(f.peers.self) {
		t.Fatalf("sender fingerprint = %x, want this Broker's %x", got.SenderFingerprint, [32]byte(f.peers.self))
	}
	if got.SenderID != sender.ID {
		t.Fatalf("sender ID = %q, want %q", got.SenderID, sender.ID)
	}
	if len(audit.Events()) != 0 {
		t.Fatalf("a valid offer wrote %d audit records", len(audit.Events()))
	}
	out, ok := f.delivery.deps.Offers.entryFor(AgentID(sender.ID), offer.GetOfferId())
	if !ok || out.key.dir != outgoing {
		t.Fatalf("no outgoing entry for the sender: %v %v", out, ok)
	}
	in, ok := f.delivery.deps.Offers.entryFor(AgentID(target.ID), offer.GetOfferId())
	if !ok || in.key.dir != incoming {
		t.Fatalf("no incoming entry for the target: %v %v", in, ok)
	}
}

// TestSendFileLocalAcceptAndResult checks that a local accept moves both entries
// and a result ends both.
func TestSendFileLocalAcceptAndResult(t *testing.T) {
	f, _ := newFileSendFixture(t)
	offerer := f.addHandTarget("api-worker", newScriptedHandoff())
	receiver := f.addHandTarget("frontend", newScriptedHandoff())
	f.share(offerer.ID, "t1")
	f.share(receiver.ID, "t1")

	id := "11111111-2222-4333-8444-555555555555"
	if err := f.sendFile(offerer, "frontend@hostA", fullOffer(id), fileSendMsgID); err != nil {
		t.Fatalf("offer: %v", err)
	}
	accept := acceptMsg(id)
	if err := f.sendFile(receiver, "api-worker@hostA", accept, "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6c"); err != nil {
		t.Fatalf("accept: %v", err)
	}
	out, ok := f.delivery.deps.Offers.entryFor(AgentID(offerer.ID), id)
	if !ok || out.state != offerStateAccepted {
		t.Fatalf("the offering entry after accept = %v %v", out, ok)
	}
	result := resultMsg(id, "completed", "")
	if err := f.sendFile(receiver, "api-worker@hostA", result, "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6d"); err != nil {
		t.Fatalf("result: %v", err)
	}
	if _, ok := f.delivery.deps.Offers.entryFor(AgentID(offerer.ID), id); ok {
		t.Fatal("the offering entry survived the result")
	}
	if _, ok := f.delivery.deps.Offers.entryFor(AgentID(receiver.ID), id); ok {
		t.Fatal("the receiving entry survived the result")
	}
	if got := bytes.Count(f.log.Bytes(), []byte(EvFileTransferFinished)); got != 1 {
		t.Fatalf("a local transfer wrote %d run log lines, want 1", got)
	}
}

// TestSendFileLocalRecordsFullOtherAddress checks that a local offer records
// both directions' other side under the full-fingerprint unique address, so the
// receiver's accept addressed by the delivered sender_unique_address finds the
// entry and both accepted entries admit the full address a Transfer stream
// names.
func TestSendFileLocalRecordsFullOtherAddress(t *testing.T) {
	f, _ := newFileSendFixture(t)
	offerer := f.addHandTarget("api-worker", newScriptedHandoff())
	receiverHand := newScriptedHandoff()
	receiver := f.addHandTarget("frontend", receiverHand)
	f.share(offerer.ID, "t1")
	f.share(receiver.ID, "t1")

	id := "11111111-2222-4333-8444-555555555555"
	if err := f.sendFile(offerer, "frontend@hostA", fullOffer(id), fileSendMsgID); err != nil {
		t.Fatalf("offer: %v", err)
	}
	self := [32]byte(f.peers.self)
	out, ok := f.delivery.deps.Offers.entryFor(AgentID(offerer.ID), id)
	if !ok {
		t.Fatal("no outgoing entry for the offerer")
	}
	if want := FormatUniqueFull(receiver.Name, receiver.Ref, self); out.other != want {
		t.Fatalf("outgoing entry other = %q, want the full receiver address %q", out.other, want)
	}
	in, ok := f.delivery.deps.Offers.entryFor(AgentID(receiver.ID), id)
	if !ok {
		t.Fatal("no incoming entry for the receiver")
	}
	wantSender := FormatUniqueFull(offerer.Name, offerer.Ref, self)
	if in.other != wantSender {
		t.Fatalf("incoming entry other = %q, want the full sender address %q", in.other, wantSender)
	}
	calls := receiverHand.FileCalls()
	if len(calls) != 1 {
		t.Fatalf("the receiver took %d file hand-offs, want 1", len(calls))
	}
	delivered := calls[0].Msg.SenderUniqueAddress
	if delivered != wantSender {
		t.Fatalf("delivered sender_unique_address = %q, want %q", delivered, wantSender)
	}

	answerID := "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6c"
	if err := f.sendFile(receiver, delivered, acceptMsg(id), answerID); err != nil {
		t.Fatalf("accept addressed by the delivered address: %v", err)
	}
	if _, ok := f.delivery.deps.Offers.acceptedFor(AgentID(receiver.ID), delivered, id); !ok {
		t.Fatalf("the receiver's accepted entry is not found by %q", delivered)
	}
	if got, ok := f.delivery.deps.Offers.entryFor(AgentID(offerer.ID), id); !ok || got.state != offerStateAccepted {
		t.Fatalf("the offerer's entry after accept = %v %v, want accepted", got, ok)
	}
	if _, ok := f.delivery.deps.Offers.acceptedFor(AgentID(offerer.ID), FormatUniqueFull(receiver.Name, receiver.Ref, self), id); !ok {
		t.Fatal("the offerer's accepted entry is not found by the full receiver address")
	}
}

// TestSendFileSenderCancelsUnansweredOffer checks that a sender's cancellation
// of an offer the receiver has not answered reaches the receiver, ends both
// entries, writes no audit record and one run log line.
func TestSendFileSenderCancelsUnansweredOffer(t *testing.T) {
	f, audit := newFileSendFixture(t)
	offerer := f.addHandTarget("api-worker", newScriptedHandoff())
	receiverHand := newScriptedHandoff()
	receiver := f.addHandTarget("frontend", receiverHand)
	f.share(offerer.ID, "t1")
	f.share(receiver.ID, "t1")

	id := "11111111-2222-4333-8444-555555555555"
	if err := f.sendFile(offerer, "frontend@hostA", fullOffer(id), fileSendMsgID); err != nil {
		t.Fatalf("offer: %v", err)
	}
	cancel := resultMsg(id, "cancelled", "cancelled")
	if err := f.sendFile(offerer, "frontend@hostA", cancel, "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6c"); err != nil {
		t.Fatalf("cancel of an unanswered offer: %v", err)
	}
	calls := receiverHand.FileCalls()
	if len(calls) != 2 {
		t.Fatalf("the receiver took %d file hand-offs, want the offer and the cancellation", len(calls))
	}
	if got := calls[1].Msg.File; !proto.Equal(got, cancel) {
		t.Fatalf("the receiver got %v, want the cancelled result", got)
	}
	if len(audit.Events()) != 0 {
		t.Fatalf("a valid cancellation wrote %d audit records", len(audit.Events()))
	}
	if _, ok := f.delivery.deps.Offers.entryFor(AgentID(offerer.ID), id); ok {
		t.Fatal("the offering entry survived the cancellation")
	}
	if _, ok := f.delivery.deps.Offers.entryFor(AgentID(receiver.ID), id); ok {
		t.Fatal("the receiving entry survived the cancellation")
	}
	wantCancelledOnce(t, f.log, "a sender's cancellation")
}

// TestSendFileExpiredResultEndsOffered checks that an expired result from the
// sender ends an offer the receiver has not answered.
func TestSendFileExpiredResultEndsOffered(t *testing.T) {
	f, audit := newFileSendFixture(t)
	offerer := f.addHandTarget("api-worker", newScriptedHandoff())
	receiver := f.addHandTarget("frontend", newScriptedHandoff())
	f.share(offerer.ID, "t1")
	f.share(receiver.ID, "t1")

	id := "11111111-2222-4333-8444-555555555555"
	if err := f.sendFile(offerer, "frontend@hostA", fullOffer(id), fileSendMsgID); err != nil {
		t.Fatalf("offer: %v", err)
	}
	if err := f.sendFile(offerer, "frontend@hostA", resultMsg(id, "expired", "expired"), "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6c"); err != nil {
		t.Fatalf("expired result on an offered entry: %v", err)
	}
	if len(audit.Events()) != 0 {
		t.Fatalf("an expired result wrote %d audit records", len(audit.Events()))
	}
	if _, ok := f.delivery.deps.Offers.entryFor(AgentID(offerer.ID), id); ok {
		t.Fatal("the offering entry survived the expired result")
	}
	if _, ok := f.delivery.deps.Offers.entryFor(AgentID(receiver.ID), id); ok {
		t.Fatal("the receiving entry survived the expired result")
	}
	if got := bytes.Count(f.log.Bytes(), []byte(EvFileTransferFinished)); got != 1 {
		t.Fatalf("run log lines = %d, want 1", got)
	}
}

// TestSendFileCompletedResultOnOfferedRefused checks that a completion for an
// offer the receiver has not accepted is refused, audited and leaves the entry.
func TestSendFileCompletedResultOnOfferedRefused(t *testing.T) {
	f, audit := newFileSendFixture(t)
	offerer := f.addHandTarget("api-worker", newScriptedHandoff())
	receiver := f.addHandTarget("frontend", newScriptedHandoff())
	f.share(offerer.ID, "t1")
	f.share(receiver.ID, "t1")

	id := "11111111-2222-4333-8444-555555555555"
	if err := f.sendFile(offerer, "frontend@hostA", fullOffer(id), fileSendMsgID); err != nil {
		t.Fatalf("offer: %v", err)
	}
	err := f.sendFile(receiver, "api-worker@hostA", resultMsg(id, "completed", ""), "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6c")
	if e, ok := err.(*Error); !ok || e.Code != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Fatalf("completed on an offered entry = %v, want invalid_argument", err)
	}
	events := audit.Events()
	if len(events) != 1 || events[0].Event != config.EventFileTransferRefused {
		t.Fatalf("audit events = %v, want one file_transfer_refused", events)
	}
	if got, ok := f.delivery.deps.Offers.entryFor(AgentID(receiver.ID), id); !ok || got.state != offerStateOffered {
		t.Fatalf("the receiving entry = %v %v, want offered", got, ok)
	}
	if got := bytes.Count(f.log.Bytes(), []byte(EvFileTransferFinished)); got != 0 {
		t.Fatalf("a refused result wrote %d run log lines", got)
	}
}

// newFileSendClockFixture builds a file send fixture whose offer table and
// delivery clock run on a fake clock.
func newFileSendClockFixture(t *testing.T) (*sendFixture, *recordingAudit, *fakeClock) {
	t.Helper()
	f, audit := newFileSendFixture(t)
	clock := newFakeClock(time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC))
	f.delivery.deps.Clock = clock.Now
	f.delivery.deps.Offers.now = clock.Now
	return f, audit, clock
}

// TestSendFileDeclineExpiredInExpiringPeriod checks that an incoming offered
// entry past its deadline still accepts the receiving agent's decline expired
// during the 30-second expiring period: the decline is forwarded to the
// offering agent, ends both entries and writes no audit record.
func TestSendFileDeclineExpiredInExpiringPeriod(t *testing.T) {
	f, audit, clock := newFileSendClockFixture(t)
	offererHand := newScriptedHandoff()
	offerer := f.addHandTarget("api-worker", offererHand)
	receiver := f.addHandTarget("frontend", newScriptedHandoff())
	f.share(offerer.ID, "t1")
	f.share(receiver.ID, "t1")

	id := "11111111-2222-4333-8444-555555555555"
	offer := fullOffer(id)
	offer.GetOffer().ExpiresInMs = 60_000
	if err := f.sendFile(offerer, "frontend@hostA", offer, fileSendMsgID); err != nil {
		t.Fatalf("offer: %v", err)
	}
	clock.Advance(61 * time.Second)
	decline := declineReasonMsg(id, "expired")
	if err := f.sendFile(receiver, "api-worker@hostA", decline, "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6c"); err != nil {
		t.Fatalf("decline expired during the expiring period = %v, want delivered", err)
	}
	calls := offererHand.FileCalls()
	if len(calls) != 1 {
		t.Fatalf("offerer took %d file hand-offs, want the decline", len(calls))
	}
	if got := calls[0].Msg.File; !proto.Equal(got, decline) {
		t.Fatalf("offerer got %v, want the decline expired", got)
	}
	if events := audit.Events(); len(events) != 0 {
		t.Fatalf("decline expired during the expiring period wrote %d audit records: %v", len(events), events)
	}
	if _, ok := f.delivery.deps.Offers.entryFor(AgentID(receiver.ID), id); ok {
		t.Fatal("the incoming entry survived the decline")
	}
	if _, ok := f.delivery.deps.Offers.entryFor(AgentID(offerer.ID), id); ok {
		t.Fatal("the outgoing entry survived the decline")
	}
}

// TestSendFileExpiringAnswersForwardedOverLink checks that the receiving
// Broker forwards a local agent's decline expired or result expired or
// cancelled for an incoming entry in its expiring period over the link to the
// peer, without an audit record.
func TestSendFileExpiringAnswersForwardedOverLink(t *testing.T) {
	id := "11111111-2222-4333-8444-555555555555"
	cases := []struct {
		name    string
		build   func() *localpb.FileMessage
		outcome string
	}{
		{"decline expired", func() *localpb.FileMessage { return declineReasonMsg(id, "expired") }, "declined"},
		{"result expired", func() *localpb.FileMessage { return resultMsg(id, "expired", "expired") }, "expired"},
		{"result cancelled", func() *localpb.FileMessage { return resultMsg(id, "cancelled", "cancelled") }, "cancelled"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newSendPeerFixture(t, pairing.RoleDialer)
			f.net.setUp(f.self, f.peer, true)
			clock := newFakeClock(time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC))
			f.delivery.deps.Clock = clock.Now
			var logBuf bytes.Buffer
			f.delivery.deps.Offers = newOfferTable(
				clock.Now,
				func() time.Duration { return 5 * time.Minute },
				func() time.Duration { return 30 * time.Minute },
				slog.New(slog.NewJSONHandler(&logBuf, nil)),
				func(offerSide) string { return "direct" },
			)
			audit := &recordingAudit{}
			f.delivery.deps.Audit = audit
			target := agentView{
				ID:      "bbbbbb" + strings.Repeat("0", 58),
				Name:    "frontend",
				Ref:     "bbbbbb",
				Address: FormatUnique("frontend", "bbbbbb", [32]byte(f.self)),
				Account: "bob",
			}
			f.share(target.ID, "t1")
			f.member(remoteMember{Name: "sender", Ref: "aaaaaa"}, "t1")

			key := offerKey{side: offerSide(f.peer.String()), sender: "sender\x00aaaaaa", offerID: id, dir: incoming}
			entry := offerEntry{
				key:          key,
				local:        AgentID(target.ID),
				localAddress: target.Address,
				accountKey:   2,
				other:        FormatUniqueFull("sender", "aaaaaa", [32]byte(f.peer)),
				delivery:     "inline",
				size:         512,
				name:         "report.bin",
				mediaType:    "application/octet-stream",
				state:        offerStateOffered,
				offeredAt:    clock.Now(),
				offersUntil:  clock.Now().Add(time.Minute),
				messageID:    sendPeerMsgID,
			}
			if err := f.delivery.deps.Offers.admit(entry, clock.Now()); err != nil {
				t.Fatalf("admit: %v", err)
			}
			clock.Advance(61 * time.Second)

			msg := tc.build()
			answerID := "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6c"
			var got deliverRequest
			f.handle(deliveredAnswer(t, &got))
			if err := f.delivery.sendWithin(context.Background(), target, "sender@hostB", "", msg, answerID,
				f.delivery.budgetAt(context.Background(), time.Now())); err != nil {
				t.Fatalf("%s during the expiring period = %v, want forwarded", tc.name, err)
			}
			if !proto.Equal(got.File, msg) {
				t.Fatalf("the peer got %v, want %v", got.File, msg)
			}
			if got.MessageID != answerID || got.SenderName != target.Name || got.SenderRef != target.Ref {
				t.Fatalf("forwarded request = %+v, want message %s from %s [%s]", got, answerID, target.Name, target.Ref)
			}
			if events := audit.Events(); len(events) != 0 {
				t.Fatalf("%s during the expiring period wrote %d audit records: %v", tc.name, len(events), events)
			}
			if _, ok := f.delivery.deps.Offers.entryFor(AgentID(target.ID), id); ok {
				t.Fatalf("the incoming entry survived %s", tc.name)
			}
			if want := []byte(`"outcome":"` + tc.outcome + `"`); !bytes.Contains(logBuf.Bytes(), want) {
				t.Fatalf("run log = %s, want outcome %s", logBuf.Bytes(), tc.outcome)
			}
		})
	}
}

// TestSendFileAcceptInExpiringPeriodRefused checks that an accept for an
// offered entry in its expiring period is refused invalid_argument and audited
// as file_transfer_refused, leaving the entry until its grace ends.
func TestSendFileAcceptInExpiringPeriodRefused(t *testing.T) {
	f, audit, clock := newFileSendClockFixture(t)
	offerer := f.addHandTarget("api-worker", newScriptedHandoff())
	receiver := f.addHandTarget("frontend", newScriptedHandoff())
	f.share(offerer.ID, "t1")
	f.share(receiver.ID, "t1")

	id := "11111111-2222-4333-8444-555555555555"
	offer := fullOffer(id)
	offer.GetOffer().ExpiresInMs = 60_000
	if err := f.sendFile(offerer, "frontend@hostA", offer, fileSendMsgID); err != nil {
		t.Fatalf("offer: %v", err)
	}
	clock.Advance(61 * time.Second)
	err := f.sendFile(receiver, "api-worker@hostA", acceptMsg(id), "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6c")
	if e, ok := err.(*Error); !ok || e.Code != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Fatalf("accept in the expiring period = %v, want invalid_argument", err)
	}
	events := audit.Events()
	if len(events) != 1 || events[0].Event != config.EventFileTransferRefused {
		t.Fatalf("audit events = %v, want one file_transfer_refused", events)
	}
	if got, ok := f.delivery.deps.Offers.entryFor(AgentID(receiver.ID), id); !ok || got.state != offerStateOffered {
		t.Fatalf("the incoming entry after the refused accept = %v %v, want offered", got, ok)
	}
	clock.Advance(30 * time.Second)
	if _, ok := f.delivery.deps.Offers.entryFor(AgentID(receiver.ID), id); ok {
		t.Fatal("the entry outlived the expiring period")
	}
	if events := audit.Events(); len(events) != 1 {
		t.Fatalf("audit events after the expiry = %d, want 1", len(events))
	}
}

// TestSendFileExpiringOfferEndsAfterGraceWithoutAudit checks that an offered
// entry in its expiring period stays offered until the 30 seconds pass, then
// ends expired with no audit record.
func TestSendFileExpiringOfferEndsAfterGraceWithoutAudit(t *testing.T) {
	f, audit, clock := newFileSendClockFixture(t)
	offerer := f.addHandTarget("api-worker", newScriptedHandoff())
	receiver := f.addHandTarget("frontend", newScriptedHandoff())
	f.share(offerer.ID, "t1")
	f.share(receiver.ID, "t1")

	id := "11111111-2222-4333-8444-555555555555"
	offer := fullOffer(id)
	offer.GetOffer().ExpiresInMs = 60_000
	if err := f.sendFile(offerer, "frontend@hostA", offer, fileSendMsgID); err != nil {
		t.Fatalf("offer: %v", err)
	}
	clock.Advance(60*time.Second + 29*time.Second)
	if got, ok := f.delivery.deps.Offers.entryFor(AgentID(receiver.ID), id); !ok || got.state != offerStateOffered {
		t.Fatalf("the incoming entry at 29 seconds = %v %v, want offered", got, ok)
	}
	clock.Advance(2 * time.Second)
	if _, ok := f.delivery.deps.Offers.entryFor(AgentID(receiver.ID), id); ok {
		t.Fatal("the entry outlived the 30-second expiring period")
	}
	if events := audit.Events(); len(events) != 0 {
		t.Fatalf("the expiry wrote %d audit records: %v", len(events), events)
	}
	if got := bytes.Count(f.log.Bytes(), []byte(`"outcome":"expired"`)); got != 1 {
		t.Fatalf("the expiry wrote %d expired run log lines, want 1", got)
	}
}

// TestSendFileCheckFailureAudited checks that a malformed offer is refused with
// invalid_argument, audited, and never handed over.
func TestSendFileCheckFailureAudited(t *testing.T) {
	f, audit := newFileSendFixture(t)
	sender := f.addHandTarget("api-worker", newScriptedHandoff())
	hand := newScriptedHandoff()
	target := f.addHandTarget("frontend", hand)
	f.share(sender.ID, "t1")
	f.share(target.ID, "t1")

	bad := fullOffer("11111111-2222-4333-8444-555555555555")
	bad.GetOffer().Name = "a/b"
	bad.GetOffer().Path = "/x/a/b"
	err := f.sendFile(sender, "frontend@hostA", bad, fileSendMsgID)
	if err == nil {
		t.Fatal("a malformed offer was sent")
	}
	if e, ok := err.(*Error); !ok || e.Code != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Fatalf("error = %v, want invalid_argument", err)
	}
	if len(hand.FileCalls()) != 0 {
		t.Fatal("a malformed offer reached the target")
	}
	events := audit.Events()
	if len(events) != 1 {
		t.Fatalf("audit events = %d, want 1", len(events))
	}
	ev := events[0]
	if ev.Event != config.EventFileTransferRefused || ev.Actor != sender.Address || ev.Target == nil || ev.Target.Address != sender.Address {
		t.Fatalf("audit record = %+v", ev)
	}
	if !strings.Contains(ev.Detail, "name") || strings.Contains(ev.Detail, "a/b") {
		t.Fatalf("detail = %q, want the member name and not its value", ev.Detail)
	}
	if ev.MergeKey != "invalid_argument" {
		t.Fatalf("merge key = %q, want invalid_argument", ev.MergeKey)
	}
}

// TestSendFileLocalQuota checks REQ-file-transfer-114: beyond the per-pair
// bucket the sending agent gets quota_exceeded, and a third agent still reaches
// the target.
func TestSendFileLocalQuota(t *testing.T) {
	f, _ := newFileSendFixture(t)
	sender := f.addHandTarget("api-worker", newScriptedHandoff())
	third := f.addHandTarget("worker-3", newScriptedHandoff())
	target := f.addHandTarget("frontend", newScriptedHandoff())
	for _, a := range []agentView{sender, third, target} {
		f.share(a.ID, "t1")
	}
	offerID := func(i int) string { return fmt.Sprintf("11111111-2222-4333-8444-%012x", i) }
	msgID := func(i int) string { return fmt.Sprintf("3f2a1c4e-5b6d-4e8f-9a0b-%012x", i) }
	for i := 0; i < inboundLimitBurst; i++ {
		if err := f.sendFile(sender, "frontend@hostA", fullOffer(offerID(i)), msgID(i)); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
	}
	err := f.sendFile(sender, "frontend@hostA", fullOffer(offerID(99)), msgID(99))
	if e, ok := err.(*Error); !ok || e.Code != localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED {
		t.Fatalf("the 11th offer = %v, want quota_exceeded", err)
	}
	if err := f.sendFile(third, "frontend@hostA", fullOffer(offerID(100)), msgID(100)); err != nil {
		t.Fatalf("a third agent's offer was refused: %v", err)
	}
}

// TestSendFileToPeerBody checks that a file Send to a peer carries the file body
// and the offer's sender_id.
func TestSendFileToPeerBody(t *testing.T) {
	f := newSendPeerFixture(t, pairing.RoleDialer)
	f.net.setUp(f.self, f.peer, true)
	f.delivery.deps.Offers = newOfferTable(
		func() time.Time { return time.Now() },
		func() time.Duration { return 5 * time.Minute },
		func() time.Duration { return 30 * time.Minute },
		nil,
		func(offerSide) string { return "direct" },
	)
	caller := f.caller("api-worker", "aaaaaa")
	caller.Address = FormatUnique(caller.Name, caller.Ref, [32]byte(f.self))
	f.share(caller.ID, "t1")
	f.member(remoteMember{Name: "frontend", Ref: "bbbbbb"}, "t1")

	var got *deliverRequest
	f.handle(func(_ context.Context, _ peerID, fr link.Frame) link.Frame {
		req, err := decodeDeliverRequest(fr)
		if err != nil {
			t.Errorf("the receiver could not decode the file request: %v", err)
			return encodeDeliverResult(err)
		}
		got = &req
		return encodeDeliverResult(nil)
	})

	offer := fullOffer("11111111-2222-4333-8444-555555555555")
	now := time.Now()
	err := f.delivery.sendToPeer(context.Background(), peerSend{
		Caller:    caller,
		Peer:      f.peer,
		Addr:      parsedAddress{Name: "frontend", Alias: "hostB"},
		MessageID: sendPeerMsgID,
		File:      offer,
		Budget:    sendBudget{Start: now, Deadline: now.Add(f.settings.Send().RequestTimeout)},
	})
	if err != nil {
		t.Fatalf("sendToPeer: %v", err)
	}
	if got == nil || got.File == nil {
		t.Fatalf("the peer decoded no file message: %v", got)
	}
	if !proto.Equal(got.File, offer) {
		t.Fatalf("decoded file = %v, want the offer", got.File)
	}
	if got.SenderID != caller.ID {
		t.Fatalf("sender_id = %q, want %q", got.SenderID, caller.ID)
	}
	if self := f.delivery.selfFingerprintHex(); got.FileURL != offerURL(self, offer.GetOfferId()) {
		t.Fatalf("offer url = %q, want %q", got.FileURL, offerURL(self, offer.GetOfferId()))
	}
	if _, ok := f.delivery.deps.Offers.entryFor(AgentID(caller.ID), offer.GetOfferId()); !ok {
		t.Fatal("the outgoing entry was not admitted")
	}
}

// TestSendFileResendSameMessageID checks that a resend under the same message id
// gets the first outcome and reaches the receiver once.
func TestSendFileResendSameMessageID(t *testing.T) {
	f, audit := newFileSendFixture(t)
	sender := f.addHandTarget("api-worker", newScriptedHandoff())
	hand := newScriptedHandoff()
	target := f.addHandTarget("frontend", hand)
	f.share(sender.ID, "t1")
	f.share(target.ID, "t1")

	offer := fullOffer("11111111-2222-4333-8444-555555555555")
	if err := f.sendFile(sender, "frontend@hostA", offer, fileSendMsgID); err != nil {
		t.Fatalf("first send: %v", err)
	}
	if err := f.sendFile(sender, "frontend@hostA", offer, fileSendMsgID); err != nil {
		t.Fatalf("resend: %v", err)
	}
	if len(hand.FileCalls()) != 1 {
		t.Fatalf("resend reached the target %d times, want 1", len(hand.FileCalls()))
	}
	if len(audit.Events()) != 0 {
		t.Fatalf("a resend wrote %d audit records", len(audit.Events()))
	}
}

// TestSendFileOfferIDUnderOtherMessageID checks that reusing an offer id under
// another message id is refused and audited.
func TestSendFileOfferIDUnderOtherMessageID(t *testing.T) {
	f, audit := newFileSendFixture(t)
	sender := f.addHandTarget("api-worker", newScriptedHandoff())
	hand := newScriptedHandoff()
	target := f.addHandTarget("frontend", hand)
	f.share(sender.ID, "t1")
	f.share(target.ID, "t1")

	offer := fullOffer("11111111-2222-4333-8444-555555555555")
	if err := f.sendFile(sender, "frontend@hostA", offer, fileSendMsgID); err != nil {
		t.Fatalf("first send: %v", err)
	}
	err := f.sendFile(sender, "frontend@hostA", offer, "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6c")
	if e, ok := err.(*Error); !ok || e.Code != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Fatalf("reuse under another message id = %v, want invalid_argument", err)
	}
	if len(hand.FileCalls()) != 1 {
		t.Fatalf("the refused reuse reached the target")
	}
	events := audit.Events()
	if len(events) != 1 || !strings.Contains(events[0].Detail, "offer_id") {
		t.Fatalf("audit records = %+v", events)
	}
}

// TestSendFileMalformedMessageID checks that a message id that is not a canonical
// UUID is refused.
func TestSendFileMalformedMessageID(t *testing.T) {
	f, _ := newFileSendFixture(t)
	sender := f.addHandTarget("api-worker", newScriptedHandoff())
	hand := newScriptedHandoff()
	target := f.addHandTarget("frontend", hand)
	f.share(sender.ID, "t1")
	f.share(target.ID, "t1")
	err := f.sendFile(sender, "frontend@hostA", fullOffer("11111111-2222-4333-8444-555555555555"), "not-a-uuid")
	if e, ok := err.(*Error); !ok || e.Code != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Fatalf("malformed message id = %v, want invalid_argument", err)
	}
	if len(hand.FileCalls()) != 0 {
		t.Fatal("a malformed message id reached the target")
	}
}

// TestSendFileResendAfterEndedOffer checks that a resend of a file message whose
// offer has ended gets the stored outcome and is not delivered or audited again.
func TestSendFileResendAfterEndedOffer(t *testing.T) {
	f, audit := newFileSendFixture(t)
	offerer := f.addHandTarget("api-worker", newScriptedHandoff())
	receiver := f.addHandTarget("frontend", newScriptedHandoff())
	f.share(offerer.ID, "t1")
	f.share(receiver.ID, "t1")

	id := "11111111-2222-4333-8444-555555555555"
	offer := fullOffer(id)
	if err := f.sendFile(offerer, "frontend@hostA", offer, fileSendMsgID); err != nil {
		t.Fatalf("offer: %v", err)
	}
	if err := f.sendFile(receiver, "api-worker@hostA", acceptMsg(id), "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6c"); err != nil {
		t.Fatalf("accept: %v", err)
	}
	content := &localpb.FileMessage{OfferId: id, Kind: &localpb.FileMessage_Content{Content: &localpb.FileContent{
		Token: make([]byte, 32), Raw: make([]byte, 512), Name: "report.bin", MediaType: "application/octet-stream",
	}}}
	contentID := "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6d"
	if err := f.sendFile(offerer, "frontend@hostA", content, contentID); err != nil {
		t.Fatalf("content: %v", err)
	}
	if err := f.sendFile(receiver, "api-worker@hostA", resultMsg(id, "completed", ""), "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6e"); err != nil {
		t.Fatalf("result: %v", err)
	}
	if _, ok := f.delivery.deps.Offers.entryFor(AgentID(offerer.ID), id); ok {
		t.Fatal("the offering entry survived the result")
	}
	if err := f.sendFile(offerer, "frontend@hostA", content, contentID); err != nil {
		t.Fatalf("resend after the offer ended: %v", err)
	}
	if len(audit.Events()) != 0 {
		t.Fatalf("the resend wrote %d audit records", len(audit.Events()))
	}
}

// TestSendFileExclusiveWithText checks that a send carries a message or a file,
// not both.
func TestSendFileExclusiveWithText(t *testing.T) {
	f, _ := newFileSendFixture(t)
	sender := f.addHandTarget("api-worker", newScriptedHandoff())
	target := f.addHandTarget("frontend", newScriptedHandoff())
	f.share(sender.ID, "t1")
	f.share(target.ID, "t1")
	err := f.delivery.sendWithin(context.Background(), sender, "frontend@hostA", "hello",
		fullOffer("11111111-2222-4333-8444-555555555555"), fileSendMsgID,
		f.delivery.budgetAt(context.Background(), time.Now()))
	if e, ok := err.(*Error); !ok || e.Code != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Fatalf("both message and file = %v, want invalid_argument", err)
	}
}

// TestSendFileDeliveryUnknownKeepsOffer checks that a delivery_unknown leaves
// the offer admitted, stores nothing, and lets a resend reach the peer.
func TestSendFileDeliveryUnknownKeepsOffer(t *testing.T) {
	f := newSendPeerFixture(t, pairing.RoleDialer)
	f.net.setUp(f.self, f.peer, true)
	f.delivery.deps.Offers = newOfferTable(
		func() time.Time { return time.Now() },
		func() time.Duration { return 5 * time.Minute },
		func() time.Duration { return 30 * time.Minute },
		nil,
		func(offerSide) string { return "direct" },
	)
	audit := &recordingAudit{}
	f.delivery.deps.Audit = audit
	caller := f.caller("api-worker", "aaaaaa")
	caller.Address = FormatUnique(caller.Name, caller.Ref, [32]byte(f.self))
	f.share(caller.ID, "t1")
	f.member(remoteMember{Name: "frontend", Ref: "bbbbbb"}, "t1")
	f.handle(deliveredAnswer(t, nil))

	settings := f.settings.Send()
	settings.RequestTimeout = 400 * time.Millisecond
	f.settings.SetSettings(settings)
	f.net.dropReplies(f.self, f.peer, 1)

	offer := fullOffer("11111111-2222-4333-8444-555555555555")
	err := f.delivery.sendWithin(context.Background(), caller, "frontend@hostB", "", offer, sendPeerMsgID,
		f.delivery.budgetAt(context.Background(), time.Now()))
	if e, ok := err.(*Error); !ok || e.Code != localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN {
		t.Fatalf("first send = %v, want delivery_unknown", err)
	}
	if _, ok := f.delivery.deps.Offers.entryFor(AgentID(caller.ID), offer.GetOfferId()); !ok {
		t.Fatal("the offer was discarded on delivery_unknown")
	}

	settings = f.settings.Send()
	settings.RequestTimeout = 2 * time.Second
	f.settings.SetSettings(settings)
	f.net.setUp(f.self, f.peer, true)
	if err := f.delivery.sendWithin(context.Background(), caller, "frontend@hostB", "", offer, sendPeerMsgID,
		f.delivery.budgetAt(context.Background(), time.Now())); err != nil {
		t.Fatalf("resend = %v, want success", err)
	}
	if got := len(f.net.requests(f.self, f.peer)); got != 2 {
		t.Fatalf("the peer saw %d requests, want 2", got)
	}
	if len(audit.Events()) != 0 {
		t.Fatalf("the send wrote %d audit records", len(audit.Events()))
	}
	if _, ok := f.delivery.deps.Offers.entryFor(AgentID(caller.ID), offer.GetOfferId()); !ok {
		t.Fatal("the offer was discarded after the resend")
	}
}

// TestSendFileAcceptUnreachableStaysOffered checks that an accept that is not
// sent leaves its entry offered.
func TestSendFileAcceptUnreachableStaysOffered(t *testing.T) {
	f := newSendPeerFixture(t, pairing.RoleDialer)
	f.delivery.deps.Offers = newOfferTable(
		func() time.Time { return time.Now() },
		func() time.Duration { return 5 * time.Minute },
		func() time.Duration { return 30 * time.Minute },
		nil,
		func(offerSide) string { return "direct" },
	)
	caller := f.caller("frontend", "bbbbbb")
	caller.Address = FormatUnique(caller.Name, caller.Ref, [32]byte(f.self))
	f.share(caller.ID, "t1")
	f.member(remoteMember{Name: "sender", Ref: "aaaaaa"}, "t1")

	id := "11111111-2222-4333-8444-555555555555"
	key := offerKey{side: offerSide(f.peer.String()), sender: "sender\x00aaaaaa", offerID: id, dir: incoming}
	entry := offerEntry{
		key:          key,
		local:        AgentID(caller.ID),
		localAddress: caller.Address,
		accountKey:   2,
		other:        FormatUniqueFull("sender", "aaaaaa", [32]byte(f.peer)),
		delivery:     "inline",
		size:         512,
		name:         "report.bin",
		mediaType:    "application/octet-stream",
		state:        offerStateOffered,
		offeredAt:    time.Now(),
		offersUntil:  time.Now().Add(30 * time.Minute),
		messageID:    sendPeerMsgID,
	}
	if err := f.delivery.deps.Offers.admit(entry, time.Now()); err != nil {
		t.Fatalf("admit: %v", err)
	}
	settings := f.settings.Send()
	settings.RequestTimeout = 200 * time.Millisecond
	f.settings.SetSettings(settings)
	err := f.delivery.sendWithin(context.Background(), caller, "sender@hostB", "", acceptMsg(id), "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6c",
		f.delivery.budgetAt(context.Background(), time.Now()))
	if e, ok := err.(*Error); !ok || e.Code != localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE {
		t.Fatalf("accept = %v, want peer_unreachable", err)
	}
	got, ok := f.delivery.deps.Offers.entryFor(AgentID(caller.ID), id)
	if !ok || got.state != offerStateOffered {
		t.Fatalf("the entry after the failed accept = %v %v", got, ok)
	}
}

// TestSendFileOffererAcceptRefused checks that the offering agent may not accept
// its own offer.
func TestSendFileOffererAcceptRefused(t *testing.T) {
	f, audit := newFileSendFixture(t)
	offerer := f.addHandTarget("api-worker", newScriptedHandoff())
	receiver := f.addHandTarget("frontend", newScriptedHandoff())
	f.share(offerer.ID, "t1")
	f.share(receiver.ID, "t1")
	id := "11111111-2222-4333-8444-555555555555"
	if err := f.sendFile(offerer, "frontend@hostA", fullOffer(id), fileSendMsgID); err != nil {
		t.Fatalf("offer: %v", err)
	}
	err := f.sendFile(offerer, "frontend@hostA", acceptMsg(id), "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6c")
	if e, ok := err.(*Error); !ok || e.Code != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Fatalf("the offerer's own accept = %v, want invalid_argument", err)
	}
	if len(audit.Events()) != 1 {
		t.Fatalf("audit events = %d, want 1", len(audit.Events()))
	}
	got, _ := f.delivery.deps.Offers.entryFor(AgentID(offerer.ID), id)
	if got == nil || got.state != offerStateOffered {
		t.Fatalf("the entry after the refused accept = %v", got)
	}
}

// TestSendFileThirdAgentAcceptRefused checks that an agent with no entry for the
// offer may not accept it.
func TestSendFileThirdAgentAcceptRefused(t *testing.T) {
	f, audit := newFileSendFixture(t)
	offerer := f.addHandTarget("api-worker", newScriptedHandoff())
	receiver := f.addHandTarget("frontend", newScriptedHandoff())
	third := f.addHandTarget("worker-3", newScriptedHandoff())
	for _, a := range []agentView{offerer, receiver, third} {
		f.share(a.ID, "t1")
	}
	id := "11111111-2222-4333-8444-555555555555"
	if err := f.sendFile(offerer, "frontend@hostA", fullOffer(id), fileSendMsgID); err != nil {
		t.Fatalf("offer: %v", err)
	}
	err := f.sendFile(third, "api-worker@hostA", acceptMsg(id), "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6c")
	if e, ok := err.(*Error); !ok || e.Code != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Fatalf("a third agent's accept = %v, want invalid_argument", err)
	}
	if len(audit.Events()) != 1 {
		t.Fatalf("audit events = %d, want 1", len(audit.Events()))
	}
}

// TestSendFileSameMessageIDOtherAgentNotDeduped checks that the resend store is
// keyed by the sending agent, so another agent's message id is processed.
func TestSendFileSameMessageIDOtherAgentNotDeduped(t *testing.T) {
	f, audit := newFileSendFixture(t)
	sender := f.addHandTarget("api-worker", newScriptedHandoff())
	third := f.addHandTarget("worker-3", newScriptedHandoff())
	target := f.addHandTarget("frontend", newScriptedHandoff())
	for _, a := range []agentView{sender, third, target} {
		f.share(a.ID, "t1")
	}
	if err := f.sendFile(sender, "frontend@hostA", fullOffer("11111111-2222-4333-8444-555555555551"), fileSendMsgID); err != nil {
		t.Fatalf("first send: %v", err)
	}
	bad := fullOffer("11111111-2222-4333-8444-555555555552")
	bad.GetOffer().Name = "a/b"
	bad.GetOffer().Path = "/x/a/b"
	err := f.sendFile(third, "frontend@hostA", bad, fileSendMsgID)
	if e, ok := err.(*Error); !ok || e.Code != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Fatalf("another agent's message id = %v, want invalid_argument", err)
	}
	if len(audit.Events()) != 1 {
		t.Fatalf("audit events = %d, want 1", len(audit.Events()))
	}
}

// TestSendFileRefusedResend checks that a refused message resent under the same
// message id gets the same error with no second audit record.
func TestSendFileRefusedResend(t *testing.T) {
	f, audit := newFileSendFixture(t)
	sender := f.addHandTarget("api-worker", newScriptedHandoff())
	hand := newScriptedHandoff()
	target := f.addHandTarget("frontend", hand)
	f.share(sender.ID, "t1")
	f.share(target.ID, "t1")
	bad := fullOffer("11111111-2222-4333-8444-555555555555")
	bad.GetOffer().Name = "a/b"
	bad.GetOffer().Path = "/x/a/b"
	for i := 0; i < 2; i++ {
		err := f.sendFile(sender, "frontend@hostA", bad, fileSendMsgID)
		if e, ok := err.(*Error); !ok || e.Code != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
			t.Fatalf("send %d = %v, want invalid_argument", i, err)
		}
	}
	if len(hand.FileCalls()) != 0 {
		t.Fatal("a refused message reached the target")
	}
	if len(audit.Events()) != 1 {
		t.Fatalf("audit events = %d, want 1", len(audit.Events()))
	}
}

// TestSendFileLocalDedupeShareEvicts checks that an account's resend store
// evicts its own oldest entry instead of refusing a send.
func TestSendFileLocalDedupeShareEvicts(t *testing.T) {
	old := maxDedupeEntriesPerSource
	maxDedupeEntriesPerSource = 2
	defer func() { maxDedupeEntriesPerSource = old }()

	f, _ := newFileSendFixture(t)
	sender := f.addHandTarget("api-worker", newScriptedHandoff())
	hand := newScriptedHandoff()
	target := f.addHandTarget("frontend", hand)
	f.share(sender.ID, "t1")
	f.share(target.ID, "t1")

	offerID := func(i int) string { return fmt.Sprintf("11111111-2222-4333-8444-%012x", i) }
	msgID := func(i int) string { return fmt.Sprintf("3f2a1c4e-5b6d-4e8f-9a0b-%012x", i) }
	for i := 0; i < 3; i++ {
		if err := f.sendFile(sender, "frontend@hostA", fullOffer(offerID(i)), msgID(i)); err != nil {
			t.Fatalf("send %d = %v, want success", i, err)
		}
	}
	if got := len(hand.FileCalls()); got != 3 {
		t.Fatalf("the target took %d offers, want 3", got)
	}
	// The oldest entry was evicted, so its resend is delivered again.
	if err := f.sendFile(sender, "frontend@hostA", fullOffer(offerID(0)), msgID(0)); err != nil {
		t.Fatalf("resend of the evicted entry = %v, want success", err)
	}
	if got := len(hand.FileCalls()); got != 4 {
		t.Fatalf("the evicted entry was answered from the store: %d offers, want 4", got)
	}
}

// gatedFileHand blocks a file hand-off until release, so a test can deliver a
// message that follows while the first is in flight.
type gatedFileHand struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
	result  handResult
}

func newGatedFileHand() *gatedFileHand {
	return &gatedFileHand{started: make(chan struct{}), release: make(chan struct{}), result: handWritten}
}

func (h *gatedFileHand) Hand(context.Context, string, string, string, time.Duration) handResult {
	return handWritten
}

func (h *gatedFileHand) HandFile(ctx context.Context, _ fileHandoffMessage, _ time.Duration) handResult {
	h.once.Do(func() { close(h.started) })
	select {
	case <-h.release:
		return h.result
	case <-ctx.Done():
		return handNotWritten
	}
}

func contentMessage(id string, size int) *localpb.FileMessage {
	return &localpb.FileMessage{OfferId: id, Kind: &localpb.FileMessage_Content{Content: &localpb.FileContent{
		Token: make([]byte, 32), Raw: make([]byte, size), Name: "report.bin", MediaType: "application/octet-stream",
	}}}
}

// TestSendFileAcceptAndContentRaceLocal checks that an accept moves its entry
// before the hand-off, so content sent at once finds the accepted state.
func TestSendFileAcceptAndContentRaceLocal(t *testing.T) {
	f, _ := newFileSendFixture(t)
	gate := newGatedFileHand()
	offerer := f.addHandTarget("api-worker", gate)
	hand := newScriptedHandoff()
	receiver := f.addHandTarget("frontend", hand)
	f.share(offerer.ID, "t1")
	f.share(receiver.ID, "t1")

	id := "11111111-2222-4333-8444-555555555555"
	if err := f.sendFile(offerer, "frontend@hostA", fullOffer(id), fileSendMsgID); err != nil {
		t.Fatalf("offer: %v", err)
	}
	acceptDone := make(chan error, 1)
	go func() {
		acceptDone <- f.sendFile(receiver, "api-worker@hostA", acceptMsg(id), "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6c")
	}()
	<-gate.started
	if err := f.sendFile(offerer, "frontend@hostA", contentMessage(id, 512), "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6d"); err != nil {
		t.Fatalf("content while the accept is in flight: %v", err)
	}
	close(gate.release)
	if err := <-acceptDone; err != nil {
		t.Fatalf("accept: %v", err)
	}
	if got := len(hand.FileCalls()); got != 2 {
		t.Fatalf("the receiver took %d file deliveries, want the offer and the content", got)
	}
	entry, ok := f.delivery.deps.Offers.entryFor(AgentID(offerer.ID), id)
	if !ok || entry.state != offerStateAccepted {
		t.Fatalf("the entry after the race = %v %v", entry, ok)
	}
}

// TestSendFileAcceptFailuresLocal checks that an uncertain accept keeps the new
// state and a definite failure restores the previous one.
func TestSendFileAcceptFailuresLocal(t *testing.T) {
	cases := []struct {
		name  string
		hand  handResult
		code  localpb.ErrorCode
		state string
	}{
		{"uncertain keeps accepted", handUncertain, localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN, offerStateAccepted},
		{"not written restores offered", handNotWritten, localpb.ErrorCode_ERROR_CODE_INBOX_UNWRITABLE, offerStateOffered},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f, _ := newFileSendFixture(t)
			offerer := f.addHandTarget("api-worker", newScriptedHandoff(tc.hand))
			receiver := f.addHandTarget("frontend", newScriptedHandoff())
			f.share(offerer.ID, "t1")
			f.share(receiver.ID, "t1")
			id := "11111111-2222-4333-8444-555555555555"
			if err := f.sendFile(offerer, "frontend@hostA", fullOffer(id), fileSendMsgID); err != nil {
				t.Fatalf("offer: %v", err)
			}
			err := f.sendFile(receiver, "api-worker@hostA", acceptMsg(id), "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6c")
			if e, ok := err.(*Error); !ok || e.Code != tc.code {
				t.Fatalf("accept = %v, want %v", err, tc.code)
			}
			entry, ok := f.delivery.deps.Offers.entryFor(AgentID(offerer.ID), id)
			if !ok || entry.state != tc.state {
				t.Fatalf("the entry = %v %v, want %s", entry, ok, tc.state)
			}
		})
	}
}

// TestSendFileAcceptAndContentRaceLink checks the same race over the link.
func TestSendFileAcceptAndContentRaceLink(t *testing.T) {
	f := newSendPeerFixture(t, pairing.RoleDialer)
	f.net.setUp(f.self, f.peer, true)
	f.delivery.deps.Offers = newOfferTable(
		func() time.Time { return time.Now() },
		func() time.Duration { return 5 * time.Minute },
		func() time.Duration { return 30 * time.Minute },
		nil,
		func(offerSide) string { return "direct" },
	)
	hand := newScriptedHandoff()
	target := agentView{
		ID:      "bbbbbb" + strings.Repeat("0", 58),
		Name:    "frontend",
		Ref:     "bbbbbb",
		Address: FormatUnique("frontend", "bbbbbb", [32]byte(f.self)),
		Account: "bob",
		Hand:    hand,
	}
	f.delivery.deps.Agents = newFakeAgents(target)
	f.share(target.ID, "t1")
	f.member(remoteMember{Name: "sender", Ref: "aaaaaa"}, "t1")

	id := "11111111-2222-4333-8444-555555555555"
	key := offerKey{side: offerSide(f.peer.String()), sender: "sender\x00aaaaaa", offerID: id, dir: incoming}
	entry := offerEntry{
		key:          key,
		local:        AgentID(target.ID),
		localAddress: target.Address,
		accountKey:   2,
		other:        FormatUniqueFull("sender", "aaaaaa", [32]byte(f.peer)),
		delivery:     "inline",
		size:         512,
		name:         "report.bin",
		mediaType:    "application/octet-stream",
		state:        offerStateOffered,
		offeredAt:    time.Now(),
		offersUntil:  time.Now().Add(30 * time.Minute),
		messageID:    sendPeerMsgID,
	}
	if err := f.delivery.deps.Offers.admit(entry, time.Now()); err != nil {
		t.Fatalf("admit: %v", err)
	}
	gate := make(chan struct{})
	started := make(chan struct{})
	var once sync.Once
	f.handle(func(ctx context.Context, _ peerID, _ link.Frame) link.Frame {
		once.Do(func() { close(started) })
		select {
		case <-gate:
		case <-ctx.Done():
		}
		return encodeDeliverResult(nil)
	})
	acceptDone := make(chan error, 1)
	go func() {
		acceptDone <- f.delivery.sendWithin(context.Background(), target, "sender@hostB", "", acceptMsg(id),
			"3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6c", f.delivery.budgetAt(context.Background(), time.Now()))
	}()
	<-started
	frame, err := encodeDeliverRequest(deliverRequest{
		MessageID:   "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6d",
		SenderName:  "sender",
		SenderRef:   "aaaaaa",
		TargetName:  target.Name,
		TargetRef:   target.Ref,
		Remaining:   2 * time.Second,
		File:        contentMessage(id, 512),
		Fingerprint: f.peer.String(),
	})
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if detail, err := decodeDeliverResult(f.delivery.handleDeliver(context.Background(), f.peer, frame)); detail != nil || err != nil {
		t.Fatalf("content while the accept is in flight = %v %v", detail, err)
	}
	close(gate)
	if err := <-acceptDone; err != nil {
		t.Fatalf("accept: %v", err)
	}
	if got := len(hand.FileCalls()); got != 1 {
		t.Fatalf("the target took %d content deliveries, want 1", got)
	}
	if got, ok := f.delivery.deps.Offers.entryFor(AgentID(target.ID), id); !ok || got.state != offerStateAccepted {
		t.Fatalf("the entry after the race = %v %v", got, ok)
	}
}

// TestSendFileAcceptFailuresLink checks the uncertain and definite outcomes over
// the link.
func TestSendFileAcceptFailuresLink(t *testing.T) {
	cases := []struct {
		name  string
		code  localpb.ErrorCode
		state string
		reply func(context.Context) link.Frame
	}{
		{"uncertain keeps accepted", localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN, offerStateAccepted,
			func(ctx context.Context) link.Frame { <-ctx.Done(); return link.Frame{} }},
		{"refused restores offered", localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, offerStateOffered,
			func(context.Context) link.Frame {
				return encodeDeliverResult(notSent(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "no"))
			}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newSendPeerFixture(t, pairing.RoleDialer)
			f.net.setUp(f.self, f.peer, true)
			f.delivery.deps.Offers = newOfferTable(
				func() time.Time { return time.Now() },
				func() time.Duration { return 5 * time.Minute },
				func() time.Duration { return 30 * time.Minute },
				nil,
				func(offerSide) string { return "direct" },
			)
			target := agentView{
				ID:      "bbbbbb" + strings.Repeat("0", 58),
				Name:    "frontend",
				Ref:     "bbbbbb",
				Address: FormatUnique("frontend", "bbbbbb", [32]byte(f.self)),
				Account: "bob",
			}
			f.share(target.ID, "t1")
			f.member(remoteMember{Name: "sender", Ref: "aaaaaa"}, "t1")
			id := "11111111-2222-4333-8444-555555555555"
			key := offerKey{side: offerSide(f.peer.String()), sender: "sender\x00aaaaaa", offerID: id, dir: incoming}
			entry := offerEntry{
				key:          key,
				local:        AgentID(target.ID),
				localAddress: target.Address,
				accountKey:   2,
				other:        FormatUniqueFull("sender", "aaaaaa", [32]byte(f.peer)),
				delivery:     "inline",
				size:         512,
				name:         "report.bin",
				mediaType:    "application/octet-stream",
				state:        offerStateOffered,
				offeredAt:    time.Now(),
				offersUntil:  time.Now().Add(30 * time.Minute),
				messageID:    sendPeerMsgID,
			}
			if err := f.delivery.deps.Offers.admit(entry, time.Now()); err != nil {
				t.Fatalf("admit: %v", err)
			}
			f.handle(func(ctx context.Context, _ peerID, _ link.Frame) link.Frame {
				return tc.reply(ctx)
			})
			settings := f.settings.Send()
			settings.RequestTimeout = 300 * time.Millisecond
			f.settings.SetSettings(settings)
			err := f.delivery.sendWithin(context.Background(), target, "sender@hostB", "", acceptMsg(id),
				"3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6c", f.delivery.budgetAt(context.Background(), time.Now()))
			if e, ok := err.(*Error); !ok || e.Code != tc.code {
				t.Fatalf("accept = %v, want %v", err, tc.code)
			}
			if got, ok := f.delivery.deps.Offers.entryFor(AgentID(target.ID), id); !ok || got.state != tc.state {
				t.Fatalf("the entry = %v %v, want %s", got, ok, tc.state)
			}
		})
	}
}

// TestSendFileAnswerResendAfterDeliveryUnknown checks that a resend of the same
// answer under the same message id is accepted in the state the answer moved the
// entry to.
func TestSendFileAnswerResendAfterDeliveryUnknown(t *testing.T) {
	f := newSendPeerFixture(t, pairing.RoleDialer)
	f.net.setUp(f.self, f.peer, true)
	f.delivery.deps.Offers = newOfferTable(
		func() time.Time { return time.Now() },
		func() time.Duration { return 5 * time.Minute },
		func() time.Duration { return 30 * time.Minute },
		nil,
		func(offerSide) string { return "direct" },
	)
	target := agentView{
		ID:      "bbbbbb" + strings.Repeat("0", 58),
		Name:    "frontend",
		Ref:     "bbbbbb",
		Address: FormatUnique("frontend", "bbbbbb", [32]byte(f.self)),
		Account: "bob",
	}
	f.share(target.ID, "t1")
	f.member(remoteMember{Name: "sender", Ref: "aaaaaa"}, "t1")
	id := "11111111-2222-4333-8444-555555555555"
	key := offerKey{side: offerSide(f.peer.String()), sender: "sender\x00aaaaaa", offerID: id, dir: incoming}
	entry := offerEntry{
		key:          key,
		local:        AgentID(target.ID),
		localAddress: target.Address,
		accountKey:   2,
		other:        FormatUniqueFull("sender", "aaaaaa", [32]byte(f.peer)),
		delivery:     "inline",
		size:         512,
		name:         "report.bin",
		mediaType:    "application/octet-stream",
		state:        offerStateOffered,
		offeredAt:    time.Now(),
		offersUntil:  time.Now().Add(30 * time.Minute),
		messageID:    sendPeerMsgID,
	}
	if err := f.delivery.deps.Offers.admit(entry, time.Now()); err != nil {
		t.Fatalf("admit: %v", err)
	}
	var calls int32
	f.handle(func(ctx context.Context, _ peerID, _ link.Frame) link.Frame {
		if atomic.AddInt32(&calls, 1) == 1 {
			<-ctx.Done()
			return link.Frame{}
		}
		return encodeDeliverResult(nil)
	})
	settings := f.settings.Send()
	settings.RequestTimeout = 300 * time.Millisecond
	f.settings.SetSettings(settings)
	msgID := "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6c"
	err := f.delivery.sendWithin(context.Background(), target, "sender@hostB", "", acceptMsg(id), msgID,
		f.delivery.budgetAt(context.Background(), time.Now()))
	if e, ok := err.(*Error); !ok || e.Code != localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN {
		t.Fatalf("first accept = %v, want delivery_unknown", err)
	}
	settings = f.settings.Send()
	settings.RequestTimeout = 2 * time.Second
	f.settings.SetSettings(settings)
	if err := f.delivery.sendWithin(context.Background(), target, "sender@hostB", "", acceptMsg(id), msgID,
		f.delivery.budgetAt(context.Background(), time.Now())); err != nil {
		t.Fatalf("resend of the same answer = %v, want success", err)
	}
	if got, ok := f.delivery.deps.Offers.entryFor(AgentID(target.ID), id); !ok || got.state != offerStateAccepted {
		t.Fatalf("the entry = %v %v, want accepted", got, ok)
	}
}

// TestSendFileRacingAnswers checks that two answers for one entry deliver once:
// the first moves it and the second is refused.
func TestSendFileRacingAnswers(t *testing.T) {
	f, audit := newFileSendFixture(t)
	gate := newGatedFileHand()
	offerer := f.addHandTarget("api-worker", gate)
	hand := newScriptedHandoff()
	receiver := f.addHandTarget("frontend", hand)
	f.share(offerer.ID, "t1")
	f.share(receiver.ID, "t1")
	id := "11111111-2222-4333-8444-555555555555"
	if err := f.sendFile(offerer, "frontend@hostA", fullOffer(id), fileSendMsgID); err != nil {
		t.Fatalf("offer: %v", err)
	}
	first := make(chan error, 1)
	go func() {
		first <- f.sendFile(receiver, "api-worker@hostA", acceptMsg(id), "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6c")
	}()
	<-gate.started
	err := f.sendFile(receiver, "api-worker@hostA", acceptMsg(id), "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6d")
	if e, isErr := err.(*Error); !isErr || e.Code != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Fatalf("the second accept = %v, want invalid_argument", err)
	}
	close(gate.release)
	if err := <-first; err != nil {
		t.Fatalf("the first accept = %v, want success", err)
	}
	if got := len(hand.FileCalls()); got != 1 {
		t.Fatalf("the receiver took %d file deliveries, want the offer only", got)
	}
	if len(audit.Events()) != 1 {
		t.Fatalf("audit events = %d, want 1", len(audit.Events()))
	}
}

// TestSendFileResumableDefiniteFailureDiscards checks that a resend of an offer
// admitted before a delivery_unknown discards the entry when it fails
// definitely.
func TestSendFileResumableDefiniteFailureDiscards(t *testing.T) {
	f := newSendPeerFixture(t, pairing.RoleDialer)
	f.net.setUp(f.self, f.peer, true)
	f.delivery.deps.Offers = newOfferTable(
		func() time.Time { return time.Now() },
		func() time.Duration { return 5 * time.Minute },
		func() time.Duration { return 30 * time.Minute },
		nil,
		func(offerSide) string { return "direct" },
	)
	caller := f.caller("api-worker", "aaaaaa")
	caller.Address = FormatUnique(caller.Name, caller.Ref, [32]byte(f.self))
	f.share(caller.ID, "t1")
	f.member(remoteMember{Name: "frontend", Ref: "bbbbbb"}, "t1")
	var calls int32
	f.handle(func(ctx context.Context, _ peerID, _ link.Frame) link.Frame {
		if atomic.AddInt32(&calls, 1) == 1 {
			<-ctx.Done()
			return link.Frame{}
		}
		return encodeDeliverResult(notSent(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "no"))
	})
	settings := f.settings.Send()
	settings.RequestTimeout = 300 * time.Millisecond
	f.settings.SetSettings(settings)
	offer := fullOffer("11111111-2222-4333-8444-555555555555")
	err := f.delivery.sendWithin(context.Background(), caller, "frontend@hostB", "", offer, sendPeerMsgID,
		f.delivery.budgetAt(context.Background(), time.Now()))
	if e, ok := err.(*Error); !ok || e.Code != localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN {
		t.Fatalf("first send = %v, want delivery_unknown", err)
	}
	settings = f.settings.Send()
	settings.RequestTimeout = 2 * time.Second
	f.settings.SetSettings(settings)
	err = f.delivery.sendWithin(context.Background(), caller, "frontend@hostB", "", offer, sendPeerMsgID,
		f.delivery.budgetAt(context.Background(), time.Now()))
	if e, ok := err.(*Error); !ok || e.Code != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Fatalf("resend = %v, want the peer's invalid_argument", err)
	}
	if _, ok := f.delivery.deps.Offers.entryFor(AgentID(caller.ID), offer.GetOfferId()); ok {
		t.Fatal("the entry survived a definite failure of the resend")
	}
}

// TestSendFileAcceptContentThenResend checks that content arriving after an
// accepted offer does not overwrite the accept's record, so the same accept
// resent under the same message id is accepted.
func TestSendFileAcceptContentThenResend(t *testing.T) {
	f := newSendPeerFixture(t, pairing.RoleDialer)
	f.net.setUp(f.self, f.peer, true)
	f.delivery.deps.Offers = newOfferTable(
		func() time.Time { return time.Now() },
		func() time.Duration { return 5 * time.Minute },
		func() time.Duration { return 30 * time.Minute },
		nil,
		func(offerSide) string { return "direct" },
	)
	audit := &recordingAudit{}
	f.delivery.deps.Audit = audit
	hand := newScriptedHandoff()
	target := agentView{
		ID:      "bbbbbb" + strings.Repeat("0", 58),
		Name:    "frontend",
		Ref:     "bbbbbb",
		Address: FormatUnique("frontend", "bbbbbb", [32]byte(f.self)),
		Account: "bob",
		Hand:    hand,
	}
	f.delivery.deps.Agents = newFakeAgents(target)
	f.share(target.ID, "t1")
	f.member(remoteMember{Name: "sender", Ref: "aaaaaa"}, "t1")

	id := "11111111-2222-4333-8444-555555555555"
	key := offerKey{side: offerSide(f.peer.String()), sender: "sender\x00aaaaaa", offerID: id, dir: incoming}
	entry := offerEntry{
		key:          key,
		local:        AgentID(target.ID),
		localAddress: target.Address,
		accountKey:   2,
		other:        FormatUniqueFull("sender", "aaaaaa", [32]byte(f.peer)),
		delivery:     "inline",
		size:         512,
		name:         "report.bin",
		mediaType:    "application/octet-stream",
		state:        offerStateOffered,
		offeredAt:    time.Now(),
		offersUntil:  time.Now().Add(30 * time.Minute),
		messageID:    sendPeerMsgID,
	}
	if err := f.delivery.deps.Offers.admit(entry, time.Now()); err != nil {
		t.Fatalf("admit: %v", err)
	}
	var calls int32
	f.handle(func(ctx context.Context, _ peerID, _ link.Frame) link.Frame {
		if atomic.AddInt32(&calls, 1) == 1 {
			<-ctx.Done()
			return link.Frame{}
		}
		return encodeDeliverResult(nil)
	})
	settings := f.settings.Send()
	settings.RequestTimeout = 300 * time.Millisecond
	f.settings.SetSettings(settings)
	msgID := "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6c"
	err := f.delivery.sendWithin(context.Background(), target, "sender@hostB", "", acceptMsg(id), msgID,
		f.delivery.budgetAt(context.Background(), time.Now()))
	if e, ok := err.(*Error); !ok || e.Code != localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN {
		t.Fatalf("accept = %v, want delivery_unknown", err)
	}

	frame, err := encodeDeliverRequest(deliverRequest{
		MessageID:   "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6d",
		SenderName:  "sender",
		SenderRef:   "aaaaaa",
		TargetName:  target.Name,
		TargetRef:   target.Ref,
		Remaining:   2 * time.Second,
		File:        contentMessage(id, 512),
		Fingerprint: f.peer.String(),
	})
	if err != nil {
		t.Fatalf("encode content: %v", err)
	}
	if detail, err := decodeDeliverResult(f.delivery.handleDeliver(context.Background(), f.peer, frame)); detail != nil || err != nil {
		t.Fatalf("content = %v %v", detail, err)
	}

	settings = f.settings.Send()
	settings.RequestTimeout = 2 * time.Second
	f.settings.SetSettings(settings)
	if err := f.delivery.sendWithin(context.Background(), target, "sender@hostB", "", acceptMsg(id), msgID,
		f.delivery.budgetAt(context.Background(), time.Now())); err != nil {
		t.Fatalf("resend of the accept = %v, want success", err)
	}
	if len(audit.Events()) != 0 {
		t.Fatalf("audit events = %d, want 0", len(audit.Events()))
	}
}

// TestSendFileDeclineLogsOnce checks that a finished transfer's run log line is
// written only when the end is final.
func TestSendFileDeclineLogsOnce(t *testing.T) {
	failed, _ := newFileSendFixture(t)
	offerer := failed.addHandTarget("api-worker", newScriptedHandoff(handNotWritten))
	receiver := failed.addHandTarget("frontend", newScriptedHandoff())
	failed.share(offerer.ID, "t1")
	failed.share(receiver.ID, "t1")
	id := "11111111-2222-4333-8444-555555555551"
	if err := failed.sendFile(offerer, "frontend@hostA", fullOffer(id), fileSendMsgID); err != nil {
		t.Fatalf("offer: %v", err)
	}
	if err := failed.sendFile(receiver, "api-worker@hostA", declineMsg(id), "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6c"); err == nil {
		t.Fatal("the decline was delivered although the hand-off failed")
	}
	if got := bytes.Count(failed.log.Bytes(), []byte(EvFileTransferFinished)); got != 0 {
		t.Fatalf("a failed decline wrote %d run log lines, want 0", got)
	}
	if got, ok := failed.delivery.deps.Offers.entryFor(AgentID(offerer.ID), id); !ok || got.state != offerStateOffered {
		t.Fatalf("the entry after the failed decline = %v %v", got, ok)
	}

	ok, _ := newFileSendFixture(t)
	offerer2 := ok.addHandTarget("api-worker", newScriptedHandoff())
	receiver2 := ok.addHandTarget("frontend", newScriptedHandoff())
	ok.share(offerer2.ID, "t1")
	ok.share(receiver2.ID, "t1")
	if err := ok.sendFile(offerer2, "frontend@hostA", fullOffer(id), fileSendMsgID); err != nil {
		t.Fatalf("offer: %v", err)
	}
	if err := ok.sendFile(receiver2, "api-worker@hostA", declineMsg(id), "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6c"); err != nil {
		t.Fatalf("decline: %v", err)
	}
	if got := bytes.Count(ok.log.Bytes(), []byte(EvFileTransferFinished)); got != 1 {
		t.Fatalf("the delivered decline wrote %d run log lines, want 1", got)
	}
}

// TestSendFileAcceptUnregisterRace checks that an accept whose target left the
// table while it was handed off does not restore the entry the registration's
// end already ended, and writes one run log line for the transfer.
func TestSendFileAcceptUnregisterRace(t *testing.T) {
	f, _ := newFileSendFixture(t)
	gate := newGatedFileHand()
	gate.result = handGone
	offerer := f.addHandTarget("api-worker", gate)
	receiver := f.addHandTarget("frontend", newScriptedHandoff())
	f.share(offerer.ID, "t1")
	f.share(receiver.ID, "t1")
	id := "11111111-2222-4333-8444-555555555555"
	if err := f.sendFile(offerer, "frontend@hostA", fullOffer(id), fileSendMsgID); err != nil {
		t.Fatalf("offer: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		done <- f.sendFile(receiver, "api-worker@hostA", acceptMsg(id), "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6c")
	}()
	<-gate.started
	f.delivery.deps.Offers.endAgent(AgentID(offerer.ID), time.Now())
	close(gate.release)
	err := <-done
	if e, ok := err.(*Error); !ok || e.Code != localpb.ErrorCode_ERROR_CODE_INBOX_UNWRITABLE {
		t.Fatalf("accept after the target left = %v, want inbox_unwritable", err)
	}
	if got := bytes.Count(f.log.Bytes(), []byte(EvFileTransferFinished)); got != 1 {
		t.Fatalf("run log lines = %d, want 1", got)
	}
	if _, ok := f.delivery.deps.Offers.entryFor(AgentID(offerer.ID), id); ok {
		t.Fatal("the registration's end restored the offering entry")
	}
	if _, ok := f.delivery.deps.Offers.entryFor(AgentID(receiver.ID), id); ok {
		t.Fatal("the registration's end restored the receiving entry")
	}
}

// TestSendFileDeclineUnregisterRace checks that a decline whose target left the
// table while it was handed off ends the transfer as cancelled, without
// restoring the entries the answer had already ended.
func TestSendFileDeclineUnregisterRace(t *testing.T) {
	f, _ := newFileSendFixture(t)
	gate := newGatedFileHand()
	gate.result = handGone
	offerer := f.addHandTarget("api-worker", gate)
	receiver := f.addHandTarget("frontend", newScriptedHandoff())
	f.share(offerer.ID, "t1")
	f.share(receiver.ID, "t1")
	id := "11111111-2222-4333-8444-555555555555"
	if err := f.sendFile(offerer, "frontend@hostA", fullOffer(id), fileSendMsgID); err != nil {
		t.Fatalf("offer: %v", err)
	}
	answerMsgID := "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6c"
	done := make(chan error, 1)
	go func() {
		done <- f.sendFile(receiver, "api-worker@hostA", declineMsg(id), answerMsgID)
	}()
	<-gate.started
	f.delivery.deps.Offers.endAgent(AgentID(offerer.ID), time.Now())
	close(gate.release)
	err := <-done
	if e, ok := err.(*Error); !ok || e.Code != localpb.ErrorCode_ERROR_CODE_INBOX_UNWRITABLE {
		t.Fatalf("decline after the target left = %v, want inbox_unwritable", err)
	}
	wantCancelledOnce(t, f.log, "decline")
	if _, ok := f.delivery.deps.Offers.entryFor(AgentID(offerer.ID), id); ok {
		t.Fatal("the cancelled decline restored the offering entry")
	}
	if _, ok := f.delivery.deps.Offers.entryFor(AgentID(receiver.ID), id); ok {
		t.Fatal("the cancelled decline restored the receiving entry")
	}
	if f.delivery.deps.Offers.resumableAnswer(AgentID(receiver.ID), id, offerer.Address, answerMsgID, "decline") {
		t.Fatal("the cancelled decline is still resumable as its answer")
	}
	if f.delivery.deps.Offers.resumableAnswer(AgentID(offerer.ID), id, receiver.Address, answerMsgID, "decline") {
		t.Fatal("the offering side's tombstone still names the cancelled decline")
	}
	if err := f.sendFile(receiver, "api-worker@hostA", declineMsg(id), answerMsgID); err == nil {
		t.Fatal("a resend of the cancelled decline was accepted")
	}
	if got := bytes.Count(f.log.Bytes(), []byte(EvFileTransferFinished)); got != 1 {
		t.Fatalf("the resend wrote %d run log lines, want 1", got)
	}
}

// TestSendFileResultUnregisterRace checks that a result whose target left the
// table while it was handed off ends the transfer as cancelled, without
// restoring the entries the answer had already ended.
func TestSendFileResultUnregisterRace(t *testing.T) {
	f, _ := newFileSendFixture(t)
	offerer := f.addHandTarget("api-worker", newScriptedHandoff())
	receiver := f.addHandTarget("frontend", newScriptedHandoff())
	f.share(offerer.ID, "t1")
	f.share(receiver.ID, "t1")
	id := "11111111-2222-4333-8444-555555555555"
	if err := f.sendFile(offerer, "frontend@hostA", fullOffer(id), fileSendMsgID); err != nil {
		t.Fatalf("offer: %v", err)
	}
	if err := f.sendFile(receiver, "api-worker@hostA", acceptMsg(id), "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6c"); err != nil {
		t.Fatalf("accept: %v", err)
	}
	gate := newGatedFileHand()
	gate.result = handGone
	offerer.Hand = gate
	f.agents.put(offerer)
	answerMsgID := "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6d"
	done := make(chan error, 1)
	go func() {
		done <- f.sendFile(receiver, "api-worker@hostA", resultMsg(id, "completed", ""), answerMsgID)
	}()
	<-gate.started
	f.delivery.deps.Offers.endAgent(AgentID(offerer.ID), time.Now())
	close(gate.release)
	err := <-done
	if e, ok := err.(*Error); !ok || e.Code != localpb.ErrorCode_ERROR_CODE_INBOX_UNWRITABLE {
		t.Fatalf("result after the target left = %v, want inbox_unwritable", err)
	}
	wantCancelledOnce(t, f.log, "result")
	if _, ok := f.delivery.deps.Offers.entryFor(AgentID(offerer.ID), id); ok {
		t.Fatal("the cancelled result restored the offering entry")
	}
	if _, ok := f.delivery.deps.Offers.entryFor(AgentID(receiver.ID), id); ok {
		t.Fatal("the cancelled result restored the receiving entry")
	}
	if f.delivery.deps.Offers.resumableAnswer(AgentID(receiver.ID), id, offerer.Address, answerMsgID, "result") {
		t.Fatal("the cancelled result is still resumable as its answer")
	}
	if f.delivery.deps.Offers.resumableAnswer(AgentID(offerer.ID), id, receiver.Address, answerMsgID, "result") {
		t.Fatal("the offering side's tombstone still names the cancelled result")
	}
	if err := f.sendFile(receiver, "api-worker@hostA", resultMsg(id, "completed", ""), answerMsgID); err == nil {
		t.Fatal("a resend of the cancelled result was accepted")
	}
	if got := bytes.Count(f.log.Bytes(), []byte(EvFileTransferFinished)); got != 1 {
		t.Fatalf("the resend wrote %d run log lines, want 1", got)
	}
}

// TestSendFileDeclineDeliveryUnknownLogsOnce checks that a decline whose
// hand-off ends delivery_unknown writes one run log line and its resend under
// the same message id writes none.
func TestSendFileDeclineDeliveryUnknownLogsOnce(t *testing.T) {
	f, _ := newFileSendFixture(t)
	offerer := f.addHandTarget("api-worker", newScriptedHandoff(handUncertain, handWritten))
	receiver := f.addHandTarget("frontend", newScriptedHandoff())
	f.share(offerer.ID, "t1")
	f.share(receiver.ID, "t1")
	id := "11111111-2222-4333-8444-555555555555"
	if err := f.sendFile(offerer, "frontend@hostA", fullOffer(id), fileSendMsgID); err != nil {
		t.Fatalf("offer: %v", err)
	}
	msgID := "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6c"
	err := f.sendFile(receiver, "api-worker@hostA", declineMsg(id), msgID)
	if e, ok := err.(*Error); !ok || e.Code != localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN {
		t.Fatalf("decline = %v, want delivery_unknown", err)
	}
	if got := bytes.Count(f.log.Bytes(), []byte(EvFileTransferFinished)); got != 1 {
		t.Fatalf("run log lines after delivery_unknown = %d, want 1", got)
	}
	if err := f.sendFile(receiver, "api-worker@hostA", declineMsg(id), msgID); err != nil {
		t.Fatalf("resend of the decline = %v, want success", err)
	}
	if got := bytes.Count(f.log.Bytes(), []byte(EvFileTransferFinished)); got != 1 {
		t.Fatalf("run log lines after the resend = %d, want 1", got)
	}
}

// TestSendFileDeclineLogsOnceLink checks the run log count over the link.
func TestSendFileDeclineLogsOnceLink(t *testing.T) {
	f := newSendPeerFixture(t, pairing.RoleDialer)
	f.net.setUp(f.self, f.peer, true)
	logs := &bytes.Buffer{}
	f.delivery.deps.Offers = newOfferTable(
		func() time.Time { return time.Now() },
		func() time.Duration { return 5 * time.Minute },
		func() time.Duration { return 30 * time.Minute },
		slog.New(slog.NewJSONHandler(logs, nil)),
		func(offerSide) string { return "direct" },
	)
	target := agentView{
		ID:      "bbbbbb" + strings.Repeat("0", 58),
		Name:    "frontend",
		Ref:     "bbbbbb",
		Address: FormatUnique("frontend", "bbbbbb", [32]byte(f.self)),
		Account: "bob",
	}
	f.share(target.ID, "t1")
	f.member(remoteMember{Name: "sender", Ref: "aaaaaa"}, "t1")
	id := "11111111-2222-4333-8444-555555555555"
	key := offerKey{side: offerSide(f.peer.String()), sender: "sender\x00aaaaaa", offerID: id, dir: incoming}
	entry := offerEntry{
		key:          key,
		local:        AgentID(target.ID),
		localAddress: target.Address,
		accountKey:   2,
		other:        FormatUniqueFull("sender", "aaaaaa", [32]byte(f.peer)),
		delivery:     "inline",
		size:         512,
		name:         "report.bin",
		mediaType:    "application/octet-stream",
		state:        offerStateOffered,
		offeredAt:    time.Now(),
		offersUntil:  time.Now().Add(30 * time.Minute),
		messageID:    sendPeerMsgID,
	}
	if err := f.delivery.deps.Offers.admit(entry, time.Now()); err != nil {
		t.Fatalf("admit: %v", err)
	}
	var calls int32
	f.handle(func(ctx context.Context, _ peerID, _ link.Frame) link.Frame {
		if atomic.AddInt32(&calls, 1) == 1 {
			<-ctx.Done()
			return link.Frame{}
		}
		return encodeDeliverResult(nil)
	})
	settings := f.settings.Send()
	settings.RequestTimeout = 300 * time.Millisecond
	f.settings.SetSettings(settings)
	msgID := "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6c"
	err := f.delivery.sendWithin(context.Background(), target, "sender@hostB", "", declineMsg(id), msgID,
		f.delivery.budgetAt(context.Background(), time.Now()))
	if e, ok := err.(*Error); !ok || e.Code != localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN {
		t.Fatalf("decline = %v, want delivery_unknown", err)
	}
	if got := bytes.Count(logs.Bytes(), []byte(EvFileTransferFinished)); got != 1 {
		t.Fatalf("run log lines after delivery_unknown = %d, want 1", got)
	}
	settings = f.settings.Send()
	settings.RequestTimeout = 2 * time.Second
	f.settings.SetSettings(settings)
	if err := f.delivery.sendWithin(context.Background(), target, "sender@hostB", "", declineMsg(id), msgID,
		f.delivery.budgetAt(context.Background(), time.Now())); err != nil {
		t.Fatalf("resend = %v, want success", err)
	}
	if got := bytes.Count(logs.Bytes(), []byte(EvFileTransferFinished)); got != 1 {
		t.Fatalf("run log lines after the resend = %d, want 1", got)
	}
}

// fillOutgoingEntries admits n offering entries for agent, spread over sides and
// accounts so no cap other than the one under test is reached.
func fillOutgoingEntries(t *testing.T, table *offerTable, now time.Time, agent AgentID, accountKey uint32, n int) {
	t.Helper()
	const perSide, perAgent = 4, 16
	for i := 0; i < n; i++ {
		e := offerEntry{
			key:          offerKey{side: capPeerSide(i / (perSide * perAgent)), sender: string(agent), offerID: capOfferID(i), dir: outgoing},
			local:        agent,
			localAddress: string(agent) + " [000000]@f",
			accountKey:   accountKey,
			other:        "other [111111]@f",
			delivery:     "inline",
			size:         10,
			state:        offerStateOffered,
			offeredAt:    now,
			offersUntil:  now.Add(30 * time.Minute),
		}
		if err := table.admit(e, now); err != nil {
			t.Fatalf("fill outgoing %d: %v", i, err)
		}
	}
}

// wantBusy checks that err is the busy code with the given message.
func wantBusy(t *testing.T, err error, want string) {
	t.Helper()
	e, ok := err.(*Error)
	if !ok {
		t.Fatalf("error = %T %v, want *broker.Error", err, err)
	}
	if e.Code != localpb.ErrorCode_ERROR_CODE_BUSY {
		t.Fatalf("code = %v, want busy", e.Code)
	}
	if e.Message != want {
		t.Fatalf("message = %q, want %q", e.Message, want)
	}
}

// TestCapAnswers checks the sending and receiving descriptions of every cap.
func TestCapAnswers(t *testing.T) {
	sending := []struct {
		cap  offerCap
		want string
	}{
		{capAgentOutgoing, "Not sent: api-worker has too many open file offers"},
		{capPeerOutgoing, "Not sent: too many open file offers to Broker hostB"},
		{capAccount, "Not sent: your account has too many open file offers"},
		{capTotal, "Not sent: this Broker has too many open file offers"},
	}
	for _, tc := range sending {
		if got := sendingCapError(tc.cap, "api-worker", "hostB").Message; got != tc.want {
			t.Errorf("sendingCapError(%v) = %q, want %q", tc.cap, got, tc.want)
		}
	}
	receiving := []struct {
		cap  offerCap
		want string
	}{
		{capAgentIncoming, "Not sent: frontend has too many open file offers"},
		{capSendingBrokerPerAgent, "Not sent: frontend has too many open file offers from your Broker"},
		{capPeerIncoming, "Not sent: this Broker has too many open file offers from your Broker"},
		{capAccount, "Not sent: the receiving account has too many open file offers"},
		{capTotal, "Not sent: this Broker has too many open file offers"},
	}
	for _, tc := range receiving {
		if got := receivingCapError(tc.cap, "frontend").Message; got != tc.want {
			t.Errorf("receivingCapError(%v) = %q, want %q", tc.cap, got, tc.want)
		}
	}
}

// TestSendFileLocalAgentCap checks REQ-file-transfer-027: a 65th outgoing offer
// is refused busy with the sending agent's own description.
func TestSendFileLocalAgentCap(t *testing.T) {
	f, audit := newFileSendFixture(t)
	sender := f.addHandTarget("api-worker", newScriptedHandoff())
	hand := newScriptedHandoff()
	target := f.addHandTarget("frontend", hand)
	f.share(sender.ID, "t1")
	f.share(target.ID, "t1")
	fillOutgoingEntries(t, f.delivery.deps.Offers, time.Now(), AgentID(sender.ID), f.delivery.accountKey(sender.UID), maxOffersPerAgentDir)

	err := f.sendFile(sender, "frontend@hostA", fullOffer("22222222-2222-4333-8444-555555555555"), fileSendMsgID)
	wantBusy(t, err, "Not sent: "+sender.Name+" has too many open file offers")
	if len(hand.FileCalls()) != 0 {
		t.Fatal("a refused offer reached the target")
	}
	if len(audit.Events()) != 0 {
		t.Fatalf("a busy refusal wrote %d audit records", len(audit.Events()))
	}
}

// TestSendFileLocalReceiverIncomingCap checks that the receiving side's 64
// incoming cap refuses a local offer and releases the sender's outgoing entry.
func TestSendFileLocalReceiverIncomingCap(t *testing.T) {
	f, audit := newFileSendFixture(t)
	sender := f.addHandTarget("api-worker", newScriptedHandoff())
	hand := newScriptedHandoff()
	target := f.addHandTarget("frontend", hand)
	f.share(sender.ID, "t1")
	f.share(target.ID, "t1")

	now := time.Now()
	for i := 0; i < maxOffersPerAgentDir; i++ {
		e := offerEntry{
			key:          offerKey{side: localOfferSide, sender: sender.ID, offerID: capOfferID(i), dir: incoming},
			local:        AgentID(target.ID),
			localAddress: target.Address,
			accountKey:   f.delivery.accountKey(target.UID),
			other:        sender.Address,
			delivery:     "inline",
			size:         10,
			state:        offerStateOffered,
			offeredAt:    now,
			offersUntil:  now.Add(30 * time.Minute),
			pairedLocal:  AgentID(sender.ID),
		}
		if err := f.delivery.deps.Offers.admit(e, now); err != nil {
			t.Fatalf("fill incoming %d: %v", i, err)
		}
	}

	id := "22222222-2222-4333-8444-555555555555"
	err := f.sendFile(sender, "frontend@hostA", fullOffer(id), fileSendMsgID)
	wantBusy(t, err, "Not sent: "+target.Name+" has too many open file offers")
	if len(hand.FileCalls()) != 0 {
		t.Fatal("a refused offer reached the target")
	}
	if _, ok := f.delivery.deps.Offers.entryFor(AgentID(sender.ID), id); ok {
		t.Fatal("the sender's outgoing entry survived the receiver's refusal")
	}
	if len(audit.Events()) != 0 {
		t.Fatalf("a busy refusal wrote %d audit records", len(audit.Events()))
	}
}

// newPeerFileOfferFixture sends one file offer to a peer whose reply the test
// supplies.
func newPeerFileOfferFixture(t *testing.T, reply func(context.Context, peerID, link.Frame) link.Frame) (*sendPeerFixture, agentView, *int) {
	t.Helper()
	f := newSendPeerFixture(t, pairing.RoleDialer)
	f.net.setUp(f.self, f.peer, true)
	f.delivery.deps.Offers = newOfferTable(
		func() time.Time { return time.Now() },
		func() time.Duration { return 5 * time.Minute },
		func() time.Duration { return 30 * time.Minute },
		nil,
		func(offerSide) string { return "direct" },
	)
	caller := f.caller("api-worker", "aaaaaa")
	caller.Address = FormatUnique(caller.Name, caller.Ref, [32]byte(f.self))
	f.share(caller.ID, "t1")
	f.member(remoteMember{Name: "frontend", Ref: "bbbbbb"}, "t1")
	calls := 0
	f.handle(func(ctx context.Context, p peerID, fr link.Frame) link.Frame {
		calls++
		return reply(ctx, p, fr)
	})
	return f, caller, &calls
}

func (f *sendPeerFixture) sendFileOffer(caller agentView, id string) error {
	now := time.Now()
	return f.delivery.sendToPeer(context.Background(), peerSend{
		Caller:    caller,
		Peer:      f.peer,
		Addr:      parsedAddress{Name: "frontend", Alias: "hostB"},
		MessageID: sendPeerMsgID,
		File:      fullOffer(id),
		Budget:    sendBudget{Start: now, Deadline: now.Add(f.settings.Send().RequestTimeout)},
	})
}

// TestSendFilePeerOutgoingCap checks REQ-file-transfer-112: the sending Broker
// refuses its agent's 257th offer to one peer, before any request leaves.
func TestSendFilePeerOutgoingCap(t *testing.T) {
	f, caller, calls := newPeerFileOfferFixture(t, func(context.Context, peerID, link.Frame) link.Frame {
		return encodeDeliverResult(nil)
	})
	now := time.Now()
	for i := 0; i < maxOutgoingPerPeerBroker; i++ {
		e := offerEntry{
			key:          offerKey{side: offerSide(f.peer.String()), sender: string(capAgentID(i / maxOffersPerAgentDir)), offerID: capOfferID(i), dir: outgoing},
			local:        capAgentID(i / maxOffersPerAgentDir),
			localAddress: "other [000000]@f",
			accountKey:   2,
			other:        "frontend [bbbbbb]@f",
			delivery:     "inline",
			size:         10,
			state:        offerStateOffered,
			offeredAt:    now,
			offersUntil:  now.Add(30 * time.Minute),
		}
		if err := f.delivery.deps.Offers.admit(e, now); err != nil {
			t.Fatalf("fill %d: %v", i, err)
		}
	}
	err := f.sendFileOffer(caller, "22222222-2222-4333-8444-555555555555")
	wantBusy(t, err, "Not sent: too many open file offers to Broker hostB")
	if *calls != 0 {
		t.Fatalf("the peer received %d requests, want 0", *calls)
	}
}

// TestSendFileAccountCap checks REQ-file-transfer-113 on the sending Broker: an
// offer charged to an account at its share is refused.
func TestSendFileAccountCap(t *testing.T) {
	f, caller, calls := newPeerFileOfferFixture(t, func(context.Context, peerID, link.Frame) link.Frame {
		return encodeDeliverResult(nil)
	})
	now := time.Now()
	// 256 offers charged to the caller's empty account, on sides other than the
	// peer under test.
	const perSide, perAgent = 4, 16
	for i := 0; i < maxOffersPerAccount; i++ {
		e := offerEntry{
			key:          offerKey{side: capPeerSide(i / (perSide * perAgent)), sender: string(capAgentID(i / perAgent)), offerID: capOfferID(i), dir: outgoing},
			local:        capAgentID(i / perAgent),
			localAddress: "other [000000]@f",
			accountKey:   f.delivery.accountKey(caller.UID),
			other:        "other [111111]@f",
			delivery:     "inline",
			size:         10,
			state:        offerStateOffered,
			offeredAt:    now,
			offersUntil:  now.Add(30 * time.Minute),
		}
		if err := f.delivery.deps.Offers.admit(e, now); err != nil {
			t.Fatalf("fill %d: %v", i, err)
		}
	}
	err := f.sendFileOffer(caller, "22222222-2222-4333-8444-555555555555")
	wantBusy(t, err, "Not sent: your account has too many open file offers")
	if *calls != 0 {
		t.Fatalf("the peer received %d requests, want 0", *calls)
	}
}

// TestSendFileCapOrderPeerBeforeAccount checks that an offer meeting both the
// outgoing cap toward a peer and its account's share is named by the peer.
func TestSendFileCapOrderPeerBeforeAccount(t *testing.T) {
	f, caller, calls := newPeerFileOfferFixture(t, func(context.Context, peerID, link.Frame) link.Frame {
		return encodeDeliverResult(nil)
	})
	now := time.Now()
	key := f.delivery.accountKey(caller.UID)
	for i := 0; i < maxOutgoingPerPeerBroker; i++ {
		e := offerEntry{
			key:          offerKey{side: offerSide(f.peer.String()), sender: string(capAgentID(i / maxOffersPerAgentDir)), offerID: capOfferID(i), dir: outgoing},
			local:        capAgentID(i / maxOffersPerAgentDir),
			localAddress: "other [000000]@f",
			accountKey:   key,
			other:        "frontend [bbbbbb]@f",
			delivery:     "inline",
			size:         10,
			state:        offerStateOffered,
			offeredAt:    now,
			offersUntil:  now.Add(30 * time.Minute),
		}
		if err := f.delivery.deps.Offers.admit(e, now); err != nil {
			t.Fatalf("fill %d: %v", i, err)
		}
	}
	err := f.sendFileOffer(caller, "22222222-2222-4333-8444-555555555555")
	wantBusy(t, err, "Not sent: too many open file offers to Broker hostB")
	if *calls != 0 {
		t.Fatalf("the peer received %d requests, want 0", *calls)
	}
}

// channelFileOffer builds a valid channel offer for a direct-copy test.
func channelFileOffer(id string) *localpb.FileMessage {
	fm := fullOffer(id)
	o := fm.GetOffer()
	o.Size = 1000000
	o.Delivery = "channel"
	o.Key = bytes.Repeat([]byte{0x11}, 32)
	return fm
}

// channelAcceptWithDirect builds a valid channel accept carrying dc.
func channelAcceptWithDirect(id string, dc *localpb.LocalDirectCopy) *localpb.FileMessage {
	return &localpb.FileMessage{OfferId: id, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{
		Token:           bytes.Repeat([]byte{0x22}, 32),
		Key:             bytes.Repeat([]byte{0x33}, 32),
		LocalDirectCopy: dc,
	}}}
}

func validDirectCopyBlock(tokenByte byte) *localpb.LocalDirectCopy {
	return &localpb.LocalDirectCopy{
		SocketPath: "/home/alice/dc.sock",
		Token:      bytes.Repeat([]byte{tokenByte}, 32),
	}
}

func setupDirectSendFixture(t *testing.T, offer *localpb.FileMessage, id string) (*sendFixture, *recordingAudit, agentView, *scriptedHandoff, agentView, *scriptedHandoff) {
	t.Helper()
	f, audit := newFileSendFixture(t)
	offererHand := newScriptedHandoff()
	offerer := f.addHandTarget("api-worker", offererHand)
	receiverHand := newScriptedHandoff()
	receiver := f.addHandTarget("frontend", receiverHand)
	f.share(offerer.ID, "t1")
	f.share(receiver.ID, "t1")
	if err := f.sendFile(offerer, "frontend@hostA", offer, "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5b01"); err != nil {
		t.Fatalf("offer: %v", err)
	}
	return f, audit, offerer, offererHand, receiver, receiverHand
}

// TestSendFileLocalDirectCopyEligibility checks that an eligible local accept
// keeps the direct-copy block, an ineligible one loses it before validation and
// hand-off, and a malformed block is refused and audited.
func TestSendFileLocalDirectCopyEligibility(t *testing.T) {
	const id = "11111111-2222-4333-8444-555555555701"
	t.Run("same uid keeps the block", func(t *testing.T) {
		f, audit, offerer, offererHand, receiver, _ := setupDirectSendFixture(t, channelFileOffer(id), id)
		dc := validDirectCopyBlock(0x44)
		if err := f.sendFile(receiver, "api-worker@hostA", channelAcceptWithDirect(id, dc), "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5b02"); err != nil {
			t.Fatalf("accept: %v", err)
		}
		calls := offererHand.FileCalls()
		if len(calls) != 1 {
			t.Fatalf("the offerer took %d file hand-offs, want one accept", len(calls))
		}
		got := calls[0].Msg.File.GetAccept().GetLocalDirectCopy()
		if got == nil || got.GetSocketPath() != dc.GetSocketPath() || !bytes.Equal(got.GetToken(), dc.GetToken()) {
			t.Fatalf("accept direct-copy block = %v, want %v", got, dc)
		}
		for _, local := range []AgentID{AgentID(offerer.ID), AgentID(receiver.ID)} {
			e, ok := f.delivery.deps.Offers.entryFor(local, id)
			if !ok || !e.directCopy {
				t.Errorf("entry of %s = %+v %v, want directCopy set", local, e, ok)
			}
		}
		if len(audit.Events()) != 0 {
			t.Errorf("audit events = %v, want none", audit.Events())
		}
	})
	t.Run("different uid strips the block", func(t *testing.T) {
		f, audit, offerer, offererHand, receiver, _ := setupDirectSendFixture(t, channelFileOffer(id), id)
		receiver.UID++
		f.agents.put(receiver)
		if err := f.sendFile(receiver, "api-worker@hostA", channelAcceptWithDirect(id, validDirectCopyBlock(0x44)), "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5b03"); err != nil {
			t.Fatalf("accept: %v", err)
		}
		calls := offererHand.FileCalls()
		if len(calls) != 1 {
			t.Fatalf("the offerer took %d file hand-offs, want one accept", len(calls))
		}
		if got := calls[0].Msg.File.GetAccept().GetLocalDirectCopy(); got != nil {
			t.Fatalf("ineligible accept kept direct-copy block %v", got)
		}
		for _, local := range []AgentID{AgentID(offerer.ID), AgentID(receiver.ID)} {
			e, ok := f.delivery.deps.Offers.entryFor(local, id)
			if !ok || e.directCopy {
				t.Errorf("entry of %s = %+v %v, want directCopy false", local, e, ok)
			}
		}
		if len(audit.Events()) != 0 {
			t.Errorf("audit events = %v, want none for a stripped block", audit.Events())
		}
	})
	t.Run("malformed block is refused and audited", func(t *testing.T) {
		f, audit, offerer, offererHand, receiver, _ := setupDirectSendFixture(t, channelFileOffer(id), id)
		dc := validDirectCopyBlock(0x44)
		dc.Token = dc.Token[:31]
		err := f.sendFile(receiver, "api-worker@hostA", channelAcceptWithDirect(id, dc), "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5b04")
		var e *Error
		if !errors.As(err, &e) || e.Code != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT || !strings.Contains(e.Message, "local_direct_copy.token") {
			t.Fatalf("accept error = %v, want invalid local_direct_copy.token", err)
		}
		if len(offererHand.FileCalls()) != 0 {
			t.Fatal("a malformed accept reached the offerer")
		}
		events := audit.Events()
		if len(events) != 1 || events[0].Event != config.EventFileTransferRefused || !strings.Contains(events[0].Detail, "local_direct_copy.token") {
			t.Fatalf("audit events = %+v, want one refusal naming local_direct_copy.token", events)
		}
		if got, ok := f.delivery.deps.Offers.entryFor(AgentID(offerer.ID), id); !ok || got.state != offerStateOffered {
			t.Fatalf("offer entry = %+v %v, want offered", got, ok)
		}
	})
	t.Run("inline offer cannot carry the block", func(t *testing.T) {
		f, audit, offerer, offererHand, receiver, _ := setupDirectSendFixture(t, fullOffer(id), id)
		accept := &localpb.FileMessage{OfferId: id, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{
			Token:           bytes.Repeat([]byte{0x22}, 32),
			LocalDirectCopy: validDirectCopyBlock(0x44),
		}}}
		err := f.sendFile(receiver, "api-worker@hostA", accept, "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5b05")
		var e *Error
		if !errors.As(err, &e) || e.Code != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
			t.Fatalf("accept error = %v, want invalid_argument", err)
		}
		if len(offererHand.FileCalls()) != 0 {
			t.Fatal("an inline direct-copy accept reached the offerer")
		}
		events := audit.Events()
		if len(events) != 1 || events[0].Event != config.EventFileTransferRefused || !strings.Contains(events[0].Detail, "local_direct_copy") {
			t.Fatalf("audit events = %+v, want one refusal naming local_direct_copy", events)
		}
		if got, ok := f.delivery.deps.Offers.entryFor(AgentID(offerer.ID), id); !ok || got.state != offerStateOffered {
			t.Fatalf("offer entry = %+v %v, want offered", got, ok)
		}
	})
}

// TestSendFileDirectCopyAcceptsReceiverSourceChanged checks that source_changed
// from the receiving side is accepted only for a direct-copy transfer, with no
// refusal or security event recorded.
func TestSendFileDirectCopyAcceptsReceiverSourceChanged(t *testing.T) {
	const id = "11111111-2222-4333-8444-555555555702"
	sourceChanged := &localpb.FileMessage{OfferId: id, Kind: &localpb.FileMessage_Result{Result: &localpb.FileResult{Outcome: "failed", Reason: "source_changed"}}}

	t.Run("direct-copy transfer accepts it", func(t *testing.T) {
		f, audit, offerer, _, receiver, _ := setupDirectSendFixture(t, channelFileOffer(id), id)
		if err := f.sendFile(receiver, "api-worker@hostA", channelAcceptWithDirect(id, validDirectCopyBlock(0x55)), "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5b06"); err != nil {
			t.Fatalf("accept: %v", err)
		}
		if err := f.sendFile(receiver, "api-worker@hostA", sourceChanged, "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5b07"); err != nil {
			t.Fatalf("source_changed from the receiver: %v", err)
		}
		if _, ok := f.delivery.deps.Offers.entryFor(AgentID(offerer.ID), id); ok {
			t.Fatal("the offering entry survived the result")
		}
		if _, ok := f.delivery.deps.Offers.entryFor(AgentID(receiver.ID), id); ok {
			t.Fatal("the receiving entry survived the result")
		}
		if len(audit.Events()) != 0 {
			t.Fatalf("audit events = %+v, want none", audit.Events())
		}
		log := f.log.String()
		if got := bytes.Count([]byte(log), []byte(EvFileTransferFinished)); got != 1 {
			t.Fatalf("run log has %d finished lines, want 1: %s", got, log)
		}
		if !strings.Contains(log, `"reason":"source_changed"`) {
			t.Errorf("run log = %s, want reason source_changed", log)
		}
	})
	t.Run("sealed transfer refuses it", func(t *testing.T) {
		f, audit, offerer, _, receiver, _ := setupDirectSendFixture(t, channelFileOffer(id), id)
		if err := f.sendFile(receiver, "api-worker@hostA", channelAcceptWithDirect(id, nil), "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5b08"); err != nil {
			t.Fatalf("accept: %v", err)
		}
		err := f.sendFile(receiver, "api-worker@hostA", sourceChanged, "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5b09")
		var e *Error
		if !errors.As(err, &e) || e.Code != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
			t.Fatalf("source_changed from the receiver error = %v, want invalid_argument", err)
		}
		events := audit.Events()
		if len(events) != 1 || events[0].Event != config.EventFileTransferRefused || !strings.Contains(events[0].Detail, "kind") {
			t.Fatalf("audit events = %+v, want one refusal naming kind", events)
		}
		if got, ok := f.delivery.deps.Offers.entryFor(AgentID(offerer.ID), id); !ok || got.state != offerStateAccepted {
			t.Fatalf("offer entry = %+v %v, want accepted", got, ok)
		}
	})
}

// statefulSendLink adds a link state to a deliveryLink for the stopped-dialer
// suffix test.
type statefulSendLink struct {
	deliveryLink
	state link.LinkState
}

func (l statefulSendLink) State(peerID) link.LinkState { return l.state }

// peerListTable is a peer table whose Peers returns a scripted peer list.
type peerListTable struct {
	peerTable
	peers []pairing.Peer
}

func (t peerListTable) Peers() []pairing.Peer { return t.peers }

// TestReachSendStoppedDialerSuffix checks that a send to a stopped dialer says
// so and names peers broker connect whatever the latest reason, with the shared
// broker name rendering, while an in-window dialer keeps the reconnecting
// suffix only when the reason is not a refusal.
func TestReachSendStoppedDialerSuffix(t *testing.T) {
	const (
		unreachable         = "none of its addresses could be reached"
		notAPeer            = "the peer no longer recognizes this Broker as its peer (it was unpaired on that side); redialing has stopped; pair again to reconnect"
		roleMismatch        = "both Brokers consider themselves the dialer for this pair; pair again to fix the roles"
		versionIncompatible = "link protocol version incompatible with this peer; upgrade the older Broker"
	)
	stoppedSuffix := "; this Broker stopped redialing; run peers broker connect hostB"
	cases := []struct {
		name       string
		phase      link.Phase
		duplicate  bool
		reason     string
		refused    bool
		wantSuffix string
	}{
		{
			name:       "stopped",
			phase:      link.PhaseStopped,
			reason:     unreachable,
			wantSuffix: stoppedSuffix,
		},
		{
			name:       "in window",
			phase:      link.PhaseBackoff,
			reason:     unreachable,
			wantSuffix: "; this Broker keeps trying to reconnect",
		},
		{
			name:      "stopped with duplicate alias",
			phase:     link.PhaseStopped,
			reason:    unreachable,
			duplicate: true,
		},
		{
			name:       "stopped with not a peer refusal",
			phase:      link.PhaseStopped,
			reason:     notAPeer,
			refused:    true,
			wantSuffix: stoppedSuffix,
		},
		{
			name:       "stopped with role mismatch refusal",
			phase:      link.PhaseStopped,
			reason:     roleMismatch,
			refused:    true,
			wantSuffix: stoppedSuffix,
		},
		{
			name:       "stopped with version incompatible refusal",
			phase:      link.PhaseStopped,
			reason:     versionIncompatible,
			refused:    true,
			wantSuffix: stoppedSuffix,
		},
		{
			name:       "in window with version incompatible refusal",
			phase:      link.PhaseBackoff,
			reason:     versionIncompatible,
			refused:    true,
			wantSuffix: "",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newReachSendFixture(t, pairing.RoleDialer, 2*time.Second)
			f.reach.Set(f.peer, reachSendUnreachable(tc.reason, tc.refused))
			f.d.deps.Link = statefulSendLink{deliveryLink: f.d.deps.Link, state: link.LinkState{Phase: tc.phase}}
			wantSuffix := tc.wantSuffix
			if tc.duplicate {
				f.d.deps.Peers = peerListTable{peerTable: f.d.deps.Peers, peers: []pairing.Peer{
					{Fingerprint: f.peer, Alias: "hostB", Role: pairing.RoleDialer},
					{Fingerprint: fakenetPeer(21), Alias: "hostB", Role: pairing.RoleDialer},
				}}
				wantSuffix = "; this Broker stopped redialing; run peers broker connect " + FingerprintPrefix(f.peer)
			}
			err := f.send()
			e := requireReachSendError(t, err)
			want := "Not sent: Broker hostB has been unreachable since " +
				reachSendSince().Format(time.RFC3339) + "; latest reason: " + tc.reason + wantSuffix
			if e.Message != want {
				t.Fatalf("Message = %q, want %q", e.Message, want)
			}
		})
	}
}
