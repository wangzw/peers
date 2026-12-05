package broker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/runlog"
)

type scenarioMember struct {
	member remoteMember
	topics []string
}

type scenarioBroker struct {
	t        *testing.T
	network  *scenarioNetwork
	net      *fakeNet
	fp       peerID
	alias    string
	d        *delivery
	agents   *fakeAgents
	topics   *deliveryTopics
	peers    *deliveryPeers
	settings *fakeSettings
	log      *syncBuffer

	// published is what this Broker announces to others; the network lock
	// guards it.
	published []scenarioMember
}

// scenarioNetwork keeps several scenario Brokers on one fakeNet; the earlier
// Broker is the dialer towards the later one.
type scenarioNetwork struct {
	t       *testing.T
	net     *fakeNet
	mu      sync.Mutex
	brokers []*scenarioBroker
}

func newScenarioNetwork(t *testing.T) *scenarioNetwork {
	t.Helper()
	return &scenarioNetwork{t: t, net: newFakeNet(t)}
}

func defaultScenarioSettings() sendSettings {
	return sendSettings{
		RequestTimeout: 2 * time.Second,
		InboxBackoff:   2 * time.Millisecond,
		InboxTimeout:   time.Second,
		DedupeWindow:   time.Minute,
		InboxRetries:   2,
	}
}

func (n *scenarioNetwork) broker(fp peerID, alias string) *scenarioBroker {
	n.t.Helper()

	logs := &syncBuffer{}
	var level slog.LevelVar
	b := &scenarioBroker{
		t:        n.t,
		network:  n,
		net:      n.net,
		fp:       fp,
		alias:    alias,
		agents:   newFakeAgents(),
		topics:   &deliveryTopics{local: make(map[string][]string), remote: make(map[peerID][]deliveryRemoteEntry)},
		peers:    &deliveryPeers{aliases: make(map[string]peerID), roles: make(map[peerID]pairing.Role), effective: make(map[peerID]string), self: fp, selfAlias: alias},
		settings: newFakeSettings(defaultScenarioSettings(), alias),
		log:      logs,
	}
	b.d = newDelivery(deliveryDeps{
		Agents:   b.agents,
		Topics:   b.topics,
		Peers:    b.peers,
		Link:     n.net.end(fp),
		Settings: b.settings,
		Log:      runlog.NewLogger(logs, &level),
	})
	b.d.register()

	n.mu.Lock()
	for _, other := range n.brokers {
		b.connect(other)
	}
	n.brokers = append(n.brokers, b)
	n.mu.Unlock()
	return b
}

func (b *scenarioBroker) connect(other *scenarioBroker) {
	b.peers.aliases[other.alias] = other.fp
	b.peers.effective[other.fp] = other.alias
	b.peers.roles[other.fp] = pairing.RoleAcceptor
	b.topics.remote[other.fp] = copyScenarioEntries(other.published)

	other.peers.aliases[b.alias] = b.fp
	other.peers.effective[b.fp] = b.alias
	other.peers.roles[b.fp] = pairing.RoleDialer
	other.topics.remote[b.fp] = copyScenarioEntries(b.published)
}

func copyScenarioEntries(entries []scenarioMember) []deliveryRemoteEntry {
	out := make([]deliveryRemoteEntry, 0, len(entries))
	for _, e := range entries {
		out = append(out, deliveryRemoteEntry{
			Member: e.member,
			Topics: append([]string(nil), e.topics...),
		})
	}
	return out
}

func (b *scenarioBroker) addHandAgent(name string, topics ...string) (agentView, *scriptedHandoff) {
	return b.addHandAgentNamed(name, "", topics...)
}

func (b *scenarioBroker) addHandAgentNamed(name, prevName string, topics ...string) (agentView, *scriptedHandoff) {
	return b.addHandAgentWithNamed(name, prevName, newScriptedHandoff(handWritten), topics...)
}

// addHandAgentAnswering adds an adapter hand agent whose hand-off returns result
// for every delivery.
func (b *scenarioBroker) addHandAgentAnswering(name string, result handResult, topics ...string) (agentView, *scriptedHandoff) {
	return b.addHandAgentWithNamed(name, "", newScriptedHandoff(result), topics...)
}

func (b *scenarioBroker) addHandAgentWithNamed(name, prevName string, hand *scriptedHandoff, topics ...string) (agentView, *scriptedHandoff) {
	b.t.Helper()

	view := handTestAgent(name, fmt.Sprintf("scenario-%d", testAdapterSeq.Add(1)), uint32(os.Geteuid()), hand)
	view = b.addScenarioMember(view, prevName, topics...)
	return view, hand
}

func (b *scenarioBroker) addScenarioMember(view agentView, prevName string, topics ...string) agentView {
	view.PrevName = prevName
	// A name that may render truncated gets the full ref so a copied address is
	// accepted; the fixture stands in for that decision.
	if addressNameTruncates(view.Name, view.Ref, maxAddressAlias(), false) {
		view.Ref = view.ID[:12]
	}

	b.agents.mu.Lock()
	b.agents.byID[view.ID] = view
	b.agents.mu.Unlock()
	b.topics.local[view.ID] = append([]string(nil), topics...)

	entry := scenarioMember{
		member: remoteMember{Name: view.Name, Ref: view.Ref, PrevName: prevName},
		topics: append([]string(nil), topics...),
	}
	n := b.network
	n.mu.Lock()
	b.published = append(b.published, entry)
	for _, other := range n.brokers {
		if other == b {
			continue
		}
		other.topics.remote[b.fp] = append(other.topics.remote[b.fp], deliveryRemoteEntry{
			Member: entry.member,
			Topics: append([]string(nil), entry.topics...),
		})
	}
	n.mu.Unlock()
	return view
}

func (b *scenarioBroker) setAlias(p peerID, alias string) {
	b.peers.effective[p] = alias
}

func (b *scenarioBroker) send(caller agentView, to, text string) error {
	return b.d.Send(context.Background(), caller, to, text)
}

type delayedHandoff struct {
	delay time.Duration
	inner handoff
}

func (d delayedHandoff) Hand(ctx context.Context, sig, text, msgID string, duration time.Duration) handResult {
	time.Sleep(d.delay)
	return d.inner.Hand(ctx, sig, text, msgID, duration)
}

func (b *scenarioBroker) delayHand(id string, delay time.Duration) {
	b.t.Helper()
	b.agents.mu.Lock()
	defer b.agents.mu.Unlock()
	v, ok := b.agents.byID[id]
	if !ok {
		b.t.Fatalf("%s is not in the agent table", id)
	}
	v.Hand = delayedHandoff{delay: delay, inner: v.Hand}
	b.agents.byID[id] = v
}

func requireScenarioError(t *testing.T, err error) *Error {
	t.Helper()
	if err == nil {
		t.Fatal("send = nil, want an error")
	}
	var e *Error
	if !errors.As(err, &e) {
		t.Fatalf("send = %T %v, want *broker.Error", err, err)
	}
	return e
}

func requireScenarioNotSent(t *testing.T, label string, err error, want localpb.ErrorCode) *Error {
	t.Helper()
	e := requireScenarioError(t, err)
	if e.Code != want {
		t.Fatalf("%s: Code = %v, want %v", label, e.Code, want)
	}
	if !strings.HasPrefix(e.Message, "Not sent: ") {
		t.Fatalf("%s: Message = %q, want it to start with %q", label, e.Message, "Not sent: ")
	}
	return e
}

// restoreWhenDown brings the link back up the next time it goes down, so a send
// that waits for the link can resend once the fake network drops it.
func restoreWhenDown(t *testing.T, n *fakeNet, a, b peerID) {
	t.Helper()
	up, down := n.linkState(a, b)
	if !up {
		n.setUp(a, b, true)
		return
	}
	go func() {
		<-down
		n.setUp(a, b, true)
	}()
}

func scenarioRequestsWithID(t *testing.T, frames []link.Frame, id string) int {
	t.Helper()
	n := 0
	for _, f := range frames {
		req, err := decodeDeliverRequest(f)
		if err != nil {
			t.Fatalf("decodeDeliverRequest: %v", err)
		}
		if req.MessageID == id {
			n++
		}
	}
	return n
}

// TestScenarioCrossHostSignature checks that a cross-host send arrives with the
// sender's address as the receiving Broker spells it.
func TestScenarioCrossHostSignature(t *testing.T) {
	n := newScenarioNetwork(t)
	a := n.broker(fakenetPeer(10), "hostA")
	b := n.broker(fakenetPeer(20), "hostB")
	n.net.setUp(a.fp, b.fp, true)

	sender, _ := a.addHandAgent("api-worker", "t1")
	_, frontend := b.addHandAgent("frontend", "t1")

	if err := a.send(sender, "frontend@hostB", "hello"); err != nil {
		t.Fatalf("Send = %v, want nil", err)
	}
	calls := frontend.Calls()
	if len(calls) != 1 {
		t.Fatalf("target took %d hand-offs, want 1", len(calls))
	}
	if calls[0].Sig != "api-worker@hostA#0a0000000000" {
		t.Fatalf("signature = %q, want %q", calls[0].Sig, "api-worker@hostA#0a0000000000")
	}
	if !strings.Contains(calls[0].Text, "hello") {
		t.Fatalf("text = %q, want it to carry the body", calls[0].Text)
	}

	// The receiver's alias for the sender's Broker is what decides the address.
	b.setAlias(a.fp, "lab-a")
	if err := a.send(sender, "frontend@hostB", "again"); err != nil {
		t.Fatalf("second Send = %v, want nil", err)
	}
	calls = frontend.Calls()
	if len(calls) != 2 {
		t.Fatalf("target took %d hand-offs, want 2", len(calls))
	}
	if calls[1].Sig != "api-worker@lab-a#0a0000000000" {
		t.Fatalf("signature = %q, want %q after the receiver changed its alias", calls[1].Sig, "api-worker@lab-a#0a0000000000")
	}
}

// TestScenarioReplyBySignature checks that replying to the received FromName
// reaches the original sender.
func TestScenarioReplyBySignature(t *testing.T) {
	n := newScenarioNetwork(t)
	a := n.broker(fakenetPeer(10), "hostA")
	b := n.broker(fakenetPeer(20), "hostB")
	n.net.setUp(a.fp, b.fp, true)

	sender, senderHand := a.addHandAgent("api-worker", "t1")
	replier, replierHand := b.addHandAgent("frontend", "t1")

	if err := a.send(sender, "frontend@hostB", "hello"); err != nil {
		t.Fatalf("Send = %v, want nil", err)
	}
	calls := replierHand.Calls()
	if len(calls) != 1 {
		t.Fatalf("target took %d hand-offs, want 1", len(calls))
	}
	if calls[0].Sig != "api-worker@hostA#0a0000000000" {
		t.Fatalf("signature = %q, want %q", calls[0].Sig, "api-worker@hostA#0a0000000000")
	}

	if err := b.send(replier, calls[0].Sig, "reply"); err != nil {
		t.Fatalf("reply Send = %v, want nil", err)
	}
	back := senderHand.Calls()
	if len(back) != 1 {
		t.Fatalf("the sender took %d hand-offs, want 1", len(back))
	}
	if back[0].Sig != "frontend@hostB#140000000000" {
		t.Fatalf("reply signature = %q, want %q", back[0].Sig, "frontend@hostB#140000000000")
	}
	if !strings.Contains(back[0].Text, "reply") {
		t.Fatalf("reply text = %q, want it to carry the body", back[0].Text)
	}
}

// TestScenarioCleanedNameReply checks that a name the cleaner would change carries
// a ref and that a reply reaches the cleaned-name Agent rather than a lookalike.
func TestScenarioCleanedNameReply(t *testing.T) {
	n := newScenarioNetwork(t)
	a := n.broker(fakenetPeer(10), "hostA")
	b := n.broker(fakenetPeer(20), "hostB")
	n.net.setUp(a.fp, b.fp, true)

	cleaned, cleanedHand := a.addHandAgent("a<b", "t1")
	_, plainHand := a.addHandAgent("ab", "t1")
	replier, replierHand := b.addHandAgent("frontend", "t1")

	if err := a.send(cleaned, "frontend@hostB", "hello"); err != nil {
		t.Fatalf("Send = %v, want nil", err)
	}
	calls := replierHand.Calls()
	if len(calls) != 1 {
		t.Fatalf("target took %d hand-offs, want 1", len(calls))
	}
	if !strings.HasPrefix(calls[0].Sig, "ab [") || !strings.HasSuffix(calls[0].Sig, "]@hostA#0a0000000000") {
		t.Fatalf("signature = %q, want a cleaned name with a ref and the receiver's alias", calls[0].Sig)
	}

	if err := b.send(replier, calls[0].Sig, "reply"); err != nil {
		t.Fatalf("reply Send = %v, want nil", err)
	}
	back := cleanedHand.Calls()
	if len(back) != 1 {
		t.Fatalf("the cleaned-name Agent took %d hand-offs, want 1", len(back))
	}
	if back[0].Sig != "frontend@hostB#140000000000" {
		t.Fatalf("reply signature = %q, want %q", back[0].Sig, "frontend@hostB#140000000000")
	}
	if calls := plainHand.Calls(); len(calls) != 0 {
		t.Fatalf("the lookalike took %d hand-offs, want 0", len(calls))
	}
}

// TestScenarioLongNameReply checks that a name too long for an address is
// truncated with its ref and a reply to it still reaches the Agent.
func TestScenarioLongNameReply(t *testing.T) {
	longName := strings.Repeat("x", 70)

	n := newScenarioNetwork(t)
	a := n.broker(fakenetPeer(10), "hostA")
	b := n.broker(fakenetPeer(20), "hostB")
	n.net.setUp(a.fp, b.fp, true)

	sender, senderHand := a.addHandAgent(longName, "t1")
	replier, replierHand := b.addHandAgent("frontend", "t1")

	if err := a.send(sender, "frontend@hostB", "hello"); err != nil {
		t.Fatalf("Send = %v, want nil", err)
	}
	calls := replierHand.Calls()
	if len(calls) != 1 {
		t.Fatalf("target took %d hand-offs, want 1", len(calls))
	}
	if utf8.RuneCountInString(calls[0].Sig) > MaxAddressRunes {
		t.Fatalf("signature is %d runes, want at most %d", utf8.RuneCountInString(calls[0].Sig), MaxAddressRunes)
	}
	name, ref, alias, ok := splitAddress(calls[0].Sig)
	if !ok || ref == "" || alias != "hostA" {
		t.Fatalf("signature = %q, want a truncated name with a ref and @hostA", calls[0].Sig)
	}
	if !strings.HasPrefix(longName, name) {
		t.Fatalf("signature name %q is not a prefix of the original name", name)
	}

	if err := b.send(replier, calls[0].Sig, "reply"); err != nil {
		t.Fatalf("reply Send = %v, want nil", err)
	}
	back := senderHand.Calls()
	if len(back) != 1 {
		t.Fatalf("the long-named Agent took %d hand-offs, want 1", len(back))
	}
	if back[0].Sig != "frontend@hostB#140000000000" {
		t.Fatalf("reply signature = %q, want %q", back[0].Sig, "frontend@hostB#140000000000")
	}
}

// TestScenarioSameHostMatchesCrossHost checks that a local and a cross-host send
// report the same code and fixed prefix for the same fault.
func TestScenarioSameHostMatchesCrossHost(t *testing.T) {
	newPair := func(t *testing.T) (*scenarioNetwork, *scenarioBroker, *scenarioBroker) {
		t.Helper()
		n := newScenarioNetwork(t)
		a := n.broker(fakenetPeer(10), "hostA")
		b := n.broker(fakenetPeer(20), "hostB")
		n.net.setUp(a.fp, b.fp, true)
		return n, a, b
	}

	t.Run("not visible", func(t *testing.T) {
		n, a, b := newPair(t)
		caller, _ := a.addHandAgent("caller", "ta")
		a.addHandAgent("target", "tb")
		b.addHandAgent("target", "tb")

		local := requireScenarioNotSent(t, "local", a.send(caller, "target@hostA", "hello"),
			localpb.ErrorCode_ERROR_CODE_NOT_VISIBLE)
		remote := requireScenarioNotSent(t, "remote", a.send(caller, "target@hostB", "hello"),
			localpb.ErrorCode_ERROR_CODE_NOT_VISIBLE)
		if local.Code != remote.Code {
			t.Fatalf("local Code = %v, remote Code = %v, want the same code", local.Code, remote.Code)
		}
		if got := len(n.net.requests(a.fp, b.fp)); got != 0 {
			t.Fatalf("requests = %d, want 0: an invisible target is rejected before sending", got)
		}
	})

	t.Run("ambiguous", func(t *testing.T) {
		n, a, b := newPair(t)
		caller, _ := a.addHandAgent("caller", "t1")
		a.addHandAgent("dup", "t1")
		a.addHandAgent("dup", "t1")
		b.addHandAgent("dup", "t1")
		b.addHandAgent("dup", "t1")

		local := requireScenarioNotSent(t, "local", a.send(caller, "dup@hostA", "hello"),
			localpb.ErrorCode_ERROR_CODE_AMBIGUOUS)
		remote := requireScenarioNotSent(t, "remote", a.send(caller, "dup@hostB", "hello"),
			localpb.ErrorCode_ERROR_CODE_AMBIGUOUS)
		if local.Code != remote.Code {
			t.Fatalf("local Code = %v, remote Code = %v, want the same code", local.Code, remote.Code)
		}
		if got := len(n.net.requests(a.fp, b.fp)); got != 0 {
			t.Fatalf("requests = %d, want 0: ambiguity is decided before sending", got)
		}
	})

	t.Run("previous name", func(t *testing.T) {
		n, a, b := newPair(t)
		caller, _ := a.addHandAgent("caller", "t1")
		a.addHandAgentNamed("api-v2", "api-worker", "t1")
		b.addHandAgentNamed("api-v2", "api-worker", "t1")

		local := requireScenarioNotSent(t, "local", a.send(caller, "api-worker@hostA", "hello"),
			localpb.ErrorCode_ERROR_CODE_NOT_FOUND)
		if want := "@" + FingerprintPrefix([32]byte(a.fp)); !strings.Contains(local.Message, "api-v2 [") || !strings.Contains(local.Message, want) {
			t.Fatalf("local Message = %q, want it to name the unique address of api-v2 under %q", local.Message, want)
		}
		remote := requireScenarioNotSent(t, "remote", a.send(caller, "api-worker@hostB", "hello"),
			localpb.ErrorCode_ERROR_CODE_NOT_FOUND)
		if want := "@" + FingerprintPrefix([32]byte(b.fp)); !strings.Contains(remote.Message, "api-v2 [") || !strings.Contains(remote.Message, want) {
			t.Fatalf("remote Message = %q, want it to name the unique address of api-v2 under %q", remote.Message, want)
		}
		if got := len(n.net.requests(a.fp, b.fp)); got != 0 {
			t.Fatalf("requests = %d, want 0: the rename is decided before sending", got)
		}
	})

	t.Run("too large", func(t *testing.T) {
		n, a, b := newPair(t)
		caller, _ := a.addHandAgent("caller", "t1")
		a.addHandAgent("target", "t1")
		b.addHandAgent("target", "t1")
		text := sendTextAtLimit(t, caller.Name, caller.Ref) + "x"

		local := requireScenarioNotSent(t, "local", a.send(caller, "target@hostA", text),
			localpb.ErrorCode_ERROR_CODE_TOO_LARGE)
		remote := requireScenarioNotSent(t, "remote", a.send(caller, "target@hostB", text),
			localpb.ErrorCode_ERROR_CODE_TOO_LARGE)
		if local.Code != remote.Code {
			t.Fatalf("local Code = %v, remote Code = %v, want the same code", local.Code, remote.Code)
		}
		if got := len(n.net.requests(a.fp, b.fp)); got != 0 {
			t.Fatalf("requests = %d, want 0: an oversized message is rejected before sending", got)
		}
	})
}

// TestScenarioUnknownNotUnreachable checks that a send whose replies never arrive
// reports an unknown result, not an unreachable peer, and the target got one
// copy.
func TestScenarioUnknownNotUnreachable(t *testing.T) {
	n := newScenarioNetwork(t)
	a := n.broker(fakenetPeer(10), "hostA")
	b := n.broker(fakenetPeer(20), "hostB")
	n.net.setUp(a.fp, b.fp, true)

	sender, _ := a.addHandAgent("api-worker", "t1")
	_, frontend := b.addHandAgent("frontend", "t1")

	n.net.dropReplies(a.fp, b.fp, 100)
	restoreWhenDown(t, n.net, a.fp, b.fp)

	e := requireScenarioError(t, a.send(sender, "frontend@hostB", "hello"))
	if e.Code != localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN {
		t.Fatalf("Code = %v, want DELIVERY_UNKNOWN", e.Code)
	}
	if !strings.HasPrefix(e.Message, "Delivery unknown: ") {
		t.Fatalf("Message = %q, want it to start with %q", e.Message, "Delivery unknown: ")
	}
	if calls := frontend.Calls(); len(calls) != 1 {
		t.Fatalf("target took %d hand-offs, want 1", len(calls))
	}
}

// TestScenarioUnreachableNeverDelivered checks that a down link reports
// peer_unreachable from either role and the abandoned message is never delivered
// after recovery.
func TestScenarioUnreachableNeverDelivered(t *testing.T) {
	n := newScenarioNetwork(t)
	a := n.broker(fakenetPeer(10), "hostA")
	b := n.broker(fakenetPeer(20), "hostB")

	sender, senderHand := a.addHandAgent("api-worker", "t1")
	replier, frontend := b.addHandAgent("frontend", "t1")
	a.settings.SetSettings(defaultScenarioSettings())
	settings := defaultScenarioSettings()
	settings.RequestTimeout = 200 * time.Millisecond
	b.settings.SetSettings(settings)

	_ = requireScenarioNotSent(t, "dialer", a.send(sender, "frontend@hostB", "lost-original"),
		localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE)
	_ = requireScenarioNotSent(t, "acceptor", b.send(replier, "api-worker@hostA", "lost-original"),
		localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE)

	// A sentinel proves the link works afterwards; the abandoned message must
	// still be absent from both agents' hand-offs.
	n.net.setUp(a.fp, b.fp, true)
	if err := a.send(sender, "frontend@hostB", "sentinel"); err != nil {
		t.Fatalf("sentinel Send = %v, want nil", err)
	}
	calls := frontend.Calls()
	if len(calls) != 1 {
		t.Fatalf("target took %d hand-offs, want 1", len(calls))
	}
	if !strings.Contains(calls[0].Text, "sentinel") {
		t.Fatalf("first hand-off = %q, want the sentinel", calls[0].Text)
	}
	for _, c := range frontend.Calls() {
		if strings.Contains(c.Text, "lost-original") {
			t.Fatalf("target took the abandoned message after all: %q", c.Text)
		}
	}
	for _, c := range senderHand.Calls() {
		if strings.Contains(c.Text, "lost-original") {
			t.Fatalf("the sender took the abandoned message after all: %q", c.Text)
		}
	}
}

// TestScenarioTargetSessionGone checks that a target whose socket vanished reports
// inbox_unwritable attributed to the receiving Broker within the sender's budget.
func TestScenarioTargetSessionGone(t *testing.T) {
	n := newScenarioNetwork(t)
	a := n.broker(fakenetPeer(10), "hostA")
	b := n.broker(fakenetPeer(20), "hostB")
	n.net.setUp(a.fp, b.fp, true)

	sender, _ := a.addHandAgent("api-worker", "t1")
	b.addHandAgentAnswering("frontend", handNotWritten, "t1")
	settings := defaultScenarioSettings()
	settings.RequestTimeout = 500 * time.Millisecond
	settings.InboxTimeout = 100 * time.Millisecond
	a.settings.SetSettings(settings)
	b.settings.SetSettings(settings)

	// The record stays, so the Agent still exists; its hand-off does not accept
	// the message.
	start := time.Now()
	e := requireScenarioNotSent(t, "gone", a.send(sender, "frontend@hostB", "hello"),
		localpb.ErrorCode_ERROR_CODE_INBOX_UNWRITABLE)
	elapsed := time.Since(start)

	if !bytes.Equal(e.Origin, b.fp[:]) {
		t.Fatalf("Origin = %x, want the receiving Broker's fingerprint %x", e.Origin, b.fp)
	}
	// The margin absorbs the final wake-up and scheduling but stays below the
	// budget, so a send that ignored the budget still fails.
	if elapsed > settings.RequestTimeout+250*time.Millisecond {
		t.Fatalf("elapsed = %v, want it bounded by the %v request timeout", elapsed, settings.RequestTimeout)
	}
}

// TestScenarioNoForwarding checks that a Broker never relays a received message to
// another link.
func TestScenarioNoForwarding(t *testing.T) {
	n := newScenarioNetwork(t)
	a := n.broker(fakenetPeer(10), "hostA")
	b := n.broker(fakenetPeer(20), "hostB")
	c := n.broker(fakenetPeer(30), "hostC")
	n.net.setUp(a.fp, b.fp, true)
	n.net.setUp(b.fp, c.fp, true)

	caller, _ := a.addHandAgent("api-worker", "t1")
	b.addHandAgent("frontend", "t1")
	conly, _ := c.addHandAgent("conly", "t1")

	// A's roster for hostB wrongly says conly lives there; the message must reach
	// B, which must not forward it to C.
	a.topics.remote[b.fp] = append(a.topics.remote[b.fp], deliveryRemoteEntry{
		Member: remoteMember{Name: conly.Name, Ref: conly.Ref},
		Topics: []string{"t1"},
	})

	_ = requireScenarioNotSent(t, "forward", a.send(caller, "conly@hostB", "hello"),
		localpb.ErrorCode_ERROR_CODE_NOT_FOUND)
	if got := len(n.net.requests(a.fp, b.fp)); got != 1 {
		t.Fatalf("requests a -> b = %d, want 1: the message must reach the Broker the sender picked", got)
	}
	for _, pair := range [][2]peerID{{b.fp, c.fp}, {c.fp, b.fp}} {
		if got := len(n.net.requests(pair[0], pair[1])); got != 0 {
			t.Fatalf("requests %s -> %s = %d, want 0: a received message is never forwarded", pair[0], pair[1], got)
		}
	}
}

// TestScenarioNoCommonTopic checks that a peer member without a shared topic is
// rejected before any request and the target sees nothing.
func TestScenarioNoCommonTopic(t *testing.T) {
	n := newScenarioNetwork(t)
	a := n.broker(fakenetPeer(10), "hostA")
	b := n.broker(fakenetPeer(20), "hostB")
	n.net.setUp(a.fp, b.fp, true)

	caller, _ := a.addHandAgent("api-worker", "ta")
	_, frontend := b.addHandAgent("frontend", "tb")

	_ = requireScenarioNotSent(t, "no-topic", a.send(caller, "frontend@hostB", "hello"),
		localpb.ErrorCode_ERROR_CODE_NOT_VISIBLE)
	if got := len(n.net.requests(a.fp, b.fp)); got != 0 {
		t.Fatalf("requests = %d, want 0: visibility is decided before sending", got)
	}
	if calls := frontend.Calls(); len(calls) != 0 {
		t.Fatalf("target took %d hand-offs, want 0", len(calls))
	}
}

// TestScenarioTooLargeNoRequest checks that a message at the frame limit arrives
// and one byte over is rejected without a request.
func TestScenarioTooLargeNoRequest(t *testing.T) {
	n := newScenarioNetwork(t)
	a := n.broker(fakenetPeer(10), "hostA")
	b := n.broker(fakenetPeer(20), "hostB")
	n.net.setUp(a.fp, b.fp, true)

	sender, _ := a.addHandAgent("api-worker", "t1")
	target, frontend := b.addHandAgent("frontend", "t1")
	// Slower than a short fixture budget, so a size-limit test that borrows a
	// timing budget runs out here.
	b.delayHand(target.ID, 3*time.Second)
	settings := defaultScenarioSettings()
	settings.RequestTimeout = eventTimeout
	settings.InboxTimeout = eventTimeout
	a.settings.SetSettings(settings)
	b.settings.SetSettings(settings)

	atLimit := sendTextAtLimit(t, sender.Name, sender.Ref)
	if err := a.send(sender, "frontend@hostB", atLimit); err != nil {
		t.Fatalf("Send at the limit = %v, want nil", err)
	}
	calls := frontend.Calls()
	if len(calls) != 1 {
		t.Fatalf("target took %d hand-offs, want 1", len(calls))
	}
	if !strings.Contains(calls[0].Text, atLimit) {
		t.Fatal("the delivered body differs from the one at the limit")
	}

	before := len(n.net.requests(a.fp, b.fp))
	_ = requireScenarioNotSent(t, "over-limit", a.send(sender, "frontend@hostB", atLimit+"x"),
		localpb.ErrorCode_ERROR_CODE_TOO_LARGE)
	if after := len(n.net.requests(a.fp, b.fp)); after != before {
		t.Fatalf("requests after an oversized message = %d, want %d", after, before)
	}
}

// TestScenarioConcurrentSendsSameSession checks that one Agent can send
// concurrently to two Agents on one peer without losing or doubling a message.
func TestScenarioConcurrentSendsSameSession(t *testing.T) {
	n := newScenarioNetwork(t)
	a := n.broker(fakenetPeer(10), "hostA")
	b := n.broker(fakenetPeer(20), "hostB")
	n.net.setUp(a.fp, b.fp, true)

	sender, _ := a.addHandAgent("api-worker", "t1")
	_, first := b.addHandAgent("first", "t1")
	_, second := b.addHandAgent("second", "t1")
	settings := defaultScenarioSettings()
	settings.RequestTimeout = 3 * time.Second
	a.settings.SetSettings(settings)

	const perTarget = 10
	var wg sync.WaitGroup
	errs := make(chan error, 2*perTarget)
	for i := 0; i < perTarget; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			errs <- a.send(sender, "first@hostB", "to-first")
		}()
		go func() {
			defer wg.Done()
			errs <- a.send(sender, "second@hostB", "to-second")
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent Send = %v, want nil", err)
		}
	}

	for name, hand := range map[string]*scriptedHandoff{"first": first, "second": second} {
		if got := hand.Count(); got != perTarget {
			t.Fatalf("%s took %d hand-offs, want %d", name, got, perTarget)
		}
	}
}

// TestSendPeerResendSameIDAfterDrop checks that after a lost reply the sender
// resends the same message id and the receiver writes once.
func TestSendPeerResendSameIDAfterDrop(t *testing.T) {
	n := newScenarioNetwork(t)
	a := n.broker(fakenetPeer(10), "hostA")
	b := n.broker(fakenetPeer(20), "hostB")
	n.net.setUp(a.fp, b.fp, true)

	sender, _ := a.addHandAgent("api-worker", "t1")
	_, frontend := b.addHandAgent("frontend", "t1")

	n.net.dropReplies(a.fp, b.fp, 1)
	restoreWhenDown(t, n.net, a.fp, b.fp)

	if err := a.send(sender, "frontend@hostB", "hello"); err != nil {
		t.Fatalf("Send = %v, want nil", err)
	}
	if calls := frontend.Calls(); len(calls) != 1 {
		t.Fatalf("target took %d hand-offs, want 1", len(calls))
	}

	reqs := n.net.requests(a.fp, b.fp)
	if len(reqs) != 2 {
		t.Fatalf("requests = %d, want 2", len(reqs))
	}
	first, err := decodeDeliverRequest(reqs[0])
	if err != nil {
		t.Fatalf("decode first request: %v", err)
	}
	second, err := decodeDeliverRequest(reqs[1])
	if err != nil {
		t.Fatalf("decode second request: %v", err)
	}
	if first.MessageID != second.MessageID {
		t.Fatalf("resend id = %q, want the original %q", second.MessageID, first.MessageID)
	}
}

// TestSendPeerUnknownWhenRepliesKeepFailing checks that a send whose replies keep
// failing is unknown, not unreachable, and the target wrote once.
func TestSendPeerUnknownWhenRepliesKeepFailing(t *testing.T) {
	n := newScenarioNetwork(t)
	a := n.broker(fakenetPeer(10), "hostA")
	b := n.broker(fakenetPeer(20), "hostB")
	n.net.setUp(a.fp, b.fp, true)

	sender, _ := a.addHandAgent("api-worker", "t1")
	_, frontend := b.addHandAgent("frontend", "t1")

	n.net.dropReplies(a.fp, b.fp, 100)
	restoreWhenDown(t, n.net, a.fp, b.fp)

	e := requireScenarioError(t, a.send(sender, "frontend@hostB", "hello"))
	if e.Code != localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN {
		t.Fatalf("Code = %v, want DELIVERY_UNKNOWN", e.Code)
	}
	if !strings.HasPrefix(e.Message, "Delivery unknown: ") {
		t.Fatalf("Message = %q, want it to start with %q", e.Message, "Delivery unknown: ")
	}
	if calls := frontend.Calls(); len(calls) != 1 {
		t.Fatalf("target took %d hand-offs, want 1", len(calls))
	}
}

// TestSendPeerNothingAfterReturn checks that a send that reported an unknown
// result does not keep retrying in the background.
func TestSendPeerNothingAfterReturn(t *testing.T) {
	n := newScenarioNetwork(t)
	a := n.broker(fakenetPeer(10), "hostA")
	b := n.broker(fakenetPeer(20), "hostB")
	n.net.setUp(a.fp, b.fp, true)

	sender, _ := a.addHandAgent("api-worker", "t1")
	_, frontend := b.addHandAgent("frontend", "t1")

	n.net.dropReplies(a.fp, b.fp, 100)
	restoreWhenDown(t, n.net, a.fp, b.fp)

	e := requireScenarioError(t, a.send(sender, "frontend@hostB", "first"))
	if e.Code != localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN {
		t.Fatalf("first Send Code = %v, want DELIVERY_UNKNOWN", e.Code)
	}

	reqs := n.net.requests(a.fp, b.fp)
	if len(reqs) == 0 {
		t.Fatal("the first send never sent a request")
	}
	firstReq, err := decodeDeliverRequest(reqs[0])
	if err != nil {
		t.Fatalf("decode first request: %v", err)
	}
	before := scenarioRequestsWithID(t, reqs, firstReq.MessageID)

	// Stop losing replies so the sentinel can succeed.
	n.net.dropReplies(a.fp, b.fp, 0)
	n.net.setUp(a.fp, b.fp, true)
	if err := a.send(sender, "frontend@hostB", "sentinel"); err != nil {
		t.Fatalf("sentinel Send = %v, want nil", err)
	}
	calls := frontend.Calls()
	if len(calls) != 2 {
		t.Fatalf("target took %d hand-offs, want 2", len(calls))
	}
	if !strings.Contains(calls[0].Text, "first") || !strings.Contains(calls[1].Text, "sentinel") {
		t.Fatalf("hand-offs = %q, %q, want the abandoned message and the sentinel", calls[0].Text, calls[1].Text)
	}

	afterReqs := n.net.requests(a.fp, b.fp)
	if got := scenarioRequestsWithID(t, afterReqs, firstReq.MessageID); got != before {
		t.Fatalf("requests for the abandoned message grew from %d to %d after the send returned", before, got)
	}
	writes := 0
	for _, c := range frontend.Calls() {
		if strings.Contains(c.Text, "first") {
			writes++
		}
	}
	if writes != 1 {
		t.Fatalf("the abandoned message was handed off %d times, want 1", writes)
	}
}
