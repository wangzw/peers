package broker

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/deliverpb"
	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/runlog"
	"github.com/wangzw/peers/internal/testkit/linktest"
	"github.com/wangzw/peers/internal/topic"
	"github.com/wangzw/peers/internal/topic/topicpb"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

type wireConfig struct {
	*fakeConfig

	mu       sync.Mutex
	override map[string]config.Value
	errs     map[string]error
	gets     map[string]int
}

var _ ConfigSource = (*wireConfig)(nil)

func newWireConfig(t *testing.T) *wireConfig {
	t.Helper()
	c := &wireConfig{
		fakeConfig: newFakeConfig(t.TempDir()),
		override:   make(map[string]config.Value),
		errs:       make(map[string]error),
		gets:       make(map[string]int),
	}
	c.override["broker.alias"] = config.Value{Kind: config.KindString, String: "hostA"}
	c.override["send.link_retries"] = config.Value{Kind: config.KindInt, Int: 5}
	c.override["send.link_backoff"] = config.Value{Kind: config.KindDuration, Duration: 500 * time.Millisecond}
	c.override["send.request_timeout"] = config.Value{Kind: config.KindDuration, Duration: 20 * time.Second}
	c.override["send.inbox_retries"] = config.Value{Kind: config.KindInt, Int: 2}
	c.override["send.inbox_backoff"] = config.Value{Kind: config.KindDuration, Duration: 200 * time.Millisecond}
	c.override["send.inbox_timeout"] = config.Value{Kind: config.KindDuration, Duration: 5 * time.Second}
	c.override["send.dedupe_window"] = config.Value{Kind: config.KindDuration, Duration: 5 * time.Minute}
	return c
}

func (c *wireConfig) Get(key string) (config.Value, error) {
	c.mu.Lock()
	c.gets[key]++
	err := c.errs[key]
	v, ok := c.override[key]
	c.mu.Unlock()
	if err != nil {
		return config.Value{}, err
	}
	if ok {
		return v, nil
	}
	return c.fakeConfig.Get(key)
}

func (c *wireConfig) LoadEmbedded(o config.EmbeddedOptions) error {
	return c.fakeConfig.LoadEmbedded(o)
}

func (c *wireConfig) FlushAudit() { c.fakeConfig.FlushAudit() }

func (c *wireConfig) BrokerDataDirs() (system, user string, err error) {
	return c.fakeConfig.BrokerDataDirs()
}

func (c *wireConfig) setValue(key string, v config.Value) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.override[key] = v
}

func (c *wireConfig) fail(key string, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.errs[key] = err
}

func (c *wireConfig) getCount(key string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.gets[key]
}

// TestConfigSettingsReadsLive checks that the delivery sees a reloaded
// send.request_timeout on the next send.
func TestConfigSettingsReadsLive(t *testing.T) {
	c := newWireConfig(t)
	s := configSettings{cfg: c}

	if got := s.Send().RequestTimeout; got != 20*time.Second {
		t.Fatalf("initial RequestTimeout = %s, want 20s", got)
	}
	c.setValue("send.request_timeout", config.Value{Kind: config.KindDuration, Duration: 7 * time.Second})
	if got := s.Send().RequestTimeout; got != 7*time.Second {
		t.Fatalf("RequestTimeout after reload = %s, want 7s", got)
	}
	if got := c.getCount("send.request_timeout"); got != 2 {
		t.Fatalf("send.request_timeout was read %d times, want 2", got)
	}
}

// TestConfigSettingsFallsBackOnError checks that a failed read keeps the
// documented defaults and is logged.
func TestConfigSettingsFallsBackOnError(t *testing.T) {
	c := newWireConfig(t)
	c.fail("send.request_timeout", errors.New("read failed"))
	var buf bytes.Buffer
	level := new(slog.LevelVar)
	s := configSettings{cfg: c, log: runlog.NewLogger(&buf, level)}

	settings := s.Send()
	if got := settings.RequestTimeout; got != 20*time.Second {
		t.Fatalf("RequestTimeout after a failed read = %s, want the default 20s", got)
	}
	logged := buf.String()
	if !strings.Contains(logged, evConfigRead) || !strings.Contains(logged, "send.request_timeout") {
		t.Fatalf("log %q does not record the failed read of send.request_timeout", logged)
	}
}

// TestConfigSettingsDoesNotReadLinkRetryKeys checks that the two deprecated link
// keys no longer affect a send.
func TestConfigSettingsDoesNotReadLinkRetryKeys(t *testing.T) {
	c := newWireConfig(t)
	s := configSettings{cfg: c}

	_ = s.Send()

	for _, key := range []string{"send.link_retries", "send.link_backoff"} {
		if got := c.getCount(key); got != 0 {
			t.Fatalf("%s was read %d times, want 0", key, got)
		}
	}
}

// TestTopicVisibilityMapsTable checks that the topic-table adapter maps local
// visibility, remote visibility and remote members.
func TestTopicVisibilityMapsTable(t *testing.T) {
	topics := newFakeTopics()
	a := AgentID("agent-a")
	b := AgentID("agent-b")
	c := AgentID("agent-c")
	for _, id := range []AgentID{a, b, c} {
		topics.AgentChanged(id, Member{Name: string(id), Ref: "1a2b3c", Status: "idle"})
	}
	if err := topics.Join(a, "t1"); err != nil {
		t.Fatalf("Join(a, t1): %v", err)
	}
	if err := topics.Join(b, "t1"); err != nil {
		t.Fatalf("Join(b, t1): %v", err)
	}

	v := topicVisibility{topics}
	if !v.VisibleLocal(string(a), string(b)) {
		t.Fatal("VisibleLocal(a, b) = false, want true: both are in t1")
	}
	if v.VisibleLocal(string(a), string(c)) {
		t.Fatal("VisibleLocal(a, c) = true, want false: c shares no topic")
	}

	peer := fp(7)
	topics.SetRemote(peer, []Member{
		{Name: "frontend", Ref: "1a2b3c", PrevName: "api-old", Status: "busy"},
	}, map[string][]string{"frontend": {"t1"}})
	if !v.VisibleRemote(string(a), peer, "frontend", "1a2b3c") {
		t.Fatal("VisibleRemote(a, peer, frontend) = false, want true")
	}
	if v.VisibleRemote(string(a), peer, "unrelated", "1a2b3c") {
		t.Fatal("VisibleRemote for an unknown member = true, want false")
	}

	members := v.RemoteMembers(peer)
	if len(members) != 1 {
		t.Fatalf("RemoteMembers returned %d entries, want 1", len(members))
	}
	if got := members[0]; got.Name != "frontend" || got.Ref != "1a2b3c" || got.PrevName != "api-old" {
		t.Fatalf("RemoteMembers entry = %+v, want the injected name, ref and previous name", got)
	}
}

func newWireLinkPair(t *testing.T) (dialer, acceptor *link.Link, dialerPeers, acceptorPeers *linktest.FakePeers) {
	t.Helper()
	dialerPeers = linktest.NewFakePeers(t)
	acceptorPeers = linktest.NewFakePeers(t)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	clock := linktest.NewFakeClock(time.Unix(1_700_000_000, 0))

	dialer, err := link.New(link.Options{
		Peers:    dialerPeers,
		Settings: linktest.NewFakeSettings("dialer"),
		Clock:    clock,
		Logger:   logger,
	})
	if err != nil {
		t.Fatalf("link.New(dialer): %v", err)
	}
	acceptor, err = link.New(link.Options{
		Peers:    acceptorPeers,
		Settings: linktest.NewFakeSettings("acceptor"),
		Clock:    clock,
		Logger:   logger,
	})
	if err != nil {
		dialer.Close()
		t.Fatalf("link.New(acceptor): %v", err)
	}
	t.Cleanup(dialer.Close)
	t.Cleanup(acceptor.Close)
	return dialer, acceptor, dialerPeers, acceptorPeers
}

// newVersionMismatchPair builds a dialer and an acceptor that speak different
// link protocol versions, so the acceptor rejects the dialer's first round.
func newVersionMismatchPair(t *testing.T) (dialer, acceptor *link.Link, dialerPeers, acceptorPeers *linktest.FakePeers) {
	t.Helper()
	dialerPeers = linktest.NewFakePeers(t)
	acceptorPeers = linktest.NewFakePeers(t)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	clock := linktest.NewFakeClock(time.Unix(1_700_000_000, 0))

	dialer, err := link.New(link.Options{
		Peers:           dialerPeers,
		Settings:        linktest.NewFakeSettings("dialer"),
		Clock:           clock,
		Logger:          logger,
		ProtocolVersion: 1,
	})
	if err != nil {
		t.Fatalf("link.New(dialer): %v", err)
	}
	acceptor, err = link.New(link.Options{
		Peers:           acceptorPeers,
		Settings:        linktest.NewFakeSettings("acceptor"),
		Clock:           clock,
		Logger:          logger,
		ProtocolVersion: 2,
	})
	if err != nil {
		dialer.Close()
		t.Fatalf("link.New(acceptor): %v", err)
	}
	t.Cleanup(dialer.Close)
	t.Cleanup(acceptor.Close)
	return dialer, acceptor, dialerPeers, acceptorPeers
}

// TestLinkAdapterEstablished checks that the link adapter reports the link
// established and down with the real link.
func TestLinkAdapterEstablished(t *testing.T) {
	dialer, acceptor, dialerPeers, acceptorPeers := newWireLinkPair(t)
	if err := acceptor.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("Listen: %v", err)
	}
	linktest.Introduce(dialerPeers, acceptorPeers, "dialer", "acceptor", acceptor.Addr().String())
	dialer.Start()
	acceptor.Start()

	adapter := linkAdapter{dialer}
	peer := acceptorPeers.Fingerprint()
	waitForReg(t, "link established", func() bool { return adapter.Established(peer) })

	dialer.Close()
	waitForReg(t, "link down", func() bool { return !adapter.Established(peer) })
}

// TestDeliveryAssemblerRequiresUpstream checks that assembly fails, naming the
// input, when the link, topic or pairing input is missing.
func TestDeliveryAssemblerRequiresUpstream(t *testing.T) {
	cases := []struct {
		name    string
		deps    *Deps
		asm     *Assembly
		wantMsg string
	}{
		{
			name:    "link missing",
			deps:    &Deps{Topics: newFakeTopics(), Pairing: &fakePairing{}},
			asm:     &Assembly{},
			wantMsg: "link",
		},
		{
			name:    "topics missing",
			deps:    &Deps{Pairing: &fakePairing{}},
			asm:     &Assembly{Link: &link.Link{}},
			wantMsg: "topic",
		},
		{
			name:    "pairing missing",
			deps:    &Deps{Topics: newFakeTopics()},
			asm:     &Assembly{Link: &link.Link{}},
			wantMsg: "pairing",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			components, err := newDeliveryAssembler().Assemble(context.Background(), nil, tc.deps, tc.asm)
			if err == nil {
				t.Fatalf("Assemble with %s returned no error", tc.name)
			}
			if !strings.Contains(err.Error(), tc.wantMsg) {
				t.Fatalf("error %q does not name the missing %s assembler", err, tc.wantMsg)
			}
			if tc.deps.Delivery != nil {
				t.Fatalf("Assemble with %s still filled deps.Delivery", tc.name)
			}
			if components != nil {
				t.Fatalf("Assemble with %s returned %d components, want none", tc.name, len(components))
			}
		})
	}
}

// TestDeliveryAssemblerRegistersBeforeListen checks that the kind-400 handler is
// registered during assembly, so a request after the link starts gets a kind-401
// reply rather than an unsupported-kind reply.
func TestDeliveryAssemblerRegistersBeforeListen(t *testing.T) {
	remote, ours, remotePeers, ourPeers := newWireLinkPair(t)
	deps := &Deps{
		Topics:  newFakeTopics(),
		Pairing: &fakePairing{},
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	asm := &Assembly{Link: ours}

	components, err := newDeliveryAssembler().Assemble(context.Background(), newWireConfig(t), deps, asm)
	if err != nil {
		t.Fatalf("Assemble: %v", err)
	}
	if deps.Delivery == nil {
		t.Fatal("Assemble did not fill deps.Delivery")
	}
	if len(components) != 1 {
		t.Fatalf("Assemble returned %d components, want 1", len(components))
	}

	if err := ours.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("Listen: %v", err)
	}
	linktest.Introduce(remotePeers, ourPeers, "remote", "ours", ours.Addr().String())
	for _, c := range components {
		if err := c.Start(context.Background(), nil); err != nil {
			t.Fatalf("component Start: %v", err)
		}
	}
	remote.Start()
	ours.Start()

	ourFP := ourPeers.Fingerprint()
	adapter := linkAdapter{remote}
	waitForReg(t, "link established", func() bool { return adapter.Established(ourFP) })

	frame, err := encodeDeliverRequest(deliverRequest{
		MessageID:  newMessageID(),
		SenderName: "remote-agent",
		SenderRef:  "1a2b3c",
		TargetName: "target",
		Remaining:  time.Second,
		Text:       "hello",
	})
	if err != nil {
		t.Fatalf("encodeDeliverRequest: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	reply, sent, err := remote.Request(ctx, ourFP, frame)
	if err != nil {
		t.Fatalf("Request: %v (sent=%v)", err, sent)
	}
	if !sent {
		t.Fatal("Request reports the frame was not sent")
	}
	if got, want := reply.Kind, link.FrameKind(deliverpb.KindDeliverResult); got != want {
		t.Fatalf("reply kind = %d, want %d (kind 4 would mean the handler was not registered)", got, want)
	}
	detail, err := decodeDeliverResult(reply)
	if err != nil {
		t.Fatalf("decodeDeliverResult: %v", err)
	}
	if detail == nil {
		t.Fatal("reply decoded as delivered; the empty roster must produce an error result")
	}
}

// TestDefaultAssemblersIncludesDelivery checks that DefaultAssemblers has one
// delivery assembler running after the pairing-and-link and topic assemblers.
func TestDefaultAssemblersIncludesDelivery(t *testing.T) {
	asms := DefaultAssemblers()
	deliveryIndex := -1
	peerIndex := -1
	topicIndex := -1
	count := 0
	for i, a := range asms {
		switch a.Name() {
		case "delivery":
			count++
			deliveryIndex = i
		case "pairing and link":
			peerIndex = i
		case "topic":
			topicIndex = i
		}
	}
	if count != 1 {
		t.Fatalf("DefaultAssemblers contains %d delivery assemblers, want 1", count)
	}
	if peerIndex < 0 {
		t.Fatal("DefaultAssemblers no longer contains the pairing and link assembler")
	}
	if topicIndex < 0 {
		t.Fatal("DefaultAssemblers no longer contains the topic assembler")
	}
	if deliveryIndex < peerIndex {
		t.Fatalf("delivery assembler at %d runs before pairing and link at %d", deliveryIndex, peerIndex)
	}
	if deliveryIndex < topicIndex {
		t.Fatalf("delivery assembler at %d runs before topic at %d", deliveryIndex, topicIndex)
	}
}

// TestDeliveryAssemblerTrackerDiscardsRetainedRoster checks that the reachability
// tracker the delivery assembler builds takes the topic table as its roster
// source: when the grace period of a peer whose link is down expires, the peer's
// retained roster the reads were serving from is discarded.
func TestDeliveryAssemblerTrackerDiscardsRetainedRoster(t *testing.T) {
	tr := newTableTransport()
	reg := topic.New(tr, topic.Options{Self: link.Fingerprint{1}, RetainOnDown: true})
	reg.AgentChanged(topic.AgentID("a"), topic.Member{Name: "api", Ref: "aaaaaa", Status: "idle"})
	if err := reg.Join(topic.AgentID("a"), "t1"); err != nil {
		t.Fatalf("Join: %v", err)
	}
	peer := link.Fingerprint{2}
	salt := []byte("salt-1")
	tr.up(peer, salt)
	d1 := tableDigest(salt, peer, "t1")
	tr.inject(peer, topicpb.KindTopicDigests, &topicpb.TopicDigests{Digests: [][]byte{d1[:]}})
	tr.inject(peer, topicpb.KindRoster, &topicpb.Roster{
		Digest:  d1[:],
		Members: []*topicpb.Member{{Name: "frontend", Ref: "bbbbbb", Status: 1, Id: "bbbbbb" + strings.Repeat("0", 58)}},
	})
	tr.down(peer)

	_, ourLink, _, _ := newWireLinkPair(t)
	clock := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	cfg := newWireConfig(t)
	cfg.setValue("link.reconnect_grace", config.Value{Kind: config.KindDuration, Duration: 10 * time.Second})
	pairingOps := &fakePairing{peers: []pairing.Peer{{Fingerprint: peer, Alias: "hostB", Role: pairing.RoleDialer}}}
	deps := &Deps{Topics: topicTable{r: reg}, Pairing: pairingOps, Clock: clock, Logger: quietLogger()}
	if _, err := newDeliveryAssembler().Assemble(context.Background(), cfg, deps, &Assembly{Link: ourLink}); err != nil {
		t.Fatalf("Assemble: %v", err)
	}
	tracker, ok := deps.Reachability.(*reachabilityTracker)
	if !ok {
		t.Fatalf("deps.Reachability = %T, want the tracker the assembler builds", deps.Reachability)
	}

	if got := (topicTable{r: reg}).RemoteMembers(peer); len(got) == 0 {
		t.Fatalf("setup left no retained roster to discard")
	}
	tracker.onUp(peer, nil)
	tracker.onDown(peer)
	clock.Advance(10 * time.Second)

	if got := (topicTable{r: reg}).RemoteMembers(peer); got != nil {
		t.Fatalf("retained roster after the grace period = %+v, want nil (the tracker did not discard it)", got)
	}
}

// TestUnregisterForgetsTargetBuckets checks that an Agent leaving the table drops
// its inbound buckets so the quota table does not grow.
func TestUnregisterForgetsTargetBuckets(t *testing.T) {
	tb := newTestBroker(t)
	lim := newInboundLimiter(nil)
	comp := &deliveryComponent{agents: &agentTableAdapter{}, inbound: lim}
	if err := comp.Start(context.Background(), tb.b); err != nil {
		t.Fatalf("Start: %v", err)
	}

	leaver := registerAgentAs(t, tb, nil, "leaver")
	id := leaver.id

	peer := fakenetPeer(20)
	for i := 0; i < inboundLimitBurst; i++ {
		if ok, _ := lim.take(peer, string(id)); !ok {
			t.Fatalf("take %d for the registered Agent failed, want a full burst", i)
		}
	}
	if ok, _ := lim.take(peer, string(id)); ok {
		t.Fatal("take after the burst succeeded, want a refusal")
	}

	leaver.close()
	waitForReg(t, "the Agent's inbound buckets to be dropped", func() bool {
		ok, _ := lim.take(peer, string(id))
		return ok
	})
}

// TestDeliveryComponentAttachesBrokerLookup checks that starting the delivery
// component the assembler built attaches the Broker, so its Broker-reference
// lookups and self fingerprint are the ones matchBrokers and the sender field
// use.
func TestDeliveryComponentAttachesBrokerLookup(t *testing.T) {
	self := mustFP(t, strings.Repeat("a", 64))
	peerFP := mustFP(t, "6e604bee"+strings.Repeat("11", 28))
	b := newMatchBroker(t, self, "hostA", pairing.Peer{Alias: "hostB", Fingerprint: peerFP})
	_, ours, _, _ := newWireLinkPair(t)
	deps := &Deps{
		Topics:  newFakeTopics(),
		Pairing: &fakePairing{},
		Logger:  quietLogger(),
	}
	components, err := newDeliveryAssembler().Assemble(context.Background(), newWireConfig(t), deps, &Assembly{Link: ours})
	if err != nil {
		t.Fatalf("Assemble: %v", err)
	}
	d := deps.Delivery
	if d == nil || len(components) != 1 {
		t.Fatalf("Assemble returned delivery %v and %d components, want one of each", d, len(components))
	}
	if err := components[0].Start(context.Background(), b); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if d.deps.Brokers == nil {
		t.Fatal("Start did not attach the broker lookup")
	}
	ref := BrokerRef{Text: "hostB"}
	checkMatches(t, d.deps.Brokers.Match(ref), b.matchBrokers(ref))
	if got := d.deps.Brokers.Self(); got != self {
		t.Fatalf("Self() = %x, want %x", got, self)
	}
}

// TestDeliveryAssemblerRefusedLinkFailsSendAtOnce checks that the delivery
// assembler wires the reachability tracker and the topic roster, and that a link
// refused for an incompatible version makes a send to that peer fail at once
// with the version reason, instead of waiting out its budget.
func TestDeliveryAssemblerRefusedLinkFailsSendAtOnce(t *testing.T) {
	dialer, acceptor, dialerPeers, acceptorPeers := newVersionMismatchPair(t)
	if err := acceptor.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("Listen: %v", err)
	}
	linktest.Introduce(dialerPeers, acceptorPeers, "dialer", "acceptor", acceptor.Addr().String())

	peer := acceptorPeers.Fingerprint()
	reg := topic.New(dialer, topic.Options{Self: dialerPeers.Fingerprint()})
	pairingOps := &fakePairing{
		peers:       []pairing.Peer{{Fingerprint: peer, Alias: "hostB", Role: pairing.RoleDialer}},
		fingerprint: dialerPeers.Fingerprint(),
	}
	deps := &Deps{Topics: NewTopicTable(reg), Pairing: pairingOps, Logger: quietLogger()}
	if _, err := newDeliveryAssembler().Assemble(context.Background(), newWireConfig(t), deps, &Assembly{Link: dialer}); err != nil {
		t.Fatalf("Assemble: %v", err)
	}
	if deps.Reachability == nil {
		t.Fatal("the delivery assembler did not wire the reachability tracker")
	}
	if deps.Delivery == nil || deps.Delivery.deps.Reachability == nil {
		t.Fatal("the delivery does not read the reachability tracker the assembler built")
	}
	if deps.Delivery.deps.Roster == nil {
		t.Fatal("the delivery did not get the topic table as its roster source")
	}

	dialer.Start()
	acceptor.Start()
	waitForReg(t, "the refused round to mark the peer unreachable", func() bool {
		rec, ok := deps.Reachability.Reachability(peer)
		return ok && rec.State == ReachUnreachable && rec.Refused
	})

	budget := sendBudget{Start: time.Now(), Deadline: time.Now().Add(20 * time.Second)}
	start := time.Now()
	err := deps.Delivery.sendToPeer(context.Background(), peerSend{
		Caller:    agentView{ID: "caller", Name: "api-worker", Ref: "1a2b3c"},
		Peer:      peer,
		Addr:      parsedAddress{Alias: "hostB", Name: "frontend"},
		MessageID: "m1",
		Text:      "hi",
		Budget:    budget,
	})
	elapsed := time.Since(start)

	var e *Error
	if !errors.As(err, &e) || e.Code != localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE {
		t.Fatalf("send = %v, want peer_unreachable", err)
	}
	if !strings.Contains(e.Message, "link protocol version incompatible") {
		t.Fatalf("message = %q, want the version-incompatible reason", e.Message)
	}
	if strings.Contains(e.Message, "keeps trying to reconnect") || strings.Contains(e.Message, "waiting for it to connect") {
		t.Fatalf("message = %q, want no redial suffix on a refusal", e.Message)
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("elapsed = %v, want the send to return at once", elapsed)
	}
}

// removalSequence records the steps of an ephemeral peer's removal in the order
// they happen.
type removalSequence struct {
	mu    sync.Mutex
	steps []string
}

func (s *removalSequence) add(step string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.steps = append(s.steps, step)
}

func (s *removalSequence) reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.steps = nil
}

func (s *removalSequence) list() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.steps...)
}

// recordingPairing records the removal of an ephemeral peer and may run
// afterRemove before the removal callback's later steps.
type recordingPairing struct {
	*fakePairing
	seq         *removalSequence
	afterRemove func(fp pairing.Fingerprint)
}

func (p *recordingPairing) RemoveEphemeral(fp pairing.Fingerprint, pairedAt time.Time) bool {
	removed := p.fakePairing.RemoveEphemeral(fp, pairedAt)
	if p.seq != nil {
		p.seq.add("RemoveEphemeral")
	}
	if p.afterRemove != nil {
		p.afterRemove(fp)
	}
	return removed
}

// recordingConfig records audit writes in the removal sequence.
type recordingConfig struct {
	*wireConfig
	seq *removalSequence
}

func (c *recordingConfig) Audit(e config.Event) {
	c.wireConfig.Audit(e)
	if c.seq != nil {
		c.seq.add("audit")
	}
}

// sequenceWriter records run-log writes in the removal sequence.
type sequenceWriter struct {
	inner io.Writer
	seq   *removalSequence
}

func (w sequenceWriter) Write(p []byte) (int, error) {
	if w.seq != nil {
		w.seq.add("runlog")
	}
	return w.inner.Write(p)
}

// removalTopics reports the tracker's record step: removalUnpaired calls
// DiscardRetained only after it has deleted the record the removal timer fired
// for, so a discard while the record is gone is that step running. The grace
// timer's own discard runs while the record is still there.
type removalTopics struct {
	*fakeTopics
	seq     *removalSequence
	present func(peer peerID) bool
}

func (t *removalTopics) DiscardRetained(peer peerID) {
	if t.present != nil && !t.present(peer) {
		t.seq.add("PairingUnpaired")
	}
}

// RosterReady reports no wait: the removal tests never send to a live peer.
func (t *removalTopics) RosterReady(peer peerID) <-chan struct{} { return nil }

// ephemeralRemovalFixture is the delivery assembler's tracker and delivery built
// around a fake pairing table that holds one ephemeral peer.
type ephemeralRemovalFixture struct {
	tracker    *reachabilityTracker
	delivery   *delivery
	components []Component
	pairing    *fakePairing
	hook       *recordingPairing
	cfg        *recordingConfig
	topics     *removalTopics
	clock      *fakeClock
	logs       *syncBuffer
	seq        *removalSequence
	peer       pairing.Fingerprint
	pairedAt   time.Time
	grace      time.Duration
}

func newEphemeralRemovalFixture(t *testing.T) *ephemeralRemovalFixture {
	t.Helper()
	clock := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	const grace = 10 * time.Second
	seq := &removalSequence{}
	cfg := newWireConfig(t)
	cfg.setValue("link.reconnect_grace", config.Value{Kind: config.KindDuration, Duration: grace})
	peer := fp(2)
	pairedAt := clock.Now()
	basePairing := &fakePairing{peers: []pairing.Peer{{
		Fingerprint: peer,
		Alias:       "hostB",
		Role:        pairing.RoleDialer,
		Ephemeral:   true,
		PairedAt:    pairedAt,
	}}}
	hook := &recordingPairing{fakePairing: basePairing, seq: seq}
	topics := &removalTopics{fakeTopics: newFakeTopics(), seq: seq}
	logs := &syncBuffer{}
	deps := &Deps{
		Topics:  topics,
		Pairing: hook,
		Clock:   clock,
		Logger:  runlog.NewLogger(sequenceWriter{inner: logs, seq: seq}, new(slog.LevelVar)),
	}
	_, ourLink, _, _ := newWireLinkPair(t)
	recording := &recordingConfig{wireConfig: cfg, seq: seq}
	components, err := newDeliveryAssembler().Assemble(context.Background(),
		recording, deps, &Assembly{Link: ourLink})
	if err != nil {
		t.Fatalf("Assemble: %v", err)
	}
	tracker, ok := deps.Reachability.(*reachabilityTracker)
	if !ok {
		t.Fatalf("deps.Reachability = %T, want the tracker the assembler builds", deps.Reachability)
	}
	if deps.Delivery == nil {
		t.Fatal("Assemble did not fill deps.Delivery")
	}
	// Drive the inbound quota with the fake clock so a refill is exact.
	deps.Delivery.inbound.now = clock.Now
	f := &ephemeralRemovalFixture{
		tracker:    tracker,
		delivery:   deps.Delivery,
		components: components,
		pairing:    basePairing,
		hook:       hook,
		cfg:        recording,
		topics:     topics,
		clock:      clock,
		logs:       logs,
		seq:        seq,
		peer:       peer,
		pairedAt:   pairedAt,
		grace:      grace,
	}
	topics.present = f.hasRecord
	deps.Delivery.inbound.onDropPeer = func(peerID) { seq.add("buckets") }
	return f
}

// hasRecord reports whether the tracker still holds a record for peer.
func (f *ephemeralRemovalFixture) hasRecord(peer peerID) bool {
	f.tracker.mu.Lock()
	defer f.tracker.mu.Unlock()
	_, ok := f.tracker.records[peer]
	return ok
}

// hasBuckets reports whether the inbound limiter still holds a bucket for peer.
func (f *ephemeralRemovalFixture) hasBuckets(peer peerID) bool {
	f.delivery.inbound.mu.Lock()
	defer f.delivery.inbound.mu.Unlock()
	for key := range f.delivery.inbound.buckets {
		if key.peer == peer {
			return true
		}
	}
	return false
}

// stopComponent stops the delivery component, as the Broker's shutdown does.
func (f *ephemeralRemovalFixture) stopComponent(t *testing.T) {
	t.Helper()
	for _, c := range f.components {
		if c.Name() == "delivery" {
			c.Stop()
			return
		}
	}
	t.Fatal("the assembler returned no delivery component")
}

// spendInboundBurst spends every token of the peer's inbound bucket for one
// target, so a later take succeeds only when the bucket was forgotten.
func spendInboundBurst(t *testing.T, d *delivery, peer pairing.Fingerprint) {
	t.Helper()
	for i := 0; i < inboundLimitBurst; i++ {
		if ok, _ := d.inbound.take(peer, "target"); !ok {
			t.Fatalf("take %d failed, want a full burst", i)
		}
	}
	if ok, _ := d.inbound.take(peer, "target"); ok {
		t.Fatal("take after the burst succeeded, want a refusal before the removal")
	}
}

// TestDeliveryAssemblerRemovesEphemeralPeerAfterGrace checks that once an
// ephemeral peer's link has been down for the whole reconnect grace, the
// assembler's tracker removes the peer and forgets everything that depended on
// it, in the design's order: RemoveEphemeral, PairingUnpaired, the inbound
// buckets, the audit record and the run-log event.
func TestDeliveryAssemblerRemovesEphemeralPeerAfterGrace(t *testing.T) {
	f := newEphemeralRemovalFixture(t)
	spendInboundBurst(t, f.delivery, f.peer)
	if !f.hasBuckets(f.peer) {
		t.Fatal("the spent burst left no inbound bucket to forget")
	}
	// A send waiting on the peer registers a wait channel the removal must end.
	f.tracker.Unreachable(f.peer)

	f.tracker.onUp(f.peer, nil)
	f.tracker.onDown(f.peer)
	f.seq.reset()
	f.clock.Advance(f.grace)

	// The steps run in the design's order.
	want := []string{"RemoveEphemeral", "PairingUnpaired", "buckets", "audit", "runlog"}
	if got := f.seq.list(); strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("removal steps = %v, want %v", got, want)
	}
	if f.pairing.IsPeer(f.peer) {
		t.Fatal("the ephemeral peer is still paired after the grace period")
	}
	if _, ok := f.tracker.Reachability(f.peer); ok {
		t.Fatal("the tracker still holds a record after the removal")
	}
	f.tracker.mu.Lock()
	_, waiting := f.tracker.unreachCh[f.peer]
	f.tracker.mu.Unlock()
	if waiting {
		t.Fatal("the removal did not end the waits on the peer")
	}
	// The forgotten bucket starts full again: two takes in a row succeed.
	if ok, _ := f.delivery.inbound.take(f.peer, "target"); !ok {
		t.Fatal("the removal did not forget the peer's inbound buckets")
	}
	if ok, _ := f.delivery.inbound.take(f.peer, "target"); !ok {
		t.Fatal("the forgotten bucket did not start full")
	}

	events := auditsOf(f.cfg.fakeConfig, config.EventUnpaired)
	if len(events) != 1 {
		t.Fatalf("unpaired audit events = %d, want 1", len(events))
	}
	e := events[0]
	if e.Actor != "" || e.Account != "" {
		t.Fatalf("actor = (%q, %q), want both empty", e.Actor, e.Account)
	}
	if e.Peer == nil || e.Peer.Fingerprint != f.peer || e.Peer.Alias != "hostB" {
		t.Fatalf("Peer = %+v, want hostB with the peer's fingerprint", e.Peer)
	}
	if want := "ephemeral peer removed after its link was down for longer than link.reconnect_grace"; e.Detail != want {
		t.Fatalf("Detail = %q, want %q", e.Detail, want)
	}

	logged := f.logs.String()
	if !strings.Contains(logged, `"event":"peer_ephemeral_removed"`) {
		t.Fatalf("run log %q does not record peer_ephemeral_removed", logged)
	}
	if !strings.Contains(logged, f.peer.String()) || !strings.Contains(logged, `"alias":"hostB"`) {
		t.Fatalf("run log %q does not name the peer's fingerprint and alias", logged)
	}

	// A send to the removed peer's address fails as for a Broker that is not a
	// peer.
	b := &Broker{deps: Deps{Config: f.cfg.fakeConfig, Pairing: f.pairing}}
	f.delivery.deps.Brokers = brokerLookupAdapter{b: b}
	err := f.delivery.Send(context.Background(),
		agentView{ID: "caller", Name: "api-worker", Ref: "1a2b3c"}, "frontend@hostB", "hi")
	var sendErr *Error
	if !errors.As(err, &sendErr) || sendErr.Code != localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
		t.Fatalf("send = %v, want not_found", err)
	}
	if !strings.Contains(sendErr.Message, `no Broker is known as "hostB"`) {
		t.Fatalf("message = %q, want the unknown-Broker message", sendErr.Message)
	}
}

// TestDeliveryAssemblerKeepsReplacedPeerAfterGrace checks that when
// RemoveEphemeral reports false, because a pairing replaced the entry the timer
// was armed for, none of the later removal steps runs.
func TestDeliveryAssemblerKeepsReplacedPeerAfterGrace(t *testing.T) {
	f := newEphemeralRemovalFixture(t)
	spendInboundBurst(t, f.delivery, f.peer)
	f.tracker.Unreachable(f.peer)

	f.tracker.onUp(f.peer, nil)
	f.tracker.onDown(f.peer)

	// A pairing replaced the entry after the timer was armed.
	f.pairing.mu.Lock()
	f.pairing.peers = []pairing.Peer{{
		Fingerprint: f.peer,
		Alias:       "hostB",
		Role:        pairing.RoleDialer,
		Ephemeral:   true,
		PairedAt:    f.pairedAt.Add(time.Second),
	}}
	f.pairing.mu.Unlock()

	f.clock.Advance(f.grace)

	if !f.pairing.IsPeer(f.peer) {
		t.Fatal("the replaced peer was removed")
	}
	if _, ok := f.tracker.Reachability(f.peer); !ok {
		t.Fatal("the tracker dropped the record of a peer the removal did not remove")
	}
	f.tracker.mu.Lock()
	_, waiting := f.tracker.unreachCh[f.peer]
	f.tracker.mu.Unlock()
	if !waiting {
		t.Fatal("the removal ended the waits on a peer it did not remove")
	}
	if events := auditsOf(f.cfg.fakeConfig, config.EventUnpaired); len(events) != 0 {
		t.Fatalf("unpaired audit events = %d, want 0", len(events))
	}
	if logged := f.logs.String(); strings.Contains(logged, EvPeerEphemeralRemoved) {
		t.Fatalf("run log %q records a removal that did not happen", logged)
	}
	// The bucket was not forgotten: the grace refilled exactly one token, so the
	// first take succeeds and the second is refused.
	if ok, _ := f.delivery.inbound.take(f.peer, "target"); !ok {
		t.Fatal("the first take on the untouched bucket was refused, want the grace's refill")
	}
	if ok, _ := f.delivery.inbound.take(f.peer, "target"); ok {
		t.Fatal("a failed removal forgot the peer's inbound buckets")
	}
}

// TestDeliveryRemovalRepairedDuringRemovalIsAudited checks that a pairing that
// commits between RemoveEphemeral and the tracker's record step keeps its record
// and removal timer, while the removal that happened is still reported: only the
// record-scoped tracker step is skipped, and the inbound buckets, the unpaired
// audit record and the run-log event follow.
func TestDeliveryRemovalRepairedDuringRemovalIsAudited(t *testing.T) {
	f := newEphemeralRemovalFixture(t)
	spendInboundBurst(t, f.delivery, f.peer)
	f.tracker.Unreachable(f.peer)

	f.tracker.onUp(f.peer, nil)
	f.tracker.onDown(f.peer)

	renewed := pairing.Peer{
		Fingerprint: f.peer,
		Alias:       "hostB",
		Role:        pairing.RoleDialer,
		Ephemeral:   true,
		PairedAt:    f.pairedAt.Add(time.Minute),
	}
	f.hook.afterRemove = func(pairing.Fingerprint) {
		replacePeer(f.pairing, renewed)
		f.tracker.PairingCommitted(renewed)
	}

	f.clock.Advance(f.grace)

	if !f.pairing.IsPeer(f.peer) {
		t.Fatal("the removal dropped the re-paired entry")
	}
	if !f.hasRecord(f.peer) {
		t.Fatal("the removal dropped the re-paired peer's record")
	}
	f.tracker.mu.Lock()
	r := f.tracker.records[f.peer]
	armed := r != nil && r.removalTimer != nil
	f.tracker.mu.Unlock()
	if !armed {
		t.Fatal("the removal dropped the re-paired peer's removal timer")
	}
	events := auditsOf(f.cfg.fakeConfig, config.EventUnpaired)
	if len(events) != 1 {
		t.Fatalf("unpaired audit events = %d, want 1 for the removal that happened", len(events))
	}
	e := events[0]
	if e.Peer == nil || e.Peer.Fingerprint != f.peer || e.Peer.Alias != "hostB" {
		t.Fatalf("Peer = %+v, want hostB with the peer's fingerprint", e.Peer)
	}
	if want := "ephemeral peer removed after its link was down for longer than link.reconnect_grace"; e.Detail != want {
		t.Fatalf("Detail = %q, want %q", e.Detail, want)
	}
	logged := f.logs.String()
	if !strings.Contains(logged, `"event":"peer_ephemeral_removed"`) {
		t.Fatalf("run log %q does not record peer_ephemeral_removed", logged)
	}
	if !strings.Contains(logged, f.peer.String()) || !strings.Contains(logged, `"alias":"hostB"`) {
		t.Fatalf("run log %q does not name the peer's fingerprint and alias", logged)
	}
	f.delivery.inbound.mu.Lock()
	buckets := len(f.delivery.inbound.buckets)
	f.delivery.inbound.mu.Unlock()
	if buckets != 0 {
		t.Fatal("the removal did not forget the peer's inbound buckets")
	}
}

// TestDeliveryRemovalStopsAfterShutdown checks that stopping the delivery
// component stops the removal timers armed by the link's close, so no audit
// record or run-log event appears after the Broker stops.
func TestDeliveryRemovalStopsAfterShutdown(t *testing.T) {
	f := newEphemeralRemovalFixture(t)
	f.tracker.onUp(f.peer, nil)
	f.tracker.onDown(f.peer)

	f.stopComponent(t)
	f.clock.Advance(f.grace)

	if !f.pairing.IsPeer(f.peer) {
		t.Fatal("a removal fired after shutdown")
	}
	if events := auditsOf(f.cfg.fakeConfig, config.EventUnpaired); len(events) != 0 {
		t.Fatalf("unpaired audit events after stop = %d, want 0", len(events))
	}
	if logged := f.logs.String(); strings.Contains(logged, EvPeerEphemeralRemoved) {
		t.Fatalf("run log %q records a removal after stop", logged)
	}
	if n := f.clock.pendingTimers(); n != 0 {
		t.Fatalf("pending timers after stop = %d, want 0", n)
	}
}

// TestDeliveryComponentWiresOfferTable checks that the component gives the
// delivery the Broker's offer table at start.
func TestDeliveryComponentWiresOfferTable(t *testing.T) {
	table := newOfferTable(time.Now, nil, nil, nil, nil)
	b := &Broker{offers: table}
	d := newDelivery(deliveryDeps{})
	c := &deliveryComponent{agents: &agentTableAdapter{}, delivery: d}
	if err := c.Start(context.Background(), b); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if d.deps.Offers != table {
		t.Fatal("the component did not give the delivery the Broker's offer table")
	}
}
