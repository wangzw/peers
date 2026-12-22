package broker

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/internal/pairing"
)

const evConfigRead = "config_read"

type linkAdapter struct{ *link.Link }

// Established reports whether the link to p is established.
func (a linkAdapter) Established(p peerID) bool {
	return a.State(p).Phase == link.PhaseEstablished
}

type topicVisibility struct{ t TopicTable }

// VisibleLocal reports whether two local Agents share a topic.
func (v topicVisibility) VisibleLocal(a, b string) bool {
	_, ok := v.t.Visible(AgentID(a), VisibleAgent{Local: AgentID(b)})
	return ok
}

// VisibleRemote reports whether a local Agent shares a topic with a member the
// peer reported.
func (v topicVisibility) VisibleRemote(local string, peer peerID, name, ref string) bool {
	_, ok := v.t.Visible(AgentID(local), VisibleAgent{
		Peer:   peer,
		Member: Member{Name: name, Ref: ref},
	})
	return ok
}

// RemoteMembers returns the peer's member entries in the current intersection.
func (v topicVisibility) RemoteMembers(peer peerID) []remoteMember {
	members := v.t.RemoteMembers(peer)
	out := make([]remoteMember, len(members))
	for i, m := range members {
		out[i] = remoteMember{
			Name:        m.Name,
			Ref:         m.Ref,
			PrevName:    m.PrevName,
			Account:     m.Account,
			RefRequired: m.RefRequired,
		}
	}
	return out
}

type configSettings struct {
	cfg ConfigSource
	log *slog.Logger
}

// Send returns the current send settings, reading every key afresh.
func (s configSettings) Send() sendSettings {
	return sendSettings{
		RequestTimeout: s.duration("send.request_timeout", 20*time.Second),
		InboxBackoff:   s.duration("send.inbox_backoff", 200*time.Millisecond),
		InboxTimeout:   s.duration("send.inbox_timeout", 5*time.Second),
		DedupeWindow:   s.duration("send.dedupe_window", 5*time.Minute),
		InboxRetries:   s.integer("send.inbox_retries", 2),
	}
}

// LocalAlias returns the effective broker.alias value, or "" when the read
// fails.
func (s configSettings) LocalAlias() string {
	v, err := s.cfg.Get("broker.alias")
	if err != nil {
		s.readFailed("broker.alias", err)
		return ""
	}
	return v.String
}

// Offline reports the current broker.offline value; a failed read is treated as
// online and logged.
func (s configSettings) Offline() bool {
	v, err := s.cfg.Get("broker.offline")
	if err != nil {
		s.readFailed("broker.offline", err)
		return false
	}
	return v.Bool
}

// Grace returns the current link.reconnect_grace value, the reconnect grace
// period read each time a link goes down.
func (s configSettings) Grace() time.Duration {
	return s.duration("link.reconnect_grace", 2*time.Minute)
}

// ReconnectMin returns the current link.reconnect_min value, the minimum redial
// spacing read at each redial prompt.
func (s configSettings) ReconnectMin() time.Duration {
	return s.duration("link.reconnect_min", time.Second)
}

// RedialFor returns the current link.redial_for value, how long a dialer redials
// a peer without a link, or 10m when it cannot be read.
func (s configSettings) RedialFor() time.Duration {
	v, err := s.cfg.Get("link.redial_for")
	if err != nil || v.Kind != config.KindDuration || v.Duration <= 0 {
		return 10 * time.Minute
	}
	return v.Duration
}

func (s configSettings) duration(key string, def time.Duration) time.Duration {
	v, err := s.cfg.Get(key)
	if err != nil {
		s.readFailed(key, err)
		return def
	}
	return v.Duration
}

func (s configSettings) integer(key string, def int) int {
	v, err := s.cfg.Get(key)
	if err != nil {
		s.readFailed(key, err)
		return def
	}
	return int(v.Int)
}

func (s configSettings) readFailed(key string, err error) {
	logger := s.log
	if logger == nil {
		logger = slog.Default()
	}
	logger.Error(evConfigRead, "key", key, "error", err)
}

// agentTableAdapter adapts the Broker's agent table to localAgents; the Broker
// is attached at component start, and the pointer is atomic so an early handler
// does not race with it.
type agentTableAdapter struct {
	broker atomic.Pointer[Broker]
}

func (a *agentTableAdapter) setBroker(b *Broker) {
	a.broker.Store(b)
}

// Lookup returns the snapshot of the Agent with the given ID.
func (a *agentTableAdapter) Lookup(id string) (agentView, bool) {
	b := a.broker.Load()
	if b == nil {
		return agentView{}, false
	}
	s, ok := b.lookupAgent(AgentID(id))
	if !ok {
		return agentView{}, false
	}
	return viewOf(s), true
}

// All returns every local Agent's snapshot, sorted by ID.
func (a *agentTableAdapter) All() []agentView {
	b := a.broker.Load()
	if b == nil {
		return nil
	}
	agents := b.allAgents()
	out := make([]agentView, len(agents))
	for i, s := range agents {
		out[i] = viewOf(s)
	}
	return out
}

// viewOf converts an agent snapshot to a read-only view.
func viewOf(s agentSnapshot) agentView {
	return agentView{
		ID:               string(s.ID),
		Name:             s.Name,
		Ref:              s.Ref,
		RefPinned:        s.RefPinned,
		RefMandatory:     s.RefMandatory,
		Address:          s.UniqueAddress,
		Account:          callerAccount(s.Caller),
		UID:              s.Caller.UID,
		NameOwnerUID:     s.NameOwnerUID,
		NameOwned:        s.NameOwned,
		PrevNameOwnerUID: s.PrevNameOwnerUID,
		PrevNameOwned:    s.PrevNameOwned,
		PrevName:         s.PrevName,
		Hand:             s.Hand,
	}
}

// deliveryAssembler builds the delivery and registers the request handler before
// Run binds the link listener, so no inbound request arrives unhandled.
type deliveryAssembler struct{}

func newDeliveryAssembler() Assembler { return deliveryAssembler{} }

// Name is the assembler's name in startup errors.
func (deliveryAssembler) Name() string { return "delivery" }

// Assemble constructs the delivery and installs it in Deps.
func (deliveryAssembler) Assemble(_ context.Context, cfg ConfigSource, deps *Deps, asm *Assembly) ([]Component, error) {
	if asm.Link == nil || deps.Topics == nil || deps.Pairing == nil {
		return nil, errors.New("delivery needs the link, topic and pairing assemblers to run first")
	}

	settings := configSettings{cfg: cfg, log: deps.Logger}
	// The tracker subscribes to the link before Run starts it, so no up, down or
	// failure event is missed. Only the topic table can drop a retained roster.
	roster, _ := deps.Topics.(rosterSource)
	var tracker *reachabilityTracker
	var d *delivery
	// removeEphemeral carries out an ephemeral peer's removal after its link
	// stayed down for the whole grace period. The alias is read before
	// RemoveEphemeral removes the entry, as Disconnect does; a false report means
	// the removal no longer applies, so none of the later steps runs. The
	// tracker's record step applies only while the tracker still holds the record
	// the removal timer fired for, so a pairing that committed in the meantime
	// keeps its record and timer; the removal itself happened, so the rest of the
	// steps run and report it.
	removeEphemeral := func(fingerprint pairing.Fingerprint, pairedAt time.Time) {
		alias, _ := deps.Pairing.Alias(fingerprint)
		if !deps.Pairing.RemoveEphemeral(fingerprint, pairedAt) {
			return
		}
		tracker.removalUnpaired(fingerprint)
		if d != nil {
			d.inbound.dropPeer(fingerprint)
		}
		cfg.Audit(ephemeralRemovedEvent(fingerprint, alias))
		logger := deps.Logger
		if logger == nil {
			logger = slog.Default()
		}
		logger.Info(EvPeerEphemeralRemoved, "fingerprint", fingerprint.String(), "alias", alias)
	}
	tracker = newReachabilityTracker(reachabilityOptions{
		Pairing:         deps.Pairing,
		Link:            peerLinkAdapter{l: asm.Link},
		Roster:          roster,
		Clock:           deps.Clock,
		Grace:           settings.Grace,
		ReconnectMin:    settings.ReconnectMin,
		removeEphemeral: removeEphemeral,
	})
	deps.Reachability = tracker

	agents := &agentTableAdapter{}
	d = newDelivery(deliveryDeps{
		Agents:       agents,
		Topics:       topicVisibility{deps.Topics},
		Peers:        deps.Pairing,
		Link:         linkAdapter{asm.Link},
		Settings:     settings,
		Audit:        cfg,
		Reachability: tracker,
		Roster:       roster,
		Clock:        time.Now,
		Log:          deps.Logger,
	})
	d.register()
	deps.Delivery = d
	return []Component{&deliveryComponent{agents: agents, inbound: d.inbound, delivery: d, tracker: tracker}}, nil
}

// brokerLookupAdapter answers Broker-reference questions from the Broker the
// delivery component is attached to.
type brokerLookupAdapter struct{ b *Broker }

// Match returns the Brokers ref names.
func (a brokerLookupAdapter) Match(ref BrokerRef) []brokerMatch {
	if a.b == nil {
		return nil
	}
	return a.b.matchBrokers(ref)
}

// Self returns this Broker's fingerprint, or the zero fingerprint when none is
// known.
func (a brokerLookupAdapter) Self() pairing.Fingerprint {
	if a.b == nil {
		return pairing.Fingerprint{}
	}
	fp, _ := a.b.selfFingerprint()
	return fp
}

type deliveryComponent struct {
	agents   *agentTableAdapter
	inbound  *inboundLimiter
	delivery *delivery
	tracker  *reachabilityTracker
}

// Name is the component's name in startup errors.
func (*deliveryComponent) Name() string { return "delivery" }

// Start attaches the Broker before the link starts and the local socket is
// served, so no delivery observes a nil Broker.
func (c *deliveryComponent) Start(_ context.Context, b *Broker) error {
	if b == nil {
		// The wiring test starts the component with no Broker to check the
		// handler is installed before the link listens.
		return nil
	}
	c.agents.setBroker(b)
	if c.delivery != nil {
		c.delivery.deps.Brokers = brokerLookupAdapter{b: b}
		c.delivery.deps.Offers = b.offers
	}
	// A target that leaves the table cannot receive another message; dropping
	// its buckets keeps the quota table bounded.
	b.onUnregister(func(id AgentID) { c.inbound.dropTarget(string(id)) })
	return nil
}

// Stop stops the reachability tracker's timers: the link has already closed, so
// its down events armed a removal timer that must not fire after shutdown. The
// handler and subscriptions live as long as the process does.
func (c *deliveryComponent) Stop() {
	if c.tracker != nil {
		c.tracker.stop()
	}
}

var (
	_ deliveryLink   = linkAdapter{}
	_ visibility     = topicVisibility{}
	_ settingsSource = configSettings{}
	_ localAgents    = (*agentTableAdapter)(nil)
	_ peerTable      = PairingOps(nil)
	_ Assembler      = deliveryAssembler{}
	_ Component      = (*deliveryComponent)(nil)
)
