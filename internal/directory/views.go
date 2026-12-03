package directory

import (
	"bytes"
	"sort"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/pairing"
)

type viewCardRecord struct {
	publisher Fingerprint
	alias     string
	addresses []config.AdvertisedAddr
}

type viewTopicRecord struct {
	name        string
	description string
	version     uint64
	publisher   Fingerprint
	isPeer      bool
}

// Brokers returns every paired peer and every non-peer that holds a live card,
// sorted by alias and then fingerprint. The local Broker never appears. The
// record snapshot is taken under the read lock; the peer table and link status
// are queried outside it.
func (d *Directory) Brokers() []KnownBroker {
	now := d.now()
	self := d.viewSelf()
	cards := d.viewCards(now)

	byPublisher := make(map[Fingerprint]viewCardRecord, len(cards))
	for _, c := range cards {
		byPublisher[c.publisher] = c
	}

	peers := d.peers.Peers()
	isPeer := make(map[Fingerprint]bool, len(peers))
	out := make([]KnownBroker, 0, len(peers)+len(cards))

	for _, p := range peers {
		isPeer[p.Fingerprint] = true
		card, hasCard := byPublisher[p.Fingerprint]
		addrs := viewPeerAddresses(p, card, hasCard)
		phase := d.links.Status(p.Fingerprint).Phase
		alias, _ := d.peers.Alias(p.Fingerprint)
		out = append(out, KnownBroker{
			Fingerprint: p.Fingerprint,
			Alias:       alias,
			Addresses:   addrs,
			IsPeer:      true,
			Role:        p.Role,
			Status:      d.viewStatus(phase, addrs),
			Link:        phase,
			Detail:      "",
		})
	}

	for _, c := range cards {
		if c.publisher == self || isPeer[c.publisher] {
			continue
		}
		addrs := c.addresses
		if addrs == nil {
			addrs = []config.AdvertisedAddr{}
		}
		out = append(out, KnownBroker{
			Fingerprint: c.publisher,
			Alias:       c.alias,
			Addresses:   addrs,
			IsPeer:      false,
			Role:        pairing.RoleUnknown,
			Status:      d.viewStatus(LinkNone, addrs),
			Link:        LinkNone,
			Detail:      "",
		})
	}

	sort.Slice(out, func(i, j int) bool {
		if out[i].Alias != out[j].Alias {
			return out[i].Alias < out[j].Alias
		}
		return bytes.Compare(out[i].Fingerprint[:], out[j].Fingerprint[:]) < 0
	})
	return out
}

// PublicTopics returns the live public topic declarations of the whole
// directory, including the local Broker's own, merged one entry per name and
// ordered by name. The description is the one the tiering rule selects for the
// name, and a declaration with an invalid name or description is left out.
func (d *Directory) PublicTopics() []PublicTopic {
	now := d.now()

	d.mu.RLock()
	self := d.st.self
	decls := make([]viewTopicRecord, 0, len(d.st.records))
	for _, r := range d.st.records {
		if !liveRecord(r, now) {
			continue
		}
		ann := r.body.GetTopicAnnouncement()
		if ann == nil {
			continue
		}
		if !validPublicTopicName(ann.GetName()) || !validDescription(ann.GetDescription()) {
			continue
		}
		decls = append(decls, viewTopicRecord{
			name:        ann.GetName(),
			description: ann.GetDescription(),
			version:     r.version,
			publisher:   r.id.publisher,
		})
	}
	d.mu.RUnlock()

	// Query the peer table outside the directory lock: a peer callback may
	// re-enter the directory.
	type mergedTopic struct {
		best  viewTopicRecord
		tier  int
		count int
	}
	byName := make(map[string]*mergedTopic, len(decls))
	for _, decl := range decls {
		tier := 2
		switch {
		case decl.publisher == self:
			tier = 0
		case d.peers.IsPeer(decl.publisher):
			tier = 1
		}
		decl.isPeer = tier == 1
		m, ok := byName[decl.name]
		if !ok {
			byName[decl.name] = &mergedTopic{best: decl, tier: tier, count: 1}
			continue
		}
		m.count++
		if tier < m.tier || (tier == m.tier && betterTopicDeclaration(decl, m.best)) {
			m.best = decl
			m.tier = tier
		}
	}

	cardAlias := make(map[Fingerprint]string)
	for _, c := range d.viewCards(now) {
		cardAlias[c.publisher] = c.alias
	}

	out := make([]PublicTopic, 0, len(byName))
	for _, m := range byName {
		alias := cardAlias[m.best.publisher]
		if m.best.isPeer {
			alias, _ = d.peers.Alias(m.best.publisher)
		}
		out = append(out, PublicTopic{
			Name:           m.best.name,
			Description:    m.best.description,
			Publisher:      m.best.publisher,
			PublisherAlias: alias,
			Declarers:      m.count,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func betterTopicDeclaration(a, b viewTopicRecord) bool {
	if a.version != b.version {
		return a.version > b.version
	}
	return bytes.Compare(a.publisher[:], b.publisher[:]) < 0
}

// CardsByAddress returns one CardRef for every publisher whose live card
// advertises address, deduplicated and sorted ascending by fingerprint, or nil
// when no card matches. A relay address is compared with the relay items by its
// canonical relay address; any other address is compared with the direct items
// by its canonical host:port. Addresses advertised with an unknown kind or an
// illegal spelling and the local Broker's own card are ignored. A ref carries
// the alias Pairing.Alias returns when the publisher is a peer, and the alias on
// its card otherwise. A publisher chooses its own version, so do not pick a
// single winner by version.
func (d *Directory) CardsByAddress(address string) []pairing.CardRef {
	now := d.now()
	self := d.viewSelf()
	cards := d.viewCards(now)
	relayAddr, _, isRelay := recognizeRelay(address)
	directAddr := pairing.CanonicalAddress(address)

	var out []pairing.CardRef
	seen := make(map[Fingerprint]bool, len(cards))
	for _, c := range cards {
		if c.publisher == self || seen[c.publisher] {
			continue
		}
		for _, a := range c.addresses {
			if !addressMatches(a, isRelay, relayAddr, directAddr) {
				continue
			}
			seen[c.publisher] = true
			alias := c.alias
			if d.peers.IsPeer(c.publisher) {
				if peerAlias, ok := d.peers.Alias(c.publisher); ok {
					alias = peerAlias
				}
			}
			out = append(out, pairing.CardRef{Fingerprint: c.publisher, Alias: alias})
			break
		}
	}
	if len(out) == 0 {
		return nil
	}
	sort.Slice(out, func(i, j int) bool {
		return bytes.Compare(out[i].Fingerprint[:], out[j].Fingerprint[:]) < 0
	})
	return out
}

func (d *Directory) viewCards(now time.Time) []viewCardRecord {
	d.mu.RLock()
	defer d.mu.RUnlock()

	out := make([]viewCardRecord, 0, len(d.st.records))
	for _, r := range d.st.records {
		if !liveRecord(r, now) {
			continue
		}
		card := r.body.GetBrokerCard()
		if card == nil {
			continue
		}
		out = append(out, viewCardRecord{
			publisher: r.id.publisher,
			alias:     card.GetAlias(),
			addresses: directFirst(knownAddrs(card)),
		})
	}
	return out
}

func (d *Directory) viewSelf() Fingerprint {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.st.self
}

// directFirst returns addrs with every direct item before every relay item,
// keeping the order within each kind. addrs must hold only recognized items.
func directFirst(addrs []config.AdvertisedAddr) []config.AdvertisedAddr {
	if len(addrs) < 2 {
		return addrs
	}
	out := make([]config.AdvertisedAddr, 0, len(addrs))
	for _, a := range addrs {
		if a.Kind == config.AdvertisedKindDirect {
			out = append(out, a)
		}
	}
	for _, a := range addrs {
		if a.Kind == config.AdvertisedKindRelay {
			out = append(out, a)
		}
	}
	return out
}

// viewPeerAddresses builds a peer's address list: the acceptor-announced
// candidates first when this side is the dialer, then the live card's items;
// every direct item comes before every relay item. Direct items are
// deduplicated by address and relay items by canonical relay address; an
// acceptor side takes only the card's items.
func viewPeerAddresses(p pairing.Peer, card viewCardRecord, hasCard bool) []config.AdvertisedAddr {
	direct := make([]config.AdvertisedAddr, 0, len(p.Candidates))
	var relay []config.AdvertisedAddr
	seenDirect := make(map[string]bool, len(p.Candidates))
	seenRelay := make(map[string]bool)

	addDirect := func(addr string) {
		if seenDirect[addr] {
			return
		}
		seenDirect[addr] = true
		direct = append(direct, config.AdvertisedAddr{Kind: config.AdvertisedKindDirect, Addr: addr})
	}
	addRelay := func(canonical string) {
		if seenRelay[canonical] {
			return
		}
		seenRelay[canonical] = true
		relay = append(relay, config.AdvertisedAddr{Kind: config.AdvertisedKindRelay, Addr: canonical})
	}
	add := func(a config.AdvertisedAddr) {
		switch a.Kind {
		case config.AdvertisedKindDirect:
			addDirect(a.Addr)
		case config.AdvertisedKindRelay:
			if canonical, _, ok := recognizeRelay(a.Addr); ok {
				addRelay(canonical)
			}
		}
	}

	if p.Role == pairing.RoleDialer {
		for _, c := range p.Candidates {
			if c.Source != pairing.SourceAcceptor {
				continue
			}
			if canonical, _, ok := recognizeRelay(c.Addr); ok {
				addRelay(canonical)
				continue
			}
			addDirect(c.Addr)
		}
	}
	if hasCard {
		for _, a := range card.addresses {
			add(a)
		}
	}
	return append(direct, relay...)
}

func addressMatches(a config.AdvertisedAddr, isRelay bool, relayAddr, directAddr string) bool {
	if isRelay {
		return a.Kind == config.AdvertisedKindRelay && a.Addr == relayAddr
	}
	return a.Kind == config.AdvertisedKindDirect && pairing.CanonicalAddress(a.Addr) == directAddr
}

// viewStatus reports connected when the link is established; otherwise it is
// connectable when at least one listed address is usable and unreachable when
// none is. It runs outside the directory lock, so HasRelayKey may take its own.
func (d *Directory) viewStatus(phase LinkPhase, addrs []config.AdvertisedAddr) BrokerStatus {
	if phase == LinkEstablished {
		return StatusConnected
	}
	for _, a := range addrs {
		if d.UsableAddress(a) {
			return StatusConnectable
		}
	}
	return StatusUnreachable
}
