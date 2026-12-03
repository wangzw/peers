package broker

import (
	"bytes"
	"sort"
	"strings"

	"github.com/wangzw/peers/internal/pairing"
)

// brokerMatch is one Broker that a BrokerRef names.
type brokerMatch struct {
	// Fingerprint identifies the Broker.
	Fingerprint pairing.Fingerprint
	// Self reports that the match is this Broker itself.
	Self bool
	// Alias is the Broker's own alias; for an empty one it is the rendered
	// fingerprint prefix.
	Alias string
	// ByAlias reports that ref named the Broker by alias.
	ByAlias bool
	// ByPrefix reports that ref named the Broker by fingerprint prefix.
	ByPrefix bool
}

// matchBrokers returns this Broker and its committed peers that ref names,
// sorted by fingerprint. A fingerprint ref matches by prefix only; any other
// ref matches by alias equality and, when it is 8 to 64 hex digits, also by
// fingerprint prefix. A value that is both an alias and a prefix matches both.
func (b *Broker) matchBrokers(ref BrokerRef) []brokerMatch {
	var out []brokerMatch
	prefixText := ref.Text
	if ref.CaseInsensitive {
		prefixText = strings.ToLower(prefixText)
	}
	prefixable := isFingerprintPrefix(prefixText)
	add := func(fp pairing.Fingerprint, self bool, alias string) {
		if alias == "" {
			alias = FingerprintPrefix(fp)
		}
		m := brokerMatch{Fingerprint: fp, Self: self, Alias: alias}
		if !ref.Fingerprint {
			m.ByAlias = alias == ref.Text
		}
		if prefixable {
			m.ByPrefix = strings.HasPrefix(fp.String(), prefixText)
		}
		if m.ByAlias || m.ByPrefix {
			out = append(out, m)
		}
	}

	var selfAlias string
	if b.deps.Config != nil {
		if v, err := b.deps.Config.Get("broker.alias"); err == nil {
			selfAlias = v.String
		}
	}
	if selfFP, ok := b.selfFingerprint(); ok {
		add(selfFP, true, selfAlias)
	}
	if b.deps.Pairing != nil {
		for _, peer := range b.deps.Pairing.Peers() {
			add(peer.Fingerprint, false, peer.Alias)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return bytes.Compare(out[i].Fingerprint[:], out[j].Fingerprint[:]) < 0
	})
	return out
}

// selfFingerprint returns this Broker's fingerprint; ok is false when no pairing
// supplies one.
func (b *Broker) selfFingerprint() (pairing.Fingerprint, bool) {
	if b.deps.Pairing == nil {
		return pairing.Fingerprint{}, false
	}
	id, ok := b.deps.Pairing.(interface{ Fingerprint() pairing.Fingerprint })
	if !ok {
		return pairing.Fingerprint{}, false
	}
	fp := id.Fingerprint()
	if fp.IsZero() {
		return pairing.Fingerprint{}, false
	}
	return fp, true
}

// brokerLabel renders a match as its alias and its full fingerprint, the form
// every error that lists several Brokers uses.
func brokerLabel(m brokerMatch) string {
	return m.Alias + " (" + m.Fingerprint.String() + ")"
}
