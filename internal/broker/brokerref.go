package broker

import (
	"bytes"
	"encoding/hex"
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
	// Alias is the Broker's alias for display, or its rendered fingerprint
	// prefix when it has none.
	Alias string
	// ByAlias reports that ref named the Broker by alias.
	ByAlias bool
	// ByPrefix reports that ref named the Broker by fingerprint prefix.
	ByPrefix bool
}

// Matches reports whether ref names the Broker with the given alias and
// fingerprint. byAlias is true when ref is not fingerprint-only and alias equals
// Text exactly; byPrefix is true when Text is 8 to 64 hex digits that prefix fp.
// Text must be lowercase hexadecimal unless CaseInsensitive is set. A value that
// is both an alias and a prefix can match both ways. An empty alias is matched
// as given, not replaced with a fingerprint prefix.
func (ref BrokerRef) Matches(alias string, fp [32]byte) (byAlias, byPrefix bool) {
	if !ref.Fingerprint {
		byAlias = alias == ref.Text
	}
	prefixText := ref.Text
	if ref.CaseInsensitive {
		prefixText = strings.ToLower(prefixText)
	}
	if isFingerprintPrefix(prefixText) {
		byPrefix = strings.HasPrefix(hex.EncodeToString(fp[:]), prefixText)
	}
	return byAlias, byPrefix
}

// matchBrokers returns this Broker and its committed peers that ref names,
// sorted by fingerprint.
func (b *Broker) matchBrokers(ref BrokerRef) []brokerMatch {
	var out []brokerMatch
	add := func(fp pairing.Fingerprint, self bool, alias string) {
		m := brokerMatch{Fingerprint: fp, Self: self, Alias: alias}
		m.ByAlias, m.ByPrefix = ref.Matches(alias, fp)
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
		if selfAlias == "" {
			selfAlias = FingerprintPrefix(selfFP)
		}
		add(selfFP, true, selfAlias)
	}
	if b.deps.Pairing != nil {
		for _, peer := range b.deps.Pairing.Peers() {
			add(peer.Fingerprint, false, displayPeerAlias(peer))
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
