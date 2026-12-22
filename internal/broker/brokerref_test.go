package broker

import (
	"encoding/hex"
	"reflect"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/pairing"
)

// fingerprintPairing is the broker's view of pairing with a self identity, which
// PairingOps alone does not expose; matchBrokers reads the fingerprint through
// the optional method.
type fingerprintPairing struct {
	*fakePairing
	fingerprint pairing.Fingerprint
}

func (p fingerprintPairing) Fingerprint() pairing.Fingerprint { return p.fingerprint }

func mustFP(t *testing.T, s string) pairing.Fingerprint {
	t.Helper()
	raw, err := hex.DecodeString(s)
	if err != nil {
		t.Fatalf("decode fingerprint %q: %v", s, err)
	}
	var fp pairing.Fingerprint
	copy(fp[:], raw)
	return fp
}

func newMatchBroker(t *testing.T, selfFP pairing.Fingerprint, selfAlias string, peers ...pairing.Peer) *Broker {
	t.Helper()
	cfg := newFakeConfig(t.TempDir())
	cfg.setValue("broker.alias", config.Value{Kind: config.KindString, String: selfAlias})
	return &Broker{deps: Deps{
		Config:  cfg,
		Pairing: &fingerprintPairing{fakePairing: &fakePairing{peers: peers}, fingerprint: selfFP},
	}}
}

func peerRef(alias string, fp pairing.Fingerprint) pairing.Peer {
	return pairing.Peer{Alias: alias, Fingerprint: fp}
}

func checkMatches(t *testing.T, got, want []brokerMatch) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("matchBrokers = %+v, want %+v", got, want)
	}
}

// TestMatchBrokers covers alias equality, fingerprint-prefix matching and the
// case where one value is both an alias and another Broker's prefix.
func TestMatchBrokers(t *testing.T) {
	self := mustFP(t, strings.Repeat("a", 64))
	sharedA := mustFP(t, "6e604bee"+strings.Repeat("11", 28))
	sharedB := mustFP(t, "6e604bee"+strings.Repeat("22", 28))
	other := mustFP(t, strings.Repeat("ff", 32))

	t.Run("alias shared by two peers", func(t *testing.T) {
		b := newMatchBroker(t, self, "hostA", peerRef("hostB", sharedA), peerRef("hostB", sharedB))
		checkMatches(t, b.matchBrokers(BrokerRef{Text: "hostB"}), []brokerMatch{
			{Fingerprint: sharedA, Alias: "hostB", ByAlias: true},
			{Fingerprint: sharedB, Alias: "hostB", ByAlias: true},
		})
	})

	t.Run("alias equal to this Broker's own", func(t *testing.T) {
		b := newMatchBroker(t, sharedA, "hostB", peerRef("hostB", sharedB))
		checkMatches(t, b.matchBrokers(BrokerRef{Text: "hostB"}), []brokerMatch{
			{Fingerprint: sharedA, Self: true, Alias: "hostB", ByAlias: true},
			{Fingerprint: sharedB, Alias: "hostB", ByAlias: true},
		})
	})

	t.Run("prefix ambiguity over an injected peer table", func(t *testing.T) {
		b := newMatchBroker(t, self, "hostA", peerRef("hostB", sharedA), peerRef("hostC", sharedB))
		want := []brokerMatch{
			{Fingerprint: sharedA, Alias: "hostB", ByPrefix: true},
			{Fingerprint: sharedB, Alias: "hostC", ByPrefix: true},
		}
		checkMatches(t, b.matchBrokers(BrokerRef{Text: "6e604bee"}), want)
		checkMatches(t, b.matchBrokers(BrokerRef{Text: "6e604bee", Fingerprint: true}), want)
	})

	t.Run("an alias that is another Broker's prefix", func(t *testing.T) {
		// The peer whose alias is "6e604bee" has a fingerprint starting with ff;
		// sharedB's fingerprint starts with 6e604bee.
		b := newMatchBroker(t, self, "hostA",
			peerRef("6e604bee", mustFP(t, strings.Repeat("ff", 32))),
			peerRef("hostC", sharedB))
		want := []brokerMatch{
			{Fingerprint: sharedB, Alias: "hostC", ByPrefix: true},
			{Fingerprint: mustFP(t, strings.Repeat("ff", 32)), Alias: "6e604bee", ByAlias: true},
		}
		checkMatches(t, b.matchBrokers(BrokerRef{Text: "6e604bee"}), want)
		// A sender's "#" part matches by prefix only, so the alias is ignored.
		checkMatches(t, b.matchBrokers(BrokerRef{Text: "6e604bee", Fingerprint: true}), []brokerMatch{
			{Fingerprint: sharedB, Alias: "hostC", ByPrefix: true},
		})
	})

	t.Run("uppercase hex from an agent address is an alias only", func(t *testing.T) {
		upper := mustFP(t, "abcdef12"+strings.Repeat("11", 28))
		lower := mustFP(t, "6e604bee"+strings.Repeat("22", 28))
		b := newMatchBroker(t, self, "hostA", peerRef("hostB", upper), peerRef("hostC", lower))

		addr, err := ParseAddress("nv@ABCDEF1211")
		if err != nil {
			t.Fatalf("ParseAddress(nv@ABCDEF1211): %v", err)
		}
		if got := b.matchBrokers(addr.Broker); len(got) != 0 {
			t.Errorf("matchBrokers(%+v) = %+v, want none so an agent address reads uppercase hex as an alias", addr.Broker, got)
		}

		ref, ok := ParseBrokerRef("6E604BEE")
		if !ok {
			t.Fatal("ParseBrokerRef(6E604BEE) failed")
		}
		checkMatches(t, b.matchBrokers(ref), []brokerMatch{
			{Fingerprint: lower, Alias: "hostC", ByPrefix: true},
		})
	})

	t.Run("this Broker matched by its own prefix", func(t *testing.T) {
		b := newMatchBroker(t, sharedA, "hostA", peerRef("hostB", other))
		checkMatches(t, b.matchBrokers(BrokerRef{Text: "6e604bee"}), []brokerMatch{
			{Fingerprint: sharedA, Self: true, Alias: "hostA", ByPrefix: true},
		})
	})

	t.Run("this Broker with an empty alias matched under its prefix", func(t *testing.T) {
		b := newMatchBroker(t, sharedA, "", peerRef("hostB", other))
		checkMatches(t, b.matchBrokers(BrokerRef{Text: "6e604bee1111"}), []brokerMatch{
			{Fingerprint: sharedA, Self: true, Alias: "6e604bee1111", ByAlias: true, ByPrefix: true},
		})
	})

	t.Run("peer with an empty alias matched under its prefix", func(t *testing.T) {
		b := newMatchBroker(t, self, "hostA", peerRef("", sharedA))
		checkMatches(t, b.matchBrokers(BrokerRef{Text: "6e604bee1111"}), []brokerMatch{
			{Fingerprint: sharedA, Alias: "6e604bee1111", ByAlias: true, ByPrefix: true},
		})
	})

	t.Run("no match", func(t *testing.T) {
		b := newMatchBroker(t, self, "hostA", peerRef("hostB", sharedA))
		if got := b.matchBrokers(BrokerRef{Text: "hostC"}); len(got) != 0 {
			t.Errorf("matchBrokers(hostC) = %+v, want none", got)
		}
	})

	t.Run("fingerprint ref ignores an alias", func(t *testing.T) {
		b := newMatchBroker(t, self, "hostB")
		if got := b.matchBrokers(BrokerRef{Text: "hostB", Fingerprint: true}); len(got) != 0 {
			t.Errorf("matchBrokers(hostB, fingerprint) = %+v, want none", got)
		}
	})
}

func mustBrokerRef(t *testing.T, s string) BrokerRef {
	t.Helper()
	ref, ok := ParseBrokerRef(s)
	if !ok {
		t.Fatalf("ParseBrokerRef(%q) failed", s)
	}
	return ref
}

// TestBrokerRefMatches checks per-Broker matching by alias, fingerprint prefix
// and both.
func TestBrokerRefMatches(t *testing.T) {
	fpA := mustFP(t, "abcdef12"+strings.Repeat("11", 28))
	fpOther := mustFP(t, strings.Repeat("22", 32))
	fullA := fpA.String()
	fullUpper := strings.ToUpper(fullA)
	fpWithSuffix := mustFP(t, "00112233abcdef12"+strings.Repeat("44", 24))

	cases := []struct {
		name     string
		ref      BrokerRef
		alias    string
		fp       [32]byte
		byAlias  bool
		byPrefix bool
	}{
		{
			name:    "alias equality",
			ref:     mustBrokerRef(t, "hostB"),
			alias:   "hostB",
			fp:      fpA,
			byAlias: true,
		},
		{
			name:  "alias is case-sensitive",
			ref:   mustBrokerRef(t, "hostB"),
			alias: "hostb",
			fp:    fpA,
		},
		{
			name:  "uppercase alias reference does not match lowercase alias",
			ref:   mustBrokerRef(t, "HOSTB"),
			alias: "hostb",
			fp:    fpA,
		},
		{
			name:  "different alias",
			ref:   mustBrokerRef(t, "hostB"),
			alias: "hostC",
			fp:    fpA,
		},
		{
			name:     "8-digit lowercase prefix",
			ref:      mustBrokerRef(t, "abcdef12"),
			alias:    "hostC",
			fp:       fpA,
			byPrefix: true,
		},
		{
			name:     "8-digit uppercase prefix",
			ref:      mustBrokerRef(t, "ABCDEF12"),
			alias:    "hostC",
			fp:       fpA,
			byPrefix: true,
		},
		{
			name:     "64-digit lowercase prefix",
			ref:      mustBrokerRef(t, fullA),
			alias:    "hostC",
			fp:       fpA,
			byPrefix: true,
		},
		{
			name:     "64-digit uppercase prefix",
			ref:      mustBrokerRef(t, fullUpper),
			alias:    "hostC",
			fp:       fpA,
			byPrefix: true,
		},
		{
			name:  "different prefix",
			ref:   mustBrokerRef(t, "abcdef13"),
			alias: "hostC",
			fp:    fpA,
		},
		{
			name:  "suffix is not a prefix",
			ref:   mustBrokerRef(t, "abcdef12"),
			alias: "hostC",
			fp:    fpWithSuffix,
		},
		{
			name:  "7 hex digits match no prefix",
			ref:   mustBrokerRef(t, "abcdef1"),
			alias: "hostC",
			fp:    fpA,
		},
		{
			name:    "both alias and prefix by alias",
			ref:     mustBrokerRef(t, "abcdef12"),
			alias:   "abcdef12",
			fp:      fpOther,
			byAlias: true,
		},
		{
			name:     "both alias and prefix by prefix",
			ref:      mustBrokerRef(t, "abcdef12"),
			alias:    "hostC",
			fp:       fpA,
			byPrefix: true,
		},
		{
			name:     "both alias and prefix by both",
			ref:      mustBrokerRef(t, "abcdef12"),
			alias:    "abcdef12",
			fp:       fpA,
			byAlias:  true,
			byPrefix: true,
		},
		{
			name:    "uppercase alias and prefix by alias",
			ref:     mustBrokerRef(t, "ABCDEF12"),
			alias:   "ABCDEF12",
			fp:      fpOther,
			byAlias: true,
		},
		{
			name:     "uppercase alias and prefix by prefix",
			ref:      mustBrokerRef(t, "ABCDEF12"),
			alias:    "hostC",
			fp:       fpA,
			byPrefix: true,
		},
		{
			name:     "fingerprint-only ref never matches by alias",
			ref:      mustBrokerRef(t, fullA),
			alias:    fullA,
			fp:       fpA,
			byPrefix: true,
		},
		{
			name:  "fingerprint-only ref with no prefix match",
			ref:   mustBrokerRef(t, fullA),
			alias: fullA,
			fp:    fpOther,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			byAlias, byPrefix := tc.ref.Matches(tc.alias, tc.fp)
			if byAlias != tc.byAlias || byPrefix != tc.byPrefix {
				t.Errorf("Matches(%q, %x) = (%v, %v), want (%v, %v)", tc.alias, tc.fp, byAlias, byPrefix, tc.byAlias, tc.byPrefix)
			}
		})
	}
}

// TestBrokerLabel checks the form every error that lists several Brokers uses.
func TestBrokerLabel(t *testing.T) {
	fp := mustFP(t, "6e604bee"+strings.Repeat("11", 28))
	got := brokerLabel(brokerMatch{Fingerprint: fp, Alias: "hostB"})
	want := "hostB (6e604bee" + strings.Repeat("11", 28) + ")"
	if got != want {
		t.Errorf("brokerLabel = %q, want %q", got, want)
	}
}
