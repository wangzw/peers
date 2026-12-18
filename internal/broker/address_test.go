package broker

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// TestAgentIDForMatchesClaudeCodeAlgorithm checks that the agent ID is the
// hashed socket path under the fixed prefix and is unchanged by path cleaning.
func TestAgentIDForMatchesClaudeCodeAlgorithm(t *testing.T) {
	const socketPath = "/tmp/cc/s.sock"
	sum := sha256.Sum256([]byte("session:" + socketPath))
	want := AgentID(hex.EncodeToString(sum[:]))

	id, path, err := AgentIDFor(socketPath)
	if err != nil {
		t.Fatalf("AgentIDFor(%q): %v", socketPath, err)
	}
	if id != want {
		t.Errorf("AgentIDFor(%q) = %q, want %q", socketPath, id, want)
	}
	if path != socketPath {
		t.Errorf("cleaned path = %q, want %q", path, socketPath)
	}
	if len(id) != 64 {
		t.Errorf("ID length = %d, want 64", len(id))
	}

	for _, variant := range []string{"/tmp/cc//s.sock", "/tmp/cc/./s.sock"} {
		got, _, err := AgentIDFor(variant)
		if err != nil {
			t.Fatalf("AgentIDFor(%q): %v", variant, err)
		}
		if got != want {
			t.Errorf("AgentIDFor(%q) = %q, want the same ID as %q", variant, got, socketPath)
		}
	}
}

// TestAgentIDForRejectsRelativeAndDotDot checks that an empty, relative or
// dot-dot socket path yields ErrBadSocketPath.
func TestAgentIDForRejectsRelativeAndDotDot(t *testing.T) {
	for _, socketPath := range []string{"s.sock", "./s.sock", "/tmp/../s.sock", ""} {
		id, path, err := AgentIDFor(socketPath)
		if !errors.Is(err, ErrBadSocketPath) {
			t.Errorf("AgentIDFor(%q) error = %v, want ErrBadSocketPath", socketPath, err)
		}
		if id != "" || path != "" {
			t.Errorf("AgentIDFor(%q) = (%q, %q), want empty values on error", socketPath, id, path)
		}
	}
}

// TestAgentIDForStable pins the identifier a stable identifier derives and
// checks that a statement without an inbox socket uses the same one.
func TestAgentIDForStable(t *testing.T) {
	const want = AgentID("4bd840b9e062d471968e4462c6d15067e107582b9e95669e37fe2e83299d35df")
	const stableID = "codex:11111111-2222-4333-8444-555555555555"
	if got := AgentIDForStable(1000, stableID); got != want {
		t.Fatalf("AgentIDForStable = %q, want the known digest %q", got, want)
	}
	id, socketPath, err := checkStatement(1000, "alpha", stableID, "")
	if err != nil {
		t.Fatalf("checkStatement: %v", err)
	}
	if socketPath != "" {
		t.Fatalf("socket path = %q, want empty", socketPath)
	}
	if id != want {
		t.Fatalf("statement id = %q, want the known digest %q", id, want)
	}
}

func makeTestID(prefix string) AgentID {
	if len(prefix) > 64 {
		panic("prefix longer than an agent ID")
	}
	return AgentID(prefix + strings.Repeat("0", 64-len(prefix)))
}

// TestComputeRefsShortestUniquePrefix checks that refs are the shortest unique
// prefix of 6 to 12 characters.
func TestComputeRefsShortestUniquePrefix(t *testing.T) {
	a0 := makeTestID("aaaaaa0")
	a1 := makeTestID("aaaaaa1")
	ab := makeTestID("aaaaab0")
	b := makeTestID("bbbbbbbbbbbb")

	if n := utf8.RuneCountInString(string(a0)); n != 64 {
		t.Fatalf("test ID length = %d, want 64", n)
	}

	refs := ComputeRefs([]AgentID{a0, ab, b})
	for id, want := range map[AgentID]string{
		a0: "aaaaaa",
		ab: "aaaaab",
		b:  "bbbbbb",
	} {
		if got := refs[id]; got != want {
			t.Errorf("ref(%q) = %q, want %q", id, got, want)
		}
	}

	refs = ComputeRefs([]AgentID{a0, a1, ab, b})
	if got, want := refs[a0], "aaaaaa0"; got != want {
		t.Errorf("ref(a0) after collision = %q, want %q", got, want)
	}
	if got, want := refs[a1], "aaaaaa1"; got != want {
		t.Errorf("ref(a1) after collision = %q, want %q", got, want)
	}
	if got, want := refs[ab], "aaaaab"; got != want {
		t.Errorf("ref(ab) after collision = %q, want %q", got, want)
	}
	if got, want := refs[b], "bbbbbb"; got != want {
		t.Errorf("ref(b) after collision = %q, want %q", got, want)
	}

	same12a := makeTestID("abcdef012345")
	same12b := AgentID("abcdef012345" + "f" + strings.Repeat("0", 51))
	refs = ComputeRefs([]AgentID{same12a, same12b})
	for _, id := range []AgentID{same12a, same12b} {
		if got, want := refs[id], "abcdef012345"; got != want {
			t.Errorf("ref(%q) with a 12-character collision = %q, want %q", id, got, want)
		}
	}

	refs = ComputeRefs([]AgentID{a0})
	if got, want := refs[a0], "aaaaaa"; got != want {
		t.Errorf("ref(single) = %q, want %q", got, want)
	}

	refs = ComputeRefs([]AgentID{a0, a0})
	if len(refs) != 1 {
		t.Errorf("duplicate ID produced %d refs, want 1", len(refs))
	}
	if got, want := refs[a0], "aaaaaa"; got != want {
		t.Errorf("ref(duplicate) = %q, want %q", got, want)
	}
}

// TestNameUsable checks that names are normalized before the usability test and
// that empty, @, * or unreadable names stay unusable.
func TestNameUsable(t *testing.T) {
	cases := []struct {
		raw    string
		want   string
		usable bool
	}{
		{" API Worker ", "api-worker", true},
		{"a@b", "a@b", false},
		{"*x", "*x", false},
		{"", "", false},
		{"\u200b", "", false},
		{"\"<>\"", "\"<>\"", false},
	}
	for _, c := range cases {
		got, usable := NameUsable(c.raw)
		if got != c.want || usable != c.usable {
			t.Errorf("NameUsable(%q) = (%q, %v), want (%q, %v)", c.raw, got, usable, c.want, c.usable)
		}
	}
}

// TestValidAlias checks that an alias is 1 to 24 bytes of letters, digits, dot,
// dash and underscore.
func TestValidAlias(t *testing.T) {
	valid := []string{
		"a",
		"hostB",
		"host.domain_1",
		"ABCDEFGHIJKLMNOPQRSTUVWX",
		"..__--",
	}
	for _, alias := range valid {
		if !ValidAlias(alias) {
			t.Errorf("ValidAlias(%q) = false, want true", alias)
		}
	}

	invalid := []string{
		"",
		"ABCDEFGHIJKLMNOPQRSTUVWXY",
		"a b",
		"a@b",
		"a/b",
		"ä",
	}
	for _, alias := range invalid {
		if ValidAlias(alias) {
			t.Errorf("ValidAlias(%q) = true, want false", alias)
		}
	}
}

// TestFormatDisplayUniqueName checks that an address is name@alias and carries a
// bracketed ref only when asked.
func TestFormatDisplayUniqueName(t *testing.T) {
	if got, want := FormatDisplay("api-worker", "1a2b3c", "hostB", false), "api-worker@hostB"; got != want {
		t.Errorf("FormatDisplay without ref = %q, want %q", got, want)
	}
	if got, want := FormatDisplay("api-worker", "1a2b3c", "hostB", true), "api-worker [1a2b3c]@hostB"; got != want {
		t.Errorf("FormatDisplay with ref = %q, want %q", got, want)
	}
}

// TestFormatDisplayPanicsOnInvalidArguments checks that an invalid ref or alias
// panics.
func TestFormatDisplayPanicsOnInvalidArguments(t *testing.T) {
	cases := []struct {
		what  string
		ref   string
		alias string
	}{
		{"short ref", "abcde", "hostB"},
		{"uppercase ref", "ABCDEF", "hostB"},
		{"non-hex ref", "abcdefg", "hostB"},
		{"invalid alias", "abcdef", "bad alias"},
	}
	for _, c := range cases {
		t.Run(c.what, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Errorf("FormatDisplay(ref %q, alias %q) did not panic", c.ref, c.alias)
				}
			}()
			FormatDisplay("api-worker", c.ref, c.alias, false)
		})
	}
}

// TestFormatDisplayCleanedNameGetsRef checks that a name changed by
// CleanSignature gets a ref.
func TestFormatDisplayCleanedNameGetsRef(t *testing.T) {
	got := FormatDisplay("a<b", "1a2b3c", "hostB", false)
	if want := "ab [1a2b3c]@hostB"; got != want {
		t.Errorf("FormatDisplay for a cleaned name = %q, want %q", got, want)
	}
}

// TestFormatDisplayNameEndingWithRefRoundTrips checks that a name whose cleaned
// form itself ends with " [<hex>]" still carries a ref, so parsing the address
// returns the same name.
func TestFormatDisplayNameEndingWithRefRoundTrips(t *testing.T) {
	got := FormatDisplay("x [abcdef]", "1a2b3c", "hostB", false)
	if want := "x [abcdef] [1a2b3c]@hostB"; got != want {
		t.Fatalf("FormatDisplay = %q, want %q", got, want)
	}
	name, ref, alias, ok := splitAddress(got)
	if !ok || name != "x [abcdef]" || ref != "1a2b3c" || alias != "hostB" {
		t.Fatalf("ParseAddress(%q) = (%q, %q, %q, %v), want x [abcdef], 1a2b3c, hostB, true", got, name, ref, alias, ok)
	}
}

// TestFormatDisplayTruncatesLongName checks that a long name is shortened until
// the address fits both limits, with the ref and alias kept whole.
func TestFormatDisplayTruncatesLongName(t *testing.T) {
	const ref = "abcdef012345"
	alias := strings.Repeat("a", 24)
	check := func(t *testing.T, addr, rawName string) {
		t.Helper()
		if n := utf8.RuneCountInString(addr); n != MaxAddressRunes {
			t.Errorf("address %q has %d runes, want %d", addr, n, MaxAddressRunes)
		}
		if n := len(addr); n > MaxAddressBytes {
			t.Errorf("address %q has %d bytes, want at most %d", addr, n, MaxAddressBytes)
		}
		if !strings.Contains(addr, " ["+ref+"]@") {
			t.Errorf("address %q is missing the full ref and alias", addr)
		}
		if !strings.HasSuffix(addr, "]@"+alias) {
			t.Errorf("address %q does not end with the full alias", addr)
		}
		if clean := envelope.CleanSignature(addr); clean != addr {
			t.Errorf("CleanSignature(%q) = %q, want unchanged", addr, clean)
		}
		name, gotRef, gotAlias, ok := splitAddress(addr)
		if !ok {
			t.Fatalf("ParseAddress(%q) failed", addr)
		}
		if gotRef != ref {
			t.Errorf("parsed ref = %q, want %q", gotRef, ref)
		}
		if gotAlias != alias {
			t.Errorf("parsed alias = %q, want %q", gotAlias, alias)
		}
		if !strings.HasPrefix(rawName, name) {
			t.Errorf("parsed name %q is not a prefix of %q", name, rawName)
		}
	}

	asciiName := strings.Repeat("x", 70)
	check(t, FormatDisplay(asciiName, ref, alias, false), asciiName)

	shortName := strings.Repeat("x", 50)
	check(t, FormatDisplay(shortName, ref, alias, false), shortName)

	fourByteName := strings.Repeat("\U0001F600", 70)
	check(t, FormatDisplay(fourByteName, ref, alias, false), fourByteName)
}

// TestFormatDisplayTruncatesForByteLimit checks that the byte limit alone
// shortens a name built of four-byte characters while the rune count still fits.
func TestFormatDisplayTruncatesForByteLimit(t *testing.T) {
	const (
		ref   = "abcdef"
		alias = "h"
		char  = "\U0001F600"
	)
	name := strings.Repeat(char, 50)
	untruncated := name + " [" + ref + "]@" + alias
	if n := utf8.RuneCountInString(untruncated); n > MaxAddressRunes {
		t.Fatalf("test setup: %d runes, want at most %d so only the byte limit binds", n, MaxAddressRunes)
	}
	if n := len(untruncated); n <= MaxAddressBytes {
		t.Fatalf("test setup: %d bytes, want more than %d", n, MaxAddressBytes)
	}

	addr := FormatDisplay(name, ref, alias, false)
	if n := len(addr); n > MaxAddressBytes {
		t.Errorf("address %q has %d bytes, want at most %d", addr, n, MaxAddressBytes)
	}
	if n := utf8.RuneCountInString(addr); n >= MaxAddressRunes {
		t.Errorf("address %q has %d runes, want fewer than %d so the byte limit caused the truncation", addr, n, MaxAddressRunes)
	}
	if !strings.HasSuffix(addr, " ["+ref+"]@"+alias) {
		t.Errorf("address %q is missing the full ref and alias", addr)
	}

	namePart, gotRef, gotAlias, ok := splitAddress(addr)
	if !ok {
		t.Fatalf("ParseAddress(%q) failed", addr)
	}
	if gotRef != ref || gotAlias != alias {
		t.Errorf("parsed ref, alias = %q, %q, want %q, %q", gotRef, gotAlias, ref, alias)
	}
	if !strings.HasPrefix(name, namePart) {
		t.Errorf("parsed name %q is not a prefix of %q", namePart, name)
	}
}

// TestParseAddress checks the grammar of the three address forms,
// including the "#" split rules and the fingerprint-prefix length bounds.
func TestParseAddress(t *testing.T) {
	const (
		hex7  = "6e604be"
		hex8  = "6e604bee"
		hex12 = "6e604bee53a1"
	)
	hex64 := strings.Repeat("6e", 32)
	hex65 := hex64 + "a"

	cases := []struct {
		what string
		in   string
		want Address
		ok   bool
	}{
		{"display form", "api-worker@hostB", Address{Name: "api-worker", Broker: BrokerRef{Text: "hostB"}}, true},
		{"display form with ref", "api-worker [1a2b3c]@hostB", Address{Name: "api-worker", Ref: "1a2b3c", Broker: BrokerRef{Text: "hostB"}}, true},
		{"unique form", "api-worker [1a2b3c]@" + hex12, Address{Name: "api-worker", Ref: "1a2b3c", Broker: BrokerRef{Text: hex12}}, true},
		{"sender form", "api-worker@hostB#" + hex12, Address{Name: "api-worker", Alias: "hostB", Broker: BrokerRef{Text: hex12, Fingerprint: true}}, true},
		{"sender form with ref", "api-worker [1a2b3c]@hostB#" + hex12, Address{Name: "api-worker", Ref: "1a2b3c", Alias: "hostB", Broker: BrokerRef{Text: hex12, Fingerprint: true}}, true},
		{"hash in name", "a#b@hostB", Address{Name: "a#b", Broker: BrokerRef{Text: "hostB"}}, true},
		{"hash before at", "a#b#c@hostB#" + hex12, Address{Name: "a#b#c", Alias: "hostB", Broker: BrokerRef{Text: hex12, Fingerprint: true}}, true},
		{"last at splits the name", "a@b@hostB", Address{Name: "a@b", Broker: BrokerRef{Text: "hostB"}}, true},
		{"last at in a sender field", "a@b@hostB#" + hex12, Address{Name: "a@b", Alias: "hostB", Broker: BrokerRef{Text: hex12, Fingerprint: true}}, true},
		{"7 hex digits after hash", "nv@hostB#" + hex7, Address{Name: "nv", Broker: BrokerRef{Text: "hostB#" + hex7}}, true},
		{"8 hex digits after hash", "nv@hostB#" + hex8, Address{Name: "nv", Alias: "hostB", Broker: BrokerRef{Text: hex8, Fingerprint: true}}, true},
		{"64 hex digits after hash", "nv@hostB#" + hex64, Address{Name: "nv", Alias: "hostB", Broker: BrokerRef{Text: hex64, Fingerprint: true}}, true},
		{"65 hex digits after hash", "nv@hostB#" + hex65, Address{Name: "nv", Broker: BrokerRef{Text: "hostB#" + hex65}}, true},
		{"7 hex digits broker part", "nv@" + hex7, Address{Name: "nv", Broker: BrokerRef{Text: hex7}}, true},
		{"8 hex digits broker part", "nv@" + hex8, Address{Name: "nv", Broker: BrokerRef{Text: hex8}}, true},
		{"64 hex digits broker part", "nv@" + hex64, Address{Name: "nv", Broker: BrokerRef{Text: hex64}}, true},
		{"65 hex digits broker part", "nv@" + hex65, Address{}, false},
		{"uppercase hex read as alias", "nv@ABCDEF12", Address{Name: "nv", Broker: BrokerRef{Text: "ABCDEF12"}}, true},
		{"hex alias", "nv@" + hex12, Address{Name: "nv", Broker: BrokerRef{Text: hex12}}, true},
		{"hex alias with sender suffix", "nv@" + hex8 + "#" + hex12, Address{Name: "nv", Alias: hex8, Broker: BrokerRef{Text: hex12, Fingerprint: true}}, true},
		{"no at sign", "api-worker", Address{}, false},
		{"empty name", "@hostB", Address{}, false},
		{"empty broker part", "api-worker@", Address{}, false},
		{"invalid alias", "api-worker@bad alias", Address{}, false},
		{"invalid hash suffix", "api-worker@hostB#xyz", Address{Name: "api-worker", Broker: BrokerRef{Text: "hostB#xyz"}}, true},
		{"overlong alias", "api-worker@" + strings.Repeat("z", 25), Address{}, false},
	}
	for _, c := range cases {
		t.Run(c.what, func(t *testing.T) {
			got, err := ParseAddress(c.in)
			if c.ok {
				if err != nil {
					t.Fatalf("ParseAddress(%q) error = %v", c.in, err)
				}
				if got != c.want {
					t.Errorf("ParseAddress(%q) = %+v, want %+v", c.in, got, c.want)
				}
				return
			}
			if err == nil {
				t.Fatalf("ParseAddress(%q) = %+v, want an error", c.in, got)
			}
			var addrErr *AddressError
			if !errors.As(err, &addrErr) {
				t.Fatalf("ParseAddress(%q) error = %T, want *AddressError", c.in, err)
			}
			if addrErr.Text != c.in {
				t.Errorf("AddressError.Text = %q, want %q", addrErr.Text, c.in)
			}
			if code := addrErr.Code(); code != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
				t.Errorf("AddressError.Code = %v, want INVALID_ARGUMENT", code)
			}
		})
	}
}

// TestAddressErrorMessage checks the text ParseAddress reports for a
// malformed address.
func TestAddressErrorMessage(t *testing.T) {
	_, err := ParseAddress("not-an-address")
	if err == nil {
		t.Fatal("ParseAddress accepted a string without an @")
	}
	want := `"not-an-address" is not an agent address: write name@alias, name [ref]@fingerprint, or copy a message's sender`
	if got := err.Error(); got != want {
		t.Errorf("error = %q, want %q", got, want)
	}
	var brokerErr *Error
	if !errors.As(err, &brokerErr) {
		t.Fatalf("errors.As(*Error) = false, want the INVALID_ARGUMENT error")
	}
	if brokerErr.Code != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT || brokerErr.Message != want {
		t.Errorf("unwrapped error = %+v, want INVALID_ARGUMENT with %q", brokerErr, want)
	}
}

// TestParseBrokerRef checks a standalone Broker reference: an alias, or 8 to 64
// hex digits in either case, with a valid alias also read as an alias.
func TestParseBrokerRef(t *testing.T) {
	hex64 := strings.Repeat("6e", 32)
	cases := []struct {
		in   string
		want BrokerRef
		ok   bool
	}{
		{"hostB", BrokerRef{Text: "hostB"}, true},
		{"6e604bee", BrokerRef{Text: "6e604bee", CaseInsensitive: true}, true},
		{"6E604BEE", BrokerRef{Text: "6E604BEE", CaseInsensitive: true}, true},
		{hex64, BrokerRef{Text: hex64, Fingerprint: true, CaseInsensitive: true}, true},
		{strings.ToUpper(hex64), BrokerRef{Text: strings.ToUpper(hex64), Fingerprint: true, CaseInsensitive: true}, true},
		{"6e604be", BrokerRef{Text: "6e604be"}, true},
		{hex64 + "a", BrokerRef{}, false},
		{"bad alias", BrokerRef{}, false},
		{"", BrokerRef{}, false},
	}
	for _, c := range cases {
		got, ok := ParseBrokerRef(c.in)
		if ok != c.ok || got != c.want {
			t.Errorf("ParseBrokerRef(%q) = (%+v, %v), want (%+v, %v)", c.in, got, ok, c.want, c.ok)
		}
	}
}

// TestAgentAddressRoundTrip checks that parsing each formatter's output recovers
// the parts that went in.
func TestAgentAddressRoundTrip(t *testing.T) {
	fp := [32]byte{0x6e, 0x60, 0x4b, 0xee, 0x53, 0xa1}
	const prefix = "6e604bee53a1"

	cases := []struct {
		what string
		addr string
		want Address
	}{
		{
			"FormatDisplay",
			FormatDisplay("api-worker", "1a2b3c", "hostB", true),
			Address{Name: "api-worker", Ref: "1a2b3c", Broker: BrokerRef{Text: "hostB"}},
		},
		{
			"FormatUnique",
			FormatUnique("api-worker", "1a2b3c", fp),
			Address{Name: "api-worker", Ref: "1a2b3c", Broker: BrokerRef{Text: prefix}},
		},
		{
			"FormatDisplay with a name ending like a disambiguator",
			FormatDisplay("x [abcdef]", "1a2b3c", "hostB", true),
			Address{Name: "x [abcdef]", Ref: "1a2b3c", Broker: BrokerRef{Text: "hostB"}},
		},
		{
			"FormatUnique with a name ending like a disambiguator",
			FormatUnique("x [abcdef]", "1a2b3c", fp),
			Address{Name: "x [abcdef]", Ref: "1a2b3c", Broker: BrokerRef{Text: prefix}},
		},
	}
	senderCases := []struct {
		what, name string
		needRef    bool
		want       Address
	}{
		{"FormatSender", "api-worker", true, Address{Name: "api-worker", Ref: "1a2b3c", Alias: "hostB", Broker: BrokerRef{Text: prefix, Fingerprint: true}}},
		{"FormatSender with a name ending like a disambiguator", "x [abcdef]", false, Address{Name: "x [abcdef]", Ref: "1a2b3c", Alias: "hostB", Broker: BrokerRef{Text: prefix, Fingerprint: true}}},
	}
	for _, c := range senderCases {
		sender, ok := FormatSender(c.name, "1a2b3c", "hostB", c.needRef, fp)
		if !ok {
			t.Fatalf("%s: FormatSender returned ok=false", c.what)
		}
		cases = append(cases, struct {
			what string
			addr string
			want Address
		}{c.what, sender, c.want})
	}

	for _, c := range cases {
		t.Run(c.what, func(t *testing.T) {
			got, err := ParseAddress(c.addr)
			if err != nil {
				t.Fatalf("ParseAddress(%q) error = %v", c.addr, err)
			}
			if got != c.want {
				t.Errorf("ParseAddress(%q) = %+v, want %+v", c.addr, got, c.want)
			}
		})
	}
}

// TestFormatUnique checks that the unique address carries the whole name, the
// disambiguator and the fingerprint prefix without shortening.
func TestFormatUnique(t *testing.T) {
	fp := [32]byte{0x6e, 0x60, 0x4b, 0xee, 0xf0, 0x0d}
	if got, want := FingerprintPrefix(fp), "6e604beef00d"; got != want {
		t.Fatalf("FingerprintPrefix = %q, want %q", got, want)
	}
	if got, want := FormatUnique("api-worker", "1a2b3c", fp), "api-worker [1a2b3c]@6e604beef00d"; got != want {
		t.Errorf("FormatUnique = %q, want %q", got, want)
	}

	long := strings.Repeat("x", 70)
	if got := FormatUnique(long, "abcdef", fp); !strings.Contains(got, long+" [abcdef]@") {
		t.Errorf("FormatUnique shortened a 70-character name: %q", got)
	}
}

// TestFormatUniquePanicsOnInvalidRef checks that a ref that is not 6 to 12
// lowercase hex characters panics.
func TestFormatUniquePanicsOnInvalidRef(t *testing.T) {
	for _, ref := range []string{"", "abcde", "ABCDEF"} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("FormatUnique(ref %q) did not panic", ref)
				}
			}()
			FormatUnique("api-worker", ref, [32]byte{})
		}()
	}
}

// TestFingerprintPrefix checks that the rendered prefix is the first 12 lowercase
// hex digits of the fingerprint.
func TestFingerprintPrefix(t *testing.T) {
	var fp [32]byte
	for i := range fp {
		fp[i] = byte(i)
	}
	if got, want := FingerprintPrefix(fp), "000102030405"; got != want {
		t.Errorf("FingerprintPrefix = %q, want %q", got, want)
	}
	if FingerprintPrefixLen != len(FingerprintPrefix(fp)) {
		t.Errorf("FingerprintPrefixLen = %d, want the rendered length %d", FingerprintPrefixLen, len(FingerprintPrefix(fp)))
	}
}

// TestFormatSenderLimits checks that the sender field stays within 64 code
// points and 200 bytes for the shortest and longest alias, keeping the alias and
// the fingerprint prefix whole.
func TestFormatSenderLimits(t *testing.T) {
	const ref = "abcdef012345"
	const prefix = "000102030405"
	fp := [32]byte{0x00, 0x01, 0x02, 0x03, 0x04, 0x05}

	cases := []struct {
		what     string
		name     string
		alias    string
		wantRuns int // the name's rune count in the result; -1 to skip
	}{
		{"64 code points, alias length 1", strings.Repeat("x", 100), "a", 64 - (2 + 12 + 1 + 1 + 1 + 1 + 12)},
		{"64 code points, alias length 24", strings.Repeat("x", 100), strings.Repeat("a", 24), 64 - (2 + 12 + 1 + 1 + 24 + 1 + 12)},
		{"byte limit, alias length 1", strings.Repeat("\U0001F600", 100), "a", -1},
		{"byte limit, alias length 24", strings.Repeat("\U0001F600", 100), strings.Repeat("a", 24), -1},
		{"byte limit before the rune limit", strings.Repeat("\U0001F600", 49), "a", -1},
	}
	for _, c := range cases {
		t.Run(c.what, func(t *testing.T) {
			out, ok := FormatSender(c.name, ref, c.alias, false, fp)
			if !ok {
				t.Fatalf("FormatSender(%q, alias %q) returned ok=false", c.name, c.alias)
			}
			if runs := utf8.RuneCountInString(out); runs > MaxAddressRunes {
				t.Errorf("sender field %q has %d runes, want at most %d", out, runs, MaxAddressRunes)
			}
			if n := len(out); n > MaxAddressBytes {
				t.Errorf("sender field %q has %d bytes, want at most %d", out, n, MaxAddressBytes)
			}
			if !strings.HasSuffix(out, "]@"+c.alias+"#"+prefix) {
				t.Errorf("sender field %q does not end with the full ref, alias %q and prefix %q", out, c.alias, prefix)
			}
			parsed, err := ParseAddress(out)
			if err != nil {
				t.Fatalf("ParseAddress(%q) error = %v", out, err)
			}
			if parsed.Ref != ref || parsed.Alias != c.alias || !parsed.Broker.Fingerprint || parsed.Broker.Text != prefix {
				t.Errorf("parsed %+v, want ref %q, alias %q, fingerprint prefix %q", parsed, ref, c.alias, prefix)
			}
			if !strings.HasPrefix(c.name, parsed.Name) {
				t.Errorf("parsed name %q is not a prefix of %q", parsed.Name, c.name)
			}
			if c.wantRuns >= 0 {
				if got := utf8.RuneCountInString(parsed.Name); got != c.wantRuns {
					t.Errorf("parsed name has %d runes, want %d so the field is exactly %d code points", got, c.wantRuns, MaxAddressRunes)
				}
				if got := utf8.RuneCountInString(out); got != MaxAddressRunes {
					t.Errorf("sender field has %d runes, want %d", got, MaxAddressRunes)
				}
			}
		})
	}
}

// TestFormatSenderCleansNameAndForcesRef checks that a name CleanSignature
// changes gets the ref and the cleaned spelling.
func TestFormatSenderCleansNameAndForcesRef(t *testing.T) {
	fp := [32]byte{0x6e, 0x60, 0x4b, 0xee, 0x53, 0xa1}
	out, ok := FormatSender("a<b", "1a2b3c", "hostB", false, fp)
	if !ok {
		t.Fatal("FormatSender returned ok=false")
	}
	if want := "ab [1a2b3c]@hostB#6e604bee53a1"; out != want {
		t.Errorf("FormatSender = %q, want %q", out, want)
	}
}

// TestFormatSenderRejects checks that FormatSender returns ok=false where
// signatureFor does.
func TestFormatSenderRejects(t *testing.T) {
	fp := [32]byte{}
	cases := []struct {
		what             string
		name, ref, alias string
	}{
		{"empty clean name", "\u200b", "abcdef", "hostB"},
		{"invalid alias", "api-worker", "abcdef", "bad alias"},
		{"short ref", "api-worker", "abcde", "hostB"},
	}
	for _, c := range cases {
		t.Run(c.what, func(t *testing.T) {
			if out, ok := FormatSender(c.name, c.ref, c.alias, false, fp); ok {
				t.Errorf("FormatSender(%q, %q, %q) = %q, true; want false", c.name, c.ref, c.alias, out)
			}
		})
	}
}

// TestSenderFieldWithoutRefMatchesFormatSender checks that SenderFieldWithoutRef
// returns the plain field FormatSender renders with needRef false, including for
// names NormalizeName changes.
func TestSenderFieldWithoutRefMatchesFormatSender(t *testing.T) {
	fp := [32]byte{0xab, 0xcd, 0xef, 0x01, 0x23, 0x45}
	const ref = "1a2b3c"
	const prefix = "abcdef012345"
	cases := []struct {
		what           string
		name, alias    string
		wantNormalized string
	}{
		{"plain name", "api-worker", "hostB", "api-worker"},
		{"uppercase name", "APIWorker", "hostB", "apiworker"},
		{"inner whitespace", "API Worker", "hostB", "api-worker"},
		{"surrounding whitespace", "  API Worker  ", "hostB", "api-worker"},
		{"multiple spaces", "api   worker", "hostB", "api---worker"},
		{"control character dropped", "API\x00Worker", "hostB", "apiworker"},
		{"format character dropped", "API" + string(rune(0x200b)) + "Worker", "hostB", "apiworker"},
		{"49 code points", strings.Repeat("x", 49), "a", strings.Repeat("x", 49)},
		{"49 two-byte code points", strings.Repeat("é", 49), "a", strings.Repeat("é", 49)},
		{"32 four-byte code points", strings.Repeat("\U0001F600", 32), "a", strings.Repeat("\U0001F600", 32)},
		{"name cut to 128 bytes", strings.Repeat("\U0001F600", 33), "a", strings.Repeat("\U0001F600", 32)},
		{"alias at 24 bytes", "api-worker", strings.Repeat("b", 24), "api-worker"},
	}
	for _, c := range cases {
		t.Run(c.what, func(t *testing.T) {
			normalized := envelope.NormalizeName(c.name)
			if normalized != c.wantNormalized {
				t.Fatalf("NormalizeName(%q) = %q, want %q", c.name, normalized, c.wantNormalized)
			}
			out, err := SenderFieldWithoutRef(c.name, c.alias, fp)
			if err != nil {
				t.Fatalf("SenderFieldWithoutRef(%q, %q) error = %v", c.name, c.alias, err)
			}
			want := normalized + "@" + c.alias + "#" + prefix
			if out != want {
				t.Errorf("SenderFieldWithoutRef(%q, %q) = %q, want %q", c.name, c.alias, out, want)
			}
			got, ok := FormatSender(normalized, ref, c.alias, false, fp)
			if !ok {
				t.Fatalf("FormatSender(%q, alias %q) returned ok=false", normalized, c.alias)
			}
			if got != out {
				t.Errorf("FormatSender(%q, needRef false) = %q, want %q from SenderFieldWithoutRef", normalized, got, out)
			}
			parsed, perr := ParseAddress(out)
			if perr != nil {
				t.Fatalf("ParseAddress(%q) error = %v", out, perr)
			}
			if parsed.Name != normalized || parsed.Ref != "" || parsed.Alias != c.alias || !parsed.Broker.Fingerprint || parsed.Broker.Text != prefix {
				t.Errorf("ParseAddress(%q) = %+v, want name %q, no ref, alias %q, fingerprint prefix %q", out, parsed, normalized, c.alias, prefix)
			}
		})
	}
}

// TestSenderFieldWithoutRefRefuses checks each refusal reason and that the first
// broken rule in the documented order is returned.
func TestSenderFieldWithoutRefRefuses(t *testing.T) {
	fp := [32]byte{}
	cases := []struct {
		what        string
		name, alias string
		want        SenderFieldReason
	}{
		{"empty name", "", "hostB", SenderFieldReasonInvalidName},
		{"whitespace-only name", "   ", "hostB", SenderFieldReasonInvalidName},
		{"control-only name", "\x00", "hostB", SenderFieldReasonInvalidName},
		{"name with @", "api@worker", "hostB", SenderFieldReasonInvalidName},
		{"name with *", "api*worker", "hostB", SenderFieldReasonInvalidName},
		{"name with no readable character", "<>", "hostB", SenderFieldReasonInvalidName},
		{"control character in invalid name", "\x1b@x", "hostB", SenderFieldReasonInvalidName},
		{"invalid name before invalid alias", "api@worker", "bad alias", SenderFieldReasonInvalidName},
		{"empty alias", "api-worker", "", SenderFieldReasonInvalidAlias},
		{"alias with space", "api-worker", "bad alias", SenderFieldReasonInvalidAlias},
		{"alias over 24 bytes", "api-worker", strings.Repeat("a", 25), SenderFieldReasonInvalidAlias},
		{"alias with punctuation", "api-worker", "host!", SenderFieldReasonInvalidAlias},
		{"invalid alias before too-long name", strings.Repeat("x", 70), "bad alias", SenderFieldReasonInvalidAlias},
		{"65 code-point name", strings.Repeat("x", 65), "a", SenderFieldReasonTooLong},
		{"64 code-point name over the field limit", strings.Repeat("x", 64), "a", SenderFieldReasonTooLong},
		{"50 code-point name over the field limit", strings.Repeat("x", 50), "a", SenderFieldReasonTooLong},
		{"two-byte name over the field limit", strings.Repeat("é", 50), "a", SenderFieldReasonTooLong},
		{"four-byte name over the field limit with the longest alias", strings.Repeat("\U0001F600", 32), strings.Repeat("a", 24), SenderFieldReasonTooLong},
		{"quote at the 64 code-point name limit", strings.Repeat("a", 63) + `"`, "a", SenderFieldReasonChangedByCleaning},
		{"65 code-point name with a quote is too long before cleaning", strings.Repeat("a", 64) + `"`, "a", SenderFieldReasonTooLong},
		{"quote in name", `a"b`, "a", SenderFieldReasonChangedByCleaning},
		{"angle bracket in name", "a<b", "a", SenderFieldReasonChangedByCleaning},
		{"closing angle bracket in name", "a>b", "a", SenderFieldReasonChangedByCleaning},
		{"backslash in name", `a\b`, "a", SenderFieldReasonChangedByCleaning},
		{"cleaning after normalization", `A"B`, "a", SenderFieldReasonChangedByCleaning},
	}
	for _, c := range cases {
		t.Run(c.what, func(t *testing.T) {
			out, err := SenderFieldWithoutRef(c.name, c.alias, fp)
			if err == nil {
				t.Fatalf("SenderFieldWithoutRef(%q, %q) = %q, nil; want %s", c.name, c.alias, out, c.want)
			}
			if out != "" {
				t.Errorf("SenderFieldWithoutRef(%q, %q) returned %q with error, want empty", c.name, c.alias, out)
			}
			var sfErr *SenderFieldError
			if !errors.As(err, &sfErr) {
				t.Fatalf("SenderFieldWithoutRef(%q, %q) error = %T %v, want *SenderFieldError", c.name, c.alias, err, err)
			}
			if sfErr.Reason != c.want {
				t.Errorf("SenderFieldWithoutRef(%q, %q) Reason = %q, want %q", c.name, c.alias, sfErr.Reason, c.want)
			}
			if quoted := fmt.Sprintf("%q", c.name); !strings.Contains(err.Error(), quoted) {
				t.Errorf("error text %q does not quote the name %s", err.Error(), quoted)
			}
		})
	}
}

// TestSenderFieldPlainReasonBoundaries checks the 64 code-point and 200-byte
// limits with multi-byte names and the ends-like-a-disambiguator reason.
// SenderFieldWithoutRef cannot reach the ends-like reason because a normalized
// name holds no whitespace and endsWithRef needs a space; it also cannot reach
// the 200-byte limit because CheckName limits a normalized name to 128 bytes.
func TestSenderFieldPlainReasonBoundaries(t *testing.T) {
	const suffix = "#000000000000"
	const alias = "a"
	cases := []struct {
		what          string
		normalized    string
		alias, suffix string
		want          SenderFieldReason
	}{
		{"49 ASCII at 64 code points", strings.Repeat("x", 49), alias, suffix, ""},
		{"50 ASCII over 64 code points", strings.Repeat("x", 50), alias, suffix, SenderFieldReasonTooLong},
		{"49 two-byte characters at 64 code points", strings.Repeat("é", 49), alias, suffix, ""},
		{"50 two-byte characters over 64 code points", strings.Repeat("é", 50), alias, suffix, SenderFieldReasonTooLong},
		{"field of exactly 200 bytes", strings.Repeat("\U0001F600", 46) + "a", alias, suffix, ""},
		{"field of 201 bytes", strings.Repeat("\U0001F600", 46) + "aa", alias, suffix, SenderFieldReasonTooLong},
		{"47 four-byte characters over 200 bytes", strings.Repeat("\U0001F600", 47), alias, suffix, SenderFieldReasonTooLong},
		{"49 four-byte characters at 64 code points over 200 bytes", strings.Repeat("\U0001F600", 49), alias, suffix, SenderFieldReasonTooLong},
		{"65 code-point name", strings.Repeat("x", 65), alias, suffix, SenderFieldReasonTooLong},
		{"64 code-point name over the field limit", strings.Repeat("x", 64), alias, suffix, SenderFieldReasonTooLong},
		{"ends like a disambiguator", "x [abcdef]", alias, suffix, SenderFieldReasonEndsLikeDisambiguator},
		{"ends like a disambiguator before the field limit", strings.Repeat("x", 50) + " [abcdef]", alias, suffix, SenderFieldReasonEndsLikeDisambiguator},
		{"cleaning change before the ends-like reason", `a" [abcdef]`, alias, suffix, SenderFieldReasonChangedByCleaning},
		{"invalid alias before the ends-like reason", "x [abcdef]", "bad alias", suffix, SenderFieldReasonInvalidAlias},
		{"invalid alias before the field limit", strings.Repeat("x", 65), "bad alias", suffix, SenderFieldReasonInvalidAlias},
		{"cleaning change before the field limit", strings.Repeat("a", 49) + `"`, alias, suffix, SenderFieldReasonChangedByCleaning},
		{"quote at 64 code points", strings.Repeat("a", 63) + `"`, alias, suffix, SenderFieldReasonChangedByCleaning},
		{"65 code-point name before cleaning", strings.Repeat("a", 64) + `"`, alias, suffix, SenderFieldReasonTooLong},
	}
	for _, c := range cases {
		t.Run(c.what, func(t *testing.T) {
			if got := senderFieldPlainReason(c.normalized, c.alias, c.suffix); got != c.want {
				t.Errorf("senderFieldPlainReason(%q, alias %q) = %q, want %q", c.normalized, c.alias, got, c.want)
			}
		})
	}
}

// TestSenderFieldErrorText checks that every reason's error names the refusal and
// quotes the name without letting control characters reach the text.
func TestSenderFieldErrorText(t *testing.T) {
	name := "a\"b\x1b"
	alias := "bad alias"
	detail := `the name contains "@"`
	cases := []struct {
		reason SenderFieldReason
		want   string
	}{
		{SenderFieldReasonInvalidName, "not usable"},
		{SenderFieldReasonInvalidAlias, "not valid"},
		{SenderFieldReasonTooLong, "too long"},
		{SenderFieldReasonChangedByCleaning, "cleaning"},
		{SenderFieldReasonEndsLikeDisambiguator, "disambiguator"},
	}
	for _, c := range cases {
		err := &SenderFieldError{Reason: c.reason, name: name, alias: alias, detail: detail}
		msg := err.Error()
		if !strings.Contains(msg, c.want) {
			t.Errorf("SenderFieldError{%q}.Error() = %q, want it to name %q", c.reason, msg, c.want)
		}
		if quoted := fmt.Sprintf("%q", name); !strings.Contains(msg, quoted) {
			t.Errorf("SenderFieldError{%q}.Error() = %q, want it to quote the name %s", c.reason, msg, quoted)
		}
		if strings.Contains(msg, "\x1b") {
			t.Errorf("SenderFieldError{%q}.Error() = %q contains a raw control character", c.reason, msg)
		}
	}
}

// TestSenderFieldWithoutRefProperty checks generated names against FormatSender:
// success matches the plain field, while too-long and changed-by-cleaning refusals
// leave FormatSender to attach a ref or shorten the name.
func TestSenderFieldWithoutRefProperty(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	pool := []rune{
		'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j', 'k', 'l', 'm',
		'n', 'o', 'p', 'q', 'r', 's', 't', 'u', 'v', 'w', 'x', 'y', 'z',
		'A', 'B', ' ', '\t', '"', '<', '>', '\\', 'é', '中', '\U0001F600', 0x200b,
		'@', '*', '\x00', '\n',
	}
	aliasChars := []rune("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-")
	var fp [32]byte
	for i := range fp {
		fp[i] = byte(rng.Intn(256))
	}
	const ref = "1a2b3c"

	successes, tooLong, changed := 0, 0, 0
	for i := 0; i < 1000; i++ {
		var nb strings.Builder
		for n := rng.Intn(91); n > 0; n-- {
			nb.WriteRune(pool[rng.Intn(len(pool))])
		}
		name := nb.String()

		var ab strings.Builder
		for n := 1 + rng.Intn(24); n > 0; n-- {
			ab.WriteRune(aliasChars[rng.Intn(len(aliasChars))])
		}
		alias := ab.String()
		normalized := envelope.NormalizeName(name)

		out, err := SenderFieldWithoutRef(name, alias, fp)
		if err == nil {
			successes++
			got, ok := FormatSender(normalized, ref, alias, false, fp)
			if !ok {
				t.Fatalf("SenderFieldWithoutRef(%q, %q) = %q, nil; FormatSender returned ok=false", name, alias, out)
			}
			if got != out {
				t.Fatalf("SenderFieldWithoutRef(%q, %q) = %q; FormatSender = %q", name, alias, out, got)
			}
			if want := normalized + "@" + alias + "#" + FingerprintPrefix(fp); out != want {
				t.Fatalf("SenderFieldWithoutRef(%q, %q) = %q, want %q", name, alias, out, want)
			}
			parsed, perr := ParseAddress(out)
			if perr != nil {
				t.Fatalf("ParseAddress(%q) error = %v", out, perr)
			}
			if parsed.Ref != "" {
				t.Fatalf("SenderFieldWithoutRef(%q, %q) = %q, want no ref; parsed %+v", name, alias, out, parsed)
			}
			continue
		}

		var sfErr *SenderFieldError
		if !errors.As(err, &sfErr) {
			t.Fatalf("SenderFieldWithoutRef(%q, %q) error = %T %v, want *SenderFieldError", name, alias, err, err)
		}
		switch sfErr.Reason {
		case SenderFieldReasonTooLong:
			tooLong++
		case SenderFieldReasonChangedByCleaning:
			changed++
		case SenderFieldReasonInvalidName, SenderFieldReasonInvalidAlias:
			continue
		default:
			t.Fatalf("SenderFieldWithoutRef(%q, %q) reason = %q, want a known reason", name, alias, sfErr.Reason)
		}
		got, ok := FormatSender(normalized, ref, alias, false, fp)
		if !ok {
			t.Fatalf("SenderFieldWithoutRef(%q, %q) error = %v; FormatSender returned ok=false", name, alias, err)
		}
		parsed, perr := ParseAddress(got)
		if perr != nil {
			t.Fatalf("FormatSender(%q, alias %q) = %q, ParseAddress error = %v", normalized, alias, got, perr)
		}
		shortened := parsed.Name != normalized && strings.HasPrefix(normalized, parsed.Name)
		if parsed.Ref == "" && !shortened {
			t.Fatalf("SenderFieldWithoutRef(%q, %q) error = %v; FormatSender = %q has no ref and no shortened name", name, alias, err, got)
		}
	}
	if successes == 0 || tooLong == 0 || changed == 0 {
		t.Fatalf("generated names gave %d successes, %d too-long and %d changed-by-cleaning refusals; want each above zero", successes, tooLong, changed)
	}
}

// TestParseAddressRoundTrip checks that ParseAddress recovers the parts of a
// formatted address and rejects malformed input.
func TestParseAddressRoundTrip(t *testing.T) {
	const alias24 = "aaaaaaaaaaaaaaaaaaaaaaaa"

	cases := []struct {
		addr  string
		name  string
		ref   string
		alias string
		ok    bool
	}{
		{FormatDisplay("api-worker", "1a2b3c", "hostB", false), "api-worker", "", "hostB", true},
		{FormatDisplay("api-worker", "1a2b3c", "hostB", true), "api-worker", "1a2b3c", "hostB", true},
		{FormatDisplay("a<b", "1a2b3c", "hostB", false), "ab", "1a2b3c", "hostB", true},
		{FormatDisplay(strings.Repeat("x", 70), "abcdef012345", alias24, false), strings.Repeat("x", 24), "abcdef012345", alias24, true},
		{"a@b@hostB", "a@b", "", "hostB", true},
		{"api [xyz]@h", "api [xyz]", "", "h", true},
		{"a [ABCDEF]@h", "a [ABCDEF]", "", "h", true},
		{"a [abcdef0123456]@h", "a [abcdef0123456]", "", "h", true},
		{"api [12345]@h", "api [12345]", "", "h", true},
		{"a [b [abcdef]@h", "a [b", "abcdef", "h", true},
		{"x [abcdef] [012345]@h", "x [abcdef]", "012345", "h", true},
		{" [abcdef]@h", "", "", "", false},
		{"@h", "", "", "", false},
		{"a@", "", "", "", false},
		{"a@bad alias", "", "", "", false},
		{"a@" + strings.Repeat("a", 25), "a", "", strings.Repeat("a", 25), true},
		{"no-at-sign", "", "", "", false},
	}
	for _, c := range cases {
		name, ref, alias, ok := splitAddress(c.addr)
		if ok != c.ok || name != c.name || ref != c.ref || alias != c.alias {
			t.Errorf("ParseAddress(%q) = (%q, %q, %q, %v), want (%q, %q, %q, %v)",
				c.addr, name, ref, alias, ok, c.name, c.ref, c.alias, c.ok)
		}
	}
}

// splitAddress is the test-side form of the old four-value ParseAddress: it
// reports the parts and whether the text parsed. A display or unique address
// has no Alias field, so the Broker text stands in for it.
func splitAddress(s string) (name, ref, alias string, ok bool) {
	a, err := ParseAddress(s)
	if err != nil {
		return "", "", "", false
	}
	alias = a.Alias
	if alias == "" {
		alias = a.Broker.Text
	}
	return a.Name, a.Ref, alias, true
}
