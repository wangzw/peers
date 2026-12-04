package broker

import (
	"strings"
	"testing"
)

// TestTruncatedSenderFieldResolvesAtEveryAlias checks that a reply to a
// shortened sender field finds the sender under every alias length and name
// length, locally and on a peer. The sender field is 13 code points longer than
// the display address, so its budget must be tried as well.
func TestTruncatedSenderFieldResolvesAtEveryAlias(t *testing.T) {
	fp := [32]byte{0x6e}
	names := []func(int) string{
		func(n int) string { return strings.Repeat("n", n) },
		func(n int) string { return strings.Repeat("中", n) },
	}
	for _, makeName := range names {
		for n := 1; n <= 70; n++ {
			name := makeName(n)
			ref := "abcdef012345"
			if n < 12 {
				// A short name fits every rendering, so the shortest ref is used.
				ref = "abcdef"
			}
			for aliasLen := 1; aliasLen <= 24; aliasLen++ {
				alias := strings.Repeat("a", aliasLen)
				sig, ok := FormatSender(name, ref, alias, true, fp)
				if !ok {
					t.Fatalf("FormatSender(%q, %q, %q): no field", name, ref, alias)
				}
				addr, err := parseTargetAddress(sig)
				if err != nil {
					t.Fatalf("parseTargetAddress(%q): %v", sig, err)
				}
				local := candidate{Name: name, Ref: ref, ID: ref + strings.Repeat("0", 64-len(ref)), Visible: true}
				if idx, perr := pickTarget(addr, []candidate{local}, localRefMatch, "on Broker x"); perr != nil || idx != 0 {
					t.Fatalf("local reply to %q for name %q at alias %d: idx %d, error %v", sig, name, aliasLen, idx, perr)
				}
				remote := candidate{Name: name, Ref: ref, Visible: true}
				if idx, perr := pickTarget(addr, []candidate{remote}, remoteRefMatch, "on Broker x"); perr != nil || idx != 0 {
					t.Fatalf("remote reply to %q for name %q at alias %d: idx %d, error %v", sig, name, aliasLen, idx, perr)
				}
			}
		}
	}
}

// TestLongNameSenderFieldCarriesFullRef checks that a name that fits the display
// address but not the longer sender field carries the full ref, so a verbatim
// reply resolves.
func TestLongNameSenderFieldCarriesFullRef(t *testing.T) {
	name := strings.Repeat("n", 24)
	tb := newTestBroker(t)
	agent := registerAgentAs(t, tb, nil, name)
	// A duplicate name forces the display address and the sender field to carry
	// a ref; that is the case where the longer sender field can truncate.
	registerAgentAs(t, tb, nil, name)
	snap, ok := tb.b.lookupAgent(agent.id)
	if !ok {
		t.Fatal("the agent is not in the table")
	}
	if !snap.RefMandatory {
		t.Fatal("the duplicate name did not force a ref")
	}
	if senderFieldTruncates(snap.Name, snap.Ref, maxAddressAlias(), true) && len(snap.Ref) != 12 {
		t.Fatalf("the sender field is shortened but the ref %q is not 12 characters", snap.Ref)
	}
	sig, ok := FormatSender(snap.Name, snap.Ref, strings.Repeat("a", 24), true, [32]byte{})
	if !ok {
		t.Fatal("FormatSender reported no field")
	}
	addr, err := parseTargetAddress(sig)
	if err != nil {
		t.Fatalf("parseTargetAddress(%q): %v", sig, err)
	}
	cands := localCandidates([]agentView{{ID: string(snap.ID), Name: snap.Name, Ref: snap.Ref}},
		func(agentView) bool { return true },
		func(name, ref string, _ bool) string { return name })
	if idx, perr := pickTarget(addr, cands, localRefMatch, "on Broker x"); perr != nil || idx != 0 {
		t.Fatalf("reply to %q: idx %d, error %v", sig, idx, perr)
	}
}

// TestTruncatedNameMatchesTheAddressRef checks that a reply to a field rendered
// with the full ref still resolves after the name's current ref falls back to
// six characters.
func TestTruncatedNameMatchesTheAddressRef(t *testing.T) {
	name := strings.Repeat("n", 24)
	const oldRef = "abcdef012345"
	// The current ref is the six-digit prefix; the address carries the old full
	// ref, which is still a prefix of the agent ID.
	current := candidate{Name: name, Ref: "abcdef", ID: oldRef + strings.Repeat("0", 64-len(oldRef)), Visible: true}
	sig, ok := FormatSender(name, oldRef, strings.Repeat("a", 24), true, [32]byte{})
	if !ok {
		t.Fatal("FormatSender reported no field")
	}
	addr, err := parseTargetAddress(sig)
	if err != nil {
		t.Fatalf("parseTargetAddress(%q): %v", sig, err)
	}
	idx, perr := pickTarget(addr, []candidate{current}, localRefMatch, "on Broker x")
	if perr != nil || idx != 0 {
		t.Fatalf("reply to %q: idx %d, error %v", sig, idx, perr)
	}
}
