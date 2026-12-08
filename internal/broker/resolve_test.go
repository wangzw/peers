package broker

import (
	"context"
	"fmt"
	"github.com/wangzw/peers/internal/broker/localpb"
	"reflect"
	"strings"
	"testing"
	"time"
)

type resolveAgent struct {
	name, ref, prev string
	visible         bool
}

func resolveTestAddr(name, ref string, unique bool) string {
	return FormatDisplay(name, ref, "h", !unique)
}

func resolveLocalCands(agents []resolveAgent) []candidate {
	views := make([]agentView, len(agents))
	visible := make(map[string]bool, len(agents))
	for i, a := range agents {
		id := a.ref + strings.Repeat("0", 64-len(a.ref))
		views[i] = agentView{ID: id, Name: a.name, Ref: a.ref, PrevName: a.prev}
		visible[id] = a.visible
	}
	return localCandidates(views, func(v agentView) bool { return visible[v.ID] }, resolveTestAddr)
}

func resolveRemoteCands(agents []resolveAgent) []candidate {
	members := make([]remoteMember, len(agents))
	visible := make(map[string]bool, len(agents))
	for i, a := range agents {
		members[i] = remoteMember{Name: a.name, Ref: a.ref, PrevName: a.prev}
		visible[a.name+"\x00"+a.ref] = a.visible
	}
	return remoteCandidates(members, func(m remoteMember) bool {
		return visible[m.Name+"\x00"+m.Ref]
	}, resolveTestAddr)
}

func resolveBothKinds(t *testing.T, agents []resolveAgent, run func(t *testing.T, cands []candidate, refMatch func(candidate, string) bool, where string)) {
	t.Helper()
	t.Run("local", func(t *testing.T) {
		run(t, resolveLocalCands(agents), localRefMatch, "on this Broker")
	})
	t.Run("remote", func(t *testing.T) {
		run(t, resolveRemoteCands(agents), remoteRefMatch, "on hostB")
	})
}

func resolveWantCode(t *testing.T, err *Error, want localpb.ErrorCode) {
	t.Helper()
	if err.Code != want {
		t.Fatalf("Code = %v, want %v (message %q)", err.Code, want, err.Message)
	}
}

func resolveWantContains(t *testing.T, s, sub string) {
	t.Helper()
	if !strings.Contains(s, sub) {
		t.Fatalf("%q does not contain %q", s, sub)
	}
}

func resolveWantNotContains(t *testing.T, s, sub string) {
	t.Helper()
	if strings.Contains(s, sub) {
		t.Fatalf("%q unexpectedly contains %q", s, sub)
	}
}

// TestParseTargetPlain checks that parseTarget accepts a plain name@alias
// address.
func TestParseTargetPlain(t *testing.T) {
	got, ok := parseTarget("api-worker@hostB")
	if !ok {
		t.Fatal("parseTarget rejected a valid address")
	}
	want := parsedAddress{Name: "api-worker", Broker: BrokerRef{Text: "hostB"}}
	if got != want {
		t.Fatalf("parseTarget = %+v, want %+v", got, want)
	}
}

// TestParseTargetWithRef checks that a trailing ref is split off the name.
func TestParseTargetWithRef(t *testing.T) {
	got, ok := parseTarget("ab [1a2b3c]@hostA")
	if !ok {
		t.Fatal("parseTarget rejected a valid address")
	}
	want := parsedAddress{Name: "ab", Ref: "1a2b3c", Broker: BrokerRef{Text: "hostA"}}
	if got != want {
		t.Fatalf("parseTarget = %+v, want %+v", got, want)
	}
}

// TestParseTargetNormalizesName checks that surrounding whitespace is trimmed
// and the name is normalized like a session name.
func TestParseTargetNormalizesName(t *testing.T) {
	got, ok := parseTarget(" API Worker @h")
	if !ok {
		t.Fatal("parseTarget rejected a valid address")
	}
	if got.Name != "api-worker" {
		t.Fatalf("Name = %q, want %q", got.Name, "api-worker")
	}
}

// TestParseTargetRejects checks that malformed addresses are rejected before
// they can produce a misleading not_found.
func TestParseTargetRejects(t *testing.T) {
	cases := []string{
		"no-at",
		"a@",
		"@h",
		"a@bad alias",
		"a@bad alias#abcdef12",
	}
	for _, in := range cases {
		if _, ok := parseTarget(in); ok {
			t.Errorf("parseTarget(%q) = ok, want rejected", in)
		}
	}
}

// TestPickUniqueByName checks that the only visible Agent of that name is
// selected.
func TestPickUniqueByName(t *testing.T) {
	agents := []resolveAgent{{name: "api-worker", ref: "1a2b3c", visible: true}}
	resolveBothKinds(t, agents, func(t *testing.T, cands []candidate, refMatch func(candidate, string) bool, where string) {
		idx, err := pickTarget(parsedAddress{Name: "api-worker", Alias: "h"}, cands, refMatch, where)
		if err != nil {
			t.Fatalf("pickTarget: %v", err)
		}
		if idx != 0 {
			t.Fatalf("idx = %d, want 0", idx)
		}
	})
}

// TestPickAmbiguousListsVisibleOnly checks that ambiguity lists the visible
// Agents only and leaks no address of an invisible one.
func TestPickAmbiguousListsVisibleOnly(t *testing.T) {
	agents := []resolveAgent{
		{name: "api-worker", ref: "1a2b3c", visible: true},
		{name: "api-worker", ref: "d4e5f6", visible: true},
		{name: "api-worker", ref: "9a9a9a", visible: false},
	}
	resolveBothKinds(t, agents, func(t *testing.T, cands []candidate, refMatch func(candidate, string) bool, where string) {
		_, err := pickTarget(parsedAddress{Name: "api-worker", Alias: "h"}, cands, refMatch, where)
		if err == nil {
			t.Fatal("pickTarget selected a target, want ambiguous")
		}
		resolveWantCode(t, err, localpb.ErrorCode_ERROR_CODE_AMBIGUOUS)
		resolveWantContains(t, err.Message, FormatDisplay("api-worker", "1a2b3c", "h", true))
		resolveWantContains(t, err.Message, FormatDisplay("api-worker", "d4e5f6", "h", true))
		resolveWantNotContains(t, err.Message, FormatDisplay("api-worker", "9a9a9a", "h", true))
		resolveWantNotContains(t, err.Message, "9a9a9a")
	})
}

// TestPickByRefAmongDuplicates checks that a ref selects one of two Agents
// sharing a name.
func TestPickByRefAmongDuplicates(t *testing.T) {
	agents := []resolveAgent{
		{name: "api-worker", ref: "1a2b3c", visible: true},
		{name: "api-worker", ref: "d4e5f6", visible: true},
	}
	resolveBothKinds(t, agents, func(t *testing.T, cands []candidate, refMatch func(candidate, string) bool, where string) {
		idx, err := pickTarget(parsedAddress{Name: "api-worker", Ref: "1a2b3c", Alias: "h"}, cands, refMatch, where)
		if err != nil {
			t.Fatalf("pickTarget: %v", err)
		}
		if idx != 0 {
			t.Fatalf("idx = %d, want 0", idx)
		}
	})
}

// TestPickRefNameMismatchUsesPrevName checks that a ref plus a previous name
// reports the current address instead of delivering.
func TestPickRefNameMismatchUsesPrevName(t *testing.T) {
	agents := []resolveAgent{
		{name: "api-v2", ref: "1a2b3c", prev: "api-worker", visible: true},
	}
	resolveBothKinds(t, agents, func(t *testing.T, cands []candidate, refMatch func(candidate, string) bool, where string) {
		_, err := pickTarget(parsedAddress{Name: "api-worker", Ref: "1a2b3c", Alias: "h"}, cands, refMatch, where)
		if err == nil {
			t.Fatal("pickTarget selected a target, want not_found")
		}
		resolveWantCode(t, err, localpb.ErrorCode_ERROR_CODE_NOT_FOUND)
		resolveWantContains(t, err.Message, "is now "+cands[0].Address)
	})
}

// TestPickPrevNameWithoutRef checks the rename hint for an address without a
// ref.
func TestPickPrevNameWithoutRef(t *testing.T) {
	agents := []resolveAgent{
		{name: "api-v2", ref: "1a2b3c", prev: "api-worker", visible: true},
	}
	resolveBothKinds(t, agents, func(t *testing.T, cands []candidate, refMatch func(candidate, string) bool, where string) {
		_, err := pickTarget(parsedAddress{Name: "api-worker", Alias: "h"}, cands, refMatch, where)
		if err == nil {
			t.Fatal("pickTarget selected a target, want not_found")
		}
		resolveWantCode(t, err, localpb.ErrorCode_ERROR_CODE_NOT_FOUND)
		resolveWantContains(t, err.Message, "api-v2")
	})
}

// TestPickInvisibleIsNotVisible checks that an Agent the caller cannot see
// yields not_visible and no address.
func TestPickInvisibleIsNotVisible(t *testing.T) {
	agents := []resolveAgent{
		{name: "api-worker", ref: "1a2b3c", visible: false},
	}
	resolveBothKinds(t, agents, func(t *testing.T, cands []candidate, refMatch func(candidate, string) bool, where string) {
		_, err := pickTarget(parsedAddress{Name: "api-worker", Alias: "h"}, cands, refMatch, where)
		if err == nil {
			t.Fatal("pickTarget selected a target, want not_visible")
		}
		resolveWantCode(t, err, localpb.ErrorCode_ERROR_CODE_NOT_VISIBLE)
		resolveWantNotContains(t, err.Message, cands[0].Address)
		resolveWantNotContains(t, err.Message, cands[0].RefAddress)
	})
}

// TestPickTruncatedNamePrefix checks that an Agent's shortened address selects
// it in a reply when the address carries the full twelve-character ref.
func TestPickTruncatedNamePrefix(t *testing.T) {
	long := strings.Repeat("x", 70)
	agents := []resolveAgent{{name: long, ref: "1a2b3c4d5e6f", visible: true}}
	resolveBothKinds(t, agents, func(t *testing.T, cands []candidate, refMatch func(candidate, string) bool, where string) {
		name, ref, alias, ok := splitAddress(cands[0].Address)
		if !ok {
			t.Fatalf("candidate address %q does not parse", cands[0].Address)
		}
		if len(ref) != 12 {
			t.Fatalf("candidate address %q carries a %d-character ref, want 12", cands[0].Address, len(ref))
		}
		idx, err := pickTarget(parsedAddress{Name: name, Ref: ref, Alias: alias}, cands, refMatch, where)
		if err != nil {
			t.Fatalf("pickTarget: %v", err)
		}
		if idx != 0 {
			t.Fatalf("idx = %d, want 0", idx)
		}

		runes := []rune(name)
		fromLongerAlias := parsedAddress{Name: string(runes[:len(runes)-1]), Ref: ref, Alias: alias}
		idx, err = pickTarget(fromLongerAlias, cands, refMatch, where)
		if err != nil {
			t.Fatalf("pickTarget for a name shortened by another alias: %v", err)
		}
		if idx != 0 {
			t.Fatalf("idx = %d, want 0 for a name shortened by another alias", idx)
		}

		unreachable := parsedAddress{Name: long[:50], Ref: ref, Alias: alias}
		if _, err := pickTarget(unreachable, cands, refMatch, where); err == nil {
			t.Fatal("a prefix no legal alias length renders selected the Agent")
		}
		tooShort := parsedAddress{Name: long[:10], Ref: ref, Alias: alias}
		if _, err := pickTarget(tooShort, cands, refMatch, where); err == nil {
			t.Fatal("a prefix shorter than any rendering selected the Agent")
		}
	})
}

// TestPickCleanedNameWithRef checks that a cleaned name plus a ref selects the
// Agent whose raw name cleans to it, not the Agent actually named that.
func TestPickCleanedNameWithRef(t *testing.T) {
	agents := []resolveAgent{
		{name: "a<b", ref: "aaaaaa", visible: true},
		{name: "ab", ref: "bbbbbb", visible: true},
	}
	resolveBothKinds(t, agents, func(t *testing.T, cands []candidate, refMatch func(candidate, string) bool, where string) {
		addr := parsedAddress{Name: "ab", Ref: "aaaaaa", Alias: "h"}
		idx, err := pickTarget(addr, cands, refMatch, where)
		if err != nil {
			t.Fatalf("pickTarget: %v", err)
		}
		if idx != 0 {
			t.Fatalf("idx = %d, want 0", idx)
		}
	})
}

// TestPickRefEmptyCleanedName checks that a ref whose cleaned name is empty
// selects no agent.
func TestPickRefEmptyCleanedName(t *testing.T) {
	agents := []resolveAgent{{name: "api-worker", ref: "1a2b3c", visible: true}}
	resolveBothKinds(t, agents, func(t *testing.T, cands []candidate, refMatch func(candidate, string) bool, where string) {
		_, err := pickTarget(parsedAddress{Name: "<>", Ref: "1a2b3c", Alias: "h"}, cands, refMatch, where)
		if err == nil {
			t.Fatal("pickTarget selected a target for a name that cleans to nothing, want not_found")
		}
		resolveWantCode(t, err, localpb.ErrorCode_ERROR_CODE_NOT_FOUND)
	})
}

// TestRemoteRefMatchMutualPrefix checks that a roster ref and an address ref
// match when either is a prefix of the other, and not otherwise.
func TestRemoteRefMatchMutualPrefix(t *testing.T) {
	if !remoteRefMatch(candidate{Ref: "1a2b3c"}, "1a2b3c4d") {
		t.Fatal("a longer address ref did not match the roster ref")
	}
	if !remoteRefMatch(candidate{Ref: "1a2b3c4d5e6f"}, "1a2b3c") {
		t.Fatal("a shorter address ref did not match the roster ref")
	}
	if remoteRefMatch(candidate{Ref: "1a2b3c"}, "1a2b3d") {
		t.Fatal("a different ref matched")
	}

	cands := resolveRemoteCands([]resolveAgent{{name: "api-worker", ref: "1a2b3c", visible: true}})
	idx, err := pickTarget(parsedAddress{Name: "api-worker", Ref: "1a2b3c4d", Alias: "h"}, cands, remoteRefMatch, "on hostB")
	if err != nil {
		t.Fatalf("pickTarget: %v", err)
	}
	if idx != 0 {
		t.Fatalf("idx = %d, want 0", idx)
	}
}

// TestPickNotFound checks the ordinary miss, with the location and the
// shared-topic hint in the message.
func TestPickNotFound(t *testing.T) {
	agents := []resolveAgent{{name: "api-worker", ref: "1a2b3c", visible: true}}
	resolveBothKinds(t, agents, func(t *testing.T, cands []candidate, refMatch func(candidate, string) bool, where string) {
		_, err := pickTarget(parsedAddress{Name: "nobody", Alias: "h"}, cands, refMatch, where)
		if err == nil {
			t.Fatal("pickTarget selected a target, want not_found")
		}
		resolveWantCode(t, err, localpb.ErrorCode_ERROR_CODE_NOT_FOUND)
		want := `Not sent: no agent named "nobody" ` + where + `; agents are visible only to agents they share a topic with`
		if err.Message != want {
			t.Fatalf("Message = %q, want %q", err.Message, want)
		}
	})
}

// TestSelectAgentsSkipsVisibleOtherAccount checks that a visible same-name
// agent of another account is reported as an owner skip, not invisible. The
// shared-alias path relies on this to give the other-account text when this
// Broker and a peer share an alias and only the other account's agent matches.
func TestSelectAgentsSkipsVisibleOtherAccount(t *testing.T) {
	cands := []candidate{
		{Name: "worker", UID: 1002, NameOwned: true, NameOwnerUID: 1001, Visible: true},
	}
	sel := selectAgents(parsedAddress{Name: "worker"}, cands, localRefMatch)
	if len(sel.selected) != 0 {
		t.Fatalf("selected = %v, want none", sel.selected)
	}
	if sel.invisible {
		t.Fatal("invisible = true, want false: the agent is visible but of another account")
	}
	if !sel.ownerSkip {
		t.Fatal("ownerSkip = false, want true")
	}
	if !sel.refusal.OwnerKnown || sel.refusal.OwnerUID != 1001 {
		t.Fatalf("refusal = %+v, want owner 1001", sel.refusal)
	}
}

// TestRemoteCandidatesRefRequired checks that a ref-required remote member
// always gets a ref in its address while a plain member keeps the plain address
// when unique.
func TestRemoteCandidatesRefRequired(t *testing.T) {
	members := []remoteMember{
		{Name: "worker", Ref: "abcdef", RefRequired: true},
		{Name: "steve", Ref: "123456"},
	}
	cands := remoteCandidates(members, func(remoteMember) bool { return true }, resolveTestAddr)
	byName := make(map[string]candidate, len(cands))
	for _, c := range cands {
		byName[c.Name] = c
	}
	if got, want := byName["worker"].Address, resolveTestAddr("worker", "abcdef", false); got != want {
		t.Fatalf("RefRequired member Address = %q, want the ref-forced %q", got, want)
	}
	if got, want := byName["steve"].Address, resolveTestAddr("steve", "123456", true); got != want {
		t.Fatalf("ordinary member Address = %q, want the plain %q", got, want)
	}
}

func ownerResolveFixture(t *testing.T) *collisionFixture {
	t.Helper()
	f := newCollisionFixture(t)
	removeNameOwnerAgent(f.b, f.victimID)
	f.refreshAgents()
	return f
}

func (f *collisionFixture) refreshAgents() {
	f.agents.refresh(f.b, f.inboxes)
	if v, ok := f.agents.Lookup(string(f.callerID)); ok {
		f.caller = v
	}
}

func (f *collisionFixture) rejoinOwner(t *testing.T) {
	t.Helper()
	f.b.mu.Lock()
	insertCrossAccountAgent(f.b, f.victimID, "worker", 1001, 1)
	f.b.recomputeRefsLocked()
	f.b.mu.Unlock()
	f.refreshAgents()
}

// TestCrossAccountBareNameDoesNotReachOtherAccount checks that a bare name owned
// by a departed account does not deliver to another account holding it.
func TestCrossAccountBareNameDoesNotReachOtherAccount(t *testing.T) {
	f := ownerResolveFixture(t)

	err := f.send("worker@hostA", "stolen?")
	if err == nil {
		t.Fatal("a send to a name owned by a departed account succeeded, want not_found")
	}
	if got := errorCode(err); got != localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
		t.Fatalf("code = %v, want not_found (message %q)", got, err)
	}
	if got := len(f.inboxes[string(f.attackerID)].Calls()); got != 0 {
		t.Fatalf("the other account received %d messages through the owner's bare name, want 0", got)
	}
}

// TestCrossAccountOwnerReturnsBareNameDelivers checks that a returning owner
// takes the bare name back: only the owner account's agent is selected and two
// visible same-name agents of different accounts are not ambiguous.
func TestCrossAccountOwnerReturnsBareNameDelivers(t *testing.T) {
	f := ownerResolveFixture(t)
	f.rejoinOwner(t)

	if err := f.send("worker@hostA", "welcome back"); err != nil {
		t.Fatalf("send to the returned owner: %v", err)
	}
	if got := len(f.inboxes[string(f.victimID)].Calls()); got != 1 {
		t.Fatalf("the owner received %d messages, want 1", got)
	}
	if got := len(f.inboxes[string(f.attackerID)].Calls()); got != 0 {
		t.Fatalf("the other account received %d messages, want 0", got)
	}
}

// TestCrossAccountRenameHintStaysInOwnerAccount checks that the rename hint
// never points a caller at an agent of another account: a previous name owned
// by uid 1001 must not reveal the agent of uid 1002 that once used it.
func TestCrossAccountRenameHintStaysInOwnerAccount(t *testing.T) {
	f := ownerResolveFixture(t)

	f.b.mu.Lock()
	a := f.b.agents[f.attackerID]
	a.name = "newname"
	a.prevName = "worker"
	f.b.recomputeRefsLocked()
	f.b.mu.Unlock()
	f.refreshAgents()

	err := f.send("worker@hostA", "where did it go?")
	if err == nil {
		t.Fatal("a send to a previous name succeeded, want not_found")
	}
	if got := errorCode(err); got != localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
		t.Fatalf("code = %v, want not_found (message %q)", got, err)
	}
	if strings.Contains(err.Error(), "is now") {
		t.Fatalf("the refusal hints at another account's agent: %q", err)
	}
	if strings.Contains(err.Error(), string(f.attackerID[:12])) {
		t.Fatalf("the refusal leaks another account's agent: %q", err)
	}
}

// TestCrossAccountFullRefStillReachesHolder checks that the disambiguated
// address still reaches the account currently holding the name.
func TestCrossAccountFullRefStillReachesHolder(t *testing.T) {
	f := ownerResolveFixture(t)

	if err := f.send(fmt.Sprintf("worker [%s]@hostA", f.attackerRef), "hello"); err != nil {
		t.Fatalf("send to the holder's full ref: %v", err)
	}
	if got := len(f.inboxes[string(f.attackerID)].Calls()); got != 1 {
		t.Fatalf("the holder received %d messages through its full ref, want 1", got)
	}
}

func findEventRecord(t *testing.T, logs *syncBuffer, want string) map[string]any {
	t.Helper()
	records := decodeLogLines(t, logs.String())
	for _, rec := range records {
		if rec["event"] == want {
			return rec
		}
	}
	t.Fatalf("no log record with event %q in %s", want, logs.String())
	return nil
}

func logUIDList(t *testing.T, v any) []uint32 {
	t.Helper()
	raw, ok := v.([]any)
	if !ok {
		t.Fatalf("matched_uids = %#v, want a JSON array", v)
	}
	out := make([]uint32, 0, len(raw))
	for _, item := range raw {
		f, ok := item.(float64)
		if !ok {
			t.Fatalf("matched_uids item = %#v, want a number", item)
		}
		out = append(out, uint32(f))
	}
	return out
}

// TestCrossAccountBareNameRefusalLogged checks the delivery_refused_owner
// record: the name, the owner, the skipped account and the sender's ref, with
// no message text.
func TestCrossAccountBareNameRefusalLogged(t *testing.T) {
	f := ownerResolveFixture(t)

	err := f.send("worker@hostA", "stolen?")
	if err == nil {
		t.Fatal("a send to a name owned by a departed account succeeded, want not_found")
	}
	if !strings.Contains(err.Error(), `no agent named "worker" on Broker hostA: the name belongs to another account`) {
		t.Fatalf("message = %q, want the ownership refusal text", err)
	}

	rec := findEventRecord(t, f.logs, EvDeliveryRefusedOwner)
	if rec["level"] != "INFO" {
		t.Fatalf("level = %v, want INFO", rec["level"])
	}
	if rec["name"] != "worker" {
		t.Fatalf("name = %v, want worker", rec["name"])
	}
	if uid, _ := rec["owner_uid"].(float64); uint32(uid) != 1001 {
		t.Fatalf("owner_uid = %v, want 1001", rec["owner_uid"])
	}
	if got, want := logUIDList(t, rec["matched_uids"]), []uint32{1002}; !reflect.DeepEqual(got, want) {
		t.Fatalf("matched_uids = %v, want %v", got, want)
	}
	if rec["from"] != f.caller.Ref {
		t.Fatalf("from = %v, want the caller ref %q", rec["from"], f.caller.Ref)
	}
	if strings.Contains(f.logs.String(), "stolen?") {
		t.Fatal("the refusal log records the message text")
	}
}

// TestOwnerVisibleOtherInvisibleSelectsOwner checks that an invisible
// same-name Agent of another account does not block the owner's visible one.
func TestOwnerVisibleOtherInvisibleSelectsOwner(t *testing.T) {
	cands := []candidate{
		{Name: "worker", UID: 1001, NameOwned: true, NameOwnerUID: 1001, Visible: true},
		{Name: "worker", UID: 1002, NameOwned: true, NameOwnerUID: 1001, Visible: false},
	}
	idx, err := pickTarget(parsedAddress{Name: "worker"}, cands, localRefMatch, "on this Broker")
	if err != nil {
		t.Fatalf("pickTarget: %v", err)
	}
	if idx != 0 {
		t.Fatalf("idx = %d, want the owner's candidate 0", idx)
	}
}

// TestOwnerInvisibleOtherVisibleIsNotVisible checks that the owner account
// having the name but not showing it keeps the not_visible result, even when
// another account has a visible same-name Agent.
func TestOwnerInvisibleOtherVisibleIsNotVisible(t *testing.T) {
	cands := []candidate{
		{Name: "worker", UID: 1001, NameOwned: true, NameOwnerUID: 1001, Visible: false},
		{Name: "worker", UID: 1002, NameOwned: true, NameOwnerUID: 1001, Visible: true},
	}
	_, err := pickTarget(parsedAddress{Name: "worker"}, cands, localRefMatch, "on this Broker")
	if err == nil {
		t.Fatal("pickTarget selected a target, want not_visible")
	}
	if got := err.Code; got != localpb.ErrorCode_ERROR_CODE_NOT_VISIBLE {
		t.Fatalf("code = %v, want not_visible (message %q)", got, err.Message)
	}
}

// TestOwnerRefusalUIDsSortedDistinct checks the log detail: the skipped uids
// are ascending and appear once per account.
func TestOwnerRefusalUIDsSortedDistinct(t *testing.T) {
	cands := []candidate{
		{Name: "worker", UID: 1003, NameOwned: true, NameOwnerUID: 1001, Visible: true},
		{Name: "worker", UID: 1002, NameOwned: true, NameOwnerUID: 1001, Visible: true},
		{Name: "worker", UID: 1002, NameOwned: true, NameOwnerUID: 1001, Visible: true},
	}
	var refusal nameOwnerRefusal
	_, err := pickTargetRecording(parsedAddress{Name: "worker"}, cands, localRefMatch, "on this Broker", &refusal)
	if err == nil {
		t.Fatal("pickTargetRecording selected a target, want not_found")
	}
	if got := err.Code; got != localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
		t.Fatalf("code = %v, want not_found", got)
	}
	if !refusal.OwnerKnown || refusal.OwnerUID != 1001 {
		t.Fatalf("refusal = %+v, want owner 1001", refusal)
	}
	if refusal.Name != "worker" {
		t.Fatalf("refusal name = %q, want worker", refusal.Name)
	}
	if got, want := refusal.MatchedUIDs, []uint32{1002, 1003}; !reflect.DeepEqual(got, want) {
		t.Fatalf("matched uids = %v, want %v", got, want)
	}
}

// TestRemoteRefRequiredBareNameNotFound checks that a member whose publisher
// requires a ref is reachable only by its ref: the sender fails a by-name send
// before any request leaves this Broker.
func TestRemoteRefRequiredBareNameNotFound(t *testing.T) {
	members := []remoteMember{
		{Name: "worker", Ref: "abcdef123456", RefRequired: true},
		{Name: "solo", Ref: "123456"},
	}
	cands := remoteCandidates(members, func(remoteMember) bool { return true }, resolveTestAddr)

	_, err := pickTarget(parsedAddress{Name: "worker", Alias: "h"}, cands, remoteRefMatch, "on Broker hostB")
	if err == nil {
		t.Fatal("a bare-name send to a ref-required member succeeded, want not_found")
	}
	if got := err.Code; got != localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
		t.Fatalf("code = %v, want not_found (message %q)", got, err.Message)
	}
	if !strings.Contains(err.Message, "on Broker hostB: the name belongs to another account") {
		t.Fatalf("message = %q, want the ownership refusal text with the peer alias", err.Message)
	}
	if strings.Contains(err.Message, resolveTestAddr("worker", "abcdef123456", false)) {
		t.Fatalf("message = %q leaks the ref-required member's address", err.Message)
	}

	idx, err := pickTarget(parsedAddress{Name: "worker", Ref: "abcdef123456", Alias: "h"}, cands, remoteRefMatch, "on Broker hostB")
	if err != nil {
		t.Fatalf("send to the ref-required member's ref: %v", err)
	}
	if idx != 0 {
		t.Fatalf("idx = %d, want the ref-required member 0", idx)
	}

	idx, err = pickTarget(parsedAddress{Name: "solo", Alias: "h"}, cands, remoteRefMatch, "on Broker hostB")
	if err != nil {
		t.Fatalf("by-name send to an ordinary member: %v", err)
	}
	if idx != 1 {
		t.Fatalf("idx = %d, want the ordinary member 1", idx)
	}
}

// TestRemoteOwnerStaysRefFreeNextToRefRequiredCollider checks the remote
// address rule: a ref-required member of the same name must not add a ref to the
// owner's address, while it always carries one itself.
func TestRemoteOwnerStaysRefFreeNextToRefRequiredCollider(t *testing.T) {
	members := []remoteMember{
		{Name: "worker", Ref: "abcdef"},
		{Name: "worker", Ref: "abcdef123456", RefRequired: true},
	}
	cands := remoteCandidates(members, func(remoteMember) bool { return true }, resolveTestAddr)
	if len(cands) != 2 {
		t.Fatalf("candidates = %d, want 2", len(cands))
	}
	if got := cands[0].Address; got != "worker@h" {
		t.Fatalf("the owner's remote address = %q, want worker@h: a ref-required collider must not add a ref", got)
	}
	if got := cands[1].Address; got != "worker [abcdef123456]@h" {
		t.Fatalf("the ref-required member's address = %q, want it to carry its ref", got)
	}
}

// TestRemoteSenderRosterCountsOnlyPlainMembers checks the receiver's signature
// rule: a ref-required collider does not make the owner's name unique, so the
// owner's signature stays ref-free.
func TestRemoteSenderRosterCountsOnlyPlainMembers(t *testing.T) {
	members := []remoteMember{
		{Name: "worker", Ref: "abcdef"},
		{Name: "worker", Ref: "abcdef123456", RefRequired: true},
	}
	refs, found, refRequired := remoteSenderRoster(members, "worker", "abcdef")
	if !found {
		t.Fatal("the sender was not found in the roster")
	}
	if refRequired {
		t.Fatal("the owner's entry was reported as ref-required")
	}
	if got := len(refs["worker"]); got != 1 {
		t.Fatalf("plain refs for worker = %d, want 1: a ref-required collider must not be counted", got)
	}
}

// TestReceiveBareNameOwnedByAnotherAccount checks the receiver's own ownership
// check: a peer's by-name delivery to a name owned by a departed account is
// refused with not_found and recorded, and never reaches the other account.
func TestReceiveBareNameOwnedByAnotherAccount(t *testing.T) {
	hand := newScriptedHandoff()
	other := handTestAgent("worker", "ownerresolve-1002", 1002, hand)
	other.NameOwned = true
	other.NameOwnerUID = 1001
	other.Ref = other.ID[:12]

	f := newReceiveFixture(t, defaultReceiveSettings(), other)
	f.setHand(other.ID, hand)
	sender := remoteMember{Name: "sender", Ref: "1a2b3c"}
	f.member(sender, "t1")
	f.share(other.ID, "t1")

	f.d.register()
	f.net.setUp(f.peer, f.self, true)
	frame := f.requestFrame(sender, agentView{Name: "worker"}, "hello", time.Second)
	reply, sent, err := f.net.end(f.peer).Request(context.Background(), f.self, frame)
	if err != nil {
		t.Fatalf("Request: %v", err)
	}
	if !sent {
		t.Fatal("Request sent = false, want true")
	}
	wantReceiveError(t, reply, localpb.ErrorCode_ERROR_CODE_NOT_FOUND,
		`Not sent: no agent named "worker" on this Broker: the name belongs to another account`)
	if got := hand.Count(); got != 0 {
		t.Fatalf("the other account received %d messages, want 0", got)
	}

	rec := findEventRecord(t, f.logs, EvDeliveryRefusedOwner)
	if uid, _ := rec["owner_uid"].(float64); uint32(uid) != 1001 {
		t.Fatalf("owner_uid = %v, want 1001", rec["owner_uid"])
	}
	if got, want := logUIDList(t, rec["matched_uids"]), []uint32{1002}; !reflect.DeepEqual(got, want) {
		t.Fatalf("matched_uids = %v, want %v", got, want)
	}
	if rec["from"] != f.peer.String() {
		t.Fatalf("from = %v, want the peer fingerprint %q", rec["from"], f.peer.String())
	}
}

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
