package broker

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"slices"
	"sort"
	"strings"
	"testing"
	"unicode/utf8"
)

func listCall(t *testing.T, client localpb.LocalClient, req *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	return client.ListAgents(ctx, req)
}

func mustListAgents(t *testing.T, tb *testBroker, req *localpb.ListAgentsRequest) *localpb.ListAgentsResponse {
	t.Helper()
	resp, err := listCall(t, tb.client, req)
	if err != nil {
		t.Fatalf("ListAgents(%v): %v", req, err)
	}
	return resp
}

func joinListTopics(t *testing.T, tb *testBroker, id AgentID, names ...string) {
	t.Helper()
	for _, name := range names {
		if err := tb.topics.Join(id, name); err != nil {
			t.Fatalf("Join(%s, %q): %v", id, name, err)
		}
	}
}

func listAddresses(resp *localpb.ListAgentsResponse) []string {
	out := make([]string, 0, len(resp.GetAgents()))
	for _, entry := range resp.GetAgents() {
		out = append(out, entry.GetAddress())
	}
	return out
}

func listEntryByAddress(t *testing.T, resp *localpb.ListAgentsResponse, addr string) *localpb.AgentEntry {
	t.Helper()
	for _, entry := range resp.GetAgents() {
		if entry.GetAddress() == addr {
			return entry
		}
	}
	t.Fatalf("no entry with address %q in %v", addr, listAddresses(resp))
	return nil
}

// TestListAgentsIncludesSelf checks that a registered agent gets its own
// address and is not listed among the other agents.
func TestListAgentsIncludesSelf(t *testing.T) {
	tb := newTestBroker(t)
	self := registerAgentAs(t, tb, nil, "api-worker").id

	resp := mustListAgents(t, tb, &localpb.ListAgentsRequest{AgentId: string(self)})
	if got := resp.GetSelfAddress(); got != "api-worker@hostA" {
		t.Fatalf("self_address = %q, want api-worker@hostA", got)
	}
	if got := listAddresses(resp); len(got) != 0 {
		t.Fatalf("agents = %v, want none besides the caller", got)
	}
}

// TestListAgentsSharedTopics checks that each entry carries only the topics
// shared with the caller.
func TestListAgentsSharedTopics(t *testing.T) {
	tb := newTestBroker(t)
	self := registerAgentAs(t, tb, nil, "caller").id
	peer := registerAgentAs(t, tb, nil, "peer").id

	joinListTopics(t, tb, self, "t1", "t2", "t3")
	joinListTopics(t, tb, peer, "t1", "t2", "t4")

	resp := mustListAgents(t, tb, &localpb.ListAgentsRequest{AgentId: string(self)})
	entry := listEntryByAddress(t, resp, "peer@hostA")
	if got := entry.GetSharedTopics(); !slices.Equal(got, []string{"t1", "t2"}) {
		t.Fatalf("shared_topics = %v, want [t1 t2]", got)
	}
}

// TestListAgentsLocalDuplicateNamesGetRefs checks that two local agents with the
// same name both carry a disambiguation ref in their address.
func TestListAgentsLocalDuplicateNamesGetRefs(t *testing.T) {
	tb := newTestBroker(t)
	self := registerAgentAs(t, tb, nil, "caller").id
	first := registerAgentAs(t, tb, nil, "w").id
	second := registerAgentAs(t, tb, nil, "w").id
	joinListTopics(t, tb, self, "t1")
	joinListTopics(t, tb, first, "t1")
	joinListTopics(t, tb, second, "t1")

	firstSnap, ok := tb.b.lookupAgent(first)
	if !ok {
		t.Fatal("the first duplicate agent is not in the table")
	}
	secondSnap, ok := tb.b.lookupAgent(second)
	if !ok {
		t.Fatal("the second duplicate agent is not in the table")
	}
	for _, snap := range []agentSnapshot{firstSnap, secondSnap} {
		if len(snap.Ref) < 6 || len(snap.Ref) > 12 {
			t.Fatalf("ref %q is not 6 to 12 characters", snap.Ref)
		}
		if !strings.HasPrefix(string(snap.ID), snap.Ref) {
			t.Fatalf("ref %q is not a prefix of %s", snap.Ref, snap.ID)
		}
	}

	resp := mustListAgents(t, tb, &localpb.ListAgentsRequest{AgentId: string(self)})
	want := []string{
		fmt.Sprintf("w [%s]@hostA", firstSnap.Ref),
		fmt.Sprintf("w [%s]@hostA", secondSnap.Ref),
	}
	sort.Strings(want)
	if got := listAddresses(resp); !slices.Equal(got, want) {
		t.Fatalf("agents = %v, want %v", got, want)
	}
}

// TestListAgentsRemote checks that remote agents are listed with the peer's
// reported alias and a ref when their name is not unique, and skipped when the
// alias is unknown.
func TestListAgentsRemote(t *testing.T) {
	t.Run("alias and shared topics", func(t *testing.T) {
		var fp [32]byte
		fp[0] = 0xb1
		tb := newTestBroker(t, withPairingAlias(fp, "hostB"))
		self := registerAgentAs(t, tb, nil, "caller").id
		joinListTopics(t, tb, self, "t1")

		tb.topics.SetRemote(fp,
			[]Member{{Name: "api-worker", Ref: "abcdef", Status: "idle"}},
			map[string][]string{"api-worker": {"t1"}})

		resp := mustListAgents(t, tb, &localpb.ListAgentsRequest{AgentId: string(self)})
		if got := listAddresses(resp); !slices.Equal(got, []string{"api-worker@hostB"}) {
			t.Fatalf("agents = %v, want [api-worker@hostB]", got)
		}
		entry := resp.GetAgents()[0]
		if entry.GetStatus() != localpb.AgentStatus_AGENT_STATUS_IDLE {
			t.Fatalf("status = %v, want AGENT_STATUS_IDLE", entry.GetStatus())
		}
		if got := entry.GetSharedTopics(); !slices.Equal(got, []string{"t1"}) {
			t.Fatalf("shared_topics = %v, want [t1]", got)
		}
	})

	t.Run("duplicate names carry refs", func(t *testing.T) {
		var fp [32]byte
		fp[0] = 0xb2
		tb := newTestBroker(t, withPairingAlias(fp, "hostB"))
		self := registerAgentAs(t, tb, nil, "caller").id
		joinListTopics(t, tb, self, "t1")

		tb.topics.SetRemote(fp, []Member{
			{Name: "dup", Ref: "aaaaaa", Status: "busy"},
			{Name: "dup", Ref: "bbbbbb"},
		}, map[string][]string{"dup": {"t1"}})

		resp := mustListAgents(t, tb, &localpb.ListAgentsRequest{AgentId: string(self)})
		want := []string{"dup [aaaaaa]@hostB", "dup [bbbbbb]@hostB"}
		if got := listAddresses(resp); !slices.Equal(got, want) {
			t.Fatalf("agents = %v, want %v", got, want)
		}
		if got := resp.GetAgents()[0].GetStatus(); got != localpb.AgentStatus_AGENT_STATUS_BUSY {
			t.Fatalf("first duplicate status = %v, want AGENT_STATUS_BUSY", got)
		}
		if got := resp.GetAgents()[1].GetStatus(); got != localpb.AgentStatus_AGENT_STATUS_UNSPECIFIED {
			t.Fatalf("second duplicate status = %v, want AGENT_STATUS_UNSPECIFIED", got)
		}
	})

	t.Run("ref-required collider leaves the owner ref-free", func(t *testing.T) {
		var fp [32]byte
		fp[0] = 0xb5
		tb := newTestBroker(t, withPairingAlias(fp, "hostB"))
		self := registerAgentAs(t, tb, nil, "caller").id
		joinListTopics(t, tb, self, "t1")

		tb.topics.SetRemote(fp, []Member{
			{Name: "dup", Ref: "aaaaaa"},
			{Name: "dup", Ref: "bbbbbb", RefRequired: true},
		}, map[string][]string{"dup": {"t1"}})

		resp := mustListAgents(t, tb, &localpb.ListAgentsRequest{AgentId: string(self)})
		want := []string{"dup [bbbbbb]@hostB", "dup@hostB"}
		if got := listAddresses(resp); !slices.Equal(got, want) {
			t.Fatalf("agents = %v, want %v: the owner must stay ref-free next to a ref-required collider", got, want)
		}
	})

	t.Run("peer without alias is skipped", func(t *testing.T) {
		tb := newTestBroker(t)
		self := registerAgentAs(t, tb, nil, "caller").id
		joinListTopics(t, tb, self, "t1")

		var fp [32]byte
		fp[0] = 0xb3
		tb.topics.SetRemote(fp,
			[]Member{{Name: "stranger", Ref: "abcdef"}},
			map[string][]string{"stranger": {"t1"}})

		resp := mustListAgents(t, tb, &localpb.ListAgentsRequest{AgentId: string(self)})
		if got := listAddresses(resp); len(got) != 0 {
			t.Fatalf("agents = %v, want the peer without a known alias to be skipped", got)
		}
	})
}

// TestListAgentsEntriesCarryAccount checks that every entry names the account
// that registered the agent, local or remote.
func TestListAgentsEntriesCarryAccount(t *testing.T) {
	var fp [32]byte
	fp[0] = 0xc1
	tb := newTestBroker(t, withPairingAlias(fp, "hostB"))
	b := tb.b

	caller := testAgentID("cccccc1")
	owner := testAgentID("aaaaaa1")
	other := testAgentID("bbbbbb1")
	anonymous := testAgentID("dddddd1")

	b.mu.Lock()
	insertCrossAccountAgent(b, caller, "caller", 1003, 3)
	insertCrossAccountAgent(b, owner, "worker", 1001, 1)
	insertCrossAccountAgent(b, other, "other", 1002, 2)
	// An agent whose account name was never looked up falls back to its decimal
	// uid.
	insertCrossAccountAgent(b, anonymous, "anon", 1004, 4)
	b.agents[anonymous].caller.Username = ""
	b.recomputeRefsLocked()
	b.mu.Unlock()

	for _, id := range []AgentID{caller, owner, other, anonymous} {
		joinListTopics(t, tb, id, "t1")
	}

	tb.topics.SetRemote(fp,
		[]Member{{Name: "remote-worker", Ref: "abcdef", Account: "peeracct"}},
		map[string][]string{"remote-worker": {"t1"}})
	resp, err := b.ListAgents(accessCallerContext(1003, "acct1003"), &localpb.ListAgentsRequest{AgentId: string(caller)})
	if err != nil {
		t.Fatalf("ListAgents: %v", err)
	}

	raw, err := protojson.Marshal(resp)
	if err != nil {
		t.Fatalf("protojson.Marshal: %v", err)
	}
	var decoded struct {
		Agents []struct {
			Address string `json:"address"`
			Account string `json:"account"`
		} `json:"agents"`
	}
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	seen := make(map[string]string, len(decoded.Agents))
	for _, a := range decoded.Agents {
		seen[a.Address] = a.Account
	}
	want := map[string]string{
		"worker@hostA":        "acct1001",
		"other@hostA":         "acct1002",
		"anon@hostA":          "1004",
		"remote-worker@hostB": "peeracct",
	}
	for addr, acct := range want {
		got, ok := seen[addr]
		if !ok {
			t.Errorf("no entry for %s in %v", addr, raw)
			continue
		}
		if got != acct {
			t.Errorf("account for %s = %q, want %q", addr, got, acct)
		}
	}
}

// TestListAgentsSkipsRemoteMemberWithInvalidRef checks that a remote member with
// an invalid ref is skipped with a warning that does not carry the member's name.
func TestListAgentsSkipsRemoteMemberWithInvalidRef(t *testing.T) {
	var fp [32]byte
	fp[0] = 0xb4
	tb := newTestBroker(t, withPairingAlias(fp, "hostB"))
	self := registerAgentAs(t, tb, nil, "caller").id
	joinListTopics(t, tb, self, "t1")

	tb.topics.SetRemote(fp, []Member{
		{Name: "x", Ref: ""},
		{Name: "good", Ref: "abcdef", Status: "idle"},
	}, map[string][]string{"x": {"t1"}, "good": {"t1"}})

	resp := mustListAgents(t, tb, &localpb.ListAgentsRequest{AgentId: string(self)})
	if got := listAddresses(resp); !slices.Equal(got, []string{"good@hostB"}) {
		t.Fatalf("agents = %v, want only the member with a valid ref", got)
	}

	const event = "remote_member_invalid"
	var warnings []map[string]any
	for _, line := range tb.logLines(t) {
		if line["event"] != event {
			continue
		}
		warnings = append(warnings, line)
	}
	if len(warnings) != 1 {
		t.Fatalf("got %d %s records, want one", len(warnings), event)
	}
	warn := warnings[0]
	if got := warn["level"]; got != "WARN" {
		t.Fatalf("level = %v, want WARN", got)
	}
	for key, value := range warn {
		if s, ok := value.(string); ok && s == "x" {
			t.Fatalf("log field %q carries the member name: %v", key, warn)
		}
	}
}

// TestListAgentsStatus checks that the registry status is mapped to the local
// interface enum unchanged by the listing.
func TestListAgentsStatus(t *testing.T) {
	tb := newTestBroker(t)
	self := registerAgentAs(t, tb, nil, "caller").id
	alpha := registerAgentAs(t, tb, nil, "alpha")
	bravo := registerAgentAs(t, tb, nil, "bravo")
	charlie := registerAgentAs(t, tb, nil, "charlie")
	joinListTopics(t, tb, self, "t1")
	joinListTopics(t, tb, alpha.id, "t1")
	joinListTopics(t, tb, bravo.id, "t1")
	joinListTopics(t, tb, charlie.id, "t1")

	alpha.setStatus(localpb.AgentStatus_AGENT_STATUS_BUSY)
	charlie.setStatus(localpb.AgentStatus_AGENT_STATUS_UNSPECIFIED)
	waitForReg(t, "the reported statuses to reach the table", func() bool {
		tb.b.mu.Lock()
		defer tb.b.mu.Unlock()
		a, alphaOK := tb.b.agents[alpha.id]
		c, charlieOK := tb.b.agents[charlie.id]
		return alphaOK && a.status == "busy" && charlieOK && c.status == ""
	})

	resp := mustListAgents(t, tb, &localpb.ListAgentsRequest{AgentId: string(self)})
	want := []struct {
		address string
		status  localpb.AgentStatus
	}{
		{"alpha@hostA", localpb.AgentStatus_AGENT_STATUS_BUSY},
		{"bravo@hostA", localpb.AgentStatus_AGENT_STATUS_IDLE},
		{"charlie@hostA", localpb.AgentStatus_AGENT_STATUS_UNSPECIFIED},
	}
	if got := listAddresses(resp); len(got) != len(want) {
		t.Fatalf("agents = %v, want %d entries", got, len(want))
	}
	for _, w := range want {
		if got := listEntryByAddress(t, resp, w.address).GetStatus(); got != w.status {
			t.Fatalf("%s status = %v, want %v", w.address, got, w.status)
		}
	}
}

// TestListAgentsPrevName checks that a previous name within its retention period
// is reported and a cleared one is not.
func TestListAgentsPrevName(t *testing.T) {
	tb := newTestBroker(t)
	self := registerAgentAs(t, tb, nil, "caller").id
	peer := registerAgentAs(t, tb, nil, "api-worker")
	joinListTopics(t, tb, self, "t1")
	joinListTopics(t, tb, peer.id, "t1")

	peer.rename("bravo")
	waitForReg(t, "the rename to reach the table", func() bool {
		snap, ok := tb.b.lookupAgent(peer.id)
		return ok && snap.Name == "bravo" && snap.PrevName == "api-worker"
	})
	resp := mustListAgents(t, tb, &localpb.ListAgentsRequest{AgentId: string(self)})
	if got := listEntryByAddress(t, resp, "bravo@hostA").GetPreviousName(); got != "api-worker" {
		t.Fatalf("previous_name = %q, want api-worker", got)
	}

	tb.clock.Advance(prevNameRetention)
	waitForReg(t, "the previous name to expire", func() bool {
		snap, ok := tb.b.lookupAgent(peer.id)
		return ok && snap.PrevName == ""
	})
	resp = mustListAgents(t, tb, &localpb.ListAgentsRequest{AgentId: string(self)})
	if got := listEntryByAddress(t, resp, "bravo@hostA").GetPreviousName(); got != "" {
		t.Fatalf("previous_name = %q, want empty after expiration", got)
	}
}

// TestListAgentsFilters checks the topic, broker and normalized name filters,
// alone and combined.
func TestListAgentsFilters(t *testing.T) {
	tb := newTestBroker(t, withSelfPairing())
	self := registerAgentAs(t, tb, nil, "caller").id
	api := registerAgentAs(t, tb, nil, "api-worker").id
	other := registerAgentAs(t, tb, nil, "other").id
	joinListTopics(t, tb, self, "t1", "t2")
	joinListTopics(t, tb, api, "t1", "t2")
	joinListTopics(t, tb, other, "t2")

	cases := []struct {
		name string
		req  *localpb.ListAgentsRequest
		want []string
	}{
		{
			name: "topic",
			req:  &localpb.ListAgentsRequest{AgentId: string(self), Topic: "t1"},
			want: []string{"api-worker@hostA"},
		},
		{
			name: "broker",
			req:  &localpb.ListAgentsRequest{AgentId: string(self), Broker: "hostA"},
			want: []string{"api-worker@hostA", "other@hostA"},
		},
		{
			name: "unknown broker",
			req:  &localpb.ListAgentsRequest{AgentId: string(self), Broker: "hostB"},
			want: nil,
		},
		{
			name: "name is normalized",
			req:  &localpb.ListAgentsRequest{AgentId: string(self), Name: " API Worker "},
			want: []string{"api-worker@hostA"},
		},
		{
			name: "blank name matches nothing",
			req:  &localpb.ListAgentsRequest{AgentId: string(self), Name: "   "},
			want: nil,
		},
		{
			name: "combined",
			req:  &localpb.ListAgentsRequest{AgentId: string(self), Topic: "t2", Broker: "hostA", Name: "api-worker"},
			want: []string{"api-worker@hostA"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp := mustListAgents(t, tb, tc.req)
			if got := listAddresses(resp); !slices.Equal(got, tc.want) {
				t.Fatalf("agents = %v, want %v", got, tc.want)
			}
		})
	}

	// Filtering decides which entries are returned; it does not trim their
	// shared topics.
	resp := mustListAgents(t, tb, &localpb.ListAgentsRequest{AgentId: string(self), Topic: "t1"})
	if got := listEntryByAddress(t, resp, "api-worker@hostA").GetSharedTopics(); !slices.Equal(got, []string{"t1", "t2"}) {
		t.Fatalf("shared_topics = %v, want [t1 t2] after filtering", got)
	}
}

// TestListAgentsLongName checks that an over-long name is truncated in the
// address and the ref is kept.
func TestListAgentsLongName(t *testing.T) {
	tb := newTestBroker(t)
	self := registerAgentAs(t, tb, nil, "caller").id
	long := strings.Repeat("a", 70)
	longID := registerAgentAs(t, tb, nil, long).id
	joinListTopics(t, tb, self, "t1")
	joinListTopics(t, tb, longID, "t1")

	resp := mustListAgents(t, tb, &localpb.ListAgentsRequest{AgentId: string(self)})
	if len(resp.GetAgents()) != 1 {
		t.Fatalf("agents = %v, want one entry", listAddresses(resp))
	}
	address := resp.GetAgents()[0].GetAddress()
	if utf8.RuneCountInString(address) > MaxAddressRunes {
		t.Fatalf("address %q has more than %d runes", address, MaxAddressRunes)
	}
	if len(address) > MaxAddressBytes {
		t.Fatalf("address %q has more than %d bytes", address, MaxAddressBytes)
	}
	name, ref, alias, ok := splitAddress(address)
	if !ok {
		t.Fatalf("address %q does not parse", address)
	}
	if ref == "" {
		t.Fatalf("address %q carries no ref after truncation", address)
	}
	if alias != "hostA" {
		t.Fatalf("address %q alias = %q, want hostA", address, alias)
	}
	if name == "" || !strings.HasPrefix(long, name) {
		t.Fatalf("address %q name = %q, want a prefix of the session name", address, name)
	}
}

// TestListAgentsLongNameAddressCarriesFullRef checks that a truncated address
// carries the full twelve-character ref and can be used to send to that agent.
func TestListAgentsLongNameAddressCarriesFullRef(t *testing.T) {
	tb := newTestBroker(t)
	caller := registerAgentAs(t, tb, nil, "caller")
	longName := strings.Repeat("x", 70)
	longAgent := registerAgentAs(t, tb, nil, longName)
	joinListTopics(t, tb, caller.id, "t1")
	joinListTopics(t, tb, longAgent.id, "t1")

	resp := mustListAgents(t, tb, &localpb.ListAgentsRequest{AgentId: string(caller.id)})
	if len(resp.GetAgents()) != 1 {
		t.Fatalf("agents = %v, want one entry", listAddresses(resp))
	}
	address := resp.GetAgents()[0].GetAddress()
	name, ref, alias, ok := splitAddress(address)
	if !ok {
		t.Fatalf("address %q does not parse", address)
	}
	if alias != "hostA" {
		t.Fatalf("address %q alias = %q, want hostA", address, alias)
	}
	if len(ref) != 12 {
		t.Fatalf("address %q carries a %d-character ref, want the full 12", address, len(ref))
	}
	if !strings.HasPrefix(longName, name) {
		t.Fatalf("address %q name = %q, want a prefix of the long name", address, name)
	}

	attachTestDelivery(t, tb, adapterSettings())
	errs := startSend(t, tb, string(caller.id), address, "hello")
	delivery := longAgent.waitDelivery(eventTimeout)
	if err := <-errs; err != nil {
		t.Fatalf("Send to the listed truncated address: %v", err)
	}
	if got := len(longAgent.deliveries()); got != 1 {
		t.Fatalf("the long-named Agent received %d messages, want 1", got)
	}
	if got := delivery.GetSender(); got != "caller@hostA#080000000000" {
		t.Fatalf("signature = %q, want caller@hostA#080000000000", got)
	}
	if got := delivery.GetText(); got != "hello" {
		t.Fatalf("text = %q, want hello", got)
	}
}

// TestListAgentsNotRegistered checks that an unknown caller gets not_registered.
func TestListAgentsNotRegistered(t *testing.T) {
	t.Run("unknown agent", func(t *testing.T) {
		tb := newTestBroker(t)
		_, err := listCall(t, tb.client, &localpb.ListAgentsRequest{AgentId: string(testAgentID("dddddd0"))})
		wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED)
		st, _ := status.FromError(err)
		if st.Code() != codes.FailedPrecondition {
			t.Fatalf("gRPC code = %v, want FailedPrecondition", st.Code())
		}
	})
}

// TestListAgentsIncludesAdapterAgents checks that an agent created through
// RegisterAgent is listed to a same-account agent in a shared topic with the
// same fields a session agent has.
func TestListAgentsIncludesAdapterAgents(t *testing.T) {
	tb := newTestBroker(t)
	bot := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "bot", StableId: "room-1"})
	botID := AgentID(bot.complete(eventTimeout).GetAgentId())
	lister := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "lister", StableId: "room-2"})
	listerID := AgentID(lister.complete(eventTimeout).GetAgentId())

	joinListTopics(t, tb, botID, "t1")
	joinListTopics(t, tb, listerID, "t1")

	resp := mustListAgents(t, tb, &localpb.ListAgentsRequest{AgentId: string(listerID)})
	entry := listEntryByAddress(t, resp, "bot@hostA")
	if got := entry.GetStatus(); got != localpb.AgentStatus_AGENT_STATUS_IDLE {
		t.Errorf("status = %v, want idle", got)
	}
	if !slices.Contains(entry.GetSharedTopics(), "t1") {
		t.Errorf("shared_topics = %v, want t1", entry.GetSharedTopics())
	}
}

// TestListAgentsFollowsReachability checks that an unreachable peer's agents are
// omitted from the listing while a reconnecting peer's are listed as when
// connected, although the topic registry still returns every member.
func TestListAgentsFollowsReachability(t *testing.T) {
	var unreachableFP, reconnectingFP [32]byte
	unreachableFP[0] = 0xd1
	reconnectingFP[0] = 0xd2

	reach := newFakeReachabilityOps()
	reach.mu.Lock()
	reach.records[unreachableFP] = Reachability{State: ReachUnreachable}
	reach.records[reconnectingFP] = Reachability{State: ReachReconnecting}
	reach.mu.Unlock()

	tb := newTestBroker(t,
		withPeerAliases(map[[32]byte]string{unreachableFP: "hostB", reconnectingFP: "hostC"}),
		func(d *Deps) { d.Reachability = reach },
	)
	self := registerAgentAs(t, tb, nil, "caller").id
	joinListTopics(t, tb, self, "t1")
	tb.topics.SetRemote(unreachableFP, []Member{{Name: "gone", Ref: "aaaaaa"}}, map[string][]string{"gone": {"t1"}})
	tb.topics.SetRemote(reconnectingFP, []Member{{Name: "stays", Ref: "bbbbbb"}}, map[string][]string{"stays": {"t1"}})

	// The topic registry still returns both peers' members; the listing follows
	// this Broker's own record instead.
	if got := tb.topics.RemoteMembers(unreachableFP); len(got) != 1 {
		t.Fatalf("the topic fake returns %d members for the unreachable peer, want 1", len(got))
	}

	resp := mustListAgents(t, tb, &localpb.ListAgentsRequest{AgentId: string(self)})
	if got := listAddresses(resp); !slices.Equal(got, []string{"stays@hostC"}) {
		t.Fatalf("agents = %v, want only the reconnecting peer's agent", got)
	}
}

// withPeerAliases gives the test Broker a committed peer for each fingerprint,
// so remote entries have a hosting alias and fingerprint.
func withPeerAliases(aliases map[[32]byte]string) func(*Deps) {
	peers := make([]pairing.Peer, 0, len(aliases))
	for fingerprint, alias := range aliases {
		peers = append(peers, pairing.Peer{Fingerprint: pairing.Fingerprint(fingerprint), Alias: alias})
	}
	return func(d *Deps) {
		d.Pairing = &fingerprintPairing{fakePairing: &fakePairing{peers: peers}, fingerprint: fp(0x01)}
	}
}

// withPairingAlias gives the test Broker a committed peer that reports alias,
// so remote entries have a hosting alias and fingerprint.
func withPairingAlias(peerFP [32]byte, alias string) func(*Deps) {
	return func(d *Deps) {
		d.Pairing = &fingerprintPairing{
			fakePairing: &fakePairing{peers: []pairing.Peer{{Fingerprint: pairing.Fingerprint(peerFP), Alias: alias}}},
			fingerprint: fp(0x01),
		}
	}
}

// withSelfPairing gives the test Broker its own fingerprint and no peers.
func withSelfPairing() func(*Deps) {
	return func(d *Deps) {
		d.Pairing = &fingerprintPairing{fakePairing: &fakePairing{}, fingerprint: fp(0x01)}
	}
}

// withPairingPeers gives the test Broker its own fingerprint and committed
// peers that report the given aliases.
func withPairingPeers(selfFP [32]byte, peers ...pairing.Peer) func(*Deps) {
	return func(d *Deps) {
		d.Pairing = &fingerprintPairing{
			fakePairing: &fakePairing{peers: peers},
			fingerprint: pairing.Fingerprint(selfFP),
		}
	}
}

// TestListAgentsCarriesBothAddresses checks that the caller and every entry
// carry a display address and a unique address under the hosting Broker's
// fingerprint.
func TestListAgentsCarriesBothAddresses(t *testing.T) {
	selfFP := pairing.Fingerprint{0x01}
	remoteFP := mustFP(t, "6e604bee"+strings.Repeat("11", 28))
	tb := newTestBroker(t, withPairingPeers(selfFP, pairing.Peer{Fingerprint: remoteFP, Alias: "hostB"}))

	caller := registerAgentAs(t, tb, nil, "caller")
	local := registerAgentAs(t, tb, nil, "local-worker")
	joinListTopics(t, tb, caller.id, "t1")
	joinListTopics(t, tb, local.id, "t1")
	tb.topics.SetRemote(remoteFP,
		[]Member{{Name: "remote", Ref: "abcdef"}},
		map[string][]string{"remote": {"t1"}})

	resp := mustListAgents(t, tb, &localpb.ListAgentsRequest{AgentId: string(caller.id)})

	callerSnap, ok := tb.b.lookupAgent(caller.id)
	if !ok {
		t.Fatal("the caller is not in the agent table")
	}
	if want := FormatUnique("caller", callerSnap.Ref, [32]byte(selfFP)); resp.GetSelfUniqueAddress() != want {
		t.Fatalf("self_unique_address = %q, want %q", resp.GetSelfUniqueAddress(), want)
	}

	localSnap, ok := tb.b.lookupAgent(local.id)
	if !ok {
		t.Fatal("the local worker is not in the agent table")
	}
	localEntry := listEntryByAddress(t, resp, "local-worker@hostA")
	if want := FormatUnique("local-worker", localSnap.Ref, [32]byte(selfFP)); localEntry.GetUniqueAddress() != want {
		t.Fatalf("local unique_address = %q, want %q", localEntry.GetUniqueAddress(), want)
	}

	remoteEntry := listEntryByAddress(t, resp, "remote@hostB")
	if want := "remote [abcdef]@" + FingerprintPrefix([32]byte(remoteFP)); remoteEntry.GetUniqueAddress() != want {
		t.Fatalf("remote unique_address = %q, want %q", remoteEntry.GetUniqueAddress(), want)
	}
}

// TestListAgentsSelfSenderField checks that the list result carries the caller's
// own sender field from registration_complete and tracks rename, sibling and
// alias changes.
func TestListAgentsSelfSenderField(t *testing.T) {
	tb := newTestBroker(t, withSelfPairing())
	as := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "worker", StableId: "list-sender-self"})
	complete := as.complete(eventTimeout)
	selfID := complete.GetAgentId()

	resp := mustListAgents(t, tb, &localpb.ListAgentsRequest{AgentId: selfID})
	if got := resp.GetSelfSenderField(); got != complete.GetAgentSenderField() {
		t.Fatalf("self_sender_field = %q, registration_complete agent_sender_field = %q",
			got, complete.GetAgentSenderField())
	}
	if got := resp.GetSelfSenderField(); got != "worker@hostA#010101010101" {
		t.Fatalf("self_sender_field = %q, want worker@hostA#010101010101", got)
	}

	sibling := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "worker", StableId: "list-sender-sibling"})
	sibling.complete(eventTimeout)
	as.changed(eventTimeout)

	snap, ok := tb.b.lookupAgent(AgentID(selfID))
	if !ok {
		t.Fatal("the caller is not in the agent table")
	}
	want, ok := FormatSender("worker", snap.Ref, "hostA", snap.RefMandatory, [32]byte(fp(0x01)))
	if !ok {
		t.Fatal("FormatSender reported not ok after the same-name arrival")
	}
	resp = mustListAgents(t, tb, &localpb.ListAgentsRequest{AgentId: selfID})
	if got := resp.GetSelfSenderField(); got != want {
		t.Fatalf("self_sender_field after sibling = %q, want %q", got, want)
	}
	if !strings.Contains(want, " [") {
		t.Fatalf("self_sender_field after sibling = %q, want a disambiguator", want)
	}

	as.sendName("worker-v2")
	as.changed(eventTimeout)
	resp = mustListAgents(t, tb, &localpb.ListAgentsRequest{AgentId: selfID})
	if got := resp.GetSelfSenderField(); got != "worker-v2@hostA#010101010101" {
		t.Fatalf("self_sender_field after rename = %q, want worker-v2@hostA#010101010101", got)
	}

	setLocalAlias(t, tb, "hostZ")
	tb.b.localAliasChanged()
	as.changed(eventTimeout)
	resp = mustListAgents(t, tb, &localpb.ListAgentsRequest{AgentId: selfID})
	if got := resp.GetSelfSenderField(); got != "worker-v2@hostZ#010101010101" {
		t.Fatalf("self_sender_field after alias change = %q, want worker-v2@hostZ#010101010101", got)
	}
}

// TestListAgentsFilterByBrokerReference checks that the broker filter reads an
// alias or a lowercase fingerprint prefix, lists every peer that shares an
// alias, and refuses only a prefix that several Brokers share.
func TestListAgentsFilterByBrokerReference(t *testing.T) {
	selfFP := pairing.Fingerprint{0x01}
	first := mustFP(t, "6e604bee"+strings.Repeat("11", 28))
	second := mustFP(t, "6e604bee"+strings.Repeat("22", 28))
	tb := newTestBroker(t, withPairingPeers(selfFP,
		pairing.Peer{Fingerprint: first, Alias: "hostB"},
		pairing.Peer{Fingerprint: second, Alias: "hostB"}))

	caller := registerAgentAs(t, tb, nil, "caller")
	local := registerAgentAs(t, tb, nil, "local-worker")
	joinListTopics(t, tb, caller.id, "t1")
	joinListTopics(t, tb, local.id, "t1")
	tb.topics.SetRemote(first, []Member{{Name: "alpha", Ref: "aaaaaa"}}, map[string][]string{"alpha": {"t1"}})
	tb.topics.SetRemote(second, []Member{{Name: "beta", Ref: "bbbbbb"}}, map[string][]string{"beta": {"t1"}})

	cases := []struct {
		name   string
		filter string
		want   []string
	}{
		{"alias two peers share", "hostB", []string{"alpha@hostB", "beta@hostB"}},
		{"12-digit prefix", FingerprintPrefix([32]byte(first)), []string{"alpha@hostB"}},
		{"own prefix", FingerprintPrefix([32]byte(selfFP)), []string{"local-worker@hostA"}},
		{"no match", "nowhere", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp := mustListAgents(t, tb, &localpb.ListAgentsRequest{AgentId: string(caller.id), Broker: tc.filter})
			if got := listAddresses(resp); !slices.Equal(got, tc.want) {
				t.Fatalf("agents = %v, want %v", got, tc.want)
			}
		})
	}

	t.Run("ambiguous prefix", func(t *testing.T) {
		_, err := listCall(t, tb.client, &localpb.ListAgentsRequest{AgentId: string(caller.id), Broker: "6e604bee"})
		if err == nil || !strings.Contains(err.Error(), "matches several Brokers") {
			t.Fatalf("ListAgents by a shared prefix = %v, want the ambiguous error", err)
		}
	})
}

// TestListAgentsFilterAliasEqualToAnotherPrefix checks that a value that is one
// peer's alias and another's fingerprint prefix lists both Brokers.
func TestListAgentsFilterAliasEqualToAnotherPrefix(t *testing.T) {
	selfFP := pairing.Fingerprint{0x01}
	byAlias := mustFP(t, "ab"+strings.Repeat("11", 31))
	byPrefix := mustFP(t, "6e604bee"+strings.Repeat("22", 28))
	tb := newTestBroker(t, withPairingPeers(selfFP,
		pairing.Peer{Fingerprint: byAlias, Alias: "6e604bee"},
		pairing.Peer{Fingerprint: byPrefix, Alias: "hostC"}))

	caller := registerAgentAs(t, tb, nil, "caller")
	joinListTopics(t, tb, caller.id, "t1")
	tb.topics.SetRemote(byAlias, []Member{{Name: "alpha", Ref: "aaaaaa"}}, map[string][]string{"alpha": {"t1"}})
	tb.topics.SetRemote(byPrefix, []Member{{Name: "beta", Ref: "bbbbbb"}}, map[string][]string{"beta": {"t1"}})

	resp := mustListAgents(t, tb, &localpb.ListAgentsRequest{AgentId: string(caller.id), Broker: "6e604bee"})
	if got, want := listAddresses(resp), []string{"alpha@6e604bee", "beta@hostC"}; !slices.Equal(got, want) {
		t.Fatalf("agents = %v, want %v", got, want)
	}
}
