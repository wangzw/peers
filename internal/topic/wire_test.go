package topic

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/internal/link/linkpb"
	"github.com/wangzw/peers/internal/topic/topicpb"
	"google.golang.org/protobuf/proto"
)

// TestStatusMapping checks that the four known statuses round-trip through the
// wire form and that anything else becomes unknown.
func TestStatusMapping(t *testing.T) {
	for _, s := range []string{"idle", "busy", "waiting", "shell"} {
		if got := statusFromWire(statusToWire(s)); got != s {
			t.Errorf("statusFromWire(statusToWire(%q)) = %q, want %q", s, got, s)
		}
	}

	for _, s := range []string{"Idle", "", "sleeping"} {
		if got := statusToWire(s); got != topicpb.AgentStatus_AGENT_STATUS_UNSPECIFIED {
			t.Errorf("statusToWire(%q) = %v, want AGENT_STATUS_UNSPECIFIED", s, got)
		}
	}

	if got := statusFromWire(topicpb.AgentStatus_AGENT_STATUS_UNSPECIFIED); got != "" {
		t.Errorf("statusFromWire(UNSPECIFIED) = %q, want the empty string", got)
	}
	if got := statusFromWire(topicpb.AgentStatus(99)); got != "" {
		t.Errorf("statusFromWire(99) = %q, want the empty string", got)
	}
}

// TestMemberNameLengthLimit checks that a name or previous name over
// MaxMemberNameBytes bytes is rejected while one at the limit is kept.
func TestMemberNameLengthLimit(t *testing.T) {
	at := strings.Repeat("a", MaxMemberNameBytes)
	over := strings.Repeat("a", MaxMemberNameBytes+1)
	if !validMemberEntry(Member{Name: at, Ref: "abcdef", ID: wireID("abcdef")}) {
		t.Errorf("a %d-byte name was rejected", MaxMemberNameBytes)
	}
	if validMemberEntry(Member{Name: over, Ref: "abcdef", ID: wireID("abcdef")}) {
		t.Errorf("a %d-byte name was kept", MaxMemberNameBytes+1)
	}
	if validMemberEntry(Member{Name: "ok", Ref: "abcdef", ID: wireID("abcdef"), PrevName: over}) {
		t.Errorf("a %d-byte previous name was kept", MaxMemberNameBytes+1)
	}
}

// TestValidMemberID checks the full-ID rule: an empty ID is accepted for an
// entry from an earlier Broker, and a present one must be 64 lowercase hex
// digits beginning with the entry's disambiguator.
func TestValidMemberID(t *testing.T) {
	const ref = "abcdef"
	good := string(testAgentID(ref))
	cases := []struct {
		name string
		id   string
		ok   bool
	}{
		{"conforming", good, true},
		{"missing", "", true},
		{"short", ref, false},
		{"long", good + "0", false},
		{"uppercase-prefix", strings.ToUpper(good), false},
		{"uppercase-tail", ref + strings.Repeat("A", 58), false},
		{"nonhex", ref + strings.Repeat("g", 58), false},
		{"other-ref", string(testAgentID("123456")), false},
	}
	for _, c := range cases {
		if got := validMemberID(c.id, ref); got != c.ok {
			t.Errorf("%s: validMemberID(%q, %q) = %v, want %v", c.name, c.id, ref, got, c.ok)
		}
	}
}

// TestMemberRoundTrip checks that a Member survives a conversion to and from the
// wire form unchanged.
func TestMemberRoundTrip(t *testing.T) {
	members := []Member{
		{Name: "api-worker", Ref: "abc123", Status: "busy", PrevName: "api-v1", Account: "bob", RefRequired: true, ID: "abc123def456"},
		{Name: "frontend", Ref: "def456", Status: "idle", ID: "def456abc123"},
	}
	for _, m := range members {
		if got := memberFromWire(memberToWire(m)); got != m {
			t.Errorf("memberFromWire(memberToWire(%+v)) = %+v, want %+v", m, got, m)
		}
	}
}

// TestMessagesAreSorted checks that the digest, roster and delta messages sort
// their entries and that the digest message does not alias its input.
func TestMessagesAreSorted(t *testing.T) {
	mk := func(b byte) [32]byte {
		var d [32]byte
		d[len(d)-1] = b
		return d
	}
	same := func(a, b []byte) bool { return bytes.Equal(a, b) }

	t.Run("digests", func(t *testing.T) {
		d1, d2, d3 := mk(1), mk(2), mk(3)
		in := [][32]byte{d3, d1, d2}
		msg := digestsMsg(in)
		want := [][32]byte{d1, d2, d3}
		if len(msg.Digests) != len(want) {
			t.Fatalf("got %d digests, want %d", len(msg.Digests), len(want))
		}
		for i := range want {
			if !same(msg.Digests[i], want[i][:]) {
				t.Errorf("digest %d = %x, want %x", i, msg.Digests[i], want[i])
			}
		}
		in[0][len(in[0])-1] = 9 // the message must not alias the input
		if !same(msg.Digests[2], d3[:]) {
			t.Errorf("digestsMsg aliases its input: %x", msg.Digests[2])
		}
	})

	t.Run("roster", func(t *testing.T) {
		ms := []Member{
			{Name: "c", Ref: "cc"},
			{Name: "a", Ref: "aa"},
			{Name: "b", Ref: "bb"},
		}
		msg := rosterMsg(mk(1), ms)
		want := []string{"aa", "bb", "cc"}
		if len(msg.Members) != len(want) {
			t.Fatalf("got %d members, want %d", len(msg.Members), len(want))
		}
		for i, ref := range want {
			if msg.Members[i].Ref != ref {
				t.Errorf("member %d has Ref %q, want %q", i, msg.Members[i].Ref, ref)
			}
		}
	})

	t.Run("delta", func(t *testing.T) {
		msg := deltaMsg(mk(1),
			[]Member{{Name: "b", Ref: "bb"}, {Name: "a", Ref: "aa"}},
			[]memberKey{{Name: "z", Ref: "zz"}, {Name: "y", Ref: "yy"}},
			[]Member{{Name: "q", Ref: "qq"}, {Name: "p", Ref: "pp"}},
		)
		if len(msg.Added) != 2 || len(msg.Removed) != 2 || len(msg.Changed) != 2 {
			t.Fatalf("got Added=%d Removed=%d Changed=%d, want 2 each", len(msg.Added), len(msg.Removed), len(msg.Changed))
		}
		if got := []string{msg.Added[0].Ref, msg.Added[1].Ref}; got[0] != "aa" || got[1] != "bb" {
			t.Errorf("Added Refs = %v, want [aa bb]", got)
		}
		if got := []string{msg.Removed[0].Ref, msg.Removed[1].Ref}; got[0] != "yy" || got[1] != "zz" {
			t.Errorf("Removed Refs = %v, want [yy zz]", got)
		}
		if got := []string{msg.Changed[0].Ref, msg.Changed[1].Ref}; got[0] != "pp" || got[1] != "qq" {
			t.Errorf("Changed Refs = %v, want [pp qq]", got)
		}
	})
}

// TestParseDigests checks that valid digests deduplicate into a set and that one
// of the wrong length rejects the whole frame.
func TestParseDigests(t *testing.T) {
	var d [32]byte
	d[len(d)-1] = 7

	set, err := parseDigests(&topicpb.TopicDigests{Digests: [][]byte{d[:], d[:]}})
	if err != nil {
		t.Fatalf("parseDigests with valid digests: %v", err)
	}
	if len(set) != 1 {
		t.Errorf("got a set of %d digests, want 1", len(set))
	}
	if _, ok := set[d]; !ok {
		t.Errorf("the set does not contain the digest")
	}

	for _, n := range []int{31, 33} {
		set, err := parseDigests(&topicpb.TopicDigests{Digests: [][]byte{make([]byte, n)}})
		if !errors.Is(err, errBadDigest) {
			t.Errorf("parseDigests with a %d-byte digest: err = %v, want errBadDigest", n, err)
		}
		if set != nil {
			t.Errorf("parseDigests with a %d-byte digest returned a partial set", n)
		}
	}

	empty, err := parseDigests(&topicpb.TopicDigests{})
	if err != nil {
		t.Fatalf("parseDigests on an empty list: %v", err)
	}
	if empty == nil || len(empty) != 0 {
		t.Errorf("parseDigests on an empty list = %v, want an allocated empty set", empty)
	}
}

func wireSize(t *testing.T, kind uint32, m proto.Message) int {
	t.Helper()
	f, err := encodeFrame(kind, m)
	if err != nil {
		t.Fatalf("encode kind %d: %v", kind, err)
	}
	return proto.Size(&linkpb.Frame{Kind: f.Kind, Payload: f.Payload})
}

// TestOutboundLimitsFitLinkMessage checks that the largest TopicDigests and
// Roster this Broker may build still fit in one link message.
func TestOutboundLimitsFitLinkMessage(t *testing.T) {
	digests := wireSize(t, topicpb.KindTopicDigests, digestsMsg(testDigestList(maxInboundDigests)))
	if digests >= link.MaxMessageSize {
		t.Fatalf("a full TopicDigests encodes to %d bytes, want below %d", digests, link.MaxMessageSize)
	}

	name := strings.Repeat("a", MaxMemberNameBytes)
	prev := strings.Repeat("b", MaxMemberNameBytes)
	members := make([]*topicpb.Member, maxInboundMembers)
	for i := range members {
		members[i] = &topicpb.Member{Name: name, Ref: fmt.Sprintf("%012x", i), PreviousName: prev}
	}
	roster := wireSize(t, topicpb.KindRoster, &topicpb.Roster{Digest: make([]byte, 32), Members: members})
	if roster >= link.MaxMessageSize {
		t.Fatalf("a full Roster encodes to %d bytes, want below %d", roster, link.MaxMessageSize)
	}
}

// TestMemberAccountAndRefRequiredAcrossBrokers checks that a roster entry's
// account and ref_required fields cross the wire to another Broker.
func TestMemberAccountAndRefRequiredAcrossBrokers(t *testing.T) {
	const name = "t1"

	a := wlNewEndpoint(t, fakeLinkFingerprint(1))
	b := wlNewEndpoint(t, fakeLinkFingerprint(2))

	alpha := testAgentID("aa0001")
	charlie := testAgentID("c10002")

	a.r.AgentChanged(alpha, Member{
		Name:        "worker",
		Ref:         "aa0001",
		Status:      "idle",
		Account:     "bob",
		RefRequired: true,
	})
	a.join(t, alpha, name)
	b.introduce(t, charlie, "charlie", "c10002")
	b.join(t, charlie, name)

	connect(a.l, b.l, []byte("salt"))
	flushAll(t, a.l, b.l)

	wlCheckMembers(t, "B.RemoteMembers(A)", b.r.RemoteMembers(a.l.self), []Member{{
		Name:        "worker",
		Ref:         "aa0001",
		Status:      "idle",
		Account:     "bob",
		RefRequired: true,
		ID:          string(alpha),
	}})

	a.l.clearSent(b.l.self)
	a.r.AgentChanged(alpha, Member{
		Name:    "worker",
		Ref:     "aa0001",
		Status:  "idle",
		Account: "bob",
	})
	flushAll(t, a.l, b.l)

	frames := a.l.sentFrames(b.l.self)
	if len(frames) != 1 || frames[0].Kind != topicpb.KindRosterDelta {
		t.Fatalf("A sent %d frames to B after the RefRequired flip, want one RosterDelta", len(frames))
	}
	wlCheckMembers(t, "B.RemoteMembers(A) after the flip", b.r.RemoteMembers(a.l.self), []Member{{
		Name:    "worker",
		Ref:     "aa0001",
		Status:  "idle",
		Account: "bob",
		ID:      string(alpha),
	}})
}

// TestAccountValidated checks that the account field is kept when legal and
// cleared otherwise, while the member entry survives.
func TestAccountValidated(t *testing.T) {
	p := fakeLinkFingerprint(2)
	salt := []byte("salt")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r, buf := newLinkRegistry(t, fl)
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa"}, "t1")

	fl.up(p, salt)
	flushAll(t, fl)
	d1 := digest(salt, p, "t1")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
	flushAll(t, fl)

	atLimit := strings.Repeat("b", MaxMemberNameBytes)
	tooLong := strings.Repeat("a", MaxMemberNameBytes+1)
	fl.inject(p, topicpb.KindRoster, &topicpb.Roster{Digest: d1[:], Members: []*topicpb.Member{
		{Name: "with-account", Ref: "bbbbbb", Id: wireID("bbbbbb"), Account: "bob"},
		{Name: "at-limit", Ref: "cccccc", Id: wireID("cccccc"), Account: atLimit},
		{Name: "empty-account", Ref: "dddddd", Id: wireID("dddddd")},
		{Name: "too-long", Ref: "eeeeee", Id: wireID("eeeeee"), Account: tooLong},
		{Name: "with-control", Ref: "ffffff", Id: wireID("ffffff"), Account: "bo\nb"},
		{Name: "with-space", Ref: "111111", Id: wireID("111111"), Account: "bo b"},
		{Name: "with-at", Ref: "222222", Id: wireID("222222"), Account: "a@b"},
	}})
	flushAll(t, fl)

	got := memberNames(r.RemoteMembers(p))
	slices.Sort(got)
	want := []string{"at-limit", "empty-account", "too-long", "with-account", "with-at", "with-control", "with-space"}
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("RemoteMembers names = %v, want %v", got, want)
	}
	for _, m := range r.RemoteMembers(p) {
		switch m.Name {
		case "with-account":
			if m.Account != "bob" {
				t.Fatalf("with-account.Account = %q, want bob", m.Account)
			}
		case "at-limit":
			if m.Account != atLimit {
				t.Fatalf("at-limit.Account = %q, want the %d-byte account", m.Account, MaxMemberNameBytes)
			}
		case "too-long", "with-control", "with-space", "with-at":
			if m.Account != "" {
				t.Fatalf("%s.Account = %q, want the illegal account cleared", m.Name, m.Account)
			}
		}
	}

	logs := buf.String()
	if strings.Contains(logs, "topic.member_dropped") {
		t.Fatalf("an illegal account dropped a member entry: %s", logs)
	}
	if strings.Contains(logs, tooLong) || strings.Contains(logs, atLimit) {
		t.Errorf("log leaks an account name: %s", logs)
	}
}
