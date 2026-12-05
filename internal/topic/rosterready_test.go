package topic

import (
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/internal/topic/topicpb"
)

func newReadyRegistry(t *testing.T, fl *fakeLink, retain bool) *Registry {
	t.Helper()
	r, _ := newReadyRegistryWithLog(t, fl, retain)
	return r
}

func newReadyRegistryWithLog(t *testing.T, fl *fakeLink, retain bool) (*Registry, *syncBuffer) {
	t.Helper()
	buf := &syncBuffer{}
	return New(fl, Options{
		Logger:       slog.New(slog.NewJSONHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug})),
		Self:         fl.self,
		RetainOnDown: retain,
	}), buf
}

func mustReadyOpen(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	if ch == nil {
		t.Fatalf("%s: RosterReady returned nil, want an open channel", what)
	}
	select {
	case <-ch:
		t.Fatalf("%s: channel is closed, want open", what)
	default:
	}
}

func mustReadyClosed(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	if ch == nil {
		t.Fatalf("%s: RosterReady returned nil, want a closed channel", what)
	}
	select {
	case <-ch:
	default:
		t.Fatalf("%s: channel is open, want closed", what)
	}
}

// TestRosterReadyNilWithoutLink checks that RosterReady is nil before a link is
// established and again after it goes down, and that the channel taken while the
// link was up is not closed by the teardown.
func TestRosterReadyNilWithoutLink(t *testing.T) {
	for _, retain := range []bool{false, true} {
		t.Run(fmt.Sprintf("retain=%v", retain), func(t *testing.T) {
			p := fakeLinkFingerprint(2)
			fl := newFakeLink(t, fakeLinkFingerprint(1))
			r := newReadyRegistry(t, fl, retain)

			if ch := r.RosterReady(p); ch != nil {
				t.Fatalf("RosterReady before the link came up = %v, want nil", ch)
			}

			fl.up(p, []byte("salt-1"))
			flushAll(t, fl)
			ch := r.RosterReady(p)
			mustReadyOpen(t, ch, "after the link came up")

			fl.down(p)
			flushAll(t, fl)
			if got := r.RosterReady(p); got != nil {
				t.Fatalf("RosterReady after the link went down = %v, want nil", got)
			}
			mustReadyOpen(t, ch, "the down link's channel after teardown")
		})
	}
}

// TestRosterReadyWaitsForDigestsAndRosters checks that the channel stays open
// until TopicDigests and a Roster for every topic in the intersection have
// arrived, then closes.
func TestRosterReadyWaitsForDigestsAndRosters(t *testing.T) {
	for _, retain := range []bool{false, true} {
		t.Run(fmt.Sprintf("retain=%v", retain), func(t *testing.T) {
			p := fakeLinkFingerprint(2)
			salt := []byte("salt-1")
			fl := newFakeLink(t, fakeLinkFingerprint(1))
			r := newReadyRegistry(t, fl, retain)
			seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1", "t2")

			fl.up(p, salt)
			flushAll(t, fl)
			ch := r.RosterReady(p)

			mustReadyOpen(t, ch, "before TopicDigests")

			d1 := digest(salt, p, "t1")
			d2 := digest(salt, p, "t2")
			fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1, d2}))
			flushAll(t, fl)
			mustReadyOpen(t, ch, "after TopicDigests but before any Roster")

			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1, Member{Name: "one", Ref: "bbbbbb"}))
			flushAll(t, fl)
			mustReadyOpen(t, ch, "after one topic's Roster")

			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d2, Member{Name: "two", Ref: "cccccc"}))
			flushAll(t, fl)
			mustReadyClosed(t, ch, "after every topic's Roster")
		})
	}
}

// TestRosterReadyDroppedRosterCounts checks that a Roster dropped for too many
// members, with its digest known, counts as arrived.
func TestRosterReadyDroppedRosterCounts(t *testing.T) {
	for _, retain := range []bool{false, true} {
		t.Run(fmt.Sprintf("retain=%v", retain), func(t *testing.T) {
			p := fakeLinkFingerprint(2)
			salt := []byte("salt-1")
			fl := newFakeLink(t, fakeLinkFingerprint(1))
			r := newReadyRegistry(t, fl, retain)
			seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1")

			fl.up(p, salt)
			flushAll(t, fl)
			ch := r.RosterReady(p)

			d1 := digest(salt, p, "t1")
			fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
			flushAll(t, fl)
			mustReadyOpen(t, ch, "after TopicDigests but before the dropped Roster")

			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1, testMemberList(maxInboundMembers+1)...))
			flushAll(t, fl)
			mustReadyClosed(t, ch, "after the Roster was dropped")
		})
	}
}

// TestRosterReadyEmptyIntersection checks that an empty intersection closes the
// channel on the first TopicDigests.
func TestRosterReadyEmptyIntersection(t *testing.T) {
	for _, retain := range []bool{false, true} {
		t.Run(fmt.Sprintf("retain=%v", retain), func(t *testing.T) {
			p := fakeLinkFingerprint(2)
			fl := newFakeLink(t, fakeLinkFingerprint(1))
			r := newReadyRegistry(t, fl, retain)
			seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1")

			fl.up(p, []byte("salt-1"))
			flushAll(t, fl)
			ch := r.RosterReady(p)
			mustReadyOpen(t, ch, "before TopicDigests")

			fl.inject(p, topicpb.KindTopicDigests, digestsMsg(nil))
			flushAll(t, fl)
			mustReadyClosed(t, ch, "after an empty intersection")
		})
	}
}

// TestRosterReadyLaterDigestsDelays checks that a topic entering the
// intersection through a later peer TopicDigests is waited for until its Roster
// arrives.
func TestRosterReadyLaterDigestsDelays(t *testing.T) {
	for _, retain := range []bool{false, true} {
		t.Run(fmt.Sprintf("retain=%v", retain), func(t *testing.T) {
			p := fakeLinkFingerprint(2)
			salt := []byte("salt-1")
			fl := newFakeLink(t, fakeLinkFingerprint(1))
			r := newReadyRegistry(t, fl, retain)
			seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1", "t2")

			fl.up(p, salt)
			flushAll(t, fl)
			ch := r.RosterReady(p)

			d1 := digest(salt, p, "t1")
			d2 := digest(salt, p, "t2")
			fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
			flushAll(t, fl)
			mustReadyOpen(t, ch, "after the first TopicDigests")

			fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1, d2}))
			flushAll(t, fl)
			mustReadyOpen(t, ch, "after a later TopicDigests added a topic")

			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1, Member{Name: "one", Ref: "bbbbbb"}))
			flushAll(t, fl)
			mustReadyOpen(t, ch, "after the first topic's Roster while the entered topic still lacks one")

			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d2, Member{Name: "two", Ref: "cccccc"}))
			flushAll(t, fl)
			mustReadyClosed(t, ch, "after the entered topic's Roster")
		})
	}
}

// TestRosterReadyLocalJoinDelays checks that a topic entering the intersection
// through a local join is waited for until its Roster arrives.
func TestRosterReadyLocalJoinDelays(t *testing.T) {
	for _, retain := range []bool{false, true} {
		t.Run(fmt.Sprintf("retain=%v", retain), func(t *testing.T) {
			p := fakeLinkFingerprint(2)
			salt := []byte("salt-1")
			fl := newFakeLink(t, fakeLinkFingerprint(1))
			r := newReadyRegistry(t, fl, retain)
			seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1")

			fl.up(p, salt)
			flushAll(t, fl)
			ch := r.RosterReady(p)

			d1 := digest(salt, p, "t1")
			d2 := digest(salt, p, "t2")
			fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1, d2}))
			flushAll(t, fl)
			mustReadyOpen(t, ch, "after TopicDigests")

			if err := r.Join("a", "t2"); err != nil {
				t.Fatalf("Join t2: %v", err)
			}
			mustReadyOpen(t, ch, "after the local join entered the intersection")

			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1, Member{Name: "one", Ref: "bbbbbb"}))
			flushAll(t, fl)
			mustReadyOpen(t, ch, "after the first topic's Roster while the joined topic still lacks one")

			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d2, Member{Name: "two", Ref: "cccccc"}))
			flushAll(t, fl)
			mustReadyClosed(t, ch, "after the joined topic's Roster")
		})
	}
}

// TestRosterReadyLocalLeaveStopsWaiting checks that a topic leaving the
// intersection no longer delays the channel.
func TestRosterReadyLocalLeaveStopsWaiting(t *testing.T) {
	for _, retain := range []bool{false, true} {
		t.Run(fmt.Sprintf("retain=%v", retain), func(t *testing.T) {
			p := fakeLinkFingerprint(2)
			salt := []byte("salt-1")
			fl := newFakeLink(t, fakeLinkFingerprint(1))
			r := newReadyRegistry(t, fl, retain)
			seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1", "t2")

			fl.up(p, salt)
			flushAll(t, fl)
			ch := r.RosterReady(p)

			d1 := digest(salt, p, "t1")
			d2 := digest(salt, p, "t2")
			fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1, d2}))
			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1, Member{Name: "one", Ref: "bbbbbb"}))
			flushAll(t, fl)
			mustReadyOpen(t, ch, "after one of two topics' Roster")

			if err := r.Leave("a", "t2"); err != nil {
				t.Fatalf("Leave t2: %v", err)
			}
			mustReadyClosed(t, ch, "after the unrostered topic left the intersection")
		})
	}
}

// TestRosterReadyStaysClosed checks that later frames and membership changes
// leave a closed channel closed.
func TestRosterReadyStaysClosed(t *testing.T) {
	for _, retain := range []bool{false, true} {
		t.Run(fmt.Sprintf("retain=%v", retain), func(t *testing.T) {
			p := fakeLinkFingerprint(2)
			salt := []byte("salt-1")
			fl := newFakeLink(t, fakeLinkFingerprint(1))
			r := newReadyRegistry(t, fl, retain)
			seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1", "t2")

			fl.up(p, salt)
			flushAll(t, fl)
			ch := r.RosterReady(p)

			d1 := digest(salt, p, "t1")
			d2 := digest(salt, p, "t2")
			fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1, Member{Name: "one", Ref: "bbbbbb"}))
			flushAll(t, fl)
			mustReadyClosed(t, ch, "after the intersection was fully rostered")

			fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1, d2}))
			flushAll(t, fl)
			mustReadyClosed(t, ch, "after a later TopicDigests added a topic")

			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d2, Member{Name: "two", Ref: "cccccc"}))
			flushAll(t, fl)
			mustReadyClosed(t, ch, "after a later Roster")

			if err := r.Leave("a", "t1"); err != nil {
				t.Fatalf("Leave t1: %v", err)
			}
			mustReadyClosed(t, ch, "after a local leave")

			if err := r.Join("a", "t1"); err != nil {
				t.Fatalf("Join t1: %v", err)
			}
			mustReadyClosed(t, ch, "after a local join")
		})
	}
}

// TestRosterReadyNewLinkHasItsOwnChannel checks that a later link's channel is a
// different one and that the down link's channel stays open.
func TestRosterReadyNewLinkHasItsOwnChannel(t *testing.T) {
	for _, retain := range []bool{false, true} {
		t.Run(fmt.Sprintf("retain=%v", retain), func(t *testing.T) {
			p := fakeLinkFingerprint(2)
			fl := newFakeLink(t, fakeLinkFingerprint(1))
			r := newReadyRegistry(t, fl, retain)
			seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1")

			fl.up(p, []byte("salt-1"))
			flushAll(t, fl)
			ch1 := r.RosterReady(p)
			mustReadyOpen(t, ch1, "the first link's channel")

			fl.down(p)
			flushAll(t, fl)

			salt2 := []byte("salt-2")
			fl.up(p, salt2)
			flushAll(t, fl)
			ch2 := r.RosterReady(p)
			mustReadyOpen(t, ch2, "the second link's channel")
			if ch1 == ch2 {
				t.Fatal("the second link returned the first link's channel")
			}

			d1 := digest(salt2, p, "t1")
			fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1, Member{Name: "one", Ref: "bbbbbb"}))
			flushAll(t, fl)
			mustReadyClosed(t, ch2, "the second link's channel after its exchange")
			mustReadyOpen(t, ch1, "the first link's channel after the second link closed")
		})
	}
}

// TestRosterReadySecondOnUpWithoutDown checks that a second establishment
// notification without a teardown starts a new link whose channel is its own.
func TestRosterReadySecondOnUpWithoutDown(t *testing.T) {
	for _, retain := range []bool{false, true} {
		t.Run(fmt.Sprintf("retain=%v", retain), func(t *testing.T) {
			p := fakeLinkFingerprint(2)
			salt1 := []byte("salt-1")
			salt2 := []byte("salt-2")
			fl := newFakeLink(t, fakeLinkFingerprint(1))
			r := newReadyRegistry(t, fl, retain)
			seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1")

			fl.up(p, salt1)
			flushAll(t, fl)
			ch1 := r.RosterReady(p)
			d1 := digest(salt1, p, "t1")
			fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1, Member{Name: "one", Ref: "bbbbbb"}))
			flushAll(t, fl)
			mustReadyClosed(t, ch1, "the first link's channel")

			fl.up(p, salt2)
			flushAll(t, fl)
			ch2 := r.RosterReady(p)
			mustReadyOpen(t, ch2, "the second link's channel")
			if ch1 == ch2 {
				t.Fatal("the second establishment returned the first link's channel")
			}
			mustReadyClosed(t, ch1, "the first link's channel after the second establishment")

			d1b := digest(salt2, p, "t1")
			fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1b}))
			flushAll(t, fl)
			mustReadyOpen(t, ch2, "the second link's channel before its Roster")
			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1b, Member{Name: "two", Ref: "cccccc"}))
			flushAll(t, fl)
			mustReadyClosed(t, ch2, "the second link's channel after its exchange")
		})
	}
}

// TestRosterReadySecondOnUpBeforeExchange checks that an establishment
// notification that arrives while the first link's channel is still open leaves
// that channel open: it belongs to the link that is already gone.
func TestRosterReadySecondOnUpBeforeExchange(t *testing.T) {
	for _, retain := range []bool{false, true} {
		t.Run(fmt.Sprintf("retain=%v", retain), func(t *testing.T) {
			p := fakeLinkFingerprint(2)
			fl := newFakeLink(t, fakeLinkFingerprint(1))
			r := newReadyRegistry(t, fl, retain)
			seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1")

			fl.up(p, []byte("salt-1"))
			flushAll(t, fl)
			ch1 := r.RosterReady(p)
			mustReadyOpen(t, ch1, "the first link's channel before its exchange")

			fl.up(p, []byte("salt-2"))
			flushAll(t, fl)
			ch2 := r.RosterReady(p)
			if ch1 == ch2 {
				t.Fatal("the second establishment returned the first link's channel")
			}
			mustReadyOpen(t, ch1, "the first link's channel after the second establishment")
			mustReadyOpen(t, ch2, "the second link's channel")
		})
	}
}

// TestRosterReadyDroppedDigestsStaysOpen checks that a TopicDigests frame
// dropped before it is accepted leaves the link's channel open for a later one.
func TestRosterReadyDroppedDigestsStaysOpen(t *testing.T) {
	cases := []struct {
		name   string
		inject func(fl *fakeLink, p link.Fingerprint)
	}{
		{"decode", func(fl *fakeLink, p link.Fingerprint) {
			injectRaw(fl, p, uint32(topicpb.KindTopicDigests), []byte{0xff})
		}},
		{"too_many_digests", func(fl *fakeLink, p link.Fingerprint) {
			fl.inject(p, topicpb.KindTopicDigests, digestsMsg(make([][32]byte, maxInboundDigests+1)))
		}},
		{"digest_length", func(fl *fakeLink, p link.Fingerprint) {
			fl.inject(p, topicpb.KindTopicDigests, &topicpb.TopicDigests{Digests: [][]byte{make([]byte, 31)}})
		}},
	}
	for _, tc := range cases {
		for _, retain := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/retain=%v", tc.name, retain), func(t *testing.T) {
				p := fakeLinkFingerprint(2)
				salt := []byte("salt-1")
				fl := newFakeLink(t, fakeLinkFingerprint(1))
				r := newReadyRegistry(t, fl, retain)
				seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1")

				fl.up(p, salt)
				flushAll(t, fl)
				ch := r.RosterReady(p)
				mustReadyOpen(t, ch, "before a dropped TopicDigests")

				tc.inject(fl, p)
				flushAll(t, fl)
				mustReadyOpen(t, ch, "after a dropped TopicDigests")

				d1 := digest(salt, p, "t1")
				fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
				fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1, Member{Name: "one", Ref: "bbbbbb"}))
				flushAll(t, fl)
				mustReadyClosed(t, ch, "after a later valid TopicDigests and its Roster")
			})
		}
	}
}

// TestRosterReadyPeerRosterFullDropped checks that a Roster dropped for the
// peer-wide cap counts as arrived for the channel; while retention is on it
// also deletes that topic's retained entries.
func TestRosterReadyPeerRosterFullDropped(t *testing.T) {
	for _, retain := range []bool{false, true} {
		t.Run(fmt.Sprintf("retain=%v", retain), func(t *testing.T) {
			p := fakeLinkFingerprint(2)
			s1 := []byte("salt-1")
			s2 := []byte("salt-2")
			fl := newFakeLink(t, fakeLinkFingerprint(1))
			r, buf := newReadyRegistryWithLog(t, fl, retain)
			topics := []string{"t1", "t2", "t3", "t4", "t5"}
			seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, topics...)

			fl.up(p, s1)
			flushAll(t, fl)
			d5 := digest(s1, p, "t5")
			fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d5}))
			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d5, Member{Name: "kept", Ref: "eeeeee"}))
			flushAll(t, fl)

			fl.down(p)
			flushAll(t, fl)
			fl.up(p, s2)
			flushAll(t, fl)
			ch := r.RosterReady(p)
			mustReadyOpen(t, ch, "before TopicDigests")

			digests2 := make([][32]byte, len(topics))
			for i := range topics {
				digests2[i] = digest(s2, p, topics[i])
			}
			fl.inject(p, topicpb.KindTopicDigests, digestsMsg(digests2))
			flushAll(t, fl)
			if retain {
				retainMustVisible(t, r, "a", retainRef(p, "eeeeee"), "t5")
			}

			for i := 0; i < 3; i++ {
				fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, digests2[i], retainMemberListFrom(i*maxInboundMembers, maxInboundMembers)...))
				flushAll(t, fl)
			}
			// Two more entries leave room for the retained topic and still push
			// the next Roster over the peer-wide cap.
			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, digests2[3], retainMemberListFrom(3*maxInboundMembers, 2)...))
			flushAll(t, fl)
			mustReadyOpen(t, ch, "before the dropped Roster")
			if retain {
				retainMustVisible(t, r, "a", retainRef(p, "eeeeee"), "t5")
			}

			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, digests2[4], retainMemberListFrom(4*maxInboundMembers, maxInboundMembers)...))
			flushAll(t, fl)

			mustReadyClosed(t, ch, "after the Roster dropped by the peer-wide cap")
			if retain {
				retainMustNotVisible(t, r, "a", retainRef(p, "eeeeee"))
				r.mu.RLock()
				_, kept := r.retained[p]["t5"]
				r.mu.RUnlock()
				if kept {
					t.Fatal("the retained entries of t5 were not deleted with the dropped Roster")
				}
			}
			if logs := buf.String(); !strings.Contains(logs, `"reason":"peer_roster_full"`) {
				t.Fatalf("log has no reason=peer_roster_full: %s", logs)
			}
		})
	}
}

// TestRosterReadyDigestLeaveDropsRostered checks that a digest leaving the
// intersection loses its arrived mark, so re-entering it waits for a new
// Roster.
func TestRosterReadyDigestLeaveDropsRostered(t *testing.T) {
	for _, retain := range []bool{false, true} {
		t.Run(fmt.Sprintf("retain=%v", retain), func(t *testing.T) {
			p := fakeLinkFingerprint(2)
			salt := []byte("salt-1")
			fl := newFakeLink(t, fakeLinkFingerprint(1))
			r := newReadyRegistry(t, fl, retain)
			seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1", "t2")

			fl.up(p, salt)
			flushAll(t, fl)
			ch := r.RosterReady(p)

			d1 := digest(salt, p, "t1")
			d2 := digest(salt, p, "t2")
			fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1, d2}))
			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d2, Member{Name: "two", Ref: "cccccc"}))
			flushAll(t, fl)
			mustReadyOpen(t, ch, "after one topic's Roster while the other lacks one")

			fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
			flushAll(t, fl)

			fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1, d2}))
			flushAll(t, fl)
			mustReadyOpen(t, ch, "after the topic re-entered without a new Roster")

			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1, Member{Name: "one", Ref: "bbbbbb"}))
			flushAll(t, fl)
			mustReadyOpen(t, ch, "after the other topic's Roster while the re-entered one lacks a new one")

			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d2, Member{Name: "two", Ref: "dddddd"}))
			flushAll(t, fl)
			mustReadyClosed(t, ch, "after the re-entered topic's new Roster")
		})
	}
}
