package broker

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/testkit/linktest"
	"github.com/wangzw/peers/internal/topic"
)

func newAssemblerLink(t *testing.T) *link.Link {
	t.Helper()
	lk, err := link.New(link.Options{
		Peers:    new(pairing.Pairing),
		Settings: link.ConfigSettings(),
		Clock:    link.RealClock(),
	})
	if err != nil {
		t.Fatalf("link.New: %v", err)
	}
	t.Cleanup(lk.Close)
	return lk
}

// TestTopicAssemblerNeedsLink checks that Assemble without a link fails and
// installs no topic table.
func TestTopicAssemblerNeedsLink(t *testing.T) {
	deps := &Deps{}
	_, err := (topicAssembler{}).Assemble(context.Background(), nil, deps, &Assembly{})
	if err == nil || !strings.Contains(err.Error(), "pairing and link") {
		t.Fatalf("Assemble without a link = %v, want an error naming the pairing and link assembler", err)
	}
	if deps.Topics != nil {
		t.Fatal("Assemble without a link installed Deps.Topics")
	}
}

// TestTopicAssemblerNeedsPairing checks that Assemble without a pairing fails
// and installs no topic table.
func TestTopicAssemblerNeedsPairing(t *testing.T) {
	lk := newAssemblerLink(t)
	cfg := newFakeConfig(t.TempDir())
	deps := &Deps{Config: cfg}

	_, err := (topicAssembler{}).Assemble(context.Background(), cfg, deps, &Assembly{Link: lk})
	if err == nil || !strings.Contains(err.Error(), "pairing and link") {
		t.Fatalf("Assemble without a pairing = %v, want an error naming the pairing and link assembler", err)
	}
	if deps.Topics != nil {
		t.Fatal("Assemble without a pairing installed Deps.Topics")
	}
}

// TestTopicAssemblerFillsTopics checks that Assemble installs a table that
// accepts joins.
func TestTopicAssemblerFillsTopics(t *testing.T) {
	lk := newAssemblerLink(t)
	cfg := newFakeConfig(t.TempDir())
	deps := &Deps{Config: cfg}
	asm := &Assembly{Link: lk}

	a := topicAssembler{self: link.Fingerprint{1}}
	if _, err := a.Assemble(context.Background(), cfg, deps, asm); err != nil {
		t.Fatalf("Assemble: %v", err)
	}
	if deps.Topics == nil {
		t.Fatal("Assemble left Deps.Topics nil")
	}

	deps.Topics.AgentChanged("ag1", Member{Name: "worker", Ref: "ref1", Status: "idle"})
	if err := deps.Topics.Join("ag1", "t1"); err != nil {
		t.Fatalf("Join through the assembled table: %v", err)
	}
	if got := deps.Topics.TopicsOf("ag1"); len(got) != 1 || got[0] != "t1" {
		t.Fatalf("TopicsOf(ag1) = %v, want [t1]", got)
	}
}

// TestTopicAssemblerSelfIsPairingFingerprint checks that the registry uses the
// pairing fingerprint when no override is set.
func TestTopicAssemblerSelfIsPairingFingerprint(t *testing.T) {
	asm := &Assembly{Pairing: new(pairing.Pairing)}

	got, err := (topicAssembler{}).selfFingerprint(asm)
	if err != nil {
		t.Fatalf("selfFingerprint: %v", err)
	}
	if want := asm.Pairing.Fingerprint(); got != want {
		t.Fatalf("selfFingerprint = %x, want the pairing fingerprint %x", got, want)
	}

	// A zero Self panics in topic.New, so a successful Assemble proves the
	// value was used.
	want := link.Fingerprint{0x5a}
	a := topicAssembler{pairingFingerprint: func(*pairing.Pairing) link.Fingerprint { return want }}
	if resolved, err := a.selfFingerprint(asm); err != nil || resolved != want {
		t.Fatalf("selfFingerprint = %x, %v, want %x", resolved, err, want)
	}

	lk := newAssemblerLink(t)
	cfg := newFakeConfig(t.TempDir())
	deps := &Deps{Config: cfg}
	if _, err := a.Assemble(context.Background(), cfg, deps, &Assembly{Pairing: asm.Pairing, Link: lk}); err != nil {
		t.Fatalf("Assemble with a pairing fingerprint: %v", err)
	}
	if deps.Topics == nil {
		t.Fatal("Assemble left Deps.Topics nil")
	}
}

// TestDefaultAssemblersOrder checks that the pairing and link assembler runs
// before the relay client, which runs before the topic assembler.
func TestDefaultAssemblersOrder(t *testing.T) {
	as := DefaultAssemblers()
	if len(as) < 3 {
		t.Fatalf("DefaultAssemblers has %d entries, want at least 3", len(as))
	}
	if got := as[0].Name(); got != "pairing and link" {
		t.Fatalf("first assembler = %q, want %q", got, "pairing and link")
	}
	if got := as[1].Name(); got != "relay client" {
		t.Fatalf("second assembler = %q, want %q", got, "relay client")
	}
	if got := as[2].Name(); got != "topic" {
		t.Fatalf("third assembler = %q, want %q", got, "topic")
	}
}

// TestTopicAssemblerRetainsRosterOnDown checks that the assembler turns on the
// topic registry's RetainOnDown, so a peer's agents stay visible across a link
// drop instead of vanishing the moment the link goes down.
func TestTopicAssemblerRetainsRosterOnDown(t *testing.T) {
	ours, remote, oursPeers, remotePeers := newWireLinkPair(t)
	if err := remote.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("Listen: %v", err)
	}
	linktest.Introduce(oursPeers, remotePeers, "ours", "remote", remote.Addr().String())

	cfg := newFakeConfig(t.TempDir())
	deps := &Deps{Config: cfg}
	a := topicAssembler{self: oursPeers.Fingerprint()}
	if _, err := a.Assemble(context.Background(), cfg, deps, &Assembly{Link: ours}); err != nil {
		t.Fatalf("Assemble: %v", err)
	}
	remoteReg := topic.New(remote, topic.Options{Logger: quietLogger(), Self: remotePeers.Fingerprint()})

	ourID := AgentID("1a2b3c" + strings.Repeat("0", 58))
	remoteID := topic.AgentID("2b3c4d" + strings.Repeat("0", 58))
	deps.Topics.AgentChanged(ourID, Member{Name: "ours-agent", Ref: "1a2b3c", Status: "idle"})
	if err := deps.Topics.Join(ourID, "t1"); err != nil {
		t.Fatalf("Join(ours-agent, t1): %v", err)
	}
	remoteReg.AgentChanged(remoteID, topic.Member{Name: "remote-agent", Ref: "2b3c4d", Status: "idle"})
	if err := remoteReg.Join(remoteID, "t1"); err != nil {
		t.Fatalf("remote Join: %v", err)
	}

	// Subscribe after the registry so this callback runs after its onDown, which
	// makes the assertion below observe the registry's own handling of the drop.
	remoteFP := remotePeers.Fingerprint()
	down := make(chan struct{}, 1)
	ours.Subscribe(func(peerID, []byte) {}, func(p peerID) {
		if p == remoteFP {
			select {
			case down <- struct{}{}:
			default:
			}
		}
	})

	ours.Start()
	remote.Start()
	waitForReg(t, "the peer's roster", func() bool {
		return len(deps.Topics.RemoteMembers(remoteFP)) > 0
	})

	// Close the peer's link, not ours: Close stops the local notifier, which
	// discards every event it has not delivered yet, so a down event posted
	// while ours shuts down arrives only when the notifier happens to win the
	// race. The peer closing ends the connection while ours keeps running, so
	// the down callback is delivered before this test waits for it.
	remote.Close()
	select {
	case <-down:
	case <-time.After(eventTimeout):
		t.Fatal("the link down event did not arrive")
	}

	// The registry's onDown ran before this test's callback; with RetainOnDown
	// set the peer's roster must still be visible.
	if got := deps.Topics.RemoteMembers(remoteFP); len(got) == 0 {
		t.Fatal("the peer's roster was dropped on link-down; the Broker must retain it across the grace period")
	}
}
