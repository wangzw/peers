package broker

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

const (
	offerTestA = AgentID("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	offerTestB = AgentID("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
	offerTestC = AgentID("cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc")
)

type offerTableFixture struct {
	t     *testing.T
	table *offerTable
	now   time.Time
	logs  *bytes.Buffer
}

func newOfferTableFixture(t *testing.T) *offerTableFixture {
	t.Helper()
	f := &offerTableFixture{
		t:    t,
		now:  time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC),
		logs: &bytes.Buffer{},
	}
	logger := slog.New(slog.NewJSONHandler(f.logs, &slog.HandlerOptions{Level: slog.LevelInfo}))
	f.table = newOfferTable(
		func() time.Time { return f.now },
		func() time.Duration { return 5 * time.Minute },
		func() time.Duration { return 30 * time.Minute },
		logger,
		func(offerSide) string { return "direct" },
	)
	return f
}

func (f *offerTableFixture) advance(d time.Duration) { f.now = f.now.Add(d) }

// localEntry builds an entry of a local transfer for one direction.
func (f *offerTableFixture) localEntry(offerID string, dir offerDir, local, paired AgentID) offerEntry {
	sender := string(offerTestA)
	if dir == incoming {
		sender = string(offerTestA)
	}
	var localTarget AgentID
	if dir == outgoing {
		localTarget = paired
	}
	return offerEntry{
		key:          offerKey{side: localOfferSide, sender: sender, offerID: offerID, dir: dir},
		local:        local,
		localAddress: string(local) + " [aaaaaa]@" + testFingerprint,
		accountKey:   1,
		other:        string(paired) + " [bbbbbb]@" + testFingerprint,
		delivery:     "inline",
		size:         100,
		state:        offerStateOffered,
		offeredAt:    f.now,
		offersUntil:  f.now.Add(30 * time.Minute),
		localTarget:  localTarget,
		pairedLocal:  paired,
	}
}

// peerEntry builds an incoming entry from a peer's offer.
func (f *offerTableFixture) peerEntry(offerID, sender string) offerEntry {
	return offerEntry{
		key:          offerKey{side: offerSide(testFingerprint), sender: sender, offerID: offerID, dir: incoming},
		local:        offerTestB,
		localAddress: string(offerTestB) + " [bbbbbb]@" + testFingerprint,
		accountKey:   2,
		other:        "peer [cccccc]@ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
		delivery:     "inline",
		size:         100,
		state:        offerStateOffered,
		offeredAt:    f.now,
		offersUntil:  f.now.Add(30 * time.Minute),
	}
}

func declineReasonMsg(offerID, reason string) *localpb.FileMessage {
	return &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Decline{Decline: &localpb.FileDecline{Reason: reason}}}
}

func declineMsg(offerID string) *localpb.FileMessage {
	return declineReasonMsg(offerID, "declined")
}

func acceptMsg(offerID string) *localpb.FileMessage {
	return &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: make([]byte, 32)}}}
}

func resultMsg(offerID, outcome, reason string) *localpb.FileMessage {
	return &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Result{Result: &localpb.FileResult{Outcome: outcome, Reason: reason}}}
}

// TestOfferTableRejectsReusedID checks that an open offer id and one ended 50
// minutes before are both refused, and that the tombstone expires after an hour.
func TestOfferTableRejectsReusedID(t *testing.T) {
	f := newOfferTableFixture(t)
	id := "11111111-2222-4333-8444-555555555555"
	e := f.peerEntry(id, "peer [cccccc]@ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff")
	if err := f.table.admit(e, f.now); err != nil {
		t.Fatalf("first admit: %v", err)
	}
	e2 := f.peerEntry(id, "peer [cccccc]@ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff")
	if err := f.table.admit(e2, f.now); err == nil {
		t.Fatal("reuse of an open id was admitted")
	}

	// End the offer with a decline and check reuse 50 minutes later.
	if _, err := f.table.apply(e.key, declineMsg(id), incoming, f.now); err != nil {
		t.Fatalf("decline: %v", err)
	}
	f.advance(50 * time.Minute)
	if err := f.table.admit(f.peerEntry(id, "peer [cccccc]@ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"), f.now); err == nil {
		t.Fatal("reuse of an id ended 50 minutes before was admitted")
	}
	f.advance(11 * time.Minute) // 61 minutes after the end
	if err := f.table.admit(f.peerEntry(id, "peer [cccccc]@ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"), f.now); err != nil {
		t.Fatalf("admit after the tombstone expired: %v", err)
	}
}

// TestOfferTableTargetLocalRejectsAnyPeer checks REQ-file-transfer-101: an offer
// id one receiving agent holds is refused whichever peer or agent it comes from.
func TestOfferTableTargetLocalRejectsAnyPeer(t *testing.T) {
	f := newOfferTableFixture(t)
	id := "11111111-2222-4333-8444-555555555555"
	if err := f.table.admit(f.peerEntry(id, "peer-a [cccccc]@a"), f.now); err != nil {
		t.Fatalf("first admit: %v", err)
	}
	other := f.peerEntry(id, "peer-b [dddddd]@b")
	other.key.side = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"
	other.key.sender = "peer-b [dddddd]"
	if err := f.table.admit(other, f.now); err == nil {
		t.Fatal("a second peer reused the receiving agent's id")
	}
	// An outgoing offer to the same local agent from another local agent is also
	// refused.
	out := f.localEntry(id, outgoing, offerTestC, offerTestB)
	out.key.sender = string(offerTestC)
	if err := f.table.admit(out, f.now); err == nil {
		t.Fatal("an outgoing offer reused the target agent's id")
	}
}

func TestOfferTableApplyState(t *testing.T) {
	f := newOfferTableFixture(t)
	id := "11111111-2222-4333-8444-555555555555"
	e := f.peerEntry(id, "peer [cccccc]@ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff")
	if err := f.table.admit(e, f.now); err != nil {
		t.Fatalf("admit: %v", err)
	}
	if _, err := f.table.apply(e.key, acceptMsg(id), incoming, f.now); err != nil {
		t.Fatalf("accept: %v", err)
	}
	if _, err := f.table.apply(e.key, acceptMsg(id), incoming, f.now); err == nil {
		t.Fatal("a second accept was applied")
	}
	wrong := &localpb.FileMessage{OfferId: id, Kind: &localpb.FileMessage_Content{Content: &localpb.FileContent{Token: make([]byte, 32), Raw: []byte("x")}}}
	if _, err := f.table.apply(e.key, wrong, incoming, f.now); err == nil {
		t.Fatal("content of the wrong size was applied")
	}
	right := &localpb.FileMessage{OfferId: id, Kind: &localpb.FileMessage_Content{Content: &localpb.FileContent{Token: make([]byte, 32), Raw: make([]byte, 100)}}}
	if _, err := f.table.apply(e.key, right, incoming, f.now); err != nil {
		t.Fatalf("content: %v", err)
	}
	if _, err := f.table.apply(e.key, resultMsg(id, "completed", ""), incoming, f.now); err != nil {
		t.Fatalf("result: %v", err)
	}
	if _, ok := f.table.entryFor(offerTestB, id); ok {
		t.Fatal("the entry survived its result")
	}
	if _, err := f.table.apply(e.key, declineMsg(id), incoming, f.now); err == nil {
		t.Fatal("a message for an ended offer was applied")
	}
}

// TestOfferTableExpiry checks the expiry clocks: the offer lifetime while
// offered, and once accepted the resume window and the total lifetime.
func TestOfferTableExpiry(t *testing.T) {
	f := newOfferTableFixture(t)
	id := "11111111-2222-4333-8444-555555555555"
	e := f.peerEntry(id, "peer [cccccc]@ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff")
	if err := f.table.admit(e, f.now); err != nil {
		t.Fatalf("admit: %v", err)
	}
	f.advance(30*time.Minute + 30*time.Second + time.Second)
	if _, ok := f.table.entryFor(offerTestB, id); ok {
		t.Fatal("the offered entry outlived its lifetime and expiring period")
	}
	if len(f.table.tombstones) != 1 {
		t.Fatalf("expiry left %d tombstones, want 1", len(f.table.tombstones))
	}

	// Accepted: the resume window after the accept ends it until a token-presenting
	// record reaches the Broker, and the resume window after that record ends it
	// then. Both accepted cases here end by that progress bound, not by the total
	// bound, which is much later at the default bandwidth.
	f = newOfferTableFixture(t)
	e = f.peerEntry(id, "peer [cccccc]@ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff")
	e.size = 65536 * 600 // ten minutes at 64 KiB per second
	if err := f.table.admit(e, f.now); err != nil {
		t.Fatalf("admit: %v", err)
	}
	if _, err := f.table.apply(e.key, acceptMsg(id), incoming, f.now); err != nil {
		t.Fatalf("accept: %v", err)
	}
	f.advance(4 * time.Minute)
	if _, ok := f.table.entryFor(offerTestB, id); !ok {
		t.Fatal("the entry expired inside the resume window")
	}
	if err := f.table.passedToReceiver(e.key, nil, f.now); err != nil {
		t.Fatalf("passedToReceiver: %v", err)
	}
	f.advance(6*time.Minute + time.Second)
	if _, ok := f.table.entryFor(offerTestB, id); ok {
		t.Fatal("the entry outlived the resume window after its last record")
	}

	// A record that arrives after the progress bound ends the entry at once.
	f = newOfferTableFixture(t)
	e = f.peerEntry(id, "peer [cccccc]@ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff")
	e.size = 65536 * 10 // ten seconds at 64 KiB per second
	if err := f.table.admit(e, f.now); err != nil {
		t.Fatalf("admit: %v", err)
	}
	if _, err := f.table.apply(e.key, acceptMsg(id), incoming, f.now); err != nil {
		t.Fatalf("accept: %v", err)
	}
	f.advance(5 * time.Minute)
	if err := f.table.passedToReceiver(e.key, nil, f.now); err == nil {
		t.Fatal("a record past the progress bound did not end the entry")
	}
	if _, ok := f.table.entryFor(offerTestB, id); ok {
		t.Fatal("the entry survived a record past its progress bound")
	}
}

// TestOfferTableEndAgent checks that an agent's registration end ends its
// entries, that a local transfer's paired entry ends with it, and that a local
// transfer logs one line.
func TestOfferTableEndAgent(t *testing.T) {
	f := newOfferTableFixture(t)
	id := "11111111-2222-4333-8444-555555555555"
	out := f.localEntry(id, outgoing, offerTestA, offerTestB)
	in := f.localEntry(id, incoming, offerTestB, offerTestA)
	in.key.dir = incoming
	in.pairedLocal = offerTestA
	if err := f.table.admit(out, f.now); err != nil {
		t.Fatalf("admit outgoing: %v", err)
	}
	if err := f.table.admit(in, f.now); err != nil {
		t.Fatalf("admit incoming: %v", err)
	}
	f.table.endAgent(offerTestB, f.now)
	if _, ok := f.table.entryFor(offerTestB, id); ok {
		t.Fatal("the incoming entry survived endAgent")
	}
	if _, ok := f.table.entryFor(offerTestA, id); ok {
		t.Fatal("the paired outgoing entry survived endAgent")
	}
	if got := bytes.Count(f.logs.Bytes(), []byte(EvFileTransferFinished)); got != 1 {
		t.Fatalf("a local transfer wrote %d run log lines, want 1", got)
	}
}

// TestOfferTableConcurrentAdmit checks that one id admitted concurrently is
// admitted once.
func TestOfferTableConcurrentAdmit(t *testing.T) {
	f := newOfferTableFixture(t)
	id := "11111111-2222-4333-8444-555555555555"
	const n = 16
	var wg sync.WaitGroup
	var mu sync.Mutex
	admitted := 0
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			e := f.peerEntry(id, "peer [cccccc]@ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff")
			if err := f.table.admit(e, f.now); err == nil {
				mu.Lock()
				admitted++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if admitted != 1 {
		t.Fatalf("concurrent admit of one id admitted %d, want 1", admitted)
	}
}

// TestOfferTableTombstoneCaps checks that the caps drop the oldest tombstone
// first.
func TestOfferTableTombstoneCaps(t *testing.T) {
	oldSide, oldTotal := maxTombstonesPerSide, maxTombstones
	maxTombstonesPerSide, maxTombstones = 3, 5
	defer func() { maxTombstonesPerSide, maxTombstones = oldSide, oldTotal }()

	f := newOfferTableFixture(t)
	sender := "peer [cccccc]@ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
	ids := []string{
		"11111111-2222-4333-8444-555555555551",
		"11111111-2222-4333-8444-555555555552",
		"11111111-2222-4333-8444-555555555553",
		"11111111-2222-4333-8444-555555555554",
		"11111111-2222-4333-8444-555555555555",
	}
	for _, id := range ids {
		e := f.peerEntry(id, sender)
		if err := f.table.admit(e, f.now); err != nil {
			t.Fatalf("admit %s: %v", id, err)
		}
		if _, err := f.table.apply(e.key, declineMsg(id), incoming, f.now); err != nil {
			t.Fatalf("end %s: %v", id, err)
		}
	}
	if len(f.table.tombstones) != 3 {
		t.Fatalf("held %d tombstones, want 3", len(f.table.tombstones))
	}
	// The first two are dropped; the oldest dropped first, so the third remains.
	if err := f.table.admit(f.peerEntry(ids[0], sender), f.now); err != nil {
		t.Fatalf("the oldest tombstone was not dropped: %v", err)
	}
	if err := f.table.admit(f.peerEntry(ids[4], sender), f.now); err == nil {
		t.Fatal("the newest tombstone was dropped before the oldest")
	}
}

// TestOfferTableRestoredTombstoneLeavesTheCap checks that a tombstone a revoke
// drops no longer counts toward its side's cap, so a later end drops a live
// tombstone instead.
func TestOfferTableRestoredTombstoneLeavesTheCap(t *testing.T) {
	oldSide, oldTotal := maxTombstonesPerSide, maxTombstones
	maxTombstonesPerSide, maxTombstones = 2, 100
	defer func() { maxTombstonesPerSide, maxTombstones = oldSide, oldTotal }()

	f := newOfferTableFixture(t)
	sender := "peer [cccccc]@ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
	restored := "11111111-2222-4333-8444-555555555551"
	e := f.peerEntry(restored, sender)
	if err := f.table.admit(e, f.now); err != nil {
		t.Fatalf("admit: %v", err)
	}
	msgID := "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6b"
	pre, paired, _, failed := f.table.prepareAnswer(offerTestB, restored, e.other, declineMsg(restored), true, msgID, f.now)
	if failed != "" {
		t.Fatalf("prepareAnswer failed %q", failed)
	}
	f.table.revoke(pre, paired, msgID, "decline")
	if _, ok := f.table.entryFor(offerTestB, restored); !ok {
		t.Fatal("revoke did not restore the entry")
	}

	for i := 0; i < 3; i++ {
		id := fmt.Sprintf("11111111-2222-4333-8444-%012x", 0x200+i)
		e := f.peerEntry(id, sender)
		if err := f.table.admit(e, f.now); err != nil {
			t.Fatalf("admit %s: %v", id, err)
		}
		if _, err := f.table.apply(e.key, declineMsg(id), incoming, f.now); err != nil {
			t.Fatalf("end %s: %v", id, err)
		}
	}
	if len(f.table.tombstones) != 2 {
		t.Fatalf("held %d tombstones for the side, want the cap 2", len(f.table.tombstones))
	}
}

// BenchmarkOfferTablePruneTombstones measures one prune of n tombstones of one
// side against a side cap of n/2, so the prune drops half of them.
func BenchmarkOfferTablePruneTombstones(b *testing.B) {
	for _, n := range []int{1000, 8000, 64000} {
		b.Run(fmt.Sprintf("%d", n), func(b *testing.B) {
			oldSide, oldTotal := maxTombstonesPerSide, maxTombstones
			maxTombstonesPerSide, maxTombstones = n/2, 2*n
			defer func() { maxTombstonesPerSide, maxTombstones = oldSide, oldTotal }()
			now := time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				t := benchmarkTombstoneTable(n, now)
				b.StartTimer()
				t.pruneTombstonesLocked(now)
			}
		})
	}
}

// benchmarkTombstoneTable fills a table with n live tombstones of one side and
// one agent, the shape the caps walk, without pruning while it fills.
func benchmarkTombstoneTable(n int, now time.Time) *offerTable {
	t := newOfferTable(func() time.Time { return now }, nil, nil, nil, nil)
	t.tombOrder = make([]*offerTombstone, 0, n)
	for i := 0; i < n; i++ {
		key := offerKey{side: localOfferSide, sender: string(offerTestB), offerID: fmt.Sprintf("%032x", i), dir: incoming}
		tomb := &offerTombstone{key: key, offerID: key.offerID, local: offerTestB, other: "peer", messageID: "m", expires: now.Add(time.Hour)}
		t.tombstones[key] = tomb
		t.tombOrder = append(t.tombOrder, tomb)
		t.tombBySide[key.side]++
		rec := &offerRecord{tomb: tomb}
		t.linkLocalLocked(offerTestB, key.offerID, rec)
		t.linkSideLocked(key.side, key.offerID, rec)
	}
	return t
}

// TestOfferTableAcceptedFor checks the lookup other units use.
func TestOfferTableAcceptedFor(t *testing.T) {
	f := newOfferTableFixture(t)
	id := "11111111-2222-4333-8444-555555555555"
	e := f.peerEntry(id, "peer [cccccc]@ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff")
	if err := f.table.admit(e, f.now); err != nil {
		t.Fatalf("admit: %v", err)
	}
	if _, ok := f.table.acceptedFor(offerTestB, e.other, id); ok {
		t.Fatal("an offered entry was returned as accepted")
	}
	if _, err := f.table.apply(e.key, acceptMsg(id), incoming, f.now); err != nil {
		t.Fatalf("accept: %v", err)
	}
	if got, ok := f.table.acceptedFor(offerTestB, e.other, id); !ok || got.key != e.key {
		t.Fatalf("acceptedFor = %v, %v", got, ok)
	}
	if _, ok := f.table.acceptedFor(offerTestB, "someone else", id); ok {
		t.Fatal("acceptedFor matched another agent")
	}
}

// TestOfferTableClaimReport checks that a report is claimed once per offer and
// kind, only for an accepted incoming entry of that agent.
func TestOfferTableClaimReport(t *testing.T) {
	f := newOfferTableFixture(t)
	id := "11111111-2222-4333-8444-555555555555"
	e := f.peerEntry(id, "peer [cccccc]@ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff")
	if err := f.table.admit(e, f.now); err != nil {
		t.Fatalf("admit: %v", err)
	}
	if _, ok := f.table.claimReport(offerTestB, id, "file_token_rejected"); ok {
		t.Fatal("an offered entry's report was claimed")
	}
	if _, err := f.table.apply(e.key, acceptMsg(id), incoming, f.now); err != nil {
		t.Fatalf("accept: %v", err)
	}

	if got, ok := f.table.claimReport(offerTestB, id, "file_token_rejected"); !ok || got.key != e.key {
		t.Fatalf("first claim = %v, %v, want the accepted entry", got, ok)
	}
	if _, ok := f.table.claimReport(offerTestB, id, "file_token_rejected"); ok {
		t.Fatal("the same kind was claimed twice for one offer")
	}
	if _, ok := f.table.claimReport(offerTestB, id, "file_content_mismatch"); !ok {
		t.Fatal("a second kind was refused for the same offer")
	}
	if _, ok := f.table.claimReport(offerTestA, id, "file_content_mismatch"); ok {
		t.Fatal("another agent claimed the offer's report")
	}

	out := f.peerEntry("22222222-2222-4222-8222-222222222222", "peer")
	out.key.dir = outgoing
	out.state = offerStateAccepted
	if err := f.table.admit(out, f.now); err != nil {
		t.Fatalf("admit outgoing: %v", err)
	}
	if _, ok := f.table.claimReport(offerTestB, out.key.offerID, "file_token_rejected"); ok {
		t.Fatal("an outgoing entry's report was claimed")
	}
}

// TestOfferTableAcceptedBySide checks the accepted-entry lookup a peer's
// file-transfer connection uses, keyed by side and offer id alone.
func TestOfferTableAcceptedBySide(t *testing.T) {
	f := newOfferTableFixture(t)
	id := "11111111-2222-4333-8444-555555555555"
	e := f.peerEntry(id, "peer [cccccc]@"+testFingerprint)
	if err := f.table.admit(e, f.now); err != nil {
		t.Fatalf("admit: %v", err)
	}
	if _, ok := f.table.acceptedBySide(e.key.side, id); ok {
		t.Fatal("an offered entry was returned as accepted")
	}
	if _, err := f.table.apply(e.key, acceptMsg(id), incoming, f.now); err != nil {
		t.Fatalf("accept: %v", err)
	}
	got, ok := f.table.acceptedBySide(e.key.side, id)
	if !ok || got.key != e.key || got.local != e.local {
		t.Fatalf("acceptedBySide = %+v, %v", got, ok)
	}
	if _, ok := f.table.acceptedBySide(offerSide("other"), id); ok {
		t.Fatal("acceptedBySide matched another side")
	}
}

// TestOfferTableTransferRateFollowsBandwidth checks that an entry's derived
// duration assumes the lower of 64 KiB/s and files.bandwidth.
func TestOfferTableTransferRateFollowsBandwidth(t *testing.T) {
	f := newOfferTableFixture(t)
	if got := f.table.transferRate(); got != 65536 {
		t.Fatalf("default rate = %v, want 65536", got)
	}
	f.table.bandwidth = func() float64 { return 1024 }
	if got := f.table.transferRate(); got != 1024 {
		t.Fatalf("rate at 1 KiB/s = %v, want 1024", got)
	}
	f.table.bandwidth = func() float64 { return 1 << 20 }
	if got := f.table.transferRate(); got != 65536 {
		t.Fatalf("rate above 64 KiB/s = %v, want 65536", got)
	}
	if durationForSize(200000, 1) <= durationForSize(200000, 65536) {
		t.Fatal("a lower bandwidth did not lengthen the derived duration")
	}
}

// TestOfferTableSetPathCoversLocalPair checks that a joined local transfer
// records its path on both directions' entries.
func TestOfferTableSetPathCoversLocalPair(t *testing.T) {
	f := newOfferTableFixture(t)
	id := "11111111-2222-4333-8444-555555555555"
	out := f.localEntry(id, outgoing, offerTestA, offerTestB)
	in := f.localEntry(id, incoming, offerTestB, offerTestA)
	if err := f.table.admit(out, f.now); err != nil {
		t.Fatalf("admit outgoing: %v", err)
	}
	if err := f.table.admit(in, f.now); err != nil {
		t.Fatalf("admit incoming: %v", err)
	}

	f.table.setPath(out.key, "local")

	f.table.mu.Lock()
	gotOut := f.table.entries[out.key].path
	gotIn := f.table.entries[in.key].path
	f.table.mu.Unlock()
	if gotOut != "local" || gotIn != "local" {
		t.Fatalf("paths = %q and %q, want both local", gotOut, gotIn)
	}
}

// TestOfferTableUniquePerSide checks that an offer id is unique for one peer
// side across agents and directions, and stays so while its tombstone lives.
func TestOfferTableUniquePerSide(t *testing.T) {
	f := newOfferTableFixture(t)
	id := "11111111-2222-4333-8444-555555555555"
	first := f.peerEntry(id, "s1 [111111]@f")
	first.local = offerTestB
	if err := f.table.admit(first, f.now); err != nil {
		t.Fatalf("first admit: %v", err)
	}
	second := f.peerEntry(id, "s2 [222222]@f")
	second.local = offerTestC
	if err := f.table.admit(second, f.now); err == nil {
		t.Fatal("a second agent of the same peer side admitted the same offer id")
	}

	// An outgoing entry of the same peer side conflicts with an incoming one.
	f = newOfferTableFixture(t)
	out := f.localEntry(id, outgoing, offerTestA, offerTestB)
	out.key.side = offerSide(testFingerprint)
	out.pairedLocal = ""
	out.localTarget = ""
	if err := f.table.admit(out, f.now); err != nil {
		t.Fatalf("admit outgoing: %v", err)
	}
	in := f.peerEntry(id, "s3 [333333]@f")
	in.local = offerTestC
	if err := f.table.admit(in, f.now); err == nil {
		t.Fatal("a peer's incoming offer admitted an id the local side held toward it")
	}

	// The id stays held while its tombstone lives.
	if _, err := f.table.apply(out.key, declineMsg(id), outgoing, f.now); err != nil {
		t.Fatalf("end outgoing: %v", err)
	}
	if err := f.table.admit(f.peerEntry(id, "s3 [333333]@f"), f.now); err == nil {
		t.Fatal("a tombstoned offer id was admitted again")
	}
}

// TestOfferTableTombstonesEvictPerSide checks that one side over its cap drops
// only its own oldest tombstone.
func TestOfferTableTombstonesEvictPerSide(t *testing.T) {
	oldSide, oldTotal := maxTombstonesPerSide, maxTombstones
	maxTombstonesPerSide, maxTombstones = 3, 100
	defer func() { maxTombstonesPerSide, maxTombstones = oldSide, oldTotal }()

	f := newOfferTableFixture(t)
	qID := "11111111-2222-4333-8444-555555555551"
	q := f.peerEntry(qID, "q [111111]@q")
	q.key.side = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"
	if err := f.table.admit(q, f.now); err != nil {
		t.Fatalf("admit q: %v", err)
	}
	if _, err := f.table.apply(q.key, declineMsg(qID), incoming, f.now); err != nil {
		t.Fatalf("end q: %v", err)
	}
	for i := 0; i < 4; i++ {
		id := fmt.Sprintf("11111111-2222-4333-8444-%012x", 0x100+i)
		e := f.peerEntry(id, fmt.Sprintf("p%d [222222]@f", i))
		if err := f.table.admit(e, f.now); err != nil {
			t.Fatalf("admit p%d: %v", i, err)
		}
		if _, err := f.table.apply(e.key, declineMsg(id), incoming, f.now); err != nil {
			t.Fatalf("end p%d: %v", i, err)
		}
	}
	if err := f.table.admit(f.peerEntry(qID, "q [111111]@q"), f.now); err == nil {
		t.Fatal("another side's tombstone was evicted")
	}
}

// TestOfferTableStateRules checks that each answer is accepted only in the state
// it answers.
func TestOfferTableStateRules(t *testing.T) {
	id := "11111111-2222-4333-8444-555555555555"
	accepted := func(f *offerTableFixture) offerEntry {
		e := f.peerEntry(id, "peer [cccccc]@f")
		if err := f.table.admit(e, f.now); err != nil {
			t.Fatalf("admit: %v", err)
		}
		if _, err := f.table.apply(e.key, acceptMsg(id), incoming, f.now); err != nil {
			t.Fatalf("accept: %v", err)
		}
		return e
	}
	offered := func(f *offerTableFixture, id string) offerEntry {
		e := f.peerEntry(id, "peer [cccccc]@f")
		if err := f.table.admit(e, f.now); err != nil {
			t.Fatalf("admit: %v", err)
		}
		return e
	}

	f := newOfferTableFixture(t)
	e := accepted(f)
	if _, err := f.table.apply(e.key, declineMsg(id), incoming, f.now); err == nil || offerRuleMember(err) != "offer" {
		t.Fatalf("a decline in accepted = %v, want offer", err)
	}

	f = newOfferTableFixture(t)
	o := offered(f, id)
	if _, err := f.table.apply(o.key, resultMsg(id, "completed", ""), incoming, f.now); err == nil || offerRuleMember(err) != "offer" {
		t.Fatalf("a completed result in offered = %v, want offer", err)
	}
	f2 := newOfferTableFixture(t)
	o2 := offered(f2, id)
	if _, err := f2.table.apply(o2.key, resultMsg(id, "cancelled", "cancelled"), incoming, f2.now); err != nil {
		t.Fatalf("a cancelled result in offered = %v, want accepted", err)
	}
	if _, ok := f2.table.entryFor(offerTestB, id); ok {
		t.Fatal("the offered entry survived the cancelled result")
	}
}

// TestOfferTableResultStates checks which results each state accepts: a
// cancellation, an expiry or the sending side's failure before content ends an
// offered entry, while a completion or a receiver's failure needs an accepted
// one.
func TestOfferTableResultStates(t *testing.T) {
	id := "11111111-2222-4333-8444-555555555555"
	peer := "peer [cccccc]@f"
	addOffered := func(t *testing.T, dir offerDir) (*offerTableFixture, offerEntry) {
		t.Helper()
		f := newOfferTableFixture(t)
		e := f.peerEntry(id, peer)
		e.key.dir = dir
		if err := f.table.admit(e, f.now); err != nil {
			t.Fatalf("admit: %v", err)
		}
		return f, e
	}

	ends := []struct {
		name    string
		outcome string
		reason  string
		dir     offerDir
	}{
		{"cancelled", "cancelled", "cancelled", incoming},
		{"expired", "expired", "expired", incoming},
		{"failed with connection_lost", "failed", "connection_lost", incoming},
		{"failed with protocol_error", "failed", "protocol_error", incoming},
		{"failed with source_changed from the sender", "failed", "source_changed", outgoing},
	}
	for _, tc := range ends {
		t.Run(tc.name+" ends an offered entry", func(t *testing.T) {
			f, e := addOffered(t, tc.dir)
			if _, err := f.table.apply(e.key, resultMsg(id, tc.outcome, tc.reason), tc.dir, f.now); err != nil {
				t.Fatalf("result = %v, want accepted", err)
			}
			if _, ok := f.table.entryFor(offerTestB, id); ok {
				t.Fatal("the offered entry survived the result")
			}
			if got := bytes.Count(f.logs.Bytes(), []byte(EvFileTransferFinished)); got != 1 {
				t.Fatalf("run log lines = %d, want 1", got)
			}
		})
	}

	refused := []struct {
		name    string
		outcome string
		reason  string
	}{
		{"completed", "completed", ""},
		{"failed with token_rejected", "failed", "token_rejected"},
		{"failed with size_mismatch", "failed", "size_mismatch"},
		{"failed with checksum_mismatch", "failed", "checksum_mismatch"},
		{"failed with write_failed", "failed", "write_failed"},
		{"failed with no_space", "failed", "no_space"},
	}
	for _, tc := range refused {
		t.Run(tc.name+" needs an accepted entry", func(t *testing.T) {
			f, e := addOffered(t, incoming)
			if _, err := f.table.apply(e.key, resultMsg(id, tc.outcome, tc.reason), incoming, f.now); err == nil || offerRuleMember(err) != "offer" {
				t.Fatalf("result = %v, want offer", err)
			}
			if _, ok := f.table.entryFor(offerTestB, id); !ok {
				t.Fatal("the refused result ended the offered entry")
			}
			if got := bytes.Count(f.logs.Bytes(), []byte(EvFileTransferFinished)); got != 0 {
				t.Fatalf("a refused result wrote %d run log lines", got)
			}
		})
	}
}

// answerWithSource moves m against e through prepareAnswer as sourceIsLocal
// says the sender is local, returning the failed member or finishing the end.
func (f *offerTableFixture) answerWithSource(e offerEntry, m *localpb.FileMessage, sourceIsLocal bool) string {
	pre, paired, finish, failed := f.table.prepareAnswer(e.local, e.key.offerID, e.other, m, sourceIsLocal, "00000000-0000-4000-8000-000000000002", f.now)
	if failed != "" {
		return failed
	}
	if finish != nil {
		f.table.completeEnd(pre, paired)
		f.table.logFinished(*finish)
	}
	return ""
}

// TestOfferTableExpiringOfferedEntry checks that an offered entry past its
// deadline stays held for 30 seconds as an expiring entry: it shows offered,
// accepts only the receiving side's decline expired or either side's result
// expired or cancelled, refuses every other answer, and ends expired when the
// 30 seconds pass.
func TestOfferTableExpiringOfferedEntry(t *testing.T) {
	id := "11111111-2222-4333-8444-555555555555"
	newFixture := func(t *testing.T, dir offerDir, local AgentID) (*offerTableFixture, offerEntry) {
		t.Helper()
		f := newOfferTableFixture(t)
		var e offerEntry
		if dir == incoming {
			e = f.peerEntry(id, "peer [cccccc]@ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff")
		} else {
			e = offerEntry{
				key:          offerKey{side: offerSide(testFingerprint), sender: string(offerTestB), offerID: id, dir: outgoing},
				local:        offerTestB,
				localAddress: string(offerTestB) + " [bbbbbb]@" + testFingerprint,
				accountKey:   2,
				other:        "peer [cccccc]@ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
				delivery:     "inline",
				size:         100,
				state:        offerStateOffered,
				offeredAt:    f.now,
				offersUntil:  f.now.Add(time.Minute),
			}
		}
		e.offersUntil = f.now.Add(time.Minute)
		if err := f.table.admit(e, f.now); err != nil {
			t.Fatalf("admit: %v", err)
		}
		return f, e
	}
	for _, dir := range []offerDir{incoming, outgoing} {
		// At the deadline the entry remains offered as an expiring entry and its
		// final deadline is 30 seconds later.
		f, e := newFixture(t, dir, offerTestB)
		if got, want := f.table.deadlineLocked(f.table.entries[e.key]), e.offersUntil.Add(30*time.Second); !got.Equal(want) {
			t.Fatalf("dir %d deadline = %v, want %v", dir, got, want)
		}
		f.advance(time.Minute)
		if got, ok := f.table.entryFor(offerTestB, id); !ok || got.state != offerStateOffered {
			t.Fatalf("dir %d entry at the deadline = %v %v, want offered", dir, got, ok)
		}

		// An accept, a decline with another reason, a failed result and an
		// offering side's decline expired are all refused.
		receivingLocal := dir == incoming
		offeringLocal := !receivingLocal
		refused := []struct {
			name          string
			msg           *localpb.FileMessage
			sourceIsLocal bool
			want          string
		}{
			{"accept from the receiving side", acceptMsg(id), receivingLocal, "offer"},
			{"decline declined from the receiving side", declineMsg(id), receivingLocal, "offer"},
			{"result failed connection_lost from the receiving side", resultMsg(id, "failed", "connection_lost"), receivingLocal, "offer"},
			{"result failed source_changed from the offering side", resultMsg(id, "failed", "source_changed"), offeringLocal, "offer"},
			{"decline expired from the offering side", declineReasonMsg(id, "expired"), offeringLocal, "kind"},
		}
		for _, tc := range refused {
			f, e := newFixture(t, dir, offerTestB)
			f.advance(time.Minute)
			if failed := f.answerWithSource(e, tc.msg, tc.sourceIsLocal); failed == "" {
				t.Fatalf("dir %d %s was accepted in the expiring period", dir, tc.name)
			} else if failed != tc.want {
				t.Fatalf("dir %d %s failed member = %q, want %q", dir, tc.name, failed, tc.want)
			}
			if got, ok := f.table.entryFor(offerTestB, id); !ok || got.state != offerStateOffered {
				t.Fatalf("dir %d entry after refused %s = %v %v, want offered", dir, tc.name, got, ok)
			}
		}

		// The receiving side's decline expired and either side's results expired
		// or cancelled are accepted.
		accepted := []struct {
			name    string
			msg     *localpb.FileMessage
			outcome string
			sources []bool
		}{
			{"decline expired", declineReasonMsg(id, "expired"), "declined", []bool{receivingLocal}},
			{"result expired", resultMsg(id, "expired", "expired"), "expired", []bool{true, false}},
			{"result cancelled", resultMsg(id, "cancelled", "cancelled"), "cancelled", []bool{true, false}},
		}
		for _, tc := range accepted {
			for _, sourceIsLocal := range tc.sources {
				f, e := newFixture(t, dir, offerTestB)
				f.advance(time.Minute)
				if failed := f.answerWithSource(e, tc.msg, sourceIsLocal); failed != "" {
					t.Fatalf("dir %d %s from local=%v failed %q", dir, tc.name, sourceIsLocal, failed)
				}
				if _, ok := f.table.entryFor(offerTestB, id); ok {
					t.Fatalf("dir %d entry survived %s from local=%v", dir, tc.name, sourceIsLocal)
				}
				if got := bytes.Count(f.logs.Bytes(), []byte(EvFileTransferFinished)); got != 1 {
					t.Fatalf("dir %d %s run log lines = %d, want 1", dir, tc.name, got)
				}
				if want := []byte(`"outcome":"` + tc.outcome + `"`); !bytes.Contains(f.logs.Bytes(), want) {
					t.Fatalf("dir %d %s run log = %s, want outcome %s", dir, tc.name, f.logs.Bytes(), tc.outcome)
				}
			}
		}

		// With no message the entry ends expired only after the 30 seconds.
		f, e = newFixture(t, dir, offerTestB)
		f.advance(time.Minute + 29*time.Second)
		if got, ok := f.table.entryFor(offerTestB, id); !ok || got.state != offerStateOffered {
			t.Fatalf("dir %d entry before the grace ended = %v %v, want offered", dir, got, ok)
		}
		f.advance(time.Second)
		if _, ok := f.table.entryFor(offerTestB, id); ok {
			t.Fatalf("dir %d entry outlived the 30-second grace", dir)
		}
		if got := bytes.Count(f.logs.Bytes(), []byte(`"outcome":"expired"`)); got != 1 {
			t.Fatalf("dir %d expiry run log lines = %d, want 1", dir, got)
		}
	}
}

// TestOfferTableExpiringEntryCountsTowardCaps checks that an expiring entry
// still counts toward the caps until the 30-second grace ends.
func TestOfferTableExpiringEntryCountsTowardCaps(t *testing.T) {
	f := newOfferTableFixture(t)
	agent := offerTestA
	for i := 0; i < maxOffersPerAgentDir; i++ {
		e := f.capEntry(capPeerSide(i/32), outgoing, agent, 1, capOfferID(i))
		e.offersUntil = f.now.Add(time.Minute)
		if err := f.table.admit(e, f.now); err != nil {
			t.Fatalf("admit %d: %v", i, err)
		}
	}
	next := f.capEntry(capPeerSide(100), outgoing, agent, 1, capOfferID(100))
	next.offersUntil = f.now.Add(time.Minute)
	f.advance(time.Minute)
	wantCap(t, f.table.admit(next, f.now), capAgentOutgoing)
	f.advance(30 * time.Second)
	if err := f.table.admit(next, f.now); err != nil {
		t.Fatalf("after the grace ended: %v", err)
	}
}

// TestOfferTableDurationBounds checks that an offer's entry is capped by
// files.offer_lifetime and that derived durations saturate.
func TestOfferTableDurationBounds(t *testing.T) {
	f := newOfferTableFixture(t)
	if got := f.table.offeredUntil(f.now, uint64(math.MaxInt64)); !got.Equal(f.now.Add(30 * time.Minute)) {
		t.Fatalf("offeredUntil with a huge expires_in_ms = %v, want the 30-minute lifetime", got)
	}
	if got := durationFromMillis(uint64(math.MaxInt64)); got != maxDuration {
		t.Fatalf("durationFromMillis(max) = %v, want the saturation", got)
	}
	if got := durationForSize(maxFileSize, 65536); got != maxDuration {
		t.Fatalf("durationForSize(2^53-1) = %v, want the saturation", got)
	}
	if got := saturatingAdd(maxDuration, 5*time.Minute); got != maxDuration {
		t.Fatalf("saturatingAdd(max, 5m) = %v, want the saturation", got)
	}

	e := f.peerEntry("11111111-2222-4333-8444-555555555555", "peer [cccccc]@f")
	e.offersUntil = f.table.offeredUntil(f.now, uint64(math.MaxInt64))
	if err := f.table.admit(e, f.now); err != nil {
		t.Fatalf("admit: %v", err)
	}
	f.advance(31 * time.Minute)
	if _, ok := f.table.entryFor(offerTestB, e.key.offerID); ok {
		t.Fatal("an offer outlived the receiving Broker's files.offer_lifetime")
	}

	// A huge size and a huge expires_in_ms saturate instead of wrapping, so an
	// accepted entry is not immediately expired.
	f = newOfferTableFixture(t)
	big := f.peerEntry("11111111-2222-4333-8444-555555555556", "peer [cccccc]@f")
	big.size = maxFileSize
	big.offersUntil = f.table.offeredUntil(f.now, uint64(math.MaxInt64))
	if err := f.table.admit(big, f.now); err != nil {
		t.Fatalf("admit big: %v", err)
	}
	if got := f.table.deadlineLocked(f.table.entries[big.key]); !got.After(f.now) {
		t.Fatalf("the offered deadline %v is not after now", got)
	}
	if _, err := f.table.apply(big.key, acceptMsg(big.key.offerID), incoming, f.now); err != nil {
		t.Fatalf("accept big: %v", err)
	}
	if got := f.table.deadlineLocked(f.table.entries[big.key]); !got.After(f.now) {
		t.Fatalf("the accepted deadline %v is not after now", got)
	}
}

// TestForwardedBytes pins the total bound's byte count to design-broker.md's File
// Transfer section: the sender may forward 2*size + 64 MiB of file data, each data
// record charged at link.MaxDataRecord (64 KiB plus 512 bytes of framing, the
// larger of its length and the 64 KiB minimum), plus a Start and an End for each of
// the 17 connections at the 64 KiB minimum. The expectations below are written out
// by hand from that rule rather than recomputed.
func TestForwardedBytes(t *testing.T) {
	// 17 connections x (Start + End) x 64 KiB.
	const control = 17 * 2 * (64 << 10)
	cases := []struct {
		name string
		size uint64
		// data is 2*size + 64 MiB; records is data/64 KiB rounded up; the charged
		// data is records x (64 KiB + 512 B).
		records uint64
		want    uint64
	}{
		// 64 MiB is exactly 1024 records: 1024*(64 KiB+512 B) = 67,633,152.
		{"empty", 0, 1024, 67_633_152 + control},
		// Two extra bytes cross into a 1025th record: 1025*(64 KiB+512 B) =
		// 67,699,200.
		{"one byte", 1, 1025, 67_699_200 + control},
		// 2 MiB of data is 32 records on top of the 1024: 1056*(64 KiB+512 B) =
		// 69,746,688.
		{"one MiB", 1 << 20, 1056, 69_746_688 + control},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := forwardedBytes(tc.size); got != tc.want {
				t.Fatalf("forwardedBytes(%d) = %d, want %d (%d records at link.MaxDataRecord plus %d of control)",
					tc.size, got, tc.want, tc.records, control)
			}
		})
	}
}

// TestOfferTablePassedToReceiverRefreshesPair checks that a record toward the
// receiving agent starts both entries of a local transfer, so their deadline is
// the derived duration.
func TestOfferTablePassedToReceiverRefreshesPair(t *testing.T) {
	f := newOfferTableFixture(t)
	id := "11111111-2222-4333-8444-555555555555"
	out := f.localEntry(id, outgoing, offerTestA, offerTestB)
	in := f.localEntry(id, incoming, offerTestB, offerTestA)
	out.size, in.size = 65536*600, 65536*600
	if err := f.table.admit(out, f.now); err != nil {
		t.Fatalf("admit outgoing: %v", err)
	}
	if err := f.table.admit(in, f.now); err != nil {
		t.Fatalf("admit incoming: %v", err)
	}
	if _, err := f.table.apply(out.key, acceptMsg(id), outgoing, f.now); err != nil {
		t.Fatalf("accept: %v", err)
	}
	f.advance(4 * time.Minute)
	if err := f.table.passedToReceiver(in.key, nil, f.now); err != nil {
		t.Fatalf("passedToReceiver: %v", err)
	}
	f.advance(4 * time.Minute)
	if _, ok := f.table.entryFor(offerTestA, id); !ok {
		t.Fatal("the offering entry expired inside its derived duration")
	}
	if _, ok := f.table.entryFor(offerTestB, id); !ok {
		t.Fatal("the receiving entry expired inside its derived duration")
	}
}

// TestOfferTableContentAndAcceptRules checks that inline content's file part
// must match the entry, and an accept's key must match the offer's delivery.
func TestOfferTableContentAndAcceptRules(t *testing.T) {
	id := "11111111-2222-4333-8444-555555555555"
	content := func(raw int, name, mediaType string) *localpb.FileMessage {
		return &localpb.FileMessage{OfferId: id, Kind: &localpb.FileMessage_Content{Content: &localpb.FileContent{
			Token: make([]byte, 32), Raw: make([]byte, raw), Name: name, MediaType: mediaType,
		}}}
	}

	f := newOfferTableFixture(t)
	e := f.peerEntry(id, "peer [cccccc]@f")
	e.name, e.mediaType, e.size = "report.bin", "text/plain", 4
	if err := f.table.admit(e, f.now); err != nil {
		t.Fatalf("admit: %v", err)
	}
	if _, err := f.table.apply(e.key, acceptMsg(id), incoming, f.now); err != nil {
		t.Fatalf("accept: %v", err)
	}
	for _, tc := range []struct {
		name string
		msg  *localpb.FileMessage
		want string
	}{
		{"matching content", content(4, "report.bin", "text/plain"), ""},
		{"wrong raw size", content(5, "report.bin", "text/plain"), "raw"},
		{"wrong filename", content(4, "other.bin", "text/plain"), "filename"},
		{"wrong media type", content(4, "report.bin", "text/csv"), "media_type"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := f.table.apply(e.key, tc.msg, incoming, f.now)
			if tc.want == "" {
				if err != nil {
					t.Fatalf("apply: %v", err)
				}
				return
			}
			if err == nil || offerRuleMember(err) != tc.want {
				t.Fatalf("apply error = %v, want member %q", err, tc.want)
			}
		})
	}

	// An accept for an inline offer carries no key; one for a channel offer
	// carries 32 bytes.
	inline := f.peerEntry("11111111-2222-4333-8444-555555555556", "peer [cccccc]@f")
	if err := f.table.admit(inline, f.now); err != nil {
		t.Fatalf("admit inline: %v", err)
	}
	keyed := acceptMsg(inline.key.offerID)
	keyed.GetAccept().Key = make([]byte, 32)
	if _, err := f.table.apply(inline.key, keyed, incoming, f.now); err == nil || offerRuleMember(err) != "key" {
		t.Fatalf("an inline accept with a key was not refused with key: %v", err)
	}

	channel := f.peerEntry("11111111-2222-4333-8444-555555555557", "peer [cccccc]@f")
	channel.delivery = "channel"
	channel.size = InlineMaxBytes + 1
	if err := f.table.admit(channel, f.now); err != nil {
		t.Fatalf("admit channel: %v", err)
	}
	if _, err := f.table.apply(channel.key, acceptMsg(channel.key.offerID), incoming, f.now); err == nil || offerRuleMember(err) != "key" {
		t.Fatalf("a channel accept without a key was not refused with key: %v", err)
	}
	channelAccept := acceptMsg(channel.key.offerID)
	channelAccept.GetAccept().Key = make([]byte, 32)
	if _, err := f.table.apply(channel.key, channelAccept, incoming, f.now); err != nil {
		t.Fatalf("channel accept with a key: %v", err)
	}
}

// TestOfferTableRunLogLine checks REQ-file-transfer-069: one line per finished
// transfer with the fields and none of the offered name, path or content.
func TestOfferTableRunLogLine(t *testing.T) {
	f := newOfferTableFixture(t)
	sender := "peer [cccccc]@ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
	first := f.peerEntry("11111111-2222-4333-8444-555555555551", sender)
	first.name = "secret.bin"
	if err := f.table.admit(first, f.now); err != nil {
		t.Fatalf("admit: %v", err)
	}
	if _, err := f.table.apply(first.key, acceptMsg(first.key.offerID), incoming, f.now); err != nil {
		t.Fatalf("accept: %v", err)
	}
	completed := resultMsg(first.key.offerID, "completed", "")
	completed.GetResult().Bytes = 512
	if _, err := f.table.apply(first.key, completed, incoming, f.now); err != nil {
		t.Fatalf("result: %v", err)
	}

	second := f.peerEntry("11111111-2222-4333-8444-555555555552", sender)
	second.name = "other-secret.bin"
	if err := f.table.admit(second, f.now); err != nil {
		t.Fatalf("admit second: %v", err)
	}
	if _, err := f.table.apply(second.key, acceptMsg(second.key.offerID), incoming, f.now); err != nil {
		t.Fatalf("accept second: %v", err)
	}
	if _, err := f.table.apply(second.key, resultMsg(second.key.offerID, "failed", "connection_lost"), incoming, f.now); err != nil {
		t.Fatalf("failed result: %v", err)
	}

	lines := strings.Split(strings.TrimSpace(f.logs.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("run log lines = %d, want 2:\n%s", len(lines), f.logs.String())
	}
	parse := func(line string) map[string]any {
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("run log line is not JSON: %v\n%s", err, line)
		}
		return rec
	}
	done := parse(lines[0])
	if done["msg"] != EvFileTransferFinished {
		t.Fatalf("event = %v, want %s", done["msg"], EvFileTransferFinished)
	}
	for _, field := range []string{"offer_id", "sender", "target", "delivery", "size", "path", "outcome", "reason", "bytes", "duration_ms"} {
		if _, ok := done[field]; !ok {
			t.Fatalf("line has no %s: %v", field, done)
		}
	}
	if done["outcome"] != "completed" || done["reason"] != "" || done["delivery"] != "inline" || done["path"] != "direct" {
		t.Fatalf("completed line = %v", done)
	}
	failed := parse(lines[1])
	if failed["outcome"] != "failed" || failed["reason"] != "connection_lost" {
		t.Fatalf("failed line = %v", failed)
	}
	if strings.Contains(f.logs.String(), "secret.bin") || strings.Contains(f.logs.String(), "/home/alice") {
		t.Fatalf("the run log holds a file name or path:\n%s", f.logs.String())
	}
}

// TestOfferTableRunLogChannelPath checks that a channel transfer's line carries
// the path of its last connection and never the offered name.
func TestOfferTableRunLogChannelPath(t *testing.T) {
	f := newOfferTableFixture(t)
	sender := "peer [cccccc]@ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
	done := f.peerEntry("11111111-2222-4333-8444-555555555561", sender)
	done.delivery = "channel"
	done.name = "channel-secret.bin"
	if err := f.table.admit(done, f.now); err != nil {
		t.Fatalf("admit: %v", err)
	}
	accept := acceptMsg(done.key.offerID)
	accept.GetAccept().Key = make([]byte, 32)
	if _, err := f.table.apply(done.key, accept, incoming, f.now); err != nil {
		t.Fatalf("accept: %v", err)
	}
	f.table.setPath(done.key, "relayed")
	completed := resultMsg(done.key.offerID, "completed", "")
	completed.GetResult().Bytes = 4096
	if _, err := f.table.apply(done.key, completed, incoming, f.now); err != nil {
		t.Fatalf("completed result: %v", err)
	}

	failed := f.peerEntry("11111111-2222-4333-8444-555555555562", sender)
	failed.delivery = "channel"
	failed.name = "channel-other.bin"
	if err := f.table.admit(failed, f.now); err != nil {
		t.Fatalf("admit failed: %v", err)
	}
	accept = acceptMsg(failed.key.offerID)
	accept.GetAccept().Key = make([]byte, 32)
	if _, err := f.table.apply(failed.key, accept, incoming, f.now); err != nil {
		t.Fatalf("accept failed: %v", err)
	}
	// The path the side alone would give differs from the connection's, so the
	// line shows which one was used.
	f.table.pathOf = func(offerSide) string { return "relayed" }
	f.table.setPath(failed.key, "direct")
	if _, err := f.table.apply(failed.key, resultMsg(failed.key.offerID, "failed", "connection_lost"), incoming, f.now); err != nil {
		t.Fatalf("failed result: %v", err)
	}

	lines := strings.Split(strings.TrimSpace(f.logs.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("run log lines = %d, want 2:\n%s", len(lines), f.logs.String())
	}
	parse := func(line string) map[string]any {
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("run log line is not JSON: %v\n%s", err, line)
		}
		return rec
	}
	first := parse(lines[0])
	for _, field := range []string{"offer_id", "sender", "target", "delivery", "size", "path", "outcome", "reason", "bytes", "duration_ms"} {
		if _, ok := first[field]; !ok {
			t.Fatalf("completed line has no %s: %v", field, first)
		}
	}
	if first["delivery"] != "channel" || first["path"] != "relayed" {
		t.Fatalf("completed channel line = %v", first)
	}
	second := parse(lines[1])
	if second["delivery"] != "channel" || second["path"] != "direct" ||
		second["outcome"] != "failed" || second["reason"] != "connection_lost" {
		t.Fatalf("failed channel line = %v", second)
	}
	if strings.Contains(f.logs.String(), "channel-secret.bin") || strings.Contains(f.logs.String(), "channel-other.bin") {
		t.Fatalf("the run log holds an offered name:\n%s", f.logs.String())
	}
}

// wantCancelledOnce checks that a transfer ended as cancelled wrote exactly one
// run log line.
func wantCancelledOnce(t *testing.T, logs *bytes.Buffer, what string) {
	t.Helper()
	if got := bytes.Count(logs.Bytes(), []byte(EvFileTransferFinished)); got != 1 {
		t.Fatalf("%s run log lines = %d, want 1", what, got)
	}
	if got := bytes.Count(logs.Bytes(), []byte(`"outcome":"cancelled"`)); got != 1 {
		t.Fatalf("%s cancelled lines = %d, want 1", what, got)
	}
}

// TestKindSideCheck checks the "Sent by" table: one positive and one negative
// case for each row, with the offering side's entry outgoing when the offering
// agent is local and incoming when it is a peer.
func TestKindSideCheck(t *testing.T) {
	entry := func(dir offerDir) offerEntry { return offerEntry{key: offerKey{dir: dir}} }
	content := &localpb.FileMessage{Kind: &localpb.FileMessage_Content{Content: &localpb.FileContent{}}}
	accept := acceptMsg(checkOfferID)
	decline := declineMsg(checkOfferID)
	result := func(outcome, reason string) *localpb.FileMessage { return resultMsg(checkOfferID, outcome, reason) }
	cases := []struct {
		name          string
		msg           *localpb.FileMessage
		dir           offerDir
		sourceIsLocal bool
		want          bool
	}{
		{"content from the local offering side", content, outgoing, true, true},
		{"content from the peer receiving side", content, outgoing, false, false},
		{"content from the peer offering side", content, incoming, false, true},
		{"content from the local receiving side", content, incoming, true, false},
		{"accept from the peer receiving side", accept, outgoing, false, true},
		{"accept from the local offering side", accept, outgoing, true, false},
		{"accept from the local receiving side", accept, incoming, true, true},
		{"accept from the peer offering side", accept, incoming, false, false},
		{"decline from the peer receiving side", decline, outgoing, false, true},
		{"decline from the local offering side", decline, outgoing, true, false},
		{"completed from the peer receiving side", result("completed", ""), outgoing, false, true},
		{"completed from the local offering side", result("completed", ""), outgoing, true, false},
		{"token_rejected from the local receiving side", result("failed", "token_rejected"), incoming, true, true},
		{"token_rejected from the peer offering side", result("failed", "token_rejected"), incoming, false, false},
		{"size_mismatch from the peer receiving side", result("failed", "size_mismatch"), outgoing, false, true},
		{"checksum_mismatch from the local offering side", result("failed", "checksum_mismatch"), outgoing, true, false},
		{"write_failed from the local receiving side", result("failed", "write_failed"), incoming, true, true},
		{"no_space from the peer offering side", result("failed", "no_space"), incoming, false, false},
		{"source_changed from the local offering side", result("failed", "source_changed"), outgoing, true, true},
		{"source_changed from the peer receiving side", result("failed", "source_changed"), outgoing, false, false},
		{"source_changed from the peer offering side", result("failed", "source_changed"), incoming, false, true},
		{"connection_lost from either side", result("failed", "connection_lost"), outgoing, false, true},
		{"connection_lost from the local offering side", result("failed", "connection_lost"), outgoing, true, true},
		{"protocol_error from either side", result("failed", "protocol_error"), incoming, true, true},
		{"expired from either side", result("expired", "expired"), outgoing, true, true},
		{"cancelled from either side", result("cancelled", "cancelled"), incoming, false, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := kindSideCheck(tc.msg, entry(tc.dir), tc.sourceIsLocal); got != tc.want {
				t.Fatalf("kindSideCheck = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestBrokerUnregisterEndsOffers checks that an agent leaving the table ends its
// offers.
func TestBrokerUnregisterEndsOffers(t *testing.T) {
	tb := newTestBroker(t)
	as, complete := registerAdapter(t, tb, &localpb.Registration{Name: "frontend", StableId: "target-1"})
	id := "11111111-2222-4333-8444-555555555555"
	agentID := AgentID(complete.GetAgentId())
	entry := offerEntry{
		key:          offerKey{side: localOfferSide, sender: string(agentID), offerID: id, dir: incoming},
		local:        agentID,
		localAddress: complete.GetAgentUniqueAddress(),
		accountKey:   2,
		other:        "other [bbbbbb]@f",
		delivery:     "inline",
		size:         100,
		state:        offerStateOffered,
		offeredAt:    time.Now(),
		offersUntil:  time.Now().Add(30 * time.Minute),
	}
	if err := tb.b.offers.admit(entry, time.Now()); err != nil {
		t.Fatalf("admit: %v", err)
	}
	as.cancel()
	waitForReg(t, "the offer to end when its agent leaves", func() bool {
		_, ok := tb.b.offers.entryFor(agentID, id)
		return !ok
	})
}

// entryFor returns a local agent's open entry holding offerID. It is test
// support: the Broker's paths use resumable, prepareAnswer and acceptedFor.
func (t *offerTable) entryFor(local AgentID, offerID string) (*offerEntry, bool) {
	t.mu.Lock()
	var finished []finishedTransfer
	t.expireLocked(t.now(), &finished)
	rec, ok := t.heldByLocalLocked(local, offerID)
	var snap *offerEntry
	if ok && rec.entry != nil {
		snap = snapshotEntry(rec.entry)
	}
	t.mu.Unlock()
	t.logAll(finished)
	return snap, snap != nil
}

// offerRuleMember returns the failed member an apply error names, or "offer".
func offerRuleMember(err error) string {
	var re *offerRuleError
	if errors.As(err, &re) {
		return re.member
	}
	return "offer"
}

// TestOfferTablePrepareAndRevokeAnswer checks that an answer moves at the start,
// a resend under the same message id is accepted in the new state, and revoke
// restores the previous state.
func TestOfferTablePrepareAndRevokeAnswer(t *testing.T) {
	id := "11111111-2222-4333-8444-555555555555"
	msgID := "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6b"
	kind := "accept"

	f := newOfferTableFixture(t)
	e := f.peerEntry(id, "peer [cccccc]@f")
	if err := f.table.admit(e, f.now); err != nil {
		t.Fatalf("admit: %v", err)
	}
	pre, paired, _, failed := f.table.prepareAnswer(offerTestB, id, e.other, acceptMsg(id), true, msgID, f.now)
	if failed != "" {
		t.Fatalf("prepareAnswer failed %q", failed)
	}
	if got, ok := f.table.entryFor(offerTestB, id); !ok || got.state != offerStateAccepted {
		t.Fatalf("the entry after accept = %v %v", got, ok)
	}
	if !f.table.resumableAnswer(offerTestB, id, e.other, msgID, kind) {
		t.Fatal("a resend of the same accept was not resumable")
	}
	if f.table.resumableAnswer(offerTestB, id, e.other, "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6c", kind) {
		t.Fatal("another message id was resumable")
	}
	f.table.revoke(pre, paired, msgID, kind)
	if got, ok := f.table.entryFor(offerTestB, id); !ok || got.state != offerStateOffered {
		t.Fatalf("the entry after revoke = %v %v, want offered", got, ok)
	}

	// A decline ends the entry; the same answer resent under the same message id
	// is resumable while its tombstone lives, and revoke restores the entry.
	pre, paired, _, failed = f.table.prepareAnswer(offerTestB, id, e.other, declineMsg(id), true, msgID, f.now)
	if failed != "" {
		t.Fatalf("prepareAnswer decline failed %q", failed)
	}
	if _, ok := f.table.entryFor(offerTestB, id); ok {
		t.Fatal("the entry survived the decline")
	}
	if !f.table.resumableAnswer(offerTestB, id, e.other, msgID, "decline") {
		t.Fatal("a resend of the same decline was not resumable")
	}
	f.table.revoke(pre, paired, msgID, "decline")
	if got, ok := f.table.entryFor(offerTestB, id); !ok || got.state != offerStateOffered {
		t.Fatalf("the entry after revoke of the decline = %v %v, want offered", got, ok)
	}
}

// apply answers m against the entry k addresses through prepareAnswer, as the
// Broker's paths do. It is test support and writes a finished transfer's run log
// line as the Broker does once the end is final.
func (t *offerTable) apply(k offerKey, m *localpb.FileMessage, from offerDir, now time.Time) (*offerEntry, error) {
	if k.dir != from {
		return nil, &offerRuleError{member: "offer_id"}
	}
	t.mu.Lock()
	entry, ok := t.entries[k]
	var local AgentID
	var other string
	if ok {
		local, other = entry.local, entry.other
	}
	t.mu.Unlock()
	if !ok {
		return nil, &offerRuleError{member: "offer_id"}
	}
	pre, paired, finish, failed := t.prepareAnswer(local, k.offerID, other, m, testAnswerSourceIsLocal(m, from), "00000000-0000-4000-8000-000000000001", now)
	if failed != "" {
		return nil, &offerRuleError{member: failed}
	}
	if finish != nil {
		t.completeEnd(pre, paired)
		t.logFinished(*finish)
	}
	if pre != nil {
		return pre, nil
	}
	t.mu.Lock()
	snap := snapshotEntry(t.entries[k])
	t.mu.Unlock()
	return snap, nil
}

// capOfferID returns a distinct canonical offer id for cap tests.
func capOfferID(n int) string {
	return fmt.Sprintf("11111111-2222-4333-8444-%012x", n)
}

// capPeerSide returns a distinct peer side for cap tests.
func capPeerSide(n int) offerSide {
	return offerSide(fmt.Sprintf("%064x", n+1))
}

// capAgentID returns a distinct local agent for cap tests.
func capAgentID(n int) AgentID {
	return AgentID(fmt.Sprintf("%064x", 1000+n))
}

// capEntry builds an open entry of the given identity for cap tests.
func (f *offerTableFixture) capEntry(side offerSide, dir offerDir, local AgentID, accountKey uint32, id string) offerEntry {
	return offerEntry{
		key:          offerKey{side: side, sender: string(local), offerID: id, dir: dir},
		local:        local,
		localAddress: string(local) + " [000000]@f",
		accountKey:   accountKey,
		other:        "other [111111]@f",
		delivery:     "inline",
		size:         10,
		state:        offerStateOffered,
		offeredAt:    f.now,
		offersUntil:  f.now.Add(30 * time.Minute),
	}
}

// admitCapEntries admits n distinct entries built by build and fails on any error.
func (f *offerTableFixture) admitCapEntries(t *testing.T, n int, build func(i int) offerEntry) {
	t.Helper()
	for i := 0; i < n; i++ {
		if err := f.table.admit(build(i), f.now); err != nil {
			t.Fatalf("admit %d of %d: %v", i, n, err)
		}
	}
}

// wantCap refuses e with the given cap.
func wantCap(t *testing.T, err error, want offerCap) {
	t.Helper()
	var ce *offerCapError
	if !errors.As(err, &ce) {
		t.Fatalf("admit error = %v, want the %s cap", err, want)
	}
	if ce.cap != want {
		t.Fatalf("cap = %v, want %v", ce.cap, want)
	}
}

// TestOfferTableCapAgentDirection checks the 64 per agent and direction cap: the
// 64th offer is admitted and the 65th refused, incoming entries counted across
// their sending Brokers.
func TestOfferTableCapAgentDirection(t *testing.T) {
	t.Run("outgoing", func(t *testing.T) {
		f := newOfferTableFixture(t)
		side := capPeerSide(0)
		f.admitCapEntries(t, maxOffersPerAgentDir, func(i int) offerEntry {
			return f.capEntry(side, outgoing, offerTestA, 1, capOfferID(i))
		})
		wantCap(t, f.table.admit(f.capEntry(side, outgoing, offerTestA, 1, capOfferID(9999)), f.now), capAgentOutgoing)
	})
	t.Run("incoming", func(t *testing.T) {
		f := newOfferTableFixture(t)
		// 8 from each of 8 sending Brokers keeps the per-Broker cap out of the way.
		f.admitCapEntries(t, maxOffersPerAgentDir, func(i int) offerEntry {
			return f.capEntry(capPeerSide(i/maxIncomingPerSendingBroker), incoming, offerTestB, 2, capOfferID(i))
		})
		wantCap(t, f.table.admit(f.capEntry(capPeerSide(99), incoming, offerTestB, 2, capOfferID(9999)), f.now), capAgentIncoming)
	})
}

// TestOfferTableCapIncomingPerSendingBroker checks REQ-file-transfer-090 and the
// REQ-file-transfer-093 rule that another sending Broker is unaffected.
func TestOfferTableCapIncomingPerSendingBroker(t *testing.T) {
	f := newOfferTableFixture(t)
	side := capPeerSide(0)
	f.admitCapEntries(t, maxIncomingPerSendingBroker, func(i int) offerEntry {
		return f.capEntry(side, incoming, offerTestB, 2, capOfferID(i))
	})
	wantCap(t, f.table.admit(f.capEntry(side, incoming, offerTestB, 2, capOfferID(9998)), f.now), capSendingBrokerPerAgent)
	if err := f.table.admit(f.capEntry(capPeerSide(1), incoming, offerTestB, 2, capOfferID(9999)), f.now); err != nil {
		t.Fatalf("another sending Broker was refused: %v", err)
	}
}

// TestOfferTableCapPeerIncoming checks REQ-file-transfer-091: 256 incoming offers
// from one peer Broker, spread over 32 agents at 8 each, admit the 256th and
// refuse the first offer to a 33rd agent.
func TestOfferTableCapPeerIncoming(t *testing.T) {
	f := newOfferTableFixture(t)
	side := capPeerSide(0)
	const agents = maxIncomingPerPeerBroker / maxIncomingPerSendingBroker
	f.admitCapEntries(t, maxIncomingPerPeerBroker, func(i int) offerEntry {
		return f.capEntry(side, incoming, capAgentID(i/maxIncomingPerSendingBroker), 2, capOfferID(i))
	})
	if agents != 32 {
		t.Fatalf("the arrangement uses %d agents, want 32", agents)
	}
	wantCap(t, f.table.admit(f.capEntry(side, incoming, capAgentID(agents), 2, capOfferID(9999)), f.now), capPeerIncoming)
}

// TestOfferTableCapPeerOutgoing checks REQ-file-transfer-112: 256 outgoing offers
// to one peer Broker, 64 from each of 4 agents, admit the 256th and refuse the
// first from a 5th agent.
func TestOfferTableCapPeerOutgoing(t *testing.T) {
	f := newOfferTableFixture(t)
	side := capPeerSide(0)
	const agents = maxOutgoingPerPeerBroker / maxOffersPerAgentDir
	f.admitCapEntries(t, maxOutgoingPerPeerBroker, func(i int) offerEntry {
		return f.capEntry(side, outgoing, capAgentID(i/maxOffersPerAgentDir), 1, capOfferID(i))
	})
	if agents != 4 {
		t.Fatalf("the arrangement uses %d agents, want 4", agents)
	}
	wantCap(t, f.table.admit(f.capEntry(side, outgoing, capAgentID(agents), 1, capOfferID(9999)), f.now), capPeerOutgoing)
}

// TestOfferTableCapAccount checks REQ-file-transfer-113: 256 open offers charged
// to one account, and a further offer charged to it refused.
func TestOfferTableCapAccount(t *testing.T) {
	f := newOfferTableFixture(t)
	const sides, perSide = 4, 4
	const perAgent = maxOffersPerAccount / (sides * perSide)
	f.admitCapEntries(t, maxOffersPerAccount, func(i int) offerEntry {
		side := capPeerSide(i / (perSide * perAgent))
		agent := capAgentID(i / perAgent)
		return f.capEntry(side, outgoing, agent, 1, capOfferID(i))
	})
	wantCap(t, f.table.admit(f.capEntry(capPeerSide(50), outgoing, capAgentID(500), 1, capOfferID(9999)), f.now), capAccount)
}

// TestOfferTableCapTotal checks REQ-file-transfer-092 at its full limit: 4096 open
// offers admit the 4096th and refuse the next.
func TestOfferTableCapTotal(t *testing.T) {
	f := newOfferTableFixture(t)
	const sides, perSideAgents = 16, 4
	const perAgentPerSide = maxOffersPerAgentDir
	admitted := 0
	for s := 0; s < sides; s++ {
		for a := 0; a < perSideAgents; a++ {
			agent := capAgentID(s*perSideAgents + a)
			accountKey := uint32(s*perSideAgents + a + 1)
			for i := 0; i < perAgentPerSide; i++ {
				if err := f.table.admit(f.capEntry(capPeerSide(s), outgoing, agent, accountKey, capOfferID(admitted)), f.now); err != nil {
					t.Fatalf("admit %d: %v", admitted, err)
				}
				admitted++
			}
		}
	}
	if admitted != maxOffersTotal {
		t.Fatalf("admitted %d entries, want %d", admitted, maxOffersTotal)
	}
	wantCap(t, f.table.admit(f.capEntry(capPeerSide(99), outgoing, capAgentID(9999), 999999, capOfferID(999999)), f.now), capTotal)
}

// TestOfferTableCapsCountAccepted checks REQ-file-transfer-027: accepted entries
// count while their receivers send nothing, so 60 offered and 4 accepted fill the
// agent's direction.
func TestOfferTableCapsCountAccepted(t *testing.T) {
	f := newOfferTableFixture(t)
	side := capPeerSide(0)
	f.admitCapEntries(t, 60, func(i int) offerEntry {
		return f.capEntry(side, outgoing, offerTestA, 1, capOfferID(i))
	})
	f.admitCapEntries(t, 4, func(i int) offerEntry {
		e := f.capEntry(side, outgoing, offerTestA, 1, capOfferID(100+i))
		e.state = offerStateAccepted
		e.acceptedAt = f.now
		e.lastToReceiver = f.now
		return e
	})
	wantCap(t, f.table.admit(f.capEntry(side, outgoing, offerTestA, 1, capOfferID(9999)), f.now), capAgentOutgoing)
}

// TestOfferTableLocalPairCountsOnce checks REQ-file-transfer-092: a transfer
// between two local agents counts once toward the total and the sender's account,
// and its receiving entry rides on the sender's entry.
func TestOfferTableLocalPairCountsOnce(t *testing.T) {
	f := newOfferTableFixture(t)
	out := f.capEntry(localOfferSide, outgoing, offerTestA, 1, capOfferID(0))
	out.pairedLocal = offerTestB
	out.localTarget = offerTestB
	in := f.capEntry(localOfferSide, incoming, offerTestB, 2, capOfferID(0))
	in.pairedLocal = offerTestA
	if err := f.table.admit(out, f.now); err != nil {
		t.Fatalf("admit outgoing: %v", err)
	}
	if err := f.table.admit(in, f.now); err != nil {
		t.Fatalf("admit incoming: %v", err)
	}
	f.table.mu.Lock()
	var total, charged int
	for _, e := range f.table.entries {
		if countsTowardAccount(e) {
			total++
			if e.accountKey == 1 {
				charged++
			}
		}
	}
	entries := len(f.table.entries)
	f.table.mu.Unlock()
	if entries != 2 {
		t.Fatalf("a local transfer holds %d entries, want 2", entries)
	}
	if total != 1 {
		t.Fatalf("a local transfer counts %d toward the total, want 1", total)
	}
	if charged != 1 {
		t.Fatalf("a local transfer charges its sender's account %d times, want 1", charged)
	}
	if !countsTowardAccount(&out) || countsTowardAccount(&in) {
		t.Fatal("the outgoing entry must carry the charge and the incoming one ride on it")
	}
}

// TestOfferTableCapsRelease checks that a decline, a result, an expiry and an
// agent's end each release an entry's counts.
func TestOfferTableCapsRelease(t *testing.T) {
	side := capPeerSide(0)
	fill := func(f *offerTableFixture, agent AgentID) {
		f.admitCapEntries(t, maxOffersPerAgentDir, func(i int) offerEntry {
			return f.capEntry(side, outgoing, agent, 1, capOfferID(i))
		})
	}
	free := func(t *testing.T, f *offerTableFixture, agent AgentID, id string) {
		t.Helper()
		if err := f.table.admit(f.capEntry(side, outgoing, agent, 1, id), f.now); err != nil {
			t.Fatalf("the released slot was not admitted: %v", err)
		}
	}
	t.Run("decline", func(t *testing.T) {
		f := newOfferTableFixture(t)
		fill(f, offerTestA)
		k := offerKey{side: side, sender: string(offerTestA), offerID: capOfferID(3), dir: outgoing}
		if _, err := f.table.apply(k, declineMsg(capOfferID(3)), outgoing, f.now); err != nil {
			t.Fatalf("decline: %v", err)
		}
		free(t, f, offerTestA, capOfferID(9999))
	})
	t.Run("result", func(t *testing.T) {
		f := newOfferTableFixture(t)
		fill(f, offerTestA)
		k := offerKey{side: side, sender: string(offerTestA), offerID: capOfferID(3), dir: outgoing}
		f.table.mu.Lock()
		e := f.table.entries[k]
		e.state = offerStateAccepted
		e.acceptedAt = f.now
		e.lastToReceiver = f.now
		f.table.mu.Unlock()
		if _, err := f.table.apply(k, resultMsg(capOfferID(3), "completed", ""), outgoing, f.now); err != nil {
			t.Fatalf("result: %v", err)
		}
		free(t, f, offerTestA, capOfferID(9999))
	})
	t.Run("expiry", func(t *testing.T) {
		f := newOfferTableFixture(t)
		fill(f, offerTestA)
		f.advance(31 * time.Minute)
		free(t, f, offerTestA, capOfferID(9999))
	})
	t.Run("endAgent", func(t *testing.T) {
		f := newOfferTableFixture(t)
		fill(f, offerTestA)
		f.table.endAgent(offerTestA, f.now)
		free(t, f, offerTestA, capOfferID(9999))
	})
}

// TestOfferTableConcurrentCap checks that concurrent admits never exceed a cap.
func TestOfferTableConcurrentCap(t *testing.T) {
	f := newOfferTableFixture(t)
	side := capPeerSide(0)
	const n = 200
	var wg sync.WaitGroup
	var mu sync.Mutex
	admitted := 0
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			err := f.table.admit(f.capEntry(side, outgoing, offerTestA, 1, capOfferID(i)), f.now)
			if err == nil {
				mu.Lock()
				admitted++
				mu.Unlock()
				return
			}
			var ce *offerCapError
			if !errors.As(err, &ce) {
				t.Errorf("concurrent admit %d = %v, want the agent cap", i, err)
			}
		}(i)
	}
	wg.Wait()
	if admitted != maxOffersPerAgentDir {
		t.Fatalf("concurrent admits admitted %d, want the cap %d", admitted, maxOffersPerAgentDir)
	}
}

// TestOfferTableInFlightAnswerCounts checks that an entry whose decline is still
// in flight keeps counting toward its sending Broker's cap, so the restore after
// a definite failure never exceeds the cap.
func TestOfferTableInFlightAnswerCounts(t *testing.T) {
	f := newOfferTableFixture(t)
	side := capPeerSide(0)
	ids := make([]string, maxIncomingPerSendingBroker)
	for i := range ids {
		ids[i] = capOfferID(i)
		if err := f.table.admit(f.capEntry(side, incoming, offerTestB, 2, ids[i]), f.now); err != nil {
			t.Fatalf("admit %d: %v", i, err)
		}
	}
	const msgID = "00000000-0000-4000-8000-000000000001"
	other := "other [111111]@f"
	pre, paired, finish, failed := f.table.prepareAnswer(offerTestB, ids[0], other, declineMsg(ids[0]), true, msgID, f.now)
	if failed != "" {
		t.Fatalf("prepareAnswer: %s", failed)
	}
	if finish == nil {
		t.Fatal("the decline ended nothing")
	}
	// The ended entry still counts while its hand-off is in flight.
	wantCap(t, f.table.admit(f.capEntry(side, incoming, offerTestB, 2, capOfferID(99)), f.now), capSendingBrokerPerAgent)
	// A definite failure restores it without ever exceeding the cap.
	f.table.revoke(pre, paired, msgID, "decline")
	f.table.mu.Lock()
	open := len(f.table.entries)
	f.table.mu.Unlock()
	if open != maxIncomingPerSendingBroker {
		t.Fatalf("restoring left %d open entries, want %d", open, maxIncomingPerSendingBroker)
	}
	// Once the result is determined, the reservation is released.
	const secondID = "00000000-0000-4000-8000-000000000002"
	pre, paired, _, failed = f.table.prepareAnswer(offerTestB, ids[0], other, declineMsg(ids[0]), true, secondID, f.now)
	if failed != "" {
		t.Fatalf("second prepareAnswer: %s", failed)
	}
	f.table.completeEnd(pre, paired)
	if err := f.table.admit(f.capEntry(side, incoming, offerTestB, 2, capOfferID(99)), f.now); err != nil {
		t.Fatalf("the released slot was not admitted after the result: %v", err)
	}
}

// testAnswerSourceIsLocal picks the sending side the "Sent by" table allows for a
// test's answer and direction.
func testAnswerSourceIsLocal(m *localpb.FileMessage, from offerDir) bool {
	switch m.GetKind().(type) {
	case *localpb.FileMessage_Content:
		return from == outgoing
	case *localpb.FileMessage_Accept, *localpb.FileMessage_Decline:
		return from == incoming
	case *localpb.FileMessage_Result:
		switch m.GetResult().GetOutcome() {
		case "completed":
			return from == incoming
		case "failed":
			switch m.GetResult().GetReason() {
			case "source_changed":
				return from == outgoing
			case "token_rejected", "size_mismatch", "checksum_mismatch", "write_failed", "no_space":
				return from == incoming
			}
		}
	}
	return false
}

// TestOfferTableLocalRateIgnoresBandwidth checks that a same-Broker entry's
// total bound assumes 64 KiB/s and never reads files.bandwidth, while a peer
// entry follows the lower rate.
func TestOfferTableLocalRateIgnoresBandwidth(t *testing.T) {
	f := newOfferTableFixture(t)
	f.table.bandwidth = func() float64 { return 1 }
	if got := f.table.transferRateFor(localOfferSide); got != 65536 {
		t.Fatalf("local rate = %v, want 65536", got)
	}
	if got := f.table.transferRateFor(offerSide(testFingerprint)); got != 1 {
		t.Fatalf("peer rate = %v, want 1", got)
	}
	id := "11111111-2222-4333-8444-555555555555"
	out := f.localEntry(id, outgoing, offerTestA, offerTestB)
	in := f.localEntry(id, incoming, offerTestB, offerTestA)
	for _, e := range []*offerEntry{&out, &in} {
		e.state = offerStateAccepted
		e.acceptedAt = f.now
		// Keep the progress bound far away so the total bound decides.
		e.lastToReceiver = f.now.Add(24 * time.Hour)
	}
	if err := f.table.admitPair(out, in, f.now); err != nil {
		t.Fatalf("admitPair: %v", err)
	}
	got := f.table.deadlineLocked(f.table.entries[out.key])
	want := f.now.Add(saturatingAdd(durationForSize(forwardedBytes(out.size), 65536), 5*time.Minute))
	if !got.Equal(want) {
		t.Fatalf("local deadline = %v, want %v at 64 KiB/s regardless of files.bandwidth", got, want)
	}
	f.table.bandwidth = func() float64 { return 1 << 20 }
	if got2 := f.table.deadlineLocked(f.table.entries[out.key]); !got2.Equal(want) {
		t.Fatalf("local deadline after bandwidth change = %v, want %v", got2, want)
	}
}

// TestOfferTableAcceptSetsDirectCopyState checks that an accepted local pair
// with a LocalDirectCopy block records direct copy on both entries and accepts
// source_changed from the receiving side.
func TestOfferTableAcceptSetsDirectCopyState(t *testing.T) {
	const id = "11111111-2222-4333-8444-555555555555"
	accept := &localpb.FileMessage{OfferId: id, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{
		Token: make([]byte, 32),
		Key:   make([]byte, 32),
		LocalDirectCopy: &localpb.LocalDirectCopy{
			SocketPath: "/home/alice/dc.sock",
			Token:      make([]byte, 32),
		},
	}}}
	build := func(t *testing.T) (*offerTableFixture, offerEntry) {
		f := newOfferTableFixture(t)
		out := f.localEntry(id, outgoing, offerTestA, offerTestB)
		in := f.localEntry(id, incoming, offerTestB, offerTestA)
		for _, e := range []*offerEntry{&out, &in} {
			e.delivery = "channel"
			e.size = 1000
		}
		if err := f.table.admitPair(out, in, f.now); err != nil {
			t.Fatalf("admitPair: %v", err)
		}
		return f, in
	}

	t.Run("with direct copy", func(t *testing.T) {
		f, in := build(t)
		if _, _, _, member := f.table.prepareAnswer(offerTestB, id, in.other, accept, true, "m1", f.now); member != "" {
			t.Fatalf("accept failed: %s", member)
		}
		if out := f.table.entries[offerKey{side: localOfferSide, sender: string(offerTestA), offerID: id, dir: outgoing}]; out == nil || !out.directCopy {
			t.Fatalf("outgoing entry directCopy = %+v, want true", out)
		}
		if e := f.table.entries[in.key]; e == nil || !e.directCopy {
			t.Fatalf("incoming entry directCopy = %+v, want true", e)
		}
		result := &localpb.FileMessage{OfferId: id, Kind: &localpb.FileMessage_Result{Result: &localpb.FileResult{Outcome: "failed", Reason: "source_changed"}}}
		if _, _, _, member := f.table.prepareAnswer(offerTestB, id, in.other, result, true, "m2", f.now); member != "" {
			t.Fatalf("source_changed from the receiver refused: %s", member)
		}
	})
	t.Run("without direct copy", func(t *testing.T) {
		f, in := build(t)
		plain := &localpb.FileMessage{OfferId: id, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: make([]byte, 32), Key: make([]byte, 32)}}}
		if _, _, _, member := f.table.prepareAnswer(offerTestB, id, in.other, plain, true, "m1", f.now); member != "" {
			t.Fatalf("accept failed: %s", member)
		}
		result := &localpb.FileMessage{OfferId: id, Kind: &localpb.FileMessage_Result{Result: &localpb.FileResult{Outcome: "failed", Reason: "source_changed"}}}
		if _, _, _, member := f.table.prepareAnswer(offerTestB, id, in.other, result, true, "m2", f.now); member != "kind" {
			t.Fatalf("source_changed from the receiver member = %q, want kind", member)
		}
	})
}

// TestDirectCopyDeadlineKeepsTotalAfterFinalProgress checks that once the
// receiving adapter reports the whole file verified, the progress deadline no
// longer ends the entry at resume_window, and a completed result after a long
// publication is accepted.
func TestDirectCopyDeadlineKeepsTotalAfterFinalProgress(t *testing.T) {
	const id = "11111111-2222-4333-8444-555555555555"
	f := newOfferTableFixture(t)
	out := f.localEntry(id, outgoing, offerTestA, offerTestB)
	in := f.localEntry(id, incoming, offerTestB, offerTestA)
	for _, e := range []*offerEntry{&out, &in} {
		e.delivery = "channel"
		e.size = 1000
		e.state = offerStateAccepted
		e.acceptedAt = f.now
		e.lastToReceiver = f.now
		e.directCopy = true
	}
	if err := f.table.admitPair(out, in, f.now); err != nil {
		t.Fatalf("admitPair: %v", err)
	}
	caller := Caller{UID: 1000, PID: 101}
	if err := f.table.reportProgress(offerTestB, id, in.size, caller, f.now); err != nil {
		t.Fatalf("final progress: %v", err)
	}
	entry := f.table.entries[in.key]
	want := f.now.Add(saturatingAdd(durationForSize(forwardedBytes(in.size), 65536), 5*time.Minute))
	if got := f.table.deadlineLocked(entry); !got.Equal(want) {
		t.Fatalf("deadline after final progress = %v, want total %v", got, want)
	}
	f.advance(5*time.Minute + time.Second)
	var finished []finishedTransfer
	f.table.expireLocked(f.now, &finished)
	if len(finished) != 0 {
		t.Fatalf("finished entries = %+v, want none before the total deadline", finished)
	}
	if _, ok := f.table.entries[in.key]; !ok {
		t.Fatal("the entry expired at resume_window after final progress")
	}
	result := &localpb.FileMessage{OfferId: id, Kind: &localpb.FileMessage_Result{Result: &localpb.FileResult{Outcome: "completed", Bytes: in.size}}}
	_, _, done, failed := f.table.prepareAnswer(offerTestB, id, in.other, result, true, "m-done", f.now)
	if failed != "" {
		t.Fatalf("completed result after publication past resume_window refused: %s", failed)
	}
	if done == nil || done.outcome != "completed" {
		t.Fatalf("finished result = %+v, want completed", done)
	}
}
