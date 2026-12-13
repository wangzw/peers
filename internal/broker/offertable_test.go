package broker

import (
	"bytes"
	"encoding/json"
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
		account:      "alice",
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
		account:      "bob",
		other:        "peer [cccccc]@ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
		delivery:     "inline",
		size:         100,
		state:        offerStateOffered,
		offeredAt:    f.now,
		offersUntil:  f.now.Add(30 * time.Minute),
	}
}

func declineMsg(offerID string) *localpb.FileMessage {
	return &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Decline{Decline: &localpb.FileDecline{Reason: "declined"}}}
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
	f.advance(30*time.Minute + time.Second)
	if _, ok := f.table.entryFor(offerTestB, id); ok {
		t.Fatal("the offered entry outlived its lifetime")
	}
	if len(f.table.tombstones) != 1 {
		t.Fatalf("expiry left %d tombstones, want 1", len(f.table.tombstones))
	}

	// Accepted: the resume window ends it, and a record toward the receiver
	// resets the clock; the total lifetime bounds it anyway.
	f = newOfferTableFixture(t)
	e = f.peerEntry(id, "peer [cccccc]@ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff")
	e.size = 65536 * 600 // a 10-minute total lifetime plus the resume window
	if err := f.table.admit(e, f.now); err != nil {
		t.Fatalf("admit: %v", err)
	}
	if _, err := f.table.apply(e.key, acceptMsg(id), incoming, f.now); err != nil {
		t.Fatalf("accept: %v", err)
	}
	f.advance(4 * time.Minute)
	f.table.passedToReceiver(e.key, f.now)
	f.advance(4 * time.Minute)
	if _, ok := f.table.entryFor(offerTestB, id); !ok {
		t.Fatal("the entry expired although a record passed within the resume window")
	}
	f.advance(2 * time.Minute)
	if _, ok := f.table.entryFor(offerTestB, id); ok {
		t.Fatal("the entry outlived the resume window")
	}

	f = newOfferTableFixture(t)
	e = f.peerEntry(id, "peer [cccccc]@ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff")
	e.size = 65536 * 10 // a 10-second total lifetime plus the resume window
	if err := f.table.admit(e, f.now); err != nil {
		t.Fatalf("admit: %v", err)
	}
	if _, err := f.table.apply(e.key, acceptMsg(id), incoming, f.now); err != nil {
		t.Fatalf("accept: %v", err)
	}
	f.advance(5 * time.Minute)
	f.table.passedToReceiver(e.key, f.now)
	f.advance(20 * time.Second)
	if _, ok := f.table.entryFor(offerTestB, id); ok {
		t.Fatal("the entry outlived its total lifetime")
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

// TestOfferTableAcceptedFor checks the lookup #844 and #845 use.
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

// TestOfferTableDurationBounds checks ruling 52a and 52b: an offer's entry is
// capped by files.offer_lifetime, and derived durations saturate.
func TestOfferTableDurationBounds(t *testing.T) {
	f := newOfferTableFixture(t)
	if got := f.table.offeredUntil(f.now, uint64(math.MaxInt64)); !got.Equal(f.now.Add(30 * time.Minute)) {
		t.Fatalf("offeredUntil with a huge expires_in_ms = %v, want the 30-minute lifetime", got)
	}
	if got := durationFromMillis(uint64(math.MaxInt64)); got != maxDuration {
		t.Fatalf("durationFromMillis(max) = %v, want the saturation", got)
	}
	if got := durationForSize(maxFileSize); got != maxDuration {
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
}

// TestOfferTableContentAndAcceptRules checks ruling 52c and 52d: inline
// content's file part must match the entry, and an accept's key must match the
// offer's delivery.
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
