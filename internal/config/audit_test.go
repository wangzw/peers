package config

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
	"unicode/utf8"

	"golang.org/x/sys/unix"
)

const auditTestClockText = "2026-11-18T12:00:00.123456789Z"

const auditTestSecretKey = "pairing.static_key"

func auditTestClock(t *testing.T) time.Time {
	t.Helper()
	when, err := time.Parse(time.RFC3339Nano, auditTestClockText)
	if err != nil {
		t.Fatalf("parse test clock: %v", err)
	}
	return when
}

func newAuditTestLog(t *testing.T, dirMode os.FileMode) (*auditLog, string, *bytes.Buffer) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "data", "audit.log")
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	clock := auditTestClock(t)
	log, err := openAuditWithDirMode(path, dirMode, func() time.Time { return clock }, logger)
	if err != nil {
		t.Fatalf("open audit log: %v", err)
	}
	t.Cleanup(func() {
		if err := log.close(); err != nil {
			t.Errorf("close audit log: %v", err)
		}
	})
	return log, path, &logs
}

func testFingerprint(seed byte) [32]byte {
	var fingerprint [32]byte
	for i := range fingerprint {
		fingerprint[i] = seed + byte(i)
	}
	return fingerprint
}

// TestREQBrokerConfig006_SetWritesAudit checks that a config_set event
// round-trips through the file with its time, actor, account, key and typed old
// and new values.
func TestREQBrokerConfig006_SetWritesAudit(t *testing.T) {
	log, path, _ := newAuditTestLog(t, 0o700)
	when := auditTestClock(t)
	oldValue := Value{Kind: KindString, String: "old"}
	newValue := Value{Kind: KindString, String: "new"}

	err := log.append(Event{
		Time:    when,
		Event:   EventConfigSet,
		Actor:   "buildbox.ana/ana",
		Account: "ana",
		Key:     "broker.alias",
		Old:     &oldValue,
		New:     &newValue,
	})
	if err != nil {
		t.Fatalf("append config_set: %v", err)
	}

	events, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("got %d events, want 1", len(events))
	}
	got := events[0]
	if !got.Time.Equal(when) {
		t.Errorf("time = %s, want %s", got.Time, when)
	}
	if got.Event != EventConfigSet {
		t.Errorf("event = %q, want %q", got.Event, EventConfigSet)
	}
	if got.Actor != "buildbox.ana/ana" || got.Account != "ana" {
		t.Errorf("actor/account = %q/%q", got.Actor, got.Account)
	}
	if got.Key != "broker.alias" {
		t.Errorf("key = %q", got.Key)
	}
	if got.Old == nil || !reflect.DeepEqual(*got.Old, oldValue) {
		t.Errorf("old = %#v, want %#v", got.Old, oldValue)
	}
	if got.New == nil || !reflect.DeepEqual(*got.New, newValue) {
		t.Errorf("new = %#v, want %#v", got.New, newValue)
	}
	if got.Count != 0 {
		t.Errorf("count = %d, want 0 for an unmerged record", got.Count)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read file: %v", err)
	}
	if !strings.Contains(string(data), `"event":"config_set"`) {
		t.Errorf("raw record does not contain the event name: %s", data)
	}
	if !strings.Contains(string(data), `"kind":"string"`) {
		t.Errorf("raw record does not carry the value kind: %s", data)
	}
}

// TestREQBrokerConfig006_SecretAuditOnlyKey checks that a secret key's
// config_set and config_file_changed records keep only the key and never carry
// old or new values.
func TestREQBrokerConfig006_SecretAuditOnlyKey(t *testing.T) {
	log, path, _ := newAuditTestLog(t, 0o700)
	const sentinel = "SENTINEL-secret-value-0123456789"
	oldValue := Value{Kind: KindString, String: sentinel}
	newValue := Value{Kind: KindString, String: sentinel}
	for _, kind := range []EventKind{EventConfigSet, EventConfigFileChanged} {
		if err := log.append(Event{
			Time:  auditTestClock(t).Add(time.Duration(len(kind)) * time.Second),
			Event: kind,
			Key:   auditTestSecretKey,
			Old:   &oldValue,
			New:   &newValue,
		}); err != nil {
			t.Fatalf("append %s: %v", kind, err)
		}
	}

	events, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("got %d events, want 2", len(events))
	}
	for _, event := range events {
		if event.Key != auditTestSecretKey {
			t.Errorf("key = %q, want %q", event.Key, auditTestSecretKey)
		}
		if event.Old != nil || event.New != nil {
			t.Errorf("secret record carried old/new: %#v %#v", event.Old, event.New)
		}
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read file: %v", err)
	}
	if bytes.Contains(data, []byte(sentinel)) {
		t.Errorf("secret value was written to the audit log")
	}
}

// TestREQBrokerConfig007_AllEventKinds checks that every event kind is written
// and read back in order.
func TestREQBrokerConfig007_AllEventKinds(t *testing.T) {
	log, _, _ := newAuditTestLog(t, 0o700)
	kinds := []EventKind{
		EventConfigSet,
		EventConfigFileChanged,
		EventPairingKeyCreated,
		EventPairingSucceeded,
		EventPairingFailed,
		EventLinkUp,
		EventLinkDown,
		EventUnpaired,
		EventConnectionRejected,
		EventRejectedByPeer,
		EventLocalAliasAssigned,
		EventConfigRejected,
		EventUpdateApplied,
		EventUpdateFailed,
	}
	base := auditTestClock(t)
	for index, kind := range kinds {
		if err := log.append(Event{
			Time:  base.Add(time.Duration(index) * time.Second),
			Event: kind,
		}); err != nil {
			t.Fatalf("append %q: %v", kind, err)
		}
	}

	events, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	if len(events) != len(kinds) {
		t.Fatalf("got %d events, want %d", len(events), len(kinds))
	}
	for index, kind := range kinds {
		if events[index].Event != kind {
			t.Errorf("event[%d] = %q, want %q", index, events[index].Event, kind)
		}
	}
}

// TestAuditRefusalEventKindsRoundTrip checks that the refusal event kinds
// written through Audit with an empty merge key reach ReadAudit with their kind
// and stay unmerged.
func TestAuditRefusalEventKindsRoundTrip(t *testing.T) {
	c, _ := newValueCore(t, "", "")
	installCoreForTest(t, c)

	kinds := []EventKind{EventAddressListRefused, EventCardInvalid}
	for _, kind := range kinds {
		Audit(Event{
			Event: kind,
			Peer:  &PeerRef{Fingerprint: testFingerprint(0x90)},
		})
	}

	events, err := ReadAudit(time.Time{}, 0)
	if err != nil {
		t.Fatalf("ReadAudit: %v", err)
	}
	seen := make(map[EventKind]bool, len(events))
	for _, event := range events {
		seen[event.Event] = true
		if event.Event == EventAddressListRefused || event.Event == EventCardInvalid {
			if event.Count != 0 {
				t.Errorf("%q record count = %d, want 0 for an unmerged record", event.Event, event.Count)
			}
		}
	}
	for _, kind := range kinds {
		if !seen[kind] {
			t.Errorf("ReadAudit returned no %q record: %+v", kind, events)
		}
	}
}

// TestREQBrokerConfig007_ActorAccountPeer checks that the actor, account and
// peer fields round-trip, with an empty alias for a rejected connection.
func TestREQBrokerConfig007_ActorAccountPeer(t *testing.T) {
	log, _, _ := newAuditTestLog(t, 0o700)
	fingerprint := testFingerprint(0x10)
	when := auditTestClock(t)
	if err := log.append(Event{
		Time:    when,
		Event:   EventPairingSucceeded,
		Actor:   "buildbox.ana/ana",
		Account: "ana",
		Peer:    &PeerRef{Fingerprint: fingerprint, Alias: "peer-17443"},
	}); err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := log.append(Event{
		Time:   when.Add(time.Second),
		Event:  EventConnectionRejected,
		Peer:   &PeerRef{Fingerprint: testFingerprint(0x40)},
		Detail: "unknown fingerprint",
	}); err != nil {
		t.Fatalf("append: %v", err)
	}

	events, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("got %d events, want 2", len(events))
	}
	if events[0].Actor != "buildbox.ana/ana" || events[0].Account != "ana" {
		t.Errorf("actor/account = %q/%q", events[0].Actor, events[0].Account)
	}
	if events[0].Peer == nil {
		t.Fatal("peer is nil")
	}
	if events[0].Peer.Fingerprint != fingerprint {
		t.Errorf("fingerprint = %x, want %x", events[0].Peer.Fingerprint, fingerprint)
	}
	if events[0].Peer.Alias != "peer-17443" {
		t.Errorf("alias = %q", events[0].Peer.Alias)
	}
	if events[1].Peer == nil || events[1].Peer.Alias != "" {
		t.Errorf("rejected connection peer = %#v, want an empty alias", events[1].Peer)
	}
	if events[1].Detail != "unknown fingerprint" {
		t.Errorf("detail = %q", events[1].Detail)
	}
}

// TestREQBrokerConfig008_SecretNeverPersisted checks that a secret value never
// reaches the audit file or the run log.
func TestREQBrokerConfig008_SecretNeverPersisted(t *testing.T) {
	log, path, logs := newAuditTestLog(t, 0o700)
	const sentinel = "PAIRING-KEY-SENTINEL-0123456789abcdef"
	when := auditTestClock(t)

	if err := log.append(Event{
		Time:  when,
		Event: EventConfigSet,
		Key:   auditTestSecretKey,
		Old:   &Value{Kind: KindString, String: sentinel},
		New:   &Value{Kind: KindString, String: sentinel},
	}); err != nil {
		t.Fatalf("append config_set: %v", err)
	}
	if err := log.append(Event{
		Time:  when.Add(time.Second),
		Event: EventConfigFileChanged,
		Key:   auditTestSecretKey,
		Old:   &Value{Kind: KindSecret, SecretIsSet: true},
		New:   &Value{Kind: KindSecret, SecretIsSet: true},
	}); err != nil {
		t.Fatalf("append config_file_changed: %v", err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read file: %v", err)
	}
	if bytes.Contains(data, []byte(sentinel)) {
		t.Fatalf("sentinel secret appears in the audit file")
	}
	if bytes.Contains(logs.Bytes(), []byte(sentinel)) {
		t.Fatalf("sentinel secret appears in the run log")
	}
	events, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	for _, event := range events {
		if event.Old != nil || event.New != nil {
			t.Errorf("secret event carries old/new: %#v %#v", event.Old, event.New)
		}
	}
}

// TestREQBrokerConfig008_NoMessageBodyField checks that a record carries only
// the allowed fields and no message body.
func TestREQBrokerConfig008_NoMessageBodyField(t *testing.T) {
	log, path, _ := newAuditTestLog(t, 0o700)
	if err := log.append(Event{
		Time:   auditTestClock(t),
		Event:  EventLinkUp,
		Detail: "connection reset",
	}); err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := log.append(Event{
		Time:  auditTestClock(t).Add(time.Second),
		Event: EventLinkDown,
	}); err != nil {
		t.Fatalf("append: %v", err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read file: %v", err)
	}
	allowed := map[string]bool{
		"time": true, "event": true, "actor": true, "account": true,
		"peer": true, "key": true, "old": true, "new": true,
		"count": true, "detail": true,
	}
	for _, line := range bytes.Split(bytes.TrimSpace(data), []byte{'\n'}) {
		var record map[string]json.RawMessage
		if err := json.Unmarshal(line, &record); err != nil {
			t.Fatalf("decode record: %v", err)
		}
		for field := range record {
			if !allowed[field] {
				t.Errorf("audit record has unexpected field %q", field)
			}
		}
		for _, forbidden := range []string{"body", "message", "payload", "content"} {
			if _, ok := record[forbidden]; ok {
				t.Errorf("audit record has forbidden field %q", forbidden)
			}
		}
	}
}

// TestREQBrokerConfig009_ReadAuditSinceAndOrder checks that read sorts by time,
// filters at or after since, and keeps file order for equal timestamps.
func TestREQBrokerConfig009_ReadAuditSinceAndOrder(t *testing.T) {
	log, _, _ := newAuditTestLog(t, 0o700)
	base := auditTestClock(t)
	for _, offset := range []time.Duration{2 * time.Minute, 0, time.Minute} {
		if err := log.append(Event{
			Time:   base.Add(offset),
			Event:  EventLinkUp,
			Detail: offset.String(),
		}); err != nil {
			t.Fatalf("append: %v", err)
		}
	}

	events, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	if len(events) != 3 {
		t.Fatalf("got %d events, want 3", len(events))
	}
	for index := 1; index < len(events); index++ {
		if events[index].Time.Before(events[index-1].Time) {
			t.Fatalf("events are not in ascending time order: %s before %s",
				events[index].Time, events[index-1].Time)
		}
	}

	since := base.Add(time.Minute)
	filtered, err := log.read(since, 0)
	if err != nil {
		t.Fatalf("read audit log with since: %v", err)
	}
	if len(filtered) != 2 {
		t.Fatalf("got %d events at or after since, want 2", len(filtered))
	}
	if filtered[0].Time.Before(since) {
		t.Errorf("first filtered time %s is before since %s", filtered[0].Time, since)
	}

	if err := log.append(Event{Time: base, Event: EventLinkDown, Detail: "first"}); err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := log.append(Event{Time: base, Event: EventLinkDown, Detail: "second"}); err != nil {
		t.Fatalf("append: %v", err)
	}
	events, err = log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	var sameTime []string
	for _, event := range events {
		if event.Time.Equal(base) && event.Event == EventLinkDown {
			sameTime = append(sameTime, event.Detail)
		}
	}
	if !reflect.DeepEqual(sameTime, []string{"first", "second"}) {
		t.Errorf("equal-time order = %v, want [first second]", sameTime)
	}
}

// TestConfigAuditMergeCount checks that rejected connections from one
// fingerprint merge into one counted record while a later event or another
// fingerprint stays separate.
func TestConfigAuditMergeCount(t *testing.T) {
	log, _, _ := newAuditTestLog(t, 0o700)
	base := auditTestClock(t)
	fingerprint := testFingerprint(0x20)
	peer := &PeerRef{Fingerprint: fingerprint}
	for _, offset := range []time.Duration{0, 5 * time.Minute, 9*time.Minute + 59*time.Second} {
		if err := log.append(Event{Time: base.Add(offset), Event: EventConnectionRejected, Peer: peer}); err != nil {
			t.Fatalf("append: %v", err)
		}
	}
	if err := log.append(Event{Time: base.Add(21 * time.Minute), Event: EventConnectionRejected, Peer: peer}); err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := log.append(Event{
		Time:  base.Add(time.Minute),
		Event: EventConnectionRejected,
		Peer:  &PeerRef{Fingerprint: testFingerprint(0x60)},
	}); err != nil {
		t.Fatalf("append: %v", err)
	}

	events, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	if len(events) != 3 {
		t.Fatalf("got %d events, want 3 (one merged group, one later record, one other peer)", len(events))
	}
	if events[0].Count != 3 {
		t.Errorf("first group count = %d, want 3", events[0].Count)
	}
	if events[1].Count != 0 {
		t.Errorf("later record count = %d, want 0", events[1].Count)
	}
	if events[2].Count != 0 {
		t.Errorf("other peer count = %d, want 0", events[2].Count)
	}
}

// TestConfigAuditMergePairingFailed checks that pairing failures with the same
// merge key merge, while an empty key or a different source stays separate.
func TestConfigAuditMergePairingFailed(t *testing.T) {
	log, _, _ := newAuditTestLog(t, 0o700)
	base := auditTestClock(t)
	for _, offset := range []time.Duration{0, time.Minute, 2 * time.Minute} {
		if err := log.append(Event{
			Time:     base.Add(offset),
			Event:    EventPairingFailed,
			MergeKey: "fp:abc",
			Detail:   "too many attempts",
		}); err != nil {
			t.Fatalf("append: %v", err)
		}
	}
	if err := log.append(Event{
		Time:   base.Add(3 * time.Minute),
		Event:  EventPairingFailed,
		Detail: "bad key",
	}); err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := log.append(Event{
		Time:     base.Add(4 * time.Minute),
		Event:    EventPairingFailed,
		MergeKey: "fp:def",
	}); err != nil {
		t.Fatalf("append: %v", err)
	}

	events, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	if len(events) != 3 {
		t.Fatalf("got %d events, want 3", len(events))
	}
	if events[0].Count != 3 {
		t.Errorf("merged count = %d, want 3", events[0].Count)
	}
	if events[1].Count != 0 || events[2].Count != 0 {
		t.Errorf("unmerged records have counts %d and %d", events[1].Count, events[2].Count)
	}
}

// TestConfigAuditMergePairingFailedByReason checks that two pairing failures
// from one source with different reasons keep separate counted records.
func TestConfigAuditMergePairingFailedByReason(t *testing.T) {
	log, _, _ := newAuditTestLog(t, 0o700)
	base := auditTestClock(t)
	details := []string{"try later", "version incompatible", "try later", "version incompatible"}
	for i, detail := range details {
		if err := log.append(Event{
			Time:     base.Add(time.Duration(i) * time.Minute),
			Event:    EventPairingFailed,
			MergeKey: "source:192.0.2.10/32",
			Detail:   detail,
		}); err != nil {
			t.Fatalf("append: %v", err)
		}
	}

	events, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("got %d events, want 2 (one merged record per reason)", len(events))
	}
	counts := make(map[string]uint64, len(events))
	for _, event := range events {
		counts[event.Detail] = event.Count
	}
	for _, detail := range []string{"try later", "version incompatible"} {
		if got := counts[detail]; got != 2 {
			t.Errorf("merged count for %q = %d, want 2; events = %+v", detail, got, events)
		}
	}
}

// TestConfigAuditMergeKeyNotPersisted checks that the merge key reaches neither
// the audit file nor a read record.
func TestConfigAuditMergeKeyNotPersisted(t *testing.T) {
	log, path, _ := newAuditTestLog(t, 0o700)
	base := auditTestClock(t)
	for _, offset := range []time.Duration{0, auditMergeWindow + time.Minute} {
		if err := log.append(Event{
			Time:     base.Add(offset),
			Event:    EventPairingFailed,
			MergeKey: "source:192.0.2.10",
		}); err != nil {
			t.Fatalf("append: %v", err)
		}
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read file: %v", err)
	}
	if bytes.Contains(data, []byte("merge")) || bytes.Contains(data, []byte("192.0.2.10")) {
		t.Fatalf("merge key was persisted to the audit file: %s", data)
	}

	events, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("got %d events, want 2", len(events))
	}
	for _, event := range events {
		if event.MergeKey != "" {
			t.Errorf("ReadAudit returned the internal merge key %q", event.MergeKey)
		}
	}
}

// auditRefusalCase names one refusal event kind and the merge key its writer
// supplies.
type auditRefusalCase struct {
	kind     EventKind
	mergeKey string
	detail   string
}

func auditRefusalCases() []auditRefusalCase {
	return []auditRefusalCase{
		{
			kind:     EventAddressListRefused,
			mergeKey: "peer:" + strings.Repeat("ab", 32),
			detail:   "advertised address list exceeds 8 direct or 4 relay items",
		},
		{
			kind:     EventCardInvalid,
			mergeKey: "publisher:" + strings.Repeat("cd", 32),
			detail:   "card advertised address list exceeds 8 direct or 4 relay items",
		},
	}
}

// TestConfigAuditMergeRefusalEventsBySource checks that many refusals from one
// peer or many invalid cards of one publisher read back as one counted record,
// both while the window is open and after it is flushed.
func TestConfigAuditMergeRefusalEventsBySource(t *testing.T) {
	for _, spec := range auditRefusalCases() {
		t.Run(string(spec.kind), func(t *testing.T) {
			log, path, clock, timers, _ := newAuditTestLogAt(t)
			base := auditTestClock(t)
			const total = 100
			for index := 0; index < total; index++ {
				if err := log.append(Event{
					Time:     base.Add(time.Duration(index) * time.Second),
					Event:    spec.kind,
					MergeKey: spec.mergeKey,
					Detail:   spec.detail,
					Peer:     &PeerRef{Fingerprint: testFingerprint(0x40)},
				}); err != nil {
					t.Fatalf("append event %d: %v", index, err)
				}
			}

			pending, err := log.read(time.Time{}, 0)
			if err != nil {
				t.Fatalf("read the open window: %v", err)
			}
			if len(pending) != 1 || pending[0].Count != total {
				t.Fatalf("open window = %+v, want one record with count %d", pending, total)
			}
			if pending[0].Event != spec.kind {
				t.Errorf("open window kind = %q, want %q", pending[0].Event, spec.kind)
			}

			clock.Advance(auditMergeWindow)
			timers.fireAll()

			records := auditFileRecords(t, path)
			if len(records) != 1 {
				t.Fatalf("file has %d records, want one flushed record", len(records))
			}
			if records[0].Count != total {
				t.Errorf("flushed count = %d, want %d", records[0].Count, total)
			}
			if !records[0].Time.Equal(base) {
				t.Errorf("flushed time = %s, want the first event's time %s", records[0].Time, base)
			}
			if records[0].Event != spec.kind {
				t.Errorf("flushed kind = %q, want %q", records[0].Event, spec.kind)
			}
		})
	}
}

// TestConfigAuditMergeRefusalSeparatesKeys checks that two peers or two
// publishers get a record each and a single event gets no count.
func TestConfigAuditMergeRefusalSeparatesKeys(t *testing.T) {
	log, path, clock, timers, _ := newAuditTestLogAt(t)
	base := auditTestClock(t)
	for _, spec := range auditRefusalCases() {
		for _, suffix := range []string{":one", ":two"} {
			if err := log.append(Event{
				Time:     base,
				Event:    spec.kind,
				MergeKey: spec.mergeKey + suffix,
				Detail:   spec.detail,
			}); err != nil {
				t.Fatalf("append %s: %v", spec.kind, err)
			}
		}
	}
	clock.Advance(auditMergeWindow)
	timers.fireAll()

	records := auditFileRecords(t, path)
	if len(records) != 4 {
		t.Fatalf("file has %d records, want four separate windows", len(records))
	}
	for _, record := range records {
		if record.Count != 0 {
			t.Errorf("record %+v has count %d, want a single event without a count", record, record.Count)
		}
	}
}

// TestConfigAuditMergeRefusalSeparatesKinds checks that the event kind takes
// part in the merge key, so one key string under both kinds stays two records.
func TestConfigAuditMergeRefusalSeparatesKinds(t *testing.T) {
	log, _, clock, timers, _ := newAuditTestLogAt(t)
	base := auditTestClock(t)
	shared := "peer:" + strings.Repeat("ab", 32)
	for _, spec := range auditRefusalCases() {
		if err := log.append(Event{
			Time:     base,
			Event:    spec.kind,
			MergeKey: shared,
			Detail:   spec.detail,
		}); err != nil {
			t.Fatalf("append %s: %v", spec.kind, err)
		}
	}
	clock.Advance(auditMergeWindow)
	timers.fireAll()

	events, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("got %d records, want one per kind: %+v", len(events), events)
	}
}

// TestConfigAuditMergeRefusalWindowDoesNotSlide checks that later refusals do
// not extend the window past ten minutes from its first event.
func TestConfigAuditMergeRefusalWindowDoesNotSlide(t *testing.T) {
	log, path, clock, timers, _ := newAuditTestLogAt(t)
	base := auditTestClock(t)
	spec := auditRefusalCases()[0]
	for _, offset := range []time.Duration{0, 6 * time.Minute, 11 * time.Minute} {
		if err := log.append(Event{
			Time:     base.Add(offset),
			Event:    spec.kind,
			MergeKey: spec.mergeKey,
			Detail:   spec.detail,
		}); err != nil {
			t.Fatalf("append at %s: %v", offset, err)
		}
	}
	clock.Advance(2*auditMergeWindow + time.Minute)
	timers.fireAll()

	records := auditFileRecords(t, path)
	if len(records) != 2 {
		t.Fatalf("file has %d records, want the first window and a new one", len(records))
	}
	if records[0].Count != 2 || !records[0].Time.Equal(base) {
		t.Errorf("first record = time %s count %d, want time %s count 2",
			records[0].Time, records[0].Count, base)
	}
	if records[1].Count != 0 || !records[1].Time.Equal(base.Add(11*time.Minute)) {
		t.Errorf("second record = time %s count %d, want time %s count 0",
			records[1].Time, records[1].Count, base.Add(11*time.Minute))
	}
}

// TestConfigAuditMergeRefusalSummaryPerKind checks that each refusal kind past
// the ordinary-window cap gets its own counted "other sources" summary.
func TestConfigAuditMergeRefusalSummaryPerKind(t *testing.T) {
	log, path, clock, timers, _ := newAuditTestLogAt(t)
	base := auditTestClock(t)
	for index := 0; index < auditMaxPendingWindows; index++ {
		if err := log.append(Event{
			Time:     base,
			Event:    EventConnectionRejected,
			MergeKey: fmt.Sprintf("source:203.0.113.%d/32", index),
		}); err != nil {
			t.Fatalf("append window %d: %v", index, err)
		}
	}
	for _, spec := range auditRefusalCases() {
		for index := 0; index < 2; index++ {
			if err := log.append(Event{
				Time:     base,
				Event:    spec.kind,
				MergeKey: fmt.Sprintf("%s:%d", spec.mergeKey, index),
				Detail:   spec.detail,
			}); err != nil {
				t.Fatalf("append %s: %v", spec.kind, err)
			}
		}
	}
	clock.Advance(auditMergeWindow)
	timers.fireAll()

	records := auditFileRecords(t, path)
	if len(records) != auditMaxPendingWindows+2 {
		t.Fatalf("file has %d records, want %d ordinary windows and two summaries",
			len(records), auditMaxPendingWindows)
	}
	summaries := make(map[EventKind]uint64, 2)
	for _, record := range records {
		if record.Detail != auditOverflowDetail {
			continue
		}
		if record.Peer != nil {
			t.Errorf("%q summary peer = %+v, want no peer", record.Event, record.Peer)
		}
		summaries[record.Event] = record.Count
	}
	for _, spec := range auditRefusalCases() {
		if got := summaries[spec.kind]; got != 2 {
			t.Errorf("%q summary count = %d, want 2", spec.kind, got)
		}
	}
}

// TestConfigAuditMergeRefusalEmptyKeyUnmerged checks that a refusal event
// without a merge key is written as it arrives.
func TestConfigAuditMergeRefusalEmptyKeyUnmerged(t *testing.T) {
	log, path, _, _, _ := newAuditTestLogAt(t)
	base := auditTestClock(t)
	for _, spec := range auditRefusalCases() {
		for _, offset := range []time.Duration{0, time.Minute} {
			if err := log.append(Event{
				Time:   base.Add(offset),
				Event:  spec.kind,
				Detail: spec.detail,
			}); err != nil {
				t.Fatalf("append %s: %v", spec.kind, err)
			}
		}
	}

	records := auditFileRecords(t, path)
	if len(records) != 4 {
		t.Fatalf("file has %d records, want four written immediately", len(records))
	}
	for _, record := range records {
		if record.Count != 0 {
			t.Errorf("record %+v has count %d, want no count", record, record.Count)
		}
	}
}

// TestConfigAuditMergeRefusalKeyNotPersisted checks that a refusal merge key
// reaches neither the audit file nor a returned record.
func TestConfigAuditMergeRefusalKeyNotPersisted(t *testing.T) {
	log, path, clock, timers, _ := newAuditTestLogAt(t)
	base := auditTestClock(t)
	for _, spec := range auditRefusalCases() {
		for _, offset := range []time.Duration{0, time.Minute} {
			if err := log.append(Event{
				Time:     base.Add(offset),
				Event:    spec.kind,
				MergeKey: spec.mergeKey,
				Detail:   spec.detail,
			}); err != nil {
				t.Fatalf("append %s: %v", spec.kind, err)
			}
		}
	}

	events, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	for _, event := range events {
		if event.MergeKey != "" {
			t.Errorf("ReadAudit returned the internal merge key %q", event.MergeKey)
		}
	}

	clock.Advance(auditMergeWindow)
	timers.fireAll()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read file: %v", err)
	}
	for _, spec := range auditRefusalCases() {
		if bytes.Contains(data, []byte(spec.mergeKey)) {
			t.Fatalf("%q merge key was persisted to the audit file: %s", spec.kind, data)
		}
	}
}

// TestConfigAuditConnectionRejectedBySource checks that rejected connections
// sharing a source merge key become one record counting all three.
func TestConfigAuditConnectionRejectedBySource(t *testing.T) {
	log, _, _ := newAuditTestLog(t, 0o700)
	base := auditTestClock(t)
	for index := 0; index < 3; index++ {
		if err := log.append(Event{
			Time:     base.Add(time.Duration(index) * time.Minute),
			Event:    EventConnectionRejected,
			MergeKey: "source:192.0.2.10",
		}); err != nil {
			t.Fatalf("append: %v", err)
		}
	}
	events, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	if len(events) != 1 || events[0].Count != 3 {
		t.Fatalf("got %d events with count %d, want 1 event with count 3",
			len(events), events[0].Count)
	}
}

// TestConfigAuditMergeClockRollback checks that an event whose time is earlier
// than the open window starts a new record.
func TestConfigAuditMergeClockRollback(t *testing.T) {
	log, _, _ := newAuditTestLog(t, 0o700)
	base := auditTestClock(t)
	peer := &PeerRef{Fingerprint: testFingerprint(0x30)}
	if err := log.append(Event{Time: base, Event: EventConnectionRejected, Peer: peer}); err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := log.append(Event{Time: base.Add(-time.Minute), Event: EventConnectionRejected, Peer: peer}); err != nil {
		t.Fatalf("append: %v", err)
	}
	events, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("got %d events, want 2 (clock rollback starts a new record)", len(events))
	}
}

func auditFileRecords(t *testing.T, path string) []Event {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read audit file: %v", err)
	}
	var events []Event
	for _, line := range bytes.Split(bytes.TrimSpace(data), []byte{'\n'}) {
		if len(line) == 0 {
			continue
		}
		event, err := decodeEvent(line)
		if err != nil {
			t.Fatalf("decode audit record %q: %v", line, err)
		}
		events = append(events, event)
	}
	return events
}

// TestConfigAuditMergeHoldsEventsInMemory checks that a window's events stay in
// memory until it closes while read still returns the pending record.
func TestConfigAuditMergeHoldsEventsInMemory(t *testing.T) {
	log, path, _ := newAuditTestLog(t, 0o700)
	base := auditTestClock(t)
	peer := &PeerRef{Fingerprint: testFingerprint(0x70)}
	for _, offset := range []time.Duration{0, time.Minute, 2 * time.Minute} {
		if err := log.append(Event{Time: base.Add(offset), Event: EventConnectionRejected, Peer: peer}); err != nil {
			t.Fatalf("append: %v", err)
		}
	}

	if records := auditFileRecords(t, path); len(records) != 0 {
		t.Fatalf("file has %d records before the window closed, want 0", len(records))
	}

	events, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("got %d events, want 1 pending merged record", len(events))
	}
	if events[0].Count != 3 {
		t.Errorf("pending record count = %d, want 3", events[0].Count)
	}
	if !events[0].Time.Equal(base) {
		t.Errorf("pending record time = %s, want the first event's time %s", events[0].Time, base)
	}
}

// TestConfigAuditMergeWindowStartsAtFirstEvent checks that the window is
// anchored at the first event, not chained from each adjacent event.
func TestConfigAuditMergeWindowStartsAtFirstEvent(t *testing.T) {
	log, path, _ := newAuditTestLog(t, 0o700)
	base := auditTestClock(t)
	peer := &PeerRef{Fingerprint: testFingerprint(0x71)}
	for _, offset := range []time.Duration{0, 6 * time.Minute, 12 * time.Minute} {
		if err := log.append(Event{Time: base.Add(offset), Event: EventConnectionRejected, Peer: peer}); err != nil {
			t.Fatalf("append: %v", err)
		}
	}

	records := auditFileRecords(t, path)
	if len(records) != 1 {
		t.Fatalf("file has %d records, want the expired window's one record", len(records))
	}
	if records[0].Count != 2 {
		t.Errorf("expired window count = %d, want 2", records[0].Count)
	}
	if !records[0].Time.Equal(base) {
		t.Errorf("expired window time = %s, want %s", records[0].Time, base)
	}

	events, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("got %d events, want the expired window and the new pending window", len(events))
	}
	if events[0].Count != 2 || !events[0].Time.Equal(base) {
		t.Errorf("first event = time %s count %d, want time %s count 2", events[0].Time, events[0].Count, base)
	}
	if events[1].Count != 0 || !events[1].Time.Equal(base.Add(12*time.Minute)) {
		t.Errorf("second event = time %s count %d, want time %s count 0",
			events[1].Time, events[1].Count, base.Add(12*time.Minute))
	}
}

// TestConfigAuditMergeWindowIncludesBoundary checks that events exactly one
// merge window apart share the window.
func TestConfigAuditMergeWindowIncludesBoundary(t *testing.T) {
	log, path, _ := newAuditTestLog(t, 0o700)
	base := auditTestClock(t)
	peer := &PeerRef{Fingerprint: testFingerprint(0x72)}
	for _, offset := range []time.Duration{0, auditMergeWindow} {
		if err := log.append(Event{Time: base.Add(offset), Event: EventConnectionRejected, Peer: peer}); err != nil {
			t.Fatalf("append: %v", err)
		}
	}
	if records := auditFileRecords(t, path); len(records) != 0 {
		t.Fatalf("file has %d records, want both events held in one open window", len(records))
	}
	events, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	if len(events) != 1 || events[0].Count != 2 {
		t.Fatalf("got %d events with counts %v, want one record with count 2", len(events), auditCounts(events))
	}
}

// TestConfigAuditCloseFlushesPendingCount checks that Close writes the
// accumulated count to the file.
func TestConfigAuditCloseFlushesPendingCount(t *testing.T) {
	log, path, _ := newAuditTestLog(t, 0o700)
	base := auditTestClock(t)
	peer := &PeerRef{Fingerprint: testFingerprint(0x73)}
	for _, offset := range []time.Duration{0, time.Minute} {
		if err := log.append(Event{Time: base.Add(offset), Event: EventConnectionRejected, Peer: peer}); err != nil {
			t.Fatalf("append: %v", err)
		}
	}
	if records := auditFileRecords(t, path); len(records) != 0 {
		t.Fatalf("file has %d records before close, want 0", len(records))
	}
	if err := log.close(); err != nil {
		t.Fatalf("close audit log: %v", err)
	}

	records := auditFileRecords(t, path)
	if len(records) != 1 {
		t.Fatalf("file has %d records after close, want 1", len(records))
	}
	if records[0].Count != 2 {
		t.Errorf("flushed record count = %d, want 2", records[0].Count)
	}
	if !records[0].Time.Equal(base) {
		t.Errorf("flushed record time = %s, want %s", records[0].Time, base)
	}
}

type auditTestClockControl struct {
	mu  sync.Mutex
	now time.Time
}

func (c *auditTestClockControl) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *auditTestClockControl) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

type auditTestTimers struct {
	mu        sync.Mutex
	durations []time.Duration
	callbacks []func()
}

func (t *auditTestTimers) afterFunc(d time.Duration, f func()) auditTimer {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.durations = append(t.durations, d)
	t.callbacks = append(t.callbacks, f)
	return auditTestTimer{}
}

type auditTestTimer struct{}

func (auditTestTimer) Stop() {}

func (t *auditTestTimers) fireAll() {
	t.mu.Lock()
	callbacks := append([]func(){}, t.callbacks...)
	t.callbacks = nil
	t.mu.Unlock()
	for _, callback := range callbacks {
		callback()
	}
}

// TestConfigAuditWindowExpiryFlushesThroughTimer checks that the timer seam
// fires the expiry callback and appends the accumulated count.
func TestConfigAuditWindowExpiryFlushesThroughTimer(t *testing.T) {
	base := auditTestClock(t)
	clock := &auditTestClockControl{now: base}
	timers := &auditTestTimers{}
	path := filepath.Join(t.TempDir(), "data", "audit.log")
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	log, err := openAudit(path, clock.Now, logger)
	if err != nil {
		t.Fatalf("open audit log: %v", err)
	}
	log.afterFunc = timers.afterFunc
	t.Cleanup(func() { _ = log.close() })

	peer := &PeerRef{Fingerprint: testFingerprint(0x75)}
	for _, offset := range []time.Duration{0, time.Minute} {
		if err := log.append(Event{Time: base.Add(offset), Event: EventConnectionRejected, Peer: peer}); err != nil {
			t.Fatalf("append: %v", err)
		}
	}
	if records := auditFileRecords(t, path); len(records) != 0 {
		t.Fatalf("file has %d records before the window expired, want 0", len(records))
	}

	timers.mu.Lock()
	armed := append([]time.Duration{}, timers.durations...)
	timers.mu.Unlock()
	if len(armed) != 1 {
		t.Fatalf("window scheduled %d timers, want 1", len(armed))
	}
	if armed[0] != auditMergeWindow {
		t.Errorf("timer delay = %s, want %s", armed[0], auditMergeWindow)
	}

	clock.Advance(auditMergeWindow)
	timers.fireAll()

	records := auditFileRecords(t, path)
	if len(records) != 1 {
		t.Fatalf("file has %d records after the window expired, want 1", len(records))
	}
	if records[0].Count != 2 {
		t.Errorf("flushed record count = %d, want 2", records[0].Count)
	}
	if !records[0].Time.Equal(base) {
		t.Errorf("flushed record time = %s, want %s", records[0].Time, base)
	}
	events, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	if len(events) != 1 || events[0].Count != 2 {
		t.Fatalf("read returned %d events with counts %v, want one record with count 2",
			len(events), auditCounts(events))
	}
}

// TestConfigAuditTimerEarlyFireRearmsUntilDeadline checks that an early firing
// arms a timer for the remaining time and the window is still written without a
// later event.
func TestConfigAuditTimerEarlyFireRearmsUntilDeadline(t *testing.T) {
	log, path, clock, timers, _ := newAuditTestLogAt(t)
	base := clock.Now()
	if err := log.append(Event{
		Time:     base,
		Event:    EventConnectionRejected,
		MergeKey: "source:203.0.113.7/32",
	}); err != nil {
		t.Fatalf("append connection_rejected: %v", err)
	}

	clock.Advance(auditMergeWindow - time.Nanosecond)
	timers.fireAll()
	if records := auditFileRecords(t, path); len(records) != 0 {
		t.Fatalf("file has %d records before the deadline, want 0", len(records))
	}

	timers.mu.Lock()
	armed := append([]time.Duration{}, timers.durations...)
	timers.mu.Unlock()
	if len(armed) != 2 {
		t.Fatalf("early firing armed %d timers in total, want 2", len(armed))
	}
	if armed[1] != time.Nanosecond {
		t.Errorf("re-armed timer delay = %s, want the remaining %s", armed[1], time.Nanosecond)
	}

	clock.Advance(time.Nanosecond)
	timers.fireAll()
	records := auditFileRecords(t, path)
	if len(records) != 1 {
		t.Fatalf("file has %d records after the deadline with no further events, want 1", len(records))
	}
	if !records[0].Time.Equal(base) {
		t.Errorf("flushed record time = %s, want %s", records[0].Time, base)
	}
}

// TestConfigAuditTimerStaleCallbackIgnoredAfterReschedule checks that a stale
// timer callback does nothing and only the current callback re-arms.
func TestConfigAuditTimerStaleCallbackIgnoredAfterReschedule(t *testing.T) {
	log, path, clock, timers, _ := newAuditTestLogAt(t)
	base := clock.Now()

	if err := log.append(Event{
		Time:     base.Add(time.Minute),
		Event:    EventConnectionRejected,
		MergeKey: "source:203.0.113.10/32",
	}); err != nil {
		t.Fatalf("append the later window: %v", err)
	}
	if err := log.append(Event{
		Time:     base,
		Event:    EventConnectionRejected,
		MergeKey: "source:203.0.113.11/32",
	}); err != nil {
		t.Fatalf("append the earlier window: %v", err)
	}

	timers.mu.Lock()
	armed := append([]time.Duration{}, timers.durations...)
	timers.mu.Unlock()
	if len(armed) != 2 {
		t.Fatalf("scheduling armed %d timers, want 2", len(armed))
	}
	if armed[0] != auditMergeWindow+time.Minute {
		t.Errorf("first timer delay = %s, want %s", armed[0], auditMergeWindow+time.Minute)
	}
	if armed[1] != auditMergeWindow {
		t.Errorf("replacement timer delay = %s, want %s", armed[1], auditMergeWindow)
	}

	timers.fireAll()

	if records := auditFileRecords(t, path); len(records) != 0 {
		t.Fatalf("stale callback flushed %d records before the deadline, want 0", len(records))
	}
	timers.mu.Lock()
	armed = append([]time.Duration{}, timers.durations...)
	timers.mu.Unlock()
	if len(armed) != 3 {
		t.Fatalf("firing the stale and current callbacks armed %d timers in total, want 3 (one re-arm)",
			len(armed))
	}
	if armed[2] != auditMergeWindow {
		t.Errorf("re-armed timer delay = %s, want %s", armed[2], auditMergeWindow)
	}
	log.mu.Lock()
	due := log.timerDue
	hasTimer := log.timer != nil
	log.mu.Unlock()
	if !hasTimer || !due.Equal(base.Add(auditMergeWindow)) {
		t.Fatalf("after firing, timer due = %s (armed %v), want %s", due, hasTimer, base.Add(auditMergeWindow))
	}
}

// TestConfigAuditReadMergesFileAndPendingInTimeOrder checks that a pending
// window opened before a written record still comes first.
func TestConfigAuditReadMergesFileAndPendingInTimeOrder(t *testing.T) {
	log, _, _ := newAuditTestLog(t, 0o700)
	base := auditTestClock(t)
	peer := &PeerRef{Fingerprint: testFingerprint(0x74)}
	if err := log.append(Event{Time: base.Add(5 * time.Minute), Event: EventLinkUp}); err != nil {
		t.Fatalf("append link_up: %v", err)
	}
	for _, offset := range []time.Duration{0, time.Minute} {
		if err := log.append(Event{Time: base.Add(offset), Event: EventConnectionRejected, Peer: peer}); err != nil {
			t.Fatalf("append connection_rejected: %v", err)
		}
	}

	events, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("got %d events, want 2", len(events))
	}
	if !events[0].Time.Equal(base) || events[0].Count != 2 {
		t.Errorf("first event = time %s count %d, want time %s count 2",
			events[0].Time, events[0].Count, base)
	}
	if !events[1].Time.Equal(base.Add(5*time.Minute)) || events[1].Event != EventLinkUp {
		t.Errorf("second event = time %s kind %q, want the written link_up at %s",
			events[1].Time, events[1].Event, base.Add(5*time.Minute))
	}
}

func auditCounts(events []Event) []uint64 {
	counts := make([]uint64, len(events))
	for index, event := range events {
		counts[index] = event.Count
	}
	return counts
}

// TestConfigAuditAppendOnlyFile checks that flushing a merged window only
// appends and leaves every existing byte in place.
func TestConfigAuditAppendOnlyFile(t *testing.T) {
	log, path, _ := newAuditTestLog(t, 0o700)
	base := auditTestClock(t)
	if err := log.append(Event{Time: base, Event: EventLinkUp}); err != nil {
		t.Fatalf("append: %v", err)
	}
	first, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read file: %v", err)
	}
	if len(first) == 0 {
		t.Fatal("first append produced an empty file")
	}

	peer := &PeerRef{Fingerprint: testFingerprint(0x50)}
	for _, offset := range []time.Duration{time.Minute, 2 * time.Minute, 20 * time.Minute} {
		if err := log.append(Event{
			Time:  base.Add(offset),
			Event: EventConnectionRejected,
			Peer:  peer,
		}); err != nil {
			t.Fatalf("append: %v", err)
		}
		if _, err := log.read(time.Time{}, 0); err != nil {
			t.Fatalf("read: %v", err)
		}
	}
	if err := log.close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read file: %v", err)
	}
	if !bytes.HasPrefix(after, first) {
		t.Fatalf("flushing or reading rewrote the existing audit bytes")
	}
	if len(after) <= len(first) {
		t.Fatalf("audit file did not grow: %d then %d bytes", len(first), len(after))
	}
	records := auditFileRecords(t, path)
	if len(records) != 3 {
		t.Fatalf("file has %d records, want link_up, one merged window and one later record", len(records))
	}
	if records[1].Count != 2 || !records[1].Time.Equal(base.Add(time.Minute)) {
		t.Errorf("merged record = time %s count %d, want time %s count 2",
			records[1].Time, records[1].Count, base.Add(time.Minute))
	}
}

// TestConfigAuditFileMode checks that a new audit file is created with mode
// 0600 and its directory with 0700.
func TestConfigAuditFileMode(t *testing.T) {
	log, path, _ := newAuditTestLog(t, 0o700)
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat audit log: %v", err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Errorf("audit file mode = %04o, want 0600", got)
	}
	dirInfo, err := os.Stat(filepath.Dir(path))
	if err != nil {
		t.Fatalf("stat audit directory: %v", err)
	}
	if got := dirInfo.Mode().Perm(); got != 0o700 {
		t.Errorf("audit directory mode = %04o, want 0700", got)
	}
	if err := log.append(Event{Time: auditTestClock(t), Event: EventLinkUp}); err != nil {
		t.Fatalf("append: %v", err)
	}
}

// TestConfigAuditPreservesExistingFileMode checks that opening an existing
// system-style audit file outside a state directory keeps its mode.
func TestConfigAuditPreservesExistingFileMode(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "audit.log")
	if err := os.WriteFile(path, nil, 0o640); err != nil {
		t.Fatalf("seed audit log: %v", err)
	}
	if err := os.Chmod(path, 0o640); err != nil {
		t.Fatalf("chmod audit log: %v", err)
	}
	log, err := openAudit(path, time.Now, slog.Default())
	if err != nil {
		t.Fatalf("open audit log: %v", err)
	}
	defer func() { _ = log.close() }()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat audit log: %v", err)
	}
	if got := info.Mode().Perm(); got != 0o640 {
		t.Errorf("existing audit file mode = %04o, want 0640", got)
	}
}

// TestAuditLogRepairedWhenOpenedFromStateDirectory checks that a 0644 audit
// file in the state directory is tightened to 0600 at Load with one
// mode_repaired line.
func TestAuditLogRepairedWhenOpenedFromStateDirectory(t *testing.T) {
	home := t.TempDir()
	dataDir := filepath.Join(home, ".peers")
	mkdir(t, dataDir, 0o700)
	stateDir := filepath.Join(dataDir, "state")
	mkdir(t, stateDir, 0o700)
	auditPath := filepath.Join(stateDir, "audit.log")
	if err := os.WriteFile(auditPath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(auditPath, 0o644); err != nil {
		t.Fatal(err)
	}
	rec := &recordHandler{}
	c := newLoadTestCore(t, home, oneRoute(t, "192.0.2.20"))
	c.logger = slog.New(rec)
	if err := c.load(ModeUser, ""); err != nil {
		t.Fatalf("load() error = %v", err)
	}
	if c.paths.AuditLog != auditPath {
		t.Fatalf("AuditLog = %q, want %q", c.paths.AuditLog, auditPath)
	}
	assertFilePerm(t, auditPath, 0o600)
	repairs := ownedModeRepairedRecords(rec.snapshot())
	if len(repairs) != 1 {
		t.Fatalf("mode_repaired records = %d, want 1 for the audit log", len(repairs))
	}
	attrs := ownedRecordAttrs(repairs[0])
	if attrs["path"] != auditPath || attrs["old_mode"] != "0644" || attrs["new_mode"] != "0600" {
		t.Errorf("mode_repaired attrs = %v, want the audit log tightened from 0644 to 0600", attrs)
	}
}

// TestAuditLogRecreatesRemovedStateDirectoryOnWrite checks that a state
// directory removed between two writes is recreated with mode 0700 by the next
// write, which goes to a new audit.log, and nothing is written to the removed
// file.
func TestAuditLogRecreatesRemovedStateDirectoryOnWrite(t *testing.T) {
	home := t.TempDir()
	dataDir := filepath.Join(home, ".peers")
	mkdir(t, dataDir, 0o700)
	rec := &recordHandler{}
	c := newLoadTestCore(t, home, oneRoute(t, "192.0.2.20"))
	c.logger = slog.New(rec)
	if err := c.load(ModeUser, ""); err != nil {
		t.Fatalf("load() error = %v", err)
	}
	stateDir := c.paths.StateDir
	base := auditTestClock(t)
	c.auditAppend(Event{Time: base, Event: EventLinkUp, Detail: "first"})
	if got := auditFileRecords(t, c.paths.AuditLog); len(got) != 1 || got[0].Detail != "first" {
		t.Fatalf("audit.log before removal holds %+v, want the first record", got)
	}

	moved := filepath.Join(home, "state-removed")
	if err := os.Rename(stateDir, moved); err != nil {
		t.Fatalf("removing the state directory: %v", err)
	}
	if _, err := os.Lstat(stateDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("state directory after removal = %v, want not exist", err)
	}

	c.auditAppend(Event{Time: base.Add(time.Second), Event: EventLinkUp, Detail: "second"})

	assertDirMode(t, stateDir, 0o700)
	if got := auditFileRecords(t, filepath.Join(stateDir, "audit.log")); len(got) != 1 || got[0].Detail != "second" {
		t.Fatalf("recreated audit.log holds %+v, want only the second record", got)
	}
	if got := auditFileRecords(t, filepath.Join(moved, "audit.log")); len(got) != 1 || got[0].Detail != "first" {
		t.Fatalf("removed audit.log holds %+v, want only the first record", got)
	}
}

// TestAuditLogRecreatesStateDirectoryDuringFailedRotation checks that when
// a rotation failed its create and the state directory is then removed, the
// next record recreates the state directory and a new audit.log instead of
// writing to the unlinked file.
func TestAuditLogRecreatesStateDirectoryDuringFailedRotation(t *testing.T) {
	parent := t.TempDir()
	stateDir := filepath.Join(parent, "state")
	paths := PathSet{
		DataDir:  parent,
		StateDir: stateDir,
		AuditLog: filepath.Join(stateDir, "audit.log"),
	}
	clock := &auditTestClockControl{now: auditTestClock(t)}
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	log, err := openAuditForPaths(paths, clock.Now, logger)
	if err != nil {
		t.Fatalf("open audit log: %v", err)
	}
	t.Cleanup(func() { _ = log.close() })
	log.limits = func() auditLimits { return auditLimits{maxBytes: 300, keep: 1} }

	original := auditRotateOpenFile
	failCreate := true
	auditRotateOpenFile = func(name string, mode os.FileMode, logger *slog.Logger, repair bool) (*os.File, error) {
		if failCreate {
			return nil, errors.New("injected create failure")
		}
		return original(name, mode, logger, repair)
	}
	t.Cleanup(func() { auditRotateOpenFile = original })

	base := auditTestClock(t)
	next := 0
	write := func() {
		t.Helper()
		if err := log.append(Event{
			Time:   base.Add(time.Duration(next) * time.Second),
			Event:  EventLinkUp,
			Detail: rotationDetail(next),
		}); err != nil {
			t.Fatalf("append %d: %v", next, err)
		}
		next++
	}
	rotated := false
	for i := 0; i < 20; i++ {
		write()
		if _, err := os.Stat(paths.AuditLog); errors.Is(err, os.ErrNotExist) {
			rotated = true
			break
		}
	}
	if !rotated {
		t.Fatal("rotation did not fail its create")
	}
	if got := strings.Count(logs.String(), "config_audit_rotate_failed"); got != 1 {
		t.Fatalf("rotation failures logged %d times, want 1", got)
	}
	if err := os.Remove(filepath.Join(stateDir, "audit.log.1")); err != nil {
		t.Fatalf("removing the renamed audit log: %v", err)
	}
	if err := os.Remove(stateDir); err != nil {
		t.Fatalf("removing the state directory: %v", err)
	}
	failCreate = false
	write()

	assertDirMode(t, stateDir, 0o700)
	records := auditFileRecords(t, paths.AuditLog)
	if len(records) != 1 || records[0].Detail != rotationDetail(next-1) {
		t.Fatalf("recreated audit.log holds %+v, want only the newest record", records)
	}
	if log.rotateStage != rotateIdle {
		t.Errorf("rotateStage = %v after reopening, want idle", log.rotateStage)
	}
	if got := strings.Count(logs.String(), "config_audit_rotate_failed"); got != 1 {
		t.Errorf("rotation failures logged %d times, want 1", got)
	}
}

// TestAuditLogWriteFailsWhenStateDirectoryIsAFile checks that replacing the
// state directory with a regular file makes the write complete without
// writing anything and logs the error.
func TestAuditLogWriteFailsWhenStateDirectoryIsAFile(t *testing.T) {
	home := t.TempDir()
	dataDir := filepath.Join(home, ".peers")
	mkdir(t, dataDir, 0o700)
	rec := &recordHandler{}
	c := newLoadTestCore(t, home, oneRoute(t, "192.0.2.20"))
	c.logger = slog.New(rec)
	if err := c.load(ModeUser, ""); err != nil {
		t.Fatalf("load() error = %v", err)
	}
	stateDir := c.paths.StateDir
	base := auditTestClock(t)
	c.auditAppend(Event{Time: base, Event: EventLinkUp, Detail: "first"})
	moved := filepath.Join(home, "state-removed")
	if err := os.Rename(stateDir, moved); err != nil {
		t.Fatalf("removing the state directory: %v", err)
	}
	if err := os.WriteFile(stateDir, []byte("blocked"), 0o600); err != nil {
		t.Fatalf("replacing the state directory with a file: %v", err)
	}

	c.auditAppend(Event{Time: base.Add(time.Second), Event: EventLinkUp, Detail: "second"})

	if got := auditFileRecords(t, filepath.Join(moved, "audit.log")); len(got) != 1 || got[0].Detail != "first" {
		t.Fatalf("the old audit.log holds %+v, want only the first record", got)
	}
	if data, err := os.ReadFile(stateDir); err != nil || string(data) != "blocked" {
		t.Fatalf("the file at the state directory = %q, %v; want it unchanged", data, err)
	}
	logged := false
	for _, r := range rec.snapshot() {
		if r.Level != slog.LevelError {
			continue
		}
		if path, ok := recordStringAttr(r, "path"); ok && path == c.paths.AuditLog {
			logged = true
		}
	}
	if !logged {
		t.Fatalf("the run log holds no error for %s: %v", c.paths.AuditLog, rec.snapshot())
	}
}

// TestConfigAuditMalformedLineSkipped checks that undecodable lines are skipped
// with an error log entry and the readable records survive.
func TestConfigAuditMalformedLineSkipped(t *testing.T) {
	log, path, logs := newAuditTestLog(t, 0o700)
	base := auditTestClock(t)
	if err := log.append(Event{Time: base, Event: EventLinkUp}); err != nil {
		t.Fatalf("append: %v", err)
	}

	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatalf("open for raw append: %v", err)
	}
	if _, err := file.WriteString("{\"time\":\"not-a-time\",\"event\":\"link_up\"}\n"); err != nil {
		t.Fatalf("write bad line: %v", err)
	}
	if _, err := file.WriteString("truncated-json\n"); err != nil {
		t.Fatalf("write bad line: %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatalf("close raw append: %v", err)
	}

	if err := log.append(Event{Time: base.Add(time.Second), Event: EventLinkDown}); err != nil {
		t.Fatalf("append: %v", err)
	}
	events, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("got %d events, want 2", len(events))
	}
	if !strings.Contains(logs.String(), "skipping unreadable audit record") {
		t.Errorf("bad lines were skipped without an error log entry: %s", logs.String())
	}
}

// TestConfigAuditUnknownEventKindDropped checks that an unknown event kind is
// refused, nothing is written and the drop is logged.
func TestConfigAuditUnknownEventKindDropped(t *testing.T) {
	log, path, logs := newAuditTestLog(t, 0o700)
	if err := log.append(Event{Time: auditTestClock(t), Event: EventKind("bogus")}); err == nil {
		t.Fatal("append of an unknown event kind returned no error")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read file: %v", err)
	}
	if len(bytes.TrimSpace(data)) != 0 {
		t.Errorf("unknown event kind was written: %s", data)
	}
	if !strings.Contains(logs.String(), "config_audit_unknown_kind") {
		t.Errorf("drop was not logged: %s", logs.String())
	}
}

// TestConfigAuditZeroTimeUsesClock checks that an event without a time takes
// the injected clock's time.
func TestConfigAuditZeroTimeUsesClock(t *testing.T) {
	log, _, _ := newAuditTestLog(t, 0o700)
	if err := log.append(Event{Event: EventLinkUp}); err != nil {
		t.Fatalf("append: %v", err)
	}
	events, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("got %d events, want 1", len(events))
	}
	if !events[0].Time.Equal(auditTestClock(t)) {
		t.Errorf("time = %s, want the injected clock %s", events[0].Time, auditTestClock(t))
	}
}

// TestConfigAuditValueKindsRoundTrip checks that every value kind survives
// encoding and decoding unchanged.
func TestConfigAuditValueKindsRoundTrip(t *testing.T) {
	log, _, _ := newAuditTestLog(t, 0o700)
	cases := []Value{
		{Kind: KindString, String: "hello"},
		{Kind: KindBool, Bool: true},
		{Kind: KindBool, Bool: false},
		{Kind: KindInt, Int: -42},
		{Kind: KindDuration, Duration: 90 * time.Second},
		{Kind: KindStringList, Strings: []string{"a", "b"}},
	}
	base := auditTestClock(t)
	for index, value := range cases {
		value := value
		if err := log.append(Event{
			Time:  base.Add(time.Duration(index) * time.Second),
			Event: EventConfigSet,
			Key:   "broker.alias",
			New:   &value,
		}); err != nil {
			t.Fatalf("append %#v: %v", value, err)
		}
	}
	events, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	if len(events) != len(cases) {
		t.Fatalf("got %d events, want %d", len(events), len(cases))
	}
	for index, want := range cases {
		if events[index].New == nil {
			t.Fatalf("event %d has no new value", index)
		}
		if !reflect.DeepEqual(*events[index].New, want) {
			t.Errorf("event %d value = %#v, want %#v", index, *events[index].New, want)
		}
	}
}

// TestConfigAuditValueKindSetExcludesUnset checks that the unset kind is
// refused by both encoding and decoding.
func TestConfigAuditValueKindSetExcludesUnset(t *testing.T) {
	if _, err := encodeValue(Value{Kind: KindUnset}); err == nil {
		t.Error("encodeValue accepted KindUnset")
	}
	if _, err := decodeValue(wireValue{Kind: "unset"}); err == nil {
		t.Error("decodeValue accepted the unset kind")
	}
}

// TestConfigAuditCloseIsIdempotent checks that a second Close succeeds and a
// later append or read returns an error.
func TestConfigAuditCloseIsIdempotent(t *testing.T) {
	log, _, _ := newAuditTestLog(t, 0o700)
	if err := log.close(); err != nil {
		t.Fatalf("first close: %v", err)
	}
	if err := log.close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
	if err := log.append(Event{Time: auditTestClock(t), Event: EventLinkUp}); err == nil {
		t.Fatal("append after close returned no error")
	}
	if _, err := log.read(time.Time{}, 0); err == nil {
		t.Fatal("read after close returned no error")
	}
}

// TestConfigAuditCloseConcurrentWithAudit checks that Audit and ReadAudit may
// run while Close clears the audit pointer, and a later read returns
// ErrNotLoaded.
func TestConfigAuditCloseConcurrentWithAudit(t *testing.T) {
	c, _ := newWatchCore(t, "broker:\n  alias: old\n", false, nil)
	var logs bytes.Buffer
	c.logger = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	when := auditTestClock(t)

	const workers = 8
	const perWorker = 200
	var wait sync.WaitGroup
	start := make(chan struct{})
	for worker := 0; worker < workers; worker++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			<-start
			for index := 0; index < perWorker; index++ {
				c.auditAppend(Event{Time: when, Event: EventLinkUp})
				_, _ = c.readAudit(time.Time{}, 0)
			}
		}()
	}
	wait.Add(1)
	go func() {
		defer wait.Done()
		<-start
		c.close()
	}()
	close(start)
	wait.Wait()

	if _, err := c.readAudit(time.Time{}, 0); err != ErrNotLoaded {
		t.Fatalf("ReadAudit after Close = %v, want ErrNotLoaded", err)
	}
}

// TestConfigAuditConcurrentAppendAndRead checks that concurrent appends and
// reads keep every record on its own line and readable.
func TestConfigAuditConcurrentAppendAndRead(t *testing.T) {
	log, path, _ := newAuditTestLog(t, 0o700)
	const writers = 6
	const perWriter = 40
	base := auditTestClock(t)

	var wait sync.WaitGroup
	errs := make(chan error, writers)
	for writer := 0; writer < writers; writer++ {
		writer := writer
		wait.Add(1)
		go func() {
			defer wait.Done()
			for index := 0; index < perWriter; index++ {
				when := base.Add(time.Duration(writer*perWriter+index) * time.Second)
				if err := log.append(Event{Time: when, Event: EventLinkUp}); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	stop := make(chan struct{})
	var readers sync.WaitGroup
	for reader := 0; reader < 2; reader++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if _, err := log.read(time.Time{}, 0); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	wait.Wait()
	close(stop)
	readers.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent operation: %v", err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read file: %v", err)
	}
	if got := bytes.Count(data, []byte{'\n'}); got != writers*perWriter {
		t.Fatalf("file has %d lines, want %d", got, writers*perWriter)
	}
	events, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	if len(events) != writers*perWriter {
		t.Fatalf("read %d events, want %d", len(events), writers*perWriter)
	}
}

// TestConfigAuditRepairsMissingTrailingNewline checks that a partial final line
// gets a newline so a later record lands on its own line.
func TestConfigAuditRepairsMissingTrailingNewline(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.log")
	when := auditTestClock(t)
	first, err := encodeEvent(Event{Time: when, Event: EventLinkUp})
	if err != nil {
		t.Fatalf("encode first record: %v", err)
	}
	if len(first) == 0 || first[len(first)-1] != '\n' {
		t.Fatalf("encoded record does not end with a newline: %q", first)
	}
	partial := []byte(`{"time":"2026-11-18T12:00:01.000000000Z","event":"link_`)
	if err := os.WriteFile(path, append(append([]byte(nil), first...), partial...), 0o600); err != nil {
		t.Fatal(err)
	}

	log, err := openAudit(path, func() time.Time { return when }, testLogger())
	if err != nil {
		t.Fatalf("open audit log: %v", err)
	}
	second := Event{Time: when.Add(time.Second), Event: EventLinkDown}
	if err := log.append(second); err != nil {
		t.Fatalf("append after the partial line: %v", err)
	}
	if err := log.close(); err != nil {
		t.Fatalf("close audit log: %v", err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := bytes.Split(data, []byte{'\n'})
	if len(lines) != 4 || len(lines[3]) != 0 {
		t.Fatalf("file has %d line segments %q, want first record, partial tail, second record and a final newline", len(lines), data)
	}
	if !bytes.Equal(lines[1], partial) {
		t.Errorf("partial tail changed from %q to %q; the log must stay append-only", partial, lines[1])
	}
	event, err := decodeEvent(lines[2])
	if err != nil {
		t.Fatalf("the appended record is not on its own decodable line: %v (%q)", err, lines[2])
	}
	if event.Event != EventLinkDown || !event.Time.Equal(second.Time) {
		t.Errorf("appended record = %+v, want %+v", event, second)
	}
}

// TestConfigAuditKeepsTerminatedFileUnchanged checks that opening a log that
// already ends with a newline leaves it unchanged.
func TestConfigAuditKeepsTerminatedFileUnchanged(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.log")
	when := auditTestClock(t)
	first, err := encodeEvent(Event{Time: when, Event: EventLinkUp})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, first, 0o600); err != nil {
		t.Fatal(err)
	}
	log, err := openAudit(path, func() time.Time { return when }, testLogger())
	if err != nil {
		t.Fatalf("open audit log: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(data, first) {
		t.Errorf("opening a terminated log changed it:\nbefore %q\nafter  %q", first, data)
	}
	if err := log.close(); err != nil {
		t.Fatal(err)
	}
}

// TestConfigAuditAfterCloseIsLogged checks that an event produced after Close
// is reported to the run log.
func TestConfigAuditAfterCloseIsLogged(t *testing.T) {
	c, _ := newNCCore(t, "broker:\n  alias: old\n", nil)
	var logs bytes.Buffer
	c.logger = slog.New(slog.NewTextHandler(&logs, nil))

	c.auditMu.RLock()
	log := c.audit
	c.auditMu.RUnlock()
	if log == nil {
		t.Fatal("the test core has no audit log")
	}
	if err := log.close(); err != nil {
		t.Fatalf("close audit log: %v", err)
	}

	c.auditAppend(Event{Event: EventLinkUp})
	if got := logs.String(); !strings.Contains(got, "config_audit_closed") {
		t.Fatalf("an event after Close was dropped silently; log = %q", got)
	}
}

// TestAppendAuditWritesWithoutLoading checks that AppendAudit writes one record
// from a process that did not load the configuration.
func TestAppendAuditWritesWithoutLoading(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.log")
	event := Event{
		Event:  EventUpdateFailed,
		Detail: "reloading the service definition failed: bootstrap failed",
	}
	if err := AppendAudit(path, event); err != nil {
		t.Fatalf("AppendAudit: %v", err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	for _, want := range []string{
		`"event":"update_failed"`,
		`"detail":"reloading the service definition failed: bootstrap failed"`,
	} {
		if !strings.Contains(string(data), want) {
			t.Errorf("audit log = %q, want it to contain %q", data, want)
		}
	}
	if bytes.Count(data, []byte("\n")) != 1 {
		t.Errorf("audit log = %q, want exactly one record", data)
	}
}

// TestAppendAuditRejectsAnEmptyPath checks that AppendAudit refuses an empty
// path.
func TestAppendAuditRejectsAnEmptyPath(t *testing.T) {
	if err := AppendAudit("", Event{Event: EventUpdateFailed}); err == nil {
		t.Fatal("AppendAudit accepted an empty path")
	}
}

func newAuditTestLogAt(t *testing.T) (*auditLog, string, *auditTestClockControl, *auditTestTimers, *bytes.Buffer) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "data", "audit.log")
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	clock := &auditTestClockControl{now: auditTestClock(t)}
	timers := &auditTestTimers{}
	log, err := openAudit(path, clock.Now, logger)
	if err != nil {
		t.Fatalf("open audit log: %v", err)
	}
	log.afterFunc = timers.afterFunc
	t.Cleanup(func() { _ = log.close() })
	return log, path, clock, timers, &logs
}

// TestConfigAuditConnectionRejectedMergesBySourceBeforeFingerprint checks that
// rejections naming a source share one window even when each carries a
// different fingerprint.
func TestConfigAuditConnectionRejectedMergesBySourceBeforeFingerprint(t *testing.T) {
	log, path, clock, timers, _ := newAuditTestLogAt(t)
	base := auditTestClock(t)
	source := "source:203.0.113.7/32"
	first := &PeerRef{Fingerprint: testFingerprint(0x80)}
	second := &PeerRef{Fingerprint: testFingerprint(0x90)}
	for index, peer := range []*PeerRef{first, second} {
		if err := log.append(Event{
			Time:     base.Add(time.Duration(index) * time.Minute),
			Event:    EventConnectionRejected,
			Peer:     peer,
			MergeKey: source,
			Detail:   "not a peer from 203.0.113.7/32",
		}); err != nil {
			t.Fatalf("append connection_rejected: %v", err)
		}
	}
	clock.Advance(auditMergeWindow + 2*time.Minute)
	timers.fireAll()

	records := auditFileRecords(t, path)
	if len(records) != 1 {
		t.Fatalf("file has %d rejection records, want 1 merged record", len(records))
	}
	got := records[0]
	if got.Count != 2 {
		t.Errorf("merged count = %d, want 2", got.Count)
	}
	if got.Peer == nil || got.Peer.Fingerprint != first.Fingerprint {
		t.Errorf("merged peer = %+v, want the first event's fingerprint %x", got.Peer, first.Fingerprint)
	}
}

// TestConfigAuditAppendDoesNotScanEveryWindow checks that appending to an open
// window examines at most the heap root, not every open window.
func TestConfigAuditAppendDoesNotScanEveryWindow(t *testing.T) {
	log, _, _ := newAuditTestLog(t, 0o700)
	base := auditTestClock(t)
	const windows = 1000
	firstKey := "source:198.51.100.0/32"
	for index := 0; index < windows; index++ {
		key := fmt.Sprintf("source:198.51.100.%d/32", index)
		if err := log.append(Event{
			Time:     base,
			Event:    EventConnectionRejected,
			MergeKey: key,
		}); err != nil {
			t.Fatalf("append window %d: %v", index, err)
		}
	}

	log.mu.Lock()
	before := log.scannedWindows
	log.mu.Unlock()
	if err := log.append(Event{
		Time:     base.Add(time.Minute),
		Event:    EventConnectionRejected,
		MergeKey: firstKey,
	}); err != nil {
		t.Fatalf("append to an open window: %v", err)
	}
	log.mu.Lock()
	scanned := log.scannedWindows - before
	log.mu.Unlock()
	if scanned > 2 {
		t.Fatalf("appending to an open window examined %d pending windows, want at most 2", scanned)
	}
}

// TestConfigAuditExpiryOrdersEqualDeadlinesByKey checks that windows expiring
// at the same instant are written in merge-key order.
func TestConfigAuditExpiryOrdersEqualDeadlinesByKey(t *testing.T) {
	log, path, clock, timers, _ := newAuditTestLogAt(t)
	base := auditTestClock(t)
	later := "source:203.0.113.9/32"
	earlier := "source:203.0.113.1/32"
	for _, key := range []string{later, earlier} {
		if err := log.append(Event{
			Time:     base,
			Event:    EventConnectionRejected,
			MergeKey: key,
			Detail:   key,
		}); err != nil {
			t.Fatalf("append %s: %v", key, err)
		}
	}
	clock.Advance(auditMergeWindow)
	timers.fireAll()

	records := auditFileRecords(t, path)
	if len(records) != 2 {
		t.Fatalf("file has %d records, want 2", len(records))
	}
	if records[0].Detail != earlier || records[1].Detail != later {
		t.Fatalf("equal-deadline order = [%s %s], want [%s %s]",
			records[0].Detail, records[1].Detail, earlier, later)
	}
}

// TestConfigAuditPendingWindowCapAndSummary checks that after 256 ordinary
// windows further sources fold into one counted summary record.
func TestConfigAuditPendingWindowCapAndSummary(t *testing.T) {
	log, path, clock, timers, logs := newAuditTestLogAt(t)
	base := auditTestClock(t)
	const total = 300
	for index := 0; index < total; index++ {
		if err := log.append(Event{
			Time:     base,
			Event:    EventConnectionRejected,
			MergeKey: fmt.Sprintf("source:198.51.100.%d/32", index),
			Detail:   fmt.Sprintf("not a peer from 198.51.100.%d/32", index),
		}); err != nil {
			t.Fatalf("append window %d: %v", index, err)
		}
	}
	clock.Advance(auditMergeWindow)
	timers.fireAll()

	records := auditFileRecords(t, path)
	if len(records) != 257 {
		t.Fatalf("file has %d records, want 256 ordinary windows and one summary", len(records))
	}
	last := records[len(records)-1]
	if last.Event != EventConnectionRejected {
		t.Errorf("summary kind = %q, want connection_rejected", last.Event)
	}
	if last.Peer != nil {
		t.Errorf("summary peer = %+v, want no peer", last.Peer)
	}
	if last.Detail != "other sources" {
		t.Errorf("summary detail = %q, want %q", last.Detail, "other sources")
	}
	if last.Count != 44 {
		t.Errorf("summary count = %d, want 44", last.Count)
	}
	if got := strings.Count(logs.String(), "config_audit_merge_overflow"); got != 1 {
		t.Errorf("overflow logged %d times, want 1", got)
	}
}

// TestConfigAuditFullTableStillMergesExistingWindow checks that a full table
// still merges a hit on an existing window and opens no summary.
func TestConfigAuditFullTableStillMergesExistingWindow(t *testing.T) {
	log, path, clock, timers, _ := newAuditTestLogAt(t)
	base := auditTestClock(t)
	for index := 0; index < 256; index++ {
		if err := log.append(Event{
			Time:     base,
			Event:    EventConnectionRejected,
			MergeKey: fmt.Sprintf("source:203.0.113.%d/32", index),
		}); err != nil {
			t.Fatalf("append window %d: %v", index, err)
		}
	}
	if err := log.append(Event{
		Time:     base.Add(time.Minute),
		Event:    EventConnectionRejected,
		MergeKey: "source:203.0.113.5/32",
	}); err != nil {
		t.Fatalf("append to an existing window: %v", err)
	}
	clock.Advance(auditMergeWindow)
	timers.fireAll()

	records := auditFileRecords(t, path)
	if len(records) != 256 {
		t.Fatalf("file has %d records, want 256 ordinary windows and no summary", len(records))
	}
	merged := 0
	for _, record := range records {
		if record.Detail == "other sources" {
			t.Fatalf("a hit on an existing window opened a summary: %+v", record)
		}
		if record.Count == 2 {
			merged++
		}
	}
	if merged != 1 {
		t.Errorf("%d windows counted two events, want the one existing window that was hit", merged)
	}
}

// TestConfigAuditCapAppliesToPairingFailed checks that the ordinary-window cap
// is shared across mergeable kinds and keeps one summary per kind.
func TestConfigAuditCapAppliesToPairingFailed(t *testing.T) {
	log, _, _, _, _ := newAuditTestLogAt(t)
	base := auditTestClock(t)
	for index := 0; index < 256; index++ {
		if err := log.append(Event{
			Time:     base,
			Event:    EventConnectionRejected,
			MergeKey: fmt.Sprintf("source:203.0.113.%d/32", index),
		}); err != nil {
			t.Fatalf("append window %d: %v", index, err)
		}
	}
	for index := 0; index < 2; index++ {
		if err := log.append(Event{
			Time:     base,
			Event:    EventPairingFailed,
			MergeKey: fmt.Sprintf("source:198.51.100.%d/32", index),
			Detail:   "too many attempts",
		}); err != nil {
			t.Fatalf("append pairing_failed %d: %v", index, err)
		}
	}
	events, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	summaries := 0
	for _, event := range events {
		if event.Event == EventPairingFailed && event.Detail == "other sources" {
			summaries++
			if event.Count != 2 {
				t.Errorf("pairing_failed summary count = %d, want 2", event.Count)
			}
		}
	}
	if summaries != 1 {
		t.Errorf("pairing_failed summaries = %d, want 1", summaries)
	}
}

// TestConfigAuditCloseFlushesSummary checks that Close writes an open summary
// window like any other window.
func TestConfigAuditCloseFlushesSummary(t *testing.T) {
	log, path, _, _, _ := newAuditTestLogAt(t)
	base := auditTestClock(t)
	for index := 0; index < 258; index++ {
		if err := log.append(Event{
			Time:     base,
			Event:    EventConnectionRejected,
			MergeKey: fmt.Sprintf("source:198.51.100.%d/32", index),
		}); err != nil {
			t.Fatalf("append window %d: %v", index, err)
		}
	}
	if err := log.close(); err != nil {
		t.Fatalf("close audit log: %v", err)
	}
	records := auditFileRecords(t, path)
	if len(records) != 257 {
		t.Fatalf("file has %d records after close, want 257", len(records))
	}
	last := records[len(records)-1]
	if last.Detail != "other sources" || last.Peer != nil || last.Count != 2 {
		t.Errorf("summary after close = %+v, want detail %q, no peer and count 2",
			last, "other sources")
	}
}

// TestOpenAuditUsesRealClockAndReportsUnknownKind checks that an event without
// a time takes the real clock and an unknown kind is refused and reported.
func TestOpenAuditUsesRealClockAndReportsUnknownKind(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))

	path := filepath.Join(t.TempDir(), "audit.log")
	log, err := openAuditWithDirMode(path, auditDirMode, time.Now, logger)
	if err != nil {
		t.Fatalf("open audit log: %v", err)
	}
	t.Cleanup(func() { _ = log.close() })

	if err := log.append(Event{Event: EventKind("bogus")}); err == nil {
		t.Fatal("append of an unknown kind returned no error")
	}
	if !strings.Contains(logs.String(), "config_audit_unknown_kind") {
		t.Errorf("the logger did not receive the unknown-kind report: %q", logs.String())
	}

	if err := log.append(Event{Event: EventLinkUp}); err != nil {
		t.Fatalf("append link_up: %v", err)
	}
	events, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	if len(events) != 1 || events[0].Time.IsZero() {
		t.Fatalf("events = %+v, want one record carrying the clock's time", events)
	}
	if age := time.Since(events[0].Time); age < 0 || age > time.Minute {
		t.Errorf("the clock produced %s, which is %s from now", events[0].Time, age)
	}
}

// TestOpenAuditReportsFilesystemFailures checks that an uncreatable parent
// directory and a refused filename both make opening fail with the matching
// error.
func TestOpenAuditReportsFilesystemFailures(t *testing.T) {
	dir := t.TempDir()
	blocker := filepath.Join(dir, "blocker")
	if err := os.WriteFile(blocker, nil, 0o600); err != nil {
		t.Fatalf("seed blocker file: %v", err)
	}
	if _, err := openAudit(filepath.Join(blocker, "audit.log"), time.Now, testLogger()); err == nil {
		t.Fatal("opening an audit log under a regular file succeeded")
	} else if !strings.Contains(err.Error(), "cannot create the audit log directory") {
		t.Errorf("parent-directory error = %v", err)
	}

	tooLong := filepath.Join(dir, strings.Repeat("a", 300))
	if _, err := openAudit(tooLong, time.Now, testLogger()); err == nil {
		t.Fatal("opening an audit log with an over-long name succeeded")
	} else if !strings.Contains(err.Error(), "cannot open the audit log") {
		t.Errorf("open error = %v", err)
	}
}

func newMemoryAuditTest(t *testing.T) (*auditLog, *recordHandler, *auditTestClockControl, *auditTestTimers) {
	t.Helper()
	rec := &recordHandler{}
	clock := &auditTestClockControl{now: auditTestClock(t)}
	timers := &auditTestTimers{}
	log := newMemoryAudit(clock.Now, slog.New(rec))
	log.afterFunc = timers.afterFunc
	t.Cleanup(func() { _ = log.close() })
	return log, rec, clock, timers
}

func auditRunLogRecords(records []slog.Record) []slog.Record {
	var audits []slog.Record
	for _, record := range records {
		if record.Message == auditRunLogMessage {
			audits = append(audits, record)
		}
	}
	return audits
}

// runlogReservedKeys are the keys internal/runlog owns: the record's time,
// level and event name, and the message it moves aside when a string "event"
// attribute names the line.
var runlogReservedKeys = map[string]bool{"time": true, "level": true, "event": true, "message": true}

// reservedRunLogAttrs returns the record's top-level attribute keys that runlog
// reserves.
func reservedRunLogAttrs(r slog.Record) []string {
	var reserved []string
	r.Attrs(func(a slog.Attr) bool {
		if runlogReservedKeys[a.Key] {
			reserved = append(reserved, a.Key)
		}
		return true
	})
	return reserved
}

// runlogLine rewrites a run-log record the way internal/runlog's handler does: a
// top-level string "event" attribute names the line and moves the record's
// message to "message", while the record's message otherwise becomes "event".
func runlogLine(r slog.Record) map[string]any {
	line := make(map[string]any, r.NumAttrs()+2)
	event := r.Message
	messageSet := false
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == "" && a.Value.Kind() == slog.KindGroup {
			for _, nested := range a.Value.Group() {
				line[nested.Key] = nested.Value.Any()
			}
			return true
		}
		switch {
		case a.Key == "event" && a.Value.Kind() == slog.KindString:
			event = a.Value.String()
		case a.Key == "event":
			line["event_details"] = a.Value.Any()
		case a.Key == "message":
			messageSet = true
			line["message"] = a.Value.Any()
		default:
			line[a.Key] = a.Value.Any()
		}
		return true
	})
	if !messageSet && event != r.Message {
		line["message"] = r.Message
	}
	line["event"] = event
	return line
}

func recordStringAttr(r slog.Record, key string) (string, bool) {
	var out string
	found := false
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == key && a.Value.Kind() == slog.KindString {
			out, found = a.Value.String(), true
			return false
		}
		return true
	})
	return out, found
}

func recordUintAttr(r slog.Record, key string) (uint64, bool) {
	var out uint64
	found := false
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == key && a.Value.Kind() == slog.KindUint64 {
			out, found = a.Value.Uint64(), true
			return false
		}
		return true
	})
	return out, found
}

func recordGroupAttr(r slog.Record, key string) (slog.Value, bool) {
	var out slog.Value
	found := false
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == key && a.Value.Kind() == slog.KindGroup {
			out, found = a.Value, true
			return false
		}
		return true
	})
	return out, found
}

func groupField(g slog.Value, key string) (slog.Value, bool) {
	for _, attr := range g.Group() {
		if attr.Key == key {
			return attr.Value, true
		}
	}
	return slog.Value{}, false
}

// TestEmbeddedAuditRunLogCarriesRecordFields checks that an in-memory audit log
// writes each record as an INFO run-log event named audit carrying the record's
// fields, its typed old and new values included. The audit kind goes under
// audit_event, so runlog's rewriting leaves the line's event as audit.
func TestEmbeddedAuditRunLogCarriesRecordFields(t *testing.T) {
	log, rec, _, _ := newMemoryAuditTest(t)
	base := auditTestClock(t)
	oldValue := stringValue("old")
	newValue := stringValue("new")
	if err := log.append(Event{
		Time:    base,
		Event:   EventConfigSet,
		Actor:   "hostA.ana/ana",
		Account: "ana",
		Key:     "broker.alias",
		Old:     &oldValue,
		New:     &newValue,
	}); err != nil {
		t.Fatalf("append config_set: %v", err)
	}

	records := auditRunLogRecords(rec.snapshot())
	if len(records) != 1 {
		t.Fatalf("run log holds %d audit events, want 1", len(records))
	}
	record := records[0]
	if record.Level != slog.LevelInfo {
		t.Errorf("level = %s, want INFO", record.Level)
	}
	if !record.Time.Equal(base) {
		t.Errorf("time = %s, want the record's time %s", record.Time, base)
	}
	if record.Message != auditRunLogMessage {
		t.Errorf("message = %q, want the event name %q", record.Message, auditRunLogMessage)
	}
	for key, want := range map[string]string{
		"audit_event": string(EventConfigSet),
		"actor":       "hostA.ana/ana",
		"account":     "ana",
		"key":         "broker.alias",
	} {
		if got, ok := recordStringAttr(record, key); !ok || got != want {
			t.Errorf("%s attribute = %q (present %v), want %q", key, got, ok, want)
		}
	}
	if reserved := reservedRunLogAttrs(record); len(reserved) != 0 {
		t.Errorf("record fields use runlog's reserved keys: %v", reserved)
	}
	line := runlogLine(record)
	if got := line["event"]; got != auditRunLogMessage {
		t.Errorf("run-log line event = %v, want %q", got, auditRunLogMessage)
	}
	if got := line["audit_event"]; got != string(EventConfigSet) {
		t.Errorf("run-log line audit_event = %v, want %q", got, EventConfigSet)
	}
	for _, name := range []string{"old", "new"} {
		group, ok := recordGroupAttr(record, name)
		if !ok {
			t.Errorf("%s attribute is not a group", name)
			continue
		}
		if kind, _ := groupField(group, "kind"); kind.Kind() != slog.KindString || kind.String() != "string" {
			t.Errorf("%s kind = %v, want string", name, kind)
		}
		if value, _ := groupField(group, "value"); value.Kind() != slog.KindString {
			t.Errorf("%s value = %v, want a string", name, value)
		}
	}
}

// TestEmbeddedAuditMergeWindowHoldsUntilExpiry checks that the in-memory audit
// log merges repeated rejection events and writes one record only when the
// window expires, with the first event's time and the merged count.
func TestEmbeddedAuditMergeWindowHoldsUntilExpiry(t *testing.T) {
	log, rec, clock, timers := newMemoryAuditTest(t)
	base := auditTestClock(t)
	for _, offset := range []time.Duration{0, time.Minute} {
		if err := log.append(Event{
			Time:     base.Add(offset),
			Event:    EventConnectionRejected,
			MergeKey: "source:203.0.113.7/32",
			Detail:   "not a peer from 203.0.113.7/32",
		}); err != nil {
			t.Fatalf("append connection_rejected: %v", err)
		}
	}
	if records := auditRunLogRecords(rec.snapshot()); len(records) != 0 {
		t.Fatalf("run log holds %d audit events before the window expired, want 0", len(records))
	}

	clock.Advance(auditMergeWindow)
	timers.fireAll()

	records := auditRunLogRecords(rec.snapshot())
	if len(records) != 1 {
		t.Fatalf("run log holds %d audit events after expiry, want 1", len(records))
	}
	if count, _ := recordUintAttr(records[0], "count"); count != 2 {
		t.Errorf("count = %d, want 2", count)
	}
	if !records[0].Time.Equal(base) {
		t.Errorf("time = %s, want the first event's time %s", records[0].Time, base)
	}
	if event, _ := recordStringAttr(records[0], "audit_event"); event != string(EventConnectionRejected) {
		t.Errorf("audit_event = %q, want %q", event, EventConnectionRejected)
	}
}

// TestEmbeddedAuditFlushWritesWindowAndStaysOpen checks that flush writes an
// open window at once, a later expiry writes nothing more, and an event after
// it opens a new window that Close writes.
func TestEmbeddedAuditFlushWritesWindowAndStaysOpen(t *testing.T) {
	log, rec, _, timers := newMemoryAuditTest(t)
	base := auditTestClock(t)
	for _, offset := range []time.Duration{0, time.Minute} {
		if err := log.append(Event{
			Time:     base.Add(offset),
			Event:    EventConnectionRejected,
			MergeKey: "source:203.0.113.7/32",
			Detail:   "not a peer from 203.0.113.7/32",
		}); err != nil {
			t.Fatalf("append: %v", err)
		}
	}

	log.flush()
	records := auditRunLogRecords(rec.snapshot())
	if len(records) != 1 {
		t.Fatalf("flush wrote %d audit events, want 1", len(records))
	}
	if count, _ := recordUintAttr(records[0], "count"); count != 2 {
		t.Errorf("flushed count = %d, want 2", count)
	}

	timers.fireAll()
	if records := auditRunLogRecords(rec.snapshot()); len(records) != 1 {
		t.Fatalf("a later expiry wrote another event; run log holds %d, want 1", len(records))
	}

	if err := log.append(Event{
		Time:     base.Add(2 * time.Minute),
		Event:    EventConnectionRejected,
		MergeKey: "source:203.0.113.7/32",
		Detail:   "not a peer from 203.0.113.7/32",
	}); err != nil {
		t.Fatalf("append after flush: %v", err)
	}
	if records := auditRunLogRecords(rec.snapshot()); len(records) != 1 {
		t.Fatalf("an event after flush was written at once; run log holds %d, want 1", len(records))
	}
	if err := log.close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if records := auditRunLogRecords(rec.snapshot()); len(records) != 2 {
		t.Fatalf("close wrote %d audit events, want 2", len(records))
	}
}

// TestEmbeddedAuditReadReturnsNoRecord checks that an in-memory audit log reads
// back no record.
func TestEmbeddedAuditReadReturnsNoRecord(t *testing.T) {
	log, _, _, _ := newMemoryAuditTest(t)
	if err := log.append(Event{Time: auditTestClock(t), Event: EventConfigSet, Key: "broker.alias"}); err != nil {
		t.Fatalf("append: %v", err)
	}
	events, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if len(events) != 0 {
		t.Fatalf("read returned %d records, want none", len(events))
	}
}

// TestEmbeddedAuditRunLogHidesSecretValues checks that a secret value never
// reaches the run log.
func TestEmbeddedAuditRunLogHidesSecretValues(t *testing.T) {
	const sentinel = "SENTINEL-secret-value-0123456789"
	var logs bytes.Buffer
	log := newMemoryAudit(nil, slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { _ = log.close() })

	secret := Value{Kind: KindSecret, String: sentinel}
	if err := log.append(Event{
		Event: EventConfigSet,
		Key:   auditTestSecretKey,
		Old:   &secret,
		New:   &secret,
	}); err != nil {
		t.Fatalf("append: %v", err)
	}
	if strings.Contains(logs.String(), sentinel) {
		t.Errorf("the run log carries the secret value: %q", logs.String())
	}
}

// TestEmbeddedAuditCapSummaryWrittenByFlush checks that more sources than the
// pending-window cap give ordinary windows plus one summary window, all written
// by flush.
func TestEmbeddedAuditCapSummaryWrittenByFlush(t *testing.T) {
	log, rec, _, _ := newMemoryAuditTest(t)
	base := auditTestClock(t)
	for i := 0; i < auditMaxPendingWindows+1; i++ {
		if err := log.append(Event{
			Time:     base,
			Event:    EventConnectionRejected,
			MergeKey: fmt.Sprintf("source:203.0.113.%d/32", i),
			Detail:   "not a peer",
		}); err != nil {
			t.Fatalf("append source %d: %v", i, err)
		}
	}

	log.flush()
	records := auditRunLogRecords(rec.snapshot())
	if len(records) != auditMaxPendingWindows+1 {
		t.Fatalf("flush wrote %d audit events, want %d", len(records), auditMaxPendingWindows+1)
	}
	summaries := 0
	for _, record := range records {
		if event, _ := recordStringAttr(record, "audit_event"); event != string(EventConnectionRejected) {
			t.Errorf("audit_event = %q, want %q", event, EventConnectionRejected)
		}
		if detail, _ := recordStringAttr(record, "detail"); detail == auditOverflowDetail {
			summaries++
		}
	}
	if summaries != 1 {
		t.Errorf("run log holds %d summary events, want 1", summaries)
	}
}

// TestAuditAppendStripsSecretKindValues checks that a secret-kind value is
// removed from an event that did not go through the key table.
func TestAuditAppendStripsSecretKindValues(t *testing.T) {
	log, path, _ := newAuditTestLog(t, 0o700)
	if err := log.append(Event{
		Time:  auditTestClock(t),
		Event: EventLinkUp,
		Old:   &Value{Kind: KindSecret, SecretIsSet: true},
		New:   &Value{Kind: KindSecret, SecretIsSet: true},
	}); err != nil {
		t.Fatalf("append link_up: %v", err)
	}
	events, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("got %d events, want 1", len(events))
	}
	if events[0].Old != nil || events[0].New != nil {
		t.Fatalf("record carries a secret-kind value: old %#v new %#v", events[0].Old, events[0].New)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read file: %v", err)
	}
	if bytes.Contains(data, []byte(`"secret"`)) {
		t.Errorf("secret kind reached the audit file: %s", data)
	}
}

// TestAuditAppendWriteFailureIsLogged checks that a write failure is returned
// and logged and a later read reports its seek failure.
func TestAuditAppendWriteFailureIsLogged(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.log")
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	log, err := openAudit(path, func() time.Time { return auditTestClock(t) }, logger)
	if err != nil {
		t.Fatalf("open audit log: %v", err)
	}
	t.Cleanup(func() { _ = log.close() })
	if err := log.file.Close(); err != nil {
		t.Fatalf("close the underlying file: %v", err)
	}

	if err := log.append(Event{Time: auditTestClock(t), Event: EventLinkUp}); err == nil {
		t.Fatal("append to a closed file returned no error")
	}
	if !strings.Contains(logs.String(), "cannot append audit record") {
		t.Errorf("write failure was not logged: %q", logs.String())
	}
	if _, err := log.read(time.Time{}, 0); err == nil {
		t.Fatal("read from a closed file returned no error")
	} else if !strings.Contains(err.Error(), "cannot seek in the audit log") {
		t.Errorf("read error = %v", err)
	}
}

// TestAuditReadSkipsBlankAndUnterminatedLines checks that a blank line adds no
// record and an unterminated tail is skipped and logged once.
func TestAuditReadSkipsBlankAndUnterminatedLines(t *testing.T) {
	log, path, logs := newAuditTestLog(t, 0o700)
	if err := log.append(Event{Time: auditTestClock(t), Event: EventLinkUp}); err != nil {
		t.Fatalf("append link_up: %v", err)
	}
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatalf("open for raw append: %v", err)
	}
	if _, err := file.WriteString("\n" + `{"time":"2026-11-18T12:00:01`); err != nil {
		t.Fatalf("write raw tail: %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatalf("close raw append: %v", err)
	}

	events, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	if len(events) != 1 || events[0].Event != EventLinkUp {
		t.Fatalf("got %+v, want only the written link_up record", events)
	}
	if got := strings.Count(logs.String(), "skipping unreadable audit record"); got != 1 {
		t.Errorf("unreadable-line reports = %d, want 1 (the blank line must not be reported): %q",
			got, logs.String())
	}
}

// TestAuditReadSinceFiltersPendingWindow checks that a pending window whose
// first event predates since is omitted.
func TestAuditReadSinceFiltersPendingWindow(t *testing.T) {
	log, _, clock, _, _ := newAuditTestLogAt(t)
	base := clock.Now()
	if err := log.append(Event{
		Time:     base,
		Event:    EventConnectionRejected,
		MergeKey: "source:203.0.113.20/32",
	}); err != nil {
		t.Fatalf("append connection_rejected: %v", err)
	}

	all, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	if len(all) != 1 {
		t.Fatalf("got %d events without a filter, want the pending window", len(all))
	}
	filtered, err := log.read(base.Add(time.Minute), 0)
	if err != nil {
		t.Fatalf("read audit log with since: %v", err)
	}
	if len(filtered) != 0 {
		t.Fatalf("got %d events after since, want the pending window omitted: %+v", len(filtered), filtered)
	}
}

// TestDecodeEventRejectsMalformedRecords checks that a missing time, unknown
// kind, non-hex fingerprint and wrong-length fingerprint are all refused.
func TestDecodeEventRejectsMalformedRecords(t *testing.T) {
	cases := []struct {
		name  string
		line  string
		want  string
		check func(*testing.T, error)
	}{
		{"no time", `{"event":"link_up"}`, "no time", nil},
		{"unknown kind", fmt.Sprintf(`{"time":%q,"event":"bogus"}`, auditTestClockText), "unknown audit event kind", nil},
		{"bad fingerprint hex", fmt.Sprintf(`{"time":%q,"event":"link_up","peer":{"fingerprint":"zz"}}`, auditTestClockText), "invalid byte", func(t *testing.T, err error) {
			var invalid hex.InvalidByteError
			if !errors.As(err, &invalid) {
				t.Fatalf("error = %v, want hex.InvalidByteError", err)
			}
			if strings.Contains(err.Error(), "bytes") {
				t.Fatalf("error = %v, want the hex failure, not the fingerprint length", err)
			}
		}},
		{"short fingerprint", fmt.Sprintf(`{"time":%q,"event":"link_up","peer":{"fingerprint":"00"}}`, auditTestClockText), "1 bytes", nil},
	}
	for _, tc := range cases {
		_, err := decodeEvent([]byte(tc.line))
		if err == nil {
			t.Errorf("%s: decodeEvent accepted the record", tc.name)
			continue
		}
		if !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: error = %v, want it to mention %q", tc.name, err, tc.want)
		}
		if tc.check != nil {
			tc.check(t, err)
		}
	}
}

// TestDecodeEventRejectsMalformedValues checks that a malformed old or new
// value makes the record unreadable.
func TestDecodeEventRejectsMalformedValues(t *testing.T) {
	for field, value := range map[string]string{
		"old": `"old":{"kind":"string","value":5}`,
		"new": `"new":{"kind":"string","value":5}`,
	} {
		line := fmt.Sprintf(`{"time":%q,"event":"link_up",%s}`, auditTestClockText, value)
		_, err := decodeEvent([]byte(line))
		if err == nil {
			t.Errorf("%s: decodeEvent accepted a malformed value", field)
			continue
		}
		var typeErr *json.UnmarshalTypeError
		if !errors.As(err, &typeErr) {
			t.Errorf("%s: error = %v, want a *json.UnmarshalTypeError", field, err)
		}
	}
}

// TestDecodeValueRejectsMalformedPayloads checks that each value kind reports
// its own malformed payload.
func TestDecodeValueRejectsMalformedPayloads(t *testing.T) {
	typeMismatch := func(err error) bool {
		var typeErr *json.UnmarshalTypeError
		return errors.As(err, &typeErr)
	}
	cases := []struct {
		name  string
		wire  wireValue
		check func(error) bool
		want  string
	}{
		{"string", wireValue{Kind: "string", Value: json.RawMessage(`5`)}, typeMismatch, ""},
		{"bool", wireValue{Kind: "bool", Value: json.RawMessage(`"x"`)}, typeMismatch, ""},
		{"int", wireValue{Kind: "int", Value: json.RawMessage(`"x"`)}, typeMismatch, ""},
		{"duration payload", wireValue{Kind: "duration", Value: json.RawMessage(`5`)}, typeMismatch, ""},
		{"duration text", wireValue{Kind: "duration", Value: json.RawMessage(`"not-a-duration"`)}, nil, "invalid duration"},
		{"string list", wireValue{Kind: "string_list", Value: json.RawMessage(`5`)}, typeMismatch, ""},
		{"secret", wireValue{Kind: "secret", Value: json.RawMessage(`true`)}, nil, "audit record contains a secret value"},
		{"unknown kind", wireValue{Kind: "bogus", Value: json.RawMessage(`null`)}, nil, `unknown audit value kind "bogus"`},
	}
	for _, tc := range cases {
		_, err := decodeValue(tc.wire)
		if err == nil {
			t.Errorf("%s: decodeValue accepted the payload", tc.name)
			continue
		}
		if tc.check != nil && !tc.check(err) {
			t.Errorf("%s: error = %v, want a *json.UnmarshalTypeError", tc.name, err)
		}
		if tc.want != "" && !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: error = %v, want it to mention %q", tc.name, err, tc.want)
		}
	}
}

// TestAuditRescheduleClampsNegativeDelay checks that a window already past its
// deadline is armed with a zero delay.
func TestAuditRescheduleClampsNegativeDelay(t *testing.T) {
	log, _, clock, timers, _ := newAuditTestLogAt(t)
	base := clock.Now()
	if err := log.append(Event{
		Time:     base.Add(-20 * time.Minute),
		Event:    EventConnectionRejected,
		MergeKey: "source:203.0.113.30/32",
	}); err != nil {
		t.Fatalf("append connection_rejected: %v", err)
	}

	timers.mu.Lock()
	armed := append([]time.Duration{}, timers.durations...)
	timers.mu.Unlock()
	if len(armed) != 1 || armed[0] != 0 {
		t.Fatalf("armed delays = %v, want one timer with delay 0", armed)
	}
	log.mu.Lock()
	due := log.timerDue
	log.mu.Unlock()
	if want := base.Add(-10 * time.Minute); !due.Equal(want) {
		t.Errorf("timer due = %s, want the deadline %s", due, want)
	}
}

// TestAuditSummaryWindowClosesOnExpiredEvent checks that an overflow event
// after the summary expired writes the old summary and opens a new one.
func TestAuditSummaryWindowClosesOnExpiredEvent(t *testing.T) {
	log, path, clock, _, _ := newAuditTestLogAt(t)
	base := clock.Now()
	for index := 0; index < auditMaxPendingWindows; index++ {
		if err := log.append(Event{
			Time:     base,
			Event:    EventConnectionRejected,
			MergeKey: fmt.Sprintf("source:198.51.100.%d/32", index),
		}); err != nil {
			t.Fatalf("append window %d: %v", index, err)
		}
	}
	for _, offset := range []time.Duration{0, 2 * auditMergeWindow} {
		if err := log.append(Event{
			Time:     base.Add(offset),
			Event:    EventConnectionRejected,
			MergeKey: fmt.Sprintf("source:192.0.2.%d/32", 200+int(offset/time.Minute)),
		}); err != nil {
			t.Fatalf("append overflow event at %s: %v", offset, err)
		}
	}

	records := auditFileRecords(t, path)
	if len(records) != 1 {
		t.Fatalf("file has %d records, want the expired summary only", len(records))
	}
	if records[0].Detail != auditOverflowDetail || records[0].Count != 0 {
		t.Errorf("expired summary = %+v, want detail %q and no count", records[0], auditOverflowDetail)
	}
	if !records[0].Time.Equal(base) {
		t.Errorf("expired summary time = %s, want %s", records[0].Time, base)
	}

	events, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	var summaries []Event
	for _, event := range events {
		if event.Detail == auditOverflowDetail {
			summaries = append(summaries, event)
		}
	}
	if len(summaries) != 2 {
		t.Fatalf("got %d summary records, want the written one and the new one: %+v", len(summaries), summaries)
	}
	if !summaries[0].Time.Equal(base) || !summaries[1].Time.Equal(base.Add(2*auditMergeWindow)) {
		t.Errorf("summary times = [%s %s], want [%s %s]",
			summaries[0].Time, summaries[1].Time, base, base.Add(2*auditMergeWindow))
	}
}

// TestCoreAuditAppendWithoutOpenLogReportsToCoreLogger checks that an event
// reported with no open audit log reaches the core's run log.
func TestCoreAuditAppendWithoutOpenLogReportsToCoreLogger(t *testing.T) {
	var logs bytes.Buffer
	previous := defaultLogger
	defaultLogger = func() *slog.Logger {
		return slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	t.Cleanup(func() { defaultLogger = previous })

	c := newCore()
	c.auditAppend(Event{Event: EventLinkUp})
	if !strings.Contains(logs.String(), "config_audit_not_open") {
		t.Fatalf("the core logger did not receive the report: %q", logs.String())
	}
}

// TestCoreAuditAppendAfterCloseKeepsMemoryLogClosed checks that an event
// appended through a core whose Close has run leaves the in-memory audit log
// nil and is reported to the core's logger, so a late caller cannot reopen a
// window the process will never flush.
func TestCoreAuditAppendAfterCloseKeepsMemoryLogClosed(t *testing.T) {
	rec := &recordHandler{}
	c := newEmbeddedTestCore(t, slog.New(rec))
	if err := c.loadEmbedded(EmbeddedOptions{Logger: slog.New(rec)}); err != nil {
		t.Fatalf("loadEmbedded() error = %v", err)
	}
	installCoreForTest(t, c)
	Close()

	for _, e := range []Event{
		{Event: EventConnectionRejected, MergeKey: "source:203.0.113.7/32"},
		{Event: EventConfigSet, Key: "broker.alias"},
	} {
		c.auditAppend(e)
	}

	c.auditMu.RLock()
	log := c.audit
	c.auditMu.RUnlock()
	if log != nil {
		t.Fatalf("c.audit = %v after Close, want nil", log)
	}
	named := make(map[string]bool)
	for _, r := range rec.snapshot() {
		if r.Level != slog.LevelError {
			continue
		}
		if event, ok := recordStringAttr(r, "audit_event"); ok {
			named[event] = true
		}
	}
	for _, want := range []string{string(EventConnectionRejected), string(EventConfigSet)} {
		if !named[want] {
			t.Errorf("no Error line names %q; error events = %v", want, named)
		}
	}
}

// TestOpenAuditReportsRepairFailures checks that a stat failure and an
// unreadable tail both make opening fail with the repair error.
func TestOpenAuditReportsRepairFailures(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "audit.log")
	previous := auditCreateFile
	t.Cleanup(func() { auditCreateFile = previous })

	closedFile, err := os.OpenFile(filepath.Join(dir, "closed.tmp"), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatalf("create scratch file: %v", err)
	}
	if err := closedFile.Close(); err != nil {
		t.Fatalf("close scratch file: %v", err)
	}
	auditCreateFile = func(string, *slog.Logger, bool) (*os.File, error) { return closedFile, nil }
	if _, err := openAudit(path, time.Now, testLogger()); err == nil {
		t.Fatal("opening an audit log whose file cannot be statted succeeded")
	} else if !strings.Contains(err.Error(), "cannot repair the audit log") {
		t.Errorf("stat failure error = %v", err)
	}

	seed := filepath.Join(dir, "writeonly.tmp")
	if err := os.WriteFile(seed, []byte("x\n"), 0o600); err != nil {
		t.Fatalf("seed scratch file: %v", err)
	}
	writeOnly, err := os.OpenFile(seed, os.O_WRONLY, 0)
	if err != nil {
		t.Fatalf("open scratch file write-only: %v", err)
	}
	t.Cleanup(func() { _ = writeOnly.Close() })
	auditCreateFile = func(string, *slog.Logger, bool) (*os.File, error) { return writeOnly, nil }
	if _, err := openAudit(path, time.Now, testLogger()); err == nil {
		t.Fatal("opening an audit log whose tail cannot be read succeeded")
	} else if !strings.Contains(err.Error(), "cannot repair the audit log") {
		t.Errorf("read failure error = %v", err)
	}
}

// TestCreateOrOpenAuditFileReportsChmodFailure checks that a chmod failure is
// returned and stays distinguishable through the open error.
func TestCreateOrOpenAuditFileReportsChmodFailure(t *testing.T) {
	sentinel := errors.New("chmod denied")
	previous := auditChmodFile
	auditChmodFile = func(*os.File, os.FileMode) error { return sentinel }
	t.Cleanup(func() { auditChmodFile = previous })

	path := filepath.Join(t.TempDir(), "audit.log")
	if _, err := openAudit(path, time.Now, testLogger()); !errors.Is(err, sentinel) {
		t.Fatalf("openAudit error = %v, want it to wrap the chmod failure", err)
	}
}

// TestAuditReadReportsReadFailure checks that a file that can be seeked but not
// read reports the read error.
func TestAuditReadReportsReadFailure(t *testing.T) {
	dir := t.TempDir()
	seed := filepath.Join(dir, "writeonly.tmp")
	if err := os.WriteFile(seed, nil, 0o600); err != nil {
		t.Fatalf("seed scratch file: %v", err)
	}
	writeOnly, err := os.OpenFile(seed, os.O_WRONLY, 0)
	if err != nil {
		t.Fatalf("open scratch file write-only: %v", err)
	}
	t.Cleanup(func() { _ = writeOnly.Close() })

	previous := auditCreateFile
	auditCreateFile = func(string, *slog.Logger, bool) (*os.File, error) { return writeOnly, nil }
	t.Cleanup(func() { auditCreateFile = previous })

	log, err := openAudit(filepath.Join(dir, "audit.log"), time.Now, testLogger())
	if err != nil {
		t.Fatalf("open audit log over an empty write-only file: %v", err)
	}
	t.Cleanup(func() { _ = log.close() })
	if _, err := log.read(time.Time{}, 0); err == nil {
		t.Fatal("read from a write-only file returned no error")
	} else if !strings.Contains(err.Error(), "cannot read the audit log") {
		t.Errorf("read error = %v", err)
	}
}

// newRotationTestLog opens an audit log in a private directory with rotation
// limits the caller sets.
func newRotationTestLog(t *testing.T) (*auditLog, string, *bytes.Buffer) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "audit.log")
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	log, err := openAudit(path, time.Now, logger)
	if err != nil {
		t.Fatalf("open audit log: %v", err)
	}
	t.Cleanup(func() { _ = log.close() })
	return log, path, &logs
}

// scaleAuditSizeToKiB makes the audit size unit 1 KiB for one test.
func scaleAuditSizeToKiB(t *testing.T) {
	t.Helper()
	old := auditSizeUnit
	auditSizeUnit = 1 << 10
	t.Cleanup(func() { auditSizeUnit = old })
}

// rotationDetail is a record detail whose leading number shows the record's
// order, padded so every line has the same size.
func rotationDetail(i int) string {
	return fmt.Sprintf("%04d|", i) + strings.Repeat("x", 90)
}

func rotationDetailIndex(t *testing.T, detail string) int {
	t.Helper()
	index, err := strconv.Atoi(strings.SplitN(detail, "|", 2)[0])
	if err != nil {
		t.Fatalf("detail %q: %v", detail, err)
	}
	return index
}

func auditDirectoryNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("list %s: %v", dir, err)
	}
	var names []string
	for _, entry := range entries {
		if !entry.IsDir() {
			names = append(names, entry.Name())
		}
	}
	sort.Strings(names)
	return names
}

// TestConfigAuditRotationKeepsNewestRecords checks the file set, the size of
// each file and that the kept records form a contiguous suffix with no gap.
func TestConfigAuditRotationKeepsNewestRecords(t *testing.T) {
	log, path, _ := newRotationTestLog(t)
	const limit = int64(400)
	log.limits = func() auditLimits { return auditLimits{maxBytes: limit, keep: 2} }

	base := auditTestClock(t)
	const records = 20
	for i := 0; i < records; i++ {
		if err := log.append(Event{
			Time:   base.Add(time.Duration(i) * time.Second),
			Event:  EventLinkUp,
			Detail: rotationDetail(i),
		}); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}

	dir := filepath.Dir(path)
	if got, want := auditDirectoryNames(t, dir), []string{"audit.log", "audit.log.1", "audit.log.2"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("audit directory holds %v, want %v", got, want)
	}
	for _, name := range auditDirectoryNames(t, dir) {
		info, err := os.Stat(filepath.Join(dir, name))
		if err != nil {
			t.Fatalf("stat %s: %v", name, err)
		}
		if info.Size() > limit {
			t.Errorf("%s is %d bytes, past the %d-byte limit", name, info.Size(), limit)
		}
	}

	var details []string
	for _, name := range []string{"audit.log.2", "audit.log.1", "audit.log"} {
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		for _, line := range bytes.Split(data, []byte("\n")) {
			if len(bytes.TrimSpace(line)) == 0 {
				continue
			}
			event, err := decodeEvent(line)
			if err != nil {
				t.Fatalf("%s holds an undecodable line: %v", name, err)
			}
			details = append(details, event.Detail)
		}
	}
	if len(details) == 0 {
		t.Fatal("the kept generations hold no record")
	}
	last := rotationDetailIndex(t, details[len(details)-1])
	if last != records-1 {
		t.Fatalf("the newest kept record is %d, want %d", last, records-1)
	}
	for i, detail := range details {
		want := last - (len(details) - 1 - i)
		if got := rotationDetailIndex(t, detail); got != want {
			t.Errorf("record %d is %d, want the contiguous sequence ending at %d", i, got, last)
		}
	}
}

// TestConfigAuditRotationKeepBound checks that lowering the kept count removes
// the older generations and raising it keeps every generation.
func TestConfigAuditRotationKeepBound(t *testing.T) {
	log, path, _ := newRotationTestLog(t)
	const limit = int64(400)
	keep := 5
	log.limits = func() auditLimits { return auditLimits{maxBytes: limit, keep: keep} }

	base := auditTestClock(t)
	next := 0
	write := func(n int) {
		for i := 0; i < n; i++ {
			if err := log.append(Event{
				Time:   base.Add(time.Duration(next) * time.Second),
				Event:  EventLinkUp,
				Detail: rotationDetail(next),
			}); err != nil {
				t.Fatalf("append %d: %v", next, err)
			}
			next++
		}
	}

	write(20)
	dir := filepath.Dir(path)
	if _, err := os.Stat(filepath.Join(dir, "audit.log.3")); err != nil {
		t.Fatalf("with keep 5, audit.log.3 is missing: %v", err)
	}

	keep = 2
	write(1)
	if got, want := auditDirectoryNames(t, dir), []string{"audit.log", "audit.log.1", "audit.log.2"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("after lowering keep to 2 the directory holds %v, want %v", got, want)
	}

	keep = 5
	write(6)
	if _, err := os.Stat(filepath.Join(dir, "audit.log.3")); err != nil {
		t.Fatalf("after raising keep to 5, audit.log.3 is missing: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "audit.log.2")); err != nil {
		t.Fatalf("after raising keep to 5, audit.log.2 is missing: %v", err)
	}
}

// TestConfigAuditRotationOff checks that a zero size never rotates.
func TestConfigAuditRotationOff(t *testing.T) {
	log, path, _ := newRotationTestLog(t)
	log.limits = func() auditLimits { return auditLimits{maxBytes: 0, keep: 2} }

	base := auditTestClock(t)
	for i := 0; i < 10; i++ {
		if err := log.append(Event{
			Time:   base.Add(time.Duration(i) * time.Second),
			Event:  EventLinkUp,
			Detail: rotationDetail(i),
		}); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}
	dir := filepath.Dir(path)
	if got, want := auditDirectoryNames(t, dir), []string{"audit.log"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("rotation off left %v, want only %v", got, want)
	}
	if info, err := os.Stat(path); err != nil {
		t.Fatalf("stat audit.log: %v", err)
	} else if info.Size() < 1000 {
		t.Errorf("audit.log is %d bytes, want the records it accumulated", info.Size())
	}
}

// TestConfigAuditRotationPreservesMode checks that the new file keeps the
// replaced file's mode.
func TestConfigAuditRotationPreservesMode(t *testing.T) {
	// A restrictive umask makes the create alone yield 0600, so only the
	// explicit chmod can give the new file the replaced file's mode.
	oldUmask := syscall.Umask(0o077)
	t.Cleanup(func() { syscall.Umask(oldUmask) })

	dir := t.TempDir()
	path := filepath.Join(dir, "audit.log")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatalf("seed audit log: %v", err)
	}
	if err := os.Chmod(path, 0o666); err != nil {
		t.Fatalf("chmod audit log: %v", err)
	}
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	log, err := openAudit(path, time.Now, logger)
	if err != nil {
		t.Fatalf("open audit log: %v", err)
	}
	t.Cleanup(func() { _ = log.close() })
	log.limits = func() auditLimits { return auditLimits{maxBytes: 300, keep: 1} }

	base := auditTestClock(t)
	for i := 0; i < 4; i++ {
		if err := log.append(Event{
			Time:   base.Add(time.Duration(i) * time.Second),
			Event:  EventLinkUp,
			Detail: rotationDetail(i),
		}); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat rotated audit.log: %v", err)
	}
	if got := info.Mode().Perm(); got != 0o666 {
		t.Errorf("rotated audit file mode = %04o, want 0666", got)
	}
	genPath := filepath.Join(dir, "audit.log.1")
	genInfo, err := os.Stat(genPath)
	if err != nil {
		t.Fatalf("stat rotated audit.log.1: %v", err)
	}
	if got := genInfo.Mode().Perm(); got != 0o666 {
		t.Errorf("rotated audit.log.1 mode = %04o, want 0666", got)
	}
	if _, err := log.read(time.Time{}, 0); err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	if got := auditFileModeOf(t, genPath); got != 0o666 {
		t.Errorf("audit.log.1 mode after read = %04o, want 0666", got)
	}
}

func auditFileModeOf(t *testing.T, path string) os.FileMode {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	return info.Mode().Perm()
}

// TestConfigAuditRotationPreservesOwner checks that the new file keeps the
// replaced file's owner and group. The seed belongs to root with another group,
// which only root can give, so removing the chown leaves the new file with the
// creating account's group and fails this test.
func TestConfigAuditRotationPreservesOwner(t *testing.T) {
	//rootreq:allow REQ-broker-config-138 a system Broker runs as root, so only root can give the seed another group and observe that the new file keeps it
	if os.Geteuid() != 0 {
		t.Skip("giving the seed another group needs root; run as root to check that the new file keeps it")
	}
	const uid, gid = 0, 65534
	dir := t.TempDir()
	path := filepath.Join(dir, "audit.log")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatalf("seed audit log: %v", err)
	}
	if err := os.Chown(path, uid, gid); err != nil {
		t.Fatalf("chown audit log: %v", err)
	}
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	log, err := openAudit(path, time.Now, logger)
	if err != nil {
		t.Fatalf("open audit log: %v", err)
	}
	t.Cleanup(func() { _ = log.close() })
	log.limits = func() auditLimits { return auditLimits{maxBytes: 300, keep: 1} }

	base := auditTestClock(t)
	for i := 0; i < 4; i++ {
		if err := log.append(Event{
			Time:   base.Add(time.Duration(i) * time.Second),
			Event:  EventLinkUp,
			Detail: rotationDetail(i),
		}); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat rotated audit.log: %v", err)
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatal("the rotated file has no owner information")
	}
	if stat.Uid != uid || stat.Gid != gid {
		t.Errorf("rotated file owner is %d:%d, want the replaced file's %d:%d", stat.Uid, stat.Gid, uid, gid)
	}
}

// TestConfigAuditRotationOversizedRecord checks that a record larger than the
// limit is written whole.
func TestConfigAuditRotationOversizedRecord(t *testing.T) {
	log, path, _ := newRotationTestLog(t)
	const limit = int64(50)
	log.limits = func() auditLimits { return auditLimits{maxBytes: limit, keep: 2} }

	if err := log.append(Event{
		Time:   auditTestClock(t),
		Event:  EventLinkUp,
		Detail: rotationDetail(0),
	}); err != nil {
		t.Fatalf("append: %v", err)
	}

	dir := filepath.Dir(path)
	if got, want := auditDirectoryNames(t, dir), []string{"audit.log"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("oversized record left %v, want only %v", got, want)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read audit.log: %v", err)
	}
	if len(data) <= int(limit) {
		t.Errorf("audit.log holds %d bytes, want the whole oversized record", len(data))
	}
	lines := bytes.Split(bytes.TrimSpace(data), []byte("\n"))
	if len(lines) != 1 {
		t.Fatalf("audit.log holds %d lines, want 1", len(lines))
	}
	event, err := decodeEvent(lines[0])
	if err != nil {
		t.Fatalf("decode the record: %v", err)
	}
	if event.Detail != rotationDetail(0) {
		t.Errorf("record detail = %q, want the whole record", event.Detail)
	}
}

// TestConfigAuditRotationFailureLogsOnceAMinute checks that a failed rotation
// keeps writing to the held file and reports at most once a minute.
func TestConfigAuditRotationFailureLogsOnceAMinute(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can rotate in a directory without write permission")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "audit.log")
	clock := &auditTestClockControl{now: auditTestClock(t)}
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	log, err := openAudit(path, clock.Now, logger)
	if err != nil {
		t.Fatalf("open audit log: %v", err)
	}
	t.Cleanup(func() { _ = log.close() })
	log.limits = func() auditLimits { return auditLimits{maxBytes: 300, keep: 1} }

	base := auditTestClock(t)
	write := func(i int) {
		if err := log.append(Event{
			Time:   base.Add(time.Duration(i) * time.Second),
			Event:  EventLinkUp,
			Detail: rotationDetail(i),
		}); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}
	write(0)
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatalf("make the audit directory unwritable: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })

	write(1)
	if got := strings.Count(logs.String(), "config_audit_rotate_failed"); got != 1 {
		t.Fatalf("rotation failures logged %d times, want 1", got)
	}
	write(2)
	if got := strings.Count(logs.String(), "config_audit_rotate_failed"); got != 1 {
		t.Fatalf("rotation failures logged %d times within a minute, want 1", got)
	}
	records, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read the held file: %v", err)
	}
	if len(records) != 3 {
		t.Fatalf("the held file holds %d records, want 3", len(records))
	}

	clock.Advance(61 * time.Second)
	write(3)
	if got := strings.Count(logs.String(), "config_audit_rotate_failed"); got != 2 {
		t.Fatalf("rotation failures logged %d times after a minute, want 2", got)
	}
}

// TestConfigAuditRotationPersistentCreateFailureKeepsWritingHeldFile checks
// that when rotation creates a new audit.log and the create keeps failing,
// every later record is written to the renamed audit.log.1 and the failure is
// logged at most once a minute.
func TestConfigAuditRotationPersistentCreateFailureKeepsWritingHeldFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "audit.log")
	clock := &auditTestClockControl{now: auditTestClock(t)}
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	log, err := openAudit(path, clock.Now, logger)
	if err != nil {
		t.Fatalf("open audit log: %v", err)
	}
	t.Cleanup(func() { _ = log.close() })
	log.limits = func() auditLimits { return auditLimits{maxBytes: 300, keep: 1} }

	original := auditRotateOpenFile
	auditRotateOpenFile = func(name string, mode os.FileMode, logger *slog.Logger, repair bool) (*os.File, error) {
		return nil, errors.New("injected persistent create failure")
	}
	t.Cleanup(func() { auditRotateOpenFile = original })

	base := auditTestClock(t)
	next := 0
	write := func() {
		t.Helper()
		if err := log.append(Event{
			Time:   base.Add(time.Duration(next) * time.Second),
			Event:  EventLinkUp,
			Detail: rotationDetail(next),
		}); err != nil {
			t.Fatalf("append %d: %v", next, err)
		}
		next++
	}
	for i := 0; i < 8; i++ {
		write()
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("audit.log after persistent create failure = %v, want missing", err)
	}
	if got := strings.Count(logs.String(), "config_audit_rotate_failed"); got != 1 {
		t.Fatalf("rotation failures logged %d times, want 1", got)
	}

	clock.Advance(61 * time.Second)
	write()
	if got := strings.Count(logs.String(), "config_audit_rotate_failed"); got != 2 {
		t.Fatalf("rotation failures logged %d times after a minute, want 2", got)
	}
	clock.Advance(10 * time.Second)
	write()
	if got := strings.Count(logs.String(), "config_audit_rotate_failed"); got != 2 {
		t.Fatalf("rotation failures logged %d times within a minute, want 2", got)
	}

	records := auditFileRecords(t, filepath.Join(dir, "audit.log.1"))
	if len(records) != next {
		t.Fatalf("audit.log.1 holds %d records, want all %d", len(records), next)
	}
	for i, event := range records {
		if got := rotationDetailIndex(t, event.Detail); got != i {
			t.Fatalf("audit.log.1 record %d is %d, want %d", i, got, i)
		}
	}
}

// TestConfigAuditRotationFailedCreateRetriesOnlyCreate checks that after a
// failed create the next write creates the file without shifting the
// generations again.
func TestConfigAuditRotationFailedCreateRetriesOnlyCreate(t *testing.T) {
	log, path, _ := newRotationTestLog(t)
	log.limits = func() auditLimits { return auditLimits{maxBytes: 300, keep: 3} }

	base := auditTestClock(t)
	next := 0
	write := func() {
		if err := log.append(Event{
			Time:   base.Add(time.Duration(next) * time.Second),
			Event:  EventLinkUp,
			Detail: rotationDetail(next),
		}); err != nil {
			t.Fatalf("append %d: %v", next, err)
		}
		next++
	}
	dir := filepath.Dir(path)
	for i := 0; i < 3; i++ {
		write()
	}

	original := auditRotateOpenFile
	failNext := true
	auditRotateOpenFile = func(name string, mode os.FileMode, logger *slog.Logger, repair bool) (*os.File, error) {
		if failNext {
			failNext = false
			return nil, errors.New("injected create failure")
		}
		return original(name, mode, logger, repair)
	}
	t.Cleanup(func() { auditRotateOpenFile = original })

	failed := false
	for i := 0; i < 20; i++ {
		write()
		if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
			failed = true
			break
		}
	}
	if !failed {
		t.Fatal("the injected create failure did not take effect")
	}
	gen1Before, err := os.ReadFile(filepath.Join(dir, "audit.log.1"))
	if err != nil {
		t.Fatalf("read audit.log.1 after the failed create: %v", err)
	}
	gen2Before, err := os.ReadFile(filepath.Join(dir, "audit.log.2"))
	if err != nil {
		t.Fatalf("read audit.log.2 after the failed create: %v", err)
	}
	gen3Before, err := os.ReadFile(filepath.Join(dir, "audit.log.3"))
	if err != nil {
		t.Fatalf("read audit.log.3 after the failed create: %v", err)
	}

	write()
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("the retried create made no audit.log: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "audit.log.4")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the retried create shifted the generations again: audit.log.4 exists")
	}
	for name, before := range map[string][]byte{
		"audit.log.1": gen1Before,
		"audit.log.2": gen2Before,
		"audit.log.3": gen3Before,
	} {
		after, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatalf("read %s after the retry: %v", name, err)
		}
		if !bytes.Equal(before, after) {
			t.Errorf("the retried create changed %s", name)
		}
	}
}

// openFixedClockAudit opens an audit log whose clock stays at base.
func openFixedClockAudit(t *testing.T, path string, base time.Time) *auditLog {
	t.Helper()
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	log, err := openAudit(path, func() time.Time { return base }, logger)
	if err != nil {
		t.Fatalf("open audit log: %v", err)
	}
	t.Cleanup(func() { _ = log.close() })
	return log
}

// sameAuditEvents reports whether got and want hold the same records in the
// same order.
func sameAuditEvents(got, want []Event) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if !got[i].Time.Equal(want[i].Time) || got[i].Event != want[i].Event || got[i].Detail != want[i].Detail {
			return false
		}
	}
	return true
}

func eventDetails(events []Event) []string {
	details := make([]string, len(events))
	for i, event := range events {
		details[i] = event.Detail
	}
	return details
}

// TestConfigAuditReadAcrossGenerationsWithLimit checks that reading covers the
// kept generations, sorts by time and trims to the newest limit, including a
// flushed window and records written out of time order within the window.
func TestConfigAuditReadAcrossGenerationsWithLimit(t *testing.T) {
	base := auditTestClock(t)
	path := filepath.Join(t.TempDir(), "audit.log")
	log := openFixedClockAudit(t, path, base)
	log.limits = func() auditLimits { return auditLimits{maxBytes: 400, keep: 3} }

	if err := log.append(Event{
		Time:     base,
		Event:    EventConnectionRejected,
		MergeKey: "source:203.0.113.7/32",
		Detail:   "rejected",
	}); err != nil {
		t.Fatalf("open the merge window: %v", err)
	}
	offsets := []time.Duration{1, 2, 3, 4, 6, 5, 7, 8, 9, 10, 11, 12}
	for i, minutes := range offsets {
		if err := log.append(Event{
			Time:   base.Add(minutes * time.Minute),
			Event:  EventLinkUp,
			Detail: rotationDetail(i),
		}); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}
	log.flush()
	if _, err := os.Stat(filepath.Join(filepath.Dir(path), "audit.log.1")); err != nil {
		t.Fatalf("the records did not rotate: %v", err)
	}

	all, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read every generation: %v", err)
	}
	var onDisk []Event
	for _, name := range auditDirectoryNames(t, filepath.Dir(path)) {
		if name == "audit.log" || strings.HasPrefix(name, "audit.log.") {
			onDisk = append(onDisk, auditFileRecords(t, filepath.Join(filepath.Dir(path), name))...)
		}
	}
	sort.SliceStable(onDisk, func(i, j int) bool { return onDisk[i].Time.Before(onDisk[j].Time) })
	if !sameAuditEvents(all, onDisk) {
		t.Fatalf("the read returned %v, want the kept generations' records %v", eventDetails(all), eventDetails(onDisk))
	}
	if len(all) >= len(offsets)+1 {
		t.Fatalf("the read kept %d records, want fewer than all %d", len(all), len(offsets)+1)
	}
	for limit := 1; limit <= len(all)+2; limit++ {
		got, err := log.read(time.Time{}, limit)
		if err != nil {
			t.Fatalf("read with limit %d: %v", limit, err)
		}
		want := all
		if limit < len(all) {
			want = all[len(all)-limit:]
		}
		if !sameAuditEvents(got, want) {
			t.Errorf("read with limit %d = %v, want the newest records %v", limit, eventDetails(got), eventDetails(want))
		}
	}

	since := all[3].Time
	filtered, err := log.read(since, 0)
	if err != nil {
		t.Fatalf("read since %v: %v", since, err)
	}
	if !sameAuditEvents(filtered, all[3:]) {
		t.Errorf("read since %v = %v, want %v", since, eventDetails(filtered), eventDetails(all[3:]))
	}
	filtered, err = log.read(since, 2)
	if err != nil {
		t.Fatalf("read since %v with limit 2: %v", since, err)
	}
	if !sameAuditEvents(filtered, all[len(all)-2:]) {
		t.Errorf("read since %v with limit 2 = %v, want the newest two %v",
			since, eventDetails(filtered), eventDetails(all[len(all)-2:]))
	}
}

// TestConfigAuditReadSkipsMissingAndLinkedGenerations checks that a missing
// middle generation is skipped and a symbolic link named like one is not
// followed.
func TestConfigAuditReadSkipsMissingAndLinkedGenerations(t *testing.T) {
	base := auditTestClock(t)
	path := filepath.Join(t.TempDir(), "audit.log")
	log := openFixedClockAudit(t, path, base)
	log.limits = func() auditLimits { return auditLimits{maxBytes: 400, keep: 3} }

	for i := 0; i < 20; i++ {
		if err := log.append(Event{
			Time:   base.Add(time.Duration(i) * time.Minute),
			Event:  EventLinkUp,
			Detail: rotationDetail(i),
		}); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}
	dir := filepath.Dir(path)
	gen2 := filepath.Join(dir, "audit.log.2")
	if _, err := os.Stat(gen2); err != nil {
		t.Fatalf("the setup did not fill audit.log.2: %v", err)
	}
	all, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read every generation: %v", err)
	}
	removed := map[string]bool{}
	for _, event := range auditFileRecords(t, gen2) {
		removed[event.Detail] = true
	}
	if err := os.Remove(gen2); err != nil {
		t.Fatalf("remove audit.log.2: %v", err)
	}
	var want []Event
	for _, event := range all {
		if !removed[event.Detail] {
			want = append(want, event)
		}
	}
	if len(want) == len(all) {
		t.Fatal("the missing generation held no kept record")
	}

	target := filepath.Join(t.TempDir(), "elsewhere.log")
	line, err := encodeEvent(Event{Time: base, Event: EventLinkUp, Detail: "symlinked"})
	if err != nil {
		t.Fatalf("encode the linked record: %v", err)
	}
	if err := os.WriteFile(target, line, 0o600); err != nil {
		t.Fatalf("write the link target: %v", err)
	}
	if err := os.Symlink(target, gen2); err != nil {
		t.Fatalf("create the generation link: %v", err)
	}

	got, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read with a linked generation: %v", err)
	}
	if !sameAuditEvents(got, want) {
		t.Errorf("read with a linked generation = %v, want %v (the link is not followed)",
			eventDetails(got), eventDetails(want))
	}
}

// TestConfigAuditReadStopsBeforeOlderGenerations checks that a limited read
// opens no older generation once it cannot change the result.
func TestConfigAuditReadStopsBeforeOlderGenerations(t *testing.T) {
	base := auditTestClock(t)
	path := filepath.Join(t.TempDir(), "audit.log")
	log := openFixedClockAudit(t, path, base)
	log.limits = func() auditLimits { return auditLimits{maxBytes: 400, keep: 5} }

	for i := 0; i < 12; i++ {
		if err := log.append(Event{
			Time:   base.Add(time.Duration(i) * time.Hour),
			Event:  EventLinkUp,
			Detail: rotationDetail(i),
		}); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}
	generations := 0
	for _, name := range auditDirectoryNames(t, filepath.Dir(path)) {
		if name != "audit.log" && strings.HasPrefix(name, "audit.log.") {
			generations++
		}
	}
	if generations < 3 {
		t.Fatalf("the setup made %d generations, want at least 3", generations)
	}

	original := auditOpenGeneration
	opened := 0
	auditOpenGeneration = func(name string, logger *slog.Logger, repair bool) (*os.File, error) {
		opened++
		return original(name, logger, repair)
	}
	t.Cleanup(func() { auditOpenGeneration = original })

	opened = 0
	if _, err := log.read(time.Time{}, 1); err != nil {
		t.Fatalf("read with limit 1: %v", err)
	}
	if opened >= generations {
		t.Errorf("the limited read opened %d of %d generations, want fewer", opened, generations)
	}

	opened = 0
	if _, err := log.read(time.Time{}, 0); err != nil {
		t.Fatalf("read every generation: %v", err)
	}
	if opened != generations {
		t.Errorf("the full read opened %d generations, want %d", opened, generations)
	}
}

// TestConfigAuditReadStartsAtTheNewestGeneration checks that a read takes the
// generations newest first: with one record an hour each generation is far
// older than the merge window, so starting at the oldest one stops before the
// newer generations that hold records after since or the newest records.
func TestConfigAuditReadStartsAtTheNewestGeneration(t *testing.T) {
	base := auditTestClock(t)
	path := filepath.Join(t.TempDir(), "audit.log")
	log := openFixedClockAudit(t, path, base)
	log.limits = func() auditLimits { return auditLimits{maxBytes: 400, keep: 5} }

	// Eight records fill audit.log.1 through audit.log.4, each with two
	// records an hour apart; the current file holds the last one.
	const records = 9
	for i := 0; i < records; i++ {
		if err := log.append(Event{
			Time:   base.Add(time.Duration(i) * time.Hour),
			Event:  EventLinkUp,
			Detail: rotationDetail(i),
		}); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}
	dir := filepath.Dir(path)
	for _, name := range []string{"audit.log.1", "audit.log.2", "audit.log.3", "audit.log.4"} {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			t.Fatalf("%s does not exist: %v", name, err)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "audit.log.5")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the setup made more than four generations")
	}

	event := func(i int) Event {
		return Event{Time: base.Add(time.Duration(i) * time.Hour), Event: EventLinkUp, Detail: rotationDetail(i)}
	}
	wantFrom2 := []Event{event(4), event(5), event(6), event(7), event(8)}
	got, err := log.read(base.Add(4*time.Hour), 0)
	if err != nil {
		t.Fatalf("read since the first record of audit.log.2: %v", err)
	}
	if !sameAuditEvents(got, wantFrom2) {
		t.Errorf("read since audit.log.2's first record = %v, want %v", eventDetails(got), eventDetails(wantFrom2))
	}

	newest, err := log.read(time.Time{}, 3)
	if err != nil {
		t.Fatalf("read the newest three: %v", err)
	}
	if want := wantFrom2[len(wantFrom2)-3:]; !sameAuditEvents(newest, want) {
		t.Errorf("read with limit 3 = %v, want the newest three on disk %v", eventDetails(newest), eventDetails(want))
	}
}

// TestConfigAuditReadAfterFailedCreateCountsEachRecordOnce checks that the
// held descriptor, renamed to audit.log.1 by a rotation whose create failed, is
// read once as the current file and not again as a generation.
func TestConfigAuditReadAfterFailedCreateCountsEachRecordOnce(t *testing.T) {
	log, path, _ := newRotationTestLog(t)
	log.limits = func() auditLimits { return auditLimits{maxBytes: 300, keep: 2} }

	original := auditRotateOpenFile
	failNext := true
	auditRotateOpenFile = func(name string, mode os.FileMode, logger *slog.Logger, repair bool) (*os.File, error) {
		if failNext {
			failNext = false
			return nil, errors.New("injected create failure")
		}
		return original(name, mode, logger, repair)
	}
	t.Cleanup(func() { auditRotateOpenFile = original })

	base := auditTestClock(t)
	writes := 0
	write := func() {
		if err := log.append(Event{
			Time:   base.Add(time.Duration(writes) * time.Second),
			Event:  EventLinkUp,
			Detail: rotationDetail(writes),
		}); err != nil {
			t.Fatalf("append %d: %v", writes, err)
		}
		writes++
	}
	for i := 0; i < 20; i++ {
		write()
		if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
			break
		}
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("the injected create failure did not take effect")
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(path), "audit.log.1")); err != nil {
		t.Fatalf("the held descriptor was not renamed to audit.log.1: %v", err)
	}

	records, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read after the failed create: %v", err)
	}
	if len(records) != writes {
		t.Fatalf("the read returned %d records for %d writes", len(records), writes)
	}
	seen := make(map[string]int, writes)
	for _, record := range records {
		seen[record.Detail]++
	}
	for i := 0; i < writes; i++ {
		if got := seen[rotationDetail(i)]; got != 1 {
			t.Errorf("record %d appears %d times, want once", i, got)
		}
	}
}

// TestConfigAuditRotationRenameFailureDoesNotReshift checks that a failed
// rename of the current file is retried without shifting the generations a
// second time, so no generation is lost.
func TestConfigAuditRotationRenameFailureDoesNotReshift(t *testing.T) {
	log, path, _ := newRotationTestLog(t)
	const limit = int64(400)
	log.limits = func() auditLimits { return auditLimits{maxBytes: limit, keep: 3} }
	dir := filepath.Dir(path)
	base := auditTestClock(t)
	next := 0
	write := func() {
		if err := log.append(Event{
			Time:   base.Add(time.Duration(next) * time.Second),
			Event:  EventLinkUp,
			Detail: rotationDetail(next),
		}); err != nil {
			t.Fatalf("append %d: %v", next, err)
		}
		next++
	}

	for i := 0; i < 40; i++ {
		write()
		if _, err := os.Stat(filepath.Join(dir, "audit.log.2")); err == nil {
			break
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "audit.log.2")); err != nil {
		t.Fatalf("the setup did not fill audit.log.2: %v", err)
	}

	original := auditRenameFile
	failCurrent := true
	auditRenameFile = func(from, to string) error {
		if failCurrent && from == path {
			failCurrent = false
			return errors.New("injected rename failure")
		}
		return original(from, to)
	}
	t.Cleanup(func() { auditRenameFile = original })

	failed := false
	for i := 0; i < 10 && !failed; i++ {
		write()
		if _, err := os.Stat(filepath.Join(dir, "audit.log.3")); err == nil {
			if _, err := os.Stat(filepath.Join(dir, "audit.log.1")); errors.Is(err, os.ErrNotExist) {
				failed = true
			}
		}
	}
	if !failed {
		t.Fatal("the injected rename failure did not take effect")
	}

	gen2Before, err := os.ReadFile(filepath.Join(dir, "audit.log.2"))
	if err != nil {
		t.Fatalf("read audit.log.2 after the failed rename: %v", err)
	}
	gen3Before, err := os.ReadFile(filepath.Join(dir, "audit.log.3"))
	if err != nil {
		t.Fatalf("read audit.log.3 after the failed rename: %v", err)
	}
	currentBefore, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read the held audit file after the failed rename: %v", err)
	}

	write()

	if got, err := os.ReadFile(filepath.Join(dir, "audit.log.1")); err != nil {
		t.Fatalf("read audit.log.1 after the retry: %v", err)
	} else if !bytes.Equal(got, currentBefore) {
		t.Error("audit.log.1 does not hold the file renamed on the retry")
	}
	for name, before := range map[string][]byte{"audit.log.2": gen2Before, "audit.log.3": gen3Before} {
		after, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatalf("read %s after the retry: %v", name, err)
		}
		if !bytes.Equal(before, after) {
			t.Errorf("the retry shifted or removed %s a second time", name)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "audit.log.4")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the retry shifted the generations a second time: audit.log.4 exists")
	}

	var details []string
	for _, name := range []string{"audit.log.3", "audit.log.2", "audit.log.1", "audit.log"} {
		for _, event := range auditFileRecords(t, filepath.Join(dir, name)) {
			details = append(details, event.Detail)
		}
	}
	if len(details) == 0 {
		t.Fatal("the kept generations hold no record")
	}
	last := rotationDetailIndex(t, details[len(details)-1])
	for i, detail := range details {
		want := last - (len(details) - 1 - i)
		if got := rotationDetailIndex(t, detail); got != want {
			t.Fatalf("record %d is %d, want the contiguous sequence ending at %d", i, got, last)
		}
	}
}

// TestConfigAuditRotationShiftFailureResumesAtTheFailedStep checks that a
// shift that fails after moving the higher generations resumes at the failed
// one instead of moving the recreated name a second time and overwriting the
// generation that should have become the highest.
func TestConfigAuditRotationShiftFailureResumesAtTheFailedStep(t *testing.T) {
	log, path, _ := newRotationTestLog(t)
	log.limits = func() auditLimits { return auditLimits{maxBytes: 400, keep: 5} }
	dir := filepath.Dir(path)
	base := auditTestClock(t)
	next := 0
	write := func() {
		if err := log.append(Event{
			Time:   base.Add(time.Duration(next) * time.Second),
			Event:  EventLinkUp,
			Detail: rotationDetail(next),
		}); err != nil {
			t.Fatalf("append %d: %v", next, err)
		}
		next++
	}

	for i := 0; i < 100; i++ {
		write()
		if _, err := os.Stat(filepath.Join(dir, "audit.log.4")); err == nil {
			break
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "audit.log.4")); err != nil {
		t.Fatalf("the setup did not fill audit.log.4: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "audit.log.5")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the setup already has audit.log.5")
	}

	before := map[string][]byte{}
	for _, name := range []string{"audit.log", "audit.log.1", "audit.log.2", "audit.log.3", "audit.log.4"} {
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		before[name] = data
	}

	original := auditRenameFile
	fired := false
	auditRenameFile = func(from, to string) error {
		if !fired && from == filepath.Join(dir, "audit.log.1") {
			fired = true
			return errors.New("injected shift failure")
		}
		return original(from, to)
	}
	t.Cleanup(func() { auditRenameFile = original })

	for i := 0; i < 100 && !fired; i++ {
		write()
	}
	if !fired {
		t.Fatal("the injected shift failure did not take effect")
	}

	currentAfterFailure, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read the held audit file after the failed shift: %v", err)
	}

	write()

	for name, want := range map[string][]byte{
		"audit.log.1": currentAfterFailure,
		"audit.log.2": before["audit.log.1"],
		"audit.log.3": before["audit.log.2"],
		"audit.log.4": before["audit.log.3"],
		"audit.log.5": before["audit.log.4"],
	} {
		got, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatalf("read %s after the retry: %v", name, err)
		}
		if !bytes.Equal(got, want) {
			t.Errorf("%s after the retry does not hold the expected generation", name)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "audit.log.6")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the retry shifted the generations a second time: audit.log.6 exists")
	}
}

// TestConfigAuditAppendWhileRotationLosesNoLine checks that records the
// one-shot helper appends while the writer rotates are all kept across the
// generations.
func TestConfigAuditAppendWhileRotationLosesNoLine(t *testing.T) {
	log, path, _ := newRotationTestLog(t)
	log.limits = func() auditLimits { return auditLimits{maxBytes: 400, keep: 20} }
	base := auditTestClock(t)
	const writerRecords = 30
	const appendedRecords = 10

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < writerRecords; i++ {
			if err := log.append(Event{
				Time:   base.Add(time.Duration(i) * time.Second),
				Event:  EventLinkUp,
				Detail: rotationDetail(i),
			}); err != nil {
				t.Errorf("append %d: %v", i, err)
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < appendedRecords; i++ {
			if err := AppendAudit(path, Event{
				Time:   base.Add(time.Duration(i) * time.Second),
				Event:  EventUpdateFailed,
				Detail: rotationDetail(100 + i),
			}); err != nil {
				t.Errorf("AppendAudit %d: %v", i, err)
				return
			}
		}
	}()
	wg.Wait()

	dir := filepath.Dir(path)
	seen := make(map[string]int)
	for _, name := range auditDirectoryNames(t, dir) {
		if name != "audit.log" && !strings.HasPrefix(name, "audit.log.") {
			continue
		}
		for _, event := range auditFileRecords(t, filepath.Join(dir, name)) {
			seen[event.Detail]++
		}
	}
	for i := 0; i < writerRecords; i++ {
		if got := seen[rotationDetail(i)]; got != 1 {
			t.Errorf("writer record %d appears %d times across the generations, want 1", i, got)
		}
	}
	for i := 0; i < appendedRecords; i++ {
		if got := seen[rotationDetail(100+i)]; got != 1 {
			t.Errorf("AppendAudit record %d appears %d times across the generations, want 1", i, got)
		}
	}
}

// TestConfigAuditAppendRetriesPathChangedDuringOpen checks that an append whose
// ownership check sees the audit log rotated between its open and lstat retries
// and writes its record to the new current file.
func TestConfigAuditAppendRetriesPathChangedDuringOpen(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "audit.log")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatalf("seed audit log: %v", err)
	}
	old := ownedAfterOpen
	renamed := false
	var hookErr error
	ownedAfterOpen = func() {
		if renamed {
			return
		}
		renamed = true
		if err := os.Rename(path, filepath.Join(dir, "audit.log.1")); err != nil {
			hookErr = err
			return
		}
		hookErr = os.WriteFile(path, nil, 0o600)
	}
	t.Cleanup(func() { ownedAfterOpen = old })

	if err := AppendAudit(path, Event{
		Time:   auditTestClock(t),
		Event:  EventLinkUp,
		Detail: rotationDetail(0),
	}); err != nil {
		t.Fatalf("AppendAudit: %v", err)
	}
	if hookErr != nil {
		t.Fatalf("rotating the audit log in the seam: %v", hookErr)
	}
	if !renamed {
		t.Fatal("the seam did not rename the audit log between the open and lstat")
	}
	records := auditFileRecords(t, path)
	if len(records) != 1 || records[0].Detail != rotationDetail(0) {
		t.Fatalf("new audit.log holds %d records, want the appended one", len(records))
	}
	if rotated := auditFileRecords(t, filepath.Join(dir, "audit.log.1")); len(rotated) != 0 {
		t.Fatalf("renamed audit.log.1 holds %d records, want none", len(rotated))
	}
}

// TestConfigAuditAppendRetriesExclusiveCreateLstatRace checks that an exclusive
// create whose open sees the file already exists but whose classifying lstat
// sees it gone, as a concurrent rotation makes it, retries and writes its
// record.
func TestConfigAuditAppendRetriesExclusiveCreateLstatRace(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.log")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatalf("seed audit log: %v", err)
	}
	old := ownedLstat
	raced := false
	ownedLstat = func(name string, st *unix.Stat_t) error {
		if !raced {
			raced = true
			return unix.ENOENT
		}
		return old(name, st)
	}
	t.Cleanup(func() { ownedLstat = old })

	if err := AppendAudit(path, Event{
		Time:   auditTestClock(t),
		Event:  EventLinkUp,
		Detail: rotationDetail(0),
	}); err != nil {
		t.Fatalf("AppendAudit: %v", err)
	}
	if !raced {
		t.Fatal("the seam did not make the classifying lstat miss the path")
	}
	records := auditFileRecords(t, path)
	if len(records) != 1 || records[0].Detail != rotationDetail(0) {
		t.Fatalf("audit.log holds %d records, want the appended one", len(records))
	}
}

// TestConfigAuditAppendRefusesPathChangingOnEveryOpen checks that the retry is
// bounded and a path that changes on every check is still refused.
func TestConfigAuditAppendRefusesPathChangingOnEveryOpen(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "audit.log")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatalf("seed audit log: %v", err)
	}
	old := ownedAfterOpen
	attempts := 0
	var hookErr error
	ownedAfterOpen = func() {
		attempts++
		tmp := filepath.Join(dir, fmt.Sprintf("replacement-%d", attempts))
		if err := os.WriteFile(tmp, nil, 0o600); err != nil {
			hookErr = err
			return
		}
		hookErr = os.Rename(tmp, path)
	}
	t.Cleanup(func() { ownedAfterOpen = old })

	err := AppendAudit(path, Event{
		Time:   auditTestClock(t),
		Event:  EventLinkUp,
		Detail: rotationDetail(0),
	})
	if hookErr != nil {
		t.Fatalf("replacing the audit log in the seam: %v", hookErr)
	}
	if !errors.Is(err, ErrNotOwned) {
		t.Fatalf("AppendAudit error = %v, want ErrNotOwned", err)
	}
	if attempts != 3 {
		t.Fatalf("the ownership check saw the changing path %d times, want 3", attempts)
	}
}

// TestConfigAuditAppendCreatesFileRemovedByRotation checks that an append whose
// plain open finds the file a rotation removed between the two opens creates the
// file again and writes its record, so the record is not lost.
func TestConfigAuditAppendCreatesFileRemovedByRotation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.log")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatalf("seed audit log: %v", err)
	}
	original := auditOpenExistingFile
	fired := false
	auditOpenExistingFile = func(name string, logger *slog.Logger, repair bool) (*os.File, error) {
		if !fired {
			fired = true
			// A rotation renames the current file away between the exclusive
			// create and this open.
			if err := os.Remove(name); err != nil {
				return nil, err
			}
		}
		return original(name, logger, repair)
	}
	t.Cleanup(func() { auditOpenExistingFile = original })

	if err := AppendAudit(path, Event{
		Time:   auditTestClock(t),
		Event:  EventLinkUp,
		Detail: rotationDetail(0),
	}); err != nil {
		t.Fatalf("AppendAudit: %v", err)
	}
	if !fired {
		t.Fatal("the seam did not remove the audit file between the two opens")
	}
	records := auditFileRecords(t, path)
	if len(records) != 1 || records[0].Detail != rotationDetail(0) {
		t.Fatalf("audit.log holds %d records, want the appended one", len(records))
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat audit.log: %v", err)
	}
	if got := info.Mode().Perm(); got != auditFileMode {
		t.Fatalf("created audit file mode = %04o, want %04o", got, auditFileMode)
	}
}

// TestConfigAuditWindowFlushedAfterRotationLandsInNewFile checks that a merge
// window flushed after a rotation is written to the file rotation continues in.
func TestConfigAuditWindowFlushedAfterRotationLandsInNewFile(t *testing.T) {
	base := auditTestClock(t)
	path := filepath.Join(t.TempDir(), "audit.log")
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	log, err := openAudit(path, func() time.Time { return base }, logger)
	if err != nil {
		t.Fatalf("open audit log: %v", err)
	}
	t.Cleanup(func() { _ = log.close() })
	log.limits = func() auditLimits { return auditLimits{maxBytes: 400, keep: 2} }
	if err := log.append(Event{
		Time:     base,
		Event:    EventConnectionRejected,
		MergeKey: "source:203.0.113.7/32",
		Detail:   "not a peer",
	}); err != nil {
		t.Fatalf("open the merge window: %v", err)
	}

	dir := filepath.Dir(path)
	rotated := false
	for i := 1; i <= 20 && !rotated; i++ {
		if err := log.append(Event{
			Time:   base.Add(time.Duration(i) * time.Second),
			Event:  EventLinkUp,
			Detail: rotationDetail(i),
		}); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
		if _, err := os.Stat(filepath.Join(dir, "audit.log.1")); err == nil {
			rotated = true
		}
	}
	if !rotated {
		t.Fatal("no rotation happened")
	}

	log.flush()

	found := false
	for _, event := range auditFileRecords(t, path) {
		if event.Event == EventConnectionRejected {
			found = true
		}
	}
	if !found {
		t.Error("the flushed merge window is not in the file rotation continues in")
	}
	for _, event := range auditFileRecords(t, filepath.Join(dir, "audit.log.1")) {
		if event.Event == EventConnectionRejected {
			t.Error("the flushed merge window landed in the rotated file")
		}
	}
}

// TestEmbeddedAuditRotatesPersistenceLog checks that an embedded Broker with a
// persistence directory rotates P/audit.log with the same keys.
func TestEmbeddedAuditRotatesPersistenceLog(t *testing.T) {
	scaleAuditSizeToKiB(t)
	p := t.TempDir()
	rec := &recordHandler{}
	c := newEmbeddedTestCore(t, slog.New(rec))
	if err := c.loadEmbedded(EmbeddedOptions{PersistDir: p, Logger: slog.New(rec)}); err != nil {
		t.Fatalf("loadEmbedded() error = %v", err)
	}
	c.mu.Lock()
	_, maxErr := c.setLocked(Actor{}, "log.audit_max_mib", intValue(1))
	_, keepErr := c.setLocked(Actor{}, "log.audit_keep", intValue(2))
	c.mu.Unlock()
	if maxErr != nil || keepErr != nil {
		t.Fatalf("set the audit keys: %v, %v", maxErr, keepErr)
	}

	base := auditTestClock(t)
	for i := 0; i < 300; i++ {
		c.auditAppend(Event{
			Time:   base.Add(time.Duration(i) * time.Second),
			Event:  EventLinkUp,
			Detail: rotationDetail(i),
		})
	}

	stateDir := filepath.Join(p, "state")
	var names []string
	for _, name := range auditDirectoryNames(t, stateDir) {
		if name == "audit.log" || strings.HasPrefix(name, "audit.log.") {
			names = append(names, name)
		}
	}
	want := []string{"audit.log", "audit.log.1", "audit.log.2"}
	if !reflect.DeepEqual(names, want) {
		t.Fatalf("the persistence directory's state directory holds %v, want %v", names, want)
	}
	for _, name := range names {
		if info, err := os.Stat(filepath.Join(stateDir, name)); err != nil {
			t.Fatalf("stat %s: %v", name, err)
		} else if info.Size() > 1<<10 {
			t.Errorf("%s is %d bytes, past the 1 KiB limit", name, info.Size())
		}
		for _, event := range auditFileRecords(t, filepath.Join(stateDir, name)) {
			if event.Detail == "" {
				t.Errorf("%s holds an empty record", name)
			}
		}
	}
}

// TestAppendAuditDoesNotRotate checks that the one-shot helper never rotates,
// even when the file is already past the default limit.
func TestAppendAuditDoesNotRotate(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "audit.log")
	if err := os.WriteFile(path, []byte("{}\n"), 0o600); err != nil {
		t.Fatalf("seed audit log: %v", err)
	}
	if err := os.Truncate(path, (10<<20)+1); err != nil {
		t.Fatalf("grow the audit log: %v", err)
	}
	if err := AppendAudit(path, Event{Event: EventUpdateFailed, Detail: "reload failed"}); err != nil {
		t.Fatalf("AppendAudit: %v", err)
	}
	if got, want := auditDirectoryNames(t, dir), []string{"audit.log"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("AppendAudit left %v, want only %v", got, want)
	}
}

// TestREQFileTransfer094_FileEventsCarryTarget checks that each file event is
// written and read back with its target agent, and that the target is a member
// of its own rather than part of the actor or account.
func TestREQFileTransfer094_FileEventsCarryTarget(t *testing.T) {
	log, path, _ := newAuditTestLog(t, 0o700)
	base := auditTestClock(t)
	target := &TargetRef{Address: "hostA.bob/bob-1", Account: "bob"}
	peer := &PeerRef{Fingerprint: testFingerprint(0x31)}
	kinds := []EventKind{
		EventFileTokenRejected,
		EventFileContentMismatch,
		EventFileSendRefused,
		EventFileWriteRefused,
		EventFileTransferRefused,
	}
	for index, kind := range kinds {
		event := Event{
			Time:   base.Add(time.Duration(index) * time.Minute),
			Event:  kind,
			Target: target,
			Detail: "reason",
		}
		switch kind {
		case EventFileTokenRejected, EventFileContentMismatch, EventFileTransferRefused:
			event.Peer = peer
		default:
			event.Account = "bob"
		}
		if err := log.append(event); err != nil {
			t.Fatalf("append %s: %v", kind, err)
		}
	}
	log.flush()

	events, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	if len(events) != len(kinds) {
		t.Fatalf("got %d records, want one per file event kind", len(events))
	}
	seen := make(map[EventKind]bool, len(events))
	for _, event := range events {
		seen[event.Event] = true
		if event.Target == nil || *event.Target != *target {
			t.Errorf("%s target = %+v, want %+v", event.Event, event.Target, target)
		}
	}
	for _, kind := range kinds {
		if !seen[kind] {
			t.Errorf("no %s record was read back", kind)
		}
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read file: %v", err)
	}
	if !bytes.Contains(data, []byte(`"target":{"address":"hostA.bob/bob-1","account":"bob"}`)) {
		t.Errorf("the audit file does not carry the target: %s", data)
	}
}

// TestConfigAuditTargetOmittedWhenEmpty checks that a record without a target,
// or with an empty one, writes no target member.
func TestConfigAuditTargetOmittedWhenEmpty(t *testing.T) {
	log, path, _ := newAuditTestLog(t, 0o700)
	base := auditTestClock(t)
	for index, target := range []*TargetRef{nil, new(TargetRef)} {
		if err := log.append(Event{
			Time:   base.Add(time.Duration(index) * time.Minute),
			Event:  EventLinkUp,
			Target: target,
		}); err != nil {
			t.Fatalf("append: %v", err)
		}
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read file: %v", err)
	}
	if bytes.Contains(data, []byte(`"target"`)) {
		t.Fatalf("a record without a target wrote one: %s", data)
	}
}

// TestConfigAuditReadsRecordWithoutTarget checks that an audit file written
// before the target member existed still reads.
func TestConfigAuditReadsRecordWithoutTarget(t *testing.T) {
	event, err := decodeEvent([]byte(`{"time":"` + auditTestClockText + `","event":"link_up"}`))
	if err != nil {
		t.Fatalf("decodeEvent: %v", err)
	}
	if event.Event != EventLinkUp {
		t.Errorf("event = %q, want %q", event.Event, EventLinkUp)
	}
	if event.Target != nil {
		t.Errorf("target = %+v, want nil", event.Target)
	}
}

// TestEmbeddedAuditRunLogCarriesTarget checks that an embedded Broker's audit
// run log line carries the target group and uses no key runlog reserves.
func TestEmbeddedAuditRunLogCarriesTarget(t *testing.T) {
	log, rec, _, _ := newMemoryAuditTest(t)
	base := auditTestClock(t)
	if err := log.append(Event{
		Time:   base,
		Event:  EventFileTransferRefused,
		Peer:   &PeerRef{Fingerprint: testFingerprint(0x32)},
		Target: &TargetRef{Address: "hostA.bob/bob-1", Account: "bob"},
		Detail: "invalid offer",
	}); err != nil {
		t.Fatalf("append file_transfer_refused: %v", err)
	}
	log.flush()

	records := auditRunLogRecords(rec.snapshot())
	if len(records) != 1 {
		t.Fatalf("run log holds %d audit events, want 1", len(records))
	}
	record := records[0]
	group, ok := recordGroupAttr(record, "target")
	if !ok {
		t.Fatalf("the audit record has no target group: %+v", record)
	}
	if address, _ := groupField(group, "address"); address.String() != "hostA.bob/bob-1" {
		t.Errorf("target address = %v", address)
	}
	if account, _ := groupField(group, "account"); account.String() != "bob" {
		t.Errorf("target account = %v", account)
	}
	if reserved := reservedRunLogAttrs(record); len(reserved) != 0 {
		t.Errorf("record fields use runlog's reserved keys: %v", reserved)
	}
}

// TestConfigAuditFileEventsMergeByPeerAccountAndReason checks that a
// peer-triggered file event merges by its type, the peer, the target agent's
// account and the reason, and keeps the first event's target.
func TestConfigAuditFileEventsMergeByPeerAccountAndReason(t *testing.T) {
	log, path, clock, timers, _ := newAuditTestLogAt(t)
	base := auditTestClock(t)
	peerA := &PeerRef{Fingerprint: testFingerprint(0x40)}
	peerC := &PeerRef{Fingerprint: testFingerprint(0x50)}
	alice := &TargetRef{Address: "hostA.alice/a1", Account: "alice"}
	bob := &TargetRef{Address: "hostA.bob/b1", Account: "bob"}
	appendEvent := func(offset time.Duration, peer *PeerRef, target *TargetRef, reason string) {
		t.Helper()
		if err := log.append(Event{
			Time:     base.Add(offset),
			Event:    EventFileTransferRefused,
			Peer:     peer,
			Target:   target,
			MergeKey: reason,
			Detail:   reason,
		}); err != nil {
			t.Fatalf("append: %v", err)
		}
	}
	for _, offset := range []time.Duration{0, time.Minute, 2 * time.Minute} {
		appendEvent(offset, peerA, alice, "invalid_offer")
	}
	appendEvent(3*time.Minute, peerA, bob, "invalid_offer")
	appendEvent(4*time.Minute, peerC, alice, "invalid_offer")
	appendEvent(5*time.Minute, peerA, alice, "bad_kind")
	clock.Advance(2*auditMergeWindow + time.Minute)
	timers.fireAll()

	records := auditFileRecords(t, path)
	if len(records) != 4 {
		t.Fatalf("file has %d records, want four (peer, account and reason separate)", len(records))
	}
	merged := 0
	for _, record := range records {
		if record.Count == 0 {
			continue
		}
		merged++
		if record.Count != 3 {
			t.Errorf("merged count = %d, want 3", record.Count)
		}
		if record.Peer == nil || record.Peer.Fingerprint != peerA.Fingerprint {
			t.Errorf("merged peer = %+v, want peer A", record.Peer)
		}
		if record.Target == nil || record.Target.Account != "alice" || record.Detail != "invalid_offer" {
			t.Errorf("merged record = %+v, want alice and invalid_offer", record)
		}
	}
	if merged != 1 {
		t.Errorf("merged records = %d, want 1", merged)
	}
}

// TestConfigAuditFileEventsMergeAcrossOfferIDs checks that file events of the
// same peer, target account and reason merge even when their details name
// different offer ids, so the merge key is the reason and never the offer id.
func TestConfigAuditFileEventsMergeAcrossOfferIDs(t *testing.T) {
	log, path, clock, timers, _ := newAuditTestLogAt(t)
	base := auditTestClock(t)
	peer := &PeerRef{Fingerprint: testFingerprint(0x70)}
	target := &TargetRef{Address: "hostA.bob/b1", Account: "bob"}
	details := []string{
		"invalid_offer 8b1e6e0a-1c44-4c4c-9a5e-5a4c3f2b1a01",
		"invalid_offer 1f0a6d9c-2b3e-4f5a-8c7d-9e0f1a2b3c4d",
	}
	for index, detail := range details {
		if err := log.append(Event{
			Time:     base.Add(time.Duration(index) * time.Minute),
			Event:    EventFileTransferRefused,
			Peer:     peer,
			Target:   target,
			MergeKey: "invalid_offer",
			Detail:   detail,
		}); err != nil {
			t.Fatalf("append event %d: %v", index, err)
		}
	}
	clock.Advance(2*auditMergeWindow + time.Minute)
	timers.fireAll()

	records := auditFileRecords(t, path)
	if len(records) != 1 {
		t.Fatalf("file has %d records, want one merged record: %+v", len(records), records)
	}
	if records[0].Count != 2 {
		t.Errorf("merged count = %d, want 2", records[0].Count)
	}
	if records[0].Detail != details[0] {
		t.Errorf("merged detail = %q, want the first event's %q", records[0].Detail, details[0])
	}
}

// TestConfigAuditFileWindowOutsideOrdinaryCap checks that an open file window
// does not count toward the 256 ordinary windows: 256 connection_rejected
// sources still each open their own record, and no summary window appears.
func TestConfigAuditFileWindowOutsideOrdinaryCap(t *testing.T) {
	log, path, clock, timers, _ := newAuditTestLogAt(t)
	base := auditTestClock(t)
	if err := log.append(Event{
		Time:     base,
		Event:    EventFileTransferRefused,
		Peer:     &PeerRef{Fingerprint: testFingerprint(0x68)},
		Target:   &TargetRef{Address: "hostA.bob/b1", Account: "bob"},
		MergeKey: "invalid_offer",
		Detail:   "invalid_offer",
	}); err != nil {
		t.Fatalf("append file event: %v", err)
	}
	for index := 0; index < auditMaxPendingWindows; index++ {
		if err := log.append(Event{
			Time:     base,
			Event:    EventConnectionRejected,
			MergeKey: fmt.Sprintf("source:203.0.113.%d/32", index),
		}); err != nil {
			t.Fatalf("append ordinary window %d: %v", index, err)
		}
	}
	clock.Advance(auditMergeWindow)
	timers.fireAll()

	records := auditFileRecords(t, path)
	rejected, summaries, files := 0, 0, 0
	for _, record := range records {
		switch record.Event {
		case EventConnectionRejected:
			if record.Detail == auditOverflowDetail {
				summaries++
			} else {
				rejected++
			}
		case EventFileTransferRefused:
			files++
		}
	}
	if rejected != auditMaxPendingWindows {
		t.Errorf("connection_rejected records = %d, want %d", rejected, auditMaxPendingWindows)
	}
	if summaries != 0 {
		t.Errorf("summary records = %d, want none", summaries)
	}
	if files != 1 {
		t.Errorf("file_transfer_refused records = %d, want 1", files)
	}
}

// TestConfigAuditLocalFileEventsMergeByAccountAndReason checks that a local
// agent's file event merges by the event type, the account and the reason.
func TestConfigAuditLocalFileEventsMergeByAccountAndReason(t *testing.T) {
	log, path, clock, timers, _ := newAuditTestLogAt(t)
	base := auditTestClock(t)
	appendEvent := func(offset time.Duration, account, reason string) {
		t.Helper()
		if err := log.append(Event{
			Time:     base.Add(offset),
			Event:    EventFileWriteRefused,
			Account:  account,
			MergeKey: reason,
			Detail:   reason,
		}); err != nil {
			t.Fatalf("append: %v", err)
		}
	}
	for _, offset := range []time.Duration{0, time.Minute, 2 * time.Minute} {
		appendEvent(offset, "alice", "write_refused")
	}
	appendEvent(3*time.Minute, "bob", "write_refused")
	appendEvent(4*time.Minute, "alice", "quota")
	clock.Advance(2*auditMergeWindow + time.Minute)
	timers.fireAll()

	records := auditFileRecords(t, path)
	if len(records) != 3 {
		t.Fatalf("file has %d records, want three (account and reason separate)", len(records))
	}
	for _, record := range records {
		want := uint64(0)
		if record.Account == "alice" && record.Detail == "write_refused" {
			want = 3
		}
		if record.Count != want {
			t.Errorf("record %+v count = %d, want %d", record, record.Count, want)
		}
	}
}

// TestREQFileTransfer067_FileEventDistinctFromFullOrdinaryWindows checks that a
// file event gets its own record naming its peer even when the 256 ordinary
// windows are full, and that it never merges into a summary window.
func TestREQFileTransfer067_FileEventDistinctFromFullOrdinaryWindows(t *testing.T) {
	log, path, clock, timers, _ := newAuditTestLogAt(t)
	base := auditTestClock(t)
	for index := 0; index < auditMaxPendingWindows+44; index++ {
		if err := log.append(Event{
			Time:     base,
			Event:    EventConnectionRejected,
			MergeKey: fmt.Sprintf("source:203.0.113.%d/32", index),
		}); err != nil {
			t.Fatalf("append ordinary window %d: %v", index, err)
		}
	}
	peerD := &PeerRef{Fingerprint: testFingerprint(0x60)}
	target := &TargetRef{Address: "hostA.bob/b1", Account: "bob"}
	for index := 0; index < 2; index++ {
		if err := log.append(Event{
			Time:     base.Add(time.Duration(index) * time.Minute),
			Event:    EventFileTransferRefused,
			Peer:     peerD,
			Target:   target,
			MergeKey: "invalid_offer",
			Detail:   "invalid_offer",
		}); err != nil {
			t.Fatalf("append file event %d: %v", index, err)
		}
	}
	clock.Advance(auditMergeWindow + time.Minute)
	timers.fireAll()

	records := auditFileRecords(t, path)
	var fileRecords []Event
	for _, record := range records {
		if record.Event != EventFileTransferRefused {
			continue
		}
		fileRecords = append(fileRecords, record)
	}
	if len(fileRecords) != 1 {
		t.Fatalf("file has %d file_transfer_refused records, want 1", len(fileRecords))
	}
	got := fileRecords[0]
	if got.Detail == auditOverflowDetail {
		t.Fatalf("the file event merged into a summary window: %+v", got)
	}
	if got.Peer == nil || got.Peer.Fingerprint != peerD.Fingerprint {
		t.Errorf("file record peer = %+v, want peer D", got.Peer)
	}
	if got.Count != 2 {
		t.Errorf("file record count = %d, want 2", got.Count)
	}
}

// TestConfigAuditFileDetailCutOnCharacterBoundary checks that a file event's
// detail is cut to 1024 bytes without splitting a character.
func TestConfigAuditFileDetailCutOnCharacterBoundary(t *testing.T) {
	log, path, _, _, _ := newAuditTestLogAt(t)
	base := auditTestClock(t)
	tooLong := strings.Repeat("a", 1023) + "é" + "z"
	if err := log.append(Event{
		Time:     base,
		Event:    EventFileSendRefused,
		Account:  "alice",
		MergeKey: "never_send",
		Detail:   tooLong,
	}); err != nil {
		t.Fatalf("append: %v", err)
	}
	exact := strings.Repeat("b", auditMaxFileDetailBytes)
	if err := log.append(Event{
		Time:     base.Add(time.Minute),
		Event:    EventFileSendRefused,
		Account:  "alice",
		MergeKey: "other_reason",
		Detail:   exact,
	}); err != nil {
		t.Fatalf("append: %v", err)
	}
	log.flush()

	records := auditFileRecords(t, path)
	if len(records) != 2 {
		t.Fatalf("file has %d records, want 2", len(records))
	}
	for _, record := range records {
		if record.Detail == exact {
			continue
		}
		if len(record.Detail) != 1023 {
			t.Errorf("cut detail is %d bytes, want 1023", len(record.Detail))
		}
		if !utf8.ValidString(record.Detail) {
			t.Errorf("cut detail is not valid UTF-8: %q", record.Detail)
		}
		if record.Detail != strings.Repeat("a", 1023) {
			t.Errorf("cut detail = %q, want the a's before the character", record.Detail)
		}
	}
}

// TestConfigAuditFileWindowReadsOpenAndFlushes checks that ReadAudit returns an
// open file window and that FlushAudit writes it at once.
func TestConfigAuditFileWindowReadsOpenAndFlushes(t *testing.T) {
	log, path, _, _, _ := newAuditTestLogAt(t)
	base := auditTestClock(t)
	peer := &PeerRef{Fingerprint: testFingerprint(0x70)}
	target := &TargetRef{Address: "hostA.alice/a1", Account: "alice"}
	for _, offset := range []time.Duration{0, time.Minute} {
		if err := log.append(Event{
			Time:     base.Add(offset),
			Event:    EventFileContentMismatch,
			Peer:     peer,
			Target:   target,
			MergeKey: "checksum_mismatch",
			Detail:   "checksum_mismatch",
		}); err != nil {
			t.Fatalf("append: %v", err)
		}
	}
	if records := auditFileRecords(t, path); len(records) != 0 {
		t.Fatalf("file has %d records before the window flushed, want 0", len(records))
	}
	events, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if len(events) != 1 || events[0].Count != 2 {
		t.Fatalf("open read = %d records with counts %v, want one record with count 2",
			len(events), auditCounts(events))
	}
	log.flush()
	records := auditFileRecords(t, path)
	if len(records) != 1 || records[0].Count != 2 {
		t.Fatalf("after flush the file holds %d records with counts %v, want one record with count 2",
			len(records), auditCounts(records))
	}
}

// TestPeerAddedEventRoundTrips checks that peer_added is written and read back
// with its peer and detail and that it is not merged.
func TestPeerAddedEventRoundTrips(t *testing.T) {
	log, path, _ := newAuditTestLog(t, 0o700)
	peer := &PeerRef{Fingerprint: testFingerprint(0x51), Alias: "peer"}
	when := auditTestClock(t)
	first := Event{Time: when, Event: EventPeerAdded, Peer: peer, Detail: "dialer"}
	if _, ok := auditMergeKey(first); ok {
		t.Fatal("auditMergeKey reports peer_added as mergeable")
	}
	if err := log.append(first); err != nil {
		t.Fatalf("append peer_added: %v", err)
	}
	second := first
	second.Time = when.Add(time.Second)
	if err := log.append(second); err != nil {
		t.Fatalf("append second peer_added: %v", err)
	}

	events, err := log.read(time.Time{}, 0)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("read %d events, want 2 unmerged peer_added records", len(events))
	}
	for i, got := range events {
		if got.Event != EventPeerAdded {
			t.Errorf("event %d = %q, want %q", i, got.Event, EventPeerAdded)
		}
		if got.Peer == nil || *got.Peer != *peer {
			t.Errorf("event %d peer = %+v, want %+v", i, got.Peer, peer)
		}
		if got.Detail != "dialer" {
			t.Errorf("event %d detail = %q, want dialer", i, got.Detail)
		}
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read file: %v", err)
	}
	if got := strings.Count(string(data), `"event":"peer_added"`); got != 2 {
		t.Errorf("raw file holds %d peer_added records, want 2: %s", got, data)
	}
}
