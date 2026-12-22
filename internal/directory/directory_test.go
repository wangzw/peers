package directory

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/directory/directorypb"
	"github.com/wangzw/peers/internal/pairing"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

const eventTimeout = 30 * time.Second

func dirTestNow() time.Time {
	return time.Date(2026, 11, 9, 12, 0, 0, 0, time.UTC)
}

func mustSignRecord(t *testing.T, seed byte, kind directorypb.RecordKind, object string, version uint64, expires time.Time, payload any) *storedRecord {
	t.Helper()
	pub, priv := recTestKey(seed)
	r, err := signRecord(recTestBody(pub, kind, object, version, expires, payload), func(data []byte) []byte {
		return ed25519.Sign(priv, data)
	})
	if err != nil {
		t.Fatalf("sign record: %v", err)
	}
	return r
}

func dirTestDeps(t *testing.T, seed byte, dir string, net *fakeNet, logger *slog.Logger) (Deps, *fakeLinks) {
	t.Helper()
	id := newTestIdentity(seed)
	if logger == nil {
		logger, _ = newLogBuffer()
	}
	return Deps{
		Identity: id,
		Peers:    newFakePeers(),
		Links:    net.Endpoint(id.Fingerprint()),
		Settings: newFakeSettings(dir),
		Logger:   logger,
	}, net.Endpoint(id.Fingerprint())
}

func decodeRecordList(t *testing.T, payload []byte) *directorypb.RecordList {
	t.Helper()
	var list directorypb.RecordList
	if err := proto.Unmarshal(payload, &list); err != nil {
		t.Fatalf("unmarshal RecordList: %v", err)
	}
	return &list
}

// TestOpenLoadsAndPurges checks that Open drops records that expired and keeps the rest.
func TestOpenLoadsAndPurges(t *testing.T) {
	dir := t.TempDir()
	day := func(n int) time.Time { return time.Date(2026, 11, n, 12, 0, 0, 0, time.UTC) }
	first := mustSignRecord(t, 2, recKindCard, "", 1, day(1).Add(recordTTL), recTestCard("first"))
	second := mustSignRecord(t, 3, recKindCard, "", 1, day(7).Add(recordTTL), recTestCard("second"))
	mustSaveFile(t, dir, 0, toFileRecords([]*storedRecord{first, second}))

	deps, _ := dirTestDeps(t, 1, dir, newFakeNet(), nil)
	d, err := openWith(deps, newFakeClock(day(9)), realFileOps{})
	if err != nil {
		t.Fatalf("openWith: %v", err)
	}
	defer d.Close()

	d.mu.RLock()
	_, hasFirst := d.st.get(first.id)
	_, hasSecond := d.st.get(second.id)
	n := len(d.st.records)
	d.mu.RUnlock()
	if hasFirst || !hasSecond || n != 1 {
		t.Fatalf("loaded %d records (first=%v second=%v), want only the second", n, hasFirst, hasSecond)
	}

	d.persistIfDirty()
	frs, _, err := loadFile(realFileOps{}, dir)
	if err != nil {
		t.Fatalf("loadFile: %v", err)
	}
	if len(frs) != 1 || !bytes.Equal(frs[0].Raw, second.raw) {
		t.Fatalf("persisted %d records, want only the second", len(frs))
	}
}

// TestDirectoryPersistsOnlyInStateDirectory checks that directory.json is
// written in the state directory and not in the data directory.
func TestDirectoryPersistsOnlyInStateDirectory(t *testing.T) {
	dataDir := t.TempDir()
	stateDir := filepath.Join(dataDir, "state")
	if err := os.Mkdir(stateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	deps, _ := dirTestDeps(t, 1, stateDir, newFakeNet(), nil)
	d, err := openWith(deps, newFakeClock(dirTestNow()), realFileOps{})
	if err != nil {
		t.Fatalf("openWith: %v", err)
	}
	defer d.Close()

	d.mu.Lock()
	d.dirty = true
	d.mu.Unlock()
	d.persistIfDirty()

	if _, err := os.Stat(filepath.Join(stateDir, fileName)); err != nil {
		t.Fatalf("directory.json is not in the state directory: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dataDir, fileName)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("data directory holds directory.json: %v", err)
	}
}

// TestDirectoryDoesNotReadDataDirectoryFile checks that a directory.json left
// in the data directory is not read.
func TestDirectoryDoesNotReadDataDirectoryFile(t *testing.T) {
	dataDir := t.TempDir()
	stateDir := filepath.Join(dataDir, "state")
	if err := os.Mkdir(stateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	left := []byte(`{"format":1,"highest_issued":7,"records":[]}`)
	if err := os.WriteFile(filepath.Join(dataDir, fileName), left, 0o600); err != nil {
		t.Fatal(err)
	}

	deps, _ := dirTestDeps(t, 1, stateDir, newFakeNet(), nil)
	d, err := openWith(deps, newFakeClock(dirTestNow()), realFileOps{})
	if err != nil {
		t.Fatalf("openWith: %v", err)
	}
	defer d.Close()
	if d.st.highestIssued != 0 || len(d.st.records) != 0 {
		t.Fatalf("loaded highest_issued %d and %d records from the data directory, want an empty directory", d.st.highestIssued, len(d.st.records))
	}
}

// TestDirectoryFileRepairedWhenRead checks that a 0644 directory.json is
// tightened to 0600 when the directory opens it.
func TestDirectoryFileRepairedWhenRead(t *testing.T) {
	stateDir := t.TempDir()
	path := filepath.Join(stateDir, fileName)
	if err := os.WriteFile(path, []byte(`{"format":1,"highest_issued":7,"records":[]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	deps, _ := dirTestDeps(t, 1, stateDir, newFakeNet(), nil)
	d, err := openWith(deps, newFakeClock(dirTestNow()), realFileOps{})
	if err != nil {
		t.Fatalf("openWith: %v", err)
	}
	defer d.Close()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Errorf("directory.json mode = %04o, want 0600", got)
	}
	if d.st.highestIssued != 7 {
		t.Errorf("highest_issued = %d, want 7", d.st.highestIssued)
	}
}

// TestDirectoryFileSymlinkRefused checks that a symbolic link at directory.json
// fails Open with ErrNotOwned.
func TestDirectoryFileSymlinkRefused(t *testing.T) {
	stateDir := t.TempDir()
	target := filepath.Join(t.TempDir(), "target.json")
	if err := os.WriteFile(target, []byte(`{"format":1,"highest_issued":7,"records":[]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, filepath.Join(stateDir, fileName)); err != nil {
		t.Fatal(err)
	}
	deps, _ := dirTestDeps(t, 1, stateDir, newFakeNet(), nil)
	d, err := openWith(deps, newFakeClock(dirTestNow()), realFileOps{})
	if err == nil {
		d.Close()
		t.Fatal("openWith accepted a symbolic link at directory.json")
	}
	if !errors.Is(err, config.ErrNotOwned) {
		t.Fatalf("openWith error = %v, want config.ErrNotOwned", err)
	}
}

// TestDirectorySaveRecreatesRemovedStateDirectory checks that the state
// directory removed while running is recreated with mode 0700 at the next save,
// which succeeds.
func TestDirectorySaveRecreatesRemovedStateDirectory(t *testing.T) {
	parent := t.TempDir()
	logger, _ := newLogBuffer()
	if err := config.LoadEmbedded(config.EmbeddedOptions{PersistDir: parent, Logger: logger}); err != nil {
		t.Fatalf("LoadEmbedded: %v", err)
	}
	t.Cleanup(config.Close)
	stateDir := filepath.Join(parent, "state")
	deps, _ := dirTestDeps(t, 1, stateDir, newFakeNet(), nil)
	d, err := openWith(deps, newFakeClock(dirTestNow()), realFileOps{})
	if err != nil {
		t.Fatalf("openWith: %v", err)
	}
	defer d.Close()

	if err := os.Remove(filepath.Join(stateDir, "audit.log")); err != nil {
		t.Fatalf("removing the audit log: %v", err)
	}
	if err := os.Remove(stateDir); err != nil {
		t.Fatalf("removing the state directory: %v", err)
	}
	d.mu.Lock()
	d.dirty = true
	d.mu.Unlock()
	d.persistIfDirty()

	info, err := os.Stat(stateDir)
	if err != nil {
		t.Fatalf("state directory after save: %v", err)
	}
	if got := info.Mode().Perm(); got != 0o700 {
		t.Errorf("recreated state directory mode = %04o, want 0700", got)
	}
	if _, err := os.Stat(filepath.Join(stateDir, fileName)); err != nil {
		t.Fatalf("directory.json after save: %v", err)
	}
}

// TestFileRecordsRoundTrip checks that file records survive a round trip unchanged and in a stable order.
func TestFileRecordsRoundTrip(t *testing.T) {
	exp := time.Date(2026, 11, 20, 0, 0, 0, 0, time.UTC)
	card := mustSignRecord(t, 1, recKindCard, "", 10, exp, recTestCard("hostA"))
	ann := mustSignRecord(t, 2, recKindTopic, "news", 11, exp, &directorypb.TopicAnnouncement{Name: "news", Description: "updates"})
	rev := mustSignRecord(t, 2, recKindCard, "", 12, exp, &directorypb.Revocation{RevokedKind: recKindCard})
	ann.source = newTestIdentity(3).Fingerprint()

	input := []*storedRecord{card, ann, rev}
	frs := toFileRecords(input)
	recs, dropped := fromFileRecords(frs)
	if dropped != 0 {
		t.Fatalf("dropped = %d, want 0", dropped)
	}
	if len(recs) != len(input) {
		t.Fatalf("got %d records, want %d", len(recs), len(input))
	}

	byID := make(map[recordID]*storedRecord, len(recs))
	for _, r := range recs {
		byID[r.id] = r
	}
	for _, want := range input {
		got, ok := byID[want.id]
		if !ok {
			t.Fatalf("record %v is missing after the round trip", want.id)
		}
		if !bytes.Equal(got.raw, want.raw) {
			t.Errorf("raw for %v changed across the round trip", want.id)
		}
		if !bytes.Equal(got.sig, want.sig) {
			t.Errorf("signature for %v changed across the round trip", want.id)
		}
		if got.source != want.source {
			t.Errorf("source for %v = %v, want %v", want.id, got.source, want.source)
		}
	}

	reversed := toFileRecords([]*storedRecord{rev, ann, card})
	if !reflect.DeepEqual(frs, reversed) {
		t.Fatal("toFileRecords output depends on the input order")
	}
}

// TestFromFileRecordsDropsTampered checks that a record whose raw bytes were altered is dropped.
func TestFromFileRecordsDropsTampered(t *testing.T) {
	r := mustSignRecord(t, 2, recKindCard, "", 1, dirTestNow().Add(recordTTL), recTestCard("hostP"))
	frs := toFileRecords([]*storedRecord{r})
	frs[0].Raw = append([]byte(nil), frs[0].Raw...)
	frs[0].Raw[0] ^= 0xff

	recs, dropped := fromFileRecords(frs)
	if dropped != 1 {
		t.Fatalf("dropped = %d, want 1", dropped)
	}
	if len(recs) != 0 {
		t.Fatalf("kept %d tampered records, want 0", len(recs))
	}
}

// TestFromFileRecordsDropsBadSource checks that a record with an unparsable source is dropped.
func TestFromFileRecordsDropsBadSource(t *testing.T) {
	r := mustSignRecord(t, 2, recKindCard, "", 1, dirTestNow().Add(recordTTL), recTestCard("hostP"))
	frs := toFileRecords([]*storedRecord{r})
	frs[0].Source = "zz"

	recs, dropped := fromFileRecords(frs)
	if dropped != 1 {
		t.Fatalf("dropped = %d, want 1", dropped)
	}
	if len(recs) != 0 {
		t.Fatalf("kept %d records with a bad source, want 0", len(recs))
	}
}

// TestOpenUnreadableFileStartsEmpty checks that a corrupt file starts an empty directory and logs one error.
func TestOpenUnreadableFileStartsEmpty(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, fileName), []byte("not json"), 0o600); err != nil {
		t.Fatalf("write corrupt file: %v", err)
	}
	logger, logs := newLogBuffer()
	deps, _ := dirTestDeps(t, 1, dir, newFakeNet(), nil)
	deps.Logger = logger

	d, err := openWith(deps, newFakeClock(dirTestNow()), realFileOps{})
	if err != nil {
		t.Fatalf("openWith: %v", err)
	}
	defer d.Close()

	d.mu.RLock()
	n := len(d.st.records)
	d.mu.RUnlock()
	if n != 0 {
		t.Fatalf("loaded %d records from a corrupt file, want 0", n)
	}
	if got := strings.Count(logs.String(), "level=ERROR"); got != 1 {
		t.Fatalf("error log lines = %d, want 1", got)
	}
}

// TestOpenReadErrorFails checks that a read error makes Open fail with that error.
func TestOpenReadErrorFails(t *testing.T) {
	deps, _ := dirTestDeps(t, 1, t.TempDir(), newFakeNet(), nil)

	_, err := openWith(deps, newFakeClock(dirTestNow()), persistReadErrorOps{err: fs.ErrPermission})
	if err == nil {
		t.Fatal("openWith succeeded after a read error")
	}
	if !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("openWith error = %v, want fs.ErrPermission", err)
	}
}

// recordingFileOps records every file operation instead of touching the
// filesystem. A read reports a missing file so a stray load would still record
// the call.
type recordingFileOps struct {
	mu    sync.Mutex
	calls []string
}

var _ fileOps = (*recordingFileOps)(nil)

func (o *recordingFileOps) record(call string) {
	o.mu.Lock()
	o.calls = append(o.calls, call)
	o.mu.Unlock()
}

func (o *recordingFileOps) Calls() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]string(nil), o.calls...)
}

func (o *recordingFileOps) WriteFile(path string, _ []byte, _ os.FileMode) error {
	o.record("WriteFile " + path)
	return nil
}

func (o *recordingFileOps) Rename(oldpath, newpath string) error {
	o.record("Rename " + oldpath + " " + newpath)
	return nil
}

func (o *recordingFileOps) SyncDir(dir string) error {
	o.record("SyncDir " + dir)
	return nil
}

func (o *recordingFileOps) ReadFile(path string) ([]byte, error) {
	o.record("ReadFile " + path)
	return nil, fs.ErrNotExist
}

func (o *recordingFileOps) Remove(path string) error {
	o.record("Remove " + path)
	return nil
}

// TestMemoryDirectoryNeverTouchesFiles checks that an empty data directory keeps
// the directory only in memory: Open reads no file, issuing, accepting a peer's
// record and Close write or remove none, and issued versions still rise.
func TestMemoryDirectoryNeverTouchesFiles(t *testing.T) {
	net := newFakeNet()
	id := newTestIdentity(1)
	self := id.Fingerprint()
	peer := newTestIdentity(2).Fingerprint()
	settings := newFakeSettings("")
	ops := &recordingFileOps{}
	logger, _ := newLogBuffer()

	d, err := openWith(Deps{
		Identity: id,
		Peers:    newFakePeers(),
		Links:    net.Endpoint(self),
		Settings: settings,
		Logger:   logger,
	}, newFakeClock(dirTestNow()), ops)
	if err != nil {
		t.Fatalf("openWith: %v", err)
	}
	t.Cleanup(d.Close)

	d.trackLinks()
	net.Connect(self, peer)
	net.Settle(t)

	if calls := ops.Calls(); len(calls) != 0 {
		t.Fatalf("Open called fileOps: %v", calls)
	}
	d.mu.RLock()
	n := len(d.st.records)
	d.mu.RUnlock()
	if n != 0 {
		t.Fatalf("started with %d records, want an empty directory", n)
	}

	settings.SetAlias("hostBefore")
	if err := d.SetPublic(true); err != nil {
		t.Fatalf("SetPublic(true): %v", err)
	}
	cardID := recordID{publisher: self, kind: recKindCard}
	first, ok := scenarioHeld(d, cardID)
	if !ok {
		t.Fatal("SetPublic(true) issued no card")
	}

	settings.SetAlias("hostAfter")
	d.Reissue()
	second, ok := scenarioHeld(d, cardID)
	if !ok {
		t.Fatal("Reissue issued no card")
	}
	if second.version <= first.version {
		t.Fatalf("the second card is version %d, want higher than %d", second.version, first.version)
	}

	peerRec := mustSignRecord(t, 2, recKindCard, "", 1, dirTestNow().Add(recordTTL), recTestCard("hostP"))
	d.acceptBatch(peer, []*directorypb.Record{peerRec.wire()})
	if _, ok := scenarioHeld(d, peerRec.id); !ok {
		t.Fatal("the peer's record was not accepted")
	}

	d.Close()

	if calls := ops.Calls(); len(calls) != 0 {
		t.Fatalf("the memory-only directory called fileOps: %v", calls)
	}
	d.mu.RLock()
	dirty := d.dirty
	d.mu.RUnlock()
	if dirty {
		t.Fatal("dirty is still set after Close")
	}
}

type zeroIdentity struct{}

func (zeroIdentity) Fingerprint() Fingerprint { return Fingerprint{} }
func (zeroIdentity) PublicKey() []byte        { return make([]byte, ed25519.PublicKeySize) }
func (zeroIdentity) Sign([]byte) []byte       { return nil }

// TestOpenRejectsZeroIdentity checks that a zero fingerprint makes Open return ErrNoIdentity.
func TestOpenRejectsZeroIdentity(t *testing.T) {
	deps, _ := dirTestDeps(t, 1, t.TempDir(), newFakeNet(), nil)
	deps.Identity = zeroIdentity{}

	if _, err := openWith(deps, newFakeClock(dirTestNow()), realFileOps{}); !errors.Is(err, ErrNoIdentity) {
		t.Fatalf("openWith error = %v, want ErrNoIdentity", err)
	}
}

// TestOpenUsesDepsNow checks that Open and the directory use the injected clock.
func TestOpenUsesDepsNow(t *testing.T) {
	dir := t.TempDir()
	issued := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	r := mustSignRecord(t, 2, recKindCard, "", 1, issued.Add(recordTTL), recTestCard("old"))
	mustSaveFile(t, dir, 0, toFileRecords([]*storedRecord{r}))

	now := time.Date(2026, 11, 9, 12, 0, 0, 0, time.UTC)
	deps, _ := dirTestDeps(t, 1, dir, newFakeNet(), nil)
	deps.Now = func() time.Time { return now }

	d, err := Open(deps)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer d.Close()

	d.mu.RLock()
	n := len(d.st.records)
	d.mu.RUnlock()
	if n != 0 {
		t.Fatalf("kept %d expired records, want 0", n)
	}
	if got := d.now(); !got.Equal(now) {
		t.Fatalf("now() = %v, want %v", got, now)
	}
}

// TestOpenDoesNotTouchLinks checks that Open registers no link handler and sends nothing.
func TestOpenDoesNotTouchLinks(t *testing.T) {
	deps, ep := dirTestDeps(t, 1, t.TempDir(), newFakeNet(), nil)
	d, err := openWith(deps, newFakeClock(dirTestNow()), realFileOps{})
	if err != nil {
		t.Fatalf("openWith: %v", err)
	}
	defer d.Close()

	ep.mu.Lock()
	stateHandlers := len(ep.stateHandlers)
	requestHandlers := len(ep.requestHandlers)
	onUp, onDown := ep.onUp, ep.onDown
	ep.mu.Unlock()

	if stateHandlers != 0 || requestHandlers != 0 || onUp != nil || onDown != nil {
		t.Fatal("Open registered link handlers or subscriptions")
	}
	if sent := ep.Sent(); len(sent) != 0 {
		t.Fatalf("Open sent %d frames, want 0", len(sent))
	}
}

// TestTrackLinksSendsFullList checks that a link coming up receives one full RecordList.
func TestTrackLinksSendsFullList(t *testing.T) {
	dir := t.TempDir()
	now := dirTestNow()
	r := mustSignRecord(t, 2, recKindCard, "", 4, now.Add(recordTTL), recTestCard("hostP"))
	mustSaveFile(t, dir, 0, toFileRecords([]*storedRecord{r}))

	net := newFakeNet()
	deps, ea := dirTestDeps(t, 1, dir, net, nil)
	peer := newTestIdentity(2).Fingerprint()
	net.Endpoint(peer)

	d, err := openWith(deps, newFakeClock(now), realFileOps{})
	if err != nil {
		t.Fatalf("openWith: %v", err)
	}
	defer d.Close()

	d.trackLinks()
	net.Connect(deps.Identity.Fingerprint(), peer)
	net.Settle(t)

	var lists []*directorypb.RecordList
	for _, f := range ea.Sent() {
		if f.to != peer {
			t.Fatalf("sent frame to %v, want %v", f.to, peer)
		}
		switch f.kind {
		case directorypb.KindRecordList:
			lists = append(lists, decodeRecordList(t, f.payload))
		case directorypb.KindRecords:
			t.Fatal("sent a Records frame instead of a RecordList")
		default:
			t.Fatalf("sent frame kind %d, want %d", f.kind, directorypb.KindRecordList)
		}
	}
	if len(lists) != 1 {
		t.Fatalf("sent %d RecordList frames, want 1", len(lists))
	}
	if len(lists[0].Records) != 1 || !proto.Equal(lists[0].Records[0], r.recordVersion()) {
		t.Fatalf("full list = %v, want the one held record", lists[0].Records)
	}
}

// TestBroadcastSkipsSourceAndDownPeers checks that a broadcast reaches only established peers other than the source.
func TestBroadcastSkipsSourceAndDownPeers(t *testing.T) {
	net := newFakeNet()
	deps, ea := dirTestDeps(t, 1, t.TempDir(), net, nil)
	self := deps.Identity.Fingerprint()
	p := newTestIdentity(2).Fingerprint()
	q := newTestIdentity(3).Fingerprint()
	r := newTestIdentity(4).Fingerprint()

	d, err := openWith(deps, newFakeClock(dirTestNow()), realFileOps{})
	if err != nil {
		t.Fatalf("openWith: %v", err)
	}
	defer d.Close()

	d.trackLinks()
	net.Endpoint(p)
	net.Endpoint(q)
	net.Endpoint(r)
	net.Connect(self, p)
	net.Connect(self, q)
	net.Settle(t)
	before := len(ea.Sent())

	vs := []*directorypb.RecordVersion{{
		Id:      &directorypb.RecordId{Publisher: bytes.Repeat([]byte{9}, 32), Kind: recKindCard},
		Version: 7,
	}}
	d.broadcast(vs, p)

	sent := ea.Sent()[before:]
	if len(sent) != 1 {
		t.Fatalf("broadcast sent %d frames, want 1", len(sent))
	}
	if sent[0].to != q {
		t.Fatalf("broadcast sent to %v, want %v", sent[0].to, q)
	}
	if sent[0].kind != directorypb.KindRecordList {
		t.Fatalf("broadcast kind = %d, want %d", sent[0].kind, directorypb.KindRecordList)
	}
	list := decodeRecordList(t, sent[0].payload)
	if len(list.Records) != 1 || !proto.Equal(list.Records[0], vs[0]) {
		t.Fatalf("broadcast list = %v, want only the given version", list.Records)
	}
}

// TestBroadcastSendsOutsideLock checks that broadcast calls Send without holding the directory lock.
func TestBroadcastSendsOutsideLock(t *testing.T) {
	net := newFakeNet()
	deps, ea := dirTestDeps(t, 1, t.TempDir(), net, nil)
	self := deps.Identity.Fingerprint()
	peer := newTestIdentity(2).Fingerprint()
	net.Endpoint(peer)

	d, err := openWith(deps, newFakeClock(dirTestNow()), realFileOps{})
	if err != nil {
		t.Fatalf("openWith: %v", err)
	}
	defer d.Close()

	d.trackLinks()
	net.Connect(self, peer)
	net.Settle(t)

	var hooked bool
	ea.SetSendHook(func(Fingerprint, uint32) {
		hooked = true
		if !d.mu.TryLock() {
			t.Error("Send called while the directory lock is held")
			return
		}
		d.mu.Unlock()
	})

	d.broadcast([]*directorypb.RecordVersion{{
		Id:      &directorypb.RecordId{Publisher: bytes.Repeat([]byte{9}, 32), Kind: recKindCard},
		Version: 1,
	}}, Fingerprint{})
	if !hooked {
		t.Fatal("broadcast did not call Send")
	}
}

type failOnceRenameOps struct {
	realFileOps
	mu     sync.Mutex
	failed bool
}

func (o *failOnceRenameOps) Rename(oldpath, newpath string) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if !o.failed {
		o.failed = true
		return errors.New("injected rename failure")
	}
	return o.realFileOps.Rename(oldpath, newpath)
}

// TestPersistFailureKeepsMemoryAndRetries checks that a failed write keeps memory and the dirty flag for a retry.
func TestPersistFailureKeepsMemoryAndRetries(t *testing.T) {
	dir := t.TempDir()
	logger, logs := newLogBuffer()
	deps, _ := dirTestDeps(t, 1, dir, newFakeNet(), nil)
	deps.Logger = logger
	ops := &failOnceRenameOps{}

	d, err := openWith(deps, newFakeClock(dirTestNow()), ops)
	if err != nil {
		t.Fatalf("openWith: %v", err)
	}
	defer d.Close()

	r := mustSignRecord(t, 2, recKindCard, "", 1, dirTestNow().Add(recordTTL), recTestCard("hostP"))
	d.mu.Lock()
	d.st.put(r)
	d.dirty = true
	d.mu.Unlock()

	d.persistIfDirty()

	d.mu.RLock()
	_, kept := d.st.get(r.id)
	dirty := d.dirty
	d.mu.RUnlock()
	if !kept {
		t.Fatal("the record disappeared from memory after a failed write")
	}
	if !dirty {
		t.Fatal("dirty was cleared after a failed write")
	}
	if got := strings.Count(logs.String(), "level=ERROR"); got != 1 {
		t.Fatalf("error log lines = %d, want 1", got)
	}
	if _, err := os.Stat(filepath.Join(dir, fileName)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("directory file exists after a failed rename: %v", err)
	}

	d.persistIfDirty()

	d.mu.RLock()
	dirty = d.dirty
	d.mu.RUnlock()
	if dirty {
		t.Fatal("dirty is still set after a successful retry")
	}
	frs, _, err := loadFile(realFileOps{}, dir)
	if err != nil {
		t.Fatalf("loadFile: %v", err)
	}
	if len(frs) != 1 || !bytes.Equal(frs[0].Raw, r.raw) {
		t.Fatalf("persisted %d records, want the accepted one", len(frs))
	}
}

// TestClosePersistsChangeMadeDuringWrite checks that a change made while a write is in flight is persisted before Close returns.
func TestClosePersistsChangeMadeDuringWrite(t *testing.T) {
	dir := t.TempDir()
	deps, _ := dirTestDeps(t, 1, dir, newFakeNet(), nil)
	d, err := openWith(deps, newFakeClock(dirTestNow()), realFileOps{})
	if err != nil {
		t.Fatalf("openWith: %v", err)
	}

	first := mustSignRecord(t, 2, recKindCard, "", 1, dirTestNow().Add(recordTTL), recTestCard("first"))
	second := mustSignRecord(t, 3, recKindCard, "", 1, dirTestNow().Add(recordTTL), recTestCard("second"))

	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()

	var hookCalls int
	var hookMu sync.Mutex
	d.persistHook = func() {
		hookMu.Lock()
		hookCalls++
		n := hookCalls
		hookMu.Unlock()
		if n != 1 {
			return
		}
		close(entered)
		<-release
	}

	closeAtLock := make(chan struct{})
	releaseLock := make(chan struct{})
	var releaseLockOnce sync.Once
	unblockLock := func() { releaseLockOnce.Do(func() { close(releaseLock) }) }
	defer unblockLock()

	var lockCalls int
	var lockMu sync.Mutex
	afterPersistLock = func() {
		lockMu.Lock()
		lockCalls++
		n := lockCalls
		lockMu.Unlock()
		if n != 2 {
			return
		}
		close(closeAtLock)
		<-releaseLock
	}
	defer func() { afterPersistLock = nil }()

	d.mu.Lock()
	d.st.put(first)
	d.dirty = true
	d.mu.Unlock()

	persistDone := make(chan struct{})
	go func() {
		d.persistIfDirty()
		close(persistDone)
	}()
	<-entered

	d.mu.Lock()
	d.st.put(second)
	d.dirty = true
	d.mu.Unlock()

	closeDone := make(chan struct{})
	go func() {
		d.Close()
		close(closeDone)
	}()

	t.Cleanup(func() {
		unblock()
		unblockLock()
		for _, ch := range []chan struct{}{persistDone, closeDone} {
			select {
			case <-ch:
			case <-time.After(eventTimeout):
				t.Errorf("a persistence goroutine did not finish during cleanup")
			}
		}
	})

	unblock()

	select {
	case <-closeAtLock:
	case <-time.After(eventTimeout):
		t.Fatal("Close did not reach persistMu")
	}
	d.mu.RLock()
	dirty := d.dirty
	d.mu.RUnlock()
	if !dirty {
		t.Fatal("Close cleared the dirty flag before acquiring persistMu")
	}

	unblockLock()

	waitDone := func(ch chan struct{}, what string) {
		t.Helper()
		select {
		case <-ch:
		case <-time.After(eventTimeout):
			t.Fatalf("%s did not finish", what)
		}
	}
	waitDone(persistDone, "persistIfDirty")
	waitDone(closeDone, "Close")

	frs, _, err := loadFile(realFileOps{}, dir)
	if err != nil {
		t.Fatalf("loadFile: %v", err)
	}
	if len(frs) != 2 {
		t.Fatalf("persisted %d records after Close, want the 2 in memory", len(frs))
	}
}

// TestCloseIsIdempotentAndStopsHandlers checks that Close may run twice and that handlers do nothing after it.
func TestCloseIsIdempotentAndStopsHandlers(t *testing.T) {
	deps, ep := dirTestDeps(t, 1, t.TempDir(), newFakeNet(), nil)
	d, err := openWith(deps, newFakeClock(dirTestNow()), realFileOps{})
	if err != nil {
		t.Fatalf("openWith: %v", err)
	}
	d.trackLinks()
	up := ep.upCallback()
	if up == nil {
		t.Fatal("trackLinks did not subscribe")
	}

	d.Close()
	d.Close()

	up(newTestIdentity(2).Fingerprint(), make([]byte, 32))
	if sent := ep.Sent(); len(sent) != 0 {
		t.Fatalf("sent %d frames after Close, want 0", len(sent))
	}
}

type fakeClock struct {
	mu     sync.Mutex
	cond   *sync.Cond
	now    time.Time
	timers []*fakeTimer
}

var _ clock = (*fakeClock)(nil)

func newFakeClock(start ...time.Time) *fakeClock {
	c := &fakeClock{}
	if len(start) > 0 {
		c.now = start[0]
	}
	return c
}

// The caller must hold c.mu.
func (c *fakeClock) condLocked() *sync.Cond {
	if c.cond == nil {
		c.cond = sync.NewCond(&c.mu)
	}
	return c.cond
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) NewTimer(d time.Duration) timer {
	c.mu.Lock()
	defer c.mu.Unlock()
	tm := &fakeTimer{clock: c, deadline: c.now.Add(d), ch: make(chan time.Time, 1)}
	c.timers = append(c.timers, tm)
	c.condLocked().Broadcast()
	return tm
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	for _, tm := range c.timers {
		if tm.fired || tm.stopped || tm.deadline.After(c.now) {
			continue
		}
		tm.fired = true
		select {
		case tm.ch <- c.now:
		default:
		}
	}
	c.condLocked().Broadcast()
}

func (c *fakeClock) WaitTimers(t *testing.T, n int) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()

	cond := c.condLocked()
	timedOut := false
	watchdog := time.AfterFunc(eventTimeout, func() {
		c.mu.Lock()
		timedOut = true
		cond.Broadcast()
		c.mu.Unlock()
	})
	defer watchdog.Stop()

	for c.pendingLocked() < n {
		if timedOut {
			t.Fatalf("fakeClock: timed out waiting for %d pending timers (have %d)", n, c.pendingLocked())
		}
		cond.Wait()
	}
}

// The caller must hold c.mu.
func (c *fakeClock) pendingLocked() int {
	n := 0
	for _, tm := range c.timers {
		if !tm.fired && !tm.stopped {
			n++
		}
	}
	return n
}

type fakeTimer struct {
	clock    *fakeClock
	deadline time.Time
	ch       chan time.Time
	fired    bool
	stopped  bool
}

func (t *fakeTimer) C() <-chan time.Time { return t.ch }

func (t *fakeTimer) Stop() bool {
	t.clock.mu.Lock()
	defer t.clock.mu.Unlock()
	if t.fired || t.stopped {
		return false
	}
	t.stopped = true
	t.clock.condLocked().Broadcast()
	return true
}

var (
	errFakeNotEstablished = errors.New("fake net: link not established")
	errFakeUnsupported    = errors.New("fake net: no request handler")
)

type sentFrame struct {
	to      Fingerprint
	kind    uint32
	payload []byte
}

type fakeNet struct {
	mu        sync.Mutex
	cond      *sync.Cond
	endpoints map[Fingerprint]*fakeLinks
	directed  map[Fingerprint]map[Fingerprint]*directedLink
	upDone    map[Fingerprint]map[Fingerprint]bool // upDone[a][b]: a's onUp for b returned
	active    int
	done      uint64
	timedOut  bool
}

func newFakeNet() *fakeNet {
	n := &fakeNet{
		endpoints: make(map[Fingerprint]*fakeLinks),
		directed:  make(map[Fingerprint]map[Fingerprint]*directedLink),
		upDone:    make(map[Fingerprint]map[Fingerprint]bool),
	}
	n.cond = sync.NewCond(&n.mu)
	return n
}

func (n *fakeNet) Endpoint(fp Fingerprint) *fakeLinks {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.endpointLocked(fp)
}

// The caller must hold n.mu.
func (n *fakeNet) endpointLocked(fp Fingerprint) *fakeLinks {
	if ep, ok := n.endpoints[fp]; ok {
		return ep
	}
	ep := &fakeLinks{
		net:             n,
		fp:              fp,
		stateHandlers:   make(map[uint32]func(Fingerprint, []byte)),
		requestHandlers: make(map[uint32]func(context.Context, Fingerprint, []byte) (uint32, []byte)),
		status:          make(map[Fingerprint]LinkView),
	}
	n.endpoints[fp] = ep
	return ep
}

// Connect establishes a bidirectional link between a and b and delivers their
// onUp notifications, a before b. As on a real link, no frame is dispatched to
// an endpoint until its own onUp notification has returned.
func (n *fakeNet) Connect(a, b Fingerprint) {
	n.mu.Lock()
	ea := n.endpointLocked(a)
	eb := n.endpointLocked(b)
	if n.directed[a] == nil {
		n.directed[a] = make(map[Fingerprint]*directedLink)
	}
	if n.directed[b] == nil {
		n.directed[b] = make(map[Fingerprint]*directedLink)
	}
	if _, ok := n.directed[a][b]; ok {
		n.mu.Unlock()
		return
	}
	ab := &directedLink{net: n, from: a, dst: eb}
	ba := &directedLink{net: n, from: b, dst: ea}
	n.directed[a][b] = ab
	n.directed[b][a] = ba
	n.mu.Unlock()

	go ab.run()
	go ba.run()

	salt := make([]byte, 32)
	if up := ea.upCallback(); up != nil {
		up(b, salt)
	}
	n.markUp(a, b)
	if up := eb.upCallback(); up != nil {
		up(a, salt)
	}
	n.markUp(b, a)
}

func (n *fakeNet) markUp(fp, peer Fingerprint) {
	n.mu.Lock()
	if n.upDone[fp] == nil {
		n.upDone[fp] = make(map[Fingerprint]bool)
	}
	n.upDone[fp][peer] = true
	n.cond.Broadcast()
	n.mu.Unlock()
}

// The caller must hold n.mu.
func (n *fakeNet) upReturnedLocked(fp, peer Fingerprint) bool {
	return n.upDone[fp] != nil && n.upDone[fp][peer]
}

// deliveryGateHeld waits until the delivery goroutine for from->to has either
// parked a queued frame at the onUp gate or taken the frame for delivery, and
// reports whether the gate held it. The caller runs inside the destination's
// onUp notification.
func (n *fakeNet) deliveryGateHeld(from, to Fingerprint) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	l := n.directed[from][to]
	if l == nil {
		return false
	}
	for !l.gated && l.dequeued == 0 {
		n.cond.Wait()
	}
	return l.gated && l.dequeued == 0
}

// Disconnect tears down the link between a and b and delivers their onDown
// notifications, a before b.
func (n *fakeNet) Disconnect(a, b Fingerprint) {
	n.mu.Lock()
	ab := n.directed[a][b]
	ba := n.directed[b][a]
	if ab == nil && ba == nil {
		n.mu.Unlock()
		return
	}
	delete(n.directed[a], b)
	delete(n.directed[b], a)
	delete(n.upDone[a], b)
	delete(n.upDone[b], a)
	if ab != nil {
		ab.closed = true
		ab.queue = nil
	}
	if ba != nil {
		ba.closed = true
		ba.queue = nil
	}
	ea := n.endpoints[a]
	eb := n.endpoints[b]
	n.cond.Broadcast()
	n.mu.Unlock()

	if ea != nil {
		if down := ea.downCallback(); down != nil {
			down(b)
		}
	}
	if eb != nil {
		if down := eb.downCallback(); down != nil {
			down(a)
		}
	}
}

// TestFakeNetHoldsFramesUntilUpReturns checks that a frame is delivered to an
// endpoint only after its own onUp notification has returned.
func TestFakeNetHoldsFramesUntilUpReturns(t *testing.T) {
	net := newFakeNet()
	a := newTestIdentity(1).Fingerprint()
	b := newTestIdentity(2).Fingerprint()
	ea := net.Endpoint(a)
	eb := net.Endpoint(b)

	var upReturned atomic.Bool
	var handled atomic.Int32
	eb.HandleState(300, func(peer Fingerprint, payload []byte) {
		if !upReturned.Load() {
			t.Errorf("B received a frame before its onUp returned")
		}
		handled.Add(1)
	})

	enteredUp := make(chan struct{})
	eb.Subscribe(func(peer Fingerprint, salt []byte) {
		close(enteredUp)
		if !net.deliveryGateHeld(a, b) {
			t.Errorf("B received a frame before its onUp returned")
		}
		upReturned.Store(true)
	}, nil)

	ea.Subscribe(func(peer Fingerprint, salt []byte) {
		if err := ea.Send(b, 300, []byte("first")); err != nil {
			t.Errorf("send on link-up: %v", err)
		}
	}, nil)

	connected := make(chan struct{})
	go func() {
		net.Connect(a, b)
		close(connected)
	}()

	<-enteredUp
	<-connected
	net.Settle(t)
	if got := handled.Load(); got != 1 {
		t.Fatalf("B handled %d frames after its onUp returned, want 1", got)
	}
}

func (n *fakeNet) connected(a, b Fingerprint) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.directed[a] != nil && n.directed[a][b] != nil
}

func (n *fakeNet) busyLocked() bool {
	if n.active > 0 {
		return true
	}
	for _, m := range n.directed {
		for _, l := range m {
			if len(l.queue) > 0 {
				return true
			}
		}
	}
	return false
}

func (n *fakeNet) Settle(t *testing.T, inflight ...*sync.WaitGroup) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)

	n.mu.Lock()
	n.timedOut = false
	n.mu.Unlock()

	watchdog := time.AfterFunc(time.Until(deadline), func() {
		n.mu.Lock()
		n.timedOut = true
		n.cond.Broadcast()
		n.mu.Unlock()
	})
	defer watchdog.Stop()

	for {
		if time.Now().After(deadline) {
			t.Fatal("fakeNet: Settle timed out")
		}

		n.mu.Lock()
		for n.busyLocked() {
			if n.timedOut {
				n.mu.Unlock()
				t.Fatal("fakeNet: Settle timed out waiting for the network to go idle")
			}
			n.cond.Wait()
		}
		before := n.done
		n.mu.Unlock()

		for _, wg := range inflight {
			if !waitGroupWithin(wg, time.Until(deadline)) {
				t.Fatal("fakeNet: Settle timed out waiting for inflight work")
			}
		}

		n.mu.Lock()
		idle := !n.busyLocked()
		after := n.done
		n.mu.Unlock()
		if idle && after == before {
			return
		}
	}
}

func waitGroupWithin(wg *sync.WaitGroup, timeout time.Duration) bool {
	if wg == nil {
		return true
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	tm := time.NewTimer(timeout)
	defer tm.Stop()
	select {
	case <-done:
		return true
	case <-tm.C:
		return false
	}
}

// directedLink is one direction of a fake link: a FIFO queue drained by one
// goroutine.
type directedLink struct {
	net      *fakeNet
	from     Fingerprint
	dst      *fakeLinks
	queue    []fakeFrame
	closed   bool
	gated    bool // a queued frame was parked at the onUp gate
	dequeued int  // frames taken for delivery
}

type fakeFrame struct {
	kind    uint32
	payload []byte
}

// run delivers queued state frames in order until the link is closed, waiting
// while the destination has not returned from its onUp notification.
func (l *directedLink) run() {
	for {
		l.net.mu.Lock()
		for !l.closed && (len(l.queue) == 0 || !l.net.upReturnedLocked(l.dst.fp, l.from)) {
			if !l.closed && len(l.queue) > 0 {
				l.gated = true
				l.net.cond.Broadcast()
			}
			l.net.cond.Wait()
		}
		if len(l.queue) == 0 && l.closed {
			l.net.mu.Unlock()
			return
		}
		f := l.queue[0]
		l.queue = l.queue[1:]
		l.dequeued++
		l.net.active++
		l.net.mu.Unlock()

		l.deliver(f)

		l.net.mu.Lock()
		l.net.active--
		l.net.done++
		l.net.cond.Broadcast()
		l.net.mu.Unlock()
	}
}

func (l *directedLink) deliver(f fakeFrame) {
	l.dst.mu.Lock()
	h := l.dst.stateHandlers[f.kind]
	l.dst.mu.Unlock()
	if h == nil {
		return
	}
	h(l.from, f.payload)
}

type fakeLinks struct {
	net *fakeNet
	fp  Fingerprint

	mu              sync.Mutex
	stateHandlers   map[uint32]func(Fingerprint, []byte)
	requestHandlers map[uint32]func(context.Context, Fingerprint, []byte) (uint32, []byte)
	status          map[Fingerprint]LinkView
	sent            []sentFrame
	sendHook        func(to Fingerprint, kind uint32)
	onUp            func(Fingerprint, []byte)
	onDown          func(Fingerprint)
}

var _ Links = (*fakeLinks)(nil)

func (l *fakeLinks) Send(peer Fingerprint, kind uint32, payload []byte) error {
	l.mu.Lock()
	hook := l.sendHook
	l.mu.Unlock()

	if !l.net.connected(l.fp, peer) {
		return errFakeNotEstablished
	}
	if hook != nil {
		hook(peer, kind)
	}

	l.net.mu.Lock()
	link := l.net.directed[l.fp][peer]
	if link == nil {
		l.net.mu.Unlock()
		return errFakeNotEstablished
	}
	p := append([]byte(nil), payload...)
	link.queue = append(link.queue, fakeFrame{kind: kind, payload: p})
	l.net.cond.Broadcast()
	l.net.mu.Unlock()

	l.mu.Lock()
	l.sent = append(l.sent, sentFrame{to: peer, kind: kind, payload: p})
	l.mu.Unlock()
	return nil
}

func (l *fakeLinks) Request(ctx context.Context, peer Fingerprint, kind uint32, payload []byte) (uint32, []byte, bool, error) {
	if !l.net.connected(l.fp, peer) {
		return 0, nil, false, nil
	}

	l.mu.Lock()
	l.sent = append(l.sent, sentFrame{to: peer, kind: kind, payload: append([]byte(nil), payload...)})
	l.mu.Unlock()

	l.net.mu.Lock()
	dst := l.net.endpointLocked(peer)
	l.net.active++
	l.net.mu.Unlock()

	dst.mu.Lock()
	h := dst.requestHandlers[kind]
	dst.mu.Unlock()

	type result struct {
		kind    uint32
		payload []byte
		err     error
	}
	resCh := make(chan result, 1)
	go func() {
		defer func() {
			l.net.mu.Lock()
			l.net.active--
			l.net.done++
			l.net.cond.Broadcast()
			l.net.mu.Unlock()
		}()
		if h == nil {
			resCh <- result{err: errFakeUnsupported}
			return
		}
		rk, rp := h(ctx, l.fp, payload)
		resCh <- result{kind: rk, payload: rp}
	}()

	select {
	case r := <-resCh:
		return r.kind, r.payload, true, r.err
	case <-ctx.Done():
		return 0, nil, true, ctx.Err()
	}
}

func (l *fakeLinks) HandleState(kind uint32, h func(peer Fingerprint, payload []byte)) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.stateHandlers[kind] = h
}

func (l *fakeLinks) HandleRequest(kind uint32, h func(ctx context.Context, peer Fingerprint, payload []byte) (replyKind uint32, reply []byte)) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.requestHandlers[kind] = h
}

func (l *fakeLinks) Subscribe(onUp func(peer Fingerprint, salt []byte), onDown func(peer Fingerprint)) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.onUp = onUp
	l.onDown = onDown
}

func (l *fakeLinks) Status(peer Fingerprint) LinkView {
	l.mu.Lock()
	v, ok := l.status[peer]
	l.mu.Unlock()
	if ok {
		return v
	}
	if l.net.connected(l.fp, peer) {
		return LinkView{Phase: LinkEstablished}
	}
	return LinkView{}
}

func (l *fakeLinks) SetStatus(peer Fingerprint, view LinkView) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.status[peer] = view
}

func (l *fakeLinks) Sent() []sentFrame {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]sentFrame, len(l.sent))
	for i, f := range l.sent {
		out[i] = sentFrame{to: f.to, kind: f.kind, payload: append([]byte(nil), f.payload...)}
	}
	return out
}

// SetSendHook sets the hook called before Send enqueues a frame; the hook runs
// without any endpoint lock held.
func (l *fakeLinks) SetSendHook(hook func(to Fingerprint, kind uint32)) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.sendHook = hook
}

func (l *fakeLinks) upCallback() func(Fingerprint, []byte) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.onUp
}

func (l *fakeLinks) downCallback() func(Fingerprint) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.onDown
}

// fakePeers is an in-memory PeerTable. The zero value is usable.
type fakePeers struct {
	mu    sync.Mutex
	peers map[Fingerprint]pairing.Peer
}

var _ PeerTable = (*fakePeers)(nil)

func newFakePeers() *fakePeers { return &fakePeers{} }

func (p *fakePeers) Add(peer pairing.Peer) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.peers == nil {
		p.peers = make(map[Fingerprint]pairing.Peer)
	}
	p.peers[peer.Fingerprint] = peer
}

func (p *fakePeers) Remove(fp Fingerprint) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.peers, fp)
}

func (p *fakePeers) IsPeer(fp Fingerprint) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	_, ok := p.peers[fp]
	return ok
}

func (p *fakePeers) Peers() []pairing.Peer {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]pairing.Peer, 0, len(p.peers))
	for _, peer := range p.peers {
		out = append(out, peer)
	}
	return out
}

func (p *fakePeers) Alias(fp Fingerprint) (string, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	peer, ok := p.peers[fp]
	if !ok {
		return "", false
	}
	if peer.Alias != "" {
		return peer.Alias, true
	}
	return fp.String()[:12], true
}

// fakeSettings is a mutable Settings. The zero value uses the config defaults
// for every limit.
type fakeSettings struct {
	mu         sync.Mutex
	public     bool
	alias      string
	advertised []config.AdvertisedAddr
	stateDir   string
	reconcile  time.Duration
	maxRecords int
	maxPerLink int
	maxTopics  int
	relayKeys  map[string]bool
	relayAsked []string
	events     []config.Event
}

var _ Settings = (*fakeSettings)(nil)

func newFakeSettings(stateDir string) *fakeSettings {
	return &fakeSettings{stateDir: stateDir}
}

func (s *fakeSettings) Public() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.public
}

func (s *fakeSettings) Alias() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.alias
}

func (s *fakeSettings) Advertised() []config.AdvertisedAddr {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]config.AdvertisedAddr(nil), s.advertised...)
}

func (s *fakeSettings) StateDir() (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stateDir, nil
}

func (s *fakeSettings) ReconcileInterval() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.reconcile == 0 {
		return 10 * time.Minute
	}
	return s.reconcile
}

func (s *fakeSettings) MaxRecords() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.maxRecords == 0 {
		return 1000
	}
	return s.maxRecords
}

func (s *fakeSettings) MaxRecordsPerLink() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.maxPerLink == 0 {
		return 250
	}
	return s.maxPerLink
}

func (s *fakeSettings) MaxTopicsPerPublisher() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.maxTopics == 0 {
		return 16
	}
	return s.maxTopics
}

func (s *fakeSettings) HasRelayKey(relay string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.relayAsked = append(s.relayAsked, relay)
	return s.relayKeys[relay]
}

// RelayKeyQueries returns the relay arguments HasRelayKey has been called with.
func (s *fakeSettings) RelayKeyQueries() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.relayAsked...)
}

func (s *fakeSettings) Audit(e config.Event) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, e)
}

// Audited returns the events Audit has recorded.
func (s *fakeSettings) Audited() []config.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]config.Event(nil), s.events...)
}

func (s *fakeSettings) SetPublic(v bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.public = v
}

func (s *fakeSettings) SetAlias(v string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.alias = v
}

func (s *fakeSettings) SetAdvertised(v []config.AdvertisedAddr) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.advertised = append([]config.AdvertisedAddr(nil), v...)
}

func (s *fakeSettings) SetStateDir(v string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stateDir = v
}

func (s *fakeSettings) SetReconcileInterval(v time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reconcile = v
}

func (s *fakeSettings) SetMaxRecords(v int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.maxRecords = v
}

func (s *fakeSettings) SetMaxRecordsPerLink(v int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.maxPerLink = v
}

func (s *fakeSettings) SetMaxTopicsPerPublisher(v int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.maxTopics = v
}

// SetRelayKey makes HasRelayKey report a key for the given canonical relay
// host:port.
func (s *fakeSettings) SetRelayKey(relay string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.relayKeys == nil {
		s.relayKeys = make(map[string]bool)
	}
	s.relayKeys[relay] = true
}

// testIdentity is an Identity backed by an Ed25519 key generated from a seed.
type testIdentity struct {
	priv ed25519.PrivateKey
	pub  ed25519.PublicKey
	fp   Fingerprint
}

var _ Identity = (*testIdentity)(nil)

func newTestIdentity(seed byte) Identity {
	var s [ed25519.SeedSize]byte
	for i := range s {
		s[i] = seed
	}
	priv := ed25519.NewKeyFromSeed(s[:])
	pub := priv.Public().(ed25519.PublicKey)
	return &testIdentity{
		priv: priv,
		pub:  pub,
		fp:   pairing.FingerprintOf(pub),
	}
}

func (id *testIdentity) Fingerprint() Fingerprint { return id.fp }

func (id *testIdentity) PublicKey() []byte { return append([]byte(nil), id.pub...) }

func (id *testIdentity) Sign(data []byte) []byte { return ed25519.Sign(id.priv, data) }

// lockedBuffer is an io.Writer safe for concurrent use.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func newLogBuffer() (*slog.Logger, *lockedBuffer) {
	b := &lockedBuffer{}
	logger := slog.New(slog.NewTextHandler(b, &slog.HandlerOptions{Level: slog.LevelDebug}))
	return logger, b
}

// TestFakeNetOrderedDelivery checks that frames arrive in the order they were sent.
func TestFakeNetOrderedDelivery(t *testing.T) {
	n := newFakeNet()
	a, b := Fingerprint{1}, Fingerprint{2}
	ea := n.Endpoint(a)
	eb := n.Endpoint(b)
	n.Connect(a, b)

	var (
		mu  sync.Mutex
		got [][]byte
	)
	eb.HandleState(7, func(peer Fingerprint, payload []byte) {
		if peer != a {
			t.Errorf("state handler got peer %v, want %v", peer, a)
		}
		mu.Lock()
		got = append(got, append([]byte(nil), payload...))
		mu.Unlock()
	})

	for i := 0; i < 100; i++ {
		if err := ea.Send(b, 7, []byte{byte(i)}); err != nil {
			t.Fatalf("Send frame %d: %v", i, err)
		}
	}
	n.Settle(t)

	mu.Lock()
	defer mu.Unlock()
	if len(got) != 100 {
		t.Fatalf("received %d frames, want 100", len(got))
	}
	for i, payload := range got {
		if !bytes.Equal(payload, []byte{byte(i)}) {
			t.Fatalf("frame %d = %v, want %v", i, payload, []byte{byte(i)})
		}
	}
}

// TestFakeNetSendWhenDown checks that Send and Request on a down link report the failure.
func TestFakeNetSendWhenDown(t *testing.T) {
	n := newFakeNet()
	a, b := Fingerprint{1}, Fingerprint{2}
	ea := n.Endpoint(a)
	n.Endpoint(b)

	if err := ea.Send(b, 1, []byte("x")); !errors.Is(err, errFakeNotEstablished) {
		t.Fatalf("Send on a down link = %v, want errFakeNotEstablished", err)
	}

	_, _, sent, err := ea.Request(context.Background(), b, 1, []byte("x"))
	if sent {
		t.Fatal("Request on a down link reported sent = true")
	}
	if err != nil {
		t.Fatalf("Request on a down link = %v, want nil error", err)
	}
}

// TestFakeClockFiresTimers checks that a timer fires only after the fake clock passes it.
func TestFakeClockFiresTimers(t *testing.T) {
	c := newFakeClock(time.Date(2026, 11, 18, 0, 0, 0, 0, time.UTC))
	tm := c.NewTimer(10 * time.Minute)

	c.Advance(9 * time.Minute)
	select {
	case <-tm.C():
		t.Fatal("timer fired after 9m, want it pending")
	default:
	}

	c.Advance(time.Minute)
	select {
	case <-tm.C():
	case <-time.After(eventTimeout):
		t.Fatal("timer did not fire after 10m")
	}
}

// TestSettleWaitsForChainedFrames checks that Settle waits for a frame sent by a handler.
func TestSettleWaitsForChainedFrames(t *testing.T) {
	n := newFakeNet()
	s, a, b := Fingerprint{1}, Fingerprint{2}, Fingerprint{3}
	es := n.Endpoint(s)
	ea := n.Endpoint(a)
	eb := n.Endpoint(b)
	n.Connect(s, a)
	n.Connect(a, b)

	var (
		mu  sync.Mutex
		got []byte
	)
	ea.HandleState(1, func(peer Fingerprint, payload []byte) {
		if err := ea.Send(b, 2, payload); err != nil {
			t.Errorf("forward to %v: %v", b, err)
		}
	})
	eb.HandleState(2, func(peer Fingerprint, payload []byte) {
		mu.Lock()
		got = append([]byte(nil), payload...)
		mu.Unlock()
	})

	if err := es.Send(a, 1, []byte("hello")); err != nil {
		t.Fatalf("Send: %v", err)
	}
	n.Settle(t)

	mu.Lock()
	defer mu.Unlock()
	if !bytes.Equal(got, []byte("hello")) {
		t.Fatalf("chained delivery = %q, want %q", got, "hello")
	}
}

type scenarioNode struct {
	d     *Directory
	ep    *fakeLinks
	fp    Fingerprint
	peers *fakePeers
	set   *fakeSettings
	logs  *lockedBuffer
}

func newScenarioNode(t *testing.T, net *fakeNet, clock *fakeClock, seed byte) *scenarioNode {
	t.Helper()
	id := newTestIdentity(seed)
	peers := newFakePeers()
	settings := newFakeSettings(t.TempDir())
	logger, logs := newLogBuffer()
	ep := net.Endpoint(id.Fingerprint())
	d, err := openWith(Deps{
		Identity: id,
		Peers:    peers,
		Links:    ep,
		Settings: settings,
		Logger:   logger,
	}, clock, realFileOps{})
	if err != nil {
		t.Fatalf("open directory for seed %d: %v", seed, err)
	}
	t.Cleanup(d.Close)
	return &scenarioNode{
		d:     d,
		ep:    ep,
		fp:    id.Fingerprint(),
		peers: peers,
		set:   settings,
		logs:  logs,
	}
}

// bringUp deliberately does not start the maintenance loop.
func bringUp(d *Directory) {
	d.registerReconcile()
	d.trackLinks()
	d.startupCheck(d.now())
}

func tick(d *Directory) {
	now := d.now()
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return
	}
	if d.st.purgeExpired(now) > 0 {
		d.dirty = true
	}
	d.mu.Unlock()
	d.renewDue(now)
	d.persistIfDirty()
}

func scenarioConnect(net *fakeNet, nodes ...*scenarioNode) {
	for i := 0; i+1 < len(nodes); i++ {
		net.Connect(nodes[i].fp, nodes[i+1].fp)
	}
}

func scenarioWait(t *testing.T, net *fakeNet, _ []*scenarioNode, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		net.Settle(t)
		if cond() {
			return
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("timed out waiting for %s", desc)
		}
		runtime.Gosched()
	}
}

func scenarioRelaxReplaceInterval(t *testing.T, net *fakeNet, clock *fakeClock, nodes []*scenarioNode, desc string, cond func() bool) {
	t.Helper()
	clock.Advance(directoryReplaceInterval())
	for _, n := range nodes {
		n.d.reconcileAll()
	}
	scenarioWait(t, net, nodes, desc, cond)
}

// scenarioInject seeds n with an already signed record whose source is empty, so
// the per-link limit does not count it.
func scenarioInject(t *testing.T, n *scenarioNode, r *storedRecord) {
	t.Helper()
	cp := *r
	cp.source = Fingerprint{}
	n.d.mu.Lock()
	out := n.d.st.accept(&cp, n.d.now(), n.d.limits())
	n.d.mu.Unlock()
	if out != outcomeAccepted && out != outcomeReplaced {
		t.Fatalf("inject record %v: accept returned %v", r.id, out)
	}
}

func scenarioHeld(d *Directory, id recordID) (*storedRecord, bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.st.get(id)
}

func scenarioHeldCard(t *testing.T, n *scenarioNode, fp Fingerprint) *storedRecord {
	t.Helper()
	r, ok := scenarioHeld(n.d, scenarioCardID(fp))
	if !ok {
		t.Fatalf("node %s holds no card for %s", n.fp, fp)
	}
	return r
}

func scenarioCardID(fp Fingerprint) recordID {
	return recordID{publisher: fp, kind: recKindCard}
}

func scenarioTopicID(fp Fingerprint, name string) recordID {
	return recordID{publisher: fp, kind: recKindTopic, object: name}
}

func scenarioFind(brokers []KnownBroker, fp Fingerprint) (KnownBroker, bool) {
	for _, b := range brokers {
		if b.Fingerprint == fp {
			return b, true
		}
	}
	return KnownBroker{}, false
}

func scenarioHas(brokers []KnownBroker, fp Fingerprint) bool {
	_, ok := scenarioFind(brokers, fp)
	return ok
}

func scenarioNonPeerCount(d *Directory) int {
	n := 0
	for _, b := range d.Brokers() {
		if !b.IsPeer {
			n++
		}
	}
	return n
}

func scenarioTopicFound(d *Directory, name string) bool {
	_, ok := scenarioTopicDescription(d, name)
	return ok
}

func scenarioTopicDescription(d *Directory, name string) (string, bool) {
	for _, t := range d.PublicTopics() {
		if t.Name == name {
			return t.Description, true
		}
	}
	return "", false
}

func scenarioSentRequestIDs(ep *fakeLinks, to Fingerprint) []*directorypb.RecordId {
	var ids []*directorypb.RecordId
	for _, f := range ep.Sent() {
		if f.to != to || f.kind != directorypb.KindRecordRequest {
			continue
		}
		var req directorypb.RecordRequest
		if err := proto.Unmarshal(f.payload, &req); err != nil {
			continue
		}
		ids = append(ids, req.GetRecords()...)
	}
	return ids
}

func scenarioPushedList(t *testing.T, ep *fakeLinks, recipient Fingerprint, id recordID, afterVersion uint64) bool {
	t.Helper()
	for _, f := range ep.Sent() {
		if f.to != recipient || f.kind != directorypb.KindRecordList {
			continue
		}
		var list directorypb.RecordList
		if err := proto.Unmarshal(f.payload, &list); err != nil {
			t.Fatalf("unmarshal RecordList: %v", err)
		}
		if len(list.Records) != 1 {
			continue
		}
		got, ok := idFromProto(list.Records[0].GetId())
		if ok && got == id && list.Records[0].GetVersion() > afterVersion {
			return true
		}
	}
	return false
}

func scenarioRequested(ids []*directorypb.RecordId, want recordID) bool {
	for _, pid := range ids {
		if id, ok := idFromProto(pid); ok && id == want {
			return true
		}
	}
	return false
}

type scenarioCapture struct {
	mu       sync.Mutex
	payloads [][]byte
}

func (c *scenarioCapture) add(p []byte) {
	c.mu.Lock()
	c.payloads = append(c.payloads, append([]byte(nil), p...))
	c.mu.Unlock()
}

func (c *scenarioCapture) all() [][]byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([][]byte, len(c.payloads))
	for i, p := range c.payloads {
		out[i] = append([]byte(nil), p...)
	}
	return out
}

// scenarioCaptureFrames wraps the node's state and request handlers so every
// payload it receives is recorded before being handled.
func scenarioCaptureFrames(n *scenarioNode) *scenarioCapture {
	c := &scenarioCapture{}
	n.ep.mu.Lock()
	state := n.ep.stateHandlers[directorypb.KindRecordList]
	n.ep.stateHandlers[directorypb.KindRecordList] = func(peer Fingerprint, p []byte) {
		c.add(p)
		state(peer, p)
	}
	request := n.ep.requestHandlers[directorypb.KindRecordRequest]
	n.ep.requestHandlers[directorypb.KindRecordRequest] = func(ctx context.Context, peer Fingerprint, p []byte) (uint32, []byte) {
		c.add(p)
		return request(ctx, peer, p)
	}
	n.ep.mu.Unlock()
	return c
}

// TestWalkthrough checks the public-card lifecycle of issue, renewal, revocation
// and expiry across a connected network.
func TestWalkthrough(t *testing.T) {
	net := newFakeNet()
	clock := newFakeClock(dirTestNow())
	a := newScenarioNode(t, net, clock, 1)
	b := newScenarioNode(t, net, clock, 2)
	c := newScenarioNode(t, net, clock, 3)
	a.set.SetAlias("hostA")
	a.set.SetAdvertised([]config.AdvertisedAddr{{Kind: "direct", Addr: "198.51.100.4:17443"}})
	for _, n := range []*scenarioNode{a, b, c} {
		bringUp(n.d)
	}
	scenarioConnect(net, a, b, c)
	all := []*scenarioNode{a, b, c}
	scenarioWait(t, net, all, "the links to settle", func() bool { return true })

	if err := a.d.SetPublic(true); err != nil {
		t.Fatalf("SetPublic(true): %v", err)
	}
	cardID := scenarioCardID(a.fp)
	scenarioWait(t, net, all, "C to hold A's card", func() bool {
		r, ok := scenarioHeld(c.d, cardID)
		return ok && !r.isRevocation()
	})

	entry, ok := scenarioFind(c.d.Brokers(), a.fp)
	if !ok {
		t.Fatalf("C does not list A")
	}
	if entry.Alias != "hostA" {
		t.Fatalf("C lists A with alias %q, want hostA", entry.Alias)
	}
	wantAddrs := []config.AdvertisedAddr{{Kind: "direct", Addr: "198.51.100.4:17443"}}
	if !reflect.DeepEqual(entry.Addresses, wantAddrs) {
		t.Fatalf("C lists A with addresses %v, want %v", entry.Addresses, wantAddrs)
	}
	if entry.Status != StatusConnectable {
		t.Fatalf("C lists A as %v, want connectable", entry.Status)
	}

	v1 := scenarioHeldCard(t, c, a.fp).version
	clock.Advance(24 * time.Hour)
	tick(a.d)
	tick(b.d)
	tick(c.d)
	scenarioWait(t, net, all, "A's renewed card to reach C", func() bool {
		r, ok := scenarioHeld(c.d, cardID)
		return ok && !r.isRevocation() && r.version > v1
	})
	v2 := scenarioHeldCard(t, c, a.fp).version
	if got := scenarioHeldCard(t, a, a.fp).version; got != v2 {
		t.Fatalf("A holds version %d, C holds %d", got, v2)
	}
	if got := scenarioHeldCard(t, b, a.fp).version; got != v2 {
		t.Fatalf("B holds version %d, C holds %d", got, v2)
	}
	oldCard := *scenarioHeldCard(t, c, a.fp)

	if err := a.d.SetPublic(false); err != nil {
		t.Fatalf("SetPublic(false): %v", err)
	}
	if !scenarioPushedList(t, a.ep, b.fp, cardID, v2) {
		t.Fatal("A did not push the revocation to B immediately after going private")
	}
	scenarioRelaxReplaceInterval(t, net, clock, all, "A's revocation to reach C", func() bool {
		r, ok := scenarioHeld(c.d, cardID)
		return ok && r.isRevocation() && r.version > v2
	})
	rev := *scenarioHeldCard(t, c, a.fp)
	v3 := rev.version
	for _, n := range all {
		r := scenarioHeldCard(t, n, a.fp)
		if !r.isRevocation() || r.version != v3 {
			t.Fatalf("node %s holds version %d revocation=%v, want version %d revocation", n.fp, r.version, r.isRevocation(), v3)
		}
	}
	if scenarioHas(c.d.Brokers(), a.fp) {
		t.Fatalf("C still lists A after the revocation")
	}

	d := newScenarioNode(t, net, clock, 4)
	bringUp(d.d)
	scenarioInject(t, d, &oldCard)
	net.Connect(c.fp, d.fp)
	scenarioWait(t, net, []*scenarioNode{a, b, c, d}, "D to learn A's revocation", func() bool {
		r, ok := scenarioHeld(d.d, cardID)
		return ok && r.isRevocation() && r.version == v3
	})
	got, _ := scenarioHeld(d.d, cardID)
	if !bytes.Equal(got.raw, rev.raw) || !bytes.Equal(got.sig, rev.sig) {
		t.Fatalf("D's revocation is not the bytes C forwarded")
	}
	if scenarioRequested(scenarioSentRequestIDs(c.ep, d.fp), cardID) {
		t.Fatalf("C asked D for A's card")
	}

	clock.Advance(7 * 24 * time.Hour)
	online := []*scenarioNode{a, b, c, d}
	for _, n := range online {
		tick(n.d)
	}
	net.Settle(t)
	for _, n := range online {
		if _, held := scenarioHeld(n.d, cardID); held {
			t.Fatalf("node %s still holds A's card record after expiry", n.fp)
		}
		if scenarioHas(n.d.Brokers(), a.fp) {
			t.Fatalf("node %s still lists A after expiry", n.fp)
		}
	}
}

// TestCardReachesWholeNetwork checks that a card crosses three hops unchanged.
func TestCardReachesWholeNetwork(t *testing.T) {
	net := newFakeNet()
	clock := newFakeClock(dirTestNow())
	a := newScenarioNode(t, net, clock, 1)
	b := newScenarioNode(t, net, clock, 2)
	c := newScenarioNode(t, net, clock, 3)
	d := newScenarioNode(t, net, clock, 4)
	a.set.SetAlias("hostA")
	a.set.SetPublic(true)
	a.set.SetAdvertised([]config.AdvertisedAddr{{Kind: "direct", Addr: "198.51.100.4:17443"}})
	nodes := []*scenarioNode{a, b, c, d}
	for _, n := range nodes {
		bringUp(n.d)
	}
	scenarioConnect(net, a, b, c, d)
	scenarioWait(t, net, nodes, "D to hold A's card", func() bool {
		r, ok := scenarioHeld(d.d, scenarioCardID(a.fp))
		return ok && !r.isRevocation()
	})

	entry, ok := scenarioFind(d.d.Brokers(), a.fp)
	if !ok {
		t.Fatalf("D does not list A")
	}
	if entry.Alias != "hostA" {
		t.Fatalf("D lists A with alias %q, want hostA", entry.Alias)
	}
	if entry.IsPeer {
		t.Fatalf("D lists A as a peer, want a card holder")
	}
	want := []config.AdvertisedAddr{{Kind: "direct", Addr: "198.51.100.4:17443"}}
	if !reflect.DeepEqual(entry.Addresses, want) {
		t.Fatalf("D lists A with addresses %v, want %v", entry.Addresses, want)
	}
}

// TestPrivateBrokerNotLeaked checks that nothing about a private Broker crosses
// its links.
func TestPrivateBrokerNotLeaked(t *testing.T) {
	net := newFakeNet()
	clock := newFakeClock(dirTestNow())
	a := newScenarioNode(t, net, clock, 1)
	b := newScenarioNode(t, net, clock, 2)
	c := newScenarioNode(t, net, clock, 3)
	a.set.SetAlias("hostA")
	b.set.SetAlias("hostB")
	b.set.SetPublic(true)
	c.set.SetAlias("hostC")
	c.set.SetPublic(true)
	for _, n := range []*scenarioNode{a, b, c} {
		bringUp(n.d)
	}
	b.peers.Add(pairing.Peer{Fingerprint: a.fp, Alias: "peer-a"})
	capture := scenarioCaptureFrames(c)

	net.Connect(a.fp, b.fp)
	net.Connect(b.fp, c.fp)
	scenarioWait(t, net, []*scenarioNode{a, b, c}, "C to hold B's card", func() bool {
		r, ok := scenarioHeld(c.d, scenarioCardID(b.fp))
		return ok && !r.isRevocation()
	})

	received := capture.all()
	if len(received) == 0 {
		t.Fatalf("C received no reconciliation frames; the leak check would be vacuous")
	}
	for _, payload := range received {
		if bytes.Contains(payload, a.fp[:]) {
			t.Fatalf("a frame C received carries A's fingerprint")
		}
	}
	if scenarioHas(c.d.Brokers(), a.fp) {
		t.Fatalf("C lists A")
	}
	for _, topic := range c.d.PublicTopics() {
		if strings.Contains(topic.Name, a.fp.String()) || strings.Contains(topic.Description, a.fp.String()) {
			t.Fatalf("C lists a public topic tied to A")
		}
	}
	logs := c.logs.String()
	if strings.Contains(logs, a.fp.String()) {
		t.Fatalf("C's log names A's fingerprint")
	}
	if strings.Contains(logs, "hostA") {
		t.Fatalf("C's log names A's alias")
	}
	if !b.peers.IsPeer(a.fp) {
		t.Fatalf("B's peer table does not contain A")
	}
	if c.peers.IsPeer(a.fp) {
		t.Fatalf("C's peer table contains A")
	}
}

// TestPrivateBrokerLearnsOthers checks that a private Broker still learns cards
// from the rest of the network.
func TestPrivateBrokerLearnsOthers(t *testing.T) {
	net := newFakeNet()
	clock := newFakeClock(dirTestNow())
	a := newScenarioNode(t, net, clock, 1)
	b := newScenarioNode(t, net, clock, 2)
	c := newScenarioNode(t, net, clock, 3)
	b.set.SetAlias("hostB")
	b.set.SetPublic(true)
	c.set.SetAlias("hostC")
	c.set.SetPublic(true)
	c.set.SetAdvertised([]config.AdvertisedAddr{{Kind: "direct", Addr: "198.51.100.7:17443"}})
	for _, n := range []*scenarioNode{a, b, c} {
		bringUp(n.d)
	}

	net.Connect(b.fp, c.fp)
	scenarioWait(t, net, []*scenarioNode{b, c}, "B to hold C's card", func() bool {
		r, ok := scenarioHeld(b.d, scenarioCardID(c.fp))
		return ok && !r.isRevocation()
	})
	net.Connect(a.fp, b.fp)
	scenarioWait(t, net, []*scenarioNode{a, b, c}, "A to hold C's card", func() bool {
		_, ok := scenarioHeld(a.d, scenarioCardID(c.fp))
		return ok
	})

	entry, ok := scenarioFind(a.d.Brokers(), c.fp)
	if !ok {
		t.Fatalf("private A does not list C")
	}
	if entry.Alias != "hostC" {
		t.Fatalf("A lists C with alias %q, want hostC", entry.Alias)
	}
	if len(a.d.PublicTopics()) != 0 {
		t.Fatalf("private A published public topics")
	}
}

// TestCardLifetime checks that a card survives six days offline and is gone on
// the eighth.
func TestCardLifetime(t *testing.T) {
	net := newFakeNet()
	clock := newFakeClock(dirTestNow())
	a := newScenarioNode(t, net, clock, 1)
	b := newScenarioNode(t, net, clock, 2)
	a.set.SetAlias("hostA")
	a.set.SetPublic(true)
	for _, n := range []*scenarioNode{a, b} {
		bringUp(n.d)
	}
	net.Connect(a.fp, b.fp)
	scenarioWait(t, net, []*scenarioNode{a, b}, "B to hold A's card", func() bool {
		r, ok := scenarioHeld(b.d, scenarioCardID(a.fp))
		return ok && !r.isRevocation()
	})

	a.d.Close() // offline: no renewal any more

	clock.Advance(6 * 24 * time.Hour)
	tick(b.d)
	net.Settle(t)
	if !scenarioHas(b.d.Brokers(), a.fp) {
		t.Fatalf("B stopped listing A on day 6")
	}

	clock.Advance(2 * 24 * time.Hour)
	tick(b.d)
	net.Settle(t)
	if scenarioHas(b.d.Brokers(), a.fp) {
		t.Fatalf("B still lists A on day 8")
	}
}

// TestTenDaysOnline checks that a public Broker renews daily and stays visible
// for ten days.
func TestTenDaysOnline(t *testing.T) {
	net := newFakeNet()
	clock := newFakeClock(dirTestNow())
	a := newScenarioNode(t, net, clock, 1)
	b := newScenarioNode(t, net, clock, 2)
	a.set.SetAlias("hostA")
	a.set.SetPublic(true)
	for _, n := range []*scenarioNode{a, b} {
		bringUp(n.d)
	}
	net.Connect(a.fp, b.fp)
	nodes := []*scenarioNode{a, b}
	scenarioWait(t, net, nodes, "B to hold A's card", func() bool {
		r, ok := scenarioHeld(b.d, scenarioCardID(a.fp))
		return ok && !r.isRevocation()
	})

	for hour := 1; hour <= 240; hour++ {
		clock.Advance(time.Hour)
		tick(a.d)
		tick(b.d)
		scenarioWait(t, net, nodes, fmt.Sprintf("B to list A after hour %d", hour), func() bool {
			return scenarioHas(b.d.Brokers(), a.fp)
		})
	}
}

// TestRevocationWithin checks that a revocation reaches the network and a stale
// card cannot bring the entry back.
func TestRevocationWithin(t *testing.T) {
	net := newFakeNet()
	clock := newFakeClock(dirTestNow())
	a := newScenarioNode(t, net, clock, 1)
	b := newScenarioNode(t, net, clock, 2)
	c := newScenarioNode(t, net, clock, 3)
	a.set.SetAlias("hostA")
	a.set.SetPublic(true)
	for _, n := range []*scenarioNode{a, b, c} {
		bringUp(n.d)
	}
	scenarioConnect(net, a, b, c)
	scenarioWait(t, net, []*scenarioNode{a, b, c}, "C to hold A's card", func() bool {
		r, ok := scenarioHeld(c.d, scenarioCardID(a.fp))
		return ok && !r.isRevocation()
	})
	oldCard := *scenarioHeldCard(t, c, a.fp)

	if err := a.d.SetPublic(false); err != nil {
		t.Fatalf("SetPublic(false): %v", err)
	}
	scenarioRelaxReplaceInterval(t, net, clock, []*scenarioNode{a, b, c}, "C to drop A", func() bool {
		return !scenarioHas(c.d.Brokers(), a.fp)
	})

	e := newScenarioNode(t, net, clock, 5)
	bringUp(e.d)
	scenarioInject(t, e, &oldCard)
	net.Connect(e.fp, c.fp)
	scenarioWait(t, net, []*scenarioNode{a, b, c, e}, "E to fetch the revocation", func() bool {
		r, ok := scenarioHeld(e.d, scenarioCardID(a.fp))
		return ok && r.isRevocation()
	})
	if scenarioHas(c.d.Brokers(), a.fp) {
		t.Fatalf("C lists A again after a stale card arrives")
	}
}

// TestTotalLimitScenario checks that a full directory rejects new identifiers
// but keeps accepting renewals.
func TestTotalLimitScenario(t *testing.T) {
	net := newFakeNet()
	clock := newFakeClock(dirTestNow())
	p := newScenarioNode(t, net, clock, 1)
	b := newScenarioNode(t, net, clock, 2)
	b.set.SetMaxRecords(3)
	bringUp(p.d)
	bringUp(b.d)

	injectCards := func(n int, base byte, now time.Time) []Fingerprint {
		out := make([]Fingerprint, 0, n)
		for i := 0; i < n; i++ {
			seed := base + byte(i)
			alias := fmt.Sprintf("pub%d", i)
			r := mustSignRecord(t, seed, recKindCard, "", uint64(now.UnixMilli())+uint64(i+1),
				now.Add(recordTTL),
				recTestCard(alias, advAddr("direct", fmt.Sprintf("198.51.100.%d:17443", 20+i))))
			scenarioInject(t, p, r)
			out = append(out, newTestIdentity(seed).Fingerprint())
		}
		return out
	}
	injectCards(5, 100, clock.Now())

	net.Connect(p.fp, b.fp)
	nodes := []*scenarioNode{p, b}
	scenarioWait(t, net, nodes, "B to fill its three slots", func() bool {
		return scenarioNonPeerCount(b.d) == 3
	})
	net.Settle(t)
	if got := scenarioNonPeerCount(b.d); got != 3 {
		t.Fatalf("B lists %d card holders, want 3", got)
	}

	heldVersions := make(map[Fingerprint]uint64)
	for _, entry := range b.d.Brokers() {
		if entry.IsPeer {
			continue
		}
		r, ok := scenarioHeld(b.d, scenarioCardID(entry.Fingerprint))
		if !ok {
			t.Fatalf("B lists %s without holding its card", entry.Fingerprint)
		}
		heldVersions[entry.Fingerprint] = r.version
	}

	clock.Advance(24 * time.Hour)
	injectCards(5, 100, clock.Now())
	p.d.reconcileAll()
	scenarioWait(t, net, nodes, "B to accept the renewals", func() bool {
		for fp, old := range heldVersions {
			r, ok := scenarioHeld(b.d, scenarioCardID(fp))
			if !ok || r.version <= old {
				return false
			}
		}
		return true
	})
	net.Settle(t)
	if got := scenarioNonPeerCount(b.d); got != 3 {
		t.Fatalf("B lists %d card holders after renewal, want 3", got)
	}

	clock.Advance(6*24*time.Hour + 23*time.Hour)
	tick(b.d)
	net.Settle(t)
	if got := scenarioNonPeerCount(b.d); got != 3 {
		t.Fatalf("B lists %d card holders past the original expiry, want 3", got)
	}
	for fp := range heldVersions {
		if !scenarioHas(b.d.Brokers(), fp) {
			t.Fatalf("B dropped renewed publisher %s", fp)
		}
	}
}

// TestPerLinkLimitScenario checks that one peer fills only its per-link share
// while another peer can still introduce a card.
func TestPerLinkLimitScenario(t *testing.T) {
	net := newFakeNet()
	clock := newFakeClock(dirTestNow())
	p := newScenarioNode(t, net, clock, 1)
	b := newScenarioNode(t, net, clock, 2)
	b.set.SetMaxRecords(10)
	b.set.SetMaxRecordsPerLink(4)
	bringUp(p.d)
	bringUp(b.d)

	now := clock.Now()
	for i := 0; i < 10; i++ {
		seed := byte(100 + i)
		r := mustSignRecord(t, seed, recKindCard, "", uint64(now.UnixMilli())+uint64(i+1),
			now.Add(recordTTL),
			recTestCard(fmt.Sprintf("p%d", i), advAddr("direct", fmt.Sprintf("203.0.113.%d:17443", 10+i))))
		scenarioInject(t, p, r)
	}
	net.Connect(p.fp, b.fp)
	scenarioWait(t, net, []*scenarioNode{p, b}, "B to take four records from P", func() bool {
		return scenarioNonPeerCount(b.d) == 4
	})
	net.Settle(t)
	if got := scenarioNonPeerCount(b.d); got != 4 {
		t.Fatalf("B lists %d card holders from P, want 4", got)
	}
	b.d.mu.RLock()
	fromP := b.d.st.perLink[p.fp]
	b.d.mu.RUnlock()
	if fromP != 4 {
		t.Fatalf("B accepted %d records from P, want 4", fromP)
	}

	q := newScenarioNode(t, net, clock, 3)
	bringUp(q.d)
	seed := byte(120)
	qr := mustSignRecord(t, seed, recKindCard, "", uint64(now.UnixMilli())+1, now.Add(recordTTL),
		recTestCard("q0", advAddr("direct", "198.51.100.30:17443")))
	scenarioInject(t, q, qr)
	qfp := newTestIdentity(seed).Fingerprint()

	net.Connect(q.fp, b.fp)
	scenarioWait(t, net, []*scenarioNode{p, b, q}, "B to take Q's card", func() bool {
		return scenarioHas(b.d.Brokers(), qfp)
	})
	if got := scenarioNonPeerCount(b.d); got != 5 {
		t.Fatalf("B lists %d card holders after Q, want 5", got)
	}
	b.d.mu.RLock()
	fromQ := b.d.st.perLink[q.fp]
	b.d.mu.RUnlock()
	if fromQ != 1 {
		t.Fatalf("B accepted %d records from Q, want 1", fromQ)
	}
}

// TestUnknownAddressKindPropagates checks that a card with an address kind this
// version does not know still reaches other Brokers and is listed with only its
// recognized addresses.
func TestUnknownAddressKindPropagates(t *testing.T) {
	net := newFakeNet()
	clock := newFakeClock(dirTestNow())
	a := newScenarioNode(t, net, clock, 1)
	b := newScenarioNode(t, net, clock, 2)
	c := newScenarioNode(t, net, clock, 3)
	a.set.SetAlias("hostA")
	a.set.SetPublic(true)
	a.set.SetAdvertised([]config.AdvertisedAddr{
		{Kind: "future", Addr: "r1"},
		{Kind: "direct", Addr: "198.51.100.4:17443"},
	})
	for _, n := range []*scenarioNode{a, b, c} {
		bringUp(n.d)
	}
	scenarioConnect(net, a, b, c)
	scenarioWait(t, net, []*scenarioNode{a, b, c}, "C to hold A's card", func() bool {
		r, ok := scenarioHeld(c.d, scenarioCardID(a.fp))
		return ok && !r.isRevocation()
	})

	want := []config.AdvertisedAddr{{Kind: "direct", Addr: "198.51.100.4:17443"}}
	for _, n := range []*scenarioNode{b, c} {
		entry, ok := scenarioFind(n.d.Brokers(), a.fp)
		if !ok {
			t.Fatalf("node %s does not list A", n.fp)
		}
		if !reflect.DeepEqual(entry.Addresses, want) {
			t.Fatalf("node %s lists A with addresses %v, want %v", n.fp, entry.Addresses, want)
		}
		if entry.Status != StatusConnectable {
			t.Fatalf("node %s lists A as %v, want connectable", n.fp, entry.Status)
		}
	}
}

// TestAddressChangeReissue checks that Reissue publishes the new address list
// across the network.
func TestAddressChangeReissue(t *testing.T) {
	net := newFakeNet()
	clock := newFakeClock(dirTestNow())
	a := newScenarioNode(t, net, clock, 1)
	b := newScenarioNode(t, net, clock, 2)
	c := newScenarioNode(t, net, clock, 3)
	a.set.SetAlias("hostA")
	a.set.SetPublic(true)
	a.set.SetAdvertised([]config.AdvertisedAddr{{Kind: "direct", Addr: "198.51.100.4:17443"}})
	for _, n := range []*scenarioNode{a, b, c} {
		bringUp(n.d)
	}
	scenarioConnect(net, a, b, c)
	nodes := []*scenarioNode{a, b, c}
	scenarioWait(t, net, nodes, "C to hold A's card", func() bool {
		r, ok := scenarioHeld(c.d, scenarioCardID(a.fp))
		return ok && !r.isRevocation()
	})
	old := scenarioHeldCard(t, c, a.fp).version

	a.set.SetAdvertised([]config.AdvertisedAddr{{Kind: "direct", Addr: "198.51.100.9:17443"}})
	a.d.Reissue()
	want := []config.AdvertisedAddr{{Kind: "direct", Addr: "198.51.100.9:17443"}}
	scenarioRelaxReplaceInterval(t, net, clock, nodes, "C to see A's new address", func() bool {
		r, ok := scenarioHeld(c.d, scenarioCardID(a.fp))
		if !ok || r.version <= old {
			return false
		}
		entry, ok := scenarioFind(c.d.Brokers(), a.fp)
		return ok && reflect.DeepEqual(entry.Addresses, want)
	})
}

// TestPublicTopicAcrossNetwork checks that a declaration with and without a
// description reaches a Broker two links away.
func TestPublicTopicAcrossNetwork(t *testing.T) {
	net := newFakeNet()
	clock := newFakeClock(dirTestNow())
	a := newScenarioNode(t, net, clock, 1)
	b := newScenarioNode(t, net, clock, 2)
	c := newScenarioNode(t, net, clock, 3)
	a.set.SetAlias("hostA")
	a.set.SetPublic(true)
	for _, n := range []*scenarioNode{a, b, c} {
		bringUp(n.d)
	}
	scenarioConnect(net, a, b, c)
	scenarioWait(t, net, []*scenarioNode{a, b, c}, "the links to settle", func() bool { return true })

	if err := a.d.DeclarePublicTopic("infra-help", "ask here"); err != nil {
		t.Fatalf("DeclarePublicTopic(infra-help): %v", err)
	}
	if err := a.d.DeclarePublicTopic("ops", ""); err != nil {
		t.Fatalf("DeclarePublicTopic(ops): %v", err)
	}
	scenarioWait(t, net, []*scenarioNode{a, b, c}, "C to list both public topics", func() bool {
		return scenarioTopicFound(c.d, "infra-help") && scenarioTopicFound(c.d, "ops")
	})
	if got, _ := scenarioTopicDescription(c.d, "infra-help"); got != "ask here" {
		t.Fatalf("C lists infra-help with description %q, want %q", got, "ask here")
	}
	if got, _ := scenarioTopicDescription(c.d, "ops"); got != "" {
		t.Fatalf("C lists ops with description %q, want the empty string", got)
	}
}

// TestPublicTopicExpiresOffline checks that an offline declarer's declaration
// disappears after seven days.
func TestPublicTopicExpiresOffline(t *testing.T) {
	net := newFakeNet()
	clock := newFakeClock(dirTestNow())
	a := newScenarioNode(t, net, clock, 1)
	b := newScenarioNode(t, net, clock, 2)
	a.set.SetAlias("hostA")
	a.set.SetPublic(true)
	for _, n := range []*scenarioNode{a, b} {
		bringUp(n.d)
	}
	net.Connect(a.fp, b.fp)
	scenarioWait(t, net, []*scenarioNode{a, b}, "the links to settle", func() bool { return true })
	if err := a.d.DeclarePublicTopic("infra-help", "ask here"); err != nil {
		t.Fatalf("DeclarePublicTopic: %v", err)
	}
	scenarioWait(t, net, []*scenarioNode{a, b}, "B to list the declaration", func() bool {
		return scenarioTopicFound(b.d, "infra-help")
	})

	a.d.Close()
	clock.Advance(8 * 24 * time.Hour)
	tick(b.d)
	net.Settle(t)
	if scenarioTopicFound(b.d, "infra-help") {
		t.Fatalf("B still lists infra-help on day 8")
	}
}

// TestPrivateDeclareFails checks that a private Broker cannot declare a public
// topic.
func TestPrivateDeclareFails(t *testing.T) {
	net := newFakeNet()
	clock := newFakeClock(dirTestNow())
	a := newScenarioNode(t, net, clock, 1)
	b := newScenarioNode(t, net, clock, 2)
	for _, n := range []*scenarioNode{a, b} {
		bringUp(n.d)
	}
	net.Connect(a.fp, b.fp)
	scenarioWait(t, net, []*scenarioNode{a, b}, "the links to settle", func() bool { return true })

	if err := a.d.DeclarePublicTopic("infra-help", ""); !errors.Is(err, ErrNotPublic) {
		t.Fatalf("DeclarePublicTopic on a private Broker returned %v, want ErrNotPublic", err)
	}
	if _, ok := scenarioHeld(a.d, scenarioTopicID(a.fp, "infra-help")); ok {
		t.Fatalf("the failed declaration left a record behind")
	}
	net.Settle(t)
	if scenarioTopicFound(b.d, "infra-help") {
		t.Fatalf("B lists infra-help after the rejected declaration")
	}
}

// TestGoPrivateRetractsTopics checks that going private revokes the public topic
// declarations across the network.
func TestGoPrivateRetractsTopics(t *testing.T) {
	net := newFakeNet()
	clock := newFakeClock(dirTestNow())
	a := newScenarioNode(t, net, clock, 1)
	b := newScenarioNode(t, net, clock, 2)
	c := newScenarioNode(t, net, clock, 3)
	a.set.SetAlias("hostA")
	a.set.SetPublic(true)
	for _, n := range []*scenarioNode{a, b, c} {
		bringUp(n.d)
	}
	scenarioConnect(net, a, b, c)
	scenarioWait(t, net, []*scenarioNode{a, b, c}, "the links to settle", func() bool { return true })

	if err := a.d.DeclarePublicTopic("infra-help", "ask here"); err != nil {
		t.Fatalf("DeclarePublicTopic: %v", err)
	}
	scenarioWait(t, net, []*scenarioNode{a, b, c}, "C to list infra-help", func() bool {
		return scenarioTopicFound(c.d, "infra-help")
	})

	if err := a.d.SetPublic(false); err != nil {
		t.Fatalf("SetPublic(false): %v", err)
	}
	scenarioRelaxReplaceInterval(t, net, clock, []*scenarioNode{a, b, c}, "C to drop infra-help", func() bool {
		return !scenarioTopicFound(c.d, "infra-help")
	})
	if scenarioTopicFound(c.d, "infra-help") {
		t.Fatalf("C still lists infra-help after A went private")
	}
}

// TestLastPublicMemberLeaves checks that retiring the local declaration
// withdraws it and declaring again brings it back.
func TestLastPublicMemberLeaves(t *testing.T) {
	net := newFakeNet()
	clock := newFakeClock(dirTestNow())
	a := newScenarioNode(t, net, clock, 1)
	b := newScenarioNode(t, net, clock, 2)
	a.set.SetAlias("hostA")
	a.set.SetPublic(true)
	for _, n := range []*scenarioNode{a, b} {
		bringUp(n.d)
	}
	net.Connect(a.fp, b.fp)
	nodes := []*scenarioNode{a, b}
	scenarioWait(t, net, nodes, "the links to settle", func() bool { return true })

	if err := a.d.DeclarePublicTopic("infra-help", "ask here"); err != nil {
		t.Fatalf("DeclarePublicTopic: %v", err)
	}
	scenarioWait(t, net, nodes, "B to list infra-help", func() bool {
		return scenarioTopicFound(b.d, "infra-help")
	})

	a.d.RetirePublicTopic("infra-help")
	scenarioRelaxReplaceInterval(t, net, clock, nodes, "B to drop infra-help", func() bool {
		return !scenarioTopicFound(b.d, "infra-help")
	})
	if scenarioTopicFound(b.d, "infra-help") {
		t.Fatalf("B still lists infra-help after it was retired")
	}

	if err := a.d.DeclarePublicTopic("infra-help", "ask here"); err != nil {
		t.Fatalf("DeclarePublicTopic again: %v", err)
	}
	scenarioRelaxReplaceInterval(t, net, clock, nodes, "B to list infra-help again", func() bool {
		return scenarioTopicFound(b.d, "infra-help")
	})

	a.d.RetirePublicTopic("infra-help")
	scenarioRelaxReplaceInterval(t, net, clock, nodes, "B to drop infra-help again", func() bool {
		return !scenarioTopicFound(b.d, "infra-help")
	})
}

func scenarioUnknownFieldCard(t *testing.T, seed byte) *storedRecord {
	t.Helper()
	pub, priv := recTestKey(seed)
	body := recTestBody(pub, recKindCard, "", 1, dirTestNow().Add(recordTTL), recTestCard("hostX",
		&directorypb.AdvertisedAddress{Kind: "direct", Addr: "198.51.100.4:17443"}))
	raw := recTestMarshal(t, body)
	raw = protowire.AppendTag(raw, 100, protowire.VarintType)
	raw = protowire.AppendVarint(raw, 1)

	rec, err := parseRecord(&directorypb.Record{Raw: raw, Signature: ed25519.Sign(priv, raw)})
	if err != nil {
		t.Fatalf("parse a signed card with an unknown field: %v", err)
	}
	return rec
}

// TestScenarioForwardsUnknownFieldsByteForByte checks that forwarding preserves a
// card's raw bytes, including an unknown field, byte for byte.
func TestScenarioForwardsUnknownFieldsByteForByte(t *testing.T) {
	net := newFakeNet()
	clock := newFakeClock(dirTestNow())
	p := newScenarioNode(t, net, clock, 1)
	b := newScenarioNode(t, net, clock, 2)
	c := newScenarioNode(t, net, clock, 3)

	rec := scenarioUnknownFieldCard(t, 200)
	scenarioInject(t, p, rec)

	bringUp(p.d)
	bringUp(b.d)
	bringUp(c.d)

	net.Connect(p.fp, b.fp)
	net.Connect(b.fp, c.fp)

	scenarioWait(t, net, []*scenarioNode{p, b, c}, "the unknown-field card to reach C", func() bool {
		_, ok := scenarioHeld(c.d, rec.id)
		return ok
	})
	held, ok := scenarioHeld(c.d, rec.id)
	if !ok {
		t.Fatal("C does not hold the card")
	}
	if !bytes.Equal(held.raw, rec.raw) {
		t.Fatalf("C's raw bytes differ from the published ones:\n got %x\nwant %x", held.raw, rec.raw)
	}
}

// TestCloseCancelsBlockedFetch checks that Close cancels an in-flight record
// request instead of waiting for its deadline.
func TestCloseCancelsBlockedFetch(t *testing.T) {
	net := newFakeNet()
	b := newReconcileNode(t, net, 1)
	p := newReconcileNode(t, net, 2)

	net.Connect(p.fp, b.fp)
	net.Settle(t)

	started := make(chan struct{}, 1)
	release := make(chan struct{})
	defer close(release)
	p.ep.HandleRequest(directorypb.KindRecordRequest,
		func(context.Context, Fingerprint, []byte) (uint32, []byte) {
			started <- struct{}{}
			<-release
			return directorypb.KindRecords, nil
		})

	x := reconcileCard(t, 200, 1, "hostX")
	if err := p.ep.Send(b.fp, directorypb.KindRecordList, reconcileListPayload(t, x.recordVersion())); err != nil {
		t.Fatalf("send record list: %v", err)
	}
	select {
	case <-started:
	case <-time.After(eventTimeout):
		t.Fatal("B never sent the blocking record request")
	}

	done := make(chan struct{})
	go func() {
		b.d.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(eventTimeout):
		t.Fatal("Close did not return while a fetch was blocked")
	}
}

func TestOverCapCardDroppedOnLoad(t *testing.T) {
	dir := t.TempDir()
	wire := capOverCapCard(t, 100, 1, "hostP", capDirectAddrs(9)...)
	mustSaveFile(t, dir, 0, []fileRecord{{Raw: wire.Raw, Signature: wire.Signature}})

	logger, logs := newLogBuffer()
	deps, _ := dirTestDeps(t, 1, dir, newFakeNet(), logger)
	d, err := openWith(deps, newFakeClock(dirTestNow()), realFileOps{})
	if err != nil {
		t.Fatalf("openWith: %v", err)
	}
	defer d.Close()

	d.mu.RLock()
	held := len(d.st.records)
	d.mu.RUnlock()
	if held != 0 {
		t.Fatalf("loaded %d records, want the over-cap card dropped", held)
	}
	if !strings.Contains(logs.String(), "dropped invalid records") {
		t.Fatalf("the load dropped the card without a warning: %s", logs.String())
	}
	if events := deps.Settings.(*fakeSettings).Audited(); len(events) != 0 {
		t.Fatalf("loading wrote %d audit events, want 0", len(events))
	}
}

// TestRelayOverCapCardDroppedOnLoad checks that a card of five relay items is dropped when loading the directory.
func TestRelayOverCapCardDroppedOnLoad(t *testing.T) {
	dir := t.TempDir()
	wire := capOverCapCard(t, 100, 1, "hostP", relayCapItems(t, 5)...)
	mustSaveFile(t, dir, 0, []fileRecord{{Raw: wire.Raw, Signature: wire.Signature}})

	logger, logs := newLogBuffer()
	deps, _ := dirTestDeps(t, 1, dir, newFakeNet(), logger)
	d, err := openWith(deps, newFakeClock(dirTestNow()), realFileOps{})
	if err != nil {
		t.Fatalf("openWith: %v", err)
	}
	defer d.Close()

	d.mu.RLock()
	held := len(d.st.records)
	d.mu.RUnlock()
	if held != 0 {
		t.Fatalf("loaded %d records, want the over-cap card dropped", held)
	}
	if !strings.Contains(logs.String(), "dropped invalid records") {
		t.Fatalf("the load dropped the card without a warning: %s", logs.String())
	}
	if events := deps.Settings.(*fakeSettings).Audited(); len(events) != 0 {
		t.Fatalf("loading wrote %d audit events, want 0", len(events))
	}
}

// TestOpenWarnsOnExpiredLoadedRecords checks that a record dropped at load time
// because it has expired is counted in the dropped-records warning.
func TestOpenWarnsOnExpiredLoadedRecords(t *testing.T) {
	dir := t.TempDir()
	expired := mustSignRecord(t, 61, recKindCard, "", 1, dirTestNow().Add(-time.Hour), recTestCard("hostGone"))
	if err := saveFile(realFileOps{}, dir, 0, toFileRecords([]*storedRecord{expired})); err != nil {
		t.Fatalf("save directory file: %v", err)
	}

	logger, logs := newLogBuffer()
	deps, _ := dirTestDeps(t, 1, dir, newFakeNet(), logger)
	d, err := openWith(deps, newFakeClock(dirTestNow()), realFileOps{})
	if err != nil {
		t.Fatalf("open directory: %v", err)
	}
	t.Cleanup(d.Close)

	if got := len(d.st.all()); got != 0 {
		t.Fatalf("loaded %d records, want 0", got)
	}
	out := logs.String()
	if !strings.Contains(out, "dropped invalid records") {
		t.Fatalf("log does not carry the dropped-records warning: %s", out)
	}
	if !strings.Contains(out, "count=1") {
		t.Fatalf("log does not carry count=1: %s", out)
	}
}
