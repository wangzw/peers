package pairing

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
)

// TestWriteIfChanged checks that writeIfChanged leaves the file untouched when
// the content is unchanged and replaces it when it differs.
func TestWriteIfChanged(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	path := filepath.Join(dir, "table.json")
	ops := &peerTestOps{fileOps: realFileOps{}}

	if err := writeIfChanged(ops, path, []byte("a"), []byte("a"), 0o600); err != nil {
		t.Fatalf("writeIfChanged with equal content = %v, want nil", err)
	}
	if _, err := os.Stat(path); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("file after equal content = %v, want it absent", err)
	}

	if err := writeIfChanged(ops, path, []byte("a"), []byte("b"), 0o600); err != nil {
		t.Fatalf("writeIfChanged with changed content = %v, want nil", err)
	}
	data, err := os.ReadFile(path)
	if err != nil || string(data) != "b" {
		t.Fatalf("content after a write = %q, %v, want b", data, err)
	}

	// Equal content must still write nothing, even when a write would fail.
	failing := &peerTestOps{fileOps: realFileOps{}}
	failing.set(false, true, false)
	if err := writeIfChanged(failing, path, []byte("b"), []byte("b"), 0o600); err != nil {
		t.Fatalf("writeIfChanged with equal content and a failing WriteFile = %v, want nil", err)
	}
}

// TestAtomicWriteFailureAndSyncErrorLogged checks that atomicWrite returns a write
// failure but keeps the file when only the directory sync fails.
func TestAtomicWriteFailureAndSyncErrorLogged(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	failing := &peerTestOps{fileOps: realFileOps{}}
	failing.set(false, true, false)
	err := atomicWrite(failing, filepath.Join(dir, "unwritten.json"), []byte("x"), 0o600)
	if err == nil || err.Error() != "injected write failure" {
		t.Fatalf("atomicWrite with a failing WriteFile = %v, want the injected write failure", err)
	}
	if _, statErr := os.Stat(filepath.Join(dir, "unwritten.json")); !errors.Is(statErr, fs.ErrNotExist) {
		t.Fatalf("file after a failed write = %v, want it absent", statErr)
	}

	syncFail := &peerTestOps{fileOps: realFileOps{}}
	syncFail.set(false, false, true)
	committed := filepath.Join(dir, "committed.json")
	if err := atomicWrite(syncFail, committed, []byte("y"), 0o600); err != nil {
		t.Fatalf("atomicWrite with a failing SyncDir = %v, want nil", err)
	}
	data, err := os.ReadFile(committed)
	if err != nil || string(data) != "y" {
		t.Fatalf("content after a sync failure = %q, %v, want y", data, err)
	}
}

// TestRealFileOpsAndReadErrors checks that the real file operations surface
// filesystem errors and that readFileOrNotExist handles present, missing and
// directory paths.
func TestRealFileOpsAndReadErrors(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	ops := realFileOps{}
	if err := ops.WriteFile(filepath.Join(dir, "missing", "x"), []byte("a"), 0o600); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("WriteFile into a missing directory = %v, want fs.ErrNotExist", err)
	}
	if err := ops.SyncDir(filepath.Join(dir, "missing")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("SyncDir of a missing directory = %v, want fs.ErrNotExist", err)
	}

	present := filepath.Join(dir, "f")
	if err := os.WriteFile(present, []byte("v"), 0o600); err != nil {
		t.Fatalf("prepare file: %v", err)
	}
	data, missing, err := readFileOrNotExist(present)
	if err != nil || missing || string(data) != "v" {
		t.Fatalf("readFileOrNotExist(present) = %q, missing=%v, err=%v, want v, false, nil", data, missing, err)
	}
	if _, missing, err := readFileOrNotExist(filepath.Join(dir, "absent")); err != nil || !missing {
		t.Fatalf("readFileOrNotExist(absent) = missing=%v, err=%v, want missing=true, err=nil", missing, err)
	}
	if _, missing, err := readFileOrNotExist(dir); !errors.Is(err, config.ErrNotOwned) || missing {
		t.Fatalf("readFileOrNotExist(directory) = missing=%v, err=%v, want config.ErrNotOwned", missing, err)
	}
}

// TestNewMemoryPeerTableKeepsEntriesWithoutFile checks that a table with no
// file keeps entries in memory through put, an observed alias and remove, and
// performs no file operation.
func TestNewMemoryPeerTableKeepsEntriesWithoutFile(t *testing.T) {
	table := newMemoryPeerTable(noFileOps{t})
	fp, pub := hsKey(t)
	entry := peerEntry{
		rel: peerRelationship{
			fingerprint: fp,
			publicKey:   pub,
			role:        RoleAcceptor,
			pairedAt:    time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC),
		},
		obs: peerObservation{alias: "peer"},
	}
	if _, err := table.put(entry); err != nil {
		t.Fatalf("put on an in-memory table = %v, want nil", err)
	}
	if got, ok := table.get(fp); !ok || got.obs.alias != "peer" {
		t.Fatalf("get after put = %+v, %v, want the entry", got, ok)
	}

	table.observeAlias(fp, "renamed")
	if got, ok := table.get(fp); !ok || got.obs.alias != "renamed" {
		t.Fatalf("get after observeAlias = %+v, %v, want the renamed entry", got, ok)
	}

	if _, existed, err := table.remove(fp); err != nil || !existed {
		t.Fatalf("remove on an in-memory table = existed=%v, err=%v, want true, nil", existed, err)
	}
	if _, ok := table.get(fp); ok {
		t.Fatal("the entry survived remove")
	}
}

// keepTempOps fails the rename and keeps the temporary file, so a test can
// inspect the name the real writer produced.
type keepTempOps struct {
	fileOps
}

func (keepTempOps) Rename(_, _ string) error { return errors.New("injected rename failure") }

func (keepTempOps) Remove(string) error { return nil }

// TestRemoveStaleTemps checks that the sweep removes the temporaries of
// peers.json and the identity files that the writers leave behind and nothing
// else in dir.
func TestRemoveStaleTemps(t *testing.T) {
	dir := t.TempDir()
	if err := atomicWrite(keepTempOps{fileOps: realFileOps{}}, filepath.Join(dir, peersFileName), []byte("x"), 0o600); err == nil {
		t.Fatalf("atomicWrite with a failing rename = nil, want an error")
	}
	planted, err := filepath.Glob(filepath.Join(dir, "."+peersFileName+".tmp-*"))
	if err != nil || len(planted) != 1 {
		t.Fatalf("the writer's temporary = %v, %v, want exactly one", planted, err)
	}

	keep := []string{
		peersFileName,
		identityKeyFileName,
		identityCertFileName,
		"name-owners.json",
		"directory.json",
		"config.yaml",
		"x." + peersFileName + ".tmp-0123456789abcdef",
		"." + peersFileName + ".tmp-",
		"." + peersFileName + ".tmp-0123",
		// The upper-case suffix must not be the lower-case planted suffix with letter
		// case changed, because macOS file systems compare names case-insensitively.
		"." + peersFileName + ".tmp-ABCDEF0123456789",
		"." + peersFileName + ".tmp-0123456789abcde",
		"." + peersFileName + ".tmp-0123456789abcdefx",
		"." + identityKeyFileName + "-",
		"." + identityKeyFileName + "-abc",
		"." + identityCertFileName + "-x",
		".peers-config-1",
		".peers-install-1",
		".session-abc.json",
		".name-owners.json.tmp-1",
		"directory.json.tmp-0123456789abcdef",
		"." + peersObservedFileName + ".tmp-",
		"." + peersObservedFileName + ".tmp-0123",
		"." + peersObservedFileName + ".tmp-ABCDEF0123456789",
		"." + peersObservedFileName + ".tmp-0123456789abcdefx",
		"x." + peersObservedFileName + ".tmp-0123456789abcdef",
	}
	plantedIdentity := []string{
		"." + identityKeyFileName + "-12345",
		"." + identityCertFileName + "-67890",
	}
	// The writer's fallback suffix is time.Now().UnixNano(), an 18- or 19-digit
	// decimal; a 19-digit one must match the same pattern.
	plantedDecimal := filepath.Join(dir, "."+peersFileName+".tmp-1234567890123456789")
	plantedObserved := filepath.Join(dir, "."+peersObservedFileName+".tmp-0123456789abcdef")
	plantedObservedDecimal := filepath.Join(dir, "."+peersObservedFileName+".tmp-1234567890123456789")
	dirAsTemp := filepath.Join(dir, "."+peersFileName+".tmp-fedcba9876543210")
	linkAsTemp := filepath.Join(dir, "."+peersFileName+".tmp-1111111111111111")
	sub := filepath.Join(dir, "sub")
	subTemp := filepath.Join(sub, "."+peersFileName+".tmp-2222222222222222")
	names := append([]string{
		plantedDecimal, plantedObserved, plantedObservedDecimal, dirAsTemp, linkAsTemp, subTemp,
	}, plantedIdentity...)
	names = append(names, keep...)
	assertCaseDistinct(t, names...)
	for _, name := range keep {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("keep"), 0o600); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
	for _, name := range plantedIdentity {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("temp"), 0o600); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
	if err := os.WriteFile(plantedDecimal, []byte("temp"), 0o600); err != nil {
		t.Fatalf("write %s: %v", plantedDecimal, err)
	}
	if err := os.WriteFile(plantedObserved, []byte("temp"), 0o600); err != nil {
		t.Fatalf("write %s: %v", plantedObserved, err)
	}
	if err := os.WriteFile(plantedObservedDecimal, []byte("temp"), 0o600); err != nil {
		t.Fatalf("write %s: %v", plantedObservedDecimal, err)
	}
	if err := os.Mkdir(dirAsTemp, 0o700); err != nil {
		t.Fatalf("mkdir %s: %v", dirAsTemp, err)
	}
	if err := os.Symlink(dirAsTemp, linkAsTemp); err != nil {
		t.Fatalf("symlink %s: %v", linkAsTemp, err)
	}
	if err := os.Mkdir(sub, 0o700); err != nil {
		t.Fatalf("mkdir %s: %v", sub, err)
	}
	if err := os.WriteFile(subTemp, []byte("keep"), 0o600); err != nil {
		t.Fatalf("write %s: %v", subTemp, err)
	}

	if err := RemoveStaleTemps(dir); err != nil {
		t.Fatalf("RemoveStaleTemps = %v, want nil", err)
	}
	for _, name := range append(append(append(append(append([]string(nil), planted...), plantedIdentity...), plantedDecimal), plantedObserved), plantedObservedDecimal) {
		if _, err := os.Stat(name); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("%s after the sweep = %v, want it removed", name, err)
		}
	}
	for _, name := range keep {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			t.Fatalf("%s after the sweep = %v, want it untouched", name, err)
		}
	}
	for _, path := range []string{dirAsTemp, linkAsTemp, subTemp} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("%s after the sweep = %v, want it untouched", path, err)
		}
	}

	if err := RemoveStaleTemps(filepath.Join(dir, "missing")); err != nil {
		t.Fatalf("RemoveStaleTemps on a missing dir = %v, want nil", err)
	}
}

// assertCaseDistinct fails when two test paths differ only by letter case,
// because a case-insensitive file system would give them one directory entry.
func assertCaseDistinct(t *testing.T, names ...string) {
	t.Helper()
	seen := make(map[string]string, len(names))
	for _, name := range names {
		base := filepath.Base(name)
		lower := strings.ToLower(base)
		if prev, ok := seen[lower]; ok {
			t.Fatalf("test names %q and %q differ only by letter case", prev, base)
		}
		seen[lower] = base
	}
}

// TestRemoveStaleTempsUnremovable checks that a removal error is returned.
// Removing a file from a read-only directory only fails for an unprivileged
// account.
func TestRemoveStaleTempsUnremovable(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("skip: a read-only directory does not stop removal as root")
	}
	dir := t.TempDir()
	stuck := filepath.Join(dir, "."+peersFileName+".tmp-0123456789abcdef")
	if err := os.WriteFile(stuck, []byte("x"), 0o600); err != nil {
		t.Fatalf("write %s: %v", stuck, err)
	}
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatalf("chmod %s: %v", dir, err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })

	if err := RemoveStaleTemps(dir); err == nil {
		t.Fatalf("RemoveStaleTemps in a read-only dir = nil, want the removal error")
	}
}
