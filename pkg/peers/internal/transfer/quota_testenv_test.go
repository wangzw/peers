//go:build peers_testenv

package transfer

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

// TestTestAvailableBytes checks the hook's reading and its rejection of a
// non-numeric value.
func TestTestAvailableBytes(t *testing.T) {
	t.Setenv("PEERS_TEST_FILE_AVAILABLE_BYTES", "")
	if _, ok := testAvailableBytes(); ok {
		t.Fatal("an empty value reported a hook")
	}
	t.Setenv("PEERS_TEST_FILE_AVAILABLE_BYTES", "1234")
	if got, ok := testAvailableBytes(); !ok || got != 1234 {
		t.Fatalf("testAvailableBytes = %d, %v; want 1234, true", got, ok)
	}
	t.Setenv("PEERS_TEST_FILE_AVAILABLE_BYTES", "many")
	if _, ok := testAvailableBytes(); ok {
		t.Fatal("a non-numeric value reported a hook")
	}
}

// TestReserveNoSpace64MiB checks REQ-file-transfer-061's 64 MiB case.
func TestReserveNoSpace64MiB(t *testing.T) {
	d := testReceiveDir(t)
	t.Setenv("PEERS_TEST_FILE_AVAILABLE_BYTES", strconv.FormatUint(64<<20, 10))
	policy := Policy{ReceiveQuotaMiB: 10240, MinFreeMiB: 16}
	if _, err := d.Reserve(50<<20, policy); !errors.Is(err, ErrNoSpace) {
		t.Fatalf("Reserve(50 MiB) = %v, want ErrNoSpace", err)
	}
	r, err := d.Reserve(40<<20, policy)
	if err != nil {
		t.Fatalf("Reserve(40 MiB) = %v, want room", err)
	}
	r.Release()
}

// TestReserveNoSpace256MiBWithPart checks REQ-file-transfer-061's 256 MiB
// case.
func TestReserveNoSpace256MiBWithPart(t *testing.T) {
	d := testReceiveDir(t)
	t.Setenv("PEERS_TEST_FILE_AVAILABLE_BYTES", strconv.FormatUint(256<<20, 10))
	policy := Policy{ReceiveQuotaMiB: 10240, MinFreeMiB: 16}
	part := createTestPart(t, d, 200<<20)
	defer func() { _ = part.Abort() }()
	if _, err := d.Reserve(50<<20, policy); !errors.Is(err, ErrNoSpace) {
		t.Fatalf("Reserve(50 MiB) = %v, want ErrNoSpace", err)
	}
}

// TestReserveNoSpace512MiBWithPart checks REQ-file-transfer-084's 512 MiB
// case.
func TestReserveNoSpace512MiBWithPart(t *testing.T) {
	d := testReceiveDir(t)
	t.Setenv("PEERS_TEST_FILE_AVAILABLE_BYTES", strconv.FormatUint(512<<20, 10))
	policy := Policy{ReceiveQuotaMiB: 10240, MinFreeMiB: 16}
	part := createTestPart(t, d, 400<<20)
	defer func() { _ = part.Abort() }()
	if _, err := d.Reserve(100<<20, policy); !errors.Is(err, ErrNoSpace) {
		t.Fatalf("Reserve(100 MiB) = %v, want ErrNoSpace", err)
	}
}

// TestReserveHookSubtractsAllocated checks that the hook's space is reduced
// by what this process allocated and that the refusal reports the room left
// under files.min_free_mib.
func TestReserveHookSubtractsAllocated(t *testing.T) {
	d := testReceiveDir(t)
	t.Setenv("PEERS_TEST_FILE_AVAILABLE_BYTES", strconv.FormatUint(64<<20, 10))
	policy := Policy{ReceiveQuotaMiB: 10240, MinFreeMiB: 16}
	part := createTestPart(t, d, 40<<20)
	defer func() { _ = part.Abort() }()
	if err := part.WriteAt(0, make([]byte, 40<<20)); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	// 40 MiB are allocated of the 64 MiB the hook states, leaving 24 MiB; the
	// 16 MiB reserve leaves 8 MiB.
	_, err := d.Reserve(9<<20, policy)
	var re *RoomError
	if !errors.As(err, &re) || re.Available != 8<<20 {
		t.Fatalf("Reserve(9 MiB) = %v, want a refusal with 8 MiB available", err)
	}
	r, err := d.Reserve(8<<20, policy)
	if err != nil {
		t.Fatalf("Reserve(8 MiB) = %v, want room", err)
	}
	r.Release()
}

// TestReserveFreeSpaceForeignPart checks that another process's unallocated
// part bytes reduce the free-space room.
func TestReserveFreeSpaceForeignPart(t *testing.T) {
	d := testReceiveDir(t)
	t.Setenv("PEERS_TEST_FILE_AVAILABLE_BYTES", strconv.FormatUint(64<<20, 10))
	policy := Policy{ReceiveQuotaMiB: 10240, MinFreeMiB: 16}
	name := partPrefix + strings.Repeat("d", nameLen)
	f, err := os.OpenFile(filepath.Join(d.Path(), name), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("create foreign part file: %v", err)
	}
	if err := f.Truncate(3 << 20); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX); err != nil {
		t.Fatalf("flock: %v", err)
	}
	defer func() { _ = f.Close() }()
	r, err := d.Reserve(45<<20, policy)
	if err != nil {
		t.Fatalf("Reserve(45 MiB) = %v, want room after the 3 MiB tail", err)
	}
	r.Release()
	_, err = d.Reserve(46<<20, policy)
	var re *RoomError
	if !errors.As(err, &re) || re.Available != 45<<20 {
		t.Fatalf("Reserve(46 MiB) = %v, want a refusal with 45 MiB available", err)
	}
}

// TestReserveFreeSpaceOwnPartTail checks that this process's own part tail is
// counted too.
func TestReserveFreeSpaceOwnPartTail(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("only Linux reports preallocated blocks to the extent this case needs")
	}
	d := testReceiveDir(t)
	available, err := dirAvailableBytes(d.dirOrParent())
	if err != nil {
		t.Fatalf("dirAvailableBytes: %v", err)
	}
	if available < 128<<20 {
		t.Skipf("the volume has %d bytes free, less than the %d the case needs", available, 128<<20)
	}
	t.Setenv("PEERS_TEST_FILE_AVAILABLE_BYTES", strconv.FormatUint(256<<20, 10))
	policy := Policy{ReceiveQuotaMiB: 10240}
	part := createTestPart(t, d, 128<<20)
	defer func() { _ = part.Abort() }()
	if err := part.WriteAt(0, make([]byte, BlockSize)); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	// 64 MiB are allocated of the 128 MiB part, so 64 MiB stay unwritten and
	// the hook's 256 MiB less the 64 MiB allocated leaves 192 MiB, of which
	// the tail takes 64 MiB.
	r, err := d.Reserve(128<<20, policy)
	if err != nil {
		t.Fatalf("Reserve(128 MiB) = %v, want room after the tail", err)
	}
	r.Release()
	if _, err := d.Reserve(129<<20, policy); !errors.Is(err, ErrNoSpace) {
		t.Fatalf("Reserve(129 MiB) = %v, want ErrNoSpace", err)
	}
}
