package broker

import (
	"testing"
	"time"
)

var fileBandwidthTestNow = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// TestFileBandwidthReceiverMinimum checks that the direction toward the
// receiving agent charges at least 64 KiB per record, so many one-byte records
// exhaust a one-second bucket of files.bandwidth.
func TestFileBandwidthReceiverMinimum(t *testing.T) {
	rate := float64(1 << 20)
	m := newFileMeter(func() float64 { return rate }, fileToReceiverMin)
	now := fileBandwidthTestNow

	// One MiB is sixteen 64 KiB charges, so the first sixteen records pass at
	// once and the seventeenth waits one charge at the rate.
	for i := 0; i < 16; i++ {
		if wait := m.reserve(1, now); wait != 0 {
			t.Fatalf("record %d waited %s, want no wait", i+1, wait)
		}
	}
	if wait := m.reserve(1, now); wait != 62500*time.Microsecond {
		t.Fatalf("the seventeenth record waited %s, want %s", wait, 62500*time.Microsecond)
	}
}

// TestFileBandwidthSenderMinimum checks the fixed 64 KiB/s direction toward the
// sending agent and its 1 KiB minimum charge.
func TestFileBandwidthSenderMinimum(t *testing.T) {
	m := newFileMeter(func() float64 { return fileToSenderRate }, fileToSenderMin)
	now := fileBandwidthTestNow

	for i := 0; i < 64; i++ {
		if wait := m.reserve(1, now); wait != 0 {
			t.Fatalf("record %d waited %s, want no wait", i+1, wait)
		}
	}
	if wait := m.reserve(1, now); wait != 15625*time.Microsecond {
		t.Fatalf("the sixty-fifth record waited %s, want %s", wait, 15625*time.Microsecond)
	}
}

// TestFileBandwidthRefillAfterIdle checks that an idle bucket refills to its
// one-second burst and the record after the burst waits one charge.
func TestFileBandwidthRefillAfterIdle(t *testing.T) {
	m := newFileMeter(func() float64 { return 1 << 20 }, fileToReceiverMin)
	now := fileBandwidthTestNow

	for i := 0; i < 16; i++ {
		m.reserve(1, now)
	}
	now = now.Add(5 * time.Second)
	for i := 0; i < 16; i++ {
		if wait := m.reserve(1, now); wait != 0 {
			t.Fatalf("record %d after the idle refill waited %s, want no wait", i+1, wait)
		}
	}
	if wait := m.reserve(1, now); wait != 62500*time.Microsecond {
		t.Fatalf("the record after the refilled burst waited %s, want %s", wait, 62500*time.Microsecond)
	}
}

// TestFileBandwidthRecordCap checks that one direction passes at most 1024
// records per second even when the byte bucket has room.
func TestFileBandwidthRecordCap(t *testing.T) {
	m := newFileMeter(func() float64 { return float64(1 << 30) }, fileToReceiverMin)
	now := fileBandwidthTestNow

	for i := 0; i < fileRecordsPerSecond; i++ {
		if wait := m.reserve(1, now); wait != 0 {
			t.Fatalf("record %d waited %s, want no wait", i+1, wait)
		}
	}
	want := time.Duration(976563) // 1/1024 s, rounded up
	if wait := m.reserve(1, now); wait != want {
		t.Fatalf("the record past the cap waited %s, want %s", wait, want)
	}
}

// TestFileBandwidthRateChangeApplies checks that a changed files.bandwidth is
// read at the next charge.
func TestFileBandwidthRateChangeApplies(t *testing.T) {
	rate := float64(1 << 20)
	m := newFileMeter(func() float64 { return rate }, fileToReceiverMin)
	now := fileBandwidthTestNow

	for i := 0; i < 16; i++ {
		m.reserve(1, now)
	}
	first := m.reserve(1, now)
	if first != 62500*time.Microsecond {
		t.Fatalf("wait at 1 MiB/s = %s, want 62.5ms", first)
	}

	rate = float64(2 << 20)
	if wait := m.reserve(1, now.Add(first)); wait != 31250*time.Microsecond {
		t.Fatalf("wait at 2 MiB/s = %s, want 31.25ms", wait)
	}
}

// TestFileBandwidthZeroRateFloors checks that a rate of zero never divides by
// zero and still meters every record.
func TestFileBandwidthZeroRateFloors(t *testing.T) {
	m := newFileMeter(func() float64 { return 0 }, fileToReceiverMin)
	now := fileBandwidthTestNow

	if wait := m.reserve(1, now); wait <= 0 {
		t.Fatalf("wait at the zero-rate floor = %s, want a positive wait", wait)
	}
}
