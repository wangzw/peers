package chat

import (
	"runtime"
	"strings"
	"testing"
	"time"
)

// TestRenderPasteCost checks that a large paste is inserted once per read, so
// the insertions do not grow with the number of line breaks, that its
// allocation stays bounded, and that the drawn window bounds what one redraw
// writes. It is not parallel: the allocation measurement would see another
// test's allocations.
func TestRenderPasteCost(t *testing.T) {
	const size = 1 << 20
	const readSize = 4096

	var payload strings.Builder
	for n := 0; n < size; n++ {
		if n%40 == 39 {
			payload.WriteByte('\n')
		} else {
			payload.WriteByte('x')
		}
	}
	data := payload.String()
	const header = "/to bob\r\x1b[200~"
	const tail = "\x1b[201~\r"

	em := newTerminalEmulator(80, 24)
	ed := newEditor(em, "bob> ")
	ed.setSize(80, 24)
	if err := ed.start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	if _, _, err := ed.feed([]byte(header)); err != nil {
		t.Fatalf("feed header: %v", err)
	}

	before := ed.inserts
	runtime.GC()
	var statsBefore runtime.MemStats
	runtime.ReadMemStats(&statsBefore)
	reads := 0
	start := time.Now()
	for off := 0; off < len(data); off += readSize {
		end := off + readSize
		if end > len(data) {
			end = len(data)
		}
		if _, _, err := ed.feed([]byte(data[off:end])); err != nil {
			t.Fatalf("feed at %d: %v", off, err)
		}
		reads++
	}
	if _, _, err := ed.feed([]byte(tail)); err != nil {
		t.Fatalf("feed tail: %v", err)
	}
	elapsed := time.Since(start)
	runtime.GC()
	var statsAfter runtime.MemStats
	runtime.ReadMemStats(&statsAfter)
	allocated := statsAfter.TotalAlloc - statsBefore.TotalAlloc
	written := em.writtenBytes()

	if inserts := ed.inserts - before; inserts > reads {
		t.Fatalf("the editor inserted into the line %d times for a paste fed in %d reads", inserts, reads)
	}
	if allocated > 1024*size {
		t.Fatalf("the paste allocated %d bytes for %d bytes of input, want at most %d", allocated, size, 1024*size)
	}
	if !raceEnabled && elapsed >= 2*time.Second {
		t.Fatalf("the %d-byte paste took %v, want under 2s", size, elapsed)
	}
	if written > 4*size {
		t.Fatalf("the editor wrote %d bytes for a %d-byte paste, want at most %d", written, size, 4*size)
	}
	t.Logf("paste of %d bytes: %v, %d bytes allocated, %d bytes written, %d insertions in %d reads (race %v)",
		size, elapsed, allocated, written, ed.inserts-before, reads, raceEnabled)
}
