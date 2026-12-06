package chat

import (
	"runtime"
	"strings"
	"testing"
)

// pasteCost feeds a paste of size bytes with a line break every 40 bytes to a
// fresh editor in readSize-byte reads and reports the bytes written while the
// paste is fed, the insertions into the line, how many reads were needed, and
// what the paste allocated. The bytes written exclude the setup before the
// paste.
func pasteCost(t *testing.T, size, readSize int) (written, inserts, reads int, allocated int64) {
	t.Helper()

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

	w := &byteCountWriter{}
	ed := newEditor(w, "bob> ")
	ed.setSize(80, 24)
	if err := ed.start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	if _, _, err := ed.feed([]byte(header)); err != nil {
		t.Fatalf("feed header: %v", err)
	}

	before := ed.inserts
	writtenBefore := w.n
	runtime.GC()
	var statsBefore runtime.MemStats
	runtime.ReadMemStats(&statsBefore)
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
	runtime.GC()
	var statsAfter runtime.MemStats
	runtime.ReadMemStats(&statsAfter)
	return w.n - writtenBefore, ed.inserts - before, reads, int64(statsAfter.TotalAlloc - statsBefore.TotalAlloc)
}

// TestRenderPasteCost checks, from counts the editor produces rather than from
// wall-clock time, that a large paste is inserted once per read, so the
// insertions do not grow with the number of line breaks; that its allocation
// stays bounded; and that the drawn window bounds what one redraw writes. A
// redraw that wrote the whole line would make the bytes written grow with the
// square of the paste, so the test feeds a paste twice as large and requires
// the bytes written to stay within three times. It is not parallel: the
// allocation measurement would see another test's allocations.
func TestRenderPasteCost(t *testing.T) {
	const readSize = 4096
	const small, large = 32 << 10, 64 << 10

	writtenSmall, insertsSmall, readsSmall, allocatedSmall := pasteCost(t, small, readSize)
	writtenLarge, insertsLarge, readsLarge, allocatedLarge := pasteCost(t, large, readSize)

	for _, run := range []struct {
		name      string
		size      int
		written   int
		inserts   int
		reads     int
		allocated int64
	}{
		{"small", small, writtenSmall, insertsSmall, readsSmall, allocatedSmall},
		{"large", large, writtenLarge, insertsLarge, readsLarge, allocatedLarge},
	} {
		if run.inserts > run.reads {
			t.Fatalf("the editor inserted into the line %d times for a %d-byte paste fed in %d reads", run.inserts, run.size, run.reads)
		}
		if run.allocated > 1024*int64(run.size) {
			t.Fatalf("the %d-byte paste allocated %d bytes, want at most %d", run.size, run.allocated, 1024*int64(run.size))
		}
	}
	if writtenLarge > 3*writtenSmall {
		t.Fatalf("doubling the paste from %d to %d bytes multiplied the bytes written by %.2f (%d to %d), want at most 3x so the cost stays linear in the length",
			small, large, float64(writtenLarge)/float64(writtenSmall), writtenSmall, writtenLarge)
	}
	t.Logf("paste of %d bytes wrote %d bytes; of %d bytes wrote %d; insertions %d/%d in %d/%d reads; allocated %d/%d (race %v)",
		small, writtenSmall, large, writtenLarge, insertsSmall, insertsLarge, readsSmall, readsLarge, allocatedSmall, allocatedLarge, raceEnabled)
}
