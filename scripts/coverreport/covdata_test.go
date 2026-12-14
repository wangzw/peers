package main

import (
	"encoding/binary"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The crafted coverage files below follow the layouts in
// internal/coverage/defs.go, decodemeta and decodecounter, so that go tool
// covdata treats them as ordinary coverage data. They describe one package
// "example.com/fx" with one function "F" in "f.go", and a configurable number
// of counters (units), so a test can make a counter file disagree with the
// meta-data exactly the way a corrupted counter file does.

var craftedMetaHash = [16]byte{0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x11, 0x22}

// The sizes and magics are declared here rather than shared with covdata.go so
// this test also compiles against the pre-fix coverreport, whose covdataTextfmt
// returns covdata's opaque message; that is what proves the test fails on the
// unfixed code for the right reason.
const (
	tMetaFileHeaderSize    = 56
	tMetaSymbolHeaderSize  = 44
	tCounterFileHeaderSize = 32
	tCounterSegmentHdrSize = 16
	tCounterFileFooterSize = 16
)

var (
	tMetaMagic    = [4]byte{0x00, 'c', 'v', 'm'}
	tCounterMagic = [4]byte{0x00, 'c', 'w', 'm'}
)

func appendUleb(b []byte, v uint32) []byte {
	for v >= 0x80 {
		b = append(b, byte(v)|0x80)
		v >>= 7
	}
	return append(b, byte(v))
}

func appendStringTable(b []byte, entries ...string) []byte {
	b = appendUleb(b, uint32(len(entries)))
	for _, e := range entries {
		b = appendUleb(b, uint32(len(e)))
		b = append(b, e...)
	}
	return b
}

// craftedMeta encodes a covmeta file: one package with one function "F" whose
// counter (unit) count is units.
func craftedMeta(units int) []byte {
	// Per-package string table: "", path, name, module path, function, source.
	tab := appendStringTable(nil, "", "example.com/fx", "fx", "github.com/x", "F", "f.go")

	// The single function: units, function name index (4), source index (5),
	// then one 5-tuple per unit, then the literal flag.
	fn := appendUleb(nil, uint32(units))
	fn = appendUleb(fn, 4)
	fn = appendUleb(fn, 5)
	for i := 0; i < units; i++ {
		for j := 0; j < 5; j++ {
			fn = appendUleb(fn, 1)
		}
	}
	fn = appendUleb(fn, 0)

	// Blob: fixed header (44), one function offset (4), string table, function.
	// The function offset is an absolute offset in the blob, past the offset
	// table and the string table.
	blob := make([]byte, tMetaSymbolHeaderSize)
	funcOff := uint32(tMetaSymbolHeaderSize + 4 + len(tab))
	binary.LittleEndian.PutUint32(blob[:], 0) // Length, patched below
	binary.LittleEndian.PutUint32(blob[4:], 2)
	binary.LittleEndian.PutUint32(blob[8:], 1)
	binary.LittleEndian.PutUint32(blob[12:], 3)
	copy(blob[16:32], craftedMetaHash[:])
	binary.LittleEndian.PutUint32(blob[36:], 1) // NumFiles
	binary.LittleEndian.PutUint32(blob[40:], 1) // NumFuncs
	blob = append(blob, 0, 0, 0, 0)
	binary.LittleEndian.PutUint32(blob[tMetaSymbolHeaderSize:], funcOff)
	blob = append(blob, tab...)
	blob = append(blob, fn...)
	binary.LittleEndian.PutUint32(blob[:], uint32(len(blob)))

	// File-level string table (empty) and layout.
	fileTab := appendStringTable(nil)
	headerLen := tMetaFileHeaderSize
	off := headerLen + 16 + len(fileTab) // one offset + one length, then table
	file := make([]byte, headerLen)
	copy(file[0:4], tMetaMagic[:])
	binary.LittleEndian.PutUint32(file[4:], 1)  // version
	binary.LittleEndian.PutUint64(file[16:], 1) // entries
	copy(file[24:40], craftedMetaHash[:])
	binary.LittleEndian.PutUint32(file[40:], uint32(headerLen+16))
	binary.LittleEndian.PutUint32(file[44:], uint32(len(fileTab)))
	file[48] = 3                             // CtrModeAtomic
	file[49] = 1                             // CtrGranularityPerBlock
	file = append(file, make([]byte, 16)...) // offsets and lengths
	file = append(file, fileTab...)
	file = append(file, blob...)
	binary.LittleEndian.PutUint64(file[headerLen:], uint64(off))
	binary.LittleEndian.PutUint64(file[headerLen+8:], uint64(len(blob)))
	binary.LittleEndian.PutUint64(file[8:], uint64(len(file))) // TotalLength
	return file
}

// craftedCounter encodes a covcounters file whose single entry reports nc
// counters for package 0 function 0.
func craftedCounter(pid int, nc int) []byte {
	tab := appendStringTable(nil, "", "GOOS", "linux", "GOARCH", "amd64", "argc", "1", "argv0", "peers")
	args := appendUleb(nil, 0) // no args entries

	payload := appendUleb(nil, uint32(nc))
	payload = appendUleb(payload, 0) // package
	payload = appendUleb(payload, 0) // function
	for i := 0; i < nc; i++ {
		payload = appendUleb(payload, 1)
	}

	file := make([]byte, tCounterFileHeaderSize)
	copy(file[0:4], tCounterMagic[:])
	binary.LittleEndian.PutUint32(file[4:], 1) // version
	copy(file[8:24], craftedMetaHash[:])
	file[24] = 2 // CtrULeb128
	shdr := make([]byte, tCounterSegmentHdrSize)
	binary.LittleEndian.PutUint64(shdr, 1) // one function entry
	binary.LittleEndian.PutUint32(shdr[8:], uint32(len(tab)))
	binary.LittleEndian.PutUint32(shdr[12:], uint32(len(args)))
	file = append(file, shdr...)
	file = append(file, tab...)
	file = append(file, args...)
	for len(file)%4 != 0 {
		file = append(file, 0)
	}
	file = append(file, payload...)
	file = append(file, make([]byte, tCounterFileFooterSize)...)
	copy(file[len(file)-tCounterFileFooterSize:], tCounterMagic[:])
	binary.LittleEndian.PutUint32(file[len(file)-tCounterFileFooterSize+8:], 1) // NumSegments
	return file
}

func writeCraftedCovdata(t *testing.T, dir string, counterNCs map[int]int) {
	t.Helper()
	hash := hex.EncodeToString(craftedMetaHash[:])
	if err := os.WriteFile(filepath.Join(dir, "covmeta."+hash), craftedMeta(5), 0o644); err != nil {
		t.Fatal(err)
	}
	for pid, nc := range counterNCs {
		name := "covcounters." + hash + "." + itoa(pid) + ".1000"
		if err := os.WriteFile(filepath.Join(dir, name), craftedCounter(pid, nc), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}

// TestCovdataTextfmtNamesCounterConflict checks that a counter file that
// reports the wrong counter count for a function makes covdata fail with a
// message naming the function, its source file, the meta-data hash and the
// offending file, instead of the opaque "merging counters: len(dst)=X len(src)=Y".
func TestCovdataTextfmtNamesCounterConflict(t *testing.T) {
	// The over-long counter file is read first (lower pid sorts first), so
	// covdata's merge has dst longer than src and reports "len(dst)=44 len(src)=5",
	// the same shape the merge train hit. A shorter file read first would be
	// grown to fit instead.
	dir := t.TempDir()
	writeCraftedCovdata(t, dir, map[int]int{1: 44, 2: 5})

	_, err := covdataTextfmt([]string{dir})
	if err == nil {
		t.Fatal("covdataTextfmt succeeded over counter files that disagree on a function's counter count")
	}
	hash := hex.EncodeToString(craftedMetaHash[:])
	for _, want := range []string{"example.com/fx.F", "f.go", hash, "44", "counters"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %q", err.Error(), want)
		}
	}
	if strings.Contains(err.Error(), "go tool covdata textfmt") {
		t.Errorf("error still reports covdata's opaque message instead of the cause: %q", err.Error())
	}
}

// TestCovdataTextfmtMergesConsistentFiles checks that counter files that agree
// with their meta-data still merge, so the diagnosis does not change the happy
// path.
func TestCovdataTextfmtMergesConsistentFiles(t *testing.T) {
	dir := t.TempDir()
	writeCraftedCovdata(t, dir, map[int]int{1: 5, 2: 5})

	text, err := covdataTextfmt([]string{dir})
	if err != nil {
		t.Fatalf("covdataTextfmt over consistent files: %v", err)
	}
	if !strings.Contains(text, "f.go:") {
		t.Errorf("merged profile does not mention the crafted function's source file:\n%s", text)
	}
}
