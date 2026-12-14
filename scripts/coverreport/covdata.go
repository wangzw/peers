// covdata.go reads the Go coverage meta-data and counter-data binary files
// well enough to explain a merge failure: when two counter files that name the
// same meta-data disagree on one function's counter count, go tool covdata
// reports only "merging counters: len(dst)=X len(src)=Y", which says nothing
// about which function or which file is at fault. The parser here recovers that
// detail so coverreport can fail with the function, the meta-data hash and the
// offending counter file instead of covdata's opaque message.
package main

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// Sizes fixed by internal/coverage (defs.go) and checked against the Go
// toolchain the module builds with.
const (
	metaFileHeaderSize    = 56
	metaSymbolHeaderSize  = 44
	counterFileHeaderSize = 32
	counterSegmentHdrSize = 16
	counterFileFooterSize = 16
)

var (
	metaMagic    = [4]byte{0x00, 'c', 'v', 'm'}
	counterMagic = [4]byte{0x00, 'c', 'w', 'm'}
)

// funcMeta is one function's coverage metadata: it names the function and its
// source file, and carries the number of counters (basic-block units) the
// compiler assigned it.
type funcMeta struct {
	name    string
	srcfile string
	units   int
}

// packageMeta is one package's coverage metadata, with its import path and the
// functions indexed by the function id the counter files use.
type packageMeta struct {
	path  string
	funcs []funcMeta
}

// metaData is one covmeta file: its meta-data hash (the file's name suffix) and
// the packages it describes, indexed by package id.
type metaData struct {
	hash  string
	pkgs  []packageMeta
	byPkg map[uint32]*packageMeta
}

func (m *metaData) pkg(id uint32) *packageMeta {
	if m == nil {
		return nil
	}
	return m.byPkg[id]
}

// counterEntry is one function's counter payload header in a counter file.
type counterEntry struct {
	pkg, fn, nc uint32
}

// counterData is one covcounters file: the meta-data hash it names, the program
// arguments recorded when it was written, and the counter entries it holds.
type counterData struct {
	path    string
	hash    string
	argv    []string
	goos    string
	goarch  string
	entries []counterEntry
}

// covdataFiles walks the given directories and returns the covmeta and
// covcounters file paths they hold.
func covdataFiles(inputs []string) (metas, counters []string, err error) {
	for _, dir := range inputs {
		walkErr := filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				return nil
			}
			name := d.Name()
			switch {
			case strings.HasPrefix(name, "covmeta."):
				metas = append(metas, p)
			case strings.HasPrefix(name, "covcounters."):
				counters = append(counters, p)
			}
			return nil
		})
		if walkErr != nil {
			return nil, nil, walkErr
		}
	}
	return metas, counters, nil
}

func metaHashOfName(name string) string {
	parts := strings.SplitN(name, ".", 3)
	if len(parts) < 2 {
		return ""
	}
	return parts[1]
}

// uleb decodes an unsigned LEB128 starting at off and returns the value and the
// offset just past it.
func uleb(b []byte, off int) (uint32, int, error) {
	var v uint64
	var shift uint
	for {
		if off >= len(b) {
			return 0, off, fmt.Errorf("unexpected end of covdata at offset %d", off)
		}
		c := b[off]
		off++
		v |= uint64(c&0x7f) << shift
		if c&0x80 == 0 {
			break
		}
		shift += 7
		if shift > 63 {
			return 0, off, fmt.Errorf("overflow in covdata uleb128 at offset %d", off)
		}
	}
	return uint32(v), off, nil
}

// readStringTable decodes an internal/coverage string table at the start of b:
// a uleb128 count followed by that many uleb128-length-prefixed strings.
func readStringTable(b []byte) ([]string, error) {
	n, off, err := uleb(b, 0)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, n)
	for i := uint32(0); i < n; i++ {
		l, o, err := uleb(b, off)
		if err != nil {
			return nil, err
		}
		off = o
		if off+int(l) > len(b) {
			return nil, fmt.Errorf("string table entry %d runs past its section", i)
		}
		out = append(out, string(b[off:off+int(l)]))
		off += int(l)
	}
	return out, nil
}

func strAt(tab []string, i uint32) string {
	if int(i) < len(tab) {
		return tab[i]
	}
	return fmt.Sprintf("<bad string index %d>", i)
}

// parseMetaFile reads a covmeta file into a metaData value.
func parseMetaFile(path string) (*metaData, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if len(b) < metaFileHeaderSize {
		return nil, fmt.Errorf("%s: shorter than a meta-data header", path)
	}
	if [4]byte{b[0], b[1], b[2], b[3]} != metaMagic {
		return nil, fmt.Errorf("%s: not a coverage meta-data file", path)
	}
	entries := binary.LittleEndian.Uint64(b[16:])
	md := &metaData{hash: metaHashOfName(filepath.Base(path)), byPkg: map[uint32]*packageMeta{}}
	for id := uint64(0); id < entries; id++ {
		offAt := metaFileHeaderSize + int(id)*8
		lenAt := metaFileHeaderSize + int(entries)*8 + int(id)*8
		if lenAt+8 > len(b) {
			return nil, fmt.Errorf("%s: package table runs past the file", path)
		}
		off := binary.LittleEndian.Uint64(b[offAt:])
		ln := binary.LittleEndian.Uint64(b[lenAt:])
		if off+ln > uint64(len(b)) {
			return nil, fmt.Errorf("%s: package %d runs past the file", path, id)
		}
		pkg, err := parsePackageBlob(b[off : off+ln])
		if err != nil {
			return nil, fmt.Errorf("%s: package %d: %w", path, id, err)
		}
		md.pkgs = append(md.pkgs, pkg)
	}
	for id := range md.pkgs {
		md.byPkg[uint32(id)] = &md.pkgs[id]
	}
	return md, nil
}

// parsePackageBlob decodes one package's meta-data blob.
func parsePackageBlob(b []byte) (packageMeta, error) {
	if len(b) < metaSymbolHeaderSize {
		return packageMeta{}, fmt.Errorf("shorter than a package header")
	}
	pkgPath := binary.LittleEndian.Uint32(b[8:])
	numFuncs := binary.LittleEndian.Uint32(b[40:])
	stabAt := metaSymbolHeaderSize + int(numFuncs)*4
	if stabAt > len(b) {
		return packageMeta{}, fmt.Errorf("function table runs past the blob")
	}
	tab, err := readStringTable(b[stabAt:])
	if err != nil {
		return packageMeta{}, fmt.Errorf("string table: %w", err)
	}
	pkg := packageMeta{path: strAt(tab, pkgPath), funcs: make([]funcMeta, 0, numFuncs)}
	for f := uint32(0); f < numFuncs; f++ {
		foff := binary.LittleEndian.Uint32(b[metaSymbolHeaderSize+int(f)*4:])
		if int(foff) >= len(b) {
			return packageMeta{}, fmt.Errorf("function %d offset runs past the blob", f)
		}
		units, o, err := uleb(b, int(foff))
		if err != nil {
			return packageMeta{}, err
		}
		nameIdx, o, err := uleb(b, o)
		if err != nil {
			return packageMeta{}, err
		}
		fileIdx, _, err := uleb(b, o)
		if err != nil {
			return packageMeta{}, err
		}
		pkg.funcs = append(pkg.funcs, funcMeta{
			name:    strAt(tab, nameIdx),
			srcfile: strAt(tab, fileIdx),
			units:   int(units),
		})
	}
	return pkg, nil
}

// parseCounterFile reads a covcounters file into a counterData value.
func parseCounterFile(path string) (*counterData, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if len(b) < counterFileHeaderSize+counterFileFooterSize {
		return nil, fmt.Errorf("%s: shorter than a counter-data file", path)
	}
	if [4]byte{b[0], b[1], b[2], b[3]} != counterMagic {
		return nil, fmt.Errorf("%s: not a coverage counter-data file", path)
	}
	if [4]byte{b[len(b)-counterFileFooterSize], b[len(b)-counterFileFooterSize+1], b[len(b)-counterFileFooterSize+2], b[len(b)-counterFileFooterSize+3]} != counterMagic {
		return nil, fmt.Errorf("%s: no counter-data footer", path)
	}
	numSegs := binary.LittleEndian.Uint32(b[len(b)-counterFileFooterSize+8:])
	cd := &counterData{path: path, hash: metaHashOfName(filepath.Base(path))}
	off := counterFileHeaderSize
	for seg := uint32(0); seg < numSegs; seg++ {
		if off+counterSegmentHdrSize > len(b) {
			return nil, fmt.Errorf("%s: segment %d header runs past the file", path, seg)
		}
		fcn := binary.LittleEndian.Uint64(b[off:])
		strtabLen := binary.LittleEndian.Uint32(b[off+8:])
		argsLen := binary.LittleEndian.Uint32(b[off+12:])
		off += counterSegmentHdrSize
		if off+int(strtabLen)+int(argsLen) > len(b) {
			return nil, fmt.Errorf("%s: segment %d preamble runs past the file", path, seg)
		}
		strtab := b[off : off+int(strtabLen)]
		off += int(strtabLen)
		argsb := b[off : off+int(argsLen)]
		off += int(argsLen)
		if pad := off % 4; pad != 0 {
			off += 4 - pad
		}
		if seg == 0 {
			cd.readArgs(strtab, argsb)
		}
		for i := uint64(0); i < fcn; i++ {
			nc, o, err := uleb(b, off)
			if err != nil {
				return nil, fmt.Errorf("%s: segment %d: %w", path, seg, err)
			}
			pk, o, err := uleb(b, o)
			if err != nil {
				return nil, fmt.Errorf("%s: segment %d: %w", path, seg, err)
			}
			fn, o, err := uleb(b, o)
			if err != nil {
				return nil, fmt.Errorf("%s: segment %d: %w", path, seg, err)
			}
			off = o
			for c := uint32(0); c < nc; c++ {
				_, no, err := uleb(b, off)
				if err != nil {
					return nil, fmt.Errorf("%s: segment %d: %w", path, seg, err)
				}
				off = no
			}
			cd.entries = append(cd.entries, counterEntry{pkg: pk, fn: fn, nc: nc})
		}
		off += counterFileFooterSize // each segment ends with its own footer
	}
	return cd, nil
}

// readArgs decodes a counter segment's args table into the program arguments
// and GOOS/GOARCH that identify which binary and command wrote the file. It
// ignores anything it cannot decode, because the args are only for the error
// message.
func (c *counterData) readArgs(strtab, argsb []byte) {
	tab, err := readStringTable(strtab)
	if err != nil {
		return
	}
	nents, off, err := uleb(argsb, 0)
	if err != nil {
		return
	}
	kv := map[string]string{}
	for i := uint32(0); i < nents; i++ {
		ki, o, err := uleb(argsb, off)
		if err != nil {
			return
		}
		vi, o2, err := uleb(argsb, o)
		if err != nil {
			return
		}
		off = o2
		kv[strAt(tab, ki)] = strAt(tab, vi)
	}
	c.goos, c.goarch = kv["GOOS"], kv["GOARCH"]
	for i := 0; ; i++ {
		a, ok := kv[fmt.Sprintf("argv%d", i)]
		if !ok {
			break
		}
		c.argv = append(c.argv, a)
	}
}

// explainCounterConflict reads the covdata files beneath inputs and returns a
// precise error for the first counter entry whose count disagrees with the
// meta-data it names, or nil when they agree. It never modifies or drops
// records: it only reports.
func explainCounterConflict(inputs []string) error {
	metaPaths, counterPaths, err := covdataFiles(inputs)
	if err != nil {
		return nil // fall back to covdata's own message
	}
	metas := map[string]*metaData{}
	for _, p := range metaPaths {
		md, err := parseMetaFile(p)
		if err != nil || md.hash == "" {
			continue
		}
		if _, ok := metas[md.hash]; !ok {
			metas[md.hash] = md
		}
	}
	seen := map[string]bool{}
	var conflicts []string
	for _, p := range counterPaths {
		cd, err := parseCounterFile(p)
		if err != nil {
			continue
		}
		md := metas[cd.hash]
		if md == nil {
			continue
		}
		for _, e := range cd.entries {
			pkg := md.pkg(e.pkg)
			if pkg == nil || int(e.fn) >= len(pkg.funcs) {
				continue
			}
			f := pkg.funcs[e.fn]
			if uint32(f.units) == e.nc {
				continue
			}
			line := fmt.Sprintf(
				"meta-data %s: %s.%s (%s) has %d counters in the meta-data but %d in %s (GOOS=%s GOARCH=%s program %v)",
				cd.hash, pkg.path, f.name, f.srcfile, f.units, e.nc, p, cd.goos, cd.goarch, cd.argv)
			if seen[line] {
				continue
			}
			seen[line] = true
			conflicts = append(conflicts, line)
		}
	}
	if len(conflicts) == 0 {
		return nil
	}
	sort.Strings(conflicts)
	const max = 10
	if len(conflicts) > max {
		conflicts = append(conflicts[:max], fmt.Sprintf("... and %d more", len(conflicts)-max))
	}
	return fmt.Errorf("coverage counter files disagree with the meta-data they name, which a concurrent write that reused a counter file's pid and nanosecond leaves behind; regenerate the coverage data for that run:\n\t%s",
		strings.Join(conflicts, "\n\t"))
}
