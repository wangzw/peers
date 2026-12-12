// Command check-sdk-artifacts checks the SDK packages a release publishes for
// test-only hooks. It opens each named wheel (a zip) or gzip-compressed tar (a
// source distribution or npm tarball), reads every regular member, and fails
// when the bytes PEERS_TEST_ occur in one. An unknown extension, an archive
// that cannot be read and an archive without a regular member are usage
// errors.
package main

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
)

// testHook is the byte sequence that no published SDK package may contain.
const testHook = "PEERS_TEST_"

func main() {
	os.Exit(run(os.Args[1:], os.Stderr))
}

// run is the testable entry point. It returns 0 when no member of any archive
// contains the test hook, 1 when a member does and lists one "<file>: <member>"
// line per finding, and 2 for a missing argument, an unknown extension, or an
// archive that cannot be read or holds no regular member.
func run(args []string, stderr io.Writer) int {
	if len(args) == 0 {
		writef(stderr, "usage: check-sdk-artifacts <file>...\n")
		return 2
	}
	var findings []string
	for _, path := range args {
		members, err := scan(path)
		if err != nil {
			writef(stderr, "check-sdk-artifacts: %s: %s\n", path, err)
			return 2
		}
		for _, member := range members {
			findings = append(findings, path+": "+member)
		}
	}
	for _, finding := range findings {
		writef(stderr, "check-sdk-artifacts: %s\n", finding)
	}
	if len(findings) > 0 {
		return 1
	}
	return 0
}

func scan(path string) ([]string, error) {
	switch {
	case strings.HasSuffix(path, ".whl"):
		return scanZip(path)
	case strings.HasSuffix(path, ".tar.gz"), strings.HasSuffix(path, ".tgz"):
		return scanTarGz(path)
	default:
		return nil, fmt.Errorf("unknown archive extension, want .whl, .tar.gz or .tgz")
	}
}

func scanZip(path string) ([]string, error) {
	r, err := zip.OpenReader(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = r.Close() }()

	var findings []string
	members := 0
	for _, f := range r.File {
		if f.FileInfo().IsDir() || !f.FileInfo().Mode().IsRegular() {
			continue
		}
		members++
		rc, err := f.Open()
		if err != nil {
			return nil, err
		}
		found, err := containsHook(rc)
		_ = rc.Close()
		if err != nil {
			return nil, fmt.Errorf("%s: %w", f.Name, err)
		}
		if found {
			findings = append(findings, f.Name)
		}
	}
	if members == 0 {
		return nil, errors.New("the archive holds no regular member")
	}
	return findings, nil
}

func scanTarGz(path string) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	gz, err := gzip.NewReader(f)
	if err != nil {
		return nil, err
	}
	defer func() { _ = gz.Close() }()

	var findings []string
	members := 0
	tr := tar.NewReader(gz)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		// 0 is the pre-POSIX type flag of a regular file.
		if hdr.Typeflag != tar.TypeReg && hdr.Typeflag != 0 {
			continue
		}
		members++
		found, err := containsHook(tr)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", hdr.Name, err)
		}
		if found {
			findings = append(findings, hdr.Name)
		}
	}
	if members == 0 {
		return nil, errors.New("the archive holds no regular member")
	}
	return findings, nil
}

func containsHook(r io.Reader) (bool, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return false, err
	}
	return bytes.Contains(data, []byte(testHook)), nil
}

// writef writes a diagnostic. A failed write leaves nothing better to report it
// to, so the error is deliberately dropped; the exit code still reports the
// failure that produced the diagnostic.
func writef(w io.Writer, format string, args ...any) {
	_, _ = fmt.Fprintf(w, format, args...)
}
