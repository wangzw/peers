package main

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// member is one file written into a test archive.
type member struct {
	name string
	data string
}

func writeZip(t *testing.T, path string, members []member) {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for _, m := range members {
		w, err := zw.Create(m.name)
		if err != nil {
			t.Fatalf("creating %s: %v", m.name, err)
		}
		if _, err := w.Write([]byte(m.data)); err != nil {
			t.Fatalf("writing %s: %v", m.name, err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("closing the zip writer: %v", err)
	}
	writeBytes(t, path, buf.Bytes())
}

func writeTarGz(t *testing.T, path string, members []member) {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	for _, m := range members {
		hdr := &tar.Header{Name: m.name, Mode: 0o644, Size: int64(len(m.data)), Typeflag: tar.TypeReg}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatalf("writing the header for %s: %v", m.name, err)
		}
		if _, err := tw.Write([]byte(m.data)); err != nil {
			t.Fatalf("writing %s: %v", m.name, err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("closing the tar writer: %v", err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("closing the gzip writer: %v", err)
	}
	writeBytes(t, path, buf.Bytes())
}

func writeBytes(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatalf("writing %s: %v", path, err)
	}
}

func runCheck(t *testing.T, args ...string) (int, string) {
	t.Helper()
	var stderr bytes.Buffer
	exit := run(args, &stderr)
	return exit, stderr.String()
}

// TestRunAcceptsCleanArchives checks that a wheel, a .tar.gz and a .tgz whose
// regular members do not contain the test hook pass.
func TestRunAcceptsCleanArchives(t *testing.T) {
	dir := t.TempDir()
	clean := []member{
		{name: "peers/__init__.py", data: "version = '1.2.3'\n"},
		{name: "peers/_version.py", data: "__version__ = '1.2.3'\n"},
	}
	files := map[string]func(t *testing.T, path string){
		"peers_sdk-1.2.3-py3-none-any.whl": func(t *testing.T, path string) { writeZip(t, path, clean) },
		"peers_sdk-1.2.3.tar.gz":           func(t *testing.T, path string) { writeTarGz(t, path, clean) },
		"wangzw85-peers-1.2.3.tgz":         func(t *testing.T, path string) { writeTarGz(t, path, clean) },
	}
	for name, write := range files {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(dir, name)
			write(t, path)
			if exit, stderr := runCheck(t, path); exit != 0 {
				t.Fatalf("run() = %d, want 0 (stderr: %s)", exit, stderr)
			}
		})
	}
}

// TestRunReportsMembers checks that each archive form reports a member holding
// the test hook, naming the file and the member, and that the hook in a member
// name alone does not count.
func TestRunReportsMembers(t *testing.T) {
	tests := []struct {
		name   string
		file   string
		write  func(t *testing.T, path string)
		member string
	}{
		{
			name: "wheel",
			file: "artifact.whl",
			write: func(t *testing.T, path string) {
				writeZip(t, path, []member{{name: "peers/_testing.py", data: "url = 'PEERS_TEST_BROKER'\n"}})
			},
			member: "peers/_testing.py",
		},
		{
			name: "source distribution",
			file: "artifact.tar.gz",
			write: func(t *testing.T, path string) {
				writeTarGz(t, path, []member{{name: "peers_sdk-1.2.3/tests/test_client.py", data: "PEERS_TEST_LOCAL_PROTOCOL_VERSION\n"}})
			},
			member: "peers_sdk-1.2.3/tests/test_client.py",
		},
		{
			name: "npm tarball",
			file: "artifact.tgz",
			write: func(t *testing.T, path string) {
				writeTarGz(t, path, []member{{name: "package/dist/testing.js", data: "PEERS_TEST_\n"}})
			},
			member: "package/dist/testing.js",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), tt.file)
			tt.write(t, path)
			exit, stderr := runCheck(t, path)
			if exit != 1 {
				t.Fatalf("run() = %d, want 1 (stderr: %s)", exit, stderr)
			}
			for _, want := range []string{path, tt.member} {
				if !strings.Contains(stderr, want) {
					t.Errorf("stderr %q does not contain %q", stderr, want)
				}
			}
		})
	}
}

// TestRunIgnoresHookInMemberName checks that a member whose name holds the test
// hook but whose contents do not passes.
func TestRunIgnoresHookInMemberName(t *testing.T) {
	path := filepath.Join(t.TempDir(), "artifact.whl")
	writeZip(t, path, []member{{name: "peers/PEERS_TEST_notes.txt", data: "clean\n"}})
	if exit, stderr := runCheck(t, path); exit != 0 {
		t.Fatalf("run() = %d, want 0 (stderr: %s)", exit, stderr)
	}
}

// TestRunReportsEveryFinding checks that every finding of several archive
// members is listed.
func TestRunReportsEveryFinding(t *testing.T) {
	dir := t.TempDir()
	wheel := filepath.Join(dir, "one.whl")
	writeZip(t, wheel, []member{
		{name: "peers/a.py", data: "PEERS_TEST_A"},
		{name: "peers/b.py", data: "PEERS_TEST_B"},
	})
	tarball := filepath.Join(dir, "two.tgz")
	writeTarGz(t, tarball, []member{{name: "package/c.js", data: "PEERS_TEST_C"}})

	exit, stderr := runCheck(t, wheel, tarball)
	if exit != 1 {
		t.Fatalf("run() = %d, want 1 (stderr: %s)", exit, stderr)
	}
	for _, want := range []string{
		wheel + ": peers/a.py",
		wheel + ": peers/b.py",
		tarball + ": package/c.js",
	} {
		if !strings.Contains(stderr, want) {
			t.Errorf("stderr %q does not contain %q", stderr, want)
		}
	}
	if lines := strings.Count(strings.TrimSpace(stderr), "\n"); lines != 2 {
		t.Errorf("stderr holds %d findings, want 3", lines+1)
	}
}

// TestRunRefusesBadArchives checks that an unknown extension, a truncated
// archive, an empty archive and a missing file exit 2.
func TestRunRefusesBadArchives(t *testing.T) {
	dir := t.TempDir()
	truncated := filepath.Join(dir, "truncated.tar.gz")
	writeTarGz(t, truncated, []member{{name: "peers/big.py", data: strings.Repeat("x", 4096)}})
	info, err := os.Stat(truncated)
	if err != nil {
		t.Fatalf("stat %s: %v", truncated, err)
	}
	if err := os.Truncate(truncated, info.Size()/2); err != nil {
		t.Fatalf("truncating %s: %v", truncated, err)
	}

	emptyTar := filepath.Join(dir, "empty.tar.gz")
	writeTarGz(t, emptyTar, nil)
	emptyZip := filepath.Join(dir, "empty.whl")
	writeZip(t, emptyZip, nil)
	emptyFile := filepath.Join(dir, "zero.tgz")
	writeBytes(t, emptyFile, nil)
	garbage := filepath.Join(dir, "garbage.whl")
	writeBytes(t, garbage, []byte("not an archive"))

	tests := []struct {
		name string
		path string
	}{
		{name: "unknown extension", path: filepath.Join(dir, "artifact.zip")},
		{name: "truncated", path: truncated},
		{name: "empty tar", path: emptyTar},
		{name: "empty zip", path: emptyZip},
		{name: "zero bytes", path: emptyFile},
		{name: "garbage", path: garbage},
		{name: "missing file", path: filepath.Join(dir, "missing.whl")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			exit, stderr := runCheck(t, tt.path)
			if exit != 2 {
				t.Fatalf("run() = %d, want 2 (stderr: %s)", exit, stderr)
			}
			if stderr == "" {
				t.Error("run() wrote no diagnostic to stderr, want one")
			}
		})
	}
}

// TestRunWithoutArguments checks that naming no archive is a usage error.
func TestRunWithoutArguments(t *testing.T) {
	exit, stderr := runCheck(t)
	if exit != 2 {
		t.Fatalf("run() = %d, want 2 (stderr: %s)", exit, stderr)
	}
	if stderr == "" {
		t.Error("run() wrote no diagnostic to stderr, want a usage line")
	}
}
