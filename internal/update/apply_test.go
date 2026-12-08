package update

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"testing/iotest"
)

// TestStageCommitReplacesBinary checks that Stage leaves the target untouched
// and Commit replaces it with the release binary, preserving its mode and
// owner.
func TestStageCommitReplacesBinary(t *testing.T) {
	const version = "0.2.0"
	original := []byte("original binary")
	target, before := newTarget(t, original, 0o750)

	archive := releaseArchive(t, version)
	checksums := checksumsFor([]byte("another platform"), "peers_0.2.0_darwin_arm64.tar.gz") +
		checksumsFor(archive, testArchiveName(version))
	srv := newApplyServer(t, version, writeBytes(archive), checksums)

	staged, err := Stage(context.Background(), testStageOptions(srv, target, version))
	if err != nil {
		t.Fatalf("Stage() error = %v", err)
	}
	assertUnchanged(t, target, original, before)
	if names := stagedFiles(t, filepath.Dir(target)); len(names) != 1 {
		t.Fatalf("staged files after Stage() = %v, want one beside the target", names)
	}

	if err := staged.Commit(); err != nil {
		t.Fatalf("Commit() error = %v", err)
	}

	got, err := os.ReadFile(target)
	if err != nil {
		t.Fatalf("reading the replaced binary: %v", err)
	}
	if !bytes.Equal(got, versionScript(version)) {
		t.Errorf("target content = %q, want the staged binary", got)
	}
	info, err := os.Stat(target)
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	if info.Mode().Perm() != before.Mode().Perm() {
		t.Errorf("target mode = %v, want the original %v", info.Mode().Perm(), before.Mode().Perm())
	}
	assertSameOwner(t, target, before)
	if names := stagedFiles(t, filepath.Dir(target)); len(names) != 0 {
		t.Errorf("staged files left after Commit() = %v, want none", names)
	}
}

// TestStageThenDiscardLeavesTargetUnchanged checks that discarding a staged
// release leaves the target as it was and removes the staged file.
func TestStageThenDiscardLeavesTargetUnchanged(t *testing.T) {
	const version = "0.2.0"
	original := []byte("original binary")
	target, before := newTarget(t, original, 0o750)

	archive := releaseArchive(t, version)
	srv := newApplyServer(t, version, writeBytes(archive), checksumsFor(archive, testArchiveName(version)))

	staged, err := Stage(context.Background(), testStageOptions(srv, target, version))
	if err != nil {
		t.Fatalf("Stage() error = %v", err)
	}
	staged.Discard()

	assertUnchanged(t, target, original, before)
	if names := stagedFiles(t, filepath.Dir(target)); len(names) != 0 {
		t.Errorf("staged files left after Discard() = %v, want none", names)
	}
}

// TestDiscardIsSafeAfterCommitAndTwice checks that Discard leaves a committed
// target in place and can be called more than once.
func TestDiscardIsSafeAfterCommitAndTwice(t *testing.T) {
	const version = "0.2.0"
	original := []byte("original binary")
	target, _ := newTarget(t, original, 0o750)

	archive := releaseArchive(t, version)
	srv := newApplyServer(t, version, writeBytes(archive), checksumsFor(archive, testArchiveName(version)))

	staged, err := Stage(context.Background(), testStageOptions(srv, target, version))
	if err != nil {
		t.Fatalf("Stage() error = %v", err)
	}
	if err := staged.Commit(); err != nil {
		t.Fatalf("Commit() error = %v", err)
	}
	staged.Discard()
	staged.Discard()

	got, err := os.ReadFile(target)
	if err != nil {
		t.Fatalf("reading the replaced binary: %v", err)
	}
	if !bytes.Equal(got, versionScript(version)) {
		t.Errorf("target content = %q, want the staged binary", got)
	}
	if names := stagedFiles(t, filepath.Dir(target)); len(names) != 0 {
		t.Errorf("staged files left after Commit() and Discard() = %v, want none", names)
	}
}

// TestStageFailureLeavesTargetUnchanged checks that every bad archive or
// checksum leaves the target unchanged and leaves no staged file.
func TestStageFailureLeavesTargetUnchanged(t *testing.T) {
	const version = "0.2.0"
	original := []byte("original binary")

	good := releaseArchive(t, version)
	corrupt := []byte("this is not a gzip archive")
	traversal := releaseArchive(t, version, tarEntry{name: "../escape", body: []byte("x")})
	symlink := tarGz(t,
		tarEntry{name: binaryName, body: versionScript(version), mode: 0o755},
		tarEntry{name: "peers-link", typeflag: tar.TypeSymlink, linkname: binaryName})
	hardlink := tarGz(t,
		tarEntry{name: binaryName, body: versionScript(version), mode: 0o755},
		tarEntry{name: "peers-link", typeflag: tar.TypeLink, linkname: binaryName})
	duplicateBinary := tarGz(t,
		tarEntry{name: binaryName, body: versionScript(version), mode: 0o755},
		tarEntry{name: binaryName, body: versionScript(version), mode: 0o755})
	wrongName := tarGz(t, tarEntry{name: "peers-other", body: versionScript(version), mode: 0o755})
	wrongVersion := releaseArchive(t, "9.9.9")

	tests := []struct {
		name         string
		writeArchive func(http.ResponseWriter) error
		checksums    string
		errContains  string
	}{
		{"checksum mismatch", writeBytes(good), checksumsFor([]byte("another archive"), testArchiveName(version)), "checksum"},
		{"corrupt archive", writeBytes(corrupt), checksumsFor(corrupt, testArchiveName(version)), "archive"},
		{"path traversal", writeBytes(traversal), checksumsFor(traversal, testArchiveName(version)), "unsafe path"},
		{"symbolic link", writeBytes(symlink), checksumsFor(symlink, testArchiveName(version)), "link"},
		{"hard link", writeBytes(hardlink), checksumsFor(hardlink, testArchiveName(version)), "link"},
		{"duplicate binary", writeBytes(duplicateBinary), checksumsFor(duplicateBinary, testArchiveName(version)), "more than one"},
		{"wrong package name", writeBytes(wrongName), checksumsFor(wrongName, testArchiveName(version)), "no peers"},
		{"wrong binary version", writeBytes(wrongVersion), checksumsFor(wrongVersion, testArchiveName(version)), "reported"},
		{"duplicate checksum", writeBytes(good), checksumsFor(good, testArchiveName(version)) + checksumsFor(good, testArchiveName(version)), "more than once"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			target, before := newTarget(t, original, 0o750)
			srv := newApplyServer(t, version, tc.writeArchive, tc.checksums)

			_, err := Stage(context.Background(), testStageOptions(srv, target, version))
			if err == nil {
				t.Fatal("Stage() = nil, want an error")
			}
			if !strings.Contains(err.Error(), tc.errContains) {
				t.Errorf("Stage() error = %v, want it to contain %q", err, tc.errContains)
			}
			assertUnchanged(t, target, original, before)
			assertNoStagedFile(t, filepath.Dir(target))
		})
	}
}

// TestStageRejectsOversizedDownload checks that a download above the size limit
// is refused and the target is unchanged.
func TestStageRejectsOversizedDownload(t *testing.T) {
	const version = "0.2.0"
	original := []byte("original binary")
	target, before := newTarget(t, original, 0o750)

	oversized := func(w http.ResponseWriter) error {
		w.Header().Set("Content-Length", strconv.FormatInt(maxDownloadSize+1, 10))
		_, err := io.CopyN(w, zeroReader{}, maxDownloadSize+1)
		return err
	}
	srv := newApplyServer(t, version, oversized, "")

	_, err := Stage(context.Background(), testStageOptions(srv, target, version))
	if err == nil {
		t.Fatal("Stage() = nil, want an error")
	}
	if !strings.Contains(err.Error(), "limit") {
		t.Errorf("Stage() error = %v, want a size-limit error", err)
	}
	assertUnchanged(t, target, original, before)
}

// TestStageRejectsOversizedExtraction checks that an extracted binary above the
// size limit is refused and the target is unchanged.
func TestStageRejectsOversizedExtraction(t *testing.T) {
	const version = "0.2.0"
	original := []byte("original binary")
	target, before := newTarget(t, original, 0o750)

	archive := oversizedBinaryArchive(t)
	srv := newApplyServer(t, version, writeBytes(archive), checksumsFor(archive, testArchiveName(version)))

	_, err := Stage(context.Background(), testStageOptions(srv, target, version))
	if err == nil {
		t.Fatal("Stage() = nil, want an error")
	}
	if !strings.Contains(err.Error(), "limit") {
		t.Errorf("Stage() error = %v, want a size-limit error", err)
	}
	assertUnchanged(t, target, original, before)
}

// TestStageRejectsOversizedChecksums checks that a checksums file above the size
// limit is refused and the target is unchanged.
func TestStageRejectsOversizedChecksums(t *testing.T) {
	const version = "0.2.0"
	original := []byte("original binary")
	target, before := newTarget(t, original, 0o750)

	oversized := func(w http.ResponseWriter) error {
		_, err := w.Write(bytes.Repeat([]byte{'x'}, int(maxChecksumsSize)+1))
		return err
	}
	srv := newFakeReleaseServer(t, fakeRelease{
		version:        version,
		tagName:        "v" + version,
		writeArchive:   writeBytes(releaseArchive(t, version)),
		writeChecksums: oversized,
	})

	_, err := Stage(context.Background(), testStageOptions(srv, target, version))
	if err == nil {
		t.Fatal("Stage() = nil, want an error")
	}
	want := fmt.Sprintf("download %s/download/checksums exceeds the %d-byte limit", srv.URL, maxChecksumsSize)
	if !strings.Contains(err.Error(), want) {
		t.Errorf("Stage() error = %v, want it to contain %q", err, want)
	}
	assertUnchanged(t, target, original, before)
}

// TestExpectedChecksumAcceptsAFullLine checks that a checksums line of exactly
// maxChecksumsLineSize bytes is accepted.
func TestExpectedChecksumAcceptsAFullLine(t *testing.T) {
	const version = "0.2.0"
	name := testArchiveName(version)
	sum := strings.Repeat("a", 2*sha256.Size) // 64 hex digits decode to 32 bytes of 0xaa
	line := sum + "  " + name
	line += strings.Repeat(" ", maxChecksumsLineSize-len(line))
	if len(line) != maxChecksumsLineSize {
		t.Fatalf("the test line is %d bytes, want exactly %d", len(line), maxChecksumsLineSize)
	}

	got, err := expectedChecksum([]byte(line+"\n"), name)
	if err != nil {
		t.Fatalf("expectedChecksum() error = %v, want a full-length line to be accepted", err)
	}
	want := bytes.Repeat([]byte{0xaa}, sha256.Size)
	if !bytes.Equal(got, want) {
		t.Errorf("expectedChecksum() = %x, want %x", got, want)
	}
}

// TestExpectedChecksumRejectsOverlongLine checks that a checksums line above
// maxChecksumsLineSize bytes is refused.
func TestExpectedChecksumRejectsOverlongLine(t *testing.T) {
	line := strings.Repeat("x", maxChecksumsLineSize+1)

	_, err := expectedChecksum([]byte(line+"\n"), testArchiveName("0.2.0"))
	if err == nil {
		t.Fatal("expectedChecksum() = nil, want an error")
	}
	want := fmt.Sprintf("%s has a line longer than the %d-byte limit", checksumsAsset, maxChecksumsLineSize)
	if err.Error() != want {
		t.Errorf("expectedChecksum() error = %q, want %q", err, want)
	}
}

// TestStageRejectsReleaseMetadata checks that a wrong tag, a draft or a
// prerelease is refused and the target is unchanged.
func TestStageRejectsReleaseMetadata(t *testing.T) {
	const version = "0.2.0"
	original := []byte("original binary")
	archive := releaseArchive(t, version)
	checksums := checksumsFor(archive, testArchiveName(version))

	tests := []struct {
		name        string
		tagName     string
		draft       bool
		prerelease  bool
		errContains string
	}{
		{"tag mismatch", "v9.9.9", false, false, "tag"},
		{"draft", "v0.2.0", true, false, "draft"},
		{"prerelease", "v0.2.0", false, true, "prerelease"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			target, before := newTarget(t, original, 0o750)
			srv := newFakeReleaseServer(t, fakeRelease{
				version:        version,
				tagName:        tc.tagName,
				draft:          tc.draft,
				prerelease:     tc.prerelease,
				writeArchive:   writeBytes(archive),
				writeChecksums: writeBytes([]byte(checksums)),
			})

			_, err := Stage(context.Background(), testStageOptions(srv, target, version))
			if err == nil {
				t.Fatal("Stage() = nil, want an error")
			}
			if !strings.Contains(err.Error(), tc.errContains) {
				t.Errorf("Stage() error = %v, want it to contain %q", err, tc.errContains)
			}
			assertUnchanged(t, target, original, before)
			assertNoStagedFile(t, filepath.Dir(target))
		})
	}
}

// TestStageRejectsNonReleaseVersion checks that a non-release version is refused
// and the target stays unchanged.
func TestStageRejectsNonReleaseVersion(t *testing.T) {
	for _, version := range []string{"0.2.0-rc.1", "dev", "0.1", "0.2.0+build.7"} {
		t.Run(version, func(t *testing.T) {
			original := []byte("original binary")
			target, before := newTarget(t, original, 0o750)

			_, err := Stage(context.Background(), StageOptions{
				Client:  noNetworkClient(t),
				Target:  target,
				Version: version,
				GOOS:    "linux",
				GOARCH:  "amd64",
			})
			if err == nil {
				t.Fatal("Stage() = nil, want an error")
			}
			assertUnchanged(t, target, original, before)
		})
	}
}

// TestStageRejectsSymlinkTarget checks that a symbolic-link target is refused
// and the file it points at is unchanged.
func TestStageRejectsSymlinkTarget(t *testing.T) {
	original := []byte("original binary")
	dir := t.TempDir()
	real := filepath.Join(dir, "real-peers")
	if err := os.WriteFile(real, original, 0o755); err != nil {
		t.Fatalf("writing the real binary: %v", err)
	}
	link := filepath.Join(dir, binaryName)
	if err := os.Symlink(real, link); err != nil {
		t.Fatalf("creating the target symlink: %v", err)
	}

	_, err := Stage(context.Background(), StageOptions{
		Client:  noNetworkClient(t),
		Target:  link,
		Version: "0.2.0",
		GOOS:    "linux",
		GOARCH:  "amd64",
	})
	if err == nil {
		t.Fatal("Stage() = nil, want an error")
	}
	if !strings.Contains(err.Error(), "symbolic link") {
		t.Errorf("Stage() error = %v, want it to mention a symbolic link", err)
	}
	got, err := os.ReadFile(real)
	if err != nil {
		t.Fatalf("reading the real binary: %v", err)
	}
	if !bytes.Equal(got, original) {
		t.Errorf("real binary changed: got %q, want %q", got, original)
	}
}

func oversizedBinaryArchive(t *testing.T) []byte {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	hdr := &tar.Header{Name: binaryName, Mode: 0o755, Size: maxDownloadSize + 1, Typeflag: tar.TypeReg}
	if err := tw.WriteHeader(hdr); err != nil {
		t.Fatalf("writing the archive header: %v", err)
	}
	if _, err := io.CopyN(tw, zeroReader{}, maxDownloadSize+1); err != nil {
		t.Fatalf("writing the oversized binary: %v", err)
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("closing the tar writer: %v", err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("closing the gzip writer: %v", err)
	}
	return buf.Bytes()
}

type tarEntry struct {
	name     string
	body     []byte
	mode     int64
	typeflag byte
	linkname string
}

func tarGz(t *testing.T, entries ...tarEntry) []byte {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	for _, entry := range entries {
		mode := entry.mode
		if mode == 0 {
			mode = 0o644
		}
		typeflag := entry.typeflag
		if typeflag == 0 {
			typeflag = tar.TypeReg
		}
		hdr := &tar.Header{Name: entry.name, Mode: mode, Typeflag: typeflag, Linkname: entry.linkname}
		if typeflag == tar.TypeReg {
			hdr.Size = int64(len(entry.body))
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatalf("writing the archive header: %v", err)
		}
		if hdr.Size > 0 {
			if _, err := tw.Write(entry.body); err != nil {
				t.Fatalf("writing the archive entry: %v", err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("closing the tar writer: %v", err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("closing the gzip writer: %v", err)
	}
	return buf.Bytes()
}

func versionScript(version string) []byte {
	return []byte("#!/bin/sh\necho \"peers " + version + "\"\n")
}

func releaseArchive(t *testing.T, scriptVersion string, extra ...tarEntry) []byte {
	t.Helper()
	entries := []tarEntry{
		{name: "README.md", body: []byte("readme\n")},
		{name: binaryName, body: versionScript(scriptVersion), mode: 0o755},
	}
	entries = append(entries, extra...)
	return tarGz(t, entries...)
}

func checksumsFor(archive []byte, name string) string {
	sum := sha256.Sum256(archive)
	return fmt.Sprintf("%x  %s\n", sum, name)
}

func testArchiveName(version string) string {
	return fmt.Sprintf("%s_%s_linux_amd64.tar.gz", binaryName, version)
}

func writeBytes(b []byte) func(http.ResponseWriter) error {
	return func(w http.ResponseWriter) error {
		_, err := w.Write(b)
		return err
	}
}

type fakeRelease struct {
	version        string
	tagName        string
	draft          bool
	prerelease     bool
	writeArchive   func(http.ResponseWriter) error
	writeChecksums func(http.ResponseWriter) error
}

func newApplyServer(t *testing.T, version string, writeArchive func(http.ResponseWriter) error, checksums string) *httptest.Server {
	t.Helper()
	return newFakeReleaseServer(t, fakeRelease{
		version:        version,
		tagName:        "v" + version,
		writeArchive:   writeArchive,
		writeChecksums: writeBytes([]byte(checksums)),
	})
}

// newFakeReleaseServer serves rel over TLS so the release build's https rule
// holds.
func newFakeReleaseServer(t *testing.T, rel fakeRelease) *httptest.Server {
	t.Helper()
	var srv *httptest.Server
	mux := http.NewServeMux()
	mux.HandleFunc("/repos/wangzw/peers/releases/tags/v"+rel.version, func(w http.ResponseWriter, _ *http.Request) {
		payload := map[string]any{
			"tag_name":   rel.tagName,
			"draft":      rel.draft,
			"prerelease": rel.prerelease,
			"html_url":   srv.URL + "/releases/" + rel.tagName,
			"assets": []map[string]string{
				{"name": testArchiveName(rel.version), "browser_download_url": srv.URL + "/download/archive"},
				{"name": checksumsAsset, "browser_download_url": srv.URL + "/download/checksums"},
			},
		}
		if err := json.NewEncoder(w).Encode(payload); err != nil {
			t.Errorf("encoding the fake release: %v", err)
		}
	})
	mux.HandleFunc("/download/archive", func(w http.ResponseWriter, _ *http.Request) {
		// A write error here usually means the client stopped reading because
		// of a size limit, which the test asserts on the Stage error instead.
		_ = rel.writeArchive(w)
	})
	mux.HandleFunc("/download/checksums", func(w http.ResponseWriter, _ *http.Request) {
		_ = rel.writeChecksums(w)
	})
	srv = httptest.NewTLSServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func testStageOptions(srv *httptest.Server, target, version string) StageOptions {
	return StageOptions{
		Target:  target,
		Version: version,
		API:     srv.URL,
		Client:  srv.Client(),
		GOOS:    "linux",
		GOARCH:  "amd64",
	}
}

func newTarget(t *testing.T, content []byte, mode os.FileMode) (string, os.FileInfo) {
	t.Helper()
	target := filepath.Join(t.TempDir(), binaryName)
	if err := os.WriteFile(target, content, mode); err != nil {
		t.Fatalf("writing the target: %v", err)
	}
	// WriteFile applies the umask, so set the mode explicitly.
	if err := os.Chmod(target, mode); err != nil {
		t.Fatalf("chmod the target: %v", err)
	}
	info, err := os.Stat(target)
	if err != nil {
		t.Fatalf("stat the target: %v", err)
	}
	return target, info
}

func assertUnchanged(t *testing.T, target string, want []byte, before os.FileInfo) {
	t.Helper()
	got, err := os.ReadFile(target)
	if err != nil {
		t.Fatalf("reading the target: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("target bytes changed: got %q, want %q", got, want)
	}
	info, err := os.Stat(target)
	if err != nil {
		t.Fatalf("stat the target: %v", err)
	}
	if info.Mode().Perm() != before.Mode().Perm() {
		t.Errorf("target mode changed: got %v, want %v", info.Mode().Perm(), before.Mode().Perm())
	}
	assertSameOwner(t, target, before)
}

// stagedFiles returns the names of the update's temporary files in dir.
func stagedFiles(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("reading the target directory: %v", err)
	}
	var names []string
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".peers-update-") {
			names = append(names, entry.Name())
		}
	}
	return names
}

func assertNoStagedFile(t *testing.T, dir string) {
	t.Helper()
	if names := stagedFiles(t, dir); len(names) != 0 {
		t.Errorf("staged files left behind: %v", names)
	}
}

type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

// roundTripFunc adapts a function to an http.RoundTripper.
type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

// noNetworkClient returns a client that fails the test if the release API is
// reached.
func noNetworkClient(t *testing.T) *http.Client {
	t.Helper()
	return &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		t.Error("Stage contacted the release API although the guard under test should stop earlier")
		return nil, errors.New("network access in a test")
	})}
}

// TestStageRejectsMissingTarget checks that an empty target path is refused
// before the release API is contacted.
func TestStageRejectsMissingTarget(t *testing.T) {
	_, err := Stage(context.Background(), StageOptions{
		Version: "0.2.0",
		Client:  noNetworkClient(t),
		GOOS:    "linux",
		GOARCH:  "amd64",
	})
	if err == nil {
		t.Fatal("Stage() = nil, want an error")
	}
	if want := "no target binary given"; err.Error() != want {
		t.Errorf("Stage() error = %q, want %q", err, want)
	}
}

// TestStageRequiresTheTargetPlatform checks that either missing platform field
// is refused.
func TestStageRequiresTheTargetPlatform(t *testing.T) {
	target, _ := newTarget(t, []byte("original binary"), 0o750)
	tests := []struct {
		name   string
		goos   string
		goarch string
	}{
		{"missing GOOS", "", "amd64"},
		{"missing GOARCH", "linux", ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Stage(context.Background(), StageOptions{
				Target:  target,
				Version: "0.2.0",
				Client:  noNetworkClient(t),
				GOOS:    tc.goos,
				GOARCH:  tc.goarch,
			})
			if err == nil {
				t.Fatal("Stage() = nil, want an error")
			}
			if !strings.Contains(err.Error(), "GOOS and GOARCH are required") {
				t.Errorf("Stage() error = %v, want it to name the missing platform", err)
			}
		})
	}
}

// TestStageReportsAnUnreadableTarget checks that a target path whose status
// cannot be read is reported instead of treated as a replacement.
func TestStageReportsAnUnreadableTarget(t *testing.T) {
	target := filepath.Join(t.TempDir(), "absent")

	_, err := Stage(context.Background(), StageOptions{
		Target:  target,
		Version: "0.2.0",
		Client:  noNetworkClient(t),
		GOOS:    "linux",
		GOARCH:  "amd64",
	})
	if err == nil {
		t.Fatal("Stage() = nil, want an error")
	}
	for _, want := range []string{"cannot inspect", target} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("Stage() error = %v, want it to contain %q", err, want)
		}
	}
}

// TestStageRejectsANonRegularTarget checks that a directory is refused as the
// replacement target.
func TestStageRejectsANonRegularTarget(t *testing.T) {
	dir := t.TempDir()

	_, err := Stage(context.Background(), StageOptions{
		Target:  dir,
		Version: "0.2.0",
		Client:  noNetworkClient(t),
		GOOS:    "linux",
		GOARCH:  "amd64",
	})
	if err == nil {
		t.Fatal("Stage() = nil, want an error")
	}
	for _, want := range []string{"not a regular file", dir} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("Stage() error = %v, want it to contain %q", err, want)
		}
	}
}

// TestStageReportsAReleaseRequestFailure checks that a failing release endpoint
// is reported with its status before any asset is fetched.
func TestStageReportsAReleaseRequestFailure(t *testing.T) {
	const version = "0.2.0"
	original := []byte("original binary")
	target, before := newTarget(t, original, 0o750)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "missing", http.StatusNotFound)
	}))
	t.Cleanup(srv.Close)

	_, err := Stage(context.Background(), testStageOptions(srv, target, version))
	if err == nil {
		t.Fatal("Stage() = nil, want an error")
	}
	for _, want := range []string{"requesting", "404 Not Found"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("Stage() error = %v, want it to contain %q", err, want)
		}
	}
	assertUnchanged(t, target, original, before)
}

// TestStageRejectsAReleaseWithoutTheArchive checks the error for a release that
// does not list the platform archive.
func TestStageRejectsAReleaseWithoutTheArchive(t *testing.T) {
	const version = "0.2.0"
	original := []byte("original binary")
	target, before := newTarget(t, original, 0o750)

	srv := newReleaseAssetsServer(t, version, func(base string) []map[string]string {
		return []map[string]string{
			{"name": checksumsAsset, "browser_download_url": base + "/download/checksums"},
		}
	})

	_, err := Stage(context.Background(), testStageOptions(srv, target, version))
	if err == nil {
		t.Fatal("Stage() = nil, want an error")
	}
	if want := testArchiveName(version); !strings.Contains(err.Error(), want) {
		t.Errorf("Stage() error = %v, want it to name the missing archive %q", err, want)
	}
	assertUnchanged(t, target, original, before)
}

// TestStageRejectsAReleaseWithoutTheChecksums checks the error for a release
// that does not list checksums.txt.
func TestStageRejectsAReleaseWithoutTheChecksums(t *testing.T) {
	const version = "0.2.0"
	original := []byte("original binary")
	target, before := newTarget(t, original, 0o750)

	srv := newReleaseAssetsServer(t, version, func(base string) []map[string]string {
		return []map[string]string{
			{"name": testArchiveName(version), "browser_download_url": base + "/download/archive"},
		}
	})

	_, err := Stage(context.Background(), testStageOptions(srv, target, version))
	if err == nil {
		t.Fatal("Stage() = nil, want an error")
	}
	if !strings.Contains(err.Error(), checksumsAsset) {
		t.Errorf("Stage() error = %v, want it to name %q", err, checksumsAsset)
	}
	assertUnchanged(t, target, original, before)
}

// TestStageRejectsAnHTTPChecksumsURL checks that an https archive does not
// excuse a plain HTTP checksums URL.
func TestStageRejectsAnHTTPChecksumsURL(t *testing.T) {
	const version = "0.2.0"
	original := []byte("original binary")
	target, before := newTarget(t, original, 0o750)

	srv := newReleaseAssetsServer(t, version, func(base string) []map[string]string {
		return []map[string]string{
			{"name": testArchiveName(version), "browser_download_url": base + "/download/archive"},
			{"name": checksumsAsset, "browser_download_url": strings.Replace(base, "https://", "http://", 1) + "/download/checksums"},
		}
	})

	_, err := Stage(context.Background(), testStageOptions(srv, target, version))
	if err == nil {
		t.Fatal("Stage() = nil, want an error")
	}
	for _, want := range []string{"downloads must use https", "/download/checksums"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("Stage() error = %v, want it to contain %q", err, want)
		}
	}
	assertUnchanged(t, target, original, before)
}

// TestStageRejectsABinaryThatFailsTheVersionRun checks that a staged binary
// which cannot run its --version check is reported with its stderr.
func TestStageRejectsABinaryThatFailsTheVersionRun(t *testing.T) {
	const version = "0.2.0"
	original := []byte("original binary")
	target, before := newTarget(t, original, 0o750)

	script := []byte("#!/bin/sh\necho 'cannot start' >&2\nexit 7\n")
	archive := tarGz(t, tarEntry{name: binaryName, body: script, mode: 0o755})
	srv := newApplyServer(t, version, writeBytes(archive), checksumsFor(archive, testArchiveName(version)))

	_, err := Stage(context.Background(), testStageOptions(srv, target, version))
	if err == nil {
		t.Fatal("Stage() = nil, want an error")
	}
	for _, want := range []string{"cannot run the downloaded binary", "cannot start"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("Stage() error = %v, want it to contain %q", err, want)
		}
	}
	assertUnchanged(t, target, original, before)
}

// TestReadAtMostPropagatesAReadFailure checks that a failing reader's error is
// returned rather than reported as a size violation.
func TestReadAtMostPropagatesAReadFailure(t *testing.T) {
	cause := errors.New("read failed")

	_, err := readAtMost(iotest.ErrReader(cause), 16)
	if !errors.Is(err, cause) {
		t.Fatalf("readAtMost() error = %v, want the reader's error", err)
	}
}

// TestDownloadReportsABodyReadFailure checks that a download whose body stops
// early returns the read error with the asset URL.
func TestDownloadReportsABodyReadFailure(t *testing.T) {
	cause := errors.New("connection lost")
	client := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Status:     "200 OK",
			Header:     make(http.Header),
			Body:       io.NopCloser(iotest.ErrReader(cause)),
		}, nil
	})}

	_, err := download(context.Background(), client, "https://example.com/asset", maxDownloadSize)
	if !errors.Is(err, cause) {
		t.Fatalf("download() error = %v, want the body's read error", err)
	}
	if want := "cannot read https://example.com/asset"; !strings.Contains(err.Error(), want) {
		t.Errorf("download() error = %v, want it to contain %q", err, want)
	}
}

// TestExpectedChecksumSkipsLinesThatAreNotChecksumPairs checks that noise lines
// do not hide the archive's own entry.
func TestExpectedChecksumSkipsLinesThatAreNotChecksumPairs(t *testing.T) {
	const version = "0.2.0"
	name := testArchiveName(version)
	sum := strings.Repeat("a", 2*sha256.Size)
	checksums := "one field\nthree fields here\n" + sum + "  " + name + "\n"

	got, err := expectedChecksum([]byte(checksums), name)
	if err != nil {
		t.Fatalf("expectedChecksum() error = %v", err)
	}
	want := bytes.Repeat([]byte{0xaa}, sha256.Size)
	if !bytes.Equal(got, want) {
		t.Errorf("expectedChecksum() = %x, want %x", got, want)
	}
}

// TestExpectedChecksumRejectsAnInvalidSum checks both malformed hex and a sum
// of the wrong length.
func TestExpectedChecksumRejectsAnInvalidSum(t *testing.T) {
	name := testArchiveName("0.2.0")
	for _, sum := range []string{strings.Repeat("z", 2*sha256.Size), "abcd"} {
		_, err := expectedChecksum([]byte(sum+"  "+name+"\n"), name)
		if err == nil {
			t.Fatalf("expectedChecksum() = nil for sum %q, want an error", sum)
		}
		if !strings.Contains(err.Error(), "invalid checksum") {
			t.Errorf("expectedChecksum() error = %v, want an invalid-checksum error", err)
		}
	}
}

// TestExpectedChecksumRejectsAnArchiveItDoesNotList checks the error for a
// checksums.txt that names another archive only.
func TestExpectedChecksumRejectsAnArchiveItDoesNotList(t *testing.T) {
	name := testArchiveName("0.2.0")
	sum := strings.Repeat("a", 2*sha256.Size)

	_, err := expectedChecksum([]byte(sum+"  another_archive.tar.gz\n"), name)
	if err == nil {
		t.Fatal("expectedChecksum() = nil, want an error")
	}
	want := fmt.Sprintf("%s has no checksum for %s", checksumsAsset, name)
	if err.Error() != want {
		t.Errorf("expectedChecksum() error = %q, want %q", err, want)
	}
}

// TestExtractBinaryRejectsACorruptTAR checks that a valid gzip stream whose
// payload is not a tar stream is reported.
func TestExtractBinaryRejectsACorruptTAR(t *testing.T) {
	archive := gzipBytes(t, bytes.Repeat([]byte{0xff}, 512))

	_, err := extractBinary(archive)
	if err == nil {
		t.Fatal("extractBinary() = nil, want an error")
	}
	if !strings.Contains(err.Error(), "cannot read the release archive") {
		t.Errorf("extractBinary() error = %v, want it to report the unreadable archive", err)
	}
}

// TestExtractBinaryRejectsATruncatedEntry checks that an entry whose body stops
// early is reported rather than silently shortened.
func TestExtractBinaryRejectsATruncatedEntry(t *testing.T) {
	var raw bytes.Buffer
	tw := tar.NewWriter(&raw)
	hdr := &tar.Header{Name: binaryName, Mode: 0o755, Size: 1024, Typeflag: tar.TypeReg}
	if err := tw.WriteHeader(hdr); err != nil {
		t.Fatalf("writing the archive header: %v", err)
	}
	if _, err := tw.Write(make([]byte, 1024)); err != nil {
		t.Fatalf("writing the archive entry: %v", err)
	}
	archive := gzipBytes(t, raw.Bytes()[:512+4])

	_, err := extractBinary(archive)
	if err == nil {
		t.Fatal("extractBinary() = nil, want an error")
	}
	if want := fmt.Sprintf("cannot read %s from the release archive", binaryName); !strings.Contains(err.Error(), want) {
		t.Errorf("extractBinary() error = %v, want it to contain %q", err, want)
	}
}

// TestExtractBinaryRejectsAnAbsoluteEntryPath checks that an entry outside the
// archive root rejects the whole archive.
func TestExtractBinaryRejectsAnAbsoluteEntryPath(t *testing.T) {
	archive := tarGz(t, tarEntry{name: "/etc/passwd", body: []byte("x")})

	_, err := extractBinary(archive)
	if err == nil {
		t.Fatal("extractBinary() = nil, want an error")
	}
	if !strings.Contains(err.Error(), "unsafe path") {
		t.Errorf("extractBinary() error = %v, want it to report the unsafe path", err)
	}
}

// newReleaseAssetsServer serves release metadata for version whose assets are
// produced from the server's own base URL.
func newReleaseAssetsServer(t *testing.T, version string, assets func(base string) []map[string]string) *httptest.Server {
	t.Helper()
	var srv *httptest.Server
	mux := http.NewServeMux()
	mux.HandleFunc("/repos/wangzw/peers/releases/tags/v"+version, func(w http.ResponseWriter, _ *http.Request) {
		payload := map[string]any{"tag_name": "v" + version, "assets": assets(srv.URL)}
		if err := json.NewEncoder(w).Encode(payload); err != nil {
			t.Errorf("encoding the fake release: %v", err)
		}
	})
	srv = httptest.NewTLSServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

// gzipBytes compresses data with gzip.
func gzipBytes(t *testing.T, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	if _, err := gz.Write(data); err != nil {
		t.Fatalf("compressing the archive: %v", err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("closing the gzip writer: %v", err)
	}
	return buf.Bytes()
}
