package update

import (
	"archive/tar"
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"
	"time"
)

const (
	maxDownloadSize int64 = 100 * 1024 * 1024

	maxChecksumsSize int64 = 64 * 1024

	maxChecksumsLineSize = 1024

	binaryName = "peers"

	precheckTimeout = 30 * time.Second
)

// ApplyOptions describes one release installation.
type ApplyOptions struct {
	Target       string       // the binary to replace, with symlinks already resolved
	Version      string       // the version to install, without the v prefix
	API          string       // the GitHub API base URL; empty means APIBase()
	Client       *http.Client // the HTTP client; nil means http.DefaultClient
	GOOS, GOARCH string       // target platform; both required, and Apply fails when either is empty
}

// StageOptions describes one release installation.
type StageOptions struct {
	Target       string       // the binary to replace, with symlinks already resolved
	Version      string       // the version to install, without the v prefix
	API          string       // the GitHub API base URL; empty means APIBase()
	Client       *http.Client // the HTTP client; nil means http.DefaultClient
	GOOS, GOARCH string       // target platform; both required, and Stage fails when either is empty
}

// Staged is a verified release binary staged beside its target, ready to be
// renamed into place.
type Staged struct {
	target string
	path   string
}

// Stage downloads the release archive for the target platform, verifies it
// against checksums.txt, checks that the new binary reports the expected
// version, and leaves it in a temporary file beside Target. Target is not
// changed until Commit, and Stage leaves no temporary file when it fails.
func Stage(ctx context.Context, o StageOptions) (*Staged, error) {
	version := strings.TrimPrefix(o.Version, "v")
	if !isReleaseVersion(version) {
		return nil, fmt.Errorf("version %q is not a formal release", o.Version)
	}
	if o.Target == "" {
		return nil, errors.New("no target binary given")
	}
	if o.GOOS == "" || o.GOARCH == "" {
		return nil, errors.New("GOOS and GOARCH are required")
	}

	info, err := os.Lstat(o.Target)
	if err != nil {
		return nil, fmt.Errorf("cannot inspect %s: %w", o.Target, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("target %s is a symbolic link", o.Target)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("target %s is not a regular file", o.Target)
	}

	archiveName := fmt.Sprintf("%s_%s_%s_%s.tar.gz", binaryName, version, o.GOOS, o.GOARCH)
	tag := "v" + version
	var release struct {
		TagName    string         `json:"tag_name"`
		Draft      bool           `json:"draft"`
		Prerelease bool           `json:"prerelease"`
		Assets     []releaseAsset `json:"assets"`
	}
	if err := getJSON(ctx, o.Client, releaseURL(o.API, "tags/"+tag), &release); err != nil {
		return nil, err
	}
	if release.Draft {
		return nil, fmt.Errorf("release %s is a draft", tag)
	}
	if release.Prerelease {
		return nil, fmt.Errorf("release %s is a prerelease", tag)
	}
	if release.TagName != tag {
		return nil, fmt.Errorf("release endpoint returned tag %q, want %q", release.TagName, tag)
	}
	archiveURL, checksumsURL := assetURLs(release.Assets, archiveName)
	if archiveURL == "" {
		return nil, fmt.Errorf("release %s has no asset %q", tag, archiveName)
	}
	if checksumsURL == "" {
		return nil, fmt.Errorf("release %s has no asset %q", tag, checksumsAsset)
	}
	if err := checkDownloadURL(archiveURL); err != nil {
		return nil, err
	}
	if err := checkDownloadURL(checksumsURL); err != nil {
		return nil, err
	}

	client := downloadClient(o.Client)
	archive, err := download(ctx, client, archiveURL, maxDownloadSize)
	if err != nil {
		return nil, err
	}
	checksums, err := download(ctx, client, checksumsURL, maxChecksumsSize)
	if err != nil {
		return nil, err
	}
	want, err := expectedChecksum(checksums, archiveName)
	if err != nil {
		return nil, err
	}
	got := sha256.Sum256(archive)
	if subtle.ConstantTimeCompare(got[:], want) != 1 {
		return nil, fmt.Errorf("checksum mismatch for %s", archiveName)
	}

	binary, err := extractBinary(archive)
	if err != nil {
		return nil, err
	}

	// The staged file is the one renamed into place, so a noexec system
	// temporary directory cannot break the preflight.
	tmp, err := os.CreateTemp(filepath.Dir(o.Target), ".peers-update-*")
	if err != nil {
		return nil, fmt.Errorf("cannot create a temporary file next to %s: %w", o.Target, err)
	}
	tmpName := tmp.Name()
	keep := false
	defer func() {
		_ = tmp.Close()
		if !keep {
			_ = os.Remove(tmpName)
		}
	}()
	if _, err := tmp.Write(binary); err != nil {
		return nil, fmt.Errorf("cannot write the downloaded binary: %w", err)
	}
	if err := tmp.Chmod(0o700); err != nil {
		return nil, fmt.Errorf("making the downloaded binary executable: %w", err)
	}
	// The writer has to be closed before the file can be executed: an open
	// write descriptor makes execve fail with ETXTBSY.
	if err := tmp.Close(); err != nil {
		return nil, fmt.Errorf("cannot close %s: %w", tmpName, err)
	}
	if err := checkVersion(ctx, tmpName, version); err != nil {
		return nil, err
	}

	staged, err := os.Open(tmpName)
	if err != nil {
		return nil, fmt.Errorf("reopening %s: %w", tmpName, err)
	}
	defer func() { _ = staged.Close() }()
	if err := chownFile(staged, info); err != nil {
		return nil, fmt.Errorf("setting the owner of %s: %w", tmpName, err)
	}
	if err := staged.Chmod(info.Mode().Perm()); err != nil {
		return nil, fmt.Errorf("setting the mode of %s: %w", tmpName, err)
	}
	if err := staged.Sync(); err != nil {
		return nil, fmt.Errorf("syncing %s: %w", tmpName, err)
	}
	if err := staged.Close(); err != nil {
		return nil, fmt.Errorf("cannot close %s: %w", tmpName, err)
	}
	keep = true
	return &Staged{target: o.Target, path: tmpName}, nil
}

// Commit renames the staged file over the target and syncs the directory. A
// failed rename leaves the target untouched.
func (s *Staged) Commit() error {
	if s.path == "" {
		return errors.New("the staged binary is no longer there")
	}
	if err := os.Rename(s.path, s.target); err != nil {
		return fmt.Errorf("replacing %s: %w", s.target, err)
	}
	s.path = ""
	return syncDirAfterReplace(filepath.Dir(s.target))
}

// Discard removes the staged file, if it is still there. It is safe after
// Commit and when called more than once.
func (s *Staged) Discard() {
	if s.path == "" {
		return
	}
	_ = os.Remove(s.path)
	s.path = ""
}

// Apply downloads the release archive for the target platform, verifies it
// against checksums.txt, checks that the new binary reports the expected
// version, and atomically replaces Target. It is Stage followed by Commit, and
// a failure before the rename leaves Target untouched.
func Apply(ctx context.Context, o ApplyOptions) error {
	staged, err := Stage(ctx, StageOptions(o))
	if err != nil {
		return err
	}
	defer staged.Discard()
	return staged.Commit()
}

type releaseAsset struct {
	Name string `json:"name"`
	URL  string `json:"browser_download_url"`
}

func assetURLs(assets []releaseAsset, archiveName string) (archiveURL, checksumsURL string) {
	for _, asset := range assets {
		switch asset.Name {
		case archiveName:
			archiveURL = asset.URL
		case checksumsAsset:
			checksumsURL = asset.URL
		}
	}
	return archiveURL, checksumsURL
}

var errTooLarge = errors.New("more data than allowed")

// readAtMost reads r up to max bytes, reading one byte past max so a body
// exactly at the limit still succeeds.
func readAtMost(r io.Reader, max int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, max+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > max {
		return nil, errTooLarge
	}
	return data, nil
}

func download(ctx context.Context, c *http.Client, url string, limit int64) ([]byte, error) {
	resp, err := get(ctx, c, url)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	data, err := readAtMost(resp.Body, limit)
	if errors.Is(err, errTooLarge) {
		return nil, fmt.Errorf("download %s exceeds the %d-byte limit", url, limit)
	}
	if err != nil {
		return nil, fmt.Errorf("cannot read %s: %w", url, err)
	}
	return data, nil
}

func expectedChecksum(checksums []byte, name string) ([]byte, error) {
	var found []byte
	scanner := bufio.NewScanner(bytes.NewReader(checksums))
	// The scanner's token limit counts the newline, so the buffer allows one
	// byte more than maxChecksumsLineSize.
	scanner.Buffer(make([]byte, 0, 256), maxChecksumsLineSize+1)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) != 2 {
			continue
		}
		// sha256sum marks binary mode with a leading asterisk.
		if strings.TrimPrefix(fields[1], "*") != name {
			continue
		}
		if found != nil {
			return nil, fmt.Errorf("%s lists %s more than once", checksumsAsset, name)
		}
		sum, err := hex.DecodeString(fields[0])
		if err != nil || len(sum) != sha256.Size {
			return nil, fmt.Errorf("%s has an invalid checksum for %s", checksumsAsset, name)
		}
		found = sum
	}
	if err := scanner.Err(); err != nil {
		if errors.Is(err, bufio.ErrTooLong) {
			return nil, fmt.Errorf("%s has a line longer than the %d-byte limit", checksumsAsset, maxChecksumsLineSize)
		}
		return nil, fmt.Errorf("cannot read %s: %w", checksumsAsset, err)
	}
	if found == nil {
		return nil, fmt.Errorf("%s has no checksum for %s", checksumsAsset, name)
	}
	return found, nil
}

func extractBinary(archive []byte) ([]byte, error) {
	gz, err := gzip.NewReader(bytes.NewReader(archive))
	if err != nil {
		return nil, fmt.Errorf("cannot open the release archive: %w", err)
	}
	defer func() { _ = gz.Close() }()

	tr := tar.NewReader(gz)
	var binary []byte
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("cannot read the release archive: %w", err)
		}
		if !safeArchivePath(hdr.Name) {
			return nil, fmt.Errorf("release archive contains the unsafe path %q", hdr.Name)
		}
		switch hdr.Typeflag {
		case tar.TypeSymlink, tar.TypeLink:
			return nil, fmt.Errorf("release archive contains the link %q", hdr.Name)
		case tar.TypeReg:
			if path.Clean(hdr.Name) != binaryName {
				continue
			}
			if binary != nil {
				return nil, fmt.Errorf("release archive contains more than one %s", binaryName)
			}
			data, err := readAtMost(tr, maxDownloadSize)
			if errors.Is(err, errTooLarge) {
				return nil, fmt.Errorf("%s exceeds the %d-byte limit", binaryName, maxDownloadSize)
			}
			if err != nil {
				return nil, fmt.Errorf("cannot read %s from the release archive: %w", binaryName, err)
			}
			binary = data
		}
	}
	if binary == nil {
		return nil, fmt.Errorf("release archive contains no %s", binaryName)
	}
	return binary, nil
}

func safeArchivePath(name string) bool {
	if path.IsAbs(name) {
		return false
	}
	cleaned := path.Clean(name)
	return cleaned != ".." && !strings.HasPrefix(cleaned, "../")
}

func checkVersion(ctx context.Context, binary, version string) error {
	ctx, cancel := context.WithTimeout(ctx, precheckTimeout)
	defer cancel()

	var stdout, stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, binary, "--version")
	cmd.Env = precheckEnv()
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("cannot run the downloaded binary: %w (stderr: %s)", err, strings.TrimSpace(stderr.String()))
	}
	got := strings.TrimSuffix(stdout.String(), "\n")
	got = strings.TrimSuffix(got, "\r")
	if want := "peers " + version; got != want {
		return fmt.Errorf("downloaded binary reported %q, want %q", got, want)
	}
	return nil
}

func precheckEnv() []string {
	env := []string{"PATH=" + os.Getenv("PATH")}
	if home, ok := os.LookupEnv("HOME"); ok {
		env = append(env, "HOME="+home)
	}
	return env
}

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("cannot open %s to sync it: %w", dir, err)
	}
	defer func() { _ = f.Close() }()
	if err := f.Sync(); err != nil {
		return fmt.Errorf("syncing %s: %w", dir, err)
	}
	return nil
}

var syncDirAfterReplace = syncDir
