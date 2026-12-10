package harness

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

const dockerProbeBound = 20 * time.Second

var (
	imageOnce sync.Once
	imageTag  string
	imageErr  error
)

// Image builds the container image defined by test/e2e/compose/Dockerfile once
// per test process and returns its tag, which names the image content, the peer
// account's uid and gid, and this test process as owner.
func Image(tb testing.TB) string {
	tb.Helper()

	// Build the binaries before the once, so a failing go build fails this test
	// instead of caching an empty tag for the process.
	peersBinary := BuildBinary(tb, "linux", runtime.GOARCH, "peers_testenv")
	e2eNode := BuildPackage(tb, "./test/e2e/cmd/e2e-node", "linux", runtime.GOARCH)
	fakeOpencode := BuildPackage(tb, "./test/e2e/fakeopencode", "linux", runtime.GOARCH, "e2e")

	imageOnce.Do(func() {
		imageTag, imageErr = buildImage(peersBinary, e2eNode, fakeOpencode)
	})
	if imageErr != nil {
		tb.Fatalf("harness: %v", imageErr)
	}
	return imageTag
}

func buildImage(peersBinary, e2eNode, fakeOpencode string) (string, error) {
	if err := checkDocker(); err != nil {
		return "", fmt.Errorf("docker is required for container scenarios: %w", err)
	}

	dir, err := os.MkdirTemp("", "ap-e2e-image-")
	if err != nil {
		return "", fmt.Errorf("creating the image build context: %w", err)
	}
	defer func() { _ = os.RemoveAll(dir) }()

	dockerfilePath, err := composeSourcePath("Dockerfile")
	if err != nil {
		return "", fmt.Errorf("locating the Dockerfile: %w", err)
	}
	dockerfileSource, err := os.ReadFile(dockerfilePath)
	if err != nil {
		return "", fmt.Errorf("reading the Dockerfile: %w", err)
	}

	hash := sha256.New()
	hash.Write(dockerfileSource)
	if err := os.WriteFile(filepath.Join(dir, "Dockerfile"), dockerfileSource, 0o644); err != nil {
		return "", fmt.Errorf("writing the Dockerfile: %w", err)
	}
	for _, file := range []struct{ source, name string }{
		{peersBinary, "peers"},
		{e2eNode, "e2e-node"},
		{fakeOpencode, "fakeopencode"},
	} {
		data, err := os.ReadFile(file.source)
		if err != nil {
			return "", fmt.Errorf("reading %s: %w", file.source, err)
		}
		hash.Write(data)
		if err := os.WriteFile(filepath.Join(dir, file.name), data, 0o755); err != nil {
			return "", fmt.Errorf("adding %s to the build context: %w", file.name, err)
		}
	}

	uid, gid := imageUIDGID()
	tag := imageReference(hex.EncodeToString(hash.Sum(nil))[:12], uid, gid, currentOwner())
	if imageExists(tag) {
		return tag, nil
	}

	cmd := exec.Command("docker", "build",
		"--build-arg", "UID="+strconv.Itoa(uid),
		"--build-arg", "GID="+strconv.Itoa(gid),
		"-t", tag,
		"-f", filepath.Join(dir, "Dockerfile"),
		dir,
	)
	cmd.Env = os.Environ()
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("docker build: %w\n%s", err, strings.TrimSpace(string(out)))
	}
	return tag, nil
}

var (
	accountImageMu       sync.Mutex
	accountImageByKey    = map[string]string{}
	accountImageErrByKey = map[string]error{}
)

// AccountImage builds, once per test process and account, an image derived from
// Image in which the peer account is renamed to account, and returns its tag.
// The account keeps the peer uid, gid and home directory.
func AccountImage(tb testing.TB, account string) string {
	tb.Helper()
	if !validAccountName(account) {
		tb.Fatalf("harness: AccountImage: %q is not a valid account name", account)
	}
	base := Image(tb)
	key := base + "\x00" + account
	accountImageMu.Lock()
	defer accountImageMu.Unlock()
	if err, ok := accountImageErrByKey[key]; ok {
		tb.Fatalf("harness: %v", err)
	}
	if image, ok := accountImageByKey[key]; ok {
		return image
	}
	image, err := buildAccountImage(base, account)
	if err != nil {
		accountImageErrByKey[key] = err
		tb.Fatalf("harness: %v", err)
	}
	accountImageByKey[key] = image
	return image
}

func buildAccountImage(base, account string) (string, error) {
	dockerfilePath, err := composeSourcePath(filepath.Join("account", "Dockerfile"))
	if err != nil {
		return "", fmt.Errorf("locating the account Dockerfile: %w", err)
	}
	dockerfile, err := os.ReadFile(dockerfilePath)
	if err != nil {
		return "", fmt.Errorf("reading the account Dockerfile: %w", err)
	}
	uid, gid := imageUIDGID()
	tag := accountImageReference(base, account, dockerfile, uid, gid, currentOwner())
	if imageExists(tag) {
		return tag, nil
	}
	cmd := exec.Command("docker", "build",
		"--build-arg", "BASE="+base,
		"--build-arg", "ACCOUNT="+account,
		"-t", tag,
		"-f", dockerfilePath,
		filepath.Dir(dockerfilePath),
	)
	cmd.Env = os.Environ()
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("docker build of the account image for %q: %w\n%s", account, err, strings.TrimSpace(string(out)))
	}
	return tag, nil
}

// accountImageReference is the tag of the account image for account built from
// base: imageReference's owner-marked form over a digest of the base tag, the
// account and the account Dockerfile.
func accountImageReference(base, account string, dockerfile []byte, uid, gid int, o owner) string {
	hash := sha256.New()
	hash.Write([]byte(base))
	hash.Write([]byte{0})
	hash.Write([]byte(account))
	hash.Write([]byte{0})
	hash.Write(dockerfile)
	return imageReference(hex.EncodeToString(hash.Sum(nil))[:12], uid, gid, o)
}

// validAccountName reports whether name can be substituted into the account
// Dockerfile's sed expression: it has an account name's shape and is not peer
// (the entry being renamed) or one of the base image's existing accounts, root
// or other, which would leave a duplicate or a privileged entry.
func validAccountName(name string) bool {
	if !accountNameShape(name) {
		return false
	}
	switch name {
	case "peer", "root", "other":
		return false
	}
	return true
}

func imageReference(digest string, uid, gid int, o owner) string {
	return fmt.Sprintf("peers-e2e:ape2e-%s-u%d-g%d-%s", o.String(), uid, gid, digest)
}

func imageTagOwnerGone(ref string) bool {
	if i := strings.LastIndexByte(ref, ':'); i >= 0 {
		ref = ref[i+1:]
	}
	return ownerGone(ref)
}

func checkDocker() error {
	if _, err := exec.LookPath("docker"); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), dockerProbeBound)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", "info")
	cmd.Env = os.Environ()
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("docker info: %w: %s", err, strings.TrimSpace(string(out)))
	}
	return nil
}

func imageExists(tag string) bool {
	cmd := exec.Command("docker", "image", "inspect", tag)
	cmd.Env = os.Environ()
	return cmd.Run() == nil
}

// imageUIDGID returns the uid and gid of the peer account inside the image: those
// of the host test process, with root mapped to 1000, so files under the
// bind-mounted /ctl directory belong to the host user.
func imageUIDGID() (int, int) {
	uid, gid := os.Getuid(), os.Getgid()
	if uid == 0 {
		uid = 1000
	}
	if gid == 0 {
		gid = 1000
	}
	return uid, gid
}

func composeSourcePath(name string) (string, error) {
	root, err := moduleRoot()
	if err != nil {
		return "", err
	}
	return filepath.Join(root, "test", "e2e", "compose", name), nil
}

var (
	releaseMu          sync.Mutex
	releaseImageByTag  = map[string]string{}
	releaseImageErrTag = map[string]error{}
	// releaseByImage and releaseByBinary record which peers release the test
	// chose for an image or a binary, so the session arguments follow that
	// choice rather than probing the program.
	releaseByImage  = map[string]string{}
	releaseByBinary = map[string]string{}
)

// ReleaseImage builds the container image of the peers release at tag once per
// test process and tag. The image runs the working tree's e2e-node with that
// release's peers binary, so a node on it starts the release's own command tree.
// The checkout must hold the tag.
func ReleaseImage(tb testing.TB, tag string) string {
	tb.Helper()

	releaseMu.Lock()
	defer releaseMu.Unlock()
	if err, ok := releaseImageErrTag[tag]; ok {
		tb.Fatalf("harness: %v", err)
	}
	if image, ok := releaseImageByTag[tag]; ok {
		releaseByImage[image] = tag
		return image
	}
	peersBinary := releaseBinaryLocked(tb, tag, "linux")
	e2eNode := BuildPackage(tb, "./test/e2e/cmd/e2e-node", "linux", runtime.GOARCH)
	fakeOpencode := BuildPackage(tb, "./test/e2e/fakeopencode", "linux", runtime.GOARCH, "e2e")
	image, err := buildImage(peersBinary, e2eNode, fakeOpencode)
	if err != nil {
		releaseImageErrTag[tag] = err
		tb.Fatalf("harness: %v", err)
	}
	releaseImageByTag[tag] = image
	releaseByImage[image] = tag
	return image
}

// ReleaseBinary builds cmd/peers from tag with the peers_testenv tag for the
// running platform, and returns the binary's path. The path is recorded with
// the release, so NewLocalHost with it starts sessions as that release.
func ReleaseBinary(tb testing.TB, tag string) string {
	tb.Helper()
	return ReleaseBinaryFor(tb, tag, runtime.GOOS)
}

// ReleaseBinaryFor is ReleaseBinary for the platform goos, for a test that
// stages the binary into a container of another platform.
func ReleaseBinaryFor(tb testing.TB, tag, goos string) string {
	tb.Helper()
	releaseMu.Lock()
	defer releaseMu.Unlock()
	return releaseBinaryLocked(tb, tag, goos)
}

// releaseBinaryLocked builds the release binary for goos with releaseMu held.
func releaseBinaryLocked(tb testing.TB, tag, goos string) string {
	tb.Helper()

	root := ModuleRoot(tb)
	work := tb.TempDir()
	archivePath := filepath.Join(work, "source.tar")
	if out, err := exec.Command("git", "-C", root, "archive", "--format=tar", "-o", archivePath, tag).CombinedOutput(); err != nil {
		tb.Fatalf("git archive %s: %v; the end-to-end checkout needs the tag\n%s",
			tag, err, strings.TrimSpace(string(out)))
	}
	src := filepath.Join(work, "src")
	if err := os.MkdirAll(src, 0o755); err != nil {
		tb.Fatalf("creating %s: %v", src, err)
	}
	if out, err := exec.Command("tar", "-x", "-f", archivePath, "-C", src).CombinedOutput(); err != nil {
		tb.Fatalf("extracting %s: %v\n%s", archivePath, err, strings.TrimSpace(string(out)))
	}
	binary := filepath.Join(work, "peers-"+tag)
	version := strings.TrimPrefix(tag, "v")
	build := exec.Command("go", "build", "-trimpath", "-ldflags", "-X main.version="+version,
		"-tags", "peers_testenv", "-o", binary, "./cmd/peers")
	build.Dir = src
	build.Env = append(os.Environ(),
		"CGO_ENABLED=0",
		"GOOS="+goos,
		"GOARCH="+runtime.GOARCH,
	)
	if out, err := build.CombinedOutput(); err != nil {
		tb.Fatalf("building %s from tag %s: %v\n%s", tag, tag, err, strings.TrimSpace(string(out)))
	}
	releaseByBinary[binary] = tag
	return binary
}

// releaseOfBinary returns the release recorded for a binary built by
// ReleaseBinary, or "".
func releaseOfBinary(binary string) string {
	releaseMu.Lock()
	defer releaseMu.Unlock()
	return releaseByBinary[binary]
}

// releaseOfImage returns the release recorded for an image built by
// ReleaseImage, or "".
func releaseOfImage(image string) string {
	releaseMu.Lock()
	defer releaseMu.Unlock()
	return releaseByImage[image]
}
