// Package driver runs an agent program in a container and drives its terminal.
//
// It knows nothing about a particular program: an image supplies the program
// and its configuration, the container mounts one host directory at MountPath,
// and tmux inside the container runs the program's terminal. Tests start a
// container, start the stub model and write the program's configuration in the
// mounted directory.
package driver

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

// MountPath is where a container mounts the scenario's host directory.
const MountPath = "/ra"

// dockerProbeTimeout bounds the check that a Docker daemon is reachable.
const dockerProbeTimeout = 20 * time.Second

// dockerExecTimeout bounds one docker exec or inspect; dockerRunTimeout bounds
// starting a container; dockerBuildTimeout bounds building an image, which
// installs Codex from npm.
const (
	dockerExecTimeout  = 60 * time.Second
	dockerRunTimeout   = 5 * time.Minute
	dockerBuildTimeout = 20 * time.Minute
)

// DockerAvailable returns an error when no Docker daemon is reachable.
func DockerAvailable() error {
	ctx, cancel := context.WithTimeout(context.Background(), dockerProbeTimeout)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", "version", "--format", "{{.Server.Version}}").CombinedOutput()
	if err != nil {
		return fmt.Errorf("docker is required for the real-agent tests: %w: %s", err, strings.TrimSpace(string(out)))
	}
	return nil
}

// BuildImage builds the image defined by dockerfile once per Docker daemon and
// returns its tag, which names the file's content so a changed file is rebuilt.
// It fails the test when Docker is unavailable, so the suite cannot pass
// without having run.
func BuildImage(tb testing.TB, dockerfile string) string {
	tb.Helper()
	if err := DockerAvailable(); err != nil {
		tb.Fatal(err)
	}
	source, err := os.ReadFile(dockerfile)
	if err != nil {
		tb.Fatalf("driver: reading %s: %v", dockerfile, err)
	}
	sum := sha256.Sum256(source)
	tag := "peers-realagent:" + hex.EncodeToString(sum[:])[:12]
	inspectCtx, cancelInspect := context.WithTimeout(context.Background(), dockerExecTimeout)
	inspectErr := exec.CommandContext(inspectCtx, "docker", "image", "inspect", tag).Run()
	cancelInspect()
	if inspectErr == nil {
		return tag
	}
	buildCtx, cancelBuild := context.WithTimeout(context.Background(), dockerBuildTimeout)
	defer cancelBuild()
	cmd := exec.CommandContext(buildCtx, "docker", "build", "-t", tag, "-f", dockerfile, filepath.Dir(dockerfile))
	out, err := cmd.CombinedOutput()
	if err != nil {
		tb.Fatalf("driver: docker build %s: %v\n%s", dockerfile, err, strings.TrimSpace(string(out)))
	}
	return tag
}

// BuildImageContext builds the image defined by dockerfile with contextDir as
// the build context under the repository repo, once per Docker daemon, and
// returns its tag. The tag names the content of the Dockerfile and of every file
// in the context, so a changed lock file rebuilds the image.
func BuildImageContext(tb testing.TB, dockerfile, contextDir, repo string) string {
	tb.Helper()
	if err := DockerAvailable(); err != nil {
		tb.Fatal(err)
	}
	tag, err := contextImageTag(dockerfile, contextDir, repo)
	if err != nil {
		tb.Fatalf("driver: tagging the image of %s: %v", dockerfile, err)
	}
	inspectCtx, cancelInspect := context.WithTimeout(context.Background(), dockerExecTimeout)
	inspectErr := exec.CommandContext(inspectCtx, "docker", "image", "inspect", tag).Run()
	cancelInspect()
	if inspectErr == nil {
		return tag
	}
	buildCtx, cancelBuild := context.WithTimeout(context.Background(), dockerBuildTimeout)
	defer cancelBuild()
	cmd := exec.CommandContext(buildCtx, "docker", "build", "-t", tag, "-f", dockerfile, contextDir)
	out, err := cmd.CombinedOutput()
	if err != nil {
		tb.Fatalf("driver: docker build %s: %v\n%s", dockerfile, err, strings.TrimSpace(string(out)))
	}
	return tag
}

// contextImageTag returns repo:tag, tag naming the content of the Dockerfile
// and of every file in the build context.
func contextImageTag(dockerfile, contextDir, repo string) (string, error) {
	sum, err := contextDigest(dockerfile, contextDir)
	if err != nil {
		return "", err
	}
	return repo + ":" + hex.EncodeToString(sum[:])[:12], nil
}

// contextDigest hashes the Dockerfile and the context's entries: each file's
// path and content, a symbolic link's path and target, and any other entry's
// path. Entries are visited in sorted order, so the same context always gives
// the same digest.
func contextDigest(dockerfile, contextDir string) ([sha256.Size]byte, error) {
	var digest [sha256.Size]byte
	source, err := os.ReadFile(dockerfile)
	if err != nil {
		return digest, fmt.Errorf("reading %s: %w", dockerfile, err)
	}
	h := sha256.New()
	h.Write([]byte("dockerfile\x00"))
	h.Write(source)
	h.Write([]byte{0})

	var entries []string
	err = filepath.WalkDir(contextDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(contextDir, path)
		if err != nil {
			return err
		}
		entries = append(entries, filepath.ToSlash(rel))
		return nil
	})
	if err != nil {
		return digest, fmt.Errorf("walking %s: %w", contextDir, err)
	}
	sort.Strings(entries)
	for _, rel := range entries {
		full := filepath.Join(contextDir, filepath.FromSlash(rel))
		info, err := os.Lstat(full)
		if err != nil {
			return digest, fmt.Errorf("inspecting %s: %w", full, err)
		}
		h.Write([]byte("entry\x00" + rel + "\x00"))
		switch {
		case info.Mode()&os.ModeSymlink != 0:
			target, err := os.Readlink(full)
			if err != nil {
				return digest, fmt.Errorf("reading the link %s: %w", full, err)
			}
			h.Write([]byte("link\x00" + target + "\x00"))
		case info.Mode().IsRegular():
			data, err := os.ReadFile(full)
			if err != nil {
				return digest, fmt.Errorf("reading %s: %w", full, err)
			}
			h.Write(data)
			h.Write([]byte{0})
		default:
			h.Write([]byte("other\x00"))
		}
	}
	copy(digest[:], h.Sum(nil))
	return digest, nil
}

// BuildProgram cross-builds a program of this module for the container and
// writes it to out. The container has the host's architecture.
func BuildProgram(tb testing.TB, pkg, out string) {
	tb.Helper()
	root := moduleRoot(tb)
	cmd := exec.Command("go", "build", "-trimpath", "-o", out, pkg)
	cmd.Dir = root
	cmd.Env = append(os.Environ(), "GOOS=linux", "GOARCH="+runtime.GOARCH)
	if data, err := cmd.CombinedOutput(); err != nil {
		tb.Fatalf("driver: building %s: %v\n%s", pkg, err, strings.TrimSpace(string(data)))
	}
}

func moduleRoot(tb testing.TB) string {
	tb.Helper()
	out, err := exec.Command("go", "env", "GOMOD").Output()
	if err != nil {
		tb.Fatalf("driver: go env GOMOD: %v", err)
	}
	mod := strings.TrimSpace(string(out))
	if mod == "" || mod == os.DevNull {
		tb.Fatalf("driver: not inside a Go module")
	}
	return filepath.Dir(mod)
}

// Container is one running container with a host directory mounted.
type Container struct {
	Name string
	Root string
}

// Start runs a container from image, mounting root at MountPath, and removes
// it when the test ends. The container has no network and drops NET_RAW, and it
// runs as the account that started the test, so the mounted files stay
// writable and no test assumes root.
func Start(tb testing.TB, image, root string) *Container {
	tb.Helper()
	name := fmt.Sprintf("peers-realagent-%d-%d", os.Getpid(), time.Now().UnixNano())
	args := []string{
		"run", "-d", "--name", name, "--init",
		"--network", "none", "--cap-drop", "NET_RAW",
		"--user", strconv.Itoa(os.Getuid()) + ":" + strconv.Itoa(os.Getgid()),
		"-v", root + ":" + MountPath + ":rw",
		"-w", MountPath + "/work",
		"-e", "HOME=" + MountPath + "/home",
		image, "sleep", "infinity",
	}
	runCtx, cancelRun := context.WithTimeout(context.Background(), dockerRunTimeout)
	defer cancelRun()
	if out, err := exec.CommandContext(runCtx, "docker", args...).CombinedOutput(); err != nil {
		tb.Fatalf("driver: docker run: %v\n%s", err, strings.TrimSpace(string(out)))
	}
	c := &Container{Name: name, Root: root}
	tb.Cleanup(func() {
		rmCtx, cancel := context.WithTimeout(context.Background(), dockerExecTimeout)
		defer cancel()
		if out, err := exec.CommandContext(rmCtx, "docker", "rm", "-f", name).CombinedOutput(); err != nil {
			tb.Logf("driver: removing container %s: %v\n%s", name, err, strings.TrimSpace(string(out)))
		}
	})
	return c
}

// HostPath returns the host path of a path relative to the mounted root.
func (c *Container) HostPath(rel string) string { return filepath.Join(c.Root, rel) }

// Path returns the container path of a path relative to the mounted root.
func (c *Container) Path(rel string) string { return MountPath + "/" + rel }

// Exec runs a command in the container and returns its output.
func (c *Container) Exec(env []string, name string, args ...string) (string, error) {
	dockerArgs := []string{"exec"}
	for _, e := range env {
		dockerArgs = append(dockerArgs, "-e", e)
	}
	dockerArgs = append(dockerArgs, c.Name, name)
	dockerArgs = append(dockerArgs, args...)
	ctx, cancel := context.WithTimeout(context.Background(), dockerExecTimeout)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", dockerArgs...).CombinedOutput()
	return string(out), err
}

// StartDaemon starts a command in the container in the background, with its
// output appended to outputPath (relative to the mounted root).
func (c *Container) StartDaemon(env []string, outputRel string, name string, args ...string) error {
	quoted := make([]string, 0, len(args)+1)
	quoted = append(quoted, shellQuote(name))
	for _, a := range args {
		quoted = append(quoted, shellQuote(a))
	}
	script := "exec " + strings.Join(quoted, " ") + " >" + shellQuote(c.Path(outputRel)) + " 2>&1"
	dockerArgs := []string{"exec", "-d"}
	for _, e := range env {
		dockerArgs = append(dockerArgs, "-e", e)
	}
	dockerArgs = append(dockerArgs, c.Name, "sh", "-c", script)
	ctx, cancel := context.WithTimeout(context.Background(), dockerExecTimeout)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", dockerArgs...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("starting %s: %w: %s", name, err, strings.TrimSpace(string(out)))
	}
	return nil
}

func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// WaitFor polls cond until it is true or the timeout passes.
func WaitFor(tb testing.TB, timeout time.Duration, what string, cond func() (bool, error)) {
	tb.Helper()
	deadline := time.Now().Add(timeout)
	var lastErr error
	for {
		ok, err := cond()
		if ok {
			return
		}
		lastErr = err
		if time.Now().After(deadline) {
			tb.Fatalf("driver: timed out after %s waiting for %s (last error: %v)", timeout, what, lastErr)
		}
		time.Sleep(300 * time.Millisecond)
	}
}
