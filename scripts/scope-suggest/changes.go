package main

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// commandTimeout bounds each git and go list invocation, so a hung command is an
// error with one line rather than a hung tool.
var commandTimeout = 2 * time.Minute

// commandWaitDelay bounds how long a command's output pipes stay open after it
// ends, so a descendant that inherited them cannot keep the call waiting.
var commandWaitDelay = 10 * time.Second

// changeSet is the resolved diff between two revisions of a repository.
type changeSet struct {
	base, head string   // full commit ids
	paths      []string // changed paths, both sides of a rename, sorted
}

// readChanges resolves base and head and returns the paths their diff touches.
func readChanges(repo, baseRev, headRev string) (*changeSet, error) {
	base, err := resolveRev(repo, baseRev)
	if err != nil {
		return nil, err
	}
	head, err := resolveRev(repo, headRev)
	if err != nil {
		return nil, err
	}
	paths, err := changedPaths(repo, base, head)
	if err != nil {
		return nil, err
	}
	return &changeSet{base: base, head: head, paths: paths}, nil
}

// resolveRev returns the full commit id that rev names.
func resolveRev(repo, rev string) (string, error) {
	out, err := runGit(repo, "rev-parse", "--verify", rev+"^{commit}")
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(out)), nil
}

// changedPaths returns the paths of the diff between base and head, with a
// rename shown as a deletion and an addition.
func changedPaths(repo, base, head string) ([]string, error) {
	out, err := runGit(repo, "diff", "--no-renames", "--name-only", base+".."+head)
	if err != nil {
		return nil, err
	}
	var paths []string
	for _, line := range strings.Split(string(out), "\n") {
		if line != "" {
			paths = append(paths, line)
		}
	}
	sort.Strings(paths)
	return paths, nil
}

// runGit runs a local git command in repo and returns its standard output,
// failing when the command exceeds commandTimeout.
func runGit(repo string, args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "git", append([]string{"-C", repo}, args...)...)
	cmd.WaitDelay = commandWaitDelay
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		if ctx.Err() == context.DeadlineExceeded {
			return nil, fmt.Errorf("git %s: timed out after %s", strings.Join(args, " "), commandTimeout)
		}
		msg := strings.TrimSpace(stderr.String())
		if msg == "" {
			msg = err.Error()
		}
		return nil, fmt.Errorf("git %s: %s", strings.Join(args, " "), msg)
	}
	return out, nil
}

// baseFile returns the content of rel at the base commit.
func baseFile(repo, base, rel string) ([]byte, error) {
	return runGit(repo, "show", base+":"+rel)
}

// exportTree writes the tree at rev into a fresh temporary directory and
// returns its path. The caller removes it with os.RemoveAll.
func exportTree(repo, rev string) (string, error) {
	data, err := runGit(repo, "archive", "--format=zip", rev)
	if err != nil {
		return "", err
	}
	dir, err := os.MkdirTemp("", "scope-suggest-")
	if err != nil {
		return "", err
	}
	if err := extractZip(data, dir); err != nil {
		_ = os.RemoveAll(dir)
		return "", err
	}
	return dir, nil
}

// extractZip writes the entries of a zip archive into dir.
func extractZip(data []byte, dir string) error {
	zr, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return fmt.Errorf("read archive: %w", err)
	}
	prefix := dir + string(filepath.Separator)
	for _, f := range zr.File {
		name := f.Name
		isDir := strings.HasSuffix(name, "/")
		name = strings.TrimSuffix(name, "/")
		if !fs.ValidPath(name) || strings.HasPrefix(name, "/") {
			return fmt.Errorf("archive entry %q escapes the tree", f.Name)
		}
		target := filepath.Join(dir, filepath.FromSlash(name))
		if !strings.HasPrefix(target, prefix) {
			return fmt.Errorf("archive entry %q escapes the tree", f.Name)
		}
		if isDir || f.FileInfo().IsDir() {
			if err := os.MkdirAll(target, 0o755); err != nil {
				return err
			}
			continue
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return err
		}
		rc, err := f.Open()
		if err != nil {
			return err
		}
		body, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil {
			return err
		}
		mode := os.FileMode(0o644)
		if f.Mode()&0o111 != 0 {
			mode = 0o755
		}
		if err := os.WriteFile(target, body, mode); err != nil {
			return err
		}
	}
	return nil
}

// listedPackage holds the go list fields the tool reads.
type listedPackage struct {
	ImportPath string
	Dir        string
	Name       string
	ForTest    string
	Deps       []string
	Error      *struct{ Err string }
}

// listPackages returns every package of the module at tree, built in the
// default context.
func listPackages(tree string) ([]listedPackage, error) {
	return goList(tree, "-e", "-json", "./...")
}

// listTestDeps returns every package and test binary of the module at tree with
// its dependency list.
func listTestDeps(tree string) ([]listedPackage, error) {
	return goList(tree, "-e", "-test", "-deps", "-json", "./...")
}

// goList runs go list in tree with the module cache and toolchain pinned to
// what is already installed, failing when the command exceeds commandTimeout.
func goList(tree string, args ...string) ([]listedPackage, error) {
	full := append([]string{"list"}, args...)
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", full...)
	cmd.Dir = tree
	cmd.WaitDelay = commandWaitDelay
	cmd.Env = append(os.Environ(), "GOPROXY=off", "GOTOOLCHAIN=local", "GOFLAGS=-mod=readonly")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		if ctx.Err() == context.DeadlineExceeded {
			return nil, fmt.Errorf("go %s: timed out after %s", strings.Join(full, " "), commandTimeout)
		}
		msg := strings.TrimSpace(stderr.String())
		if msg == "" {
			msg = err.Error()
		}
		return nil, fmt.Errorf("go %s: %s", strings.Join(full, " "), msg)
	}
	pkgs, err := decodeList(out)
	if err != nil {
		return nil, err
	}
	for _, p := range pkgs {
		if p.Error != nil && p.Error.Err != "" {
			return nil, fmt.Errorf("go %s: %s: %s", strings.Join(full, " "), p.ImportPath, p.Error.Err)
		}
	}
	return pkgs, nil
}

// decodeList decodes the concatenated JSON objects of go list output.
func decodeList(data []byte) ([]listedPackage, error) {
	var pkgs []listedPackage
	dec := json.NewDecoder(bytes.NewReader(data))
	for {
		var p listedPackage
		err := dec.Decode(&p)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("decode go list output: %w", err)
		}
		pkgs = append(pkgs, p)
	}
	return pkgs, nil
}

// modulePath returns the module path declared in the go.mod at tree.
func modulePath(tree string) (string, error) {
	data, err := os.ReadFile(filepath.Join(tree, "go.mod"))
	if err != nil {
		return "", fmt.Errorf("read go.mod: %w", err)
	}
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 2 && fields[0] == "module" {
			return fields[1], nil
		}
	}
	return "", errors.New("go.mod has no module line")
}
