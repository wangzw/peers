// Command check-tmpdir refuses a gate whose effective temporary directory lies
// inside the repository, except below the gate temporary root the gate owns. A
// run that writes its build and test scratch anywhere else under the checkout
// leaves files the next checkout trips over, and #473 ran its whole gate there
// four times before anyone noticed.
//
// The program takes the repository root as its first argument, which the
// Makefile passes as $(CURDIR), and the gate temporary root as its optional
// second argument, which defaults to <root>/.tmp. It resolves the effective
// temporary directory the way os.TempDir does on the platforms the project
// builds for (TMPDIR, else /tmp) and makes both paths absolute. The root must
// exist and is resolved through symbolic links; the temporary directory need
// not exist, in which case its nearest existing ancestor is resolved and the
// remaining path elements are appended. The program fails when the resolved
// temporary directory equals the root or lies below it and is not at or below
// the gate temporary root. The ancestors are compared by file identity rather
// than by name, so a case-insensitive file system that spells the repository
// with a different case is refused, while a sibling whose name begins with the
// root's is outside. It reads no file, creates nothing and writes nothing but
// the one error line.
package main

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// defaultTmpdir is where os.TempDir falls back when TMPDIR is unset on the
// platforms the gates run on.
const defaultTmpdir = "/tmp"

func main() {
	if len(os.Args) < 2 || len(os.Args) > 3 {
		fmt.Fprintln(os.Stderr, "usage: check-tmpdir <repository-root> [<gate-tmp-root>]")
		os.Exit(2)
	}
	gateRoot := ""
	if len(os.Args) == 3 {
		gateRoot = os.Args[2]
	}
	code, err := run(os.Args[1], gateRoot, os.Getenv("TMPDIR"), os.Stderr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "check-tmpdir: %v\n", err)
		os.Exit(2)
	}
	os.Exit(code)
}

// run compares the effective temporary directory tmpdir with the repository
// root and its gate temporary root. It returns 1 and writes one error line to
// out when tmpdir lies inside the repository but not at or below gateRoot, 0
// when it is accepted, and an error for a missing root or one that cannot be
// resolved.
func run(root, gateRoot, tmpdir string, out io.Writer) (int, error) {
	if root == "" {
		return 0, errors.New("no repository root given")
	}
	resolvedRoot, err := resolveExisting(root)
	if err != nil {
		return 0, fmt.Errorf("resolving repository root %q: %w", root, err)
	}
	if gateRoot == "" {
		gateRoot = filepath.Join(root, ".tmp")
	}
	resolvedGate, _, err := resolveMaybeMissing(gateRoot)
	if err != nil {
		return 0, fmt.Errorf("resolving gate temporary root %q: %w", gateRoot, err)
	}
	if tmpdir == "" {
		tmpdir = defaultTmpdir
	}
	resolvedTmp, existingTmp, err := resolveMaybeMissing(tmpdir)
	if err != nil {
		return 0, fmt.Errorf("resolving temporary directory %q: %w", tmpdir, err)
	}
	if within(resolvedGate, resolvedTmp) {
		return 0, nil
	}
	if inside(resolvedRoot, existingTmp) {
		_, _ = fmt.Fprintf(out, "check-tmpdir: temporary directory %s is inside the repository %s; set TMPDIR to a directory outside the repository or at or below the gate temporary root %s\n", resolvedTmp, resolvedRoot, resolvedGate)
		return 1, nil
	}
	return 0, nil
}

// resolveExisting returns p as an absolute path with its symbolic links
// resolved. Every element of p must exist.
func resolveExisting(p string) (string, error) {
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", err
	}
	return filepath.EvalSymlinks(abs)
}

// resolveMaybeMissing returns p as an absolute path with its symbolic links
// resolved, together with the longest existing ancestor of p, also resolved.
// The elements below that ancestor are appended to it, so a path that does not
// exist yet still resolves to where it would be.
func resolveMaybeMissing(p string) (resolved, existing string, err error) {
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", "", err
	}
	var missing []string
	cur := abs
	for {
		r, err := filepath.EvalSymlinks(cur)
		if err == nil {
			existing = r
			for i := len(missing) - 1; i >= 0; i-- {
				r = filepath.Join(r, missing[i])
			}
			return r, existing, nil
		}
		if !errors.Is(err, fs.ErrNotExist) {
			return "", "", err
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return "", "", err
		}
		missing = append(missing, filepath.Base(cur))
		cur = parent
	}
}

// within reports whether child equals parent or lies below it, comparing the
// resolved absolute paths by element. A path that is not inside parent, or a
// relative path, is outside.
func within(parent, child string) bool {
	rel, err := filepath.Rel(parent, child)
	if err != nil {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(os.PathSeparator)))
}

// inside reports whether the existing directory existing equals root or lies
// below it. Both are resolved paths, and existing must exist. The ancestors are
// compared with os.SameFile, so a case-insensitive volume that spells the same
// directory with a different case still counts as the root, and a sibling whose
// name extends the root's does not.
func inside(root, existing string) bool {
	rootInfo, err := os.Stat(root)
	if err != nil {
		return false
	}
	for cur := existing; ; {
		if info, err := os.Stat(cur); err == nil && os.SameFile(rootInfo, info) {
			return true
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return false
		}
		cur = parent
	}
}
