package main

import (
	"os"
	"strings"

	"github.com/wangzw/peers/scripts/internal/reqcite"
)

// pkgInfo is one package of the module at head.
type pkgInfo struct {
	ImportPath string
	Dir        string // repository-relative slash directory
	Name       string
}

// inputs is everything the rules read.
type inputs struct {
	repo     string
	changes  *changeSet
	tree     string // exported head tree
	module   string
	byDir    map[string]*pkgInfo
	byImport map[string]string // import path to repository-relative directory
	listed   []listedPackage   // go list -test -deps output
	e2e      *e2eIndex
	reqs     []reqcite.Requirement
	reqByID  map[string]reqcite.Requirement
}

// suggest computes the scope file text for the changes in repo between baseRev
// and headRev.
func suggest(repo, baseRev, headRev string) (string, error) {
	changes, err := readChanges(repo, baseRev, headRev)
	if err != nil {
		return "", err
	}
	tree, err := exportTree(repo, changes.head)
	if err != nil {
		return "", err
	}
	defer func() { _ = os.RemoveAll(tree) }()

	// The forced-full decision comes before any go list, so a changed go.mod the
	// local module cache cannot satisfy still writes the full line.
	if reasons := fullReasons(changes, tree); len(reasons) > 0 {
		s := newSuggestion(changes.base, changes.head)
		for _, reason := range reasons {
			s.addFull(reason)
		}
		return s.Format(), nil
	}

	module, err := modulePath(tree)
	if err != nil {
		return "", err
	}
	listed, err := listPackages(tree)
	if err != nil {
		return "", err
	}
	byDir, byImport := buildPackageMap(listed, module)
	deps, err := listTestDeps(tree)
	if err != nil {
		return "", err
	}
	e2e, err := buildE2EIndex(tree)
	if err != nil {
		return "", err
	}
	reqs, err := reqcite.Requirements(tree)
	if err != nil {
		return "", err
	}
	reqByID := map[string]reqcite.Requirement{}
	for _, r := range reqs {
		reqByID[r.ID] = r
	}
	return buildSuggestion(&inputs{
		repo:     repo,
		changes:  changes,
		tree:     tree,
		module:   module,
		byDir:    byDir,
		byImport: byImport,
		listed:   deps,
		e2e:      e2e,
		reqs:     reqs,
		reqByID:  reqByID,
	})
}

// buildPackageMap maps repository directories to their packages.
func buildPackageMap(list []listedPackage, module string) (map[string]*pkgInfo, map[string]string) {
	byDir := map[string]*pkgInfo{}
	byImport := map[string]string{}
	for _, p := range list {
		if p.ForTest != "" || strings.Contains(p.ImportPath, " [") || strings.HasSuffix(p.ImportPath, ".test") {
			continue
		}
		var rel string
		switch {
		case p.ImportPath == module:
			rel = "."
		case strings.HasPrefix(p.ImportPath, module+"/"):
			rel = strings.TrimPrefix(p.ImportPath, module+"/")
		default:
			continue
		}
		byDir[rel] = &pkgInfo{ImportPath: p.ImportPath, Dir: rel, Name: p.Name}
		byImport[p.ImportPath] = rel
	}
	return byDir, byImport
}

// fullReasons returns one reason per changed path the forced-full table
// matches, or nothing when no forced-full path changed.
func fullReasons(changes *changeSet, tree string) []string {
	var reasons []string
	for _, p := range changes.paths {
		if pattern := fullPattern(p, tree); pattern != "" {
			reasons = append(reasons, p+" matches "+pattern)
		}
	}
	return reasons
}

// buildSuggestion runs every rule and adds the path accounting.
func buildSuggestion(in *inputs) (string, error) {
	s := newSuggestion(in.changes.base, in.changes.head)
	dirs, files, testFiles := changedDirs(in)
	addUnitClosure(in, s, dirs, files, testFiles)
	addE2EFiles(in, s)
	if err := addRequirements(in, s, dirs); err != nil {
		return "", err
	}
	addReaders(in, s)
	text := s.Format()
	for _, p := range in.changes.paths {
		if mentionsPath(text, p) {
			continue
		}
		s.addComment(accountingComment(p))
	}
	s.markNoneIfEmpty()
	return s.Format(), nil
}

// mentionsPath reports whether text mentions p as a whole path. A path that is
// only the end of a longer path, such as README.md in cmd/peers/README.md,
// does not count, so each changed path is accounted for on its own.
func mentionsPath(text, p string) bool {
	for i := 0; ; {
		j := strings.Index(text[i:], p)
		if j < 0 {
			return false
		}
		j += i
		before := byte(' ')
		if j > 0 {
			before = text[j-1]
		}
		after := byte(' ')
		if end := j + len(p); end < len(text) {
			after = text[end]
		}
		if !pathByte(before) && !pathByte(after) {
			return true
		}
		i = j + 1
	}
}

// pathByte reports whether b can be part of a path, so a match inside a longer
// path is not a whole-path mention.
func pathByte(b byte) bool {
	switch {
	case b >= 'a' && b <= 'z', b >= 'A' && b <= 'Z', b >= '0' && b <= '9':
		return true
	}
	return b == '/' || b == '.' || b == '-' || b == '_'
}

// accountingComment returns the comment line for a changed path no rule covers.
func accountingComment(p string) string {
	switch {
	case strings.HasPrefix(p, "docs/site/"):
		return "make site-check: " + p
	case strings.HasPrefix(p, "docs/"):
		return "docs-check: " + p
	case strings.HasPrefix(p, "man/"):
		return "gen-check: " + p
	case strings.HasPrefix(p, "scripts/e2e-shards/") && strings.HasSuffix(p, ".txt"):
		return "e2e-shards-check: " + p
	case strings.HasPrefix(p, "test/conformance/"):
		return "make test-conformance: " + p
	case strings.HasPrefix(p, "sdk/python/"):
		return "make sdk-check; make test-conformance CONFORMANCE_LANGUAGES=python: " + p
	case strings.HasPrefix(p, "sdk/typescript/"):
		return "make sdk-check; make test-conformance CONFORMANCE_LANGUAGES=typescript: " + p
	}
	return "no rule maps " + p
}
