package main

import (
	"fmt"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/wangzw/peers/scripts/internal/reqcite"
)

// moduleRow is one row of the module table in docs/design/README.md.
type moduleRow struct {
	name string
	doc  string // repository-relative slash path
}

// readModuleTable returns the module rows of the design index at tree.
func readModuleTable(tree string) ([]moduleRow, error) {
	src, err := os.ReadFile(filepath.Join(tree, "docs", "design", "README.md"))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read docs/design/README.md: %w", err)
	}
	var rows []moduleRow
	for _, line := range strings.Split(string(src), "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "|") {
			continue
		}
		cells := splitTableRow(line)
		if len(cells) < 2 {
			continue
		}
		name, ok := soleCodeSpan(cells[0])
		if !ok {
			continue
		}
		target := linkTarget(cells[1])
		if target == "" || !strings.HasSuffix(target, ".md") {
			continue
		}
		rows = append(rows, moduleRow{name: name, doc: path.Join("docs", "design", target)})
	}
	return rows, nil
}

// splitTableRow splits a pipe table row into trimmed cells.
func splitTableRow(line string) []string {
	line = strings.TrimSpace(line)
	line = strings.TrimPrefix(line, "|")
	line = strings.TrimSuffix(line, "|")
	parts := strings.Split(line, "|")
	for i := range parts {
		parts[i] = strings.TrimSpace(parts[i])
	}
	return parts
}

// soleCodeSpan returns the content of a cell that is exactly one code span.
func soleCodeSpan(cell string) (string, bool) {
	cell = strings.TrimSpace(cell)
	if len(cell) < 2 || cell[0] != '`' || cell[len(cell)-1] != '`' {
		return "", false
	}
	inner := cell[1 : len(cell)-1]
	if inner == "" || strings.ContainsRune(inner, '`') {
		return "", false
	}
	return inner, true
}

// linkTarget returns the target of the first markdown link in cell.
func linkTarget(cell string) string {
	open := strings.Index(cell, "](")
	if open < 0 {
		return ""
	}
	rest := cell[open+2:]
	close := strings.IndexByte(rest, ')')
	if close < 0 {
		return ""
	}
	return rest[:close]
}

// moduleDirs maps each module name to the package directory of its Go package,
// skipping a row whose package does not exist at tree.
func moduleDirs(rows []moduleRow, byDir map[string]*pkgInfo) map[string]string {
	out := map[string]string{}
	for _, row := range rows {
		var candidates []string
		switch row.name {
		case "relayserver":
			candidates = []string{"pkg/relay"}
		case "sdk":
			candidates = []string{"pkg/peers"}
		default:
			candidates = []string{"internal/" + row.name, "pkg/" + row.name, "pkg/relay/" + row.name, "pkg/peers/" + row.name}
		}
		for _, dir := range candidates {
			info := byDir[dir]
			if info == nil {
				continue
			}
			if row.name != "relayserver" && row.name != "sdk" && info.Name != row.name {
				continue
			}
			out[row.name] = dir
			break
		}
	}
	return out
}

// moduleDirAliases maps a package directory to the module whose design document
// covers it when that directory is not the module's main package directory.
// localpb is the Broker's local interface contract at its reusable pkg/ path.
var moduleDirAliases = map[string]string{
	"pkg/peers/localpb": "broker",
}

// moduleDirsByPackage returns the module of each package directory, the alias
// directories included.
func moduleDirsByPackage(rows []moduleRow, byDir map[string]*pkgInfo) map[string]string {
	out := map[string]string{}
	for name, dir := range moduleDirs(rows, byDir) {
		out[dir] = name
	}
	for dir, name := range moduleDirAliases {
		out[dir] = name
	}
	return out
}

// moduleRequirementIDs returns the requirement ids each module's design
// document cites, with "through" and "to" ranges expanded. A row whose document
// is the README of a module subdirectory takes the union of the ids cited by the
// design-*.md files directly beside it.
func moduleRequirementIDs(tree string, rows []moduleRow) (map[string][]string, error) {
	out := map[string][]string{}
	for _, row := range rows {
		ids, err := moduleRowRequirementIDs(tree, row)
		if err != nil {
			return nil, err
		}
		out[row.name] = ids
	}
	return out, nil
}

// moduleRowRequirementIDs returns the ids one module row cites.
func moduleRowRequirementIDs(tree string, row moduleRow) ([]string, error) {
	if !moduleSubdirectory(row.doc) {
		src, err := os.ReadFile(filepath.Join(tree, filepath.FromSlash(row.doc)))
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", row.doc, err)
		}
		return citedIDs(string(src)), nil
	}
	// The row's own document must be readable.
	if _, err := os.ReadFile(filepath.Join(tree, filepath.FromSlash(row.doc))); err != nil {
		return nil, fmt.Errorf("read %s: %w", row.doc, err)
	}
	dir := path.Dir(row.doc)
	entries, err := os.ReadDir(filepath.Join(tree, filepath.FromSlash(dir)))
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", dir, err)
	}
	set := map[string]bool{}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasPrefix(name, "design-") || !strings.HasSuffix(name, ".md") {
			continue
		}
		doc := path.Join(dir, name)
		src, err := os.ReadFile(filepath.Join(tree, filepath.FromSlash(doc)))
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", doc, err)
		}
		for _, id := range citedIDs(string(src)) {
			set[id] = true
		}
	}
	ids := make([]string, 0, len(set))
	for id := range set {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids, nil
}

// moduleSubdirectory reports whether doc is the README of a module
// subdirectory, docs/design/modules/<slug>/README.md.
func moduleSubdirectory(doc string) bool {
	return path.Base(doc) == "README.md" && path.Dir(path.Dir(doc)) == "docs/design/modules"
}

// reqToken matches a requirement id.
var reqToken = regexp.MustCompile(`REQ-[A-Za-z0-9]+(?:-[A-Za-z0-9]+)*`)

// citedIDs returns the requirement ids in text, expanding "X through Y" and
// "X to Y" ranges that share a prefix when the text between the two ids is
// exactly one of those words once backticks and spaces are removed.
func citedIDs(text string) []string {
	matches := reqToken.FindAllStringIndex(text, -1)
	set := map[string]bool{}
	for i, m := range matches {
		id := text[m[0]:m[1]]
		set[id] = true
		if i+1 >= len(matches) {
			continue
		}
		between := text[m[1]:matches[i+1][0]]
		between = strings.ReplaceAll(between, "`", "")
		between = strings.ReplaceAll(between, " ", "")
		if between != "through" && between != "to" {
			continue
		}
		lo, okLo := splitReq(id)
		hi, okHi := splitReq(text[matches[i+1][0]:matches[i+1][1]])
		if !okLo || !okHi || lo.prefix != hi.prefix || lo.n > hi.n || hi.n-lo.n >= 1000 {
			continue
		}
		width := lo.width
		if hi.width > width {
			width = hi.width
		}
		for n := lo.n; n <= hi.n; n++ {
			set[fmt.Sprintf("REQ-%s-%0*d", lo.prefix, width, n)] = true
		}
	}
	ids := make([]string, 0, len(set))
	for id := range set {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

// reqNumber is a requirement id split at its trailing number.
type reqNumber struct {
	prefix string
	n      int
	width  int
}

// splitReq splits REQ-<prefix>-<digits> into its parts.
func splitReq(id string) (reqNumber, bool) {
	rest := strings.TrimPrefix(id, "REQ-")
	i := strings.LastIndexByte(rest, '-')
	if i < 0 {
		return reqNumber{}, false
	}
	digits := rest[i+1:]
	if digits == "" {
		return reqNumber{}, false
	}
	n, err := strconv.Atoi(digits)
	if err != nil {
		return reqNumber{}, false
	}
	return reqNumber{prefix: rest[:i], n: n, width: len(digits)}, true
}

// moduleOfDir returns the module whose package directory is the nearest
// ancestor of dir, or the empty string.
func moduleOfDir(dir string, moduleByDir map[string]string) string {
	for cur := dir; ; cur = path.Dir(cur) {
		if name, ok := moduleByDir[cur]; ok {
			return name
		}
		if cur == "." || cur == "/" || cur == "" {
			return ""
		}
	}
}

// underProduct reports whether dir is a package the requirement chain covers.
func underProduct(dir string) bool {
	if strings.HasPrefix(dir, "internal/testkit") {
		return false
	}
	return dir == "internal" || dir == "cmd" || dir == "pkg" ||
		strings.HasPrefix(dir, "internal/") || strings.HasPrefix(dir, "cmd/") || strings.HasPrefix(dir, "pkg/")
}

// addRequirements adds the e2e and unit entries the requirement chain reaches
// for the changed package directories.
func addRequirements(in *inputs, s *Suggestion, dirs map[string]bool) error {
	rows, err := readModuleTable(in.tree)
	if err != nil {
		return err
	}
	moduleByDir := moduleDirsByPackage(rows, in.byDir)
	reqIDs, err := moduleRequirementIDs(in.tree, rows)
	if err != nil {
		return err
	}
	unitDecls, err := unitTestDecls(in.tree)
	if err != nil {
		return err
	}

	var changed []string
	for dir := range dirs {
		if underProduct(dir) {
			changed = append(changed, dir)
		}
	}
	sort.Strings(changed)

	for _, dir := range changed {
		module := moduleOfDir(dir, moduleByDir)
		if module == "" {
			s.addComment("no module maps " + dir)
			continue
		}
		ids := reqIDs[module]
		if len(ids) == 0 {
			s.addComment("module " + module + " cites no requirement: " + dir)
			continue
		}
		added := false
		for _, id := range ids {
			req, ok := in.reqByID[id]
			if !ok {
				continue
			}
			for _, c := range req.Tests {
				if addCitation(in, s, module, dir, id, c, unitDecls) {
					added = true
				}
			}
			for _, sh := range req.Shells {
				s.addComment("real-session workflow: requirement " + id + " cites " + sh)
			}
			for _, y := range req.YAMLs {
				s.addComment("real-session workflow: requirement " + id + " cites " + y)
			}
		}
		for name, pkgs := range in.e2e.e2eTests {
			for _, id := range ids {
				if !testMatchesReq(name, id) {
					continue
				}
				for _, pkg := range pkgs {
					s.addTest(E2ERound, pkg, name, "test name matches requirement "+id+" (module "+module+", changed package "+dir+")")
					added = true
				}
			}
		}
		if !added {
			s.addComment("module " + module + " requirements cite no test: " + dir)
		}
	}
	return nil
}

// addCitation adds the entry one cited test resolves to and reports whether it
// handled the citation, by adding an entry or a comment.
func addCitation(in *inputs, s *Suggestion, module, dir, id string, c reqcite.Citation, unitDecls map[string][]string) bool {
	reason := "requirement " + id + " (module " + module + ", changed package " + dir + ")"
	switch {
	case c.Repo:
		if pkgs := in.e2e.e2eTests[c.Name]; len(pkgs) > 0 {
			for _, pkg := range pkgs {
				s.addTest(E2ERound, pkg, c.Name, reason)
			}
			return true
		}
		added := false
		for _, d := range unitDecls[c.Name] {
			s.addTest(UnitRound, "./"+d, c.Name, reason)
			added = true
		}
		if added {
			return true
		}
		for _, f := range in.e2e.files {
			if f.Round == roundDarwin && containsString(f.Tests, c.Name) {
				s.addComment("macOS draft-PR CI: requirement " + id + " cites " + c.Name + " in " + f.Path)
				return true
			}
		}
		return false
	case c.Dir:
		if strings.HasPrefix(c.Path, "test/e2e") {
			return addE2ECited(in, s, c.Path, id, c, reason)
		}
		s.addTest(UnitRound, "./"+c.Path, c.Name, reason)
		return true
	default:
		if f := in.e2e.byFile[c.Path]; f != nil {
			switch f.Round {
			case roundE2E:
				if containsString(f.Tests, c.Name) {
					s.addTest(E2ERound, f.Package, c.Name, reason)
					return true
				}
				return false
			case roundDarwin:
				s.addComment("macOS draft-PR CI: requirement " + id + " cites " + c.Name + " in " + c.Path)
				return true
			default:
				s.addTest(UnitRound, f.Package, c.Name, reason)
				return true
			}
		}
		s.addTest(UnitRound, "./"+path.Dir(c.Path), c.Name, reason)
		return true
	}
}

// addE2ECited adds the entry a cited directory names in the round its file
// builds in: an e2e entry, a unit entry, or a comment for a darwin test.
func addE2ECited(in *inputs, s *Suggestion, dir, id string, c reqcite.Citation, reason string) bool {
	for _, f := range in.e2e.byDir[dir] {
		if f.Round == roundE2E && containsString(f.Tests, c.Name) {
			s.addTest(E2ERound, f.Package, c.Name, reason)
			return true
		}
	}
	for _, f := range in.e2e.byDir[dir] {
		if f.Round == roundUnit && containsString(f.Tests, c.Name) {
			s.addTest(UnitRound, f.Package, c.Name, reason)
			return true
		}
	}
	for _, f := range in.e2e.byDir[dir] {
		if f.Round == roundDarwin && containsString(f.Tests, c.Name) {
			s.addComment("macOS draft-PR CI: requirement " + id + " cites " + c.Name + " in " + dir)
			return true
		}
	}
	return false
}

// testMatchesReq reports whether a scenario test name carries a requirement id:
// TestREQ<Feature><nnn> followed by the end of the name or a non-digit.
func testMatchesReq(name, id string) bool {
	parts := strings.Split(id, "-")
	if len(parts) < 3 || parts[0] != "REQ" {
		return false
	}
	number := parts[len(parts)-1]
	if _, err := strconv.Atoi(number); err != nil {
		return false
	}
	prefix := "TestREQ" + camelFeature(parts[1:len(parts)-1]) + number
	if !strings.HasPrefix(name, prefix) {
		return false
	}
	rest := name[len(prefix):]
	if rest == "" {
		return true
	}
	return rest[0] < '0' || rest[0] > '9'
}

// camelFeature joins the parts of a requirement feature in CamelCase.
func camelFeature(parts []string) string {
	var b strings.Builder
	for _, part := range parts {
		if part == "" {
			continue
		}
		b.WriteString(strings.ToUpper(part[:1]))
		b.WriteString(part[1:])
	}
	return b.String()
}

// unitTestDecls returns, for every top-level test name in a unit test file, the
// package directories that declare it.
func unitTestDecls(tree string) (map[string][]string, error) {
	out := map[string][]string{}
	for _, root := range []string{"internal", "cmd", "pkg", "scripts"} {
		err := filepath.WalkDir(filepath.Join(tree, root), func(p string, entry os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() {
				if entry.Name() == "vendor" || entry.Name() == "testdata" || strings.HasPrefix(entry.Name(), ".") {
					return filepath.SkipDir
				}
				return nil
			}
			if !strings.HasSuffix(entry.Name(), "_test.go") {
				return nil
			}
			rel, err := filepath.Rel(tree, p)
			if err != nil {
				return err
			}
			rel = filepath.ToSlash(rel)
			names, err := topLevelTestNames(tree, rel)
			if err != nil {
				return err
			}
			dir := path.Dir(rel)
			for _, name := range names {
				out[name] = appendUnique(out[name], dir)
			}
			return nil
		})
		if err != nil && !os.IsNotExist(err) {
			return nil, err
		}
	}
	return out, nil
}
