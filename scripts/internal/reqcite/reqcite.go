// Package reqcite reads the E2E test lines of the requirements under
// docs/prd/features and resolves the tests they cite.
//
// It is the reader shared by scripts/check-requirement-tests, which states the
// citation grammar in its package comment, and scripts/scope-suggest. ParseSpans,
// PairLocations and ResolveAt expose the same pairing that check-requirement-tests
// applies, and Requirements returns, per requirement id, the tests its line cites
// with the file or directory each resolves to and the cited .sh and .yml paths.
package reqcite

import (
	"fmt"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

const (
	// PRDDir is the repository directory that holds the requirements files.
	PRDDir = "docs/prd/features"
	// TestPrefix begins an E2E test line.
	TestPrefix = "- **E2E test**"
	inLocation = " in "
)

var (
	locationText = regexp.MustCompile(`^[A-Za-z0-9_./-]+$`)
	fileSuffix   = regexp.MustCompile(`\.(go|sh|yml)$`)
	testNamePat  = regexp.MustCompile(`^Test[A-Za-z0-9_]+(/.*)?$`)
	reqHeading   = regexp.MustCompile(`^### (REQ-[A-Za-z0-9-]+)$`)
)

// Kind classifies a backtick code span of an E2E test line.
type Kind int

const (
	// Other is prose that the line does not cite.
	Other Kind = iota
	// File is a path ending .go, .sh or .yml.
	File
	// Dir is a repository directory that directly holds a _test.go file.
	Dir
	// Test is a test function name, with an optional subtest suffix.
	Test
)

// Span is one backtick code span of a line. Open and Shut are the byte offsets
// of its backticks in the line.
type Span struct {
	Text string
	Open int
	Shut int
	Kind Kind
}

// ParseSpans returns the backtick code spans of line, classified against root.
func ParseSpans(line, root string) []Span {
	var spans []Span
	for i := 0; i < len(line); {
		if line[i] != '`' {
			i++
			continue
		}
		j := strings.IndexByte(line[i+1:], '`')
		if j < 0 {
			break
		}
		j += i + 1
		text := line[i+1 : j]
		spans = append(spans, Span{Text: text, Open: i, Shut: j, Kind: Classify(text, root)})
		i = j + 1
	}
	return spans
}

// Classify returns the kind of a code span text, classified against root.
func Classify(text, root string) Kind {
	if locationText.MatchString(text) {
		if fileSuffix.MatchString(text) {
			return File
		}
		if testNamePat.MatchString(text) {
			return Test
		}
		if IsTestDir(root, text) {
			return Dir
		}
		return Other
	}
	if testNamePat.MatchString(text) {
		return Test
	}
	return Other
}

// IsTestDir reports whether rel names a directory in root that directly holds a
// _test.go file.
func IsTestDir(root, rel string) bool {
	abs := filepath.Join(root, filepath.FromSlash(rel))
	info, err := os.Stat(abs)
	if err != nil || !info.IsDir() {
		return false
	}
	entries, err := os.ReadDir(abs)
	if err != nil {
		return false
	}
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), "_test.go") {
			return true
		}
	}
	return false
}

// IsJoiner reports whether s joins the names of a run that an " in " location
// follows.
func IsJoiner(s string) bool {
	return s == ", " || s == " and " || s == ", and "
}

// ResolveAt returns the path a location span names and whether it is a
// directory. A file name without "/" is read in the directory of the nearest
// earlier location; without one it cannot be resolved.
func ResolveAt(spans []Span, i int) (string, bool, bool) {
	s := spans[i]
	switch s.Kind {
	case Dir:
		return s.Text, true, true
	case File:
		if strings.Contains(s.Text, "/") {
			return s.Text, false, true
		}
		for j := i - 1; j >= 0; j-- {
			if spans[j].Kind != File && spans[j].Kind != Dir {
				continue
			}
			p, isDir, ok := ResolveAt(spans, j)
			if !ok {
				return "", false, false
			}
			if isDir {
				return path.Join(p, s.Text), false, true
			}
			return path.Join(path.Dir(p), s.Text), false, true
		}
		return "", false, false
	}
	return "", false, false
}

// PairLocations returns, for each span, the index of the location a test name
// at that index resolves against: a run of names joined only by ", ", " and " or
// ", and " and directly followed by " in " and a location takes that location;
// otherwise a test takes the nearest earlier location; otherwise -1 for the
// whole repository. A non-test span, or a test that cannot be placed, is -2.
func PairLocations(spans []Span, line string) []int {
	locFor := make([]int, len(spans))
	for i := range locFor {
		locFor[i] = -2
	}
	for i := 0; i < len(spans); i++ {
		if spans[i].Kind != Test {
			continue
		}
		end := i
		for end+1 < len(spans) && spans[end+1].Kind == Test && IsJoiner(line[spans[end].Shut+1:spans[end+1].Open]) {
			end++
		}
		if end+1 < len(spans) && (spans[end+1].Kind == File || spans[end+1].Kind == Dir) && line[spans[end].Shut+1:spans[end+1].Open] == inLocation {
			for k := i; k <= end; k++ {
				locFor[k] = end + 1
			}
			i = end
		}
	}
	for i := range spans {
		if spans[i].Kind != Test || locFor[i] != -2 {
			continue
		}
		for j := i - 1; j >= 0; j-- {
			if spans[j].Kind == File || spans[j].Kind == Dir {
				locFor[i] = j
				break
			}
		}
		if locFor[i] == -2 {
			locFor[i] = -1
		}
	}
	return locFor
}

// Citation is one test a requirement cites and where the line resolves it: a
// repository file, a repository directory, or the whole repository.
type Citation struct {
	Name string
	Path string
	Dir  bool
	Repo bool
}

// Requirement is one requirement and the tests and scripts its E2E test line
// cites.
type Requirement struct {
	ID     string
	Tests  []Citation
	Shells []string
	YAMLs  []string
}

// Requirements reads the requirements under root and returns them ordered by
// id. It reports an error when the requirements directory cannot be read.
func Requirements(root string) ([]Requirement, error) {
	dir := filepath.Join(root, filepath.FromSlash(PRDDir))
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read %s: %w", PRDDir, err)
	}
	var names []string
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".md") {
			continue
		}
		names = append(names, entry.Name())
	}
	sort.Strings(names)

	byID := map[string]*Requirement{}
	for _, name := range names {
		src, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return nil, fmt.Errorf("read %s/%s: %w", PRDDir, name, err)
		}
		readFile(root, string(src), byID)
	}

	ids := make([]string, 0, len(byID))
	for id := range byID {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	out := make([]Requirement, 0, len(ids))
	for _, id := range ids {
		r := byID[id]
		sort.Slice(r.Tests, func(i, j int) bool {
			a, b := r.Tests[i], r.Tests[j]
			if a.Name != b.Name {
				return a.Name < b.Name
			}
			if a.Path != b.Path {
				return a.Path < b.Path
			}
			if a.Dir != b.Dir {
				return !a.Dir
			}
			return a.Repo && !b.Repo
		})
		r.Shells = sortedSet(r.Shells)
		r.YAMLs = sortedSet(r.YAMLs)
		out = append(out, *r)
	}
	return out, nil
}

// readFile adds the citations of one requirements file to byID.
func readFile(root, src string, byID map[string]*Requirement) {
	var req string
	for _, line := range strings.Split(src, "\n") {
		if m := reqHeading.FindStringSubmatch(line); m != nil {
			req = m[1]
			continue
		}
		if req == "" || !strings.HasPrefix(line, TestPrefix) {
			continue
		}
		r := byID[req]
		if r == nil {
			r = &Requirement{ID: req}
			byID[req] = r
		}
		addLine(root, line, r)
	}
}

// addLine adds the citations of one E2E test line to r.
func addLine(root, line string, r *Requirement) {
	spans := ParseSpans(line, root)

	for i := range spans {
		if spans[i].Kind != File {
			continue
		}
		p, isDir, ok := ResolveAt(spans, i)
		if !ok || isDir {
			continue
		}
		switch {
		case strings.HasSuffix(p, ".sh"):
			r.Shells = append(r.Shells, p)
		case strings.HasSuffix(p, ".yml"):
			r.YAMLs = append(r.YAMLs, p)
		}
	}

	locFor := PairLocations(spans, line)

	for i := range spans {
		if spans[i].Kind != Test {
			continue
		}
		name := spans[i].Text
		if k := strings.IndexByte(name, '/'); k >= 0 {
			name = name[:k]
		}
		if locFor[i] == -1 {
			r.Tests = append(r.Tests, Citation{Name: name, Repo: true})
			continue
		}
		p, isDir, ok := ResolveAt(spans, locFor[i])
		if !ok {
			continue
		}
		if isDir {
			r.Tests = append(r.Tests, Citation{Name: name, Path: p, Dir: true})
		} else {
			r.Tests = append(r.Tests, Citation{Name: name, Path: p})
		}
	}
}

func sortedSet(items []string) []string {
	if len(items) == 0 {
		return nil
	}
	seen := map[string]bool{}
	for _, s := range items {
		seen[s] = true
	}
	out := make([]string, 0, len(seen))
	for s := range seen {
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}
