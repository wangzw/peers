// Command check-recursive-delete enforces the rule that a recursive deletion
// names only fixed literal absolute paths. The rule is recorded in
// docs/adr/adr-recursive-deletion-names-fixed-paths.md and in CLAUDE.md,
// "Recursive deletion".
//
// A recursive deletion is rm with -r, -R or --recursive in any spelling,
// directly, through sudo, xargs or find -exec, or inside a trap or sh -c
// script, and find ... -delete. Its operands may contain no variable, command
// substitution, tilde or glob and may not be relative. There is no exemption
// marker.
//
// The checker reads only the tree. It scans Makefiles (recipe lines and
// variable values), shell scripts, workflow and composite-action run blocks,
// compose commands, Dockerfile instructions, the scripts of a package.json and
// the hatch script tables of a pyproject.toml, and Go code that runs rm as an
// argument list. Directory names that hold dependencies or caches, such as
// node_modules, .venv and __pycache__, and the SDKs' build and coverage
// directories, are left alone.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

// finding is one recursive deletion of a composed path.
type finding struct {
	file   string
	line   int
	reason string
	text   string
}

// finalLine is the summary printed after the findings.
const finalLine = "a recursive deletion (rm -r, find -delete) may name only fixed literal absolute paths. Create a directory that must start empty with mktemp -d, remove a temporary directory's files by name with rm -f under a ${dir:?} guard and the directory with rmdir, or run the work under scripts/tempdir-run. There is no exemption."

// skipDirs are root-relative directories the rule leaves alone.
var skipDirs = []string{
	".git", ".claude", ".workflow", ".tmp", ".site-build", ".cover", "dist",
	"docs", "third_party", "vendor",
	"sdk/python/dist", "sdk/python/htmlcov",
	"sdk/typescript/dist", "sdk/typescript/build", "sdk/typescript/prebuilds",
	"sdk/typescript/coverage",
	"scripts/check-recursive-delete",
}

// skipNames are directory names the rule leaves alone at any depth. The SDKs'
// dependency and cache directories take these names.
var skipNames = map[string]bool{
	"node_modules": true,
	".venv":        true,
	"__pycache__":  true,
}

func main() {
	root := flag.String("root", ".", "directory to scan from")
	flag.Parse()
	n, err := run(*root, os.Stderr)
	if err != nil {
		printf(os.Stderr, "check-recursive-delete: %v\n", err)
		os.Exit(1)
	}
	if n == 0 {
		os.Exit(0)
	}
	printf(os.Stderr, "check-recursive-delete: %d finding(s); %s\n", n, finalLine)
	os.Exit(1)
}

// printf writes one line and ignores the error, as a closed stderr is not a
// finding.
func printf(w io.Writer, format string, args ...any) {
	_, _ = fmt.Fprintf(w, format, args...)
}

// run scans root, prints the findings to out and returns how many there are.
func run(root string, out io.Writer) (int, error) {
	var findings []finding
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, rerr := filepath.Rel(root, p)
		if rerr != nil {
			return rerr
		}
		rel = filepath.ToSlash(rel)
		if d.IsDir() {
			if rel == "." {
				return nil
			}
			if skipRel(rel) {
				return filepath.SkipDir
			}
			return nil
		}
		found, serr := scanOne(rel, p)
		if serr != nil {
			return serr
		}
		findings = append(findings, found...)
		return nil
	})
	if err != nil {
		return 0, err
	}
	findings = dedupe(findings)
	sortFindings(findings)
	for _, f := range findings {
		printf(out, "%s:%d: %s: %s\n", f.file, f.line, f.reason, f.text)
	}
	return len(findings), nil
}

// skipRel reports whether rel is under a skipped directory.
func skipRel(rel string) bool {
	for _, skip := range skipDirs {
		if rel == skip || strings.HasPrefix(rel, skip+"/") {
			return true
		}
	}
	for _, part := range strings.Split(rel, "/") {
		if skipNames[part] {
			return true
		}
	}
	return false
}

// scanOne dispatches one file to its scanner by name.
func scanOne(rel, full string) ([]finding, error) {
	switch {
	case isMakefile(rel):
		data, err := os.ReadFile(full)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", rel, err)
		}
		return scanMakefile(rel, data)
	case strings.HasSuffix(rel, ".go"):
		data, err := os.ReadFile(full)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", rel, err)
		}
		return scanGoFile(rel, data)
	case path.Base(rel) == "package.json":
		data, err := os.ReadFile(full)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", rel, err)
		}
		return scanPackageJSON(rel, data)
	case path.Base(rel) == "pyproject.toml":
		data, err := os.ReadFile(full)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", rel, err)
		}
		return scanPyproject(rel, data)
	case isShellFile(rel):
		data, err := os.ReadFile(full)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", rel, err)
		}
		return analyzeShellParts(rel, allLines(data)), nil
	case isWorkflowPath(rel):
		data, err := os.ReadFile(full)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", rel, err)
		}
		return scanWorkflow(rel, data)
	case isDockerfile(rel):
		data, err := os.ReadFile(full)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", rel, err)
		}
		return scanDockerfile(rel, data)
	case isYAML(rel):
		data, err := os.ReadFile(full)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", rel, err)
		}
		if isComposeNamed(rel) || yamlHasServices(data) {
			return scanCompose(rel, data)
		}
		return nil, nil
	case extensionless(rel):
		data, err := os.ReadFile(full)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", rel, err)
		}
		if strings.HasPrefix(string(data), "#!") {
			return analyzeShellParts(rel, allLines(data)), nil
		}
	}
	return nil, nil
}

func isMakefile(rel string) bool {
	base := path.Base(rel)
	return base == "Makefile" || base == "GNUmakefile" || strings.HasSuffix(base, ".mk")
}

func isShellFile(rel string) bool {
	base := path.Base(rel)
	return strings.HasSuffix(base, ".sh") || strings.HasSuffix(base, ".bash")
}

func extensionless(rel string) bool {
	if !strings.HasPrefix(rel, "scripts/") && !strings.HasPrefix(rel, "test/") {
		return false
	}
	base := path.Base(rel)
	return path.Ext(base) == "" && base != "Makefile"
}

func isYAML(rel string) bool {
	base := path.Base(rel)
	return strings.HasSuffix(base, ".yaml") || strings.HasSuffix(base, ".yml")
}

func isWorkflowPath(rel string) bool {
	base := path.Base(rel)
	if strings.HasPrefix(rel, ".github/workflows/") {
		return strings.HasSuffix(base, ".yml") || strings.HasSuffix(base, ".yaml")
	}
	if strings.HasPrefix(rel, ".github/actions/") {
		return base == "action.yml" || base == "action.yaml"
	}
	return false
}

func isDockerfile(rel string) bool {
	base := path.Base(rel)
	return base == "Dockerfile" || strings.HasPrefix(base, "Dockerfile.") || strings.HasSuffix(base, ".Dockerfile")
}

func isComposeNamed(rel string) bool {
	base := path.Base(rel)
	if base == "compose.yaml" || base == "compose.yml" ||
		strings.HasPrefix(base, "docker-compose.") {
		return true
	}
	return strings.Contains(rel, "compose/") && (strings.HasSuffix(base, ".yaml") || strings.HasSuffix(base, ".yml"))
}

// yamlHasServices reports whether a YAML document has a top-level services key.
func yamlHasServices(data []byte) bool {
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return false
	}
	if len(doc.Content) == 0 || doc.Content[0].Kind != yaml.MappingNode {
		return false
	}
	return hasKey(doc.Content[0], "services")
}

func hasKey(node *yaml.Node, key string) bool {
	for i := 0; i+1 < len(node.Content); i += 2 {
		if node.Content[i].Value == key {
			return true
		}
	}
	return false
}

// physLine is one physical source line with its number.
type physLine struct {
	line int
	text string
}

func allLines(data []byte) []physLine {
	text := strings.ReplaceAll(string(data), "\r\n", "\n")
	lines := strings.Split(text, "\n")
	out := make([]physLine, len(lines))
	for i, line := range lines {
		out[i] = physLine{line: i + 1, text: line}
	}
	return out
}

// shellWord is one command word with the physical line it started on.
type shellWord struct {
	text string
	line int
}

// shellCommands joins backslash continuations and returns the commands, each
// word carrying the line it started on. Command substitutions, backtick bodies
// and here-document bodies are tokenized as commands as well, so a deletion
// inside one is found. The tokenizer reads a here-document body on its own, so
// an apostrophe in prose does not swallow the commands after the document.
func shellCommands(parts []physLine) [][]shellWord {
	return tokenizeLines(parts)
}

// tokenizeLines maps every physical line and tokenizes the text. Newlines stay
// in the text so the tokenizer decides where a backslash continues a line. A
// here-document body whose delimiter is quoted is cut on physical lines; one
// whose delimiter is unquoted is cut after a backslash-newline joins a line
// with the next.
func tokenizeLines(parts []physLine) [][]shellWord {
	var text strings.Builder
	var lineOf []int
	for _, part := range parts {
		body := strings.TrimRight(part.text, " \t\r")
		text.WriteString(body)
		for range len(body) {
			lineOf = append(lineOf, part.line)
		}
		text.WriteByte('\n')
		lineOf = append(lineOf, part.line)
	}
	return tokenizeShell(text.String(), lineOf)
}

// escapedAt reports whether the character at text[pos] is literal because an
// odd number of backslashes precedes it.
func escapedAt(text string, pos int) bool {
	n := 0
	for pos-n-1 >= 0 && text[pos-n-1] == '\\' {
		n++
	}
	return n%2 == 1
}

// heredocSpec is a here-document operator the tokenizer recognized: the
// delimiter, whether <<- strips leading tabs from the body's closing line, and
// whether the delimiter was quoted, so the body is read literally.
type heredocSpec struct {
	delim     string
	stripTabs bool
	quoted    bool
}

// skipLineContinuations returns the index of the first character at or after
// pos that is not part of a backslash-newline continuation. A backslash the
// shell treats as an escape character has an even number of backslashes before
// it; one preceded by an odd number is itself escaped and does not continue
// the line.
func skipLineContinuations(text string, pos int) int {
	for pos+1 < len(text) && text[pos] == '\\' && text[pos+1] == '\n' && !escapedAt(text, pos) {
		pos += 2
	}
	return pos
}

// heredocOperatorAt reports whether the '<' at text[i] begins a here-document
// operator and parses it. Only exactly two '<' in a row start one, so the last
// two of '<<<' and the second '<' of a pair do not; a '<' escaped by a
// backslash is literal and does not join the run. A backslash-newline is a
// line continuation the shell removes before parsing, so it may stand between
// the two '<' or between the operator and its delimiter. A << inside
// arithmetic text is a shift, not a here-document.
func heredocOperatorAt(text string, i int, arith bool) (heredocSpec, int, bool) {
	if arith || text[i] != '<' {
		return heredocSpec{}, 0, false
	}
	second := skipLineContinuations(text, i+1)
	if second >= len(text) || text[second] != '<' {
		return heredocSpec{}, 0, false
	}
	if i > 0 && text[i-1] == '<' && !escapedAt(text, i-1) {
		return heredocSpec{}, 0, false
	}
	if after := skipLineContinuations(text, second+1); after < len(text) && text[after] == '<' {
		return heredocSpec{}, 0, false
	}
	return parseHeredocOperator(text, second)
}

// parseHeredocOperator reads the here-document operator whose second '<' is at
// text[second], a position the tokenizer has decided is command text. It
// returns the delimiter, whether <<- strips tabs, and the index just past the
// delimiter. A backslash-newline anywhere in the operator is skipped, while a
// backslash before any other character quotes the delimiter. ok is false for a
// << with no delimiter, which is not a here-document.
func parseHeredocOperator(text string, second int) (heredocSpec, int, bool) {
	var spec heredocSpec
	j := skipLineContinuations(text, second+1)
	if j < len(text) && text[j] == '-' {
		spec.stripTabs = true
		j++
	}
	for {
		j = skipLineContinuations(text, j)
		if j >= len(text) || (text[j] != ' ' && text[j] != '\t') {
			break
		}
		j++
	}
	var quote byte
	if j < len(text) && (text[j] == '\'' || text[j] == '"') {
		quote = text[j]
		j++
	} else if j+1 < len(text) && text[j] == '\\' && text[j+1] != '\n' {
		// A backslash quotes the delimiter and turns off expansion, as a
		// quoted delimiter does; it has no closing character.
		quote = '\\'
		j++
	}
	start := j
	for j < len(text) && isDelimiterChar(text[j]) {
		j++
	}
	if j == start {
		return heredocSpec{}, 0, false
	}
	spec.delim = text[start:j]
	spec.quoted = quote != 0
	if (quote == '\'' || quote == '"') && j < len(text) && text[j] == quote {
		j++
	}
	return spec, j, true
}

// consumeHeredocBody returns the body of the here-document whose delimiter is
// spec.delim, starting at text[start] (just past the newline that ends the
// operator line). It returns the body text with its line map, and the index
// just past the closing delimiter line. A document with no closing delimiter
// runs to the end of the text.
func consumeHeredocBody(text string, lineOf []int, start int, spec heredocSpec) (string, []int, int) {
	end, next := heredocBoundary(text, start, spec)
	body := text[start:end]
	var bodyLines []int
	if len(lineOf) > 0 {
		last := lineOf[len(lineOf)-1]
		bodyLines = make([]int, 0, len(body))
		for i := start; i < end; i++ {
			if i < len(lineOf) {
				bodyLines = append(bodyLines, lineOf[i])
			} else {
				bodyLines = append(bodyLines, last)
			}
		}
	}
	return body, bodyLines, next
}

// heredocBoundary returns the index where a here-document body ends, at the
// start of its closing delimiter line, and the index just past that line. A
// quoted delimiter is matched on physical lines. An unquoted delimiter is
// matched after a backslash-newline joins its line with the next, as bash does,
// so the body does not end before its closing line.
func heredocBoundary(text string, start int, spec heredocSpec) (end, next int) {
	i := start
	for i < len(text) {
		var logical strings.Builder
		lineEnd := len(text)
		for j := i; j < len(text); {
			c := text[j]
			if spec.quoted {
				if c == '\n' {
					lineEnd = j
					break
				}
				logical.WriteByte(c)
				j++
				continue
			}
			if c == '\\' && j+1 < len(text) {
				switch text[j+1] {
				case '\n':
					j += 2
					continue
				case '$', '`', '\\':
					logical.WriteByte(text[j+1])
					j += 2
					continue
				}
			}
			if c == '\n' {
				lineEnd = j
				break
			}
			logical.WriteByte(c)
			j++
		}
		check := logical.String()
		if spec.stripTabs {
			check = strings.TrimLeft(check, "\t")
		}
		if strings.TrimSpace(check) == spec.delim {
			next = lineEnd
			if next < len(text) && text[next] == '\n' {
				next++
			}
			return i, next
		}
		if lineEnd >= len(text) {
			break
		}
		i = lineEnd + 1
	}
	return len(text), len(text)
}

func isDelimiterChar(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '.' || c == '-'
}

// tokenizeShell splits shell text into commands. Quotes are removed but the
// characters that make a path composed ($, backtick, ~, *, ?, [, {, }) stay in
// the word. $() and backtick bodies are tokenized separately and their words
// are not part of the containing word.
func tokenizeShell(text string, lineOf []int) [][]shellWord {
	commands, _ := tokenizeShellDocs(text, lineOf)
	return commands
}

// tokenizeArith tokenizes arithmetic text, where << is a shift and not a
// here-document operator.
func tokenizeArith(text string, lineOf []int) [][]shellWord {
	commands, _ := tokenizeShellDocsMode(text, lineOf, true)
	return commands
}

// tokenizeShellDocs is tokenizeShell and also reports the here-documents it
// recognized at its own level. A << is a here-document only where the scan is
// reading command text, so one inside a quoted word, a comment, a command
// substitution, a backtick or an arithmetic expansion is not. The body is read
// from the same scan, so the quote, comment and substitution state that carries
// across a line is the tokenizer's own and cannot disagree with it.
func tokenizeShellDocs(text string, lineOf []int) ([][]shellWord, []heredocSpec) {
	return tokenizeShellDocsMode(text, lineOf, false)
}

// tokenizeShellDocsMode is tokenizeShellDocs with arithmetic text selected, so
// a << in it is never read as a here-document.
func tokenizeShellDocsMode(text string, lineOf []int, arith bool) ([][]shellWord, []heredocSpec) {
	var commands [][]shellWord
	var docs []heredocSpec
	var current []shellWord
	var b strings.Builder
	var pending []heredocSpec
	startLine := 0
	haveWord := false
	lineAt := func(i int) int {
		if i < len(lineOf) {
			return lineOf[i]
		}
		if len(lineOf) > 0 {
			return lineOf[len(lineOf)-1]
		}
		return 0
	}
	start := func(i int) {
		if !haveWord {
			startLine = lineAt(i)
			haveWord = true
		}
	}
	flush := func() {
		if haveWord {
			current = append(current, shellWord{text: b.String(), line: startLine})
			b.Reset()
			haveWord = false
		}
	}
	end := func() {
		flush()
		if len(current) > 0 {
			commands = append(commands, current)
			current = nil
		}
	}
	i := 0
	for i < len(text) {
		c := text[i]
		switch c {
		case '\n':
			end()
			if len(pending) > 0 {
				pos := i + 1
				for _, spec := range pending {
					body, bodyLines, next := consumeHeredocBody(text, lineOf, pos, spec)
					if body != "" {
						bodyCommands, _ := tokenizeShellDocs(body, bodyLines)
						commands = append(commands, bodyCommands...)
					}
					pos = next
				}
				pending = nil
				i = pos
				continue
			}
			i++
		case ';', '&', '|':
			end()
			if (c == '&' || c == '|') && i+1 < len(text) && text[i+1] == c {
				i++
			}
			i++
		case ' ', '\t', '\r':
			flush()
			i++
		case '#':
			if !haveWord {
				for i < len(text) {
					if text[i] == '\n' {
						if i > 0 && text[i-1] == '\\' {
							i++
							continue
						}
						break
					}
					i++
				}
			} else {
				b.WriteByte(c)
				i++
			}
		case '(':
			if inner, stop, ok := arithSpanAt(text, i); ok {
				end()
				commands = append(commands, tokenizeArith(text[inner:stop-2], sliceLines(lineOf, inner, stop-2))...)
				i = stop
				continue
			}
			end()
			i++
		case ')':
			end()
			i++
		case '{', '}':
			if !haveWord && (i+1 >= len(text) || isShellSeparator(text[i+1])) {
				current = append(current, shellWord{text: string(c), line: lineAt(i)})
				i++
			} else {
				start(i)
				b.WriteByte(c)
				i++
			}
		case '$':
			start(i)
			if inner, stop, ok := arithSpanAt(text, i); ok {
				b.WriteString("$()")
				if stop-2 > inner {
					commands = append(commands, tokenizeArith(text[inner:stop-2], sliceLines(lineOf, inner, stop-2))...)
				}
				i = stop
				continue
			}
			if i+1 < len(text) && text[i+1] == '(' {
				if k := matchParen(text, i+1); k > 0 {
					b.WriteString("$()")
					commands = append(commands, tokenizeShell(text[i+2:k], sliceLines(lineOf, i+2, k))...)
					i = k + 1
					continue
				}
			}
			b.WriteByte(c)
			i++
		case '`':
			start(i)
			if k := matchBacktick(text, i); k > 0 {
				b.WriteByte('`')
				commands = append(commands, tokenizeShell(text[i+1:k], sliceLines(lineOf, i+1, k))...)
				b.WriteByte('`')
				i = k + 1
				continue
			}
			b.WriteByte(c)
			i++
		case '\'':
			start(i)
			j := i + 1
			for j < len(text) && text[j] != '\'' {
				if text[j] == '\\' && j+1 < len(text) && text[j+1] == '\n' {
					j += 2
					continue
				}
				j++
			}
			b.WriteString(text[i+1 : j])
			i = j + 1
		case '"':
			start(i)
			j := i + 1
			for j < len(text) && text[j] != '"' {
				if text[j] == '\\' && j+1 < len(text) {
					if text[j+1] != '\n' {
						b.WriteByte(text[j+1])
					}
					j += 2
					continue
				}
				if text[j] == '$' && j+1 < len(text) && text[j+1] == '(' {
					if k := matchParen(text, j+1); k > 0 {
						b.WriteString("$()")
						commands = append(commands, tokenizeShell(text[j+2:k], sliceLines(lineOf, j+2, k))...)
						j = k + 1
						continue
					}
				}
				if text[j] == '`' {
					if k := matchBacktick(text, j); k > 0 {
						b.WriteByte('`')
						commands = append(commands, tokenizeShell(text[j+1:k], sliceLines(lineOf, j+1, k))...)
						b.WriteByte('`')
						j = k + 1
						continue
					}
				}
				b.WriteByte(text[j])
				j++
			}
			i = j + 1
		case '\\':
			if i+1 < len(text) && text[i+1] != '\n' {
				start(i)
				b.WriteByte(text[i+1])
				i += 2
			} else if i+1 < len(text) {
				// A backslash-newline continues the line and is dropped.
				i += 2
			} else {
				i++
			}
		case '<':
			start(i)
			if spec, next, ok := heredocOperatorAt(text, i, arith); ok {
				b.WriteString(text[i:next])
				pending = append(pending, spec)
				docs = append(docs, spec)
				i = next
				continue
			}
			run := i
			for run < len(text) && text[run] == '<' {
				run++
			}
			b.WriteString(text[i:run])
			i = run
		default:
			start(i)
			b.WriteByte(c)
			i++
		}
	}
	end()
	return commands, docs
}

// firstHeredoc returns the first here-document operator tokenizeShellDocs
// recognizes in text. dockerInstructions uses it to attach a RUN heredoc body
// to its instruction.
func firstHeredoc(text string) (heredocSpec, bool) {
	lineOf := make([]int, len(text))
	_, docs := tokenizeShellDocs(text, lineOf)
	if len(docs) == 0 {
		return heredocSpec{}, false
	}
	return docs[0], true
}

func isShellSeparator(c byte) bool {
	switch c {
	case ' ', '\t', '\r', '\n', ';', '&', '|', '(', ')', '<', '>':
		return true
	}
	return false
}

// arithSpan reports whether the parenthesis at open starts an arithmetic
// expansion ((...)) and returns the index just past its closing '))'. Without
// the second closing parenthesis it is a subshell or a command substitution.
func arithSpan(text string, open int) (int, bool) {
	if open+1 >= len(text) || text[open] != '(' || text[open+1] != '(' {
		return 0, false
	}
	k := matchParen(text, open)
	if k <= open+1 || text[k] != ')' || text[k-1] != ')' {
		return 0, false
	}
	return k + 1, true
}

// arithStartAt reports whether the two '(' at text[i] begin a bare arithmetic
// command ((...)). bash reads a (( directly after a word, whether for, while,
// until, if, do, then, else, elif or any other, only as that command, and a
// (( at the start of a word is that command too, so any (( that closes with
// '))' is arithmetic.
func arithStartAt(text string, i int) bool {
	return i+1 < len(text) && text[i] == '(' && text[i+1] == '('
}

// arithSpanAt reports an arithmetic section that begins at text[i], either the
// expansion $((...)) or a bare ((...) arithStartAt admits. It returns the index
// of the first character inside the parentheses and the index just past the
// closing '))'. The tokenizer uses this one report, so a << inside arithmetic
// is never read as a here-document.
func arithSpanAt(text string, i int) (inner, end int, ok bool) {
	if i+2 < len(text) && text[i] == '$' && text[i+1] == '(' && text[i+2] == '(' {
		if stop, ok := arithSpan(text, i+1); ok {
			return i + 3, stop, true
		}
		return 0, 0, false
	}
	if arithStartAt(text, i) {
		if stop, ok := arithSpan(text, i); ok {
			return i + 2, stop, true
		}
	}
	return 0, 0, false
}

// matchParen returns the index of the parenthesis closing the one at open,
// skipping quoted text and counting nested substitutions.
func matchParen(text string, open int) int {
	depth := 0
	for i := open; i < len(text); i++ {
		switch text[i] {
		case '\'':
			for i++; i < len(text) && text[i] != '\''; i++ {
			}
		case '"':
			for i++; i < len(text) && text[i] != '"'; i++ {
				if text[i] == '\\' {
					i++
				}
			}
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

// matchBacktick returns the index of the backtick closing the one at open.
func matchBacktick(text string, open int) int {
	for i := open + 1; i < len(text); i++ {
		if text[i] == '\\' {
			i++
			continue
		}
		if text[i] == '`' {
			return i
		}
	}
	return -1
}

// sliceLines returns the line map for text[start:end].
func sliceLines(lineOf []int, start, end int) []int {
	n := end - start
	if n <= 0 {
		return nil
	}
	last := 0
	if len(lineOf) > 0 {
		last = lineOf[len(lineOf)-1]
	}
	out := make([]int, n)
	for i := range n {
		if src := start + i; src < len(lineOf) {
			out[i] = lineOf[src]
		} else {
			out[i] = last
		}
	}
	return out
}

// analyzeShellParts analyzes physical lines as shell.
func analyzeShellParts(rel string, parts []physLine) []finding {
	return analyzeCommands(rel, shellCommands(parts))
}

// analyzeText analyzes one shell string whose words all sit on LINE.
func analyzeText(rel, text string, line int) []finding {
	lineOf := make([]int, len(text))
	for i := range lineOf {
		lineOf[i] = line
	}
	return analyzeCommands(rel, tokenizeShell(text, lineOf))
}

// analyzeCommands finds every recursive deletion in the commands.
func analyzeCommands(rel string, commands [][]shellWord) []finding {
	var out []finding
	for _, cmd := range commands {
		prog := shellCommandStart(cmd)
		if prog >= len(cmd) {
			continue
		}
		name := baseName(cmd[prog].text)
		switch name {
		case "rm":
			out = append(out, analyzeRM(rel, cmd[prog:])...)
		case "find":
			out = append(out, analyzeFind(rel, cmd[prog:])...)
		case "xargs":
			out = append(out, analyzeXargs(rel, cmd[prog:])...)
		case "trap":
			for _, arg := range cmd[prog+1:] {
				if isOption(arg.text) {
					continue
				}
				out = append(out, analyzeText(rel, arg.text, arg.line)...)
			}
		case "sh", "bash", "dash", "zsh", "ksh":
			if script, ok := shellScriptArg(cmd[prog+1:]); ok {
				out = append(out, analyzeText(rel, script.text, script.line)...)
			}
		case "shell":
			// Makefile's $(shell ...) wraps a command in the shell function.
			out = append(out, analyzeCommands(rel, [][]shellWord{cmd[prog+1:]})...)
		case "eval":
			var script strings.Builder
			for _, arg := range cmd[prog+1:] {
				script.WriteString(arg.text)
				script.WriteByte(' ')
			}
			out = append(out, analyzeText(rel, script.String(), cmd[prog].line)...)
		}
	}
	return out
}

// containsRecursiveDelete reports whether text holds a recursive rm or a
// find -delete command, whatever its operands.
func containsRecursiveDelete(text string) bool {
	lineOf := make([]int, len(text))
	for _, cmd := range tokenizeShell(text, lineOf) {
		prog := shellCommandStart(cmd)
		if prog >= len(cmd) {
			continue
		}
		switch baseName(cmd[prog].text) {
		case "rm":
			if hasRecursiveFlag(cmd[prog+1:]) {
				return true
			}
		case "find":
			for _, w := range cmd[prog+1:] {
				if w.text == "-delete" {
					return true
				}
			}
		}
	}
	return false
}

// shellCommandStart returns the index of the command word, skipping
// assignments, keywords and the command wrappers.
func shellCommandStart(words []shellWord) int {
	i := 0
	for i < len(words) {
		w := words[i].text
		name := baseName(w)
		switch {
		case w == "":
			i++
		case isAssignment(w):
			i++
		case name == "sudo" || name == "doas":
			i++
			i = skipOptionsText(words, i, sudoArgFlags)
		case name == "timeout":
			i++
			i = skipOptionsText(words, i, timeoutArgFlags)
			if i < len(words) && !isOption(words[i].text) {
				i++
			}
		case name == "env":
			i++
			i = skipOptionsText(words, i, wrapperArgFlags)
			for i < len(words) && isAssignment(words[i].text) {
				i++
			}
		case name == "command" || name == "exec" || name == "nohup" || name == "nice" || name == "time":
			i++
			i = skipOptionsText(words, i, wrapperArgFlags)
		case name == "docker":
			i = skipDockerExecText(words, i)
		case name == "function":
			// Skip the keyword and the function's name, so the body's first
			// command is found.
			i++
			if i < len(words) {
				i++
			}
		case w == "if" || w == "elif" || w == "while" || w == "until":
			i++
		case name == "then" || name == "do" || name == "else" || name == "{" || name == "}" || name == "!":
			i++
		default:
			return i
		}
	}
	return i
}

// skipOptionsText skips options, consuming the next word for a flag that takes
// one.
func skipOptionsText(words []shellWord, i int, takesArg map[string]bool) int {
	for i < len(words) && isOption(words[i].text) {
		flag := words[i].text
		i++
		if takesArg[flag] && i < len(words) {
			i++
		}
	}
	return i
}

// skipDockerExecText skips docker [compose] exec [options] <container>.
func skipDockerExecText(words []shellWord, i int) int {
	i++
	if i < len(words) && words[i].text == "container" {
		i++
	}
	if i < len(words) && words[i].text == "compose" {
		i++
		i = skipOptionsText(words, i, composeArgFlags)
		if i >= len(words) || words[i].text != "exec" {
			return i
		}
		i++
	} else if i < len(words) && words[i].text == "exec" {
		i++
	} else {
		return i
	}
	i = skipOptionsText(words, i, dockerArgFlags)
	if i < len(words) {
		i++
	}
	return i
}

var (
	sudoArgFlags = map[string]bool{
		"-u": true, "--user": true, "-g": true, "--group": true, "-p": true,
		"--prompt": true, "-C": true, "--close-from": true, "-r": true, "--role": true,
		"-t": true, "--type": true, "-U": true, "--other-user": true, "-T": true,
		"--command-timeout": true,
	}
	timeoutArgFlags = map[string]bool{
		"-s": true, "--signal": true, "-k": true, "--kill-after": true,
	}
	wrapperArgFlags = map[string]bool{
		"-u": true, "-n": true, "-a": true, "-I": true, "-P": true, "-L": true,
		"-s": true, "-d": true, "-E": true, "-e": true, "-o": true, "-c": true,
		"--replace": true, "--max-args": true, "--max-procs": true, "--delimiter": true,
		"--arg-file": true, "--eof": true,
	}
	// xargsArgFlags lists the xargs options that take an argument. Options
	// without one, such as -o, -r and -0, must not consume the command word
	// that follows them; -J is the BSD spelling of -I.
	xargsArgFlags = map[string]bool{
		"-a": true, "--arg-file": true,
		"-d": true, "--delimiter": true,
		"-E": true, "--eof": true,
		"-I": true, "--replace": true,
		"-J": true,
		"-L": true, "--max-lines": true,
		"-n": true, "--max-args": true,
		"-P": true, "--max-procs": true,
		"-s": true, "--max-chars": true,
		"--process-slot-var": true,
	}
	dockerArgFlags = map[string]bool{
		"-u": true, "--user": true, "-e": true, "--env": true, "-w": true,
		"--workdir": true, "--cap-add": true, "--network": true, "--sysctl": true,
	}
	composeArgFlags = map[string]bool{
		"-f": true, "--file": true, "-p": true, "--project-name": true,
		"--project-directory": true, "--env-file": true, "--profile": true,
		"--ansi": true, "--log-level": true, "--parallel": true,
		"--progress": true, "-H": true, "--host": true, "--context": true,
	}
)

func isOption(w string) bool {
	return len(w) > 1 && strings.HasPrefix(w, "-")
}

// isAssignment reports a word of the form NAME=value. A word that starts with a
// failure, such as a Makefile call expansion before tmp=..., still counts at
// command position, so the command after it is found.
func isAssignment(w string) bool {
	if strings.HasPrefix(w, "-") {
		return false
	}
	return strings.Contains(w, "=")
}

func baseName(w string) string {
	return path.Base(w)
}

// analyzeRM checks one rm command whose program is words[0].
func analyzeRM(rel string, words []shellWord) []finding {
	args := words[1:]
	afterDoubleDash := false
	recursive := false
	redirTarget := false
	var operands []shellWord
	for _, a := range args {
		if redirTarget {
			redirTarget = false
			continue
		}
		if !afterDoubleDash {
			if a.text == "--" {
				afterDoubleDash = true
				continue
			}
			if needsTarget := redirectionTarget(a.text); needsTarget >= 0 {
				redirTarget = needsTarget == 1
				continue
			}
			if isOption(a.text) {
				if isRecursiveFlag(a.text) {
					recursive = true
				}
				continue
			}
		}
		operands = append(operands, a)
	}
	if !recursive {
		return nil
	}
	if len(operands) == 0 {
		return []finding{{file: rel, line: words[0].line, reason: "no path", text: commandText(words)}}
	}
	for _, op := range operands {
		if canBeFixed(op.text) {
			continue
		}
		return []finding{{file: rel, line: op.line, reason: reasonFor(op.text), text: commandText(words)}}
	}
	return nil
}

// redirectionTarget reports whether w is a redirection. It returns 0 for a
// redirection that carries its target, 1 for one that takes the next word, and
// -1 for a word that is not a redirection.
func redirectionTarget(w string) int {
	i := 0
	for i < len(w) && w[i] >= '0' && w[i] <= '9' {
		i++
	}
	if i >= len(w) || (w[i] != '<' && w[i] != '>') {
		return -1
	}
	rest := w[i:]
	switch {
	case strings.HasPrefix(rest, ">>"), strings.HasPrefix(rest, "<<"), strings.HasPrefix(rest, "<>"),
		strings.HasPrefix(rest, ">&"), strings.HasPrefix(rest, "<&"), strings.HasPrefix(rest, ">|"):
		rest = rest[2:]
	default:
		rest = rest[1:]
	}
	if rest == "" {
		return 1
	}
	return 0
}

// analyzeXargs reports an rm with a recursive flag reached through xargs, and
// scans a shell script xargs runs.
func analyzeXargs(rel string, words []shellWord) []finding {
	i := 1
	i = skipOptionsText(words, i, xargsArgFlags)
	if i >= len(words) {
		return nil
	}
	if baseName(words[i].text) == "rm" {
		if hasRecursiveFlag(words[i+1:]) {
			return []finding{{file: rel, line: words[i].line, reason: "operands from xargs or find -exec", text: commandText(words)}}
		}
		return nil
	}
	return analyzeCommands(rel, [][]shellWord{words[i:]})
}

// analyzeFind reports a recursive deletion in a find command, whether it runs
// rm directly or inside a shell script through -exec.
func analyzeFind(rel string, words []shellWord) []finding {
	var out []finding
	for i, w := range words[1:] {
		switch w.text {
		case "-exec", "-execdir", "-ok", "-okdir":
			tail := words[i+2:]
			if len(tail) == 0 {
				continue
			}
			if baseName(tail[0].text) == "rm" {
				if hasRecursiveFlag(tail[1:]) {
					return []finding{{file: rel, line: tail[0].line, reason: "operands from xargs or find -exec", text: commandText(words)}}
				}
				continue
			}
			out = append(out, analyzeCommands(rel, [][]shellWord{tail})...)
		}
	}
	hasDelete := false
	for _, w := range words[1:] {
		if w.text == "-delete" {
			hasDelete = true
		}
	}
	if !hasDelete {
		return out
	}
	// A $ or a backtick anywhere in the command makes it composed.
	for _, w := range words {
		if strings.Contains(w.text, "$(") || strings.Contains(w.text, "`") {
			return append(out, finding{file: rel, line: w.line, reason: "command substitution", text: commandText(words)})
		}
	}
	for _, w := range words {
		if strings.Contains(w.text, "$") {
			return append(out, finding{file: rel, line: w.line, reason: "variable", text: commandText(words)})
		}
	}
	// -L, -H and -P may precede the starting points; -D takes a debug option.
	i := 1
	for i < len(words) && (words[i].text == "-L" || words[i].text == "-H" || words[i].text == "-P") {
		i++
	}
	if i < len(words) && words[i].text == "-D" {
		i += 2
	}
	var starts []shellWord
	for ; i < len(words); i++ {
		w := words[i]
		if isOption(w.text) || w.text == "!" || w.text == "(" {
			break
		}
		starts = append(starts, w)
	}
	if len(starts) == 0 {
		return append(out, finding{file: rel, line: words[0].line, reason: "no path", text: commandText(words)})
	}
	for _, start := range starts {
		if !canBeFixed(start.text) {
			return append(out, finding{file: rel, line: start.line, reason: reasonFor(start.text), text: commandText(words)})
		}
	}
	return out
}

// hasRecursiveFlag reports a recursive flag in an argument list.
func hasRecursiveFlag(words []shellWord) bool {
	for _, w := range words {
		if w.text == "--" {
			return false
		}
		if isOption(w.text) && isRecursiveFlag(w.text) {
			return true
		}
	}
	return false
}

// isRecursiveFlag reports -r, -R or --recursive, an unambiguous abbreviation of
// --recursive, in a cluster such as -rfv.
func isRecursiveFlag(w string) bool {
	if w == "--recursive" {
		return true
	}
	if strings.HasPrefix(w, "--") {
		return len(w) >= 3 && strings.HasPrefix("--recursive", w)
	}
	if !strings.HasPrefix(w, "-") {
		return false
	}
	return strings.ContainsAny(w[1:], "rR")
}

// canBeFixed reports a path that is a fixed literal absolute path.
func canBeFixed(w string) bool {
	if !strings.HasPrefix(w, "/") {
		return false
	}
	return !strings.ContainsAny(w, "$`~*?[{}")
}

// reasonFor names why a path is composed.
func reasonFor(w string) string {
	switch {
	case strings.Contains(w, "$(") || strings.Contains(w, "`"):
		return "command substitution"
	case strings.Contains(w, "$"):
		return "variable"
	case strings.Contains(w, "~"):
		return "tilde"
	case strings.ContainsAny(w, "*?[{}"):
		return "glob"
	default:
		return "relative path"
	}
}

// shellScriptArg returns the script of a sh/bash -c invocation.
func shellScriptArg(args []shellWord) (shellWord, bool) {
	for i, w := range args {
		if isOption(w.text) && !strings.HasPrefix(w.text, "--") && strings.Contains(w.text, "c") && i+1 < len(args) {
			return args[i+1], true
		}
	}
	return shellWord{}, false
}

// commandText renders a command as written, with quotes removed.
func commandText(words []shellWord) string {
	texts := make([]string, len(words))
	for i, w := range words {
		texts[i] = w.text
	}
	return strings.Join(texts, " ")
}

// scanMakefile scans recipe lines, variable assignment values and define
// bodies.
func scanMakefile(rel string, data []byte) ([]finding, error) {
	lines := strings.Split(strings.ReplaceAll(string(data), "\r\n", "\n"), "\n")
	var out []finding
	inDefine := false
	for i := 0; i < len(lines); i++ {
		line := lines[i]
		trimmed := strings.TrimSpace(line)
		if inDefine {
			if strings.HasPrefix(trimmed, "endef") {
				inDefine = false
				continue
			}
			var parts []physLine
			j := i
			first := true
			for {
				raw := lines[j]
				text := raw
				if first {
					text = stripRecipePrefix(raw)
					first = false
				}
				parts = append(parts, physLine{line: j + 1, text: text})
				cont := strings.HasSuffix(strings.TrimRight(raw, " \t"), "\\")
				if !cont || j+1 >= len(lines) {
					break
				}
				j++
			}
			out = append(out, makeAdjust(analyzeShellParts(rel, parts))...)
			i = j
			continue
		}
		if makeDefines(trimmed) {
			inDefine = true
			continue
		}
		if strings.HasPrefix(line, "\t") {
			var parts []physLine
			j := i
			first := true
			for {
				raw := strings.TrimPrefix(lines[j], "\t")
				text := raw
				if first {
					text = stripRecipePrefix(raw)
					first = false
				}
				parts = append(parts, physLine{line: j + 1, text: text})
				cont := strings.HasSuffix(strings.TrimRight(raw, " \t"), "\\")
				if !cont || j+1 >= len(lines) {
					break
				}
				j++
			}
			out = append(out, makeAdjust(analyzeShellParts(rel, parts))...)
			i = j
			continue
		}
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		text, lineOf, last := joinMakeContinuation(lines, i)
		if value := makeValue(text); value != "" {
			off := strings.Index(text, value)
			if off < 0 {
				off = 0
			}
			out = append(out, makeAdjust(analyzeCommands(rel, tokenizeShell(value, sliceLines(lineOf, off, off+len(value)))))...)
		}
		i = last
	}
	return out, nil
}

// makeDefines reports whether line opens a define body, behind the override,
// export and private modifiers in any order. A variable named define is an
// assignment, not a body: the directive must not be followed by an assignment
// operator.
func makeDefines(line string) bool {
	s := strings.TrimSpace(line)
	for {
		rest, ok := cutMakeModifier(s)
		if !ok {
			break
		}
		s = rest
	}
	if s != "define" && !strings.HasPrefix(s, "define ") {
		return false
	}
	_, _, isAssignment := assignmentOp(s)
	return !isAssignment
}

// cutMakeModifier removes one leading make modifier. rest is trimmed and ok is
// false when s starts with none of them.
func cutMakeModifier(s string) (rest string, ok bool) {
	for _, name := range []string{"override", "export", "private"} {
		prefix := name + " "
		if strings.HasPrefix(s, prefix) {
			return strings.TrimSpace(s[len(prefix):]), true
		}
	}
	return s, false
}

// joinMakeContinuation joins a logical line with its backslash continuations.
// It returns the joined text, a line map for each byte, and the index of the
// last physical line consumed. A continuation is replaced by one space, and
// the space is attributed to the line it continues from.
func joinMakeContinuation(lines []string, start int) (string, []int, int) {
	var b strings.Builder
	var lineOf []int
	i := start
	for {
		body := strings.TrimRight(lines[i], " \t\r")
		cont := strings.HasSuffix(body, "\\")
		if cont {
			body = strings.TrimSuffix(body, "\\")
		}
		if i > start {
			b.WriteByte(' ')
			lineOf = append(lineOf, i)
		}
		b.WriteString(body)
		for range len(body) {
			lineOf = append(lineOf, i+1)
		}
		if !cont || i+1 >= len(lines) {
			return b.String(), lineOf, i
		}
		i++
	}
}

// makeAdjust reports a Makefile $(…) as a variable: make expands it before the
// shell sees the line, so it is a variable reference, not a shell command
// substitution.
func makeAdjust(findings []finding) []finding {
	for i := range findings {
		if findings[i].reason == "command substitution" {
			findings[i].reason = "variable"
		}
	}
	return findings
}

// makeValue returns the text of an assignment's value, an inline recipe after
// a rule's ';', or a target-specific variable's value. An assignment operator
// is recognised first, so a colon in the value is never taken for a rule
// colon; only a ':' before the operator can introduce a rule.
func makeValue(line string) string {
	s := strings.TrimSpace(line)
	if _, end, ok := assignmentOp(s); ok {
		return strings.TrimSpace(s[end:])
	}
	for {
		rest, ok := cutMakeModifier(s)
		if !ok {
			break
		}
		s = rest
	}
	if _, end, ok := assignmentOp(s); ok {
		return strings.TrimSpace(s[end:])
	}
	if c := ruleColon(s); c >= 0 {
		rest := strings.TrimSpace(s[c+1:])
		if semi := strings.IndexByte(rest, ';'); semi >= 0 {
			return strings.TrimSpace(rest[semi+1:])
		}
		if _, end, ok := assignmentOp(rest); ok {
			return strings.TrimSpace(rest[end:])
		}
	}
	return ""
}

// assignmentName matches the text that must precede an assignment operator: a
// variable name, optionally behind a target and its colon.
var assignmentName = regexp.MustCompile(`^[A-Za-z0-9_.-]+$`)

// assignmentOp returns the start and end of a Makefile assignment operator in
// s, and whether s is an assignment at all. A '=' introduces the operator on
// its own or after one of ':', '+', '?' and '!'; '::=' starts at the first
// ':'. A preceding 'target:' keeps the text before the name. Anything that does
// not reduce to a variable name, such as a recipe's words, is not an
// assignment.
func assignmentOp(s string) (start, end int, ok bool) {
	eq := strings.IndexByte(s, '=')
	if eq < 0 {
		return 0, 0, false
	}
	start = eq
	if eq > 0 {
		switch s[eq-1] {
		case ':', '+', '?', '!':
			start = eq - 1
			if s[eq-1] == ':' && eq > 1 && s[eq-2] == ':' {
				start = eq - 2
				if eq > 2 && s[eq-3] == ':' {
					start = eq - 3
				}
			}
		case '=':
			return 0, 0, false
		}
	}
	prefix := strings.TrimSpace(s[:start])
	if i := strings.IndexByte(prefix, ':'); i >= 0 {
		i++
		if i < len(prefix) && prefix[i] == ':' {
			i++
		}
		prefix = strings.TrimSpace(prefix[i:])
	}
	for {
		rest, ok := cutMakeModifier(prefix)
		if !ok {
			break
		}
		prefix = rest
	}
	if !assignmentName.MatchString(prefix) {
		return 0, 0, false
	}
	return start, eq + 1, true
}

// ruleColon returns the index of a ':' that introduces a rule, or -1 when the
// line has none. A ':' followed by '=' or ':' belongs to an assignment.
func ruleColon(s string) int {
	for i := 0; i < len(s); i++ {
		if s[i] != ':' {
			continue
		}
		var next byte
		if i+1 < len(s) {
			next = s[i+1]
		}
		if next == '=' || next == ':' {
			continue
		}
		return i
	}
	return -1
}

// stripRecipePrefix removes a Makefile recipe's leading tab and whitespace and
// its @, + or - prefix. It applies to the first physical line of a logical
// recipe line only: a continuation line's leading '-' belongs to an option
// such as -rf, not to a recipe prefix.
func stripRecipePrefix(line string) string {
	line = strings.TrimPrefix(line, "\t")
	line = strings.TrimLeft(line, " \t")
	line = strings.TrimLeft(line, "@+-")
	return strings.TrimLeft(line, " \t")
}

// jsonMember is one member of a JSON object with the line its value starts on.
type jsonMember struct {
	key  string
	raw  json.RawMessage
	line int
}

// scanPackageJSON scans the values of the top-level scripts object of a
// package.json, each of which is one shell command.
func scanPackageJSON(rel string, data []byte) ([]finding, error) {
	members, err := jsonObjectMembers(string(data), "scripts")
	if err != nil {
		return nil, fmt.Errorf("%s: %w", rel, err)
	}
	var out []finding
	for _, m := range members {
		var command string
		if err := json.Unmarshal(m.raw, &command); err != nil {
			return nil, fmt.Errorf("%s:%d: scripts.%s is not a string", rel, m.line, m.key)
		}
		out = append(out, analyzeText(rel, command, m.line)...)
	}
	return out, nil
}

// jsonObjectMembers returns the members of the value of key in the top-level
// object of a JSON document. A document without that key has no members.
func jsonObjectMembers(text, key string) ([]jsonMember, error) {
	if !json.Valid([]byte(text)) {
		return nil, fmt.Errorf("not valid JSON")
	}
	i := skipJSONSpace(text, 0)
	if i >= len(text) || text[i] != '{' {
		return nil, fmt.Errorf("not a JSON object")
	}
	i++
	for {
		i = skipJSONSpace(text, i)
		if i >= len(text) {
			return nil, fmt.Errorf("unterminated object")
		}
		if text[i] == '}' {
			return nil, nil
		}
		name, next, ok := readJSONString(text, i)
		if !ok {
			return nil, fmt.Errorf("invalid key at byte %d", i)
		}
		i = skipJSONSpace(text, next)
		if i >= len(text) || text[i] != ':' {
			return nil, fmt.Errorf("missing ':' after key %q", name)
		}
		i = skipJSONSpace(text, i+1)
		end, ok := skipJSONValue(text, i)
		if !ok {
			return nil, fmt.Errorf("invalid value for key %q", name)
		}
		if name == key {
			if i >= len(text) || text[i] != '{' {
				return nil, fmt.Errorf("%s is not an object", key)
			}
			return jsonObjectMembersAt(text, i, key)
		}
		i = skipJSONSpace(text, end)
		if i < len(text) && text[i] == ',' {
			i++
			continue
		}
		if i < len(text) && text[i] == '}' {
			return nil, nil
		}
		return nil, fmt.Errorf("invalid object at byte %d", i)
	}
}

// jsonObjectMembersAt reads the members of the object at text[start].
func jsonObjectMembersAt(text string, start int, where string) ([]jsonMember, error) {
	var members []jsonMember
	i := start + 1
	for {
		i = skipJSONSpace(text, i)
		if i >= len(text) {
			return nil, fmt.Errorf("unterminated %s object", where)
		}
		if text[i] == '}' {
			return members, nil
		}
		name, next, ok := readJSONString(text, i)
		if !ok {
			return nil, fmt.Errorf("invalid key at byte %d", i)
		}
		i = skipJSONSpace(text, next)
		if i >= len(text) || text[i] != ':' {
			return nil, fmt.Errorf("missing ':' after key %q", name)
		}
		i = skipJSONSpace(text, i+1)
		end, ok := skipJSONValue(text, i)
		if !ok {
			return nil, fmt.Errorf("invalid value for %s.%s", where, name)
		}
		members = append(members, jsonMember{key: name, raw: json.RawMessage(text[i:end]), line: lineAt(text, i)})
		i = skipJSONSpace(text, end)
		if i < len(text) && text[i] == ',' {
			i++
			continue
		}
		if i < len(text) && text[i] == '}' {
			return members, nil
		}
		return nil, fmt.Errorf("invalid %s object at byte %d", where, i)
	}
}

// countLines returns the 1-based line of offset.
func lineAt(text string, offset int) int {
	if offset > len(text) {
		offset = len(text)
	}
	return 1 + strings.Count(text[:offset], "\n")
}

// skipJSONSpace skips whitespace.
func skipJSONSpace(text string, i int) int {
	for i < len(text) {
		switch text[i] {
		case ' ', '\t', '\n', '\r':
			i++
		default:
			return i
		}
	}
	return i
}

// readJSONString reads the JSON string at text[i].
func readJSONString(text string, i int) (string, int, bool) {
	if i >= len(text) || text[i] != '"' {
		return "", i, false
	}
	for j := i + 1; j < len(text); j++ {
		switch text[j] {
		case '\\':
			j++
		case '"':
			var s string
			if err := json.Unmarshal([]byte(text[i:j+1]), &s); err != nil {
				return "", i, false
			}
			return s, j + 1, true
		}
	}
	return "", i, false
}

// skipJSONValue returns the index just past the JSON value at text[i].
func skipJSONValue(text string, i int) (int, bool) {
	if i >= len(text) {
		return i, false
	}
	switch text[i] {
	case '"':
		_, next, ok := readJSONString(text, i)
		return next, ok
	case '{', '[':
		open := text[i]
		closing := byte('}')
		if open == '[' {
			closing = ']'
		}
		i++
		for {
			i = skipJSONSpace(text, i)
			if i >= len(text) {
				return i, false
			}
			if text[i] == closing {
				return i + 1, true
			}
			if open == '{' {
				if _, next, ok := readJSONString(text, i); !ok {
					return i, false
				} else {
					i = skipJSONSpace(text, next)
					if i >= len(text) || text[i] != ':' {
						return i, false
					}
					i = skipJSONSpace(text, i+1)
				}
			}
			next, ok := skipJSONValue(text, i)
			if !ok {
				return i, false
			}
			i = skipJSONSpace(text, next)
			if i < len(text) && text[i] == ',' {
				i++
				continue
			}
			if i < len(text) && text[i] == closing {
				return i + 1, true
			}
			return i, false
		}
	default:
		start := i
		for i < len(text) {
			switch text[i] {
			case ',', '}', ']', ' ', '\t', '\n', '\r':
				return i, i > start
			}
			i++
		}
		return i, i > start
	}
}

// tomlString is one TOML string value with the line it starts on.
type tomlString struct {
	text string
	line int
}

// scanPyproject scans the values of the hatch script tables of a pyproject.toml,
// each of which is one shell command.
func scanPyproject(rel string, data []byte) ([]finding, error) {
	commands, err := hatchScripts(strings.ReplaceAll(string(data), "\r\n", "\n"))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", rel, err)
	}
	var out []finding
	for _, c := range commands {
		out = append(out, analyzeText(rel, c.text, c.line)...)
	}
	return out, nil
}

// hatchScripts returns the string values of every [tool.hatch.envs.<env>.scripts]
// table. A scripts form this reader does not handle is an error, never skipped.
func hatchScripts(text string) ([]tomlString, error) {
	var out []tomlString
	var table []string
	i := 0
	for {
		i = skipTOMLSpace(text, i)
		if i >= len(text) {
			return out, nil
		}
		if text[i] == '[' {
			segments, next, isArray, err := readTOMLHeader(text, i)
			if err != nil {
				return nil, err
			}
			table = segments
			if !isArray && len(segments) > 5 && isHatchScriptPrefix(segments) {
				return nil, fmt.Errorf("line %d: unsupported hatch scripts table %q", lineAt(text, i), strings.Join(segments, "."))
			}
			i, err = skipTOMLRest(text, next)
			if err != nil {
				return nil, err
			}
			continue
		}
		keys, next, err := readTOMLKeySegments(text, i)
		if err != nil {
			return nil, err
		}
		i = skipTOMLInlineSpace(text, next)
		if i >= len(text) || text[i] != '=' {
			return nil, fmt.Errorf("line %d: expected '=' after key %q", lineAt(text, i), strings.Join(keys, "."))
		}
		i = skipTOMLInlineSpace(text, i+1)
		full := make([]string, 0, len(table)+len(keys))
		full = append(full, table...)
		full = append(full, keys...)
		if len(full) > 6 && isHatchScriptPrefix(full) {
			return nil, fmt.Errorf("line %d: unsupported hatch script key %q", lineAt(text, i), strings.Join(full, "."))
		}
		values, next, err := readTOMLAssignedValue(text, i, full)
		if err != nil {
			return nil, err
		}
		out = append(out, values...)
		i, err = skipTOMLRest(text, next)
		if err != nil {
			return nil, err
		}
	}
}

// readTOMLAssignedValue reads the value at full[:] and returns the script
// values it defines. An inline table anywhere on the path to a scripts table is
// searched too.
func readTOMLAssignedValue(text string, i int, full []string) ([]tomlString, int, error) {
	switch {
	case isHatchScriptValue(full):
		return readTOMLValue(text, i, true)
	case isHatchScriptTable(full):
		return readTOMLInlineScriptTable(text, i)
	}
	if isHatchEnvPrefix(full) {
		if j := skipTOMLInlineSpace(text, i); j < len(text) && text[j] == '{' {
			return readTOMLInlineTableRecursive(text, j, full)
		}
	}
	_, next, err := readTOMLValue(text, i, false)
	return nil, next, err
}

// readTOMLInlineTableRecursive reads an inline table at path, returning the
// script values nested in it.
func readTOMLInlineTableRecursive(text string, i int, path []string) ([]tomlString, int, error) {
	i = skipTOMLInlineSpace(text, i)
	if i >= len(text) || text[i] != '{' {
		return nil, i, fmt.Errorf("line %d: expected an inline table", lineAt(text, i))
	}
	i++
	var out []tomlString
	for {
		i = skipTOMLSpace(text, i)
		if i >= len(text) {
			return nil, i, fmt.Errorf("line %d: unterminated inline table", lineAt(text, i))
		}
		if text[i] == '}' {
			return out, i + 1, nil
		}
		keys, next, err := readTOMLKeySegments(text, i)
		if err != nil {
			return nil, i, err
		}
		i = skipTOMLInlineSpace(text, next)
		if i >= len(text) || text[i] != '=' {
			return nil, i, fmt.Errorf("line %d: expected '=' in inline table", lineAt(text, i))
		}
		i = skipTOMLInlineSpace(text, i+1)
		full := make([]string, 0, len(path)+len(keys))
		full = append(full, path...)
		full = append(full, keys...)
		if len(full) > 6 && isHatchScriptPrefix(full) {
			return nil, i, fmt.Errorf("line %d: unsupported hatch script key %q", lineAt(text, i), strings.Join(full, "."))
		}
		values, next, err := readTOMLAssignedValue(text, i, full)
		if err != nil {
			return nil, i, err
		}
		out = append(out, values...)
		i = skipTOMLSpace(text, next)
		if i < len(text) && text[i] == ',' {
			i++
			continue
		}
		if i < len(text) && text[i] == '}' {
			return out, i + 1, nil
		}
		return nil, i, fmt.Errorf("line %d: expected ',' or '}' in inline table", lineAt(text, i))
	}
}

// isHatchEnvPrefix reports whether segments can start a hatch env path.
func isHatchEnvPrefix(segments []string) bool {
	fixed := []string{"tool", "hatch", "envs"}
	if len(segments) <= len(fixed) {
		for i := range segments {
			if segments[i] != fixed[i] {
				return false
			}
		}
		return true
	}
	if len(segments) == 4 {
		for i := 0; i < len(fixed); i++ {
			if segments[i] != fixed[i] {
				return false
			}
		}
		return segments[3] != ""
	}
	return false
}

// isHatchScriptPrefix reports whether segments start a hatch scripts path.
func isHatchScriptPrefix(segments []string) bool {
	return len(segments) >= 5 && segments[0] == "tool" && segments[1] == "hatch" &&
		segments[2] == "envs" && segments[3] != "" && segments[4] == "scripts"
}

// isHatchScriptValue reports whether segments name one hatch script value.
func isHatchScriptValue(segments []string) bool {
	return len(segments) == 6 && isHatchScriptPrefix(segments)
}

// isHatchScriptTable reports whether segments name the scripts table itself.
func isHatchScriptTable(segments []string) bool {
	return len(segments) == 5 && isHatchScriptPrefix(segments)
}

// readTOMLInlineScriptTable reads the script values of an inline table.
func readTOMLInlineScriptTable(text string, i int) ([]tomlString, int, error) {
	i = skipTOMLInlineSpace(text, i)
	if i >= len(text) || text[i] != '{' {
		return nil, i, fmt.Errorf("line %d: scripts of a hatch env must be a table", lineAt(text, i))
	}
	i++
	var out []tomlString
	for {
		i = skipTOMLSpace(text, i)
		if i >= len(text) {
			return nil, i, fmt.Errorf("line %d: unterminated inline table", lineAt(text, i))
		}
		if text[i] == '}' {
			return out, i + 1, nil
		}
		if _, next, err := readTOMLKeySegments(text, i); err != nil {
			return nil, i, err
		} else {
			i = skipTOMLInlineSpace(text, next)
		}
		if i >= len(text) || text[i] != '=' {
			return nil, i, fmt.Errorf("line %d: expected '=' in inline table", lineAt(text, i))
		}
		i = skipTOMLInlineSpace(text, i+1)
		values, next, err := readTOMLValue(text, i, true)
		if err != nil {
			return nil, i, err
		}
		out = append(out, values...)
		i = skipTOMLSpace(text, next)
		if i < len(text) && text[i] == ',' {
			i++
			continue
		}
		if i < len(text) && text[i] == '}' {
			return out, i + 1, nil
		}
		return nil, i, fmt.Errorf("line %d: expected ',' or '}' in inline table", lineAt(text, i))
	}
}

// skipTOMLSpace skips whitespace and comments.
func skipTOMLSpace(text string, i int) int {
	for i < len(text) {
		switch text[i] {
		case ' ', '\t', '\r', '\n':
			i++
		case '#':
			for i < len(text) && text[i] != '\n' {
				i++
			}
		default:
			return i
		}
	}
	return i
}

// skipTOMLInlineSpace skips spaces and tabs but not line breaks.
func skipTOMLInlineSpace(text string, i int) int {
	for i < len(text) && (text[i] == ' ' || text[i] == '\t' || text[i] == '\r') {
		i++
	}
	return i
}

// skipTOMLRest skips the rest of a line after a value: spaces, a comment and
// the newline.
func skipTOMLRest(text string, i int) (int, error) {
	i = skipTOMLInlineSpace(text, i)
	if i < len(text) && text[i] == '#' {
		for i < len(text) && text[i] != '\n' {
			i++
		}
	}
	if i >= len(text) {
		return i, nil
	}
	if text[i] != '\n' {
		return i, fmt.Errorf("line %d: unexpected text after a value", lineAt(text, i))
	}
	return i + 1, nil
}

// readTOMLHeader reads the table header at text[i], and returns its segments.
func readTOMLHeader(text string, i int) ([]string, int, bool, error) {
	isArray := strings.HasPrefix(text[i:], "[[")
	if isArray {
		i += 2
	} else {
		i++
	}
	start := i
	quote := byte(0)
	for ; i < len(text) && text[i] != '\n'; i++ {
		c := text[i]
		if quote != 0 {
			if c == '\\' && quote == '"' {
				i++
				continue
			}
			if c == quote {
				quote = 0
			}
			continue
		}
		switch c {
		case '"', '\'':
			quote = c
		case ']':
			body := strings.TrimSpace(text[start:i])
			if isArray {
				if i+1 >= len(text) || text[i+1] != ']' {
					return nil, i, isArray, fmt.Errorf("line %d: unterminated array-of-tables header", lineAt(text, i))
				}
				i++
			}
			segments, err := parseTOMLKeyPath(body)
			return segments, i + 1, isArray, err
		}
	}
	return nil, i, isArray, fmt.Errorf("line %d: unterminated table header", lineAt(text, start))
}

// readTOMLKeySegments reads a dotted key and returns its segments.
func readTOMLKeySegments(text string, i int) ([]string, int, error) {
	var segments []string
	for {
		i = skipTOMLInlineSpace(text, i)
		if i >= len(text) {
			return nil, i, fmt.Errorf("line %d: missing key", lineAt(text, i))
		}
		switch text[i] {
		case '"':
			s, next, err := readTOMLBasicSingle(text, i)
			if err != nil {
				return nil, i, err
			}
			segments = append(segments, s)
			i = next
		case '\'':
			s, next, err := readTOMLLiteralSingle(text, i)
			if err != nil {
				return nil, i, err
			}
			segments = append(segments, s)
			i = next
		default:
			start := i
			for i < len(text) && isTOMLBareKeyChar(text[i]) {
				i++
			}
			if i == start {
				return nil, i, fmt.Errorf("line %d: invalid key", lineAt(text, i))
			}
			segments = append(segments, text[start:i])
		}
		i = skipTOMLInlineSpace(text, i)
		if i < len(text) && text[i] == '.' {
			i++
			continue
		}
		return segments, i, nil
	}
}

// parseTOMLKeyPath parses a dotted key path, as a table header carries it.
func parseTOMLKeyPath(body string) ([]string, error) {
	segments, next, err := readTOMLKeySegments(body, 0)
	if err != nil {
		return nil, err
	}
	if rest := skipTOMLInlineSpace(body, next); rest != len(body) {
		return nil, fmt.Errorf("invalid key path %q", body)
	}
	return segments, nil
}

// isTOMLBareKeyChar reports whether c may appear in a bare TOML key.
func isTOMLBareKeyChar(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' ||
		c == '_' || c == '-'
}

// readTOMLValue reads the value at text[i]. With wantStrings it accepts only a
// string or an array of strings and returns them; any other form is an error.
func readTOMLValue(text string, i int, wantStrings bool) ([]tomlString, int, error) {
	i = skipTOMLInlineSpace(text, i)
	if i >= len(text) {
		return nil, i, fmt.Errorf("line %d: missing value", lineAt(text, i))
	}
	line := lineAt(text, i)
	switch {
	case strings.HasPrefix(text[i:], `"""`):
		s, next, err := readTOMLMultilineBasic(text, i)
		if err != nil {
			return nil, i, err
		}
		return []tomlString{{text: s, line: line}}, next, nil
	case strings.HasPrefix(text[i:], "'''"):
		s, next, err := readTOMLMultilineLiteral(text, i)
		if err != nil {
			return nil, i, err
		}
		return []tomlString{{text: s, line: line}}, next, nil
	case text[i] == '"':
		s, next, err := readTOMLBasicSingle(text, i)
		if err != nil {
			return nil, i, err
		}
		return []tomlString{{text: s, line: line}}, next, nil
	case text[i] == '\'':
		s, next, err := readTOMLLiteralSingle(text, i)
		if err != nil {
			return nil, i, err
		}
		return []tomlString{{text: s, line: line}}, next, nil
	case text[i] == '[':
		var out []tomlString
		i++
		for {
			i = skipTOMLSpace(text, i)
			if i >= len(text) {
				return nil, i, fmt.Errorf("line %d: unterminated array", lineAt(text, i))
			}
			if text[i] == ']' {
				return out, i + 1, nil
			}
			if wantStrings {
				value, next, err := readTOMLStringValue(text, i)
				if err != nil {
					return nil, i, err
				}
				out = append(out, value)
				i = next
			} else {
				next, err := readTOMLAnyValue(text, i)
				if err != nil {
					return nil, i, err
				}
				i = next
			}
			i = skipTOMLSpace(text, i)
			if i < len(text) && text[i] == ',' {
				i++
				continue
			}
			if i < len(text) && text[i] == ']' {
				return out, i + 1, nil
			}
			return nil, i, fmt.Errorf("line %d: expected ',' or ']' in array", lineAt(text, i))
		}
	default:
		if wantStrings {
			return nil, i, fmt.Errorf("line %d: a script must be a string or an array of strings", lineAt(text, i))
		}
		next, err := readTOMLAnyValue(text, i)
		return nil, next, err
	}
}

// readTOMLStringValue reads one string value, as an array element.
func readTOMLStringValue(text string, i int) (tomlString, int, error) {
	i = skipTOMLInlineSpace(text, i)
	line := lineAt(text, i)
	switch {
	case strings.HasPrefix(text[i:], `"""`):
		s, next, err := readTOMLMultilineBasic(text, i)
		return tomlString{text: s, line: line}, next, err
	case strings.HasPrefix(text[i:], "'''"):
		s, next, err := readTOMLMultilineLiteral(text, i)
		return tomlString{text: s, line: line}, next, err
	case i < len(text) && text[i] == '"':
		s, next, err := readTOMLBasicSingle(text, i)
		return tomlString{text: s, line: line}, next, err
	case i < len(text) && text[i] == '\'':
		s, next, err := readTOMLLiteralSingle(text, i)
		return tomlString{text: s, line: line}, next, err
	}
	return tomlString{}, i, fmt.Errorf("line %d: a script must be a string or an array of strings", lineAt(text, i))
}

// readTOMLAnyValue skips one TOML value of any form.
func readTOMLAnyValue(text string, i int) (int, error) {
	i = skipTOMLInlineSpace(text, i)
	switch {
	case strings.HasPrefix(text[i:], `"""`):
		_, next, err := readTOMLMultilineBasic(text, i)
		return next, err
	case strings.HasPrefix(text[i:], "'''"):
		_, next, err := readTOMLMultilineLiteral(text, i)
		return next, err
	case i < len(text) && text[i] == '"':
		_, next, err := readTOMLBasicSingle(text, i)
		return next, err
	case i < len(text) && text[i] == '\'':
		_, next, err := readTOMLLiteralSingle(text, i)
		return next, err
	case i < len(text) && text[i] == '[':
		_, next, err := readTOMLValue(text, i, false)
		return next, err
	case i < len(text) && text[i] == '{':
		return readTOMLInlineTable(text, i)
	default:
		start := i
		for i < len(text) {
			switch text[i] {
			case ',', ']', '}', '#', '\n':
				if i == start {
					return i, fmt.Errorf("line %d: missing value", lineAt(text, i))
				}
				return i, nil
			}
			i++
		}
		if i == start {
			return i, fmt.Errorf("line %d: missing value", lineAt(text, i))
		}
		return i, nil
	}
}

// readTOMLInlineTable skips an inline table.
func readTOMLInlineTable(text string, i int) (int, error) {
	depth := 0
	for i < len(text) {
		switch {
		case strings.HasPrefix(text[i:], `"""`):
			_, next, err := readTOMLMultilineBasic(text, i)
			if err != nil {
				return i, err
			}
			i = next
			continue
		case strings.HasPrefix(text[i:], "'''"):
			_, next, err := readTOMLMultilineLiteral(text, i)
			if err != nil {
				return i, err
			}
			i = next
			continue
		}
		switch text[i] {
		case '"':
			_, next, err := readTOMLBasicSingle(text, i)
			if err != nil {
				return i, err
			}
			i = next
			continue
		case '\'':
			_, next, err := readTOMLLiteralSingle(text, i)
			if err != nil {
				return i, err
			}
			i = next
			continue
		case '{':
			depth++
		case '}':
			depth--
			if depth == 0 {
				return i + 1, nil
			}
		case '#':
			for i < len(text) && text[i] != '\n' {
				i++
			}
			continue
		}
		i++
	}
	return i, fmt.Errorf("unterminated inline table")
}

// readTOMLBasicSingle reads a single-line basic string.
func readTOMLBasicSingle(text string, i int) (string, int, error) {
	start := i + 1
	for j := start; j < len(text); j++ {
		switch text[j] {
		case '\\':
			j++
		case '"':
			s, err := decodeTOMLBasic(text[start:j])
			if err != nil {
				return "", i, fmt.Errorf("line %d: %v", lineAt(text, i), err)
			}
			return s, j + 1, nil
		case '\n':
			return "", i, fmt.Errorf("line %d: unterminated string", lineAt(text, i))
		}
	}
	return "", i, fmt.Errorf("line %d: unterminated string", lineAt(text, i))
}

// readTOMLLiteralSingle reads a single-line literal string.
func readTOMLLiteralSingle(text string, i int) (string, int, error) {
	start := i + 1
	for j := start; j < len(text); j++ {
		switch text[j] {
		case '\'':
			return text[start:j], j + 1, nil
		case '\n':
			return "", i, fmt.Errorf("line %d: unterminated string", lineAt(text, i))
		}
	}
	return "", i, fmt.Errorf("line %d: unterminated string", lineAt(text, i))
}

// readTOMLMultilineBasic reads a multi-line basic string.
func readTOMLMultilineBasic(text string, i int) (string, int, error) {
	start := i + 3
	for j := start; j < len(text); j++ {
		switch text[j] {
		case '\\':
			j++
		case '"':
			if strings.HasPrefix(text[j:], `"""`) {
				s, err := decodeTOMLBasic(text[start:j])
				if err != nil {
					return "", i, fmt.Errorf("line %d: %v", lineAt(text, i), err)
				}
				return s, j + 3, nil
			}
		}
	}
	return "", i, fmt.Errorf("line %d: unterminated multi-line string", lineAt(text, i))
}

// readTOMLMultilineLiteral reads a multi-line literal string.
func readTOMLMultilineLiteral(text string, i int) (string, int, error) {
	start := i + 3
	for j := start; j < len(text); j++ {
		if text[j] == '\'' && strings.HasPrefix(text[j:], "'''") {
			return text[start:j], j + 3, nil
		}
	}
	return "", i, fmt.Errorf("line %d: unterminated multi-line string", lineAt(text, i))
}

// decodeTOMLBasic decodes the escapes of a basic string's body.
func decodeTOMLBasic(body string) (string, error) {
	var b strings.Builder
	for i := 0; i < len(body); i++ {
		if body[i] != '\\' {
			b.WriteByte(body[i])
			continue
		}
		i++
		if i >= len(body) {
			return "", fmt.Errorf("trailing backslash in a string")
		}
		switch body[i] {
		case 'b':
			b.WriteByte('\b')
		case 't':
			b.WriteByte('\t')
		case 'n':
			b.WriteByte('\n')
		case 'f':
			b.WriteByte('\f')
		case 'r':
			b.WriteByte('\r')
		case '"':
			b.WriteByte('"')
		case '\\':
			b.WriteByte('\\')
		case '\n':
			for i+1 < len(body) && (body[i+1] == ' ' || body[i+1] == '\t' || body[i+1] == '\n' || body[i+1] == '\r') {
				i++
			}
		case 'u', 'U':
			width := 4
			if body[i] == 'U' {
				width = 8
			}
			if i+width >= len(body) {
				return "", fmt.Errorf("short \\%c escape", body[i])
			}
			value, err := strconv.ParseUint(body[i+1:i+1+width], 16, 32)
			if err != nil {
				return "", fmt.Errorf("\\%c escape: %w", body[i], err)
			}
			b.WriteRune(rune(value))
			i += width
		default:
			return "", fmt.Errorf("unsupported escape \\%c", body[i])
		}
	}
	return b.String(), nil
}

// scanWorkflow scans every step's run block whose shell is sh or bash.
func scanWorkflow(rel string, data []byte) ([]finding, error) {
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return nil, fmt.Errorf("parse %s: %w", rel, err)
	}
	lines := strings.Split(strings.ReplaceAll(string(data), "\r\n", "\n"), "\n")
	var out []finding
	var walk func(n *yaml.Node)
	walk = func(n *yaml.Node) {
		if n.Kind == yaml.MappingNode {
			for i := 0; i+1 < len(n.Content); i += 2 {
				key, value := n.Content[i], n.Content[i+1]
				if key.Value == "run" && value.Kind == yaml.ScalarNode {
					if shell, ok := mappingString(n, "shell"); ok && !isShellName(shell) {
						continue
					}
					out = append(out, analyzeYAMLBlock(rel, lines, key, value)...)
				}
			}
		}
		for _, child := range n.Content {
			walk(child)
		}
	}
	walk(&doc)
	return out, nil
}

// mappingString returns a mapping's string value for key.
func mappingString(n *yaml.Node, key string) (string, bool) {
	for i := 0; i+1 < len(n.Content); i += 2 {
		if n.Content[i].Value == key && n.Content[i+1].Kind == yaml.ScalarNode {
			return n.Content[i+1].Value, true
		}
	}
	return "", false
}

// isShellName reports a shell that runs a POSIX shell or bash script.
func isShellName(shell string) bool {
	fields := strings.Fields(shell)
	if len(fields) == 0 {
		return true
	}
	switch path.Base(fields[0]) {
	case "sh", "bash", "dash", "zsh", "ksh":
		return true
	}
	return false
}

// analyzeYAMLBlock analyzes a run or command scalar, keeping the physical line
// of every line of a block.
func analyzeYAMLBlock(rel string, lines []string, key, value *yaml.Node) []finding {
	if value.Style == yaml.LiteralStyle || value.Style == yaml.FoldedStyle {
		return analyzeShellParts(rel, blockPhysLines(lines, key, value))
	}
	return analyzeText(rel, value.Value, value.Line)
}

// blockPhysLines returns the raw physical lines of a YAML block scalar.
func blockPhysLines(lines []string, key, value *yaml.Node) []physLine {
	start := value.Line + 1
	if value.Style == yaml.LiteralStyle {
		count := len(strings.Split(strings.TrimRight(value.Value, "\n"), "\n"))
		if strings.TrimSpace(value.Value) == "" {
			count = 0
		}
		out := make([]physLine, 0, count)
		for j := 0; j < count; j++ {
			line := start + j
			if line >= 1 && line <= len(lines) {
				out = append(out, physLine{line: line, text: lines[line-1]})
			}
		}
		return out
	}
	keyIndent := key.Column - 1
	var out []physLine
	for n := start; n <= len(lines); n++ {
		text := lines[n-1]
		if strings.TrimSpace(text) != "" && indentOf(text) <= keyIndent {
			break
		}
		out = append(out, physLine{line: n, text: text})
	}
	return out
}

func indentOf(line string) int {
	n := 0
	for _, r := range line {
		switch r {
		case ' ':
			n++
		case '\t':
			n += 8
		default:
			return n
		}
	}
	return n
}

// scanCompose scans command, entrypoint and healthcheck.test values.
func scanCompose(rel string, data []byte) ([]finding, error) {
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return nil, fmt.Errorf("parse %s: %w", rel, err)
	}
	var out []finding
	var walk func(n *yaml.Node)
	walk = func(n *yaml.Node) {
		if n.Kind == yaml.MappingNode {
			for i := 0; i+1 < len(n.Content); i += 2 {
				key, value := n.Content[i], n.Content[i+1]
				switch key.Value {
				case "command", "entrypoint":
					out = append(out, analyzeYAMLCommand(rel, value)...)
				case "healthcheck":
					if value.Kind == yaml.MappingNode {
						for j := 0; j+1 < len(value.Content); j += 2 {
							if value.Content[j].Value == "test" {
								out = append(out, analyzeYAMLCommand(rel, value.Content[j+1])...)
							}
						}
					}
				}
			}
		}
		for _, child := range n.Content {
			walk(child)
		}
	}
	walk(&doc)
	return out, nil
}

// analyzeYAMLCommand analyzes a compose command, entrypoint or healthcheck test.
func analyzeYAMLCommand(rel string, value *yaml.Node) []finding {
	switch value.Kind {
	case yaml.ScalarNode:
		return analyzeText(rel, value.Value, value.Line)
	case yaml.SequenceNode:
		var words []shellWord
		for _, item := range value.Content {
			if item.Kind == yaml.ScalarNode {
				words = append(words, shellWord{text: item.Value, line: item.Line})
			}
		}
		if len(words) == 0 {
			return nil
		}
		switch words[0].text {
		case "CMD-SHELL":
			if len(words) < 2 {
				return nil
			}
			var script strings.Builder
			line := words[1].line
			for _, w := range words[1:] {
				script.WriteString(w.text)
				script.WriteByte(' ')
			}
			return analyzeText(rel, script.String(), line)
		case "CMD":
			words = words[1:]
		}
		return analyzeCommands(rel, [][]shellWord{words})
	}
	return nil
}

// dockerInstruction is one Dockerfile instruction with its physical lines.
type dockerInstruction struct {
	keyword string
	parts   []physLine
}

// scanDockerfile scans RUN, CMD, ENTRYPOINT and HEALTHCHECK CMD.
func scanDockerfile(rel string, data []byte) ([]finding, error) {
	lines := strings.Split(strings.ReplaceAll(string(data), "\r\n", "\n"), "\n")
	var out []finding
	for _, ins := range dockerInstructions(lines) {
		switch ins.keyword {
		case "RUN", "CMD", "ENTRYPOINT":
			out = append(out, analyzeDockerBody(rel, ins)...)
		case "HEALTHCHECK":
			out = append(out, analyzeDockerBody(rel, ins)...)
		}
	}
	return out, nil
}

// dockerInstructions joins continuation lines into instructions. A comment or
// blank line inside a continuation is ignored, and a here-document body stays
// with its instruction.
func dockerInstructions(lines []string) []dockerInstruction {
	var out []dockerInstruction
	i := 0
	for i < len(lines) {
		trimmed := strings.TrimSpace(lines[i])
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			i++
			continue
		}
		fields := strings.Fields(trimmed)
		ins := dockerInstruction{keyword: strings.ToUpper(fields[0])}
		for {
			trimmed = strings.TrimSpace(lines[i])
			if trimmed == "" || strings.HasPrefix(trimmed, "#") {
				i++
				if i >= len(lines) {
					break
				}
				continue
			}
			body := strings.TrimRight(lines[i], " \t\r")
			cont := strings.HasSuffix(body, "\\")
			ins.parts = append(ins.parts, physLine{line: i + 1, text: body})
			i++
			if !cont || i >= len(lines) {
				break
			}
		}
		if spec, ok := firstHeredoc(dockerJoined(ins.parts)); ok {
			for i < len(lines) {
				check := lines[i]
				if spec.stripTabs {
					check = strings.TrimLeft(check, "\t")
				}
				ins.parts = append(ins.parts, physLine{line: i + 1, text: lines[i]})
				i++
				if strings.TrimSpace(check) == spec.delim {
					break
				}
			}
		}
		out = append(out, ins)
	}
	return out
}

// analyzeDockerBody analyzes the body after the instruction keyword. A JSON
// array is the exec form; anything else is a shell command.
func analyzeDockerBody(rel string, ins dockerInstruction) []finding {
	parts := make([]physLine, len(ins.parts))
	copy(parts, ins.parts)
	first := strings.TrimSpace(parts[0].text)
	fields := strings.Fields(first)
	if len(fields) > 0 {
		first = strings.TrimSpace(strings.TrimPrefix(first, fields[0]))
	} else {
		first = ""
	}
	switch ins.keyword {
	case "RUN":
		first = skipDockerFlags(first)
	case "HEALTHCHECK":
		first = skipDockerFlags(first)
		if fs := strings.Fields(first); len(fs) > 0 && strings.EqualFold(fs[0], "CMD") {
			first = strings.TrimSpace(strings.TrimPrefix(first, fs[0]))
		}
	}
	parts[0].text = first
	joined := dockerJoined(parts)
	if trimmed := strings.TrimSpace(joined); strings.HasPrefix(trimmed, "[") {
		var argv []string
		if err := json.Unmarshal([]byte(trimmed), &argv); err == nil {
			words := make([]shellWord, len(argv))
			for i, arg := range argv {
				words[i] = shellWord{text: arg, line: ins.parts[0].line}
			}
			return analyzeCommands(rel, [][]shellWord{words})
		}
	}
	return analyzeCommands(rel, dockerShellCommands(parts))
}

// dockerShellCommands tokenizes an instruction as Docker joins it. A line whose
// last character is the escape character continues onto the next line whatever
// the number of backslashes, and that one character is dropped; the next line
// follows directly. Shell's own backslash-newline rule does not decide this, so
// an even number of trailing backslashes still continues the instruction.
func dockerShellCommands(parts []physLine) [][]shellWord {
	var text strings.Builder
	var lineOf []int
	for _, part := range parts {
		body := strings.TrimRight(part.text, " \t\r")
		cont := strings.HasSuffix(body, "\\")
		if cont {
			body = strings.TrimSuffix(body, "\\")
		}
		text.WriteString(body)
		for range len(body) {
			lineOf = append(lineOf, part.line)
		}
		if !cont {
			text.WriteByte('\n')
			lineOf = append(lineOf, part.line)
		}
	}
	return tokenizeShell(text.String(), lineOf)
}

// skipDockerFlags removes leading Dockerfile instruction flags such as
// --mount=type=cache,target=/c.
func skipDockerFlags(s string) string {
	for {
		fs := strings.Fields(s)
		if len(fs) == 0 || !strings.HasPrefix(fs[0], "--") {
			return s
		}
		s = strings.TrimSpace(strings.TrimPrefix(s, fs[0]))
	}
}

// dockerJoined joins an instruction's parts, dropping the continuation
// backslashes.
func dockerJoined(parts []physLine) string {
	var b strings.Builder
	for _, part := range parts {
		text := strings.TrimRight(part.text, " \t")
		text = strings.TrimSuffix(text, "\\")
		b.WriteString(text)
		b.WriteByte(' ')
	}
	return b.String()
}

// gword is one Go command word. text holds the literal parts; literal is true
// when the whole expression is a single string literal, so it can name a fixed
// path; exact is true when every part is a literal, so text is the whole value.
type gword struct {
	text    string
	literal bool
	exact   bool
	line    int
}

// analyzeGoWords checks a Go command word list.
func analyzeGoWords(rel string, words []gword) []finding {
	prog := goCommandStart(words)
	if prog >= len(words) || !words[prog].literal {
		return nil
	}
	name := baseName(words[prog].text)
	switch name {
	case "rm":
		return analyzeGoRM(rel, words[prog:])
	case "xargs":
		for i := 1; i < len(words); i++ {
			if words[i].literal && baseName(words[i].text) == "rm" && goRecursiveFlag(words[i+1:]) {
				return []finding{{file: rel, line: words[i].line, reason: "operands from xargs or find -exec", text: goCommandText(words)}}
			}
		}
	case "find":
		return analyzeGoFind(rel, words[prog:])
	case "sh", "bash", "dash", "zsh", "ksh":
		if script, ok := goShellScriptArg(words[prog+1:]); ok {
			if script.exact {
				return analyzeText(rel, script.text, script.line)
			}
			// A script with a non-literal part is composed; report it when its
			// literal parts hold a recursive deletion.
			if containsRecursiveDelete(script.text) {
				return []finding{{file: rel, line: script.line, reason: "variable", text: script.text}}
			}
		}
	case "trap", "eval":
		var out []finding
		for _, w := range words[prog+1:] {
			out = append(out, analyzeText(rel, w.text, w.line)...)
		}
		return out
	}
	return nil
}

// goCommandStart skips assignments and the command wrappers in a Go word list.
func goCommandStart(words []gword) int {
	i := 0
	for i < len(words) {
		w := words[i]
		if !w.literal {
			return i
		}
		name := baseName(w.text)
		switch {
		case w.text == "":
			i++
		case isAssignment(w.text):
			i++
		case name == "sudo" || name == "doas":
			i++
			i = skipGoOptions(words, i, sudoArgFlags)
		case name == "timeout":
			i++
			i = skipGoOptions(words, i, timeoutArgFlags)
			if i < len(words) && words[i].literal && !isOption(words[i].text) {
				i++
			}
		case name == "env":
			i++
			i = skipGoOptions(words, i, wrapperArgFlags)
			for i < len(words) && words[i].literal && isAssignment(words[i].text) {
				i++
			}
		case name == "command" || name == "exec" || name == "nohup" || name == "nice" || name == "time":
			i++
			i = skipGoOptions(words, i, wrapperArgFlags)
		case name == "docker":
			i = skipGoDockerExec(words, i)
		default:
			return i
		}
	}
	return i
}

func skipGoOptions(words []gword, i int, takesArg map[string]bool) int {
	for i < len(words) && words[i].literal && isOption(words[i].text) {
		flag := words[i].text
		i++
		if takesArg[flag] && i < len(words) {
			i++
		}
	}
	return i
}

func skipGoDockerExec(words []gword, i int) int {
	i++
	if i < len(words) && words[i].literal && words[i].text == "container" {
		i++
	}
	if i < len(words) && words[i].literal && words[i].text == "compose" {
		i++
		i = skipGoOptions(words, i, composeArgFlags)
		if i >= len(words) || !words[i].literal || words[i].text != "exec" {
			return i
		}
		i++
	} else if i < len(words) && words[i].literal && words[i].text == "exec" {
		i++
	} else {
		return i
	}
	i = skipGoOptions(words, i, dockerArgFlags)
	if i < len(words) {
		i++
	}
	return i
}

// analyzeGoRM checks an rm command in a Go word list.
func analyzeGoRM(rel string, words []gword) []finding {
	afterDoubleDash := false
	recursive := false
	var operands []gword
	for _, w := range words[1:] {
		if !afterDoubleDash {
			if w.literal && w.text == "--" {
				afterDoubleDash = true
				continue
			}
			if w.literal && isOption(w.text) {
				if isRecursiveFlag(w.text) {
					recursive = true
				}
				continue
			}
		}
		operands = append(operands, w)
	}
	if !recursive {
		return nil
	}
	if len(operands) == 0 {
		return []finding{{file: rel, line: words[0].line, reason: "no path", text: goCommandText(words)}}
	}
	for _, op := range operands {
		if op.literal && canBeFixed(op.text) {
			continue
		}
		if !op.literal {
			return []finding{{file: rel, line: op.line, reason: "variable", text: goCommandText(words)}}
		}
		return []finding{{file: rel, line: op.line, reason: reasonFor(op.text), text: goCommandText(words)}}
	}
	return nil
}

// analyzeGoFind checks a Go find command.
func analyzeGoFind(rel string, words []gword) []finding {
	for i, w := range words[1:] {
		if !w.literal {
			continue
		}
		switch w.text {
		case "-exec", "-execdir", "-ok", "-okdir":
			if i+2 < len(words) && words[i+2].literal && baseName(words[i+2].text) == "rm" && goRecursiveFlag(words[i+3:]) {
				return []finding{{file: rel, line: w.line, reason: "operands from xargs or find -exec", text: goCommandText(words)}}
			}
		}
	}
	hasDelete := false
	for _, w := range words[1:] {
		if w.literal && w.text == "-delete" {
			hasDelete = true
		}
	}
	if !hasDelete {
		return nil
	}
	for _, w := range words {
		if !w.literal {
			return []finding{{file: rel, line: w.line, reason: "variable", text: goCommandText(words)}}
		}
		if strings.Contains(w.text, "$") || strings.Contains(w.text, "`") {
			return []finding{{file: rel, line: w.line, reason: "variable", text: goCommandText(words)}}
		}
	}
	var starts []gword
	for _, w := range words[1:] {
		if w.literal && (isOption(w.text) || w.text == "!") {
			break
		}
		starts = append(starts, w)
	}
	if len(starts) == 0 {
		return []finding{{file: rel, line: words[0].line, reason: "no path", text: goCommandText(words)}}
	}
	for _, start := range starts {
		if start.literal && canBeFixed(start.text) {
			continue
		}
		if !start.literal {
			return []finding{{file: rel, line: start.line, reason: "variable", text: goCommandText(words)}}
		}
		return []finding{{file: rel, line: start.line, reason: reasonFor(start.text), text: goCommandText(words)}}
	}
	return nil
}

func goRecursiveFlag(words []gword) bool {
	for _, w := range words {
		if w.literal && w.text == "--" {
			return false
		}
		if w.literal && isOption(w.text) && isRecursiveFlag(w.text) {
			return true
		}
	}
	return false
}

func goShellScriptArg(args []gword) (gword, bool) {
	for i, w := range args {
		if w.literal && isOption(w.text) && !strings.HasPrefix(w.text, "--") && strings.Contains(w.text, "c") && i+1 < len(args) {
			return args[i+1], true
		}
	}
	return gword{}, false
}

func goCommandText(words []gword) string {
	texts := make([]string, len(words))
	for i, w := range words {
		if w.literal {
			texts[i] = w.text
		} else {
			texts[i] = "..."
		}
	}
	return strings.Join(texts, " ")
}

// scanGoFile scans the Go calls and string-slice literals that run a command.
func scanGoFile(rel string, data []byte) ([]finding, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, rel, data, 0)
	if err != nil {
		return nil, fmt.Errorf("parse %s: %w", rel, err)
	}
	var out []finding
	ast.Inspect(file, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.CompositeLit:
			if isStringSlice(x) {
				out = append(out, analyzeGoWords(rel, goWords(fset, x))...)
			}
		case *ast.CallExpr:
			if isSubtestRegistration(x) || isDataCall(x) {
				return true
			}
			args := x.Args
			if callName(x.Fun) == "CommandContext" && len(args) > 0 {
				args = args[1:]
			}
			var words []gword
			for _, arg := range args {
				words = append(words, goWords(fset, arg)...)
			}
			out = append(out, analyzeGoWords(rel, words)...)
		}
		return true
	})
	return out, nil
}

// goWords flattens a command argument into words. Only a string literal yields
// a literal word; a concatenation of literals yields one literal word with the
// joined text, and any other expression yields a composed word that keeps the
// literal parts' text.
func goWords(fset *token.FileSet, e ast.Expr) []gword {
	line := func(p token.Pos) int { return fset.Position(p).Line }
	switch x := e.(type) {
	case *ast.BasicLit:
		if x.Kind == token.STRING {
			if value, err := strconv.Unquote(x.Value); err == nil {
				return []gword{{text: value, literal: true, exact: true, line: line(x.Pos())}}
			}
		}
		return []gword{{line: line(x.Pos())}}
	case *ast.CompositeLit:
		var out []gword
		for _, el := range x.Elts {
			if kv, ok := el.(*ast.KeyValueExpr); ok {
				el = kv.Value
			}
			out = append(out, goWords(fset, el)...)
		}
		return out
	case *ast.BinaryExpr:
		if x.Op == token.ADD {
			left := goWords(fset, x.X)
			right := goWords(fset, x.Y)
			if len(left) == 1 && len(right) == 1 {
				return []gword{{
					text:  left[0].text + right[0].text,
					exact: left[0].exact && right[0].exact,
					line:  left[0].line,
				}}
			}
			return append(left, right...)
		}
		return []gword{{literal: false, line: line(x.Pos())}}
	case *ast.ParenExpr:
		return goWords(fset, x.X)
	case *ast.CallExpr:
		switch callName(x.Fun) {
		case "append":
			var out []gword
			for _, arg := range x.Args {
				out = append(out, goWords(fset, arg)...)
			}
			return out
		case "Sprintf":
			if len(x.Args) > 0 {
				if lit, ok := x.Args[0].(*ast.BasicLit); ok && lit.Kind == token.STRING {
					value, _ := strconv.Unquote(lit.Value)
					return []gword{{text: value, line: line(x.Pos())}}
				}
			}
		}
		return []gword{{literal: false, line: line(x.Pos())}}
	}
	return []gword{{literal: false, line: line(e.Pos())}}
}

func isStringSlice(lit *ast.CompositeLit) bool {
	array, ok := lit.Type.(*ast.ArrayType)
	if !ok {
		return false
	}
	ident, ok := array.Elt.(*ast.Ident)
	return ok && ident.Name == "string"
}

func isSubtestRegistration(call *ast.CallExpr) bool {
	if len(call.Args) != 2 {
		return false
	}
	a, b := call.Args[0], call.Args[1]
	_, aFunc := a.(*ast.FuncLit)
	_, bFunc := b.(*ast.FuncLit)
	if aFunc == bFunc {
		return false
	}
	other := a
	if aFunc {
		other = b
	}
	lit, ok := other.(*ast.BasicLit)
	return ok && lit.Kind == token.STRING
}

// isDataCall reports a call whose string arguments are data, not a command.
func isDataCall(call *ast.CallExpr) bool {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	id, ok := sel.X.(*ast.Ident)
	if !ok {
		return false
	}
	switch id.Name {
	case "fmt", "strings", "bytes", "regexp", "errors", "path", "filepath",
		"sort", "strconv", "time", "os", "io", "json", "yaml", "http", "url",
		"context", "sync", "hash", "crypto", "encoding", "reflect", "unicode":
		return true
	}
	return false
}

func callName(fun ast.Expr) string {
	switch f := fun.(type) {
	case *ast.SelectorExpr:
		return f.Sel.Name
	case *ast.Ident:
		return f.Name
	case *ast.ParenExpr:
		return callName(f.X)
	}
	return ""
}

func dedupe(findings []finding) []finding {
	seen := make(map[string]bool)
	out := findings[:0]
	for _, f := range findings {
		key := fmt.Sprintf("%s\x00%d\x00%s\x00%s", f.file, f.line, f.reason, f.text)
		if seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, f)
	}
	return out
}

func sortFindings(findings []finding) {
	sort.Slice(findings, func(i, j int) bool {
		a, b := findings[i], findings[j]
		if a.file != b.file {
			return a.file < b.file
		}
		if a.line != b.line {
			return a.line < b.line
		}
		if a.reason != b.reason {
			return a.reason < b.reason
		}
		return a.text < b.text
	})
}
