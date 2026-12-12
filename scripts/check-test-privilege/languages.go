// The Python and TypeScript scan of check-test-privilege. It reads the files
// lexically, so make lint needs neither Python nor Node.js, and it maps each
// finding onto the Go scanner's rule names and classes so a rootreq marker
// exempts the same uses.

package main

import (
	"path"
	"regexp"
	"strings"
)

// langString stands in for a byte of a string literal in a masked source.
const langString = byte(2)

// langComment is one comment span.
type langComment struct {
	start, end int
	text       string
}

// langFile is a source with its strings and comments masked out.
type langFile struct {
	source   string
	masked   string
	comments []langComment
}

// newLangFile masks the strings and comments of a Python or TypeScript source.
func newLangFile(src string, python bool) *langFile {
	masked := []byte(src)
	blank := func(start, end int, with byte) {
		for k := start; k < end && k < len(masked); k++ {
			if masked[k] != '\n' {
				masked[k] = with
			}
		}
	}
	var comments []langComment
	for i := 0; i < len(src); {
		switch {
		case python && src[i] == '#':
			j := i
			for j < len(src) && src[j] != '\n' {
				j++
			}
			comments = append(comments, langComment{start: i, end: j, text: src[i:j]})
			blank(i, j, ' ')
			i = j
		case !python && src[i] == '/' && i+1 < len(src) && src[i+1] == '/':
			j := i
			for j < len(src) && src[j] != '\n' {
				j++
			}
			comments = append(comments, langComment{start: i, end: j, text: src[i:j]})
			blank(i, j, ' ')
			i = j
		case !python && src[i] == '/' && i+1 < len(src) && src[i+1] == '*':
			j := i + 2
			for j+1 < len(src) && (src[j] != '*' || src[j+1] != '/') {
				j++
			}
			if j+1 < len(src) {
				j += 2
			} else {
				j = len(src)
			}
			comments = append(comments, langComment{start: i, end: j, text: src[i:j]})
			blank(i, j, ' ')
			i = j
		case src[i] == '"' || src[i] == '\'' || (!python && src[i] == '`'):
			j := langScanString(src, i, python)
			blank(i, j, langString)
			i = j
		default:
			i++
		}
	}
	return &langFile{source: src, masked: string(masked), comments: comments}
}

// langScanString returns the index just past the string at src[i].
func langScanString(src string, i int, python bool) int {
	q := src[i]
	if python && i+2 < len(src) && src[i+1] == q && src[i+2] == q {
		for j := i + 3; j < len(src); j++ {
			if src[j] == '\\' {
				j++
				continue
			}
			if src[j] == q && j+2 < len(src) && src[j+1] == q && src[j+2] == q {
				return j + 3
			}
		}
		return len(src)
	}
	for j := i + 1; j < len(src); j++ {
		switch src[j] {
		case '\\':
			j++
		case q:
			return j + 1
		case '\n':
			if q != '`' {
				return j
			}
		}
	}
	return len(src)
}

// langLineAt returns the 1-based line of offset.
func langLineAt(text string, offset int) int {
	if offset > len(text) {
		offset = len(text)
	}
	return 1 + strings.Count(text[:offset], "\n")
}

// langArg is one call argument span and its Python keyword name.
type langArg struct {
	keyword    string
	start, end int
}

// langCall is one call expression.
type langCall struct {
	callee, fn, receiver string
	start                int
	args                 []langArg
	line                 int
}

// langCalls returns every call expression in the masked source.
func langCalls(lex *langFile, python bool) []langCall {
	src, masked := lex.source, lex.masked
	var calls []langCall
	for i := 0; i < len(masked); {
		if !langIdentStart(masked[i]) {
			i++
			continue
		}
		segments, _, next := langReadDotted(masked, i)
		open, ok := langCallOpen(masked, next)
		if !ok {
			i++
			continue
		}
		close := langMatch(masked, open, '(', ')')
		if close < 0 {
			i = open + 1
			continue
		}
		receiver := ""
		if len(segments) > 1 {
			receiver = strings.Join(segments[:len(segments)-1], ".")
		}
		calls = append(calls, langCall{
			callee:   strings.Join(segments, "."),
			fn:       segments[len(segments)-1],
			receiver: receiver,
			start:    i,
			args:     langSplitArgs(lex, open, close, python),
			line:     langLineAt(src, i),
		})
		i = open + 1
	}
	return calls
}

// langReadDotted reads an identifier chain at masked[i].
func langReadDotted(masked string, i int) ([]string, []int, int) {
	var segments []string
	var starts []int
	for {
		j := i
		for j < len(masked) && langIdentPart(masked[j]) {
			j++
		}
		segments = append(segments, masked[i:j])
		starts = append(starts, i)
		dot := langSkipInline(masked, j)
		if dot < len(masked) && masked[dot] == '.' {
			next := langSkipInline(masked, dot+1)
			if next < len(masked) && langIdentStart(masked[next]) {
				i = next
				continue
			}
		}
		return segments, starts, j
	}
}

// langCallOpen returns the index of the '(' that opens a call after the callee
// that ends at i. A TypeScript optional call (?.() ) and non-null assertion
// (!()) reach the same parenthesis.
func langCallOpen(masked string, i int) (int, bool) {
	i = langSkipInline(masked, i)
	if i >= len(masked) {
		return i, false
	}
	if masked[i] == '(' {
		return i, true
	}
	if masked[i] == '!' {
		if j := langSkipInline(masked, i+1); j < len(masked) && masked[j] == '(' {
			return j, true
		}
	}
	if masked[i] == '?' {
		j := langSkipInline(masked, i+1)
		if j < len(masked) && masked[j] == '.' {
			j = langSkipInline(masked, j+1)
			if j < len(masked) && masked[j] == '(' {
				return j, true
			}
		}
	}
	return i, false
}

// langMatch returns the index of the bracket matching the one at masked[i].
func langMatch(masked string, i int, open, close byte) int {
	depth := 0
	for ; i < len(masked); i++ {
		switch masked[i] {
		case open:
			depth++
		case close:
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

// langSplitArgs splits a call's arguments at top-level commas.
func langSplitArgs(lex *langFile, open, close int, python bool) []langArg {
	masked := lex.masked
	var args []langArg
	depth := 0
	start := open + 1
	flush := func(end int) {
		s, e := langTrim(lex.source, start, end)
		if s >= e {
			return
		}
		arg := langArg{start: s, end: e}
		if python {
			arg.keyword = langKeyword(masked[s:e])
		}
		args = append(args, arg)
	}
	for i := open + 1; i < close; i++ {
		switch masked[i] {
		case '(', '[', '{':
			depth++
		case ')', ']', '}':
			depth--
		case ',':
			if depth == 0 {
				flush(i)
				start = i + 1
			}
		}
	}
	flush(close)
	return args
}

// langKeyword returns the keyword of a Python `name=value` argument.
func langKeyword(masked string) string {
	for i := 0; i < len(masked); i++ {
		if masked[i] != '=' {
			continue
		}
		var prev, next byte
		if i > 0 {
			prev = masked[i-1]
		}
		if i+1 < len(masked) {
			next = masked[i+1]
		}
		if next == '=' || prev == '=' || prev == '!' || prev == '<' || prev == '>' || prev == ':' {
			continue
		}
		name := strings.TrimSpace(masked[:i])
		if langIdentifier(name) {
			return name
		}
		return ""
	}
	return ""
}

// langKeywordArg returns the argument with the given Python keyword name.
func langKeywordArg(c langCall, name string) (langArg, bool) {
	for _, a := range c.args {
		if a.keyword == name {
			return a, true
		}
	}
	return langArg{}, false
}

// langTrim trims whitespace from a span of src.
func langTrim(src string, start, end int) (int, int) {
	if end > len(src) {
		end = len(src)
	}
	for start < end && isLangSpace(src[start]) {
		start++
	}
	for end > start && isLangSpace(src[end-1]) {
		end--
	}
	return start, end
}

// isLangSpace reports whether c is whitespace.
func isLangSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r'
}

// langIdentStart reports whether c can start an identifier.
func langIdentStart(c byte) bool {
	return c == '_' || c == '$' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z'
}

// langIdentPart reports whether c can appear in an identifier.
func langIdentPart(c byte) bool {
	return langIdentStart(c) || c >= '0' && c <= '9'
}

// langIdentifier reports whether s is a single identifier.
func langIdentifier(s string) bool {
	if s == "" || !langIdentStart(s[0]) {
		return false
	}
	for i := 1; i < len(s); i++ {
		if !langIdentPart(s[i]) {
			return false
		}
	}
	return true
}

// langSkipInline skips spaces and tabs.
func langSkipInline(s string, i int) int {
	for i < len(s) && (s[i] == ' ' || s[i] == '\t') {
		i++
	}
	return i
}

// langStringValue returns the value of a string literal expression. An
// f-string or template literal yields the text before its first substitution.
func langStringValue(raw string, python bool) (string, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", false
	}
	i := 0
	fstring := false
	if python {
		for i < len(raw) && strings.IndexByte("rRbBuUfF", raw[i]) >= 0 {
			if raw[i] == 'f' || raw[i] == 'F' {
				fstring = true
			}
			i++
		}
	}
	if i >= len(raw) {
		return "", false
	}
	q := raw[i]
	if q != '\'' && q != '"' && (python || q != '`') {
		return "", false
	}
	triple := i+2 < len(raw) && raw[i+1] == q && raw[i+2] == q
	start := i + 1
	if triple {
		start = i + 3
	}
	end := -1
	for j := start; j < len(raw); j++ {
		if raw[j] == '\\' {
			j++
			continue
		}
		if raw[j] != q {
			continue
		}
		if triple {
			if j+2 < len(raw) && raw[j+1] == q && raw[j+2] == q {
				end = j
				break
			}
			continue
		}
		end = j
		break
	}
	if end < 0 {
		return "", false
	}
	rest := raw[end+1:]
	if triple {
		rest = raw[end+3:]
	}
	if strings.TrimSpace(rest) != "" {
		return "", false
	}
	content := raw[start:end]
	switch {
	case python && fstring:
		return langFstringPrefix(content), true
	case !python && q == '`':
		return langTemplatePrefix(content), true
	default:
		return langUnescape(content), true
	}
}

// langFstringPrefix returns the literal text of an f-string before its first
// substitution.
func langFstringPrefix(content string) string {
	var b strings.Builder
	for i := 0; i < len(content); i++ {
		if content[i] == '\\' && i+1 < len(content) {
			b.WriteByte(content[i+1])
			i++
			continue
		}
		if content[i] == '{' {
			if i+1 < len(content) && content[i+1] == '{' {
				b.WriteByte('{')
				i++
				continue
			}
			break
		}
		b.WriteByte(content[i])
	}
	return b.String()
}

// langTemplatePrefix returns the literal text of a template literal before its
// first substitution.
func langTemplatePrefix(content string) string {
	var b strings.Builder
	for i := 0; i < len(content); i++ {
		if content[i] == '\\' && i+1 < len(content) {
			b.WriteByte(content[i+1])
			i++
			continue
		}
		if content[i] == '$' && i+1 < len(content) && content[i+1] == '{' {
			break
		}
		b.WriteByte(content[i])
	}
	return b.String()
}

// langUnescape decodes the common escapes of a string literal.
func langUnescape(content string) string {
	var b strings.Builder
	for i := 0; i < len(content); i++ {
		if content[i] != '\\' || i+1 >= len(content) {
			b.WriteByte(content[i])
			continue
		}
		i++
		switch content[i] {
		case 'n':
			b.WriteByte('\n')
		case 't':
			b.WriteByte('\t')
		case 'r':
			b.WriteByte('\r')
		default:
			b.WriteByte(content[i])
		}
	}
	return b.String()
}

// langAddHits turns rule hits into findings with their classes.
func langAddHits(rel string, hits []hit) []finding {
	var out []finding
	for _, h := range hits {
		out = append(out, finding{File: rel, Line: h.line, Class: ruleClass(h.rule), Rule: h.rule, Text: h.text})
	}
	return out
}

// langArgWords returns the string words of one call argument: every string
// element of a list literal, or the argument's own string literal.
func langArgWords(lex *langFile, a langArg, python bool) []word {
	raw := strings.TrimSpace(lex.source[a.start:a.end])
	if strings.HasPrefix(raw, "[") {
		masked := lex.masked[a.start:a.end]
		open := strings.IndexByte(masked, '[')
		close := strings.LastIndexByte(masked, ']')
		if open >= 0 && close > open {
			var words []word
			for _, span := range langElements(lex, a.start+open, a.start+close) {
				if value, ok := langStringValue(lex.source[span[0]:span[1]], python); ok {
					words = append(words, word{text: value, line: langLineAt(lex.source, span[0])})
				}
			}
			return words
		}
	}
	if value, ok := langStringValue(raw, python); ok {
		return []word{{text: value, line: langLineAt(lex.source, a.start)}}
	}
	return nil
}

// langElements splits a bracketed literal's elements.
func langElements(lex *langFile, open, close int) [][2]int {
	masked := lex.masked
	var spans [][2]int
	depth := 0
	start := open + 1
	for i := start; i < close; i++ {
		switch masked[i] {
		case '(', '[', '{':
			depth++
		case ')', ']', '}':
			depth--
		case ',':
			if depth == 0 {
				spans = append(spans, [2]int{start, i})
				start = i + 1
			}
		}
	}
	spans = append(spans, [2]int{start, close})
	out := spans[:0]
	for _, span := range spans {
		s, e := langTrim(lex.source, span[0], span[1])
		if s < e {
			out = append(out, [2]int{s, e})
		}
	}
	return out
}

// langExecFindings classifies the string arguments of an exec-style call.
func langExecFindings(rel string, lex *langFile, c langCall, python bool) []finding {
	var words []word
	for _, a := range c.args {
		words = append(words, langArgWords(lex, a, python)...)
	}
	return langAddHits(rel, classify(words, cmdAny))
}

// langFirstString returns the first string literal among a call's arguments.
func langFirstString(lex *langFile, c langCall, python bool) (string, int, bool) {
	for _, a := range c.args {
		raw := strings.TrimSpace(lex.source[a.start:a.end])
		if value, ok := langStringValue(raw, python); ok {
			return value, langLineAt(lex.source, a.start), true
		}
	}
	return "", 0, false
}

// langScriptFindings classifies a call's command string as a shell script.
func langScriptFindings(rel string, lex *langFile, c langCall, python bool) []finding {
	value, line, ok := langFirstString(lex, c, python)
	if !ok {
		return nil
	}
	return langAddHits(rel, scriptTextHits(value, line))
}

// langListFindings classifies every list or array literal of string literals.
func langListFindings(rel string, lex *langFile, python bool) []finding {
	masked := lex.masked
	var out []finding
	for i := 0; i < len(masked); i++ {
		if masked[i] != '[' || !langListStartsAt(masked, i) {
			continue
		}
		close := langMatch(masked, i, '[', ']')
		if close < 0 {
			continue
		}
		elements := langElements(lex, i, close)
		if len(elements) == 0 {
			continue
		}
		var words []word
		allStrings := true
		for _, span := range elements {
			value, ok := langStringValue(lex.source[span[0]:span[1]], python)
			if !ok {
				allStrings = false
				break
			}
			words = append(words, word{text: value, line: langLineAt(lex.source, span[0])})
		}
		if !allStrings {
			continue
		}
		out = append(out, langAddHits(rel, classify(words, cmdAny))...)
	}
	return out
}

// langListStartsAt reports whether the '[' at masked[i] opens a list literal
// rather than an index access.
func langListStartsAt(masked string, i int) bool {
	j := i - 1
	for j >= 0 && (masked[j] == ' ' || masked[j] == '\t' || masked[j] == '\n' || masked[j] == '\r') {
		j--
	}
	if j < 0 {
		return true
	}
	c := masked[j]
	return !langIdentPart(c) && c != ')' && c != ']' && c != langString
}

// langImports returns the module names a file imports.
func langImports(src string, python bool) []string {
	var modules []string
	for _, line := range strings.Split(src, "\n") {
		trimmed := strings.TrimSpace(line)
		if python {
			switch {
			case strings.HasPrefix(trimmed, "from "):
				fields := strings.Fields(trimmed)
				if len(fields) >= 2 {
					modules = append(modules, fields[1])
				}
			case strings.HasPrefix(trimmed, "import "):
				for _, item := range strings.Split(strings.TrimPrefix(trimmed, "import "), ",") {
					fields := strings.Fields(strings.TrimSpace(item))
					if len(fields) > 0 {
						modules = append(modules, fields[0])
					}
				}
			}
			continue
		}
		if strings.Contains(trimmed, "import") || strings.Contains(trimmed, "require") {
			modules = append(modules, quotedModules(trimmed)...)
		}
	}
	return modules
}

// quotedModules returns the quoted module names of an import or require line.
func quotedModules(line string) []string {
	var out []string
	for i := 0; i < len(line); i++ {
		if line[i] != '\'' && line[i] != '"' && line[i] != '`' {
			continue
		}
		q := line[i]
		for j := i + 1; j < len(line); j++ {
			if line[j] == '\\' {
				j++
				continue
			}
			if line[j] == q {
				out = append(out, line[i+1:j])
				i = j
				break
			}
		}
	}
	return out
}

// captureModule reports whether a module name is a packet-capture library.
func captureModule(module string) bool {
	first := strings.Split(module, ".")[0]
	base := path.Base(strings.ReplaceAll(module, ":", "/"))
	return strings.Contains(first, "pcap") || first == "scapy" || first == "cap" ||
		strings.Contains(base, "pcap") || base == "scapy" || base == "cap"
}

// langCaptureFindings reports a capture library import and every AF_PACKET
// use.
func langCaptureFindings(rel string, lex *langFile, python bool) []finding {
	var out []finding
	for _, module := range langImports(lex.source, python) {
		if captureModule(module) {
			out = append(out, finding{File: rel, Line: 1, Class: ruleClass("packet-capture"), Rule: "packet-capture", Text: module})
		}
	}
	masked := lex.masked
	for i := 0; i+len("AF_PACKET") <= len(masked); i++ {
		if !strings.HasPrefix(masked[i:], "AF_PACKET") {
			continue
		}
		if i > 0 && langIdentPart(masked[i-1]) {
			continue
		}
		if end := i + len("AF_PACKET"); end < len(masked) && langIdentPart(masked[end]) {
			continue
		}
		out = append(out, finding{File: rel, Line: langLineAt(lex.source, i), Class: ruleClass("packet-capture"), Rule: "packet-capture", Text: "AF_PACKET"})
	}
	return out
}

// pyExecCalls are the Python calls whose arguments are an exec argument list.
var pyExecCalls = map[string]bool{
	"subprocess.run":                 true,
	"subprocess.call":                true,
	"subprocess.check_call":          true,
	"subprocess.check_output":        true,
	"subprocess.Popen":               true,
	"asyncio.create_subprocess_exec": true,
}

// pyShellCalls are the Python calls whose command string is a shell script.
var pyShellCalls = map[string]bool{
	"os.system":                       true,
	"os.popen":                        true,
	"subprocess.getoutput":            true,
	"subprocess.getstatusoutput":      true,
	"asyncio.create_subprocess_shell": true,
}

// pyImportModules are the modules whose functions the scanner follows.
var pyImportModules = map[string]bool{"subprocess": true, "os": true, "asyncio": true}

// pythonImports records the names a Python file binds those modules to.
type pythonImports struct {
	aliases   map[string]string
	functions map[string]string
}

// collectPythonImports reads the import statements of the masked source, a
// parenthesized multi-line from-import and comments inside it included.
func collectPythonImports(lex *langFile) pythonImports {
	p := pythonImports{aliases: map[string]string{}, functions: map[string]string{}}
	lines := strings.Split(lex.masked, "\n")
	for i := 0; i < len(lines); i++ {
		trimmed := strings.TrimSpace(lines[i])
		switch {
		case strings.HasPrefix(trimmed, "import "):
			for _, item := range strings.Split(strings.TrimPrefix(trimmed, "import "), ",") {
				fields := strings.Fields(item)
				if len(fields) == 0 || !pyImportModules[fields[0]] {
					continue
				}
				local := fields[0]
				if len(fields) >= 3 && fields[1] == "as" {
					local = fields[2]
				}
				p.aliases[local] = fields[0]
			}
		case strings.HasPrefix(trimmed, "from "):
			rest := strings.TrimPrefix(trimmed, "from ")
			k := strings.Index(rest, " import ")
			if k < 0 {
				continue
			}
			module := strings.TrimSpace(rest[:k])
			if !pyImportModules[module] {
				continue
			}
			names := strings.TrimSpace(rest[k+len(" import "):])
			for parentDepth(names) > 0 && i+1 < len(lines) {
				i++
				names += "\n" + lines[i]
			}
			names = strings.ReplaceAll(strings.TrimSpace(strings.Trim(names, "()")), "\n", " ")
			for _, item := range strings.Split(names, ",") {
				fields := strings.Fields(strings.TrimSpace(item))
				if len(fields) == 0 || fields[0] == "*" {
					continue
				}
				local := fields[0]
				if len(fields) >= 3 && fields[1] == "as" {
					local = fields[2]
				}
				p.functions[local] = module + "." + fields[0]
			}
		}
	}
	return p
}

// parentDepth returns the unbalanced open parenthesis count of s.
func parentDepth(s string) int {
	depth := 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		}
	}
	return depth
}

// pythonEffectiveCallee returns the module function c calls, or "".
func pythonEffectiveCallee(c langCall, imports pythonImports) string {
	if c.receiver != "" {
		if module, ok := imports.aliases[c.receiver]; ok {
			return module + "." + c.fn
		}
		return ""
	}
	if full, ok := imports.functions[c.fn]; ok {
		return full
	}
	return ""
}

// pythonRootSyscalls are the Python identity-changing calls.
var pyRootSyscalls = map[string]bool{
	"setuid": true, "seteuid": true, "setgid": true, "setegid": true,
	"setgroups": true, "setresuid": true, "setresgid": true,
	"chroot": true, "unshare": true, "setns": true,
}

// tsRootSyscalls are the Node identity-changing calls.
var tsRootSyscalls = map[string]bool{
	"setuid": true, "seteuid": true, "setgid": true, "setegid": true,
	"setgroups": true, "initgroups": true,
}

// tsExecFunctions are the child_process calls whose arguments are an exec list.
var tsExecFunctions = map[string]bool{
	"spawn": true, "spawnSync": true, "execFile": true, "execFileSync": true, "fork": true,
}

// tsShellFunctions are the child_process calls whose command string is a shell
// script.
var tsShellFunctions = map[string]bool{
	"exec": true, "execSync": true,
}

// childBinding records the child_process names a TypeScript file imports.
type childBinding struct {
	names map[string]bool
	funcs map[string]string
}

// langImportPattern matches an ES import statement on the masked source: no
// semicolon may appear in the clause, and the module is a masked string.
var langImportPattern = regexp.MustCompile(`(?s)\bimport\s+([^;]*?)\s+from\s+(\x02+)`)

// langRequirePattern matches a require call on the masked source.
var langRequirePattern = regexp.MustCompile(`(?s)\b(?:const|let|var)\s+([^;]*?)=\s*require\(\s*(\x02+)\s*\)`)

// langImportEqualsPattern matches the TypeScript `import name = require(...)`
// form.
var langImportEqualsPattern = regexp.MustCompile(`(?s)\bimport\s+([A-Za-z_$][A-Za-z0-9_$]*)\s*=\s*require\(\s*(\x02+)\s*\)`)

// langImportMatch is one import or require statement.
type langImportMatch struct {
	clause string
	module string
}

// langImportsMatches returns the imports and requires of a masked TypeScript
// source.
func langImportsMatches(src, masked string) []langImportMatch {
	var out []langImportMatch
	collect := func(re *regexp.Regexp) {
		for pos := 0; pos < len(masked); {
			loc := re.FindStringSubmatchIndex(masked[pos:])
			if loc == nil {
				return
			}
			start := pos + loc[0]
			clause := masked[pos+loc[2] : pos+loc[3]]
			if !langSingleStatementClause(clause) {
				pos = start + 1
				continue
			}
			module, ok := langStringValue(src[pos+loc[4]:pos+loc[5]], false)
			if ok {
				out = append(out, langImportMatch{clause: strings.TrimSpace(clause), module: module})
			}
			pos += loc[1]
		}
	}
	collect(langImportPattern)
	collect(langRequirePattern)
	collect(langImportEqualsPattern)
	return out
}

// langTopLevelComma returns the first comma outside brackets, or -1.
func langTopLevelComma(s string) int {
	depth := 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '(', '[', '{':
			depth++
		case ')', ']', '}':
			if depth > 0 {
				depth--
			}
		case ',':
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

// langSingleStatementClause reports whether a clause stays within one
// statement.
func langSingleStatementClause(clause string) bool {
	for _, word := range []string{"import", "const", "let", "var"} {
		if langContainsWord(clause, word) {
			return false
		}
	}
	return true
}

// langContainsWord reports whether s holds word as a whole identifier.
func langContainsWord(s, word string) bool {
	for i := 0; i+len(word) <= len(s); i++ {
		if !strings.HasPrefix(s[i:], word) {
			continue
		}
		if i > 0 && langIdentPart(s[i-1]) {
			continue
		}
		if end := i + len(word); end < len(s) && langIdentPart(s[end]) {
			continue
		}
		return true
	}
	return false
}

// collectChildBindings reads the child_process imports and requires.
func collectChildBindings(lex *langFile) childBinding {
	b := childBinding{names: map[string]bool{}, funcs: map[string]string{}}
	for _, m := range langImportsMatches(lex.source, lex.masked) {
		if m.module == "child_process" || m.module == "node:child_process" {
			addChildClause(&b, m.clause)
		}
	}
	return b
}

// addChildClause records one import clause.
func addChildClause(b *childBinding, clause string) {
	clause = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(clause), "type "))
	if i := langTopLevelComma(clause); i >= 0 {
		first := strings.TrimSpace(clause[:i])
		rest := strings.TrimSpace(clause[i+1:])
		if langIdentifier(first) {
			b.names[first] = true
		}
		addChildClause(b, rest)
		return
	}
	switch {
	case strings.HasPrefix(clause, "* as "):
		b.names[strings.TrimSpace(strings.TrimPrefix(clause, "* as "))] = true
	case strings.HasPrefix(clause, "{"):
		inner := strings.TrimSpace(strings.TrimSuffix(strings.TrimPrefix(clause, "{"), "}"))
		for _, item := range strings.Split(inner, ",") {
			parts := strings.Fields(strings.TrimSpace(item))
			switch {
			case len(parts) == 1:
				b.funcs[parts[0]] = parts[0]
			case len(parts) == 3 && parts[1] == "as":
				b.funcs[parts[2]] = parts[0]
			}
		}
	case clause != "":
		b.names[clause] = true
	}
}

// childFunction returns the child_process function c calls.
func childFunction(c langCall, b childBinding) (string, bool) {
	if c.receiver != "" {
		if b.names[strings.Split(c.receiver, ".")[0]] {
			return c.fn, true
		}
		return "", false
	}
	if orig, ok := b.funcs[c.fn]; ok {
		return orig, true
	}
	return "", false
}

// pyShellTrue reports whether a subprocess call passes shell=True.
func pyShellTrue(lex *langFile, c langCall) bool {
	a, ok := langKeywordArg(c, "shell")
	if !ok {
		return false
	}
	text := strings.TrimSpace(lex.source[a.start:a.end])
	if i := strings.IndexByte(text, '='); i >= 0 {
		text = strings.TrimSpace(text[i+1:])
	}
	return text == "True" || text == "true" || text == "1"
}

// scanPython scans one Python file for the privilege rules.
func scanPython(rel string, data []byte) ([]finding, []marker, error) {
	lex := newLangFile(string(data), true)
	imports := collectPythonImports(lex)
	var findings []finding
	findings = append(findings, langCaptureFindings(rel, lex, true)...)
	findings = append(findings, langListFindings(rel, lex, true)...)
	for _, c := range langCalls(lex, true) {
		callee := c.callee
		if effective := pythonEffectiveCallee(c, imports); effective != "" {
			callee = effective
		}
		switch {
		case pyShellCalls[callee]:
			findings = append(findings, langScriptFindings(rel, lex, c, true)...)
		case pyExecCalls[callee]:
			if pyShellTrue(lex, c) {
				findings = append(findings, langScriptFindings(rel, lex, c, true)...)
			} else {
				findings = append(findings, langExecFindings(rel, lex, c, true)...)
			}
		}
		if name := rootSyscallName(c, true); name != "" {
			findings = append(findings, finding{File: rel, Line: c.line, Class: ruleClass("root-syscall"), Rule: "root-syscall", Text: name})
		}
	}
	findings = append(findings, pythonRootGuards(rel, lex)...)
	return findings, langMarkers(rel, lex, true), nil
}

// scanTypeScript scans one TypeScript file for the privilege rules.
func scanTypeScript(rel string, data []byte) ([]finding, []marker, error) {
	lex := newLangFile(string(data), false)
	bindings := collectChildBindings(lex)
	var findings []finding
	findings = append(findings, langCaptureFindings(rel, lex, false)...)
	findings = append(findings, langListFindings(rel, lex, false)...)
	for _, c := range langCalls(lex, false) {
		if fn, ok := childFunction(c, bindings); ok {
			switch {
			case tsShellFunctions[fn]:
				findings = append(findings, langScriptFindings(rel, lex, c, false)...)
			case tsExecFunctions[fn]:
				findings = append(findings, langExecFindings(rel, lex, c, false)...)
			}
		}
		if name := rootSyscallName(c, false); name != "" {
			findings = append(findings, finding{File: rel, Line: c.line, Class: ruleClass("root-syscall"), Rule: "root-syscall", Text: name})
		}
	}
	findings = append(findings, typeScriptRootGuards(rel, lex)...)
	return findings, langMarkers(rel, lex, false), nil
}

// rootSyscallName returns the identity-changing call c names, or "".
func rootSyscallName(c langCall, python bool) string {
	if python {
		if pyRootSyscalls[c.fn] && (c.receiver == "" || c.receiver == "os") {
			return c.callee
		}
		return ""
	}
	if tsRootSyscalls[c.fn] && c.receiver == "process" {
		return c.callee
	}
	return ""
}

// pythonRootGuards reports an if whose body skips when the caller is not root.
func pythonRootGuards(rel string, lex *langFile) []finding {
	lines := strings.Split(lex.masked, "\n")
	var out []finding
	for i := 0; i < len(lines); i++ {
		trimmed := strings.TrimSpace(lines[i])
		switch {
		case strings.HasPrefix(trimmed, "if "):
			colon := strings.LastIndexByte(trimmed, ':')
			if colon < 0 {
				continue
			}
			notRoot, ok := pythonComparisonNearCall(trimmed[:colon])
			if !ok || !notRoot {
				continue
			}
			body := trimmed[colon+1:]
			indent := langIndent(lines[i])
			for j := i + 1; j < len(lines); j++ {
				if strings.TrimSpace(lines[j]) == "" {
					continue
				}
				if langIndent(lines[j]) <= indent {
					break
				}
				body += "\n" + lines[j]
			}
			if skipsInBody(body) {
				out = append(out, finding{File: rel, Line: i + 1, Class: ruleClass("root-guard"), Rule: "root-guard", Text: "os.geteuid() != 0"})
			}
		case strings.HasPrefix(trimmed, "@") || strings.HasPrefix(trimmed, "pytestmark"):
			statement, end := gatherPythonStatement(lines, i)
			kind, ok := pythonSkipKind(statement)
			if !ok {
				continue
			}
			notRoot, ok := pythonComparisonNearCall(statement)
			if !ok {
				continue
			}
			if (kind == "skipif" && notRoot) || (kind == "skipunless" && !notRoot) {
				out = append(out, finding{File: rel, Line: i + 1, Class: ruleClass("root-guard"), Rule: "root-guard", Text: "pytest.mark.skipif os.geteuid() != 0"})
			}
			i = end
		}
	}
	return out
}

// gatherPythonStatement joins the lines of a parenthesized or bracketed
// statement.
func gatherPythonStatement(lines []string, start int) (string, int) {
	statement := lines[start]
	j := start
	for statementDepth(statement) > 0 && j+1 < len(lines) {
		j++
		statement += "\n" + lines[j]
	}
	return statement, j
}

// statementDepth returns the unbalanced bracket count of s.
func statementDepth(s string) int {
	depth := 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '(', '[', '{':
			depth++
		case ')', ']', '}':
			if depth > 0 {
				depth--
			}
		}
	}
	return depth
}

// pythonSkipKind returns the skip form a decorator or pytestmark uses.
func pythonSkipKind(statement string) (string, bool) {
	lower := strings.ToLower(statement)
	switch {
	case strings.Contains(lower, "skipunless"):
		return "skipunless", true
	case strings.Contains(lower, "skipif"):
		return "skipif", true
	}
	return "", false
}

// pyComparisonOps are the operators a Python guard uses.
var pyComparisonOps = []string{"!=", "==", ">=", "<=", ">", "<"}

// tsComparisonOps are the operators a TypeScript guard uses.
var tsComparisonOps = []string{"!==", "===", "!=", "==", ">=", "<=", ">", "<"}

// pythonComparisonNearCall reports whether the text compares a geteuid or
// getuid call with 0 directly and whether that comparison is true only outside
// root.
func pythonComparisonNearCall(text string) (bool, bool) {
	return comparisonNearCall(text, pyComparisonOps)
}

// tsComparisonNearCall reports the same for a TypeScript condition.
func tsComparisonNearCall(text string) (bool, bool) {
	return comparisonNearCall(text, tsComparisonOps)
}

// comparisonNearCall finds a geteuid or getuid call and the comparison
// adjacent to it.
func comparisonNearCall(text string, ops []string) (bool, bool) {
	for i := 0; i < len(text); i++ {
		name := ""
		switch {
		case strings.HasPrefix(text[i:], "geteuid"):
			name = "geteuid"
		case strings.HasPrefix(text[i:], "getuid"):
			name = "getuid"
		}
		if name == "" {
			continue
		}
		if i > 0 && langIdentPart(text[i-1]) {
			continue
		}
		j := i + len(name)
		if j < len(text) && langIdentPart(text[j]) {
			continue
		}
		j = langSkipInline(text, j)
		if j < len(text) && text[j] == '?' {
			j = langSkipInline(text, j+1)
			if j < len(text) && text[j] == '.' {
				j = langSkipInline(text, j+1)
			}
		}
		if j < len(text) && text[j] == '!' {
			j = langSkipInline(text, j+1)
		}
		if j >= len(text) || text[j] != '(' {
			continue
		}
		close := langMatch(text, j, '(', ')')
		if close < 0 {
			continue
		}
		if notRoot, ok := comparisonAfter(text, advancePastGroups(text, close+1), ops); ok {
			return notRoot, true
		}
		chainStart := i
		for chainStart > 0 {
			c := text[chainStart-1]
			if langIdentPart(c) || c == '.' || c == ' ' || c == '\t' {
				chainStart--
				continue
			}
			break
		}
		if notRoot, ok := comparisonBefore(text, chainStart, ops); ok {
			return notRoot, true
		}
		i = close
	}
	return false, false
}

// advancePastGroups returns the position of the comparison operator after a uid
// call, stepping over a `?? <literal>` fallback and the closing parentheses that
// wrap the call.
func advancePastGroups(text string, pos int) int {
	for {
		pos = langSkipInline(text, pos)
		if pos+1 < len(text) && text[pos] == '?' && text[pos+1] == '?' {
			pos = skipLangLiteral(text, langSkipInline(text, pos+2))
			continue
		}
		if pos < len(text) && text[pos] == ')' {
			pos++
			continue
		}
		return pos
	}
}

// skipLangLiteral returns the end of one literal token at pos: a signed number,
// a keyword or identifier, or the masked span of a string literal.
func skipLangLiteral(text string, pos int) int {
	if pos < len(text) && (text[pos] == '-' || text[pos] == '+') {
		pos++
	}
	switch {
	case pos < len(text) && text[pos] >= '0' && text[pos] <= '9':
		for pos < len(text) && (text[pos] >= '0' && text[pos] <= '9' || text[pos] == '.') {
			pos++
		}
	case pos < len(text) && langIdentStart(text[pos]):
		for pos < len(text) && langIdentPart(text[pos]) {
			pos++
		}
	case pos < len(text) && text[pos] == langString:
		for pos < len(text) && text[pos] == langString {
			pos++
		}
	}
	return pos
}

// comparisonAfter reads `op 0` after a geteuid call.
func comparisonAfter(text string, pos int, ops []string) (bool, bool) {
	op, next, ok := readComparison(text, pos, ops)
	if !ok {
		return false, false
	}
	next = langSkipInline(text, next)
	if next >= len(text) || text[next] != '0' {
		return false, false
	}
	if next+1 < len(text) && text[next+1] >= '0' && text[next+1] <= '9' {
		return false, false
	}
	return notRootOp(op), true
}

// comparisonBefore reads `0 op` before a geteuid call.
func comparisonBefore(text string, callStart int, ops []string) (bool, bool) {
	i := callStart - 1
	for i >= 0 && isLangSpace(text[i]) {
		i--
	}
	for _, op := range ops {
		start := i - len(op) + 1
		if start < 0 || text[start:i+1] != op {
			continue
		}
		k := start - 1
		for k >= 0 && isLangSpace(text[k]) {
			k--
		}
		if k < 0 || text[k] != '0' {
			return false, false
		}
		if k > 0 && langIdentPart(text[k-1]) {
			return false, false
		}
		return notRootReversedOp(op), true
	}
	return false, false
}

// readComparison reads a comparison operator at pos.
func readComparison(text string, pos int, ops []string) (string, int, bool) {
	pos = langSkipInline(text, pos)
	for _, op := range ops {
		if strings.HasPrefix(text[pos:], op) {
			return op, pos + len(op), true
		}
	}
	return "", pos, false
}

// notRootOp reports whether `geteuid() op 0` is true only outside root.
func notRootOp(op string) bool {
	return op == "!=" || op == "!==" || op == ">"
}

// notRootReversedOp reports whether `0 op geteuid()` is true only outside root.
func notRootReversedOp(op string) bool {
	return op == "!=" || op == "!==" || op == "<"
}

// typeScriptRootGuards reports an if whose body skips when the caller is not
// root.
func typeScriptRootGuards(rel string, lex *langFile) []finding {
	masked := lex.masked
	var out []finding
	for i := 0; i < len(masked); i++ {
		if !strings.HasPrefix(masked[i:], "if") || (i > 0 && langIdentPart(masked[i-1])) {
			continue
		}
		if j := i + 2; j < len(masked) && langIdentPart(masked[j]) {
			continue
		}
		open := langSkipInline(masked, i+2)
		if open >= len(masked) || masked[open] != '(' {
			continue
		}
		close := langMatch(masked, open, '(', ')')
		if close < 0 {
			continue
		}
		condition := masked[open+1 : close]
		notRoot, ok := tsComparisonNearCall(condition)
		if !ok || !notRoot {
			continue
		}
		bodyStart := langSkipInline(masked, close+1)
		body := ""
		if bodyStart < len(masked) && masked[bodyStart] == '{' {
			end := langMatch(masked, bodyStart, '{', '}')
			if end < 0 {
				continue
			}
			body = masked[bodyStart+1 : end]
		} else {
			end := bodyStart
			for end < len(masked) && masked[end] != ';' && masked[end] != '\n' {
				end++
			}
			body = masked[bodyStart:end]
		}
		if skipsInBody(body) {
			out = append(out, finding{File: rel, Line: langLineAt(lex.source, i), Class: ruleClass("root-guard"), Rule: "root-guard", Text: "process.geteuid() != 0"})
		}
	}
	return out
}

// skipsInBody reports whether a guard body skips or exits.
func skipsInBody(body string) bool {
	lower := strings.ToLower(body)
	for _, word := range []string{"skip", "exit", "return", "raise", "throw"} {
		if strings.Contains(lower, word) {
			return true
		}
	}
	return false
}

// langIndent returns the indentation width of a line.
func langIndent(line string) int {
	width := 0
	for i := 0; i < len(line); i++ {
		switch line[i] {
		case ' ':
			width++
		case '\t':
			width += 8
		default:
			return width
		}
	}
	return width
}

// langMarkers returns the rootreq markers of a Python or TypeScript file. A
// file marker must sit in the file's first comment block, as in Go.
func langMarkers(rel string, lex *langFile, python bool) []marker {
	var out []marker
	blockStart, blockEnd, hasBlock := langFirstCommentBlock(lex, python)
	for _, c := range lex.comments {
		text := c.text
		switch {
		case python && strings.HasPrefix(text, "#"):
			text = strings.TrimSpace(text[1:])
		case !python && strings.HasPrefix(text, "//"):
			text = strings.TrimSpace(text[2:])
		default:
			continue
		}
		kind := byte(0)
		inner := ""
		switch {
		case strings.HasPrefix(text, allowMarker) && isMarkerBoundary(strings.TrimPrefix(text, allowMarker)):
			kind = 'L'
			inner = strings.TrimPrefix(text, allowMarker)
		case strings.HasPrefix(text, fileMarker) && isMarkerBoundary(strings.TrimPrefix(text, fileMarker)):
			kind = 'F'
			inner = strings.TrimPrefix(text, fileMarker)
		default:
			continue
		}
		ids, reason := splitIDsAndReason(strings.Fields(inner))
		line := langLineAt(lex.source, c.start)
		if kind == 'F' {
			if !hasBlock || line < blockStart || line > blockEnd {
				continue
			}
			out = append(out, marker{File: rel, Line: line, Kind: 'F', ReqIDs: ids, Reason: reason})
			continue
		}
		start, end := line, line
		if langOnlySpaceBefore(lex.source, c.start) {
			start, end = line+1, line+1
		}
		out = append(out, marker{File: rel, Line: line, Kind: kind, Start: start, End: end, ReqIDs: ids, Reason: reason})
	}
	return out
}

// langFirstCommentBlock returns the first contiguous comment block's start and
// end line. A block starts on the first non-blank line and ends at the first
// blank or code line.
func langFirstCommentBlock(lex *langFile, python bool) (int, int, bool) {
	lines := strings.Split(lex.source, "\n")
	i := 0
	for i < len(lines) && strings.TrimSpace(lines[i]) == "" {
		i++
	}
	if i >= len(lines) || !langCommentLine(strings.TrimSpace(lines[i]), python) {
		return 0, 0, false
	}
	start := i + 1
	end := start
	inBlock := false
	for j := i; j < len(lines); j++ {
		trim := strings.TrimSpace(lines[j])
		if inBlock {
			if strings.Contains(trim, "*/") {
				inBlock = false
			}
			end = j + 1
			continue
		}
		if trim == "" || !langCommentLine(trim, python) {
			break
		}
		if !python && strings.HasPrefix(trim, "/*") && !strings.Contains(trim, "*/") {
			inBlock = true
		}
		end = j + 1
	}
	return start, end, true
}

// langCommentLine reports whether a trimmed line is a comment line.
func langCommentLine(trim string, python bool) bool {
	if python {
		return strings.HasPrefix(trim, "#")
	}
	return strings.HasPrefix(trim, "//") || strings.HasPrefix(trim, "/*") || strings.HasPrefix(trim, "*")
}

// langOnlySpaceBefore reports whether only whitespace precedes off on its line.
func langOnlySpaceBefore(src string, off int) bool {
	start := off
	for start > 0 && src[start-1] != '\n' {
		start--
	}
	return strings.TrimSpace(src[start:off]) == ""
}
