package config

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// TestConfigFileRoundTripPreservesCommentsAndOrder checks that parsing and
// re-encoding keeps comments, key order and unrelated keys.
func TestConfigFileRoundTripPreservesCommentsAndOrder(t *testing.T) {
	body := `# head comment
broker:
  # alias comment
  alias: old  # inline comment
  public: true

send:
  request_timeout: 20s

custom:
  keep: me
`
	doc, err := parseConfigFile([]byte(body))
	if err != nil {
		t.Fatal(err)
	}
	if err := doc.setKey("broker.alias", stringValue("new-alias")); err != nil {
		t.Fatal(err)
	}
	out, err := doc.bytes()
	if err != nil {
		t.Fatal(err)
	}
	text := string(out)
	for _, want := range []string{"# head comment", "# alias comment", "# inline comment", "custom:", "keep: me"} {
		if !strings.Contains(text, want) {
			t.Errorf("output lost %q:\n%s", want, text)
		}
	}
	if strings.Index(text, "public:") > strings.Index(text, "send:") {
		t.Errorf("key order changed:\n%s", text)
	}
	back, err := parseConfigFile(out)
	if err != nil {
		t.Fatal(err)
	}
	if got := back.values["broker.alias"].String; got != "new-alias" {
		t.Errorf("alias = %q, want new-alias", got)
	}
	if !back.values["broker.public"].Bool {
		t.Error("public was not preserved")
	}
}

// TestConfigFilePreservesBlockSequenceStyle checks that a block sequence keeps
// its style when another key is set.
func TestConfigFilePreservesBlockSequenceStyle(t *testing.T) {
	body := `broker:
  advertise_extra:
    - a.example
    - b.example
  listen: ":17443"
`
	doc, err := parseConfigFile([]byte(body))
	if err != nil {
		t.Fatal(err)
	}
	if err := doc.setKey("broker.public", boolValue(true)); err != nil {
		t.Fatal(err)
	}
	out, err := doc.bytes()
	if err != nil {
		t.Fatal(err)
	}
	text := string(out)
	if !strings.Contains(text, "- a.example") || !strings.Contains(text, "- b.example") {
		t.Errorf("block sequence style changed:\n%s", text)
	}
}

// TestConfigFileCommentOnlyFirstSet checks that a comment-only file keeps its
// comments when the first key is set.
func TestConfigFileCommentOnlyFirstSet(t *testing.T) {
	doc, err := parseConfigFile([]byte("# keep this\n\n"))
	if err != nil {
		t.Fatal(err)
	}
	if err := doc.setKey("broker.alias", stringValue("hostA-17443")); err != nil {
		t.Fatal(err)
	}
	out, err := doc.bytes()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), "# keep this") {
		t.Errorf("comment-only header lost:\n%s", string(out))
	}
	back, err := parseConfigFile(out)
	if err != nil {
		t.Fatalf("encoded file does not parse: %v\n%s", err, out)
	}
	if back.values["broker.alias"].String != "hostA-17443" {
		t.Errorf("alias = %q", back.values["broker.alias"].String)
	}
}

func splitFileLines(s string) []string {
	return strings.Split(strings.TrimSuffix(s, "\n"), "\n")
}

// TestConfigFileSetUncommentsPlaceholderInPlace checks that setting a key that
// exists only as an inactive example line replaces that line in place without
// changing the line count or any other byte.
func TestConfigFileSetUncommentsPlaceholderInPlace(t *testing.T) {
	before := string(Template(ModeUser))
	c, path := newValueCore(t, before, "")
	c.mu.Lock()
	_, err := c.setLocked(Actor{}, "broker.advertise", stringValue("198.51.100.7:17443"))
	c.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	want := splitFileLines(before)
	replaced := -1
	for i, line := range want {
		if line == "  # advertise: 203.0.113.5:17443" {
			want[i] = "  advertise: 198.51.100.7:17443"
			replaced = i
			break
		}
	}
	if replaced < 0 {
		t.Fatal("template has no inactive advertise example")
	}
	got := splitFileLines(string(after))
	if len(got) != len(want) {
		t.Fatalf("line count changed from %d to %d:\n%s", len(want), len(got), after)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("line %d changed:\n want %q\n got  %q", i+1, want[i], got[i])
		}
	}
	if strings.Contains(string(after), "# advertise:") {
		t.Errorf("the inactive example line survived:\n%s", after)
	}
	if n := strings.Count(string(after), "\n  advertise: "); n != 1 {
		t.Errorf("effective advertise lines = %d, want 1:\n%s", n, after)
	}
}

// TestConfigFileSetAppendsWhenNoPlaceholder checks that a key is appended when
// its section has no matching placeholder line and the existing comment is kept.
func TestConfigFileSetAppendsWhenNoPlaceholder(t *testing.T) {
	body := "pairing:\n  # a comment that is not a placeholder\n  max_failures: 5\n"
	c, path := newValueCore(t, body, "")
	c.mu.Lock()
	_, err := c.setLocked(Actor{}, "pairing.max_attempts_per_minute", intValue(3))
	c.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	doc, err := parseConfigFile(after)
	if err != nil {
		t.Fatal(err)
	}
	if got := doc.values["pairing.max_attempts_per_minute"].Int; got != 3 {
		t.Errorf("pairing.max_attempts_per_minute = %d, want 3:\n%s", got, after)
	}
	if !strings.Contains(string(after), "# a comment that is not a placeholder") {
		t.Errorf("the existing comment was lost:\n%s", after)
	}
}

// TestConfigFileSetUpdatesEffectiveKeyInPlace checks that setting an existing
// key updates it in place and keeps the comment above it.
func TestConfigFileSetUpdatesEffectiveKeyInPlace(t *testing.T) {
	c, path := newValueCore(t, "broker:\n  # public comment\n  public: false\n", "")
	c.mu.Lock()
	_, err := c.setLocked(Actor{}, "broker.public", boolValue(true))
	c.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(after), "public: true") {
		t.Errorf("public was not updated:\n%s", after)
	}
	if !strings.Contains(string(after), "# public comment") {
		t.Errorf("the comment above the key was lost:\n%s", after)
	}
	if n := strings.Count(string(after), "public:"); n != 1 {
		t.Errorf("public appears %d times, want 1:\n%s", n, after)
	}
}

// TestConfigFileSetCreatesMissingSection checks that setting a key whose
// section is absent creates the section.
func TestConfigFileSetCreatesMissingSection(t *testing.T) {
	c, path := newValueCore(t, "log:\n  level: info\n", "")
	c.mu.Lock()
	_, err := c.setLocked(Actor{}, "broker.public", boolValue(true))
	c.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	doc, err := parseConfigFile(after)
	if err != nil {
		t.Fatal(err)
	}
	if !doc.values["broker.public"].Bool {
		t.Errorf("broker.public is missing after Set:\n%s", after)
	}
}

// TestConfigFileSetIgnoresPlaceholderInAnotherSection checks that the search
// for an inactive example line stays inside the key's own section.
func TestConfigFileSetIgnoresPlaceholderInAnotherSection(t *testing.T) {
	body := "send:\n  # level: debug\n  request_timeout: 20s\n"
	c, path := newValueCore(t, body, "")
	c.mu.Lock()
	_, err := c.setLocked(Actor{}, "log.level", stringValue("warn"))
	c.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(after), "  # level: debug") {
		t.Errorf("the placeholder in the send section was consumed:\n%s", after)
	}
	doc, err := parseConfigFile(after)
	if err != nil {
		t.Fatal(err)
	}
	if got := doc.values["log.level"].String; got != "warn" {
		t.Errorf("log.level = %q, want warn:\n%s", got, after)
	}
}

// TestConfigFileSetPlaceholderSearchStopsAtSectionEnd checks that the
// placeholder search stops at the end of the key's own section.
func TestConfigFileSetPlaceholderSearchStopsAtSectionEnd(t *testing.T) {
	body := []byte("log:\n  level: info\nsend:\n  # level: debug\n  request_timeout: 20s\n")
	spec, _ := lookupKey("log.level")
	got, ok := replacePlaceholderLine(body, "log", "level", spec, stringValue("warn"))
	if ok {
		t.Fatalf("replacePlaceholderLine crossed the section end:\n%s", got)
	}
}

// TestConfigFileSetIgnoresExplanationComment checks that a description comment
// mentioning "<leaf>:" in the middle of its text is not mistaken for a
// commented placeholder line.
func TestConfigFileSetIgnoresExplanationComment(t *testing.T) {
	body := "log:\n  # See level: below for the runtime log level.\n  request_timeout: 20s\n"
	c, path := newValueCore(t, body, "")
	c.mu.Lock()
	_, err := c.setLocked(Actor{}, "log.level", stringValue("warn"))
	c.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(after), "See level: below") {
		t.Errorf("the explanation comment was replaced:\n%s", after)
	}
	doc, err := parseConfigFile(after)
	if err != nil {
		t.Fatal(err)
	}
	if got := doc.values["log.level"].String; got != "warn" {
		t.Errorf("log.level = %q, want warn:\n%s", got, after)
	}
}

// TestConfigFileParseErrors checks that malformed, duplicate-key,
// multi-document and alias configurations are refused.
func TestConfigFileParseErrors(t *testing.T) {
	cases := []string{
		"broker: [\n",
		"broker: plain\n",
		"broker:\n  alias: a\n  alias: b\n",
		"broker:\n  alias: a\n---\nbroker:\n  alias: b\n",
		"base: &b\n  alias: a\nbroker:\n  <<: *b\n",
	}
	for _, body := range cases {
		if _, err := parseConfigFile([]byte(body)); err == nil {
			t.Errorf("expected a parse error for:\n%s", body)
		}
	}
}

// TestConfigFileCreateAndChmod checks that a new configuration file is created
// with mode 0600.
func TestConfigFileCreateAndChmod(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := writeConfigFile(path, []byte("broker:\n  alias: a\n"), ModeUser); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Errorf("mode = %o, want 600", perm)
	}
}

// TestConfigFileInPlacePreservesMetadata checks that an in-place rewrite keeps
// the inode, owner and mode.
func TestConfigFileInPlacePreservesMetadata(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte("broker:\n  alias: old\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o640); err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	wantSys := before.Sys().(*syscall.Stat_t)
	if err := writeConfigFile(path, []byte("broker:\n  alias: new\n"), ModeUser); err != nil {
		t.Fatal(err)
	}
	after, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	gotSys := after.Sys().(*syscall.Stat_t)
	if gotSys.Ino != wantSys.Ino {
		t.Errorf("inode changed: %d -> %d", wantSys.Ino, gotSys.Ino)
	}
	if gotSys.Uid != wantSys.Uid || gotSys.Gid != wantSys.Gid {
		t.Errorf("owner changed: %d:%d -> %d:%d", wantSys.Uid, wantSys.Gid, gotSys.Uid, gotSys.Gid)
	}
	if perm := after.Mode().Perm(); perm != 0o640 {
		t.Errorf("mode = %o, want 640", perm)
	}
}

// TestREQBrokerConfig002_SetPreservesFileMetadata checks that Set keeps the
// configuration file's inode, owner and mode.
func TestREQBrokerConfig002_SetPreservesFileMetadata(t *testing.T) {
	c, path := newValueCore(t, "broker:\n  alias: old\n", "")
	if err := os.Chmod(path, 0o640); err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	wantSys := before.Sys().(*syscall.Stat_t)
	c.mu.Lock()
	_, err = c.setLocked(Actor{}, "broker.public", boolValue(true))
	c.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	after, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	gotSys := after.Sys().(*syscall.Stat_t)
	if gotSys.Ino != wantSys.Ino || gotSys.Uid != wantSys.Uid || gotSys.Gid != wantSys.Gid {
		t.Errorf("metadata changed: inode %d->%d uid %d->%d gid %d->%d",
			wantSys.Ino, gotSys.Ino, wantSys.Uid, gotSys.Uid, wantSys.Gid, gotSys.Gid)
	}
	if perm := after.Mode().Perm(); perm != 0o640 {
		t.Errorf("mode = %o, want 640", perm)
	}
}

// TestConfigFileWriteFailure checks that writing under a non-directory path
// returns an error.
func TestConfigFileWriteFailure(t *testing.T) {
	dir := t.TempDir()
	blocker := filepath.Join(dir, "not-a-dir")
	if err := os.WriteFile(blocker, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	err := writeConfigFile(filepath.Join(blocker, "config.yaml"), []byte("x: y\n"), ModeUser)
	if err == nil {
		t.Fatal("expected a write error")
	}
}

// TestConfigFileNodeFor checks that nodeFor finds a present key's node and
// returns nil for an absent key.
func TestConfigFileNodeFor(t *testing.T) {
	doc, err := parseConfigFile([]byte("broker:\n  alias: a\n"))
	if err != nil {
		t.Fatal(err)
	}
	if n := doc.nodeFor("broker.alias"); n == nil || n.Value != "a" {
		t.Fatalf("nodeFor(alias) = %+v", n)
	}
	if n := doc.nodeFor("broker.public"); n != nil {
		t.Fatalf("nodeFor(public) = %+v, want nil", n)
	}
}

// TestReadConfigFileRejectsDirectory checks that reading a directory as the
// configuration file is an error naming the unreadable path.
func TestReadConfigFileRejectsDirectory(t *testing.T) {
	_, err := readConfigFile(t.TempDir())
	if err == nil {
		t.Fatal("readConfigFile accepted a directory as the configuration file")
	}
	if !strings.Contains(err.Error(), "cannot read") {
		t.Fatalf("readConfigFile error = %v, want it to name the unreadable path", err)
	}
}

// TestConfigFileParseRejectsMalformedDocuments checks that parseConfigFile
// refuses a malformed second document, a non-mapping top level, an anchored or
// non-scalar mapping key, a merge key, and a sequence nested past the limit.
func TestConfigFileParseRejectsMalformedDocuments(t *testing.T) {
	deepSequence := "a: " + strings.Repeat("[", 40) + strings.Repeat("]", 40) + "\n"
	cases := []struct{ name, body, want string }{
		{"malformed second document", "a: 1\n---\n[\n", "config file parse error"},
		{"top level sequence", "- a\n", "top level must be a mapping"},
		{"anchored key", "&x k: 1\n", "anchors and aliases are not supported"},
		{"non-scalar key", "? [a, b]\n: 1\n", "is not a scalar"},
		{"merge key", "a:\n  <<: 1\n", "merge keys are not supported"},
		{"deep sequence", deepSequence, "nesting is deeper than 32 levels"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parseConfigFile([]byte(tc.body))
			if err == nil {
				t.Fatalf("parseConfigFile accepted:\n%s", tc.body)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("parseConfigFile error = %v, want it to contain %q", err, tc.want)
			}
		})
	}
}

// TestLeadingCommentRequiresACommentOnlyDocument checks that the leading
// comment is the whole file only when every line is blank or a comment.
func TestLeadingCommentRequiresACommentOnlyDocument(t *testing.T) {
	commentOnly := "# a\n\n# b\n"
	if got := leadingComment([]byte(commentOnly)); got != commentOnly {
		t.Fatalf("leadingComment(comment-only) = %q, want the whole file", got)
	}
	if got := leadingComment([]byte("a: 1\n")); got != "" {
		t.Fatalf("leadingComment(file with content) = %q, want empty", got)
	}
}

// TestSectionAndLeafSplitsOnlyAtTheFirstDot checks that sectionAndLeaf splits
// at the first dot and leaves the remaining dots in the leaf.
func TestSectionAndLeafSplitsOnlyAtTheFirstDot(t *testing.T) {
	cases := []struct {
		key, section, leaf string
	}{
		{"broker.alias", "broker", "alias"},
		{"a.b.c", "a", "b.c"},
	}
	for _, tc := range cases {
		section, leaf := sectionAndLeaf(tc.key)
		if section != tc.section || leaf != tc.leaf {
			t.Errorf("sectionAndLeaf(%q) = (%q, %q), want (%q, %q)", tc.key, section, leaf, tc.section, tc.leaf)
		}
	}
}

// TestValueEqualComparesEachStringElement checks that two lists of the same
// length but different elements are not equal.
func TestValueEqualComparesEachStringElement(t *testing.T) {
	if !valueEqual(stringListValue([]string{"a", "b"}), stringListValue([]string{"a", "b"})) {
		t.Fatal("valueEqual reported two equal lists as different")
	}
	if valueEqual(stringListValue([]string{"a", "b"}), stringListValue([]string{"a", "c"})) {
		t.Fatal("valueEqual reported lists differing in the last element as equal")
	}
}

// TestConfigDocumentBytesAddsATrailingNewline checks that bytes adds a trailing
// newline to raw document bytes that lack one.
func TestConfigDocumentBytesAddsATrailingNewline(t *testing.T) {
	doc, err := parseConfigFile([]byte("broker:\n  alias: a"))
	if err != nil {
		t.Fatal(err)
	}
	out, err := doc.bytes()
	if err != nil {
		t.Fatalf("bytes: %v", err)
	}
	if got, want := string(out), "broker:\n  alias: a\n"; got != want {
		t.Fatalf("bytes = %q, want %q", got, want)
	}
}

// TestConfigFileSetReplacesOnlyTheRealPlaceholder checks that the placeholder
// search ignores a section header that only starts with the section name, a
// comment that only starts with the leaf name, and a comment whose leaf is
// followed by something other than a colon and whitespace.
func TestConfigFileSetReplacesOnlyTheRealPlaceholder(t *testing.T) {
	spec, _ := lookupKey("broker.advertise")
	body := []byte("brokers:\n  alias: decoy\nbroker:\n  # advertiseX\n  # advertise:not-a-placeholder\n  # advertise: 203.0.113.5:17443\n  public: true\n")
	got, ok := replacePlaceholderLine(body, "broker", "advertise", spec, stringValue("198.51.100.7:17443"))
	if !ok {
		t.Fatalf("replacePlaceholderLine found no placeholder in:\n%s", body)
	}
	text := string(got)
	if !strings.Contains(text, "  advertise: 198.51.100.7:17443\n") {
		t.Fatalf("the placeholder was not replaced:\n%s", text)
	}
	for _, keep := range []string{"brokers:", "alias: decoy", "# advertiseX", "# advertise:not-a-placeholder"} {
		if !strings.Contains(text, keep) {
			t.Errorf("the decoy %q was lost:\n%s", keep, text)
		}
	}
	if strings.Contains(text, "# advertise: 203.0.113.5:17443") {
		t.Errorf("the placeholder survived:\n%s", text)
	}
	if n, want := strings.Count(text, "\n"), strings.Count(string(body), "\n"); n != want {
		t.Errorf("line count changed from %d to %d", want, n)
	}
}

// TestConfigFileSetPlaceholderPreservesCRLF checks that replacing a
// placeholder in a file with CRLF line endings keeps the carriage return on
// every line.
func TestConfigFileSetPlaceholderPreservesCRLF(t *testing.T) {
	spec, _ := lookupKey("broker.advertise")
	body := []byte("broker:\r\n  # advertise: old\r\n  public: true\r\n")
	got, ok := replacePlaceholderLine(body, "broker", "advertise", spec, stringValue("198.51.100.7:17443"))
	if !ok {
		t.Fatalf("replacePlaceholderLine found no CRLF placeholder in:\n%q", body)
	}
	lines := strings.Split(string(got), "\n")
	if len(lines) != strings.Count(string(body), "\n")+1 {
		t.Fatalf("line count changed:\n%q", got)
	}
	for i, line := range lines[:len(lines)-1] {
		if !strings.HasSuffix(line, "\r") {
			t.Errorf("line %d lost its carriage return: %q", i+1, line)
		}
	}
	if want := "  advertise: 198.51.100.7:17443\r"; lines[1] != want {
		t.Fatalf("replaced line = %q, want %q", lines[1], want)
	}
}

// TestSectionHeaderIndentRejectsALineWithContent checks that a line with
// content after the section colon is not a section header, while an indented
// header reports its indent.
func TestSectionHeaderIndentRejectsALineWithContent(t *testing.T) {
	if _, ok := sectionHeaderIndent("broker: value", "broker"); ok {
		t.Fatal("sectionHeaderIndent accepted a line with content after the colon")
	}
	indent, ok := sectionHeaderIndent("  broker:  # comment", "broker")
	if !ok || indent != 2 {
		t.Fatalf("sectionHeaderIndent(indented header) = (%d, %v), want (2, true)", indent, ok)
	}
}

// TestReadConfigFileHashesParsedBytesWithoutSecondRead checks that the stored
// hash comes from the same single read that produced the parsed values.
func TestReadConfigFileHashesParsedBytesWithoutSecondRead(t *testing.T) {
	first := []byte("broker:\n  alias: first\n")
	second := []byte("broker:\n  alias: second\n")
	calls := 0
	readFile := func(string) ([]byte, error) {
		calls++
		if calls == 1 {
			return first, nil
		}
		return second, nil
	}

	doc, err := readConfigFileFrom("/tmp/config.yaml", readFile)
	if err != nil {
		t.Fatalf("readConfigFileFrom: %v", err)
	}
	if calls != 1 {
		t.Fatalf("read the file %d times, want exactly 1", calls)
	}
	if got, want := doc.contentHash, sha256.Sum256(first); got != want {
		t.Fatalf("contentHash = %x, want the hash of the parsed bytes %x", got, want)
	}
	if got := doc.values["broker.alias"].String; got != "first" {
		t.Fatalf("broker.alias = %q, want first", got)
	}
}

// TestWriteConfigFileCreatesParentDirWithDeploymentMode checks that a missing
// config directory is created with the deployment mode's directory permission
// and the file with 0600.
func TestWriteConfigFileCreatesParentDirWithDeploymentMode(t *testing.T) {
	old := syscall.Umask(0o022)
	t.Cleanup(func() { syscall.Umask(old) })

	cases := []struct {
		name    string
		mode    Mode
		dirMode os.FileMode
	}{
		{"user", ModeUser, 0o700},
		{"system", ModeSystem, 0o755},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "missing", "peers")
			path := filepath.Join(dir, "config.yaml")
			if err := writeConfigFile(path, []byte("broker:\n  alias: a\n"), tc.mode); err != nil {
				t.Fatalf("writeConfigFile: %v", err)
			}
			info, err := os.Stat(dir)
			if err != nil {
				t.Fatalf("stat directory: %v", err)
			}
			if got := info.Mode().Perm(); got != tc.dirMode {
				t.Fatalf("directory mode = %04o, want %04o", got, tc.dirMode)
			}
			fileInfo, err := os.Stat(path)
			if err != nil {
				t.Fatalf("stat file: %v", err)
			}
			if got := fileInfo.Mode().Perm(); got != 0o600 {
				t.Fatalf("file mode = %04o, want 0600", got)
			}
		})
	}
}

func newLimitTestCore(t *testing.T) (*core, string) {
	t.Helper()
	home := t.TempDir()
	c := newCore()
	c.skipDataCheck = true
	c.noBackground = true
	c.checkRuntime = func() (string, error) { return filepath.Join(home, "run"), nil }
	c.homeDir = func() (string, error) { return home, nil }
	c.hostname = func() (string, error) { return "hostA", nil }
	c.accountName = func() (string, error) { return "tester", nil }
	c.now = func() time.Time { return time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC) }
	c.routesSrc = watchTestRoutes{}
	dir := filepath.Join(home, ".peers")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.close)
	return c, filepath.Join(dir, "config.yaml")
}

func writeLimitFile(t *testing.T, path string, body []byte) {
	t.Helper()
	if err := os.WriteFile(path, body, 0o600); err != nil {
		t.Fatal(err)
	}
}

// TestConfigFileRejectsAnchorsAndAliases checks that a configuration file
// defining an anchor or using an alias is refused at load.
func TestConfigFileRejectsAnchorsAndAliases(t *testing.T) {
	cases := []struct{ name, body string }{
		{"alias", "x: &a [1]\ny: *a\n"},
		{"merge key", "x: &a {b: 1}\ny:\n  <<: *a\n"},
		{"plain anchor", "x: &a 1\n"},
		{"recursive", "x: &a [*a]\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, path := newLimitTestCore(t)
			writeLimitFile(t, path, []byte(tc.body))
			err := c.load(ModeUser, "")
			if err == nil {
				t.Fatal("load accepted a configuration file with an anchor or alias")
			}
			if !strings.Contains(err.Error(), "anchors and aliases are not supported") {
				t.Fatalf("load error = %v, want it to name anchors and aliases", err)
			}
		})
	}
}

// TestConfigFileRejectsRecursiveAnchorOnReload checks that a reload refuses a
// file with a recursive anchor and keeps the running values.
func TestConfigFileRejectsRecursiveAnchorOnReload(t *testing.T) {
	c, path := newWatchCore(t, "broker:\n  alias: old\n", false, nil)
	writeLimitFile(t, path, []byte("x: &a [*a]\n"))

	c.rescanOnce()

	if got := aliasOf(t, c); got != "old" {
		t.Fatalf("alias = %q after reloading a file with a recursive anchor, want old", got)
	}
}

func doublingAliasFile(levels int) string {
	var b strings.Builder
	b.WriteString("a0: &a0 [0]\n")
	for i := 1; i < levels; i++ {
		fmt.Fprintf(&b, "a%d: &a%d [*a%d, *a%d]\n", i, i, i-1, i-1)
	}
	return b.String()
}

// TestConfigFileRejectsExponentialAliases checks that a small file whose
// aliases would expand exponentially is refused quickly.
func TestConfigFileRejectsExponentialAliases(t *testing.T) {
	body := doublingAliasFile(30)
	done := make(chan error, 1)
	go func() {
		_, err := parseConfigFile([]byte(body))
		done <- err
	}()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("parseConfigFile accepted a file with aliases")
		}
		if !strings.Contains(err.Error(), "anchors and aliases are not supported") {
			t.Fatalf("parseConfigFile error = %v, want it to name anchors and aliases", err)
		}
	case <-time.After(eventTimeout):
		t.Fatalf("parseConfigFile did not return within %s for a file with 30 levels of doubling aliases", eventTimeout)
	}
}

func oversizedConfigBody() []byte {
	body := []byte("pairing:\n  max_failures: 7\n")
	pad := (1 << 20) + 1 - len(body)
	return append(body, bytes.Repeat([]byte("#"), pad)...)
}

// TestConfigFileRejectsOversizedFile checks that a file above the 1 MiB limit
// is refused as a read error instead of being loaded.
func TestConfigFileRejectsOversizedFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	writeLimitFile(t, path, oversizedConfigBody())

	if _, err := readConfigFile(path); err == nil {
		t.Fatal("readConfigFile accepted a file of 1 MiB + 1 byte")
	} else if !strings.Contains(err.Error(), "larger than 1 MiB") {
		t.Fatalf("readConfigFile error = %v, want it to name the 1 MiB limit", err)
	}

	c, loadPath := newLimitTestCore(t)
	writeLimitFile(t, loadPath, oversizedConfigBody())
	if err := c.load(ModeUser, ""); err == nil {
		t.Fatal("load accepted a file of 1 MiB + 1 byte")
	} else if !strings.Contains(err.Error(), "larger than 1 MiB") {
		t.Fatalf("load error = %v, want it to name the 1 MiB limit", err)
	}
}

// TestReadConfigFileFromEnforcesTheLimitForAnyReader checks that the limit is
// enforced even when the reader returns an oversized body.
func TestReadConfigFileFromEnforcesTheLimitForAnyReader(t *testing.T) {
	body := []byte("broker:\n  alias: " + strings.Repeat("x", 1<<20))
	if len(body) <= maxConfigFileBytes {
		t.Fatalf("the test body is %d bytes, want more than the %d byte limit", len(body), maxConfigFileBytes)
	}
	readFile := func(string) ([]byte, error) { return body, nil }

	if _, err := readConfigFileFrom("/tmp/config.yaml", readFile); err == nil {
		t.Fatal("readConfigFileFrom accepted an oversized body from its reader")
	} else if !strings.Contains(err.Error(), "larger than 1 MiB") {
		t.Fatalf("readConfigFileFrom error = %v, want it to name the 1 MiB limit", err)
	}
}

// TestConfigFileAcceptsFileAtTheLimit checks that a file of exactly 1 MiB is
// read.
func TestConfigFileAcceptsFileAtTheLimit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	writeLimitFile(t, path, bytes.Repeat([]byte("#"), 1<<20))

	if _, err := readConfigFile(path); err != nil {
		t.Fatalf("readConfigFile rejected a file of exactly 1 MiB: %v", err)
	}
}

// TestConfigFileReloadKeepsValuesForOversizedFile checks that a reload with an
// oversized file keeps the running values.
func TestConfigFileReloadKeepsValuesForOversizedFile(t *testing.T) {
	c, path := newWatchCore(t, "pairing:\n  max_failures: 5\n", false, nil)
	writeLimitFile(t, path, oversizedConfigBody())

	c.rescanOnce()

	c.mu.Lock()
	got := c.values["pairing.max_failures"].Int
	c.mu.Unlock()
	if got != 5 {
		t.Fatalf("pairing.max_failures = %d after reloading an oversized file, want 5", got)
	}
}

// TestConfigFileSetRefusesOversizedFile checks that Set fails and leaves the
// file untouched when the file on disk is above the limit.
func TestConfigFileSetRefusesOversizedFile(t *testing.T) {
	c, path := newWatchCore(t, "pairing:\n  max_failures: 5\n", false, nil)
	before := oversizedConfigBody()
	writeLimitFile(t, path, before)

	c.mu.Lock()
	_, err := c.setLocked(Actor{}, "pairing.max_failures", intValue(9))
	c.mu.Unlock()
	if err == nil {
		t.Fatal("Set accepted an oversized configuration file")
	}
	if !strings.Contains(err.Error(), "larger than 1 MiB") {
		t.Fatalf("Set error = %v, want it to name the 1 MiB limit", err)
	}
	after, readErr := os.ReadFile(path)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if !bytes.Equal(after, before) {
		t.Fatal("Set rewrote the configuration file after refusing it")
	}
}

func nestedMappingFile(depth int) string {
	var b strings.Builder
	for i := 0; i < depth-1; i++ {
		b.WriteString(strings.Repeat("  ", i))
		b.WriteString("a:\n")
	}
	b.WriteString(strings.Repeat("  ", depth-1))
	b.WriteString("a: 1\n")
	return b.String()
}

// TestConfigFileRespectsNestingLimit checks that 32 levels of nesting parse and
// 33 are refused.
func TestConfigFileRespectsNestingLimit(t *testing.T) {
	if _, err := parseConfigFile([]byte(nestedMappingFile(32))); err != nil {
		t.Fatalf("32 levels of nesting did not parse: %v", err)
	}
	if _, err := parseConfigFile([]byte(nestedMappingFile(33))); err == nil {
		t.Fatal("parseConfigFile accepted 33 levels of nesting")
	} else if !strings.Contains(err.Error(), "nesting is deeper than 32 levels") {
		t.Fatalf("parseConfigFile error = %v, want it to name the nesting limit", err)
	}

	for _, mode := range []Mode{ModeSystem, ModeUser} {
		if _, err := parseConfigFile(Template(mode)); err != nil {
			t.Errorf("Template(%v) no longer parses: %v", mode, err)
		}
	}
}

// TestWriteConfigFileDoesNotFollowSymlink checks that writing through a
// symbolic link fails and leaves the link's target unchanged.
func TestWriteConfigFileDoesNotFollowSymlink(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "target.yaml")
	original := []byte("broker:\n  alias: original\n")
	if err := os.WriteFile(target, original, 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "config.yaml")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}

	err := writeConfigFile(link, []byte("broker:\n  alias: changed\n"), ModeUser)
	if err == nil {
		t.Fatal("writeConfigFile wrote through a symbolic link")
	}
	if !errors.Is(err, ErrFileWrite) {
		t.Fatalf("writeConfigFile error = %v, want ErrFileWrite", err)
	}

	got, readErr := os.ReadFile(target)
	if readErr != nil {
		t.Fatalf("read the link target: %v", readErr)
	}
	if !bytes.Equal(got, original) {
		t.Fatalf("the link target changed:\ngot:\n%s\nwant:\n%s", got, original)
	}
}

// assertOpenFlags checks the O_NOFOLLOW requirement on one recorded open call
// and, when wantCreate is set, that the call creates a new file exclusively.
func assertOpenFlags(t *testing.T, call int, flags []int, wantCreate bool) {
	t.Helper()
	if call >= len(flags) {
		t.Fatalf("open calls = %d, want call %d", len(flags), call+1)
	}
	got := flags[call]
	if got&unix.O_NOFOLLOW == 0 {
		t.Errorf("open call %d flags = %#x, want O_NOFOLLOW", call+1, got)
	}
	if wantCreate {
		if got&os.O_CREATE == 0 || got&os.O_EXCL == 0 {
			t.Errorf("open call %d flags = %#x, want O_CREATE and O_EXCL", call+1, got)
		}
	} else if got&os.O_CREATE != 0 {
		t.Errorf("open call %d flags = %#x, want no O_CREATE", call+1, got)
	}
}

// TestWriteConfigFileReportsDirectoryCreationFailure checks that a failed
// parent-directory creation is reported as ErrFileWrite.
func TestWriteConfigFileReportsDirectoryCreationFailure(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "missing-target")
	link := filepath.Join(dir, "config-dir")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}

	err := writeConfigFile(filepath.Join(link, "config.yaml"), []byte("broker:\n  alias: a\n"), ModeUser)
	if err == nil {
		t.Fatal("writeConfigFile wrote through a dangling directory symlink")
	}
	if !errors.Is(err, ErrFileWrite) {
		t.Fatalf("writeConfigFile error = %v, want ErrFileWrite", err)
	}
	if !strings.Contains(err.Error(), "mkdir") {
		t.Fatalf("writeConfigFile error = %v, want the directory-creation failure", err)
	}
}

// TestWriteConfigFileReportsTruncateFailure checks that a truncate failure of
// the config write reports ErrFileWrite with the target path and leaves the
// content unchanged.
func TestWriteConfigFileReportsTruncateFailure(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	original := []byte("existing: value\n")
	if err := os.WriteFile(path, original, 0o600); err != nil {
		t.Fatal(err)
	}
	readOnly, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = readOnly.Close() }()

	old := openConfigFileForWrite
	t.Cleanup(func() { openConfigFileForWrite = old })
	// A FIFO would make darwin report the later seek instead of truncate.
	openConfigFileForWrite = func(string, int, os.FileMode) (*os.File, error) {
		return readOnly, nil
	}

	err = writeConfigFile(path, []byte("broker:\n  alias: a\n"), ModeUser)
	if err == nil {
		t.Fatal("writeConfigFile truncated a file opened read-only")
	}
	if !errors.Is(err, ErrFileWrite) {
		t.Fatalf("writeConfigFile error = %v, want ErrFileWrite", err)
	}
	if !strings.Contains(err.Error(), "truncate") {
		t.Fatalf("writeConfigFile error = %v, want the truncate failure", err)
	}
	if !strings.Contains(err.Error(), path) {
		t.Fatalf("writeConfigFile error = %v, want the target path %s", err, path)
	}
	got, readErr := os.ReadFile(path)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if !bytes.Equal(got, original) {
		t.Fatalf("file content = %q, want %q", got, original)
	}
}

// TestWriteConfigFileReopensAFileCreatedConcurrently checks that a file
// created between the first open and the exclusive create is reopened and
// written in place.
func TestWriteConfigFileReopensAFileCreatedConcurrently(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")

	old := openConfigFileForWrite
	t.Cleanup(func() { openConfigFileForWrite = old })
	var flags []int
	openConfigFileForWrite = func(name string, flag int, perm os.FileMode) (*os.File, error) {
		flags = append(flags, flag)
		if flag&os.O_CREATE != 0 {
			created, err := os.OpenFile(name, flag, perm)
			if err != nil {
				return nil, err
			}
			_ = created.Close()
			return nil, &os.PathError{Op: "open", Path: name, Err: syscall.EEXIST}
		}
		return os.OpenFile(name, flag, perm)
	}

	data := []byte("broker:\n  alias: a\n")
	if err := writeConfigFile(path, data, ModeUser); err != nil {
		t.Fatalf("writeConfigFile: %v", err)
	}
	if len(flags) != 3 {
		t.Fatalf("open calls = %d, want 3", len(flags))
	}
	assertOpenFlags(t, 0, flags, false)
	assertOpenFlags(t, 1, flags, true)
	assertOpenFlags(t, 2, flags, false)
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("file content = %q, want %q", got, data)
	}
}

// TestWriteConfigFileReportsFailedReopen checks that a file that disappears
// before it can be reopened is reported as ErrFileWrite.
func TestWriteConfigFileReportsFailedReopen(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")

	old := openConfigFileForWrite
	t.Cleanup(func() { openConfigFileForWrite = old })
	var flags []int
	openConfigFileForWrite = func(name string, flag int, perm os.FileMode) (*os.File, error) {
		flags = append(flags, flag)
		if flag&os.O_CREATE != 0 {
			created, err := os.OpenFile(name, flag, perm)
			if err == nil {
				_ = created.Close()
			}
			_ = os.Remove(name)
			return nil, &os.PathError{Op: "open", Path: name, Err: syscall.EEXIST}
		}
		return os.OpenFile(name, flag, perm)
	}

	err := writeConfigFile(path, []byte("broker:\n  alias: a\n"), ModeUser)
	if !errors.Is(err, ErrFileWrite) {
		t.Fatalf("writeConfigFile error = %v, want ErrFileWrite", err)
	}
	if len(flags) != 3 {
		t.Fatalf("open calls = %d, want 3", len(flags))
	}
	assertOpenFlags(t, 1, flags, true)
	assertOpenFlags(t, 2, flags, false)
}

// TestWriteConfigFileReportsModeFailure checks that a failed chmod on the file
// created by the exclusive open is reported as ErrFileWrite.
func TestWriteConfigFileReportsModeFailure(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	created, err := os.CreateTemp(dir, "created-")
	if err != nil {
		t.Fatal(err)
	}
	if err := created.Close(); err != nil {
		t.Fatal(err)
	}

	old := openConfigFileForWrite
	t.Cleanup(func() { openConfigFileForWrite = old })
	var flags []int
	openConfigFileForWrite = func(name string, flag int, perm os.FileMode) (*os.File, error) {
		flags = append(flags, flag)
		if flag&os.O_CREATE != 0 {
			return created, nil
		}
		return os.OpenFile(name, flag, perm)
	}

	err = writeConfigFile(path, []byte("broker:\n  alias: a\n"), ModeUser)
	if !errors.Is(err, ErrFileWrite) {
		t.Fatalf("writeConfigFile error = %v, want ErrFileWrite", err)
	}
	if !strings.Contains(err.Error(), "chmod") {
		t.Fatalf("writeConfigFile error = %v, want the chmod failure", err)
	}
	if len(flags) != 2 {
		t.Fatalf("open calls = %d, want 2", len(flags))
	}
}

// TestConfigFileEmptyDocumentKeepsRaw checks that a comment-only file parses as
// an empty document whose bytes are returned unchanged.
func TestConfigFileEmptyDocumentKeepsRaw(t *testing.T) {
	body := []byte("# first line\n\n# second line\n")
	doc, err := parseConfigFile(body)
	if err != nil {
		t.Fatal(err)
	}
	if !doc.empty {
		t.Fatal("a file holding only comments did not parse as an empty document")
	}
	out, err := doc.bytes()
	if err != nil {
		t.Fatal(err)
	}
	if string(out) != string(body) {
		t.Errorf("bytes() = %q, want the exact parsed bytes %q", out, body)
	}
}

// TestREQBrokerConfig021_ConfigFileCreationModes checks that a missing config
// file is created 0600 in both deployment forms.
func TestREQBrokerConfig021_ConfigFileCreationModes(t *testing.T) {
	cases := []struct {
		name string
		mode Mode
		want os.FileMode
	}{
		{"user", ModeUser, 0o600},
		{"system", ModeSystem, 0o600},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, path := newValueCore(t, "", "")
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
			c.mode = tc.mode
			installCoreForTest(t, c)

			if _, err := Set(Actor{}, "broker.public", boolValue(true)); err != nil {
				t.Fatal(err)
			}
			info, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			if perm := info.Mode().Perm(); perm != tc.want {
				t.Errorf("created config file mode = %o, want %o", perm, tc.want)
			}
		})
	}
}

// TestSetSystemCreatesConfigFileWith0600 checks that a system Broker creates a
// configuration file with mode 0600.
func TestSetSystemCreatesConfigFileWith0600(t *testing.T) {
	c, path := newValueCore(t, "", "")
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	c.mode = ModeSystem
	installCoreForTest(t, c)

	if _, err := Set(Actor{}, "broker.public", boolValue(true)); err != nil {
		t.Fatalf("Set: %v", err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Errorf("system Broker created the config file with mode %04o, want 0600", perm)
	}
}

// TestParseConfigFileDoesNotParseRelays checks that a configuration file's
// relays section is recorded as present but neither parsed into entries nor
// kept, so a loaded configuration document holds no relay API key.
func TestParseConfigFileDoesNotParseRelays(t *testing.T) {
	body := "broker:\n  public: true\nrelays:\n  home:\n    address: home.example.net:17444\n    api_key: " + relayTestSecret + "\n"
	doc, err := parseConfigFile([]byte(body))
	if err != nil {
		t.Fatalf("parseConfigFile() error = %v", err)
	}
	if !doc.hasRelaysSection {
		t.Error("hasRelaysSection = false, want true")
	}
	if doc.relaysParsed || len(doc.relays) != 0 {
		t.Fatalf("parseConfigFile parsed the relays section: parsed=%v entries=%d", doc.relaysParsed, len(doc.relays))
	}
}
