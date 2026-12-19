package inbox

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func aContinuedInLine(sessionID, continuedInSessionID string) string {
	return fmt.Sprintf(`{"type":"continued-in","sessionId":%q,"continuedInSessionId":%q}`,
		sessionID, continuedInSessionID)
}

func aWriteTranscript(t *testing.T, configDir, project, name string, data []byte, modTime time.Time) string {
	t.Helper()
	projectDir := filepath.Join(configDir, "projects", project)
	if err := os.MkdirAll(projectDir, 0o700); err != nil {
		t.Fatalf("creating project directory: %v", err)
	}
	path := filepath.Join(projectDir, name)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("writing transcript %s: %v", path, err)
	}
	aSetModTime(t, path, modTime)
	return path
}

// TestContinuedFrom_FindsLine checks that a complete matching continued-in line in a recent transcript returns its sessionId.
func TestContinuedFrom_FindsLine(t *testing.T) {
	dir := t.TempDir()
	now := time.Unix(1700000100, 0)
	content := `{"type":"user"}` + "\n" + aContinuedInLine("original-session", "background-session") + "\n"
	path := aWriteTranscript(t, dir, "project-a", "original-session.jsonl", []byte(content), now.Add(-5*time.Second))

	if got := continuedFrom(dir, "background-session", now); got != "original-session" {
		t.Fatalf("continuedFrom = %q, want original-session (transcript %s)", got, path)
	}

	aSetModTime(t, path, time.Now())
	if got := ContinuedFrom(dir, "background-session"); got != "original-session" {
		t.Fatalf("ContinuedFrom = %q, want original-session", got)
	}
}

// TestContinuedFrom_DefaultConfigDir checks that an empty configuration directory resolves as Lookup does.
func TestContinuedFrom_DefaultConfigDir(t *testing.T) {
	home := t.TempDir()
	other := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("CLAUDE_CONFIG_DIR", other)
	now := time.Unix(1700000100, 0)

	homeDir := filepath.Join(home, ".claude")
	aWriteTranscript(t, homeDir, "project", "original.jsonl",
		[]byte(aContinuedInLine("from-home", "background")+"\n"), now.Add(-time.Second))
	aWriteTranscript(t, other, "project", "original.jsonl",
		[]byte(aContinuedInLine("from-env", "background")+"\n"), now.Add(-time.Second))

	if got := continuedFrom("", "background", now); got != "from-home" {
		t.Fatalf("continuedFrom with empty configDir = %q, want from-home from the home directory", got)
	}
}

// TestContinuedFrom_WindowEdges checks that a transcript modified exactly 60 seconds before now is read and one modified later than that is not.
func TestContinuedFrom_WindowEdges(t *testing.T) {
	now := time.Unix(1700000100, 0)
	cases := []struct {
		name    string
		modTime time.Time
		want    string
	}{
		{"60-seconds-exact", now.Add(-60 * time.Second), "original"},
		{"60-seconds-and-1ms", now.Add(-60*time.Second - time.Millisecond), ""},
		{"61-seconds", now.Add(-61 * time.Second), ""},
		{"1ms-after-now", now.Add(time.Millisecond), "original"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			line := aContinuedInLine("original", "background") + "\n"
			aWriteTranscript(t, dir, "project", "original.jsonl", []byte(line), tc.modTime)
			if got := continuedFrom(dir, "background", now); got != tc.want {
				t.Fatalf("continuedFrom = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestContinuedFrom_32Newest checks that only the 32 most recently modified transcripts in the window are read.
func TestContinuedFrom_32Newest(t *testing.T) {
	now := time.Unix(1700000100, 0)

	t.Run("match in 32nd is read and 33rd is not", func(t *testing.T) {
		dir := t.TempDir()
		for i := 0; i < 33; i++ {
			content := `{"type":"user"}` + "\n"
			switch i {
			case 31:
				content += aContinuedInLine("original-32", "background") + "\n"
			case 32:
				content += aContinuedInLine("original-33", "background") + "\n"
			}
			aWriteTranscript(t, dir, "project", fmt.Sprintf("session-%02d.jsonl", i),
				[]byte(content), now.Add(-time.Duration(i+1)*time.Second))
		}
		if got := continuedFrom(dir, "background", now); got != "original-32" {
			t.Fatalf("continuedFrom = %q, want original-32 from the 32nd transcript", got)
		}
	})

	t.Run("match only in 33rd is not read", func(t *testing.T) {
		dir := t.TempDir()
		for i := 0; i < 33; i++ {
			content := `{"type":"user"}` + "\n"
			if i == 32 {
				content += aContinuedInLine("original-33", "background") + "\n"
			}
			aWriteTranscript(t, dir, "project", fmt.Sprintf("session-%02d.jsonl", i),
				[]byte(content), now.Add(-time.Duration(i+1)*time.Second))
		}
		if got := continuedFrom(dir, "background", now); got != "" {
			t.Fatalf("continuedFrom = %q, want empty when only the 33rd transcript matches", got)
		}
	})

	t.Run("future-modified match counts toward the 32 newest", func(t *testing.T) {
		dir := t.TempDir()
		for i := 0; i < 33; i++ {
			content := `{"type":"user"}` + "\n"
			var modTime time.Time
			switch {
			case i < 31:
				modTime = now.Add(time.Duration(i+2) * time.Millisecond) // newer than the match
			case i == 31:
				modTime = now.Add(time.Millisecond)
				content += aContinuedInLine("original", "background") + "\n"
			default:
				modTime = now.Add(-time.Second) // 33rd, outside the 32 newest
				content += aContinuedInLine("older", "background") + "\n"
			}
			aWriteTranscript(t, dir, "project", fmt.Sprintf("session-%02d.jsonl", i), []byte(content), modTime)
		}
		if got := continuedFrom(dir, "background", now); got != "original" {
			t.Fatalf("continuedFrom = %q, want original from the future-modified 32nd transcript", got)
		}
	})
}

// TestContinuedFrom_TailLines checks that only complete lines within the last 4 KiB are read.
func TestContinuedFrom_TailLines(t *testing.T) {
	now := time.Unix(1700000100, 0)
	matchLine := aContinuedInLine("original", "background") + "\n"

	t.Run("line cut by the 4 KiB start does not match", func(t *testing.T) {
		dir := t.TempDir()
		prefix := append(bytes.Repeat([]byte("a"), 4000), '\n') // match line starts at byte 4001
		total := 8146                                           // read starts at byte 4050, inside the match line
		tailLen := total - len(prefix) - len(matchLine) - 1
		content := make([]byte, 0, total)
		content = append(content, prefix...)
		content = append(content, matchLine...)
		content = append(content, bytes.Repeat([]byte("b"), tailLen)...)
		content = append(content, '\n')
		if len(content) != total {
			t.Fatalf("constructed transcript length = %d, want %d", len(content), total)
		}
		aWriteTranscript(t, dir, "project", "original.jsonl", content, now.Add(-time.Second))
		if got := continuedFrom(dir, "background", now); got != "" {
			t.Fatalf("continuedFrom = %q, want empty for a match line cut by the 4 KiB start", got)
		}
	})

	t.Run("non-JSON prefix before match landing on the 4 KiB start does not match", func(t *testing.T) {
		dir := t.TempDir()
		// The line begins with z bytes, so as a whole it is not JSON, and the
		// read range starts exactly on the matching JSON's opening brace. The
		// tail therefore looks like a complete match line and must still drop it.
		zPrefix := strings.Repeat("z", 8)
		base := aContinuedInLine("original", "background")
		padding := transcriptTailSize - 1 - len(base) - len(`,"pad":""`)
		padded := base[:len(base)-1] + `,"pad":"` + strings.Repeat("z", padding) + `"}`
		if len(padded)+1 != transcriptTailSize {
			t.Fatalf("padded JSON plus newline length = %d, want %d", len(padded)+1, transcriptTailSize)
		}
		line := zPrefix + padded + "\n"
		offset := len(line) - transcriptTailSize
		if offset != len(zPrefix) || line[offset] != '{' {
			t.Fatalf("tail starts at offset %d with %q, want the JSON opening brace at %d", offset, line[offset], len(zPrefix))
		}
		aWriteTranscript(t, dir, "project", "original.jsonl", []byte(line), now.Add(-time.Second))
		if got := continuedFrom(dir, "background", now); got != "" {
			t.Fatalf("continuedFrom = %q, want empty when the match line has a non-JSON prefix before the tail", got)
		}
	})

	t.Run("line starting at the 4 KiB start does not match", func(t *testing.T) {
		dir := t.TempDir()
		content := append(bytes.Repeat([]byte("a"), transcriptTailSize-1), '\n')
		lineStart := len(content)
		content = append(content, matchLine...)
		remaining := lineStart + transcriptTailSize - len(content)
		if remaining < 2 {
			t.Fatalf("constructed tail leaves %d bytes after the match line, want at least 2", remaining)
		}
		content = append(content, bytes.Repeat([]byte("b"), remaining-1)...)
		content = append(content, '\n')
		if got := len(content) - transcriptTailSize; got != lineStart {
			t.Fatalf("tail starts at offset %d, want the match line at %d", got, lineStart)
		}
		aWriteTranscript(t, dir, "project", "original.jsonl", content, now.Add(-time.Second))
		if got := continuedFrom(dir, "background", now); got != "" {
			t.Fatalf("continuedFrom = %q, want empty for a match line starting at the 4 KiB tail start", got)
		}
	})

	t.Run("last line without newline does not match", func(t *testing.T) {
		dir := t.TempDir()
		content := `{"type":"user"}` + "\n" + aContinuedInLine("original", "background")
		aWriteTranscript(t, dir, "project", "original.jsonl", []byte(content), now.Add(-time.Second))
		if got := continuedFrom(dir, "background", now); got != "" {
			t.Fatalf("continuedFrom = %q, want empty for an unterminated match line", got)
		}
	})

	t.Run("complete line in the tail matches", func(t *testing.T) {
		dir := t.TempDir()
		content := append(bytes.Repeat([]byte("a"), 5000), '\n')
		content = append(content, matchLine...)
		aWriteTranscript(t, dir, "project", "original.jsonl", content, now.Add(-time.Second))
		if got := continuedFrom(dir, "background", now); got != "original" {
			t.Fatalf("continuedFrom = %q, want original from the complete line in the tail", got)
		}
	})

	t.Run("line before the tail does not match", func(t *testing.T) {
		dir := t.TempDir()
		content := append([]byte(matchLine), bytes.Repeat([]byte("b"), 5000)...)
		content = append(content, '\n')
		aWriteTranscript(t, dir, "project", "original.jsonl", content, now.Add(-time.Second))
		if got := continuedFrom(dir, "background", now); got != "" {
			t.Fatalf("continuedFrom = %q, want empty for a match line before the last 4 KiB", got)
		}
	})
}

// TestContinuedFrom_EmptySessionID checks that an empty session id matches no line.
func TestContinuedFrom_EmptySessionID(t *testing.T) {
	now := time.Unix(1700000100, 0)
	cases := []struct {
		name    string
		content string
	}{
		{"empty continued-in id", aContinuedInLine("original", "") + "\n"},
		{"empty sessionId and continued-in id", aContinuedInLine("", "") + "\n"},
		{"non-empty continued-in id", aContinuedInLine("original", "background") + "\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			aWriteTranscript(t, dir, "project", "original.jsonl", []byte(tc.content), now.Add(-time.Second))
			if got := continuedFrom(dir, "", now); got != "" {
				t.Fatalf("continuedFrom with empty session id = %q, want empty", got)
			}
		})
	}
}

// TestContinuedFrom_SkipsNonRegularFiles checks that symbolic links and directories are skipped even when their names end in .jsonl.
func TestContinuedFrom_SkipsNonRegularFiles(t *testing.T) {
	dir := t.TempDir()
	now := time.Unix(1700000100, 0)
	projectDir := filepath.Join(dir, "projects", "project")
	if err := os.MkdirAll(projectDir, 0o700); err != nil {
		t.Fatalf("creating project directory: %v", err)
	}
	target := filepath.Join(dir, "outside.txt")
	line := aContinuedInLine("original", "background") + "\n"
	if err := os.WriteFile(target, []byte(line), 0o600); err != nil {
		t.Fatalf("writing link target: %v", err)
	}
	aSetModTime(t, target, now.Add(-time.Second))
	if err := os.Symlink(target, filepath.Join(projectDir, "link.jsonl")); err != nil {
		t.Fatalf("creating symbolic link: %v", err)
	}
	if err := os.Mkdir(filepath.Join(projectDir, "dir.jsonl"), 0o700); err != nil {
		t.Fatalf("creating directory named .jsonl: %v", err)
	}
	if got := continuedFrom(dir, "background", now); got != "" {
		t.Fatalf("continuedFrom = %q, want empty when only non-regular files match", got)
	}
}

// TestContinuedFrom_NoSingleMatch checks that missing, multiple and self-naming matches give the empty string, and that malformed lines are skipped.
func TestContinuedFrom_NoSingleMatch(t *testing.T) {
	now := time.Unix(1700000100, 0)
	cases := []struct {
		name    string
		content string
		want    string
	}{
		{"no matching line", `{"type":"user"}` + "\n", ""},
		{"two matches in one file", aContinuedInLine("one", "background") + "\n" + aContinuedInLine("two", "background") + "\n", ""},
		{"two matching lines with one session id", aContinuedInLine("one", "background") + "\n" + aContinuedInLine("one", "background") + "\n", ""},
		{"sessionId equals asked id", aContinuedInLine("background", "background") + "\n", ""},
		{"empty sessionId", aContinuedInLine("", "background") + "\n", ""},
		{"non-string sessionId", `{"type":"continued-in","sessionId":42,"continuedInSessionId":"background"}` + "\n", ""},
		{"other type", `{"type":"user","sessionId":"original","continuedInSessionId":"background"}` + "\n", ""},
		{"other continued-in session", aContinuedInLine("original", "other") + "\n", ""},
		{"array line", `["continued-in"]` + "\n", ""},
		{"malformed line before match", "not json\n" + aContinuedInLine("original", "background") + "\n", "original"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			aWriteTranscript(t, dir, "project", "session.jsonl", []byte(tc.content), now.Add(-time.Second))
			if got := continuedFrom(dir, "background", now); got != tc.want {
				t.Fatalf("continuedFrom = %q, want %q", got, tc.want)
			}
		})
	}

	t.Run("two matches in different files", func(t *testing.T) {
		dir := t.TempDir()
		aWriteTranscript(t, dir, "project", "one.jsonl", []byte(aContinuedInLine("one", "background")+"\n"), now.Add(-2*time.Second))
		aWriteTranscript(t, dir, "project", "two.jsonl", []byte(aContinuedInLine("two", "background")+"\n"), now.Add(-time.Second))
		if got := continuedFrom(dir, "background", now); got != "" {
			t.Fatalf("continuedFrom = %q, want empty for two matching transcripts", got)
		}
	})
}
