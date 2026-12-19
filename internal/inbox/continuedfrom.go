package inbox

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"
)

const (
	// transcriptWindow is how long before the call a transcript may have been
	// modified to be considered.
	transcriptWindow = 60 * time.Second
	// transcriptCandidateLimit is how many of the most recently modified
	// transcripts have their tails read.
	transcriptCandidateLimit = 32
	// transcriptTailSize is how many bytes from the end of a transcript are read.
	transcriptTailSize = 4 << 10
)

// ContinuedFrom returns the id of the session that sessionID continues after a
// move to a background session, from the continued-in line of a transcript under
// configDir; an empty configDir means this account's default. It returns "" when
// no line or more than one names sessionID.
func ContinuedFrom(configDir, sessionID string) string {
	return continuedFrom(configDir, sessionID, time.Now())
}

type transcriptFile struct {
	path string
	mod  time.Time
}

// continuedFrom finds the continued-in line naming sessionID among the most
// recently modified transcripts under configDir, judging modification times
// against now.
func continuedFrom(configDir, sessionID string, now time.Time) string {
	if sessionID == "" {
		return ""
	}
	dir, err := resolveConfigDir(configDir)
	if err != nil {
		return ""
	}
	projects := filepath.Join(dir, "projects")
	projectEntries, err := os.ReadDir(projects)
	if err != nil {
		return ""
	}
	var candidates []transcriptFile
	for _, project := range projectEntries {
		if !project.IsDir() {
			continue
		}
		projectDir := filepath.Join(projects, project.Name())
		entries, err := os.ReadDir(projectDir)
		if err != nil {
			continue
		}
		for _, entry := range entries {
			if !strings.HasSuffix(entry.Name(), ".jsonl") {
				continue
			}
			path := filepath.Join(projectDir, entry.Name())
			info, err := os.Lstat(path)
			if err != nil || !info.Mode().IsRegular() {
				continue
			}
			if now.Sub(info.ModTime()) > transcriptWindow {
				continue
			}
			candidates = append(candidates, transcriptFile{path: path, mod: info.ModTime()})
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		if !candidates[i].mod.Equal(candidates[j].mod) {
			return candidates[i].mod.After(candidates[j].mod)
		}
		return candidates[i].path < candidates[j].path
	})
	if len(candidates) > transcriptCandidateLimit {
		candidates = candidates[:transcriptCandidateLimit]
	}

	match := ""
	matches := 0
	for _, candidate := range candidates {
		for _, id := range continuedInMatches(candidate.path, sessionID) {
			matches++
			if matches == 1 {
				match = id
			}
		}
	}
	if matches != 1 {
		return ""
	}
	return match
}

// continuedInMatches reads the last transcriptTailSize bytes of the transcript
// at path and returns the sessionId of each complete continued-in line in it
// that names sessionID. When the read starts inside the file, its first line
// is dropped, also when that line starts exactly at the read's start.
func continuedInMatches(path, sessionID string) []string {
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil
	}
	defer func() { _ = file.Close() }()
	info, err := file.Stat()
	if err != nil {
		recordOpen(path, 0, 0)
		return nil
	}
	if !info.Mode().IsRegular() {
		recordOpen(path, 0, 0)
		return nil
	}
	size := info.Size()
	offset := int64(0)
	if size > transcriptTailSize {
		offset = size - transcriptTailSize
	}
	buf := make([]byte, int(size-offset))
	n, err := file.ReadAt(buf, offset)
	recordOpen(path, offset, int64(n))
	if err != nil && !errors.Is(err, io.EOF) {
		return nil
	}
	buf = buf[:n]

	var ids []string
	skipFirst := offset > 0
	for len(buf) > 0 {
		i := bytes.IndexByte(buf, '\n')
		if i < 0 {
			break
		}
		line := buf[:i]
		buf = buf[i+1:]
		if skipFirst {
			skipFirst = false
			continue
		}
		skipFirst = false
		if id, ok := continuedInLine(line, sessionID); ok {
			ids = append(ids, id)
		}
	}
	return ids
}

func continuedInLine(line []byte, sessionID string) (string, bool) {
	var fields map[string]any
	if err := json.Unmarshal(line, &fields); err != nil {
		return "", false
	}
	if typ, _ := fields["type"].(string); typ != "continued-in" {
		return "", false
	}
	if continued, _ := fields["continuedInSessionId"].(string); continued != sessionID {
		return "", false
	}
	id, ok := fields["sessionId"].(string)
	if !ok || id == "" || id == sessionID {
		return "", false
	}
	return id, true
}
