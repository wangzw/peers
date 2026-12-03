package chat

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// sessionFormat is the session file format this version reads and writes.
const sessionFormat = 1

const sessionFileName = "session.json"

// Topic is one entry of a session's stored topic memory.
type Topic struct {
	Name        string `json:"name"`
	Public      bool   `json:"public"`
	Description string `json:"description"`
}

// Session is the state of a chat session stored in its session file.
type Session struct {
	ID            string
	Name          string
	CreatedAt     time.Time
	DefaultTopics []string
	Topics        []Topic
}

type sessionFile struct {
	Format        int      `json:"format"`
	ID            string   `json:"id"`
	Name          string   `json:"name"`
	CreatedAt     string   `json:"created_at"`
	DefaultTopics []string `json:"default_topics"`
	Topics        []Topic  `json:"topics"`
}

// newerFormatError reports a session file written by a newer version of peers.
type newerFormatError struct {
	name   string
	id     string
	format int
	named  bool
}

func (e *newerFormatError) Error() string {
	if e.named {
		return fmt.Sprintf(`chat session %q (%s) was written by a newer version of peers (format %d)`, e.name, e.id, e.format)
	}
	return fmt.Sprintf(`chat session (%s) was written by a newer version of peers (format %d)`, e.id, e.format)
}

// writeSessionFile rewrites the session file of sessionDir with s. It writes a
// temporary file in the same directory, syncs it and renames it over the old
// file, so a reader sees either the old session or the new one.
func writeSessionFile(sessionDir string, s Session) error {
	defaultTopics := s.DefaultTopics
	if defaultTopics == nil {
		defaultTopics = []string{}
	}
	topics := s.Topics
	if topics == nil {
		topics = []Topic{}
	}
	data, err := json.Marshal(sessionFile{
		Format:        sessionFormat,
		ID:            s.ID,
		Name:          s.Name,
		CreatedAt:     s.CreatedAt.UTC().Format(time.RFC3339),
		DefaultTopics: defaultTopics,
		Topics:        topics,
	})
	if err != nil {
		return fmt.Errorf("cannot encode the session file of %s: %w", sessionDir, err)
	}
	path := filepath.Join(sessionDir, sessionFileName)
	f, err := os.CreateTemp(sessionDir, ".session-*.json")
	if err != nil {
		return fmt.Errorf("cannot create a temporary file in %s: %w", sessionDir, err)
	}
	tmp := f.Name()
	renamed := false
	defer func() {
		if !renamed {
			_ = os.Remove(tmp)
		}
	}()
	if err := f.Chmod(0o600); err != nil {
		_ = f.Close()
		return fmt.Errorf("cannot set the mode of %s: %w", tmp, err)
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return fmt.Errorf("cannot write %s: %w", tmp, err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return fmt.Errorf("cannot sync %s: %w", tmp, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("cannot close %s: %w", tmp, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("cannot rename %s to %s: %w", tmp, path, err)
	}
	renamed = true
	return nil
}

// readSessionFile reads the session file of sessionDir. It returns a
// *newerFormatError for a file written by a newer version and an error naming
// the reason for a file that does not parse or whose identifier is not the
// base name of sessionDir. Unknown fields are ignored.
func readSessionFile(sessionDir string) (Session, error) {
	path := filepath.Join(sessionDir, sessionFileName)
	data, err := os.ReadFile(path)
	if err != nil {
		return Session{}, err
	}
	var raw struct {
		Format        *int            `json:"format"`
		ID            string          `json:"id"`
		Name          json.RawMessage `json:"name"`
		CreatedAt     string          `json:"created_at"`
		DefaultTopics []string        `json:"default_topics"`
		Topics        []Topic         `json:"topics"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return Session{}, fmt.Errorf("cannot parse %s: %w", path, err)
	}
	if raw.Format == nil {
		return Session{}, fmt.Errorf("%s has no format", path)
	}
	var name string
	nameErr := json.Unmarshal(raw.Name, &name)
	if *raw.Format > sessionFormat {
		return Session{}, &newerFormatError{
			name:   name,
			id:     raw.ID,
			format: *raw.Format,
			named:  nameErr == nil,
		}
	}
	if *raw.Format < 1 {
		return Session{}, fmt.Errorf("%s has format %d", path, *raw.Format)
	}
	if nameErr != nil {
		return Session{}, fmt.Errorf("%s has no string name", path)
	}
	if want := filepath.Base(sessionDir); raw.ID != want {
		return Session{}, fmt.Errorf("%s has identifier %q, want %q", path, raw.ID, want)
	}
	createdAt, err := time.Parse(time.RFC3339, raw.CreatedAt)
	if err != nil {
		return Session{}, fmt.Errorf("cannot parse created_at in %s: %w", path, err)
	}
	return Session{
		ID:            raw.ID,
		Name:          name,
		CreatedAt:     createdAt.UTC(),
		DefaultTopics: raw.DefaultTopics,
		Topics:        raw.Topics,
	}, nil
}
