package chat

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"time"
)

// DirIn and DirOut are the values of Record.Dir for a received message and for
// a send.
const (
	DirIn  = "in"
	DirOut = "out"
)

// ResultSent, ResultNotSent and ResultUnknown are the values of Record.Result
// for a send that succeeded, one that failed, and one whose outcome is unknown.
const (
	ResultSent    = "sent"
	ResultNotSent = "not_sent"
	ResultUnknown = "unknown"
)

const recordTimeLayout = "2006-01-02T15:04:05.000Z"

// Record is one event in a chat session's message record: a received message or
// a send.
type Record struct {
	// At is the event time. A record read from disk holds it in UTC truncated
	// to the millisecond.
	At time.Time

	// Dir is DirIn for a received message and DirOut for a send.
	Dir string

	// Peer is the sender's agent address for a received message and the target
	// address as the person gave it for a send.
	Peer string

	// Text is the message body.
	Text string

	// Result is the result of a send: ResultSent, ResultNotSent or
	// ResultUnknown. It is empty for a received message.
	Result string

	// Error is the error text shown for a send whose Result is not ResultSent.
	Error string
}

type recordWire struct {
	At     string `json:"at"`
	Dir    string `json:"dir"`
	Peer   string `json:"peer"`
	Text   string `json:"text"`
	Result string `json:"result,omitempty"`
	Error  string `json:"error,omitempty"`
}

// MarshalJSON returns the record as one message record line without the
// newline, with the keys at, dir, peer and text, then result and error when
// they are not empty. At is written in UTC with exactly three fractional
// digits, truncated to the millisecond.
func (r Record) MarshalJSON() ([]byte, error) {
	return json.Marshal(recordWire{
		At:     r.At.UTC().Truncate(time.Millisecond).Format(recordTimeLayout),
		Dir:    r.Dir,
		Peer:   r.Peer,
		Text:   r.Text,
		Result: r.Result,
		Error:  r.Error,
	})
}

// UnmarshalJSON reads one message record line. It returns an error when b is
// not a JSON object, when at is not an RFC 3339 time, or when dir is neither
// DirIn nor DirOut; At is read back in UTC truncated to the millisecond.
func (r *Record) UnmarshalJSON(b []byte) error {
	var w recordWire
	if err := json.Unmarshal(b, &w); err != nil {
		return err
	}
	at, err := time.Parse(time.RFC3339, w.At)
	if err != nil {
		return err
	}
	if w.Dir != DirIn && w.Dir != DirOut {
		return fmt.Errorf("unknown message direction %q", w.Dir)
	}
	*r = Record{
		At:     at.UTC().Truncate(time.Millisecond),
		Dir:    w.Dir,
		Peer:   w.Peer,
		Text:   w.Text,
		Result: w.Result,
		Error:  w.Error,
	}
	return nil
}

// appendRecord appends rec as one line to the session's messages.jsonl,
// creating the file with mode 0600 when it does not exist. When the file does
// not end in a newline, it ends that line first. The record line and its
// newline are written in one write, and the file is fsynced before it is
// closed.
func appendRecord(sessionDir string, rec Record) error {
	f, err := openMessageRecord(filepath.Join(sessionDir, "messages.jsonl"))
	if err != nil {
		return err
	}
	line, err := rec.MarshalJSON()
	if err != nil {
		_ = f.Close()
		return err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return err
	}
	var buf []byte
	if info.Size() > 0 {
		last := make([]byte, 1)
		if _, err := f.ReadAt(last, info.Size()-1); err != nil {
			_ = f.Close()
			return err
		}
		if last[0] != '\n' {
			buf = append(buf, '\n')
		}
	}
	buf = append(buf, line...)
	buf = append(buf, '\n')
	if _, err := f.Write(buf); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

// openMessageRecord opens path for appending, creating it with mode 0600 when
// it does not exist. The explicit chmod overrides a permissive umask; an
// existing file keeps its own mode.
func openMessageRecord(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL|os.O_APPEND, 0o600)
	if err == nil {
		if chmodErr := f.Chmod(0o600); chmodErr != nil {
			_ = f.Close()
			return nil, chmodErr
		}
		return f, nil
	}
	if !errors.Is(err, fs.ErrExist) {
		return nil, err
	}
	return os.OpenFile(path, os.O_RDWR|os.O_APPEND, 0)
}

// readRecords returns the records of the session's messages.jsonl in file
// order. An absent file gives no records and no error. A line that does not
// parse as a record is skipped, and the bool reports that at least one was
// skipped. Lines of any length are read.
func readRecords(sessionDir string) ([]Record, bool, error) {
	f, err := os.Open(filepath.Join(sessionDir, "messages.jsonl"))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	defer func() { _ = f.Close() }()

	var records []Record
	skipped := false
	reader := bufio.NewReader(f)
	for {
		line, readErr := reader.ReadBytes('\n')
		if len(line) > 0 {
			line = bytes.TrimSuffix(line, []byte{'\n'})
			var rec Record
			if err := rec.UnmarshalJSON(line); err != nil {
				skipped = true
			} else {
				records = append(records, rec)
			}
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return nil, false, readErr
		}
	}
	return records, skipped, nil
}
