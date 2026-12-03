package chat

import (
	"fmt"
	"path/filepath"
	"sync"
)

// Running is a session held by this process: its run.lock is taken until Close.
type Running struct {
	dir  string
	lock *fileLock

	sessionMu sync.RWMutex
	session   Session

	saveMu   sync.Mutex
	appendMu sync.Mutex

	closeMu   sync.Mutex
	closed    bool
	closeDone chan struct{}
}

func newRunning(dir string, lock *fileLock, sess Session) *Running {
	return &Running{dir: dir, lock: lock, session: sess}
}

// Session returns a copy of the stored session state, with the topics as last
// saved.
func (r *Running) Session() Session {
	r.sessionMu.RLock()
	defer r.sessionMu.RUnlock()
	return cloneSession(r.session)
}

// SaveTopics stores topics as the session's membership.
func (r *Running) SaveTopics(topics []Topic) error {
	if err := r.checkOpen(); err != nil {
		return err
	}
	r.saveMu.Lock()
	defer r.saveMu.Unlock()
	if err := r.checkOpen(); err != nil {
		return err
	}
	r.sessionMu.RLock()
	sess := cloneSession(r.session)
	r.sessionMu.RUnlock()
	sess.Topics = cloneTopics(topics)
	if sess.Topics == nil {
		sess.Topics = []Topic{}
	}
	path := filepath.Join(r.dir, sessionFileName)
	if err := writeSessionFile(r.dir, sess); err != nil {
		return fmt.Errorf("cannot store the topics of chat session %q in %s: %w", sess.Name, path, err)
	}
	r.sessionMu.Lock()
	r.session = sess
	r.sessionMu.Unlock()
	return nil
}

// Append appends one event to the session's message record.
func (r *Running) Append(rec Record) error {
	if err := r.checkOpen(); err != nil {
		return err
	}
	r.appendMu.Lock()
	defer r.appendMu.Unlock()
	if err := r.checkOpen(); err != nil {
		return err
	}
	if err := appendRecord(r.dir, rec); err != nil {
		return fmt.Errorf("cannot append to the message record of chat session %q: %w", r.name(), err)
	}
	return nil
}

// Records returns the session's message record in file order, and whether a
// torn line was skipped.
func (r *Running) Records() ([]Record, bool, error) {
	if err := r.checkOpen(); err != nil {
		return nil, false, err
	}
	records, skipped, err := readRecords(r.dir)
	if err != nil {
		return nil, false, fmt.Errorf("cannot read the message record of chat session %q: %w", r.name(), err)
	}
	return records, skipped, nil
}

// Close waits for in-progress writes, then releases the session's run.lock. A
// second Close waits for the first to finish and returns nil.
func (r *Running) Close() error {
	r.closeMu.Lock()
	if r.closed {
		done := r.closeDone
		r.closeMu.Unlock()
		<-done
		return nil
	}
	r.closed = true
	r.closeDone = make(chan struct{})
	done := r.closeDone
	r.closeMu.Unlock()

	r.saveMu.Lock()
	r.appendMu.Lock()
	err := r.lock.release()
	r.appendMu.Unlock()
	r.saveMu.Unlock()
	close(done)
	return err
}

func (r *Running) checkOpen() error {
	r.closeMu.Lock()
	defer r.closeMu.Unlock()
	if r.closed {
		return fmt.Errorf("chat session %q is closed", r.name())
	}
	return nil
}

func (r *Running) name() string {
	r.sessionMu.RLock()
	defer r.sessionMu.RUnlock()
	return r.session.Name
}

func cloneSession(sess Session) Session {
	out := sess
	out.DefaultTopics = cloneStrings(sess.DefaultTopics)
	out.Topics = cloneTopics(sess.Topics)
	return out
}

func cloneStrings(values []string) []string {
	if values == nil {
		return nil
	}
	out := make([]string, len(values))
	copy(out, values)
	return out
}

func cloneTopics(topics []Topic) []Topic {
	if topics == nil {
		return nil
	}
	out := make([]Topic, len(topics))
	copy(out, topics)
	return out
}
