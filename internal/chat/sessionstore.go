package chat

import (
	"context"
	"sync"

	"github.com/wangzw/peers/pkg/peers"
)

// sessionStore persists one running chat session's topics through the SDK's
// Store. It keeps no message record: the engine writes messages.jsonl itself,
// under its output lock.
type sessionStore struct {
	running *Running
	engine  *Engine

	// mu guards memory, the topic memory as last saved, also after a failed
	// save.
	mu     sync.Mutex
	memory []peers.Topic
}

var _ peers.Store = (*sessionStore)(nil)

func newSessionStore(r *Running, e *Engine) *sessionStore {
	return &sessionStore{
		running: r,
		engine:  e,
		memory:  adapterTopics(r.Session().Topics),
	}
}

// LoadTopics returns the session's topic memory.
func (s *sessionStore) LoadTopics(context.Context) ([]peers.Topic, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return adapterTopics(chatTopics(s.memory)), nil
}

// SaveTopics rewrites the session's topics and warns when the rewrite fails. The
// memory keeps the new list either way. After the run has ended it writes
// nothing.
func (s *sessionStore) SaveTopics(_ context.Context, topics []peers.Topic) error {
	if s.engine.ended() {
		return nil
	}
	s.mu.Lock()
	s.memory = adapterTopics(chatTopics(topics))
	s.mu.Unlock()
	if err := s.running.SaveTopics(chatTopics(topics)); err != nil {
		s.engine.warn(err.Error())
		return err
	}
	return nil
}

// AppendRecord does nothing: the engine writes the message record itself, so
// the order of the file matches the order of the screen.
func (s *sessionStore) AppendRecord(context.Context, peers.Record) error {
	return nil
}
