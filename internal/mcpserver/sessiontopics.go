package mcpserver

import (
	"context"
	"sync"

	"github.com/wangzw/peers/internal/adapter"
)

type defaultLookup struct {
	topics []string
	// settled is false when the lookup failed for a reason that does not decide
	// the answer, such as a git command that timed out; such a result must not
	// be cached.
	settled bool
}

// sessionTopicList caches a settled result for the process's life; leaving a
// topic does not remove it from the list.
type sessionTopicList struct {
	mu      sync.Mutex
	result  adapter.DefaultTopicsResult
	compute func(context.Context) adapter.DefaultTopicsResult
}

// lookup returns the session's default topics, computing them on the first
// call; a computation whose context ended or did not settle is returned but
// not kept.
func (s *sessionTopicList) lookup(ctx context.Context) adapter.DefaultTopicsResult {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.result.Settled {
		return s.result
	}
	got := s.compute(ctx)
	if ctx.Err() != nil || !got.Settled {
		return got
	}
	s.result = got
	return got
}

func (s *sessionTopicList) get(ctx context.Context) []string {
	return s.lookup(ctx).Topics
}
