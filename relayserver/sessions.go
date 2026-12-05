package relayserver

import (
	"context"
	"sync"
	"time"
)

// forceCloseWait bounds how long Shutdown waits for the connections it force
// closes to finish after its context ended.
const forceCloseWait = 5 * time.Second

// sessions tracks the engine's long-lived connections so that Shutdown can wait
// for them and close the rest when its context ends. A long-lived connection is
// a registration stream, a waiting dialer or a data connection.
type sessions struct {
	mu      sync.Mutex
	active  int
	idle    chan struct{}
	closed  bool
	next    uint64
	closeFn map[uint64]func()
}

// newSessions returns an empty tracker.
func newSessions() *sessions {
	return &sessions{closeFn: make(map[uint64]func())}
}

// enter registers a long-lived connection with the function that closes it. It
// reports false when the engine is stopping, so the caller answers
// relay_stopping instead of running.
func (s *sessions) enter(closeFn func()) (uint64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, false
	}
	s.next++
	id := s.next
	s.closeFn[id] = closeFn
	s.active++
	if s.idle == nil {
		s.idle = make(chan struct{})
	}
	return id, true
}

// leave removes one long-lived connection.
func (s *sessions) leave(id uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.closeFn[id]; !ok {
		return
	}
	delete(s.closeFn, id)
	s.active--
	if s.active == 0 && s.idle != nil {
		close(s.idle)
		s.idle = nil
	}
}

// stop refuses new long-lived connections.
func (s *sessions) stop() {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
}

// closeAll runs every registered close function.
func (s *sessions) closeAll() {
	s.mu.Lock()
	fns := make([]func(), 0, len(s.closeFn))
	for _, fn := range s.closeFn {
		fns = append(fns, fn)
	}
	s.mu.Unlock()
	for _, fn := range fns {
		fn()
	}
}

// wait blocks until every long-lived connection has left. When ctx ends first,
// it closes the rest and returns ctx's error once they have left or the force
// close grace has passed.
func (s *sessions) wait(ctx context.Context) error {
	s.mu.Lock()
	idle := s.idle
	s.mu.Unlock()
	if idle == nil {
		return nil
	}
	select {
	case <-idle:
		return nil
	case <-ctx.Done():
	}
	s.closeAll()
	s.mu.Lock()
	idle = s.idle
	s.mu.Unlock()
	if idle == nil {
		return ctx.Err()
	}
	timer := time.NewTimer(forceCloseWait)
	defer timer.Stop()
	select {
	case <-idle:
	case <-timer.C:
	}
	return ctx.Err()
}
