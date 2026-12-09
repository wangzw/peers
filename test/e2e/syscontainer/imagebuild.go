// This file carries no e2e build tag so that the image build guard and its
// host-side test compile and run without one.

package syscontainer

import "sync"

// imageBuildGuard runs an image build at most once per successful attempt:
// concurrent callers share the build in progress, a failure is returned to
// every caller that waited for it, and the next caller after a failure builds
// again. Safe for concurrent use.
type imageBuildGuard struct {
	mu       sync.Mutex
	done     bool
	inflight *imageBuildCall
}

// imageBuildCall is one build in progress. The builder writes err before
// closing done, so a waiter that received from done reads err safely.
type imageBuildCall struct {
	done chan struct{}
	err  error
}

// Do returns nil when a build has already succeeded. Otherwise it calls build,
// sharing the call with every concurrent caller, and returns its error; a
// failed build is not kept, so the next caller after it calls build again.
func (g *imageBuildGuard) Do(build func() error) error {
	g.mu.Lock()
	if g.done {
		g.mu.Unlock()
		return nil
	}
	if call := g.inflight; call != nil {
		g.mu.Unlock()
		<-call.done
		return call.err
	}
	call := &imageBuildCall{done: make(chan struct{})}
	g.inflight = call
	g.mu.Unlock()

	err := build()

	g.mu.Lock()
	call.err = err
	g.inflight = nil
	g.done = err == nil
	g.mu.Unlock()
	close(call.done)
	return err
}
