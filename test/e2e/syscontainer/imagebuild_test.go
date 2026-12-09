package syscontainer

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
)

// TestImageBuildGuardRetriesAfterFailure checks that a failed build is retried
// by the next caller instead of being kept for the process.
func TestImageBuildGuardRetriesAfterFailure(t *testing.T) {
	fail := errors.New("docker build failed")
	builds := 0
	build := func() error {
		builds++
		if builds == 1 {
			return fail
		}
		return nil
	}
	var g imageBuildGuard

	if err := g.Do(build); !errors.Is(err, fail) {
		t.Fatalf("the first call returned %v, want %v", err, fail)
	}
	if err := g.Do(build); err != nil {
		t.Fatalf("the second call returned %v, want nil after the first build failed", err)
	}
	if builds != 2 {
		t.Fatalf("the build ran %d times, want 2", builds)
	}
}

// TestImageBuildGuardRunsOneBuildForConcurrentCallers checks that callers that
// arrive while a build runs wait for it instead of starting another.
func TestImageBuildGuardRunsOneBuildForConcurrentCallers(t *testing.T) {
	const callers = 8

	var (
		g      imageBuildGuard
		builds atomic.Int32
		ready  sync.WaitGroup
		all    sync.WaitGroup
	)
	ready.Add(callers)
	all.Add(callers)
	release := make(chan struct{})
	errs := make(chan error, callers)

	build := func() error {
		builds.Add(1)
		ready.Wait()
		<-release
		return nil
	}
	for i := 0; i < callers; i++ {
		go func() {
			defer all.Done()
			ready.Done()
			errs <- g.Do(build)
		}()
	}
	ready.Wait()
	close(release)
	all.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Fatalf("a concurrent caller returned %v, want nil", err)
		}
	}
	if got := builds.Load(); got != 1 {
		t.Fatalf("the build ran %d times for %d concurrent callers, want 1", got, callers)
	}
}

// TestImageBuildGuardKeepsSuccess checks that a successful build is not
// repeated.
func TestImageBuildGuardKeepsSuccess(t *testing.T) {
	builds := 0
	build := func() error {
		builds++
		return nil
	}
	var g imageBuildGuard

	for i := 0; i < 3; i++ {
		if err := g.Do(build); err != nil {
			t.Fatalf("call %d returned %v, want nil", i+1, err)
		}
	}
	if builds != 1 {
		t.Fatalf("the build ran %d times, want 1", builds)
	}
}
