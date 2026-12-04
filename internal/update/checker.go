package update

import (
	"context"
	"sync"
	"time"
)

const (
	checkDefaultInterval = 24 * time.Hour
	checkMinInterval     = time.Hour
)

// Timer is a scheduled callback returned by CheckerOptions.AfterFunc. It has
// the shape of time.AfterFunc's result.
type Timer interface {
	// Stop reports whether it prevented the callback from running.
	Stop() bool
}

// CheckerOptions configures a Checker.
type CheckerOptions struct {
	// Version is the version this process runs. Start checks only a formal
	// release.
	Version string
	// Enabled reports whether the check is on; nil means on.
	Enabled func() bool
	// Interval returns the period between checks; nil, zero or any value
	// below one hour means the default 24 hours.
	Interval func() time.Duration
	// Lookup fetches the latest release.
	Lookup func(ctx context.Context) (Release, error)
	// AfterFunc schedules f after d; nil means time.AfterFunc.
	AfterFunc func(d time.Duration, f func()) Timer
	// LookupFailed is called once for each failed Lookup; nil ignores it.
	LookupFailed func(err error)
}

// Checker runs the periodic version check a Broker or a relay shows as the
// update hint. It keeps the newest release found in memory, guarded by a
// mutex.
type Checker struct {
	opts CheckerOptions

	mu      sync.Mutex
	version string
	url     string
	timer   Timer
	// gen is the sequence number of the last schedule call to take the lock.
	// Only the call that holds the highest number may record c.timer, so an
	// earlier call cannot overwrite a timer scheduled after it.
	gen uint64
}

// NewChecker returns a checker that schedules nothing until Start.
func NewChecker(opts CheckerOptions) *Checker {
	if opts.AfterFunc == nil {
		opts.AfterFunc = func(d time.Duration, f func()) Timer { return time.AfterFunc(d, f) }
	}
	return &Checker{opts: opts}
}

// Start schedules the first check after the initial delay. It schedules
// nothing when the version is not a formal release. When ctx is done, the
// pending timer is stopped.
func (c *Checker) Start(ctx context.Context) {
	if !IsReleaseVersion(c.opts.Version) {
		return
	}
	c.schedule(ctx, checkInitialDelay())
	go func() {
		<-ctx.Done()
		c.mu.Lock()
		if c.timer != nil {
			c.timer.Stop()
			c.timer = nil
		}
		c.mu.Unlock()
	}()
}

func (c *Checker) schedule(ctx context.Context, d time.Duration) {
	if ctx.Err() != nil {
		return
	}
	c.mu.Lock()
	c.gen++
	gen := c.gen
	c.mu.Unlock()

	timer := c.opts.AfterFunc(d, func() { c.tick(ctx) })

	c.mu.Lock()
	if gen == c.gen {
		c.timer = timer
	}
	done := ctx.Err() != nil
	c.mu.Unlock()
	if done {
		timer.Stop()
	}
}

// tick runs one check and schedules the next period even when the check is
// disabled.
func (c *Checker) tick(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	c.check(ctx)
	c.schedule(ctx, c.interval())
}

func (c *Checker) check(ctx context.Context) {
	if c.opts.Enabled != nil && !c.opts.Enabled() {
		return
	}
	release, err := c.opts.Lookup(ctx)
	if err != nil {
		if c.opts.LookupFailed != nil {
			c.opts.LookupFailed(err)
		}
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if Newer(c.opts.Version, release.Version) {
		c.version, c.url = release.Version, release.URL
	} else {
		c.version, c.url = "", ""
	}
}

func (c *Checker) interval() time.Duration {
	if c.opts.Interval == nil {
		return checkDefaultInterval
	}
	d := c.opts.Interval()
	if d < checkMinInterval {
		return checkDefaultInterval
	}
	return d
}

// Available returns the newer release the last check found. It is empty while
// the check is disabled.
func (c *Checker) Available() (version, url string) {
	if c.opts.Enabled != nil && !c.opts.Enabled() {
		return "", ""
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.version, c.url
}

// Clear empties the stored result.
func (c *Checker) Clear() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.version, c.url = "", ""
}
