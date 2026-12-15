package testkit

// TestClock is the hermetic clock for connector tests: it satisfies
// core.Clock (Now plus a cancellable Sleep), the seam the connector
// core stamps observations with and the cycle runner measures its
// backfill budget, poster refresh period and loop interval on.
//
// Time moves only when a test (or a fake acting for the source) moves
// it: Now holds still across any number of observations, so several
// observations can share one second and only the observation sequence
// orders them. Sleep never blocks on real time: it advances
// the clock by the requested duration and returns, so a loop driven by
// it runs its cycles back to back on the test clock.

import (
	"context"
	"sync"
	"time"

	"github.com/gabemahoney/recall/internal/core"
)

// TestClock is a manually driven clock. Safe for concurrent use.
// Construct with NewTestClock.
type TestClock struct {
	mu           sync.Mutex
	now          time.Time
	sleeps       []time.Duration
	afterAdvance func(time.Time)
}

var _ core.Clock = (*TestClock)(nil)

// NewTestClock returns a clock reading start. A zero start reads
// ContractEpoch.
func NewTestClock(start time.Time) *TestClock {
	if start.IsZero() {
		start = ContractEpoch
	}
	return &TestClock{now: start.UTC()}
}

// Now returns the clock's current time.
func (c *TestClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Advance steps the clock forward by d (a negative d steps it back).
func (c *TestClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	now, observe := c.now, c.afterAdvance
	c.mu.Unlock()
	if observe != nil {
		observe(now)
	}
}

// ObserveAdvances installs a read-only observer called synchronously after
// Advance and Sleep move time, outside the clock lock. Nil removes it.
// The observer must not advance the clock or mutate the system under test.
// Concurrent advances may invoke it concurrently.
func (c *TestClock) ObserveAdvances(observe func(time.Time)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.afterAdvance = observe
}

// Sleep records d and advances the clock by it, without blocking. When
// ctx is already done it returns at once and the clock does not move,
// as a real sleep cut short would.
func (c *TestClock) Sleep(ctx context.Context, d time.Duration) {
	if ctx.Err() != nil {
		return
	}
	c.mu.Lock()
	c.sleeps = append(c.sleeps, d)
	if d > 0 {
		c.now = c.now.Add(d)
	}
	now, observe := c.now, c.afterAdvance
	c.mu.Unlock()
	if observe != nil && d > 0 {
		observe(now)
	}
}

// Sleeps returns every duration Sleep was called with, in order.
func (c *TestClock) Sleeps() []time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]time.Duration(nil), c.sleeps...)
}
