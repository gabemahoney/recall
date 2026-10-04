package supervise

import (
	"context"
	"sort"
	"sync"
	"time"
)

// FakeClock is a Clock that moves only when a test tells it to (SR-18.4).
// It is the one controllable clock for supervisor timing tests: heartbeat
// cadence, backoff delays and the restarts-in-the-last-hour window are
// asserted by advancing it, never by real waits. It lives in the package
// (not a _test.go file) so other packages' tests, such as status readers,
// can drive the same clock.
//
// Timers fire synchronously inside Advance and Set, in deadline order: a
// timer whose deadline is at or before the new time delivers that
// deadline on its channel (buffered, so delivery never blocks). Waiters
// and BlockUntilWaiters let a test wait until the code under test has
// armed its next timer before advancing, so no step depends on goroutine
// scheduling.
//
// Safe for concurrent use. The zero value is not usable; use NewFakeClock.
type FakeClock struct {
	mu      sync.Mutex
	now     time.Time
	timers  []*fakeTimer
	changed chan struct{} // closed and replaced whenever timers change
}

// NewFakeClock returns a fake clock reading start.
func NewFakeClock(start time.Time) *FakeClock {
	return &FakeClock{now: start, changed: make(chan struct{})}
}

// Now returns the fake time.
func (c *FakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// NewTimer arms a timer that fires when the fake time reaches now+d. A
// non-positive d fires at once.
func (c *FakeClock) NewTimer(d time.Duration) Timer {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &fakeTimer{clock: c, deadline: c.now.Add(d), ch: make(chan time.Time, 1)}
	if d <= 0 {
		t.ch <- c.now
		t.done = true
		return t
	}
	c.timers = append(c.timers, t)
	c.notifyLocked()
	return t
}

// Sleep blocks until the fake time has advanced by d or ctx is done.
func (c *FakeClock) Sleep(ctx context.Context, d time.Duration) { sleepOn(ctx, c, d) }

// Advance moves the fake time forward by d (a negative d is treated as
// zero) and fires every timer whose deadline is reached. It returns how
// many timers fired.
func (c *FakeClock) Advance(d time.Duration) int {
	if d < 0 {
		d = 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.setLocked(c.now.Add(d))
}

// Set moves the fake time to t, firing every timer whose deadline is at
// or before t. Moving backwards fires nothing. It returns how many
// timers fired.
func (c *FakeClock) Set(t time.Time) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.setLocked(t)
}

// Waiters returns how many armed timers have not yet fired or been
// stopped.
func (c *FakeClock) Waiters() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.timers)
}

// NextDeadline returns the earliest armed timer's deadline, and false
// when no timer is armed.
func (c *FakeClock) NextDeadline() (time.Time, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.timers) == 0 {
		return time.Time{}, false
	}
	next := c.timers[0].deadline
	for _, t := range c.timers[1:] {
		if t.deadline.Before(next) {
			next = t.deadline
		}
	}
	return next, true
}

// BlockUntilWaiters blocks until at least n timers are armed, or ctx is
// done (returning ctx's error).
func (c *FakeClock) BlockUntilWaiters(ctx context.Context, n int) error {
	for {
		c.mu.Lock()
		if len(c.timers) >= n {
			c.mu.Unlock()
			return nil
		}
		changed := c.changed
		c.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// setLocked moves the time to t (never backwards) and fires due timers
// in deadline order.
func (c *FakeClock) setLocked(t time.Time) int {
	if t.After(c.now) {
		c.now = t
	}
	var due, keep []*fakeTimer
	for _, ft := range c.timers {
		if !ft.deadline.After(c.now) {
			due = append(due, ft)
		} else {
			keep = append(keep, ft)
		}
	}
	if len(due) == 0 {
		return 0
	}
	sort.SliceStable(due, func(i, j int) bool { return due[i].deadline.Before(due[j].deadline) })
	for _, ft := range due {
		ft.done = true
		ft.ch <- ft.deadline
	}
	c.timers = keep
	c.notifyLocked()
	return len(due)
}

// notifyLocked wakes BlockUntilWaiters callers.
func (c *FakeClock) notifyLocked() {
	close(c.changed)
	c.changed = make(chan struct{})
}

// stopLocked removes t from the armed set.
func (c *FakeClock) stopLocked(t *fakeTimer) bool {
	if t.done {
		return false
	}
	t.done = true
	for i, ft := range c.timers {
		if ft == t {
			c.timers = append(c.timers[:i], c.timers[i+1:]...)
			break
		}
	}
	c.notifyLocked()
	return true
}

type fakeTimer struct {
	clock    *FakeClock
	deadline time.Time
	ch       chan time.Time
	done     bool // fired or stopped; guarded by clock.mu
}

func (t *fakeTimer) C() <-chan time.Time { return t.ch }

func (t *fakeTimer) Stop() bool {
	t.clock.mu.Lock()
	defer t.clock.mu.Unlock()
	return t.clock.stopLocked(t)
}
