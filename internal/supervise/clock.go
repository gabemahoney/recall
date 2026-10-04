package supervise

import (
	"context"
	"time"
)

// Clock is the supervisor's time seam (SR-18.4). Every heartbeat, backoff
// wait and timestamp the supervisor records goes through it. RealClock is
// the production clock; FakeClock is the controllable clock unit tests
// inject. It follows the repo's existing seam shape (Now plus a
// cancellable Sleep, as internal/worker.Clock) and adds NewTimer, which
// the heartbeat and backoff waits need.
type Clock interface {
	// Now returns the current time.
	Now() time.Time

	// NewTimer returns a timer that fires once, d after now, on this
	// clock. A non-positive d fires at once.
	NewTimer(d time.Duration) Timer

	// Sleep blocks for d or until ctx is done, whichever comes first.
	Sleep(ctx context.Context, d time.Duration)
}

// Timer is a one-shot timer from a Clock.
type Timer interface {
	// C delivers the clock's time once the timer fires.
	C() <-chan time.Time

	// Stop prevents the timer from firing. It reports whether the call
	// stopped the timer (false when it had already fired or stopped).
	Stop() bool
}

// RealClock is the wall clock. The zero value is ready to use.
type RealClock struct{}

// Now returns time.Now().
func (RealClock) Now() time.Time { return time.Now() }

// NewTimer wraps time.NewTimer.
func (RealClock) NewTimer(d time.Duration) Timer { return realTimer{t: time.NewTimer(d)} }

// Sleep blocks for d, cancellable via ctx.
func (c RealClock) Sleep(ctx context.Context, d time.Duration) { sleepOn(ctx, c, d) }

type realTimer struct{ t *time.Timer }

func (r realTimer) C() <-chan time.Time { return r.t.C }
func (r realTimer) Stop() bool          { return r.t.Stop() }

// sleepOn blocks for d on clk, or until ctx is done.
func sleepOn(ctx context.Context, clk Clock, d time.Duration) {
	if d <= 0 {
		return
	}
	t := clk.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C():
	case <-ctx.Done():
	}
}

// clockOrReal returns clk, or RealClock when clk is nil.
func clockOrReal(clk Clock) Clock {
	if clk == nil {
		return RealClock{}
	}
	return clk
}
