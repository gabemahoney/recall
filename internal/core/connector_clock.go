package core

import (
	"context"
	"time"
)

// Clock is the connector core's time seam: the observation clock that
// stamps poster names, memberships, snapshots, ingest state and health
// (SR-7.2: observation times are recall's, from an injectable clock),
// and the clock the cycle runner measures its backfill budget, poster
// refresh period and loop interval on. It has the repo's usual seam
// shape (Now plus a cancellable Sleep, as internal/worker.Clock and
// internal/propagate.Clock), so one test clock fits all of them.
//
// Production uses WallClock. Tests inject a clock that can hold one
// second, so several observations share a timestamp and only the
// observation sequence orders them.
type Clock interface {
	// Now returns the current time.
	Now() time.Time
	// Sleep blocks for d or until ctx is done, whichever comes first.
	Sleep(ctx context.Context, d time.Duration)
}

// WallClock is the production Clock: real time, in UTC. The zero value
// is ready to use.
type WallClock struct{}

// Now returns time.Now in UTC.
func (WallClock) Now() time.Time { return time.Now().UTC() }

// Sleep blocks for d or until ctx is done.
func (WallClock) Sleep(ctx context.Context, d time.Duration) {
	if d <= 0 {
		return
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
	}
}
