package supervise

import (
	"context"
	"time"
)

// RunHeartbeat drives the supervisor heartbeat on clk: it calls beat once
// at start and then at every interval boundary (start + k*interval), and
// never between boundaries, until ctx is done. When the clock jumps past
// several boundaries at once, beat runs once and the next beat is at the
// first boundary after the jump. beat receives the clock's time at the
// beat. A non-positive interval beats once and returns when ctx is done.
//
// The supervisor's beat writes the durable state (WriteState) with the
// new Heartbeat.BeatAt.
func RunHeartbeat(ctx context.Context, clk Clock, interval time.Duration, beat func(now time.Time)) {
	clk = clockOrReal(clk)
	start := clk.Now()
	beat(start)
	if interval <= 0 {
		<-ctx.Done()
		return
	}
	next := start.Add(interval)
	for {
		t := clk.NewTimer(next.Sub(clk.Now()))
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C():
		}
		now := clk.Now()
		if now.Before(next) {
			continue // a real timer may fire marginally early; re-arm for the boundary
		}
		beat(now)
		next = start.Add((now.Sub(start)/interval + 1) * interval)
	}
}
