package slackconn

import (
	"context"
	"sync"
	"time"
)

// pacer keeps each method at or below its tier floor in any window
// [t, t+RateWindow) and holds a method after a 429 until its
// Retry-After has elapsed. Times are on the client's clock. Safe for
// concurrent use.
type pacer struct {
	clock Clock

	mu sync.Mutex
	// sent holds, per method, the send times of up to Floor most recent
	// requests, oldest first.
	sent map[string][]time.Time
	// holdUntil is, per method, the end of the last Retry-After.
	holdUntil map[string]time.Time
}

func newPacer(clock Clock) *pacer {
	return &pacer{clock: clock, sent: map[string][]time.Time{}, holdUntil: map[string]time.Time{}}
}

// wait blocks until a request to method may be sent, then records it
// as sent at the clock's reading. It returns ctx's error, recording
// nothing, when ctx ends first.
func (p *pacer) wait(ctx context.Context, method string, floor int) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		p.mu.Lock()
		now := p.clock.Now()
		next := now
		if h := p.holdUntil[method]; h.After(next) {
			next = h
		}
		if s := p.sent[method]; len(s) >= floor {
			// The floor-th most recent send must have left the window
			// before another may go.
			if free := s[len(s)-floor].Add(RateWindow); free.After(next) {
				next = free
			}
		}
		if !next.After(now) {
			s := append(p.sent[method], now)
			if len(s) > floor {
				s = s[len(s)-floor:]
			}
			p.sent[method] = s
			p.mu.Unlock()
			return nil
		}
		p.mu.Unlock()
		// Re-check after the sleep: the clock may have moved by more or
		// less than asked, and another call may have sent meanwhile.
		p.clock.Sleep(ctx, next.Sub(now))
	}
}

// hold stops every request to method until d after now.
func (p *pacer) hold(method string, d time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	until := p.clock.Now().Add(d)
	if until.After(p.holdUntil[method]) {
		p.holdUntil[method] = until
	}
}
