// Package paniclog bounds diagnostics at existing panic recovery boundaries.
// It does not recover panics itself.
package paniclog

import (
	"sync"
	"time"
)

// SummaryInterval is the minimum interval between panic diagnostics after
// the initial stack. Summaries are emitted only when another panic occurs.
const SummaryInterval = time.Minute

// Entry describes an allowed diagnostic. First requests the sole stack;
// Count requests a summary of additional panics since Since, including the
// current panic. A zero Entry suppresses the diagnostic.
type Entry struct {
	First bool
	Count uint64
	Since time.Time
}

// Limiter belongs to one probe or connector for its owner's lifetime.
// Successful calls and quiet periods do not reset the stack allowance or
// discard pending counts. The zero value is ready for concurrent use;
// a Limiter must not be copied after first use.
type Limiter struct {
	mu    sync.Mutex
	seen  bool
	since time.Time
	count uint64
}

// Record counts a panic on the owner's clock. The first panic establishes
// the interval, even at time.Time{}. A summary starts the next interval;
// there is no timer, catch-up output, or shutdown flush. A backwards clock
// keeps counting but postpones output until the interval has elapsed.
func (l *Limiter) Record(now time.Time) Entry {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.seen {
		l.seen = true
		l.since = now
		return Entry{First: true}
	}
	l.count++
	if now.Sub(l.since) < SummaryInterval {
		return Entry{}
	}
	e := Entry{Count: l.count, Since: l.since}
	l.count = 0
	l.since = now
	return e
}
