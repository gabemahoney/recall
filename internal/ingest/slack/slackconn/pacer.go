package slackconn

import (
	"context"
	"sync"
	"time"
)

// pacer enforces each method's half-floor cap in every window
// [t, t+RateWindow), the client-creation wait and method-specific
// Retry-After holds. Times are on the client's clock. Safe for concurrent use.
type pacer struct {
	clock      Clock
	startAfter time.Time

	mu sync.Mutex
	// sent holds transport-observed send times, oldest first. Together
	// with inFlight, these reserve at most the method's cap slots.
	sent     map[string][]time.Time
	inFlight map[string]int
	changed  chan struct{}
	// holdUntil is, per method, the end of the last Retry-After.
	holdUntil map[string]time.Time
}

func newPacer(clock Clock) *pacer {
	return &pacer{
		clock:      clock,
		startAfter: clock.Now().Add(RateWindow),
		sent:       map[string][]time.Time{},
		inFlight:   map[string]int{},
		changed:    make(chan struct{}),
		holdUntil:  map[string]time.Time{},
	}
}

// wait reserves a slot until the transport observes the send. A reservation
// cannot expire while dispatch is delayed; its window starts at observation,
// using the same clock reading as request accounting. The caller must cancel
// an unused reservation. Cancellation while waiting reserves nothing.
func (p *pacer) wait(ctx context.Context, method string, cap int) (*pacerAdmission, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		p.mu.Lock()
		now := p.clock.Now()
		s := p.sent[method]
		expired := 0
		for expired < len(s) && !s[expired].Add(RateWindow).After(now) {
			expired++
		}
		s = s[:copy(s, s[expired:])]
		p.sent[method] = s
		next := now
		if p.startAfter.After(next) {
			next = p.startAfter
		}
		if h := p.holdUntil[method]; h.After(next) {
			next = h
		}
		full := len(s)+p.inFlight[method] >= cap
		if full && len(s) > 0 {
			if free := s[0].Add(RateWindow); free.After(next) {
				next = free
			}
		}
		if !full && !next.After(now) {
			p.inFlight[method]++
			p.mu.Unlock()
			return &pacerAdmission{pacer: p, method: method}, nil
		}
		changed := p.changed
		p.mu.Unlock()
		if !next.After(now) {
			// All slots await transport observation. Elapsed time alone
			// cannot release one; wait for an observation or cancellation.
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-changed:
			}
			continue
		}
		// Re-check after the sleep: the clock may have moved by more or
		// less than asked, and another call may have sent meanwhile.
		p.clock.Sleep(ctx, next.Sub(now))
	}
}

// pacerAdmission bridges admission and transport entry without aging out an
// unsent request. Its state is protected by the pacer's mutex.
type pacerAdmission struct {
	pacer    *pacer
	method   string
	observed bool
}

type pacerAdmissionKey struct{}

func (a *pacerAdmission) observe() time.Time {
	p := a.pacer
	p.mu.Lock()
	defer p.mu.Unlock()
	at := p.clock.Now()
	a.observed = true
	p.inFlight[a.method]--
	p.sent[a.method] = append(p.sent[a.method], at)
	close(p.changed)
	p.changed = make(chan struct{})
	return at
}

func (a *pacerAdmission) cancel() {
	p := a.pacer
	p.mu.Lock()
	defer p.mu.Unlock()
	if !a.observed {
		p.inFlight[a.method]--
		close(p.changed)
		p.changed = make(chan struct{})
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
