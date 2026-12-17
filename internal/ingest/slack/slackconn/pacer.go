package slackconn

import (
	"context"
	"errors"
	"sync"
	"time"
)

// AuthWindow caps auth.test attempts across clients, regardless of token or
// outcome. Construct with NewAuthWindow and share the pointer; do not copy it.
// It retains only bounded send times and reservations, never token identities.
type AuthWindow struct {
	clock Clock
	cap   int

	mu       sync.Mutex
	sent     []time.Time
	inFlight int
	changed  chan struct{}
}

// NewAuthWindow builds an empty shared auth.test window on clock. Clients
// sharing it must use the same clock. Reuse it across connector rebuilds.
func NewAuthWindow(clock Clock) (*AuthWindow, error) {
	if clock == nil {
		return nil, errors.New("slackconn.NewAuthWindow: clock is required")
	}
	tier, _ := TierOf(MethodAuthTest) // auth.test is always in the tier table.
	return &AuthWindow{clock: clock, cap: tier.Cap(), changed: make(chan struct{})}, nil
}

// pacer enforces each method's half-floor cap in every window
// [t, t+RateWindow), the client-creation wait and method-specific
// Retry-After holds, jointly with authWindow for auth.test alone.
// Times are on the client's clock. Safe for concurrent use.
type pacer struct {
	clock      Clock
	startAfter time.Time
	authWindow *AuthWindow

	mu sync.Mutex
	// sent holds transport-observed send times, oldest first. Together
	// with inFlight, these reserve at most the method's cap slots.
	sent     map[string][]time.Time
	inFlight map[string]int
	changed  chan struct{}
	// holdUntil is, per method, the end of the last Retry-After.
	holdUntil map[string]time.Time
}

// startWait is the client-validated creation wait; later handoff deadlines
// always use RateWindow independently of it.
func newPacer(clock Clock, authWindow *AuthWindow, startWait time.Duration) *pacer {
	return &pacer{
		clock:      clock,
		startAfter: clock.Now().Add(startWait),
		authWindow: authWindow,
		sent:       map[string][]time.Time{},
		inFlight:   map[string]int{},
		changed:    make(chan struct{}),
		holdUntil:  map[string]time.Time{},
	}
}

// wait reserves a slot until the transport observes the send. A reservation
// cannot expire while dispatch is delayed; its window starts at observation,
// using the same clock reading as request accounting. The caller must cancel
// an unused reservation. Both windows reserve together, only after every gate
// opens. Cancellation while waiting reserves nothing in either window.
func (p *pacer) wait(ctx context.Context, method string, cap int) (*pacerAdmission, error) {
	var shared *AuthWindow
	if method == MethodAuthTest {
		shared = p.authWindow
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		p.lock(shared)
		// Cancellation can happen while either mutex is contended.
		if err := ctx.Err(); err != nil {
			p.unlock(shared)
			return nil, err
		}
		now := p.now(shared)
		if left := p.holdUntil[method].Sub(now); left > 0 {
			p.unlock(shared)
			return nil, rateLimitedError(method, left)
		}
		s := recentSends(p.sent[method], now)
		p.sent[method] = s
		next := now
		if p.startAfter.After(next) {
			next = p.startAfter
		}
		full := len(s)+p.inFlight[method] >= cap
		if full && len(s) > 0 {
			if free := s[0].Add(RateWindow); free.After(next) {
				next = free
			}
		}
		var sharedChanged <-chan struct{}
		if shared != nil {
			shared.sent = recentSends(shared.sent, now)
			sharedFull := len(shared.sent)+shared.inFlight >= shared.cap
			if sharedFull && len(shared.sent) > 0 {
				if free := shared.sent[0].Add(RateWindow); free.After(next) {
					next = free
				}
			}
			full = full || sharedFull
			sharedChanged = shared.changed
		}
		if !full && !next.After(now) {
			p.inFlight[method]++
			if shared != nil {
				shared.inFlight++
			}
			p.unlock(shared)
			return &pacerAdmission{pacer: p, method: method, shared: shared}, nil
		}
		changed := p.changed
		p.unlock(shared)
		if !next.After(now) {
			// All slots await transport observation. Elapsed time alone
			// cannot release one; wait for an observation or cancellation.
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-changed:
			case <-sharedChanged:
			}
			continue
		}
		// Re-check after the sleep: the clock may have moved by more or
		// less than asked, and another call may have sent meanwhile.
		p.clock.Sleep(ctx, next.Sub(now))
	}
}

// Every joint operation locks the client before the shared window. Neither
// lock survives admission/observation into sleeps, callbacks or HTTP I/O.
func (p *pacer) lock(shared *AuthWindow) {
	p.mu.Lock()
	if shared != nil {
		shared.mu.Lock()
	}
}

func (p *pacer) unlock(shared *AuthWindow) {
	if shared != nil {
		shared.mu.Unlock()
	}
	p.mu.Unlock()
}

// Joint pacing and transport accounting use one reading from the shared
// clock, so concurrent clients cannot reorder timestamps in its history.
func (p *pacer) now(shared *AuthWindow) time.Time {
	if shared != nil {
		return shared.clock.Now()
	}
	return p.clock.Now()
}

func recentSends(sent []time.Time, now time.Time) []time.Time {
	expired := 0
	for expired < len(sent) && !sent[expired].Add(RateWindow).After(now) {
		expired++
	}
	return sent[:copy(sent, sent[expired:])]
}

// pacerAdmission bridges admission and transport entry without aging out an
// unsent request in either window. Its state is protected by the pacer's mutex.
type pacerAdmission struct {
	pacer    *pacer
	method   string
	shared   *AuthWindow
	observed bool
}

type pacerAdmissionKey struct{}

func (a *pacerAdmission) observe(ctx context.Context) (time.Time, error) {
	p := a.pacer
	p.lock(a.shared)
	defer p.unlock(a.shared)
	at := p.now(a.shared)
	if err := ctx.Err(); err != nil {
		return time.Time{}, err
	}
	if left := p.holdUntil[a.method].Sub(at); left > 0 {
		return time.Time{}, rateLimitedError(a.method, left)
	}
	a.observed = true
	p.inFlight[a.method]--
	p.sent[a.method] = append(p.sent[a.method], at)
	if a.shared != nil {
		a.shared.inFlight--
		a.shared.sent = append(a.shared.sent, at)
		close(a.shared.changed)
		a.shared.changed = make(chan struct{})
	}
	close(p.changed)
	p.changed = make(chan struct{})
	return at, nil
}

func (a *pacerAdmission) cancel() {
	p := a.pacer
	p.lock(a.shared)
	defer p.unlock(a.shared)
	if !a.observed {
		p.inFlight[a.method]--
		if a.shared != nil {
			a.shared.inFlight--
			close(a.shared.changed)
			a.shared.changed = make(chan struct{})
		}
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
		close(p.changed)
		p.changed = make(chan struct{})
	}
}

// deferStart adds a full identity-change, promotion or ownership-handoff
// window without discarding sends. A shortened creation wait cannot reduce it.
func (p *pacer) deferStart() {
	p.mu.Lock()
	defer p.mu.Unlock()
	until := p.clock.Now().Add(RateWindow)
	if until.After(p.startAfter) {
		p.startAfter = until
	}
}
