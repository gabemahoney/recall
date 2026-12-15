package core

// Request accounting and the rate-limited mark of a
// connector instance. The cycle runner records the counts a connector
// took (ingest.RequestCounter) through RecordRequestCounts, at least
// once per cycle and when its loop stops; the counts are per instance,
// Credential, source method and minute, never per conversation, and survive
// a restart. MarkRateLimited records a rate limit the moment a
// connector meets it, so status shows it while the cycle waits.

import (
	"context"
	"fmt"
	"time"

	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/store"
)

// RequestCountSummary is one instance's request figures for one Credential
// and method over the accounting window: the requests in the last 60 minutes
// and the busiest single minute among them.
type RequestCountSummary = store.RequestCountSummary

// RequestWindowStart returns the start of the request-accounting window
// at now (store.RequestWindowStart): the current minute and the 59
// before it are inside.
func RequestWindowStart(now time.Time) time.Time { return store.RequestWindowStart(now) }

// RecordRequestCounts adds counts to the instance's durable per-Credential,
// per-method, per-minute request counts and prunes the instance's minutes that
// have left the window at the clock's time, in one transaction. An invalid
// Credential name, an empty method, a zero minute or a count below 1 refuses
// the whole batch. No counts records nothing and prunes nothing.
func (ci *ConnectorInstance) RecordRequestCounts(ctx context.Context, counts []ingest.RequestCount) error {
	if len(counts) == 0 {
		return nil
	}
	rows := make([]store.RequestCount, 0, len(counts))
	for _, c := range counts {
		rows = append(rows, store.RequestCount{Credential: c.Credential, Method: c.Method, Minute: c.Minute, Count: c.Count})
	}
	if err := ci.store().AddRequestCounts(ctx, ci.name, rows, RequestWindowStart(ci.cc.clock.Now())); err != nil {
		return fmt.Errorf("core: record request counts: %w", err)
	}
	return nil
}

// RequestCounts returns the instance's request figures per Credential and
// method over the window at the clock's time, ordered by Credential then
// method (bytewise). A method with no request in the window is absent.
func (ci *ConnectorInstance) RequestCounts(ctx context.Context) ([]RequestCountSummary, error) {
	all, err := ci.store().RequestCountSummaries(ctx, ci.cc.clock.Now())
	if err != nil {
		return nil, fmt.Errorf("core: read request counts: %w", err)
	}
	out := make([]RequestCountSummary, 0, len(all))
	for _, r := range all {
		if r.Instance == ci.name {
			out = append(out, r)
		}
	}
	return out, nil
}

// MarkRateLimited records, at once, that the instance is being rate
// limited: the health's rate-limited flag is set, and a state of
// ok (or no recorded health) becomes rate_limited with limit's health
// detail. Any other state is kept with its detail: an error state, and
// backfilling and degraded, rank above rate_limited (the flag still shows
// the limit). The last successful cycle, full poster refresh, list warning
// and Credential reports are unchanged: this is not a cycle replacement.
func (ci *ConnectorInstance) MarkRateLimited(ctx context.Context, limit *ingest.Error) error {
	h, ok, err := ci.Health(ctx)
	if err != nil {
		return err
	}
	rep := HealthReport{State: h.State, Detail: h.ErrorDetail, RateLimited: true}
	if !ok || h.State == ConnectorStateOK {
		rep.State = string(ingest.ClassRateLimited)
		rep.Detail = ""
		if limit != nil {
			rep.Detail = limit.HealthDetail()
		}
	}
	return ci.RecordHealth(ctx, rep)
}
