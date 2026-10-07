package serve

// Connector health for status (SR-14.3): the store-backed
// implementation of availability.ConnectorHealthSource, shared by the
// resident process (BuildAvailabilityProbes) and the one-shot CLI
// (OpenOneshotAvailability), so both surfaces read the same durable
// rows the same way.

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/slack"
	"github.com/gabemahoney/recall/internal/store"
)

// connectorHealthSource reads the durable connector_health rows and
// request counts, and keeps those of the enabled instances.
type connectorHealthSource struct {
	store *store.Store
	// enabled are the enabled instance names, sorted.
	enabled []string
	// windows are the configured thread and rescan windows of the
	// enabled instances, by name.
	windows map[string]instanceWindows
}

// instanceWindows are one instance's configured windows, each zero when
// its kind has none.
type instanceWindows struct {
	horizon, reread time.Duration
	rescan, period  time.Duration
}

var _ availability.ConnectorHealthAtSource = connectorHealthSource{}

// newConnectorHealthSource returns the health source of a resolved
// deployment, or nil when it has none: open mode and a config error
// (the enabled set is unknown) carry no health block. A connector
// deployment with no enabled instance gets a source that returns no
// record, so its status carries no block either.
func newConnectorHealthSource(s *store.Store, dep core.Deployment) availability.ConnectorHealthSource {
	if s == nil || !dep.IsConnectorDeployment() {
		return nil
	}
	enabled := dep.Config.Connectors.Enabled()
	names := make([]string, 0, len(enabled))
	windows := make(map[string]instanceWindows, len(enabled))
	for _, in := range enabled {
		names = append(names, in.Name)
		var w instanceWindows
		if horizon, reread, ok := in.ThreadWindows(); ok {
			w.horizon, w.reread = horizon, reread
		}
		if rescan, period, ok := in.RescanWindows(); ok {
			w.rescan, w.period = rescan, period
		}
		windows[in.Name] = w
	}
	sort.Strings(names)
	return connectorHealthSource{store: s, enabled: names, windows: windows}
}

// ConnectorHealth implements availability.ConnectorHealthSource: one
// record per enabled instance, sorted by name. Rows of disabled or
// unconfigured instances are ignored, and an enabled instance with no
// row is returned unrecorded. The line of a malformed_source state is
// parsed from the stored detail (ingest.HealthDetailLine); the detail's
// text itself is not passed on. Each record also carries the instance's
// configured thread windows and rescan window and period, when its
// kind has them (config.ConnectorInstanceConfig.ThreadWindows,
// RescanWindows), and its per-method
// request figures over the last 60 minutes at now, from the durable
// counts (store.RequestCountSummaries) judged on the wall clock (see
// ConnectorHealthAt); status scoping keeps those for admin. A recorded
// instance's record carries the poster IDs behind its DM-list warning
// (store.ConnectorHealth.ListExcluded), whose IDs status scoping also
// keeps for admin.
func (c connectorHealthSource) ConnectorHealth(ctx context.Context) ([]availability.ConnectorHealthRecord, error) {
	return c.ConnectorHealthAt(ctx, time.Now())
}

// ConnectorHealthAt implements availability.ConnectorHealthAtSource:
// ConnectorHealth with the request counts' 60-minute window judged at
// now (the probes' clock).
func (c connectorHealthSource) ConnectorHealthAt(ctx context.Context, now time.Time) ([]availability.ConnectorHealthRecord, error) {
	if len(c.enabled) == 0 {
		return nil, nil
	}
	rows, err := c.store.ListConnectorHealth(ctx)
	if err != nil {
		return nil, fmt.Errorf("serve: connector health: %w", err)
	}
	sums, err := c.store.RequestCountSummaries(ctx, now)
	if err != nil {
		return nil, fmt.Errorf("serve: connector health: %w", err)
	}
	byName := make(map[string]store.ConnectorHealth, len(rows))
	for _, r := range rows {
		byName[r.Instance] = r
	}
	counts := make(map[string][]availability.ConnectorRequestCount)
	for _, sum := range sums {
		counts[sum.Instance] = append(counts[sum.Instance], availability.ConnectorRequestCount{
			Method:        sum.Method,
			Last60Minutes: sum.Last60Minutes,
			BusiestMinute: sum.BusiestMinute,
		})
	}
	out := make([]availability.ConnectorHealthRecord, 0, len(c.enabled))
	for _, name := range c.enabled {
		rec := availability.ConnectorHealthRecord{Name: name}
		if cs, ok := counts[name]; ok {
			rec.RequestCounts = &cs
		}
		if w, ok := c.windows[name]; ok {
			rec.ThreadHorizon, rec.ThreadRereadWindow = w.horizon, w.reread
			rec.RescanWindow, rec.RescanPeriod = w.rescan, w.period
		}
		if r, ok := byName[name]; ok {
			rec.Recorded = true
			rec.State = r.State
			rec.LastSuccessfulCycleAt = r.LastSuccessfulCycleAt
			rec.RateLimited = r.RateLimited
			if len(r.ListExcluded) > 0 {
				ids := append([]string(nil), r.ListExcluded...)
				rec.DMListExcluded = &ids
			}
			if r.State == string(ingest.ClassMalformedSource) {
				rec.Line = ingest.HealthDetailLine(r.ErrorDetail)
			}
		}
		out = append(out, rec)
	}
	return out, nil
}

// tailNotApplicable reports SR-14.3's tail rule for a resolved
// deployment: the legacy tail is not configured (the same check serve
// uses to decide whether to start it) and at least one connector
// instance, enabled or not, is configured. Under a config error the
// instances are unknown and the tail signal keeps applying.
func tailNotApplicable(dep core.Deployment) bool {
	return dep.Config.Connectors.Configured() && !slack.LoadTokenConfigFromEnv().Configured()
}
