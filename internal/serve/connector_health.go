package serve

// Connector health for status: the store-backed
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
	"github.com/gabemahoney/recall/internal/store"
)

// connectorHealthSource reads durable health, Credential reports, Tenants and
// purges in one snapshot, plus request counts, for the enabled instances.
type connectorHealthSource struct {
	store *store.Store
	// enabled are the enabled instance names, sorted.
	enabled []string
	// configured captures the enabled instances' windows, Credential names
	// and purge applicability once, when the source is built.
	configured map[string]connectorInstanceView
}

// connectorInstanceView is one enabled instance's configured status view.
// Windows are zero and credentials empty when its kind has none. Keeping
// the view here also lets in-package tests supply several configured names.
type connectorInstanceView struct {
	horizon, reread time.Duration
	rescan, period  time.Duration
	credentials     []string
	cutoverPurge    bool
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
	configured := make(map[string]connectorInstanceView, len(enabled))
	for _, in := range enabled {
		names = append(names, in.Name)
		w := connectorInstanceView{
			credentials:  append([]string(nil), in.CredentialNames()...),
			cutoverPurge: in.TakesCutoverPurge(),
		}
		if horizon, reread, ok := in.ThreadWindows(); ok {
			w.horizon, w.reread = horizon, reread
		}
		if rescan, period, ok := in.RescanWindows(); ok {
			w.rescan, w.period = rescan, period
		}
		configured[in.Name] = w
	}
	sort.Strings(names)
	return connectorHealthSource{store: s, enabled: names, configured: configured}
}

// hasIngestSource reports whether a resolved deployment has an ingest
// source (availability.Probes.IngestSourceConfigured): at least one
// connector instance is configured, enabled or not, and the connector
// rules judge its ingest path. Open mode has none, and neither
// does a config error, whose instances are unknown; their ingest path
// reports availability.ReasonNoIngestSource.
func hasIngestSource(dep core.Deployment) bool {
	return dep.Config.Connectors.Configured()
}

// ConnectorHealth implements availability.ConnectorHealthSource: one
// record per enabled instance, sorted by name. Rows of disabled or
// unconfigured instances are ignored, and an enabled instance with no
// row is returned unrecorded. The line of a malformed_source state is
// parsed from the stored detail (ingest.HealthDetailLine); the detail's
// text itself is not passed on. Each record also carries the instance's
// configured thread windows and rescan window and period, when its
// kind has them (config.ConnectorInstanceConfig.ThreadWindows,
// RescanWindows), and its configured Credentials (CredentialNames) with
// per-method request figures over the last 60 minutes at now, from the durable
// counts (store.RequestCountSummaries) judged on the wall clock (see
// ConnectorHealthAt); status scoping keeps those for admin. A recorded
// instance's record carries the poster IDs behind its DM-list warning
// (store.ConnectorHealth.ListExcluded), whose IDs status scoping also
// keeps for admin.
// A durable Tenant is included even before health is recorded or when the
// instance has no Credentials; core withholds its ID from every non-admin.
// An applicable kind also carries its durable Cutover Purge, or pending when
// no purge is recorded. Core withholds that whole block from every non-admin.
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
	rows, err := c.store.ListConnectorStatusSnapshots(ctx)
	if err != nil {
		return nil, fmt.Errorf("serve: connector health: %w", err)
	}
	sums, err := c.store.RequestCountSummaries(ctx, now)
	if err != nil {
		return nil, fmt.Errorf("serve: connector health: %w", err)
	}
	byName := make(map[string]store.ConnectorStatusSnapshot, len(rows))
	for _, r := range rows {
		byName[r.Instance] = r
	}
	type countKey struct {
		instance, credential string
	}
	counts := make(map[countKey][]availability.ConnectorRequestCount)
	for _, sum := range sums {
		key := countKey{sum.Instance, sum.Credential}
		counts[key] = append(counts[key], availability.ConnectorRequestCount{
			Method:        sum.Method,
			Last60Minutes: sum.Last60Minutes,
			BusiestMinute: sum.BusiestMinute,
		})
	}
	out := make([]availability.ConnectorHealthRecord, 0, len(c.enabled))
	for _, name := range c.enabled {
		rec := availability.ConnectorHealthRecord{Name: name}
		snapshot := byName[name]
		if snapshot.Tenant != nil {
			rec.TenantID = snapshot.Tenant.TenantID
		}
		reports := make(map[string]store.ConnectorCredential, len(snapshot.Credentials))
		for _, report := range snapshot.Credentials {
			reports[report.Credential] = report
		}
		if w, ok := c.configured[name]; ok {
			rec.ThreadHorizon, rec.ThreadRereadWindow = w.horizon, w.reread
			rec.RescanWindow, rec.RescanPeriod = w.rescan, w.period
			if w.cutoverPurge {
				rec.CutoverPurge = cutoverPurgeStatus(snapshot.Purge)
			}
			if len(w.credentials) > 0 {
				credentials := make([]availability.ConnectorCredentialStatus, 0, len(w.credentials))
				for _, key := range w.credentials {
					// Configuration decides membership and order, never stored
					// names. Summaries already order each Credential's methods.
					credential := availability.ConnectorCredentialStatus{
						Key:           key,
						RequestCounts: append([]availability.ConnectorRequestCount{}, counts[countKey{name, key}]...),
					}
					if report, ok := reports[key]; ok {
						credential.State = string(report.State)
						credential.PosterID = report.PosterID
						switch report.State {
						case ingest.CredentialStateDuplicate:
							credential.DuplicateOf = report.DuplicateOf
						case ingest.CredentialStateMissingScope:
							credential.NeededScope = report.NeededScope
						}
					}
					credentials = append(credentials, credential)
				}
				rec.Credentials = &credentials
			}
		}
		if r := snapshot.Health; r != nil {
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

// cutoverPurgeStatus projects validated lifecycle scalars only. Neither current
// conversation totals nor the shrinking unfinished set take part in status.
func cutoverPurgeStatus(p *store.ConnectorPurge) *availability.ConnectorCutoverPurgeStatus {
	out := &availability.ConnectorCutoverPurgeStatus{State: store.ConnectorPurgeStatePending}
	if p == nil {
		return out
	}
	out.State = p.State
	switch p.State {
	case store.ConnectorPurgeStatePending:
		if !p.RefusedAt.IsZero() {
			out.Note = fmt.Sprintf("would delete all %d stored conversations; check the Readers' workspace", p.RefusedPopulationSize)
		}
	case store.ConnectorPurgeStateRunning, store.ConnectorPurgeStateDone:
		count := p.ConversationCount
		out.Conversations = &count
		if p.State == store.ConnectorPurgeStateDone {
			completed := p.CompletedAt.UTC()
			out.CompletedAt = &completed
		}
	}
	return out
}
