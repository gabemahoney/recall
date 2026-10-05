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

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/slack"
	"github.com/gabemahoney/recall/internal/store"
)

// connectorHealthSource reads the durable connector_health rows and
// keeps those of the enabled instances.
type connectorHealthSource struct {
	store *store.Store
	// enabled are the enabled instance names, sorted.
	enabled []string
}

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
	for _, in := range enabled {
		names = append(names, in.Name)
	}
	sort.Strings(names)
	return connectorHealthSource{store: s, enabled: names}
}

// ConnectorHealth implements availability.ConnectorHealthSource: one
// record per enabled instance, sorted by name. Rows of disabled or
// unconfigured instances are ignored, and an enabled instance with no
// row is returned unrecorded. The line of a malformed_source state is
// parsed from the stored detail (ingest.HealthDetailLine); the detail's
// text itself is not passed on.
func (c connectorHealthSource) ConnectorHealth(ctx context.Context) ([]availability.ConnectorHealthRecord, error) {
	if len(c.enabled) == 0 {
		return nil, nil
	}
	rows, err := c.store.ListConnectorHealth(ctx)
	if err != nil {
		return nil, fmt.Errorf("serve: connector health: %w", err)
	}
	byName := make(map[string]store.ConnectorHealth, len(rows))
	for _, r := range rows {
		byName[r.Instance] = r
	}
	out := make([]availability.ConnectorHealthRecord, 0, len(c.enabled))
	for _, name := range c.enabled {
		rec := availability.ConnectorHealthRecord{Name: name}
		if r, ok := byName[name]; ok {
			rec.Recorded = true
			rec.State = r.State
			rec.LastSuccessfulCycleAt = r.LastSuccessfulCycleAt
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
