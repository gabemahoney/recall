package core_test

// Scope: the pure served-modes rule (served_modes.go):
// core.ServedQueryModes over deployment kind x availability outage, with
// each verdict projected by availability.QueryVerdictOf from the status
// availability.Aggregate computes for the outage, so the rows read as
// dependency states. Every connector-deployment row and every row of the
// other kinds (open, config error with its undetermined mode, and no kind
// supplied) is a named case, against the mode set written out per outage.
//
// Not here: the embedder-only fact itself (internal/availability,
// aggregator_test.go); the gate deciding per effective mode
// (query_refusal_test.go); the status element built from the rule
// (status_scoping_test.go) and its serialization and rendering
// (internal/availability, cmd/recall, internal/mcp).

import (
	"slices"
	"testing"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
)

// TestServedQueryModes_RuleTable: deployment kind x outage. All four
// modes are served whenever the query path is operational, a chunker
// outage or no ingest source included; a connector deployment whose embedder alone is
// down (plain or probe-timeout reason, an ingest-only outage on top or
// not) serves browse and lexical; nothing is served otherwise. Modes come
// in the fixed order browse, lexical, semantic, hybrid.
// Off serves only browse and lexical in every kind; DB/upgrade still refuse.
func TestServedQueryModes_RuleTable(t *testing.T) {
	t.Parallel()
	up := availability.ProbeResult{Up: true}
	down := func(reason string) availability.ProbeResult { return availability.ProbeResult{Reason: reason} }
	noUpgrade := availability.UpgradeProbeResult{}
	upgrade := availability.UpgradeProbeResult{Row: availability.UpgradeStateRow{InProgress: true, Done: 3, Total: 8}}
	embedderDown := down(availability.ReasonEmbedderDown)
	embedderTimeout := down(availability.FormatTimeoutReason(availability.ReasonEmbedderDown, availability.DefaultProbeTimeout))
	dbDown := down(availability.ReasonDatabaseUnavailable)
	chunkerDown := down(availability.ReasonChunkerDown)
	noIngestSource := down(availability.ReasonNoIngestSource)

	all := []coretype.RetrievalMode{
		coretype.RetrievalModeBrowse, coretype.RetrievalModeLexical,
		coretype.RetrievalModeSemantic, coretype.RetrievalModeHybrid,
	}
	degraded := []coretype.RetrievalMode{coretype.RetrievalModeBrowse, coretype.RetrievalModeLexical}

	// outages: the status each outage aggregates to, and the modes a
	// connector deployment and every other kind serve under it.
	outages := []struct {
		name            string
		status          availability.Status
		connector, rest []coretype.RetrievalMode
	}{
		{"all up", availability.Aggregate(up, up, up, up, noUpgrade), all, all},
		{"off", availability.Aggregate(up, embedderDown, chunkerDown, up, noUpgrade, true), degraded, degraded},
		{"off database down", availability.Aggregate(dbDown, embedderDown, chunkerDown, up, noUpgrade, true), nil, nil},
		{"off upgrade in progress", availability.Aggregate(dbDown, embedderDown, chunkerDown, up, upgrade, true), nil, nil},
		{"embedder down", availability.Aggregate(up, embedderDown, up, up, noUpgrade), degraded, nil},
		{"embedder probe timeout", availability.Aggregate(up, embedderTimeout, up, up, noUpgrade), degraded, nil},
		{"database down", availability.Aggregate(dbDown, up, up, up, noUpgrade), nil, nil},
		{"upgrade in progress", availability.Aggregate(up, up, up, up, upgrade), nil, nil},
		{"database and embedder down", availability.Aggregate(dbDown, embedderDown, up, up, noUpgrade), nil, nil},
		{"upgrade and embedder down", availability.Aggregate(up, embedderDown, up, up, upgrade), nil, nil},
		{"chunker down", availability.Aggregate(up, up, chunkerDown, up, noUpgrade), all, all},
		{"no ingest source", availability.Aggregate(up, up, up, noIngestSource, noUpgrade), all, all},
		{"chunker and embedder down", availability.Aggregate(up, embedderDown, chunkerDown, up, noUpgrade), degraded, nil},
	}
	kinds := []struct {
		name      string
		kind      core.DeploymentKind
		connector bool
	}{
		{"connector deployment", core.DeploymentConnector, true},
		{"open", core.DeploymentOpen, false},
		{"config error (mode undetermined)", core.DeploymentConfigError, false},
		{"no kind supplied", "", false},
	}
	for _, k := range kinds {
		for _, o := range outages {
			t.Run(k.name+"/"+o.name, func(t *testing.T) {
				t.Parallel()
				want := o.rest
				if k.connector {
					want = o.connector
				}
				got := core.ServedQueryModes(k.kind, availability.QueryVerdictOf(o.status))
				if !slices.Equal(got, want) {
					t.Fatalf("ServedQueryModes = %q, want %q", got, want)
				}
				if want == nil && got != nil {
					t.Fatalf("ServedQueryModes = %#v, want nil (nothing served)", got)
				}
			})
		}
	}
}

// TestServedQueryModes_FreshSliceEachCall: a caller that edits the
// returned slice cannot change what the next call serves.
func TestServedQueryModes_FreshSliceEachCall(t *testing.T) {
	t.Parallel()
	v := availability.QueryVerdict{Reason: availability.ReasonEmbedderDown, Refuse: true, EmbedderOnlyOutage: true}
	first := core.ServedQueryModes(core.DeploymentConnector, v)
	first[0] = coretype.RetrievalModeSemantic
	want := []coretype.RetrievalMode{coretype.RetrievalModeBrowse, coretype.RetrievalModeLexical}
	if got := core.ServedQueryModes(core.DeploymentConnector, v); !slices.Equal(got, want) {
		t.Fatalf("after editing an earlier result, ServedQueryModes = %q, want %q", got, want)
	}
}
