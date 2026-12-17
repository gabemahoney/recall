package availability_test

// Tests: aggregator matrix.
//
// The aggregator is the safety-critical junction of availability — every
// surface (CLI /status, MCP recall_status, and the
// query-refusal gate) serializes what this pure function computes. The
// tests here pin the complete matrix table-driven, plus the
// precedence rules for multi-fault combinations, plus the
// QueryRefusalReason helper's projection.
//
// It also pins the embedder-only fact (Status.EmbedderOnlyOutage):
// true exactly when the embedder row decides, for the plain and the
// probe-timeout reason alike, false whenever the database or an upgrade
// decides, kept through AggregateConnectors, and never altering the
// aggregated states and reasons; and the QueryVerdictOf projection the
// core gate reads, which QueryRefusalReason agrees with. Which modes a
// verdict serves is core's rule (internal/core/served_modes_test.go).
// Semantic search off ignores both sidecars, keeps the database/upgrade
// precedence and connector rules, and survives the verdict projection.
//
// It also pins AggregateConnectors, connector rules applied
// on top of Aggregate's result, on a fixed clock: the 5-minute rule on
// both sides of its boundary, the never-succeeded case (no startup
// grace), auth before all configured Credentials failing (duplicate peers
// allowed, unrecorded peers block total failure), then staleness. Partial failures and
// credential-free non-auth errors stay operational inside the window. It
// also covers replacement reports, two instances, precedence against the existing
// conditions, the no-ingest-source reason (which the connector rules
// never replace), the health block's content (the
// rate-limited flag, thread windows, rescan window and period and
// request counts included), and
// the reason text. Which instances reach the aggregator (enabled only)
// and when a deployment has an ingest source are decided in
// internal/serve (connector_health_test.go); the block's wire shape is
// pinned in status_serialization_test.go.
//
// The ingest source holds the last precedence slot, the one the
// removed legacy tail held: upgrade, DB, embedder and chunker each name
// the ingest path before it.
//
// Reasons compare to the exported availability.* constants.
// Catch-Up's private display projection is exercised through Probes.Status,
// with every other field compared against the pure aggregators below.

import (
	"context"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/testkit"
)

// upResult / downResult are readability sugar so a matrix row reads as
// "this dependency healthy / down with reason X" rather than a bag of
// bools and strings.
func upResult() availability.ProbeResult { return availability.ProbeResult{Up: true} }

func downResult(reason string) availability.ProbeResult {
	return availability.ProbeResult{Up: false, Reason: reason}
}

// noUpgrade / upgradeInProgress are the same sugar for the upgrade
// probe outcome.
func noUpgrade() availability.UpgradeProbeResult {
	return availability.UpgradeProbeResult{}
}

func upgradeInProgress(done, total int) availability.UpgradeProbeResult {
	return availability.UpgradeProbeResult{
		Row: availability.UpgradeStateRow{InProgress: true, Done: done, Total: total},
	}
}

// Drive the private Catch-Up projection through its public provider and
// compare every other field with the pure aggregators' unchanged result.
func TestAggregate_CatchUpDisplayAndClamp(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                                                 string
		inactive, off, dbDown, embDown, chunkDown, upgrading bool
		total, remaining                                     int64
		connector                                            *availability.ConnectorHealthRecord
		want                                                 *availability.CatchUpProgress
	}{
		{name: "progress", total: 11, remaining: 4, want: &availability.CatchUpProgress{InProgress: true, Done: 7, Total: 11}},
		{name: "inactive", inactive: true, total: 11, remaining: 4},
		{name: "complete", total: 11},
		{name: "off", off: true, total: 11, remaining: 4},
		{name: "database down", dbDown: true, total: 11, remaining: 4},
		{name: "embedder down", embDown: true, total: 11, remaining: 4},
		{name: "upgrade wins over all outages", upgrading: true, dbDown: true, embDown: true, chunkDown: true, total: 11, remaining: 4},
		{name: "upgrade alone", upgrading: true, total: 11, remaining: 4},
		{name: "remaining above total", total: 3, remaining: 4, want: &availability.CatchUpProgress{InProgress: true, Total: 3}},
		{name: "zero total still shown", remaining: 4, want: &availability.CatchUpProgress{InProgress: true}},
		{name: "chunker down", chunkDown: true, total: 11, remaining: 4, want: &availability.CatchUpProgress{InProgress: true, Done: 7, Total: 11}},
		{name: "connector auth", connector: new(connRec(instWork, stateAuth, time.Minute)), total: 11, remaining: 4, want: &availability.CatchUpProgress{InProgress: true, Done: 7, Total: 11}},
		{name: "connector stale", connector: new(unrecordedRec(instWork)), total: 11, remaining: 4, want: &availability.CatchUpProgress{InProgress: true, Done: 7, Total: 11}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), testkit.ProbeBackstopTimeout)
			defer cancel()
			db := openMemDB(t)
			p := &availability.Probes{
				DB: db, Embedder: hcFunc(func(context.Context) error { return nil }),
				Chunker:                hcFunc(func(context.Context) error { return nil }),
				IngestSourceConfigured: true, SemanticSearchOff: tc.off,
				Timeout: testkit.ProbeBackstopTimeout, Now: fixedClock(connNow),
				CatchUp: func(context.Context) (availability.CatchUpSnapshot, error) {
					return availability.CatchUpSnapshot{InProgress: !tc.inactive, Total: tc.total, Remaining: tc.remaining}, nil
				},
			}
			dbResult, embResult, chunkResult, upgrade := upResult(), upResult(), upResult(), noUpgrade()
			if tc.dbDown {
				p.DB = nil
				dbResult = downResult(availability.ReasonDatabaseUnavailable)
			}
			if tc.embDown {
				p.Embedder = nil
				embResult = downResult(availability.ReasonEmbedderDown)
			}
			if tc.chunkDown {
				p.Chunker = nil
				chunkResult = downResult(availability.ReasonChunkerDown)
			}
			if tc.upgrading {
				upgradeDB := openMemDB(t)
				installUpgradeSchema(t, upgradeDB)
				setUpgradeRow(t, upgradeDB, true, 2, 8)
				p.Upgrade = availability.NewUpgradeStateReader(upgradeDB)
				upgrade = upgradeInProgress(2, 8)
			}
			want := availability.Aggregate(dbResult, embResult, chunkResult, upResult(), upgrade, tc.off)
			if tc.connector != nil {
				p.Connectors = &fakeConnectorHealth{records: []availability.ConnectorHealthRecord{*tc.connector}}
				want = availability.AggregateConnectors(want, connResult(*tc.connector))
			}
			got := p.Status(ctx)
			if !reflect.DeepEqual(got.CatchUp, tc.want) {
				t.Errorf("Catch-Up = %+v, want %+v", got.CatchUp, tc.want)
			}
			got.CatchUp = nil
			if !reflect.DeepEqual(got, want) || availability.QueryVerdictOf(got) != availability.QueryVerdictOf(want) {
				t.Fatalf("Catch-Up changed paths or served-mode inputs: %+v, want %+v", got, want)
			}
		})
	}
}

// TestAggregate_AvailabilityMatrix walks every row of the matrix plus the
// precedence combinations. Every case names the exact expected
// wire-facing PathStatus for both paths and, when relevant, the
// UpgradeProgress presence.
func TestAggregate_AvailabilityMatrix(t *testing.T) {
	t.Parallel()

	upgradeReason5of10 := availability.FormatUpgradeReason(
		availability.UpgradeProgress{InProgress: true, Done: 5, Total: 10},
	)

	cases := []struct {
		name                  string
		db, embedder          availability.ProbeResult
		chunker, ingestSource availability.ProbeResult
		upgrade               availability.UpgradeProbeResult
		semanticOff           bool

		wantQueryState   availability.PathState
		wantIngestState  availability.PathState
		wantQueryReason  string
		wantIngestReason string
		wantUpgrade      *availability.UpgradeProgress
	}{
		// -------- baseline rows --------
		{
			name: "off_absent_sidecars", semanticOff: true,
			db: upResult(), ingestSource: upResult(),
			wantQueryState: availability.StateOperational, wantIngestState: availability.StateOperational,
		},
		{
			name: "off_unhealthy_sidecars_no_ingest_source", semanticOff: true,
			db: upResult(), embedder: downResult(availability.ReasonEmbedderDown), chunker: downResult(availability.ReasonChunkerDown),
			ingestSource:   downResult(availability.ReasonNoIngestSource),
			wantQueryState: availability.StateOperational, wantIngestState: availability.StateNotOperational,
			wantIngestReason: availability.ReasonNoIngestSource,
		},
		{
			name: "off_database_down", semanticOff: true,
			db:       downResult(availability.ReasonDatabaseUnavailable),
			embedder: downResult(availability.ReasonEmbedderDown), chunker: downResult(availability.ReasonChunkerDown), ingestSource: upResult(),
			wantQueryState: availability.StateNotOperational, wantIngestState: availability.StateNotOperational,
			wantQueryReason: availability.ReasonDatabaseUnavailable, wantIngestReason: availability.ReasonDatabaseUnavailable,
		},
		{
			name: "off_upgrade_beats_database_down", semanticOff: true,
			db: downResult(availability.ReasonDatabaseUnavailable), upgrade: upgradeInProgress(5, 10),
			wantQueryState: availability.StateNotOperational, wantIngestState: availability.StateNotOperational,
			wantQueryReason: upgradeReason5of10, wantIngestReason: upgradeReason5of10,
			wantUpgrade: &availability.UpgradeProgress{InProgress: true, Done: 5, Total: 10},
		},
		{
			name:            "all_healthy_both_operational",
			db:              upResult(),
			embedder:        upResult(),
			chunker:         upResult(),
			ingestSource:    upResult(),
			upgrade:         noUpgrade(),
			wantQueryState:  availability.StateOperational,
			wantIngestState: availability.StateOperational,
		},
		{
			name:             "embedder_down_both_down_with_embedder_reason",
			db:               upResult(),
			embedder:         downResult(availability.ReasonEmbedderDown),
			chunker:          upResult(),
			ingestSource:     upResult(),
			upgrade:          noUpgrade(),
			wantQueryState:   availability.StateNotOperational,
			wantIngestState:  availability.StateNotOperational,
			wantQueryReason:  availability.ReasonEmbedderDown,
			wantIngestReason: availability.ReasonEmbedderDown,
		},
		{
			name:             "chunker_down_query_up_ingest_down",
			db:               upResult(),
			embedder:         upResult(),
			chunker:          downResult(availability.ReasonChunkerDown),
			ingestSource:     upResult(),
			upgrade:          noUpgrade(),
			wantQueryState:   availability.StateOperational,
			wantIngestState:  availability.StateNotOperational,
			wantIngestReason: availability.ReasonChunkerDown,
		},
		{
			name:             "no_ingest_source_query_up_ingest_down",
			db:               upResult(),
			embedder:         upResult(),
			chunker:          upResult(),
			ingestSource:     downResult(availability.ReasonNoIngestSource),
			upgrade:          noUpgrade(),
			wantQueryState:   availability.StateOperational,
			wantIngestState:  availability.StateNotOperational,
			wantIngestReason: availability.ReasonNoIngestSource,
		},
		{
			name:             "db_down_both_down_with_database_reason",
			db:               downResult(availability.ReasonDatabaseUnavailable),
			embedder:         upResult(),
			chunker:          upResult(),
			ingestSource:     upResult(),
			upgrade:          noUpgrade(),
			wantQueryState:   availability.StateNotOperational,
			wantIngestState:  availability.StateNotOperational,
			wantQueryReason:  availability.ReasonDatabaseUnavailable,
			wantIngestReason: availability.ReasonDatabaseUnavailable,
		},
		{
			name:             "upgrade_only_both_down_with_progress",
			db:               upResult(),
			embedder:         upResult(),
			chunker:          upResult(),
			ingestSource:     upResult(),
			upgrade:          upgradeInProgress(5, 10),
			wantQueryState:   availability.StateNotOperational,
			wantIngestState:  availability.StateNotOperational,
			wantQueryReason:  upgradeReason5of10,
			wantIngestReason: upgradeReason5of10,
			wantUpgrade:      &availability.UpgradeProgress{InProgress: true, Done: 5, Total: 10},
		},

		// -------- precedence combinations --------
		{
			name:             "precedence_embedder_and_chunker_down_embedder_wins_both",
			db:               upResult(),
			embedder:         downResult(availability.ReasonEmbedderDown),
			chunker:          downResult(availability.ReasonChunkerDown),
			ingestSource:     upResult(),
			upgrade:          noUpgrade(),
			wantQueryState:   availability.StateNotOperational,
			wantIngestState:  availability.StateNotOperational,
			wantQueryReason:  availability.ReasonEmbedderDown,
			wantIngestReason: availability.ReasonEmbedderDown,
		},
		{
			name:             "precedence_upgrade_and_embedder_down_upgrade_wins",
			db:               upResult(),
			embedder:         downResult(availability.ReasonEmbedderDown),
			chunker:          upResult(),
			ingestSource:     upResult(),
			upgrade:          upgradeInProgress(3, 7),
			wantQueryState:   availability.StateNotOperational,
			wantIngestState:  availability.StateNotOperational,
			wantQueryReason:  availability.FormatUpgradeReason(availability.UpgradeProgress{InProgress: true, Done: 3, Total: 7}),
			wantIngestReason: availability.FormatUpgradeReason(availability.UpgradeProgress{InProgress: true, Done: 3, Total: 7}),
			wantUpgrade:      &availability.UpgradeProgress{InProgress: true, Done: 3, Total: 7},
		},
		{
			name:             "precedence_upgrade_beats_db_down",
			db:               downResult(availability.ReasonDatabaseUnavailable),
			embedder:         upResult(),
			chunker:          upResult(),
			ingestSource:     upResult(),
			upgrade:          upgradeInProgress(0, 0),
			wantQueryState:   availability.StateNotOperational,
			wantIngestState:  availability.StateNotOperational,
			wantQueryReason:  availability.ReasonUpgradeInProgress,
			wantIngestReason: availability.ReasonUpgradeInProgress,
			wantUpgrade:      &availability.UpgradeProgress{InProgress: true},
		},
		{
			name:             "precedence_db_beats_embedder_down",
			db:               downResult(availability.ReasonDatabaseUnavailable),
			embedder:         downResult(availability.ReasonEmbedderDown),
			chunker:          upResult(),
			ingestSource:     upResult(),
			upgrade:          noUpgrade(),
			wantQueryState:   availability.StateNotOperational,
			wantIngestState:  availability.StateNotOperational,
			wantQueryReason:  availability.ReasonDatabaseUnavailable,
			wantIngestReason: availability.ReasonDatabaseUnavailable,
		},
		// The ingest source ranks last: every other down signal names
		// the ingest path first.
		{
			name:             "precedence_chunker_beats_no_ingest_source",
			db:               upResult(),
			embedder:         upResult(),
			chunker:          downResult(availability.ReasonChunkerDown),
			ingestSource:     downResult(availability.ReasonNoIngestSource),
			upgrade:          noUpgrade(),
			wantQueryState:   availability.StateOperational,
			wantIngestState:  availability.StateNotOperational,
			wantIngestReason: availability.ReasonChunkerDown,
		},
		{
			name:             "precedence_embedder_beats_no_ingest_source",
			db:               upResult(),
			embedder:         downResult(availability.ReasonEmbedderDown),
			chunker:          upResult(),
			ingestSource:     downResult(availability.ReasonNoIngestSource),
			upgrade:          noUpgrade(),
			wantQueryState:   availability.StateNotOperational,
			wantIngestState:  availability.StateNotOperational,
			wantQueryReason:  availability.ReasonEmbedderDown,
			wantIngestReason: availability.ReasonEmbedderDown,
		},
		{
			name:             "precedence_db_beats_no_ingest_source",
			db:               downResult(availability.ReasonDatabaseUnavailable),
			embedder:         upResult(),
			chunker:          upResult(),
			ingestSource:     downResult(availability.ReasonNoIngestSource),
			upgrade:          noUpgrade(),
			wantQueryState:   availability.StateNotOperational,
			wantIngestState:  availability.StateNotOperational,
			wantQueryReason:  availability.ReasonDatabaseUnavailable,
			wantIngestReason: availability.ReasonDatabaseUnavailable,
		},
		{
			name:             "precedence_upgrade_beats_no_ingest_source",
			db:               upResult(),
			embedder:         upResult(),
			chunker:          upResult(),
			ingestSource:     downResult(availability.ReasonNoIngestSource),
			upgrade:          upgradeInProgress(5, 10),
			wantQueryState:   availability.StateNotOperational,
			wantIngestState:  availability.StateNotOperational,
			wantQueryReason:  upgradeReason5of10,
			wantIngestReason: upgradeReason5of10,
			wantUpgrade:      &availability.UpgradeProgress{InProgress: true, Done: 5, Total: 10},
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := availability.Aggregate(tc.db, tc.embedder, tc.chunker, tc.ingestSource, tc.upgrade)
			if tc.semanticOff {
				got = availability.Aggregate(tc.db, tc.embedder, tc.chunker, tc.ingestSource, tc.upgrade, true)
			}
			var wantOff *availability.SemanticSearchStatus
			if tc.semanticOff {
				wantOff = &availability.SemanticSearchStatus{State: availability.SemanticSearchStateOff, Reason: availability.ReasonSemanticSearchOff}
			}
			if !reflect.DeepEqual(got.SemanticSearch, wantOff) {
				t.Fatalf("SemanticSearch = %+v, want %+v", got.SemanticSearch, wantOff)
			}
			if tc.semanticOff && got.EmbedderOnlyOutage {
				t.Fatal("off is not an embedder outage")
			}

			if got.Query.State != tc.wantQueryState {
				t.Fatalf("Query.State = %q, want %q", got.Query.State, tc.wantQueryState)
			}
			if got.Query.Reason != tc.wantQueryReason {
				t.Fatalf("Query.Reason = %q, want %q", got.Query.Reason, tc.wantQueryReason)
			}
			if got.Ingest.State != tc.wantIngestState {
				t.Fatalf("Ingest.State = %q, want %q", got.Ingest.State, tc.wantIngestState)
			}
			if got.Ingest.Reason != tc.wantIngestReason {
				t.Fatalf("Ingest.Reason = %q, want %q", got.Ingest.Reason, tc.wantIngestReason)
			}
			if !reflect.DeepEqual(got.Upgrade, tc.wantUpgrade) {
				t.Fatalf("Upgrade = %+v, want %+v", got.Upgrade, tc.wantUpgrade)
			}
		})
	}
}

// TestAggregate_UpgradeProgressOnlyWhenUpgrading pins the "Progress
// appears in output iff upgrading" acceptance: two calls, healthy vs.
// upgrading, only the second exposes UpgradeProgress on Status.
func TestAggregate_UpgradeProgressOnlyWhenUpgrading(t *testing.T) {
	t.Parallel()

	healthy := availability.Aggregate(upResult(), upResult(), upResult(), upResult(), noUpgrade())
	if healthy.Upgrade != nil {
		t.Fatalf("healthy status: Upgrade should be nil, got %+v", healthy.Upgrade)
	}

	upgrading := availability.Aggregate(upResult(), upResult(), upResult(), upResult(), upgradeInProgress(2, 8))
	if upgrading.Upgrade == nil {
		t.Fatal("upgrading status: Upgrade should be populated")
	}
	if !upgrading.Upgrade.InProgress || upgrading.Upgrade.Done != 2 || upgrading.Upgrade.Total != 8 {
		t.Fatalf("upgrading status: Upgrade = %+v, want in_progress done=2 total=8", upgrading.Upgrade)
	}
}

// TestAggregate_UpgradeErrorTreatedAsAbsent proves the conservative
// Fallback: an upgrade probe error must NOT force the upgrade
// refusal branch. The aggregator falls through to the other signals.
func TestAggregate_UpgradeErrorTreatedAsAbsent(t *testing.T) {
	t.Parallel()

	up := availability.UpgradeProbeResult{Err: errSentinel("upgrade probe: timeout")}
	got := availability.Aggregate(upResult(), upResult(), upResult(), upResult(), up)
	if got.Query.State != availability.StateOperational {
		t.Fatalf("upgrade err w/ everything else healthy: query state = %q, want operational", got.Query.State)
	}
	if got.Ingest.State != availability.StateOperational {
		t.Fatalf("upgrade err w/ everything else healthy: ingest state = %q, want operational", got.Ingest.State)
	}
	if got.Upgrade != nil {
		t.Fatalf("upgrade err: Upgrade should be nil, got %+v", got.Upgrade)
	}
}

// TestAggregate_UpgradeReasonUsesFormatterWithProgress ensures reason
// text goes through FormatUpgradeReason so the "X of Y" progress
// fragment is present when Total > 0 and byte-identical across the two
// paths.
func TestAggregate_UpgradeReasonUsesFormatterWithProgress(t *testing.T) {
	t.Parallel()

	got := availability.Aggregate(upResult(), upResult(), upResult(), upResult(), upgradeInProgress(17, 42))
	want := availability.FormatUpgradeReason(availability.UpgradeProgress{InProgress: true, Done: 17, Total: 42})
	if got.Query.Reason != want {
		t.Fatalf("query reason = %q, want %q", got.Query.Reason, want)
	}
	if got.Ingest.Reason != want {
		t.Fatalf("ingest reason = %q, want %q", got.Ingest.Reason, want)
	}
	if !strings.Contains(want, availability.ReasonUpgradeInProgress) {
		t.Fatalf("formatted reason %q must contain %q", want, availability.ReasonUpgradeInProgress)
	}
	if !strings.Contains(want, "17") || !strings.Contains(want, "42") {
		t.Fatalf("formatted reason %q must include progress counters 17/42", want)
	}
}

// TestQueryRefusalReason_ProjectsQueryPath pins the helper: refuse iff
// query state is not operational, reason mirrors verbatim.
func TestQueryRefusalReason_ProjectsQueryPath(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name       string
		status     availability.Status
		wantRefuse bool
		wantReason string
	}{
		{
			name: "operational_no_refusal",
			status: availability.Status{
				Query:  availability.PathStatus{State: availability.StateOperational},
				Ingest: availability.PathStatus{State: availability.StateOperational},
			},
			wantRefuse: false,
			wantReason: "",
		},
		{
			name: "not_operational_reason_mirrored",
			status: availability.Status{
				Query:  availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonEmbedderDown},
				Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonEmbedderDown},
			},
			wantRefuse: true,
			wantReason: availability.ReasonEmbedderDown,
		},
		{
			name: "ingest_only_down_query_still_operational_no_refusal",
			status: availability.Status{
				Query:  availability.PathStatus{State: availability.StateOperational},
				Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonChunkerDown},
			},
			wantRefuse: false,
			wantReason: "",
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			reason, refuse := availability.QueryRefusalReason(tc.status)
			if refuse != tc.wantRefuse {
				t.Fatalf("refuse = %v, want %v", refuse, tc.wantRefuse)
			}
			if reason != tc.wantReason {
				t.Fatalf("reason = %q, want %q", reason, tc.wantReason)
			}
		})
	}
}

// TestAggregate_EmbedderOnlyOutage pins the embedder-only fact across
// every outage combination: true for the plain and the probe-timeout
// embedder reason (with an ingest-only outage on top too), false when
// everything is up, when only an ingest dependency is down, and whenever
// the database or an upgrade decides, even with the embedder down. Each
// row also pins the aggregated states and reasons, which the fact never
// changes.
func TestAggregate_EmbedderOnlyOutage(t *testing.T) {
	t.Parallel()
	embedderTimeout := availability.FormatTimeoutReason(availability.ReasonEmbedderDown, availability.DefaultProbeTimeout)
	upgrade := availability.FormatUpgradeReason(availability.UpgradeProgress{InProgress: true, Done: 2, Total: 9})
	down := func(reason string) availability.PathStatus {
		return availability.PathStatus{State: availability.StateNotOperational, Reason: reason}
	}
	up := availability.PathStatus{State: availability.StateOperational}

	cases := []struct {
		name                   string
		db, embedder           availability.ProbeResult
		chunker, ingestSource  availability.ProbeResult
		upgrade                availability.UpgradeProbeResult
		wantQuery, wantIngest  availability.PathStatus
		wantEmbedderOnlyOutage bool
	}{
		{"all_up", upResult(), upResult(), upResult(), upResult(), noUpgrade(), up, up, false},
		{"embedder_down", upResult(), downResult(availability.ReasonEmbedderDown), upResult(), upResult(), noUpgrade(),
			down(availability.ReasonEmbedderDown), down(availability.ReasonEmbedderDown), true},
		{"embedder_probe_timeout", upResult(), downResult(embedderTimeout), upResult(), upResult(), noUpgrade(),
			down(embedderTimeout), down(embedderTimeout), true},
		{"embedder_and_chunker_down", upResult(), downResult(availability.ReasonEmbedderDown), downResult(availability.ReasonChunkerDown), upResult(), noUpgrade(),
			down(availability.ReasonEmbedderDown), down(availability.ReasonEmbedderDown), true},
		{"embedder_down_and_no_ingest_source", upResult(), downResult(availability.ReasonEmbedderDown), upResult(), downResult(availability.ReasonNoIngestSource), noUpgrade(),
			down(availability.ReasonEmbedderDown), down(availability.ReasonEmbedderDown), true},
		{"chunker_down", upResult(), upResult(), downResult(availability.ReasonChunkerDown), upResult(), noUpgrade(),
			up, down(availability.ReasonChunkerDown), false},
		{"no_ingest_source", upResult(), upResult(), upResult(), downResult(availability.ReasonNoIngestSource), noUpgrade(),
			up, down(availability.ReasonNoIngestSource), false},
		{"db_down", downResult(availability.ReasonDatabaseUnavailable), upResult(), upResult(), upResult(), noUpgrade(),
			down(availability.ReasonDatabaseUnavailable), down(availability.ReasonDatabaseUnavailable), false},
		{"db_and_embedder_down", downResult(availability.ReasonDatabaseUnavailable), downResult(availability.ReasonEmbedderDown), upResult(), upResult(), noUpgrade(),
			down(availability.ReasonDatabaseUnavailable), down(availability.ReasonDatabaseUnavailable), false},
		{"upgrade", upResult(), upResult(), upResult(), upResult(), upgradeInProgress(2, 9),
			down(upgrade), down(upgrade), false},
		{"upgrade_and_embedder_down", upResult(), downResult(availability.ReasonEmbedderDown), upResult(), upResult(), upgradeInProgress(2, 9),
			down(upgrade), down(upgrade), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := availability.Aggregate(tc.db, tc.embedder, tc.chunker, tc.ingestSource, tc.upgrade)
			if got.EmbedderOnlyOutage != tc.wantEmbedderOnlyOutage {
				t.Errorf("EmbedderOnlyOutage = %v, want %v", got.EmbedderOnlyOutage, tc.wantEmbedderOnlyOutage)
			}
			if got.Query != tc.wantQuery || got.Ingest != tc.wantIngest {
				t.Errorf("paths {%+v, %+v}, want {%+v, %+v}", got.Query, got.Ingest, tc.wantQuery, tc.wantIngest)
			}
			// AggregateConnectors keeps the fact: a connector fault on top
			// changes neither it nor the query path.
			conn := availability.AggregateConnectors(got, connResult(unrecordedRec(instWork)))
			if conn.EmbedderOnlyOutage != tc.wantEmbedderOnlyOutage || conn.Query != tc.wantQuery {
				t.Errorf("after AggregateConnectors: EmbedderOnlyOutage %v and query %+v, want %v and %+v",
					conn.EmbedderOnlyOutage, conn.Query, tc.wantEmbedderOnlyOutage, tc.wantQuery)
			}
		})
	}
}

// TestQueryVerdictOf_ProjectsQueryPathAndFact pins the core gate's
// projection: an operational path keeps only the off fact; a down path
// also keeps its refusal reason and embedder-only fact. Every row
// also pins that QueryRefusalReason returns the same reason and refusal.
func TestQueryVerdictOf_ProjectsQueryPathAndFact(t *testing.T) {
	t.Parallel()
	embedderTimeout := availability.FormatTimeoutReason(availability.ReasonEmbedderDown, availability.DefaultProbeTimeout)
	cases := []struct {
		name   string
		status availability.Status
		want   availability.QueryVerdict
	}{
		{"all_up_zero_verdict", healthyStatus(), availability.QueryVerdict{}},
		{"off_operational_keeps_fact",
			availability.Aggregate(upResult(), downResult(availability.ReasonEmbedderDown), downResult(availability.ReasonChunkerDown), upResult(), noUpgrade(), true),
			availability.QueryVerdict{SemanticSearchOff: true}},
		{"off_database_refusal_keeps_fact",
			availability.Aggregate(downResult(availability.ReasonDatabaseUnavailable), upResult(), upResult(), upResult(), noUpgrade(), true),
			availability.QueryVerdict{Reason: availability.ReasonDatabaseUnavailable, Refuse: true, SemanticSearchOff: true}},
		{"off_upgrade_refusal_keeps_fact",
			availability.Aggregate(downResult(availability.ReasonDatabaseUnavailable), upResult(), upResult(), upResult(), upgradeInProgress(0, 0), true),
			availability.QueryVerdict{Reason: availability.ReasonUpgradeInProgress, Refuse: true, SemanticSearchOff: true}},
		{"ingest_only_down_zero_verdict",
			availability.Aggregate(upResult(), upResult(), downResult(availability.ReasonChunkerDown), upResult(), noUpgrade()),
			availability.QueryVerdict{}},
		{"embedder_down_refuses_with_fact",
			availability.Aggregate(upResult(), downResult(availability.ReasonEmbedderDown), upResult(), upResult(), noUpgrade()),
			availability.QueryVerdict{Reason: availability.ReasonEmbedderDown, Refuse: true, EmbedderOnlyOutage: true}},
		{"embedder_timeout_refuses_with_fact",
			availability.Aggregate(upResult(), downResult(embedderTimeout), upResult(), upResult(), noUpgrade()),
			availability.QueryVerdict{Reason: embedderTimeout, Refuse: true, EmbedderOnlyOutage: true}},
		{"db_and_embedder_down_refuses_without_fact",
			availability.Aggregate(downResult(availability.ReasonDatabaseUnavailable), downResult(availability.ReasonEmbedderDown), upResult(), upResult(), noUpgrade()),
			availability.QueryVerdict{Reason: availability.ReasonDatabaseUnavailable, Refuse: true}},
		{"upgrade_and_embedder_down_refuses_without_fact",
			availability.Aggregate(upResult(), downResult(availability.ReasonEmbedderDown), upResult(), upResult(), upgradeInProgress(0, 0)),
			availability.QueryVerdict{Reason: availability.ReasonUpgradeInProgress, Refuse: true}},
		{"embedder_reason_without_fact_refuses_without_fact",
			availability.Status{
				Query:  availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonEmbedderDown},
				Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonEmbedderDown},
			},
			availability.QueryVerdict{Reason: availability.ReasonEmbedderDown, Refuse: true}},
		{"fact_on_operational_query_path_ignored",
			availability.Status{
				Query:              availability.PathStatus{State: availability.StateOperational},
				Ingest:             availability.PathStatus{State: availability.StateOperational},
				EmbedderOnlyOutage: true,
			},
			availability.QueryVerdict{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := availability.QueryVerdictOf(tc.status)
			if got != tc.want {
				t.Fatalf("QueryVerdictOf = %+v, want %+v", got, tc.want)
			}
			reason, refuse := availability.QueryRefusalReason(tc.status)
			if reason != got.Reason || refuse != got.Refuse {
				t.Fatalf("QueryRefusalReason = (%q, %v), want QueryVerdictOf's (%q, %v)", reason, refuse, got.Reason, got.Refuse)
			}
		})
	}
}

// errSentinel is a tiny local error type so upgrade-error tests can
// construct a probe-level failure without importing errors just to
// build a canned message.
type errSentinel string

func (e errSentinel) Error() string { return string(e) }

// -----------------------------------------------------------------------
// AggregateConnectors
// -----------------------------------------------------------------------

// connNow is the fixed probe-clock time every connector row is judged
// against.
var connNow = time.Date(2026, 3, 4, 12, 0, 0, 0, time.UTC)

// Instance names, in name order.
const (
	instHome    = testkit.ConnectorsInstanceHome
	instWork    = testkit.ConnectorsInstanceWork
	instRenamed = testkit.ConnectorsInstanceRenamed
)

// Error-class states, as the cycle runner records them.
var (
	stateAuth                    = string(ingest.ClassAuth)
	stateMalformedSource         = string(ingest.ClassMalformedSource)
	stateRateLimited             = string(ingest.ClassRateLimited)
	stateConversationUnavailable = string(ingest.ClassConversationUnavailable)
)

// healthyStatus is Aggregate's verdict with every existing condition
// clear.
func healthyStatus() availability.Status {
	return availability.Aggregate(upResult(), upResult(), upResult(), upResult(), noUpgrade())
}

// connRec is a recorded instance whose last successful cycle ended ago
// before connNow; a negative ago means no cycle ever succeeded. Credentials
// are the configured list joined to recorded reports; nil means no Credentials.
func connRec(name, state string, ago time.Duration, credentials ...availability.ConnectorCredentialStatus) availability.ConnectorHealthRecord {
	rec := availability.ConnectorHealthRecord{Name: name, Recorded: true, State: state}
	if credentials != nil {
		rec.Credentials = &credentials
	}
	if ago >= 0 {
		rec.LastSuccessfulCycleAt = connNow.Add(-ago)
	}
	return rec
}

// neverSucceeded marks connRec's ago as "no successful cycle recorded".
const neverSucceeded = -1

// unrecordedRec is an enabled instance with no recorded health.
func unrecordedRec(name string) availability.ConnectorHealthRecord {
	return availability.ConnectorHealthRecord{Name: name}
}

// connResult is a successful probe outcome over records at connNow.
func connResult(records ...availability.ConnectorHealthRecord) availability.ConnectorProbeResult {
	return availability.ConnectorProbeResult{Records: records, Now: connNow}
}

// operational / notOperational are the expected ingest verdicts.
var operational = availability.PathStatus{State: availability.StateOperational}

func notOperational(reason string) availability.PathStatus {
	return availability.PathStatus{State: availability.StateNotOperational, Reason: reason}
}

// TestAggregateConnectors_HealthMatrix walks the connector rules with
// every existing condition clear: only the connector records decide
// the ingest path, and the query path stays operational throughout.
func TestAggregateConnectors_HealthMatrix(t *testing.T) {
	t.Parallel()
	stale := availability.ConnectorStaleAfter
	failed := availability.ConnectorCredentialStatus{Key: testkit.SecretsTokenKey, State: string(ingest.CredentialStateMalformedSource)}
	failedPeer := availability.ConnectorCredentialStatus{Key: testkit.SecretsTokenKeyOther, State: string(ingest.CredentialStateSourceUnavailable)}
	duplicate := availability.ConnectorCredentialStatus{Key: testkit.SecretsTokenKeyOther, State: string(ingest.CredentialStateDuplicate), DuplicateOf: failed.Key}
	unrecorded := availability.ConnectorCredentialStatus{Key: testkit.SecretsTokenKeyOther}
	ok := availability.ConnectorCredentialStatus{Key: testkit.SecretsTokenKeyOther, State: string(ingest.CredentialStateOK)}
	cases := []struct {
		name       string
		records    []availability.ConnectorHealthRecord
		wantIngest availability.PathStatus
	}{
		{"healthy_instance", []availability.ConnectorHealthRecord{connRec(instWork, availability.ConnectorStateOK, time.Minute)}, operational},
		{"recent_degraded_with_partial_failure_is_operational", []availability.ConnectorHealthRecord{connRec(instWork, availability.ConnectorStateDegraded, time.Minute, failed, ok)}, operational},
		{"all_credentials_failing_inside_window", []availability.ConnectorHealthRecord{connRec(instWork, stateMalformedSource, time.Minute, failed, failedPeer)},
			notOperational(availability.FormatConnectorAllCredentialsFailingReason(instWork, stateMalformedSource))},
		{"failing_credential_with_duplicate_peer", []availability.ConnectorHealthRecord{connRec(instWork, stateMalformedSource, time.Minute, failed, duplicate)},
			notOperational(availability.FormatConnectorAllCredentialsFailingReason(instWork, stateMalformedSource))},
		{"unrecorded_credential_blocks_total_failure", []availability.ConnectorHealthRecord{connRec(instWork, stateMalformedSource, time.Minute, unrecorded, failed)}, operational},
		{"only_duplicates_are_not_a_failure", []availability.ConnectorHealthRecord{connRec(instWork, stateMalformedSource, time.Minute, duplicate)}, operational},
		{"empty_credential_list_is_not_a_failure", []availability.ConnectorHealthRecord{connRec(instWork, stateMalformedSource, time.Minute, []availability.ConnectorCredentialStatus{}...)}, operational},
		{"all_credentials_failing_precedes_staleness", []availability.ConnectorHealthRecord{connRec(instWork, stateMalformedSource, stale+time.Second, failed)},
			notOperational(availability.FormatConnectorAllCredentialsFailingReason(instWork, stateMalformedSource))},
		{"stale_degraded_is_not_operational", []availability.ConnectorHealthRecord{connRec(instWork, availability.ConnectorStateDegraded, stale+time.Second)},
			notOperational(availability.FormatConnectorStaleReason(instWork, availability.ConnectorStateDegraded))},
		{"degraded_peer_does_not_hide_auth", []availability.ConnectorHealthRecord{
			connRec(instHome, availability.ConnectorStateDegraded, time.Minute), connRec(instWork, stateAuth, time.Minute)},
			notOperational(availability.FormatConnectorAuthReason(instWork))},
		{"stale_degraded_precedes_later_auth", []availability.ConnectorHealthRecord{
			connRec(instHome, availability.ConnectorStateDegraded, stale+time.Second), connRec(instWork, stateAuth, time.Minute)},
			notOperational(availability.FormatConnectorStaleReason(instHome, availability.ConnectorStateDegraded))},
		{"last_success_exactly_5m_ago_is_within", []availability.ConnectorHealthRecord{connRec(instWork, availability.ConnectorStateOK, stale)}, operational},
		{"last_success_just_inside_5m", []availability.ConnectorHealthRecord{connRec(instWork, availability.ConnectorStateOK, stale-time.Second)}, operational},
		{"last_success_just_outside_5m",
			[]availability.ConnectorHealthRecord{connRec(instWork, availability.ConnectorStateOK, stale+time.Second)},
			notOperational(availability.FormatConnectorStaleReason(instWork, availability.ConnectorStateOK))},
		{"last_success_after_now_clock_skew_is_within",
			[]availability.ConnectorHealthRecord{{Name: instWork, Recorded: true, State: availability.ConnectorStateOK, LastSuccessfulCycleAt: connNow.Add(time.Second)}},
			operational},
		{"enabled_with_no_recorded_health_no_grace",
			[]availability.ConnectorHealthRecord{unrecordedRec(instWork)},
			notOperational(availability.FormatConnectorStaleReason(instWork, ""))},
		{"credential_free_recorded_but_never_succeeded",
			[]availability.ConnectorHealthRecord{connRec(instWork, stateMalformedSource, neverSucceeded)},
			notOperational(availability.FormatConnectorStaleReason(instWork, stateMalformedSource))},
		{"auth_error_despite_recent_success",
			[]availability.ConnectorHealthRecord{connRec(instWork, stateAuth, time.Minute)},
			notOperational(availability.FormatConnectorAuthReason(instWork))},
		{"auth_precedes_all_credentials_failing_and_staleness",
			[]availability.ConnectorHealthRecord{connRec(instWork, stateAuth, stale+time.Hour, failed, duplicate)},
			notOperational(availability.FormatConnectorAuthReason(instWork))},
		{"credential_free_malformed_source_inside_window_stays_operational", []availability.ConnectorHealthRecord{connRec(instWork, stateMalformedSource, time.Minute)}, operational},
		{"rate_limited_inside_window_stays_operational", []availability.ConnectorHealthRecord{connRec(instWork, stateRateLimited, time.Minute)}, operational},
		{"backfilling_inside_window_stays_operational", []availability.ConnectorHealthRecord{connRec(instWork, availability.ConnectorStateBackfilling, stale)}, operational},
		{"backfilling_outside_window_is_stale",
			[]availability.ConnectorHealthRecord{connRec(instWork, availability.ConnectorStateBackfilling, stale+time.Second)},
			notOperational(availability.FormatConnectorStaleReason(instWork, availability.ConnectorStateBackfilling))},
		{"two_instances_only_the_second_fails",
			[]availability.ConnectorHealthRecord{
				connRec(instHome, availability.ConnectorStateOK, time.Minute),
				connRec(instWork, stateAuth, time.Minute),
			},
			notOperational(availability.FormatConnectorAuthReason(instWork))},
		{"two_instances_only_the_first_fails",
			[]availability.ConnectorHealthRecord{
				connRec(instHome, availability.ConnectorStateOK, stale+time.Second),
				connRec(instWork, availability.ConnectorStateOK, time.Minute),
			},
			notOperational(availability.FormatConnectorStaleReason(instHome, availability.ConnectorStateOK))},
		{"two_failing_instances_first_by_name_wins_over_a_later_auth",
			[]availability.ConnectorHealthRecord{
				unrecordedRec(instHome),
				connRec(instWork, stateAuth, time.Minute),
			},
			notOperational(availability.FormatConnectorStaleReason(instHome, ""))},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := availability.AggregateConnectors(healthyStatus(), connResult(tc.records...))
			if got.Ingest != tc.wantIngest {
				t.Fatalf("Ingest = %+v, want %+v", got.Ingest, tc.wantIngest)
			}
			if got.Query != operational {
				t.Fatalf("Query = %+v, want operational: the connector rules never touch the query path", got.Query)
			}
			if reason, refuse := availability.IngestRefusalReason(got); refuse || reason != "" {
				t.Fatalf("IngestRefusalReason = (%q, %t), want no refusal for connector health", reason, refuse)
			}
			if len(got.Connectors) != len(tc.records) {
				t.Fatalf("Connectors has %d entries, want one per record (%d)", len(got.Connectors), len(tc.records))
			}
		})
	}
}

// A later report that is neither failing nor duplicate ends the outage, even
// while its peer still fails and the last successful cycle is unchanged.
func TestAggregateConnectors_ReplacementReportsEndTotalFailure(t *testing.T) {
	t.Parallel()
	credentials := []availability.ConnectorCredentialStatus{
		{Key: testkit.SecretsTokenKey, State: string(ingest.CredentialStateSourceUnavailable)},
		{Key: testkit.SecretsTokenKeyOther, State: string(ingest.CredentialStateInternal)},
	}
	rec := connRec(instWork, stateConversationUnavailable, time.Minute, credentials...)
	for _, step := range []struct {
		state ingest.CredentialState
		want  availability.PathStatus
	}{
		{ingest.CredentialStateInternal, notOperational(availability.FormatConnectorAllCredentialsFailingReason(instWork, rec.State))},
		{ingest.CredentialStateRateLimited, operational},
	} {
		credentials[1].State = string(step.state)
		got := availability.AggregateConnectors(healthyStatus(), connResult(rec))
		if got.Ingest != step.want || got.Query != operational {
			t.Fatalf("replacement state %s: Ingest = %+v, Query = %+v; want %+v, %+v", step.state, got.Ingest, got.Query, step.want, operational)
		}
	}
}

// Purge metadata survives missing health, never changes availability, and is
// copied deeply so consumers cannot mutate a source retained for another read.
func TestAggregateConnectors_CutoverPurge(t *testing.T) {
	t.Parallel()
	for _, purge := range []availability.ConnectorCutoverPurgeStatus{
		{State: testkit.CutoverPurgeStatePending},
		{State: testkit.CutoverPurgeStatePending, Note: "would delete all 3 stored conversations; check the Readers' workspace"},
		{State: testkit.CutoverPurgeStateRunning, Conversations: new(int64(3))},
		{State: testkit.CutoverPurgeStateDone, Conversations: new(int64(3)), CompletedAt: new(connNow)},
		{State: testkit.CutoverPurgeStateDone, Conversations: new(int64(0)), CompletedAt: new(connNow)},
	} {
		for _, recorded := range []bool{false, true} {
			rec := unrecordedRec(instWork)
			if recorded {
				rec = connRec(instWork, availability.ConnectorStateOK, time.Minute)
			}
			baseline := availability.AggregateConnectors(healthyStatus(), connResult(rec))
			rec.CutoverPurge = &purge
			got := availability.AggregateConnectors(healthyStatus(), connResult(rec))
			if got.Query != baseline.Query || got.Ingest != baseline.Ingest {
				t.Fatalf("%s recorded=%t: purge changed availability: %+v", purge.State, recorded, got)
			}
			mapped := got.Connectors[0].CutoverPurge
			if !reflect.DeepEqual(mapped, &purge) {
				t.Fatalf("%s recorded=%t: mapped purge = %+v, want %+v", purge.State, recorded, mapped, purge)
			}
			// A consumer may retain or mutate its result. It must not change
			// the source record, including the two optional scalar pointers.
			mapped.State, mapped.Note = "changed", "changed"
			if mapped.Conversations != nil {
				*mapped.Conversations = 99
			}
			if mapped.CompletedAt != nil {
				*mapped.CompletedAt = connNow.Add(time.Hour)
			}
			again := availability.AggregateConnectors(healthyStatus(), connResult(rec)).Connectors[0].CutoverPurge
			if again.State == "changed" || again.Note == "changed" || (again.Conversations != nil && *again.Conversations == 99) || (again.CompletedAt != nil && !again.CompletedAt.Equal(connNow)) {
				t.Fatalf("%s recorded=%t: aggregate mutated retained source: %+v", purge.State, recorded, again)
			}
		}
	}
}

// TestAggregateConnectors_ExistingConditionsKeepTheirReasons pins the
// precedence: with a connector fault on top, each existing condition
// (the database, the embedder, the chunker, an upgrade, no ingest
// source) keeps its own reason on both paths, and the health block is
// still attached. A healthy connector set leaves the no-ingest-source
// reason in place too: the connector rules never replace it.
func TestAggregateConnectors_ExistingConditionsKeepTheirReasons(t *testing.T) {
	t.Parallel()
	upgrade := availability.FormatUpgradeReason(availability.UpgradeProgress{InProgress: true, Done: 1, Total: 4})
	authFault := connRec(instWork, stateAuth, time.Minute)
	staleFault := unrecordedRec(instWork)
	credentialFault := connRec(instWork, stateMalformedSource, time.Minute,
		availability.ConnectorCredentialStatus{Key: testkit.SecretsTokenKey, State: string(ingest.CredentialStateMalformedSource)})
	healthy := connRec(instWork, availability.ConnectorStateOK, time.Minute)
	cases := []struct {
		name                  string
		base                  availability.Status
		record                availability.ConnectorHealthRecord
		wantQuery, wantIngest availability.PathStatus
	}{
		{"off_with_healthy_connector",
			availability.Aggregate(upResult(), downResult(availability.ReasonEmbedderDown), downResult(availability.ReasonChunkerDown), upResult(), noUpgrade(), true),
			healthy, operational, operational},
		{"off_with_auth",
			availability.Aggregate(upResult(), downResult(availability.ReasonEmbedderDown), downResult(availability.ReasonChunkerDown), upResult(), noUpgrade(), true),
			authFault, operational, notOperational(availability.FormatConnectorAuthReason(instWork))},
		{"off_with_all_credentials_failing",
			availability.Aggregate(upResult(), downResult(availability.ReasonEmbedderDown), downResult(availability.ReasonChunkerDown), upResult(), noUpgrade(), true),
			credentialFault, operational, notOperational(availability.FormatConnectorAllCredentialsFailingReason(instWork, stateMalformedSource))},
		{"off_with_stale",
			availability.Aggregate(upResult(), downResult(availability.ReasonEmbedderDown), downResult(availability.ReasonChunkerDown), upResult(), noUpgrade(), true),
			staleFault, operational, notOperational(availability.FormatConnectorStaleReason(instWork, ""))},
		{"off_no_ingest_source_with_auth",
			availability.Aggregate(upResult(), upResult(), upResult(), downResult(availability.ReasonNoIngestSource), noUpgrade(), true),
			authFault, operational, notOperational(availability.ReasonNoIngestSource)},
		{"database_down_with_auth",
			availability.Aggregate(downResult(availability.ReasonDatabaseUnavailable), upResult(), upResult(), upResult(), noUpgrade()),
			authFault, notOperational(availability.ReasonDatabaseUnavailable), notOperational(availability.ReasonDatabaseUnavailable)},
		{"embedder_down_with_stale",
			availability.Aggregate(upResult(), downResult(availability.ReasonEmbedderDown), upResult(), upResult(), noUpgrade()),
			staleFault, notOperational(availability.ReasonEmbedderDown), notOperational(availability.ReasonEmbedderDown)},
		{"chunker_down_with_auth",
			availability.Aggregate(upResult(), upResult(), downResult(availability.ReasonChunkerDown), upResult(), noUpgrade()),
			authFault, operational, notOperational(availability.ReasonChunkerDown)},
		{"upgrade_with_stale",
			availability.Aggregate(upResult(), upResult(), upResult(), upResult(), upgradeInProgress(1, 4)),
			staleFault, notOperational(upgrade), notOperational(upgrade)},
		{"no_ingest_source_with_auth",
			availability.Aggregate(upResult(), upResult(), upResult(), downResult(availability.ReasonNoIngestSource), noUpgrade()),
			authFault, operational, notOperational(availability.ReasonNoIngestSource)},
		{"no_ingest_source_with_stale",
			availability.Aggregate(upResult(), upResult(), upResult(), downResult(availability.ReasonNoIngestSource), noUpgrade()),
			staleFault, operational, notOperational(availability.ReasonNoIngestSource)},
		{"no_ingest_source_with_all_credentials_failing",
			availability.Aggregate(upResult(), upResult(), upResult(), downResult(availability.ReasonNoIngestSource), noUpgrade()),
			credentialFault, operational, notOperational(availability.ReasonNoIngestSource)},
		{"no_ingest_source_with_healthy_instances",
			availability.Aggregate(upResult(), upResult(), upResult(), downResult(availability.ReasonNoIngestSource), noUpgrade()),
			healthy, operational, notOperational(availability.ReasonNoIngestSource)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := availability.AggregateConnectors(tc.base, connResult(tc.record))
			if !reflect.DeepEqual(got.SemanticSearch, tc.base.SemanticSearch) || availability.QueryVerdictOf(got) != availability.QueryVerdictOf(tc.base) {
				t.Errorf("connector aggregation changed the off block or query verdict")
			}
			if got.Query != tc.wantQuery {
				t.Errorf("Query = %+v, want %+v", got.Query, tc.wantQuery)
			}
			if got.Ingest != tc.wantIngest {
				t.Errorf("Ingest = %+v, want %+v", got.Ingest, tc.wantIngest)
			}
			if !reflect.DeepEqual(got.Upgrade, tc.base.Upgrade) {
				t.Errorf("Upgrade = %+v, want it unchanged (%+v)", got.Upgrade, tc.base.Upgrade)
			}
			if len(got.Connectors) != 1 || got.Connectors[0].Name != instWork {
				t.Errorf("Connectors = %+v, want the one %q entry alongside the existing condition", got.Connectors, instWork)
			}
		})
	}
}

// TestAggregateConnectors_NoRecordsLeavesStatusUnchanged pins today's
// behaviour when there is no connector health to apply (open mode, a
// config problem, or no enabled instance): the Status Aggregate made,
// no-ingest-source reason included, comes back unchanged, with no block.
func TestAggregateConnectors_NoRecordsLeavesStatusUnchanged(t *testing.T) {
	t.Parallel()
	bases := map[string]availability.Status{
		"healthy":          healthyStatus(),
		"no_ingest_source": availability.Aggregate(upResult(), upResult(), upResult(), downResult(availability.ReasonNoIngestSource), noUpgrade()),
		"upgrade":          availability.Aggregate(upResult(), upResult(), upResult(), upResult(), upgradeInProgress(2, 3)),
	}
	results := map[string]availability.ConnectorProbeResult{
		"zero_result":   {},
		"empty_records": {Records: []availability.ConnectorHealthRecord{}, Now: connNow},
	}
	for bname, base := range bases {
		for rname, res := range results {
			t.Run(bname+"/"+rname, func(t *testing.T) {
				t.Parallel()
				got := availability.AggregateConnectors(base, res)
				if !reflect.DeepEqual(got, base) {
					t.Fatalf("AggregateConnectors changed the status:\n got %+v\nwant %+v", got, base)
				}
				if got.Connectors != nil {
					t.Fatalf("Connectors = %+v, want nil (block omitted)", got.Connectors)
				}
			})
		}
	}
}

// TestAggregateConnectors_HealthUnavailable pins a failed health read:
// the block is left out and the ingest path reads not operational with
// ReasonConnectorHealthUnavailable, unless an existing condition
// already holds, whose reason then stays. The query path is untouched.
func TestAggregateConnectors_HealthUnavailable(t *testing.T) {
	t.Parallel()
	failed := availability.ConnectorProbeResult{Now: connNow, Err: errSentinel("connector health probe: timeout")}

	got := availability.AggregateConnectors(healthyStatus(), failed)
	if want := notOperational(availability.ReasonConnectorHealthUnavailable); got.Ingest != want {
		t.Errorf("healthy base: Ingest = %+v, want %+v", got.Ingest, want)
	}
	if got.Query != operational {
		t.Errorf("healthy base: Query = %+v, want operational", got.Query)
	}
	if got.Connectors != nil {
		t.Errorf("healthy base: Connectors = %+v, want nil (block omitted)", got.Connectors)
	}

	chunkerDown := availability.Aggregate(upResult(), upResult(), downResult(availability.ReasonChunkerDown), upResult(), noUpgrade())
	got = availability.AggregateConnectors(chunkerDown, failed)
	if want := notOperational(availability.ReasonChunkerDown); got.Ingest != want {
		t.Errorf("chunker down: Ingest = %+v, want %+v (existing reason kept)", got.Ingest, want)
	}

	noSource := availability.Aggregate(upResult(), upResult(), upResult(), downResult(availability.ReasonNoIngestSource), noUpgrade())
	got = availability.AggregateConnectors(noSource, failed)
	if want := notOperational(availability.ReasonNoIngestSource); got.Ingest != want {
		t.Errorf("no ingest source: Ingest = %+v, want %+v (existing reason kept)", got.Ingest, want)
	}
}

// TestAggregateConnectors_BlockEntries pins the health block's content:
// one entry per record in record order; an unrecorded instance is its
// name alone; the line shows only for malformed_source; the last
// successful cycle is converted to UTC and absent when none succeeded.
func TestAggregateConnectors_BlockEntries(t *testing.T) {
	t.Parallel()
	east := time.FixedZone("east", 5*60*60)
	lastOK := connNow.Add(-time.Minute)

	malformed := connRec(instHome, stateMalformedSource, neverSucceeded)
	malformed.Line = 12
	limited := connRec(instWork, stateRateLimited, 0)
	limited.LastSuccessfulCycleAt = lastOK.In(east)
	limited.Line = 3 // not a malformed_source state: never shown
	records := []availability.ConnectorHealthRecord{malformed, limited, unrecordedRec(instRenamed)}

	got := availability.AggregateConnectors(healthyStatus(), connResult(records...))
	want := []availability.ConnectorStatus{
		{Name: instHome, State: stateMalformedSource, Line: 12},
		{Name: instWork, State: stateRateLimited, LastSuccessfulCycleAt: &lastOK},
		{Name: instRenamed},
	}
	if !reflect.DeepEqual(got.Connectors, want) {
		t.Fatalf("Connectors =\n %+v\nwant\n %+v", got.Connectors, want)
	}
	if loc := got.Connectors[1].LastSuccessfulCycleAt.Location(); loc != time.UTC {
		t.Errorf("LastSuccessfulCycleAt location = %v, want UTC", loc)
	}
}

// TestAggregateConnectors_RateLimitThreadWindowsAndRequestCounts pins
// the request-accounting fields of the block: the
// rate-limited flag as recorded; the thread windows as Go durations, and
// none for a kind without them; both Credential slice levels copied, and
// an unrecorded key retaining an empty count list. Windows and counts do not depend on recorded
// health. The flag alone never makes the ingest path not operational.
func TestAggregateConnectors_RateLimitThreadWindowsAndRequestCounts(t *testing.T) {
	t.Parallel()
	lastOK := connNow.Add(-time.Minute)
	counts := []availability.ConnectorRequestCount{
		{Method: "test.history", Last60Minutes: 40, BusiestMinute: 6},
		{Method: "test.members", Last60Minutes: 2, BusiestMinute: 1},
	}
	credentials := []availability.ConnectorCredentialStatus{
		{Key: testkit.SecretsTokenKeyOther, RequestCounts: counts},
		{Key: testkit.SecretsTokenKey, RequestCounts: []availability.ConnectorRequestCount{}},
	}
	expected := func() []availability.ConnectorCredentialStatus {
		return []availability.ConnectorCredentialStatus{
			{Key: testkit.SecretsTokenKeyOther, RequestCounts: slices.Clone(counts)},
			{Key: testkit.SecretsTokenKey, RequestCounts: []availability.ConnectorRequestCount{}},
		}
	}

	limited := connRec(instWork, stateRateLimited, time.Minute)
	limited.RateLimited = true
	limited.ThreadHorizon, limited.ThreadRereadWindow = 90*24*time.Hour, 30*24*time.Hour
	limited.Credentials = &credentials
	plain := connRec(instHome, availability.ConnectorStateOK, time.Minute)
	unrecorded := unrecordedRec(instRenamed)
	unrecorded.ThreadHorizon, unrecorded.ThreadRereadWindow = 2*time.Hour, 30*time.Minute
	unrecorded.Credentials = &credentials

	got := availability.AggregateConnectors(healthyStatus(), connResult(plain, limited, unrecorded))
	count, failing := 2, 0
	want := []availability.ConnectorStatus{
		{Name: instHome, State: availability.ConnectorStateOK, LastSuccessfulCycleAt: &lastOK},
		{Name: instWork, State: stateRateLimited, LastSuccessfulCycleAt: &lastOK, RateLimited: true,
			ThreadHorizon: "2160h0m0s", ThreadRereadWindow: "720h0m0s", Credentials: expected(), CredentialCount: &count, CredentialsFailing: &failing},
		{Name: instRenamed, ThreadHorizon: "2h0m0s", ThreadRereadWindow: "30m0s", Credentials: expected(), CredentialCount: &count, CredentialsFailing: &failing},
	}
	if !reflect.DeepEqual(got.Connectors, want) {
		t.Fatalf("Connectors =\n %+v\nwant\n %+v", got.Connectors, want)
	}
	next := availability.AggregateConnectors(healthyStatus(), connResult(plain, limited, unrecorded))
	// Mutating a returned snapshot must spare the input, its other instance,
	// and a separately returned snapshot, at both mutable slice levels.
	got.Connectors[1].Credentials[0].Key = "changed_key"
	got.Connectors[1].Credentials[0].RequestCounts[0].Last60Minutes = 999
	if !reflect.DeepEqual(credentials, want[1].Credentials) || !reflect.DeepEqual(got.Connectors[2], want[2]) || !reflect.DeepEqual(next.Connectors, want) {
		t.Fatal("a returned Credential list or request count aliases another record or snapshot")
	}
	credentials[0].Key = "changed_source_key"
	counts[0].BusiestMinute = 999
	if !reflect.DeepEqual(next.Connectors, want) {
		t.Fatalf("snapshot changed with source Credentials: %+v", next.Connectors)
	}

	// The flag on a recorded, fresh instance leaves the path operational.
	if got := availability.AggregateConnectors(healthyStatus(), connResult(limited)).Ingest; got != operational {
		t.Errorf("rate limited, fresh: Ingest = %+v, want operational", got)
	}
}

// TestAggregateConnectors_RescanWindowAndPeriod pins the rescan fields
// of the block: the configured rescan window and
// period as Go durations, recorded health or not, each mapped on its
// own, and neither for a record whose kind runs no rescan (zero).
func TestAggregateConnectors_RescanWindowAndPeriod(t *testing.T) {
	t.Parallel()
	lastOK := connNow.Add(-time.Minute)
	recorded := func(window, period time.Duration) availability.ConnectorHealthRecord {
		rec := connRec(instWork, availability.ConnectorStateOK, time.Minute)
		rec.RescanWindow, rec.RescanPeriod = window, period
		return rec
	}
	unrecorded := func(window, period time.Duration) availability.ConnectorHealthRecord {
		rec := unrecordedRec(instWork)
		rec.RescanWindow, rec.RescanPeriod = window, period
		return rec
	}
	ok := func(window, period string) availability.ConnectorStatus {
		return availability.ConnectorStatus{Name: instWork, State: availability.ConnectorStateOK, LastSuccessfulCycleAt: &lastOK,
			RescanWindow: window, RescanPeriod: period}
	}
	cases := []struct {
		name string
		rec  availability.ConnectorHealthRecord
		want availability.ConnectorStatus
	}{
		{"recorded, both set", recorded(7*24*time.Hour, 15*time.Minute), ok("168h0m0s", "15m0s")},
		{"unrecorded, both set", unrecorded(72*time.Hour, 10*time.Minute),
			availability.ConnectorStatus{Name: instWork, RescanWindow: "72h0m0s", RescanPeriod: "10m0s"}},
		{"window only", recorded(90*time.Second, 0), ok("1m30s", "")},
		{"period only", recorded(0, 30*time.Second), ok("", "30s")},
		{"no rescan: both omitted", recorded(0, 0), ok("", "")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := availability.AggregateConnectors(healthyStatus(), connResult(tc.rec))
			if want := []availability.ConnectorStatus{tc.want}; !reflect.DeepEqual(got.Connectors, want) {
				t.Fatalf("Connectors =\n %+v\nwant\n %+v", got.Connectors, want)
			}
		})
	}
}

// TestAggregateConnectors_ReasonNamesInstanceAndClass pins reason text: fixed text naming the instance and, when one is
// recorded, its state, never private Credential fields or a conversation,
// even when the instance's recorded class is conversation_unavailable.
func TestAggregateConnectors_ReasonNamesInstanceAndClass(t *testing.T) {
	t.Parallel()
	stale := availability.ConnectorStaleAfter + time.Second
	cases := []struct {
		name       string
		record     availability.ConnectorHealthRecord
		wantReason string
	}{
		{"auth", connRec(instWork, stateAuth, time.Minute), availability.FormatConnectorAuthReason(instWork)},
		{"stale_conversation_unavailable", connRec(instWork, stateConversationUnavailable, stale), availability.FormatConnectorStaleReason(instWork, stateConversationUnavailable)},
		{"stale_malformed_source", connRec(instWork, stateMalformedSource, stale), availability.FormatConnectorStaleReason(instWork, stateMalformedSource)},
		{"never_recorded", unrecordedRec(instWork), availability.FormatConnectorStaleReason(instWork, "")},
		{"all_credentials_failing", connRec(instWork, stateConversationUnavailable, time.Minute,
			availability.ConnectorCredentialStatus{Key: testkit.SecretsTokenKey, State: string(ingest.CredentialStateMissingScope), PosterID: testkit.ContractPosterID, NeededScope: "users:read"}),
			`connector instance "` + instWork + `": all credentials failing (state ` + stateConversationUnavailable + `)`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			reason := availability.AggregateConnectors(healthyStatus(), connResult(tc.record)).Ingest.Reason
			if reason != tc.wantReason {
				t.Errorf("reason = %q, want %q", reason, tc.wantReason)
			}
			for _, id := range testkit.AllJSONLIDLiterals {
				if strings.Contains(reason, id) {
					t.Errorf("reason %q carries conversation or poster ID %q", reason, id)
				}
			}
		})
	}
}
