package availability_test

// Tests: SR-8 aggregator matrix (t3.o7w.kh.r3.jo).
//
// The aggregator is the safety-critical junction of E14 — every
// surface (CLI /status, MCP recall_status, REST /status, and the
// query-refusal gate) serializes what this pure function computes. The
// tests here pin the complete SR-8 matrix table-driven, plus the D5
// precedence rules for multi-fault combinations, plus the
// QueryRefusalReason helper's projection.
//
// SR-10: reasons compare to the exported availability.* constants.

import (
	"reflect"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/availability"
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

// TestAggregate_SR8Matrix walks every row of the SR-8 matrix plus the
// D5 precedence combinations. Every case names the exact expected
// wire-facing PathStatus for both paths and, when relevant, the
// UpgradeProgress presence.
func TestAggregate_SR8Matrix(t *testing.T) {
	t.Parallel()

	upgradeReason5of10 := availability.FormatUpgradeReason(
		availability.UpgradeProgress{InProgress: true, Done: 5, Total: 10},
	)

	cases := []struct {
		name          string
		db, embedder  availability.ProbeResult
		chunker, tail availability.ProbeResult
		upgrade       availability.UpgradeProbeResult

		wantQueryState   availability.PathState
		wantIngestState  availability.PathState
		wantQueryReason  string
		wantIngestReason string
		wantUpgrade      *availability.UpgradeProgress
	}{
		// -------- SR-8 baseline rows --------
		{
			name:            "all_healthy_both_operational",
			db:              upResult(),
			embedder:        upResult(),
			chunker:         upResult(),
			tail:            upResult(),
			upgrade:         noUpgrade(),
			wantQueryState:  availability.StateOperational,
			wantIngestState: availability.StateOperational,
		},
		{
			name:             "embedder_down_both_down_with_embedder_reason",
			db:               upResult(),
			embedder:         downResult(availability.ReasonEmbedderDown),
			chunker:          upResult(),
			tail:             upResult(),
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
			tail:             upResult(),
			upgrade:          noUpgrade(),
			wantQueryState:   availability.StateOperational,
			wantIngestState:  availability.StateNotOperational,
			wantIngestReason: availability.ReasonChunkerDown,
		},
		{
			name:             "tail_down_query_up_ingest_down",
			db:               upResult(),
			embedder:         upResult(),
			chunker:          upResult(),
			tail:             downResult(availability.ReasonTailDown),
			upgrade:          noUpgrade(),
			wantQueryState:   availability.StateOperational,
			wantIngestState:  availability.StateNotOperational,
			wantIngestReason: availability.ReasonTailDown,
		},
		{
			name:             "db_down_both_down_with_database_reason",
			db:               downResult(availability.ReasonDatabaseUnavailable),
			embedder:         upResult(),
			chunker:          upResult(),
			tail:             upResult(),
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
			tail:             upResult(),
			upgrade:          upgradeInProgress(5, 10),
			wantQueryState:   availability.StateNotOperational,
			wantIngestState:  availability.StateNotOperational,
			wantQueryReason:  upgradeReason5of10,
			wantIngestReason: upgradeReason5of10,
			wantUpgrade:      &availability.UpgradeProgress{InProgress: true, Done: 5, Total: 10},
		},

		// -------- D5 precedence combinations --------
		{
			name:             "precedence_embedder_and_chunker_down_embedder_wins_both",
			db:               upResult(),
			embedder:         downResult(availability.ReasonEmbedderDown),
			chunker:          downResult(availability.ReasonChunkerDown),
			tail:             upResult(),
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
			tail:             upResult(),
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
			tail:             upResult(),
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
			tail:             upResult(),
			upgrade:          noUpgrade(),
			wantQueryState:   availability.StateNotOperational,
			wantIngestState:  availability.StateNotOperational,
			wantQueryReason:  availability.ReasonDatabaseUnavailable,
			wantIngestReason: availability.ReasonDatabaseUnavailable,
		},
		{
			name:             "precedence_chunker_and_tail_down_chunker_wins_ingest",
			db:               upResult(),
			embedder:         upResult(),
			chunker:          downResult(availability.ReasonChunkerDown),
			tail:             downResult(availability.ReasonTailDown),
			upgrade:          noUpgrade(),
			wantQueryState:   availability.StateOperational,
			wantIngestState:  availability.StateNotOperational,
			wantIngestReason: availability.ReasonChunkerDown,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := availability.Aggregate(tc.db, tc.embedder, tc.chunker, tc.tail, tc.upgrade)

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
// D5 fallback: an upgrade probe error must NOT force the upgrade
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

// errSentinel is a tiny local error type so upgrade-error tests can
// construct a probe-level failure without importing errors just to
// build a canned message.
type errSentinel string

func (e errSentinel) Error() string { return string(e) }
