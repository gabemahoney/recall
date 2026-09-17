package testkit

// SR-8 failure-matrix entry-schema tests (t3.o7w.yr.sc.wu).
//
// Coverage:
//   - Shipped fixtures under testdata/queries/failure_matrix/ all parse,
//     each carries a valid FaultMode + ExpectedStatusTriple, and the
//     expected reasons match the availability package's exported reason
//     constants exactly (via FaultModeReason). This is the mechanical
//     check the task-2 runner will lean on: if the ticked-off expected
//     status shape drifts from availability's canon, the entries fail
//     here before the runner ever runs.
//   - Every FaultMode in AllFaultModes has at least one shipped entry
//     (the four-row coverage requirement). SQLite-down is deliberately
//     excluded per the COVERAGE.md documented exception.
//   - Query-behavior contract: refusal entries pin
//     expected_query_error; success entries do not.
//   - Malformed-entry rejections via the fs.FS seam (unknown fault
//     mode, missing expected_status, mismatched reason vs pinned
//     constant, wrong query state for the fault row, wrong upgrade
//     presence, missing expected_query_error on a refusal row,
//     stray expected_status without fault, stray expected_query_error
//     without fault).

import (
	"fmt"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/availability"
)

// TestFailureMatrix_ShippedEntriesPinExpectedShapes is the load-and-audit
// pass over every shipped failure_matrix entry. Runs LoadQueries against
// the real embed, filters to the failure_matrix category, and asserts:
//
//   - Fault is one of AllFaultModes.
//   - ExpectedStatus is non-nil.
//   - Not-operational reasons contain the availability-pinned reason
//     constant for that Fault (matches the runner's substring rule).
//   - UpgradePresent flips ⇔ Fault == FaultModeUpgradeInProgress.
//   - Query-up rows (chunker/tail) have empty ExpectedQueryError and
//     a non-empty Expected.ItemIDs; query-down rows have non-empty
//     ExpectedQueryError and ordering=empty items.
func TestFailureMatrix_ShippedEntriesPinExpectedShapes(t *testing.T) {
	h := Load(t)
	entries := LoadQueriesInCategory(t, h, "failure_matrix")
	if len(entries) == 0 {
		t.Fatalf("no shipped failure_matrix entries — SR-8 row coverage requires 4")
	}

	seenFaults := map[FaultMode]int{}
	for _, e := range entries {
		e := e
		t.Run(e.Name, func(t *testing.T) {
			if e.Fault == "" {
				t.Fatalf("Fault empty — entry did not thread through validateFailureMatrixFields")
			}
			pinnedReason, ok := FaultModeReason(e.Fault)
			if !ok {
				t.Fatalf("Fault=%q is not one of AllFaultModes", e.Fault)
			}
			seenFaults[e.Fault]++

			if e.ExpectedStatus == nil {
				t.Fatalf("ExpectedStatus nil")
			}
			// Reason identity vs availability's exported constant.
			if e.ExpectedStatus.Query.State == StatusStateNotOperational &&
				!strings.Contains(e.ExpectedStatus.Query.Reason, pinnedReason) {
				t.Errorf("query.reason %q does not contain pinned availability reason %q",
					e.ExpectedStatus.Query.Reason, pinnedReason)
			}
			if e.ExpectedStatus.Ingest.State == StatusStateNotOperational &&
				!strings.Contains(e.ExpectedStatus.Ingest.Reason, pinnedReason) {
				t.Errorf("ingest.reason %q does not contain pinned availability reason %q",
					e.ExpectedStatus.Ingest.Reason, pinnedReason)
			}
			// Aggregator shape rules (SR-8 D5).
			if e.Fault.QueryPathStaysUp() {
				if e.ExpectedStatus.Query.State != StatusStateOperational {
					t.Errorf("query.state = %q; fault=%s is ingest-only (SR-8 D5), want %q",
						e.ExpectedStatus.Query.State, e.Fault, StatusStateOperational)
				}
				if e.ExpectedQueryError != "" {
					t.Errorf("ExpectedQueryError=%q; forbidden when query path stays up",
						e.ExpectedQueryError)
				}
				if len(e.Expected.ItemIDs) == 0 {
					t.Errorf("Expected.ItemIDs empty; query-up rows must pin a successful query")
				}
			} else {
				if e.ExpectedStatus.Query.State != StatusStateNotOperational {
					t.Errorf("query.state = %q; fault=%s takes query path down, want %q",
						e.ExpectedStatus.Query.State, e.Fault, StatusStateNotOperational)
				}
				if e.ExpectedQueryError == "" {
					t.Errorf("ExpectedQueryError empty; query-down rows must pin refusal reason")
				}
				if !strings.Contains(e.ExpectedQueryError, pinnedReason) {
					t.Errorf("ExpectedQueryError=%q missing pinned reason %q",
						e.ExpectedQueryError, pinnedReason)
				}
				if e.Expected.Ordering != OrderingEmpty {
					t.Errorf("Expected.Ordering = %q; want %q on refusal rows",
						e.Expected.Ordering, OrderingEmpty)
				}
			}
			wantUpgrade := e.Fault == FaultModeUpgradeInProgress
			if e.ExpectedStatus.UpgradePresent != wantUpgrade {
				t.Errorf("UpgradePresent=%v, want %v", e.ExpectedStatus.UpgradePresent, wantUpgrade)
			}
		})
	}

	// SR-8 four-row coverage: every non-SQLite FaultMode has at least
	// one shipped entry. SQLite-down stays unit-tier-only per the
	// COVERAGE.md documented exception (E14 amendment).
	for _, fm := range AllFaultModes {
		if seenFaults[fm] == 0 {
			t.Errorf("no shipped failure_matrix entry for fault=%s", fm)
		}
	}
}

// TestFaultModeReason_MatchesAvailabilityConstants pins the mapping
// between testkit's FaultMode enum and the availability package's
// exported reason constants. A reason-string rename in
// internal/availability/types.go must break here so the failure-matrix
// entries and the runner never silently drift out of sync with the
// SR-8 contract.
func TestFaultModeReason_MatchesAvailabilityConstants(t *testing.T) {
	cases := []struct {
		mode FaultMode
		want string
	}{
		{FaultModeEmbedderDown, availability.ReasonEmbedderDown},
		{FaultModeChunkerDown, availability.ReasonChunkerDown},
		{FaultModeTailDown, availability.ReasonTailDown},
		{FaultModeUpgradeInProgress, availability.ReasonUpgradeInProgress},
	}
	for _, tc := range cases {
		got, ok := FaultModeReason(tc.mode)
		if !ok {
			t.Errorf("FaultModeReason(%q) not found in map", tc.mode)
			continue
		}
		if got != tc.want {
			t.Errorf("FaultModeReason(%q) = %q; want %q", tc.mode, got, tc.want)
		}
	}
}

// TestFailureMatrix_MalformedRejections drives synthetic malformed
// entry files through the loader seam and asserts every rejection
// path names both the file and the offending field.
func TestFailureMatrix_MalformedRejections(t *testing.T) {
	h := Load(t)
	cases := []struct {
		name     string
		relPath  string
		body     string
		wantSubs []string
	}{
		{
			name:    "unknown fault mode",
			relPath: "failure_matrix/bad-unknown-fault.jsonl",
			body: `{"name":"bad-fault","fault":"cosmic_rays","mode":"browse",` +
				`"expected_status":{"query":{"state":"not_operational","reason":"x"},"ingest":{"state":"not_operational","reason":"x"}},` +
				`"expected_query_error":"x","expected":{"ordering":"empty","items":[]}}`,
			wantSubs: []string{"bad-fault", "fault", "cosmic_rays"},
		},
		{
			name:    "missing expected_status",
			relPath: "failure_matrix/bad-missing-status.jsonl",
			body: `{"name":"no-status","fault":"embedder_down","mode":"browse",` +
				`"expected_query_error":"embedding backend unavailable",` +
				`"expected":{"ordering":"empty","items":[]}}`,
			wantSubs: []string{"no-status", "expected_status", "required"},
		},
		{
			name:    "reason drift vs pinned constant",
			relPath: "failure_matrix/bad-reason-drift.jsonl",
			body: `{"name":"reason-drift","fault":"embedder_down","mode":"browse",` +
				`"expected_status":{"query":{"state":"not_operational","reason":"totally the wrong reason"},` +
				`"ingest":{"state":"not_operational","reason":"embedding backend unavailable"}},` +
				`"expected_query_error":"embedding backend unavailable","expected":{"ordering":"empty","items":[]}}`,
			wantSubs: []string{"reason-drift", "expected_status.query.reason"},
		},
		{
			name:    "wrong query state for ingest-only fault",
			relPath: "failure_matrix/bad-wrong-query-state.jsonl",
			body: fmt.Sprintf(
				`{"name":"wrong-q-state","fault":"chunker_down","mode":"lexical","text":%q,`+
					`"expected_status":{"query":{"state":"not_operational","reason":"chunking backend unavailable"},`+
					`"ingest":{"state":"not_operational","reason":"chunking backend unavailable"}},`+
					`"expected":{"ordering":"set","items":[%q]}}`,
				TokenSolo, ItemAlphaSoloToken),
			wantSubs: []string{"wrong-q-state", "expected_status.query.state", "chunker_down"},
		},
		{
			name:    "upgrade_present false with upgrade fault",
			relPath: "failure_matrix/bad-upgrade-flag-off.jsonl",
			body: `{"name":"upgrade-off","fault":"upgrade_in_progress","mode":"browse",` +
				`"expected_status":{"query":{"state":"not_operational","reason":"upgrade in progress"},` +
				`"ingest":{"state":"not_operational","reason":"upgrade in progress"}},` +
				`"expected_query_error":"upgrade in progress","expected":{"ordering":"empty","items":[]}}`,
			wantSubs: []string{"upgrade-off", "upgrade_present"},
		},
		{
			name:    "upgrade_present true with non-upgrade fault",
			relPath: "failure_matrix/bad-upgrade-flag-stray.jsonl",
			body: `{"name":"upgrade-stray","fault":"embedder_down","mode":"browse",` +
				`"expected_status":{"query":{"state":"not_operational","reason":"embedding backend unavailable"},` +
				`"ingest":{"state":"not_operational","reason":"embedding backend unavailable"},"upgrade_present":true},` +
				`"expected_query_error":"embedding backend unavailable","expected":{"ordering":"empty","items":[]}}`,
			wantSubs: []string{"upgrade-stray", "upgrade_present"},
		},
		{
			name:    "expected_query_error missing on refusal row",
			relPath: "failure_matrix/bad-missing-qerr.jsonl",
			body: `{"name":"no-qerr","fault":"embedder_down","mode":"browse",` +
				`"expected_status":{"query":{"state":"not_operational","reason":"embedding backend unavailable"},` +
				`"ingest":{"state":"not_operational","reason":"embedding backend unavailable"}},` +
				`"expected":{"ordering":"empty","items":[]}}`,
			wantSubs: []string{"no-qerr", "expected_query_error", "required"},
		},
		{
			name:    "expected_query_error present on success row",
			relPath: "failure_matrix/bad-stray-qerr.jsonl",
			body: fmt.Sprintf(
				`{"name":"stray-qerr","fault":"chunker_down","mode":"lexical","text":%q,`+
					`"expected_status":{"query":{"state":"operational"},`+
					`"ingest":{"state":"not_operational","reason":"chunking backend unavailable"}},`+
					`"expected_query_error":"chunking backend unavailable",`+
					`"expected":{"ordering":"set","items":[%q]}}`,
				TokenSolo, ItemAlphaSoloToken),
			wantSubs: []string{"stray-qerr", "expected_query_error", "forbidden"},
		},
		{
			name:    "reason non-empty on operational path",
			relPath: "failure_matrix/bad-op-with-reason.jsonl",
			body: fmt.Sprintf(
				`{"name":"op-with-reason","fault":"chunker_down","mode":"lexical","text":%q,`+
					`"expected_status":{"query":{"state":"operational","reason":"stray"},`+
					`"ingest":{"state":"not_operational","reason":"chunking backend unavailable"}},`+
					`"expected":{"ordering":"set","items":[%q]}}`,
				TokenSolo, ItemAlphaSoloToken),
			wantSubs: []string{"op-with-reason", "expected_status.query.reason"},
		},
		{
			name:    "expected_status without fault",
			relPath: "failure_matrix/bad-status-no-fault.jsonl",
			body: fmt.Sprintf(
				`{"name":"status-no-fault","mode":"lexical","text":%q,`+
					`"expected_status":{"query":{"state":"operational"},"ingest":{"state":"operational"}},`+
					`"expected":{"ordering":"set","items":[%q]}}`,
				TokenSolo, ItemAlphaSoloToken),
			wantSubs: []string{"status-no-fault", "expected_status"},
		},
		{
			name:    "expected_query_error without fault",
			relPath: "failure_matrix/bad-qerr-no-fault.jsonl",
			body: fmt.Sprintf(
				`{"name":"qerr-no-fault","mode":"lexical","text":%q,`+
					`"expected_query_error":"embedding backend unavailable",`+
					`"expected":{"ordering":"set","items":[%q]}}`,
				TokenSolo, ItemAlphaSoloToken),
			wantSubs: []string{"qerr-no-fault", "expected_query_error"},
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			_, err := loadOne(t, h, tc.relPath, tc.body)
			if err == nil {
				t.Fatalf("want load error, got nil")
			}
			msg := err.Error()
			if !strings.Contains(msg, tc.relPath) {
				t.Errorf("error %q does not name file %q", msg, tc.relPath)
			}
			for _, sub := range tc.wantSubs {
				if !strings.Contains(msg, sub) {
					t.Errorf("error %q missing substring %q", msg, sub)
				}
			}
		})
	}
}

// TestFaultMode_QueryPathStaysUp locks the mapping table used by both
// the loader (validateFailureMatrixFields) and the runner: chunker
// and tail are ingest-only signals, embedder and upgrade take the
// query path down.
func TestFaultMode_QueryPathStaysUp(t *testing.T) {
	cases := []struct {
		mode FaultMode
		want bool
	}{
		{FaultModeEmbedderDown, false},
		{FaultModeChunkerDown, true},
		{FaultModeTailDown, true},
		{FaultModeUpgradeInProgress, false},
	}
	for _, tc := range cases {
		if got := tc.mode.QueryPathStaysUp(); got != tc.want {
			t.Errorf("%s.QueryPathStaysUp() = %v; want %v", tc.mode, got, tc.want)
		}
	}
}
