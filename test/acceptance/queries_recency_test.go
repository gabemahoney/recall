package acceptance

// SR-5.3 no-op equality tier (ticket t3.o7w.8b.og.q5). Behavioral pins
// for the two documented no-op conditions on the recency-bias decay
// stage:
//
//   - Time-range filter (after, before, or both) present → decay stage
//     SKIPPED silently. Result slice — IDs, order, AND scores — must be
//     byte-identical to the parameter-omitted run at every position.
//   - Browse (no text) → decay stage never reaches; browse dispatches
//     to browseQuery which returns before the decay call site. Result
//     slice identical to the parameter-omitted run, timestamp-ordered.
//
// The acceptance predicate is EXACT equality via reflect.DeepEqual on
// the returned envelope slice. Approximate equality would mask a
// regression where the decay stage ran anyway with a factor near 1 —
// that is the exact bug this tier catches.
//
// SR-10.1: no corpus literals here — every fixture reference goes
// through testkit constants (TokenBeacon, TimestampRangeStart, ...)
// and the numeric half-life knob is a decay parameter, not a corpus
// literal (see the fusion_test.go / decay_test.go header pattern for
// the precedent on pure-math test knobs).

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit"
)

// noopHalfLifeDays is the positive half-life supplied to arm the decay
// stage on each no-op scenario. Value is deliberately non-trivial (3
// days is short enough that any decay math applied to a multi-week-old
// corpus would visibly attenuate scores), so a regression where the
// stage ran anyway with a "near-1" factor is caught rather than papered
// over.
const noopHalfLifeDays = 3.0

// pageSizeNoop is generous enough that every corpus subset the no-op
// scenarios query fits inside a single page. Multi-page walks would
// duplicate the equality assertion without adding coverage (each page's
// decay stage is armed identically) — one page is sufficient to pin
// the invariant. core.MaxK is the pipeline's own upper bound on k, so
// using it here reads as "as much of a page as the surface accepts".
const pageSizeNoop = core.MaxK

// parseCorpusTS parses one of testkit's RFC3339 timestamp constants.
// A parse failure is a build bug in testkit rather than a test-time
// condition, so tb.Fatalf covers it.
func parseCorpusTS(tb testing.TB, s string) time.Time {
	tb.Helper()
	ts, err := time.Parse(time.RFC3339, s)
	if err != nil {
		tb.Fatalf("parse testkit timestamp %q: %v", s, err)
	}
	return ts
}

// runQueryPage is the one-shot QueryPage call every scenario uses. Both
// the baseline (halfLifeDays=0) and the armed (halfLifeDays>0) call go
// through the same code path so a divergence can ONLY be attributed to
// the decay-stage gating.
func runQueryPage(t *testing.T, h *testkit.Handle, spec core.FilterSpec, mode coretype.RetrievalMode, text string, halfLifeDays float64) *core.Page {
	t.Helper()
	filter, err := core.NewFilter(spec)
	if err != nil {
		t.Fatalf("core.NewFilter: %v", err)
	}
	page, err := core.QueryPage(context.Background(), h.Store, core.PageRequest{
		Filter:       filter,
		K:            pageSizeNoop,
		KHasValue:    true,
		Text:         text,
		Mode:         mode,
		HalfLifeDays: halfLifeDays,
	}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("core.QueryPage: %v", err)
	}
	return page
}

// assertEnvelopesEqual pins IDs + order + scores identical. reflect
// DeepEqual on []coretype.Envelope compares every exported field
// (including Score, Timestamp, Constituents), so a decay stage that ran
// and multiplied every score by 2^(−age/halfLife) would surface as a
// mismatch at every position with a numeric diff — the diagnostic
// message names the first divergent envelope so a triager sees exactly
// which item drifted.
func assertEnvelopesEqual(t *testing.T, baseline, armed []coretype.Envelope, scenario string) {
	t.Helper()
	if len(baseline) != len(armed) {
		t.Fatalf("%s: len differs: baseline=%d armed=%d", scenario, len(baseline), len(armed))
	}
	if len(baseline) == 0 {
		t.Fatalf("%s: empty result — scenario setup produced no rows to compare (fixture regression)", scenario)
	}
	for i := range baseline {
		if !reflect.DeepEqual(baseline[i], armed[i]) {
			t.Errorf(
				"%s: envelope[%d] differs\n  baseline: id=%d score=%.17g ts=%s\n  armed:    id=%d score=%.17g ts=%s",
				scenario, i,
				baseline[i].Constituents[0].ItemID, baseline[i].Score, baseline[i].Timestamp,
				armed[i].Constituents[0].ItemID, armed[i].Score, armed[i].Timestamp,
			)
		}
	}
}

// TestAcceptance_Recency_TimeRangeNoOp pins the SR-5.3 no-op contract
// for the time-range branch: an after / before / both filter present
// alongside --half-life-days must silently skip the decay stage.
// Uses lexical mode + TokenBeacon (three hits across two channels)
// because lexical scores are non-zero and any decay math applied to
// them would visibly perturb the result — browse's zero scores would
// mask a score-mutation bug, so the time-range no-op is deliberately
// pinned on a ranked mode.
func TestAcceptance_Recency_TimeRangeNoOp(t *testing.T) {
	t.Parallel()
	h := testkit.Load(t)

	// The corpus timestamp range constants bracket every ingested item,
	// so an after / before / both filter using them selects the same
	// three-hit population TokenBeacon would return unfiltered — that
	// keeps the assertion focused on "decay skipped when time bound is
	// present", not on filter-vs-token interactions.
	afterAllStart := parseCorpusTS(t, testkit.TimestampRangeStart)
	beforeAllEnd := parseCorpusTS(t, testkit.TimestampRangeEnd)

	cases := []struct {
		name string
		spec core.FilterSpec
	}{
		{
			name: "after-only bound",
			spec: core.FilterSpec{After: afterAllStart},
		},
		{
			name: "before-only bound",
			spec: core.FilterSpec{Before: beforeAllEnd},
		},
		{
			name: "after and before bounds",
			spec: core.FilterSpec{After: afterAllStart, Before: beforeAllEnd},
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			baseline := runQueryPage(t, h, tc.spec,
				coretype.RetrievalModeLexical, testkit.TokenBeacon, 0)
			armed := runQueryPage(t, h, tc.spec,
				coretype.RetrievalModeLexical, testkit.TokenBeacon, noopHalfLifeDays)
			assertEnvelopesEqual(t, baseline.Results, armed.Results, tc.name)
		})
	}
}

// TestAcceptance_Recency_BrowseNoOp pins the SR-5.3 no-op contract for
// the browse branch: --half-life-days on a browse (no-text) query is
// silently ignored because browse never dispatches through the decay
// stage. Browse ordering is timestamp DESC + item-ID DESC per SR-5.4;
// the equality assertion pins that ordering (via envelope equality)
// alongside score-untouched (score=0 for browse envelopes, byte-
// identical across the two runs).
func TestAcceptance_Recency_BrowseNoOp(t *testing.T) {
	t.Parallel()
	h := testkit.Load(t)

	baseline := runQueryPage(t, h, core.FilterSpec{},
		coretype.RetrievalModeBrowse, "", 0)
	armed := runQueryPage(t, h, core.FilterSpec{},
		coretype.RetrievalModeBrowse, "", noopHalfLifeDays)
	assertEnvelopesEqual(t, baseline.Results, armed.Results, "browse no-op")

	// Cross-check the pinned browse ordering: timestamps must be
	// non-increasing along the delivered slice. If the decay stage
	// somehow ran and re-sorted the envelopes by score, this monotonic
	// check flips visibly (browse envelopes carry score=0, so a
	// decay-sort would reduce to the tiebreak alone and typically
	// scramble the timestamp order).
	for i := 1; i < len(armed.Results); i++ {
		if armed.Results[i].Timestamp.After(armed.Results[i-1].Timestamp) {
			t.Errorf("browse ordering broken at index %d: ts[%d]=%s > ts[%d]=%s (want non-increasing)",
				i, i, armed.Results[i].Timestamp, i-1, armed.Results[i-1].Timestamp)
		}
	}

	// The armed path must NOT surface any error / warning — the ONLY
	// signal an operator observes is the (identical) result slice.
	// QueryPage returns errors as the second return value; we already
	// t.Fatalf'd on that inside runQueryPage, so reaching this line
	// with `armed` populated already proves the "silent" clause.
	if armed.HasMore != baseline.HasMore || (armed.NextCursor == nil) != (baseline.NextCursor == nil) {
		t.Errorf("browse no-op: page shape diverged: baseline has_more=%v cursor_nil=%v; armed has_more=%v cursor_nil=%v",
			baseline.HasMore, baseline.NextCursor == nil,
			armed.HasMore, armed.NextCursor == nil)
	}
}
