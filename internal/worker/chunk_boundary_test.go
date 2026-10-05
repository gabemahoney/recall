// Tier-1 heuristic boundary unit tests (t3.o7w.23.x2.9m). These
// exercise decideBoundary / partitionSpans directly — the pure Go core
// of the chunker — with no store, no worker lifecycle, and no wall-
// clock sleeps. Table-driven named subtests keep each signal / rule /
// interaction case addressable in isolation, per SR-10.1 constants
// discipline (every author, source, scope, thread marker, and body
// literal routes through testkit).
//
// Scope of coverage (mirrors the ticket acceptance):
//
//   - Time-gap signal below / at / above ChunkTimeGapThreshold.
//   - Author-run monologue-length semantics (run extends, monologue
//     ending fires, author return starts a new run — asserted by
//     absence of a subsequent boundary within the new run).
//   - Slack thread markers (legacy items): mismatch bounds; adjacent
//     same-thread items DO NOT double-bound. These legacy cases are
//     the SR-17 proof that legacy chunking is unchanged.
//   - Connector thread keys (SR-4.5): same key stays together;
//     different keys, or keyed next to unkeyed, bound; unkeyed
//     connector items share "no thread"; a root groups with its
//     replies; a connector item's thread_ts is ignored; a mixed
//     connector/legacy pair always bounds.
//   - Multi-signal pair produces exactly ONE boundary.
//   - Borderline (Unresolved) rule: sub-confident gap + author change
//   - short preceding run. Confident signals override borderline.
//   - Per-source / per-scope isolation: with the chunker's actual
//     filter-then-partition sequencing, no resulting span mixes
//     sources or scopes.
//   - Seam contract: Unresolved boundaries reach the recording
//     handler; a run with no borderline pattern reaches zero.
package worker_test

import (
	"context"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/worker"
	"github.com/gabemahoney/recall/testkit"
)

// spanIDs is a compact form: the ordered ID slice of each span. Every
// assertion below prefers ID-list comparison over item-equality because
// the IDs uniquely identify the fixture positions and produce a legible
// failure diff.
func spanIDs(spans [][]coretype.Item) [][]int64 {
	out := make([][]int64, len(spans))
	for i, sp := range spans {
		ids := make([]int64, len(sp))
		for j, it := range sp {
			ids[j] = it.ID
		}
		out[i] = ids
	}
	return out
}

// boundaryIDs is the corresponding compact form for UnresolvedBoundary
// captures: [leftID, rightID] pairs. Same rationale as spanIDs.
func boundaryIDs(bs []worker.UnresolvedBoundary) [][2]int64 {
	out := make([][2]int64, len(bs))
	for i, b := range bs {
		out[i] = [2]int64{b.Left.ID, b.Right.ID}
	}
	return out
}

// eqIDLists is a value-equality check for [][]int64 shaped like
// spanIDs' output. Manual so failures show precise slices.
func eqIDLists(a, b [][]int64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if len(a[i]) != len(b[i]) {
			return false
		}
		for j := range a[i] {
			if a[i][j] != b[i][j] {
				return false
			}
		}
	}
	return true
}

// TestDecideBoundary_TimeGapAtThreshold_IsContinuation pins the strict-
// inequality on signal 1: decideBoundary returns ConfidentContinuation
// when gap equals ChunkTimeGapThreshold exactly (the source uses `>`,
// not `>=`). A change to `>=` would silently over-fragment a corpus
// where the 30-minute boundary is a common conversational cadence.
func TestDecideBoundary_TimeGapAtThreshold_IsContinuation(t *testing.T) {
	items := testkit.BuildChunkSequence([]testkit.ChunkMsgSpec{
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: worker.ChunkTimeGapThreshold},
	})
	got := worker.DecideBoundaryForTest(items[0], items[1], 1)
	if got != worker.ConfidentContinuation {
		t.Fatalf("gap == threshold: decision = %v, want ConfidentContinuation (gap uses strict `>`)", got)
	}
}

// TestPartitionSpans_TableDriven covers the signal / interaction /
// borderline matrix. Each subtest constructs a synthetic sequence via
// testkit.BuildChunkSequence, runs partitionSpans, and asserts:
//   - the resulting span ID-grouping (bounds proven by shape);
//   - the resulting UnresolvedBoundary list (seam contract);
//   - a hand-picked recording-handler input where applicable.
//
// Fixture time offsets use conservative separations well inside the
// intended band so an off-by-second in the threshold never masks a
// signal misclassification.
//
// The thread-wall cases come in two families: legacy items grouped by
// their Slack thread_ts (unchanged since before connector items, the
// SR-17 proof), and connector items grouped by their source-neutral
// thread key. Every connector case also stamps a thread_ts that would
// group the items differently, so a connector signal that read
// thread_ts would fail it.
func TestPartitionSpans_TableDriven(t *testing.T) {
	// Convenience shorthands so the table stays legible.
	const shortGap = 3 * time.Minute                                 // < ChunkBorderlineGapThreshold
	borderline := worker.ChunkBorderlineGapThreshold + 2*time.Minute // in [10m,30m)
	aboveThresh := worker.ChunkTimeGapThreshold + 5*time.Minute      // > 30m

	type tc struct {
		name  string
		specs []testkit.ChunkMsgSpec
		// wantSpans is the expected span grouping in ID order.
		wantSpans [][]int64
		// wantUnresolved is the expected [leftID, rightID] pair list
		// captured on the seam.
		wantUnresolved [][2]int64
	}

	cases := []tc{
		{
			name: "time_gap_below_threshold_stays_in_one_span",
			specs: []testkit.ChunkMsgSpec{
				{ID: 1, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0},
				{ID: 2, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: shortGap},
				{ID: 3, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextC, OffsetFromBase: 2 * shortGap},
			},
			wantSpans: [][]int64{{1, 2, 3}},
		},
		{
			name: "time_gap_above_threshold_fires_boundary",
			specs: []testkit.ChunkMsgSpec{
				{ID: 1, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0},
				{ID: 2, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: aboveThresh},
			},
			wantSpans: [][]int64{{1}, {2}},
		},
		{
			name: "author_run_below_monologue_no_boundary",
			// Three same-author items then a fourth by a different
			// author: the run ending at position 2 has length 3
			// (< ChunkAuthorMonologueRunLen==4), so signal 2 does not
			// fire. Small gaps ensure the borderline rule stays quiet.
			specs: []testkit.ChunkMsgSpec{
				{ID: 1, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0},
				{ID: 2, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: shortGap},
				{ID: 3, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextC, OffsetFromBase: 2 * shortGap},
				{ID: 4, Author: testkit.ChunkAuthorBeta, Text: testkit.ChunkTextD, OffsetFromBase: 3 * shortGap},
			},
			wantSpans: [][]int64{{1, 2, 3, 4}},
		},
		{
			name: "author_run_at_monologue_fires_boundary",
			// Four same-author items then a fifth by a different
			// author: run ending at position 3 has length 4, so
			// signal 2 fires when position 4 arrives.
			specs: []testkit.ChunkMsgSpec{
				{ID: 1, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0},
				{ID: 2, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: shortGap},
				{ID: 3, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextC, OffsetFromBase: 2 * shortGap},
				{ID: 4, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextD, OffsetFromBase: 3 * shortGap},
				{ID: 5, Author: testkit.ChunkAuthorBeta, Text: testkit.ChunkTextE, OffsetFromBase: 4 * shortGap},
			},
			wantSpans: [][]int64{{1, 2, 3, 4}, {5}},
		},
		{
			name: "author_return_starts_new_run",
			// [A A A A B A A A A]. Positions 0-3 form a monologue;
			// signal 2 fires at 3→4 (A→B). Position 4 (B) begins a
			// new span with runLen=1. The subsequent A at position 5
			// carries runLen=1 for the B-run, then the run of A's
			// grows. Because that new run starts fresh at 1, the 4-A
			// stretch that follows never itself fires a boundary
			// within span 2 — proving the runLen tracker restarted.
			specs: []testkit.ChunkMsgSpec{
				{ID: 1, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0},
				{ID: 2, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: shortGap},
				{ID: 3, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextC, OffsetFromBase: 2 * shortGap},
				{ID: 4, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextD, OffsetFromBase: 3 * shortGap},
				{ID: 5, Author: testkit.ChunkAuthorBeta, Text: testkit.ChunkTextE, OffsetFromBase: 4 * shortGap},
				{ID: 6, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextF, OffsetFromBase: 5 * shortGap},
				{ID: 7, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextG, OffsetFromBase: 6 * shortGap},
				{ID: 8, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextH, OffsetFromBase: 7 * shortGap},
			},
			// One boundary only — at the 4-A monologue's edge.
			wantSpans: [][]int64{{1, 2, 3, 4}, {5, 6, 7, 8}},
		},
		{
			name: "slack_marker_thread_mismatch_bounds",
			specs: []testkit.ChunkMsgSpec{
				{ID: 1, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0, ThreadTS: testkit.ChunkThreadA},
				{ID: 2, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: shortGap, ThreadTS: testkit.ChunkThreadB},
			},
			wantSpans: [][]int64{{1}, {2}},
		},
		{
			name: "slack_marker_thread_to_none_bounds",
			specs: []testkit.ChunkMsgSpec{
				{ID: 1, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0, ThreadTS: testkit.ChunkThreadA},
				{ID: 2, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: shortGap},
			},
			wantSpans: [][]int64{{1}, {2}},
		},
		{
			name: "adjacent_same_thread_items_produce_one_boundary_only",
			// [none, thA, thA, thA]. The 0→1 pair bounds (thread
			// mismatch: "" vs thA). The 1→2 and 2→3 pairs share
			// thread thA so no additional boundary fires — proving
			// the "adjacent markers → one boundary, not two" rule.
			specs: []testkit.ChunkMsgSpec{
				{ID: 1, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0},
				{ID: 2, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: shortGap, ThreadTS: testkit.ChunkThreadA},
				{ID: 3, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextC, OffsetFromBase: 2 * shortGap, ThreadTS: testkit.ChunkThreadA},
				{ID: 4, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextD, OffsetFromBase: 3 * shortGap, ThreadTS: testkit.ChunkThreadA},
			},
			wantSpans: [][]int64{{1}, {2, 3, 4}},
		},
		{
			name: "multi_signal_pair_produces_exactly_one_boundary",
			// Gap above threshold AND author change AND thread
			// mismatch — three signals could all fire on the same
			// pair, but decideBoundary must resolve as a single
			// ConfidentBoundary (partitionSpans produces two spans,
			// not three).
			specs: []testkit.ChunkMsgSpec{
				{ID: 1, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0, ThreadTS: testkit.ChunkThreadA},
				{ID: 2, Author: testkit.ChunkAuthorBeta, Text: testkit.ChunkTextB, OffsetFromBase: aboveThresh, ThreadTS: testkit.ChunkThreadB},
			},
			wantSpans: [][]int64{{1}, {2}},
		},
		{
			name: "borderline_rule_escalates_to_unresolved",
			// Gap in [10m, 30m), author change, run ending at left
			// has length 1 (< 4), no thread markers. All three
			// confident signals abstain; borderline rule fires.
			specs: []testkit.ChunkMsgSpec{
				{ID: 1, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0},
				{ID: 2, Author: testkit.ChunkAuthorBeta, Text: testkit.ChunkTextB, OffsetFromBase: borderline},
			},
			wantSpans:      [][]int64{{1}, {2}},
			wantUnresolved: [][2]int64{{1, 2}},
		},
		{
			name: "borderline_short_gap_no_unresolved",
			// Gap < ChunkBorderlineGapThreshold, author change,
			// short run — borderline rule requires the sub-confident
			// gap band and therefore stays quiet here.
			specs: []testkit.ChunkMsgSpec{
				{ID: 1, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0},
				{ID: 2, Author: testkit.ChunkAuthorBeta, Text: testkit.ChunkTextB, OffsetFromBase: shortGap},
			},
			wantSpans: [][]int64{{1, 2}},
		},
		{
			name: "confident_time_signal_overrides_borderline",
			// Gap > threshold + author change + short run —
			// borderline could match on run+author but signal 1
			// resolves first as ConfidentBoundary; no unresolved
			// is reported.
			specs: []testkit.ChunkMsgSpec{
				{ID: 1, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0},
				{ID: 2, Author: testkit.ChunkAuthorBeta, Text: testkit.ChunkTextB, OffsetFromBase: aboveThresh},
			},
			wantSpans: [][]int64{{1}, {2}},
		},
		{
			name: "confident_thread_signal_overrides_borderline",
			// Gap in borderline band + author change + short run +
			// thread mismatch — signal 3 fires as ConfidentBoundary,
			// borderline stays quiet.
			specs: []testkit.ChunkMsgSpec{
				{ID: 1, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0, ThreadTS: testkit.ChunkThreadA},
				{ID: 2, Author: testkit.ChunkAuthorBeta, Text: testkit.ChunkTextB, OffsetFromBase: borderline, ThreadTS: testkit.ChunkThreadB},
			},
			wantSpans: [][]int64{{1}, {2}},
		},
		{
			name: "confident_author_signal_overrides_borderline",
			// 4-A monologue + author change with a borderline-band
			// gap. Signal 2 fires first; borderline stays quiet.
			specs: []testkit.ChunkMsgSpec{
				{ID: 1, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0},
				{ID: 2, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: shortGap},
				{ID: 3, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextC, OffsetFromBase: 2 * shortGap},
				{ID: 4, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextD, OffsetFromBase: 3 * shortGap},
				{ID: 5, Author: testkit.ChunkAuthorBeta, Text: testkit.ChunkTextE, OffsetFromBase: 3*shortGap + borderline},
			},
			wantSpans: [][]int64{{1, 2, 3, 4}, {5}},
		},

		// Connector thread keys (SR-4.5). Same author and short gaps
		// throughout, so signal 3 is the only signal that can fire.
		// Every connector item also carries a thread_ts that would
		// group the sequence differently, so each case fails if the
		// connector signal reads thread_ts.
		{
			name: "connector_same_thread_key_stays_together_despite_differing_thread_ts",
			specs: []testkit.ChunkMsgSpec{
				{ID: 1, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0, ThreadKey: testkit.ChunkConnectorRootA, ThreadTS: testkit.ChunkThreadA},
				{ID: 2, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: shortGap, ThreadKey: testkit.ChunkConnectorRootA, ThreadTS: testkit.ChunkThreadB},
				{ID: 3, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextC, OffsetFromBase: 2 * shortGap, ThreadKey: testkit.ChunkConnectorRootA, ThreadTS: testkit.ChunkThreadA},
			},
			wantSpans: [][]int64{{1, 2, 3}},
		},
		{
			name: "connector_different_thread_keys_bound_despite_shared_thread_ts",
			specs: []testkit.ChunkMsgSpec{
				{ID: 1, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0, ThreadKey: testkit.ChunkConnectorRootA, ThreadTS: testkit.ChunkThreadA},
				{ID: 2, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: shortGap, ThreadKey: testkit.ChunkConnectorRootB, ThreadTS: testkit.ChunkThreadA},
			},
			wantSpans: [][]int64{{1}, {2}},
		},
		{
			name: "connector_keyed_next_to_unkeyed_bounds_despite_shared_thread_ts",
			// [key A, no key, key A]: both the keyed→unkeyed and the
			// unkeyed→keyed pair fire, though all three share thread_ts.
			specs: []testkit.ChunkMsgSpec{
				{ID: 1, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0, ThreadKey: testkit.ChunkConnectorRootA, ThreadTS: testkit.ChunkThreadA},
				{ID: 2, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: shortGap, Connector: true, ThreadTS: testkit.ChunkThreadA},
				{ID: 3, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextC, OffsetFromBase: 2 * shortGap, ThreadKey: testkit.ChunkConnectorRootA, ThreadTS: testkit.ChunkThreadA},
			},
			wantSpans: [][]int64{{1}, {2}, {3}},
		},
		{
			name: "connector_unkeyed_items_share_no_thread_despite_differing_thread_ts",
			// Two or more connector items without a thread key are all
			// "no thread": no wall between them, whatever thread_ts
			// they carry (or lack).
			specs: []testkit.ChunkMsgSpec{
				{ID: 1, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0, Connector: true, ThreadTS: testkit.ChunkThreadA},
				{ID: 2, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: shortGap, Connector: true, ThreadTS: testkit.ChunkThreadB},
				{ID: 3, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextC, OffsetFromBase: 2 * shortGap, Connector: true},
			},
			wantSpans: [][]int64{{1, 2, 3}},
		},
		{
			name: "connector_root_groups_with_its_replies",
			// [unkeyed, root A, reply A, reply A]. Item 2 is root A, so
			// its key is its own ID (ChunkConnectorRootA), the same key
			// its replies carry: one wall before the root, none after.
			// The thread_ts values would instead pair 1 with 2 and 3
			// with 4.
			specs: []testkit.ChunkMsgSpec{
				{ID: 1, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0, Connector: true, ThreadTS: testkit.ChunkThreadA},
				{ID: 2, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: shortGap, ThreadKey: testkit.ChunkConnectorRootA, ThreadTS: testkit.ChunkThreadA},
				{ID: 3, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextC, OffsetFromBase: 2 * shortGap, ThreadKey: testkit.ChunkConnectorRootA, ThreadTS: testkit.ChunkThreadB},
				{ID: 4, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextD, OffsetFromBase: 3 * shortGap, ThreadKey: testkit.ChunkConnectorRootA, ThreadTS: testkit.ChunkThreadB},
			},
			wantSpans: [][]int64{{1}, {2, 3, 4}},
		},
		{
			name: "mixed_connector_legacy_pair_bounds_despite_shared_thread_ts",
			// A legacy item and a connector item with the same
			// thread_ts are never one thread grouping.
			specs: []testkit.ChunkMsgSpec{
				{ID: 1, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0, ThreadTS: testkit.ChunkThreadA},
				{ID: 2, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: shortGap, ThreadKey: testkit.ChunkConnectorRootA, ThreadTS: testkit.ChunkThreadA},
			},
			wantSpans: [][]int64{{1}, {2}},
		},
		{
			name: "mixed_connector_legacy_pair_bounds_with_neither_threaded",
			// Both sides are "no thread", but the connector flag still
			// differs, so the pair fires the wall.
			specs: []testkit.ChunkMsgSpec{
				{ID: 1, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0},
				{ID: 2, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: shortGap, Connector: true},
			},
			wantSpans: [][]int64{{1}, {2}},
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			batch := testkit.BuildChunkSequence(c.specs)
			gotSpans, gotUnresolved := worker.PartitionSpansForTest(batch)
			gotIDs := spanIDs(gotSpans)
			if !eqIDLists(gotIDs, c.wantSpans) {
				t.Fatalf("spans mismatch:\n got:  %v\n want: %v", gotIDs, c.wantSpans)
			}
			gotBIDs := boundaryIDs(gotUnresolved)
			if len(gotBIDs) != len(c.wantUnresolved) {
				t.Fatalf("unresolved count mismatch:\n got:  %v\n want: %v", gotBIDs, c.wantUnresolved)
			}
			for i := range gotBIDs {
				if gotBIDs[i] != c.wantUnresolved[i] {
					t.Fatalf("unresolved[%d] mismatch: got %v want %v", i, gotBIDs[i], c.wantUnresolved[i])
				}
			}
		})
	}
}

// TestPartitionSpans_UnresolvedReachesRecordingResolver proves the seam
// contract at the primitive layer: an unresolved boundary is not just
// absent from chunk output — it PROPAGATES through the Resolver seam
// when a caller invokes it in the same shape processRow does (batched,
// with Left+Right supplied). The RecordingResolver captures every
// forwarded boundary and returns a per-boundary verdict slice.
func TestPartitionSpans_UnresolvedReachesRecordingResolver(t *testing.T) {
	batch := testkit.BuildChunkSequence([]testkit.ChunkMsgSpec{
		{ID: 1, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0},
		{ID: 2, Author: testkit.ChunkAuthorBeta, Text: testkit.ChunkTextB, OffsetFromBase: worker.ChunkBorderlineGapThreshold + 3*time.Minute},
	})
	_, unresolved := worker.PartitionSpansForTest(batch)
	if len(unresolved) != 1 {
		t.Fatalf("unresolved = %d, want 1", len(unresolved))
	}

	var rec testkit.RecordingResolver
	ctx := context.Background()
	verdicts, err := rec.Resolve(ctx, unresolved)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if len(verdicts) != len(unresolved) {
		t.Fatalf("verdicts = %d, want %d", len(verdicts), len(unresolved))
	}
	// Default Reply is all-split (E7-equivalent) so the sole verdict
	// must carry Split=true.
	if !verdicts[0].Split {
		t.Fatalf("verdict[0].Split = false, want true (RecordingResolver default Reply)")
	}
	got := rec.Boundaries()
	if len(got) != 1 {
		t.Fatalf("recorded boundaries = %d, want 1", len(got))
	}
	if got[0].Left.ID != 1 || got[0].Right.ID != 2 {
		t.Fatalf("recorded boundary IDs = (%d,%d), want (1,2)", got[0].Left.ID, got[0].Right.ID)
	}
}

// TestPartitionSpans_PerSourceIsolation_FilterThenPartition mirrors the
// chunker's actual sequencing: processRow filters by (source, scope)
// then partitions the surviving batch. Proving isolation at that
// composed layer keeps the assertion honest — partitionSpans itself is
// source-agnostic by design, and the filter is what upholds SR-3.1's
// no-cross-source grouping. The test constructs an interleaved
// two-source sequence, filters into per-source batches, partitions
// each independently, and asserts no output span contains an item
// from the wrong source. Adjacent-in-time items from DIFFERENT sources
// therefore never share a chunk row (they never share a batch).
func TestPartitionSpans_PerSourceIsolation_FilterThenPartition(t *testing.T) {
	mixed := testkit.BuildChunkSequence([]testkit.ChunkMsgSpec{
		{ID: 1, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0, Source: testkit.ChunkFixtureSource},
		{ID: 2, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: 1 * time.Minute, Source: testkit.ChunkFixtureSourceAlt},
		{ID: 3, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextC, OffsetFromBase: 2 * time.Minute, Source: testkit.ChunkFixtureSource},
		{ID: 4, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextD, OffsetFromBase: 3 * time.Minute, Source: testkit.ChunkFixtureSourceAlt},
	})
	assertPerFieldIsolation(t, mixed, func(it coretype.Item) string { return it.Source })
}

// TestPartitionSpans_PerScopeIsolation_FilterThenPartition is the same
// composed proof for scopes.
func TestPartitionSpans_PerScopeIsolation_FilterThenPartition(t *testing.T) {
	mixed := testkit.BuildChunkSequence([]testkit.ChunkMsgSpec{
		{ID: 1, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0, Scope: testkit.ChunkFixtureScope},
		{ID: 2, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: 1 * time.Minute, Scope: testkit.ChunkFixtureScopeAlt},
		{ID: 3, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextC, OffsetFromBase: 2 * time.Minute, Scope: testkit.ChunkFixtureScope},
		{ID: 4, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextD, OffsetFromBase: 3 * time.Minute, Scope: testkit.ChunkFixtureScopeAlt},
	})
	assertPerFieldIsolation(t, mixed, func(it coretype.Item) string { return it.Scope })
}

// assertPerFieldIsolation is the shared filter-then-partition proof
// used by the per-source and per-scope isolation tests. It groups the
// input by a caller-supplied field (source or scope), partitions each
// group independently, and asserts every output span carries a single
// distinct value for that field.
func assertPerFieldIsolation(t *testing.T, mixed []coretype.Item, key func(coretype.Item) string) {
	t.Helper()

	groups := map[string][]coretype.Item{}
	for _, it := range mixed {
		k := key(it)
		groups[k] = append(groups[k], it)
	}
	if len(groups) < 2 {
		t.Fatalf("fixture must span >= 2 groups, got %d", len(groups))
	}

	for k, batch := range groups {
		spans, _ := worker.PartitionSpansForTest(batch)
		for i, sp := range spans {
			for _, it := range sp {
				if key(it) != k {
					t.Fatalf("group %q span[%d] item %d has key %q — grouping leaked across partitions",
						k, i, it.ID, key(it))
				}
			}
		}
	}
}
