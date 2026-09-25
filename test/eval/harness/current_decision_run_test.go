package harness

// current_decision runner dispatch (Task t2.55k.m4.26). Scope: the Runner's
// per-envelope constituent selection (envelopeItemIDs, shared by itemIDsOf and
// the per-envelope ts builder) and the runOne `current_decision` case —
// envelope ranks (QueryResult.CurrentRank / StaleRank, 1-based, counting EVERY
// envelope including one that resolves to nothing), grade/score, the JSON
// omitempty wiring of current_rank / stale_rank (absent when not surfaced, on
// batch-failure F rows, and on legacy item_set rows), and the ForceMaxTotal
// forcedGradeHead window applied to ranking.
//
// Driven through RunAll with the REAL BatchSeam + stubBatchInvoker and the
// fake recall binary from force_max_total_test.go, over one synthetic page
// (chunk with a strict MatchedConstituents subset, KNN chunk with only
// Constituents, singletons, an unknown-permalink envelope) and a hand-built
// State.ByPermalink — no corpus ingest, real recall CLI, or live claude. What
// lives ELSEWHERE: every GradeCurrentDecision rule branch and reasoning shape
// in isolation is grade_test.go; loader validation of the kind is
// queries_test.go; category rollups / PrintReport lines are
// report_rollup_test.go; item_set head truncation is force_max_total_test.go.

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"testing"
)

// cdRunCons is the anonymous constituent element type of
// Envelope.Constituents / MatchedConstituents, aliased so literals are
// assignable to either field.
type cdRunCons = struct {
	ItemID    int64  `json:"item_id"`
	SourceRef string `json:"source_ref"`
}

// cdRunItems names every synthetic corpus item. Items marked "never" are in
// ByPermalink but delivered by no envelope; c2c is delivered ONLY as an
// unmatched constituent of the FTS chunk, so selection must never see it.
var cdRunItems = []string{"s1", "c2a", "c2b", "c2c", "k4a", "k4b", "s5", "never1", "never2"}

// cdRunTS maps an item name to its synthetic corpus ts.
func cdRunTS(name string) string {
	for i, n := range cdRunItems {
		if n == name {
			return fmt.Sprintf("1800000000.%06d", i+1)
		}
	}
	panic("cdRunTS: unknown item " + name)
}

// cdRunTSs maps item names to ts values (nil for no names).
func cdRunTSs(names ...string) []string {
	var out []string
	for _, n := range names {
		out = append(out, cdRunTS(n))
	}
	return out
}

func cdRunPermalink(name string) string { return "https://example.slack.com/cd/" + name }

// cdRunUnknownPermalink is absent from ByPermalink, so selection skips it.
const cdRunUnknownPermalink = "https://example.slack.com/cd/not-in-corpus"

func cdRunConsOf(names ...string) []cdRunCons {
	var out []cdRunCons
	for i, n := range names {
		ref := cdRunUnknownPermalink
		if n != "?" {
			ref = cdRunPermalink(n)
		}
		out = append(out, cdRunCons{ItemID: int64(i + 1), SourceRef: ref})
	}
	return out
}

// cdRunEnvelopes is the synthetic delivery, envelope rank in the comment:
//
//	E1 singleton         s1
//	E2 FTS chunk         Constituents c2a c2b c2c, Matched c2b (strict subset)
//	E3 singleton         unknown permalink only (resolves to nothing)
//	E4 KNN chunk         Constituents k4a ? k4b (no Matched; ? = unknown)
//	E5 singleton         s5
//	E6 singleton         c2a (first delivery outside E2's unmatched tail)
//	E7 singleton         s1 again (duplicate)
func cdRunEnvelopes() []Envelope {
	return []Envelope{
		{Source: "item", Text: "e1", Constituents: cdRunConsOf("s1")},
		{Source: "chunk", Text: "e2", Constituents: cdRunConsOf("c2a", "c2b", "c2c"), MatchedConstituents: cdRunConsOf("c2b")},
		{Source: "item", Text: "e3", Constituents: cdRunConsOf("?")},
		{Source: "chunk", Text: "e4", Constituents: cdRunConsOf("k4a", "?", "k4b")},
		{Source: "item", Text: "e5", Constituents: cdRunConsOf("s5")},
		{Source: "item", Text: "e6", Constituents: cdRunConsOf("c2a")},
		{Source: "item", Text: "e7", Constituents: cdRunConsOf("s1")},
	}
}

func cdRunByPermalink() map[string]string {
	m := make(map[string]string, len(cdRunItems))
	for _, n := range cdRunItems {
		m[cdRunPermalink(n)] = cdRunTS(n)
	}
	return m
}

// cdRunWritePage marshals envs as a recall JSON page into a temp file.
func cdRunWritePage(t *testing.T, envs []Envelope) string {
	t.Helper()
	b, err := json.Marshal(page{Results: envs})
	if err != nil {
		t.Fatalf("marshal page: %v", err)
	}
	return writePageFile(t, b)
}

// cdRunInvocation is the (irrelevant) designated command: the fake recall
// binary ignores argv and prints the page.
const cdRunInvocation = "recall query zine --mode lexical"

// TestCurrentDecisionRun_ItemIDsOfPin pins itemIDsOf over the synthetic
// delivery to a hand-derived slice. Each alternative behavior yields a
// different slice:
//   - preferring Constituents over a non-empty MatchedConstituents would put
//     c2a and c2c after s1;
//   - not deduping would append a second s1 (E7);
//   - not skipping unknown permalinks would add "" entries (E3, E4).
func TestCurrentDecisionRun_ItemIDsOfPin(t *testing.T) {
	r := &Runner{State: &State{ByPermalink: cdRunByPermalink()}}
	got := r.itemIDsOf(cdRunEnvelopes())
	want := cdRunTSs("s1", "c2b", "k4a", "k4b", "s5", "c2a")
	if !reflect.DeepEqual(got, want) {
		t.Errorf("itemIDsOf = %v\nwant       %v", got, want)
	}
}

// TestCurrentDecisionRun_RanksAndGrades runs current_decision rows (plus a
// legacy item_set row and a batch-failure row) through RunAll over the
// synthetic delivery and asserts grade, score, reasoning and both ranks, then
// the report JSON's omitempty contract for the rank fields.
func TestCurrentDecisionRun_RanksAndGrades(t *testing.T) {
	envs := cdRunEnvelopes()
	pagePath := cdRunWritePage(t, envs)

	type row struct {
		id             string
		current, stale []string // item names
		grade          string
		score          float64
		reasoning      string
		curRank        int
		staleRank      int
	}
	rows := []row{
		{
			// k4a and k4b share the KNN chunk E4 → tie → B, not C.
			id: "tie-same-chunk", current: []string{"k4b"}, stale: []string{"k4a"},
			grade: "B", score: 0.75, curRank: 4, staleRank: 4,
			reasoning: "current@4 stale@4 (stale same envelope); 4 neutral",
		},
		{
			// c2c rides E2 only as an UNMATCHED constituent, so it is not
			// delivered; neutral count excludes it too.
			id: "stale-unmatched-excluded", current: []string{"c2b"}, stale: []string{"c2c"},
			grade: "A", score: 1, curRank: 2, staleRank: 0,
			reasoning: "current@2 stale@none (current only); 5 neutral",
		},
		{
			id: "stale-earlier-envelope", current: []string{"s5"}, stale: []string{"s1"},
			grade: "C", score: 0.5, curRank: 5, staleRank: 1,
			reasoning: "current@5 stale@1 (stale above current); 4 neutral",
		},
		{
			id: "stale-only", current: []string{"never1"}, stale: []string{"k4a"},
			grade: "F", score: 0, curRank: 0, staleRank: 4,
			reasoning: "current absent stale@4 (stale only); 5 neutral",
		},
		{
			id: "neither-surfaced", current: []string{"never1"}, stale: []string{"never2"},
			grade: "F", score: 0, curRank: 0, staleRank: 0,
			reasoning: "current absent stale@none (nothing surfaced); 6 neutral",
		},
		{
			// Ranks count E3 (resolves to nothing): k4a is rank 4, not 3.
			// c2a's first graded appearance is E6, not E2 (unmatched there):
			// preferring Constituents would make it rank 2 and grade C.
			id: "rank-counts-unknown-envelope", current: []string{"k4a"}, stale: []string{"c2a"},
			grade: "B", score: 0.75, curRank: 4, staleRank: 6,
			reasoning: "current@4 stale@6 (stale below current); 4 neutral",
		},
	}

	var entries []BatchOutputEntry
	var queries []Query
	for _, rw := range rows {
		entries = append(entries, designatedEntry(rw.id, cdRunInvocation))
		queries = append(queries, Query{ID: rw.id, Category: "current-decision", Expected: Expected{
			Kind: "current_decision", ItemIDs: cdRunTSs(rw.current...), StaleItemIDs: cdRunTSs(rw.stale...),
		}})
	}
	// Legacy item_set row in the same run: rank fields must stay absent.
	entries = append(entries, designatedEntry("legacy-item-set", cdRunInvocation))
	queries = append(queries, Query{ID: "legacy-item-set", Category: "find-conversation",
		Expected: Expected{Kind: "item_set", ItemIDs: cdRunTSs("s1")}})
	// Batch-planner failure on a current_decision row: early-return F, whose
	// ranks are never computed even though the labels would be delivered.
	entries = append(entries, noDesignationEntry("batch-fail"))
	queries = append(queries, Query{ID: "batch-fail", Category: "current-decision", Expected: Expected{
		Kind: "current_decision", ItemIDs: cdRunTSs("s1"), StaleItemIDs: cdRunTSs("s5"),
	}})

	r := forceRunner(t, testManifest(), buildFakeRecall(t), pagePath, cdRunByPermalink(), entries, 0)
	rep, err := r.RunAll(context.Background(), queries, testWriter{t})
	if err != nil {
		t.Fatalf("RunAll: %v", err)
	}

	for _, rw := range rows {
		t.Run(rw.id, func(t *testing.T) {
			res := resultByID(t, rep, rw.id)
			if res.Error != "" {
				t.Fatalf("unexpected per-query error: %s", res.Error)
			}
			if res.Grade != rw.grade || res.Score != rw.score {
				t.Errorf("grade/score = %s/%v, want %s/%v (%s)", res.Grade, res.Score, rw.grade, rw.score, res.Reasoning)
			}
			if res.Reasoning != rw.reasoning {
				t.Errorf("reasoning = %q, want %q", res.Reasoning, rw.reasoning)
			}
			if res.CurrentRank != rw.curRank || res.StaleRank != rw.staleRank {
				t.Errorf("CurrentRank/StaleRank = %d/%d, want %d/%d", res.CurrentRank, res.StaleRank, rw.curRank, rw.staleRank)
			}
			// returned_item_ids and ranks share one selection helper.
			if want := cdRunTSs("s1", "c2b", "k4a", "k4b", "s5", "c2a"); !reflect.DeepEqual(res.ReturnedItemIDs, want) {
				t.Errorf("ReturnedItemIDs = %v, want %v", res.ReturnedItemIDs, want)
			}
			if res.Envelopes != len(envs) {
				t.Errorf("Envelopes = %d, want %d", res.Envelopes, len(envs))
			}
		})
	}

	if res := resultByID(t, rep, "legacy-item-set"); res.CurrentRank != 0 || res.StaleRank != 0 {
		t.Errorf("legacy item_set row carries ranks %d/%d, want 0/0", res.CurrentRank, res.StaleRank)
	}
	if res := resultByID(t, rep, "batch-fail"); res.Grade != "F" || res.CurrentRank != 0 || res.StaleRank != 0 {
		t.Errorf("batch-fail row = grade %s ranks %d/%d, want F 0/0", res.Grade, res.CurrentRank, res.StaleRank)
	}

	// JSON contract: rank keys present exactly when the rank is non-zero.
	b, err := json.Marshal(rep)
	if err != nil {
		t.Fatalf("marshal report: %v", err)
	}
	var decoded struct {
		Results []map[string]json.RawMessage `json:"results"`
	}
	if err := json.Unmarshal(b, &decoded); err != nil {
		t.Fatalf("unmarshal report: %v", err)
	}
	wantKeys := map[string][2]bool{"legacy-item-set": {false, false}, "batch-fail": {false, false}}
	for _, rw := range rows {
		wantKeys[rw.id] = [2]bool{rw.curRank != 0, rw.staleRank != 0}
	}
	for _, res := range decoded.Results {
		var id string
		if err := json.Unmarshal(res["query_id"], &id); err != nil {
			t.Fatalf("decode query_id: %v", err)
		}
		want, ok := wantKeys[id]
		if !ok {
			t.Fatalf("unexpected result %q in report JSON", id)
		}
		_, hasCur := res["current_rank"]
		_, hasStale := res["stale_rank"]
		if hasCur != want[0] || hasStale != want[1] {
			t.Errorf("%s: JSON has current_rank=%v stale_rank=%v, want %v/%v", id, hasCur, hasStale, want[0], want[1])
		}
		delete(wantKeys, id)
	}
	if len(wantKeys) != 0 {
		t.Errorf("results missing from report JSON: %v", wantKeys)
	}
}

// TestCurrentDecisionRun_ForceMaxTotalHead: under ForceMaxTotal with more
// than forcedGradeHead envelopes, current_decision ranks only the graded
// head — a current item just past the head is absent (F, rank omitted), one
// at the last head position grades A at rank forcedGradeHead, and a stale
// item past the head does not count against a current item inside it.
func TestCurrentDecisionRun_ForceMaxTotalHead(t *testing.T) {
	total := forcedGradeHead + 5
	pageJSON, byPermalink, ts := fakePage(t, total, "x")
	pagePath := writePageFile(t, pageJSON)

	cases := []struct {
		id                 string
		current, stale     []string
		grade              string
		curRank, staleRank int
	}{
		{id: "current-past-head", current: []string{ts[forcedGradeHead]}, grade: "F"},
		{id: "current-last-in-head", current: []string{ts[forcedGradeHead-1]}, grade: "A", curRank: forcedGradeHead},
		{id: "stale-past-head", current: []string{ts[0]}, stale: []string{ts[forcedGradeHead]}, grade: "A", curRank: 1},
	}
	var entries []BatchOutputEntry
	var queries []Query
	for _, c := range cases {
		entries = append(entries, designatedEntry(c.id, cdRunInvocation))
		queries = append(queries, Query{ID: c.id, Category: "current-decision",
			Expected: Expected{Kind: "current_decision", ItemIDs: c.current, StaleItemIDs: c.stale}})
	}

	r := forceRunner(t, testManifest(), buildFakeRecall(t), pagePath, byPermalink, entries, 250)
	rep, err := r.RunAll(context.Background(), queries, testWriter{t})
	if err != nil {
		t.Fatalf("RunAll: %v", err)
	}
	for _, c := range cases {
		t.Run(c.id, func(t *testing.T) {
			res := resultByID(t, rep, c.id)
			if res.Grade != c.grade {
				t.Errorf("grade = %s (%s), want %s", res.Grade, res.Reasoning, c.grade)
			}
			if res.CurrentRank != c.curRank || res.StaleRank != c.staleRank {
				t.Errorf("CurrentRank/StaleRank = %d/%d, want %d/%d", res.CurrentRank, res.StaleRank, c.curRank, c.staleRank)
			}
			if res.Envelopes != total {
				t.Errorf("Envelopes = %d, want full delivery %d", res.Envelopes, total)
			}
		})
	}
}
