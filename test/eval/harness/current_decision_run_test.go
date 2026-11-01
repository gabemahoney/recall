package harness

// current_decision runner dispatch. Scope: the Runner's
// per-envelope constituent selection (envelopeItemIDs, shared by itemIDsOf and
// the per-envelope ts builder) and the runOne `current_decision` case —
// envelope ranks (QueryResult.CurrentRank / StaleRank, 1-based, counting EVERY
// envelope including one that resolves to nothing), matched/full grades and
// their RunAll/PrintReport grade-gap lines, and the ForceMaxTotal
// forcedGradeHead window.
//
// Driven through RunAll with the REAL BatchSeam + stubBatchInvoker and the
// fake recall binary from force_max_total_test.go, over one synthetic page
// (chunk with a strict MatchedConstituents subset, KNN chunk with only
// Constituents, singletons, an unknown-permalink envelope) and a hand-built
// State.ByPermalink — no corpus ingest, real recall CLI, or live claude. What
// lives ELSEWHERE: every GradeCurrentDecision rule branch and reasoning shape
// in isolation is grade_test.go; loader validation of the kind is
// queries_test.go; category rollups, absence of the full-grade suffix on
// other kinds and failures, and the JSON omitempty wiring of ranks and
// full_constituents are report_rollup_test.go; item_set head truncation is
// force_max_total_test.go.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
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
// unmatched constituent of the FTS chunk, so only the full grade sees it.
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
//	singleton         s1
//	FTS chunk         Constituents c2a c2b c2c, Matched c2b (strict subset)
//	singleton         unknown permalink only (resolves to nothing)
//	KNN chunk         Constituents k4a ? k4b (no Matched; ? = unknown)
//	singleton         s5
//	singleton         c2a (first delivery outside unmatched tail)
//	singleton         s1 again (duplicate)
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

// TestCurrentDecisionRun_RanksAndGrades runs current_decision rows through
// RunAll over the synthetic delivery and asserts the shared returned-id
// selection once, then grade, score, reasoning and both ranks per selection.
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
		full           ConstituentGrade
	}
	rows := []row{
		{
			// k4a and k4b share the KNN chunk → tie → B, not C.
			id: "tie-same-chunk", current: []string{"k4b"}, stale: []string{"k4a"},
			grade: "B", score: 0.75, curRank: 4, staleRank: 4,
			reasoning: "current@4 stale@4 (stale same envelope); 4 neutral",
			full: ConstituentGrade{Grade: "B", Score: 0.75, CurrentRank: 4, StaleRank: 4,
				Reasoning: "current@4 stale@4 (stale same envelope); 5 neutral"},
		},
		{
			// c2c rides only as an UNMATCHED constituent, so it is not
			// delivered in the primary selection; the full grade sees a tie.
			id: "stale-unmatched-excluded", current: []string{"c2b"}, stale: []string{"c2c"},
			grade: "A", score: 1, curRank: 2, staleRank: 0,
			reasoning: "current@2 stale@none (current only); 5 neutral",
			full: ConstituentGrade{Grade: "B", Score: 0.75, CurrentRank: 2, StaleRank: 2,
				Reasoning: "current@2 stale@2 (stale same envelope); 5 neutral"},
		},
		{
			id: "stale-earlier-envelope", current: []string{"s5"}, stale: []string{"s1"},
			grade: "C", score: 0.5, curRank: 5, staleRank: 1,
			reasoning: "current@5 stale@1 (stale above current); 4 neutral",
			full: ConstituentGrade{Grade: "C", Score: 0.5, CurrentRank: 5, StaleRank: 1,
				Reasoning: "current@5 stale@1 (stale above current); 5 neutral"},
		},
		{
			id: "stale-only", current: []string{"never1"}, stale: []string{"k4a"},
			grade: "F", score: 0, curRank: 0, staleRank: 4,
			reasoning: "current absent stale@4 (stale only); 5 neutral",
			full: ConstituentGrade{Grade: "F", Score: 0, StaleRank: 4,
				Reasoning: "current absent stale@4 (stale only); 6 neutral"},
		},
		{
			id: "neither-surfaced", current: []string{"never1"}, stale: []string{"never2"},
			grade: "F", score: 0, curRank: 0, staleRank: 0,
			reasoning: "current absent stale@none (nothing surfaced); 6 neutral",
			full: ConstituentGrade{Grade: "F", Score: 0,
				Reasoning: "current absent stale@none (nothing surfaced); 7 neutral"},
		},
		{
			// The unknown envelope counts: k4a is rank 4, not 3.
			// c2a first appears at rank 6 matched-only, but rank 2 full.
			id: "rank-counts-unknown-envelope", current: []string{"k4a"}, stale: []string{"c2a"},
			grade: "B", score: 0.75, curRank: 4, staleRank: 6,
			reasoning: "current@4 stale@6 (stale below current); 4 neutral",
			full: ConstituentGrade{Grade: "C", Score: 0.5, CurrentRank: 4, StaleRank: 2,
				Reasoning: "current@4 stale@2 (stale above current); 5 neutral"},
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

	r := forceRunner(t, testManifest(), buildFakeRecall(t), pagePath, cdRunByPermalink(), entries, 0)
	var log bytes.Buffer
	rep, err := r.RunAll(context.Background(), queries, &log)
	if err != nil {
		t.Fatalf("RunAll: %v", err)
	}

	wantRollup := map[string]int{"A": 1, "B": 2, "C": 1, "D": 0, "F": 2}
	if !reflect.DeepEqual(rep.Rollup, wantRollup) {
		t.Errorf("Rollup = %v, want %v", rep.Rollup, wantRollup)
	}
	if got := rep.CategoryRollup["current-decision"]; !reflect.DeepEqual(got, wantRollup) {
		t.Errorf("CategoryRollup[current-decision] = %v, want %v", got, wantRollup)
	}

	// Every row gets the same delivery, so the returned-id selection
	// (envelopeItemIDs, shared with the rank builder) is checked once
	// against a hand-derived slice. Each alternative behavior yields a
	// different slice:
	//   - preferring Constituents over a non-empty MatchedConstituents would
	//     put c2a and c2c after s1;
	//   - not deduping would append a second s1;
	//   - not skipping unknown permalinks would add "" entries (from
	//     envelope 3 and the KNN chunk).
	first := resultByID(t, rep, rows[0].id)
	if want := cdRunTSs("s1", "c2b", "k4a", "k4b", "s5", "c2a"); !reflect.DeepEqual(first.ReturnedItemIDs, want) {
		t.Errorf("ReturnedItemIDs = %v\nwant              %v", first.ReturnedItemIDs, want)
	}
	if first.Envelopes != len(envs) {
		t.Errorf("Envelopes = %d, want %d", first.Envelopes, len(envs))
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
			if res.FullConstituents == nil || *res.FullConstituents != rw.full {
				t.Errorf("FullConstituents = %+v, want %+v", res.FullConstituents, rw.full)
			}
		})
	}

	var printed bytes.Buffer
	PrintReport(&printed, rep)
	var wantLines []string
	for _, rw := range rows {
		wantLines = append(wantLines, fmt.Sprintf("  [%s] %-28s %s | full: [%s] %s",
			rw.grade, rw.id, rw.reasoning, rw.full.Grade, rw.full.Reasoning))
	}
	for name, output := range map[string]string{"RunAll": log.String(), "PrintReport": printed.String()} {
		t.Run(name, func(t *testing.T) {
			var lines []string
			for _, line := range strings.Split(output, "\n") {
				if strings.HasPrefix(line, "  [") {
					lines = append(lines, line)
				}
			}
			if !reflect.DeepEqual(lines, wantLines) {
				t.Errorf("grade lines = %q, want %q", lines, wantLines)
			}
		})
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
		score              float64
		reasoning          string
		curRank, staleRank int
	}{
		{id: "current-past-head", current: []string{ts[forcedGradeHead]}, grade: "F",
			reasoning: fmt.Sprintf("current absent stale@none (nothing surfaced); %d neutral", forcedGradeHead)},
		{id: "current-last-in-head", current: []string{ts[forcedGradeHead-1]}, grade: "A", score: 1, curRank: forcedGradeHead,
			reasoning: fmt.Sprintf("current@%d stale@none (current only); %d neutral", forcedGradeHead, forcedGradeHead-1)},
		{id: "stale-past-head", current: []string{ts[0]}, stale: []string{ts[forcedGradeHead]}, grade: "A", score: 1, curRank: 1,
			reasoning: fmt.Sprintf("current@1 stale@none (current only); %d neutral", forcedGradeHead-1)},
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
			if res.Score != c.score || res.Reasoning != c.reasoning {
				t.Errorf("score/reasoning = %v/%q, want %v/%q", res.Score, res.Reasoning, c.score, c.reasoning)
			}
			wantFull := ConstituentGrade{Grade: c.grade, Score: c.score, Reasoning: c.reasoning,
				CurrentRank: c.curRank, StaleRank: c.staleRank}
			if res.FullConstituents == nil || *res.FullConstituents != wantFull {
				t.Errorf("FullConstituents = %+v, want %+v", res.FullConstituents, wantFull)
			}
			if res.Envelopes != total {
				t.Errorf("Envelopes = %d, want full delivery %d", res.Envelopes, total)
			}
		})
	}
}
