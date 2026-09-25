package harness

// Fixed-plan legacy non-perturbation: proof that adding the #zine
// storyline (b.55k) moves no legacy grade or score.
//
// Scope: the three tracked b.h7s-groom reports hold 60 recorded legacy
// plans (20 per run, 49 distinct). Their verbatim raw_invocation strings
// are read from the report files at runtime, fed through the stub batch
// invoker (no live Claude) and Runner.RunAll against two states built
// with BuildState:
//
//   - full:   the committed corpus, #zine included
//   - legacy: the committed corpus minus the #zine records (matched by
//     the manifest's zine channel ID), order preserved — the
//     pre-b.55k corpus
//
// Every row is graded with the legacy labels from queries.yaml (all
// non-current_decision queries). Grade and score must be identical in
// both states for all 60 rows; a mismatch means #zine perturbed legacy
// retrieval (e.g. FTS5 BM25 corpus-wide statistics, or #zine vectors
// filling the tail of an unfiltered semantic leg). Fix the #zine data,
// never this assertion. Returned-item differences that leave grade and
// score unchanged are logged (t.Logf), not asserted.
//
// Not covered here: the vector/keyword isolation rules themselves
// (storyline_isolation_test.go) and current-decision grading.

import (
	"context"
	"fmt"
	"io"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/gabemahoney/recall/test/eval/corpusfmt"
)

// legacyPlanReports are the tracked reports whose recorded plans are
// replayed, in a fixed order.
var legacyPlanReports = []string{
	"b.h7s-groom-run1.json",
	"b.h7s-groom-run2.json",
	"b.h7s-groom-run3.json",
}

// legacyStateRun is one state (full or legacy) wired for RunAll.
type legacyStateRun struct {
	name  string
	state *State
	exec  *Executor
}

func TestLegacyNonPerturbation(t *testing.T) {
	if testing.Short() {
		t.Skip("builds the CLI and ingests the full corpus twice")
	}
	ctx := context.Background()

	m, err := corpusfmt.LoadManifest("../corpus/manifest.yaml")
	if err != nil {
		t.Fatal(err)
	}
	recs, err := corpusfmt.ReadCorpus("../corpus/corpus.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	conceptsPath, err := absPath(t, "../concepts/concepts.json")
	if err != nil {
		t.Fatal(err)
	}
	allQueries, err := LoadQueries("../queries/queries.yaml")
	if err != nil {
		t.Fatal(err)
	}
	idx, err := corpusfmt.ReadIndex(indexPath)
	if err != nil {
		t.Fatal(err)
	}
	refOf := make(map[string]string, len(idx)) // ts -> storyline ref, for readable diff logs
	for ref, ts := range idx {
		refOf[ts] = ref
	}

	var legacyQueries []Query
	legacyIDs := map[string]bool{}
	for _, q := range allQueries {
		if q.Expected.Kind == "current_decision" {
			continue
		}
		legacyQueries = append(legacyQueries, q)
		legacyIDs[q.ID] = true
	}

	zineID := channelID(t, m, "zine")
	var legacyRecs []corpusfmt.Record
	for _, r := range recs {
		if r.ChannelID != zineID {
			legacyRecs = append(legacyRecs, r)
		}
	}
	zineCount := len(recs) - len(legacyRecs)
	if zineCount == 0 {
		t.Fatalf("no #zine records (channel id %s) in corpus.jsonl; nothing to compare", zineID)
	}

	bin, err := BuildRecallBinary(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	newRun := func(name string, rs []corpusfmt.Record) legacyStateRun {
		st, err := BuildState(ctx, rs, conceptsPath, t.TempDir())
		if err != nil {
			t.Fatalf("BuildState(%s): %v", name, err)
		}
		return legacyStateRun{name: name, state: st, exec: &Executor{
			BinPath:      bin,
			StateDir:     st.StateDir,
			ConceptsPath: conceptsPath,
			ResolveChannel: func(n string) (string, bool) {
				c, ok := m.ChannelByKey(n)
				return c.ID, ok
			},
			ResolveAuthor: func(n string) (string, bool) {
				u, ok := m.UserByKey(n)
				return u.ID, ok
			},
		}}
	}
	full := newRun("full", recs)
	legacy := newRun("legacy", legacyRecs)
	if got := full.state.Ingested - legacy.state.Ingested; got != zineCount {
		t.Errorf("full state ingested %d more than legacy, want %d (#zine records)", got, zineCount)
	}
	t.Logf("#zine: %d messages; ingested full=%d legacy=%d", zineCount, full.state.Ingested, legacy.state.Ingested)

	runAll := func(sr legacyStateRun, entries []BatchOutputEntry) *Report {
		t.Helper()
		stub := newStubBatchInvoker()
		stub.Entries = entries
		runner := &Runner{
			Manifest: m,
			State:    sr.state,
			Batch: &BatchSeam{
				Invoker:      stub,
				Timeout:      60 * time.Second,
				StateDir:     sr.state.StateDir,
				ConceptsPath: conceptsPath,
			},
			Exec:       sr.exec,
			InputPath:  filepath.Join(t.TempDir(), "batch-in.json"),
			OutputPath: filepath.Join(t.TempDir(), "batch-out.json"),
		}
		rep, err := runner.RunAll(ctx, legacyQueries, io.Discard)
		if err != nil {
			t.Fatalf("RunAll(%s): %v", sr.name, err)
		}
		return rep
	}

	total, identical, matchRecorded := 0, 0, 0
	plans := map[string]bool{}
	for _, name := range legacyPlanReports {
		rec := decodeGoldenReport(t, filepath.Join(goldenResultsDir, name))

		// The legacy state must be the corpus the plans were recorded on.
		if legacy.state.Ingested != rec.CorpusMessages || legacy.state.SkippedDM != rec.SkippedDM {
			t.Errorf("%s: legacy state ingested=%d skipped_dm=%d, report header corpus_messages=%d skipped_dm=%d",
				name, legacy.state.Ingested, legacy.state.SkippedDM, rec.CorpusMessages, rec.SkippedDM)
		}

		recorded := map[string]QueryResult{}
		var entries []BatchOutputEntry
		for _, row := range rec.Results {
			if row.RawInvocation == "" {
				t.Fatalf("%s/%s: recorded row has no raw_invocation", name, row.QueryID)
			}
			if _, dup := recorded[row.QueryID]; dup {
				t.Fatalf("%s: duplicate recorded row %s", name, row.QueryID)
			}
			recorded[row.QueryID] = row
			entries = append(entries, designatedEntry(row.QueryID, row.RawInvocation))
			plans[row.RawInvocation] = true
		}
		if len(recorded) != len(legacyIDs) {
			t.Fatalf("%s: %d recorded rows, want %d (one per legacy query)", name, len(recorded), len(legacyIDs))
		}
		for id := range legacyIDs {
			if _, ok := recorded[id]; !ok {
				t.Fatalf("%s: no recorded row for legacy query %s", name, id)
			}
		}

		withZine := runAll(full, entries)
		withoutZine := runAll(legacy, entries)
		if len(withZine.Results) != len(legacyQueries) || len(withoutZine.Results) != len(legacyQueries) {
			t.Fatalf("%s: results full=%d legacy=%d, want %d each",
				name, len(withZine.Results), len(withoutZine.Results), len(legacyQueries))
		}

		for i, w := range withZine.Results {
			wo := withoutZine.Results[i]
			total++
			label := name + "/" + w.QueryID
			if w.QueryID != wo.QueryID {
				t.Fatalf("%s: result %d query id full=%s legacy=%s", name, i, w.QueryID, wo.QueryID)
			}
			if w.Error != "" || wo.Error != "" {
				t.Errorf("%s: result error full=%q legacy=%q", label, w.Error, wo.Error)
				continue
			}
			if w.Grade != wo.Grade || w.Score != wo.Score {
				t.Errorf("%s: #zine perturbed legacy grading: without #zine %s/%v (%s), with #zine %s/%v (%s)",
					label, wo.Grade, wo.Score, wo.Reasoning, w.Grade, w.Score, w.Reasoning)
			} else {
				identical++
			}
			if r := recorded[w.QueryID]; r.Grade == wo.Grade && r.Score == wo.Score {
				matchRecorded++
			}
			logReturnedDiff(t, label, wo.ReturnedItemIDs, w.ReturnedItemIDs, refOf)
		}
	}

	t.Logf("%d/%d rows identical (%d distinct plans); %d/%d match the recorded grade and score",
		identical, total, len(plans), matchRecorded, total)
	if want := len(legacyPlanReports) * len(legacyQueries); total != want {
		t.Fatalf("compared %d rows, want %d", total, want)
	}
}

// logReturnedDiff logs how the with-#zine returned ids differ from the
// without-#zine ones: added/removed ids (shown as storyline refs where
// index.json has one), or an order-only change.
func logReturnedDiff(t *testing.T, label string, without, with []string, refOf map[string]string) {
	t.Helper()
	if slices.Equal(without, with) {
		return
	}
	added, removed := setMinus(with, without), setMinus(without, with)
	if len(added) == 0 && len(removed) == 0 {
		t.Logf("returned_item_ids %s: order only (%d ids)", label, len(with))
		return
	}
	named := func(ids []string) string {
		out := make([]string, len(ids))
		for i, id := range ids {
			out[i] = id
			if ref, ok := refOf[id]; ok {
				out[i] = ref
			}
		}
		return fmt.Sprint(out)
	}
	t.Logf("returned_item_ids %s: +%s -%s", label, named(added), named(removed))
}

// setMinus returns the distinct elements of a not present in b, in a's order.
func setMinus(a, b []string) []string {
	var out []string
	for _, x := range a {
		if !slices.Contains(b, x) && !slices.Contains(out, x) {
			out = append(out, x)
		}
	}
	return out
}
