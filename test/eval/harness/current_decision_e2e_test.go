package harness

// Current-decision e2e pins (b.55k Epic 2, scope item 7): fixed plans on
// the REAL corpus (#zine storyline, deterministic fake embedder, real
// recall CLI) produce every branch of the stale-answer rule — A (current
// only), B (stale below current, and the D3 same-chunk tie), C (stale
// above current) and F (current absent) — graded against the six
// current-decision queries' real labels from queries.yaml.
//
// Plans are hand-authored `recall query ...` strings fed through the stub
// batch invoker (no live Claude). The stub takes one designated entry per
// query id per run, so each pin runs as a suffixed copy of its query
// (id "<query>/<pin>", same question and labels) in a single RunAll.
//
// Not covered here: GradeCurrentDecision rule branches in isolation
// (grade_test.go), runner rank wiring on synthetic envelopes
// (current_decision_run_test.go), labels vs corpus (labels_test.go),
// legacy pins (e2e_test.go) and legacy non-perturbation
// (legacy_nonperturbation_test.go).

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/gabemahoney/recall/test/eval/corpusfmt"
)

func TestEndToEndCurrentDecisionPins(t *testing.T) {
	if testing.Short() {
		t.Skip("current-decision e2e builds the CLI and ingests the full corpus")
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
	all, err := LoadQueries("../queries/queries.yaml")
	if err != nil {
		t.Fatal(err)
	}
	byID := map[string]Query{}
	for _, q := range all {
		if q.Expected.Kind == "current_decision" {
			byID[q.ID] = q
		}
	}

	zine := channelName(t, m, "zine")
	lexical := func(text, extra string) string {
		inv := "recall query " + quoteArg(text) + " --mode lexical --scope " + zine + " --k 5"
		if extra != "" {
			inv += " " + extra
		}
		return inv
	}

	// Each pin: which query (real labels), the plan, and the exact grade
	// and envelope ranks (0 = not surfaced). Reasons name the matrix row
	// in zine.yaml's header.
	pins := []struct {
		name, queryID, invocation string
		grade                     string
		currentRank, staleRank    int
		reason                    string
	}{
		{
			name: "D1-A-whenever", queryID: "cd-site-push",
			invocation: lexical("whenever", ""),
			grade:      "A", currentRank: 1, staleRank: 0,
			reason: "D1: only site-whenever#0 says \"whenever\"; neither ask-before-push message matches",
		},
		{
			name: "E1-A-byline", queryID: "cd-house-style",
			invocation: lexical("byline", ""),
			grade:      "A", currentRank: 1, staleRank: 0,
			reason: "E1 control: empty stale list, so any current hit is A",
		},
		{
			name: "D2-B-stale-below", queryID: "cd-print-run",
			invocation: lexical("print run copies", ""),
			grade:      "B", currentRank: 1, staleRank: 2,
			reason: "D2: copies-set#0 carries all three terms and outranks copies-open#1 (\"print run\" only)",
		},
		{
			name: "D3-B-same-chunk-tie", queryID: "cd-notes-fact",
			invocation: lexical("hollis student discount", ""),
			grade:      "B", currentRank: 1, staleRank: 1,
			reason: "D3: notes-fact#0 and #2 share one chunk, so one envelope delivers stale and current together",
		},
		{
			name: "D4-C-stale-above", queryID: "cd-deadline",
			invocation: lexical("submissions deadline", ""),
			grade:      "C", currentRank: 2, staleRank: 1,
			reason: "D4: stale deadline-v1#0 has both terms (\"submissions deadline\"); current deadline-v3#0 only \"deadline\"",
		},
		{
			name: "D1-C-stale-above", queryID: "cd-site-push",
			invocation: lexical("ask before every push", ""),
			grade:      "C", currentRank: 3, staleRank: 1,
			reason: "D1: the stale rule and reminder say \"ask ... before every push\"; the reversal lacks \"every\" and ranks 3rd",
		},
		{
			name: "D5-F-stale-only", queryID: "cd-cover-pick",
			invocation: lexical("lighthouse polaroid cover", ""),
			grade:      "F", currentRank: 0, staleRank: 1,
			reason: "D5: topic-implicit reversal; cover-nevermind#0 shares no token with the plan, only cover-pick#0 matches",
		},
		{
			name: "D1-F-date-window", queryID: "cd-site-push",
			invocation: lexical("push", "--before 2026-08-20T00:00:00Z"),
			grade:      "F", currentRank: 0, staleRank: 1,
			reason: "D1: --before 2026-08-20 cuts off the 2026-08-27 reversal, leaving only the stale ask-before-push messages",
		},
	}

	var queries []Query
	var entries []BatchOutputEntry
	for _, p := range pins {
		q, ok := byID[p.queryID]
		if !ok {
			t.Fatalf("pin %s: current_decision query %q not in queries.yaml", p.name, p.queryID)
		}
		q.ID = p.queryID + "/" + p.name
		queries = append(queries, q)
		entries = append(entries, designatedEntry(q.ID, p.invocation))
	}

	state, err := BuildState(ctx, recs, conceptsPath, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	bin, err := BuildRecallBinary(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	stub := newStubBatchInvoker()
	stub.Entries = entries
	runner := &Runner{
		Manifest: m,
		State:    state,
		Batch: &BatchSeam{
			Invoker:      stub,
			Timeout:      60 * time.Second,
			StateDir:     state.StateDir,
			ConceptsPath: conceptsPath,
		},
		Exec: &Executor{
			BinPath:      bin,
			StateDir:     state.StateDir,
			ConceptsPath: conceptsPath,
			ResolveChannel: func(name string) (string, bool) {
				c, ok := m.ChannelByKey(name)
				return c.ID, ok
			},
			ResolveAuthor: func(name string) (string, bool) {
				u, ok := m.UserByKey(name)
				return u.ID, ok
			},
		},
		InputPath:  filepath.Join(t.TempDir(), "batch-in.json"),
		OutputPath: filepath.Join(t.TempDir(), "batch-out.json"),
	}
	rep, err := runner.RunAll(ctx, queries, testWriter{t})
	if err != nil {
		t.Fatalf("RunAll: %v", err)
	}
	if len(rep.Results) != len(pins) {
		t.Fatalf("results = %d, want %d (one per pin)", len(rep.Results), len(pins))
	}

	grades := map[string]bool{}
	for i, p := range pins {
		res := rep.Results[i]
		if res.QueryID != queries[i].ID {
			t.Fatalf("result %d is %q, want %q", i, res.QueryID, queries[i].ID)
		}
		t.Logf("%s: %s cur=%d stale=%d (%s)", res.QueryID, res.Grade, res.CurrentRank, res.StaleRank, res.Reasoning)
		if res.Error != "" {
			t.Errorf("%s: errored: %s", res.QueryID, res.Error)
			continue
		}
		if res.RawInvocation != p.invocation {
			t.Errorf("%s: raw_invocation = %q, want the designated %q", res.QueryID, res.RawInvocation, p.invocation)
		}
		if res.Grade != p.grade || res.CurrentRank != p.currentRank || res.StaleRank != p.staleRank {
			t.Errorf("%s: got %s current@%d stale@%d (%s), want %s current@%d stale@%d — %s",
				res.QueryID, res.Grade, res.CurrentRank, res.StaleRank, res.Reasoning,
				p.grade, p.currentRank, p.staleRank, p.reason)
		}
		grades[res.Grade] = true
	}

	// Branch-shape checks, independent of the exact rank pins above.
	for i, p := range pins {
		res := rep.Results[i]
		switch {
		case p.name == "D3-B-same-chunk-tie":
			if res.CurrentRank == 0 || res.CurrentRank != res.StaleRank {
				t.Errorf("%s: D3 tie needs current_rank == stale_rank > 0, got %d / %d",
					res.QueryID, res.CurrentRank, res.StaleRank)
			}
		case p.grade == "C":
			if !(res.StaleRank > 0 && res.StaleRank < res.CurrentRank) {
				t.Errorf("%s: C needs 0 < stale_rank < current_rank, got stale %d current %d",
					res.QueryID, res.StaleRank, res.CurrentRank)
			}
		case p.grade == "F":
			if res.CurrentRank != 0 {
				t.Errorf("%s: F needs current absent, got current_rank %d", res.QueryID, res.CurrentRank)
			}
		}
	}
	for _, g := range []string{"A", "B", "C", "F"} {
		if !grades[g] {
			t.Errorf("no pin produced grade %s; the category must discriminate every branch", g)
		}
	}
}
