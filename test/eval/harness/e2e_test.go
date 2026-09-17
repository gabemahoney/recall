package harness

// End-to-end smoke over the REAL corpus and the REAL recall CLI, with
// a stub planner supplying fixed plans (so the test needs no LLM
// backend). This validates the whole pipeline the eval runs on:
// slack-mapper ingest → fake-embedder drain → CLI query on all modes →
// permalink→ts recovery → grading.

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/gabemahoney/recall/test/eval/corpusfmt"
)

// stubPlanner returns canned plans per question.
type stubPlanner struct{ plans map[string]Plan }

func (s *stubPlanner) Name() string { return "stub" }
func (s *stubPlanner) PlanQuery(_ context.Context, question string) (Plan, error) {
	p, ok := s.plans[question]
	if !ok {
		return Plan{}, contextError(question)
	}
	return p, nil
}

type contextError string

func (e contextError) Error() string { return "stub planner: no plan for question: " + string(e) }

func TestEndToEndWithStubPlanner(t *testing.T) {
	if testing.Short() {
		t.Skip("e2e smoke builds the CLI and ingests the full corpus")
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

	state, err := BuildState(ctx, recs, conceptsPath, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if state.SkippedDM == 0 {
		t.Fatal("expected DM records to be skipped by the slack mapper")
	}
	if state.EmbeddedRows != state.Ingested {
		t.Fatalf("embedded %d rows for %d items", state.EmbeddedRows, state.Ingested)
	}

	bin, err := BuildRecallBinary(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	exec := &Executor{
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
	}

	// Three fixed queries, one per pipeline shape: exact-token lexical
	// (single-item exact match), filtered browse recency, and a
	// content_check over a semantic query.
	queries := []Query{
		{
			ID: "econnrefused", Category: "exact-token",
			Question: "Find the message containing the exact error connect ECONNREFUSED 127.0.0.1:5432",
			Expected: Expected{Kind: "item_set", ItemIDs: []string{"1788885962.000069"}},
		},
		{
			ID: "dana-latest", Category: "recency",
			Question: "Show me Dana's most recent post",
			Expected: Expected{Kind: "item_set", ItemIDs: []string{"1789149930.000809"}},
		},
		{
			ID: "crate-training", Category: "semantic-topic",
			Question: "Any advice on crate training a puppy?",
			Expected: Expected{Kind: "content_check", MustContain: []string{"crate", "biscuit"}},
		},
	}
	planner := &stubPlanner{plans: map[string]Plan{
		queries[0].Question: {Mode: "lexical", Text: "ECONNREFUSED 127.0.0.1:5432", Channel: "dev-help", K: 1},
		queries[1].Question: {Mode: "browse", Author: "dana", K: 1},
		queries[2].Question: {Mode: "semantic", Text: "crate training puppy advice", Channel: "dogs", K: 8},
	}}

	runner := &Runner{Manifest: m, State: state, Planner: planner, Exec: exec}
	rep := runner.RunAll(ctx, queries, testWriter{t})

	if rep.Transport != "cli" || rep.PlannerBackend != "stub" {
		t.Fatalf("report header = %+v", rep)
	}
	for _, res := range rep.Results {
		if res.Error != "" {
			t.Fatalf("query %s errored: %s", res.QueryID, res.Error)
		}
		if res.Grade != "A" {
			t.Errorf("query %s graded %s (%s) — plans are hand-picked, expected A", res.QueryID, res.Grade, res.Reasoning)
		}
	}
	if rep.Rollup["A"] != len(queries) {
		t.Fatalf("rollup = %v", rep.Rollup)
	}

	// Negative fixture: a DM decoy must be unreachable. The DM corpus
	// mentions pork chops; a whole-corpus lexical query must never
	// return a ts belonging to the DM channel.
	envs, _, err := exec.Run(ctx, Plan{Mode: "lexical", Text: "pork chops", K: 50})
	if err != nil {
		t.Fatal(err)
	}
	dmScope, _ := m.ChannelByKey("dm-alice-bob")
	for _, e := range envs {
		if e.Scope == dmScope.ID {
			t.Fatalf("DM content leaked into results: %+v", e)
		}
	}
}

type testWriter struct{ t *testing.T }

func (w testWriter) Write(p []byte) (int, error) {
	w.t.Log(string(p))
	return len(p), nil
}

func absPath(t *testing.T, rel string) (string, error) {
	t.Helper()
	return filepath.Abs(rel)
}
