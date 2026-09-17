package main

// End-to-end CLI tests for `recall query <text> --mode hybrid`
// (t3.o7w.id.co.8t CLI-smoke leg). Drives Execute in-process against a
// testkit-loaded state directory with the fake backend wired through
// the same env-var seam the E3 semantic CLI tests use — extends the
// precedent set by query_semantic_e2e_test.go and
// query_lexical_e2e_test.go.
//
// Pins covered:
//   - `--mode hybrid` with `--json` routes to the fused path: exit 0,
//     mode=hybrid on every envelope, HybridTrioExpectedIDs all present
//     in the top-k (SR-5.1 hybrid dispatch reachable end-to-end from
//     the CLI surface, not just from core.Query in-process).
//
// Suffix H keeps helpers clear of the E1 (B), E2 (L), and E3 (S/M)
// suffixes in the same package.

import (
	"testing"

	"github.com/gabemahoney/recall/testkit"
)

// TestQueryHybridE2E_ModeHybridJSONReachesTrio pins the SR-10.4 three-
// hit-kinds acceptance from the CLI surface: `recall query
// <HybridQueryText> --mode hybrid --json` returns a JSON envelope
// stream whose top-k contains every HybridTrioExpectedIDs member, with
// mode=hybrid on each envelope. If the CLI silently fell through to a
// single-leg mode, at least one trio member would be missing — the two
// baselines pinned in the acceptance suite ({A,C} for semantic and
// {B,C} for lexical) each drop one of the three.
func TestQueryHybridE2E_ModeHybridJSONReachesTrio(t *testing.T) {
	isolate(t)
	primeFakeEmbedderEnvM(t)
	h := loadFakeDrainedForCLI(t)

	code, stdout, stderr := run(t,
		"--state-dir", h.StateDir,
		"query", testkit.HybridQueryText,
		"--mode", "hybrid",
		// Top-20 pin (deep-fusion decision, /tmp/hybrid-mode-analysis.md):
		// the CLI paginates at the cursor-frozen maxTotal depth, and deep
		// RRF places the conceptual-only trio member ~rank 14 on the seed
		// corpus. PRD says "within its top results" — unnumbered.
		"--k", "20",
		"--json",
	)
	if code != 0 {
		t.Fatalf("hybrid CLI: exit %d. stderr=%q", code, stderr)
	}
	envs := unmarshalQueryPage(t, stdout)
	if len(envs) == 0 {
		t.Fatalf("hybrid CLI: 0 envelopes; expected trio in top-k")
	}
	got := make(map[int64]struct{}, len(envs))
	for i, e := range envs {
		got[itemIDFromEnvelopeB(e)] = struct{}{}
		mode, ok := e["mode"].(string)
		if !ok || mode != "hybrid" {
			t.Errorf("envelope[%d].mode = %v (%T), want \"hybrid\"", i, e["mode"], e["mode"])
		}
	}
	for _, ext := range testkit.HybridTrioExpectedIDs {
		want := h.Item(ext).ID
		if _, ok := got[want]; !ok {
			t.Errorf("hybrid CLI: trio member (id=%d) missing from top-%d envelopes", want, len(envs))
		}
	}
}
