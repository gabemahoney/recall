package testkit

// Tests: testkit query-runner mechanics (t3.o7w.co.f3.5k).
//
// This file exercises RunEntry / RunAll on SYNTHETIC in-memory
// QueryEntry values so failure paths are driven by deliberately-wrong
// expectations, never by corrupting the shipped testdata. Every entry
// runs against a freshly-loaded corpus through core.Query — the same
// entry point every binding uses — so a failure here points at the
// runner's evaluate/report logic, not at core.
//
// Coverage:
//   - RunEntry passes on match for each ordering mode (exact, set,
//     empty), including empty-on-empty (not a vacuous skip).
//   - RunEntry fails with a diagnostic that names the entry, its file,
//     and the specific violation (missing IDs, order-violation
//     position, non-empty result under OrderingEmpty).
//   - Envelopes / GotIDs / GotExternalIDs are populated 1:1 with the
//     core result so callers can layer stronger assertions.
//   - RunAll surfaces every entry's result in input order.
//   - RunEntriesInCategory is the "load + run" convenience the E16
//     gate will wrap; a smoke check here catches a wiring regression
//     without duplicating the acceptance suite.
//
// The dynamic acceptance test that runs EVERY shipped lexical entry
// lives at test/acceptance/queries_lexical_test.go per SR-10.3.
// testkit/lexical_fixtures_test.go already smoke-runs the lexical
// entries in-package; the top-level acceptance suite is the release
// gate form.

import (
	"context"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
)

// browseSecEntry constructs a browse QueryEntry over ChannelSecTriageRing
// with a specified ordering and expected external-ID list. Consumers
// populate the resolved Expected.ItemIDs from a Handle so the entry is
// "loader-shaped" without needing a fixture file.
//
// A browse-mode entry is preferable to a lexical one here because the
// returned envelope order is fully determined by (timestamp, id) — the
// runner tests need predictable positions to make "position N" style
// diagnostics assertable.
func browseSecEntry(t *testing.T, h *Handle, name string, k int, ordering QueryOrdering, expectedExt []string) QueryEntry {
	t.Helper()
	ids := make([]int64, 0, len(expectedExt))
	for _, ext := range expectedExt {
		it, ok := h.Items[ext]
		if !ok {
			t.Fatalf("browseSecEntry: unknown external ID %q for entry %q", ext, name)
		}
		ids = append(ids, it.ID)
	}
	return QueryEntry{
		File:     "synthetic/mechanics.jsonl",
		Line:     1,
		Category: "synthetic",
		Name:     name,
		Mode:     coretype.RetrievalModeBrowse,
		K:        k,
		FilterSpec: core.FilterSpec{
			Source: SourceSlackfake,
			Scope:  ChannelSecTriageRing,
		},
		Expected: ExpectedResult{
			Ordering: ordering,
			Items:    expectedExt,
			ItemIDs:  ids,
		},
	}
}

// secNewestFirst is the deterministic newest-first return order for a
// scope=sec-triage-ring browse. Every corpus_test / browse fixture
// pins the same order (timestamp DESC, id DESC in the store), so it's
// safe to hard-code here — a corpus edit that perturbed this order
// would trip the corpus tests first.
var secNewestFirst = []string{
	ItemSecVulnReport,
	ItemSecTokenRotate,
	ItemSecTeamLunch,
	ItemSecTeamRetro,
}

// -----------------------------------------------------------------------
// Pass paths
// -----------------------------------------------------------------------

func TestRunEntry_ExactOrderingPasses(t *testing.T) {
	h := Load(t)
	entry := browseSecEntry(t, h, "sec-exact-pass", 4, OrderingExact, secNewestFirst)
	res := RunEntry(context.Background(), h, entry)
	if !res.Passed {
		t.Fatalf("RunEntry(exact): want pass, got failure: %s", res.FailureMessage)
	}
	if res.FailureMessage != "" {
		t.Errorf("Passed=true but FailureMessage=%q", res.FailureMessage)
	}
	if len(res.Envelopes) != 4 {
		t.Errorf("Envelopes len = %d, want 4", len(res.Envelopes))
	}
	if len(res.GotIDs) != len(res.Envelopes) {
		t.Errorf("GotIDs len = %d, Envelopes len = %d — must be 1:1", len(res.GotIDs), len(res.Envelopes))
	}
	if len(res.GotExternalIDs) != len(res.Envelopes) {
		t.Errorf("GotExternalIDs len = %d, Envelopes len = %d — must be 1:1",
			len(res.GotExternalIDs), len(res.Envelopes))
	}
	// Positional round-trip: the mapper should reconstruct the same
	// external IDs the corpus authored.
	for i, ext := range secNewestFirst {
		if res.GotExternalIDs[i] != ext {
			t.Errorf("GotExternalIDs[%d] = %q, want %q", i, res.GotExternalIDs[i], ext)
		}
	}
}

func TestRunEntry_ExactAllowsTrailingExtras(t *testing.T) {
	// Documented contract: exact ordering pins the top-N prefix, and
	// trailing envelopes below the pinned prefix are permitted. Assert
	// that contract holds by expecting a 2-item prefix under k=4.
	h := Load(t)
	entry := browseSecEntry(t, h, "sec-exact-prefix", 4, OrderingExact, secNewestFirst[:2])
	res := RunEntry(context.Background(), h, entry)
	if !res.Passed {
		t.Fatalf("RunEntry(exact-prefix): want pass, got failure: %s", res.FailureMessage)
	}
	if len(res.Envelopes) != 4 {
		t.Errorf("Envelopes len = %d, want 4 (trailing extras must not affect pass)", len(res.Envelopes))
	}
}

func TestRunEntry_SetMembershipPasses(t *testing.T) {
	h := Load(t)
	// Order intentionally different from newest-first so the pass depends
	// on set semantics, not on positional coincidence.
	entry := browseSecEntry(t, h, "sec-set-pass", 4, OrderingSet,
		[]string{ItemSecTeamLunch, ItemSecTokenRotate})
	res := RunEntry(context.Background(), h, entry)
	if !res.Passed {
		t.Fatalf("RunEntry(set): want pass, got failure: %s", res.FailureMessage)
	}
}

func TestRunEntry_EmptyPassesOnEmptyResult(t *testing.T) {
	h := Load(t)
	// Filter that guarantees zero results without corrupting the corpus:
	// scope=sec-triage-ring intersected with a Pairs predicate whose key
	// no corpus item carries (unknown key → empty result per SR-1.6).
	entry := QueryEntry{
		File: "synthetic/mechanics.jsonl", Line: 1, Category: "synthetic",
		Name: "sec-empty-pass",
		Mode: coretype.RetrievalModeBrowse,
		K:    4,
		FilterSpec: core.FilterSpec{
			Source: SourceSlackfake,
			Scope:  ChannelSecTriageRing,
			Pairs:  []core.KV{{Key: "no-such-key", Value: "no-such-value"}},
		},
		Expected: ExpectedResult{Ordering: OrderingEmpty},
	}
	res := RunEntry(context.Background(), h, entry)
	if !res.Passed {
		t.Fatalf("RunEntry(empty-pass): want pass, got failure: %s", res.FailureMessage)
	}
	if len(res.Envelopes) != 0 {
		t.Errorf("Envelopes len = %d, want 0 — filter setup wrong or corpus edited",
			len(res.Envelopes))
	}
}

// -----------------------------------------------------------------------
// Failure paths — deliberately-wrong synthetic entries. None of these
// mutate real testdata.
// -----------------------------------------------------------------------

func TestRunEntry_ExactWrongPositionFails(t *testing.T) {
	h := Load(t)
	// Swap positions 1 and 2 in the expected order.
	wrong := []string{
		ItemSecVulnReport,
		ItemSecTeamLunch, // swapped with ItemSecTokenRotate
		ItemSecTokenRotate,
		ItemSecTeamRetro,
	}
	entry := browseSecEntry(t, h, "sec-exact-wrong-pos", 4, OrderingExact, wrong)
	res := RunEntry(context.Background(), h, entry)
	if res.Passed {
		t.Fatalf("RunEntry(exact-wrong-pos): want failure, got pass")
	}
	msg := res.FailureMessage
	// Entry name and file:line MUST appear so the operator can find the
	// offending entry.
	if !strings.Contains(msg, entry.Name) {
		t.Errorf("failure %q does not name entry %q", msg, entry.Name)
	}
	if !strings.Contains(msg, entry.File) {
		t.Errorf("failure %q does not name file %q", msg, entry.File)
	}
	// Position 1 is the first mismatch (0-based).
	if !strings.Contains(msg, "position 1") {
		t.Errorf("failure %q does not name mismatch position 1", msg)
	}
	// Both want and got prints must be present so the diff is legible.
	if !strings.Contains(msg, "want:") || !strings.Contains(msg, "got:") {
		t.Errorf("failure %q missing want/got labels", msg)
	}
}

func TestRunEntry_ExactShorterResultFails(t *testing.T) {
	h := Load(t)
	// Expect a 4-item exact prefix under k=1 → core returns 1 envelope.
	entry := browseSecEntry(t, h, "sec-exact-short", 1, OrderingExact, secNewestFirst)
	res := RunEntry(context.Background(), h, entry)
	if res.Passed {
		t.Fatalf("RunEntry(exact-short): want failure, got pass")
	}
	msg := res.FailureMessage
	if !strings.Contains(msg, "prefix") {
		t.Errorf("failure %q does not mention exact-order prefix expectation", msg)
	}
	if !strings.Contains(msg, "only 1 envelope") {
		t.Errorf("failure %q does not report short envelope count", msg)
	}
}

func TestRunEntry_SetMissingIDsFails(t *testing.T) {
	h := Load(t)
	// Include ItemInfraOncallBoot: it's a real corpus item so ItemIDs
	// resolution works, but the sec-scope filter excludes it — so the
	// runner must report it as missing.
	missing := []string{ItemSecVulnReport, ItemInfraOncallBoot}
	entry := browseSecEntry(t, h, "sec-set-missing", 4, OrderingSet, missing)
	res := RunEntry(context.Background(), h, entry)
	if res.Passed {
		t.Fatalf("RunEntry(set-missing): want failure, got pass")
	}
	msg := res.FailureMessage
	if !strings.Contains(msg, entry.Name) {
		t.Errorf("failure %q does not name entry", msg)
	}
	if !strings.Contains(msg, "missing") {
		t.Errorf("failure %q does not use the word 'missing'", msg)
	}
	if !strings.Contains(msg, ItemInfraOncallBoot) {
		t.Errorf("failure %q does not name the specific missing external ID %q",
			msg, ItemInfraOncallBoot)
	}
	// The already-present ID must NOT show up in the missing list.
	// Verify by locating the "missing: [...]" segment and checking its
	// contents.
	if i := strings.Index(msg, "missing: ["); i >= 0 {
		tail := msg[i:]
		if end := strings.Index(tail, "]"); end > 0 {
			segment := tail[:end]
			if strings.Contains(segment, ItemSecVulnReport) {
				t.Errorf("missing segment %q wrongly includes ID that WAS returned", segment)
			}
		}
	}
}

func TestRunEntry_EmptyFailsLoudlyOnNonEmptyResult(t *testing.T) {
	h := Load(t)
	// Filter that DOES return items but expectation asserts empty.
	entry := QueryEntry{
		File: "synthetic/mechanics.jsonl", Line: 1, Category: "synthetic",
		Name: "sec-empty-fails-loud",
		Mode: coretype.RetrievalModeBrowse,
		K:    4,
		FilterSpec: core.FilterSpec{
			Source: SourceSlackfake,
			Scope:  ChannelSecTriageRing,
		},
		Expected: ExpectedResult{Ordering: OrderingEmpty},
	}
	res := RunEntry(context.Background(), h, entry)
	if res.Passed {
		t.Fatalf("RunEntry(empty-fails-loud): want failure, got pass — expected-empty must not silently accept results")
	}
	msg := res.FailureMessage
	if !strings.Contains(msg, "expected empty") {
		t.Errorf("failure %q does not describe the expected-empty violation", msg)
	}
	// The failure must enumerate what was actually returned so the
	// operator can see what leaked in.
	for _, ext := range secNewestFirst {
		if !strings.Contains(msg, ext) {
			t.Errorf("failure %q does not name returned external ID %q", msg, ext)
		}
	}
}

// -----------------------------------------------------------------------
// RunAll + convenience-entry-point wiring
// -----------------------------------------------------------------------

func TestRunAll_ReportsAllEntriesInInputOrder(t *testing.T) {
	h := Load(t)
	pass := browseSecEntry(t, h, "runall-pass", 4, OrderingExact, secNewestFirst)
	fail := browseSecEntry(t, h, "runall-fail", 4, OrderingExact,
		[]string{ItemSecTokenRotate, ItemSecVulnReport, ItemSecTeamLunch, ItemSecTeamRetro})

	results := RunAll(context.Background(), h, []QueryEntry{pass, fail})
	if len(results) != 2 {
		t.Fatalf("RunAll: got %d results, want 2", len(results))
	}
	if !results[0].Passed {
		t.Errorf("results[0] should pass: %s", results[0].FailureMessage)
	}
	if results[1].Passed {
		t.Errorf("results[1] should fail")
	}
	if results[0].Entry.Name != "runall-pass" || results[1].Entry.Name != "runall-fail" {
		t.Errorf("RunAll reordered inputs: %q, %q",
			results[0].Entry.Name, results[1].Entry.Name)
	}
}

// -----------------------------------------------------------------------
// Semantic runner preconditions (E3).
// -----------------------------------------------------------------------

// TestRunEntry_SemanticNoEmbedderFailsClearly asserts the runner
// surfaces "missing embedder" as a RunResult failure that names the
// entry, its file, and the WithRunEmbedder / EmbedderOptions escape
// hatches — not as a panic or a mysterious core error.
func TestRunEntry_SemanticNoEmbedderFailsClearly(t *testing.T) {
	h := Load(t) // no Embedder configured
	entry := QueryEntry{
		File: "synthetic/mechanics.jsonl", Line: 1, Category: "synthetic",
		Name: "sem-no-embedder",
		Mode: coretype.RetrievalModeSemantic,
		Text: ConceptQueryCostSurprise,
		K:    5,
		Expected: ExpectedResult{
			Ordering: OrderingSet,
			Items:    []string{ItemInfraCostAlert},
			ItemIDs:  []int64{h.Item(ItemInfraCostAlert).ID},
		},
	}
	res := RunEntry(context.Background(), h, entry)
	if res.Passed {
		t.Fatalf("want failure for semantic entry without embedder")
	}
	msg := res.FailureMessage
	if !strings.Contains(msg, "Embedder") {
		t.Errorf("failure %q does not mention Embedder", msg)
	}
	if !strings.Contains(msg, entry.Name) || !strings.Contains(msg, entry.File) {
		t.Errorf("failure %q does not name entry+file", msg)
	}
}

// TestRunEntry_SemanticUndrainedQueueFailsClearly asserts the drained-
// queue precondition: a semantic entry against a Load whose embed queue
// still has pending rows must fail with a message that says so
// (naming the counts) rather than silently returning a wrong ranking.
func TestRunEntry_SemanticUndrainedQueueFailsClearly(t *testing.T) {
	ct, err := NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	// Embedder configured, but Drain intentionally omitted — the queue
	// carries every embed row still pending.
	h := Load(t, Options{
		Embedder: &EmbedderOptions{Kind: EmbedderFake, ConceptTable: ct},
	})
	entry := QueryEntry{
		File: "synthetic/mechanics.jsonl", Line: 1, Category: "synthetic",
		Name: "sem-undrained",
		Mode: coretype.RetrievalModeSemantic,
		Text: ConceptQueryCostSurprise,
		K:    5,
		Expected: ExpectedResult{
			Ordering: OrderingSet,
			Items:    []string{ItemInfraCostAlert},
			ItemIDs:  []int64{h.Item(ItemInfraCostAlert).ID},
		},
	}
	res := RunEntry(context.Background(), h, entry)
	if res.Passed {
		t.Fatalf("want failure for semantic entry against undrained queue")
	}
	if !strings.Contains(res.FailureMessage, "drained-queue precondition") {
		t.Errorf("failure %q does not name drained-queue precondition", res.FailureMessage)
	}
}

// TestRunEntry_SemanticPassesWhenDrained is the happy path: fake
// embedder + DrainFull + a set-membership semantic entry passes.
func TestRunEntry_SemanticPassesWhenDrained(t *testing.T) {
	ct, err := NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	h := Load(t, Options{
		Embedder: &EmbedderOptions{Kind: EmbedderFake, ConceptTable: ct},
		Drain:    &DrainOptions{Mode: DrainFull},
	})
	ids := make([]int64, 0, len(ClusterCostSurpriseIDs))
	for _, ext := range ClusterCostSurpriseIDs {
		ids = append(ids, h.Item(ext).ID)
	}
	entry := QueryEntry{
		File: "synthetic/mechanics.jsonl", Line: 1, Category: "synthetic",
		Name: "sem-drained-set-pass",
		Mode: coretype.RetrievalModeSemantic,
		Text: ConceptQueryCostSurprise,
		K:    10,
		Expected: ExpectedResult{
			Ordering: OrderingSet,
			Items:    append([]string(nil), ClusterCostSurpriseIDs...),
			ItemIDs:  ids,
		},
	}
	res := RunEntry(context.Background(), h, entry)
	if !res.Passed {
		t.Fatalf("want pass, got failure: %s", res.FailureMessage)
	}
}

func TestRunEntriesInCategory_WiresLoadAndRun(t *testing.T) {
	// This is a smoke check that the convenience entry point loads the
	// requested category and executes it end-to-end. The dynamic
	// enumeration + full-suite pass assertion lives in the top-level
	// acceptance test (SR-10.3); here we only guard the wiring.
	h := Load(t)
	results := RunEntriesInCategory(context.Background(), t, h, "lexical")
	if len(results) == 0 {
		t.Fatalf("RunEntriesInCategory(lexical): zero results — either no lexical entries shipped or category-name drift")
	}
	for _, r := range results {
		if r.Entry.Category != "lexical" {
			t.Errorf("result for %s has Category=%q, want lexical",
				r.Entry.Name, r.Entry.Category)
		}
	}
}
