//go:build release

package acceptance

// Release-tier negative gate-proof (Epic E16 / t3.o7w.yr.qt.8g).
//
// # Purpose
//
// The release suite must be demonstrably blocking: an entry whose
// expected set is perturbed to include a synthetic, provably-absent
// item ID MUST fail the runner. This test proves that mechanically —
// without touching any on-disk fixture (design decision D3) — so a
// future runner regression that silently accepted every expected set
// would surface HERE rather than as a green release gate on a broken
// gate.
//
// # Shape
//
// 1. Bring up the release harness (no fault proxies needed — the
//    gate-proof test does not manipulate backends), load and drain the
//    corpus, load queries, pick one representative RANKED entry (a
//    lexical entry ordered by "set"; ordering=set is the highest-signal
//    predicate for a "make one expected ID absent" perturbation because
//    the runner reports missing IDs directly).
// 2. Clone that entry IN MEMORY, mutate ExpectedResult.ItemIDs / Items
//    to replace one ID with a synthetic negative sentinel that cannot
//    match any store row.
// 3. Run the perturbed clone through testkit.RunEntry — the runner
//    returns a RunResult with FailureMessage populated. The runner
//    does NOT propagate failure to the outer *testing.T (RunEntry is
//    an ordinary function returning a struct; no TB is threaded
//    through), so a "non-failure-propagating runner call" is the
//    default here — no shim needed.
// 4. Assert res.Passed == false. Structuring the assertion this way
//    means a hypothetical never-failing runner (one that always
//    returned Passed=true) would make this test itself fail — the
//    "gate-proof self-check" the ticket asks for.
//
// # Non-goals
//
// No on-disk fixture is mutated. The clone is a local variable; the
// embedded FS is untouched.

import (
	"context"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/testkit"
)

// syntheticAbsentItemID is a negative int64 sentinel that cannot match
// any store row (the store's autoincrement PK is monotonically
// positive). Kept as an unexported constant so a reader sees the
// intent at the call site.
const syntheticAbsentItemID int64 = -0x7777_7777_7777

// syntheticAbsentExternalID is the human-readable label used in the
// perturbed entry's Items slice — cosmetic (only surfaces in the
// runner's failure message) but distinctive so the diagnostic on a
// gate-proof self-check regression is unambiguous.
const syntheticAbsentExternalID = "corp-gate-proof-synthetic-absent-id-do-not-add"

// TestReleaseGateProof_PerturbedExpectedFails proves the release
// runner detects an in-memory perturbation of a representative ranked
// entry. See the file-level comment for the design.
func TestReleaseGateProof_PerturbedExpectedFails(t *testing.T) {
	fh, err := testkit.StartReleaseServeWithFaultProxies(t, testkit.ReleaseHarnessOptions{})
	if err != nil {
		t.Fatalf("StartReleaseServeWithFaultProxies: %v", err)
	}
	ctx := context.Background()
	if err := testkit.LoadAndDrainCorpus(ctx, t, fh.ReleaseHarness, testkit.LoadAndDrainOptions{}); err != nil {
		t.Fatalf("LoadAndDrainCorpus: %v", err)
	}
	qh := testkit.OpenReleaseQueryHandle(t, fh.ReleaseHarness)
	entries := testkit.LoadQueries(t, qh)

	// Pick the first ordering=set entry from the LEXICAL category — a
	// deterministic ordering + a query mode that does not require an
	// embedder. Lexical/exact_token.jsonl's positive entry is the
	// canonical example; picking the first match makes the test
	// resilient to a category-file rename.
	var base *testkit.QueryEntry
	for i := range entries {
		e := entries[i]
		if e.Category == "lexical" &&
			e.Expected.Ordering == testkit.OrderingSet &&
			len(e.Expected.ItemIDs) >= 2 {
			base = &e
			break
		}
	}
	if base == nil {
		t.Fatalf("gate-proof: no lexical ordering=set entry with >=2 expected IDs found — the corpus/query fixtures regressed and this test cannot construct a perturbation")
	}

	// Deep-copy the expected slices so the mutation does not leak into
	// the shared entries slice (a subsequent test reading the same
	// entries would otherwise see the poisoned expected set).
	perturbed := *base
	perturbed.Expected.ItemIDs = append([]int64(nil), base.Expected.ItemIDs...)
	perturbed.Expected.Items = append([]string(nil), base.Expected.Items...)

	// Replace the first required ID with the synthetic absent sentinel.
	// Ordering=set means missing IDs are reported directly by the
	// runner's set-membership predicate, so the failure message will
	// name the synthetic ID — an unambiguous signal for a diagnostic.
	perturbed.Expected.ItemIDs[0] = syntheticAbsentItemID
	perturbed.Expected.Items[0] = syntheticAbsentExternalID
	perturbed.Name = base.Name + "__gate_proof_perturbed"

	res := testkit.RunEntry(ctx, qh, perturbed)

	// The gate-proof: a runner that correctly detects the perturbation
	// MUST report Passed=false. A hypothetical never-failing runner
	// (one that always returned Passed=true) would fail this assertion
	// — that is the self-check the ticket requires.
	if res.Passed {
		t.Fatalf("gate-proof: runner reported Passed=true on a perturbed expected set — the release gate is not blocking, or a runner regression silently accepts absent IDs.\n  perturbed entry: %s\n  synthetic ID: %d (%s)",
			perturbed.Name, syntheticAbsentItemID, syntheticAbsentExternalID)
	}

	// Belt-and-braces: the runner's failure message must reference the
	// synthetic sentinel — if it doesn't, some other pathology caused
	// the failure and the gate-proof did not actually prove what it
	// claims to have proved.
	if !strings.Contains(res.FailureMessage, syntheticAbsentExternalID) {
		t.Fatalf("gate-proof: runner failed but the failure message does not mention the synthetic ID (%q). Some other failure masked the perturbation.\n  message: %s",
			syntheticAbsentExternalID, res.FailureMessage)
	}
}
