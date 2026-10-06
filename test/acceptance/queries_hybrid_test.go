package acceptance

// Scope of this file: the E4 hybrid twin of queries_semantic_test.go and
// queries_lexical_test.go. It dynamically enumerates every shipped
// hybrid entry under testkit/testdata/queries/hybrid/ and runs each
// through the shared testkit runner (SR-10.4 three-hit-kinds mechanical
// gate), then layers on the behavioral assertions the runner's
// schema cannot express (must-NOT-contain, pre-fusion filter, browse-
// singleton equivalence for empty-text mode=hybrid).
//
// Regression coverage for pure semantic and pure lexical modes is
// provided by the sibling suites (queries_semantic_test.go's
// TestAcceptance_AllSemanticQueriesPass and queries_lexical_test.go's
// TestAcceptance_AllLexicalQueriesPass); we deliberately do NOT
// duplicate that coverage here. In addition, this file drives the same
// HybridQueryText through the pure semantic and pure lexical dispatch
// paths directly (TestAcceptance_HybridBothLegsAndNegatives) to prove
// hybrid draws items each pure leg would miss.
//
// The suite uses testkit.EmbedderFake + DrainFull only — the unit tier
// runs with no TEI process and no GPU. All corpus identity is reached
// through testkit constants + Handle.Item so SR-10.1 lint stays green.

import (
	"context"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit"
)

// loadHybridHandle mirrors loadSemanticHandle / loadAnnotationHandle:
// hybrid dispatches through both semantic and lexical legs, so the
// harness needs a wired embedder + a fully-drained embed queue (the
// semantic leg reads the vec0 index built by the embed worker).
func loadHybridHandle(t *testing.T) *testkit.Handle {
	t.Helper()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("testkit.NewFakeConceptTable: %v", err)
	}
	return testkit.Load(t, testkit.Options{
		Embedder: &testkit.EmbedderOptions{
			Kind:         testkit.EmbedderFake,
			ConceptTable: ct,
		},
		Drain: &testkit.DrainOptions{Mode: testkit.DrainFull},
	})
}

// TestAcceptance_AllHybridQueriesPass is the E4 release-gate form of
// the SR-10.4 three-hit-kinds criterion. It runs every shipped entry
// under testkit/testdata/queries/hybrid/ as a t.Run subtest so a single
// failure names the exact entry and its file:line origin without
// masking the rest. The shipped set includes the load-bearing
// hybrid positive entry (containment of A, B, C) and two mode-baseline
// entries (semantic-baseline: {A,C}; lexical-baseline: {B,C}) that
// lock the positive halves of the three-hit-kinds contract. The
// negative halves ("pure-semantic ∌ B" and "pure-lexical ∌ A") are
// asserted in TestAcceptance_HybridBothLegsAndNegatives below since
// the runner's expected.set grammar cannot express must-NOT-contain.
func TestAcceptance_AllHybridQueriesPass(t *testing.T) {
	t.Parallel()
	h := loadHybridHandle(t)
	entries := testkit.LoadQueriesInCategory(t, h, "hybrid")
	if len(entries) == 0 {
		t.Fatalf("no hybrid entries loaded — either the fixture directory regressed or category-name drift")
	}
	ctx := context.Background()
	for _, e := range entries {
		e := e
		t.Run(e.Name, func(t *testing.T) {
			res := testkit.RunEntry(ctx, h, e)
			if !res.Passed {
				t.Errorf("%s", res.FailureMessage)
			}
		})
	}
}

// hybridQueryIDSet runs HybridQueryText through core.Query in the given
// mode against the given handle+filter and returns the resulting top-k
// as a set of internal item IDs. Extracted because every behavioral
// assertion below needs exactly this shape (mode-varying, everything
// else fixed) and a copy/paste would drift.
func hybridQueryIDSet(
	t *testing.T,
	ctx context.Context,
	h *testkit.Handle,
	mode coretype.RetrievalMode,
	filter core.Filter,
	text string,
) (map[int64]struct{}, []coretype.Envelope) {
	t.Helper()
	envs, err := core.Query(ctx, h.Store, core.QueryRequest{
		Filter: filter,
		K:      10,
		Text:   text,
		Mode:   mode,
	}, testkit.OpenVisibility, core.WithEmbedder(h.Embedder))
	if err != nil {
		t.Fatalf("core.Query mode=%q text=%q: %v", string(mode), text, err)
	}
	set := make(map[int64]struct{}, len(envs))
	for _, e := range envs {
		if len(e.Constituents) == 0 {
			continue
		}
		set[e.Constituents[0].ItemID] = struct{}{}
	}
	return set, envs
}

// TestAcceptance_HybridBothLegsAndNegatives is the SR-10.4 both-legs
// pin the runner schema cannot express. Pure-semantic top-k for
// HybridQueryText must NOT contain B (HybridTrioBLexicalOnly activates
// no concept — semantic dispatch cannot surface it); pure-lexical top-k
// must NOT contain A (HybridTrioAConceptualOnly carries no TokenHybrid
// — FTS5 cannot surface it). Fused hybrid top-k must contain all three,
// proving the fusion drew ≥1 item from each leg that the other leg
// could not have surfaced on its own.
func TestAcceptance_HybridBothLegsAndNegatives(t *testing.T) {
	t.Parallel()
	h := loadHybridHandle(t)
	ctx := context.Background()
	f, err := core.NewFilter(core.FilterSpec{})
	if err != nil {
		t.Fatalf("core.NewFilter: %v", err)
	}

	sem, _ := hybridQueryIDSet(t, ctx, h, coretype.RetrievalModeSemantic, f, testkit.HybridQueryText)
	lex, _ := hybridQueryIDSet(t, ctx, h, coretype.RetrievalModeLexical, f, testkit.HybridQueryText)
	hyb, _ := hybridQueryIDSet(t, ctx, h, coretype.RetrievalModeHybrid, f, testkit.HybridQueryText)

	idA := h.Item(testkit.HybridTrioAConceptualOnly).ID
	idB := h.Item(testkit.HybridTrioBLexicalOnly).ID
	idC := h.Item(testkit.HybridTrioCBoth).ID

	// Hybrid top-k contains every trio member (positive form of SR-10.4).
	for _, tup := range []struct {
		label string
		id    int64
	}{{"A", idA}, {"B", idB}, {"C", idC}} {
		if _, ok := hyb[tup.id]; !ok {
			t.Errorf("hybrid top-k missing trio member %s (id=%d)", tup.label, tup.id)
		}
	}

	// Negative-containment assertions (must-NOT-contain — the halves the
	// runner cannot mechanically assert through expected.set).
	//
	// Note on the pure-lexical branch: HybridQueryText is a multi-token
	// query and pure `--mode lexical` retains E2's implicit-AND FTS5
	// semantics (see TestAcceptance_HybridPureLexicalMultiTokenIsAND
	// below). Under AND, no corpus item carries every token of
	// HybridQueryText, so `lex` is empty and this assertion holds
	// vacuously — that vacuity is itself the correct pinned behavior
	// for pure lexical, and the both-legs contract further down is
	// what proves hybrid does not degenerate to the same empty set.
	if _, ok := sem[idB]; ok {
		t.Errorf("pure-semantic top-k for HybridQueryText must NOT contain B (lexical-only, id=%d)", idB)
	}
	if _, ok := lex[idA]; ok {
		t.Errorf("pure-lexical top-k for HybridQueryText must NOT contain A (semantic-only, id=%d)", idA)
	}

	// Both-legs assertion: hybrid draws ≥1 item absent from pure-semantic
	// (should include B) AND ≥1 absent from pure-lexical (should include
	// A). Written as a scan over hyb so the assertion still holds if a
	// future recall-tuning change surfaces additional items alongside
	// the trio.
	foundAbsentFromSem := false
	for id := range hyb {
		if _, ok := sem[id]; !ok {
			foundAbsentFromSem = true
			break
		}
	}
	if !foundAbsentFromSem {
		t.Errorf("hybrid top-k has no item absent from pure-semantic — both-legs contract broken")
	}
	foundAbsentFromLex := false
	for id := range hyb {
		if _, ok := lex[id]; !ok {
			foundAbsentFromLex = true
			break
		}
	}
	if !foundAbsentFromLex {
		t.Errorf("hybrid top-k has no item absent from pure-lexical — both-legs contract broken")
	}
}

// TestAcceptance_HybridEmptyTextIsBrowse pins the empty-text short-
// circuit: a no-text query with mode=hybrid is normalized to browse
// upstream (core.QueryRequest.resolveMode), so it must return the same
// singleton envelopes newest-first as an explicit mode=browse call and
// as the default (mode unspecified) call. Every envelope carries
// exactly one constituent (the singleton contract) and timestamps are
// monotonically non-increasing.
func TestAcceptance_HybridEmptyTextIsBrowse(t *testing.T) {
	t.Parallel()
	h := loadHybridHandle(t)
	ctx := context.Background()
	f, err := core.NewFilter(core.FilterSpec{})
	if err != nil {
		t.Fatalf("core.NewFilter: %v", err)
	}

	q := func(mode coretype.RetrievalMode) []coretype.Envelope {
		envs, err := core.Query(ctx, h.Store, core.QueryRequest{
			Filter: f,
			Mode:   mode,
		}, testkit.OpenVisibility, core.WithEmbedder(h.Embedder))
		if err != nil {
			t.Fatalf("core.Query mode=%q no-text: %v", string(mode), err)
		}
		return envs
	}
	browse := q(coretype.RetrievalModeBrowse)
	hybrid := q(coretype.RetrievalModeHybrid)
	unspec := q(coretype.RetrievalModeUnspecified)

	if len(browse) == 0 {
		t.Fatalf("browse no-text returned 0 envelopes; corpus should surface >=1")
	}
	if len(hybrid) != len(browse) || len(unspec) != len(browse) {
		t.Fatalf("no-text envelope count divergence: browse=%d hybrid=%d unspec=%d",
			len(browse), len(hybrid), len(unspec))
	}
	for i := range browse {
		bID := browse[i].Constituents[0].ItemID
		hID := hybrid[i].Constituents[0].ItemID
		uID := unspec[i].Constituents[0].ItemID
		if bID != hID || bID != uID {
			t.Fatalf("no-text order divergence at %d: browse=%d hybrid=%d unspec=%d",
				i, bID, hID, uID)
		}
		if len(hybrid[i].Constituents) != 1 {
			t.Errorf("hybrid[%d] is not a singleton (constituents=%d)",
				i, len(hybrid[i].Constituents))
		}
		if hybrid[i].Mode != coretype.RetrievalModeBrowse {
			t.Errorf("hybrid no-text envelope[%d].Mode = %q, want %q (empty-text short-circuit)",
				i, string(hybrid[i].Mode), string(coretype.RetrievalModeBrowse))
		}
	}
	for i := 1; i < len(hybrid); i++ {
		if hybrid[i].Timestamp.After(hybrid[i-1].Timestamp) {
			t.Errorf("hybrid no-text envelopes not newest-first at index %d", i)
		}
	}
}

// TestAcceptance_HybridPureLexicalMultiTokenIsAND pins the E2 pure-
// lexical contract that the hybrid-scoped OR fix does NOT touch: a
// multi-token `--mode lexical` query retains implicit-AND FTS5
// semantics. Under AND, no corpus item carries every token of
// HybridQueryText, so pure lexical returns an empty result. This test
// exists so a future "generalize the OR path" refactor cannot silently
// change pure lexical from AND to OR without a red diagnostic pointing
// at exactly this pin.
func TestAcceptance_HybridPureLexicalMultiTokenIsAND(t *testing.T) {
	t.Parallel()
	h := loadHybridHandle(t)
	ctx := context.Background()
	f, err := core.NewFilter(core.FilterSpec{})
	if err != nil {
		t.Fatalf("core.NewFilter: %v", err)
	}
	_, envs := hybridQueryIDSet(t, ctx, h, coretype.RetrievalModeLexical, f, testkit.HybridQueryText)
	if len(envs) != 0 {
		t.Errorf("pure --mode lexical on a multi-token query must return empty under AND; got %d envelope(s)",
			len(envs))
	}
}

// TestAcceptance_HybridPreFusionScopeFilter pins SR-5.2's "one pre-
// filtered candidate population per query" contract at the fusion
// layer. A scope filter on ChannelEngInfraEmberwatch constrains BOTH
// legs before RRF sees any hit; the cross-channel trio member
// HybridTrioBLexicalOnly (which lives in ChannelSearchQualityBeta)
// must therefore be excluded from the fused output — proving the
// filter composed with hybrid dispatch rather than being ignored.
func TestAcceptance_HybridPreFusionScopeFilter(t *testing.T) {
	t.Parallel()
	h := loadHybridHandle(t)
	ctx := context.Background()
	f, err := core.NewFilter(core.FilterSpec{Scope: testkit.ChannelEngInfraEmberwatch})
	if err != nil {
		t.Fatalf("core.NewFilter: %v", err)
	}

	got, envs := hybridQueryIDSet(t, ctx, h, coretype.RetrievalModeHybrid, f, testkit.HybridQueryText)

	idA := h.Item(testkit.HybridTrioAConceptualOnly).ID
	idB := h.Item(testkit.HybridTrioBLexicalOnly).ID
	idC := h.Item(testkit.HybridTrioCBoth).ID

	if _, ok := got[idA]; !ok {
		t.Errorf("hybrid+scope: in-scope trio member A (id=%d) missing", idA)
	}
	if _, ok := got[idC]; !ok {
		t.Errorf("hybrid+scope: in-scope trio member C (id=%d) missing", idC)
	}
	if _, ok := got[idB]; ok {
		t.Errorf("hybrid+scope: cross-channel trio member B (id=%d) must NOT appear; scope filter should have excluded it pre-fusion", idB)
	}
	// Every returned envelope must actually live in the requested scope
	// — a stray out-of-scope envelope surfaces a filter-composition bug
	// that item-set membership alone would not catch.
	for i, e := range envs {
		if e.Scope != testkit.ChannelEngInfraEmberwatch {
			t.Errorf("hybrid+scope envelope[%d] out-of-scope: scope=%q", i, e.Scope)
		}
	}
}
