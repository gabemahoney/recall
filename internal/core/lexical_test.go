package core_test

// Tests: lexical ranking semantics at the core query layer
// (t3.o7w.co.d4.xs). Text goes in, envelopes come out — no CLI, no
// runner, no store internals inspected.
//
// Fixtures are the engineered token-bearing items in testkit's
// engineered channels. Only testkit constants are used for corpus
// identity — SR-10.1 meta-lint enforces.
//
// Ranking contracts pinned here (SR-5.1 lexical):
//   - exact-token retrieval returns exactly the token-bearing set and
//     excludes near-miss paraphrases;
//   - a multi-word error string with FTS5 metacharacters
//     (colon, quoted word, hyphen, digits) is treated as literal terms
//     under implicit AND — no syntax error, no unintended matches;
//   - FTS5 operators (`*` prefix, `-` negation, NEAR, doublequote,
//     column filter) never take effect on caller text;
//   - a frequency-variant pair returns triple-occurrence strictly above
//     single-occurrence (BM25 order);
//   - equal-score items break ties on item-ID DESC;
//   - unicode61 remove_diacritics=2 tokenizer is case-INSENSITIVE;
//   - a corpus-absent token yields an empty non-nil slice with nil err;
//   - envelope carries mode=lexical, a finite non-zero score, and score
//     is monotone non-increasing with rank.
//
// Helpers use the L suffix to keep clear of Ka (browse) / B (filters)
// / M (mode plumbing) helpers already living in package core_test.

import (
	"context"
	"math"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit"
)

// runLexicalL is the "text + lexical → envelopes" one-liner. K defaults
// to MaxK so ranking assertions get the full ranked population unless
// a specific case pins otherwise.
func runLexicalL(t *testing.T, h *testkit.Handle, text string, k int) []coretype.Envelope {
	t.Helper()
	f, err := core.NewFilter(core.FilterSpec{})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	if k == 0 {
		k = core.MaxK
	}
	envs, err := core.Query(context.Background(), h.Store, core.QueryRequest{
		Filter: f,
		K:      k,
		Text:   text,
		Mode:   coretype.RetrievalModeLexical,
	}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("core.Query(lexical, %q): %v", text, err)
	}
	if envs == nil {
		t.Fatalf("core.Query(lexical, %q) returned nil slice; contract is non-nil empty", text)
	}
	return envs
}

// envIDsL returns internal item IDs from an envelope slice.
func envIDsL(envs []coretype.Envelope) []int64 {
	out := make([]int64, 0, len(envs))
	for _, e := range envs {
		out = append(out, e.Constituents[0].ItemID)
	}
	return out
}

// containsL reports whether haystack contains needle.
func containsL(haystack []int64, needle int64) bool {
	for _, x := range haystack {
		if x == needle {
			return true
		}
	}
	return false
}

// idSetL is a []int64 as a set for equality checks that ignore order.
func idSetL(ids []int64) map[int64]struct{} {
	m := make(map[int64]struct{}, len(ids))
	for _, x := range ids {
		m[x] = struct{}{}
	}
	return m
}

// TestLexical_ExactIdentifierReturnsTokenBearingSet_Solo pins that a
// query for TokenSolo returns exactly ItemAlphaSoloToken — one item,
// nothing else. The single-item case is the sharpest end of "returns
// exactly the token-bearing set".
func TestLexical_ExactIdentifierReturnsTokenBearingSet_Solo(t *testing.T) {
	h := testkit.Load(t)

	envs := runLexicalL(t, h, testkit.TokenSolo, 0)
	if len(envs) != 1 {
		t.Fatalf("TokenSolo: got %d envelopes, want 1", len(envs))
	}
	wantID := h.Item(testkit.ItemAlphaSoloToken).ID
	if envs[0].Constituents[0].ItemID != wantID {
		t.Errorf("TokenSolo: got item id %d, want %d (ItemAlphaSoloToken)",
			envs[0].Constituents[0].ItemID, wantID)
	}
}

// TestLexical_ExactIdentifierReturnsTokenBearingSet_Beacon pins that a
// query for TokenBeacon returns EXACTLY the three items in
// BeaconExpectedIDs — no near-miss paraphrases, nothing extra. Order
// among the three is not pinned (constant docstring calls this out),
// so equality is asserted as a set.
func TestLexical_ExactIdentifierReturnsTokenBearingSet_Beacon(t *testing.T) {
	h := testkit.Load(t)

	envs := runLexicalL(t, h, testkit.TokenBeacon, 0)
	got := idSetL(envIDsL(envs))

	want := make(map[int64]struct{}, len(testkit.BeaconExpectedIDs))
	for _, extID := range testkit.BeaconExpectedIDs {
		want[h.Item(extID).ID] = struct{}{}
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("TokenBeacon result set = %v, want %v (BeaconExpectedIDs)", got, want)
	}
}

// TestLexical_NearMissParaphrasesExcluded pins that ItemBetaNearMissOne
// and ItemBetaNearMissTwo — engineered to paraphrase but NOT contain
// TokenBeacon / TokenFreq — never appear in either query's result.
func TestLexical_NearMissParaphrasesExcluded(t *testing.T) {
	h := testkit.Load(t)

	nearMissIDs := []int64{
		h.Item(testkit.ItemBetaNearMissOne).ID,
		h.Item(testkit.ItemBetaNearMissTwo).ID,
	}

	for _, tok := range []string{testkit.TokenBeacon, testkit.TokenFreq} {
		envs := runLexicalL(t, h, tok, 0)
		got := envIDsL(envs)
		for _, nm := range nearMissIDs {
			if containsL(got, nm) {
				t.Errorf("token=%q: near-miss item id %d must not appear; got ids=%v",
					tok, nm, got)
			}
		}
	}
}

// TestLexical_MultiWordErrorStringLiteralTermsAndSanitized queries the
// punctuated error string. Contract:
//   - no error (FTS5 metacharacters in QueryPunctError — `:` `'` `-`
//     digits — must be sanitized to literal terms);
//   - ItemBetaErrorPunct is in the result set;
//   - implicit AND holds — near-miss items paraphrasing the same
//     narrative but lacking the exact terms are absent.
func TestLexical_MultiWordErrorStringLiteralTermsAndSanitized(t *testing.T) {
	h := testkit.Load(t)

	envs := runLexicalL(t, h, testkit.QueryPunctError, 0)
	if len(envs) == 0 {
		t.Fatalf("QueryPunctError: got 0 envelopes, want ≥1 with the punct-error item")
	}
	got := envIDsL(envs)

	wantID := h.Item(testkit.ItemBetaErrorPunct).ID
	if !containsL(got, wantID) {
		t.Errorf("QueryPunctError: expected item id %d (ItemBetaErrorPunct) in result; got ids=%v",
			wantID, got)
	}
	for _, nm := range []string{testkit.ItemBetaNearMissOne, testkit.ItemBetaNearMissTwo} {
		if containsL(got, h.Item(nm).ID) {
			t.Errorf("QueryPunctError: near-miss item %q must not appear under implicit-AND literal-terms contract; got ids=%v",
				nm, got)
		}
	}
}

// TestLexical_FTS5MetacharactersNeverInterpretedAsSyntax feeds strings
// whose interior contains raw FTS5 syntax fragments. Each must:
//   - return without error (no FTS syntax error surfaces to the caller);
//   - return a non-nil slice;
//   - NOT surface the beacon set — none of these payloads contain
//     TokenBeacon literally, so a broken sanitizer that treated `*`,
//     `-`, `NEAR`, quotes, or `text:` as syntax would produce beacon
//     hits by broadening the match, and that must not happen.
//
// If the sanitizer degrades to whitespace-split literals cleanly, each
// payload matches at most items containing every token literally —
// which for these engineered payloads is zero.
func TestLexical_FTS5MetacharactersNeverInterpretedAsSyntax(t *testing.T) {
	h := testkit.Load(t)

	// Compute beacon internal IDs once so each subtest can prove absence.
	beaconIDs := make([]int64, 0, len(testkit.BeaconExpectedIDs))
	for _, extID := range testkit.BeaconExpectedIDs {
		beaconIDs = append(beaconIDs, h.Item(extID).ID)
	}

	// Each payload embeds an FTS5 metacharacter that would, if
	// interpreted, either broaden (`*` prefix, `NEAR`, column filter,
	// unmatched quote) or narrow via negation (`-`). The payload leaves
	// no whitespace-split literal token that exists in the corpus, so a
	// correctly-sanitized run returns zero hits and any beacon hit is
	// a sanitizer bug. Non-token strings are synthetic — they never
	// appear in the corpus so SR-10.1 is unaffected.
	cases := []struct {
		name string
		text string
	}{
		{"asterisk prefix", "zznotarealtoken*"},
		{"hyphen negation prefix", "-zzabsenttoken"},
		{"NEAR operator", "NEAR(zznotoken zzothertoken)"},
		{"unmatched double quote", `zzunclosed "quotefragment`},
		{"column filter syntax", "text:zznothingmatchesthis"},
		{"boolean OR", "zzalpha OR zzbeta"},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			envs := runLexicalL(t, h, tc.text, 0)
			ids := envIDsL(envs)
			for _, b := range beaconIDs {
				if containsL(ids, b) {
					t.Errorf("payload %q: beacon item %d must not appear (would indicate FTS5 syntax leaked through sanitizer); got ids=%v",
						tc.text, b, ids)
				}
			}
		})
	}
}

// TestLexical_BM25RelativeOrderForFrequencyVariant pins the FreqRelativeOrder
// contract: the triple-occurrence item ranks STRICTLY above the
// single-occurrence item on TokenFreq.
func TestLexical_BM25RelativeOrderForFrequencyVariant(t *testing.T) {
	h := testkit.Load(t)

	envs := runLexicalL(t, h, testkit.TokenFreq, 0)
	if len(envs) < 2 {
		t.Fatalf("TokenFreq: expected at least 2 envelopes (triple + single), got %d", len(envs))
	}

	// Positions of each expected item in the ranked result.
	pos := make(map[string]int, len(testkit.FreqRelativeOrder))
	for i, e := range envs {
		for _, extID := range testkit.FreqRelativeOrder {
			if e.Constituents[0].ItemID == h.Item(extID).ID {
				if _, dup := pos[extID]; dup {
					t.Fatalf("TokenFreq: item %q appears twice in ranking", extID)
				}
				pos[extID] = i
			}
		}
	}
	for _, extID := range testkit.FreqRelativeOrder {
		if _, ok := pos[extID]; !ok {
			t.Fatalf("TokenFreq: expected item %q missing from ranked result", extID)
		}
	}
	tripleAt := pos[testkit.FreqRelativeOrder[0]]
	singleAt := pos[testkit.FreqRelativeOrder[1]]
	if !(tripleAt < singleAt) {
		t.Errorf("TokenFreq order: triple-occurrence at rank %d, single at rank %d; want triple STRICTLY above single",
			tripleAt, singleAt)
	}
	// Scores must also be strictly ordered (higher-is-better contract).
	if !(envs[tripleAt].Score > envs[singleAt].Score) {
		t.Errorf("TokenFreq scores: triple=%v, single=%v; want triple > single",
			envs[tripleAt].Score, envs[singleAt].Score)
	}
}

// TestLexical_EqualScoreTiebreakItemIDDesc inserts two synthetic items
// carrying identical text under a synthetic scope. Text is a fresh
// throwaway token unique to this test — it doesn't collide with any
// engineered corpus token. Because the two rows have byte-identical
// text and the same length, BM25 returns identical scores; the store's
// documented `ORDER BY score DESC, id DESC` tiebreak must place the
// later-inserted (higher-ID) row first.
func TestLexical_EqualScoreTiebreakItemIDDesc(t *testing.T) {
	h := testkit.Load(t)
	ctx := context.Background()

	// Synthetic identifiers — not corpus values, so SR-10.1 doesn't apply.
	const (
		synthToken = "syntheticzzzuniquetokenL"
		synthScope = "synthetic-tie-scope-L"
		synthText  = "syntheticzzzuniquetokenL synthetic tie body payload"
	)
	first, err := h.Store.InsertItem(ctx, coretype.Item{
		Source:     testkit.SourceSlackfake,
		ExternalID: "synthetic-tie-lex-a",
		Scope:      synthScope,
		Timestamp:  time.Date(2099, 12, 31, 23, 59, 58, 0, time.UTC),
		Author:     "synthetic-tie-author",
		Text:       synthText,
	})
	if err != nil {
		t.Fatalf("insert synth a: %v", err)
	}
	second, err := h.Store.InsertItem(ctx, coretype.Item{
		Source:     testkit.SourceSlackfake,
		ExternalID: "synthetic-tie-lex-b",
		Scope:      synthScope,
		Timestamp:  time.Date(2099, 12, 31, 23, 59, 59, 0, time.UTC),
		Author:     "synthetic-tie-author",
		Text:       synthText,
	})
	if err != nil {
		t.Fatalf("insert synth b: %v", err)
	}
	if second.ID <= first.ID {
		t.Fatalf("test setup: expected second.ID (%d) > first.ID (%d)", second.ID, first.ID)
	}

	f, err := core.NewFilter(core.FilterSpec{Scope: synthScope})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	envs, err := core.Query(ctx, h.Store, core.QueryRequest{
		Filter: f,
		Text:   synthToken,
		Mode:   coretype.RetrievalModeLexical,
	}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if len(envs) != 2 {
		t.Fatalf("tiebreak: got %d envelopes, want 2", len(envs))
	}
	if envs[0].Score != envs[1].Score {
		t.Fatalf("tiebreak: expected identical scores for identical text, got %v vs %v",
			envs[0].Score, envs[1].Score)
	}
	if envs[0].Constituents[0].ItemID != second.ID {
		t.Errorf("tiebreak: envelope[0].item_id = %d, want %d (higher ID first)",
			envs[0].Constituents[0].ItemID, second.ID)
	}
	if envs[1].Constituents[0].ItemID != first.ID {
		t.Errorf("tiebreak: envelope[1].item_id = %d, want %d (lower ID second)",
			envs[1].Constituents[0].ItemID, first.ID)
	}
}

// TestLexical_TokenizerIsCaseInsensitive pins the unicode61
// remove_diacritics=2 tokenizer contract. Upper- and mixed-case
// spellings of TokenSolo must return the same single item as the
// canonical spelling — anything else means the tokenizer's case-fold
// step is broken.
func TestLexical_TokenizerIsCaseInsensitive(t *testing.T) {
	h := testkit.Load(t)

	baselineEnvs := runLexicalL(t, h, testkit.TokenSolo, 0)
	baseline := envIDsL(baselineEnvs)
	if len(baseline) == 0 {
		t.Fatalf("baseline: TokenSolo returned no envelopes")
	}
	sort.Slice(baseline, func(i, j int) bool { return baseline[i] < baseline[j] })

	cases := []string{
		strings.ToUpper(testkit.TokenSolo),
		strings.Title(testkit.TokenSolo), //nolint:staticcheck // Title is fine for ASCII fixture.
		strings.ToUpper(testkit.TokenSolo[:3]) + testkit.TokenSolo[3:],
	}
	for _, variant := range cases {
		variant := variant
		t.Run(variant, func(t *testing.T) {
			envs := runLexicalL(t, h, variant, 0)
			ids := envIDsL(envs)
			sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
			if !reflect.DeepEqual(ids, baseline) {
				t.Errorf("case-insensitive: variant %q returned ids=%v, want %v (same as canonical)",
					variant, ids, baseline)
			}
		})
	}
}

// TestLexical_AbsentTokenReturnsEmptyNilError pins the "match nothing →
// empty list, nil error" contract for lexical.
func TestLexical_AbsentTokenReturnsEmptyNilError(t *testing.T) {
	h := testkit.Load(t)
	f, err := core.NewFilter(core.FilterSpec{})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	envs, err := core.Query(context.Background(), h.Store, core.QueryRequest{
		Filter: f,
		Text:   testkit.TokenAbsent,
		Mode:   coretype.RetrievalModeLexical,
	}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("Query: unexpected error %v", err)
	}
	if envs == nil {
		t.Fatalf("Query: got nil slice, want non-nil empty")
	}
	if len(envs) != 0 {
		t.Errorf("Query: got %d envelopes, want 0", len(envs))
	}
}

// TestLexical_EnvelopeShape pins the SR-5.5 lexical envelope: exactly
// one Constituent per envelope (item-shaped like browse), Mode=lexical,
// MatchedConstituents == Constituents. Copied item fields
// (Source/Scope/Author/Text/Timestamp/SourceRef) match the underlying
// item byte-for-byte. Score is a real, finite, higher-is-better number.
func TestLexical_EnvelopeShape(t *testing.T) {
	h := testkit.Load(t)
	envs := runLexicalL(t, h, testkit.TokenSolo, 0)
	if len(envs) == 0 {
		t.Fatalf("expected ≥1 envelope for TokenSolo")
	}
	e := envs[0]

	if e.Mode != coretype.RetrievalModeLexical {
		t.Errorf("Mode = %q, want %q", e.Mode, coretype.RetrievalModeLexical)
	}
	if len(e.Constituents) != 1 {
		t.Fatalf("Constituents len = %d, want 1", len(e.Constituents))
	}
	if len(e.MatchedConstituents) != 1 {
		t.Fatalf("MatchedConstituents len = %d, want 1", len(e.MatchedConstituents))
	}
	if e.MatchedConstituents[0] != e.Constituents[0] {
		t.Errorf("MatchedConstituents[0]=%+v, want == Constituents[0]=%+v",
			e.MatchedConstituents[0], e.Constituents[0])
	}
	if math.IsNaN(e.Score) || math.IsInf(e.Score, 0) {
		t.Errorf("Score = %v, want finite", e.Score)
	}
	// Higher-is-better: a real hit against a distinctive token cannot
	// carry a browse-degenerate score of exactly 0.
	if e.Score == 0 {
		t.Errorf("Score = 0 for a real lexical hit; browse degeneracy leaked into lexical path")
	}

	it := h.Item(testkit.ItemAlphaSoloToken)
	if e.Constituents[0].ItemID != it.ID {
		t.Fatalf("envelope refers to item id %d, want %d", e.Constituents[0].ItemID, it.ID)
	}
	if e.Source != it.Source {
		t.Errorf("Source = %q, want %q", e.Source, it.Source)
	}
	if e.Scope != it.Scope {
		t.Errorf("Scope = %q, want %q", e.Scope, it.Scope)
	}
	if e.Author != it.Author {
		t.Errorf("Author = %q, want %q", e.Author, it.Author)
	}
	if e.Text != it.Text {
		t.Errorf("Text mismatch: envelope=%q item=%q", e.Text, it.Text)
	}
	if !e.Timestamp.Equal(it.Timestamp) {
		t.Errorf("Timestamp = %s, want %s", e.Timestamp, it.Timestamp)
	}
	if e.Constituents[0].SourceRef != it.SourceRef {
		t.Errorf("Constituent.SourceRef = %q, want %q",
			e.Constituents[0].SourceRef, it.SourceRef)
	}
}

// TestLexical_ScoresMonotoneNonIncreasingWithRank pins that scores are
// non-increasing across the returned rank order — the store documents
// `ORDER BY score DESC, id DESC`, so any drift here (e.g. an accidental
// sign flip on the bm25 transform) fails this check.
func TestLexical_ScoresMonotoneNonIncreasingWithRank(t *testing.T) {
	h := testkit.Load(t)
	envs := runLexicalL(t, h, testkit.TokenBeacon, 0)
	if len(envs) < 2 {
		t.Fatalf("TokenBeacon: expected ≥2 envelopes for monotonicity check, got %d", len(envs))
	}
	for i := 1; i < len(envs); i++ {
		if math.IsNaN(envs[i].Score) || math.IsInf(envs[i].Score, 0) {
			t.Errorf("envs[%d].Score = %v, want finite", i, envs[i].Score)
		}
		if envs[i-1].Score < envs[i].Score {
			t.Errorf("ranking not score-descending: envs[%d].Score=%v < envs[%d].Score=%v",
				i-1, envs[i-1].Score, i, envs[i].Score)
		}
	}
}
