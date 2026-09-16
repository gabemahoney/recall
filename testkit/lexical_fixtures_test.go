package testkit

// Tests: engineered lexical fixtures — corpus token distributions
// match the constants that name them, and every seeded lexical query
// entry passes the runner against a freshly-loaded corpus
// (t3.o7w.co.f3.e2).
//
// These live in `package testkit` on the same terms as corpus_test.go:
// SR-10.1 forbids corpus literals outside testkit, and pinning token
// distributions requires reaching into item text — the one place that
// is legal.

import (
	"context"
	"strings"
	"testing"
)

// countOccurrences reports how many times needle appears in s
// (non-overlapping). Small enough that pulling in strings.Count is
// fine; kept as a named helper so the pinning tests read as a list of
// invariants.
func countOccurrences(s, needle string) int {
	if needle == "" {
		return 0
	}
	return strings.Count(s, needle)
}

// TestLexicalFixtures_BeaconDistribution pins TokenBeacon to exactly
// the three items in BeaconExpectedIDs and asserts NO other item
// mentions the token. A drift here (e.g. a stray "Nimbus7Beacon" in an
// unrelated item added later) would silently poison every lexical
// query that queries for the token.
func TestLexicalFixtures_BeaconDistribution(t *testing.T) {
	h := Load(t)
	wantSet := map[string]struct{}{}
	for _, id := range BeaconExpectedIDs {
		wantSet[id] = struct{}{}
	}
	for id, it := range h.Items {
		has := strings.Contains(it.Text, TokenBeacon)
		_, expected := wantSet[id]
		if has && !expected {
			t.Errorf("%s: unexpectedly contains TokenBeacon %q (want it only in BeaconExpectedIDs)", id, TokenBeacon)
		}
		if !has && expected {
			t.Errorf("%s: missing TokenBeacon %q (BeaconExpectedIDs claims it carries the token)", id, TokenBeacon)
		}
	}
}

// TestLexicalFixtures_BeaconAlphaSubset asserts BeaconExpectedInAlpha
// is exactly the alpha-scope subset of BeaconExpectedIDs — the
// scope-filter pre-filter query relies on this equality.
func TestLexicalFixtures_BeaconAlphaSubset(t *testing.T) {
	h := Load(t)
	wantSubset := map[string]struct{}{}
	for _, id := range BeaconExpectedInAlpha {
		wantSubset[id] = struct{}{}
	}
	for _, id := range BeaconExpectedIDs {
		it := h.Item(id)
		_, inSubset := wantSubset[id]
		if it.Scope == ChannelSearchQualityAlpha && !inSubset {
			t.Errorf("%s: scope=alpha but not in BeaconExpectedInAlpha", id)
		}
		if it.Scope != ChannelSearchQualityAlpha && inSubset {
			t.Errorf("%s: BeaconExpectedInAlpha lists it, but scope is %q", id, it.Scope)
		}
	}
}

// TestLexicalFixtures_SoloToken pins TokenSolo to exactly one item.
func TestLexicalFixtures_SoloToken(t *testing.T) {
	h := Load(t)
	var carriers []string
	for id, it := range h.Items {
		if strings.Contains(it.Text, TokenSolo) {
			carriers = append(carriers, id)
		}
	}
	if len(carriers) != 1 || carriers[0] != ItemAlphaSoloToken {
		t.Errorf("TokenSolo %q must appear in exactly [%s]; got %v", TokenSolo, ItemAlphaSoloToken, carriers)
	}
}

// TestLexicalFixtures_FreqDistribution pins TokenFreq to exactly the
// two frequency-variant items with the required 3× / 1× occurrence
// counts. FreqRelativeOrder's exact-order guarantee (triple ranked
// above single) rides on these counts.
func TestLexicalFixtures_FreqDistribution(t *testing.T) {
	h := Load(t)
	tripleText := h.Item(ItemAlphaFreqTriple).Text
	singleText := h.Item(ItemAlphaFreqSingle).Text
	if got := countOccurrences(tripleText, TokenFreq); got != 3 {
		t.Errorf("ItemAlphaFreqTriple: TokenFreq occurrences = %d, want 3", got)
	}
	if got := countOccurrences(singleText, TokenFreq); got != 1 {
		t.Errorf("ItemAlphaFreqSingle: TokenFreq occurrences = %d, want 1", got)
	}
	for id, it := range h.Items {
		if id == ItemAlphaFreqTriple || id == ItemAlphaFreqSingle {
			continue
		}
		if strings.Contains(it.Text, TokenFreq) {
			t.Errorf("%s: unexpectedly contains TokenFreq %q", id, TokenFreq)
		}
	}
}

// TestLexicalFixtures_TokenAbsent guards that no corpus item mentions
// TokenAbsent — the "token absent from corpus" query relies on this
// negative property.
func TestLexicalFixtures_TokenAbsent(t *testing.T) {
	h := Load(t)
	for id, it := range h.Items {
		if strings.Contains(it.Text, TokenAbsent) {
			t.Errorf("%s: contains TokenAbsent %q — corpus edit invalidated the empty-result probe", id, TokenAbsent)
		}
	}
}

// TestLexicalFixtures_PunctErrorCarrier pins QueryPunctError substring
// to exactly ItemBetaErrorPunct. Multi-word sanitization tests need the
// carrier to be unique so the assertion is unambiguous.
func TestLexicalFixtures_PunctErrorCarrier(t *testing.T) {
	h := Load(t)
	var carriers []string
	for id, it := range h.Items {
		if strings.Contains(it.Text, QueryPunctError) {
			carriers = append(carriers, id)
		}
	}
	if len(carriers) != 1 || carriers[0] != ItemBetaErrorPunct {
		t.Errorf("QueryPunctError substring must appear in exactly [%s]; got %v",
			ItemBetaErrorPunct, carriers)
	}
}

// TestLexicalFixtures_SeedEntriesPassRunner runs every seeded lexical
// query entry against a freshly-loaded corpus through the shared runner
// and asserts they pass. This is the harness smoke test — a failure
// here means either the entry file, the constants, or the corpus text
// has drifted. The per-entry acceptance work lives in Test Writer's
// task (#5); this file catches gross authoring errors before that
// suite runs.
func TestLexicalFixtures_SeedEntriesPassRunner(t *testing.T) {
	h := Load(t)
	entries := LoadQueriesInCategory(t, h, "lexical")
	if len(entries) == 0 {
		t.Fatalf("no lexical query entries loaded — embed configuration or category name has drifted")
	}
	ctx := context.Background()
	for _, e := range entries {
		e := e
		t.Run(e.Name, func(t *testing.T) {
			res := RunEntry(ctx, h, e)
			if !res.Passed {
				t.Errorf("%s", res.FailureMessage)
			}
		})
	}
}
