package testkit

// Tests: E3 semantic fixture invariants — concept-table shape,
// concept-keyword ↔ corpus alignment, query↔member token
// disjointness, and the no-false-positive activation rule.
//
// These live in `package testkit` (not testkit_test) on purpose:
// the invariants reference corpus texts, item constants, concept
// keys, and the paraphrase-cluster/gradient/distractor sets — all
// exported here but "internal" from the perspective of the SR-10.1
// no-literals-outside-testkit rule.

import (
	"sort"
	"strings"
	"testing"
	"time"
	"unicode"
)

// contentTokens returns the set of lowercase alphanumeric tokens in s
// minus the ConceptQueryStopwords deny-list. Mirrors fake.tokenize's
// splitter (non-letter/non-digit is a separator) so testkit and the
// fake embedder see the same token boundaries — the disjointness rule
// enforced here is exactly the rule the embedder's activation logic
// depends on.
func contentTokens(s string) map[string]struct{} {
	out := map[string]struct{}{}
	current := make([]rune, 0, 16)
	flush := func() {
		if len(current) == 0 {
			return
		}
		tok := string(current)
		current = current[:0]
		if _, drop := ConceptQueryStopwords[tok]; drop {
			return
		}
		out[tok] = struct{}{}
	}
	for _, r := range strings.ToLower(s) {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			current = append(current, r)
			continue
		}
		flush()
	}
	flush()
	return out
}

// TestConceptQueries_TokenDisjointFromCorpusMembers proves every
// paraphrase-cluster member's text has zero content-token overlap with
// its paired ConceptQuery* string. This is the "not lexical stuffing"
// invariant: a lexical (BM25/FTS5) query for the conceptual query text
// cannot recover the paraphrases via shared tokens — only a semantic
// ranking can.
func TestConceptQueries_TokenDisjointFromCorpusMembers(t *testing.T) {
	h := Load(t)
	for _, cluster := range AllParaphraseClusters {
		qTokens := contentTokens(cluster.Query)
		if len(qTokens) == 0 {
			t.Errorf("cluster %q: ConceptQuery %q tokenized to empty content set (all stopwords?)",
				cluster.Name, cluster.Query)
			continue
		}
		for _, itemID := range cluster.IDs {
			it := h.Item(itemID)
			memberTokens := contentTokens(it.Text)
			overlap := intersectKeys(qTokens, memberTokens)
			if len(overlap) > 0 {
				sort.Strings(overlap)
				t.Errorf("cluster %q: paraphrase member %q shares tokens %v with ConceptQuery %q "+
					"(rule: query↔paraphrase pairs must be content-token disjoint — either "+
					"reword the member or use a different query token; do NOT weaken this test).",
					cluster.Name, itemID, overlap, cluster.Query)
			}
		}
	}
}

// TestParaphraseClusters_NoSingleDistinctiveTokenSpansAllMembers
// enforces the "cluster members share no distinctive lexical token"
// rule from the ticket AC — a lexical query for any single term must
// not return the entire cluster. Equivalent to: intersection of
// content-token sets across all members must be empty.
func TestParaphraseClusters_NoSingleDistinctiveTokenSpansAllMembers(t *testing.T) {
	h := Load(t)
	for _, cluster := range AllParaphraseClusters {
		if len(cluster.IDs) == 0 {
			continue
		}
		var common map[string]struct{}
		for i, id := range cluster.IDs {
			toks := contentTokens(h.Item(id).Text)
			if i == 0 {
				common = toks
				continue
			}
			common = intersectSets(common, toks)
		}
		if len(common) > 0 {
			shared := setKeys(common)
			sort.Strings(shared)
			t.Errorf("cluster %q: content tokens %v are shared by EVERY member — "+
				"a lexical query for any of these would recover the whole cluster and "+
				"the acceptance premise (semantic ranking is doing the work) fails. "+
				"Reword one member to eliminate the shared token.",
				cluster.Name, shared)
		}
	}
}

// TestConcepts_KeywordsAppearInCorpusOrQuery guarantees every concept
// keyword is a real word — present in some corpus item's text OR in
// the conceptual-query text — not a synthetic marker only the fake
// understands. Real-embedder alignment (E16) depends on this: Qwen3
// can only rank on words the corpus/query actually contains.
func TestConcepts_KeywordsAppearInCorpusOrQuery(t *testing.T) {
	h := Load(t)

	// Union of tokens across every corpus text + every ConceptQuery.
	universe := map[string]struct{}{}
	for _, it := range h.Items {
		for tok := range tokenizeAll(it.Text) {
			universe[tok] = struct{}{}
		}
	}
	for _, q := range []string{
		ConceptQueryCostSurprise,
		ConceptQueryDbCleanup,
		ConceptQueryCredRotation,
		ConceptQueryIncidentReview,
	} {
		for tok := range tokenizeAll(q) {
			universe[tok] = struct{}{}
		}
	}

	kws := ConceptKeywords()
	for _, key := range AllConceptKeys {
		list, ok := kws[key]
		if !ok {
			t.Errorf("concept key %q missing from ConceptKeywords() — "+
				"AllConceptKeys and the map are out of sync", key)
			continue
		}
		if len(list) == 0 {
			t.Errorf("concept %q: keyword list empty", key)
			continue
		}
		for _, kw := range list {
			normed := strings.ToLower(strings.TrimSpace(kw))
			if _, ok := universe[normed]; !ok {
				t.Errorf("concept %q: keyword %q does not appear in ANY corpus item or "+
					"ConceptQuery — synthetic keywords defeat the real-embedder alignment "+
					"invariant. Either add a corpus item that uses it or drop the keyword.",
					key, kw)
			}
		}
	}
}

// TestConcepts_NoFalsePositiveActivations proves the ONLY corpus items
// that activate a concept are the paraphrase-cluster members and the
// gradient members. Every other corpus row must be "concept-silent"
// under the fake: distractors, existing E1/E2 fixtures, and lexical
// items alike. This is what keeps the fake's designed cosine ranking
// clean — a stray activation lets an unrelated item tie with a
// designed paraphrase.
func TestConcepts_NoFalsePositiveActivations(t *testing.T) {
	h := Load(t)

	kws := ConceptKeywords()

	// Build the allow-list: cluster + gradient items may activate,
	// nothing else may.
	allowed := map[string]struct{}{}
	for _, cluster := range AllParaphraseClusters {
		for _, id := range cluster.IDs {
			allowed[id] = struct{}{}
		}
	}
	for _, id := range GradientIncidentOrder {
		allowed[id] = struct{}{}
	}

	for id, it := range h.Items {
		if _, ok := allowed[id]; ok {
			continue
		}
		toks := tokenizeAll(it.Text)
		for _, concept := range AllConceptKeys {
			for _, kw := range kws[concept] {
				if _, hit := toks[strings.ToLower(kw)]; hit {
					t.Errorf("item %q (scope %q) activates concept %q via keyword %q — "+
						"non-cluster/non-gradient items must be concept-silent so the "+
						"fake's designed cosine ranking stays clean. Fix by narrowing "+
						"the concept keyword list in testkit/concepts.go, or by moving "+
						"the offending item into the cluster/gradient set.",
						id, it.Scope, concept, kw)
					// One report per (item, concept) is enough.
					break
				}
			}
		}
	}
}

// TestConcepts_ClusterMembersActivateOwnConcept ensures each paraphrase
// cluster's members all activate their own concept via at least one
// keyword. Belt-and-braces alongside NoFalsePositiveActivations — one
// asserts "nothing extra", this asserts "nothing missing".
func TestConcepts_ClusterMembersActivateOwnConcept(t *testing.T) {
	h := Load(t)
	kws := ConceptKeywords()
	byCluster := map[string]string{
		"cost_surprise": ConceptKeyCostSurprise,
		"db_cleanup":    ConceptKeyDbCleanup,
		"cred_rotation": ConceptKeyCredRotation,
	}
	for _, cluster := range AllParaphraseClusters {
		conceptKey := byCluster[cluster.Name]
		if conceptKey == "" {
			t.Errorf("cluster %q: no concept-key mapping", cluster.Name)
			continue
		}
		keySet := map[string]struct{}{}
		for _, k := range kws[conceptKey] {
			keySet[strings.ToLower(k)] = struct{}{}
		}
		for _, id := range cluster.IDs {
			toks := tokenizeAll(h.Item(id).Text)
			hit := false
			for tok := range toks {
				if _, ok := keySet[tok]; ok {
					hit = true
					break
				}
			}
			if !hit {
				t.Errorf("cluster %q, member %q: text activates NONE of concept %q's keywords — "+
					"member cannot be ranked by the fake for its own concept query",
					cluster.Name, id, conceptKey)
			}
		}
	}
}

// TestParaphraseClusters_CrossScopeMemberExists asserts each cluster
// has at least one member whose Scope differs from the cluster
// majority — the "nearest neighbor may live outside a scope filter"
// premise for the semantic pre-filter proof.
func TestParaphraseClusters_CrossScopeMemberExists(t *testing.T) {
	h := Load(t)
	for _, cluster := range AllParaphraseClusters {
		scopes := map[string]int{}
		for _, id := range cluster.IDs {
			scopes[h.Item(id).Scope]++
		}
		if len(scopes) < 2 {
			t.Errorf("cluster %q: all %d members live in scope %v — "+
				"an out-of-scope member is required for the pre-filter proof "+
				"(SR-10.1)", cluster.Name, len(cluster.IDs), scopes)
		}
	}
}

// TestSemanticTimeCutoff_PartitionsCostSurpriseCluster locks the
// declared before/after cutoff partition against the loaded
// timestamps. A future corpus edit that moves a cluster member's
// timestamp past the cutoff — silently invalidating semantic +
// after/before tests — trips this check first.
func TestSemanticTimeCutoff_PartitionsCostSurpriseCluster(t *testing.T) {
	h := Load(t)
	cutoff, err := time.Parse(time.RFC3339, SemanticTimeCutoff)
	if err != nil {
		t.Fatalf("parse SemanticTimeCutoff: %v", err)
	}
	before := map[string]struct{}{}
	after := map[string]struct{}{}
	for _, id := range ClusterCostSurpriseIDs {
		it := h.Item(id)
		if it.Timestamp.Before(cutoff) {
			before[id] = struct{}{}
		} else {
			after[id] = struct{}{}
		}
	}
	for _, id := range ClusterCostSurpriseBeforeCutoff {
		if _, ok := before[id]; !ok {
			t.Errorf("declared before-cutoff member %q sits at or after %s (actual %s)",
				id, SemanticTimeCutoff, h.Item(id).Timestamp.Format(time.RFC3339))
		}
	}
	for _, id := range ClusterCostSurpriseAfterCutoff {
		if _, ok := after[id]; !ok {
			t.Errorf("declared after-cutoff member %q sits before %s (actual %s)",
				id, SemanticTimeCutoff, h.Item(id).Timestamp.Format(time.RFC3339))
		}
	}
	if len(before)+len(after) != len(ClusterCostSurpriseIDs) {
		t.Errorf("partition sanity: before=%d after=%d, want sum = %d",
			len(before), len(after), len(ClusterCostSurpriseIDs))
	}
}

// TestConceptTable_BuildsCleanly ensures the exported concept table
// round-trips through fake.NewConceptTable without error and that its
// concept set matches AllConceptKeys.
func TestConceptTable_BuildsCleanly(t *testing.T) {
	tbl, err := NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	got := tbl.Concepts()
	if len(got) != len(AllConceptKeys) {
		t.Fatalf("Concepts(): got %d, want %d", len(got), len(AllConceptKeys))
	}
	want := map[string]struct{}{}
	for _, k := range AllConceptKeys {
		want[k] = struct{}{}
	}
	for _, k := range got {
		if _, ok := want[k]; !ok {
			t.Errorf("Concepts() returned unknown key %q", k)
		}
	}
}

// TestGradientIncidentOrder_MembersActivateDecliningConceptCounts
// asserts that G_close activates all three incident concepts, G_mid
// activates two, and G_far activates one — the structural precondition
// for the fake's designed 1.0 > 2/√6 > 1/√3 cosine gradient. Without
// this precondition the "gradient" would collapse to ties.
func TestGradientIncidentOrder_MembersActivateDecliningConceptCounts(t *testing.T) {
	h := Load(t)
	kws := ConceptKeywords()
	gradKeys := map[string]struct{}{}
	for _, k := range IncidentGradientConceptKeys {
		gradKeys[k] = struct{}{}
	}
	countActivated := func(text string) int {
		toks := tokenizeAll(text)
		n := 0
		for _, key := range IncidentGradientConceptKeys {
			for _, kw := range kws[key] {
				if _, ok := toks[strings.ToLower(kw)]; ok {
					n++
					break
				}
			}
		}
		return n
	}
	if len(GradientIncidentOrder) != 3 {
		t.Fatalf("GradientIncidentOrder must have exactly 3 steps, got %d", len(GradientIncidentOrder))
	}
	counts := make([]int, 3)
	for i, id := range GradientIncidentOrder {
		counts[i] = countActivated(h.Item(id).Text)
	}
	want := []int{3, 2, 1}
	for i := range want {
		if counts[i] != want[i] {
			t.Errorf("GradientIncidentOrder[%d]=%q activates %d incident-gradient concepts, want %d",
				i, GradientIncidentOrder[i], counts[i], want[i])
		}
	}
}

// --- helpers ---

// tokenizeAll returns EVERY alphanumeric token (no stopword filter)
// as fake.tokenize sees the text. Used by concept-activation checks:
// the fake keys off any token, not just content tokens.
func tokenizeAll(s string) map[string]struct{} {
	out := map[string]struct{}{}
	current := make([]rune, 0, 16)
	flush := func() {
		if len(current) > 0 {
			out[string(current)] = struct{}{}
			current = current[:0]
		}
	}
	for _, r := range strings.ToLower(s) {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			current = append(current, r)
			continue
		}
		flush()
	}
	flush()
	return out
}

func intersectKeys(a, b map[string]struct{}) []string {
	out := []string{}
	for k := range a {
		if _, ok := b[k]; ok {
			out = append(out, k)
		}
	}
	return out
}

func intersectSets(a, b map[string]struct{}) map[string]struct{} {
	out := map[string]struct{}{}
	for k := range a {
		if _, ok := b[k]; ok {
			out[k] = struct{}{}
		}
	}
	return out
}

func setKeys(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
