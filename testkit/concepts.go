package testkit

// Concept table wiring for the deterministic fake embedder
// (internal/embed/fake). Each map entry is a concept name → keyword
// list. A concept "activates" on a text (query or corpus item) when
// any of its keywords appears as a whitespace/punct-separated token
// in the text (matching is case-insensitive; see fake.tokenize).
//
// Design rules (invariants asserted by testkit self-tests):
//
//   - Every keyword is a real word present in either a paraphrase-
//     cluster member's text, a gradient member's text, or the paired
//     conceptual query text. Nothing is invented purely to steer the
//     fake — a real Qwen3 embedder run at E16 must plausibly rank the
//     same items on the same query, and inventing tokens the corpus
//     does not use would silently break that alignment.
//
//   - Within a single paraphrase concept, no keyword appears in BOTH
//     the conceptual query AND any cluster member — combined with the
//     content-token-disjointness self-test in corpus_test.go, that
//     partition guarantees a lexical query for the concept term does
//     not return every cluster member "for free". A semantic ranking
//     is doing the work.
//
//   - No non-cluster / non-gradient corpus item activates any concept.
//     Enforced by TestConcepts_NoFalsePositiveActivations. This makes
//     the fake's designed cosine ranking predictable: for a query
//     activating concept set Q, exactly the cluster's items land above
//     the hash-tail-only baseline.
//
//   - The incident-review gradient uses THREE concepts
//     (incident_writeup_language, incident_signal, retro_terminology)
//     rather than a single one. Gradient step is engineered by having
//     G_close activate all three, G_mid two, G_far one — giving a
//     strict 1.0 > 2/√6 (~0.816) > 1/√3 (~0.577) cosine ordering
//     against the query that also activates all three. Binary-
//     activation embeddings cannot produce a gradient with a single
//     concept, so this multi-concept split is load-bearing.
//
// The returned map is passed straight to fake.NewConceptTable, which
// sorts concept names for a deterministic axis assignment — so map
// iteration order here does not affect the basis.

import (
	"github.com/gabemahoney/recall/internal/embed/fake"
)

// Concept-key constants. Callers reference concepts by name rather
// than typing the string literal, so a rename here is a compile-time
// break instead of a silent miss. The three incident-* concepts are
// separated so the fake can produce a similarity gradient (see
// design-rules doc-comment above).
const (
	ConceptKeyCostSurprise            = "cost_surprise"
	ConceptKeyDbCleanup               = "db_cleanup"
	ConceptKeyCredRotation            = "cred_rotation"
	ConceptKeyIncidentWriteupLanguage = "incident_writeup_language"
	ConceptKeyIncidentSignal          = "incident_signal"
	ConceptKeyRetroTerminology        = "retro_terminology"
)

// AllConceptKeys enumerates the concept keys in a stable order. Kept
// as a slice (not derived from a map) so tests iterate without
// map-iteration nondeterminism.
var AllConceptKeys = []string{
	ConceptKeyCostSurprise,
	ConceptKeyDbCleanup,
	ConceptKeyCredRotation,
	ConceptKeyIncidentWriteupLanguage,
	ConceptKeyIncidentSignal,
	ConceptKeyRetroTerminology,
}

// IncidentGradientConceptKeys are the three concepts jointly activated
// by ConceptQueryIncidentReview. Gradient design lives in how many of
// these three each gradient item activates.
var IncidentGradientConceptKeys = []string{
	ConceptKeyIncidentWriteupLanguage,
	ConceptKeyIncidentSignal,
	ConceptKeyRetroTerminology,
}

// ConceptKeywords returns the concept → keywords table used to build
// the fake embedder's basis. Every keyword listed here is a real word
// that appears in EITHER the paired conceptual query OR at least one
// cluster/gradient member for that concept, and no non-fixture corpus
// item accidentally activates any concept. Both invariants are
// mechanically enforced by testkit self-tests.
func ConceptKeywords() map[string][]string {
	return map[string][]string{
		// cost_surprise — ClusterCostSurpriseIDs + ConceptQueryCostSurprise.
		ConceptKeyCostSurprise: {
			// Member-side (present in cluster texts):
			"cost", "anomaly", "egress", "backfill",
			"invoice", "overspend", "tripled", "finance",
			"charges", "forecast", "hosting",
			// Query-side (present in ConceptQueryCostSurprise):
			"unexpected", "surge", "spending", "infrastructure", "monthly",
		},

		// db_cleanup — ClusterDbCleanupIDs + ConceptQueryDbCleanup.
		ConceptKeyDbCleanup: {
			// Member-side:
			"autovacuum", "bloat", "wal", "churn",
			"trimmed", "rows", "freed", "disk",
			"swept", "debris", "table",
			// Query-side:
			"purge", "stale", "index", "background",
		},

		// cred_rotation — ClusterCredRotationIDs + ConceptQueryCredRotation.
		// "token" is deliberately omitted (it appears in a lexical
		// near-miss fixture in another channel and would false-positive
		// there); PC1 still activates via {rotated, unseal, vault}.
		ConceptKeyCredRotation: {
			// Member-side:
			"rotated", "vault", "unseal",
			"cycled", "keys", "credentials", "quarterly",
			"passphrases", "bastion", "reissued", "signing",
			// Query-side:
			"routine", "replacement", "privileged", "authentication", "secrets",
		},

		// incident_writeup_language — one of three concepts activated by
		// ConceptQueryIncidentReview. Member-side words are limited to
		// "postmortem" (in G_close) and "lessons" (in G_mid); query-side
		// is "documenting". Deliberately narrow so G_far does NOT
		// activate this concept — G_far's activation set is the retro-
		// terminology concept alone, producing the gradient's low step.
		ConceptKeyIncidentWriteupLanguage: {
			"postmortem", "lessons",
			"documenting",
		},

		// incident_signal — activated by G_close (sev/outage/timeline/cause)
		// and G_mid (reliability). "blip" is deliberately omitted so
		// corp-infra-redis-fail does NOT false-positive.
		ConceptKeyIncidentSignal: {
			"outage", "sev", "timeline", "cause",
			"reliability",
			"disruption",
		},

		// retro_terminology — activated by G_close (summary) and G_far
		// (sprint, retrospective); query-side "takeaways". G_mid does
		// NOT activate this concept, which is what makes the gradient
		// asymmetric (G_close: 3, G_mid: 2, G_far: 1).
		ConceptKeyRetroTerminology: {
			"summary", "retrospective", "sprint",
			"takeaways",
		},
	}
}

// NewFakeConceptTable builds a *fake.ConceptTable ready for
// EmbedderOptions.ConceptTable. The err return exists because
// fake.NewConceptTable validates the keyword shape; testkit callers
// surface it directly to fail loudly in test setup.
func NewFakeConceptTable() (*fake.ConceptTable, error) {
	return fake.NewConceptTable(ConceptKeywords())
}
