package testkit

import "fmt"

// This file is the exported constant surface for the seed corpus. Every
// channel, every author, every external ID, and both ends of the
// timestamp range have a name here — SR-10.1 forbids test files
// outside testkit from typing these values as literals. Drift between
// this file and testdata/corpus/*.jsonl fails Load loudly (see
// verifyChannels / verifyItemIDs in testkit.go).

// SourceSlackfake is the ingest.Source value every corpus item carries.
// A dedicated fake-Slack source string keeps corpus rows distinguishable
// from any future real-slack-connector rows in a shared database.
const SourceSlackfake = "slackfake"

// Channel constants. Each must be backed by a testdata/corpus/<name>.jsonl
// file whose new-item events all carry Scope == the constant value.
//
// The three original E1 channels carry the narrative "browse-shaped"
// content; the two search-quality-* channels carry engineered items
// with pinned token distributions used by the lexical (E2) and later
// hybrid/semantic (E4/E3) query entries. Keeping engineered content in
// its own channels means an E1 browse assertion pinned to
// eng-infra/launchpad/sec content stays byte-identical when engineered
// items are added or edited.
const (
	ChannelEngInfraEmberwatch = "eng-infra-emberwatch"
	ChannelProductLaunchpad   = "product-launchpad"
	ChannelSecTriageRing      = "sec-triage-ring"
	ChannelSearchQualityAlpha = "search-quality-alpha"
	ChannelSearchQualityBeta  = "search-quality-beta"

	// ChannelRecallStandup is the E7 chunker fixture channel. Six items
	// arranged so tier-1 heuristics chunk deterministically (see the
	// testdata/corpus/recall-standup.jsonl header for the layout).
	ChannelRecallStandup = "recall-standup"
)

// AllChannels enumerates every channel constant in a stable order.
// Load compares this set exactly against the set of *.jsonl files
// found under testdata/corpus/.
var AllChannels = []string{
	ChannelEngInfraEmberwatch,
	ChannelProductLaunchpad,
	ChannelSecTriageRing,
	ChannelSearchQualityAlpha,
	ChannelSearchQualityBeta,
	ChannelRecallStandup,
}

// Author constants. Every corpus row's Author matches one of these.
const (
	AuthorMiraOkafor      = "mira.okafor"
	AuthorSanjayNair      = "sanjay.nair"
	AuthorWenTaylor       = "wen.taylor"
	AuthorPriyankaRao     = "priyanka.rao"
	AuthorLuciaVandenberg = "lucia.vandenberg"
)

// AllAuthors enumerates every author constant. Not enforced against
// the corpus (an author may appear zero times without breaking any
// invariant), but exposed so tests can iterate the full author set
// without repeating literals.
var AllAuthors = []string{
	AuthorMiraOkafor,
	AuthorSanjayNair,
	AuthorWenTaylor,
	AuthorPriyankaRao,
	AuthorLuciaVandenberg,
}

// External-ID constants — one per corpus row. Every "corp-" prefixed
// ID here has a matching row in the corpus; every row has a matching
// constant. Load enforces both directions.
const (
	// eng-infra-emberwatch (10 items).
	ItemInfraOncallBoot   = "corp-infra-oncall-boot"
	ItemInfraTerraDrift   = "corp-infra-tf-drift"
	ItemInfraCanaryFlag   = "corp-infra-canary-flag"
	ItemInfraPostgresVac  = "corp-infra-postgres-vac"
	ItemInfraRedisFail    = "corp-infra-redis-fail"
	ItemInfraDeployRetro  = "corp-infra-deploy-retro"
	ItemInfraKernelCVE    = "corp-infra-kernel-cve"
	ItemInfraCostAlert    = "corp-infra-cost-alert"
	ItemInfraCacheWarmup  = "corp-infra-cache-warmup"
	ItemInfraRunbookMerge = "corp-infra-runbook-merge"

	// product-launchpad (5 items).
	ItemLaunchPRDSigned   = "corp-launch-prd-signed"
	ItemLaunchBetaInvites = "corp-launch-beta-invites"
	ItemLaunchCopyDraft   = "corp-launch-copy-draft"
	ItemLaunchMetricsPlan = "corp-launch-metrics-plan"
	ItemLaunchLegalOK     = "corp-launch-legal-ok"

	// sec-triage-ring (4 items).
	ItemSecPhishReport = "corp-sec-phish-report"
	ItemSecAuditScope  = "corp-sec-audit-scope"
	ItemSecTokenRotate = "corp-sec-token-rotate"
	ItemSecVulnReport  = "corp-sec-vuln-report"

	// search-quality-alpha (5 engineered items — lexical fixtures).
	ItemAlphaBeaconOne  = "corp-alpha-beacon-one"
	ItemAlphaBeaconTwo  = "corp-alpha-beacon-two"
	ItemAlphaFreqTriple = "corp-alpha-freq-triple"
	ItemAlphaFreqSingle = "corp-alpha-freq-single"
	ItemAlphaSoloToken  = "corp-alpha-solo-token"

	// search-quality-beta (4 engineered items — lexical fixtures + 1 E4 hybrid fixture).
	ItemBetaBeaconThree   = "corp-beta-beacon-three"
	ItemBetaErrorPunct    = "corp-beta-error-punct"
	ItemBetaNearMissOne   = "corp-beta-near-miss-one"
	ItemBetaNearMissTwo   = "corp-beta-near-miss-two"
	ItemBetaHybridLexical = "corp-beta-hybrid-lexical" // E4 hybrid "B": exact TokenHybrid, no concept activation

	// recall-standup — E7 chunker fixture (6 items). C1..C4 form ONE
	// tier-1 chunk (same author Mira, sub-10m gaps, no thread marker).
	// SingleAlpha and SingleBeta sit behind >30m boundaries and remain
	// singletons.
	ItemStandupChunkOne    = "corp-standup-chunk-one"
	ItemStandupChunkTwo    = "corp-standup-chunk-two"
	ItemStandupChunkThree  = "corp-standup-chunk-three"
	ItemStandupChunkFour   = "corp-standup-chunk-four"
	ItemStandupSingleAlpha = "corp-standup-single-alpha"
	ItemStandupSingleBeta  = "corp-standup-single-beta"

	// E3 semantic fixtures added in eng-infra-emberwatch (+5).
	// These sit alongside the ten original narrative-shaped items and
	// participate in the paraphrase clusters, similarity gradient, and
	// distractor sets exported below.
	ItemInfraStorageCompact  = "corp-infra-storage-compact"  // PB paraphrase (DB cleanup)
	ItemInfraOnboardingDocs  = "corp-infra-onboarding-docs"  // distractor
	ItemInfraBillingSpike    = "corp-infra-billing-spike"    // PA paraphrase (cost surprise)
	ItemInfraPostmortemDraft = "corp-infra-postmortem-draft" // gradient (closest to incident-review query)
	ItemInfraKeyRefresh      = "corp-infra-key-refresh"      // PC paraphrase (credential rotation)

	// E3 semantic fixtures added in product-launchpad (+3). Two of
	// these (budget-shock, backend-purge) live in this channel so a
	// scope-filtered semantic query can prove the nearest cluster
	// neighbor may sit outside the requested scope.
	ItemLaunchBudgetShock  = "corp-launch-budget-shock"  // PA paraphrase, out-of-scope member
	ItemLaunchBackendPurge = "corp-launch-backend-purge" // PB paraphrase, out-of-scope member
	ItemLaunchRetroSync    = "corp-launch-retro-sync"    // gradient (mid similarity)

	// E3 semantic fixtures added in sec-triage-ring (+3).
	ItemSecCredPurge = "corp-sec-cred-purge" // PC paraphrase (credential rotation)
	ItemSecTeamRetro = "corp-sec-team-retro" // gradient (weakest similarity)
	ItemSecTeamLunch = "corp-sec-team-lunch" // distractor
)

// AllItemExternalIDs enumerates every corpus item constant in the
// order items appear in the corpus files (eng-infra first, then
// launchpad, then sec-triage). Load compares this set exactly against
// the set of external IDs parsed from the corpus.
var AllItemExternalIDs = []string{
	ItemInfraOncallBoot, ItemInfraTerraDrift, ItemInfraCanaryFlag,
	ItemInfraPostgresVac, ItemInfraRedisFail, ItemInfraDeployRetro,
	ItemInfraKernelCVE, ItemInfraCostAlert, ItemInfraCacheWarmup,
	ItemInfraRunbookMerge,
	ItemInfraStorageCompact, ItemInfraOnboardingDocs,
	ItemInfraBillingSpike, ItemInfraPostmortemDraft, ItemInfraKeyRefresh,

	ItemLaunchPRDSigned, ItemLaunchBetaInvites, ItemLaunchCopyDraft,
	ItemLaunchMetricsPlan, ItemLaunchLegalOK,
	ItemLaunchBudgetShock, ItemLaunchBackendPurge, ItemLaunchRetroSync,

	ItemSecPhishReport, ItemSecAuditScope, ItemSecTokenRotate,
	ItemSecVulnReport,
	ItemSecCredPurge, ItemSecTeamRetro, ItemSecTeamLunch,

	ItemAlphaBeaconOne, ItemAlphaBeaconTwo, ItemAlphaFreqTriple,
	ItemAlphaFreqSingle, ItemAlphaSoloToken,

	ItemBetaBeaconThree, ItemBetaErrorPunct, ItemBetaNearMissOne,
	ItemBetaNearMissTwo, ItemBetaHybridLexical,

	ItemStandupChunkOne, ItemStandupChunkTwo, ItemStandupChunkThree,
	ItemStandupChunkFour, ItemStandupSingleAlpha, ItemStandupSingleBeta,
}

// Lexical query tokens and expected result sets. Every lexical query
// entry that names one of these values as its `text` refers to it via
// the constant surface — SR-10.1 forbids test files outside testkit
// from typing the literal.
//
// # Token distributions (pinned by corpus edit)
//
//   - TokenBeacon appears in exactly three items across two channels:
//     ItemAlphaBeaconOne, ItemAlphaBeaconTwo (search-quality-alpha) and
//     ItemBetaBeaconThree (search-quality-beta). This is the SR-10.1
//     "distinctive identifier in exactly-known item set spanning ≥2
//     scopes" fixture, driving the pre-filter proof.
//   - TokenSolo appears in exactly one item (ItemAlphaSoloToken).
//   - TokenFreq appears in exactly two items with a 3× vs 1× frequency
//     variance driving a predictable relative BM25 order
//     (ItemAlphaFreqTriple ranked above ItemAlphaFreqSingle).
//   - TokenAbsent appears in NO corpus item; it's the "token absent
//     from corpus" empty-result probe.
//
// QueryPunctError is the punctuated multi-word error string (SR-10.1
// "distinctive multi-word error string with punctuation" — exercises
// the store's FTS5 sanitization on `:`, quoted-word, and hyphen).
const (
	TokenBeacon     = "Nimbus7Beacon"
	TokenSolo       = "xenolithprobe"
	TokenFreq       = "photonleap"
	TokenAbsent     = "quixotropemachine"
	QueryPunctError = "Segfault: cannot resolve host 'orbital-cache-9'"
)

// BeaconExpectedIDs is the ordered set of items that carry TokenBeacon.
// Relative order among the three items is NOT pinned (BM25 across items
// of comparable length with one occurrence each has no ordering
// guarantee); tests using this constant assert set membership within
// top-k, not exact order.
var BeaconExpectedIDs = []string{
	ItemAlphaBeaconOne, ItemAlphaBeaconTwo, ItemBetaBeaconThree,
}

// BeaconExpectedInAlpha is the subset of BeaconExpectedIDs that lives
// in ChannelSearchQualityAlpha — used by the pre-filter query entry to
// prove that scope filtering runs BEFORE the k-cap.
var BeaconExpectedInAlpha = []string{
	ItemAlphaBeaconOne, ItemAlphaBeaconTwo,
}

// FreqRelativeOrder pins the required relative BM25 ranking for the
// two TokenFreq-bearing items. The triple-occurrence item MUST rank
// strictly above the single-occurrence item.
var FreqRelativeOrder = []string{
	ItemAlphaFreqTriple, ItemAlphaFreqSingle,
}

// Timestamp range covered by the corpus (fixed RFC 3339 literals).
// Use these as after/before bounds so browse-filter tests don't
// re-derive them from wall-clock. TimestampBeforeAll / TimestampAfterAll
// are just-outside sentinels convenient for empty-set assertions.
const (
	TimestampRangeStart = "2027-01-10T09:12:03Z"
	TimestampRangeEnd   = "2027-02-15T16:45:00Z"
	TimestampBeforeAll  = "2027-01-01T00:00:00Z"
	TimestampAfterAll   = "2027-03-01T00:00:00Z"
)

// -----------------------------------------------------------------------
// E3 semantic fixture surface — paraphrase clusters, similarity gradient,
// distractors, and the conceptual queries that pair with them.
//
// Design rules (enforced by testkit self-tests):
//
//   - Cluster members are natural-language rewordings of one concept
//     authored by different people at different timestamps.
//   - At least one cluster member lives in a different scope from the
//     rest so a scope-filtered semantic query proves the nearest
//     neighbor may sit outside the requested scope (SR-10.1
//     out-of-filter proof for semantic mode).
//   - Each cluster's paired ConceptQuery* text and every cluster
//     member's text are token-disjoint (content tokens only, after
//     lowercase/alphanumeric split and stopword removal) — asserted
//     mechanically by TestConceptQueries_TokenDisjointFromCorpusMembers.
//     This is the "genuine semantic similarity, not lexical stuffing"
//     invariant.
//   - Each cluster's concept keywords (see testkit/concepts.go) contain
//     real words present in the actual corpus texts and query, so the
//     concept-basis fake and a real embedding model rank cluster
//     members above unrelated items for the same query.
//
// Timestamp positioning: PA1 (2027-01-24) + PA3 (2027-01-25) sit before
// SemanticTimeCutoff; PA2 (2027-02-04) sits after it. Semantic + time
// filter tests use these to prove a filter excludes a paraphrase whose
// meaning would otherwise be closest.
// -----------------------------------------------------------------------

// ConceptQuery* strings are the canonical conceptual queries paired
// with each paraphrase cluster / gradient. They are content-token
// disjoint from every member of their cluster (a mechanical assertion
// lives in testkit/corpus_test.go). Passed into semantic-mode entries
// as `text`.
const (
	ConceptQueryCostSurprise   = "unexpected surge in monthly infrastructure spending numbers"
	ConceptQueryDbCleanup      = "background purge of stale index pages during quiet hours"
	ConceptQueryCredRotation   = "routine replacement of privileged authentication secrets"
	ConceptQueryIncidentReview = "documenting takeaways from the recent production disruption"
)

// ClusterCostSurpriseIDs is the paraphrase cluster for
// ConceptQueryCostSurprise. Member ItemLaunchBudgetShock lives in
// ChannelProductLaunchpad while the other two live in
// ChannelEngInfraEmberwatch — the out-of-scope member.
var ClusterCostSurpriseIDs = []string{
	ItemInfraCostAlert,
	ItemLaunchBudgetShock,
	ItemInfraBillingSpike,
}

// ClusterDbCleanupIDs is the paraphrase cluster for
// ConceptQueryDbCleanup. ItemLaunchBackendPurge is the
// different-scope member.
var ClusterDbCleanupIDs = []string{
	ItemInfraPostgresVac,
	ItemInfraStorageCompact,
	ItemLaunchBackendPurge,
}

// ClusterCredRotationIDs is the paraphrase cluster for
// ConceptQueryCredRotation. ItemInfraKeyRefresh is the
// different-scope member (eng-infra vs. sec-triage).
var ClusterCredRotationIDs = []string{
	ItemSecTokenRotate,
	ItemInfraKeyRefresh,
	ItemSecCredPurge,
}

// AllParaphraseClusters is the ordered enumeration of paraphrase
// clusters. Self-tests iterate this to enforce the disjointness
// invariant uniformly.
var AllParaphraseClusters = []struct {
	Name  string
	Query string
	IDs   []string
}{
	{"cost_surprise", ConceptQueryCostSurprise, ClusterCostSurpriseIDs},
	{"db_cleanup", ConceptQueryDbCleanup, ClusterDbCleanupIDs},
	{"cred_rotation", ConceptQueryCredRotation, ClusterCredRotationIDs},
}

// GradientIncidentOrder pins the required semantic ordering for
// ConceptQueryIncidentReview: index 0 is the closest paraphrase, index
// N-1 is the farthest. Runner tests assert this exact rank order.
var GradientIncidentOrder = []string{
	ItemInfraPostmortemDraft, // sev-2 postmortem write-up — closest
	ItemLaunchRetroSync,      // reliability blip walkthrough — mid
	ItemSecTeamRetro,         // sprint retrospective — weakest
}

// DistractorIDs are corpus items that share no concept with any of the
// paraphrase clusters or the incident-review gradient. They exist for
// margin assertions: a semantic query for any concept must rank every
// cluster member strictly above every distractor.
var DistractorIDs = []string{
	ItemInfraOnboardingDocs,
	ItemSecTeamLunch,
}

// SemanticTimeCutoff splits ClusterCostSurpriseIDs by timestamp:
// ItemInfraCostAlert (2027-01-24) and ItemInfraBillingSpike (2027-01-25)
// fall BEFORE; ItemLaunchBudgetShock (2027-02-04) falls AFTER. Semantic
// + after/before tests use this constant to prove a time filter
// excludes a paraphrase whose meaning would otherwise be closest.
const SemanticTimeCutoff = "2027-02-01T00:00:00Z"

// ClusterCostSurpriseBeforeCutoff / AfterCutoff pin the partition.
var (
	ClusterCostSurpriseBeforeCutoff = []string{ItemInfraCostAlert, ItemInfraBillingSpike}
	ClusterCostSurpriseAfterCutoff  = []string{ItemLaunchBudgetShock}
)

// ConceptQueryStopwords is the deny-list of tokens excluded when the
// self-test computes content-token disjointness between a ConceptQuery
// and its cluster members. Kept in the exported surface so the
// disjointness rule is inspectable in one place.
var ConceptQueryStopwords = map[string]struct{}{
	"a": {}, "an": {}, "the": {}, "and": {}, "or": {}, "of": {},
	"to": {}, "for": {}, "on": {}, "in": {}, "is": {}, "at": {},
	"by": {}, "with": {}, "from": {}, "our": {}, "we": {}, "i": {},
	"this": {}, "that": {}, "these": {}, "those": {}, "be": {},
	"are": {}, "was": {}, "were": {}, "will": {}, "has": {},
	"have": {}, "had": {}, "it": {}, "its": {}, "as": {}, "but": {},
	"if": {}, "so": {}, "up": {}, "out": {}, "into": {}, "over": {},
	"again": {}, "once": {}, "no": {}, "not": {}, "my": {}, "me": {},
	"us": {}, "you": {}, "your": {}, "all": {}, "every": {}, "some": {},
	"any": {}, "other": {}, "them": {}, "they": {}, "do": {},
	"does": {}, "did": {}, "would": {}, "should": {}, "could": {},
	"may": {}, "might": {}, "must": {}, "than": {}, "then": {},
	"when": {}, "where": {}, "why": {}, "how": {}, "what": {},
	"who": {}, "which": {}, "been": {}, "s": {}, "next": {},
}

// -----------------------------------------------------------------------
// E9 annotation-fixture surface — tag/key literals used by the
// setup_annotations block on entries under
// testkit/testdata/queries/annotation/*.jsonl.
//
// Every value here is authored to be trivially disjoint from any tag,
// key, or value that a corpus item carries as ingest-time metadata,
// EXCEPT AnnotationParityKey / AnnotationParityValue — those are
// intentionally set to (severity, sev3) so the parity entry can filter
// on a key that ALREADY exists as ingest-time metadata on one corpus
// item (ItemInfraRedisFail) AND that setup attaches to a DIFFERENT
// corpus item post-hoc; both matches must surface through the single
// shared pair-evaluation path (SR-1.6 provenance-independence proof).
//
// Names are deliberately verbose ("annot-fixture-*") so lint hits
// against literal typing outside testkit read unambiguously as
// annotation-fixture violations.
// -----------------------------------------------------------------------
const (
	// AnnotationTagPositive is the tag attached to a single corpus item
	// by the tag-positive entry's setup step; the filter expressed as
	// {key: AnnotationTagPositive, value: ""} pairs-form matches exactly
	// that item (grammar decision — see /tmp/dobee-e9-question-1.md).
	AnnotationTagPositive = "annot-fixture-tag-positive"

	// AnnotationTagAcrossScopes is attached to two corpus items in
	// different scopes; a scope+tag conjunction must AND-narrow to the
	// in-scope member only, proving browse+scope composition with the
	// annotation filter dimension.
	AnnotationTagAcrossScopes = "annot-fixture-tag-and-scope"

	// AnnotationTagSemantic is attached to one paraphrase-cluster member
	// so a semantic query + tag filter under E3's set-membership rule
	// narrows the returned top-k to that member (semantic ranking
	// composes with the same annotation filter path).
	AnnotationTagSemantic = "annot-fixture-tag-semantic"

	// AnnotationTagUnmatched is a tag NO setup step attaches. A filter
	// on it must return an empty result (negative entry — the "value
	// no item carries" branch of the release-validation acceptance).
	AnnotationTagUnmatched = "annot-fixture-tag-nomatch"

	// AnnotationParityKey / AnnotationParityValue name a key that
	// EXISTS as ingest-time metadata on ItemInfraRedisFail (see
	// eng-infra-emberwatch.jsonl: metadata_json carries
	// "severity":"sev3") AND is attached post-hoc to a DIFFERENT
	// corpus item by the parity entry's setup step. A single filter
	// on {AnnotationParityKey, AnnotationParityValue} must return
	// both items — the mechanical proof of provenance-independent
	// filtering (SR-1.6, Epic DONE).
	AnnotationParityKey   = "severity"
	AnnotationParityValue = "sev3"

	// AnnotationEmptyMarkerKey is attached with an EMPTY value by the
	// empty-marker entry's setup step. A filter expressed as
	// {AnnotationEmptyMarkerKey, ""} must reach the marker item —
	// SR-1.6's key-exists-marker reachability pin: the marker must be
	// writable AND reachable through the filter grammar, not
	// writable-but-unreachable.
	AnnotationEmptyMarkerKey = "annot-fixture-marker-only"
)

// AllAnnotationTagLiterals enumerates every annotation-fixture tag/key
// literal that a test file might type verbatim. The SR-10.1 lint's
// deny-set includes this set so a test file outside testkit that
// hand-typed one of these strings fails the lint with the same "use a
// constant" guidance as the corpus-literal case.
var AllAnnotationTagLiterals = []string{
	AnnotationTagPositive,
	AnnotationTagAcrossScopes,
	AnnotationTagSemantic,
	AnnotationTagUnmatched,
	AnnotationEmptyMarkerKey,
	// AnnotationParityKey/Value are intentionally excluded — the key
	// literal "severity" collides with pre-existing ingest-time metadata
	// (a corpus row already carries it), so denying it in test files
	// would over-reach the "no-corpus-literals-outside-testkit" intent.
}

// -----------------------------------------------------------------------
// E4 hybrid three-hit-kinds fixture surface.
//
// The hybrid entry pairs a paraphrase of ConceptQueryCostSurprise with
// a distinctive lexical token (TokenHybrid). Three items constitute the
// "three hit kinds" the acceptance requires:
//
//   HybridTrioAConceptualOnly — cost-surprise cluster member, lacks
//     TokenHybrid. Semantic mode surfaces it; lexical mode does not.
//   HybridTrioBLexicalOnly    — carries TokenHybrid, activates zero
//     concepts. Lexical mode surfaces it; semantic mode does not.
//   HybridTrioCBoth           — cost-surprise cluster member AND
//     carries TokenHybrid (appended to ItemInfraBillingSpike's text).
//     Both pure modes surface it; hybrid mode surfaces it too.
//
// TokenHybrid appears in EXACTLY two corpus items (HybridTrioBLexicalOnly
// and HybridTrioCBoth) — the pinned distribution is asserted by the
// self-tests alongside TokenBeacon/TokenSolo/TokenFreq.
// -----------------------------------------------------------------------

// TokenHybrid is the distinctive exact token used by the hybrid three-
// hit-kinds fixture. It contains no letters that any concept keyword
// carries (concept-silent when tokenized), so an item carrying only
// this token activates no concept.
const TokenHybrid = "HybridSentinel42"

// HybridTrioAConceptualOnly / HybridTrioBLexicalOnly / HybridTrioCBoth
// name the three-hit-kinds items in one place so query entries,
// behavioral assertions, and diagnostics agree on which item plays
// which role.
const (
	HybridTrioAConceptualOnly = ItemInfraCostAlert
	HybridTrioBLexicalOnly    = ItemBetaHybridLexical
	HybridTrioCBoth           = ItemInfraBillingSpike
)

// HybridTrioExpectedIDs is the set the hybrid entry asserts inside
// top-k. Order among the three is NOT pinned — RRF fusion has no
// stable inter-item guarantee for items surfacing on different sides
// (semantic vs. lexical) of the fusion.
var HybridTrioExpectedIDs = []string{
	HybridTrioAConceptualOnly,
	HybridTrioBLexicalOnly,
	HybridTrioCBoth,
}

// HybridTokenBearingIDs enumerates every corpus item whose text carries
// TokenHybrid. Self-tests iterate this to keep the "exactly two items"
// distribution honest.
var HybridTokenBearingIDs = []string{
	HybridTrioBLexicalOnly,
	HybridTrioCBoth,
}

// -----------------------------------------------------------------------
// E7 chunker fixture surface — tokens + expected constituent order for
// the recall-standup fixture. Every value here is authored to be
// disjoint from every other token/text/constant so a lint hit on one
// of these names points unambiguously at the chunking fixture.
// -----------------------------------------------------------------------

// TokenChunkable appears in EVERY recall-standup item exactly once. A
// lexical query for it selects all six items in that scope — after the
// chunkify fold folds C1..C4 into their chunk envelope, the
// returned population is exactly three envelopes (chunk + SingleAlpha
// + SingleBeta), the shape the chunk-shape entry expects.
const TokenChunkable = "ChunkableSentinel99"

// TokenChunkPeak has an asymmetric distribution: 3x in C1, 1x each in
// C2/C3/C4, 1x in SingleAlpha, 0x in SingleBeta. The chunk envelope's
// MAX score aggregation surfaces C1's BM25 as the chunk score,
// beating every singleton envelope's BM25 (single occurrence).
// Result: for a k=2 paginated lexical query on this token, page 1
// contains the chunk envelope + one singleton, page 2 contains the
// remaining singleton — no constituent co-occurs with the chunk.
const TokenChunkPeak = "ChunkablePeak77"

// StandupConstituentPhrase is a natural-language query made of one
// distinctive word from each chunk constituent's text (C1..C4: kickoff,
// followup, action, wrap) and none from a singleton's. The word choice
// shapes only hybrid's ranking: hybrid's OR-token lexical leg matches
// chunk constituents alone, so they crowd the head of the fused item
// ranking, and the item hits at a depth of max_total+1 fold into fewer
// envelopes than that (b.vwm). The semantic ranking is not designed: the
// phrase carries no concept keyword, so the fake embedder orders the
// items by its hash component, which a small text edit can change. A test
// that relies on constituents outranking a singleton in either mode
// asserts it as a premise.
const StandupConstituentPhrase = "morning standup kickoff followup action wrap"

// StandupChunkConstituentsInOrder is the constituent list of the ONE
// tier-1 chunk written by the chunker for recall-standup. Chunk write
// order = chronological ASC (ChunkWrite is authored from the
// chronologically-ordered span). Behavioral tests use this to assert
// constituent ordering on the returned envelope without typing the
// external IDs verbatim.
var StandupChunkConstituentsInOrder = []string{
	ItemStandupChunkOne,
	ItemStandupChunkTwo,
	ItemStandupChunkThree,
	ItemStandupChunkFour,
}

// StandupSingletons are the recall-standup items that MUST remain
// singletons (not grouped into any chunk) under tier-1 heuristics.
var StandupSingletons = []string{
	ItemStandupSingleAlpha,
	ItemStandupSingleBeta,
}

// StandupAllPopulation is the full three-envelope population a
// TokenChunkable query on scope=recall-standup returns after the
// chunkify fold folds C1..C4. Order-agnostic — used with
// ordering=set assertions.
var StandupAllPopulation = []string{
	ItemStandupChunkOne, // first constituent identifies the chunk envelope in runner GotIDs
	ItemStandupSingleAlpha,
	ItemStandupSingleBeta,
}

// HybridQueryText is the mixed conceptual-phrase + exact-token query
// text used by the hybrid, semantic, and lexical entries in
// testdata/queries/hybrid/. Kept as a constant so behavioral tests can
// re-issue the same string without literal drift.
const HybridQueryText = "unexpected surge in monthly infrastructure spending numbers HybridSentinel42"

// itemChannel maps every ItemExternalID prefix to its owning channel.
// Kept alongside the constants so a channel-scoped Load filter can
// derive the expected item subset without a second source of truth.
var itemChannelPrefix = []struct {
	Prefix  string
	Channel string
}{
	{"corp-infra-", ChannelEngInfraEmberwatch},
	{"corp-launch-", ChannelProductLaunchpad},
	{"corp-sec-", ChannelSecTriageRing},
	{"corp-alpha-", ChannelSearchQualityAlpha},
	{"corp-beta-", ChannelSearchQualityBeta},
	{"corp-standup-", ChannelRecallStandup},
	{"corp-bulk-noise-", ChannelBulkNoiseFanout},
}

// -----------------------------------------------------------------------
// Optional corpus surface (SR-10.4 default-max-total-cap fixture).
//
// The bulk-noise-fanout channel lives at testkit/testdata/corpus_optional/
// and is loaded ONLY when the caller opts in via
// Options.IncludeOptionalChannels. It carries 110 homogeneous items in
// one scope authored by AuthorOrionMatsuda so a paginated walk under
// the default max_total cap of 100 proves the cap fires (SR-5.4).
//
// Kept separate from the default corpus so the pre-E16 suite of unit
// tests that implicitly assume a small corpus stays untouched: a
// test that does not opt in sees the pre-E16 corpus population, and a
// test that DOES opt in (the SR-10.4 contract acceptance) is by
// definition designed to reason about a candidate pool that exceeds
// DefaultK (25) and DefaultMaxTotal (100) — the 110-item channel
// forces the default max_total cap to fire across multiple pages.
// -----------------------------------------------------------------------

// ChannelBulkNoiseFanout is the opt-in bulk channel. Not in AllChannels
// — the drift check for AllChannels covers the default corpus only;
// AllOptionalChannels covers the opt-in set.
const ChannelBulkNoiseFanout = "bulk-noise-fanout"

// AuthorOrionMatsuda authors every ChannelBulkNoiseFanout item. Not in
// AllAuthors — AllAuthors mirrors AllChannels and covers only the
// default corpus.
const AuthorOrionMatsuda = "orion.matsuda"

// TokenBulkNoiseSentinel55 appears in every ChannelBulkNoiseFanout item
// exactly once. Used by lexical/browse queries that need a filter
// selecting the full 110-item population.
const TokenBulkNoiseSentinel55 = "BulkNoiseSentinel55"

// AllOptionalChannels enumerates every opt-in channel. Load's drift
// enforcement iterates this set only when the caller opts in.
var AllOptionalChannels = []string{
	ChannelBulkNoiseFanout,
}

// BulkNoiseItemCount is the exact population of ChannelBulkNoiseFanout.
// Used by SR-5.4 contract entries as the pre-cap candidate pool size.
const BulkNoiseItemCount = 110

// bulkNoiseExternalID renders the i-th bulk item's external ID (1-based).
// Kept as a helper so the drift check and any consumer that wants to
// name a specific bulk item share one derivation.
func bulkNoiseExternalID(i int) string {
	return fmt.Sprintf("corp-bulk-noise-%03d", i)
}

// AllOptionalItemExternalIDs enumerates every opt-in item constant. Load
// compares this set exactly against the set of external IDs parsed from
// the opt-in corpus when opted in.
var AllOptionalItemExternalIDs = func() []string {
	out := make([]string, 0, BulkNoiseItemCount)
	for i := 1; i <= BulkNoiseItemCount; i++ {
		out = append(out, bulkNoiseExternalID(i))
	}
	return out
}()

// -----------------------------------------------------------------------
// SR-10.4 contract-entry constant surface: expected error strings,
// filter-dimension negatives, cursor-rejection kind labels, and the
// per-request max_total override target.
// -----------------------------------------------------------------------

// SourceUnknown is the source string used by the SR-10.4 source-negative
// filter entry. No corpus item carries it — a filter on it must return
// an empty envelope slice.
const SourceUnknown = "no-such-source-slackfake"

// NonexistentConversation is a conversation scope that exists in no
// fixture: no corpus or optional-corpus channel, no All* slice, no
// connector constant (connectors_constants.go) and no JSONL fixture
// (testdata/jsonl/). Paired with any source it names a conversation no
// store built from testkit fixtures holds. The visibility tests use it
// to build a decision restricted to a nonexistent conversation, and to
// compare a page for an invisible conversation with the page for a
// nonexistent one (SR-12.4). Placeholder form (REQ-0).
const NonexistentConversation = "C0EXAMPLE90"

// AuthorUnknown is the author string used by the SR-10.4 author-negative
// filter entry. No corpus item is authored by it.
const AuthorUnknown = "no.such.author"

// MetadataUnknownKey is the metadata key used by the SR-10.4
// metadata-negative filter entry. No corpus item's MetadataJSON carries
// it and no setup step attaches it — a filter must return empty.
const MetadataUnknownKey = "annot-fixture-metadata-no-such-key"

// SR-10.4 cursor-rejection kind labels. These are the on-disk strings
// entries author in `expected.expected_cursor_error_kind`; the runner
// maps them to core.CursorErrorKind and asserts via errors.As on the
// returned *core.CursorError.
const (
	CursorErrorKindEmpty     = "empty"
	CursorErrorKindMalformed = "malformed"
	CursorErrorKindVersion   = "version"
)

// InvalidCursorVersionMismatch is a hand-crafted base64 token that
// decodes cleanly but carries version 0x00 (the runtime rejects any
// version != 0x01 at DecodeCursor). Produced verbatim by the acceptance
// suite; pinned here so an entry file references it by name rather than
// by an opaque literal.
//
// Value: base64-raw-URL encoding of [0x00, '{', '}'].
const InvalidCursorVersionMismatch = "AHt9"

// InvalidCursorMalformed is a non-base64 string; DecodeCursor rejects
// it at the base64 stage with CursorErrMalformed.
const InvalidCursorMalformed = "not*valid*base64!"

// InvalidCursorEmpty is the empty string — DecodeCursor rejects with
// CursorErrEmpty. Kept as a name so entry files author "empty" without
// a semantically hidden empty JSON string.
const InvalidCursorEmpty = ""

// HalfLifeErrorSubstring names the substring the SR-10.4 error_case
// runner asserts is present in the rejection body when raw_half_life_days
// carries an invalid value. The MCP handler (internal/mcp/server.go) uses
// the "half_life_days must be" wording; asserting the substring keeps the
// entry surface-agnostic.
const HalfLifeErrorSubstring = "half_life_days must be"

// MCPQueryToolName is the wire spelling of the recall_query MCP tool
// (see internal/mcp/server.go queryToolName). Kept as a package-local
// constant — mirroring mcpStatusToolName — so a spelling change on the
// server side surfaces here as a test-visible failure rather than a
// silent drift, and no runner inlines the literal (SR-10.3).
const MCPQueryToolName = "recall_query"

// SR-10.4 per-request max_total override target. Chosen well under the
// bulk fixture's 110-item pool AND under the DefaultMaxTotal=100 so the
// override entry proves the override applies without ambiguity.
const MaxTotalOverride = 37

// SR-10.4 surface-name labels for cursor round-trip entries. The
// queries loader validates against this set; the runner treats them as
// metadata (execution goes through core.QueryPage at the unit tier —
// the acceptance-tier cross-surface parity is asserted by
// cross_surface_cursor_test.go).
const (
	SurfaceCLI = "cli"
	SurfaceMCP = "mcp"
)

// AllSurfaceLabels enumerates every valid issuing/resuming surface
// label. Loader validation uses it.
var AllSurfaceLabels = []string{SurfaceCLI, SurfaceMCP}

// DefaultMCPIntent is the fresh-query intent RunMCP substitutes when an
// acceptance SurfaceRequest reaches the MCP surface without an explicit
// Intent (SR-5.2). The MCP recall_query handler requires a non-empty
// intent on every fresh (cursorless) call — a deliberate breaking change
// for existing clients — so this constant is the single place the runner
// supplies one on the suite's behalf. It exists ONLY so the cross-surface
// acceptance suite stays green across that breaking change without any
// test file typing an intent literal: the CLI leaves intent absent (the
// surface keeps it optional), and RunMCP fills THIS value in for the MCP
// leg. The string is deliberately a generic, corpus-disjoint sentinel so
// it never collides with a query_log.intent assertion or an SR-10.1
// deny-set fragment. Registered in the lint deny-set (see
// AllSurfaceIntentLiterals) so a test file that hand-types it fails the
// same "use a constant" lint as a corpus literal.
const DefaultMCPIntent = "acceptance harness default intent"

// AllSurfaceIntentLiterals enumerates the testkit-authored intent
// literals a test file might type verbatim. The SR-10.1 lint deny-set
// includes this set so a test file outside testkit that hand-typed the
// default intent fails the lint with the same "use a constant" guidance
// as a corpus literal. Kept as a slice (mirroring
// AllAnnotationTagLiterals) so a future second intent literal joins here
// rather than in the lint's builder.
var AllSurfaceIntentLiterals = []string{
	DefaultMCPIntent,
}
