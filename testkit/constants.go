package testkit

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

	// search-quality-beta (4 engineered items — lexical fixtures).
	ItemBetaBeaconThree = "corp-beta-beacon-three"
	ItemBetaErrorPunct  = "corp-beta-error-punct"
	ItemBetaNearMissOne = "corp-beta-near-miss-one"
	ItemBetaNearMissTwo = "corp-beta-near-miss-two"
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

	ItemLaunchPRDSigned, ItemLaunchBetaInvites, ItemLaunchCopyDraft,
	ItemLaunchMetricsPlan, ItemLaunchLegalOK,

	ItemSecPhishReport, ItemSecAuditScope, ItemSecTokenRotate,
	ItemSecVulnReport,

	ItemAlphaBeaconOne, ItemAlphaBeaconTwo, ItemAlphaFreqTriple,
	ItemAlphaFreqSingle, ItemAlphaSoloToken,

	ItemBetaBeaconThree, ItemBetaErrorPunct, ItemBetaNearMissOne,
	ItemBetaNearMissTwo,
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
}
