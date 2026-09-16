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
const (
	ChannelEngInfraEmberwatch = "eng-infra-emberwatch"
	ChannelProductLaunchpad   = "product-launchpad"
	ChannelSecTriageRing      = "sec-triage-ring"
)

// AllChannels enumerates every channel constant in a stable order.
// Load compares this set exactly against the set of *.jsonl files
// found under testdata/corpus/.
var AllChannels = []string{
	ChannelEngInfraEmberwatch,
	ChannelProductLaunchpad,
	ChannelSecTriageRing,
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
}
