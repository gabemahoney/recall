package testkit

// Constants of the connectors.yaml fixture family (SR-18.2): instance
// names, cycle settings and the distinctive values the invalid
// variants plant, so a "never echoed" check can search an error or a
// status text for them. Builders are in connectors_fixture.go. Every
// name is a host-neutral placeholder (REQ-0).
//
// The distinctive planted values are registered in the SR-10.1
// deny-set (AllConnectorsFixtureLiterals, see lint_test.go); the
// instance names are generic and are not.

import (
	"time"

	"github.com/gabemahoney/recall/testkit/fakeslack"
)

// Instance names.
const (
	// ConnectorsInstanceWork is the primary instance: the JSONL
	// harness's instance, so a state directory prepared by the harness
	// holds instance data under it.
	ConnectorsInstanceWork = JSONLInstance
	// ConnectorsInstanceHome is the second enabled instance of the
	// multi-instance variant.
	ConnectorsInstanceHome = ContractInstanceOther
	// ConnectorsInstanceDisabled is the disabled instance of the
	// multi-instance variant.
	ConnectorsInstanceDisabled = "archive"
	// ConnectorsInstanceRenamed is the name the renamed variant gives
	// the primary instance's source.
	ConnectorsInstanceRenamed = "work-renamed"
)

// Slack instance settings of the Slack-kind variants
// (connectors_slack_fixture.go). The allowlist and the token key come
// from the fake Slack Web API's constants (fakeslack.ChannelPublic,
// fakeslack.ChannelPrivate) and SecretsTokenKey.
const (
	// ConnectorsSlackThreadHorizon is a non-default thread_horizon: with
	// thread_reread_window omitted, D follows it.
	ConnectorsSlackThreadHorizon = 45 * 24 * time.Hour
	// ConnectorsSlackRereadWindow is a thread_reread_window shorter than
	// the default horizon (fakeslack.ShortRereadWindow, the D of the
	// fake's between-D-and-the-horizon thread).
	ConnectorsSlackRereadWindow = fakeslack.ShortRereadWindow
	// ConnectorsSlackRescanWindow and ConnectorsSlackRescanPeriod are a
	// non-default rescan_window and rescan_period (the defaults are
	// config.DefaultSlackRescanWindow, 7 days, and
	// config.DefaultSlackRescanPeriod, 15 minutes).
	ConnectorsSlackRescanWindow = 3 * 24 * time.Hour
	ConnectorsSlackRescanPeriod = 10 * time.Minute
)

// Cycle settings of the settings variants. Each differs from its
// default, and they satisfy every bound (budget below cycle, cycle at
// least 1s and below the default 15m membership_max_age, as the
// cross-file rule requires).
const (
	// ConnectorsCycleInterval is the explicit cycle_interval.
	ConnectorsCycleInterval = 30 * time.Second
	// ConnectorsBackfillBudget is the explicit backfill_budget.
	ConnectorsBackfillBudget = 10 * time.Second
	// ConnectorsPosterRefreshPeriod is the explicit
	// poster_refresh_period.
	ConnectorsPosterRefreshPeriod = 5 * time.Minute
	// ConnectorsCycleOnlyInterval is the cycle_interval of the variant
	// that sets no budget, so the default budget follows it (half of
	// it, config.DefaultBackfillBudget).
	ConnectorsCycleOnlyInterval = 40 * time.Second
	// ConnectorsServeCycleInterval is the minimum cycle_interval, for
	// the fast-cycle variants (ConnectorsSingleCycle,
	// ConnectorsMultiCycle) an acceptance test of a real serve polls:
	// cycles about a second apart, so a change to a source shows within
	// seconds.
	ConnectorsServeCycleInterval = time.Second
)

// connectorsPlantStem starts every planted string value. It is
// registered in the deny-set, so it covers every value built on it.
const connectorsPlantStem = "orrery"

// connectorsPlantMalformedPrefix starts the malformed instance name: an
// uppercase letter and a ':' make it malformed.
const connectorsPlantMalformedPrefix = "Orrery:"

// Planted values of the invalid variants. Each appears in its variant's
// file and must never appear in an error or status text.
const (
	// ConnectorsPlantSourcePath is the jsonl path of every invalid
	// variant's entries: absolute, so it is never the problem itself.
	// It need not exist: a missing source is not a config problem.
	ConnectorsPlantSourcePath = "/" + connectorsPlantStem + "-source/source.jsonl"
	// ConnectorsPlantRootKey and ConnectorsPlantRootValue are an
	// unknown key, and its value, at the root.
	ConnectorsPlantRootKey   = connectorsPlantStem + "_root_key"
	ConnectorsPlantRootValue = connectorsPlantStem + "-root-value"
	// ConnectorsPlantInstanceKey and ConnectorsPlantInstanceValue are
	// an unknown key, and its value, inside an entry.
	ConnectorsPlantInstanceKey   = connectorsPlantStem + "_instance_key"
	ConnectorsPlantInstanceValue = connectorsPlantStem + "-instance-value"
	// ConnectorsPlantUnterminated opens a double-quoted scalar that
	// never closes, so the file is not parsable YAML.
	ConnectorsPlantUnterminated = connectorsPlantStem + "-unterminated"
	// ConnectorsPlantNotBool is an enabled value that is not a boolean.
	ConnectorsPlantNotBool = connectorsPlantStem + "-maybe"
	// ConnectorsPlantEmptyValueName names the entry of the empty-value
	// variant (whose empty key has no value to plant).
	ConnectorsPlantEmptyValueName = connectorsPlantStem + "-empty"
	// ConnectorsPlantNoPathName names the entry that lacks its
	// required path.
	ConnectorsPlantNoPathName = connectorsPlantStem + "-nopath"
	// ConnectorsPlantUnknownKind is an instance kind no connector has.
	ConnectorsPlantUnknownKind = connectorsPlantStem + "-kind"
	// ConnectorsPlantSlackNoTokenName names the slack entry that lacks
	// its required token_key.
	ConnectorsPlantSlackNoTokenName = connectorsPlantStem + "-notoken"
	// ConnectorsPlantSlackChannelID is a slack channels entry holding a
	// ':', so it is not a composable native ID.
	ConnectorsPlantSlackChannelID = connectorsPlantStem + ":channel"
	// ConnectorsPlantSlackUserID is a dm_bots_add or dm_bots_only entry
	// holding a ':', so it is not a composable native ID.
	ConnectorsPlantSlackUserID = connectorsPlantStem + ":user"
	// ConnectorsPlantSlackUserScalar is a well-formed user ID planted
	// where the shape is wrong (a scalar for a list, a nested list for
	// an entry, a DM key on a jsonl entry).
	ConnectorsPlantSlackUserScalar = connectorsPlantStem + "-user"
	// ConnectorsPlantSlackTokenKey is a token_key outside the
	// secrets-file key grammar (it holds '-').
	ConnectorsPlantSlackTokenKey = connectorsPlantStem + "-token-key"
	// ConnectorsPlantSlackHorizon and ConnectorsPlantSlackRereadOverHorizon
	// are a thread_horizon and a thread_reread_window longer than it.
	ConnectorsPlantSlackHorizon           = "4127h"
	ConnectorsPlantSlackRereadOverHorizon = "4129h"
	// ConnectorsPlantZeroDuration is a zero duration, spelled so it is
	// distinctive.
	ConnectorsPlantZeroDuration = "0000m"
	// ConnectorsPlantSlackRescanValue is a well-formed rescan_window
	// value planted on a jsonl entry, where the key is unknown.
	ConnectorsPlantSlackRescanValue = "4133h"
	// ConnectorsPlantRelativePath is a relative jsonl path.
	ConnectorsPlantRelativePath = connectorsPlantStem + "-relative/source.jsonl"
	// ConnectorsPlantMalformedName is an instance name with an
	// uppercase letter and a ':'.
	ConnectorsPlantMalformedName = connectorsPlantMalformedPrefix + connectorsPlantStem
	// ConnectorsPlantDuplicateName is the name two entries share.
	ConnectorsPlantDuplicateName = connectorsPlantStem + "-twin"
	// ConnectorsPlantMalformedDuration is not a Go duration.
	ConnectorsPlantMalformedDuration = connectorsPlantStem + "-2m"
	// ConnectorsPlantNonPositiveDuration is a negative duration.
	ConnectorsPlantNonPositiveDuration = "-4321s"
	// ConnectorsPlantCycleBelowMinimum is a cycle_interval below 1s.
	ConnectorsPlantCycleBelowMinimum = "937ms"
	// ConnectorsPlantBudgetCycle and ConnectorsPlantBudgetOverCycle
	// are a cycle_interval and a backfill_budget above it.
	ConnectorsPlantBudgetCycle     = "617s"
	ConnectorsPlantBudgetOverCycle = "619s"
	// ConnectorsPlantCycleOverMembership is a cycle_interval above the
	// default membership_max_age (15m): with visibility.yaml leaving
	// that key unset the pair breaks the cross-file rule
	// (ConfigPairCycleOverDefaultMaxAge).
	ConnectorsPlantCycleOverMembership = "16m43s"
)

// AllConnectorsFixtureLiterals enumerates the distinctive planted
// literals for the SR-10.1 deny-set: the stem every planted string
// carries, the mixed-case malformed-name prefix, and the planted
// durations. The instance names are generic and not listed.
var AllConnectorsFixtureLiterals = []string{
	connectorsPlantStem,
	connectorsPlantMalformedPrefix,
	ConnectorsPlantNonPositiveDuration,
	ConnectorsPlantCycleBelowMinimum,
	ConnectorsPlantBudgetCycle,
	ConnectorsPlantBudgetOverCycle,
	ConnectorsPlantCycleOverMembership,
	ConnectorsPlantSlackHorizon,
	ConnectorsPlantSlackRereadOverHorizon,
	ConnectorsPlantZeroDuration,
	ConnectorsPlantSlackRescanValue,
}
