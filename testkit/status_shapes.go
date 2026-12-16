package testkit

// status-serialization shape surface. The binding
// surfaces — CLI `recall status` and MCP recall_status — both
// serialize one shared availability.Status struct; its JSON shape IS
// the cross-surface contract. Every field name, every enum value, and
// every expected key set has a named constant here so tests reference
// the shape by name and a future field rename / drop / add breaks one
// line of the deny-set rather than silently drifting across surfaces.
//
// Nothing outside testkit should type these JSON key strings as
// literals — the "no literals outside testkit" convention
// extends to this cross-surface wire contract by policy.

import (
	"fmt"
	"strings"
	"time"
)

// Top-level Status field names. Match the json tags on
// internal/availability.Status.
const (
	StatusFieldQuery   = "query"
	StatusFieldIngest  = "ingest"
	StatusFieldUpgrade = "upgrade"
	StatusFieldCatchUp = "catch_up"
)

// PathStatus field names. Match the json tags on
// internal/availability.PathStatus. Reason carries `omitempty` — it
// must be ABSENT when the path is operational and PRESENT (non-empty)
// when the path is not-operational.
const (
	StatusFieldState  = "state"
	StatusFieldReason = "reason"
)

// Progress field names. Match the json tags on internal/availability's
// UpgradeProgress and CatchUpProgress.
const (
	StatusFieldInProgress = "in_progress"
	StatusFieldDone       = "done"
	StatusFieldTotal      = "total"
)

// PathState wire values. The two literal strings the aggregator emits for the
// binary path state — any drift here is a wire-format break.
const (
	StatusStateOperational    = "operational"
	StatusStateNotOperational = "not_operational"
)

// StatusTopLevelKeysNoUpgrade is the expected top-level Status key set
// when no upgrade is running (the `upgrade` field is elided by
// omitempty).
var StatusTopLevelKeysNoUpgrade = []string{
	StatusFieldQuery,
	StatusFieldIngest,
}

// StatusTopLevelKeysWithUpgrade is the expected top-level Status key
// set when an upgrade IS in progress (the `upgrade` sub-object is
// present).
var StatusTopLevelKeysWithUpgrade = []string{
	StatusFieldQuery,
	StatusFieldIngest,
	StatusFieldUpgrade,
}

// PathStatusKeysOperational is the expected PathStatus key set when
// State == "operational": reason is elided by omitempty so ONLY state
// is present.
var PathStatusKeysOperational = []string{
	StatusFieldState,
}

// PathStatusKeysDown is the expected PathStatus key set when State ==
// "not_operational": both state AND reason must be present and reason
// must be non-empty.
var PathStatusKeysDown = []string{
	StatusFieldState,
	StatusFieldReason,
}

// UpgradeProgressKeys is the expected sub-object key set for the
// `upgrade` field when it is present. All three fields are emitted
// unconditionally (no omitempty on the sub-object).
var UpgradeProgressKeys = []string{
	StatusFieldInProgress,
	StatusFieldDone,
	StatusFieldTotal,
}

// CatchUpProgressKeys is the full Catch-Up form for admin and open mode;
// CatchUpProgressKeysRedacted is every other audience's count-free form.
var (
	CatchUpProgressKeys         = []string{StatusFieldInProgress, StatusFieldDone, StatusFieldTotal}
	CatchUpProgressKeysRedacted = []string{StatusFieldInProgress}
)

// StatusTopLevelKeysWithCatchUp extends the baseline without changing it.
// Compose other audiences and optional blocks with StatusKeysWith.
var StatusTopLevelKeysWithCatchUp = StatusKeysWith(StatusTopLevelKeysNoUpgrade, StatusFieldCatchUp)

// Catch-Up occupies the upgrade-line position. Unlike upgrade's not-yet-counted
// form, a full Catch-Up line includes counts even when total is zero.
const (
	StatusTableCatchUpInProgress   = "catch-up: in progress"
	StatusTableCatchUpCountsFormat = "catch-up: %d of %d"
)

// Supervisor block. The `supervisor` top-level field
// is present only when a supervisor has written state to the state
// directory; its spellings match the json tags on
// internal/availability.SupervisorStatus, SupervisorChild,
// SupervisorChildExit, SupervisorChildBackoff and SupervisorChildDevice.
// Tests outside testkit name the block's keys, verdicts and child states
// only through these constants.
const (
	StatusFieldSupervisor = "supervisor"

	SupervisorFieldHeartbeat       = "heartbeat"
	SupervisorFieldLastHeartbeatAt = "last_heartbeat_at"
	SupervisorFieldStoppedAt       = "stopped_at"
	SupervisorFieldChildren        = "children"

	SupervisorChildFieldName             = "name"
	SupervisorChildFieldState            = "state"
	SupervisorChildFieldReason           = "reason"
	SupervisorChildFieldRestartsLastHour = "restarts_last_hour"
	SupervisorChildFieldLastExit         = "last_exit"
	SupervisorChildFieldBackoff          = "backoff"

	// SupervisorChildFieldStartedDegraded and
	// SupervisorChildFieldMissingSidecars are serve's degraded-start
	// keys: present only when serve's current process was launched
	// before every sidecar was ready (readiness_bound expired, or a
	// relaunch while a sidecar was down). missing_sidecars lists the
	// sidecars that were not ready, in start order (embedder, chunker).
	SupervisorChildFieldStartedDegraded = "started_degraded"
	SupervisorChildFieldMissingSidecars = "missing_sidecars"

	// SupervisorChildFieldDeviceMode is the chunker's device mode: the
	// chunker.device_mode its current process was launched in (one of
	// SupervisorDeviceModes). Present only while a chunker process is
	// recorded, and never on serve or the embedder.
	SupervisorChildFieldDeviceMode = "device_mode"

	// SupervisorChildFieldDevice is a sidecar's selected device: present
	// only while an embedder process, or a chunker process in a GPU
	// device mode (dedicated or shared), is recorded, with the device it
	// was launched on (chosen from `nvidia-smi -L` at that launch). Its
	// keys are the SupervisorDeviceField* constants; mig_device_index is
	// present only for a MIG device.
	SupervisorChildFieldDevice = "device"

	SupervisorDeviceFieldUUID           = "uuid"
	SupervisorDeviceFieldGPUIndex       = "gpu_index"
	SupervisorDeviceFieldMIGDeviceIndex = "mig_device_index"

	SupervisorExitFieldAt          = "at"
	SupervisorExitFieldCode        = "code"
	SupervisorExitFieldSignal      = "signal"
	SupervisorExitFieldDescription = "description"

	SupervisorBackoffFieldDelay       = "delay"
	SupervisorBackoffFieldNextAttempt = "next_attempt"
)

// Deployment fields. The `mode` and
// `config_problem` top-level fields are present only in a connector
// deployment or under a recall config problem, never in open mode; `mode_warnings` only in disabled mode. Their spellings
// match the json tags on internal/availability.Status and ConfigProblem.
// Tests outside testkit name these keys and values only through these
// constants.
const (
	StatusFieldMode          = "mode"
	StatusFieldModeWarnings  = "mode_warnings"
	StatusFieldConfigProblem = "config_problem"

	ConfigProblemFieldFile     = "file"
	ConfigProblemFieldProblem  = "problem"
	ConfigProblemFieldKey      = "key"
	ConfigProblemFieldLine     = "line"
	ConfigProblemFieldInstance = "instance"
	ConfigProblemFieldPairFile = "pair_file"
	ConfigProblemFieldPairKey  = "pair_key"
	ConfigProblemFieldPairLine = "pair_line"
	ConfigProblemFieldMessage  = "message"
)

// Deployment mode wire values: enforced or disabled in a connector
// deployment, undetermined when a config problem leaves the mode
// undecided.
const (
	StatusModeEnforced     = "enforced"
	StatusModeDisabled     = "disabled"
	StatusModeUndetermined = "undetermined"
)

// Config-problem codes with no config.*Problem kind behind them: the
// cross-file rule (config.ConfigPairProblemCode) and the "visibility
// config missing" condition (availability.ConfigProblemVisibilityConfigMissing),
// under which the mode stays enforced.
const (
	StatusConfigProblemPair                    = "cycle_not_below_membership_max_age"
	StatusConfigProblemVisibilityConfigMissing = "visibility_config_missing"
)

// StatusTopLevelKeysConnectorDeployment is the expected top-level key
// set in a connector deployment with no upgrade and no supervisor state:
// the paths and the mode.
var StatusTopLevelKeysConnectorDeployment = []string{
	StatusFieldQuery,
	StatusFieldIngest,
	StatusFieldMode,
}

// StatusTopLevelKeysConfigProblem is the expected top-level key set
// under a config problem with no upgrade and no supervisor state: the
// paths, the (undetermined) mode and the config problem. A real
// `recall status` also carries the admin-secret block
// (StatusTopLevelKeysConfigProblemAdminSecret).
var StatusTopLevelKeysConfigProblem = []string{
	StatusFieldQuery,
	StatusFieldIngest,
	StatusFieldMode,
	StatusFieldConfigProblem,
}

// StatusTopLevelKeysDisabled is the expected top-level key set in a
// disabled-mode connector deployment with no upgrade and no supervisor
// state: the paths, the (disabled) mode and its warnings. A real
// `recall status` also carries the admin-secret block
// (StatusTopLevelKeysDisabledAdminSecret).
var StatusTopLevelKeysDisabled = []string{
	StatusFieldQuery,
	StatusFieldIngest,
	StatusFieldMode,
	StatusFieldModeWarnings,
}

// ConfigProblemKeysKeyAndLine is the config_problem key set for a
// problem at a schema key on a known line (for example an empty value
// or a malformed duration).
var ConfigProblemKeysKeyAndLine = []string{
	ConfigProblemFieldFile,
	ConfigProblemFieldProblem,
	ConfigProblemFieldKey,
	ConfigProblemFieldLine,
	ConfigProblemFieldMessage,
}

// ConfigProblemKeysLineOnly is the config_problem key set for a problem
// with a line and no schema key (for example an unparsable file, or an
// unknown key at the root).
var ConfigProblemKeysLineOnly = []string{
	ConfigProblemFieldFile,
	ConfigProblemFieldProblem,
	ConfigProblemFieldLine,
	ConfigProblemFieldMessage,
}

// ConfigProblemKeysFileOnly is the config_problem key set for a problem
// with neither key nor line (an unreadable file).
var ConfigProblemKeysFileOnly = []string{
	ConfigProblemFieldFile,
	ConfigProblemFieldProblem,
	ConfigProblemFieldMessage,
}

// ConfigProblemKeysPairLines is the config_problem key set for the
// cross-file rule: connectors.yaml's file, key and line, then
// visibility.yaml's as pair_file, pair_key and pair_line. A key left at
// its default in its file (or in an absent file) has no line, so
// cycleLine and maxAgeLine say whether line and pair_line are present.
func ConfigProblemKeysPairLines(cycleLine, maxAgeLine bool) []string {
	keys := []string{ConfigProblemFieldFile, ConfigProblemFieldProblem, ConfigProblemFieldKey}
	if cycleLine {
		keys = append(keys, ConfigProblemFieldLine)
	}
	keys = append(keys, ConfigProblemFieldPairFile, ConfigProblemFieldPairKey)
	if maxAgeLine {
		keys = append(keys, ConfigProblemFieldPairLine)
	}
	return append(keys, ConfigProblemFieldMessage)
}

// ConfigProblemKeysVisibilityConfigMissing is the config_problem key set
// for the "visibility config missing" condition: the missing file, the
// code and the refusal text.
var ConfigProblemKeysVisibilityConfigMissing = ConfigProblemKeysFileOnly

// ConfigProblemKeysInstance is the config_problem key set for a
// name-permanence problem (the file missing while the database holds
// instance data, or an instance omitted): the instance comes from the
// database.
var ConfigProblemKeysInstance = []string{
	ConfigProblemFieldFile,
	ConfigProblemFieldProblem,
	ConfigProblemFieldInstance,
	ConfigProblemFieldMessage,
}

// Deployment table rendering (`recall status` without --json). After
// the path table and any upgrade line, and before the supervisor block:
// one line StatusTableModePrefix + mode, then one line
// StatusTableModeWarningPrefix + warning per mode warning (disabled
// mode), then under a config problem (or with visibility.yaml missing)
// one line StatusTableConfigProblemPrefix + the problem's message. Open
// mode prints none of them.
const (
	StatusTableModePrefix          = "mode: "
	StatusTableModeWarningPrefix   = "mode warning: "
	StatusTableConfigProblemPrefix = "config problem: "
)

// Admin-secret block. The `admin_secret` top-level
// field is present in every connector deployment and under every config
// problem (right after config_problem), and never in open mode. It is
// an object holding the admin secret's state alone (never the value,
// its length or a message), so later work can extend its key set. Its
// spellings match the json tags on internal/availability.Status and
// AdminSecretStatus. Tests outside testkit name its keys and states only
// through these constants.
const (
	StatusFieldAdminSecret = "admin_secret"

	AdminSecretFieldState = "state"
)

// Admin-secret state wire values: exactly one per connector deployment
// or config problem. Admin is enabled only in StatusAdminSecretPresent.
const (
	// StatusAdminSecretAbsent: no secrets file, no admin secret in it,
	// or an empty one.
	StatusAdminSecretAbsent = "absent"

	// StatusAdminSecretRejected: the secrets file failed its load checks
	// (not a regular file, not owned, group or other bits, inside the
	// state directory or a git work tree, unreadable) or its parse.
	StatusAdminSecretRejected = "rejected"

	// StatusAdminSecretInsecure: the admin secret fails the strength
	// rule.
	StatusAdminSecretInsecure = "insecure"

	// StatusAdminSecretPresent: the admin secret passes the strength
	// rule.
	StatusAdminSecretPresent = "present"
)

// StatusAdminSecretStates lists the four admin-secret states, for tests
// that show each one.
var StatusAdminSecretStates = []string{
	StatusAdminSecretAbsent,
	StatusAdminSecretRejected,
	StatusAdminSecretInsecure,
	StatusAdminSecretPresent,
}

// AdminSecretKeys is the admin_secret block's key set: the state alone.
var AdminSecretKeys = []string{
	AdminSecretFieldState,
}

// StatusTopLevelKeysConnectorDeploymentAdminSecret is the top-level key
// set a connector deployment with no enabled instance, no upgrade and no
// supervisor state emits once its admin secret is loaded (every real
// `recall status` and recall_status in a connector deployment): the
// paths, the mode and the admin-secret block.
// StatusTopLevelKeysConnectorDeployment is the same set without the
// block, for a status built from a deployment whose secret was not
// loaded.
var StatusTopLevelKeysConnectorDeploymentAdminSecret = []string{
	StatusFieldQuery,
	StatusFieldIngest,
	StatusFieldMode,
	StatusFieldAdminSecret,
}

// StatusTopLevelKeysConnectorHealthAdminSecret is
// StatusTopLevelKeysConnectorHealth plus the admin-secret block: a
// connector deployment with an enabled instance, no upgrade and no
// supervisor state, as real serve and the CLI report it.
var StatusTopLevelKeysConnectorHealthAdminSecret = []string{
	StatusFieldQuery,
	StatusFieldIngest,
	StatusFieldMode,
	StatusFieldAdminSecret,
	StatusFieldConnectors,
}

// StatusTopLevelKeysConfigProblemAdminSecret is the top-level key set
// `recall status` emits under a config problem with no upgrade and no
// supervisor state once its admin secret is loaded: the paths, the
// (undetermined) mode, the config problem and the admin-secret block.
// StatusTopLevelKeysConfigProblem is the same set without the block, for
// a status built from a deployment whose secret was not loaded. (Serve
// never starts under a config problem, so only the CLI reports this.)
var StatusTopLevelKeysConfigProblemAdminSecret = []string{
	StatusFieldQuery,
	StatusFieldIngest,
	StatusFieldMode,
	StatusFieldConfigProblem,
	StatusFieldAdminSecret,
}

// StatusTopLevelKeysDisabledAdminSecret is the top-level key set a
// disabled-mode connector deployment with no enabled instance, no
// upgrade and no supervisor state emits once its admin secret is loaded:
// the paths, the (disabled) mode, its warnings and the admin-secret
// block. An enabled instance adds StatusFieldConnectors.
// StatusTopLevelKeysDisabled is the same set without the block, for a
// status built from a deployment whose secret was not loaded.
var StatusTopLevelKeysDisabledAdminSecret = []string{
	StatusFieldQuery,
	StatusFieldIngest,
	StatusFieldMode,
	StatusFieldModeWarnings,
	StatusFieldAdminSecret,
}

// StatusTopLevelKeysVisibilityConfigMissingAdminSecret is the top-level
// key set a connector deployment without visibility.yaml, with no
// enabled instance, no upgrade and no supervisor state emits once its
// admin secret is loaded: the paths, the (enforced) mode, the
// visibility_config_missing config problem and the admin-secret block.
// It is the same set as StatusTopLevelKeysConfigProblemAdminSecret; only
// the mode differs. An enabled instance adds StatusFieldConnectors.
var StatusTopLevelKeysVisibilityConfigMissingAdminSecret = StatusTopLevelKeysConfigProblemAdminSecret

// Admin-secret table rendering (`recall status` without --json): one
// line StatusTableAdminSecretPrefix + state, after the mode line and
// any config-problem line and before the connector table. Open mode
// prints none.
const StatusTableAdminSecretPrefix = "admin secret: "

// Connector health block. The `connectors` top-level field is
// present only in a connector deployment with at least one enabled
// instance: one entry per enabled instance, sorted by name. It is absent
// in open mode and under a config problem (the enabled set is unknown).
// The spellings match the json tags on
// internal/availability.ConnectorStatus.
const (
	StatusFieldConnectors = "connectors"

	ConnectorFieldName                  = "name"
	ConnectorFieldState                 = "state"
	ConnectorFieldLine                  = "line"
	ConnectorFieldLastSuccessfulCycleAt = "last_successful_cycle_at"

	// ConnectorFieldRateLimited is present (true) only while the
	// instance is being rate limited, whatever its state.
	ConnectorFieldRateLimited = "rate_limited"
	// ConnectorFieldThreadHorizon and ConnectorFieldThreadRereadWindow
	// are the configured thread-reply horizon and re-read window D of
	// an instance whose kind tracks threads (a Slack instance), shown to
	// every caller; absent for a JSONL instance.
	ConnectorFieldThreadHorizon      = "thread_horizon"
	ConnectorFieldThreadRereadWindow = "thread_reread_window"
	// ConnectorFieldRescanWindow and ConnectorFieldRescanPeriod are the
	// configured trailing-rescan window and period of an instance whose
	// kind runs a trailing rescan (a Slack instance), shown to every
	// caller as Go duration strings (for example "168h0m0s"); absent for
	// a JSONL instance.
	ConnectorFieldRescanWindow = "rescan_window"
	ConnectorFieldRescanPeriod = "rescan_period"
	// ConnectorFieldCredentials is the admin-only configured Credential
	// list, with CredentialKeys on each entry, even before any request.
	// Absent for every non-admin audience (disabled mode included) and
	// for instances without Credentials, including JSONL.
	ConnectorFieldCredentials = "credentials"
	// ConnectorFieldTenantID is the durable native Tenant. Present only for
	// admin and a bound instance, independently of health and Credentials.
	ConnectorFieldTenantID = "tenant_id"
	// ConnectorFieldCutoverPurge is present for admin on each applicable
	// instance, even before health, Credentials or a Tenant are recorded.
	// Every other audience and non-applicable kinds, including JSONL, omit it.
	ConnectorFieldCutoverPurge = "cutover_purge"
	// These aggregate counts are present for every audience, including zero,
	// when the instance has configured Credentials; otherwise both are absent.
	ConnectorFieldCredentialCount    = "credential_count"
	ConnectorFieldCredentialsFailing = "credentials_failing"
	// ConnectorFieldRequestCounts names the retired instance-level key,
	// for absence assertions. Counts now belong to each Credential.
	ConnectorFieldRequestCounts = "request_counts"
	// ConnectorFieldDMListWarning is the DM-list warning: present, for every caller, only when an operator's DM
	// list leaves out at least one bot whose DM would otherwise be
	// included; keys DMListWarningKeys, or DMListWarningKeysAdmin for
	// admin.
	ConnectorFieldDMListWarning = "dm_list_warning"
)

// Cutover Purge field names and lifecycle wire values. Match
// availability.ConnectorCutoverPurgeStatus; counts and times are persisted.
const (
	CutoverPurgeFieldState         = "state"
	CutoverPurgeFieldNote          = "note"
	CutoverPurgeFieldConversations = "conversations"
	CutoverPurgeFieldCompletedAt   = "completed_at"
	CutoverPurgeStatePending       = "pending"
	CutoverPurgeStateRunning       = "running"
	CutoverPurgeStateDone          = "done"
)

// Each set is the exact nested shape for that lifecycle form. Running and
// done include conversations even for zero; only done has completed_at.
var (
	CutoverPurgeKeysPending        = []string{CutoverPurgeFieldState}
	CutoverPurgeKeysRefusedPending = StatusKeysWith(CutoverPurgeKeysPending, CutoverPurgeFieldNote)
	CutoverPurgeKeysRunning        = StatusKeysWith(CutoverPurgeKeysPending, CutoverPurgeFieldConversations)
	CutoverPurgeKeysDone           = StatusKeysWith(CutoverPurgeKeysRunning, CutoverPurgeFieldCompletedAt)
)

// DM-list warning field names (the object at
// ConnectorFieldDMListWarning). Match the json tags on
// internal/availability.ConnectorDMListWarning.
const (
	// DMListWarningFieldBotCount is the number of bots left out, which
	// every caller sees.
	DMListWarningFieldBotCount = "bot_count"
	// DMListWarningFieldPosterIDs are the left-out bots' poster IDs,
	// admin-only: absent for every other audience, disabled mode
	// included, because naming them would reveal that those DMs exist.
	DMListWarningFieldPosterIDs = "poster_ids"
)

// DMListWarningKeys is the DM-list warning's key set for every caller
// but admin: the count alone.
var DMListWarningKeys = []string{DMListWarningFieldBotCount}

// DMListWarningKeysAdmin is admin's DM-list warning key set: the count
// and the poster IDs.
var DMListWarningKeysAdmin = StatusKeysWith(DMListWarningKeys, DMListWarningFieldPosterIDs)

// Credential entry field names. Match ConnectorCredentialStatus; the
// list follows configuration order, never the set of stored names.
const (
	CredentialFieldKey           = "key"
	CredentialFieldRequestCounts = "request_counts"
	CredentialFieldState         = "state"
	CredentialFieldPosterID      = "poster_id"
	CredentialFieldDuplicateOf   = "duplicate_of"
	CredentialFieldNeededScope   = "needed_scope"
)

// CredentialKeys is an unrecorded admin Credential entry's key set, including
// an empty request_counts list when it has no requests in the window.
var CredentialKeys = []string{CredentialFieldKey, CredentialFieldRequestCounts}

// Recorded report shapes. A known poster additionally adds
// CredentialFieldPosterID to any of these sets. Optional notes are included
// only when known and applicable; duplicate and missing_scope never coexist.
var (
	CredentialKeysRecorded     = StatusKeysWith(CredentialKeys, CredentialFieldState)
	CredentialKeysDuplicate    = StatusKeysWith(CredentialKeysRecorded, CredentialFieldDuplicateOf)
	CredentialKeysMissingScope = StatusKeysWith(CredentialKeysRecorded, CredentialFieldNeededScope)
	CredentialKeysWithPoster   = StatusKeysWith(CredentialKeysRecorded, CredentialFieldPosterID)
)

// ConnectorKeysCredentialCounts are the only Credential fields retained for
// every non-admin audience, disabled mode included. ConnectorAdminOnlyKeys
// names the denied fields; CredentialDetailKeys names all nested Credential fields
// for absence checks across shared status, CLI JSON and MCP.
var (
	ConnectorKeysCredentialCounts = []string{ConnectorFieldCredentialCount, ConnectorFieldCredentialsFailing}
	ConnectorAdminOnlyKeys        = []string{ConnectorFieldCredentials, ConnectorFieldTenantID, ConnectorFieldCutoverPurge}
	CredentialDetailKeys          = []string{CredentialFieldKey, CredentialFieldState, CredentialFieldPosterID,
		CredentialFieldDuplicateOf, CredentialFieldNeededScope, CredentialFieldRequestCounts}
)

// Credential health state wire spellings, shared by the status fixtures.
const (
	CredentialStateOK                = "ok"
	CredentialStateRateLimited       = "rate_limited"
	CredentialStateDuplicate         = "duplicate"
	CredentialStateAuth              = "auth"
	CredentialStateMissingScope      = "missing_scope"
	CredentialStateTenantMismatch    = "tenant_mismatch"
	CredentialStateSourceUnavailable = "source_unavailable"
	CredentialStateMalformedSource   = "malformed_source"
	CredentialStateInternal          = "internal"
)

// Request-count entry field names (one entry of a Credential's
// CredentialFieldRequestCounts). Match the json tags on
// internal/availability.ConnectorRequestCount.
const (
	RequestCountFieldMethod        = "method"
	RequestCountFieldLast60Minutes = "last_60_minutes"
	RequestCountFieldBusiestMinute = "busiest_minute"
)

// RequestCountKeys is a request-count entry's key set: the method and
// its two figures, never a conversation.
var RequestCountKeys = []string{
	RequestCountFieldMethod,
	RequestCountFieldLast60Minutes,
	RequestCountFieldBusiestMinute,
}

// Connector health state wire values besides the error classes (which
// are the ingest.ErrorClass strings, for example "malformed_source").
const (
	ConnectorStateOK          = "ok"
	ConnectorStateDegraded    = "degraded"
	ConnectorStateBackfilling = "backfilling"
)

// StatusTopLevelKeysConnectorHealth is the expected top-level key set in
// a connector deployment with an enabled instance, no upgrade and no
// supervisor state: the paths, the mode and the connector block.
var StatusTopLevelKeysConnectorHealth = []string{
	StatusFieldQuery,
	StatusFieldIngest,
	StatusFieldMode,
	StatusFieldConnectors,
}

// ConnectorKeysSucceeded is the entry key set of an unbound instance whose last
// cycle succeeded (ok, degraded or backfilling), or that failed after an earlier
// success with no line to show.
var ConnectorKeysSucceeded = []string{
	ConnectorFieldName,
	ConnectorFieldState,
	ConnectorFieldLastSuccessfulCycleAt,
}

// ConnectorKeysMalformedLine is the entry key set of a malformed_source
// instance with a line and an earlier successful cycle.
var ConnectorKeysMalformedLine = []string{
	ConnectorFieldName,
	ConnectorFieldState,
	ConnectorFieldLine,
	ConnectorFieldLastSuccessfulCycleAt,
}

// ConnectorKeysNeverSucceeded is the entry key set of an instance whose
// cycles have all failed: no last successful cycle (a malformed_source
// state with a line adds ConnectorFieldLine).
var ConnectorKeysNeverSucceeded = []string{
	ConnectorFieldName,
	ConnectorFieldState,
}

// ConnectorKeysUnrecorded is the entry key set of an enabled, unbound instance
// with no recorded health (no cycle has finished yet): the name alone.
var ConnectorKeysUnrecorded = []string{
	ConnectorFieldName,
}

// ConnectorKeysWithTenant adds the Tenant to an admin key set. The input
// remains the shape for an unbound admin entry or an audience from which the
// Tenant is withheld. Credential-free entries can carry a Tenant too.
func ConnectorKeysWithTenant(adminKeys []string) []string {
	return StatusKeysWith(adminKeys, ConnectorFieldTenantID)
}

// ConnectorKeysWithCutoverPurge adds the applicable kind's purge block to an
// admin key set, independently of health, Credential and Tenant presence.
// The input remains the shape for a non-applicable or non-admin entry.
func ConnectorKeysWithCutoverPurge(adminKeys []string) []string {
	return StatusKeysWith(adminKeys, ConnectorFieldCutoverPurge)
}

var (
	ConnectorKeysUnrecordedTenantAdmin = ConnectorKeysWithTenant(ConnectorKeysUnrecorded)
	ConnectorKeysSucceededTenantAdmin  = ConnectorKeysWithTenant(ConnectorKeysSucceeded)
)

// ConnectorKeysThreadWindows are the thread-window keys every caller
// sees on an instance whose kind tracks threads (a Slack instance),
// recorded health or not.
var ConnectorKeysThreadWindows = []string{
	ConnectorFieldThreadHorizon,
	ConnectorFieldThreadRereadWindow,
}

// ConnectorKeysRescan are the trailing-rescan keys every caller sees on
// an instance whose kind runs a trailing rescan (a Slack instance),
// recorded health or not: the window and the period, never a
// conversation or a request figure.
var ConnectorKeysRescan = []string{
	ConnectorFieldRescanWindow,
	ConnectorFieldRescanPeriod,
}

// ConnectorKeysSlackSettings are the configured-settings keys every
// caller sees on a Slack instance: the thread windows and the rescan
// window and period.
var ConnectorKeysSlackSettings = StatusKeysWith(ConnectorKeysThreadWindows, ConnectorKeysRescan...)

// Slack instance entry key sets, composed from the
// per-instance sets above. Every caller's set carries the thread
// windows and the rescan window and period (ConnectorKeysSlackSettings);
// the Admin variants add configured Credentials and Cutover Purge, which every other
// audience is denied, even in disabled mode. These sets describe unbound
// instances; use ConnectorKeysWithTenant for a bound admin entry. None has the retired
// instance-level request_counts key. A Slack instance whose last cycle succeeded
// (ok, backfilling) or that failed after an earlier success (auth after
// a revocation) has ConnectorKeysSlackSucceeded; while it is being rate
// limited, ConnectorKeysSlackRateLimited.
var (
	ConnectorKeysSlackSucceeded        = StatusKeysWith(StatusKeysWith(ConnectorKeysSucceeded, ConnectorKeysSlackSettings...), ConnectorKeysCredentialCounts...)
	ConnectorKeysSlackSucceededAdmin   = ConnectorKeysWithCutoverPurge(StatusKeysWith(ConnectorKeysSlackSucceeded, ConnectorFieldCredentials))
	ConnectorKeysSlackRateLimited      = StatusKeysWith(ConnectorKeysSlackSucceeded, ConnectorFieldRateLimited)
	ConnectorKeysSlackRateLimitedAdmin = ConnectorKeysWithCutoverPurge(StatusKeysWith(ConnectorKeysSlackRateLimited, ConnectorFieldCredentials))
	ConnectorKeysSlackUnrecorded       = StatusKeysWith(StatusKeysWith(ConnectorKeysUnrecorded, ConnectorKeysSlackSettings...), ConnectorKeysCredentialCounts...)
	ConnectorKeysSlackUnrecordedAdmin  = ConnectorKeysWithCutoverPurge(StatusKeysWith(ConnectorKeysSlackUnrecorded, ConnectorFieldCredentials))

	// ConnectorKeysSlackDMListWarning is ConnectorKeysSlackSucceeded
	// with the DM-list warning, which every caller sees (its inner keys
	// are DMListWarningKeys); ConnectorKeysSlackDMListWarningAdmin adds
	// Credentials and Cutover Purge and has DMListWarningKeysAdmin inside the warning.
	ConnectorKeysSlackDMListWarning      = StatusKeysWith(ConnectorKeysSlackSucceeded, ConnectorFieldDMListWarning)
	ConnectorKeysSlackDMListWarningAdmin = ConnectorKeysWithCutoverPurge(StatusKeysWith(ConnectorKeysSlackDMListWarning, ConnectorFieldCredentials))
)

// Connector ingest-path reasons, matching
// internal/availability's FormatConnectorAuthReason and
// FormatConnectorStaleReason. Use the functions below to build one.
const (
	ConnectorReasonAuthFormat       = "connector instance %q: auth error"
	ConnectorReasonStaleFormat      = "connector instance %q: no successful cycle within 5 minutes"
	ConnectorReasonStaleStateFormat = "connector instance %q: no successful cycle within 5 minutes (state %s)"

	// ConnectorReasonHealthUnavailable: the connector health could not
	// be read.
	ConnectorReasonHealthUnavailable = "connector health unavailable"
)

// ConnectorReasonAuth returns the ingest reason for an enabled instance
// in auth error.
func ConnectorReasonAuth(instance string) string {
	return fmt.Sprintf(ConnectorReasonAuthFormat, instance)
}

// ConnectorReasonStale returns the ingest reason for an enabled
// instance with no successful cycle within 5 minutes; state is its
// recorded state, or "" when none is recorded.
func ConnectorReasonStale(instance, state string) string {
	if state == "" {
		return fmt.Sprintf(ConnectorReasonStaleFormat, instance)
	}
	return fmt.Sprintf(ConnectorReasonStaleStateFormat, instance, state)
}

// Connector table rendering (`recall status` without --json). After the
// deployment lines and before the supervisor block: a header row with
// ConnectorTableColumns, then one row per entry. Absent values render as
// ConnectorTableEmptyCell; the last successful cycle is RFC 3339.
const ConnectorTableEmptyCell = "-"

// ConnectorTableColumns is the connector table header, in column order.
var ConnectorTableColumns = []string{"CONNECTOR", "STATE", "LINE", "LAST_SUCCESSFUL_CYCLE"}

// Connector table column names beyond ConnectorTableColumns, in the
// order the table shows them.
const (
	ConnectorTableColumnThreadHorizon     = "THREAD_HORIZON"
	ConnectorTableColumnRereadWindow      = "REREAD_WINDOW"
	ConnectorTableColumnRescanWindow      = "RESCAN_WINDOW"
	ConnectorTableColumnRescanPeriod      = "RESCAN_PERIOD"
	ConnectorTableColumnRateLimited       = "RATE_LIMITED"
	ConnectorTableColumnDMListWarningBots = "DM_LIST_WARNING_BOTS"
	ConnectorTableColumnCredentials       = "CREDENTIALS"
	ConnectorTableColumnFailing           = "FAILING"
)

// ConnectorTableWithCredentials appends the all-audience count columns to
// any connector header when at least one instance has Credentials. Rows of
// instances with none use ConnectorTableEmptyCell; numeric zero stays "0".
func ConnectorTableWithCredentials(columns []string) []string {
	return StatusKeysWith(columns, ConnectorTableColumnCredentials, ConnectorTableColumnFailing)
}

// ConnectorReaderTableColumns is the admin-only Reader table immediately
// after connector health and before the request table, in configuration order.
// Unknown state, poster and note use ConnectorTableEmptyCell.
var ConnectorReaderTableColumns = []string{"CONNECTOR", "KEY", "STATE", "POSTER", "NOTE"}

// ConnectorInstanceTableColumns is admin's per-instance header after the
// request table. Each instance with a Tenant or Cutover Purge contributes one
// row in connector order; no eligible instance means no table. Non-admin
// status has no eligible rows. Missing values use ConnectorTableEmptyCell.
var ConnectorInstanceTableColumns = []string{"CONNECTOR", "TENANT", "PURGE", "PURGE_CONVERSATIONS", "PURGE_COMPLETED", "PURGE_NOTE"}

// ConnectorTableColumnsThreadWindows is the connector table header when
// some entry carries the thread windows or the rate-limited flag and no
// entry carries a rescan window or period: ConnectorTableColumns, then
// the horizon, D and whether the instance is rate limited ("true" or
// "false"). A table with no such entry (JSONL only) keeps
// ConnectorTableColumns.
var ConnectorTableColumnsThreadWindows = StatusKeysWith(ConnectorTableColumns,
	ConnectorTableColumnThreadHorizon, ConnectorTableColumnRereadWindow, ConnectorTableColumnRateLimited)

// ConnectorTableColumnsRescan is the connector table header when some
// entry carries a rescan window or period (a Slack instance, which
// always does): ConnectorTableColumnsThreadWindows with the rescan
// window and period between D and the rate-limited flag
// (ConnectorTableEmptyCell for an entry with none).
var ConnectorTableColumnsRescan = StatusKeysWith(ConnectorTableColumns,
	ConnectorTableColumnThreadHorizon, ConnectorTableColumnRereadWindow,
	ConnectorTableColumnRescanWindow, ConnectorTableColumnRescanPeriod, ConnectorTableColumnRateLimited)

// ConnectorRequestTableColumns is the header of the admin-only request
// table that follows the connector table when some entry carries
// request counts: one row per instance, Credential and method.
var ConnectorRequestTableColumns = []string{"CONNECTOR", "KEY", "METHOD", "REQUESTS_LAST_60_MINUTES", "BUSIEST_MINUTE"}

// ConnectorTableColumnsDMListWarning is the connector table header when
// some entry carries a DM-list warning and no entry a rescan window or
// period: ConnectorTableColumnsThreadWindows, then the warning's bot
// count (ConnectorTableEmptyCell for an entry with none). Every caller's
// table has it; a table with no warning keeps its columns.
// ConnectorTableColumnsRescanDMListWarning is the same with the rescan
// columns, as a served Slack instance's table shows it.
var (
	ConnectorTableColumnsDMListWarning       = StatusKeysWith(ConnectorTableColumnsThreadWindows, ConnectorTableColumnDMListWarningBots)
	ConnectorTableColumnsRescanDMListWarning = StatusKeysWith(ConnectorTableColumnsRescan, ConnectorTableColumnDMListWarningBots)
)

// ConnectorDMListTableColumns is the header of the admin-only DM-list
// table that follows the request table when some warning carries poster
// IDs: one row per instance and excluded bot's poster ID.
var ConnectorDMListTableColumns = []string{"CONNECTOR", "DM_LIST_EXCLUDED_POSTER"}

// Supervisor heartbeat verdict wire values.
const (
	SupervisorHeartbeatRunning    = "running"
	SupervisorHeartbeatNotRunning = "not_running"
	SupervisorHeartbeatUnreadable = "unreadable"
)

// Supervisor child state wire values (the recorded
// internal/supervise.ChildStatus values, passed through verbatim).
const (
	SupervisorChildRunning      = "running"
	SupervisorChildWaiting      = "waiting"
	SupervisorChildBackoff      = "backoff"
	SupervisorChildPortConflict = "port_conflict"
	SupervisorChildNotStarted   = "not_started"
	SupervisorChildStopped      = "stopped"
	SupervisorChildOff          = "off"
)

// SupervisorReasonSemanticSearchOff is the fixed reason for an off sidecar.
const SupervisorReasonSemanticSearchOff = "semantic search is off"

// StatusTopLevelKeysWithSupervisor is the expected top-level Status key
// set when supervisor state exists and no upgrade is running.
var StatusTopLevelKeysWithSupervisor = []string{
	StatusFieldQuery,
	StatusFieldIngest,
	StatusFieldSupervisor,
}

// SupervisorKeysWithChildren is the expected block key set for a
// readable state with a recorded beat, no clean stop and at least one
// child.
var SupervisorKeysWithChildren = []string{
	SupervisorFieldHeartbeat,
	SupervisorFieldLastHeartbeatAt,
	SupervisorFieldChildren,
}

// SupervisorKeysStopped is the expected block key set for a readable
// state that recorded a clean stop and at least one child.
var SupervisorKeysStopped = []string{
	SupervisorFieldHeartbeat,
	SupervisorFieldLastHeartbeatAt,
	SupervisorFieldStoppedAt,
	SupervisorFieldChildren,
}

// SupervisorKeysUnreadable is the expected block key set when the state
// file exists but cannot be used: the verdict alone.
var SupervisorKeysUnreadable = []string{
	SupervisorFieldHeartbeat,
}

// SupervisorChildKeysBase is the per-child key set with no reason, no
// last exit and no pending backoff. restarts_last_hour is always
// present.
var SupervisorChildKeysBase = []string{
	SupervisorChildFieldName,
	SupervisorChildFieldState,
	SupervisorChildFieldRestartsLastHour,
}

// SupervisorChildKeysDegraded is the per-child key set for serve
// started degraded with nothing else to show: the base keys plus both
// degraded-start keys. A reason, last exit or backoff adds its own key.
var SupervisorChildKeysDegraded = []string{
	SupervisorChildFieldName,
	SupervisorChildFieldState,
	SupervisorChildFieldRestartsLastHour,
	SupervisorChildFieldStartedDegraded,
	SupervisorChildFieldMissingSidecars,
}

// SupervisorChildKeysDevice is the per-child key set for the embedder
// running on a selected device with nothing else to show: the base keys
// plus device. A reason, last exit or backoff adds its own key.
var SupervisorChildKeysDevice = []string{
	SupervisorChildFieldName,
	SupervisorChildFieldState,
	SupervisorChildFieldRestartsLastHour,
	SupervisorChildFieldDevice,
}

// SupervisorChildKeysCPUChunker is the per-child key set for the chunker
// running in the cpu device mode with nothing else to show: the base
// keys plus device_mode, and no device. A reason, last exit or backoff
// adds its own key.
var SupervisorChildKeysCPUChunker = []string{
	SupervisorChildFieldName,
	SupervisorChildFieldState,
	SupervisorChildFieldRestartsLastHour,
	SupervisorChildFieldDeviceMode,
}

// SupervisorChildKeysGPUChunker is the per-child key set for the chunker
// running in a GPU device mode (dedicated or shared) with nothing else
// to show: the base keys plus device_mode and device.
var SupervisorChildKeysGPUChunker = []string{
	SupervisorChildFieldName,
	SupervisorChildFieldState,
	SupervisorChildFieldRestartsLastHour,
	SupervisorChildFieldDeviceMode,
	SupervisorChildFieldDevice,
}

// Chunker device modes, as status shows them in device_mode (the
// supervisor-config values of chunker.device_mode). A test pins the
// internal/config ChunkerDeviceMode* constants to these.
const (
	SupervisorDeviceModeCPU       = "cpu"
	SupervisorDeviceModeDedicated = "dedicated"
	SupervisorDeviceModeShared    = "shared"
)

// SupervisorDeviceModes lists the chunker device modes, the default
// (cpu) first.
var SupervisorDeviceModes = []string{
	SupervisorDeviceModeCPU,
	SupervisorDeviceModeDedicated,
	SupervisorDeviceModeShared,
}

// SupervisorDeviceKeysGPU is the device key set for a whole GPU.
// gpu_index is present even when it is 0.
var SupervisorDeviceKeysGPU = []string{
	SupervisorDeviceFieldUUID,
	SupervisorDeviceFieldGPUIndex,
}

// SupervisorDeviceKeysMIG is the device key set for a MIG device:
// mig_device_index is present even when it is 0.
var SupervisorDeviceKeysMIG = []string{
	SupervisorDeviceFieldUUID,
	SupervisorDeviceFieldGPUIndex,
	SupervisorDeviceFieldMIGDeviceIndex,
}

// Embedder device not_started reasons, as status shows them (the
// supervisor records them as the embedder's reason, state not_started,
// and launches serve degraded without the embedder). They are wire text:
// a test pins the internal/supervise ReasonDevice* constants to these.
const (
	// SupervisorReasonDeviceOverrideNotListed: embedder.device names a
	// device `nvidia-smi -L` does not list.
	SupervisorReasonDeviceOverrideNotListed = "embedder.device is not listed by nvidia-smi -L"

	// SupervisorReasonDeviceNoneListed: the listing has no GPU or MIG
	// device.
	SupervisorReasonDeviceNoneListed = "nvidia-smi -L lists no GPU or MIG device"

	// SupervisorReasonDeviceListingUnavailable: nvidia-smi was not found,
	// failed or timed out.
	SupervisorReasonDeviceListingUnavailable = "nvidia-smi -L could not be run"

	// SupervisorReasonDeviceListingUnreadable: the listing could not be
	// parsed.
	SupervisorReasonDeviceListingUnreadable = "nvidia-smi -L output is not in the recognised format"
)

// SupervisorDeviceReasons lists the four device reasons in the order
// above, for tests that show each one.
var SupervisorDeviceReasons = []string{
	SupervisorReasonDeviceOverrideNotListed,
	SupervisorReasonDeviceNoneListed,
	SupervisorReasonDeviceListingUnavailable,
	SupervisorReasonDeviceListingUnreadable,
}

// Chunker device not_started reasons in the dedicated device mode, as
// status shows them (beside the embedder's four, which a chunker in
// either GPU mode is also refused with). They are wire text: a test pins
// the internal/supervise ReasonChunkerDevice* constants to these.
const (
	// SupervisorReasonChunkerDeviceOverrideNotListed: chunker.device
	// names a device `nvidia-smi -L` does not list.
	SupervisorReasonChunkerDeviceOverrideNotListed = "chunker.device is not listed by nvidia-smi -L"

	// SupervisorReasonChunkerDeviceOverlapsEmbedder: chunker.device is
	// the embedder's device, a MIG device of it, or the GPU it is a MIG
	// device of.
	SupervisorReasonChunkerDeviceOverlapsEmbedder = "chunker.device overlaps the embedder's device"

	// SupervisorReasonChunkerDeviceNoneSpare: chunker.device is unset and
	// every listed device overlaps the embedder's.
	SupervisorReasonChunkerDeviceNoneSpare = "nvidia-smi -L lists no GPU or MIG device besides the embedder's"
)

// SupervisorChunkerDeviceReasons lists the three chunker device reasons
// in the order above, for tests that show each one.
var SupervisorChunkerDeviceReasons = []string{
	SupervisorReasonChunkerDeviceOverrideNotListed,
	SupervisorReasonChunkerDeviceOverlapsEmbedder,
	SupervisorReasonChunkerDeviceNoneSpare,
}

// SupervisorExitKeysCode is the last_exit key set for an exit with a
// recorded exit code.
var SupervisorExitKeysCode = []string{
	SupervisorExitFieldAt,
	SupervisorExitFieldCode,
	SupervisorExitFieldDescription,
}

// SupervisorExitKeysSignal is the last_exit key set for an exit by
// signal.
var SupervisorExitKeysSignal = []string{
	SupervisorExitFieldAt,
	SupervisorExitFieldSignal,
	SupervisorExitFieldDescription,
}

// SupervisorBackoffKeys is the backoff key set (both always present).
var SupervisorBackoffKeys = []string{
	SupervisorBackoffFieldDelay,
	SupervisorBackoffFieldNextAttempt,
}

// Supervisor table rendering (`recall status` without --json). The
// block follows the path table: one verdict line starting with
// SupervisorTableLinePrefix, then, when children are recorded, a child
// table whose header carries these column names.
const (
	SupervisorTableLinePrefix = "supervisor: "

	SupervisorTableLastHeartbeat = "last heartbeat "
	SupervisorTableStoppedAt     = "stopped at "

	// SupervisorTableEmptyCell fills LAST_EXIT and DETAIL when the child
	// has nothing to show.
	SupervisorTableEmptyCell = "-"

	// SupervisorTableLastExitFormat is the LAST_EXIT cell: the recorded
	// description and the exit time (RFC 3339).
	SupervisorTableLastExitFormat = "%s at %s"

	// SupervisorTableBackoffFormat is the DETAIL part for a pending
	// relaunch: the delay and the next attempt time (RFC 3339). It
	// follows the child's reason, if any, after
	// SupervisorTableDetailSeparator.
	SupervisorTableBackoffFormat   = "backoff %s, next attempt at %s"
	SupervisorTableDetailSeparator = "; "

	// SupervisorTableDegraded is the DETAIL part for serve started
	// degraded. When sidecars are named (they always are when the
	// supervisor records a degraded start) SupervisorTableDegradedFormat
	// follows it with them joined by SupervisorTableMissingSeparator.
	// The part sits between the reason and the backoff part.
	SupervisorTableDegraded         = "started degraded"
	SupervisorTableDegradedFormat   = SupervisorTableDegraded + ", not ready: %s"
	SupervisorTableMissingSeparator = ", "

	// SupervisorTableDeviceFormat is the DETAIL part for the embedder's
	// selected device: SupervisorTableDevicePrefix and the UUID, then where
	// it is (SupervisorTableGPUFormat, followed for a MIG device by
	// SupervisorTableMIGFormat). The part sits after the degraded-start
	// part and before the backoff part.
	SupervisorTableDevicePrefix = "device "
	SupervisorTableDeviceFormat = SupervisorTableDevicePrefix + "%s (%s)"
	SupervisorTableGPUFormat    = "GPU %d"
	SupervisorTableMIGFormat    = ", MIG device %d"

	// SupervisorTableCPU is the DETAIL part for a chunker whose current
	// process runs in the cpu device mode. It sits where the device part
	// would (a chunker in a GPU mode shows its device part instead; the
	// mode itself is not shown).
	SupervisorTableCPU = SupervisorDeviceModeCPU
)

// SupervisorTableDeviceDetail returns the DETAIL part for a selected
// device: "device <uuid> (GPU <i>)", or for a MIG device (migIndex not
// nil) "device <uuid> (GPU <i>, MIG device <j>)".
func SupervisorTableDeviceDetail(uuid string, gpuIndex int, migIndex *int) string {
	where := fmt.Sprintf(SupervisorTableGPUFormat, gpuIndex)
	if migIndex != nil {
		where += fmt.Sprintf(SupervisorTableMIGFormat, *migIndex)
	}
	return fmt.Sprintf(SupervisorTableDeviceFormat, uuid, where)
}

// SupervisorTableDegradedDetail returns the DETAIL part for serve
// started degraded with the given sidecars not ready, in the order
// given: "started degraded, not ready: embedder, chunker", or
// SupervisorTableDegraded alone when none are named.
func SupervisorTableDegradedDetail(missing ...string) string {
	if len(missing) == 0 {
		return SupervisorTableDegraded
	}
	return fmt.Sprintf(SupervisorTableDegradedFormat, strings.Join(missing, SupervisorTableMissingSeparator))
}

// SupervisorTableColumns is the child table header, in column order.
var SupervisorTableColumns = []string{"CHILD", "STATE", "RESTARTS_LAST_HOUR", "LAST_EXIT", "DETAIL"}

// Caller-scoped blocks. In a connector deployment and
// under a config problem every status carries the `caller` block, and an
// accepted caller, admin and every disabled-mode non-admin caller also
// carry the `conversations` rows they may see; open mode carries neither. The spellings match the json tags on
// internal/availability.CallerStatus, CallerPoster, ConversationStatus
// and ConversationSnapshot. Tests outside testkit name these keys, the
// caller states, the backfill states and the snapshot results only
// through these constants.
const (
	StatusFieldCaller        = "caller"
	StatusFieldConversations = "conversations"

	CallerFieldState                = "state"
	CallerFieldPosterID             = "poster_id"
	CallerFieldName                 = "name"
	CallerFieldVisibleConversations = "visible_conversations"
	CallerFieldWarning              = "warning"

	ConversationFieldRef          = "ref"
	ConversationFieldName         = "name"
	ConversationFieldKind         = "kind"
	ConversationFieldSnapshot     = "snapshot"
	ConversationFieldBackfill     = "backfill"
	ConversationFieldLastSyncAt   = "last_sync_at"
	ConversationFieldErrorClass   = "error_class"
	ConversationFieldFetchedCount = "fetched_count"
	ConversationFieldStoredCount  = "stored_count"

	// ConversationFieldLag is admin-only: present on every admin row
	// (null when the conversation stores nothing) and absent from every
	// other row.
	ConversationFieldLag = "lag"

	SnapshotFieldResult           = "result"
	SnapshotFieldErrorClass       = "error_class"
	SnapshotFieldLastAttemptAt    = "last_attempt_at"
	SnapshotFieldLastSuccessfulAt = "last_successful_at"
	SnapshotFieldComplete         = "complete"
	SnapshotFieldAgeSeconds       = "age_seconds"
)

// Caller block state wire values. A refused or undeclared caller reads
// StatusCallerMissing (nothing declared) or StatusCallerNotRecognized
// (every other declaration, a wrong admin secret included).
const (
	StatusCallerMissing       = "missing"
	StatusCallerNotRecognized = "not_recognized"
	StatusCallerAccepted      = "accepted"
	StatusCallerAdmin         = "admin"
)

// StatusCallerStates lists the four caller states, for tests that show
// each one.
var StatusCallerStates = []string{
	StatusCallerMissing,
	StatusCallerNotRecognized,
	StatusCallerAccepted,
	StatusCallerAdmin,
}

// StatusCallerZeroVisibleWarning is the caller block's fixed warning for
// an accepted caller that sees no conversation. It is wire text: a test
// pins availability.ZeroVisibleConversationsWarning to it.
const StatusCallerZeroVisibleWarning = "this caller sees no conversation"

// Conversation row wire values: the backfill states and the membership
// snapshot results.
const (
	ConversationBackfillInProgress = "in_progress"
	ConversationBackfillComplete   = "complete"

	SnapshotResultNever  = "never"
	SnapshotResultOK     = "ok"
	SnapshotResultFailed = "failed"
)

// StatusAgeTolerance bounds how far the now-relative values of two
// status reads of the same state (a row's lag and its snapshot age, in
// seconds) may differ and still compare equal (CheckStatusEquivalence):
// two reads moments apart measure them at different instants. Presence
// and null are always compared exactly.
const StatusAgeTolerance = 10 * time.Second

// StatusKeysWith returns base followed by extra, as a new slice: the
// composition rule for the per-tier key sets below (for example
// StatusKeysWith(StatusTopLevelKeysAccepted, StatusFieldUpgrade) for an
// accepted caller during an upgrade, or with StatusFieldConnectors for a
// deployment with an enabled instance).
func StatusKeysWith(base []string, extra ...string) []string {
	return append(append([]string(nil), base...), extra...)
}

// CallerKeysStateOnly is the caller block's key set for every state but
// accepted (missing, not_recognized, admin): the state alone.
var CallerKeysStateOnly = []string{
	CallerFieldState,
}

// CallerKeysAccepted is an accepted caller's block key set when it sees
// at least one conversation. The name key is present (null when the
// poster has none).
var CallerKeysAccepted = []string{
	CallerFieldState,
	CallerFieldPosterID,
	CallerFieldName,
	CallerFieldVisibleConversations,
}

// CallerKeysAcceptedZeroVisible is an accepted caller's block key set
// when it sees no conversation: CallerKeysAccepted plus the warning.
var CallerKeysAcceptedZeroVisible = StatusKeysWith(CallerKeysAccepted, CallerFieldWarning)

// ConversationKeysAccepted is the row key set every non-admin row
// carries (an accepted caller's, and every disabled-mode non-admin
// caller's): every column but lag, nullable ones as null.
var ConversationKeysAccepted = []string{
	ConversationFieldRef,
	ConversationFieldName,
	ConversationFieldKind,
	ConversationFieldSnapshot,
	ConversationFieldBackfill,
	ConversationFieldLastSyncAt,
	ConversationFieldErrorClass,
	ConversationFieldFetchedCount,
	ConversationFieldStoredCount,
}

// ConversationKeysAdmin is admin's row key set: the accepted columns
// plus lag.
var ConversationKeysAdmin = StatusKeysWith(ConversationKeysAccepted, ConversationFieldLag)

// ConversationSnapshotKeys is a row's snapshot key set: every key is
// always present, null when unknown.
var ConversationSnapshotKeys = []string{
	SnapshotFieldResult,
	SnapshotFieldErrorClass,
	SnapshotFieldLastAttemptAt,
	SnapshotFieldLastSuccessfulAt,
	SnapshotFieldComplete,
	SnapshotFieldAgeSeconds,
}

// UpgradeProgressKeysRedacted is the `upgrade` sub-object's key set for
// every audience the counts are withheld from (every non-admin caller in
// a connector deployment or under a config problem): the in-progress
// flag alone. Admin and open mode get UpgradeProgressKeys.
var UpgradeProgressKeysRedacted = []string{
	StatusFieldInProgress,
}

// Per-tier top-level key sets, each for a deployment with no
// enabled instance, no upgrade and no supervisor state; compose the
// rest with StatusKeysWith (StatusFieldConnectors, StatusFieldUpgrade,
// StatusFieldSupervisor). Each extends the previous field set with the
// caller-scoped blocks.
var (
	// StatusTopLevelKeysEveryCaller is what every caller of an enforced
	// connector deployment sees: the paths, the mode, the admin-secret
	// block and the caller block. A refused or undeclared caller sees
	// exactly this (StatusTopLevelKeysRefused), and so does an accepted
	// caller that sees no conversation.
	StatusTopLevelKeysEveryCaller = StatusKeysWith(StatusTopLevelKeysConnectorDeploymentAdminSecret, StatusFieldCaller)

	// StatusTopLevelKeysRefused is a refused or undeclared caller's set
	// outside disabled mode: service-level health and the caller block,
	// no rows.
	StatusTopLevelKeysRefused = StatusTopLevelKeysEveryCaller

	// StatusTopLevelKeysAccepted is an accepted caller's set when it
	// sees at least one conversation: the every-caller set plus its
	// rows.
	StatusTopLevelKeysAccepted = StatusKeysWith(StatusTopLevelKeysEveryCaller, StatusFieldConversations)

	// StatusTopLevelKeysAdmin is admin's set when at least one
	// conversation is included. Admin rows differ from accepted rows
	// only below the top level (ConversationKeysAdmin), as the upgrade
	// object does (UpgradeProgressKeys).
	StatusTopLevelKeysAdmin = StatusKeysWith(StatusTopLevelKeysEveryCaller, StatusFieldConversations)

	// StatusTopLevelKeysDisabledEveryCaller is what every caller of a
	// disabled-mode deployment sees: the disabled set, the admin-secret
	// block and the caller block. With no included conversation every
	// caller sees exactly this.
	StatusTopLevelKeysDisabledEveryCaller = StatusKeysWith(StatusTopLevelKeysDisabledAdminSecret, StatusFieldCaller)

	// StatusTopLevelKeysDisabledRows is the set of every disabled-mode
	// caller, admin or not, when at least one conversation is included:
	// every caller sees every row.
	StatusTopLevelKeysDisabledRows = StatusKeysWith(StatusTopLevelKeysDisabledEveryCaller, StatusFieldConversations)

	// StatusTopLevelKeysConfigProblemCaller is a non-admin caller's set
	// under a config problem (and admin's when no conversation is
	// included): the config-problem set, the admin-secret block and the
	// caller block. Admin with an included conversation adds
	// StatusFieldConversations.
	StatusTopLevelKeysConfigProblemCaller = StatusKeysWith(StatusTopLevelKeysConfigProblemAdminSecret, StatusFieldCaller)

	// StatusTopLevelKeysVisibilityConfigMissingCaller is a non-admin
	// caller's set with visibility.yaml missing: the same keys as
	// StatusTopLevelKeysConfigProblemCaller (only the mode differs).
	StatusTopLevelKeysVisibilityConfigMissingCaller = StatusKeysWith(StatusTopLevelKeysVisibilityConfigMissingAdminSecret, StatusFieldCaller)

	// StatusTopLevelKeysOpenMode is open mode's set: the 237ea59 set,
	// unchanged for every caller and declaration. Supervisor state adds
	// StatusFieldSupervisor (StatusTopLevelKeysWithSupervisor) and an
	// upgrade StatusFieldUpgrade (StatusTopLevelKeysWithUpgrade); nothing
	// else is added while semantic search is on. Off cases compose their
	// extra fields with StatusKeysWith.
	StatusTopLevelKeysOpenMode = StatusTopLevelKeysNoUpgrade
)

// The query_modes_served element lists the modes served by an operational
// semantic-off path in every deployment, or by an on connector deployment
// during an embedder-only outage. Every caller sees the same modes. Database
// and upgrade refusals carry none. Tests outside testkit name the key, mode
// values and table line through these constants.
const (
	StatusFieldQueryModesServed = "query_modes_served"

	StatusQueryModeBrowse   = "browse"
	StatusQueryModeLexical  = "lexical"
	StatusQueryModeSemantic = "semantic"
	StatusQueryModeHybrid   = "hybrid"

	// Table rendering (`recall status` without --json): right after the
	// path table and before any upgrade line, one line
	// StatusTableQueryModesServedPrefix + the modes joined by
	// StatusTableQueryModesServedSeparator, only when the element is
	// present. Open mode prints it only while semantic search is off.
	StatusTableQueryModesServedPrefix    = "query modes served: "
	StatusTableQueryModesServedSeparator = ", "
)

// StatusQueryModesServedDegraded is the element's value in a degraded
// connector deployment: browse and lexical, in that order.
var StatusQueryModesServedDegraded = []string{StatusQueryModeBrowse, StatusQueryModeLexical}

// StatusTableQueryModesServedDegradedLine is the table line a degraded
// connector deployment prints (without its trailing newline).
var StatusTableQueryModesServedDegradedLine = StatusTableQueryModesServedPrefix +
	strings.Join(StatusQueryModesServedDegraded, StatusTableQueryModesServedSeparator)

// Semantic-off status is visible to every caller, even when the query path is
// down. Compose StatusFieldSemanticSearch into an existing on-state key set
// with StatusKeysWith, adding StatusFieldQueryModesServed only when operational.
const (
	StatusFieldSemanticSearch = "semantic_search"
	SemanticSearchFieldState  = "state"
	SemanticSearchFieldReason = "reason"
	StatusSemanticSearchOff   = "off"
)

var SemanticSearchKeys = []string{SemanticSearchFieldState, SemanticSearchFieldReason}

// StatusQueryModesServedOff reuses the mode spellings of the degraded path.
var StatusQueryModesServedOff = []string{StatusQueryModeBrowse, StatusQueryModeLexical}

var StatusTableQueryModesServedOffLine = StatusTableQueryModesServedPrefix +
	strings.Join(StatusQueryModesServedOff, StatusTableQueryModesServedSeparator)

// StatusTopLevelKeysOpenSemanticOff is the operational off shape in open mode.
// Other audiences and down paths compose their keys with StatusKeysWith.
var StatusTopLevelKeysOpenSemanticOff = StatusKeysWith(StatusTopLevelKeysOpenMode,
	StatusFieldQueryModesServed, StatusFieldSemanticSearch)

// Degraded connector-deployment top-level key sets: each per-tier set
// above plus the served-modes element, which every caller sees. Compose
// the rest with StatusKeysWith (StatusFieldConnectors,
// StatusFieldSupervisor); an upgrade never coexists with the element.
var (
	// StatusTopLevelKeysDegradedEveryCaller is StatusTopLevelKeysEveryCaller
	// plus the served-modes element: what a refused or undeclared caller
	// (and an accepted caller seeing no conversation) of a degraded
	// enforced deployment sees.
	StatusTopLevelKeysDegradedEveryCaller = StatusKeysWith(StatusTopLevelKeysEveryCaller, StatusFieldQueryModesServed)

	// StatusTopLevelKeysDegradedAccepted is StatusTopLevelKeysAccepted
	// plus the served-modes element (admin's set with a conversation is
	// the same keys).
	StatusTopLevelKeysDegradedAccepted = StatusKeysWith(StatusTopLevelKeysAccepted, StatusFieldQueryModesServed)

	// StatusTopLevelKeysDegradedDisabledEveryCaller is
	// StatusTopLevelKeysDisabledEveryCaller plus the served-modes element.
	StatusTopLevelKeysDegradedDisabledEveryCaller = StatusKeysWith(StatusTopLevelKeysDisabledEveryCaller, StatusFieldQueryModesServed)

	// StatusTopLevelKeysDegradedDisabledRows is
	// StatusTopLevelKeysDisabledRows plus the served-modes element.
	StatusTopLevelKeysDegradedDisabledRows = StatusKeysWith(StatusTopLevelKeysDisabledRows, StatusFieldQueryModesServed)
)

// StatusScopedKeys lists every key the caller-scoped work added to the
// status (the caller and conversations blocks and the Topic block): none
// may appear in open mode.
var StatusScopedKeys = []string{
	StatusFieldCaller,
	StatusFieldConversations,
	StatusFieldTopics,
}

// Caller and conversation table rendering (`recall status` without
// --json). After the connector table and before the supervisor block:
// one line StatusTableCallerPrefix + state (an accepted caller's adds
// StatusTableCallerPosterFormat), then StatusTableCallerWarningPrefix +
// the warning when it carries one, then, when rows are shown, a header
// row with ConversationTableColumns (plus ConversationTableLagColumn when
// the rows carry lag), then one row per conversation. Absent values
// render as ConversationTableEmptyCell, times as RFC 3339 and ages as
// whole seconds with ConversationTableSecondsSuffix.
const (
	StatusTableCallerPrefix        = "caller: "
	StatusTableCallerWarningPrefix = "caller warning: "

	// StatusTableCallerPosterFormat follows the state on an accepted
	// caller's line: poster ID, current name (ConversationTableEmptyCell
	// when it has none) and visible-conversation count.
	StatusTableCallerPosterFormat = ", poster %s, name %s, visible conversations %d"

	ConversationTableEmptyCell     = "-"
	ConversationTableSecondsSuffix = "s"
	ConversationTableLagColumn     = "LAG"

	// StatusTableUpgradeInProgress is the upgrade line when no counts
	// are shown (withheld from the caller, or not yet counted), and
	// StatusTableUpgradeCountsFormat the line with them.
	StatusTableUpgradeInProgress   = "upgrade: in progress"
	StatusTableUpgradeCountsFormat = "upgrade: re-embedded %d of %d"
)

// ConversationTableColumns is the conversation table header without the
// admin-only LAG column, in column order.
var ConversationTableColumns = []string{
	"CONVERSATION", "NAME", "KIND", "SNAPSHOT", "SNAPSHOT_ERROR", "COMPLETE",
	"LAST_SNAPSHOT", "SNAPSHOT_AGE", "BACKFILL", "LAST_SYNC", "ERROR", "FETCHED", "STORED",
}

// The Topic block. The `topics` top-level field is set
// by core's status scoping from the Topic caller classification, not from
// the personas caller block: an accepted Topic owner (a personas-accepted
// caller in a connector deployment, disabled mode and a missing
// visibility.yaml included) carries the owner form, admin the admin form
// (under a config error too), and open mode, a refused caller and an
// undeclared caller carry none. An owner's block sits beside its caller
// block even where that says not_recognized (visibility.yaml missing).
// The spellings match the json tags on internal/availability's
// TopicsOwnerStatus and TopicsAdminStatus (pinned by
// status_serialization_test.go). Tests outside testkit name these keys
// and the table lines only through these constants.
const (
	StatusFieldTopics = "topics"

	TopicsFieldTopicsUsed       = "topics_used"
	TopicsFieldValuesUsed       = "values_used"
	TopicsFieldBytesUsed        = "bytes_used"
	TopicsFieldNotYetSearchable = "not_yet_searchable"
	TopicsFieldAwaitingReembed  = "awaiting_reembed"

	TopicsFieldPending           = "pending"
	TopicsFieldFailed            = "failed"
	TopicsFieldReembedPhase      = "reembed_phase"
	TopicsReembedFieldReEmbedded = "re_embedded"
	TopicsReembedFieldAwaiting   = "awaiting"

	// Table rendering (`recall status` without --json): one line, after
	// the conversation rows (after the caller lines when there are none)
	// and before the supervisor block, only when the block is present. The
	// figures are plain decimals.
	StatusTableTopicsOwnerFormat        = "topics: %d Topics, %d values, %d bytes; not yet searchable %d; awaiting re-embedding %d"
	StatusTableTopicsAdminFormat        = "topics: pending %d, failed %d, awaiting re-embedding %d"
	StatusTableTopicsReembedPhaseFormat = "topic re-embed phase: re-embedded %d, awaiting %d"
	StatusTableTopicsReembedPhasePrefix = "topic re-embed phase: "

	// StatusTableTopicsPrefix starts either line.
	StatusTableTopicsPrefix = "topics: "
)

// TopicsStatusKeysOwner is an owner's Topic block, in the order. The
// five figures are always present, zeros included.
var TopicsStatusKeysOwner = []string{
	TopicsFieldTopicsUsed,
	TopicsFieldValuesUsed,
	TopicsFieldBytesUsed,
	TopicsFieldNotYetSearchable,
	TopicsFieldAwaitingReembed,
}

// TopicsStatusKeysAdmin is admin's Topic block, in the order. It has
// no `reembed_phase` key and never carries an owner key.
var TopicsStatusKeysAdmin = []string{
	TopicsFieldPending,
	TopicsFieldFailed,
	TopicsFieldAwaitingReembed,
}

// Per-tier top-level key sets that carry the Topic block, each composed
// from the sets above with StatusKeysWith, for a deployment with no
// enabled instance, no upgrade and no supervisor state (compose the rest
// as before). "Owner" is an accepted Topic owner, "rows" means at least
// one included conversation the caller may see. The refused, undeclared
// and open-mode sets above carry no block and are unchanged.
var (
	// StatusTopLevelKeysOwner is an enforced-mode owner that sees at
	// least one conversation; StatusTopLevelKeysOwnerNoRows one that sees
	// none.
	StatusTopLevelKeysOwner       = StatusKeysWith(StatusTopLevelKeysAccepted, StatusFieldTopics)
	StatusTopLevelKeysOwnerNoRows = StatusKeysWith(StatusTopLevelKeysEveryCaller, StatusFieldTopics)

	// StatusTopLevelKeysAdminTopics is enforced-mode admin with at least
	// one included conversation.
	StatusTopLevelKeysAdminTopics = StatusKeysWith(StatusTopLevelKeysAdmin, StatusFieldTopics)

	// StatusTopLevelKeysDisabledOwner and StatusTopLevelKeysDisabledAdmin
	// are a disabled-mode owner's and admin's sets with at least one
	// included conversation (every disabled-mode caller sees every row);
	// the NoRows forms with none. A disabled-mode refused caller sees the
	// rows but carries no block (StatusTopLevelKeysDisabledRows).
	StatusTopLevelKeysDisabledOwner       = StatusKeysWith(StatusTopLevelKeysDisabledRows, StatusFieldTopics)
	StatusTopLevelKeysDisabledOwnerNoRows = StatusKeysWith(StatusTopLevelKeysDisabledEveryCaller, StatusFieldTopics)
	StatusTopLevelKeysDisabledAdmin       = StatusKeysWith(StatusTopLevelKeysDisabledRows, StatusFieldTopics)
	StatusTopLevelKeysDisabledAdminNoRows = StatusKeysWith(StatusTopLevelKeysDisabledEveryCaller, StatusFieldTopics)

	// StatusTopLevelKeysVisibilityConfigMissingOwner is an owner's set
	// with visibility.yaml missing: no rows, and its caller block says
	// not_recognized beside the Topic block. Admin's set adds rows
	// (StatusTopLevelKeysVisibilityConfigMissingAdmin) or has none
	// (StatusTopLevelKeysVisibilityConfigMissingAdminNoRows).
	StatusTopLevelKeysVisibilityConfigMissingOwner       = StatusKeysWith(StatusTopLevelKeysVisibilityConfigMissingCaller, StatusFieldTopics)
	StatusTopLevelKeysVisibilityConfigMissingAdmin       = StatusKeysWith(StatusTopLevelKeysVisibilityConfigMissingCaller, StatusFieldConversations, StatusFieldTopics)
	StatusTopLevelKeysVisibilityConfigMissingAdminNoRows = StatusKeysWith(StatusTopLevelKeysVisibilityConfigMissingCaller, StatusFieldTopics)

	// StatusTopLevelKeysConfigProblemAdminTopics is admin's set under a
	// config error with at least one included conversation, and the
	// NoRows form with none. Admin under a config error carries the block
	// because the config-error row admits admin, a small extension of the tier list. No other caller carries it under a config
	// error (StatusTopLevelKeysConfigProblemCaller).
	StatusTopLevelKeysConfigProblemAdminTopics       = StatusKeysWith(StatusTopLevelKeysConfigProblemCaller, StatusFieldConversations, StatusFieldTopics)
	StatusTopLevelKeysConfigProblemAdminTopicsNoRows = StatusKeysWith(StatusTopLevelKeysConfigProblemCaller, StatusFieldTopics)
)

// TopicsStatusKeysAdminPhase adds the optional progress object to the admin set.
var TopicsStatusKeysAdminPhase = StatusKeysWith(TopicsStatusKeysAdmin, TopicsFieldReembedPhase)

// TopicsReembedPhaseKeys are the exact integer fields, including zeroes.
var TopicsReembedPhaseKeys = []string{TopicsReembedFieldReEmbedded, TopicsReembedFieldAwaiting}
