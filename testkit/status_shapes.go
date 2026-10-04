package testkit

// SR-8 status-serialization shape surface (t2.o7w.kh.33). The binding
// surfaces — CLI `recall status` and MCP recall_status — both
// serialize one shared availability.Status struct; its JSON shape IS
// the cross-surface contract. Every field name, every enum value, and
// every expected key set has a named constant here so tests reference
// the shape by name and a future field rename / drop / add breaks one
// line of the deny-set rather than silently drifting across surfaces.
//
// Nothing outside testkit should type these JSON key strings as
// literals — SR-10.1's "no literals outside testkit" convention
// extends to this cross-surface wire contract by policy.

// Top-level Status field names. Match the json tags on
// internal/availability.Status.
const (
	StatusFieldQuery   = "query"
	StatusFieldIngest  = "ingest"
	StatusFieldUpgrade = "upgrade"
)

// PathStatus field names. Match the json tags on
// internal/availability.PathStatus. Reason carries `omitempty` — it
// must be ABSENT when the path is operational and PRESENT (non-empty)
// when the path is not-operational.
const (
	StatusFieldState  = "state"
	StatusFieldReason = "reason"
)

// UpgradeProgress field names. Match the json tags on
// internal/availability.UpgradeProgress.
const (
	StatusFieldInProgress = "in_progress"
	StatusFieldDone       = "done"
	StatusFieldTotal      = "total"
)

// PathState wire values. The two literal strings SR-8 emits for the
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

// Supervisor block (SR-16.4, SR-18.3). The `supervisor` top-level field
// is present only when a supervisor has written state to the state
// directory; its spellings match the json tags on
// internal/availability.SupervisorStatus, SupervisorChild,
// SupervisorChildExit and SupervisorChildBackoff. Tests outside testkit
// name the block's keys, verdicts and child states only through these
// constants.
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

	SupervisorExitFieldAt          = "at"
	SupervisorExitFieldCode        = "code"
	SupervisorExitFieldSignal      = "signal"
	SupervisorExitFieldDescription = "description"

	SupervisorBackoffFieldDelay       = "delay"
	SupervisorBackoffFieldNextAttempt = "next_attempt"
)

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
)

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
)

// SupervisorTableColumns is the child table header, in column order.
var SupervisorTableColumns = []string{"CHILD", "STATE", "RESTARTS_LAST_HOUR", "LAST_EXIT", "DETAIL"}
