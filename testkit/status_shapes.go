package testkit

// SR-8 status-serialization shape surface (t2.o7w.kh.33). The three
// binding surfaces — CLI `recall status`, REST GET /v1/status, MCP
// recall_status — all serialize one shared availability.Status struct;
// its JSON shape IS the cross-surface contract. Every field name,
// every enum value, and every expected key set has a named constant
// here so tests reference the shape by name and a future field rename
// / drop / add breaks one line of the deny-set rather than silently
// drifting across three surfaces.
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
