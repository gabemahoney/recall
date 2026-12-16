// Package availability owns the single computation that turns
// five lightweight signals (DB, embedder, chunker, ingest source,
// upgrade flag) into two independent binary path states — query and
// ingest — plus a short operator-facing reason. Callers everywhere
// (CLI /status, MCP recall_status, and the query-refusal
// gate at core query entry) share this package's aggregator so
// "operational" means the same thing in every surface, and so a
// refused query carries byte-identical text in every mode that refuses.
// Which modes a degraded query path still serves is core's one
// served-modes rule (core.ServedQueryModes): in open mode a down query
// path refuses ALL modes — semantic, lexical, hybrid, browse —
// together; in a connector deployment an embedder-only outage
// (Status.EmbedderOnlyOutage) still serves browse and lexical.
// An explicit semantic-off choice ignores both sidecars and serves browse
// and lexical in every deployment while the database is up and no upgrade runs.
//
// # Package layout
//
//   - types.go         — path-state / status / progress structs and the
//     exported reason constants.
//   - upgrade_schema.go — the ONE canonical durable upgrade-state
//     contract file: schema DDL, column names,
//     row struct, and the write-surface interface used by the upgrade
//     engine. The availability probes only read this state.
//   - upgrade_reader.go — read-only accessor over the canonical schema.
//     Absent record → not in progress, no error.
//   - probes.go        — the timeout-bounded probes (no cache,
//     per-call fan-out, default 500ms) and the
//     ingest-source signal, which needs no I/O.
//   - supervisor_reader.go — read-only accessor over the supervisor's
//     durable state (internal/supervise) and the pure
//     mapping to the status supervisor block. No
//     state file → no block.
//   - aggregator.go    — pure function mapping probe results to Status
//     per the matrix, honouring signal precedence
//     (upgrade > DB > embedder), plus the
//     QueryRefusalReason and QueryVerdictOf
//     projections the core gate reads.
//
// # No I/O in the aggregator
//
// aggregator.go is a pure function of its inputs. Probes do I/O; the
// aggregator does not. This keeps the matrix reviewable as a table:
// changes to which signals map to which states are one file, one diff,
// with no HTTP or database concerns woven in.
package availability

import (
	"encoding/json"
	"fmt"
	"strconv"
	"time"
)

// PathState is the binary state exposed for each of the two
// independent paths (query, ingest). It serializes over the wire to
// exactly "operational" or "not_operational" — the two literal strings
// every binding surface and every test pins. New states are not
// permitted here; availability is deliberately binary.
type PathState string

// Path-state serialization values. These are the exact strings emitted
// by the JSON/text surfaces; any drift here is a wire-format break.
const (
	StateOperational    PathState = "operational"
	StateNotOperational PathState = "not_operational"
)

// String returns the wire spelling of s. Provided so log/format
// consumers can pass a PathState to %s without a conversion.
func (s PathState) String() string { return string(s) }

// MarshalText implements encoding.TextMarshaler so JSON encoders emit
// the exact serialization strings without a bespoke MarshalJSON. The
// zero value ("") marshals as-is; the aggregator never produces a zero
// PathState, so JSON consumers only ever see "operational" or
// "not_operational".
func (s PathState) MarshalText() ([]byte, error) { return []byte(s), nil }

// PathStatus is one path's state plus the short operator-facing reason
// string when the state is not-operational. When State is
// StateOperational, Reason is empty.
type PathStatus struct {
	State  PathState `json:"state"`
	Reason string    `json:"reason,omitempty"`
}

// SemanticSearchStatus records the explicit off choice for every status
// audience. It is absent when semantic search is on, including during outages.
type SemanticSearchStatus struct {
	State  string `json:"state"`
	Reason string `json:"reason"`
}

// SemanticSearchStateOff is the wire state of the optional semantic-search block.
const SemanticSearchStateOff = "off"

// CatchUpProgress reports progress over the semantic Catch-Up snapshot.
// CountsWithheld follows UpgradeProgress's audience rule: only in_progress
// is serialized, and core replaces the block with zero numeric fields.
// Full blocks always include done and total, even when they are zero.
type CatchUpProgress struct {
	InProgress     bool  `json:"in_progress"`
	Done           int64 `json:"done"`
	Total          int64 `json:"total"`
	CountsWithheld bool  `json:"-"`
}

// MarshalJSON writes either the full progress block or its count-free form.
func (p CatchUpProgress) MarshalJSON() ([]byte, error) {
	if p.CountsWithheld {
		return json.Marshal(struct {
			InProgress bool `json:"in_progress"`
		}{p.InProgress})
	}
	return json.Marshal(struct {
		InProgress bool  `json:"in_progress"`
		Done       int64 `json:"done"`
		Total      int64 `json:"total"`
	}{p.InProgress, p.Done, p.Total})
}

// UnmarshalJSON preserves the distinction between withheld and zero counts.
func (p *CatchUpProgress) UnmarshalJSON(b []byte) error {
	var w struct {
		InProgress bool   `json:"in_progress"`
		Done       *int64 `json:"done"`
		Total      *int64 `json:"total"`
	}
	if err := json.Unmarshal(b, &w); err != nil {
		return err
	}
	*p = CatchUpProgress{InProgress: w.InProgress, CountsWithheld: w.Done == nil && w.Total == nil}
	if w.Done != nil {
		p.Done = *w.Done
	}
	if w.Total != nil {
		p.Total = *w.Total
	}
	return nil
}

// UpgradeProgress reports the durable upgrade state. InProgress reflects
// the persisted flag written by the upgrade engine; Done/Total are the
// re-embed progress counters. When no upgrade record is present, the
// reader returns the zero UpgradeProgress (InProgress=false, Done=0,
// Total=0) with no error.
//
// Total may be zero even during an upgrade (the engine has not yet counted the
// work) — reason formatting tolerates that.
//
// CountsWithheld marks a block whose done and total counts are withheld
// from the status audience (they reach only admin and open
// mode). Such a block serializes as {"in_progress": ...} alone, with no
// done or total key, and carries Done and Total as 0 in process. Every
// other block serializes all three keys, zeros included, exactly as
// before the flag existed. Decoding sets CountsWithheld exactly when
// both count keys are absent, so a block round-trips.
type UpgradeProgress struct {
	InProgress     bool `json:"in_progress"`
	Done           int  `json:"done"`
	Total          int  `json:"total"`
	CountsWithheld bool `json:"-"`
}

// upgradeProgressWire is UpgradeProgress's full wire shape, without its
// methods, so the default encoding serves the unwithheld block.
type upgradeProgressWire struct {
	InProgress bool `json:"in_progress"`
	Done       int  `json:"done"`
	Total      int  `json:"total"`
}

// MarshalJSON writes the in-progress flag alone when the counts are
// withheld, and the full block, byte-identical to the default encoding,
// otherwise.
func (p UpgradeProgress) MarshalJSON() ([]byte, error) {
	if p.CountsWithheld {
		return json.Marshal(struct {
			InProgress bool `json:"in_progress"`
		}{p.InProgress})
	}
	return json.Marshal(upgradeProgressWire{InProgress: p.InProgress, Done: p.Done, Total: p.Total})
}

// UnmarshalJSON reads either shape. A block with neither count key is a
// withheld one.
func (p *UpgradeProgress) UnmarshalJSON(b []byte) error {
	var w struct {
		InProgress bool `json:"in_progress"`
		Done       *int `json:"done"`
		Total      *int `json:"total"`
	}
	if err := json.Unmarshal(b, &w); err != nil {
		return err
	}
	*p = UpgradeProgress{InProgress: w.InProgress, CountsWithheld: w.Done == nil && w.Total == nil}
	if w.Done != nil {
		p.Done = *w.Done
	}
	if w.Total != nil {
		p.Total = *w.Total
	}
	return nil
}

// Status is the top-level result: two independent path statuses
// and, when an upgrade is in flight, the progress the operator wants to
// see. Upgrade is a pointer so surfaces can omit the field when no
// upgrade is running (JSON `omitempty`).
//
// CatchUp is optional semantic Catch-Up progress, shown only while work
// remains, semantic search is on, DB and embedder are up, and no upgrade
// is reported. A failed read omits it. It never changes either path, and
// its counts follow the upgrade audience rule.
//
// Supervisor is the supervisor block: a pointer for the same
// reason, so a state directory no supervisor has written to leaves the
// JSON encoding byte-identical to the pre-supervisor shape.
//
// Mode and ConfigProblem appear only in a connector
// deployment or under a recall config problem: Mode is "enforced" or
// "disabled" in a connector deployment and "undetermined" when a config
// problem leaves the mode undecided, and ConfigProblem describes that
// problem, or, in a connector deployment without visibility.yaml, the
// "visibility config missing" condition (the mode then stays enforced).
// ModeWarnings are the mode's warnings: the disabled-mode warning in
// disabled mode, and absent otherwise. All three are omitted in open
// mode, so open-mode status stays byte-identical.
//
// AdminSecret is the admin-secret block: the admin
// secret's state, present in every connector deployment and under a
// config problem, so only open mode leaves it out. It never carries the
// secret or anything derived from it.
//
// Connectors is the per-instance connector health block: one
// entry per enabled instance, sorted by name. It is present only in a
// connector deployment with at least one enabled instance, so open mode
// (and a config problem, where the enabled set is unknown) leaves it
// out.
//
// Caller and Conversations are the caller-scoped blocks, set
// by core's status scoping in a connector deployment or under a config
// problem and absent in open mode. Caller says who the status answers;
// Conversations holds one row per conversation that caller may see
// (none for a refused or undeclared caller outside disabled mode).
// Neither carries a value read from a config file, the secrets file or a
// declaration: an accepted caller's poster ID and name come from its
// stored poster record.
//
// Topics is the Topic block, set by core's status scoping from the
// Topic caller classification and independent of the caller block: an
// owner's figures for an accepted owner (beside caller not_recognized when
// visibility.yaml is missing), admin's totals for admin (under a config
// error too), and absent in open mode and for every caller the
// classification refuses, so open-mode status stays byte-identical.
// A failed, timed-out or panicking read omits it. See
// TopicsStatus.
//
// QueryModesServed lists the modes still served when semantic search is off
// and the query path is operational, or during a connector deployment's
// embedder-only outage. Core sets it for every caller through ServedQueryModes.
// Database and upgrade refusals leave it absent. SemanticSearch carries the
// explicit off choice even during those refusals; it is absent while on.
//
// EmbedderOnlyOutage is the structured fact behind the served-modes rule:
// the query path is down because of the embedder alone (the database is
// up and no upgrade is in progress). Aggregate sets it, for the plain and
// the probe-timeout embedder reason alike; it is never serialized, and
// core.Status consumes it and returns it cleared, so a scoped status
// equals its own JSON round trip.
type Status struct {
	Query            PathStatus            `json:"query"`
	Ingest           PathStatus            `json:"ingest"`
	QueryModesServed []string              `json:"query_modes_served,omitempty"`
	SemanticSearch   *SemanticSearchStatus `json:"semantic_search,omitempty"`
	CatchUp          *CatchUpProgress      `json:"catch_up,omitempty"`
	Upgrade          *UpgradeProgress      `json:"upgrade,omitempty"`
	Supervisor       *SupervisorStatus     `json:"supervisor,omitempty"`
	Mode             DeploymentMode        `json:"mode,omitempty"`
	ModeWarnings     []string              `json:"mode_warnings,omitempty"`
	ConfigProblem    *ConfigProblem        `json:"config_problem,omitempty"`
	AdminSecret      *AdminSecretStatus    `json:"admin_secret,omitempty"`
	Connectors       []ConnectorStatus     `json:"connectors,omitempty"`
	Caller           *CallerStatus         `json:"caller,omitempty"`
	Conversations    []ConversationStatus  `json:"conversations,omitempty"`
	Topics           *TopicsStatus         `json:"topics,omitempty"`

	EmbedderOnlyOutage bool `json:"-"`
}

// TopicsStatus is the Topic block of status, in one of two audience
// shapes. Exactly one of Owner and Admin is set on a block that core builds;
// the block is absent (a nil *TopicsStatus) for open mode and for every
// caller the Topic classification refuses, so open-mode status stays
// byte-identical.
//
//   - Owner: an accepted owner's own figures, over its own live Topics and
//     values only. Core sets it beside the personas caller block, whatever
//     that block says: with visibility.yaml missing an owner's caller block
//     is not_recognized (the message gate's view) next to this block.
//   - Admin: the totals across every owner's live values, one of the
//     sanctioned cross-owner reads. Core sets it for admin under a config
//     error too.
//
// No figure is a key, alias, value or limit. Every figure is counted from
// value rows and records, never from the vector table.
//
// The block is a union, not two embedded structs: both shapes carry
// "awaiting_reembed", and Go's encoder silently drops a key two embedded
// structs at one depth both carry. It encodes exactly the keys of the shape
// it holds, in documented field order, zeros included, and decodes back to an equal
// value: a block with a "topics_used" key is an owner's, any other an
// admin's. Only admin can carry "reembed_phase", and only during the Topic
// re-embed phase. Its absence preserves both shapes' other keys and bytes.
type TopicsStatus struct {
	Owner *TopicsOwnerStatus
	Admin *TopicsAdminStatus
}

// TopicsOwnerStatus is an owner's Topic figures.
type TopicsOwnerStatus struct {
	// TopicsUsed, ValuesUsed and BytesUsed are the usage counters visible
	// commits keep.
	TopicsUsed int64 `json:"topics_used"`
	ValuesUsed int64 `json:"values_used"`
	BytesUsed  int64 `json:"bytes_used"`

	// NotYetSearchable is the owner's live values without a vector from the
	// current Topic model.
	NotYetSearchable int64 `json:"not_yet_searchable"`

	// AwaitingReembed is the owner's live values awaiting re-embedding
	// after a key change.
	AwaitingReembed int64 `json:"awaiting_reembed"`
}

// TopicsAdminStatus is admin's Topic totals across every owner's live
// values. The embedding states are mutually exclusive.
type TopicsAdminStatus struct {
	// Pending is the live values with no current-model vector, not failed
	// and not members of the upgrade backlog.
	Pending int64 `json:"pending"`

	// Failed is the live values in the failed state.
	Failed int64 `json:"failed"`

	// AwaitingReembed is the live values awaiting re-embedding after a key
	// change: the sum of every owner's AwaitingReembed.
	AwaitingReembed int64 `json:"awaiting_reembed"`

	// ReembedPhase is present only during the Topic re-embed phase, never
	// during the message upgrade. The owner shape cannot carry it.
	ReembedPhase *TopicsReembedPhase `json:"reembed_phase,omitempty"`
}

// TopicsReembedPhase is admin's progress over live backlog members. Each
// member counts exactly once among ReEmbedded, Awaiting and the admin
// block's Failed, with failure taking precedence even with a current-model
// vector. A nonfailed member with a current-model vector made at an older
// key version also counts in AwaitingReembed. All figures come from value
// rows and the state record, never from the vector table.
type TopicsReembedPhase struct {
	ReEmbedded int64 `json:"re_embedded"`
	Awaiting   int64 `json:"awaiting"`
}

// MarshalJSON writes the held shape's keys alone, or an empty object for a
// block holding neither (core never builds one).
func (t TopicsStatus) MarshalJSON() ([]byte, error) {
	switch {
	case t.Owner != nil:
		return json.Marshal(*t.Owner)
	case t.Admin != nil:
		return json.Marshal(*t.Admin)
	}
	return []byte("{}"), nil
}

// UnmarshalJSON reads either shape: a block with a "topics_used" key is an
// owner's, any other is an admin's.
func (t *TopicsStatus) UnmarshalJSON(b []byte) error {
	var keys map[string]json.RawMessage
	if err := json.Unmarshal(b, &keys); err != nil {
		return err
	}
	*t = TopicsStatus{}
	if _, ok := keys["topics_used"]; ok {
		var o TopicsOwnerStatus
		if err := json.Unmarshal(b, &o); err != nil {
			return err
		}
		t.Owner = &o
		return nil
	}
	if len(keys) == 0 {
		return nil
	}
	var a TopicsAdminStatus
	if err := json.Unmarshal(b, &a); err != nil {
		return err
	}
	t.Admin = &a
	return nil
}

// CallerState is the caller block's state on the wire.
type CallerState string

// Caller states on the wire.
const (
	// CallerMissing: nothing is declared.
	CallerMissing CallerState = "missing"

	// CallerNotRecognized: a declaration that is not an accepted caller:
	// an unknown, gone or non-allowlisted poster, a malformed ID, a wrong
	// admin secret, a resolution that could not complete, and any
	// declaration under a config problem or with visibility.yaml missing.
	CallerNotRecognized CallerState = "not_recognized"

	// CallerAccepted: an accepted caller. In disabled mode it
	// is the identity result enforced mode would give.
	CallerAccepted CallerState = "accepted"

	// CallerAdmin: the declaration matches the admin secret.
	CallerAdmin CallerState = "admin"
)

// String returns the wire spelling of s.
func (s CallerState) String() string { return string(s) }

// ZeroVisibleConversationsWarning is the caller block's fixed warning for
// an accepted caller that can see no conversation. It names no
// value from any file or declaration.
const ZeroVisibleConversationsWarning = "this caller sees no conversation"

// CallerStatus is the caller block. State is always present.
// For an accepted caller (CallerAccepted) the embedded CallerPoster adds
// its poster ID, current name, visible-conversation count and, when that
// count is 0, the fixed warning; for every other state it is nil and
// those keys are absent.
type CallerStatus struct {
	State CallerState `json:"state"`
	*CallerPoster
}

// CallerPoster is an accepted caller's part of the caller block.
type CallerPoster struct {
	// PosterID is the caller's poster ID, from its stored poster record.
	PosterID string `json:"poster_id"`

	// Name is the poster's current name; null when it has none.
	Name *string `json:"name"`

	// VisibleConversations is the number of conversations the caller
	// sees: exactly the number of conversation rows the status carries.
	VisibleConversations int `json:"visible_conversations"`

	// Warning is ZeroVisibleConversationsWarning when
	// VisibleConversations is 0, and absent otherwise.
	Warning string `json:"warning,omitempty"`
}

// Conversation backfill states on the wire.
const (
	// BackfillInProgress: the conversation's backfill has not reached
	// the present, including before its first sync.
	BackfillInProgress = "in_progress"

	// BackfillComplete: the backfill reached the present; the
	// conversation only polls.
	BackfillComplete = "complete"
)

// Membership snapshot results on the wire: the result of a
// conversation's last snapshot attempt.
const (
	// SnapshotNever: no snapshot was ever attempted.
	SnapshotNever = "never"

	// SnapshotOK: the last attempt succeeded.
	SnapshotOK = "ok"

	// SnapshotFailed: the last attempt failed; the snapshot's error
	// class says how.
	SnapshotFailed = "failed"
)

// ConversationStatus is one conversation row: a pure function
// of the conversation's durable state, read through the caller's
// visibility, plus two ages measured at the status call's clock. Every
// key but lag is present on every row, with null for an unknown or
// absent value, so the row's key set is fixed.
type ConversationStatus struct {
	// Ref is the conversation reference `<instance>:<native-id>`.
	Ref string `json:"ref"`

	// Name is the conversation's current name; null when unknown.
	Name *string `json:"name"`

	// Kind is public_channel, private_channel, dm or group_dm.
	Kind string `json:"kind"`

	// Snapshot is the membership snapshot state and age.
	Snapshot ConversationSnapshot `json:"snapshot"`

	// Backfill is BackfillInProgress or BackfillComplete.
	Backfill string `json:"backfill"`

	// LastSyncAt is the last successful sync (UTC, to the second); null
	// when the conversation never synced.
	LastSyncAt *time.Time `json:"last_sync_at"`

	// ErrorClass is the class of the conversation's last failed sync
	// (its ingest state's error class); null when the last sync step did
	// not fail.
	ErrorClass *string `json:"error_class"`

	// FetchedCount is the number of distinct messages fetched from the
	// source and not since seen deleted.
	FetchedCount int64 `json:"fetched_count"`

	// StoredCount is the number of items stored for the conversation.
	StoredCount int64 `json:"stored_count"`

	// Lag is admin-only: nil, and the key absent, for every
	// other audience. For admin it is present: now minus the newest
	// stored item's timestamp in seconds, never capped, or null when no
	// item is stored (a non-nil Lag with nil Seconds).
	Lag *ConversationLag `json:"lag,omitempty"`
}

// UnmarshalJSON decodes a row, keeping a present null lag apart from an
// absent one: "lag": null decodes to a non-nil Lag with nil Seconds, so
// an admin row round-trips.
func (c *ConversationStatus) UnmarshalJSON(b []byte) error {
	type plain ConversationStatus
	var p plain
	if err := json.Unmarshal(b, &p); err != nil {
		return err
	}
	var keys map[string]json.RawMessage
	if err := json.Unmarshal(b, &keys); err != nil {
		return err
	}
	if _, ok := keys["lag"]; ok && p.Lag == nil {
		p.Lag = &ConversationLag{}
	}
	*c = ConversationStatus(p)
	return nil
}

// ConversationSnapshot is a conversation row's membership snapshot state.
type ConversationSnapshot struct {
	// Result is the last attempt's result: SnapshotNever, SnapshotOK or
	// SnapshotFailed.
	Result string `json:"result"`

	// ErrorClass is a failed last attempt's error class; null otherwise.
	ErrorClass *string `json:"error_class"`

	// LastAttemptAt is the last attempt's time (UTC, to the second);
	// null when none was made.
	LastAttemptAt *time.Time `json:"last_attempt_at"`

	// LastSuccessfulAt is the last successful snapshot's time (UTC, to
	// the second); null when none succeeded.
	LastSuccessfulAt *time.Time `json:"last_successful_at"`

	// Complete is the completeness of the last successful snapshot; null
	// when none succeeded.
	Complete *bool `json:"complete"`

	// AgeSeconds is now minus LastSuccessfulAt, in whole seconds; null
	// when none succeeded.
	AgeSeconds *int64 `json:"age_seconds"`
}

// ConversationLag is admin's lag value: Seconds is now minus the newest
// stored item's timestamp, in whole seconds, never capped, and nil when
// no item is stored, which serializes as null.
type ConversationLag struct {
	Seconds *int64
}

// MarshalJSON writes the seconds, or null when nothing is stored.
func (l ConversationLag) MarshalJSON() ([]byte, error) {
	if l.Seconds == nil {
		return []byte("null"), nil
	}
	return []byte(strconv.FormatInt(*l.Seconds, 10)), nil
}

// UnmarshalJSON reads a number of seconds or null.
func (l *ConversationLag) UnmarshalJSON(b []byte) error {
	var v *int64
	if err := json.Unmarshal(b, &v); err != nil {
		return err
	}
	l.Seconds = v
	return nil
}

// AdminSecretState is the admin secret's state on the wire:
// exactly one of the four constants below. The values match
// internal/config's AdminSecretState, which core maps onto these.
type AdminSecretState string

// Admin-secret states on the wire.
const (
	// AdminSecretAbsent: no secrets file, no admin secret in it, or an
	// empty one. Admin is disabled.
	AdminSecretAbsent AdminSecretState = "absent"

	// AdminSecretRejected: the secrets file failed its load checks or
	// its parse, so nothing in it is used. Admin is disabled.
	AdminSecretRejected AdminSecretState = "rejected"

	// AdminSecretInsecure: the admin secret fails the strength rule.
	// Admin is disabled.
	AdminSecretInsecure AdminSecretState = "insecure"

	// AdminSecretPresent: the admin secret passes the strength rule.
	// Admin is enabled.
	AdminSecretPresent AdminSecretState = "present"
)

// String returns the wire spelling of s.
func (s AdminSecretState) String() string { return string(s) }

// AdminSecretStatus is the admin-secret block. Every caller sees it;
// it holds the state alone.
type AdminSecretStatus struct {
	// State is the admin secret's state.
	State AdminSecretState `json:"state"`
}

// ConnectorStatus is one enabled connector instance's health as status
// reports it. It is a pure function of the instance's durable records and
// configured settings, so the CLI and MCP surfaces report the same entry for the
// same state. It carries no conversation identity and no free-text
// detail.
type ConnectorStatus struct {
	// Name is the instance name.
	Name string `json:"name"`

	// State is the recorded health state: ConnectorStateOK,
	// ConnectorStateDegraded, ConnectorStateBackfilling or a connector error class (auth,
	// rate_limited, conversation_unavailable, source_unavailable,
	// malformed_source, internal). Absent while the instance has no
	// recorded health (no cycle has finished yet).
	State string `json:"state,omitempty"`

	// Line is the 1-based source line of a malformed_source state, when
	// the recorded detail carries one. Absent otherwise.
	Line int `json:"line,omitempty"`

	// LastSuccessfulCycleAt is the end of the instance's last successful
	// cycle as recorded (UTC, to the second). Absent when no cycle has
	// succeeded.
	LastSuccessfulCycleAt *time.Time `json:"last_successful_cycle_at,omitempty"`

	// RateLimited reports that the instance is being rate limited:
	// from the first rate limit a cycle meets, at once, until a
	// cycle completes without one, whatever State shows (a state that
	// outranks rate_limited, such as backfilling or an error class,
	// keeps the limit visible here). Absent when false.
	RateLimited bool `json:"rate_limited,omitempty"`

	// ThreadHorizon is the instance's thread-reply horizon: replies to a
	// thread whose root is older are not tracked after backfill.
	// ThreadRereadWindow is its per-cycle thread re-read
	// window, D. Both are durations in Go's form (time.Duration.String,
	// for example "720h0m0s"), from the instance's configuration. Absent
	// for an instance whose kind has none (a JSONL instance).
	ThreadHorizon      string `json:"thread_horizon,omitempty"`
	ThreadRereadWindow string `json:"thread_reread_window,omitempty"`

	// RescanWindow is the instance's trailing-rescan window: edits and
	// deletes of messages and thread replies younger than it are picked
	// up, older ones never are. RescanPeriod is how often the
	// rescan runs. Both are durations in Go's form, from the instance's
	// configuration, shown to every caller. Absent for an instance whose
	// kind runs no rescan (a JSONL instance).
	RescanWindow string `json:"rescan_window,omitempty"`
	RescanPeriod string `json:"rescan_period,omitempty"`

	// CredentialCount and CredentialsFailing are the configured Credential
	// count and the count whose recorded state is Failing. Every audience sees
	// them, including numeric zero; nil means the instance has no Credentials.
	CredentialCount    *int `json:"credential_count,omitempty"`
	CredentialsFailing *int `json:"credentials_failing,omitempty"`

	// Credentials are the configured Credentials in configuration order,
	// including those with no recorded health or requests. Admin-only:
	// core removes the whole field for every other audience. Absent for
	// an instance whose kind has no Credentials (for example JSONL).
	Credentials []ConnectorCredentialStatus `json:"credentials,omitempty"`

	// TenantID is the instance's durably bound native Tenant. Admin-only,
	// even before the first health record and without configured Credentials.
	// Absent while unbound and for every non-admin audience.
	TenantID string `json:"tenant_id,omitempty"`

	// CutoverPurge is present for an applicable kind, even before its first
	// cycle. Core removes the entire block for every non-admin audience.
	// It describes the one-time purge, independently of connector health.
	CutoverPurge *ConnectorCutoverPurgeStatus `json:"cutover_purge,omitempty"`

	// DMListWarning is the instance's DM-list warning: an
	// operator-configured list leaves out bots whose DM with the token
	// owner would otherwise be included. Every caller sees it and its bot
	// count; the poster IDs inside are admin-only. Absent when
	// no bot is excluded.
	DMListWarning *ConnectorDMListWarning `json:"dm_list_warning,omitempty"`
}

// ConnectorCutoverPurgeStatus is an applicable instance's admin-only purge
// status. Its figures and completion time come from the durable lifecycle.
type ConnectorCutoverPurgeStatus struct {
	// State is pending, running or done. No durable record means pending.
	State string `json:"state"`
	// Note is the fixed refusal message only while a pending refusal stands.
	Note string `json:"note,omitempty"`
	// Conversations is the original fixed-set size, including zero, once
	// running or done. Nil means no set has been fixed yet.
	Conversations *int64 `json:"conversations,omitempty"`
	// CompletedAt is the persisted completion time, in UTC, only when done.
	CompletedAt *time.Time `json:"completed_at,omitempty"`
}

// ConnectorDMListWarning is one instance's DM-list warning: the
// bots its last successful conversation listing left out only because an
// operator-configured list does not name them.
type ConnectorDMListWarning struct {
	// BotCount is the number of bots excluded, at least 1.
	BotCount int `json:"bot_count"`

	// PosterIDs are the excluded bots' poster IDs, ascending. Admin-only,
	// because naming them would reveal that those DMs exist:
	// core's status scoping removes them for every other audience,
	// disabled mode included (the key is absent).
	PosterIDs []string `json:"poster_ids,omitempty"`
}

// ConnectorCredentialStatus is one configured Credential's admin-only status.
// It holds a name, never a credential value.
type ConnectorCredentialStatus struct {
	Key string `json:"key"`
	// State is absent until recorded. PosterID is absent while unknown.
	State    string `json:"state,omitempty"`
	PosterID string `json:"poster_id,omitempty"`
	// Notes are present only in their corresponding state and when known.
	DuplicateOf string `json:"duplicate_of,omitempty"`
	NeededScope string `json:"needed_scope,omitempty"`
	// RequestCounts has one entry per method with requests in the last
	// 60 minutes, in method order. An empty list means none in the window.
	RequestCounts []ConnectorRequestCount `json:"request_counts"`
}

// ConnectorRequestCount is one Credential's request figures for one source
// method over the last 60 minutes: the current minute and the
// 59 before it, on whole UTC minutes.
type ConnectorRequestCount struct {
	// Method is the source method (for a web API, the method called).
	Method string `json:"method"`

	// Last60Minutes is the number of requests in the window.
	Last60Minutes int `json:"last_60_minutes"`

	// BusiestMinute is the largest number of requests in any single
	// minute of the window.
	BusiestMinute int `json:"busiest_minute"`
}

// Connector health states besides the error classes. They
// match internal/core's ConnectorStateOK, ConnectorStateDegraded and ConnectorStateBackfilling,
// the values the cycle runner records.
const (
	ConnectorStateOK          = "ok"
	ConnectorStateDegraded    = "degraded"
	ConnectorStateBackfilling = "backfilling"

	// ConnectorStateAuth is the auth error class (ingest.ClassAuth). An
	// enabled instance in it makes the ingest path not operational.
	ConnectorStateAuth = "auth"
)

// ConnectorStaleAfter is the 5-minute rule: an enabled instance
// whose last successful cycle is older than this, or that has none
// recorded, makes the ingest path not operational. There is no startup
// grace: right after serve starts, the ingest path reads not
// operational until each enabled instance's first successful cycle.
const ConnectorStaleAfter = 5 * time.Minute

// DeploymentMode is the enforcement mode status reports. The zero value (open
// mode) is never emitted.
type DeploymentMode string

// Deployment modes on the wire.
const (
	// ModeEnforced: a connector deployment (an instance is configured,
	// or the enforcement latch is set) whose visibility.yaml does not
	// say enforce: false.
	ModeEnforced DeploymentMode = "enforced"

	// ModeDisabled: a connector deployment whose valid visibility.yaml
	// says enforce: false: everyone sees everything.
	ModeDisabled DeploymentMode = "disabled"

	// ModeUndetermined: a recall config file is invalid, the
	// connectors.yaml and visibility.yaml pair breaks the cross-file
	// rule, or connectors.yaml is missing while the database holds
	// instance data, so the mode cannot be decided.
	ModeUndetermined DeploymentMode = "undetermined"
)

// String returns the wire spelling of m.
func (m DeploymentMode) String() string { return string(m) }

// ConfigProblemVisibilityConfigMissing is the config_problem code of
// the "visibility config missing" condition: a connector
// deployment whose visibility.yaml is absent. Unlike every other code it
// leaves the mode decided (enforced).
const ConfigProblemVisibilityConfigMissing = "visibility_config_missing"

// ConfigProblem is a recall config problem as status reports it:
// the file, the kind of problem and where it is. It never
// carries a value from the file.
type ConfigProblem struct {
	// File is the path of the file with the problem. For the cross-file
	// rule it is connectors.yaml, and PairFile is visibility.yaml.
	File string `json:"file"`

	// Problem is the problem kind's stable code, for example
	// "unknown_key" (config.ConnectorsConfigProblem.Code,
	// config.VisibilityConfigProblem.Code, config.ConfigPairProblemCode,
	// or ConfigProblemVisibilityConfigMissing).
	Problem string `json:"problem"`

	// Key is the schema key the problem is at, for example
	// "instances[0].name". Absent when none applies.
	Key string `json:"key,omitempty"`

	// Line is the 1-based line of the problem. Absent when none
	// applies or is known.
	Line int `json:"line,omitempty"`

	// Instance is, for a name-permanence problem, the instance that
	// holds data in the database but has no entry in the file. The
	// name comes from the database, not the file. Absent otherwise.
	Instance string `json:"instance,omitempty"`

	// PairFile, PairKey and PairLine are, for the cross-file rule
	// (config.ConfigPairProblemCode), the second file of the pair
	// (visibility.yaml), its key (membership_max_age) and that key's
	// 1-based line (absent when the key is unset). File, Key and Line
	// are then connectors.yaml and cycle_interval. Absent for every
	// other problem.
	PairFile string `json:"pair_file,omitempty"`
	PairKey  string `json:"pair_key,omitempty"`
	PairLine int    `json:"pair_line,omitempty"`

	// Message is the problem's one-line text, the same text serve's
	// refusal and the CLI and MCP read refusals show
	// (config.FormatConnectorsConfigError, FormatVisibilityConfigError
	// or FormatConfigPairError, or the "visibility config missing"
	// refusal text).
	Message string `json:"message"`
}

// SupervisorVerdict is the supervisor heartbeat verdict on the wire.
type SupervisorVerdict string

// Supervisor heartbeat verdicts. These are the exact strings both status
// surfaces emit.
const (
	// SupervisorRunning: the heartbeat records no clean stop and its last
	// beat is no older than the staleness recorded with it
	// (supervise.Heartbeat.Running).
	SupervisorRunning SupervisorVerdict = "running"

	// SupervisorNotRunning: the heartbeat records a clean stop, or its
	// last beat is older than its recorded staleness.
	SupervisorNotRunning SupervisorVerdict = "not_running"

	// SupervisorUnreadable: a supervisor state file exists but could not
	// be used — it is corrupt, unreadable, of another schema version, or
	// the read timed out or panicked. Liveness is unknown, so the block
	// carries no heartbeat time and no children.
	SupervisorUnreadable SupervisorVerdict = "unreadable"
)

// String returns the wire spelling of v.
func (v SupervisorVerdict) String() string { return string(v) }

// SupervisorStatus is the supervisor block. It is a pure function of the
// durable supervisor state (internal/supervise) plus the heartbeat
// verdict: it carries times exactly as recorded and no per-call ages or
// counters, so two surfaces reading the same state at different instants
// produce identical blocks unless the verdict itself flipped between
// them.
type SupervisorStatus struct {
	// Heartbeat is the liveness verdict.
	Heartbeat SupervisorVerdict `json:"heartbeat"`

	// LastHeartbeatAt is the last beat time as recorded. Absent when
	// the verdict is unreadable or no beat was recorded.
	LastHeartbeatAt *time.Time `json:"last_heartbeat_at,omitempty"`

	// StoppedAt is when the supervisor recorded a clean stop. Absent
	// while it has not.
	StoppedAt *time.Time `json:"stopped_at,omitempty"`

	// Children holds one entry per supervised child, sorted by Name.
	// Absent when the verdict is unreadable or no child is recorded.
	Children []SupervisorChild `json:"children,omitempty"`
}

// SupervisorChild is one child's recorded supervision state.
type SupervisorChild struct {
	// Name is the child's name: serve, embedder or chunker.
	Name string `json:"name"`

	// State is one supervise.ChildStatus value: running, waiting,
	// backoff, port_conflict, not_started or stopped. port_conflict is
	// a sidecar whose port an unknown process holds.
	State string `json:"state"`

	// Reason says why, when the state carries one (not_started, and
	// port_conflict naming the port).
	Reason string `json:"reason,omitempty"`

	// RestartsLastHour is the supervisor's recorded count of relaunches
	// inside the trailing hour, passed through verbatim.
	RestartsLastHour int `json:"restarts_last_hour"`

	// LastExit is how the child's last process ended, when one has.
	LastExit *SupervisorChildExit `json:"last_exit,omitempty"`

	// Backoff is the pending relaunch while the child is in backoff, or
	// the next attempt while a sidecar is held back (port_conflict, or
	// not_started for want of a device).
	Backoff *SupervisorChildBackoff `json:"backoff,omitempty"`

	// StartedDegraded (serve only) is true when serve's current process
	// was launched before every sidecar was ready. Absent otherwise.
	StartedDegraded bool `json:"started_degraded,omitempty"`

	// MissingSidecars (serve only) names the sidecars not ready at that
	// launch, in start order (embedder, chunker). Absent unless
	// StartedDegraded.
	MissingSidecars []string `json:"missing_sidecars,omitempty"`

	// DeviceMode (chunker only) is the chunker.device_mode the chunker's
	// current process was launched in: cpu, dedicated or shared. Absent
	// while no chunker process is recorded (and for a chunker recorded
	// before the supervisor recorded modes).
	DeviceMode string `json:"device_mode,omitempty"`

	// Device (embedder, and chunker in a GPU mode) is the device the
	// child's current process was launched on, chosen from `nvidia-smi -L`
	// at that launch. Absent while no such process is recorded, and for a
	// chunker on the CPU.
	Device *SupervisorChildDevice `json:"device,omitempty"`
}

// SupervisorChildDevice is a sidecar's selected device: its UUID as
// `nvidia-smi -L` lists it, the GPU index, and for a MIG device its MIG
// device index, so an operator can match it to its row in `nvidia-smi`.
type SupervisorChildDevice struct {
	UUID           string `json:"uuid"`
	GPUIndex       int    `json:"gpu_index"`
	MIGDeviceIndex *int   `json:"mig_device_index,omitempty"`
}

// SupervisorChildExit is a child's recorded last exit. At most one of
// Code and Signal is set; neither is when the exit status is unknown
// (an adopted child).
type SupervisorChildExit struct {
	At          time.Time `json:"at"`
	Code        *int      `json:"code,omitempty"`
	Signal      string    `json:"signal,omitempty"`
	Description string    `json:"description"`
}

// SupervisorChildBackoff is a child's recorded pending relaunch. Delay
// is a Go duration string ("4s"), as recorded.
type SupervisorChildBackoff struct {
	Delay       string    `json:"delay"`
	NextAttempt time.Time `json:"next_attempt"`
}

// Exported reason-string constants. Bindings and tests reference
// these constants — never inline literals — so a wording change is one
// diff and the query-refusal identity property ("every mode that refuses
// fails with the same string") holds by construction.
const (
	// ReasonDatabaseUnavailable names the DB probe as the failing
	// dependency. Chosen when the SQLite handle is nil, the ping errors,
	// or the probe times out.
	ReasonDatabaseUnavailable = "database unavailable"

	// ReasonSemanticSearchOff is the shared status and refusal text for the
	// explicit off choice, independent of any sidecar's availability.
	ReasonSemanticSearchOff = "semantic search is off: no embedder is configured; browse and lexical are served; to turn it on, install an embedder and set semantic_search: on in model_config.yaml"

	// ReasonEmbedderDown names the TEI embedder as the failing
	// dependency. Semantic and hybrid retrieval require the embedder;
	// aggregation collapses its loss into "query path down". In open mode
	// lexical and browse ALSO refuse with it (no-partial-degradation
	// rule). In a connector deployment, when
	// the embedder is the only outage (Status.EmbedderOnlyOutage), browse
	// and lexical are still served and only semantic and hybrid refuse
	// with it (core.ServedQueryModes); a hybrid query is never
	// run as lexical.
	ReasonEmbedderDown = "embedding backend unavailable"

	// ReasonChunkerDown names the llama-server chunker as the failing
	// dependency. Chunking only gates ingest; query proceeds normally.
	ReasonChunkerDown = "chunking backend unavailable"

	// ReasonNoIngestSource: the deployment has no ingest source, because
	// no connector instance is configured (open mode, and a config error,
	// whose instances are unknown), so nothing ingests. Only the ingest
	// path is affected, and it ranks last: upgrade, DB, embedder and
	// chunker each name the ingest path first. A deployment with an
	// instance configured never reports it; the connector rules judge its
	// ingest path instead.
	ReasonNoIngestSource = "no ingest source configured"

	// ReasonUpgradeInProgress is the reason-text PREFIX used when a
	// durable upgrade record is present. Callers format the full
	// operator-facing string with FormatUpgradeReason so the "X of Y"
	// progress is rendered identically across every surface.
	ReasonUpgradeInProgress = "upgrade in progress"

	// ReasonConnectorHealthUnavailable: the connector health of a
	// connector deployment could not be read (the read failed, timed out
	// or panicked), so whether its enabled instances are cycling is
	// unknown. Only the ingest path is affected.
	ReasonConnectorHealthUnavailable = "connector health unavailable"
)

// Connector ingest-path reasons. Fixed text that names the
// instance and, where there is one, its state; never a conversation.
// Callers format them with FormatConnectorAuthReason and
// FormatConnectorStaleReason.
const (
	// ReasonConnectorAuthFormat: an enabled instance is in auth error.
	ReasonConnectorAuthFormat = "connector instance %q: auth error"

	// ReasonConnectorStaleFormat: an enabled instance has no recorded
	// state and no successful cycle (none has finished yet).
	ReasonConnectorStaleFormat = "connector instance %q: no successful cycle within 5 minutes"

	// ReasonConnectorStaleStateFormat: an enabled instance has had no
	// successful cycle within 5 minutes; the second verb is its
	// recorded state (an error class, or ok / backfilling when cycles
	// stopped, for example while serve is down).
	ReasonConnectorStaleStateFormat = "connector instance %q: no successful cycle within 5 minutes (state %s)"
)

// FormatConnectorAuthReason renders the ingest reason for an enabled
// instance in auth error.
func FormatConnectorAuthReason(instance string) string {
	return fmt.Sprintf(ReasonConnectorAuthFormat, instance)
}

// FormatConnectorStaleReason renders the ingest reason for an enabled
// instance with no successful cycle within ConnectorStaleAfter. state is
// its recorded state, or "" when none is recorded.
func FormatConnectorStaleReason(instance, state string) string {
	if state == "" {
		return fmt.Sprintf(ReasonConnectorStaleFormat, instance)
	}
	return fmt.Sprintf(ReasonConnectorStaleStateFormat, instance, state)
}

// FormatUpgradeReason renders the operator-facing reason string used
// while an upgrade is running. When Total is positive the string
// includes the "re-embedded X of Y" progress fragment; when Total is
// zero (the engine has not counted yet) the bare "upgrade in progress"
// constant is returned. Kept as one helper so every surface — MCP,
// CLI, and the query-refusal gate — produces byte-identical text.
func FormatUpgradeReason(p UpgradeProgress) string {
	if !p.InProgress {
		return ""
	}
	if p.Total <= 0 {
		return ReasonUpgradeInProgress
	}
	return fmt.Sprintf("%s: re-embedded %d of %d", ReasonUpgradeInProgress, p.Done, p.Total)
}

// FormatTimeoutReason renders a probe-timeout reason string. Probes
// use this so a hung dependency reports "<reason>: timeout after 500ms"
// consistently, satisfying the "reason names the dependency AND the
// timeout" acceptance criterion.
func FormatTimeoutReason(reason string, timeout time.Duration) string {
	return fmt.Sprintf("%s: timeout after %s", reason, timeout)
}
