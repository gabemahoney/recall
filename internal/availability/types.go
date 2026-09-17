// Package availability owns SR-8: the single computation that turns
// five lightweight health signals (DB, embedder, chunker, ingest tail,
// upgrade flag) into two independent binary path states — query and
// ingest — plus a short operator-facing reason. Callers everywhere
// (CLI /status, MCP recall_status, REST /status, and the query-refusal
// gate at core query entry) share this package's aggregator so
// "operational" means the same thing in every surface, and so a
// degraded query path refuses ALL modes — semantic, lexical, hybrid,
// browse — with byte-identical text.
//
// # Package layout
//
//   - types.go         — path-state / status / progress structs and the
//                        D4 exported reason constants.
//   - upgrade_schema.go — the ONE canonical durable upgrade-state
//                        contract file (D3): schema DDL, column names,
//                        row struct, and the write-surface interface
//                        E15 imports for its writes. E14 owns reads
//                        only.
//   - upgrade_reader.go — read-only accessor over the canonical schema.
//                        Absent record → not in progress, no error.
//   - probes.go        — the five timeout-bounded probes (D1: no cache,
//                        per-call fan-out, default 500ms).
//   - aggregator.go    — pure function mapping probe results to Status
//                        per the SR-8 matrix, honouring D5 precedence
//                        (upgrade > DB > embedder), plus the
//                        QueryRefusalReason helper the core gate calls.
//
// # No I/O in the aggregator
//
// aggregator.go is a pure function of its inputs. Probes do I/O; the
// aggregator does not. This keeps SR-8's matrix reviewable as a table:
// changes to which signals map to which states are one file, one diff,
// with no HTTP or database concerns woven in.
package availability

import (
	"fmt"
	"time"
)

// PathState is the binary state SR-8 exposes for each of the two
// independent paths (query, ingest). It serializes over the wire to
// exactly "operational" or "not_operational" — the two literal strings
// every binding surface and every test pins. New states are not
// permitted here; SR-8 is deliberately binary.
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

// UpgradeProgress reports the durable upgrade state. InProgress reflects
// the persisted flag (E15 writes; E14 reads); Done/Total are the E15
// re-embed progress counters. When no upgrade record is present, the
// reader returns the zero UpgradeProgress (InProgress=false, Done=0,
// Total=0) with no error.
//
// Total may be zero even during an upgrade (E15 has not yet counted the
// work) — reason formatting tolerates that.
type UpgradeProgress struct {
	InProgress bool `json:"in_progress"`
	Done       int  `json:"done"`
	Total      int  `json:"total"`
}

// Status is the top-level SR-8 result: two independent path statuses
// and, when an upgrade is in flight, the progress the operator wants to
// see. Upgrade is a pointer so surfaces can omit the field when no
// upgrade is running (JSON `omitempty`).
type Status struct {
	Query   PathStatus       `json:"query"`
	Ingest  PathStatus       `json:"ingest"`
	Upgrade *UpgradeProgress `json:"upgrade,omitempty"`
}

// Exported reason-string constants (D4). Bindings and tests reference
// these constants — never inline literals — so a wording change is one
// diff and the query-refusal identity property ("every mode fails with
// the same string") holds by construction.
const (
	// ReasonDatabaseUnavailable names the DB probe as the failing
	// dependency. Chosen when the SQLite handle is nil, the ping errors,
	// or the probe times out.
	ReasonDatabaseUnavailable = "database unavailable"

	// ReasonEmbedderDown names the TEI embedder as the failing
	// dependency. Semantic and hybrid retrieval require the embedder;
	// SR-8 collapses the loss of it into "query path down" so that
	// lexical and browse ALSO refuse (SR-8's no-partial-degradation
	// rule — a partial query surface would silently drop the semantic
	// half of a hybrid intent).
	ReasonEmbedderDown = "embedding backend unavailable"

	// ReasonChunkerDown names the llama-server chunker as the failing
	// dependency. Chunking only gates ingest; query proceeds normally
	// (D5: chunker/tail evaluated independently for the ingest path).
	ReasonChunkerDown = "chunking backend unavailable"

	// ReasonTailDown names the ingest tail composite (E13's
	// TailConnected && GapRepairComplete) as the failing dependency.
	// Like the chunker, only ingest is affected.
	ReasonTailDown = "ingest tail unavailable"

	// ReasonUpgradeInProgress is the reason-text PREFIX used when a
	// durable upgrade record is present. Callers format the full
	// operator-facing string with FormatUpgradeReason so the "X of Y"
	// progress is rendered identically across every surface.
	ReasonUpgradeInProgress = "upgrade in progress"
)

// FormatUpgradeReason renders the operator-facing reason string used
// while an upgrade is running. When Total is positive the string
// includes the "re-embedded X of Y" progress fragment; when Total is
// zero (E15 has not counted yet) the bare "upgrade in progress"
// constant is returned. Kept as one helper so every surface — REST,
// MCP, CLI, and the query-refusal gate — produces byte-identical text.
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
