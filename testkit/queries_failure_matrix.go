package testkit

// SR-8 failure-matrix query-entry extensions (t3.o7w.yr.sc.wu).
//
// This file adds the schema, constants, and loader-side validators the
// failure-matrix category needs. Each failure-matrix entry names:
//
//   - A fault mode via a FaultMode constant (never a raw string).
//   - The expected SR-8 status triple across both surfaces (CLI,
//     MCP): query state + reason, ingest state + reason, and
//     whether the upgrade sub-object is present.
//   - The expected query behavior during the fault: either a refusal
//     with a reason substring (embedder down, upgrade in progress) OR
//     a normal successful query (chunker down, tail down — the query
//     path stays operational per SR-8's D5 aggregator).
//
// The extension is deliberately additive: the four new fields on
// rawEntry / QueryEntry are all optional. Every pre-existing entry
// file loads unchanged, and the loader only invokes the failure-matrix
// validators when Fault is non-empty. This keeps the extension merge-
// friendly with concurrent schema work (e.g. tw-contract's cursor-
// rejection entry type).
//
// # Wrapping convention (design decision D4)
//
// Task-2 owns the runner that wires execution: inject fault → assert
// the SR-8 status triple across surfaces → run the query (asserting
// refusal-with-reason or success) → remove fault. Entries authored
// here describe the pinned expectations; the runner interprets them.
// This file adds NO runner behavior — the runner extension is Task-2's
// scope per the epic's task split.
//
// # Fault-mode constants
//
// The four fault modes match the four non-SQLite rows of SR-8's
// failure matrix. The fifth (SQLite unavailable) is deliberately
// unit-tier-only per the E14 amendment and lives outside this
// schema — see COVERAGE.md's documented exception.

import (
	"fmt"
	"strings"

	"github.com/gabemahoney/recall/internal/availability"
)

// FaultMode names one row of SR-8's failure matrix. Entry files
// reference these constants (via their string values) so a wording
// drift between the entry and the runner surfaces as a load-time
// validation failure, not a mystery runtime skip.
type FaultMode string

const (
	// FaultModeEmbedderDown — the TEI embedding backend is unavailable.
	// SR-8: both query AND ingest paths report not_operational with
	// availability.ReasonEmbedderDown. In open mode, which includes every
	// legacy-only install and every entry this matrix runs, every query
	// mode refuses with that reason (SR-8 no-partial-degradation rule).
	// In a connector deployment browse and lexical are still served and
	// only semantic and hybrid refuse with it (SR-14.4,
	// core.ServedQueryModes).
	FaultModeEmbedderDown FaultMode = "embedder_down"

	// FaultModeChunkerDown — the llama-server chunker is unavailable.
	// SR-8: query path stays operational (D5: chunker gates ingest
	// only); ingest path reports not_operational with
	// availability.ReasonChunkerDown. A query issued during the
	// outage must SUCCEED.
	FaultModeChunkerDown FaultMode = "chunker_down"

	// FaultModeTailDown — the Slack ingest tail is disconnected (or
	// its gap-repair composite is incomplete). SR-8: query path stays
	// operational; ingest path reports not_operational with
	// availability.ReasonTailDown. A query issued during the outage
	// must SUCCEED.
	FaultModeTailDown FaultMode = "tail_down"

	// FaultModeUpgradeInProgress — a durable upgrade_state row is
	// present. SR-8 D5 gives this precedence over every other signal:
	// both paths report not_operational with the FormatUpgradeReason
	// output, and the Status.Upgrade sub-object is present. Every
	// query mode refuses with the upgrade reason.
	FaultModeUpgradeInProgress FaultMode = "upgrade_in_progress"
)

// AllFaultModes enumerates every FaultMode in a stable order. Used by
// the loader validator to build the "unknown mode" error message and
// by unit tests to iterate the full set without repeating literals.
var AllFaultModes = []FaultMode{
	FaultModeEmbedderDown,
	FaultModeChunkerDown,
	FaultModeTailDown,
	FaultModeUpgradeInProgress,
}

// faultModeReason maps each fault mode to the availability reason
// constant the runner asserts on the not_operational path(s) of the
// SR-8 status triple. For FaultModeUpgradeInProgress the constant is
// the reason PREFIX (availability.ReasonUpgradeInProgress) since
// FormatUpgradeReason may append an "X of Y" progress fragment; the
// runner substring-matches the reason so the prefix suffices.
var faultModeReason = map[FaultMode]string{
	FaultModeEmbedderDown:      availability.ReasonEmbedderDown,
	FaultModeChunkerDown:       availability.ReasonChunkerDown,
	FaultModeTailDown:          availability.ReasonTailDown,
	FaultModeUpgradeInProgress: availability.ReasonUpgradeInProgress,
}

// FaultModeReason returns the availability reason constant associated
// with mode. Returns ("", false) for an unknown mode. Exposed so unit
// tests and the runner can assert reason identity against the pinned
// availability constants without duplicating the mapping.
func FaultModeReason(mode FaultMode) (string, bool) {
	r, ok := faultModeReason[mode]
	return r, ok
}

// QueryPathStaysUp reports whether the SR-8 aggregator leaves the
// query path operational under this fault mode. Chunker-down and
// tail-down are ingest-only signals (D5); embedder-down and upgrade-
// in-progress take the query path down as well.
func (m FaultMode) QueryPathStaysUp() bool {
	switch m {
	case FaultModeChunkerDown, FaultModeTailDown:
		return true
	}
	return false
}

// ExpectedPathStatus is the per-path assertion the failure-matrix
// runner checks against a decoded availability.PathStatus. State is
// the wire spelling ("operational" | "not_operational"); Reason is
// the substring the decoded PathStatus.Reason must contain (empty
// when State == operational — no reason field is emitted).
type ExpectedPathStatus struct {
	State  string
	Reason string
}

// ExpectedStatusTriple pins the three status assertions the runner
// applies to every surface (CLI, MCP) once the fault is
// injected. UpgradePresent flips true only for
// FaultModeUpgradeInProgress; every other row leaves Status.Upgrade
// nil (JSON omitempty).
type ExpectedStatusTriple struct {
	Query          ExpectedPathStatus
	Ingest         ExpectedPathStatus
	UpgradePresent bool
}

// rawExpectedStatus is the on-disk shape of expected_status. Kept
// separate from ExpectedStatusTriple so the loaded QueryEntry can be
// inspected without the JSON tag surface leaking.
type rawExpectedStatus struct {
	Query          rawPathStatus `json:"query"`
	Ingest         rawPathStatus `json:"ingest"`
	UpgradePresent bool          `json:"upgrade_present,omitempty"`
}

type rawPathStatus struct {
	State  string `json:"state"`
	Reason string `json:"reason,omitempty"`
}

// validateFailureMatrixFields validates the four failure-matrix-only
// fields on rawEntry (Fault, ExpectedStatus, ExpectedQueryError) and
// returns the resolved values. Called from validateAndResolve when
// raw.Fault != "" — pre-existing entries are unaffected.
//
// Rules (fail loud at load, naming entry + field):
//
//   - Fault must be one of AllFaultModes.
//   - ExpectedStatus is REQUIRED when Fault is set (a fault-matrix
//     entry that does not pin the SR-8 triple would prove nothing).
//   - Query.State and Ingest.State must each be one of "operational"
//     or "not_operational" (StatusStateOperational / …NotOperational
//     in status_shapes.go).
//   - State=operational REQUIRES Reason to be empty; State=
//     not_operational REQUIRES Reason to be non-empty. Mirrors the
//     availability.PathStatus JSON contract (Reason omitempty).
//   - Each not_operational Reason must match availability's pinned
//     reason constant for the given Fault (substring OK for the
//     upgrade prefix), so a wording drift between the entry and the
//     production reason surface fails at load.
//   - UpgradePresent must be TRUE when Fault == FaultModeUpgradeInProgress
//     and FALSE otherwise (SR-8 D5: upgrade sub-object only appears
//     while an upgrade is running).
//   - Query path DOWN modes (embedder_down, upgrade_in_progress)
//     REQUIRE ExpectedQueryError non-empty AND the entry's
//     Expected.Ordering to be OrderingEmpty with no items — the
//     runner short-circuits to the refusal check.
//   - Query path UP modes (chunker_down, tail_down) FORBID
//     ExpectedQueryError. The entry's normal Expected (ordering +
//     items) describes the success case.
func validateFailureMatrixFields(name string, raw rawEntry, expected ExpectedResult) (FaultMode, *ExpectedStatusTriple, string, error) {
	mode := FaultMode(raw.Fault)
	if _, ok := faultModeReason[mode]; !ok {
		return "", nil, "", fmt.Errorf(
			"entry %q: fault: unknown fault mode %q (want one of %s)",
			name, raw.Fault, joinFaultModes(AllFaultModes))
	}
	if raw.ExpectedStatus == nil {
		return "", nil, "", fmt.Errorf(
			"entry %q: expected_status: required when fault is set "+
				"(SR-8 failure-matrix entries must pin the query/ingest triple)",
			name)
	}
	q, err := validateExpectedPath(name, "expected_status.query", raw.ExpectedStatus.Query)
	if err != nil {
		return "", nil, "", err
	}
	i, err := validateExpectedPath(name, "expected_status.ingest", raw.ExpectedStatus.Ingest)
	if err != nil {
		return "", nil, "", err
	}
	// Reason identity against the pinned availability constant. Substring
	// match so the upgrade-prefix case ("upgrade in progress" prefix of
	// FormatUpgradeReason output) passes even when the runner injects a
	// non-zero Total counter.
	pinnedReason := faultModeReason[mode]
	if q.State == StatusStateNotOperational && !strings.Contains(q.Reason, pinnedReason) {
		return "", nil, "", fmt.Errorf(
			"entry %q: expected_status.query.reason: %q does not contain the pinned "+
				"availability reason for fault=%s (%q) — a wording drift here "+
				"would silently pass a broken runner",
			name, q.Reason, mode, pinnedReason)
	}
	if i.State == StatusStateNotOperational && !strings.Contains(i.Reason, pinnedReason) {
		return "", nil, "", fmt.Errorf(
			"entry %q: expected_status.ingest.reason: %q does not contain the pinned "+
				"availability reason for fault=%s (%q)",
			name, i.Reason, mode, pinnedReason)
	}
	// Aggregator-shape rules (SR-8 D5) — the runner-side assertions are
	// only meaningful if the entry's expected triple matches the row's
	// documented shape.
	switch mode {
	case FaultModeEmbedderDown, FaultModeUpgradeInProgress:
		if q.State != StatusStateNotOperational {
			return "", nil, "", fmt.Errorf(
				"entry %q: expected_status.query.state: fault=%s takes the query path down "+
					"(SR-8 no-partial-degradation); got %q, want %q",
				name, mode, q.State, StatusStateNotOperational)
		}
		if i.State != StatusStateNotOperational {
			return "", nil, "", fmt.Errorf(
				"entry %q: expected_status.ingest.state: fault=%s takes the ingest path down; "+
					"got %q, want %q",
				name, mode, i.State, StatusStateNotOperational)
		}
	case FaultModeChunkerDown, FaultModeTailDown:
		if q.State != StatusStateOperational {
			return "", nil, "", fmt.Errorf(
				"entry %q: expected_status.query.state: fault=%s is an ingest-only signal "+
					"(SR-8 D5); got %q, want %q",
				name, mode, q.State, StatusStateOperational)
		}
		if i.State != StatusStateNotOperational {
			return "", nil, "", fmt.Errorf(
				"entry %q: expected_status.ingest.state: fault=%s takes the ingest path down; "+
					"got %q, want %q",
				name, mode, i.State, StatusStateNotOperational)
		}
	}
	wantUpgrade := mode == FaultModeUpgradeInProgress
	if raw.ExpectedStatus.UpgradePresent != wantUpgrade {
		return "", nil, "", fmt.Errorf(
			"entry %q: expected_status.upgrade_present: got %v, want %v "+
				"(SR-8 D5: upgrade sub-object present iff fault=%s)",
			name, raw.ExpectedStatus.UpgradePresent, wantUpgrade,
			FaultModeUpgradeInProgress)
	}

	// Query-behavior rules. Query-down modes require an expected error
	// substring AND ordering=empty (the runner short-circuits to the
	// refusal check); query-up modes forbid it (the entry's ordinary
	// expected describes the successful query).
	qErr := strings.TrimSpace(raw.ExpectedQueryError)
	if mode.QueryPathStaysUp() {
		if qErr != "" {
			return "", nil, "", fmt.Errorf(
				"entry %q: expected_query_error: forbidden when fault=%s "+
					"(query path stays operational; use the normal expected block "+
					"to describe the successful query)",
				name, mode)
		}
	} else {
		if qErr == "" {
			return "", nil, "", fmt.Errorf(
				"entry %q: expected_query_error: required when fault=%s "+
					"(query path is down; the runner asserts refusal with this reason)",
				name, mode)
		}
		if !strings.Contains(qErr, pinnedReason) {
			return "", nil, "", fmt.Errorf(
				"entry %q: expected_query_error: %q does not contain the pinned "+
					"availability reason for fault=%s (%q)",
				name, qErr, mode, pinnedReason)
		}
		if expected.Ordering != OrderingEmpty {
			return "", nil, "", fmt.Errorf(
				"entry %q: expected.ordering: must be %q when expected_query_error is set "+
					"(the runner short-circuits to the refusal check); got %q",
				name, OrderingEmpty, expected.Ordering)
		}
	}

	triple := &ExpectedStatusTriple{
		Query:          q,
		Ingest:         i,
		UpgradePresent: raw.ExpectedStatus.UpgradePresent,
	}
	return mode, triple, qErr, nil
}

func validateExpectedPath(entryName, fieldPath string, raw rawPathStatus) (ExpectedPathStatus, error) {
	switch raw.State {
	case StatusStateOperational, StatusStateNotOperational:
	default:
		return ExpectedPathStatus{}, fmt.Errorf(
			"entry %q: %s.state: unknown state %q (want %q or %q)",
			entryName, fieldPath, raw.State,
			StatusStateOperational, StatusStateNotOperational)
	}
	if raw.State == StatusStateOperational && strings.TrimSpace(raw.Reason) != "" {
		return ExpectedPathStatus{}, fmt.Errorf(
			"entry %q: %s.reason: must be empty when state=%q (got %q) — "+
				"availability.PathStatus.Reason is JSON omitempty on the operational path",
			entryName, fieldPath, StatusStateOperational, raw.Reason)
	}
	if raw.State == StatusStateNotOperational && strings.TrimSpace(raw.Reason) == "" {
		return ExpectedPathStatus{}, fmt.Errorf(
			"entry %q: %s.reason: required when state=%q (SR-8 pins a "+
				"non-empty operator-facing reason on every down path)",
			entryName, fieldPath, StatusStateNotOperational)
	}
	return ExpectedPathStatus{State: raw.State, Reason: raw.Reason}, nil
}

func joinFaultModes(modes []FaultMode) string {
	parts := make([]string, 0, len(modes))
	for _, m := range modes {
		parts = append(parts, string(m))
	}
	return strings.Join(parts, " | ")
}
