package core

// Query-refusal gate seam (SR-8, E14 t3.o7w.kh.r3.on).
//
// The core owns the single-point query-refusal decision so every mode
// — semantic, lexical, hybrid, and browse — refuses with byte-identical
// text when the query path is down. The gate sits in Query itself
// (query.go), BEFORE mode dispatch, so a caller that skips QueryPage
// (a one-shot CLI, an integration test) still inherits the refusal
// discipline in any process that opens the store (SR-4.2).
//
// # Why an interface, not a package import
//
// The availability package holds the status types and probe fan-out.
// Wiring core to that package directly would push the whole HTTP-and-
// SQL probe surface into a header the core imports transitively. The
// gate needs only ONE fact — refuse yes/no and the reason string — so
// this file names a two-method interface (AvailabilityChecker) and
// leaves the availability package free to satisfy it with whatever it
// wants (Probes.Status fan-out, a canned test provider, a future
// cached wrapper).
//
// # Provider absence
//
// A Query call without WithAvailability set has no gate — the caller
// (unit test, browse_filters_test.go, worker/chunk_worker_test.go)
// gets exactly the pre-gate behaviour. Production bindings and Task 2
// surface wiring ALWAYS pass the option, so end users always get the
// gate; test-only entry points keep their in-process short-path.

import (
	"context"
	"errors"
	"fmt"

	"github.com/gabemahoney/recall/internal/availability"
)

// StatusProvider is the full status-fan-out interface bindings depend
// on. availability.Probes satisfies it via its Status method. Kept
// alongside AvailabilityChecker so surface code can hold ONE
// dependency and get both the full Status object (for /status
// rendering) and the projected refusal decision (for the gate).
type StatusProvider interface {
	AvailabilityChecker
	Status(ctx context.Context) availability.Status
}

// Status returns the current SR-8 status by fanning out through the
// provider. Bindings (REST /status, MCP recall_status, CLI `recall
// status`) call this rather than availability.Probes.Status directly
// so the core stays the single import surface every binding shares
// (SR-7.2). The core does no work here beyond delegating; the fan-out
// discipline (concurrency, per-probe timeouts, aggregation) is owned
// by the availability package.
func Status(ctx context.Context, prov StatusProvider) availability.Status {
	if prov == nil {
		// A nil provider means the binding has not wired availability
		// yet. Report the safest defensible status: both paths down
		// with the database reason, because a status query with no
		// provider cannot make the "everything is up" claim.
		return availability.Status{
			Query:  availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonDatabaseUnavailable},
			Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonDatabaseUnavailable},
		}
	}
	return prov.Status(ctx)
}

// AvailabilityChecker is the narrow interface the query-refusal gate
// depends on. availability.Probes satisfies it via QueryRefusalReason.
// The interface takes ctx so a probe fan-out under the gate can be
// cancelled if the caller's context is already done — a cancelled
// caller gets a cheap refusal, not a stalled probe.
type AvailabilityChecker interface {
	// QueryRefusalReason returns (reason, true) when the query path is
	// down and every mode must refuse with reason as the operator-facing
	// text; (empty, false) when the query path is up and the caller may
	// proceed to mode dispatch. Implementations should be safe to call
	// concurrently and must not mutate shared state.
	QueryRefusalReason(ctx context.Context) (reason string, refuse bool)
}

// WithAvailability installs the availability provider for the query-
// refusal gate. When set, Query calls the checker BEFORE mode dispatch
// (query.go) and, when the checker returns refuse=true, returns
// *QueryRefusalError WITHOUT touching the store, the embedder, or any
// mode-specific pipeline. Unset preserves the pre-gate behaviour so
// existing unit tests that dial Query directly stay green.
func WithAvailability(a AvailabilityChecker) QueryOption {
	return func(c *queryConfig) { c.availability = a }
}

// QueryRefusalError is the typed error every mode returns when the
// query-refusal gate trips. Reason is the availability-provider's
// operator-facing string (from availability.ReasonXxx constants,
// possibly formatted with progress). Bindings unwrap this to surface
// the refusal shape appropriate to their protocol (REST → 503 with
// Reason as body; MCP → structured error; CLI → non-zero exit with
// Reason on stderr). All four modes return this exact error type with
// the exact same Reason for a given status snapshot — that identity is
// the SR-8 property.
type QueryRefusalError struct {
	Reason string
}

// Error renders the operator-facing string.
func (e *QueryRefusalError) Error() string {
	return fmt.Sprintf("recall: query unavailable: %s", e.Reason)
}

// ErrQueryRefused is the sentinel bindings check with errors.Is when
// they only need the shape, not the reason.
var ErrQueryRefused = errors.New("recall: query refused by availability gate")

// Unwrap so errors.Is(QueryRefusalError, ErrQueryRefused) succeeds.
func (e *QueryRefusalError) Unwrap() error { return ErrQueryRefused }

// checkAvailabilityGate is the single point of gate enforcement. When
// no checker is configured the gate is a no-op; otherwise it consults
// the checker and, on refusal, returns *QueryRefusalError with the
// verbatim reason string. Every mode (browse, lexical, semantic,
// hybrid) inherits the same call site inside Query so the "identical
// reason across modes" property holds by construction.
func checkAvailabilityGate(ctx context.Context, cfg queryConfig) error {
	if cfg.availability == nil {
		return nil
	}
	reason, refuse := cfg.availability.QueryRefusalReason(ctx)
	if !refuse {
		return nil
	}
	return &QueryRefusalError{Reason: reason}
}
