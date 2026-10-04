package availability

import (
	"context"
	"sync"
)

// Aggregate turns the five probe outcomes into a Status per the SR-8
// matrix, honouring D5 precedence when multiple signals are down.
//
// # SR-8 matrix (source of truth)
//
//	                          query state    ingest state    reason
//	upgrade in progress    →  not_op         not_op          "upgrade in progress: re-embedded X of Y"
//	database unavailable   →  not_op         not_op          ReasonDatabaseUnavailable
//	embedder down          →  not_op         not_op          ReasonEmbedderDown
//	chunker down           →  operational    not_op          ReasonChunkerDown
//	tail down or gap gap   →  operational    not_op          ReasonTailDown
//	all up                 →  operational    operational     (empty)
//
// # D5 precedence
//
// When more than one signal is down, precedence is:
//
//	upgrade > DB > embedder > (chunker, tail) for the ingest path
//
// Chunker and tail are independent ingest signals — the SRD does not
// order them relative to each other, so the aggregator applies a plan-
// level tiebreak: chunker wins because it is the deeper dependency
// (nothing chunk-shaped enters the store without it). Callers that need
// per-signal detail can inspect the raw ProbeResults themselves.
//
// Aggregate is pure: no I/O, no goroutines, no reads outside its
// arguments. That property is the whole point of separating aggregation
// from probing — the SR-8 matrix stays reviewable as a table.
func Aggregate(db, embedder, chunker, tail ProbeResult, upgrade UpgradeProbeResult) Status {
	// D5 precedence — upgrade > DB > embedder — is expressed as a
	// straight-line fall-through: the first winning condition returns.
	//
	// Upgrade is a POSITIVE-signal test: an in-progress flag means the
	// operator started a re-embed; that is the loudest reason we can
	// name and pre-empts every other down signal. A probe error on the
	// upgrade side is treated conservatively as "no upgrade" (the row
	// is unknown, not "yes we are upgrading") so a flaky read cannot
	// itself force the refusal path.
	if upgrade.Err == nil && upgrade.Row.InProgress {
		reason := FormatUpgradeReason(upgrade.Row.AsProgress())
		p := upgrade.Row.AsProgress()
		return Status{
			Query:   PathStatus{State: StateNotOperational, Reason: reason},
			Ingest:  PathStatus{State: StateNotOperational, Reason: reason},
			Upgrade: &p,
		}
	}
	if !db.Up {
		return Status{
			Query:  PathStatus{State: StateNotOperational, Reason: db.Reason},
			Ingest: PathStatus{State: StateNotOperational, Reason: db.Reason},
		}
	}
	if !embedder.Up {
		return Status{
			Query:  PathStatus{State: StateNotOperational, Reason: embedder.Reason},
			Ingest: PathStatus{State: StateNotOperational, Reason: embedder.Reason},
		}
	}
	// Query path is up. Ingest path has two independent dependencies —
	// chunker and tail. When BOTH are down the plan-level tiebreak
	// (chunker before tail) picks the reason.
	status := Status{
		Query:  PathStatus{State: StateOperational},
		Ingest: PathStatus{State: StateOperational},
	}
	switch {
	case !chunker.Up:
		status.Ingest = PathStatus{State: StateNotOperational, Reason: chunker.Reason}
	case !tail.Up:
		status.Ingest = PathStatus{State: StateNotOperational, Reason: tail.Reason}
	}
	return status
}

// QueryRefusalReason inspects a Status and reports whether the caller
// should refuse the query, along with the identical reason string every
// mode must return. Kept as a helper so bindings and the core gate
// agree on the wording (byte-identical refusals are the SR-8 property
// this file exists to preserve).
//
// Refuse is true when Status.Query.State == StateNotOperational.
// Reason mirrors Status.Query.Reason.
func QueryRefusalReason(s Status) (reason string, refuse bool) {
	if s.Query.State == StateNotOperational {
		return s.Query.Reason, true
	}
	return "", false
}

// IngestRefusalReason is the ingest-side sibling of QueryRefusalReason
// (E15 D4). Runs on the SAME shared Status the query gate reads and
// returns the SAME reason string every other surface renders when the
// window is open.
//
// # Scope of the ingest refusal
//
// The SR-8 aggregator marks the ingest path not-operational whenever
// ANY of {upgrade, DB, embedder, chunker, tail} signals down (embedder
// and DB gate the query path too; chunker and tail are ingest-only).
// The ingest REFUSAL gate is narrower: it fires when a write against
// the store would be unsafe or semantically wrong, not merely when
// downstream ingest workers can't drain. Concretely:
//
//   - Upgrade in progress → refuse. This is the E15 D4 target: an
//     annotate or a tail-dispatch write during the window could race
//     the atomic model flip and land on stale rows. The reason string
//     is the byte-identical FormatUpgradeReason output the query gate
//     surfaces.
//   - Otherwise → allow. A chunker-down or tail-down state is a
//     drain-side degradation (SR-8 still reports it via Status), but
//     annotate touches neither seam and Emit can safely enqueue items
//     whose downstream chunking / embedding will happen once the
//     dependency recovers. Refusing here would regress the existing
//     annotate-during-degradation contract.
//
// DB-unavailable is not gated here — the store call itself will fail
// with the driver's error, which surfaces to the operator with more
// specificity than the aggregator's synthetic reason.
func IngestRefusalReason(s Status) (reason string, refuse bool) {
	if s.Upgrade != nil && s.Upgrade.InProgress {
		return s.Ingest.Reason, true
	}
	return "", false
}

// Provider is the narrow interface every binding — CLI, MCP,
// and the core query-refusal gate — depends on. Probes satisfies it
// via Status; tests can substitute a canned status without touching
// the probe layer at all.
type Provider interface {
	Status(ctx context.Context) Status
}

// QueryGate is the even-narrower interface the core gate depends on.
// Any Provider satisfies it (see providerGate below); the split lets
// core avoid importing the Status struct at all — the gate needs only
// the refusal decision and reason string.
type QueryGate interface {
	QueryRefusalReason(ctx context.Context) (reason string, refuse bool)
}

// IngestGate is the ingest-side sibling of QueryGate (E15 D4). Ingest
// entry points depend on this narrow shape rather than the full Status
// so core stays free of the availability struct while inheriting the
// SAME shared aggregation the query gate reads. Probes satisfies it
// through Probes.IngestRefusalReason below.
type IngestGate interface {
	IngestRefusalReason(ctx context.Context) (reason string, refuse bool)
}

// Status fans the five probes out concurrently under a shared context,
// waits for all five, and applies Aggregate. When the Supervisor seam is
// wired, the supervisor block is read alongside them and attached to the
// result; it plays no part in aggregation.
//
// # Concurrency
//
// Each probe runs in its own goroutine so a slow dependency does not
// serialize behind the others; per-probe deadlines are already applied
// inside the probe methods themselves. A sync.WaitGroup rendezvous
// guarantees Status does not return until every probe result has been
// captured — no goroutine outlives the call (leak-safe under -race).
// These fan-out goroutines need no recover of their own: every dependency
// call runs in the probes' supervised goroutines, which recover a panic
// into a failed probe result (recoverProbe).
func (p Probes) Status(ctx context.Context) Status {
	return p.status(ctx, true)
}

// status is the fan-out behind Status and the refusal gates. The gates
// pass withSupervisor=false: they project only the query and ingest
// paths, so they skip the supervisor state read that every query and
// every ingest Emit would otherwise pay for.
func (p Probes) status(ctx context.Context, withSupervisor bool) Status {
	var (
		wg                sync.WaitGroup
		dbRes, embRes     ProbeResult
		chunkRes, tailRes ProbeResult
		upRes             UpgradeProbeResult
		supRes            *SupervisorStatus
	)

	wg.Add(5)
	go func() { defer wg.Done(); dbRes = p.ProbeDB(ctx) }()
	go func() { defer wg.Done(); embRes = p.ProbeEmbedder(ctx) }()
	go func() { defer wg.Done(); chunkRes = p.ProbeChunker(ctx) }()
	go func() { defer wg.Done(); tailRes = p.ProbeTail(ctx) }()
	go func() { defer wg.Done(); upRes = p.ProbeUpgrade(ctx) }()
	if withSupervisor && p.Supervisor != nil {
		wg.Add(1)
		go func() { defer wg.Done(); supRes = p.ProbeSupervisor(ctx) }()
	}
	wg.Wait()

	status := Aggregate(dbRes, embRes, chunkRes, tailRes, upRes)
	status.Supervisor = supRes
	return status
}

// QueryRefusalReason is Probes' QueryGate implementation. It runs the
// status fan-out (without the supervisor block, which no gate reads) and
// projects to the (reason, refuse) pair the core gate consumes.
func (p Probes) QueryRefusalReason(ctx context.Context) (string, bool) {
	return QueryRefusalReason(p.status(ctx, false))
}

// IngestRefusalReason is Probes' IngestGate implementation. Runs the
// same fan-out as QueryRefusalReason and projects to the ingest path
// (E15 D4 — SAME shared aggregation, different projection). Bindings
// pass Probes to BOTH the query and ingest gates so the two decisions
// come from a single Status snapshot per call.
func (p Probes) IngestRefusalReason(ctx context.Context) (string, bool) {
	return IngestRefusalReason(p.status(ctx, false))
}
