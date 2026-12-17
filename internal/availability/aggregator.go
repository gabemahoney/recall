package availability

import (
	"context"
	"sync"
	"time"

	"github.com/gabemahoney/recall/internal/ingest"
)

// Aggregate turns the probe outcomes and semantic-search choice into a Status,
// honouring signal precedence when multiple signals are down.
//
// # Availability matrix (source of truth)
//
//	                          query state    ingest state    reason                                      embedder-only
//	upgrade in progress    →  not_op         not_op          "upgrade in progress: re-embedded X of Y"   false
//	database unavailable   →  not_op         not_op          ReasonDatabaseUnavailable                   false
//	semantic search off    →  operational    source-dependent (sidecar signals ignored)                 false
//	embedder down          →  not_op         not_op          ReasonEmbedderDown                          true
//	chunker down           →  operational    not_op          ReasonChunkerDown                           false
//	no ingest source       →  operational    not_op          ReasonNoIngestSource                        false
//	all up                 →  operational    operational     (empty)                                     false
//
// The embedder-only column is Status.EmbedderOnlyOutage: true exactly
// when the embedder row decides, whatever the embedder's reason text
// (the plain ReasonEmbedderDown or its probe-timeout form), so neither
// the core gate nor status ever tells the outages apart by string. It
// is what lets a connector deployment keep serving browse and lexical
// (core.ServedQueryModes); open mode refuses every mode on
// every not_op query row alike.
//
// # Signal precedence
//
// When more than one signal is down, precedence is:
//
//	upgrade > DB > embedder (while on) > chunker (while on) > ingest source
//
// The chunker and the ingest source are both ingest-only signals; the
// chunker wins because it is the deeper dependency (nothing chunk-shaped
// enters the store without it). The ingest source holds the last slot,
// the one the legacy tail held. Callers that need per-signal detail can
// inspect the raw ProbeResults themselves. AggregateConnectors applies
// the connector rules on top, without displacing a reason set here.
//
// Aggregate is pure: no I/O, no goroutines, no reads outside its
// arguments. That property is the whole point of separating aggregation
// from probing — the matrix stays reviewable as a table.
//
// The optional semanticSearchOff argument defaults to false, preserving the
// on behavior of callers that supply only probe outcomes.
func Aggregate(db, embedder, chunker, ingestSource ProbeResult, upgrade UpgradeProbeResult, semanticSearchOff ...bool) Status {
	off := len(semanticSearchOff) > 0 && semanticSearchOff[0]
	status := Status{
		Query:  PathStatus{State: StateOperational},
		Ingest: PathStatus{State: StateOperational},
	}
	if off {
		status.SemanticSearch = &SemanticSearchStatus{State: SemanticSearchStateOff, Reason: ReasonSemanticSearchOff}
	}
	// Signal precedence — upgrade > DB > embedder — is expressed as a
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
		status.Query = PathStatus{State: StateNotOperational, Reason: reason}
		status.Ingest = status.Query
		status.Upgrade = &p
		return status
	}
	if !db.Up {
		status.Query = PathStatus{State: StateNotOperational, Reason: db.Reason}
		status.Ingest = status.Query
		return status
	}
	if !off && !embedder.Up {
		status.Query = PathStatus{State: StateNotOperational, Reason: embedder.Reason}
		status.Ingest = status.Query
		status.EmbedderOnlyOutage = true
		return status
	}
	// Query path is up. The ingest source gates only ingest; while on,
	// the chunker does too and its failure takes precedence.
	switch {
	case !off && !chunker.Up:
		status.Ingest = PathStatus{State: StateNotOperational, Reason: chunker.Reason}
	case !ingestSource.Up:
		status.Ingest = PathStatus{State: StateNotOperational, Reason: ingestSource.Reason}
	}
	return status
}

// catchUpProgressOf projects one snapshot using only structured probe outcomes.
// Ingest-only outages do not hide progress or change its counts.
func catchUpProgressOf(db, embedder ProbeResult, upgrade UpgradeProbeResult, catchUp CatchUpProbeResult, semanticSearchOff bool) *CatchUpProgress {
	snapshot := catchUp.Snapshot
	if catchUp.Err != nil || !snapshot.InProgress || snapshot.Remaining <= 0 ||
		semanticSearchOff || !db.Up || !embedder.Up || (upgrade.Err == nil && upgrade.Row.InProgress) {
		return nil
	}
	return &CatchUpProgress{
		InProgress: true,
		Done:       max(0, min(snapshot.Total-snapshot.Remaining, snapshot.Total)),
		Total:      snapshot.Total,
	}
}

// AggregateConnectors applies connector rules to a Status
// that Aggregate produced, and attaches the connector health block. It
// is pure, like Aggregate.
//
//   - The block holds one ConnectorStatus per record, in the records'
//     (name) order. No records (open mode, a config problem, or a
//     connector deployment with no enabled instance) leaves s unchanged.
//   - The existing conditions keep their reasons and precedence: when
//     the ingest path is already not operational, its reason stays.
//   - Otherwise the first enabled instance, by name, that meets a rule
//     makes the ingest path not operational. Within one instance the
//     rules apply in order: auth error (FormatConnectorAuthReason), all
//     configured Credentials failing (FormatConnectorAllCredentialsFailingReason),
//     then no successful cycle within ConnectorStaleAfter of r.Now,
//     none recorded included (FormatConnectorStaleReason). Backfilling
//     or degraded alone never does.
//   - A probe error leaves the block out and, unless an existing
//     condition already holds, reports the ingest path not operational
//     with ReasonConnectorHealthUnavailable.
//
// The query path is never touched.
func AggregateConnectors(s Status, r ConnectorProbeResult) Status {
	if r.Err != nil {
		if s.Ingest.State != StateNotOperational {
			s.Ingest = PathStatus{State: StateNotOperational, Reason: ReasonConnectorHealthUnavailable}
		}
		return s
	}
	if len(r.Records) == 0 {
		return s
	}
	block := make([]ConnectorStatus, 0, len(r.Records))
	reason := ""
	for _, rec := range r.Records {
		block = append(block, connectorStatusOf(rec))
		if reason == "" {
			reason = connectorIngestReason(rec, r.Now)
		}
	}
	s.Connectors = block
	if reason != "" && s.Ingest.State != StateNotOperational {
		s.Ingest = PathStatus{State: StateNotOperational, Reason: reason}
	}
	return s
}

// connectorStatusOf maps one record to its status entry. The line is
// shown only for a malformed_source state. The thread windows, the
// rescan window and period, Credentials, Tenant and Cutover Purge are shown
// whether or not health is recorded; core's status scoping keeps Credentials,
// Tenant and Cutover Purge admin-only.
func connectorStatusOf(rec ConnectorHealthRecord) ConnectorStatus {
	cs := ConnectorStatus{Name: rec.Name, TenantID: rec.TenantID}
	if rec.CutoverPurge != nil {
		purge := *rec.CutoverPurge
		if purge.Conversations != nil {
			count := *purge.Conversations
			purge.Conversations = &count
		}
		if purge.CompletedAt != nil {
			completed := purge.CompletedAt.UTC()
			purge.CompletedAt = &completed
		}
		cs.CutoverPurge = &purge
	}
	if rec.ThreadHorizon > 0 {
		cs.ThreadHorizon = rec.ThreadHorizon.String()
	}
	if rec.ThreadRereadWindow > 0 {
		cs.ThreadRereadWindow = rec.ThreadRereadWindow.String()
	}
	if rec.RescanWindow > 0 {
		cs.RescanWindow = rec.RescanWindow.String()
	}
	if rec.RescanPeriod > 0 {
		cs.RescanPeriod = rec.RescanPeriod.String()
	}
	if rec.Credentials != nil && len(*rec.Credentials) > 0 {
		cs.Credentials = append([]ConnectorCredentialStatus(nil), *rec.Credentials...)
		count, failing := len(cs.Credentials), 0
		for i := range cs.Credentials {
			cs.Credentials[i].RequestCounts = append([]ConnectorRequestCount{}, cs.Credentials[i].RequestCounts...)
			if ingest.CredentialState(cs.Credentials[i].State).Failing() {
				failing++
			}
		}
		cs.CredentialCount, cs.CredentialsFailing = &count, &failing
	}
	if !rec.Recorded {
		return cs
	}
	cs.State = rec.State
	cs.RateLimited = rec.RateLimited
	if rec.State == connectorStateMalformedSource && rec.Line > 0 {
		cs.Line = rec.Line
	}
	if !rec.LastSuccessfulCycleAt.IsZero() {
		t := rec.LastSuccessfulCycleAt.UTC()
		cs.LastSuccessfulCycleAt = &t
	}
	return cs
}

// connectorStateMalformedSource is the malformed_source error class
// (ingest.ClassMalformedSource), the one state that shows a line.
const connectorStateMalformedSource = "malformed_source"

// connectorIngestReason returns the ingest reason one enabled instance
// forces, or "" when it forces none. It checks recorded auth first, then
// the configured Credential reports, then staleness. The Credential rule
// requires at least one Failing state and only Failing or duplicate peers;
// missing reports and other states block it, regardless of the last success.
// These records precede audience scoping; the reason names only the instance
// and its recorded state, never private Credential details.
func connectorIngestReason(rec ConnectorHealthRecord, now time.Time) string {
	if rec.Recorded && rec.State == ConnectorStateAuth {
		return FormatConnectorAuthReason(rec.Name)
	}
	if rec.Credentials != nil {
		allFailing := false
		for _, credential := range *rec.Credentials {
			state := ingest.CredentialState(credential.State)
			if state.Failing() {
				allFailing = true
			} else if state != ingest.CredentialStateDuplicate {
				allFailing = false
				break
			}
		}
		if allFailing {
			return FormatConnectorAllCredentialsFailingReason(rec.Name, rec.State)
		}
	}
	if !rec.Recorded || rec.LastSuccessfulCycleAt.IsZero() || now.Sub(rec.LastSuccessfulCycleAt) > ConnectorStaleAfter {
		state := ""
		if rec.Recorded {
			state = rec.State
		}
		return FormatConnectorStaleReason(rec.Name, state)
	}
	return ""
}

// QueryRefusalReason inspects a Status and reports whether the query
// path is down, along with the identical reason string every refusing
// mode must return. Kept as a helper so bindings and the core gate
// agree on the wording (byte-identical refusals are the property
// this file exists to preserve). Which modes refuse is core's
// served-modes rule (core.ServedQueryModes), fed by QueryVerdictOf.
//
// Refuse is true when Status.Query.State == StateNotOperational.
// Reason mirrors Status.Query.Reason.
func QueryRefusalReason(s Status) (reason string, refuse bool) {
	v := QueryVerdictOf(s)
	return v.Reason, v.Refuse
}

// QueryVerdict is the query path's availability as the core query gate
// reads it: QueryRefusalReason's (reason, refuse) pair plus the
// structured embedder-only fact and explicit semantic-off choice the
// served-modes rule needs. It is one projection of one Status, so the
// gate decides from a single snapshot.
type QueryVerdict struct {
	// Reason is the query path's reason when it is down, verbatim
	// (Status.Query.Reason); empty otherwise.
	Reason string

	// Refuse is true when the query path is not operational.
	Refuse bool

	// EmbedderOnlyOutage is true when the query path is down because of
	// the embedder alone: the database is up and no upgrade is in
	// progress. Always false when Refuse is false.
	EmbedderOnlyOutage bool

	// SemanticSearchOff is an explicit choice, independent of Refuse and
	// EmbedderOnlyOutage. An operational off path serves browse and lexical.
	SemanticSearchOff bool
}

// QueryVerdictOf projects a Status to the query gate's QueryVerdict. It
// is pure, like Aggregate.
func QueryVerdictOf(s Status) QueryVerdict {
	v := QueryVerdict{SemanticSearchOff: s.SemanticSearch != nil && s.SemanticSearch.State == SemanticSearchStateOff}
	if s.Query.State == StateNotOperational {
		v.Reason = s.Query.Reason
		v.Refuse = true
		v.EmbedderOnlyOutage = s.EmbedderOnlyOutage
	}
	return v
}

// IngestRefusalReason is the ingest-side sibling of QueryRefusalReason.
// Runs on the SAME shared Status the query gate reads and
// returns the SAME reason string every other surface renders when the
// window is open.
//
// # Scope of the ingest refusal
//
// The aggregator marks the ingest path not-operational whenever
// ANY of {upgrade, DB, embedder, chunker, ingest source} signals down
// (embedder and DB gate the query path too; the chunker and the ingest
// source are ingest-only; both sidecars are ignored while off), and in a connector deployment when a
// connector rule applies. The ingest REFUSAL gate is narrower: it fires
// when a write against the store would be unsafe or semantically wrong,
// not merely when downstream ingest workers can't drain. Concretely:
//
//   - Upgrade in progress → refuse. An
//     annotate or a connector write during the window could race
//     the atomic model flip and land on stale rows. The reason string
//     is the byte-identical FormatUpgradeReason output the query gate
//     surfaces.
//   - Otherwise → allow. A chunker-down state is a drain-side
//     degradation (reported via Status), but annotate
//     does not touch the chunker and Emit can safely enqueue items
//     whose downstream chunking / embedding will happen once the
//     dependency recovers. Refusing here would break the
//     annotate-during-degradation contract. No ingest source is not
//     a write hazard either: annotate needs none.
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
// and the core query-refusal gate — depends on. *Probes satisfies it
// via Status; tests can substitute a canned status without touching
// the probe layer at all.
type Provider interface {
	Status(ctx context.Context) Status
}

// QueryGate is a narrow (reason, refuse) view of the query path,
// satisfied by (*Probes).QueryRefusalReason. The core query gate no longer
// depends on it — it consumes core.AvailabilityChecker (QueryVerdict,
// projected via QueryVerdictOf) so the served-modes rule also sees the
// embedder-only outage; QueryGate is kept for existing callers and tests.
type QueryGate interface {
	QueryRefusalReason(ctx context.Context) (reason string, refuse bool)
}

// IngestGate is the ingest-side sibling of QueryGate. Ingest
// entry points depend on this narrow shape rather than the full Status
// so core stays free of the availability struct while inheriting the
// SAME shared aggregation the query gate reads. *Probes satisfies it
// through Probes.IngestRefusalReason below.
type IngestGate interface {
	IngestRefusalReason(ctx context.Context) (reason string, refuse bool)
}

// Status fans the enabled I/O probes out concurrently under a shared
// context, waits for them, reads the ingest-source signal (no I/O)
// and applies Aggregate. When the Supervisor seam is wired, the
// supervisor block is read alongside them and attached to the result;
// it plays no part in aggregation. When the Connectors seam is
// wired (a connector deployment), the connector health is read alongside
// them too and AggregateConnectors applies connector rules.
// CatchUp reads and projects semantic Catch-Up progress alongside these probes,
// without affecting either path's state or reason.
// While semantic search is off, neither sidecar nor Catch-Up is probed.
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
func (p *Probes) Status(ctx context.Context) Status {
	return p.status(ctx, true)
}

// status is the fan-out behind Status and the refusal gates. The gates
// pass full=false: their decisions read only the query path and the
// upgrade record, so they skip the Catch-Up read, supervisor state read and the
// connector health read that every query and every ingest Emit would
// otherwise pay for. None can change a gate's decision: Catch-Up and the
// supervisor block never change path state, and the connector
// rules only ever mark the ingest path not operational, which the
// ingest refusal gate does not act on (IngestRefusalReason refuses only
// during an upgrade).
func (p *Probes) status(ctx context.Context, full bool) Status {
	var (
		wg                      sync.WaitGroup
		dbRes, embRes, chunkRes ProbeResult
		upRes                   UpgradeProbeResult
		catchUpRes              CatchUpProbeResult
		supRes                  *SupervisorStatus
		connRes                 ConnectorProbeResult
	)

	wg.Add(2)
	go func() { defer wg.Done(); dbRes = p.ProbeDB(ctx) }()
	go func() { defer wg.Done(); upRes = p.ProbeUpgrade(ctx) }()
	if !p.SemanticSearchOff {
		wg.Add(2)
		go func() { defer wg.Done(); embRes = p.ProbeEmbedder(ctx) }()
		go func() { defer wg.Done(); chunkRes = p.ProbeChunker(ctx) }()
	}
	if full && p.Supervisor != nil {
		wg.Add(1)
		go func() { defer wg.Done(); supRes = p.ProbeSupervisor(ctx) }()
	}
	if full && p.Connectors != nil {
		wg.Add(1)
		go func() { defer wg.Done(); connRes = p.ProbeConnectors(ctx) }()
	}
	if full && !p.SemanticSearchOff && p.CatchUp != nil {
		wg.Add(1)
		go func() { defer wg.Done(); catchUpRes = p.ProbeCatchUp(ctx) }()
	}
	wg.Wait()

	status := Aggregate(dbRes, embRes, chunkRes, p.ProbeIngestSource(), upRes, p.SemanticSearchOff)
	status.CatchUp = catchUpProgressOf(dbRes, embRes, upRes, catchUpRes, p.SemanticSearchOff)
	status.Supervisor = supRes
	return AggregateConnectors(status, connRes)
}

// QueryRefusalReason is Probes' QueryGate implementation. It runs the
// status fan-out (without status-only reads) and
// projects to the (reason, refuse) pair. The core query gate reads
// QueryVerdict instead; this projection is kept for existing callers
// and tests.
func (p *Probes) QueryRefusalReason(ctx context.Context) (string, bool) {
	return QueryRefusalReason(p.status(ctx, false))
}

// QueryVerdict is Probes' implementation of the core query gate's
// checker (core.AvailabilityChecker): the same fan-out as
// QueryRefusalReason, projected to the QueryVerdict the served-modes
// rule reads, so the refusal decision, its reason, the embedder-only
// fact and the semantic-off choice all come from one Status snapshot per call.
func (p *Probes) QueryVerdict(ctx context.Context) QueryVerdict {
	return QueryVerdictOf(p.status(ctx, false))
}

// IngestRefusalReason is Probes' IngestGate implementation. Runs the
// same fan-out as QueryRefusalReason and projects to the ingest path
// (SAME shared aggregation, different projection). Bindings
// pass *Probes to BOTH the query and ingest gates so the two decisions
// come from a single Status snapshot per call.
func (p *Probes) IngestRefusalReason(ctx context.Context) (string, bool) {
	return IngestRefusalReason(p.status(ctx, false))
}
