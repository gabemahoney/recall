package core

// Query-refusal gate seam.
//
// The core owns the single-point query-refusal decision so every mode
// that refuses — semantic, lexical, hybrid or browse — refuses with
// byte-identical text when the query path is down. Which modes refuse
// is the one served-modes rule (served_modes.go, ServedQueryModes): in
// open mode all four refuse together; in a connector deployment (enforced or disabled) an
// embedder-only outage still serves browse and lexical and refuses
// semantic and hybrid. Explicitly turning semantic search off also refuses
// those two modes in every deployment. The gate sits in Query (query.go),
// before mode dispatch, so a caller that skips QueryPage
// (a one-shot CLI, an integration test) still inherits the refusal
// discipline in any process that opens the store.
//
// # Why an interface, not a package import
//
// The availability package holds the status types and probe fan-out.
// Wiring core to the probes directly would push the whole HTTP-and-
// SQL probe surface into a header the core imports transitively. The
// gate needs only one projection — the refusal, reason, embedder-only fact
// and semantic-off choice (availability.QueryVerdict) — so this file
// names a one-method interface (AvailabilityChecker) and leaves the
// availability package free to satisfy it with whatever it wants
// (Probes fan-out, a canned test provider, a future cached wrapper).
//
// # Provider absence
//
// A Query call without WithAvailability set has no gate — the caller
// (unit test, browse_filters_test.go, worker/chunk_worker_test.go)
// gets exactly the pre-gate behaviour. Production surface bindings
// ALWAYS pass the option, so end users always get the
// gate; test-only entry points keep their in-process short-path.

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/gabemahoney/recall/internal/availability"
)

// StatusProvider is the full status-fan-out interface bindings depend
// on. *availability.Probes satisfies it via its Status method. Kept
// alongside AvailabilityChecker so surface code can hold ONE
// dependency and get both the full Status object (for /status
// rendering), the projected query refusal decision (for the gate),
// AND the ingest-side sibling projection (see IngestChecker). Both surfaces (MCP,
// CLI standalone)
// hold a StatusProvider and thread the same instance into every
// refusal gate the core exposes.
type StatusProvider interface {
	AvailabilityChecker
	IngestChecker
	Status(ctx context.Context) availability.Status
}

// Status returns the current status by fanning out through the
// provider, scoped to aud. Bindings (MCP recall_status,
// CLI `recall status`) call this rather than availability.Probes.Status
// directly so the core stays the single import surface every binding
// shares. The fan-out discipline (concurrency, per-probe
// timeouts, aggregation) is owned by the availability package; this
// function owns the scoping, in one place, for every audience:
//
//   - every caller: the path states and reasons, the served-modes
//     element while semantic search is off or a connector deployment is
//     degraded, the semantic-off block, the supervisor block,
//     the mode, its warnings and any config problem (including
//     "visibility config missing"), the admin-secret state, per-instance
//     connector health (which carries no conversation identity) and the
//     upgrade and Catch-Up in-progress flags when present;
//   - open mode: the provider's status, with served modes while off and
//     no connector Credentials, Tenant IDs or Cutover Purge;
//   - admin: a caller block (admin), every included conversation's row
//     with lag, the upgrade and Catch-Up done and total counts, and each connector
//     instance's configured Credentials and their per-method request counts,
//     Tenant ID, Cutover Purge and the poster IDs behind its DM-list warning;
//   - accepted: a caller block with its poster ID, current name and
//     visible-conversation count (the number of rows shown, with the
//     fixed warning at zero), and the rows of its visible set;
//   - disabled mode, non-admin: every row, with the accepted columns, and
//     a caller block with the identity result enforced mode would give;
//   - refused or undeclared, outside disabled mode: a caller block
//     (missing, or not_recognized for every other declaration) and
//     nothing more.
//
// Independently of all of the above, the Topic block (availability.Status.Topics,
// status_topics.go) follows the Topic caller classification: an accepted
// owner's own figures (beside caller not_recognized when visibility.yaml is
// missing), admin's totals (under a config error too), with reembed_phase
// progress only during the Topic re-embed phase, and nothing in open mode
// or for a refused or undeclared caller. Owners never receive phase progress.
// A read that fails, times out or panics omits the whole block. See
// docs/architecture/topics.md for its presence and counting rules.
//
// Every audience but admin goes through withholdAdminOnly. Open mode keeps
// its existing progress fields; other non-admin audiences receive no upgrade
// or Catch-Up count in any field or reason. Lag and the
// snapshot age are measured on the deployment's clock (Deployment.Clock).
//
// Every caller of a connector deployment also gets the served-modes
// element (availability.Status.QueryModesServed) while the deployment is
// degraded: the query path down because of the embedder alone. It comes
// from the same rule as the query gate (ServedQueryModes) and is absent
// otherwise while on. An operational off path shows browse and lexical in
// every deployment, including open mode and a zero audience.
//
// Status always answers: it never errors and never refuses.
// The zero StatusAudience has no deployment; it is never read as open, and
// gets the provider's status with every admin-only field withheld and
// served modes set while off. The provider's unserialized embedder-only fact
// (availability.Status.EmbedderOnlyOutage) is consumed here and returned
// cleared for every audience, so the status equals its JSON round trip.
func Status(ctx context.Context, prov StatusProvider, aud StatusAudience) availability.Status {
	var st availability.Status
	if prov == nil {
		// A nil provider means the binding has not wired availability
		// yet. Report the safest defensible status: both paths down
		// with the database reason, because a status query with no
		// provider cannot make the "everything is up" claim.
		st = availability.Status{
			Query:  availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonDatabaseUnavailable},
			Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonDatabaseUnavailable},
		}
	} else {
		st = prov.Status(ctx)
	}
	out := aud.scope(st)
	out.EmbedderOnlyOutage = false
	return out
}

// scope applies the audience's view to the provider's status st (see
// Status). st is a value and every block it changes is replaced, never
// written through, so the provider's status is never mutated.
func (aud StatusAudience) scope(st availability.Status) availability.Status {
	d := aud.deployment
	if d == nil {
		if st.SemanticSearch != nil {
			st.QueryModesServed = statusQueryModesServed(DeploymentOpen, st)
		}
		return withholdAdminOnly(st, false)
	}
	// Every caller, including open mode: derive the modes before either
	// audience return. Admin-only withholding preserves both off elements.
	st.QueryModesServed = statusQueryModesServed(d.Kind, st)
	if aud.caller.kind == audienceOpen {
		return withholdAdminOnly(st, true)
	}
	st.Mode = d.Mode()
	st.ModeWarnings = d.StatusModeWarnings()
	st.ConfigProblem = d.StatusConfigProblem()
	st.AdminSecret = d.StatusAdminSecret()
	now := d.now()
	if len(aud.rows) > 0 {
		st.Conversations = make([]availability.ConversationStatus, len(aud.rows))
		for i, r := range aud.rows {
			st.Conversations[i] = statusConversation(r, now)
		}
	}
	st.Caller = aud.caller.statusCaller(len(st.Conversations))
	// The Topic block, for the audiences the Topic classification serves,
	// beside the caller block and outside withholdAdminOnly, which never
	// touches it.
	st.Topics = aud.topics
	if aud.caller.kind == audienceAdmin {
		return st
	}
	return withholdAdminOnly(st, false)
}

// withholdAdminOnly is the one admin-only field selection: it
// removes from st every field reserved for admin, for every audience but
// admin. Open mode keeps its historical fields; connector Credentials and
// Tenant IDs and Cutover Purge are withheld in every non-admin mode.
//
//   - the upgrade block keeps in_progress and withholds done and total
//     (availability.UpgradeProgress.CountsWithheld: the keys are absent);
//   - the Catch-Up block keeps in_progress and withholds done and total,
//     with no numeric counts retained in process;
//   - a path reason derived from the upgrade falls back to the bare
//     availability.ReasonUpgradeInProgress (withholdUpgradeReason);
//   - each conversation row loses its lag;
//   - each connector instance loses its whole Credentials list
//     (availability.ConnectorStatus.Credentials: the key is
//     absent), including identities, notes and request counts. Its two
//     Credential counts, state, rate-limited flag and thread windows stay;
//   - each connector instance loses its Tenant ID (the key is absent),
//     independently of whether it has Credentials or recorded health;
//   - each connector instance loses its whole Cutover Purge block, including
//     its state, refusal note, count and completion time;
//   - each connector instance's DM-list warning loses its poster IDs
//     (availability.ConnectorDMListWarning.PosterIDs: the key is
//     absent). The warning and its bot count stay.
//
// Every other field is returned as is. The progress blocks and the
// connector block are replaced rather than written through, and the
// rows st carries were built for this call.
func withholdAdminOnly(st availability.Status, openMode bool) availability.Status {
	if len(st.Connectors) > 0 {
		conns := make([]availability.ConnectorStatus, len(st.Connectors))
		copy(conns, st.Connectors)
		for i := range conns {
			conns[i].Credentials = nil
			conns[i].TenantID = ""
			conns[i].CutoverPurge = nil
			if w := conns[i].DMListWarning; w != nil && !openMode {
				conns[i].DMListWarning = &availability.ConnectorDMListWarning{BotCount: w.BotCount}
			}
		}
		st.Connectors = conns
	}
	if openMode {
		return st
	}
	if st.CatchUp != nil {
		st.CatchUp = &availability.CatchUpProgress{InProgress: st.CatchUp.InProgress, CountsWithheld: true}
	}
	if st.Upgrade != nil {
		st.Upgrade = &availability.UpgradeProgress{InProgress: st.Upgrade.InProgress, CountsWithheld: true}
	}
	st.Query.Reason = withholdUpgradeReason(st.Query.Reason)
	st.Ingest.Reason = withholdUpgradeReason(st.Ingest.Reason)
	for i := range st.Conversations {
		st.Conversations[i].Lag = nil
	}
	return st
}

// withholdUpgradeReason maps an upgrade-derived reason to the bare
// availability.ReasonUpgradeInProgress and returns any other reason
// unchanged. Every upgrade reason starts with that prefix
// (availability.FormatUpgradeReason is their one producer), and anything
// after it is the progress fragment.
func withholdUpgradeReason(reason string) string {
	if strings.HasPrefix(reason, availability.ReasonUpgradeInProgress) {
		return availability.ReasonUpgradeInProgress
	}
	return reason
}

// AvailabilityChecker is the narrow interface the query-refusal gate
// depends on. *availability.Probes satisfies it via QueryVerdict. The
// interface takes ctx so a probe fan-out under the gate can be
// cancelled if the caller's context is already done — a cancelled
// caller gets a cheap refusal, not a stalled probe.
type AvailabilityChecker interface {
	// QueryVerdict returns the query path's availability from one status
	// snapshot: Refuse true with Reason as the operator-facing text when
	// the query path is down, plus whether the embedder alone is the
	// outage (EmbedderOnlyOutage) and the explicit SemanticSearchOff choice.
	// An operational off path still restricts modes. Which modes
	// a query path serves is ServedQueryModes' decision, not
	// the checker's. Implementations should be safe to call concurrently
	// and must not mutate shared state.
	QueryVerdict(ctx context.Context) availability.QueryVerdict
}

// WithAvailability installs the availability provider for the query-
// refusal gate. When set, Query calls the checker BEFORE mode dispatch
// (query.go). When off or down, if the served-modes rule (ServedQueryModes)
// does not serve the query's effective mode, it
// returns *QueryRefusalError WITHOUT touching the store, the embedder,
// or any mode-specific pipeline. Unset preserves the pre-gate behaviour
// so existing unit tests that dial Query directly stay green.
func WithAvailability(a AvailabilityChecker) QueryOption {
	return func(c *queryConfig) { c.availability = a }
}

// WithDeploymentKind tells the query-refusal gate the kind of deployment
// the query runs in, as the surface resolved it (serve once at start,
// the one-shot CLI on every invocation). The gate passes it to the
// served-modes rule (ServedQueryModes): in a connector deployment
// (DeploymentConnector, enforced or disabled alike) an embedder-only
// outage still serves browse and lexical. Without this option, or with
// any other kind, the query is treated as open: every mode refuses
// together while the query path is down. The kind is never inferred from
// the visibility decision, a deployment option or a nil value. It only
// shapes the availability gate; the caller gate (access.go) is
// unaffected, and it survives withoutAccessGate.
func WithDeploymentKind(k DeploymentKind) QueryOption {
	return func(c *queryConfig) { c.deploymentKind = k }
}

// QueryRefusalError is the typed error every refused mode returns when
// the query-refusal gate trips. Reason is the availability-provider's
// operator-facing string (from availability.ReasonXxx constants,
// possibly formatted with progress). Bindings unwrap this to surface
// the refusal shape appropriate to their protocol (MCP → structured
// error; CLI → non-zero exit with Reason on stderr). Every refused mode
// returns this exact error type with the exact same Reason for a given
// status snapshot — that identity keeps refusal text consistent with status.
type QueryRefusalError struct {
	Reason string
	// RequestID is the request-id, ADJACENT metadata stamped by
	// QueryPage after checkAvailabilityGate constructs the error — it is
	// NEVER part of the reason string and is EXCLUDED from Error(), so the
	// byte-identical refusal-reason invariant (Reason and Error() output
	// stay identical across modes for a given status snapshot) is
	// untouched. Holds the chain's id: the freshly minted id on a refused
	// fresh query, the decoded cursor id on a refused continuation, and
	// the empty string for a refused continuation of a pre-feature cursor.
	RequestID string
}

// Error renders the operator-facing string. RequestID is deliberately
// excluded — it is adjacent metadata, not part of the refusal reason.
func (e *QueryRefusalError) Error() string {
	return fmt.Sprintf("recall: query unavailable: %s", e.Reason)
}

// ErrQueryRefused is the sentinel bindings check with errors.Is when
// they only need the shape, not the reason.
var ErrQueryRefused = errors.New("recall: query refused by availability gate")

// Unwrap so errors.Is(QueryRefusalError, ErrQueryRefused) succeeds.
func (e *QueryRefusalError) Unwrap() error { return ErrQueryRefused }

// IngestChecker is the ingest-side sibling of AvailabilityChecker
// Every ingest entry point — core.IngestSink (Emit and the
// connector message path) and core.Annotate (CLI, MCP) — consults
// this ONE shape before touching the store, so a down ingest path
// refuses ALL entry points with byte-identical text. The reason
// string is the SAME string the aggregator produces for the
// ingest path (see availability.IngestRefusalReason), which is the
// SAME family of strings the query gate uses when the failure is
// shared (upgrade-in-progress in particular is byte-identical across
// both surfaces).
type IngestChecker interface {
	// IngestRefusalReason returns (reason, true) when the ingest path
	// is down and every ingest entry point must refuse with reason as
	// the operator-facing text; (empty, false) when the ingest path is
	// up and the caller may proceed to the store.
	IngestRefusalReason(ctx context.Context) (reason string, refuse bool)
}

// IngestRefusalError is the typed error every ingest entry point
// returns when the ingest-side gate trips. Reason mirrors
// QueryRefusalError.Reason so a downstream surface (CLI stderr, MCP
// structured error) renders identical text whether the
// caller hit the query gate or the ingest gate. Callers unwrap this
// via errors.As or errors.Is against ErrIngestRefused.
type IngestRefusalError struct {
	Reason string
}

// Error renders the operator-facing string.
func (e *IngestRefusalError) Error() string {
	return fmt.Sprintf("recall: ingest unavailable: %s", e.Reason)
}

// ErrIngestRefused is the sentinel bindings check with errors.Is
// when they only need the shape, not the reason. Symmetric to
// ErrQueryRefused.
var ErrIngestRefused = errors.New("recall: ingest refused by availability gate")

// Unwrap so errors.Is(IngestRefusalError, ErrIngestRefused) succeeds.
func (e *IngestRefusalError) Unwrap() error { return ErrIngestRefused }

// checkIngestGate is the single point of ingest-gate enforcement.
// Symmetric to checkAvailabilityGate: a nil checker is a no-op (test
// entry points, unit tests that construct an IngestSink or call
// Annotate directly); a refuse=true return becomes
// *IngestRefusalError with the verbatim reason string. Every ingest
// entry point (IngestSink.Emit, Annotate) calls this at the top of
// its body so the "identical reason across entry points" property
// holds by construction.
func checkIngestGate(ctx context.Context, c IngestChecker) error {
	return checkCallerIngestGate(ctx, c, false)
}

// checkCallerIngestGate is checkIngestGate for annotate, the one ingest
// entry point a caller reaches: when withhold is set (the caller's
// audience may not see the upgrade counts) an upgrade reason is
// the bare availability.ReasonUpgradeInProgress. Every other reason, and
// every reason when withhold is unset, is verbatim.
func checkCallerIngestGate(ctx context.Context, c IngestChecker, withhold bool) error {
	if c == nil {
		return nil
	}
	reason, refuse := c.IngestRefusalReason(ctx)
	if !refuse {
		return nil
	}
	if withhold {
		reason = withholdUpgradeReason(reason)
	}
	return &IngestRefusalError{Reason: reason}
}

// checkAvailabilityGate is the single point of gate enforcement. When
// no checker is configured the gate is a no-op; otherwise it consults
// the checker once. With the query path up and semantic search on every
// request proceeds. Otherwise, it proceeds only when the served-modes rule
// (ServedQueryModes, for the WithDeploymentKind kind) serves its
// effective mode: the mode dispatch would run (QueryRequest.resolveMode:
// empty text is browse whatever Mode says, text with no Mode is
// semantic, a continuation carries its cursor's frozen mode). An unknown
// Mode has no effective mode and is refused, in every deployment kind,
// keeping the gate-before-validation order. A refusal is
// *QueryRefusalError with the verbatim reason string, except that when
// withhold is set (the caller's audience may not see the upgrade counts)
// an upgrade reason is the bare
// availability.ReasonUpgradeInProgress. Every mode (browse, lexical,
// semantic, hybrid) inherits the same call site inside Query so the
// "identical reason across refused modes" property holds by
// construction.
func checkAvailabilityGate(ctx context.Context, cfg queryConfig, req QueryRequest, withhold bool) error {
	if cfg.availability == nil {
		return nil
	}
	v := cfg.availability.QueryVerdict(ctx)
	if !v.Refuse && !v.SemanticSearchOff {
		return nil
	}
	if mode, err := req.resolveMode(); err == nil && slices.Contains(ServedQueryModes(cfg.deploymentKind, v), mode) {
		return nil
	}
	reason := v.Reason
	if !v.Refuse && v.SemanticSearchOff {
		reason = availability.ReasonSemanticSearchOff
	}
	if withhold {
		reason = withholdUpgradeReason(reason)
	}
	return &QueryRefusalError{Reason: reason}
}
