package core

// Browse-mode query entry point (SR-5.1 + SR-7.1). This function is
// THE query call every later mode extends — E2/E3/E4 (text), E6
// (recency), and beyond receive the same (Filter, k) shape and return
// the same []coretype.Envelope. Reshaping happens by adding fields to
// Envelope, not by adding a parallel entry point.
//
// # Discipline
//
//   - Browse touches ONLY the store (SR-9). No pending-work queue
//     read, no backend call, no FTS query. If the underlying store's
//     ListItems method is what materializes items, that is the only
//     persistence layer this function touches.
//   - Ordering: newest-first by document timestamp with a stable
//     item-ID tiebreak (SR-5.4 — deterministic even before E5's
//     pagination exists so that Epic never has to re-sort the world).
//     Documented direction: `ORDER BY timestamp DESC, id DESC`. For
//     two items with equal timestamps, the higher (later-inserted) ID
//     sorts first. Tests pin this direction.
//   - k semantics: default 25; k>MaxK (1000) rejected with a validation error;
//     empty candidate sets return an empty (non-nil) slice; smaller
//     candidate sets return all matches without padding.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
)

const (
	// DefaultK is the browse cap when the caller does not specify k.
	DefaultK = 25
	// MaxK is the hard upper bound (SR-5.1: k > MaxK is rejected; the
	// bound was raised 50 -> 1000 under b.h7s as a sanity ceiling, since
	// max_total governs the real cost budget).
	MaxK = 1000
)

// QueryRequest is the (Filter, k) shape every later mode extends. K==0
// means "use DefaultK"; explicit K must be in (0, MaxK].
//
// Text and Mode are the E2 additions. Text is the optional query payload
// — empty or whitespace-only text is normalized to "no text payload" and
// the request takes the browse path regardless of Mode (SR-5.1 degenerate
// framing). Mode is the retrieval-mode discriminator; the zero value
// (RetrievalModeUnspecified) resolves to browse when Text is empty and to
// RetrievalModeSemantic when Text is present (SR-5.1's default). Unknown
// mode strings are a validation error. E4 lands hybrid: text + hybrid
// runs both retrieval legs against the shared filtered population and
// fuses via reciprocal-rank fusion in the core (fuseRRF).
//
// Caller is the caller's declaration (caller.go). QueryPage copies its
// PageRequest.Caller here so the access gate inside Query sees the same
// declaration; the zero value is no declaration.
type QueryRequest struct {
	Filter Filter
	K      int
	Text   string
	Mode   coretype.RetrievalMode
	Caller CallerDeclaration
}

// ErrUnknownMode is the sentinel returned when Mode is a value not in
// the RetrievalMode enum. Bindings that map user-supplied strings to the
// enum should surface this with the offending value.
var ErrUnknownMode = errors.New("core: unknown query mode")

// UnknownModeError names the offending mode string.
type UnknownModeError struct {
	Mode coretype.RetrievalMode
}

func (e *UnknownModeError) Error() string {
	return fmt.Sprintf("core: unknown query mode %q", string(e.Mode))
}

func (e *UnknownModeError) Unwrap() error { return ErrUnknownMode }

// hasText reports whether req.Text carries a non-whitespace payload.
// Empty or whitespace-only text normalizes to "no text" (browse), per
// the PRD's degenerate-use framing pinned by test.
func (req QueryRequest) hasText() bool {
	return strings.TrimSpace(req.Text) != ""
}

// resolveMode validates Mode and picks the effective dispatch mode.
//   - Unknown mode string → UnknownModeError.
//   - No text → browse (any user-supplied mode is ignored; the browse
//     path is byte-identical to E1).
//   - Text + Unspecified → semantic (SR-5.1's default). E3 landed the
//     semantic execution path (semanticLeg), so this dispatches to
//     the real semantic mode. E4 lands hybrid (fuseRRF blend of
//     semantic + lexical).
//   - Text + explicit mode → that mode.
func (req QueryRequest) resolveMode() (coretype.RetrievalMode, error) {
	switch req.Mode {
	case coretype.RetrievalModeUnspecified,
		coretype.RetrievalModeBrowse,
		coretype.RetrievalModeLexical,
		coretype.RetrievalModeSemantic,
		coretype.RetrievalModeHybrid:
	default:
		return "", &UnknownModeError{Mode: req.Mode}
	}
	if !req.hasText() {
		return coretype.RetrievalModeBrowse, nil
	}
	if req.Mode == coretype.RetrievalModeUnspecified {
		return coretype.RetrievalModeSemantic, nil
	}
	return req.Mode, nil
}

// QueryOption tunes one Query invocation. Variadic-option shape so
// non-semantic callers (browse, lexical, existing E1/E2 tests) can keep
// the two-argument call site while E3 semantic wires an embedder through
// WithEmbedder without a signature churn.
type QueryOption func(*queryConfig)

type queryConfig struct {
	embedder Embedder
	// retrievalLimit, when > 0, overrides req.K for the retrieval-limit
	// application inside each mode (browse cap, FTS LIMIT, KNN k,
	// hybrid legs). Set by the pagination orchestrator (QueryPage) so
	// the underlying pipeline can fetch a widened candidate slice
	// without being bounded by page k or MaxK; unset for single-shot
	// callers so E1-E4 behavior is byte-identical. When set, K
	// validation is bypassed on the retrieval-limit side; the caller
	// (QueryPage) has already validated its own PageRequest.
	retrievalLimit int
	// halfLifeDays > 0 arms the recency-bias decay stage (SR-5.3, E6);
	// <= 0 is the disabled sentinel and the stage is skipped entirely.
	// Set by the pagination orchestrator (QueryPage) from the normalized
	// query's frozen HalfLifeDays field; single-shot callers omit this
	// option and their scores flow through untouched (E4 byte-identical
	// behavior preserved).
	halfLifeDays float64
	// referenceTime is the frozen instant the decay stage measures age
	// against. Populated alongside halfLifeDays by the pagination
	// orchestrator (page 1 captures time.Now once, cursor round-trips it
	// verbatim, resumed pages read it from the cursor); the decay stage
	// NEVER reads the wall clock itself (SR-5.3 pure function contract).
	referenceTime time.Time
	// availability, when non-nil, is the query-refusal gate consulted
	// BEFORE mode dispatch in Query (SR-8 + SR-4.2). See
	// core/status.go for the wiring rationale and the QueryRefusalError
	// shape every refused mode returns identically when the gate trips.
	availability AvailabilityChecker
	// deploymentKind is the deployment kind the surface resolved, set
	// only by WithDeploymentKind. The availability gate hands it to the
	// served-modes rule (ServedQueryModes); the zero value is read as
	// open (every mode refuses together while the query path is down).
	// withoutAccessGate leaves it in place.
	deploymentKind DeploymentKind
	// surface names the logical binding this query entered through
	// (SR-3.1). Its sole consumer is the query-log capture stage (SR-3,
	// Task 2), which records it alongside the request id; no dispatch,
	// validation, or response behavior reads it. The zero value is the
	// empty string; QueryPage resolves it to SurfaceDirect when the caller
	// omitted WithSurface (see resolveSurface). Set via WithSurface by each
	// cmd/recall binding's closure (cli/mcp); omitted by in-process
	// and test entry points, which inherit SurfaceDirect.
	surface Surface
	// browseTotalSink, when non-nil, requests the browse dispatch to
	// compute the b.b81 total_matching count from the SAME fetch that
	// builds the page and write it here (pairs path only — see
	// browseQueryWithTotal). The pagination orchestrator (QueryPage) sets
	// this so a pairs-bearing browse page fetches at most ONCE. On the
	// no-pairs path the LIMIT-k page fetch cannot see the full
	// population, so the sink is left unwritten and QueryPage falls back
	// to the indexed COUNT(*) (browseNoPairsTotal). Single-shot callers
	// never set it, so their browse behavior is byte-identical.
	browseTotalSink *(*int64)
	// queryLogDiag is the SR-3.4 diagnostics sink: the query-log capture
	// stage writes AT MOST one line here when a log write fails (never on
	// success, never on the store.ErrNotFound append case). The zero value
	// is nil = silent — the capture stage must NEVER write to stdout, so a
	// missing sink drops the diagnostic entirely. Each cmd/recall binding
	// wires its own writer (serve's log stream, the CLI's stderr) via
	// WithQueryLogDiagnostics; in-process and test callers omit it and get
	// silence.
	queryLogDiag io.Writer
	// queryLogEnabled gates the SR-3 capture stage inside QueryPage. It
	// DEFAULTS ENABLED — the zero value of queryConfig must have logging
	// ON, so the field is inverted internally (loggingDisabled) and the
	// exported option flips it. Epic 4 wires RECALL_QUERY_LOG through
	// WithQueryLogging so only config + surfaces change there; the core
	// capture wiring reads the resolved flag via queryLoggingEnabled().
	loggingDisabled bool
	// deployment, when non-nil, is the resolved deployment the access
	// gate (access.go) checks before anything else the query does. Nil
	// is open mode's no-op. Set via WithDeployment by every surface.
	deployment *Deployment
	// withholdUpgradeCounts records that an access gate already taken
	// classified a caller whose availability refusal may not carry the
	// upgrade done and total counts (SR-14.2). Set only by
	// withoutAccessGate.
	withholdUpgradeCounts bool
}

// queryLoggingEnabled reports whether the SR-3 capture stage should run
// for this invocation. Logging is enabled by default (the zero value of
// queryConfig); WithQueryLogging(false) is the only way to disable it.
func (c queryConfig) queryLoggingEnabled() bool { return !c.loggingDisabled }

// WithEmbedder injects the Embedder used by semantic dispatch. Non-
// semantic modes never dereference it, so browse/lexical callers may
// omit this option. Semantic dispatch without an embedder returns a
// typed error rather than dialing a default (see newSemanticLeg).
//
// This is the "constructor option" seam the E3 unit tier uses to
// inject the deterministic fake embedder; the CLI wires the TEI client
// through the same option in QueryPageStateDir.
func WithEmbedder(e Embedder) QueryOption {
	return func(c *queryConfig) { c.embedder = e }
}

// WithSurface labels a query with the logical binding it entered through
// (SR-3.1) — SurfaceCLI or SurfaceMCP for the live surfaces (the
// retained SurfaceREST value is historical, stamped by no binding). The
// consumer is the
// query-log capture stage (SR-3, Task 2); the label never affects dispatch,
// validation, or the response. Omitting this option leaves the config's
// zero value, which QueryPage resolves to the reserved SurfaceDirect
// default (see resolveSurface) — the posture for in-process and test entry
// points. Each cmd/recall binding attaches its own constant so one closure
// per surface differs only in this label.
func WithSurface(s Surface) QueryOption {
	return func(c *queryConfig) { c.surface = s }
}

// WithQueryLogDiagnostics sets the SR-3.4 diagnostics sink for the
// query-log capture stage: the writer that receives AT MOST one line when
// a log write fails (never on success, never on the store.ErrNotFound
// append case). Callers pass a stderr / serve-log writer; NEVER CLI
// stdout. Omitting this option leaves the config's nil default = silent,
// so an in-process or test caller emits no diagnostics. The label never
// affects dispatch, validation, the served Page, or the propagated error
// (SR-3.4 write isolation).
func WithQueryLogDiagnostics(w io.Writer) QueryOption {
	return func(c *queryConfig) { c.queryLogDiag = w }
}

// WithQueryLogging toggles the SR-3 query-log capture stage. Logging is
// ENABLED BY DEFAULT (the zero value of queryConfig captures); passing
// false disables all capture writes on every path. This is the seam Epic
// 4 wires from RECALL_QUERY_LOG so only config + surfaces change there.
// Enabling/disabling never affects dispatch, validation, the served Page,
// or the propagated error.
func WithQueryLogging(enabled bool) QueryOption {
	return func(c *queryConfig) { c.loggingDisabled = !enabled }
}

// withRetrievalLimit is the package-internal seam the pagination
// orchestrator uses to widen the underlying retrieval fetch beyond
// req.K (and beyond MaxK). Unexported: only QueryPage should set this,
// because it upholds the corresponding delivery cap via slicing +
// max_total quota.
func withRetrievalLimit(n int) QueryOption {
	return func(c *queryConfig) { c.retrievalLimit = n }
}

// withRecencyDecay arms the SR-5.3 decay stage. halfLifeDays > 0 enables
// the stage; halfLifeDays <= 0 is the disabled sentinel and the stage is
// skipped. referenceTime is the frozen instant age is measured against
// (page 1 captures it, resumed pages read it from the cursor). Only the
// pagination orchestrator sets this option — single-shot callers omit it
// so E4 behavior is byte-identical.
func withRecencyDecay(halfLifeDays float64, referenceTime time.Time) QueryOption {
	return func(c *queryConfig) {
		c.halfLifeDays = halfLifeDays
		c.referenceTime = referenceTime
	}
}

// withBrowseTotalSink is the package-internal seam QueryPage uses to
// collect the browse total_matching (b.b81) from the same fetch that
// builds the page (pairs path). sink receives a non-nil *int64 when the
// browse dispatch counted the total inline; it is left untouched on the
// no-pairs path (where QueryPage uses the indexed COUNT(*) instead) and
// for non-browse modes. Only QueryPage sets this.
func withBrowseTotalSink(sink *(*int64)) QueryOption {
	return func(c *queryConfig) { c.browseTotalSink = sink }
}

// Query executes a request against the given open store and returns up
// to K envelopes. It never returns nil — an empty result is a
// zero-length slice so JSON serializes as `[]`, not `null`.
//
// Dispatch (SR-5.1): resolveMode picks the effective mode from
// (req.Text, req.Mode). Browse is newest-first with a stable item-ID
// tiebreak. Lexical ranks through lexicalLeg, semantic through
// semanticLeg, and hybrid through hybridLegs, which runs BOTH legs
// against the shared filtered population and RRF-fuses their ranked
// outputs (SR-5.1 hybrid; fusion is core-internal per SR-7.1).
//
// vis is the required visibility decision (visibility.go). The zero
// Visibility fails closed with *MissingVisibilityError after the access
// gate and before anything else; any other decision restricts the
// candidate population of every item leg and every chunk leg (the
// chunkify fold and both direct chunk legs) in store query construction,
// before ranking and k.
//
// Every returned envelope carries its SR-9.2 posters (hit_posters.go),
// attached once over the final list, under the same decision.
func Query(ctx context.Context, s *store.Store, req QueryRequest, vis Visibility, opts ...QueryOption) ([]coretype.Envelope, error) {
	envs, restr, err := queryEnvelopes(ctx, s, req, vis, opts...)
	if err != nil {
		return nil, err
	}
	if err := attachHitPosters(ctx, s, envs, restr); err != nil {
		return nil, err
	}
	return envs, nil
}

// queryEnvelopes is Query without the SR-9.2 posters attachment: the
// access gate, the missing-decision check and the pipeline. It also
// returns the store restriction the pipeline ran under, so the caller
// attaches posters under the same decision. QueryPage calls it directly
// and attaches posters to the sliced page only.
func queryEnvelopes(ctx context.Context, s *store.Store, req QueryRequest, vis Visibility, opts ...QueryOption) ([]coretype.Envelope, store.ConversationRestriction, error) {
	var cfg queryConfig
	for _, o := range opts {
		o(&cfg)
	}
	// SR-11.3 caller gate (access.go): before the availability gate,
	// any embedder access, mode resolution and any other store read. A
	// gated decision becomes the gate's outcome; a deployment option
	// narrows the decision. No-op in open mode.
	vis, aud, err := accessDecision(ctx, storeRecords(s), req.Caller, vis, cfg.deployment)
	if err != nil {
		return nil, store.ConversationRestriction{}, err
	}
	// SR-12.1 missing-decision check: right after the access gate, before
	// the availability gate and any read. restr is the one conversion of
	// the decision every store call below receives.
	restr, err := vis.StoreRestriction()
	if err != nil {
		return nil, store.ConversationRestriction{}, err
	}
	envs, err := runQueryPipeline(ctx, s, req, restr, aud, cfg)
	if err != nil {
		return nil, store.ConversationRestriction{}, err
	}
	return envs, restr, nil
}

// runQueryPipeline is the body of Query after the access gate and the
// missing-decision check: the availability gate, poster-filter
// resolution, mode dispatch, chunk folding, both direct chunk legs,
// decay and dedup, all under restr. aud is the caller audience the access
// gate classified, for the availability refusal's wording (SR-14.2).
func runQueryPipeline(ctx context.Context, s *store.Store, req QueryRequest, restr store.ConversationRestriction, aud CallerAudience, cfg queryConfig) ([]coretype.Envelope, error) {
	// SR-8 query-refusal gate. Runs BEFORE mode dispatch so every mode
	// the served-modes rule does not serve refuses with byte-identical
	// text when the query path is down (see core/status.go and
	// served_modes.go): all four modes in open mode (and with no
	// deployment kind supplied); semantic and hybrid only in a connector
	// deployment whose embedder alone is down, where browse and lexical
	// go on to their normal pipelines, chunk legs included, and never
	// call the embedder (SR-14.4). No-op when WithAvailability is not set
	// (test entry points). An audience that may not see the upgrade
	// counts gets the bare upgrade reason (SR-14.2).
	if err := checkAvailabilityGate(ctx, cfg, req, cfg.withholdUpgradeCounts || aud.withholdsUpgradeCounts()); err != nil {
		return nil, err
	}
	// SR-9.1 poster filter: a single-shot caller hands in the filter as
	// NewFilter built it, unresolved, so it is resolved here, once, from
	// poster records only (poster_filter.go; no visibility input). QueryPage
	// attaches the set itself (resolved on the fresh query, frozen in the
	// cursor), so its call arrives resolved and this is skipped. Every leg
	// below reads the attached set; an empty one is TrivialEmpty.
	if req.Filter.posterUnresolved() {
		matched, perr := ResolvePosterFilter(ctx, s, *req.Filter.poster)
		if perr != nil {
			return nil, perr
		}
		req.Filter = req.Filter.withMatchedPosters(matched)
	}
	mode, err := req.resolveMode()
	if err != nil {
		return nil, err
	}

	if mode == coretype.RetrievalModeBrowse {
		// Two ways to land here: (a) no-text request (text absent or
		// whitespace-only) with any Mode value — mode is intentionally
		// ignored so browse's E1 presentation stays byte-identical; or
		// (b) explicit Mode=browse with text present — accepted as a
		// valid enum value; the text payload is ignored rather than
		// treated as an error, matching the no-text-with-mode symmetry.
		// Browse never runs through the decay stage (SR-5.3 "no text"
		// guard falls out of the dispatch shape — no score to re-weight).
		// When the pagination orchestrator armed browseTotalSink, compute
		// the b.b81 total_matching from the SAME fetch (pairs path) so a
		// pairs-bearing browse page fetches at most once.
		wantTotal := cfg.browseTotalSink != nil
		envs, total, berr := browseQueryWithTotal(ctx, s, req, restr, cfg.retrievalLimit, wantTotal)
		if berr != nil {
			return nil, berr
		}
		if wantTotal && total != nil {
			*cfg.browseTotalSink = total
		}
		return envs, nil
	}

	// The ranked modes' item legs (item_legs.go): lexicalLeg, semanticLeg,
	// or hybridLegs over both. queryVec is the query embedding the semantic
	// leg produced, so the chunk semantic leg below reuses it without a
	// second EmbedOne call (SR-9 single-embed invariant); nil when no embed
	// occurred (lexical mode, trivial-empty filter, empty candidate set).
	// passingIDs is the item semantic leg's filtered candidate population
	// (every item passing all active filters), so the direct chunk legs'
	// constituent restriction reuses it rather than re-scanning; nil when
	// that leg did not resolve it (lexical mode, trivial-empty filter).
	legs, depth, queryVec, passingIDs, derr := newItemLegs(ctx, s, cfg.embedder, req, restr, mode, cfg.retrievalLimit)
	if derr != nil {
		return nil, derr
	}
	// SR-5.5 envelope-construction stage (E7 t3.o7w.23.87.21): fold
	// item-hits whose items belong to a chunk into ONE chunk envelope
	// per touched chunk. Runs BEFORE the decay stage so decay sees the
	// final chunk-shaped envelope list and can compute
	// newest-constituent age from the chunk's TimestampRange.End (===
	// Envelope.Timestamp for chunks). Runs for every ranked mode; the
	// browse branch returned above so it never lands here — browse
	// always synthesizes singletons (SR-5.5).
	//
	// foldItemHits counts the retrieval depth in envelopes, not items:
	// it deepens until the fold holds depth envelopes or the legs run
	// out. depth is the paginated retrieval limit (including its probe)
	// or single-shot k, so extra constituents never spend result slots.
	//
	// After folding, MAX aggregation may have promoted a chunk whose
	// first hit was mid-list; resortRankedEnvelopes re-establishes the
	// per-mode total order (score DESC + mode-specific ID tiebreak).
	// Doing this re-sort HERE — inside Query, upstream of decay — keeps
	// the decay stage's SR-5.4 mirror-the-pipeline-order property intact
	// for cursor keyset compares.
	//
	// restr reaches the chunkify fold (foldItemHits, next) and every
	// chunk-leg call site after it (chunkConstituentFilter,
	// appendChunkLexicalHits, appendChunkSemanticHits), each of which
	// applies it in store query construction (SR-12.4 items 6-8), as the
	// item legs above do.
	envs, cerr := foldItemHits(ctx, s, legs, mode, restr, depth, depth)
	if cerr != nil {
		return nil, cerr
	}

	// Chunk-direct retrieval legs (b.dog). Run AFTER the chunkify fold
	// (foldItemHits) so direct scores can merge into chunks already folded
	// from item hits, without emitting duplicate envelopes.
	//
	// Retrieval depth for chunk legs: the item legs' base depth from
	// newItemLegs — cfg.retrievalLimit (paginated) or the validated req.K
	// (single-shot) — never the deepened one. A chunk leg's hits are
	// chunks, so this depth already counts envelopes: a leg that fills its
	// k slots leaves the fold plus its new chunks holding at least k
	// envelopes, since each slot it spends on a chunk already folded is an
	// envelope already in the list (except the --after/--before depth
	// caveat in the query_chunk.go file header).
	chunkK := depth

	// SR-5.2 filter-first restriction shared by both chunk legs: nil
	// unless --author, --poster or a --filter pair is active or the
	// decision is restricted (see chunkConstituentFilter and the
	// query_chunk.go file header).
	cf, cerr := chunkConstituentFilter(ctx, s, req.Filter, restr, passingIDs)
	if cerr != nil {
		return nil, cerr
	}

	switch mode {
	case coretype.RetrievalModeLexical:
		// FTS chunk leg with OR-token semantics for recall. The chunk leg is
		// recall-oriented: a chunk containing ANY query token is a candidate,
		// matching the spike's proven b.56k vocabulary-mismatch win (a chunk
		// containing "ECONNREFUSED" surfaces for "deploy failure" via the
		// token "deploy" alone). Per-constituent precision is protected by
		// lexicalMatchedConstituents, not by AND-ing the chunk FTS match.
		envs, cerr = appendChunkLexicalHits(ctx, s, req, mode, envs, chunkK, true, cf, restr)
		if cerr != nil {
			return nil, cerr
		}
	case coretype.RetrievalModeSemantic:
		// KNN chunk leg using the vector already produced above (zero
		// additional EmbedOne calls — SR-9 single-embed invariant).
		if queryVec != nil {
			envs, cerr = appendChunkSemanticHits(ctx, s, req, mode, queryVec, envs, chunkK, cf, restr)
			if cerr != nil {
				return nil, cerr
			}
		}
	case coretype.RetrievalModeHybrid:
		// Rank chunk legs independently, then RRF-fuse before MAX-merging
		// with the folded item RRF scores. Raw BM25 and KNN scores are
		// incomparable with RRF (and with one another).
		var chunkLex, chunkSem []coretype.Envelope
		chunkLex, cerr = appendChunkLexicalHits(ctx, s, req, mode, nil, chunkK, true, cf, restr)
		if cerr != nil {
			return nil, cerr
		}
		// Chunk KNN leg using the vector from hybridLegs' semantic leg (zero
		// additional EmbedOne calls — SR-9 single-embed invariant).
		if queryVec != nil {
			chunkSem, cerr = appendChunkSemanticHits(ctx, s, req, mode, queryVec, nil, chunkK, cf, restr)
			if cerr != nil {
				return nil, cerr
			}
		}
		// Keep FTS precision metadata when both chunk legs match, as the
		// previous lexical-then-semantic append order did.
		envs = mergeChunkScores(envs, fuseRRF(chunkLex, chunkSem))
	}

	resortRankedEnvelopes(envs, mode)
	// SR-5.3 decay stage: post-fusion for hybrid, post raw scoring for
	// semantic/lexical, strictly BEFORE the pagination engine slices.
	// Guards (SR-5.3 no-op cases):
	//
	//   - halfLifeDays <= 0: disabled sentinel — the caller did not pass
	//     --half-life-days. applyRecencyDecay itself no-ops on this
	//     value, so the check here is redundant BUT keeping it explicit
	//     avoids the filter-hasTimeRange check when the sentinel already
	//     disabled the stage.
	//   - filter carries an after or before bound: an explicit time
	//     range already constrains the time dimension; SR-5.3 mandates
	//     the decay stage be skipped SILENTLY. The guard lives here (in
	//     the core), not on any surface, so every future binding
	//     inherits it.
	//
	// The "no text" case is handled by dispatch: no text → resolveMode
	// returns browse → the browse branch above returns early.
	if cfg.halfLifeDays > 0 && !req.Filter.hasTimeRange() {
		envs = applyRecencyDecay(envs, cfg.halfLifeDays, cfg.referenceTime, mode)
	}
	// SR-5.4 chunk-vs-constituent dedup (E7 t3.o7w.23.87.98): pure
	// function over the final-scored envelope list; runs immediately
	// after decay (so the "higher score wins" rule respects bias) and
	// strictly before the pagination engine slices (QueryPage in
	// pagination_engine.go slices whatever queryEnvelopes returns).
	// Order-preserving; the paginator just sees a shorter list. See dedup.go
	// for the tie policy (chunk on tie) and the SR-5.4 rationale.
	envs = dedupChunkVsConstituent(envs)
	// Single-shot k counts final envelopes, after chunk-direct additions,
	// decay and dedup. Paginated callers slice their full pool themselves.
	if cfg.retrievalLimit == 0 && len(envs) > depth {
		envs = envs[:depth]
	}
	return envs, nil
}

// browseQuery is the E1 browse path — newest-first, filter-only, no
// text payload. It is byte-identical to the pre-E2 Query behavior and
// pinned by the E1 tests.
//
// retrievalLimit, when > 0, overrides req.K for BOTH the store LIMIT
// and the in-Go cap loop below. The pagination orchestrator sets it so
// the underlying fetch is wide enough to serve the current page + a
// "has-more" probe; single-shot callers pass 0 so behavior is
// byte-identical to E1.
func browseQuery(ctx context.Context, s *store.Store, req QueryRequest, restr store.ConversationRestriction, retrievalLimit int) ([]coretype.Envelope, error) {
	envelopes, _, err := browseQueryWithTotal(ctx, s, req, restr, retrievalLimit, false)
	return envelopes, err
}

// browseQueryWithTotal is the shared browse fetch, serving both the
// single-shot page (browseQuery) and the paginated page-plus-total
// (QueryPage). It returns the capped envelope page and, when withTotal is
// set, the browse total_matching count (b.b81) — the number of items the
// filter matches, independent of k.
//
// The pairs path fetches AT MOST ONCE per browse page (b.b81 review):
// when pair predicates are present, browse already reads ALL first-class
// matches (no SQL LIMIT) and evaluates matchesItem in Go. That single
// in-memory row set yields BOTH the capped page (first k matches) AND the
// total (every match) — so no second heavy fetch is issued for the total.
// The no-pairs total is a cheap indexed COUNT(*) served separately by
// browseNoPairsTotal (the LIMIT-k page fetch cannot see past k), so this
// function only computes the total inline on the pairs path; withTotal on
// the no-pairs path returns a nil total pointer so the caller falls back
// to CountItems.
//
// SR-1.6: matchesItem remains the ONLY pair evaluator on both the page
// and the total — no SQL translation of pair predicates is introduced.
//
// restr (the converted visibility decision) is applied in the ListItems
// SQL, so the page, its LIMIT and the inline pairs-path total all range
// over visible items only.
func browseQueryWithTotal(ctx context.Context, s *store.Store, req QueryRequest, restr store.ConversationRestriction, retrievalLimit int, withTotal bool) ([]coretype.Envelope, *int64, error) {
	k, err := validateK(req.K)
	if err != nil {
		return nil, nil, err
	}
	if retrievalLimit > 0 {
		k = retrievalLimit
	}

	envelopes := make([]coretype.Envelope, 0)

	// Trivial-empty short-circuit: an After>Before filter is valid but
	// carries no items by construction. Skip the query entirely so we
	// don't burn a round-trip on a result we already know is empty. The
	// total is 0 without touching the store.
	if req.Filter.TrivialEmpty() {
		if withTotal {
			var zero int64
			return envelopes, &zero, nil
		}
		return envelopes, nil, nil
	}

	// Push first-class dimensions to the store; annotations are
	// fetched only when pair predicates need them. If there are pair
	// predicates we can't push a LIMIT to SQL yet (the pairs are
	// evaluated in Go and might reject rows), so we read all matches
	// and cap after filtering.
	hasPairs := req.Filter.HasPairs()
	lf := browseListFilter(req.Filter, restr)
	if !hasPairs {
		lf.Limit = k
	}

	items, err := s.ListItems(ctx, lf)
	if err != nil {
		return nil, nil, fmt.Errorf("core.Query: list items: %w", err)
	}

	// On the pairs path the fetch above is unbounded, so we count every
	// match while building the page — deriving the total from the SAME
	// in-memory rows (no second store round-trip). On the no-pairs path
	// the fetch is LIMIT-k, so it cannot see the full population; total
	// stays nil and the caller uses the indexed COUNT(*) instead.
	countTotal := withTotal && hasPairs
	var total int64
	for _, it := range items {
		if !req.Filter.matchesItem(it) {
			continue
		}
		if len(envelopes) < k {
			envelopes = append(envelopes, browseEnvelope(it))
		} else if !countTotal {
			// Page full and no total to accumulate — stop early
			// (byte-identical to the pre-b.b81 cap-at-k behavior).
			break
		}
		total++
	}
	if countTotal {
		return envelopes, &total, nil
	}
	return envelopes, nil, nil
}

// browseListFilter maps a core Filter to the store.ListFilter carrying
// the first-class (SQL-pushable) predicates for browse. WithAnnotations
// is armed only when pair predicates need the annotations table for the
// Go-side matchesItem evaluation. Limit is left unset here — callers that
// want a page LIMIT (browseQuery) or an unbounded scan
// (browseQueryWithTotal's pairs path / browseNoPairsTotal's COUNT(*))
// set it themselves. Extracted so the browse page fetch and the browse
// total-count share ONE WHERE-clause construction (no drift between the
// counted population and the listed population). restr, the converted
// visibility decision, rides on the same ListFilter, so the page and the
// total are restricted by one construction too.
func browseListFilter(f Filter, restr store.ConversationRestriction) store.ListFilter {
	return store.ListFilter{
		Source:          f.source,
		Scope:           f.scope,
		After:           f.after,
		Before:          f.before,
		Author:          f.author,
		Authors:         f.storeAuthors(),
		WithAnnotations: f.HasPairs(),
		Conversations:   restr,
	}
}

// browseNoPairsTotal computes the browse total_matching magnitude (b.b81)
// for a filter WITHOUT pair predicates: an indexed SELECT COUNT(*)
// (CountItems) served straight from the items indexes, or under a
// restriction from the per-conversation counts (migration 010) — no rows
// materialized. This is the ONLY total path that touches the store
// separately from the page fetch; the pairs
// path derives its total inline from the single browseQueryWithTotal
// fetch (no second heavy round-trip), so it never reaches here.
//
// A TrivialEmpty filter (After>Before) carries no items by construction,
// so the total is 0 without touching the store. restr restricts the count
// to visible items (the same ListFilter construction as the page).
func browseNoPairsTotal(ctx context.Context, s *store.Store, f Filter, restr store.ConversationRestriction) (int64, error) {
	if f.TrivialEmpty() {
		return 0, nil
	}
	n, err := s.CountItems(ctx, browseListFilter(f, restr))
	if err != nil {
		return 0, fmt.Errorf("core.Query: count items: %w", err)
	}
	return n, nil
}

// validateK applies the k default + upper bound. Returned errors carry
// the flag name so the CLI can surface them without rewrapping.
func validateK(k int) (int, error) {
	if k == 0 {
		return DefaultK, nil
	}
	if k < 0 {
		return 0, fmt.Errorf("--k: must be >= 1")
	}
	if k > MaxK {
		return 0, fmt.Errorf("--k: must be <= %d (got %d)", MaxK, k)
	}
	return k, nil
}

// browseEnvelope maps one Item to the SR-5.5 envelope in its browse
// degenerate form: exactly one constituent (the item itself), score 0,
// mode "browse", matched_constituents == constituents. Browse never
// folds items into chunk envelopes — even items that belong to a
// multi-item chunk surface here as their own singleton, per SR-5.5's
// browse contract.
func browseEnvelope(it coretype.Item) coretype.Envelope {
	return singleton(it, 0, coretype.RetrievalModeBrowse)
}
