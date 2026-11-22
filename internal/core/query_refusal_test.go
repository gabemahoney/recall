package core_test

// Tests: query-refusal gate consistency across the four modes
// and the gate's per-mode decision in connector deployments and while
// semantic search is explicitly off, including precedence and frozen cursors.
//
// Open-mode rule: with the availability provider seeded down
// (fixed reason) and no connector deployment kind, every mode —
// semantic, lexical, hybrid, browse — refuses with the SAME reason via
// *core.QueryRefusalError. Byte-identity of the operator-facing string
// is the no-partial-degradation invariant. The first tests of the
// file pin it with a stub that supplies no embedder-only fact and no
// deployment kind.
//
// Symmetric operational case: with the provider seeded operational,
// all four modes reach the store (browse pulls back items; the ranked
// modes execute their pipeline against the loaded fixture corpus and
// return the same non-nil envelope slice they would return without the
// gate wired at all).
//
// Connector-deployment rule (the queryGate tests): the deployment kind
// reaches the gate through core.WithDeploymentKind, and each state's
// verdict is the real projection (availability.QueryVerdictOf) of the
// Status the real aggregator (availability.Aggregate) builds, so the
// embedder-only fact comes from the matrix.
//
//   - TestQueryRefusal_DeploymentStateRequestTable: deployment kind
//     (open, connector enforced, connector disabled, none supplied) x
//     state (embedder down, DB down, upgrade in progress, chunker down,
//     semantic off, off with DB down or an upgrade)
//     x request (browse, lexical, semantic, hybrid, text with no mode,
//     semantic mode with empty text, unknown mode) x entry point
//     (core.Query, core.QueryPage), over a chunk-drained corpus. Open
//     and no kind refuse every request while the query path is down; a
//     connector deployment with the embedder alone down serves browse,
//     lexical (chunk leg included) and empty-text semantic, each equal
//     to the same query with the gate operational, and refuses the rest;
//     Off serves browse and lexical in every deployment, with the same
//     existing chunk hits in lexical and singletons in browse.
//     DB down and upgrade refuse everything; chunker down serves every
//     valid mode. A refusal carries the reason byte for byte and no
//     envelopes or page; the embedder is never called while the query
//     path is down. An unknown mode keeps each entry point's existing
//     order: core.Query gates first, so while degraded it gets the
//     availability refusal; QueryPage resolves the mode first, so it
//     gets *core.UnknownModeError in every state.
//   - TestQueryRefusal_AvailabilityContinuations: cursors
//     minted while on, continued after off or an embedder outage:
//     browse and lexical continue; semantic and hybrid are refused with
//     the cursor's request_id verbatim.
//   - TestQueryRefusal_AvailabilityFreshRefusalLogged: a fresh
//     degraded semantic refusal through QueryPage carries a fresh
//     request_id outside Error() and writes one refused query_log row.
//   - TestQueryRefusal_AvailabilityCallerChecksFirst: on
//     resolved enforced and disabled deployments, the caller checks run
//     before the availability gate, which is never consulted for a
//     refused or undeclared caller.
//
// Not here: the served-modes rule as a pure table
// (served_modes_test.go), the embedder-only fact (internal/availability),
// status's served-modes element (status_scoping_test.go and the
// surfaces' status tests), and the end-to-end chains (test/acceptance).
//
// Fixture rule: reason strings and query text come through testkit-exported
// constants; no bare literals outside testkit.

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit"
)

// stubAvailability is a canned AvailabilityChecker: it returns (reason,
// refuse) exactly as configured, records the invocation count, and
// respects the incoming context so a cancelled caller can prove the
// gate doesn't stall.
type stubAvailability struct {
	reason string
	refuse bool
	calls  int
}

func (s *stubAvailability) QueryRefusalReason(ctx context.Context) (string, bool) {
	s.calls++
	if err := ctx.Err(); err != nil {
		return s.reason, s.refuse
	}
	return s.reason, s.refuse
}

// QueryVerdict implements core.AvailabilityChecker: the configured
// (reason, refuse) pair, with no embedder-only fact.
func (s *stubAvailability) QueryVerdict(ctx context.Context) availability.QueryVerdict {
	reason, refuse := s.QueryRefusalReason(ctx)
	return availability.QueryVerdict{Reason: reason, Refuse: refuse}
}

// allFourModes enumerates every retrieval mode the gate must
// handle identically. Order fixed so a failure log names the offending
// mode in a stable position.
var allFourModes = []coretype.RetrievalMode{
	coretype.RetrievalModeBrowse,
	coretype.RetrievalModeLexical,
	coretype.RetrievalModeSemantic,
	coretype.RetrievalModeHybrid,
}

// requestForMode returns a QueryRequest that resolves to the given
// mode via core.Query's dispatch. Browse: no text; ranked modes: text
// carrying testkit.TokenBeacon so lexical has BM25 fuel and semantic /
// hybrid have a concept-adjacent payload.
func requestForMode(m coretype.RetrievalMode) core.QueryRequest {
	if m == coretype.RetrievalModeBrowse {
		return core.QueryRequest{K: 3, Mode: m}
	}
	return core.QueryRequest{K: 3, Text: testkit.TokenBeacon, Mode: m}
}

// TestQueryRefusal_AllModesReturnIdenticalReason walks all four modes
// under a down availability provider and asserts each returns the
// exact same *QueryRefusalError with the same Reason string. No store
// state is required because the gate runs BEFORE mode dispatch — a nil
// store is safe here (the gate never dereferences it on the refusal
// path).
func TestQueryRefusal_AllModesReturnIdenticalReason(t *testing.T) {
	t.Parallel()

	stub := &stubAvailability{
		reason: availability.ReasonEmbedderDown,
		refuse: true,
	}

	got := make(map[coretype.RetrievalMode]string, len(allFourModes))
	for _, m := range allFourModes {
		envs, err := core.Query(context.Background(), nil, requestForMode(m), testkit.OpenVisibility, core.WithAvailability(stub))
		if envs != nil {
			t.Fatalf("mode %s: expected nil envelopes on refusal, got %d", m, len(envs))
		}
		var refusal *core.QueryRefusalError
		if !errors.As(err, &refusal) {
			t.Fatalf("mode %s: expected *QueryRefusalError, got %T (%v)", m, err, err)
		}
		if !errors.Is(err, core.ErrQueryRefused) {
			t.Fatalf("mode %s: refusal must unwrap to ErrQueryRefused", m)
		}
		got[m] = refusal.Reason
	}

	// Byte-identity: every mode's reason must equal the seeded reason
	// AND every mode's reason must equal every other mode's reason.
	for _, m := range allFourModes {
		if got[m] != stub.reason {
			t.Fatalf("mode %s: reason = %q, want %q", m, got[m], stub.reason)
		}
	}
	for i := 1; i < len(allFourModes); i++ {
		if got[allFourModes[i]] != got[allFourModes[0]] {
			t.Fatalf("modes %s and %s disagree: %q vs %q",
				allFourModes[0], allFourModes[i],
				got[allFourModes[0]], got[allFourModes[i]])
		}
	}
	if stub.calls != len(allFourModes) {
		t.Fatalf("gate calls = %d, want %d", stub.calls, len(allFourModes))
	}
}

// TestQueryRefusal_ChangingReasonPropagatesToEveryMode proves that a
// wording change in the availability layer surfaces IDENTICALLY on
// every path. Two reasons back-to-back (embedder, database) — each
// walks all four modes.
func TestQueryRefusal_ChangingReasonPropagatesToEveryMode(t *testing.T) {
	t.Parallel()

	reasons := []string{
		availability.ReasonEmbedderDown,
		availability.ReasonDatabaseUnavailable,
		availability.FormatUpgradeReason(availability.UpgradeProgress{
			InProgress: true, Done: 4, Total: 10,
		}),
	}
	for _, want := range reasons {
		want := want
		t.Run(want, func(t *testing.T) {
			t.Parallel()
			stub := &stubAvailability{reason: want, refuse: true}
			for _, m := range allFourModes {
				_, err := core.Query(context.Background(), nil, requestForMode(m), testkit.OpenVisibility, core.WithAvailability(stub))
				var refusal *core.QueryRefusalError
				if !errors.As(err, &refusal) {
					t.Fatalf("mode %s: expected refusal, got %v", m, err)
				}
				if refusal.Reason != want {
					t.Fatalf("mode %s: reason = %q, want %q", m, refusal.Reason, want)
				}
			}
		})
	}
}

// TestQueryRefusal_OperationalReachesStore verifies the gate is a
// no-op refusal-wise when the provider reports operational: browse
// executes and returns non-nil envelopes from the loaded corpus. The
// ranked modes are exercised in TestQueryRefusal_OperationalRanked
// (kept separate so this file's operational assertion doesn't need
// the embedder harness).
func TestQueryRefusal_OperationalReachesStore(t *testing.T) {
	t.Parallel()
	h := testkit.Load(t)

	op := &stubAvailability{refuse: false}
	envs, err := core.Query(
		context.Background(), h.Store,
		core.QueryRequest{K: 3, Mode: coretype.RetrievalModeBrowse}, testkit.OpenVisibility,
		core.WithAvailability(op),
	)
	if err != nil {
		t.Fatalf("operational browse: unexpected err %v", err)
	}
	if envs == nil {
		t.Fatal("operational browse: envelopes must be non-nil (JSON [] not null)")
	}
	if len(envs) == 0 {
		t.Fatal("operational browse: expected corpus items, got empty")
	}
	if op.calls != 1 {
		t.Fatalf("operational browse: gate calls = %d, want 1", op.calls)
	}
}

// TestQueryRefusal_NoProviderSkipsGate: an unset WithAvailability
// option preserves the pre-gate behaviour so existing tests
// stay green. Browse over the fixture corpus succeeds without any
// availability wiring at all.
func TestQueryRefusal_NoProviderSkipsGate(t *testing.T) {
	t.Parallel()
	h := testkit.Load(t)

	envs, err := core.Query(context.Background(), h.Store,
		core.QueryRequest{K: 3, Mode: coretype.RetrievalModeBrowse}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("no provider: unexpected err %v", err)
	}
	if envs == nil || len(envs) == 0 {
		t.Fatalf("no provider: browse must return corpus items; got %d", len(envs))
	}
}

// TestQueryRefusalError_ErrorStringIncludesReason pins the wire form
// consumed by bindings when they render Error(): the reason is
// embedded so a caller that only has err.Error() still sees the
// operator-facing text.
func TestQueryRefusalError_ErrorStringIncludesReason(t *testing.T) {
	t.Parallel()
	e := &core.QueryRefusalError{Reason: availability.ReasonDatabaseUnavailable}
	msg := e.Error()
	if msg == "" {
		t.Fatal("QueryRefusalError.Error(): empty string")
	}
	if !containsQR(msg, availability.ReasonDatabaseUnavailable) {
		t.Fatalf("Error()=%q must contain reason %q", msg, availability.ReasonDatabaseUnavailable)
	}
	if !errors.Is(e, core.ErrQueryRefused) {
		t.Fatal("QueryRefusalError must unwrap to ErrQueryRefused")
	}
}

// --- request-id on refusals --------------------
//
// QueryPage stamps QueryRefusalError.RequestID after its Query call
// returns a refusal: the freshly minted id on a fresh query, the decoded
// cursor id (possibly empty) on a continuation. checkAvailabilityGate /
// bare core.Query never populate it. The id is ADJACENT metadata —
// Reason stays byte-identical and Error() never renders the id. These
// tests pin all four of those facts; the pre-existing refusal tests above
// remain the byte-identity-across-modes acceptance witness and are left
// untouched.

// asRefusal unwraps err to *core.QueryRefusalError, failing the test if
// the error is not a refusal or does not unwrap to ErrQueryRefused.
func asRefusal(t *testing.T, err error) *core.QueryRefusalError {
	t.Helper()
	var refusal *core.QueryRefusalError
	if !errors.As(err, &refusal) {
		t.Fatalf("expected *core.QueryRefusalError, got %T (%v)", err, err)
	}
	if !errors.Is(err, core.ErrQueryRefused) {
		t.Fatalf("refusal must unwrap to ErrQueryRefused")
	}
	return refusal
}

// TestQueryRefusal_FreshQueryPageStampsRequestID drives a FRESH query
// through QueryPage (not bare Query) with a refusing gate. The returned
// refusal must carry a well-formed lowercase v4 UUID request id, its
// Reason must be byte-identical to the seeded constant, it must still
// unwrap to ErrQueryRefused, and Error() must NOT contain the id. A nil
// store is safe: the gate refuses before mode dispatch touches it.
func TestQueryRefusal_FreshQueryPageStampsRequestID(t *testing.T) {
	t.Parallel()

	stub := &stubAvailability{reason: availability.ReasonEmbedderDown, refuse: true}
	req := core.PageRequest{K: 3, KHasValue: true, Mode: coretype.RetrievalModeBrowse}

	_, err := core.QueryPage(context.Background(), nil, req, testkit.OpenVisibility, core.WithAvailability(stub))
	refusal := asRefusal(t, err)

	if !testkit.WellFormedRequestID(refusal.RequestID) {
		t.Fatalf("fresh QueryPage refusal: RequestID = %q, want lowercase v4 UUID", refusal.RequestID)
	}
	if refusal.Reason != availability.ReasonEmbedderDown {
		t.Fatalf("fresh QueryPage refusal: Reason = %q, want %q (byte-identical)",
			refusal.Reason, availability.ReasonEmbedderDown)
	}
	if containsQR(refusal.Error(), refusal.RequestID) {
		t.Fatalf("Error()=%q must NOT contain request id %q", refusal.Error(), refusal.RequestID)
	}
	if !containsQR(refusal.Error(), availability.ReasonEmbedderDown) {
		t.Fatalf("Error()=%q must still contain the reason", refusal.Error())
	}
}

// TestQueryRefusal_BareQueryLeavesRequestIDEmpty pins that stamping is
// QueryPage's job alone: a refusal surfacing from bare core.Query carries
// an EMPTY RequestID, with Reason still byte-identical and the shape
// intact. This is the negative complement to the fresh-QueryPage test.
func TestQueryRefusal_BareQueryLeavesRequestIDEmpty(t *testing.T) {
	t.Parallel()

	stub := &stubAvailability{reason: availability.ReasonDatabaseUnavailable, refuse: true}
	_, err := core.Query(context.Background(), nil,
		core.QueryRequest{K: 3, Mode: coretype.RetrievalModeBrowse}, testkit.OpenVisibility,
		core.WithAvailability(stub))
	refusal := asRefusal(t, err)

	if refusal.RequestID != "" {
		t.Fatalf("bare Query refusal: RequestID = %q, want empty (population is QueryPage's job)",
			refusal.RequestID)
	}
	if refusal.Reason != availability.ReasonDatabaseUnavailable {
		t.Fatalf("bare Query refusal: Reason = %q, want %q", refusal.Reason, availability.ReasonDatabaseUnavailable)
	}
}

// TestQueryRefusal_ContinuationEchoesCursorRequestID is the deterministic
// echo case (PM ruling: exact, not best-effort). A fresh QueryPage with
// the gate UP yields a cursor stamping the chain's minted id; flipping the
// stub to refusing and continuing must surface a refusal whose RequestID
// is that SAME id VERBATIM — no fresh mint. The store is the fixture
// corpus so the fresh page actually paginates; MaxTotal is set below k so
// HasMore is guaranteed and a cursor is emitted.
func TestQueryRefusal_ContinuationEchoesCursorRequestID(t *testing.T) {
	t.Parallel()
	h := testkit.Load(t)

	gate := &stubAvailability{refuse: false}
	page1, err := core.QueryPage(context.Background(), h.Store, core.PageRequest{
		K: 1, KHasValue: true, Mode: coretype.RetrievalModeBrowse, MaxTotal: 5,
	}, testkit.OpenVisibility, core.WithAvailability(gate))
	if err != nil {
		t.Fatalf("fresh page under operational gate: unexpected err %v", err)
	}
	if !page1.HasMore || page1.NextCursor == nil {
		t.Fatalf("fresh page: want HasMore with a cursor to continue; HasMore=%v cursor_nil=%v",
			page1.HasMore, page1.NextCursor == nil)
	}
	if page1.RequestID == nil || !testkit.WellFormedRequestID(*page1.RequestID) {
		t.Fatalf("fresh page: RequestID must be a non-nil v4 UUID, got %v", page1.RequestID)
	}
	wantID := *page1.RequestID

	// Flip the SAME gate to refusing and continue the chain.
	gate.reason = availability.ReasonEmbedderDown
	gate.refuse = true
	_, err = core.QueryPage(context.Background(), h.Store,
		core.PageRequest{Cursor: *page1.NextCursor}, testkit.OpenVisibility,
		core.WithAvailability(gate))
	refusal := asRefusal(t, err)

	if refusal.RequestID != wantID {
		t.Fatalf("continuation refusal: RequestID = %q, want cursor's id %q VERBATIM (no re-mint)",
			refusal.RequestID, wantID)
	}
	if refusal.Reason != availability.ReasonEmbedderDown {
		t.Fatalf("continuation refusal: Reason = %q, want %q", refusal.Reason, availability.ReasonEmbedderDown)
	}
	if containsQR(refusal.Error(), refusal.RequestID) {
		t.Fatalf("continuation Error()=%q must NOT contain request id", refusal.Error())
	}
}

// TestQueryRefusal_PreFeatureCursorContinuationEmptyID covers a cursor
// minted BEFORE the request-id feature: it decodes to an empty RequestID,
// so a refused continuation of it carries an empty RequestID (never a
// fresh mint). The cursor is hand-built via EncodeCursor with no
// RequestID — the omitempty additive-extension contract. A nil store is
// safe: the gate refuses before the resumed page touches it.
func TestQueryRefusal_PreFeatureCursorContinuationEmptyID(t *testing.T) {
	t.Parallel()

	// A well-formed pre-feature cursor: valid normalized query, no
	// RequestID field (pre-feature cursors omit it and decode to "").
	preFeature, err := core.EncodeCursor(&core.CursorPayload{
		Query: core.NormalizedQuery{
			Mode:     coretype.RetrievalModeBrowse,
			K:        3,
			MaxTotal: 30,
		},
		Position:  core.KeysetPosition{ItemID: 1},
		Delivered: 3,
	})
	if err != nil {
		t.Fatalf("encode pre-feature cursor: %v", err)
	}

	stub := &stubAvailability{reason: availability.ReasonDatabaseUnavailable, refuse: true}
	_, err = core.QueryPage(context.Background(), nil,
		core.PageRequest{Cursor: preFeature}, testkit.OpenVisibility,
		core.WithAvailability(stub))
	refusal := asRefusal(t, err)

	if refusal.RequestID != "" {
		t.Fatalf("pre-feature cursor continuation refusal: RequestID = %q, want empty", refusal.RequestID)
	}
	if refusal.Reason != availability.ReasonDatabaseUnavailable {
		t.Fatalf("pre-feature cursor continuation refusal: Reason = %q, want %q",
			refusal.Reason, availability.ReasonDatabaseUnavailable)
	}
}

// containsQR is a tiny substring helper local to this file. Kept
// name-suffixed so it does not collide with pagination_engine_test.go's
// own `contains` helper in the same package_test.
func containsQR(hay, needle string) bool {
	if needle == "" {
		return true
	}
	for i := 0; i+len(needle) <= len(hay); i++ {
		if hay[i:i+len(needle)] == needle {
			return true
		}
	}
	return false
}

// --- connector deployments -----------
//
// Helpers carry the queryGate prefix (lane-local to this file).

// queryGateK is every query's k (and page size): large enough that one
// result or page holds the whole loaded population.
const queryGateK = 50

// queryGateCallTimeout bounds every call that wires an embedder which never
// answers (testkit.BlockingEmbedder, never released): an embedder call the
// gate should have prevented fails at this deadline instead of hanging.
const queryGateCallTimeout = 30 * time.Second

// queryGateUnknownMode is a mode value outside the RetrievalMode enum.
const queryGateUnknownMode = coretype.RetrievalMode("no-such-mode")

// queryGateChecker is a core.AvailabilityChecker answering the real
// projection (availability.QueryVerdictOf) of st, counting its calls.
type queryGateChecker struct {
	st    availability.Status
	calls int
}

func (c *queryGateChecker) QueryVerdict(context.Context) availability.QueryVerdict {
	c.calls++
	return availability.QueryVerdictOf(c.st)
}

// queryGateState is one availability state: the Status the aggregator
// builds for it, the expected refusal reason for unserved modes,
// and whether a connector deployment still serves browse
// and lexical in it.
type queryGateState struct {
	name            string
	st              availability.Status
	reason          string
	connectorServes bool
}

// queryGateUpgrade is the upgrade-in-progress state's progress row.
var queryGateUpgrade = availability.UpgradeStateRow{InProgress: true, Done: 4, Total: 10}

// queryGateStatus aggregates one state: up probes except those overridden.
func queryGateStatus(db, embedder, chunker availability.ProbeResult, upgrade availability.UpgradeProbeResult, semanticOff ...bool) availability.Status {
	return availability.Aggregate(db, embedder, chunker, availability.ProbeResult{Up: true}, upgrade, semanticOff...)
}

var (
	queryGateUp           = availability.ProbeResult{Up: true}
	queryGateNoUpgrade    = availability.UpgradeProbeResult{}
	queryGateOperationalS = queryGateStatus(queryGateUp, queryGateUp, queryGateUp, queryGateNoUpgrade)
	queryGateSemanticOff  = queryGateStatus(queryGateUp, availability.ProbeResult{}, availability.ProbeResult{}, queryGateNoUpgrade, true)
	queryGateEmbedderDown = queryGateStatus(queryGateUp, availability.ProbeResult{Reason: availability.ReasonEmbedderDown}, queryGateUp, queryGateNoUpgrade)
)

// queryGateStates are the table's states, each checked against its premise.
func queryGateStates(t *testing.T) []queryGateState {
	t.Helper()
	states := []queryGateState{
		{name: "semantic search off", st: queryGateSemanticOff, reason: availability.ReasonSemanticSearchOff},
		{name: "off database down", reason: availability.ReasonDatabaseUnavailable,
			st: queryGateStatus(availability.ProbeResult{Reason: availability.ReasonDatabaseUnavailable}, queryGateUp, queryGateUp, queryGateNoUpgrade, true)},
		{name: "off upgrade", reason: availability.FormatUpgradeReason(queryGateUpgrade.AsProgress()),
			st: queryGateStatus(queryGateUp, queryGateUp, queryGateUp, availability.UpgradeProbeResult{Row: queryGateUpgrade}, true)},
		{name: "embedder down", st: queryGateEmbedderDown, reason: availability.ReasonEmbedderDown, connectorServes: true},
		{name: "database down", reason: availability.ReasonDatabaseUnavailable,
			st: queryGateStatus(availability.ProbeResult{Reason: availability.ReasonDatabaseUnavailable}, queryGateUp, queryGateUp, queryGateNoUpgrade)},
		{name: "upgrade in progress", reason: availability.FormatUpgradeReason(queryGateUpgrade.AsProgress()),
			st: queryGateStatus(queryGateUp, queryGateUp, queryGateUp, availability.UpgradeProbeResult{Row: queryGateUpgrade})},
		{name: "chunker down",
			st: queryGateStatus(queryGateUp, queryGateUp, availability.ProbeResult{Reason: availability.ReasonChunkerDown}, queryGateNoUpgrade)},
	}
	for _, s := range states {
		v := availability.QueryVerdictOf(s.st)
		wantReason := s.reason
		if s.st.SemanticSearch != nil && s.st.Query.State == availability.StateOperational {
			wantReason = ""
		}
		want := availability.QueryVerdict{Reason: wantReason, Refuse: wantReason != "", EmbedderOnlyOutage: s.connectorServes, SemanticSearchOff: s.st.SemanticSearch != nil}
		if v != want {
			t.Fatalf("premise: state %q aggregates to verdict %+v, want %+v", s.name, v, want)
		}
	}
	return states
}

// queryGateKind is one deployment kind of the table: the decision the call
// passes and the deployment-kind option (none for "no kind supplied").
type queryGateKind struct {
	name      string
	vis       core.Visibility
	opts      []core.QueryOption
	connector bool
}

// queryGateStandup is the decision an enforced connector deployment's
// accepted caller reads under in the table: the loaded conversation only.
var queryGateStandup = core.RestrictedVisibility([]core.ConversationKey{{Source: testkit.SourceSlackfake, Scope: testkit.ChannelRecallStandup}})

var queryGateKinds = []queryGateKind{
	{name: "open", vis: testkit.OpenVisibility, opts: []core.QueryOption{core.WithDeploymentKind(core.DeploymentOpen)}},
	{name: "connector enforced", vis: queryGateStandup, opts: []core.QueryOption{core.WithDeploymentKind(core.DeploymentConnector)}, connector: true},
	// Disabled mode carries the unrestricted decision but is a connector
	// deployment.
	{name: "connector disabled", vis: testkit.OpenVisibility, opts: []core.QueryOption{core.WithDeploymentKind(core.DeploymentConnector)}, connector: true},
	// No kind supplied, under the restricted decision an enforced caller
	// would carry: the kind is never inferred from the decision.
	{name: "no kind supplied", vis: queryGateStandup},
}

// queryGateRequest is one request of the table. connectorServes: a
// connector deployment serves it while the embedder alone is down (its
// effective mode is browse or lexical). chunkLeg: a served result
// carries the standup chunk envelope. caller is the declaration (none in
// the table).
type queryGateRequest struct {
	name            string
	text            string
	mode            coretype.RetrievalMode
	connectorServes bool
	chunkLeg        bool
	unknown         bool
	caller          core.CallerDeclaration
}

var queryGateRequests = []queryGateRequest{
	{name: "browse (no text)", mode: coretype.RetrievalModeBrowse, connectorServes: true},
	{name: "lexical", text: testkit.TokenChunkable, mode: coretype.RetrievalModeLexical, connectorServes: true, chunkLeg: true},
	{name: "semantic", text: testkit.TokenChunkable, mode: coretype.RetrievalModeSemantic},
	{name: "hybrid", text: testkit.TokenChunkable, mode: coretype.RetrievalModeHybrid},
	{name: "text with unspecified mode", text: testkit.TokenChunkable, mode: coretype.RetrievalModeUnspecified},
	{name: "semantic mode with empty text", mode: coretype.RetrievalModeSemantic, connectorServes: true},
	{name: "unknown mode", text: testkit.TokenChunkable, mode: queryGateUnknownMode, unknown: true},
}

// queryGateEntry is one query entry point: it runs req and reports the
// delivered envelopes, whether anything (envelopes or a page) was
// delivered, and the error.
type queryGateEntry struct {
	name string
	run  func(ctx context.Context, h *testkit.Handle, req queryGateRequest, vis core.Visibility, opts ...core.QueryOption) ([]coretype.Envelope, bool, error)
}

var queryGateEntries = []queryGateEntry{
	{"Query", func(ctx context.Context, h *testkit.Handle, req queryGateRequest, vis core.Visibility, opts ...core.QueryOption) ([]coretype.Envelope, bool, error) {
		envs, err := core.Query(ctx, h.Store, core.QueryRequest{K: queryGateK, Text: req.text, Mode: req.mode, Caller: req.caller}, vis, opts...)
		return envs, envs != nil, err
	}},
	{"QueryPage", func(ctx context.Context, h *testkit.Handle, req queryGateRequest, vis core.Visibility, opts ...core.QueryOption) ([]coretype.Envelope, bool, error) {
		p, err := core.QueryPage(ctx, h.Store, core.PageRequest{K: queryGateK, KHasValue: true, Text: req.text, Mode: req.mode, Caller: req.caller}, vis, opts...)
		if p == nil {
			return nil, false, err
		}
		return p.Results, true, err
	}},
}

// queryGateLoad loads the testkit.ChannelRecallStandup corpus with the fake embedder,
// embeds it and drains the chunk queue, so a lexical query for
// testkit.TokenChunkable reaches the standup chunk.
func queryGateLoad(t *testing.T) *testkit.Handle {
	t.Helper()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	h := testkit.Load(t, testkit.Options{
		Channels: []string{testkit.ChannelRecallStandup},
		Embedder: &testkit.EmbedderOptions{Kind: testkit.EmbedderFake, ConceptTable: ct},
		Drain:    &testkit.DrainOptions{Mode: testkit.DrainFull},
	})
	testkit.DrainChunkQueue(t, h)
	return h
}

// queryGateEmbedCalls is every embed call b recorded.
func queryGateEmbedCalls(b *testkit.BlockingEmbedder) int64 {
	return b.EmbedCalls() + b.EmbedOneCalls()
}

// TestQueryRefusal_DeploymentStateRequestTable is the connector-deployment
// gate table: deployment kind x state x request x entry
// point, one named case each (see the file comment). Served cells equal
// the same query with the gate operational; while the query path is down
// the wired embedder never answers and must record zero calls.
func TestQueryRefusal_DeploymentStateRequestTable(t *testing.T) {
	t.Parallel()
	h := queryGateLoad(t)
	states := queryGateStates(t)

	for _, kind := range queryGateKinds {
		for _, entry := range queryGateEntries {
			for _, req := range queryGateRequests {
				// The same query with the gate operational: the result a
				// served degraded cell must equal.
				var baseline []coretype.Envelope
				if !req.unknown {
					op := &queryGateChecker{st: queryGateOperationalS}
					opts := append([]core.QueryOption{core.WithEmbedder(h.Embedder), core.WithAvailability(op)}, kind.opts...)
					envs, _, err := entry.run(context.Background(), h, req, kind.vis, opts...)
					if err != nil || len(envs) == 0 {
						t.Fatalf("premise: %s/%s/%s with the gate operational: %d envelope(s), err %v; want results",
							kind.name, entry.name, req.name, len(envs), err)
					}
					if req.chunkLeg && !slices.ContainsFunc(envs, testkit.IsChunkEnvelope) {
						t.Fatalf("premise: %s/%s/%s with the gate operational delivered no chunk envelope", kind.name, entry.name, req.name)
					}
					baseline = envs
				}
				for _, st := range states {
					t.Run(kind.name+"/"+st.name+"/"+req.name+"/"+entry.name, func(t *testing.T) {
						down := st.reason != ""
						checker := &queryGateChecker{st: st.st}
						opts := []core.QueryOption{core.WithAvailability(checker)}
						var blocked *testkit.BlockingEmbedder
						if down {
							blocked = testkit.NewBlockingEmbedder(h.Embedder)
							opts = append(opts, core.WithEmbedder(blocked))
						} else {
							opts = append(opts, core.WithEmbedder(h.Embedder))
						}
						opts = append(opts, kind.opts...)
						ctx, cancel := context.WithTimeout(context.Background(), queryGateCallTimeout)
						defer cancel()
						envs, delivered, err := entry.run(ctx, h, req, kind.vis, opts...)

						if blocked != nil {
							if n := queryGateEmbedCalls(blocked); n != 0 {
								t.Errorf("the embedder was called %d time(s) while the query path is down", n)
							}
						}
						wantCalls := 1
						switch {
						case req.unknown && (!down || entry.name == "QueryPage"):
							// QueryPage resolves the mode before the
							// gate; core.Query gates first, so it reaches
							// the mode check only while operational.
							if !errors.Is(err, core.ErrUnknownMode) {
								t.Fatalf("err = %v (%T), want *core.UnknownModeError", err, err)
							}
							var unknown *core.UnknownModeError
							if !errors.As(err, &unknown) || unknown.Mode != queryGateUnknownMode {
								t.Fatalf("err = %v, want *core.UnknownModeError naming %q", err, queryGateUnknownMode)
							}
							if errors.Is(err, core.ErrQueryRefused) {
								t.Fatal("an unknown mode must not be an availability refusal")
							}
							if delivered {
								t.Fatal("an unknown mode delivered envelopes or a page")
							}
							if entry.name == "QueryPage" {
								wantCalls = 0
							}
						case !down || (req.connectorServes && ((kind.connector && st.connectorServes) ||
							(st.st.SemanticSearch != nil && st.st.Query.State == availability.StateOperational))):
							if err != nil {
								t.Fatalf("err = %v, want served", err)
							}
							if len(envs) == 0 {
								t.Fatal("served: no envelopes")
							}
							if !reflect.DeepEqual(envs, baseline) {
								t.Fatalf("served result differs from the same query with the gate operational:\n got %+v\nwant %+v", envs, baseline)
							}
							if req.chunkLeg && !slices.ContainsFunc(envs, testkit.IsChunkEnvelope) {
								t.Fatal("served query delivered no chunk envelope")
							}
						default:
							refusal := asRefusal(t, err)
							if refusal.Reason != st.reason {
								t.Fatalf("reason = %q, want %q (byte for byte)", refusal.Reason, st.reason)
							}
							if delivered {
								t.Fatal("a refused query delivered envelopes or a page")
							}
							if entry.name == "QueryPage" && !testkit.WellFormedRequestID(refusal.RequestID) {
								t.Fatalf("QueryPage refusal RequestID = %q, want a fresh v4 UUID", refusal.RequestID)
							}
							if entry.name == "Query" && refusal.RequestID != "" {
								t.Fatalf("bare Query refusal RequestID = %q, want empty", refusal.RequestID)
							}
						}
						if checker.calls != wantCalls {
							t.Fatalf("availability checker consulted %d time(s), want %d", checker.calls, wantCalls)
						}
					})
				}
			}
		}
	}
}

// queryGateTransitions covers the unchanged connector outage and off in both
// deployment kinds, starting each chain with semantic search on.
var queryGateTransitions = []struct {
	name   string
	kind   core.DeploymentKind
	st     availability.Status
	reason string
}{
	{"connector embedder down", core.DeploymentConnector, queryGateEmbedderDown, availability.ReasonEmbedderDown},
	{"connector off", core.DeploymentConnector, queryGateSemanticOff, availability.ReasonSemanticSearchOff},
	{"open off", core.DeploymentOpen, queryGateSemanticOff, availability.ReasonSemanticSearchOff},
}

// Cursors minted while on keep their modes, request IDs and logging rules
// through off or a connector embedder outage, and can resume on recovery.
func TestQueryRefusal_AvailabilityContinuations(t *testing.T) {
	t.Parallel()
	h := queryGateLoad(t)

	cases := []struct {
		mode   coretype.RetrievalMode
		text   string
		served bool
	}{
		{coretype.RetrievalModeBrowse, "", true},
		{coretype.RetrievalModeLexical, testkit.TokenChunkable, true},
		{coretype.RetrievalModeSemantic, testkit.TokenChunkable, false},
		{coretype.RetrievalModeHybrid, testkit.TokenChunkable, false},
		{coretype.RetrievalModeUnspecified, testkit.TokenChunkable, false},
	}
	for _, transition := range queryGateTransitions {
		kindOpt := core.WithDeploymentKind(transition.kind)
		for _, c := range cases {
			t.Run(transition.name+"/"+string(c.mode), func(t *testing.T) {
				gate := &queryGateChecker{st: queryGateOperationalS}
				page1, err := core.QueryPage(context.Background(), h.Store, core.PageRequest{
					K: 1, KHasValue: true, Text: c.text, Mode: c.mode, MaxTotal: 3,
				}, testkit.OpenVisibility, core.WithEmbedder(h.Embedder), core.WithAvailability(gate), kindOpt)
				if err != nil {
					t.Fatalf("fresh page under the operational gate: %v", err)
				}
				if !page1.HasMore || page1.NextCursor == nil || page1.RequestID == nil || !testkit.WellFormedRequestID(*page1.RequestID) {
					t.Fatalf("premise: fresh page must continue with a request id; HasMore=%v cursor_nil=%v id=%v",
						page1.HasMore, page1.NextCursor == nil, page1.RequestID)
				}
				wantID := *page1.RequestID

				gate.st = transition.st
				beforeLog := readQueryLog(t, h.Store)
				beforeResults := countQueryResults(t, h.Store)
				blocked := testkit.NewBlockingEmbedder(h.Embedder)
				ctx, cancel := context.WithTimeout(context.Background(), queryGateCallTimeout)
				defer cancel()
				// A core continuation takes its mode and text from the cursor,
				// even if a surface passes conflicting fresh-query fields.
				override := coretype.RetrievalModeLexical
				if c.served {
					override = coretype.RetrievalModeSemantic
				}
				page2, err := core.QueryPage(ctx, h.Store, core.PageRequest{Cursor: *page1.NextCursor, Mode: override, Text: testkit.TokenChunkable},
					testkit.OpenVisibility, core.WithEmbedder(blocked), core.WithAvailability(gate), kindOpt)
				if n := queryGateEmbedCalls(blocked); n != 0 {
					t.Errorf("the embedder was called %d time(s) while it is down", n)
				}
				if c.served {
					if err != nil {
						t.Fatalf("degraded %s continuation: %v, want served", c.mode, err)
					}
					if len(page2.Results) == 0 {
						t.Fatalf("degraded %s continuation: empty page", c.mode)
					}
					if page2.RequestID == nil || *page2.RequestID != wantID {
						t.Fatalf("degraded %s continuation: RequestID = %v, want the chain's %q", c.mode, page2.RequestID, wantID)
					}
					return
				}
				if page2 != nil {
					t.Fatalf("refused %s continuation returned a page", c.mode)
				}
				if after := readQueryLog(t, h.Store); !reflect.DeepEqual(after, beforeLog) {
					t.Fatal("a refused continuation changed the query log")
				}
				if after := countQueryResults(t, h.Store); after != beforeResults {
					t.Fatalf("a refused continuation changed result rows from %d to %d", beforeResults, after)
				}
				refusal := asRefusal(t, err)
				if refusal.Reason != transition.reason {
					t.Fatalf("reason = %q, want %q", refusal.Reason, transition.reason)
				}
				if refusal.RequestID != wantID {
					t.Fatalf("RequestID = %q, want the cursor's %q verbatim", refusal.RequestID, wantID)
				}

				// The embedder back: the refused cursor, replayed unchanged,
				// is served and continues the chain's request_id.
				gate.st = queryGateOperationalS
				resumed, err := core.QueryPage(context.Background(), h.Store, core.PageRequest{Cursor: *page1.NextCursor},
					testkit.OpenVisibility, core.WithEmbedder(h.Embedder), core.WithAvailability(gate), kindOpt)
				if err != nil {
					t.Fatalf("%s continuation replayed after recovery: %v, want served", c.mode, err)
				}
				if len(resumed.Results) == 0 {
					t.Fatalf("%s continuation replayed after recovery: empty page", c.mode)
				}
				if resumed.RequestID == nil || *resumed.RequestID != wantID {
					t.Fatalf("%s continuation replayed after recovery: RequestID = %v, want the chain's %q", c.mode, resumed.RequestID, wantID)
				}
			})
		}
	}
}

// A fresh refusal carries a new request ID outside Error(), logs its exact
// reason once, and writes no successful query results.
func TestQueryRefusal_AvailabilityFreshRefusalLogged(t *testing.T) {
	t.Parallel()
	h := queryGateLoad(t)
	for _, transition := range queryGateTransitions {
		t.Run(transition.name, func(t *testing.T) {
			before := len(readQueryLog(t, h.Store))

			gate := &queryGateChecker{st: transition.st}
			blocked := testkit.NewBlockingEmbedder(h.Embedder)
			ctx, cancel := context.WithTimeout(context.Background(), queryGateCallTimeout)
			defer cancel()
			p, err := core.QueryPage(ctx, h.Store, core.PageRequest{K: queryGateK, KHasValue: true, Text: testkit.TokenChunkable, Mode: coretype.RetrievalModeSemantic},
				testkit.OpenVisibility, core.WithEmbedder(blocked), core.WithAvailability(gate),
				core.WithDeploymentKind(transition.kind), core.WithQueryLogging(true))
			if p != nil {
				t.Fatal("a refused query returned a page")
			}
			refusal := asRefusal(t, err)
			if refusal.Reason != transition.reason {
				t.Fatalf("reason = %q, want %q", refusal.Reason, transition.reason)
			}
			if !testkit.WellFormedRequestID(refusal.RequestID) {
				t.Fatalf("RequestID = %q, want a fresh v4 UUID", refusal.RequestID)
			}
			if containsQR(refusal.Error(), refusal.RequestID) {
				t.Fatalf("Error()=%q must NOT contain the request id", refusal.Error())
			}
			if n := queryGateEmbedCalls(blocked); n != 0 {
				t.Errorf("the embedder was called %d time(s) while it is down", n)
			}

			rows := readQueryLog(t, h.Store)
			if len(rows) != before+1 {
				t.Fatalf("query_log went from %d to %d row(s), want one refused row", before, len(rows))
			}
			row := rows[len(rows)-1]
			if !row.Refused || row.RequestID != refusal.RequestID || !row.RefusalReason.Valid || row.RefusalReason.String != transition.reason {
				t.Fatalf("query_log row = {refused %v, request_id %q, reason %v}, want {true, %q, %q}",
					row.Refused, row.RequestID, row.RefusalReason, refusal.RequestID, transition.reason)
			}
			if !row.ResultCount.Valid || row.ResultCount.Int64 != 0 || !row.HasMore.Valid || row.HasMore.Bool || len(readQueryResults(t, h.Store, row.ID)) != 0 {
				t.Fatal("a fresh refusal logged successful results or more pages")
			}
		})
	}
}

// TestQueryRefusal_AvailabilityCallerChecksFirst: on deployments
// resolved from a real state directory over the JSONL fixture, with the
// embedder down or semantic search off, the caller checks decide before the
// availability gate, through the gated decision every surface passes and
// the resolved deployment's kind. In the enforced deployment an
// undeclared caller and an unrecognized one get exactly their caller
// refusal for lexical and semantic, never results and never the
// availability reason, and the availability gate is never consulted. The
// accepted bot (the control), and in the disabled deployment every
// caller, gets lexical results and the availability refusal for semantic.
func TestQueryRefusal_AvailabilityCallerChecksFirst(t *testing.T) {
	t.Parallel()
	h := testkit.Load(t, testkit.Options{JSONL: &testkit.JSONLOptions{}})
	conn := testkit.ConnectorsSingle(h.JSONL.Path)
	resolve := func(vis testkit.VisibilityFixture, disabled bool) core.Deployment {
		t.Helper()
		conn.Write(t, h.StateDir)
		vis.Write(t, h.StateDir)
		d := resolveCLID(t, h.StateDir)
		if d.Kind != core.DeploymentConnector || d.VisibilityConfigMissing || d.EnforcementDisabled() != disabled {
			t.Fatalf("premise: resolved to %q (missing %v, disabled %v), want a connector deployment (disabled %v)",
				d.Kind, d.VisibilityConfigMissing, d.EnforcementDisabled(), disabled)
		}
		d.Clock = h.JSONL.Clock
		return d
	}
	declare := func(e testkit.CallerRosterEntry) core.CallerDeclaration {
		if e.Declares == testkit.RosterDeclaresNothing {
			return core.CallerDeclaration{}
		}
		return core.DeclareCaller(e.Poster)
	}
	visible := testkit.RosterBotFresh.VisibleTokens()
	if len(visible) == 0 {
		t.Fatal("premise: the fresh bot sees no conversation")
	}
	lexicalText := visible[0]

	type rowCF struct {
		name   string
		entry  testkit.CallerRosterEntry
		d      core.Deployment
		refuse string // the caller refusal; empty when the caller proceeds
	}
	var rows []rowCF
	for _, e := range []testkit.CallerRosterEntry{testkit.RosterNothingDeclared, testkit.RosterUnknownPoster, testkit.RosterBotFresh} {
		rows = append(rows, rowCF{name: "enforced/" + e.Name, entry: e, d: resolve(e.Visibility(), false), refuse: e.Refusal})
	}
	if rows[0].refuse != core.RefusalCallerIdentityMissing || rows[1].refuse != core.RefusalCallerNotRecognized || rows[2].refuse != "" {
		t.Fatalf("premise: roster refusals %q, %q, %q", rows[0].refuse, rows[1].refuse, rows[2].refuse)
	}
	disabled := resolve(testkit.VisibilityDisabled(), true)
	for _, e := range []testkit.CallerRosterEntry{testkit.RosterNothingDeclared, testkit.RosterUnknownPoster, testkit.RosterBotFresh} {
		rows = append(rows, rowCF{name: "disabled/" + e.Name, entry: e, d: disabled})
	}

	for _, transition := range queryGateTransitions {
		if transition.kind != core.DeploymentConnector {
			continue
		}
		for _, r := range rows {
			for _, entry := range queryGateEntries {
				for _, req := range []queryGateRequest{
					{name: "lexical", text: lexicalText, mode: coretype.RetrievalModeLexical, connectorServes: true, caller: declare(r.entry)},
					{name: "semantic", text: lexicalText, mode: coretype.RetrievalModeSemantic, caller: declare(r.entry)},
				} {
					t.Run(transition.name+"/"+r.name+"/"+req.name+"/"+entry.name, func(t *testing.T) {
						gate := &queryGateChecker{st: transition.st}
						blocked := testkit.NewBlockingEmbedder(h.Embedder)
						ctx, cancel := context.WithTimeout(context.Background(), queryGateCallTimeout)
						defer cancel()
						envs, delivered, err := entry.run(ctx, h, req, core.GatedVisibility(r.d),
							core.WithEmbedder(blocked), core.WithAvailability(gate), core.WithDeploymentKind(r.d.Kind))
						if n := queryGateEmbedCalls(blocked); n != 0 {
							t.Errorf("the embedder was called %d time(s) while it is down", n)
						}
						switch {
						case r.refuse != "":
							var echoes []string
							if r.entry.Declares == testkit.RosterDeclaresPoster {
								echoes = []string{r.entry.Poster}
							}
							assertAccessRefusalA(t, err, r.refuse, core.AccessRefusalCaller, echoes)
							if errors.Is(err, core.ErrQueryRefused) {
								t.Fatal("a refused caller got the availability refusal")
							}
							if delivered {
								t.Fatal("a refused caller got results")
							}
							if gate.calls != 0 {
								t.Fatalf("the availability gate was consulted %d time(s) before the caller refusal", gate.calls)
							}
						case req.connectorServes:
							if err != nil || len(envs) == 0 {
								t.Fatalf("degraded lexical: %d envelope(s), err %v; want results", len(envs), err)
							}
							if gate.calls != 1 {
								t.Fatalf("availability gate consulted %d time(s), want 1", gate.calls)
							}
						default:
							if refusal := asRefusal(t, err); refusal.Reason != transition.reason {
								t.Fatalf("reason = %q, want %q", refusal.Reason, transition.reason)
							}
							if delivered {
								t.Fatal("a refused query delivered results")
							}
						}
					})
				}
			}
		}
	}
}

// Invalid page parameters and cursor decoding still precede availability.
func TestQueryRefusal_SemanticOffValidationPrecedesGate(t *testing.T) {
	t.Parallel()
	h := queryGateLoad(t)
	for _, tc := range []struct {
		name        string
		req         core.PageRequest
		wantError   string
		cursorError bool
	}{
		{name: "invalid page size", req: core.PageRequest{K: core.MaxK + 1, KHasValue: true, Text: testkit.TokenChunkable},
			wantError: fmt.Sprintf("--k: must be <= %d (got %d)", core.MaxK, core.MaxK+1)},
		{name: "invalid total", req: core.PageRequest{MaxTotal: -1, Text: testkit.TokenChunkable}, wantError: "--max-total: must be >= 1 (got -1)"},
		{name: "malformed cursor", req: core.PageRequest{Cursor: testkit.InvalidCursorMalformed}, cursorError: true},
		{name: "page validation before malformed cursor", req: core.PageRequest{Cursor: testkit.InvalidCursorMalformed, K: 0, KHasValue: true},
			wantError: "--k: must be >= 1 (got 0)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gate := &queryGateChecker{st: queryGateSemanticOff}
			blocked := testkit.NewBlockingEmbedder(h.Embedder)
			ctx, cancel := context.WithTimeout(context.Background(), queryGateCallTimeout)
			defer cancel()
			p, err := core.QueryPage(ctx, h.Store, tc.req, testkit.OpenVisibility,
				core.WithAvailability(gate), core.WithEmbedder(blocked), core.WithDeploymentKind(core.DeploymentOpen))
			if p != nil || err == nil || errors.Is(err, core.ErrQueryRefused) {
				t.Fatalf("page = %+v, error = %v; want the earlier validation error", p, err)
			}
			if tc.cursorError {
				var cursor *core.CursorError
				if !errors.As(err, &cursor) || cursor.Kind != core.CursorErrMalformed {
					t.Fatalf("error = %v (%T), want malformed cursor", err, err)
				}
			} else if err.Error() != tc.wantError {
				t.Fatalf("error = %q, want %q", err, tc.wantError)
			}
			if gate.calls != 0 || queryGateEmbedCalls(blocked) != 0 {
				t.Fatalf("invalid request reached availability (%d calls) or the embedder (%d calls)", gate.calls, queryGateEmbedCalls(blocked))
			}
		})
	}
}
