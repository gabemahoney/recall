package core_test

// Tests: SR-8 query-refusal gate consistency across the four modes
// (t3.o7w.kh.r3.xb).
//
// Property: with the availability provider seeded down (fixed reason),
// every mode — semantic, lexical, hybrid, browse — refuses with the
// SAME reason via *core.QueryRefusalError. Byte-identity of the
// operator-facing string is the SR-8 no-partial-degradation invariant.
//
// Symmetric operational case: with the provider seeded operational,
// all four modes reach the store (browse pulls back items; the ranked
// modes execute their pipeline against the loaded fixture corpus and
// return the same non-nil envelope slice they would return without the
// gate wired at all).
//
// SR-10: reason strings and query text come through testkit-exported
// constants; no bare literals outside testkit.

import (
	"context"
	"errors"
	"testing"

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

// allFourModes enumerates every retrieval mode the SR-8 gate must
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
		envs, err := core.Query(context.Background(), nil, requestForMode(m), core.WithAvailability(stub))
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
				_, err := core.Query(context.Background(), nil, requestForMode(m), core.WithAvailability(stub))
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
		core.QueryRequest{K: 3, Mode: coretype.RetrievalModeBrowse},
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
// option preserves the pre-gate behaviour so existing E1–E7 tests
// stay green. Browse over the fixture corpus succeeds without any
// availability wiring at all.
func TestQueryRefusal_NoProviderSkipsGate(t *testing.T) {
	t.Parallel()
	h := testkit.Load(t)

	envs, err := core.Query(context.Background(), h.Store,
		core.QueryRequest{K: 3, Mode: coretype.RetrievalModeBrowse})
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
	e := &core.QueryRefusalError{Reason: availability.ReasonTailDown}
	msg := e.Error()
	if msg == "" {
		t.Fatal("QueryRefusalError.Error(): empty string")
	}
	if !containsQR(msg, availability.ReasonTailDown) {
		t.Fatalf("Error()=%q must contain reason %q", msg, availability.ReasonTailDown)
	}
	if !errors.Is(e, core.ErrQueryRefused) {
		t.Fatal("QueryRefusalError must unwrap to ErrQueryRefused")
	}
}

// --- SR-2.3 request-id on refusals (t3.vfd.1g.27.54) --------------------
//
// QueryPage stamps QueryRefusalError.RequestID after its Query call
// returns a refusal: the freshly minted id on a fresh query, the decoded
// cursor id (possibly empty) on a continuation. checkAvailabilityGate /
// bare core.Query never populate it. The id is ADJACENT metadata —
// Reason stays byte-identical and Error() never renders the id. These
// tests pin all four of those facts; the pre-existing refusal tests above
// remain the byte-identity-across-modes acceptance witness and are left
// untouched.

// uuidV4Lowercase reports whether s is a canonical lowercase RFC 4122
// version-4 UUID (8-4-4-4-12 hex, version nibble 4, variant nibble in
// 8..b). Matches newRequestID's output contract without importing a UUID
// dependency the repo deliberately omits.
func uuidV4Lowercase(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i, c := range s {
		switch i {
		case 8, 13, 18, 23:
			if c != '-' {
				return false
			}
		case 14: // version nibble
			if c != '4' {
				return false
			}
		case 19: // variant nibble: 8, 9, a, or b
			if c != '8' && c != '9' && c != 'a' && c != 'b' {
				return false
			}
		default:
			isHex := (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')
			if !isHex {
				return false
			}
		}
	}
	return true
}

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

	_, err := core.QueryPage(context.Background(), nil, req, core.WithAvailability(stub))
	refusal := asRefusal(t, err)

	if !uuidV4Lowercase(refusal.RequestID) {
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
		core.QueryRequest{K: 3, Mode: coretype.RetrievalModeBrowse},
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
	}, core.WithAvailability(gate))
	if err != nil {
		t.Fatalf("fresh page under operational gate: unexpected err %v", err)
	}
	if !page1.HasMore || page1.NextCursor == nil {
		t.Fatalf("fresh page: want HasMore with a cursor to continue; HasMore=%v cursor_nil=%v",
			page1.HasMore, page1.NextCursor == nil)
	}
	if page1.RequestID == nil || !uuidV4Lowercase(*page1.RequestID) {
		t.Fatalf("fresh page: RequestID must be a non-nil v4 UUID, got %v", page1.RequestID)
	}
	wantID := *page1.RequestID

	// Flip the SAME gate to refusing and continue the chain.
	gate.reason = availability.ReasonEmbedderDown
	gate.refuse = true
	_, err = core.QueryPage(context.Background(), h.Store,
		core.PageRequest{Cursor: *page1.NextCursor},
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

	stub := &stubAvailability{reason: availability.ReasonTailDown, refuse: true}
	_, err = core.QueryPage(context.Background(), nil,
		core.PageRequest{Cursor: preFeature},
		core.WithAvailability(stub))
	refusal := asRefusal(t, err)

	if refusal.RequestID != "" {
		t.Fatalf("pre-feature cursor continuation refusal: RequestID = %q, want empty", refusal.RequestID)
	}
	if refusal.Reason != availability.ReasonTailDown {
		t.Fatalf("pre-feature cursor continuation refusal: Reason = %q, want %q",
			refusal.Reason, availability.ReasonTailDown)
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
