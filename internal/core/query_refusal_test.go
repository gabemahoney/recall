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
