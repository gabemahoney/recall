package core

// Unit tests for the SR-5.3 recency-bias decay stage (ticket
// t3.o7w.8b.og.7u). Pure-algorithmic pins: no store, no embedder, no
// filter — every test drives decayFactor / applyRecencyDecay directly on
// synthetic envelopes with fixed timestamps and reference times.
//
// SR-10.1 note (mirrors the fusion_test header): synthetic numeric
// ItemIDs, ages, and half-lives used here are NOT corpus literals. The
// literal ban covers corpus text / external IDs / channel names / query
// strings; pure-math tables of int64 IDs and float64 knobs are outside
// that ban and precedented by fusion_test.go / cursor_test.go.
//
// In-package (package core) so tests reference decayFactor,
// applyRecencyDecay, smallestConstituentID, hoursPerDay, and the
// cursor codec directly — the file header on decay.go pins these as
// the "tests exercise the formula and sentinel from inside the
// package" seam.

import (
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
)

// approxEqDecay is a float comparator matching the fusion-test tolerance
// (a relative 1e-12 epsilon). math.Pow with fractional exponents can
// produce inputs that differ from a naïve product-of-powers by ULPs, so
// exact equality is not appropriate here; 1e-12 is orders of magnitude
// tighter than any decay-parameter drift the tests care about.
func approxEqDecay(a, b float64) bool {
	if a == b {
		return true
	}
	d := math.Abs(a - b)
	if d < 1e-12 {
		return true
	}
	m := math.Max(math.Abs(a), math.Abs(b))
	if m == 0 {
		return false
	}
	return d/m < 1e-12
}

// envDecay builds a minimal envelope with a fixed timestamp, starting
// score, and a single Constituent whose ItemID is the given synthetic
// id. Keeping all fields explicit means a test that mutates one field
// (e.g. adds a second constituent for the tiebreak test) does so at the
// call site, not by editing this helper.
func envDecay(id int64, ts time.Time, score float64) coretype.Envelope {
	return coretype.Envelope{
		Constituents: []coretype.Constituent{{ItemID: id}},
		Timestamp:    ts,
		Score:        score,
	}
}

// expectedDecayScore is the closed-form expected value:
//
//	score * 2^(−age_in_days / half_life_days)
//
// Written out longhand (rather than calling decayFactor directly) so the
// test's expectation and the implementation cannot silently share a
// bug: any drift between this formula and decay.go's implementation
// fails the assertion.
func expectedDecayScore(score float64, newest, ref time.Time, halfLifeDays float64) float64 {
	ageDays := ref.Sub(newest).Hours() / hoursPerDay
	return score * math.Pow(2, -ageDays/halfLifeDays)
}

// TestDecayFactor_FormulaPrecision pins the closed-form value at at
// least three (age, half_life) pairs including fractional half-lives
// (0.5, 1.5). age=0 anchors the identity case (factor=1); age=halfLife
// anchors the 1/2 case; the fractional half-life pairs exercise the
// non-integer exponent path math.Pow follows.
func TestDecayFactor_FormulaPrecision(t *testing.T) {
	// Anchor "newest" at a fixed instant so ref = newest + ageDays walks
	// the age axis without any wall-clock read.
	newest := time.Date(2027, 6, 1, 12, 0, 0, 0, time.UTC)

	cases := []struct {
		name         string
		ageDays      float64
		halfLifeDays float64
		want         float64 // expected 2^(-ageDays/halfLifeDays)
	}{
		{"age=0 → factor=1 identity", 0, 1, 1.0},
		{"age=halfLife → factor=1/2", 3, 3, 0.5},
		{"age=2*halfLife → factor=1/4", 4, 2, 0.25},
		{"fractional halfLife 0.5, age=0.5 → factor=1/2", 0.5, 0.5, 0.5},
		{"fractional halfLife 0.5, age=1 → factor=1/4", 1, 0.5, 0.25},
		{"fractional halfLife 1.5, age=1.5 → factor=1/2", 1.5, 1.5, 0.5},
		{"fractional halfLife 1.5, age=0.75 → factor=2^(-0.5)", 0.75, 1.5, math.Pow(2, -0.5)},
		{"negative age (future timestamp) → factor>1", -2, 4, math.Pow(2, 0.5)},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			// ref = newest + ageDays * 24h. Using time.Duration so
			// fractional days round-trip through nanosecond precision.
			ref := newest.Add(time.Duration(tc.ageDays * hoursPerDay * float64(time.Hour)))
			got := decayFactor(newest, ref, tc.halfLifeDays)
			if !approxEqDecay(got, tc.want) {
				t.Fatalf("decayFactor(age=%v, halfLife=%v) = %.17g, want %.17g (diff %.3e)",
					tc.ageDays, tc.halfLifeDays, got, tc.want, got-tc.want)
			}
		})
	}
}

// TestApplyRecencyDecay_UsesInjectedReferenceTime proves the SR-5.3
// pure-function contract: applyRecencyDecay computes age against the
// SUPPLIED reference time and NEVER reads the wall clock.
//
// Construction: fixed newest timestamp, two distinct injected reference
// times separated by many days. Same envelope, same half-life, two
// calls, two different decayed scores — each matching the closed-form
// expectation. If the function secretly used time.Now() instead of the
// argument, both calls would produce identical scores (the wall clock
// does not change between them) and the assertion would fail.
func TestApplyRecencyDecay_UsesInjectedReferenceTime(t *testing.T) {
	newest := time.Date(2027, 3, 1, 0, 0, 0, 0, time.UTC)
	refA := newest.Add(2 * hoursPerDay * time.Hour)  // age = 2d
	refB := newest.Add(10 * hoursPerDay * time.Hour) // age = 10d
	const halfLife = 4.0
	const startScore = 1.0

	// Two independent envelope copies — applyRecencyDecay mutates in
	// place, so we cannot reuse the same slice across calls.
	envsA := []coretype.Envelope{envDecay(1, newest, startScore)}
	envsB := []coretype.Envelope{envDecay(1, newest, startScore)}

	outA := applyRecencyDecay(envsA, halfLife, refA, coretype.RetrievalModeLexical)
	outB := applyRecencyDecay(envsB, halfLife, refB, coretype.RetrievalModeLexical)

	wantA := expectedDecayScore(startScore, newest, refA, halfLife)
	wantB := expectedDecayScore(startScore, newest, refB, halfLife)

	if !approxEqDecay(outA[0].Score, wantA) {
		t.Errorf("refA score: got %.17g, want %.17g", outA[0].Score, wantA)
	}
	if !approxEqDecay(outB[0].Score, wantB) {
		t.Errorf("refB score: got %.17g, want %.17g", outB[0].Score, wantB)
	}
	if approxEqDecay(outA[0].Score, outB[0].Score) {
		t.Fatalf("refA and refB produced identical scores %.17g — implies decay ignored the ref arg",
			outA[0].Score)
	}
}

// TestApplyRecencyDecay_CrossPageDeterminism pins the E5+E6 chain
// invariant: the reference time frozen at page 1 (and round-tripped
// through the cursor) makes per-document decay scores identical on
// every page of the same cursor sequence — even if wall time advances
// arbitrarily between page fetches.
//
// The test doesn't drive a live Store; it exercises the two mechanisms
// that make cross-page determinism true:
//
//  1. The cursor codec round-trips ReferenceTime byte-identically —
//     asserted directly via EncodeCursor / DecodeCursor at nanosecond
//     precision.
//  2. applyRecencyDecay with a given (envs, halfLife, ref) produces the
//     same per-doc scores no matter how many times it is called or how
//     much (unread) wall time has elapsed — asserted by re-running the
//     decay stage against the decoded reference time and comparing the
//     resulting score map.
func TestApplyRecencyDecay_CrossPageDeterminism(t *testing.T) {
	// Page-1 frozen reference time. Nanosecond precision (not truncated
	// to seconds) so the round-trip below is meaningful.
	page1Ref := time.Date(2027, 5, 4, 9, 12, 34, 567890123, time.UTC)

	// A fixed newest-timestamp per doc so age(doc, page1Ref) is a
	// pinned quantity.
	base := page1Ref.Add(-30 * hoursPerDay * time.Hour) // 30 days before ref
	docs := []coretype.Envelope{
		envDecay(101, base.Add(1*hoursPerDay*time.Hour), 0.9),
		envDecay(102, base.Add(5*hoursPerDay*time.Hour), 0.7),
		envDecay(103, base.Add(20*hoursPerDay*time.Hour), 0.5),
	}
	const halfLife = 7.0
	const mode = coretype.RetrievalModeLexical

	// Page 1 decay: fresh copy, ref = page1Ref.
	page1Envs := cloneEnvs(docs)
	page1Out := applyRecencyDecay(page1Envs, halfLife, page1Ref, mode)
	page1Scores := map[int64]float64{}
	for _, e := range page1Out {
		page1Scores[e.Constituents[0].ItemID] = e.Score
	}

	// Simulate the pagination engine: page 1 encoded a cursor carrying
	// the frozen ReferenceTime; page N decodes it. Between the two,
	// wall time "advances" — we simulate that only by NOT reading the
	// clock; applyRecencyDecay never touches it.
	tok, err := EncodeCursor(&CursorPayload{
		Query:         NormalizedQuery{Mode: mode, HalfLifeDays: halfLife},
		ReferenceTime: page1Ref,
		Position:      KeysetPosition{ItemID: 101, SortKey: page1Out[0].Score},
		Delivered:     1,
	})
	if err != nil {
		t.Fatalf("EncodeCursor: %v", err)
	}
	decoded, err := DecodeCursor(tok)
	if err != nil {
		t.Fatalf("DecodeCursor: %v", err)
	}
	if !decoded.ReferenceTime.Equal(page1Ref) {
		t.Fatalf("cursor round-trip lost ref time precision: got %v, want %v",
			decoded.ReferenceTime, page1Ref)
	}
	// The E6 half-life field must also survive the round-trip; a caller
	// that mutated it mid-chain would produce non-deterministic decay.
	if decoded.Query.HalfLifeDays != halfLife {
		t.Fatalf("cursor round-trip lost HalfLifeDays: got %v, want %v",
			decoded.Query.HalfLifeDays, halfLife)
	}

	// Page N decay: fresh copy of the SAME docs, ref = decoded ref time.
	pageNEnvs := cloneEnvs(docs)
	pageNOut := applyRecencyDecay(pageNEnvs, decoded.Query.HalfLifeDays,
		decoded.ReferenceTime, mode)
	for _, e := range pageNOut {
		id := e.Constituents[0].ItemID
		want := page1Scores[id]
		if !approxEqDecay(e.Score, want) {
			t.Errorf("cross-page drift: doc %d page-N score=%.17g page-1 score=%.17g",
				id, e.Score, want)
		}
	}
	// Ordering must also match — decay is pure, so the sort must be
	// stable across pages.
	if len(page1Out) != len(pageNOut) {
		t.Fatalf("page-len mismatch: page1=%d pageN=%d", len(page1Out), len(pageNOut))
	}
	for i := range page1Out {
		if page1Out[i].Constituents[0].ItemID != pageNOut[i].Constituents[0].ItemID {
			t.Errorf("cross-page order drift at index %d: page1 id=%d pageN id=%d",
				i, page1Out[i].Constituents[0].ItemID,
				pageNOut[i].Constituents[0].ItemID)
		}
	}
}

// TestApplyRecencyDecay_PostFusionOrdering pins the post-decay ordering
// contract: with a suitable half-life, a more-recent document with a
// LOWER raw score outranks an older document with a HIGHER raw score.
// This is the SR-5.3 acceptance criterion — recency actively re-orders
// the ranked slice, not just re-weights it.
//
// Also pins that pure semantic and lexical modes decay their raw scores
// (they are decayed the same way hybrid post-fusion scores are — the
// stage runs the same math for every ranked mode).
func TestApplyRecencyDecay_PostFusionOrdering(t *testing.T) {
	ref := time.Date(2027, 8, 1, 0, 0, 0, 0, time.UTC)
	const halfLife = 3.0

	// Older doc: higher raw score, older timestamp.
	// Newer doc: lower raw score, newer timestamp.
	// Under halfLife=3d and a 20d age gap, the newer doc's decay factor
	// stays ~1 while the older doc's decays by 2^(-20/3) ≈ 0.010 —
	// enough to invert the order at any reasonable score ratio.
	older := envDecay(1, ref.Add(-25*hoursPerDay*time.Hour), 0.9)
	newer := envDecay(2, ref.Add(-2*hoursPerDay*time.Hour), 0.6)

	for _, mode := range []coretype.RetrievalMode{
		coretype.RetrievalModeHybrid,
		coretype.RetrievalModeSemantic,
		coretype.RetrievalModeLexical,
	} {
		mode := mode
		t.Run(string(mode), func(t *testing.T) {
			envs := []coretype.Envelope{older, newer} // input order: older first
			out := applyRecencyDecay(envs, halfLife, ref, mode)
			if len(out) != 2 {
				t.Fatalf("expected 2 envs, got %d", len(out))
			}
			// After decay, the newer doc must come first.
			if out[0].Constituents[0].ItemID != 2 {
				t.Errorf("post-decay order: got head id=%d, want 2 (newer wins)",
					out[0].Constituents[0].ItemID)
			}
			// And its decayed score must exceed the older doc's.
			if out[0].Score <= out[1].Score {
				t.Errorf("post-decay scores: head=%.6g tail=%.6g; want head > tail",
					out[0].Score, out[1].Score)
			}
			// Pure raw-score decay check: each envelope's Score must
			// match the closed-form product for its own age.
			wantOlder := expectedDecayScore(0.9, older.Timestamp, ref, halfLife)
			wantNewer := expectedDecayScore(0.6, newer.Timestamp, ref, halfLife)
			gotByID := map[int64]float64{
				out[0].Constituents[0].ItemID: out[0].Score,
				out[1].Constituents[0].ItemID: out[1].Score,
			}
			if !approxEqDecay(gotByID[1], wantOlder) {
				t.Errorf("older doc score: got %.17g want %.17g", gotByID[1], wantOlder)
			}
			if !approxEqDecay(gotByID[2], wantNewer) {
				t.Errorf("newer doc score: got %.17g want %.17g", gotByID[2], wantNewer)
			}
		})
	}
}

// TestApplyRecencyDecay_DisabledSentinel pins the halfLife<=0 no-op
// contract. Zero and negative half-lives return the input slice
// unchanged — same order, same scores, no re-sort side effect.
func TestApplyRecencyDecay_DisabledSentinel(t *testing.T) {
	ref := time.Date(2027, 4, 15, 0, 0, 0, 0, time.UTC)

	// Deliberately in an order the sort would DISTURB if it ran:
	// score-ascending. If applyRecencyDecay accidentally sorts even when
	// disabled, this ordering flips visibly.
	envs := []coretype.Envelope{
		envDecay(1, ref.Add(-5*hoursPerDay*time.Hour), 0.1),
		envDecay(2, ref.Add(-3*hoursPerDay*time.Hour), 0.5),
		envDecay(3, ref.Add(-1*hoursPerDay*time.Hour), 0.9),
	}
	wantIDs := []int64{1, 2, 3}
	wantScores := []float64{0.1, 0.5, 0.9}

	for _, halfLife := range []float64{0, -1, -math.MaxFloat64} {
		halfLife := halfLife
		t.Run("halfLife="+numName(halfLife), func(t *testing.T) {
			// Fresh copy each subtest — applyRecencyDecay mutates in
			// place when armed; keeping the input pristine per case
			// isolates any accidental cross-case leakage.
			in := cloneEnvs(envs)
			out := applyRecencyDecay(in, halfLife, ref, coretype.RetrievalModeLexical)
			if len(out) != len(envs) {
				t.Fatalf("output len %d != input len %d", len(out), len(envs))
			}
			for i := range out {
				if out[i].Constituents[0].ItemID != wantIDs[i] {
					t.Errorf("order changed at index %d: got id=%d want id=%d",
						i, out[i].Constituents[0].ItemID, wantIDs[i])
				}
				if out[i].Score != wantScores[i] {
					t.Errorf("score changed at index %d: got %.17g want %.17g",
						i, out[i].Score, wantScores[i])
				}
			}
		})
	}
}

// TestApplyRecencyDecay_TiebreakStability pins the post-decay per-mode
// tiebreak: after decay produces equal scores (equal starting scores
// AND equal timestamps → equal factors → equal decayed scores),
// smallest-constituent-item-ID resolves the tie in the mode's pinned
// direction.
//
//   - Hybrid   → ItemID ASC.
//   - Semantic → ItemID DESC.
//   - Lexical  → ItemID DESC.
//   - Browse   → ItemID DESC (browse never reaches decay in production,
//     but the defensive default treats non-hybrid modes as DESC per the
//     decay.go doc comment).
//
// Also exercises smallestConstituentID via a multi-constituent envelope:
// the envelope with constituents {5, 3} must be treated as ID=3 for
// tiebreak purposes.
func TestApplyRecencyDecay_TiebreakStability(t *testing.T) {
	ref := time.Date(2027, 9, 10, 0, 0, 0, 0, time.UTC)
	ts := ref.Add(-6 * hoursPerDay * time.Hour) // equal age → equal decay factor
	const halfLife = 4.0
	const score = 0.42

	// Envelope A: single constituent id=10.
	// Envelope B: two constituents {5, 3} → smallestConstituentID=3.
	// Envelope C: single constituent id=7.
	// After equal decay, tiebreak orders these by ItemID {3, 7, 10}
	// (ASC) or {10, 7, 3} (DESC).
	multi := coretype.Envelope{
		Constituents: []coretype.Constituent{{ItemID: 5}, {ItemID: 3}},
		Timestamp:    ts,
		Score:        score,
	}

	build := func() []coretype.Envelope {
		return []coretype.Envelope{
			// Input order deliberately scrambled so neither ASC nor DESC
			// is "just the input order preserved".
			envDecay(7, ts, score),
			multi,
			envDecay(10, ts, score),
		}
	}

	cases := []struct {
		mode coretype.RetrievalMode
		want []int64 // smallest-constituent-IDs in expected order
	}{
		{coretype.RetrievalModeHybrid, []int64{3, 7, 10}},   // ASC
		{coretype.RetrievalModeSemantic, []int64{10, 7, 3}}, // DESC
		{coretype.RetrievalModeLexical, []int64{10, 7, 3}},  // DESC
		{coretype.RetrievalModeBrowse, []int64{10, 7, 3}},   // defensive DESC
	}
	for _, tc := range cases {
		tc := tc
		t.Run(string(tc.mode), func(t *testing.T) {
			out := applyRecencyDecay(build(), halfLife, ref, tc.mode)
			gotIDs := make([]int64, len(out))
			for i, e := range out {
				gotIDs[i] = smallestConstituentID(e)
			}
			if !reflect.DeepEqual(gotIDs, tc.want) {
				t.Fatalf("tiebreak order: got %v want %v", gotIDs, tc.want)
			}
			// Scores must all be the expected decayed value — equal
			// starting score * equal factor.
			wantScore := expectedDecayScore(score, ts, ref, halfLife)
			for i, e := range out {
				if !approxEqDecay(e.Score, wantScore) {
					t.Errorf("envs[%d] score %.17g want %.17g",
						i, e.Score, wantScore)
				}
			}
		})
	}
}

// cloneEnvs returns a fresh []coretype.Envelope with copies of every
// envelope so a mutating call on the clone leaves the original slice
// (and its constituent-slice backing arrays) untouched. Used by tests
// that call applyRecencyDecay multiple times against the same logical
// input.
func cloneEnvs(envs []coretype.Envelope) []coretype.Envelope {
	out := make([]coretype.Envelope, len(envs))
	for i, e := range envs {
		out[i] = e
		if e.Constituents != nil {
			c := make([]coretype.Constituent, len(e.Constituents))
			copy(c, e.Constituents)
			out[i].Constituents = c
		}
	}
	return out
}

// numName renders a float knob for a subtest name in a form that doesn't
// depend on the platform's default float formatting.
func numName(f float64) string {
	switch {
	case f == 0:
		return "zero"
	case math.IsInf(f, -1):
		return "neg_inf"
	case f < 0:
		return "negative"
	default:
		return "positive"
	}
}
