package core

// Pagination math + cap-enforcement unit tests (ticket t3.o7w.4z.p1.z5).
//
// This file pins the ARITHMETIC of pagination — validation of PageRequest
// knobs, the keyset "at-or-before" predicate, the resume-slice function,
// the keyset-position builder, and the smallest-constituent tiebreak —
// with NO store, NO corpus, NO cursor codec. Every envelope is synthesized
// inline; every ID is an arbitrary int64 unrelated to any corpus row so
// the SR-10.1 no-literals rule is trivially satisfied (see fusion_test.go
// header for the precedent — pure-math tables are outside the ban).
//
// In-package (package core) so tests exercise the unexported
// validatePageRequest / dropAtOrBefore / atOrBefore / positionFrom /
// smallestConstituentID directly. These are the cleanest unit seams for
// arithmetic that the QueryPage entry point composes into a page.
//
// Companion file pagination_cap_test.go (package core_test) covers the
// end-to-end cap-boundary contract via QueryPage over a real store; that
// file uses testkit and cannot live in this package (import cycle).

import (
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
)

// envRanked builds a minimal envelope for ranked-mode math tests. Only
// Score + a single-Constituent ItemID are populated — everything else on
// Envelope is zero-valued because the ranked keyset compare touches only
// Score and Constituents[0].ItemID (via smallestConstituentID).
func envRanked(id int64, score float64) coretype.Envelope {
	return coretype.Envelope{
		Score:        score,
		Constituents: []coretype.Constituent{{ItemID: id}},
	}
}

// envBrowse builds a minimal envelope for browse-mode math tests. Only
// Timestamp + ItemID matter; Score is deliberately left zero to mirror
// the pipeline's degenerate browse Score.
func envBrowse(id int64, ts time.Time) coretype.Envelope {
	return coretype.Envelope{
		Timestamp:    ts,
		Constituents: []coretype.Constituent{{ItemID: id}},
	}
}

// TestValidatePageRequest_KContract pins the K validation contract from
// pagination_engine.go's documented rules:
//   - KHasValue=false     → DefaultK, no error.
//   - KHasValue=true, K<=0 → validation error (never silently clamped).
//   - KHasValue=true, K>MaxK → validation error.
//   - KHasValue=true, K in (0, MaxK] → K passes through verbatim.
//
// The explicit-0-rejected case is the SR-5.4 pin: "K absent" and "K=0"
// are distinct inputs that MUST NOT collapse to the same behavior.
func TestValidatePageRequest_KContract(t *testing.T) {
	cases := []struct {
		name    string
		req     PageRequest
		wantK   int
		wantErr string // substring; "" means no error expected
	}{
		{
			name:  "K absent defaults to DefaultK",
			req:   PageRequest{KHasValue: false},
			wantK: DefaultK,
		},
		{
			name:    "K explicit 0 rejected (KHasValue distinguishes from absent)",
			req:     PageRequest{KHasValue: true, K: 0},
			wantErr: "--k",
		},
		{
			name:    "K negative rejected",
			req:     PageRequest{KHasValue: true, K: -1},
			wantErr: "--k",
		},
		{
			name:    "K above MaxK rejected",
			req:     PageRequest{KHasValue: true, K: MaxK + 1},
			wantErr: "--k",
		},
		{
			name:  "K=1 accepted (lower bound inclusive)",
			req:   PageRequest{KHasValue: true, K: 1},
			wantK: 1,
		},
		{
			name:  "K=MaxK accepted (upper bound inclusive)",
			req:   PageRequest{KHasValue: true, K: MaxK},
			wantK: MaxK,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotK, _, err := validatePageRequest(tc.req)
			if tc.wantErr != "" {
				if err == nil {
					t.Fatalf("want error containing %q, got nil (gotK=%d)", tc.wantErr, gotK)
				}
				if !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("error %q missing fragment %q", err.Error(), tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if gotK != tc.wantK {
				t.Fatalf("k=%d, want %d", gotK, tc.wantK)
			}
		})
	}
}

// TestValidatePageRequest_MaxTotalContract pins the max_total contract:
//   - 0  → DefaultMaxTotal.
//   - >0 → verbatim.
//   - <0 → validation error.
//
// Non-finite is not representable on an int field, so there is no
// separate case for it — the surface's int type is the guard.
func TestValidatePageRequest_MaxTotalContract(t *testing.T) {
	cases := []struct {
		name         string
		req          PageRequest
		wantMaxTotal int
		wantErr      string
	}{
		{
			name:         "MaxTotal zero defaults to DefaultMaxTotal",
			req:          PageRequest{MaxTotal: 0},
			wantMaxTotal: DefaultMaxTotal,
		},
		{
			name:         "MaxTotal positive override honored",
			req:          PageRequest{MaxTotal: 17},
			wantMaxTotal: 17,
		},
		{
			name:         "MaxTotal one accepted (lowest positive)",
			req:          PageRequest{MaxTotal: 1},
			wantMaxTotal: 1,
		},
		{
			name:    "MaxTotal negative rejected",
			req:     PageRequest{MaxTotal: -1},
			wantErr: "--max-total",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, gotMaxTotal, err := validatePageRequest(tc.req)
			if tc.wantErr != "" {
				if err == nil {
					t.Fatalf("want error containing %q, got nil", tc.wantErr)
				}
				if !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("error %q missing fragment %q", err.Error(), tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if gotMaxTotal != tc.wantMaxTotal {
				t.Fatalf("maxTotal=%d, want %d", gotMaxTotal, tc.wantMaxTotal)
			}
		})
	}
}

// TestSmallestConstituentID pins the tiebreak: envelopes with N
// constituents report the smallest ItemID as their tiebreak key. An
// empty envelope reports 0 — documented defensive behavior since no
// valid pipeline output is empty and pipeline IDs are positive.
func TestSmallestConstituentID(t *testing.T) {
	cases := []struct {
		name string
		ids  []int64
		want int64
	}{
		{"empty envelope returns 0 sentinel", nil, 0},
		{"single constituent trivially smallest", []int64{42}, 42},
		{"two constituents smallest wins", []int64{100, 7}, 7},
		{"multi constituents smallest wins regardless of order",
			[]int64{500, 25, 900, 3, 75}, 3},
		{"all-equal constituents deterministic",
			[]int64{50, 50, 50}, 50},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := coretype.Envelope{}
			for _, id := range tc.ids {
				env.Constituents = append(env.Constituents, coretype.Constituent{ItemID: id})
			}
			got := smallestConstituentID(env)
			if got != tc.want {
				t.Fatalf("smallestConstituentID=%d, want %d", got, tc.want)
			}
		})
	}
}

// TestAtOrBefore_RankedLexicalSemantic pins the lexical + semantic tie
// direction: score DESC with item-ID DESC on ties (mirrors the pinned
// pipeline order — internal/store/lexical.go's `ORDER BY score DESC,
// items.id DESC` and internal/store/semantic.go's KNN post-sort).
//
// env is at-or-before pos iff
//   - env.Score > pos.SortKey                                (higher score already delivered), or
//   - env.Score == pos.SortKey AND envID >= pos.ItemID       (larger-ID-first under DESC ties means
//                                                             larger-or-equal IDs already delivered).
//
// Both lexical and semantic share the direction; the table is run under
// each mode so a future divergence between them can't slip through.
func TestAtOrBefore_RankedLexicalSemantic(t *testing.T) {
	pos := KeysetPosition{SortKey: 5.0, ItemID: 100}
	cases := []struct {
		name string
		env  coretype.Envelope
		want bool
	}{
		{"higher score is before pos", envRanked(999, 9.0), true},
		{"lower score is after pos", envRanked(1, 1.0), false},
		{"equal score larger ID is before pos (DESC tie — already delivered)",
			envRanked(150, 5.0), true},
		{"equal score same ID is at pos (already delivered)",
			envRanked(100, 5.0), true},
		{"equal score smaller ID is after pos (next in DESC tiebreak)",
			envRanked(50, 5.0), false},
	}
	for _, mode := range []coretype.RetrievalMode{
		coretype.RetrievalModeLexical,
		coretype.RetrievalModeSemantic,
	} {
		mode := mode
		t.Run(string(mode), func(t *testing.T) {
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					got := atOrBefore(tc.env, mode, pos)
					if got != tc.want {
						t.Fatalf("atOrBefore=%v, want %v", got, tc.want)
					}
				})
			}
		})
	}
}

// TestAtOrBefore_RankedHybrid pins the hybrid tie direction: fused
// score DESC with item-ID ASC on ties (E4 pin, internal/core/fusion.go).
// This is the inverse of the lexical/semantic direction — hybrid RRF
// ranks the fused pool with ascending IDs on ties, so the keyset
// compare drops the smaller-or-equal IDs at the same fused score.
func TestAtOrBefore_RankedHybrid(t *testing.T) {
	pos := KeysetPosition{SortKey: 5.0, ItemID: 100}
	cases := []struct {
		name string
		env  coretype.Envelope
		want bool
	}{
		{"higher score is before pos", envRanked(999, 9.0), true},
		{"lower score is after pos", envRanked(1, 1.0), false},
		{"equal score smaller ID is before pos (ASC tie — already delivered)",
			envRanked(50, 5.0), true},
		{"equal score same ID is at pos (already delivered)",
			envRanked(100, 5.0), true},
		{"equal score larger ID is after pos (next in ASC tiebreak)",
			envRanked(150, 5.0), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := atOrBefore(tc.env, coretype.RetrievalModeHybrid, pos)
			if got != tc.want {
				t.Fatalf("atOrBefore=%v, want %v", got, tc.want)
			}
		})
	}
}

// TestAtOrBefore_Browse pins the browse-mode compare: timestamp DESC
// with item-ID DESC tiebreak (matches `ORDER BY timestamp DESC, id DESC`
// in query.go). "at-or-before pos" therefore means larger-timestamp-or-
// equal-and-larger-or-equal-ID — the inverse of the ranked ID direction.
func TestAtOrBefore_Browse(t *testing.T) {
	posTS := time.Date(2030, 6, 15, 12, 0, 0, 0, time.UTC)
	pos := KeysetPosition{Timestamp: posTS, ItemID: 100}
	newer := posTS.Add(time.Hour)
	older := posTS.Add(-time.Hour)
	cases := []struct {
		name string
		env  coretype.Envelope
		want bool
	}{
		{"newer timestamp is before pos", envBrowse(1, newer), true},
		{"older timestamp is after pos", envBrowse(999, older), false},
		{"equal timestamp larger ID is before pos (DESC tiebreak — already delivered)",
			envBrowse(150, posTS), true},
		{"equal timestamp same ID is at pos (already delivered)",
			envBrowse(100, posTS), true},
		{"equal timestamp smaller ID is after pos (next in DESC tiebreak)",
			envBrowse(50, posTS), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := atOrBefore(tc.env, coretype.RetrievalModeBrowse, pos)
			if got != tc.want {
				t.Fatalf("atOrBefore=%v, want %v", got, tc.want)
			}
		})
	}
}

// TestDropAtOrBefore_NilPosReturnsAll pins the first-page contract:
// a nil position means "no prior anchor", so every envelope is strictly
// after (nothing to drop). Same slice returned; not a copy — behavior
// is documented as "envs unchanged".
func TestDropAtOrBefore_NilPosReturnsAll(t *testing.T) {
	envs := []coretype.Envelope{
		envRanked(1, 9.0),
		envRanked(2, 8.0),
		envRanked(3, 7.0),
	}
	got := dropAtOrBefore(envs, coretype.RetrievalModeLexical, nil)
	if len(got) != len(envs) {
		t.Fatalf("nil pos: got %d envs, want %d", len(got), len(envs))
	}
	for i := range got {
		if got[i].Constituents[0].ItemID != envs[i].Constituents[0].ItemID {
			t.Fatalf("nil pos: order changed at %d", i)
		}
	}
}

// TestDropAtOrBefore_RankedLexicalSemanticSuffix pins the resume-slice
// under the lexical/semantic ranked compare (score DESC + ID DESC on
// ties). Input envelope order matches the pipeline's `ORDER BY score
// DESC, items.id DESC` — pos anchors the last delivered envelope;
// output is everything strictly after that anchor.
func TestDropAtOrBefore_RankedLexicalSemanticSuffix(t *testing.T) {
	// Sorted in lexical/semantic total order: score DESC, ID DESC on ties.
	// Equal-score group {20, 30} → 30 first (larger ID under DESC), then 20.
	envs := []coretype.Envelope{
		envRanked(10, 9.0),
		envRanked(30, 8.0), // equal-score tie: ID DESC, 30 before 20
		envRanked(20, 8.0),
		envRanked(40, 7.0),
		envRanked(50, 6.0),
	}
	cases := []struct {
		name string
		pos  KeysetPosition
		want []int64
	}{
		{
			name: "anchor at top delivers rest",
			pos:  KeysetPosition{SortKey: 9.0, ItemID: 10},
			want: []int64{30, 20, 40, 50},
		},
		{
			name: "anchor mid-list at first tie member (larger-ID) drops it and delivers second tie member next",
			pos:  KeysetPosition{SortKey: 8.0, ItemID: 30},
			want: []int64{20, 40, 50},
		},
		{
			name: "anchor at second tie member (smaller-ID) delivers only strictly-lower scores",
			pos:  KeysetPosition{SortKey: 8.0, ItemID: 20},
			want: []int64{40, 50},
		},
		{
			name: "anchor at last envelope leaves empty suffix",
			pos:  KeysetPosition{SortKey: 6.0, ItemID: 50},
			want: nil,
		},
	}
	for _, mode := range []coretype.RetrievalMode{
		coretype.RetrievalModeLexical,
		coretype.RetrievalModeSemantic,
	} {
		mode := mode
		t.Run(string(mode), func(t *testing.T) {
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					got := dropAtOrBefore(envs, mode, &tc.pos)
					gotIDs := make([]int64, len(got))
					for i, e := range got {
						gotIDs[i] = e.Constituents[0].ItemID
					}
					if !equalInt64s(gotIDs, tc.want) {
						t.Fatalf("dropAtOrBefore ids=%v, want %v", gotIDs, tc.want)
					}
				})
			}
		})
	}
}

// TestDropAtOrBefore_RankedHybridSuffix pins the hybrid variant:
// fused DESC + ID ASC on ties (E4 fusion pin). Input order is inverse
// on the equal-score group compared to lexical/semantic.
func TestDropAtOrBefore_RankedHybridSuffix(t *testing.T) {
	// Sorted in hybrid total order: score DESC, ID ASC on ties.
	envs := []coretype.Envelope{
		envRanked(10, 9.0),
		envRanked(20, 8.0), // equal-score tie: ID ASC, 20 before 30
		envRanked(30, 8.0),
		envRanked(40, 7.0),
		envRanked(50, 6.0),
	}
	cases := []struct {
		name string
		pos  KeysetPosition
		want []int64
	}{
		{
			name: "anchor at top delivers rest",
			pos:  KeysetPosition{SortKey: 9.0, ItemID: 10},
			want: []int64{20, 30, 40, 50},
		},
		{
			name: "anchor mid-list at first tie member (smaller-ID) drops it and delivers second tie member next",
			pos:  KeysetPosition{SortKey: 8.0, ItemID: 20},
			want: []int64{30, 40, 50},
		},
		{
			name: "anchor at second tie member (larger-ID) delivers only strictly-lower scores",
			pos:  KeysetPosition{SortKey: 8.0, ItemID: 30},
			want: []int64{40, 50},
		},
		{
			name: "anchor at last envelope leaves empty suffix",
			pos:  KeysetPosition{SortKey: 6.0, ItemID: 50},
			want: nil,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := dropAtOrBefore(envs, coretype.RetrievalModeHybrid, &tc.pos)
			gotIDs := make([]int64, len(got))
			for i, e := range got {
				gotIDs[i] = e.Constituents[0].ItemID
			}
			if !equalInt64s(gotIDs, tc.want) {
				t.Fatalf("dropAtOrBefore ids=%v, want %v", gotIDs, tc.want)
			}
		})
	}
}

// TestDropAtOrBefore_BrowseSuffix pins the browse analogue: timestamp
// DESC + ID DESC on ties. The ID direction flip makes the tiebreak
// behavior visible — smaller IDs come AFTER larger IDs at equal
// timestamps, so anchoring at a smaller ID drops fewer envelopes.
func TestDropAtOrBefore_BrowseSuffix(t *testing.T) {
	base := time.Date(2030, 6, 15, 12, 0, 0, 0, time.UTC)
	envs := []coretype.Envelope{
		envBrowse(100, base.Add(3*time.Hour)),
		envBrowse(90, base.Add(2*time.Hour)),
		envBrowse(80, base.Add(1*time.Hour)),
		envBrowse(70, base.Add(1*time.Hour)), // equal ts, ID DESC → 80 before 70
		envBrowse(60, base),
	}
	cases := []struct {
		name string
		pos  KeysetPosition
		want []int64
	}{
		{
			name: "anchor at top delivers rest",
			pos:  KeysetPosition{Timestamp: base.Add(3 * time.Hour), ItemID: 100},
			want: []int64{90, 80, 70, 60},
		},
		{
			name: "anchor at first tie member drops it and delivers smaller-ID tie member next",
			pos:  KeysetPosition{Timestamp: base.Add(1 * time.Hour), ItemID: 80},
			want: []int64{70, 60},
		},
		{
			name: "anchor at second tie member delivers only strictly-older",
			pos:  KeysetPosition{Timestamp: base.Add(1 * time.Hour), ItemID: 70},
			want: []int64{60},
		},
		{
			name: "anchor at last envelope leaves empty suffix",
			pos:  KeysetPosition{Timestamp: base, ItemID: 60},
			want: nil,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := dropAtOrBefore(envs, coretype.RetrievalModeBrowse, &tc.pos)
			gotIDs := make([]int64, len(got))
			for i, e := range got {
				gotIDs[i] = e.Constituents[0].ItemID
			}
			if !equalInt64s(gotIDs, tc.want) {
				t.Fatalf("dropAtOrBefore ids=%v, want %v", gotIDs, tc.want)
			}
		})
	}
}

// TestPositionFrom pins the mode-driven anchor builder:
//   - Ranked (any non-browse) captures Score into SortKey and leaves
//     Timestamp zero-valued.
//   - Browse captures Timestamp and leaves SortKey zero-valued.
//   - ItemID is the smallest constituent ID in both modes.
func TestPositionFrom(t *testing.T) {
	ts := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	multi := coretype.Envelope{
		Score:     4.25,
		Timestamp: ts,
		Constituents: []coretype.Constituent{
			{ItemID: 900},
			{ItemID: 12},
			{ItemID: 350},
		},
	}
	t.Run("ranked mode captures score and smallest ID; timestamp stays zero", func(t *testing.T) {
		p := positionFrom(multi, coretype.RetrievalModeLexical)
		if p.SortKey != 4.25 {
			t.Errorf("SortKey=%v, want 4.25", p.SortKey)
		}
		if p.ItemID != 12 {
			t.Errorf("ItemID=%d, want 12 (smallest constituent)", p.ItemID)
		}
		if !p.Timestamp.IsZero() {
			t.Errorf("Timestamp=%v, want zero (ranked ignores)", p.Timestamp)
		}
	})
	t.Run("browse mode captures timestamp and smallest ID; sortkey stays zero", func(t *testing.T) {
		p := positionFrom(multi, coretype.RetrievalModeBrowse)
		if !p.Timestamp.Equal(ts) {
			t.Errorf("Timestamp=%v, want %v", p.Timestamp, ts)
		}
		if p.ItemID != 12 {
			t.Errorf("ItemID=%d, want 12 (smallest constituent)", p.ItemID)
		}
		if p.SortKey != 0 {
			t.Errorf("SortKey=%v, want 0 (browse ignores)", p.SortKey)
		}
	})
}

// equalInt64s reports whether a and b hold the same elements in order.
// nil and length-0 compare equal (the callers that expect "no remaining
// envelopes" declare want=nil, and dropAtOrBefore returns nil slice).
func equalInt64s(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
