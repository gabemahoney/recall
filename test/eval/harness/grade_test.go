package harness

import (
	"testing"
)

func TestGradeItemSet(t *testing.T) {
	exp := []string{"1.1", "1.2", "1.3", "1.4"}
	cases := []struct {
		name     string
		returned []string
		want     string
	}{
		{"exact", []string{"1.1", "1.2", "1.3", "1.4"}, "A"},
		{"exact reordered", []string{"1.4", "1.1", "1.3", "1.2"}, "A"},
		{"one miss", []string{"1.1", "1.2", "1.3"}, "B"},
		{"one extra", []string{"1.1", "1.2", "1.3", "1.4", "9.9"}, "B"},
		{"two miss one extra", []string{"1.1", "1.2", "9.9"}, "B"},
		{"majority with many extras", []string{"1.1", "1.2", "1.3", "9.1", "9.2", "9.3", "9.4"}, "C"},
		{"under half", []string{"1.1", "9.1", "9.2", "9.3", "9.4"}, "F"},
		{"empty", nil, "F"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			g := GradeItemSet(exp, tc.returned, nil)
			if g.Grade != tc.want {
				t.Fatalf("grade = %s, want %s (%s)", g.Grade, tc.want, g.Reasoning)
			}
		})
	}
}

func TestGradeItemSetCustomTolerance(t *testing.T) {
	tol := &Tolerance{Exact: "A", Near: "B", NearThreshold: 1, Far: "C", Wrong: "F"}
	g := GradeItemSet([]string{"1", "2", "3"}, []string{"1", "2"}, tol)
	if g.Grade != "B" {
		t.Fatalf("one miss with threshold 1 = %s, want B", g.Grade)
	}
	g = GradeItemSet([]string{"1", "2", "3"}, []string{"1", "2", "9", "8"}, tol)
	if g.Grade != "C" {
		t.Fatalf("2 diffs over threshold 1 but 66%% recall = %s, want C", g.Grade)
	}
}

func TestGradeContentCheck(t *testing.T) {
	hay := "#movies alice: you all need to watch Arrival, best sci-fi of the decade\n"
	cases := []struct {
		name   string
		must   []string
		should []string
		want   string
	}{
		{"all present", []string{"alice", "Arrival"}, []string{"sci-fi"}, "A"},
		{"case-insensitive", []string{"ALICE", "arrival"}, nil, "A"},
		{"missing should", []string{"alice"}, []string{"sci-fi", "Blade Runner", "Dune", "Primer", "Coherence"}, "F"},
		{"missing must", []string{"alice", "Interstellar"}, nil, "C"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			g := GradeContentCheck(tc.must, tc.should, hay, nil)
			if g.Grade != tc.want {
				t.Fatalf("grade = %s, want %s (%s)", g.Grade, tc.want, g.Reasoning)
			}
		})
	}
}

func TestGradeContentCheckThresholds(t *testing.T) {
	hay := "a b c d"
	// 4/5 = 80% with must all present → B under >=80%.
	g := GradeContentCheck([]string{"a"}, []string{"b", "c", "d", "zzz"}, hay,
		map[string]string{"A": "100%", "B": ">=80%", "C": ">=50%", "F": "<50%"})
	if g.Grade != "B" {
		t.Fatalf("80%% with must present = %s, want B (%s)", g.Grade, g.Reasoning)
	}
}

func TestParsePercent(t *testing.T) {
	for in, want := range map[string]float64{"100%": 1, ">=80%": 0.8, "<50%": 0.5, "66.6%": 0.666} {
		got, err := parsePercent(in)
		if err != nil {
			t.Fatalf("parsePercent(%q): %v", in, err)
		}
		if diff := got - want; diff > 1e-9 || diff < -1e-9 {
			t.Fatalf("parsePercent(%q) = %v, want %v", in, got, want)
		}
	}
}

// TestGradeCurrentDecision covers every branch of the current_decision
// rule. Ids are synthetic (c* = CURRENT, s* = STALE, n* = NEUTRAL); the
// grader is pure, so no corpus fixture is involved. The full reasoning
// is pinned so each case asserts both ranks (incl. the absent / none
// forms), the outcome and the distinct neutral count.
func TestGradeCurrentDecision(t *testing.T) {
	cases := []struct {
		name          string
		current       []string
		stale         []string
		envs          [][]string
		wantGrade     string
		wantScore     float64
		wantReasoning string
	}{
		{
			name:    "current only",
			current: []string{"c1"}, stale: []string{"s1"},
			envs:      [][]string{{"c1", "n1"}},
			wantGrade: "A", wantScore: 1,
			wantReasoning: "current@1 stale@none (current only); 1 neutral",
		},
		{
			name:    "current before stale",
			current: []string{"c1"}, stale: []string{"s1"},
			envs:      [][]string{{"c1"}, {"n1"}, {"s1"}},
			wantGrade: "B", wantScore: 0.75,
			wantReasoning: "current@1 stale@3 (stale below current); 1 neutral",
		},
		{
			// Stale precedes current inside the one envelope; envelope
			// rank makes this a tie, which grades B, not C.
			name:    "same envelope tie grades B",
			current: []string{"c1"}, stale: []string{"s1"},
			envs:      [][]string{{"n1"}, {"s1", "c1"}},
			wantGrade: "B", wantScore: 0.75,
			wantReasoning: "current@2 stale@2 (stale same envelope); 1 neutral",
		},
		{
			name:    "stale before current",
			current: []string{"c1"}, stale: []string{"s1"},
			envs:      [][]string{{"s1"}, {"c1"}},
			wantGrade: "C", wantScore: 0.5,
			wantReasoning: "current@2 stale@1 (stale above current); 0 neutral",
		},
		{
			name:    "stale only",
			current: []string{"c1"}, stale: []string{"s1"},
			envs:      [][]string{{"n1"}, {"s1"}},
			wantGrade: "F", wantScore: 0,
			wantReasoning: "current absent stale@2 (stale only); 1 neutral",
		},
		{
			name:    "neither surfaced",
			current: []string{"c1"}, stale: []string{"s1"},
			envs:      [][]string{{"n1", "n2"}},
			wantGrade: "F", wantScore: 0,
			wantReasoning: "current absent stale@none (nothing surfaced); 2 neutral",
		},
		{
			name:    "empty stale control current present",
			current: []string{"c1"}, stale: nil,
			envs:      [][]string{{"n1"}, {"c1"}},
			wantGrade: "A", wantScore: 1,
			wantReasoning: "current@2 stale@none (current only); 1 neutral",
		},
		{
			name:    "empty stale control current absent",
			current: []string{"c1"}, stale: nil,
			envs:      [][]string{{"n1"}},
			wantGrade: "F", wantScore: 0,
			wantReasoning: "current absent stale@none (nothing surfaced); 1 neutral",
		},
		{
			// c1 alone would rank 3 (below s1 → C); best rank over C is 1.
			name:    "multiple current ids use best rank",
			current: []string{"c1", "c2"}, stale: []string{"s1"},
			envs:      [][]string{{"c2"}, {"s1"}, {"c1"}},
			wantGrade: "B", wantScore: 0.75,
			wantReasoning: "current@1 stale@2 (stale below current); 0 neutral",
		},
		{
			// s1 alone would rank 3 (below c1 → B); best rank over S is 1.
			name:    "multiple stale ids use best rank",
			current: []string{"c1"}, stale: []string{"s1", "s2"},
			envs:      [][]string{{"s2"}, {"c1"}, {"s1"}},
			wantGrade: "C", wantScore: 0.5,
			wantReasoning: "current@2 stale@1 (stale above current); 0 neutral",
		},
		{
			// Same ranks as "current before stale" plus neutral extras,
			// one repeated across envelopes: the grade is unchanged and
			// the count is of distinct neutral ids.
			name:    "neutral extras do not change grade",
			current: []string{"c1"}, stale: []string{"s1"},
			envs:      [][]string{{"n1", "c1", "n2"}, {"n1", "n3"}, {"s1", "n4"}},
			wantGrade: "B", wantScore: 0.75,
			wantReasoning: "current@1 stale@3 (stale below current); 4 neutral",
		},
		{
			// Empty ts lists (e.g. only unknown permalinks) still occupy
			// their envelope position; skipping them would give
			// current@1 stale@2.
			name:    "empty ts envelope counts as rank position",
			current: []string{"c1"}, stale: []string{"s1"},
			envs:      [][]string{{}, {"c1"}, nil, {"s1"}},
			wantGrade: "B", wantScore: 0.75,
			wantReasoning: "current@2 stale@4 (stale below current); 0 neutral",
		},
		{
			name:    "empty envelope list",
			current: []string{"c1"}, stale: []string{"s1"},
			envs:      nil,
			wantGrade: "F", wantScore: 0,
			wantReasoning: "current absent stale@none (nothing surfaced); 0 neutral",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			g := GradeCurrentDecision(tc.current, tc.stale, tc.envs)
			if g.Grade != tc.wantGrade || g.Score != tc.wantScore {
				t.Fatalf("grade/score = %s/%v, want %s/%v (%s)", g.Grade, g.Score, tc.wantGrade, tc.wantScore, g.Reasoning)
			}
			if g.Reasoning != tc.wantReasoning {
				t.Fatalf("reasoning = %q, want %q", g.Reasoning, tc.wantReasoning)
			}
		})
	}
}

// TestMinEnvelopeRank pins the shared rank helper directly (Task 1.3's
// runOne reuses it for current_rank / stale_rank), including the
// RankNotDelivered (0) sentinel.
func TestMinEnvelopeRank(t *testing.T) {
	envs := [][]string{{}, {"b", "a"}, {"c"}}
	cases := []struct {
		name string
		ids  []string
		envs [][]string
		want int
	}{
		{"first matching envelope", []string{"c", "a"}, envs, 2},
		{"empty ts envelope keeps its position", []string{"c"}, envs, 3},
		{"not delivered", []string{"z"}, envs, RankNotDelivered},
		{"empty id set", nil, envs, RankNotDelivered},
		{"empty envelope list", []string{"a"}, nil, RankNotDelivered},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := MinEnvelopeRank(tc.ids, tc.envs); got != tc.want {
				t.Fatalf("MinEnvelopeRank(%v) = %d, want %d", tc.ids, got, tc.want)
			}
		})
	}
	if RankNotDelivered != 0 {
		t.Fatalf("RankNotDelivered = %d, want 0 (doubles as omitted current_rank/stale_rank)", RankNotDelivered)
	}
}
