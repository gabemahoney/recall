package harness

import (
	"strings"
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

func TestExtractJSON(t *testing.T) {
	got, err := extractJSON("Here is the plan:\n```json\n{\"mode\": \"lexical\", \"text\": \"x\"}\n```\ndone")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(got, "{") || !strings.HasSuffix(got, "}") {
		t.Fatalf("extractJSON returned %q", got)
	}
	if _, err := extractJSON("no json here"); err == nil {
		t.Fatal("want error for missing JSON")
	}
}
