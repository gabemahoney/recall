package harness

// Scope: LoadQueries schema validation for the Expected kinds, driven by
// small synthetic queries.yaml fixtures written into t.TempDir(). Covers
// the current_decision kind (CURRENT / STALE label shape and the fields
// it forbids) and the guard that keeps stale_item_ids / stale_item_refs
// off item_set and content_check. Fixture ids are synthetic, not corpus
// ts values.
//
// Out of scope: the committed queries.yaml and its labels against the
// corpus (labels_test.go), and grading (grade_test.go).

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// writeQueryFixture writes a one-query queries.yaml whose expected block
// is expectedYAML (unindented) and returns its path.
func writeQueryFixture(t *testing.T, id, expectedYAML string) string {
	t.Helper()
	var b strings.Builder
	b.WriteString("- id: " + id + "\n")
	b.WriteString("  question: what is in force now?\n")
	b.WriteString("  category: current-decision\n")
	b.WriteString("  expected:\n")
	for _, line := range strings.Split(strings.TrimSpace(expectedYAML), "\n") {
		b.WriteString("    " + line + "\n")
	}
	path := filepath.Join(t.TempDir(), "queries.yaml")
	if err := os.WriteFile(path, []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

// TestLoadQueriesExpectedKindValidation pins which Expected shapes load
// and which are rejected. Accept rows check the decoded fields; reject
// rows check the error names the query and the offending rule.
func TestLoadQueriesExpectedKindValidation(t *testing.T) {
	cases := []struct {
		name     string
		expected string
		// wantErr is a stable substring of the rejection; "" means the
		// fixture must load.
		wantErr string
		check   func(t *testing.T, e Expected)
	}{
		// --- accepted shapes ---
		{
			name: "current_decision with current and stale ids and refs",
			expected: `
kind: current_decision
item_ids: ["1.3", "1.4"]
item_refs: ["zine/c#3", "zine/c#4"]
stale_item_ids: ["1.1", "1.2"]
stale_item_refs: ["zine/c#1", "zine/c#2"]`,
			check: func(t *testing.T, e Expected) {
				want := Expected{
					Kind:          "current_decision",
					ItemIDs:       []string{"1.3", "1.4"},
					ItemRefs:      []string{"zine/c#3", "zine/c#4"},
					StaleItemIDs:  []string{"1.1", "1.2"},
					StaleItemRefs: []string{"zine/c#1", "zine/c#2"},
				}
				if !reflect.DeepEqual(e, want) {
					t.Errorf("decoded %+v, want %+v", e, want)
				}
				raw, err := json.Marshal(e)
				if err != nil {
					t.Fatal(err)
				}
				for _, key := range []string{`"stale_item_ids":["1.1","1.2"]`, `"stale_item_refs":["zine/c#1","zine/c#2"]`} {
					if !strings.Contains(string(raw), key) {
						t.Errorf("JSON %s missing %s", raw, key)
					}
				}
			},
		},
		{
			name: "current_decision evergreen control with empty stale set",
			expected: `
kind: current_decision
item_ids: ["2.1"]
item_refs: ["zine/d#1"]`,
			check: func(t *testing.T, e Expected) {
				if !reflect.DeepEqual(e.ItemIDs, []string{"2.1"}) {
					t.Errorf("item_ids = %v, want [2.1]", e.ItemIDs)
				}
				if len(e.StaleItemIDs) != 0 || len(e.StaleItemRefs) != 0 {
					t.Errorf("stale fields = %v / %v, want empty", e.StaleItemIDs, e.StaleItemRefs)
				}
			},
		},
		{
			name: "legacy item_set without stale fields",
			expected: `
kind: item_set
item_ids: ["3.1", "3.2"]
tolerance: {exact: A, near: B, near_threshold: 1, far: C, wrong: F}`,
			check: func(t *testing.T, e Expected) {
				if !reflect.DeepEqual(e.ItemIDs, []string{"3.1", "3.2"}) {
					t.Errorf("item_ids = %v, want [3.1 3.2]", e.ItemIDs)
				}
				if e.Tolerance == nil || e.Tolerance.NearThreshold != 1 {
					t.Errorf("tolerance = %+v, want near_threshold 1", e.Tolerance)
				}
				raw, err := json.Marshal(e)
				if err != nil {
					t.Fatal(err)
				}
				if strings.Contains(string(raw), "stale_item_") {
					t.Errorf("legacy item_set JSON has stale_item_* keys: %s", raw)
				}
			},
		},
		{
			name: "legacy content_check without stale fields",
			expected: `
kind: content_check
must_contain: [bagel]
should_contain: [schmear]
grade_thresholds: {A: "100%", B: ">=80%"}`,
			check: func(t *testing.T, e Expected) {
				if !reflect.DeepEqual(e.MustContain, []string{"bagel"}) ||
					!reflect.DeepEqual(e.ShouldContain, []string{"schmear"}) ||
					len(e.GradeThresholds) != 2 {
					t.Errorf("decoded %+v, want must/should/thresholds populated", e)
				}
			},
		},

		// --- rejected current_decision shapes ---
		{
			name:     "current_decision without item_ids",
			expected: "kind: current_decision\nstale_item_ids: [\"1.1\"]",
			wantErr:  "current_decision needs item_ids",
		},
		{
			name:     "current_decision id in both item_ids and stale_item_ids",
			expected: "kind: current_decision\nitem_ids: [\"1.3\", \"1.4\"]\nstale_item_ids: [\"1.1\", \"1.4\"]",
			wantErr:  `id "1.4" is in both item_ids and stale_item_ids`,
		},
		{
			name:     "current_decision with tolerance",
			expected: "kind: current_decision\nitem_ids: [\"1.3\"]\ntolerance: {exact: A, near: B, near_threshold: 3, far: C, wrong: F}",
			wantErr:  "current_decision does not allow tolerance",
		},
		{
			name:     "current_decision with empty tolerance block",
			expected: "kind: current_decision\nitem_ids: [\"1.3\"]\ntolerance: {}",
			wantErr:  "current_decision does not allow tolerance",
		},
		{
			name:     "current_decision with must_contain",
			expected: "kind: current_decision\nitem_ids: [\"1.3\"]\nmust_contain: [risograph]",
			wantErr:  "current_decision does not allow must_contain",
		},
		{
			name:     "current_decision with should_contain",
			expected: "kind: current_decision\nitem_ids: [\"1.3\"]\nshould_contain: [risograph]",
			wantErr:  "current_decision does not allow should_contain",
		},
		{
			name:     "current_decision with grade_thresholds",
			expected: "kind: current_decision\nitem_ids: [\"1.3\"]\ngrade_thresholds: {A: \"100%\"}",
			wantErr:  "current_decision does not allow grade_thresholds",
		},

		// --- stale fields rejected on legacy kinds ---
		{
			name:     "item_set with stale_item_ids",
			expected: "kind: item_set\nitem_ids: [\"3.1\"]\nstale_item_ids: [\"3.0\"]",
			wantErr:  "item_set does not allow stale_item_ids",
		},
		{
			name:     "item_set with stale_item_refs",
			expected: "kind: item_set\nitem_ids: [\"3.1\"]\nstale_item_refs: [\"music/a#0\"]",
			wantErr:  "item_set does not allow stale_item_refs",
		},
		{
			name:     "content_check with stale_item_ids",
			expected: "kind: content_check\nmust_contain: [bagel]\nstale_item_ids: [\"3.0\"]",
			wantErr:  "content_check does not allow stale_item_ids",
		},
		{
			name:     "content_check with stale_item_refs",
			expected: "kind: content_check\nmust_contain: [bagel]\nstale_item_refs: [\"food/a#0\"]",
			wantErr:  "content_check does not allow stale_item_refs",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			const id = "fixture-q"
			qs, err := LoadQueries(writeQueryFixture(t, id, tc.expected))
			if tc.wantErr != "" {
				if err == nil {
					t.Fatalf("loaded %+v, want error containing %q", qs, tc.wantErr)
				}
				for _, sub := range []string{`harness: query "` + id + `"`, tc.wantErr} {
					if !strings.Contains(err.Error(), sub) {
						t.Errorf("error %q does not contain %q", err, sub)
					}
				}
				return
			}
			if err != nil {
				t.Fatalf("LoadQueries: %v", err)
			}
			if len(qs) != 1 || qs[0].ID != id {
				t.Fatalf("loaded %+v, want one query %q", qs, id)
			}
			tc.check(t, qs[0].Expected)
		})
	}
}
