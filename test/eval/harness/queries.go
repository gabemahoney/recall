package harness

import (
	"fmt"
	"os"
	"strings"

	"gopkg.in/yaml.v3"
)

// Query is one natural-language eval entry from queries/queries.yaml.
type Query struct {
	ID       string   `yaml:"id" json:"id"`
	Question string   `yaml:"question" json:"question"`
	Category string   `yaml:"category" json:"category"`
	Expected Expected `yaml:"expected" json:"expected"`
}

// Expected is the hand-labeled ground truth. Kind selects which half
// of the struct applies:
//
//   - item_set: ItemIDs (message ts values) graded against the
//     returned constituent set with Tolerance.
//   - content_check: MustContain / ShouldContain keyword presence in
//     the returned envelopes, graded with GradeThresholds.
type Expected struct {
	Kind string `yaml:"kind" json:"kind"`

	// ItemIDs are corpus message ts values that must appear.
	ItemIDs []string `yaml:"item_ids,omitempty" json:"item_ids,omitempty"`
	// ItemRefs are the symbolic storyline refs ("channel/conv#i") the
	// ItemIDs were labeled from. Not used at run time; a test asserts
	// ItemRefs resolves (via corpus/index.json) to exactly ItemIDs so
	// labels survive corpus regeneration audits.
	ItemRefs  []string   `yaml:"item_refs,omitempty" json:"item_refs,omitempty"`
	Tolerance *Tolerance `yaml:"tolerance,omitempty" json:"tolerance,omitempty"`

	MustContain     []string          `yaml:"must_contain,omitempty" json:"must_contain,omitempty"`
	ShouldContain   []string          `yaml:"should_contain,omitempty" json:"should_contain,omitempty"`
	GradeThresholds map[string]string `yaml:"grade_thresholds,omitempty" json:"grade_thresholds,omitempty"`
}

// Tolerance maps set-difference sizes to grades for item_set queries.
type Tolerance struct {
	Exact         string `yaml:"exact" json:"exact"`
	Near          string `yaml:"near" json:"near"`
	NearThreshold int    `yaml:"near_threshold" json:"near_threshold"`
	Far           string `yaml:"far" json:"far"`
	Wrong         string `yaml:"wrong" json:"wrong"`
}

// DefaultTolerance is applied when an item_set query omits the block.
var DefaultTolerance = Tolerance{Exact: "A", Near: "B", NearThreshold: 3, Far: "C", Wrong: "F"}

// LoadQueries parses queries.yaml (a top-level list of Query).
func LoadQueries(path string) ([]Query, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("harness: read queries: %w", err)
	}
	var qs []Query
	if err := yaml.Unmarshal(raw, &qs); err != nil {
		return nil, fmt.Errorf("harness: decode %s: %w", path, err)
	}
	seen := map[string]struct{}{}
	for i, q := range qs {
		if q.ID == "" || q.Question == "" || q.Category == "" {
			return nil, fmt.Errorf("harness: query %d: id, question, category required", i)
		}
		if _, dup := seen[q.ID]; dup {
			return nil, fmt.Errorf("harness: duplicate query id %q", q.ID)
		}
		seen[q.ID] = struct{}{}
		switch q.Expected.Kind {
		case "item_set":
			if len(q.Expected.ItemIDs) == 0 {
				return nil, fmt.Errorf("harness: query %q: item_set needs item_ids", q.ID)
			}
		case "content_check":
			if len(q.Expected.MustContain) == 0 {
				return nil, fmt.Errorf("harness: query %q: content_check needs must_contain", q.ID)
			}
		default:
			return nil, fmt.Errorf("harness: query %q: unknown expected.kind %q", q.ID, q.Expected.Kind)
		}
	}
	if len(qs) == 0 {
		return nil, fmt.Errorf("harness: %s: no queries", path)
	}
	return qs, nil
}

// parsePercent turns "100%", ">=80%", "<50%" into a 0..1 threshold
// (the comparison operator is implied by grade rank; only the number
// matters here).
func parsePercent(s string) (float64, error) {
	t := strings.TrimSpace(s)
	t = strings.TrimPrefix(t, ">=")
	t = strings.TrimPrefix(t, "<")
	t = strings.TrimSuffix(t, "%")
	var v float64
	if _, err := fmt.Sscanf(strings.TrimSpace(t), "%f", &v); err != nil {
		return 0, fmt.Errorf("harness: bad percent %q", s)
	}
	return v / 100, nil
}
