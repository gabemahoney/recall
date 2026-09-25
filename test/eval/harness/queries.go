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

// Expected is the hand-labeled ground truth. Kind selects which fields
// of the struct apply:
//
//   - item_set: ItemIDs (message ts values) graded against the
//     returned constituent set with Tolerance.
//   - content_check: MustContain / ShouldContain keyword presence in
//     the returned envelopes, graded with GradeThresholds.
//   - current_decision: ItemIDs / ItemRefs hold the CURRENT set (the
//     messages stating the decision now in force) and StaleItemIDs /
//     StaleItemRefs hold the STALE set (messages stating a superseded
//     version as if it were in force). Graded by envelope rank of the
//     best current versus best stale item; neutral extras are not
//     penalized. Tolerance, MustContain, ShouldContain and
//     GradeThresholds are not allowed, and the Stale* fields are
//     allowed on no other kind.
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

	// StaleItemIDs are corpus message ts values of superseded
	// statements (current_decision only). May be empty only for an
	// evergreen control; must not overlap ItemIDs.
	StaleItemIDs []string `yaml:"stale_item_ids,omitempty" json:"stale_item_ids,omitempty"`
	// StaleItemRefs are the symbolic storyline refs StaleItemIDs were
	// labeled from (current_decision only), mirroring ItemRefs.
	StaleItemRefs []string `yaml:"stale_item_refs,omitempty" json:"stale_item_refs,omitempty"`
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
			if err := rejectStaleFields(q); err != nil {
				return nil, err
			}
		case "content_check":
			if len(q.Expected.MustContain) == 0 {
				return nil, fmt.Errorf("harness: query %q: content_check needs must_contain", q.ID)
			}
			if err := rejectStaleFields(q); err != nil {
				return nil, err
			}
		case "current_decision":
			if err := validateCurrentDecision(q); err != nil {
				return nil, err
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

// rejectStaleFields keeps the stale-answer penalty out of kinds that do
// not declare it: stale_item_ids / stale_item_refs are current_decision
// only.
func rejectStaleFields(q Query) error {
	if len(q.Expected.StaleItemIDs) > 0 {
		return fmt.Errorf("harness: query %q: %s does not allow stale_item_ids (current_decision only)", q.ID, q.Expected.Kind)
	}
	if len(q.Expected.StaleItemRefs) > 0 {
		return fmt.Errorf("harness: query %q: %s does not allow stale_item_refs (current_decision only)", q.ID, q.Expected.Kind)
	}
	return nil
}

// validateCurrentDecision enforces the current_decision label shape:
// a non-empty CURRENT set, no id in both CURRENT and STALE, and none of
// the other kinds' grading fields. An empty STALE set is accepted (the
// evergreen control).
func validateCurrentDecision(q Query) error {
	e := q.Expected
	if len(e.ItemIDs) == 0 {
		return fmt.Errorf("harness: query %q: current_decision needs item_ids", q.ID)
	}
	if e.Tolerance != nil {
		return fmt.Errorf("harness: query %q: current_decision does not allow tolerance", q.ID)
	}
	if len(e.MustContain) > 0 {
		return fmt.Errorf("harness: query %q: current_decision does not allow must_contain", q.ID)
	}
	if len(e.ShouldContain) > 0 {
		return fmt.Errorf("harness: query %q: current_decision does not allow should_contain", q.ID)
	}
	if len(e.GradeThresholds) > 0 {
		return fmt.Errorf("harness: query %q: current_decision does not allow grade_thresholds", q.ID)
	}
	current := make(map[string]struct{}, len(e.ItemIDs))
	for _, id := range e.ItemIDs {
		current[id] = struct{}{}
	}
	for _, id := range e.StaleItemIDs {
		if _, both := current[id]; both {
			return fmt.Errorf("harness: query %q: current_decision id %q is in both item_ids and stale_item_ids", q.ID, id)
		}
	}
	return nil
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
