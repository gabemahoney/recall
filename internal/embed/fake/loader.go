package fake

// JSON-file concept-table loader (SR-10.2 CLI seam).
//
// The unit-tier CLI e2e path (t3.o7w.cc.6t.k5) drives cmd/recall
// against the deterministic fake. cmd/recall must not import testkit
// (production import-graph hygiene), so the concept table crosses that
// boundary as a JSON file: testkit writes the table with the
// keyword-map shape below, sets RECALL_FAKE_CONCEPT_TABLE=<path>, and
// cmd/recall calls LoadConceptTable to hydrate it.
//
// File shape (JSON object, keys=concepts, values=keyword arrays):
//
//	{
//	  "database": ["db", "sqlite", "postgres"],
//	  "network":  ["tcp", "http"]
//	}
//
// Validation reuses NewConceptTable so a hand-authored file gets the
// same duplicate/empty-key rejections as an in-code table — one
// validation site, one error surface.

import (
	"encoding/json"
	"fmt"
	"os"
)

// LoadConceptTable reads a JSON keyword-map file at path and returns
// the *ConceptTable it describes. Errors name the offending path so
// operator diagnostics point at the file, not the loader's internals.
//
// The file is expected to decode as `map[string][]string`. Empty
// files, invalid JSON, and shape mismatches surface as a
// descriptive error; concept-table validation (duplicate concepts,
// empty keys, table size vs Dim) is delegated to NewConceptTable so
// the two entry points share one validator.
func LoadConceptTable(path string) (*ConceptTable, error) {
	if path == "" {
		return nil, fmt.Errorf("fake.LoadConceptTable: path is empty")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("fake.LoadConceptTable: read %q: %w", path, err)
	}
	var m map[string][]string
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, fmt.Errorf("fake.LoadConceptTable: decode %q: %w", path, err)
	}
	tbl, err := NewConceptTable(m)
	if err != nil {
		return nil, fmt.Errorf("fake.LoadConceptTable: build from %q: %w", path, err)
	}
	return tbl, nil
}

// MarshalConceptTableJSON serialises the map form of a ConceptTable
// so testkit can round-trip its canonical table onto disk for the CLI
// seam. Consumers get a stable []byte with a newline terminator so a
// text-editor "cat" is legible.
//
// Order note: the map is unordered by JSON's design, but each
// concept's keyword slice is emitted in the sorted order
// NewConceptTable canonicalised at construction — so the file is
// byte-stable across runs of the same table.
func MarshalConceptTableJSON(t *ConceptTable) ([]byte, error) {
	if t == nil {
		return nil, fmt.Errorf("fake.MarshalConceptTableJSON: nil table")
	}
	m := make(map[string][]string, len(t.entries))
	for _, e := range t.entries {
		kws := make([]string, len(e.keywords))
		copy(kws, e.keywords)
		m[e.concept] = kws
	}
	b, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("fake.MarshalConceptTableJSON: %w", err)
	}
	return append(b, '\n'), nil
}
