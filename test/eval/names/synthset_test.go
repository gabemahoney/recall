package names

// Shared test helper: the synthetic labeled-set builder.
//
// newSynthSet builds a small, valid name-eval set in memory: posters,
// labeled queries and a provenance record whose recorded counts match
// the data. Tests mutate the exported fields, call recordCounts when a
// change should keep the record consistent, and load the result with
// load (in memory, fstest.MapFS) or writeDir (files under t.TempDir()).
// Nothing is written under test/eval/.
//
// Every poster ID, name token and query text is a placeholder generated
// from an index at run time (synthPosterID, synthGiven, synthFamily,
// synthQueryText), never a typed person's name or a committed-set ID;
// any real name a test needs comes from testkit constants.
//
// Layout: query i labels poster i, so a set with n queries has posters
// 0..n-1 plus one distractor poster n that no query labels. Queries are
// numbered across categories in the fixed category order. Two sources:
// synthCorpusSource (kind corpus, CC0) feeds poster names and every
// category and is the source of every entry; synthProjectSource (kind project-example)
// feeds only nicknames and no entry uses it, so a test can break it
// without touching any entry.
//
// The record has one selection rule and no uncapped rows; addUncapped
// adds a cap rule whose uncapped rows match the data.
//
// The stub arm (stubCandidates, stubArm) stands in for an arm's output:
// each query gets a fixed, ordered candidate list of placeholder posters
// named by index, independent of the matcher.
//
// Used by the loader tests (loader_test.go), the metric and results
// tests (metrics_test.go) and the embedding-arm tests
// (embedding_test.go).

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"testing/fstest"

	"gopkg.in/yaml.v3"
)

// Placeholder IDs of the synthetic set.
const (
	synthNativePrefix  = "U0SYNTH"
	synthCorpusSource  = "synth-corpus"
	synthProjectSource = "synth-project"
)

// synthCounts is the number of queries per category; a category absent
// from the map has none.
type synthCounts map[Category]int

// synthSet is an in-memory labeled set the tests mutate before loading.
type synthSet struct {
	Provenance Provenance
	Posters    []Poster
	Queries    []Query
}

// synthPosterID returns the placeholder ID of poster i.
func synthPosterID(i int) string {
	return fmt.Sprintf("%s:%s%03d", Instance, synthNativePrefix, i)
}

// synthGiven and synthFamily return the two name tokens of poster i.
func synthGiven(i int) string  { return fmt.Sprintf("Given%03d", i) }
func synthFamily(i int) string { return fmt.Sprintf("Family%03d", i) }

// synthQueryText returns the text of query i; it equals no name token.
func synthQueryText(i int) string { return fmt.Sprintf("Variant%03d", i) }

// synthQueryID returns the ID of query i of category c.
func synthQueryID(c Category, i int) string { return fmt.Sprintf("%s-%03d", c, i) }

// synthPoster returns poster i: one name, given and family token, both
// from synthCorpusSource.
func synthPoster(i int) Poster {
	return Poster{ID: synthPosterID(i), Names: []Name{{Parts: []NamePart{
		{Text: synthGiven(i), Source: synthCorpusSource},
		{Text: synthFamily(i), Source: synthCorpusSource},
	}}}}
}

// synthQuery returns query i of category c, labeling poster i.
func synthQuery(c Category, i int) Query {
	return Query{
		ID:       synthQueryID(c, i),
		Text:     synthQueryText(i),
		Category: c,
		Labels:   []string{synthPosterID(i)},
		Source:   synthCorpusSource,
	}
}

// newSynthSet returns a valid set with counts[c] queries in category c,
// one labeled poster per query, one distractor poster and recorded
// counts that match.
func newSynthSet(counts synthCounts) *synthSet {
	s := &synthSet{Provenance: synthProvenance(), Queries: []Query{}}
	for _, c := range Categories() {
		for k := 0; k < counts[c]; k++ {
			i := len(s.Queries)
			s.Queries = append(s.Queries, synthQuery(c, i))
			s.Posters = append(s.Posters, synthPoster(i))
		}
	}
	s.Posters = append(s.Posters, synthPoster(len(s.Queries)))
	s.recordCounts()
	return s
}

// synthProvenance returns a complete record with both sources and no
// counts.
func synthProvenance() Provenance {
	feedsAll := []string{ScopePosterNames}
	var defs []CategoryDef
	for _, c := range Categories() {
		feedsAll = append(feedsAll, string(c))
		defs = append(defs, CategoryDef{ID: c, Definition: "synthetic " + string(c)})
	}
	return Provenance{
		Schema:              SchemaVersion,
		Targets:             Targets{Overall: TargetOverall, PerCategory: TargetPerCategory},
		Categories:          defs,
		CategoryOverlapRule: "synthetic",
		SelectionRules:      []SelectionRule{{ID: "synthetic", Rule: "generated from an index"}},
		AcceptedLicenses:    "synthetic",
		Sources: []Source{
			{
				ID: synthCorpusSource, Kind: KindCorpus,
				Title: "synthetic corpus", URL: "https://example.org/synth-corpus",
				License: "CC0-1.0", LicenseURL: "https://example.org/synth-corpus/license",
				Retrieved: "2026-01-02", Feeds: feedsAll, SelectionMethod: "generated from an index",
			},
			{
				ID: synthProjectSource, Kind: KindProjectExample,
				Title: "synthetic project example", URL: "https://example.org/synth-project",
				License: LicenseProjectExample, LicenseURL: "https://example.org/synth-project/license",
				Retrieved: "2026-01-02", Feeds: []string{string(Nickname)}, SelectionMethod: "named by the project",
			},
		},
	}
}

// recordCounts writes the record's counts and shortfall from the
// current queries, counted here independently of the loader.
func (s *synthSet) recordCounts() {
	short := func(n, target int) int { return max(target-n, 0) }
	rec := RecordedCounts{}
	for _, c := range Categories() {
		n := 0
		for _, q := range s.Queries {
			if q.Category == c {
				n++
			}
		}
		rec.Categories = append(rec.Categories, RecordedCategoryRow{Category: c, Count: n, Shortfall: short(n, TargetPerCategory)})
		rec.Overall += n
	}
	rec.OverallShortfall = short(rec.Overall, TargetOverall)
	s.Provenance.Counts = rec
}

// synthCapRule is the ID of the selection rule addUncapped adds.
const synthCapRule = "synth-cap"

// addUncapped adds a cap selection rule whose uncapped rows, one per
// category in the fixed order, match the current queries: targets with
// an entry equal the category's queries not from synthProjectSource (each
// such target yields one query; project examples are not counted), and
// eligible entries are one more than that. It returns the rule for
// mutation.
func (s *synthSet) addUncapped() *SelectionRule {
	var rows []UncappedRow
	for _, c := range Categories() {
		n := 0
		for _, q := range s.Queries {
			if q.Category == c && q.Source != synthProjectSource {
				n++
			}
		}
		rows = append(rows, UncappedRow{Category: c, EligibleEntries: n + 1, TargetsWithEntry: n})
	}
	rules := &s.Provenance.SelectionRules
	*rules = append(*rules, SelectionRule{ID: synthCapRule, Rule: "at most one entry per target", Uncapped: rows})
	return &(*rules)[len(*rules)-1]
}

// source returns the record's source id for mutation.
func (s *synthSet) source(t *testing.T, id string) *Source {
	t.Helper()
	for i := range s.Provenance.Sources {
		if s.Provenance.Sources[i].ID == id {
			return &s.Provenance.Sources[i]
		}
	}
	t.Fatalf("synthetic set has no source %q", id)
	return nil
}

// files renders the set as the three files Load reads.
func (s *synthSet) files(t *testing.T) map[string][]byte {
	t.Helper()
	out := map[string][]byte{}
	for name, v := range map[string]any{
		ProvenanceFile: s.Provenance,
		PostersFile:    postersFile{Posters: s.Posters},
		QueriesFile:    queriesFile{Queries: s.Queries},
	} {
		raw, err := yaml.Marshal(v)
		if err != nil {
			t.Fatalf("marshal %s: %v", name, err)
		}
		out[name] = raw
	}
	return out
}

// mapFS returns the set's files in memory.
func (s *synthSet) mapFS(t *testing.T) fstest.MapFS {
	t.Helper()
	m := fstest.MapFS{}
	for name, raw := range s.files(t) {
		m[name] = &fstest.MapFile{Data: raw}
	}
	return m
}

// writeDir writes the set's files to a fresh directory under t.TempDir()
// and returns it.
func (s *synthSet) writeDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	for name, raw := range s.files(t) {
		if err := os.WriteFile(filepath.Join(dir, name), raw, 0o644); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
	return dir
}

// load loads the set from memory.
func (s *synthSet) load(t *testing.T) (*Set, error) {
	t.Helper()
	return Load(s.mapFS(t))
}

// mustLoad loads the set from memory and fails the test if Load rejects
// it.
func (s *synthSet) mustLoad(t *testing.T) *Set {
	t.Helper()
	set, err := s.load(t)
	if err != nil {
		t.Fatalf("Load rejected the synthetic set: %v", err)
	}
	return set
}

// synthStubKind is the Kind of every stub-arm candidate.
const synthStubKind = "stub"

// stubCandidates returns one placeholder candidate per poster index, in
// the given order: poster ID synthPosterID(k), the poster's name, Kind
// synthStubKind and a score that falls with the rank, so every field of
// a candidate is distinct per position. An index need not be a poster of
// any set (the metrics only compare IDs with labels).
func stubCandidates(posters ...int) []Candidate {
	out := make([]Candidate, len(posters))
	for rank, k := range posters {
		out[rank] = Candidate{
			PosterID: synthPosterID(k),
			Name:     synthGiven(k) + " " + synthFamily(k),
			Score:    float64(100-rank) / 100,
			Kind:     synthStubKind,
		}
	}
	return out
}

// stubArm returns a stand-in arm's lists for the set: query i (the index
// into s.Queries, so query i labels poster i) gets
// stubCandidates(ranked[i]...); every other query gets an empty list.
func (s *synthSet) stubArm(ranked map[int][]int) CandidateLists {
	out := make(CandidateLists, len(s.Queries))
	for i, q := range s.Queries {
		out[q.ID] = stubCandidates(ranked[i]...)
	}
	return out
}
