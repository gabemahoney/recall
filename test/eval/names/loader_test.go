package names

// Tests: the name-eval loader's contract on synthetic sets: validation (every rejection class, each naming its file and
// entry) and the per-category counts and shortfall it reports. Every set
// here comes from the synthetic builder (synthset_test.go), in memory or
// under t.TempDir().
//
// Out of scope: the committed set's own content and integrity (contract
// examples, distractors, counts), which the committed-set integrity test
// covers.

import (
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"testing/fstest"

	"gopkg.in/yaml.v3"
)

// synthViolation is one expected violation: its class and the stable
// "<file>: <entry>" prefix that names the offending entry.
type synthViolation struct {
	class error
	file  string
	entry string
}

// leafErrors flattens errors.Join trees into the individual violations.
func leafErrors(err error) []error {
	if j, ok := err.(interface{ Unwrap() []error }); ok {
		var out []error
		for _, e := range j.Unwrap() {
			out = append(out, leafErrors(e)...)
		}
		return out
	}
	return []error{err}
}

// requireViolations fails unless Load rejected the set with every wanted
// violation and with no violation of any other class.
func requireViolations(t *testing.T, set *Set, err error, want []synthViolation) {
	t.Helper()
	if err == nil {
		t.Fatalf("Load accepted the set; want %d violation(s)", len(want))
	}
	if set != nil {
		t.Errorf("Load returned a set together with an error")
	}
	got := leafErrors(err)
	for _, w := range want {
		named := w.file + ": " + w.entry
		found := false
		for _, g := range got {
			if errors.Is(g, w.class) && strings.Contains(g.Error(), named) {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("no violation %q naming %q; got:\n%v", w.class, named, err)
		}
	}
	for _, g := range got {
		expected := false
		for _, w := range want {
			expected = expected || errors.Is(g, w.class)
		}
		if !expected {
			t.Errorf("unexpected violation: %v", g)
		}
	}
}

// synthUnknownField is the field withUnknownField adds; no type of the
// set has it.
const synthUnknownField = "synth_unknown_field"

// withUnknownField returns the YAML document raw with synthUnknownField
// added to one mapping: the root when path is empty, otherwise the first
// item of the list under each key of path in turn (for example
// "posters", "names", "parts" is the first part of the first name of the
// first poster).
func withUnknownField(t *testing.T, raw []byte, path ...string) []byte {
	t.Helper()
	var doc yaml.Node
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("parse synthetic file: %v", err)
	}
	m := doc.Content[0]
	for _, key := range path {
		var list *yaml.Node
		for i := 0; i+1 < len(m.Content); i += 2 {
			if m.Content[i].Value == key {
				list = m.Content[i+1]
			}
		}
		if list == nil || len(list.Content) == 0 {
			t.Fatalf("synthetic file has no item under %q", key)
		}
		m = list.Content[0]
	}
	m.Content = append(m.Content,
		&yaml.Node{Kind: yaml.ScalarNode, Value: synthUnknownField},
		&yaml.Node{Kind: yaml.ScalarNode, Value: "synthetic"})
	out, err := yaml.Marshal(&doc)
	if err != nil {
		t.Fatalf("render synthetic file: %v", err)
	}
	return out
}

// smallSynthCounts is the base of the rejection cases: two queries per
// category, so query 0 is the first sound-alike and poster 8 the
// distractor.
func smallSynthCounts() synthCounts {
	return synthCounts{SoundAlike: 2, Transposition: 2, Nickname: 2, PartialName: 2}
}

func TestLoaderRejectsInvalidSets(t *testing.T) {
	const distractor = 8
	q0 := fmt.Sprintf("query %q", synthQueryID(SoundAlike, 0))
	part := fmt.Sprintf("poster %q: name #1: part #2", synthPosterID(1))
	corpusSrc := fmt.Sprintf("source %q", synthCorpusSource)
	projectSrc := fmt.Sprintf("source %q", synthProjectSource)

	distractorPoster := fmt.Sprintf("poster %q", synthPosterID(distractor))
	q1 := fmt.Sprintf("query %q", synthQueryID(SoundAlike, 1))

	// A case changes the set (mutate), its rendered files (files), or
	// both; either may be nil.
	type rejectCase struct {
		name   string
		mutate func(t *testing.T, s *synthSet)
		files  func(t *testing.T, m fstest.MapFS)
		want   []synthViolation
	}
	cases := []rejectCase{
		{
			name:   "query with zero labels",
			mutate: func(t *testing.T, s *synthSet) { s.Queries[0].Labels = nil },
			want:   []synthViolation{{ErrLabelCount, QueriesFile, q0}},
		},
		{
			name: "query with several labels",
			mutate: func(t *testing.T, s *synthSet) {
				s.Queries[0].Labels = []string{synthPosterID(0), synthPosterID(1)}
			},
			want: []synthViolation{{ErrLabelCount, QueriesFile, q0}},
		},
		{
			name:   "label naming no poster",
			mutate: func(t *testing.T, s *synthSet) { s.Queries[0].Labels = []string{synthPosterID(99)} },
			want:   []synthViolation{{ErrUnknownLabel, QueriesFile, q0}},
		},
		{
			name: "query equal after normalization to a name token of another poster",
			mutate: func(t *testing.T, s *synthSet) {
				s.Queries[0].Text = strings.ToUpper(synthFamily(distractor))
			},
			want: []synthViolation{{ErrAmbiguousLabel, QueriesFile, q0}},
		},
		{
			name: "query equal after normalization to the whole name of another poster",
			mutate: func(t *testing.T, s *synthSet) {
				s.Queries[0].Text = strings.ToLower(synthGiven(1) + "  " + synthFamily(1))
			},
			want: []synthViolation{{ErrAmbiguousLabel, QueriesFile, q0}},
		},
		{
			name:   "query with no source",
			mutate: func(t *testing.T, s *synthSet) { s.Queries[0].Source = "" },
			want:   []synthViolation{{ErrMissingSource, QueriesFile, q0}},
		},
		{
			name:   "name part with no source",
			mutate: func(t *testing.T, s *synthSet) { s.Posters[1].Names[0].Parts[1].Source = "" },
			want:   []synthViolation{{ErrMissingSource, PostersFile, part}},
		},
		{
			name:   "query source absent from the provenance record",
			mutate: func(t *testing.T, s *synthSet) { s.Queries[0].Source = "synth-absent" },
			want:   []synthViolation{{ErrUnknownSource, QueriesFile, q0}},
		},
		{
			name:   "name part source absent from the provenance record",
			mutate: func(t *testing.T, s *synthSet) { s.Posters[1].Names[0].Parts[1].Source = "synth-absent" },
			want:   []synthViolation{{ErrUnknownSource, PostersFile, part}},
		},
		{
			name:   "query source that does not feed the query's category",
			mutate: func(t *testing.T, s *synthSet) { s.Queries[0].Source = synthProjectSource },
			want:   []synthViolation{{ErrSourceScope, QueriesFile, q0}},
		},
		{
			name:   "name part source that does not feed poster names",
			mutate: func(t *testing.T, s *synthSet) { s.Posters[1].Names[0].Parts[1].Source = synthProjectSource },
			want:   []synthViolation{{ErrSourceScope, PostersFile, part}},
		},
		{
			name:   "source retrieval date that is not YYYY-MM-DD",
			mutate: func(t *testing.T, s *synthSet) { s.source(t, synthProjectSource).Retrieved = "02/01/2026" },
			want:   []synthViolation{{ErrIncompleteSource, ProvenanceFile, projectSrc}},
		},
		{
			name:   "corpus source with a share-alike licence",
			mutate: func(t *testing.T, s *synthSet) { s.source(t, synthCorpusSource).License = "CC-BY-SA-4.0" },
			want:   []synthViolation{{ErrLicense, ProvenanceFile, corpusSrc}},
		},
		{
			name:   "corpus source with a non-commercial licence",
			mutate: func(t *testing.T, s *synthSet) { s.source(t, synthCorpusSource).License = "CC-BY-NC-4.0" },
			want:   []synthViolation{{ErrLicense, ProvenanceFile, corpusSrc}},
		},
		{
			name:   "corpus source with the project-example-only licence",
			mutate: func(t *testing.T, s *synthSet) { s.source(t, synthCorpusSource).License = LicenseProjectExample },
			want:   []synthViolation{{ErrLicense, ProvenanceFile, corpusSrc}},
		},
		{
			name:   "project-example source with a corpus licence",
			mutate: func(t *testing.T, s *synthSet) { s.source(t, synthProjectSource).License = "CC0-1.0" },
			want:   []synthViolation{{ErrLicense, ProvenanceFile, projectSrc}},
		},
		{
			name: "query with an unknown category",
			mutate: func(t *testing.T, s *synthSet) {
				s.Queries[0].Category = "misspelling"
				s.recordCounts()
			},
			want: []synthViolation{{ErrUnknownCategory, QueriesFile, q0}},
		},
		{
			name: "source feeding an unknown category",
			mutate: func(t *testing.T, s *synthSet) {
				src := s.source(t, synthProjectSource)
				src.Feeds = append(src.Feeds, "misspelling")
			},
			want: []synthViolation{{ErrUnknownCategory, ProvenanceFile, projectSrc + `: feeds "misspelling"`}},
		},
		{
			name:   "recorded category count disagrees with the data",
			mutate: func(t *testing.T, s *synthSet) { s.Provenance.Counts.Categories[0].Count++ },
			want:   []synthViolation{{ErrCountMismatch, ProvenanceFile, `counts: category "sound-alike"`}},
		},
		{
			name:   "recorded category shortfall disagrees with the data",
			mutate: func(t *testing.T, s *synthSet) { s.Provenance.Counts.Categories[2].Shortfall-- },
			want:   []synthViolation{{ErrCountMismatch, ProvenanceFile, `counts: category "nickname"`}},
		},
		{
			name:   "recorded overall count disagrees with the data",
			mutate: func(t *testing.T, s *synthSet) { s.Provenance.Counts.Overall++ },
			want:   []synthViolation{{ErrCountMismatch, ProvenanceFile, "counts: overall"}},
		},
		{
			name:   "recorded overall shortfall disagrees with the data",
			mutate: func(t *testing.T, s *synthSet) { s.Provenance.Counts.OverallShortfall = 0 },
			want:   []synthViolation{{ErrCountMismatch, ProvenanceFile, "counts: overall"}},
		},
		{
			name:   "recorded per-category target disagrees with the policy",
			mutate: func(t *testing.T, s *synthSet) { s.Provenance.Targets.PerCategory = TargetPerCategory - 1 },
			want:   []synthViolation{{ErrCountMismatch, ProvenanceFile, "targets"}},
		},
		{
			name: "query added without updating the recorded counts",
			mutate: func(t *testing.T, s *synthSet) {
				s.Posters = append(s.Posters, synthPoster(distractor+1))
				s.Queries = append(s.Queries, synthQuery(Transposition, distractor+1))
			},
			want: []synthViolation{
				{ErrCountMismatch, ProvenanceFile, `counts: category "transposition"`},
				{ErrCountMismatch, ProvenanceFile, "counts: overall"},
			},
		},
		{
			name: "zero-entry category omitted from the recorded counts",
			mutate: func(t *testing.T, s *synthSet) {
				var kept []Query
				for _, q := range s.Queries {
					if q.Category != Nickname {
						kept = append(kept, q)
					}
				}
				s.Queries = kept
				s.recordCounts()
				rows := s.Provenance.Counts.Categories
				s.Provenance.Counts.Categories = append(rows[:2:2], rows[3:]...)
			},
			want: []synthViolation{{ErrInvalid, ProvenanceFile, "counts.categories"}},
		},
		{
			name: "violations in several files are all reported",
			mutate: func(t *testing.T, s *synthSet) {
				s.Queries[0].Labels = nil
				s.Posters[1].Names[0].Parts[1].Source = ""
				s.source(t, synthCorpusSource).License = "CC-BY-SA-4.0"
			},
			want: []synthViolation{
				{ErrLabelCount, QueriesFile, q0},
				{ErrMissingSource, PostersFile, part},
				{ErrLicense, ProvenanceFile, corpusSrc},
			},
		},
	}
	// A source missing any one required field; the project-example source is used by
	// no entry, so the incompleteness is the only violation.
	for _, f := range []struct {
		field string
		clear func(*Source)
	}{
		{"title", func(s *Source) { s.Title = "" }},
		{"url", func(s *Source) { s.URL = "" }},
		{"license", func(s *Source) { s.License = "" }},
		{"license_url", func(s *Source) { s.LicenseURL = "" }},
		{"retrieved", func(s *Source) { s.Retrieved = " " }},
		{"feeds", func(s *Source) { s.Feeds = nil }},
		{"selection_method", func(s *Source) { s.SelectionMethod = "" }},
	} {
		cases = append(cases, rejectCase{
			name:   "source missing " + f.field,
			mutate: func(t *testing.T, s *synthSet) { f.clear(s.source(t, synthProjectSource)) },
			want:   []synthViolation{{ErrIncompleteSource, ProvenanceFile, projectSrc}},
		})
	}

	// Structural checks: malformed records, IDs and text (ErrInvalid).
	cases = append(cases, []rejectCase{
		{
			name:   "provenance record with another schema version",
			mutate: func(t *testing.T, s *synthSet) { s.Provenance.Schema = SchemaVersion + 1 },
			want:   []synthViolation{{ErrInvalid, ProvenanceFile, "schema"}},
		},
		{
			name: "provenance category list out of order",
			mutate: func(t *testing.T, s *synthSet) {
				cs := s.Provenance.Categories
				cs[0], cs[1] = cs[1], cs[0]
			},
			want: []synthViolation{{ErrInvalid, ProvenanceFile, "categories"}},
		},
		{
			name: "provenance category list missing a category",
			mutate: func(t *testing.T, s *synthSet) {
				s.Provenance.Categories = s.Provenance.Categories[:len(Categories())-1]
			},
			want: []synthViolation{{ErrInvalid, ProvenanceFile, "categories"}},
		},
		{
			name:   "provenance category list naming an unknown category",
			mutate: func(t *testing.T, s *synthSet) { s.Provenance.Categories[3].ID = "misspelling" },
			want: []synthViolation{
				{ErrUnknownCategory, ProvenanceFile, `categories: category "misspelling"`},
				{ErrInvalid, ProvenanceFile, "categories"},
			},
		},
		{
			name:   "provenance category with no definition",
			mutate: func(t *testing.T, s *synthSet) { s.Provenance.Categories[2].Definition = " " },
			want:   []synthViolation{{ErrInvalid, ProvenanceFile, `category "nickname"`}},
		},
		{
			name:   "source with no id",
			mutate: func(t *testing.T, s *synthSet) { s.source(t, synthProjectSource).ID = "" },
			want:   []synthViolation{{ErrInvalid, ProvenanceFile, "source #2"}},
		},
		{
			name: "duplicate source id",
			mutate: func(t *testing.T, s *synthSet) {
				s.Provenance.Sources = append(s.Provenance.Sources, *s.source(t, synthProjectSource))
			},
			want: []synthViolation{{ErrInvalid, ProvenanceFile, projectSrc}},
		},
		{
			name:   "source of an unknown kind",
			mutate: func(t *testing.T, s *synthSet) { s.source(t, synthProjectSource).Kind = "dictionary" },
			want:   []synthViolation{{ErrInvalid, ProvenanceFile, projectSrc}},
		},
		{
			name:   "poster with no id",
			mutate: func(t *testing.T, s *synthSet) { s.Posters[distractor].ID = "" },
			want:   []synthViolation{{ErrInvalid, PostersFile, fmt.Sprintf("poster #%d", distractor+1)}},
		},
		{
			name:   "duplicate poster id",
			mutate: func(t *testing.T, s *synthSet) { s.Posters[distractor].ID = synthPosterID(1) },
			want:   []synthViolation{{ErrInvalid, PostersFile, fmt.Sprintf("poster %q", synthPosterID(1))}},
		},
		{
			name:   "poster with no names",
			mutate: func(t *testing.T, s *synthSet) { s.Posters[distractor].Names = nil },
			want:   []synthViolation{{ErrInvalid, PostersFile, distractorPoster}},
		},
		{
			name:   "poster name with no parts",
			mutate: func(t *testing.T, s *synthSet) { s.Posters[distractor].Names[0].Parts = nil },
			want:   []synthViolation{{ErrInvalid, PostersFile, distractorPoster + ": name #1"}},
		},
		{
			name: "name part with more than one token",
			mutate: func(t *testing.T, s *synthSet) {
				s.Posters[1].Names[0].Parts[1].Text = synthGiven(1) + " " + synthFamily(1)
			},
			want: []synthViolation{{ErrInvalid, PostersFile, part}},
		},
		{
			name:   "name part with empty text",
			mutate: func(t *testing.T, s *synthSet) { s.Posters[1].Names[0].Parts[1].Text = "" },
			want:   []synthViolation{{ErrInvalid, PostersFile, part}},
		},
		{
			name:   "name part whose text normalizes to nothing",
			mutate: func(t *testing.T, s *synthSet) { s.Posters[1].Names[0].Parts[1].Text = "@" },
			want:   []synthViolation{{ErrInvalid, PostersFile, part}},
		},
		{
			name:   "query with no id",
			mutate: func(t *testing.T, s *synthSet) { s.Queries[0].ID = "" },
			want:   []synthViolation{{ErrInvalid, QueriesFile, "query #1"}},
		},
		{
			name:   "duplicate query id",
			mutate: func(t *testing.T, s *synthSet) { s.Queries[1].ID = s.Queries[0].ID },
			want:   []synthViolation{{ErrInvalid, QueriesFile, q0}},
		},
		{
			name:   "query with the same text as another after normalization",
			mutate: func(t *testing.T, s *synthSet) { s.Queries[1].Text = strings.ToLower(s.Queries[0].Text) },
			want:   []synthViolation{{ErrInvalid, QueriesFile, q1}},
		},
		{
			name:   "query with empty text",
			mutate: func(t *testing.T, s *synthSet) { s.Queries[0].Text = "" },
			want:   []synthViolation{{ErrInvalid, QueriesFile, q0}},
		},
		{
			name:   "query whose text normalizes to nothing",
			mutate: func(t *testing.T, s *synthSet) { s.Queries[0].Text = "@" },
			want:   []synthViolation{{ErrInvalid, QueriesFile, q0}},
		},
		{
			name: "file with a second well-formed YAML document",
			files: func(t *testing.T, m fstest.MapFS) {
				raw := m[PostersFile].Data
				m[PostersFile].Data = append(append(append([]byte{}, raw...), "---\n"...), raw...)
			},
			want: []synthViolation{{ErrInvalid, PostersFile, ""}},
		},
		{
			// The second document fails to parse: only end of input ends
			// the file, a decode error does not.
			name: "file with a malformed second YAML document",
			files: func(t *testing.T, m fstest.MapFS) {
				raw := m[PostersFile].Data
				m[PostersFile].Data = append(append([]byte{}, raw...), "---\nposters: [unclosed\n"...)
			},
			want: []synthViolation{{ErrInvalid, PostersFile, ""}},
		},
	}...)

	// The cap rule's uncapped rows (addUncapped); row 2 is nickname, whose
	// data holds 2 corpus-sourced queries.
	capRule := fmt.Sprintf("selection rule %q: uncapped", synthCapRule)
	capNickname := capRule + `: category "nickname"`
	cases = append(cases, []rejectCase{
		{
			name: "uncapped rows out of category order",
			mutate: func(t *testing.T, s *synthSet) {
				rows := s.addUncapped().Uncapped
				rows[0], rows[1] = rows[1], rows[0]
			},
			want: []synthViolation{{ErrInvalid, ProvenanceFile, capRule}},
		},
		{
			name: "uncapped rows missing a category",
			mutate: func(t *testing.T, s *synthSet) {
				r := s.addUncapped()
				r.Uncapped = append(r.Uncapped[:2:2], r.Uncapped[3:]...)
			},
			want: []synthViolation{{ErrInvalid, ProvenanceFile, capRule}},
		},
		{
			name:   "uncapped row naming an unknown category",
			mutate: func(t *testing.T, s *synthSet) { s.addUncapped().Uncapped[3].Category = "misspelling" },
			want: []synthViolation{
				{ErrUnknownCategory, ProvenanceFile, capRule + `: category "misspelling"`},
				{ErrInvalid, ProvenanceFile, capRule},
			},
		},
		{
			name:   "uncapped row with negative eligible entries",
			mutate: func(t *testing.T, s *synthSet) { s.addUncapped().Uncapped[2].EligibleEntries = -1 },
			want:   []synthViolation{{ErrInvalid, ProvenanceFile, capNickname}},
		},
		{
			name:   "uncapped row with negative targets with an entry",
			mutate: func(t *testing.T, s *synthSet) { s.addUncapped().Uncapped[2].TargetsWithEntry = -1 },
			want:   []synthViolation{{ErrInvalid, ProvenanceFile, capNickname}},
		},
		{
			name: "uncapped row with more targets with an entry than eligible entries",
			mutate: func(t *testing.T, s *synthSet) {
				row := &s.addUncapped().Uncapped[2]
				row.TargetsWithEntry = row.EligibleEntries + 1
			},
			want: []synthViolation{{ErrCountMismatch, ProvenanceFile, capNickname}},
		},
		{
			name:   "category with more corpus-sourced queries than its uncapped targets with an entry",
			mutate: func(t *testing.T, s *synthSet) { s.addUncapped().Uncapped[2].TargetsWithEntry-- },
			want:   []synthViolation{{ErrCountMismatch, ProvenanceFile, capNickname}},
		},
	}...)
	// A poster ID not of the form "work:" and a placeholder native ID; the
	// distractor is labeled by no query, so the shape is the only violation.
	for _, bad := range []struct{ name, id string }{
		{"no instance prefix", synthNativePrefix + "900"},
		{"another instance", "other:" + synthNativePrefix + "900"},
		{"empty native id", Instance + ":"},
		{"native id containing a colon", Instance + ":" + synthNativePrefix + ":900"},
		{"native id containing a space", Instance + ":" + synthNativePrefix + " 900"},
	} {
		cases = append(cases, rejectCase{
			name:   "poster id with " + bad.name,
			mutate: func(t *testing.T, s *synthSet) { s.Posters[distractor].ID = bad.id },
			want:   []synthViolation{{ErrInvalid, PostersFile, fmt.Sprintf("poster %q", bad.id)}},
		})
	}
	// A missing file; the violation names it.
	for _, name := range []string{ProvenanceFile, PostersFile, QueriesFile} {
		cases = append(cases, rejectCase{
			name:  "missing " + name,
			files: func(t *testing.T, m fstest.MapFS) { delete(m, name) },
			want:  []synthViolation{{ErrInvalid, name, ""}},
		})
	}
	// A field no type of the set has, at each level a typo could hit.
	for _, u := range []struct {
		where string
		file  string
		path  []string
	}{
		{"the provenance record", ProvenanceFile, nil},
		{"a provenance source", ProvenanceFile, []string{"sources"}},
		{"a poster", PostersFile, []string{"posters"}},
		{"a poster name part", PostersFile, []string{"posters", "names", "parts"}},
		{"a query", QueriesFile, []string{"queries"}},
	} {
		cases = append(cases, rejectCase{
			name: "unknown field in " + u.where,
			files: func(t *testing.T, m fstest.MapFS) {
				m[u.file].Data = withUnknownField(t, m[u.file].Data, u.path...)
			},
			want: []synthViolation{{ErrInvalid, u.file, ""}},
		})
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := newSynthSet(smallSynthCounts())
			if tc.mutate != nil {
				tc.mutate(t, s)
			}
			m := s.mapFS(t)
			if tc.files != nil {
				tc.files(t, m)
			}
			set, err := Load(m)
			requireViolations(t, set, err, tc.want)
		})
	}
}

func TestLoaderAcceptsNearMisses(t *testing.T) {
	type acceptCase struct {
		name   string
		mutate func(t *testing.T, s *synthSet)
	}
	cases := []acceptCase{
		{
			name:   "unmodified synthetic set",
			mutate: func(t *testing.T, s *synthSet) {},
		},
		{
			name: "query equal after normalization to its own poster's name token",
			mutate: func(t *testing.T, s *synthSet) {
				s.Queries[0].Text = strings.ToUpper(synthGiven(0))
			},
		},
		{
			name:   "query from the project-example source in a category it feeds",
			mutate: func(t *testing.T, s *synthSet) { s.Queries[4].Source = synthProjectSource },
		},
		{
			// Each category's corpus-sourced queries equal its targets
			// with an entry.
			name:   "uncapped rows matching the data",
			mutate: func(t *testing.T, s *synthSet) { s.addUncapped() },
		},
		{
			name: "uncapped row with as many targets with an entry as eligible entries",
			mutate: func(t *testing.T, s *synthSet) {
				row := &s.addUncapped().Uncapped[2]
				row.EligibleEntries = row.TargetsWithEntry
			},
		},
		{
			// Query 4 is the first nickname query; from the project-example source it
			// leaves 1 corpus-sourced nickname query, which 1 target covers.
			name: "project-example query not counted against its category's uncapped targets",
			mutate: func(t *testing.T, s *synthSet) {
				s.Queries[4].Source = synthProjectSource
				s.addUncapped().Uncapped[2].TargetsWithEntry = 1
			},
		},
	}
	for _, l := range AcceptedLicenses() {
		cases = append(cases, acceptCase{
			name:   "corpus source licensed " + l,
			mutate: func(t *testing.T, s *synthSet) { s.source(t, synthCorpusSource).License = l },
		})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := newSynthSet(smallSynthCounts())
			tc.mutate(t, s)
			if _, err := s.load(t); err != nil {
				t.Fatalf("Load rejected the set: %v", err)
			}
		})
	}
}

func TestLoaderCountsAndShortfall(t *testing.T) {
	// Expected rows are hand-derived: shortfall = target - count when
	// below the target (15 per category, 100 overall), otherwise 0.
	row := func(c Category, count, short int) CategoryCount {
		return CategoryCount{Category: c, Count: count, Target: TargetPerCategory, Shortfall: short}
	}
	rows := func(sa, sas, tr, trs, ni, nis, pa, pas int) []CategoryCount {
		return []CategoryCount{
			row(SoundAlike, sa, sas), row(Transposition, tr, trs),
			row(Nickname, ni, nis), row(PartialName, pa, pas),
		}
	}
	cases := []struct {
		name   string
		counts synthCounts
		want   Summary
		short  bool
	}{
		{
			name:   "distinct counts above every target report no shortfall",
			counts: synthCounts{SoundAlike: 16, Transposition: 17, Nickname: 18, PartialName: 52},
			want:   Summary{Categories: rows(16, 0, 17, 0, 18, 0, 52, 0), Overall: 103, OverallTarget: 100},
		},
		{
			name:   "one category below target reports its shortfall and the overall one",
			counts: synthCounts{SoundAlike: 15, Transposition: 15, Nickname: 3, PartialName: 15},
			want:   Summary{Categories: rows(15, 0, 15, 0, 3, 12, 15, 0), Overall: 48, OverallTarget: 100, OverallShortfall: 52},
			short:  true,
		},
		{
			name:   "zero-entry category is reported with count 0 and its full shortfall",
			counts: synthCounts{SoundAlike: 20, Transposition: 20, PartialName: 20},
			want:   Summary{Categories: rows(20, 0, 20, 0, 0, 15, 20, 0), Overall: 60, OverallTarget: 100, OverallShortfall: 40},
			short:  true,
		},
		{
			name:   "set with no queries reports every row at full shortfall",
			counts: synthCounts{},
			want:   Summary{Categories: rows(0, 15, 0, 15, 0, 15, 0, 15), Overall: 0, OverallTarget: 100, OverallShortfall: 100},
			short:  true,
		},
		{
			name:   "exactly 15 per category and 100 overall meet the targets",
			counts: synthCounts{SoundAlike: 15, Transposition: 15, Nickname: 15, PartialName: 55},
			want:   Summary{Categories: rows(15, 0, 15, 0, 15, 0, 55, 0), Overall: 100, OverallTarget: 100},
		},
		{
			name:   "14 in a category is a shortfall of 1 even at 100 overall",
			counts: synthCounts{SoundAlike: 14, Transposition: 15, Nickname: 15, PartialName: 56},
			want:   Summary{Categories: rows(14, 1, 15, 0, 15, 0, 56, 0), Overall: 100, OverallTarget: 100},
			short:  true,
		},
		{
			name:   "99 overall is a shortfall of 1 even with every category at 15",
			counts: synthCounts{SoundAlike: 15, Transposition: 15, Nickname: 15, PartialName: 54},
			want:   Summary{Categories: rows(15, 0, 15, 0, 15, 0, 54, 0), Overall: 99, OverallTarget: 100, OverallShortfall: 1},
			short:  true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := newSynthSet(tc.counts)
			set, err := Load(os.DirFS(s.writeDir(t)))
			if err != nil {
				t.Fatalf("Load rejected the set (a shortfall must be reported, not rejected): %v", err)
			}
			got := set.Summary()
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("Summary:\n got %+v\nwant %+v", got, tc.want)
			}
			if got.HasShortfall() != tc.short {
				t.Errorf("HasShortfall() = %v, want %v", got.HasShortfall(), tc.short)
			}
			// No padding: the loaded entries are exactly the input ones.
			if !reflect.DeepEqual(set.Queries, s.Queries) {
				t.Errorf("loaded %d queries differ from the %d written", len(set.Queries), len(s.Queries))
			}
			if !reflect.DeepEqual(set.Posters, s.Posters) {
				t.Errorf("loaded %d posters differ from the %d written", len(set.Posters), len(s.Posters))
			}
		})
	}
}
