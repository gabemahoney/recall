// Package names loads the name-eval labeled set: the
// posters, the labeled queries and the provenance record committed in
// this directory. It also holds the eval over the set: the two arms
// (phonetic.go: the shipping matcher; embedding.go: the default
// embedding variant and its label-free threshold), the metrics
// and bar (metrics.go) and the results document (results.go).
// The eval command, test/eval/cmd/name-eval, runs them.
//
// The set has four categories in a fixed order (Categories): sound-alikes,
// transpositions, nicknames and partial names. Every query has exactly one
// label, the ID of its one correct poster, and every query and every part
// of a poster name names a source in the provenance record. The record
// also holds the per-category counts and shortfall against the targets
// (TargetOverall, TargetPerCategory), which must match the data.
//
// Load validates the whole set and reports every violation it finds,
// joined with errors.Join; each violation names the file, the entry and
// the reason, and wraps one of the Err* sentinels so callers can test the
// class with errors.Is. A shortfall against the targets is reported in the
// Summary, never rejected.
//
// The loader only reads and checks the set. It uses nothing from the
// matcher (only the phonetic+fuzzy arm calls it); the one normalization
// it applies is namenorm.Lookup, to check that no query equals a name,
// or a name token, of a poster other than its label.
package names

import (
	"bytes"
	"embed"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/gabemahoney/recall/internal/namenorm"
)

// File names of the set, at the root of the fs.FS Load reads.
const (
	ProvenanceFile = "provenance.yaml"
	PostersFile    = "posters.yaml"
	QueriesFile    = "queries.yaml"
)

// SchemaVersion is the provenance record schema this loader reads.
const SchemaVersion = 1

// The targets. A count below its target is a shortfall, reported
// and never padded.
const (
	TargetOverall     = 100
	TargetPerCategory = 15
)

// Instance is the placeholder connector instance every poster ID is on.
const Instance = "work"

// Category is one of the four query categories.
type Category string

// The four categories.
const (
	SoundAlike    Category = "sound-alike"
	Transposition Category = "transposition"
	Nickname      Category = "nickname"
	PartialName   Category = "partial-name"
)

// Categories returns the four categories in the fixed order every
// summary, record and result uses.
func Categories() []Category {
	return []Category{SoundAlike, Transposition, Nickname, PartialName}
}

// Valid reports whether c is one of the four categories.
func (c Category) Valid() bool {
	for _, k := range Categories() {
		if c == k {
			return true
		}
	}
	return false
}

// Source kinds. A corpus source is third-party real-world data; the project-example
// source holds the project-authored examples, which are marked by it.
const (
	KindCorpus         = "corpus"
	KindProjectExample = "project-example"
)

// ScopePosterNames is the feeds entry of a source that supplies poster
// name parts. The other feeds entries are categories.
const ScopePosterNames = "poster-names"

// LicenseProjectExample is the licence value of the project source: written for the
// project, accepted only on a source of kind project-example.
const LicenseProjectExample = "project-internal"

// AcceptedLicenses returns the licence values the policy accepts for a
// corpus source: public domain, CC0, MIT, BSD, Apache-2.0, CC BY and OGL
// v3. Share-alike, non-commercial and research-only terms are absent.
func AcceptedLicenses() []string {
	return []string{
		"public-domain",
		"CC0-1.0",
		"MIT",
		"BSD-2-Clause",
		"BSD-3-Clause",
		"Apache-2.0",
		"CC-BY-3.0",
		"CC-BY-4.0",
		"OGL-UK-3.0",
	}
}

// The rejection classes. Every error Load returns wraps at least one.
var (
	// ErrInvalid: the set is malformed (unreadable file, unknown field,
	// missing or duplicate ID, empty text, bad poster ID, schema or
	// category list).
	ErrInvalid = errors.New("invalid name-eval set")
	// ErrLabelCount: a query has zero labels or several.
	ErrLabelCount = errors.New("query must have exactly one label")
	// ErrUnknownLabel: a query's label names no poster.
	ErrUnknownLabel = errors.New("label names no poster")
	// ErrAmbiguousLabel: a query equals, after namenorm.Lookup, a name or
	// a name token of a poster other than its label.
	ErrAmbiguousLabel = errors.New("query equals a name of a poster other than its label")
	// ErrMissingSource: a query or a poster name part has no source.
	ErrMissingSource = errors.New("entry has no source")
	// ErrUnknownSource: a source ID is absent from the provenance record.
	ErrUnknownSource = errors.New("source is not in the provenance record")
	// ErrSourceScope: an entry's source does not feed that kind of entry
	// (a query's category, or poster names).
	ErrSourceScope = errors.New("source does not feed this entry")
	// ErrIncompleteSource: a provenance source lacks a title, URL,
	// licence, licence URL, valid retrieval date, feeds or selection
	// method.
	ErrIncompleteSource = errors.New("provenance source is incomplete")
	// ErrLicense: a source's licence is outside the accepted policy.
	ErrLicense = errors.New("source licence is outside the accepted policy")
	// ErrUnknownCategory: a category is not one of the four.
	ErrUnknownCategory = errors.New("unknown category")
	// ErrCountMismatch: the recorded targets, counts or shortfall disagree
	// with the data.
	ErrCountMismatch = errors.New("recorded counts disagree with the data")
)

// Provenance is the machine-readable provenance record.
type Provenance struct {
	Schema              int              `yaml:"schema"`
	Targets             Targets          `yaml:"targets"`
	Categories          []CategoryDef    `yaml:"categories"`
	CategoryOverlapRule string           `yaml:"category_overlap_rule"`
	SelectionRules      []SelectionRule  `yaml:"selection_rules"`
	AcceptedLicenses    string           `yaml:"accepted_licenses"`
	Sources             []Source         `yaml:"sources"`
	RejectedSources     []RejectedSource `yaml:"rejected_sources"`
	Counts              RecordedCounts   `yaml:"counts"`
}

// Targets are the recorded targets; they must equal TargetOverall and
// TargetPerCategory.
type Targets struct {
	Overall     int `yaml:"overall"`
	PerCategory int `yaml:"per_category"`
}

// CategoryDef is one category's recorded definition.
type CategoryDef struct {
	ID         Category `yaml:"id"`
	Definition string   `yaml:"definition"`
}

// SelectionRule is one recorded rule of how entries were chosen. A rule
// that caps a category records, in Uncapped, what the rules before it
// yielded per category, so the cap's effect is visible.
type SelectionRule struct {
	ID       string        `yaml:"id"`
	Rule     string        `yaml:"rule"`
	Uncapped []UncappedRow `yaml:"uncapped,omitempty"`
}

// UncappedRow is one category's yield before the cap: the number of
// eligible real entries, and the number of targets with at least one.
// project examples are not counted.
type UncappedRow struct {
	Category         Category `yaml:"category"`
	EligibleEntries  int      `yaml:"eligible_entries"`
	TargetsWithEntry int      `yaml:"targets_with_entry"`
}

// Source is one provenance source.
type Source struct {
	ID              string   `yaml:"id"`
	Kind            string   `yaml:"kind"`
	Title           string   `yaml:"title"`
	URL             string   `yaml:"url"`
	License         string   `yaml:"license"`
	LicenseURL      string   `yaml:"license_url"`
	LicenseNote     string   `yaml:"license_note,omitempty"`
	Retrieved       string   `yaml:"retrieved"`
	Version         string   `yaml:"version,omitempty"`
	Feeds           []string `yaml:"feeds"`
	SelectionMethod string   `yaml:"selection_method"`
	Attribution     string   `yaml:"attribution,omitempty"`
	Notice          string   `yaml:"notice,omitempty"`
}

// RejectedSource is a candidate considered and not used.
type RejectedSource struct {
	Title  string `yaml:"title"`
	URL    string `yaml:"url"`
	Reason string `yaml:"reason"`
}

// RecordedCounts is the record's counts-and-shortfall section.
type RecordedCounts struct {
	Overall          int                   `yaml:"overall"`
	OverallShortfall int                   `yaml:"overall_shortfall"`
	Categories       []RecordedCategoryRow `yaml:"categories"`
}

// RecordedCategoryRow is one category's recorded count and shortfall.
type RecordedCategoryRow struct {
	Category  Category `yaml:"category"`
	Count     int      `yaml:"count"`
	Shortfall int      `yaml:"shortfall"`
}

// Poster is one poster of the set.
type Poster struct {
	// ID is a placeholder poster ID, "work:" and a native ID.
	ID string `yaml:"id"`
	// Note is an optional free-text remark (for example a distractor's
	// origin).
	Note  string `yaml:"note,omitempty"`
	Names []Name `yaml:"names"`
}

// Name is one accrued name of a poster: its parts joined by one space.
type Name struct {
	Parts []NamePart `yaml:"parts"`
}

// NamePart is one token of a name with the source it came from.
type NamePart struct {
	Text   string `yaml:"text"`
	Source string `yaml:"source"`
}

// Text returns the name: its parts joined by one space.
func (n Name) Text() string {
	ts := make([]string, len(n.Parts))
	for i, p := range n.Parts {
		ts[i] = p.Text
	}
	return strings.Join(ts, " ")
}

// Query is one labeled query.
type Query struct {
	ID       string   `yaml:"id"`
	Text     string   `yaml:"text"`
	Category Category `yaml:"category"`
	// Labels holds the correct poster's ID. Load accepts exactly one.
	Labels []string `yaml:"labels"`
	Source string   `yaml:"source"`
	Note   string   `yaml:"note,omitempty"`
}

// Label returns the query's one correct poster ID (Labels[0]); empty when
// the query has no label, which Load never returns.
func (q Query) Label() string {
	if len(q.Labels) == 0 {
		return ""
	}
	return q.Labels[0]
}

// Set is a loaded, validated labeled set.
type Set struct {
	Provenance Provenance
	Posters    []Poster
	Queries    []Query

	posterIdx map[string]int
	sourceIdx map[string]int
}

// Poster returns the poster with the given ID.
func (s *Set) Poster(id string) (Poster, bool) {
	i, ok := s.posterIdx[id]
	if !ok {
		return Poster{}, false
	}
	return s.Posters[i], true
}

// Source returns the provenance source with the given ID.
func (s *Set) Source(id string) (Source, bool) {
	i, ok := s.sourceIdx[id]
	if !ok {
		return Source{}, false
	}
	return s.Provenance.Sources[i], true
}

// IsProjectExample reports whether q is a project-authored example: its source is of
// kind project-example.
func (s *Set) IsProjectExample(q Query) bool {
	src, ok := s.Source(q.Source)
	return ok && src.Kind == KindProjectExample
}

// QueriesIn returns the queries of category c, in file order.
func (s *Set) QueriesIn(c Category) []Query {
	var out []Query
	for _, q := range s.Queries {
		if q.Category == c {
			out = append(out, q)
		}
	}
	return out
}

// Distractors returns the IDs of the posters no query labels, in file
// order.
func (s *Set) Distractors() []string {
	labeled := make(map[string]bool, len(s.Queries))
	for _, q := range s.Queries {
		labeled[q.Label()] = true
	}
	var out []string
	for _, p := range s.Posters {
		if !labeled[p.ID] {
			out = append(out, p.ID)
		}
	}
	return out
}

// Summary computes the set's counts and shortfall.
func (s *Set) Summary() Summary { return Summarize(s.Queries) }

// CategoryCount is one category's count and shortfall against its target.
type CategoryCount struct {
	Category  Category `json:"category"`
	Count     int      `json:"count"`
	Target    int      `json:"target"`
	Shortfall int      `json:"shortfall"`
}

// Summary is the deterministic counts-and-shortfall summary: one row per
// category in the fixed order (a category with no queries has count 0),
// and the overall row.
type Summary struct {
	Categories       []CategoryCount `json:"categories"`
	Overall          int             `json:"overall"`
	OverallTarget    int             `json:"overall_target"`
	OverallShortfall int             `json:"overall_shortfall"`
}

// Summarize counts qs by category against the targets. Queries of an
// unknown category are not counted in any row or in the overall count.
func Summarize(qs []Query) Summary {
	cats := Categories()
	sum := Summary{Categories: make([]CategoryCount, len(cats)), OverallTarget: TargetOverall}
	for i, c := range cats {
		n := 0
		for _, q := range qs {
			if q.Category == c {
				n++
			}
		}
		sum.Categories[i] = CategoryCount{Category: c, Count: n, Target: TargetPerCategory, Shortfall: shortfall(n, TargetPerCategory)}
		sum.Overall += n
	}
	sum.OverallShortfall = shortfall(sum.Overall, TargetOverall)
	return sum
}

func shortfall(n, target int) int {
	if n >= target {
		return 0
	}
	return target - n
}

// HasShortfall reports whether any category or the overall count is below
// its target.
func (s Summary) HasShortfall() bool {
	if s.OverallShortfall > 0 {
		return true
	}
	for _, c := range s.Categories {
		if c.Shortfall > 0 {
			return true
		}
	}
	return false
}

// String renders the summary as one line per category in the fixed
// order, then the overall line.
func (s Summary) String() string {
	var b strings.Builder
	for _, c := range s.Categories {
		fmt.Fprintf(&b, "%s: %d (target %d, shortfall %d)\n", c.Category, c.Count, c.Target, c.Shortfall)
	}
	fmt.Fprintf(&b, "overall: %d (target %d, shortfall %d)\n", s.Overall, s.OverallTarget, s.OverallShortfall)
	return b.String()
}

//go:embed provenance.yaml posters.yaml queries.yaml
var committed embed.FS

// Committed returns the committed set's files as an fs.FS for Load.
func Committed() fs.FS { return committed }

// LoadCommitted loads and validates the committed set.
func LoadCommitted() (*Set, error) { return Load(committed) }

type postersFile struct {
	Posters []Poster `yaml:"posters"`
}

type queriesFile struct {
	Queries []Query `yaml:"queries"`
}

// Load reads ProvenanceFile, PostersFile and QueriesFile from the root of
// fsys and validates them. On any violation it returns a nil Set and every
// violation found, joined.
func Load(fsys fs.FS) (*Set, error) {
	var prov Provenance
	var ps postersFile
	var qs queriesFile
	var errs []error
	for _, f := range []struct {
		name string
		dst  any
	}{{ProvenanceFile, &prov}, {PostersFile, &ps}, {QueriesFile, &qs}} {
		if err := decodeFile(fsys, f.name, f.dst); err != nil {
			errs = append(errs, err)
		}
	}
	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}
	set := &Set{Provenance: prov, Posters: ps.Posters, Queries: qs.Queries}
	v := &validator{set: set}
	v.provenance()
	v.posters()
	v.queries()
	v.counts()
	if len(v.errs) > 0 {
		return nil, errors.Join(v.errs...)
	}
	return set, nil
}

// decodeFile strictly decodes one YAML document: unknown fields and
// trailing documents are errors.
func decodeFile(fsys fs.FS, name string, dst any) error {
	raw, err := fs.ReadFile(fsys, name)
	if err != nil {
		return fmt.Errorf("%s: %w: %v", name, ErrInvalid, err)
	}
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("%s: %w: %v", name, ErrInvalid, err)
	}
	var extra any
	switch err := dec.Decode(&extra); {
	case errors.Is(err, io.EOF):
		return nil
	case err != nil:
		return fmt.Errorf("%s: %w: %v", name, ErrInvalid, err)
	default:
		return fmt.Errorf("%s: %w: more than one YAML document", name, ErrInvalid)
	}
}

type validator struct {
	set  *Set
	errs []error
}

func (v *validator) add(file, entry string, class error, format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	if msg != "" {
		msg = ": " + msg
	}
	v.errs = append(v.errs, fmt.Errorf("%s: %s: %w%s", file, entry, class, msg))
}

func (v *validator) provenance() {
	p := &v.set.Provenance
	const f = ProvenanceFile
	if p.Schema != SchemaVersion {
		v.add(f, "schema", ErrInvalid, "got %d, want %d", p.Schema, SchemaVersion)
	}
	if p.Targets.Overall != TargetOverall || p.Targets.PerCategory != TargetPerCategory {
		v.add(f, "targets", ErrCountMismatch, "got overall %d per category %d, want %d and %d",
			p.Targets.Overall, p.Targets.PerCategory, TargetOverall, TargetPerCategory)
	}
	v.categoryList(f, "categories", len(p.Categories), func(i int) Category { return p.Categories[i].ID })
	for _, c := range p.Categories {
		if c.ID.Valid() && strings.TrimSpace(c.Definition) == "" {
			v.add(f, fmt.Sprintf("category %q", c.ID), ErrInvalid, "no definition")
		}
	}

	v.set.sourceIdx = make(map[string]int, len(p.Sources))
	for i, s := range p.Sources {
		if strings.TrimSpace(s.ID) == "" {
			v.add(f, fmt.Sprintf("source #%d", i+1), ErrInvalid, "no id")
			continue
		}
		entry := fmt.Sprintf("source %q", s.ID)
		if _, dup := v.set.sourceIdx[s.ID]; dup {
			v.add(f, entry, ErrInvalid, "duplicate source id")
			continue
		}
		v.set.sourceIdx[s.ID] = i
		v.source(entry, s)
	}
}

// categoryList checks that a list of n categories is exactly the four in
// the fixed order.
func (v *validator) categoryList(file, entry string, n int, at func(int) Category) {
	order := Categories()
	ok := n == len(order)
	for i := 0; i < n; i++ {
		c := at(i)
		if !c.Valid() {
			v.add(file, fmt.Sprintf("%s: category %q", entry, c), ErrUnknownCategory, "")
			ok = false
			continue
		}
		if i >= len(order) || c != order[i] {
			ok = false
		}
	}
	if !ok {
		v.add(file, entry, ErrInvalid, "must list %s exactly once each, in that order", joinCategories(order))
	}
}

func joinCategories(cs []Category) string {
	s := make([]string, len(cs))
	for i, c := range cs {
		s[i] = string(c)
	}
	return strings.Join(s, ", ")
}

func (v *validator) source(entry string, s Source) {
	const f = ProvenanceFile
	missing := []string{}
	for _, fld := range []struct{ name, val string }{
		{"title", s.Title},
		{"url", s.URL},
		{"license", s.License},
		{"license_url", s.LicenseURL},
		{"retrieved", s.Retrieved},
		{"selection_method", s.SelectionMethod},
	} {
		if strings.TrimSpace(fld.val) == "" {
			missing = append(missing, fld.name)
		}
	}
	if len(s.Feeds) == 0 {
		missing = append(missing, "feeds")
	}
	if len(missing) > 0 {
		v.add(f, entry, ErrIncompleteSource, "missing %s", strings.Join(missing, ", "))
	}
	if strings.TrimSpace(s.Retrieved) != "" {
		if _, err := time.Parse(time.DateOnly, s.Retrieved); err != nil {
			v.add(f, entry, ErrIncompleteSource, "retrieved %q is not a YYYY-MM-DD date", s.Retrieved)
		}
	}
	switch s.Kind {
	case KindCorpus:
		if s.License != "" && !accepted(s.License) {
			v.add(f, entry, ErrLicense, "licence %q (accepted: %s)", s.License, strings.Join(AcceptedLicenses(), ", "))
		}
	case KindProjectExample:
		if s.License != "" && s.License != LicenseProjectExample {
			v.add(f, entry, ErrLicense, "a project-example source has licence %q, got %q", LicenseProjectExample, s.License)
		}
	default:
		v.add(f, entry, ErrInvalid, "kind %q, want %q or %q", s.Kind, KindCorpus, KindProjectExample)
	}
	for _, fd := range s.Feeds {
		if fd != ScopePosterNames && !Category(fd).Valid() {
			v.add(f, fmt.Sprintf("%s: feeds %q", entry, fd), ErrUnknownCategory, "want %s or a category", ScopePosterNames)
		}
	}
}

func accepted(license string) bool {
	for _, l := range AcceptedLicenses() {
		if license == l {
			return true
		}
	}
	return false
}

// checkSource reports a missing, unknown or out-of-scope source. An empty
// scope checks presence and existence only.
func (v *validator) checkSource(file, entry, id, scope string) {
	if strings.TrimSpace(id) == "" {
		v.add(file, entry, ErrMissingSource, "")
		return
	}
	src, ok := v.set.Source(id)
	if !ok {
		v.add(file, entry, ErrUnknownSource, "source %q", id)
		return
	}
	if scope == "" {
		return
	}
	for _, fd := range src.Feeds {
		if fd == scope {
			return
		}
	}
	v.add(file, entry, ErrSourceScope, "source %q does not feed %s", id, scope)
}

func (v *validator) posters() {
	const f = PostersFile
	v.set.posterIdx = make(map[string]int, len(v.set.Posters))
	for i, p := range v.set.Posters {
		if strings.TrimSpace(p.ID) == "" {
			v.add(f, fmt.Sprintf("poster #%d", i+1), ErrInvalid, "no id")
			continue
		}
		entry := fmt.Sprintf("poster %q", p.ID)
		if _, dup := v.set.posterIdx[p.ID]; dup {
			v.add(f, entry, ErrInvalid, "duplicate poster id")
			continue
		}
		v.set.posterIdx[p.ID] = i
		native, ok := strings.CutPrefix(p.ID, Instance+":")
		if !ok || native == "" || strings.ContainsAny(native, ": \t") {
			v.add(f, entry, ErrInvalid, "id must be %q followed by a placeholder native ID", Instance+":")
		}
		if len(p.Names) == 0 {
			v.add(f, entry, ErrInvalid, "no names")
		}
		for j, n := range p.Names {
			nentry := fmt.Sprintf("%s: name #%d", entry, j+1)
			if len(n.Parts) == 0 {
				v.add(f, nentry, ErrInvalid, "no parts")
				continue
			}
			for k, part := range n.Parts {
				pentry := fmt.Sprintf("%s: part #%d", nentry, k+1)
				if strings.TrimSpace(part.Text) == "" || strings.ContainsAny(part.Text, " \t\n") ||
					namenorm.Lookup(part.Text) == "" {
					v.add(f, pentry, ErrInvalid, "text must be one non-empty token")
				}
				v.checkSource(f, pentry, part.Source, ScopePosterNames)
			}
		}
	}
}

func (v *validator) queries() {
	const f = QueriesFile
	// Lookup forms of every poster's names and name tokens, for the
	// ambiguous-label check.
	type owner struct{ form, poster string }
	var forms []owner
	for _, p := range v.set.Posters {
		for _, n := range p.Names {
			whole := namenorm.Lookup(n.Text())
			forms = append(forms, owner{whole, p.ID})
			for _, tok := range strings.Fields(whole) {
				forms = append(forms, owner{tok, p.ID})
			}
		}
	}

	ids := make(map[string]bool, len(v.set.Queries))
	texts := make(map[string]string, len(v.set.Queries))
	for i, q := range v.set.Queries {
		if strings.TrimSpace(q.ID) == "" {
			v.add(f, fmt.Sprintf("query #%d", i+1), ErrInvalid, "no id")
			continue
		}
		entry := fmt.Sprintf("query %q", q.ID)
		if ids[q.ID] {
			v.add(f, entry, ErrInvalid, "duplicate query id")
			continue
		}
		ids[q.ID] = true

		form := namenorm.Lookup(q.Text)
		if form == "" {
			v.add(f, entry, ErrInvalid, "text is empty after normalization")
		} else if prev, dup := texts[form]; dup {
			v.add(f, entry, ErrInvalid, "same text as query %q after normalization", prev)
		} else {
			texts[form] = q.ID
		}

		if !q.Category.Valid() {
			v.add(f, entry, ErrUnknownCategory, "category %q", q.Category)
		}

		if len(q.Labels) != 1 {
			v.add(f, entry, ErrLabelCount, "got %d labels, want exactly 1", len(q.Labels))
		} else if _, ok := v.set.Poster(q.Labels[0]); !ok {
			v.add(f, entry, ErrUnknownLabel, "label %q", q.Labels[0])
		} else if form != "" {
			for _, o := range forms {
				if o.poster != q.Labels[0] && o.form == form {
					v.add(f, entry, ErrAmbiguousLabel, "matches a name of poster %q, label is %q", o.poster, q.Labels[0])
					break
				}
			}
		}

		scope := ""
		if q.Category.Valid() {
			scope = string(q.Category)
		}
		v.checkSource(f, entry, q.Source, scope)
	}
}

// counts compares the recorded counts and shortfall with the data.
func (v *validator) counts() {
	const f = ProvenanceFile
	rec := v.set.Provenance.Counts
	sum := v.set.Summary()
	v.categoryList(f, "counts.categories", len(rec.Categories), func(i int) Category { return rec.Categories[i].Category })
	for _, row := range rec.Categories {
		for _, got := range sum.Categories {
			if got.Category != row.Category {
				continue
			}
			if row.Count != got.Count || row.Shortfall != got.Shortfall {
				v.add(f, fmt.Sprintf("counts: category %q", row.Category), ErrCountMismatch,
					"recorded count %d shortfall %d, data has count %d shortfall %d",
					row.Count, row.Shortfall, got.Count, got.Shortfall)
			}
		}
	}
	if rec.Overall != sum.Overall || rec.OverallShortfall != sum.OverallShortfall {
		v.add(f, "counts: overall", ErrCountMismatch,
			"recorded count %d shortfall %d, data has count %d shortfall %d",
			rec.Overall, rec.OverallShortfall, sum.Overall, sum.OverallShortfall)
	}
	v.uncapped()
}

// uncapped checks each selection rule's recorded pre-cap yield: the four
// categories in the fixed order, no more targets than eligible entries,
// and no more corpus-sourced queries in the data than targets with an
// entry (each such target contributes one query).
func (v *validator) uncapped() {
	const f = ProvenanceFile
	for i, r := range v.set.Provenance.SelectionRules {
		if len(r.Uncapped) == 0 {
			continue
		}
		entry := fmt.Sprintf("selection rule %q: uncapped", r.ID)
		if strings.TrimSpace(r.ID) == "" {
			entry = fmt.Sprintf("selection rule #%d: uncapped", i+1)
		}
		v.categoryList(f, entry, len(r.Uncapped), func(j int) Category { return r.Uncapped[j].Category })
		for _, row := range r.Uncapped {
			if !row.Category.Valid() {
				continue
			}
			rowEntry := fmt.Sprintf("%s: category %q", entry, row.Category)
			corpus := 0
			for _, q := range v.set.QueriesIn(row.Category) {
				if !v.set.IsProjectExample(q) {
					corpus++
				}
			}
			switch {
			case row.EligibleEntries < 0 || row.TargetsWithEntry < 0:
				v.add(f, rowEntry, ErrInvalid, "negative count")
			case row.TargetsWithEntry > row.EligibleEntries:
				v.add(f, rowEntry, ErrCountMismatch,
					"targets with an entry %d exceed eligible entries %d",
					row.TargetsWithEntry, row.EligibleEntries)
			case corpus > row.TargetsWithEntry:
				v.add(f, rowEntry, ErrCountMismatch,
					"data has %d corpus-sourced queries, more than the %d targets with an entry",
					corpus, row.TargetsWithEntry)
			}
		}
	}
}
