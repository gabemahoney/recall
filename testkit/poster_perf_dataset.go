package testkit

// The seeded poster performance dataset (SR-18.4, SR-20): the shared
// data set of the poster-read performance tests. Epic 11's poster-list
// p95 test and Epic 16's name-lookup p95 test both run over it, so the
// names are realistic enough for lookup. Nothing of that size is
// committed: the data is generated at run time, from a seed, into a
// test-owned state directory.
//
// # Two steps
//
//   - PlanPosterPerfDataset is pure: from a seed and sizes it decides
//     every poster ID, flag, name, rename and current name, in memory.
//     The same seed and sizes always give the same plan; a different
//     seed gives a different one. The plan is also the expected data a
//     test compares reads against.
//   - GeneratePosterPerfDataset writes a plan into a fresh tb.TempDir
//     state directory through the real poster write path: Epic 9's
//     core poster recorder (core.ConnectorInstance.ApplyPosterReports)
//     on a TestClock, one poster-report round per name, so names are
//     normalized and accrued by the store's own rules and nothing is
//     written by raw SQL. The write handle is closed before it
//     returns; a test opens its own read handle with OpenStore, the
//     way serve opens a state directory. The testing package removes
//     the directory when the test ends, pass or fail.
//
// # Shape
//
// Exactly Sizes.Posters posters and exactly Sizes.Names accrued names
// (poster_names rows):
//
//   - three connector instances (PosterPerfInstances), weighted
//     50/30/20; placeholder-shaped native IDs, PosterPerfNativePrefix
//     plus a six-digit number;
//   - bot flag true, false and unknown (20/70/10) and gone true, false
//     and unknown (10/75/15); half of the gone posters are reported
//     not gone first and gone in the last round (latest flag wins);
//   - one poster in fifty has no name at all (reported with flags
//     only); every other poster has 1 to PosterPerfMaxNamesPerPoster
//     names, accrued one per round, so every name but the last is a
//     past name (a rename); about one multi-name poster in ten is
//     renamed back to an earlier name in the last round (A->B->A);
//   - mixed name lengths, from two-letter first names to long
//     double-barrelled names, handles, accented and non-Latin names;
//     a shared pool puts the same name on many posters, and bot
//     posters carry bot-style names.
//
// The draws use a PCG source and this file's own reductions, never
// math/rand's derived helpers, so a plan does not change with the Go
// release. Epic 16 may extend the generator (a new option, a new
// accessor) but must not change the plan PosterPerfSeed and
// PosterPerfFullSizes give, which this Epic's result was measured on.
//
// The native-ID prefix is registered in the SR-10.1 deny-set
// (AllPosterPerfIDLiterals): a test outside testkit reads IDs and
// names from the plan, never types them. The name-lookup timing's
// query mix (PosterPerfLookupQueries) lives here for the same reason.

import (
	"context"
	"fmt"
	"math/rand/v2"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/namematch"
	"github.com/gabemahoney/recall/internal/namenorm"
	"github.com/gabemahoney/recall/internal/store"
)

// The SR-20 dataset parameters.
const (
	// PosterPerfSeed is the seed of the SR-20 performance dataset.
	PosterPerfSeed uint64 = 20261005
	// PosterPerfMaxNamesPerPoster caps one poster's accrued names.
	PosterPerfMaxNamesPerPoster = 24
	// PosterPerfNativePrefix starts every generated native poster ID.
	PosterPerfNativePrefix = "U0PERF"
	// posterPerfMaxPosters is the most posters a six-digit native ID
	// numbers.
	posterPerfMaxPosters = 999_999
)

// Instances of the dataset. Work and home are the instance names the
// other fixture families use; lab is the third.
const (
	PosterPerfInstanceWork = ConnectorsInstanceWork
	PosterPerfInstanceHome = ConnectorsInstanceHome
	PosterPerfInstanceLab  = "lab"
)

// PosterPerfInstances lists the dataset's instances in weight order
// (50%, 30%, 20% of the posters).
var PosterPerfInstances = []string{PosterPerfInstanceWork, PosterPerfInstanceHome, PosterPerfInstanceLab}

// AllPosterPerfIDLiterals is the dataset's distinctive ID literal for
// the SR-10.1 deny-set: the native-ID prefix, which every generated
// poster ID carries. Names are generic words and are not listed.
var AllPosterPerfIDLiterals = []string{PosterPerfNativePrefix}

// PosterPerfSizes are the requested counts: Posters posters with Names
// accrued names in total.
type PosterPerfSizes struct {
	Posters int
	Names   int
}

// PosterPerfFullSizes is the SR-20 size: 10,000 posters with 50,000
// accrued names.
var PosterPerfFullSizes = PosterPerfSizes{Posters: 10_000, Names: 50_000}

// PosterPerfLookupClass is a class of the SR-20 name-lookup query mix.
type PosterPerfLookupClass string

// The lookup query classes. PosterPerfLookupContinuation has no query
// of its own: it is the continuation pages of the Paged queries.
const (
	// PosterPerfLookupFragment: a short single-token fragment of one to
	// three letters, matching thousands of names by prefix or substring.
	PosterPerfLookupFragment PosterPerfLookupClass = "fragment"
	// PosterPerfLookupFull: a whole single-token name.
	PosterPerfLookupFull PosterPerfLookupClass = "full"
	// PosterPerfLookupTypo: a misspelt token whose best match is a typo.
	PosterPerfLookupTypo PosterPerfLookupClass = "typo"
	// PosterPerfLookupPhonetic: a spelling that matches only by sound
	// (every candidate is phonetic).
	PosterPerfLookupPhonetic PosterPerfLookupClass = "phonetic"
	// PosterPerfLookupMulti: a multi-token query: whole names in other
	// case or without accents, reordered tokens, a misspelt or
	// unfinished last token.
	PosterPerfLookupMulti PosterPerfLookupClass = "multi"
	// PosterPerfLookupExact: exact mode.
	PosterPerfLookupExact PosterPerfLookupClass = "exact"
	// PosterPerfLookupContinuation: a continuation page of a chain.
	PosterPerfLookupContinuation PosterPerfLookupClass = "continuation"
)

// PosterPerfLookupClasses lists the classes in report order.
var PosterPerfLookupClasses = []PosterPerfLookupClass{
	PosterPerfLookupFragment, PosterPerfLookupFull, PosterPerfLookupTypo,
	PosterPerfLookupPhonetic, PosterPerfLookupMulti, PosterPerfLookupExact,
	PosterPerfLookupContinuation,
}

// PosterPerfLookupQuery is one query of the SR-20 name-lookup mix.
type PosterPerfLookupQuery struct {
	Class PosterPerfLookupClass
	// Name is the raw lookup name.
	Name string
	// Exact selects exact mode.
	Exact bool
	// Paged: the timing follows the query's cursor chain to the default
	// delivery budget; every query marked Paged has more candidates
	// than that budget.
	Paged bool
	// TopKind is the match kind of the best candidate over the plan of
	// PosterPerfSeed and PosterPerfFullSizes, checked by the timing so
	// each query exercises its class.
	TopKind string
}

// PosterPerfLookupQueries is the fixed SR-20 name-lookup query mix over
// the plan of PosterPerfSeed and PosterPerfFullSizes. Each query is
// built from the name pools below, so every class has hundreds of
// candidates or more. It is data for the lookup timing only; nothing
// in the plan depends on it.
var PosterPerfLookupQueries = []PosterPerfLookupQuery{
	{Class: PosterPerfLookupFragment, Name: "a", Paged: true, TopKind: "prefix"},
	{Class: PosterPerfLookupFragment, Name: "el", TopKind: "prefix"},
	{Class: PosterPerfLookupFragment, Name: "jo", TopKind: "exact"},
	{Class: PosterPerfLookupFragment, Name: "ng", TopKind: "prefix"},
	{Class: PosterPerfLookupFragment, Name: "kim", TopKind: "prefix"},
	{Class: PosterPerfLookupFragment, Name: "mar", TopKind: "prefix"},
	{Class: PosterPerfLookupFragment, Name: "bot", TopKind: "prefix"},

	{Class: PosterPerfLookupFull, Name: "Chiara", TopKind: "exact"},
	{Class: PosterPerfLookupFull, Name: "Valentina", TopKind: "exact"},
	{Class: PosterPerfLookupFull, Name: "Oluwaseun", TopKind: "exact"},
	{Class: PosterPerfLookupFull, Name: "Max", TopKind: "exact"},

	{Class: PosterPerfLookupTypo, Name: "Valentnia", TopKind: "typo"},
	{Class: PosterPerfLookupTypo, Name: "Kowalsky", TopKind: "typo"},
	{Class: PosterPerfLookupTypo, Name: "Kenjy", TopKind: "typo"},
	{Class: PosterPerfLookupTypo, Name: "Gudrun", TopKind: "typo"},
	{Class: PosterPerfLookupTypo, Name: "Bartholomeu", TopKind: "typo"},

	{Class: PosterPerfLookupPhonetic, Name: "Krystabell", Paged: true, TopKind: "phonetic"},
	{Class: PosterPerfLookupPhonetic, Name: "Fethirstone", TopKind: "phonetic"},
	{Class: PosterPerfLookupPhonetic, Name: "Yoosef", TopKind: "phonetic"},
	{Class: PosterPerfLookupPhonetic, Name: "Thandeewey", TopKind: "phonetic"},

	{Class: PosterPerfLookupMulti, Name: "Deploy Bot", Paged: true, TopKind: "exact"},
	{Class: PosterPerfLookupMulti, Name: "maria garcia", TopKind: "exact"},
	{Class: PosterPerfLookupMulti, Name: "alex kim", TopKind: "exact"},
	{Class: PosterPerfLookupMulti, Name: "Release Helper", TopKind: "exact"},
	{Class: PosterPerfLookupMulti, Name: "kim alex", TopKind: "prefix"},
	{Class: PosterPerfLookupMulti, Name: "valentina kowalsky", TopKind: "typo"},
	{Class: PosterPerfLookupMulti, Name: "deploy bo", TopKind: "prefix"},

	{Class: PosterPerfLookupExact, Name: "Deploy Bot", Exact: true, Paged: true, TopKind: "exact"},
	{Class: PosterPerfLookupExact, Name: "alex kim", Exact: true, TopKind: "exact"},
	{Class: PosterPerfLookupExact, Name: "Jo", Exact: true, TopKind: "exact"},
	{Class: PosterPerfLookupExact, Name: "Chiara", Exact: true, TopKind: "exact"},
}

// PosterPerfPoster is one planned poster in its final state.
type PosterPerfPoster struct {
	// ID is the poster ID `<instance>:<native>`.
	ID       string
	Instance string
	Native   string
	// IsBot and Gone are the final flags; nil is unknown.
	IsBot *bool
	Gone  *bool
	// CurrentName is the current name; empty when the poster has none.
	CurrentName string
	// Names are the accrued names (compare form) in first-seen order.
	Names []string

	// goneLate: reported gone=false in round 0, gone=true in the final
	// round.
	goneLate bool
	// renameBack: reported under CurrentName (an earlier name) again in
	// the final round.
	renameBack bool
}

// PosterPerfPlan is a planned dataset.
type PosterPerfPlan struct {
	Seed  uint64
	Sizes PosterPerfSizes
	// Posters are in ascending bytewise ID order, the poster-list order.
	Posters []PosterPerfPoster
}

// NameCount is the number of accrued names over every poster.
func (p *PosterPerfPlan) NameCount() int {
	n := 0
	for i := range p.Posters {
		n += len(p.Posters[i].Names)
	}
	return n
}

// MatcherPosters returns the plan in the matcher's input form, for a
// pure matcher test that needs a large input without a store: posters
// in plan order, each name with its lookup form computed by the shared
// normalization (namenorm), names in first-seen order, and the current
// name flagged. LastSeenSeq is the round the name was last reported in
// (from 1; a renamed-back current name is reported again in a final
// round after every other), so only its order within a poster matches
// what the store keeps. Every call returns fresh slices.
func (p *PosterPerfPlan) MatcherPosters() []namematch.Poster {
	out := make([]namematch.Poster, len(p.Posters))
	for i := range p.Posters {
		pp := &p.Posters[i]
		names := make([]namematch.Name, len(pp.Names))
		for k, n := range pp.Names {
			names[k] = namematch.Name{Display: n, LookupForm: namenorm.Lookup(n), LastSeenSeq: int64(k + 1), IsCurrent: n == pp.CurrentName}
			if pp.renameBack && n == pp.CurrentName {
				names[k].LastSeenSeq = PosterPerfMaxNamesPerPoster + 1
			}
		}
		out[i] = namematch.Poster{ID: pp.ID, Names: names}
	}
	return out
}

// PosterPerfDataset is a plan written into a test-owned state
// directory.
type PosterPerfDataset struct {
	*PosterPerfPlan
	// StateDir is the tb.TempDir state directory holding the data.
	StateDir string
}

// OpenStore opens a read handle on the dataset's state directory, as
// serve does, and closes it on tb cleanup (before the directory is
// removed).
func (d *PosterPerfDataset) OpenStore(tb testing.TB) *store.Store {
	tb.Helper()
	s, err := store.Open(d.StateDir)
	if err != nil {
		tb.Fatalf("testkit.PosterPerfDataset.OpenStore: %v", err)
	}
	tb.Cleanup(func() { _ = s.Close() })
	return s
}

// GeneratePosterPerfDataset plans the dataset for seed and sizes and
// writes it into a fresh tb.TempDir through the core poster recorder.
// It fatals on invalid sizes or a write failure.
func GeneratePosterPerfDataset(tb testing.TB, seed uint64, sizes PosterPerfSizes) *PosterPerfDataset {
	tb.Helper()
	plan, err := PlanPosterPerfDataset(seed, sizes)
	if err != nil {
		tb.Fatalf("testkit.GeneratePosterPerfDataset: %v", err)
	}
	dir := tb.TempDir()
	if err := writePosterPerfDataset(context.Background(), dir, plan); err != nil {
		tb.Fatalf("testkit.GeneratePosterPerfDataset: %v", err)
	}
	return &PosterPerfDataset{PosterPerfPlan: plan, StateDir: dir}
}

// PlanPosterPerfDataset decides the dataset for seed and sizes. Sizes
// are invalid when Posters is outside 1..999,999, or when Names cannot
// be spread over the named posters (all but one in fifty) at 1 to
// PosterPerfMaxNamesPerPoster names each.
func PlanPosterPerfDataset(seed uint64, sizes PosterPerfSizes) (*PosterPerfPlan, error) {
	if sizes.Posters < 1 || sizes.Posters > posterPerfMaxPosters {
		return nil, fmt.Errorf("poster perf dataset: posters must be in 1..%d (got %d)", posterPerfMaxPosters, sizes.Posters)
	}
	unnamed := sizes.Posters / 50
	named := sizes.Posters - unnamed
	if sizes.Names < named || sizes.Names > named*PosterPerfMaxNamesPerPoster {
		return nil, fmt.Errorf("poster perf dataset: %d names cannot spread over %d named posters at 1..%d each (%d posters, %d without a name)",
			sizes.Names, named, PosterPerfMaxNamesPerPoster, sizes.Posters, unnamed)
	}

	r := newPerfRand(seed)
	posters := make([]PosterPerfPoster, sizes.Posters)
	for i := range posters {
		p := &posters[i]
		p.Instance = PosterPerfInstances[r.weighted(50, 30, 20)]
		p.Native = fmt.Sprintf("%s%06d", PosterPerfNativePrefix, i+1)
		id, err := ident.PosterID(p.Instance, p.Native)
		if err != nil {
			return nil, fmt.Errorf("poster perf dataset: %w", err)
		}
		p.ID = id
		p.IsBot = perfFlag(r.weighted(20, 70, 10))
		p.Gone = perfFlag(r.weighted(10, 75, 15))
		p.goneLate = p.Gone != nil && *p.Gone && r.chance(50)
	}

	// Which posters have no name, then how many names each other one
	// accrues, adjusted to the exact total.
	order := r.perm(sizes.Posters)
	counts := make([]int, sizes.Posters)
	namedIdx := order[unnamed:]
	sum := 0
	for _, i := range namedIdx {
		counts[i] = perfNameCount(r)
		sum += counts[i]
	}
	for sum != sizes.Names {
		for _, j := range r.perm(len(namedIdx)) {
			i := namedIdx[j]
			switch {
			case sum < sizes.Names && counts[i] < PosterPerfMaxNamesPerPoster:
				counts[i]++
				sum++
			case sum > sizes.Names && counts[i] > 1:
				counts[i]--
				sum--
			}
			if sum == sizes.Names {
				break
			}
		}
	}

	for i := range posters {
		p := &posters[i]
		p.Names = perfNames(r, p.IsBot != nil && *p.IsBot, counts[i])
		switch {
		case len(p.Names) == 0:
		case len(p.Names) >= 2 && r.chance(10):
			p.renameBack = true
			p.CurrentName = p.Names[r.intn(len(p.Names)-1)]
		default:
			p.CurrentName = p.Names[len(p.Names)-1]
		}
	}

	sort.Slice(posters, func(a, b int) bool { return ident.Compare(posters[a].ID, posters[b].ID) < 0 })
	return &PosterPerfPlan{Seed: seed, Sizes: sizes, Posters: posters}, nil
}

// writePosterPerfDataset applies plan through the core poster recorder:
// round r reports every poster's r-th name (round 0 also its first
// flags and the unnamed posters), and a final round renames back and
// marks the late-gone posters gone. The clock moves a day per round.
func writePosterPerfDataset(ctx context.Context, dir string, plan *PosterPerfPlan) (err error) {
	s, err := store.Open(dir)
	if err != nil {
		return fmt.Errorf("open store: %w", err)
	}
	defer func() {
		if cerr := s.Close(); err == nil && cerr != nil {
			err = fmt.Errorf("close store: %w", cerr)
		}
	}()
	clock := NewTestClock(ContractEpoch)
	cc, err := core.NewConnectorCore(core.NewIngestSink(s), core.WithConnectorClock(clock))
	if err != nil {
		return err
	}
	instances := make(map[string]*core.ConnectorInstance, len(PosterPerfInstances))
	for _, name := range PosterPerfInstances {
		if instances[name], err = cc.Instance(name); err != nil {
			return err
		}
	}

	rounds := 0
	for i := range plan.Posters {
		rounds = max(rounds, len(plan.Posters[i].Names))
	}
	apply := func(report func(p *PosterPerfPoster) (ingest.PosterReport, bool)) error {
		for _, name := range PosterPerfInstances {
			var reports []ingest.PosterReport
			for i := range plan.Posters {
				p := &plan.Posters[i]
				if p.Instance != name {
					continue
				}
				if rep, ok := report(p); ok {
					reports = append(reports, rep)
				}
			}
			if err := instances[name].ApplyPosterReports(ctx, reports); err != nil {
				return err
			}
		}
		clock.Advance(24 * time.Hour)
		return nil
	}

	for round := 0; round < rounds; round++ {
		if err := apply(func(p *PosterPerfPoster) (ingest.PosterReport, bool) {
			rep := ingest.PosterReport{ID: p.Native}
			if round == 0 {
				rep.IsBot = perfIngestFlag(p.IsBot)
				rep.Gone = perfIngestFlag(p.Gone)
				if p.goneLate {
					rep.Gone = ingest.FlagFalse
				}
			} else if round >= len(p.Names) {
				return rep, false
			}
			if round < len(p.Names) {
				rep.Name = p.Names[round]
			}
			return rep, true
		}); err != nil {
			return fmt.Errorf("round %d: %w", round, err)
		}
	}
	if err := apply(func(p *PosterPerfPoster) (ingest.PosterReport, bool) {
		rep := ingest.PosterReport{ID: p.Native}
		if p.renameBack {
			rep.Name = p.CurrentName
		}
		if p.goneLate {
			rep.Gone = ingest.FlagTrue
		}
		return rep, p.renameBack || p.goneLate
	}); err != nil {
		return fmt.Errorf("final round: %w", err)
	}
	return nil
}

// perfRand draws from a PCG source with this file's own reductions, so
// a plan depends on the seed alone.
type perfRand struct{ src *rand.PCG }

func newPerfRand(seed uint64) *perfRand {
	return &perfRand{src: rand.NewPCG(seed, 0x9e3779b97f4a7c15)}
}

// intn returns a value in [0, n).
func (r *perfRand) intn(n int) int { return int(r.src.Uint64() % uint64(n)) }

// chance reports true with probability pct percent.
func (r *perfRand) chance(pct int) bool { return r.intn(100) < pct }

// weighted returns the index of the weight bucket a draw falls in.
func (r *perfRand) weighted(weights ...int) int {
	total := 0
	for _, w := range weights {
		total += w
	}
	v := r.intn(total)
	for i, w := range weights {
		if v < w {
			return i
		}
		v -= w
	}
	return len(weights) - 1
}

// perm returns a permutation of [0, n) (Fisher-Yates).
func (r *perfRand) perm(n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = i
	}
	for i := n - 1; i > 0; i-- {
		j := r.intn(i + 1)
		out[i], out[j] = out[j], out[i]
	}
	return out
}

func (r *perfRand) pick(list []string) string { return list[r.intn(len(list))] }

// perfFlag maps a weighted draw (true, false, unknown) to a flag.
func perfFlag(bucket int) *bool {
	switch bucket {
	case 0:
		v := true
		return &v
	case 1:
		v := false
		return &v
	}
	return nil
}

func perfIngestFlag(b *bool) ingest.Flag {
	if b == nil {
		return ingest.FlagUnknown
	}
	return ingest.FlagOf(*b)
}

// perfNameCount draws a named poster's name count before the total is
// adjusted: mostly a few names, with a long tail of many renames.
func perfNameCount(r *perfRand) int {
	switch r.weighted(25, 40, 25, 10) {
	case 0:
		return 1
	case 1:
		return 2 + r.intn(3)
	case 2:
		return 5 + r.intn(5)
	}
	return 10 + r.intn(PosterPerfMaxNamesPerPoster-9)
}

// perfNames draws n names distinct in compare form, for a bot or a
// human poster.
func perfNames(r *perfRand, bot bool, n int) []string {
	out := make([]string, 0, n)
	seen := make(map[string]struct{}, n)
	for len(out) < n {
		var name string
		for attempt := 0; ; attempt++ {
			if bot {
				name = namenorm.Compare(perfBotName(r))
			} else {
				name = namenorm.Compare(perfHumanName(r))
			}
			if attempt >= 100 {
				name = fmt.Sprintf("%s %d", name, attempt)
			}
			if _, dup := seen[name]; !dup && name != "" {
				break
			}
		}
		seen[name] = struct{}{}
		out = append(out, name)
	}
	return out
}

func perfHumanName(r *perfRand) string {
	switch r.weighted(10, 12, 45, 10, 12, 6, 5) {
	case 0:
		return r.pick(perfSharedNames)
	case 1:
		return r.pick(perfFirstNames)
	case 2:
		return r.pick(perfFirstNames) + " " + r.pick(perfSurnames)
	case 3:
		initial := []rune(r.pick(perfFirstNames))[0]
		return r.pick(perfFirstNames) + " " + string(initial) + ". " + r.pick(perfSurnames)
	case 4:
		first := strings.ToLower(r.pick(perfFirstNames))
		last := strings.ToLower(strings.ReplaceAll(r.pick(perfSurnames), " ", ""))
		if r.chance(50) {
			return first + "." + last
		}
		return string([]rune(first)[0]) + last
	case 5:
		return r.pick(perfFirstNames) + " " + r.pick(perfFirstNames) + " " + r.pick(perfSurnames) + "-" + r.pick(perfSurnames)
	}
	return r.pick(perfNonLatinNames)
}

func perfBotName(r *perfRand) string {
	switch r.weighted(25, 60, 15) {
	case 0:
		return r.pick(perfSharedBotNames)
	case 1:
		return r.pick(perfBotStems) + r.pick(perfBotSuffixes)
	}
	return fmt.Sprintf("%s-runner-%d", strings.ToLower(r.pick(perfBotStems)), 1+r.intn(40))
}

// Name pools. Short and long, accented and plain, Latin and not.
var (
	perfFirstNames = []string{
		"Al", "Bo", "Li", "Jo", "Ada", "Ana", "Ben", "Cai", "Dev", "Eli",
		"Ian", "Kai", "Leo", "Max", "Mia", "Noa", "Ola", "Raj", "Sam", "Uma",
		"Zoë", "Amara", "Andrés", "Anaïs", "Beatriz", "Björn", "Chiara",
		"Dmitri", "Élodie", "Emeka", "Farah", "François", "Gökhan", "Guðrún",
		"Hana", "Håkon", "Inés", "Ingrid", "Isabela", "Joaquín", "José",
		"Jürgen", "Kalani", "Kenji", "Laleh", "Łukasz", "Malak", "Mateo",
		"Mikaela", "Nadia", "Nikolai", "Oluwaseun", "Priya", "Renée", "Rohan",
		"Saoirse", "Siobhán", "Søren", "Tatiana", "Thandiwe", "Ulrich",
		"Valentina", "Wei", "Ximena", "Yusuf", "Zainab", "Alessandro",
		"Bartholomew", "Christabel", "Evangeline", "Maximiliana",
	}
	perfSurnames = []string{
		"Ng", "Xu", "Kim", "Lee", "Ito", "Diaz", "Rossi", "Okafor", "Nguyễn",
		"Müller", "Núñez", "Dvořák", "Çelik", "Brontë", "García", "Kowalski",
		"Ólafsdóttir", "Andersson", "Petrov", "Haddad", "Mensah", "Tanaka",
		"Silva", "Novak", "Fischer", "Moreau", "O'Brien", "MacLeod",
		"van der Berg", "Yamamoto", "Kapoor", "Abernathy", "Featherstonehaugh",
		"Wójcik", "Lindqvist", "Popescu", "Schäfer", "Ferreira", "Bianchi",
		"Chowdhury", "Dubois", "Eriksen", "Fontaine", "Gallagher", "Hernández",
		"Ivanova", "Jaramillo", "Kuznetsov", "Larsen", "Mwangi", "Nakamura",
		"Oyelaran", "Pereira", "Quintero", "Ramírez", "Sørensen", "Takahashi",
		"Udeh", "Villanueva", "Whitfield", "Yılmaz", "Zieliński",
	}
	perfNonLatinNames = []string{
		"Дмитрий", "Дмитрий Петров", "Анна", "王伟", "李娜", "さくら", "田中 花子",
		"Αθηνά", "Νίκος Παππάς", "김민준", "محمد", "Ἀλέξανδρος",
	}
	// perfSharedNames are drawn often enough that many posters share
	// each of them.
	perfSharedNames = []string{
		"Alex Kim", "Sam Lee", "Jordan Rossi", "María García", "Chris Ng",
		"Taylor Silva", "Jo", "Max", "José Núñez", "Ana Müller",
	}
	perfSharedBotNames = []string{"Deploy Bot", "Build Bot", "Release Helper", "Standup Bot"}
	perfBotStems       = []string{
		"Deploy", "Build", "Release", "Triage", "Standup", "Pager", "Lint",
		"Docs", "Metrics", "Backup", "Review", "Calendar", "Weather", "Alert",
		"Søk", "Café",
	}
	perfBotSuffixes = []string{" Bot", " Helper", "-bot", " Assistant", " Runner", " Notifier"}
)
