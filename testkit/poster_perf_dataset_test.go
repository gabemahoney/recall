package testkit

// Scope: the seeded poster performance dataset (poster_perf_dataset.go,
// SR-18.4): the plan is deterministic per seed and exact in its counts
// at the SR-20 size, it has the shape the poster read performance tests
// rely on, impossible sizes are refused, and the generated state
// directory holds exactly the plan, written through the core poster
// recorder, and is removed when its test ends.
//
// Not here: the performance measurement itself, which is release-tagged
// (test/acceptance/poster_read_perf_test.go). The store write is
// exercised at a reduced size so this file runs in seconds.

import (
	"context"
	"os"
	"reflect"
	"testing"
	"unicode/utf8"

	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/store"
)

// posterPerfSmall is the reduced size the store tests write.
var posterPerfSmall = PosterPerfSizes{Posters: 300, Names: 1500}

func mustPlanPosterPerf(t *testing.T, seed uint64, sizes PosterPerfSizes) *PosterPerfPlan {
	t.Helper()
	p, err := PlanPosterPerfDataset(seed, sizes)
	if err != nil {
		t.Fatalf("PlanPosterPerfDataset(%d, %+v): %v", seed, sizes, err)
	}
	return p
}

func TestPlanPosterPerfDataset_FullSizeExactAndDeterministic(t *testing.T) {
	a := mustPlanPosterPerf(t, PosterPerfSeed, PosterPerfFullSizes)
	b := mustPlanPosterPerf(t, PosterPerfSeed, PosterPerfFullSizes)
	if !reflect.DeepEqual(a, b) {
		t.Fatal("same seed and sizes gave different plans")
	}
	if got := len(a.Posters); got != PosterPerfFullSizes.Posters {
		t.Errorf("posters = %d, want %d", got, PosterPerfFullSizes.Posters)
	}
	if got := a.NameCount(); got != PosterPerfFullSizes.Names {
		t.Errorf("names = %d, want %d", got, PosterPerfFullSizes.Names)
	}
	for i, p := range a.Posters {
		if i > 0 && ident.Compare(a.Posters[i-1].ID, p.ID) >= 0 {
			t.Fatalf("posters not in strictly ascending ID order at %d: %q then %q", i, a.Posters[i-1].ID, p.ID)
		}
		seen := map[string]bool{}
		for _, n := range p.Names {
			if seen[n] {
				t.Fatalf("poster %s accrues %q twice", p.ID, n)
			}
			seen[n] = true
		}
		if len(p.Names) > PosterPerfMaxNamesPerPoster {
			t.Fatalf("poster %s has %d names, cap %d", p.ID, len(p.Names), PosterPerfMaxNamesPerPoster)
		}
	}

	other := mustPlanPosterPerf(t, PosterPerfSeed+1, PosterPerfFullSizes)
	if reflect.DeepEqual(posterPerfIDs(a), posterPerfIDs(other)) {
		t.Error("a different seed gave the same poster IDs")
	}
	if reflect.DeepEqual(posterPerfNames(a), posterPerfNames(other)) {
		t.Error("a different seed gave the same names")
	}
}

// The mix the performance tests rely on: every filter has matches and
// non-matches, and the names exercise renames, sharing, length and
// non-ASCII text.
func TestPlanPosterPerfDataset_Shape(t *testing.T) {
	p := mustPlanPosterPerf(t, PosterPerfSeed, posterPerfSmall)
	var (
		instances, bot, gone   = map[string]int{}, map[string]int{}, map[string]int{}
		owners                 = map[string]map[string]bool{}
		unnamed, renamed, back int
		nonASCII               int
		shortest, longest      = 1 << 30, 0
	)
	for _, ps := range p.Posters {
		instances[ps.Instance]++
		bot[perfFlagString(ps.IsBot)]++
		gone[perfFlagString(ps.Gone)]++
		switch {
		case len(ps.Names) == 0:
			unnamed++
			if ps.CurrentName != "" {
				t.Errorf("poster %s has no names but current name %q", ps.ID, ps.CurrentName)
			}
			continue
		case len(ps.Names) > 1:
			renamed++
		}
		if ps.CurrentName != ps.Names[len(ps.Names)-1] {
			back++
		}
		for _, n := range ps.Names {
			if owners[n] == nil {
				owners[n] = map[string]bool{}
			}
			owners[n][ps.ID] = true
			if !isASCII(n) {
				nonASCII++
			}
			l := utf8.RuneCountInString(n)
			shortest, longest = min(shortest, l), max(longest, l)
		}
	}
	shared := 0
	for _, ids := range owners {
		if len(ids) > 1 {
			shared++
		}
	}

	for _, inst := range PosterPerfInstances {
		if instances[inst] == 0 {
			t.Errorf("no poster in instance %q", inst)
		}
	}
	if len(instances) != len(PosterPerfInstances) {
		t.Errorf("instances = %v, want exactly %v", instances, PosterPerfInstances)
	}
	for _, k := range []string{"true", "false", "unknown"} {
		if bot[k] == 0 {
			t.Errorf("no poster with bot flag %s (bot mix %v)", k, bot)
		}
		if gone[k] == 0 {
			t.Errorf("no poster with gone flag %s (gone mix %v)", k, gone)
		}
	}
	checks := []struct {
		what string
		n    int
	}{
		{"posters without a name", unnamed},
		{"renamed posters (past names)", renamed},
		{"posters renamed back to an earlier name", back},
		{"names shared by several posters", shared},
		{"non-ASCII names", nonASCII},
	}
	for _, c := range checks {
		if c.n == 0 {
			t.Errorf("no %s", c.what)
		}
	}
	if shortest > 3 || longest < 30 {
		t.Errorf("name lengths %d..%d runes, want some of at most 3 and some of at least 30", shortest, longest)
	}
}

func TestPlanPosterPerfDataset_RejectsImpossibleSizes(t *testing.T) {
	cases := []struct {
		name  string
		sizes PosterPerfSizes
	}{
		{"no posters", PosterPerfSizes{Posters: 0, Names: 0}},
		{"negative posters", PosterPerfSizes{Posters: -1, Names: 10}},
		{"more posters than six-digit native IDs", PosterPerfSizes{Posters: 1_000_000, Names: 5_000_000}},
		// 100 posters: 2 without a name, 98 named, each needing one.
		{"fewer names than named posters", PosterPerfSizes{Posters: 100, Names: 97}},
		{"more names than the per-poster cap allows", PosterPerfSizes{Posters: 100, Names: 98*PosterPerfMaxNamesPerPoster + 1}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if p, err := PlanPosterPerfDataset(PosterPerfSeed, c.sizes); err == nil {
				t.Fatalf("PlanPosterPerfDataset(%+v) = %d posters, want an error", c.sizes, len(p.Posters))
			}
		})
	}
	for _, edge := range []PosterPerfSizes{{Posters: 100, Names: 98}, {Posters: 100, Names: 98 * PosterPerfMaxNamesPerPoster}} {
		p, err := PlanPosterPerfDataset(PosterPerfSeed, edge)
		if err != nil {
			t.Fatalf("PlanPosterPerfDataset(%+v): %v", edge, err)
		}
		if p.NameCount() != edge.Names {
			t.Errorf("PlanPosterPerfDataset(%+v) names = %d", edge, p.NameCount())
		}
	}
}

// The generated store holds exactly the plan, the same seed writes the
// same data twice, and each state directory is gone once its test
// ends.
func TestGeneratePosterPerfDataset_StoreHoldsThePlan(t *testing.T) {
	var dirs []string
	snapshots := map[string][]store.Poster{}
	for _, run := range []struct {
		name string
		seed uint64
	}{{"seed", PosterPerfSeed}, {"seed again", PosterPerfSeed}, {"other seed", PosterPerfSeed + 1}} {
		t.Run(run.name, func(t *testing.T) {
			d := GeneratePosterPerfDataset(t, run.seed, posterPerfSmall)
			dirs = append(dirs, d.StateDir)
			got := readAllPosters(t, d.OpenStore(t))
			snapshots[run.name] = got

			if len(got) != posterPerfSmall.Posters {
				t.Fatalf("stored posters = %d, want %d", len(got), posterPerfSmall.Posters)
			}
			names := 0
			for i, sp := range got {
				pp := d.Posters[i]
				names += len(sp.Names)
				if sp.ID != pp.ID || !reflect.DeepEqual(sp.IsBot, pp.IsBot) || !reflect.DeepEqual(sp.Gone, pp.Gone) || sp.CurrentName != pp.CurrentName {
					t.Fatalf("poster %d stored as {%s bot=%s gone=%s current=%q}, planned {%s bot=%s gone=%s current=%q}",
						i, sp.ID, perfFlagString(sp.IsBot), perfFlagString(sp.Gone), sp.CurrentName,
						pp.ID, perfFlagString(pp.IsBot), perfFlagString(pp.Gone), pp.CurrentName)
				}
				stored := make([]string, 0, len(sp.Names))
				for _, n := range sp.Names {
					stored = append(stored, n.Name)
				}
				if !reflect.DeepEqual(stored, pp.Names) {
					t.Fatalf("poster %s names %q, planned %q", sp.ID, stored, pp.Names)
				}
			}
			if names != posterPerfSmall.Names {
				t.Fatalf("stored names = %d, want %d", names, posterPerfSmall.Names)
			}
		})
	}
	for _, dir := range dirs {
		if _, err := os.Stat(dir); !os.IsNotExist(err) {
			t.Errorf("state dir %s still present after its test (stat err %v)", dir, err)
		}
	}
	if !reflect.DeepEqual(snapshots["seed"], snapshots["seed again"]) {
		t.Error("the same seed wrote different data")
	}
	if reflect.DeepEqual(snapshots["seed"], snapshots["other seed"]) {
		t.Error("a different seed wrote the same data")
	}
}

// readAllPosters walks the whole poster list through the store read.
func readAllPosters(t *testing.T, s *store.Store) []store.Poster {
	t.Helper()
	var (
		out   []store.Poster
		after string
	)
	for {
		page, more, err := s.ListPosters(context.Background(), store.PosterListFilter{}, after, 1000)
		if err != nil {
			t.Fatalf("ListPosters: %v", err)
		}
		out = append(out, page...)
		if !more {
			return out
		}
		after = page[len(page)-1].ID
	}
}

func posterPerfIDs(p *PosterPerfPlan) []string {
	out := make([]string, 0, len(p.Posters))
	for _, ps := range p.Posters {
		out = append(out, ps.ID)
	}
	return out
}

func posterPerfNames(p *PosterPerfPlan) [][]string {
	out := make([][]string, 0, len(p.Posters))
	for _, ps := range p.Posters {
		out = append(out, ps.Names)
	}
	return out
}

func isASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= utf8.RuneSelf {
			return false
		}
	}
	return true
}

// perfFlagString spells a tri-state flag.
func perfFlagString(b *bool) string {
	if b == nil {
		return "unknown"
	}
	if *b {
		return "true"
	}
	return "false"
}
