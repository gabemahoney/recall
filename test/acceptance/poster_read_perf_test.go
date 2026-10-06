//go:build release

package acceptance

// Scope: poster-read performance (SR-20), release tier. The poster
// reads are timed at the core operation over an open store handle, the
// form `recall serve` uses: no CLI process spawn and no MCP transport
// inside the timing. The data is the shared seeded poster performance
// dataset (testkit.GeneratePosterPerfDataset at PosterPerfSeed and
// PosterPerfFullSizes: 10,000 posters with 50,000 accrued names),
// generated once into a test-owned temp directory that every subtest
// reads and that the testing package removes when the test ends, pass
// or fail.
//
// Covered here: the poster-list page p95 at the default k (100 ms) and
// the name-lookup p95 (200 ms) over testkit.PosterPerfLookupQueries, a
// fixed mix of short fragments, whole names, typos, phonetic-only
// spellings, multi-token queries, exact mode and continuation pages.
//
// Not here: poster-list and lookup semantics (filters, ranking, scores,
// paging arithmetic, cursors), which the untagged core, store, matcher
// and acceptance tests own. The list chains below check only that each
// one returns the matching posters in order, and the lookups only that
// each query reaches its class (best match kind, full first page, a
// budget-long chain of distinct posters in score order), so a fast
// wrong answer cannot pass.
//
// Runs only through `make release-validate`; the untagged suite never
// compiles this file.

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

const (
	// posterListP95Budget is SR-20's poster-list page target.
	posterListP95Budget = 100 * time.Millisecond
	// posterListMinSamples is the fewest timed page fetches the p95 is
	// taken over.
	posterListMinSamples = 200
	// posterListDefaultChainRounds is how often each filter's
	// default-budget chain (a first page and its continuations) is
	// timed.
	posterListDefaultChainRounds = 10

	// posterLookupP95Budget is SR-20's name-lookup target.
	posterLookupP95Budget = 200 * time.Millisecond
	// posterLookupMinSamples is the fewest timed lookups the p95 is
	// taken over.
	posterLookupMinSamples = 200
	// posterLookupRounds is how often the whole query mix is timed.
	posterLookupRounds = 6
)

// posterListPerfFilter is one poster-list filter: the request's
// filters and the planned posters they match.
type posterListPerfFilter struct {
	name    string
	req     core.PosterListRequest
	matches func(p testkit.PosterPerfPoster) bool
}

func posterListPerfFilters() []posterListPerfFilter {
	isTrue := func(b *bool) bool { return b != nil && *b }
	isFalse := func(b *bool) bool { return b != nil && !*b }
	out := []posterListPerfFilter{
		{"unfiltered", core.PosterListRequest{}, func(testkit.PosterPerfPoster) bool { return true }},
		{"bot=true", core.PosterListRequest{Bot: ptr(true)}, func(p testkit.PosterPerfPoster) bool { return isTrue(p.IsBot) }},
		{"bot=false", core.PosterListRequest{Bot: ptr(false)}, func(p testkit.PosterPerfPoster) bool { return isFalse(p.IsBot) }},
		{"include_gone=false", core.PosterListRequest{IncludeGone: ptr(false)}, func(p testkit.PosterPerfPoster) bool { return !isTrue(p.Gone) }},
	}
	for _, inst := range testkit.PosterPerfInstances {
		out = append(out, posterListPerfFilter{
			"source=" + inst, core.PosterListRequest{Source: ptr(inst)},
			func(p testkit.PosterPerfPoster) bool { return p.Instance == inst },
		})
	}
	// The sparsest combination: every filter at once on the smallest
	// instance, so a page scans the most rows per result.
	lab := testkit.PosterPerfInstanceLab
	out = append(out, posterListPerfFilter{
		"bot=true,source=" + lab + ",include_gone=false",
		core.PosterListRequest{Bot: ptr(true), Source: ptr(lab), IncludeGone: ptr(false)},
		func(p testkit.PosterPerfPoster) bool {
			return isTrue(p.IsBot) && p.Instance == lab && !isTrue(p.Gone)
		},
	})
	return out
}

// TestPosterReadPerf generates the dataset once and times each poster
// read over one read handle on it.
func TestPosterReadPerf(t *testing.T) {
	start := time.Now()
	d := testkit.GeneratePosterPerfDataset(t, testkit.PosterPerfSeed, testkit.PosterPerfFullSizes)
	t.Logf("dataset: %d posters, %d names (seed %d), generated in %s",
		len(d.Posters), d.NameCount(), d.Seed, time.Since(start).Round(time.Millisecond))
	s := d.OpenStore(t)

	t.Run("ListPageP95", func(t *testing.T) { posterListPageP95(t, d, s) })
	t.Run("LookupP95", func(t *testing.T) { posterLookupP95(t, s) })
}

// posterListPageP95 times poster-list pages at the default k: per
// filter, a default-budget chain (first page and continuations up to
// max_total) several times, and one chain with max_total raised to the
// dataset size, which walks every matching poster, so the
// continuations reach every part of the ID range.
func posterListPageP95(t *testing.T, d *testkit.PosterPerfDataset, s *store.Store) {
	ctx := context.Background()
	filters := posterListPerfFilters()
	walk := func(f posterListPerfFilter, maxTotal *int, timed *[]time.Duration) []string {
		t.Helper()
		req := f.req
		req.MaxTotal = maxTotal
		var ids []string
		for page := 1; ; page++ {
			t0 := time.Now()
			pg, err := core.PosterList(ctx, s, req)
			elapsed := time.Since(t0)
			if err != nil {
				t.Fatalf("%s page %d: %v", f.name, page, err)
			}
			if timed != nil {
				*timed = append(*timed, elapsed)
			}
			if pg.HasMore && len(pg.Results) != core.DefaultK {
				t.Fatalf("%s page %d: %d results with more to come, want the default k %d", f.name, page, len(pg.Results), core.DefaultK)
			}
			for _, r := range pg.Results {
				ids = append(ids, r.ID)
			}
			if !pg.HasMore {
				return ids
			}
			req = core.PosterListRequest{Cursor: *pg.NextCursor}
		}
	}
	whole := ptr(len(d.Posters))

	// Warm-up, untimed: every filter's whole walk once.
	for _, f := range filters {
		walk(f, whole, nil)
	}

	var all []time.Duration
	perFilter := map[string][]time.Duration{}
	for _, f := range filters {
		var want []string
		for _, p := range d.Posters {
			if f.matches(p) {
				want = append(want, p.ID)
			}
		}
		if len(want) == 0 {
			t.Fatalf("%s matches no poster of the dataset", f.name)
		}
		var timed []time.Duration
		budget := want[:min(len(want), core.DefaultMaxTotal)]
		for round := 0; round < posterListDefaultChainRounds; round++ {
			if got := walk(f, nil, &timed); !slices.Equal(got, budget) {
				t.Fatalf("%s default chain: %d posters, want the first %d matching in ID order", f.name, len(got), len(budget))
			}
		}
		if got := walk(f, whole, &timed); !slices.Equal(got, want) {
			t.Fatalf("%s whole walk: %d posters, want all %d matching in ID order", f.name, len(got), len(want))
		}
		perFilter[f.name] = timed
		all = append(all, timed...)
	}

	var lines []string
	for _, f := range filters {
		lines = append(lines, fmt.Sprintf("  %-40s %s", f.name, perfSummary(perFilter[f.name])))
	}
	t.Logf("poster list, default k=%d, per filter:\n%s", core.DefaultK, strings.Join(lines, "\n"))
	t.Logf("poster list p95 RESULT: %s (budget p95 <= %s)", perfSummary(all), posterListP95Budget)

	if len(all) < posterListMinSamples {
		t.Fatalf("only %d timed page fetches, want at least %d", len(all), posterListMinSamples)
	}
	if p95 := percentile(all, 95); p95 > posterListP95Budget {
		t.Fatalf("poster list page p95 %s exceeds the SR-20 budget %s", p95, posterListP95Budget)
	}
}

// posterLookupP95 times name lookups: the whole query mix, each Paged
// query followed through its cursor chain to the default budget, once
// untimed and then posterLookupRounds times. First pages count in their
// query's class, later pages in the continuation class.
func posterLookupP95(t *testing.T, s *store.Store) {
	// A cancellable context, as `recall serve` passes a request's: the
	// lookup's read cost differs between a cancellable context and
	// context.Background, so the timing must use the kind serve uses.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	perClass := map[testkit.PosterPerfLookupClass][]time.Duration{}

	run := func(q testkit.PosterPerfLookupQuery, timed bool) {
		t.Helper()
		label := fmt.Sprintf("%s %q (exact=%t)", q.Class, q.Name, q.Exact)
		req := core.PosterLookupRequest{Name: ptr(q.Name)}
		if q.Exact {
			req.Exact = ptr(true)
		}
		class := q.Class
		seen := map[string]bool{}
		lastScore := 2.0
		for page := 1; ; page++ {
			t0 := time.Now()
			pg, err := core.PosterLookup(ctx, s, req)
			elapsed := time.Since(t0)
			if err != nil {
				t.Fatalf("%s page %d: %v", label, page, err)
			}
			if timed {
				perClass[class] = append(perClass[class], elapsed)
			}
			if page == 1 {
				if len(pg.Results) != core.DefaultK || !pg.HasMore {
					t.Fatalf("%s: first page has %d results (has_more=%t), want a full page of %d with more to come",
						label, len(pg.Results), pg.HasMore, core.DefaultK)
				}
				if got := pg.Results[0].MatchKind; got != q.TopKind {
					t.Fatalf("%s: best match kind %q, want %q", label, got, q.TopKind)
				}
			}
			for _, r := range pg.Results {
				if seen[r.PosterID] || r.Score > lastScore {
					t.Fatalf("%s page %d: %s (score %v) repeated or out of score order", label, page, r.PosterID, r.Score)
				}
				if q.Exact && (r.MatchKind != "exact" || r.Score != 1) {
					t.Fatalf("%s page %d: %s matched as %s at %v in exact mode", label, page, r.PosterID, r.MatchKind, r.Score)
				}
				seen[r.PosterID], lastScore = true, r.Score
			}
			if !q.Paged || !pg.HasMore {
				if q.Paged && (len(seen) != core.DefaultMaxTotal || !pg.MoreBeyondBudget) {
					t.Fatalf("%s: chain delivered %d posters (more_beyond_budget=%t), want the default budget %d cut short",
						label, len(seen), pg.MoreBeyondBudget, core.DefaultMaxTotal)
				}
				return
			}
			req = core.PosterLookupRequest{Cursor: *pg.NextCursor}
			class = testkit.PosterPerfLookupContinuation
		}
	}

	// Warm-up, untimed: the whole mix once.
	for _, q := range testkit.PosterPerfLookupQueries {
		run(q, false)
	}
	for round := 0; round < posterLookupRounds; round++ {
		for _, q := range testkit.PosterPerfLookupQueries {
			run(q, true)
		}
	}

	var all []time.Duration
	var lines []string
	for _, c := range testkit.PosterPerfLookupClasses {
		ds := perClass[c]
		if len(ds) == 0 {
			t.Fatalf("class %s has no timed lookup", c)
		}
		all = append(all, ds...)
		lines = append(lines, fmt.Sprintf("  %-14s %s", c, perfSummary(ds)))
	}
	t.Logf("poster lookup, %d queries x %d rounds, per class:\n%s",
		len(testkit.PosterPerfLookupQueries), posterLookupRounds, strings.Join(lines, "\n"))
	t.Logf("poster lookup p95 RESULT: %s (budget p95 <= %s)", perfSummary(all), posterLookupP95Budget)

	if len(all) < posterLookupMinSamples {
		t.Fatalf("only %d timed lookups, want at least %d", len(all), posterLookupMinSamples)
	}
	if p95 := percentile(all, 95); p95 > posterLookupP95Budget {
		t.Fatalf("poster lookup p95 %s exceeds the SR-20 budget %s", p95, posterLookupP95Budget)
	}
}

// percentile is the nearest-rank pct-th percentile of ds.
func percentile(ds []time.Duration, pct int) time.Duration {
	sorted := append([]time.Duration(nil), ds...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	rank := (pct*len(sorted) + 99) / 100
	return sorted[max(rank, 1)-1]
}

func perfSummary(ds []time.Duration) string {
	return fmt.Sprintf("samples=%d p50=%s p95=%s max=%s",
		len(ds), percentile(ds, 50), percentile(ds, 95), percentile(ds, 100))
}
