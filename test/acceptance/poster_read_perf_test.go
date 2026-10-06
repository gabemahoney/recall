//go:build release

package acceptance

// Scope: poster-read performance (SR-20), release tier. The poster
// reads are timed at the core operation over an open store handle, the
// form `recall serve` uses: no CLI process spawn and no MCP transport
// inside the timing. The data is the shared seeded poster performance
// dataset (testkit.GeneratePosterPerfDataset at PosterPerfSeed and
// PosterPerfFullSizes: 10,000 posters with 50,000 accrued names),
// generated into a test-owned temp directory that the testing package
// removes when the test ends, pass or fail.
//
// Covered here: the poster-list page p95 at the default k. Epic 16's
// name-lookup p95 belongs in this file too, over the same dataset.
//
// Not here: poster-list semantics (filters, order, paging arithmetic,
// cursors), which the untagged core, store and acceptance tests own.
// The chains below check only that each one returns the matching
// posters in order, so a fast wrong answer cannot pass.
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

// TestPosterReadPerf_ListPageP95 times poster-list pages at the default
// k: per filter, a default-budget chain (first page and continuations
// up to max_total) several times, and one chain with max_total raised
// to the dataset size, which walks every matching poster, so the
// continuations reach every part of the ID range.
func TestPosterReadPerf_ListPageP95(t *testing.T) {
	ctx := context.Background()
	start := time.Now()
	d := testkit.GeneratePosterPerfDataset(t, testkit.PosterPerfSeed, testkit.PosterPerfFullSizes)
	t.Logf("dataset: %d posters, %d names (seed %d), generated in %s",
		len(d.Posters), d.NameCount(), d.Seed, time.Since(start).Round(time.Millisecond))
	s := d.OpenStore(t)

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
