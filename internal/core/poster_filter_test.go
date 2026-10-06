package core_test

// Scope: the query poster filter's selection and resolution semantics
// (SR-9.1), once, at the core every surface calls: core.QueryPage with
// testkit.OpenVisibility over the testkit poster-filter fixture
// (testkit/poster_filter_fixture.go), in browse, lexical, semantic (the
// fixture's fake embedder) and hybrid. Names, IDs, message sets and the
// expected matched_posters all come from the fixture.
//
//   - TestPosterFilter_SelectsEveryMessageOfMatchedPosters: every
//     testkit.PosterFilterCase in every mode selects exactly every message
//     of its matched posters (under every name they ever had, with or
//     without a name at ingest) and reports exactly the case's
//     matched_posters: A->B->A by A and by B, the shared name and its case
//     and leading-'@' variants, a poster ID another poster holds as a name
//     (the ID alone), the gone bot, the author-only poster (null current
//     name), and no match (an unknown name, a well-formed unknown ID): an
//     empty, final page with an empty matched_posters and no error. Browse
//     total_matching counts only the selected messages.
//   - TestPosterFilter_SingleShotQueryResolves: core.Query, handed the
//     unresolved filter NewFilter builds, resolves it itself: the same
//     selection, and nothing (no error) for no match.
//   - TestPosterFilter_NoPosterRecords: a state directory holding no
//     poster record (the legacy corpus) gives the no-match page.
//   - TestPosterFilter_ANDsWithOtherFilters: the filter ANDs with scope,
//     a time range, a --filter pair and --author (the same poster: its
//     messages; a different poster: nothing).
//   - TestPosterFilter_RenameMidChainKeepsFrozenSet: after page 1 the
//     fixture's mid-chain script renames a third poster to the chain's
//     name and a matched poster away from it; every later page filters by
//     the frozen set and repeats page 1's matched_posters, current names
//     included, and the chain delivers each selected message exactly once.
//   - TestPosterFilter_EmptyValueIsValidationError: a whitespace-only or
//     empty value is the validation error at NewFilter and at resolution.
//
// Not here: normalization and exact-mode scoring (Epic 16's
// internal/namematch and poster_lookup_test.go); chunk admission on the
// direct chunk legs (chunk_filter_admission_test.go); the store's
// author-set primitives (internal/store); the cursor codec
// (cursor_test.go); query_log capture (query_log_capture_test.go);
// visibility and parity through the real surfaces
// (test/acceptance/poster_filter_test.go).
//
// Helpers carry the PF suffix.

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit"
)

// modesPF are the four query modes.
var modesPF = []coretype.RetrievalMode{
	coretype.RetrievalModeBrowse,
	coretype.RetrievalModeLexical,
	coretype.RetrievalModeSemantic,
	coretype.RetrievalModeHybrid,
}

// textPF is a mode's query text: none for browse, otherwise the token
// every fixture message carries.
func textPF(mode coretype.RetrievalMode) string {
	if mode == coretype.RetrievalModeBrowse {
		return ""
	}
	return testkit.PosterFilterTokenAll
}

// chainPF is the pages of one chain, in order.
type chainPF struct {
	pages []*core.Page
}

// selected returns every matched constituent's item ID across the
// chain, in delivery order (duplicates kept).
func (c chainPF) selected() []int64 {
	var out []int64
	for _, p := range c.pages {
		for _, env := range p.Results {
			for _, m := range env.MatchedConstituents {
				out = append(out, m.ItemID)
			}
		}
	}
	return out
}

// runChainPF runs a fresh QueryPage for spec in mode at page size k and
// follows its cursors to the end. between, when non-nil, runs after
// page 1.
func runChainPF(t *testing.T, h *testkit.Handle, spec core.FilterSpec, mode coretype.RetrievalMode, k int, between func()) chainPF {
	t.Helper()
	ctx := context.Background()
	f, err := core.NewFilter(spec)
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	req := core.PageRequest{Filter: f, Mode: mode, Text: textPF(mode), K: k, KHasValue: true, MaxTotal: core.MaxK}
	var c chainPF
	for n := 1; ; n++ {
		if n > 64 {
			t.Fatalf("chain did not end within 64 pages")
		}
		p, err := core.QueryPage(ctx, h.Store, req, testkit.OpenVisibility, core.WithEmbedder(h.Embedder))
		if err != nil {
			t.Fatalf("QueryPage page %d: %v", n, err)
		}
		c.pages = append(c.pages, p)
		if p.NextCursor == nil {
			return c
		}
		if n == 1 && between != nil {
			between()
		}
		req = core.PageRequest{Cursor: *p.NextCursor}
	}
}

// sortedPF returns ids sorted ascending.
func sortedPF(ids []int64) []int64 {
	out := slices.Clone(ids)
	slices.Sort(out)
	return out
}

// assertSelectedPF fails t unless the chain's matched constituents are
// exactly want's items, each delivered once.
func assertSelectedPF(t *testing.T, h *testkit.Handle, c chainPF, want []testkit.PosterFilterMessage) {
	t.Helper()
	got := c.selected()
	if dup := firstDuplicatePF(got); dup != 0 {
		t.Errorf("item %d delivered more than once across the chain: %v", dup, got)
	}
	wantIDs := sortedPF(testkit.PosterFilterItemIDs(t, h, want))
	if g := slices.Compact(sortedPF(got)); !slices.Equal(g, wantIDs) {
		t.Errorf("selected items %v, want %v (%s)", g, wantIDs, messageIDsPF(want))
	}
}

func firstDuplicatePF(ids []int64) int64 {
	seen := map[int64]bool{}
	for _, id := range ids {
		if seen[id] {
			return id
		}
		seen[id] = true
	}
	return 0
}

func messageIDsPF(msgs []testkit.PosterFilterMessage) []string {
	out := make([]string, len(msgs))
	for i, m := range msgs {
		out[i] = m.ID
	}
	return out
}

// assertMatchedPF fails t unless every page carries exactly want as
// matched_posters: non-nil, the same entries in order, null names
// distinct from values.
func assertMatchedPF(t *testing.T, c chainPF, want []core.MatchedPoster) {
	t.Helper()
	for i, p := range c.pages {
		if p.MatchedPosters == nil {
			t.Errorf("page %d: matched_posters absent, want %s", i+1, renderMatchedPF(want))
			continue
		}
		if !reflect.DeepEqual(p.MatchedPosters, want) {
			t.Errorf("page %d: matched_posters %s, want %s", i+1, renderMatchedPF(p.MatchedPosters), renderMatchedPF(want))
		}
	}
}

func renderMatchedPF(ms []core.MatchedPoster) string {
	name := func(p *string) string {
		if p == nil {
			return "null"
		}
		return fmt.Sprintf("%q", *p)
	}
	out := "["
	for i, m := range ms {
		if i > 0 {
			out += " "
		}
		out += fmt.Sprintf("{%s %s %s}", m.PosterID, name(m.MatchedName), name(m.CurrentName))
	}
	return out + "]"
}

// assertNoMatchPagePF fails t unless c is one empty, final page with an
// empty (present) matched_posters, and, in browse, total_matching 0.
func assertNoMatchPagePF(t *testing.T, c chainPF, mode coretype.RetrievalMode) {
	t.Helper()
	if len(c.pages) != 1 {
		t.Fatalf("no-match chain has %d pages, want 1", len(c.pages))
	}
	p := c.pages[0]
	if len(p.Results) != 0 || p.HasMore || p.NextCursor != nil {
		t.Errorf("no-match page: %d results, has_more %v, cursor %v; want an empty, final page", len(p.Results), p.HasMore, p.NextCursor != nil)
	}
	if p.MatchedPosters == nil || len(p.MatchedPosters) != 0 {
		t.Errorf("no-match page: matched_posters %v (nil %v), want present and empty", p.MatchedPosters, p.MatchedPosters == nil)
	}
	if mode == coretype.RetrievalModeBrowse && (p.TotalMatching == nil || *p.TotalMatching != 0) {
		t.Errorf("no-match browse total_matching %v, want 0", p.TotalMatching)
	}
}

func posterSpecPF(value string) core.FilterSpec {
	return core.FilterSpec{Poster: &value}
}

func TestPosterFilter_SelectsEveryMessageOfMatchedPosters(t *testing.T) {
	t.Parallel()
	h := testkit.LoadPosterFilter(t)
	for _, c := range testkit.PosterFilterCases {
		for _, mode := range modesPF {
			t.Run(c.Name+"/"+string(mode), func(t *testing.T) {
				chain := runChainPF(t, h, posterSpecPF(c.Value), mode, core.MaxK, nil)
				if len(c.Matched) == 0 {
					assertNoMatchPagePF(t, chain, mode)
					return
				}
				assertMatchedPF(t, chain, c.Matched)
				assertSelectedPF(t, h, chain, c.Messages())
				if mode == coretype.RetrievalModeBrowse {
					p := chain.pages[0]
					if want := int64(len(c.Messages())); p.TotalMatching == nil || *p.TotalMatching != want {
						t.Errorf("browse total_matching %v, want %d", p.TotalMatching, want)
					}
				}
			})
		}
	}
}

func TestPosterFilter_SingleShotQueryResolves(t *testing.T) {
	t.Parallel()
	h := testkit.LoadPosterFilter(t)
	for _, c := range []testkit.PosterFilterCase{testkit.PosterFilterCasePastName, testkit.PosterFilterCaseShared, testkit.PosterFilterCaseUnknownName} {
		for _, mode := range modesPF {
			t.Run(c.Name+"/"+string(mode), func(t *testing.T) {
				f, err := core.NewFilter(posterSpecPF(c.Value))
				if err != nil {
					t.Fatalf("NewFilter: %v", err)
				}
				envs, err := core.Query(context.Background(), h.Store, core.QueryRequest{Filter: f, K: core.MaxK, Text: textPF(mode), Mode: mode},
					testkit.OpenVisibility, core.WithEmbedder(h.Embedder))
				if err != nil {
					t.Fatalf("Query: %v", err)
				}
				assertSelectedPF(t, h, chainPF{pages: []*core.Page{{Results: envs}}}, c.Messages())
			})
		}
	}
}

func TestPosterFilter_NoPosterRecords(t *testing.T) {
	t.Parallel()
	h := testkit.Load(t)
	for _, c := range []testkit.PosterFilterCase{testkit.PosterFilterCaseCurrentName, testkit.PosterFilterCaseID} {
		for _, mode := range []coretype.RetrievalMode{coretype.RetrievalModeBrowse, coretype.RetrievalModeLexical} {
			t.Run(c.Name+"/"+string(mode), func(t *testing.T) {
				f, err := core.NewFilter(posterSpecPF(c.Value))
				if err != nil {
					t.Fatalf("NewFilter: %v", err)
				}
				req := core.PageRequest{Filter: f, Mode: mode, K: core.MaxK, KHasValue: true}
				if mode == coretype.RetrievalModeLexical {
					req.Text = testkit.TokenFreq
				}
				p, err := core.QueryPage(context.Background(), h.Store, req, testkit.OpenVisibility)
				if err != nil {
					t.Fatalf("QueryPage: %v", err)
				}
				assertNoMatchPagePF(t, chainPF{pages: []*core.Page{p}}, mode)
			})
		}
	}
}

func TestPosterFilter_ANDsWithOtherFilters(t *testing.T) {
	t.Parallel()
	h := testkit.LoadPosterFilter(t)
	bot := testkit.PosterFilterCaseCurrentName
	nameB := testkit.PosterFilterRenamedBotNameB
	underB := testkit.PosterFilterMessageByID(testkit.PosterFilterMsgBotBConvOne)
	underBTwo := testkit.PosterFilterMessageByID(testkit.PosterFilterMsgBotBConvTwo)
	where := func(pred func(testkit.PosterFilterMessage) bool) []testkit.PosterFilterMessage {
		var out []testkit.PosterFilterMessage
		for _, m := range bot.Messages() {
			if pred(m) {
				out = append(out, m)
			}
		}
		return out
	}
	rows := []struct {
		name string
		spec core.FilterSpec
		want []testkit.PosterFilterMessage
	}{
		{
			name: "scope",
			spec: core.FilterSpec{Scope: testkit.PosterFilterConvTwo},
			want: where(func(m testkit.PosterFilterMessage) bool { return m.Conversation == testkit.PosterFilterConvTwo }),
		},
		{
			name: "time range",
			spec: core.FilterSpec{After: underB.Timestamp, Before: underBTwo.Timestamp},
			want: where(func(m testkit.PosterFilterMessage) bool {
				return !m.Timestamp.Before(underB.Timestamp) && !m.Timestamp.After(underBTwo.Timestamp)
			}),
		},
		{
			name: "filter pair on the name at ingest",
			spec: core.FilterSpec{Pairs: []core.KV{{Key: coretype.MetaAuthorName, Value: nameB, ValueSet: true}}},
			want: where(func(m testkit.PosterFilterMessage) bool { return m.NameAtIngest == nameB }),
		},
		{
			name: "author naming the same poster",
			spec: core.FilterSpec{Author: testkit.PosterFilterRenamedBotID},
			want: bot.Messages(),
		},
		{
			name: "author naming a different poster",
			spec: core.FilterSpec{Author: testkit.PosterFilterSharedCurrentID},
		},
	}
	for _, row := range rows {
		for _, mode := range modesPF {
			t.Run(row.name+"/"+string(mode), func(t *testing.T) {
				spec := row.spec
				v := bot.Value
				spec.Poster = &v
				chain := runChainPF(t, h, spec, mode, core.MaxK, nil)
				assertMatchedPF(t, chain, bot.Matched)
				if len(row.want) == 0 {
					if got := chain.selected(); len(got) != 0 {
						t.Errorf("selected %v, want nothing", got)
					}
					return
				}
				assertSelectedPF(t, h, chain, row.want)
			})
		}
	}
}

func TestPosterFilter_RenameMidChainKeepsFrozenSet(t *testing.T) {
	t.Parallel()
	shared := testkit.PosterFilterCaseShared
	for _, mode := range modesPF {
		t.Run(string(mode), func(t *testing.T) {
			t.Parallel()
			h := testkit.LoadPosterFilter(t)
			ctx := context.Background()
			ran := false
			chain := runChainPF(t, h, posterSpecPF(shared.Value), mode, 1, func() {
				testkit.PosterFilterApplyScript(t, h, testkit.PosterFilterScriptMidChain)
				ran = true
				// Premise: a fresh resolution now differs from the frozen set.
				fresh, err := core.ResolvePosterFilter(ctx, h.Store, shared.Value)
				if err != nil {
					t.Fatalf("ResolvePosterFilter after the mid-chain script: %v", err)
				}
				if !reflect.DeepEqual(fresh, testkit.PosterFilterSharedNameAfterMidChain) {
					t.Fatalf("premise: fresh resolution after the script is %s, want %s",
						renderMatchedPF(fresh), renderMatchedPF(testkit.PosterFilterSharedNameAfterMidChain))
				}
			})
			if !ran {
				t.Fatalf("premise: the chain ended on page 1; the mid-chain script never ran")
			}
			if want := len(shared.Messages()); len(chain.pages) < want {
				t.Errorf("chain has %d pages at k=1, want at least %d", len(chain.pages), want)
			}
			assertMatchedPF(t, chain, shared.Matched)
			assertSelectedPF(t, h, chain, shared.Messages())
		})
	}
}

func TestPosterFilter_EmptyValueIsValidationError(t *testing.T) {
	t.Parallel()
	h := testkit.LoadPosterFilter(t)
	for _, v := range []string{testkit.PosterFilterQueryWhitespace, testkit.PosterFilterQueryEmpty} {
		t.Run(fmt.Sprintf("%q", v), func(t *testing.T) {
			_, err := core.NewFilter(posterSpecPF(v))
			assertEmptyPosterErrPF(t, "NewFilter", err)
			matched, err := core.ResolvePosterFilter(context.Background(), h.Store, v)
			assertEmptyPosterErrPF(t, "ResolvePosterFilter", err)
			if matched != nil {
				t.Errorf("ResolvePosterFilter returned %v with the error", matched)
			}
		})
	}
}

func assertEmptyPosterErrPF(t *testing.T, what string, err error) {
	t.Helper()
	var verr *core.PosterValidationError
	switch {
	case err == nil:
		t.Errorf("%s accepted an empty poster value", what)
	case !errors.Is(err, core.ErrPosterFilterEmpty) || !errors.As(err, &verr) || verr.Param != core.PosterParamPoster:
		t.Errorf("%s: %v; want a *PosterValidationError naming %q wrapping ErrPosterFilterEmpty", what, err, core.PosterParamPoster)
	}
}
