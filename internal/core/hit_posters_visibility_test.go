package core_test

// Scope: the posters on query hits (SR-9.2) under a restricted caller
// (SR-12.4): a declared bot caller, through the caller gate's own
// decision (core.GatedVisibility over the poster-filter fixture's
// enforced connector deployment, membership freshness on the fixture's
// clock), on both entry points (single-shot Query; a QueryPage chain at
// a small page size) in every mode.
//
//   - TestHitPosters_RestrictedCallerSeesOnlyVisiblePosters: for each of
//     the fixture's two bot callers (each a member of one conversation
//     only), every delivered envelope's constituents are messages of the
//     caller's conversation, and its posters are exactly those derived
//     from them (the same oracle as the open reads). No envelope carries
//     a posters entry for a poster whose every message is in the other
//     conversation, nor a names_at_ingest value recorded only on the
//     other conversation's messages. Premises make that discriminating:
//     each caller has such posters and names, and the open read does
//     show them.
//
// The store read applying the restriction itself (restricted IDs absent
// from ItemAuthorsAtIngest) is pinned in internal/store/hit_posters_test.go;
// chunks never span conversations, so at this level the restriction shows
// as the absence of the other conversation's posters and names.
//
// Not here: posters semantics under open visibility (hit_posters_test.go,
// whose expectedPostersHP, assertPostersHP, constituentIDsHP, queryHP and
// renderPostersHP this file reuses, with modesPF and textPF from
// poster_filter_test.go); the gate's own caller-state table
// (caller_visibility_test.go).
//
// Helpers carry the HPV suffix.

import (
	"context"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit"
)

// callerHPV is one declared bot caller and the conversation it sees.
type callerHPV struct {
	name   string
	poster string
	conv   string
}

var callersHPV = []callerHPV{
	{"caller one", testkit.PosterFilterCallerOneID, testkit.PosterFilterConvOne},
	{"caller two", testkit.PosterFilterCallerTwoID, testkit.PosterFilterConvTwo},
}

// invisibleOnlyHPV returns the posters whose every message is outside
// conv and the names at ingest recorded only on messages outside conv,
// from the fixture's messages.
func invisibleOnlyHPV(conv string) (posters, names []string) {
	inPoster, outPoster := map[string]bool{}, map[string]bool{}
	inName, outName := map[string]bool{}, map[string]bool{}
	for _, m := range testkit.PosterFilterMessages {
		if m.Conversation == conv {
			inPoster[m.Author] = true
			if m.NameAtIngest != "" {
				inName[m.NameAtIngest] = true
			}
			continue
		}
		outPoster[m.Author] = true
		if m.NameAtIngest != "" {
			outName[m.NameAtIngest] = true
		}
	}
	for p := range outPoster {
		if !inPoster[p] {
			posters = append(posters, p)
		}
	}
	for n := range outName {
		if !inName[n] {
			names = append(names, n)
		}
	}
	slices.Sort(posters)
	slices.Sort(names)
	return posters, names
}

// seenHPV is every poster ID and every name at ingest across envs.
func seenHPV(envs []coretype.Envelope) (posters, names map[string]bool) {
	posters, names = map[string]bool{}, map[string]bool{}
	for _, e := range envs {
		for _, p := range e.Posters {
			posters[p.PosterID] = true
			for _, n := range p.NamesAtIngest {
				names[n] = true
			}
		}
	}
	return posters, names
}

// gatedDeploymentHPV makes h's state directory an enforced connector
// deployment of the fixture's instance (the fixture's visibility.yaml)
// and resolves it, with membership freshness read on the fixture's clock.
func gatedDeploymentHPV(t *testing.T, h *testkit.Handle) core.Deployment {
	t.Helper()
	testkit.ConnectorsSingle(filepath.Join(t.TempDir(), testkit.PosterFilterInstance+".jsonl")).Write(t, h.StateDir)
	testkit.PosterFilterVisibility().Write(t, h.StateDir)
	d := resolveCLID(t, h.StateDir)
	if d.Kind != core.DeploymentConnector || d.VisibilityConfigMissing || d.EnforcementDisabled() {
		t.Fatalf("premise: deployment {%q, missing %v, disabled %v}, want an enforced connector deployment",
			d.Kind, d.VisibilityConfigMissing, d.EnforcementDisabled())
	}
	d.Clock = h.JSONL.Clock
	return d
}

// gatedReadHPV runs entry for mode as caller under d's gated decision and
// returns every envelope delivered.
func gatedReadHPV(t *testing.T, h *testkit.Handle, d core.Deployment, entry string, caller string, mode coretype.RetrievalMode) []coretype.Envelope {
	t.Helper()
	ctx := context.Background()
	f, err := core.NewFilter(core.FilterSpec{})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	decl := core.DeclareCaller(caller)
	vis := core.GatedVisibility(d)
	if entry == "Query" {
		envs, err := core.Query(ctx, h.Store,
			core.QueryRequest{Filter: f, K: core.MaxK, Text: textPF(mode), Mode: mode, Caller: decl},
			vis, core.WithEmbedder(h.Embedder))
		if err != nil {
			t.Fatalf("Query: %v", err)
		}
		return envs
	}
	req := core.PageRequest{Filter: f, Mode: mode, Text: textPF(mode), K: chainPageSizeHP, KHasValue: true, MaxTotal: core.MaxK, Caller: decl}
	var out []coretype.Envelope
	for n := 1; ; n++ {
		if n > 64 {
			t.Fatalf("chain did not end within 64 pages")
		}
		p, err := core.QueryPage(ctx, h.Store, req, vis, core.WithEmbedder(h.Embedder))
		if err != nil {
			t.Fatalf("QueryPage page %d: %v", n, err)
		}
		out = append(out, p.Results...)
		if p.NextCursor == nil {
			if n < 2 {
				t.Fatalf("premise: the chain at k=%d has %d page(s), want several", chainPageSizeHP, n)
			}
			return out
		}
		req = core.PageRequest{Cursor: *p.NextCursor, Caller: decl}
	}
}

func TestHitPosters_RestrictedCallerSeesOnlyVisiblePosters(t *testing.T) {
	t.Parallel()
	f := loadHP(t)
	d := gatedDeploymentHPV(t, f.h)

	for _, c := range callersHPV {
		hiddenPosters, hiddenNames := invisibleOnlyHPV(c.conv)
		if len(hiddenPosters) == 0 || len(hiddenNames) == 0 {
			t.Fatalf("premise: %s: posters %v and names %v only outside %s; want some of each", c.name, hiddenPosters, hiddenNames, c.conv)
		}
		var visible []testkit.PosterFilterMessage
		for _, m := range testkit.PosterFilterMessages {
			if m.Conversation == c.conv {
				visible = append(visible, m)
			}
		}
		visibleIDs := testkit.PosterFilterItemIDs(t, f.h, visible)

		for _, mode := range modesPF {
			// The open read shows the hidden posters and names, so their
			// absence below is the restriction's doing.
			openPosters, openNames := seenHPV(queryHP(t, f.h, core.FilterSpec{}, mode))
			for _, p := range hiddenPosters {
				if !openPosters[p] {
					t.Fatalf("premise: %s %s: the open read carries no posters entry for %s", c.name, mode, p)
				}
			}
			for _, n := range hiddenNames {
				if !openNames[n] {
					t.Fatalf("premise: %s %s: the open read carries no name at ingest %q", c.name, mode, n)
				}
			}

			for _, entry := range []string{"Query", "QueryPage"} {
				t.Run(fmt.Sprintf("%s/%s/%s", c.name, entry, mode), func(t *testing.T) {
					envs := gatedReadHPV(t, f.h, d, entry, c.poster, mode)
					delivered := map[int64]bool{}
					withPosters := 0
					for i, e := range envs {
						ids := constituentIDsHP(e.Constituents)
						for _, id := range ids {
							delivered[id] = true
							if !slices.Contains(visibleIDs, id) {
								t.Errorf("envelope %d (constituents %v): item %d is outside %s", i, ids, id, c.conv)
							}
						}
						assertPostersHP(t, fmt.Sprintf("envelope %d (constituents %v)", i, ids), e.Posters, expectedPostersHP(e.Constituents, f.byItem))
						if len(e.Posters) > 0 {
							withPosters++
						}
					}
					if got := slices.Sorted(maps.Keys(delivered)); !slices.Equal(got, slices.Sorted(slices.Values(visibleIDs))) {
						t.Errorf("premise: delivered items %v, want the caller's conversation %v", got, slices.Sorted(slices.Values(visibleIDs)))
					}
					if withPosters == 0 {
						t.Fatalf("premise: no envelope carries posters")
					}

					posters, names := seenHPV(envs)
					for _, p := range hiddenPosters {
						if posters[p] {
							t.Errorf("a posters entry for %s, whose every message is outside %s", p, c.conv)
						}
					}
					for _, n := range hiddenNames {
						if names[n] {
							t.Errorf("name at ingest %q, recorded only outside %s", n, c.conv)
						}
					}
				})
			}
		}
	}
}
