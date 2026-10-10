package core_test

// b.xtx end to end through core.Query, in semantic and hybrid mode, for the
// upgrade window: a KNN candidate, item or chunk, whose only vector is under
// the superseded embedding model (written during an upgrade's re-embed pass
// and not yet re-embedded after the flip). That candidate must not rank, and
// it must not hide the candidates embedded under the active model. Before the
// fix, one such candidate emptied the item or chunk KNN leg with no error, so
// semantic mode returned nothing and hybrid kept only its lexical legs.
//
// The ingest-lag half of b.xtx (an item whose embed row is still pending) is
// pinned against the testkit corpus in sr9_race_test.go, and KNNSearch's own
// contract in internal/store/modelid_test.go.
//
// The file also runs b.e4t end to end on the same fixture: QueryPage with a
// max_total that puts the KNN k past vec0's limit, for both kinds in semantic
// and hybrid mode. KNNSearch's side of b.e4t is also in modelid_test.go.
//
// # Fixture
//
// seedUP writes the units into a bare t.TempDir() store. For kind=item a unit
// is one item; for kind=chunk it is a two-item chunk whose items carry no
// vector, so only the chunk KNN leg ranks. unitEmbedderCA embeds every query
// as e0, so the active-model units rank N (e0), M (tiltedVecFF), then K (e1).
// K's text carries the query token, so the lexical legs reach it; N and M
// share no token with the query, so in hybrid only a semantic leg can return
// them. S is written under the superseded model with e0 itself, so it would
// rank first if it leaked past the model filter.

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

const (
	modelOldUP = "upgrade-window-model-old"
	modelNewUP = "upgrade-window-model-new"
	sourceUP   = "upgrade-window-src"
	scopeUP    = "upgrade-window-scope"
	queryUP    = "zebra"
)

var t0UP = time.Date(2027, 7, 1, 9, 0, 0, 0, time.UTC)

// seedUP opens a fresh store holding the fixture's units as kind, plus S
// when withSuperseded is set. Each unit is written while its model is the
// active one, S first, so S is stale once modelNewUP becomes active: the
// order an upgrade produces. Returns the store and an item ID -> unit label
// map.
func seedUP(t *testing.T, kind store.EmbeddingKind, withSuperseded bool) (*store.Store, map[int64]string) {
	t.Helper()
	ctx := context.Background()
	s, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })

	e1 := make([]float32, store.EmbeddingDim)
	e1[1] = 1
	units := []struct {
		label, model, text string
		vec                []float32
	}{
		{"S", modelOldUP, "archive retention notes", unitVecCA()},
		{"N", modelNewUP, "harbor lights at dusk", unitVecCA()},
		{"M", modelNewUP, "quarterly roadmap draft", tiltedVecFF()},
		{"K", modelNewUP, queryUP + " crossing repainted", e1},
	}
	if !withSuperseded {
		units = units[1:]
	}
	items := 1
	if kind == store.EmbeddingKindChunk {
		items = 2
	}

	labels := make(map[int64]string)
	for ui, u := range units {
		if err := s.SetActiveModelID(ctx, u.model); err != nil {
			t.Fatalf("SetActiveModelID(%s): %v", u.model, err)
		}
		start := t0UP.Add(time.Duration(ui) * time.Hour)
		var ids []int64
		for i := 0; i < items; i++ {
			it, err := s.InsertItem(ctx, coretype.Item{
				Source:     sourceUP,
				ExternalID: fmt.Sprintf("up-%s-%d", u.label, i),
				Scope:      scopeUP,
				Timestamp:  start.Add(time.Duration(i) * time.Minute),
				Text:       u.text,
			})
			if err != nil {
				t.Fatalf("InsertItem %s/%d: %v", u.label, i, err)
			}
			labels[it.ID] = u.label
			ids = append(ids, it.ID)
		}
		var skipped bool
		if kind == store.EmbeddingKindItem {
			skipped, err = s.WriteEmbedding(ctx, store.Embedding{
				ID: ids[0], Kind: kind, Source: sourceUP, Scope: scopeUP,
				ModelID: u.model, Text: u.text, Vector: u.vec,
			})
		} else {
			_, skipped, err = s.WriteChunk(ctx, store.ChunkWrite{
				Source: sourceUP, Scope: scopeUP, ConstituentItemIDs: ids,
				ConstituentTexts: []string{u.text, u.text},
				// The items were stored with no metadata ("" stands for it).
				ConstituentMetadata: []string{"", ""},
				ChunkText:           u.text + "\n" + u.text,
				TSStart:             start, TSEnd: start.Add(time.Minute),
				ModelID: u.model, Vector: u.vec,
			})
		}
		if err != nil || skipped {
			t.Fatalf("embed unit %s: skipped=%v err=%v", u.label, skipped, err)
		}
	}
	return s, labels
}

// TestSemantic_SupersededCandidateDoesNotHideEmbeddedOnes runs every row
// for both kinds in semantic mode, where want is the rank order, and in
// hybrid mode, where want is compared as a set because RRF pins no order
// across legs. The premise row has no S, so it shows the fixture ranks as
// intended without it.
func TestSemantic_SupersededCandidateDoesNotHideEmbeddedOnes(t *testing.T) {
	cases := []struct {
		name           string
		withSuperseded bool
		want           []string // unit labels in semantic rank order
	}{
		{"premise: every candidate on the active model", false, []string{"N", "M", "K"}},
		{"a superseded candidate among active-model ones", true, []string{"N", "M", "K"}},
	}
	for _, kind := range []store.EmbeddingKind{store.EmbeddingKindItem, store.EmbeddingKindChunk} {
		for _, tc := range cases {
			t.Run(string(kind)+"/"+tc.name, func(t *testing.T) {
				s, labels := seedUP(t, kind, tc.withSuperseded)
				f, err := core.NewFilter(core.FilterSpec{})
				if err != nil {
					t.Fatalf("NewFilter: %v", err)
				}
				for _, mode := range []coretype.RetrievalMode{coretype.RetrievalModeSemantic, coretype.RetrievalModeHybrid} {
					envs, err := core.Query(context.Background(), s, core.QueryRequest{
						Filter: f, K: 10, Text: queryUP, Mode: mode,
					}, testkit.OpenVisibility, core.WithEmbedder(unitEmbedderCA{}))
					if err != nil {
						t.Fatalf("%s: core.Query: %v", mode, err)
					}
					got := []string{}
					for _, e := range envs {
						label := labels[e.Constituents[0].ItemID]
						if isChunk := e.TimestampRange != nil; isChunk != (kind == store.EmbeddingKindChunk) {
							t.Fatalf("%s: unit %s came back as chunk=%v, want only %s envelopes", mode, label, isChunk, kind)
						}
						got = append(got, label)
					}
					want := tc.want
					if mode == coretype.RetrievalModeHybrid {
						slices.Sort(got)
						want = slices.Sorted(slices.Values(want))
					}
					if !slices.Equal(got, want) {
						t.Errorf("%s: units = %v, want %v (S is superseded; N and M are reachable only through a semantic leg)", mode, got, want)
					}
				}
			})
		}
	}
}

// TestQueryPage_MaxTotalPastVec0KLimit is b.e4t end to end. QueryPage asks
// every leg for max_total+1 candidates (saturating at math.MaxInt, b.im2)
// so it can tell whether more remain, and max_total has no upper bound.
// From max_total 4096 up, the item and chunk KNN legs therefore asked
// vec0 for a k past its limit of 4096 (SQLITE_VEC_VEC0_K_MAX in
// sqlite-vec.c v0.1.6), so semantic and hybrid queries errored, and a
// huge max_total panicked. The fixture has only a few
// candidates, so every row must return N, M and K on one page. The premise
// row, 4095, is the largest max_total that worked before the fix.
func TestQueryPage_MaxTotalPastVec0KLimit(t *testing.T) {
	cases := []struct {
		name     string
		maxTotal int
	}{
		{"premise: max_total 4095 puts k at the vec0 limit", 4095},
		{"max_total 4096 puts k one past the vec0 limit", 4096},
		{"a huge max_total", 1 << 50},
	}
	for _, kind := range []store.EmbeddingKind{store.EmbeddingKindItem, store.EmbeddingKindChunk} {
		t.Run(string(kind), func(t *testing.T) {
			s, labels := seedUP(t, kind, false)
			f, err := core.NewFilter(core.FilterSpec{})
			if err != nil {
				t.Fatalf("NewFilter: %v", err)
			}
			for _, mode := range []coretype.RetrievalMode{coretype.RetrievalModeSemantic, coretype.RetrievalModeHybrid} {
				for _, tc := range cases {
					t.Run(string(mode)+"/"+tc.name, func(t *testing.T) {
						// A panic here would kill the whole package run;
						// report it as this row's failure instead.
						defer func() {
							if r := recover(); r != nil {
								t.Fatalf("QueryPage(max_total=%d) panicked: %v", tc.maxTotal, r)
							}
						}()
						page, err := core.QueryPage(context.Background(), s, core.PageRequest{
							Filter: f, Text: queryUP, Mode: mode, MaxTotal: tc.maxTotal,
						}, testkit.OpenVisibility, core.WithEmbedder(unitEmbedderCA{}))
						if err != nil {
							t.Fatalf("QueryPage(max_total=%d): %v", tc.maxTotal, err)
						}
						got := []string{}
						for _, e := range page.Results {
							got = append(got, labels[e.Constituents[0].ItemID])
						}
						want := []string{"N", "M", "K"}
						if mode == coretype.RetrievalModeHybrid {
							slices.Sort(got)
							want = slices.Sorted(slices.Values(want))
						}
						if !slices.Equal(got, want) || page.HasMore {
							t.Errorf("QueryPage(max_total=%d): units = %v, has_more = %v; want %v, has_more = false",
								tc.maxTotal, got, page.HasMore, want)
						}
					})
				}
			}
		})
	}
}
