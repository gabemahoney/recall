package store_test

// Scope: the keyset-paged poster list read of posters_list.go (SR-8.4)
// at the store level. Order is poster ID ascending and bytewise, never
// case-insensitive or locale order; a page resumes strictly after its
// anchor, honours its limit and reports whether a further matching
// poster exists; past the last ID the result is empty. This file is the
// single home of the exhaustive filter-semantics table: bot true/false
// against true, false and unknown stored flags, source as an exact
// instance name (no match, a name prefix and a connector kind all give
// nothing, not an error), include_gone false dropping only gone=true,
// and every combination ANDed, each checked whole and walked one
// poster per page. Every listed poster carries the same names and
// flags as the single-poster read, across the 500-ID names batch
// boundary. The read works on a database holding posters and no items,
// and commits nothing.
//
// Seeded through the store's own poster API (ApplyPosterReport,
// RecordNameObservation, ApplyPosterObservations) on
// testkit.OpenEmptyStore; no testkit poster-paging fixture.
//
// Not here: poster creation, name accrual and the single-poster read
// (connector_store_test.go and internal/core/connector_posters_test.go,
// Epic 9); the record shape, validation, the pagination contract and
// cursor chains, including posters created or changed mid-chain
// (internal/core poster tests); the cursor codec
// (internal/core/cursor_test.go).

import (
	"context"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// plIDs returns the IDs of ps in order.
func plIDs(ps []store.Poster) []string {
	ids := make([]string, len(ps))
	for i, p := range ps {
		ids[i] = p.ID
	}
	return ids
}

// plWalk walks the whole list for f from the start, limit posters per
// page. It checks that every page honours limit and that more is true
// on every page but the last and false on the last, and returns the
// IDs in the order the pages gave them.
func plWalk(t *testing.T, s *store.Store, f store.PosterListFilter, limit int) []string {
	t.Helper()
	ctx := context.Background()
	got := []string{}
	after := ""
	for page := 0; ; page++ {
		if page > 100 {
			t.Fatalf("walk with limit %d did not end after %d pages; IDs so far %q", limit, page, got)
		}
		ps, more, err := s.ListPosters(ctx, f, after, limit)
		must(t, err, fmt.Sprintf("ListPosters page %d after %q", page, after))
		if len(ps) > limit {
			t.Fatalf("page %d after %q: %d posters, limit %d", page, after, len(ps), limit)
		}
		got = append(got, plIDs(ps)...)
		if !more {
			return got
		}
		if len(ps) < limit {
			t.Fatalf("page %d after %q: short page (%d of %d) with more = true", page, after, len(ps), limit)
		}
		after = ps[len(ps)-1].ID
	}
}

// plOrderIDs are the ordering fixture's IDs in the bytewise order the
// read must give. Uppercase sorts before '_', which sorts before
// lowercase; '0' before ':' before 'l'; a non-ASCII first byte (0xC3)
// after every ASCII byte. Case-insensitive and locale order differ (the
// order test asserts that, so the fixture keeps discriminating).
var plOrderIDs = []string{
	"home:zz",
	"work:Beta",
	"work:Zed",
	"work:_x",
	"work:a0",
	"work:a:b",
	"work:alpha",
	"work:Émile",
}

// seedOrderFixture stores the ordering fixture in an order that is
// neither ID order nor its reverse, with a mix of names and flags: a
// current name, two accrued names, an accrued name but no current
// name, and no name at all.
func seedOrderFixture(t *testing.T, s *store.Store) {
	t.Helper()
	ctx := context.Background()
	insertion := []string{"work:alpha", "work:Zed", "home:zz", "work:Émile", "work:a:b", "work:_x", "work:Beta", "work:a0"}
	for i, id := range insertion {
		at := testkit.ContractEpoch.Add(time.Duration(i) * time.Minute)
		switch i % 4 {
		case 0:
			must(t, s.ApplyPosterReport(ctx, id, "Name "+id, boolp(i%8 == 0), nil, at), "ApplyPosterReport "+id)
		case 1:
			must(t, s.ApplyPosterReport(ctx, id, "First "+id, nil, boolp(true), at), "ApplyPosterReport "+id)
			must(t, s.RecordNameObservation(ctx, id, "Second "+id, at.Add(time.Second)), "RecordNameObservation "+id)
		case 2:
			must(t, s.RecordNameObservation(ctx, id, "Seen "+id, at), "RecordNameObservation "+id)
		default:
			must(t, s.ApplyPosterReport(ctx, id, "", boolp(false), boolp(false), at), "ApplyPosterReport (no name) "+id)
		}
	}
}

func TestListPosters_OrderIsBytewiseByID(t *testing.T) {
	// Guard the fixture: the bytewise order must differ from both
	// case-insensitive orders (ASCII fold and full Unicode fold), or the
	// test could not tell them apart.
	for _, fold := range []struct {
		name string
		key  func(string) string
	}{
		{"ASCII lowercase", func(s string) string {
			return strings.Map(func(r rune) rune {
				if r >= 'A' && r <= 'Z' {
					return r + ('a' - 'A')
				}
				return r
			}, s)
		}},
		{"Unicode lowercase", strings.ToLower},
	} {
		folded := append([]string(nil), plOrderIDs...)
		sort.SliceStable(folded, func(i, j int) bool { return fold.key(folded[i]) < fold.key(folded[j]) })
		if reflect.DeepEqual(folded, plOrderIDs) {
			t.Fatalf("fixture order equals %s order; it cannot catch case-insensitive ordering", fold.name)
		}
	}
	if !sort.StringsAreSorted(plOrderIDs) {
		t.Fatalf("plOrderIDs is not in bytewise order: %q", plOrderIDs)
	}

	h := testkit.OpenEmptyStore(t)
	seedOrderFixture(t, h.Store)

	ps, more, err := h.Store.ListPosters(context.Background(), store.PosterListFilter{}, "", 100)
	must(t, err, "ListPosters")
	if more {
		t.Fatalf("more = true on a page holding every poster")
	}
	if got := plIDs(ps); !reflect.DeepEqual(got, plOrderIDs) {
		t.Fatalf("IDs = %q\nwant  %q (bytewise)", got, plOrderIDs)
	}
	if got := plWalk(t, h.Store, store.PosterListFilter{}, 3); !reflect.DeepEqual(got, plOrderIDs) {
		t.Fatalf("walked 3 per page: IDs = %q\nwant  %q (bytewise)", got, plOrderIDs)
	}
}

func TestListPosters_ListedPosterEqualsTheSinglePosterRead(t *testing.T) {
	ctx := context.Background()
	h := testkit.OpenEmptyStore(t)
	seedOrderFixture(t, h.Store)

	ps, _, err := h.Store.ListPosters(ctx, store.PosterListFilter{}, "", 100)
	must(t, err, "ListPosters")
	if len(ps) != len(plOrderIDs) {
		t.Fatalf("listed %d posters, want %d", len(ps), len(plOrderIDs))
	}
	for _, p := range ps {
		want, err := h.Store.GetPoster(ctx, p.ID)
		must(t, err, "GetPoster "+p.ID)
		// Both reads leave Names non-nil; compare whole records.
		if !reflect.DeepEqual(p, want) {
			t.Errorf("listed %s = %+v\nGetPoster gives %+v", p.ID, p, want)
		}
	}
}

func TestListPosters_NamesAttachAcrossTheBatchBoundary(t *testing.T) {
	// 1001 posters, so a 1000-poster page binds its names in two
	// batches of 500 and the last poster lands on a page of its own.
	// Every third poster has a second accrued name.
	const n = 1001
	ctx := context.Background()
	h := testkit.OpenEmptyStore(t)
	obs := make([]store.PosterObservation, 0, n+n/3+1)
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("work:P%04d", i)
		obs = append(obs, store.PosterObservation{PosterID: id, Name: fmt.Sprintf("Name %04d", i), FromReport: true, At: testkit.ContractEpoch})
		if i%3 == 0 {
			obs = append(obs, store.PosterObservation{PosterID: id, Name: fmt.Sprintf("Alias %04d", i), At: testkit.ContractEpoch})
		}
	}
	must(t, h.Store.ApplyPosterObservations(ctx, obs), "ApplyPosterObservations")

	check := func(ps []store.Poster, first int) {
		t.Helper()
		for j, p := range ps {
			i := first + j
			wantID := fmt.Sprintf("work:P%04d", i)
			wantNames := []string{fmt.Sprintf("Name %04d", i)}
			if i%3 == 0 {
				wantNames = append(wantNames, fmt.Sprintf("Alias %04d", i))
			}
			gotNames := make([]string, len(p.Names))
			for k, nm := range p.Names {
				gotNames[k] = nm.Name
			}
			if p.ID != wantID || !reflect.DeepEqual(gotNames, wantNames) || p.CurrentName != wantNames[0] {
				t.Fatalf("poster %d = (id %q, current %q, names %q), want (id %q, current %q, names %q)",
					i, p.ID, p.CurrentName, gotNames, wantID, wantNames[0], wantNames)
			}
		}
	}

	ps, more, err := h.Store.ListPosters(ctx, store.PosterListFilter{}, "", 1000)
	must(t, err, "ListPosters page 1")
	if len(ps) != 1000 || !more {
		t.Fatalf("page 1: %d posters, more = %v; want 1000, true", len(ps), more)
	}
	check(ps, 0)

	ps, more, err = h.Store.ListPosters(ctx, store.PosterListFilter{}, ps[len(ps)-1].ID, 1000)
	must(t, err, "ListPosters page 2")
	if len(ps) != 1 || more {
		t.Fatalf("page 2: %d posters, more = %v; want 1, false", len(ps), more)
	}
	check(ps, 1000)
}

func TestListPosters_ResumesStrictlyAfterTheAnchorAndHonoursTheLimit(t *testing.T) {
	ctx := context.Background()
	h := testkit.OpenEmptyStore(t)
	seedOrderFixture(t, h.Store)
	all := plOrderIDs

	cases := []struct {
		name     string
		after    string
		limit    int
		want     []string
		wantMore bool
	}{
		{"from the start, limit 1", "", 1, all[:1], true},
		{"from the start, limit 3", "", 3, all[:3], true},
		{"after an existing ID excludes it", "work:Zed", 2, []string{"work:_x", "work:a0"}, true},
		{"after an ID that is not stored resumes at the next", "work:a00", 2, []string{"work:a:b", "work:alpha"}, true},
		{"a page ending exactly at the last poster has no more", "work:a:b", 2, []string{"work:alpha", "work:Émile"}, false},
		{"limit above what is left", "work:a:b", 50, []string{"work:alpha", "work:Émile"}, false},
		{"limit equal to the whole list", "", len(all), all, false},
		{"after the last ID is empty", all[len(all)-1], 5, []string{}, false},
		{"after every possible ID is empty", "\U0010FFFF", 5, []string{}, false},
		{"anchor sorting before every ID gives the first page", "a", 2, all[:2], true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ps, more, err := h.Store.ListPosters(ctx, store.PosterListFilter{}, tc.after, tc.limit)
			must(t, err, "ListPosters")
			if got := plIDs(ps); !reflect.DeepEqual(got, tc.want) || more != tc.wantMore {
				t.Fatalf("after %q limit %d: IDs %q more %v; want %q more %v", tc.after, tc.limit, got, more, tc.want, tc.wantMore)
			}
		})
	}

	// Walking page by page at every limit gives each poster exactly
	// once, in order.
	for limit := 1; limit <= len(all)+1; limit++ {
		if got := plWalk(t, h.Store, store.PosterListFilter{}, limit); !reflect.DeepEqual(got, all) {
			t.Fatalf("walk with limit %d: IDs %q, want %q", limit, got, all)
		}
	}
}

func TestListPosters_NonPositiveLimitIsAnError(t *testing.T) {
	h := testkit.OpenEmptyStore(t)
	seedOrderFixture(t, h.Store)
	for _, limit := range []int{0, -1} {
		ps, more, err := h.Store.ListPosters(context.Background(), store.PosterListFilter{}, "", limit)
		if err == nil {
			t.Fatalf("limit %d: no error (got %d posters, more %v)", limit, len(ps), more)
		}
	}
}

// plFlag maps the filter fixture's flag code to a stored flag: t, f or
// u (unknown).
func plFlag(c byte) *bool {
	switch c {
	case 't':
		return boolp(true)
	case 'f':
		return boolp(false)
	}
	return nil
}

// plFilterIDs is the filter fixture, in bytewise ID order. Each native
// ID spells the stored flags: b<bot>-g<gone>, each t, f or u (unknown).
// Instance work holds all nine flag pairs; home and worker (which has
// work as a prefix) hold a few more.
var plFilterIDs = []string{
	"home:bf-gf",
	"home:bt-gu",
	"home:bu-gt",
	"work:bf-gf",
	"work:bf-gt",
	"work:bf-gu",
	"work:bt-gf",
	"work:bt-gt",
	"work:bt-gu",
	"work:bu-gf",
	"work:bu-gt",
	"work:bu-gu",
	"worker:bt-gf",
}

// plFlagsOf returns the bot and gone codes the filter fixture ID spells.
func plFlagsOf(id string) (bot, gone byte) {
	native := id[strings.IndexByte(id, ':')+1:]
	return native[1], native[4]
}

func TestListPosters_FilterSemantics(t *testing.T) {
	ctx := context.Background()
	h := testkit.OpenEmptyStore(t)
	// Seed in reverse ID order; a nil flag on a new poster stays
	// unknown.
	for i := len(plFilterIDs) - 1; i >= 0; i-- {
		id := plFilterIDs[i]
		bot, gone := plFlagsOf(id)
		must(t, h.Store.ApplyPosterReport(ctx, id, "Name "+id, plFlag(bot), plFlag(gone), testkit.ContractEpoch), "ApplyPosterReport "+id)
	}

	yes, no := boolp(true), boolp(false)
	cases := []struct {
		name string
		f    store.PosterListFilter
		want []string
	}{
		{"no filter matches every poster", store.PosterListFilter{}, plFilterIDs},

		// bot: an unknown flag matches neither value.
		{"bot true", store.PosterListFilter{IsBot: yes},
			[]string{"home:bt-gu", "work:bt-gf", "work:bt-gt", "work:bt-gu", "worker:bt-gf"}},
		{"bot false", store.PosterListFilter{IsBot: no},
			[]string{"home:bf-gf", "work:bf-gf", "work:bf-gt", "work:bf-gu"}},

		// source: exact instance name.
		{"source work", store.PosterListFilter{Instance: "work"},
			[]string{"work:bf-gf", "work:bf-gt", "work:bf-gu", "work:bt-gf", "work:bt-gt", "work:bt-gu", "work:bu-gf", "work:bu-gt", "work:bu-gu"}},
		{"source home", store.PosterListFilter{Instance: "home"},
			[]string{"home:bf-gf", "home:bt-gu", "home:bu-gt"}},
		{"source worker is not widened to work", store.PosterListFilter{Instance: "worker"},
			[]string{"worker:bt-gf"}},
		{"source matching no instance is empty", store.PosterListFilter{Instance: "nosuch"}, []string{}},
		{"source that is an instance-name prefix is empty", store.PosterListFilter{Instance: "wor"}, []string{}},
		{"source differing only in case is empty", store.PosterListFilter{Instance: "WORK"}, []string{}},
		{"source naming a connector kind is empty", store.PosterListFilter{Instance: config.ConnectorKindJSONL}, []string{}},

		// include_gone false drops gone=true only; unknown is kept.
		{"exclude gone", store.PosterListFilter{ExcludeGone: true},
			[]string{"home:bf-gf", "home:bt-gu", "work:bf-gf", "work:bf-gu", "work:bt-gf", "work:bt-gu", "work:bu-gf", "work:bu-gu", "worker:bt-gf"}},

		// Combinations are ANDed.
		{"bot true and source work", store.PosterListFilter{IsBot: yes, Instance: "work"},
			[]string{"work:bt-gf", "work:bt-gt", "work:bt-gu"}},
		{"bot false and exclude gone", store.PosterListFilter{IsBot: no, ExcludeGone: true},
			[]string{"home:bf-gf", "work:bf-gf", "work:bf-gu"}},
		{"source home and exclude gone", store.PosterListFilter{Instance: "home", ExcludeGone: true},
			[]string{"home:bf-gf", "home:bt-gu"}},
		{"bot true, source work and exclude gone", store.PosterListFilter{IsBot: yes, Instance: "work", ExcludeGone: true},
			[]string{"work:bt-gf", "work:bt-gu"}},
		{"bot true, source home and exclude gone keeps unknown gone", store.PosterListFilter{IsBot: yes, Instance: "home", ExcludeGone: true},
			[]string{"home:bt-gu"}},
		{"bot false and source worker is empty", store.PosterListFilter{IsBot: no, Instance: "worker"}, []string{}},
		{"bot false, source home and exclude gone", store.PosterListFilter{IsBot: no, Instance: "home", ExcludeGone: true},
			[]string{"home:bf-gf"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ps, more, err := h.Store.ListPosters(ctx, tc.f, "", 100)
			must(t, err, "ListPosters")
			if got := plIDs(ps); !reflect.DeepEqual(got, tc.want) || more {
				t.Fatalf("IDs %q more %v; want %q more false", got, more, tc.want)
			}
			// The listed flags are the stored ones.
			for _, p := range ps {
				bot, gone := plFlagsOf(p.ID)
				if flagString(p.IsBot) != flagString(plFlag(bot)) || flagString(p.Gone) != flagString(plFlag(gone)) {
					t.Errorf("%s: flags (bot %s, gone %s), want (bot %s, gone %s)", p.ID,
						flagString(p.IsBot), flagString(p.Gone), flagString(plFlag(bot)), flagString(plFlag(gone)))
				}
			}
			// One poster per page: the filters hold across pages, and
			// the page holding the last match ends the list even when
			// non-matching posters follow it.
			if got := plWalk(t, h.Store, tc.f, 1); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("walked one per page: IDs %q, want %q", got, tc.want)
			}
		})
	}
}

func TestListPosters_ReadsPostersWithoutItemsAndCommitsNothing(t *testing.T) {
	ctx := context.Background()
	h := testkit.OpenEmptyStore(t)
	seedOrderFixture(t, h.Store)
	db := h.Store.DB()

	var items int
	must(t, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM items`).Scan(&items), "count items")
	if items != 0 {
		t.Fatalf("fixture holds %d items, want none", items)
	}

	// PRAGMA data_version on a pinned connection changes when any other
	// connection commits, so an unchanged value means the list read
	// committed nothing.
	conn, err := db.Conn(ctx)
	must(t, err, "pin a connection")
	defer func() { _ = conn.Close() }()
	dataVersion := func() int64 {
		t.Helper()
		var v int64
		must(t, conn.QueryRowContext(ctx, `PRAGMA data_version`).Scan(&v), "PRAGMA data_version")
		return v
	}
	seqBefore, err := h.Store.LastObservationSequence(ctx)
	must(t, err, "LastObservationSequence")
	before := dataVersion()

	for _, f := range []store.PosterListFilter{{}, {IsBot: boolp(true)}, {Instance: "work", ExcludeGone: true}} {
		if got := plWalk(t, h.Store, f, 2); f == (store.PosterListFilter{}) && !reflect.DeepEqual(got, plOrderIDs) {
			t.Fatalf("IDs %q, want %q", got, plOrderIDs)
		}
	}

	if after := dataVersion(); after != before {
		t.Fatalf("data_version moved from %d to %d across list reads: the read committed a write", before, after)
	}
	seqAfter, err := h.Store.LastObservationSequence(ctx)
	must(t, err, "LastObservationSequence")
	if seqAfter != seqBefore {
		t.Fatalf("observation sequence moved from %d to %d across list reads", seqBefore, seqAfter)
	}

	// The detector is live: a write on another connection moves it.
	must(t, h.Store.ApplyPosterReport(ctx, "work:zz-detector", "", nil, nil, testkit.ContractEpoch), "ApplyPosterReport")
	if after := dataVersion(); after == before {
		t.Fatalf("data_version did not move after a write; the no-commit check is blind")
	}
}
