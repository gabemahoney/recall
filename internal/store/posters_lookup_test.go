package store_test

// Scope: the name-lookup reads of posters_lookup.go (SR-8.6) at the
// store level. LookupNames returns every accrued name of every poster,
// each with its stored display form, stored lookup form, last-seen
// observation sequence and current flag: a renamed poster's past names
// are present with the flag clear, a poster with no current name has
// the flag clear on every name, the flag follows the display form (not
// the lookup form, and not recency), and a poster with no names gives
// no row. LookupNamesExact returns exactly the bulk read's rows of the
// posters holding a name with the given stored lookup form, matching
// the form as given (no normalization, no prefix), and nothing for the
// empty form. Both give an empty, non-nil slice when nothing matches,
// and neither commits anything. Row order is unspecified, so every
// comparison sorts first.
//
// Seeded through the store's own poster API (ApplyPosterObservations)
// on testkit.OpenEmptyStore, replaying the testkit name-lookup sets
// one observation per transaction, so each observation takes the next
// sequence number from 1 and the set's in-memory form
// (NameLookupSet.MatcherPosters) is the expected state, sequence
// numbers included. Spot checks pin the rename, recency-tie,
// current-variant, author-only and shared-name posters by hand.
//
// Not here: name accrual, the stored lookup form and the observation
// sequence (connector_store_test.go and internal/core poster tests,
// Epic 9); the poster list read (posters_list_test.go); ranking
// (internal/namematch) and the lookup operation (internal/core).

import (
	"context"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/namenorm"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// lnSeed stores set through the store's poster API, one observation
// per transaction in set order: a report sets the current name, an
// author name only accrues. It checks that the observations took
// sequence numbers 1..len, which the expected state relies on.
func lnSeed(t *testing.T, s *store.Store, set testkit.NameLookupSet) {
	t.Helper()
	ctx := context.Background()
	for i, o := range set.Observations {
		obs := store.PosterObservation{
			PosterID:   testkit.NameLookupInstance + ":" + o.Native,
			Name:       o.Name,
			FromReport: o.Report,
			At:         testkit.ContractEpoch.Add(time.Duration(i) * time.Second),
		}
		must(t, s.ApplyPosterObservations(ctx, []store.PosterObservation{obs}), fmt.Sprintf("set %s observation %d", set.Name, i+1))
	}
	seq, err := s.LastObservationSequence(ctx)
	must(t, err, "LastObservationSequence")
	if seq != int64(len(set.Observations)) {
		t.Fatalf("set %s: last observation sequence %d after %d observations; the expected sequence numbers would be off", set.Name, seq, len(set.Observations))
	}
}

// lnWant is set's expected bulk read, from its in-memory form, sorted.
func lnWant(set testkit.NameLookupSet) []store.LookupName {
	var out []store.LookupName
	for _, p := range set.MatcherPosters() {
		for _, n := range p.Names {
			out = append(out, store.LookupName{
				PosterID:    p.ID,
				Name:        n.Display,
				LookupForm:  n.LookupForm,
				LastSeenSeq: n.LastSeenSeq,
				IsCurrent:   n.IsCurrent,
			})
		}
	}
	return lnSorted(out)
}

// lnSorted returns a sorted copy of rows: by poster ID, then name.
func lnSorted(rows []store.LookupName) []store.LookupName {
	out := slices.Clone(rows)
	slices.SortFunc(out, func(a, b store.LookupName) int {
		if c := strings.Compare(a.PosterID, b.PosterID); c != 0 {
			return c
		}
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

// lnOf returns rows' rows of poster id, in their order.
func lnOf(rows []store.LookupName, id string) []store.LookupName {
	var out []store.LookupName
	for _, r := range rows {
		if r.PosterID == id {
			out = append(out, r)
		}
	}
	return out
}

// lnRow returns the row of poster id with display name, failing t when
// there is none.
func lnRow(t *testing.T, rows []store.LookupName, id, name string) store.LookupName {
	t.Helper()
	for _, r := range rows {
		if r.PosterID == id && r.Name == name {
			return r
		}
	}
	t.Fatalf("no row for poster %s name %q in %+v", id, name, lnOf(rows, id))
	return store.LookupName{}
}

// lnFilterByForm is the exact read's definition over the bulk read:
// every row of each poster holding a name with lookup form form.
func lnFilterByForm(bulk []store.LookupName, form string) []store.LookupName {
	holders := map[string]bool{}
	for _, r := range bulk {
		if r.LookupForm == form {
			holders[r.PosterID] = true
		}
	}
	out := []store.LookupName{}
	for _, r := range bulk {
		if holders[r.PosterID] {
			out = append(out, r)
		}
	}
	return lnSorted(out)
}

// lnPosterIDs returns rows' distinct poster IDs, sorted.
func lnPosterIDs(rows []store.LookupName) []string {
	var ids []string
	for _, r := range rows {
		if !slices.Contains(ids, r.PosterID) {
			ids = append(ids, r.PosterID)
		}
	}
	slices.Sort(ids)
	return ids
}

// lnForm is the stored lookup form of a raw name.
func lnForm(name string) string { return namenorm.Lookup(namenorm.Compare(name)) }

func TestLookupNames_ReturnsEveryAccruedNameWithItsStoredState(t *testing.T) {
	for _, set := range testkit.NameLookupSets {
		t.Run(set.Name, func(t *testing.T) {
			h := testkit.OpenEmptyStore(t)
			lnSeed(t, h.Store, set)

			got, err := h.Store.LookupNames(context.Background())
			must(t, err, "LookupNames")
			want := lnWant(set)
			if gotSorted := lnSorted(got); !reflect.DeepEqual(gotSorted, want) {
				t.Fatalf("LookupNames (sorted) =\n%+v\nwant\n%+v", gotSorted, want)
			}
			if ids := lnPosterIDs(got); !reflect.DeepEqual(ids, set.IDs()) {
				t.Fatalf("posters %q, want every poster of the set %q", ids, set.IDs())
			}
		})
	}
}

func TestLookupNames_PastNamesRecencyAndTheCurrentFlag(t *testing.T) {
	h := testkit.OpenEmptyStore(t)
	lnSeed(t, h.Store, testkit.NameLookupMainSet)
	rows, err := h.Store.LookupNames(context.Background())
	must(t, err, "LookupNames")

	t.Run("renamed A to B to A keeps B as a past name", func(t *testing.T) {
		id := testkit.NameLookupRenamedID
		if n := len(lnOf(rows, id)); n != 2 {
			t.Fatalf("%d rows for the renamed poster, want 2: %+v", n, lnOf(rows, id))
		}
		cur := lnRow(t, rows, id, testkit.NameLookupRenamedCurrentName)
		past := lnRow(t, rows, id, testkit.NameLookupRenamedPastName)
		if !cur.IsCurrent || past.IsCurrent {
			t.Fatalf("current flags: current name %v, past name %v; want true, false", cur.IsCurrent, past.IsCurrent)
		}
		if past.LastSeenSeq >= cur.LastSeenSeq {
			t.Fatalf("last seen: past %d, current %d; the re-reported current name is the more recent", past.LastSeenSeq, cur.LastSeenSeq)
		}
	})

	t.Run("the current flag follows the display form, not the lookup form or recency", func(t *testing.T) {
		id := testkit.NameLookupTieCurrentID
		cur := lnRow(t, rows, id, testkit.NameLookupTieCurrentName)
		variant := lnRow(t, rows, id, testkit.NameLookupTieCurrentVariant)
		if cur.LookupForm != variant.LookupForm {
			t.Fatalf("fixture: the variant's lookup form %q differs from the current name's %q", variant.LookupForm, cur.LookupForm)
		}
		if !cur.IsCurrent || variant.IsCurrent {
			t.Fatalf("current flags: current name %v, variant %v; want true, false", cur.IsCurrent, variant.IsCurrent)
		}
		if variant.LastSeenSeq <= cur.LastSeenSeq {
			t.Fatalf("last seen: variant %d, current name %d; the later author name is the more recent", variant.LastSeenSeq, cur.LastSeenSeq)
		}
	})

	t.Run("two past names sharing a lookup form keep their own recency", func(t *testing.T) {
		id := testkit.NameLookupTieRecentID
		older := lnRow(t, rows, id, testkit.NameLookupTieRecentOlderName)
		newer := lnRow(t, rows, id, testkit.NameLookupTieRecentNewerName)
		cur := lnRow(t, rows, id, testkit.NameLookupTieRecentCurrentName)
		if older.IsCurrent || newer.IsCurrent || !cur.IsCurrent {
			t.Fatalf("current flags: older %v, newer %v, current %v; want false, false, true", older.IsCurrent, newer.IsCurrent, cur.IsCurrent)
		}
		if !(older.LastSeenSeq < newer.LastSeenSeq && newer.LastSeenSeq < cur.LastSeenSeq) {
			t.Fatalf("last seen: older %d, newer %d, current %d; want strictly increasing", older.LastSeenSeq, newer.LastSeenSeq, cur.LastSeenSeq)
		}
	})

	t.Run("a poster with no current name has no current flag", func(t *testing.T) {
		got := lnOf(rows, testkit.NameLookupAuthorOnlyID)
		want := []store.LookupName{{
			PosterID:    testkit.NameLookupAuthorOnlyID,
			Name:        namenorm.Compare(testkit.NameLookupAuthorOnlyName),
			LookupForm:  lnForm(testkit.NameLookupAuthorOnlyName),
			LastSeenSeq: testkit.NameLookupMainSet.MatcherPoster(t, testkit.NameLookupAuthorOnlyID).Names[0].LastSeenSeq,
		}}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("author-only poster rows %+v, want %+v (IsCurrent false)", got, want)
		}
	})

	t.Run("one name shared by two posters is current for both", func(t *testing.T) {
		for _, id := range []string{testkit.NameLookupSharedLowerID, testkit.NameLookupSharedUpperID} {
			if r := lnRow(t, rows, id, testkit.NameLookupSharedName); !r.IsCurrent {
				t.Errorf("%s: shared name not current", id)
			}
		}
	})
}

func TestLookupNames_NothingStored(t *testing.T) {
	ctx := context.Background()
	h := testkit.OpenEmptyStore(t)

	check := func(what string) {
		t.Helper()
		got, err := h.Store.LookupNames(ctx)
		must(t, err, "LookupNames "+what)
		if got == nil || len(got) != 0 {
			t.Fatalf("%s: LookupNames = %#v, want an empty non-nil slice", what, got)
		}
		exact, err := h.Store.LookupNamesExact(ctx, lnForm(testkit.NameLookupLadderExactName))
		must(t, err, "LookupNamesExact "+what)
		if exact == nil || len(exact) != 0 {
			t.Fatalf("%s: LookupNamesExact = %#v, want an empty non-nil slice", what, exact)
		}
	}
	check("empty database")

	// A poster with no name (a report carrying none) exists but gives
	// no row.
	must(t, h.Store.ApplyPosterReport(ctx, testkit.NameLookupDemoID, "", boolp(false), nil, testkit.ContractEpoch), "ApplyPosterReport (no name)")
	if _, err := h.Store.GetPoster(ctx, testkit.NameLookupDemoID); err != nil {
		t.Fatalf("fixture: nameless poster not stored: %v", err)
	}
	check("a poster with no names")
}

func TestLookupNamesExact_EqualsTheBulkReadFilteredToPostersHoldingTheForm(t *testing.T) {
	ctx := context.Background()
	for _, set := range testkit.NameLookupSets {
		t.Run(set.Name, func(t *testing.T) {
			h := testkit.OpenEmptyStore(t)
			lnSeed(t, h.Store, set)
			bulk, err := h.Store.LookupNames(ctx)
			must(t, err, "LookupNames")

			forms := map[string]bool{}
			for _, r := range bulk {
				forms[r.LookupForm] = true
			}
			for _, form := range slices.Sorted(maps.Keys(forms)) {
				got, err := h.Store.LookupNamesExact(ctx, form)
				must(t, err, "LookupNamesExact "+form)
				want := lnFilterByForm(bulk, form)
				if gotSorted := lnSorted(got); !reflect.DeepEqual(gotSorted, want) {
					t.Errorf("form %q: LookupNamesExact (sorted) =\n%+v\nwant\n%+v", form, gotSorted, want)
				}
			}
		})
	}
}

func TestLookupNamesExact_Cases(t *testing.T) {
	ctx := context.Background()
	h := testkit.OpenEmptyStore(t)
	lnSeed(t, h.Store, testkit.NameLookupMainSet)
	bulk, err := h.Store.LookupNames(ctx)
	must(t, err, "LookupNames")

	// Fixture guards for the no-match cases: the display form is not
	// its own lookup form, and the prefix is no stored form but starts
	// one.
	if testkit.NameLookupLadderExactName == lnForm(testkit.NameLookupLadderExactName) {
		t.Fatalf("fixture: %q is its own lookup form", testkit.NameLookupLadderExactName)
	}
	prefixStartsAForm := false
	for _, r := range bulk {
		if r.LookupForm == testkit.NameLookupQueryPrefixWhole {
			t.Fatalf("fixture: %q is a stored lookup form", testkit.NameLookupQueryPrefixWhole)
		}
		prefixStartsAForm = prefixStartsAForm || strings.HasPrefix(r.LookupForm, testkit.NameLookupQueryPrefixWhole)
	}
	if !prefixStartsAForm {
		t.Fatalf("fixture: %q starts no stored lookup form", testkit.NameLookupQueryPrefixWhole)
	}

	cases := []struct {
		name    string
		form    string
		posters []string
		rows    int
	}{
		{"a past name's form gives the poster with its current name",
			lnForm(testkit.NameLookupRenamedPastName), []string{testkit.NameLookupRenamedID}, 2},
		{"a current name's form gives the poster with its past name",
			lnForm(testkit.NameLookupRenamedCurrentName), []string{testkit.NameLookupRenamedID}, 2},
		{"a form shared by two names of one poster gives each name once",
			lnForm(testkit.NameLookupTieCurrentName), []string{testkit.NameLookupTieCurrentID}, 2},
		{"a form shared by two posters gives both",
			lnForm(testkit.NameLookupSharedName), []string{testkit.NameLookupSharedUpperID, testkit.NameLookupSharedLowerID}, 2},
		{"an author-only name's form gives that poster",
			lnForm(testkit.NameLookupAuthorOnlyName), []string{testkit.NameLookupAuthorOnlyID}, 1},
		{"the empty form matches nothing", "", nil, 0},
		{"a display form that is not a lookup form matches nothing", testkit.NameLookupLadderExactName, nil, 0},
		{"a prefix of a stored form matches nothing", testkit.NameLookupQueryPrefixWhole, nil, 0},
		{"a form no name holds matches nothing", testkit.NameLookupQueryMycc, nil, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := h.Store.LookupNamesExact(ctx, tc.form)
			must(t, err, "LookupNamesExact")
			if got == nil {
				t.Fatalf("form %q: nil slice, want non-nil", tc.form)
			}
			wantIDs := slices.Clone(tc.posters)
			slices.Sort(wantIDs)
			if ids := lnPosterIDs(got); !slices.Equal(ids, wantIDs) || len(got) != tc.rows {
				t.Fatalf("form %q: posters %q in %d rows, want %q in %d rows: %+v", tc.form, ids, len(got), wantIDs, tc.rows, got)
			}
			if want := lnFilterByForm(bulk, tc.form); !reflect.DeepEqual(lnSorted(got), want) {
				t.Fatalf("form %q: rows differ from the bulk read's\n got %+v\nwant %+v", tc.form, lnSorted(got), want)
			}
		})
	}
}

func TestLookupNames_CommitNothing(t *testing.T) {
	ctx := context.Background()
	h := testkit.OpenEmptyStore(t)
	lnSeed(t, h.Store, testkit.NameLookupMainSet)
	db := h.Store.DB()

	// PRAGMA data_version on a pinned connection changes when any other
	// connection commits, so an unchanged value means the reads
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

	for i := 0; i < 3; i++ {
		rows, err := h.Store.LookupNames(ctx)
		must(t, err, "LookupNames")
		if len(rows) == 0 {
			t.Fatalf("LookupNames gave no rows on the seeded store")
		}
		exact, err := h.Store.LookupNamesExact(ctx, lnForm(testkit.NameLookupRenamedPastName))
		must(t, err, "LookupNamesExact")
		if len(exact) == 0 {
			t.Fatalf("LookupNamesExact gave no rows for a stored form")
		}
	}

	if after := dataVersion(); after != before {
		t.Fatalf("data_version moved from %d to %d across lookup reads: a read committed a write", before, after)
	}
	seqAfter, err := h.Store.LastObservationSequence(ctx)
	must(t, err, "LastObservationSequence")
	if seqAfter != seqBefore {
		t.Fatalf("observation sequence moved from %d to %d across lookup reads", seqBefore, seqAfter)
	}

	// The detector is live: a write on another connection moves it.
	must(t, h.Store.ApplyPosterReport(ctx, testkit.NameLookupDemoID, "", nil, nil, testkit.ContractEpoch), "ApplyPosterReport")
	if after := dataVersion(); after == before {
		t.Fatalf("data_version did not move after a write; the no-commit check is blind")
	}
}
