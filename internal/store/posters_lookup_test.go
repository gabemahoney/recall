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
// Cancellation: a read under an already-cancelled or expired context
// returns that context's error and no rows; a read whose context is
// cancelled while it scans stops at the next point it consults the
// context and returns the context's error and no rows; and the next
// read after a cancelled one succeeds with every row (a cancelled read
// leaves no transaction or lock behind). Mid-scan cancellation is made
// deterministic by a context that cancels itself the n-th time the read
// consults it, swept over every point a full read consults it, on a
// seeded store (testkit.GeneratePosterPerfDataset) many times larger
// than the name-lookup sets.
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
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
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

// lnCancelAt is a context the read under test cancels by consulting it:
// the at-th call of Err cancels it (at 0 never does), so a cancellation
// lands at a chosen point of the read. The cancellation is real: Done
// closes and Err reports context.Canceled from then on. checks counts
// every Err call.
type lnCancelAt struct {
	context.Context
	cancel context.CancelFunc
	at     int64
	checks atomic.Int64
}

func newLnCancelAt(t *testing.T, at int64) *lnCancelAt {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	return &lnCancelAt{Context: ctx, cancel: cancel, at: at}
}

func (c *lnCancelAt) Err() error {
	if c.checks.Add(1) == c.at {
		c.cancel()
	}
	return c.Context.Err()
}

func TestLookupNames_AlreadyCancelledContextGivesItsError(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	expired, cancelExpired := context.WithDeadline(context.Background(), testkit.ContractEpoch)
	defer cancelExpired()
	ctxs := []struct {
		name string
		ctx  context.Context
		want error
	}{
		{"cancelled", cancelled, context.Canceled},
		{"deadline exceeded", expired, context.DeadlineExceeded},
	}
	form := lnForm(testkit.NameLookupRenamedPastName)

	// An empty store too: a read with no row to scan still reports the
	// context's error rather than an empty result.
	for _, seeded := range []bool{false, true} {
		h := testkit.OpenEmptyStore(t)
		want := []store.LookupName{}
		if seeded {
			lnSeed(t, h.Store, testkit.NameLookupMainSet)
			want = lnWant(testkit.NameLookupMainSet)
		}
		reads := []struct {
			name string
			read func(context.Context) ([]store.LookupName, error)
		}{
			{"LookupNames", h.Store.LookupNames},
			{"LookupNamesExact", func(ctx context.Context) ([]store.LookupName, error) { return h.Store.LookupNamesExact(ctx, form) }},
		}
		for _, r := range reads {
			for _, c := range ctxs {
				t.Run(fmt.Sprintf("seeded=%v/%s/%s", seeded, r.name, c.name), func(t *testing.T) {
					got, err := r.read(c.ctx)
					if !errors.Is(err, c.want) {
						t.Fatalf("err = %v, want %v", err, c.want)
					}
					if got != nil {
						t.Fatalf("rows %+v alongside the error, want none", got)
					}
					after, err := h.Store.LookupNames(context.Background())
					must(t, err, "LookupNames after the cancelled read")
					if got := lnSorted(after); !reflect.DeepEqual(got, want) {
						t.Fatalf("LookupNames after the cancelled read (sorted) =\n%+v\nwant\n%+v", got, want)
					}
				})
			}
		}
	}
}

func TestLookupNames_CancelledMidScanStopsWithTheContextError(t *testing.T) {
	d := testkit.GeneratePosterPerfDataset(t, testkit.PosterPerfSeed, testkit.PosterPerfSizes{Posters: 5_000, Names: 15_000})
	s := d.OpenStore(t)
	full, err := s.LookupNames(context.Background())
	must(t, err, "LookupNames")
	if len(full) != d.NameCount() {
		t.Fatalf("fixture: LookupNames gave %d rows, want the dataset's %d names", len(full), d.NameCount())
	}
	want := lnSorted(full)

	// The exact read of the form held by the posters with the most rows,
	// so it too scans many rows.
	forms := map[string]bool{}
	for _, r := range full {
		forms[r.LookupForm] = true
	}
	form, most := "", 0
	for _, f := range slices.Sorted(maps.Keys(forms)) {
		if n := len(lnFilterByForm(full, f)); n > most {
			form, most = f, n
		}
	}

	reads := []struct {
		name string
		read func(context.Context) ([]store.LookupName, error)
		rows int
	}{
		{"LookupNames", s.LookupNames, len(full)},
		{"LookupNamesExact", func(ctx context.Context) ([]store.LookupName, error) { return s.LookupNamesExact(ctx, form) }, most},
	}
	for _, r := range reads {
		t.Run(r.name, func(t *testing.T) {
			// A full read under a context that is never cancelled
			// gives every row and counts the points it consults the
			// context: one before the read, more while it scans.
			never := newLnCancelAt(t, 0)
			got, err := r.read(never)
			must(t, err, "uncancelled read")
			if len(got) != r.rows {
				t.Fatalf("uncancelled read gave %d rows, want %d", len(got), r.rows)
			}
			points := never.checks.Load()
			t.Logf("a full read of %d rows consults its context %d times", r.rows, points)
			if points < 3 {
				t.Fatalf("the read consulted its context %d times over %d rows; want once before the read and at least twice while it scans", points, r.rows)
			}

			// Cancelled at each point after the read began: the read
			// stops right there, with the context's error and no rows,
			// and the next read is complete.
			for at := int64(2); at <= points; at++ {
				ctx := newLnCancelAt(t, at)
				got, err := r.read(ctx)
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("cancelled at point %d of %d: err = %v (%d rows), want context.Canceled", at, points, err, len(got))
				}
				if got != nil {
					t.Fatalf("cancelled at point %d of %d: %d rows alongside the error, want none", at, points, len(got))
				}
				if n := ctx.checks.Load(); n != at {
					t.Fatalf("cancelled at point %d of %d: the read consulted the context %d times; it kept scanning after the cancellation", at, points, n)
				}
				after, err := s.LookupNames(context.Background())
				if err != nil {
					t.Fatalf("LookupNames right after a read cancelled at point %d: %v", at, err)
				}
				if !reflect.DeepEqual(lnSorted(after), want) {
					t.Fatalf("LookupNames right after a read cancelled at point %d gave %d rows, want the full %d", at, len(after), len(want))
				}
			}
		})
	}
}
