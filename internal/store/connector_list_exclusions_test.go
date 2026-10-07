package store_test

// Scope: the store side of migration 014 (SR-5.3, SR-14.3): an
// instance's list warning posters, written only with its health. A
// write that replaces them stores each poster ID once and the health
// reads (GetConnectorHealth, ListConnectorHealth) return them ascending;
// a write that does not replace them keeps them; an empty replacement
// clears them (nil on read); they belong to their instance alone, need
// no poster row, and survive a reopen. A poster ID that is not one of
// the instance's refuses the whole write (health unchanged) without
// echoing the ID; IDs a non-replacing write carries are not read.
//
// Not here: the 014 schema, its constraints and its forward migration
// (schema_test.go); core's composition of poster IDs and the runner's
// replace-or-keep choice (internal/connector/
// runner_list_exclusions_test.go).

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// Poster IDs of ContractInstance and of ContractInstanceOther.
var (
	lxA     = testkit.ContractPosterID
	lxB     = testkit.ContractPosterIDOther
	lxC     = testkit.ContractInstance + ":" + testkit.ContractPosterNativeThird
	lxOther = testkit.ContractInstanceOther + ":" + testkit.ContractPosterNative
)

// listExcluded reads an instance's stored warning posters through both
// health reads, failing t when they disagree.
func listExcluded(t *testing.T, s *store.Store, instance string) []string {
	t.Helper()
	ctx := context.Background()
	got, err := s.GetConnectorHealth(ctx, instance)
	must(t, err, "GetConnectorHealth")
	all, err := s.ListConnectorHealth(ctx)
	must(t, err, "ListConnectorHealth")
	for _, h := range all {
		if h.Instance == instance && !slices.Equal(h.ListExcluded, got.ListExcluded) {
			t.Fatalf("ListConnectorHealth's %s posters %q; GetConnectorHealth's %q", instance, h.ListExcluded, got.ListExcluded)
		}
	}
	return got.ListExcluded
}

// TestConnectorHealth_ListExcludedReplacedKeptAndCleared walks one
// instance's warning posters through a sequence of health writes, with
// another instance's alongside.
func TestConnectorHealth_ListExcludedReplacedKeptAndCleared(t *testing.T) {
	ctx := context.Background()
	h := testkit.OpenEmptyStore(t)
	work, home := testkit.ContractInstance, testkit.ContractInstanceOther
	write := func(instance string, u store.HealthUpdate) {
		t.Helper()
		u.State = "ok"
		must(t, h.Store.UpdateConnectorHealth(ctx, instance, u), "UpdateConnectorHealth")
	}

	steps := []struct {
		name string
		do   func()
		want []string // ContractInstance's posters
	}{
		{"none before any is written", func() { write(work, store.HealthUpdate{}) }, nil},
		{"a replacement stores each poster once, read ascending",
			func() {
				write(work, store.HealthUpdate{ReplaceListExcluded: true, ListExcluded: []string{lxC, lxA, lxC}})
			},
			[]string{lxA, lxC}},
		{"another instance's replacement leaves them",
			func() { write(home, store.HealthUpdate{ReplaceListExcluded: true, ListExcluded: []string{lxOther}}) },
			[]string{lxA, lxC}},
		{"a write that does not replace keeps them", func() { write(work, store.HealthUpdate{}) }, []string{lxA, lxC}},
		{"they survive a reopen", func() { testkit.Restart(t, h) }, []string{lxA, lxC}},
		{"a replacement drops what it does not name",
			func() { write(work, store.HealthUpdate{ReplaceListExcluded: true, ListExcluded: []string{lxB}}) },
			[]string{lxB}},
		{"an empty replacement clears them",
			func() { write(work, store.HealthUpdate{ReplaceListExcluded: true}) }, nil},
	}
	for _, st := range steps {
		t.Run(st.name, func(t *testing.T) {
			st.do()
			got := listExcluded(t, h.Store, work)
			if !slices.Equal(got, st.want) || (st.want == nil && got != nil) {
				t.Errorf("%s posters %#v; want %#v", work, got, st.want)
			}
		})
	}
	if got := listExcluded(t, h.Store, home); !slices.Equal(got, []string{lxOther}) {
		t.Errorf("%s posters %q; want %q", home, got, []string{lxOther})
	}
	var posters int
	must(t, h.Store.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM posters`).Scan(&posters), "count posters")
	if posters != 0 {
		t.Errorf("%d poster rows; want none (the warning needs no poster record)", posters)
	}
}

// TestConnectorHealth_ListExcludedRefusesAPosterIDOfNoInstance: a
// replacing write naming anything but a poster ID of the instance is
// refused whole, its error not echoing the ID, and leaves the stored
// health and posters as they were; a write that does not replace never
// reads its IDs.
func TestConnectorHealth_ListExcludedRefusesAPosterIDOfNoInstance(t *testing.T) {
	work := testkit.ContractInstance
	for _, tc := range []struct {
		name string
		id   string
	}{
		{"another instance's poster ID", lxOther},
		{"a native ID alone", testkit.ContractPosterNativeThird},
		{"no native part", work + ":"},
		{"a native part with a space", lxC + " x"},
		{"empty", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			h := testkit.OpenEmptyStore(t)
			must(t, h.Store.UpdateConnectorHealth(ctx, work, store.HealthUpdate{
				State: "ok", ReplaceListExcluded: true, ListExcluded: []string{lxA}}), "seed")

			err := h.Store.UpdateConnectorHealth(ctx, work, store.HealthUpdate{
				State: "backfilling", ReplaceListExcluded: true, ListExcluded: []string{lxB, tc.id}})
			if err == nil {
				t.Fatalf("replacing write naming %q succeeded; want it refused", tc.id)
			}
			if tc.id != "" && strings.Contains(err.Error(), tc.id) {
				t.Errorf("error %q echoes the refused ID", err)
			}
			got, gerr := h.Store.GetConnectorHealth(ctx, work)
			must(t, gerr, "GetConnectorHealth")
			if got.State != "ok" || !slices.Equal(got.ListExcluded, []string{lxA}) {
				t.Errorf("health after the refused write: state %q, posters %q; want ok and %q", got.State, got.ListExcluded, []string{lxA})
			}

			must(t, h.Store.UpdateConnectorHealth(ctx, work, store.HealthUpdate{
				State: "backfilling", ListExcluded: []string{tc.id}}), "non-replacing write")
			if got := listExcluded(t, h.Store, work); !slices.Equal(got, []string{lxA}) {
				t.Errorf("posters after a non-replacing write %q; want kept %q", got, []string{lxA})
			}
		})
	}
}
