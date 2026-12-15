package store_test

// Scope: the store side of migration 022: per-instance,
// per-Credential, per-method request counts by UTC minute (AddRequestCounts sums into a
// minute's row and never replaces it, refuses an invalid count whole, and
// prunes only that instance's minutes before the window in the same
// write), the window RequestCountSummaries reads (the
// current minute and the 59 before it) with the busiest single minute,
// the counts surviving a reopen, and the rate-limited mark written with
// health, which keeps the start of the current limit.
//
// Not here: the schema, its constraints and its forward migration
// (schema_test.go); the runner's flush and the mid-cycle mark
// (internal/connector/runner_recovery_test.go).

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// Source-neutral method names.
const (
	methodRead = "test.read"
	methodList = "test.list"
)

// reqMinute is the start of a whole UTC minute.
var reqMinute = testkit.ContractEpoch.Truncate(time.Minute)

func addCounts(t *testing.T, s *store.Store, instance string, prune time.Time, counts ...store.RequestCount) {
	t.Helper()
	must(t, s.AddRequestCounts(context.Background(), instance, counts, prune), "AddRequestCounts")
}

func storedRequestRows(t *testing.T, s *store.Store, instance string) []store.RequestCount {
	t.Helper()
	rows, err := s.RequestCounts(context.Background(), instance)
	must(t, err, "RequestCounts")
	return rows
}

// TestRequestCounts_AddSumsIntoTheMinuteAndSurvivesReopen: counts of the
// same Credential, method and minute, in one write or across writes, are summed into
// one row at the start of the minute (a time within it is truncated); a
// later write adds to the stored count rather than replacing it. The
// rows survive a close and reopen.
func TestRequestCounts_AddSumsIntoTheMinuteAndSurvivesReopen(t *testing.T) {
	h := testkit.OpenEmptyStore(t)
	addCounts(t, h.Store, testkit.ContractInstance, time.Time{},
		store.RequestCount{Credential: testkit.SecretsTokenKeyOther, Method: methodRead, Minute: reqMinute, Count: 11},
		store.RequestCount{Credential: testkit.SecretsTokenKey, Method: methodRead, Minute: reqMinute.Add(10*time.Second + time.Nanosecond).In(time.FixedZone("offset", 5*3600+30*60)), Count: 2},
		store.RequestCount{Credential: testkit.SecretsTokenKey, Method: methodRead, Minute: reqMinute.Add(50 * time.Second), Count: 3},
		store.RequestCount{Credential: testkit.SecretsTokenKey, Method: methodList, Minute: reqMinute, Count: 1},
	)
	addCounts(t, h.Store, testkit.ContractInstance, time.Time{},
		store.RequestCount{Credential: testkit.SecretsTokenKey, Method: methodRead, Minute: reqMinute.Add(59 * time.Second), Count: 4},
		store.RequestCount{Credential: testkit.SecretsTokenKey, Method: methodRead, Minute: reqMinute.Add(time.Minute), Count: 1},
	)
	testkit.Restart(t, h)

	want := []store.RequestCount{
		{Credential: testkit.SecretsTokenKey, Method: methodList, Minute: reqMinute, Count: 1},
		{Credential: testkit.SecretsTokenKey, Method: methodRead, Minute: reqMinute, Count: 9},
		{Credential: testkit.SecretsTokenKey, Method: methodRead, Minute: reqMinute.Add(time.Minute), Count: 1},
		{Credential: testkit.SecretsTokenKeyOther, Method: methodRead, Minute: reqMinute, Count: 11},
	}
	if got := storedRequestRows(t, h.Store, testkit.ContractInstance); !reflect.DeepEqual(got, want) {
		t.Fatalf("rows after reopen = %+v, want %+v", got, want)
	}
	if got := storedRequestRows(t, h.Store, testkit.ContractInstanceOther); len(got) != 0 {
		t.Fatalf("other instance rows = %+v, want none", got)
	}
}

// TestRequestCountSummaries_WindowAndBusiestMinute: at any time within a
// minute the window is that minute and the 59 before it
// (RequestWindowStart); a method's figure is the sum of its minutes in
// the window and the largest single minute among them, per instance,
// Credential and method, ordered in that order. A minute just outside the
// window counts for nothing, however large, and a method with no minute
// in the window is absent.
func TestRequestCountSummaries_WindowAndBusiestMinute(t *testing.T) {
	ctx := context.Background()
	h := testkit.OpenEmptyStore(t)
	m := func(d time.Duration) time.Time { return reqMinute.Add(d) }
	addCounts(t, h.Store, testkit.ContractInstance, time.Time{},
		store.RequestCount{Credential: testkit.SecretsTokenKeyOther, Method: methodRead, Minute: m(0), Count: 5},
		store.RequestCount{Credential: testkit.SecretsTokenKeyOther, Method: methodRead, Minute: m(-59 * time.Minute), Count: 3},
		store.RequestCount{Credential: testkit.SecretsTokenKeyOther, Method: methodList, Minute: m(0), Count: 6},
		store.RequestCount{Credential: testkit.SecretsTokenKey, Method: methodRead, Minute: m(0), Count: 2},
		store.RequestCount{Credential: testkit.SecretsTokenKey, Method: methodRead, Minute: m(-59 * time.Minute), Count: 7},
		store.RequestCount{Credential: testkit.SecretsTokenKey, Method: methodRead, Minute: m(-60 * time.Minute), Count: 100},
		store.RequestCount{Credential: testkit.SecretsTokenKey, Method: methodList, Minute: m(-59 * time.Minute), Count: 4},
	)
	addCounts(t, h.Store, testkit.ContractInstanceOther, time.Time{},
		store.RequestCount{Credential: testkit.SecretsTokenKeyOther, Method: methodRead, Minute: m(-time.Minute), Count: 1},
	)
	sum := func(inst, credential, method string, total, busiest int) store.RequestCountSummary {
		return store.RequestCountSummary{Instance: inst, Credential: credential, Method: method, Last60Minutes: total, BusiestMinute: busiest}
	}
	inWindow := []store.RequestCountSummary{
		sum(testkit.ContractInstanceOther, testkit.SecretsTokenKeyOther, methodRead, 1, 1),
		sum(testkit.ContractInstance, testkit.SecretsTokenKey, methodList, 4, 4),
		sum(testkit.ContractInstance, testkit.SecretsTokenKey, methodRead, 9, 7),
		sum(testkit.ContractInstance, testkit.SecretsTokenKeyOther, methodList, 6, 6),
		sum(testkit.ContractInstance, testkit.SecretsTokenKeyOther, methodRead, 8, 5),
	}
	cases := []struct {
		name string
		now  time.Time
		want []store.RequestCountSummary
	}{
		{"at the start of the minute", m(0), inWindow},
		{"at the end of the minute", m(time.Minute - time.Nanosecond), inWindow},
		{"a local time denotes the same UTC window", m(10 * time.Second).In(time.FixedZone("offset", -7*3600)), inWindow},
		{"the next minute: the oldest minute leaves", m(time.Minute), []store.RequestCountSummary{
			sum(testkit.ContractInstanceOther, testkit.SecretsTokenKeyOther, methodRead, 1, 1),
			sum(testkit.ContractInstance, testkit.SecretsTokenKey, methodRead, 2, 2),
			sum(testkit.ContractInstance, testkit.SecretsTokenKeyOther, methodList, 6, 6),
			sum(testkit.ContractInstance, testkit.SecretsTokenKeyOther, methodRead, 5, 5),
		}},
		{"an hour on: nothing", m(time.Hour + time.Minute), []store.RequestCountSummary{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got, want := store.RequestWindowStart(tc.now), tc.now.Truncate(time.Minute).Add(-59*time.Minute); !got.Equal(want) {
				t.Fatalf("RequestWindowStart = %v, want %v", got, want)
			}
			got, err := h.Store.RequestCountSummaries(ctx, tc.now)
			if err != nil || !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("summaries = %+v (err %v), want %+v", got, err, tc.want)
			}
		})
	}
	if got := storedRequestRows(t, h.Store, testkit.ContractInstance); len(got) != 7 {
		t.Fatalf("summary reads changed stored rows: got %d, want 7", len(got))
	}
}

// TestRequestCounts_PruneDeletesOnlyThatInstancesOlderMinutes: a write
// with a prune time deletes, in the same write, the instance's minutes
// before it (the minute itself kept) and no other instance's; a zero
// prune time deletes nothing, and an empty write with a prune time only
// prunes, again that instance's minutes alone.
func TestRequestCounts_PruneDeletesOnlyThatInstancesOlderMinutes(t *testing.T) {
	h := testkit.OpenEmptyStore(t)
	s := h.Store
	window := store.RequestWindowStart(reqMinute)
	old := store.RequestCount{Credential: testkit.SecretsTokenKey, Method: methodRead, Minute: window.Add(-time.Minute), Count: 1}
	edge := store.RequestCount{Credential: testkit.SecretsTokenKey, Method: methodRead, Minute: window, Count: 1}
	otherOld, otherEdge := old, edge
	otherOld.Credential, otherEdge.Credential = testkit.SecretsTokenKeyOther, testkit.SecretsTokenKeyOther
	now := store.RequestCount{Credential: testkit.SecretsTokenKeyOther, Method: methodList, Minute: reqMinute, Count: 1}
	addCounts(t, s, testkit.ContractInstance, time.Time{}, old, edge, otherOld, otherEdge)
	addCounts(t, s, testkit.ContractInstanceOther, time.Time{}, old, otherOld)

	kept := []store.RequestCount{edge, now, otherEdge}
	addCounts(t, s, testkit.ContractInstance, window.Add(10*time.Second).In(time.FixedZone("offset", 3600)), now)
	if got := storedRequestRows(t, s, testkit.ContractInstance); !reflect.DeepEqual(got, kept) {
		t.Fatalf("rows after a pruning write = %+v, want %+v", got, kept)
	}
	if got := storedRequestRows(t, s, testkit.ContractInstanceOther); !reflect.DeepEqual(got, []store.RequestCount{old, otherOld}) {
		t.Fatalf("other instance rows = %+v, want its old minute kept", got)
	}

	addCounts(t, s, testkit.ContractInstance, time.Time{}, old, otherOld)
	if got := storedRequestRows(t, s, testkit.ContractInstance); !reflect.DeepEqual(got, []store.RequestCount{old, edge, now, otherOld, otherEdge}) {
		t.Fatalf("rows after a write with no prune time = %+v, want the old minute kept", got)
	}
	addCounts(t, s, testkit.ContractInstance, window)
	if got := storedRequestRows(t, s, testkit.ContractInstance); !reflect.DeepEqual(got, kept) {
		t.Fatalf("rows after an empty pruning write = %+v, want %+v", got, kept)
	}

	addCounts(t, s, testkit.ContractInstanceOther, window)
	if got := storedRequestRows(t, s, testkit.ContractInstanceOther); len(got) != 0 {
		t.Fatalf("other instance rows after its empty pruning write = %+v, want none", got)
	}
	if got := storedRequestRows(t, s, testkit.ContractInstance); !reflect.DeepEqual(got, kept) {
		t.Fatalf("rows after another instance's prune = %+v, want %+v", got, kept)
	}
}

// TestRequestCounts_AnInvalidCountIsRefusedWhole: a write with an
// invalid instance/Credential name, or any count without a method, with
// a count below 1 or without a minute, fails without inserting its valid
// counts or pruning existing rows. No rejected name reaches the error.
func TestRequestCounts_AnInvalidCountIsRefusedWhole(t *testing.T) {
	valid := store.RequestCount{Credential: testkit.SecretsTokenKey, Method: methodRead, Minute: reqMinute, Count: 1}
	changed := func(change func(*store.RequestCount)) store.RequestCount {
		c := valid
		change(&c)
		return c
	}
	cases := []struct {
		name     string
		instance string
		bad      store.RequestCount
	}{
		{"empty instance", "", valid},
		{"malformed instance", testkit.ConnectorsPlantMalformedName, valid},
		{"reserved instance", ident.ReservedInstanceName, valid},
		{"overlong instance", strings.Repeat(testkit.ContractInstance, ident.MaxInstanceNameLen), valid},
		{"empty credential", testkit.ContractInstance, changed(func(c *store.RequestCount) { c.Credential = "" })},
		{"malformed credential", testkit.ContractInstance, changed(func(c *store.RequestCount) { c.Credential = testkit.ConnectorsPlantSlackTokenKey })},
		{"credential starts with digit", testkit.ContractInstance, changed(func(c *store.RequestCount) { c.Credential = "0" + testkit.SecretsTokenKey })},
		{"blank credential", testkit.ContractInstance, changed(func(c *store.RequestCount) { c.Credential = "  " })},
		{"empty method", testkit.ContractInstance, changed(func(c *store.RequestCount) { c.Method = "" })},
		{"blank method", testkit.ContractInstance, changed(func(c *store.RequestCount) { c.Method = "  " })},
		{"zero count", testkit.ContractInstance, changed(func(c *store.RequestCount) { c.Count = 0 })},
		{"negative count", testkit.ContractInstance, changed(func(c *store.RequestCount) { c.Count = -1 })},
		{"no minute", testkit.ContractInstance, changed(func(c *store.RequestCount) { c.Minute = time.Time{} })},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := testkit.OpenEmptyStore(t).Store
			old := valid
			old.Minute = reqMinute.Add(-2 * time.Hour)
			for _, instance := range []string{testkit.ContractInstance, testkit.ContractInstanceOther} {
				addCounts(t, s, instance, time.Time{}, old)
			}
			// Observe the whole count table, including any accidentally accepted
			// invalid instance, and old rows a premature prune would remove.
			before, err := s.RequestCountSummaries(t.Context(), old.Minute)
			must(t, err, "summaries before invalid batch")
			err = s.AddRequestCounts(t.Context(), tc.instance, []store.RequestCount{valid, tc.bad}, store.RequestWindowStart(reqMinute))
			if err == nil {
				t.Fatal("AddRequestCounts accepted the invalid batch")
			}
			for _, submitted := range []string{tc.instance, tc.bad.Credential} {
				if submitted != "" && strings.Contains(err.Error(), submitted) {
					t.Fatal("validation error disclosed a submitted name")
				}
			}
			after, err := s.RequestCountSummaries(t.Context(), old.Minute)
			must(t, err, "summaries after invalid batch")
			if !reflect.DeepEqual(after, before) {
				t.Fatal("refused batch inserted counts or pruned existing rows")
			}
			for _, instance := range []string{testkit.ContractInstance, testkit.ContractInstanceOther} {
				if got := storedRequestRows(t, s, instance); !reflect.DeepEqual(got, []store.RequestCount{old}) {
					t.Fatal("refused batch changed stored minute rows")
				}
			}
		})
	}
}

// TestConnectorHealth_RateLimitedMarkKeepsItsStart: the rate-limited
// mark is written with health: set by a write that says so (its start
// is that write's time, kept by later limited writes whatever the
// state), read back on the instance's health only, surviving a reopen,
// and removed by the first write that does not say so.
func TestConnectorHealth_RateLimitedMarkKeepsItsStart(t *testing.T) {
	ctx := context.Background()
	h := testkit.OpenEmptyStore(t)
	limited := string(ingest.ClassRateLimited)
	t1, t2 := reqMinute, reqMinute.Add(time.Minute)
	limitedSince := func() []int64 {
		rows, err := h.Store.DB().QueryContext(ctx, `SELECT limited_since FROM connector_rate_limits WHERE instance = ?`, testkit.ContractInstance)
		must(t, err, "read connector_rate_limits")
		defer rows.Close()
		var out []int64
		for rows.Next() {
			var v int64
			must(t, rows.Scan(&v), "scan limited_since")
			out = append(out, v)
		}
		must(t, rows.Err(), "rows")
		return out
	}
	flags := func() map[string]bool {
		all, err := h.Store.ListConnectorHealth(ctx)
		must(t, err, "ListConnectorHealth")
		out := map[string]bool{}
		for _, r := range all {
			out[r.Instance] = r.RateLimited
		}
		return out
	}

	must(t, h.Store.UpdateConnectorHealth(ctx, testkit.ContractInstance, store.HealthUpdate{State: limited, RateLimited: true, At: t1}), "limited")
	must(t, h.Store.UpdateConnectorHealth(ctx, testkit.ContractInstanceOther, store.HealthUpdate{State: "ok", At: t1}), "other ok")
	must(t, h.Store.UpdateConnectorHealth(ctx, testkit.ContractInstance, store.HealthUpdate{State: "backfilling", RateLimited: true, At: t2}), "still limited")
	testkit.Restart(t, h)
	if got := limitedSince(); !reflect.DeepEqual(got, []int64{t1.Unix()}) {
		t.Fatalf("limited_since = %v, want [%d]: the start of the limit is kept", got, t1.Unix())
	}
	if got, want := flags(), map[string]bool{testkit.ContractInstance: true, testkit.ContractInstanceOther: false}; !reflect.DeepEqual(got, want) {
		t.Fatalf("listed flags = %v, want %v", got, want)
	}
	if got, err := h.Store.GetConnectorHealth(ctx, testkit.ContractInstance); err != nil || !got.RateLimited || got.State != "backfilling" {
		t.Fatalf("health = %+v (err %v), want backfilling and rate limited", got, err)
	}

	must(t, h.Store.UpdateConnectorHealth(ctx, testkit.ContractInstance, store.HealthUpdate{State: "ok", At: t2}), "cleared")
	if got := limitedSince(); len(got) != 0 {
		t.Fatalf("limited_since after the clearing write = %v, want no row", got)
	}
	if got, err := h.Store.GetConnectorHealth(ctx, testkit.ContractInstance); err != nil || got.RateLimited {
		t.Fatalf("health after the clearing write = %+v (err %v), want not rate limited", got, err)
	}
}
