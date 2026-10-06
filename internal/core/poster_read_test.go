package core_test

// Scope: the core poster reads (SR-8.2–SR-8.5), the one implementation
// behind `recall poster get|list` and `recall_poster_get|list`, tested
// once here through the state-dir seams PosterGetStateDir and
// PosterListStateDir over the testkit poster-paging fixture, loaded by
// in-process JSONL connector cycles of two instances on the test
// clock:
//
//   - the record shape: exact key sets, null current name, name order
//     by first-seen sequence (an A->B->A history in one second), RFC
//     3339 UTC times, the current marker, tri-state flags and
//     source_identities;
//   - get: a known ID, an unknown ID (not found, naming it), malformed
//     IDs (validation, before the store is opened);
//   - the pagination contract: k and max_total defaults and bounds,
//     has_more, the cursor's absence on the final page,
//     more_beyond_budget, the empty and the unmatched source;
//   - chains at small k: bytewise order, one combined-filter chain
//     whose filters ride in the cursor, and renames, flag and gone
//     changes and posters created between pages (the fixture's append
//     scripts);
//   - the continuation's offender set, at the core rule;
//   - records are never filtered by visibility.
//
// Not here: the exhaustive filter-semantics table and the keyset read
// itself (internal/store/posters_list_test.go), the cursor codec and
// its operation binding (cursor_test.go), and the surfaces, parity,
// availability, open-records and no-query-log checks (the CLI, MCP and
// acceptance tests).

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"math"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/testkit"
)

// SR-8.4 contract numbers, stated here rather than read from core, so
// a changed default or bound fails.
const (
	wantDefaultKPR        = 25
	wantDefaultMaxTotalPR = 100
	wantMaxKPR            = 1000
)

// maxChainPagesPR bounds a chain walk, so a cursor that never ends
// fails instead of hanging.
const maxChainPagesPR = 1000

func boolPtrPR(v bool) *bool    { return &v }
func intPtrPR(v int) *int       { return &v }
func strPtrPR(v string) *string { return &v }
func absentStateDirPR(t *testing.T) string {
	return filepath.Join(t.TempDir(), "absent")
}

// loadPosterPagingPR loads each instance's source records into one
// test-owned state directory, one JSONL harness per instance on one
// test clock at ContractEpoch, with one cycle each. It returns the
// state directory and each instance's handle.
func loadPosterPagingPR(t *testing.T, sources map[string][]testkit.JSONLRecord) (string, map[string]*testkit.Handle) {
	t.Helper()
	stateDir := t.TempDir()
	clk := testkit.NewTestClock(time.Time{})
	handles := make(map[string]*testkit.Handle, len(sources))
	for _, inst := range slices.Sorted(maps.Keys(sources)) {
		h := testkit.Load(t, testkit.Options{StateDir: stateDir, JSONL: &testkit.JSONLOptions{
			NoFile: true, Instance: inst, Clock: clk,
		}})
		h.JSONL.RewriteSource(t, testkit.RenderJSONLFile(sources[inst]...))
		cyclePR(t, h.JSONL)
		handles[inst] = h
	}
	return stateDir, handles
}

// loadBasePR loads the base poster-paging fixture (both instances) and
// returns the state directory and the work instance's handle.
func loadBasePR(t *testing.T) (string, *testkit.Handle) {
	t.Helper()
	dir, hs := loadPosterPagingPR(t, map[string][]testkit.JSONLRecord{
		testkit.PosterPagingInstanceWork: testkit.PosterPagingWorkRecords,
		testkit.PosterPagingInstanceHome: testkit.PosterPagingHomeRecords,
	})
	return dir, hs[testkit.PosterPagingInstanceWork]
}

func cyclePR(t *testing.T, j *testkit.JSONLHarness) {
	t.Helper()
	if rep := j.Cycle(t); rep.InstanceError != nil || rep.Aborted {
		t.Fatalf("instance %q cycle: error %v, aborted %v", j.InstanceName, rep.InstanceError, rep.Aborted)
	}
}

// listPR runs one PosterListStateDir call and checks the page
// invariants every page keeps.
func listPR(t *testing.T, stateDir string, req core.PosterListRequest) *core.PosterPage {
	t.Helper()
	page, err := core.PosterListStateDir(context.Background(), stateDir, req)
	if err != nil {
		t.Fatalf("PosterListStateDir(%+v): %v", req, err)
	}
	checkPageInvariantsPR(t, page)
	return page
}

// checkPageInvariantsPR asserts the SR-8.4 page shape: results,
// has_more and more_beyond_budget on every page; cursor present iff
// has_more; more_beyond_budget only on a terminal page.
func checkPageInvariantsPR(t *testing.T, page *core.PosterPage) {
	t.Helper()
	keys := jsonObjectPR(t, page)
	for _, k := range []string{"results", "has_more", "more_beyond_budget"} {
		if _, ok := keys[k]; !ok {
			t.Errorf("page JSON lacks %q: %v", k, keys)
		}
	}
	if string(keys["results"]) == "null" {
		t.Errorf("page results is null; want a list")
	}
	_, hasCursor := keys["cursor"]
	if hasCursor != page.HasMore {
		t.Errorf("cursor present = %v with has_more = %v; want present iff has_more", hasCursor, page.HasMore)
	}
	if page.MoreBeyondBudget && page.HasMore {
		t.Errorf("more_beyond_budget on a page with has_more; want it only on a terminal page")
	}
	if len(keys) != 3 && !(hasCursor && len(keys) == 4) {
		t.Errorf("page JSON keys = %v; want results, has_more, more_beyond_budget and cursor only", slices.Sorted(maps.Keys(keys)))
	}
}

// continuePR follows page's cursor to the end of the chain and returns
// the pages after page.
func continuePR(t *testing.T, stateDir string, page *core.PosterPage) []*core.PosterPage {
	t.Helper()
	var out []*core.PosterPage
	for page.NextCursor != nil {
		if len(out) == maxChainPagesPR {
			t.Fatalf("chain longer than %d pages", maxChainPagesPR)
		}
		page = listPR(t, stateDir, core.PosterListRequest{Cursor: *page.NextCursor})
		out = append(out, page)
	}
	return out
}

// chainPR walks a whole chain from a fresh request.
func chainPR(t *testing.T, stateDir string, req core.PosterListRequest) []*core.PosterPage {
	t.Helper()
	first := listPR(t, stateDir, req)
	return append([]*core.PosterPage{first}, continuePR(t, stateDir, first)...)
}

func idsPR(pages []*core.PosterPage) []string {
	out := []string{}
	for _, p := range pages {
		for _, r := range p.Results {
			out = append(out, r.ID)
		}
	}
	return out
}

func pageSizesPR(pages []*core.PosterPage) []int {
	out := make([]int, len(pages))
	for i, p := range pages {
		out[i] = len(p.Results)
	}
	return out
}

func recordsByIDPR(pages []*core.PosterPage) map[string]core.PosterRecord {
	out := map[string]core.PosterRecord{}
	for _, p := range pages {
		for _, r := range p.Results {
			out[r.ID] = r
		}
	}
	return out
}

func getPR(t *testing.T, stateDir, id string) core.PosterRecord {
	t.Helper()
	rec, err := core.PosterGetStateDir(context.Background(), stateDir, id)
	if err != nil {
		t.Fatalf("PosterGetStateDir(%s): %v", id, err)
	}
	return rec
}

// jsonObjectPR marshals v and returns its top-level JSON object.
func jsonObjectPR(t *testing.T, v any) map[string]json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal %T: %v", v, err)
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(b, &obj); err != nil {
		t.Fatalf("unmarshal %s: %v", b, err)
	}
	return obj
}

func mustJSONPR(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal %T: %v", v, err)
	}
	return string(b)
}

func flagJSONPR(v *bool) string {
	if v == nil {
		return "null"
	}
	if *v {
		return "true"
	}
	return "false"
}

// TestPosterRecord_Shape checks every fixture poster's record, read
// through get, against SR-8.2. Every name was observed in one second
// of the test clock, so first-seen sequence alone orders them: the
// A->B->A history of testkit.PosterPagingWorkMultiID lists A before B
// although A was last seen after B, and neither name order nor
// last-seen order gives the expected list.
func TestPosterRecord_Shape(t *testing.T) {
	dir, _ := loadBasePR(t)
	wantTime := `"` + testkit.ContractEpoch.UTC().Format(time.RFC3339) + `"`
	recordKeys := []string{"current_name", "gone", "id", "is_bot", "names", "source_identities"}
	nameKeys := []string{"current", "first_seen", "last_seen", "name"}

	for _, want := range testkit.PosterPagingExpected {
		t.Run(want.ID, func(t *testing.T) {
			rec := getPR(t, dir, want.ID)
			obj := jsonObjectPR(t, rec)
			if got := slices.Sorted(maps.Keys(obj)); !slices.Equal(got, recordKeys) {
				t.Errorf("record keys = %v; want exactly %v (no message-derived keys)", got, recordKeys)
			}
			if got := string(obj["id"]); got != mustJSONPR(t, want.ID) {
				t.Errorf("id = %s; want %q", got, want.ID)
			}
			wantCurrent := "null"
			if want.CurrentName != "" {
				wantCurrent = mustJSONPR(t, want.CurrentName)
			}
			if got := string(obj["current_name"]); got != wantCurrent {
				t.Errorf("current_name = %s; want %s", got, wantCurrent)
			}
			if got, w := string(obj["is_bot"]), flagJSONPR(want.IsBot); got != w {
				t.Errorf("is_bot = %s; want %s", got, w)
			}
			if got, w := string(obj["gone"]), flagJSONPR(want.Gone); got != w {
				t.Errorf("gone = %s; want %s", got, w)
			}
			if got, w := string(obj["source_identities"]), mustJSONPR(t, []string{want.ID}); got != w {
				t.Errorf("source_identities = %s; want %s", got, w)
			}

			var names []map[string]json.RawMessage
			if err := json.Unmarshal(obj["names"], &names); err != nil || names == nil {
				t.Fatalf("names = %s; want a JSON list (err %v)", obj["names"], err)
			}
			var gotNames []string
			for i, n := range names {
				if got := slices.Sorted(maps.Keys(n)); !slices.Equal(got, nameKeys) {
					t.Errorf("names[%d] keys = %v; want exactly %v", i, got, nameKeys)
				}
				var name string
				_ = json.Unmarshal(n["name"], &name)
				gotNames = append(gotNames, name)
				for _, k := range []string{"first_seen", "last_seen"} {
					if string(n[k]) != wantTime {
						t.Errorf("names[%d].%s = %s; want the observation time %s (RFC 3339 UTC)", i, k, n[k], wantTime)
					}
				}
				wantMark := "false"
				if want.CurrentName != "" && name == want.CurrentName {
					wantMark = "true"
				}
				if string(n["current"]) != wantMark {
					t.Errorf("names[%d] (%q).current = %s; want %s", i, name, n["current"], wantMark)
				}
			}
			if !slices.Equal(gotNames, want.Names) {
				t.Errorf("names = %q; want %q in first-seen sequence order", gotNames, want.Names)
			}
		})
	}
}

// TestPosterGet_Errors: an unknown well-formed ID is not found and
// names the ID; a malformed ID is a validation error, distinct from not
// found, rejected before the store is opened.
func TestPosterGet_Errors(t *testing.T) {
	dir, _ := loadBasePR(t)

	t.Run("unknown well-formed ID is not found and names it", func(t *testing.T) {
		_, err := core.PosterGetStateDir(context.Background(), dir, testkit.PosterPagingAbsentID)
		var nf *core.PosterNotFoundError
		if !errors.As(err, &nf) || nf.ID != testkit.PosterPagingAbsentID {
			t.Fatalf("err = %v; want *PosterNotFoundError for %q", err, testkit.PosterPagingAbsentID)
		}
		if !errors.Is(err, core.ErrPosterNotFound) || errors.Is(err, core.ErrPosterValidation) {
			t.Errorf("err = %v; want ErrPosterNotFound and not ErrPosterValidation", err)
		}
		if !strings.Contains(err.Error(), testkit.PosterPagingAbsentID) {
			t.Errorf("err text %q does not name %q", err, testkit.PosterPagingAbsentID)
		}
	})

	work, native := testkit.PosterPagingInstanceWork, testkit.PosterPagingWorkMultiNative
	malformed := []struct {
		name  string
		id    string
		cause error
	}{
		{"no separator", native, ident.ErrMissingSeparator},
		{"empty instance", ":" + native, ident.ErrInstanceEmpty},
		{"empty native ID", work + ":", ident.ErrNativeEmpty},
		{"invalid instance name", strings.ToUpper(work) + ":" + native, ident.ErrInstanceChar},
		{"reserved instance name", ident.ReservedInstanceName + ":" + native, ident.ErrInstanceReserved},
	}
	for _, tc := range malformed {
		t.Run("malformed: "+tc.name, func(t *testing.T) {
			// An absent state directory: a malformed ID must fail before
			// any store is opened.
			_, err := core.PosterGetStateDir(context.Background(), absentStateDirPR(t), tc.id)
			var ve *core.PosterValidationError
			if !errors.As(err, &ve) || ve.Param != core.PosterParamPosterID {
				t.Fatalf("err = %v; want *PosterValidationError on %q", err, core.PosterParamPosterID)
			}
			if !errors.Is(err, core.ErrPosterValidation) || errors.Is(err, core.ErrPosterNotFound) || !errors.Is(err, tc.cause) {
				t.Errorf("err = %v; want ErrPosterValidation wrapping %v, not ErrPosterNotFound", err, tc.cause)
			}
		})
	}
}

// TestPosterList_Defaults: no k and no max_total give pages of 25 and
// a chain cut at 100 by the budget, over the 130-poster bulk set.
func TestPosterList_Defaults(t *testing.T) {
	if testkit.PosterPagingBulkCount <= wantDefaultMaxTotalPR {
		t.Fatalf("bulk set has %d posters; the defaults need more than %d", testkit.PosterPagingBulkCount, wantDefaultMaxTotalPR)
	}
	dir, _ := loadPosterPagingPR(t, map[string][]testkit.JSONLRecord{
		testkit.PosterPagingInstanceWork: testkit.PosterPagingBulkRecords,
	})
	pages := chainPR(t, dir, core.PosterListRequest{})
	wantSizes := []int{wantDefaultKPR, wantDefaultKPR, wantDefaultKPR, wantDefaultKPR}
	if got := pageSizesPR(pages); !slices.Equal(got, wantSizes) {
		t.Fatalf("page sizes = %v; want %v (k %d, max_total %d)", got, wantSizes, wantDefaultKPR, wantDefaultMaxTotalPR)
	}
	if got, want := idsPR(pages), testkit.PosterPagingBulkIDs[:wantDefaultMaxTotalPR]; !slices.Equal(got, want) {
		t.Errorf("IDs = %v; want the first %d bulk IDs in order", got, wantDefaultMaxTotalPR)
	}
	if last := pages[len(pages)-1]; !last.MoreBeyondBudget {
		t.Errorf("terminal page more_beyond_budget = false; want true (the default budget cut the chain)")
	}
}

// TestPosterList_RejectsInvalidParameters: k outside 1..1000,
// non-positive max_total and an empty source are validation errors,
// raised before the store is opened.
func TestPosterList_RejectsInvalidParameters(t *testing.T) {
	cases := []struct {
		name  string
		req   core.PosterListRequest
		param core.PosterParam
	}{
		{"k zero", core.PosterListRequest{K: intPtrPR(0)}, core.PosterParamK},
		{"k negative", core.PosterListRequest{K: intPtrPR(-1)}, core.PosterParamK},
		{"k above the maximum", core.PosterListRequest{K: intPtrPR(wantMaxKPR + 1)}, core.PosterParamK},
		{"max_total zero", core.PosterListRequest{MaxTotal: intPtrPR(0)}, core.PosterParamMaxTotal},
		{"max_total negative", core.PosterListRequest{MaxTotal: intPtrPR(-1)}, core.PosterParamMaxTotal},
		{"empty source", core.PosterListRequest{Source: strPtrPR("")}, core.PosterParamSource},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := core.PosterListStateDir(context.Background(), absentStateDirPR(t), tc.req)
			var ve *core.PosterValidationError
			if !errors.As(err, &ve) || ve.Param != tc.param {
				t.Fatalf("err = %v; want *PosterValidationError on %q", err, tc.param)
			}
			if !errors.Is(err, core.ErrPosterValidation) {
				t.Errorf("err = %v; want ErrPosterValidation", err)
			}
		})
	}
}

// TestPosterList_PagingAndBudget walks the base fixture (12 posters)
// at the boundary values of k and max_total: page sizes, bytewise
// prefix order, and more_beyond_budget only on a terminal page the
// budget cut.
func TestPosterList_PagingAndBudget(t *testing.T) {
	dir, _ := loadBasePR(t)
	all := len(testkit.PosterPagingAllIDs)
	cases := []struct {
		name      string
		k         int
		maxTotal  *int
		wantSizes []int
		wantMBB   bool
	}{
		{"k at the maximum: one final page", wantMaxKPR, nil, []int{all}, false},
		{"k 1, no budget cut", 1, nil, slices.Repeat([]int{1}, all), false},
		{"budget equal to the matches is not a cut", 5, intPtrPR(all), []int{5, 5, all - 10}, false},
		{"budget one below the matches cuts a short last page", 5, intPtrPR(all - 1), []int{5, 5, all - 11}, true},
		{"budget on a page boundary", 4, intPtrPR(8), []int{4, 4}, true},
		{"budget below k on page 1", 3, intPtrPR(2), []int{2}, true},
		{"budget of one", 5, intPtrPR(1), []int{1}, true},
		{"budget above the matches", 5, intPtrPR(wantDefaultMaxTotalPR), []int{5, 5, all - 10}, false},
		{"max_total at the max signed 64-bit int", 5, intPtrPR(math.MaxInt64), []int{5, 5, all - 10}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pages := chainPR(t, dir, core.PosterListRequest{K: intPtrPR(tc.k), MaxTotal: tc.maxTotal})
			if got := pageSizesPR(pages); !slices.Equal(got, tc.wantSizes) {
				t.Fatalf("page sizes = %v; want %v", got, tc.wantSizes)
			}
			n := 0
			for _, s := range tc.wantSizes {
				n += s
			}
			if got := idsPR(pages); !slices.Equal(got, testkit.PosterPagingAllIDs[:n]) {
				t.Errorf("IDs = %v; want %v", got, testkit.PosterPagingAllIDs[:n])
			}
			last := pages[len(pages)-1]
			if last.HasMore || last.MoreBeyondBudget != tc.wantMBB {
				t.Errorf("terminal page has_more = %v, more_beyond_budget = %v; want false, %v", last.HasMore, last.MoreBeyondBudget, tc.wantMBB)
			}
		})
	}
}

// TestPosterList_UnmatchedSourceIsAnEmptyPage: a source naming no
// instance is an empty final page, not an error.
func TestPosterList_UnmatchedSourceIsAnEmptyPage(t *testing.T) {
	dir, _ := loadBasePR(t)
	page := listPR(t, dir, core.PosterListRequest{Source: strPtrPR(testkit.ConnectorsInstanceDisabled)})
	want := `{"results":[],"has_more":false,"more_beyond_budget":false}`
	if got := mustJSONPR(t, page); got != want {
		t.Errorf("page = %s; want %s", got, want)
	}
}

// TestPosterList_ChainsInBytewiseOrder: at every small k the chain
// delivers every poster once, in bytewise ID order, which the fixture
// makes differ from case-insensitive order.
func TestPosterList_ChainsInBytewiseOrder(t *testing.T) {
	if slices.Equal(testkit.PosterPagingAllIDs, testkit.PosterPagingCaseInsensitiveIDs) {
		t.Fatalf("fixture: bytewise and case-insensitive orders coincide; the sort would go untested")
	}
	dir, _ := loadBasePR(t)
	for _, k := range []int{1, 2, 3, 5, len(testkit.PosterPagingAllIDs) - 1} {
		t.Run("k="+strconv.Itoa(k), func(t *testing.T) {
			if got := idsPR(chainPR(t, dir, core.PosterListRequest{K: intPtrPR(k)})); !slices.Equal(got, testkit.PosterPagingAllIDs) {
				t.Errorf("chain IDs = %v; want %v", got, testkit.PosterPagingAllIDs)
			}
		})
	}
}

// TestPosterList_CombinedFilterChain: bot AND source AND include_gone,
// given on page 1 only, apply on every page of a k=1 chain: dropping
// any one of them from the cursor would add a poster to page 2 or a
// page 3.
func TestPosterList_CombinedFilterChain(t *testing.T) {
	dir, _ := loadBasePR(t)
	pages := chainPR(t, dir, core.PosterListRequest{
		Bot:         boolPtrPR(testkit.PosterPagingCombinedBot),
		Source:      strPtrPR(testkit.PosterPagingCombinedSource),
		IncludeGone: boolPtrPR(testkit.PosterPagingCombinedIncludeGone),
		K:           intPtrPR(1),
	})
	if got := idsPR(pages); !slices.Equal(got, testkit.PosterPagingCombinedIDs) {
		t.Errorf("chain IDs = %v; want %v", got, testkit.PosterPagingCombinedIDs)
	}
	if got, want := pageSizesPR(pages), slices.Repeat([]int{1}, len(testkit.PosterPagingCombinedIDs)); !slices.Equal(got, want) {
		t.Errorf("page sizes = %v; want %v", got, want)
	}
}

// TestPosterList_ChangesBetweenPages interrupts an unfiltered chain
// after testkit.PosterPagingMidChainPages pages, applies one append
// script with one cycle, and resumes: a rename, a flag change or a gone
// change neither repeats nor drops a poster, and a poster created
// mid-chain appears iff its ID sorts after the cursor.
func TestPosterList_ChangesBetweenPages(t *testing.T) {
	withCreatedAfter := slices.Clone(testkit.PosterPagingAllIDs)
	withCreatedAfter = append(withCreatedAfter, testkit.PosterPagingCreatedAfterID)
	slices.Sort(withCreatedAfter)

	cases := []struct {
		name   string
		script testkit.JSONLScript
		want   []string
		// check inspects the resumed pages' records and the state
		// after the script, proving the script took effect.
		check func(t *testing.T, dir string, resumed map[string]core.PosterRecord)
	}{
		{
			name: "rename", script: testkit.PosterPagingScriptRename, want: testkit.PosterPagingAllIDs,
			check: func(t *testing.T, dir string, resumed map[string]core.PosterRecord) {
				assertCurrentNamePR(t, resumed[testkit.PosterPagingWorkActiveBotID], testkit.PosterPagingRenamedActiveBotName)
				assertCurrentNamePR(t, getPR(t, dir, testkit.PosterPagingWorkBotID), testkit.PosterPagingRenamedBotName)
			},
		},
		{
			name: "bot flag change", script: testkit.PosterPagingScriptFlagChange, want: testkit.PosterPagingAllIDs,
			check: func(t *testing.T, dir string, resumed map[string]core.PosterRecord) {
				assertFlagPR(t, "is_bot", resumed[testkit.PosterPagingWorkActiveBotID].IsBot, false)
				assertFlagPR(t, "is_bot", getPR(t, dir, testkit.PosterPagingWorkMultiID).IsBot, true)
			},
		},
		{
			name: "gone change", script: testkit.PosterPagingScriptGoneChange, want: testkit.PosterPagingAllIDs,
			check: func(t *testing.T, dir string, resumed map[string]core.PosterRecord) {
				assertFlagPR(t, "gone", resumed[testkit.PosterPagingWorkActiveBotID].Gone, true)
				assertFlagPR(t, "gone", getPR(t, dir, testkit.PosterPagingWorkBotID).Gone, true)
			},
		},
		{
			name: "posters created before and after the cursor", script: testkit.PosterPagingScriptCreated, want: withCreatedAfter,
			check: func(t *testing.T, dir string, resumed map[string]core.PosterRecord) {
				assertCurrentNamePR(t, resumed[testkit.PosterPagingCreatedAfterID], testkit.PosterPagingCreatedAfterName)
				assertCurrentNamePR(t, getPR(t, dir, testkit.PosterPagingCreatedBeforeID), testkit.PosterPagingCreatedBeforeName)
				fresh := idsPR(chainPR(t, dir, core.PosterListRequest{K: intPtrPR(wantMaxKPR)}))
				if !slices.Contains(fresh, testkit.PosterPagingCreatedBeforeID) {
					t.Errorf("a fresh list lacks %s", testkit.PosterPagingCreatedBeforeID)
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir, work := loadBasePR(t)
			pages := []*core.PosterPage{listPR(t, dir, core.PosterListRequest{K: intPtrPR(testkit.PosterPagingMidChainK)})}
			for len(pages) < testkit.PosterPagingMidChainPages {
				pages = append(pages, listPR(t, dir, core.PosterListRequest{Cursor: *pages[len(pages)-1].NextCursor}))
			}
			stop := pages[len(pages)-1]
			cur, err := core.DecodePosterListCursor(*stop.NextCursor)
			if err != nil || cur.After != testkit.PosterPagingMidChainAfterID {
				t.Fatalf("fixture: mid-chain cursor = %+v (err %v); the scripts are built for a cursor at %s", cur, err, testkit.PosterPagingMidChainAfterID)
			}

			work.JSONL.AppendScript(t, tc.script)
			cyclePR(t, work.JSONL)

			resumed := continuePR(t, dir, stop)
			got := idsPR(append(pages, resumed...))
			if !slices.Equal(got, tc.want) {
				t.Errorf("chain IDs = %v; want %v", got, tc.want)
			}
			tc.check(t, dir, recordsByIDPR(resumed))
		})
	}
}

func assertCurrentNamePR(t *testing.T, rec core.PosterRecord, want string) {
	t.Helper()
	if rec.CurrentName == nil || *rec.CurrentName != want {
		t.Errorf("%s current_name = %v; want %q", rec.ID, rec.CurrentName, want)
	}
}

func assertFlagPR(t *testing.T, flag string, got *bool, want bool) {
	t.Helper()
	if got == nil || *got != want {
		t.Errorf("%s = %s; want %v", flag, flagJSONPR(got), want)
	}
}

// TestPosterList_ContinuationRejectsEveryFreshParameter: a cursor with
// every fresh parameter is rejected naming all of them, k and
// max_total included, in canonical order, before the store is opened.
func TestPosterList_ContinuationRejectsEveryFreshParameter(t *testing.T) {
	dir, _ := loadBasePR(t)
	first := listPR(t, dir, core.PosterListRequest{K: intPtrPR(1)})
	_, err := core.PosterListStateDir(context.Background(), absentStateDirPR(t), core.PosterListRequest{
		Cursor:      *first.NextCursor,
		Bot:         boolPtrPR(true),
		Source:      strPtrPR(testkit.PosterPagingInstanceWork),
		IncludeGone: boolPtrPR(true),
		K:           intPtrPR(1),
		MaxTotal:    intPtrPR(1),
	})
	var ce *core.PosterCursorConflictError
	if !errors.As(err, &ce) {
		t.Fatalf("err = %v; want *PosterCursorConflictError", err)
	}
	want := []core.PosterParam{core.PosterParamBot, core.PosterParamSource, core.PosterParamIncludeGone, core.PosterParamK, core.PosterParamMaxTotal}
	if !slices.Equal(ce.Offenders, want) {
		t.Errorf("offenders = %v; want %v", ce.Offenders, want)
	}
	if !errors.Is(err, core.ErrPosterValidation) {
		t.Errorf("err = %v; want ErrPosterValidation", err)
	}
	for _, p := range want {
		if !strings.Contains(err.Error(), string(p)) {
			t.Errorf("err text %q does not name %q", err, p)
		}
	}
}

// TestPosterRecords_NotFilteredByVisibility: the list and get return
// every poster, whatever conversations its messages are in (a public
// and a private channel, a DM, another instance's channel) or whether
// it has messages at all; the two seams and the two reads agree record
// for record.
func TestPosterRecords_NotFilteredByVisibility(t *testing.T) {
	dir, work := loadBasePR(t)
	ctx := context.Background()

	page := listPR(t, dir, core.PosterListRequest{K: intPtrPR(wantMaxKPR)})
	if got := idsPR([]*core.PosterPage{page}); !slices.Equal(got, testkit.PosterPagingAllIDs) {
		t.Fatalf("list IDs = %v; want every poster %v", got, testkit.PosterPagingAllIDs)
	}
	for _, rec := range page.Results {
		if got := getPR(t, dir, rec.ID); !reflect.DeepEqual(got, rec) {
			t.Errorf("get(%s) = %s; list gave %s", rec.ID, mustJSONPR(t, got), mustJSONPR(t, rec))
		}
	}

	// The store-handle seam serve uses returns the same page.
	s := work.Store
	handlePage, err := core.PosterList(ctx, s, core.PosterListRequest{K: intPtrPR(wantMaxKPR)})
	if err != nil {
		t.Fatalf("PosterList: %v", err)
	}
	if got, want := mustJSONPR(t, handlePage), mustJSONPR(t, page); got != want {
		t.Errorf("PosterList page = %s; PosterListStateDir page = %s", got, want)
	}
	rec, err := core.PosterGet(ctx, s, testkit.PosterPagingWorkMultiID)
	if err != nil || !reflect.DeepEqual(rec, getPR(t, dir, testkit.PosterPagingWorkMultiID)) {
		t.Errorf("PosterGet = %s (err %v); want the state-dir seam's record", mustJSONPR(t, rec), err)
	}
}
