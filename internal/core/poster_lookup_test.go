package core_test

// Scope: the core poster name lookup (SR-8.6, SR-8.8), the one
// implementation behind `recall poster lookup` and
// `recall_poster_lookup`, tested once here through the state-dir seam
// PosterLookupStateDir over the testkit name-lookup fixture
// (testkit/name_lookup_fixture.go), loaded through the JSONL connector:
//
//   - the candidate and page shape: exact JSON key sets, current_name
//     null when unknown, no pick or selected field;
//   - wiring: for a few fixture queries the persisted ranked list
//     equals the matrix's hand-derived expectation, a past name accrued
//     through a rename included;
//   - validation: the one fixed error for a name empty after
//     normalization, a missing name, the k and max_total bounds, a
//     continuation carrying fresh parameters, all before the store is
//     opened;
//   - exact mode: normalization variants and past names match, every
//     score 1 and kind exact, shared exact names in ID order,
//     prefix-only names absent;
//   - pagination: defaults, has_more, the cursor's absence on the last
//     page, more_beyond_budget only on a terminal budget-cut page,
//     small-k chains crossing groups of equal scores (two exact scores
//     reporting one float64 included), an exact chain;
//   - names changing mid-chain, and byte-identical repeated runs.
//
// Not here: scoring and ranking themselves (internal/namematch's
// matrix), the cursor codec and its operation binding (cursor_test.go),
// the store reads (internal/store), the bindings' cursor exclusivity,
// surface parity, open records and the no-query-log check (cmd/recall,
// internal/mcp and the acceptance tests).

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"math"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest/jsonl"
	"github.com/gabemahoney/recall/testkit"
)

// The SR-8.6 kind and exact score, written out by hand.
const (
	kindExactPLU    = "exact"
	kindPrefixPLU   = "prefix"
	kindSubstrPLU   = "substring"
	kindTypoPLU     = "typo"
	kindPhoneticPLU = "phonetic"
	kindNgramPLU    = "ngram"
)

// wantPLU is one expected candidate. CurrentName "" means none (JSON
// null).
type wantPLU struct {
	id, matched string
	isCurrent   bool
	current     string
	score       float64
	kind        string
}

// currentPLU is a candidate whose matched name is its current name.
func currentPLU(id, name string, score float64, kind string) wantPLU {
	return wantPLU{id: id, matched: name, isCurrent: true, current: name, score: score, kind: kind}
}

// ladderPLU is NameLookupQueryLadder over the whole main set, as the
// matrix derives it: exactly the eight ladder candidates, best first.
func ladderPLU() []wantPLU {
	return []wantPLU{
		currentPLU(testkit.NameLookupLadderExactID, testkit.NameLookupLadderExactName, 1.00, kindExactPLU),
		currentPLU(testkit.NameLookupLadderPrefixID, testkit.NameLookupLadderPrefixName, 0.95, kindPrefixPLU),
		currentPLU(testkit.NameLookupLadderSubstringID, testkit.NameLookupLadderSubstringName, 0.80+0.05*7/9, kindSubstrPLU),
		currentPLU(testkit.NameLookupLadderTypo1ID, testkit.NameLookupLadderTypo1Name, 0.70, kindTypoPLU),
		currentPLU(testkit.NameLookupLadderTypo2ID, testkit.NameLookupLadderTypo2Name, 0.65, kindTypoPLU),
		currentPLU(testkit.NameLookupLadderPrimaryID, testkit.NameLookupLadderPrimaryName, 0.60, kindPhoneticPLU),
		currentPLU(testkit.NameLookupLadderAlternateID, testkit.NameLookupLadderAlternateName, 0.55, kindPhoneticPLU),
		currentPLU(testkit.NameLookupLadderNgramID, testkit.NameLookupLadderNgramName, 0.50*12/19, kindNgramPLU),
	}
}

func idsOfWantPLU(ws []wantPLU) []string {
	out := make([]string, len(ws))
	for i, w := range ws {
		out[i] = w.id
	}
	return out
}

// sameScorePLU compares a score with its hand-derived value: exactly
// for the table's decimals, within 1e-9 for every other (as the matrix
// does).
func sameScorePLU(got, want float64) bool {
	switch want {
	case 1.00, 0.95, 0.70, 0.65, 0.60, 0.55, 0.30:
		return got == want
	}
	return math.Abs(got-want) <= 1e-9
}

func checkCandidatePLU(t *testing.T, i int, got core.PosterLookupCandidate, want wantPLU) {
	t.Helper()
	cur := ""
	if got.CurrentName != nil {
		cur = *got.CurrentName
		if cur == "" {
			t.Errorf("candidate %d (%s): current_name is an empty string; want null when unknown", i, got.PosterID)
		}
	}
	if got.PosterID != want.id || got.MatchedName != want.matched || got.MatchedNameIsCurrent != want.isCurrent ||
		cur != want.current || got.MatchKind != want.kind || !sameScorePLU(got.Score, want.score) {
		t.Errorf("candidate %d = {%s %q current=%v current_name=%q %v %s}; want {%s %q current=%v current_name=%q %v %s}",
			i, got.PosterID, got.MatchedName, got.MatchedNameIsCurrent, cur, got.Score, got.MatchKind,
			want.id, want.matched, want.isCurrent, want.current, want.score, want.kind)
	}
}

func checkCandidatesPLU(t *testing.T, got []core.PosterLookupCandidate, want []wantPLU) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%d candidates %v; want %d %v", len(got), candIDsPLU(got), len(want), idsOfWantPLU(want))
	}
	for i := range want {
		checkCandidatePLU(t, i, got[i], want[i])
	}
}

func lookupReqPLU(name string, exact bool, k int) core.PosterLookupRequest {
	return core.PosterLookupRequest{Name: strPtrPR(name), Exact: boolPtrPR(exact), K: intPtrPR(k)}
}

// lookupPLU runs one PosterLookupStateDir call and checks the page
// invariants every page keeps.
func lookupPLU(t *testing.T, stateDir string, req core.PosterLookupRequest) *core.PosterLookupPage {
	t.Helper()
	page, err := core.PosterLookupStateDir(context.Background(), stateDir, req)
	if err != nil {
		t.Fatalf("PosterLookupStateDir: %v", err)
	}
	checkPageInvariantsPLU(t, page)
	return page
}

// checkPageInvariantsPLU asserts the SR-8.6 page shape: results,
// has_more and more_beyond_budget on every page and nothing else but
// the cursor, present iff has_more; more_beyond_budget only on a
// terminal page; each candidate with exactly the SR-8.6 keys.
func checkPageInvariantsPLU(t *testing.T, page *core.PosterLookupPage) {
	t.Helper()
	keys := jsonObjectPR(t, page)
	_, hasCursor := keys["cursor"]
	want := []string{"has_more", "more_beyond_budget", "results"}
	if hasCursor {
		want = []string{"cursor", "has_more", "more_beyond_budget", "results"}
	}
	if got := slices.Sorted(maps.Keys(keys)); !slices.Equal(got, want) {
		t.Errorf("page keys = %v; want exactly %v (no pick, selected, total or request_id)", got, want)
	}
	if string(keys["results"]) == "null" {
		t.Errorf("page results is null; want a list")
	}
	if hasCursor != page.HasMore {
		t.Errorf("cursor present = %v with has_more = %v; want present iff has_more", hasCursor, page.HasMore)
	}
	if page.MoreBeyondBudget && page.HasMore {
		t.Errorf("more_beyond_budget on a page with has_more; want it only on a terminal page")
	}
	candKeys := []string{"current_name", "match_kind", "matched_name", "matched_name_is_current", "poster_id", "score"}
	var results []map[string]json.RawMessage
	if err := json.Unmarshal(keys["results"], &results); err != nil {
		t.Fatalf("results = %s: %v", keys["results"], err)
	}
	for i, r := range results {
		if got := slices.Sorted(maps.Keys(r)); !slices.Equal(got, candKeys) {
			t.Errorf("candidate %d keys = %v; want exactly %v", i, got, candKeys)
		}
	}
}

// continuePLU follows pages' last cursor to the end of the chain and
// returns pages with every later page appended.
func continuePLU(t *testing.T, stateDir string, pages []*core.PosterLookupPage) []*core.PosterLookupPage {
	t.Helper()
	for pages[len(pages)-1].NextCursor != nil {
		if len(pages) == maxChainPagesPR {
			t.Fatalf("chain longer than %d pages", maxChainPagesPR)
		}
		pages = append(pages, lookupPLU(t, stateDir, core.PosterLookupRequest{Cursor: *pages[len(pages)-1].NextCursor}))
	}
	return pages
}

// chainPLU walks a whole chain from a fresh request.
func chainPLU(t *testing.T, stateDir string, req core.PosterLookupRequest) []*core.PosterLookupPage {
	t.Helper()
	return continuePLU(t, stateDir, []*core.PosterLookupPage{lookupPLU(t, stateDir, req)})
}

func candidatesPLU(pages []*core.PosterLookupPage) []core.PosterLookupCandidate {
	var out []core.PosterLookupCandidate
	for _, p := range pages {
		out = append(out, p.Results...)
	}
	return out
}

func candIDsPLU(cs []core.PosterLookupCandidate) []string {
	out := make([]string, len(cs))
	for i, c := range cs {
		out[i] = c.PosterID
	}
	return out
}

func pageSizesPLU(pages []*core.PosterLookupPage) []int {
	out := make([]int, len(pages))
	for i, p := range pages {
		out[i] = len(p.Results)
	}
	return out
}

// checkChainFlagsPLU asserts has_more on every page but the last, and
// the terminal page's more_beyond_budget.
func checkChainFlagsPLU(t *testing.T, pages []*core.PosterLookupPage, wantMBB bool) {
	t.Helper()
	for i, p := range pages[:len(pages)-1] {
		if !p.HasMore || p.MoreBeyondBudget {
			t.Errorf("page %d: has_more = %v, more_beyond_budget = %v; want true, false", i+1, p.HasMore, p.MoreBeyondBudget)
		}
	}
	if last := pages[len(pages)-1]; last.HasMore || last.MoreBeyondBudget != wantMBB {
		t.Errorf("terminal page: has_more = %v, more_beyond_budget = %v; want false, %v", last.HasMore, last.MoreBeyondBudget, wantMBB)
	}
}

// renamePLU reports native under name in a poster record, one clock
// second after the last observation, and runs one cycle.
func renamePLU(t *testing.T, h *testkit.Handle, native, name string) {
	t.Helper()
	h.JSONL.Clock.Advance(time.Second)
	h.JSONL.Append(t, testkit.JSONLRecord{Kind: jsonl.KindPoster, ID: native, Name: name})
	cyclePR(t, h.JSONL)
}

// TestPosterLookup_CandidateShape: every candidate carries exactly the
// SR-8.6 keys (checked on every page by lookupPLU), and current_name is
// JSON null for the author-only poster (no current name) and a
// non-empty string for every poster that has one. The page holds no
// pick.
func TestPosterLookup_CandidateShape(t *testing.T) {
	dir := testkit.PrepareNameLookupState(t, testkit.NameLookupMainSet).StateDir
	page := lookupPLU(t, dir, core.PosterLookupRequest{Name: strPtrPR(testkit.NameLookupQueryAuthorOnly)})
	if len(page.Results) == 0 {
		t.Fatalf("no results; want the author-only poster first")
	}
	checkCandidatePLU(t, 0, page.Results[0], wantPLU{
		id: testkit.NameLookupAuthorOnlyID, matched: testkit.NameLookupAuthorOnlyName, score: 1.00, kind: kindExactPLU,
	})
	ladder := lookupPLU(t, dir, core.PosterLookupRequest{Name: strPtrPR(testkit.NameLookupQueryLadder)})
	for _, p := range []*core.PosterLookupPage{page, ladder} {
		var results []map[string]json.RawMessage
		if err := json.Unmarshal(jsonObjectPR(t, p)["results"], &results); err != nil {
			t.Fatal(err)
		}
		for i, r := range results {
			var id, name string
			if err := json.Unmarshal(r["poster_id"], &id); err != nil {
				t.Fatalf("candidate %d poster_id = %s: %v", i, r["poster_id"], err)
			}
			raw := string(r["current_name"])
			if id == testkit.NameLookupAuthorOnlyID {
				if raw != "null" {
					t.Errorf("candidate %d (%s): current_name = %s; want null (no current name)", i, id, raw)
				}
				continue
			}
			if err := json.Unmarshal(r["current_name"], &name); err != nil || name == "" {
				t.Errorf("candidate %d (%s): current_name = %s; want a non-empty string", i, id, raw)
			}
		}
	}
}

// TestPosterLookup_RanksPersistedNames: the operation, over a store
// loaded through the connector, returns the matrix's hand-derived ranked
// list. Where the matrix ranked one poster in isolation (subset), that
// poster's candidate must appear as derived; otherwise the whole list
// must match.
func TestPosterLookup_RanksPersistedNames(t *testing.T) {
	cases := []struct {
		name   string
		set    testkit.NameLookupSet
		query  string
		subset bool
		want   []wantPLU
	}{
		{"kind ladder over the main set", testkit.NameLookupMainSet, testkit.NameLookupQueryLadder, false, ladderPLU()},
		{
			"past name accrued through a rename: matched, not current, current name reported",
			testkit.NameLookupMainSet, testkit.NameLookupQueryPastName, true,
			[]wantPLU{{
				id: testkit.NameLookupRenamedID, matched: testkit.NameLookupRenamedPastName,
				current: testkit.NameLookupRenamedCurrentName, score: 0.95, kind: kindPrefixPLU,
			}},
		},
		{
			"mycc set: the MK name through phonetic, nothing else",
			testkit.NameLookupMyccSet, testkit.NameLookupQueryMycc, false,
			[]wantPLU{currentPLU(testkit.NameLookupMyccTargetID, testkit.NameLookupMyccTargetName, 0.60, kindPhoneticPLU)},
		},
		{
			"twin set: both MK names, ordered by ID against name order",
			testkit.NameLookupTwinSet, testkit.NameLookupQueryMycc, false,
			[]wantPLU{
				currentPLU(testkit.NameLookupMyccTargetID, testkit.NameLookupMyccTargetName, 0.60, kindPhoneticPLU),
				currentPLU(testkit.NameLookupMyccTwinID, testkit.NameLookupMyccTwinName, 0.60, kindPhoneticPLU),
			},
		},
		{
			"twin set: the demo substring query",
			testkit.NameLookupTwinSet, testkit.NameLookupQueryDemo, false,
			[]wantPLU{currentPLU(testkit.NameLookupDemoID, testkit.NameLookupDemoName, 0.80+0.05*3/9, kindSubstrPLU)},
		},
	}
	states := map[string]string{}
	for _, tc := range cases {
		if _, ok := states[tc.set.Name]; !ok {
			states[tc.set.Name] = testkit.PrepareNameLookupState(t, tc.set).StateDir
		}
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := lookupPLU(t, states[tc.set.Name], lookupReqPLU(tc.query, false, wantMaxKPR)).Results
			if !tc.subset {
				checkCandidatesPLU(t, got, tc.want)
				return
			}
			for _, w := range tc.want {
				i := slices.IndexFunc(got, func(c core.PosterLookupCandidate) bool { return c.PosterID == w.id })
				if i < 0 {
					t.Errorf("results %v lack %s", candIDsPLU(got), w.id)
					continue
				}
				checkCandidatePLU(t, i, got[i], w)
			}
		})
	}
}

// TestPosterLookup_RejectsInvalidRequests: every request below fails
// validation before the store is opened (the state directory does not
// exist). A name empty after normalization, however it got there, is
// the one fixed error; a missing name, the k and max_total bounds and a
// continuation carrying fresh parameters are distinct validation errors.
func TestPosterLookup_RejectsInvalidRequests(t *testing.T) {
	cursor, err := core.EncodePosterLookupCursor(&core.PosterLookupCursor{
		Query: testkit.NameLookupQueryLadder, K: 1, MaxTotal: wantDefaultMaxTotalPR,
		Delivered: 1, AfterScore: 1, AfterID: testkit.NameLookupLadderExactID,
	})
	if err != nil {
		t.Fatalf("EncodePosterLookupCursor: %v", err)
	}
	name := strPtrPR(testkit.NameLookupQueryLadder)

	cases := []struct {
		name string
		req  core.PosterLookupRequest
		// wantEmpty: the fixed empty-name error. Otherwise wantParam
		// names the parameter, or wantOffenders the continuation's.
		wantEmpty     bool
		wantParam     core.PosterParam
		wantOffenders []core.PosterParam
	}{
		{name: "empty name", req: core.PosterLookupRequest{Name: strPtrPR(testkit.NameLookupEmptyQueryBlank)}, wantEmpty: true},
		{name: "whitespace-only name", req: core.PosterLookupRequest{Name: strPtrPR(testkit.NameLookupEmptyQueryWhitespace)}, wantEmpty: true},
		{name: "@-only name", req: core.PosterLookupRequest{Name: strPtrPR(testkit.NameLookupEmptyQueryAt)}, wantEmpty: true},
		{name: "@ amid whitespace", req: core.PosterLookupRequest{Name: strPtrPR(testkit.NameLookupEmptyQueryAtSpaced)}, wantEmpty: true},
		{name: "a lone accent mark", req: core.PosterLookupRequest{Name: strPtrPR(testkit.NameLookupEmptyQueryMark)}, wantEmpty: true},
		{name: "whitespace-only name in exact mode", req: core.PosterLookupRequest{Name: strPtrPR(testkit.NameLookupEmptyQueryWhitespace), Exact: boolPtrPR(true)}, wantEmpty: true},
		{name: "name missing", req: core.PosterLookupRequest{}, wantParam: core.PosterParamName},
		{name: "name missing, other parameters given", req: core.PosterLookupRequest{Exact: boolPtrPR(true), K: intPtrPR(1)}, wantParam: core.PosterParamName},
		{name: "k zero", req: core.PosterLookupRequest{Name: name, K: intPtrPR(0)}, wantParam: core.PosterParamK},
		{name: "k negative", req: core.PosterLookupRequest{Name: name, K: intPtrPR(-1)}, wantParam: core.PosterParamK},
		{name: "k above the maximum", req: core.PosterLookupRequest{Name: name, K: intPtrPR(wantMaxKPR + 1)}, wantParam: core.PosterParamK},
		{name: "max_total zero", req: core.PosterLookupRequest{Name: name, MaxTotal: intPtrPR(0)}, wantParam: core.PosterParamMaxTotal},
		{name: "max_total negative", req: core.PosterLookupRequest{Name: name, MaxTotal: intPtrPR(-1)}, wantParam: core.PosterParamMaxTotal},
		{
			name: "continuation with a name", req: core.PosterLookupRequest{Cursor: cursor, Name: name},
			wantOffenders: []core.PosterParam{core.PosterParamName},
		},
		{
			name: "continuation with an empty name: present all the same", req: core.PosterLookupRequest{Cursor: cursor, Name: strPtrPR(testkit.NameLookupEmptyQueryBlank)},
			wantOffenders: []core.PosterParam{core.PosterParamName},
		},
		{
			name: "continuation with exact false: present all the same", req: core.PosterLookupRequest{Cursor: cursor, Exact: boolPtrPR(false)},
			wantOffenders: []core.PosterParam{core.PosterParamExact},
		},
		{
			name: "continuation with every fresh parameter: all named, canonical order",
			req:  core.PosterLookupRequest{Cursor: cursor, MaxTotal: intPtrPR(1), K: intPtrPR(1), Exact: boolPtrPR(true), Name: name},
			wantOffenders: []core.PosterParam{
				core.PosterParamName, core.PosterParamExact, core.PosterParamK, core.PosterParamMaxTotal,
			},
		},
	}
	var emptyText string
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := core.PosterLookupStateDir(context.Background(), absentStateDirPR(t), tc.req)
			if !errors.Is(err, core.ErrPosterValidation) {
				t.Fatalf("err = %v; want ErrPosterValidation", err)
			}
			if got := errors.Is(err, core.ErrPosterLookupNameEmpty); got != tc.wantEmpty {
				t.Errorf("err = %v; ErrPosterLookupNameEmpty = %v, want %v", err, got, tc.wantEmpty)
			}
			switch {
			case tc.wantOffenders != nil:
				var ce *core.PosterCursorConflictError
				if !errors.As(err, &ce) || !slices.Equal(ce.Offenders, tc.wantOffenders) {
					t.Errorf("err = %v; want *PosterCursorConflictError naming %v", err, tc.wantOffenders)
				}
			case tc.wantEmpty:
				var ve *core.PosterValidationError
				if !errors.As(err, &ve) || ve.Param != core.PosterParamName {
					t.Errorf("err = %v; want *PosterValidationError on %q", err, core.PosterParamName)
				}
				// The one fixed error: the same text whatever the input.
				if emptyText == "" {
					emptyText = err.Error()
				} else if err.Error() != emptyText {
					t.Errorf("err text %q differs from %q; want one fixed error", err, emptyText)
				}
			default:
				var ve *core.PosterValidationError
				if !errors.As(err, &ve) || ve.Param != tc.wantParam {
					t.Errorf("err = %v; want *PosterValidationError on %q", err, tc.wantParam)
				}
			}
		})
	}

	// A continuation whose name normalizes to nothing was never issued
	// by a page: a malformed cursor, not the fresh empty-name error.
	t.Run("continuation whose name normalizes to nothing", func(t *testing.T) {
		forged, err := core.EncodePosterLookupCursor(&core.PosterLookupCursor{
			Query: testkit.NameLookupEmptyQueryAt, K: 1, MaxTotal: wantDefaultMaxTotalPR,
			Delivered: 1, AfterScore: 1, AfterID: testkit.NameLookupLadderExactID,
		})
		if err != nil {
			t.Fatalf("EncodePosterLookupCursor: %v", err)
		}
		_, err = core.PosterLookupStateDir(context.Background(), absentStateDirPR(t), core.PosterLookupRequest{Cursor: forged})
		var ce *core.CursorError
		if !errors.As(err, &ce) || ce.Kind != core.CursorErrMalformed || errors.Is(err, core.ErrPosterLookupNameEmpty) {
			t.Errorf("err = %v; want a malformed *CursorError, not the empty-name error", err)
		}
	})
}

// TestPosterLookup_ExactMode: exact mode returns only posters with an
// accrued name equal to the query after normalization, each at score 1
// and kind exact. Every row also names posters the default mode finds
// for the same query but exact mode must not (prefix-only and other
// non-exact matches).
func TestPosterLookup_ExactMode(t *testing.T) {
	dir := testkit.PrepareNameLookupState(t, testkit.NameLookupMainSet).StateDir
	exactLadder := []wantPLU{currentPLU(testkit.NameLookupLadderExactID, testkit.NameLookupLadderExactName, 1, kindExactPLU)}
	cases := []struct {
		name        string
		query       string
		want        []wantPLU
		defaultOnly []string // found by the default mode, absent here
	}{
		{"plain name; the prefix-only name absent", testkit.NameLookupQueryLadder, exactLadder, []string{testkit.NameLookupLadderPrefixID, testkit.NameLookupLadderSubstringID}},
		{"case variant", testkit.NameLookupQueryCase, exactLadder, []string{testkit.NameLookupLadderPrefixID}},
		{"leading-@ variant", testkit.NameLookupQueryAt, exactLadder, []string{testkit.NameLookupLadderPrefixID}},
		{
			"accent variant; no current name", testkit.NameLookupQueryAccent,
			[]wantPLU{{id: testkit.NameLookupAuthorOnlyID, matched: testkit.NameLookupAuthorOnlyName, score: 1, kind: kindExactPLU}},
			nil,
		},
		{
			"past name accrued through a rename", testkit.NameLookupQueryExactPastName,
			[]wantPLU{{
				id: testkit.NameLookupRenamedID, matched: testkit.NameLookupRenamedPastName,
				current: testkit.NameLookupRenamedCurrentName, score: 1, kind: kindExactPLU,
			}},
			nil,
		},
		{
			"shared exact name: ordered by ID bytewise", testkit.NameLookupQueryShared,
			[]wantPLU{
				currentPLU(testkit.NameLookupSharedUpperID, testkit.NameLookupSharedName, 1, kindExactPLU),
				currentPLU(testkit.NameLookupSharedLowerID, testkit.NameLookupSharedName, 1, kindExactPLU),
			},
			nil,
		},
		{"a whole-name prefix only: nothing", testkit.NameLookupQueryPrefixWhole, nil, []string{testkit.NameLookupLadderNgramID}},
		{"a past name's token only: nothing", testkit.NameLookupQueryPastName, nil, []string{testkit.NameLookupRenamedID}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := lookupPLU(t, dir, lookupReqPLU(tc.query, true, wantMaxKPR)).Results
			checkCandidatesPLU(t, got, tc.want)
			for _, c := range got {
				if c.Score != 1 || c.MatchKind != kindExactPLU {
					t.Errorf("%s: score %v kind %s; want 1 exact in exact mode", c.PosterID, c.Score, c.MatchKind)
				}
			}
			def := candIDsPLU(lookupPLU(t, dir, lookupReqPLU(tc.query, false, wantMaxKPR)).Results)
			for _, id := range tc.defaultOnly {
				if !slices.Contains(def, id) {
					t.Errorf("fixture: the default mode does not find %s (results %v); its absence in exact mode proves nothing", id, def)
				}
			}
		})
	}
}

// TestPosterLookup_Defaults: with no k and no max_total the whole
// ranked list is one final page, and a chain's frozen budget is the
// default max_total.
func TestPosterLookup_Defaults(t *testing.T) {
	dir := testkit.PrepareNameLookupState(t, testkit.NameLookupMainSet).StateDir
	ladder := ladderPLU()
	if len(ladder) >= wantDefaultKPR {
		t.Fatalf("fixture: the ladder has %d candidates; this check needs fewer than the default k %d", len(ladder), wantDefaultKPR)
	}
	page := lookupPLU(t, dir, core.PosterLookupRequest{Name: strPtrPR(testkit.NameLookupQueryLadder)})
	checkCandidatesPLU(t, page.Results, ladder)
	if page.HasMore || page.MoreBeyondBudget || page.NextCursor != nil {
		t.Errorf("has_more = %v, more_beyond_budget = %v, cursor = %v; want a final page", page.HasMore, page.MoreBeyondBudget, page.NextCursor != nil)
	}

	page = lookupPLU(t, dir, core.PosterLookupRequest{Name: strPtrPR(testkit.NameLookupQueryLadder), K: intPtrPR(1)})
	if page.NextCursor == nil {
		t.Fatalf("k=1 page 1 has no cursor")
	}
	cur, err := core.DecodePosterLookupCursor(*page.NextCursor)
	if err != nil {
		t.Fatalf("DecodePosterLookupCursor: %v", err)
	}
	if cur.MaxTotal != wantDefaultMaxTotalPR || cur.K != 1 || cur.Exact || cur.Delivered != 1 {
		t.Errorf("cursor = %+v; want max_total %d (the default), k 1, exact false, delivered 1", cur, wantDefaultMaxTotalPR)
	}
}

// TestPosterLookup_DefaultPageSizeAndBudget: no k and no max_total give
// pages of 25 and a chain cut at 100 by the budget, over the crowd
// (more posters than the budget, each an exact match of the
// shared-name query, so the list is in ID order).
func TestPosterLookup_DefaultPageSizeAndBudget(t *testing.T) {
	if testkit.NameLookupCrowdCount <= wantDefaultMaxTotalPR {
		t.Fatalf("crowd has %d posters; the defaults need more than %d", testkit.NameLookupCrowdCount, wantDefaultMaxTotalPR)
	}
	dir, _ := testkit.LoadPosterPagingSources(t, map[string][]testkit.JSONLRecord{
		testkit.NameLookupInstance: testkit.NameLookupCrowdRecords,
	})
	pages := chainPLU(t, dir, core.PosterLookupRequest{Name: strPtrPR(testkit.NameLookupQueryShared)})
	wantSizes := []int{wantDefaultKPR, wantDefaultKPR, wantDefaultKPR, wantDefaultKPR}
	if got := pageSizesPLU(pages); !slices.Equal(got, wantSizes) {
		t.Fatalf("page sizes = %v; want %v (k %d, max_total %d)", got, wantSizes, wantDefaultKPR, wantDefaultMaxTotalPR)
	}
	got := candidatesPLU(pages)
	if ids, want := candIDsPLU(got), testkit.NameLookupCrowdIDs[:wantDefaultMaxTotalPR]; !slices.Equal(ids, want) {
		t.Errorf("IDs = %v; want the first %d crowd IDs in order", ids, wantDefaultMaxTotalPR)
	}
	for i, c := range got {
		checkCandidatePLU(t, i, c, currentPLU(c.PosterID, testkit.NameLookupSharedName, 1.00, kindExactPLU))
	}
	checkChainFlagsPLU(t, pages, true)
}

// TestPosterLookup_PagingAndBudget walks the ladder query's eight
// candidates (all scores distinct) at the boundary values of k and
// max_total: page sizes, the ranked order, has_more on every non-final
// page, and more_beyond_budget only on a terminal page the budget cut.
func TestPosterLookup_PagingAndBudget(t *testing.T) {
	dir := testkit.PrepareNameLookupState(t, testkit.NameLookupMainSet).StateDir
	ladder := ladderPLU()
	all := len(ladder)
	cases := []struct {
		name      string
		k         int
		maxTotal  *int
		wantSizes []int
		wantMBB   bool
	}{
		{"k at the maximum: one final page", wantMaxKPR, nil, []int{all}, false},
		{"k equal to the candidates: no empty extra page", all, nil, []int{all}, false},
		{"k 3, no budget cut", 3, nil, []int{3, 3, all - 6}, false},
		{"budget equal to the candidates is not a cut", 3, intPtrPR(all), []int{3, 3, all - 6}, false},
		{"budget one below the candidates cuts a short last page", 3, intPtrPR(all - 1), []int{3, 3, all - 7}, true},
		{"budget on a page boundary", 3, intPtrPR(6), []int{3, 3}, true},
		{"budget below k on page 1", 5, intPtrPR(2), []int{2}, true},
		{"budget of one", 5, intPtrPR(1), []int{1}, true},
		{"max_total at the max signed 64-bit int", 3, intPtrPR(math.MaxInt64), []int{3, 3, all - 6}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := lookupReqPLU(testkit.NameLookupQueryLadder, false, tc.k)
			req.MaxTotal = tc.maxTotal
			pages := chainPLU(t, dir, req)
			if got := pageSizesPLU(pages); !slices.Equal(got, tc.wantSizes) {
				t.Fatalf("page sizes = %v; want %v", got, tc.wantSizes)
			}
			got := candidatesPLU(pages)
			checkCandidatesPLU(t, got, ladder[:len(got)])
			checkChainFlagsPLU(t, pages, tc.wantMBB)
		})
	}
}

// TestPosterLookup_ChainsAcrossEqualScores: at every small k a chain
// delivers every candidate exactly once, in the order of the one-page
// list, though page boundaries fall inside groups of equal scores (the
// keyset's poster-ID tie-break). The whole-name prefix query's list
// holds a group of four equal scores and one of two; the shared-name
// query is a pair of exact 1.00; the float-tie query's two posters
// differ in exact score but report the same float64, so the keyset
// resumes inside that pair by poster ID, as the list orders it.
func TestPosterLookup_ChainsAcrossEqualScores(t *testing.T) {
	mainDir := testkit.PrepareNameLookupState(t, testkit.NameLookupMainSet).StateDir
	floatTieDir := testkit.PrepareNameLookupState(t, testkit.NameLookupFloatTieSet).StateDir
	for _, tc := range []struct{ dir, query string }{
		{mainDir, testkit.NameLookupQueryPrefixWhole},
		{mainDir, testkit.NameLookupQueryShared},
		{floatTieDir, testkit.NameLookupQueryFloatTie},
	} {
		dir, query := tc.dir, tc.query
		want := lookupPLU(t, dir, lookupReqPLU(query, false, wantMaxKPR)).Results
		for k := 1; k < len(want); k++ {
			// The k values whose page boundaries split a group of equal
			// scores; every query must have at least k=1.
			split := false
			for b := k; b < len(want); b += k {
				split = split || want[b-1].Score == want[b].Score
			}
			if !split {
				continue
			}
			t.Run(query+"/k="+strconv.Itoa(k), func(t *testing.T) {
				pages := chainPLU(t, dir, lookupReqPLU(query, false, k))
				got := candidatesPLU(pages)
				if !slices.Equal(candIDsPLU(got), candIDsPLU(want)) {
					t.Fatalf("chain IDs = %v; want %v, each once", candIDsPLU(got), candIDsPLU(want))
				}
				if g, w := mustJSONPR(t, got), mustJSONPR(t, want); g != w {
					t.Errorf("chain candidates = %s; want the one-page list %s", g, w)
				}
				checkChainFlagsPLU(t, pages, false)
			})
		}
	}
}

// TestPosterLookup_ExactChain: an exact chain stays exact on every
// page. Two renames give a second poster the ladder query's exact name
// and turn the first one's exact name into a past name behind a current
// name the query only prefixes. Exact mode returns both posters at 1.00
// (ordered by ID), each matched on its exact name, never the
// prefix-matching current one, while the default mode returns more: a
// continuation that dropped exact mode would add non-exact candidates.
func TestPosterLookup_ExactChain(t *testing.T) {
	h := testkit.LoadNameLookupSet(t, testkit.NameLookupMainSet)
	renamePLU(t, h, testkit.NameLookupLadderTypo1Native, testkit.NameLookupLadderExactName)
	renamePLU(t, h, testkit.NameLookupLadderExactNative, testkit.NameLookupLadderPrefixName)
	want := []wantPLU{
		currentPLU(testkit.NameLookupLadderTypo1ID, testkit.NameLookupLadderExactName, 1, kindExactPLU),
		{
			id: testkit.NameLookupLadderExactID, matched: testkit.NameLookupLadderExactName,
			current: testkit.NameLookupLadderPrefixName, score: 1, kind: kindExactPLU,
		},
	}
	if def := lookupPLU(t, h.StateDir, lookupReqPLU(testkit.NameLookupQueryLadder, false, wantMaxKPR)).Results; len(def) <= len(want) {
		t.Fatalf("fixture: the default mode returns %v; it must return more than exact mode", candIDsPLU(def))
	}
	pages := chainPLU(t, h.StateDir, lookupReqPLU(testkit.NameLookupQueryLadder, true, 1))
	if got := pageSizesPLU(pages); !slices.Equal(got, []int{1, 1}) {
		t.Fatalf("page sizes = %v; want [1 1]", got)
	}
	checkCandidatesPLU(t, candidatesPLU(pages), want)
	checkChainFlagsPLU(t, pages, false)
}

// TestPosterLookup_NamesChangeMidChain interrupts a k=2 ladder chain
// after page 1, renames one ladder poster with one cycle, and resumes.
// Each page re-ranks current data, so the changed poster may be skipped
// or repeated (SR-8.6); the chain still ends without error, and every
// unchanged poster is delivered exactly once, in ladder order.
func TestPosterLookup_NamesChangeMidChain(t *testing.T) {
	ladder := idsOfWantPLU(ladderPLU())
	cases := []struct {
		name           string
		native, id     string
		newName        string
		wantNewMatched string
	}{
		{"an undelivered poster rises above the cursor", testkit.NameLookupLadderNgramNative, testkit.NameLookupLadderNgramID, testkit.NameLookupLadderExactName, testkit.NameLookupLadderExactName},
		{"an undelivered poster moves within the rest", testkit.NameLookupLadderAlternateNative, testkit.NameLookupLadderAlternateID, testkit.NameLookupLadderSubstringName, testkit.NameLookupLadderSubstringName},
		{"a delivered poster gains a better name", testkit.NameLookupLadderPrefixNative, testkit.NameLookupLadderPrefixID, testkit.NameLookupLadderExactName, testkit.NameLookupLadderExactName},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := testkit.LoadNameLookupSet(t, testkit.NameLookupMainSet)
			first := lookupPLU(t, h.StateDir, lookupReqPLU(testkit.NameLookupQueryLadder, false, 2))
			if first.NextCursor == nil {
				t.Fatalf("page 1 has no cursor")
			}
			renamePLU(t, h, tc.native, tc.newName)

			pages := continuePLU(t, h.StateDir, []*core.PosterLookupPage{first})
			var unchanged []string
			for _, id := range candIDsPLU(candidatesPLU(pages)) {
				if id != tc.id {
					unchanged = append(unchanged, id)
				}
			}
			wantUnchanged := slices.DeleteFunc(slices.Clone(ladder), func(id string) bool { return id == tc.id })
			if !slices.Equal(unchanged, wantUnchanged) {
				t.Errorf("unchanged posters delivered = %v; want %v, each once", unchanged, wantUnchanged)
			}

			// The rename took effect: a fresh lookup matches the new name.
			fresh := lookupPLU(t, h.StateDir, lookupReqPLU(testkit.NameLookupQueryLadder, false, wantMaxKPR)).Results
			i := slices.IndexFunc(fresh, func(c core.PosterLookupCandidate) bool { return c.PosterID == tc.id })
			if i < 0 || fresh[i].MatchedName != tc.wantNewMatched {
				t.Errorf("fresh lookup after the rename: %s at %d; want matched name %q", tc.id, i, tc.wantNewMatched)
			}
		})
	}
}

// TestPosterLookup_RepeatedRunsAreByteIdentical: the same chain, run
// twice over the same data, gives byte-identical pages, cursors
// included.
func TestPosterLookup_RepeatedRunsAreByteIdentical(t *testing.T) {
	dir := testkit.PrepareNameLookupState(t, testkit.NameLookupMainSet).StateDir
	reqs := []struct {
		name string
		req  core.PosterLookupRequest
	}{
		{"default mode across equal scores", lookupReqPLU(testkit.NameLookupQueryPrefixWhole, false, 2)},
		{"exact mode", lookupReqPLU(testkit.NameLookupQueryShared, true, 1)},
		{"defaults", core.PosterLookupRequest{Name: strPtrPR(testkit.NameLookupQueryLadder)}},
	}
	for _, tc := range reqs {
		t.Run(tc.name, func(t *testing.T) {
			first := mustJSONPR(t, chainPLU(t, dir, tc.req))
			for run := 2; run <= 3; run++ {
				if got := mustJSONPR(t, chainPLU(t, dir, tc.req)); got != first {
					t.Fatalf("run %d = %s; want byte-identical to run 1 %s", run, got, first)
				}
			}
		})
	}
}
