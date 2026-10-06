package main

// Scope: the `recall poster list|get` CLI binding (SR-8.1, SR-8.3–SR-8.5),
// driven in-process through Execute against state directories loaded
// with the testkit poster-paging fixture (in-process JSONL cycles of the
// `work` and `home` instances):
//
//   - flag mapping and defaults: `--bot` absent, `--bot` and
//     `--bot=false`; `--source`; `--include-gone` default true and
//     `=false`; `--k` and `--max-total` and their defaults;
//   - continuation: `--cursor` with any fresh flag is rejected naming
//     every offender in CLI spelling, one or several; `--json` and
//     `--state-dir` stay accepted beside it; a chain walked by cursor
//     alone delivers the whole list; a `recall query` cursor is rejected
//     with the re-issue guidance;
//   - rendering: `--json` is the core's struct verbatim; the list table
//     shows the same posters as `--json` and ends in the pagination
//     trailer; the trailer lines are pinned byte-exactly for both
//     `recall query`'s renderer and the poster list renderer; get's
//     table shows the name history;
//   - get: an unknown ID and a malformed ID exit non-zero;
//   - open records: list and get are served from a state directory whose
//     connectors.yaml is missing over instance data or invalid, states
//     in which `recall query` refuses.
//
// Not here: rejection classes (rejection_classify_test.go), filter and
// paging semantics (internal/core/poster_read_test.go,
// internal/store/posters_list_test.go), the cursor codec
// (internal/core/cursor_test.go), and cross-surface parity, cursor
// binding across surfaces, availability and the no-query-log check
// (test/acceptance). The MCP tools are internal/mcp's.
//
// Every test uses isolateConnectorCLI: the state directories carry
// connector instance data, so nothing may reach a live chunker.

import (
	"bytes"
	"context"
	"encoding/json"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest/jsonl"
	"github.com/gabemahoney/recall/testkit"
)

// The pagination trailer lines every paged table prints (SR-5.4), as
// `recall query` printed them before the trailer was shared with
// `recall poster list`.
const (
	trailerMorePrefixPS = "\n--- more results available; resume with --cursor "
	trailerBudgetPS     = "\n--- delivery budget (max-total) reached; more matching results exist — raise --max-total to retrieve them\n"
	trailerDonePS       = "\n--- (no more results)\n"
)

// tableCellSepPS splits a tabwriter row into cells: the writer pads
// with at least two spaces, and no fixture name holds two in a row.
var tableCellSepPS = regexp.MustCompile(` {2,}`)

// cyclePS runs one more cycle of j, failing t on an instance error or
// abort.
func cyclePS(t *testing.T, j *testkit.JSONLHarness) {
	t.Helper()
	if rep := j.Cycle(t); rep.InstanceError != nil || rep.Aborted {
		t.Fatalf("instance %q cycle: error %v, aborted %v", j.InstanceName, rep.InstanceError, rep.Aborted)
	}
}

// loadPosterBasePS loads the base poster-paging fixture, both instances,
// and returns the state directory and the work instance's harness.
func loadPosterBasePS(t *testing.T) (string, *testkit.JSONLHarness) {
	t.Helper()
	dir, hs := testkit.LoadPosterPagingSources(t, map[string][]testkit.JSONLRecord{
		testkit.PosterPagingInstanceWork: testkit.PosterPagingWorkRecords,
		testkit.PosterPagingInstanceHome: testkit.PosterPagingHomeRecords,
	})
	return dir, hs[testkit.PosterPagingInstanceWork].JSONL
}

// runPosterOKPS runs `recall --state-dir <dir> <args...>`, requiring exit
// 0 and empty stderr, and returns stdout.
func runPosterOKPS(t *testing.T, stateDir string, args ...string) string {
	t.Helper()
	code, stdout, stderr := run(t, append([]string{"--state-dir", stateDir}, args...)...)
	if code != 0 || stderr != "" {
		t.Fatalf("recall %v: exit %d, stderr %q; want exit 0 and empty stderr", args, code, stderr)
	}
	return stdout
}

// runPosterFailPS runs `recall --state-dir <dir> <args...>`, requiring
// exit 1 and empty stdout, and returns stderr.
func runPosterFailPS(t *testing.T, stateDir string, args ...string) string {
	t.Helper()
	code, stdout, stderr := run(t, append([]string{"--state-dir", stateDir}, args...)...)
	if code != 1 || stdout != "" {
		t.Fatalf("recall %v: exit %d, stdout %q; want exit 1 and empty stdout (stderr %q)", args, code, stdout, stderr)
	}
	return stderr
}

// decodePosterPagePS decodes `recall poster list --json` stdout.
func decodePosterPagePS(t *testing.T, stdout string) core.PosterPage {
	t.Helper()
	var page core.PosterPage
	if err := json.Unmarshal([]byte(stdout), &page); err != nil {
		t.Fatalf("poster list --json: %v (%q)", err, stdout)
	}
	return page
}

func posterPageIDsPS(page core.PosterPage) []string {
	ids := make([]string, len(page.Results))
	for i, r := range page.Results {
		ids[i] = r.ID
	}
	return ids
}

// expectedIDsPS returns the base fixture's poster IDs, bytewise, that
// keep holds for.
func expectedIDsPS(keep func(testkit.PosterPagingPoster) bool) []string {
	var ids []string
	for _, p := range testkit.PosterPagingExpected {
		if keep(p) {
			ids = append(ids, p.ID)
		}
	}
	return ids
}

// cursorPS returns the page's cursor, or "" when it has none.
func cursorPS(page core.PosterPage) string {
	if page.NextCursor == nil {
		return ""
	}
	return *page.NextCursor
}

// wantTrailerPS is the trailer a page's table must end in.
func wantTrailerPS(hasMore bool, cursor *string, moreBeyondBudget bool) string {
	switch {
	case hasMore && cursor != nil:
		return trailerMorePrefixPS + *cursor + "\n"
	case moreBeyondBudget:
		return trailerBudgetPS
	default:
		return trailerDonePS
	}
}

// TestPosterCLI_ListFlagsMapToRequest pins each list flag's mapping and
// presence semantics: an absent flag is no filter or the default, and an
// explicit value (including --bot=false) is the filter it names.
func TestPosterCLI_ListFlagsMapToRequest(t *testing.T) {
	isolateConnectorCLI(t)
	stateDir, _ := loadPosterBasePS(t)

	isBot := func(v bool) func(testkit.PosterPagingPoster) bool {
		return func(p testkit.PosterPagingPoster) bool { return p.IsBot != nil && *p.IsBot == v }
	}
	all := testkit.PosterPagingAllIDs
	tests := []struct {
		name             string
		args             []string
		want             []string
		hasMore          bool
		moreBeyondBudget bool
	}{
		{name: "no_flags_lists_every_poster", want: all},
		{name: "bot_bare_keeps_bots", args: []string{"--bot"}, want: expectedIDsPS(isBot(true))},
		{name: "bot_true_keeps_bots", args: []string{"--bot=true"}, want: expectedIDsPS(isBot(true))},
		{name: "bot_false_keeps_non_bots", args: []string{"--bot=false"}, want: expectedIDsPS(isBot(false))},
		{name: "source_keeps_one_instance", args: []string{"--source", testkit.PosterPagingInstanceHome}, want: testkit.PosterPagingHomeIDs},
		{name: "include_gone_explicit_true_lists_every_poster", args: []string{"--include-gone"}, want: all},
		{
			name: "include_gone_false_drops_gone",
			args: []string{"--include-gone=false"},
			want: expectedIDsPS(func(p testkit.PosterPagingPoster) bool { return p.Gone == nil || !*p.Gone }),
		},
		{
			name: "combined_filters",
			args: []string{"--bot", "--source", testkit.PosterPagingCombinedSource, "--include-gone=false"},
			want: testkit.PosterPagingCombinedIDs,
		},
		{name: "k_is_page_size", args: []string{"--k", "4"}, want: all[:4], hasMore: true},
		{name: "max_total_is_budget", args: []string{"--max-total", "3"}, want: all[:3], moreBeyondBudget: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			args := append([]string{"poster", "list", "--json"}, tc.args...)
			page := decodePosterPagePS(t, runPosterOKPS(t, stateDir, args...))
			if got := posterPageIDsPS(page); !slices.Equal(got, tc.want) {
				t.Fatalf("IDs:\n got %v\nwant %v", got, tc.want)
			}
			if page.HasMore != tc.hasMore || page.MoreBeyondBudget != tc.moreBeyondBudget {
				t.Fatalf("has_more %v, more_beyond_budget %v; want %v, %v",
					page.HasMore, page.MoreBeyondBudget, tc.hasMore, tc.moreBeyondBudget)
			}
		})
	}
}

// TestPosterCLI_ListKAndMaxTotalDefaults pins that an absent --k and
// --max-total take the core defaults, over the bulk set (more posters
// than the default budget).
func TestPosterCLI_ListKAndMaxTotalDefaults(t *testing.T) {
	isolateConnectorCLI(t)
	stateDir, _ := testkit.LoadPosterPagingSources(t, map[string][]testkit.JSONLRecord{
		testkit.PosterPagingInstanceWork: testkit.PosterPagingBulkRecords,
	})

	page := decodePosterPagePS(t, runPosterOKPS(t, stateDir, "poster", "list", "--json"))
	if got, want := posterPageIDsPS(page), testkit.PosterPagingBulkIDs[:core.DefaultK]; !slices.Equal(got, want) || !page.HasMore {
		t.Fatalf("no --k: %d results (has_more %v); want the first %d bulk IDs and has_more", len(got), page.HasMore, core.DefaultK)
	}

	page = decodePosterPagePS(t, runPosterOKPS(t, stateDir, "poster", "list", "--json", "--k", "1000"))
	if got, want := posterPageIDsPS(page), testkit.PosterPagingBulkIDs[:core.DefaultMaxTotal]; !slices.Equal(got, want) || !page.MoreBeyondBudget || page.HasMore {
		t.Fatalf("no --max-total: %d results (has_more %v, more_beyond_budget %v); want the first %d bulk IDs, budget reached",
			len(got), page.HasMore, page.MoreBeyondBudget, core.DefaultMaxTotal)
	}
}

// TestPosterCLI_CursorRejectsFreshFlags pins that a continuation names
// every fresh flag set beside --cursor, in CLI spelling and the fixed
// parameter order, whatever the argv order and even at a flag's default
// value, while --json and --state-dir are never offenders.
func TestPosterCLI_CursorRejectsFreshFlags(t *testing.T) {
	isolateConnectorCLI(t)
	stateDir, _ := loadPosterBasePS(t)
	cursor := cursorPS(decodePosterPagePS(t, runPosterOKPS(t, stateDir, "poster", "list", "--json", "--k", "4")))
	if cursor == "" {
		t.Fatal("setup: page 1 at --k 4 carries no cursor")
	}

	tests := []struct {
		name      string
		fresh     []string
		offenders string
	}{
		{name: "bot_bare", fresh: []string{"--bot"}, offenders: "--bot"},
		{name: "bot_false", fresh: []string{"--bot=false"}, offenders: "--bot"},
		{name: "source", fresh: []string{"--source", testkit.PosterPagingInstanceHome}, offenders: "--source"},
		{name: "include_gone_at_default", fresh: []string{"--include-gone=true"}, offenders: "--include-gone"},
		{name: "k_at_default", fresh: []string{"--k", "25"}, offenders: "--k"},
		{name: "max_total_at_default", fresh: []string{"--max-total", "100"}, offenders: "--max-total"},
		{name: "several_in_reverse_argv_order", fresh: []string{"--max-total", "5", "--k", "2", "--bot"}, offenders: "--bot, --k, --max-total"},
		{
			name:      "all_five",
			fresh:     []string{"--include-gone=false", "--source", testkit.PosterPagingInstanceWork, "--k", "2", "--max-total", "5", "--bot"},
			offenders: "--bot, --source, --include-gone, --k, --max-total",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			args := append([]string{"poster", "list", "--json", "--cursor", cursor}, tc.fresh...)
			stderr := runPosterFailPS(t, stateDir, args...)
			if !strings.HasPrefix(stderr, "recall: --cursor ") {
				t.Errorf("stderr %q: want a --cursor exclusivity rejection", stderr)
			}
			if want := "; remove: " + tc.offenders + "\n"; !strings.HasSuffix(stderr, want) {
				t.Errorf("stderr %q: want offenders %q", stderr, tc.offenders)
			}
		})
	}
}

// TestPosterCLI_CursorChainWalk pins that a continuation carrying only
// --cursor (beside --json and the global --state-dir) resumes the chain
// with the page-1 filters and page size: the walk delivers the filtered
// list in order, across several pages.
func TestPosterCLI_CursorChainWalk(t *testing.T) {
	isolateConnectorCLI(t)
	stateDir, _ := loadPosterBasePS(t)

	const k = 2
	args := []string{"poster", "list", "--json", "--k", "2", "--source", testkit.PosterPagingInstanceWork}
	var got []string
	pages := 0
	for {
		page := decodePosterPagePS(t, runPosterOKPS(t, stateDir, args...))
		pages++
		if len(page.Results) > k {
			t.Fatalf("page %d holds %d results; want at most --k %d", pages, len(page.Results), k)
		}
		got = append(got, posterPageIDsPS(page)...)
		next := cursorPS(page)
		if next == "" {
			break
		}
		if pages > len(testkit.PosterPagingAllIDs) {
			t.Fatalf("chain did not end after %d pages", pages)
		}
		args = []string{"poster", "list", "--cursor", next, "--json"}
	}
	if !slices.Equal(got, testkit.PosterPagingWorkIDs) {
		t.Fatalf("walked IDs:\n got %v\nwant %v", got, testkit.PosterPagingWorkIDs)
	}
	if pages < 3 {
		t.Fatalf("walk took %d pages; want several", pages)
	}
}

// TestPosterCLI_QueryCursorRejected pins that a cursor issued by `recall
// query` is refused by `recall poster list` under the flag name with
// the codec's re-issue guidance.
func TestPosterCLI_QueryCursorRejected(t *testing.T) {
	isolateConnectorCLI(t)
	stateDir, _ := loadPosterBasePS(t)
	tok, err := core.EncodeCursor(&core.CursorPayload{Query: core.NormalizedQuery{K: 1, MaxTotal: 2}, Delivered: 1})
	if err != nil {
		t.Fatalf("encode query cursor: %v", err)
	}

	stderr := runPosterFailPS(t, stateDir, "poster", "list", "--cursor", tok)
	if !strings.HasPrefix(stderr, "recall: --cursor: ") || !strings.Contains(stderr, "different operation") || !strings.Contains(stderr, "re-issue") {
		t.Fatalf("stderr %q: want the --cursor wrong-operation rejection with re-issue guidance", stderr)
	}
}

// TestPosterCLI_JSONIsCoreStructVerbatim pins that --json writes the
// core's result itself, indented as `recall query --json` is: the bytes
// equal the core result encoded with the same settings.
func TestPosterCLI_JSONIsCoreStructVerbatim(t *testing.T) {
	isolateConnectorCLI(t)
	stateDir, _ := loadPosterBasePS(t)
	ctx := context.Background()

	tests := []struct {
		name string
		args []string
		core func() (any, error)
	}{
		{
			name: "list_unfiltered",
			args: []string{"poster", "list", "--json"},
			core: func() (any, error) { return core.PosterListStateDir(ctx, stateDir, core.PosterListRequest{}) },
		},
		{
			name: "list_page_with_cursor",
			args: []string{"poster", "list", "--json", "--k", "3", "--bot=false"},
			core: func() (any, error) {
				k, bot := 3, false
				return core.PosterListStateDir(ctx, stateDir, core.PosterListRequest{K: &k, Bot: &bot})
			},
		},
		{
			name: "get_multi_name_history",
			args: []string{"poster", "get", testkit.PosterPagingWorkMultiID, "--json"},
			core: func() (any, error) { return core.PosterGetStateDir(ctx, stateDir, testkit.PosterPagingWorkMultiID) },
		},
		{
			name: "get_no_name_unknown_flags",
			args: []string{"poster", "get", "--json", testkit.PosterPagingWorkMentionOnlyID},
			core: func() (any, error) {
				return core.PosterGetStateDir(ctx, stateDir, testkit.PosterPagingWorkMentionOnlyID)
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			v, err := tc.core()
			if err != nil {
				t.Fatalf("core read: %v", err)
			}
			want, err := json.MarshalIndent(v, "", "  ")
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}
			if got := runPosterOKPS(t, stateDir, tc.args...); got != string(want)+"\n" {
				t.Fatalf("stdout:\n%s\nwant:\n%s", got, want)
			}
		})
	}
}

// TestPaginationTrailer_QueryAndPosterListPrintTheSameLines pins the
// trailer bytes byte-exactly on both paged tables, for each terminal
// state: `recall query`'s renderer (unchanged by the trailer's
// extraction, its request-id footer still last) and the poster list
// renderer print the same lines.
func TestPaginationTrailer_QueryAndPosterListPrintTheSameLines(t *testing.T) {
	cursor := "resume-token"
	requestID := "req-0001"
	tests := []struct {
		name             string
		hasMore          bool
		cursor           *string
		moreBeyondBudget bool
		want             string
	}{
		{name: "more_results", hasMore: true, cursor: &cursor, want: trailerMorePrefixPS + cursor + "\n"},
		{name: "budget_reached", moreBeyondBudget: true, want: trailerBudgetPS},
		{name: "done", want: trailerDonePS},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var q bytes.Buffer
			if err := renderTable(&q, &core.Page{
				Results: nil, HasMore: tc.hasMore, NextCursor: tc.cursor, MoreBeyondBudget: tc.moreBeyondBudget, RequestID: &requestID,
			}, false); err != nil {
				t.Fatalf("renderTable: %v", err)
			}
			wantQuery := tc.want + "\n--- request_id: " + requestID + "\n"
			if got := q.String(); !strings.HasSuffix(got, wantQuery) || strings.Count(got, "\n--- ") != 2 {
				t.Errorf("query table:\n%q\nwant it to end in exactly\n%q", got, wantQuery)
			}

			var p bytes.Buffer
			if err := renderPosterListTable(&p, &core.PosterPage{
				Results: []core.PosterRecord{}, HasMore: tc.hasMore, NextCursor: tc.cursor, MoreBeyondBudget: tc.moreBeyondBudget,
			}); err != nil {
				t.Fatalf("renderPosterListTable: %v", err)
			}
			if got := p.String(); !strings.HasSuffix(got, tc.want) || strings.Count(got, "\n--- ") != 1 {
				t.Errorf("poster list table:\n%q\nwant it to end in exactly\n%q", got, tc.want)
			}
		})
	}
}

// TestPosterCLI_ListTableMatchesJSON pins that the list table shows the
// same posters, in the same order and with the same name and flag
// values, as --json for the same invocation, and ends in the trailer
// for that page — a continuation included.
func TestPosterCLI_ListTableMatchesJSON(t *testing.T) {
	isolateConnectorCLI(t)
	stateDir, _ := loadPosterBasePS(t)
	page1 := decodePosterPagePS(t, runPosterOKPS(t, stateDir, "poster", "list", "--json", "--k", "4"))

	tests := []struct {
		name string
		args []string
	}{
		{name: "final_page", args: []string{"poster", "list"}},
		{name: "page_with_more", args: []string{"poster", "list", "--k", "4"}},
		{name: "budget_reached", args: []string{"poster", "list", "--max-total", "3"}},
		{name: "continuation", args: []string{"poster", "list", "--cursor", cursorPS(page1)}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			page := decodePosterPagePS(t, runPosterOKPS(t, stateDir, append(tc.args, "--json")...))
			table := runPosterOKPS(t, stateDir, tc.args...)

			trailer := wantTrailerPS(page.HasMore, page.NextCursor, page.MoreBeyondBudget)
			body, ok := strings.CutSuffix(table, trailer)
			if !ok {
				t.Fatalf("table:\n%s\nwant it to end in the trailer %q", table, trailer)
			}
			lines := strings.Split(strings.TrimSuffix(body, "\n"), "\n")
			if got := tableCellSepPS.Split(lines[0], -1); !slices.Equal(got, []string{"ID", "CURRENT NAME", "BOT", "GONE"}) {
				t.Fatalf("header cells %q", got)
			}
			rows := lines[1:]
			if len(rows) != len(page.Results) {
				t.Fatalf("table has %d rows, --json %d results:\n%s", len(rows), len(page.Results), table)
			}
			for i, r := range page.Results {
				want := []string{r.ID, nameCellPS(r.CurrentName), triStatePS(r.IsBot), triStatePS(r.Gone)}
				if got := tableCellSepPS.Split(strings.TrimRight(rows[i], " "), -1); !slices.Equal(got, want) {
					t.Errorf("row %d cells %q; want %q", i, got, want)
				}
			}
		})
	}
}

// nameCellPS and triStatePS restate the table's cell contract: "-" for
// no current name; true, false or unknown for a flag.
func nameCellPS(name *string) string {
	if name == nil {
		return "-"
	}
	return *name
}

func triStatePS(b *bool) string {
	switch {
	case b == nil:
		return "unknown"
	case *b:
		return "true"
	default:
		return "false"
	}
}

// TestPosterCLI_GetTableShowsRecordAndNameHistory pins get's table: the
// record's fields, then every known name in --json order with its RFC
// 3339 UTC first- and last-seen times and the current marker, or the
// no-names line. The work bot's name is reported again an hour later,
// so its first- and last-seen times differ.
func TestPosterCLI_GetTableShowsRecordAndNameHistory(t *testing.T) {
	isolateConnectorCLI(t)
	stateDir, work := loadPosterBasePS(t)
	work.Clock.Advance(time.Hour)
	work.Append(t, testkit.JSONLRecord{Kind: jsonl.KindPoster, ID: testkit.PosterPagingWorkBotNative, Name: testkit.PosterPagingWorkBotName})
	cyclePS(t, work)

	for _, id := range []string{testkit.PosterPagingWorkMultiID, testkit.PosterPagingWorkBotID, testkit.PosterPagingWorkMentionOnlyID} {
		t.Run(id, func(t *testing.T) {
			var rec core.PosterRecord
			if err := json.Unmarshal([]byte(runPosterOKPS(t, stateDir, "poster", "get", id, "--json")), &rec); err != nil {
				t.Fatalf("get --json: %v", err)
			}
			if id == testkit.PosterPagingWorkBotID && (len(rec.Names) != 1 || !rec.Names[0].LastSeen.After(rec.Names[0].FirstSeen)) {
				t.Fatalf("setup: work bot names %+v; want one name last seen after first seen", rec.Names)
			}
			table := runPosterOKPS(t, stateDir, "poster", "get", id)

			fields, history, ok := strings.Cut(table, "\n\n")
			if !ok {
				t.Fatalf("table has no blank line between fields and name history:\n%s", table)
			}
			wantFields := [][]string{
				{"ID", rec.ID},
				{"CURRENT NAME", nameCellPS(rec.CurrentName)},
				{"BOT", triStatePS(rec.IsBot)},
				{"GONE", triStatePS(rec.Gone)},
				{"SOURCE IDENTITIES", strings.Join(rec.SourceIdentities, ", ")},
			}
			fieldLines := strings.Split(fields, "\n")
			if len(fieldLines) != len(wantFields) {
				t.Fatalf("field lines %q; want %d", fieldLines, len(wantFields))
			}
			for i, want := range wantFields {
				got := tableCellSepPS.Split(strings.TrimRight(fieldLines[i], " "), -1)
				if want[1] == "" {
					want = want[:1]
				}
				if !slices.Equal(got, want) {
					t.Errorf("field line %d cells %q; want %q", i, got, want)
				}
			}

			if len(rec.Names) == 0 {
				if history != "(no names observed)\n" {
					t.Fatalf("name history %q; want the no-names line", history)
				}
				return
			}
			histLines := strings.Split(strings.TrimSuffix(history, "\n"), "\n")
			if got := tableCellSepPS.Split(histLines[0], -1); !slices.Equal(got, []string{"NAME", "FIRST SEEN", "LAST SEEN", "CURRENT"}) {
				t.Fatalf("history header cells %q", got)
			}
			if len(histLines)-1 != len(rec.Names) {
				t.Fatalf("history has %d rows, --json %d names:\n%s", len(histLines)-1, len(rec.Names), history)
			}
			for i, n := range rec.Names {
				current := "no"
				if n.Current {
					current = "yes"
				}
				want := []string{n.Name, n.FirstSeen.UTC().Format(time.RFC3339), n.LastSeen.UTC().Format(time.RFC3339), current}
				if got := tableCellSepPS.Split(strings.TrimRight(histLines[i+1], " "), -1); !slices.Equal(got, want) {
					t.Errorf("history row %d cells %q; want %q", i, got, want)
				}
			}
		})
	}
}

// TestPosterCLI_GetRejectsUnknownAndMalformedIDs pins get's non-zero
// exits: an unknown well-formed ID reports not found naming the ID; a
// malformed ID is rejected under the positional's name.
func TestPosterCLI_GetRejectsUnknownAndMalformedIDs(t *testing.T) {
	isolateConnectorCLI(t)
	stateDir, _ := loadPosterBasePS(t)

	tests := []struct {
		name string
		id   string
		want []string
	}{
		{name: "unknown", id: testkit.PosterPagingAbsentID, want: []string{"poster not found", testkit.PosterPagingAbsentID}},
		{name: "malformed", id: "no-separator", want: []string{"<poster-id>: malformed poster ID", "no-separator"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			for _, extra := range [][]string{nil, {"--json"}} {
				stderr := runPosterFailPS(t, stateDir, append([]string{"poster", "get", tc.id}, extra...)...)
				for _, w := range tc.want {
					if !strings.Contains(stderr, w) {
						t.Errorf("args %v: stderr %q lacks %q", extra, stderr, w)
					}
				}
			}
		})
	}
}

// TestPosterCLI_ServedWithoutValidConnectorsConfig pins that poster
// records are served whenever the database is readable (SR-8.3): with
// connectors.yaml missing over instance data, invalid, or omitting an
// instance that holds data, `recall query` refuses (proving the state)
// while `recall poster list` and `recall poster get` return the core's
// result.
func TestPosterCLI_ServedWithoutValidConnectorsConfig(t *testing.T) {
	isolateConnectorCLI(t)

	tests := []struct {
		name    string
		fixture *testkit.ConnectorsFixture
	}{
		{name: "missing_over_instance_data"},
		{name: "malformed_duration", fixture: ptrPS(testkit.ConnectorsInvalidMalformedDuration())},
		{name: "unknown_key", fixture: ptrPS(testkit.ConnectorsInvalidUnknownKey())},
		{name: "unparsable", fixture: ptrPS(testkit.ConnectorsInvalidUnparsable())},
		{name: "instance_omitted_over_data", fixture: ptrPS(testkit.ConnectorsRenamed(testkit.ConnectorsPlantSourcePath))},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			stateDir, _ := loadPosterBasePS(t)
			if tc.fixture != nil {
				tc.fixture.Write(t, stateDir)
			}
			runPosterFailPS(t, stateDir, "query")

			ctx := context.Background()
			page, err := core.PosterListStateDir(ctx, stateDir, core.PosterListRequest{})
			if err != nil {
				t.Fatalf("core list: %v", err)
			}
			rec, err := core.PosterGetStateDir(ctx, stateDir, testkit.PosterPagingWorkMultiID)
			if err != nil {
				t.Fatalf("core get: %v", err)
			}
			for _, c := range []struct {
				args []string
				want any
			}{
				{args: []string{"poster", "list", "--json"}, want: page},
				{args: []string{"poster", "get", testkit.PosterPagingWorkMultiID, "--json"}, want: rec},
			} {
				want, err := json.MarshalIndent(c.want, "", "  ")
				if err != nil {
					t.Fatalf("marshal: %v", err)
				}
				if got := runPosterOKPS(t, stateDir, c.args...); got != string(want)+"\n" {
					t.Errorf("%v stdout:\n%s\nwant:\n%s", c.args, got, want)
				}
			}
		})
	}
}

func ptrPS[T any](v T) *T { return &v }
