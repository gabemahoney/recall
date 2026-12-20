package main

// Scope: the `recall poster list|get|lookup|conversations` and `recall
// conversation members` CLI bindings, driven
// in-process through Execute against state
// directories loaded with the testkit poster-paging fixture (in-process
// JSONL cycles of the `work` and `home` instances) or, for lookup, the
// testkit name-lookup fixture:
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
//     in which `recall query` refuses;
//   - `recall poster lookup <name>`, over the testkit
//     name-lookup fixture's main set: the positional and each flag map
//     to the core request (--exact defaults false; --k, --max-total and
//     --cursor) and --json is the core's page verbatim; a second
//     positional, a missing name and an empty-after-normalization name
//     are rejected in CLI spelling; a continuation naming the name,
//     --exact, --k or --max-total is rejected naming every offender,
//     while --json and --state-dir stay accepted; cursor-only chains
//     deliver the ranked list, the budget-cut list and the exact-mode
//     list; the table shows every candidate's ID, matched name, current
//     marker, current name, two-decimal score and kind, then the shared
//     pagination trailer.
//   - `recall poster conversations <poster-id>` and `recall conversation
//     members <conversation-ref>`, over the JSONL main fixture
//     in a disabled-mode connector deployment (every caller sees
//     everything, so no declaration is needed, and every read writes the
//     disabled-mode warning on stderr): each table shows the same entries
//     as --json, in order (reference, current name, kind, first and last
//     seen; poster ID, current name, bot and gone flags), and ends in
//     the shared pagination trailer, a continuation and a budget-cut
//     page included; the trailer test covers both renderers; a
//     continuation naming the positional, --k or --max-total is rejected
//     naming every offender in CLI spelling.
//
// Not here: rejection classes (rejection_classify_test.go), filter and
// paging semantics (internal/core/poster_read_test.go,
// internal/store/posters_list_test.go), lookup value semantics (scores,
// kinds, ranking, mid-chain changes: internal/namematch and
// internal/core), the cursor codec (internal/core/cursor_test.go), and
// cross-surface parity, cursor binding across surfaces, availability
// and the no-query-log check (test/acceptance). The MCP tools are
// internal/mcp's. Membership visibility and refusals are the matrix's
// (test/acceptance/visibility_matrix_test.go), membership value
// semantics internal/core's, and the membership commands' secrets-file
// reads cmd/recall/secrets_readers_test.go's.
//
// Every test uses isolateConnectorCLI: the state directories carry
// connector instance data, so nothing may reach a live chunker.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest/jsonl"
	"github.com/gabemahoney/recall/testkit"
)

// The pagination trailer lines every paged table prints, as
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
// the codec's re-issue guidance, the parameter named once: the flag
// replaces the codec's own "cursor: " word.
func TestPosterCLI_QueryCursorRejected(t *testing.T) {
	isolateConnectorCLI(t)
	stateDir, _ := loadPosterBasePS(t)
	tok, err := core.EncodeCursor(&core.CursorPayload{Query: core.NormalizedQuery{K: 1, MaxTotal: 2}, Delivered: 1})
	if err != nil {
		t.Fatalf("encode query cursor: %v", err)
	}

	stderr := runPosterFailPS(t, stateDir, "poster", "list", "--cursor", tok)
	_, derr := core.DecodePosterListCursor(tok)
	if !errors.Is(derr, core.ErrCursorOperation) {
		t.Fatalf("premise: the codec did not reject the cursor as a different operation's: %v", derr)
	}
	reason, ok := strings.CutPrefix(derr.Error(), "cursor: ")
	if !ok {
		t.Fatalf("codec message %q lacks the %q prefix", derr.Error(), "cursor: ")
	}
	if want := "recall: --cursor: " + reason + "\n"; stderr != want {
		t.Fatalf("stderr %q; want %q", stderr, want)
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

// TestPaginationTrailer_QueryAndPosterTablesPrintTheSameLines pins the
// trailer bytes byte-exactly on every paged table, for each terminal
// state: `recall query`'s renderer (unchanged by the trailer's
// extraction, its request-id footer still last), the poster list,
// poster lookup, poster conversations and conversation members renderers
// print the same lines.
func TestPaginationTrailer_QueryAndPosterTablesPrintTheSameLines(t *testing.T) {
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

			var l bytes.Buffer
			if err := renderPosterLookupTable(&l, &core.PosterLookupPage{
				Results: []core.PosterLookupCandidate{}, HasMore: tc.hasMore, NextCursor: tc.cursor, MoreBeyondBudget: tc.moreBeyondBudget,
			}); err != nil {
				t.Fatalf("renderPosterLookupTable: %v", err)
			}
			if got := l.String(); !strings.HasSuffix(got, tc.want) || strings.Count(got, "\n--- ") != 1 {
				t.Errorf("poster lookup table:\n%q\nwant it to end in exactly\n%q", got, tc.want)
			}

			var c bytes.Buffer
			if err := renderPosterConversationsTable(&c, &core.PosterConversationsPage{
				Results: []core.PosterConversation{}, HasMore: tc.hasMore, NextCursor: tc.cursor, MoreBeyondBudget: tc.moreBeyondBudget,
			}); err != nil {
				t.Fatalf("renderPosterConversationsTable: %v", err)
			}
			if got := c.String(); !strings.HasSuffix(got, tc.want) || strings.Count(got, "\n--- ") != 1 {
				t.Errorf("poster conversations table:\n%q\nwant it to end in exactly\n%q", got, tc.want)
			}

			var m bytes.Buffer
			if err := renderConversationMembersTable(&m, &core.ConversationMembersPage{
				Results: []core.ConversationMember{}, HasMore: tc.hasMore, NextCursor: tc.cursor, MoreBeyondBudget: tc.moreBeyondBudget,
			}); err != nil {
				t.Fatalf("renderConversationMembersTable: %v", err)
			}
			if got := m.String(); !strings.HasSuffix(got, tc.want) || strings.Count(got, "\n--- ") != 1 {
				t.Errorf("conversation members table:\n%q\nwant it to end in exactly\n%q", got, tc.want)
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
// records are served whenever the database is readable: with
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

// Read-only fallback preserves the complete writable records and diagnostics,
// including the public poster reads' tolerance of invalid visibility config.
func TestPosterCLI_ReadOnlyWAL(t *testing.T) {
	testkit.SkipIfRoot(t)
	for _, tc := range []struct {
		name              string
		args              []string
		lookup            bool
		invalidVisibility bool
	}{
		{name: "list", args: []string{"poster", "list"}},
		{name: "get", args: []string{"poster", "get", testkit.JSONLPosterID(testkit.JSONLHuman)}},
		{name: "lookup", args: []string{"poster", "lookup", testkit.NameLookupLadderExactName, "--exact"}, lookup: true},
		{name: "poster_conversations", args: []string{"poster", "conversations", testkit.JSONLPosterID(testkit.JSONLHuman)}},
		{name: "conversation_members", args: []string{"conversation", "members", testkit.JSONLConversationRef(testkit.JSONLChannelOne)}},
		{name: "public_get_invalid_visibility", args: []string{"poster", "get", testkit.JSONLPosterID(testkit.JSONLHuman)}, invalidVisibility: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isolateConnectorCLI(t)
			var h *testkit.Handle
			if tc.lookup {
				h = testkit.LoadNameLookupSet(t, testkit.NameLookupMainSet)
			} else {
				h = testkit.Load(t, testkit.Options{JSONL: &testkit.JSONLOptions{}})
			}
			testkit.ConnectorsSingleDisabled(h.JSONL.Path).Write(t, h.StateDir)
			testkit.VisibilityDisabled().Write(t, h.StateDir)
			if _, err := h.Store.SetEnforcementLatch(t.Context()); err != nil {
				t.Fatal(err)
			}
			wantDiag := testkit.PosterDisabledModeWarning + "\n"
			if tc.invalidVisibility {
				testkit.VisibilityInvalidUnknownKey().Write(t, h.StateDir)
				wantDiag = ""
			}
			args := append([]string{"--state-dir", h.StateDir}, tc.args...)
			args = append(args, "--json")
			var want string
			testkit.PrepareReadOnlyWAL(t, h, false, func() {
				code, out, diag := run(t, args...)
				if code != 0 || diag != wantDiag {
					t.Fatalf("writable baseline: exit=%d stderr=%q; want exit=0 stderr=%q", code, diag, wantDiag)
				}
				want = out
				if tc.args[1] == "get" {
					var rec core.PosterRecord
					if err := json.Unmarshal([]byte(out), &rec); err != nil || rec.ID != tc.args[2] {
						t.Fatalf("writable get: record=%+v err=%v", rec, err)
					}
				} else {
					var page struct{ Results []json.RawMessage }
					if err := json.Unmarshal([]byte(out), &page); err != nil || len(page.Results) == 0 {
						t.Fatalf("writable page must contain records: %q err=%v", out, err)
					}
					if tc.lookup && !slices.Equal(lookupIDsPS(decodeLookupPagePS(t, out)), []string{testkit.NameLookupLadderExactID}) {
						t.Fatalf("lookup did not find the fixture's exact name: %s", out)
					}
				}
			})
			before := testkit.SnapshotDir(t, h.StateDir)
			code, out, diag := run(t, args...)
			if code != 0 || out != want || diag != wantDiag {
				t.Errorf("read-only %s: exit=%d stdout=%q stderr=%q; want exit=0 stdout=%q stderr=%q", tc.name, code, out, diag, want, wantDiag)
			}
			if diff := before.Diff(testkit.SnapshotDir(t, h.StateDir)); len(diff) != 0 {
				t.Errorf("poster read changed read-only state: %v", diff)
			}
		})
	}
}

// ---------------------------------------------------------------------
// recall poster lookup
// ---------------------------------------------------------------------

// lookupQueryPS is the lookup tests' ranked query: the main set's kind
// ladder, several candidates of several kinds.
const lookupQueryPS = testkit.NameLookupQueryLadder

// lookupStatePS returns a state directory holding the name-lookup
// fixture's main set.
func lookupStatePS(t *testing.T) string {
	t.Helper()
	return testkit.PrepareNameLookupState(t, testkit.NameLookupMainSet).StateDir
}

// decodeLookupPagePS decodes `recall poster lookup --json` stdout.
func decodeLookupPagePS(t *testing.T, stdout string) core.PosterLookupPage {
	t.Helper()
	var page core.PosterLookupPage
	if err := json.Unmarshal([]byte(stdout), &page); err != nil {
		t.Fatalf("poster lookup --json: %v (%q)", err, stdout)
	}
	return page
}

func lookupIDsPS(page core.PosterLookupPage) []string {
	ids := make([]string, len(page.Results))
	for i, c := range page.Results {
		ids[i] = c.PosterID
	}
	return ids
}

// coreLookupPS runs the core lookup for req against stateDir.
func coreLookupPS(t *testing.T, stateDir string, req core.PosterLookupRequest) *core.PosterLookupPage {
	t.Helper()
	page, err := core.PosterLookupStateDir(context.Background(), stateDir, req)
	if err != nil {
		t.Fatalf("core lookup %+v: %v", req, err)
	}
	return page
}

// allLookupIDsPS returns the IDs of every candidate for name in one
// page: the complete ranked list.
func allLookupIDsPS(t *testing.T, stateDir, name string, exact bool) []string {
	t.Helper()
	page := coreLookupPS(t, stateDir, core.PosterLookupRequest{Name: &name, Exact: &exact, K: ptrPS(core.MaxK)})
	if page.HasMore || page.MoreBeyondBudget {
		t.Fatalf("setup: %q (exact %v) has more than %d candidates", name, exact, core.MaxK)
	}
	return lookupIDsPS(*page)
}

// TestPosterCLI_LookupMapsToCoreRequest pins that the positional and
// each flag map to the core request it names, presence included: the
// --json bytes equal the core page for that request encoded as `recall
// query --json` is, and each flag visibly shapes the page. An absent
// --exact is exact=false.
func TestPosterCLI_LookupMapsToCoreRequest(t *testing.T) {
	isolateConnectorCLI(t)
	stateDir := lookupStatePS(t)
	q := lookupQueryPS
	all := allLookupIDsPS(t, stateDir, q, false)
	if len(all) < 5 {
		t.Fatalf("setup: %q has %d candidates; want at least 5", q, len(all))
	}
	page1 := coreLookupPS(t, stateDir, core.PosterLookupRequest{Name: &q, K: ptrPS(3)})
	if page1.NextCursor == nil {
		t.Fatal("setup: core page 1 at k 3 carries no cursor")
	}
	pastName, authorOnly := testkit.NameLookupQueryPastName, testkit.NameLookupQueryAuthorOnly

	tests := []struct {
		name  string
		args  []string
		req   core.PosterLookupRequest
		check func(t *testing.T, page core.PosterLookupPage)
	}{
		{
			name: "name_only_is_ranked_whole_list",
			args: []string{q},
			req:  core.PosterLookupRequest{Name: &q},
			check: func(t *testing.T, page core.PosterLookupPage) {
				if got := lookupIDsPS(page); !slices.Equal(got, all) || page.HasMore || page.MoreBeyondBudget {
					t.Errorf("IDs %v (has_more %v, more_beyond_budget %v); want the whole ranked list %v", got, page.HasMore, page.MoreBeyondBudget, all)
				}
			},
		},
		{
			name: "exact_false_is_ranked_whole_list",
			args: []string{q, "--exact=false"},
			req:  core.PosterLookupRequest{Name: &q, Exact: ptrPS(false)},
			check: func(t *testing.T, page core.PosterLookupPage) {
				if got := lookupIDsPS(page); !slices.Equal(got, all) {
					t.Errorf("IDs %v; want the whole ranked list %v", got, all)
				}
			},
		},
		{
			name: "exact_keeps_exact_matches",
			args: []string{q, "--exact"},
			req:  core.PosterLookupRequest{Name: &q, Exact: ptrPS(true)},
			check: func(t *testing.T, page core.PosterLookupPage) {
				if got := lookupIDsPS(page); !slices.Equal(got, []string{testkit.NameLookupLadderExactID}) || page.Results[0].Score != 1 {
					t.Errorf("results %+v; want only the exact-name poster at score 1", page.Results)
				}
			},
		},
		{
			name: "k_is_page_size",
			args: []string{q, "--k", "3"},
			req:  core.PosterLookupRequest{Name: &q, K: ptrPS(3)},
			check: func(t *testing.T, page core.PosterLookupPage) {
				if got := lookupIDsPS(page); !slices.Equal(got, all[:3]) || !page.HasMore || page.NextCursor == nil {
					t.Errorf("IDs %v (has_more %v); want %v with a cursor", got, page.HasMore, all[:3])
				}
			},
		},
		{
			name: "max_total_is_budget",
			args: []string{q, "--max-total", "2"},
			req:  core.PosterLookupRequest{Name: &q, MaxTotal: ptrPS(2)},
			check: func(t *testing.T, page core.PosterLookupPage) {
				if got := lookupIDsPS(page); !slices.Equal(got, all[:2]) || page.HasMore || !page.MoreBeyondBudget || page.NextCursor != nil {
					t.Errorf("IDs %v (has_more %v, more_beyond_budget %v); want %v, budget reached, no cursor",
						got, page.HasMore, page.MoreBeyondBudget, all[:2])
				}
			},
		},
		{
			name: "cursor_resumes_chain",
			args: []string{"--cursor", *page1.NextCursor},
			req:  core.PosterLookupRequest{Cursor: *page1.NextCursor},
			check: func(t *testing.T, page core.PosterLookupPage) {
				if got := lookupIDsPS(page); !slices.Equal(got, all[3:min(6, len(all))]) {
					t.Errorf("IDs %v; want page 2 %v", got, all[3:min(6, len(all))])
				}
			},
		},
		{
			name: "past_name_match",
			args: []string{pastName},
			req:  core.PosterLookupRequest{Name: &pastName},
			check: func(t *testing.T, page core.PosterLookupPage) {
				if !slices.ContainsFunc(page.Results, func(c core.PosterLookupCandidate) bool {
					return !c.MatchedNameIsCurrent && c.CurrentName != nil
				}) {
					t.Errorf("results %+v; want a candidate matched under a past name", page.Results)
				}
			},
		},
		{
			name: "no_current_name_is_null",
			args: []string{authorOnly},
			req:  core.PosterLookupRequest{Name: &authorOnly},
			check: func(t *testing.T, page core.PosterLookupPage) {
				if !slices.ContainsFunc(page.Results, func(c core.PosterLookupCandidate) bool { return c.CurrentName == nil }) {
					t.Errorf("results %+v; want a candidate with no current name", page.Results)
				}
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			want, err := json.MarshalIndent(coreLookupPS(t, stateDir, tc.req), "", "  ")
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}
			got := runPosterOKPS(t, stateDir, append([]string{"poster", "lookup", "--json"}, tc.args...)...)
			if got != string(want)+"\n" {
				t.Fatalf("stdout:\n%s\nwant the core page verbatim:\n%s", got, want)
			}
			tc.check(t, decodeLookupPagePS(t, got))
		})
	}
}

// TestPosterCLI_LookupDefaults pins the defaults of the flags a fresh
// lookup may omit: the help's defaults are the core's, and a page-1
// cursor of a call naming only <name> and --k carries exact=false and
// the core's default delivery budget.
func TestPosterCLI_LookupDefaults(t *testing.T) {
	isolateConnectorCLI(t)
	stateDir := lookupStatePS(t)

	lookup, _, err := newRootCmd(nil, nil).Find([]string{"poster", "lookup"})
	if err != nil || lookup.Name() != "lookup" {
		t.Fatalf("find poster lookup: %v (%v)", lookup, err)
	}
	for flag, want := range map[string]string{
		"exact":     "false",
		"k":         strconv.Itoa(core.DefaultK),
		"max-total": strconv.Itoa(core.DefaultMaxTotal),
	} {
		if f := lookup.Flags().Lookup(flag); f == nil || f.DefValue != want {
			t.Errorf("--%s default: %+v; want %q", flag, f, want)
		}
	}

	page := decodeLookupPagePS(t, runPosterOKPS(t, stateDir, "poster", "lookup", lookupQueryPS, "--k", "1", "--json"))
	if page.NextCursor == nil {
		t.Fatal("page 1 at --k 1 carries no cursor")
	}
	cur, err := core.DecodePosterLookupCursor(*page.NextCursor)
	if err != nil {
		t.Fatalf("decode page-1 cursor: %v", err)
	}
	if cur.Query != lookupQueryPS || cur.Exact || cur.K != 1 || cur.MaxTotal != core.DefaultMaxTotal {
		t.Fatalf("page-1 cursor %+v; want query %q, exact false, k 1, max_total %d", cur, lookupQueryPS, core.DefaultMaxTotal)
	}
}

// TestPosterCLI_LookupInputRejections pins lookup's non-zero exits for
// bad input, each in CLI spelling with empty stdout: a second
// positional (cobra's arity error), a fresh call without <name>, a
// name empty after normalization, out-of-range --k and --max-total,
// and a cursor another operation issued.
func TestPosterCLI_LookupInputRejections(t *testing.T) {
	isolateConnectorCLI(t)
	stateDir := lookupStatePS(t)
	queryCursor, err := core.EncodeCursor(&core.CursorPayload{Query: core.NormalizedQuery{K: 1, MaxTotal: 2}, Delivered: 1})
	if err != nil {
		t.Fatalf("encode query cursor: %v", err)
	}

	const (
		nameRequired = "recall: <name>: required on a fresh lookup\n"
		nameEmpty    = "recall: <name>: must not be empty after normalization\n"
	)
	tests := []struct {
		name string
		args []string
		// want is the whole stderr; wantSub, when set, substrings it
		// must hold instead.
		want    string
		wantSub []string
	}{
		{name: "second_positional", args: []string{lookupQueryPS, testkit.NameLookupQueryDemo}, wantSub: []string{"accepts at most 1 arg(s), received 2"}},
		{name: "no_name", args: nil, want: nameRequired},
		{name: "no_name_with_fresh_flags", args: []string{"--exact", "--k", "3", "--max-total", "5"}, want: nameRequired},
		{name: "empty_name", args: []string{testkit.NameLookupEmptyQueryBlank}, want: nameEmpty},
		{name: "name_only_at_sign", args: []string{testkit.NameLookupEmptyQueryAt}, want: nameEmpty},
		{name: "name_only_whitespace_and_at_sign", args: []string{testkit.NameLookupEmptyQueryWhitespaceAt}, want: nameEmpty},
		{name: "k_zero", args: []string{lookupQueryPS, "--k", "0"}, want: "recall: --k: must be >= 1 (got 0)\n"},
		{
			name: "k_over_max",
			args: []string{lookupQueryPS, "--k", strconv.Itoa(core.MaxK + 1)},
			want: "recall: --k: must be <= " + strconv.Itoa(core.MaxK) + " (got " + strconv.Itoa(core.MaxK+1) + ")\n",
		},
		{name: "max_total_zero", args: []string{lookupQueryPS, "--max-total", "0"}, want: "recall: --max-total: must be >= 1 (got 0)\n"},
		{
			name:    "query_cursor",
			args:    []string{"--cursor", queryCursor},
			wantSub: []string{"recall: --cursor: ", "different operation", "re-issue"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			for _, extra := range [][]string{nil, {"--json"}} {
				stderr := runPosterFailPS(t, stateDir, append(append([]string{"poster", "lookup"}, tc.args...), extra...)...)
				if tc.wantSub == nil && stderr != tc.want {
					t.Errorf("args %v: stderr %q; want %q", extra, stderr, tc.want)
				}
				for _, w := range tc.wantSub {
					if !strings.Contains(stderr, w) {
						t.Errorf("args %v: stderr %q lacks %q", extra, stderr, w)
					}
				}
			}
		})
	}
}

// TestPosterCLI_LookupCursorRejectsFreshInputs pins that a lookup
// continuation names every fresh input given beside --cursor — <name>
// (even empty), --exact (even false), --k and --max-total (even at
// their defaults) — in CLI spelling and the fixed parameter order,
// whatever the argv order, while --json and --state-dir are never
// offenders.
func TestPosterCLI_LookupCursorRejectsFreshInputs(t *testing.T) {
	isolateConnectorCLI(t)
	stateDir := lookupStatePS(t)
	page1 := decodeLookupPagePS(t, runPosterOKPS(t, stateDir, "poster", "lookup", lookupQueryPS, "--json", "--k", "2"))
	if page1.NextCursor == nil {
		t.Fatal("setup: page 1 at --k 2 carries no cursor")
	}
	cursor := *page1.NextCursor

	tests := []struct {
		name      string
		fresh     []string
		offenders string
	}{
		{name: "name", fresh: []string{lookupQueryPS}, offenders: "<name>"},
		{name: "empty_name", fresh: []string{testkit.NameLookupEmptyQueryBlank}, offenders: "<name>"},
		{name: "exact_bare", fresh: []string{"--exact"}, offenders: "--exact"},
		{name: "exact_false", fresh: []string{"--exact=false"}, offenders: "--exact"},
		{name: "k_at_default", fresh: []string{"--k", strconv.Itoa(core.DefaultK)}, offenders: "--k"},
		{name: "max_total_at_default", fresh: []string{"--max-total", strconv.Itoa(core.DefaultMaxTotal)}, offenders: "--max-total"},
		{
			name:      "all_four_in_reverse_argv_order",
			fresh:     []string{"--max-total", "5", "--k", "2", "--exact", lookupQueryPS},
			offenders: "<name>, --exact, --k, --max-total",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			args := append([]string{"poster", "lookup", "--json", "--cursor", cursor, "--state-dir", stateDir}, tc.fresh...)
			stderr := runPosterFailPS(t, stateDir, args...)
			want := "recall: --cursor is exclusive with fresh-query parameters; remove: " + tc.offenders + "\n"
			if stderr != want {
				t.Errorf("stderr %q; want %q", stderr, want)
			}
		})
	}
}

// TestPosterCLI_LookupCursorChainWalk pins that a continuation carrying
// only --cursor (beside --json, and --state-dir given after the
// subcommand) resumes the chain with page 1's name, mode, page size and
// budget: the walk delivers the ranked list in order, stops at the
// budget, and keeps exact mode.
func TestPosterCLI_LookupCursorChainWalk(t *testing.T) {
	isolateConnectorCLI(t)
	stateDir := lookupStatePS(t)
	all := allLookupIDsPS(t, stateDir, lookupQueryPS, false)
	shared := testkit.NameLookupQueryShared
	sharedExact := allLookupIDsPS(t, stateDir, shared, true)
	if len(all) < 6 || len(sharedExact) < 2 {
		t.Fatalf("setup: %d ranked and %d exact candidates; want at least 6 and 2", len(all), len(sharedExact))
	}

	tests := []struct {
		name string
		// first is page 1's arguments after `poster lookup`.
		first            []string
		k                int
		want             []string
		moreBeyondBudget bool
		exact            bool
	}{
		{name: "ranked", first: []string{lookupQueryPS, "--k", "2"}, k: 2, want: all},
		{name: "budget_cut", first: []string{lookupQueryPS, "--k", "2", "--max-total", "5"}, k: 2, want: all[:5], moreBeyondBudget: true},
		{name: "exact_mode", first: []string{"--exact", shared, "--k", "1"}, k: 1, want: sharedExact, exact: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			args := append([]string{"--state-dir", stateDir, "poster", "lookup", "--json"}, tc.first...)
			var got []string
			pages := 0
			for {
				code, stdout, stderr := run(t, args...)
				if code != 0 || stderr != "" {
					t.Fatalf("page %d %v: exit %d, stderr %q", pages+1, args, code, stderr)
				}
				page := decodeLookupPagePS(t, stdout)
				pages++
				if len(page.Results) > tc.k {
					t.Fatalf("page %d holds %d results; want at most --k %d", pages, len(page.Results), tc.k)
				}
				for _, c := range page.Results {
					if tc.exact && c.Score != 1 {
						t.Errorf("page %d: exact-mode candidate %+v scores below 1", pages, c)
					}
				}
				got = append(got, lookupIDsPS(page)...)
				if page.NextCursor == nil {
					if page.HasMore || page.MoreBeyondBudget != tc.moreBeyondBudget {
						t.Fatalf("terminal page: has_more %v, more_beyond_budget %v; want false, %v", page.HasMore, page.MoreBeyondBudget, tc.moreBeyondBudget)
					}
					break
				}
				if pages > len(all) {
					t.Fatalf("chain did not end after %d pages", pages)
				}
				args = []string{"poster", "lookup", "--cursor", *page.NextCursor, "--json", "--state-dir", stateDir}
			}
			if !slices.Equal(got, tc.want) {
				t.Fatalf("walked IDs:\n got %v\nwant %v", got, tc.want)
			}
			if pages < 2 {
				t.Fatalf("walk took %d pages; want several", pages)
			}
		})
	}
}

// TestPosterCLI_LookupTableMatchesJSON pins lookup's table: the header,
// then one row per --json candidate in order — ID, matched name, yes or
// no for whether the matched name is current, the current name or "-",
// the score to two decimals and the kind — then the shared pagination
// trailer for that page, a continuation included.
func TestPosterCLI_LookupTableMatchesJSON(t *testing.T) {
	isolateConnectorCLI(t)
	stateDir := lookupStatePS(t)
	page1 := decodeLookupPagePS(t, runPosterOKPS(t, stateDir, "poster", "lookup", lookupQueryPS, "--json", "--k", "3"))
	if page1.NextCursor == nil {
		t.Fatal("setup: page 1 at --k 3 carries no cursor")
	}

	tests := []struct {
		name string
		args []string
	}{
		{name: "final_page", args: []string{lookupQueryPS}},
		{name: "page_with_more", args: []string{lookupQueryPS, "--k", "3"}},
		{name: "budget_reached", args: []string{lookupQueryPS, "--max-total", "2"}},
		{name: "continuation", args: []string{"--cursor", *page1.NextCursor}},
		{name: "past_name_match", args: []string{testkit.NameLookupQueryPastName}},
		{name: "no_current_name", args: []string{testkit.NameLookupQueryAuthorOnly}},
	}
	var sawCurrent, sawPast, sawNoCurrentName bool
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			args := append([]string{"poster", "lookup"}, tc.args...)
			page := decodeLookupPagePS(t, runPosterOKPS(t, stateDir, append(args, "--json")...))
			table := runPosterOKPS(t, stateDir, args...)

			trailer := wantTrailerPS(page.HasMore, page.NextCursor, page.MoreBeyondBudget)
			body, ok := strings.CutSuffix(table, trailer)
			if !ok {
				t.Fatalf("table:\n%s\nwant it to end in the trailer %q", table, trailer)
			}
			lines := strings.Split(strings.TrimSuffix(body, "\n"), "\n")
			if got := tableCellSepPS.Split(lines[0], -1); !slices.Equal(got, []string{"ID", "MATCHED NAME", "CURRENT", "CURRENT NAME", "SCORE", "KIND"}) {
				t.Fatalf("header cells %q", got)
			}
			rows := lines[1:]
			if len(rows) != len(page.Results) || len(rows) == 0 {
				t.Fatalf("table has %d rows, --json %d results; want equal and non-zero:\n%s", len(rows), len(page.Results), table)
			}
			for i, c := range page.Results {
				current := "no"
				if c.MatchedNameIsCurrent {
					current = "yes"
					sawCurrent = true
				} else {
					sawPast = true
				}
				if c.CurrentName == nil {
					sawNoCurrentName = true
				}
				want := []string{c.PosterID, c.MatchedName, current, nameCellPS(c.CurrentName), strconv.FormatFloat(c.Score, 'f', 2, 64), c.MatchKind}
				if got := tableCellSepPS.Split(strings.TrimRight(rows[i], " "), -1); !slices.Equal(got, want) {
					t.Errorf("row %d cells %q; want %q", i, got, want)
				}
			}
		})
	}
	if !sawCurrent || !sawPast || !sawNoCurrentName {
		t.Fatalf("rows covered: current %v, past-name match %v, no current name %v; want all", sawCurrent, sawPast, sawNoCurrentName)
	}
}

// ---------------------------------------------------------------------
// recall poster conversations, recall conversation members
// ---------------------------------------------------------------------

// membershipStatePS returns a state directory holding the JSONL main
// fixture as a disabled-mode connector deployment (its instance
// disabled, so nothing cycles), and its current memberships.
func membershipStatePS(t *testing.T) (string, testkit.MembershipSet) {
	t.Helper()
	h := testkit.Load(t, testkit.Options{JSONL: &testkit.JSONLOptions{}})
	if err := h.Close(); err != nil {
		t.Fatalf("testkit.Handle.Close: %v", err)
	}
	testkit.ConnectorsSingleDisabled(h.JSONL.Path).Write(t, h.StateDir)
	testkit.VisibilityDisabled().Write(t, h.StateDir)
	m := testkit.MatrixMemberships()
	// Only the main fixture: no admin-only population is loaded.
	delete(m, testkit.JSONLNeverSnapshottedConversation)
	return h.StateDir, m
}

// runMembershipOKPS runs `recall --state-dir <dir> <args...>` in the
// disabled-mode deployment, requiring exit 0 and stderr exactly the
// disabled-mode warning line, and returns stdout.
func runMembershipOKPS(t *testing.T, stateDir string, args ...string) string {
	t.Helper()
	code, stdout, stderr := run(t, append([]string{"--state-dir", stateDir}, args...)...)
	if code != 0 || stderr != testkit.PosterDisabledModeWarning+"\n" {
		t.Fatalf("recall %v: exit %d, stderr %q; want exit 0 and the disabled-mode warning", args, code, stderr)
	}
	return stdout
}

// membershipCommandPS is one membership command of the table tests: its
// argv, the header cells of its table, and its --json page decoded as
// table rows, keys and cursor.
type membershipCommandPS struct {
	name   string
	args   []string
	header []string
	want   []string
	decode func(t *testing.T, stdout string) (rows [][]string, keys []string, hasMore bool, cursor *string, moreBeyondBudget bool)
}

func membershipCommandsPS(m testkit.MembershipSet) []membershipCommandPS {
	human := testkit.JSONLPosterID(testkit.JSONLHuman)
	return []membershipCommandPS{
		{
			name:   "poster_conversations",
			args:   []string{"poster", "conversations", human},
			header: []string{"CONVERSATION", "CURRENT NAME", "KIND", "FIRST SEEN", "LAST SEEN"},
			want:   m.PosterConversations(human, testkit.MembershipScopeAll()),
			decode: func(t *testing.T, stdout string) ([][]string, []string, bool, *string, bool) {
				t.Helper()
				var page core.PosterConversationsPage
				if err := json.Unmarshal([]byte(stdout), &page); err != nil {
					t.Fatalf("poster conversations --json: %v (%q)", err, stdout)
				}
				var rows [][]string
				var keys []string
				for _, c := range page.Results {
					rows = append(rows, []string{c.Conversation, nameCellPS(c.CurrentName), c.Kind,
						c.FirstSeen.UTC().Format(time.RFC3339), c.LastSeen.UTC().Format(time.RFC3339)})
					keys = append(keys, c.Conversation)
				}
				return rows, keys, page.HasMore, page.NextCursor, page.MoreBeyondBudget
			},
		},
		{
			name:   "conversation_members",
			args:   []string{"conversation", "members", testkit.JSONLConversationRef(testkit.JSONLChannelOne)},
			header: []string{"ID", "CURRENT NAME", "BOT", "GONE"},
			want:   m.ConversationMembers(testkit.JSONLChannelOne, testkit.MembershipScopeAll()),
			decode: func(t *testing.T, stdout string) ([][]string, []string, bool, *string, bool) {
				t.Helper()
				var page core.ConversationMembersPage
				if err := json.Unmarshal([]byte(stdout), &page); err != nil {
					t.Fatalf("conversation members --json: %v (%q)", err, stdout)
				}
				var rows [][]string
				var keys []string
				for _, mb := range page.Results {
					rows = append(rows, []string{mb.PosterID, nameCellPS(mb.CurrentName), triStatePS(mb.IsBot), triStatePS(mb.Gone)})
					keys = append(keys, mb.PosterID)
				}
				return rows, keys, page.HasMore, page.NextCursor, page.MoreBeyondBudget
			},
		},
	}
}

// TestMembershipCLI_TableMatchesJSON pins that each membership table
// shows the same entries, in the same order and with the same values,
// as --json for the same invocation, and ends in the shared trailer for
// that page: a final page, a page with more, a budget-cut page and a
// continuation.
func TestMembershipCLI_TableMatchesJSON(t *testing.T) {
	isolateConnectorCLI(t)
	stateDir, m := membershipStatePS(t)
	for _, cmd := range membershipCommandsPS(m) {
		t.Run(cmd.name, func(t *testing.T) {
			if len(cmd.want) < 3 {
				t.Fatalf("setup: %d entries; the paged cases need at least 3", len(cmd.want))
			}
			_, _, _, cursor, _ := cmd.decode(t, runMembershipOKPS(t, stateDir, append(slices.Clone(cmd.args), "--json", "--k", "2")...))
			if cursor == nil {
				t.Fatal("setup: page 1 at --k 2 carries no cursor")
			}
			cases := []struct {
				name string
				args []string
				want []string
			}{
				{"final_page", cmd.args, cmd.want},
				{"page_with_more", append(slices.Clone(cmd.args), "--k", "2"), cmd.want[:2]},
				{"budget_reached", append(slices.Clone(cmd.args), "--max-total", "2"), cmd.want[:2]},
				{"continuation", []string{cmd.args[0], cmd.args[1], "--cursor", *cursor}, cmd.want[2:min(4, len(cmd.want))]},
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					rows, keys, hasMore, next, overrun := cmd.decode(t, runMembershipOKPS(t, stateDir, append(slices.Clone(tc.args), "--json")...))
					if !slices.Equal(keys, tc.want) {
						t.Fatalf("--json entries %q; want %q", keys, tc.want)
					}
					table := runMembershipOKPS(t, stateDir, tc.args...)
					trailer := wantTrailerPS(hasMore, next, overrun)
					body, ok := strings.CutSuffix(table, trailer)
					if !ok {
						t.Fatalf("table:\n%s\nwant it to end in the trailer %q", table, trailer)
					}
					lines := strings.Split(strings.TrimSuffix(body, "\n"), "\n")
					if got := tableCellSepPS.Split(lines[0], -1); !slices.Equal(got, cmd.header) {
						t.Fatalf("header cells %q; want %q", got, cmd.header)
					}
					if len(lines)-1 != len(rows) {
						t.Fatalf("table has %d rows, --json %d entries:\n%s", len(lines)-1, len(rows), table)
					}
					for i, want := range rows {
						if got := tableCellSepPS.Split(strings.TrimRight(lines[i+1], " "), -1); !slices.Equal(got, want) {
							t.Errorf("row %d cells %q; want %q", i, got, want)
						}
					}
				})
			}
		})
	}
}

// TestMembershipCLI_CursorRejectsFreshInputs pins that a membership
// continuation names every fresh input set beside --cursor, in CLI
// spelling and the fixed order (positional, --k, --max-total), whatever
// the argv order and even at a flag's default value, while --json and
// --state-dir are never offenders.
func TestMembershipCLI_CursorRejectsFreshInputs(t *testing.T) {
	isolateConnectorCLI(t)
	stateDir, m := membershipStatePS(t)
	for _, cmd := range membershipCommandsPS(m) {
		t.Run(cmd.name, func(t *testing.T) {
			_, _, _, cursor, _ := cmd.decode(t, runMembershipOKPS(t, stateDir, append(slices.Clone(cmd.args), "--json", "--k", "2")...))
			if cursor == nil {
				t.Fatal("setup: page 1 at --k 2 carries no cursor")
			}
			positional, usage := cmd.args[2], "<poster-id>"
			if cmd.name == "conversation_members" {
				usage = "<conversation-ref>"
			}
			tests := []struct {
				name      string
				fresh     []string
				offenders string
			}{
				{name: "positional", fresh: []string{positional}, offenders: usage},
				{name: "k_at_default", fresh: []string{"--k", strconv.Itoa(core.DefaultK)}, offenders: "--k"},
				{name: "max_total_at_default", fresh: []string{"--max-total", strconv.Itoa(core.DefaultMaxTotal)}, offenders: "--max-total"},
				{name: "all_three_in_reverse_argv_order", fresh: []string{"--max-total", "5", "--k", "2", positional}, offenders: usage + ", --k, --max-total"},
			}
			for _, tc := range tests {
				t.Run(tc.name, func(t *testing.T) {
					args := append([]string{cmd.args[0], cmd.args[1], "--json", "--cursor", *cursor, "--state-dir", stateDir}, tc.fresh...)
					stderr := runPosterFailPS(t, stateDir, args...)
					want := "recall: --cursor is exclusive with fresh-query parameters; remove: " + tc.offenders + "\n"
					if stderr != want {
						t.Errorf("stderr %q; want %q", stderr, want)
					}
				})
			}
		})
	}
}

// membershipCallerHelpPS is the caller paragraph both membership
// commands' --help carry: the caller gate's refusals.
const membershipCallerHelpPS = "Declare the caller with --principal or --principal-env. In a connector deployment " +
	"with enforcement on, an undeclared or unrecognized caller is refused, and without visibility.yaml every " +
	"caller but admin is refused with \"visibility config missing\". While a recall config file is invalid, " +
	"every caller is refused, admin included.\n"

// TestMembershipCLI_HelpStatesCallerGate pins the caller paragraph in
// the --help of both `recall poster conversations` and `recall
// conversation members`.
func TestMembershipCLI_HelpStatesCallerGate(t *testing.T) {
	isolate(t)
	for _, args := range [][]string{{"poster", "conversations"}, {"conversation", "members"}} {
		t.Run(strings.Join(args, "_"), func(t *testing.T) {
			code, stdout, stderr := run(t, append(args, "--help")...)
			if code != 0 {
				t.Fatalf("recall %s --help: exit %d, stderr %q", strings.Join(args, " "), code, stderr)
			}
			if !strings.Contains(stdout, membershipCallerHelpPS) {
				t.Fatalf("recall %s --help lacks the caller paragraph:\n%s", strings.Join(args, " "), stdout)
			}
		})
	}
}

// posterPrivacyClausePS is the privacy clause every poster help copy
// carries, pinned here as the one wording.
const posterPrivacyClausePS = "visibility protects only message content and conversation membership, " +
	"and Topics are private to their owner"

// TestPosterCLI_HelpCarriesThePrivacyClause: the help of the poster group
// and of list, get and lookup each state, exactly once, that visibility
// protects only message content and conversation membership and that
// Topics are private to their owner, in the same words.
func TestPosterCLI_HelpCarriesThePrivacyClause(t *testing.T) {
	isolate(t)
	for _, args := range [][]string{{"poster"}, {"poster", "list"}, {"poster", "get"}, {"poster", "lookup"}} {
		t.Run(strings.Join(args, "_"), func(t *testing.T) {
			code, stdout, stderr := run(t, append(args, "--help")...)
			if code != 0 {
				t.Fatalf("recall %s --help: exit %d, stderr %q", strings.Join(args, " "), code, stderr)
			}
			if n := strings.Count(stdout, posterPrivacyClausePS); n != 1 {
				t.Errorf("recall %s --help holds the privacy clause %d times, want once:\n%s", strings.Join(args, " "), n, stdout)
			}
			if n := strings.Count(stdout, "Topics are private to their owner"); n != 1 {
				t.Errorf("recall %s --help says Topics are private %d times, want once", strings.Join(args, " "), n)
			}
		})
	}
}

// Filtered JSON omits is_bot while tables retain the known-false BOT cell;
// false preserves output and either explicit value conflicts with a cursor.
func TestMembershipCLI_HumansOnly(t *testing.T) {
	isolateConnectorCLI(t)
	stateDir, m := membershipStatePS(t)
	ref := testkit.JSONLConversationRef(testkit.JSONLChannelOne)
	args := []string{"conversation", "members", ref, "--json"}
	unfiltered := runMembershipOKPS(t, stateDir, args...)
	if got := runMembershipOKPS(t, stateDir, append(slices.Clone(args), "--humans-only=false")...); got != unfiltered {
		t.Error("false changed default output")
	}
	output := runMembershipOKPS(t, stateDir, append(slices.Clone(args), "--humans-only")...)
	var page core.ConversationMembersPage
	if err := json.Unmarshal([]byte(output), &page); err != nil {
		t.Fatal(err)
	}
	want := m.ExpectedConversationMembers(testkit.JSONLChannelOne, testkit.MembershipScopeAll(), true)
	if got := testkit.ConversationMemberEntries(&page); !reflect.DeepEqual(got, want) {
		t.Fatalf("filtered entries %+v; want %+v", got, want)
	}
	if len(want) == 0 || strings.Contains(output, `"is_bot"`) {
		t.Fatalf("filtered JSON shape: %s", output)
	}
	table := runMembershipOKPS(t, stateDir, "conversation", "members", ref, "--humans-only")
	body, ok := strings.CutSuffix(table, wantTrailerPS(false, nil, false))
	if !ok {
		t.Fatalf("filtered table trailer: %s", table)
	}
	lines := strings.Split(strings.TrimSuffix(body, "\n"), "\n")
	if got := tableCellSepPS.Split(lines[0], -1); !slices.Equal(got, []string{"ID", "CURRENT NAME", "BOT", "GONE"}) {
		t.Fatalf("header: %q", got)
	}
	if len(lines)-1 != len(want) {
		t.Fatalf("table has %d rows; want %d", len(lines)-1, len(want))
	}
	for i, member := range want {
		if got, w := tableCellSepPS.Split(strings.TrimRight(lines[i+1], " "), -1), []string{member.PosterID, nameCellPS(member.Name), "false", triStatePS(member.Gone)}; !slices.Equal(got, w) {
			t.Errorf("row %d: %q; want %q", i, got, w)
		}
	}
	var first core.ConversationMembersPage
	if err := json.Unmarshal([]byte(runMembershipOKPS(t, stateDir, append(slices.Clone(args), "--k", "1")...)), &first); err != nil || first.NextCursor == nil {
		t.Fatalf("first page: %+v, %v", first, err)
	}
	for _, value := range []string{"true", "false"} {
		code, out, stderr := run(t, "--state-dir", stateDir, "conversation", "members", "--cursor", *first.NextCursor, "--humans-only="+value)
		if code != 1 || out != "" || !strings.Contains(stderr, "remove: --humans-only") {
			t.Errorf("cursor with %s: exit=%d out=%q err=%q", value, code, out, stderr)
		}
	}
}
