package acceptance

// Poster read parity between the CLI and MCP: all five operations,
// `recall poster list|get|lookup|conversations` and `recall
// conversation members`, and recall_poster_list|get|lookup|conversations
// and recall_conversation_members, take the same parameters under the
// names, and return byte-identical results and the same error
// texts, apart from the per-surface conventions of the testkit poster
// runners (testkit/posterrunner.go).
//
// Covered here, through one serve of the testkit poster-paging fixture
// as a connector deployment (connectorServeEnv's fake sidecars):
//
//   - name pins: the table, stated here, against the runners'
//     name table, each command's --help flags and positional, and each
//     tool's schema properties and required list (lookup's included);
//   - result parity: list with no filters, each filter, the combined
//     filters, explicit k and max_total and their largest values; get
//     of a multi-name poster and of posters with no current name; the
//     AC 1 calls are logged;
//   - error parity: not found, malformed ID, out-of-range k and
//     max_total, an empty source and a cursor with fresh parameters;
//   - cursors across surfaces: CLI page 1 resumed over MCP and MCP page
//     1 resumed on the CLI each equal the native next page, and chains
//     alternating surfaces deliver each poster once, in ID order.
//
// Lookup (TestPosterSurfaceParity_Lookup) serves the name-lookup
// fixture's twin set (testkit.NameLookupTwinSet): the demo
// queries (each logging both surfaces' JSON), fuzzy against exact mode,
// the largest k and max_total, and a multi-token query; error parity for a missing or
// empty-after-normalization name, the k and max_total bounds and a
// cursor with fresh parameters; and fuzzy and exact chains resumed
// across surfaces (the exact chain over the main set, whose shared name
// is the only exact match held by two posters).
//
// The membership reads (TestPosterSurfaceParity_Membership) serve the
// testkit status fixture (testkit.StartStatusDeployment: a JSONL
// connector deployment whose instance never cycles, so every page,
// membership times included, is stable between two reads), as admin
// and as an accepted bot, with expectations from testkit's membership
// expectations: populated pages and empty pages (an unknown poster, a
// member of nothing, a nonexistent conversation, a conversation the bot
// cannot see), the largest k and max_total (each logging both surfaces'
// JSON); multi-page chains resumed CLI to MCP and MCP to
// CLI, chains alternating surfaces, and a chain cut by the budget, all
// with the bot's declaration beside every --cursor; the pagination
// bounds, malformed and missing positionals and a cursor carrying the
// positional, k or max_total, named as offenders, rejected identically;
// no page carries request_id and no read writes a query_log row. The
// names subtest pins both operations' names with the others.
// TestPosterSurfaceParity_MembershipServedWhileQueriesAreNot serves the
// same reads with the embedder and the chunker down and then with an
// upgrade row seeded (the contract’s availability rule).
//
// Not covered here: the matcher's scores and ranking
// (internal/namematch), the core's lookup semantics (internal/core),
// per-surface offender naming and classification (cmd/recall,
// internal/mcp), the core's paging and filter semantics (internal/core,
// internal/store), the operation
// binding of cursors (cross_surface_cursor_test.go), the open-records
// rows (poster_open_records_test.go), what each caller's membership
// reads see and their refusals (visibility_matrix_test.go), the CLI
// classification of membership rejections
// (cmd/recall/rejection_classify_test.go) and the membership tables
// (cmd/recall/poster_test.go).

import (
	"context"
	"encoding/json"
	"maps"
	"math"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// posterParityTimeout bounds one poster acceptance test.
const posterParityTimeout = 3 * time.Minute

// posterMaxChainPages bounds a chain walk, so a cursor that never ends
// fails instead of looping.
const posterMaxChainPages = 50

// startPosterServe prepares the poster-paging state and serves it as a
// connector deployment of both fixture instances with env. Its sources
// are absent, so no cycle changes a poster.
func startPosterServe(t *testing.T, env []string) (*testkit.ServeHarness, testkit.PosterPagingState) {
	t.Helper()
	st := testkit.PreparePosterPagingState(t)
	srv, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: st.StateDir, Env: env, Connectors: &st.Connectors, Visibility: ptr(testkit.VisibilityEmpty())})
	if err != nil {
		t.Fatalf("testkit.StartServe: %v", err)
	}
	return srv, st
}

// runPosterBoth runs req on both surfaces of h and fails t unless both
// results are equivalent; it returns the results.
func runPosterBoth(t *testing.T, ctx context.Context, h *testkit.ServeHarness, req testkit.PosterRequest) map[string]testkit.PosterResult {
	t.Helper()
	results, err := testkit.RunPoster(ctx, h, req)
	if err != nil {
		t.Fatalf("poster %s: %v", req.Op, err)
	}
	if err := testkit.CheckPosterEquivalence(results); err != nil {
		t.Errorf("poster %s %+v: %v", req.Op, req, err)
	}
	return results
}

// posterPageIDs returns a page's poster IDs in order.
func posterPageIDs(p *core.PosterPage) []string {
	ids := make([]string, len(p.Results))
	for i, r := range p.Results {
		ids[i] = r.ID
	}
	return ids
}

// expectedPosterIDs returns the IDs of the base fixture's posters that
// keep, in bytewise order.
func expectedPosterIDs(keep func(testkit.PosterPagingPoster) bool) []string {
	var ids []string
	for _, p := range testkit.PosterPagingExpected {
		if keep(p) {
			ids = append(ids, p.ID)
		}
	}
	return ids
}

func posterFlagTrue(b *bool) bool  { return b != nil && *b }
func posterFlagFalse(b *bool) bool { return b != nil && !*b }

// posterOperationNames is the name table of the five poster operations,
// stated independently of testkit: CLI command, tool, each parameter's
// CLI spelling (flag, or positional usage) and MCP name, and the
// schema's required parameters (lookup's name and the membership reads'
// positionals are required only without a cursor, which a flat schema
// cannot say, so none is).
var posterOperationNames = []struct {
	op       testkit.PosterOp
	command  string
	tool     string
	params   [][2]string
	required []string
}{
	{testkit.PosterOpList, "poster list", "recall_poster_list", [][2]string{
		{"--bot", "bot"}, {"--source", "source"}, {"--include-gone", "include_gone"},
		{"--k", "k"}, {"--max-total", "max_total"}, {"--cursor", "cursor"},
	}, nil},
	{testkit.PosterOpGet, "poster get", "recall_poster_get", [][2]string{{"<poster-id>", "poster_id"}}, []string{"poster_id"}},
	{testkit.PosterOpLookup, "poster lookup", "recall_poster_lookup", [][2]string{
		{"<name>", "name"}, {"--exact", "exact"}, {"--k", "k"}, {"--max-total", "max_total"}, {"--cursor", "cursor"},
	}, nil},
	{testkit.PosterOpConversations, "poster conversations", "recall_poster_conversations", [][2]string{
		{"<poster-id>", "poster_id"}, {"--k", "k"}, {"--max-total", "max_total"}, {"--cursor", "cursor"},
	}, nil},
	{testkit.PosterOpMembers, "conversation members", "recall_conversation_members", [][2]string{
		{"<conversation-ref>", "conversation"}, {"--k", "k"}, {"--max-total", "max_total"}, {"--humans-only", "humans_only"}, {"--cursor", "cursor"},
	}, nil},
}

// posterHelpFlag matches the long flag a cobra help line documents.
var posterHelpFlag = regexp.MustCompile(`^\s+(?:-\w, )?(--[a-z][a-z-]*)`)

// posterHelpFlags returns the long flags of a cobra help text's "Flags:"
// section (not "Global Flags:").
func posterHelpFlags(help string) []string {
	var flags []string
	in := false
	for _, line := range strings.Split(help, "\n") {
		switch {
		case line == "Flags:":
			in = true
		case in && strings.TrimSpace(line) == "":
			in = false
		case in:
			if m := posterHelpFlag.FindStringSubmatch(line); m != nil {
				flags = append(flags, m[1])
			}
		}
	}
	slices.Sort(flags)
	return flags
}

func TestPosterSurfaceParity(t *testing.T) {
	t.Parallel()
	env := connectorServeEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), posterParityTimeout)
	defer cancel()
	srv, _ := startPosterServe(t, env)

	t.Run("names", func(t *testing.T) {
		if len(posterOperationNames) != len(testkit.PosterOperations) {
			t.Errorf("the table has %d operations; the runners have %d", len(posterOperationNames), len(testkit.PosterOperations))
		}
		for _, want := range posterOperationNames {
			t.Run(want.command, func(t *testing.T) {
				op, err := testkit.PosterOperationFor(want.op)
				if err != nil {
					t.Fatal(err)
				}
				if got := strings.Join(op.Command, " "); got != want.command || op.Tool != want.tool {
					t.Errorf("runner names %q / %q; want %q / %q", got, op.Tool, want.command, want.tool)
				}
				var runner [][2]string
				for _, p := range op.Params {
					for _, s := range testkit.PosterParamSpellings {
						if s.MCP == p {
							runner = append(runner, [2]string{s.CLI, string(s.MCP)})
						}
					}
				}
				if !slices.Equal(runner, want.params) {
					t.Errorf("runner parameters %q; want %q", runner, want.params)
				}

				help, err := testkit.RunCLIPosterHelp(ctx, srv, want.op)
				if err != nil {
					t.Fatal(err)
				}
				wantFlags := []string{"--help", "--json"}
				var wantProps, positional []string
				for _, p := range want.params {
					wantProps = append(wantProps, p[1])
					if strings.HasPrefix(p[0], "--") {
						wantFlags = append(wantFlags, p[0])
					} else {
						positional = append(positional, p[0])
					}
				}
				slices.Sort(wantFlags)
				slices.Sort(wantProps)
				if got := posterHelpFlags(help); !slices.Equal(got, wantFlags) {
					t.Errorf("--help flags %q; want %q\n%s", got, wantFlags, help)
				}
				usage := "recall " + strings.Join(append([]string{want.command}, positional...), " ") + " [flags]"
				if !strings.Contains(help, "\n  "+usage+"\n") {
					t.Errorf("--help usage lacks %q\n%s", usage, help)
				}

				schema, err := testkit.PosterToolSchema(ctx, srv, want.op)
				if err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(schema.Properties, wantProps) {
					t.Errorf("%s schema properties %q; want %q", want.tool, schema.Properties, wantProps)
				}
				if schema.AdditionalProperties == nil || *schema.AdditionalProperties {
					t.Errorf("%s schema additionalProperties = %v; want false", want.tool, schema.AdditionalProperties)
				}
				if !slices.Equal(schema.Required, want.required) {
					t.Errorf("%s schema required %q; want %q", want.tool, schema.Required, want.required)
				}
			})
		}
	})

	t.Run("list results", func(t *testing.T) {
		yes, no := true, false
		work, home, unmatched := testkit.PosterPagingInstanceWork, testkit.PosterPagingInstanceHome, testkit.ConnectorsInstanceDisabled
		combinedBot, combinedSource, combinedGone := testkit.PosterPagingCombinedBot, testkit.PosterPagingCombinedSource, testkit.PosterPagingCombinedIncludeGone
		k5, k2, mt3, kMax, mtMax := 5, 2, 3, core.MaxK, math.MaxInt64
		all := func(testkit.PosterPagingPoster) bool { return true }
		cases := []struct {
			name             string
			req              testkit.PosterRequest
			want             []string
			hasMore, overrun bool
		}{
			{"no filters", testkit.PosterRequest{}, testkit.PosterPagingAllIDs, false, false},
			{"bot", testkit.PosterRequest{Bot: &yes}, expectedPosterIDs(func(p testkit.PosterPagingPoster) bool { return posterFlagTrue(p.IsBot) }), false, false},
			{"bot=false", testkit.PosterRequest{Bot: &no}, expectedPosterIDs(func(p testkit.PosterPagingPoster) bool { return posterFlagFalse(p.IsBot) }), false, false},
			{"source work", testkit.PosterRequest{Source: &work}, testkit.PosterPagingWorkIDs, false, false},
			{"source home", testkit.PosterRequest{Source: &home}, testkit.PosterPagingHomeIDs, false, false},
			{"unmatched source", testkit.PosterRequest{Source: &unmatched}, nil, false, false},
			{"include-gone=false", testkit.PosterRequest{IncludeGone: &no}, expectedPosterIDs(func(p testkit.PosterPagingPoster) bool { return !posterFlagTrue(p.Gone) }), false, false},
			{"include-gone=true", testkit.PosterRequest{IncludeGone: &yes}, expectedPosterIDs(all), false, false},
			{"combined filters", testkit.PosterRequest{Bot: &combinedBot, Source: &combinedSource, IncludeGone: &combinedGone}, testkit.PosterPagingCombinedIDs, false, false},
			{"explicit k", testkit.PosterRequest{K: &k5}, testkit.PosterPagingAllIDs[:5], true, false},
			{"explicit k and max_total", testkit.PosterRequest{K: &k2, MaxTotal: &mt3}, testkit.PosterPagingAllIDs[:2], true, false},
			{"max_total below k", testkit.PosterRequest{K: &k5, MaxTotal: &mt3}, testkit.PosterPagingAllIDs[:3], false, true},
			{"largest k and max_total", testkit.PosterRequest{K: &kMax, MaxTotal: &mtMax}, testkit.PosterPagingAllIDs, false, false},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				tc.req.Op = testkit.PosterOpList
				results := runPosterBoth(t, ctx, srv, tc.req)
				for surface, r := range results {
					if r.Page == nil {
						t.Fatalf("%s: rejected: %s", surface, r.ErrText)
					}
					if got := posterPageIDs(r.Page); !slices.Equal(got, tc.want) {
						t.Errorf("%s IDs %q; want %q", surface, got, tc.want)
					}
					if r.Page.HasMore != tc.hasMore || r.Page.MoreBeyondBudget != tc.overrun {
						t.Errorf("%s has_more %v, more_beyond_budget %v; want %v, %v",
							surface, r.Page.HasMore, r.Page.MoreBeyondBudget, tc.hasMore, tc.overrun)
					}
				}
				if tc.req.Bot != nil && *tc.req.Bot && tc.req.Source == nil {
					// AC 1: recall poster list --bot.
					t.Logf("recall poster list --bot --json:\n%s", results[testkit.StatusSurfaceCLI].Output)
					t.Logf("recall_poster_list {bot: true}:\n%s", results[testkit.StatusSurfaceMCP].Output)
				}
			})
		}
	})

	t.Run("get results", func(t *testing.T) {
		cases := []struct {
			name        string
			id          string
			currentName bool
			names       int
		}{
			{"multi-name history", testkit.PosterPagingWorkMultiID, true, 3},
			{"names but no current name", testkit.PosterPagingWorkAuthorOnlyID, false, 1},
			{"no name at all", testkit.PosterPagingWorkMentionOnlyID, false, 0},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				results := runPosterBoth(t, ctx, srv, testkit.PosterRequest{Op: testkit.PosterOpGet, PosterID: tc.id})
				for surface, r := range results {
					if r.Record == nil {
						t.Fatalf("%s: rejected: %s", surface, r.ErrText)
					}
					if r.Record.ID != tc.id || (r.Record.CurrentName != nil) != tc.currentName || len(r.Record.Names) != tc.names {
						t.Errorf("%s record %+v; want ID %q, current name %v, %d names", surface, r.Record, tc.id, tc.currentName, tc.names)
					}
				}
				if tc.id == testkit.ContractPosterID {
					// AC 1: recall poster get <testkit.ContractPosterID> --json.
					t.Logf("recall poster get %s --json:\n%s", tc.id, results[testkit.StatusSurfaceCLI].Output)
					t.Logf("recall_poster_get {poster_id: %s}:\n%s", tc.id, results[testkit.StatusSurfaceMCP].Output)
				}
			})
		}
	})

	t.Run("errors", func(t *testing.T) {
		zero, over, empty, yes := 0, core.MaxK+1, "", true
		listErr := func(req core.PosterListRequest) string { return core.ValidatePosterListRequest(req).Error() }
		cases := []struct {
			name string
			req  testkit.PosterRequest
			// want is the canonical text, or "" when only parity and the
			// offenders are checked.
			want      string
			offenders []string
		}{
			{"not found", testkit.PosterRequest{Op: testkit.PosterOpGet, PosterID: testkit.PosterPagingAbsentID},
				(&core.PosterNotFoundError{ID: testkit.PosterPagingAbsentID}).Error(), nil},
			{"malformed ID", testkit.PosterRequest{Op: testkit.PosterOpGet, PosterID: testkit.PosterPagingWorkMultiNative},
				core.ValidatePosterID(testkit.PosterPagingWorkMultiNative).Error(), nil},
			{"k zero", testkit.PosterRequest{Op: testkit.PosterOpList, K: &zero}, listErr(core.PosterListRequest{K: &zero}), nil},
			{"k above the maximum", testkit.PosterRequest{Op: testkit.PosterOpList, K: &over}, listErr(core.PosterListRequest{K: &over}), nil},
			{"max_total zero", testkit.PosterRequest{Op: testkit.PosterOpList, MaxTotal: &zero}, listErr(core.PosterListRequest{MaxTotal: &zero}), nil},
			{"empty source", testkit.PosterRequest{Op: testkit.PosterOpList, Source: &empty}, listErr(core.PosterListRequest{Source: &empty}), nil},
			{"cursor with fresh parameters", testkit.PosterRequest{Op: testkit.PosterOpList, Cursor: posterParityCursor(t, ctx, srv), Bot: &yes, MaxTotal: &zero},
				"", []string{string(core.PosterParamBot), string(core.PosterParamMaxTotal)}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				results := runPosterBoth(t, ctx, srv, tc.req)
				for surface, r := range results {
					text, rejected, err := testkit.PosterCanonical(r)
					if err != nil || !rejected {
						t.Fatalf("%s: rejected %v, err %v (output %s)", surface, rejected, err, r.Output)
					}
					if tc.want != "" && text != tc.want {
						t.Errorf("%s canonical text %q; want %q", surface, text, tc.want)
					}
					if tc.offenders != nil && !strings.HasSuffix(text, "remove: "+strings.Join(tc.offenders, ", ")) {
						t.Errorf("%s canonical text %q does not name offenders %q", surface, text, tc.offenders)
					}
				}
			})
		}
	})

	t.Run("cursor from one surface resumes on the other", func(t *testing.T) {
		k := 3
		for _, dir := range []struct{ from, to string }{
			{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP},
			{testkit.StatusSurfaceMCP, testkit.StatusSurfaceCLI},
		} {
			t.Run(dir.from+" to "+dir.to, func(t *testing.T) {
				p1 := runPosterOn(t, ctx, srv, dir.from, testkit.PosterRequest{Op: testkit.PosterOpList, K: &k})
				if p1.Page == nil || p1.Page.NextCursor == nil {
					t.Fatalf("%s page 1 has no cursor: %s%s", dir.from, p1.Output, p1.ErrText)
				}
				next := testkit.PosterRequest{Op: testkit.PosterOpList, Cursor: *p1.Page.NextCursor}
				native := runPosterOn(t, ctx, srv, dir.from, next)
				resumed := runPosterOn(t, ctx, srv, dir.to, next)
				if err := testkit.CheckPosterEquivalence(map[string]testkit.PosterResult{
					dir.from + " native page 2": native, dir.to + " resumed page 2": resumed,
				}); err != nil {
					t.Error(err)
				}
				if native.Page == nil || !slices.Equal(posterPageIDs(native.Page), testkit.PosterPagingAllIDs[k:2*k]) {
					t.Errorf("native page 2 = %s%s; want IDs %q", native.Output, native.ErrText, testkit.PosterPagingAllIDs[k:2*k])
				}
			})
		}
	})

	t.Run("chains alternating surfaces deliver each poster once in ID order", func(t *testing.T) {
		k1, k2 := 1, 2
		bot, source, gone := testkit.PosterPagingCombinedBot, testkit.PosterPagingCombinedSource, testkit.PosterPagingCombinedIncludeGone
		cases := []struct {
			name  string
			first string
			req   testkit.PosterRequest
			want  []string
		}{
			{"all posters from the CLI", testkit.StatusSurfaceCLI, testkit.PosterRequest{K: &k2}, testkit.PosterPagingAllIDs},
			{"combined filters from MCP", testkit.StatusSurfaceMCP,
				testkit.PosterRequest{K: &k1, Bot: &bot, Source: &source, IncludeGone: &gone}, testkit.PosterPagingCombinedIDs},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				surfaces := []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP}
				if tc.first == testkit.StatusSurfaceMCP {
					slices.Reverse(surfaces)
				}
				req := tc.req
				req.Op = testkit.PosterOpList
				var got []string
				for page := 0; ; page++ {
					if page == posterMaxChainPages {
						t.Fatalf("chain did not end within %d pages; got %q", page, got)
					}
					surface := surfaces[page%2]
					r := runPosterOn(t, ctx, srv, surface, req)
					if r.Page == nil {
						t.Fatalf("page %d on %s rejected: %s", page+1, surface, r.ErrText)
					}
					got = append(got, posterPageIDs(r.Page)...)
					if r.Page.NextCursor == nil {
						break
					}
					req = testkit.PosterRequest{Op: testkit.PosterOpList, Cursor: *r.Page.NextCursor}
				}
				if !slices.Equal(got, tc.want) {
					t.Errorf("chain delivered %q; want %q", got, tc.want)
				}
			})
		}
	})
}

// runPosterOn runs req on one surface of h and fails t on a transport
// or decode error.
func runPosterOn(t *testing.T, ctx context.Context, h *testkit.ServeHarness, surface string, req testkit.PosterRequest) testkit.PosterResult {
	t.Helper()
	run := testkit.RunCLIPoster
	if surface == testkit.StatusSurfaceMCP {
		run = testkit.RunMCPPoster
	}
	r, err := run(ctx, h, req)
	if err != nil {
		t.Fatalf("%s poster %s: %v", surface, req.Op, err)
	}
	return r
}

// posterParityCursor returns a live poster-list cursor issued by h.
func posterParityCursor(t *testing.T, ctx context.Context, h *testkit.ServeHarness) string {
	t.Helper()
	k := 1
	r := runPosterOn(t, ctx, h, testkit.StatusSurfaceCLI, testkit.PosterRequest{Op: testkit.PosterOpList, K: &k})
	if r.Page == nil || r.Page.NextCursor == nil {
		t.Fatalf("poster list at k=1 issued no cursor: %s%s", r.Output, r.ErrText)
	}
	return *r.Page.NextCursor
}

// startNameLookupServe loads set into a state directory and serves it
// as a connector deployment of the set's instance with env. Its source
// is absent, so no cycle changes a poster.
func startNameLookupServe(t *testing.T, env []string, set testkit.NameLookupSet) *testkit.ServeHarness {
	t.Helper()
	st := testkit.PrepareNameLookupState(t, set)
	srv, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: st.StateDir, Env: env, Connectors: &st.Connectors, Visibility: ptr(testkit.VisibilityEmpty())})
	if err != nil {
		t.Fatalf("testkit.StartServe (name-lookup set %q): %v", set.Name, err)
	}
	return srv
}

// lookupPageIDs returns a lookup page's poster IDs in order.
func lookupPageIDs(p *core.PosterLookupPage) []string {
	ids := make([]string, len(p.Results))
	for i, c := range p.Results {
		ids[i] = c.PosterID
	}
	return ids
}

// lookupCandidate is the part of a lookup result the cases pin.
type lookupCandidate struct {
	id, matched string
	score       float64
	kind        string
}

// lookupPageKeys and lookupCandidateKeys are the only JSON keys of a
// final lookup page and of a candidate: nothing marks a pick.
var (
	lookupPageKeys      = []string{"has_more", "more_beyond_budget", "results"}
	lookupCandidateKeys = []string{"current_name", "match_kind", "matched_name", "matched_name_is_current", "poster_id", "score"}
)

// assertLookupKeys fails t unless output, a final lookup page, holds
// exactly the page and candidate keys.
func assertLookupKeys(t *testing.T, surface string, output []byte) {
	t.Helper()
	var page struct {
		Results []map[string]json.RawMessage `json:"results"`
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(output, &top); err != nil {
		t.Fatalf("%s: decode page: %v", surface, err)
	}
	if err := json.Unmarshal(output, &page); err != nil {
		t.Fatalf("%s: decode results: %v", surface, err)
	}
	if got := slices.Sorted(maps.Keys(top)); !slices.Equal(got, lookupPageKeys) {
		t.Errorf("%s page keys %q; want %q", surface, got, lookupPageKeys)
	}
	for i, c := range page.Results {
		if got := slices.Sorted(maps.Keys(c)); !slices.Equal(got, lookupCandidateKeys) {
			t.Errorf("%s result %d keys %q; want %q", surface, i, got, lookupCandidateKeys)
		}
	}
}

// TestPosterSurfaceParity_Lookup is lookup's parity
// over the demo's twin set (testkit.NameLookupTwinSet),
// plus an exact chain over the main set, whose one shared name is the
// fixture's only exact match held by two posters. Each AC case logs the
// JSON of both surfaces.
func TestPosterSurfaceParity_Lookup(t *testing.T) {
	t.Parallel()
	env := connectorServeEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), posterParityTimeout)
	defer cancel()
	twin := startNameLookupServe(t, env, testkit.NameLookupTwinSet)
	mainSet := startNameLookupServe(t, env, testkit.NameLookupMainSet)

	t.Run("results", func(t *testing.T) {
		mycc, demo, target := testkit.NameLookupQueryMycc, testkit.NameLookupQueryDemo, testkit.NameLookupMyccTargetName
		multi := testkit.NameLookupMyccTwinName + " " + testkit.NameLookupMyccTargetName
		yes, kMax, mtMax := true, core.MaxK, math.MaxInt64
		phonetic := func(id, name string, score float64) lookupCandidate {
			return lookupCandidate{id, name, score, "phonetic"}
		}
		cases := []struct {
			name string
			ac   string
			req  testkit.PosterRequest
			want []lookupCandidate
		}{
			{"mycc lists both MK posters at 0.60 phonetic by ID, neither picked", "AC 1",
				testkit.PosterRequest{Name: &mycc}, []lookupCandidate{
					phonetic(testkit.NameLookupMyccTargetID, testkit.NameLookupMyccTargetName, 0.60),
					phonetic(testkit.NameLookupMyccTwinID, testkit.NameLookupMyccTwinName, 0.60),
				}},
			{"short fragment finds the long name as substring", "AC 2",
				testkit.PosterRequest{Name: &demo}, []lookupCandidate{
					{testkit.NameLookupDemoID, testkit.NameLookupDemoName, 0.80 + 0.05*3.0/9, "substring"},
				}},
			{"exact mode returns only the exact match", "AC 3",
				testkit.PosterRequest{Name: &target, Exact: &yes}, []lookupCandidate{
					{testkit.NameLookupMyccTargetID, testkit.NameLookupMyccTargetName, 1, "exact"},
				}},
			{"fuzzy mode also lists the sound-alike", "",
				testkit.PosterRequest{Name: &target}, []lookupCandidate{
					{testkit.NameLookupMyccTargetID, testkit.NameLookupMyccTargetName, 1, "exact"},
					phonetic(testkit.NameLookupMyccTwinID, testkit.NameLookupMyccTwinName, 0.60),
				}},
			{"largest k and max_total", "",
				testkit.PosterRequest{Name: &mycc, K: &kMax, MaxTotal: &mtMax}, []lookupCandidate{
					phonetic(testkit.NameLookupMyccTargetID, testkit.NameLookupMyccTargetName, 0.60),
					phonetic(testkit.NameLookupMyccTwinID, testkit.NameLookupMyccTwinName, 0.60),
				}},
			// Each poster: one token exact (1.00), the other phonetic
			// (0.60); mean 0.80 with the lower kind, above the whole
			// query's score.
			{"multi-token query", "",
				testkit.PosterRequest{Name: &multi}, []lookupCandidate{
					phonetic(testkit.NameLookupMyccTargetID, testkit.NameLookupMyccTargetName, (1+0.60)/2),
					phonetic(testkit.NameLookupMyccTwinID, testkit.NameLookupMyccTwinName, (1+0.60)/2),
				}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				tc.req.Op = testkit.PosterOpLookup
				results := runPosterBoth(t, ctx, twin, tc.req)
				for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
					r := results[surface]
					if r.LookupPage == nil {
						t.Fatalf("%s: rejected: %s", surface, r.ErrText)
					}
					var got []lookupCandidate
					for _, c := range r.LookupPage.Results {
						got = append(got, lookupCandidate{c.PosterID, c.MatchedName, c.Score, c.MatchKind})
					}
					if !slices.Equal(got, tc.want) {
						t.Errorf("%s results %+v; want %+v", surface, got, tc.want)
					}
					if r.LookupPage.HasMore || r.LookupPage.MoreBeyondBudget || r.LookupPage.NextCursor != nil {
						t.Errorf("%s page has_more %v, more_beyond_budget %v, cursor %v; want a final page",
							surface, r.LookupPage.HasMore, r.LookupPage.MoreBeyondBudget, r.LookupPage.NextCursor)
					}
					assertLookupKeys(t, surface, r.Output)
				}
				if tc.ac != "" {
					exact := tc.req.Exact != nil && *tc.req.Exact
					t.Logf("%s: recall poster lookup %s --json (exact %v):\n%s", tc.ac, *tc.req.Name, exact, results[testkit.StatusSurfaceCLI].Output)
					t.Logf("%s: recall_poster_lookup {name %q, exact %v}:\n%s", tc.ac, *tc.req.Name, exact, results[testkit.StatusSurfaceMCP].Output)
				}
			})
		}
	})

	t.Run("errors", func(t *testing.T) {
		mycc, empty, zero, over, yes := testkit.NameLookupQueryMycc, testkit.NameLookupEmptyQueryBlank, 0, core.MaxK+1, true
		lookupErr := func(req core.PosterLookupRequest) string {
			// The state directory is never opened: every case fails
			// validation first.
			_, err := core.PosterLookupStateDir(ctx, t.TempDir(), req)
			if err == nil {
				t.Fatalf("core.PosterLookupStateDir(%+v) succeeded; want a validation error", req)
			}
			return err.Error()
		}
		cases := []struct {
			name      string
			req       testkit.PosterRequest
			want      string
			offenders []string
		}{
			{"name missing", testkit.PosterRequest{}, lookupErr(core.PosterLookupRequest{}), nil},
			{"name empty after normalization", testkit.PosterRequest{Name: &empty}, lookupErr(core.PosterLookupRequest{Name: &empty}), nil},
			{"k zero", testkit.PosterRequest{Name: &mycc, K: &zero}, lookupErr(core.PosterLookupRequest{Name: &mycc, K: &zero}), nil},
			{"k above the maximum", testkit.PosterRequest{Name: &mycc, K: &over}, lookupErr(core.PosterLookupRequest{Name: &mycc, K: &over}), nil},
			{"max_total zero", testkit.PosterRequest{Name: &mycc, MaxTotal: &zero}, lookupErr(core.PosterLookupRequest{Name: &mycc, MaxTotal: &zero}), nil},
			{"cursor with fresh parameters", testkit.PosterRequest{Cursor: lookupParityCursor(t, ctx, twin), Name: &mycc, Exact: &yes, K: &zero},
				"", []string{string(core.PosterParamName), string(core.PosterParamExact), string(core.PosterParamK)}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				tc.req.Op = testkit.PosterOpLookup
				results := runPosterBoth(t, ctx, twin, tc.req)
				for surface, r := range results {
					text, rejected, err := testkit.PosterCanonical(r)
					if err != nil || !rejected {
						t.Fatalf("%s: rejected %v, err %v (output %s)", surface, rejected, err, r.Output)
					}
					if tc.want != "" && text != tc.want {
						t.Errorf("%s canonical text %q; want %q", surface, text, tc.want)
					}
					if tc.offenders != nil && !strings.HasSuffix(text, "remove: "+strings.Join(tc.offenders, ", ")) {
						t.Errorf("%s canonical text %q does not name offenders %q", surface, text, tc.offenders)
					}
				}
			})
		}
	})

	t.Run("cursor from one surface resumes on the other", func(t *testing.T) {
		mycc, shared, yes, k := testkit.NameLookupQueryMycc, testkit.NameLookupQueryShared, true, 1
		sharedIDs := slices.Sorted(slices.Values([]string{testkit.NameLookupSharedLowerID, testkit.NameLookupSharedUpperID}))
		chains := []struct {
			name string
			srv  *testkit.ServeHarness
			req  testkit.PosterRequest
			// page2 is the native page 2's IDs.
			page2 []string
		}{
			{"fuzzy", twin, testkit.PosterRequest{Name: &mycc, K: &k}, []string{testkit.NameLookupMyccTwinID}},
			{"exact", mainSet, testkit.PosterRequest{Name: &shared, Exact: &yes, K: &k}, sharedIDs[1:]},
		}
		for _, chain := range chains {
			for _, dir := range []struct{ from, to string }{
				{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP},
				{testkit.StatusSurfaceMCP, testkit.StatusSurfaceCLI},
			} {
				t.Run(chain.name+" "+dir.from+" to "+dir.to, func(t *testing.T) {
					req := chain.req
					req.Op = testkit.PosterOpLookup
					p1 := runPosterOn(t, ctx, chain.srv, dir.from, req)
					if p1.NextCursor() == "" {
						t.Fatalf("%s page 1 has no cursor: %s%s", dir.from, p1.Output, p1.ErrText)
					}
					next := testkit.PosterRequest{Op: testkit.PosterOpLookup, Cursor: p1.NextCursor()}
					native := runPosterOn(t, ctx, chain.srv, dir.from, next)
					resumed := runPosterOn(t, ctx, chain.srv, dir.to, next)
					if err := testkit.CheckPosterEquivalence(map[string]testkit.PosterResult{
						dir.from + " native page 2": native, dir.to + " resumed page 2": resumed,
					}); err != nil {
						t.Error(err)
					}
					if native.LookupPage == nil || !slices.Equal(lookupPageIDs(native.LookupPage), chain.page2) || native.NextCursor() != "" {
						t.Errorf("native page 2 = %s%s; want the final page with IDs %q", native.Output, native.ErrText, chain.page2)
					}
				})
			}
		}
	})
}

// lookupParityCursor returns a live poster-lookup cursor issued by h,
// which serves testkit.NameLookupTwinSet.
func lookupParityCursor(t *testing.T, ctx context.Context, h *testkit.ServeHarness) string {
	t.Helper()
	k, name := 1, testkit.NameLookupQueryMycc
	r := runPosterOn(t, ctx, h, testkit.StatusSurfaceCLI, testkit.PosterRequest{Op: testkit.PosterOpLookup, Name: &name, K: &k})
	if r.NextCursor() == "" {
		t.Fatalf("poster lookup at k=1 issued no cursor: %s%s", r.Output, r.ErrText)
	}
	return r.NextCursor()
}

// membershipParityK is the page size of the membership chains: smaller
// than every chain's entry count, so each chain spans several pages.
const membershipParityK = 2

// membershipStepTimeout bounds one step of a membership test (a
// subtest's reads, or a read of the query_log), from when the step
// starts. Each step takes its own budget rather than sharing one for
// the whole test: a parallel subtest waits for a -parallel slot behind
// the package's other tests, and on a loaded host one shared deadline
// runs out while the last subtests wait, though no read is slow.
const membershipStepTimeout = 2 * time.Minute

// membershipStepCtx returns a context bounded by membershipStepTimeout
// from now and cancelled when t ends. A parallel subtest calls it after
// t.Parallel, so the wait for a slot spends none of its budget.
func membershipStepCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), membershipStepTimeout)
	t.Cleanup(cancel)
	return ctx
}

// membershipParityCaller is one caller of the membership parity rows,
// with the scope its reads reach in the status fixture.
type membershipParityCaller struct {
	name   string
	caller testkit.SurfaceCaller
	scope  testkit.MembershipScope
}

// membershipParityCallers are admin and bot one, an accepted caller
// whose fresh memberships in the status fixture are channel one, the DM
// and the empty conversation (testkit.StatusFixtureBotOneRefs).
func membershipParityCallers(d *testkit.MatrixDeployment) []membershipParityCaller {
	return []membershipParityCaller{
		{"admin", d.Admin(), testkit.MembershipScopeAll()},
		{"accepted bot", testkit.CallerLiteral(testkit.JSONLPosterID(testkit.JSONLBotOne)),
			testkit.MembershipScopeOf(testkit.JSONLChannelOne, testkit.JSONLDM, testkit.StatusFixtureEmptyConversation)},
	}
}

// membershipRead is one membership read of the parity rows and the keys
// it must return, in order.
type membershipRead struct {
	name string
	req  testkit.PosterRequest
	want []string
}

// membershipKeysFor returns the expected keys of req in m under scope.
func membershipKeysFor(m testkit.MembershipSet, req testkit.PosterRequest, scope testkit.MembershipScope) []string {
	if req.Op == testkit.PosterOpConversations {
		return m.PosterConversations(req.PosterID, scope)
	}
	native := strings.TrimPrefix(req.Conversation, testkit.JSONLInstance+":")
	if req.HumansOnly != nil && *req.HumansOnly {
		var ids []string
		for _, member := range m.ExpectedConversationMembers(native, scope, true) {
			ids = append(ids, member.PosterID)
		}
		return ids
	}
	return m.ConversationMembers(native, scope)
}

// Page and entry keys of a membership page: nothing else, request_id
// above all, may appear.
var (
	membershipFinalPageKeys    = []string{"has_more", "more_beyond_budget", "results"}
	membershipConversationKeys = []string{"conversation", "current_name", "first_seen", "kind", "last_seen"}
	membershipMemberKeys       = []string{"current_name", "gone", "is_bot", "poster_id"}
)

// assertMembershipKeys checks the exact page and entry keys, including
// omission of is_bot on filtered pages.
func assertMembershipKeys(t *testing.T, surface string, op testkit.PosterOp, output []byte, humansOnly bool) {
	t.Helper()
	var top map[string]json.RawMessage
	var page struct {
		Results []map[string]json.RawMessage `json:"results"`
	}
	if err := json.Unmarshal(output, &top); err != nil {
		t.Fatalf("%s: decode page: %v", surface, err)
	}
	if err := json.Unmarshal(output, &page); err != nil {
		t.Fatalf("%s: decode results: %v", surface, err)
	}
	pageKeys := membershipFinalPageKeys
	if _, ok := top["cursor"]; ok {
		pageKeys = append([]string{"cursor"}, pageKeys...)
	}
	if got := slices.Sorted(maps.Keys(top)); !slices.Equal(got, pageKeys) {
		t.Errorf("%s page keys %q; want %q", surface, got, pageKeys)
	}
	want := membershipMemberKeys
	if humansOnly {
		want = []string{"current_name", "gone", "poster_id"}
	}
	if op == testkit.PosterOpConversations {
		want = membershipConversationKeys
	}
	for i, e := range page.Results {
		if got := slices.Sorted(maps.Keys(e)); !slices.Equal(got, want) {
			t.Errorf("%s entry %d keys %q; want %q", surface, i, got, want)
		}
	}
}

// TestPosterSurfaceParity_Membership is the membership reads' parity
// over the status fixture, as
// admin and as an accepted bot (see the file comment). Each subtest
// bounds its reads with its own membershipStepCtx.
func TestPosterSurfaceParity_Membership(t *testing.T) {
	t.Parallel()
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{QueryLog: true})
	m := testkit.StatusFixtureMemberships()
	callers := membershipParityCallers(d)
	human := testkit.JSONLPosterID(testkit.JSONLHuman)
	channelOne := testkit.JSONLConversationRef(testkit.JSONLChannelOne)
	logBefore, err := testkit.ReadQueryLogStateDir(membershipStepCtx(t), d.StateDir)
	if err != nil {
		t.Fatalf("read query_log: %v", err)
	}

	t.Run("results", func(t *testing.T) {
		kMax, mtMax := core.MaxK, math.MaxInt64
		yes, no := true, false
		reads := []membershipRead{
			{name: "poster conversations, populated", req: testkit.PosterRequest{Op: testkit.PosterOpConversations, PosterID: human}},
			{name: "poster conversations, largest k and max_total", req: testkit.PosterRequest{Op: testkit.PosterOpConversations, PosterID: human, K: &kMax, MaxTotal: &mtMax}},
			{name: "poster conversations, empty: unknown poster", req: testkit.PosterRequest{Op: testkit.PosterOpConversations, PosterID: testkit.CallerUnknownPosterID}},
			{name: "poster conversations, empty: member of nothing", req: testkit.PosterRequest{Op: testkit.PosterOpConversations, PosterID: testkit.JSONLPosterID(testkit.JSONLAuthorOnlyPoster)}},
			{name: "human members", req: testkit.PosterRequest{Op: testkit.PosterOpMembers, Conversation: channelOne, HumansOnly: &yes}},
			{name: "explicit false", req: testkit.PosterRequest{Op: testkit.PosterOpMembers, Conversation: channelOne, HumansOnly: &no}},
			{name: "conversation members, populated", req: testkit.PosterRequest{Op: testkit.PosterOpMembers, Conversation: channelOne}},
			{name: "conversation members, largest k and max_total", req: testkit.PosterRequest{Op: testkit.PosterOpMembers, Conversation: channelOne, K: &kMax, MaxTotal: &mtMax}},
			{name: "conversation members, empty: nonexistent conversation", req: testkit.PosterRequest{Op: testkit.PosterOpMembers, Conversation: testkit.MembershipNonexistentConversationRef}},
			{name: "conversation members, a conversation the bot cannot see", req: testkit.PosterRequest{Op: testkit.PosterOpMembers, Conversation: testkit.JSONLConversationRef(testkit.MembershipBotOneNonMemberConversation)}},
		}
		for _, c := range callers {
			for _, rd := range reads {
				t.Run(c.name+"/"+rd.name, func(t *testing.T) {
					t.Parallel()
					ctx := membershipStepCtx(t)
					want := membershipKeysFor(m, rd.req, c.scope)
					results := d.Posters(t, ctx, rd.req, c.caller)
					if err := testkit.CheckPosterEquivalence(results); err != nil {
						t.Errorf("%s: %v", rd.name, err)
					}
					for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
						r := results[surface]
						if r.Rejected() {
							t.Fatalf("%s: rejected: %s", surface, r.ErrText)
						}
						if got := r.MembershipKeys(); !slices.Equal(got, want) {
							t.Errorf("%s entries %q; want %q", surface, got, want)
						}
						if hasMore, overrun, _ := r.MembershipPaging(); hasMore || overrun || r.NextCursor() != "" {
							t.Errorf("%s has_more %v, more_beyond_budget %v, cursor %q; want a final page", surface, hasMore, overrun, r.NextCursor())
						}
						assertMembershipKeys(t, surface, rd.req.Op, r.Output, rd.req.HumansOnly != nil && *rd.req.HumansOnly)
					}
					if rd.req.Op == testkit.PosterOpConversations {
						if got, w := testkit.PosterConversationEntries(results[testkit.StatusSurfaceCLI].ConversationsPage), m.ExpectedPosterConversations(rd.req.PosterID, c.scope); !reflect.DeepEqual(got, w) {
							t.Errorf("entries %+v; want %+v", got, w)
						}
					} else {
						native := strings.TrimPrefix(rd.req.Conversation, testkit.JSONLInstance+":")
						if got, w := testkit.ConversationMemberEntries(results[testkit.StatusSurfaceCLI].MembersPage), m.ExpectedConversationMembers(native, c.scope, rd.req.HumansOnly != nil && *rd.req.HumansOnly); !reflect.DeepEqual(got, w) {
							t.Errorf("entries %+v; want %+v", got, w)
						}
					}
					if strings.HasSuffix(rd.name, ", populated") {
						// AC 4: the parity paste.
						op, err := testkit.PosterOperationFor(rd.req.Op)
						if err != nil {
							t.Fatal(err)
						}
						t.Logf("recall %s --json as %s:\n%s", strings.Join(op.Command, " "), c.name, results[testkit.StatusSurfaceCLI].Output)
						t.Logf("%s as %s:\n%s", op.Tool, c.name, results[testkit.StatusSurfaceMCP].Output)
					}
				})
			}
		}
	})

	k := membershipParityK
	chains := []testkit.PosterRequest{
		{Op: testkit.PosterOpConversations, PosterID: human, K: &k},
		{Op: testkit.PosterOpMembers, Conversation: channelOne, K: &k},
	}

	t.Run("cursor from one surface resumes on the other", func(t *testing.T) {
		for _, c := range callers {
			for _, req := range chains {
				want := membershipKeysFor(m, req, c.scope)
				if len(want) <= k {
					t.Fatalf("premise: %s %s reaches %d entries; the chain needs more than k=%d", c.name, req.Op, len(want), k)
				}
				for _, dir := range []struct{ from, to string }{
					{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP},
					{testkit.StatusSurfaceMCP, testkit.StatusSurfaceCLI},
				} {
					t.Run(c.name+"/"+string(req.Op)+"/"+dir.from+" to "+dir.to, func(t *testing.T) {
						t.Parallel()
						ctx := membershipStepCtx(t)
						p1 := d.PosterOn(t, ctx, dir.from, req, c.caller)
						if p1.NextCursor() == "" {
							t.Fatalf("%s page 1 has no cursor: %s%s", dir.from, p1.Output, p1.ErrText)
						}
						next := testkit.PosterRequest{Op: req.Op, Cursor: p1.NextCursor()}
						native := d.PosterOn(t, ctx, dir.from, next, c.caller)
						resumed := d.PosterOn(t, ctx, dir.to, next, c.caller)
						if err := testkit.CheckPosterEquivalence(map[string]testkit.PosterResult{
							dir.from + " native page 2": native, dir.to + " resumed page 2": resumed,
						}); err != nil {
							t.Error(err)
						}
						if got, w := native.MembershipKeys(), want[k:min(2*k, len(want))]; !slices.Equal(got, w) {
							t.Errorf("native page 2 = %s%s; want entries %q", native.Output, native.ErrText, w)
						}
					})
				}
			}
		}
	})

	t.Run("chains alternating surfaces deliver each entry once in order", func(t *testing.T) {
		k1 := 1
		for _, c := range callers {
			for _, req := range chains {
				for _, first := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
					t.Run(c.name+"/"+string(req.Op)+"/from "+first, func(t *testing.T) {
						t.Parallel()
						ctx := membershipStepCtx(t)
						surfaces := []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP}
						if first == testkit.StatusSurfaceMCP {
							slices.Reverse(surfaces)
						}
						req := req
						req.K = &k1
						pages := d.PosterPages(t, ctx, req, c.caller, surfaces...)
						var got []string
						for i, p := range pages {
							if p.Rejected() {
								t.Fatalf("page %d rejected: %s", i+1, p.ErrText)
							}
							got = append(got, p.MembershipKeys()...)
						}
						if want := membershipKeysFor(m, req, c.scope); !slices.Equal(got, want) {
							t.Errorf("chain delivered %q; want %q", got, want)
						}
						if hasMore, overrun, _ := pages[len(pages)-1].MembershipPaging(); hasMore || overrun {
							t.Errorf("last page has_more %v, more_beyond_budget %v; want false, false", hasMore, overrun)
						}
					})
				}
			}
		}
	})

	t.Run("chain cut by the budget", func(t *testing.T) {
		for _, req := range chains {
			t.Run(string(req.Op), func(t *testing.T) {
				t.Parallel()
				ctx := membershipStepCtx(t)
				all := membershipKeysFor(m, req, testkit.MembershipScopeAll())
				budget := k + 1
				req := req
				req.MaxTotal = &budget
				pages := d.PosterPages(t, ctx, req, d.Admin(), testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP)
				var got []string
				for _, p := range pages {
					got = append(got, p.MembershipKeys()...)
				}
				if !slices.Equal(got, all[:budget]) {
					t.Errorf("budget chain delivered %q; want %q", got, all[:budget])
				}
				last := pages[len(pages)-1]
				if hasMore, overrun, _ := last.MembershipPaging(); hasMore || !overrun || last.NextCursor() != "" {
					t.Errorf("terminal page has_more %v, more_beyond_budget %v, cursor %q; want false, true, none", hasMore, overrun, last.NextCursor())
				}
			})
		}
	})

	t.Run("errors", func(t *testing.T) {
		yes, no := true, false
		zero, neg, over, malformedID, malformedRef := 0, -1, core.MaxK+1, testkit.CallerMalformedPosterID, testkit.MembershipMalformedConversationRef
		bot := callers[1].caller
		convErr := func(req core.PosterConversationsRequest) string {
			return core.ValidatePosterConversationsRequest(req).Error()
		}
		memErr := func(req core.ConversationMembersRequest) string {
			return core.ValidateConversationMembersRequest(req).Error()
		}
		cursorCtx := membershipStepCtx(t)
		convFirst := d.PosterOn(t, cursorCtx, testkit.StatusSurfaceCLI, chains[0], bot)
		memFirst := d.PosterOn(t, cursorCtx, testkit.StatusSurfaceCLI, chains[1], bot)
		convCursor, memCursor := convFirst.NextCursor(), memFirst.NextCursor()
		if convCursor == "" || memCursor == "" {
			t.Fatalf("premise: a chain issued no cursor (poster conversations %q, conversation members %q); first pages: conversations exit %d stderr %q stdout %q, members exit %d stderr %q stdout %q",
				convCursor, memCursor, convFirst.ExitCode, convFirst.ErrText, convFirst.Output, memFirst.ExitCode, memFirst.ErrText, memFirst.Output)
		}
		conv := func(r testkit.PosterRequest) testkit.PosterRequest { r.Op = testkit.PosterOpConversations; return r }
		mem := func(r testkit.PosterRequest) testkit.PosterRequest { r.Op = testkit.PosterOpMembers; return r }
		cases := []struct {
			name      string
			req       testkit.PosterRequest
			want      string
			offenders []string
		}{
			{"poster conversations: k zero", conv(testkit.PosterRequest{PosterID: human, K: &zero}), convErr(core.PosterConversationsRequest{PosterID: &human, K: &zero}), nil},
			{"poster conversations: k negative", conv(testkit.PosterRequest{PosterID: human, K: &neg}), convErr(core.PosterConversationsRequest{PosterID: &human, K: &neg}), nil},
			{"poster conversations: k above the maximum", conv(testkit.PosterRequest{PosterID: human, K: &over}), convErr(core.PosterConversationsRequest{PosterID: &human, K: &over}), nil},
			{"poster conversations: max_total zero", conv(testkit.PosterRequest{PosterID: human, MaxTotal: &zero}), convErr(core.PosterConversationsRequest{PosterID: &human, MaxTotal: &zero}), nil},
			{"poster conversations: max_total negative", conv(testkit.PosterRequest{PosterID: human, MaxTotal: &neg}), convErr(core.PosterConversationsRequest{PosterID: &human, MaxTotal: &neg}), nil},
			{"poster conversations: malformed poster ID", conv(testkit.PosterRequest{PosterID: malformedID}), convErr(core.PosterConversationsRequest{PosterID: &malformedID}), nil},
			{"poster conversations: poster ID missing", conv(testkit.PosterRequest{}), convErr(core.PosterConversationsRequest{}), nil},
			{"poster conversations: cursor with the poster ID", conv(testkit.PosterRequest{Cursor: convCursor, PosterID: human}), "", []string{string(core.PosterParamPosterID)}},
			{"poster conversations: cursor with every fresh parameter", conv(testkit.PosterRequest{Cursor: convCursor, PosterID: human, K: &zero, MaxTotal: &zero}),
				"", []string{string(core.PosterParamPosterID), string(core.PosterParamK), string(core.PosterParamMaxTotal)}},
			{"conversation members: k zero", mem(testkit.PosterRequest{Conversation: channelOne, K: &zero}), memErr(core.ConversationMembersRequest{Conversation: &channelOne, K: &zero}), nil},
			{"conversation members: k negative", mem(testkit.PosterRequest{Conversation: channelOne, K: &neg}), memErr(core.ConversationMembersRequest{Conversation: &channelOne, K: &neg}), nil},
			{"conversation members: k above the maximum", mem(testkit.PosterRequest{Conversation: channelOne, K: &over}), memErr(core.ConversationMembersRequest{Conversation: &channelOne, K: &over}), nil},
			{"conversation members: max_total zero", mem(testkit.PosterRequest{Conversation: channelOne, MaxTotal: &zero}), memErr(core.ConversationMembersRequest{Conversation: &channelOne, MaxTotal: &zero}), nil},
			{"conversation members: max_total negative", mem(testkit.PosterRequest{Conversation: channelOne, MaxTotal: &neg}), memErr(core.ConversationMembersRequest{Conversation: &channelOne, MaxTotal: &neg}), nil},
			{"conversation members: malformed reference", mem(testkit.PosterRequest{Conversation: malformedRef}), memErr(core.ConversationMembersRequest{Conversation: &malformedRef}), nil},
			{"conversation members: reference missing", mem(testkit.PosterRequest{}), memErr(core.ConversationMembersRequest{}), nil},
			{"conversation members: cursor with true", mem(testkit.PosterRequest{Cursor: memCursor, HumansOnly: &yes}), "", []string{string(core.PosterParamHumansOnly)}},
			{"conversation members: cursor with false", mem(testkit.PosterRequest{Cursor: memCursor, HumansOnly: &no}), "", []string{string(core.PosterParamHumansOnly)}},
			{"conversation members: cursor with k", mem(testkit.PosterRequest{Cursor: memCursor, K: &zero}), "", []string{string(core.PosterParamK)}},
			{"conversation members: cursor with the reference and max_total", mem(testkit.PosterRequest{Cursor: memCursor, Conversation: channelOne, MaxTotal: &zero}),
				"", []string{string(core.PosterParamConversation), string(core.PosterParamMaxTotal)}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				results := d.Posters(t, membershipStepCtx(t), tc.req, bot)
				if err := testkit.CheckPosterEquivalence(results); err != nil {
					t.Errorf("%v", err)
				}
				for surface, r := range results {
					text, rejected, err := testkit.PosterCanonical(r)
					if err != nil || !rejected {
						t.Fatalf("%s: rejected %v, err %v (output %s)", surface, rejected, err, r.Output)
					}
					if tc.want != "" && text != tc.want {
						t.Errorf("%s canonical text %q; want %q", surface, text, tc.want)
					}
					if tc.offenders != nil && !strings.HasSuffix(text, "remove: "+strings.Join(tc.offenders, ", ")) {
						t.Errorf("%s canonical text %q does not name offenders %q", surface, text, tc.offenders)
					}
				}
			})
		}
	})

	t.Run("no query_log row", func(t *testing.T) {
		after, err := testkit.ReadQueryLogStateDir(membershipStepCtx(t), d.StateDir)
		if err != nil {
			t.Fatalf("read query_log: %v", err)
		}
		if len(after) != len(logBefore) {
			t.Errorf("membership reads moved the query_log row count from %d to %d; want no row", len(logBefore), len(after))
		}
	})
}

// TestPosterSurfaceParity_MembershipServedWhileQueriesAreNot serves the
// membership reads with the embedder and the chunker down, and then
// with an upgrade row seeded too (served whenever the database
// is readable), as admin and as an accepted bot: each read is accepted
// and byte-identical across surfaces, with the expected entries, while
// status reports the query and ingest paths not operational. Each
// subtest bounds its reads with its own membershipStepCtx.
func TestPosterSurfaceParity_MembershipServedWhileQueriesAreNot(t *testing.T) {
	t.Parallel()
	tei := testkit.StartFakeTEIServer(t)
	tei.SetHealthy(false)
	llama := testkit.StartFakeLlamaServer(t)
	llama.SetHealthy(false)
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
	d.SetEnv(t,
		config.EmbedderEnvVar+"=", // the TEI tier, over the down fake
		config.TEIEndpointEnvVar+"="+tei.URL,
		config.LLMEndpointEnvVar+"="+llama.URL,
	)
	d.Start(t)
	m := testkit.StatusFixtureMemberships()
	reads := []testkit.PosterRequest{
		{Op: testkit.PosterOpConversations, PosterID: testkit.JSONLPosterID(testkit.JSONLHuman)},
		{Op: testkit.PosterOpMembers, Conversation: testkit.JSONLConversationRef(testkit.JSONLChannelOne)},
	}
	served := func(t *testing.T) {
		for _, c := range membershipParityCallers(d) {
			for _, req := range reads {
				t.Run(c.name+"/"+string(req.Op), func(t *testing.T) {
					results := d.Posters(t, membershipStepCtx(t), req, c.caller)
					if err := testkit.CheckPosterEquivalence(results); err != nil {
						t.Error(err)
					}
					for s, r := range results {
						if r.Rejected() {
							t.Fatalf("%s: refused: %s", s, r.ErrText)
						}
						if got, want := r.MembershipKeys(), membershipKeysFor(m, req, c.scope); !slices.Equal(got, want) {
							t.Errorf("%s entries %q; want %q", s, got, want)
						}
					}
				})
			}
		}
	}
	notOperational := func(t *testing.T, upgrade bool) {
		t.Helper()
		ctx := membershipStepCtx(t)
		st, err := untilProbesAnswer(t, ctx, func() (availability.Status, error) {
			return testkit.RunMCPStatusCaller(ctx, d.Serve, d.Admin())
		}, func(st availability.Status, err error) string {
			if err != nil {
				return ""
			}
			if upgrade {
				return statusesSign(map[string]availability.Status{testkit.StatusSurfaceMCP: st}, upgradeBlockMissing)
			}
			return probeTimeoutSign(st)
		})
		if err != nil {
			t.Fatalf("status: %v", err)
		}
		if st.Query.State == availability.StateOperational || st.Ingest.State == availability.StateOperational || (st.Upgrade != nil) != upgrade {
			t.Fatalf("premise: query %s (%s), ingest %s (%s), upgrade %v; want both paths not operational, upgrade in progress %v",
				st.Query.State, st.Query.Reason, st.Ingest.State, st.Ingest.Reason, st.Upgrade != nil, upgrade)
		}
	}

	t.Run("embedder_and_chunker_down", func(t *testing.T) {
		notOperational(t, false)
		served(t)
	})
	d.SeedUpgrade(t, 1, 2)
	t.Run("upgrade_in_progress_too", func(t *testing.T) {
		notOperational(t, true)
		served(t)
	})
}

// The membership seed supplies interleaved humans, bots and unknowns and
// enough human members for continuation on both surfaces.
func TestPosterSurfaceParity_MembershipHumansOnlyChain(t *testing.T) {
	t.Parallel()
	h := testkit.OpenEmptyStore(t)
	testkit.SeedMemberships(t, h.Store)
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	// As in PreparePosterPagingState, name both persisted instances and
	// use absent sources so connector cycles cannot change the seeded rows.
	absent := t.TempDir()
	connectors := testkit.ConnectorsMulti(
		filepath.Join(absent, testkit.MembershipSeedInstance+".jsonl"),
		filepath.Join(absent, testkit.MembershipSeedInstanceOther+".jsonl"),
		filepath.Join(absent, testkit.ConnectorsInstanceDisabled+".jsonl"),
	)
	srv, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir: h.StateDir, Connectors: &connectors,
		Visibility: ptr(testkit.VisibilityDisabled()),
	})
	if err != nil {
		t.Fatal(err)
	}
	yes, k := true, 2
	caller := testkit.CallerLiteral(testkit.MembershipSeedBotID)
	for _, first := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
		t.Run(first, func(t *testing.T) {
			req := testkit.PosterRequest{Op: testkit.PosterOpMembers, Conversation: testkit.MembershipSeedCommonsRef, HumansOnly: &yes, K: &k}
			var ids []string
			for i := 0; i < 2; i++ {
				ctx := membershipStepCtx(t)
				cli, err := testkit.RunCLIPosterCaller(ctx, srv, req, caller)
				if err != nil {
					t.Fatal(err)
				}
				mcp, err := testkit.RunMCPPosterCaller(ctx, srv, req, caller)
				if err != nil {
					t.Fatal(err)
				}
				if err := testkit.CheckPosterEquivalence(map[string]testkit.PosterResult{testkit.StatusSurfaceCLI: cli, testkit.StatusSurfaceMCP: mcp}); err != nil {
					t.Fatal(err)
				}
				for _, r := range []testkit.PosterResult{cli, mcp} {
					if r.Rejected() {
						t.Fatalf("refused: %s", r.ErrText)
					}
					assertMembershipKeys(t, r.Surface, req.Op, r.Output, true)
				}
				chosen := cli
				if (i == 0 && first == testkit.StatusSurfaceMCP) || (i == 1 && first == testkit.StatusSurfaceCLI) {
					chosen = mcp
				}
				ids = append(ids, chosen.MembershipKeys()...)
				hasMore, beyond, _ := chosen.MembershipPaging()
				if hasMore != (i == 0) || beyond {
					t.Fatalf("page %d paging: more=%v beyond=%v", i, hasMore, beyond)
				}
				req = testkit.PosterRequest{Op: req.Op, Cursor: chosen.NextCursor()}
			}
			if !slices.Equal(ids, testkit.MembershipSeedCommonsHumanIDs) {
				t.Errorf("chain = %v; want %v", ids, testkit.MembershipSeedCommonsHumanIDs)
			}
		})
	}
}
