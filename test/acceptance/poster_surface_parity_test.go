package acceptance

// Poster read parity between the CLI and MCP (SR-8.1, SR-18.5; Epic 11
// AC 1): `recall poster list|get` and recall_poster_list|get take the
// same parameters under the SR-8.1 names, and return byte-identical
// results and the same error texts, apart from the per-surface
// conventions of the testkit poster runners (testkit/posterrunner.go).
//
// Covered here, through one serve of the testkit poster-paging fixture
// as a connector deployment (connectorServeEnv's fake sidecars):
//
//   - name pins: the SR-8.1 table, stated here, against the runners'
//     name table, each command's --help flags and positional, and each
//     tool's schema properties;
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
// The tables are keyed by operation, so later operations (Epics 14 and
// 16) add rows. Not covered here: per-surface offender naming and
// classification (cmd/recall, internal/mcp), the core's paging and
// filter semantics (internal/core, internal/store), the operation
// binding of cursors (cross_surface_cursor_test.go) and the open-records
// rows (poster_open_records_test.go).

import (
	"context"
	"math"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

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
	srv, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: st.StateDir, Env: env, Connectors: &st.Connectors})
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

// posterSR81 is the SR-8.1 name table for this Epic's operations,
// stated independently of testkit: CLI command, tool, and each
// parameter's CLI spelling (flag, or positional usage) and MCP name.
var posterSR81 = []struct {
	op      testkit.PosterOp
	command string
	tool    string
	params  [][2]string
}{
	{testkit.PosterOpList, "poster list", "recall_poster_list", [][2]string{
		{"--bot", "bot"}, {"--source", "source"}, {"--include-gone", "include_gone"},
		{"--k", "k"}, {"--max-total", "max_total"}, {"--cursor", "cursor"},
	}},
	{testkit.PosterOpGet, "poster get", "recall_poster_get", [][2]string{{"<poster-id>", "poster_id"}}},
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
	env := connectorServeEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), posterParityTimeout)
	defer cancel()
	srv, _ := startPosterServe(t, env)

	t.Run("names", func(t *testing.T) {
		for _, want := range posterSR81 {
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
				var wantRequired []string
				for _, p := range want.params {
					if !strings.HasPrefix(p[0], "--") {
						wantRequired = append(wantRequired, p[1])
					}
				}
				if !slices.Equal(schema.Required, wantRequired) {
					t.Errorf("%s schema required %q; want %q", want.tool, schema.Required, wantRequired)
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
					// Epic 11 AC 1: recall poster list --bot.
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
					// Epic 11 AC 1: recall poster get <testkit.ContractPosterID> --json.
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
