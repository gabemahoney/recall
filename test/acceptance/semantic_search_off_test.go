package acceptance

// Semantic-off serve lifecycle: held startup choice, message pagination,
// pre-off cursors and retained chunks, plus actual JSONL ingestion into a fresh
// off database. Topic lifecycle tests extend this file using the same config
// fixture (testkit.WithSemanticSearchConfig) and standard serve/matrix launchers.

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

func TestSemanticSearchOff_RestartAndMessageQueries(t *testing.T) {
	t.Parallel()
	for _, connector := range []bool{false, true} {
		name := "open"
		if connector {
			name = "JSONL"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var dir, text, lexicalText string
			var env []string
			var caller testkit.SurfaceCaller
			var wantLexical [][]string
			var extByID map[int64]string
			if connector {
				d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true, QueryLog: true})
				dir, env, caller = d.StateDir, d.Env, d.Admin()
				text = testkit.JSONLTokenChannelOne
				// Chunk FTS matches any query token. Each conversation folds
				// into its own chunk, so two conversations yield two pages.
				lexicalText = testkit.JSONLTokenChannelOne + " " + testkit.JSONLTokenChannelTwo
				extByID = make(map[int64]string, len(d.Items))
				for ext, it := range d.Items {
					extByID[it.ID] = ext
				}
				for _, conversation := range []string{testkit.JSONLChannelOne, testkit.JSONLChannelTwo} {
					var constituents []string
					for _, it := range d.ConversationItems(conversation) {
						constituents = append(constituents, it.ExternalID)
					}
					wantLexical = append(wantLexical, constituents)
				}
			} else {
				loaded := loadSettled(t)
				dir = loaded.StateDir
				text = testkit.TokenBeacon
				lexicalText = testkit.TokenChunkable
				extByID = testkit.ExternalIDsByInternalID(loaded)
				wantLexical = append(wantLexical, testkit.StandupChunkConstituentsInOrder)
				for _, singleton := range testkit.StandupSingletons {
					wantLexical = append(wantLexical, []string{singleton})
				}
				env = []string{config.QueryLogEnvVar + "=on"}
			}
			assertLexical := func(label string, p *core.Page) {
				t.Helper()
				if p.HasMore || p.NextCursor != nil || len(p.Results) != len(wantLexical) {
					t.Fatalf("%s lexical population: got %+v, want constituents %v", label, p, wantLexical)
				}
				for _, want := range wantLexical {
					found := false
					for _, e := range p.Results {
						if slices.Equal(testkit.EnvelopeExternalIDs(e, extByID), want) && testkit.IsChunkEnvelope(e) == (len(want) > 1) {
							found = true
						}
					}
					if !found {
						t.Fatalf("%s lexical population missing envelope %v: %+v", label, want, p.Results)
					}
				}
			}
			start := func() *testkit.ServeHarness {
				h, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: dir, Env: env})
				if err != nil {
					t.Fatal(err)
				}
				return h
			}
			h := start()
			ctx := t.Context()
			k := 1
			maxK := core.MaxK
			lexicalReq := testkit.SurfaceRequest{Text: lexicalText, Mode: "lexical", K: &maxK, Caller: caller}
			lexicalPages := map[string]*core.Page{}
			// Establish the exact fixture population, including named chunks,
			// before switching off; the same population must survive restart.
			for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
				p := servedSurfacePage(t, ctx, h, surface, lexicalReq)
				assertLexical("on/"+surface, p)
				lexicalPages["on/"+surface] = p
			}
			chains := map[string]map[string]*core.Page{}
			for _, mode := range []string{"semantic", "hybrid"} {
				chains[mode] = map[string]*core.Page{}
				for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
					p := loggedSurfacePage(t, ctx, h, surface, testkit.SurfaceRequest{Text: text, Mode: mode, K: &k, Caller: caller}, true, "")
					if p.NextCursor == nil || !p.HasMore || len(p.Results) != 1 {
						t.Fatalf("%s/%s needs a real unfinished chain: %+v", surface, mode, p)
					}
					chains[mode][surface] = p
				}
			}
			// An edit affects the next CLI invocation, but resident MCP retains on.
			testkit.WithSemanticSearchConfig(t, dir, "off", "")
			cli, err := testkit.RunCLIStatusCaller(ctx, h, caller)
			if err != nil {
				t.Fatal(err)
			}
			resident, err := testkit.RunMCPStatusCaller(ctx, h, caller)
			if err != nil {
				t.Fatal(err)
			}
			if cli.SemanticSearch == nil || resident.SemanticSearch != nil {
				t.Fatalf("config edit: CLI off=%v, resident off=%v", cli.SemanticSearch, resident.SemanticSearch)
			}
			servedSurfacePage(t, ctx, h, testkit.StatusSurfaceMCP, testkit.SurfaceRequest{Text: text, Mode: "semantic", Caller: caller})
			assertSemanticOffRefusal(t, ctx, h, testkit.StatusSurfaceCLI, testkit.SurfaceRequest{Text: text, Caller: caller}, true, "")
			if err := h.Close(); err != nil {
				t.Fatal(err)
			}
			h = start()
			for mode, pages := range chains {
				for surface, page := range pages {
					t.Run(mode+" cursor/"+surface, func(t *testing.T) {
						assertSemanticOffRefusal(t, ctx, h, surface, testkit.SurfaceRequest{Cursor: *page.NextCursor, Caller: caller}, true, *page.RequestID)
					})
				}
			}
			for _, mode := range []string{"browse", "lexical"} {
				req := testkit.SurfaceRequest{Mode: mode, K: &k, Caller: caller}
				if mode == "lexical" {
					req.Text = lexicalText
				}
				first, second := map[string]*core.Page{}, map[string]*core.Page{}
				for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
					p := loggedSurfacePage(t, ctx, h, surface, req, true, "")
					if p.NextCursor == nil || !p.HasMore || len(p.Results) != 1 {
						t.Fatalf("%s off %s needs continuation: %+v", surface, mode, p)
					}
					first[surface] = p
					second[surface] = loggedSurfacePage(t, ctx, h, surface, testkit.SurfaceRequest{Cursor: *p.NextCursor, Caller: caller}, true, *p.RequestID)
					if len(second[surface].Results) != 1 {
						t.Fatalf("%s off %s empty continuation", surface, mode)
					}
				}
				for _, pages := range []map[string]*core.Page{first, second} {
					if err := testkit.CheckEquivalence(pages, equivEpsilon); err != nil {
						t.Fatal(err)
					}
				}
			}
			for _, mode := range []string{"semantic", "hybrid", ""} {
				for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
					assertSemanticOffRefusal(t, ctx, h, surface, testkit.SurfaceRequest{Text: text, Mode: mode, Caller: caller}, true, "")
				}
			}
			for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
				p := servedSurfacePage(t, ctx, h, surface, lexicalReq)
				assertLexical("off/"+surface, p)
				lexicalPages["off/"+surface] = p
			}
			if err := testkit.CheckEquivalence(lexicalPages, equivEpsilon); err != nil {
				t.Fatal(err)
			}
			// Editing back to on still does not reload an off resident.
			testkit.WithSemanticSearchConfig(t, dir, "on", "")
			assertSemanticOffRefusal(t, ctx, h, testkit.StatusSurfaceMCP, testkit.SurfaceRequest{Text: text, Caller: caller}, true, "")
		})
	}
}

func TestSemanticSearchOff_FreshConnectorIngest(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testkit.WithSemanticSearchConfig(t, dir, "off", "")
	path := testkit.WriteJSONLSource(t, testkit.JSONLFixtureBytes(t, testkit.JSONLFixtureShrinkBefore))
	// No store or corpus loader runs before serve. Its first cycle is the
	// only producer of these messages; later cycles are kept outside the reads.
	const cycleInterval = time.Hour
	h, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir: dir, Connectors: ptr(testkit.ConnectorsSingleCycle(path, cycleInterval)),
		Visibility: ptr(testkit.VisibilityPresent("semantic-off-cycle", testkit.VisibilitySpec{
			Enforce: testkit.JSONLBool(false),
			// The cross-file interval rule also applies when enforcement is off.
			MembershipMaxAge: (2 * cycleInterval).String(),
		})),
		Secrets: &testkit.SecretsFixture{},
		Env:     []string{config.EmbedderEnvVar + "=invalid-tier"},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), testkit.ProbeBackstopTimeout)
	defer cancel()
	s := testkit.OpenStateForInspection(t, dir)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		var n int
		if err := s.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM items").Scan(&n); err != nil {
			t.Fatal(err)
		}
		st, err := testkit.RunMCPStatusCaller(ctx, h, placementAdmin(h.Secrets))
		if err != nil {
			t.Fatal(err)
		}
		if n == len(testkit.JSONLFixture(testkit.JSONLFixtureShrinkBefore).Messages()) && len(st.Connectors) == 1 && st.Connectors[0].State == "ok" {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("connector did not commit its first off cycle")
		case <-ticker.C:
		}
	}
	var storedID int64
	if err := s.DB().QueryRowContext(ctx, "SELECT id FROM items WHERE external_id = ?", testkit.JSONLExternalID(testkit.JSONLChannelOne, testkit.JSONLMsgShrinkKept)).Scan(&storedID); err != nil {
		t.Fatal(err)
	}
	pages := map[string]*core.Page{}
	for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
		pages[surface] = servedSurfacePage(t, t.Context(), h, surface, testkit.SurfaceRequest{Text: testkit.JSONLTokenChannelOne, Mode: "lexical"})
		found := false
		for _, e := range pages[surface].Results {
			if len(e.Constituents) != 1 {
				t.Fatalf("fresh off deployment created a chunk: %+v", e)
			}
			for _, c := range e.Constituents {
				found = found || c.ItemID == storedID
			}
		}
		if !found {
			t.Fatalf("%s did not find connector-ingested message", surface)
		}
	}
	if err := testkit.CheckEquivalence(pages, equivEpsilon); err != nil {
		t.Fatal(err)
	}
	statuses, err := statusUntilProbesAnswer(t, t.Context(), h, testkit.SurfaceCaller{})
	if err != nil {
		t.Fatal(err)
	}
	if err := testkit.CheckStatusEquivalence(statuses); err != nil {
		t.Fatal(err)
	}
	for surface, st := range statuses {
		if st.Ingest != (availability.PathStatus{State: availability.StateOperational}) || st.SemanticSearch == nil || st.SemanticSearch.Reason != availability.ReasonSemanticSearchOff || !slices.Equal(st.QueryModesServed, testkit.StatusQueryModesServedOff) {
			t.Fatalf("%s fresh off status: %+v", surface, st)
		}
	}
}
