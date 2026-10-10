package acceptance

// SR-8 failure-matrix row: embedder down (E14 Task 3, t3.o7w.kh.hh.jc),
// in its two rules: the open-mode rule (every mode fails together) and
// the connector-deployment rule (browse and lexical are still served,
// SR-14.4, PRD Q31).
//
// # The open-mode rule: TestStatus_EmbedderDown_Row
//
// Contract (from the ticket / SR-8 no-partial-degradation rule, which
// SR-14.4 and SR-17 keep for open mode):
//
//   - BOTH paths report not_operational with availability.ReasonEmbedderDown
//     on every surface (CLI, MCP), byte-identical reason across surfaces.
//   - EVERY query mode — semantic, hybrid, lexical, browse — refuses with
//     the exact same embedder reason string on every surface. Lexical and
//     browse do NOT need the embedder, but the SR-8 gate sits before mode
//     dispatch so a partial query surface would silently drop the semantic
//     half of a hybrid intent. This file pins the identity property with
//     dedicated per-mode assertions per the ticket.
//
// The scenario drives a real `recall serve` subprocess (testkit.StartServe)
// on an open install, wired to a FakeTEIServer with SetHealthy(false) so
// the TEI tier probe genuinely fails end-to-end (net/http round-trip →
// tei.Client.Probe → availability.ProbeEmbedder). The chunker fake stays
// healthy so the down signal is unambiguously the embedder.
//
// # The connector-deployment rule (SR-18.5, Epic 15 AC 1 to 3)
//
// TestStatus_EmbedderDown_ConnectorDeployment runs the same outage on a
// hermetic JSONL connector deployment, enforced, from the testkit
// degraded serve helper (testkit.StartDegradedDeployment: the real
// `recall serve` on the TEI tier with the FakeTEIServer's health switch
// off), its embed outage on too for the while-down reads
// (SetEmbedOutage, so /embed fails as well), reading as its accepted
// bot (testkit.DegradedAcceptedBot). One subtest per Epic acceptance
// criterion and per further property:
//
//   - AC3: status is equivalent on both surfaces (CheckStatusEquivalence,
//     the connector block's cycle stamp and the conversation rows'
//     snapshot and sync stamps aside, which serve's 1s cycle moves
//     between two reads); query and ingest are not_operational with
//     the embedder reason; the served-modes element is exactly browse
//     and lexical, and the CLI table prints its line.
//   - AC1: fresh browse and lexical are served on both surfaces with
//     equivalent, non-empty pages; lexical finds a visible conversation's
//     token, another conversation's token returns nothing, and browse
//     reaches exactly the bot's visible conversations: visibility still
//     applies while degraded. The reads make no embed request
//     (FakeTEIServer.EmbedRequests unchanged across them).
//   - AC2: semantic, hybrid and text with no mode are refused on both
//     surfaces with the embedder reason, byte-identical apart from the
//     CLI's "recall: " prefix, with no page, and with the request_id
//     placement refusal_request_id_placement_test.go pins (its assertions
//     reused unchanged).
//   - A small-page lexical chain and a browse chain are walked by cursor
//     to the end while down, each page on the other surface from the
//     last: every page served, no item twice, the union equal to the
//     one-page read, no cursor on the last page.
//   - Poster list and get by the bot, and annotate of a visible item by
//     admin, succeed on both surfaces; the bot's annotate of it is
//     refused with "admin caller required" (admin only, b.hat), as it
//     is when the embedder is up.
//   - A lexical chain spanning the outage: page 1 with the health switch
//     on, the continuation served after it is turned off.
//
// TestStatus_EmbedderDown_ConnectorDeploymentDisabled repeats the core of
// the rule once per surface pair in disabled mode (enforce: false), which
// is still a connector deployment: status lists browse and lexical as
// served, lexical is served, semantic is refused with the embedder reason.
//
// Not covered here: gate-level decisions (refused continuations,
// precedence, chunk legs, chunker down, embedder calls) are
// internal/core/query_refusal_test.go's; the element's presence per caller
// class and its rendering are the status scoping, serialization and
// CLI/MCP render tests'; ingest during the outage and the catch-up after
// it are embedder_outage_catchup_test.go's.

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit"
)

// embedderDownQueryText is the text payload for the ranked modes. Its
// content is irrelevant — every query is refused BEFORE mode dispatch —
// but keeping the constant here makes the mode table self-describing.
const embedderDownQueryText = "hello"

// TestStatus_EmbedderDown_Row exercises the whole SR-8 row in one file:
// status parity and per-mode refusal on every surface (CLI, MCP).
func TestStatus_EmbedderDown_Row(t *testing.T) {
	t.Parallel()
	// Fake TEI: SetHealthy(false) makes /info return 503, so
	// tei.Client.Probe (wired through availability.ProbeEmbedder) reports
	// down with ReasonEmbedderDown across every surface.
	tei := testkit.StartFakeTEIServer(t)
	tei.SetHealthy(false)

	// Fake llama-server stays healthy so the ingest-side chunker probe
	// agrees across surfaces and the failure is unambiguously the embedder.
	llama := testkit.StartFakeLlamaServer(t)

	// Force the TEI tier by clearing the sanitisedServeEnv fake-tier
	// default (RECALL_EMBEDDER=fake), then point RECALL_TEI_ENDPOINT at
	// the down fake so the subprocess-side embedder probe genuinely
	// fails to health-check. RECALL_LLM_ENDPOINT pins the healthy
	// llama-server so ingest-only signals stay clean.
	h := startStatusHarness(t, []string{
		config.EmbedderEnvVar + "=", // clear fake-tier default
		config.TEIEndpointEnvVar + "=" + tei.URL,
		config.LLMEndpointEnvVar + "=" + llama.URL,
	})

	ctx, cancel := context.WithTimeout(context.Background(), probeAnswerTimeout)
	defer cancel()

	// (1) Cross-surface status parity — both paths not_operational with
	// ReasonEmbedderDown on every surface, byte-identical reason. The
	// real serve and CLI keep serve's probe deadline, so status is read
	// again while a probe shows its timeout result (a database timeout
	// would hide the embedder), and the embedder reason may be bare or
	// in its timeout form (status_probe_deadline_test.go).
	statuses, err := statusUntilProbesAnswer(t, ctx, h, testkit.SurfaceCaller{})
	if err != nil {
		t.Fatalf("cross-surface Status: %v\n--- serve output ---\n%s", err, h.Output.String())
	}
	if err := testkit.CheckStatusEquivalence(statuses); err != nil {
		t.Fatalf("cross-surface divergence: %v", err)
	}
	surfaces := []string{
		testkit.StatusSurfaceCLI,
		testkit.StatusSurfaceMCP,
	}
	for _, surface := range surfaces {
		s, ok := statuses[surface]
		if !ok {
			t.Fatalf("surface %q missing from Status runner output", surface)
		}
		if s.Query.State != availability.StateNotOperational {
			t.Errorf("surface %q: query state = %q; want %q",
				surface, s.Query.State, availability.StateNotOperational)
		}
		if !reasonOrItsTimeout(s.Query.Reason, availability.ReasonEmbedderDown) {
			t.Errorf("surface %q: query reason = %q; want %q, bare or in its timeout form",
				surface, s.Query.Reason, availability.ReasonEmbedderDown)
		}
		if s.Ingest.State != availability.StateNotOperational {
			t.Errorf("surface %q: ingest state = %q; want %q",
				surface, s.Ingest.State, availability.StateNotOperational)
		}
		if !reasonOrItsTimeout(s.Ingest.Reason, availability.ReasonEmbedderDown) {
			t.Errorf("surface %q: ingest reason = %q; want %q, bare or in its timeout form",
				surface, s.Ingest.Reason, availability.ReasonEmbedderDown)
		}
	}

	// (2) Per-mode refusal on every surface. The identity property is
	// asserted by walking a shared mode table and matching the SAME
	// reason constant across CLI and MCP for every mode.
	//
	// Mode table is intentionally explicit — the ticket calls out
	// "EXPLICIT dedicated assertions that lexical and browse also fail
	// with the embedder reason", so per-mode subtests carry those
	// names in the failure output.
	modes := []struct {
		name string // subtest label; also the wire mode string
		req  testkit.SurfaceRequest
	}{
		{
			name: "semantic",
			req:  testkit.SurfaceRequest{Text: embedderDownQueryText, Mode: "semantic"},
		},
		{
			name: "hybrid",
			req:  testkit.SurfaceRequest{Text: embedderDownQueryText, Mode: "hybrid"},
		},
		{
			// Lexical does NOT touch the embedder, but the SR-8 gate
			// sits BEFORE mode dispatch — the whole query path is
			// refused when the embedder is down. This subtest pins
			// that no-partial-degradation rule.
			name: "lexical",
			req:  testkit.SurfaceRequest{Text: embedderDownQueryText, Mode: "lexical"},
		},
		{
			// Browse does NOT touch the embedder either. Same SR-8
			// no-partial-degradation rule as lexical.
			name: "browse",
			req:  testkit.SurfaceRequest{Mode: "browse"},
		},
	}

	// Subtests run sequentially: each takes ~1-3s (CLI subprocess is
	// the long tail), 8 subtests total. Parallel subtests would race
	// the outer function's ctx cancel (fired by t.Cleanup on return);
	// the epic gate's 600s timeout comfortably covers a serial pass
	// and the failure output stays readable.
	for _, m := range modes {
		m := m
		t.Run("cli_"+m.name, func(t *testing.T) {
			runCtx, runCancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer runCancel()
			_, err := testkit.RunCLI(runCtx, h, m.req)
			assertRefusedWithEmbedderReason(t, testkit.StatusSurfaceCLI, m.name, err)
		})
		t.Run("mcp_"+m.name, func(t *testing.T) {
			runCtx, runCancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer runCancel()
			_, err := testkit.RunMCP(runCtx, h, m.req)
			assertRefusedWithEmbedderReason(t, testkit.StatusSurfaceMCP, m.name, err)
		})
	}
}

// assertRefusedWithEmbedderReason pins the identity property: the caller's
// surface returned an error and that error mentions the exact
// availability.ReasonEmbedderDown constant. Substring match is deliberate
// — CLI wraps stderr, MCP wraps tool text — but every surface's error
// path MUST carry the reason constant verbatim.
func assertRefusedWithEmbedderReason(t *testing.T, surface, mode string, err error) {
	t.Helper()
	if err == nil {
		t.Fatalf("surface %q mode %q: expected refusal, got success (SR-8 no-partial-degradation)",
			surface, mode)
	}
	if !strings.Contains(err.Error(), availability.ReasonEmbedderDown) {
		t.Errorf("surface %q mode %q: error %q does not contain reason %q",
			surface, mode, err.Error(), availability.ReasonEmbedderDown)
	}
}

// ---------------------------------------------------------------------
// The connector-deployment rule
// ---------------------------------------------------------------------

const (
	// degradedStepTimeout bounds one step: a read or status on both
	// surfaces, a chain walk, a wait. Each step owns its context.
	degradedStepTimeout = 2 * time.Minute

	// degradedFlipDeadline bounds the wait for status to show a flip of
	// the health switch. The probe runs on every status and query, so the
	// first read after the flip normally shows it; the margin is for a
	// loaded host under -race.
	degradedFlipDeadline = 30 * time.Second

	// degradedPollInterval is the pause between two polls.
	degradedPollInterval = 200 * time.Millisecond

	// degradedChainK is a chain's page size: one envelope a page, so the
	// accepted bot's lexical chain (one chunk envelope per visible
	// conversation, each conversation's matching messages folded into
	// it) and its browse chain (one envelope per message) span several
	// pages.
	degradedChainK = 1

	// degradedSinglePageK holds every result of the fixture in one page.
	degradedSinglePageK = 100

	// degradedMaxPages caps a chain walk.
	degradedMaxPages = 32

	// degradedEpsilon is the cross-surface score tolerance.
	degradedEpsilon = 1e-9
)

// startDegraded starts a degraded connector deployment over tei (the
// caller's, so it can set the embed outage first) and a fresh healthy
// chunker fake, enforced unless disabled.
func startDegraded(t *testing.T, tei *testkit.FakeTEIServer, disabled bool) *testkit.DegradedDeployment {
	t.Helper()
	return testkit.StartDegradedDeployment(t, testkit.DegradedDeploymentOptions{
		TEI:      tei,
		Llama:    testkit.StartFakeLlamaServer(t),
		Disabled: disabled,
	})
}

// stepContext is one step's context, cancelled when t ends.
func stepContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), degradedStepTimeout)
	t.Cleanup(cancel)
	return ctx
}

// degradedChainText is the lexical chains' text: every token the
// accepted bot may reach, so the chunk leg matches each visible
// conversation's chunk.
func degradedChainText() string {
	return strings.Join(testkit.DegradedAcceptedBot.VisibleTokens(), " ")
}

// degradedRequest is a read of mode by c at page size k: browse with no
// text, any other mode (the unspecified one included) with text.
func degradedRequest(mode coretype.RetrievalMode, text string, k int, c testkit.SurfaceCaller) testkit.SurfaceRequest {
	req := testkit.SurfaceRequest{Mode: string(mode), K: &k, Caller: c}
	if mode != coretype.RetrievalModeBrowse {
		req.Text = text
	}
	return req
}

// withoutCycleStamps returns st with the stamps serve's 1s cycle moves
// between the CLI and the MCP read cleared: each connector's last
// successful cycle and, on each conversation row, the membership
// snapshot's last attempt and last success and the last sync (every
// cycle snapshots and syncs every conversation, embedder down or not).
// Nothing else in those blocks moves; the snapshot age compares within
// StatusAgeTolerance as CheckStatusEquivalence applies it.
func withoutCycleStamps(st availability.Status) availability.Status {
	st.Connectors = slices.Clone(st.Connectors)
	for i := range st.Connectors {
		st.Connectors[i].LastSuccessfulCycleAt = nil
	}
	st.Conversations = slices.Clone(st.Conversations)
	for i := range st.Conversations {
		row := &st.Conversations[i]
		row.Snapshot.LastAttemptAt = nil
		row.Snapshot.LastSuccessfulAt = nil
		row.LastSyncAt = nil
	}
	return st
}

// degradedStatus reads status declaring c on both surfaces and requires
// them equivalent (CheckStatusEquivalence, the cycle's stamps aside).
// The real serve and CLI keep serve's probe deadline, so status is read
// again while either surface shows a probe's timeout result, the
// connector block left out by a connector health read past it included
// (the deployment's one enabled instance is always in the block); see
// status_probe_deadline_test.go.
func degradedStatus(t *testing.T, ctx context.Context, d *testkit.DegradedDeployment, c testkit.SurfaceCaller) map[string]availability.Status {
	t.Helper()
	sts, _ := untilProbesAnswer(t, ctx, func() (map[string]availability.Status, error) {
		return d.Status(t, ctx, c), nil
	}, func(sts map[string]availability.Status, _ error) string {
		return statusesSign(sts, connectorBlockMissing)
	})
	if len(sts) != len(matrixSurfaces) {
		t.Fatalf("status came back on %d surfaces; want %d", len(sts), len(matrixSurfaces))
	}
	for s, st := range sts {
		sts[s] = withoutCycleStamps(st)
	}
	if err := testkit.CheckStatusEquivalence(sts); err != nil {
		t.Errorf("status: %v", err)
	}
	return sts
}

// assertDegradedStatus checks the degraded rule's status on every
// surface (from degradedStatus): query and ingest not_operational with
// the embedder reason, bare or in its timeout form, and browse and
// lexical listed as served.
func assertDegradedStatus(t *testing.T, sts map[string]availability.Status) {
	t.Helper()
	for s, st := range sts {
		if st.Query.State != availability.StateNotOperational || !reasonOrItsTimeout(st.Query.Reason, availability.ReasonEmbedderDown) {
			t.Errorf("%s: query %+v; want %q with reason %q, bare or in its timeout form", s, st.Query, availability.StateNotOperational, availability.ReasonEmbedderDown)
		}
		if st.Ingest.State != availability.StateNotOperational || !reasonOrItsTimeout(st.Ingest.Reason, availability.ReasonEmbedderDown) {
			t.Errorf("%s: ingest %+v; want %q with reason %q, bare or in its timeout form", s, st.Ingest, availability.StateNotOperational, availability.ReasonEmbedderDown)
		}
		if !slices.Equal(st.QueryModesServed, testkit.StatusQueryModesServedDegraded) {
			t.Errorf("%s: %s %q; want %q", s, testkit.StatusFieldQueryModesServed, st.QueryModesServed, testkit.StatusQueryModesServedDegraded)
		}
	}
}

// waitQueryState polls status declaring c until the query path is in
// state on both surfaces, up to degradedFlipDeadline.
func waitQueryState(t *testing.T, ctx context.Context, d *testkit.DegradedDeployment, c testkit.SurfaceCaller, state availability.PathState) {
	t.Helper()
	deadline := time.Now().Add(degradedFlipDeadline)
	for {
		sts := d.Status(t, ctx, c)
		reached := len(sts) == len(matrixSurfaces)
		for _, st := range sts {
			reached = reached && st.Query.State == state
		}
		if reached {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("query path not %q on both surfaces within %s; last %+v", state, degradedFlipDeadline, sts)
		}
		time.Sleep(degradedPollInterval)
	}
}

// servedPages runs req on both surfaces and requires a served page from
// each, the two equivalent (CheckEquivalence).
func servedPages(t *testing.T, ctx context.Context, d *testkit.DegradedDeployment, what string, req testkit.SurfaceRequest) map[string]*core.Page {
	t.Helper()
	pages := map[string]*core.Page{}
	for s, o := range d.Query(t, ctx, req) {
		pages[s] = requirePage(t, what, o)
	}
	if len(pages) != len(matrixSurfaces) {
		t.Fatalf("%s came back on %d surfaces; want %d", what, len(pages), len(matrixSurfaces))
	}
	if err := testkit.CheckEquivalence(pages, degradedEpsilon); err != nil {
		t.Errorf("%s: %v", what, err)
	}
	return pages
}

// assertEmbedderRefusal checks that outs (both surfaces) are the
// availability refusal: refused with no page or payload, the reason
// byte-identical across surfaces apart from the CLI's prefix, and the
// request_id placed as refusal_request_id_placement_test.go pins.
func assertEmbedderRefusal(t *testing.T, what string, outs map[string]testkit.MatrixOutcome) {
	t.Helper()
	want := availability.ReasonEmbedderDown
	cli, okCLI := outs[testkit.StatusSurfaceCLI]
	mcp, okMCP := outs[testkit.StatusSurfaceMCP]
	if !okCLI || !okMCP {
		t.Fatalf("%s came back on %d surfaces; want both", what, len(outs))
	}
	for _, o := range []testkit.MatrixOutcome{cli, mcp} {
		if !o.Refused || o.Page != nil {
			t.Fatalf("%s on %s: refused %v with page %v; want a refusal and no page", what, o.Surface, o.Refused, o.Page != nil)
		}
	}
	if cli.CLI.Stdout != "" {
		t.Errorf("%s on cli: stdout %q; want nothing beside the refusal", what, cli.CLI.Stdout)
	}
	if mcp.MCP.StructuredContent != nil {
		t.Errorf("%s on mcp: structured content beside the refusal", what)
	}
	if cli.Text != want {
		t.Errorf("%s on cli: refusal %q; want %q after the %q prefix", what, cli.Text, want, testkit.CLIRefusalPrefix)
	}
	if reason, _, _ := strings.Cut(mcp.Text, mcpRequestIDLineSep); reason != cli.Text {
		t.Errorf("%s: mcp reason %q differs from cli %q", what, reason, cli.Text)
	}
	stderr := []byte(cli.CLI.Stderr)
	assertCLIRefusalReasonBytes(t, stderr, want)
	assertCLIRequestIDLinePresent(t, stderr, want)
	assertMCPRefusalReasonAndAdjacentID(t, mcp.MCP, want)
}

// walkAcross runs req on surface first and replays each page's cursor
// on the other surface from the page before, until a page reports no
// more. Every page must be served.
func walkAcross(t *testing.T, ctx context.Context, d *testkit.DegradedDeployment, first string, req testkit.SurfaceRequest) []*core.Page {
	t.Helper()
	surface := first
	var pages []*core.Page
	for len(pages) < degradedMaxPages {
		p := requirePage(t, fmt.Sprintf("chain page %d", len(pages)+1), matrixQuery(t, ctx, d.MatrixDeployment, surface, req))
		pages = append(pages, p)
		if !p.HasMore || p.NextCursor == nil {
			return pages
		}
		req = testkit.SurfaceRequest{Cursor: *p.NextCursor, Caller: req.Caller}
		surface = other(surface)
	}
	t.Fatalf("chain longer than %d pages", degradedMaxPages)
	return nil
}

// assertChain checks a walked chain against the one-page read whole:
// more than one page, no item twice, no empty page, has_more and a
// cursor on every page but the last and on neither there, and the union
// of the pages' items equal to whole's.
func assertChain(t *testing.T, what string, pages []*core.Page, whole *core.Page) {
	t.Helper()
	if len(pages) < 2 {
		t.Fatalf("%s: %d page(s); want a chain of several (premise)", what, len(pages))
	}
	seen := map[int64]bool{}
	for i, p := range pages {
		last := i == len(pages)-1
		if len(p.Results) == 0 {
			t.Errorf("%s page %d is empty", what, i+1)
		}
		if p.HasMore == last || (p.NextCursor == nil) != last {
			t.Errorf("%s page %d of %d: has_more %v, cursor present %v; want both on every page but the last", what, i+1, len(pages), p.HasMore, p.NextCursor != nil)
		}
		for _, env := range p.Results {
			for _, c := range env.Constituents {
				if seen[c.ItemID] {
					t.Errorf("%s: item %d delivered twice", what, c.ItemID)
				}
				seen[c.ItemID] = true
			}
		}
	}
	if want := constituentIDs(whole); !maps.Equal(seen, want) {
		t.Errorf("%s: chain reached items %v; want the one-page read's %v", what, slices.Sorted(maps.Keys(seen)), slices.Sorted(maps.Keys(want)))
	}
}

// TestStatus_EmbedderDown_ConnectorDeployment is the connector-deployment
// row (see the file comment): an enforced JSONL connector deployment with
// the embedder down, read by its accepted bot.
func TestStatus_EmbedderDown_ConnectorDeployment(t *testing.T) {
	t.Parallel()
	tei := testkit.StartFakeTEIServer(t)
	tei.SetEmbedOutage(true)
	d := startDegraded(t, tei, false)
	bot := d.AcceptedBot
	visibleToken, hiddenToken := testkit.JSONLTokenChannelOne, testkit.JSONLTokenChannelTwo
	if !slices.Contains(testkit.DegradedAcceptedBot.VisibleTokens(), visibleToken) || slices.Contains(testkit.DegradedAcceptedBot.VisibleTokens(), hiddenToken) {
		t.Fatalf("premise: the accepted bot sees %q; want %q and not %q", testkit.DegradedAcceptedBot.VisibleTokens(), visibleToken, hiddenToken)
	}

	t.Run("while_down", func(t *testing.T) {
		t.Run("AC3_status_lists_browse_and_lexical_as_served", func(t *testing.T) {
			t.Parallel()
			ctx := stepContext(t)
			assertDegradedStatus(t, degradedStatus(t, ctx, d, bot))
			// A database timeout would replace the embedder-only outage
			// and with it the served-modes line: read the table again
			// while it shows a probe's timeout result.
			table, err := cliStatusOutputUntilProbesAnswer(t, ctx, d.CLI, false, bot)
			if err != nil {
				t.Fatalf("recall status: %v", err)
			}
			if !slices.Contains(strings.Split(string(table), "\n"), testkit.StatusTableQueryModesServedDegradedLine) {
				t.Errorf("recall status table has no line %q:\n%s", testkit.StatusTableQueryModesServedDegradedLine, table)
			}
		})

		// AC1's reads run alone on d: its subtests are parallel only
		// among themselves, and every sibling that is parallel waits
		// for while_down's body to return.
		embedBefore := d.TEI.EmbedRequests()
		t.Run("AC1_browse_and_lexical_are_served", func(t *testing.T) {
			t.Run("browse_reaches_the_visible_conversations", func(t *testing.T) {
				t.Parallel()
				ctx := stepContext(t)
				for s, p := range servedPages(t, ctx, d, "browse", degradedRequest(coretype.RetrievalModeBrowse, "", degradedSinglePageK, bot)) {
					if p.HasMore {
						t.Errorf("%s: browse at k=%d reports has_more", s, degradedSinglePageK)
					}
					if got, want := d.Tokens(t, p), testkit.DegradedAcceptedBot.VisibleTokens(); !slices.Equal(got, want) {
						t.Errorf("%s: browse reached %q; want the visible %q", s, got, want)
					}
				}
			})
			t.Run("lexical_finds_a_visible_token", func(t *testing.T) {
				t.Parallel()
				ctx := stepContext(t)
				for s, p := range servedPages(t, ctx, d, "lexical", degradedRequest(coretype.RetrievalModeLexical, visibleToken, degradedSinglePageK, bot)) {
					if got, want := d.Tokens(t, p), []string{visibleToken}; !slices.Equal(got, want) {
						t.Errorf("%s: lexical reached %q; want %q", s, got, want)
					}
					if got, want := constituentIDs(p), itemIDs(d.ConversationItems(testkit.JSONLChannelOne)...); !maps.Equal(got, want) {
						t.Errorf("%s: lexical reached items %v; want the conversation's %v", s, slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(want)))
					}
				}
			})
			t.Run("lexical_does_not_return_another_conversations_token", func(t *testing.T) {
				t.Parallel()
				ctx := stepContext(t)
				for s, p := range servedPages(t, ctx, d, "lexical", degradedRequest(coretype.RetrievalModeLexical, hiddenToken, degradedSinglePageK, bot)) {
					if len(p.Results) != 0 || p.HasMore {
						t.Errorf("%s: lexical for a conversation the bot is not in returned %d results, has_more %v; want an empty page", s, len(p.Results), p.HasMore)
					}
				}
			})
		})

		t.Run("AC1_browse_and_lexical_make_no_embedder_call", func(t *testing.T) {
			if got := d.TEI.EmbedRequests(); got != embedBefore {
				t.Errorf("the embedder got %d embed request(s) across the browse and lexical reads; want none", got-embedBefore)
			}
		})

		t.Run("AC2_semantic_hybrid_and_unspecified_mode_are_refused", func(t *testing.T) {
			for _, mode := range []coretype.RetrievalMode{coretype.RetrievalModeSemantic, coretype.RetrievalModeHybrid, coretype.RetrievalModeUnspecified} {
				name := string(mode)
				if mode == coretype.RetrievalModeUnspecified {
					name = "text_with_no_mode"
				}
				t.Run(name, func(t *testing.T) {
					t.Parallel()
					ctx := stepContext(t)
					assertEmbedderRefusal(t, name, d.Query(t, ctx, degradedRequest(mode, visibleToken, degradedChainK, bot)))
				})
			}
		})

		t.Run("lexical_chain_by_cursor_across_surfaces", func(t *testing.T) {
			for _, first := range matrixSurfaces {
				t.Run("issued_on_"+first, func(t *testing.T) {
					t.Parallel()
					ctx := stepContext(t)
					whole := requirePage(t, "one-page lexical", matrixQuery(t, ctx, d.MatrixDeployment, first, degradedRequest(coretype.RetrievalModeLexical, degradedChainText(), degradedSinglePageK, bot)))
					pages := walkAcross(t, ctx, d, first, degradedRequest(coretype.RetrievalModeLexical, degradedChainText(), degradedChainK, bot))
					assertChain(t, "lexical chain", pages, whole)
				})
			}
		})

		t.Run("browse_chain_by_cursor_across_surfaces", func(t *testing.T) {
			t.Parallel()
			ctx := stepContext(t)
			whole := requirePage(t, "one-page browse", matrixQuery(t, ctx, d.MatrixDeployment, testkit.StatusSurfaceMCP, degradedRequest(coretype.RetrievalModeBrowse, "", degradedSinglePageK, bot)))
			pages := walkAcross(t, ctx, d, testkit.StatusSurfaceMCP, degradedRequest(coretype.RetrievalModeBrowse, "", degradedChainK, bot))
			assertChain(t, "browse chain", pages, whole)
		})

		t.Run("other_operations_keep_working", func(t *testing.T) {
			t.Run("poster_list_and_get", func(t *testing.T) {
				t.Parallel()
				ctx := stepContext(t)
				for _, req := range []testkit.PosterRequest{
					{Op: testkit.PosterOpList},
					{Op: testkit.PosterOpGet, PosterID: testkit.JSONLPosterID(testkit.JSONLBotOne)},
				} {
					results := d.Posters(t, ctx, req, bot)
					for s, r := range results {
						if r.Rejected() || (r.Page == nil && r.Record == nil) || (r.Page != nil && len(r.Page.Results) == 0) {
							t.Errorf("%s poster %s: rejected %v, %s%s; want a non-empty result", s, req.Op, r.Rejected(), r.Output, r.ErrText)
						}
					}
					if err := testkit.CheckPosterEquivalence(results); err != nil {
						t.Errorf("poster %s: %v", req.Op, err)
					}
				}
			})
			t.Run("annotate_a_visible_item", func(t *testing.T) {
				t.Parallel()
				ctx := stepContext(t)
				items := d.ConversationItems(testkit.JSONLChannelOne)
				if len(items) == 0 {
					t.Fatalf("premise: no prepared item in the bot's member conversation")
				}
				ref := testkit.AnnotateByID(items[0])
				for s, o := range d.Annotate(t, ctx, ref, bot) {
					assertMatrixRefusal(t, "bot annotate on "+s, o, core.RefusalAdminCallerRequired, testkit.DegradedAcceptedBot.Poster, d.Secrets.AdminSecret)
				}
				outs := d.Annotate(t, ctx, ref, d.Admin())
				if len(outs) != len(matrixSurfaces) {
					t.Fatalf("admin annotate came back on %d surfaces; want %d", len(outs), len(matrixSurfaces))
				}
				for s, o := range outs {
					if o.Refused {
						t.Errorf("%s: admin annotate refused %q; want it accepted", s, o.Text)
					}
				}
			})
		})
	})

	// The embed outage ends with the while-down reads: once /info
	// answers, the embedder probe embeds a probe text, so the spanning
	// chain's operational phase needs /embed back.
	d.TEI.SetEmbedOutage(false)

	// Last, alone: it flips the health switch the reads above rely on.
	t.Run("lexical_chain_spanning_the_outage", func(t *testing.T) {
		ctx := stepContext(t)
		req := degradedRequest(coretype.RetrievalModeLexical, degradedChainText(), degradedChainK, bot)
		d.TEI.SetHealthy(true)
		waitQueryState(t, ctx, d, bot, availability.StateOperational)
		first := requirePage(t, "page 1 with the embedder up", d.QueryMCP(t, ctx, req))
		if !first.HasMore || first.NextCursor == nil {
			t.Fatalf("premise: page 1 at k=%d ends the chain", degradedChainK)
		}
		d.TEI.SetHealthy(false)
		waitQueryState(t, ctx, d, bot, availability.StateNotOperational)
		rest := walkAcross(t, ctx, d, testkit.StatusSurfaceCLI, testkit.SurfaceRequest{Cursor: *first.NextCursor, Caller: bot})
		whole := requirePage(t, "one-page lexical while down", d.QueryCLI(t, ctx, degradedRequest(coretype.RetrievalModeLexical, degradedChainText(), degradedSinglePageK, bot)))
		assertChain(t, "lexical chain spanning the outage", append([]*core.Page{first}, rest...), whole)
	})
}

// TestStatus_EmbedderDown_ConnectorDeploymentDisabled is the rule in
// disabled mode (enforce: false), still a connector deployment: one
// surface pair per property.
func TestStatus_EmbedderDown_ConnectorDeploymentDisabled(t *testing.T) {
	t.Parallel()
	d := startDegraded(t, testkit.StartFakeTEIServer(t), true)
	bot := d.AcceptedBot

	t.Run("status_lists_browse_and_lexical_as_served", func(t *testing.T) {
		t.Parallel()
		assertDegradedStatus(t, degradedStatus(t, stepContext(t), d, bot))
	})
	t.Run("lexical_is_served", func(t *testing.T) {
		t.Parallel()
		for s, p := range servedPages(t, stepContext(t), d, "lexical", degradedRequest(coretype.RetrievalModeLexical, testkit.JSONLTokenChannelOne, degradedSinglePageK, bot)) {
			if len(p.Results) == 0 {
				t.Errorf("%s: lexical returned an empty page; want the token's items", s)
			}
		}
	})
	t.Run("semantic_is_refused_with_the_embedder_reason", func(t *testing.T) {
		t.Parallel()
		assertEmbedderRefusal(t, "semantic", d.Query(t, stepContext(t), degradedRequest(coretype.RetrievalModeSemantic, testkit.JSONLTokenChannelOne, degradedChainK, bot)))
	})
}
