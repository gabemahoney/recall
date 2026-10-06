package acceptance

// The query poster filter through the real surfaces (SR-9.1, SR-18.2,
// SR-18.3): `recall query --poster` and recall_query's poster over a
// real serve and the real CLI, on a connector deployment (Epic 10's
// connector serve env) loaded with the testkit poster-filter fixture
// (testkit.PreparePosterFilterState), enforced visibility (Epic 13), two
// declared bot callers and admin through a run-time secret (Epic 12).
// Every request goes through the testkit runners with
// SurfaceRequest.Poster; no argv or tool argument is built here.
//
// Covered here, in TestPosterFilterSurfaces on one deployment:
//
//   - parity: for the renamed bot's current and past names, the shared
//     name, a poster ID and an unknown name, in every mode, the CLI and
//     MCP pages are equivalent (testkit.CheckEquivalence, matched_posters
//     included) and carry the fixture's expected matched_posters; the
//     no-match page succeeds on both (CLI exit 0, MCP not a tool error);
//   - cursor resume across surfaces: page 1 on one surface resumed on the
//     other equals that surface's native page 2, both directions, with
//     page 1's matched_posters;
//   - visibility (SR-9.1: matched_posters depends only on poster records,
//     messages are still filtered): the two bot callers (each a member of
//     one conversation) and admin run the same filter over the renamed
//     bot, which posts in both; each sees exactly that bot's messages in
//     its own conversations, no constituent from any other, and the
//     matched_posters bytes are identical for all three; a caller who can
//     see none of a poster's messages gets an empty page with a
//     non-empty matched_posters;
//   - rejection parity: the literal empty value and a whitespace-only
//     value are rejected on both surfaces, before any read, with the same
//     reason (core.ValidatePosterFilter's), each in its surface's
//     spelling of the parameter.
//
// Not covered here: selection semantics in each mode, the mid-chain
// rename and the AND with other filters (internal/core
// poster_filter_test.go), the cursor-exclusivity offender lists
// (cmd/recall and internal/mcp), the JSON shape (cmd/recall).

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit"
)

// posterFilterTimeout bounds the deployment's serve and every call.
const posterFilterTimeout = 4 * time.Minute

// posterFilterK is the parity and resume page size: small enough that
// the renamed bot's messages take several pages.
const posterFilterK = 2

// posterFilterDeployment is the running deployment of TestPosterFilterSurfaces.
type posterFilterDeployment struct {
	srv   *testkit.ServeHarness
	st    testkit.PosterFilterState
	admin testkit.SurfaceCaller
}

func startPosterFilterDeployment(t *testing.T) *posterFilterDeployment {
	t.Helper()
	env := connectorServeEnv(t)
	st := testkit.PreparePosterFilterState(t)
	srv, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir:   st.StateDir,
		Env:        env,
		Connectors: &st.Connectors,
		Visibility: &st.Visibility,
		Secrets:    &testkit.SecretsFixture{},
	})
	if err != nil {
		t.Fatalf("testkit.StartServe: %v", err)
	}
	return &posterFilterDeployment{
		srv:   srv,
		st:    st,
		admin: testkit.CallerEnv(callerVarName(t), srv.Secrets.AdminSecret.Reveal()),
	}
}

// posterFilterReq is a fresh request for value in mode at page size k,
// declaring c. Ranked modes query the token every fixture message holds.
func posterFilterReq(value string, mode coretype.RetrievalMode, k int, c testkit.SurfaceCaller) testkit.SurfaceRequest {
	req := testkit.SurfaceRequest{Mode: string(mode), Poster: &value, K: &k, Caller: c}
	if mode != coretype.RetrievalModeBrowse {
		req.Text = testkit.PosterFilterTokenAll
	}
	return req
}

func TestPosterFilterSurfaces(t *testing.T) {
	t.Parallel()
	d := startPosterFilterDeployment(t)
	ctx, cancel := context.WithTimeout(context.Background(), posterFilterTimeout)
	defer cancel()

	t.Run("parity", func(t *testing.T) { posterFilterParity(t, ctx, d) })
	t.Run("cursor resume across surfaces", func(t *testing.T) { posterFilterResume(t, ctx, d) })
	t.Run("visibility", func(t *testing.T) { posterFilterVisibility(t, ctx, d) })
	t.Run("rejection parity", func(t *testing.T) { posterFilterRejection(t, ctx, d) })
}

// runBothPF runs req on the CLI and over MCP; each must succeed.
func runBothPF(t *testing.T, ctx context.Context, d *posterFilterDeployment, req testkit.SurfaceRequest) (cli, mcp *core.Page) {
	t.Helper()
	cli, err := testkit.RunCLI(ctx, d.srv, req)
	if err != nil {
		t.Fatalf("RunCLI: %v", err)
	}
	mcp, err = testkit.RunMCP(ctx, d.srv, req)
	if err != nil {
		t.Fatalf("RunMCP: %v", err)
	}
	return cli, mcp
}

func posterFilterParity(t *testing.T, ctx context.Context, d *posterFilterDeployment) {
	cases := []testkit.PosterFilterCase{
		testkit.PosterFilterCaseCurrentName,
		testkit.PosterFilterCasePastName,
		testkit.PosterFilterCaseShared,
		testkit.PosterFilterCaseID,
		testkit.PosterFilterCaseUnknownName,
	}
	for _, c := range cases {
		for _, mode := range testkit.MatrixModes {
			t.Run(c.Name+"/"+string(mode), func(t *testing.T) {
				cli, mcp := runBothPF(t, ctx, d, posterFilterReq(c.Value, mode, posterFilterK, d.admin))
				if err := testkit.CheckEquivalence(map[string]*core.Page{"cli": cli, "mcp": mcp}, equivEpsilon); err != nil {
					t.Errorf("%v", err)
				}
				if diff := matchedPostersDiffPF(cli.MatchedPosters, c.Matched); diff != "" {
					t.Errorf("CLI matched_posters: %s", diff)
				}
				if len(c.Matched) == 0 && (len(cli.Results) != 0 || cli.NextCursor != nil) {
					t.Errorf("no-match page: %d results, cursor %v; want an empty, final page", len(cli.Results), cli.NextCursor != nil)
				}
				if len(c.Matched) > 0 && len(cli.Results) == 0 {
					t.Errorf("premise: %s returned no results", c.Name)
				}
			})
		}
	}
}

// matchedPostersDiffPF describes how got differs from want (present,
// same entries in order, null names distinct), or "".
func matchedPostersDiffPF(got, want []core.MatchedPoster) string {
	g, _ := json.Marshal(got)
	w, _ := json.Marshal(want)
	if got == nil || !bytes.Equal(g, w) {
		return fmt.Sprintf("got %s (absent %v), want %s", g, got == nil, w)
	}
	return ""
}

func posterFilterResume(t *testing.T, ctx context.Context, d *posterFilterDeployment) {
	c := testkit.PosterFilterCasePastName
	if len(c.Messages()) <= posterFilterK {
		t.Fatalf("premise: %d messages fit one page of %d", len(c.Messages()), posterFilterK)
	}
	type run func(context.Context, *testkit.ServeHarness, testkit.SurfaceRequest) (*core.Page, error)
	surfaces := map[string]run{"cli": testkit.RunCLI, "mcp": testkit.RunMCP}
	for _, mode := range []coretype.RetrievalMode{coretype.RetrievalModeBrowse, coretype.RetrievalModeLexical} {
		for first, runFirst := range surfaces {
			t.Run(string(mode)+"/page 1 on "+first, func(t *testing.T) {
				p1, err := runFirst(ctx, d.srv, posterFilterReq(c.Value, mode, posterFilterK, d.admin))
				if err != nil {
					t.Fatalf("%s page 1: %v", first, err)
				}
				if p1.NextCursor == nil {
					t.Fatalf("premise: %s page 1 has no cursor", first)
				}
				next := map[string]*core.Page{}
				for name, runNext := range surfaces {
					p2, err := runNext(ctx, d.srv, testkit.SurfaceRequest{Cursor: *p1.NextCursor, Caller: d.admin})
					if err != nil {
						t.Fatalf("%s page 2 from %s's cursor: %v", name, first, err)
					}
					if diff := matchedPostersDiffPF(p2.MatchedPosters, p1.MatchedPosters); diff != "" {
						t.Errorf("%s page 2 matched_posters differ from page 1: %s", name, diff)
					}
					next[name+" page 2"] = p2
				}
				if err := testkit.CheckEquivalence(next, equivEpsilon); err != nil {
					t.Errorf("resumed on the other surface vs native page 2: %v", err)
				}
			})
		}
	}
}

// pageWirePF is one surface's page as the raw bytes it sent and decoded.
type pageWirePF struct {
	page    core.Page
	matched json.RawMessage
}

// runRawPF runs req on surface and returns its decoded page and the raw
// matched_posters bytes it carried.
func runRawPF(t *testing.T, ctx context.Context, d *posterFilterDeployment, surface string, req testkit.SurfaceRequest) pageWirePF {
	t.Helper()
	var body string
	if surface == testkit.StatusSurfaceCLI {
		out, err := testkit.RunCLIQueryOutcome(ctx, d.srv, req)
		if err != nil {
			t.Fatalf("CLI query (%s): %v", req.Caller, err)
		}
		if out.ExitCode != 0 {
			t.Fatalf("CLI query (%s): exit %d\n%s", req.Caller, out.ExitCode, out.Stderr)
		}
		body = out.Stdout
	} else {
		res, err := testkit.RunMCPQueryResult(ctx, d.srv, req)
		if err != nil {
			t.Fatalf("MCP query (%s): %v", req.Caller, err)
		}
		text, ok := mcpSingleText(res)
		if res.IsError || !ok {
			t.Fatalf("MCP query (%s): tool error or not one text block: %q", req.Caller, text)
		}
		body = text
	}
	var w pageWirePF
	var raw struct {
		Matched json.RawMessage `json:"matched_posters"`
	}
	if err := json.Unmarshal([]byte(body), &w.page); err != nil {
		t.Fatalf("%s page does not decode: %v\n%s", surface, err, body)
	}
	if err := json.Unmarshal([]byte(body), &raw); err != nil {
		t.Fatalf("%s page does not decode: %v", surface, err)
	}
	var compact bytes.Buffer
	if len(raw.Matched) > 0 {
		if err := json.Compact(&compact, raw.Matched); err != nil {
			t.Fatalf("%s matched_posters: %v", surface, err)
		}
	}
	w.matched = compact.Bytes()
	return w
}

func posterFilterVisibility(t *testing.T, ctx context.Context, d *posterFilterDeployment) {
	convOf := map[int64]string{}
	for _, m := range testkit.PosterFilterMessages {
		convOf[d.st.ItemIDs(t, []testkit.PosterFilterMessage{m})[0]] = m.Conversation
	}
	memberOf := func(native string) []string {
		var out []string
		if slices.Contains(testkit.PosterFilterConvOneMembers, native) {
			out = append(out, testkit.PosterFilterConvOne)
		}
		if slices.Contains(testkit.PosterFilterConvTwoMembers, native) {
			out = append(out, testkit.PosterFilterConvTwo)
		}
		return out
	}
	callers := []struct {
		name    string
		caller  testkit.SurfaceCaller
		visible []string
	}{
		{"admin", d.admin, []string{testkit.PosterFilterConvOne, testkit.PosterFilterConvTwo}},
		{"caller one", testkit.CallerLiteral(testkit.PosterFilterCallerOneID), memberOf(testkit.PosterFilterCallerOneNative)},
		{"caller two", testkit.CallerLiteral(testkit.PosterFilterCallerTwoID), memberOf(testkit.PosterFilterCallerTwoNative)},
	}
	if len(callers[1].visible) != 1 || len(callers[2].visible) != 1 || callers[1].visible[0] == callers[2].visible[0] {
		t.Fatalf("premise: the bot callers' memberships %v and %v are not two different single conversations", callers[1].visible, callers[2].visible)
	}

	bot := testkit.PosterFilterCaseCurrentName
	gone := testkit.PosterFilterCaseGone
	for _, mode := range []coretype.RetrievalMode{coretype.RetrievalModeBrowse, coretype.RetrievalModeHybrid} {
		for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
			t.Run(string(mode)+"/"+surface, func(t *testing.T) {
				var matchedBytes [][]byte
				for _, c := range callers {
					w := runRawPF(t, ctx, d, surface, posterFilterReq(bot.Value, mode, core.MaxK, c.caller))
					if w.page.NextCursor != nil {
						t.Fatalf("%s: premise: one page holds the poster's messages", c.name)
					}
					var want []testkit.PosterFilterMessage
					for _, m := range bot.Messages() {
						if slices.Contains(c.visible, m.Conversation) {
							want = append(want, m)
						}
					}
					var matched []int64
					for _, env := range w.page.Results {
						for _, con := range env.Constituents {
							if conv, ok := convOf[con.ItemID]; !ok || !slices.Contains(c.visible, conv) {
								t.Errorf("%s sees item %d of conversation %q; visible %v", c.name, con.ItemID, conv, c.visible)
							}
						}
						for _, m := range env.MatchedConstituents {
							matched = append(matched, m.ItemID)
						}
					}
					slices.Sort(matched)
					wantIDs := d.st.ItemIDs(t, want)
					slices.Sort(wantIDs)
					if !slices.Equal(matched, wantIDs) {
						t.Errorf("%s selected %v, want %v", c.name, matched, wantIDs)
					}
					matchedBytes = append(matchedBytes, w.matched)
				}
				for i := 1; i < len(matchedBytes); i++ {
					if !bytes.Equal(matchedBytes[i], matchedBytes[0]) {
						t.Errorf("%s matched_posters %s differ from %s's %s", callers[i].name, matchedBytes[i], callers[0].name, matchedBytes[0])
					}
				}
				want, _ := json.Marshal(bot.Matched)
				if !bytes.Equal(matchedBytes[0], want) {
					t.Errorf("matched_posters %s, want %s", matchedBytes[0], want)
				}

				// A caller who can see none of the gone bot's messages gets an
				// empty page that still names the gone bot.
				for _, m := range gone.Messages() {
					if slices.Contains(callers[2].visible, m.Conversation) {
						t.Fatalf("premise: caller two can see %s", m.ID)
					}
				}
				w := runRawPF(t, ctx, d, surface, posterFilterReq(gone.Value, mode, core.MaxK, callers[2].caller))
				if len(w.page.Results) != 0 || w.page.NextCursor != nil {
					t.Errorf("caller two over the gone bot: %d results, cursor %v; want an empty, final page", len(w.page.Results), w.page.NextCursor != nil)
				}
				if diff := matchedPostersDiffPF(w.page.MatchedPosters, gone.Matched); diff != "" {
					t.Errorf("caller two over the gone bot: matched_posters %s", diff)
				}
			})
		}
	}
}

func posterFilterRejection(t *testing.T, ctx context.Context, d *posterFilterDeployment) {
	for _, v := range []string{testkit.PosterFilterQueryEmpty, testkit.PosterFilterQueryWhitespace} {
		t.Run(fmt.Sprintf("%q", v), func(t *testing.T) {
			var verr *core.PosterValidationError
			if err := core.ValidatePosterFilter(v); !errors.As(err, &verr) {
				t.Fatalf("premise: ValidatePosterFilter(%q) = %v, want a *PosterValidationError", v, err)
			}
			req := posterFilterReq(v, coretype.RetrievalModeBrowse, posterFilterK, d.admin)

			cli, err := testkit.RunCLIQueryOutcome(ctx, d.srv, req)
			if err != nil {
				t.Fatalf("CLI query: %v", err)
			}
			if cli.ExitCode == 0 || cli.Stdout != "" {
				t.Fatalf("CLI accepted the value: exit %d, stdout %q", cli.ExitCode, cli.Stdout)
			}
			cliReason, ok := cutPrefixesPF(strings.TrimSuffix(cli.Stderr, "\n"), testkit.CLIRefusalPrefix, "--"+string(core.PosterParamPoster)+": ")
			if !ok {
				t.Errorf("CLI stderr %q is not the --poster validation line", cli.Stderr)
			}

			res, err := testkit.RunMCPQueryResult(ctx, d.srv, req)
			if err != nil {
				t.Fatalf("MCP query: %v", err)
			}
			text, single := mcpSingleText(res)
			if !res.IsError || !single {
				t.Fatalf("MCP accepted the value or answered with more than one block: %q", text)
			}
			mcpReason, ok := cutPrefixesPF(text, testkit.MCPQueryToolName+": ", string(core.PosterParamPoster)+": ")
			if !ok {
				t.Errorf("MCP text %q is not the poster validation text", text)
			}

			if cliReason != verr.Reason || mcpReason != verr.Reason {
				t.Errorf("reasons differ: CLI %q, MCP %q, core %q", cliReason, mcpReason, verr.Reason)
			}
		})
	}
}

// cutPrefixesPF removes each prefix of s in order, reporting whether
// every one was present.
func cutPrefixesPF(s string, prefixes ...string) (string, bool) {
	for _, p := range prefixes {
		rest, ok := strings.CutPrefix(s, p)
		if !ok {
			return s, false
		}
		s = rest
	}
	return s, true
}
