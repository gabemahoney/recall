package acceptance

// The Epic 17 sprint-demo flow as one ordered acceptance test (Epic 17
// AC 1 to AC 3): on a scratch connector deployment loaded with the
// testkit poster-filter fixture (a bot renamed A->B->A that posts in two
// conversations), a declared bot caller that is a member of only one of
// those conversations runs `recall query --poster` through the real CLI.
// Its -v output is the demo evidence: each step logs the command as a
// user would type it (testkit.CLIQueryCommandLine, placeholder IDs) and
// the CLI's --json output.
//
// One named subtest per demo step; step 2 reads the hits step 1
// returned, so the test stops at the first failed step:
//
//  1. --poster with the bot's old (non-current) name returns every
//     message of that bot the caller can see and none it cannot, plus
//     matched_posters;
//  2. those hits carry posters, showing the name recorded at ingest and
//     the current name;
//  3. --poster with a name no poster ever had returns an empty page with
//     an empty matched_posters, exit 0 and no error.
//
// This is the narrative path only. The exhaustive variants live
// elsewhere: CLI/MCP parity, cursor resume, every caller's visibility
// and value rejection (poster_filter_test.go), selection semantics in
// every mode (internal/core poster_filter_test.go), posters on hits in
// every mode and envelope kind (internal/core), and the JSON shapes
// (cmd/recall query_json_shape_test.go). The deployment is
// startPosterFilterDeployment's (Epic 10 connector serve env, Epic 13
// enforced visibility, Epic 12 caller declaration through the runners).

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit"
)

// TestPosterFilterDemo runs the Epic 17 sprint-demo flow, steps 1 to 3.
func TestPosterFilterDemo(t *testing.T) {
	t.Parallel()
	d := startPosterFilterDeployment(t)
	ctx, cancel := context.WithTimeout(context.Background(), posterFilterTimeout)
	defer cancel()

	bot := testkit.PosterFilterCasePastName
	caller := testkit.CallerLiteral(testkit.PosterFilterCallerOneID)
	visible := testkit.PosterFilterConvOne
	hidden := testkit.PosterFilterConvTwo
	if !slices.Contains(testkit.PosterFilterConvOneMembers, testkit.PosterFilterCallerOneNative) ||
		slices.Contains(testkit.PosterFilterConvTwoMembers, testkit.PosterFilterCallerOneNative) {
		t.Fatalf("premise: caller %s is not a member of %s only", testkit.PosterFilterCallerOneID, visible)
	}
	if len(bot.Matched) != 1 || bot.Value == testkit.PosterFilterRenamedBotNameA || bot.Matched[0].CurrentName == nil || *bot.Matched[0].CurrentName != testkit.PosterFilterRenamedBotNameA {
		t.Fatalf("premise: %q is not the renamed bot's past name with current name %q", bot.Value, testkit.PosterFilterRenamedBotNameA)
	}
	var want, unseen []testkit.PosterFilterMessage
	for _, m := range bot.Messages() {
		switch m.Conversation {
		case visible:
			want = append(want, m)
		case hidden:
			unseen = append(unseen, m)
		}
	}
	if len(want) == 0 || len(unseen) == 0 {
		t.Fatalf("premise: the bot has %d messages in %s and %d in %s; want some in each", len(want), visible, len(unseen), hidden)
	}
	msgByItem := map[int64]testkit.PosterFilterMessage{}
	for _, m := range testkit.PosterFilterMessages {
		msgByItem[d.st.ItemIDs(t, []testkit.PosterFilterMessage{m})[0]] = m
	}

	step := func(name string, f func(t *testing.T)) {
		t.Helper()
		if !t.Run(name, f) {
			t.FailNow()
		}
	}
	var hits *demoPage

	step("1 --poster with the bot's old name returns every message of it the caller can see, and matched_posters", func(t *testing.T) {
		t.Logf("caller %s is a member of %s only; bot %s posts in %s and %s", testkit.PosterFilterCallerOneID, visible, testkit.PosterFilterRenamedBotID, visible, hidden)
		hits = runDemoQuery(t, ctx, d, demoPosterReq(bot.Value, caller))
		var got []int64
		for _, env := range hits.page.Results {
			for _, c := range env.Constituents {
				if m, ok := msgByItem[c.ItemID]; !ok || m.Conversation != visible {
					t.Errorf("the caller sees item %d (%s of %q); visible: %s only", c.ItemID, m.ID, m.Conversation, visible)
				}
			}
			for _, c := range env.MatchedConstituents {
				got = append(got, c.ItemID)
			}
		}
		wantIDs := d.st.ItemIDs(t, want)
		slices.Sort(got)
		slices.Sort(wantIDs)
		if !slices.Equal(got, wantIDs) {
			t.Errorf("selected items %v; want the bot's messages in %s %v", got, visible, wantIDs)
		}
		if hits.page.NextCursor != nil {
			t.Errorf("premise: the page has a cursor; one page must hold the bot's %d visible messages", len(want))
		}
		if diff := matchedPostersDiffPF(hits.page.MatchedPosters, bot.Matched); diff != "" {
			t.Errorf("matched_posters: %s", diff)
		}
		t.Logf("returned %s; not returned (in %s): %s", demoMessageIDs(want), hidden, demoMessageIDs(unseen))
	})

	step("2 the hits carry posters: the name recorded at ingest and the current name", func(t *testing.T) {
		sawOld := false
		for _, env := range hits.page.Results {
			if len(env.Constituents) != 1 {
				t.Errorf("premise: hit has %d constituents; the bot's messages are singletons", len(env.Constituents))
				continue
			}
			m := msgByItem[env.Constituents[0].ItemID]
			current := testkit.PosterFilterRenamedBotNameA
			wantPosters := []coretype.HitPoster{{PosterID: testkit.PosterFilterRenamedBotID, NamesAtIngest: []string{m.NameAtIngest}, CurrentName: &current}}
			g, _ := json.Marshal(env.Posters)
			w, _ := json.Marshal(wantPosters)
			if !bytes.Equal(g, w) {
				t.Errorf("%s: posters %s; want %s", m.ID, g, w)
			}
			sawOld = sawOld || m.NameAtIngest == bot.Value
			t.Logf("%s: posted as %q at ingest; current name %q", m.ID, m.NameAtIngest, current)
		}
		if !sawOld {
			t.Errorf("premise: no hit was posted under the old name %q", bot.Value)
		}
	})

	step("3 --poster with an unknown name returns an empty page and empty matched_posters, exit 0, no error", func(t *testing.T) {
		p := runDemoQuery(t, ctx, d, demoPosterReq(testkit.PosterFilterCaseUnknownName.Value, caller))
		if len(p.page.Results) != 0 || p.page.NextCursor != nil {
			t.Errorf("%d results, cursor %v; want an empty, final page", len(p.page.Results), p.page.NextCursor != nil)
		}
		if string(p.matched) != "[]" {
			t.Errorf("matched_posters %q; want present and empty: []", p.matched)
		}
	})
}

// demoPosterReq is the demo's `recall query --mode browse --poster
// <value>` for caller.
func demoPosterReq(value string, caller testkit.SurfaceCaller) testkit.SurfaceRequest {
	return testkit.SurfaceRequest{Mode: string(coretype.RetrievalModeBrowse), Poster: &value, Caller: caller}
}

// demoPage is one demo query's decoded page and its raw, compacted
// matched_posters.
type demoPage struct {
	page    core.Page
	matched []byte
}

// runDemoQuery logs req's command line, runs it on the CLI, logs its
// exit code and --json output, and fails t unless it exited 0 with no
// stderr and a page on stdout.
func runDemoQuery(t *testing.T, ctx context.Context, d *posterFilterDeployment, req testkit.SurfaceRequest) *demoPage {
	t.Helper()
	t.Logf("$ %s", testkit.CLIQueryCommandLine(d.srv.StateDir, req))
	out, err := testkit.RunCLIQueryOutcome(ctx, d.srv, req)
	if err != nil {
		t.Fatalf("recall query: %v", err)
	}
	var pretty bytes.Buffer
	if json.Indent(&pretty, []byte(out.Stdout), "", "  ") != nil {
		pretty.Reset()
		pretty.WriteString(out.Stdout)
	}
	t.Logf("exit %d\n%s", out.ExitCode, strings.TrimRight(pretty.String(), "\n"))
	if out.ExitCode != 0 || out.Stderr != "" {
		t.Fatalf("exit %d, stderr %q; want exit 0 and no error", out.ExitCode, out.Stderr)
	}
	var p demoPage
	var raw struct {
		Matched json.RawMessage `json:"matched_posters"`
	}
	if err := json.Unmarshal([]byte(out.Stdout), &p.page); err != nil {
		t.Fatalf("stdout is not a page: %v", err)
	}
	if err := json.Unmarshal([]byte(out.Stdout), &raw); err != nil {
		t.Fatalf("stdout is not a page: %v", err)
	}
	var compact bytes.Buffer
	if len(raw.Matched) > 0 {
		if err := json.Compact(&compact, raw.Matched); err != nil {
			t.Fatalf("matched_posters: %v", err)
		}
	}
	p.matched = compact.Bytes()
	return &p
}

// demoMessageIDs lists msgs' message IDs for the demo log.
func demoMessageIDs(msgs []testkit.PosterFilterMessage) string {
	ids := make([]string, len(msgs))
	for i, m := range msgs {
		ids[i] = m.ID
	}
	return fmt.Sprint(ids)
}
