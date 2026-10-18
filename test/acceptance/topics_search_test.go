package acceptance

// Topic search over the real binaries (Topics PRD RS-3 to RS-8,
// RS-10 part, RS-11 part, AD-1, CE-3, CE-11 part, CE-20, CE-23, SP-1 search
// part; SRD SR-6, SR-7.1, SR-7.5, SR-11.1, SR-14.4; Epic 9): `recall topic
// search` as a one-shot CLI child and recall_topic_search over a real `recall
// serve`, every call compared across the surfaces with
// testkit.CheckTopicEquivalence and then with the result worked out by hand
// from testkit's search world (TopicSearchSeeds, written through core add as
// the bot before serve starts). Scores are never worked out: the tests assert
// their order, their equality and their agreement across surfaces.
//
// Groups, by top-level test:
//
//   - TestTopicSearch_LexicalMatches (RS-3, RS-4, RS-5, RS-6): every
//     testkit.TopicSearchCases query, across Topics and within one: the hits,
//     the page's JSON keys, the display keys across Topics only, `found`
//     within one Topic only, scores that never rise down the page.
//   - TestTopicSearch_KeyLimitsTheSearch (RS-6): a key limits the search to
//     its Topic, any casing of it.
//   - TestTopicSearch_TopicNotFound (RS-6): `found` false, an empty page, and
//     `--- Topic not found` on the CLI.
//   - TestTopicSearch_Ordering (RS-7): ties by folded display key then
//     position, a value holding the word more often outscores one holding it
//     once, and repeating a search repeats the result.
//   - TestTopicSearch_Tables (the Epic's demo): the CLI's tables, the scores
//     to four places, the refusals' exact lines.
//   - TestTopicSearch_TextAndModeRefusals (RS-8, CE-23): the refusal texts
//     and the tier order of tier 5, the effective-mode rule included.
//   - TestTopicSearch_EmbeddingBackendUnavailable (SR-11.1, CE-3): semantic,
//     hybrid and the default mode get `embedding backend unavailable` with a
//     recorded model during a full outage; lexical sends no embed request.
//   - TestTopicSearch_EmbeddingByteLimit (CE-20, SR-7.5): the 8,000-byte
//     limit for semantic and hybrid text, with the embedder up and down;
//     lexical search is not bound by it and needs no embedder.
//   - TestTopicSearch_RawText (SR-14.4): text sent as raw MCP bytes, invalid
//     UTF-8 and unpaired surrogate escapes included, against the CLI given the
//     bytes it decodes to.
//   - TestTopicSearch_MessageCorpusSeparation (SP-1): with a message holding
//     the query words, a Topic search returns only Topic values and message
//     search returns no Topic value, unchanged by Topic data.
//
// Not covered here: the scoring internals and tier selection (internal/core),
// the pagination contract and cursors (topics_pagination_test.go,
// cross_surface_cursor_test.go), the cross-cutting tables (parity, identity,
// admin, caps, staged-write and isolation files) and the CLI's parse level
// (cmd/recall).
//
// Every top-level test calls t.Parallel(); each starts its own deployment.

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"github.com/gabemahoney/recall/internal/embedgate"
	"github.com/gabemahoney/recall/internal/store"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// tsStart starts a static connector deployment whose bot holds the search
// world (testkit.TopicSearchSeeds), with env set before serve starts, and
// returns it with the bot.
func tsStart(t *testing.T, env ...string) (*testkit.MatrixDeployment, testkit.SurfaceCaller) {
	t.Helper()
	return tsStartModel(t, "", env...)
}

// tsStartModel is tsStart with the configured embedding model set to model
// when it is not empty: a healthy fake embedder serves its own model, and
// serve refuses to start on any other.
func tsStartModel(t *testing.T, model string, env ...string) (*testkit.MatrixDeployment, testkit.SurfaceCaller) {
	t.Helper()
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
	if model != "" {
		testkit.WithConfigModel(t, d.StateDir, model)
		testkit.WithActiveModelInDB(t, d.StateDir, model)
	}
	if len(env) > 0 {
		d.SetEnv(t, env...)
	}
	d.SeedTopics(t, testkit.TopicsConfigDefaults(), testkit.TopicOwnerSeed{Owner: testkit.RosterBotFresh.Poster, Seeds: testkit.TopicSearchSeeds()})
	d.Start(t)
	return d, d.Caller(testkit.RosterBotFresh)
}

// tsLexical is a lexical search of text across the bot's Topics.
func tsLexical(text string) testkit.TopicRequest {
	return testkit.TopicRequest{Op: testkit.TopicOpSearch, Text: testkit.TopicTextArg(text), Mode: testkit.TopicModeArg(core.TopicSearchModeLexical)}
}

// tsIn limits req to the Topic addressed by key.
func tsIn(req testkit.TopicRequest, key string) testkit.TopicRequest {
	req.Key = testkit.TopicKeyArg(key)
	return req
}

// tsInMode is a search of text in mode (none when mode is nil).
func tsInMode(text string, mode *string) testkit.TopicRequest {
	return testkit.TopicRequest{Op: testkit.TopicOpSearch, Text: testkit.TopicTextArg(text), Mode: mode}
}

// tsSearch runs req on both surfaces, requires them equivalent and each a
// search page, and returns the CLI's.
func tsSearch(t *testing.T, ctx context.Context, tg topicTarget, req testkit.TopicRequest, c testkit.SurfaceCaller) testkit.TopicResult {
	t.Helper()
	res := tg.results(t, ctx, req, c)
	for surface, r := range res {
		if r.Rejected() || r.Search == nil {
			t.Fatalf("%s search: rejected %v (%q), result %+v; want a search page", surface, r.Rejected(), r.ErrorText, r.Search)
		}
	}
	return res[testkit.StatusSurfaceCLI]
}

// tsHitOrder sorts hits for an order-free comparison.
func tsHitOrder(a, b testkit.TopicSearchHit) int {
	return cmp.Or(cmp.Compare(a.DisplayKey, b.DisplayKey), cmp.Compare(a.Value, b.Value))
}

// tsRequireHits requires r's hits to be want, in any order. Within one Topic
// the page carries no display key, so want's are dropped.
func tsRequireHits(t *testing.T, label string, r testkit.TopicResult, within bool, want []testkit.TopicSearchHit) {
	t.Helper()
	got := testkit.TopicSearchHits(r)
	want = slices.Clone(want)
	if within {
		for i := range want {
			want[i].DisplayKey = ""
		}
	}
	slices.SortFunc(got, tsHitOrder)
	slices.SortFunc(want, tsHitOrder)
	if !slices.Equal(got, want) {
		t.Errorf("%s: hits %q; want %q", label, got, want)
	}
}

// tsJSONKeys is the keys of the JSON object raw, in order.
func tsJSONKeys(t *testing.T, raw []byte) []string {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(raw))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		t.Fatalf("not a JSON object: %q (%v)", raw, err)
	}
	var keys []string
	for dec.More() {
		k, err := dec.Token()
		if err != nil {
			t.Fatalf("decode %q: %v", raw, err)
		}
		keys = append(keys, k.(string))
		var skip json.RawMessage
		if err := dec.Decode(&skip); err != nil {
			t.Fatalf("decode %q: %v", raw, err)
		}
	}
	return keys
}

// tsRequireShape requires r's JSON to be a search page of the documented
// shape (SR-5.9): within one Topic `found` first and no display key on a row,
// across Topics no `found` and a display key on every row; scores never rise.
func tsRequireShape(t *testing.T, label string, r testkit.TopicResult, within bool) {
	t.Helper()
	wantKeys, wantRow := testkit.TopicSearchAcrossResultKeys, testkit.TopicSearchAcrossRowKeys
	if within {
		wantKeys, wantRow = testkit.TopicSearchWithinResultKeys, testkit.TopicSearchWithinRowKeys
	}
	if got := tsJSONKeys(t, r.Output); !slices.Equal(got, wantKeys) {
		t.Errorf("%s: page keys %q; want %q", label, got, wantKeys)
	}
	var page struct {
		Results []json.RawMessage `json:"results"`
	}
	if err := json.Unmarshal(r.Output, &page); err != nil {
		t.Fatalf("%s: decode the page: %v", label, err)
	}
	for i, row := range page.Results {
		if got := tsJSONKeys(t, row); !slices.Equal(got, wantRow) {
			t.Errorf("%s: row %d keys %q; want %q", label, i, got, wantRow)
		}
	}
	if (r.Search.Found != nil) != within || (within && !*r.Search.Found) {
		t.Errorf("%s: found %v; want %v", label, r.Search.Found, map[bool]string{true: "true", false: "absent"}[within])
	}
	for i, row := range r.Search.Results {
		if (row.DisplayKey != "") == within {
			t.Errorf("%s: row %d display key %q within=%v", label, i, row.DisplayKey, within)
		}
		if row.Score <= 0 || (i > 0 && row.Score > r.Search.Results[i-1].Score) {
			t.Errorf("%s: row %d score %v after %v; want positive and never rising", label, i, row.Score, r.Search.Results[max(0, i-1)].Score)
		}
	}
}

func TestTopicSearch_LexicalMatches(t *testing.T) {
	t.Parallel()
	d, bot := tsStart(t)
	tg := matrixTopicTarget(d)
	for _, c := range testkit.TopicSearchCases {
		t.Run(c.Name, func(t *testing.T) {
			t.Parallel()
			ctx := topicStepCtx(t)
			req := tsLexical(c.Text)
			within := c.Key != ""
			if within {
				req = tsIn(req, c.Key)
			}
			r := tsSearch(t, ctx, tg, req, bot)
			tsRequireShape(t, c.Name, r, within)
			tsRequireHits(t, c.Name, r, within, c.Want)
			if r.Search.HasMore || r.Search.MoreBeyondBudget || r.NextCursor() != "" {
				t.Errorf("%s: has_more %v, more_beyond_budget %v, cursor %q; want a single complete page", c.Name, r.Search.HasMore, r.Search.MoreBeyondBudget, r.NextCursor())
			}
		})
	}
}

func TestTopicSearch_KeyLimitsTheSearch(t *testing.T) {
	t.Parallel()
	d, bot := tsStart(t)
	tg := matrixTopicTarget(d)
	ctx := topicStepCtx(t)
	text := testkit.TopicSearchWordA
	across := tsSearch(t, ctx, tg, tsLexical(text), bot)
	for _, key := range []string{testkit.TopicSearchKeyHarbor, testkit.TopicSearchKeyMeadow, testkit.TopicSearchKeyKestrel} {
		var want []testkit.TopicSearchHit
		for _, h := range testkit.TopicSearchHits(across) {
			if h.DisplayKey == key {
				want = append(want, h)
			}
		}
		if len(want) == 0 {
			t.Fatalf("test-setup: no hit of %q across Topics for %q", key, text)
		}
		t.Run(key, func(t *testing.T) {
			ctx := topicStepCtx(t)
			tsRequireHits(t, "within "+key, tsSearch(t, ctx, tg, tsIn(tsLexical(text), key), bot), true, want)
			// The key matches in any casing.
			upper := tsIn(tsLexical(text), strings.ToUpper(key))
			tsRequireHits(t, "within "+strings.ToUpper(key), tsSearch(t, ctx, tg, upper, bot), true, want)
		})
	}
}

func TestTopicSearch_TopicNotFound(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d, bot := tsStart(t)
	tg := matrixTopicTarget(d)
	req := tsIn(tsLexical(testkit.TopicSearchWordA), testkit.TopicKeyPlaceholder)
	for surface, r := range tg.results(t, ctx, req, bot) {
		if r.Rejected() || r.Search == nil || r.Search.Found == nil || *r.Search.Found || len(r.Search.Results) != 0 || r.Search.HasMore || r.NextCursor() != "" {
			t.Errorf("%s: rejected %v (%q), page %+v; want found false and an empty page", surface, r.Rejected(), r.ErrorText, r.Search)
		}
	}
	if err := testkit.CheckTopicEquivalence(tg.results(t, ctx, req, bot)); err != nil {
		t.Error(err)
	}
	out, err := testkit.RunCLITopicTable(ctx, d.CLI, req, bot)
	if err != nil {
		t.Fatalf("RunCLITopicTable: %v", err)
	}
	if out.ExitCode != 0 || out.Stdout != "--- Topic not found\n" {
		t.Errorf("table: exit %d, stdout %q; want exit 0 and the not-found line", out.ExitCode, out.Stdout)
	}
}

func TestTopicSearch_Ordering(t *testing.T) {
	t.Parallel()
	d, bot := tsStart(t)
	tg := matrixTopicTarget(d)

	t.Run("ties by folded display key then position", func(t *testing.T) {
		t.Parallel()
		ctx := topicStepCtx(t)
		r := tsSearch(t, ctx, tg, tsLexical(testkit.TopicSearchWordD), bot)
		if got := testkit.TopicSearchHits(r); !slices.Equal(got, testkit.TopicSearchTieHits) {
			t.Errorf("hits %q; want %q", got, testkit.TopicSearchTieHits)
		}
		for i, row := range r.Search.Results {
			if row.Score != r.Search.Results[0].Score {
				t.Errorf("row %d scores %v; want every tie scored %v", i, row.Score, r.Search.Results[0].Score)
			}
		}
	})

	t.Run("a value holding the word more often scores higher", func(t *testing.T) {
		t.Parallel()
		ctx := topicStepCtx(t)
		h := testkit.TopicSearchHigherIsBetter
		r := tsSearch(t, ctx, tg, tsIn(tsLexical(h.Text), h.Key), bot)
		var better, worse = -1, -1
		for i, row := range r.Search.Results {
			switch row.Value {
			case h.Better:
				better = i
			case h.Worse:
				worse = i
			}
		}
		if better < 0 || worse < 0 || better > worse || r.Search.Results[better].Score <= r.Search.Results[worse].Score {
			t.Errorf("better at %d, worse at %d in %+v; want the better first with the higher score", better, worse, r.Search.Results)
		}
	})

	t.Run("a repeated search repeats the result", func(t *testing.T) {
		t.Parallel()
		ctx := topicStepCtx(t)
		for _, req := range []testkit.TopicRequest{tsLexical(testkit.TopicSearchWordA), tsIn(tsLexical(testkit.TopicSearchWordA), testkit.TopicSearchKeyHarbor)} {
			first := tg.results(t, ctx, req, bot)
			for range 2 {
				for surface, again := range tg.results(t, ctx, req, bot) {
					if string(again.Output) != string(first[surface].Output) {
						t.Errorf("%s: a repeated search gave %q; want %q", surface, again.Output, first[surface].Output)
					}
				}
			}
		}
	})
}

// tsTable is the lines of a table, each with its columns joined by one space.
func tsTable(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, req testkit.TopicRequest, c testkit.SurfaceCaller) []string {
	t.Helper()
	out, err := testkit.RunCLITopicTable(ctx, d.CLI, req, c)
	if err != nil || out.ExitCode != 0 {
		t.Fatalf("table: exit %d, err %v, stderr %q", out.ExitCode, err, out.Stderr)
	}
	var lines []string
	for _, l := range strings.Split(strings.TrimSuffix(out.Stdout, "\n"), "\n") {
		lines = append(lines, strings.Join(strings.Fields(l), " "))
	}
	return lines
}

// tsRowLine is one table row: the score to four places, then each cell Go-quoted.
func tsRowLine(score float64, cells ...string) string {
	line := fmt.Sprintf("%.4f", score)
	for _, c := range cells {
		line += " " + strconv.Quote(c)
	}
	return line
}

func TestTopicSearch_Tables(t *testing.T) {
	t.Parallel()
	d, bot := tsStart(t)
	tg := matrixTopicTarget(d)
	complete := []string{"", "--- (no more results)"}

	t.Run("across Topics", func(t *testing.T) {
		t.Parallel()
		ctx := topicStepCtx(t)
		req := tsLexical(testkit.TopicSearchWordA)
		want := []string{"SCORE DISPLAY KEY VALUE"}
		for _, row := range tsSearch(t, ctx, tg, req, bot).Search.Results {
			want = append(want, tsRowLine(row.Score, row.DisplayKey, row.Value))
		}
		if got := tsTable(t, ctx, d, req, bot); !slices.Equal(got, append(want, complete...)) {
			t.Errorf("table %q; want %q", got, append(want, complete...))
		}
	})

	t.Run("within one Topic", func(t *testing.T) {
		t.Parallel()
		ctx := topicStepCtx(t)
		req := tsIn(tsLexical(testkit.TopicSearchWordC), testkit.TopicSearchKeyMeadow)
		want := []string{"SCORE VALUE"}
		for _, row := range tsSearch(t, ctx, tg, req, bot).Search.Results {
			want = append(want, tsRowLine(row.Score, row.Value))
		}
		if len(want) != 4 {
			t.Fatalf("test-setup: %d rows within the Topic; want its three values", len(want)-1)
		}
		if got := tsTable(t, ctx, d, req, bot); !slices.Equal(got, append(want, complete...)) {
			t.Errorf("table %q; want %q", got, append(want, complete...))
		}
	})

	t.Run("no match", func(t *testing.T) {
		t.Parallel()
		ctx := topicStepCtx(t)
		if got, want := tsTable(t, ctx, d, tsLexical(testkit.TopicSearchWordE), bot), append([]string{"SCORE DISPLAY KEY VALUE"}, complete...); !slices.Equal(got, want) {
			t.Errorf("table %q; want %q", got, want)
		}
	})

	t.Run("refusals are one line", func(t *testing.T) {
		t.Parallel()
		ctx := topicStepCtx(t)
		for _, row := range []struct {
			name string
			req  testkit.TopicRequest
			want string
		}{
			{"a mode that is no Topic mode", tsInMode(testkit.TopicSearchWordA, testkit.TopicModeArg(testkit.StatusQueryModeBrowse)), core.TopicModeError(testkit.StatusQueryModeBrowse).Error()},
		} {
			out, err := testkit.RunCLITopicTable(ctx, d.CLI, row.req, bot)
			if err != nil {
				t.Fatalf("%s: %v", row.name, err)
			}
			if out.ExitCode == 0 || out.Stdout != "" || strings.TrimSuffix(out.Stderr, "\n") != testkit.CLIRefusalPrefix+row.want {
				t.Errorf("%s: exit %d, stdout %q, stderr %q; want a failure printing %q", row.name, out.ExitCode, out.Stdout, out.Stderr, testkit.CLIRefusalPrefix+row.want)
			}
		}
	})
}

// tsOverBound is a text one byte over the embedding bound.
func tsOverBound(t *testing.T) string {
	t.Helper()
	for _, c := range testkit.TopicSearchSizeCases() {
		if c.Size > core.TopicEmbeddingBound && !c.EscapeHeavy {
			return c.Text
		}
	}
	t.Fatal("test-setup: no over-bound size case")
	return ""
}

func TestTopicSearch_TextAndModeRefusals(t *testing.T) {
	t.Parallel()
	d, bot := tsStart(t)
	tg := matrixTopicTarget(d)
	lexical := testkit.TopicModeArg(core.TopicSearchModeLexical)
	browse := testkit.TopicModeArg(testkit.StatusQueryModeBrowse)
	word := testkit.TopicSearchWordA
	over := tsOverBound(t)
	tooLarge := core.TopicSearchTextTooLargeError(int64(len(over))).Error()
	emptyKey := testkit.TopicKeyArg("")
	tooBigK := testkit.TopicKArg(int64(core.MaxK) + 1)
	noBudget := testkit.TopicMaxTotalArg(0)

	with := func(req testkit.TopicRequest, f func(*testkit.TopicRequest)) testkit.TopicRequest {
		f(&req)
		return req
	}
	rows := []struct {
		name string
		req  testkit.TopicRequest
		want string
	}{
		// RS-8: the text.
		{"text missing", testkit.TopicRequest{Op: testkit.TopicOpSearch, Mode: lexical}, core.TopicTextTextRequired},
		{"text empty", tsInMode("", lexical), core.TopicTextTextRequired},
		{"text only spaces", tsInMode("   ", lexical), core.TopicTextTextRequired},
		{"text only whitespace characters", tsInMode(" \t\n ", lexical), core.TopicTextTextRequired},
		{"text empty in the default mode", tsInMode("", nil), core.TopicTextTextRequired},
		// RS-8: the mode, Go-quoted.
		{"mode browse", tsInMode(word, browse), core.TopicModeError(testkit.StatusQueryModeBrowse).Error()},
		{"mode empty", tsInMode(word, testkit.TopicModeArg("")), core.TopicModeError("").Error()},
		{"mode in capitals", tsInMode(word, testkit.TopicModeArg(strings.ToUpper(core.TopicSearchModeLexical))), core.TopicModeError(strings.ToUpper(core.TopicSearchModeLexical)).Error()},
		// CE-23: tier 5 in the documented order, text, key, mode, k, max_total.
		{"text before key", with(tsInMode("", browse), func(r *testkit.TopicRequest) { r.Key = emptyKey; r.K = tooBigK }), core.TopicTextTextRequired},
		{"key before mode", with(tsInMode(word, browse), func(r *testkit.TopicRequest) { r.Key = emptyKey }), core.ErrTopicKeyEmpty.Error()},
		{"mode before k", with(tsInMode(word, browse), func(r *testkit.TopicRequest) { r.K = tooBigK }), core.TopicModeError(testkit.StatusQueryModeBrowse).Error()},
		{"k before max_total", with(tsLexical(word), func(r *testkit.TopicRequest) { r.K = tooBigK; r.MaxTotal = noBudget }), core.TopicKTooLargeError(int64(core.MaxK) + 1).Error()},
		{"max_total alone", with(tsLexical(word), func(r *testkit.TopicRequest) { r.MaxTotal = noBudget }), core.TopicMaxTotalTooSmallError(0).Error()},
		{"k before the embedding backend", with(tsInMode(word, testkit.TopicModeArg(core.TopicSearchModeSemantic)), func(r *testkit.TopicRequest) { r.K = tooBigK }), core.TopicKTooLargeError(int64(core.MaxK) + 1).Error()},
		{"mode before the embedding backend", tsInMode(word, browse), core.TopicModeError(testkit.StatusQueryModeBrowse).Error()},
		// CE-23: the byte limit follows the effective mode.
		{"over the limit in the default mode", tsInMode(over, nil), tooLarge},
		{"over the limit in semantic", tsInMode(over, testkit.TopicModeArg(core.TopicSearchModeSemantic)), tooLarge},
		{"over the limit in hybrid", tsInMode(over, testkit.TopicModeArg(core.TopicSearchModeHybrid)), tooLarge},
		{"over the limit beside an invalid mode", tsInMode(over, browse), core.TopicModeError(testkit.StatusQueryModeBrowse).Error()},
		{"over the limit beside an empty mode", tsInMode(over, testkit.TopicModeArg("")), core.TopicModeError("").Error()},
		{"over the limit before a bad key in the default mode", with(tsInMode(over, nil), func(r *testkit.TopicRequest) { r.Key = emptyKey }), tooLarge},
		{"over the limit before a bad k in semantic", with(tsInMode(over, testkit.TopicModeArg(core.TopicSearchModeSemantic)), func(r *testkit.TopicRequest) { r.K = tooBigK }), tooLarge},
		{"over the limit in lexical, a bad key", with(tsInMode(over, lexical), func(r *testkit.TopicRequest) { r.Key = emptyKey }), core.ErrTopicKeyEmpty.Error()},
		{"over the limit beside an invalid mode and a bad key", with(tsInMode(over, browse), func(r *testkit.TopicRequest) { r.Key = emptyKey }), core.ErrTopicKeyEmpty.Error()},
	}
	for _, row := range rows {
		t.Run(strings.ReplaceAll(row.name, " ", "_"), func(t *testing.T) {
			t.Parallel()
			tg.refusal(t, topicStepCtx(t), row.req, bot, row.want)
		})
	}
}

// tsSettledEmbeds returns tei's embed request count once two reads a poll
// apart agree: the deployment's own ingest has stopped embedding.
func tsSettledEmbeds(t *testing.T, ctx context.Context, tei *testkit.FakeTEIServer) int64 {
	t.Helper()
	prev := tei.EmbedRequests()
	for {
		select {
		case <-ctx.Done():
			t.Fatalf("the embed request count never settled: %v", ctx.Err())
		case <-time.After(250 * time.Millisecond):
		}
		if n := tei.EmbedRequests(); n == prev {
			return n
		} else {
			prev = n
		}
	}
}

func TestTopicSearch_EmbeddingBackendUnavailable(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	tei := testkit.StartFakeTEIServer(t)
	d, bot := tsStartModel(t, tei.ModelID(), config.EmbedderEnvVar+"=", config.TEIEndpointEnvVar+"="+tei.URL)
	tg := matrixTopicTarget(d)
	before := tsSettledEmbeds(t, ctx, tei)
	tei.SetHealthy(false)
	tei.SetEmbedOutage(true)

	for _, row := range []struct {
		name string
		mode *string
	}{
		{"the default mode", nil},
		{"semantic", testkit.TopicModeArg(core.TopicSearchModeSemantic)},
		{"hybrid", testkit.TopicModeArg(core.TopicSearchModeHybrid)},
	} {
		t.Run(row.name, func(t *testing.T) {
			ctx := topicStepCtx(t)
			tg.refusal(t, ctx, tsInMode(testkit.TopicSearchWordA, row.mode), bot, core.TopicTextEmbedderUnavailable)
			tg.refusal(t, ctx, tsIn(tsInMode(testkit.TopicSearchWordA, row.mode), testkit.TopicSearchKeyHarbor), bot, core.TopicTextEmbedderUnavailable)
		})
	}
	// Lexical is served all the while and sends no embed request.
	beforeLexical := tei.EmbedRequests()
	tsRequireHits(t, "lexical", tsSearch(t, ctx, tg, tsLexical(testkit.TopicSearchWordC), bot), false, testkit.TopicSearchCases[2].Want)
	if after := tei.EmbedRequests(); after != beforeLexical {
		t.Errorf("lexical sent %d embed requests", after-beforeLexical)
	}
	for _, entry := range tei.EmbedRequestLog()[before:] {
		if entry.Inputs != 1 || entry.Truncate != testkit.TEITruncateFalse || entry.Status != 503 {
			t.Errorf("outage query wire: %+v", entry)
		}
	}
}

func TestTopicSearch_EmbeddingByteLimit(t *testing.T) {
	t.Parallel()
	for _, embedder := range []string{"embedder up", "embedder down"} {
		t.Run(embedder, func(t *testing.T) {
			t.Parallel()
			var env []string
			var model string
			if embedder == "embedder down" {
				env = []string{config.EmbedderEnvVar + "=", config.TEIEndpointEnvVar + "=http://127.0.0.1:" + strconv.Itoa(testkit.ReserveClosedPort(t))}
			} else {
				tei := testkit.StartFakeTEIServer(t)
				model = tei.ModelID()
				env = []string{config.EmbedderEnvVar + "=", config.TEIEndpointEnvVar + "=" + tei.URL}
			}
			d, bot := tsStartModel(t, model, env...)
			if model != "" {
				testkit.WaitTopicEmbedded(t, d.StateDir)
			}
			tg := matrixTopicTarget(d)
			modes := map[string]*string{
				"the default mode": nil,
				"semantic":         testkit.TopicModeArg(core.TopicSearchModeSemantic),
				"hybrid":           testkit.TopicModeArg(core.TopicSearchModeHybrid),
			}
			for _, size := range testkit.TopicSearchSizeCases() {
				over := size.Size > core.TopicEmbeddingBound
				t.Run(strings.ReplaceAll(size.Name, " ", "_"), func(t *testing.T) {
					t.Parallel()
					ctx := topicStepCtx(t)
					want := core.TopicTextEmbedderUnavailable
					if over {
						want = core.TopicSearchTextTooLargeError(int64(size.Size)).Error()
					}
					for name, mode := range modes {
						if !over && embedder == "embedder up" {
							r := tsSearch(t, ctx, tg, tsInMode(size.Text, mode), bot)
							if r.Search.NotYetSearchable == nil || *r.Search.NotYetSearchable != 0 {
								t.Errorf("%s at bound: %+v", name, r.Search)
							}
							tsRequireHits(t, name+" at bound", r, false, testkit.TopicSearchAllHits())
							continue
						}
						tg.refusal(t, ctx, tsInMode(size.Text, mode), bot, want)
						if over && !strings.Contains(want, strconv.Itoa(core.TopicEmbeddingBound)+"-byte") {
							t.Errorf("%s: the refusal %q does not name the %d-byte limit", name, want, core.TopicEmbeddingBound)
						}
					}
					// Lexical search has no such bound and needs no embedder.
					r := tsSearch(t, ctx, tg, tsInMode(size.Text, testkit.TopicModeArg(core.TopicSearchModeLexical)), bot)
					if len(r.Search.Results) != 0 {
						t.Errorf("lexical search of %d bytes returned %+v; want no match", size.Size, r.Search.Results)
					}
				})
			}
			t.Run("lexical search with the embedder in this state", func(t *testing.T) {
				ctx := topicStepCtx(t)
				tsRequireHits(t, "lexical", tsSearch(t, ctx, tg, tsLexical(testkit.TopicSearchWordC), bot), false, testkit.TopicSearchCases[2].Want)
			})
		})
	}
}

func TestTopicSearch_RawText(t *testing.T) {
	t.Parallel()
	d, bot := tsStart(t)
	cli := testkit.TopicRawSearchCLIRequests()
	for _, c := range testkit.TopicRawSearchCases() {
		t.Run(strings.ReplaceAll(c.Name, " ", "_"), func(t *testing.T) {
			t.Parallel()
			ctx := topicStepCtx(t)
			req, ok := cli[c.Name]
			if !ok {
				t.Fatalf("test-setup: no CLI request for %q", c.Name)
			}
			cliRes, err := testkit.RunCLITopic(ctx, d.CLI, req, bot)
			if err != nil {
				t.Fatalf("RunCLITopic: %v", err)
			}
			httpRes, err := testkit.RunMCPTopicRaw(ctx, d.Serve, testkit.TopicOpSearch, c.Args, bot)
			if err != nil {
				t.Fatalf("RunMCPTopicRaw: %v", err)
			}
			results := map[string]testkit.TopicResult{"cli": cliRes, "http": httpRes}
			if err := testkit.CheckTopicEquivalence(results); err != nil {
				t.Error(err)
			}
			for label, r := range results {
				text, rejected, _, err := testkit.TopicCanonical(r)
				if err != nil {
					t.Errorf("%s: %v", label, err)
				}
				switch {
				case c.WantText != "" && (!rejected || text != c.WantText):
					t.Errorf("%s: %q, rejected %v; want the refusal %q", label, text, rejected, c.WantText)
				case c.WantText == "" && rejected:
					t.Errorf("%s: refused with %q; want a search page", label, text)
				}
			}
		})
	}
}

// tsMessageQueries are the message searches of the separation test: the
// words, lexical, as the bot.
func tsMessageQueries(bot testkit.SurfaceCaller) []testkit.SurfaceRequest {
	return []testkit.SurfaceRequest{
		{Text: testkit.TopicSearchWordA + " " + testkit.TopicSearchWordB, Mode: "lexical", Caller: bot},
		{Text: testkit.TopicSearchSeparationMarker, Mode: "lexical", Caller: bot},
	}
}

func TestTopicSearch_MessageCorpusSeparation(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := testkit.StartVisibilityMatrix(t, testkit.MatrixOptions{NoStart: true})
	bot := kvBot(d)
	d.SeedTopics(t, testkit.TopicsConfigDefaults(), testkit.TopicOwnerSeed{Owner: testkit.RosterBotFresh.Poster, Seeds: testkit.TopicSearchSeeds()})
	d.Start(t)
	d.AppendScript(t, ctx, testkit.TopicSearchSeparationScript)
	tg := matrixTopicTarget(d)
	queries := tsMessageQueries(bot)

	// Wait until the message is searchable: poll the message search.
	deadline := time.Now().Add(topicStepTimeout / 2)
	for {
		o := d.QueryMCP(t, ctx, queries[1])
		if !o.Refused && o.Page != nil && len(o.Page.Results) > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the message search found no message before the deadline: %+v", o)
		}
		time.Sleep(50 * time.Millisecond)
	}
	pagesBefore := kvQueryPages(t, ctx, d, queries)
	for i, page := range pagesBefore {
		if !strings.Contains(page, testkit.TopicSearchSeparationMarker) {
			t.Errorf("message query %d: %s; want the message", i, page)
		}
	}

	// A Topic search for the same words returns Topic values only, never the
	// message, and the message search returns no Topic value.
	words := testkit.TopicSearchWordA + " " + testkit.TopicSearchWordB
	r := tsSearch(t, ctx, tg, tsLexical(words), bot)
	if len(r.Search.Results) == 0 {
		t.Fatalf("the Topic search for %q found nothing", words)
	}
	for _, h := range testkit.TopicSearchHits(r) {
		if strings.Contains(h.Value, testkit.TopicSearchSeparationMarker) || h.Value == testkit.TopicSearchSeparationText {
			t.Errorf("the Topic search returned the message %q", h.Value)
		}
	}
	if marker := tsSearch(t, ctx, tg, tsLexical(testkit.TopicSearchSeparationMarker), bot); len(marker.Search.Results) != 0 {
		t.Errorf("the Topic search for the message's own word returned %+v; want nothing", marker.Search.Results)
	}
	var topicValues []string
	for _, seed := range testkit.TopicSearchSeeds() {
		for _, v := range seed.Values {
			topicValues = append(topicValues, string(v))
		}
	}
	for i, page := range pagesBefore {
		for _, v := range topicValues {
			if strings.Contains(page, strconv.Quote(v)) {
				t.Errorf("message query %d returned the Topic value %q: %s", i, v, page)
			}
		}
	}

	// Message search is unchanged by Topic data: add Topics holding the words
	// and the message's own marker, and every message page stays the same.
	word := testkit.TopicSearchWordA + " " + testkit.TopicSearchWordB + " " + testkit.TopicSearchSeparationMarker
	kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(testkit.TopicAddKeys(2)[0], word))
	kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(testkit.TopicAddKeys(2)[1], word, testkit.TopicSearchSeparationText))
	if pagesAfter := kvQueryPages(t, ctx, d, queries); !slices.Equal(pagesBefore, pagesAfter) {
		t.Errorf("message search changed after the Topic adds:\nbefore %q\nafter  %q", pagesBefore, pagesAfter)
	}
	// And the Topic search sees the new values and still no message.
	after := tsSearch(t, ctx, tg, tsLexical(testkit.TopicSearchSeparationMarker), bot)
	got := testkit.TopicSearchValues(after)
	slices.Sort(got)
	wantValues := []string{word, word, testkit.TopicSearchSeparationText}
	slices.Sort(wantValues)
	if !slices.Equal(got, wantValues) {
		t.Errorf("the Topic search for the marker returned %q; want the three Topic values added %q", got, wantValues)
	}
}

// tsSemanticStart reuses the shared five-value world and waits for the
// running producer before comparing full pages across surfaces.
func tsSemanticStart(t *testing.T) (*testkit.MatrixDeployment, testkit.SurfaceCaller) {
	t.Helper()
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
	d.SeedTopics(t, testkit.TopicsConfigDefaults(), testkit.TopicOwnerSeed{Owner: testkit.RosterBotFresh.Poster, Seeds: testkit.TopicSemanticSeeds()})
	d.Start(t)
	testkit.WaitTopicEmbedded(t, d.StateDir)
	return d, kvBot(d)
}

func TestTopicSearch_SemanticHybridMatchesCountsAndChains(t *testing.T) {
	t.Parallel()
	d, bot := tsSemanticStart(t)
	tg, ctx := matrixTopicTarget(d), topicStepCtx(t)
	for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
		for _, key := range []string{"", testkit.TopicSemanticKeyA} {
			t.Run(mode+"/"+key, func(t *testing.T) {
				req := tsInMode(testkit.TopicSemanticQuery, testkit.TopicModeArg(mode))
				pending := int64(0)
				want := kvHits(testkit.TopicSemanticKeyA, testkit.TopicSemanticMeaning, testkit.TopicSemanticNeither, testkit.TopicSemanticBoth)
				if key == "" {
					want = append(want, kvHits(testkit.TopicSemanticKeyB, testkit.TopicSemanticFirst, testkit.TopicSemanticSecond)...)
				}
				if key != "" {
					req.Key = testkit.TopicKeyArg(key)
				}
				full := tsSearch(t, ctx, tg, req, bot)
				tsRequireHits(t, mode, full, key != "", want)
				if full.Search.NotYetSearchable == nil || *full.Search.NotYetSearchable != pending {
					t.Fatalf("pending count: %+v; want %d", full.Search, pending)
				}
				if mode == core.TopicSearchModeSemantic && full.Search.Results[0].Value != testkit.TopicSemanticBoth {
					t.Fatal("the exact query match must rank nearest after draining")
				}
				for i := 1; i < len(full.Search.Results); i++ {
					if full.Search.Results[i].Score > full.Search.Results[i-1].Score {
						t.Fatal("scores rise down the page")
					}
				}
				if again := tsSearch(t, ctx, tg, req, bot); string(again.Output) != string(full.Output) {
					t.Fatal("repeat changed order or scores")
				}
				// Both directions hand off the same cursor to the other surface. Compare
				// every full page, including exact score bits, count and next cursor.
				req.K = testkit.TopicKArg(1)
				var firstChain []testkit.TopicResult
				for _, surfaces := range [][]string{{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP}, {testkit.StatusSurfaceMCP, testkit.StatusSurfaceCLI}} {
					pages := d.TopicPages(t, ctx, req, bot, 0, surfaces...)
					var rows []core.TopicSearchRow
					for i, page := range pages {
						if page.Search.NotYetSearchable == nil || *page.Search.NotYetSearchable != pending {
							t.Fatalf("page %d lost count", i)
						}
						rows = append(rows, page.Search.Results...)
						if firstChain != nil && !bytes.Equal(bytes.TrimSuffix(page.Output, []byte("\n")), bytes.TrimSuffix(firstChain[i].Output, []byte("\n"))) {
							t.Fatalf("cross-surface page %d differs", i)
						}
					}
					if !slices.Equal(rows, full.Search.Results) {
						t.Fatal("chain repeated, skipped or changed scores")
					}
					firstChain = pages
				}
				table, err := testkit.RunCLITopicTable(ctx, d.CLI, req, bot)
				if err != nil || table.ExitCode != 0 || !strings.Contains(table.Stdout, fmt.Sprintf("--- not yet searchable: %d\n\n--- ", pending)) {
					t.Fatalf("table count: %+v %v", table, err)
				}
			})
		}
	}
	// A complete recording reports explicit zero, rather than omitting the field.
	testkit.WaitTopicEmbedded(t, d.StateDir)
	for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
		page := tsSearch(t, ctx, tg, tsInMode(testkit.TopicSemanticQuery, testkit.TopicModeArg(mode)), bot)
		if page.Search.NotYetSearchable == nil || *page.Search.NotYetSearchable != 0 {
			t.Fatalf("fully seeded: %+v", page.Search)
		}
	}
}

func TestTopicSearch_InterimWithoutVectorsAndNoCurrentModel(t *testing.T) {
	t.Parallel()
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
	d.SeedTopics(t, testkit.TopicsConfigDefaults(), testkit.TopicOwnerSeed{Owner: testkit.RosterBotFresh.Poster, Seeds: testkit.TopicSemanticSeeds()})
	tsRecordModel(t, d)
	bot, ctx := kvBot(d), topicStepCtx(t)
	// Interim states are stable through one-shot CLI before serve owns work.
	semantic, err := testkit.RunCLITopic(ctx, d.CLI, tsInMode(testkit.TopicSemanticQuery, nil), bot)
	if err != nil || semantic.Search == nil || len(semantic.Search.Results) != 0 || semantic.Search.NotYetSearchable == nil || *semantic.Search.NotYetSearchable != 5 {
		t.Fatalf("interim semantic=%+v %v", semantic.Search, err)
	}
	hybrid, err := testkit.RunCLITopic(ctx, d.CLI, tsInMode(testkit.TopicSemanticQuery, testkit.TopicModeArg(core.TopicSearchModeHybrid)), bot)
	if err != nil {
		t.Fatal(err)
	}
	tsRequireHits(t, "hybrid any-word interim", hybrid, false, []testkit.TopicSearchHit{{DisplayKey: testkit.TopicSemanticKeyA, Value: testkit.TopicSemanticBoth}, {DisplayKey: testkit.TopicSemanticKeyB, Value: testkit.TopicSemanticFirst}, {DisplayKey: testkit.TopicSemanticKeyB, Value: testkit.TopicSemanticSecond}})
	if hybrid.Search.NotYetSearchable == nil || *hybrid.Search.NotYetSearchable != 5 {
		t.Fatal("interim hybrid count")
	}
	d.Start(t)
	testkit.WaitTopicEmbedded(t, d.StateDir)
	for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
		out := tsSearch(t, ctx, matrixTopicTarget(d), tsInMode(testkit.TopicSemanticQuery, testkit.TopicModeArg(mode)), bot)
		if out.Search.NotYetSearchable == nil || *out.Search.NotYetSearchable != 0 || len(out.Search.Results) != 5 {
			t.Fatalf("served values did not drain: %+v", out.Search)
		}
	}
	fresh := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
	for _, mode := range []*string{nil, testkit.TopicModeArg(core.TopicSearchModeHybrid)} {
		matrixTopicTarget(fresh).refusal(t, ctx, tsInMode(testkit.TopicSemanticQuery, mode), kvBot(fresh), core.TopicTextEmbedderUnavailable)
	}
}

func TestTopicSearch_QueryWireAndWholeInputRefusalOutsideGate(t *testing.T) {
	t.Parallel()
	tei := testkit.StartFakeTEIServer(t)
	gate := filepath.Join(t.TempDir(), embedgate.EnvLog)
	d, bot := tsStartModel(t, tei.ModelID(), config.EmbedderEnvVar+"="+config.EmbedderTierTEI, config.TEIEndpointEnvVar+"="+tei.URL, embedgate.EnvLog+"="+gate)
	tg, ctx := matrixTopicTarget(d), topicStepCtx(t)
	before := tsSettledEmbeds(t, ctx, tei)
	readGate := func() []byte {
		b, err := os.ReadFile(gate)
		if err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
		return b
	}
	gateBefore := readGate()
	for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
		for _, surface := range pgSurfaces {
			req := tsInMode(testkit.TopicSemanticQuery, testkit.TopicModeArg(mode))
			n := len(tei.EmbedRequestLog())
			r := d.TopicOn(t, ctx, surface, req, bot)
			if r.Rejected() || r.Search == nil {
				t.Fatalf("%s/%s: %s; model=%q wire=%+v", surface, mode, r.ErrorText, testkit.TopicCurrentModel(t, d.StateDir), tei.EmbedRequestLog())
			}
			log := tei.EmbedRequestLog()
			queries, probes := 0, 0
			for _, entry := range log[n:] {
				if entry.Inputs != 1 {
					t.Fatalf("query/probe was batched: %+v", entry)
				}
				if entry.Truncate == testkit.TEITruncateFalse {
					queries++
				} else if entry.Truncate == testkit.TEITruncateAbsent {
					probes++
				} else {
					t.Fatalf("truncation permitted: %+v", entry)
				}
			}
			// Runtime availability checks use /info only on both surfaces;
			// the query itself must be the only inference request.
			if queries != 1 || probes != 0 {
				t.Fatalf("%s/%s query wire: %+v", surface, mode, log[n:])
			}
		}
	}
	tsSearch(t, ctx, tg, tsLexical(testkit.TopicSearchWordA), bot)
	if tei.EmbedRequests() != before+4 {
		t.Fatal("lexical embedded or a query embedded more than once")
	}
	if !bytes.Equal(gateBefore, readGate()) {
		t.Fatal("interactive Topic search admitted background gate work")
	}
	tei.SetInputLimit(len(testkit.TopicSemanticQuery) - 1)
	for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
		req := tsInMode(testkit.TopicSemanticQuery, testkit.TopicModeArg(mode))
		tg.refusal(t, ctx, req, bot, testkit.TopicSemanticWantQueryTooLong)
		tg.refusal(t, ctx, tsIn(req, ""), bot, core.ErrTopicKeyEmpty.Error())
	}
}

// tsRecordModel prepares a one-shot-only fixture. Production CLI calls never
// reconcile; served fixtures let startup record the model instead.
func tsRecordModel(t *testing.T, d *testkit.MatrixDeployment) {
	t.Helper()
	e := testkit.TopicSemanticEmbedder(t)
	p, err := e.Probe(topicStepCtx(t))
	if err != nil {
		t.Fatal(err)
	}
	s, err := store.Open(d.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	testkit.RecordTopicTx(t, s)
	if err := s.RecordTopicModelAtNormalStart(topicStepCtx(t), p.ModelID); err != nil {
		t.Fatal(err)
	}
}
