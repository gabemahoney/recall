package acceptance

// Scope: Topic isolation over the real binaries (PRD II-7 for add, remove,
// delete, usage, search, alias add and alias remove, SR-17.6; Epics 6b, 8, 9
// and 4): bot A's responses to
// the shared script (testkit.TopicIsolationBotACoreAliasScript: bot A's adds,
// reads and status, then removes and deletes of keys and values bot B holds
// too, then lexical searches whose words bot B's rows hold as well, then alias
// adds and removes, the conflict and last-key refusals and reads by an alias,
// whose aliases bot B holds as keys and aliases of its own Topics) are byte
// for byte the same whether or not bot B's data
// (testkit.TopicIsolationBotBAliasScript) was written first.
//
// The script is run, not copied: each step's request is built from the
// script's data, and each response is checked against what the script states
// as well as compared between the two deployments, so a defect that reads
// bot B's rows in both runs the same way still fails. For each surface the
// CLI and MCP (serve over Streamable HTTP) there are two fresh deployments,
// one where bot B ran its script first and one without; then the CLI's
// transcript is compared with MCP's, so the four runs agree line for line.
// Topic responses carry no request id, so nothing is masked.
//
// A step with its own caps runs against a topics.yaml of exactly those caps
// (the CLI reads it on every call; serve reads it at start, so an MCP run
// restarts serve when the caps change) and the following steps run against
// the defaults again. A write waits for the state directory to hold no
// staged write before the next step reads (TopicStagedWrite), and for no
// clean-up to be outstanding. Both surfaces have a running serve for
// background embedding and clean-up; a one-shot CLI itself does neither. The
// in-process form of the same script is internal/core/topics_isolation_test.go.
//
// The script's reads are get and list chains that follow every cursor, and
// search chains that do (a search's score and cursor are the whole page's, so
// a score or a position that counted bot B's rows differs); each page's whole
// response, cursor included, is in the transcript. A search step waits first
// for no staged write and no clean-up outstanding, so its scores are taken
// from the settled index on both surfaces.
//
// The script's last step reads bot A's status: its owner block (SR-12) on
// the run's surface (the CLI's --json, or MCP's recall_status, equal to the
// CLI's) and the CLI table's topics line, which are bot A's own figures in
// every run.
//
// Bot B's usage is read again after bot A's run: it is still its own six
// Topics and its values.
//
// Not here: the per-operation behaviour of add, remove, delete and usage (topics_keys_values_
// test.go, topics_caps_test.go, topics_identity_test.go).

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"unicode/utf8"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// isolationRun is one deployment of the isolation test and the caps its
// config holds now.
type isolationRun struct {
	d       *testkit.MatrixDeployment
	surface string
	caps    testkit.TopicsCaps
}

// setCaps makes the deployment's caps those of step (the defaults when it
// sets none): the file is rewritten, and serve restarted when the MCP
// surface is the one under test and the caps changed.
func (r *isolationRun) setCaps(t *testing.T, step testkit.TopicIsolationStep) {
	t.Helper()
	want := testkit.TopicsConfigDefaults()
	if step.Caps != nil {
		want = *step.Caps
	}
	if want == r.caps {
		return
	}
	cfg := testkit.TopicsConfigAbsent()
	if step.Caps != nil {
		cfg = testkit.TopicsConfigOfCaps(want)
	}
	if r.surface == testkit.StatusSurfaceMCP {
		r.d.Stop(t)
	}
	cfg.Write(t, r.d.StateDir)
	if r.surface == testkit.StatusSurfaceMCP {
		r.d.Start(t)
	}
	r.caps = want
}

// run runs req for c on the run's surface, sending the exact bytes of the
// key and values over MCP when raw is set (an invalid UTF-8 key).
func (r *isolationRun) run(t *testing.T, req testkit.TopicRequest, c testkit.SurfaceCaller, raw bool) testkit.TopicResult {
	t.Helper()
	// Each call owns the existing operation budget; fixture setup, embedding
	// waits and earlier transcript calls cannot consume it.
	ctx, cancel := context.WithTimeout(t.Context(), topicStepTimeout)
	defer cancel()
	if raw && r.surface == testkit.StatusSurfaceMCP {
		res, err := testkit.RunMCPTopicRaw(ctx, r.d.Serve, req.Op, testkit.TopicRawArgsAddBytes(*req.Key, req.Values), c)
		if err != nil {
			t.Fatalf("MCP Topic %s: %v", req.Op, err)
		}
		return res
	}
	return r.d.TopicOn(t, ctx, r.surface, req, c)
}

// settle waits, after a write step, for the state directory to hold no staged
// write and no clean-up outstanding, so the next step reads a
// settled database.
func (r *isolationRun) settle(t *testing.T, step testkit.TopicIsolationStep) {
	t.Helper()
	testkit.WaitTopicCondition(t, "no stage in staging after "+step.Name, func() (bool, string) {
		staged := testkit.TopicStagedWrite(t, r.d.StateDir)
		return !staged, fmt.Sprintf("a stage in staging: %v", staged)
	})
	testkit.WaitTopicCleanupDone(t, r.d.StateDir)
}

// waitEmbedded observes this caller only; another owner's work cannot delay
// a semantic read or perturb a status transcript.
func (r *isolationRun) waitEmbedded(t *testing.T, c testkit.SurfaceCaller) {
	t.Helper()
	testkit.WaitTopicCondition(t, "isolation caller has current vectors", func() (bool, string) {
		ctx, cancel := context.WithTimeout(t.Context(), topicStepTimeout)
		defer cancel()
		st, err := testkit.RunMCPStatusCaller(ctx, r.d.Serve, c)
		if err != nil {
			return false, err.Error()
		}
		if st.Topics == nil || st.Topics.Owner == nil {
			return false, "owner block absent"
		}
		return st.Topics.Owner.NotYetSearchable == 0, fmt.Sprintf("own not yet searchable=%d", st.Topics.Owner.NotYetSearchable)
	})
}

// script runs steps as c and returns the transcript, a line per step,
// checking each response against the step's stated one.
func (r *isolationRun) script(t *testing.T, c testkit.SurfaceCaller, steps []testkit.TopicIsolationStep) []string {
	t.Helper()
	var transcript []string
	for _, step := range testkit.TopicIsolationBoundedSteps(steps) {
		r.setCaps(t, step)
		r.waitEmbedded(t, c)
		var res testkit.TopicResult
		switch step.Op {
		case testkit.TopicIsolationMerge:
			res = r.run(t, testkit.TopicMergeReq(step.Key, step.FromKey), c, false)
			if step.WantMerge == nil {
				t.Fatal("merge script lacks expected result")
			}
			requireCanonical(t, step.Name, res, *step.WantMerge)
			r.settle(t, step)
		case testkit.TopicIsolationAdd:
			strs := testkit.TopicItemStrings(step.Items)
			req := topicAddReq(step.Key, strs...)
			if len(step.Items) >= testkit.TopicStoreOverThreshold {
				req = topicAddReq(step.Key)
				req.Input = testkit.TopicInput{Mode: testkit.TopicInputFile, Items: strs}
			}
			res = r.run(t, req, c, !utf8.ValidString(step.Key))
			r.settle(t, step)
			switch {
			case step.WantRefusal != nil:
				if !res.Rejected() || res.ErrorText == "" || !strings.HasSuffix(res.ErrorText, step.WantRefusal.Error()) {
					t.Errorf("%s: %s: rejected %v, text %q; want the refusal %q", r.surface, step.Name, res.Rejected(), res.ErrorText, step.WantRefusal.Error())
				}
			case res.Rejected() || res.Add == nil || res.Add.Created != step.WantCreated || !slices.Equal(res.Add.Outcomes, step.WantOutcomes):
				t.Errorf("%s: %s: rejected %v (%q), add %+v; want created %v, outcomes %v", r.surface, step.Name, res.Rejected(), res.ErrorText, res.Add, step.WantCreated, step.WantOutcomes)
			}
		case testkit.TopicIsolationAliasAdd, testkit.TopicIsolationAliasRemove:
			op, got := testkit.TopicOpAliasAdd, func(res testkit.TopicResult) (bool, []string, bool) {
				if res.AliasAdd == nil {
					return false, nil, false
				}
				return res.AliasAdd.Found, res.AliasAdd.Outcomes, true
			}
			if step.Op == testkit.TopicIsolationAliasRemove {
				op, got = testkit.TopicOpAliasRemove, func(res testkit.TopicResult) (bool, []string, bool) {
					if res.AliasRemove == nil {
						return false, nil, false
					}
					return res.AliasRemove.Found, res.AliasRemove.Outcomes, true
				}
			}
			res = r.run(t, testkit.TopicAliasReq(op, step.Key, step.Aliases...), c, false)
			r.settle(t, step)
			if step.WantRefusal != nil {
				if !res.Rejected() || res.ErrorText == "" || !strings.HasSuffix(res.ErrorText, step.WantRefusal.Error()) {
					t.Errorf("%s: %s: rejected %v, text %q; want the refusal %q", r.surface, step.Name, res.Rejected(), res.ErrorText, step.WantRefusal.Error())
				}
				break
			}
			found, outcomes, ok := got(res)
			if res.Rejected() || !ok || found != step.WantFound || !slices.Equal(outcomes, step.WantOutcomes) {
				t.Errorf("%s: %s: rejected %v (%q), found %v, outcomes %v; want found %v, outcomes %v", r.surface, step.Name, res.Rejected(), res.ErrorText, found, outcomes, step.WantFound, step.WantOutcomes)
			}
		case testkit.TopicIsolationRemove:
			res = r.run(t, topicRemoveReq(step.Key, testkit.TopicItemStrings(step.Items)...), c, false)
			r.settle(t, step)
			if res.Rejected() || res.Remove == nil || res.Remove.Found != step.WantFound || res.Remove.Deleted != step.WantDeleted || !slices.Equal(res.Remove.Outcomes, step.WantOutcomes) {
				t.Errorf("%s: %s: rejected %v (%q), remove %+v; want found %v, deleted %v, outcomes %v", r.surface, step.Name, res.Rejected(), res.ErrorText, res.Remove, step.WantFound, step.WantDeleted, step.WantOutcomes)
			}
		case testkit.TopicIsolationDelete:
			res = r.run(t, topicDeleteReq(step.Key), c, false)
			r.settle(t, step)
			if res.Rejected() || res.Delete == nil || res.Delete.Found != step.WantFound || res.Delete.ValuesRemoved != step.WantValuesRemoved {
				t.Errorf("%s: %s: rejected %v (%q), delete %+v; want found %v, %d values removed", r.surface, step.Name, res.Rejected(), res.ErrorText, res.Delete, step.WantFound, step.WantValuesRemoved)
			}
		case testkit.TopicIsolationUsage:
			res = r.run(t, topicUsageReq(), c, false)
			if res.Rejected() || res.Usage == nil || res.Usage.TopicsUsed != step.WantTopics || res.Usage.ValuesUsed != step.WantValues {
				t.Errorf("%s: %s: rejected %v (%q), usage %+v; want %d Topics and %d values", r.surface, step.Name, res.Rejected(), res.ErrorText, res.Usage, step.WantTopics, step.WantValues)
			}
		case testkit.TopicIsolationGetChain, testkit.TopicIsolationListChain:
			transcript = append(transcript, r.chain(t, c, step))
			continue
		case testkit.TopicIsolationStatusOwner:
			testkit.WaitTopicAwaitingDrained(t, r.d.Serve, c)
			transcript = append(transcript, r.status(t, c, step))
			continue
		case testkit.TopicIsolationSearchChain:
			testkit.WaitTopicAwaitingDrained(t, r.d.Serve, c)
			transcript = append(transcript, r.searchChain(t, c, step))
			continue
		default:
			t.Fatalf("%s: unknown operation %d", step.Name, step.Op)
		}
		text, rejected, _, err := testkit.TopicCanonical(res)
		if err != nil {
			t.Fatalf("%s: %s: %v", r.surface, step.Name, err)
		}
		transcript = append(transcript, fmt.Sprintf("%s: rejected=%v %s", step.Name, rejected, text))
	}
	return transcript
}

// chain runs a get or list chain step: the first page at the step's page
// size, then every cursor until a page holds none. The transcript line holds
// every page's whole canonical response, cursor included; the pages must be
// the step's (count, found, items together in order).
func (r *isolationRun) chain(t *testing.T, c testkit.SurfaceCaller, step testkit.TopicIsolationStep) string {
	t.Helper()
	req := testkit.TopicRequest{Op: testkit.TopicOpGet, K: testkit.TopicKArg(step.K), Key: &step.Key}
	if step.Op == testkit.TopicIsolationListChain {
		req = testkit.TopicRequest{Op: testkit.TopicOpList, K: testkit.TopicKArg(step.K)}
	}
	var lines, items []string
	found := false
	for page := 1; ; page++ {
		res := r.run(t, req, c, false)
		if res.Rejected() {
			t.Fatalf("%s: %s: page %d rejected: %q", r.surface, step.Name, page, res.ErrorText)
		}
		text, _, _, err := testkit.TopicCanonical(res)
		if err != nil {
			t.Fatalf("%s: %s: %v", r.surface, step.Name, err)
		}
		lines = append(lines, text)
		items = append(items, testkit.TopicPageItems(res)...)
		if res.Get != nil {
			found = found || res.Get.Found
		}
		cursor := res.NextCursor()
		if cursor == "" {
			break
		}
		if page >= step.WantPages {
			t.Errorf("%s: %s: more than the %d pages the script states", r.surface, step.Name, step.WantPages)
			break
		}
		req = testkit.TopicRequest{Op: req.Op, Cursor: testkit.TopicCursorArg(cursor)}
	}
	if len(lines) != step.WantPages {
		t.Errorf("%s: %s: %d pages, want %d", r.surface, step.Name, len(lines), step.WantPages)
	}
	if step.Op == testkit.TopicIsolationGetChain && found != step.WantFound {
		t.Errorf("%s: %s: found %v, want %v", r.surface, step.Name, found, step.WantFound)
	}
	if !slices.Equal(items, step.WantItems) {
		t.Errorf("%s: %s: %d items, want %d", r.surface, step.Name, len(items), len(step.WantItems))
	}
	return step.Name + ": " + strings.Join(lines, "\n")
}

// searchChain runs a search chain step once staged writes and clean-up are
// done: the first page with the step's text, mode, key and page size, then
// every cursor until a page holds none. A step with a refusal runs once and
// must be refused with it. The transcript line holds every page's whole
// canonical response (scores and cursors included, nothing masked); the pages
// must be the step's (count and rows together, in order).
func (r *isolationRun) searchChain(t *testing.T, c testkit.SurfaceCaller, step testkit.TopicIsolationStep) string {
	t.Helper()
	r.waitEmbedded(t, c)
	testkit.WaitTopicCondition(t, "no stage in staging before "+step.Name, func() (bool, string) {
		staged := testkit.TopicStagedWrite(t, r.d.StateDir)
		return !staged, fmt.Sprintf("a stage in staging: %v", staged)
	})
	testkit.WaitTopicCleanupDone(t, r.d.StateDir)
	req := testkit.TopicRequest{Op: testkit.TopicOpSearch, Text: testkit.TopicTextArg(step.Text)}
	if step.Mode != "" {
		req.Mode = testkit.TopicModeArg(step.Mode)
	}
	if step.Key != "" {
		req.Key = testkit.TopicKeyArg(step.Key)
	}
	if step.K > 0 {
		req.K = testkit.TopicKArg(step.K)
	}
	if step.WantRefusal != nil {
		res := r.run(t, req, c, false)
		if !res.Rejected() || !strings.HasSuffix(res.ErrorText, step.WantRefusal.Error()) {
			t.Errorf("%s: %s: rejected %v, text %q; want the refusal %q", r.surface, step.Name, res.Rejected(), res.ErrorText, step.WantRefusal.Error())
		}
		text, rejected, _, err := testkit.TopicCanonical(res)
		if err != nil {
			t.Fatalf("%s: %s: %v", r.surface, step.Name, err)
		}
		return fmt.Sprintf("%s: rejected=%v %s", step.Name, rejected, text)
	}
	var lines []string
	var hits []testkit.TopicSearchHit
	for page := 1; ; page++ {
		res := r.run(t, req, c, false)
		if res.Rejected() || res.Search == nil {
			t.Fatalf("%s: %s: page %d rejected %v (%q), result %+v; want a search page", r.surface, step.Name, page, res.Rejected(), res.ErrorText, res.Search)
		}
		text, _, _, err := testkit.TopicCanonical(res)
		if err != nil {
			t.Fatalf("%s: %s: %v", r.surface, step.Name, err)
		}
		lines = append(lines, text)
		hits = append(hits, testkit.TopicSearchHits(res)...)
		cursor := res.NextCursor()
		if cursor == "" {
			break
		}
		if page >= step.WantPages {
			t.Errorf("%s: %s: more than the %d pages the script states", r.surface, step.Name, step.WantPages)
			break
		}
		req = testkit.TopicRequest{Op: req.Op, Cursor: testkit.TopicCursorArg(cursor)}
	}
	if len(lines) != step.WantPages {
		t.Errorf("%s: %s: %d pages, want %d", r.surface, step.Name, len(lines), step.WantPages)
	}
	if !slices.Equal(hits, step.WantHits) {
		t.Errorf("%s: %s: %d rows %q, want %d rows %q", r.surface, step.Name, len(hits), clipStrings(hits), len(step.WantHits), clipStrings(step.WantHits))
	}
	return step.Name + ": " + strings.Join(lines, "\n")
}

// status reads the caller's status: the owner block on the run's surface,
// which must be the step's, and the CLI's topics line from the table. With
// serve running, MCP's block must equal the CLI's. The transcript line is
// the surface's block as JSON and the table line, so it is the same on both
// surfaces.
func (r *isolationRun) status(t *testing.T, c testkit.SurfaceCaller, step testkit.TopicIsolationStep) string {
	t.Helper()
	r.waitEmbedded(t, c)
	read := func(surface string) (string, availability.Status) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), topicStepTimeout)
		defer cancel()
		var raw []byte
		if surface == testkit.StatusSurfaceMCP {
			text, err := testkit.RunMCPStatusTextCaller(ctx, r.d.Serve, c)
			if err != nil {
				t.Fatalf("%s: %s: recall_status: %v", r.surface, step.Name, err)
			}
			raw = []byte(text)
		} else {
			var err error
			if raw, err = testkit.RunCLIStatusOutputCaller(ctx, r.d.CLI, true, c); err != nil {
				t.Fatalf("%s: %s: recall status --json: %v", r.surface, step.Name, err)
			}
		}
		var st availability.Status
		if err := json.Unmarshal(raw, &st); err != nil {
			t.Fatalf("%s: %s: decode %s status: %v\n%s", r.surface, step.Name, surface, err, raw)
		}
		assertJSONKeys(t, r.surface+" "+step.Name+" ("+surface+")", raw, testkit.StatusFieldTopics, testkit.TopicsStatusKeysOwner)
		if st.Topics == nil || st.Topics.Owner == nil || *st.Topics.Owner != *step.WantTopicsStatus {
			t.Errorf("%s: %s: %s block %+v; want the owner block %+v", r.surface, step.Name, surface, st.Topics, *step.WantTopicsStatus)
		}
		return string(raw), st
	}
	_, cli := read(testkit.StatusSurfaceCLI)
	if r.surface == testkit.StatusSurfaceMCP {
		_, mcp := read(testkit.StatusSurfaceMCP)
		if !reflect.DeepEqual(mcp.Topics, cli.Topics) {
			t.Errorf("%s: %s: MCP block %+v differs from the CLI's %+v", r.surface, step.Name, mcp.Topics, cli.Topics)
		}
	}
	table, err := func() ([]byte, error) {
		ctx, cancel := context.WithTimeout(t.Context(), topicStepTimeout)
		defer cancel()
		return testkit.RunCLIStatusOutputCaller(ctx, r.d.CLI, false, c)
	}()
	if err != nil {
		t.Fatalf("%s: %s: recall status: %v", r.surface, step.Name, err)
	}
	o := step.WantTopicsStatus
	line := fmt.Sprintf(testkit.StatusTableTopicsOwnerFormat, o.TopicsUsed, o.ValuesUsed, o.BytesUsed, o.NotYetSearchable, o.AwaitingReembed)
	if countLines(string(table), line) != 1 {
		t.Errorf("%s: %s: the CLI table lacks one %q line:\n%s", r.surface, step.Name, line, table)
	}
	block, err := json.Marshal(cli.Topics)
	if err != nil {
		t.Fatalf("%s: %s: marshal the block: %v", r.surface, step.Name, err)
	}
	return step.Name + ": " + string(block) + "\n" + line
}

// TestTopicIsolation_BotAResponsesIgnoreBotB: see the file comment.
func TestTopicIsolation_BotAResponsesIgnoreBotB(t *testing.T) {
	t.Parallel()
	scriptA, scriptB := testkit.TopicIsolationBoundedSteps(testkit.TopicIsolationBotADrainedScript()), testkit.TopicIsolationBoundedSteps(testkit.TopicIsolationBotBAliasScript())
	names := make([]string, 0, len(scriptA))
	for _, step := range scriptA {
		names = append(names, step.Name)
	}
	for _, step := range testkit.TopicIsolationEmbeddingSearchSteps() {
		names = append(names, step.Name)
	}
	surfaces := []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP}

	var mu sync.Mutex
	transcripts := map[string][]string{}
	key := func(surface string, withB bool) string { return fmt.Sprintf("%s/with B %v", surface, withB) }

	t.Run("runs", func(t *testing.T) {
		for _, surface := range surfaces {
			for _, withB := range []bool{false, true} {
				t.Run(key(surface, withB), func(t *testing.T) {
					t.Parallel()
					var d *testkit.MatrixDeployment
					if surface == testkit.StatusSurfaceMCP {
						d = startUnseededTopicDeployment(t, nil)
					} else {
						d = testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
						tsRecordModel(t, d)
						d.Start(t)
					}
					r := &isolationRun{d: d, surface: surface, caps: testkit.TopicsConfigDefaults()}
					botA := d.Caller(testkit.RosterBotFresh)
					botB := d.Caller(testkit.CallerRosterEntry{Name: "bot B", Poster: testkit.TopicUsageBotTwo.Owner})
					if withB {
						r.script(t, botB, scriptB)
					}
					got := r.script(t, botA, scriptA)
					if withB {
						// Bot A's run left bot B's data as it was.
						r.script(t, botB, scriptB[len(scriptB)-1:])
					}
					// Append the worker-embedded semantic transcript after the
					// original staged writes, cleanup and status checks.
					addWorld := func(c testkit.SurfaceCaller) {
						for _, seed := range testkit.TopicSemanticSeeds() {
							out := r.run(t, topicAddReq(seed.Key, testkit.TopicItemStrings(seed.Values)...), c, false)
							requireAddResult(t, "semantic isolation seed", out, bulkAddWant(true, core.TopicOutcomeAdded, len(seed.Values)))
						}
						// The running worker supplies all current-model vectors below.
					}
					if withB {
						addWorld(botB)
					}
					addWorld(botA)
					r.waitEmbedded(t, botA)
					for _, step := range testkit.TopicIsolationEmbeddingSearchSteps() {
						r.waitEmbedded(t, botA)
						testkit.WaitTopicAwaitingDrained(t, d.Serve, botA)
						req := tsInMode(step.Text, nil)
						if step.Mode != "" {
							req.Mode = testkit.TopicModeArg(step.Mode)
						}
						if step.Key != "" {
							req.Key = testkit.TopicKeyArg(step.Key)
						}
						if step.Key == "" {
							req.K = testkit.TopicKArg(core.MaxK / 2)
							req.MaxTotal = testkit.TopicMaxTotalArg(core.MaxK)
						}
						var lines []string
						var rows []core.TopicSearchRow
						pending := int64(0)
						// Bound this complete pagination step independently of prior steps.
						pages := func() []testkit.TopicResult {
							ctx, cancel := context.WithTimeout(t.Context(), topicStepTimeout)
							defer cancel()
							return d.TopicPages(t, ctx, req, botA, 0, surface)
						}()
						for _, page := range pages {
							if page.Rejected() || page.Search == nil || page.Search.NotYetSearchable == nil {
								t.Fatal("semantic isolation read did not answer")
							}
							if *page.Search.NotYetSearchable != pending {
								t.Fatalf("isolation count=%d, want %d", *page.Search.NotYetSearchable, pending)
							}
							rows = append(rows, page.Search.Results...)
							text, _, _, err := testkit.TopicCanonical(page)
							if err != nil {
								t.Fatal(err)
							}
							lines = append(lines, text)
						}
						want := kvHits(testkit.TopicSemanticKeyA, testkit.TopicSemanticMeaning, testkit.TopicSemanticNeither, testkit.TopicSemanticBoth)
						if step.Key == "" {
							want = append(want, kvHits(testkit.TopicSemanticKeyB, testkit.TopicSemanticFirst, testkit.TopicSemanticSecond)...)
						}
						if step.Key == "" {
							want = append(want, testkit.TopicIsolationDrainedHits()...)
						}
						tsRequireHits(t, step.Name, testkit.TopicResult{Search: &core.TopicSearchResult{Results: rows}}, step.Key != "", want)
						got = append(got, step.Name+": "+strings.Join(lines, "\n"))
					}
					mu.Lock()
					transcripts[key(surface, withB)] = got
					mu.Unlock()
				})
			}
		}
	})

	base := transcripts[key(testkit.StatusSurfaceCLI, false)]
	if len(base) != len(names) {
		t.Fatalf("the CLI transcript has %d lines; want %d", len(base), len(names))
	}
	for k, got := range transcripts {
		if len(got) != len(names) {
			t.Errorf("%s: %d lines; want %d", k, len(got), len(names))
			continue
		}
		for i := range names {
			if got[i] != base[i] {
				t.Errorf("step %q: %s answers\n  %s\nthe CLI without bot B's data answers\n  %s", names[i], k, got[i], base[i])
			}
		}
	}
}
