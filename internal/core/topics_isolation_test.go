package core_test

// Scope: the in-process isolation script (SR-17.6's isolation rule, II-7,
// SR-2.3; the script starts with add and usage). Bot A runs the shared core
// script (testkit.TopicIsolationBotACoreScript: bot A's script, then remove and
// delete steps over keys and values bot B holds too) in two fresh deployments, as itself: one
// where bot B's data (testkit.TopicIsolationBotBScript) was written first,
// through core add, and one without it. Every response is recorded and the two
// transcripts must be byte for byte the same (results, usage and error texts;
// nothing is masked, Topic responses carry no request id); each response must
// also be the one the script states, so a path that read another owner in both
// runs the same way still fails. A core path that reads bot B's rows (a cap
// check counting both owners, a by-value lookup or key fold across owners)
// fails a step here.
//
// Both core forms run. The acceptance isolation test runs the same script
// over the surfaces; the script lives in testkit so neither copies it.
//
// The script ends with get and list chains: each follows every cursor, and
// every page, cursor bytes included, is in the transcript, so a cursor that
// differs once bot B's data is there fails the comparison.
//
// Bot A's status owner block (SR-12) is in the transcript after every add step,
// so the runs compare it at each write; the last step reads it again and it
// must be the script's.
//
// The script is testkit.TopicIsolationBotACoreAliasScript: the core script,
// then bot A's lexical searches (across Topics, within one by its fold-equal
// spelling, a key-only word, a tokenless word, the default mode's refusal, and
// two chains to the end of the budget). Each page's result as JSON (scores,
// flags, cursor bytes) is in the transcript. Bot B holds matching values, the
// same keys and the same words, and the test checks bot B's own search finds
// them, so the byte comparison is not vacuous. The script ends with bot A's
// alias add and alias remove steps (see the script's alias section); bot B's
// script, testkit.TopicIsolationBotBAliasScript, holds aliases of its own,
// among them one bot A adds, and the test checks bot B's own searches find
// its alias word and the key bot A removed. Reads follow every write: each
// add waits for no staged write, and each search first runs the worker's
// clean-up passes (no loop runs in process) and polls
// testkit.WaitTopicCleanupDone, so it reads the settled state.
//
// The embedding transcript uses TopicIsolationEmbeddingSearchSteps, seeded
// vectors and a settled staged add; it compares default/semantic/hybrid pages
// in both forms, including exact scores, nonzero counts and cursor bytes.
//
// Not here: the per-operation behaviour of add and usage
// (topics_ops_test.go) and the store's own owner scoping (internal/store).

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/worker"
	"github.com/gabemahoney/recall/testkit"
)

// isoRunTIS runs script as owner on form index form of fx and returns the
// transcript, a line per step, checking each response against the script.
func isoRunTIS(t *testing.T, fx *topicFixtureTI, d core.Deployment, form int, owner string, script []testkit.TopicIsolationStep) []string {
	t.Helper()
	ctx := context.Background()
	caller := core.DeclareCaller(owner)
	var transcript []string
	for _, step := range testkit.TopicIsolationBoundedSteps(script) {
		var opts []core.TopicOption
		if step.Caps != nil {
			opts = append(opts, capOptTO(*step.Caps))
		}
		var line string
		switch step.Op {
		case testkit.TopicIsolationAdd:
			res, err := addFormsTO[form].add(ctx, fx, d, testkit.CoreTopicAddRequest(caller, step.Key, step.Items...), opts...)
			switch {
			case step.WantRefusal != nil:
				if err == nil || !errorsIsTopicTIS(err, step.WantRefusal) {
					t.Errorf("%s: err %v, result %+v, want exactly %q", step.Name, err, res, step.WantRefusal.Error())
				}
			case err != nil:
				t.Errorf("%s: %v, want it accepted", step.Name, err)
			case res.Created != step.WantCreated || !slices.Equal(res.Outcomes, step.WantOutcomes):
				t.Errorf("%s: created %v outcomes %v, want %v and %v", step.Name, res.Created, res.Outcomes, step.WantCreated, step.WantOutcomes)
			}
			// A staged add settles before the next step is read (see the
			// script's header): no stage may still be staging.
			testkit.WaitTopicCondition(t, "no stage in staging after "+step.Name, func() (bool, string) {
				staged := testkit.TopicStagedWrite(t, fx.h.StateDir)
				return !staged, fmt.Sprintf("a stage in staging: %v", staged)
			})
			if err != nil {
				tier, _ := core.TopicErrorTier(err)
				line = fmt.Sprintf("refused tier=%d text=%q", tier, err.Error())
			} else {
				line = fmt.Sprintf("created=%v outcomes=%v", res.Created, res.Outcomes)
			}
		case testkit.TopicIsolationRemove:
			req := testkit.CoreTopicRemoveRequest(caller, step.Key, step.Items...)
			res, err := rmFormsTO[form].remove(ctx, fx, d, req, opts...)
			if err != nil || res.Found != step.WantFound || res.Deleted != step.WantDeleted || !slices.Equal(res.Outcomes, step.WantOutcomes) {
				t.Errorf("%s: (%+v, %v), want found %v deleted %v outcomes %v", step.Name, res, err, step.WantFound, step.WantDeleted, step.WantOutcomes)
			}
			line = fmt.Sprintf("%+v err=%v", res, err)
		case testkit.TopicIsolationDelete:
			res, err := rmFormsTO[form].del(ctx, fx, d, testkit.CoreTopicDeleteRequest(caller, step.Key), opts...)
			if err != nil || res.Found != step.WantFound || res.ValuesRemoved != step.WantValuesRemoved {
				t.Errorf("%s: (%+v, %v), want found %v with %d values removed", step.Name, res, err, step.WantFound, step.WantValuesRemoved)
			}
			line = fmt.Sprintf("%+v err=%v", res, err)
		case testkit.TopicIsolationUsage:
			res, err := topicFormsTI[form].usage(ctx, fx, d, core.TopicRequest{Caller: caller}, opts...)
			switch {
			case err != nil:
				t.Errorf("%s: %v", step.Name, err)
			case res.TopicsUsed != step.WantTopics || res.ValuesUsed != step.WantValues:
				t.Errorf("%s: usage %+v, want %d Topics and %d values", step.Name, res, step.WantTopics, step.WantValues)
			}
			line = fmt.Sprintf("%+v err=%v", res, err)
		case testkit.TopicIsolationGetChain, testkit.TopicIsolationListChain:
			line = isoChainTIS(t, fx, d, form, caller, step, opts)
		case testkit.TopicIsolationStatusOwner:
			line = isoStatusTIS(t, fx, d, caller, step)
		case testkit.TopicIsolationSearchChain:
			line = isoSearchTIS(t, fx, d, form, caller, step, opts)
		case testkit.TopicIsolationAliasAdd, testkit.TopicIsolationAliasRemove:
			line = isoAliasTIS(t, fx, d, form, caller, step, opts)
		default:
			t.Fatalf("%s: unknown operation %d", step.Name, step.Op)
		}
		transcript = append(transcript, step.Name+": "+line)
	}
	return transcript
}

// isoAliasTIS runs an alias add or alias remove step on form index form and
// checks the response against the step's: the refusal, or found and the
// outcomes. The line is the response as the surface returns it.
func isoAliasTIS(t *testing.T, fx *topicFixtureTI, d core.Deployment, form int, caller core.CallerDeclaration, step testkit.TopicIsolationStep, opts []core.TopicOption) string {
	t.Helper()
	ctx := context.Background()
	e := &addEnvTO{fx: fx, d: d}
	var found bool
	var outcomes []string
	var err error
	if step.Op == testkit.TopicIsolationAliasAdd {
		var res core.TopicAliasAddResult
		res, err = talFormsTO[form].add(ctx, e, testkit.CoreTopicAliasAddRequest(caller, step.Key, step.Aliases...), opts...)
		found, outcomes = res.Found, res.Outcomes
	} else {
		var res core.TopicAliasRemoveResult
		res, err = talFormsTO[form].remove(ctx, e, testkit.CoreTopicAliasRemoveRequest(caller, step.Key, step.Aliases...), opts...)
		found, outcomes = res.Found, res.Outcomes
	}
	switch {
	case step.WantRefusal != nil:
		if err == nil || !errorsIsTopicTIS(err, step.WantRefusal) {
			t.Errorf("%s: err %v, want exactly %q", step.Name, err, step.WantRefusal.Error())
		}
	case err != nil:
		t.Errorf("%s: %v, want it accepted", step.Name, err)
	case found != step.WantFound || outcomes == nil || !slices.Equal(outcomes, step.WantOutcomes):
		t.Errorf("%s: found %v outcomes %v, want %v and %v", step.Name, found, outcomes, step.WantFound, step.WantOutcomes)
	}
	if err != nil {
		tier, _ := core.TopicErrorTier(err)
		return fmt.Sprintf("refused tier=%d text=%q", tier, err.Error())
	}
	return fmt.Sprintf("found=%v outcomes=%#v", found, outcomes)
}

// isoOwnerBlockJSONTIS is the caller's status owner block as JSON, read over
// the fixture's store; a missing block is an error and reads "no owner block".
func isoOwnerBlockJSONTIS(t *testing.T, fx *topicFixtureTI, d core.Deployment, caller core.CallerDeclaration, name string) string {
	t.Helper()
	ctx := context.Background()
	st := core.Status(ctx, nil, d.StatusAudience(ctx, fx.h.Store, caller))
	if st.Topics == nil || st.Topics.Owner == nil {
		t.Errorf("%s: status carries topics %+v, want an owner block", name, st.Topics)
		return "no owner block"
	}
	b, err := json.Marshal(st.Topics.Owner)
	if err != nil {
		t.Fatalf("%s: marshal the owner block: %v", name, err)
	}
	return string(b)
}

// isoStatusTIS reads the caller's status over the fixture's store (no
// provider: the Topic block does not depend on one) and returns the owner
// block as the transcript line, which must be the step's.
func isoStatusTIS(t *testing.T, fx *topicFixtureTI, d core.Deployment, caller core.CallerDeclaration, step testkit.TopicIsolationStep) string {
	t.Helper()
	ctx := context.Background()
	st := core.Status(ctx, nil, d.StatusAudience(ctx, fx.h.Store, caller))
	if st.Topics == nil || st.Topics.Owner == nil {
		t.Errorf("%s: status carries topics %+v, want an owner block", step.Name, st.Topics)
		return "no owner block"
	}
	if *st.Topics.Owner != *step.WantTopicsStatus {
		t.Errorf("%s: owner block %+v, want %+v", step.Name, *st.Topics.Owner, *step.WantTopicsStatus)
	}
	return fmt.Sprintf("%+v", *st.Topics.Owner)
}

// isoChainTIS runs a get or list chain step on form index form: the first
// page at the step's page size, then every cursor, until a page holds none.
// Each page's whole result, cursor included, is the returned transcript line,
// and the pages must be the step's: their count, whether a get finds its
// Topic, and their items together, in order.
func isoChainTIS(t *testing.T, fx *topicFixtureTI, d core.Deployment, form int, caller core.CallerDeclaration, step testkit.TopicIsolationStep, opts []core.TopicOption) string {
	t.Helper()
	ctx := context.Background()
	opts = append([]core.TopicOption{core.WithTopicDeployment(d)}, opts...)
	req := core.TopicRequest{Caller: caller}
	params := core.TopicPageParams{K: step.K, KSupplied: true}
	var lines, items []string
	found := false
	for page := 1; ; page++ {
		var cursor string
		if step.Op == testkit.TopicIsolationGetChain {
			greq := core.TopicGetRequest{TopicRequest: req, TopicPageParams: params}
			if page == 1 {
				greq.Key, greq.KeySupplied = step.Key, true
			}
			var res core.TopicGetResult
			var err error
			if form == 0 {
				res, err = core.TopicGet(ctx, fx.h.Store, greq, opts...)
			} else {
				res, err = core.TopicGetStateDir(ctx, fx.h.StateDir, greq, opts...)
			}
			if err != nil {
				t.Fatalf("%s: page %d: %v", step.Name, page, err)
			}
			found = found || res.Found
			for _, v := range res.Results {
				items = append(items, v.Value)
			}
			cursor = res.Cursor
			lines = append(lines, fmt.Sprintf("%+v", res))
		} else {
			lreq := core.TopicListRequest{TopicRequest: req, TopicPageParams: params}
			var res core.TopicListResult
			var err error
			if form == 0 {
				res, err = core.TopicList(ctx, fx.h.Store, lreq, opts...)
			} else {
				res, err = core.TopicListStateDir(ctx, fx.h.StateDir, lreq, opts...)
			}
			if err != nil {
				t.Fatalf("%s: page %d: %v", step.Name, page, err)
			}
			for _, row := range res.Results {
				items = append(items, testkit.TopicListItem(row.DisplayKey, row.Aliases, row.Values))
			}
			cursor = res.Cursor
			lines = append(lines, fmt.Sprintf("%+v", res))
		}
		if cursor == "" {
			break
		}
		if page >= step.WantPages {
			t.Errorf("%s: more than the %d pages the script states", step.Name, step.WantPages)
			break
		}
		params = core.TopicPageParams{Cursor: cursor, CursorSupplied: true}
	}
	if len(lines) != step.WantPages {
		t.Errorf("%s: %d pages, want %d", step.Name, len(lines), step.WantPages)
	}
	if step.Op == testkit.TopicIsolationGetChain && found != step.WantFound {
		t.Errorf("%s: found %v, want %v", step.Name, found, step.WantFound)
	}
	if !slices.Equal(items, step.WantItems) {
		t.Errorf("%s: %d items, want %d (first difference: %s)", step.Name, len(items), len(step.WantItems), isoFirstDiffTIS(items, step.WantItems))
	}
	return strings.Join(lines, "\n")
}

// isoCleanUpTIS finishes the Topic clean-up outstanding in fx's database before
// a read: no clean-up loop runs in this process, so it runs the worker's
// passes itself (as the serve runtime's loop would), then polls until the
// database reports nothing outstanding. A search must read the settled state,
// never one a batch is part way through.
func isoCleanUpTIS(t *testing.T, fx *topicFixtureTI, name string) {
	t.Helper()
	w, err := worker.NewTopicCleanup(worker.TopicCleanupOptions{Store: fx.h.Store})
	if err != nil {
		t.Fatalf("%s: build the clean-up worker: %v", name, err)
	}
	ctx := context.Background()
	for range 10000 {
		ran, err := w.Step(ctx)
		if err != nil {
			t.Fatalf("%s: clean-up pass: %v", name, err)
		}
		if !ran {
			break
		}
	}
	testkit.WaitTopicCleanupDone(t, fx.h.StateDir)
}

// isoSearchTIS runs a search chain step on form index form: the first page,
// then every cursor, until a page holds none. Each page's whole result as
// JSON (scores, flags and the cursor's bytes included) is a line of the
// returned transcript, and the pages must be the step's: their count and their
// rows together, in order. A step that states a refusal must get exactly it,
// and its transcript line is the refusal's tier and text.
func isoSearchTIS(t *testing.T, fx *topicFixtureTI, d core.Deployment, form int, caller core.CallerDeclaration, step testkit.TopicIsolationStep, opts []core.TopicOption) string {
	t.Helper()
	ctx := context.Background()
	opts = append([]core.TopicOption{core.WithTopicDeployment(d)}, opts...)
	req := core.TopicSearchRequest{TopicRequest: core.TopicRequest{Caller: caller}, Text: step.Text, TextSupplied: true}
	if step.Mode != "" {
		req.Mode, req.ModeSupplied = step.Mode, true
	}
	if step.Key != "" {
		req.Key, req.KeySupplied = step.Key, true
	}
	if step.K > 0 {
		req.K, req.KSupplied = step.K, true
	}
	var lines []string
	var hits []testkit.TopicSearchHit
	isoCleanUpTIS(t, fx, step.Name)
	for page := 1; ; page++ {
		var res core.TopicSearchResult
		var err error
		if form == 0 {
			res, err = core.TopicSearch(ctx, fx.h.Store, req, opts...)
		} else {
			res, err = core.TopicSearchStateDir(ctx, fx.h.StateDir, req, opts...)
		}
		if step.WantRefusal != nil {
			if err == nil || !errorsIsTopicTIS(err, step.WantRefusal) {
				t.Errorf("%s: err %v, result %+v, want exactly %q", step.Name, err, res, step.WantRefusal.Error())
			}
			if err == nil {
				return "accepted"
			}
			tier, _ := core.TopicErrorTier(err)
			return fmt.Sprintf("refused tier=%d text=%q", tier, err.Error())
		}
		if err != nil {
			t.Fatalf("%s: page %d: %v", step.Name, page, err)
		}
		for _, r := range res.Results {
			hits = append(hits, testkit.TopicSearchHit{DisplayKey: r.DisplayKey, Value: r.Value})
		}
		b, err := json.Marshal(res)
		if err != nil {
			t.Fatalf("%s: marshal page %d: %v", step.Name, page, err)
		}
		lines = append(lines, string(b))
		if res.Cursor == "" {
			break
		}
		if page >= step.WantPages {
			t.Errorf("%s: more than the %d pages the script states", step.Name, step.WantPages)
			break
		}
		req = core.TopicSearchRequest{
			TopicRequest:    core.TopicRequest{Caller: caller},
			TopicPageParams: core.TopicPageParams{Cursor: res.Cursor, CursorSupplied: true},
		}
	}
	if len(lines) != step.WantPages {
		t.Errorf("%s: %d pages, want %d", step.Name, len(lines), step.WantPages)
	}
	if !slices.Equal(hits, step.WantHits) {
		t.Errorf("%s: %d rows, want %d (first difference: %s)", step.Name, len(hits), len(step.WantHits), isoFirstDiffHitTIS(hits, step.WantHits))
	}
	return strings.Join(lines, "\n")
}

// isoFirstDiffHitTIS names the first index at which a and b differ.
func isoFirstDiffHitTIS(a, b []testkit.TopicSearchHit) string {
	for i := 0; i < min(len(a), len(b)); i++ {
		if a[i] != b[i] {
			return fmt.Sprintf("row %d is %+v, want %+v", i, a[i], b[i])
		}
	}
	return "one is a prefix of the other"
}

// isoFirstDiffTIS names the first index at which a and b differ.
func isoFirstDiffTIS(a, b []string) string {
	for i := 0; i < min(len(a), len(b)); i++ {
		if a[i] != b[i] {
			return fmt.Sprintf("item %d is %q, want %q", i, a[i], b[i])
		}
	}
	return "one is a prefix of the other"
}

// errorsIsTopicTIS is exact equality of a Topic error: tier and text.
func errorsIsTopicTIS(err error, want *core.TopicError) bool {
	tier, ok := core.TopicErrorTier(err)
	return ok && tier == want.Tier() && err.Error() == want.Error()
}

// TestTopicsIsolation_BotAResponsesIgnoreBotB: see the file comment. Bot B's
// own script is checked against its stated responses as it is written, and
// bot B's usage is read again after bot A's run, so bot A's steps are shown
// not to have touched bot B either.
func TestTopicsIsolation_BotAResponsesIgnoreBotB(t *testing.T) {
	secrets := topicSecretsTI(t)
	botA, botB := testkit.TopicUsageBotOne.Owner, testkit.TopicUsageBotTwo.Owner
	scriptA, scriptB := testkit.TopicIsolationBoundedSteps(testkit.TopicIsolationBotACoreAliasScript()), testkit.TopicIsolationBoundedSteps(testkit.TopicIsolationBotBAliasScript())
	if botA == botB {
		t.Fatalf("premise: the two bots are one owner")
	}
	fresh := func(t *testing.T) (*topicFixtureTI, core.Deployment) {
		t.Helper()
		fx := loadTopicFixtureTI(t, secrets, false)
		testkit.RecordTopicTx(t, fx.h.Store)
		testkit.LogTopicTxToFile(t) // the state-directory form's own handles
		return fx, fx.enforcedTI(t)
	}
	for form, f := range addFormsTO {
		t.Run(f.name, func(t *testing.T) {
			withoutFx, withoutD := fresh(t)
			without := isoRunTIS(t, withoutFx, withoutD, form, botA, scriptA)

			withFx, withD := fresh(t)
			isoRunTIS(t, withFx, withD, form, botB, scriptB)
			with := isoRunTIS(t, withFx, withD, form, botA, scriptA)

			if len(with) != len(scriptA) || len(without) != len(scriptA) {
				t.Fatalf("transcripts have %d and %d lines, want %d each", len(with), len(without), len(scriptA))
			}
			for i := range scriptA {
				if with[i] != without[i] {
					t.Errorf("step %q differs with bot B's data written first:\n with:    %s\n without: %s", scriptA[i].Name, with[i], without[i])
				}
			}
			if strings.Join(with, "\n") != strings.Join(without, "\n") {
				t.Errorf("the transcripts are not byte for byte the same")
			}

			// The comparison is not vacuous: bot B's deployment holds rows
			// that match bot A's first query word (a value under each of five
			// Topics), which bot A's searches did not return.
			breq := core.TopicSearchRequest{
				TopicRequest: core.TopicRequest{Caller: core.DeclareCaller(botB)},
				Text:         "alpha", TextSupplied: true,
				Mode: core.TopicSearchModeLexical, ModeSupplied: true,
			}
			var bres core.TopicSearchResult
			var berr error
			if form == 0 {
				bres, berr = core.TopicSearch(context.Background(), withFx.h.Store, breq, core.WithTopicDeployment(withD))
			} else {
				bres, berr = core.TopicSearchStateDir(context.Background(), withFx.h.StateDir, breq, core.WithTopicDeployment(withD))
			}
			if berr != nil || len(bres.Results) != 5 {
				t.Errorf("bot B's own search for the query word: %d rows, err %v, want 5 rows", len(bres.Results), berr)
			}

			// Bot B holds the aliases too: its own searches find the alias word
			// and the key bot A removed, and the same keys address its Topics.
			for _, word := range []string{testkit.TopicAliasWordWombat, testkit.TopicAddCapKeys()[1]} {
				wreq := breq
				wreq.Text = word
				var wres core.TopicSearchResult
				var werr error
				if form == 0 {
					wres, werr = core.TopicSearch(context.Background(), withFx.h.Store, wreq, core.WithTopicDeployment(withD))
				} else {
					wres, werr = core.TopicSearchStateDir(context.Background(), withFx.h.StateDir, wreq, core.WithTopicDeployment(withD))
				}
				if werr != nil || len(wres.Results) == 0 {
					t.Errorf("bot B's own search for %q: %d rows, err %v, want rows", word, len(wres.Results), werr)
				}
			}

			// Bot B's usage is still its own after bot A's run.
			after := isoRunTIS(t, withFx, withD, form, botB, scriptB[len(scriptB)-1:])
			if len(after) != 1 {
				t.Fatalf("premise: bot B's usage step ran %d times", len(after))
			}
		})
	}
}

// The fixed merge script includes a committed deferred snapshot, its reads,
// a merge with collapse after completing that move, and every no-op result.
// Whole core responses (including lexical scores) are compared byte for byte.
func TestTopicsIsolation_MergeResponsesIgnoreOtherOwners(t *testing.T) {
	for form, f := range addFormsTO {
		t.Run(f.name, func(t *testing.T) {
			run := func(t *testing.T, withOther bool) []string {
				t.Helper()
				e := newAddEnvTO(t)
				a, b := testkit.TopicUsageBotOne.Owner, testkit.TopicUsageBotTwo.Owner
				into, from, _ := testkit.TopicMergeCollapseSet(2, 0)
				seed := func(owner string) {
					testkit.SeedTopicOutstandingMerge(t, e.fx.h.Store, owner, into, from)
					testkit.SeedTopicsThroughCore(t, e.fx.h.Store, e.d, e.fx.secrets.admin.Reveal(), owner, []testkit.TopicCoreSeed{{Key: testkit.TopicStoreKeys[2].Written, Values: [][]byte{from[0]}}})
				}
				if withOther {
					seed(b)
				}
				seed(a)
				var otherBefore string
				if withOther {
					otherBefore = isoOwnerBlockJSONTIS(t, e.fx, e.d, core.DeclareCaller(b), "before merge")
				}
				var lines []string
				record := func(v any) {
					raw, err := json.Marshal(v)
					if err != nil {
						t.Fatal(err)
					}
					lines = append(lines, string(raw))
				}
				read := func() {
					testkit.WaitTopicCondition(t, "no staging before merge-script read", func() (bool, string) { return !testkit.TopicStagedWrite(t, e.fx.h.StateDir), "stage still active" })
					ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
					defer cancel()
					base := core.TopicRequest{Caller: core.DeclareCaller(a)}
					opts := []core.TopicOption{core.WithTopicDeployment(e.d)}
					for _, key := range []string{testkit.TopicStoreKeys[0].Written, testkit.TopicStoreKeys[1].Written, testkit.TopicStoreKeys[2].Written} {
						record(mergeGetTO(t, e, a, key))
					}
					list, err := core.TopicList(ctx, e.fx.h.Store, core.TopicListRequest{TopicRequest: base}, opts...)
					if err != nil {
						t.Fatal(err)
					}
					record(list)
					u, err := core.TopicUsage(ctx, e.fx.h.Store, base, opts...)
					if err != nil {
						t.Fatal(err)
					}
					record(u)
					search, err := core.TopicSearch(ctx, e.fx.h.Store, reqTQ(a, testkit.TopicStoreKeys[0].Written), opts...)
					if err != nil {
						t.Fatal(err)
					}
					record(search)
					lines = append(lines, isoOwnerBlockJSONTIS(t, e.fx, e.d, base.Caller, "after merge step"))
				}
				read() // Reads while the physical move remains outstanding.
				for _, tc := range []struct{ into, from, outcome, missing string }{
					{testkit.TopicStoreKeys[2].Written, testkit.TopicStoreKeys[0].Written, core.TopicOutcomeMerged, ""},
					{testkit.TopicStoreKeys[0].Written, testkit.TopicStoreKeys[1].Written, core.TopicOutcomeSameTopic, ""},
					{testkit.TopicAliasPlatypus, testkit.TopicStoreKeys[0].Written, core.TopicOutcomeNotFound, core.TopicMissingIntoKey},
					{testkit.TopicStoreKeys[0].Written, testkit.TopicAliasPlatypus, core.TopicOutcomeNotFound, core.TopicMissingFromKey},
					{testkit.TopicAliasPlatypus, testkit.TopicAliasCapybara, core.TopicOutcomeNotFound, core.TopicMissingBoth},
				} {
					res, err := mergeCallTO(t, e, form, testkit.CoreTopicMergeRequest(core.DeclareCaller(a), tc.into, tc.from))
					if err != nil || res.Outcome != tc.outcome || res.Missing != tc.missing {
						t.Fatalf("merge script %+v %v", res, err)
					}
					if tc.outcome == core.TopicOutcomeMerged && res.ValuesCollapsed != 1 {
						t.Fatal("script did not collapse its shared value")
					}
					record(res)
					read()
				}
				if withOther {
					if got := isoOwnerBlockJSONTIS(t, e.fx, e.d, core.DeclareCaller(b), "after merge"); got != otherBefore {
						t.Fatal("other owner's status changed")
					}
				}
				return lines
			}
			without := run(t, false)
			with := run(t, true)
			if !slices.Equal(with, without) {
				t.Fatalf("merge isolation transcripts differ: %s", isoFirstDiffTIS(with, without))
			}
		})
	}
}

// The same settled script now answers the default mode and adds semantic
// and hybrid chains. Entire JSON pages, including scores/counts/cursors, must
// survive another owner's identical keys and vectors byte for byte.
func TestTopicsIsolation_EmbeddingResponsesIgnoreOtherOwners(t *testing.T) {
	for _, form := range searchFormsTQ {
		t.Run(form.name, func(t *testing.T) {
			run := func(withOther bool) []string {
				t.Helper()
				e, embed := semanticEnvTQ(t)
				if withOther {
					e.seedTQ(t, e.other, testkit.TopicSemanticSeeds())
					testkit.SeedTopicVectors(t, e.fx.h.Store, e.other, embed.Embedder, nil)
				}
				// Include a real staged write and complete its physical work
				// before comparing ranked pages, as the shared isolation runner.
				for _, owner := range []string{e.owner} {
					pause := testkit.SetTopicPause(t)
					values := testkit.TopicStoreBulkValues(testkit.TopicReadBoundMutationValues)
					seeded := testkit.SeedTopicReadBoundSplit(t, e.fx.h.Store, owner, testkit.TopicStoreKeys[0], nil, values...)
					call := e.startTS(context.Background(), owner, testkit.TopicStoreKeys[0].Written, values)
					existing := 0
					for _, seed := range testkit.TopicSemanticSeeds() {
						existing += len(seed.Values)
					}
					e.waitHeldTS(t, owner, int64(len(values)+existing+len(seeded)))
					testkit.ReleaseTopicPause(t, pause)
					call.wait(t, "isolation staged publish")
					if call.err != nil {
						t.Fatal(call.err)
					}
				}
				isoCleanUpTIS(t, e.fx, "embedding isolation")
				var transcript []string
				for _, step := range testkit.TopicIsolationEmbeddingSearchSteps() {
					mode, key := step.Mode, step.Key
					req := reqTQ(e.owner, step.Text, pagingTQ(step.K, core.DefaultMaxTotal))
					if mode == "" {
						req.Mode, req.ModeSupplied = "", false
					} else {
						modeTQ(mode)(&req)
					}
					if key != "" {
						inTopicTQ(key)(&req)
					}
					var all []core.TopicSearchRow
					for {
						p := semanticRunTQ(t, e, form, embed, req)
						if p.NotYetSearchable == nil || *p.NotYetSearchable == 0 {
							t.Fatal("nonzero isolation count missing")
						}
						b, err := json.Marshal(p)
						if err != nil {
							t.Fatal(err)
						}
						transcript = append(transcript, string(b))
						all = append(all, p.Results...)
						if p.Cursor == "" {
							break
						}
						req = cursorReqTQ(e.owner, p.Cursor)
					}
					if len(all) == 0 {
						t.Fatal("isolation search was vacuous")
					}
				}
				return transcript
			}
			without, with := run(false), run(true)
			if !slices.Equal(without, with) {
				t.Fatalf("embedding transcripts differ with another owner's identical vectors:\nwithout %v\nwith %v", without, with)
			}
		})
	}
}

// II-7: actual alias and merge commits leave an awaiting owner block that
// stays byte-identical with an identically keyed second owner's data.
func TestTopicsIsolation_AwaitingKeyChangesIgnoreOtherOwners(t *testing.T) {
	run := func(withOther bool) string {
		e, embed := semanticEnvTQ(t)
		change := func(owner string) {
			t.Helper()
			if _, err := core.TopicAliasAdd(context.Background(), e.fx.h.Store, testkit.CoreTopicAliasAddRequest(core.DeclareCaller(owner), testkit.TopicSemanticKeyA, testkit.TopicAliasWombat), core.WithTopicDeployment(e.d)); err != nil {
				t.Fatal(err)
			}
			if _, err := core.TopicMerge(context.Background(), e.fx.h.Store, testkit.CoreTopicMergeRequest(core.DeclareCaller(owner), testkit.TopicSemanticKeyA, testkit.TopicSemanticKeyB), core.WithTopicDeployment(e.d)); err != nil {
				t.Fatal(err)
			}
		}
		if withOther {
			e.seedTQ(t, e.other, testkit.TopicSemanticSeeds())
			testkit.SeedTopicVectors(t, e.fx.h.Store, e.other, embed.Embedder, nil)
			change(e.other)
		}
		change(e.owner)
		got := isoOwnerBlockJSONTIS(t, e.fx, e.d, core.DeclareCaller(e.owner), "awaiting after alias and merge")
		var own availability.TopicsOwnerStatus
		if err := json.Unmarshal([]byte(got), &own); err != nil {
			t.Fatal(err)
		}
		if own.AwaitingReembed != int64(len(testkit.TopicSemanticRecordedValues())) {
			t.Fatalf("awaiting isolation premise %+v", own)
		}
		// The helper returns the owner block itself, whose exact bytes are compared.
		return got
	}
	without, with := run(false), run(true)
	if without != with {
		t.Fatalf("awaiting owner blocks differ: %s / %s", without, with)
	}
}
