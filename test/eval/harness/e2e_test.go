package harness

// End-to-end smoke over the REAL corpus and the REAL recall CLI, with
// a stub batch invoker supplying fixed plans (so the test needs no LLM
// backend). This validates the whole pipeline the eval runs on:
// slack-mapper ingest → fake-embedder drain → chunk-queue drain →
// CLI query on all modes → permalink→ts recovery → grading.
//
// Per-query expected grades (not a blanket "all A"):
//
//   - econnrefused    A  — exact-token exact match (precision fix gate)
//   - dana-latest     A  — browse exact match
//   - crate-training  A  — content_check all terms present
//   - deploy-failure  A  — b.56k regression: plan text "deploy failure" is
//                          vocabulary-mismatched ("failure" absent from all
//                          corpus messages); OR matching surfaces both the
//                          incident chunk (via "deploy") and the postmortem
//                          chunk; must_contain: ECONNREFUSED, rollback,
//                          postgres, configmap, postmortem all present
//   - ts2345          B  — item_set: plan scoped to dev-help misses the
//                          general-channel digest; 1-miss within threshold

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/test/eval/corpusfmt"
)

// itemKey names a single corpus message by stable, human-readable
// coordinates (author key + channel key + a substring of the message
// text) rather than by its raw Slack ts. The keys resolve against the
// same loaded manifest + corpus fixture the code under test uses, so
// fixtures survive corpus regeneration (SR-13 hygiene; mirrors the
// derive-from-manifest pattern already used elsewhere in this package).
type itemKey struct {
	authorKey  string // manifest user key (matched against Record.UserName via manifest Name)
	channelKey string // manifest channel key (matched against Record.ChannelName via manifest Name)
	textSubstr string // a substring that uniquely identifies the message within (author, channel)
}

// resolveItemID returns the Slack ts of the single corpus record matching
// the given key. It FAILS LOUDLY (t.Fatalf) if the key matches zero or
// more than one record — silently returning the first match or an empty
// ID would reintroduce the exact "silently passes against the wrong
// message" failure this fixture guards against.
func resolveItemID(t *testing.T, m *corpusfmt.Manifest, recs []corpusfmt.Record, k itemKey) string {
	t.Helper()

	author, ok := m.UserByKey(k.authorKey)
	if !ok {
		t.Fatalf("resolveItemID: author key %q not in manifest", k.authorKey)
	}
	channel, ok := m.ChannelByKey(k.channelKey)
	if !ok {
		t.Fatalf("resolveItemID: channel key %q not in manifest", k.channelKey)
	}

	var matches []string
	for _, r := range recs {
		if r.UserName == author.Name &&
			r.ChannelName == channel.Name &&
			strings.Contains(r.Text, k.textSubstr) {
			matches = append(matches, r.Ts)
		}
	}
	switch len(matches) {
	case 1:
		return matches[0]
	case 0:
		t.Fatalf("resolveItemID: key {author=%q channel=%q substr=%q} matched ZERO corpus records; fixture is stale or the substring is wrong",
			k.authorKey, k.channelKey, k.textSubstr)
	default:
		t.Fatalf("resolveItemID: key {author=%q channel=%q substr=%q} matched %d corpus records %v; substring is not unique within (author, channel)",
			k.authorKey, k.channelKey, k.textSubstr, len(matches), matches)
	}
	return "" // unreachable; t.Fatalf stops the test
}

func TestEndToEndWithStubPlanner(t *testing.T) {
	if testing.Short() {
		t.Skip("e2e smoke builds the CLI and ingests the full corpus")
	}
	ctx := context.Background()

	m, err := corpusfmt.LoadManifest("../corpus/manifest.yaml")
	if err != nil {
		t.Fatal(err)
	}
	recs, err := corpusfmt.ReadCorpus("../corpus/corpus.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	conceptsPath, err := absPath(t, "../concepts/concepts.json")
	if err != nil {
		t.Fatal(err)
	}

	// Expected item IDs are derived from the loaded corpus fixture by a
	// stable human-readable key (author + channel + text substring),
	// never pinned as raw Slack ts literals (bee b.vtu / SR-13). Each
	// resolver call FAILS LOUDLY on zero or multiple matches.
	econnrefusedID := resolveItemID(t, m, recs, itemKey{
		authorKey: "chris", channelKey: "dev-help",
		textSubstr: "Error: connect ECONNREFUSED 127.0.0.1:5432",
	})
	danaLatestID := resolveItemID(t, m, recs, itemKey{
		authorKey: "dana", channelKey: "movies",
		textSubstr: "the wolves at the end of the grey",
	})
	ts2345OpenerID := resolveItemID(t, m, recs, itemKey{
		authorKey: "chris", channelKey: "dev-help",
		textSubstr: "anyone seen this before? typescript is yelling at me",
	})
	ts2345ReplyID := resolveItemID(t, m, recs, itemKey{
		authorKey: "grace", channelKey: "dev-help",
		textSubstr: "if you're seeing TS2345 for undefined it's already on",
	})
	ts2345DigestID := resolveItemID(t, m, recs, itemKey{
		authorKey: "recall-bot", channelKey: "general",
		textSubstr: "weekly digest — week of aug 10",
	})

	state, err := BuildState(ctx, recs, conceptsPath, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if state.SkippedDM == 0 {
		t.Fatal("expected DM records to be skipped by the slack mapper")
	}
	if state.EmbeddedRows != state.Ingested {
		t.Fatalf("embedded %d rows for %d items", state.EmbeddedRows, state.Ingested)
	}
	// Chunk queue must have been drained by BuildState (b.dog: eval
	// corpora always have chunks after BuildState returns).
	if state.ChunkedRows == 0 {
		t.Fatal("expected chunk queue to have been drained (ChunkedRows == 0)")
	}

	bin, err := BuildRecallBinary(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	exec := &Executor{
		BinPath:      bin,
		StateDir:     state.StateDir,
		ConceptsPath: conceptsPath,
		ResolveChannel: func(name string) (string, bool) {
			c, ok := m.ChannelByKey(name)
			return c.ID, ok
		},
		ResolveAuthor: func(name string) (string, bool) {
			u, ok := m.UserByKey(name)
			return u.ID, ok
		},
	}

	// Five fixed queries covering every pipeline shape:
	//
	//   - econnrefused    exact-token lexical (single-item exact match)
	//   - dana-latest     filtered browse recency (author filter)
	//   - crate-training  content_check over a semantic query
	//   - deploy-failure  lexical content_check (b.56k: chunk surfaces
	//                     vocabulary-mismatch content via chunk text)
	//   - ts2345          exact-token lexical (item_set with near grade)
	//
	// Plans are hand-picked to be consistent with the 7B planner's
	// lexical/low-k choices on the spike branch (spike b.hpq, see ticket
	// b.dog). The batch stub is deterministic, so the expected grades
	// below are exact pins, not tolerances.
	queries := []Query{
		{
			ID: "econnrefused", Category: "exact-token",
			Question: "Find the message containing the exact error connect ECONNREFUSED 127.0.0.1:5432",
			Expected: Expected{Kind: "item_set", ItemIDs: []string{econnrefusedID}},
		},
		{
			ID: "dana-latest", Category: "recency",
			Question: "Show me Dana's most recent post",
			Expected: Expected{Kind: "item_set", ItemIDs: []string{danaLatestID}},
		},
		{
			ID: "crate-training", Category: "semantic-topic",
			Question: "Any advice on crate training a puppy?",
			Expected: Expected{Kind: "content_check", MustContain: []string{"crate", "biscuit"}},
		},
		{
			// deploy-failure: THIS IS THE b.56k REGRESSION TEST.
			//
			// The stub plan text "deploy failure" is deliberately
			// vocabulary-mismatched: no corpus message contains the token
			// "failure" (grep confirms only a YAML comment, not message
			// text). Under AND semantics (old behaviour) the chunk FTS
			// query returns nothing — grade F. Under OR semantics (b.56k
			// fix) "deploy" is a recognised token in the incident chunk
			// (chris: "prod deploy just failed. api pods are
			// crashlooping"), so the chunk leg matches and surfaces the
			// ECONNREFUSED incident chunk — grade A.
			//
			// The OR match also reaches the postmortem chunk (grace's
			// "marking the deploy done" message, ~30 min later in the
			// same thread, separated by an Unresolved boundary → its own
			// chunk). Both chunks are returned within K=5. The haystack
			// therefore contains all five terms below; "postmortem" is
			// now safely in must_contain because the postmortem chunk is
			// retrieved via "deploy" OR-matching, not via "failure".
			//
			// Changing the plan back to AND semantics (anyToken=false)
			// makes this pin fail: "failure" is absent from all chunk
			// texts → zero FTS hits → F. That is the regression this pin
			// guards.
			ID: "deploy-failure", Category: "find-conversation",
			Question: "Where did we talk about the deploy failure last week?",
			Expected: Expected{
				Kind:        "content_check",
				MustContain: []string{"ECONNREFUSED", "rollback", "postgres", "configmap", "postmortem"},
				GradeThresholds: map[string]string{
					"A": "100%",
					"B": ">=80%",
					"C": ">=50%",
					"F": "<50%",
				},
			},
		},
		{
			// ts2345: exact-token item_set. Plan uses dev-help scope so
			// the general-channel weekly-digest mention is not returned
			// (1 miss: the recall-bot digest item is in #general, not
			// dev-help). Symmetric diff = 1, within near_threshold=2 →
			// grade B. MatchedConstituents on the TS2345 thread chunk is
			// restricted to the two dev-help items whose own text contains
			// "TS2345" (the thread opener and grace's reply, resolved by
			// key above) — the 12 other thread members are NOT counted,
			// resolving the precision regression.
			ID: "ts2345", Category: "exact-token",
			Question: "Find the messages that mention the error code TS2345",
			Expected: Expected{
				Kind:    "item_set",
				ItemIDs: []string{ts2345OpenerID, ts2345ReplyID, ts2345DigestID},
				Tolerance: &Tolerance{
					Exact: "A", Near: "B", NearThreshold: 2, Far: "C", Wrong: "F",
				},
			},
		},
	}

	// expectedGrades maps query ID to the minimum expected grade.
	// The batch stub is deterministic, so these are exact pins.
	expectedGrades := map[string]string{
		"econnrefused":   "A",
		"dana-latest":    "A",
		"crate-training": "A",
		"deploy-failure": "A",
		"ts2345":         "B",
	}

	// The batch stub emits ONE verbatim `recall query ...` command per
	// query ID — the same five plans the old per-question stubPlanner
	// returned, now expressed as invocation strings keyed by ID. Scope
	// and author values come from the loaded Manifest by KEY so fixtures
	// survive corpus regeneration.
	devHelp := channelName(t, m, "dev-help")
	dogs := channelName(t, m, "dogs")
	dana := userName(t, m, "dana")

	stub := newStubBatchInvoker()
	stub.Entries = []BatchOutputEntry{
		// econnrefused: exact-token lexical, K=1 — returns exactly the
		// ECONNREFUSED message (or the chunk whose MatchedConstituents
		// reduces to just that item).
		designatedEntry("econnrefused",
			"recall query "+quoteArg("ECONNREFUSED 127.0.0.1:5432")+
				" --mode lexical --scope "+devHelp+" --k 1"),
		// dana-latest: browse by author, K=1 — returns dana's latest.
		designatedEntry("dana-latest",
			"recall query --mode browse --author "+dana+" --k 1"),
		// crate-training: semantic, K=8 — semantic recall of puppy-
		// crate-training advice.
		designatedEntry("crate-training",
			"recall query "+quoteArg("crate training puppy advice")+
				" --mode semantic --scope "+dogs+" --k 8"),
		// deploy-failure: lexical K=5 in dev-help — planner-realistic
		// text "deploy failure" is vocabulary-mismatched (no corpus
		// message contains the token "failure"). The chunk leg's OR
		// matching surfaces the incident chunk via "deploy"; it also
		// reaches the postmortem chunk via the same token. This is the
		// b.56k regression pin: AND semantics would return nothing
		// (grade F) because "failure" is absent from all chunk texts.
		designatedEntry("deploy-failure",
			"recall query "+quoteArg("deploy failure")+
				" --mode lexical --scope "+devHelp+" --k 5"),
		// ts2345: lexical K=5 in dev-help — scoping to dev-help means
		// the general-channel recall-bot digest is not returned; 1 miss
		// within near_threshold=2 → B.
		designatedEntry("ts2345",
			"recall query TS2345 --mode lexical --scope "+devHelp+" --k 5"),
	}

	seam := &BatchSeam{
		Invoker:      stub,
		Timeout:      60 * time.Second,
		StateDir:     state.StateDir,
		ConceptsPath: conceptsPath,
	}

	runner := &Runner{
		Manifest:   m,
		State:      state,
		Batch:      seam,
		Exec:       exec,
		InputPath:  filepath.Join(t.TempDir(), "batch-in.json"),
		OutputPath: filepath.Join(t.TempDir(), "batch-out.json"),
	}
	rep, err := runner.RunAll(ctx, queries, testWriter{t})
	if err != nil {
		t.Fatalf("RunAll: %v", err)
	}

	if rep.Transport != "cli" || rep.PlannerBackend != stub.Name() {
		t.Fatalf("report header = %+v (planner backend want %q)", rep, stub.Name())
	}

	// Per-query grade assertions (replacing the old all-A rollup).
	// seenQueryIDs tracks which expected query IDs were observed so the
	// completeness check below can detect silently dropped queries.
	seenQueryIDs := make(map[string]int, len(expectedGrades))
	for _, res := range rep.Results {
		if res.Error != "" {
			t.Fatalf("query %s errored: %s", res.QueryID, res.Error)
		}
		want, ok := expectedGrades[res.QueryID]
		if !ok {
			t.Errorf("unexpected query ID %q in results", res.QueryID)
			continue
		}
		seenQueryIDs[res.QueryID]++
		if res.Grade != want {
			t.Errorf("query %s: grade = %s (%s), want %s",
				res.QueryID, res.Grade, res.Reasoning, want)
		}
		// SR-9: every designated result carries the verbatim invocation
		// string the skill (here: the batch stub) authored.
		if res.RawInvocation == "" {
			t.Errorf("query %s: raw_invocation empty; want the verbatim `recall query ...` string",
				res.QueryID)
		}
	}
	// Completeness check: every expected query ID must appear exactly
	// once. A silently dropped or duplicated query would otherwise pass
	// without triggering any grade assertion.
	for id := range expectedGrades {
		switch seenQueryIDs[id] {
		case 0:
			t.Errorf("query %q missing from results (expected grade %s)", id, expectedGrades[id])
		case 1:
			// expected — exactly once
		default:
			t.Errorf("query %q appeared %d times in results; want exactly 1", id, seenQueryIDs[id])
		}
	}

	// Negative fixture: a DM decoy must be unreachable. The DM corpus
	// mentions pork chops; a whole-corpus lexical query must never
	// return a ts belonging to the DM channel.
	envs, _, err := exec.Run(ctx, Plan{Mode: "lexical", Text: "pork chops", K: 50})
	if err != nil {
		t.Fatal(err)
	}
	dmScope, _ := m.ChannelByKey("dm-alice-bob")
	for _, e := range envs {
		if e.Scope == dmScope.ID {
			t.Fatalf("DM content leaked into results: %+v", e)
		}
	}
}

type testWriter struct{ t *testing.T }

func (w testWriter) Write(p []byte) (int, error) {
	w.t.Log(string(p))
	return len(p), nil
}

func absPath(t *testing.T, rel string) (string, error) {
	t.Helper()
	return filepath.Abs(rel)
}
