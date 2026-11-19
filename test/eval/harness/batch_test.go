package harness

// Batch-seam wiring, correlation,
// failure semantics, and reporting. Driven off the manifest-fed stub
// invoker in batch_stub_test.go so every case is hermetic and untagged.
//
// This file covers the batch path. Parser-structure
// tests live in capture_test.go and resolution tests in resolve_test.go
// — nothing is re-asserted here.
//
// All test function names begin with TestBatch so the
// `-run 'TestBatch|TestEndToEnd'` gate picks them up.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/test/eval/corpusfmt"
)

// -----------------------------------------------------------------------------
// helpers
// -----------------------------------------------------------------------------

// batchTempPaths returns a state-dir, an input.json path, and an
// output.json path all under a single t.TempDir(). Used by the pure
// seam-level cases that don't need BuildState/BuildRecallBinary.
func batchTempPaths(t *testing.T) (stateDir, inputPath, outputPath, conceptsPath string) {
	t.Helper()
	root := t.TempDir()
	stateDir = filepath.Join(root, "state")
	inputPath = filepath.Join(root, "in.json")
	outputPath = filepath.Join(root, "out.json")
	conceptsPath = filepath.Join(root, "concepts.json")
	return
}

// batchSeam wires a BatchSeam with sane per-test defaults.
func batchSeam(inv BatchInvoker, stateDir, conceptsPath string, log *bytes.Buffer) *BatchSeam {
	return &BatchSeam{
		Invoker:      inv,
		Timeout:      2 * time.Second,
		StateDir:     stateDir,
		ConceptsPath: conceptsPath,
		Log:          log,
	}
}

// batchQueries composes a fixed set of Query rows so tests share a
// consistent input surface. Each ID lines up with one of the cases
// exercised below; the Expected fields are minimal — no execution is
// performed in the pure seam tests.
func batchQueries() []Query {
	return []Query{
		{ID: "q-ok", Question: "who was grilling pork chops", Category: "browse",
			Expected: Expected{Kind: "content_check", MustContain: []string{"pork"}}},
		{ID: "q-missing", Question: "any advice on crate training", Category: "browse",
			Expected: Expected{Kind: "content_check", MustContain: []string{"crate"}}},
		{ID: "q-no-des", Question: "who posted the latest?", Category: "browse",
			Expected: Expected{Kind: "content_check", MustContain: []string{"post"}}},
		{ID: "q-dup", Question: "duplicate designation case", Category: "browse",
			Expected: Expected{Kind: "content_check", MustContain: []string{"x"}}},
		{ID: "q-parse", Question: "malformed shell string case", Category: "browse",
			Expected: Expected{Kind: "content_check", MustContain: []string{"x"}}},
		{ID: "q-filter", Question: "filter flag case", Category: "browse",
			Expected: Expected{Kind: "content_check", MustContain: []string{"x"}}},
	}
}

// -----------------------------------------------------------------------------
// Input file content
// -----------------------------------------------------------------------------

// TestBatchInputFileContent asserts every pinned field of the JSON the
// seam wrote — questions + roster + workspace + time_range + today +
// state_dir + env + output_file + output_contract. The DM channel is
// present in the manifest as Kind!="channel" and MUST NOT appear in the
// rendered roster. The output_contract MUST NOT include CLI flag
// references or invocation examples.
func TestBatchInputFileContent(t *testing.T) {
	m := testManifest()
	stateDir, inputPath, outputPath, conceptsPath := batchTempPaths(t)

	// Sanity: the manifest actually has a non-"channel" entry to test
	// the DM-exclusion filter against. If corpus regeneration ever drops
	// it, this test is meaningless.
	var dmName string
	sawNonChannel := false
	for _, c := range m.Channels {
		if c.Kind != "channel" {
			sawNonChannel = true
			dmName = c.Name
			break
		}
	}
	if !sawNonChannel {
		t.Fatalf("manifest has no Kind!=\"channel\" entry to exercise DM exclusion; " +
			"corpus regeneration invalidated this test's premise")
	}

	queries := batchQueries()
	stub := newStubBatchInvoker()
	// Give the stub one designated result so Acquire doesn't abort on
	// zero-designations. The input-file assertions run before we even
	// touch outcomes; the stub's Entries just satisfy the seam.
	stub.Entries = []BatchOutputEntry{designatedEntry("q-ok",
		wellFormedBrowseInvocation(t, m, stateDir, "pork", "food", ""))}
	// The rest of the queries get missing entries — that's fine, we only
	// assert on the input file here.
	seam := batchSeam(stub, stateDir, conceptsPath, nil)

	_, _, _ = seam.Acquire(context.Background(), queries, m, inputPath, outputPath)

	raw, err := os.ReadFile(inputPath)
	if err != nil {
		t.Fatalf("read input file: %v", err)
	}
	var in BatchInput
	if err := json.Unmarshal(raw, &in); err != nil {
		t.Fatalf("decode input file: %v", err)
	}

	// Questions: every input ID and text present, exactly once, in order.
	if got, want := len(in.Questions), len(queries); got != want {
		t.Fatalf("Questions len = %d, want %d", got, want)
	}
	for i, q := range queries {
		if in.Questions[i].ID != q.ID || in.Questions[i].Text != q.Question {
			t.Errorf("Questions[%d] = %+v, want id=%q text=%q",
				i, in.Questions[i], q.ID, q.Question)
		}
	}

	// Channels: DM (Kind!="channel") absent; every Kind=="channel"
	// present with Name+ID.
	gotChannelIDs := map[string]string{}
	for _, c := range in.Channels {
		gotChannelIDs[c.Name] = c.ID
		if c.Name == dmName {
			t.Errorf("DM channel %q leaked into rendered roster; DM-exclusion filter broken", dmName)
		}
	}
	wantChannels := 0
	for _, c := range m.Channels {
		if c.Kind != "channel" {
			continue
		}
		wantChannels++
		if id, ok := gotChannelIDs[c.Name]; !ok || id != c.ID {
			t.Errorf("channel %q missing/mismatched in roster: got=%q want=%q", c.Name, id, c.ID)
		}
	}
	if len(in.Channels) != wantChannels {
		t.Errorf("Channels len = %d, want %d (Kind==\"channel\" only)",
			len(in.Channels), wantChannels)
	}

	// Users: every manifest user with Name+ID.
	gotUserIDs := map[string]string{}
	for _, u := range in.Users {
		gotUserIDs[u.Name] = u.ID
	}
	for _, u := range m.Users {
		if id, ok := gotUserIDs[u.Name]; !ok || id != u.ID {
			t.Errorf("user %q missing/mismatched in roster: got=%q want=%q", u.Name, id, u.ID)
		}
	}
	if len(in.Users) != len(m.Users) {
		t.Errorf("Users len = %d, want %d", len(in.Users), len(m.Users))
	}

	// Workspace + time_range + today.
	if in.Workspace != m.Workspace {
		t.Errorf("Workspace = %q, want %q", in.Workspace, m.Workspace)
	}
	wantStart := m.TimeRange.Start.Format("2006-01-02")
	wantEnd := m.TimeRange.End.Format("2006-01-02")
	if in.TimeRange.Start != wantStart || in.TimeRange.End != wantEnd {
		t.Errorf("TimeRange = %+v, want {%q, %q}", in.TimeRange, wantStart, wantEnd)
	}
	if in.Today != wantEnd {
		t.Errorf("Today = %q, want %q (corpus end)", in.Today, wantEnd)
	}

	// state_dir + env + output_file: exact values baked in.
	if in.StateDir != stateDir {
		t.Errorf("StateDir = %q, want %q", in.StateDir, stateDir)
	}
	if in.Env.RecallEmbedder != "fake" {
		t.Errorf("Env.RecallEmbedder = %q, want %q", in.Env.RecallEmbedder, "fake")
	}
	if in.Env.RecallFakeConceptTable != conceptsPath {
		t.Errorf("Env.RecallFakeConceptTable = %q, want %q",
			in.Env.RecallFakeConceptTable, conceptsPath)
	}
	if in.OutputFile != outputPath {
		t.Errorf("OutputFile = %q, want %q", in.OutputFile, outputPath)
	}

	// output_contract present and prose-only. No CLI usage text: reject
	// flag-reference strings, invocation examples, and the recall binary
	// name outright.
	if strings.TrimSpace(in.OutputContract) == "" {
		t.Errorf("OutputContract empty")
	}
	forbidden := []string{
		"--scope", "--author", "--mode", "--state-dir", "--k", "--json",
		"recall query", "usage:", "Usage:", "example:", "e.g.",
	}
	for _, s := range forbidden {
		if strings.Contains(in.OutputContract, s) {
			t.Errorf("OutputContract contains forbidden CLI-usage substring %q; "+
				"skill must author argv from workspace context", s)
		}
	}
}

// -----------------------------------------------------------------------------
// -query one-question batch composition
// -----------------------------------------------------------------------------

// TestBatchQueryFilterOneQuestion drives the pre-filtered single-ID
// path: the caller (cmd/eval/main.go) applies -query BEFORE calling
// Acquire, so the seam sees exactly one Question and invokes the skill
// exactly once. Confirms both.
func TestBatchQueryFilterOneQuestion(t *testing.T) {
	m := testManifest()
	stateDir, inputPath, outputPath, conceptsPath := batchTempPaths(t)

	queries := []Query{{
		ID: "q-food-01", Question: "who was grilling pork chops",
		Category: "browse",
		Expected: Expected{Kind: "content_check", MustContain: []string{"pork"}},
	}}
	stub := newStubBatchInvoker()
	stub.Entries = []BatchOutputEntry{designatedEntry("q-food-01",
		wellFormedBrowseInvocation(t, m, stateDir, "pork", "food", ""))}
	stub.RunReport = PlannerRunReport{ProtocolSlips: 1}
	seam := batchSeam(stub, stateDir, conceptsPath, nil)

	outcomes, planner, err := seam.Acquire(context.Background(), queries, m, inputPath, outputPath)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if planner.ProtocolSlips != 1 {
		t.Errorf("Acquire protocol slips = %d, want 1", planner.ProtocolSlips)
	}
	if len(outcomes) != 1 {
		t.Fatalf("outcomes = %d, want 1", len(outcomes))
	}
	if stub.Invocations != 1 {
		t.Fatalf("Invocations = %d, want 1", stub.Invocations)
	}
	// Input file has exactly one question row.
	raw, err := os.ReadFile(inputPath)
	if err != nil {
		t.Fatalf("read input file: %v", err)
	}
	var in BatchInput
	if err := json.Unmarshal(raw, &in); err != nil {
		t.Fatalf("decode input file: %v", err)
	}
	if len(in.Questions) != 1 || in.Questions[0].ID != "q-food-01" {
		t.Fatalf("Questions = %+v, want single q-food-01", in.Questions)
	}
}

// -----------------------------------------------------------------------------
// per-question failure classes (via BatchSeam.Acquire directly)
// -----------------------------------------------------------------------------

// TestBatchPerQuestionFailureClassesAllDistinguishable drives every
// per-question F class in one Acquire call together with two OK
// rows. The OK rows prove the run continues; each F row's error string
// prefix is pairwise-distinct from all others; the OK rows' Plans are
// populated exactly as ParseInvocation would emit. The q-filter row is a
// regression guard at the seam layer: a --filter invocation that
// once classified BatchFailUnmappedFlag now grades OK with the filter on
// the Plan and the raw preserved.
func TestBatchPerQuestionFailureClassesAllDistinguishable(t *testing.T) {
	m := testManifest()
	stateDir, inputPath, outputPath, conceptsPath := batchTempPaths(t)

	okInv := wellFormedBrowseInvocation(t, m, stateDir, "pork", "food", "")
	dupInv := wellFormedBrowseInvocation(t, m, stateDir, "chops", "food", "")
	filterInv := filterFlagInvocation(t, m, "food")

	queries := batchQueries()
	// q-missing gets NO entry at all; the seam classifies as missing-entry.
	stub := newStubBatchInvoker()
	stub.Entries = []BatchOutputEntry{
		designatedEntry("q-ok", okInv),
		noDesignationEntry("q-no-des"),
		designatedEntry("q-dup", dupInv),
		designatedEntry("q-dup", dupInv), // duplicate: exactly-one violation
		designatedEntry("q-parse", malformedInvocation()),
		designatedEntry("q-filter", filterInv),
	}
	seam := batchSeam(stub, stateDir, conceptsPath, nil)

	outcomes, _, err := seam.Acquire(context.Background(), queries, m, inputPath, outputPath)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if len(outcomes) != len(queries) {
		t.Fatalf("outcomes = %d, want %d", len(outcomes), len(queries))
	}
	byID := map[string]BatchOutcome{}
	for _, o := range outcomes {
		byID[o.QueryID] = o
	}

	// OK row: Plan populated, no FailClass, RawInvocation preserved.
	if o := byID["q-ok"]; !o.OK || o.FailClass != BatchFailNone || o.RawInvocation != okInv {
		t.Errorf("q-ok outcome bad: %+v", o)
	}

	//  regression guard: the --filter row grades OK (was auto-F'd as
	// unmapped-flag), carries the filter on its Plan, and keeps its raw.
	if o := byID["q-filter"]; !o.OK || o.FailClass != BatchFailNone || o.RawInvocation != filterInv {
		t.Errorf("q-filter outcome bad (must be OK, was once auto-F unmapped-flag): %+v", o)
	} else if len(o.Plan.Filter) != 1 || o.Plan.Filter[0] != "starred" {
		t.Errorf("q-filter Plan.Filter = %v, want [starred]", o.Plan.Filter)
	}

	// Each F row: not-OK, correct FailClass, non-empty Err.
	wantClass := map[string]BatchFailClass{
		"q-missing": BatchFailMissingEntry,
		"q-no-des":  BatchFailNoDesignation,
		"q-dup":     BatchFailDuplicateDesignation,
		"q-parse":   BatchFailParseError,
	}
	seenErrs := map[string]string{}
	for id, wc := range wantClass {
		o := byID[id]
		if o.OK {
			t.Errorf("%s should be F, got OK", id)
			continue
		}
		if o.FailClass != wc {
			t.Errorf("%s FailClass = %q, want %q", id, o.FailClass, wc)
		}
		if o.Err == "" {
			t.Errorf("%s Err empty", id)
		}
		seenErrs[id] = o.Err
	}

	// Errors are pairwise-distinguishable via their stable prefixes: no
	// two failure classes should collide.
	prefixOf := map[string]string{}
	for id, msg := range seenErrs {
		// The stable prefix is the "batch: <kind>" prose up to the query
		// id quote; pull it out coarsely.
		p := msg
		if i := strings.Index(msg, " \""); i > 0 {
			p = msg[:i]
		}
		prefixOf[id] = p
	}
	seen := map[string]string{}
	for id, p := range prefixOf {
		if other, dup := seen[p]; dup {
			t.Errorf("failure prefix %q shared by %s and %s; must be distinguishable", p, id, other)
		}
		seen[p] = id
	}

	// RawInvocation IS populated on designated-but-F rows (parse-error)
	// but empty on non-designation and missing rows.
	if got := byID["q-parse"].RawInvocation; got != malformedInvocation() {
		t.Errorf("q-parse RawInvocation = %q, want verbatim malformed string", got)
	}
	if got := byID["q-missing"].RawInvocation; got != "" {
		t.Errorf("q-missing RawInvocation = %q, want empty (no designation existed)", got)
	}
	if got := byID["q-no-des"].RawInvocation; got != "" {
		t.Errorf("q-no-des RawInvocation = %q, want empty (empty designation)", got)
	}
}

// TestBatchUnknownScopeAndAuthorAreSeamOKThenParserDependent covers the
// remaining "non-browse empty text" and "unknown scope/author"
// per-question cases. Unknown scope/author values that STILL tokenize
// cleanly parse to a Plan at the seam layer (the resolver runs later
// inside Executor.Args); the seam therefore returns
// OK for them. The non-browse-empty-text case (`recall query` alone)
// also parses OK — Plan.Text is empty and Plan.Mode is empty, both
// executor/grader concerns. This test pins the seam's contract for
// those inputs so the F-classification boundary is unambiguous.
func TestBatchUnknownScopeAuthorAndBareBrowseSeamPassthrough(t *testing.T) {
	m := testManifest()
	stateDir, inputPath, outputPath, conceptsPath := batchTempPaths(t)

	queries := []Query{
		{ID: "q-unk-scope", Question: "x", Category: "browse",
			Expected: Expected{Kind: "content_check", MustContain: []string{"x"}}},
		{ID: "q-unk-author", Question: "x", Category: "browse",
			Expected: Expected{Kind: "content_check", MustContain: []string{"x"}}},
		{ID: "q-bare", Question: "x", Category: "browse",
			Expected: Expected{Kind: "content_check", MustContain: []string{"x"}}},
	}
	stub := newStubBatchInvoker()
	stub.Entries = []BatchOutputEntry{
		designatedEntry("q-unk-scope", unknownScopeInvocation("bogus-channel")),
		designatedEntry("q-unk-author", unknownAuthorInvocation("bogus-user")),
		designatedEntry("q-bare", nonBrowseEmptyTextInvocation()),
	}
	seam := batchSeam(stub, stateDir, conceptsPath, nil)

	outcomes, _, err := seam.Acquire(context.Background(), queries, m, inputPath, outputPath)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	for _, o := range outcomes {
		if !o.OK {
			t.Errorf("%s outcome not OK (seam layer): FailClass=%q Err=%q; "+
				"unknown-name/bare-browse classification lives beyond the seam", o.QueryID, o.FailClass, o.Err)
		}
	}
	// Plan.Channel/Author verbatim (pre-resolution) — surfaces the
	// resolver's job later.
	byID := map[string]BatchOutcome{}
	for _, o := range outcomes {
		byID[o.QueryID] = o
	}
	if byID["q-unk-scope"].Plan.Channel != "bogus-channel" {
		t.Errorf("q-unk-scope Plan.Channel = %q, want verbatim %q",
			byID["q-unk-scope"].Plan.Channel, "bogus-channel")
	}
	if byID["q-unk-author"].Plan.Author != "bogus-user" {
		t.Errorf("q-unk-author Plan.Author = %q, want verbatim %q",
			byID["q-unk-author"].Plan.Author, "bogus-user")
	}
	if byID["q-bare"].Plan.Text != "" {
		t.Errorf("q-bare Plan.Text = %q, want empty (bare `recall query`)",
			byID["q-bare"].Plan.Text)
	}
}

// TestBatchByIDScopeAuthorAndJSONDesignations covers the two remaining
// well-formed designation shapes at the seam layer: scope/author
// supplied as manifest IDs (rather than names), and a --json-bearing
// designation. Both must grade OK, and the parser's contract must hold
// through the seam: the ID values land verbatim on Plan.Channel/Author
// (pre-resolution), and --json is silently stripped (no trace on Plan).
func TestBatchByIDScopeAuthorAndJSONDesignations(t *testing.T) {
	m := testManifest()
	stateDir, inputPath, outputPath, conceptsPath := batchTempPaths(t)

	scopeID := channelID(t, m, "food")
	authorID := userID(t, m, "bob")
	byIDInv := wellFormedBrowseByID(t, m, stateDir, "pork", "food", "bob")
	jsonInv := withJSON(wellFormedBrowseInvocation(t, m, stateDir, "pork", "food", ""))

	queries := []Query{
		{ID: "q-by-id", Question: "who grilled pork", Category: "browse",
			Expected: Expected{Kind: "content_check", MustContain: []string{"pork"}}},
		{ID: "q-json", Question: "who grilled pork (json)", Category: "browse",
			Expected: Expected{Kind: "content_check", MustContain: []string{"pork"}}},
	}
	stub := newStubBatchInvoker()
	stub.Entries = []BatchOutputEntry{
		designatedEntry("q-by-id", byIDInv),
		designatedEntry("q-json", jsonInv),
	}
	seam := batchSeam(stub, stateDir, conceptsPath, nil)

	outcomes, _, err := seam.Acquire(context.Background(), queries, m, inputPath, outputPath)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	byID := map[string]BatchOutcome{}
	for _, o := range outcomes {
		byID[o.QueryID] = o
	}

	// ID-valued scope/author: OK, verbatim IDs on the Plan, raw preserved.
	oid := byID["q-by-id"]
	if !oid.OK {
		t.Errorf("q-by-id not OK: FailClass=%q Err=%q", oid.FailClass, oid.Err)
	}
	if oid.Plan.Channel != scopeID {
		t.Errorf("q-by-id Plan.Channel = %q, want verbatim ID %q", oid.Plan.Channel, scopeID)
	}
	if oid.Plan.Author != authorID {
		t.Errorf("q-by-id Plan.Author = %q, want verbatim ID %q", oid.Plan.Author, authorID)
	}
	if oid.RawInvocation != byIDInv {
		t.Errorf("q-by-id RawInvocation = %q, want %q", oid.RawInvocation, byIDInv)
	}

	// --json-bearing: OK, raw preserved verbatim (incl. --json), but the
	// flag left no trace on the Plan — no field carries it (strip).
	oj := byID["q-json"]
	if !oj.OK {
		t.Errorf("q-json not OK: FailClass=%q Err=%q", oj.FailClass, oj.Err)
	}
	if oj.RawInvocation != jsonInv {
		t.Errorf("q-json RawInvocation = %q, want verbatim %q (incl. --json)", oj.RawInvocation, jsonInv)
	}
	if !strings.Contains(oj.RawInvocation, "--json") {
		t.Errorf("q-json RawInvocation %q lost the --json flag; raw must be byte-for-byte", oj.RawInvocation)
	}
	// The stripped --json must parse to the same Plan as the flag-free
	// invocation — proof it left no residue.
	if want := byID["q-by-id"].Plan.Text; oj.Plan.Text != want {
		t.Errorf("q-json Plan.Text = %q, want %q (--json must not perturb the Plan)", oj.Plan.Text, want)
	}
	if oj.Plan.Mode != "" {
		t.Errorf("q-json Plan.Mode = %q, want empty (no --json residue)", oj.Plan.Mode)
	}
}

// TestBatchTeleratesUnknownTopLevelOutputKey pins the seam's forward
// compatibility: an output file carrying an unknown top-level key
// alongside "results" still decodes cleanly and produces correct
// outcomes. Future SKILL.md additions can extend the output object
// without breaking Acquire (batch.go tolerates unknown top-level keys).
func TestBatchToleratesUnknownTopLevelOutputKey(t *testing.T) {
	m := testManifest()
	stateDir, inputPath, outputPath, conceptsPath := batchTempPaths(t)

	queries := []Query{
		{ID: "q-ok", Question: "who grilled pork", Category: "browse",
			Expected: Expected{Kind: "content_check", MustContain: []string{"pork"}}},
		{ID: "q-empty", Question: "no designation", Category: "browse",
			Expected: Expected{Kind: "content_check", MustContain: []string{"x"}}},
	}
	inv := wellFormedBrowseInvocation(t, m, stateDir, "pork", "food", "")
	stub := newStubBatchInvoker()
	stub.Entries = []BatchOutputEntry{
		designatedEntry("q-ok", inv),
		noDesignationEntry("q-empty"),
	}
	// A future/unknown top-level key merged alongside "results".
	stub.ExtraTopLevel = map[string]any{
		"skill_version": "9.9.9",
		"diagnostics":   map[string]any{"tokens": 1234},
	}
	seam := batchSeam(stub, stateDir, conceptsPath, nil)

	outcomes, _, err := seam.Acquire(context.Background(), queries, m, inputPath, outputPath)
	if err != nil {
		t.Fatalf("Acquire aborted on unknown top-level key: %v", err)
	}
	if len(outcomes) != 2 {
		t.Fatalf("outcomes = %d, want 2", len(outcomes))
	}
	// Confirm the extra key actually landed in the on-disk output file —
	// otherwise the test would pass without exercising the tolerance.
	raw, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatalf("read output file: %v", err)
	}
	if !strings.Contains(string(raw), "skill_version") {
		t.Fatalf("output file missing the unknown top-level key; fixture did not exercise tolerance:\n%s", raw)
	}
	byID := map[string]BatchOutcome{}
	for _, o := range outcomes {
		byID[o.QueryID] = o
	}
	if o := byID["q-ok"]; !o.OK || o.RawInvocation != inv {
		t.Errorf("q-ok outcome bad despite valid results: %+v", o)
	}
	if o := byID["q-empty"]; o.OK || o.FailClass != BatchFailNoDesignation {
		t.Errorf("q-empty should be F(no-designation): %+v", o)
	}
}

// -----------------------------------------------------------------------------
// whole-batch aborts (each distinguishable via errors.Is)
// -----------------------------------------------------------------------------

// TestBatchAbortsAllDistinguishable drives every abort — invoker
// error, timeout, output missing, output unparseable, zero designations
// — through the same seam and confirms each returns a distinct sentinel
// via errors.Is with no fallback outcome set.
func TestBatchAbortsAllDistinguishable(t *testing.T) {
	m := testManifest()
	queries := []Query{{
		ID: "q-a", Question: "x", Category: "browse",
		Expected: Expected{Kind: "content_check", MustContain: []string{"x"}},
	}}

	type abortCase struct {
		name      string
		configure func(*stubBatchInvoker)
		wantErr   error
	}
	cases := []abortCase{
		{
			name: "invoker-error",
			configure: func(s *stubBatchInvoker) {
				s.InvokeErr = fmt.Errorf("boom: skill exited 137")
			},
			wantErr: ErrBatchInvokerFailed,
		},
		{
			name: "timeout",
			configure: func(s *stubBatchInvoker) {
				s.BlockUntilCancel = true
			},
			wantErr: ErrBatchTimeout,
		},
		{
			name: "output-missing",
			configure: func(s *stubBatchInvoker) {
				s.SkipOutput = true
			},
			wantErr: ErrBatchOutputMissing,
		},
		{
			name: "output-unparseable",
			configure: func(s *stubBatchInvoker) {
				s.RawOutput = []byte("not json at all\n")
			},
			wantErr: ErrBatchOutputUnparseable,
		},
		{
			name: "zero-designations",
			configure: func(s *stubBatchInvoker) {
				// Present an entry for q-a but empty invocation. Whole
				// batch's designated count is 0 → abort.
				s.Entries = []BatchOutputEntry{noDesignationEntry("q-a")}
			},
			wantErr: ErrBatchZeroDesignations,
		},
	}

	// Confirm no two sentinels are the same variable — that would let
	// this test pass by accident.
	sentinels := []error{
		ErrBatchInvokerFailed, ErrBatchTimeout, ErrBatchOutputMissing,
		ErrBatchOutputUnparseable, ErrBatchZeroDesignations,
	}
	for i := 0; i < len(sentinels); i++ {
		for j := i + 1; j < len(sentinels); j++ {
			if errors.Is(sentinels[i], sentinels[j]) {
				t.Fatalf("sentinel[%d] equals sentinel[%d]; must be distinct", i, j)
			}
		}
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stateDir, inputPath, outputPath, conceptsPath := batchTempPaths(t)
			stub := newStubBatchInvoker()
			stub.RunReport = PlannerRunReport{ProtocolSlips: 2}
			if tc.configure != nil {
				tc.configure(stub)
			}
			seam := batchSeam(stub, stateDir, conceptsPath, nil)
			// Timeout case gets a short deadline; others share the default.
			if tc.name == "timeout" {
				seam.Timeout = 50 * time.Millisecond
			}

			outcomes, planner, err := seam.Acquire(context.Background(), queries, m, inputPath, outputPath)
			if err == nil {
				t.Fatalf("Acquire returned nil error; want %v", tc.wantErr)
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Acquire err = %v, want errors.Is → %v", err, tc.wantErr)
			}
			// Every abort MUST return nil outcomes (no fallback).
			if outcomes != nil {
				t.Errorf("outcomes = %v, want nil on abort", outcomes)
			}
			if planner != (PlannerRunReport{}) {
				t.Errorf("planner = %+v, want zero metadata on abort", planner)
			}

			// Distinctness pin: err MUST NOT match any OTHER sentinel.
			for _, other := range sentinels {
				if errors.Is(other, tc.wantErr) {
					continue // trivially same sentinel
				}
				if errors.Is(err, other) {
					t.Errorf("abort err = %v also matches other sentinel %v; "+
						"aborts must be pairwise distinguishable", err, other)
				}
			}
		})
	}
}

// -----------------------------------------------------------------------------
// Partial-designation contrast: NOT an abort; per-question F only.
// -----------------------------------------------------------------------------

// TestBatchPartialDesignationDoesNotAbort pins the boundary between the
// zero-designations abort and the per-question no-designation
// F. With ONE designated invocation and ONE empty designation across
// the input set the run continues: the designated ID grades OK, the
// empty one grades F with FailClass=no-designation.
func TestBatchPartialDesignationDoesNotAbort(t *testing.T) {
	m := testManifest()
	stateDir, inputPath, outputPath, conceptsPath := batchTempPaths(t)

	queries := []Query{
		{ID: "q-with", Question: "x", Category: "browse",
			Expected: Expected{Kind: "content_check", MustContain: []string{"x"}}},
		{ID: "q-empty", Question: "x", Category: "browse",
			Expected: Expected{Kind: "content_check", MustContain: []string{"x"}}},
	}
	inv := wellFormedBrowseInvocation(t, m, stateDir, "pork", "food", "")
	stub := newStubBatchInvoker()
	stub.Entries = []BatchOutputEntry{
		designatedEntry("q-with", inv),
		noDesignationEntry("q-empty"),
	}
	seam := batchSeam(stub, stateDir, conceptsPath, nil)

	outcomes, _, err := seam.Acquire(context.Background(), queries, m, inputPath, outputPath)
	if err != nil {
		t.Fatalf("Acquire err = %v; partial designation must NOT abort", err)
	}
	if len(outcomes) != 2 {
		t.Fatalf("outcomes = %d, want 2 (run continues)", len(outcomes))
	}
	byID := map[string]BatchOutcome{}
	for _, o := range outcomes {
		byID[o.QueryID] = o
	}
	if !byID["q-with"].OK {
		t.Errorf("q-with should be OK, got %+v", byID["q-with"])
	}
	if byID["q-empty"].OK || byID["q-empty"].FailClass != BatchFailNoDesignation {
		t.Errorf("q-empty should be F(no-designation), got %+v", byID["q-empty"])
	}
}

// -----------------------------------------------------------------------------
// unmatched output ID: ignored and noted, run continues.
// -----------------------------------------------------------------------------

// TestBatchUnmatchedOutputIDIgnoredAndNoted plants an extra output row
// keyed to an ID absent from the input list. The seam ignores it (no
// abort, no confusion with the correlated set) and emits a log line.
func TestBatchUnmatchedOutputIDIgnoredAndNoted(t *testing.T) {
	m := testManifest()
	stateDir, inputPath, outputPath, conceptsPath := batchTempPaths(t)

	queries := []Query{{
		ID: "q-real", Question: "x", Category: "browse",
		Expected: Expected{Kind: "content_check", MustContain: []string{"x"}},
	}}
	realInv := wellFormedBrowseInvocation(t, m, stateDir, "pork", "food", "")
	stub := newStubBatchInvoker()
	stub.Entries = []BatchOutputEntry{
		designatedEntry("q-real", realInv),
		unmatchedEntry("recall query"),
	}
	var log bytes.Buffer
	seam := batchSeam(stub, stateDir, conceptsPath, &log)

	outcomes, _, err := seam.Acquire(context.Background(), queries, m, inputPath, outputPath)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if len(outcomes) != 1 || !outcomes[0].OK {
		t.Fatalf("outcomes = %+v, want single OK for q-real", outcomes)
	}
	if !strings.Contains(log.String(), "unmatched") {
		t.Errorf("expected log note about unmatched output id, got %q", log.String())
	}
	// The unmatched ID must NOT appear in outcomes.
	for _, o := range outcomes {
		if o.QueryID == "not-a-real-query-id" {
			t.Errorf("unmatched output ID leaked into outcomes: %+v", o)
		}
	}
}

// -----------------------------------------------------------------------------
// output order independence.
// -----------------------------------------------------------------------------

// TestBatchOutputOrderIndependence acquires the same designated set
// twice — once in input order, once reversed — and confirms the
// SortResults-canonicalized report rows are identical. Correlation is
// by ID; entry order in the output file must be semantic-free.
func TestBatchOutputOrderIndependence(t *testing.T) {
	m := testManifest()

	// Compose three designations up front so both runs see identical
	// invocation strings — determinism matters.
	q := []Query{
		{ID: "q-a", Category: "browse", Question: "aaa",
			Expected: Expected{Kind: "content_check", MustContain: []string{"a"}}},
		{ID: "q-b", Category: "browse", Question: "bbb",
			Expected: Expected{Kind: "content_check", MustContain: []string{"b"}}},
		{ID: "q-c", Category: "browse", Question: "ccc",
			Expected: Expected{Kind: "content_check", MustContain: []string{"c"}}},
	}

	run := func(order []int) []QueryResult {
		stateDir, inputPath, outputPath, conceptsPath := batchTempPaths(t)
		entries := []BatchOutputEntry{
			designatedEntry("q-a", wellFormedBrowseInvocation(t, m, stateDir, "a", "food", "")),
			designatedEntry("q-b", wellFormedBrowseInvocation(t, m, stateDir, "b", "movies", "")),
			designatedEntry("q-c", wellFormedBrowseInvocation(t, m, stateDir, "c", "dogs", "")),
		}
		shuffled := make([]BatchOutputEntry, len(order))
		for i, idx := range order {
			shuffled[i] = entries[idx]
		}
		stub := newStubBatchInvoker()
		stub.Entries = shuffled
		seam := batchSeam(stub, stateDir, conceptsPath, nil)
		outcomes, _, err := seam.Acquire(context.Background(), q, m, inputPath, outputPath)
		if err != nil {
			t.Fatalf("Acquire (order %v): %v", order, err)
		}
		// Project outcomes into QueryResult so we can SortResults them.
		var rs []QueryResult
		for _, o := range outcomes {
			rs = append(rs, QueryResult{
				QueryID: o.QueryID, Category: "browse",
				RawInvocation: o.RawInvocation,
				Plan:          o.Plan,
			})
		}
		SortResults(rs)
		return rs
	}

	forward := run([]int{0, 1, 2})
	reversed := run([]int{2, 1, 0})
	if !reflect.DeepEqual(forward, reversed) {
		t.Fatalf("SortResults not order-independent:\n forward=%+v\nreversed=%+v",
			forward, reversed)
	}
	// Also confirm the canonical order is by (category, id).
	ids := make([]string, len(forward))
	for i, r := range forward {
		ids[i] = r.QueryID
	}
	want := []string{"q-a", "q-b", "q-c"}
	if !sort.StringsAreSorted(ids) || !reflect.DeepEqual(ids, want) {
		t.Errorf("canonical order = %v, want %v", ids, want)
	}
}

// -----------------------------------------------------------------------------
// reporting: PlannerBackend / Transport / raw_invocation-vs-Argv.
// -----------------------------------------------------------------------------

// TestBatchReportPlannerBackendFromSeam pins Report.PlannerBackend to
// the invoker Name() (no per-question call) and confirms the
// wiring flows through Runner.RunAll's report header without executing
// any real query.
func TestBatchReportPlannerBackendFromSeam(t *testing.T) {
	m := testManifest()
	stateDir, inputPath, outputPath, conceptsPath := batchTempPaths(t)

	queries := []Query{{
		ID: "q-miss", Question: "x", Category: "browse",
		Expected: Expected{Kind: "content_check", MustContain: []string{"x"}},
	}}
	stub := newStubBatchInvoker()
	stub.name = "my-custom-skill"
	stub.RunReport = PlannerRunReport{ProtocolSlips: 2}
	// One designated (but F-graded via parse-error) row so acquisition
	// doesn't abort on zero-designations. runOne grades it F without
	// executing (outcome.OK is false), so we don't need Exec.
	stub.Entries = []BatchOutputEntry{
		designatedEntry("q-miss", malformedInvocation()),
	}
	seam := batchSeam(stub, stateDir, conceptsPath, nil)

	runner := &Runner{
		Manifest:   m,
		State:      &State{StateDir: stateDir},
		Batch:      seam,
		Exec:       nil, // never reached: the only row grades F at the seam layer
		InputPath:  inputPath,
		OutputPath: outputPath,
	}
	var logBuf bytes.Buffer
	rep, err := runner.RunAll(context.Background(), queries, &logBuf)
	if err != nil {
		t.Fatalf("RunAll: %v", err)
	}
	if rep.PlannerBackend != "my-custom-skill" {
		t.Errorf("PlannerBackend = %q, want %q (seam.Invoker.Name())",
			rep.PlannerBackend, "my-custom-skill")
	}
	if rep.Transport != "cli" {
		t.Errorf("Transport = %q, want \"cli\"", rep.Transport)
	}
	if rep.PlannerProtocolSlips != 2 {
		t.Errorf("PlannerProtocolSlips = %d, want 2 from acquisition", rep.PlannerProtocolSlips)
	}
	if len(rep.Results) != 1 || rep.Results[0].Grade != "F" {
		t.Fatalf("Results = %+v, want single F row", rep.Results)
	}
	// raw_invocation preserved even on a designated-but-F row.
	if got := rep.Results[0].RawInvocation; got != malformedInvocation() {
		t.Errorf("raw_invocation on F row = %q, want %q",
			got, malformedInvocation())
	}
}

// TestBatchAbortReturnsErrorNotUniformFReport confirms the
// contract: whole-batch aborts propagate as a run-level error from
// RunAll and NEVER produce a uniform-F report.
func TestBatchAbortReturnsErrorNotUniformFReport(t *testing.T) {
	m := testManifest()
	stateDir, inputPath, outputPath, conceptsPath := batchTempPaths(t)

	queries := []Query{{
		ID: "q-x", Question: "x", Category: "browse",
		Expected: Expected{Kind: "content_check", MustContain: []string{"x"}},
	}}
	stub := newStubBatchInvoker()
	stub.InvokeErr = fmt.Errorf("skill invoker not available")
	stub.RunReport = PlannerRunReport{ProtocolSlips: 2}
	seam := batchSeam(stub, stateDir, conceptsPath, nil)
	runner := &Runner{
		Manifest:   m,
		State:      &State{StateDir: stateDir},
		Batch:      seam,
		InputPath:  inputPath,
		OutputPath: outputPath,
	}
	var buf bytes.Buffer
	rep, err := runner.RunAll(context.Background(), queries, &buf)
	if err == nil {
		t.Fatalf("RunAll returned nil error on invoker failure; want ErrBatchInvokerFailed")
	}
	if !errors.Is(err, ErrBatchInvokerFailed) {
		t.Errorf("err = %v, want errors.Is → ErrBatchInvokerFailed", err)
	}
	if rep != nil {
		t.Errorf("report = %+v, want nil on abort (no uniform-F fallback)", rep)
	}
}

// -----------------------------------------------------------------------------
// raw_invocation-vs-Argv distinctness (real execution: name-valued
// scope in raw, resolved-to-ID in Argv). Guarded by testing.Short() —
// this is the ONE case that needs BuildState/BuildRecallBinary because
// it must observe Executor.Args's resolver output on a real run.
// -----------------------------------------------------------------------------

func TestBatchRawInvocationDistinctFromArgv(t *testing.T) {
	if testing.Short() {
		t.Skip("raw_invocation-vs-Argv pin builds the CLI and ingests the full corpus")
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
	conceptsPath, err := filepath.Abs("../concepts/concepts.json")
	if err != nil {
		t.Fatal(err)
	}
	state, err := BuildState(ctx, recs, conceptsPath, t.TempDir())
	if err != nil {
		t.Fatal(err)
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

	// A NAME-valued scope in the raw invocation ("food"); Executor.Args
	// must resolve it to the manifest ID (C02FOOD) in Argv. The two
	// strings therefore CANNOT match.
	scopeName := channelName(t, m, "food")
	scopeID := channelID(t, m, "food")
	rawInv := "recall query pork --scope " + scopeName

	queries := []Query{{
		ID: "q-name-scope", Category: "browse",
		Question: "who was grilling pork",
		Expected: Expected{Kind: "content_check", MustContain: []string{"pork"}},
	}}
	stub := newStubBatchInvoker()
	stub.Entries = []BatchOutputEntry{designatedEntry("q-name-scope", rawInv)}
	seam := &BatchSeam{
		Invoker:      stub,
		Timeout:      30 * time.Second,
		StateDir:     state.StateDir,
		ConceptsPath: conceptsPath,
	}
	runner := &Runner{
		Manifest:   m,
		State:      state,
		Batch:      seam,
		Exec:       exec,
		InputPath:  filepath.Join(t.TempDir(), "in.json"),
		OutputPath: filepath.Join(t.TempDir(), "out.json"),
	}
	var buf bytes.Buffer
	rep, err := runner.RunAll(ctx, queries, &buf)
	if err != nil {
		t.Fatalf("RunAll: %v", err)
	}
	if len(rep.Results) != 1 {
		t.Fatalf("Results = %d, want 1", len(rep.Results))
	}
	res := rep.Results[0]
	if res.Error != "" {
		t.Fatalf("query errored: %s", res.Error)
	}
	if res.RawInvocation != rawInv {
		t.Errorf("RawInvocation = %q, want verbatim %q", res.RawInvocation, rawInv)
	}
	// Argv is populated by Executor.Run — and must contain the RESOLVED
	// ID, not the name.
	argvJoined := strings.Join(res.Argv, " ")
	if !strings.Contains(argvJoined, scopeID) {
		t.Errorf("Argv %q missing resolved scope ID %q", argvJoined, scopeID)
	}
	// And must NOT be a byte-for-byte match against RawInvocation
	// (different tokenization + resolution + --json/--state-dir).
	if argvJoined == res.RawInvocation {
		t.Errorf("Argv and RawInvocation identical; resolution must diverge them")
	}
	// The raw invocation carries the NAME; the resolved argv carries the
	// ID. If the roster name coincidentally equals the ID (it doesn't in
	// this corpus, but assert defensively) the distinctness pin is
	// meaningless.
	if scopeName == scopeID {
		t.Fatalf("test premise broken: channel name and id both %q", scopeName)
	}
	if !strings.Contains(res.RawInvocation, scopeName) {
		t.Errorf("RawInvocation %q missing scope NAME %q", res.RawInvocation, scopeName)
	}
	if strings.Contains(res.RawInvocation, scopeID) {
		t.Errorf("RawInvocation %q unexpectedly contains scope ID %q; "+
			"raw was authored pre-resolution", res.RawInvocation, scopeID)
	}
}
