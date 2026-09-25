package harness

// -force-max-total override behavior (bee b.vo2). Scope: the Runner's
// force path in RunAll/runOne — planner-omitted plans take the forced
// --max-total (Plan.MaxTotal + rendered Argv), a differing planner value
// aborts the WHOLE run naming the conflict, a cursor-bearing plan is its
// OWN abort-worthy conflict (and a run mixing both offender kinds names
// both in one error), an equal planner value is not a conflict, a non-OK
// batch outcome is skipped by the conflict scan and the force loop (grades
// F untouched, run continues), force off leaves behavior and the report
// untouched, and the grader consumes only forcedGradeHead envelopes while
// Envelopes/ReturnedItemIDs keep the full delivered view.
//
// These tests drive the REAL BatchSeam + stubBatchInvoker (so plans are
// captured from verbatim invocation strings exactly as production parses
// them) and a fake `recall`-shaped executor binary that emits a
// caller-controlled JSON page (so envelope counts — including >100 for
// the head-truncation case — are fabricated without the live claude CLI,
// the real recall CLI, corpus ingest, or any network). What deliberately
// lives ELSEWHERE: the negative-flag rejection at the flag boundary is in
// cmd/eval (force_flag_test.go); end-to-end grading over the real corpus
// is e2e_test.go.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/test/eval/corpusfmt"
	"github.com/gabemahoney/recall/testkit"
)

// -----------------------------------------------------------------------------
// Fake executor binary — emits a caller-controlled JSON page
// -----------------------------------------------------------------------------

// fakeRecallMainSrc is a tiny standalone program compiled to stand in for
// the recall CLI. Executor.Run shells out to BinPath with a `query ...
// --json` argv and decodes a page{results,has_more,cursor} JSON object
// from stdout; this program ignores the argv and prints the page file
// named by the FAKE_PAGE_JSON env var (which survives Executor.Run's
// sanitizedEnv, since only RECALL_* keys are stripped). It is the minimal
// seam that lets a test fabricate an exact envelope count.
const fakeRecallMainSrc = `package main

import (
	"fmt"
	"os"
)

func main() {
	path := os.Getenv("FAKE_PAGE_JSON")
	b, err := os.ReadFile(path)
	if err != nil {
		fmt.Fprintf(os.Stderr, "fake-recall: read %q: %v\n", path, err)
		os.Exit(1)
	}
	os.Stdout.Write(b)
}
`

// buildFakeRecall returns the path to the fake CLI, resolved at most once per
// test process (sync.Once) and shared across every force test. The binary is
// a pure build artifact of the fixed fakeRecallMainSrc, so one build serves
// all cases (the page it prints is chosen per-test via FAKE_PAGE_JSON, not by
// rebuilding). Failures are fatal — a broken fixture is not a test outcome.
//
// The build output lives in a STABLE, CONTENT-ADDRESSED directory under the
// testkit cache base (see compileFakeRecall), NOT a fresh os.MkdirTemp tree
// per test process. The old code minted a random "fake-recall-" dir under
// $TMPDIR per invocation and never removed it, on the false premise that
// "$TMPDIR is reaped by the OS" — untrue on the shared VM this repo is
// developed on, where os.TempDir() lands on the home filesystem with no
// reaper (b.xnf; 78 leaked dirs, ~190 MB, +1 per `go test ./...`; same class
// as b.r1z). One dir per distinct fakeRecallMainSrc cannot accumulate across
// runs.
func buildFakeRecall(t *testing.T) string {
	t.Helper()
	fakeRecallOnce.Do(func() {
		fakeRecallBin, fakeRecallErr = compileFakeRecall()
	})
	if fakeRecallErr != nil {
		t.Fatalf("build fake recall: %v", fakeRecallErr)
	}
	return fakeRecallBin
}

var (
	fakeRecallOnce sync.Once
	fakeRecallBin  string
	fakeRecallErr  error
)

// fakeRecallStableName returns the content-addressed stable-dir name of the
// fake recall binary: "fakerecall-bin-" plus the first 12 hex chars of
// sha256(fakeRecallMainSrc). The binary is a pure function of that constant,
// so the name itself identifies the content.
//
// The prefix is chosen so the stale-leak glob `fake-recall-*` (the pattern
// that sweeps the old "$TMPDIR/fake-recall-<random>" leak dirs) never matches
// it, wherever it lives. Note the missing hyphen: "fake-recall-bin-..."
// WOULD match that glob.
func fakeRecallStableName() string {
	sum := sha256.Sum256([]byte(fakeRecallMainSrc))
	return "fakerecall-bin-" + hex.EncodeToString(sum[:6])
}

// compileFakeRecall returns the path of the fake recall binary in its
// content-addressed stable dir, testkit.StableBuildDir(fakeRecallStableName()),
// building it there only if no finished binary exists yet (see
// compileFakeRecallInto). Called at most once per process via sync.Once.
//
// Because the dir name is derived from the source, any finished binary found
// there is by construction the right one, and an edit to the source lands in
// a NEW dir instead of rewriting a binary another process may be exec'ing.
// Old dirs are left behind (one ~2 MB dir per distinct source revision ever
// built on the host), which is bounded by source edits, not by test runs.
func compileFakeRecall() (string, error) {
	dir, err := testkit.StableBuildDir(fakeRecallStableName())
	if err != nil {
		return "", fmt.Errorf("stable fake recall dir: %w", err)
	}
	return compileFakeRecallInto(dir)
}

// compileFakeRecallInto ensures a finished fake recall binary exists at
// dir/fake-recall and returns its path. dir is created if missing.
//
// Fast path: an existing dir/fake-recall is reused only if it is a regular
// file, executable, and non-empty. The size check matters because the build
// does not fsync before the rename, so a crash can leave a zero-length file
// under the final name. Such a file fails the check and is rebuilt over,
// rather than being reused (and failing to exec) forever.
//
// It deliberately does NOT use testkit.EnsureStableArtifact. That helper
// always takes LOCK_EX before build() and then holds LOCK_SH for the life of
// the process, which is right for a MUTABLE artifact (isolation-shared's
// populated recall.db) but wrong here: (a) every harness test process on the
// host, from any bot or worktree and including -short runs, would block on
// LOCK_EX until every other process still holding LOCK_SH on the same dir
// has exited, serializing harness runs across bots; and (b) the process
// would hold LOCK_SH on one stable lock while requesting LOCK_EX on another
// (fake-recall and isolation-shared), so two concurrent runs acquiring them
// in opposite orders (e.g. -shuffle=on) can deadlock until the go test
// timeout (b.xnf). A content-addressed binary needs no cross-process lock at
// all, so this takes none.
//
// Instead, concurrent builders never share a file: each writes the source
// and builds into its own os.MkdirTemp scratch dir inside dir, then
// os.Rename's the binary onto the final name. The build uses -trimpath
// because without it the random ".build-*" scratch path of the source is
// embedded in the binary, so two racing builders would produce different
// bytes. With it, racing builders on the same Go toolchain produce
// byte-identical binaries, so last-rename-wins is safe, and a process already
// exec'ing a previously renamed inode is unaffected by a later rename. The
// scratch dir is removed on every return path, so a finished dir holds only
// the binary (only a process killed mid-build can strand one).
func compileFakeRecallInto(dir string) (string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", fmt.Errorf("create fake recall dir %q: %w", dir, err)
	}
	bin := filepath.Join(dir, "fake-recall")
	if fi, err := os.Stat(bin); err == nil && fi.Mode().IsRegular() && fi.Mode().Perm()&0o111 != 0 && fi.Size() > 0 {
		return bin, nil
	}

	work, err := os.MkdirTemp(dir, ".build-*")
	if err != nil {
		return "", fmt.Errorf("mkdir fake recall build scratch: %w", err)
	}
	defer func() { _ = os.RemoveAll(work) }()
	src := filepath.Join(work, "main.go")
	if err := os.WriteFile(src, []byte(fakeRecallMainSrc), 0o644); err != nil {
		return "", fmt.Errorf("write fake recall source: %w", err)
	}
	tmpBin := filepath.Join(work, "fake-recall")
	cmd := exec.Command("go", "build", "-trimpath", "-o", tmpBin, src)
	if out, err := cmd.CombinedOutput(); err != nil {
		return "", fmt.Errorf("go build: %w\n%s", err, out)
	}
	if err := os.Rename(tmpBin, bin); err != nil {
		return "", fmt.Errorf("rename fake recall binary into place: %w", err)
	}
	return bin, nil
}

// fakePage builds n envelopes, one per synthetic corpus item, each with a
// single constituent whose source_ref is that item's permalink. It returns
// the marshalled page JSON plus a ByPermalink map wiring each permalink to
// a distinct ts, so Runner.itemIDsOf recovers exactly n ts values (in
// delivery order) from the page. text is copied into every envelope so
// content_check grading has a haystack.
func fakePage(t *testing.T, n int, text string) (pageJSON []byte, byPermalink map[string]string, wantTS []string) {
	t.Helper()
	type cons struct {
		ItemID    int64  `json:"item_id"`
		SourceRef string `json:"source_ref"`
	}
	type env struct {
		Source       string `json:"source"`
		Text         string `json:"text"`
		Constituents []cons `json:"constituents"`
	}
	byPermalink = make(map[string]string, n)
	var envs []env
	for i := 0; i < n; i++ {
		permalink := fmt.Sprintf("https://example.slack.com/p/%06d", i)
		ts := fmt.Sprintf("1700000000.%06d", i)
		byPermalink[permalink] = ts
		wantTS = append(wantTS, ts)
		envs = append(envs, env{
			Source:       "item",
			Text:         text,
			Constituents: []cons{{ItemID: int64(i + 1), SourceRef: permalink}},
		})
	}
	payload := map[string]any{"results": envs, "has_more": false, "cursor": ""}
	b, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		t.Fatalf("marshal fake page: %v", err)
	}
	return b, byPermalink, wantTS
}

// writePageFile marshals a page to a temp file and returns its path.
func writePageFile(t *testing.T, pageJSON []byte) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "page.json")
	if err := os.WriteFile(p, pageJSON, 0o644); err != nil {
		t.Fatalf("write page file: %v", err)
	}
	return p
}

// forceRunner assembles a Runner wired to the fake executor and a stub
// batch invoker producing the given entries. state carries the
// ByPermalink map so itemIDsOf can recover ts values from the fake page.
func forceRunner(t *testing.T, m *corpusfmt.Manifest, bin, pagePath string, byPermalink map[string]string, entries []BatchOutputEntry, force int) *Runner {
	t.Helper()
	t.Setenv("FAKE_PAGE_JSON", pagePath)

	stub := newStubBatchInvoker()
	stub.Entries = entries

	seam := &BatchSeam{
		Invoker:      stub,
		Timeout:      5 * time.Second,
		StateDir:     filepath.Join(t.TempDir(), "state"),
		ConceptsPath: filepath.Join(t.TempDir(), "concepts.json"),
	}
	exec := &Executor{
		BinPath:      bin,
		StateDir:     seam.StateDir,
		ConceptsPath: seam.ConceptsPath,
		ResolveChannel: func(name string) (string, bool) {
			c, ok := m.ChannelByKey(name)
			return c.ID, ok
		},
		ResolveAuthor: func(name string) (string, bool) {
			u, ok := m.UserByKey(name)
			return u.ID, ok
		},
	}
	return &Runner{
		Manifest:      m,
		State:         &State{StateDir: seam.StateDir, ByPermalink: byPermalink, Ingested: 1},
		Batch:         seam,
		Exec:          exec,
		InputPath:     filepath.Join(t.TempDir(), "in.json"),
		OutputPath:    filepath.Join(t.TempDir(), "out.json"),
		ForceMaxTotal: force,
	}
}

// resultByID returns the single QueryResult for id, failing if absent.
func resultByID(t *testing.T, rep *Report, id string) QueryResult {
	t.Helper()
	for _, r := range rep.Results {
		if r.QueryID == id {
			return r
		}
	}
	t.Fatalf("no result for query id %q", id)
	return QueryResult{}
}

// argvHasFlag reports whether argv contains flag immediately followed by
// value.
func argvHasFlag(argv []string, flag, value string) bool {
	for i := 0; i+1 < len(argv); i++ {
		if argv[i] == flag && argv[i+1] == value {
			return true
		}
	}
	return false
}

// -----------------------------------------------------------------------------
// (a) force applied to a planner-omitted plan
// -----------------------------------------------------------------------------

// TestForceMaxTotal_AppliedToOmittedPlan: when the planner authored NO
// --max-total, the forced value lands on Plan.MaxTotal, the rendered Argv
// carries --max-total N, and the report records forced_max_total /
// graded_head. This is the core "operator pins the budget" path.
func TestForceMaxTotal_AppliedToOmittedPlan(t *testing.T) {
	m := testManifest()
	bin := buildFakeRecall(t)
	pageJSON, byPermalink, _ := fakePage(t, 3, "deploy rollback")
	pagePath := writePageFile(t, pageJSON)

	// Invocation with NO --max-total (planner-omitted → Plan.MaxTotal 0).
	entries := []BatchOutputEntry{designatedEntry("q1", "recall query deploy --mode lexical")}
	queries := []Query{{
		ID: "q1", Category: "c",
		Expected: Expected{Kind: "content_check", MustContain: []string{"deploy"}},
	}}

	r := forceRunner(t, m, bin, pagePath, byPermalink, entries, 250)
	rep, err := r.RunAll(context.Background(), queries, testWriter{t})
	if err != nil {
		t.Fatalf("RunAll: %v", err)
	}
	res := resultByID(t, rep, "q1")

	if res.Plan.MaxTotal != 250 {
		t.Errorf("Plan.MaxTotal = %d, want forced 250", res.Plan.MaxTotal)
	}
	if !argvHasFlag(res.Argv, "--max-total", "250") {
		t.Errorf("argv missing --max-total 250: %v", res.Argv)
	}
	if rep.ForcedMaxTotal != 250 {
		t.Errorf("report ForcedMaxTotal = %d, want 250", rep.ForcedMaxTotal)
	}
	if rep.GradedHead != forcedGradeHead {
		t.Errorf("report GradedHead = %d, want %d", rep.GradedHead, forcedGradeHead)
	}
}

// -----------------------------------------------------------------------------
// (b) conflict abort with a differing planner value
// -----------------------------------------------------------------------------

// TestForceMaxTotal_ConflictAborts: a planner-authored --max-total that
// DIFFERS from the forced value aborts the WHOLE run — RunAll returns an
// error (naming the query ID and both values) and NO report. This is the
// SR-7-style "no silent override" contract.
func TestForceMaxTotal_ConflictAborts(t *testing.T) {
	m := testManifest()
	bin := buildFakeRecall(t)
	pageJSON, byPermalink, _ := fakePage(t, 1, "x")
	pagePath := writePageFile(t, pageJSON)

	entries := []BatchOutputEntry{
		designatedEntry("keep", "recall query deploy --mode lexical --max-total 500"),
		designatedEntry("agree", "recall query rollback --mode lexical --max-total 250"),
	}
	queries := []Query{
		{ID: "keep", Category: "c", Expected: Expected{Kind: "content_check", MustContain: []string{"x"}}},
		{ID: "agree", Category: "c", Expected: Expected{Kind: "content_check", MustContain: []string{"x"}}},
	}

	r := forceRunner(t, m, bin, pagePath, byPermalink, entries, 250)
	rep, err := r.RunAll(context.Background(), queries, testWriter{t})
	if err == nil {
		t.Fatalf("RunAll returned no error; want whole-run conflict abort (report=%+v)", rep)
	}
	if rep != nil {
		t.Errorf("conflict abort must return a nil report; got %+v", rep)
	}
	msg := err.Error()
	// The conflicting query (planner 500 != forced 250) must be named with
	// both values; the agreeing query (250 == 250) must NOT be flagged.
	for _, want := range []string{"keep", "500", "250"} {
		if !strings.Contains(msg, want) {
			t.Errorf("conflict error missing %q: %s", want, msg)
		}
	}
	if strings.Contains(msg, "agree") {
		t.Errorf("agreeing query wrongly flagged as a conflict: %s", msg)
	}
}

// -----------------------------------------------------------------------------
// (c) equal planner value is not a conflict
// -----------------------------------------------------------------------------

// TestForceMaxTotal_EqualPlannerValueNoConflict: a planner-authored
// --max-total EQUAL to the forced value is not a conflict — the run
// proceeds and the plan keeps that value. Guards the boundary of the
// abort predicate (o.Plan.MaxTotal != forced).
func TestForceMaxTotal_EqualPlannerValueNoConflict(t *testing.T) {
	m := testManifest()
	bin := buildFakeRecall(t)
	pageJSON, byPermalink, _ := fakePage(t, 2, "deploy")
	pagePath := writePageFile(t, pageJSON)

	entries := []BatchOutputEntry{designatedEntry("q1", "recall query deploy --mode lexical --max-total 250")}
	queries := []Query{{
		ID: "q1", Category: "c",
		Expected: Expected{Kind: "content_check", MustContain: []string{"deploy"}},
	}}

	r := forceRunner(t, m, bin, pagePath, byPermalink, entries, 250)
	rep, err := r.RunAll(context.Background(), queries, testWriter{t})
	if err != nil {
		t.Fatalf("equal planner value must not abort; got: %v", err)
	}
	res := resultByID(t, rep, "q1")
	if res.Plan.MaxTotal != 250 {
		t.Errorf("Plan.MaxTotal = %d, want 250", res.Plan.MaxTotal)
	}
	if !argvHasFlag(res.Argv, "--max-total", "250") {
		t.Errorf("argv missing --max-total 250: %v", res.Argv)
	}
	if res.Error != "" {
		t.Errorf("unexpected per-query error: %s", res.Error)
	}
}

// -----------------------------------------------------------------------------
// (d) head truncation: grade the first forcedGradeHead, keep the full view
// -----------------------------------------------------------------------------

// TestForceMaxTotal_GradesHeadOnly: a forced run whose executor delivers
// MORE than forcedGradeHead envelopes grades on the leading forcedGradeHead
// only, while Envelopes and ReturnedItemIDs reflect the FULL delivery. The
// expectation names exactly the item at index forcedGradeHead (the first
// item OUTSIDE the graded head): item_set grading must count it as a miss
// (it is beyond the graded window) even though it IS in the full returned
// set. This isolates the truncation from the full-view reporting.
func TestForceMaxTotal_GradesHeadOnly(t *testing.T) {
	m := testManifest()
	bin := buildFakeRecall(t)

	total := forcedGradeHead + 5
	pageJSON, byPermalink, wantTS := fakePage(t, total, "x")
	pagePath := writePageFile(t, pageJSON)

	// Expect the item that sits JUST past the graded head. It is delivered
	// (in the full set) but outside the first forcedGradeHead the grader
	// sees, so item_set grades it a miss → not an exact match.
	outsideHeadTS := wantTS[forcedGradeHead]
	entries := []BatchOutputEntry{designatedEntry("q1", "recall query x --mode lexical")}
	queries := []Query{{
		ID: "q1", Category: "c",
		Expected: Expected{Kind: "item_set", ItemIDs: []string{outsideHeadTS}},
	}}

	r := forceRunner(t, m, bin, pagePath, byPermalink, entries, 250)
	rep, err := r.RunAll(context.Background(), queries, testWriter{t})
	if err != nil {
		t.Fatalf("RunAll: %v", err)
	}
	res := resultByID(t, rep, "q1")

	// Full delivered view is preserved.
	if res.Envelopes != total {
		t.Errorf("Envelopes = %d, want full delivery %d", res.Envelopes, total)
	}
	if len(res.ReturnedItemIDs) != total {
		t.Errorf("ReturnedItemIDs len = %d, want full delivery %d", len(res.ReturnedItemIDs), total)
	}
	// The expected item IS in the full returned set ...
	found := false
	for _, id := range res.ReturnedItemIDs {
		if id == outsideHeadTS {
			found = true
			break
		}
	}
	if !found {
		t.Errorf("outside-head item %q absent from full ReturnedItemIDs", outsideHeadTS)
	}
	// ... but the grader only saw the first forcedGradeHead, so the sole
	// expected item is a MISS. With 1 expected, 0 hit, forcedGradeHead extras,
	// overlap is 0 and misses+extras far exceeds NearThreshold, so item_set
	// grades F (Score 0). Assert F (not merely "!= A"): were the truncation
	// reverted, the grader would see the full delivery, the expected item
	// would be a HIT (overlap 1.0 with extras) and grade C — which "!= A"
	// would wrongly pass. F pins that the head cap actually dropped the item.
	if res.Grade != "F" {
		t.Errorf("grade = %s (%s), want F: the sole expected item is beyond the graded head and must be a miss under truncation",
			res.Grade, res.Reasoning)
	}
	if res.Score != 0 {
		t.Errorf("score = %v, want 0: no expected item was recalled within the graded head", res.Score)
	}
}

// TestForceMaxTotal_HeadItemGradesA is the companion to the truncation
// test: when the sole expected item lies WITHIN the graded head, item_set
// still grades A. Together the two prove the grader window is exactly the
// leading forcedGradeHead — neither wider (previous test) nor narrower.
func TestForceMaxTotal_HeadItemGradesA(t *testing.T) {
	m := testManifest()
	bin := buildFakeRecall(t)

	total := forcedGradeHead + 5
	pageJSON, byPermalink, wantTS := fakePage(t, total, "x")
	pagePath := writePageFile(t, pageJSON)

	// Expect every item WITHIN the graded head → exact match on the head.
	entries := []BatchOutputEntry{designatedEntry("q1", "recall query x --mode lexical")}
	queries := []Query{{
		ID: "q1", Category: "c",
		Expected: Expected{Kind: "item_set", ItemIDs: wantTS[:forcedGradeHead]},
	}}

	r := forceRunner(t, m, bin, pagePath, byPermalink, entries, 250)
	rep, err := r.RunAll(context.Background(), queries, testWriter{t})
	if err != nil {
		t.Fatalf("RunAll: %v", err)
	}
	res := resultByID(t, rep, "q1")
	if res.Grade != "A" {
		t.Errorf("grade = %s (%s), want A: the expected set is exactly the graded head",
			res.Grade, res.Reasoning)
	}
}

// -----------------------------------------------------------------------------
// (e) force off (0) leaves behavior and report untouched
// -----------------------------------------------------------------------------

// TestForceMaxTotal_OffUnchanged: with ForceMaxTotal 0, the planner's plan
// passes through verbatim, the grader consumes the FULL delivery (no head
// cap even when >forcedGradeHead envelopes are delivered), and the report's
// force fields stay zero/omitted. Guards against the force path leaking
// into ordinary runs.
func TestForceMaxTotal_OffUnchanged(t *testing.T) {
	m := testManifest()
	bin := buildFakeRecall(t)

	total := forcedGradeHead + 5
	pageJSON, byPermalink, wantTS := fakePage(t, total, "x")
	pagePath := writePageFile(t, pageJSON)

	// Sole expected item sits beyond forcedGradeHead. With force OFF the
	// grader sees the full delivery, so the item IS recalled (0 missed).
	// Under force this same setup MISSES it (the item is beyond the graded
	// head) — see TestForceMaxTotal_GradesHeadOnly. The delivered extras mean
	// the letter grade is not A either way; the distinguishing signal is
	// hit-vs-miss on the beyond-head item, which is what "full delivery
	// graded" means.
	outsideHeadTS := wantTS[forcedGradeHead]
	entries := []BatchOutputEntry{designatedEntry("q1", "recall query x --mode lexical")}
	queries := []Query{{
		ID: "q1", Category: "c",
		Expected: Expected{Kind: "item_set", ItemIDs: []string{outsideHeadTS}},
	}}

	r := forceRunner(t, m, bin, pagePath, byPermalink, entries, 0)
	rep, err := r.RunAll(context.Background(), queries, testWriter{t})
	if err != nil {
		t.Fatalf("RunAll: %v", err)
	}
	res := resultByID(t, rep, "q1")

	if rep.ForcedMaxTotal != 0 {
		t.Errorf("force off: report ForcedMaxTotal = %d, want 0", rep.ForcedMaxTotal)
	}
	if rep.GradedHead != 0 {
		t.Errorf("force off: report GradedHead = %d, want 0", rep.GradedHead)
	}
	if res.Plan.MaxTotal != 0 {
		t.Errorf("force off: Plan.MaxTotal = %d, want planner value 0", res.Plan.MaxTotal)
	}
	for i := 0; i+1 < len(res.Argv); i++ {
		if res.Argv[i] == "--max-total" {
			t.Errorf("force off: argv unexpectedly carries --max-total: %v", res.Argv)
		}
	}
	// Full delivery graded (no head cap): the beyond-head item is recalled.
	// (Under force it would be a miss — grade F, recall 0% — see the head-
	// truncation test.) We assert the item was returned to the grader by its
	// presence in the full ReturnedItemIDs plus a non-F grade: F would mean
	// the grader missed it (i.e. the head cap wrongly applied while off).
	found := false
	for _, id := range res.ReturnedItemIDs {
		if id == outsideHeadTS {
			found = true
			break
		}
	}
	if !found {
		t.Errorf("force off: beyond-head item %q absent from ReturnedItemIDs", outsideHeadTS)
	}
	if res.Grade == "F" {
		t.Errorf("force off: grade = F (%s); the beyond-head item should be recalled (head cap wrongly applied while off)",
			res.Reasoning)
	}
}

// Verify the report force fields are omitted from JSON when off, and
// present when active — the artifact's self-describing contract. This
// asserts the omitempty wiring, which the struct-field checks above do not
// cover (a non-omitempty field would still read 0).
func TestForceMaxTotal_ReportJSONOmitempty(t *testing.T) {
	off := &Report{}
	b, err := json.Marshal(off)
	if err != nil {
		t.Fatal(err)
	}
	s := string(b)
	if strings.Contains(s, "forced_max_total") || strings.Contains(s, "graded_head") {
		t.Errorf("force off: report JSON must omit force fields: %s", s)
	}

	on := &Report{ForcedMaxTotal: 250, GradedHead: forcedGradeHead}
	b, err = json.Marshal(on)
	if err != nil {
		t.Fatal(err)
	}
	s = string(b)
	if !strings.Contains(s, `"forced_max_total":250`) {
		t.Errorf("force on: report JSON missing forced_max_total: %s", s)
	}
	if !strings.Contains(s, fmt.Sprintf(`"graded_head":%d`, forcedGradeHead)) {
		t.Errorf("force on: report JSON missing graded_head: %s", s)
	}
}

// -----------------------------------------------------------------------------
// (f) force active alongside a non-OK batch outcome
// -----------------------------------------------------------------------------

// TestForceMaxTotal_NonOKOutcomeSkipped: RunAll's conflict scan and the
// force mutation loop both skip !o.OK outcomes. A forced run containing one
// per-question failure (no-designation → grades F per SR-6) plus one OK
// omitted-MaxTotal plan must: grade the failed query F untouched (no spurious
// conflict raised by the failed outcome's zero-value Plan), apply the force to
// the OK plan, complete normally (no abort, report returned), and set the
// report's force fields. Guards the `if !o.OK { continue }` guards against a
// regression that would let a failed outcome's empty Plan trip the scan or the
// force path.
func TestForceMaxTotal_NonOKOutcomeSkipped(t *testing.T) {
	m := testManifest()
	bin := buildFakeRecall(t)
	pageJSON, byPermalink, _ := fakePage(t, 3, "deploy rollback")
	pagePath := writePageFile(t, pageJSON)

	entries := []BatchOutputEntry{
		noDesignationEntry("bad"),                                     // prose answer → !OK → F
		designatedEntry("good", "recall query deploy --mode lexical"), // omitted --max-total → force applies
	}
	queries := []Query{
		{ID: "bad", Category: "c", Expected: Expected{Kind: "content_check", MustContain: []string{"deploy"}}},
		{ID: "good", Category: "c", Expected: Expected{Kind: "content_check", MustContain: []string{"deploy"}}},
	}

	r := forceRunner(t, m, bin, pagePath, byPermalink, entries, 250)
	rep, err := r.RunAll(context.Background(), queries, testWriter{t})
	if err != nil {
		t.Fatalf("RunAll aborted; a !OK outcome must not raise a force conflict: %v", err)
	}

	// The failed query grades F, untouched — its zero Plan neither tripped the
	// conflict scan nor received the forced --max-total.
	bad := resultByID(t, rep, "bad")
	if bad.Grade != "F" {
		t.Errorf("failed query grade = %s, want F (SR-6 per-question failure)", bad.Grade)
	}
	if bad.Plan.MaxTotal != 0 {
		t.Errorf("failed query Plan.MaxTotal = %d, want 0 (force must skip !OK outcomes)", bad.Plan.MaxTotal)
	}
	if argvHasFlag(bad.Argv, "--max-total", "250") {
		t.Errorf("failed query argv wrongly carries forced --max-total: %v", bad.Argv)
	}

	// The OK query took the force cleanly and the run finished.
	good := resultByID(t, rep, "good")
	if good.Plan.MaxTotal != 250 {
		t.Errorf("OK query Plan.MaxTotal = %d, want forced 250", good.Plan.MaxTotal)
	}
	if !argvHasFlag(good.Argv, "--max-total", "250") {
		t.Errorf("OK query argv missing --max-total 250: %v", good.Argv)
	}
	if rep.ForcedMaxTotal != 250 || rep.GradedHead != forcedGradeHead {
		t.Errorf("report force fields = {ForcedMaxTotal:%d GradedHead:%d}, want {250 %d}",
			rep.ForcedMaxTotal, rep.GradedHead, forcedGradeHead)
	}
}

// -----------------------------------------------------------------------------
// (g) cursor-bearing OK plan aborts the whole run
// -----------------------------------------------------------------------------

// TestForceMaxTotal_CursorConflictAborts: with force active, an OK plan whose
// Plan.Cursor is non-empty aborts the WHOLE run — applying --max-total onto an
// argv that already carries --cursor would be rejected by cmd/recall/query.go
// (--cursor is exclusive with --max-total), so RunAll refuses up front rather
// than letting the query grade F and pollute the sweep rollup. Asserts a nil
// report and the stable substrings of the error: the offending query ID, the
// cursor-conflict phrasing, the forced value, and the whole-run wrapper text.
func TestForceMaxTotal_CursorConflictAborts(t *testing.T) {
	m := testManifest()
	bin := buildFakeRecall(t)
	pageJSON, byPermalink, _ := fakePage(t, 1, "x")
	pagePath := writePageFile(t, pageJSON)

	// capture.go preserves `--cursor VAL` verbatim onto Plan.Cursor, so
	// authoring it in the invocation is the production-faithful way to make a
	// cursor-bearing OK plan (no direct BatchOutcome construction needed).
	entries := []BatchOutputEntry{
		designatedEntry("paged", "recall query deploy --mode lexical --cursor abc123"),
	}
	queries := []Query{
		{ID: "paged", Category: "c", Expected: Expected{Kind: "content_check", MustContain: []string{"x"}}},
	}

	r := forceRunner(t, m, bin, pagePath, byPermalink, entries, 250)
	rep, err := r.RunAll(context.Background(), queries, testWriter{t})
	if err == nil {
		t.Fatalf("RunAll returned no error; want whole-run cursor-conflict abort (report=%+v)", rep)
	}
	if rep != nil {
		t.Errorf("cursor-conflict abort must return a nil report; got %+v", rep)
	}
	msg := err.Error()
	for _, want := range []string{
		"paged",                                  // the offending query ID
		"cursor set",                             // the per-offender cursor phrasing
		"--cursor is exclusive with --max-total", // why it conflicts
		"forced=250",                             // the forced value in the offender clause
		"conflicts with planner-chosen plans on", // the whole-run wrapper text
	} {
		if !strings.Contains(msg, want) {
			t.Errorf("cursor-conflict error missing %q: %s", want, msg)
		}
	}
}

// TestForceMaxTotal_CursorAndValueConflictBothNamed: a single forced run
// carrying BOTH a cursor-bearing OK plan AND a value-mismatch OK plan aborts
// once, naming both offenders in the same error — the cursor offender with the
// `cursor set` clause and the value offender with `planner=<M>, forced=<N>`.
// Proves the conflict scan accumulates every offender before aborting rather
// than short-circuiting on the first.
func TestForceMaxTotal_CursorAndValueConflictBothNamed(t *testing.T) {
	m := testManifest()
	bin := buildFakeRecall(t)
	pageJSON, byPermalink, _ := fakePage(t, 1, "x")
	pagePath := writePageFile(t, pageJSON)

	entries := []BatchOutputEntry{
		designatedEntry("paged", "recall query deploy --mode lexical --cursor abc123"),
		designatedEntry("mismatch", "recall query rollback --mode lexical --max-total 500"),
	}
	queries := []Query{
		{ID: "paged", Category: "c", Expected: Expected{Kind: "content_check", MustContain: []string{"x"}}},
		{ID: "mismatch", Category: "c", Expected: Expected{Kind: "content_check", MustContain: []string{"x"}}},
	}

	r := forceRunner(t, m, bin, pagePath, byPermalink, entries, 250)
	rep, err := r.RunAll(context.Background(), queries, testWriter{t})
	if err == nil {
		t.Fatalf("RunAll returned no error; want abort naming both offenders (report=%+v)", rep)
	}
	if rep != nil {
		t.Errorf("mixed-conflict abort must return a nil report; got %+v", rep)
	}
	msg := err.Error()
	for _, want := range []string{
		"paged",                                  // cursor offender named
		"cursor set",                             // cursor offender's clause
		"mismatch",                               // value offender named
		"planner=500",                            // value offender's planner value
		"forced=250",                             // shared forced value
		"conflicts with planner-chosen plans on", // whole-run wrapper text
	} {
		if !strings.Contains(msg, want) {
			t.Errorf("mixed-conflict error missing %q: %s", want, msg)
		}
	}
}
