package harness

// Batch stub invoker + fixture builders for the batch seam. Batch analogue of the old per-question stubPlanner:
// an in-process BatchInvoker whose Invoke() writes a preconfigured
// output file (or simulates failure) so batch_test.go and e2e_test.go
// can drive the seam through every failure case without dialing
// claude.
//
// Design goals:
//
//   - Parameterizable per case. Callers configure the stub with a set
//     of BatchStubEntry values (or one of the abort-mode toggles) and
//     the invoker faithfully produces the corresponding on-disk output
//     the seam will then classify.
//
//   - Manifest-driven. Designated invocations are composed
//     verbatim from loaded-Manifest values — Slack IDs, names, ts —
//     via the helpers below (channelID, userID, channelName, userName).
//     No hardcoded rosters, no baked ts literals.
//
//   - Designations are STRINGS. Each stub entry's Invocation is ONE
//     verbatim `recall query ...` command-line string, exactly as an
//     agent would type it into Bash. The stub never emits JSON argv
//     arrays — pinned contract.
//
//   - Fixture coverage. Package-level constructors cover every case
//     enumerated by the ticket:
//       * well-formed, --json present, scope/author by manifest ID vs
//         name, unknown scope/author, non-browse empty text
//       * a --filter designation (once "unmapped by design", now mapped
//         and graded OK)
//       * missing an ID (short), malformed entry, no designation,
//         duplicate designation, zero designations, unmatched extra ID
//       * invoker returns error, simulated timeout (blocks until ctx
//         cancel), writes no output file, writes garbage
//
//   - Task B builds `batch_test.go` cases on this stub's configuration
//     surface. Assertions on outcomes live there, not here — this file
//     only proves the stub satisfies the seam via one smoke round-trip.
//
// This file is `_test.go` so the stub never ships in the production
// binary but is visible to any test in package harness.

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/test/eval/corpusfmt"
)

// -----------------------------------------------------------------------------
// Stub invoker
// -----------------------------------------------------------------------------

// stubBatchInvoker is a BatchInvoker for tests. Its Invoke() writes a
// caller-configured output file — or simulates one of the
// whole-batch abort conditions — and then returns.
//
// Exactly one of the failure-mode fields should be set; when none are,
// Invoke() JSON-encodes Entries into outputPath and returns nil. The
// stub does not consult inputPath: correlation is driven off the query
// ID list handed to Acquire, and the stub's job is only to produce the
// contracted output shape.
type stubBatchInvoker struct {
	// name backs BatchInvoker.Name(); the seam surfaces it as
	// Report.PlannerBackend. Default "stub" via newStubBatchInvoker.
	name string

	// Entries is the results array serialized when no abort-mode field
	// is set. Order is preserved verbatim (the seam correlates by ID so
	// order is semantic-free, but this lets tests assert
	// order-independence explicitly).
	Entries []BatchOutputEntry

	// ExtraTopLevel, when non-nil, is merged into the top-level output
	// JSON object alongside "results". Lets fixtures assert the seam
	// tolerates unknown top-level keys (BatchSeam.Acquire falls back to
	// a permissive Unmarshal on unknown-field failure).
	ExtraTopLevel map[string]any

	// RawOutput, when non-empty, is written to outputPath verbatim,
	// bypassing Entries / ExtraTopLevel entirely. Used for the "writes
	// garbage" case (non-JSON bytes) and to test malformed-JSON aborts.
	RawOutput []byte

	// SkipOutput, when true, returns nil without writing any output
	// file. Drives the ErrBatchOutputMissing abort.
	SkipOutput bool

	// InvokeErr, when non-nil, is returned from Invoke() before any
	// output is written. Drives the ErrBatchInvokerFailed abort. If both
	// InvokeErr and BlockUntilCancel are set, InvokeErr wins.
	InvokeErr error

	// BlockUntilCancel, when true, blocks until ctx.Done() then returns
	// ctx.Err(). Drives the ErrBatchTimeout abort (the seam owns the
	// context deadline via BatchSeam.Timeout).
	BlockUntilCancel bool

	// LastInputPath / LastOutputPath / Invocations record the invoker
	// call for tests that want to assert the seam actually called
	// through (e.g. Task B's PlannerName smoke test). Populated even on
	// simulated-failure paths.
	LastInputPath  string
	LastOutputPath string
	Invocations    int

	// BeforeInvoke varies a sequence of fresh planning passes. Called after
	// recording the call and paths, before applying the configured outcome.
	BeforeInvoke func(*stubBatchInvoker)

	// RunReport is returned for this call, including simulated failures so
	// callers can verify aborts discard metadata. BeforeInvoke may vary it.
	RunReport PlannerRunReport
}

// newStubBatchInvoker constructs a stub with default name "stub" and
// no configured behavior — a bare stub returns an empty results array
// (which the seam classifies as ErrBatchZeroDesignations). Tests should
// then set Entries or one of the abort-mode fields before calling
// BatchSeam.Acquire.
func newStubBatchInvoker() *stubBatchInvoker {
	return &stubBatchInvoker{name: "stub"}
}

// Name satisfies BatchInvoker.
func (s *stubBatchInvoker) Name() string {
	if s.name == "" {
		return "stub"
	}
	return s.name
}

// Invoke satisfies BatchInvoker. Records the call, then routes on the
// configured failure-mode fields, otherwise writes Entries as the
// pinned {results:[...]} shape.
func (s *stubBatchInvoker) Invoke(ctx context.Context, inputPath, outputPath string) (PlannerRunReport, error) {
	s.Invocations++
	s.LastInputPath = inputPath
	s.LastOutputPath = outputPath
	if s.BeforeInvoke != nil {
		s.BeforeInvoke(s)
	}

	if s.InvokeErr != nil {
		return s.RunReport, s.InvokeErr
	}
	if s.BlockUntilCancel {
		<-ctx.Done()
		return s.RunReport, ctx.Err()
	}
	if s.SkipOutput {
		return s.RunReport, nil
	}
	if len(s.RawOutput) > 0 {
		return s.RunReport, os.WriteFile(outputPath, s.RawOutput, 0o644)
	}

	// Compose the output JSON. Use a map when ExtraTopLevel is set so
	// unknown top-level keys land at the same level as "results".
	if len(s.ExtraTopLevel) > 0 {
		payload := map[string]any{"results": s.Entries}
		for k, v := range s.ExtraTopLevel {
			if k == "results" {
				continue // never let a caller override the pinned key
			}
			payload[k] = v
		}
		b, err := json.MarshalIndent(payload, "", "  ")
		if err != nil {
			return s.RunReport, err
		}
		return s.RunReport, os.WriteFile(outputPath, append(b, '\n'), 0o644)
	}
	b, err := json.MarshalIndent(BatchOutput{Results: s.Entries}, "", "  ")
	if err != nil {
		return s.RunReport, err
	}
	return s.RunReport, os.WriteFile(outputPath, append(b, '\n'), 0o644)
}

// -----------------------------------------------------------------------------
// Manifest-driven roster lookups
// -----------------------------------------------------------------------------
//
// Every helper below resolves the ID or name off a loaded Manifest so
// fixtures survive corpus regeneration. Callers pass the manifest key
// ("general", "alice"), never the raw ID/name.

// channelID returns the manifest ID for the named channel key. Fails
// the test hard if the key is not present — a missing key is a fixture
// bug, not a runtime concern.
func channelID(t testing.TB, m *corpusfmt.Manifest, key string) string {
	t.Helper()
	c, ok := m.ChannelByKey(key)
	if !ok {
		t.Fatalf("stub: channel key %q not in manifest", key)
	}
	return c.ID
}

// channelName returns the manifest Name for the named channel key.
func channelName(t testing.TB, m *corpusfmt.Manifest, key string) string {
	t.Helper()
	c, ok := m.ChannelByKey(key)
	if !ok {
		t.Fatalf("stub: channel key %q not in manifest", key)
	}
	return c.Name
}

// userID returns the manifest ID for the named user key.
func userID(t testing.TB, m *corpusfmt.Manifest, key string) string {
	t.Helper()
	u, ok := m.UserByKey(key)
	if !ok {
		t.Fatalf("stub: user key %q not in manifest", key)
	}
	return u.ID
}

// userName returns the manifest Name for the named user key.
func userName(t testing.TB, m *corpusfmt.Manifest, key string) string {
	t.Helper()
	u, ok := m.UserByKey(key)
	if !ok {
		t.Fatalf("stub: user key %q not in manifest", key)
	}
	return u.Name
}

// -----------------------------------------------------------------------------
// Invocation-string builders (manifest-driven)
// -----------------------------------------------------------------------------

// wellFormedBrowseInvocation composes a browse-mode `recall query`
// command using scope + author resolved from the manifest by KEY. The
// returned string is exactly what an agent would type into Bash — no
// argv arrays, no normalization.
//
// text is the agent-authored query text (empty for pure browse). The
// invocation deliberately does NOT include --state-dir: a
// stray --state-dir is a capture parse error; the harness wrapper
// injects the state directory out-of-band. The `_ stateDir` parameter
// is kept in the signature for symmetry with the batch input file
// contract (where state_dir IS baked in) and for future flag additions.
func wellFormedBrowseInvocation(t testing.TB, m *corpusfmt.Manifest, _ string, text, scopeKey, authorKey string) string {
	t.Helper()
	parts := []string{"recall", "query"}
	if text != "" {
		parts = append(parts, quoteArg(text))
	}
	if scopeKey != "" {
		parts = append(parts, "--scope", channelName(t, m, scopeKey))
	}
	if authorKey != "" {
		parts = append(parts, "--author", userName(t, m, authorKey))
	}
	return strings.Join(parts, " ")
}

// wellFormedBrowseByID is the counter scope/author supplied
// as manifest IDs rather than names. The capture parser's resolver
// The parser accepts both.
func wellFormedBrowseByID(t testing.TB, m *corpusfmt.Manifest, _ string, text, scopeKey, authorKey string) string {
	t.Helper()
	parts := []string{"recall", "query"}
	if text != "" {
		parts = append(parts, quoteArg(text))
	}
	if scopeKey != "" {
		parts = append(parts, "--scope", channelID(t, m, scopeKey))
	}
	if authorKey != "" {
		parts = append(parts, "--author", userID(t, m, authorKey))
	}
	return strings.Join(parts, " ")
}

// withJSON returns cmd with a trailing `--json` flag appended. The
// capture parser silently strips --json (pinned contract): it
// leaves no trace on the resulting Plan.
func withJSON(cmd string) string {
	return cmd + " --json"
}

// unknownScopeInvocation builds a well-formed shell string that names a
// scope value that resolves to neither a manifest name nor an ID — the
// unknown-scope per-question F class.
func unknownScopeInvocation(bogus string) string {
	return fmt.Sprintf("recall query --scope %s", bogus)
}

// unknownAuthorInvocation is the author-side counterpart.
func unknownAuthorInvocation(bogus string) string {
	return fmt.Sprintf("recall query --author %s", bogus)
}

// nonBrowseEmptyTextInvocation is the case where the agent
// designated a search with no scope, no author, and no query text — a
// bare `recall query`. The parser accepts the argv but the seam /
// grader treat it as non-browse-with-empty-text.
func nonBrowseEmptyTextInvocation() string {
	return "recall query"
}

// filterFlagInvocation builds a shell string using the --filter flag
// (`--filter starred`). Since this is a fully mapped, well-formed
// designation: the seam grades it OK with the filter on the Plan. It is
// the batch-layer regression fixture for the four flags that were once
// "unmapped by design" and auto-F'd.
func filterFlagInvocation(t testing.TB, m *corpusfmt.Manifest, scopeKey string) string {
	t.Helper()
	return fmt.Sprintf("recall query --scope %s --filter starred",
		channelName(t, m, scopeKey))
}

// malformedInvocation builds a shell string that cannot be tokenized
// (unterminated single quote) — drives BatchFailParseError without
// depending on any Manifest value.
func malformedInvocation() string {
	return "recall query --scope 'unterminated"
}

// quoteArg wraps s in single quotes if it contains whitespace or shell
// metacharacters; otherwise returns it as-is. Keeps composed invocation
// strings copy-pasteable while remaining tokenizable.
func quoteArg(s string) string {
	if s == "" {
		return "''"
	}
	if strings.ContainsAny(s, " \t\"'\\|&;<>()$`*?[]{}#") {
		// single-quote and escape any embedded single quotes
		return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
	}
	return s
}

// -----------------------------------------------------------------------------
// Entry-shape helpers (for fixture assembly by ID)
// -----------------------------------------------------------------------------

// designatedEntry pairs an input query ID with a composed invocation
// string. The most common fixture building block.
func designatedEntry(id, invocation string) BatchOutputEntry {
	return BatchOutputEntry{ID: id, Invocation: invocation}
}

// noDesignationEntry is an entry present in the output but carrying an
// empty invocation — the "prose answer" per-question F class.
func noDesignationEntry(id string) BatchOutputEntry {
	return BatchOutputEntry{ID: id, Invocation: ""}
}

// unmatchedEntry names an ID that does NOT appear in the input query
// list — the seam ignores and logs it.
func unmatchedEntry(invocation string) BatchOutputEntry {
	return BatchOutputEntry{ID: "not-a-real-query-id", Invocation: invocation}
}

// -----------------------------------------------------------------------------
// Smoke test — proves the stub satisfies the seam
// -----------------------------------------------------------------------------

// TestBatchStubSmoke is the minimal round-trip proof required by this
// subtask: build a well-formed designation for one query, run it
// through BatchSeam.Acquire, and confirm the outcome is OK with the
// verbatim RawInvocation preserved. Exhaustive per-case assertions are
// deferred to Task B's batch_test.go — this test only guarantees the
// stub compiles against the seam and the helper wiring works.
func TestBatchStubSmoke(t *testing.T) {
	m := testManifest()

	stateDir := filepath.Join(t.TempDir(), "state")
	inputPath := filepath.Join(t.TempDir(), "in.json")
	outputPath := filepath.Join(t.TempDir(), "out.json")

	queries := []Query{{
		ID:       "q-food-01",
		Question: "who was grilling pork chops",
		Category: "browse",
		Expected: Expected{Kind: "content_check", MustContain: []string{"pork"}},
	}}

	inv := wellFormedBrowseInvocation(t, m, stateDir, "pork chops", "food", "bob")
	stub := newStubBatchInvoker()
	stub.Entries = []BatchOutputEntry{designatedEntry("q-food-01", inv)}

	seam := &BatchSeam{
		Invoker:      stub,
		Timeout:      5 * time.Second,
		StateDir:     stateDir,
		ConceptsPath: filepath.Join(t.TempDir(), "concepts.json"),
	}

	if got := seam.PlannerName(); got != "stub" {
		t.Fatalf("PlannerName = %q, want %q", got, "stub")
	}

	outcomes, _, err := seam.Acquire(context.Background(), queries, m, inputPath, outputPath)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if len(outcomes) != 1 {
		t.Fatalf("outcomes = %d, want 1", len(outcomes))
	}
	o := outcomes[0]
	if !o.OK {
		t.Fatalf("outcome not OK: FailClass=%q Err=%q", o.FailClass, o.Err)
	}
	if o.QueryID != "q-food-01" {
		t.Fatalf("QueryID = %q, want q-food-01", o.QueryID)
	}
	if o.RawInvocation != inv {
		t.Fatalf("RawInvocation not preserved verbatim:\n got: %q\nwant: %q", o.RawInvocation, inv)
	}
	if stub.Invocations != 1 {
		t.Fatalf("stub Invocations = %d, want 1", stub.Invocations)
	}
	if stub.LastInputPath != inputPath || stub.LastOutputPath != outputPath {
		t.Fatalf("stub did not observe seam-chosen paths: in=%q out=%q",
			stub.LastInputPath, stub.LastOutputPath)
	}

	// Sanity: the input file the seam wrote is on disk with the pinned
	// shape. Task B builds richer assertions on this — here we just
	// confirm it exists and decodes.
	raw, err := os.ReadFile(inputPath)
	if err != nil {
		t.Fatalf("read input file: %v", err)
	}
	var in BatchInput
	if err := json.Unmarshal(raw, &in); err != nil {
		t.Fatalf("decode input file: %v", err)
	}
	if len(in.Questions) != 1 || in.Questions[0].ID != "q-food-01" {
		t.Fatalf("input questions = %+v, want single q-food-01", in.Questions)
	}
	if in.OutputFile != outputPath {
		t.Fatalf("input.OutputFile = %q, want %q", in.OutputFile, outputPath)
	}
}

// enforce compile-time that the stub satisfies BatchInvoker.
var _ BatchInvoker = (*stubBatchInvoker)(nil)
