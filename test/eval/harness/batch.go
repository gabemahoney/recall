package harness

// Batch planner seam (SRD SR-1.2/1.3, SR-3.1, SR-6, SR-7, SR-11.1,
// SR-12.1). Replaces the per-question Planner.PlanQuery loop with a
// single up-front acquisition: write ONE input file describing the
// entire question set + workspace roster, hand it to an injected
// skill invoker, then read/parse the invoker's output file and
// correlate designated `recall query ...` invocations back to each
// question ID.
//
// This file owns four concerns:
//
//   1. BuildBatchInput / WriteBatchInput — the pinned input JSON:
//      {questions, channels, users, workspace, time_range, today,
//       state_dir, env, output_file, output_contract}. The
//      Kind=="channel" DM-exclusion filter is RE-IMPLEMENTED here;
//      the legacy planner prompt that originally owned this filter
//      has been deleted. Roster entries carry name+ID only — no
//      About/Persona.
//      The output_contract is prose only: no flag references, no
//      example recall command, no CLI usage text of any kind. This
//      keeps SR-1.5 (agent authors the argv from workspace context)
//      honest.
//
//   2. BatchInvoker — the injected seam. Context-aware, input path +
//      output path in, error out. Its Name() feeds
//      Report.PlannerBackend without any per-question call (SR-3.1).
//      In this Epic the only implementation is a test stub; the real
//      claude-CLI invoker lands in Epic t1.ou8.y2 and must NOT add a
//      second timeout.
//
//   3. BatchSeam — owns the acquisition flow. Applies the SR-11.1
//      whole-batch deadline (tunable Timeout field, default 15 min),
//      invokes the seam exactly once, reads the output file, and
//      correlates by ID. Timeout ownership lives HERE so it is
//      hermetically testable with the stub.
//
//   4. Output correlation + failure classification (SR-6, SR-7). Per
//      question: either a successful Plan (from ParseInvocation in
//      capture.go, called byte-for-byte on the designated string) plus
//      the verbatim raw_invocation string, or ONE of the distinguishable
//      per-question failure classes with a stable error prefix.
//      Whole-batch aborts (invoker error, timeout, output missing,
//      output wholly unparseable, ZERO designations across ALL IDs)
//      short-circuit acquisition with a distinct sentinel error and
//      never fall back to another planner.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/gabemahoney/recall/test/eval/corpusfmt"
)

// DefaultBatchTimeout is the SR-11.1 whole-batch deadline applied when
// BatchSeam.Timeout is zero. Tunable per seam instance.
const DefaultBatchTimeout = 15 * time.Minute

// -----------------------------------------------------------------------------
// Input file schema (pinned by Epic t1.ou8.1a)
// -----------------------------------------------------------------------------

// BatchInput is the JSON written to the input file the skill reads.
// The field set and spellings are the pinned cross-epic contract with
// Epic t1.ou8.y2's SKILL.md — do not rename or reorder without an
// amendment.
type BatchInput struct {
	Questions      []BatchQuestion `json:"questions"`
	Channels       []RosterEntry   `json:"channels"`
	Users          []RosterEntry   `json:"users"`
	Workspace      string          `json:"workspace"`
	TimeRange      BatchTimeRange  `json:"time_range"`
	Today          string          `json:"today"`
	StateDir       string          `json:"state_dir"`
	Env            BatchEnv        `json:"env"`
	OutputFile     string          `json:"output_file"`
	OutputContract string          `json:"output_contract"`
}

// BatchQuestion pairs a stable eval query ID with its natural-language
// text. IDs match the eval queries.yaml IDs so the correlator can
// route designations back to Runner rows.
type BatchQuestion struct {
	ID   string `json:"id"`
	Text string `json:"text"`
}

// RosterEntry is one workspace name/ID pair — the sanctioned
// workspace knowledge the skill needs to author scope/author values.
// Name+ID only: About/Persona are deliberately withheld (pinned).
type RosterEntry struct {
	Name string `json:"name"`
	ID   string `json:"id"`
}

// BatchTimeRange bounds the corpus (RFC3339 dates).
type BatchTimeRange struct {
	Start string `json:"start"`
	End   string `json:"end"`
}

// BatchEnv is the fake-tier environment the invocations MUST run
// under. The values are baked into the input so the skill can echo
// them literally into the argv it authors.
type BatchEnv struct {
	RecallEmbedder         string `json:"RECALL_EMBEDDER"`
	RecallFakeConceptTable string `json:"RECALL_FAKE_CONCEPT_TABLE"`
}

// outputContractProse describes the pinned output shape without any
// flag references, invocation examples, or CLI usage text. The skill
// authors argv from the roster + question, not from a cheat sheet
// embedded in the input file (SR-1.5).
const outputContractProse = "Write a single JSON object to the file named by output_file. " +
	"It must have exactly one top-level key, \"results\", whose value is an array. " +
	"Each element is an object with two string fields: \"id\" (matching one of the input question ids) and " +
	"\"invocation\" (one verbatim command-line string designating the search you chose for that question, " +
	"exactly as you would type it into a shell prompt). " +
	"Every input question id must appear exactly once. " +
	"Do not include additional keys, comments, or prose outside the JSON object."

// BuildBatchInput assembles the pinned BatchInput from the (already
// -query-filtered) query list plus workspace context. The roster
// Kind=="channel" DM-exclusion filter is applied here — DMs never
// appear in the rendered roster. name+ID only.
//
// Callers must supply already-absolute, whitespace-free paths for
// stateDir, conceptsPath, and outputFile (Epic t1.ou8.y2 permission
// model requires all three to sit under the repo root).
func BuildBatchInput(queries []Query, m *corpusfmt.Manifest, stateDir, conceptsPath, outputFile string) BatchInput {
	in := BatchInput{
		Workspace: m.Workspace,
		TimeRange: BatchTimeRange{
			Start: m.TimeRange.Start.Format("2006-01-02"),
			End:   m.TimeRange.End.Format("2006-01-02"),
		},
		Today:    m.TimeRange.End.Format("2006-01-02"),
		StateDir: stateDir,
		Env: BatchEnv{
			RecallEmbedder:         "fake",
			RecallFakeConceptTable: conceptsPath,
		},
		OutputFile:     outputFile,
		OutputContract: outputContractProse,
	}
	in.Questions = make([]BatchQuestion, 0, len(queries))
	for _, q := range queries {
		in.Questions = append(in.Questions, BatchQuestion{ID: q.ID, Text: q.Question})
	}
	// Initialize roster slices so zero-entry manifests marshal as
	// "channels": [] / "users": [] rather than null — the pinned
	// output schema is array-typed.
	in.Channels = make([]RosterEntry, 0, len(m.Channels))
	in.Users = make([]RosterEntry, 0, len(m.Users))
	// Roster: DMs are never ingested, so DMs are never offered to the
	// skill. This filter is RE-IMPLEMENTED here; the legacy planner
	// prompt that originally owned it has been deleted.
	for _, c := range m.Channels {
		if c.Kind != "channel" {
			continue
		}
		in.Channels = append(in.Channels, RosterEntry{Name: c.Name, ID: c.ID})
	}
	for _, u := range m.Users {
		in.Users = append(in.Users, RosterEntry{Name: u.Name, ID: u.ID})
	}
	return in
}

// WriteBatchInput encodes the BatchInput JSON and writes it to path.
// The written path must be absolute and whitespace-free; the caller
// picks it, this function does not validate the location.
func WriteBatchInput(in BatchInput, path string) error {
	b, err := json.MarshalIndent(in, "", "  ")
	if err != nil {
		return fmt.Errorf("harness: marshal batch input: %w", err)
	}
	if err := os.WriteFile(path, append(b, '\n'), 0o644); err != nil {
		return fmt.Errorf("harness: write batch input: %w", err)
	}
	return nil
}

// -----------------------------------------------------------------------------
// Output file schema
// -----------------------------------------------------------------------------

// BatchOutput mirrors the pinned output file shape:
// {results:[{id, invocation}]}. `invocation` is ONE verbatim command
// string per query ID — the batch seam never tokenizes or normalizes
// it before handing it to the capture parser.
type BatchOutput struct {
	Results []BatchOutputEntry `json:"results"`
}

// BatchOutputEntry is one designated invocation keyed by input query ID.
type BatchOutputEntry struct {
	ID         string `json:"id"`
	Invocation string `json:"invocation"`
}

// -----------------------------------------------------------------------------
// Invoker seam
// -----------------------------------------------------------------------------

// BatchInvoker is the SR-3.1 injected seam. Implementations write the
// output file at outputPath given the input at inputPath. In this Epic
// the only implementation is a test stub; Epic t1.ou8.y2 supplies the
// live claude-CLI invoker.
//
// The invoker MUST honor ctx cancellation. It MUST NOT apply its own
// whole-batch timeout — the BatchSeam owns that (SR-11.1, pinned).
type BatchInvoker interface {
	// Invoke runs the skill once. On success the output file at
	// outputPath is present and readable; on error the returned error
	// is surfaced verbatim as the SR-7 invoker-error abort.
	Invoke(ctx context.Context, inputPath, outputPath string) error
	// Name identifies the backend for Report.PlannerBackend, replacing
	// the per-question Planner.Name() call (SR-3.1).
	Name() string
}

// -----------------------------------------------------------------------------
// Per-question outcome shape (Task B consumes this)
// -----------------------------------------------------------------------------

// BatchOutcome is the per-question result of ID correlation. Exactly
// one of {OK, FailClass != ""} is set. When OK is true Plan is the
// parsed capture and RawInvocation is the verbatim designated string.
// When OK is false FailClass names the SR-6 per-question failure and
// Err carries the distinguishable error string.
//
// RawInvocation is recorded verbatim for EVERY question that had a
// designation, INCLUDING those graded F on parse-error or
// unmapped-flag (pinned: raw_invocation coexists with the resolved
// argv for post-mortem inspection).
type BatchOutcome struct {
	QueryID       string
	OK            bool
	Plan          Plan
	RawInvocation string
	UnmappedFlag  string
	FailClass     BatchFailClass
	Err           string
}

// BatchFailClass enumerates the SR-6 per-question failure classes.
// Each maps to a distinct error-string prefix so downstream reporting
// can distinguish them without string sniffing beyond the prefix.
type BatchFailClass string

const (
	// BatchFailNone: the question has a designation that parsed cleanly.
	BatchFailNone BatchFailClass = ""
	// BatchFailMissingEntry: no output entry exists for this input ID
	// at all (skill omitted it).
	BatchFailMissingEntry BatchFailClass = "missing-entry"
	// BatchFailNoDesignation: an entry exists but its invocation is
	// empty or missing (skill produced a prose answer, not a designation).
	BatchFailNoDesignation BatchFailClass = "no-designation"
	// BatchFailDuplicateDesignation: more than one output entry
	// designates the same ID (SR-1.5 exactly-one violation).
	BatchFailDuplicateDesignation BatchFailClass = "duplicate-designation"
	// BatchFailParseError: the capture parser rejected the designated
	// string (CaptureParseError).
	BatchFailParseError BatchFailClass = "parse-error"
	// BatchFailUnmappedFlag: the designated string used one of the
	// SR-4.3 unmapped-by-design flags (CaptureUnmappedFlag).
	BatchFailUnmappedFlag BatchFailClass = "unmapped-flag"
)

// Per-question error string prefixes — stable so tests and Task B can
// route on class without re-classifying.
const (
	errPrefixMissingEntry         = "batch: no output entry for query id"
	errPrefixNoDesignation        = "batch: no designation for query id"
	errPrefixDuplicateDesignation = "batch: duplicate designation for query id"
	errPrefixParseError           = "batch: parse error for query id"
	errPrefixUnmappedFlag         = "batch: unmapped-by-design flag for query id"
)

// -----------------------------------------------------------------------------
// Whole-batch abort errors (SR-7)
// -----------------------------------------------------------------------------

// Sentinel errors for the SR-7 whole-batch abort conditions. Each is a
// distinct value so callers can errors.Is() to route without string
// matching. Acquisition returns one of these (wrapped) instead of any
// partial outcome set — no fallback exists.
var (
	// ErrBatchInvokerFailed: the injected invoker returned a non-nil
	// error. The underlying error is wrapped for context.
	ErrBatchInvokerFailed = errors.New("batch: invoker failed")
	// ErrBatchTimeout: the whole-batch deadline (BatchSeam.Timeout,
	// default DefaultBatchTimeout) fired before the invoker returned.
	ErrBatchTimeout = errors.New("batch: whole-batch timeout")
	// ErrBatchOutputMissing: the invoker returned success but the
	// output file does not exist at the configured path.
	ErrBatchOutputMissing = errors.New("batch: output file missing")
	// ErrBatchOutputUnparseable: the output file exists but is not
	// valid JSON, or its top-level shape lacks the "results" array.
	ErrBatchOutputUnparseable = errors.New("batch: output file unparseable")
	// ErrBatchZeroDesignations: the output parsed cleanly but ZERO
	// entries carry a non-empty invocation across ALL IDs — a
	// count-based misconfiguration signal. Partial designation is NOT
	// this class; it flows to per-question BatchFailNoDesignation.
	ErrBatchZeroDesignations = errors.New("batch: zero designated invocations across all query ids")
)

// -----------------------------------------------------------------------------
// BatchSeam: acquisition flow
// -----------------------------------------------------------------------------

// BatchSeam owns the SR-3.1 single-invocation acquisition. Callers
// (Task B's runner cutover) construct one, then call Acquire with the
// filtered query list, the loaded manifest, and the pre-chosen input
// and output paths.
//
// Timeout is the SR-11.1 whole-batch deadline. Zero means
// DefaultBatchTimeout. The value is tunable per seam instance — the
// real invoker (Epic t1.ou8.y2) must not add a second timeout.
//
// StateDir and ConceptsPath are baked into the input file as
// INFORMATIONAL context only — they record where the eval's state and
// concept table live, enforced out-of-band by the PATH-shadowing
// wrapper and its fake-tier env. The skill's authored invocations must
// NEVER echo them (no --state-dir, no RECALL_FAKE_CONCEPT_TABLE): the
// capture layer rejects a stray --state-dir as a parse error, and the
// wrapper injects storage/env isolation on the skill's behalf. Log is
// the harness log sink for non-fatal notes (e.g., unmatched output
// IDs); nil means discard.
type BatchSeam struct {
	Invoker      BatchInvoker
	Timeout      time.Duration
	StateDir     string
	ConceptsPath string
	Log          io.Writer
}

// PlannerName exposes the invoker's Name() for Report.PlannerBackend
// without any per-question call. Panics if Invoker is nil — a
// misconfigured seam is a programmer error, not a runtime failure.
func (s *BatchSeam) PlannerName() string {
	return s.Invoker.Name()
}

// Acquire runs the SR-3.1 up-front batch: writes the input file at
// inputPath, invokes the seam exactly once under the whole-batch
// deadline, reads the output at outputPath, and correlates by ID.
//
// Returns:
//   - outcomes: one BatchOutcome per input query, in queries order,
//     covering every ID exactly once. Empty on whole-batch abort.
//   - err: nil on successful acquisition (including per-question
//     failures — those live INSIDE outcomes); non-nil only for
//     SR-7 whole-batch aborts, always one of the Err* sentinels
//     (wrapped with fmt.Errorf %w). Never a partial outcome set.
//
// The caller (Task B) still owns writing/cleaning the temp paths.
func (s *BatchSeam) Acquire(ctx context.Context, queries []Query, m *corpusfmt.Manifest, inputPath, outputPath string) ([]BatchOutcome, error) {
	in := BuildBatchInput(queries, m, s.StateDir, s.ConceptsPath, outputPath)
	if err := WriteBatchInput(in, inputPath); err != nil {
		return nil, err
	}

	timeout := s.Timeout
	if timeout <= 0 {
		timeout = DefaultBatchTimeout
	}
	invokeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	invokeErr := s.Invoker.Invoke(invokeCtx, inputPath, outputPath)

	// Classify whole-batch aborts in priority order. Deadline check
	// FIRST (an invoker that returned ctx.Err() should surface as a
	// timeout abort, not a generic invoker error). The parent context
	// being canceled independently still routes through the invoker
	// error path — callers cancel the parent when they want to stop.
	if invokeErr != nil {
		if deadlineFired(invokeCtx) {
			return nil, fmt.Errorf("%w: after %s: %v", ErrBatchTimeout, timeout, invokeErr)
		}
		return nil, fmt.Errorf("%w: %v", ErrBatchInvokerFailed, invokeErr)
	}
	// Invoker reported success but the deadline still could have
	// fired — treat that as a timeout abort regardless.
	if deadlineFired(invokeCtx) {
		return nil, fmt.Errorf("%w: after %s", ErrBatchTimeout, timeout)
	}

	raw, err := os.ReadFile(outputPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, fmt.Errorf("%w: %s", ErrBatchOutputMissing, outputPath)
		}
		return nil, fmt.Errorf("%w: read %s: %v", ErrBatchOutputUnparseable, outputPath, err)
	}

	// Tolerate unknown top-level fields — the pinned schema is two
	// known keys but future SKILL.md additions can extend the object
	// without breaking the seam.
	var out BatchOutput
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("%w: decode %s: %v", ErrBatchOutputUnparseable, outputPath, err)
	}
	if out.Results == nil {
		return nil, fmt.Errorf("%w: %s: missing \"results\" array", ErrBatchOutputUnparseable, outputPath)
	}

	// Count designated entries across ALL output IDs. Zero is the
	// SR-7 misconfiguration abort; >=1 lets per-question correlation
	// classify each ID individually.
	designated := 0
	for _, e := range out.Results {
		if e.Invocation != "" {
			designated++
		}
	}
	if designated == 0 {
		return nil, fmt.Errorf("%w: %s", ErrBatchZeroDesignations, outputPath)
	}

	return s.correlate(queries, out), nil
}

// deadlineFired reports whether ctx's deadline has passed. Distinct
// from ctx.Err() so we can classify invoker errors that came back
// wrapping ctx.DeadlineExceeded.
func deadlineFired(ctx context.Context) bool {
	dl, ok := ctx.Deadline()
	if !ok {
		return false
	}
	return !time.Now().Before(dl)
}

// correlate matches output entries against the input query IDs and
// produces one BatchOutcome per query in input order. Correlation is
// by ID only — the output file's entry order is irrelevant to the
// result (order-independence, pinned).
//
// Rules:
//   - No output entry with this ID → BatchFailMissingEntry.
//   - Exactly one entry with empty Invocation → BatchFailNoDesignation.
//   - Two or more entries for the same ID → BatchFailDuplicateDesignation
//     for that ID regardless of any individual entry's content
//     (SR-1.5 exactly-one; ambiguity is not resolvable).
//   - Exactly one entry with a non-empty Invocation → hand the string
//     byte-for-byte to ParseInvocation and route on its class:
//     CaptureOK           → BatchOutcome{OK:true, Plan, RawInvocation}
//     CaptureParseError   → BatchFailParseError (RawInvocation kept)
//     CaptureUnmappedFlag → BatchFailUnmappedFlag (RawInvocation kept)
//
// Output IDs that match no input query are ignored and noted via
// s.Log (never fatal — SR-12.1).
func (s *BatchSeam) correlate(queries []Query, out BatchOutput) []BatchOutcome {
	// Bucket output entries by ID.
	byID := map[string][]BatchOutputEntry{}
	for _, e := range out.Results {
		byID[e.ID] = append(byID[e.ID], e)
	}

	// Note unmatched output IDs (log-only).
	if s.Log != nil {
		inputIDs := map[string]struct{}{}
		for _, q := range queries {
			inputIDs[q.ID] = struct{}{}
		}
		for id := range byID {
			if _, ok := inputIDs[id]; !ok {
				fmt.Fprintf(s.Log, "  batch: ignoring unmatched output id %q\n", id)
			}
		}
	}

	outcomes := make([]BatchOutcome, 0, len(queries))
	for _, q := range queries {
		outcomes = append(outcomes, classifyOne(q.ID, byID[q.ID]))
	}
	return outcomes
}

// classifyOne turns the (possibly empty, possibly multi-entry) bucket
// for one input ID into a BatchOutcome. Pure so tests can drive it
// directly.
func classifyOne(queryID string, entries []BatchOutputEntry) BatchOutcome {
	switch {
	case len(entries) == 0:
		return BatchOutcome{
			QueryID:   queryID,
			FailClass: BatchFailMissingEntry,
			Err:       fmt.Sprintf("%s %q", errPrefixMissingEntry, queryID),
		}
	case len(entries) > 1:
		return BatchOutcome{
			QueryID:   queryID,
			FailClass: BatchFailDuplicateDesignation,
			Err:       fmt.Sprintf("%s %q (%d entries)", errPrefixDuplicateDesignation, queryID, len(entries)),
		}
	}
	e := entries[0]
	if e.Invocation == "" {
		return BatchOutcome{
			QueryID:   queryID,
			FailClass: BatchFailNoDesignation,
			Err:       fmt.Sprintf("%s %q", errPrefixNoDesignation, queryID),
		}
	}
	// Byte-for-byte to the capture parser. RawInvocation is kept on
	// every non-empty designation, including F-graded classes.
	cr := ParseInvocation(e.Invocation)
	switch cr.Class {
	case CaptureOK:
		return BatchOutcome{
			QueryID:       queryID,
			OK:            true,
			Plan:          cr.Plan,
			RawInvocation: e.Invocation,
		}
	case CaptureUnmappedFlag:
		return BatchOutcome{
			QueryID:       queryID,
			RawInvocation: e.Invocation,
			UnmappedFlag:  cr.UnmappedFlag,
			FailClass:     BatchFailUnmappedFlag,
			Err:           fmt.Sprintf("%s %q: %s", errPrefixUnmappedFlag, queryID, cr.UnmappedFlag),
		}
	default: // CaptureParseError
		return BatchOutcome{
			QueryID:       queryID,
			RawInvocation: e.Invocation,
			FailClass:     BatchFailParseError,
			Err:           fmt.Sprintf("%s %q: %s", errPrefixParseError, queryID, cr.Err),
		}
	}
}
