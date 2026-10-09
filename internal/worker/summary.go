package worker

// SummaryWorker + one-shot topic-summary generator (E8 Task 3, SR-3.3,
// SR-9). Drains coretype.PendingSummary rows enqueued by WriteChunk,
// generates a one-line topic summary via the schema-constrained
// llm.Client, and persists it onto the chunk row via
// store.UpdateChunkTopicSummary.
//
// # Lifecycle discipline
//
// Structurally isomorphic to ChunkWorker (chunk.go) and the embed
// Worker (embed.go): Options struct, New*, Start/Stop/Drain/DrainN/
// ProcessOne, in-memory exponential backoff, RequeueInProgress on
// Start-side and Stop-side unwind, malformed payload → FailPending,
// deleted/missing chunk → complete-no-op. Repo invariant: keeping the
// three drainers structurally identical means SR-9 crash-safety
// arguments written against the embed worker transfer verbatim.
//
// # Retry policy
//
// Queue-level retry is the ONLY retry surface: the generator performs
// exactly one llm.Complete call per drain attempt and never retries
// in-line (SR-3.2 / llm-package contract); the health breaker's probe
// (below) is the worker's, not the generator's. The worker follows the
// failure policy in retry.go, shared with ChunkWorker. A rejection
// (BackendRejectedRequest with status 400, 413 or 422,
// MalformedResponse — e.g. a summary truncated at summaryMaxTokens)
// counts against the row only when it is the row's own: the chunker
// answers the probe, a re-send of the latest summary request it
// answered. A row with MaxRejectedAttempts of those is marked failed,
// and the chunk keeps no topic summary. A rejection while the chunker
// appears to refuse every request, and any other error (Unreachable,
// any other 4xx such as a wrong endpoint's 404 or a 429, a non-typed
// generator error), is retried without limit. Every retry moves the
// row behind the rest of the queue; failures are logged to
// SummaryOptions.Log.
//
// # Singleton refusal
//
// The generator loads the target chunk row and refuses to invoke the
// LLM when the constituent count is < 2, returning ErrSingletonSummary.
// The SummaryWorker treats that error as a complete-no-op (the row
// moves to 'done' with no side effect) because a singleton pending
// row cannot arise from WriteChunk (which rejects < 2 constituents
// up front) — if we ever see one it is either a manual test poke or
// a corrupted queue entry, and completing the row is the right
// terminal outcome either way. Enforcement lives in the GENERATOR
// (per the ticket) so any future direct caller (a repair tool, a CLI
// regenerate) inherits the same refusal.
//
// # SR-9 isolation
//
// Nothing in this file is imported by internal/core (the imports_test
// pins internal/llm off the query path — this file imports it, which
// is fine because worker/ is already excluded from core's import
// graph). Nothing in this file reads pending_work outside the
// ClaimPending/CompletePending/RetryPendingLast/FailPending/
// RequeueInProgress state machine.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/llm"
	"github.com/gabemahoney/recall/internal/store"
)

// summaryMaxTokens caps the model's response for one-line summaries.
// A one-line topic summary comfortably fits in ~64 tokens; 256 leaves
// slack for GBNF structural overhead without inviting the model into
// paragraph-length territory. PM-locked internal constant — no
// operator knob (mirrors ChunkTimeGapThreshold etc.).
const summaryMaxTokens = 256

// summaryTemperature pins the sampling temperature to zero so a
// re-drain of the same chunk row (WriteChunk rebuild path) produces
// the same summary bytes given the same prompt. Matches
// boundaryTemperature's rationale in boundary.go.
const summaryTemperature float32 = 0

// summaryChunkTextMax bounds the per-chunk text embedded in the
// prompt. A chunk is at most a few dozen items; individual messages
// are already capped by boundaryItemTextMax at chunk assembly time.
// 4096 bytes is roughly the point at which prompt size starts to
// dominate the summariser's decode budget; tail-truncated with an
// ellipsis marker so the prefix survives.
const summaryChunkTextMax = 4096

// ErrSingletonSummary is returned by the generator when the target
// chunk row's constituent count is < 2. Exposed as a typed sentinel so
// callers (SummaryWorker, and any future CLI regenerate path) can
// errors.Is on it without string matching. Enforced by the generator,
// not just the SummaryWorker — the ticket's stale-check amendments
// require the refusal to live in the generator so any direct caller
// inherits it.
var ErrSingletonSummary = errors.New("worker.SummaryGenerator: refusing to summarise singleton chunk (constituent count < 2)")

// errSummaryMalformedPayload is the SummaryWorker's terminal-failure
// sentinel for a pending_summary row whose payload cannot be decoded
// or is missing chunk_id. Same discipline as errMalformedPayload
// (embed) and errChunkMalformedPayload (chunker).
var errSummaryMalformedPayload = errors.New("worker: malformed summary payload")

// SummaryGenerator is the seam SummaryWorker calls per row. Kept as
// an interface so a test can substitute a canned generator without
// touching the llm package, mirroring worker.Resolver in boundary.go.
//
// Generate loads whatever chunk-side data it needs (constituent
// count, chunk text) INSIDE the implementation. Passing chunkID
// keeps the seam tight — the worker does not need to know how the
// generator resolves the row.
type SummaryGenerator interface {
	Generate(ctx context.Context, chunkID int64) (string, error)
}

// LLMSummaryGenerator is the production SummaryGenerator. It reads
// the chunk row via the store, refuses on singletons
// (ErrSingletonSummary), and calls llm.Client.Complete exactly once
// per invocation.
type LLMSummaryGenerator struct {
	store  *store.Store
	client llm.Client
}

// Compile-time proof.
var _ SummaryGenerator = (*LLMSummaryGenerator)(nil)

// NewLLMSummaryGenerator wires a store + llm.Client into a
// SummaryGenerator. Both are required; a nil for either is a
// programmer error the constructor rejects up front (matches the
// NewLLMBoundaryResolver contract).
func NewLLMSummaryGenerator(s *store.Store, client llm.Client) (*LLMSummaryGenerator, error) {
	if s == nil {
		return nil, errors.New("worker.NewLLMSummaryGenerator: Store is required")
	}
	if client == nil {
		return nil, errors.New("worker.NewLLMSummaryGenerator: llm.Client is required")
	}
	return &LLMSummaryGenerator{store: s, client: client}, nil
}

// Generate returns the one-line topic summary for the given chunk id.
//
// Flow:
//  1. Load the chunk projection (text, constituent count).
//  2. Refuse singletons (ErrSingletonSummary).
//  3. Build a deterministic prompt + fixed schema.
//  4. One llm.Complete call, no retries.
//  5. Normalize the response to a single line (newlines → spaces,
//     trim surrounding whitespace, collapse repeated whitespace to
//     one space). Multi-line responses are collapsed rather than
//     rejected because the fake and real backends both promise a
//     one-line-string schema; a stray newline is a transport
//     quirk, not a correctness failure. Empty content post-collapse
//     surfaces as a typed llm.MalformedResponseError from the client
//     path already.
//
// A store.ErrChunkNotFound wraps into itself so the caller can
// errors.Is it and treat the missing chunk as a complete-no-op.
func (g *LLMSummaryGenerator) Generate(ctx context.Context, chunkID int64) (string, error) {
	row, err := g.store.LookupChunkForSummary(ctx, chunkID)
	if err != nil {
		return "", err
	}
	if row.ConstituentCount < 2 {
		return "", fmt.Errorf("chunk %d has %d constituents: %w",
			chunkID, row.ConstituentCount, ErrSingletonSummary)
	}
	prompt := renderSummaryPrompt(row.ChunkText)
	schema := summaryResponseSchema()

	var resp struct {
		Summary string `json:"summary"`
	}
	if err := g.client.Complete(ctx, llm.CompletionRequest{
		Prompt:      prompt,
		Schema:      schema,
		MaxTokens:   summaryMaxTokens,
		Temperature: summaryTemperature,
	}, &resp); err != nil {
		// Propagate untouched: typed llm errors reach the worker, which
		// retries the row, or fails it after repeated rejections.
		return "", err
	}
	return normalizeSummaryLine(resp.Summary), nil
}

// renderSummaryPrompt is a deterministic prompt over the chunk text.
// The preamble is static so llama-server's cache_prompt=true reuses
// the KV cache across a drain burst — same optimisation the boundary
// resolver relies on.
func renderSummaryPrompt(chunkText string) string {
	text := chunkText
	if len(text) > summaryChunkTextMax {
		// Byte-truncate then append ellipsis. Same byte-oriented
		// discipline as renderItemForPrompt in boundary.go.
		text = text[:summaryChunkTextMax] + "..."
	}
	var b strings.Builder
	b.WriteString(summaryPromptPreamble)
	b.WriteString("\n\n---\n")
	b.WriteString(text)
	b.WriteString("\n---\n\n")
	b.WriteString(summaryPromptTrailer)
	return b.String()
}

const summaryPromptPreamble = `You are summarising one chat-conversation chunk.
Read the messages between the --- markers below and produce a SINGLE-LINE
topic summary (no newlines, at most a short sentence) describing what
the conversation is about. Return a JSON object of the form:

  {"summary": "<one-line topic string>"}

The summary MUST be one line — no line breaks, no bullet lists.`

const summaryPromptTrailer = `Return the summary object now.`

// summaryResponseSchema returns the JSON Schema the model's response
// is constrained to. Top-level "summary" property is what the fake
// (internal/llm/fake) sniffs on for ModeSummary dispatch — the schema
// shape is the fake's dispatch axis, so this must stay in sync.
// additionalProperties:false forbids the model from silently smuggling
// extra fields that unmarshal would drop.
func summaryResponseSchema() map[string]any {
	return map[string]any{
		"type": "object",
		"properties": map[string]any{
			"summary": map[string]any{
				"type": "string",
			},
		},
		"required":             []string{"summary"},
		"additionalProperties": false,
	}
}

// normalizeSummaryLine enforces the one-line invariant. Any newline
// (LF, CR, CRLF) collapses to a space; runs of whitespace collapse to
// one space; leading/trailing whitespace trimmed. Documented behaviour
// per the ticket: "enforce/normalize one-line on receipt — reject or
// collapse newlines, your judgment, but document". We collapse rather
// than reject because a rejection would push a well-shaped-but-multi-
// line canned response into the retry loop, and the schema already
// says "string" without a newline restriction the GBNF grammar could
// enforce structurally. Empty result after trimming stays empty — the
// store persists an empty summary and the envelope omits it, which
// matches "no summary generated" rather than silently retrying.
func normalizeSummaryLine(s string) string {
	// Replace any CRLF/CR/LF with a single space, then collapse
	// consecutive whitespace runs.
	s = strings.ReplaceAll(s, "\r\n", " ")
	s = strings.ReplaceAll(s, "\r", " ")
	s = strings.ReplaceAll(s, "\n", " ")
	// Collapse runs of ASCII whitespace to a single space. strings.Fields
	// already splits on unicode whitespace and drops empties.
	return strings.Join(strings.Fields(s), " ")
}

// SummaryOptions configures NewSummaryWorker. Store and Generator are
// required; the rest fall back to Default* constants shared with
// embed.go / chunk.go / retry.go.
type SummaryOptions struct {
	Store     *store.Store
	Generator SummaryGenerator

	PoolSize     int
	BaseBackoff  time.Duration
	MaxBackoff   time.Duration
	PollInterval time.Duration
	Clock        Clock

	// MaxRejectedAttempts is how many attempts of one row may end in a
	// rejection that is the row's own before the row is marked failed
	// (retry.go). Zero uses DefaultMaxRejectedAttempts.
	MaxRejectedAttempts int

	// Log receives the worker's failure lines (retry.go). Nil discards
	// them. Lines are written whole, one Write each, from the pool's
	// goroutines.
	Log io.Writer
}

// SummaryWorker drains coretype.PendingSummary rows and persists
// generated summaries via store.UpdateChunkTopicSummary. Lifecycle
// discipline is intentionally identical to ChunkWorker / Worker (see
// their doc-comments for the shared crash-safety and concurrency
// contract).
type SummaryWorker struct {
	store *store.Store
	gen   SummaryGenerator

	poolSize     int
	baseBackoff  time.Duration
	maxBackoff   time.Duration
	pollInterval time.Duration
	clock        Clock
	maxRejected  int
	log          *failureLog
	health       *backendHealth // the chunker's health breaker (retry.go)

	backoffMu sync.Mutex
	backoff   map[int64]backoffEntry

	lifeMu   sync.Mutex
	started  bool
	stopping chan struct{}
	stopped  chan struct{}
	inFlight map[int64]struct{}
}

// NewSummaryWorker constructs a SummaryWorker. Store and Generator
// are required.
func NewSummaryWorker(opts SummaryOptions) (*SummaryWorker, error) {
	if opts.Store == nil {
		return nil, errors.New("worker.NewSummaryWorker: Store is required")
	}
	if opts.Generator == nil {
		return nil, errors.New("worker.NewSummaryWorker: Generator is required")
	}
	w := &SummaryWorker{
		store:        opts.Store,
		gen:          opts.Generator,
		poolSize:     opts.PoolSize,
		baseBackoff:  opts.BaseBackoff,
		maxBackoff:   opts.MaxBackoff,
		pollInterval: opts.PollInterval,
		clock:        opts.Clock,
		maxRejected:  opts.MaxRejectedAttempts,
		backoff:      map[int64]backoffEntry{},
		inFlight:     map[int64]struct{}{},
	}
	if w.poolSize <= 0 {
		w.poolSize = DefaultPoolSize
	}
	if w.baseBackoff <= 0 {
		w.baseBackoff = DefaultBaseBackoff
	}
	if w.maxBackoff <= 0 {
		w.maxBackoff = DefaultMaxBackoff
	}
	if w.pollInterval <= 0 {
		w.pollInterval = DefaultPollInterval
	}
	if w.clock == nil {
		w.clock = RealClock{}
	}
	if w.maxRejected <= 0 {
		w.maxRejected = DefaultMaxRejectedAttempts
	}
	w.log = newFailureLog(opts.Log, "recall summary worker: ", w.clock)
	w.health = newBackendHealth("chunker", chunkerRefusingHint, w.clock)
	return w, nil
}

// Start mirrors Worker.Start / ChunkWorker.Start on the summary
// pending kind.
func (w *SummaryWorker) Start(ctx context.Context) error {
	w.lifeMu.Lock()
	defer w.lifeMu.Unlock()
	if w.started {
		return errors.New("worker.SummaryWorker.Start: already started")
	}
	if _, err := w.store.RequeueInProgress(ctx, coretype.PendingSummary); err != nil {
		return fmt.Errorf("worker.SummaryWorker.Start: requeue prior in-progress: %w", err)
	}
	w.stopping = make(chan struct{})
	w.stopped = make(chan struct{})
	w.started = true

	var wg sync.WaitGroup
	for i := 0; i < w.poolSize; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w.runLoop(ctx)
		}()
	}
	go func() {
		wg.Wait()
		requeueCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = w.store.RequeueInProgress(requeueCtx, coretype.PendingSummary)
		close(w.stopped)
	}()
	return nil
}

// Stop mirrors Worker.Stop / ChunkWorker.Stop.
func (w *SummaryWorker) Stop(ctx context.Context) error {
	w.lifeMu.Lock()
	if !w.started {
		w.lifeMu.Unlock()
		return nil
	}
	select {
	case <-w.stopping:
	default:
		close(w.stopping)
	}
	stopped := w.stopped
	w.lifeMu.Unlock()

	select {
	case <-stopped:
		w.lifeMu.Lock()
		w.started = false
		w.lifeMu.Unlock()
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *SummaryWorker) runLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-w.stopping:
			return
		default:
		}
		worked, err := w.ProcessOne(ctx)
		if err != nil {
			w.clock.Sleep(ctx, w.pollInterval)
			continue
		}
		if worked {
			continue
		}
		w.clock.Sleep(ctx, w.pollInterval)
	}
}

// Drain mirrors Worker.Drain / ChunkWorker.Drain. Retryable failures
// are absorbed as Failed counts; returned rows are left pending for
// the next Drain, except a row past its rejection cap, which is
// marked failed.
func (w *SummaryWorker) Drain(ctx context.Context) (Stats, error) {
	var stats Stats
	for {
		if err := ctx.Err(); err != nil {
			return stats, err
		}
		s, worked, err := w.processOne(ctx)
		if err != nil {
			return stats, err
		}
		if !worked {
			return stats, nil
		}
		stats.Processed += s.Processed
		stats.Failed += s.Failed
	}
}

// DrainN processes at most n summary rows.
func (w *SummaryWorker) DrainN(ctx context.Context, n int) (Stats, error) {
	var stats Stats
	for i := 0; i < n; i++ {
		if err := ctx.Err(); err != nil {
			return stats, err
		}
		s, worked, err := w.processOne(ctx)
		if err != nil {
			return stats, err
		}
		if !worked {
			return stats, nil
		}
		stats.Processed += s.Processed
		stats.Failed += s.Failed
	}
	return stats, nil
}

// ProcessOne claims and processes at most one summary row.
func (w *SummaryWorker) ProcessOne(ctx context.Context) (bool, error) {
	_, worked, err := w.processOne(ctx)
	return worked, err
}

func (w *SummaryWorker) processOne(ctx context.Context) (Stats, bool, error) {
	exclude := w.backoffExclusions()
	row, ok, err := w.store.ClaimPending(ctx, coretype.PendingSummary, exclude)
	if err != nil {
		return Stats{}, false, err
	}
	if !ok {
		return Stats{}, false, nil
	}
	w.markInFlight(row.ID, true)
	defer w.markInFlight(row.ID, false)

	chunkID, attemptErr := w.processRow(ctx, row)
	if errors.Is(attemptErr, errSummaryMalformedPayload) {
		w.clearBackoff(row.ID)
		w.log.printf("row %d: malformed payload, marked failed", row.ID)
		if err := w.store.FailPending(ctx, row.ID); err != nil {
			return Stats{Failed: 1}, true, err
		}
		return Stats{Failed: 1}, true, nil
	}
	if attemptErr == nil {
		w.clearBackoff(row.ID)
		if err := w.store.CompletePending(ctx, row.ID); err != nil {
			return Stats{Processed: 1}, true, err
		}
		return Stats{Processed: 1}, true, nil
	}
	rejected := isRejection(attemptErr)
	var own bool
	var probeErr error
	if rejected {
		own, probeErr = w.rejectionIsRowsOwn(ctx, row.ID)
	}
	switch {
	case !rejected:
		w.log.retry("row %d (chunk %d): will retry: %v", row.ID, chunkID, attemptErr)
	case probeErr != nil:
		w.log.retry("row %d (chunk %d): will retry: %v", row.ID, chunkID, w.health.uncheckedErr(attemptErr, probeErr))
	case !own:
		w.log.retry("row %d (chunk %d): will retry: %v", row.ID, chunkID, w.health.refusingErr(attemptErr))
	default:
		n := w.recordRejection(row.ID)
		if n >= w.maxRejected {
			w.clearBackoff(row.ID)
			w.log.printf("row %d (chunk %d): rejected %d times, marked failed; the chunk keeps no topic summary: %v",
				row.ID, chunkID, n, attemptErr)
			if err := w.store.FailPending(ctx, row.ID); err != nil {
				return Stats{Failed: 1}, true, err
			}
			return Stats{Failed: 1}, true, nil
		}
		w.log.retry("row %d (chunk %d): rejected (%d of %d before failing), will retry: %v",
			row.ID, chunkID, n, w.maxRejected, attemptErr)
	}
	w.bumpBackoff(row.ID)
	if err := w.store.RetryPendingLast(ctx, row.ID); err != nil {
		return Stats{Failed: 1}, true, err
	}
	return Stats{Failed: 1}, true, nil
}

// processRow is the per-row work: decode the {"chunk_id": ...}
// payload, invoke the generator, persist the result. Deleted-chunk
// and singleton refusals both complete-no-op (row moves to 'done'
// without a side effect) — the same discipline the embed worker's
// deleted-item path uses. An answered Generate is recorded in the
// chunker's health breaker, with a re-send of it as the probe
// (retry.go); once the chunk is gone, the probe reports errProbeGone,
// which the breaker treats as no probe. It returns the payload's chunk
// ID (zero when the payload is malformed) for processOne's log lines.
func (w *SummaryWorker) processRow(ctx context.Context, row store.PendingRow) (int64, error) {
	var payload struct {
		ChunkID int64 `json:"chunk_id"`
	}
	if err := json.Unmarshal([]byte(row.PayloadJSON), &payload); err != nil {
		return 0, errSummaryMalformedPayload
	}
	if payload.ChunkID <= 0 {
		return 0, errSummaryMalformedPayload
	}
	summary, err := w.gen.Generate(ctx, payload.ChunkID)
	if err != nil {
		if errors.Is(err, store.ErrChunkNotFound) {
			// Chunk deleted between enqueue and drain — complete-no-op.
			return payload.ChunkID, nil
		}
		if errors.Is(err, ErrSingletonSummary) {
			// Singleton refusal — cannot ever succeed on retry, but
			// WriteChunk gates constituent count so this only reaches
			// us via a manual poke or a corrupt queue entry. Complete
			// the row (no side effect) rather than dead-letter: the
			// row's absence of a summary is the correct terminal
			// state.
			return payload.ChunkID, nil
		}
		return payload.ChunkID, err
	}
	w.health.answered(func(ctx context.Context) error {
		_, err := w.gen.Generate(ctx, payload.ChunkID)
		if errors.Is(err, store.ErrChunkNotFound) || errors.Is(err, ErrSingletonSummary) {
			// The chunk has been dissolved or deleted since (or no
			// longer has two constituents), so the generator sent the
			// chunker nothing: there is no probe.
			return fmt.Errorf("chunk %d: %w", payload.ChunkID, errProbeGone)
		}
		return err
	})
	if err := w.store.UpdateChunkTopicSummary(ctx, payload.ChunkID, summary); err != nil {
		if errors.Is(err, store.ErrChunkNotFound) {
			// Race: chunk deleted between Generate and UPDATE. Same
			// complete-no-op as above.
			return payload.ChunkID, nil
		}
		return payload.ChunkID, err
	}
	return payload.ChunkID, nil
}

// backoffExclusions returns at most maxBackoffExclusions of the IDs
// whose backoff has not yet elapsed (see maxBackoffExclusions for why
// the cap is safe).
func (w *SummaryWorker) backoffExclusions() []int64 {
	w.backoffMu.Lock()
	defer w.backoffMu.Unlock()
	if len(w.backoff) == 0 {
		return nil
	}
	now := w.clock.Now()
	var out []int64
	for id, e := range w.backoff {
		if now.Before(e.notBefore) {
			out = append(out, id)
			if len(out) == maxBackoffExclusions {
				break
			}
		}
	}
	return out
}

func (w *SummaryWorker) clearBackoff(id int64) {
	w.backoffMu.Lock()
	delete(w.backoff, id)
	w.backoffMu.Unlock()
}

// rejectionIsRowsOwn decides whether the rejection that ended the
// row's attempt is the row's own, so it counts against the row
// (retry.go). The chunker's health breaker must admit it: a chunker
// that appears to refuse every request gets no count, except in a
// trial. Then the chunker must answer the probe, unless the breaker is
// healthy and an earlier rejection of this row was already confirmed
// that way: a summary request is deterministic, so the row's later
// rejections are the same refusal. A probe that fails other than by a
// rejection (the chunker unreachable, say) decides nothing: it is
// returned as probeErr, with own false.
func (w *SummaryWorker) rejectionIsRowsOwn(ctx context.Context, id int64) (own bool, probeErr error) {
	admitted, trial := w.health.admit()
	if !admitted {
		return false, nil
	}
	if trial || !w.rowConfirmed(id) {
		if ok, err := w.health.confirm(ctx); !ok {
			return false, err
		}
	}
	w.backoffMu.Lock()
	e := w.backoff[id]
	e.confirmed = true
	w.backoff[id] = e
	w.backoffMu.Unlock()
	return true, nil
}

// rowConfirmed reports whether an earlier rejection of the row was
// confirmed as its own.
func (w *SummaryWorker) rowConfirmed(id int64) bool {
	w.backoffMu.Lock()
	defer w.backoffMu.Unlock()
	return w.backoff[id].confirmed
}

// recordRejection counts one more attempt of the row that ended in a
// rejection of its own and returns its total.
func (w *SummaryWorker) recordRejection(id int64) int {
	w.backoffMu.Lock()
	defer w.backoffMu.Unlock()
	e := w.backoff[id]
	e.rejections++
	w.backoff[id] = e
	return e.rejections
}

func (w *SummaryWorker) bumpBackoff(id int64) {
	w.backoffMu.Lock()
	defer w.backoffMu.Unlock()
	e := w.backoff[id]
	e.attempts++
	d := w.baseBackoff * (1 << uint(min(e.attempts-1, 30)))
	if d <= 0 || d > w.maxBackoff {
		d = w.maxBackoff
	}
	e.notBefore = w.clock.Now().Add(d)
	w.backoff[id] = e
}

func (w *SummaryWorker) markInFlight(id int64, on bool) {
	w.lifeMu.Lock()
	if on {
		w.inFlight[id] = struct{}{}
	} else {
		delete(w.inFlight, id)
	}
	w.lifeMu.Unlock()
}
