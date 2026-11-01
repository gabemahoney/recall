// Failure-policy tests for the two LLM-backed drainers:
// the policy and the per-backend health breaker in retry.go that
// ChunkWorker and SummaryWorker share, and the ChunkWorker's two
// workarounds, halving a rejected Resolver batch (resolveBoundaries)
// and halving a span whose chunk text the embedder rejects (writeSpan).
//
//   - A job's boundaries go to the Resolver in order, in calls of at
//     most boundaryBatchMax whose items render in at most
//     boundaryBatchBytes (two a call at the most text an item's prompt
//     holds), each call's verdicts landing on its own boundaries,
//     verdicts carried from a failed attempt in between included. A
//     call rejected for its size (over the chunker's
//     context) is halved until each request fits; the row completes, the
//     oversized request is never re-sent, and a later conversation is
//     still chunked. A call that fails any other way (a timeout) ends the
//     attempt, but the verdicts already given are carried over: the next
//     attempt sends only the rest.
//   - A boundary the chunker refuses even alone stands as a split once
//     the refusal is the row's own: another request of the attempt was
//     answered, or the probe (a re-send of the latest answered request)
//     is. Later rows of the conversation never send it again.
//   - A completed row remembers each boundary it left as a split with one
//     item alone on each side, answered, refused alone or carried, so
//     later rows of the conversation never ask about it again; a split
//     with a written side and a merge are not remembered. It also drops
//     the verdicts still carried for its conversation, so a healthy run
//     leaves nothing carried.
//   - A span whose chunk text the embedder rejects is halved into pieces
//     of two or more items, recursively; a piece of two or three items
//     still rejected is given up, logged by item range and skipped by
//     later rows; the row completes, also in a conversation a thread
//     regroup gave a thread grouping generation.
//   - What the worker remembers holds only while the items are as they
//     were: after an edit (store.PropagateEdit, the same item ID with a
//     new text) a remembered split or a carried verdict of the edited
//     item's boundaries is not used, and the boundary is asked about
//     again; after an edit or a deletion (store.PropagateDelete) of an
//     item of a given-up piece, the next row of the conversation sends
//     the piece's other items again.
//   - A backend that refuses every request, from the start or from some
//     point on, fails nothing, splits nothing, gives nothing up and
//     writes nothing: one attempt runs the full workaround (and the
//     probe, when there is one), each later attempt stops at its first
//     request, one trial attempt per refusing-trial interval runs the
//     workaround again, and the first answer turns the breaker healthy.
//     A probe that fails as unreachable changes nothing, counts nothing
//     against a summary row, and its retry line reports the probe's
//     failure, never that the backend appears to refuse every request.
//   - Rejections are an allowlist: HTTP 400, 413 or 422 from either
//     backend, an embedder response that does not decode (no status), a
//     malformed or truncated completion, a verdict-count mismatch. Any
//     other failure (an outage or 5xx, any other 4xx, an untyped error)
//     is retried without limit and never halves a batch or a span.
//   - The summary worker counts a rejection against its row only once it
//     is confirmed as the row's own, and fails the row at the cap. A
//     trial attempt probes even a row confirmed before, and a probe whose
//     chunk is gone counts as no probe.
//   - A retried row steps aside: a younger conversation is drained in the
//     first pass, before the failing rows' next attempts.
//   - The operator log: a line for each completed chunk row that worked
//     around a rejection and for each terminal failure, retry lines at
//     most one a minute, and the next line of any kind reports how many
//     retries were left out.
//
// Every test drives the worker synchronously (DrainN) on the fake
// clock, so the fake backends' answers may read and change plain test
// variables. The fake backends move that clock past the backoff cap on
// every call, as the slow CPU chunker did in the drain run, so a
// failing row is eligible again by its next claim. Before the fix that
// timing kept the two oldest failing rows at the head of the queue for
// good, so these drains are bounded by a claim count, never by Drain
// running out of rows.
//
// The store's claim order after a retry (store.RetryPendingLast) is
// pinned in internal/store/queue_test.go. The malformed-payload lines
// are asserted in TestChunkWorker_MalformedPayload_DeadLetters and
// TestSummaryWorker_MalformedPayload_FailPending, and serve's wiring of
// the worker log in internal/serve/runtime_worker_log_test.go. The
// Resolver's response budget per call is pinned in boundary_test.go;
// how a job's boundaries are cut into calls (boundaryBatchLen), the
// bounds on what the ChunkWorker remembers across rows and how a runSet
// forgets a changed member, in retry_internal_test.go.
package worker_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/llm"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/worker"
	"github.com/gabemahoney/recall/testkit"
)

const (
	// policyBackoff is both the base and the cap of the workers' retry
	// backoff in these tests.
	policyBackoff = 10 * time.Millisecond
	// slowCall is how far every fake backend call moves the fake clock:
	// past policyBackoff, so every row in backoff is eligible again
	// after any one call.
	slowCall = 2 * policyBackoff
)

// The stable start of the error a worker logs when a backend appears to
// refuse every request.
const (
	chunkerRefusing  = "the chunker appears to refuse every request, not only this row's"
	embedderRefusing = "the embedder appears to refuse every request, not only this row's"
)

// borderlineStep separates the messages of alternatingConv: inside the
// borderline band [ChunkBorderlineGapThreshold, ChunkTimeGapThreshold),
// so with alternating authors every adjacent pair is an unresolved
// boundary that goes to the Resolver.
var borderlineStep = worker.ChunkBorderlineGapThreshold + 5*time.Minute

// alternatingConv is a conversation of n messages in source and scope
// ("" for the fixture defaults), the first at offset at, whose n-1
// adjacent pairs are all unresolved boundaries. IDs start at firstID;
// 0 keeps the fixture default (1, 2, …). Two conversations seeded in
// one test need disjoint IDs, which name their external IDs.
func alternatingConv(source, scope string, at time.Duration, firstID int64, n int) []testkit.ChunkMsgSpec {
	texts := []string{
		testkit.ChunkTextA, testkit.ChunkTextB, testkit.ChunkTextC, testkit.ChunkTextD,
		testkit.ChunkTextE, testkit.ChunkTextF, testkit.ChunkTextG, testkit.ChunkTextH,
	}
	authors := []string{testkit.ChunkAuthorAlpha, testkit.ChunkAuthorBeta}
	out := make([]testkit.ChunkMsgSpec, 0, n)
	for i := 0; i < n; i++ {
		var id int64
		if firstID != 0 {
			id = firstID + int64(i)
		}
		out = append(out, testkit.ChunkMsgSpec{
			ID:             id,
			Source:         source,
			Scope:          scope,
			Author:         authors[i%2],
			Text:           texts[i%len(texts)],
			OffsetFromBase: at + time.Duration(i)*borderlineStep,
		})
	}
	return out
}

// alternatingSpecs is alternatingConv in the default source and scope,
// from offset zero, with the default IDs.
func alternatingSpecs(n int) []testkit.ChunkMsgSpec {
	return alternatingConv("", "", 0, 0, n)
}

// answeredConv is the conversation a test lets the chunker answer: three
// alternating messages (one Resolver request for two boundaries) in
// ChunkFixtureSourceAlt, IDs from 201, the first at offset at.
func answeredConv(at time.Duration) []testkit.ChunkMsgSpec {
	return alternatingConv(testkit.ChunkFixtureSourceAlt, "", at, 201, 3)
}

// laterConversation is a second conversation (ChunkFixtureScopeAlt)
// whose rows are enqueued an hour after `after`: two messages by one
// author two minutes apart, one tier-1 span that needs no Resolver
// call. Its texts are ChunkTextD and ChunkTextE, never ChunkTextA, and
// its IDs start at 101 so its default external IDs never collide with
// an earlier conversation's.
func laterConversation(after time.Duration) []testkit.ChunkMsgSpec {
	return []testkit.ChunkMsgSpec{
		{ID: 101, Author: testkit.ChunkAuthorGamma, Text: testkit.ChunkTextD, OffsetFromBase: after + time.Hour, Scope: testkit.ChunkFixtureScopeAlt},
		{ID: 102, Author: testkit.ChunkAuthorGamma, Text: testkit.ChunkTextE, OffsetFromBase: after + time.Hour + 2*time.Minute, Scope: testkit.ChunkFixtureScopeAlt},
	}
}

// newPolicyChunkWorker builds a ChunkWorker over h's store with the
// policyBackoff backoff. opts supplies the Resolver, Clock and Log; a
// nil Embedder uses h's fake embedder, and a nil Gate h's real embedder
// gate, so these tests run through one.
func newPolicyChunkWorker(t *testing.T, h *chunkHarness, opts worker.ChunkOptions) *worker.ChunkWorker {
	t.Helper()
	opts.Store = h.store
	if opts.Embedder == nil {
		opts.Embedder = h.emb
	}
	if opts.Gate == nil {
		opts.Gate = h.gate
	}
	opts.BaseBackoff, opts.MaxBackoff = policyBackoff, policyBackoff
	w, err := worker.NewChunkWorker(opts)
	if err != nil {
		t.Fatalf("NewChunkWorker: %v", err)
	}
	return w
}

// scriptedResolver answers every Resolve call with answer, records the
// call and its outcome, and moves clock on by slowCall when clock is
// set.
type scriptedResolver struct {
	clock  *fakeClock
	answer func(bs []worker.UnresolvedBoundary) ([]worker.BoundaryVerdict, error)

	mu    sync.Mutex
	calls [][]worker.UnresolvedBoundary
	errs  []error
}

func (r *scriptedResolver) Resolve(_ context.Context, bs []worker.UnresolvedBoundary) ([]worker.BoundaryVerdict, error) {
	if r.clock != nil {
		r.clock.advance(slowCall)
	}
	verdicts, err := r.answer(bs)
	r.mu.Lock()
	r.calls = append(r.calls, append([]worker.UnresolvedBoundary(nil), bs...))
	r.errs = append(r.errs, err)
	r.mu.Unlock()
	return verdicts, err
}

// Calls returns every recorded request, in call order.
func (r *scriptedResolver) Calls() [][]worker.UnresolvedBoundary {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([][]worker.UnresolvedBoundary(nil), r.calls...)
}

// sentFrom counts the recorded requests for boundaries of source.
func (r *scriptedResolver) sentFrom(source string) int {
	n := 0
	for _, bs := range r.Calls() {
		if len(bs) > 0 && bs[0].Left.Source == source {
			n++
		}
	}
	return n
}

// noSplit answers every boundary with a merge.
func noSplit(bs []worker.UnresolvedBoundary) []worker.BoundaryVerdict {
	return make([]worker.BoundaryVerdict, len(bs))
}

// errOverContext is llama-server's answer to a prompt longer than its
// context, the rejection of the drain run.
func errOverContext() error {
	return &llm.BackendRejectedRequestError{
		Op:         "complete",
		StatusCode: 400,
		Err:        errors.New("request exceeds the available context size, try increasing it"),
	}
}

// llmRejected is llama-server's refusal with HTTP status code.
func llmRejected(code int) error {
	return &llm.BackendRejectedRequestError{Op: "complete", StatusCode: code, Err: fmt.Errorf("HTTP %d", code)}
}

// embedRejected is the embedder's refusal with HTTP status code.
func embedRejected(code int) error {
	return &core.BackendRejectedInputError{Op: "embed", StatusCode: code, Err: fmt.Errorf("HTTP %d", code)}
}

// embedUndecodable is the embedder's 2xx whose body does not hold the
// vectors asked for: a rejection with no HTTP status.
func embedUndecodable() error {
	return &core.BackendRejectedInputError{Op: "embed", Err: errors.New("response has 0 vectors, sent 1 inputs")}
}

// slowEmbedder records every EmbedOne text, moves clock on by
// slowCall, and returns fail(text) when that is non-nil; otherwise it
// embeds through the wrapped fake.
type slowEmbedder struct {
	core.Embedder
	clock *fakeClock
	fail  func(text string) error

	mu    sync.Mutex
	texts []string
}

func (e *slowEmbedder) EmbedOne(ctx context.Context, text string) ([]float32, error) {
	e.mu.Lock()
	e.texts = append(e.texts, text)
	e.mu.Unlock()
	e.clock.advance(slowCall)
	if err := e.fail(text); err != nil {
		return nil, err
	}
	return e.Embedder.EmbedOne(ctx, text)
}

// calls counts every recorded text.
func (e *slowEmbedder) calls() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.texts)
}

// callsWith counts the recorded texts that contain sub.
func (e *slowEmbedder) callsWith(sub string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	n := 0
	for _, s := range e.texts {
		if strings.Contains(s, sub) {
			n++
		}
	}
	return n
}

// drainClaims runs DrainN(n) on d and returns its stats.
func drainClaims(t *testing.T, ctx context.Context, d interface {
	DrainN(context.Context, int) (worker.Stats, error)
}, n int) worker.Stats {
	t.Helper()
	stats, err := d.DrainN(ctx, n)
	if err != nil {
		t.Fatalf("DrainN(%d): %v", n, err)
	}
	return stats
}

// pendingCounts reads the status counts of one pending kind.
func pendingCounts(t *testing.T, ctx context.Context, s *store.Store, kind coretype.PendingKind) store.PendingCounts {
	t.Helper()
	c, err := s.CountPending(ctx, kind)
	if err != nil {
		t.Fatalf("CountPending(%s): %v", kind, err)
	}
	return c
}

// itemIDs lists the items' store IDs in order.
func itemIDs(items []coretype.Item) []int64 {
	out := make([]int64, len(items))
	for i, it := range items {
		out[i] = it.ID
	}
	return out
}

// assertScopeChunks checks the constituent IDs of every chunk in the
// default source's scope, in chunk-ID order.
func assertScopeChunks(t *testing.T, h *chunkHarness, scope string, want [][]int64) {
	t.Helper()
	assertConvChunks(t, h, testkit.ChunkFixtureSource, scope, want)
}

// assertConvChunks checks the constituent IDs of every chunk of the
// conversation source+scope, in chunk-ID order.
func assertConvChunks(t *testing.T, h *chunkHarness, source, scope string, want [][]int64) {
	t.Helper()
	var got [][]int64
	for _, c := range h.listChunks() {
		if c.Source == source && c.Scope == scope {
			got = append(got, c.ConstituentItemIDs)
		}
	}
	if !eqIDLists(got, want) {
		t.Fatalf("chunks of source %q scope %q = %v, want %v", source, scope, got, want)
	}
}

// assertNoRequestResent fails when a Resolver request repeats the
// boundaries of an earlier request that was rejected: a rejected request
// is never sent again. A repeat of an answered request is the health
// probe; it returns how many there were.
func assertNoRequestResent(t *testing.T, res *scriptedResolver) (probes int) {
	t.Helper()
	res.mu.Lock()
	calls, errs := res.calls, res.errs
	res.mu.Unlock()
	answered := map[string]bool{}
	seen := map[string]bool{}
	for i, bs := range calls {
		key := fmt.Sprint(boundaryIDs(bs))
		if seen[key] {
			if !answered[key] {
				t.Fatalf("request %d re-sent rejected boundaries %s; all requests: %v", i, key, callShapes(calls))
			}
			probes++
		}
		seen[key] = true
		answered[key] = answered[key] || errs[i] == nil
	}
	return probes
}

// callShapes renders each request's boundary count, for failure output.
func callShapes(calls [][]worker.UnresolvedBoundary) []int {
	out := make([]int, len(calls))
	for i, bs := range calls {
		out[i] = len(bs)
	}
	return out
}

// linesWith returns the log lines that contain every one of subs.
func linesWith(log string, subs ...string) []string {
	var out []string
	for _, line := range strings.Split(strings.TrimSpace(log), "\n") {
		ok := line != ""
		for _, s := range subs {
			ok = ok && strings.Contains(line, s)
		}
		if ok {
			out = append(out, line)
		}
	}
	return out
}

// assertHalvingNote checks the note a chunk row's log line carries when
// its attempt's Resolver request for n boundaries was rejected as over
// the chunker's context and halved, every half answered: line has it
// when halved is set, and names no halving otherwise.
func assertHalvingNote(t *testing.T, line string, halved bool, n int) {
	t.Helper()
	if !halved {
		if strings.Contains(line, "tier-2") {
			t.Fatalf("line names a halving: %s", line)
		}
		return
	}
	for _, want := range []string{
		fmt.Sprintf("tier-2 resolver rejected a request for %d boundaries: ", n),
		"exceeds the available context size",
		fmt.Sprintf("bisected into %d more requests, 0 boundaries left as splits", 2*n-2),
	} {
		if !strings.Contains(line, want) {
			t.Fatalf("line lacks %q: %s", want, line)
		}
	}
}

// assertOnlyLine checks that log holds exactly one line and that it
// contains every one of subs.
func assertOnlyLine(t *testing.T, log string, subs ...string) {
	t.Helper()
	lines := linesWith(log)
	if len(lines) != 1 {
		t.Fatalf("log lines = %d, want 1; log:\n%s", len(lines), log)
	}
	for _, s := range subs {
		if !strings.Contains(lines[0], s) {
			t.Fatalf("log line lacks %q: %s", s, lines[0])
		}
	}
}

// TestChunkWorker_OverContextBatch_BisectsAndLaterScopeProgresses is
// the slow-chunker and context-limit regressions. A fake chunker rejects any request for
// more boundaries than fit its context, one fewer than a full Resolver
// call (three), with llama-server's over-context 400, and each call
// outlasts the backoff cap. A 12-message conversation has 11 unresolved
// boundaries, so its whole batch never fits. Before the fix every row of
// it re-sent that one oversized request on every retry and was never
// terminal, and its two oldest rows took turns at the head of the queue,
// so the later conversation was never claimed. Now the first row sends
// the boundaries in order in calls of at most BoundaryBatchMaxForTest
// (4, 4 and 3), halves each full call, which is rejected, and completes:
// the conversation becomes one chunk (every verdict is a merge), every
// row is done, no rejected request was sent twice and no probe was
// needed, the later conversation is chunked, and one log line reports
// the size of the first rejected call and every half requested.
func TestChunkWorker_OverContextBatch_BisectsAndLaterScopeProgresses(t *testing.T) {
	k := worker.BoundaryBatchMaxForTest
	fits := k - 1 // the most boundaries one request can carry
	h := newChunkHarness(t)
	clk := newFakeClock()
	res := &scriptedResolver{clock: clk, answer: func(bs []worker.UnresolvedBoundary) ([]worker.BoundaryVerdict, error) {
		if len(bs) > fits {
			return nil, errOverContext()
		}
		return noSplit(bs), nil
	}}
	var log bytes.Buffer
	w := newPolicyChunkWorker(t, h, worker.ChunkOptions{Resolver: res, Clock: clk, Log: &log})

	specs := alternatingSpecs(12)
	long := h.seedChunkSequence(specs)
	later := h.seedChunkSequence(laterConversation(specs[len(specs)-1].OffsetFromBase))
	rows := len(long) + len(later)

	drainClaims(t, h.ctx, w, 10*rows)

	if got, want := pendingCounts(t, h.ctx, h.store, coretype.PendingChunk), (store.PendingCounts{Done: rows}); got != want {
		t.Fatalf("pending_chunk counts = %+v, want %+v (every row terminal and done)", got, want)
	}
	assertScopeChunks(t, h, testkit.ChunkFixtureScope, [][]int64{itemIDs(long)})
	assertScopeChunks(t, h, testkit.ChunkFixtureScopeAlt, [][]int64{itemIDs(later)})

	if probes := assertNoRequestResent(t, res); probes != 0 {
		t.Fatalf("probes = %d, want 0 (the halves' answers confirm the rejection)", probes)
	}
	// Calls of k in order, the last one shorter; each full call is
	// rejected and followed by its two halves.
	var wantSizes []int
	halves := 0
	for left := len(long) - 1; left > 0; left -= k {
		size := min(left, k)
		wantSizes = append(wantSizes, size)
		if size > fits {
			wantSizes = append(wantSizes, size/2, size-size/2)
			halves += 2
		}
	}
	if got := callShapes(res.Calls()); fmt.Sprint(got) != fmt.Sprint(wantSizes) {
		t.Fatalf("request sizes = %v, want %v", got, wantSizes)
	}

	lines := linesWith(log.String(), fmt.Sprintf("rejected a request for %d boundaries", k))
	if len(lines) != 1 {
		t.Fatalf("halving lines = %d, want 1; log:\n%s", len(lines), log.String())
	}
	for _, want := range []string{
		strconv.Quote(testkit.ChunkFixtureScope),
		"exceeds the available context size",
		fmt.Sprintf("bisected into %d more requests", halves),
		"0 boundaries left as splits",
	} {
		if !strings.Contains(lines[0], want) {
			t.Errorf("halving line lacks %q: %s", want, lines[0])
		}
	}
}

// errTimeout is the llm client's report of a request that outlasted its
// timeout: unreachable, not a rejection.
func errTimeout() error {
	return &llm.UnreachableError{Op: "complete", Err: fmt.Errorf("post completion: %w (Client.Timeout exceeded while awaiting headers)", context.DeadlineExceeded)}
}

// TestChunkWorker_ResolverCalls_InOrder_FailedAttemptKeepsVerdicts
// covers how a long backlog's boundaries reach the chunker. A
// conversation of 2k+3 alternating messages, k being
// BoundaryBatchMaxForTest, has 2k+2 unresolved boundaries, sent in
// order in calls of k, k and 2. The chunker splits at the last boundary
// of the first call and at the first of the second and the third, and
// merges the rest, so the chunks show that each call's verdicts land on
// its own boundaries. A call that times out ends the attempt, but the
// verdicts already given are kept: the next attempt, by another row of
// the conversation or by the same row when it is the only one, sends
// only the calls not yet answered; and kept verdicts that an attempt
// uses before it fails too are kept again for the attempt after. Every
// case ends with every row done, the chunks of the uninterrupted run, no
// boundary sent again once answered, and nothing left carried.
func TestChunkWorker_ResolverCalls_InOrder_FailedAttemptKeepsVerdicts(t *testing.T) {
	k := worker.BoundaryBatchMaxForTest
	cases := []struct {
		name     string
		oneRow   bool  // only the newest message has a pending row
		timeout  int   // the call (0, 1 or 2) that times out
		timeouts int   // how many times it times out
		want     []int // the calls sent, in order
	}{
		{name: "uninterrupted", want: []int{0, 1, 2}},
		{name: "second_call_times_out_next_row_resumes", timeout: 1, timeouts: 1, want: []int{0, 1, 1, 2}},
		{name: "second_call_times_out_same_row_resumes", oneRow: true, timeout: 1, timeouts: 1, want: []int{0, 1, 1, 2}},
		{name: "last_call_times_out", timeout: 2, timeouts: 1, want: []int{0, 1, 2, 2}},
		{name: "kept_verdicts_used_then_timeout_again", timeout: 1, timeouts: 2, want: []int{0, 1, 1, 1, 2}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newChunkHarness(t)
			clk := newFakeClock()
			items := h.seedChunkSequence(alternatingSpecs(2*k + 3))
			rows := len(items)
			if c.oneRow {
				if _, err := h.store.DB().ExecContext(h.ctx,
					`DELETE FROM pending_work WHERE kind = 'chunk' AND id <> (SELECT MAX(id) FROM pending_work WHERE kind = 'chunk')`); err != nil {
					t.Fatalf("delete the older pending rows: %v", err)
				}
				rows = 1
			}
			// Call j carries boundaries jk to jk+k-1.
			boundaries, index := itemBoundaries(items)
			splits := map[int]bool{k - 1: true, k: true, 2 * k: true}
			timeouts := c.timeouts
			res := &scriptedResolver{clock: clk, answer: func(bs []worker.UnresolvedBoundary) ([]worker.BoundaryVerdict, error) {
				if index[bs[0].Left.ID] == c.timeout*k && timeouts > 0 {
					timeouts--
					return nil, errTimeout()
				}
				out := make([]worker.BoundaryVerdict, len(bs))
				for j, b := range bs {
					out[j].Split = splits[index[b.Left.ID]]
				}
				return out, nil
			}}
			w := newPolicyChunkWorker(t, h, worker.ChunkOptions{Resolver: res, Clock: clk})

			drainOneByOne(t, h, w, clk, 2*len(items))

			if got, want := pendingCounts(t, h.ctx, h.store, coretype.PendingChunk), (store.PendingCounts{Done: rows}); got != want {
				t.Fatalf("pending_chunk counts = %+v, want %+v", got, want)
			}
			// Every run of items between two splits with two or more
			// items is a chunk.
			var wantChunks [][]int64
			var run []int64
			for i, it := range items {
				run = append(run, it.ID)
				if splits[i] || i == len(items)-1 {
					if len(run) >= 2 {
						wantChunks = append(wantChunks, run)
					}
					run = nil
				}
			}
			assertScopeChunks(t, h, testkit.ChunkFixtureScope, wantChunks)
			assertCallsInOrder(t, res.Calls(), boundaries, c.want)
			if got := worker.CarriedLenForTest(w); got != 0 {
				t.Fatalf("verdicts left carried = %d, want 0", got)
			}
		})
	}
}

// drainOneByOne makes n claims on w one at a time, each after moving clk
// past the backoff: a lone failing row is otherwise not eligible again
// at once.
func drainOneByOne(t *testing.T, h *chunkHarness, w *worker.ChunkWorker, clk *fakeClock, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		clk.advance(slowCall)
		drainClaims(t, h.ctx, w, 1)
	}
}

// itemBoundaries returns the boundaries between adjacent items, boundary
// i lying between items i and i+1, each as its left and right item IDs,
// and the index of each boundary by its left item's ID.
func itemBoundaries(items []coretype.Item) ([][2]int64, map[int64]int) {
	out := make([][2]int64, len(items)-1)
	index := make(map[int64]int, len(out))
	for i := range out {
		out[i] = [2]int64{items[i].ID, items[i+1].ID}
		index[items[i].ID] = i
	}
	return out, index
}

// assertCallsInOrder checks that calls, the Resolver requests in the
// order sent, are the calls listed in want of a job with these
// boundaries: call j carries boundaries jk to jk+k-1, k being
// BoundaryBatchMaxForTest, and the last call the rest.
func assertCallsInOrder(t *testing.T, calls [][]worker.UnresolvedBoundary, boundaries [][2]int64, want []int) {
	t.Helper()
	k := worker.BoundaryBatchMaxForTest
	if len(calls) != len(want) {
		t.Fatalf("requests = %d, want %d; sizes: %v", len(calls), len(want), callShapes(calls))
	}
	for i, j := range want {
		got, call := boundaryIDs(calls[i]), boundaries[j*k:min(j*k+k, len(boundaries))]
		if fmt.Sprint(got) != fmt.Sprint(call) {
			t.Fatalf("request %d carried boundaries %v, want call %d's %v", i, got, j, call)
		}
	}
}

// TestChunkWorker_AloneSplitsRemembered_NeverAskedAgain covers the
// splits a completed row remembers. A boundary left as a split with one
// item alone on each side leaves both items unchunked, so every later
// row of the conversation derives it again: the row that resolves it
// remembers it, and no later row asks about it, whether the chunker
// answered split in that row's attempt or in an earlier attempt that
// failed, whose verdict was carried over. Before, each of the ten rows
// of the all-split backlog re-sent all three of its calls. A split with
// two or more items on a side, and a merge, write a chunk that covers a
// side, so no later row derives them and they are not remembered. Each
// case is one conversation of alternating messages, every boundary
// unresolved, drained one claim at a time: every row is done, no
// attempt after the first completed row sends a request, and nothing is
// left carried.
func TestChunkWorker_AloneSplitsRemembered_NeverAskedAgain(t *testing.T) {
	k := worker.BoundaryBatchMaxForTest
	cases := []struct {
		name       string
		messages   int     // alternating messages, so messages-1 boundaries
		merge      []int   // the boundaries the chunker merges; it splits the rest
		timeout    int     // the call (0, 1 or 2) that times out, when timeouts is set
		timeouts   int     // how many times it times out
		wantCalls  []int   // the calls sent, in order
		wantChunks [][]int // each chunk's item indexes
		wantKnown  []int   // the boundaries remembered as splits, in order
	}{
		{
			// Nine boundaries in calls of 4, 4 and 1, all from the first row.
			name: "all_split", messages: 10,
			wantCalls: []int{0, 1, 2}, wantKnown: []int{0, 1, 2, 3, 4, 5, 6, 7, 8},
		},
		{
			// The first call's carried splits are remembered too.
			name: "all_split_second_call_times_out", messages: 10, timeout: 1, timeouts: 1,
			wantCalls: []int{0, 1, 1, 2}, wantKnown: []int{0, 1, 2, 3, 4, 5, 6, 7, 8},
		},
		{
			// [0] [1] [2 3 4]: 1|2 has a written side.
			name: "split_before_written_span", messages: 5, merge: []int{2, 3},
			wantCalls: []int{0}, wantChunks: [][]int{{2, 3, 4}}, wantKnown: []int{0},
		},
		{
			// [0 1] [2] [3] [4]: 1|2 has a written side.
			name: "splits_after_written_span", messages: 5, merge: []int{0},
			wantCalls: []int{0}, wantChunks: [][]int{{0, 1}}, wantKnown: []int{2, 3},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newChunkHarness(t)
			clk := newFakeClock()
			merge := map[int]bool{}
			for _, b := range c.merge {
				merge[b] = true
			}
			var index map[int64]int
			timeouts := c.timeouts
			res := &scriptedResolver{clock: clk, answer: func(bs []worker.UnresolvedBoundary) ([]worker.BoundaryVerdict, error) {
				if index[bs[0].Left.ID] == c.timeout*k && timeouts > 0 {
					timeouts--
					return nil, errTimeout()
				}
				out := make([]worker.BoundaryVerdict, len(bs))
				for j, b := range bs {
					out[j].Split = !merge[index[b.Left.ID]]
				}
				return out, nil
			}}
			w := newPolicyChunkWorker(t, h, worker.ChunkOptions{Resolver: res, Clock: clk})
			items := h.seedChunkSequence(alternatingSpecs(c.messages))
			var boundaries [][2]int64
			boundaries, index = itemBoundaries(items)

			drainOneByOne(t, h, w, clk, 2*len(items))

			if got, want := pendingCounts(t, h.ctx, h.store, coretype.PendingChunk), (store.PendingCounts{Done: len(items)}); got != want {
				t.Fatalf("pending_chunk counts = %+v, want %+v", got, want)
			}
			var wantChunks [][]int64
			for _, idx := range c.wantChunks {
				var ids []int64
				for _, i := range idx {
					ids = append(ids, items[i].ID)
				}
				wantChunks = append(wantChunks, ids)
			}
			assertScopeChunks(t, h, testkit.ChunkFixtureScope, wantChunks)
			assertCallsInOrder(t, res.Calls(), boundaries, c.wantCalls)
			wantKnown := make([][2]int64, 0, len(c.wantKnown))
			for _, b := range c.wantKnown {
				wantKnown = append(wantKnown, boundaries[b])
			}
			if got := worker.KnownSplitsForTest(w); fmt.Sprint(got) != fmt.Sprint(wantKnown) {
				t.Fatalf("splits remembered = %v, want %v", got, wantKnown)
			}
			if got := worker.CarriedLenForTest(w); got != 0 {
				t.Fatalf("verdicts left carried = %d, want 0", got)
			}
		})
	}
}

// TestChunkWorker_CompletedRow_DropsCarriedVerdicts covers verdicts
// carried over from a failed attempt that no later attempt meets. Five
// alternating messages, the chunker merging every boundary but 1|2: one
// request, spans [0 1] and [2 3 4]. The first attempt writes the first
// span, then the embedder is unreachable for the second, so the attempt
// fails and carries its four verdicts over. The next attempt derives
// only 2|3 and 3|4, between the items still uncovered, uses their
// carried verdicts without a request and completes. The verdicts of 0|1
// and 1|2, beside the written chunk, are met by no later row; the
// completed row drops them, so nothing is left carried, and nothing is
// remembered as a split.
func TestChunkWorker_CompletedRow_DropsCarriedVerdicts(t *testing.T) {
	h := newChunkHarness(t)
	clk := newFakeClock()
	var splitAt int64 // the left item of the one boundary answered split
	res := &scriptedResolver{clock: clk, answer: func(bs []worker.UnresolvedBoundary) ([]worker.BoundaryVerdict, error) {
		out := make([]worker.BoundaryVerdict, len(bs))
		for j, b := range bs {
			out[j].Split = b.Left.ID == splitAt
		}
		return out, nil
	}}
	outage := true
	emb := &slowEmbedder{Embedder: h.emb, clock: clk, fail: func(text string) error {
		if outage && strings.Contains(text, testkit.ChunkTextC) {
			return &core.BackendUnreachableError{Op: "embed", Err: errors.New("connection refused")}
		}
		return nil
	}}
	w := newPolicyChunkWorker(t, h, worker.ChunkOptions{Resolver: res, Embedder: emb, Clock: clk})
	items := h.seedChunkSequence(alternatingSpecs(5))
	splitAt = items[1].ID
	first, second := itemIDs(items[:2]), itemIDs(items[2:])

	drainClaims(t, h.ctx, w, 1)
	if got, want := pendingCounts(t, h.ctx, h.store, coretype.PendingChunk), (store.PendingCounts{Pending: len(items)}); got != want {
		t.Fatalf("pending_chunk counts after the failed attempt = %+v, want %+v", got, want)
	}
	assertScopeChunks(t, h, testkit.ChunkFixtureScope, [][]int64{first})
	if got, want := worker.CarriedLenForTest(w), len(items)-1; got != want {
		t.Fatalf("verdicts carried after the failed attempt = %d, want %d", got, want)
	}

	outage = false
	drainOneByOne(t, h, w, clk, 2*len(items))

	if got, want := pendingCounts(t, h.ctx, h.store, coretype.PendingChunk), (store.PendingCounts{Done: len(items)}); got != want {
		t.Fatalf("pending_chunk counts = %+v, want %+v", got, want)
	}
	assertScopeChunks(t, h, testkit.ChunkFixtureScope, [][]int64{first, second})
	if got := len(res.Calls()); got != 1 {
		t.Fatalf("Resolver requests = %d, want 1 (the later attempt uses the carried verdicts)", got)
	}
	if got := worker.CarriedLenForTest(w); got != 0 {
		t.Fatalf("verdicts left carried = %d, want 0", got)
	}
	if got := worker.KnownSplitsForTest(w); len(got) != 0 {
		t.Fatalf("splits remembered = %v, want none", got)
	}
}

// maxSizeSpecs is alternatingSpecs(n) with authors as long as a Slack
// user ID, 11 bytes, and texts of 400 digits, the most of an item's text
// a Resolver prompt holds (boundaryItemTextMax), which the chunker's
// tokenizer reads at nearly a token a byte. Each item renders in 436
// bytes, so two boundaries (1,744 bytes) fit the 1,800 bytes of one call
// (boundaryBatchBytes) and three do not.
func maxSizeSpecs(n int) []testkit.ChunkMsgSpec {
	specs := alternatingSpecs(n)
	for i := range specs {
		specs[i].Author = fmt.Sprintf("U%010d", i%2)
		specs[i].Text = strings.Repeat(strconv.Itoa(i%10), 400)
	}
	return specs
}

// assertCallBoundaries checks that calls, the Resolver requests in the
// order sent, carry the boundaries want lists, each by its index in
// boundaries (itemBoundaries); -1 in the failure output is a boundary
// not in boundaries.
func assertCallBoundaries(t *testing.T, calls [][]worker.UnresolvedBoundary, boundaries [][2]int64, want [][]int) {
	t.Helper()
	index := make(map[[2]int64]int, len(boundaries))
	for i, b := range boundaries {
		index[b] = i
	}
	got := make([][]int, len(calls))
	for i, bs := range calls {
		for _, b := range boundaryIDs(bs) {
			j, ok := index[b]
			if !ok {
				j = -1
			}
			got[i] = append(got[i], j)
		}
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("requests carried boundaries %v, want %v", got, want)
	}
}

// TestChunkWorker_MaxSizeBoundaries_TwoPerCall covers the byte cap on a
// Resolver call (boundaryBatchBytes). Six alternating messages of 400
// digits each (maxSizeSpecs) have five unresolved boundaries, sent in
// order in calls of two, two and one, where four of ordinary chat share
// a call: four such boundaries take ~3,600 prompt tokens, more than a
// CPU-only chunker reads inside the llm client's timeout. The chunker
// splits at the last boundary of the first call and the first of the
// second and merges the rest, so the chunks [0 1] and [3 4 5] show that
// each call's verdicts land on its own boundaries, also when the second
// call times out once and the next attempt sends it again after the
// first call's carried verdicts. Every row is done and nothing is left
// carried.
func TestChunkWorker_MaxSizeBoundaries_TwoPerCall(t *testing.T) {
	cases := []struct {
		name     string
		timeouts int     // how many times the second call times out
		want     [][]int // each request's boundaries, in order
	}{
		{name: "uninterrupted", want: [][]int{{0, 1}, {2, 3}, {4}}},
		{name: "second_call_times_out", timeouts: 1, want: [][]int{{0, 1}, {2, 3}, {2, 3}, {4}}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newChunkHarness(t)
			clk := newFakeClock()
			items := h.seedChunkSequence(maxSizeSpecs(6))
			boundaries, index := itemBoundaries(items)
			splits := map[int]bool{1: true, 2: true}
			timeouts := c.timeouts
			res := &scriptedResolver{clock: clk, answer: func(bs []worker.UnresolvedBoundary) ([]worker.BoundaryVerdict, error) {
				if index[bs[0].Left.ID] == 2 && timeouts > 0 {
					timeouts--
					return nil, errTimeout()
				}
				out := make([]worker.BoundaryVerdict, len(bs))
				for j, b := range bs {
					out[j].Split = splits[index[b.Left.ID]]
				}
				return out, nil
			}}
			w := newPolicyChunkWorker(t, h, worker.ChunkOptions{Resolver: res, Clock: clk})

			drainOneByOne(t, h, w, clk, 2*len(items))

			if got, want := pendingCounts(t, h.ctx, h.store, coretype.PendingChunk), (store.PendingCounts{Done: len(items)}); got != want {
				t.Fatalf("pending_chunk counts = %+v, want %+v", got, want)
			}
			assertScopeChunks(t, h, testkit.ChunkFixtureScope, [][]int64{itemIDs(items[:2]), itemIDs(items[3:])})
			assertCallBoundaries(t, res.Calls(), boundaries, c.want)
			if got := worker.CarriedLenForTest(w); got != 0 {
				t.Fatalf("verdicts left carried = %d, want 0", got)
			}
		})
	}
}

// TestChunkWorker_EditedItem_BoundariesAskedAgain covers an edit
// (store.PropagateEdit), which gives an item a new text under the same
// ID, of an item whose boundaries the worker holds verdicts for. The
// chunker answers split, except merge for a boundary with an item of the
// edited text (testkit.ChunkTextWithUniqueTermA). Matched by its items'
// IDs alone, the verdict held from before the edit would stand and the
// edited item's boundaries would never be asked about again.
//
//   - remembered_split: the ten rows of an all-split backlog send calls
//     of four, four and one, ordinary chat being bounded by the count,
//     and remember every boundary as a split, every item staying alone.
//     Item 4 is edited: the edit's row asks about its two boundaries
//     again, in one request, and their merges write the chunk [3 4 5].
//     No other boundary is asked about.
//   - carried_verdict: six messages, whose first attempt's second call
//     (4|5) times out, so the first call's four splits are carried. Item
//     2 is edited before the next attempt, which uses the carried splits
//     of 0|1 and 3|4 but asks about 1|2 and 2|3 again, with 4|5, in one
//     request, and writes [1 2 3].
//
// Every row, the edit's included, is done, the chunk holds the edited
// text, and nothing is left carried.
func TestChunkWorker_EditedItem_BoundariesAskedAgain(t *testing.T) {
	edited := testkit.ChunkTextWithUniqueTermA
	cases := []struct {
		name        string
		messages    int     // alternating messages, so messages-1 boundaries
		timeout     int     // the first boundary of the call that times out once; -1 for none
		firstClaims int     // the claims before the edit; 0 drains every row
		edit        int     // the item edited
		before      [][]int // the requests before the edit, by boundary
		after       [][]int // the requests after it
		wantChunk   []int   // the one chunk written, by item
	}{
		{
			name: "remembered_split", messages: 10, timeout: -1, edit: 4,
			before: [][]int{{0, 1, 2, 3}, {4, 5, 6, 7}, {8}}, after: [][]int{{3, 4}}, wantChunk: []int{3, 4, 5},
		},
		{
			name: "carried_verdict", messages: 6, timeout: 4, firstClaims: 1, edit: 2,
			before: [][]int{{0, 1, 2, 3}, {4}}, after: [][]int{{1, 2, 4}}, wantChunk: []int{1, 2, 3},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newChunkHarness(t)
			clk := newFakeClock()
			var index map[int64]int
			timedOut := false
			res := &scriptedResolver{clock: clk, answer: func(bs []worker.UnresolvedBoundary) ([]worker.BoundaryVerdict, error) {
				if index[bs[0].Left.ID] == c.timeout && !timedOut {
					timedOut = true
					return nil, errTimeout()
				}
				out := make([]worker.BoundaryVerdict, len(bs))
				for j, b := range bs {
					out[j].Split = b.Left.Text != edited && b.Right.Text != edited
				}
				return out, nil
			}}
			w := newPolicyChunkWorker(t, h, worker.ChunkOptions{Resolver: res, Clock: clk})
			items := h.seedChunkSequence(alternatingSpecs(c.messages))
			var boundaries [][2]int64
			boundaries, index = itemBoundaries(items)

			claims := c.firstClaims
			if claims == 0 {
				claims = 2 * len(items)
			}
			drainOneByOne(t, h, w, clk, claims)
			before := res.Calls()
			assertCallBoundaries(t, before, boundaries, c.before)
			assertScopeChunks(t, h, testkit.ChunkFixtureScope, nil)

			if err := h.store.PropagateEdit(h.ctx, store.EditPropagation{ItemID: items[c.edit].ID, NewText: edited}); err != nil {
				t.Fatalf("PropagateEdit: %v", err)
			}
			drainOneByOne(t, h, w, clk, 2*(len(items)+1))

			assertCallBoundaries(t, res.Calls()[len(before):], boundaries, c.after)
			if got, want := pendingCounts(t, h.ctx, h.store, coretype.PendingChunk), (store.PendingCounts{Done: len(items) + 1}); got != want {
				t.Fatalf("pending_chunk counts = %+v, want %+v", got, want)
			}
			var want []int64
			for _, i := range c.wantChunk {
				want = append(want, items[i].ID)
			}
			assertScopeChunks(t, h, testkit.ChunkFixtureScope, [][]int64{want})
			if chunks := h.listChunks(); !strings.Contains(chunks[0].ChunkText, edited) {
				t.Fatalf("chunk text %q lacks the edited text", chunks[0].ChunkText)
			}
			if got := worker.CarriedLenForTest(w); got != 0 {
				t.Fatalf("verdicts left carried = %d, want 0", got)
			}
		})
	}
}

// TestChunkWorker_RejectedSingleBoundary_StandsAsSplit covers a
// boundary the chunker rejects even on its own, among boundaries it
// answers. Five alternating messages give four boundaries; every
// request carrying the first one is rejected. Halving answers the other
// three in requests of their own (merges), and the first, still
// rejected alone, stands as a split, the outcome with no Resolver: the
// other requests of the attempt were answered, so the refusal is the
// row's own without a probe. The row completes: the first message stays
// a singleton and the other four become one chunk, which also proves the
// halves' verdicts are put back in boundary order. No request is
// re-sent, and the log counts the split. Each case is one way a request
// is rejected.
func TestChunkWorker_RejectedSingleBoundary_StandsAsSplit(t *testing.T) {
	cases := []struct {
		name   string
		reject func(bs []worker.UnresolvedBoundary) ([]worker.BoundaryVerdict, error)
	}{
		{
			name:   "http_400_over_context",
			reject: func([]worker.UnresolvedBoundary) ([]worker.BoundaryVerdict, error) { return nil, errOverContext() },
		},
		{
			name: "malformed_truncated_response",
			reject: func([]worker.UnresolvedBoundary) ([]worker.BoundaryVerdict, error) {
				return nil, &llm.MalformedResponseError{Op: "complete", Reason: "unmarshal content into dst", Err: errors.New("unexpected end of JSON input")}
			},
		},
		{
			name: "one_verdict_short",
			reject: func(bs []worker.UnresolvedBoundary) ([]worker.BoundaryVerdict, error) {
				return noSplit(bs[1:]), nil
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newChunkHarness(t)
			var poisoned int64 // left item of the boundary that is always rejected
			res := &scriptedResolver{answer: func(bs []worker.UnresolvedBoundary) ([]worker.BoundaryVerdict, error) {
				for _, b := range bs {
					if b.Left.ID == poisoned {
						return c.reject(bs)
					}
				}
				return noSplit(bs), nil
			}}
			var log bytes.Buffer
			w := newPolicyChunkWorker(t, h, worker.ChunkOptions{Resolver: res, Clock: newFakeClock(), Log: &log})
			items := h.seedChunkSequence(alternatingSpecs(5))
			poisoned = items[0].ID

			drainClaims(t, h.ctx, w, 10*len(items))

			if got, want := pendingCounts(t, h.ctx, h.store, coretype.PendingChunk), (store.PendingCounts{Done: len(items)}); got != want {
				t.Fatalf("pending_chunk counts = %+v, want %+v", got, want)
			}
			assertScopeChunks(t, h, testkit.ChunkFixtureScope, [][]int64{itemIDs(items[1:])})
			if probes := assertNoRequestResent(t, res); probes != 0 {
				t.Fatalf("probes = %d, want 0 (other requests of the attempt were answered)", probes)
			}
			assertOnlyLine(t, log.String(), "rejected a request for 4 boundaries", "1 boundaries left as splits")
		})
	}
}

// TestChunkWorker_RefusedConversation_HealthyChunker_StandsAsSplits
// covers a conversation whose every request the chunker refuses, single
// boundaries included, while it answers other conversations' requests
// (prompts the model cannot handle, say). No request of the row's own
// attempt is answered, so the attempt confirms the refusal with the
// probe, a re-send of the latest request the chunker answered (the
// other conversation's): it is answered, so every boundary stands as a
// split, the row completes with no chunk for the conversation, one line
// reports the splits, and the conversation's later rows send nothing,
// because the splits are remembered. When the refused conversation is
// the oldest in the queue, the chunker has answered nothing yet: its
// first attempt halves in full and finds no probe, the breaker turns
// refusing, and its other rows stop at their first request; once the
// other conversation is answered, its first row is claimed again and
// completes the same way. That completion line also reports the retries
// the rate limit left out. A conversation with more boundaries than one
// Resolver call carries sends two calls, both rejected and halved in
// full: the probe confirms the first call's refusals and also covers the
// second's, so it is sent once, and the line reports the first call's
// size and the halves of both.
func TestChunkWorker_RefusedConversation_HealthyChunker_StandsAsSplits(t *testing.T) {
	k := worker.BoundaryBatchMaxForTest
	cases := []struct {
		name      string
		messages  int  // alternating messages in the refused conversation
		oldest    bool // the refused conversation is enqueued before the answered one
		wantCalls int  // Resolver requests for the refused conversation
		wantQuiet int  // retries left out of the log, reported on the completion line
	}{
		// One request, then nothing.
		{name: "one_boundary_newest", messages: 2, wantCalls: 1},
		// 2n-1 requests for n boundaries, then nothing.
		{name: "every_boundary_newest", messages: 4, wantCalls: 5},
		// A full call of k boundaries and one of 2: 2k-1 and 3 requests.
		{name: "two_calls_newest", messages: k + 3, wantCalls: 2*k - 1 + 3},
		// 2n-1 with no probe, one for each of its 3 other rows, then 2n-1.
		{name: "every_boundary_oldest", messages: 4, oldest: true, wantCalls: 5 + 3 + 5, wantQuiet: 3},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newChunkHarness(t)
			clk := newFakeClock()
			res := &scriptedResolver{clock: clk, answer: func(bs []worker.UnresolvedBoundary) ([]worker.BoundaryVerdict, error) {
				if bs[0].Left.Source == testkit.ChunkFixtureSource {
					return nil, errOverContext()
				}
				return noSplit(bs), nil
			}}
			var log bytes.Buffer
			w := newPolicyChunkWorker(t, h, worker.ChunkOptions{Resolver: res, Clock: clk, Log: &log})
			refusedAt, answeredAt := 10*time.Hour, time.Duration(0)
			if c.oldest {
				refusedAt, answeredAt = answeredAt, refusedAt
			}
			answered := h.seedChunkSequence(answeredConv(answeredAt))
			refused := h.seedChunkSequence(alternatingConv("", "", refusedAt, 0, c.messages))
			rows := len(answered) + len(refused)

			drainClaims(t, h.ctx, w, 10*rows)

			if got, want := pendingCounts(t, h.ctx, h.store, coretype.PendingChunk), (store.PendingCounts{Done: rows}); got != want {
				t.Fatalf("pending_chunk counts = %+v, want %+v; log:\n%s", got, want, log.String())
			}
			assertConvChunks(t, h, testkit.ChunkFixtureSourceAlt, testkit.ChunkFixtureScope, [][]int64{itemIDs(answered)})
			assertScopeChunks(t, h, testkit.ChunkFixtureScope, nil)
			if got := res.sentFrom(testkit.ChunkFixtureSource); got != c.wantCalls {
				t.Fatalf("requests for the refused conversation = %d, want %d; all requests: %v", got, c.wantCalls, callShapes(res.Calls()))
			}
			// The answered conversation's request, then the probe.
			if got := res.sentFrom(testkit.ChunkFixtureSourceAlt); got != 2 {
				t.Fatalf("requests for the answered conversation = %d, want 2 (its request and one probe)", got)
			}
			// n boundaries in ceil(n/k) calls, each halved in full: 2n-2
			// halves for a single call, 2n-4 for two.
			n := c.messages - 1
			calls := (n + k - 1) / k
			done := linesWith(log.String(), "rejected a request for")
			if len(done) != 1 {
				t.Fatalf("completion lines = %d, want 1; log:\n%s", len(done), log.String())
			}
			for _, want := range []string{
				fmt.Sprintf("rejected a request for %d boundaries", min(n, k)),
				fmt.Sprintf("bisected into %d more requests, %d boundaries left as splits", 2*n-2*calls, n),
				"it rejected every request for this row, but still answers others",
			} {
				if !strings.Contains(done[0], want) {
					t.Fatalf("completion line lacks %q: %s", want, done[0])
				}
			}
			if c.wantQuiet == 0 {
				assertOnlyLine(t, log.String())
				return
			}
			if want := fmt.Sprintf("(plus %d retries not logged)", c.wantQuiet); !strings.Contains(done[0], want) {
				t.Fatalf("completion line lacks %q: %s", want, done[0])
			}
			if got := linesWith(log.String(), "will retry", chunkerRefusing); len(got) != 1 {
				t.Fatalf("retry lines = %d, want 1; log:\n%s", len(got), log.String())
			}
		})
	}
}

// TestChunkWorker_ChunkerRefusingEveryRequest_NothingFailedOrWritten
// covers a chunker sidecar that refuses every request however small (a
// context too small for any prompt, a server that cannot take the
// schema), from the start or after it answered a first conversation.
// Its refusals say nothing about the rows, so nothing is failed, split
// or written: every row of the conversation stays pending while the
// later conversation is chunked. The first attempt halves in full, 2n-1
// requests for n boundaries, plus the probe when an earlier request was
// answered; every later attempt stops at its first request. One line
// reports that the chunker appears to refuse every request, with its
// latest rejection; the other retries are left out of the log. Once the
// trial interval has passed, one attempt halves in full again, and its
// line reports the retries left out. When the chunker answers again, the
// conversation becomes one chunk: no boundary was kept as a split. Each
// case is one batch size, one way a request is refused, and its onset.
func TestChunkWorker_ChunkerRefusingEveryRequest_NothingFailedOrWritten(t *testing.T) {
	cases := []struct {
		name     string
		messages int    // alternating messages, so messages-1 boundaries
		err      error  // the answer to every request while refusing; nil answers no verdicts
		wantLast string // in the retry line: the latest rejection
		onset    bool   // the chunker answers a first conversation, then refuses
	}{
		{name: "from_start_one_boundary_http_400", messages: 2, err: errOverContext(), wantLast: "exceeds the available context size"},
		{name: "from_start_two_boundaries_http_413", messages: 3, err: llmRejected(413), wantLast: "status 413"},
		{name: "from_start_four_boundaries_http_422", messages: 5, err: llmRejected(422), wantLast: "status 422"},
		{name: "from_start_two_boundaries_no_verdicts", messages: 3, wantLast: "verdicts do not match the boundaries"},
		{name: "onset_one_boundary_http_400", messages: 2, err: errOverContext(), wantLast: "exceeds the available context size", onset: true},
		{name: "onset_four_boundaries_no_verdicts", messages: 5, wantLast: "verdicts do not match the boundaries", onset: true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newChunkHarness(t)
			clk := newFakeClock()
			refusing := !c.onset
			res := &scriptedResolver{clock: clk, answer: func(bs []worker.UnresolvedBoundary) ([]worker.BoundaryVerdict, error) {
				if refusing {
					return nil, c.err
				}
				return noSplit(bs), nil
			}}
			var log bytes.Buffer
			w := newPolicyChunkWorker(t, h, worker.ChunkOptions{Resolver: res, Clock: clk, Log: &log})
			done, probe := 0, 0
			if c.onset {
				answered := h.seedChunkSequence(answeredConv(0))
				drainClaims(t, h.ctx, w, len(answered))
				done, probe = len(answered), 1
				refusing = true
			}
			specs := alternatingConv("", "", 10*time.Hour, 0, c.messages)
			older := h.seedChunkSequence(specs)
			later := h.seedChunkSequence(laterConversation(specs[len(specs)-1].OffsetFromBase))
			done += len(later)
			n := len(older) - 1

			before := len(res.Calls())
			stats := drainClaims(t, h.ctx, w, 10*(len(older)+len(later)))

			if got, want := pendingCounts(t, h.ctx, h.store, coretype.PendingChunk), (store.PendingCounts{Pending: len(older), Done: done}); got != want {
				t.Fatalf("pending_chunk counts = %+v, want %+v", got, want)
			}
			assertScopeChunks(t, h, testkit.ChunkFixtureScope, nil)
			assertScopeChunks(t, h, testkit.ChunkFixtureScopeAlt, [][]int64{itemIDs(later)})
			attempts := stats.Failed
			if got, want := len(res.Calls())-before, 2*n-1+probe+attempts-1; got != want {
				t.Fatalf("Resolver requests = %d, want %d (%d halving, %d probe, then 1 for each of %d more attempts)",
					got, want, 2*n-1, probe, attempts-1)
			}
			assertOnlyLine(t, log.String(), "will retry: "+chunkerRefusing, c.wantLast)

			// The next trial.
			clk.advance(worker.RefusingTrialIntervalForTest)
			before = len(res.Calls())
			drainClaims(t, h.ctx, w, 1)
			if got, want := len(res.Calls())-before, 2*n-1+probe; got != want {
				t.Fatalf("trial attempt requests = %d, want %d", got, want)
			}
			before = len(res.Calls())
			drainClaims(t, h.ctx, w, 1)
			if got := len(res.Calls()) - before; got != 1 {
				t.Fatalf("requests of the attempt after the trial = %d, want 1", got)
			}
			lines := linesWith(log.String())
			if len(lines) != 2 {
				t.Fatalf("log lines after the trial = %d, want 2; log:\n%s", len(lines), log.String())
			}
			if want := fmt.Sprintf("(plus %d retries not logged)", attempts-1); !strings.Contains(lines[1], want) {
				t.Fatalf("trial's retry line lacks %q: %s", want, lines[1])
			}
			if got := pendingCounts(t, h.ctx, h.store, coretype.PendingChunk); got.Failed != 0 {
				t.Fatalf("failed rows after the trial = %d, want 0", got.Failed)
			}

			// The chunker answers again.
			refusing = false
			drainClaims(t, h.ctx, w, 10*len(older))
			if got, want := pendingCounts(t, h.ctx, h.store, coretype.PendingChunk), (store.PendingCounts{Done: done + len(older)}); got != want {
				t.Fatalf("pending_chunk counts after recovery = %+v, want %+v", got, want)
			}
			assertScopeChunks(t, h, testkit.ChunkFixtureScope, [][]int64{itemIDs(older)})
		})
	}
}

// TestChunkWorker_RefusingChunkerRecovered_TrialBisectsAndTurnsHealthy
// covers a chunker that refused every request and comes back with a
// context smaller than every pending row's batch, so each row's first
// request is still refused. While the breaker is refusing, each attempt
// stops at that request and the rows wait. The next trial attempt
// halves its batch in full; the halves are answered, its conversation is
// chunked and the breaker turns healthy, so the other conversation's
// next attempt halves at once, with no further trial: every row
// completes and both conversations become one chunk each.
func TestChunkWorker_RefusingChunkerRecovered_TrialBisectsAndTurnsHealthy(t *testing.T) {
	h := newChunkHarness(t)
	clk := newFakeClock()
	fits := 0 // the most boundaries one request can carry; 0 refuses every request
	res := &scriptedResolver{clock: clk, answer: func(bs []worker.UnresolvedBoundary) ([]worker.BoundaryVerdict, error) {
		if len(bs) > fits {
			return nil, errOverContext()
		}
		return noSplit(bs), nil
	}}
	w := newPolicyChunkWorker(t, h, worker.ChunkOptions{Resolver: res, Clock: clk})
	first := h.seedChunkSequence(alternatingSpecs(4))
	second := h.seedChunkSequence(alternatingConv(testkit.ChunkFixtureSourceAlt, "", 10*time.Hour, 201, 4))
	rows, n := len(first)+len(second), len(first)-1

	// Refusing from the start; then back, but only for one boundary at
	// a time.
	drainClaims(t, h.ctx, w, rows)
	fits = 1
	before := len(res.Calls())
	drainClaims(t, h.ctx, w, rows)
	if got := len(res.Calls()) - before; got != rows {
		t.Fatalf("requests while refusing = %d, want %d (one per attempt)", got, rows)
	}
	if got, want := pendingCounts(t, h.ctx, h.store, coretype.PendingChunk), (store.PendingCounts{Pending: rows}); got != want {
		t.Fatalf("pending_chunk counts before the trial = %+v, want %+v", got, want)
	}

	clk.advance(worker.RefusingTrialIntervalForTest)
	before = len(res.Calls())
	drainClaims(t, h.ctx, w, 10*rows)

	if got, want := pendingCounts(t, h.ctx, h.store, coretype.PendingChunk), (store.PendingCounts{Done: rows}); got != want {
		t.Fatalf("pending_chunk counts = %+v, want %+v", got, want)
	}
	assertScopeChunks(t, h, testkit.ChunkFixtureScope, [][]int64{itemIDs(first)})
	assertConvChunks(t, h, testkit.ChunkFixtureSourceAlt, testkit.ChunkFixtureScope, [][]int64{itemIDs(second)})
	if got, want := len(res.Calls())-before, 2*(2*n-1); got != want {
		t.Fatalf("requests after the trial interval = %d, want %d (each conversation halved in full once)", got, want)
	}
}

// assertUncheckedRetry checks that log holds exactly one retry line and
// that it reports the attempt stopped because the probe of backend
// failed as unreachable after a rejection holding rejection: whether
// backend still answers other requests is unknown, so no line says it
// appears to refuse every request, and the retry line carries no
// workaround note.
func assertUncheckedRetry(t *testing.T, log, backend, rejection string) {
	t.Helper()
	retries := linesWith(log, "will retry")
	if len(retries) != 1 {
		t.Fatalf("retry lines = %d, want 1; log:\n%s", len(retries), log)
	}
	for _, want := range []string{
		"will retry: could not check whether the " + backend + " still answers other requests, its probe failed: ",
		"connection refused",
		"; its latest rejection: ",
		rejection,
	} {
		if !strings.Contains(retries[0], want) {
			t.Fatalf("retry line lacks %q: %s", want, retries[0])
		}
	}
	for _, unwanted := range []string{"tier-2 resolver rejected", "embedder rejected the chunk text"} {
		if strings.Contains(retries[0], unwanted) {
			t.Fatalf("retry line carries a workaround note (%q): %s", unwanted, retries[0])
		}
	}
	if got := linesWith(log, "appears to refuse every request"); len(got) != 0 {
		t.Fatalf("lines saying a backend appears to refuse every request = %v, want none", got)
	}
}

// TestChunkWorker_ProbeUnreachable_ChangesNothing covers a probe that
// fails as unreachable, for each backend. The backend answers one
// conversation, then rejects every request of a second one: the
// chunker its Resolver requests (two boundaries, so halving sends three
// requests), the embedder its chunk text (one span of two items, too
// small to halve). The first attempt's probe finds the backend
// unreachable: that proves nothing, so the attempt keeps nothing and is
// retried, its one retry line says the probe failed rather than that
// the backend appears to refuse every request, and the breaker stays
// healthy. The next attempt therefore works around in full again rather
// than stopping at its first request; its probe is answered and the row
// completes, with both boundaries as splits or the span given up, and
// the conversation's other rows skip what it kept.
func TestChunkWorker_ProbeUnreachable_ChangesNothing(t *testing.T) {
	t.Run("chunker", func(t *testing.T) {
		h := newChunkHarness(t)
		clk := newFakeClock()
		answeredSends := 0
		res := &scriptedResolver{clock: clk, answer: func(bs []worker.UnresolvedBoundary) ([]worker.BoundaryVerdict, error) {
			if bs[0].Left.Source == testkit.ChunkFixtureSource {
				return nil, errOverContext()
			}
			answeredSends++
			if answeredSends == 2 { // the first probe
				return nil, &llm.UnreachableError{Op: "complete", Err: errors.New("connection refused")}
			}
			return noSplit(bs), nil
		}}
		var log bytes.Buffer
		w := newPolicyChunkWorker(t, h, worker.ChunkOptions{Resolver: res, Clock: clk, Log: &log})
		answered := h.seedChunkSequence(answeredConv(0))
		refused := h.seedChunkSequence(alternatingConv("", "", 10*time.Hour, 0, 3))
		rows := len(answered) + len(refused)

		drainClaims(t, h.ctx, w, 10*rows)

		if got, want := pendingCounts(t, h.ctx, h.store, coretype.PendingChunk), (store.PendingCounts{Done: rows}); got != want {
			t.Fatalf("pending_chunk counts = %+v, want %+v; log:\n%s", got, want, log.String())
		}
		assertScopeChunks(t, h, testkit.ChunkFixtureScope, nil)
		if got := res.sentFrom(testkit.ChunkFixtureSource); got != 2*3 {
			t.Fatalf("requests for the refused conversation = %d, want 6 (two attempts halving in full)", got)
		}
		if answeredSends != 3 {
			t.Fatalf("requests for the answered conversation = %d, want 3 (its request and two probes)", answeredSends)
		}
		assertUncheckedRetry(t, log.String(), "chunker", "exceeds the available context size")
		if got := linesWith(log.String(), "2 boundaries left as splits"); len(got) != 1 {
			t.Fatalf("completion lines = %d, want 1; log:\n%s", len(got), log.String())
		}
	})
	t.Run("embedder", func(t *testing.T) {
		h := newChunkHarness(t)
		clk := newFakeClock()
		answeredSends := 0
		emb := &slowEmbedder{Embedder: h.emb, clock: clk, fail: func(text string) error {
			if strings.Contains(text, testkit.ChunkTextA) {
				return embedRejected(422)
			}
			if strings.Contains(text, testkit.ChunkTextD) {
				answeredSends++
				if answeredSends == 2 { // the first probe
					return &core.BackendUnreachableError{Op: "embed", Err: errors.New("connection refused")}
				}
			}
			return nil
		}}
		var log bytes.Buffer
		w := newPolicyChunkWorker(t, h, worker.ChunkOptions{Embedder: emb, Clock: clk, Log: &log})
		answered := h.seedChunkSequence(laterConversation(0))
		drainClaims(t, h.ctx, w, len(answered))
		refused := h.seedChunkSequence([]testkit.ChunkMsgSpec{
			{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 10 * time.Hour},
			{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: 10*time.Hour + time.Minute},
		})

		drainClaims(t, h.ctx, w, 10*len(refused))

		if got, want := pendingCounts(t, h.ctx, h.store, coretype.PendingChunk), (store.PendingCounts{Done: len(answered) + len(refused)}); got != want {
			t.Fatalf("pending_chunk counts = %+v, want %+v; log:\n%s", got, want, log.String())
		}
		assertScopeChunks(t, h, testkit.ChunkFixtureScope, nil)
		if got := emb.callsWith(testkit.ChunkTextA); got != 2 {
			t.Fatalf("sends of the refused conversation's chunk text = %d, want 2 (two attempts, none after the give-up)", got)
		}
		if answeredSends != 3 {
			t.Fatalf("sends of the answered conversation's chunk text = %d, want 3 (its own and two probes)", answeredSends)
		}
		assertUncheckedRetry(t, log.String(), "embedder", "(status 422)")
		if got := linesWith(log.String(), "gave up on 1 pieces"); len(got) != 1 {
			t.Fatalf("give-up lines = %d, want 1; log:\n%s", len(got), log.String())
		}
	})
}

// TestChunkWorker_RejectedSpan_SplitAndGiveUp covers chunk texts the
// embedder rejects (over its token limit, say). A rejected span is
// halved into two pieces of at least two items each, recursively, and
// the pieces it accepts are written; a piece of two or three items that
// is still rejected is given up. Some request of the attempt was
// answered, so the rejections are the row's own: the row completes, one
// line reports the given-up pieces by item range, and the
// conversation's later rows skip their items, sending nothing, so the
// embedder's calls are exactly those of the first row. That holds for
// two pieces given up apart too: left in, their items would form one
// new span around the chunks written between them, which the embedder
// rejects again. The rows' other spans are written either way, and so
// are the pieces in a conversation whose thread grouping generation is
// not 0 (a root stored after its replies before the drain): each piece
// is written under the generation the attempt read, which the store
// still holds, so it is not skipped and the row is not sent back. Any
// other failure stops the row at once: no other span is tried, nothing
// is halved, and every row stays pending.
func TestChunkWorker_RejectedSpan_SplitAndGiveUp(t *testing.T) {
	a, b, cc, d := testkit.ChunkTextA, testkit.ChunkTextB, testkit.ChunkTextC, testkit.ChunkTextD
	e, f, g, hh := testkit.ChunkTextE, testkit.ChunkTextF, testkit.ChunkTextG, testkit.ChunkTextH
	cases := []struct {
		name       string
		spans      [][]string // each span's texts; spans lie more than ChunkTimeGapThreshold apart
		regrouped  bool       // one span, a thread whose first item is the root of the others, stored after them
		reject     []string   // the embedder fails every chunk text holding one of these
		err        error      // its answer to those
		outage     bool       // err is not a rejection
		wantChunks [][]int    // item indexes of each chunk written, in write order
		wantGaveUp [][2]int   // first and last item index of each piece given up
		wantCalls  int        // EmbedOne calls
	}{
		{
			name:  "rejected_span_other_span_written",
			spans: [][]string{{a, b}, {cc, d}}, reject: []string{a}, err: embedRejected(422),
			wantChunks: [][]int{{2, 3}}, wantGaveUp: [][2]int{{0, 1}}, wantCalls: 2,
		},
		{
			name:  "span_halved_rejected_piece_given_up",
			spans: [][]string{{a, b, cc, d, e, f}}, reject: []string{a}, err: embedRejected(413),
			wantChunks: [][]int{{3, 4, 5}}, wantGaveUp: [][2]int{{0, 2}}, wantCalls: 3,
		},
		{
			name:  "span_halved_recursively",
			spans: [][]string{{a, b, cc, d, e, f, g, hh}}, reject: []string{cc}, err: embedUndecodable(),
			wantChunks: [][]int{{0, 1}, {4, 5, 6, 7}}, wantGaveUp: [][2]int{{2, 3}}, wantCalls: 5,
		},
		{
			// Each half reaches the store through one of writeSpan's two
			// recursive calls: [0 1] through the first twice, [4 5 6 7]
			// through the second.
			name:  "span_halved_recursively_after_a_thread_regroup",
			spans: [][]string{{a, b, cc, d, e, f, g, hh}}, regrouped: true, reject: []string{cc}, err: embedUndecodable(),
			wantChunks: [][]int{{0, 1}, {4, 5, 6, 7}}, wantGaveUp: [][2]int{{2, 3}}, wantCalls: 5,
		},
		{
			name:  "two_pieces_given_up_apart",
			spans: [][]string{{a, b, cc, d, e, f, g, hh}}, reject: []string{a, hh}, err: embedRejected(422),
			wantChunks: [][]int{{2, 3}, {4, 5}}, wantGaveUp: [][2]int{{0, 1}, {6, 7}}, wantCalls: 7,
		},
		{
			name:  "embedder_unreachable",
			spans: [][]string{{a, b}, {cc, d}}, reject: []string{a}, outage: true,
			err: &core.BackendUnreachableError{Op: "embed", Err: errors.New("connection refused")},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newChunkHarness(t)
			clk := newFakeClock()
			emb := &slowEmbedder{Embedder: h.emb, clock: clk, fail: func(text string) error {
				for _, r := range c.reject {
					if strings.Contains(text, r) {
						return c.err
					}
				}
				return nil
			}}
			var log bytes.Buffer
			w := newPolicyChunkWorker(t, h, worker.ChunkOptions{Embedder: emb, Clock: clk, Log: &log})
			var specs []testkit.ChunkMsgSpec
			for s, texts := range c.spans {
				for i, text := range texts {
					specs = append(specs, testkit.ChunkMsgSpec{
						Author: testkit.ChunkAuthorAlpha, Text: text,
						OffsetFromBase: time.Duration(s)*2*worker.ChunkTimeGapThreshold + time.Duration(i)*time.Minute,
					})
				}
			}
			var items []coretype.Item
			if c.regrouped {
				items = seedRegroupedThread(t, h, specs)
			} else {
				items = h.seedChunkSequence(specs)
			}

			drainClaims(t, h.ctx, w, 10*len(items))

			counts := pendingCounts(t, h.ctx, h.store, coretype.PendingChunk)
			if c.outage {
				if want := (store.PendingCounts{Pending: len(items)}); counts != want {
					t.Fatalf("pending_chunk counts = %+v, want %+v (never failed)", counts, want)
				}
				assertScopeChunks(t, h, testkit.ChunkFixtureScope, nil)
				if got := emb.callsWith(cc); got != 0 {
					t.Fatalf("second span embedded %d times, want 0 (an outage stops the row)", got)
				}
				if got, want := emb.calls(), emb.callsWith(a+"\n"+b); got != want || got < len(items) {
					t.Fatalf("embed calls = %d, of the whole first span %d; want every call the whole span, at least %d (retried, never halved)",
						got, want, len(items))
				}
				return
			}
			if want := (store.PendingCounts{Done: len(items)}); counts != want {
				t.Fatalf("pending_chunk counts = %+v, want %+v; log:\n%s", counts, want, log.String())
			}
			var want [][]int64
			for _, idx := range c.wantChunks {
				var ids []int64
				for _, i := range idx {
					ids = append(ids, items[i].ID)
				}
				want = append(want, ids)
			}
			assertScopeChunks(t, h, testkit.ChunkFixtureScope, want)
			if got := emb.calls(); got != c.wantCalls {
				t.Fatalf("embed calls = %d, want %d (the first row's, and none from later rows)", got, c.wantCalls)
			}
			subs := []string{
				fmt.Sprintf("gave up on %d pieces", len(c.wantGaveUp)),
				givenUpUntil,
			}
			for _, p := range c.wantGaveUp {
				subs = append(subs, fmt.Sprintf("items %d-%d", items[p[0]].ID, items[p[1]].ID))
			}
			assertOnlyLine(t, log.String(), subs...)
		})
	}
}

// seedRegroupedThread stores specs, in time order, as one thread
// (ChunkConnectorRootA) of the fixture conversation, each with its chunk
// row: the replies first, then the root, specs[0], whose insert
// regroups them, so the conversation's thread grouping generation is 1.
// It returns the items in time order.
func seedRegroupedThread(t *testing.T, h *chunkHarness, specs []testkit.ChunkMsgSpec) []coretype.Item {
	t.Helper()
	if err := h.store.UpsertConversation(h.ctx, store.ConversationDescriptor{
		Instance: testkit.ChunkFixtureSource, NativeID: testkit.ChunkFixtureScope, Kind: testkit.ChunkConnectorKind,
	}); err != nil {
		t.Fatalf("UpsertConversation: %v", err)
	}
	for i := range specs {
		specs[i].ID, specs[i].ThreadKey = int64(i+1), testkit.ChunkConnectorRootA
	}
	replies := h.seedChunkSequence(specs[1:])
	root := storeThreadItem(t, h, specs[0], nil, testkit.ChunkConnectorRootA, true)
	if gen, err := h.store.ThreadGroupingGeneration(h.ctx, testkit.ChunkFixtureSource, testkit.ChunkFixtureScope); err != nil || gen != 1 {
		t.Fatalf("premise: thread grouping generation = %d, %v; want 1, from the root's regroup", gen, err)
	}
	return append([]coretype.Item{root}, replies...)
}

// givenUpUntil is the stable part of the line for a completed row that
// gave up on pieces, saying how long later rows skip them.
const givenUpUntil = "skipped by later rows until one of their items is edited or deleted, or recall restarts: items "

// TestChunkWorker_GivenUpPiece_RetriedAfterEditOrDelete covers a piece
// given up on (writeSpan) one of whose items changes. One author's six
// messages a minute apart make one span; the embedder rejects every
// chunk text holding the first message's text, so the first row writes
// [3 4 5] and gives up on [0 1 2], which later rows skip. Then:
//
//   - an edit of one of its items (store.PropagateEdit): the edit's row
//     sends the piece's items again, and writes them when the embedder
//     accepts the new text (edit_rejected_item), or gives them up again,
//     with a line for it, when it still rejects them (edit_other_item);
//   - a deletion of one of its items (store.PropagateDelete): the
//     deletion enqueues no chunk row, the item being in no chunk, so the
//     next row of the conversation, here a later message's, sends the
//     piece's other items again, written or given up likewise;
//   - an edit outside the piece (edit_outside_piece) re-chunks the edited
//     item's chunk, and the piece stays given up: its items are not sent.
//
// Every row is done.
func TestChunkWorker_GivenUpPiece_RetriedAfterEditOrDelete(t *testing.T) {
	texts := []string{
		testkit.ChunkTextA, testkit.ChunkTextB, testkit.ChunkTextC,
		testkit.ChunkTextD, testkit.ChunkTextE, testkit.ChunkTextF,
	}
	cases := []struct {
		name       string
		edit, del  int     // the item edited (to ChunkTextG) or deleted; -1 for none
		wantChunks [][]int // the chunks, by item, in write order
		resent     bool    // the piece's remaining items are sent again
		gaveUp     [2]int  // first and last item of the piece given up again, when resent
	}{
		{name: "edit_rejected_item", edit: 0, del: -1, resent: true, wantChunks: [][]int{{3, 4, 5}, {0, 1, 2}}},
		{name: "edit_other_item", edit: 1, del: -1, resent: true, gaveUp: [2]int{0, 2}, wantChunks: [][]int{{3, 4, 5}}},
		{name: "delete_rejected_item", edit: -1, del: 0, resent: true, wantChunks: [][]int{{3, 4, 5}, {1, 2}}},
		{name: "delete_other_item", edit: -1, del: 1, resent: true, gaveUp: [2]int{0, 2}, wantChunks: [][]int{{3, 4, 5}}},
		{name: "edit_outside_piece", edit: 4, del: -1, wantChunks: [][]int{{3, 4, 5}}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newChunkHarness(t)
			clk := newFakeClock()
			emb := &slowEmbedder{Embedder: h.emb, clock: clk, fail: func(text string) error {
				if strings.Contains(text, testkit.ChunkTextA) {
					return embedRejected(413)
				}
				return nil
			}}
			var log bytes.Buffer
			w := newPolicyChunkWorker(t, h, worker.ChunkOptions{Embedder: emb, Clock: clk, Log: &log})
			specs := make([]testkit.ChunkMsgSpec, len(texts))
			for i, text := range texts {
				specs[i] = testkit.ChunkMsgSpec{Author: testkit.ChunkAuthorAlpha, Text: text, OffsetFromBase: time.Duration(i) * time.Minute}
			}
			items := h.seedChunkSequence(specs)
			drainClaims(t, h.ctx, w, 2*len(items))
			assertScopeChunks(t, h, testkit.ChunkFixtureScope, [][]int64{itemIDs(items[3:])})
			if lines := linesWith(log.String(), fmt.Sprintf("items %d-%d", items[0].ID, items[2].ID)); len(lines) != 1 {
				t.Fatalf("lines giving up on the piece = %d, want 1; log:\n%s", len(lines), log.String())
			}
			log.Reset()
			piece := emb.callsWith(testkit.ChunkTextC) // the piece's item 2 is never edited or deleted

			switch {
			case c.edit >= 0:
				if err := h.store.PropagateEdit(h.ctx, store.EditPropagation{ItemID: items[c.edit].ID, NewText: testkit.ChunkTextG}); err != nil {
					t.Fatalf("PropagateEdit: %v", err)
				}
			default:
				if err := h.store.PropagateDelete(h.ctx, store.DeletePropagation{ItemID: items[c.del].ID}); err != nil {
					t.Fatalf("PropagateDelete: %v", err)
				}
				if got := pendingCounts(t, h.ctx, h.store, coretype.PendingChunk).Pending; got != 0 {
					t.Fatalf("pending chunk rows after the deletion = %d, want 0", got)
				}
				h.seedChunkSequence([]testkit.ChunkMsgSpec{{
					ID: 50, Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextH,
					OffsetFromBase: specs[len(specs)-1].OffsetFromBase + 2*worker.ChunkTimeGapThreshold,
				}})
			}
			drainClaims(t, h.ctx, w, 10)

			if got, want := pendingCounts(t, h.ctx, h.store, coretype.PendingChunk), (store.PendingCounts{Done: len(items) + 1}); got != want {
				t.Fatalf("pending_chunk counts = %+v, want %+v; log:\n%s", got, want, log.String())
			}
			var want [][]int64
			for _, idx := range c.wantChunks {
				var ids []int64
				for _, i := range idx {
					ids = append(ids, items[i].ID)
				}
				want = append(want, ids)
			}
			assertScopeChunks(t, h, testkit.ChunkFixtureScope, want)
			wantSends := 0
			if c.resent {
				wantSends = 1
			}
			if got := emb.callsWith(testkit.ChunkTextC) - piece; got != wantSends {
				t.Fatalf("sends of the piece's items after the change = %d, want %d", got, wantSends)
			}
			if c.gaveUp == ([2]int{}) {
				if s := strings.TrimSpace(log.String()); s != "" {
					t.Fatalf("log after the change = %q, want nothing", s)
				}
				return
			}
			assertOnlyLine(t, log.String(), "gave up on 1 pieces",
				givenUpUntil+fmt.Sprintf("%d-%d", items[c.gaveUp[0]].ID, items[c.gaveUp[1]].ID))
		})
	}
}

// A late reply re-keys a given-up root without changing its text or the
// grouping generation. The same worker must derive the newly valid span.
func TestChunkWorker_GivenUpPiece_RetriedAfterLateThreadRekey(t *testing.T) {
	h := newChunkHarness(t)
	if err := h.store.UpsertConversation(h.ctx, store.ConversationDescriptor{
		Instance: testkit.ChunkFixtureSource, NativeID: testkit.ChunkFixtureScope, Kind: testkit.ChunkConnectorKind,
	}); err != nil {
		t.Fatalf("UpsertConversation: %v", err)
	}
	a, b, c := testkit.ChunkTextA, testkit.ChunkTextB, testkit.ChunkTextC
	specs := []testkit.ChunkMsgSpec{
		{ID: 1, Author: testkit.ChunkAuthorGamma, Text: a, Connector: true},
		{ID: 2, Author: testkit.ChunkAuthorGamma, Text: c, Connector: true, OffsetFromBase: 4 * time.Minute},
		{ID: 3, Author: testkit.ChunkAuthorGamma, Text: testkit.ChunkTextD, Connector: true, OffsetFromBase: 2 * worker.ChunkTimeGapThreshold},
		{ID: 4, Author: testkit.ChunkAuthorGamma, Text: testkit.ChunkTextE, Connector: true, OffsetFromBase: 2*worker.ChunkTimeGapThreshold + time.Minute},
	}
	var items []coretype.Item
	for _, spec := range specs {
		items = append(items, storeThreadItem(t, h, spec, nil, "", true))
	}
	root := items[0]
	clk := newFakeClock()
	emb := &slowEmbedder{Embedder: h.emb, clock: clk, fail: func(text string) error {
		// Only A/C is rejected; A/B is accepted without changing the backend.
		if text == a+"\n"+c {
			return embedRejected(413)
		}
		return nil
	}}
	var log bytes.Buffer
	w := newPolicyChunkWorker(t, h, worker.ChunkOptions{Embedder: emb, Clock: clk, Log: &log})

	// The separate D/E span confirms that A/C's rejection is not an outage.
	drainClaims(t, h.ctx, w, 1)
	assertScopeChunks(t, h, root.Scope, [][]int64{itemIDs(items[2:])})
	assertOnlyLine(t, log.String(), "gave up on 1 pieces", fmt.Sprintf("items %d-%d", root.ID, items[1].ID))
	if got := emb.calls(); got != 2 {
		t.Fatalf("first row embed calls = %d, want 2 (rejected A/C and accepted D/E)", got)
	}
	// Later jobs must still suppress the unchanged rejected piece.
	drainClaims(t, h.ctx, w, len(items)-1)
	if got := emb.calls(); got != 2 {
		t.Fatalf("embed calls before rekey = %d, want 2 (unchanged A/C stays suppressed)", got)
	}
	if got := pendingCounts(t, h.ctx, h.store, coretype.PendingChunk); got != (store.PendingCounts{Done: 4}) {
		t.Fatalf("chunk queue before rekey = %+v, want all four rows done", got)
	}
	t.Log("before rekey: A/C given up, D/E written, unchanged later jobs suppressed; four jobs done, two embed calls")

	// B lands between A and C in timestamp order, through the real connector
	// transaction, which re-keys A and enqueues both A's and B's chunk jobs.
	reply := storeThreadItem(t, h, testkit.ChunkMsgSpec{
		ID: 100, Author: testkit.ChunkAuthorGamma, Text: b, Connector: true,
		OffsetFromBase: 2 * time.Minute, ThreadKey: testkit.ChunkConnectorRootA,
	}, &store.ThreadRootRekey{ExternalID: root.ExternalID, ThreadKey: testkit.ChunkConnectorRootA}, "", true)
	batch, err := h.store.ListItemsChronological(h.ctx, root.Source, root.Scope)
	if err != nil {
		t.Fatalf("ListItemsChronological: %v", err)
	}
	if got, want := itemIDs(batch), []int64{root.ID, reply.ID, items[1].ID, items[2].ID, items[3].ID}; !slices.Equal(got, want) {
		t.Fatalf("items after rekey = %v, want %v", got, want)
	}
	if got := batch[0]; got.Text != root.Text || got.MetadataJSON == root.MetadataJSON || got.MetadataJSON != reply.MetadataJSON {
		t.Fatalf("rekeyed root = %+v, want unchanged text and the reply's thread metadata %q", got, reply.MetadataJSON)
	}
	if gen, err := h.store.ThreadGroupingGeneration(h.ctx, root.Source, root.Scope); err != nil || gen != 0 {
		t.Fatalf("thread grouping generation = %d, %v; want 0 (metadata-only late rekey)", gen, err)
	}
	if got := pendingCounts(t, h.ctx, h.store, coretype.PendingChunk); got != (store.PendingCounts{Pending: 2, Done: 4}) {
		t.Fatalf("chunk queue after rekey = %+v, want the root and reply pending", got)
	}

	drainClaims(t, h.ctx, w, 2)
	counts := pendingCounts(t, h.ctx, h.store, coretype.PendingChunk)
	t.Logf("after metadata-only rekey: chunks=%d, extra embed calls=%d, queue=%+v", h.countChunks(), emb.calls()-2, counts)
	if counts != (store.PendingCounts{Done: 6}) {
		t.Fatalf("chunk queue after drain = %+v, want all six rows done", counts)
	}
	assertScopeChunks(t, h, root.Scope, [][]int64{itemIDs(items[2:]), {root.ID, reply.ID}})
	if got, want := h.listChunks()[1].ChunkText, a+"\n"+b; got != want {
		t.Errorf("rekeyed chunk text = %q, want %q", got, want)
	}
	if got := emb.calls(); got != 3 {
		t.Errorf("embed calls after rekey = %d, want 3 (only A/B newly embedded)", got)
	}
}

// TestChunkWorker_EmbedderRefusingEveryRequest_NothingGivenUp covers an
// embedder that refuses every chunk text, from the start or after it
// answered a first conversation, with a rejection status or with
// answers that do not decode. The conversation's one span (two items,
// too small to halve) would be given up if the refusal were the row's
// own, but no request of the attempt was answered and the probe (when
// there is one) is refused too, so nothing is given up or written and
// every row stays pending: one request per attempt, plus the probe
// once, and one line saying the embedder appears to refuse every
// request. When the embedder answers again, the span is written: it was
// not remembered as given up.
func TestChunkWorker_EmbedderRefusingEveryRequest_NothingGivenUp(t *testing.T) {
	cases := []struct {
		name  string
		err   error
		onset bool // the embedder answers a first conversation, then refuses
	}{
		{name: "from_start_http_413", err: embedRejected(413)},
		{name: "from_start_undecodable_status_0", err: embedUndecodable()},
		{name: "onset_http_422", err: embedRejected(422), onset: true},
		{name: "onset_undecodable_status_0", err: embedUndecodable(), onset: true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newChunkHarness(t)
			clk := newFakeClock()
			refusing := !c.onset
			emb := &slowEmbedder{Embedder: h.emb, clock: clk, fail: func(string) error {
				if refusing {
					return c.err
				}
				return nil
			}}
			var log bytes.Buffer
			w := newPolicyChunkWorker(t, h, worker.ChunkOptions{Embedder: emb, Clock: clk, Log: &log})
			done, probe := 0, 0
			if c.onset {
				answered := h.seedChunkSequence(laterConversation(0))
				drainClaims(t, h.ctx, w, len(answered))
				done, probe = len(answered), 1
				refusing = true
			}
			conv := h.seedChunkSequence([]testkit.ChunkMsgSpec{
				{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 10 * time.Hour},
				{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: 10*time.Hour + time.Minute},
			})

			before := emb.calls()
			stats := drainClaims(t, h.ctx, w, 10*len(conv))

			if got, want := pendingCounts(t, h.ctx, h.store, coretype.PendingChunk), (store.PendingCounts{Pending: len(conv), Done: done}); got != want {
				t.Fatalf("pending_chunk counts = %+v, want %+v", got, want)
			}
			assertScopeChunks(t, h, testkit.ChunkFixtureScope, nil)
			if got, want := emb.calls()-before, stats.Failed+probe; got != want {
				t.Fatalf("embed calls = %d, want %d (one per attempt, %d probe)", got, want, probe)
			}
			if got := emb.callsWith(testkit.ChunkTextD); got != 2*probe {
				t.Fatalf("sends of the answered conversation's text = %d, want %d", got, 2*probe)
			}
			assertOnlyLine(t, log.String(), "will retry: "+embedderRefusing)

			refusing = false
			drainClaims(t, h.ctx, w, 10*len(conv))
			if got, want := pendingCounts(t, h.ctx, h.store, coretype.PendingChunk), (store.PendingCounts{Done: done + len(conv)}); got != want {
				t.Fatalf("pending_chunk counts after recovery = %+v, want %+v", got, want)
			}
			assertScopeChunks(t, h, testkit.ChunkFixtureScope, [][]int64{itemIDs(conv)})
		})
	}
}

// TestChunkWorker_LLMResolverVerdictMismatch_Bisects runs the
// production LLMBoundaryResolver over a model that always answers with
// one decision. Its count check rejects every request for two or more
// boundaries; the chunker must treat that as a rejection and halve,
// not retry the row: each one-boundary request then gets its merge,
// and the three messages become one chunk.
func TestChunkWorker_LLMResolverVerdictMismatch_Bisects(t *testing.T) {
	h := newChunkHarness(t)
	model := &stubLLMClient{response: `{"decisions":[{"index":1,"split":false}]}`}
	res, err := worker.NewLLMBoundaryResolver(model)
	if err != nil {
		t.Fatalf("NewLLMBoundaryResolver: %v", err)
	}
	w := newPolicyChunkWorker(t, h, worker.ChunkOptions{Resolver: res, Clock: newFakeClock()})
	items := h.seedChunkSequence(alternatingSpecs(3))

	drainClaims(t, h.ctx, w, 10*len(items))

	if got, want := pendingCounts(t, h.ctx, h.store, coretype.PendingChunk), (store.PendingCounts{Done: len(items)}); got != want {
		t.Fatalf("pending_chunk counts = %+v, want %+v", got, want)
	}
	assertScopeChunks(t, h, testkit.ChunkFixtureScope, [][]int64{itemIDs(items)})
	if got := model.completeCalls.Load(); got != 3 {
		t.Fatalf("Complete calls = %d, want 3 (the two-boundary request, then one per half)", got)
	}
}

// rowFailureRig is the setup of the row-failure tests: an older
// conversation of three alternating messages (one Resolver request for
// two boundaries, one span of three items) whose requests fail as
// scripted, and a later conversation that always succeeds.
type rowFailureRig struct {
	h            *chunkHarness
	clk          *fakeClock
	res          *scriptedResolver
	emb          *slowEmbedder
	w            *worker.ChunkWorker
	log          *bytes.Buffer
	older, later []coretype.Item
}

// newRowFailureRig builds a rowFailureRig. The Resolver answers every
// request with resolverErr when it is set; otherwise, when halve is set,
// it rejects the two-boundary request as over its context, and it
// merges every boundary it answers. The embedder answers the older
// conversation's chunk text with embedErr when it is set.
func newRowFailureRig(t *testing.T, resolverErr, embedErr error, halve bool) *rowFailureRig {
	t.Helper()
	h := newChunkHarness(t)
	clk := newFakeClock()
	res := &scriptedResolver{clock: clk, answer: func(bs []worker.UnresolvedBoundary) ([]worker.BoundaryVerdict, error) {
		switch {
		case resolverErr != nil:
			return nil, resolverErr
		case halve && len(bs) > 1:
			return nil, errOverContext()
		}
		return noSplit(bs), nil
	}}
	emb := &slowEmbedder{Embedder: h.emb, clock: clk, fail: func(text string) error {
		if embedErr != nil && strings.Contains(text, testkit.ChunkTextA) {
			return embedErr
		}
		return nil
	}}
	log := &bytes.Buffer{}
	w := newPolicyChunkWorker(t, h, worker.ChunkOptions{Resolver: res, Embedder: emb, Clock: clk, Log: log})
	specs := alternatingSpecs(3)
	older := h.seedChunkSequence(specs)
	later := h.seedChunkSequence(laterConversation(specs[len(specs)-1].OffsetFromBase))
	return &rowFailureRig{h: h, clk: clk, res: res, emb: emb, w: w, log: log, older: older, later: later}
}

// firstPass runs one claim per row and checks that the later
// conversation's rows came after every older row's first attempt and
// before any second one: the older rows are pending and the later
// conversation is chunked.
func (r *rowFailureRig) firstPass(t *testing.T) worker.Stats {
	t.Helper()
	stats := drainClaims(t, r.h.ctx, r.w, len(r.older)+len(r.later))
	if got, want := pendingCounts(t, r.h.ctx, r.h.store, coretype.PendingChunk), (store.PendingCounts{Pending: len(r.older), Done: len(r.later)}); got != want {
		t.Fatalf("pending_chunk counts after the first pass = %+v, want %+v", got, want)
	}
	assertScopeChunks(t, r.h, testkit.ChunkFixtureScopeAlt, [][]int64{itemIDs(r.later)})
	return stats
}

// firstAttemptRequests is how many Resolver requests the older
// conversation's first attempt sends: its request, and when that is
// halved, one per boundary as well.
func (r *rowFailureRig) firstAttemptRequests(halve bool) int {
	if !halve {
		return 1
	}
	return 2*(len(r.older)-1) - 1
}

// TestChunkWorker_RowFailurePolicy is the outcome table for a failure
// the worker cannot work around (rowFailureRig): an outage or 5xx, any
// other 4xx, or an untyped error, at the Resolver or at the embedder.
// The older rows stay pending however often they are tried, the later
// conversation is chunked in the first pass, a failing request is never
// halved, and one retry line a minute names the row's conversation and
// its error, the next with a count of the retries left out. An attempt
// that fails at the embedder carries its verdicts over, so only the
// first attempt asks the Resolver, and only its line names a halving.
func TestChunkWorker_RowFailurePolicy(t *testing.T) {
	type policyCase struct {
		name        string
		resolverErr error // answer to the older conversation's request
		embedErr    error // answer to the older conversation's chunk text
		halve       bool  // reject the two-boundary request, answer each half
	}
	unreachable := &core.BackendUnreachableError{Op: "embed", Err: errors.New("connection refused")}
	cases := []policyCase{
		{name: "resolver_unreachable", resolverErr: &llm.UnreachableError{Op: "complete", Err: errors.New("connection refused")}},
		{name: "resolver_http_503", resolverErr: &llm.UnreachableError{Op: "complete", Err: errors.New("HTTP 503: loading model")}},
		{name: "resolver_untyped_error", resolverErr: errors.New("synthetic untyped failure")},
		{name: "embedder_unreachable", embedErr: unreachable},
		{name: "embedder_unreachable_after_halving", embedErr: unreachable, halve: true},
	}
	// Any other 4xx is about the endpoint, the credentials or the load
	// (TEI's 424: its inference failed), not the row: retried like an
	// outage.
	for _, code := range []int{401, 403, 404, 405, 408, 429} {
		cases = append(cases, policyCase{name: fmt.Sprintf("resolver_http_%d", code), resolverErr: llmRejected(code)})
	}
	for _, code := range []int{401, 403, 404, 405, 424, 429} {
		cases = append(cases, policyCase{name: fmt.Sprintf("embedder_http_%d", code), embedErr: embedRejected(code)})
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newRowFailureRig(t, c.resolverErr, c.embedErr, c.halve)
			stats := r.firstPass(t)

			// Many more claims than the older rows need.
			const manyAttempts = 12
			stats.Failed += drainClaims(t, r.h.ctx, r.w, manyAttempts*len(r.older)).Failed

			if got, want := pendingCounts(t, r.h.ctx, r.h.store, coretype.PendingChunk), (store.PendingCounts{Pending: len(r.older), Done: len(r.later)}); got != want {
				t.Fatalf("pending_chunk counts = %+v, want %+v (never failed)", got, want)
			}
			assertScopeChunks(t, r.h, testkit.ChunkFixtureScope, nil)
			n := len(r.older) - 1
			requests := r.res.Calls()
			attempts, err := len(requests), c.resolverErr
			if c.embedErr != nil {
				attempts, err = r.emb.callsWith(testkit.ChunkTextA), c.embedErr
				if got, want := len(requests), r.firstAttemptRequests(c.halve); got != want {
					t.Fatalf("Resolver requests = %d, want %d (the first attempt's; the later ones reuse its verdicts)", got, want)
				}
			}
			for i, bs := range requests {
				if !c.halve && len(bs) != n {
					t.Fatalf("Resolver request %d carried %d boundaries, want %d (a failure that is not a rejection never halves)", i, len(bs), n)
				}
			}
			if want := (manyAttempts - 1) * len(r.older); attempts < want {
				t.Fatalf("attempts on the older conversation = %d, want at least %d (retried without limit)", attempts, want)
			}
			if got := linesWith(r.log.String(), "marked failed"); len(got) != 0 {
				t.Fatalf("terminal lines = %v, want none", got)
			}

			// Every retry so far fell within one minute of the first.
			if got := linesWith(r.log.String(), "will retry"); len(got) != 1 {
				t.Fatalf("retry lines = %d, want 1 (rate-limited); log:\n%s", len(got), r.log.String())
			}
			r.clk.advance(worker.RetryLogIntervalForTest)
			stats.Failed += drainClaims(t, r.h.ctx, r.w, 1).Failed
			retries := linesWith(r.log.String(), "will retry")
			if len(retries) != 2 {
				t.Fatalf("retry lines after %s = %d, want 2; log:\n%s", worker.RetryLogIntervalForTest, len(retries), r.log.String())
			}
			// The first is the first older row's first attempt.
			if want := fmt.Sprintf("(source %q, scope %q): will retry: %v", testkit.ChunkFixtureSource, testkit.ChunkFixtureScope, err); !strings.Contains(retries[0], want) {
				t.Fatalf("first retry line lacks %q: %s", want, retries[0])
			}
			// stats.Failed counts every retry; the first and the last
			// were logged.
			if want := fmt.Sprintf("(plus %d retries not logged)", stats.Failed-2); !strings.Contains(retries[1], want) {
				t.Fatalf("second retry line lacks %q: %s", want, retries[1])
			}
			assertHalvingNote(t, retries[0], c.halve, n)
			assertHalvingNote(t, retries[1], false, n)
		})
	}
}

// TestChunkWorker_SpanRejectedBeforeFirstAnswer_GivenUpOnceConfirmed
// covers an embedder rejection of the older conversation's one span
// (rowFailureRig: three items, too small to halve) that comes before the
// embedder has answered anything. In the first pass it is never the
// row's own: the first attempt finds no probe, so it gives nothing up and
// the breaker turns refusing, and the other older rows stop at their
// first request. Once the later conversation is answered, the first
// older row's next attempt gives the span up after the probe is
// answered, and the other older rows skip its items, sending neither
// backend anything and logging nothing: every row is done, the span is
// left unchunked, and the completion line reports the given-up items and
// the retries the rate limit left out. Only the first attempt asks the
// Resolver; the later ones reuse its verdicts. In the halving case its
// request is rejected as over the chunker's context and each half
// answered, which that attempt's retry line reports and the completion
// line does not.
func TestChunkWorker_SpanRejectedBeforeFirstAnswer_GivenUpOnceConfirmed(t *testing.T) {
	cases := []struct {
		name  string
		err   error
		halve bool
	}{
		{name: "embedder_400_wrapped", err: fmt.Errorf("write chunk: %w", embedRejected(400))},
		{name: "embedder_422_after_halving", err: embedRejected(422), halve: true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newRowFailureRig(t, nil, c.err, c.halve)
			r.firstPass(t)
			drainClaims(t, r.h.ctx, r.w, 10*len(r.older))

			if got, want := pendingCounts(t, r.h.ctx, r.h.store, coretype.PendingChunk), (store.PendingCounts{Done: len(r.older) + len(r.later)}); got != want {
				t.Fatalf("pending_chunk counts = %+v, want %+v; log:\n%s", got, want, r.log.String())
			}
			assertScopeChunks(t, r.h, testkit.ChunkFixtureScope, nil)
			// One per older row in the first pass, then the first row's
			// attempt that gives the span up.
			sends := len(r.older) + 1
			if got := r.emb.callsWith(testkit.ChunkTextA); got != sends {
				t.Fatalf("sends of the older conversation's chunk text = %d, want %d", got, sends)
			}
			// The later conversation's chunk text, then the probe.
			if got := r.emb.callsWith(testkit.ChunkTextD); got != 2 {
				t.Fatalf("sends of the later conversation's chunk text = %d, want 2", got)
			}
			if got, want := r.emb.calls(), sends+2; got != want {
				t.Fatalf("embed calls = %d, want %d (none from the rows after the give-up)", got, want)
			}
			if got, want := len(r.res.Calls()), r.firstAttemptRequests(c.halve); got != want {
				t.Fatalf("Resolver requests = %d, want %d (the first attempt's; the later ones reuse its verdicts)", got, want)
			}

			lines := linesWith(r.log.String())
			if len(lines) != 2 {
				t.Fatalf("log lines = %d, want 2 (the retry line, the give-up line); log:\n%s", len(lines), r.log.String())
			}
			retry, gaveUp := lines[0], lines[1]
			if !strings.Contains(retry, "will retry: "+embedderRefusing) {
				t.Fatalf("first line is not the embedder's refusing retry line: %s", retry)
			}
			for _, want := range []string{
				strconv.Quote(testkit.ChunkFixtureScope),
				"gave up on 1 pieces",
				fmt.Sprintf("items %d-%d", r.older[0].ID, r.older[len(r.older)-1].ID),
				fmt.Sprintf("(plus %d retries not logged)", len(r.older)-1),
			} {
				if !strings.Contains(gaveUp, want) {
					t.Fatalf("give-up line lacks %q: %s", want, gaveUp)
				}
			}
			n := len(r.older) - 1
			assertHalvingNote(t, retry, c.halve, n)
			assertHalvingNote(t, gaveUp, false, n)
		})
	}
}

// scriptedGenerator is a SummaryGenerator that answers every Generate
// for a chunk in errFor with its error; for a chunk in fail, or for
// every chunk while all is set, with err; and hands the rest to inner,
// moving clock on by slowCall per call.
type scriptedGenerator struct {
	inner  worker.SummaryGenerator
	clock  *fakeClock
	errFor map[int64]error
	fail   map[int64]bool
	all    bool
	err    error

	mu    sync.Mutex
	calls []int64
}

func (g *scriptedGenerator) Generate(ctx context.Context, chunkID int64) (string, error) {
	g.mu.Lock()
	g.calls = append(g.calls, chunkID)
	g.mu.Unlock()
	g.clock.advance(slowCall)
	if err := g.errFor[chunkID]; err != nil {
		return "", err
	}
	if g.all || g.fail[chunkID] {
		return "", g.err
	}
	return g.inner.Generate(ctx, chunkID)
}

// callsFor counts the recorded calls for chunkID.
func (g *scriptedGenerator) callsFor(chunkID int64) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	n := 0
	for _, id := range g.calls {
		if id == chunkID {
			n++
		}
	}
	return n
}

// total counts every recorded call.
func (g *scriptedGenerator) total() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.calls)
}

// threeChunkSpecs is three conversations of two messages each, one chunk
// apiece. Chunk rows drain oldest message first, so the chunk IDs (and
// the summary rows) follow this order.
func threeChunkSpecs() []testkit.ChunkMsgSpec {
	return []testkit.ChunkMsgSpec{
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: 2 * time.Minute},
		{Author: testkit.ChunkAuthorBeta, Text: testkit.ChunkTextC, OffsetFromBase: 10 * time.Minute, Source: testkit.ChunkFixtureSourceAlt},
		{Author: testkit.ChunkAuthorBeta, Text: testkit.ChunkTextD, OffsetFromBase: 12 * time.Minute, Source: testkit.ChunkFixtureSourceAlt},
		{Author: testkit.ChunkAuthorGamma, Text: testkit.ChunkTextE, OffsetFromBase: time.Hour, Scope: testkit.ChunkFixtureScopeAlt},
		{Author: testkit.ChunkAuthorGamma, Text: testkit.ChunkTextF, OffsetFromBase: time.Hour + 2*time.Minute, Scope: testkit.ChunkFixtureScopeAlt},
	}
}

// newPolicySummaryWorker builds a SummaryWorker over h's store with the
// policyBackoff backoff and the given generator, clock, log and
// rejection cap (0: the default).
func newPolicySummaryWorker(t *testing.T, h *summaryTestHarness, gen worker.SummaryGenerator, clk *fakeClock, log *bytes.Buffer, maxRejected int) *worker.SummaryWorker {
	t.Helper()
	w, err := worker.NewSummaryWorker(worker.SummaryOptions{
		Store: h.store, Generator: gen, Clock: clk, Log: log,
		BaseBackoff: policyBackoff, MaxBackoff: policyBackoff, MaxRejectedAttempts: maxRejected,
	})
	if err != nil {
		t.Fatalf("NewSummaryWorker: %v", err)
	}
	return w
}

// stepClaims runs n single claims, moving clk past the backoff before
// each: once one failing row is left, no other call moves the clock
// past its backoff.
func stepClaims(t *testing.T, h *summaryTestHarness, w *worker.SummaryWorker, clk *fakeClock, n int) worker.Stats {
	t.Helper()
	var stats worker.Stats
	for i := 0; i < n; i++ {
		clk.advance(slowCall)
		s := drainClaims(t, h.ctx, w, 1)
		stats.Processed += s.Processed
		stats.Failed += s.Failed
	}
	return stats
}

// TestSummaryWorker_RowFailurePolicy is the summary worker's outcome
// table. Three conversations each become a chunk with a summary row;
// the two older chunks' summaries always fail, the later one succeeds.
// Every case: after the first pass the older rows are pending and the
// later summary has landed, before either failing row is tried again.
// A rejection (a malformed or truncated completion, or HTTP 400, 413 or
// 422) counts against a row only once the chunker is known to answer
// other requests: the first pass's rejections come before any answer,
// so they do not count, and each failing row's first rejection after
// that is confirmed by the probe, a re-send of the later chunk's
// request. Each failing row is then marked failed after exactly its cap
// of counted attempts, one more attempt in all, with one terminal log
// line naming the chunk, and the chunk keeps no summary. Any other
// failure (an outage, any other 4xx such as a wrong endpoint's 404, a
// 401 or a busy 429, an untyped error) leaves the rows pending after
// more attempts than the cap, with no probe, and its one retry line
// names the chunk and the error.
func TestSummaryWorker_RowFailurePolicy(t *testing.T) {
	type policyCase struct {
		name        string
		err         error
		maxRejected int // SummaryOptions.MaxRejectedAttempts; 0 is the default
		failAfter   int // counted attempts per row before it fails; 0: never fails
	}
	cases := []policyCase{
		{name: "malformed_truncated_response", err: &llm.MalformedResponseError{Op: "complete", Reason: "unmarshal content into dst", Err: errors.New("unexpected end of JSON input")}, failAfter: worker.DefaultMaxRejectedAttempts},
		{name: "http_400_over_context", err: errOverContext(), failAfter: worker.DefaultMaxRejectedAttempts},
		{name: "http_413", err: llmRejected(413), failAfter: worker.DefaultMaxRejectedAttempts},
		{name: "http_422", err: llmRejected(422), failAfter: worker.DefaultMaxRejectedAttempts},
		{name: "rejection_cap_override", err: errOverContext(), maxRejected: 1, failAfter: 1},
		{name: "unreachable", err: &llm.UnreachableError{Op: "complete", Err: errors.New("connection refused")}},
		{name: "untyped_error", err: errors.New("synthetic untyped failure")},
	}
	for _, code := range []int{401, 403, 404, 405, 408, 429} {
		cases = append(cases, policyCase{name: fmt.Sprintf("http_%d", code), err: llmRejected(code)})
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newSummaryHarness(t)
			chunkIDs := h.seedAndChunk(threeChunkSpecs())
			if len(chunkIDs) != 3 {
				t.Fatalf("chunks = %d, want 3", len(chunkIDs))
			}
			older, later := chunkIDs[:2], chunkIDs[2]
			clk := newFakeClock()
			gen := &scriptedGenerator{inner: h.gen, clock: clk, fail: map[int64]bool{older[0]: true, older[1]: true}, err: c.err}
			var log bytes.Buffer
			w := newPolicySummaryWorker(t, h, gen, clk, &log, c.maxRejected)

			drainClaims(t, h.ctx, w, len(chunkIDs))
			if got, want := pendingCounts(t, h.ctx, h.store, coretype.PendingSummary), (store.PendingCounts{Pending: len(older), Done: 1}); got != want {
				t.Fatalf("pending_summary counts after the first pass = %+v, want %+v", got, want)
			}
			if got := h.readTopicSummary(later); got == "" {
				t.Fatalf("later chunk has no summary after the first pass (it waited behind the failing rows)")
			}
			stepClaims(t, h, w, clk, 4*worker.DefaultMaxRejectedAttempts*len(older))

			counts := pendingCounts(t, h.ctx, h.store, coretype.PendingSummary)
			for _, id := range older {
				if got := h.readTopicSummary(id); got != "" {
					t.Fatalf("failing chunk %d summary = %q, want none", id, got)
				}
			}
			if c.failAfter > 0 {
				if want := (store.PendingCounts{Failed: len(older), Done: 1}); counts != want {
					t.Fatalf("pending_summary counts = %+v, want %+v", counts, want)
				}
				for _, id := range older {
					if got, want := gen.callsFor(id), c.failAfter+1; got != want {
						t.Fatalf("attempts on chunk %d = %d, want %d (the uncounted first one, then the cap)", id, got, want)
					}
					want := fmt.Sprintf("(chunk %d): rejected %d times, marked failed", id, c.failAfter)
					if got := linesWith(log.String(), want); len(got) != 1 {
						t.Fatalf("terminal lines with %q = %d, want 1; log:\n%s", want, len(got), log.String())
					}
				}
				if got, want := gen.callsFor(later), 1+len(older); got != want {
					t.Fatalf("Generate calls for the later chunk = %d, want %d (its summary, then one probe per failing row)", got, want)
				}
				return
			}
			if want := (store.PendingCounts{Pending: len(older), Done: 1}); counts != want {
				t.Fatalf("pending_summary counts = %+v, want %+v (never failed)", counts, want)
			}
			for _, id := range older {
				if got := gen.callsFor(id); got <= worker.DefaultMaxRejectedAttempts {
					t.Fatalf("attempts on chunk %d = %d, want > %d (retried past any rejection cap)", id, got, worker.DefaultMaxRejectedAttempts)
				}
			}
			if got := gen.callsFor(later); got != 1 {
				t.Fatalf("Generate calls for the later chunk = %d, want 1 (no probe for a failure that is not a rejection)", got)
			}
			if got := linesWith(log.String(), "marked failed"); len(got) != 0 {
				t.Fatalf("terminal lines = %v, want none", got)
			}
			// Every retry fell within one minute of the first, the first
			// older row's first attempt.
			retries := linesWith(log.String(), "will retry")
			if len(retries) != 1 {
				t.Fatalf("retry lines = %d, want 1 (rate-limited); log:\n%s", len(retries), log.String())
			}
			if want := fmt.Sprintf("(chunk %d): will retry: %v", older[0], c.err); !strings.Contains(retries[0], want) {
				t.Fatalf("retry line lacks %q: %s", want, retries[0])
			}
		})
	}
}

// TestSummaryWorker_RejectionCountsOnlyOnceConfirmed covers when a
// summary row's rejection counts against it. Three chunks each have a
// summary row; the newest one's request is the one the chunker
// rejects. When the chunker has answered a row first, the rejected
// row's first attempt is confirmed by the probe (a re-send of the
// latest answered request) and counts, so it fails after exactly the
// cap of attempts. When the chunker refuses every request for a while,
// after an answer or from the start, those rejections never count: many
// attempts later every row is still pending, each attempt sent its one
// request and the probe went out once at most, and one line reports
// that the chunker appears to refuse every request. Once it answers
// again, the rejected row is failed after the cap of rejections, counted
// from then on, and the others get their summaries. A row whose
// rejection was confirmed is probed again in a trial attempt while the
// chunker appears to refuse every request: with a cap of two, one
// counted rejection and a trial whose probe is refused, the row is
// still pending and nothing is failed.
func TestSummaryWorker_RejectionCountsOnlyOnceConfirmed(t *testing.T) {
	cases := []struct {
		name        string
		warm        bool // the chunker answers the oldest row first
		refuseFirst bool // then refuses every request for a while
	}{
		{name: "newest_row_rejected_after_an_answer", warm: true},
		{name: "onset_then_newest_row_rejected", warm: true, refuseFirst: true},
		{name: "refusing_from_start_then_newest_row_rejected", refuseFirst: true},
	}
	const capN = worker.DefaultMaxRejectedAttempts
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newSummaryHarness(t)
			chunkIDs := h.seedAndChunk(threeChunkSpecs())
			if len(chunkIDs) != 3 {
				t.Fatalf("chunks = %d, want 3", len(chunkIDs))
			}
			rejected := chunkIDs[2]
			clk := newFakeClock()
			gen := &scriptedGenerator{inner: h.gen, clock: clk, fail: map[int64]bool{}, err: errOverContext()}
			var log bytes.Buffer
			w := newPolicySummaryWorker(t, h, gen, clk, &log, 0)
			done, probe := 0, 0
			if c.warm {
				stepClaims(t, h, w, clk, 1)
				done, probe = 1, 1
			}
			if c.refuseFirst {
				gen.all = true
				before := gen.total()
				stats := stepClaims(t, h, w, clk, 10*capN)
				if got, want := pendingCounts(t, h.ctx, h.store, coretype.PendingSummary), (store.PendingCounts{Pending: len(chunkIDs) - done, Done: done}); got != want {
					t.Fatalf("pending_summary counts while refusing = %+v, want %+v", got, want)
				}
				if got, want := gen.total()-before, stats.Failed+probe; got != want {
					t.Fatalf("Generate calls while refusing = %d, want %d (one per attempt, %d probe)", got, want, probe)
				}
				assertOnlyLine(t, log.String(), "will retry: "+chunkerRefusing, "exceeds the available context size")
				gen.all = false
			}

			gen.fail[rejected] = true
			before := gen.callsFor(rejected)
			stepClaims(t, h, w, clk, 10*capN)

			if got, want := pendingCounts(t, h.ctx, h.store, coretype.PendingSummary), (store.PendingCounts{Failed: 1, Done: len(chunkIDs) - 1}); got != want {
				t.Fatalf("pending_summary counts = %+v, want %+v; log:\n%s", got, want, log.String())
			}
			want := fmt.Sprintf("(chunk %d): rejected %d times, marked failed", rejected, capN)
			if got := linesWith(log.String(), want); len(got) != 1 {
				t.Fatalf("terminal lines with %q = %d, want 1; log:\n%s", want, len(got), log.String())
			}
			for _, id := range chunkIDs {
				if got := h.readTopicSummary(id); (got == "") != (id == rejected) {
					t.Fatalf("chunk %d summary = %q; want one for every chunk but the rejected one", id, got)
				}
			}
			if !c.refuseFirst {
				if got := gen.callsFor(rejected) - before; got != capN {
					t.Fatalf("attempts on the rejected row = %d, want %d (every one counted)", got, capN)
				}
				if got, want := gen.total(), (len(chunkIDs)-1)+capN+1; got != want {
					t.Fatalf("Generate calls = %d, want %d (one per answered row, the rejected row's, one probe)", got, want)
				}
				counted := fmt.Sprintf("(chunk %d): rejected (1 of %d before failing), will retry: ", rejected, capN)
				if got := linesWith(log.String(), counted, "exceeds the available context size"); len(got) != 1 {
					t.Fatalf("lines with %q = %d, want 1; log:\n%s", counted, len(got), log.String())
				}
			}
		})
	}

	t.Run("confirmed_row_rejected_in_a_trial_not_counted", func(t *testing.T) {
		h := newSummaryHarness(t)
		chunkIDs := h.seedAndChunk(threeChunkSpecs())
		if len(chunkIDs) != 3 {
			t.Fatalf("chunks = %d, want 3", len(chunkIDs))
		}
		answered, rejected := chunkIDs[0], chunkIDs[1]
		clk := newFakeClock()
		gen := &scriptedGenerator{inner: h.gen, clock: clk, fail: map[int64]bool{rejected: true}, err: errOverContext()}
		var log bytes.Buffer
		w := newPolicySummaryWorker(t, h, gen, clk, &log, 2)

		// The oldest row is answered; the rejected row's rejection is
		// confirmed by the probe and counts, 1 of 2.
		stepClaims(t, h, w, clk, 2)
		// The chunker then refuses everything: the newest row's
		// rejection, never confirmed, gets a refused probe, and the
		// breaker turns refusing.
		gen.all = true
		stepClaims(t, h, w, clk, 1)
		// The next trial is the rejected row's attempt.
		clk.advance(worker.RefusingTrialIntervalForTest)
		before := gen.total()
		stepClaims(t, h, w, clk, 1)

		if got, want := pendingCounts(t, h.ctx, h.store, coretype.PendingSummary), (store.PendingCounts{Pending: 2, Done: 1}); got != want {
			t.Fatalf("pending_summary counts after the trial = %+v, want %+v (its rejection not counted); log:\n%s", got, want, log.String())
		}
		if got := gen.callsFor(rejected); got != 2 {
			t.Fatalf("attempts on the rejected row = %d, want 2 (the counted one, the trial)", got)
		}
		if got := gen.total() - before; got != 2 {
			t.Fatalf("Generate calls of the trial = %d, want 2 (the row's request and one probe)", got)
		}
		if got := gen.callsFor(answered); got != 4 {
			t.Fatalf("Generate calls for the answered chunk = %d, want 4 (its summary and three probes)", got)
		}
	})
}

// TestSummaryWorker_ProbeUnreachable_ChangesNothing covers a summary
// probe that fails as unreachable. The chunker answers the two older
// summary rows, then rejects the newest row's request. The probe that is
// to confirm that rejection as the row's own (a re-send of the latest
// answered request) finds the chunker unreachable: that proves nothing,
// so the rejection is not counted, the one retry line says the probe
// failed rather than that the chunker appears to refuse every request,
// and the breaker stays healthy. The row's next attempt therefore probes
// again, is confirmed and counts, and the row is failed after exactly
// the cap of counted attempts, one more attempt in all.
func TestSummaryWorker_ProbeUnreachable_ChangesNothing(t *testing.T) {
	h := newSummaryHarness(t)
	chunkIDs := h.seedAndChunk(threeChunkSpecs())
	if len(chunkIDs) != 3 {
		t.Fatalf("chunks = %d, want 3", len(chunkIDs))
	}
	answered, rejected := chunkIDs[1], chunkIDs[2]
	clk := newFakeClock()
	gen := &scriptedGenerator{inner: h.gen, clock: clk, errFor: map[int64]error{},
		fail: map[int64]bool{rejected: true}, err: errOverContext()}
	var log bytes.Buffer
	w := newPolicySummaryWorker(t, h, gen, clk, &log, 0)
	const capN = worker.DefaultMaxRejectedAttempts

	stepClaims(t, h, w, clk, len(chunkIDs)-1)
	gen.errFor[answered] = &llm.UnreachableError{Op: "complete", Err: errors.New("connection refused")}
	stepClaims(t, h, w, clk, 1)
	delete(gen.errFor, answered)

	if got, want := pendingCounts(t, h.ctx, h.store, coretype.PendingSummary), (store.PendingCounts{Pending: 1, Done: len(chunkIDs) - 1}); got != want {
		t.Fatalf("pending_summary counts after the unreachable probe = %+v, want %+v", got, want)
	}
	assertUncheckedRetry(t, log.String(), "chunker", "exceeds the available context size")

	stepClaims(t, h, w, clk, 10*capN)

	if got, want := pendingCounts(t, h.ctx, h.store, coretype.PendingSummary), (store.PendingCounts{Failed: 1, Done: len(chunkIDs) - 1}); got != want {
		t.Fatalf("pending_summary counts = %+v, want %+v; log:\n%s", got, want, log.String())
	}
	if got, want := gen.callsFor(rejected), 1+capN; got != want {
		t.Fatalf("attempts on the rejected row = %d, want %d (the uncounted one, then the cap)", got, want)
	}
	if got := gen.callsFor(answered); got != 3 {
		t.Fatalf("Generate calls for the answered chunk = %d, want 3 (its summary, the unreachable probe, the confirming probe)", got)
	}
	want := fmt.Sprintf("(chunk %d): rejected %d times, marked failed", rejected, capN)
	if got := linesWith(log.String(), want); len(got) != 1 {
		t.Fatalf("terminal lines with %q = %d, want 1; log:\n%s", want, len(got), log.String())
	}
	if got := linesWith(log.String(), "appears to refuse every request"); len(got) != 0 {
		t.Fatalf("lines saying the chunker appears to refuse every request = %v, want none", got)
	}
}

// TestSummaryWorker_ProbeChunkGone_RefusingUntilNextAnswer covers a
// probe that can no longer be sent: the chunk of the latest answered
// summary request has since been deleted, or no longer has two
// constituents, so re-sending it would send the chunker nothing. That is
// no probe. The rejection it was to confirm is not counted, the breaker
// turns refusing, and the retry line says the chunker appears to refuse
// every request, not that its probe failed. The next answered summary
// turns the breaker healthy again; the rejected row's next rejection is
// confirmed by the new probe and counted, and the row is failed after
// exactly the cap of counted attempts.
func TestSummaryWorker_ProbeChunkGone_RefusingUntilNextAnswer(t *testing.T) {
	cases := []struct {
		name string
		gone func(h *summaryTestHarness, chunkID int64)
	}{
		{name: "chunk_deleted", gone: func(h *summaryTestHarness, chunkID int64) {
			if _, err := h.store.DB().ExecContext(h.ctx, `DELETE FROM chunks WHERE id = ?`, chunkID); err != nil {
				h.tb.Fatalf("delete chunk %d: %v", chunkID, err)
			}
		}},
		{name: "chunk_now_singleton", gone: (*summaryTestHarness).forceSingletonConstituents},
	}
	const capN = worker.DefaultMaxRejectedAttempts
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newSummaryHarness(t)
			chunkIDs := h.seedAndChunk(threeChunkSpecs())
			if len(chunkIDs) != 3 {
				t.Fatalf("chunks = %d, want 3", len(chunkIDs))
			}
			first, rejected, later := chunkIDs[0], chunkIDs[1], chunkIDs[2]
			clk := newFakeClock()
			gen := &scriptedGenerator{inner: h.gen, clock: clk, fail: map[int64]bool{rejected: true}, err: errOverContext()}
			var log bytes.Buffer
			w := newPolicySummaryWorker(t, h, gen, clk, &log, 0)

			stepClaims(t, h, w, clk, 1)
			c.gone(h, first)
			stepClaims(t, h, w, clk, 1)
			assertOnlyLine(t, log.String(), fmt.Sprintf("(chunk %d): will retry: %s", rejected, chunkerRefusing),
				"exceeds the available context size")

			// The later row is answered; one retry interval on, the
			// rejected row's next rejection is counted.
			stepClaims(t, h, w, clk, 1)
			clk.advance(worker.RetryLogIntervalForTest)
			stepClaims(t, h, w, clk, 1)
			counted := fmt.Sprintf("(chunk %d): rejected (1 of %d before failing), will retry: ", rejected, capN)
			if got := linesWith(log.String(), counted); len(got) != 1 {
				t.Fatalf("lines with %q = %d, want 1; log:\n%s", counted, len(got), log.String())
			}

			stepClaims(t, h, w, clk, 10*capN)
			if got, want := pendingCounts(t, h.ctx, h.store, coretype.PendingSummary), (store.PendingCounts{Failed: 1, Done: 2}); got != want {
				t.Fatalf("pending_summary counts = %+v, want %+v; log:\n%s", got, want, log.String())
			}
			if got, want := gen.callsFor(rejected), 1+capN; got != want {
				t.Fatalf("attempts on the rejected row = %d, want %d (the uncounted one, then the cap)", got, want)
			}
			for id, want := range map[int64]int{first: 2, later: 2} {
				if got := gen.callsFor(id); got != want {
					t.Fatalf("Generate calls for chunk %d = %d, want %d (its summary and one probe)", id, got, want)
				}
			}
			if got := linesWith(log.String(), "could not check"); len(got) != 0 {
				t.Fatalf("lines saying the probe failed = %v, want none", got)
			}
		})
	}
}
