package testkit

// Testkit query-runner (SR-10.2). Executes a loaded QueryEntry against
// the core query entry point on a corpus-loaded temp state dir and
// mechanically evaluates the entry's expectation.
//
// # Shape and forward compatibility
//
// The runner has one dispatch site: core.Query. Bindings (CLI, MCP)
// execute the same core.Query, so E10's cross-surface equivalence
// harness adds surface executors as alternate implementations of a
// single Executor interface — never a rewrite of this file. E2 ships
// the core executor only.
//
// # Determinism
//
// Runner reads Handle.Store directly (no goroutines, no timers), and
// core.Query is deterministic given the corpus + request. A flaky
// runner failure therefore points at core, not at the harness.

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/mcp"
)

// RunOption tunes one runner invocation. Variadic-option shape mirrors
// core.QueryOption so a caller that already knows core's WithEmbedder
// pattern reads this file without surprise. The zero-option call site
// (RunEntry(ctx, h, entry)) is byte-identical to the pre-E3 signature —
// no existing lexical/browse call needs a churn.
type RunOption func(*runConfig)

type runConfig struct {
	embedder core.Embedder
}

// WithRunEmbedder pins the Embedder used when the entry dispatches
// through semantic mode. Non-semantic entries never dereference it, so
// browse/lexical suites may omit this option.
//
// If unset, RunEntry falls back to Handle.Embedder — the embedder Load
// built from Options.Embedder — so a suite that already configured its
// embedder at Load time does not need to plumb it again through every
// runner call.
func WithRunEmbedder(e core.Embedder) RunOption {
	return func(c *runConfig) { c.embedder = e }
}

// WithEmbedderOptions is the "select an embedder tier at runner call
// time" convenience: pass the same EmbedderOptions shape Load already
// understands (fake with concept table | real TEI endpoint) and the
// runner builds the concrete Embedder for you. The unit tier uses this
// to override Load's default embedder for a subset of a suite; release
// tier callers typically leave it unset and rely on Load's already-
// constructed Handle.Embedder.
func WithEmbedderOptions(opts EmbedderOptions) RunOption {
	return func(c *runConfig) {
		emb, err := buildEmbedder(&opts)
		if err != nil {
			// Panic rather than swallow: an EmbedderOptions that
			// mis-configures its own required fields is a caller bug
			// worth surfacing loudly at construction time.
			panic(fmt.Sprintf("testkit.WithEmbedderOptions: %v", err))
		}
		c.embedder = emb
	}
}

// RunResult is what the runner returns for one entry — a structured
// pass/fail with a diff-quality FailureMessage so a t.Run subtest can
// call t.Errorf(res.FailureMessage) without formatting.
//
// Envelopes is the raw core.Query return, exposed so tests that want
// stronger assertions (extra score checks, mode-tag inspection) can
// layer on without re-running the query.
type RunResult struct {
	Entry     QueryEntry
	Envelopes []coretype.Envelope
	// GotIDs is the sequence of internal item IDs the runner extracted
	// from Envelopes, in returned order. Named for symmetry with
	// Expected.ItemIDs — the diff message compares the two directly.
	GotIDs []int64
	// GotExternalIDs is GotIDs mapped back to the corpus external IDs
	// via the Handle. Used for human-readable diagnostics only.
	GotExternalIDs []string
	// Passed is true iff FailureMessage is empty.
	Passed         bool
	FailureMessage string
}

// RunEntry executes a single loaded entry against the given Handle's
// store and returns a RunResult. It never fatals — callers surface
// the failure via t.Errorf so a t.Run subtest per entry reports every
// failure in one pass.
//
// Semantic (or default-mode with text, which core resolves to semantic)
// entries have two additional runner-side preconditions:
//
//   - An Embedder must be supplied via WithRunEmbedder /
//     WithEmbedderOptions, or Handle.Embedder must be non-nil.
//     Semantic dispatch without an embedder returns a typed
//     core.ErrEmbedderNotConfigured; the runner surfaces that as a
//     RunResult failure rather than a panic.
//
//   - The embed pending queue must be fully drained. A semantic query
//     ranks against the vec0 index; running with pending embed rows
//     would race an unfinished ingest and produce silently-wrong
//     rankings. Load with Options.Drain=DrainFull to guarantee this.
func RunEntry(ctx context.Context, h *Handle, entry QueryEntry, opts ...RunOption) RunResult {
	var cfg runConfig
	for _, o := range opts {
		o(&cfg)
	}

	if msg := semanticPreconditions(ctx, h, entry, &cfg); msg != "" {
		return RunResult{
			Entry: entry,
			FailureMessage: fmt.Sprintf("%s (%s:%d): %s",
				entry.Name, entry.File, entry.Line, msg),
		}
	}

	// E9 setup-annotations: apply each step through the REAL core
	// annotate entry point BEFORE executing the query. The (source,
	// external-id) reference form is used so the loader-time
	// validation matches the runtime resolution path (a dangling
	// reference would already have been caught at load; here a store
	// error is a runtime infrastructure fault surfaced as a failure).
	if msg := applySetupAnnotations(ctx, h, entry); msg != "" {
		return RunResult{
			Entry: entry,
			FailureMessage: fmt.Sprintf("%s (%s:%d): %s",
				entry.Name, entry.File, entry.Line, msg),
		}
	}

	queryOpts := make([]core.QueryOption, 0, 2)
	if cfg.embedder != nil {
		queryOpts = append(queryOpts, core.WithEmbedder(cfg.embedder))
	}
	if h.Availability != nil {
		queryOpts = append(queryOpts, core.WithAvailability(h.Availability))
	}

	// Paginated entries branch here into a two-page walk driven through
	// core.QueryPage. Kept adjacent to the single-shot dispatch so a
	// reader sees both entry points in one place; the pagination path
	// evaluates its OWN acceptance predicate (union set + no overlap
	// + final-page cursor absence) rather than reusing evaluate().
	if entry.Paginate {
		return runPaginatedEntry(ctx, h, entry, queryOpts)
	}

	// Recency-ordering entries branch into a paired biased-vs-unbiased
	// walk. Dispatch through core.QueryPage on BOTH legs so the SR-5.3
	// decay stage is reachable via the paginated orchestrator's
	// HalfLifeDays plumbing (single-shot core.Query has no exported
	// hook for the decay option today). Each leg evaluates a specific
	// predicate — rank-rise for recency_delta, envelope-order identity
	// for recency_noop — rather than the ordinal evaluate() switch.
	if entry.Expected.Ordering == OrderingRecencyDelta || entry.Expected.Ordering == OrderingRecencyNoop {
		return runRecencyEntry(ctx, h, entry, queryOpts)
	}
	// SR-10.4 contract entries (t3.o7w.yr.sc.bw). Each ordering owns
	// its own dispatch branch and acceptance predicate.
	switch entry.Expected.Ordering {
	case OrderingMaxTotalCap:
		return runMaxTotalCapEntry(ctx, h, entry, queryOpts)
	case OrderingCursorRejection:
		return runCursorRejectionEntry(ctx, h, entry, queryOpts)
	case OrderingErrorCase:
		return runErrorCaseEntry(ctx, h, entry, queryOpts)
	}

	req := buildRequest(entry)
	envs, err := core.Query(ctx, h.Store, req, OpenVisibility, queryOpts...)
	if err != nil {
		return RunResult{
			Entry: entry,
			FailureMessage: fmt.Sprintf(
				"%s (%s:%d): core.Query returned error: %v",
				entry.Name, entry.File, entry.Line, err),
		}
	}

	res := RunResult{
		Entry:     entry,
		Envelopes: envs,
	}
	res.GotIDs = make([]int64, 0, len(envs))
	res.GotExternalIDs = make([]string, 0, len(envs))
	extByID := externalIDsByInternalID(h)
	for _, e := range envs {
		if len(e.Constituents) == 0 {
			// A malformed envelope from core is worth surfacing directly;
			// the runner's contract says GotIDs mirrors Envelopes 1:1.
			res.GotIDs = append(res.GotIDs, 0)
			res.GotExternalIDs = append(res.GotExternalIDs, "<no-constituent>")
			continue
		}
		id := e.Constituents[0].ItemID
		res.GotIDs = append(res.GotIDs, id)
		res.GotExternalIDs = append(res.GotExternalIDs, extByID[id])
	}

	msg := evaluate(entry, res.GotIDs, res.GotExternalIDs)
	if msg == "" {
		if cmsg := evaluateChunkExpectations(entry, res.Envelopes, extByID); cmsg != "" {
			msg = cmsg
		}
	}
	if msg == "" {
		res.Passed = true
	} else {
		res.FailureMessage = fmt.Sprintf("%s (%s:%d): %s",
			entry.Name, entry.File, entry.Line, msg)
	}
	return res
}

// evaluateChunkExpectations validates every entry.ExpectedChunks pin
// against the envelopes returned by core.Query (or the union of pages
// for paginated entries — caller supplies whichever collection).
// Returns "" on pass or a diff-quality failure message describing the
// first violation.
//
// Rules (SR-5.5 chunk envelope contract + SR-5.4 within-page dedup):
//
//   - For each ChunkExpectation, some envelope must exist whose
//     Constituents (ItemIDs, in order) match ConstituentIDs.
//   - That envelope's MatchedConstituents (ItemIDs, in order) must
//     match MatchedIDs.
//   - That envelope must carry a non-nil TimestampRange (wire signal
//     for "this is a chunk envelope", per SR-5.5).
//   - No constituent of a matched chunk may appear as the first
//     constituent of ANY OTHER envelope in the collection (a
//     constituent singleton co-occurring with its chunk would violate
//     SR-5.4 within-page dedup).
func evaluateChunkExpectations(entry QueryEntry, envs []coretype.Envelope, extByID map[int64]string) string {
	if len(entry.ExpectedChunks) == 0 {
		return ""
	}
	for i, ce := range entry.ExpectedChunks {
		envIdx := findEnvelopeByConstituentIDs(envs, ce.ConstituentIDs)
		if envIdx < 0 {
			return fmt.Sprintf(
				"expected_chunks[%d]: no envelope carries constituents [%s] in order\n  got envelopes: %s",
				i, entriesJoin(ce.Constituents), summarizeEnvelopes(envs, extByID))
		}
		env := envs[envIdx]
		if env.TimestampRange == nil {
			return fmt.Sprintf(
				"expected_chunks[%d]: envelope for [%s] has nil TimestampRange — "+
					"SR-5.5 requires chunk envelopes to populate it",
				i, entriesJoin(ce.Constituents))
		}
		if !constituentIDsEqual(env.MatchedConstituents, ce.MatchedIDs) {
			gotExt := make([]string, 0, len(env.MatchedConstituents))
			for _, c := range env.MatchedConstituents {
				gotExt = append(gotExt, extByID[c.ItemID])
			}
			return fmt.Sprintf(
				"expected_chunks[%d]: matched_constituents mismatch\n  want: [%s]\n   got: [%s]",
				i, entriesJoin(ce.Matched), entriesJoin(gotExt))
		}
		// TopicSummary check (E8 Task 3). Empty expectation skips the
		// comparison so pre-E8 entries pass unchanged; non-empty
		// expectation pins the persisted summary byte-exactly.
		if ce.TopicSummary != "" && env.TopicSummary != ce.TopicSummary {
			return fmt.Sprintf(
				"expected_chunks[%d]: topic_summary mismatch\n  want: %q\n   got: %q",
				i, ce.TopicSummary, env.TopicSummary)
		}
		// TopicSummaryContains check (E16 release-tier). Only evaluated
		// when TopicSummary is empty (exact match takes precedence). All
		// listed substrings must appear in the envelope's TopicSummary.
		if ce.TopicSummary == "" && len(ce.TopicSummaryContains) > 0 {
			for _, sub := range ce.TopicSummaryContains {
				if !strings.Contains(env.TopicSummary, sub) {
					return fmt.Sprintf(
						"expected_chunks[%d]: topic_summary_contains: %q not found in %q",
						i, sub, env.TopicSummary)
				}
			}
		}
		conSet := map[int64]struct{}{}
		for _, id := range ce.ConstituentIDs {
			conSet[id] = struct{}{}
		}
		for j, other := range envs {
			if j == envIdx {
				continue
			}
			if len(other.Constituents) == 0 {
				continue
			}
			if _, hit := conSet[other.Constituents[0].ItemID]; hit {
				return fmt.Sprintf(
					"expected_chunks[%d]: constituent %q co-occurs with its chunk envelope "+
						"(dedup pin violated)\n  chunk: [%s]\n  offending envelope index=%d",
					i, extByID[other.Constituents[0].ItemID],
					entriesJoin(ce.Constituents), j)
			}
		}
	}
	return ""
}

// findEnvelopeByConstituentIDs returns the index of the first envelope
// whose Constituents ItemID sequence equals want, in order; -1 if none.
func findEnvelopeByConstituentIDs(envs []coretype.Envelope, want []int64) int {
	for i, e := range envs {
		if len(e.Constituents) != len(want) {
			continue
		}
		ok := true
		for j, c := range e.Constituents {
			if c.ItemID != want[j] {
				ok = false
				break
			}
		}
		if ok {
			return i
		}
	}
	return -1
}

// constituentIDsEqual is a length-and-order-sensitive compare between
// a []Constituent and a []int64.
func constituentIDsEqual(cs []coretype.Constituent, want []int64) bool {
	if len(cs) != len(want) {
		return false
	}
	for i, c := range cs {
		if c.ItemID != want[i] {
			return false
		}
	}
	return true
}

// summarizeEnvelopes renders a short "[first-constituent-ext]xN"
// description of a result set for failure messages.
func summarizeEnvelopes(envs []coretype.Envelope, extByID map[int64]string) string {
	parts := make([]string, 0, len(envs))
	for _, e := range envs {
		if len(e.Constituents) == 0 {
			parts = append(parts, "<no-constituent>")
			continue
		}
		label := extByID[e.Constituents[0].ItemID]
		if e.TimestampRange != nil {
			label = "chunk(" + label + "..)"
		}
		parts = append(parts, label)
	}
	return "[" + strings.Join(parts, ", ") + "]"
}

// semanticPreconditions returns "" when the entry either isn't semantic
// or is safe to run, and a diagnostic message otherwise. It resolves
// Handle.Embedder onto cfg.embedder when the caller did not pin one, so
// downstream cfg.embedder is authoritative for the core.Query dispatch.
func semanticPreconditions(ctx context.Context, h *Handle, entry QueryEntry, cfg *runConfig) string {
	// Effective mode: an explicit semantic entry, an explicit hybrid
	// entry (whose semantic leg needs the same embedder + drained-queue
	// posture), OR default-mode with non-empty text (core.Query.resolveMode
	// maps that to semantic).
	textPresent := strings.TrimSpace(entry.Text) != ""
	needsEmbedder := entry.Mode == coretype.RetrievalModeSemantic ||
		entry.Mode == coretype.RetrievalModeHybrid ||
		(entry.Mode == coretype.RetrievalModeUnspecified && textPresent)
	if !needsEmbedder {
		return ""
	}

	// Embedder resolution: caller-supplied wins, else fall back to the
	// Load-time Handle.Embedder. Semantic dispatch without any embedder
	// is a caller-setup bug, not a corpus bug — say so plainly.
	if cfg.embedder == nil {
		cfg.embedder = h.Embedder
	}
	if cfg.embedder == nil {
		return "semantic entry requires an Embedder; pass WithRunEmbedder(...) " +
			"or Load with Options.Embedder set (see testkit.EmbedderOptions)"
	}

	// Drained-queue precondition. Semantic ranking reads the vec0 index
	// written by the embed worker; leftover pending_work.embed rows mean
	// some corpus items lack vectors and would silently rank below their
	// paraphrase peers. Reject with a clear diagnostic rather than let
	// the assertion fail as a mystery-ranking regression.
	counts, err := h.Store.CountPending(ctx, coretype.PendingEmbed)
	if err != nil {
		return fmt.Sprintf("drained-queue precondition: CountPending: %v", err)
	}
	if counts.Pending > 0 || counts.InProgress > 0 {
		return fmt.Sprintf(
			"drained-queue precondition failed: %d pending + %d in_progress embed row(s) remain; "+
				"Load with Options.Drain=&DrainOptions{Mode:DrainFull} before running semantic entries",
			counts.Pending, counts.InProgress)
	}
	return ""
}

// applySetupAnnotations runs entry.SetupAnnotations through
// core.Annotate before the query executes. Each step maps to one
// core.Annotate call using (SourceSlackfake, step.Item) — the same
// entry point the CLI binding uses, so a setup that would fail at the
// CLI fails here identically. Returns "" on success or a diagnostic
// message on the first failure (fail-loud: no step is applied after a
// prior step reported an error).
func applySetupAnnotations(ctx context.Context, h *Handle, entry QueryEntry) string {
	for i, step := range entry.SetupAnnotations {
		entries := make([]core.AnnotateEntry, len(step.Entries))
		for j, e := range step.Entries {
			entries[j] = core.AnnotateEntry{Key: e.Key, Value: e.Value}
		}
		_, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
			Ref:     core.ItemRefByExternal(SourceSlackfake, step.Item),
			Tags:    append([]string(nil), step.Tags...),
			Entries: entries,
		}, OpenVisibility)
		if err != nil {
			return fmt.Sprintf(
				"setup_annotations[%d] (item=%q): core.Annotate: %v",
				i, step.Item, err)
		}
	}
	return ""
}

// buildRequest assembles a core.QueryRequest from the loaded entry.
// FilterSpec was already validated at load time (round-tripped through
// core.NewFilter), so NewFilter here can only re-fail if core changes
// its validation surface — surface that as an internal error rather
// than a load-time invariant.
func buildRequest(entry QueryEntry) core.QueryRequest {
	f, err := core.NewFilter(entry.FilterSpec)
	if err != nil {
		// Panic rather than silently swallowing — the loader guaranteed
		// this can't fail. A regression here should crash loudly during
		// dev, not degrade a test suite.
		panic(fmt.Sprintf("testkit.RunEntry: core.NewFilter failed for pre-validated spec: %v", err))
	}
	return core.QueryRequest{
		Filter: f,
		K:      entry.K,
		Text:   entry.Text,
		Mode:   entry.Mode,
	}
}

// evaluate returns "" on pass or a diff-quality failure message.
func evaluate(entry QueryEntry, gotIDs []int64, gotExt []string) string {
	switch entry.Expected.Ordering {
	case OrderingEmpty:
		if len(gotIDs) != 0 {
			return fmt.Sprintf(
				"expected empty result; got %d envelope(s): [%s]",
				len(gotIDs), strings.Join(gotExt, ", "))
		}
		return ""

	case OrderingExact:
		want := entry.Expected.ItemIDs
		wantExt := entry.Expected.Items
		if len(gotIDs) < len(want) {
			return fmt.Sprintf(
				"expected top-%d exact-order prefix\n  want: [%s]\n   got: [%s] (only %d envelope(s))",
				len(want), entriesJoin(wantExt), strings.Join(gotExt, ", "), len(gotIDs))
		}
		for i := range want {
			if gotIDs[i] != want[i] {
				return fmt.Sprintf(
					"exact-order mismatch at position %d\n  want: [%s]\n   got: [%s]",
					i, entriesJoin(wantExt), strings.Join(gotExt, ", "))
			}
		}
		return ""

	case OrderingSet:
		wantSet := map[int64]string{}
		for i, id := range entry.Expected.ItemIDs {
			wantSet[id] = entry.Expected.Items[i]
		}
		gotSet := map[int64]struct{}{}
		for _, id := range gotIDs {
			gotSet[id] = struct{}{}
		}
		var missing []string
		for id, ext := range wantSet {
			if _, ok := gotSet[id]; !ok {
				missing = append(missing, ext)
			}
		}
		if len(missing) > 0 {
			return fmt.Sprintf(
				"set-membership: %d expected ID(s) missing from top-k\n  missing: [%s]\n     want: [%s]\n      got: [%s]",
				len(missing), entriesJoin(missing),
				entriesJoin(entry.Expected.Items), strings.Join(gotExt, ", "))
		}
		return ""

	default:
		// Loader rejects unknown ordering; unreachable.
		return fmt.Sprintf("internal: unknown ordering %q", entry.Expected.Ordering)
	}
}

// externalIDsByInternalID inverts Handle.Items for the runner's
// diagnostic mapping. Built per-run because Items is small (tens of
// entries) and caching it would trade determinism guarantees for a
// micro-optimization no test needs.
func externalIDsByInternalID(h *Handle) map[int64]string {
	out := make(map[int64]string, len(h.Items))
	for ext, it := range h.Items {
		out[it.ID] = ext
	}
	return out
}

// RunAll runs every entry in `entries` and returns the per-entry
// results in input order. RunAll does not fatal — callers wrap the
// per-entry FailureMessage in t.Errorf so one bad entry does not mask
// the rest.
//
// Callers driving a t.Run-per-entry loop should prefer RunEntry
// directly so each entry's failure lands on its own subtest.
func RunAll(ctx context.Context, h *Handle, entries []QueryEntry, opts ...RunOption) []RunResult {
	out := make([]RunResult, 0, len(entries))
	for _, e := range entries {
		out = append(out, RunEntry(ctx, h, e, opts...))
	}
	return out
}

// runPaginatedEntry drives the SR-10.4 two-page walk for entries whose
// on-disk shape sets paginate:true. Assertions:
//
//   - Page 1 (fresh) must return HasMore=true with a non-nil
//     NextCursor: the entry authored a query whose result set exceeds
//     one page, so a false has_more here means either the corpus
//     regressed (fewer rows than the entry expects) or the pagination
//     engine truncated silently.
//   - Page 2 (resumed via page 1's cursor) must return HasMore=false
//     with NextCursor==nil. Design pin: cursor is ABSENT on the final
//     page, never present-but-empty (the JSON codec's omitempty on a
//     nil pointer holds this — this test enforces the invariant at the
//     core.Page value, one layer under the JSON boundary).
//   - No item ID appears on both pages (SR-5.4 no-double-delivery).
//   - The union of page 1 ∪ page 2 equals Expected.ItemIDs as a set —
//     no omission (a row silently dropped from the paginated walk) and
//     no extra (a row the filter should have excluded reaching a
//     page).
//
// The failure message names the offending sub-invariant so a
// pagination regression points at exactly one of has_more, cursor
// presence, overlap, or set membership rather than a generic "walk
// failed".
func runPaginatedEntry(ctx context.Context, h *Handle, entry QueryEntry, queryOpts []core.QueryOption) RunResult {
	filter, err := core.NewFilter(entry.FilterSpec)
	if err != nil {
		// Loader guaranteed this can't fail; a regression here should
		// crash loudly during dev, not degrade a test suite.
		panic(fmt.Sprintf("testkit.runPaginatedEntry: core.NewFilter for pre-validated spec: %v", err))
	}
	baseReq := core.PageRequest{
		Filter:    filter,
		K:         entry.K,
		KHasValue: true, // paginated entries pin K > 0 at load time.
		Text:      entry.Text,
		Mode:      entry.Mode,
	}
	fail := func(msg string) RunResult {
		return RunResult{
			Entry:          entry,
			FailureMessage: fmt.Sprintf("%s (%s:%d): %s", entry.Name, entry.File, entry.Line, msg),
		}
	}

	page1, err := core.QueryPage(ctx, h.Store, baseReq, OpenVisibility, queryOpts...)
	if err != nil {
		return fail(fmt.Sprintf("core.QueryPage(page 1) returned error: %v", err))
	}
	if !page1.HasMore {
		return fail(fmt.Sprintf(
			"page 1 has_more=false; the entry authored a query whose result set must span >1 page. "+
				"Page 1 delivered %d envelope(s); expected set size = %d",
			len(page1.Results), len(entry.Expected.ItemIDs)))
	}
	if page1.NextCursor == nil {
		return fail("page 1 has_more=true but NextCursor is nil; the pagination engine must issue a resume token")
	}

	page2Req := baseReq
	page2Req.Cursor = *page1.NextCursor
	// Cursor-resume replays the codec-carried k/max_total; belt-and-
	// braces we drop the shaping fields the CLI would have to omit.
	page2, err := core.QueryPage(ctx, h.Store, page2Req, OpenVisibility, queryOpts...)
	if err != nil {
		return fail(fmt.Sprintf("core.QueryPage(page 2, resumed) returned error: %v", err))
	}
	if page2.HasMore {
		return fail(fmt.Sprintf(
			"page 2 has_more=true; expected has_more=false on the final page (page 2 delivered %d envelope(s))",
			len(page2.Results)))
	}
	if page2.NextCursor != nil {
		return fail(fmt.Sprintf(
			"page 2 NextCursor=%q; final page must omit the cursor field entirely (nil pointer)",
			*page2.NextCursor))
	}

	extByID := externalIDsByInternalID(h)
	collect := func(envs []coretype.Envelope) ([]int64, []string) {
		ids := make([]int64, 0, len(envs))
		ext := make([]string, 0, len(envs))
		for _, e := range envs {
			if len(e.Constituents) == 0 {
				ids = append(ids, 0)
				ext = append(ext, "<no-constituent>")
				continue
			}
			id := e.Constituents[0].ItemID
			ids = append(ids, id)
			ext = append(ext, extByID[id])
		}
		return ids, ext
	}
	p1IDs, p1Ext := collect(page1.Results)
	p2IDs, p2Ext := collect(page2.Results)

	// Overlap check. Building a map keeps this O(n+m).
	seen := make(map[int64]struct{}, len(p1IDs))
	for _, id := range p1IDs {
		seen[id] = struct{}{}
	}
	var overlap []string
	for i, id := range p2IDs {
		if _, dup := seen[id]; dup {
			overlap = append(overlap, p2Ext[i])
		}
	}
	if len(overlap) > 0 {
		return fail(fmt.Sprintf(
			"pages overlap: page 2 re-delivered %d item(s) already on page 1\n  overlap: [%s]\n  page 1: [%s]\n  page 2: [%s]",
			len(overlap), entriesJoin(overlap),
			strings.Join(p1Ext, ", "), strings.Join(p2Ext, ", ")))
	}

	// Union == Expected as a set. Builds two sets and diffs both
	// directions so missing AND unexpected surface in the same message.
	wantSet := make(map[int64]string, len(entry.Expected.ItemIDs))
	for i, id := range entry.Expected.ItemIDs {
		wantSet[id] = entry.Expected.Items[i]
	}
	unionSet := make(map[int64]string, len(p1IDs)+len(p2IDs))
	for i, id := range p1IDs {
		unionSet[id] = p1Ext[i]
	}
	for i, id := range p2IDs {
		unionSet[id] = p2Ext[i]
	}
	var missing, unexpected []string
	for id, ext := range wantSet {
		if _, ok := unionSet[id]; !ok {
			missing = append(missing, ext)
		}
	}
	for id, ext := range unionSet {
		if _, ok := wantSet[id]; !ok {
			unexpected = append(unexpected, ext)
		}
	}
	if len(missing) > 0 || len(unexpected) > 0 {
		return fail(fmt.Sprintf(
			"page union != expected set\n  missing: [%s]\n  unexpected: [%s]\n  page 1: [%s]\n  page 2: [%s]\n  expected: [%s]",
			entriesJoin(missing), entriesJoin(unexpected),
			strings.Join(p1Ext, ", "), strings.Join(p2Ext, ", "),
			entriesJoin(entry.Expected.Items)))
	}

	// Per-page exact-order pin (E16 t3.o7w.yr.sc.fb). When authored,
	// each page's returned envelopes must match the expected external-ID
	// sequence position-by-position — stronger than the union check
	// above, which would still pass under an SR-5.4 regression that
	// shuffled which envelope landed on which page.
	if len(entry.ExpectedPageIDs) == 2 {
		checkPage := func(pageIdx int, gotIDs []int64, gotExt []string) *RunResult {
			wantIDs := entry.ExpectedPageIDs[pageIdx]
			wantExt := entry.ExpectedPages[pageIdx]
			if len(gotIDs) != len(wantIDs) {
				r := fail(fmt.Sprintf(
					"page %d envelope count = %d, want %d (expected_pages pin)\n  page %d got: [%s]\n  page %d want: [%s]",
					pageIdx+1, len(gotIDs), len(wantIDs),
					pageIdx+1, strings.Join(gotExt, ", "),
					pageIdx+1, entriesJoin(wantExt)))
				return &r
			}
			for i, got := range gotIDs {
				if got != wantIDs[i] {
					r := fail(fmt.Sprintf(
						"page %d position %d: got %s, want %s (expected_pages pin)\n  page %d got: [%s]\n  page %d want: [%s]",
						pageIdx+1, i, gotExt[i], wantExt[i],
						pageIdx+1, strings.Join(gotExt, ", "),
						pageIdx+1, entriesJoin(wantExt)))
					return &r
				}
			}
			return nil
		}
		if r := checkPage(0, p1IDs, p1Ext); r != nil {
			return *r
		}
		if r := checkPage(1, p2IDs, p2Ext); r != nil {
			return *r
		}
	}

	// Chunk expectations (SR-5.5 / SR-5.4) evaluated across the UNION
	// of both pages so a chunk envelope that landed on either page
	// counts, and the constituent-co-occurrence sweep spans both pages.
	if len(entry.ExpectedChunks) > 0 {
		unionEnvs := make([]coretype.Envelope, 0, len(page1.Results)+len(page2.Results))
		unionEnvs = append(unionEnvs, page1.Results...)
		unionEnvs = append(unionEnvs, page2.Results...)
		if cmsg := evaluateChunkExpectations(entry, unionEnvs, extByID); cmsg != "" {
			return fail(cmsg)
		}
	}

	// Assemble a passing RunResult mirroring the non-paginated shape:
	// Envelopes / GotIDs / GotExternalIDs are the concatenation of the
	// two pages in delivery order, so a caller inspecting the raw
	// output sees the walk sequence rather than one page in isolation.
	res := RunResult{Entry: entry, Passed: true}
	res.Envelopes = append(res.Envelopes, page1.Results...)
	res.Envelopes = append(res.Envelopes, page2.Results...)
	res.GotIDs = append(res.GotIDs, p1IDs...)
	res.GotIDs = append(res.GotIDs, p2IDs...)
	res.GotExternalIDs = append(res.GotExternalIDs, p1Ext...)
	res.GotExternalIDs = append(res.GotExternalIDs, p2Ext...)
	return res
}

// RunEntriesInCategory is the "load all entries in a category and run
// them" convenience the E16 gate will later wrap. It loads (via
// LoadQueriesInCategory) and runs (via RunAll) in one call so a
// category-scoped suite reads as one line.
func RunEntriesInCategory(ctx context.Context, tb testing.TB, h *Handle, category string, opts ...RunOption) []RunResult {
	tb.Helper()
	entries := LoadQueriesInCategory(tb, h, category)
	return RunAll(ctx, h, entries, opts...)
}

// runRecencyEntry drives the SR-10.4 biased-vs-unbiased paired walk
// for entries whose expected.ordering is recency_delta or
// recency_noop. Both legs dispatch through core.QueryPage so the
// SR-5.3 decay stage is reachable via the paginated orchestrator's
// HalfLifeDays plumbing (single-shot core.Query has no exported hook
// for the decay QueryOption).
//
// Assertions:
//
//   - recency_delta: every expected.items ID appears in BOTH result
//     sets AND its ordinal rank in the biased leg is strictly less
//     than in the unbiased leg (a "recent moves up" pin). The
//     acceptance predicate is per-item, so an entry can list one
//     riser without over-constraining the rest of the ranking.
//   - recency_noop: the biased and unbiased leg produce byte-identical
//     item-ID sequences. The acceptance predicate is item-ID identity
//     (not envelope score) so a caller can pin either the time-range
//     guard OR the browse-dispatch guard from SR-5.3 without leaking
//     the decay math into a testdata expectation.
func runRecencyEntry(ctx context.Context, h *Handle, entry QueryEntry, queryOpts []core.QueryOption) RunResult {
	fail := func(msg string) RunResult {
		return RunResult{
			Entry:          entry,
			FailureMessage: fmt.Sprintf("%s (%s:%d): %s", entry.Name, entry.File, entry.Line, msg),
		}
	}
	filter, err := core.NewFilter(entry.FilterSpec)
	if err != nil {
		// Loader guaranteed this can't fail; a regression here should
		// crash loudly during dev, not degrade a test suite.
		panic(fmt.Sprintf("testkit.runRecencyEntry: core.NewFilter for pre-validated spec: %v", err))
	}
	baseReq := core.PageRequest{
		Filter:    filter,
		K:         entry.K,
		KHasValue: entry.K > 0,
		Text:      entry.Text,
		Mode:      entry.Mode,
	}

	biasedReq := baseReq
	biasedReq.HalfLifeDays = entry.HalfLifeDays
	biasedPage, err := core.QueryPage(ctx, h.Store, biasedReq, OpenVisibility, queryOpts...)
	if err != nil {
		return fail(fmt.Sprintf("core.QueryPage(biased) returned error: %v", err))
	}
	unbiasedPage, err := core.QueryPage(ctx, h.Store, baseReq, OpenVisibility, queryOpts...)
	if err != nil {
		return fail(fmt.Sprintf("core.QueryPage(unbiased) returned error: %v", err))
	}

	extByID := externalIDsByInternalID(h)
	collect := func(envs []coretype.Envelope) ([]int64, []string) {
		ids := make([]int64, 0, len(envs))
		ext := make([]string, 0, len(envs))
		for _, e := range envs {
			if len(e.Constituents) == 0 {
				ids = append(ids, 0)
				ext = append(ext, "<no-constituent>")
				continue
			}
			id := e.Constituents[0].ItemID
			ids = append(ids, id)
			ext = append(ext, extByID[id])
		}
		return ids, ext
	}
	biasedIDs, biasedExt := collect(biasedPage.Results)
	unbiasedIDs, unbiasedExt := collect(unbiasedPage.Results)

	res := RunResult{Entry: entry}
	res.Envelopes = biasedPage.Results
	res.GotIDs = biasedIDs
	res.GotExternalIDs = biasedExt

	switch entry.Expected.Ordering {
	case OrderingRecencyNoop:
		if len(biasedIDs) != len(unbiasedIDs) {
			return fail(fmt.Sprintf(
				"recency_noop: biased length %d != unbiased length %d\n  biased:   [%s]\n  unbiased: [%s]",
				len(biasedIDs), len(unbiasedIDs),
				strings.Join(biasedExt, ", "), strings.Join(unbiasedExt, ", ")))
		}
		for i, id := range biasedIDs {
			if unbiasedIDs[i] != id {
				return fail(fmt.Sprintf(
					"recency_noop: item-ID sequence differs at position %d "+
						"(biased=%s, unbiased=%s); SR-5.3 guard failed to skip the decay stage\n"+
						"  biased:   [%s]\n  unbiased: [%s]",
					i, biasedExt[i], unbiasedExt[i],
					strings.Join(biasedExt, ", "), strings.Join(unbiasedExt, ", ")))
			}
		}
		res.Passed = true
		return res

	case OrderingRecencyDelta:
		indexOf := func(ids []int64, want int64) int {
			for i, id := range ids {
				if id == want {
					return i
				}
			}
			return -1
		}
		for i, wantID := range entry.Expected.ItemIDs {
			wantExt := entry.Expected.Items[i]
			br := indexOf(biasedIDs, wantID)
			ur := indexOf(unbiasedIDs, wantID)
			if br < 0 || ur < 0 {
				return fail(fmt.Sprintf(
					"recency_delta: expected riser %q missing from one or both legs "+
						"(biased_rank=%d, unbiased_rank=%d; -1 == absent)\n"+
						"  biased:   [%s]\n  unbiased: [%s]",
					wantExt, br, ur,
					strings.Join(biasedExt, ", "), strings.Join(unbiasedExt, ", ")))
			}
			if !(br < ur) {
				return fail(fmt.Sprintf(
					"recency_delta: expected riser %q did NOT move up "+
						"(biased_rank=%d must be strictly less than unbiased_rank=%d)\n"+
						"  biased:   [%s]\n  unbiased: [%s]",
					wantExt, br, ur,
					strings.Join(biasedExt, ", "), strings.Join(unbiasedExt, ", ")))
			}
		}
		// Per-leg exact-order pin (E16 t3.o7w.yr.sc.g1). When authored,
		// both legs must match their expected envelope-ID sequences
		// position-by-position — the "both ranked lists recorded"
		// stronger form of the SR-10.4 delta requirement.
		if len(entry.ExpectedUnbiasedOrderIDs) > 0 {
			checkLeg := func(legName string, gotIDs []int64, gotExt []string, wantIDs []int64, wantExt []string) *RunResult {
				if len(gotIDs) != len(wantIDs) {
					r := fail(fmt.Sprintf(
						"recency_delta: %s envelope count = %d, want %d (expected_%s_order pin)\n  %s got: [%s]\n  %s want: [%s]",
						legName, len(gotIDs), len(wantIDs), legName,
						legName, strings.Join(gotExt, ", "),
						legName, entriesJoin(wantExt)))
					return &r
				}
				for i, got := range gotIDs {
					if got != wantIDs[i] {
						r := fail(fmt.Sprintf(
							"recency_delta: %s position %d: got %s, want %s (expected_%s_order pin)\n  %s got: [%s]\n  %s want: [%s]",
							legName, i, gotExt[i], wantExt[i], legName,
							legName, strings.Join(gotExt, ", "),
							legName, entriesJoin(wantExt)))
						return &r
					}
				}
				return nil
			}
			if r := checkLeg("unbiased", unbiasedIDs, unbiasedExt,
				entry.ExpectedUnbiasedOrderIDs, entry.ExpectedUnbiasedOrder); r != nil {
				return *r
			}
			if r := checkLeg("biased", biasedIDs, biasedExt,
				entry.ExpectedBiasedOrderIDs, entry.ExpectedBiasedOrder); r != nil {
				return *r
			}
		}
		res.Passed = true
		return res
	}
	return fail(fmt.Sprintf("internal: runRecencyEntry called with ordering %q", entry.Expected.Ordering))
}

// runMaxTotalCapEntry drives the SR-5.4 cap contract: walk pages until
// HasMore=false, count delivered envelopes, assert equal to
// entry.ExpectedTotal, assert final-page HasMore=false + cursor absent.
//
// entry.MaxTotal (when > 0) flows into core.PageRequest.MaxTotal on the
// first page — the codec carries it through subsequent resume calls,
// but we thread it every request for belt-and-braces. When MaxTotal is
// zero, core applies its DefaultMaxTotal=100.
//
// Safety bound: the walk gives up after (ExpectedTotal/k + 2) pages so
// a paginator regression that never sets HasMore=false surfaces as a
// bounded failure rather than an infinite loop.
func runMaxTotalCapEntry(ctx context.Context, h *Handle, entry QueryEntry, queryOpts []core.QueryOption) RunResult {
	fail := func(msg string) RunResult {
		return RunResult{
			Entry:          entry,
			FailureMessage: fmt.Sprintf("%s (%s:%d): %s", entry.Name, entry.File, entry.Line, msg),
		}
	}
	filter, err := core.NewFilter(entry.FilterSpec)
	if err != nil {
		panic(fmt.Sprintf("testkit.runMaxTotalCapEntry: core.NewFilter for pre-validated spec: %v", err))
	}
	baseReq := core.PageRequest{
		Filter:    filter,
		K:         entry.K,
		KHasValue: true,
		Text:      entry.Text,
		Mode:      entry.Mode,
		MaxTotal:  entry.MaxTotal,
	}

	maxPages := (entry.ExpectedTotal/entry.K + 2) + 2
	total := 0
	req := baseReq
	for i := 0; i < maxPages; i++ {
		page, err := core.QueryPage(ctx, h.Store, req, OpenVisibility, queryOpts...)
		if err != nil {
			return fail(fmt.Sprintf("core.QueryPage(page %d) returned error: %v", i+1, err))
		}
		total += len(page.Results)
		if !page.HasMore {
			if page.NextCursor != nil {
				return fail(fmt.Sprintf(
					"final page: HasMore=false but NextCursor=%q; final page must "+
						"omit the cursor field entirely (nil pointer)",
					*page.NextCursor))
			}
			if total != entry.ExpectedTotal {
				return fail(fmt.Sprintf(
					"max_total_cap: total delivered %d != expected_total %d "+
						"(pages walked=%d)", total, entry.ExpectedTotal, i+1))
			}
			return RunResult{Entry: entry, Passed: true}
		}
		if page.NextCursor == nil {
			return fail(fmt.Sprintf(
				"page %d HasMore=true but NextCursor is nil; the pagination "+
					"engine must issue a resume token", i+1))
		}
		req = baseReq
		req.Cursor = *page.NextCursor
	}
	return fail(fmt.Sprintf(
		"max_total_cap: walk did not terminate within %d pages (safety bound); "+
			"total delivered so far=%d, expected=%d — the SR-5.4 cap is not firing",
		maxPages, total, entry.ExpectedTotal))
}

// runCursorRejectionEntry dispatches core.QueryPage with a hand-crafted
// cursor token from entry.InvalidCursor and asserts the returned error
// is a *core.CursorError whose Kind matches ExpectedCursorErrorKind.
func runCursorRejectionEntry(ctx context.Context, h *Handle, entry QueryEntry, queryOpts []core.QueryOption) RunResult {
	fail := func(msg string) RunResult {
		return RunResult{
			Entry:          entry,
			FailureMessage: fmt.Sprintf("%s (%s:%d): %s", entry.Name, entry.File, entry.Line, msg),
		}
	}
	req := core.PageRequest{Cursor: entry.InvalidCursor}
	_, err := core.QueryPage(ctx, h.Store, req, OpenVisibility, queryOpts...)
	if err == nil {
		return fail(fmt.Sprintf(
			"cursor_rejection: core.QueryPage returned nil error on invalid_cursor=%q; "+
				"want *core.CursorError kind=%s",
			entry.InvalidCursor, entry.ExpectedCursorErrorKind))
	}
	var cerr *core.CursorError
	if !errors.As(err, &cerr) {
		return fail(fmt.Sprintf(
			"cursor_rejection: err type = %T (%v); want *core.CursorError kind=%s",
			err, err, entry.ExpectedCursorErrorKind))
	}
	wantKind, wantLabel := entry.ExpectedCursorErrorKind, ""
	var got core.CursorErrorKind
	switch wantKind {
	case CursorErrorKindEmpty:
		got = core.CursorErrEmpty
		wantLabel = "CursorErrEmpty"
	case CursorErrorKindMalformed:
		got = core.CursorErrMalformed
		wantLabel = "CursorErrMalformed"
	case CursorErrorKindVersion:
		got = core.CursorErrVersion
		wantLabel = "CursorErrVersion"
	}
	if cerr.Kind != got {
		return fail(fmt.Sprintf(
			"cursor_rejection: Kind=%d, want %s (=%d); err=%v",
			cerr.Kind, wantLabel, got, err))
	}
	return RunResult{Entry: entry, Passed: true}
}

// runErrorCaseEntry proves the surface-tier runtime rejection contract
// for an invalid raw_half_life_days by dispatching the entry through
// the IN-PROCESS MCP recall_query binding (mcp.NewInProcess over the
// SDK's in-memory transport pair). Core.QueryPage itself does not
// validate half_life_days at runtime (silently no-ops on <=0); the
// validation lives at surface layer (mcp / cli). Routing
// through the MCP handler here is the closest queries-tier proof
// that the runtime rejection actually fires end-to-end without
// spinning up a subprocess or binding a TCP listener.
//
// The tool call receives:
//   - text / mode / k / max_total copied from the entry;
//   - half_life_days = entry.RawHalfLifeDays (the unsanitised value the
//     loader deliberately preserved);
//   - filter fields from entry.FilterSpec.
//
// Stub ownership: the MCP seam takes a full mcp.Deps; the runner
// supplies the non-nil Annotate/Status/PosterList/PosterGet/PosterLookup stubs here
// (mcp never defaults them), and the Query closure re-dispatches to core.QueryPage so a
// hypothetical FUTURE core-tier runtime rejection also fires from this
// call site (belt-and-braces).
//
// Success predicate: an error-shaped MCP tool result (IsError=true, via
// the handler's toolError) whose text contains entry.ExpectedErrorSubstring
// (substring match — the exact wording is surface-owned). There is no
// HTTP-status equivalent on this surface.
func runErrorCaseEntry(ctx context.Context, h *Handle, entry QueryEntry, queryOpts []core.QueryOption) RunResult {
	fail := func(msg string) RunResult {
		return RunResult{
			Entry:          entry,
			FailureMessage: fmt.Sprintf("%s (%s:%d): %s", entry.Name, entry.File, entry.Line, msg),
		}
	}

	// Assemble the recall_query arguments from the entry. The filter/spec
	// fields are forwarded verbatim; the MCP handler applies its own
	// validation so a mis-authored filter surfaces there rather than at
	// load time.
	args := map[string]any{
		"half_life_days": *entry.RawHalfLifeDays,
		// intent is required on fresh (cursorless) MCP queries (SR-5.2);
		// supply the runner default so the call reaches half_life_days
		// validation rather than tripping the intent gate first.
		"intent": DefaultMCPIntent,
	}
	if entry.Text != "" {
		args["text"] = entry.Text
	}
	if entry.Mode != "" {
		args["mode"] = string(entry.Mode)
	}
	if entry.K != 0 {
		args["k"] = entry.K
	}
	if entry.MaxTotal != 0 {
		args["max_total"] = entry.MaxTotal
	}
	if s := entry.FilterSpec.Source; s != "" {
		args["source"] = s
	}
	if s := entry.FilterSpec.Scope; s != "" {
		args["scope"] = s
	}
	if s := entry.FilterSpec.Author; s != "" {
		args["author"] = s
	}

	// Full Deps bundle: the Query closure re-dispatches to core.QueryPage;
	// the Annotate/Status/PosterList/PosterGet/PosterLookup/
	// PosterConversations/ConversationMembers/TopicUsage stubs are non-nil (the seam
	// never defaults them) but are never invoked by the recall_query path
	// exercised here.
	// Diagnostics goes to stderr so a core panic recovered by the MCP layer
	// still surfaces its value and stack in the test output instead of only
	// the generic internal-error text. RunEntry has no *testing.T to log to.
	deps := mcp.Deps{
		Diagnostics: os.Stderr,
		Query: func(qctx context.Context, req core.PageRequest) (*core.Page, error) {
			return core.QueryPage(qctx, h.Store, req, OpenVisibility, queryOpts...)
		},
		Annotate: func(context.Context, core.AnnotateRequest) (core.AnnotateResult, error) {
			return core.AnnotateResult{}, nil
		},
		Status: func(context.Context, core.CallerDeclaration) availability.Status {
			return availability.Status{}
		},
		PosterList: func(context.Context, core.PosterListRequest) (*core.PosterPage, error) {
			return &core.PosterPage{Results: []core.PosterRecord{}}, nil
		},
		PosterGet: func(context.Context, string) (core.PosterRecord, error) {
			return core.PosterRecord{}, nil
		},
		PosterLookup: func(context.Context, core.PosterLookupRequest) (*core.PosterLookupPage, error) {
			return &core.PosterLookupPage{Results: []core.PosterLookupCandidate{}}, nil
		},
		PosterConversations: func(context.Context, core.PosterConversationsRequest) (*core.PosterConversationsPage, error) {
			return &core.PosterConversationsPage{Results: []core.PosterConversation{}}, nil
		},
		ConversationMembers: func(context.Context, core.ConversationMembersRequest) (*core.ConversationMembersPage, error) {
			return &core.ConversationMembersPage{Results: []core.ConversationMember{}}, nil
		},
		TopicUsage: func(context.Context, core.TopicRequest) (core.TopicUsageResult, error) {
			return core.TopicUsageResult{}, nil
		},
		TopicAdd: func(context.Context, core.TopicAddRequest) (core.TopicAddResult, error) {
			return core.TopicAddResult{}, nil
		},
		TopicRemove: func(context.Context, core.TopicRemoveRequest) (core.TopicRemoveResult, error) {
			return core.TopicRemoveResult{}, nil
		},
		TopicDelete: func(context.Context, core.TopicDeleteRequest) (core.TopicDeleteResult, error) {
			return core.TopicDeleteResult{State: core.TopicStateAbsent}, nil
		},
		TopicGet: func(context.Context, core.TopicGetRequest) (core.TopicGetResult, error) {
			return core.TopicGetResult{}, nil
		},
		TopicList: func(context.Context, core.TopicListRequest) (core.TopicListResult, error) {
			return core.TopicListResult{}, nil
		},
		TopicOwners: func(context.Context, core.TopicOwnersRequest) (core.TopicOwnersResult, error) {
			return core.TopicOwnersResult{}, nil
		},
		TopicSearch: func(context.Context, core.TopicSearchRequest) (core.TopicSearchResult, error) {
			return core.TopicSearchResult{}, nil
		},
		TopicAliasAdd: func(context.Context, core.TopicAliasAddRequest) (core.TopicAliasAddResult, error) {
			return core.TopicAliasAddResult{}, nil
		},
		TopicAliasRemove: func(context.Context, core.TopicAliasRemoveRequest) (core.TopicAliasRemoveResult, error) {
			return core.TopicAliasRemoveResult{}, nil
		},
		TopicMerge: func(context.Context, core.TopicMergeRequest) (core.TopicMergeResult, error) {
			return core.TopicMergeResult{}, nil
		},
	}
	session, closeFn, err := mcp.NewInProcess(ctx, deps)
	if err != nil {
		return fail(fmt.Sprintf("error_case: MCP in-process connect: %v", err))
	}
	defer closeFn()

	res, err := session.CallTool(ctx, &sdk.CallToolParams{
		Name:      MCPQueryToolName,
		Arguments: args,
	})
	if err != nil {
		return fail(fmt.Sprintf("error_case: recall_query CallTool: %v", err))
	}
	body := mcpTextOf(res)
	if !res.IsError {
		return fail(fmt.Sprintf(
			"error_case: recall_query returned a non-error result on raw_half_life_days=%v; "+
				"want IsError=true with text containing %q\n  body: %s",
			*entry.RawHalfLifeDays, entry.ExpectedErrorSubstring, body))
	}
	if !strings.Contains(body, entry.ExpectedErrorSubstring) {
		return fail(fmt.Sprintf(
			"error_case: tool-error text %q does not contain expected substring %q",
			body, entry.ExpectedErrorSubstring))
	}
	return RunResult{Entry: entry, Passed: true}
}
