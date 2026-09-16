package testkit

// Testkit query-runner (SR-10.2). Executes a loaded QueryEntry against
// the core query entry point on a corpus-loaded temp state dir and
// mechanically evaluates the entry's expectation.
//
// # Shape and forward compatibility
//
// The runner has one dispatch site: core.Query. Bindings (CLI, MCP,
// REST) execute the same core.Query, so E10's cross-surface equivalence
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
	"fmt"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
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

	req := buildRequest(entry)
	queryOpts := make([]core.QueryOption, 0, 1)
	if cfg.embedder != nil {
		queryOpts = append(queryOpts, core.WithEmbedder(cfg.embedder))
	}
	envs, err := core.Query(ctx, h.Store, req, queryOpts...)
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
		res.Passed = true
	} else {
		res.FailureMessage = fmt.Sprintf("%s (%s:%d): %s",
			entry.Name, entry.File, entry.Line, msg)
	}
	return res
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
		})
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

// RunEntriesInCategory is the "load all entries in a category and run
// them" convenience the E16 gate will later wrap. It loads (via
// LoadQueriesInCategory) and runs (via RunAll) in one call so a
// category-scoped suite reads as one line.
func RunEntriesInCategory(ctx context.Context, tb testing.TB, h *Handle, category string, opts ...RunOption) []RunResult {
	tb.Helper()
	entries := LoadQueriesInCategory(tb, h, category)
	return RunAll(ctx, h, entries, opts...)
}
