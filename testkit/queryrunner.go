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
func RunEntry(ctx context.Context, h *Handle, entry QueryEntry) RunResult {
	req := buildRequest(entry)
	envs, err := core.Query(ctx, h.Store, req)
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
func RunAll(ctx context.Context, h *Handle, entries []QueryEntry) []RunResult {
	out := make([]RunResult, 0, len(entries))
	for _, e := range entries {
		out = append(out, RunEntry(ctx, h, e))
	}
	return out
}

// RunEntriesInCategory is the "load all entries in a category and run
// them" convenience the E16 gate will later wrap. It loads (via
// LoadQueriesInCategory) and runs (via RunAll) in one call so a
// category-scoped suite reads as one line.
func RunEntriesInCategory(ctx context.Context, tb testing.TB, h *Handle, category string) []RunResult {
	tb.Helper()
	entries := LoadQueriesInCategory(tb, h, category)
	return RunAll(ctx, h, entries)
}
