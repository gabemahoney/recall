package serve

// Retroactive channel prune helper for the `recall ingest slack forget
// <channel-id>` CLI subcommand (t3.o7w.ve.7z.cq).
//
// # Why this lives in internal/serve
//
// cmd/recall/main.go's file-header rule forbids importing internal/store,
// internal/worker, or internal/propagate from any package under cmd/. The
// forget driver has to touch all three seams (list items, drive delete
// cascade, clear HWM), so the driver body lives here and cmd/recall calls
// through this one function. That keeps the binding surface pure wiring
// and matches the OpenRuntime / MaybeColdStartBackfill pattern that
// serve.go already uses for other cmd/-side entrypoints.
//
// # Which E11 shape we picked and why
//
// The ticket allowed two shapes: (a) enqueue PendingDeletePropagate rows
// per item and drain them via propagate.DeleteWorker, or (b) call
// store.PropagateDelete directly — the same code path the worker uses.
// We picked (b) for three concrete reasons:
//
//  1. The operator posture is synchronous: the ticket pins that "the
//     propagation must complete before the command exits". Direct calls
//     give a bounded, in-line loop with no queue-draining coordination
//     required.
//  2. Draining the delete-propagate queue would also process ANY
//     unrelated delete-propagate rows sitting in the queue (e.g. from an
//     in-flight upstream Slack delete stream), inflating the reported
//     item count and coupling the operator command to background work
//     it did not initiate. Direct calls address only the target
//     channel's items.
//  3. It avoids racing a co-resident `recall serve`'s DeleteWorker over
//     ClaimPending — even in the intended "forget runs while serve is
//     down" workflow, refusing to touch the pending queue keeps the
//     invariant crisp.
//
// The audit-trail loss is negligible: forget IS the operator-initiated
// signal, and the store's item deletion + HWM rewrite ARE the durable
// record. E1/E11's enqueue-as-ack discipline exists to record
// upstream-driven events; it is not the right frame for an operator
// prune.
//
// # No workers started
//
// This helper opens the store directly and does not construct a
// Runtime. Starting the background embed / chunk / summary / propagate
// workers would race the direct PropagateDelete calls (the delete
// worker would keep the pending queue live while the direct path
// deletes items out from under it). A bare store handle + explicit
// close is enough for the whole operation.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest/slack"
	"github.com/gabemahoney/recall/internal/ingest/slack/backfill"
	"github.com/gabemahoney/recall/internal/store"
)

// ErrForgetNoItems signals that the requested channel yielded zero
// items — the driver treats it as a non-zero-exit condition (per the
// ticket's "unknown/empty channel" acceptance criterion). Exposed as a
// typed sentinel so cmd/recall can format the operator message without
// re-parsing the error string.
var ErrForgetNoItems = errors.New("serve.ForgetSlackChannel: no items for channel")

// ForgetSlackChannel retroactively prunes every item with
// source="slack" and scope=channelID from the state directory, then
// clears the channel's backfill high-water mark so a subsequent
// `recall serve` cold-start re-ingests the channel from origin.
//
// Return semantics:
//
//   - (count, nil): count items were deleted through the E11 cascade
//     (chunks, chunk FTS, chunk embeddings, item FTS, item embedding,
//     annotations) and the HWM was cleared.
//   - (0, ErrForgetNoItems): the channel matched no items — the HWM
//     is NOT cleared (nothing to cascade). The caller exits non-zero.
//   - (n, err) with err != ErrForgetNoItems: a partial run —
//     n items were successfully deleted before an unrecoverable error;
//     the HWM is NOT cleared. The caller exits non-zero.
//
// logSink receives per-failure diagnostic lines when an individual
// item's PropagateDelete fails (a rare condition — usually indicates a
// concurrent writer or a store IO error). Pass io.Discard to suppress.
//
// This function never prompts; the ticket pins "no interactive
// confirmation" (operator-maintenance posture per SRD).
//
// vis is the required visibility decision (SR-12.4 item 12). A missing
// decision (the zero core.Visibility) fails closed with
// *core.MissingVisibilityError before anything else, so the store is not
// opened, nothing is deleted and the HWM is untouched. A restricted
// decision restricts the enumeration in its SQL, so a channel outside the
// set behaves exactly like a nonexistent channel (ErrForgetNoItems). Open
// behaves as before. This function has no access gate of its own: the
// CLI's admin gate on `recall ingest …` (cmd/recall/admingate.go) runs
// before it.
//
// Only legacy items are ever touched: the enumeration selects source
// "slack" (slack.Source), the reserved instance name no connector
// instance may take (ident.ErrInstanceReserved), so no connector item
// matches; the cascade deletes only the listed items and their chunks,
// embeddings and annotations, never a poster, name or membership record;
// and the HWM cleared is the legacy backfill's.
func ForgetSlackChannel(ctx context.Context, stateDir, channelID string, vis core.Visibility, logSink io.Writer) (int, error) {
	restr, err := vis.StoreRestriction()
	if err != nil {
		return 0, err
	}
	if stateDir == "" {
		return 0, errors.New("serve.ForgetSlackChannel: state directory is required")
	}
	if channelID == "" {
		return 0, errors.New("serve.ForgetSlackChannel: channel ID is required")
	}
	if logSink == nil {
		logSink = io.Discard
	}

	s, err := store.Open(stateDir)
	if err != nil {
		return 0, fmt.Errorf("serve.ForgetSlackChannel: open store: %w", err)
	}
	defer func() { _ = s.Close() }()

	ids, err := s.ListItemIdentifiersBySourceScopeWithin(ctx, slack.Source, channelID, restr)
	if err != nil {
		return 0, fmt.Errorf("serve.ForgetSlackChannel: list items: %w", err)
	}
	if len(ids) == 0 {
		return 0, ErrForgetNoItems
	}

	// Drive the E11 delete cascade one item at a time. store.PropagateDelete
	// is the same code path propagate.DeleteWorker's processRow calls, so
	// the cascade semantics (dissolve containing chunks, drop item FTS +
	// embedding, cascade annotations, delete item row, enqueue survivor
	// re-chunk if any) are identical. A per-item ErrNotFound (concurrent
	// delete) is treated as a benign no-op — the invariant "post-run zero
	// items for the scope" still holds.
	var deleted int
	for _, it := range ids {
		if err := ctx.Err(); err != nil {
			return deleted, fmt.Errorf("serve.ForgetSlackChannel: %w", err)
		}
		perr := s.PropagateDelete(ctx, store.DeletePropagation{ItemID: it.ID})
		if perr == nil {
			deleted++
			continue
		}
		if errors.Is(perr, store.ErrNotFound) {
			// Someone else already removed this row (concurrent delete
			// worker, or a duplicate forget invocation). Do NOT count
			// it toward this run's total — but do not abort either.
			fmt.Fprintf(logSink, "recall ingest slack forget: item %d already gone\n", it.ID)
			continue
		}
		return deleted, fmt.Errorf("serve.ForgetSlackChannel: delete item %d (%s/%s): %w",
			it.ID, it.Source, it.ExternalID, perr)
	}

	// HWM clear is part of the forget cascade so re-add re-ingests
	// (PM decision verbatim). Compute the staging root the same way
	// ExecRunner does — the marks file lives next to the per-channel
	// export trees at <stateDir>/slack-backfill/hwm.json.
	stagingRoot := filepath.Join(stateDir, backfill.StagingDirName)
	marks, err := backfill.LoadMarks(stagingRoot)
	if err != nil {
		return deleted, fmt.Errorf("serve.ForgetSlackChannel: load marks: %w", err)
	}
	if err := marks.Clear(channelID); err != nil {
		return deleted, fmt.Errorf("serve.ForgetSlackChannel: clear HWM: %w", err)
	}
	return deleted, nil
}
