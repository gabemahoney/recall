package core

// Per-root thread state (SR-2.2) for connectors that track threads
// (ingest.ThreadTracker). Core implements the source-neutral read side,
// ingest.ThreadState, over the store's 012 table, and the cycle runner
// hands it to the connector. Marks are written only with a stored page
// (RecordPageProgress): the runner records a page's marks, its pruning
// and its cursor in one transaction after every message of the page is
// stored, so a mark never passes a reply recall has not stored, and a
// page the ingest gate refuses records none. A mark only moves forward.

import (
	"context"
	"fmt"
	"time"

	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/store"
)

var _ ingest.ThreadState = (*ConnectorInstance)(nil)

// ThreadMarks returns the stored thread marks of conversationID's roots
// whose root time is within [from, to] at whole seconds
// (ingest.ThreadState).
func (ci *ConnectorInstance) ThreadMarks(ctx context.Context, conversationID string, from, to time.Time) ([]ingest.ThreadMark, error) {
	ref, err := ci.ConversationRef(conversationID)
	if err != nil {
		return nil, err
	}
	rows, err := ci.store().ThreadMarks(ctx, ref, from, to)
	if err != nil {
		return nil, fmt.Errorf("core: read thread marks: %w", err)
	}
	out := make([]ingest.ThreadMark, 0, len(rows))
	for _, m := range rows {
		out = append(out, ingest.ThreadMark{
			RootID:          m.RootID,
			RootTime:        m.RootAt,
			LatestReplyID:   m.LatestReplyID,
			LatestReplyTime: m.LatestReplyAt,
		})
	}
	return out, nil
}

// RecordPageProgress durably records a stored page's outcome, in one
// transaction: its thread marks (each moves only forward), its
// thread-state pruning (FetchResult.PruneThreadsBefore) and its cursor
// with the backfill state, as RecordProgress does. The caller calls it
// only after every message of the page is stored. A malformed mark (no
// root or reply ID, an invalid ID, no time) is a ClassMalformedSource
// error and nothing is recorded.
func (ci *ConnectorInstance) RecordPageProgress(ctx context.Context, conversationID string, res ingest.FetchResult) error {
	ref, err := ci.ConversationRef(conversationID)
	if err != nil {
		return err
	}
	marks := make([]store.ThreadMark, 0, len(res.ThreadMarks))
	for _, m := range res.ThreadMarks {
		if err := validateThreadMark(m); err != nil {
			return err
		}
		marks = append(marks, store.ThreadMark{
			ConversationRef: ref,
			RootID:          m.RootID,
			RootAt:          m.RootTime,
			LatestReplyID:   m.LatestReplyID,
			LatestReplyAt:   m.LatestReplyTime,
		})
	}
	if err := ci.store().RecordIngestPage(ctx, store.IngestPage{
		ConversationRef:    ref,
		Cursor:             res.Cursor,
		BackfillComplete:   res.CaughtUp,
		At:                 ci.cc.clock.Now(),
		ThreadMarks:        marks,
		PruneThreadsBefore: res.PruneThreadsBefore,
	}); err != nil {
		return fmt.Errorf("core: record ingest progress: %w", err)
	}
	return nil
}

// validateThreadMark checks a mark's fields. Detail texts are fixed;
// the rejected values are never echoed.
func validateThreadMark(m ingest.ThreadMark) error {
	if err := ident.ValidateNative(m.RootID); err != nil {
		return malformed("invalid thread root ID", err)
	}
	if err := ident.ValidateNative(m.LatestReplyID); err != nil {
		return malformed("invalid thread reply ID", err)
	}
	if m.RootTime.IsZero() || m.LatestReplyTime.IsZero() {
		return ingest.NewError(ingest.ClassMalformedSource, "thread mark has no time")
	}
	return nil
}
