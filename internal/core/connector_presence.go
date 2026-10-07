package core

// Presence-derived deletes (SR-5.4, SR-2.2, SR-4.4). A connector that
// has completely re-read a range of one conversation reports the
// messages present in it (ingest.PresenceReport); core deletes every
// stored item of the instance and conversation inside that range that
// the report does not name. The decision is generic: core knows only
// the range, the conversation, the thread key each item was stored
// with (SR-4.5) and the instance's external-ID composition
// (WithExternalIDs); it has no source-specific code, and the connector
// never sees the store.
//
// # Candidates
//
// The candidates of a report are the instance's connector items (never
// a legacy item) of the report's conversation whose whole stored second
// lies inside [From, To]: item times are stored at whole seconds, so an
// item whose second straddles a bound may lie outside the range and is
// left alone. Of those:
//
//   - a top-level report (no ThreadRootID) considers the items that are
//     no reply: no thread key, or a thread key whose composed external
//     ID is the item's own (a root);
//   - a thread report considers the items whose thread key is the
//     report's root, except the root itself.
//
// A candidate whose external ID is not among the composed external IDs
// of the report's Present IDs is deleted through the message path's
// delete (deleteConnectorItem): one delete-propagate row and the
// conversation's fetched count - 1, in one transaction, and nothing
// when a delete is already recorded for the item, so a repeated report
// changes nothing.
//
// # Gate
//
// A presence report is a message emission (SR-4.4): ApplyPresence
// checks the ingest gate before it reads anything, and again before
// each delete. A refused report deletes nothing (a report refused
// part-way keeps the deletes already recorded, each complete; the
// connector reports the range again later).

import (
	"context"
	"fmt"
	"time"

	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/store"
)

// ApplyPresence applies one presence report (see the file comment) and
// returns the number of items it deleted (each a new delete-propagate
// row).
//
// Errors (nothing further is deleted):
//   - *IngestRefusalError (errors.Is ErrIngestRefused) when the ingest
//     gate refuses; before any delete, nothing was read or written;
//   - a ClassMalformedSource *ingest.Error for a report with an invalid
//     conversation, root or present ID, an ID the instance cannot
//     compose into an external ID, a missing bound or From after To:
//     nothing was read or written;
//   - ErrConversationNotIncluded for a conversation that is unknown or
//     not included: nothing was written;
//   - any other error is a store failure.
func (ci *ConnectorInstance) ApplyPresence(ctx context.Context, rep ingest.PresenceReport) (int, error) {
	sink := ci.cc.sink
	if err := checkIngestGate(ctx, sink.ingest); err != nil {
		return 0, err
	}
	present, rootExternalID, err := ci.validatePresence(rep)
	if err != nil {
		return 0, err
	}
	conv, err := ci.includedConversation(ctx, rep.ConversationID)
	if err != nil {
		return 0, err
	}
	from, to, ok := wholeSecondsWithin(rep.From, rep.To)
	if !ok {
		return 0, nil
	}
	items, err := ci.store().ConnectorItemsInRange(ctx, ci.name, rep.ConversationID, rep.ThreadRootID, from, to)
	if err != nil {
		return 0, fmt.Errorf("core: presence report %s: %w", ci.name, err)
	}
	deleted := 0
	for _, it := range items {
		if _, ok := present[it.ExternalID]; ok {
			continue
		}
		if !ci.presenceCandidate(rep, rootExternalID, it) {
			continue
		}
		if err := checkIngestGate(ctx, sink.ingest); err != nil {
			return deleted, err
		}
		outcome, err := sink.deleteConnectorItem(ctx, ci, conv.Ref, it.ExternalID, store.ConnectorItem{ItemID: it.ItemID})
		if err != nil {
			return deleted, err
		}
		if outcome == MessageDeleted {
			deleted++
		}
	}
	return deleted, nil
}

// validatePresence checks a report's fields and composes the external
// IDs of its present messages (a set) and, for a thread report, of its
// root. Detail texts are fixed; the rejected values are never echoed.
func (ci *ConnectorInstance) validatePresence(rep ingest.PresenceReport) (present map[string]struct{}, rootExternalID string, err error) {
	if _, err := ci.ConversationRef(rep.ConversationID); err != nil {
		return nil, "", err
	}
	if rep.From.IsZero() || rep.To.IsZero() {
		return nil, "", ingest.NewError(ingest.ClassMalformedSource, "presence report has no range bound")
	}
	if rep.From.After(rep.To) {
		return nil, "", ingest.NewError(ingest.ClassMalformedSource, "presence report range ends before it starts")
	}
	if rep.ThreadRootID != "" {
		if err := ident.ValidateNative(rep.ThreadRootID); err != nil {
			return nil, "", malformed("invalid presence thread root ID", err)
		}
		if rootExternalID, err = ci.externalID(rep.ConversationID, rep.ThreadRootID); err != nil {
			return nil, "", malformed("presence thread root has no external ID", err)
		}
	}
	present = make(map[string]struct{}, len(rep.Present))
	for _, id := range rep.Present {
		if err := ident.ValidateNative(id); err != nil {
			return nil, "", malformed("invalid presence message ID", err)
		}
		ext, err := ci.externalID(rep.ConversationID, id)
		if err != nil {
			return nil, "", malformed("presence message has no external ID", err)
		}
		present[ext] = struct{}{}
	}
	return present, rootExternalID, nil
}

// presenceCandidate reports whether a stored item of the report's
// conversation and time range is of the report's kind (see
// "Candidates" in the file comment). The store returned only items
// carrying the report's root as thread key for a thread report.
func (ci *ConnectorInstance) presenceCandidate(rep ingest.PresenceReport, rootExternalID string, it store.ConnectorRangeItem) bool {
	if rep.ThreadRootID != "" {
		return it.ThreadKey == rep.ThreadRootID && it.ExternalID != rootExternalID
	}
	if it.ThreadKey == "" {
		return true
	}
	// A root carries its own message ID as thread key. A key that is no
	// native ID, or that the instance cannot compose, is not one the
	// message path writes: the item is not provably top level, so a
	// top-level report never deletes it.
	if ident.ValidateNative(it.ThreadKey) != nil {
		return false
	}
	own, err := ci.externalID(rep.ConversationID, it.ThreadKey)
	return err == nil && own == it.ExternalID
}

// wholeSecondsWithin returns the unix seconds S whose whole second [S,
// S+1s) lies inside the closed range [from, to], as the bounds of a
// closed range of stored timestamps; ok is false when there is none.
func wholeSecondsWithin(from, to time.Time) (lo, hi int64, ok bool) {
	first := from.Truncate(time.Second)
	if first.Before(from) {
		first = first.Add(time.Second)
	}
	last := to.Add(time.Nanosecond - time.Second).Truncate(time.Second)
	if last.Before(first) {
		return 0, 0, false
	}
	return first.Unix(), last.Unix(), true
}
