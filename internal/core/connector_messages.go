package core

// The connector message path (SR-4.2, SR-4.4). Every connector message
// is emitted through IngestSink, whose ingest gate refuses it during
// an upgrade window before any store read or write. The legacy Emit
// path (Slack tail, gap repair, backfill, testingester) is untouched:
// this path is a separate method on the same sink.
//
// Effects, by message kind and stored state ((source, external ID)
// identifies the item; source is the instance):
//
//   - new message, unknown ID: a new item through the same insert as
//     Emit's new item (items row, FTS row, chunk and embed rows), with
//     its raw-text hash and author name at ingest, the author's and
//     mentions' posters, the author-name accrual and the
//     conversation's fetched count + 1, all in one transaction;
//   - new message or edit, known ID, equal raw-text hash: nothing (an
//     idempotent re-delivery, no error);
//   - new message or edit, known ID, different hash: one edit-propagate
//     row, the same payload as Emit's edit, with the new hash in the
//     same transaction, so re-delivering the edited text before
//     propagation enqueues nothing more;
//   - delete, known ID: one delete-propagate row and the fetched count
//     - 1, once; a repeated delete is nothing;
//   - edit or delete, unknown ID: nothing (recall never held it, or its
//     item is already deleted).
//
// A deleted item leaves no trace (no tombstone), so a message whose
// item was deleted is new again when re-delivered, exactly once.
//
// The item's metadata is "{}" here; source-neutral metadata keys are
// added by later work.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/store"
)

// MessageOutcome is what applying one connector message did.
type MessageOutcome string

const (
	// MessageCreated: a new item was stored.
	MessageCreated MessageOutcome = "created"
	// MessageEdited: an edit-propagate row was enqueued.
	MessageEdited MessageOutcome = "edited"
	// MessageDeleted: a delete-propagate row was enqueued.
	MessageDeleted MessageOutcome = "deleted"
	// MessageUnchanged: a known message with an unchanged raw text, or
	// a delete already recorded. Nothing was written, except that a
	// known item without connector data gets its hash recorded.
	MessageUnchanged MessageOutcome = "unchanged"
	// MessageIgnored: an edit or delete of a message recall does not
	// hold. Nothing was written.
	MessageIgnored MessageOutcome = "ignored"
)

// RawTextHash is the hash of a message's raw source text that edits
// are decided on (SR-4.2): SHA-256, hex-encoded.
func RawTextHash(rawText string) string {
	sum := sha256.Sum256([]byte(rawText))
	return hex.EncodeToString(sum[:])
}

// ApplyMessage emits one connector message through the ingest sink.
// externalID is the connector's composition (ingest.Connector
// ExternalID) of the message's conversation and message IDs.
//
// Errors:
//   - *IngestRefusalError (errors.Is ErrIngestRefused) when the ingest
//     gate refuses: nothing was read or written. It is not a connector
//     error class; the runner stops emitting messages for the cycle
//     and does not advance the cursor;
//   - a ClassMalformedSource *ingest.Error for a message missing a
//     required field or carrying an invalid ID;
//   - ErrConversationNotIncluded for a conversation that is unknown or
//     not included: nothing was written and no poster created;
//   - any other error is a store failure.
func (ci *ConnectorInstance) ApplyMessage(ctx context.Context, externalID string, m ingest.Message) (MessageOutcome, error) {
	return ci.cc.sink.emitConnectorMessage(ctx, ci, externalID, m)
}

// emitConnectorMessage is the connector message path. It checks the
// gate first, like Emit.
func (c *IngestSink) emitConnectorMessage(ctx context.Context, ci *ConnectorInstance, externalID string, m ingest.Message) (MessageOutcome, error) {
	if c == nil || c.s == nil {
		return "", errors.New("core.IngestSink: nil store")
	}
	if err := checkIngestGate(ctx, c.ingest); err != nil {
		return "", err
	}
	if err := validateMessage(ci, externalID, m); err != nil {
		return "", err
	}
	ref, err := ci.includedRef(ctx, m.ConversationID)
	if err != nil {
		return "", err
	}
	existing, err := c.s.LookupConnectorItem(ctx, ci.name, externalID)
	known := err == nil
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return "", fmt.Errorf("core.IngestSink: connector message %s/%s: %w", ci.name, externalID, err)
	}

	switch m.Kind {
	case ingest.MessageNew:
		if !known {
			return c.createConnectorItem(ctx, ci, ref, externalID, m)
		}
		return c.editConnectorItem(ctx, ci, externalID, existing, m)
	case ingest.MessageEdit:
		if !known {
			return MessageIgnored, nil
		}
		return c.editConnectorItem(ctx, ci, externalID, existing, m)
	default: // ingest.MessageDelete; validateMessage admits nothing else
		if !known {
			return MessageIgnored, nil
		}
		return c.deleteConnectorItem(ctx, ci, ref, externalID, existing)
	}
}

func (c *IngestSink) createConnectorItem(ctx context.Context, ci *ConnectorInstance, ref, externalID string, m ingest.Message) (MessageOutcome, error) {
	fields, err := ident.MapItem(ci.name, m.ConversationID, m.AuthorID)
	if err != nil {
		return "", malformed("invalid message identity", err)
	}
	posters := []string{fields.Author}
	mentions, err := ci.posterIDs(m.MentionIDs)
	if err != nil {
		return "", err
	}
	posters = append(posters, mentions...)

	payload := mustJSON(newItemPayload{Source: fields.Source, ExternalID: externalID})
	_, err = c.s.InsertConnectorItem(ctx, store.ConnectorItemInsert{
		Item: coretype.Item{
			Source:     fields.Source,
			ExternalID: externalID,
			Scope:      fields.Scope,
			Timestamp:  m.Timestamp,
			Author:     fields.Author,
			SourceRef:  m.SourceRef,
			Text:       searchText(m),
		},
		ConversationRef: ref,
		RawTextHash:     RawTextHash(m.Text),
		AuthorName:      m.AuthorName,
		Posters:         posters,
		ObservedAt:      ci.cc.clock.Now(),
		Pending: []store.PendingWork{
			{Kind: coretype.PendingChunk, PayloadJSON: payload, EnqueuedAt: m.Timestamp},
			{Kind: coretype.PendingEmbed, PayloadJSON: payload, EnqueuedAt: m.Timestamp},
		},
	})
	if err != nil {
		return "", fmt.Errorf("core.IngestSink: connector new item %s/%s: %w", ci.name, externalID, err)
	}
	ci.observe(m.AuthorID)
	ci.observe(m.MentionIDs...)
	return MessageCreated, nil
}

func (c *IngestSink) editConnectorItem(ctx context.Context, ci *ConnectorInstance, externalID string, existing store.ConnectorItem, m ingest.Message) (MessageOutcome, error) {
	hash := RawTextHash(m.Text)
	if existing.RawTextHash == hash {
		return MessageUnchanged, nil
	}
	mentions, err := ci.posterIDs(m.MentionIDs)
	if err != nil {
		return "", err
	}
	text := searchText(m)
	edit := store.ConnectorEdit{ItemID: existing.ItemID, RawTextHash: hash, Posters: mentions}
	outcome := MessageEdited
	if existing.RawTextHash == "" && existing.Text == text {
		// A known item without connector data whose searchable text is
		// already current: record the hash only.
		outcome = MessageUnchanged
	} else {
		edit.Pending = &store.PendingWork{
			Kind: coretype.PendingEditPropagate,
			PayloadJSON: mustJSON(editPayload{
				Source:     ci.name,
				ExternalID: externalID,
				ItemID:     existing.ItemID,
				NewText:    text,
			}),
		}
	}
	if err := c.s.ApplyConnectorEdit(ctx, edit); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			// Deleted between the lookup and the write.
			return MessageIgnored, nil
		}
		return "", fmt.Errorf("core.IngestSink: connector edit %s/%s: %w", ci.name, externalID, err)
	}
	ci.observe(m.MentionIDs...)
	return outcome, nil
}

func (c *IngestSink) deleteConnectorItem(ctx context.Context, ci *ConnectorInstance, ref, externalID string, existing store.ConnectorItem) (MessageOutcome, error) {
	enqueued, err := c.s.ApplyConnectorDelete(ctx, existing.ItemID, ref, store.PendingWork{
		Kind: coretype.PendingDeletePropagate,
		PayloadJSON: mustJSON(deletePayload{
			Source:     ci.name,
			ExternalID: externalID,
			ItemID:     existing.ItemID,
		}),
	})
	if errors.Is(err, store.ErrNotFound) {
		return MessageIgnored, nil
	}
	if err != nil {
		return "", fmt.Errorf("core.IngestSink: connector delete %s/%s: %w", ci.name, externalID, err)
	}
	if !enqueued {
		return MessageUnchanged, nil
	}
	return MessageDeleted, nil
}

// validateMessage checks the fields each kind requires. Detail texts
// are fixed; the rejected values are never echoed.
func validateMessage(ci *ConnectorInstance, externalID string, m ingest.Message) error {
	switch m.Kind {
	case ingest.MessageNew, ingest.MessageEdit, ingest.MessageDelete:
	default:
		return ingest.NewError(ingest.ClassMalformedSource, "unknown message kind")
	}
	if externalID == "" {
		return ingest.NewError(ingest.ClassMalformedSource, "message has no external ID")
	}
	if _, err := ci.ConversationRef(m.ConversationID); err != nil {
		return err
	}
	if err := ident.ValidateNative(m.ID); err != nil {
		return malformed("invalid message ID", err)
	}
	if m.Kind != ingest.MessageNew {
		if m.Kind == ingest.MessageEdit {
			return validateMentions(ci, m.MentionIDs)
		}
		return nil
	}
	if _, err := ci.PosterID(m.AuthorID); err != nil {
		return malformed("invalid author ID", err)
	}
	if m.Timestamp.IsZero() {
		return ingest.NewError(ingest.ClassMalformedSource, "message has no timestamp")
	}
	return validateMentions(ci, m.MentionIDs)
}

func validateMentions(ci *ConnectorInstance, ids []string) error {
	for _, id := range ids {
		if _, err := ci.PosterID(id); err != nil {
			return malformed("invalid mention ID", err)
		}
	}
	return nil
}

// searchText is the text an item stores: SearchText, or the raw text
// when the connector gives none.
func searchText(m ingest.Message) string {
	if m.SearchText != "" {
		return m.SearchText
	}
	return m.Text
}
