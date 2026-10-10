package core

// The connector message path (SR-4.2, SR-4.4). Every connector message
// is emitted through IngestSink, whose ingest gate refuses it during
// an upgrade window before any store read or write. The Emit path
// (testingester, the eval and perf corpus loaders, testkit) is
// separate: this path is a separate method on the same sink.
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
// # Rendering (SR-4.2, SR-5.5)
//
// The text an item stores (and an edit's new text) is the message's
// SearchText, or its raw Text when SearchText is empty, unless the
// instance has a render step (WithRenderer, the connector's
// ingest.MessageRenderer): then it is the step's text. The step runs
// only where a store write follows: for a new message with an unknown
// ID, and for a new message or edit of a known ID whose raw-text hash
// differs from the stored one, after the ingest gate admitted the
// message and before the transaction. An unchanged re-delivery, an
// edit or delete of an unknown ID and a delete never invoke it. The
// hash is always of the raw Text, so a change the step alone would see
// (a referenced poster's rename) is never an edit. A step error writes
// nothing and is returned as is.
//
// # Item metadata (SR-4.5)
//
// A new connector item's metadata_json holds the source-neutral keys
// defined in internal/coretype (connector_metadata.go), written once at
// ingest: the conversation's name (when known) and kind, the thread key
// (when the message has one), the mentioned poster IDs (when any) and
// the author name at ingest (when given). Absent optional values are
// omitted. Edits and re-deliveries do not rewrite metadata; the only
// later metadata change is the late-root re-key below.
//
// # Thread keys (SR-4.5)
//
// A thread key is a native message ID: the root's, which is unique
// within the conversation and so within the item's (source, scope),
// the only range the chunker compares keys in. At ingest:
//
//   - a reply (ThreadRootID names another message) gets its root's
//     message ID;
//   - a message the connector reports as a root (ThreadRootID equal to
//     its own ID) gets its own ID;
//   - a message with no ThreadRootID gets its own ID when a stored item
//     in its conversation already carries that ID as its key (a root
//     stored after a reply naming it), whatever the two timestamps, and
//     no key otherwise.
//
// The final keys do not depend on the order in which a root and its
// replies arrive, and whichever of the root and its first stored reply
// arrives second dissolves the chunks of the other for re-chunking:
//
//   - root stored after its replies: when a stored item already
//     carries the new message's ID as its key (whether or not the
//     connector reports the message as a root), the message's insert
//     transaction also dissolves every chunk containing such an item,
//     and the message's own PendingChunk re-chunks them with it
//     (store.ConnectorItemInsert.RegroupThreadKey). The replies are not
//     edited: their text, FTS rows, annotations, item embeddings and
//     metadata stay as they are;
//   - root stored before its replies (a late root): when a new reply
//     is stored, the root it names, if it is a stored connector item
//     not yet keyed, is re-keyed with its own ID in the reply's insert
//     transaction: its key is recorded and its chunks are dissolved and
//     re-chunked; its text, FTS row, annotations and item embedding
//     stay as they are, and it is not an edit
//     (store.ConnectorItemInsert.ThreadRoot). The root is found by the
//     external ID the instance's composition (WithExternalIDs) gives
//     for (conversation, ThreadRootID).
//
// The chunker walks the uncovered items of the (source, scope) in time
// order, comparing neighbours, so after the re-chunk the root shares a
// chunk with its replies only when no uncovered message outside the
// thread sits between them (the thread wall splits there) and no other
// boundary signal, such as a time gap over the chunker's time-gap
// threshold, separates them, as for legacy threads. A chunk the
// chunker has already written is never reopened for a later reply (the
// chunker's covered-items rule). Both regroup paths ride the new
// message's insert, so they run only for a message the ingest gate
// admitted, and a re-delivered message (no insert) does neither.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/namenorm"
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
//   - the instance's render step's error (WithRenderer), as it
//     returned it: nothing was written;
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
	conv, err := ci.includedConversation(ctx, m.ConversationID)
	if err != nil {
		return "", err
	}
	ref := conv.Ref
	existing, err := c.s.LookupConnectorItem(ctx, ci.name, externalID)
	known := err == nil
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return "", fmt.Errorf("core.IngestSink: connector message %s/%s: %w", ci.name, externalID, err)
	}

	switch m.Kind {
	case ingest.MessageNew:
		if !known {
			return c.createConnectorItem(ctx, ci, conv, externalID, m)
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

func (c *IngestSink) createConnectorItem(ctx context.Context, ci *ConnectorInstance, conv store.Conversation, externalID string, m ingest.Message) (MessageOutcome, error) {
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

	thread, err := c.threadKey(ctx, ci, fields, m)
	if err != nil {
		return "", err
	}

	text, err := ci.render(ctx, m)
	if err != nil {
		return "", err
	}

	payload := mustJSON(newItemPayload{Source: fields.Source, ExternalID: externalID})
	_, err = c.s.InsertConnectorItem(ctx, store.ConnectorItemInsert{
		Item: coretype.Item{
			Source:       fields.Source,
			ExternalID:   externalID,
			Scope:        fields.Scope,
			Timestamp:    m.Timestamp,
			Author:       fields.Author,
			SourceRef:    m.SourceRef,
			Text:         text,
			MetadataJSON: connectorMetadata(conv, thread.key, mentions, m.AuthorName),
		},
		ConversationRef: conv.Ref,
		RawTextHash:     RawTextHash(m.Text),
		AuthorName:      m.AuthorName,
		Posters:         posters,
		ObservedAt:      ci.cc.clock.Now(),
		Pending: []store.PendingWork{
			{Kind: coretype.PendingChunk, PayloadJSON: payload, EnqueuedAt: m.Timestamp},
			{Kind: coretype.PendingEmbed, PayloadJSON: payload, EnqueuedAt: m.Timestamp},
		},
		ThreadRoot:       thread.lateRoot,
		RegroupThreadKey: thread.regroupKey,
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
	text, err := ci.render(ctx, m)
	if err != nil {
		return "", err
	}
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

// threadPlan is a new message's thread key and the thread work its
// insert transaction does (see "Thread keys" in the file comment).
type threadPlan struct {
	// key is the message's thread key; "" for none.
	key string
	// lateRoot is the late-root re-key of the root a reply names; nil
	// when the message is not a reply or its root's external ID cannot
	// be composed (such a root can never have been stored).
	lateRoot *store.ThreadRootRekey
	// regroupKey is the message's own ID when stored items already
	// carry it as their thread key; "" otherwise.
	regroupKey string
}

// threadKey decides a new message's thread key and thread work (see
// "Thread keys" in the file comment).
func (c *IngestSink) threadKey(ctx context.Context, ci *ConnectorInstance, fields ident.ItemFields, m ingest.Message) (threadPlan, error) {
	if m.ThreadRootID == "" || m.ThreadRootID == m.ID {
		replied, err := c.s.ThreadKeyHasReply(ctx, fields.Source, fields.Scope, m.ID)
		if err != nil {
			return threadPlan{}, fmt.Errorf("core.IngestSink: connector thread key %s: %w", ci.name, err)
		}
		if replied {
			return threadPlan{key: m.ID, regroupKey: m.ID}, nil
		}
		if m.ThreadRootID == m.ID {
			return threadPlan{key: m.ID}, nil
		}
		return threadPlan{}, nil
	}
	plan := threadPlan{key: m.ThreadRootID}
	rootExternalID, err := ci.externalID(m.ConversationID, m.ThreadRootID)
	if err != nil {
		return plan, nil
	}
	plan.lateRoot = &store.ThreadRootRekey{
		ExternalID: rootExternalID,
		ThreadKey:  m.ThreadRootID,
		EnqueuedAt: m.Timestamp,
	}
	return plan, nil
}

// connectorMetadata renders a new connector item's metadata_json with
// the source-neutral keys (coretype.Meta*). Optional values that are
// absent are omitted. mentions are poster IDs; duplicates are dropped,
// keeping the first occurrence. The author name is recorded in the
// form the item's connector data holds (trimmed, NFC).
func connectorMetadata(conv store.Conversation, threadKey string, mentions []string, authorName string) string {
	meta := map[string]any{
		coretype.MetaConversationKind: conv.Kind,
	}
	if conv.Name != "" {
		meta[coretype.MetaConversationName] = conv.Name
	}
	if threadKey != "" {
		meta[coretype.MetaThreadKey] = threadKey
	}
	if len(mentions) > 0 {
		seen := make(map[string]struct{}, len(mentions))
		list := make([]string, 0, len(mentions))
		for _, pid := range mentions {
			if _, dup := seen[pid]; dup {
				continue
			}
			seen[pid] = struct{}{}
			list = append(list, pid)
		}
		meta[coretype.MetaMentions] = list
	}
	if name := namenorm.Compare(authorName); name != "" {
		meta[coretype.MetaAuthorName] = name
	}
	return mustJSON(meta)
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
	if m.ThreadRootID != "" {
		if err := ident.ValidateNative(m.ThreadRootID); err != nil {
			return malformed("invalid thread root ID", err)
		}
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

// searchText is the text an item stores without a render step:
// SearchText, or the raw text when the connector gives none.
func searchText(m ingest.Message) string {
	if m.SearchText != "" {
		return m.SearchText
	}
	return m.Text
}

// render returns the text a new or changed message stores (see
// "Rendering" in the file comment): the instance's render step's text
// when it has one and the step returns non-empty text, else
// searchText. Callers invoke it only for a message the gate admitted
// that is new or whose raw-text hash changed. A render error is
// returned as is, so its class reaches the runner; nothing is stored.
func (ci *ConnectorInstance) render(ctx context.Context, m ingest.Message) (string, error) {
	if ci.renderer == nil {
		return searchText(m), nil
	}
	text, err := ci.renderer.RenderMessage(ctx, m)
	if err != nil {
		return "", err
	}
	if text == "" {
		return searchText(m), nil
	}
	return text, nil
}
