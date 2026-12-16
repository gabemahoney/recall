package store

// Per connector item data on the 008
// connector_items table, written atomically with the item insert, the
// edit enqueue or the delete enqueue of the connector message path in
// internal/core.
//
// A connector_items row lives exactly as long as its item: it goes
// with the item through ON DELETE CASCADE, and PropagateDelete and the
// Cutover Purge (connector_purge.go) also delete it explicitly. There is
// no tombstone, so a message whose item was deleted is new again on
// re-delivery.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/namenorm"
)

// ConnectorItem is the stored state the connector message path decides
// on: the item's ID and searchable text, and its connector data.
type ConnectorItem struct {
	ItemID int64
	// Text is the item's current searchable text.
	Text string
	// RawTextHash is the stored hash of the raw source text; empty when
	// the item has no connector data.
	RawTextHash string
	// AuthorName is the author name recorded at ingest; empty for none.
	AuthorName string
}

// ConnectorItemInsert is one new connector item and everything written
// with it.
type ConnectorItemInsert struct {
	// Item is the canonical item. Its Author is a poster ID.
	Item coretype.Item
	// ConversationRef is the item's conversation; its fetched count is
	// incremented.
	ConversationRef string
	// RawTextHash is the hash of the raw source text. Required.
	RawTextHash string
	// AuthorName is the author's name at ingest, raw; it is normalized
	// here (compare form). Empty means none: nothing is recorded or
	// accrued. A non-empty name also accrues to the author as a
	// non-report observation (it never sets the current name).
	AuthorName string
	// Posters are poster IDs created if absent, in order (the author,
	// then mentions).
	Posters []string
	// ObservedAt is the observation time for the author-name accrual.
	// Zero means the store's clock.
	ObservedAt time.Time
	// Pending rows are enqueued in the same transaction.
	Pending []PendingWork
	// ThreadRoot, when set, names the thread root the new item replies
	// to. After the insert, in the same transaction, the root is
	// re-keyed when it is a stored connector item (its metadata is a
	// JSON object with the conversation-kind key) with no thread key
	// yet (see thread_keys.go). A root that is not stored, whose
	// metadata is not a JSON object, that is not a connector item, or
	// that is already keyed is left alone.
	ThreadRoot *ThreadRootRekey
	// RegroupThreadKey, when non-empty, is the new item's own thread
	// key as the root of replies already stored. After the insert, in
	// the same transaction, every chunk containing another item of the
	// new item's (source, scope) whose thread key is RegroupThreadKey
	// is dissolved (see thread_keys.go); the replies themselves are not
	// touched. The new item's PendingChunk in Pending regroups them.
	RegroupThreadKey string
}

// ConnectorEdit is one raw-text change of a stored connector item.
type ConnectorEdit struct {
	ItemID int64
	// RawTextHash is the new hash. Required.
	RawTextHash string
	// Posters are poster IDs created if absent (mentions).
	Posters []string
	// Pending is the edit-propagate row; nil records the hash only
	// (the searchable text is already current).
	Pending *PendingWork
}

// LookupConnectorItem returns the item (source, externalID) with its
// connector data. ErrNotFound when no such item exists.
func (s *Store) LookupConnectorItem(ctx context.Context, source, externalID string) (ConnectorItem, error) {
	var (
		ci         ConnectorItem
		hash, name sql.NullString
	)
	err := s.db.QueryRowContext(ctx, `
		SELECT i.id, i.text, ci.raw_text_hash, ci.author_name
		FROM items i LEFT JOIN connector_items ci ON ci.item_id = i.id
		WHERE i.source = ? AND i.external_id = ?`,
		source, externalID,
	).Scan(&ci.ItemID, &ci.Text, &hash, &name)
	if errors.Is(err, sql.ErrNoRows) {
		return ConnectorItem{}, ErrNotFound
	}
	if err != nil {
		return ConnectorItem{}, fmt.Errorf("store.LookupConnectorItem: %w", err)
	}
	ci.RawTextHash = hash.String
	ci.AuthorName = name.String
	return ci, nil
}

// InsertConnectorItem inserts a new connector item in one transaction:
// the posters (author and mentions) if absent, the items row, its FTS
// row and pending rows (as InsertItem), its connector data, the
// author-name accrual, the conversation's fetched count + 1, the
// late-root re-key of the root it replies to when in.ThreadRoot is set,
// and the dissolve of its stored replies' chunks when
// in.RegroupThreadKey is set.
func (s *Store) InsertConnectorItem(ctx context.Context, in ConnectorItemInsert) (coretype.Item, error) {
	if in.RawTextHash == "" {
		return coretype.Item{}, fmt.Errorf("store.InsertConnectorItem: raw text hash is required")
	}
	at := in.ObservedAt
	if at.IsZero() {
		at = s.now()
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return coretype.Item{}, fmt.Errorf("store.InsertConnectorItem: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	for _, pid := range in.Posters {
		if _, err := ensurePosterTx(ctx, tx, pid); err != nil {
			return coretype.Item{}, fmt.Errorf("store.InsertConnectorItem: %w", err)
		}
	}
	it, err := s.insertItemTx(ctx, tx, in.Item, in.Pending...)
	if err != nil {
		return coretype.Item{}, fmt.Errorf("store.InsertConnectorItem: %w", err)
	}
	authorName := namenorm.Compare(in.AuthorName)
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO connector_items (item_id, raw_text_hash, author_name) VALUES (?, ?, ?)`,
		it.ID, in.RawTextHash, nullString(authorName),
	); err != nil {
		return coretype.Item{}, fmt.Errorf("store.InsertConnectorItem: connector data: %w", err)
	}
	if authorName != "" {
		if err := s.applyPosterObservationTx(ctx, tx, PosterObservation{
			PosterID: it.Author, Name: authorName, At: at,
		}); err != nil {
			return coretype.Item{}, fmt.Errorf("store.InsertConnectorItem: author name: %w", err)
		}
	}
	if err := adjustFetchedCountTx(ctx, tx, in.ConversationRef, 1); err != nil {
		return coretype.Item{}, fmt.Errorf("store.InsertConnectorItem: %w", err)
	}
	if in.ThreadRoot != nil {
		if _, err := s.rekeyThreadRootTx(ctx, tx, it.Source, *in.ThreadRoot); err != nil {
			return coretype.Item{}, fmt.Errorf("store.InsertConnectorItem: %w", err)
		}
	}
	if in.RegroupThreadKey != "" {
		if _, err := regroupThreadTx(ctx, tx, it.Source, it.Scope, in.RegroupThreadKey, it.ID); err != nil {
			return coretype.Item{}, fmt.Errorf("store.InsertConnectorItem: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return coretype.Item{}, fmt.Errorf("store.InsertConnectorItem: commit: %w", err)
	}
	return it, nil
}

// ApplyConnectorEdit records a raw-text change in one transaction: the
// posters if absent, the new hash, and the edit-propagate row when
// given. Because the hash and the enqueue commit together, a second
// re-delivery of the same text before propagation compares equal and
// enqueues nothing. ErrNotFound when the item no longer exists.
func (s *Store) ApplyConnectorEdit(ctx context.Context, e ConnectorEdit) error {
	if e.RawTextHash == "" {
		return fmt.Errorf("store.ApplyConnectorEdit: raw text hash is required")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store.ApplyConnectorEdit: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var one int
	if err := tx.QueryRowContext(ctx, `SELECT 1 FROM items WHERE id = ?`, e.ItemID).Scan(&one); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		return fmt.Errorf("store.ApplyConnectorEdit: probe item: %w", err)
	}
	for _, pid := range e.Posters {
		if _, err := ensurePosterTx(ctx, tx, pid); err != nil {
			return fmt.Errorf("store.ApplyConnectorEdit: %w", err)
		}
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO connector_items (item_id, raw_text_hash) VALUES (?, ?)
		ON CONFLICT(item_id) DO UPDATE SET raw_text_hash = excluded.raw_text_hash`,
		e.ItemID, e.RawTextHash,
	); err != nil {
		return fmt.Errorf("store.ApplyConnectorEdit: hash: %w", err)
	}
	if e.Pending != nil {
		if err := s.enqueuePendingTx(ctx, tx, *e.Pending); err != nil {
			return fmt.Errorf("store.ApplyConnectorEdit: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("store.ApplyConnectorEdit: commit: %w", err)
	}
	return nil
}

// ApplyConnectorDelete records a delete of a stored connector item in
// one transaction: the delete-propagate row and the conversation's
// fetched count - 1. A delete is counted once: when a delete-propagate
// row for the item already exists (in any status), nothing is written
// and enqueued is false. ErrNotFound when the item no longer exists.
func (s *Store) ApplyConnectorDelete(ctx context.Context, itemID int64, conversationRef string, pending PendingWork) (enqueued bool, err error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("store.ApplyConnectorDelete: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var one int
	if err := tx.QueryRowContext(ctx, `SELECT 1 FROM items WHERE id = ?`, itemID).Scan(&one); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, ErrNotFound
		}
		return false, fmt.Errorf("store.ApplyConnectorDelete: probe item: %w", err)
	}
	// Item IDs are never reused (AUTOINCREMENT), so a delete-propagate
	// row naming this item ID can only be this item's.
	err = tx.QueryRowContext(ctx, `
		SELECT 1 FROM pending_work
		WHERE kind = ? AND json_extract(payload_json, '$.item_id') = ?
		LIMIT 1`,
		string(coretype.PendingDeletePropagate), itemID,
	).Scan(&one)
	if err == nil {
		return false, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return false, fmt.Errorf("store.ApplyConnectorDelete: probe pending delete: %w", err)
	}
	if err := s.enqueuePendingTx(ctx, tx, pending); err != nil {
		return false, fmt.Errorf("store.ApplyConnectorDelete: %w", err)
	}
	if err := adjustFetchedCountTx(ctx, tx, conversationRef, -1); err != nil {
		return false, fmt.Errorf("store.ApplyConnectorDelete: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("store.ApplyConnectorDelete: commit: %w", err)
	}
	return true, nil
}

// GetConnectorItemData reads an item's connector data. ErrNotFound when
// the item has none (a legacy item, or a deleted one).
func (s *Store) GetConnectorItemData(ctx context.Context, itemID int64) (ConnectorItem, error) {
	var (
		ci   ConnectorItem
		name sql.NullString
	)
	err := s.db.QueryRowContext(ctx, `
		SELECT ci.item_id, i.text, ci.raw_text_hash, ci.author_name
		FROM connector_items ci JOIN items i ON i.id = ci.item_id
		WHERE ci.item_id = ?`, itemID,
	).Scan(&ci.ItemID, &ci.Text, &ci.RawTextHash, &name)
	if errors.Is(err, sql.ErrNoRows) {
		return ConnectorItem{}, ErrNotFound
	}
	if err != nil {
		return ConnectorItem{}, fmt.Errorf("store.GetConnectorItemData: %w", err)
	}
	ci.AuthorName = name.String
	return ci, nil
}
