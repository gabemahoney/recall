package store

// Edit / delete propagation write primitives (SR-2.3, SR-1.5). This
// file is consumed exclusively by internal/propagate — the queue-driven
// edit/delete handler package. Nothing in the query path (internal/core
// query files, internal/rest, internal/mcp, cmd/recall) reaches these
// methods; SR-9 keeps the propagation seam isolated to background work.
//
// The whole edit propagation is ONE write transaction:
//
//   1. UPDATE items SET text[, metadata_json] WHERE id=?
//   2. DELETE + INSERT the item's search_fts row (rowid=item.id,
//      kind='item', ref_id=item.id). SR-1.5 same-transaction FTS
//      propagation — a rolled-back edit leaves NO FTS residue because
//      there was never a separate commit for it. search_fts is a
//      regular FTS5 table (not contentless despite a stale comment in
//      001_initial.sql); its shadow tables drop the old text on
//      DELETE, so no prior version survives anywhere.
//   3. For every chunk whose constituent_item_ids JSON array contains
//      the edited item ID:
//        - DELETE the chunk's search_fts row at rowid = -chunk.id
//        - DELETE the chunk-kind embedding row (row_key='chunk:<id>')
//        - DELETE the chunks row
//      Chunks are dissolved wholesale — an edit invalidates every
//      chunk containing the item, and no prior version is retained.
//   4. DELETE the item-kind embedding row for this item (row_key=
//      'item:<id>'). Between commit and re-embed the item scores in
//      no semantic query because absent embedding rows do not score
//      by construction (SR-1.4 KNN filters row_key + kind + model_id).
//   5. Enqueue pending_work rows so the item is re-chunked and
//      re-embedded:
//        - PendingEmbed  {source, external_id}     — item re-embed
//        - PendingChunk  {source, external_id}     — source+scope
//          neighborhood re-chunk (the chunker re-derives the batch
//          and covers whatever items survived + the edited item)
//      Enqueue rides the same tx as the delete/update — the durability
//      requirement in jz (enqueue BEFORE ack) is upheld structurally:
//      commit succeeds only when the pending rows are on disk.
//
// Annotations are NOT touched — the annotations table is orthogonal
// to text/embedding/chunk state and E11's contract preserves them
// byte-identical across an edit.
//
// A partial failure (any error above) rolls the transaction back and
// the store is untouched — the caller re-drains the same pending row
// on the next attempt.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
)

// EditPropagation is the input to PropagateEdit. ItemID is the
// canonical id of the item to mutate; NewText is the replacement body;
// NewMetadataJSON is optional (nil = keep existing metadata).
type EditPropagation struct {
	ItemID          int64
	NewText         string
	NewMetadataJSON *string

	// EnqueuedAt stamps the re-chunk / re-embed pending_work rows.
	// Zero means "use now". Matches the EnqueuePending convention so
	// tests can inject a deterministic timestamp.
	EnqueuedAt time.Time
}

// PropagateEdit executes the full edit propagation transaction
// described in the file header. Returns ErrNotFound if ItemID does
// not resolve — the caller treats that as a complete-no-op (the item
// was deleted between enqueue and drain).
//
// The caller (internal/propagate) is expected to have already resolved
// the item via LookupItemByExternalID; PropagateEdit re-loads
// (source, external_id) inside the transaction so the pending_work
// payload it enqueues stays consistent under concurrent writers.
func (s *Store) PropagateEdit(ctx context.Context, e EditPropagation) error {
	if e.ItemID <= 0 {
		return fmt.Errorf("store.PropagateEdit: non-positive item id %d", e.ItemID)
	}
	enqueuedAt := e.EnqueuedAt
	if enqueuedAt.IsZero() {
		enqueuedAt = s.now()
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store.PropagateEdit: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// Resolve (source, external_id) inside the tx so the pending_work
	// payload matches the canonical row we just mutated.
	var (
		source, externalID string
	)
	if err := tx.QueryRowContext(ctx,
		`SELECT source, external_id FROM items WHERE id = ?`, e.ItemID,
	).Scan(&source, &externalID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		return fmt.Errorf("store.PropagateEdit: resolve item: %w", err)
	}

	// 1) UPDATE items.text (and metadata_json if the event carries it).
	if e.NewMetadataJSON != nil {
		md := *e.NewMetadataJSON
		if md == "" {
			md = "{}"
		}
		if _, err := tx.ExecContext(ctx,
			`UPDATE items SET text = ?, metadata_json = ? WHERE id = ?`,
			e.NewText, md, e.ItemID,
		); err != nil {
			return fmt.Errorf("store.PropagateEdit: update item: %w", err)
		}
	} else {
		if _, err := tx.ExecContext(ctx,
			`UPDATE items SET text = ? WHERE id = ?`,
			e.NewText, e.ItemID,
		); err != nil {
			return fmt.Errorf("store.PropagateEdit: update item: %w", err)
		}
	}

	// 2) Replace the item's FTS row. DELETE+INSERT (rather than UPDATE)
	// so shadow tables drop the prior tokenised text — the PRD forbids
	// any prior version surviving anywhere queryable, including FTS
	// auxiliary storage.
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM search_fts WHERE rowid = ?`, e.ItemID,
	); err != nil {
		return fmt.Errorf("store.PropagateEdit: delete item FTS: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO search_fts (rowid, text, kind, ref_id)
		VALUES (?, ?, ?, ?)`,
		e.ItemID, e.NewText, searchKindItem, e.ItemID,
	); err != nil {
		return fmt.Errorf("store.PropagateEdit: insert item FTS: %w", err)
	}

	// 3) Dissolve every chunk containing this item.
	chunkIDs, err := chunkIDsContainingItemTx(ctx, tx, e.ItemID)
	if err != nil {
		return err
	}
	for _, cid := range chunkIDs {
		if _, err := tx.ExecContext(ctx,
			`DELETE FROM search_fts WHERE rowid = ?`, -cid,
		); err != nil {
			return fmt.Errorf("store.PropagateEdit: delete chunk FTS %d: %w", cid, err)
		}
		if _, err := tx.ExecContext(ctx,
			`DELETE FROM embeddings WHERE row_key = ?`,
			embeddingRowKey(EmbeddingKindChunk, cid),
		); err != nil {
			return fmt.Errorf("store.PropagateEdit: delete chunk embedding %d: %w", cid, err)
		}
		if _, err := tx.ExecContext(ctx,
			`DELETE FROM chunks WHERE id = ?`, cid,
		); err != nil {
			return fmt.Errorf("store.PropagateEdit: delete chunk row %d: %w", cid, err)
		}
	}

	// 4) Delete the item's own vector. Idempotent — a missing row is
	// not an error (mirrors DeleteEmbedding's contract).
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM embeddings WHERE row_key = ?`,
		embeddingRowKey(EmbeddingKindItem, e.ItemID),
	); err != nil {
		return fmt.Errorf("store.PropagateEdit: delete item embedding: %w", err)
	}

	// 5) Enqueue re-embed + re-chunk for the affected scope neighborhood.
	// The chunker resolves the trigger item, re-derives the source+scope
	// batch, and applies ChunkCoveredItemIDs to avoid duplicate chunk
	// rows — so a single PendingChunk trigger with this item's identifier
	// suffices for the neighborhood re-chunk.
	payload, err := json.Marshal(struct {
		Source     string `json:"source"`
		ExternalID string `json:"external_id"`
	}{Source: source, ExternalID: externalID})
	if err != nil {
		return fmt.Errorf("store.PropagateEdit: marshal payload: %w", err)
	}
	if err := enqueuePendingTx(ctx, tx, PendingWork{
		Kind:        coretype.PendingEmbed,
		PayloadJSON: string(payload),
		EnqueuedAt:  enqueuedAt,
	}); err != nil {
		return fmt.Errorf("store.PropagateEdit: enqueue re-embed: %w", err)
	}
	if err := enqueuePendingTx(ctx, tx, PendingWork{
		Kind:        coretype.PendingChunk,
		PayloadJSON: string(payload),
		EnqueuedAt:  enqueuedAt,
	}); err != nil {
		return fmt.Errorf("store.PropagateEdit: enqueue re-chunk: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("store.PropagateEdit: commit: %w", err)
	}
	return nil
}

// chunkIDsContainingItemTx returns the ids of every chunk row whose
// constituent_item_ids JSON array contains itemID. Uses json_each,
// which the store already relies on for ChunksForItems. Executed
// inside the caller's transaction so the read/write are one atomic
// step against a concurrent chunker.
func chunkIDsContainingItemTx(ctx context.Context, tx *sql.Tx, itemID int64) ([]int64, error) {
	rows, err := tx.QueryContext(ctx, `
		SELECT c.id FROM chunks c
		WHERE EXISTS (
		    SELECT 1 FROM json_each(c.constituent_item_ids) je
		    WHERE je.value = ?
		)`, itemID)
	if err != nil {
		return nil, fmt.Errorf("store.PropagateEdit: find containing chunks: %w", err)
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("store.PropagateEdit: scan chunk id: %w", err)
		}
		out = append(out, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store.PropagateEdit: iterate chunks: %w", err)
	}
	return out, nil
}
