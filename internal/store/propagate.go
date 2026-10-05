package store

// Edit / delete propagation write primitives (SR-2.3, SR-1.5). This
// file is consumed exclusively by internal/propagate — the queue-driven
// edit/delete handler package. Nothing in the query path (internal/core
// query files, internal/mcp, cmd/recall) reaches these methods; SR-9
// keeps the propagation seam isolated to background work.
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
//        - DELETE EVERY chunk-kind embedding row for this chunk id
//          (row_key='chunk:<id>:<model_id>' — the E15 encoding threads
//          model_id through the primary key, so a chunk may hold
//          coexisting rows under multiple model_ids during an upgrade
//          window; the dissolve must remove all of them via
//          deleteAllEmbeddingRowsForEntry so no orphan vector survives
//          the canonical row's disappearance)
//        - DELETE the chunks row
//      Chunks are dissolved wholesale — an edit invalidates every
//      chunk containing the item, and no prior version is retained.
//   4. DELETE EVERY item-kind embedding row for this item id
//      (row_key='item:<id>:<model_id>' — see step 3 for the multi-
//      model rationale). Between commit and re-embed the item scores
//      in no semantic query because absent embedding rows do not
//      score by construction (SR-1.4 KNN filters row_key + kind +
//      model_id).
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
	if _, err := dissolveChunksContainingItemTx(ctx, tx, e.ItemID, "store.PropagateEdit"); err != nil {
		return err
	}

	// 4) Delete the item's own vector across every model. Idempotent —
	// a missing row is not an error (mirrors DeleteEmbedding).
	if err := deleteAllEmbeddingRowsForEntry(ctx, tx, EmbeddingKindItem, e.ItemID); err != nil {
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
	if err := s.enqueuePendingTx(ctx, tx, PendingWork{
		Kind:        coretype.PendingEmbed,
		PayloadJSON: string(payload),
		EnqueuedAt:  enqueuedAt,
	}); err != nil {
		return fmt.Errorf("store.PropagateEdit: enqueue re-embed: %w", err)
	}
	if err := s.enqueuePendingTx(ctx, tx, PendingWork{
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

// DeletePropagation is the input to PropagateDelete. ItemID is the
// canonical id of the item to remove. The (source, external_id) of a
// surviving constituent is resolved inside the tx so it can key a
// single re-chunk trigger; no caller-supplied natural key is required.
type DeletePropagation struct {
	ItemID int64

	// EnqueuedAt stamps the re-chunk pending_work row (if enqueued).
	// Zero means "use now". Matches PropagateEdit's convention.
	EnqueuedAt time.Time
}

// PropagateDelete executes the full delete propagation transaction:
//
//  1. Find every chunk containing the item, collect its constituent
//     IDs; the union of those IDs minus the deleted item is the
//     "survivor" set (constituents whose containing chunk was
//     dissolved by this delete).
//  2. Delete the item's FTS row (rowid = item.id). search_fts is a
//     regular FTS5 table — a plain DELETE drops the item's tokenised
//     text from the shadow tables (SR-1.5, no prior version surviving).
//  3. For every containing chunk: delete its FTS row (rowid = -cid),
//     EVERY chunk-kind embedding row for the chunk id (row_key
//     encoding is 'chunk:<id>:<model_id>' post-E15 so a chunk may
//     hold rows under multiple model_ids during an upgrade window),
//     and the chunk row itself.
//  4. Delete EVERY item-kind embedding row for this item id
//     (row_key='item:<id>:<model_id>'; see step 3 for the multi-
//     model rationale).
//  5. Delete every annotation for the item. The FK carries
//     ON DELETE CASCADE, but the explicit DELETE keeps the write
//     ordering deterministic (and independent of PRAGMA foreign_keys).
//     The item's connector data (connector_items) is deleted the same
//     way.
//  6. Delete the item row itself. items.id is AUTOINCREMENT so
//     sqlite_sequence guarantees the id is never reused — no
//     application-level retirement table is needed (PM decision:
//     allocator-internal only, not queryable).
//  7. If any surviving constituent exists, enqueue ONE PendingChunk
//     keyed by a survivor's (source, external_id). The chunker
//     re-derives the source+scope neighborhood. Zero survivors ⇒
//     no re-chunk work enqueued (nothing to re-form).
//
// Returns ErrNotFound if ItemID does not resolve — the caller (the
// delete worker) treats that as a complete-no-op.
func (s *Store) PropagateDelete(ctx context.Context, d DeletePropagation) error {
	if d.ItemID <= 0 {
		return fmt.Errorf("store.PropagateDelete: non-positive item id %d", d.ItemID)
	}
	enqueuedAt := d.EnqueuedAt
	if enqueuedAt.IsZero() {
		enqueuedAt = s.now()
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store.PropagateDelete: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// Resolve existence inside the tx (matches PropagateEdit's shape;
	// the worker's pre-flight lookup is advisory, not authoritative).
	var probe int
	if err := tx.QueryRowContext(ctx,
		`SELECT 1 FROM items WHERE id = ?`, d.ItemID,
	).Scan(&probe); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		return fmt.Errorf("store.PropagateDelete: probe item: %w", err)
	}

	// 1) Collect containing chunks and their full constituent ID sets
	//    so we can compute the survivor set for step 7.
	chunkRows, err := chunksContainingItemTx(ctx, tx, d.ItemID)
	if err != nil {
		return err
	}
	survivorSet := make(map[int64]struct{})
	for _, cr := range chunkRows {
		for _, cid := range cr.constituents {
			if cid == d.ItemID {
				continue
			}
			survivorSet[cid] = struct{}{}
		}
	}

	// 2) Delete the item's FTS row. Shadow-table residue drops with
	//    the plain DELETE on this regular FTS5 table.
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM search_fts WHERE rowid = ?`, d.ItemID,
	); err != nil {
		return fmt.Errorf("store.PropagateDelete: delete item FTS: %w", err)
	}

	// 3) Dissolve every containing chunk.
	for _, cr := range chunkRows {
		cid := cr.id
		if _, err := tx.ExecContext(ctx,
			`DELETE FROM search_fts WHERE rowid = ?`, -cid,
		); err != nil {
			return fmt.Errorf("store.PropagateDelete: delete chunk FTS %d: %w", cid, err)
		}
		// Delete every model's row for this chunk (E15 coexistence).
		if err := deleteAllEmbeddingRowsForEntry(ctx, tx, EmbeddingKindChunk, cid); err != nil {
			return fmt.Errorf("store.PropagateDelete: delete chunk embedding %d: %w", cid, err)
		}
		if _, err := tx.ExecContext(ctx,
			`DELETE FROM chunks WHERE id = ?`, cid,
		); err != nil {
			return fmt.Errorf("store.PropagateDelete: delete chunk row %d: %w", cid, err)
		}
	}

	// 4) Delete the item-kind embedding rows across every model
	//    (E15 upgrade coexistence). Idempotent — a missing row is
	//    not an error.
	if err := deleteAllEmbeddingRowsForEntry(ctx, tx, EmbeddingKindItem, d.ItemID); err != nil {
		return fmt.Errorf("store.PropagateDelete: delete item embedding: %w", err)
	}

	// 5) Delete every annotation for the item. ON DELETE CASCADE would
	//    also handle this, but doing it explicitly makes the write
	//    order deterministic and independent of foreign_keys PRAGMA.
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM annotations WHERE item_id = ?`, d.ItemID,
	); err != nil {
		return fmt.Errorf("store.PropagateDelete: delete annotations: %w", err)
	}

	// 5b) Delete the item's connector data (raw-text hash, author name
	//     at ingest). Same reasoning as step 5: the FK cascades, but the
	//     explicit DELETE keeps the order deterministic and independent
	//     of PRAGMA foreign_keys. No tombstone is kept, so a later
	//     re-delivery of the message is new (SR-4.2). Legacy items have
	//     no row; the DELETE is then a no-op.
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM connector_items WHERE item_id = ?`, d.ItemID,
	); err != nil {
		return fmt.Errorf("store.PropagateDelete: delete connector item data: %w", err)
	}

	// 6) Delete the item row. AUTOINCREMENT guarantees allocator-only
	//    non-reuse via sqlite_sequence — no retirement table is added.
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM items WHERE id = ?`, d.ItemID,
	); err != nil {
		return fmt.Errorf("store.PropagateDelete: delete item row: %w", err)
	}

	// 7) Enqueue re-chunk for the survivors' scope neighborhood.
	//    Zero survivors → no work enqueued. One PendingChunk trigger
	//    keyed by a survivor's (source, external_id) suffices — the
	//    chunker re-derives the batch via ListItemsChronological +
	//    ChunkCoveredItemIDs.
	if len(survivorSet) > 0 {
		var survivorID int64
		for sid := range survivorSet {
			survivorID = sid
			break
		}
		var (
			survSource, survExt string
		)
		if err := tx.QueryRowContext(ctx,
			`SELECT source, external_id FROM items WHERE id = ?`, survivorID,
		).Scan(&survSource, &survExt); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				// Survivor was itself concurrently deleted between
				// chunk-lookup and this SELECT (a separate delete-
				// propagate row will land its own re-chunk). Try the
				// next survivor; if all are gone, skip enqueue.
				survSource, survExt = "", ""
				for sid := range survivorSet {
					if sid == survivorID {
						continue
					}
					err2 := tx.QueryRowContext(ctx,
						`SELECT source, external_id FROM items WHERE id = ?`, sid,
					).Scan(&survSource, &survExt)
					if err2 == nil {
						break
					}
					if !errors.Is(err2, sql.ErrNoRows) {
						return fmt.Errorf("store.PropagateDelete: resolve survivor: %w", err2)
					}
					survSource, survExt = "", ""
				}
			} else {
				return fmt.Errorf("store.PropagateDelete: resolve survivor: %w", err)
			}
		}
		if survSource != "" && survExt != "" {
			payload, err := json.Marshal(struct {
				Source     string `json:"source"`
				ExternalID string `json:"external_id"`
			}{Source: survSource, ExternalID: survExt})
			if err != nil {
				return fmt.Errorf("store.PropagateDelete: marshal payload: %w", err)
			}
			if err := s.enqueuePendingTx(ctx, tx, PendingWork{
				Kind:        coretype.PendingChunk,
				PayloadJSON: string(payload),
				EnqueuedAt:  enqueuedAt,
			}); err != nil {
				return fmt.Errorf("store.PropagateDelete: enqueue re-chunk: %w", err)
			}
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("store.PropagateDelete: commit: %w", err)
	}
	return nil
}

// chunkRowConstituents is one containing-chunk record: its id plus
// its full constituent ID set (used to compute survivors).
type chunkRowConstituents struct {
	id           int64
	constituents []int64
}

// chunksContainingItemTx returns the id AND constituent_item_ids of
// every chunk row whose constituent set contains itemID. Used by
// PropagateDelete to compute the survivor set in one pass. Executed
// inside the caller's transaction so read/write are atomic against a
// concurrent chunker.
func chunksContainingItemTx(ctx context.Context, tx *sql.Tx, itemID int64) ([]chunkRowConstituents, error) {
	rows, err := tx.QueryContext(ctx, `
		SELECT c.id, c.constituent_item_ids FROM chunks c
		WHERE EXISTS (
		    SELECT 1 FROM json_each(c.constituent_item_ids) je
		    WHERE je.value = ?
		)`, itemID)
	if err != nil {
		return nil, fmt.Errorf("store.PropagateDelete: find containing chunks: %w", err)
	}
	defer rows.Close()
	var out []chunkRowConstituents
	for rows.Next() {
		var (
			id      int64
			consRaw string
		)
		if err := rows.Scan(&id, &consRaw); err != nil {
			return nil, fmt.Errorf("store.PropagateDelete: scan chunk: %w", err)
		}
		var cons []int64
		if err := json.Unmarshal([]byte(consRaw), &cons); err != nil {
			return nil, fmt.Errorf("store.PropagateDelete: decode constituents for chunk %d: %w", id, err)
		}
		out = append(out, chunkRowConstituents{id: id, constituents: cons})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store.PropagateDelete: iterate chunks: %w", err)
	}
	return out, nil
}

// dissolveChunksContainingItemTx dissolves every chunk whose
// constituent set contains itemID, inside the caller's transaction:
// for each such chunk it deletes the chunk's FTS row (rowid = -id),
// every chunk-kind embedding row for the chunk across every model, and
// the chunk row. It touches nothing of the item itself. op prefixes
// the error texts (the calling operation). Returns the dissolved chunk
// IDs. Shared by PropagateEdit (step 3), the late-root re-key and the
// regroup of a root stored after its replies (thread_keys.go).
func dissolveChunksContainingItemTx(ctx context.Context, tx *sql.Tx, itemID int64, op string) ([]int64, error) {
	chunkIDs, err := chunkIDsContainingItemTx(ctx, tx, itemID, op)
	if err != nil {
		return nil, err
	}
	for _, cid := range chunkIDs {
		if _, err := tx.ExecContext(ctx,
			`DELETE FROM search_fts WHERE rowid = ?`, -cid,
		); err != nil {
			return nil, fmt.Errorf("%s: delete chunk FTS %d: %w", op, cid, err)
		}
		// row_key now embeds model_id (E15 upgrade coexistence); a
		// chunk may have rows under multiple models during an upgrade
		// window, and dissolving the chunk must remove all of them so
		// no orphan vector survives the canonical row's disappearance.
		if err := deleteAllEmbeddingRowsForEntry(ctx, tx, EmbeddingKindChunk, cid); err != nil {
			return nil, fmt.Errorf("%s: delete chunk embedding %d: %w", op, cid, err)
		}
		if _, err := tx.ExecContext(ctx,
			`DELETE FROM chunks WHERE id = ?`, cid,
		); err != nil {
			return nil, fmt.Errorf("%s: delete chunk row %d: %w", op, cid, err)
		}
	}
	return chunkIDs, nil
}

// chunkIDsContainingItemTx returns the ids of every chunk row whose
// constituent_item_ids JSON array contains itemID. Uses json_each,
// which the store already relies on for ChunksForItems. Executed
// inside the caller's transaction so the read/write are one atomic
// step against a concurrent chunker. op prefixes the error texts.
func chunkIDsContainingItemTx(ctx context.Context, tx *sql.Tx, itemID int64, op string) ([]int64, error) {
	rows, err := tx.QueryContext(ctx, `
		SELECT c.id FROM chunks c
		WHERE EXISTS (
		    SELECT 1 FROM json_each(c.constituent_item_ids) je
		    WHERE je.value = ?
		)`, itemID)
	if err != nil {
		return nil, fmt.Errorf("%s: find containing chunks: %w", op, err)
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("%s: scan chunk id: %w", op, err)
		}
		out = append(out, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%s: iterate chunks: %w", op, err)
	}
	return out, nil
}
