package store

// Upgrade-side embedding writes (E15 t3.o7w.zn.r4.my). The upgrade
// engine (internal/upgrade) drives a batched re-embed pass under a
// NEW model while the DB's active model ID is still the OLD one; the
// canonical WriteEmbedding path refuses that write via ErrModelInactive
// by design (SR-1.4 active-model gate is the query-time guarantee).
// This file adds the narrow write path that lets the upgrade engine
// insert new-model vector rows alongside the old-model ones without
// weakening the SR-1.4 refusal for every other caller.
//
// # Discipline
//
//   - The write is gated: the target model_id MUST NOT equal the
//     currently-recorded active model_id. A caller passing the active
//     ID is a bug (that path belongs to WriteEmbedding), and gets
//     ErrUpgradeModelIsActive.
//
//   - The row_key format (kind:id:model_id) makes new-model rows sit
//     at DIFFERENT primary keys from any old-model rows for the same
//     (kind, id) entry — the two coexist without displacement, which
//     is the E15 upgrade coexistence guarantee (t3.o7w.zn.r4.je).
//
//   - Each batch is committed in ONE real-table transaction. The
//     underlying vec0 virtual-table INSERTs are NOT relied on for
//     transactional atomicity (D2 rules that out); durable progress
//     (Done += batchSize) is advanced only AFTER a successful batch
//     Commit. A crash mid-batch redoes the batch on resume — the
//     inserts are idempotent per (kind, id, model_id) because DELETE
//     + INSERT keyed by the full row_key rewrites the same one row
//     regardless of prior state.
//
//   - Only an entry that still holds the text its vector was embedded
//     from is written (b.kvg): an entry edited or deleted between the
//     upgrade's read of its text and the write is skipped. See
//     WriteUpgradeEmbeddings.
//
//   - Chunks and items travel through the same helper because their
//     row-side shape in the embeddings table is identical (source,
//     scope, kind partition keys + model_id metadata + vector body).

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"

	sqlitevec "github.com/asg017/sqlite-vec-go-bindings/ncruces"
)

// ErrUpgradeModelIsActive signals that WriteUpgradeEmbeddings was
// called with a modelID equal to the DB's currently-active model. The
// upgrade write path is exclusively for the INCOMING model during a
// pending upgrade — a same-model write is a caller-side bug (that
// belongs on WriteEmbedding, which enforces SR-1.4 structurally).
var ErrUpgradeModelIsActive = errors.New("store: upgrade write refused — modelID equals the active model")

// UpgradeEmbedding is one row destined for the embeddings vec0 table
// under the upgrade's target model. Shape mirrors Embedding but
// omits the ModelID field because the target model applies uniformly
// to every entry in a batch and is passed once to
// WriteUpgradeEmbeddings.
//
// Text is the text Vector was embedded from: the item's text, or the
// chunk's stored chunk_text (D3), as read before the embed. It is
// required: WriteUpgradeEmbeddings writes the entry only while its row
// still holds exactly this text, and skips it otherwise.
type UpgradeEmbedding struct {
	Kind   EmbeddingKind
	ID     int64
	Source string
	Scope  string
	Text   string
	Vector []float32
}

// upgradeEntryTextQuery reads, per kind, the text an upgrade vector is
// embedded from: an item's text, a chunk's stored chunk_text (D3). They
// are the columns internal/upgrade's enumerator and coverage check read
// the text from.
var upgradeEntryTextQuery = map[EmbeddingKind]string{
	EmbeddingKindItem:  `SELECT text FROM items WHERE id = ?`,
	EmbeddingKindChunk: `SELECT chunk_text FROM chunks WHERE id = ?`,
}

// WriteUpgradeEmbeddings inserts a batch of embedding rows tagged
// with modelID and returns how many entries it skipped because they no
// longer hold the text they were embedded from (see below). modelID
// MUST differ from the currently-recorded active model ID (SR-1.4
// preservation: no active-model row is ever written via this path —
// the flip transaction is the sole authority for switching the active
// ID).
//
// The batch is committed in ONE transaction. Any error rolls the
// whole batch back (and reports no skips) so the durable Done counter,
// which the caller advances only after a successful return, cannot get
// ahead of what landed on disk.
//
// # Only current entries are written (b.kvg)
//
// The upgrade reads an entry's text, embeds it, and only then calls
// this, so an edit (PropagateEdit) or a delete (PropagateDelete, or a
// chunk dissolved by either) can land in between. Inside the
// transaction each entry is written only if its row still exists and
// holds exactly e.Text; any other entry is skipped, its row_key left
// untouched. Without the check the write would restore a vector of the
// old text under a surviving ID, which the pre-flip coverage check
// takes as covered, or an orphan vector for a deleted entry under the
// model about to become active, which orphan cleanup never removes.
//
// Skipping leaves the entry as the edit or delete left it, which is
// also how it would be had the edit or delete landed just after this
// write: a deleted entry has no vector and needs none; an edited item
// has no vector under any model and a re-embed enqueued, and its
// dissolved chunks are gone. Store transactions begin IMMEDIATE, so the
// check and the write are serialized against those propagations: one
// either committed before the check reads the row, or commits after
// this write and deletes its vector itself.
//
// The text is read into Go and compared there, as the upgrade read the
// text it embedded, so the comparison does not depend on the column's
// collation or storage class.
//
// # Idempotence
//
// Each row is a DELETE + INSERT keyed by the FULL row_key
// (kind:id:model_id). A resumed batch after a crash produces the
// same rows byte-identically — no duplicates, no orphans — for the
// entries still current, and skips the rest. Old-model rows sitting at
// different row_keys are UNTOUCHED (t3.o7w.zn.r4.my acceptance
// criterion).
func (s *Store) WriteUpgradeEmbeddings(ctx context.Context, modelID string, entries []UpgradeEmbedding) (skipped int, err error) {
	if s == nil || s.db == nil {
		return 0, fmt.Errorf("store.WriteUpgradeEmbeddings: nil store")
	}
	if modelID == "" {
		return 0, fmt.Errorf("store.WriteUpgradeEmbeddings: empty modelID")
	}
	if len(entries) == 0 {
		return 0, nil
	}
	// Fast-fail vector-shape validation before opening the tx so a
	// malformed batch never touches the write lock.
	for i, e := range entries {
		if e.Kind != EmbeddingKindItem && e.Kind != EmbeddingKindChunk {
			return 0, fmt.Errorf("store.WriteUpgradeEmbeddings: entry %d invalid kind %q", i, e.Kind)
		}
		if e.ID <= 0 {
			return 0, fmt.Errorf("store.WriteUpgradeEmbeddings: entry %d non-positive id %d", i, e.ID)
		}
		if e.Source == "" {
			return 0, fmt.Errorf("store.WriteUpgradeEmbeddings: entry %d empty source", i)
		}
		if len(e.Vector) != EmbeddingDim {
			return 0, fmt.Errorf("store.WriteUpgradeEmbeddings: entry %d vector has %d dims, want %d",
				i, len(e.Vector), EmbeddingDim)
		}
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("store.WriteUpgradeEmbeddings: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// Active-model guardrail. Read inside the tx so a concurrent
	// active-model write (e.g. the flip transaction landing at the
	// same moment) cannot race between guard and INSERT.
	var activeNS sql.NullString
	if err := tx.QueryRowContext(ctx,
		`SELECT value FROM service_metadata WHERE key = ?`, activeModelKey,
	).Scan(&activeNS); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, ErrActiveModelUnset
		}
		return 0, fmt.Errorf("store.WriteUpgradeEmbeddings: read active model: %w", err)
	}
	if !activeNS.Valid || activeNS.String == "" {
		return 0, ErrActiveModelUnset
	}
	if activeNS.String == modelID {
		return 0, ErrUpgradeModelIsActive
	}

	for i, e := range entries {
		var current string
		switch err := tx.QueryRowContext(ctx, upgradeEntryTextQuery[e.Kind], e.ID).Scan(&current); {
		case errors.Is(err, sql.ErrNoRows):
			skipped++ // deleted since its text was read
			continue
		case err != nil:
			return 0, fmt.Errorf("store.WriteUpgradeEmbeddings: entry %d read %s %d text: %w", i, e.Kind, e.ID, err)
		case current != e.Text:
			skipped++ // edited since its text was read
			continue
		}
		blob, err := sqlitevec.SerializeFloat32(e.Vector)
		if err != nil {
			return 0, fmt.Errorf("store.WriteUpgradeEmbeddings: entry %d serialize: %w", i, err)
		}
		rowKey := embeddingRowKey(e.Kind, e.ID, modelID)
		if _, err := tx.ExecContext(ctx,
			`DELETE FROM embeddings WHERE row_key = ?`, rowKey,
		); err != nil {
			return 0, fmt.Errorf("store.WriteUpgradeEmbeddings: entry %d delete prior: %w", i, err)
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO embeddings(row_key, source, scope, kind, model_id, embedding)
			VALUES(?, ?, ?, ?, ?, ?)`,
			rowKey, e.Source, e.Scope, string(e.Kind), modelID, blob,
		); err != nil {
			return 0, fmt.Errorf("store.WriteUpgradeEmbeddings: entry %d insert: %w", i, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("store.WriteUpgradeEmbeddings: commit: %w", err)
	}
	return skipped, nil
}

// EmbeddingIDsByModel returns the IDs of the items and of the chunks
// that have a vector under modelID, each in ascending order. The
// upgrade engine's pre-flip coverage check (b.7qq) compares them with
// the entries in the re-embed pass, to find any that would be left
// with no vector once the flip's deferred deletion removes the old
// model's.
//
// # Cost
//
// One pass over vec0's row-key shadow table, embeddings_rowids: a plain
// SQLite table holding exactly the live row_keys, the same table
// KNNSearch's candidate filter reads (b.xtx; the dependency is pinned
// by TestVec0RowidsShadowTableMirrorsRowKeys). Not the embeddings table
// itself: vec0 answers a query on it with a full scan whatever the
// WHERE clause, and resolves each column of each row with lookups of
// its own (for a partition column such as kind, a statement prepared
// and finalized per row).
//
// The kind, ID and model come from decoding each row_key
// (kind:id:model_id) through parseEmbeddingRowKey, the one decoding
// site. The SQL suffix test only narrows the keys read into Go; the
// decoded model_id decides, so a model ID that merely ends in
// ":"+modelID is not mistaken for it. A row_key that passes the suffix
// test but does not decode is an error. Memory is one int64 per
// returned vector.
func (s *Store) EmbeddingIDsByModel(ctx context.Context, modelID string) (items, chunks []int64, err error) {
	if s == nil || s.db == nil {
		return nil, nil, fmt.Errorf("store.EmbeddingIDsByModel: nil store")
	}
	if modelID == "" {
		return nil, nil, fmt.Errorf("store.EmbeddingIDsByModel: empty modelID")
	}
	suffix := ":" + modelID
	rows, err := s.db.QueryContext(ctx,
		`SELECT r.id FROM embeddings_rowids AS r WHERE substr(r.id, -length(?)) = ?`, suffix, suffix)
	if err != nil {
		return nil, nil, fmt.Errorf("store.EmbeddingIDsByModel: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var rk string
		if err := rows.Scan(&rk); err != nil {
			return nil, nil, fmt.Errorf("store.EmbeddingIDsByModel: scan: %w", err)
		}
		kind, id, mid, err := parseEmbeddingRowKey(rk)
		if err != nil {
			return nil, nil, fmt.Errorf("store.EmbeddingIDsByModel: %w", err)
		}
		if mid != modelID {
			continue
		}
		// parseEmbeddingRowKey accepts only the two kinds.
		if kind == EmbeddingKindItem {
			items = append(items, id)
		} else {
			chunks = append(chunks, id)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("store.EmbeddingIDsByModel: rows: %w", err)
	}
	slices.Sort(items)
	slices.Sort(chunks)
	return items, chunks, nil
}

// DeleteEmbeddingsByModel removes every embedding row tagged with the
// given modelID. Used by:
//
//   - the E15 flip's deferred old-vector deletion pass
//     (t3.o7w.zn.r4.3p) — modelID is the SUPERSEDED model,
//   - the startup orphan cleanup — modelID is anything != active.
//
// Idempotent: repeat calls after all matching rows are gone are a
// no-op. Callers may safely re-run on restart without a prior
// existence check.
//
// The DELETE filters on the model_id metadata column, which vec0
// supports as an equality predicate. SQLite falls back to a full
// vec0 scan if the vec0 module cannot push the filter down — that
// is acceptable for cold-path deletion.
func (s *Store) DeleteEmbeddingsByModel(ctx context.Context, modelID string) error {
	if s == nil || s.db == nil {
		return fmt.Errorf("store.DeleteEmbeddingsByModel: nil store")
	}
	if modelID == "" {
		return fmt.Errorf("store.DeleteEmbeddingsByModel: empty modelID")
	}
	if _, err := s.db.ExecContext(ctx,
		`DELETE FROM embeddings WHERE model_id = ?`, modelID,
	); err != nil {
		return fmt.Errorf("store.DeleteEmbeddingsByModel: %w", err)
	}
	return nil
}

// DistinctEmbeddingModelIDs returns every distinct model_id currently
// present in the embeddings vec0 table. Used by the startup orphan
// cleanup to find rows tagged with anything != active without having
// to know the historical model IDs in advance.
//
// Returns a nil slice on an empty table. NULL model_id values (from
// a hypothetical malformed insert) are skipped so the caller receives
// only well-formed identifiers.
func (s *Store) DistinctEmbeddingModelIDs(ctx context.Context) ([]string, error) {
	if s == nil || s.db == nil {
		return nil, fmt.Errorf("store.DistinctEmbeddingModelIDs: nil store")
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT DISTINCT model_id FROM embeddings`)
	if err != nil {
		return nil, fmt.Errorf("store.DistinctEmbeddingModelIDs: %w", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id sql.NullString
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("store.DistinctEmbeddingModelIDs: scan: %w", err)
		}
		if id.Valid && id.String != "" {
			out = append(out, id.String)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store.DistinctEmbeddingModelIDs: rows: %w", err)
	}
	return out, nil
}
