package store

// Chunk write and read primitives. This file
// owns the transactional entry point the tier-1 heuristic chunker
// uses to commit a confident chunk span. Three writes happen inside ONE
// transaction:
//
//   1. The chunks row (canonical derived record).
//   2. A search_fts row keyed at `rowid = -chunks.id`, `kind='chunk'`,
//      `ref_id=chunks.id`, so the chunk text is FTS-searchable in the
//      same index items live in (same-transaction propagation).
//   3. An embeddings vec0 row under EmbeddingKindChunk, stamped with
//      the DB's active model ID (model-ID discipline; a
//      concurrent operator clearing the active ID out from under this
//      writer surfaces ErrActiveModelUnset / ErrModelInactive and
//      rolls the whole write back). While a model upgrade is in
//      progress the whole write is refused (ErrUpgradeInProgress).
//
// Partial failure — a broken FTS insert, an embeddings insert against
// an inactive model, an FK / trigger violation — rolls the whole
// transaction back, so the store never carries a chunk row without its
// FTS entry and its embedding, and never carries a chunk embedding
// without its chunk row.
//
// A chunk is written only while every constituent item still exists
// and holds the text the chunk was built from and the metadata
// its grouping was decided on, and no thread of its (source, scope) has
// been regrouped since its items were read; otherwise the whole
// write is skipped, with no error. See WriteChunk.
//
// One-source / one-scope enforcement lives HERE, not in callers:
// WriteChunk selects the (source, scope) tuple for every constituent
// item and refuses to write if any constituent disagrees. That
// enforcement is a store-layer promise so a future non-chunker caller
// (a bulk import, a repair tool) cannot construct a mixed-source or
// mixed-scope chunk by accident.
//
// # Chunk FTS row encoding
//
// The 001 schema shares one search_fts table between items and chunks
// with `kind` as the discriminator. Items use `rowid = items.id`;
// chunks use `rowid = -chunks.id`. AUTOINCREMENT starts at 1 for both
// tables so items land in the positive-rowid half and chunks in the
// negative half without collision. `ref_id` stores the positive
// chunks.id for hydration by future chunk-side retrievers. This file
// is the single construction site for the negative-rowid encoding.
//
// # Query-path reads
//
// This file also holds the chunk reads the query path uses. Each one
// takes a ConversationRestriction (directly, or through
// ListFilter.Conversations for ListChunkIDs), so an invisible chunk is
// never ranked or hydrated; see docs/architecture/read-path-visibility.md
// §7. Nothing in this file reads pending_work.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	sqlitevec "github.com/asg017/sqlite-vec-go-bindings/ncruces"

	"github.com/gabemahoney/recall/internal/coretype"
)

// searchKindChunk is the value written to the FTS `kind` UNINDEXED
// column for chunk-text rows. Mirror of searchKindItem in items.go.
const searchKindChunk = "chunk"

// ErrChunkSourceMismatch is returned by WriteChunk when the caller-
// supplied Source disagrees with the source recorded on one or more
// constituent items. The chunker only ever operates on a single
// source+scope batch, so this being returned indicates a store or
// caller bug rather than routine data — surface it typed so tests and
// future callers can assert on it without string-matching.
var ErrChunkSourceMismatch = errors.New("store: chunk constituents span multiple sources")

// ErrChunkScopeMismatch is returned by WriteChunk when the caller-
// supplied Scope disagrees with the scope recorded on one or more
// constituent items. See ErrChunkSourceMismatch for rationale.
var ErrChunkScopeMismatch = errors.New("store: chunk constituents span multiple scopes")

// ErrChunkTooFewItems is returned by WriteChunk when the caller
// supplied fewer than two constituent items. A one-item span is a
// passthrough and must never become a chunk row —
// the 003_chunks migration also enforces this via a BEFORE INSERT
// trigger; this Go-side check makes the refusal grep-visible and
// avoids ever reaching the failing INSERT.
var ErrChunkTooFewItems = errors.New("store: chunk must reference at least two items")

// ChunkWrite is the input to WriteChunk. Every field is required
// except ChunkText (which may be empty only when the caller has an
// exotic use case — the tier-1 chunker always populates it). The
// caller supplies the derived text and the embedding vector; the
// store commits them atomically alongside the canonical chunk row.
type ChunkWrite struct {
	// Source and Scope are the shared partition of every constituent.
	// WriteChunk verifies this against items(source, scope) before
	// writing.
	Source string
	Scope  string

	// ConstituentItemIDs is the ordered constituent list. Order is
	// preserved verbatim in the JSON array persisted on chunks.
	// The tier-1 chunker feeds items in source+scope time order.
	ConstituentItemIDs []int64

	// ConstituentTexts holds, in the order of ConstituentItemIDs, each
	// constituent's text as read before the chunk was built: the texts
	// ChunkText was derived from and Vector embeds. It is required, one
	// per ID: WriteChunk writes the chunk only while every constituent
	// still holds exactly its text, and skips the write otherwise.
	ConstituentTexts []string

	// ConstituentMetadata holds, in the order of ConstituentItemIDs,
	// each constituent's metadata_json as read before the chunk was
	// built: what its thread grouping was decided on. It is required,
	// one per ID: WriteChunk writes the chunk only while every
	// constituent still holds exactly its metadata, and skips the
	// write otherwise. "" stands for "{}", as an insert stores it.
	ConstituentMetadata []string

	// ThreadGroupingGeneration is the (source, scope)'s thread grouping
	// generation (Store.ThreadGroupingGeneration) read before the
	// constituents were read; 0 for a (source, scope) whose threads were
	// never regrouped. WriteChunk writes the chunk only while it is still
	// the stored generation, and skips the write otherwise.
	ThreadGroupingGeneration int64

	// ChunkText is the derived aggregate — the tier-1 chunker joins
	// constituent text with newlines. WriteChunk treats it as an
	// opaque blob and writes it verbatim into chunks.chunk_text and
	// the FTS row's `text` column.
	ChunkText string

	// TSStart / TSEnd bracket the constituent timestamp range. The
	// caller supplies these to match the constituent items — WriteChunk
	// does not recompute from the items table (that would be a second
	// SELECT for a value the caller already has).
	TSStart time.Time
	TSEnd   time.Time

	// ModelID is the embedding model that produced Vector. Must equal
	// the DB's active embedding model ID; a mismatch is
	// converted into ErrModelInactive by the underlying embedding
	// write path and the whole chunk write rolls back.
	ModelID string

	// Vector is the chunk-text embedding under EmbeddingKindChunk.
	// Length must equal EmbeddingDim; a wrong-dimension vector is
	// rejected before any tx is opened.
	Vector []float32
}

// WriteChunk commits one chunk row + its FTS row + its vec0
// embedding row inside a single transaction, and reports whether it
// skipped the write because a constituent changed (see below). On any
// error the transaction rolls back and the store is untouched.
//
// The returned coretype.Chunk carries the assigned chunk ID plus the
// echoed input fields, so callers can log or forward the resulting
// canonical record without a re-read. It is the zero Chunk when the
// write is skipped or fails.
//
// See the file header for the invariants this function upholds
// (one-source/one-scope, min-two-items, model-ID gate, upgrade gate,
// negative-rowid FTS encoding, query isolation).
//
// # Only current constituents are chunked
//
// The chunk worker reads a conversation's items, builds a span's chunk
// text from their texts, embeds it, and only then calls this, so an
// edit (PropagateEdit) or a delete (PropagateDelete) of a constituent
// can land in between. Inside the transaction, after the upgrade and
// active-model checks, the chunk is written only if every constituent
// still exists and holds exactly its w.ConstituentTexts entry
// (verifyChunkConstituents); otherwise nothing is written and skipped
// is true, with no error. Without the check an edit would leave a chunk
// of the old text, with a vector of it, that the edit's own re-chunk
// then takes as covering the edited item, so it would never be
// replaced; and the store cannot tell a constituent deleted since the
// read from one that never existed, so either is skipped.
//
// Store transactions begin IMMEDIATE, so the check and the write are
// serialized against those propagations: each one either committed
// before the check read the items, or commits after this write and
// dissolves the chunk itself. Skipping leaves the conversation as the
// edit or delete left it. The caller decides what to do about the span's
// other items, which stay uncovered.
//
// # Only current thread groupings are chunked
//
// The two thread regroupings of an item insert (thread_keys.go) can also
// land between the worker's read and this write, and they dissolve only
// chunks already written. So the chunk is also skipped when a
// constituent no longer holds exactly its
// w.ConstituentMetadata entry (a late root re-keyed since the read, or a
// metadata edit), or when the (source, scope)'s thread grouping
// generation is no longer w.ThreadGroupingGeneration (a root stored
// after its replies since the read; the replies themselves are
// unchanged). Both are read in the same transaction, after the text
// check, so the same serialization holds. See "A chunk in flight" in
// thread_keys.go.
//
// The upgrade and active-model checks come first, so a write they
// refuse returns their error whatever the constituents hold: the caller
// retries it, and reads the items again then.
// A current span in a running purge's unfinished set returns
// ErrConversationPurging before any row is written. The check shares this
// transaction, so a chunk-only purge batch cannot be undone by a worker
// rebuilding its surviving items. No eventual embedding success is needed
// for those batches to finish removing chunks and reach the items.
func (s *Store) WriteChunk(ctx context.Context, w ChunkWrite) (ch coretype.Chunk, skipped bool, err error) {
	// Fast-path validations — argument shape before opening a tx so a
	// malformed call never touches the write lock.
	if w.Source == "" {
		return coretype.Chunk{}, false, fmt.Errorf("store.WriteChunk: empty source")
	}
	if len(w.ConstituentItemIDs) < 2 {
		return coretype.Chunk{}, false, fmt.Errorf("store.WriteChunk: %w (got %d)",
			ErrChunkTooFewItems, len(w.ConstituentItemIDs))
	}
	if len(w.ConstituentTexts) != len(w.ConstituentItemIDs) {
		return coretype.Chunk{}, false, fmt.Errorf("store.WriteChunk: %d constituent texts for %d constituent items, want one each",
			len(w.ConstituentTexts), len(w.ConstituentItemIDs))
	}
	if len(w.ConstituentMetadata) != len(w.ConstituentItemIDs) {
		return coretype.Chunk{}, false, fmt.Errorf("store.WriteChunk: %d constituent metadata values for %d constituent items, want one each",
			len(w.ConstituentMetadata), len(w.ConstituentItemIDs))
	}
	if w.ChunkText == "" {
		return coretype.Chunk{}, false, fmt.Errorf("store.WriteChunk: empty chunk text")
	}
	if w.ModelID == "" {
		return coretype.Chunk{}, false, fmt.Errorf("store.WriteChunk: empty model ID")
	}
	if len(w.Vector) != EmbeddingDim {
		return coretype.Chunk{}, false, fmt.Errorf("store.WriteChunk: vector has %d dims, want %d",
			len(w.Vector), EmbeddingDim)
	}
	if w.TSEnd.Before(w.TSStart) {
		return coretype.Chunk{}, false, fmt.Errorf("store.WriteChunk: ts_end %s before ts_start %s",
			w.TSEnd, w.TSStart)
	}

	// Serialize the constituent ID list as a JSON array. The chunks
	// schema persists this as opaque text; the 003 trigger uses
	// json_array_length on the exact bytes we write here.
	constituentJSON, err := json.Marshal(w.ConstituentItemIDs)
	if err != nil {
		return coretype.Chunk{}, false, fmt.Errorf("store.WriteChunk: marshal constituent ids: %w", err)
	}

	// Serialize the embedding vector once, up front — a malformed
	// vector fails before the tx open.
	blob, err := sqlitevec.SerializeFloat32(w.Vector)
	if err != nil {
		return coretype.Chunk{}, false, fmt.Errorf("store.WriteChunk: serialize vector: %w", err)
	}

	// _txlock=immediate on the store DSN means BeginTx acquires the
	// write lock up front — the model-ID, upgrade and constituent
	// probes below share the write's serialization envelope, so a
	// concurrent SetActiveModelID or item mutation cannot slip
	// between guard and INSERT.
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return coretype.Chunk{}, false, fmt.Errorf("store.WriteChunk: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// Model-ID gate (mirrors WriteEmbedding). Read the active model ID
	// inside this transaction so it cannot be raced.
	var activeNS sql.NullString
	if err := tx.QueryRowContext(ctx,
		`SELECT value FROM service_metadata WHERE key = ?`, activeModelKey,
	).Scan(&activeNS); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return coretype.Chunk{}, false, ErrActiveModelUnset
		}
		return coretype.Chunk{}, false, fmt.Errorf("store.WriteChunk: read active model: %w", err)
	}
	if !activeNS.Valid || activeNS.String == "" {
		return coretype.Chunk{}, false, ErrActiveModelUnset
	}
	// Upgrade gate, in the same transaction: no chunk is created
	// while an upgrade is in progress, since it would lie past the
	// re-embed's snapshot and its old-model vector would be deleted
	// after the flip (see ErrUpgradeInProgress).
	if err := refuseDuringUpgrade(ctx, tx, "store.WriteChunk"); err != nil {
		return coretype.Chunk{}, false, err
	}
	if activeNS.String != w.ModelID {
		return coretype.Chunk{}, false, ErrModelInactive
	}

	// One-source / one-scope enforcement (see file header), and the
	// text and metadata checks (see above). Pull every
	// referenced item's (source, scope, text, metadata): refuse if any
	// source or scope disagrees with the caller-supplied values, and skip
	// the write if any constituent is gone or holds another text or
	// metadata. NULL scope on the items row is treated as "" so an
	// unscoped item matches an empty w.Scope exactly.
	current, err := verifyChunkConstituents(ctx, tx, w)
	if err != nil {
		return coretype.Chunk{}, false, err
	}
	if !current {
		return coretype.Chunk{}, true, nil // a constituent was deleted, edited or re-keyed since it was read
	}
	purging, err := conversationPurgeRunningOn(ctx, tx, w.Source, w.Scope)
	if err != nil {
		return coretype.Chunk{}, false, err
	}
	if purging {
		return coretype.Chunk{}, false, ErrConversationPurging
	}
	// The regroup check (see above).
	gen, err := threadGroupingGenerationOn(ctx, tx, w.Source, w.Scope)
	if err != nil {
		return coretype.Chunk{}, false, fmt.Errorf("store.WriteChunk: %w", err)
	}
	if gen != w.ThreadGroupingGeneration {
		return coretype.Chunk{}, true, nil // a thread of the (source, scope) was regrouped since its items were read
	}

	// 1) canonical chunks row.
	res, err := tx.ExecContext(ctx, `
		INSERT INTO chunks (constituent_item_ids, source, scope, chunk_text, ts_start, ts_end)
		VALUES (?, ?, ?, ?, ?, ?)`,
		string(constituentJSON), w.Source, nullString(w.Scope),
		w.ChunkText, w.TSStart.Unix(), w.TSEnd.Unix(),
	)
	if err != nil {
		return coretype.Chunk{}, false, fmt.Errorf("store.WriteChunk: insert chunk row: %w", err)
	}
	chunkID, err := res.LastInsertId()
	if err != nil {
		return coretype.Chunk{}, false, fmt.Errorf("store.WriteChunk: last insert id: %w", err)
	}

	// 2) FTS row — rowid = -chunkID so it never collides with an item
	// row that happens to share a positive id. See file header.
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO search_fts (rowid, text, kind, ref_id)
		VALUES (?, ?, ?, ?)`,
		-chunkID, w.ChunkText, searchKindChunk, chunkID,
	); err != nil {
		return coretype.Chunk{}, false, fmt.Errorf("store.WriteChunk: insert FTS: %w", err)
	}

	// 3) Embedding row — DELETE-then-INSERT to mirror WriteEmbedding's
	// replace-not-duplicate contract (vec0 partition-key columns are
	// immutable in UPDATE, so DELETE+INSERT is the only correct way to
	// handle a same-key rewrite). A fresh chunk never has a prior row,
	// but honouring the contract keeps the chunk write behave-identically
	// to the item write on repeat.
	// row_key now includes model_id (upgrade coexistence). The
	// DELETE + INSERT below therefore only touches THIS chunk's row
	// under THIS model — an older-model chunk row (if one existed
	// mid-upgrade) lives at a different row_key.
	rowKey := embeddingRowKey(EmbeddingKindChunk, chunkID, w.ModelID)
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM embeddings WHERE row_key = ?`, rowKey,
	); err != nil {
		return coretype.Chunk{}, false, fmt.Errorf("store.WriteChunk: delete prior embedding: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO embeddings(row_key, source, scope, kind, model_id, embedding)
		VALUES(?, ?, ?, ?, ?, ?)`,
		rowKey, w.Source, w.Scope, string(EmbeddingKindChunk), w.ModelID, blob,
	); err != nil {
		return coretype.Chunk{}, false, fmt.Errorf("store.WriteChunk: insert embedding: %w", err)
	}

	// 4) Summary enqueue — inside the SAME transaction so a chunk row
	// and its follow-up work item share one atomic step (see
	// coretype.PendingSummary). Covers both initial creation and the
	// WriteChunk replace/rebuild path because every successful commit
	// of this function reaches here. Payload carries the assigned
	// chunk ID as JSON so the summariser worker resolves the target
	// directly at drain time (no external_id round-trip needed —
	// unlike pending_chunk, the summary job is chunk-native).
	summaryPayload, err := json.Marshal(map[string]int64{"chunk_id": chunkID})
	if err != nil {
		return coretype.Chunk{}, false, fmt.Errorf("store.WriteChunk: marshal summary payload: %w", err)
	}
	if err := s.enqueuePendingTx(ctx, tx, PendingWork{
		Kind:        coretype.PendingSummary,
		PayloadJSON: string(summaryPayload),
	}); err != nil {
		return coretype.Chunk{}, false, fmt.Errorf("store.WriteChunk: enqueue summary: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return coretype.Chunk{}, false, fmt.Errorf("store.WriteChunk: commit: %w", err)
	}

	// Copy inputs into the returned canonical record. TSStart/TSEnd
	// are UTC-normalised to match the store's read-time convention
	// (see scanItem in items.go).
	return coretype.Chunk{
		ID:                 chunkID,
		Source:             w.Source,
		Scope:              w.Scope,
		ConstituentItemIDs: append([]int64(nil), w.ConstituentItemIDs...),
		ChunkText:          w.ChunkText,
		TSStart:            w.TSStart.UTC(),
		TSEnd:              w.TSEnd.UTC(),
	}, false, nil
}

// ListItemsChronological returns every item in the given source+scope
// ordered by (timestamp ASC, id ASC) so the chunker walks arrivals
// oldest-first. Unlike ListItems (browse — newest-first), the
// chronological order is the natural traversal for boundary heuristics
// working on adjacent pairs.
//
// scope is matched exactly; passing "" selects items whose scope IS
// NULL (which is how items.go writes an empty scope). This mirrors
// LookupItemByExternalID's convention.
//
// Annotations are not populated — the chunker only needs the item's
// core fields (id, timestamp, author, metadata_json).
func (s *Store) ListItemsChronological(ctx context.Context, source, scope string) ([]coretype.Item, error) {
	if source == "" {
		return nil, fmt.Errorf("store.ListItemsChronological: empty source")
	}
	var (
		rows *sql.Rows
		err  error
	)
	if scope == "" {
		rows, err = s.db.QueryContext(ctx, `
			SELECT id, source, external_id, scope, timestamp, author, source_ref, text, metadata_json
			FROM items
			WHERE source = ? AND scope IS NULL
			ORDER BY timestamp ASC, id ASC`, source)
	} else {
		rows, err = s.db.QueryContext(ctx, `
			SELECT id, source, external_id, scope, timestamp, author, source_ref, text, metadata_json
			FROM items
			WHERE source = ? AND scope = ?
			ORDER BY timestamp ASC, id ASC`, source, scope)
	}
	if err != nil {
		return nil, fmt.Errorf("store.ListItemsChronological: query: %w", err)
	}
	defer rows.Close()

	items := make([]coretype.Item, 0)
	for rows.Next() {
		it, err := scanItem(rows)
		if err != nil {
			return nil, fmt.Errorf("store.ListItemsChronological: scan: %w", err)
		}
		items = append(items, it)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store.ListItemsChronological: rows: %w", err)
	}
	return items, nil
}

// ChunkCoveredItemIDs returns the union of constituent_item_ids across
// every existing chunk row in the given source+scope. The chunker uses
// this to skip items already grouped by a prior chunker run so
// re-drains are idempotent: an item that is already covered is never
// re-chunked. Empty result on no chunks is a normal outcome.
//
// The constituent list is stored as a JSON array on chunks; parsing
// it Go-side rather than via a json_each subquery keeps the store's
// dependency on SQLite JSON1 confined to the 003 trigger.
func (s *Store) ChunkCoveredItemIDs(ctx context.Context, source, scope string) (map[int64]struct{}, error) {
	if source == "" {
		return nil, fmt.Errorf("store.ChunkCoveredItemIDs: empty source")
	}
	var (
		rows *sql.Rows
		err  error
	)
	if scope == "" {
		rows, err = s.db.QueryContext(ctx,
			`SELECT constituent_item_ids FROM chunks WHERE source = ? AND scope IS NULL`,
			source)
	} else {
		rows, err = s.db.QueryContext(ctx,
			`SELECT constituent_item_ids FROM chunks WHERE source = ? AND scope = ?`,
			source, scope)
	}
	if err != nil {
		return nil, fmt.Errorf("store.ChunkCoveredItemIDs: query: %w", err)
	}
	defer rows.Close()

	covered := make(map[int64]struct{})
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return nil, fmt.Errorf("store.ChunkCoveredItemIDs: scan: %w", err)
		}
		var ids []int64
		if err := json.Unmarshal([]byte(raw), &ids); err != nil {
			return nil, fmt.Errorf("store.ChunkCoveredItemIDs: malformed constituent_item_ids: %w", err)
		}
		for _, id := range ids {
			covered[id] = struct{}{}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store.ChunkCoveredItemIDs: rows: %w", err)
	}
	return covered, nil
}

// ChunksForItems maps each of the given item IDs to its containing
// chunk row (if any). The returned map is keyed by item ID; items that
// do not belong to any chunk are absent from the map (never `nil`
// entries — probe with `_, ok := m[id]`).
//
// # Why this shape
//
// The envelope-construction stage (internal/core/chunkify.go) needs a
// per-item chunk pointer for each ranked hit. Each ranking/snapshot
// attempt makes one batched chunk lookup, scanning chunk rows for
// constituent membership; item hydration then reads by ID. The snapshot
// path keeps lookup, hydration and optional annotations in one read
// snapshot. The fold adds no FTS5 or vec0 ranking: chunks are consulted
// only after ranking and never widen the candidate set.
//
// # constituent_item_ids is a JSON array
//
// The 001 schema stores constituent_item_ids as an opaque JSON array of
// integer item IDs. SQLite json1 exposes json_each so a chunk
// whose array contains any of the target IDs can be matched with a
// correlated subquery. The target IDs bind as one JSON-array parameter
// unnested by json_each, so their count does not consume bind variables.
// EXISTS returns each matching chunk once, even with several target hits.
// Decoding is done Go-side (json.Unmarshal per chunk row) because the
// constituent list is what maps every chunk row back to its full item
// set, including item IDs that were NOT in the target set. That full
// set is what the envelope-construction stage needs to hydrate the
// non-hit constituents of an admitted chunk.
//
// An empty ids slice returns an empty map without touching the store.
func (s *Store) ChunksForItems(ctx context.Context, ids []int64) (map[int64]*coretype.Chunk, error) {
	return chunksForItemsOn(ctx, s.db, ids, Unrestricted())
}

// chunksForItemsOn is the ChunksForItems body factored to accept any
// queryer (a *sql.DB or a *sql.Tx). Snapshot-spanning read paths (see
// ReadChunkifySnapshot) pass a read-only *sql.Tx so both the chunk
// lookup and the constituent hydration observe the same WAL snapshot;
// the direct *sql.DB caller (ChunksForItems) preserves the original
// per-call behaviour.
//
// r is the conversation restriction on the chunk's own (source, scope):
// a chunk outside a restricted set is never returned,
// so none of its text, topic summary or constituent IDs leave the store.
// Unrestricted issues the same SQL as before.
func chunksForItemsOn(ctx context.Context, q queryer, ids []int64, r ConversationRestriction) (map[int64]*coretype.Chunk, error) {
	out := make(map[int64]*coretype.Chunk, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	args := []any{jsonIntArray(ids)}
	// Correlated json_each subquery: for each chunk row, check whether
	// any element of its constituent_item_ids JSON array is in the
	// caller-supplied ID set. Runs once per chunk row, but the chunks
	// table is small relative to items so a full sweep is acceptable.
	// A future optimisation (indexed json_each shadow table) can slot
	// in here without changing the caller contract.
	sqlQ := `SELECT c.id, c.source, c.scope, c.constituent_item_ids, c.chunk_text,
	             c.topic_summary, c.ts_start, c.ts_end
	      FROM chunks c
	      WHERE EXISTS (
	          SELECT 1 FROM json_each(c.constituent_item_ids) je
	          WHERE je.value IN (SELECT value FROM json_each(?))
	      )`
	if pred, pargs := r.sqlPredicate("c.source", "c.scope"); pred != "" {
		sqlQ += " AND " + pred
		args = append(args, pargs...)
	}
	rows, err := q.QueryContext(ctx, sqlQ, args...)
	if err != nil {
		return nil, fmt.Errorf("store.ChunksForItems: query: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			ch        coretype.Chunk
			scopeNS   sql.NullString
			summaryNS sql.NullString
			raw       string
			tsStart   int64
			tsEnd     int64
		)
		if err := rows.Scan(&ch.ID, &ch.Source, &scopeNS, &raw, &ch.ChunkText,
			&summaryNS, &tsStart, &tsEnd); err != nil {
			return nil, fmt.Errorf("store.ChunksForItems: scan: %w", err)
		}
		if scopeNS.Valid {
			ch.Scope = scopeNS.String
		}
		// topic_summary is populated by the SummaryWorker via
		// UpdateChunkTopicSummary. Absent (NULL) or empty string flows
		// through as coretype.Chunk.TopicSummary = "", which the
		// envelope layer serialises as `omitempty` — the wire-visible
		// distinction between "summariser has not run yet" and
		// "singleton (no summary ever)" is the same absence.
		if summaryNS.Valid {
			ch.TopicSummary = summaryNS.String
		}
		var cids []int64
		if err := json.Unmarshal([]byte(raw), &cids); err != nil {
			return nil, fmt.Errorf("store.ChunksForItems: unmarshal constituents: %w", err)
		}
		ch.ConstituentItemIDs = cids
		ch.TSStart = time.Unix(tsStart, 0).UTC()
		ch.TSEnd = time.Unix(tsEnd, 0).UTC()
		chCopy := ch // fresh backing so every map entry points at its own struct
		for _, id := range cids {
			// Map EVERY constituent id (not just the caller-supplied ones)
			// to this chunk — the caller may not have known which items
			// live in the chunk, and dedup will need to
			// resolve a singleton against any constituent, not just the
			// ones that were originally hits.
			out[id] = &chCopy
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store.ChunksForItems: rows: %w", err)
	}
	return out, nil
}

// ChunksByIDs returns the canonical chunk rows for the given chunk IDs,
// keyed by chunk ID. Missing IDs are absent from the map (never nil
// values). Used by the chunk retrieval query path to hydrate chunk hits
// into envelopes after FTS or KNN scoring.
//
// An empty ids slice returns an empty map without touching the store.
//
// ChunksByIDs is unrestricted; the query path uses ChunksByIDsWithin.
func (s *Store) ChunksByIDs(ctx context.Context, ids []int64) (map[int64]*coretype.Chunk, error) {
	return chunksByIDsOn(ctx, s.db, ids, Unrestricted())
}

// ChunksByIDsWithin is ChunksByIDs under a conversation restriction.
// A chunk is visible if and only if its conversation
// (the chunk's own source and scope) is, so the restriction is applied to
// the chunk row in the same statement: an ID naming a chunk outside a
// restricted set is absent from the map exactly as a nonexistent ID is,
// and none of that chunk's text, topic summary or constituent IDs is
// returned, even when the caller passes the invisible ID directly. A
// restricted empty set returns an empty map. Unrestricted issues the same
// SQL as ChunksByIDs.
func (s *Store) ChunksByIDsWithin(ctx context.Context, ids []int64, r ConversationRestriction) (map[int64]*coretype.Chunk, error) {
	return chunksByIDsOn(ctx, s.db, ids, r)
}

// chunksByIDsOn is the ChunksByIDs body factored to accept any queryer
// (a *sql.DB or a *sql.Tx). Snapshot-spanning read paths (see
// ReadDirectChunkSnapshot) pass a read-only *sql.Tx so both the chunk
// lookup and the constituent hydration observe the same WAL snapshot;
// the direct *sql.DB callers (ChunksByIDs, ChunksByIDsWithin) preserve
// the original per-call behaviour. r restricts the chunk rows on their own
// (source, scope); unrestricted adds no SQL.
func chunksByIDsOn(ctx context.Context, q queryer, ids []int64, r ConversationRestriction) (map[int64]*coretype.Chunk, error) {
	out := make(map[int64]*coretype.Chunk, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	args := []any{jsonIntArray(ids)}
	sqlQ := `SELECT c.id, c.source, c.scope, c.constituent_item_ids, c.chunk_text,
	             c.topic_summary, c.ts_start, c.ts_end
	      FROM chunks c
	      WHERE c.id IN (SELECT value FROM json_each(?))`
	if pred, pargs := r.sqlPredicate("c.source", "c.scope"); pred != "" {
		sqlQ += " AND " + pred
		args = append(args, pargs...)
	}
	rows, err := q.QueryContext(ctx, sqlQ, args...)
	if err != nil {
		return nil, fmt.Errorf("store.ChunksByIDs: query: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			ch        coretype.Chunk
			scopeNS   sql.NullString
			summaryNS sql.NullString
			raw       string
			tsStart   int64
			tsEnd     int64
		)
		if err := rows.Scan(&ch.ID, &ch.Source, &scopeNS, &raw, &ch.ChunkText,
			&summaryNS, &tsStart, &tsEnd); err != nil {
			return nil, fmt.Errorf("store.ChunksByIDs: scan: %w", err)
		}
		if scopeNS.Valid {
			ch.Scope = scopeNS.String
		}
		if summaryNS.Valid {
			ch.TopicSummary = summaryNS.String
		}
		var cids []int64
		if err := json.Unmarshal([]byte(raw), &cids); err != nil {
			return nil, fmt.Errorf("store.ChunksByIDs: unmarshal constituents: %w", err)
		}
		ch.ConstituentItemIDs = cids
		ch.TSStart = time.Unix(tsStart, 0).UTC()
		ch.TSEnd = time.Unix(tsEnd, 0).UTC()
		chCopy := ch
		out[ch.ID] = &chCopy
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store.ChunksByIDs: rows: %w", err)
	}
	return out, nil
}

// ConstituentFilter restricts the direct chunk retrieval primitives
// (LexicalSearchChunks, ListChunkIDs) to chunks with at least one
// constituent item that passes every predicate below on its own: the
// chunk admission rule pushed down as a pre-filter, so a caller's
// k applies to the admissible chunk population rather than being spent
// on chunks the caller will reject. A nil *ConstituentFilter means no
// restriction, and the primitives issue exactly the SQL they issue
// without one.
//
// The predicates intersect: a constituent passes only if it passes Items
// (first-class predicates and the conversation restriction) AND, when an
// ID set is present, is in ItemIDs.
//
// # Empty ID set
//
// An ID set that is present but empty is never "no filter". It admits no
// chunk on every primitive that takes a ConstituentFilter (ListChunkIDs,
// LexicalSearchChunks): they return an empty result without querying,
// and constituentExists, should it ever be reached with one, renders an
// IN over an empty json_each, which also matches nothing. Only a nil
// ItemIDs means "no ID predicate". Callers building ItemIDs from a
// population that may be empty must therefore hand over a non-nil slice
// (core.chunkConstituentFilter does).
type ConstituentFilter struct {
	// Items carries the first-class predicates (source, scope, after,
	// before, author), the author-set restriction (Authors) and the
	// conversation restriction (Conversations), evaluated per constituent
	// against the items table through the same construction as ListItems
	// (itemPredicates). Limit and WithAnnotations are ignored. A
	// restricted Conversations admits only chunks with a constituent in
	// the set; restricted-empty admits none. A non-nil Authors admits only
	// chunks with a constituent by one of its authors; a non-nil empty
	// Authors admits none.
	Items ListFilter

	// ItemIDs, when non-nil, additionally requires the constituent to be
	// one of these item IDs. Callers use it for predicates the store
	// cannot evaluate (pair predicates, evaluated in Go): the
	// set is the items that passed them. A non-nil empty set admits no
	// chunk (see "Empty ID set" above).
	ItemIDs []int64
}

// admitsNone reports whether cf provably admits no chunk (a present but
// empty ItemIDs set, or a present but empty Items.Authors set), so
// callers can skip the query. It tests presence (non-nil) rather than
// length alone, so an empty set is never read as "no predicate".
func (cf *ConstituentFilter) admitsNone() bool {
	if cf == nil {
		return false
	}
	return (cf.ItemIDs != nil && len(cf.ItemIDs) == 0) ||
		(cf.Items.Authors != nil && len(cf.Items.Authors) == 0)
}

// constituentExists returns an EXISTS predicate over the chunk whose
// constituent_item_ids column is chunkCol, true iff >= 1 constituent
// passes cf, plus its positional args. The constituent IDs are unnested
// with json_each (the column is a JSON array) and joined to
// items by primary key, so the cost is a few rowid lookups per candidate
// chunk. ItemIDs binds as ONE JSON-array parameter, not one placeholder
// per ID, so an arbitrarily large pair-filtered population stays within
// SQLite's bind-variable limit; the uncorrelated IN subquery is built
// once per statement.
//
// The join order is load-bearing: the chunk's constituent scan (je) must
// be the outer loop, so each candidate chunk costs its own few
// constituents. If the planner drives the join from items instead, every
// candidate chunk re-walks a whole item population: the ItemIDs list
// when it is tested on i.id (a rowid IN list), or the items_by_scope_time
// range when source, scope, after and before are all set. Both cost
// chunks x population, seconds at a few thousand chunks. Two measures
// keep je outer: CROSS JOIN, SQLite's documented operator for pinning
// the left table as the outer loop, and testing ItemIDs on je.value (as
// chunksForItemsOn does), which json_each cannot index, so the list is
// only probed per constituent.
func constituentExists(chunkCol string, cf ConstituentFilter) (string, []any) {
	conds := []string{"i.id = je.value"}
	var args []any
	if cf.ItemIDs != nil {
		conds = append(conds, "je.value IN (SELECT value FROM json_each(?))")
		args = append(args, jsonIntArray(cf.ItemIDs))
	}
	itemConds, itemArgs := itemPredicates(cf.Items, "i.")
	conds = append(conds, itemConds...)
	args = append(args, itemArgs...)
	return `EXISTS (SELECT 1 FROM json_each(` + chunkCol + `) je
	          CROSS JOIN items i
	          WHERE ` + strings.Join(conds, " AND ") + `)`, args
}

// jsonIntArray renders ids as a JSON array literal for a json_each(?)
// bind.
func jsonIntArray(ids []int64) string {
	b := make([]byte, 0, 2+len(ids)*8)
	b = append(b, '[')
	for i, id := range ids {
		if i > 0 {
			b = append(b, ',')
		}
		b = strconv.AppendInt(b, id, 10)
	}
	return string(append(b, ']'))
}

// ListChunkIDs returns the internal IDs of all chunks matching the given
// filter dimensions (source, scope, and time range). Used by the chunk
// semantic leg to build the candidate set for KNNSearch, mirroring how
// the item semantic leg (core's newSemanticLeg) calls ListItems to
// resolve item candidates.
//
// An empty result is valid — no chunks meet the filter. A nil filter is
// treated as "no constraints" (all chunks). Time-range semantics: a
// chunk is included when its span [ts_start, ts_end] overlaps the
// requested [after, before] window, i.e. ts_start <= before AND
// ts_end >= after.
//
// A non-nil cf further keeps only chunks with >= 1 constituent passing
// it (see ConstituentFilter), so the KNN's top-k is taken over the
// admissible chunks. A cf with a present but empty ItemIDs set returns
// no IDs without querying.
//
// f.Conversations restricts the chunks on their own (source, scope):
// a chunk is visible if and only if its conversation
// is, so the KNN candidate population, and therefore its top-k, holds
// visible chunks only. Restricted-empty returns no IDs. f.Author and
// f.Authors are ignored (a chunk has no single author; use cf, whose Items
// carries them per constituent). Unrestricted adds no SQL.
func (s *Store) ListChunkIDs(ctx context.Context, f ListFilter, cf *ConstituentFilter) ([]int64, error) {
	if cf.admitsNone() {
		return nil, nil
	}
	conds := []string{"1=1"}
	args := []any{}
	if f.Source != "" {
		conds = append(conds, "source = ?")
		args = append(args, f.Source)
	}
	if f.Scope != "" {
		conds = append(conds, "scope = ?")
		args = append(args, f.Scope)
	}
	if !f.After.IsZero() {
		conds = append(conds, "ts_end >= ?")
		args = append(args, f.After.Unix())
	}
	if !f.Before.IsZero() {
		conds = append(conds, "ts_start <= ?")
		args = append(args, f.Before.Unix())
	}
	if pred, pargs := f.Conversations.sqlPredicate("chunks.source", "chunks.scope"); pred != "" {
		conds = append(conds, pred)
		args = append(args, pargs...)
	}
	if cf != nil {
		exists, existsArgs := constituentExists("chunks.constituent_item_ids", *cf)
		conds = append(conds, exists)
		args = append(args, existsArgs...)
	}
	q := `SELECT id FROM chunks WHERE ` + strings.Join(conds, " AND ") + ` ORDER BY id`
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("store.ListChunkIDs: query: %w", err)
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("store.ListChunkIDs: scan: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store.ListChunkIDs: rows: %w", err)
	}
	return ids, nil
}

// ErrChunkNotFound is returned by chunk-by-id readers when the row is
// absent. Distinct from a soft-not-found on the summariser's payload
// path so callers can complete-no-op the pending row without spinning.
var ErrChunkNotFound = errors.New("store: chunk not found")

// ChunkSummaryRead is the projection the SummaryWorker's generator
// consumes: the chunk text to summarise plus the constituent count so
// singleton refusal can be enforced in the generator without a second
// round-trip. Deliberately minimal — the generator does not need
// timestamps or the full constituent list.
type ChunkSummaryRead struct {
	// ID is the chunk row id (echoes the caller's input; convenient for
	// log strings without shuttling the parameter separately).
	ID int64
	// ChunkText is the derived aggregate the summariser prompts on.
	ChunkText string
	// ConstituentCount is the number of items in the chunk's
	// constituent_item_ids JSON array. The generator refuses to
	// summarise anything with < 2 (singleton refusal).
	ConstituentCount int
}

// LookupChunkForSummary returns the summariser-relevant projection of
// one chunk row by id. Returns ErrChunkNotFound when the row has been
// deleted between the pending_summary enqueue and this drain — the
// worker treats that as a complete-no-op (matches the embed / chunk
// workers' deleted-item paths).
func (s *Store) LookupChunkForSummary(ctx context.Context, chunkID int64) (ChunkSummaryRead, error) {
	var (
		out ChunkSummaryRead
		raw string
	)
	err := s.db.QueryRowContext(ctx,
		`SELECT id, chunk_text, constituent_item_ids FROM chunks WHERE id = ?`,
		chunkID,
	).Scan(&out.ID, &out.ChunkText, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		return ChunkSummaryRead{}, ErrChunkNotFound
	}
	if err != nil {
		return ChunkSummaryRead{}, fmt.Errorf("store.LookupChunkForSummary: query: %w", err)
	}
	var ids []int64
	if err := json.Unmarshal([]byte(raw), &ids); err != nil {
		return ChunkSummaryRead{}, fmt.Errorf("store.LookupChunkForSummary: malformed constituent_item_ids: %w", err)
	}
	out.ConstituentCount = len(ids)
	return out, nil
}

// UpdateChunkTopicSummary writes the (regenerated) one-line topic
// summary onto the chunk row. Plain UPDATE by primary key — a rebuild
// yields a NEW chunk row (the tier-1 chunker never mutates an
// existing row's constituent set), so upsert-by-id is sufficient:
// there is exactly one row for a given chunk id across its lifetime.
//
// Returns ErrChunkNotFound when the row has been deleted between the
// pending_summary enqueue and this call — the caller (SummaryWorker)
// completes the pending row as a no-op in that case.
func (s *Store) UpdateChunkTopicSummary(ctx context.Context, chunkID int64, summary string) error {
	res, err := s.db.ExecContext(ctx,
		`UPDATE chunks SET topic_summary = ? WHERE id = ?`,
		summary, chunkID,
	)
	if err != nil {
		return fmt.Errorf("store.UpdateChunkTopicSummary: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("store.UpdateChunkTopicSummary: rows affected: %w", err)
	}
	if n == 0 {
		return ErrChunkNotFound
	}
	return nil
}

// verifyChunkConstituents runs the one-source / one-scope check for a
// chunk's constituent item set inside the caller's transaction, and
// reports whether every constituent still exists and holds exactly the
// text the chunk was built from (w.ConstituentTexts) and the
// metadata its grouping was decided on (w.ConstituentMetadata).
// Returns typed errors (ErrChunkSourceMismatch, ErrChunkScopeMismatch)
// so the write path can surface the specific violation. A constituent
// that is gone or holds another text or metadata is no error: current
// is false, and WriteChunk skips the write. A source or scope violation
// is reported even when another constituent changed, so a caller bug is
// never hidden behind a skip.
//
// The verification is a single SELECT with an IN-list rather than N
// point lookups — a chunker span is typically tens of items and the
// IN-list keeps the tx's read-lock time small. The texts and metadata
// are compared in Go, as entryHoldsText compares texts; a metadata of ""
// on either side, expected or stored, is compared as "{}", the value an
// insert stores for it.
func verifyChunkConstituents(ctx context.Context, tx *sql.Tx, w ChunkWrite) (current bool, err error) {
	ph := make([]string, len(w.ConstituentItemIDs))
	args := make([]any, len(w.ConstituentItemIDs))
	for i, id := range w.ConstituentItemIDs {
		ph[i] = "?"
		args[i] = id
	}
	q := `SELECT id, source, scope, text, metadata_json FROM items WHERE id IN (` + strings.Join(ph, ",") + `)`
	rows, err := tx.QueryContext(ctx, q, args...)
	if err != nil {
		return false, fmt.Errorf("store.WriteChunk: verify constituents: %w", err)
	}
	defer rows.Close()

	type held struct{ text, metadata string }
	stored := make(map[int64]held, len(w.ConstituentItemIDs))
	for rows.Next() {
		var (
			id       int64
			src      string
			scopeN   sql.NullString
			text     string
			metadata string
		)
		if err := rows.Scan(&id, &src, &scopeN, &text, &metadata); err != nil {
			return false, fmt.Errorf("store.WriteChunk: verify constituents scan: %w", err)
		}
		if src != w.Source {
			return false, fmt.Errorf("store.WriteChunk: item %d source=%q, chunk source=%q: %w",
				id, src, w.Source, ErrChunkSourceMismatch)
		}
		itemScope := ""
		if scopeN.Valid {
			itemScope = scopeN.String
		}
		if itemScope != w.Scope {
			return false, fmt.Errorf("store.WriteChunk: item %d scope=%q, chunk scope=%q: %w",
				id, itemScope, w.Scope, ErrChunkScopeMismatch)
		}
		stored[id] = held{text: text, metadata: metadata}
	}
	if err := rows.Err(); err != nil {
		return false, fmt.Errorf("store.WriteChunk: verify constituents rows: %w", err)
	}
	for i, id := range w.ConstituentItemIDs {
		h, ok := stored[id]
		if !ok || h.text != w.ConstituentTexts[i] ||
			normaliseMetadata(h.metadata) != normaliseMetadata(w.ConstituentMetadata[i]) {
			return false, nil // deleted, edited or re-keyed since it was read
		}
	}
	return true, nil
}

// normaliseMetadata maps a metadata_json of "" to "{}", the value an
// insert stores for it, so verifyChunkConstituents treats the two as
// equal on both the expected and the stored side.
func normaliseMetadata(m string) string {
	if m == "" {
		return "{}"
	}
	return m
}
