package store

// Read-snapshot helpers for the query path.
//
// # Why this file exists
//
// The query-side envelope-construction stage (internal/core/chunkify.go)
// issues two sequential store reads: ChunksForItems to map each ranked
// hit to its containing chunk, then ItemsByIDs to hydrate every
// constituent of every touched chunk. Under the write model each
// read opens its own WAL read snapshot, so a PropagateDelete commit
// (or any other write) landing between the two reads yields a spliced
// view: a chunk row from the pre-write snapshot referencing a
// constituent item that was removed by the write — the caller then
// hits "chunk N constituent M missing from hydration set (store
// invariant violation)". The snapshot guarantee is that queries
// observe an internally consistent pre- or post-change state, never a
// mix; that guarantee requires the two reads to share ONE snapshot.
//
// # Mechanism: BEGIN DEFERRED (read-only tx)
//
// sql.TxOptions{ReadOnly: true} routes through the ncruces driver to
// `BEGIN` (no lock mode) plus `PRAGMA query_only=on`, which under WAL
// acquires a read snapshot on the first read and holds it through the
// tx. Concurrent writers are NOT blocked (WAL readers and writers are
// independent), so a query holding a read snapshot does not stall an
// in-flight PropagateEdit / PropagateDelete — it just observes the
// pre-write state.
//
// # Boundary
//
// The queryer interface is the internal seam that lets the ChunksForItems
// and ItemsByIDs bodies (in chunks.go and items.go) accept either a
// *sql.DB (direct-call path — legacy) or a *sql.Tx (this file's
// snapshot path). Nothing outside this package needs the interface;
// nothing about the public store API changes.

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/gabemahoney/recall/internal/coretype"
)

// queryer is the smallest surface both *sql.DB and *sql.Tx satisfy that
// the read-side helpers need. Kept unexported so the internal factoring
// does not leak into the store's public API.
type queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// ReadChunkifySnapshot performs the ChunksForItems + ItemsByIDs read
// pair the envelope-construction stage needs, both queries executed
// inside a single WAL read snapshot. Returns:
//
//   - chunkForItem: same shape as ChunksForItems — keyed by item ID,
//     mapping every constituent (not just the caller-supplied hits) to
//     its containing chunk. Non-chunked items are absent.
//   - items: canonical items for every constituent of every touched
//     chunk (the union of ch.ConstituentItemIDs across the touched
//     chunks). Missing keys signal a store invariant violation — the
//     snapshot promise here is that if a chunk row references an item
//     ID, the item row observed in the same snapshot MUST be present.
//
// hitIDs is the ordered list of ranked-hit item IDs. Duplicates are
// tolerated; an empty slice returns two empty maps and does not touch
// the store.
// withAnnotations loads annotations in the same snapshot when excerpt
// anchors must pass metadata-or-annotation filters.
//
// The caller (core.readChunkifySnapshot, whose snapshot
// chunkifySnapshot.fold assembles into envelopes) is responsible for the
// envelope assembly logic — this method only owns the store-side "two
// reads, one snapshot" primitive.
//
// r is the caller's conversation restriction, applied
// inside the snapshot to both reads: a chunk whose own (source, scope) is
// outside a restricted set is never returned (so none of its text, topic
// summary or constituent IDs leaves the store, and a hit in it passes
// through as a singleton), and no invisible item is hydrated. A chunk is
// visible if and only if its conversation is; WriteChunk keeps every
// constituent in its chunk's conversation, so a visible chunk's
// constituents are all visible. Unrestricted issues the same SQL as before.
func (s *Store) ReadChunkifySnapshot(ctx context.Context, hitIDs []int64, withAnnotations bool, r ConversationRestriction) (
	map[int64]*coretype.Chunk,
	map[int64]coretype.Item,
	error,
) {
	if len(hitIDs) == 0 {
		return map[int64]*coretype.Chunk{}, map[int64]coretype.Item{}, nil
	}

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, nil, fmt.Errorf("store.ReadChunkifySnapshot: begin read tx: %w", err)
	}
	// Read-only tx: Rollback is the correct terminator regardless of
	// outcome — nothing is written, and the ncruces driver's
	// query_only=on discipline forbids writes anyway. Deferred so a
	// panic on the assembly path still releases the snapshot.
	defer func() { _ = tx.Rollback() }()

	chunkForItem, err := chunksForItemsOn(ctx, tx, hitIDs, r)
	if err != nil {
		return nil, nil, fmt.Errorf("store.ReadChunkifySnapshot: %w", err)
	}
	if len(chunkForItem) == 0 {
		// No hit belongs to a chunk — the caller's fast-path returns the
		// input untouched, so we skip the (empty) hydration read and
		// release the snapshot.
		return chunkForItem, map[int64]coretype.Item{}, nil
	}

	// Collect the union of constituent IDs across every touched chunk.
	// Every touched chunk is visited exactly once (chunkForItem maps
	// EVERY constituent — not just the hits — to the chunk pointer;
	// dedup by chunk pointer identity).
	seenChunk := map[int64]struct{}{}
	hydrateIDs := make([]int64, 0, len(chunkForItem))
	for _, ch := range chunkForItem {
		if _, ok := seenChunk[ch.ID]; ok {
			continue
		}
		seenChunk[ch.ID] = struct{}{}
		hydrateIDs = append(hydrateIDs, ch.ConstituentItemIDs...)
	}

	items, err := itemsByIDsOn(ctx, tx, hydrateIDs, r)
	if err != nil {
		return nil, nil, fmt.Errorf("store.ReadChunkifySnapshot: %w", err)
	}
	if withAnnotations {
		if err := attachItemMapAnnotationsOn(ctx, tx, items); err != nil {
			return nil, nil, fmt.Errorf("store.ReadChunkifySnapshot: attach annotations: %w", err)
		}
	}
	return chunkForItem, items, nil
}

// ReadDirectChunkSnapshot performs the ChunksByIDs + ItemsByIDs read
// pair the direct chunk retrieval legs (appendChunkLexicalHits,
// appendChunkSemanticHits) need, both queries executed inside a single
// WAL read snapshot. Mirrors the guarantee provided by
// ReadChunkifySnapshot for the item→chunk fold path.
//
// Returns:
//
//   - chunks: same shape as ChunksByIDs — keyed by chunk ID. Missing
//     IDs are absent from the map (never nil values).
//   - items: canonical items for every constituent of every chunk in
//     chunks. A chunk row referencing an item absent from the same
//     snapshot signals a store invariant violation — the snapshot
//     promise guarantees that if a chunk row references an item ID, the
//     item row observed in the same snapshot MUST be present. When
//     withAnnotations is true, each item's Annotations field is also
//     populated from the same snapshot (mirrors ListFilter.WithAnnotations);
//     callers ask for it only when pair predicates must be evaluated per
//     constituent (chunk admission, see core/query_chunk.go).
//
// chunkIDs is the full set of FTS or KNN hit chunk IDs (before
// duplicate filtering). Duplicates are tolerated; an empty slice
// returns two empty maps and does not touch the store.
//
// The caller (core.appendChunkLexicalHits / appendChunkSemanticHits) is
// responsible for the dedup, filter admission and envelope assembly
// logic — this method only owns the "reads in one snapshot" primitive.
//
// r is the caller's conversation restriction, applied
// inside the snapshot: a chunk ID naming a chunk outside a restricted set
// is absent from chunks exactly as a nonexistent ID is, even when the
// caller passes it directly, so its text and topic summary never leave
// the store; no invisible item is hydrated; and annotations are attached
// only to the visible items returned. Unrestricted issues the same SQL as
// before.
func (s *Store) ReadDirectChunkSnapshot(ctx context.Context, chunkIDs []int64, withAnnotations bool, r ConversationRestriction) (
	map[int64]*coretype.Chunk,
	map[int64]coretype.Item,
	error,
) {
	if len(chunkIDs) == 0 {
		return map[int64]*coretype.Chunk{}, map[int64]coretype.Item{}, nil
	}

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, nil, fmt.Errorf("store.ReadDirectChunkSnapshot: begin read tx: %w", err)
	}
	// Read-only tx: Rollback is the correct terminator regardless of
	// outcome — nothing is written, and the ncruces driver's
	// query_only=on discipline forbids writes anyway.
	defer func() { _ = tx.Rollback() }()

	chunks, err := chunksByIDsOn(ctx, tx, chunkIDs, r)
	if err != nil {
		return nil, nil, fmt.Errorf("store.ReadDirectChunkSnapshot: %w", err)
	}
	if len(chunks) == 0 {
		return chunks, map[int64]coretype.Item{}, nil
	}

	// Collect the union of constituent IDs across every returned chunk.
	seenItem := map[int64]struct{}{}
	hydrateIDs := make([]int64, 0)
	for _, ch := range chunks {
		for _, cid := range ch.ConstituentItemIDs {
			if _, ok := seenItem[cid]; ok {
				continue
			}
			seenItem[cid] = struct{}{}
			hydrateIDs = append(hydrateIDs, cid)
		}
	}

	items, err := itemsByIDsOn(ctx, tx, hydrateIDs, r)
	if err != nil {
		return nil, nil, fmt.Errorf("store.ReadDirectChunkSnapshot: %w", err)
	}
	if withAnnotations && len(items) > 0 {
		if err := attachItemMapAnnotationsOn(ctx, tx, items); err != nil {
			return nil, nil, fmt.Errorf("store.ReadDirectChunkSnapshot: attach annotations: %w", err)
		}
	}
	return chunks, items, nil
}

func attachItemMapAnnotationsOn(ctx context.Context, q queryer, items map[int64]coretype.Item) error {
	// attachAnnotationsOn fills a slice by index; round-trip through one
	// so both chunk construction paths see the same annotation snapshot.
	list := make([]coretype.Item, 0, len(items))
	for _, it := range items {
		list = append(list, it)
	}
	if err := attachAnnotationsOn(ctx, q, list); err != nil {
		return err
	}
	for _, it := range list {
		items[it.ID] = it
	}
	return nil
}
