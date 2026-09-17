-- 003_chunks.sql — E7 chunk-write reinforcement (SR-1.3, SR-3.1, SR-3.2).
--
-- The chunks table itself was declared in 001_initial.sql as an empty
-- forward seam; E7 (this migration) turns it into a live write target
-- for the tier-1 heuristic chunker. Rather than redefining the table,
-- 003 layers on the invariants the chunker relies on:
--
--   • A structural min-two-items check on constituent_item_ids. The
--     PM decision (t3.o7w.23.ca.93) is "never a chunk row for a span
--     of 1" — a single-item span is a passthrough, not a chunk. A
--     BEFORE INSERT trigger raises ABORT when json_array_length(...)
--     < 2 so a store bug that ever tried to write a singleton
--     chunk fails loudly rather than corrupting the derived layer.
--     Using json_array_length here matches the 001 schema decision
--     to persist constituent_item_ids as a JSON array (SR-1.3).
--
--   • An index on (source, scope, ts_end DESC). 001 already indexed
--     (source, scope, ts_start DESC) for forward chronological scans;
--     E7's confident-span emission is time-ordered by the LAST item
--     in the span, so ts_end DESC is the natural scan direction for
--     downstream retrieval work in later epics (E7 itself does not
--     read chunks — see SR-9 isolation — but future retrievers will).
--
-- # Chunk-side FTS row encoding
--
-- The single search_fts index in 001 uses `rowid` as the primary key
-- and `kind` (item|chunk) as a discriminator. Since items and chunks
-- both AUTOINCREMENT from 1, an item id and a chunk id can collide;
-- to keep the two families in one FTS table (per the 001 comment,
-- "so E7 chunk embeddings can share this table without a rebuild")
-- chunk FTS rows use rowid = -chunks.id. ref_id stores the positive
-- chunks.id for hydration. This encoding lives in the Go store layer
-- (internal/store/chunks.go); no SQL trigger enforces it because SQL
-- has no visibility into the item/chunk relationship.
--
-- # One-source / one-scope
--
-- Per-row source and scope are single columns on chunks, so those two
-- being scalar already forces one-source/one-scope AT THE CHUNK LEVEL.
-- What SQL cannot cheaply enforce is that every constituent item ID
-- resolves to that same source and scope — that check is done in Go
-- by internal/store/chunks.go (WriteChunk) before the INSERT, so a
-- rolled-back verification leaves no chunk row or FTS residue.

CREATE INDEX chunks_by_scope_time_end
    ON chunks(source, scope, ts_end DESC);

CREATE TRIGGER chunks_min_two_items
BEFORE INSERT ON chunks
FOR EACH ROW
WHEN COALESCE(json_array_length(NEW.constituent_item_ids), 0) < 2
BEGIN
    SELECT RAISE(ABORT, 'chunks: constituent_item_ids must contain at least 2 item IDs');
END;
