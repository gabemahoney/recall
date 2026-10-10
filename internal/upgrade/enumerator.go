package upgrade

// Resumable corpus enumerator (E15 t3.o7w.zn.r4.3b).
//
// # Traversal contract
//
// Emit every item within the entry snapshot (id ASC, id <= MaxItemID)
// followed by every chunk within the entry snapshot (id ASC,
// id <= MaxChunkID). The two ranges together are the "corpus at
// entry" — D8's total is exactly the size of this concatenated
// sequence.
//
// # Keyset paging
//
// Each page is one SELECT bounded by (last id seen, snapshot cap),
// ordered by id ASC, limited to pageSize. No read transaction spans
// pages: SQLite's WAL isolation is per-statement here, and any item
// mutation between pages is observable only at the boundary — which
// is safe because the cap excludes items with id > MaxItemID and the
// snapshot count fixed at entry time uses the same cap.
//
// # Resume
//
// ResumeAfter(key) is called once after construction, before any
// Next() call, with the resume key saved in upgrade_state (b.7qq). It
// sets the item and chunk cursors to the key's IDs, so the stream
// continues with the items above key.ItemID, then the chunks above
// key.ChunkID. A keyset seek: entries deleted below the key, or created
// above the previous run's caps, between runs cannot shift it.
//
// SeekTo(done) is the positional fallback for a row saved before the
// key existed (Done > 0, no key). It skips the first `done` entries of
// the stream as it stands now, so it lands on the first entry not yet
// re-embedded only if nothing below that position changed since the
// count was saved; the engine's pre-flip coverage check (coverage.go)
// re-embeds whatever such a seek skipped. Called with done=0 it is a
// no-op. Called with done >= total it lands the enumerator at EOF.
//
// ResumeKey() reports the key covering every entry emitted so far
// (and everything below the position the enumerator was resumed or
// seeked to). The re-embed loop saves it with each batch's progress.

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/gabemahoney/recall/internal/availability"
)

// EntryKind discriminates the two corpus row families the enumerator
// emits. Mirrors store.EmbeddingKind but stays package-local so
// internal/upgrade does not need internal/store just to name a
// discriminator — the string values ARE identical to the two
// EmbeddingKind constants ("item", "chunk") so the re-embed loop
// (Task 2) can hand the same value to the store's embedding writer
// without a translation table.
type EntryKind string

const (
	EntryKindItem  EntryKind = "item"
	EntryKindChunk EntryKind = "chunk"
)

// DefaultPageSize is the keyset page size for both items and chunks.
// Tuned to be significantly larger than the D1 embed batch cap (≤32)
// so a single page feeds several embed batches — one round-trip per
// page keeps the enumerator off the hot path. Overridable via
// NewEnumerator's pageSize argument.
const DefaultPageSize = 256

// CorpusEntry is one enumerated item or chunk. Text is the value to
// re-embed under the new model (D3: for chunks, that's the stored
// chunk_text — the chunker is never invoked). Source and Scope
// mirror the vec0 partition columns; the re-embed loop propagates
// them verbatim to the new vector row.
type CorpusEntry struct {
	Kind   EntryKind
	ID     int64
	Text   string
	Source string
	Scope  string
}

// Enumerator drives the two-phase (items → chunks) keyset scan.
// Not safe for concurrent use — the re-embed loop is single-writer by
// D1 batching discipline, so a mutex here would only mask a caller
// bug.
type Enumerator struct {
	db         *sql.DB
	pageSize   int
	maxItemID  int64
	maxChunkID int64

	// itemCursor is the last item id emitted (or 0 before any item is
	// emitted). Next page: WHERE id > itemCursor AND id <= maxItemID.
	itemCursor int64
	// chunkCursor is the analogous cursor for the chunks phase.
	chunkCursor int64
	// itemsDone is set once the items phase has emitted every row
	// within the cap OR SeekTo has advanced past the items region.
	itemsDone bool

	// batch is the currently-loaded page; batchPos is the index of the
	// next entry to return. When batchPos == len(batch) the next Next()
	// call loads a new page.
	batch    []CorpusEntry
	batchPos int

	// emitted is the resume key covering every entry Next has returned
	// and everything below the position ResumeAfter or SeekTo set:
	// ItemID is the last item emitted (or the start position), ChunkID
	// likewise. Unlike itemCursor / chunkCursor it never runs ahead to
	// the end of a loaded page, so it is safe to save once the entries
	// emitted so far have their vectors.
	emitted availability.UpgradeResumeKey
}

// NewEnumerator builds an Enumerator over the snapshot bounded by
// (maxItemID, maxChunkID). Both bounds are captured by
// EnterUpgradeMode at entry time; passing zero for either is legal
// and means "the corresponding table was empty at entry" — the
// phase is skipped without a query.
//
// pageSize <= 0 falls back to DefaultPageSize; a caller-supplied
// value smaller than the D1 embed batch cap (32) is honoured (useful
// in tests to hit the multi-page boundary with a small corpus) but
// production callers pass DefaultPageSize implicitly.
func NewEnumerator(db *sql.DB, maxItemID, maxChunkID int64, pageSize int) *Enumerator {
	if pageSize <= 0 {
		pageSize = DefaultPageSize
	}
	return &Enumerator{
		db:         db,
		pageSize:   pageSize,
		maxItemID:  maxItemID,
		maxChunkID: maxChunkID,
	}
}

// ResumeAfter positions the enumerator at a saved resume key (b.7qq):
// the next Next() call emits the first item with ID > key.ItemID
// (within the cap) or, past the items, the first chunk with
// ID > key.ChunkID. Called once, before any Next() call, in place of
// SeekTo. A key at or above a cap leaves that phase empty; the zero key
// is the start of the stream.
//
// Item and chunk IDs are AUTOINCREMENT and never reused, so no entry
// can appear at or below a key after it was saved: deletions below it
// remove only entries already re-embedded, and entries created since
// the previous run's caps were captured lie above it.
func (e *Enumerator) ResumeAfter(key availability.UpgradeResumeKey) error {
	if e == nil {
		return fmt.Errorf("upgrade.Enumerator.ResumeAfter: nil enumerator")
	}
	if key.ItemID < 0 || key.ChunkID < 0 {
		return fmt.Errorf("upgrade.Enumerator.ResumeAfter: key item=%d chunk=%d must be >= 0", key.ItemID, key.ChunkID)
	}
	e.itemCursor = key.ItemID
	e.chunkCursor = key.ChunkID
	e.emitted = key
	return nil
}

// ResumeKey returns the resume key covering every entry Next has
// emitted so far, and everything below the position ResumeAfter or
// SeekTo set. Once the emitted entries' vectors have committed, saving
// it lets a later run continue with exactly the entries not yet
// emitted.
func (e *Enumerator) ResumeKey() availability.UpgradeResumeKey {
	if e == nil {
		return availability.UpgradeResumeKey{}
	}
	return e.emitted
}

// SeekTo advances the enumerator past the first `skip` entries so the
// next Next() call emits the entry at stream position `skip` (0-based).
// Called once, before any Next() call — the enumerator holds no
// buffered page yet so no in-flight batch state is discarded.
//
// SeekTo is the positional fallback for a saved row without a resume
// key (see the file comment): it lands on the first entry not yet
// re-embedded only if no entry below position `skip` was deleted, and
// no item created, since the count was saved. ResumeAfter is the
// keyed seek.
//
// SeekTo(0) is an explicit no-op (fresh entry). SeekTo(N) with N
// larger than the corpus size lands the enumerator at EOF without
// error — the re-embed loop then proceeds directly to the flip.
//
// Semantics:
//
//   - skip < itemCount → cursor lands inside the items phase; the
//     first Next() yields the item at position `skip`.
//   - skip == itemCount → items phase is complete; the first Next()
//     yields the first chunk.
//   - itemCount < skip < itemCount+chunkCount → cursor lands inside
//     the chunks phase.
//   - skip >= total → EOF.
//
// The item/chunk offset resolution uses an OFFSET query
// (`SELECT id ... LIMIT 1 OFFSET N`). That is a one-shot cost at
// resume; per-page paging thereafter is pure keyset (no OFFSET) so
// the ongoing enumeration cost stays linear in emitted rows.
func (e *Enumerator) SeekTo(ctx context.Context, skip int) error {
	if e == nil {
		return fmt.Errorf("upgrade.Enumerator.SeekTo: nil enumerator")
	}
	if skip < 0 {
		return fmt.Errorf("upgrade.Enumerator.SeekTo: skip=%d must be >= 0", skip)
	}
	if skip == 0 {
		return nil
	}

	// Whatever the outcome, the skipped entries are the ones below the
	// cursors, so the resume key starts there.
	defer func() {
		e.emitted = availability.UpgradeResumeKey{ItemID: e.itemCursor, ChunkID: e.chunkCursor}
	}()

	itemCount, err := countIDsLE(ctx, e.db, "items", e.maxItemID)
	if err != nil {
		return err
	}
	if skip < itemCount {
		cursorID, err := idAtOffset(ctx, e.db, "items", e.maxItemID, skip-1)
		if err != nil {
			return err
		}
		e.itemCursor = cursorID
		return nil
	}

	// skip >= itemCount: items phase is fully skipped.
	e.itemCursor = e.maxItemID
	e.itemsDone = true
	chunkSkip := skip - itemCount
	if chunkSkip == 0 {
		return nil
	}

	chunkCount, err := countIDsLE(ctx, e.db, "chunks", e.maxChunkID)
	if err != nil {
		return err
	}
	if chunkSkip >= chunkCount {
		// Past EOF; leave the chunk cursor at the cap so the next page
		// load returns zero rows. No error — this legitimately happens
		// when done == total on resume (the flip is next).
		e.chunkCursor = e.maxChunkID
		return nil
	}
	cursorID, err := idAtOffset(ctx, e.db, "chunks", e.maxChunkID, chunkSkip-1)
	if err != nil {
		return err
	}
	e.chunkCursor = cursorID
	return nil
}

// idAtOffset resolves the id at zero-based offset in a stable id-ASC
// scan bounded by id <= maxID. Used once per resume by SeekTo.
func idAtOffset(ctx context.Context, db *sql.DB, table string, maxID int64, offset int) (int64, error) {
	if offset < 0 {
		return 0, fmt.Errorf("upgrade: id at offset %d in %s: negative offset", offset, table)
	}
	var id int64
	err := db.QueryRowContext(ctx,
		fmt.Sprintf("SELECT id FROM %s WHERE id <= ? ORDER BY id ASC LIMIT 1 OFFSET ?", table),
		maxID, offset,
	).Scan(&id)
	if err != nil {
		return 0, fmt.Errorf("upgrade: id at offset %d in %s: %w", offset, table, err)
	}
	return id, nil
}

// Next returns the next entry in the stream. Returns (_, false, nil)
// at EOF (both phases exhausted). Errors from the underlying paging
// SELECTs surface as (_, false, err); the enumerator is left in a
// state that will retry the same page on the next Next() call so a
// transient SQLite error does not skip rows.
func (e *Enumerator) Next(ctx context.Context) (CorpusEntry, bool, error) {
	if e == nil {
		return CorpusEntry{}, false, fmt.Errorf("upgrade.Enumerator.Next: nil enumerator")
	}
	if e.batchPos < len(e.batch) {
		return e.emitNext(), true, nil
	}

	// Items phase: load next items page.
	if !e.itemsDone {
		page, err := e.loadItemsPage(ctx)
		if err != nil {
			return CorpusEntry{}, false, err
		}
		if len(page) == 0 {
			e.itemsDone = true
		} else {
			e.batch = page
			e.batchPos = 0
			e.itemCursor = page[len(page)-1].ID
			return e.emitNext(), true, nil
		}
	}

	// Chunks phase: load next chunks page.
	page, err := e.loadChunksPage(ctx)
	if err != nil {
		return CorpusEntry{}, false, err
	}
	if len(page) == 0 {
		// EOF. Leave batch drained so subsequent Next() calls
		// idempotently return EOF without issuing another SELECT.
		e.batch = nil
		e.batchPos = 0
		return CorpusEntry{}, false, nil
	}
	e.batch = page
	e.batchPos = 0
	e.chunkCursor = page[len(page)-1].ID
	return e.emitNext(), true, nil
}

// emitNext returns the next entry of the loaded page and advances the
// resume key past it. Entries come in ascending ID within each kind, so
// the entry's ID is the key's new bound for its kind.
func (e *Enumerator) emitNext() CorpusEntry {
	ce := e.batch[e.batchPos]
	e.batchPos++
	switch ce.Kind {
	case EntryKindItem:
		e.emitted.ItemID = ce.ID
	case EntryKindChunk:
		e.emitted.ChunkID = ce.ID
	}
	return ce
}

// NextBatch collects up to n consecutive entries. Returns an empty
// slice + nil error at EOF. A short slice (len < n) with nil error
// means "everything remaining was emitted" — the caller does NOT
// need a follow-up Next() to confirm EOF, but a subsequent call
// returns the empty slice explicitly.
//
// Provided as a convenience for the D1 embed-batch loop (Task 2):
// batchSize is bounded to ≤32 for the TEI call; NextBatch fills that
// bound in one call without the caller repeatedly checking Next's
// ok bool.
func (e *Enumerator) NextBatch(ctx context.Context, n int) ([]CorpusEntry, error) {
	if n <= 0 {
		return nil, fmt.Errorf("upgrade.Enumerator.NextBatch: n=%d must be > 0", n)
	}
	out := make([]CorpusEntry, 0, n)
	for len(out) < n {
		ce, ok, err := e.Next(ctx)
		if err != nil {
			return nil, err
		}
		if !ok {
			break
		}
		out = append(out, ce)
	}
	return out, nil
}

func (e *Enumerator) loadItemsPage(ctx context.Context) ([]CorpusEntry, error) {
	rows, err := e.db.QueryContext(ctx, `
		SELECT id, text, source, scope FROM items
		WHERE id > ? AND id <= ?
		ORDER BY id ASC LIMIT ?`,
		e.itemCursor, e.maxItemID, e.pageSize)
	if err != nil {
		return nil, fmt.Errorf("upgrade: items page: %w", err)
	}
	defer rows.Close()
	return scanCorpusEntries(rows, EntryKindItem, e.pageSize)
}

func (e *Enumerator) loadChunksPage(ctx context.Context) ([]CorpusEntry, error) {
	rows, err := e.db.QueryContext(ctx, `
		SELECT id, chunk_text, source, scope FROM chunks
		WHERE id > ? AND id <= ?
		ORDER BY id ASC LIMIT ?`,
		e.chunkCursor, e.maxChunkID, e.pageSize)
	if err != nil {
		return nil, fmt.Errorf("upgrade: chunks page: %w", err)
	}
	defer rows.Close()
	return scanCorpusEntries(rows, EntryKindChunk, e.pageSize)
}

// scanCorpusEntries reads rows of (id, text, source, scope) as entries
// of kind, in row order; a NULL scope reads as empty. sizeHint is the
// expected row count. The enumerator's page loads and the coverage
// check's loads of the entries it found missing (coverage.go) share it,
// so both hand the re-embed the same text: an item's text, a chunk's
// stored chunk_text (D3).
func scanCorpusEntries(rows *sql.Rows, kind EntryKind, sizeHint int) ([]CorpusEntry, error) {
	out := make([]CorpusEntry, 0, sizeHint)
	for rows.Next() {
		var (
			id     int64
			text   string
			source string
			scope  sql.NullString
		)
		if err := rows.Scan(&id, &text, &source, &scope); err != nil {
			return nil, fmt.Errorf("upgrade: %ss scan: %w", kind, err)
		}
		out = append(out, CorpusEntry{
			Kind: kind, ID: id, Text: text, Source: source, Scope: scope.String,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("upgrade: %ss rows: %w", kind, err)
	}
	return out, nil
}
