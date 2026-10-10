package store

// Thread keys of connector items (SR-4.5). The connector message path
// in internal/core decides an item's thread key at ingest and writes
// it, with the other source-neutral keys, into the item's
// metadata_json (key coretype.MetaThreadKey). A root and its replies
// may arrive in either order; the final keys do not depend on it, and
// whichever arrives second dissolves the chunks of the first so the
// chunker re-chunks them. The chunker walks the uncovered items of the
// (source, scope) in time order, comparing neighbours, so after the
// re-chunk the root shares a chunk with its replies only when no
// uncovered message outside the thread sits between them (the thread
// wall splits there) and no other boundary signal, such as a time gap
// over worker.ChunkTimeGapThreshold, separates them, as for legacy
// threads. A chunk the chunker has written is never reopened for a
// later reply (the chunker's covered-items rule). Two cases need the
// store:
//
//   - a root stored after replies naming it: a new message is the
//     root of stored replies when an item of the same (source, scope)
//     already carries its message ID as thread key, whatever the two
//     timestamps (ThreadKeyHasReply). It is keyed with its own ID at
//     ingest, and its insert regroups the thread (regroupThreadTx);
//   - a root stored before a reply naming it (a late root): the stored
//     root has no thread key, and the reply's insert re-keys it, which
//     is a metadata change, not an edit (rekeyThreadRootTx).
//
// # Root stored after its replies (in the root's insert transaction)
//
// Every chunk containing a stored item of the root's (source, scope),
// other than the root, whose thread key is the root's is dissolved,
// exactly as an edit dissolves a chunk (dissolveChunksContainingItemTx,
// shared with PropagateEdit): the chunk's FTS row, every chunk-kind
// embedding row across every model, and the chunk row. No pending row
// is added: the root's own PendingChunk, enqueued by the same insert,
// re-derives the whole source+scope batch of uncovered items, which
// now holds the replies, so the root, the replies and the dissolved
// chunks' other constituents are re-chunked together (the root joins
// its replies' chunk only under the condition above). The replies' text,
// FTS rows, annotations, item-kind embedding rows, metadata and
// connector data are not touched, and no edit-propagate or embed row
// is enqueued for them.
//
// # Late-root re-key (in the reply's insert transaction)
//
//  1. Record the root's thread key in its metadata_json. Every other
//     metadata key and value is kept.
//  2. Dissolve every chunk containing the root, as above.
//  3. Enqueue ONE PendingChunk keyed by the root's (source,
//     external_id): the chunker re-derives the source+scope
//     neighbourhood, so the root, the new reply and the dissolved
//     chunks' other constituents are re-chunked together (the root
//     joins the reply's chunk only under the condition above).
//
// Not touched: the root's text, its FTS row, its annotations, its
// item-kind embedding rows and its connector data. No edit-propagate
// or embed row is enqueued: the text did not change.
//
// A root that already has a thread key is never re-keyed, so a second
// reply, or a re-delivered reply, re-keys nothing. A root is unkeyed
// only when no stored item carried its ID as thread key when it was
// stored, so the reply re-keying it is the thread's only stored reply;
// that reply is new and so uncovered, and dissolving the root's chunks
// leaves no item of the thread covered for the re-chunk.
//
// # A chunk in flight (b.4xb)
//
// Dissolving reaches only chunks already written. The chunk worker reads
// a (source, scope)'s items, builds its spans, embeds them, and only
// then writes them (WriteChunk), so either insert can land in between,
// and the chunk it writes then would keep the thread grouping of its
// read, which the re-chunk then takes as covered. WriteChunk therefore
// skips a chunk whose read predates either insert:
//
//   - a late-root re-key rewrites the root's metadata_json, so a chunk
//     holding the root fails WriteChunk's check that each constituent
//     still holds the metadata it was read with
//     (ChunkWrite.ConstituentMetadata). Only a chunk holding the root
//     can be wrong: the root's key changes only the boundaries on its
//     two sides, and no item the worker read beside it carries that key
//     (the reply that re-keys it is the thread's only stored reply, and
//     is stored by the same transaction);
//   - a root stored after its replies changes no stored item: the
//     chunk at risk holds replies only, all as they were read. So the
//     regroup also advances the (source, scope)'s thread grouping
//     generation (ThreadGroupingGeneration), a counter in
//     service_metadata under a key per (source, scope) (no row means
//     0). The worker reads it before the items, and WriteChunk skips a
//     chunk whose generation (ChunkWrite.ThreadGroupingGeneration) is no
//     longer the stored one.
//
// Each skip is caused by one re-key or one regroup, and each runs once
// per thread (above), so a new reply, the bulk of ordinary ingest,
// causes none, and nothing makes a conversation skip without end.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
)

// threadKeyMatch is the WHERE term that matches an item carrying the
// bound thread key. It is spelled exactly as migration 011's partial
// index items_by_thread_key is (the literal JSON path, never a bound
// parameter, and the json_valid guard verbatim), so SQLite searches
// that index on (source, scope, key) instead of reading the metadata of
// every item of the conversation; json_valid comes first, so metadata
// that is not JSON never reaches json_extract. The key is plain [a-z_],
// so it needs no quoting in the path.
const threadKeyMatch = "json_valid(metadata_json) AND json_extract(metadata_json, '$." + coretype.MetaThreadKey + "') = ?"

// ThreadRootRekey names a stored message that a newly admitted reply
// names as its thread root.
type ThreadRootRekey struct {
	// ExternalID is the root's external ID, in the reply's source.
	ExternalID string
	// ThreadKey is the root's thread key: its own native message ID.
	ThreadKey string
	// EnqueuedAt stamps the re-chunk row. Zero means the store's clock.
	EnqueuedAt time.Time
}

// ThreadKeyHasReply reports whether a stored item of (source, scope)
// carries threadKey as its thread key. The connector message path asks
// it for a new message that names no other message as its root: a true
// answer makes the message the root of stored replies, keyed with its
// own message ID. No timestamp bound applies: a reply may be older than
// its root.
//
// The query is one search of migration 011's partial index
// items_by_thread_key on (source, scope, key): its cost does not grow
// with the conversation, and items that carry no thread key (or whose
// metadata is not JSON) are not in the index at all.
func (s *Store) ThreadKeyHasReply(ctx context.Context, source, scope, threadKey string) (bool, error) {
	var one int
	err := s.db.QueryRowContext(ctx, `
		SELECT 1 FROM items
		WHERE source = ? AND scope = ?
		  AND `+threadKeyMatch+`
		LIMIT 1`,
		source, scope, threadKey,
	).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("store.ThreadKeyHasReply: %w", err)
	}
	return true, nil
}

// threadGroupingKeyPrefix starts the service_metadata key of a (source,
// scope)'s thread grouping generation (threadGroupingKey).
const threadGroupingKeyPrefix = "thread_grouping_generation:"

// threadGroupingKey is the service_metadata key of the thread grouping
// generation of (source, scope): the prefix, then both values quoted, so
// no two pairs share a key whatever characters they hold.
func threadGroupingKey(source, scope string) string {
	return threadGroupingKeyPrefix + strconv.Quote(source) + " " + strconv.Quote(scope)
}

// ThreadGroupingGeneration returns the thread grouping generation of
// (source, scope): how many regroups of a root stored after its replies
// (regroupThreadTx) it has seen, 0 when none. scope is "" for an
// unscoped item, as in ListItemsChronological. The chunk worker reads it
// before it reads the items it chunks and passes it to WriteChunk
// (ChunkWrite.ThreadGroupingGeneration), which skips the chunk if a
// regroup has advanced it since (see "A chunk in flight" in the file
// comment).
func (s *Store) ThreadGroupingGeneration(ctx context.Context, source, scope string) (int64, error) {
	gen, err := threadGroupingGenerationOn(ctx, s.db, source, scope)
	if err != nil {
		return 0, fmt.Errorf("store.ThreadGroupingGeneration: %w", err)
	}
	return gen, nil
}

// threadGroupingGenerationOn reads the thread grouping generation of
// (source, scope) over q; 0 when it has no row. A value that is not an
// integer is an error naming the key: only bumpThreadGroupingTx writes
// the row.
func threadGroupingGenerationOn(ctx context.Context, q rowQueryer, source, scope string) (int64, error) {
	key := threadGroupingKey(source, scope)
	var v sql.NullString
	err := q.QueryRowContext(ctx, `SELECT value FROM service_metadata WHERE key = ?`, key).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("read thread grouping generation: %w", err)
	}
	gen, err := strconv.ParseInt(v.String, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("service_metadata row %q holds %q, not a thread grouping generation: %w", key, v.String, err)
	}
	return gen, nil
}

// bumpThreadGroupingTx advances the thread grouping generation of
// (source, scope) by one inside the caller's transaction, which holds
// the write lock (store transactions begin IMMEDIATE), so the read and
// the write cannot interleave with another bump.
func bumpThreadGroupingTx(ctx context.Context, tx *sql.Tx, source, scope string) error {
	gen, err := threadGroupingGenerationOn(ctx, tx, source, scope)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO service_metadata(key, value) VALUES(?, ?)
		ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
		threadGroupingKey(source, scope), strconv.FormatInt(gen+1, 10),
	); err != nil {
		return fmt.Errorf("advance thread grouping generation: %w", err)
	}
	return nil
}

// regroupThreadTx dissolves, inside the caller's transaction, every
// chunk containing an item of (source, scope) other than rootID whose
// thread key is threadKey (see "Root stored after its replies" in the
// file comment). When it finds such an item it also advances the
// (source, scope)'s thread grouping generation, so a chunk the worker
// read before this insert and writes after it is skipped (see "A chunk
// in flight" in the file comment). It writes no pending row: the
// caller's insert enqueues the root's PendingChunk. It reports how many
// chunks were dissolved. The replies are found with one search of
// items_by_thread_key, as in ThreadKeyHasReply.
func regroupThreadTx(ctx context.Context, tx *sql.Tx, source, scope, threadKey string, rootID int64) (int, error) {
	const op = "store.regroupThread"
	if threadKey == "" {
		return 0, fmt.Errorf("%s: thread key is required", op)
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT id FROM items
		WHERE source = ? AND scope = ? AND id <> ?
		  AND `+threadKeyMatch,
		source, scope, rootID, threadKey,
	)
	if err != nil {
		return 0, fmt.Errorf("%s: find replies: %w", op, err)
	}
	var replies []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return 0, fmt.Errorf("%s: scan reply id: %w", op, err)
		}
		replies = append(replies, id)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, fmt.Errorf("%s: iterate replies: %w", op, err)
	}
	rows.Close()

	// The replies may be uncovered yet, in a chunk the worker has still
	// to write: the generation reaches it, dissolving cannot.
	if len(replies) > 0 {
		if err := bumpThreadGroupingTx(ctx, tx, source, scope); err != nil {
			return 0, fmt.Errorf("%s: %w", op, err)
		}
	}
	dissolved := 0
	for _, id := range replies {
		chunkIDs, err := dissolveChunksContainingItemTx(ctx, tx, id, op)
		if err != nil {
			return 0, err
		}
		dissolved += len(chunkIDs)
	}
	return dissolved, nil
}

// rekeyThreadRootTx re-keys a late thread root inside the caller's
// transaction (see "Late-root re-key" in the file comment). It reports
// whether the root was re-keyed: false, with nothing written, when no
// item (source, r.ExternalID) exists, when its metadata is not a JSON
// object, when it is not a connector item (its metadata has no
// conversation-kind key), or when it already has a thread key.
func (s *Store) rekeyThreadRootTx(ctx context.Context, tx *sql.Tx, source string, r ThreadRootRekey) (bool, error) {
	const op = "store.rekeyThreadRoot"
	if r.ExternalID == "" || r.ThreadKey == "" {
		return false, fmt.Errorf("%s: external ID and thread key are required", op)
	}
	var (
		id       int64
		metadata string
	)
	err := tx.QueryRowContext(ctx,
		`SELECT id, metadata_json FROM items WHERE source = ? AND external_id = ?`,
		source, r.ExternalID,
	).Scan(&id, &metadata)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil // the root is not stored (yet)
	}
	if err != nil {
		return false, fmt.Errorf("%s: resolve root: %w", op, err)
	}

	// Decode to raw values so every other key keeps its value exactly.
	// Metadata that is not a JSON object is left alone: the connector
	// path always writes an object, and failing here would stop the
	// conversation's ingest on every cycle.
	var meta map[string]json.RawMessage
	if err := json.Unmarshal([]byte(metadata), &meta); err != nil || meta == nil {
		return false, nil
	}
	if _, ok := meta[coretype.MetaConversationKind]; !ok {
		return false, nil // not a connector item
	}
	if _, ok := meta[coretype.MetaThreadKey]; ok {
		return false, nil // already keyed: a root, or a reply itself
	}
	key, err := json.Marshal(r.ThreadKey)
	if err != nil {
		return false, fmt.Errorf("%s: marshal thread key: %w", op, err)
	}
	meta[coretype.MetaThreadKey] = key
	updated, err := json.Marshal(meta)
	if err != nil {
		return false, fmt.Errorf("%s: marshal metadata: %w", op, err)
	}

	// 1) Record the key. Text, FTS row, annotations, item embedding and
	//    connector data are not touched.
	if _, err := tx.ExecContext(ctx,
		`UPDATE items SET metadata_json = ? WHERE id = ?`, string(updated), id,
	); err != nil {
		return false, fmt.Errorf("%s: update metadata: %w", op, err)
	}

	// 2) Dissolve every chunk containing the root, as an edit does.
	if _, err := dissolveChunksContainingItemTx(ctx, tx, id, op); err != nil {
		return false, err
	}

	// 3) Re-chunk the source+scope neighbourhood from the root.
	enqueuedAt := r.EnqueuedAt
	if enqueuedAt.IsZero() {
		enqueuedAt = s.now()
	}
	payload, err := json.Marshal(struct {
		Source     string `json:"source"`
		ExternalID string `json:"external_id"`
	}{Source: source, ExternalID: r.ExternalID})
	if err != nil {
		return false, fmt.Errorf("%s: marshal payload: %w", op, err)
	}
	if err := s.enqueuePendingTx(ctx, tx, PendingWork{
		Kind:        coretype.PendingChunk,
		PayloadJSON: string(payload),
		EnqueuedAt:  enqueuedAt,
	}); err != nil {
		return false, fmt.Errorf("%s: enqueue re-chunk: %w", op, err)
	}
	return true, nil
}
