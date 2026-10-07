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

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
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

// regroupThreadTx dissolves, inside the caller's transaction, every
// chunk containing an item of (source, scope) other than rootID whose
// thread key is threadKey (see "Root stored after its replies" in the
// file comment). It writes no pending row: the caller's insert enqueues
// the root's PendingChunk. It reports how many chunks were dissolved.
// The replies are found with one search of items_by_thread_key, as in
// ThreadKeyHasReply.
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
