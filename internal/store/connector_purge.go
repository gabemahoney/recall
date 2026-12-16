// Cutover Purge batches: the store half of the Cutover Purge, which deletes
// every conversation of a connector instance's fixed purge set with all
// the data the instance stored for it. The core lifecycle creates the
// purge, fixes its set (connector_purges.state 'running' and one
// connector_purge_conversations row per conversation still to purge,
// migration 022) and records it done; this file does none of those. Each
// RunConnectorPurgeBatch call deletes the next bounded part of one
// unfinished conversation in one spaced batch transaction
// (TopicTxConnectorPurge), and the conversation record last.
//
// # Phases
//
// A batch works on the first unfinished conversation, by reference, in
// these phases. It runs each phase at most once, so it runs at most one
// set statement per table, and it stops at the first phase that leaves
// work behind:
//
//  1. Message data, chunks first. The batch reads the ids of the chunks
//     stored under the conversation's (source, scope), through that
//     index, up to one more than it can delete, and never reads their
//     constituents. While more are stored than it can delete, it deletes
//     chunks only, with their FTS rows and vectors. Otherwise the ids it
//     read are every chunk stored under the conversation, read under the
//     write lock, and they include every chunk holding any of the
//     conversation's items, because store.WriteChunk stores a chunk only
//     under its constituents' source and scope. The batch deletes them
//     all, with as many of the conversation's next items, newest first
//     (items_by_conversation_recency), as fit beside them, each with its
//     annotations, connector data, FTS row and vectors. So an item goes
//     only in a batch that deletes every chunk stored under the
//     conversation: a chunk may go before its items, never after.
//     WriteChunk checks running-purge membership inside its own write
//     transaction and refuses unfinished conversations, so the worker
//     cannot replenish chunks between batches. Progress through the
//     chunk-only batches therefore needs no successful embedder call.
//     When the next item's annotations alone do not fit a batch, the
//     batch deletes only some of them.
//  2. Per-root thread state, then memberships, in bounded drains.
//  3. The conversation's thread grouping generation (service_metadata),
//     ingest state and membership snapshot, its unfinished entry and the
//     conversation record, in one step.
//
// Every read a batch makes is bounded by what it can delete, whatever the
// conversation's size: index ranges cut by a limit, each item's
// annotation count read up to one more than the row budget, for a legacy
// upgrade row one row-key range per candidate entry (see Admission), and
// lookups by key. So the write-lock hold does not grow with the
// conversation.
//
// No cursor is kept: the rows left and the unfinished set decide the next
// batch, so a failed or interrupted batch rolls back alone and the next
// call, after a reopen too, resumes. The purge record stays running when
// the last unfinished entry goes, so the lifecycle records done in its
// own transaction and recovers a stop between the two.
//
// # Admission
//
// Before it deletes anything, a batch admits its work within
// TopicRowBudget, counting every row it may change (each item's row, FTS
// row, item-count trigger change, annotations and connector row, each
// chunk's row and FTS row, and each vector), and within
// TopicVectorDeleteAllowance: every item and chunk reserves one vector
// slot per model of the set whether or not its vector exists. Vectors are
// point-deleted by derived row key (embeddingRowKey), never by key set or
// partition.
//
// The set is the active model and, while an upgrade is in progress, its
// target, read in the batch's transaction. The upgrade-state row records
// the target at the upgrade's entry. A legacy row, written before the
// target was recorded (an upgrade in flight across the version that added
// it; reading never migrates), records none: its target is unknown, not
// absent, and is judged by the partial vectors' model IDs, as the upgrade
// engine judges it (upgrade.abandonedTargets), because while an upgrade
// is in progress only the engine writes vectors under a model other than
// the active one, under its target. For such a row the batch reads, before
// it admits anything, the row keys its candidate items and chunks hold in
// vec0's row-key shadow table, embeddings_rowids (one range of its unique
// key index per entry; KNNSearch and EmbeddingIDsByModel read the same
// table, which vec0 maintains and recall never writes), and adds every
// other model it finds to the set. So no target vector of a purged entry
// survives the purge to become active at the flip. With a recorded
// target, a vector under any other model is a leftover the upgrade's own
// cleanup removes.
//
// # Kept
//
// Posters and their names, query, Topic query and invocation logs and
// results, Topics, pending work (the workers skip work whose entry is
// gone), every other conversation, and other sources' items under the same
// native scope.
package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/ident"
)

// ErrConnectorPurgeNotRunning is RunConnectorPurgeBatch's refusal when the
// instance has no purge record, or one that is not running: a pending,
// refused or done purge deletes nothing.
var ErrConnectorPurgeNotRunning = errors.New("store: the instance has no running Cutover Purge")

// connectorPurgeRunning is the fixed, unfinished lifecycle state.
const connectorPurgeRunning = ConnectorPurgeStateRunning

// ConnectorPurgeBatch reports one RunConnectorPurgeBatch call.
type ConnectorPurgeBatch struct {
	// Remaining reports whether the instance's unfinished set still holds a
	// conversation once the batch has committed. False is the lifecycle's
	// cue to record the purge done; the purge is still running.
	Remaining bool
	// Tx is the batch's transaction record.
	Tx TopicTxStats
}

// RunConnectorPurgeBatch runs the next batch of instance's running Cutover
// Purge (see the file comment) and reports whether unfinished
// conversations remain. With an empty unfinished set it deletes nothing,
// writing only the batch's spacing record, and reports none remaining.
//
// It never creates, fixes, refuses or completes a purge, and leaves the
// purge record running. An instance name that fails ident's rules is
// refused with ident's error, and an instance whose purge is absent or
// not running with ErrConnectorPurgeNotRunning, both before anything is
// deleted; neither error carries the name. Any other error, cancellation
// included (errors.Is matches it), rolls the batch back alone: earlier
// batches stay committed, and the next call resumes. The caller maps
// errors to connector health.
func (s *Store) RunConnectorPurgeBatch(ctx context.Context, instance string) (ConnectorPurgeBatch, error) {
	if err := ident.ValidateInstanceName(instance); err != nil {
		return ConnectorPurgeBatch{}, fmt.Errorf("store.RunConnectorPurgeBatch: %w", err)
	}
	var remaining bool
	stats, err := s.runTopicTx(ctx, TopicTxConnectorPurge, func(t *topicTx) error {
		var err error
		remaining, err = runConnectorPurgeBatch(ctx, t, instance)
		return err
	})
	if err != nil {
		return ConnectorPurgeBatch{Tx: stats}, fmt.Errorf("store.RunConnectorPurgeBatch: %w", err)
	}
	return ConnectorPurgeBatch{Remaining: remaining, Tx: stats}, nil
}

// runConnectorPurgeBatch is one batch's body inside t.
func runConnectorPurgeBatch(ctx context.Context, t *topicTx, instance string) (remaining bool, err error) {
	var state string
	err = t.QueryRowContext(ctx, `SELECT state FROM connector_purges WHERE instance = ?`, instance).Scan(&state)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return false, ErrConnectorPurgeNotRunning
	case err != nil:
		return false, fmt.Errorf("read purge state: %w", err)
	case state != connectorPurgeRunning:
		return false, ErrConnectorPurgeNotRunning
	}
	b := purgeBatch{t: t, source: instance}
	err = t.QueryRowContext(ctx, `
		SELECT c.ref, c.native_id FROM connector_purge_conversations u
		JOIN conversations c ON c.ref = u.conversation_ref
		WHERE u.instance = ?
		ORDER BY u.conversation_ref
		LIMIT 1`, instance).Scan(&b.ref, &b.scope)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("read unfinished set: %w", err)
	}
	if err := b.readModels(ctx); err != nil {
		return false, err
	}
	if err := t.reserveVectors(0, b.modelCount()); err != nil {
		return false, err
	}
	finished, err := b.run(ctx)
	if err != nil || !finished {
		return true, err
	}
	if err := t.QueryRowContext(ctx,
		`SELECT EXISTS (SELECT 1 FROM connector_purge_conversations WHERE instance = ?)`, instance,
	).Scan(&remaining); err != nil {
		return false, fmt.Errorf("read unfinished set: %w", err)
	}
	return remaining, nil
}

// purgeBatch is one batch's conversation, model set and budget.
type purgeBatch struct {
	t *topicTx
	// source and scope are the conversation's items' and chunks' (source,
	// scope): the instance and the native conversation ID.
	source, scope string
	ref           string
	// models is the model set, each model once.
	models []string
	// inferTarget marks an upgrade in progress whose row records no
	// target (a legacy row): the target is judged from the vectors of the
	// entries the batch is about to admit (inferTargets).
	inferTarget bool
}

// readModels reads the batch's model set inside t: the active model, if
// any, and, only while an upgrade is in progress, its target. A target
// the row does not record is left to inferTargets.
func (b *purgeBatch) readModels(ctx context.Context) error {
	var active sql.NullString
	err := b.t.QueryRowContext(ctx, `SELECT value FROM service_metadata WHERE key = ?`, activeModelKey).Scan(&active)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("read active model: %w", err)
	}
	b.addModel(active.String)
	upgrading, err := availability.UpgradeInProgressTx(ctx, b.t.tx)
	if err != nil || !upgrading {
		return err
	}
	target, err := recordedUpgradeTarget(ctx, b.t)
	if err != nil {
		return err
	}
	if target == "" {
		b.inferTarget = true
		return nil
	}
	b.addModel(target)
	return nil
}

// addModel adds a model to the set, once.
func (b *purgeBatch) addModel(model string) {
	if model != "" && !slices.Contains(b.models, model) {
		b.models = append(b.models, model)
	}
}

// recordedUpgradeTarget reads, inside t, the target model the in-progress
// upgrade's row recorded at entry, and "" when it records none: a table
// created before the target was recorded, or a NULL target. Either is a
// legacy row, whose target is unknown, not absent (see the file comment).
// Reading never migrates.
func recordedUpgradeTarget(ctx context.Context, t *topicTx) (string, error) {
	var recorded bool
	if err := t.QueryRowContext(ctx,
		fmt.Sprintf("SELECT EXISTS (SELECT 1 FROM pragma_table_info('%s') WHERE name = ?)", availability.UpgradeStateTableName),
		availability.UpgradeStateColTargetModel,
	).Scan(&recorded); err != nil {
		return "", fmt.Errorf("read upgrade target: %w", err)
	}
	if !recorded {
		return "", nil
	}
	var target sql.NullString
	err := t.QueryRowContext(ctx, fmt.Sprintf("SELECT %s FROM %s WHERE %s = 1",
		availability.UpgradeStateColTargetModel, availability.UpgradeStateTableName, availability.UpgradeStateColID),
	).Scan(&target)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return "", fmt.Errorf("read upgrade target: %w", err)
	}
	return target.String, nil
}

// purgeRowKeysSQL reads the row keys vec0 holds for the entries whose
// row-key prefixes (embeddingRowKeyPrefix) the JSON array lists, from
// the row-key shadow table, embeddings_rowids, whose id column is unique
// and holds exactly the live row keys (TestVec0RowidsShadowTableMirrorsRowKeys).
// Each prefix ends in ':', so its keys are the range from the prefix up
// to, not including, the prefix with that ':' raised to ';': one range
// of the id index per entry. CROSS JOIN keeps the array the outer loop,
// so the table is never scanned. The column is qualified as r.id because
// json_each has an id column of its own.
const purgeRowKeysSQL = `
	SELECT r.id FROM json_each(?) AS p
	CROSS JOIN embeddings_rowids AS r
	WHERE r.id >= p.value
	  AND r.id < (substr(p.value, 1, length(p.value) - 1) || ';')`

// inferTargets, for a legacy upgrade row, adds to the set every model the
// items and chunks hold a vector under (see the file comment), and does
// nothing otherwise. The batch calls it on the entries it may admit
// before it admits any, and admits only entries it read the keys of. A
// grown set is recorded at once (TopicTxStats.VectorModels).
func (b *purgeBatch) inferTargets(ctx context.Context, items, chunks []int64) error {
	if !b.inferTarget || len(items)+len(chunks) == 0 {
		return nil
	}
	before := b.modelCount()
	prefixes := make([]string, 0, len(items)+len(chunks))
	for _, id := range items {
		prefixes = append(prefixes, embeddingRowKeyPrefix(EmbeddingKindItem, id))
	}
	for _, id := range chunks {
		prefixes = append(prefixes, embeddingRowKeyPrefix(EmbeddingKindChunk, id))
	}
	prefixesJSON, err := json.Marshal(prefixes)
	if err != nil {
		return fmt.Errorf("read vector keys: %w", err)
	}
	rows, err := b.t.QueryContext(ctx, purgeRowKeysSQL, string(prefixesJSON))
	if err != nil {
		return fmt.Errorf("read vector keys: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return fmt.Errorf("read vector keys: %w", err)
		}
		_, _, model, err := parseEmbeddingRowKey(key)
		if err != nil {
			return fmt.Errorf("read vector keys: %w", err)
		}
		b.addModel(model)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read vector keys: %w", err)
	}
	if b.modelCount() == before {
		return nil
	}
	return b.t.reserveVectors(0, b.modelCount())
}

func (b *purgeBatch) modelCount() int64 { return int64(len(b.models)) }

// rowsLeft is the row budget the batch has not used.
func (b *purgeBatch) rowsLeft() int64 { return TopicRowBudget - b.t.budgetRows }

// slotsLeft is the vector allowance the batch has not reserved.
func (b *purgeBatch) slotsLeft() int64 { return TopicVectorDeleteAllowance - b.t.stats.VectorsReserved }

// purgeChunkRows is the budget rows a chunk takes besides its vectors:
// its row and its FTS row.
const purgeChunkRows = 2

// entryCapacity is the most entries that fit rows budget rows and slots
// vector slots when each takes perEntry rows besides its vectors, and a
// vector slot and row per model of the set.
func (b *purgeBatch) entryCapacity(rows, slots, perEntry int64) int64 {
	m := b.modelCount()
	n := rows / (perEntry + m)
	if m > 0 {
		n = min(n, slots/m)
	}
	return max(n, 0)
}

// chunkCapacity is the most chunks the batch can still delete.
func (b *purgeBatch) chunkCapacity() int64 {
	return b.entryCapacity(b.rowsLeft(), b.slotsLeft(), purgeChunkRows)
}

// run runs the phases and reports whether the conversation is gone.
func (b *purgeBatch) run(ctx context.Context) (finished bool, err error) {
	if more, err := b.purgeMessages(ctx); err != nil || more {
		return false, err
	}
	for _, tail := range purgeTails {
		if more, err := b.drain(ctx, tail); err != nil || more {
			return false, err
		}
	}
	return b.finish(ctx)
}

// purgeItem is one candidate item and the rows that go with it.
type purgeItem struct {
	id int64
	// annotations is its annotation count, read up to one more than the
	// rows the batch has for items: a larger count cannot fit either way.
	annotations int64
	connector   int64 // its connector_items row: 0 or 1
}

// purgeItemRows is the budget rows an item takes besides its vectors,
// annotations and connector row: its row, its FTS row and its item-count
// trigger change.
const purgeItemRows = 3

// rows is the budget rows the item takes: its row, FTS row and item-count
// trigger change, its annotations and connector row, and a vector per
// model.
func (it purgeItem) rows(models int64) int64 {
	return purgeItemRows + it.annotations + it.connector + models
}

// purgeItemsSQL reads the conversation's next items, newest first, with
// each one's bounded annotation count and connector row.
const purgeItemsSQL = `
	SELECT i.id,
	       (SELECT COUNT(*) FROM (SELECT 1 FROM annotations a WHERE a.item_id = i.id LIMIT ?)),
	       EXISTS (SELECT 1 FROM connector_items ci WHERE ci.item_id = i.id)
	FROM items i
	WHERE i.source = ? AND i.scope = ?
	ORDER BY i.timestamp DESC, i.id DESC
	LIMIT ?`

// errPurgeNoProgress backstops the message phase: a batch that can admit
// no entry, not even one chunk, because one entry's vector slots under
// the model set pass the allowance (only a legacy upgrade's inferred
// models can make the set that large), or a head item that fits no batch
// with no annotation to delete first. The batch rolls back and fails
// rather than finish a conversation whose message data remains.
var errPurgeNoProgress = errors.New("purge batch found no work it could admit")

// purgeMessages runs the message-data phase (see the file comment) and
// reports whether message data may remain.
func (b *purgeBatch) purgeMessages(ctx context.Context) (more bool, err error) {
	limit := b.chunkCapacity()
	if limit == 0 {
		return false, errPurgeNoProgress
	}
	chunks, err := b.readChunkIDs(ctx, limit+1)
	if err != nil {
		return false, err
	}
	if int64(len(chunks)) > limit {
		// More chunks are stored than the batch can delete: it deletes
		// chunks only, which leaves no item unheld.
		return true, b.deleteChunks(ctx, chunks[:limit])
	}
	// chunks is every chunk stored under the conversation.
	m := b.modelCount()
	items, all, err := b.readItems(ctx,
		b.rowsLeft()-int64(len(chunks))*(purgeChunkRows+m), b.slotsLeft()-int64(len(chunks))*m)
	if err != nil {
		return false, err
	}
	ids := make([]int64, len(items))
	for i, it := range items {
		ids[i] = it.id
	}
	if err := b.inferTargets(ctx, ids, chunks); err != nil {
		return false, err
	}
	if b.modelCount() > m {
		// The set grew: the chunks may no longer fit together.
		if limit := b.chunkCapacity(); int64(len(chunks)) > limit {
			if limit == 0 {
				return false, errPurgeNoProgress
			}
			return true, b.deleteEntries(ctx, nil, chunks[:limit])
		}
		m = b.modelCount()
	}
	admitted := b.admit(items,
		b.rowsLeft()-int64(len(chunks))*(purgeChunkRows+m), b.slotsLeft()-int64(len(chunks))*m)
	switch {
	case len(admitted) > 0 || len(chunks) > 0:
		if err := b.deleteEntries(ctx, admitted, chunks); err != nil {
			return false, err
		}
		return !all || len(admitted) < len(items), nil
	case len(items) > 0:
		return true, b.split(ctx, items[0])
	case !all:
		return false, errPurgeNoProgress
	}
	return false, nil
}

// deleteChunks deletes chunks only, admitting as many of them as fit once
// any legacy target is inferred from them.
func (b *purgeBatch) deleteChunks(ctx context.Context, chunks []int64) error {
	if err := b.inferTargets(ctx, nil, chunks); err != nil {
		return err
	}
	limit := b.chunkCapacity()
	if limit == 0 {
		return errPurgeNoProgress
	}
	return b.deleteEntries(ctx, nil, chunks[:min(int64(len(chunks)), limit)])
}

// purgeChunkIDsSQL reads up to ? ids of the chunks stored under the
// conversation's (source, scope), from that index alone.
const purgeChunkIDsSQL = `SELECT id FROM chunks WHERE source = ? AND scope = ? LIMIT ?`

// readChunkIDs reads up to limit ids of the conversation's chunks
// (purgeChunkIDsSQL).
func (b *purgeBatch) readChunkIDs(ctx context.Context, limit int64) ([]int64, error) {
	rows, err := b.t.QueryContext(ctx, purgeChunkIDsSQL, b.source, b.scope, limit)
	if err != nil {
		return nil, fmt.Errorf("read chunks: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("read chunks: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read chunks: %w", err)
	}
	return ids, nil
}

// readItems reads the conversation's next items that could fit rows
// budget rows and slots vector slots. all reports that they are every
// item the conversation has left; with no room for one item it reads
// none and reports false. Reading stops at the first item that cannot
// fit beside those before it, which is kept so a head that fits no batch
// is split.
func (b *purgeBatch) readItems(ctx context.Context, rows, slots int64) (items []purgeItem, all bool, err error) {
	limit := b.entryCapacity(rows, slots, purgeItemRows)
	if limit == 0 {
		return nil, false, nil
	}
	m := b.modelCount()
	q, err := b.t.QueryContext(ctx, purgeItemsSQL, rows+1, b.source, b.scope, limit)
	if err != nil {
		return nil, false, fmt.Errorf("read items: %w", err)
	}
	defer func() { _ = q.Close() }()
	var need int64
	for q.Next() {
		var it purgeItem
		if err := q.Scan(&it.id, &it.annotations, &it.connector); err != nil {
			return nil, false, fmt.Errorf("read items: %w", err)
		}
		items = append(items, it)
		if need += it.rows(m); need > rows {
			return items, false, nil
		}
	}
	if err := q.Err(); err != nil {
		return nil, false, fmt.Errorf("read items: %w", err)
	}
	return items, int64(len(items)) < limit, nil
}

// admit takes items in order while each fits rows budget rows and slots
// vector slots beside those before it, and returns the ids admitted.
func (b *purgeBatch) admit(items []purgeItem, rows, slots int64) []int64 {
	m := b.modelCount()
	var ids []int64
	for _, it := range items {
		if it.rows(m) > rows || m > slots {
			break
		}
		rows -= it.rows(m)
		slots -= m
		ids = append(ids, it.id)
	}
	return ids
}

// split makes progress on a head item that fits no batch with its
// annotations, when the conversation stores no chunk: it deletes as many
// of the item's annotations as the budget allows.
func (b *purgeBatch) split(ctx context.Context, head purgeItem) error {
	if head.rows(b.modelCount()) <= b.rowsLeft() {
		return errPurgeNoProgress
	}
	n, err := b.t.execMessage(ctx, TopicTableAnnotations, TopicStmtDelete,
		`DELETE FROM annotations WHERE id IN (SELECT id FROM annotations WHERE item_id = ? LIMIT ?)`,
		head.id, b.rowsLeft())
	if err != nil {
		return fmt.Errorf("delete %s: %w", TopicTableAnnotations, err)
	}
	if n == 0 {
		return errPurgeNoProgress
	}
	return nil
}

// deleteEntries deletes the admitted items, with their annotations,
// connector rows, FTS rows and vectors, and the admitted chunks, with
// their FTS rows and vectors: one set statement per table, the vector
// slots reserved first. A batch calls it at most once. Sidecars go before
// their items, so no foreign-key cascade changes an unrecorded row, and
// the item-count trigger's changes are recorded after the item delete
// that fired them. The ids come from this batch's reads of the
// conversation, so the deletes go by id alone: a (source, scope) term
// would lead the planner to walk the conversation's whole index instead
// of looking each id up.
func (b *purgeBatch) deleteEntries(ctx context.Context, items, chunks []int64) error {
	if err := b.t.reserveVectors(int64(len(items)+len(chunks)), b.modelCount()); err != nil {
		return err
	}
	var count int64
	if len(items) > 0 {
		err := b.t.QueryRowContext(ctx,
			`SELECT n FROM item_conversation_counts WHERE source = ? AND scope = ?`, b.source, b.scope,
		).Scan(&count)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("read item count: %w", err)
		}
		itemsJSON := jsonIntArray(items)
		for _, sidecar := range []struct {
			table TopicTable
			q     string
		}{
			{TopicTableAnnotations, `DELETE FROM annotations WHERE item_id IN (SELECT value FROM json_each(?))`},
			{TopicTableConnectorItems, `DELETE FROM connector_items WHERE item_id IN (SELECT value FROM json_each(?))`},
		} {
			if _, err := b.t.execMessage(ctx, sidecar.table, TopicStmtDelete, sidecar.q, itemsJSON); err != nil {
				return fmt.Errorf("delete %s: %w", sidecar.table, err)
			}
		}
	}
	// Item FTS rows are keyed by the item's id and chunk rows by the
	// negated chunk id (chunks.go), so one statement deletes both.
	ftsRows := slices.Clone(items)
	for _, c := range chunks {
		ftsRows = append(ftsRows, -c)
	}
	if _, err := b.t.execMessage(ctx, TopicTableSearchFTS, TopicStmtDelete,
		`DELETE FROM search_fts WHERE rowid IN (SELECT value FROM json_each(?))`, jsonIntArray(ftsRows)); err != nil {
		return fmt.Errorf("delete %s: %w", TopicTableSearchFTS, err)
	}
	if err := b.deleteVectors(ctx, items, chunks); err != nil {
		return err
	}
	if len(chunks) > 0 {
		if _, err := b.t.execMessage(ctx, TopicTableChunks, TopicStmtDelete,
			`DELETE FROM chunks WHERE id IN (SELECT value FROM json_each(?))`, jsonIntArray(chunks)); err != nil {
			return fmt.Errorf("delete %s: %w", TopicTableChunks, err)
		}
	}
	if len(items) == 0 {
		return nil
	}
	n, err := b.t.execMessage(ctx, TopicTableItems, TopicStmtDelete,
		`DELETE FROM items WHERE id IN (SELECT value FROM json_each(?))`, jsonIntArray(items))
	if err != nil {
		return fmt.Errorf("delete %s: %w", TopicTableItems, err)
	}
	return b.recordItemCountChanges(n, count)
}

// recordItemCountChanges records what migration 010's delete trigger did
// for deleted items of the conversation whose count row read before held
// count: each deletion decrements the row, and the one that would take it
// to zero deletes it instead.
func (b *purgeBatch) recordItemCountChanges(deleted, count int64) error {
	updates, deletes := min(deleted, count), int64(0)
	if count > 0 && deleted >= count {
		updates, deletes = count-1, 1
	}
	if err := b.t.recordTriggered(TopicTableItemCounts, TopicStmtUpdate, updates); err != nil {
		return err
	}
	return b.t.recordTriggered(TopicTableItemCounts, TopicStmtDelete, deletes)
}

// deleteVectors point-deletes each entry's vector under each model of the
// set through one prepared statement, by derived row key.
func (b *purgeBatch) deleteVectors(ctx context.Context, items, chunks []int64) error {
	if len(b.models) == 0 || len(items)+len(chunks) == 0 {
		return nil
	}
	keys := make([]string, 0, (len(items)+len(chunks))*len(b.models))
	for _, model := range b.models {
		for _, id := range items {
			keys = append(keys, embeddingRowKey(EmbeddingKindItem, id, model))
		}
		for _, id := range chunks {
			keys = append(keys, embeddingRowKey(EmbeddingKindChunk, id, model))
		}
	}
	stmt, err := b.t.tx.PrepareContext(ctx, `DELETE FROM embeddings WHERE row_key = ?`)
	if err != nil {
		return fmt.Errorf("prepare vector delete: %w", err)
	}
	defer func() { _ = stmt.Close() }()
	_, err = b.t.deleteTopicVectorsPrepared(ctx, stmt, keys)
	return err
}

// purgeTail is a table of per-conversation rows a batch drains in bounded
// deletes before the conversation's last step.
type purgeTail struct {
	table TopicTable
	// del deletes at most ? rows of the conversation (?).
	del string
}

var purgeTails = []purgeTail{
	{TopicTableThreadState, `DELETE FROM connector_thread_state WHERE rowid IN
		(SELECT rowid FROM connector_thread_state WHERE conversation_ref = ? LIMIT ?)`},
	{TopicTableMemberships, `DELETE FROM memberships WHERE rowid IN
		(SELECT rowid FROM memberships WHERE conversation_ref = ? LIMIT ?)`},
}

// purgeFinalRows is the budget rows of a conversation's last step: its
// thread grouping generation, ingest state, membership snapshot and the
// conversation record.
const purgeFinalRows = 4

// drain deletes the tail's rows of the conversation within the budget,
// keeping room for the last step, and reports whether rows may remain.
func (b *purgeBatch) drain(ctx context.Context, tail purgeTail) (more bool, err error) {
	limit := b.rowsLeft() - purgeFinalRows
	if limit <= 0 {
		return true, nil
	}
	n, err := b.t.execMessage(ctx, tail.table, TopicStmtDelete, tail.del, b.ref, limit)
	if err != nil {
		return false, fmt.Errorf("delete %s: %w", tail.table, err)
	}
	return n == limit, nil
}

// finish deletes the conversation's last rows and the conversation, with
// its unfinished entry first for migration 022's foreign key, and reports
// false, changing nothing, when they do not fit the budget left.
func (b *purgeBatch) finish(ctx context.Context) (bool, error) {
	if b.rowsLeft() < purgeFinalRows {
		return false, nil
	}
	for _, step := range []struct {
		table TopicTable
		q     string
		arg   string
	}{
		{TopicTableServiceMetadata, `DELETE FROM service_metadata WHERE key = ?`, threadGroupingKey(b.source, b.scope)},
		{TopicTableIngestState, `DELETE FROM conversation_ingest_state WHERE conversation_ref = ?`, b.ref},
		{TopicTableMembershipSnapshots, `DELETE FROM membership_snapshots WHERE conversation_ref = ?`, b.ref},
	} {
		if _, err := b.t.execMessage(ctx, step.table, TopicStmtDelete, step.q, step.arg); err != nil {
			return false, fmt.Errorf("delete %s: %w", step.table, err)
		}
	}
	if _, err := b.t.execBookkeeping(ctx, TopicBookConnectorPurgeConversation, TopicStmtDelete,
		`DELETE FROM connector_purge_conversations WHERE instance = ? AND conversation_ref = ?`, b.source, b.ref); err != nil {
		return false, fmt.Errorf("delete unfinished entry: %w", err)
	}
	if _, err := b.t.execMessage(ctx, TopicTableConversations, TopicStmtDelete,
		`DELETE FROM conversations WHERE ref = ?`, b.ref); err != nil {
		return false, fmt.Errorf("delete %s: %w", TopicTableConversations, err)
	}
	return true, nil
}
