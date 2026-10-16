package store

// Topic vector-space primitives (SR-8.4, SR-8.1, SR-8.5). Design and pinned
// sqlite-vec v0.1.6 layout: docs/architecture/topics.md, "Vector space".
//
// Discovery uses a read-only snapshot; each spaced batch rechecks its own
// partition in its write transaction. A chunk deletion writes exactly two
// shadow rows by chunk id, only for an all-invalid older chunk, never the
// partition's newest or the table's highest chunk. A compaction batch moves at
// most TopicCompactionBatchLimit (64) vectors from the sparsest older chunk,
// only above the shared threshold, by vec0 point delete and insert with exact
// bytes, keys and typed partition values. Stale candidates roll back, including
// spacing bookkeeping. Vector-space discovery and mutation access no value or
// message table. The testkit-only slot reader reads numeric value identifiers
// to locate a Topic's vector slots. Store.Open's defensive-mode setting and
// vec_test.go's pins on the shipped SQLite WASM runtime are part of this
// contract; rework both before changing sqlite-vec.

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
	"slices"
	"strconv"
)

// TopicCompactionBatchLimit is SR-8.4's independent compaction ceiling. The
// measured hold at 64 moves leaves margin under TopicHoldLimit; 128 took
// 235 ms at p95. It is independent of the visible-commit inline vector limit.
const TopicCompactionBatchLimit = 64

// topicVectorShadowTables is the single access site for all four shadow names
// of the Topic vector table declared in migration 015, in its partition order.
func topicVectorShadowTables() (info, chunks, rowids, vectors string) {
	const table = "topic_vectors"
	return table + "_info", table + "_chunks", table + "_rowids", table + "_vector_chunks00"
}

type topicVectorSpaceSQL struct {
	anchor, allChunks, partitionChunks, ownerChunks string
	highestChunk, sourceRowids, sourceBlob          string
	sourceMapping, deleteChunk, deleteBlob          string
}

// topicVectorSpaceStatements shares SR-8.4's production statements with the
// package's plan assertions, including the batch-only guard and shadow deletes.
// Blob points deliberately use _rowid_ for the pinned layout's real row id.
func topicVectorSpaceStatements() topicVectorSpaceSQL {
	_, chunks, rowids, vectors := topicVectorShadowTables()
	scan := `SELECT chunk_id, size, partition00, partition01, validity FROM ` + chunks
	return topicVectorSpaceSQL{
		anchor:    `SELECT partition00, partition01 FROM ` + chunks + ` WHERE chunk_id = ?`,
		allChunks: scan + ` ORDER BY chunk_id`,
		partitionChunks: scan + ` WHERE partition00 IS ? AND typeof(partition00) = typeof(?)
			AND partition01 IS ? AND typeof(partition01) = typeof(?) ORDER BY chunk_id`,
		ownerChunks:   scan + ` WHERE partition00 IS ? AND typeof(partition00) = 'text' ORDER BY chunk_id`,
		highestChunk:  `SELECT max(chunk_id) FROM ` + chunks,
		sourceRowids:  `SELECT rowids FROM ` + chunks + ` WHERE chunk_id = ?`,
		sourceBlob:    `SELECT vectors FROM ` + vectors + ` WHERE _rowid_ = ?`,
		sourceMapping: `SELECT id, chunk_id, chunk_offset FROM ` + rowids + ` WHERE rowid = ?`,
		deleteChunk:   `DELETE FROM ` + chunks + ` WHERE chunk_id = ?`,
		deleteBlob:    `DELETE FROM ` + vectors + ` WHERE _rowid_ = ?`,
	}
}

// TopicPartitionOverCompactionThreshold is SR-8.4's strict slots > factor *
// valid + allowance test. Products are compared exactly, including at int64's
// limits, rather than rounding valid counts through floating point.
func TopicPartitionOverCompactionThreshold(slots, valid int64) bool {
	if slots <= TopicCompactionAllowance || valid < 0 {
		return false
	}
	return topicProductGreater(uint64(slots-TopicCompactionAllowance), 2,
		uint64(valid), uint64(2*TopicCompactionFactor))
}

// TopicPartitionWithinChunkBound is SR-8.4's chunks <= factor * valid /
// slots-per-chunk + 1 post-clean-up bound, with exact integer arithmetic.
func TopicPartitionWithinChunkBound(chunks, valid int64) bool {
	if chunks < 0 || valid < 0 {
		return false
	}
	return chunks <= 1 || !topicProductGreater(uint64(chunks-1), 2*TopicChunkSlots,
		uint64(valid), uint64(2*TopicCompactionFactor))
}

func topicProductGreater(a, b, c, d uint64) bool {
	ah, al := bits.Mul64(a, b)
	ch, cl := bits.Mul64(c, d)
	return ah > ch || ah == ch && al > cl
}

// TopicVectorPartition is an opaque numeric anchor into a partition. It holds
// no owner or model text, including when formatted or marshalled. A missing
// anchor means stale discovery; rediscovery supplies a current handle.
type TopicVectorPartition struct{ anchor int64 }

// TopicVectorSpaceCandidate is work found in a read snapshot. Kind is either
// TopicTxChunkDeletion or TopicTxCompaction. A compaction batch reselects the
// actual sparsest older chunk; ChunkID is only the discovery observation.
type TopicVectorSpaceCandidate struct {
	Partition TopicVectorPartition
	ChunkID   int64
	Kind      TopicTxKind
}

// TopicVectorSpaceOutcome distinguishes an applied batch from a candidate
// that no longer qualifies. The latter is successful and changes nothing,
// including the durable spacing record.
type TopicVectorSpaceOutcome string

const (
	TopicVectorSpaceApplied           TopicVectorSpaceOutcome = "applied"
	TopicVectorSpaceNoLongerQualifies TopicVectorSpaceOutcome = "no_longer_qualifies"
)

// TopicVectorSpaceResult contains numeric batch facts and its transaction
// record. SourceChunkID is the actual source selected in the write transaction.
// SourceEmptied lets the caller schedule its separate chunk-deletion batch.
type TopicVectorSpaceResult struct {
	Outcome       TopicVectorSpaceOutcome
	Moved         int64
	SourceChunkID int64
	SourceEmptied bool
	Stats         TopicTxStats
}

// ErrTopicVectorSpaceInvariant marks inconsistent sqlite-vec layout or slot
// facts. The whole batch rolls back; no error carries owner, model or key text.
var ErrTopicVectorSpaceInvariant = errors.New("sqlite-vec v0.1.6: Topic vector-space invariant violated")

var errTopicVectorSpaceInactive = errors.New("Topic vector-space candidate no longer qualifies")

// Keep the dependency and operation visible without echoing SQLite's error
// prose, which can contain vector keys. Unwrap retains programmatic causes.
type topicVectorSpaceError struct {
	op    string
	cause error
}

func (e *topicVectorSpaceError) Error() string {
	return "store." + e.op + ": sqlite-vec v0.1.6 vector-space operation failed"
}
func (e *topicVectorSpaceError) Unwrap() error { return e.cause }

type topicVectorChunk struct {
	id, slots, valid int64
	owner, model     any // database/sql's original SQL types, never string-coerced
	validity         []byte
}

type topicVectorPartitionFacts struct {
	newest, slots, valid int64
	emptyOlder           []topicVectorChunk
	sparsest             *topicVectorChunk
	overThreshold        bool
}

// classifyTopicVectorPartition implements SR-8.4 once: newest is the highest
// id; empty older chunks qualify for deletion; compaction selects the nonempty
// older chunk with fewest valid slots, then lowest id on a tie.
func classifyTopicVectorPartition(chunks []topicVectorChunk) topicVectorPartitionFacts {
	var f topicVectorPartitionFacts
	for _, c := range chunks {
		f.newest = max(f.newest, c.id)
		f.slots += c.slots
		f.valid += c.valid
	}
	for i := range chunks {
		c := &chunks[i]
		if c.id == f.newest {
			continue
		}
		if c.valid == 0 {
			f.emptyOlder = append(f.emptyOlder, *c)
		} else if f.sparsest == nil || c.valid < f.sparsest.valid ||
			c.valid == f.sparsest.valid && c.id < f.sparsest.id {
			f.sparsest = c
		}
	}
	f.overThreshold = TopicPartitionOverCompactionThreshold(f.slots, f.valid)
	return f
}

// readTopicVectorChunks reads chunk records only. A nil partition means all
// partitions; otherwise its anchor is resolved by indexed chunk id, followed
// by SR-8.1's approved per-partition chunks scan. IS plus typeof preserves SQL
// type identity, including NULL; re-inserts bind the original scanned values.
func readTopicVectorChunks(ctx context.Context, q rowQueryer, partition *TopicVectorPartition, ownerFilter string) ([]topicVectorChunk, error) {
	statements := topicVectorSpaceStatements()
	query := statements.allChunks
	var args []any
	if partition != nil {
		var owner, model any
		err := q.QueryRowContext(ctx, statements.anchor, partition.anchor).Scan(&owner, &model)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		query = statements.partitionChunks
		args = []any{owner, owner, model, model}
	} else if ownerFilter != "" {
		query = statements.ownerChunks
		args = []any{ownerFilter}
	}
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var chunks []topicVectorChunk
	for rows.Next() {
		var c topicVectorChunk
		if err := rows.Scan(&c.id, &c.slots, &c.owner, &c.model, &c.validity); err != nil {
			return nil, err
		}
		if c.id <= 0 || c.slots != TopicChunkSlots || len(c.validity) != TopicChunkSlots/8 {
			return nil, ErrTopicVectorSpaceInvariant
		}
		for _, b := range c.validity {
			c.valid += int64(bits.OnesCount8(b))
		}
		chunks = append(chunks, c)
	}
	return chunks, rows.Err()
}

// RunTopicChunkDeletion implements SR-8.4's one empty older chunk per spaced
// batch. A stale, absent, valid or newest chunk is a typed no-op, rolled back
// before spacing bookkeeping. Exactly two budgeted shadow rows are deleted.
func (s *Store) RunTopicChunkDeletion(ctx context.Context, candidate TopicVectorSpaceCandidate) (TopicVectorSpaceResult, error) {
	result := TopicVectorSpaceResult{}
	stats, err := s.runTopicTx(ctx, TopicTxChunkDeletion, func(t *topicTx) error {
		chunks, err := readTopicVectorChunks(ctx, t, &candidate.Partition, "")
		if err != nil {
			return err
		}
		f := classifyTopicVectorPartition(chunks)
		var source *topicVectorChunk
		for i := range f.emptyOlder {
			if f.emptyOlder[i].id == candidate.ChunkID {
				source = &f.emptyOlder[i]
				break
			}
		}
		if source == nil {
			return errTopicVectorSpaceInactive
		}
		statements := topicVectorSpaceStatements()
		var highest int64
		if err := t.QueryRowContext(ctx, statements.highestChunk).Scan(&highest); err != nil {
			return err
		}
		if source.id >= highest {
			return ErrTopicVectorSpaceInvariant
		}
		for _, query := range []string{statements.deleteChunk, statements.deleteBlob} {
			n, err := t.execVector(ctx, TopicStmtDelete, TopicVectorChunkDelete, query, source.id)
			if err != nil {
				return err
			}
			if n != 1 {
				return ErrTopicVectorSpaceInvariant
			}
		}
		t.noteChunkDeletion(TopicChunkDelete{ChunkID: source.id, ValidSlots: source.valid, NewestChunkID: f.newest})
		result.SourceChunkID, result.SourceEmptied = source.id, true
		return nil
	})
	return finishTopicVectorSpaceBatch("RunTopicChunkDeletion", result, stats, err)
}

// RunTopicCompactionBatch implements SR-8.4's bounded exact-byte rewrites. Its
// own transaction rechecks the threshold and chooses the actual sparsest older
// chunk, so discovery never supplies stale keys or vectors. It deletes no chunk
// and changes no value record or index. SourceEmptied requests a later deletion.
func (s *Store) RunTopicCompactionBatch(ctx context.Context, candidate TopicVectorSpaceCandidate) (TopicVectorSpaceResult, error) {
	result := TopicVectorSpaceResult{}
	stats, err := s.runTopicTx(ctx, TopicTxCompaction, func(t *topicTx) error {
		chunks, err := readTopicVectorChunks(ctx, t, &candidate.Partition, "")
		if err != nil {
			return err
		}
		f := classifyTopicVectorPartition(chunks)
		if !f.overThreshold || f.sparsest == nil {
			return errTopicVectorSpaceInactive
		}
		source := f.sparsest
		moves, err := readTopicVectorMoves(ctx, t, *source)
		if err != nil {
			return err
		}
		del, err := t.tx.PrepareContext(ctx, deleteTopicVectorSQL)
		if err != nil {
			return err
		}
		defer func() { _ = del.Close() }()
		ins, err := t.tx.PrepareContext(ctx, insertTopicVectorSQL)
		if err != nil {
			return err
		}
		defer func() { _ = ins.Close() }()
		for _, m := range moves {
			n, err := t.deleteTopicVectorsPrepared(ctx, del, []string{m.key})
			if err != nil {
				return err
			}
			if n != 1 {
				return ErrTopicVectorSpaceInvariant
			}
			n, err = t.execVectorPrepared(ctx, ins, TopicStmtInsert, TopicVectorInsert,
				m.key, source.owner, source.model, m.vector)
			if err != nil {
				return err
			}
			if n != 1 {
				return ErrTopicVectorSpaceInvariant
			}
		}
		t.noteCompaction(TopicCompaction{SourceChunkID: source.id, PartitionSlots: f.slots, PartitionValidVectors: f.valid})
		result.Moved, result.SourceChunkID = int64(len(moves)), source.id
		result.SourceEmptied = result.Moved == source.valid
		return nil
	})
	return finishTopicVectorSpaceBatch("RunTopicCompactionBatch", result, stats, err)
}

func finishTopicVectorSpaceBatch(op string, result TopicVectorSpaceResult, stats TopicTxStats, err error) (TopicVectorSpaceResult, error) {
	if errors.Is(err, errTopicVectorSpaceInactive) {
		return TopicVectorSpaceResult{Outcome: TopicVectorSpaceNoLongerQualifies, Stats: stats}, nil
	}
	if err != nil {
		return TopicVectorSpaceResult{Stats: stats}, &topicVectorSpaceError{op: op, cause: err}
	}
	result.Outcome, result.Stats = TopicVectorSpaceApplied, stats
	return result, nil
}

type topicVectorMove struct {
	key    string
	vector []byte
}

// Read the 4 MiB source vector blob once, then only valid slots' row-id records
// by primary key. Every slice is an exact byte view, never float-decoded. All
// keys are parsed and checked before any write or before closing this batch's
// write transaction, including the original chunk/offset mapping.
func readTopicVectorMoves(ctx context.Context, q rowQueryer, source topicVectorChunk) ([]topicVectorMove, error) {
	statements := topicVectorSpaceStatements()
	var ids, blob []byte
	if err := q.QueryRowContext(ctx, statements.sourceRowids, source.id).Scan(&ids); err != nil {
		return nil, err
	}
	if err := q.QueryRowContext(ctx, statements.sourceBlob, source.id).Scan(&blob); err != nil {
		return nil, err
	}
	if len(ids) != TopicChunkSlots*8 || len(blob) != TopicChunkSlots*EmbeddingDim*4 {
		return nil, ErrTopicVectorSpaceInvariant
	}
	model, ok := source.model.(string)
	if !ok {
		return nil, ErrTopicVectorSpaceInvariant
	}
	moves := make([]topicVectorMove, 0, min(source.valid, TopicCompactionBatchLimit))
	for offset := 0; offset < TopicChunkSlots && len(moves) < TopicCompactionBatchLimit; offset++ {
		if source.validity[offset/8]&(1<<uint(offset%8)) == 0 {
			continue
		}
		id := int64(binary.LittleEndian.Uint64(ids[offset*8 : (offset+1)*8]))
		if id <= 0 {
			return nil, ErrTopicVectorSpaceInvariant
		}
		var key string
		var chunkID, slot int64
		if err := q.QueryRowContext(ctx, statements.sourceMapping, id).Scan(&key, &chunkID, &slot); err != nil {
			return nil, err
		}
		number, keyModel, err := parseTopicVectorKey(key)
		if err != nil || keyModel != model || topicVectorKey(number, keyModel) != key || chunkID != source.id || slot != int64(offset) {
			return nil, ErrTopicVectorSpaceInvariant
		}
		start := offset * EmbeddingDim * 4
		moves = append(moves, topicVectorMove{key: key, vector: blob[start : start+EmbeddingDim*4]})
	}
	return moves, nil
}

// DiscoverTopicVectorSpace reads all Topic chunk records in one read-only
// snapshot, without a write lock, owner lease, vector blobs or value reads.
// Empty older chunks take priority; only partitions without those return a
// compaction candidate. Returned handles and facts contain no partition text.
func (s *Store) DiscoverTopicVectorSpace(ctx context.Context) ([]TopicVectorSpaceCandidate, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, &topicVectorSpaceError{op: "DiscoverTopicVectorSpace", cause: err}
	}
	defer func() { _ = tx.Rollback() }()
	chunks, err := readTopicVectorChunks(ctx, tx, nil, "")
	if err != nil {
		return nil, &topicVectorSpaceError{op: "DiscoverTopicVectorSpace", cause: err}
	}
	var deletions, compactions []TopicVectorSpaceCandidate
	for _, partition := range groupTopicVectorChunks(chunks) {
		f := classifyTopicVectorPartition(partition)
		handle := TopicVectorPartition{anchor: f.newest}
		for _, c := range f.emptyOlder {
			deletions = append(deletions, TopicVectorSpaceCandidate{Partition: handle, ChunkID: c.id, Kind: TopicTxChunkDeletion})
		}
		if len(f.emptyOlder) == 0 && f.overThreshold && f.sparsest != nil {
			compactions = append(compactions, TopicVectorSpaceCandidate{Partition: handle, ChunkID: f.sparsest.id, Kind: TopicTxCompaction})
		}
	}
	return append(deletions, compactions...), nil
}

// Group in first-chunk order, using SQL storage-class identity. Partition text
// stays internal; neither map keys nor chunk records escape through handles.
func groupTopicVectorChunks(chunks []topicVectorChunk) [][]topicVectorChunk {
	type key struct{ owner, model string }
	indexes := make(map[key]int)
	var groups [][]topicVectorChunk
	for _, c := range chunks {
		k := key{topicVectorSQLValueKey(c.owner), topicVectorSQLValueKey(c.model)}
		i, ok := indexes[k]
		if !ok {
			i = len(groups)
			indexes[k] = i
			groups = append(groups, nil)
		}
		groups[i] = append(groups[i], c)
	}
	return groups
}

func topicVectorSQLValueKey(v any) string {
	switch v := v.(type) {
	case nil:
		return "n"
	case string:
		return "t" + v
	case []byte:
		return "b" + string(v)
	case int64:
		return "i" + strconv.FormatInt(v, 10)
	case float64:
		return "r" + strconv.FormatUint(math.Float64bits(v), 16)
	default:
		panic("database/sql returned an unsupported SQLite storage class")
	}
}

// TopicVectorPartitionState is test-support metadata from chunk records only.
// It contains no owner, vector key, value or cursor. Model is the stored model
// text; a NULL model (not written by Topic paths) has an empty Model.
type TopicVectorPartitionState struct {
	Model            string
	Chunks           int64
	Slots            int64
	ValidVectors     int64
	NewestChunkID    int64
	EmptyOlderChunks int64
	OverThreshold    bool
}

// TopicVectorSpaceState is a test-support partition read and its shared
// SR-8.4 outstanding verdict: any empty older chunk or over-threshold partition.
type TopicVectorSpaceState struct {
	Partitions  []TopicVectorPartitionState
	Outstanding bool
}

// TestOnlyTopicVectorSpaceFromDir is test support for testkit only. It opens an
// existing database read-only, creates or migrates nothing, and takes no write
// lock or owner lease. An optional owner is resolved by the shared owner lookup
// in the same read snapshot. Missing/pre-Topics databases return no partitions.
// It reads no vector blobs, keys, values or message tables and returns no owner.
func TestOnlyTopicVectorSpaceFromDir(ctx context.Context, stateDir, owner string) (TopicVectorSpaceState, error) {
	var state TopicVectorSpaceState
	_, err := withReadOnlyDB(ctx, stateDir, func(ctx context.Context, db *sql.DB, version int) error {
		if version < topicSchemaVersion {
			return nil
		}
		tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()
		if owner != "" {
			if _, found, err := lookupTopicOwner(ctx, tx, owner); err != nil || !found {
				return err
			}
		}
		chunks, err := readTopicVectorChunks(ctx, tx, nil, owner)
		if err != nil {
			return err
		}
		for _, partition := range groupTopicVectorChunks(chunks) {
			f := classifyTopicVectorPartition(partition)
			model, _ := partition[0].model.(string)
			state.Partitions = append(state.Partitions, TopicVectorPartitionState{
				Model: model, Chunks: int64(len(partition)), Slots: f.slots, ValidVectors: f.valid,
				NewestChunkID: f.newest, EmptyOlderChunks: int64(len(f.emptyOlder)), OverThreshold: f.overThreshold,
			})
			state.Outstanding = state.Outstanding || len(f.emptyOlder) > 0 || f.overThreshold
		}
		return nil
	})
	if err != nil {
		return TopicVectorSpaceState{}, &topicVectorSpaceError{op: "TestOnlyTopicVectorSpaceFromDir", cause: err}
	}
	return state, nil
}

// TopicVectorSlot is test-support metadata for one physical vector. It holds
// only its chunk id and zero-based slot offset, never identifiers or text.
type TopicVectorSlot struct {
	ChunkID int64
	Offset  int64
}

// TestOnlyTopicVectorSlotsFromDir is test support used only by testkit. It
// reads one owner's live Topic by owner-local topicNumber, including live
// values still stored under merged sources. For each value's physical vector
// under model it returns a slot, whether or not the value records that model.
// Absent vectors are omitted; results are sorted by chunk id, then offset.
//
// The existing database is opened read-only: no creation, migration, write
// lock or owner lease. Owner, Topic, value numbers and derived-key shadow
// lookups share one read snapshot. Missing/pre-Topics databases and unknown
// owners or Topics return no slots. More than TopicValueReadBound live values
// returns ErrTopicReadBound, with no partial result. No vector blob, key text,
// value bytes or message table is read, and only numbers leave this reader.
func TestOnlyTopicVectorSlotsFromDir(ctx context.Context, stateDir, owner string, topicNumber int64, model string) ([]TopicVectorSlot, error) {
	var slots []TopicVectorSlot
	_, err := withReadOnlyDB(ctx, stateDir, func(ctx context.Context, db *sql.DB, version int) error {
		if version < topicSchemaVersion {
			return nil
		}
		tx, err := beginTopicRead(ctx, db)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()
		rec, found, err := lookupTopicOwner(ctx, tx, owner)
		if err != nil || !found {
			return err
		}
		var topicID, number int64
		err = tx.QueryRowContext(ctx, findLiveTopicByNumberSQL, rec.OwnerID, topicNumber).Scan(&topicID, &number)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		numbers, err := readTopicVectorSlotValues(ctx, tx, rec.OwnerID, topicID)
		if err != nil {
			return err
		}
		_, _, rowids, _ := topicVectorShadowTables()
		point, err := tx.PrepareContext(ctx, `SELECT chunk_id, chunk_offset FROM `+rowids+` WHERE id = ?`)
		if err != nil {
			return err
		}
		defer func() { _ = point.Close() }()
		for _, valueNumber := range numbers {
			var slot TopicVectorSlot
			err := point.QueryRowContext(ctx, topicVectorKey(valueNumber, model)).Scan(&slot.ChunkID, &slot.Offset)
			if errors.Is(err, sql.ErrNoRows) {
				continue
			}
			if err != nil {
				return err
			}
			if slot.ChunkID <= 0 || slot.Offset < 0 || slot.Offset >= TopicChunkSlots {
				return ErrTopicVectorSpaceInvariant
			}
			slots = append(slots, slot)
		}
		return nil
	})
	if err != nil {
		return nil, &topicVectorSpaceError{op: "TestOnlyTopicVectorSlotsFromDir", cause: err}
	}
	slices.SortFunc(slots, func(a, b TopicVectorSlot) int {
		if a.ChunkID != b.ChunkID {
			return cmp.Compare(a.ChunkID, b.ChunkID)
		}
		return cmp.Compare(a.Offset, b.Offset)
	})
	return slots, nil
}

const topicVectorSlotValuesSQL = `
	SELECT v.value_number FROM topic_values v
	JOIN topics tp ON tp.topic_id = v.topic_id AND tp.owner_id = v.owner_id
	WHERE v.owner_id = ? AND v.topic_id = ? AND ` + topicValueLiveSQL + ` LIMIT ?`

// Read only numeric value identifiers through each stored Topic's index.
// Close its stream before the caller issues any derived-key shadow points.
func readTopicVectorSlotValues(ctx context.Context, tx *sql.Tx, ownerID, topicID int64) ([]int64, error) {
	sources, err := topicStoredTopics(ctx, tx, ownerID, topicID)
	if err != nil {
		return nil, err
	}
	var numbers []int64
	var reads topicReadCounter
	for _, source := range sources {
		rows, err := tx.QueryContext(ctx, topicVectorSlotValuesSQL, ownerID, source, TopicValueReadBound-reads.n+1)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			if err := reads.charge(); err != nil {
				_ = rows.Close()
				return nil, err
			}
			var number int64
			if err := rows.Scan(&number); err != nil {
				_ = rows.Close()
				return nil, err
			}
			numbers = append(numbers, number)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
	}
	return numbers, nil
}
