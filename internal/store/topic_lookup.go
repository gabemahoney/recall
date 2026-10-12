package store

// The value hash, by-bytes lookups and the Topic vector primitives (SR-2.1,
// SR-8.1; Resolutions 41, 42 and 61; migration 015).
//
// # The value hash and by-bytes lookups
//
// TopicValueHash is the one function that computes the 64-bit FNV-1a hash
// stored with every value (topic_values.hash), written out here, unseeded
// and fixed: it is never changed in place, because a by-bytes lookup finds a
// value only through the hash it was stored with. A by-bytes lookup reads
// candidates through topic_values_by_hash with the owner in the same
// statement, compares the bytes of every candidate, charges every entry it
// reads to the read bound (TopicValueReadBound) and returns ErrTopicReadBound
// rather than read the 1,001st. The caller decides liveness by the definition
// in topic_live.go. A lookup takes the stored Topics to read as a list, so
// rows under a Topic merged into the named Topic can be added without
// changing its shape.
//
// The design is in docs/architecture/topics.md, section "The read bounds and
// the hash index".
//
// # Derived vector keys
//
// The vector table's primary key is derived from the value number and the
// model id: the value number in decimal, a colon, then the model id
// verbatim (topicVectorKey, the only site that builds a key;
// parseTopicVectorKey reverses it). The decimal number holds no colon, so
// the first colon ends it and the model id may hold any text: the format
// is injective, and every pass can name a value's vector of a model
// without reading the vector table.
//
// # Vector deletes and the vector cap
//
// vec0 (v0.1.6) answers a delete whose predicate is a key set or a
// partition filter by scanning the whole table (about 375 ms at 200,000
// rows and 0.6 s at 351,400, whatever the set's size; SRD "vec0 deletes
// at Topic scale"). Vector rows are therefore deleted only by primary
// key: deleteTopicVectors prepares one `DELETE ... WHERE vector_key = ?`
// and runs it once per derived key, and no key-set or partition-filtered
// vector delete exists anywhere in the store. vec0 reads a vector before
// deleting it, so a transaction deletes at most TopicVectorCap vectors
// that exist; an absent key is nearly free and does not count. A delete
// that would pass the cap returns ErrTopicVectorCap, which rolls the
// transaction back. vec0 reports rows affected for a virtual-table
// delete (1 for a present key, 0 for an absent one), which the count
// uses.
//
// A point delete cannot carry an owner predicate without losing its point
// plan. Owner scoping is met instead by deriving keys only from
// owner-scoped value reads: a caller deletes the vectors of values it
// read under its own owner. The insert names the owner and model as the
// vector's partition, so a vector lives in its owner's partition for its
// model.

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"

	sqlitevec "github.com/asg017/sqlite-vec-go-bindings/ncruces"
)

// FNV-1a, 64-bit.
const (
	topicHashOffset uint64 = 14695981039346656037
	topicHashPrime  uint64 = 1099511628211
)

// TopicValueHash is the fixed 64-bit hash stored with every Topic value.
func TopicValueHash(b []byte) int64 {
	h := topicHashOffset
	for _, c := range b {
		h ^= uint64(c)
		h *= topicHashPrime
	}
	return int64(h)
}

// topicValueMatch is one byte-equal row a by-bytes lookup found.
type topicValueMatch struct {
	ValueNumber int64
	// TopicID is the stored Topic the row was found under.
	TopicID  int64
	Position int64
	// The row facts liveness depends on.
	StagedBy    sql.NullInt64
	Removed     bool
	RemovedBy   sql.NullInt64
	Collapsed   bool
	CollapsedBy sql.NullInt64
}

// lookupByBytesSQL is the "by-bytes lookup (stored Topic, hash)" access
// path (schema_plan_test.go): topic_values_by_hash, with the owner in the
// statement. It is bounded by LIMIT to the reads the counter has left.
const lookupByBytesSQL = `
	SELECT value_number, position, staged_by, removed, removed_by,
	       collapsed, collapsed_by, bytes
	FROM topic_values WHERE owner_id = ? AND topic_id = ? AND hash = ?
	LIMIT ?`

// lookupTopicValuesByBytes finds, for each of values, the rows of ownerID
// stored under any of topicIDs whose bytes equal it: result[i] holds the
// matches of values[i]. Every entry read is charged to rc; the lookup
// returns ErrTopicReadBound as soon as the next read would pass the bound.
// q is a write transaction's topicTx or a read snapshot's transaction.
// Equal inputs share one read. Errors are unprefixed for the caller to
// wrap and never hold value bytes.
func lookupTopicValuesByBytes(ctx context.Context, q rowQueryer, rc *topicReadCounter,
	ownerID int64, topicIDs []int64, values [][]byte) ([][]topicValueMatch, error) {
	result := make([][]topicValueMatch, len(values))
	byHash := make(map[int64][]int, len(values))
	var order []int64
	for i, v := range values {
		if len(v) == 0 {
			continue // a stored value is never empty
		}
		h := TopicValueHash(v)
		if _, ok := byHash[h]; !ok {
			order = append(order, h)
		}
		byHash[h] = append(byHash[h], i)
	}
	for _, topicID := range topicIDs {
		for _, h := range order {
			if err := readByHash(ctx, q, rc, ownerID, topicID, h, values, byHash[h], result); err != nil {
				return nil, err
			}
		}
	}
	return result, nil
}

// readByHash reads the entries of one (stored Topic, hash) and compares
// their bytes with each of the inputs idx names.
func readByHash(ctx context.Context, q rowQueryer, rc *topicReadCounter, ownerID, topicID, hash int64,
	values [][]byte, idx []int, result [][]topicValueMatch) error {
	left := TopicValueReadBound - rc.n
	rows, err := q.QueryContext(ctx, lookupByBytesSQL, ownerID, topicID, hash, left+1)
	if err != nil {
		return fmt.Errorf("by-bytes lookup: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		if err := rc.charge(); err != nil {
			return err
		}
		m := topicValueMatch{TopicID: topicID}
		var stored []byte
		if err := rows.Scan(&m.ValueNumber, &m.Position, &m.StagedBy, &m.Removed, &m.RemovedBy,
			&m.Collapsed, &m.CollapsedBy, &stored); err != nil {
			return fmt.Errorf("by-bytes lookup: scan: %w", err)
		}
		for _, i := range idx {
			if bytes.Equal(stored, values[i]) {
				result[i] = append(result[i], m)
			}
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("by-bytes lookup: %w", err)
	}
	return nil
}

// largestLiveValueSQL is the "largest live value (stored Topic, byte
// length)" access path (schema_plan_test.go): the stored Topic's entries of
// topic_values_by_length from the largest down, with the owner in the
// statement, no sort. It carries the row facts liveness depends on. LIMIT
// bounds it to the reads the counter has left (args: owner, topic, limit).
const largestLiveValueSQL = `
	SELECT byte_length, value_number, position, staged_by, removed, removed_by,
	       collapsed, collapsed_by
	FROM topic_values WHERE owner_id = ? AND topic_id = ?
	ORDER BY byte_length DESC
	LIMIT ?`

// largestLiveTopicValue returns the byte length of the largest live value
// stored under topicID, a Topic of ownerID the caller resolved as live (the
// alias add's bound, SR-4.4). It reads the Topic's entries of
// topic_values_by_length from the largest down, skips every row that is no
// longer live (topicValueLive, the shared definition) and stops at the first
// live one. Every entry read is charged to rc, so it reads at most the
// TopicValueReadBound entries rc has left and never the one after: when they
// are used up without a live row it returns ErrTopicReadBound (a live Topic
// holds a live value, so a Topic with no more entries has none to skip past
// the bound). A Topic with no live value, after its last entry, gives 0.
// q is a write transaction's topicTx or a read snapshot's transaction.
// Errors are unprefixed for the caller to wrap and never hold value bytes.
func largestLiveTopicValue(ctx context.Context, q rowQueryer, rc *topicReadCounter, ownerID, topicID int64) (int64, error) {
	left := TopicValueReadBound - rc.n
	if left <= 0 {
		return 0, ErrTopicReadBound
	}
	rows, err := q.QueryContext(ctx, largestLiveValueSQL, ownerID, topicID, left)
	if err != nil {
		return 0, fmt.Errorf("largest live value: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var read int64
	for rows.Next() {
		if err := rc.charge(); err != nil {
			return 0, err
		}
		read++
		var length int64
		m := topicValueMatch{TopicID: topicID}
		if err := rows.Scan(&length, &m.ValueNumber, &m.Position, &m.StagedBy, &m.Removed, &m.RemovedBy,
			&m.Collapsed, &m.CollapsedBy); err != nil {
			return 0, fmt.Errorf("largest live value: scan: %w", err)
		}
		live, err := topicValueLive(ctx, q, ownerID, m, true)
		if err != nil {
			return 0, err
		}
		if live {
			return length, nil
		}
	}
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("largest live value: %w", err)
	}
	if read >= left {
		return 0, ErrTopicReadBound
	}
	return 0, nil
}

// topicVectorKey is the derived primary key of the vector of a value
// under a model, the only site that builds one.
func topicVectorKey(valueNumber int64, modelID string) string {
	return strconv.FormatInt(valueNumber, 10) + ":" + modelID
}

// parseTopicVectorKey reverses topicVectorKey.
func parseTopicVectorKey(key string) (valueNumber int64, modelID string, err error) {
	i := strings.IndexByte(key, ':')
	if i <= 0 || i == len(key)-1 {
		return 0, "", fmt.Errorf("malformed topic vector key")
	}
	valueNumber, err = strconv.ParseInt(key[:i], 10, 64)
	if err != nil || valueNumber <= 0 || strconv.FormatInt(valueNumber, 10) != key[:i] {
		return 0, "", fmt.Errorf("malformed topic vector key")
	}
	return valueNumber, key[i+1:], nil
}

// deleteTopicVectorSQL is the point-delete form: primary-key equality on
// one derived key, never a key set or a partition filter.
const deleteTopicVectorSQL = `DELETE FROM topic_vectors WHERE vector_key = ?`

// deleteTopicVectors deletes the vectors under keys, one prepared
// primary-key delete per key, and returns the vectors actually removed.
// It returns ErrTopicVectorCap, for the caller to roll back, when the
// transaction's removals would pass TopicVectorCap.
func (t *topicTx) deleteTopicVectors(ctx context.Context, keys []string) (removed int64, err error) {
	stmt, err := t.tx.PrepareContext(ctx, deleteTopicVectorSQL)
	if err != nil {
		return 0, fmt.Errorf("prepare vector delete: %w", err)
	}
	defer func() { _ = stmt.Close() }()
	for _, key := range keys {
		n, err := t.execVectorPrepared(ctx, stmt, TopicStmtDelete, TopicVectorPointDelete, key)
		if err != nil {
			return removed, fmt.Errorf("delete vector: %w", err)
		}
		removed += n
		t.stats.VectorsRemoved += n
		if t.stats.VectorsRemoved > TopicVectorCap {
			return removed, ErrTopicVectorCap
		}
	}
	return removed, nil
}

// insertTopicVectorSQL writes a vector under its derived key into its
// (owner, model) partition.
const insertTopicVectorSQL = `
	INSERT INTO topic_vectors (vector_key, owner, model_id, embedding) VALUES (?, ?, ?, ?)`

// insertTopicVector writes the vector of valueNumber under modelID into
// the (owner, modelID) partition. owner is the owner identity the
// partition is named by. A vector whose dimension is not EmbeddingDim is
// refused.
func (t *topicTx) insertTopicVector(ctx context.Context, owner, modelID string, valueNumber int64, vec []float32) error {
	if modelID == "" {
		return fmt.Errorf("insert vector: empty model id")
	}
	if len(vec) != EmbeddingDim {
		return fmt.Errorf("insert vector: vector has %d dims, want %d", len(vec), EmbeddingDim)
	}
	blob, err := sqlitevec.SerializeFloat32(vec)
	if err != nil {
		return fmt.Errorf("insert vector: serialize: %w", err)
	}
	if _, err := t.execVector(ctx, TopicStmtInsert, TopicVectorInsert, insertTopicVectorSQL,
		topicVectorKey(valueNumber, modelID), owner, modelID, blob); err != nil {
		return fmt.Errorf("insert vector: %w", err)
	}
	return nil
}
