package store

// The test-only seeding entry points (SR-16.1, SR-17.3). TEST ONLY: no
// production code calls anything in this file, and a grep of non-test
// files for the TestOnly names must find only their definitions.
//
// # Why they exist
//
// Later tests need Topics of production size (25,000-value Topics, a
// Topic of the most keys, hundreds of thousands of vectors) that no
// operation can write in test time, and states no operation can produce
// (replaced-model and stale vectors, a value stored under a chosen hash).
// A seeded state is nonetheless one the production writers could have
// produced, so the seeds keep every record the writers keep consistent:
//   - an owner created by a seed has its record and both lexical indexes,
//     as getOrCreateTopicOwner makes them;
//   - a Topic created by a seed has its owner-local number from the
//     owner's counter, its first key version from the one key-version
//     counter, its key rows, its key document in the owner's key index,
//     and counts the owner's usage (Topic and key bytes);
//   - seeded values take the Topic's next positions, advance its position
//     counter, and write their value rows and value-index rows, and the
//     Topic's live count and bytes and the owner's usage follow them.
// Recomputing usage, counts, bytes, positions, index rows and the key
// document from the rows therefore gives what the counters hold.
//
// # Limits
//
// A seed is exempt from batch spacing, because it is not production work.
// It stays within the row budget and the vector cap: every seed splits its
// work into transactions of the seeding kind, each committed before the
// next begins, with no spacing between them. A failure rolls back only
// the transaction it is in; earlier ones stay committed.
//
// A seed validates only what the store needs to stay consistent. It is no
// substitute for the checks the operations make (caps, key rules, size
// limits, liveness, conflicts), and a seed that breaks one of those is
// the caller's.
//
// # The key forms
//
// A seed takes each key's written and folded forms as inputs, so the store
// does no Unicode folding.
//
// # The vector forms
//
//   - Recorded (TestOnlySeedTopicVectors): writes a vector of a model and
//     records it on the value row as the embed worker's write does: the
//     row's vector model, the Topic's key version, and a first-outcome
//     phase number (the embedding state's current phase number unless the
//     seed names one, kept when the row already has one). It seeds a
//     value with a current vector.
//   - Not recorded (TestOnlySeedUnrecordedTopicVectors): writes a vector
//     of a model and leaves the value row unchanged. It seeds
//     replaced-model vectors and stale vectors of the current model.
//   - Re-seed (TestOnlyReseedTopicVectors): replaces a value's vector of a
//     model as the worker replaces one, by a point delete of the derived
//     key and an insert, leaving the value row unchanged. It seeds churn.
//
// Recorded and unrecorded seeds insert only, so a vector already under
// the key fails the insert; the re-seed form replaces. Every
// vector-table statement is a primary-key delete or an insert into the
// owner's partition for the model.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// TestOnlySeedTopicEmbeddingState replaces the whole embedding state record
// in one seeding transaction. Use it only for starting records that cannot be
// reached through production transitions, such as pass progress or a former
// model already removed from the list. The current model cannot be listed.
// Existing value rows and vectors are untouched. TEST ONLY.
func (s *Store) TestOnlySeedTopicEmbeddingState(ctx context.Context, state TopicEmbeddingState) (TopicTxStats, error) {
	if state.CurrentModel != "" && slices.Contains(state.ModelList, state.CurrentModel) {
		return TopicTxStats{}, errors.New("store.TestOnlySeedTopicEmbeddingState: current model must not be listed")
	}
	stats, err := s.runTopicTx(ctx, TopicTxSeeding, func(t *topicTx) error {
		return writeTopicEmbeddingState(ctx, t, state)
	})
	if err != nil {
		return stats, fmt.Errorf("store.TestOnlySeedTopicEmbeddingState: %w", err)
	}
	return stats, nil
}

// TestOnlySeedTopicKeyVersion gives an existing live Topic a fresh version
// from the global counter. TEST ONLY: it proves key-version conditions without
// changing keys, key documents, values or usage, and has no production caller.
func (s *Store) TestOnlySeedTopicKeyVersion(ctx context.Context, owner string, topicNumber int64) (int64, TopicTxStats, error) {
	var version int64
	stats, err := s.runTopicTx(ctx, TopicTxSeeding, func(t *topicTx) error {
		rec, found, err := lookupTopicOwner(ctx, t, owner)
		if err != nil {
			return err
		}
		if !found {
			return sql.ErrNoRows
		}
		var topicID, number int64
		if err := t.QueryRowContext(ctx, findLiveTopicByNumberSQL, rec.OwnerID, topicNumber).Scan(&topicID, &number); err != nil {
			return err
		}
		version, err = t.takeTopicKeyVersion(ctx)
		if err != nil {
			return err
		}
		_, err = t.execBookkeeping(ctx, TopicBookTopic, TopicStmtUpdate, setTopicKeyVersionSQL, version, topicID, rec.OwnerID)
		return err
	})
	if err != nil {
		return 0, stats, fmt.Errorf("store.TestOnlySeedTopicKeyVersion: %w", err)
	}
	return version, stats, nil
}

// Seeding batch sizes, each within the row budget and the vector cap.
const (
	// A value costs two budgeted rows (its value row and its index row);
	// the key document a first batch may write is bookkeeping and costs
	// none.
	seedValuesPerTx = TopicRowBudget / 2
	// A recorded vector costs two rows (its insert and its value-row
	// update).
	seedRecordedVectorsPerTx = 500
	// An unrecorded vector costs one row.
	seedUnrecordedVectorsPerTx = 500
	// A re-seed costs two rows (a delete and an insert) and removes up
	// to one vector.
	seedReseedVectorsPerTx = TopicVectorCap
)

// TopicSeedKey is one key of a seeded Topic, in written and folded form.
type TopicSeedKey struct {
	Written string
	Folded  string
}

// TopicSeedValue is one value to seed. Hash, when set, is stored in place
// of TopicValueHash(Bytes), so a test reaches the bytes comparison behind
// a hash match.
type TopicSeedValue struct {
	Bytes []byte
	Hash  *int64
}

// TopicSeed names what TestOnlySeedTopicValues writes: values into the
// Topic of an owner that Keys[0] names (found by its folded form). Keys
// beyond the first, and Keys of a Topic that exists, are used only when
// the Topic is created, in key order.
type TopicSeed struct {
	Owner  string
	Keys   []TopicSeedKey
	Values []TopicSeedValue
}

// TopicSeedResult is what a value seed reports. ValueNumbers are the
// internal numbers of the seeded values, in order, for the vector seeds.
type TopicSeedResult struct {
	ValueNumbers []int64
	// Transactions is the record of each seeding transaction, in order.
	Transactions []TopicTxStats
}

// TestOnlySeedTopicValues seeds seed.Values into their Topic, creating
// the owner (with its indexes) and the Topic (with its key rows and key
// document) when absent. TEST ONLY.
func (s *Store) TestOnlySeedTopicValues(ctx context.Context, seed TopicSeed) (TopicSeedResult, error) {
	var res TopicSeedResult
	if seed.Owner == "" {
		return res, fmt.Errorf("store.TestOnlySeedTopicValues: empty owner")
	}
	if len(seed.Keys) == 0 || seed.Keys[0].Written == "" || seed.Keys[0].Folded == "" {
		return res, fmt.Errorf("store.TestOnlySeedTopicValues: the first key names the Topic")
	}
	// An empty value list still creates the owner and the Topic.
	for start := 0; start == 0 || start < len(seed.Values); start += seedValuesPerTx {
		end := min(start+seedValuesPerTx, len(seed.Values))
		var nums []int64
		stats, err := s.runTopicTx(ctx, TopicTxSeeding, func(t *topicTx) error {
			var err error
			nums, err = seedValuesTx(ctx, t, seed, seed.Values[start:end])
			return err
		})
		res.Transactions = append(res.Transactions, stats)
		if err != nil {
			return res, fmt.Errorf("store.TestOnlySeedTopicValues: %w", err)
		}
		res.ValueNumbers = append(res.ValueNumbers, nums...)
	}
	return res, nil
}

// The seeds' statements that reach tables by key, named so the plan test
// (schema_plan_test.go) runs the production text.
const (
	// seedFindTopicSQL finds a live Topic of an owner by a folded key
	// (topic_keys_by_folded).
	seedFindTopicSQL = `
		SELECT t.topic_id, t.position_counter
		FROM topic_keys k JOIN topics t ON t.topic_id = k.topic_id AND t.owner_id = k.owner_id
		WHERE k.owner_id = ? AND k.folded = ? AND t.` + topicLiveCond
	// seedUpdateTopicCountsSQL advances a Topic's position counter, live
	// count and live bytes by the seeded values.
	seedUpdateTopicCountsSQL = `
		UPDATE topics SET position_counter = position_counter + ?, live_values = live_values + ?,
		       live_bytes = live_bytes + ?
		WHERE topic_id = ? AND owner_id = ?`
	// seedUpdateOwnerUsageSQL adds the seeded values to an owner's usage.
	seedUpdateOwnerUsageSQL = `
		UPDATE topic_owners SET values_used = values_used + ?, bytes_used = bytes_used + ?
		WHERE owner_id = ?`
	// seedRecordVectorsSQL records a vector of a model on the value rows
	// that a JSON list of value numbers names, as the embed worker does.
	// Live values use their visible Topic's version, including outstanding
	// merged sources. Non-live fixture rows retain the stored Topic's version.
	seedRecordVectorsSQL = `
		UPDATE topic_values AS v
		SET vector_model = ?,
		    vector_key_version = (
		        SELECT CASE WHEN ` + topicValueLiveSQL + ` THEN target.key_version ELSE tp.key_version END
		        FROM topics tp
		        LEFT JOIN topics target ON target.topic_id = ` + topicValueTopicSQL + ` AND target.owner_id = v.owner_id
		        WHERE tp.topic_id = v.topic_id AND tp.owner_id = v.owner_id),
		    first_outcome_phase = COALESCE(first_outcome_phase, ?)
		WHERE owner_id = ? AND value_number IN (SELECT value FROM json_each(?))`
	// seedResolveTopicValueNumberSQL probes one indexed stored position.
	// Placement's shared source offset maps the visible position to this one.
	seedResolveTopicValueNumberSQL = `
		SELECT v.value_number FROM topic_values v
		JOIN topics tp ON tp.topic_id = v.topic_id AND tp.owner_id = v.owner_id
		WHERE v.owner_id = ? AND v.topic_id = ? AND v.position = ? AND v.bytes = ? AND ` + topicValueLiveSQL
	// seedCountOwnedValuesSQL counts the value rows of an owner that a JSON
	// list of value numbers names.
	seedCountOwnedValuesSQL = `
		SELECT COUNT(*) FROM topic_values
		WHERE owner_id = ? AND value_number IN (SELECT value FROM json_each(?))`
)

// TestOnlyResolveTopicValueNumber resolves a live value from a ReadTopicGet
// result to its internal number for vector seeding. topicNumber and position
// are the visible Topic number and position, and value must match its bytes
// exactly. Shared liveness and placement include abandoned stage marks and
// outstanding merged sources. A missing or changed value returns an error
// wrapping sql.ErrNoRows. The lookup uses one read snapshot and never moves
// or cleans up rows. TEST ONLY.
func (s *Store) TestOnlyResolveTopicValueNumber(ctx context.Context, owner string, topicNumber, position int64, value []byte) (int64, error) {
	const op = "store.TestOnlyResolveTopicValueNumber"
	tx, err := beginTopicRead(ctx, s.db)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", op, err)
	}
	defer func() { _ = tx.Rollback() }()
	rec, found, err := lookupTopicOwner(ctx, tx, owner)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", op, err)
	}
	if !found {
		return 0, fmt.Errorf("%s: %w", op, sql.ErrNoRows)
	}
	var topicID, number int64
	if err := tx.QueryRowContext(ctx, findLiveTopicByNumberSQL, rec.OwnerID, topicNumber).Scan(&topicID, &number); err != nil {
		return 0, fmt.Errorf("%s: find topic: %w", op, err)
	}
	sources, err := topicValueSources(ctx, tx, rec.OwnerID, topicID)
	if err != nil {
		return 0, fmt.Errorf("%s: value sources: %w", op, err)
	}
	for _, source := range sources {
		var valueNumber int64
		err := tx.QueryRowContext(ctx, seedResolveTopicValueNumberSQL,
			rec.OwnerID, source.topicID, position-source.offset, value).Scan(&valueNumber)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return 0, fmt.Errorf("%s: value position: %w", op, err)
		}
		return valueNumber, nil
	}
	return 0, fmt.Errorf("%s: %w", op, sql.ErrNoRows)
}

// seedValuesTx is one value-seeding transaction.
func seedValuesTx(ctx context.Context, t *topicTx, seed TopicSeed, values []TopicSeedValue) ([]int64, error) {
	owner, _, err := t.getOrCreateTopicOwner(ctx, seed.Owner)
	if err != nil {
		return nil, err
	}
	names := topicIndexTables(owner.OwnerID)

	// The Topic: found by its first key's folded form, else created.
	var topicID, position int64
	err = t.QueryRowContext(ctx, seedFindTopicSQL,
		owner.OwnerID, seed.Keys[0].Folded).Scan(&topicID, &position)
	switch {
	case err == nil:
	case errors.Is(err, sql.ErrNoRows):
		topicID, err = seedCreateTopic(ctx, t, owner, names, seed.Keys)
		if err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("find topic: %w", err)
	}
	if len(values) == 0 {
		return nil, nil
	}

	// Value numbers come from the table's AUTOINCREMENT sequence, read
	// under the write lock, so a multi-row insert can name them and the
	// index rows can share them.
	var last int64
	if err := t.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(seq), 0) FROM sqlite_sequence WHERE name = 'topic_values'`).Scan(&last); err != nil {
		return nil, fmt.Errorf("read value counter: %w", err)
	}
	nums := make([]int64, len(values))
	var (
		vq, iq     strings.Builder
		vargs      = make([]any, 0, len(values)*7)
		iargs      = make([]any, 0, len(values)*2)
		totalBytes int64
	)
	vq.WriteString(`INSERT INTO topic_values (value_number, owner_id, topic_id, position, bytes, byte_length, hash) VALUES `)
	iq.WriteString(`INSERT INTO ` + names.Value + ` (rowid, text) VALUES `)
	for i, v := range values {
		nums[i] = last + int64(i) + 1
		h := TopicValueHash(v.Bytes)
		if v.Hash != nil {
			h = *v.Hash
		}
		if i > 0 {
			vq.WriteString(", ")
			iq.WriteString(", ")
		}
		vq.WriteString("(?, ?, ?, ?, ?, ?, ?)")
		iq.WriteString("(?, ?)")
		vargs = append(vargs, nums[i], owner.OwnerID, topicID, position+int64(i), v.Bytes, len(v.Bytes), h)
		iargs = append(iargs, nums[i], string(v.Bytes))
		totalBytes += int64(len(v.Bytes))
	}
	if _, err := t.execValues(ctx, TopicStmtInsert, vq.String(), vargs...); err != nil {
		return nil, fmt.Errorf("insert values: %w", err)
	}
	if _, err := t.execValueIndex(ctx, TopicStmtInsert, iq.String(), iargs...); err != nil {
		return nil, fmt.Errorf("insert value index rows: %w", err)
	}
	n := int64(len(values))
	if _, err := t.execBookkeeping(ctx, TopicBookTopic, TopicStmtUpdate, seedUpdateTopicCountsSQL,
		n, n, totalBytes, topicID, owner.OwnerID); err != nil {
		return nil, fmt.Errorf("update topic counts: %w", err)
	}
	if _, err := t.execBookkeeping(ctx, TopicBookOwner, TopicStmtUpdate, seedUpdateOwnerUsageSQL,
		n, totalBytes, owner.OwnerID); err != nil {
		return nil, fmt.Errorf("update owner usage: %w", err)
	}
	return nums, nil
}

// seedCreateTopic creates a live Topic with its key rows and key document
// and counts it in the owner's usage. It returns the Topic's internal
// number.
func seedCreateTopic(ctx context.Context, t *topicTx, owner topicOwnerRecord, names topicIndexNames, keys []TopicSeedKey) (int64, error) {
	if _, err := t.execBookkeeping(ctx, TopicBookTopic, TopicStmtUpdate,
		`UPDATE topic_key_version_counter SET last_value = last_value + 1 WHERE id = 1`); err != nil {
		return 0, fmt.Errorf("take key version: %w", err)
	}
	var version int64
	if err := t.QueryRowContext(ctx, `SELECT last_value FROM topic_key_version_counter WHERE id = 1`).Scan(&version); err != nil {
		return 0, fmt.Errorf("read key version: %w", err)
	}
	if _, err := t.execBookkeeping(ctx, TopicBookTopic, TopicStmtInsert, `
		INSERT INTO topics (owner_id, topic_number, state, key_version) VALUES (?, ?, 'live', ?)`,
		owner.OwnerID, owner.TopicCounter+1, version); err != nil {
		return 0, fmt.Errorf("create topic: %w", err)
	}
	topicID := t.lastInsertID
	var keyBytes int64
	written := make([]string, len(keys))
	for place, k := range keys {
		if k.Written == "" || k.Folded == "" {
			return 0, fmt.Errorf("empty key form")
		}
		if _, err := t.execBookkeeping(ctx, TopicBookKey, TopicStmtInsert, `
			INSERT INTO topic_keys (topic_id, owner_id, written, folded, place, key_bytes)
			VALUES (?, ?, ?, ?, ?, ?)`,
			topicID, owner.OwnerID, k.Written, k.Folded, place, len(k.Written)); err != nil {
			return 0, fmt.Errorf("create key row: %w", err)
		}
		keyBytes += int64(len(k.Written))
		written[place] = k.Written
	}
	if _, err := t.execKeyIndex(ctx, TopicStmtInsert,
		`INSERT INTO `+names.Key+` (rowid, text) VALUES (?, ?)`,
		topicID, strings.Join(written, "\n")); err != nil {
		return 0, fmt.Errorf("write key document: %w", err)
	}
	if _, err := t.execBookkeeping(ctx, TopicBookOwner, TopicStmtUpdate, `
		UPDATE topic_owners SET topic_counter = topic_counter + 1, topics_used = topics_used + 1,
		       bytes_used = bytes_used + ?
		WHERE owner_id = ?`, keyBytes, owner.OwnerID); err != nil {
		return 0, fmt.Errorf("update owner usage: %w", err)
	}
	return topicID, nil
}

// TopicVectorSeed names the vectors a vector seed writes: one vector of
// Model for each of ValueNumbers (as TopicSeedResult reports them), all
// values of Owner. Vector builds a value's vector (of EmbeddingDim floats)
// on demand, so a large seed never holds its vectors at once.
type TopicVectorSeed struct {
	Owner        string
	Model        string
	ValueNumbers []int64
	Vector       func(valueNumber int64) []float32
	// FirstOutcomePhase is the phase number a recorded seed gives a value
	// that has none; nil means the embedding state's current phase number.
	FirstOutcomePhase *int64
}

type vectorSeedForm int

const (
	seedVectorRecorded vectorSeedForm = iota
	seedVectorUnrecorded
	seedVectorReseed
)

// TestOnlySeedTopicVectors writes the vectors as the worker's write does,
// recording each on its value row. TEST ONLY.
func (s *Store) TestOnlySeedTopicVectors(ctx context.Context, in TopicVectorSeed) ([]TopicTxStats, error) {
	return s.seedVectors(ctx, in, seedVectorRecorded, seedRecordedVectorsPerTx)
}

// TestOnlySeedUnrecordedTopicVectors writes the vectors without recording
// them on their value rows. TEST ONLY.
func (s *Store) TestOnlySeedUnrecordedTopicVectors(ctx context.Context, in TopicVectorSeed) ([]TopicTxStats, error) {
	return s.seedVectors(ctx, in, seedVectorUnrecorded, seedUnrecordedVectorsPerTx)
}

// TestOnlyReseedTopicVectors replaces each value's vector of the model by
// a point delete of its derived key and an insert, leaving the value rows
// unchanged. TEST ONLY.
func (s *Store) TestOnlyReseedTopicVectors(ctx context.Context, in TopicVectorSeed) ([]TopicTxStats, error) {
	return s.seedVectors(ctx, in, seedVectorReseed, seedReseedVectorsPerTx)
}

func (s *Store) seedVectors(ctx context.Context, in TopicVectorSeed, form vectorSeedForm, perTx int) ([]TopicTxStats, error) {
	const op = "store.TestOnlySeedTopicVectors"
	if in.Owner == "" || in.Model == "" || in.Vector == nil {
		return nil, fmt.Errorf("%s: owner, model and vector function are required", op)
	}
	var all []TopicTxStats
	for start := 0; start < len(in.ValueNumbers); start += perTx {
		batch := in.ValueNumbers[start:min(start+perTx, len(in.ValueNumbers))]
		stats, err := s.runTopicTx(ctx, TopicTxSeeding, func(t *topicTx) error {
			return seedVectorsTx(ctx, t, in, form, batch)
		})
		all = append(all, stats)
		if err != nil {
			return all, fmt.Errorf("%s: %w", op, err)
		}
	}
	return all, nil
}

// seedVectorsTx is one vector-seeding transaction.
func seedVectorsTx(ctx context.Context, t *topicTx, in TopicVectorSeed, form vectorSeedForm, batch []int64) error {
	owner, found, err := lookupTopicOwner(ctx, t, in.Owner)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("owner has no record")
	}
	nums, err := json.Marshal(batch)
	if err != nil {
		return fmt.Errorf("encode value numbers: %w", err)
	}
	if form == seedVectorRecorded {
		phase := in.FirstOutcomePhase
		if phase == nil {
			var p int64
			if err := t.QueryRowContext(ctx, `SELECT phase_number FROM topic_embedding_state WHERE id = 1`).Scan(&p); err != nil {
				return fmt.Errorf("read phase number: %w", err)
			}
			phase = &p
		}
		n, err := t.execValues(ctx, TopicStmtUpdate, seedRecordVectorsSQL,
			in.Model, *phase, owner.OwnerID, string(nums))
		if err != nil {
			return fmt.Errorf("record vectors on value rows: %w", err)
		}
		if n != int64(len(batch)) {
			return fmt.Errorf("a seeded value is not one of the owner's values")
		}
	} else {
		var n int64
		if err := t.QueryRowContext(ctx, seedCountOwnedValuesSQL,
			owner.OwnerID, string(nums)).Scan(&n); err != nil {
			return fmt.Errorf("check value ownership: %w", err)
		}
		if n != int64(len(batch)) {
			return fmt.Errorf("a seeded value is not one of the owner's values")
		}
	}
	// Every form reads each of the batch's value rows once (the update or
	// the count), so every form charges the read counter one per value.
	for range batch {
		if err := t.reads.charge(); err != nil {
			return err
		}
	}
	if form == seedVectorReseed {
		keys := make([]string, len(batch))
		for i, v := range batch {
			keys[i] = topicVectorKey(v, in.Model)
		}
		if _, err := t.deleteTopicVectors(ctx, keys); err != nil {
			return err
		}
	}
	for _, v := range batch {
		if err := t.insertTopicVector(ctx, in.Owner, in.Model, v, in.Vector(v)); err != nil {
			return err
		}
	}
	return nil
}

// TestOnlyReconcileTopicAwaitingPurge repairs the counter after a test fixture
// manually creates once-live non-live rows. Call it only after manual seeding,
// never to repair or verify a production operation's upkeep. TEST ONLY.
func (s *Store) TestOnlyReconcileTopicAwaitingPurge(ctx context.Context, owner string) (TopicTxStats, error) {
	return s.runTopicTx(ctx, TopicTxSeeding, func(t *topicTx) error {
		rec, found, err := lookupTopicOwner(ctx, t, owner)
		if err != nil || !found {
			return err
		}
		var count int64
		if err := t.QueryRowContext(ctx, topicRecomputeAwaitingPurgeSQL, rec.OwnerID).Scan(&count); err != nil {
			return fmt.Errorf("recompute seeded awaiting-purge count: %w", err)
		}
		_, err = t.execBookkeeping(ctx, TopicBookOwner, TopicStmtUpdate,
			`UPDATE topic_owners SET awaiting_purge = ? WHERE owner_id = ?`, count, rec.OwnerID)
		return err
	})
}
