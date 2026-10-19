package store

// Topic vector passes (SR-11.2, SR-11.5; Resolution 60) walk all owners'
// value rows, live or not, by the primary key. Each batch reads at most
// TopicValueReadBound rows and writes its last completed row as progress in
// the same spaced transaction as its point deletes. Deletion may commit an
// unfinished row; its remaining obsolete vectors are retried before any later
// row. No pass changes value/index placement, keys, usage or awaiting-purge
// counts. Runtime wiring is separate.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"
)

// Leave room for the vector cap even if every covered row needs its vector
// record cleared. Reads have their own small allowance: stale-pass rows that
// record the current model require no deletion, so they can advance faster
// without admitting more vec0 work or reading rows left for the next batch.
const topicPassBatchRows = min(TopicValueReadBound, TopicRowBudget-TopicVectorCap, TopicVectorCap, 64)

// Stop scheduling more pass work halfway through the hold allowance, leaving
// the rest for the record/progress updates and commit. Like the transaction's
// LockHold measurement, this uses monotonic elapsed time, not the spacing
// clock. A single database operation cannot be preempted by this allowance.
const topicPassWorkHoldLimit = TopicHoldLimit / 2

const (
	selectTopicPassValuesSQL = `SELECT value_number, vector_model FROM topic_values
		WHERE value_number > ? ORDER BY value_number LIMIT ?`
	// Numbers are selected under the same write lock. One JSON array carries
	// exactly the rows whose recorded listed-model key was deleted, including
	// an unfinished row, across all owners.
	clearTopicPassRecordsSQL = `UPDATE topic_values SET vector_model = NULL,
		vector_key_version = NULL,
		first_outcome_phase = CASE WHEN failed = 0 THEN NULL ELSE first_outcome_phase END
		WHERE value_number IN (SELECT value FROM json_each(?))`
	writeTopicDeletionProgressSQL = `UPDATE topic_embedding_state SET deletion_pass_progress = ? WHERE id = 1`
	writeTopicStaleProgressSQL    = `UPDATE topic_embedding_state SET stale_pass_progress = ? WHERE id = 1`
	topicVectorExistsSQL          = `SELECT EXISTS (SELECT 1 FROM topic_vectors WHERE vector_key = ?)`
)

// Enumerate only existing requested keys in their indexed binary order. The
// unary + keeps the IN membership test from replacing the ID range seek with
// one index probe per requested (possibly absent) model. The pinned vec0
// mapping contains exactly the keys in the vector table; it is read only.
// LIMIT bounds retained keys, including one key proving a row is unfinished.
func topicPassExistingKeysSQL() string {
	_, _, rowids, _ := topicVectorShadowTables()
	return `SELECT id FROM ` + rowids + `
		WHERE id >= ? AND id <= ? AND +id IN (SELECT value FROM json_each(?))
		ORDER BY id LIMIT ?`
}

var errTopicPassInactive = errors.New("topic vector pass inactive")

// TopicPassBatch contains only outcomes and counts suitable for worker logs.
// DidWork includes an unfinished row's deletes, progress and final state
// writes; RowsCovered counts only completed rows. Ended means this batch
// made the pass's final write. Guarded no-ops return the zero value.
type TopicPassBatch struct {
	DidWork        bool
	Ended          bool
	RowsCovered    int64
	VectorsRemoved int64
	RecordsCleared int64
}

// RunTopicVectorDeletionBatch runs after the re-embed phase's steady commit.
// It acts only in steady state: clearing first outcomes during either upgrade
// phase would change derived backlog membership. It point-deletes the listed
// models' vectors and clears their records with one value-table set UPDATE,
// preserving failed rows' first outcomes. An oversized row spans bounded
// batches: each clears a deleted vector's record atomically, while progress
// stays at the preceding completed row. A retry or restart revisits the
// unfinished row first; absent keys cost nothing and are never counted twice.
// A final batch finding no later row clears the list and only its own progress
// in one singleton UPDATE. Any model addition discards progress under the same
// lock, so this end cannot remove a model added after the covering pass began.
// No identifiers leave this API.
func (s *Store) RunTopicVectorDeletionBatch(ctx context.Context) (TopicPassBatch, error) {
	return s.runTopicPassBatch(ctx, TopicTxVectorPass)
}

// RunTopicStaleVectorBatch point-deletes current-model vectors only for rows
// that do not record that model. The record read and delete share one write
// transaction, so an embed worker's recorded vector cannot be lost. It runs
// with a note in steady or Topic re-embed state, never during message upgrade;
// unlike deletion it never writes value rows or changes backlog membership.
// Its final empty batch clears the note and discards both progress positions
// through the shared rule. Clearing the note lets cross-Topic KNN return to
// partition-only reads when awaiting-purge is zero.
func (s *Store) RunTopicStaleVectorBatch(ctx context.Context) (TopicPassBatch, error) {
	return s.runTopicPassBatch(ctx, TopicTxStalePass)
}

type topicPassValue struct {
	number int64
	model  string
}

func (s *Store) runTopicPassBatch(ctx context.Context, kind TopicTxKind) (TopicPassBatch, error) {
	var out TopicPassBatch
	_, err := s.runTopicTx(ctx, kind, func(t *topicTx) error {
		state, err := ReadTopicEmbeddingState(ctx, t)
		if err != nil {
			return err
		}
		progress, models := state.DeletionPassProgress, state.ModelList
		if kind == TopicTxVectorPass {
			if state.Phase != TopicPhaseSteady || len(models) == 0 {
				return errTopicPassInactive
			}
			if slices.Contains(models, state.CurrentModel) {
				return errors.New("current Topic model is listed for vector deletion")
			}
		} else {
			if state.Phase == TopicPhaseMessageUpgrade || state.StaleVectorModel == "" {
				return errTopicPassInactive
			}
			if state.CurrentModel == "" || state.StaleVectorModel != state.CurrentModel {
				return errors.New("stale Topic vector note does not match current model")
			}
			progress, models = state.StalePassProgress, []string{state.CurrentModel}
		}
		values, err := readTopicPassValues(ctx, t, progress, state.CurrentModel, kind, len(models))
		if err != nil {
			return err
		}
		if len(values) == 0 {
			if kind == TopicTxVectorPass {
				state.ModelList, state.DeletionPassProgress = []string{}, nil
			} else {
				state.StaleVectorModel = ""
				state.discardPassProgress()
			}
			if err := writeTopicEmbeddingState(ctx, t, state); err != nil {
				return err
			}
			out.DidWork, out.Ended = true, true
			return nil
		}
		stmt, err := t.tx.PrepareContext(ctx, deleteTopicVectorSQL)
		if err != nil {
			return fmt.Errorf("prepare pass vector delete: %w", err)
		}
		defer func() { _ = stmt.Close() }()
		var cleared []int64
		var last int64
		for _, v := range values {
			var keys []string
			if kind == TopicTxVectorPass || v.model != state.CurrentModel {
				keys = topicPurgeVectorKeys([]int64{v.number}, topicModels{Listed: models})
			}
			// Small key lists need no admission read. Large, possibly sparse
			// lists use an indexed range of existing keys rather than a SQL
			// call for every absent model.
			admitted, n, err := deleteTopicPassVectors(ctx, t, stmt, keys)
			if err != nil {
				return err
			}
			out.VectorsRemoved += n
			// An obsolete record is cleared in the same transaction as its
			// key's delete, even when other vectors keep this row unfinished.
			if kind == TopicTxVectorPass && slices.Contains(keys[:admitted], topicVectorKey(v.number, v.model)) {
				cleared = append(cleared, v.number)
			}
			if admitted < len(keys) {
				// Keep progress before this row and never start a later one.
				break
			}
			out.RowsCovered++
			last = v.number
			if time.Since(t.lockedAt) >= topicPassWorkHoldLimit {
				break
			}
		}
		if len(cleared) != 0 {
			arg, err := topicNumbersJSON(cleared)
			if err != nil {
				return err
			}
			out.RecordsCleared, err = t.execValues(ctx, TopicStmtUpdate, clearTopicPassRecordsSQL, arg)
			if err != nil {
				return err
			}
		}
		if out.RowsCovered != 0 {
			if err := writeTopicPassProgress(ctx, t, kind, last); err != nil {
				return err
			}
		}
		out.DidWork = true
		return nil
	})
	if errors.Is(err, errTopicPassInactive) {
		// Rollback prevents even the runner's durable spacing-end write.
		return TopicPassBatch{}, nil
	}
	if err != nil {
		return TopicPassBatch{}, fmt.Errorf("store.runTopicPassBatch: %w", err)
	}
	return out, nil
}

// readTopicPassValues bounds the actual primary-key walk before any deletes.
// Retaining this small slice closes the read cursor before mutating vec0.
func readTopicPassValues(ctx context.Context, t *topicTx, progress *int64, current string, kind TopicTxKind, models int) ([]topicPassValue, error) {
	var after int64
	if progress != nil {
		after = *progress
	}
	rows, err := t.QueryContext(ctx, selectTopicPassValuesSQL, after, min(topicPassBatchRows, TopicValueReadBound-t.reads.n))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []topicPassValue
	var possibleDeletes int
	for rows.Next() {
		if err := t.reads.charge(); err != nil {
			return nil, err
		}
		var v topicPassValue
		var model sql.NullString
		if err := rows.Scan(&v.number, &model); err != nil {
			return nil, err
		}
		v.model = model.String
		out = append(out, v)
		if kind == TopicTxVectorPass || v.model != current {
			possibleDeletes += models
		}
		// Do not prefetch rows that a full deletion allowance would leave
		// unfinished. One oversized value still enters the partial-row path.
		if possibleDeletes >= topicVectorDeleteBatchLimit {
			break
		}
	}
	return out, rows.Err()
}

// writeTopicPassProgress changes only this pass's position, within its batch.
func writeTopicPassProgress(ctx context.Context, t *topicTx, kind TopicTxKind, last int64) error {
	query := writeTopicDeletionProgressSQL
	if kind == TopicTxStalePass {
		query = writeTopicStaleProgressSQL
	}
	_, err := t.execBookkeeping(ctx, TopicBookEmbeddingState, TopicStmtUpdate, query, last)
	return err
}

// deleteTopicPassVectors sorts the derived keys and deletes a prefix within
// both operating allowances. Large lists are filtered to existing keys by one
// indexed read, so an unbounded absent prefix schedules no per-key SQL calls.
// Attempt at least one existing deletion or complete the prefix: stopping
// after only absent keys could repeatedly revisit them without progress.
// The caller uses the same sorted slice to clear only records in the returned
// prefix and keeps an unfinished row ahead of all later rows.
func deleteTopicPassVectors(ctx context.Context, t *topicTx, stmt *sql.Stmt, keys []string) (int, int64, error) {
	slices.Sort(keys)
	remaining := int64(min(topicVectorDeleteBatchLimit, TopicVectorCap)) - t.stats.VectorsRemoved
	deletes := keys
	if int64(len(keys)) > remaining {
		var err error
		deletes, err = readTopicPassExistingKeys(ctx, t, keys, remaining+1)
		if err != nil {
			return 0, 0, err
		}
	}
	var removed int64
	for i, key := range deletes {
		if int64(i) >= remaining || removed > 0 && time.Since(t.lockedAt) >= topicPassWorkHoldLimit {
			// Keys preceding this existing key are either already deleted or
			// absent. They can be included in the completed prefix for free.
			at, _ := slices.BinarySearch(keys, key)
			return at, removed, nil
		}
		n, err := t.deleteTopicVectorsPrepared(ctx, stmt, deletes[i:i+1])
		if err != nil {
			return 0, 0, err
		}
		removed += n
	}
	return len(keys), removed, nil
}

// readTopicPassExistingKeys closes its bounded cursor before vec0 mutation.
// Absent requested keys require no returned row and no subsequent point delete.
// Model-list parsing and a single SQL operation cannot be preempted by the
// elapsed-work guard, but neither causes an unbounded sequence of SQL calls.
func readTopicPassExistingKeys(ctx context.Context, t *topicTx, keys []string, limit int64) ([]string, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	if len(keys) == 1 {
		var found bool
		if err := t.QueryRowContext(ctx, topicVectorExistsSQL, keys[0]).Scan(&found); err != nil {
			return nil, err
		}
		if found {
			return keys, nil
		}
		return nil, nil
	}
	arg, err := json.Marshal(keys)
	if err != nil {
		return nil, err
	}
	rows, err := t.QueryContext(ctx, topicPassExistingKeysSQL(), keys[0], keys[len(keys)-1], string(arg), limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var existing []string
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, err
		}
		existing = append(existing, key)
	}
	return existing, rows.Err()
}

// TestOnlyTopicVectorCountFromDir is test support for testkit and store tests
// only. It counts one model's existing vectors across owners, without exposing
// identifiers. The handle is read-only, never creates or migrates, and does
// not take the write lock. A missing or pre-Topics database returns zero.
func TestOnlyTopicVectorCountFromDir(ctx context.Context, stateDir, model string) (int64, error) {
	var count int64
	_, err := withReadOnlyDB(ctx, stateDir, func(ctx context.Context, db *sql.DB, version int) error {
		if version < topicSchemaVersion {
			return nil
		}
		return db.QueryRowContext(ctx, `SELECT count(*) FROM topic_vectors WHERE model_id = ?`, model).Scan(&count)
	})
	if err != nil {
		return 0, fmt.Errorf("store.TestOnlyTopicVectorCountFromDir: %w", err)
	}
	return count, nil
}

// TestOnlyTopicMissingVectorCountFromDir is test support for testkit and store
// tests only. In one read-only snapshot it counts value rows recording a model
// whose derived vector key is absent, across all owners and liveness states.
// It retains no full-table slice, never takes a write lock, creates or migrates
// nothing, and returns zero for a missing or pre-Topics database.
// The pinned sqlite-vec row-id mapping provides indexed key existence without
// materializing embeddings or making a separate WASM query for every value.
func TestOnlyTopicMissingVectorCountFromDir(ctx context.Context, stateDir string) (int64, error) {
	var count int64
	_, err := withReadOnlyDB(ctx, stateDir, func(ctx context.Context, db *sql.DB, version int) error {
		if version < topicSchemaVersion {
			return nil
		}
		tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()
		return tx.QueryRowContext(ctx, testOnlyTopicMissingVectorCountSQL()).Scan(&count)
	})
	if err != nil {
		return 0, fmt.Errorf("store.TestOnlyTopicMissingVectorCountFromDir: %w", err)
	}
	return count, nil
}

// Test-only diagnostic: the SQL key expression matches topicVectorKey. The
// regression compares the recorded model's exact key, including colon-bearing
// model IDs, for live and no-longer-live values alike.
func testOnlyTopicMissingVectorCountSQL() string {
	_, _, rowids, _ := topicVectorShadowTables()
	return `SELECT count(*) FROM topic_values v
		WHERE v.vector_model IS NOT NULL AND NOT EXISTS (
			SELECT 1 FROM ` + rowids + ` r
			WHERE r.id = CAST(v.value_number AS TEXT) || ':' || v.vector_model)`
}
