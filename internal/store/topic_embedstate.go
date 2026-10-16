package store

// The Topic embedding state singleton (SR-8.4, SR-11.1, SR-11.2) holds the
// current model, phase and phase/start numbers, model list, stale-vector note
// and both vector-pass progress positions. Its writes record normal starts,
// upgrade starts, superseding upgrades, phase starts and abandoned upgrades.
// The current model is never listed. Each change is one write of the singleton
// and writes no value row: the re-embed backlog is derived from phase numbers.
// Switching models discards pass progress and sets the note exactly when the
// incoming model was listed. Starting the re-embed phase preserves those facts.
// Ending it uses a spaced background batch guarded by the checked phase number,
// changing only phase. The end condition only moves toward true within a phase:
// new values are not members, failed attempts cannot go backwards, and removing
// values removes blockers. Thus its read check precedes the write transaction.
// Pass progress is the last completed value number, or NULL to start at the
// first row. Deletion can commit part of the next row without advancing it;
// retries revisit that unfinished row before later rows, with obsolete-vector
// record clears atomic with their deletes. Only pass batches advance progress
// (test seeding aside). Numbers are never reused; a later row cannot carry an
// old listed/noted vector, so increasing number order covers every required
// row, live or not. Setting or
// clearing the note, or adding a listed model, discards both positions through
// discardPassProgress. Removing covered models resets only deletion progress.
// Design: docs/architecture/topics.md.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
)

// TopicEmbeddingState is the complete durable Topic embedding state.
// Empty model strings mean no model; nil numbers mean no start or progress.
// ModelList is always a non-nil slice on a successful read.
type TopicEmbeddingState struct {
	CurrentModel         string
	Phase                string
	PhaseNumber          int64
	UpgradeStartNumber   *int64
	ModelList            []string
	StaleVectorModel     string
	DeletionPassProgress *int64
	StalePassProgress    *int64
}

// The durable Topic embedding phases.
const (
	TopicPhaseSteady         = "steady"
	TopicPhaseMessageUpgrade = "message_upgrade"
	TopicPhaseReembed        = "topic_reembed"
)

const endTopicReembedPhaseSQL = `UPDATE topic_embedding_state SET phase = ?
	WHERE id = 1 AND phase = ? AND phase_number = ?`

var errTopicReembedSuperseded = errors.New("topic re-embed phase superseded")

// EndTopicReembedPhase acts on a successful snapshot check only while the
// phase and its number still match. This background state-only write is spaced
// like other Topic batches; it needs no owner lease and changes no value row,
// phase number, model/list/note or pass progress. A nonmatching state rolls back
// without recording a spacing end. See docs/architecture/topics.md.
func (s *Store) EndTopicReembedPhase(ctx context.Context, phaseNumber int64) (bool, error) {
	_, err := s.runTopicTx(ctx, TopicTxPhaseEnd, func(t *topicTx) error {
		n, err := t.execBookkeeping(ctx, TopicBookEmbeddingState, TopicStmtUpdate,
			endTopicReembedPhaseSQL, TopicPhaseSteady, TopicPhaseReembed, phaseNumber)
		if err != nil {
			return err
		}
		if n == 0 {
			return errTopicReembedSuperseded
		}
		return nil
	})
	if errors.Is(err, errTopicReembedSuperseded) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("store.EndTopicReembedPhase: %w", err)
	}
	return true, nil
}

// topicValueBacklogSQL is the shared derived backlog membership predicate
// for a value aliased v and its stored Topic aliased tp. A member is live and
// has a first outcome before this upgrade's start, during either upgrade
// phase. The singleton is read in the caller's statement and snapshot. NULL
// first outcomes and the steady phase never qualify; no value row is written
// to enter or leave the backlog.
const topicValueBacklogSQL = `(coalesce(` + topicValueBacklogOutcomeSQL + `, 0)
	AND coalesce(` + topicValueLiveSQL + `, 0))`

// topicValueBacklogOutcomeSQL is membership's phase/outcome part, before
// liveness. Status counts this wide set from the covering model/outcome
// index, then corrects its sparse non-live and failed sets with the complete
// membership predicate above.
const topicValueBacklogOutcomeSQL = `v.first_outcome_phase <
	(SELECT upgrade_start_number FROM topic_embedding_state WHERE id = 1
	 AND phase IN ('` + TopicPhaseMessageUpgrade + `', '` + TopicPhaseReembed + `'))`

// TopicEmbeddingTransition names a conditional state-record transition.
// Reconciliation chooses one from the record read under the write lock.
type TopicEmbeddingTransition int

const (
	TopicEmbeddingKeep TopicEmbeddingTransition = iota
	TopicEmbeddingRecordActive
	TopicEmbeddingStartUpgrade
	TopicEmbeddingStartReembed
	TopicEmbeddingAbandonUpgrade
)

// ReconcileTopicEmbeddingState reads the singleton once under the write lock,
// then applies choose's transition for model. choose must only inspect the
// supplied state; it must not access the database or retain the state's slices.
// The transition is conditional and idempotent, changes at most one record and
// emits no transaction record when it changes nothing. No lease or spacing is
// taken. This lets startup routing choose its path on the same snapshot that
// the store changes, without a second read or a stale branch decision.
func (s *Store) ReconcileTopicEmbeddingState(ctx context.Context, model string, choose func(TopicEmbeddingState) (TopicEmbeddingTransition, error)) error {
	if model == "" || choose == nil {
		return errors.New("store.ReconcileTopicEmbeddingState: model and transition chooser are required")
	}
	_, err := s.runTopicTx(ctx, TopicTxEmbeddingState, func(t *topicTx) error {
		state, err := ReadTopicEmbeddingState(ctx, t)
		if err != nil {
			return err
		}
		transition, err := choose(state)
		if err != nil {
			return err
		}
		switch transition {
		case TopicEmbeddingKeep:
			return nil
		case TopicEmbeddingRecordActive:
			if state.Phase != TopicPhaseSteady || state.CurrentModel == model {
				return nil
			}
			state = state.withCurrentModel(model)
		case TopicEmbeddingStartUpgrade:
			if state.Phase == TopicPhaseMessageUpgrade && state.CurrentModel == model {
				return nil
			}
			state = state.withCurrentModel(model)
			state.Phase = TopicPhaseMessageUpgrade
			state.PhaseNumber++
			start := state.PhaseNumber
			state.UpgradeStartNumber = &start
		case TopicEmbeddingStartReembed:
			if state.Phase != TopicPhaseMessageUpgrade || state.CurrentModel != model {
				return nil
			}
			_, err := t.execBookkeeping(ctx, TopicBookEmbeddingState, TopicStmtUpdate,
				startTopicReembedPhaseSQL, TopicPhaseReembed, TopicPhaseMessageUpgrade, model)
			return err
		case TopicEmbeddingAbandonUpgrade:
			if state.Phase != TopicPhaseMessageUpgrade || state.CurrentModel == model {
				return nil
			}
			state = state.withCurrentModel(model)
			state.Phase = TopicPhaseSteady
		default:
			return errors.New("unrecognized Topic embedding state transition")
		}
		return writeTopicEmbeddingState(ctx, t, state)
	})
	if err != nil {
		return fmt.Errorf("store.ReconcileTopicEmbeddingState: %w", err)
	}
	return nil
}

// topicModels are the models a value's vectors may be of: the current Topic
// model, when one is recorded, and the listed models. The current model is
// never on the list (migration 015: a write that makes a model current takes
// it off the list).
type topicModels struct {
	// Current is the current Topic model; "" when none is recorded.
	Current string
	// Listed is the model list.
	Listed []string
}

// count is the vectors one value may have: one per model.
func (m topicModels) count() int64 {
	n := int64(len(m.Listed))
	if m.Current != "" {
		n++
	}
	return n
}

// all returns every model a value's vector may be of: the current one first,
// then the listed ones.
func (m topicModels) all() []string {
	out := make([]string, 0, len(m.Listed)+1)
	if m.Current != "" {
		out = append(out, m.Current)
	}
	return append(out, m.Listed...)
}

const readTopicEmbeddingStateSQL = `SELECT current_model, phase, phase_number,
	upgrade_start_number, model_list, stale_vector_model,
	deletion_pass_progress, stale_pass_progress FROM topic_embedding_state WHERE id = 1`

// ReadTopicEmbeddingState reads the singleton in q's snapshot. Both a
// read-only database and a caller's transaction satisfy q. No Topic data
// other than model bookkeeping is read.
func ReadTopicEmbeddingState(ctx context.Context, q rowQueryer) (TopicEmbeddingState, error) {
	var out TopicEmbeddingState
	var current, stale sql.NullString
	var start, deletion, staleProgress sql.NullInt64
	var list string
	if err := q.QueryRowContext(ctx, readTopicEmbeddingStateSQL).Scan(
		&current, &out.Phase, &out.PhaseNumber, &start, &list, &stale, &deletion, &staleProgress); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return out, errors.New("topic embedding state record missing")
		}
		return out, fmt.Errorf("read topic embedding state: %w", err)
	}
	if err := json.Unmarshal([]byte(list), &out.ModelList); err != nil || out.ModelList == nil {
		return TopicEmbeddingState{}, errors.New("topic embedding state: model list is not a JSON array of model ids")
	}
	out.CurrentModel, out.StaleVectorModel = current.String, stale.String
	if start.Valid {
		out.UpgradeStartNumber = &start.Int64
	}
	if deletion.Valid {
		out.DeletionPassProgress = &deletion.Int64
	}
	if staleProgress.Valid {
		out.StalePassProgress = &staleProgress.Int64
	}
	return out, nil
}

// ReadTopicEmbeddingState reads the record from the open store.
func (s *Store) ReadTopicEmbeddingState(ctx context.Context) (TopicEmbeddingState, error) {
	return ReadTopicEmbeddingState(ctx, s.db)
}

// ReadTopicEmbeddingStateFromDir opens only an existing database, read-only.
// A missing database or a schema older than Topics returns the empty steady
// state. It never creates, migrates or writes the database.
func ReadTopicEmbeddingStateFromDir(ctx context.Context, stateDir string) (TopicEmbeddingState, error) {
	out := TopicEmbeddingState{Phase: TopicPhaseSteady, ModelList: []string{}}
	_, err := withReadOnlyDB(ctx, stateDir, func(ctx context.Context, db *sql.DB, version int) error {
		if version < topicSchemaVersion {
			return nil
		}
		var err error
		out, err = ReadTopicEmbeddingState(ctx, db)
		return err
	})
	if err != nil {
		return TopicEmbeddingState{}, fmt.Errorf("store.ReadTopicEmbeddingStateFromDir: %w", err)
	}
	return out, nil
}

// withCurrentModel applies the list-and-note rule once for every model
// switch: incoming leaves the list, outgoing joins it, and progress resets.
func (state TopicEmbeddingState) withCurrentModel(model string) TopicEmbeddingState {
	listed := slices.Contains(state.ModelList, model)
	state.ModelList = slices.DeleteFunc(slices.Clone(state.ModelList), func(id string) bool { return id == model })
	if state.ModelList == nil {
		state.ModelList = []string{}
	}
	if state.CurrentModel != "" && state.CurrentModel != model && !slices.Contains(state.ModelList, state.CurrentModel) {
		state.ModelList = append(state.ModelList, state.CurrentModel)
	}
	state.CurrentModel, state.StaleVectorModel = model, ""
	if listed {
		state.StaleVectorModel = model
	}
	state.discardPassProgress()
	return state
}

// discardPassProgress is the shared rule for every model switch and every
// note set/clear. Removing only covered listed models does not call it.
func (state *TopicEmbeddingState) discardPassProgress() {
	state.DeletionPassProgress, state.StalePassProgress = nil, nil
}

// RecordTopicModelAtNormalStart makes the active model current in a steady
// state. An unchanged model or a non-steady phase changes nothing and emits
// no transaction record. A switch is one unspaced bookkeeping UPDATE; it
// changes neither value rows nor the phase and its numbers.
func (s *Store) RecordTopicModelAtNormalStart(ctx context.Context, activeModel string) error {
	if activeModel == "" {
		return errors.New("store.RecordTopicModelAtNormalStart: active model is required")
	}
	err := s.ReconcileTopicEmbeddingState(ctx, activeModel, func(TopicEmbeddingState) (TopicEmbeddingTransition, error) {
		return TopicEmbeddingRecordActive, nil
	})
	if err != nil {
		return fmt.Errorf("store.RecordTopicModelAtNormalStart: %w", err)
	}
	return nil
}

// RecordTopicModelAtUpgradeStart records the incoming model before the message
// engine starts. It supersedes every phase except a message upgrade already
// targeting that model, which it keeps without writing or recording anything.
// A start advances the phase number and uses it as the upgrade start number.
func (s *Store) RecordTopicModelAtUpgradeStart(ctx context.Context, incomingModel string) error {
	if incomingModel == "" {
		return errors.New("store.RecordTopicModelAtUpgradeStart: incoming model is required")
	}
	err := s.ReconcileTopicEmbeddingState(ctx, incomingModel, func(TopicEmbeddingState) (TopicEmbeddingTransition, error) {
		return TopicEmbeddingStartUpgrade, nil
	})
	if err != nil {
		return fmt.Errorf("store.RecordTopicModelAtUpgradeStart: %w", err)
	}
	return nil
}

// StartTopicReembedPhaseTx conditionally starts the re-embed phase inside the
// caller's transaction. Only a message upgrade whose current model matches
// model changes; it advances the phase number, preserving every other field.
// The message flip owns this transaction's commit and recording boundary, so
// this form neither opens a Topic transaction nor publishes a TopicTxStats.
func StartTopicReembedPhaseTx(ctx context.Context, tx *sql.Tx, model string) (bool, error) {
	if tx == nil || model == "" {
		return false, errors.New("store.StartTopicReembedPhaseTx: transaction and model are required")
	}
	result, err := tx.ExecContext(ctx, startTopicReembedPhaseSQL,
		TopicPhaseReembed, TopicPhaseMessageUpgrade, model)
	if err != nil {
		return false, fmt.Errorf("store.StartTopicReembedPhaseTx: %w", err)
	}
	n, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("store.StartTopicReembedPhaseTx: rows affected: %w", err)
	}
	return n != 0, nil
}

const startTopicReembedPhaseSQL = `UPDATE topic_embedding_state
	SET phase = ?, phase_number = phase_number + 1
	WHERE id = 1 AND phase = ? AND current_model = ?`

// StartTopicReembedPhase is the standalone phase start used after routing
// finds a completed message upgrade still recorded in the Topic state.
// A nonmatching state changes nothing and emits no transaction record.
func (s *Store) StartTopicReembedPhase(ctx context.Context, model string) (bool, error) {
	if model == "" {
		return false, errors.New("store.StartTopicReembedPhase: model is required")
	}
	var acted bool
	err := s.ReconcileTopicEmbeddingState(ctx, model, func(state TopicEmbeddingState) (TopicEmbeddingTransition, error) {
		acted = state.Phase == TopicPhaseMessageUpgrade && state.CurrentModel == model
		return TopicEmbeddingStartReembed, nil
	})
	if err != nil {
		return false, fmt.Errorf("store.StartTopicReembedPhase: %w", err)
	}
	return acted, nil
}

// AbandonTopicModelUpgrade returns an unfinished message upgrade to steady
// state with activeModel current. It lists the abandoned model, applies the
// shared list-and-note rule and discards pass progress. Other phases, and a
// message upgrade whose current model is already active, change nothing.
func (s *Store) AbandonTopicModelUpgrade(ctx context.Context, activeModel string) error {
	if activeModel == "" {
		return errors.New("store.AbandonTopicModelUpgrade: active model is required")
	}
	err := s.ReconcileTopicEmbeddingState(ctx, activeModel, func(TopicEmbeddingState) (TopicEmbeddingTransition, error) {
		return TopicEmbeddingAbandonUpgrade, nil
	})
	if err != nil {
		return fmt.Errorf("store.AbandonTopicModelUpgrade: %w", err)
	}
	return nil
}

// writeTopicEmbeddingState writes the complete record in one bookkeeping
// statement. Transition callers decide whether a change is needed first.
func writeTopicEmbeddingState(ctx context.Context, t *topicTx, state TopicEmbeddingState) error {
	models := state.ModelList
	if models == nil {
		models = []string{}
	}
	list, err := json.Marshal(models)
	if err != nil {
		return fmt.Errorf("encode topic model list: %w", err)
	}
	_, err = t.execBookkeeping(ctx, TopicBookEmbeddingState, TopicStmtUpdate,
		`UPDATE topic_embedding_state SET current_model = ?, phase = ?, phase_number = ?,
		 upgrade_start_number = ?, model_list = ?, stale_vector_model = ?,
		 deletion_pass_progress = ?, stale_pass_progress = ? WHERE id = 1`,
		nullTopicModel(state.CurrentModel), state.Phase, state.PhaseNumber,
		state.UpgradeStartNumber, string(list), nullTopicModel(state.StaleVectorModel),
		state.DeletionPassProgress, state.StalePassProgress)
	return err
}

func nullTopicModel(model string) any {
	if model == "" {
		return nil
	}
	return model
}

// readTopicModels reads the current Topic model and the model list over q,
// in the caller's own transaction so a count sees the models the deleting
// transaction will. Errors are unprefixed for the caller to wrap and never
// hold Topic data.
func readTopicModels(ctx context.Context, q rowQueryer) (topicModels, error) {
	state, err := ReadTopicEmbeddingState(ctx, q)
	return topicModels{Current: state.CurrentModel, Listed: state.ModelList}, err
}
