package store

// The Topic embedding state singleton (SR-8.4, SR-11.1, SR-11.2) holds the
// current model, phase and phase/start numbers, model list, stale-vector note
// and both vector-pass progress positions. This file owns its Go reader and
// normal-start write. The current model is never listed. Each change is one
// write of the singleton and writes no value row. Switching models discards
// pass progress and sets the note exactly when the incoming model was listed.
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
	state.DeletionPassProgress, state.StalePassProgress = nil, nil
	return state
}

// RecordTopicModelAtNormalStart makes the active model current in a steady
// state. An unchanged model or a non-steady phase changes nothing and emits
// no transaction record. A switch is one unspaced bookkeeping UPDATE; it
// changes neither value rows nor the phase and its numbers.
func (s *Store) RecordTopicModelAtNormalStart(ctx context.Context, activeModel string) error {
	if activeModel == "" {
		return errors.New("store.RecordTopicModelAtNormalStart: active model is required")
	}
	_, err := s.runTopicTx(ctx, TopicTxEmbeddingState, func(t *topicTx) error {
		state, err := ReadTopicEmbeddingState(ctx, t)
		if err != nil {
			return err
		}
		if state.Phase != TopicPhaseSteady || state.CurrentModel == activeModel {
			return nil
		}
		state = state.withCurrentModel(activeModel)
		list, err := json.Marshal(state.ModelList)
		if err != nil {
			return fmt.Errorf("encode topic model list: %w", err)
		}
		var note any
		if state.StaleVectorModel != "" {
			note = state.StaleVectorModel
		}
		_, err = t.execBookkeeping(ctx, TopicBookEmbeddingState, TopicStmtUpdate,
			`UPDATE topic_embedding_state SET current_model = ?, model_list = ?, stale_vector_model = ?,
			 deletion_pass_progress = NULL, stale_pass_progress = NULL WHERE id = 1`,
			state.CurrentModel, string(list), note)
		return err
	})
	if err != nil {
		return fmt.Errorf("store.RecordTopicModelAtNormalStart: %w", err)
	}
	return nil
}

// readTopicModels reads the current Topic model and the model list over q,
// in the caller's own transaction so a count sees the models the deleting
// transaction will. Errors are unprefixed for the caller to wrap and never
// hold Topic data.
func readTopicModels(ctx context.Context, q rowQueryer) (topicModels, error) {
	state, err := ReadTopicEmbeddingState(ctx, q)
	return topicModels{Current: state.CurrentModel, Listed: state.ModelList}, err
}
