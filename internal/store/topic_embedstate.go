package store

// The Topic embedding state record's minimal read (SR-8.4, SR-11.1;
// migration 015's topic_embedding_state, one row, id = 1). Design:
// docs/architecture/topics.md, section "Remove, delete and deferred physical
// work".
//
// This file holds two facts of the record and nothing more: the current Topic
// model (none until a model is recorded) and the model list, the models whose
// Topic vectors may still exist besides the current one. They are what a row
// count must know to count every vector a value may have (topic_purge.go).
// This read is the one read of these two facts. Until a model is recorded the
// read finds no current model and an empty list, so every count has zero
// vectors.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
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

// readTopicEmbeddingStateSQL reads the two facts the record gives here.
const readTopicEmbeddingStateSQL = `SELECT current_model, model_list FROM topic_embedding_state WHERE id = 1`

// readTopicModels reads the current Topic model and the model list over q,
// in the caller's own transaction so a count sees the models the deleting
// transaction will. Errors are unprefixed for the caller to wrap and never
// hold Topic data.
func readTopicModels(ctx context.Context, q rowQueryer) (topicModels, error) {
	var current sql.NullString
	var list string
	if err := q.QueryRowContext(ctx, readTopicEmbeddingStateSQL).Scan(&current, &list); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return topicModels{}, errors.New("topic embedding state record missing")
		}
		return topicModels{}, fmt.Errorf("read topic embedding state: %w", err)
	}
	var listed []string
	if err := json.Unmarshal([]byte(list), &listed); err != nil {
		return topicModels{}, errors.New("topic embedding state: model list is not a JSON array of model ids")
	}
	return topicModels{Current: current.String, Listed: listed}, nil
}
