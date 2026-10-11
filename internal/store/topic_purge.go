package store

// The one place Topic rows are deleted (SR-5.4, SR-5.5, SR-8.1, SR-8.4;
// Resolutions 42 and 52). Design: this comment and docs/architecture/topics.md,
// section "Remove, delete and deferred physical work".
//
// Several transactions delete the same rows: a delete, a single-transaction
// remove and a last-value remove (topic_remove.go, in their visible commits),
// a staged remove's publish and the clean-up batches. They all call the
// three functions below, so a later Epic's bookkeeping change (the
// awaiting-purge count of Epic 15a) lands in the callers' visible-commit
// functions, never in a second copy of the deletion.
//
// # The rows a value has
//
// A value has a value row, a value-index row (the owner's lexical index,
// keyed by the value number) and up to one vector per model: one of the
// current Topic model, when one is recorded, and one of each model on the
// model list (topic_embedstate.go). Which of those vectors exist is not
// read; the count assumes every one may.
//
// # The count and the inline decision
//
// countTopicPurge counts the rows n values may have: n value rows, n
// value-index rows and n vectors per model, whether or not those vectors
// exist. A visible commit deletes rows inline only when the count passes
// both inline limits (topicPurgeCount.Inline): at most TopicRowBudget rows
// (the value rows, index rows and vectors all count toward the budget) and
// at most TopicInlineVectorLimit vectors (vec0 reads a vector before
// deleting it, so vector deletes are the slow rows; clean-up deletes up to
// TopicVectorCap per batch, a visible commit only the inline limit). With no
// model recorded the vector count is zero and the decision rests on rows
// alone: 500 values land exactly at the row budget and delete inline, 501
// delete nothing. A commit that does not delete inline deletes no value,
// index or vector row at all, and leaves the rows to clean-up.
//
// The caller must also have found the values within the read bound; the
// limits here are about the rows deleted, not the rows read.
//
// # The deletion primitive
//
// deleteTopicValueRows deletes the rows of one owner's value numbers: the
// value rows by one set statement, the value-index rows by one set
// statement, and every vector by one prepared point delete per derived key
// (topicVectorKey), through deleteTopicVectors. vec0 answers a delete by a
// key set or a partition filter with a scan of the whole table, so no such
// delete exists anywhere in the store, and a point delete carries no owner
// predicate: the numbers are the owner's because the caller read them under
// the owner. Every statement is recorded in the transaction record by the
// topicTx helpers: its table class, kind and rows (a vector statement its
// form), and the vectors removed.

import (
	"context"
	"encoding/json"
	"fmt"
)

// topicPurgeCount is the rows a set of values may have.
type topicPurgeCount struct {
	// Values and Index are the value rows and the value-index rows: one
	// of each per value.
	Values, Index int64
	// Vectors are the vectors the values may have: one per value per model.
	Vectors int64
}

// countTopicPurge counts the rows n values may have under models.
func countTopicPurge(n int64, models topicModels) topicPurgeCount {
	return topicPurgeCount{Values: n, Index: n, Vectors: n * models.count()}
}

// Rows is the count's total rows, all of which count toward TopicRowBudget.
func (c topicPurgeCount) Rows() int64 { return c.Values + c.Index + c.Vectors }

// Inline reports whether a visible commit may delete the rows inline: within
// the row budget and within the inline vector limit.
func (c topicPurgeCount) Inline() bool {
	return c.Rows() <= TopicRowBudget && c.Vectors <= TopicInlineVectorLimit
}

// maxInlinePurgeValues is the most values whose rows a visible commit can
// delete inline under models: the largest n with countTopicPurge(n,
// models).Inline(). A caller finding a set of values to delete reads at most
// one more than this, because a larger set can never be inline (a delete
// reads at most 501 entries with no model recorded).
func maxInlinePurgeValues(models topicModels) int64 {
	m := models.count()
	n := int64(TopicRowBudget) / (2 + m)
	if m > 0 {
		n = min(n, int64(TopicInlineVectorLimit)/m)
	}
	return n
}

// The deletion statements, named so plan tests run the production text. Each
// takes the value numbers as one JSON array argument (json_each), so one
// statement deletes any number of rows and the number of SQL variables never
// bounds a batch.
const (
	// deleteTopicValueRowsSQL deletes the owner's value rows by primary key
	// (args: owner, JSON array of value numbers).
	deleteTopicValueRowsSQL = `
		DELETE FROM topic_values
		WHERE owner_id = ? AND value_number IN (SELECT value FROM json_each(?))`
)

// deleteTopicValueIndexSQL deletes value-index rows by rowid from the owner's
// value index named by names (args: JSON array of value numbers).
func deleteTopicValueIndexSQL(names topicIndexNames) string {
	return `DELETE FROM ` + names.Value + ` WHERE rowid IN (SELECT value FROM json_each(?))`
}

// topicNumbersJSON is the JSON array argument of the statements above.
func topicNumbersJSON(numbers []int64) (string, error) {
	b, err := json.Marshal(numbers)
	if err != nil {
		return "", fmt.Errorf("encode value numbers: %w", err)
	}
	return string(b), nil
}

// topicPurgeVectorKeys derives the key of every vector numbers may have under
// models.
func topicPurgeVectorKeys(numbers []int64, models topicModels) []string {
	ids := models.all()
	keys := make([]string, 0, len(numbers)*len(ids))
	for _, n := range numbers {
		for _, m := range ids {
			keys = append(keys, topicVectorKey(n, m))
		}
	}
	return keys
}

// deleteTopicValueRows deletes the value rows, value-index rows and vectors
// of ownerID's value numbers, in t (see the file comment). It returns the
// vectors actually removed. It does not decide whether deleting is allowed:
// the caller has made that decision (topicPurgeCount.Inline, or a clean-up
// batch's own limits). Row-budget and vector-cap overruns come back as
// ErrTopicRowBudget and ErrTopicVectorCap.
func (t *topicTx) deleteTopicValueRows(ctx context.Context, ownerID int64, names topicIndexNames,
	models topicModels, numbers []int64) (vectors int64, err error) {
	if len(numbers) == 0 {
		return 0, nil
	}
	arg, err := topicNumbersJSON(numbers)
	if err != nil {
		return 0, err
	}
	if _, err := t.execValues(ctx, TopicStmtDelete, deleteTopicValueRowsSQL, ownerID, arg); err != nil {
		return 0, fmt.Errorf("delete value rows: %w", err)
	}
	if _, err := t.execValueIndex(ctx, TopicStmtDelete, deleteTopicValueIndexSQL(names), arg); err != nil {
		return 0, fmt.Errorf("delete value index rows: %w", err)
	}
	keys := topicPurgeVectorKeys(numbers, models)
	if len(keys) == 0 {
		return 0, nil
	}
	return t.deleteTopicVectors(ctx, keys)
}
