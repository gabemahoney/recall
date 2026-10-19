package store

import (
	"context"
	"database/sql"
	"fmt"
)

// These ranges use migration 020's owner/model/outcome index. A current-model
// success leaves the backlog ranges immediately, including when the new model
// sorts before the old one. No completed-prefix cursor or cached snapshot is
// needed. Liveness exclusions still reach Go and count as raw reads.
const topicEmbedRangeJoinsSQL = `
	LEFT JOIN topics tp ON tp.topic_id = v.topic_id AND tp.owner_id = v.owner_id
	LEFT JOIN topics target ON target.topic_id = ` + topicValueTopicSQL + ` AND target.owner_id = v.owner_id`

const topicEmbedRangeFactsSQL = `SELECT v.value_number, target.topic_id, target.key_version,
	CASE WHEN ` + topicValueLiveSQL + ` AND (` + topicValuePendingSQL + ` OR ` + topicEmbedDueSQL + `) THEN v.bytes END,
	coalesce(` + topicValueLiveSQL + ` AND ` + topicValuePendingSQL + `, 0),
	coalesce(` + topicValueLiveSQL + ` AND ` + topicEmbedDueSQL + `, 0), v.retry_due_ms,
	v.vector_model, v.first_outcome_phase FROM topic_values v INDEXED BY `

const topicEmbedBacklogFactsSQL = `SELECT v.value_number, target.topic_id, target.key_version,
	CASE WHEN ` + topicValueBacklogStateSQL + ` OR ` + topicEmbedBacklogDueSQL + ` THEN v.bytes END,
	coalesce(` + topicValueBacklogStateSQL + `, 0),
	coalesce(` + topicEmbedBacklogDueSQL + `, 0), v.retry_due_ms,
	v.vector_model, v.first_outcome_phase FROM topic_values v INDEXED BY `

const topicEmbedOutcomeIndex = `topic_values_nonfailed_by_owner_model_outcome`
const topicEmbedRangeOrderSQL = ` ORDER BY v.vector_model, v.first_outcome_phase, v.value_number`

const selectTopicEmbedBacklogSQL = topicEmbedBacklogFactsSQL + topicEmbedOutcomeIndex + topicEmbedRangeJoinsSQL + `
	WHERE v.owner_id = ? AND v.failed = 0 AND v.vector_model IS NULL` + topicEmbedRangeOrderSQL

type topicEmbedRangeRow struct {
	ranked topicEmbedRanked
	first  sql.NullInt64
	model  sql.NullString
	ready  bool
}

// visit returning false closes the cursor immediately. Even a one-row model
// discovery returns its full raw candidate, so it is counted and never read
// again by that model's subsequent outcome ranges.
func walkTopicEmbedRange(ctx context.Context, tx *sql.Tx, query string, args []any, ownerID int64, owner string, stats *TopicTxStats, backlog bool, visit func(topicEmbedRangeRow) bool) error {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("select topic embed range: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		stats.ValueRowsRead++
		r := topicEmbedRangeRow{ranked: topicEmbedRanked{candidate: TopicEmbedCandidate{Owner: owner, ownerID: ownerID}}}
		var topicID, version, due sql.NullInt64
		var pending bool
		if err := rows.Scan(&r.ranked.candidate.ValueNumber, &topicID, &version, &r.ranked.candidate.Bytes,
			&pending, &r.ranked.failed, &due, &r.model, &r.first); err != nil {
			return fmt.Errorf("read topic embed range: %w", err)
		}
		r.ranked.candidate.TopicID, r.ranked.candidate.KeyVersion = topicID.Int64, version.Int64
		r.ranked.due = due.Int64
		r.ready = pending || r.ranked.failed
		if backlog && !r.ranked.failed {
			r.ranked.model, r.ranked.first = r.model, r.first.Int64
		}
		if !visit(r) {
			return rows.Close()
		}
	}
	return rows.Err()
}

func selectTopicBacklogOwner(ctx context.Context, tx *sql.Tx, ownerID int64, owner string, now int64, limit int, best *topicEmbedHeap, stats *TopicTxStats, model string) error {
	found := 0
	visit := func(r topicEmbedRangeRow) bool {
		if r.ready {
			best.retain(r.ranked, limit)
			found++
		}
		return found < limit
	}
	prefix := topicEmbedBacklogFactsSQL + topicEmbedOutcomeIndex + topicEmbedRangeJoinsSQL + ` WHERE v.owner_id = ? AND v.failed = 0 AND `
	for _, part := range []struct {
		query string
		args  []any
	}{
		{selectTopicEmbedBacklogSQL, []any{now, now, ownerID}},
		{prefix + `v.vector_model < ?` + topicEmbedRangeOrderSQL, []any{now, now, ownerID, model}},
		{prefix + `v.vector_model > ?` + topicEmbedRangeOrderSQL, []any{now, now, ownerID, model}},
	} {
		if err := walkTopicEmbedRange(ctx, tx, part.query, part.args, ownerID, owner, stats, true, visit); err != nil {
			return err
		}
		if found == limit {
			return nil
		}
	}
	// Failures follow all nonfailed backlog work. Their heap rank is due/number,
	// so the unordered owner range must be exhausted rather than prefix-limited.
	query := topicEmbedBacklogFactsSQL + `topic_values_failed_by_owner` + topicEmbedRangeJoinsSQL + ` WHERE v.owner_id = ? AND v.failed = 1`
	return walkTopicEmbedRange(ctx, tx, query, []any{now, now, ownerID}, ownerID, owner, stats, true, func(r topicEmbedRangeRow) bool {
		if r.ready {
			best.retain(r.ranked, limit)
		}
		return true
	})
}

// Ordinary upgrade selection does not inspect the old backlog just to prove
// that priority work is absent. For each noncurrent model, NULL outcomes and
// outcomes at/after upgrade start are disjoint indexed ranges. An in-order
// one-row seek discovers each next model without enumerating its old values.
// The discovery row is charged and retained here, and excluded below by an
// exact tuple continuation. Arbitrary abandoned models and outcome groups are
// covered; there is no model-list or group-count limit.
func selectTopicUpgradeWorkOwner(ctx context.Context, tx *sql.Tx, ownerID int64, owner string, now int64, limit int, best *topicEmbedHeap, stats *TopicTxStats, state TopicEmbeddingState) error {
	visit := func(r topicEmbedRangeRow) bool {
		if r.ready {
			best.retain(r.ranked, limit)
		}
		return true
	}
	prefix := topicEmbedRangeFactsSQL + topicEmbedOutcomeIndex + topicEmbedRangeJoinsSQL + ` WHERE v.owner_id = ? AND v.failed = 0 AND `
	read := func(tail string, args ...any) error {
		return walkTopicEmbedRange(ctx, tx, prefix+tail+topicEmbedRangeOrderSQL, append([]any{now, now, ownerID}, args...), ownerID, owner, stats, false, visit)
	}
	start := *state.UpgradeStartNumber
	if err := read(`v.vector_model IS NULL AND v.first_outcome_phase IS NULL`); err != nil {
		return err
	}
	if err := read(`v.vector_model IS NULL AND v.first_outcome_phase >= ?`, start); err != nil {
		return err
	}
	for _, lower := range []bool{true, false} {
		last := state.CurrentModel
		firstModel := true
		for {
			tail := `v.vector_model > ?`
			args := []any{last}
			if lower {
				tail = `v.vector_model < ?`
				args = []any{state.CurrentModel}
				if !firstModel {
					tail += ` AND v.vector_model > ?`
					args = append(args, last)
				}
			}
			var probe topicEmbedRangeRow
			found := false
			err := walkTopicEmbedRange(ctx, tx, prefix+tail+topicEmbedRangeOrderSQL+` LIMIT 1`, append([]any{now, now, ownerID}, args...), ownerID, owner, stats, false, func(r topicEmbedRangeRow) bool {
				probe, found = r, true
				return visit(r)
			})
			if err != nil {
				return err
			}
			if !found {
				break
			}
			last, firstModel = probe.model.String, false
			if !probe.first.Valid {
				if err := read(`v.vector_model = ? AND v.first_outcome_phase IS NULL AND v.value_number > ?`, last, probe.ranked.candidate.ValueNumber); err != nil {
					return err
				}
			}
			if !probe.first.Valid || probe.first.Int64 < start {
				if err := read(`v.vector_model = ? AND v.first_outcome_phase >= ?`, last, start); err != nil {
					return err
				}
			} else {
				if err := read(`v.vector_model = ? AND v.first_outcome_phase = ? AND v.value_number > ?`, last, probe.first.Int64, probe.ranked.candidate.ValueNumber); err != nil {
					return err
				}
				if err := read(`v.vector_model = ? AND v.first_outcome_phase > ?`, last, probe.first.Int64); err != nil {
					return err
				}
			}
		}
	}
	query := topicEmbedRangeFactsSQL + `topic_values_failed_by_owner` + topicEmbedRangeJoinsSQL + ` WHERE v.owner_id = ? AND v.failed = 1`
	return walkTopicEmbedRange(ctx, tx, query, []any{now, now, ownerID}, ownerID, owner, stats, false, visit)
}
