package store

// The one liveness definition for Topics and values. Every ordinary read,
// check, count and result of the Topic store covers live Topics and live
// values only, and decides liveness here, never with its own spelling of
// the rule: the single-transaction add (topic_add.go), the staged add, the
// paged reads and clean-up all use one of the two forms below. Semantic
// Catch-Up counts stored values that are not finally non-live, using the
// same finality rule as clean-up, so unpublished staged additions still count.
//
// The rule in prose is in docs/architecture/topics.md, section "Liveness".
//
// # The rule
//
// A Topic is live when its state is 'live' (topicLiveCond, used through
// topicLiveSQL). A value is live exactly when
// all of these hold:
//
//   - no unpublished or abandoned stage staged it: staged_by is NULL, or
//     names a stage whose state is 'published';
//   - it is not removed: removed is 0, or removed_by names a stage whose
//     state is not 'published' (a mark of a stage that is still staging or
//     was abandoned is not in force; removed = 1 with no stage is a remove's
//     visible commit and is in force);
//   - it is not collapsed, by the same rule on collapsed and collapsed_by;
//   - its stored Topic is live, or is merged into a Topic that is live.
//
// Every stage state (staging, published, abandoned) is covered: only a
// published stage's marks count.
//
// # What the remove and delete writes set
//
// A single-transaction remove (topic_remove.go) marks a value removed = 1
// with removed_by NULL: in force at once, by the rule above. A delete (and a
// remove of a Topic's last value) records the Topic's state 'deleted': not
// live, so every value stored under it is not live either, whatever its own
// marks, and its keys are gone. Rows left behind by either wait for clean-up;
// no ordinary read, lookup or count sees them, because each decides liveness
// through the two forms below. The one other test of a Topic's state is the
// transition guard of a staged add's publish, which uses topicLiveCond.
//
// # Two forms of one rule
//
// topicValueLiveSQL is the set form: a predicate over a topic_values row
// aliased v and its stored Topic's row aliased tp, for a statement that
// filters rows. topicValueLive is the row form: it decides one by-bytes
// match (topicValueMatch carries the row facts liveness depends on) for a
// caller that has the row and not a statement. They state the same rule and
// a test pins them equal over every combination of stage states, marks and
// Topic states; a change to the rule changes both.
//
// The Topic part of the row form is a parameter, because a by-bytes
// lookup is made under a Topic the caller already resolved as live, including
// its merged-in stored sources whose physical moves are outstanding.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// topicLiveCond is the one spelling of Topic liveness: a Topic is live when
// its state is 'live'. It is unqualified, for the two predicates below (and
// any later one) to prefix with the alias of the topics row they test.
const topicLiveCond = `state = 'live'`

// topicLiveSQL is the set form of Topic liveness: true for the topics row
// aliased tp. A statement filtering Topics (the add's key lookup) and
// topicValueLiveSQL both use it.
const topicLiveSQL = `tp.` + topicLiveCond

// topicMergedIntoLiveSQL is the same Topic liveness for the topics row
// aliased m, the Topic a merged Topic was merged into.
const topicMergedIntoLiveSQL = `m.` + topicLiveCond

// Placement follows exactly one merge. All set reads use these expressions
// with tp as the stored Topic; keysets seek on stored positions before adding
// the offset, so the stored-Topic position index remains usable.
const topicValueTopicSQL = `CASE WHEN tp.state = 'merged' THEN tp.merged_into ELSE tp.topic_id END`
const topicValuePositionSQL = `v.position + CASE WHEN tp.state = 'merged' THEN tp.merge_offset ELSE 0 END`

// topicStoredTopics returns the stored sources of a live Topic, including
// earlier merges whose physical moves still have rows. No key of a merged
// Topic resolves: key resolution independently requires topicLiveSQL.
func topicStoredTopics(ctx context.Context, q rowQueryer, ownerID, topicID int64) ([]int64, error) {
	sources, err := topicValueSources(ctx, q, ownerID, topicID)
	if err != nil {
		return nil, err
	}
	ids := make([]int64, len(sources))
	for i, source := range sources {
		ids[i] = source.topicID
	}
	return ids, nil
}

type topicValueSource struct{ topicID, offset int64 }

// topicValueSources is the row form of placement. Its offsets are exactly
// topicValuePositionSQL's, used for indexed per-source keyset reads.
func topicValueSources(ctx context.Context, q rowQueryer, ownerID, topicID int64) ([]topicValueSource, error) {
	rows, err := q.QueryContext(ctx, `SELECT topic_id, merge_offset FROM topics WHERE owner_id = ? AND merged_into = ?`, ownerID, topicID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	sources := []topicValueSource{{topicID: topicID}}
	for rows.Next() {
		var source topicValueSource
		if err := rows.Scan(&source.topicID, &source.offset); err != nil {
			return nil, err
		}
		sources = append(sources, source)
	}
	return sources, rows.Err()
}

// topicValueUnmarkedSQL excludes committed removals and collapses of the
// value aliased v. Unpublished stage marks have no effect on liveness.
const topicValueUnmarkedSQL = `(
	(v.removed = 0 OR (v.removed_by IS NOT NULL
	     AND (SELECT s.state FROM topic_stages s
	          WHERE s.stage_id = v.removed_by AND s.owner_id = v.owner_id) <> 'published'))
	AND (v.collapsed = 0 OR (v.collapsed_by IS NOT NULL
	     AND (SELECT s.state FROM topic_stages s
	          WHERE s.stage_id = v.collapsed_by AND s.owner_id = v.owner_id) <> 'published')))`

// topicValueLiveSQL is the set form of the liveness rule: true for a
// topic_values row aliased v whose stored Topic is the topics row aliased
// tp. Every stage and Topic it reads is the row's own owner's (v.owner_id);
// a statement using it carries the owner in its own predicates too.
const topicValueLiveSQL = `(
	(v.staged_by IS NULL OR (SELECT s.state FROM topic_stages s
	     WHERE s.stage_id = v.staged_by AND s.owner_id = v.owner_id) = 'published')
	AND ` + topicValueUnmarkedSQL + `
	AND (` + topicLiveSQL + ` OR (tp.state = 'merged'
	     AND EXISTS (SELECT 1 FROM topics m
	          WHERE m.topic_id = tp.merged_into AND m.owner_id = v.owner_id AND ` + topicMergedIntoLiveSQL + `))))`

// topicValuePurgeSQL is the shared final non-live rule for purging and
// Semantic Catch-Up completion. An in-flight stage's rows and marks are
// retained even if another fact already makes the row non-live.
const topicValuePurgeSQL = `NOT coalesce(` + topicValueLiveSQL + `, 0)
	AND NOT EXISTS (SELECT 1 FROM topic_stages active
	 WHERE active.owner_id = v.owner_id AND active.state = 'staging'
	 AND active.stage_id IN (v.staged_by, v.removed_by, v.collapsed_by))`

// readTopicStageStateSQL reads one stage's state through the stage table's
// primary key, owner-scoped.
const readTopicStageStateSQL = `SELECT state FROM topic_stages WHERE stage_id = ? AND owner_id = ?`

// topicValueLive is the row form of the liveness rule for one by-bytes
// match of ownerID's value: topicLive says the match's stored Topic is live
// (or merged into a live one). It reads a stage's state, through its
// primary key, only for a mark the row carries. Errors are unprefixed for
// the caller to wrap and never hold Topic data.
func topicValueLive(ctx context.Context, q rowQueryer, ownerID int64, m topicValueMatch, topicLive bool) (bool, error) {
	if !topicLive {
		return false, nil
	}
	published := func(stage sql.NullInt64) (bool, error) {
		var state TopicStageState
		err := q.QueryRowContext(ctx, readTopicStageStateSQL, stage.Int64, ownerID).Scan(&state)
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		if err != nil {
			return false, fmt.Errorf("stage state: %w", err)
		}
		return state == TopicStagePublished, nil
	}
	if m.StagedBy.Valid {
		ok, err := published(m.StagedBy)
		if err != nil || !ok {
			return false, err
		}
	}
	// A mark is in force when its flag is set and it has no stage (a
	// visible commit's) or its stage is published.
	for _, mark := range []struct {
		set bool
		by  sql.NullInt64
	}{{m.Removed, m.RemovedBy}, {m.Collapsed, m.CollapsedBy}} {
		if !mark.set {
			continue
		}
		if !mark.by.Valid {
			return false, nil
		}
		ok, err := published(mark.by)
		if err != nil {
			return false, err
		}
		if ok {
			return false, nil
		}
	}
	return true, nil
}
