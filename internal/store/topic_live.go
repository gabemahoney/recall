package store

// The one liveness definition for Topics and values (SR-2.5). Every read,
// check, count and result of the Topic store covers live Topics and live
// values only, and decides liveness here, never with its own spelling of
// the rule: the single-transaction add (topic_add.go), the staged add, the
// reads of later Epics and clean-up all use one of the two forms below.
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
// no read, lookup or count sees them, because every one decides liveness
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
// lookup is made under a Topic the caller already resolved as live (or, in a
// later Epic, under a Topic merged into it whose move is outstanding).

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

// topicValueLiveSQL is the set form of the liveness rule: true for a
// topic_values row aliased v whose stored Topic is the topics row aliased
// tp. Every stage and Topic it reads is the row's own owner's (v.owner_id);
// a statement using it carries the owner in its own predicates too.
const topicValueLiveSQL = `(
	(v.staged_by IS NULL OR (SELECT s.state FROM topic_stages s
	     WHERE s.stage_id = v.staged_by AND s.owner_id = v.owner_id) = 'published')
	AND (v.removed = 0 OR (v.removed_by IS NOT NULL
	     AND (SELECT s.state FROM topic_stages s
	          WHERE s.stage_id = v.removed_by AND s.owner_id = v.owner_id) <> 'published'))
	AND (v.collapsed = 0 OR (v.collapsed_by IS NOT NULL
	     AND (SELECT s.state FROM topic_stages s
	          WHERE s.stage_id = v.collapsed_by AND s.owner_id = v.owner_id) <> 'published'))
	AND (` + topicLiveSQL + ` OR (tp.state = 'merged'
	     AND EXISTS (SELECT 1 FROM topics m
	          WHERE m.topic_id = tp.merged_into AND m.owner_id = v.owner_id AND ` + topicMergedIntoLiveSQL + `))))`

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
