package store

// The Topic figures of status: one owner's, and admin's totals across every
// owner (SR-12, SR-10.2, SR-2.3; migration 015's status-count indexes).
// Design: docs/architecture/topics.md.
//
// # Concern
//
// Two read-only operations, each in one read snapshot (beginTopicRead), on
// an open store or one opened read-only (the secrets exposure check's
// status):
//
//   - ReadTopicOwnerStatus: one owner's usage counters (its owner record,
//     found by identity as every owner read does) and its not-yet-searchable
//     and awaiting-re-embedding counts, scoped to the owner in the same
//     statement as the counts. An identity with no owner record reads as
//     all zero; nothing is created.
//   - ReadTopicAdminStatus: admin's pending, failed and awaiting totals
//     over every owner's live values. It is one of SR-2.3's sanctioned
//     cross-owner reads (with the owners listing, the worker's selection and
//     the sweeps): admin's status is a total, and no owner's figure or
//     identity can be told apart in it. Only during the Topic re-embed phase
//     it also reads phase progress in that same snapshot. Every live backlog
//     member counts exactly once as re-embedded, awaiting the phase or failed;
//     a failed member counts only as failed, even with a current-model vector.
//     A nonfailed member with such a vector counts as re-embedded even when
//     its keys changed, in which case it also counts as awaiting re-embedding.
//
// Every figure is counted from value rows, Topic rows, stage rows and the
// Topic embedding state record. The vector table (vec0) is never read: the
// searchable fact is a value row's recorded vector model (SR-10.2), and a
// reader of this file never joins a vector.
//
// # The states, written once
//
// A live value is in at most one of pending, failed and awaiting
// (SR-10.2), over two facts each statement states from the constants below:
//
//   - no current-model vector (topicNoCurrentVectorSQL): the value row
//     records no vector model, or one other than the current Topic model.
//     The current model is read from the Topic embedding state record inside
//     the statement (topicCurrentModelSQL). While no model is recorded
//     (current_model is NULL) no value has a current-model vector, so every
//     live value is not yet searchable and none awaits re-embedding. Pending
//     still excludes failed values and backlog members by the rules below;
//   - pending: no current-model vector, not failed and not a backlog member.
//     topicValueBacklogSQL (topic_embedstate.go) defines membership once from
//     liveness, the first-outcome phase and the record's upgrade phase/start;
//   - failed: the value row's failed flag, with or without a vector;
//   - awaiting re-embedding: a current-model vector made at a key version
//     below that of the Topic the value belongs to (its stored Topic, or the
//     Topic that Topic was merged into), not failed;
//   - not yet searchable (the owner's figure): no current-model vector,
//     failed or not.
//
// # Liveness without reading every row
//
// Only live values are counted, by the one shared rule (topicValueLiveSQL,
// topic_live.go), never a second spelling of it. The counts must answer
// inside the 500 ms probe deadline at 175,000 values, so the statements do
// not apply the rule to every value row. They count the wide sets from
// indexes alone (a Topic's rows/current-model rows for owners; disjoint
// missing-model ranges for admin), count the sparse
// sets (failed values, through the partial index topic_values_failed_by_state)
// and subtract the values of the wide sets that are not live. Those are
// found from the sparse places a value stops being live:
//
//   - removed = 1 (topic_values_removed_by_state) and collapsed = 1
//     (topic_values_collapsed_by_state), until clean-up purges the row;
//   - values staged by a stage still staging or abandoned (a published
//     stage's values are live), found through the stage table's
//     (owner, state) index and topic_values_by_staging_stage. A staged
//     Topic's values all carry their stage, so this covers them too;
//   - values stored under a deleted Topic (topics_deleted) or a merged-away
//     one (topics_by_merged_into), until clean-up moves or purges them.
//
// A value can be in several of these sets, so they are united by value
// number; each candidate then goes through the shared rule, negated, and
// only a value the rule rejects is subtracted. Candidates are a superset of
// the non-live values and the rule decides each, so a candidate that is
// live (a published stage's value, a removed mark whose stage is still
// staging) is never subtracted. Backlog subtraction counts non-current-model
// ranges from the covering model/first-outcome index and corrects the same
// sparse non-live and failed sets. The awaiting count is small by nature (the
// values of Topics whose keys changed since their vectors were made) and
// applies the rule row by row.
// Worker key-change selection uses the same awaiting predicate and indexed
// range below, including current-model backlog members and excluding failures.
// Phase progress uses the same covering model/first-outcome index, correcting
// the union of sparse non-live candidates and failed rows exactly once.
// Its awaiting correction uses topicValueBacklogStateSQL, the same predicate
// as the phase-end check. No background read-bound exception applies here.
//
// # Owner scoping
//
// The owner statement binds the internal owner number, found by identity
// through topic_owners' UNIQUE (owner) index, to every ? in it (one ? per
// part, so the plan helper's one-value-per-? binding applies unchanged): the
// owner's Topics through topics' UNIQUE (owner_id, topic_number) index, and
// each candidate set by an owner-qualified index (topic_values_removed_by_state,
// topic_values_collapsed_by_state, topic_stages_by_owner_state, topics_deleted or
// the owner's Topics). It reads no other owner's rows. The admin statement
// has no owner term and seeks each value-state or model range instead.
//
// Errors are unprefixed for the caller to wrap and never hold the owner,
// a key or a value; a cancelled or expired context ends a read with the
// context's error and no figures.

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
)

// TopicOwnerStatus is one owner's Topic status figures. An owner with no
// owner record has the zero value.
type TopicOwnerStatus struct {
	// Usage is the owner's usage counters (topic_owners), which change only
	// in visible commits.
	Usage TopicUsage

	// NotYetSearchable is the owner's live values without a vector from the
	// current Topic model.
	NotYetSearchable int64

	// AwaitingReembed is the owner's live values, not failed, whose
	// current-model vector was made at an older key version than that of the
	// Topic they belong to.
	AwaitingReembed int64
}

// TopicAdminStatus is admin's Topic status totals across every owner's live
// values (SR-2.3's cross-owner read). AwaitingReembed equals the sum of every
// owner's.
type TopicAdminStatus struct {
	// Pending is the live values with no current-model vector, not failed
	// and not members of an upgrade backlog.
	Pending int64

	// Failed is the live values in the failed state.
	Failed int64

	// AwaitingReembed is as for TopicOwnerStatus, across every owner.
	AwaitingReembed int64

	// ReembedPhase is present only during the Topic re-embed phase, in the
	// same snapshot as the other totals; it is nil during the message upgrade
	// and steady state, including when no current model is recorded.
	ReembedPhase *TopicReembedPhaseStatus
}

// TopicReembedPhaseStatus is admin's progress over live backlog members.
// Failed members appear only in TopicAdminStatus.Failed. Counts come from
// recorded value-row models, never vector rows. See the file comment and
// docs/architecture/topics.md for the exactly-once partition.
type TopicReembedPhaseStatus struct {
	ReEmbedded int64
	Awaiting   int64
}

// The embedding-state facts every status statement shares (see the file
// comment). Both read the one Topic embedding state record inside the
// statement; neither is a Go reader of it.
const (
	// topicCurrentModelSQL is the current Topic model: NULL until one is
	// recorded.
	topicCurrentModelSQL = `(SELECT current_model FROM topic_embedding_state WHERE id = 1)`

	// topicNoCurrentVectorSQL is true for the topic_values row aliased v when
	// it has no vector from the current Topic model: no recorded model, or
	// another one. With no current model recorded it is true for every row.
	// (A recorded model never compares equal to NULL, so "has a current-model
	// vector" is v.vector_model = topicCurrentModelSQL.)
	topicNoCurrentVectorSQL = `(v.vector_model IS NULL OR v.vector_model IS NOT ` + topicCurrentModelSQL + `)`
	// The state facts are shared with worker selection. Status applies them
	// through its indexed count/subtract plan; selection adds shared liveness.
	topicValueFailedSQL        = `v.failed = 1`
	topicValuePendingVectorSQL = `(v.failed = 0 AND ` + topicNoCurrentVectorSQL + `)`
	topicValuePendingSQL       = `(` + topicValuePendingVectorSQL + ` AND NOT ` + topicValueBacklogSQL + `)`
	// The phase's awaiting count and end check share this exact state.
	topicValueBacklogStateSQL = `(` + topicValueBacklogSQL + ` AND ` + topicValuePendingVectorSQL + `)`
	// Every live failed value needs an attempt in this phase, including
	// nonmembers and failures whose durable retry is not due yet.
	topicValuePhaseAttemptSQL = `(` + topicValueLiveSQL + ` AND ` + topicValueFailedSQL + `
		AND coalesce(v.latest_attempt_phase, 0) <
		(SELECT phase_number FROM topic_embedding_state WHERE id = 1))`
)

// The statement parts that find a status count's non-live candidates (see
// "Liveness without reading every row"). Each selects value numbers; the
// owner forms append the owner term to the same statement.
const (
	// topicNonLiveRemovedSQL: removed-marked values, through the partial
	// index topic_values_removed_by_state (state and owner serve the owner form).
	topicNonLiveRemovedSQL = `SELECT value_number FROM topic_values WHERE removed = 1`

	// topicNonLiveCollapsedSQL: collapsed-marked values, through
	// topic_values_collapsed_by_state.
	topicNonLiveCollapsedSQL = `SELECT value_number FROM topic_values WHERE collapsed = 1`

	// topicNonLiveStagedSQL: values staged by a stage that is still staging
	// or was abandoned, from each owner's stages through
	// topic_stages_by_owner_state, then topic_values_by_staging_stage. The
	// owner form appends WHERE o.owner_id = ?.
	topicNonLiveStagedSQL = `SELECT v.value_number FROM topic_owners o
		CROSS JOIN topic_stages s ON s.owner_id = o.owner_id AND s.state IN ('staging', 'abandoned')
		CROSS JOIN topic_values v ON v.staged_by = s.stage_id`

	// topicNonLiveDeletedSQL: values stored under a deleted Topic, through
	// topics_deleted (its owner_id prefix serves the owner form).
	topicNonLiveDeletedSQL = `SELECT v.value_number FROM topics tp
		CROSS JOIN topic_values v ON v.topic_id = tp.topic_id WHERE tp.state = 'deleted'`

	// topicNonLiveMergedAdminSQL: values stored under a merged-away Topic,
	// through topics_by_merged_into. The owner form is
	// topicNonLiveMergedOwnerSQL.
	topicNonLiveMergedAdminSQL = `SELECT v.value_number FROM topics tp
		CROSS JOIN topic_values v ON v.topic_id = tp.topic_id WHERE tp.merged_into IS NOT NULL`

	// topicNonLiveMergedOwnerSQL is the same for one owner, from the owner's
	// own Topics (the partial index would read every owner's merged Topics).
	topicNonLiveMergedOwnerSQL = `SELECT v.value_number FROM topics tp
		CROSS JOIN topic_values v ON v.topic_id = tp.topic_id WHERE tp.state = 'merged'`

	// topicNonLiveOwnerScopeV and topicNonLiveOwnerScopeTP are the owner term
	// of the owner form (arg ?: the internal owner number), after a part
	// with a WHERE over topic_values or over the topics row tp.
	topicNonLiveOwnerScopeV  = ` AND owner_id = ?`
	topicNonLiveOwnerScopeTP = ` AND tp.owner_id = ?`
)

const (
	// topicNonLiveCandidatesOwnerSQL is one owner's candidates: a superset of
	// its non-live values, by value number. Arg ?: the owner number.
	topicNonLiveCandidatesOwnerSQL = topicNonLiveRemovedSQL + topicNonLiveOwnerScopeV +
		` UNION ` + topicNonLiveCollapsedSQL + topicNonLiveOwnerScopeV +
		` UNION ` + topicNonLiveStagedSQL + ` WHERE o.owner_id = ?` +
		` UNION ` + topicNonLiveDeletedSQL + topicNonLiveOwnerScopeTP +
		` UNION ` + topicNonLiveMergedOwnerSQL + topicNonLiveOwnerScopeTP

	// topicNonLiveCandidatesAdminSQL is the candidates across every owner.
	topicNonLiveCandidatesAdminSQL = topicNonLiveRemovedSQL +
		` UNION ` + topicNonLiveCollapsedSQL +
		` UNION ` + topicNonLiveStagedSQL +
		` UNION ` + topicNonLiveDeletedSQL +
		` UNION ` + topicNonLiveMergedAdminSQL
)

// The awaiting-re-embedding counts (SR-10.2). The direct part counts values
// of a live Topic under that Topic's key version; the merged part counts
// values of a Topic merged into a live Topic, under the into-Topic's key
// version (the Topic a value belongs to, SR-2.5). The shared liveness rule
// filters each row; the index range (topic_id, vector_model,
// vector_key_version below the Topic's) selects only the awaiting rows. The
// owner form adds an owner term on the Topic (arg ?) and starts at the
// owner's Topics; the admin form has none and starts at
// topics_live_by_key_version (direct) or topics_by_merged_into (merged).
var (
	topicAwaitingDirectFromSQL = `SELECT count(*) FROM topics tp
		CROSS JOIN topic_values v ON v.topic_id = tp.topic_id WHERE ` + topicLiveSQL
	topicAwaitingDirectTailSQL = ` AND ` + topicValueAwaitingSQL(`tp.key_version`)

	topicAwaitingMergedFromSQL = `SELECT count(*) FROM topics t
		CROSS JOIN topics tp ON tp.merged_into = t.topic_id
		CROSS JOIN topic_values v ON v.topic_id = tp.topic_id WHERE t.` + topicLiveCond
	topicAwaitingMergedTailSQL = ` AND tp.state = 'merged' AND ` + topicValueAwaitingSQL(`t.key_version`)

	topicAwaitingOwnerSQL = `(` + topicAwaitingDirectFromSQL + ` AND tp.owner_id = ?` + topicAwaitingDirectTailSQL + `)
		+ (` + topicAwaitingMergedFromSQL + ` AND t.owner_id = ?` + topicAwaitingMergedTailSQL + `)`
	topicAwaitingAdminSQL = `(` + topicAwaitingDirectFromSQL + topicAwaitingDirectTailSQL + `)
		+ (` + topicAwaitingMergedFromSQL + topicAwaitingMergedTailSQL + `)`
)

// The version expression is the effective Topic's column under the caller's
// fixed SQL alias. The range is separate so selection can count every indexed
// entry inspected before applying the shared liveness predicate.
func topicValueAwaitingRangeSQL(version string) string {
	return `v.vector_model = ` + topicCurrentModelSQL + ` AND v.vector_key_version < ` + version
}

func topicValueAwaitingSQL(version string) string {
	return `(` + topicValueAwaitingRangeSQL(version) + ` AND v.failed = 0 AND ` + topicValueLiveSQL + `)`
}

// topicOwnerRowsSQL counts one owner's value rows through its Topics, in
// every Topic state (arg ?), by the Topics' owner index and the value
// index's topic_id prefix; the optional vector-model term follows it.
const topicOwnerRowsSQL = `SELECT count(*) FROM topics t
	CROSS JOIN topic_values v ON v.topic_id = t.topic_id WHERE t.owner_id = ?`

// topicOwnerStatusSQL reads one owner's not-yet-searchable and awaiting
// figures (arg ?: the owner number; columns in that order). Not yet
// searchable is the owner's value rows, less those with a current-model
// vector, less the non-live values among the rest.
var topicOwnerStatusSQL = `
	WITH nl(nocur) AS (
		SELECT count(*) FROM (` + topicNonLiveCandidatesOwnerSQL + `) c
		CROSS JOIN topic_values v ON v.value_number = c.value_number
		CROSS JOIN topics tp ON tp.topic_id = v.topic_id
		WHERE ` + topicNoCurrentVectorSQL + ` AND NOT coalesce(` + topicValueLiveSQL + `, 0))
	SELECT
		(` + topicOwnerRowsSQL + `)
		- (` + topicOwnerRowsSQL + ` AND v.vector_model = ` + topicCurrentModelSQL + `)
		- nl.nocur,
		` + topicAwaitingOwnerSQL + `
	FROM nl`

// topicAdminStatusSQL reads admin's pending, failed and awaiting totals
// (columns in that order). Pending starts with disjoint indexed ranges of
// values without a current-model vector, less the failed values (the sparse
// failed index), less the non-live not-failed values among what remains;
// failed is the failed rows less the non-live ones. The wide backlog/outcome
// set is also subtracted from pending through the covering model/outcome
// index. Its non-live rows are added back (nl.backlog), and failed rows are
// subtracted only outside the live backlog, so neither set is deducted twice.
// The explicit model ranges keep both wide counts covering-index-only. When
// no current model is recorded, all non-NULL models join the NULL-model range.
// A non-steady phase always has a current model (migration 015's CHECK), so
// the ranges cover every missing-current-vector case with backlog members.
var topicAdminStatusSQL = `
	WITH nl(pending, failed, backlog) AS (
		SELECT count(CASE WHEN ` + topicValuePendingVectorSQL + ` THEN 1 END),
		       count(CASE WHEN ` + topicValueFailedSQL + ` THEN 1 END),
		       count(CASE WHEN ` + topicNoCurrentVectorSQL + ` AND ` + topicValueBacklogOutcomeSQL + ` THEN 1 END)
		FROM (` + topicNonLiveCandidatesAdminSQL + `) c
		CROSS JOIN topic_values v ON v.value_number = c.value_number
		CROSS JOIN topics tp ON tp.topic_id = v.topic_id
		WHERE NOT coalesce(` + topicValueLiveSQL + `, 0))
	SELECT
		(SELECT count(*) FROM topic_values WHERE vector_model IS NULL)
		+ (SELECT count(*) FROM topic_values WHERE vector_model < ` + topicCurrentModelSQL + `)
		+ (SELECT count(*) FROM topic_values WHERE vector_model > ` + topicCurrentModelSQL + `)
		+ (SELECT count(*) FROM topic_values
		   WHERE ` + topicCurrentModelSQL + ` IS NULL AND vector_model IS NOT NULL)
		- (SELECT count(*) FROM topic_values v
		   CROSS JOIN topics tp ON tp.topic_id = v.topic_id
		   WHERE ` + topicValueFailedSQL + ` AND ` + topicNoCurrentVectorSQL + ` AND NOT ` + topicValueBacklogSQL + `)
		- nl.pending
		- (SELECT count(*) FROM topic_values v
		   WHERE (v.vector_model IS NULL OR v.vector_model < ` + topicCurrentModelSQL + `
		          OR v.vector_model > ` + topicCurrentModelSQL + `)
		     AND ` + topicValueBacklogOutcomeSQL + `)
		+ nl.backlog,
		(SELECT count(*) FROM topic_values WHERE failed = 1) - nl.failed,
		` + topicAwaitingAdminSQL + `
	FROM nl`

// topicAdminReembedPhaseSQL counts the wide current-model and other-model
// backlog ranges from migration 015's covering model/first-outcome index.
// The union of non-live candidates and failed rows contains every possible
// exclusion; UNION removes duplicates before either correction. Applying the
// shared full membership/state predicates to these sparse candidates avoids
// a second spelling of liveness or of the phase-end check's awaiting state.
// Rows with no first outcome (Topic work) never enter either wide set.
const topicAdminReembedPhaseSQL = `
	WITH excluded(value_number) AS (
		` + topicNonLiveCandidatesAdminSQL + `
		UNION SELECT value_number FROM topic_values WHERE failed = 1),
	corrections(re_embedded, awaiting) AS (
		SELECT count(CASE WHEN v.vector_model = ` + topicCurrentModelSQL + `
		                   AND NOT (` + topicValueBacklogSQL + ` AND v.failed = 0) THEN 1 END),
		       count(CASE WHEN ` + topicNoCurrentVectorSQL + `
		                   AND NOT coalesce(` + topicValueBacklogStateSQL + `, 0) THEN 1 END)
		FROM excluded c
		CROSS JOIN topic_values v ON v.value_number = c.value_number
		CROSS JOIN topics tp ON tp.topic_id = v.topic_id
		WHERE ` + topicValueBacklogOutcomeSQL + `)
	SELECT
		(SELECT count(*) FROM topic_values v
		 WHERE v.vector_model = ` + topicCurrentModelSQL + ` AND ` + topicValueBacklogOutcomeSQL + `)
		- corrections.re_embedded,
		(SELECT count(*) FROM topic_values v
		 WHERE (v.vector_model IS NULL OR v.vector_model < ` + topicCurrentModelSQL + `
		        OR v.vector_model > ` + topicCurrentModelSQL + `)
		   AND ` + topicValueBacklogOutcomeSQL + `)
		- corrections.awaiting
	FROM corrections`

// readTopicOwnerStatus reads owner's status figures on db in one read
// snapshot.
func readTopicOwnerStatus(ctx context.Context, db *sql.DB, owner string) (TopicOwnerStatus, error) {
	tx, err := beginTopicRead(ctx, db)
	if err != nil {
		return TopicOwnerStatus{}, err
	}
	defer func() { _ = tx.Rollback() }()

	rec, found, err := lookupTopicOwner(ctx, tx, owner)
	if err != nil || !found {
		return TopicOwnerStatus{}, err
	}
	st := TopicOwnerStatus{Usage: rec.Usage}
	args := make([]any, strings.Count(topicOwnerStatusSQL, "?"))
	for i := range args {
		args[i] = rec.OwnerID
	}
	if err := tx.QueryRowContext(ctx, topicOwnerStatusSQL, args...).Scan(&st.NotYetSearchable, &st.AwaitingReembed); err != nil {
		return TopicOwnerStatus{}, fmt.Errorf("topic owner status: %w", err)
	}
	return st, nil
}

// readTopicAdminStatus reads admin's totals on db in one read snapshot.
func readTopicAdminStatus(ctx context.Context, db *sql.DB) (TopicAdminStatus, error) {
	tx, err := beginTopicRead(ctx, db)
	if err != nil {
		return TopicAdminStatus{}, err
	}
	defer func() { _ = tx.Rollback() }()

	var st TopicAdminStatus
	if err := tx.QueryRowContext(ctx, topicAdminStatusSQL).Scan(&st.Pending, &st.Failed, &st.AwaitingReembed); err != nil {
		return TopicAdminStatus{}, fmt.Errorf("topic admin status: %w", err)
	}
	var phase string
	if err := tx.QueryRowContext(ctx, `SELECT phase FROM topic_embedding_state WHERE id = 1`).Scan(&phase); err != nil {
		return TopicAdminStatus{}, fmt.Errorf("topic admin status phase: %w", err)
	}
	if phase == TopicPhaseReembed {
		st.ReembedPhase = &TopicReembedPhaseStatus{}
		if err := tx.QueryRowContext(ctx, topicAdminReembedPhaseSQL).Scan(&st.ReembedPhase.ReEmbedded, &st.ReembedPhase.Awaiting); err != nil {
			return TopicAdminStatus{}, fmt.Errorf("topic admin status progress: %w", err)
		}
	}
	if err := ctx.Err(); err != nil {
		return TopicAdminStatus{}, err
	}
	return st, nil
}

// ReadTopicOwnerStatus returns owner's Topic status figures over the store
// (open, or opened read-only), read in one snapshot: its usage counters and
// its not-yet-searchable and awaiting-re-embedding counts over its own live
// values. An owner with no owner record reads as all zero; nothing is
// created or written.
func (s *Store) ReadTopicOwnerStatus(ctx context.Context, owner string) (TopicOwnerStatus, error) {
	st, err := readTopicOwnerStatus(ctx, s.db, owner)
	if err != nil {
		return TopicOwnerStatus{}, fmt.Errorf("store.ReadTopicOwnerStatus: %w", err)
	}
	return st, nil
}

// ReadTopicAdminStatus returns admin's Topic status totals over every
// owner's live values (SR-2.3's cross-owner read), read in one snapshot.
// ReembedPhase is non-nil only during the Topic re-embed phase; its awaiting
// count uses the phase-end check's shared backlog-state predicate. An error,
// including context cancellation or expiry, returns no partial figures.
func (s *Store) ReadTopicAdminStatus(ctx context.Context) (TopicAdminStatus, error) {
	st, err := readTopicAdminStatus(ctx, s.db)
	if err != nil {
		return TopicAdminStatus{}, fmt.Errorf("store.ReadTopicAdminStatus: %w", err)
	}
	return st, nil
}
