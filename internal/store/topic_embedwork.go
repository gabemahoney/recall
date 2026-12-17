package store

// Background Topic embedding selection and outcomes. Pending values precede
// key-change re-embedding, then
// due failed retries. Key-change work waits during the message upgrade;
// otherwise it includes current-model backlog members awaiting newer keys.
// Selection snapshots their effective Topic's latest key version and keys;
// conditional outcomes coalesce changes without storing obsolete results.
// Backlog selection runs only in the Topic phase, taking backlog-state members in
// model/first-outcome/value-number order before due failed members.
//
// Selection and phase-end checks compose owner-qualified indexed passes in
// one read snapshot. The approved background read-only checks exception lets
// each pass inspect that owner's stored rows at most once, including rows
// awaiting purge, without a write lock or owner lease. Each pass records actual entries
// read; selection's bounded heap retains only the requested best candidates.
// No vector table is read. Foreground and write-transaction bounds are intact.
// Ordinary work partitions disjoint indexed noncurrent-model, failed and
// awaiting ranges; upgrade checks seek model/outcome ranges, and backlog
// selection stops at an ordered prefix. Phase checks retain the owner stream.
// Design: docs/architecture/topics.md, the read bounds and background embedding.
//
// A spaced worker transaction conditionally applies mixed successes,
// refusals and charged failures with one set UPDATE. Success replaces its
// model's vector atomically by point delete/insert. Failure keeps vectors.
// Migration 015's charged_failures counts consecutive malformed attempts;
// failed_retries is zero on entry to failed and advances on each failed
// retry. By default it encodes durable delays of 1, 2, 4, 8, 16, then 30 minutes.

import (
	"container/heap"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"time"

	sqlitevec "github.com/asg017/sqlite-vec-go-bindings/ncruces"
)

// TopicEmbedCandidate contains the snapshot facts needed to build one input.
// TopicID is the effective Topic, including an outstanding physical merge.
type TopicEmbedCandidate struct {
	ValueNumber int64
	Owner       string
	TopicID     int64
	KeyVersion  int64
	Keys        []string
	Bytes       []byte
	ownerID     int64
}

// TopicEmbedWork is one consistent selection and its current Topic model.
type TopicEmbedWork struct {
	Model       string
	PhaseNumber int64
	Candidates  []TopicEmbedCandidate
}

const selectTopicEmbedOwnerSQL = `SELECT owner_id, owner FROM topic_owners
	WHERE owner_id > ? ORDER BY owner_id LIMIT 1`

const topicEmbedDueSQL = `(` + topicValueFailedSQL + ` AND NOT ` + topicValueBacklogSQL + ` AND v.retry_due_ms <= ?)`

// Each noncurrent-model nonfailed entry and each failed entry is returned,
// including exclusions. Migration 018 partitions these owner-qualified ranges
// from the awaiting range without rereads. No SQL sort materializes the owner;
// the bounded heap supplies global ordering. Bytes are fetched only if eligible.
const selectTopicEmbedValuesSQL = `WITH owner_values AS (
	SELECT * FROM topic_values INDEXED BY topic_values_nonfailed_by_owner_model
	WHERE owner_id = ? AND failed = 0 AND vector_model IS NULL
	UNION ALL SELECT * FROM topic_values INDEXED BY topic_values_nonfailed_by_owner_model
	WHERE owner_id = ? AND failed = 0 AND vector_model < ` + topicCurrentModelSQL + `
	UNION ALL SELECT * FROM topic_values INDEXED BY topic_values_nonfailed_by_owner_model
	WHERE owner_id = ? AND failed = 0 AND vector_model > ` + topicCurrentModelSQL + `
	UNION ALL SELECT * FROM topic_values INDEXED BY topic_values_failed_by_owner
	WHERE owner_id = ? AND failed = 1)
	SELECT v.value_number, target.topic_id, target.key_version,
	CASE WHEN ` + topicValueLiveSQL + ` AND (` + topicValuePendingSQL + ` OR ` + topicEmbedDueSQL + `)
	     THEN v.bytes END,
	coalesce(` + topicValueLiveSQL + ` AND ` + topicValuePendingSQL + `, 0),
	coalesce(` + topicValueLiveSQL + ` AND ` + topicEmbedDueSQL + `, 0), v.retry_due_ms,
	NULL, NULL
	FROM owner_values v
	LEFT JOIN topics tp ON tp.topic_id = v.topic_id AND tp.owner_id = v.owner_id
	LEFT JOIN topics target ON target.topic_id = ` + topicValueTopicSQL + ` AND target.owner_id = v.owner_id`

// The explicit partial index retains 015's narrow Topic/model/key-version
// access while excluding failures already visited in the owner ranges. Every
// raw range entry reaches the cursor, even when liveness excludes it. Ordering
// uses effective placement in the heap, so no position ORDER BY can make the
// planner prefer the Topic/position autoindex or sort an unbounded SQL result.
var selectTopicEmbedAwaitingSQL = `SELECT v.value_number, target.topic_id, target.key_version,
	CASE WHEN ` + topicValueAwaitingSQL(`target.key_version`) + ` THEN v.bytes END,
	coalesce(` + topicValueAwaitingSQL(`target.key_version`) + `, 0), ` + topicValuePositionSQL + `
	FROM topics tp
	CROSS JOIN topics target ON target.topic_id = ` + topicValueTopicSQL + ` AND target.owner_id = tp.owner_id
	CROSS JOIN topic_values v INDEXED BY topic_values_nonfailed_by_topic_model
	ON v.topic_id = tp.topic_id AND v.owner_id = tp.owner_id AND v.failed = 0
	AND ` + topicValueAwaitingRangeSQL(`target.key_version`) + `
	WHERE tp.owner_id = ?`

const topicEmbedBacklogDueSQL = `(` + topicValueBacklogSQL + ` AND ` + topicValueFailedSQL + ` AND v.retry_due_ms <= ?)`

type topicEmbedRanked struct {
	candidate TopicEmbedCandidate
	failed    bool
	awaiting  bool
	position  int64
	due       int64
	model     sql.NullString
	first     int64
}

func topicEmbedBefore(a, b topicEmbedRanked) bool {
	if a.failed != b.failed {
		return !a.failed
	}
	if a.failed && a.due != b.due {
		return a.due < b.due
	}
	if a.awaiting != b.awaiting {
		return !a.awaiting
	}
	if a.awaiting {
		if a.candidate.KeyVersion != b.candidate.KeyVersion {
			return a.candidate.KeyVersion < b.candidate.KeyVersion
		}
		if a.position != b.position {
			return a.position < b.position
		}
	}
	if !a.failed {
		if a.model.Valid != b.model.Valid {
			return !a.model.Valid
		}
		if a.model.String != b.model.String {
			return a.model.String < b.model.String
		}
		if a.first != b.first {
			return a.first < b.first
		}
	}
	return a.candidate.ValueNumber < b.candidate.ValueNumber
}

// The worst retained candidate is at the root.
type topicEmbedHeap []topicEmbedRanked

func (h topicEmbedHeap) Len() int           { return len(h) }
func (h topicEmbedHeap) Less(i, j int) bool { return topicEmbedBefore(h[j], h[i]) }
func (h topicEmbedHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *topicEmbedHeap) Push(v any)        { *h = append(*h, v.(topicEmbedRanked)) }
func (h *topicEmbedHeap) Pop() any {
	last := len(*h) - 1
	v := (*h)[last]
	(*h)[last] = topicEmbedRanked{}
	*h = (*h)[:last]
	return v
}

// SelectTopicEmbedWork selects up to limit candidates globally, pending oldest
// first, then awaiting values by effective Topic key version and placement,
// then due failures earliest first (due at Store.now is eligible). Awaiting
// work includes backlog members except during the message upgrade.
// All owners and keys share one read snapshot; limit bounds retained memory,
// not the number of raw entries inspected. Each owner's read-only record is
// published after its cursor closes, while the shared snapshot remains open.
func (s *Store) SelectTopicEmbedWork(ctx context.Context, limit int) (TopicEmbedWork, error) {
	return s.selectTopicEmbed(ctx, limit, false)
}

// SelectTopicEmbedBacklog shares selection's candidate shape and read-only
// bounds. It selects nothing outside the Topic phase. Retry eligibility uses
// Store.now, never the worker's polling clock. Already embedded and current-
// model key-change work never qualifies as a nonfailed backlog candidate.
func (s *Store) SelectTopicEmbedBacklog(ctx context.Context, limit int) (TopicEmbedWork, error) {
	return s.selectTopicEmbed(ctx, limit, true)
}

func (s *Store) selectTopicEmbed(ctx context.Context, limit int, backlog bool) (TopicEmbedWork, error) {
	out := TopicEmbedWork{Candidates: []TopicEmbedCandidate{}}
	if limit < 1 || limit > TopicValueReadBound {
		return out, errors.New("store.SelectTopicEmbedWork: candidate limit is outside the read bound")
	}
	tx, err := beginTopicRead(ctx, s.db)
	if err != nil {
		return out, err
	}
	defer func() { _ = tx.Rollback() }()
	state, err := ReadTopicEmbeddingState(ctx, tx)
	if err != nil {
		return out, err
	}
	out.Model = state.CurrentModel
	out.PhaseNumber = state.PhaseNumber
	if out.Model == "" || (backlog && state.Phase != TopicPhaseReembed) {
		return out, nil
	}
	now := s.now().UnixMilli()
	best := topicEmbedHeap{}
	var lastOwner int64
	for {
		var ownerID int64
		var owner string
		err := tx.QueryRowContext(ctx, selectTopicEmbedOwnerSQL, lastOwner).Scan(&ownerID, &owner)
		if errors.Is(err, sql.ErrNoRows) {
			break
		}
		if err != nil {
			return TopicEmbedWork{}, fmt.Errorf("select topic work owner: %w", err)
		}
		lastOwner = ownerID
		if err := s.selectTopicEmbedOwner(ctx, tx, ownerID, owner, now, limit, &best, backlog, state); err != nil {
			return TopicEmbedWork{}, err
		}
	}
	sort.Slice(best, func(i, j int) bool { return topicEmbedBefore(best[i], best[j]) })
	keys := make(map[int64][]string)
	for _, ranked := range best {
		candidate := ranked.candidate
		written, found := keys[candidate.TopicID]
		if !found {
			rows, err := readTopicKeyRows(ctx, tx, candidate.TopicID, candidate.ownerID)
			if err != nil {
				return TopicEmbedWork{}, err
			}
			written = topicKeyRowsWritten(rows)
			keys[candidate.TopicID] = written
		}
		candidate.Keys = written
		out.Candidates = append(out.Candidates, candidate)
	}
	return out, nil
}

func (s *Store) selectTopicEmbedOwner(ctx context.Context, tx *sql.Tx, ownerID int64, owner string, now int64, limit int, best *topicEmbedHeap, backlog bool, state TopicEmbeddingState) error {
	stats := TopicTxStats{Kind: TopicTxWorkerSelection, ReadOnly: true, Began: s.now()}
	defer func() {
		stats.Ended = s.now()
		s.publishTopicTx(stats)
	}()
	if backlog {
		return selectTopicBacklogOwner(ctx, tx, ownerID, owner, now, limit, best, &stats, state.CurrentModel)
	}
	if state.Phase != TopicPhaseSteady && state.UpgradeStartNumber != nil {
		if err := selectTopicUpgradeWorkOwner(ctx, tx, ownerID, owner, now, limit, best, &stats, state); err != nil {
			return err
		}
		if state.Phase == TopicPhaseMessageUpgrade {
			return nil
		}
		return selectTopicEmbedAwaiting(ctx, tx, ownerID, owner, limit, best, &stats)
	}
	query := selectTopicEmbedValuesSQL
	args := []any{ownerID, ownerID, ownerID, ownerID, now, now}
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("select topic work values: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		stats.ValueRowsRead++
		candidate := TopicEmbedCandidate{Owner: owner, ownerID: ownerID}
		var topicID, version, due sql.NullInt64
		var pending, failed bool
		var model sql.NullString
		var first sql.NullInt64
		if err := rows.Scan(&candidate.ValueNumber, &topicID, &version, &candidate.Bytes, &pending, &failed, &due, &model, &first); err != nil {
			return fmt.Errorf("read topic work candidate: %w", err)
		}
		if !pending && !failed {
			continue
		}
		candidate.TopicID, candidate.KeyVersion = topicID.Int64, version.Int64
		ranked := topicEmbedRanked{candidate: candidate, failed: failed, due: due.Int64, model: model, first: first.Int64}
		best.retain(ranked, limit)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	if state.Phase == TopicPhaseMessageUpgrade {
		return nil
	}
	return selectTopicEmbedAwaiting(ctx, tx, ownerID, owner, limit, best, &stats)
}

func (h *topicEmbedHeap) retain(candidate topicEmbedRanked, limit int) {
	if h.Len() < limit {
		heap.Push(h, candidate)
	} else if topicEmbedBefore(candidate, (*h)[0]) {
		(*h)[0] = candidate
		heap.Fix(h, 0)
	}
}

func selectTopicEmbedAwaiting(ctx context.Context, tx *sql.Tx, ownerID int64, owner string, limit int, best *topicEmbedHeap, stats *TopicTxStats) error {
	rows, err := tx.QueryContext(ctx, selectTopicEmbedAwaitingSQL, ownerID)
	if err != nil {
		return fmt.Errorf("select topic key-change values: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		stats.ValueRowsRead++
		ranked := topicEmbedRanked{candidate: TopicEmbedCandidate{Owner: owner, ownerID: ownerID}, awaiting: true}
		var eligible bool
		if err := rows.Scan(&ranked.candidate.ValueNumber, &ranked.candidate.TopicID, &ranked.candidate.KeyVersion,
			&ranked.candidate.Bytes, &eligible, &ranked.position); err != nil {
			return fmt.Errorf("read topic key-change candidate: %w", err)
		}
		if eligible {
			best.retain(ranked, limit)
		}
	}
	return rows.Err()
}

// TopicReembedCheck reports the phase and number read in one snapshot. Holds
// is true only in the Topic phase when neither end condition has a blocker.
type TopicReembedCheck struct {
	InPhase     bool
	PhaseNumber int64
	Holds       bool
}

// Return every owner entry, including exclusions, so the record reports
// actual reads. Both conditions share this one traversal: no reread ranges,
// hidden EXISTS/LIMIT exclusions, value bytes or vector-table access.
const checkTopicReembedOwnerSQL = `SELECT coalesce(` + topicValueBacklogStateSQL + `, 0),
	coalesce(` + topicValuePhaseAttemptSQL + `, 0)
	FROM topic_values v INDEXED BY topic_values_by_owner_number
	LEFT JOIN topics tp ON tp.topic_id = v.topic_id AND tp.owner_id = v.owner_id
	WHERE v.owner_id = ? AND v.failed IN (0, 1) ORDER BY v.value_number`

// CheckTopicReembedPhase checks both end conditions in one read-only snapshot
// outside any write transaction. Each owner stream uses the background
// read-only checks exception and records all inspected entries, even skipped
// retained rows. It takes no write lock or lease and keeps constant memory.
func (s *Store) CheckTopicReembedPhase(ctx context.Context) (TopicReembedCheck, error) {
	var out TopicReembedCheck
	tx, err := beginTopicRead(ctx, s.db)
	if err != nil {
		return out, err
	}
	defer func() { _ = tx.Rollback() }()
	state, err := ReadTopicEmbeddingState(ctx, tx)
	if err != nil {
		return out, err
	}
	out.InPhase, out.PhaseNumber = state.Phase == TopicPhaseReembed, state.PhaseNumber
	if !out.InPhase {
		return out, nil
	}
	var lastOwner int64
	for {
		var ownerID int64
		var owner string
		err := tx.QueryRowContext(ctx, selectTopicEmbedOwnerSQL, lastOwner).Scan(&ownerID, &owner)
		if errors.Is(err, sql.ErrNoRows) {
			out.Holds = true
			return out, nil
		}
		if err != nil {
			return out, fmt.Errorf("read Topic phase check owner: %w", err)
		}
		lastOwner = ownerID
		blocked, err := s.checkTopicReembedOwner(ctx, tx, ownerID)
		if err != nil || blocked {
			return out, err
		}
	}
}

func (s *Store) checkTopicReembedOwner(ctx context.Context, tx *sql.Tx, ownerID int64) (bool, error) {
	stats := TopicTxStats{Kind: TopicTxPhaseCheck, ReadOnly: true, Began: s.now()}
	defer func() {
		stats.Ended = s.now()
		s.publishTopicTx(stats)
	}()
	rows, err := tx.QueryContext(ctx, checkTopicReembedOwnerSQL, ownerID)
	if err != nil {
		return false, fmt.Errorf("read Topic phase check values: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		stats.ValueRowsRead++
		var awaiting, needsAttempt bool
		if err := rows.Scan(&awaiting, &needsAttempt); err != nil {
			return false, fmt.Errorf("read Topic phase check state: %w", err)
		}
		if awaiting || needsAttempt {
			return true, nil
		}
	}
	return false, rows.Err()
}

// TopicEmbedOutcomeKind is an already-classified single-input outcome.
// Unavailability is not an attempt and has no store outcome.
type TopicEmbedOutcomeKind string

const (
	TopicEmbedSuccess        TopicEmbedOutcomeKind = "success"
	TopicEmbedRefused        TopicEmbedOutcomeKind = "refused_whole"
	TopicEmbedChargedFailure TopicEmbedOutcomeKind = "charged_failure"
)

// TopicEmbedOutcome carries selection guards and the outcome to record.
// Owner scopes the lookup; the vector partition identity is read durably.
type TopicEmbedOutcome struct {
	Owner       string
	ValueNumber int64
	KeyVersion  int64
	Model       string
	Kind        TopicEmbedOutcomeKind
	Vector      []float32
}

// TopicEmbedWriteResult reports applied/discarded counts and the final batch
// record. Earlier rolled-back lease/spacing attempts are observer-visible.
type TopicEmbedWriteResult struct {
	Applied     int
	Discarded   int
	Transaction TopicTxStats
}

const (
	topicChargedFailureThreshold = 3
	topicRetryInitialDelay       = time.Minute
	topicRetryMaximumDelay       = 30 * time.Minute
)

// TopicRetryInitialEnvVar is a test-only shortening of the initial failed
// retry delay, captured at writable Open. Positive whole milliseconds up to
// one minute replace the default; all other values keep it. Existing due
// timestamps, retry doubling and the maximum delay are unchanged. Read-only
// opens ignore it, and operators leave it unset.
const TopicRetryInitialEnvVar = "RECALL_TOPIC_RETRY_INITIAL_MS"

const readTopicEmbedOutcomeSQL = `SELECT o.owner_id, o.owner, target.key_version,
	v.failed, v.charged_failures, v.failed_retries
	FROM topic_owners o
	JOIN topic_values v ON v.owner_id = o.owner_id AND v.value_number = ?
	JOIN topics tp ON tp.topic_id = v.topic_id AND tp.owner_id = o.owner_id
	JOIN topics target ON target.topic_id = ` + topicValueTopicSQL + ` AND target.owner_id = o.owner_id
	WHERE o.owner = ? AND ` + topicValueLiveSQL

// One set UPDATE for every outcome class. Existing vector facts remain intact
// for failures; subthreshold charges never set a first outcome.
const writeTopicEmbedOutcomesSQL = `WITH outcomes AS (
	SELECT json_extract(value, '$.number') AS number,
	       json_extract(value, '$.owner') AS owner_id,
	       json_extract(value, '$.model') AS model,
	       json_extract(value, '$.version') AS version,
	       json_extract(value, '$.success') AS success,
	       json_extract(value, '$.failed') AS failed,
	       json_extract(value, '$.charges') AS charges,
	       json_extract(value, '$.retries') AS retries,
	       json_extract(value, '$.due') AS due
	FROM json_each(?))
	UPDATE topic_values AS v SET
	vector_model = CASE WHEN o.success THEN o.model ELSE v.vector_model END,
	vector_key_version = CASE WHEN o.success THEN o.version ELSE v.vector_key_version END,
	failed = o.failed, charged_failures = o.charges, failed_retries = o.retries,
	retry_due_ms = o.due,
	first_outcome_phase = CASE WHEN o.success OR o.failed THEN coalesce(v.first_outcome_phase, ?) ELSE v.first_outcome_phase END,
	latest_attempt_phase = max(coalesce(v.latest_attempt_phase, 0), ?)
	FROM outcomes o WHERE v.value_number = o.number AND v.owner_id = o.owner_id`

type topicEmbedRowOutcome struct {
	Number  int64  `json:"number"`
	OwnerID int64  `json:"owner"`
	Model   string `json:"model"`
	Version int64  `json:"version"`
	Success bool   `json:"success"`
	Failed  bool   `json:"failed"`
	Charges int64  `json:"charges"`
	Retries int64  `json:"retries"`
	Due     *int64 `json:"due"`
}

// topicEmbedLeaseRetry redirects RetryTopicWrite to a different blocked owner.
// It deliberately does not wrap ErrTopicLeaseHeld, so the current owner's
// retry exits before the next owner's shared retry mechanism takes over.
type topicEmbedLeaseRetry struct{ owner string }

func (*topicEmbedLeaseRetry) Error() string { return "topic embed outcome owner lease is held" }

// topicEmbedLeaseCleanup rolls back the mixed outcome transaction before an
// expired lease is abandoned. An abandonment can change a staged Topic and its
// keys, so each owner needs a separate bounded transaction.
type topicEmbedLeaseCleanup struct{ ownerID int64 }

func (*topicEmbedLeaseCleanup) Error() string { return "topic embed outcome owner lease is expired" }

// WriteTopicEmbedOutcomes atomically records a mixed batch, dropping outcomes
// whose live/key-version/model guards are stale, for all classes. It waits for
// each affected owner's lease through RetryTopicWrite, with no transaction held
// while waiting. Expired leases are resolved in separate one-owner spaced
// transactions before retrying all outcome guards and leases atomically.
func (s *Store) WriteTopicEmbedOutcomes(ctx context.Context, outcomes []TopicEmbedOutcome) (TopicEmbedWriteResult, error) {
	var out TopicEmbedWriteResult
	if len(outcomes) == 0 {
		return out, nil
	}
	if len(outcomes) > TopicValueReadBound {
		return out, ErrTopicReadBound
	}
	seen := make(map[int64]bool, len(outcomes))
	// Serialization does not depend on durable guards. Keep it outside the
	// write lock, including on retries for a held or expired owner lease.
	vectors := make(map[int64][]byte, len(outcomes))
	for _, outcome := range outcomes {
		if outcome.Owner == "" || outcome.Model == "" || outcome.ValueNumber < 1 || outcome.KeyVersion < 1 || seen[outcome.ValueNumber] {
			return out, errors.New("store.WriteTopicEmbedOutcomes: invalid or duplicate outcome")
		}
		seen[outcome.ValueNumber] = true
		switch outcome.Kind {
		case TopicEmbedSuccess:
			if len(outcome.Vector) != EmbeddingDim {
				return out, errors.New("store.WriteTopicEmbedOutcomes: wrong vector dimension")
			}
			for _, component := range outcome.Vector {
				if math.IsNaN(float64(component)) || math.IsInf(float64(component), 0) {
					return out, errors.New("store.WriteTopicEmbedOutcomes: non-finite vector")
				}
			}
			blob, err := sqlitevec.SerializeFloat32(outcome.Vector)
			if err != nil {
				return out, fmt.Errorf("store.WriteTopicEmbedOutcomes: serialize vector: %w", err)
			}
			vectors[outcome.ValueNumber] = blob
		case TopicEmbedRefused, TopicEmbedChargedFailure:
		default:
			return out, errors.New("store.WriteTopicEmbedOutcomes: unknown outcome kind")
		}
	}
	waitOwner := outcomes[0].Owner
	for {
		err := s.RetryTopicWrite(ctx, waitOwner, func() error {
			out.Applied, out.Discarded = 0, 0
			stats, err := s.runTopicTx(ctx, TopicTxWorker, func(t *topicTx) error {
				return s.writeTopicEmbedOutcomes(ctx, t, outcomes, vectors, waitOwner, &out)
			})
			out.Transaction = stats
			return err
		})
		var cleanup *topicEmbedLeaseCleanup
		if errors.As(err, &cleanup) {
			// Re-read this owner's lease under the lock: it may have been
			// renewed, published or replaced since the mixed attempt. A held
			// lease is left alone and the next attempt uses the shared wait.
			_, err = s.runTopicTx(ctx, TopicTxLeaseSweep, func(t *topicTx) error {
				_, err := s.checkTopicLease(ctx, t, cleanup.ownerID)
				return err
			})
			if err == nil {
				continue
			}
		}
		var retry *topicEmbedLeaseRetry
		if errors.As(err, &retry) {
			waitOwner = retry.owner
			continue
		}
		if err != nil {
			out.Applied, out.Discarded = 0, 0
			return out, fmt.Errorf("store.WriteTopicEmbedOutcomes: %w", err)
		}
		return out, nil
	}
}

func (s *Store) writeTopicEmbedOutcomes(ctx context.Context, t *topicTx, outcomes []TopicEmbedOutcome, vectors map[int64][]byte, waitOwner string, out *TopicEmbedWriteResult) error {
	state, err := ReadTopicEmbeddingState(ctx, t)
	if err != nil {
		return err
	}
	now := s.now()
	rows := make([]topicEmbedRowOutcome, 0, len(outcomes))
	successes := make([]TopicEmbedOutcome, 0, len(outcomes))
	vectorKeys := []string{}
	checkedOwners := map[int64]bool{}
	var guards *sql.Stmt
	defer func() {
		if guards != nil {
			// QueryRow.Scan closes the rows, resetting the ncruces statement
			// and reporting read/reset errors. Finalizing this reset statement
			// cannot add an execution error or supersede the checked error.
			_ = guards.Close()
		}
	}()
	for _, outcome := range outcomes {
		if outcome.Model != state.CurrentModel {
			out.Discarded++
			continue
		}
		if err := t.reads.charge(); err != nil {
			return err
		}
		if guards == nil {
			guards, err = t.tx.PrepareContext(ctx, readTopicEmbedOutcomeSQL)
			if err != nil {
				return fmt.Errorf("prepare topic outcome guards: %w", err)
			}
		}
		row := topicEmbedRowOutcome{Number: outcome.ValueNumber, Model: outcome.Model, Version: outcome.KeyVersion}
		var owner string
		var version int64
		err := guards.QueryRowContext(ctx, outcome.ValueNumber, outcome.Owner).Scan(
			&row.OwnerID, &owner, &version, &row.Failed, &row.Charges, &row.Retries)
		if errors.Is(err, sql.ErrNoRows) || (err == nil && version != outcome.KeyVersion) {
			out.Discarded++
			continue
		}
		if err != nil {
			return fmt.Errorf("read topic outcome guards: %w", err)
		}
		if !checkedOwners[row.OwnerID] {
			// Never abandon a lease in this mixed transaction: multiple
			// owners' staged adds could exceed its two-Topic/key-set bound.
			var stageID, expires sql.NullInt64
			if err := t.QueryRowContext(ctx, readOwnerLeaseSQL, row.OwnerID).Scan(&stageID, &expires); err != nil {
				return fmt.Errorf("read topic outcome owner lease: %w", err)
			}
			if stageID.Valid {
				if leaseExpired(expires.Int64, s.now(), s.TopicLeasePeriod()) {
					return &topicEmbedLeaseCleanup{ownerID: row.OwnerID}
				}
				if owner == waitOwner {
					return ErrTopicLeaseHeld
				}
				return &topicEmbedLeaseRetry{owner: owner}
			}
			checkedOwners[row.OwnerID] = true
		}
		if outcome.Kind == TopicEmbedSuccess {
			row.Success, row.Failed, row.Charges, row.Retries = true, false, 0, 0
			outcome.Owner = owner
			successes = append(successes, outcome)
			vectorKeys = append(vectorKeys, topicVectorKey(outcome.ValueNumber, outcome.Model))
		} else {
			wasFailed := row.Failed
			if outcome.Kind == TopicEmbedChargedFailure {
				row.Charges++
			}
			row.Failed = wasFailed || outcome.Kind == TopicEmbedRefused || row.Charges >= topicChargedFailureThreshold
			if row.Failed {
				if wasFailed {
					row.Retries++
				} else {
					row.Retries = 0
				}
				delay := topicRetryInitialDelay
				if s.topicRetryInitial > 0 {
					delay = s.topicRetryInitial
				}
				for retry := int64(0); retry < row.Retries && delay < topicRetryMaximumDelay; retry++ {
					delay = min(delay*2, topicRetryMaximumDelay)
				}
				due := now.Add(delay).UnixMilli()
				row.Due = &due
			}
		}
		rows = append(rows, row)
	}
	if len(rows)+2*len(successes) > TopicRowBudget {
		return ErrTopicRowBudget
	}
	if len(successes) > TopicVectorCap {
		return ErrTopicVectorCap
	}
	if len(vectorKeys) != 0 {
		if _, err := t.deleteTopicVectors(ctx, vectorKeys); err != nil {
			return err
		}
	}
	if len(successes) != 0 {
		// Reusing the statement avoids compiling the vec0 insert once for
		// every success while the transaction holds the global write lock.
		insert, err := t.tx.PrepareContext(ctx, insertTopicVectorSQL)
		if err != nil {
			return fmt.Errorf("prepare topic outcome vector insert: %w", err)
		}
		defer func() {
			// ncruces Exec resets the statement and returns execution/reset
			// errors, checked below. Finalization cannot add an execution
			// error after that reset, including when an insert failed.
			_ = insert.Close()
		}()
		for _, success := range successes {
			if _, err := t.execVectorPrepared(ctx, insert, TopicStmtInsert, TopicVectorInsert,
				topicVectorKey(success.ValueNumber, success.Model), success.Owner, success.Model, vectors[success.ValueNumber]); err != nil {
				return fmt.Errorf("insert topic outcome vector: %w", err)
			}
		}
	}
	if len(rows) != 0 {
		batch, err := json.Marshal(rows)
		if err != nil {
			return fmt.Errorf("encode topic outcomes: %w", err)
		}
		if _, err := t.execValues(ctx, TopicStmtUpdate, writeTopicEmbedOutcomesSQL, string(batch), state.PhaseNumber, state.PhaseNumber); err != nil {
			return err
		}
	}
	out.Applied = len(rows)
	return nil
}
