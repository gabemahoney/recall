package store

// Batch spacing: by default 150 ms between batch transactions, across
// processes, on the store's Clock. TopicBatchSpacingEnvVar shortens it for tests.
// Topic batches and the Cutover Purge's batches (TopicTxConnectorPurge) share
// the one record, so each kind is spaced from every other.
//
// A batch kind (TopicTxKind.IsBatch) changes nothing unless the spacing interval
// has passed since the previous batch, in any process, ended; each records its
// end in the batch-spacing record (topic_batch_spacing.last_end_ms, unix
// milliseconds) as its last write. runSpacedBatch reads the record under the
// lock and rolls back an early attempt (TopicTxStats.EarlyAttempt) at once,
// waits the remainder through Store.sleep with the lock released and tries
// again. A recorded end a whole millisecond or more ahead of the clock is a
// clock step, waited out once. Single-transaction writes, lease releases and
// seeding are never spaced; runTopicTx sends exactly the batch kinds here.
//
// The rule, why the gap matters (the busy handler's re-poll intervals), early
// attempts, the clock step and the scope are in docs/architecture/topics.md,
// section "Batch spacing".

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"time"
)

// TopicBatchSpacing is the default least time between the end of a batch
// transaction (a Topic batch or a Cutover Purge batch) and the start of the
// next, in any process.
const TopicBatchSpacing = 150 * time.Millisecond

// TopicBatchSpacingEnvVar is a test-only shortening of TopicBatchSpacing,
// read once at writable Open. It is a positive whole number of milliseconds
// no larger than the default; empty, malformed, nonpositive and larger values
// keep the default. Operators leave it unset; read-only opens ignore it.
const TopicBatchSpacingEnvVar = "RECALL_TOPIC_BATCH_SPACING_MS"

// ResolveTopicBatchSpacing applies the seam's parsing rules to an explicit
// value, so testkit checks the interval its child's environment requests.
// It never reads the process environment.
func ResolveTopicBatchSpacing(raw string) time.Duration {
	return topicDurationMS(raw, TopicBatchSpacing)
}

func topicDurationMS(raw string, fallback time.Duration) time.Duration {
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n <= 0 || n > fallback.Milliseconds() {
		return fallback
	}
	return time.Duration(n) * time.Millisecond
}

func (s *Store) batchSpacing() time.Duration {
	if s.topicBatchSpacing > 0 {
		return s.topicBatchSpacing
	}
	return TopicBatchSpacing
}

// sleepFunc waits d, or until ctx is done, and returns ctx's error in
// that case. It is the seam beside Clock: Store.sleeper.
type sleepFunc func(ctx context.Context, d time.Duration) error

// SetTopicSleep installs the wait the batch-spacing runner makes, beside
// SetClock, so a test outside this package (the clean-up worker's) can fake
// the spacing wait with its fake clock. Nil restores the real timer. Callers
// must not swap it concurrently with an in-flight batch.
func (s *Store) SetTopicSleep(f func(ctx context.Context, d time.Duration) error) { s.sleeper = f }

// sleep waits d through the store's sleep seam: a real timer by default.
// It returns at once, with ctx's error, when ctx is done.
func (s *Store) sleep(ctx context.Context, d time.Duration) error {
	if s.sleeper != nil {
		return s.sleeper(ctx, d)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

const (
	readBatchSpacingSQL  = `SELECT last_end_ms FROM topic_batch_spacing WHERE id = 1`
	writeBatchSpacingSQL = `UPDATE topic_batch_spacing SET last_end_ms = ? WHERE id = 1`
	noHeldSpacingEnd     = int64(-1)
)

// runSpacedBatch runs fn as one batch transaction of kind, spaced from the
// previous one. It returns the record of the attempt that ran fn, or of the
// last attempt when ctx ends during a wait (which then returns promptly,
// with ctx's error and nothing changed).
func (s *Store) runSpacedBatch(ctx context.Context, kind TopicTxKind, fn func(*topicTx) error) (TopicTxStats, error) {
	spacing := s.batchSpacing()
	// heldEnd is a future end already waited out once: while the record
	// still holds it, the batch proceeds.
	heldEnd := noHeldSpacingEnd
	for {
		var wait time.Duration
		var future bool
		var seen int64
		gate := func(t *topicTx) (bool, error) {
			var end sql.NullInt64
			if err := t.tx.QueryRowContext(ctx, readBatchSpacingSQL).Scan(&end); err != nil {
				return false, fmt.Errorf("read batch spacing: %w", err)
			}
			if !end.Valid || end.Int64 == heldEnd {
				return false, nil
			}
			endAt := time.UnixMilli(end.Int64)
			now := t.stats.Began
			remainder := endAt.Add(spacing).Sub(now)
			if remainder <= 0 {
				return false, nil
			}
			// The end is rounded up to the millisecond, so a previous batch
			// that committed within that millisecond leaves an end up to (not
			// including) 1 ms ahead of this Began without any clock step. Only
			// an end a whole millisecond or more ahead is a step; anything
			// less is an ordinary early attempt, whose retry compares its own
			// Began again.
			seen, future, wait = end.Int64, endAt.Sub(now) >= time.Millisecond, remainder
			if future {
				wait = spacing
			}
			return true, nil
		}
		body := func(t *topicTx) error {
			if err := fn(t); err != nil {
				return err
			}
			return s.recordBatchEnd(ctx, t)
		}
		stats, early, err := s.runTopicAttempt(ctx, kind, gate, body)
		if err != nil || !early {
			return stats, err
		}
		heldEnd = noHeldSpacingEnd
		if future {
			heldEnd = seen
		}
		if err := s.sleep(ctx, wait); err != nil {
			return stats, err
		}
	}
}

// recordBatchEnd writes the batch's end into the batch-spacing record, as
// the last write before commit, and notes it in the transaction record.
func (s *Store) recordBatchEnd(ctx context.Context, t *topicTx) error {
	// The end is rounded up to the millisecond, so the recorded end is never
	// earlier than the real one and a batch never begins short of the spacing.
	now := s.now()
	ms := now.UnixMilli()
	if time.UnixMilli(ms).Before(now) {
		ms++
	}
	ms = max(ms, 0)
	if _, err := t.execBookkeeping(ctx, TopicBookBatchSpacing, TopicStmtUpdate, writeBatchSpacingSQL, ms); err != nil {
		return fmt.Errorf("record batch end: %w", err)
	}
	t.stats.SpacingEnd = time.UnixMilli(ms).UTC()
	return nil
}
