package store

// Batch spacing: 150 ms between Topic batch transactions, across
// processes, on the store's Clock (SR-8.1, SR-2.3; Resolutions 42 and 62).
// Design: this comment.
//
// # The rule and why
//
// A Topic batch transaction (TopicTxKind.IsBatch: a staged write's lease,
// renewal, staging and publish transactions, a merge's completion, clean-up
// with its chunk deletions and compaction batches, the expired-lease sweep,
// the vector-deletion and stale passes, the embed worker's writes) changes
// nothing unless at least TopicBatchSpacing has passed since the previous
// one, in any process, ended. Each records its end in the one
// batch-spacing record (topic_batch_spacing.last_end_ms, unix
// milliseconds) as its last write, just before commit. The point is the
// gap: a writer waiting for the write lock (a message query's query-log
// write included) must get a chance at it between Topic batches.
//
// recall's busy handler (ncruces/go-sqlite3 v0.20.0, the prebuilt WASM
// build embedded by sqlite-vec-go-bindings v0.1.6; SRD "Verified behaviour
// and measurements", SQLite's busy handler) re-polls a waiting writer
// after 1, 2, 5, 10, 15, 20, 25, 25, 25, 50 and 50 ms and then every 100
// ms, each wait cut short by the time left before the timeout. The gap is
// longer than the longest interval, so every waiting writer tries for the
// lock at least once in each gap; which waiter gets it is not determined.
//
// # Early attempts
//
// The runner begins the transaction, which takes the lock, and reads the
// spacing record, and the time it compares with the recorded end is the
// begin time the transaction record logs (Began). If the record's end is
// less than the spacing before it, the attempt is early: it rolls back at
// once, having read only that record and changed nothing, is recorded as
// an early attempt (TopicTxStats.EarlyAttempt), waits until the spacing
// after that end (the remainder, exactly, on the Clock) with the lock
// released, and tries again. So, barring a clock step, every batch that
// changed anything logs a Began at least the spacing after the previous
// recorded end.
//
// # A clock step
//
// A recorded end a whole millisecond or more later than the current time
// means the wall clock stepped back (an end less than a millisecond ahead is
// the round-up of the previous batch's end, not a step, and is an ordinary
// early attempt). The batch treats that end as the moment it read it: it releases the
// lock, waits the spacing, once, and then proceeds if the record still
// holds that end, without waiting again, because the clock is still behind
// it. Its own end replaces the recorded one. If another batch wrote a newer
// end meanwhile, the rules apply afresh.
//
// # Scope
//
// One record serves every owner: one owner's batches can delay another's
// by the spacing (SR-2.3). Single-transaction writes (visible commits that
// are not batches), lease releases and seeding are not spaced and never
// wait; runTopicTx sends exactly the batch kinds through the runner, so a
// batch kind cannot run unspaced. Every time is from Store.now, and the
// wait goes through Store.sleep, which a test replaces beside SetClock.

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

// TopicBatchSpacing is the least time between the end of a Topic batch
// transaction and the start of the next, in any process (SR-8.1).
const TopicBatchSpacing = 150 * time.Millisecond

// sleepFunc waits d, or until ctx is done, and returns ctx's error in
// that case. It is the seam beside Clock: Store.sleeper.
type sleepFunc func(ctx context.Context, d time.Duration) error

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
			remainder := endAt.Add(TopicBatchSpacing).Sub(now)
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
				wait = TopicBatchSpacing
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
