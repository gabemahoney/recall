package store

// The Topic transaction wrapper and the Topic limits (SR-8.1, SR-8.5;
// Resolution 42). Design: this comment.
//
// # The wrapper
//
// Every Topic table is touched only through topicTx, the wrapper
// runTopicTx opens: no Topic primitive runs a statement on a raw
// transaction. Each statement helper declares the statement's table
// class (value table, the owner's value index, the owner's key index,
// the vector table, or bookkeeping), its kind (insert, update or delete)
// and returns the rows it affected. A vector-table statement declares
// its form: delete by primary key, insert, chunk deletion by chunk id,
// or other; a statement that declares none is classified "other".
// Bookkeeping statements name what they change (owner record, Topic
// record, key row, stage, lease, embedding state, batch spacing,
// owner-index creation). Reads are not statements: they pass through
// unrecorded.
//
// # The record
//
// The wrapper keeps what a Topic transaction record (TopicTxStats,
// SR-8.5) holds, and tests prove the row budget, the vector cap, the
// point-delete form, the chunk rules, the lock holds and the batch
// spacing from it, so it holds everything those checks need and nothing
// else: the kind with its batch and visible-commit flags; every
// statement in order with its table class, kind, bookkeeping kind or
// vector form and rows changed (from which the rows per table class, the
// statements per table and each statement's kind follow); the vectors
// removed; the value rows read; the chunks a chunk-deletion transaction
// deleted, each with its valid-slot count and its partition's newest
// chunk id as read in the transaction; a compaction batch's source chunk
// and its partition's slot and valid-vector counts; when the transaction
// began (the lock held), when it ended (commit or roll-back, the lock
// release) and, for a batch, the end it wrote into the batch-spacing
// record just before commit, all on the store's Clock; the write-lock
// hold; whether it committed; and whether it was an early spacing
// attempt (topic_spacing.go). It holds no key, alias, value, owner or
// cursor text: every field is a number, a time or a member of a closed
// enumeration, so no later code path can leak text through it.
//
// Every transaction run through runTopicTx yields exactly one record, a
// rolled-back one (a body error, a read-bound rollback, a cap refusal)
// included. runTopicTx returns it to its caller, and publishes it to the
// store's observer (SetTopicTxObserver) and to the RECALL_TOPIC_TX_LOG
// file, when either is set. With neither, nothing is kept, so a
// long-running serve's records do not pile up.
//
// # The transaction kinds
//
// A runner takes a kind from the closed set below, SR-8.1's
// transactions. Batch kinds are spaced 150 ms apart (SR-8.1); visible
// commits are the transactions that make a write's caller-visible
// effect; a publish is both. A single-transaction write is a visible
// commit and not a batch. A lease release is neither: SR-8.1's batch
// list does not name it. Seeding is neither (it is not production work).
// The set is extended only when the SRD adds a transaction kind.
//
// # Row budget, vector cap and inline limit
//
// A Topic transaction changes at most TopicRowBudget (1,000) rows in
// total across the value table, the owner's value lexical index and the
// vector table. Bookkeeping rows are outside the budget: the owner
// record, at most two Topic records and their key documents (the only
// rows of the owner's key index), stage
// and lease records, the Topic embedding state, the batch-spacing record
// and the key rows of at most two Topics. The wrapper enforces the
// budget as a backstop: a statement that takes a transaction past it
// fails with ErrTopicRowBudget and the transaction rolls back.
//
// Vectors are deleted only by primary key, so a transaction removes at
// most TopicVectorCap (250) vectors that exist; a visible commit removes
// at most TopicInlineVectorLimit (64), because it does the rest of its
// write in the same transaction. The cap is enforced by the point delete
// (topic_lookup.go); the inline limit is the visible commit's own
// pre-check, counting every vector its values may have.
//
// # Read bounds
//
// Beyond single-record reads a Topic transaction reads at most
// TopicValueReadBound (1,000) value rows. The wrapper holds the
// per-transaction counter that lookups charge; a read snapshot makes its
// own with the same bound. No Topic transaction scans a whole Topic or a
// whole owner.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"
)

// The Topic limits (SR-8.1). Each is defined here and nowhere else.
const (
	// TopicRowBudget is the most rows a Topic transaction changes in
	// total across the value table, the owners' value lexical indexes and
	// the vector table. Bookkeeping rows are outside it, key documents
	// (the key-index rows) among them.
	TopicRowBudget = 1000
	// TopicVectorCap is the most vectors that exist a Topic transaction
	// deletes (vec0 reads a vector before deleting it).
	TopicVectorCap = 250
	// TopicInlineVectorLimit is the most vectors a visible commit
	// deletes.
	TopicInlineVectorLimit = 64
	// TopicValueReadBound is the most value rows (index entries) a Topic
	// transaction or read snapshot reads beyond single-record reads.
	TopicValueReadBound = 1000
	// TopicHoldLimit is the longest a Topic transaction may hold the write
	// lock, from its begin to its commit or roll-back (SR-8.5), at the
	// 25,000-value scale on the release machine. Tests check every record's
	// LockHold against it.
	TopicHoldLimit = 250 * time.Millisecond
)

// The vector-space figures (SR-8.4) a compaction check needs. A chunk is
// TopicChunkSlots vector slots of one partition. A partition is over the
// compaction threshold when its slots exceed TopicCompactionFactor times
// its valid vectors plus TopicCompactionAllowance, the figures a
// compaction record (TopicCompaction) is checked against.
const (
	TopicChunkSlots          = 1024
	TopicCompactionFactor    = 1.5
	TopicCompactionAllowance = 1024
)

// Errors a Topic transaction refuses with. None holds Topic data.
var (
	// ErrTopicRowBudget: a statement took a transaction past
	// TopicRowBudget.
	ErrTopicRowBudget = errors.New("topic transaction passes the row budget")
	// ErrTopicVectorCap: a transaction's vector deletes would remove
	// more than TopicVectorCap vectors.
	ErrTopicVectorCap = errors.New("topic transaction passes the vector cap")
	// ErrTopicReadBound: a read would pass TopicValueReadBound value
	// rows. The operation rolls back and runs staged (SR-8.1).
	ErrTopicReadBound = errors.New("topic read passes the value-row read bound")
)

// TopicTable is the table class a statement changes.
type TopicTable string

// The table classes.
const (
	TopicTableValues      TopicTable = "values"
	TopicTableValueIndex  TopicTable = "value_index"
	TopicTableKeyIndex    TopicTable = "key_index"
	TopicTableVectors     TopicTable = "vectors"
	TopicTableBookkeeping TopicTable = "bookkeeping"
)

// budgeted reports whether the class counts toward TopicRowBudget.
func (c TopicTable) budgeted() bool {
	switch c {
	case TopicTableValues, TopicTableValueIndex, TopicTableVectors:
		return true
	}
	return false
}

// TopicBookkeeping names what a bookkeeping statement changes.
type TopicBookkeeping string

// The bookkeeping kinds.
const (
	TopicBookOwner          TopicBookkeeping = "owner"
	TopicBookTopic          TopicBookkeeping = "topic"
	TopicBookKey            TopicBookkeeping = "key"
	TopicBookStage          TopicBookkeeping = "stage"
	TopicBookLease          TopicBookkeeping = "lease"
	TopicBookEmbeddingState TopicBookkeeping = "embedding_state"
	TopicBookBatchSpacing   TopicBookkeeping = "batch_spacing"
	TopicBookOwnerIndex     TopicBookkeeping = "owner_index_creation"
)

// TopicStmtKind is a statement's kind.
type TopicStmtKind string

// The statement kinds.
const (
	TopicStmtInsert TopicStmtKind = "insert"
	TopicStmtUpdate TopicStmtKind = "update"
	TopicStmtDelete TopicStmtKind = "delete"
)

// TopicVectorForm is the declared form of a vector-table statement.
type TopicVectorForm string

// The vector-table statement forms. TopicVectorOther is the
// classification of a statement that declares none of the others.
const (
	TopicVectorPointDelete TopicVectorForm = "point_delete"
	TopicVectorInsert      TopicVectorForm = "insert"
	TopicVectorChunkDelete TopicVectorForm = "chunk_delete"
	TopicVectorOther       TopicVectorForm = "other"
)

// TopicStmt is one recorded statement: its class, kind and rows. Form is
// set for vector-table statements and Bookkeeping for bookkeeping ones.
type TopicStmt struct {
	Table       TopicTable       `json:"table"`
	Bookkeeping TopicBookkeeping `json:"bookkeeping,omitempty"`
	Kind        TopicStmtKind    `json:"kind"`
	Form        TopicVectorForm  `json:"form,omitempty"`
	Rows        int64            `json:"rows"`
}

// TopicChunkDelete is the facts of one chunk a chunk-deletion transaction
// deleted, read in that transaction (SR-8.4, SR-8.5): the chunk's id, its
// count of valid slots (0 for a chunk that may be deleted) and the newest
// chunk id of its partition (a newest chunk is never deleted). Numbers
// only.
type TopicChunkDelete struct {
	ChunkID       int64 `json:"chunk_id"`
	ValidSlots    int64 `json:"valid_slots"`
	NewestChunkID int64 `json:"newest_chunk_id"`
}

// TopicCompaction is the facts of a compaction batch, read in its
// transaction: the chunk it rewrites and its partition's slot count
// (TopicChunkSlots times its chunks) and valid-vector count. Numbers only.
type TopicCompaction struct {
	SourceChunkID         int64 `json:"source_chunk_id"`
	PartitionSlots        int64 `json:"partition_slots"`
	PartitionValidVectors int64 `json:"partition_valid_vectors"`
}

// TopicTxKind is a Topic transaction's kind, from the closed set below.
type TopicTxKind string

// The Topic transaction kinds (SR-8.1).
const (
	// TopicTxVisibleCommit is a single-transaction write's visible
	// commit.
	TopicTxVisibleCommit TopicTxKind = "visible_commit"
	// The staged write's transactions.
	TopicTxLease    TopicTxKind = "lease"
	TopicTxRenewal  TopicTxKind = "renewal"
	TopicTxRelease  TopicTxKind = "release"
	TopicTxStaging  TopicTxKind = "staging"
	TopicTxPublish  TopicTxKind = "publish"
	TopicTxMergeEnd TopicTxKind = "merge_completion"
	// Clean-up and the passes.
	TopicTxCleanup       TopicTxKind = "cleanup_batch"
	TopicTxChunkDeletion TopicTxKind = "chunk_deletion"
	TopicTxCompaction    TopicTxKind = "compaction_batch"
	TopicTxLeaseSweep    TopicTxKind = "expired_lease_sweep"
	TopicTxVectorPass    TopicTxKind = "vector_deletion_pass_batch"
	TopicTxStalePass     TopicTxKind = "stale_pass_batch"
	// TopicTxWorker is the embed worker's write.
	TopicTxWorker TopicTxKind = "worker_write"
	// TopicTxSeeding is the test-only seeding entry point's transaction.
	TopicTxSeeding TopicTxKind = "seeding"
)

// IsBatch reports whether the kind is a batch transaction, kept 150 ms
// apart from the previous one (SR-8.1). A publish is a batch and a
// visible commit; a release and seeding are neither.
func (k TopicTxKind) IsBatch() bool {
	switch k {
	case TopicTxLease, TopicTxRenewal, TopicTxStaging, TopicTxPublish,
		TopicTxMergeEnd, TopicTxCleanup, TopicTxChunkDeletion, TopicTxCompaction,
		TopicTxLeaseSweep, TopicTxVectorPass, TopicTxStalePass, TopicTxWorker:
		return true
	}
	return false
}

// IsVisibleCommit reports whether the kind makes a write's caller-visible
// effect: the single-transaction commit and a staged write's publish.
func (k TopicTxKind) IsVisibleCommit() bool {
	return k == TopicTxVisibleCommit || k == TopicTxPublish
}

// TopicTxStats is a Topic transaction's record (SR-8.5): no key, alias,
// value, owner or cursor text. The JSON tags are the file form
// (RECALL_TOPIC_TX_LOG), one object per line, and testkit decodes it with
// this type.
type TopicTxStats struct {
	Kind TopicTxKind `json:"kind"`
	// Batch and VisibleCommit are Kind's IsBatch and IsVisibleCommit.
	Batch         bool `json:"batch"`
	VisibleCommit bool `json:"visible_commit"`
	// Began and Ended are on the store's clock, in UTC at nanosecond
	// resolution: Began when the transaction took the write lock and Ended
	// when it committed or rolled back (released it).
	Began time.Time `json:"began"`
	Ended time.Time `json:"ended"`
	// SpacingEnd is the end this batch wrote into the batch-spacing record
	// just before commit, as stored (whole milliseconds); the zero time
	// for a transaction that wrote none: a non-batch, a rolled-back or an
	// early attempt. The spacing is measured from it to the next batch's
	// Began.
	SpacingEnd time.Time `json:"spacing_end,omitzero"`
	// LockHold is how long the transaction held the write lock, from the
	// begin (which takes it) to the commit or roll-back.
	LockHold time.Duration `json:"lock_hold_ns"`
	// Committed is false for a rolled-back transaction.
	Committed bool `json:"committed"`
	// EarlyAttempt marks a batch attempt that read the batch-spacing
	// record, found it too recent (or in the future), released the lock
	// and changed nothing (topic_spacing.go). It has no statements.
	EarlyAttempt bool `json:"early_attempt"`
	// Statements lists every statement in order.
	Statements []TopicStmt `json:"statements"`
	// VectorsRemoved is the vectors point deletes actually removed.
	VectorsRemoved int64 `json:"vectors_removed"`
	// ValueRowsRead is the index entries lookups charged.
	ValueRowsRead int64 `json:"value_rows_read"`
	// ChunkDeletes is the chunks a chunk-deletion transaction deleted.
	ChunkDeletes []TopicChunkDelete `json:"chunk_deletes,omitempty"`
	// Compaction is a compaction batch's facts; nil for any other kind.
	Compaction *TopicCompaction `json:"compaction,omitempty"`
}

// StatementCount is the statements the transaction ran on one table
// class.
func (s TopicTxStats) StatementCount(table TopicTable) int {
	n := 0
	for _, st := range s.Statements {
		if st.Table == table {
			n++
		}
	}
	return n
}

// BookkeepingRows is the bookkeeping rows the transaction changed of one
// kind.
func (s TopicTxStats) BookkeepingRows(what TopicBookkeeping) int64 {
	var n int64
	for _, st := range s.Statements {
		if st.Table == TopicTableBookkeeping && st.Bookkeeping == what {
			n += st.Rows
		}
	}
	return n
}

// TopicTxObserver receives every Topic transaction record of a store, on
// the goroutine that ran the transaction, after the transaction has ended.
// It must not retain or modify the record's slices.
type TopicTxObserver func(TopicTxStats)

// SetTopicTxObserver installs the in-process observer of this store's
// Topic transaction records, early spacing attempts included; nil removes
// it. With none installed nothing is kept. Safe for concurrent use.
func (s *Store) SetTopicTxObserver(o TopicTxObserver) {
	if o == nil {
		s.txObserver.Store(nil)
		return
	}
	s.txObserver.Store(&o)
}

// noteChunkDeletion attaches one deleted chunk's facts to the record. The
// chunk-deletion transaction (SR-8.4) calls it for the chunk it deletes,
// with the facts it read in this transaction.
func (t *topicTx) noteChunkDeletion(c TopicChunkDelete) {
	t.stats.ChunkDeletes = append(t.stats.ChunkDeletes, c)
}

// noteCompaction attaches a compaction batch's facts to the record.
func (t *topicTx) noteCompaction(c TopicCompaction) {
	t.stats.Compaction = &c
}

// TopicTxLogEnvVar names the seam that makes every store handle append
// its Topic transaction records to a file. Unset or empty (the default)
// means off: no file is opened or written and nothing is printed.
//
// It names a file path. Each store reads it once, at open, so serve and
// the CLI need no wiring. When set, the store opens the file for append
// (creating it, mode 0600) and writes each record as one JSON line: the
// TopicTxStats object, compact, followed by "\n", in one write call, so
// lines from several processes, and from several handles in one process,
// never interleave. Times are RFC 3339 UTC at nanosecond resolution,
// comparable across processes (the lines of several files merge by Began).
// A line holds no key, alias, value, owner or cursor text.
//
// If the file cannot be opened, or a write fails, the Topic transaction's
// outcome is unchanged: the store prints one line to stderr naming the
// seam, the path and the error (never a record), turns the log off for that
// handle, and goes on. testkit's launchers set the seam for Topic test
// processes.
const TopicTxLogEnvVar = "RECALL_TOPIC_TX_LOG"

// topicTxLog is the file sink of one store handle. A nil *topicTxLog is
// the seam being off.
type topicTxLog struct {
	path string
	mu   sync.Mutex
	f    *os.File // nil once closed or after a failure
}

// openTopicTxLog reads the seam and opens its file; nil when the seam is
// off or the file cannot be opened (reported on stderr).
func openTopicTxLog() *topicTxLog {
	path := os.Getenv(TopicTxLogEnvVar)
	if path == "" {
		return nil
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		fmt.Fprintf(os.Stderr, "recall: %s: cannot open %q: %v; the Topic transaction log is off for this store\n",
			TopicTxLogEnvVar, path, err)
		return nil
	}
	return &topicTxLog{path: path, f: f}
}

// append writes one record as one line. A failure turns the log off and
// is reported once.
func (l *topicTxLog) append(rec TopicTxStats) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.f == nil {
		return
	}
	line, err := json.Marshal(rec)
	if err == nil {
		_, err = l.f.Write(append(line, '\n'))
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "recall: %s: write to %q failed: %v; the Topic transaction log is off for this store\n",
			TopicTxLogEnvVar, l.path, err)
		_ = l.f.Close()
		l.f = nil
	}
}

// close releases the file.
func (l *topicTxLog) close() {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.f != nil {
		_ = l.f.Close()
		l.f = nil
	}
}

// publishTopicTx hands a finished record to the observer and the file.
func (s *Store) publishTopicTx(rec TopicTxStats) {
	if o := s.txObserver.Load(); o != nil {
		(*o)(rec)
	}
	s.txLog.append(rec)
}

// Rows is the rows the transaction changed in one table class.
func (s TopicTxStats) Rows(table TopicTable) int64 {
	var n int64
	for _, st := range s.Statements {
		if st.Table == table {
			n += st.Rows
		}
	}
	return n
}

// BudgetRows is the rows counted toward TopicRowBudget: the value table,
// the value lexical index and the vector table. Key-index rows (the key
// documents) are bookkeeping and not counted.
func (s TopicTxStats) BudgetRows() int64 {
	var n int64
	for _, st := range s.Statements {
		if st.Table.budgeted() {
			n += st.Rows
		}
	}
	return n
}

// topicReadCounter counts the value rows one transaction or read
// snapshot has read, against TopicValueReadBound.
type topicReadCounter struct{ n int64 }

// charge counts one entry read and returns ErrTopicReadBound, without
// counting it, when it would pass the bound.
func (c *topicReadCounter) charge() error {
	if c.n >= TopicValueReadBound {
		return ErrTopicReadBound
	}
	c.n++
	return nil
}

// topicTx is a Topic write transaction. It holds the write lock from its
// begin (store.Open begins write transactions immediately).
type topicTx struct {
	tx    *sql.Tx
	stats TopicTxStats
	reads topicReadCounter
	// budgetRows is the running sum of stats.BudgetRows().
	budgetRows int64
	lockedAt   time.Time
	// lastInsertID is the row id the latest statement inserted.
	lastInsertID int64
}

// QueryContext and QueryRowContext pass reads through unrecorded, so a
// topicTx is a rowQueryer.
func (t *topicTx) QueryContext(ctx context.Context, q string, args ...any) (*sql.Rows, error) {
	return t.tx.QueryContext(ctx, q, args...)
}

// QueryRowContext is the single-row read.
func (t *topicTx) QueryRowContext(ctx context.Context, q string, args ...any) *sql.Row {
	return t.tx.QueryRowContext(ctx, q, args...)
}

// record notes one executed statement and enforces the row budget.
func (t *topicTx) record(st TopicStmt, res sql.Result, err error) (int64, error) {
	if err != nil {
		return 0, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("rows affected: %w", err)
	}
	if id, idErr := res.LastInsertId(); idErr == nil && st.Kind == TopicStmtInsert {
		t.lastInsertID = id
	}
	st.Rows = n
	t.stats.Statements = append(t.stats.Statements, st)
	if st.Table.budgeted() {
		t.budgetRows += n
	}
	if t.budgetRows > TopicRowBudget {
		return n, ErrTopicRowBudget
	}
	return n, nil
}

func (t *topicTx) exec(ctx context.Context, st TopicStmt, q string, args ...any) (int64, error) {
	res, err := t.tx.ExecContext(ctx, q, args...)
	return t.record(st, res, err)
}

// execValues runs a statement on the value table.
func (t *topicTx) execValues(ctx context.Context, kind TopicStmtKind, q string, args ...any) (int64, error) {
	return t.exec(ctx, TopicStmt{Table: TopicTableValues, Kind: kind}, q, args...)
}

// execValueIndex runs a statement on the owner's value index.
func (t *topicTx) execValueIndex(ctx context.Context, kind TopicStmtKind, q string, args ...any) (int64, error) {
	return t.exec(ctx, TopicStmt{Table: TopicTableValueIndex, Kind: kind}, q, args...)
}

// execKeyIndex runs a statement on the owner's key index.
func (t *topicTx) execKeyIndex(ctx context.Context, kind TopicStmtKind, q string, args ...any) (int64, error) {
	return t.exec(ctx, TopicStmt{Table: TopicTableKeyIndex, Kind: kind}, q, args...)
}

// execVector runs a statement on the vector table with its declared
// form; an undeclared form is recorded as other.
func (t *topicTx) execVector(ctx context.Context, kind TopicStmtKind, form TopicVectorForm, q string, args ...any) (int64, error) {
	return t.exec(ctx, vectorStmt(kind, form), q, args...)
}

func vectorStmt(kind TopicStmtKind, form TopicVectorForm) TopicStmt {
	switch form {
	case TopicVectorPointDelete, TopicVectorInsert, TopicVectorChunkDelete:
	default:
		form = TopicVectorOther
	}
	return TopicStmt{Table: TopicTableVectors, Kind: kind, Form: form}
}

// execVectorPrepared runs a prepared vector-table statement.
func (t *topicTx) execVectorPrepared(ctx context.Context, stmt *sql.Stmt, kind TopicStmtKind, form TopicVectorForm, args ...any) (int64, error) {
	res, err := stmt.ExecContext(ctx, args...)
	return t.record(vectorStmt(kind, form), res, err)
}

// execBookkeeping runs a statement on a bookkeeping table.
func (t *topicTx) execBookkeeping(ctx context.Context, what TopicBookkeeping, kind TopicStmtKind, q string, args ...any) (int64, error) {
	return t.exec(ctx, TopicStmt{Table: TopicTableBookkeeping, Bookkeeping: what, Kind: kind}, q, args...)
}

// runTopicTx runs fn in one Topic write transaction of the given kind and
// returns its record, complete on both the commit and the roll-back path.
// A batch kind (TopicTxKind.IsBatch) runs through the batch-spacing runner
// (topic_spacing.go) and so cannot run unspaced: the record returned is
// that of the attempt that ran fn (earlier, early attempts are published
// but not returned). Every other kind, seeding included, runs once and
// never waits.
func (s *Store) runTopicTx(ctx context.Context, kind TopicTxKind, fn func(*topicTx) error) (TopicTxStats, error) {
	if kind.IsBatch() {
		return s.runSpacedBatch(ctx, kind, fn)
	}
	stats, _, err := s.runTopicAttempt(ctx, kind, nil, fn)
	return stats, err
}

// runTopicAttempt is one transaction: it begins (which takes the write
// lock), notes when the lock is held and runs gate, if any, which reads
// and may declare the attempt early: the transaction then rolls back
// having changed nothing, and early is true. Otherwise it runs fn, commits
// when fn returns nil and rolls back when it errs. The record is
// published, and returned.
func (s *Store) runTopicAttempt(ctx context.Context, kind TopicTxKind, gate func(*topicTx) (early bool, err error), fn func(*topicTx) error) (stats TopicTxStats, early bool, err error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return TopicTxStats{Kind: kind}, false, fmt.Errorf("begin topic tx: %w", err)
	}
	// Began is sampled before the hold clock starts, and Ended after it
	// stops, so the hold always lies within the began-to-ended span.
	t := &topicTx{tx: tx, stats: TopicTxStats{
		Kind: kind, Batch: kind.IsBatch(), VisibleCommit: kind.IsVisibleCommit(), Began: s.now(),
	}}
	t.lockedAt = time.Now()
	finish := func(committed bool) TopicTxStats {
		t.stats.LockHold = time.Since(t.lockedAt)
		t.stats.Ended = s.now()
		t.stats.Committed = committed
		if !committed {
			t.stats.SpacingEnd = time.Time{} // nothing recorded it
		}
		t.stats.ValueRowsRead = t.reads.n
		s.publishTopicTx(t.stats)
		return t.stats
	}
	if gate != nil {
		early, err := gate(t)
		if err != nil || early {
			_ = tx.Rollback()
			t.stats.EarlyAttempt = early && err == nil
			return finish(false), t.stats.EarlyAttempt, err
		}
	}
	if err := fn(t); err != nil {
		_ = tx.Rollback()
		return finish(false), false, err
	}
	if err := tx.Commit(); err != nil {
		return finish(false), false, fmt.Errorf("commit topic tx: %w", err)
	}
	return finish(true), false, nil
}
