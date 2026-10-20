package store

// The Topic transaction wrapper and the Topic limits (SR-8.1, SR-8.5;
// Resolution 42).
//
// Topic writes go through topicTx, the wrapper runTopicTx opens: each
// statement helper declares the statement's table class, its
// kind and the rows it changed (vector statements their form, bookkeeping
// statements what they change); lookup reads charge its read counter. The
// wrapper keeps the transaction record (TopicTxStats, SR-8.5): the kind, the
// statements in order, the vectors removed, the value rows read, the chunk
// and compaction facts, the begin and end on the store's Clock, the lock
// hold, whether it committed, whether it was an early spacing attempt and,
// for a batch, the end written into the batch-spacing record. It holds no
// key, alias, value, owner or cursor text: every field is a number, a time
// or a member of a closed enumeration. Every transaction run through
// runTopicTx yields exactly one record, a rolled-back one included, which is
// returned, published to the observer (SetTopicTxObserver) and appended to
// the RECALL_TOPIC_TX_LOG file when either is set. A successful embedding-state
// reconciliation that changed nothing emits no record.
//
// Background read-only checks (work/backlog selection and phase-end checking)
// use one shared snapshot per operation, publishing one TopicTxWorkerSelection
// or TopicTxPhaseCheck record per owner with ReadOnly true. ValueRowsRead
// counts every inspected entry, including exclusions, up to that owner's
// stored rows (capped live values plus unpurged rows). These checks write
// nothing, take no write lock or owner lease and consume no spacing.
//
// The transaction kinds are a closed set, extended only when the SRD adds
// one: batch kinds are spaced (topic_spacing.go), visible commits make a
// write's effect visible, a publish is both, a lease release, embedding-state
// reconciliation, background read-only checks and seeding are neither. The row
// budget, vector cap and inline vector limit are enforced here and by the
// point delete (topic_lookup.go); the read bound is a per-transaction counter
// that lookups charge.
//
// The design, the record's contents and the log's file form are in
// docs/architecture/topics.md, sections "The row budget" and "The read
// bounds and the hash index".

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/gabemahoney/recall/internal/topicwritecontrol"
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
	// write transaction or ordinary read snapshot reads beyond single-record
	// reads. The approved owner-scoped background read-only checks exception
	// permits one pass over that owner's stored rows: capped live values plus
	// unpurged rows. It relaxes no ordinary or write-transaction read bound.
	TopicValueReadBound = 1000
	// TopicHoldLimit is the longest a Topic transaction may hold the write
	// lock, from its begin to its commit or roll-back (SR-8.5), at the
	// 25,000-value scale on the release machine. Tests check every record's
	// LockHold against it.
	TopicHoldLimit = 250 * time.Millisecond
)

// topicVectorDeleteBatchLimit leaves write-lock headroom below the hard
// vector cap for purge, physical merge and vector-pass batches. vec0 reads
// each vector before deleting it; batches near the hard cap exceeded the
// hold limit on a full Topic population. This operating allowance is
// independent of the visible-commit inline limit.
const topicVectorDeleteBatchLimit = 32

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
	// TopicTxWorkerSelection records one owner's indexed background selection
	// within a shared read-only snapshot. It never takes a write lock or lease.
	TopicTxWorkerSelection TopicTxKind = "worker_selection_read"
	// TopicTxPhaseCheck records one owner's phase-end check in a shared
	// read-only snapshot, with no write lock, lease or spacing facts.
	TopicTxPhaseCheck TopicTxKind = "phase_check_read"
	// TopicTxPhaseEnd is the guarded state-only phase-end write. It is a
	// background Topic transaction, so SR-8.1's batch spacing applies.
	TopicTxPhaseEnd TopicTxKind = "phase_end"
	// TopicTxEmbeddingState is an unspaced embedding-state reconciliation,
	// neither a batch nor a visible commit.
	TopicTxEmbeddingState TopicTxKind = "embedding_state"
	// TopicTxSeeding is the test-only seeding entry point's transaction.
	TopicTxSeeding TopicTxKind = "seeding"
)

// IsBatch reports whether the kind is a batch transaction, kept 150 ms
// apart from the previous one (SR-8.1). A publish is a batch and a
// visible commit; a release, embedding-state reconciliation, read-only
// background checks and seeding are neither.
func (k TopicTxKind) IsBatch() bool {
	switch k {
	case TopicTxLease, TopicTxRenewal, TopicTxStaging, TopicTxPublish,
		TopicTxMergeEnd, TopicTxCleanup, TopicTxChunkDeletion, TopicTxCompaction,
		TopicTxLeaseSweep, TopicTxVectorPass, TopicTxStalePass, TopicTxWorker, TopicTxPhaseEnd:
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
	// ReadOnly is true only for worker_selection_read and phase_check_read.
	// ValueRowsRead counts every inspected entry, including exclusions, up to that
	// owner's stored row count. LockHold and every write fact remain zero.
	ReadOnly bool `json:"read_only,omitempty"`
	// MergeWork identifies physical merge work, including a merge's inline
	// publish. Only a batch with this flag may use one set UPDATE and one set
	// DELETE on a table. Ordinary cleanup and publish leave it false. It does
	// not relax row, vector, read, inline or spacing limits.
	MergeWork bool `json:"merge_work,omitempty"`
	// Batch and VisibleCommit are Kind's IsBatch and IsVisibleCommit.
	Batch         bool `json:"batch"`
	VisibleCommit bool `json:"visible_commit"`
	// Began and Ended are on the store's clock, in UTC at nanosecond
	// resolution: Began when a write transaction took the write lock and Ended
	// when it committed or rolled back (released it). For background checks,
	// they measure the owner's pass without a write lock.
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
	// Committed is false for a rolled-back transaction. Read-only owner
	// checks also leave it false: the shared snapshot terminates by rollback.
	Committed bool `json:"committed"`
	// EarlyAttempt marks a batch attempt that read the batch-spacing
	// record, found it too recent (or in the future), released the lock
	// and changed nothing (topic_spacing.go). It has no statements.
	EarlyAttempt bool `json:"early_attempt"`
	// Statements lists every statement in order.
	Statements []TopicStmt `json:"statements"`
	// VectorsRemoved is the vectors point deletes actually removed.
	VectorsRemoved int64 `json:"vectors_removed"`
	// ValueRowsRead is the index entries lookups charged, or every raw entry
	// inspected by a read-only owner selection/check, including exclusions.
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
	if kind == TopicTxWorkerSelection || kind == TopicTxPhaseCheck {
		return TopicTxStats{Kind: kind}, errors.New("background check requires a read-only snapshot")
	}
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
	tx, after, err := s.beginTopicAttempt(ctx, kind)
	if err != nil {
		return TopicTxStats{Kind: kind}, false, fmt.Errorf("begin topic tx: %w", err)
	}
	cleanup := func() {
		if after == nil {
			return
		}
		fn := after
		after = nil
		if err := fn(); err != nil {
			// Maintenance cannot change whether the transaction committed.
			// In particular, returning it as a write error would discard the
			// worker's committed outcome counts. Never print SQLite's text:
			// Topic diagnostics must not contain submitted data.
			fmt.Fprintln(os.Stderr, "recall: topic worker checkpoint maintenance failed; check database storage health")
		}
	}
	if after != nil {
		defer func() {
			// Also release the pinned connection when the body panics.
			// A finished transaction returns sql.ErrTxDone here.
			_ = tx.Rollback()
			cleanup()
		}()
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
		cleanup()
		// An idempotent reconciliation is only a locked read. Decide under
		// the same lock as a change, without emitting an empty state write.
		if !(committed && kind == TopicTxEmbeddingState && len(t.stats.Statements) == 0) {
			s.publishTopicTx(t.stats)
		}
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
	if kind.IsVisibleCommit() {
		if err := topicwritecontrol.BeforeVisibleCommit(ctx); err != nil {
			_ = tx.Rollback()
			return finish(false), false, err
		}
	}
	if err := tx.Commit(); err != nil {
		return finish(false), false, fmt.Errorf("commit topic tx: %w", err)
	}
	if kind.IsVisibleCommit() {
		s.notifyTopicWrite()
	}
	return finish(true), false, nil
}
