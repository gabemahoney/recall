package testkit

// The Topic transaction record's readers, checks and per-test hook. The record itself, its limits and the rules the
// checks apply are the store's: see the comments of
// internal/store/topic_txrecord.go (the record, the row budget, the vector
// cap, the inline vector limit, the lock hold) and
// internal/store/topic_spacing.go (batch spacing). Product limits use the
// store's and worker's exported constants; the served worker's separate
// gross-regression hold backstop is defined here.
//
// Readers: the record in process comes through the store's observer
// (RecordTopicTx); the record of a process that ran with
// store.TopicTxLogEnvVar set comes from its file (ReadTopicTxLog), and the
// files of several processes merge by begin time (ReadTopicTxLogs).
//
// Checks: each CheckTopicTx* function returns nil or a *TopicTxViolation
// naming its rule. A rolled-back transaction changed nothing, and the store
// refuses an over-limit transaction by rolling it back, so the limit checks
// that count what a transaction changed (the row budget, the vector cap, the
// inline limit, the chunk rules, a Cutover Purge batch's accounting) judge
// committed transactions only; the point form and the one-set-statement rule
// judge every transaction that ran statements. CheckTopicTxLimits runs the
// set every Topic or Cutover Purge test process must pass (the per-test
// hook); holds and spacing are asserted only where a test measures them.
// Ordinary untagged checks only log holds; the served worker regression
// applies CheckTopicWorkerTxBounds and its gross backstop.

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/worker"
)

// TopicWindowPurgedValues counts physical value deletes from complete committed
// transactions inside a measurement window. Inline visible commits and merge
// completion use the same purge primitive as background cleanup; transaction
// kind does not determine whether a physical deletion happened.
func TopicWindowPurgedValues(recs []store.TopicTxStats, began, ended time.Time) int64 {
	var total int64
	for _, rec := range recs {
		if !rec.Committed || rec.Began.Before(began) || rec.Ended.After(ended) {
			continue
		}
		for _, st := range rec.Statements {
			if st.Table == store.TopicTableValues && st.Kind == store.TopicStmtDelete {
				total += st.Rows
			}
		}
	}
	return total
}

// The rules a TopicTxViolation names.
const (
	TopicRuleRowBudget       = "row budget"
	TopicRuleOneSetStatement = "one set statement per table per batch"
	TopicRulePointDelete     = "vector point-delete form"
	TopicRuleVectorCap       = "vector cap"
	TopicRuleInlineLimit     = "inline vector limit"
	TopicRuleChunkDeletion   = "chunk deletion"
	TopicRuleCompaction      = "compaction threshold"
	TopicRuleLockHold        = "write-lock hold"
	TopicRuleBatchSpacing    = "batch spacing"
	TopicRuleTopicRecords    = "topic records per transaction"
	TopicRuleReadBound       = "value read bound"
	TopicRuleReadOnly        = "read-only worker selection"
	TopicRuleWorkerWork      = "worker row work"
	TopicRulePurgeVectors    = "purge vector reservation"
	TopicRulePurgeTriggers   = "purge trigger accounting"
	TopicRulePurgeBook       = "purge bookkeeping"
)

// TopicRecordDeleteLimit is the most Topic records one transaction may
// delete (a Topic transaction changes at most two Topic records). The
// store keeps its own copy unexported; the check restates it from the SR.
const TopicRecordDeleteLimit = 2

// TopicTxViolation is a record that breaks a rule. The text names the rule
// and carries counts and times only, never Topic text.
type TopicTxViolation struct {
	Rule   string
	Detail string
}

// Error implements error.
func (v *TopicTxViolation) Error() string { return v.Rule + ": " + v.Detail }

func violate(rule, format string, args ...any) error {
	return &TopicTxViolation{Rule: rule, Detail: fmt.Sprintf(format, args...)}
}

// TopicTxViolations lists the violations in err, however it was wrapped or
// joined, in order.
func TopicTxViolations(err error) []*TopicTxViolation {
	if err == nil {
		return nil
	}
	var out []*TopicTxViolation
	if v, ok := err.(*TopicTxViolation); ok {
		return append(out, v)
	}
	switch e := err.(type) {
	case interface{ Unwrap() []error }:
		for _, c := range e.Unwrap() {
			out = append(out, TopicTxViolations(c)...)
		}
	case interface{ Unwrap() error }:
		out = append(out, TopicTxViolations(e.Unwrap())...)
	}
	return out
}

// TopicStoreClockBase is the time a store test's fake Clock starts at.
var TopicStoreClockBase = time.Date(2031, time.March, 4, 5, 6, 7, 0, time.UTC)

// The module versions on which the busy-handler re-poll interval (at
// most 100 ms, the premise of the 150 ms batch spacing) was verified: the
// SQLite runtime and the sqlite-vec bindings that embed its WASM build. A
// store test pins the versions the binary links to these.
const (
	TopicBusyHandlerRuntimeModule  = "github.com/ncruces/go-sqlite3"
	TopicBusyHandlerRuntimeVersion = "v0.20.0"
	TopicBusyHandlerBindingsModule = "github.com/asg017/sqlite-vec-go-bindings"
	TopicBusyHandlerBindingsVer    = "v0.1.6"
)

// ---------------------------------------------------------------------
// Readers
// ---------------------------------------------------------------------

// ParseTopicTxLog decodes a RECALL_TOPIC_TX_LOG stream: one JSON object per
// line, each ending in a newline. name labels errors. A line that does not
// decode as a record (unknown fields included), or a last line without its
// newline, is an error naming name and the line number.
func ParseTopicTxLog(name string, r io.Reader) ([]store.TopicTxStats, error) {
	br := bufio.NewReader(r)
	var out []store.TopicTxStats
	for line := 1; ; line++ {
		raw, err := br.ReadBytes('\n')
		if len(raw) == 0 && errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, fmt.Errorf("%s: line %d: %w", name, line, err)
		}
		if !bytes.HasSuffix(raw, []byte("\n")) {
			return nil, fmt.Errorf("%s: line %d: incomplete line (no newline)", name, line)
		}
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.DisallowUnknownFields()
		var rec store.TopicTxStats
		if err := dec.Decode(&rec); err != nil {
			return nil, fmt.Errorf("%s: line %d: not a Topic transaction record: %w", name, line, err)
		}
		if dec.More() {
			return nil, fmt.Errorf("%s: line %d: not a Topic transaction record: data after the object", name, line)
		}
		out = append(out, rec)
	}
}

// ReadTopicTxLog reads one RECALL_TOPIC_TX_LOG file.
func ReadTopicTxLog(path string) ([]store.TopicTxStats, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("read Topic transaction log: %w", err)
	}
	defer func() { _ = f.Close() }()
	return ParseTopicTxLog(path, f)
}

// ReadTopicTxLogs reads several files and merges their records ordered by
// begin time (equal begins keep their file and line order).
func ReadTopicTxLogs(paths ...string) ([]store.TopicTxStats, error) {
	var all []store.TopicTxStats
	for _, p := range paths {
		recs, err := ReadTopicTxLog(p)
		if err != nil {
			return nil, err
		}
		all = append(all, recs...)
	}
	return SortTopicTxByBegin(all), nil
}

// SortTopicTxByBegin returns the records ordered by begin time, stably.
func SortTopicTxByBegin(recs []store.TopicTxStats) []store.TopicTxStats {
	out := slices.Clone(recs)
	slices.SortStableFunc(out, func(a, b store.TopicTxStats) int { return a.Began.Compare(b.Began) })
	return out
}

// ---------------------------------------------------------------------
// Checks on one record
// ---------------------------------------------------------------------

// CheckTopicTxRowBudget fails a committed transaction that changed more
// than store.TopicRowBudget rows in the budgeted classes: every class but
// the key index and bookkeeping, so the value table, the value index, the
// vector table (a chunk deletion's shadow rows too) and a Cutover Purge
// batch's message tables, the rows their triggers changed (Triggered
// entries) included. The sum is taken here from the statements, not from
// the store's own BudgetRows, so the check is independent of the store's
// backstop.
func CheckTopicTxRowBudget(rec store.TopicTxStats) error {
	var rows int64
	for _, st := range rec.Statements {
		if st.Table != store.TopicTableKeyIndex && st.Table != store.TopicTableBookkeeping {
			rows += st.Rows
		}
	}
	if rec.Committed && rows > store.TopicRowBudget {
		return violate(TopicRuleRowBudget, "%d budgeted rows, limit %d", rows, store.TopicRowBudget)
	}
	return nil
}

// CheckTopicTxOneSetStatement fails a batch transaction that ran more than
// one update or delete statement on one table: the value table, the value
// index or one of a Cutover Purge batch's message tables. search_fts is one
// table, so a batch deleting item and chunk rows from it does so in one
// statement. Inserts, bookkeeping, the vector table (point deletes), the
// key index and Triggered entries, which no statement ran, are exempt.
// Physical merge batches alone may run exactly one UPDATE and one DELETE on
// the value table and the value index.
func CheckTopicTxOneSetStatement(rec store.TopicTxStats) error {
	if !rec.Batch {
		return nil
	}
	counts := map[store.TopicTable]map[store.TopicStmtKind]int{}
	var tables []store.TopicTable // in first-statement order
	for _, st := range rec.Statements {
		if st.Kind == store.TopicStmtInsert || st.Triggered {
			continue
		}
		switch st.Table {
		case store.TopicTableVectors, store.TopicTableKeyIndex, store.TopicTableBookkeeping:
			continue
		}
		if counts[st.Table] == nil {
			counts[st.Table] = map[store.TopicStmtKind]int{}
			tables = append(tables, st.Table)
		}
		counts[st.Table][st.Kind]++
	}
	for _, table := range tables {
		n := 0
		for _, count := range counts[table] {
			n += count
		}
		mergeTable := table == store.TopicTableValues || table == store.TopicTableValueIndex
		mergePair := mergeTable && rec.MergeWork && (rec.Kind == store.TopicTxMergeEnd || rec.Kind == store.TopicTxCleanup || rec.Kind == store.TopicTxPublish) &&
			n == 2 && counts[table][store.TopicStmtUpdate] == 1 && counts[table][store.TopicStmtDelete] == 1
		if n > 1 && !mergePair {
			return violate(TopicRuleOneSetStatement, "%d update or delete statements on table class %q", n, table)
		}
	}
	return nil
}

// CheckTopicTxPointDelete fails a vector-table delete that is not a delete by
// primary key (or by chunk id, a chunk deletion's form): a key set, a
// partition filter or any other form. A Cutover Purge batch
// (store.TopicTxConnectorPurge) point-deletes alone: a chunk-id delete is
// the Topic vector table's space reclamation, which deletes from vec0's
// shadow tables, and nothing writes the message embeddings table's.
func CheckTopicTxPointDelete(rec store.TopicTxStats) error {
	for i, st := range rec.Statements {
		if st.Table != store.TopicTableVectors || st.Kind != store.TopicStmtDelete {
			continue
		}
		chunkDelete := st.Form == store.TopicVectorChunkDelete && rec.Kind != store.TopicTxConnectorPurge
		if st.Form != store.TopicVectorPointDelete && !chunkDelete {
			return violate(TopicRulePointDelete, "statement %d deletes vectors in form %q", i, st.Form)
		}
	}
	return nil
}

// CheckTopicTxVectorCap fails a committed transaction whose deletes removed
// more than store.TopicVectorCap vectors.
func CheckTopicTxVectorCap(rec store.TopicTxStats) error {
	if rec.Committed && rec.VectorsRemoved > store.TopicVectorCap {
		return violate(TopicRuleVectorCap, "%d vectors removed, limit %d", rec.VectorsRemoved, store.TopicVectorCap)
	}
	return nil
}

// CheckTopicTxInlineLimit checks visible commits against
// store.TopicInlineVectorLimit and compaction batches against their independent
// store.TopicCompactionBatchLimit.
func CheckTopicTxInlineLimit(rec store.TopicTxStats) error {
	if !rec.Committed || !(rec.VisibleCommit || rec.Kind == store.TopicTxCompaction) {
		return nil
	}
	limit := int64(store.TopicInlineVectorLimit)
	if rec.Kind == store.TopicTxCompaction {
		limit = store.TopicCompactionBatchLimit
	}
	if rec.VectorsRemoved > limit {
		return violate(TopicRuleInlineLimit, "%d vectors removed in a %s, limit %d",
			rec.VectorsRemoved, rec.Kind, limit)
	}
	return nil
}

// CheckTopicTxChunkRules fails a committed transaction that deletes a chunk
// outside the allowed form: more than one per transaction, a chunk with a
// valid slot, a partition's newest chunk, or a chunk-id delete with no
// recorded chunk facts.
func CheckTopicTxChunkRules(rec store.TopicTxStats) error {
	if !rec.Committed {
		return nil
	}
	hasChunkStmt := false
	for _, st := range rec.Statements {
		if st.Table == store.TopicTableVectors && st.Form == store.TopicVectorChunkDelete {
			hasChunkStmt = true
		}
	}
	if len(rec.ChunkDeletes) > 1 {
		return violate(TopicRuleChunkDeletion, "%d chunks deleted in one transaction", len(rec.ChunkDeletes))
	}
	if hasChunkStmt && len(rec.ChunkDeletes) == 0 {
		return violate(TopicRuleChunkDeletion, "a chunk-id delete with no recorded chunk facts")
	}
	for _, c := range rec.ChunkDeletes {
		if c.ValidSlots != 0 {
			return violate(TopicRuleChunkDeletion, "chunk %d deleted with %d valid slots", c.ChunkID, c.ValidSlots)
		}
		if c.ChunkID == c.NewestChunkID {
			return violate(TopicRuleChunkDeletion, "chunk %d deleted is its partition's newest chunk", c.ChunkID)
		}
	}
	return nil
}

// CheckTopicTxCompaction fails a committed compaction whose partition's
// slots do not exceed store.TopicCompactionFactor times its valid vectors
// plus store.TopicCompactionAllowance, and a committed compaction batch that
// changed something without recording its partition facts.
func CheckTopicTxCompaction(rec store.TopicTxStats) error {
	if !rec.Committed {
		return nil
	}
	c := rec.Compaction
	if c == nil {
		if rec.Kind == store.TopicTxCompaction && changesMoreThanSpacing(rec) {
			return violate(TopicRuleCompaction, "a compaction batch with no recorded partition facts")
		}
		return nil
	}
	if !store.TopicPartitionOverCompactionThreshold(c.PartitionSlots, c.PartitionValidVectors) {
		return violate(TopicRuleCompaction, "partition of %d slots and %d valid vectors is not over the compaction threshold",
			c.PartitionSlots, c.PartitionValidVectors)
	}
	return nil
}

// changesMoreThanSpacing reports whether the record ran any statement beyond
// writing the batch-spacing record, which every committed batch does.
func changesMoreThanSpacing(rec store.TopicTxStats) bool {
	for _, st := range rec.Statements {
		if st.Table != store.TopicTableBookkeeping || st.Bookkeeping != store.TopicBookBatchSpacing {
			return true
		}
	}
	return false
}

// CheckTopicTxTopicRecords fails a committed transaction whose delete
// statements on the Topic bookkeeping class removed more than
// TopicRecordDeleteLimit rows. Only deletes are judged: the record does not
// tell a Topic record's insert or update from an owner-counter update in the
// same class, and only the clean-up's delete-Topics batch deletes Topic records.
func CheckTopicTxTopicRecords(rec store.TopicTxStats) error {
	if !rec.Committed {
		return nil
	}
	var n int64
	for _, st := range rec.Statements {
		if st.Table == store.TopicTableBookkeeping && st.Bookkeeping == store.TopicBookTopic && st.Kind == store.TopicStmtDelete {
			n += st.Rows
		}
	}
	if n > TopicRecordDeleteLimit {
		return violate(TopicRuleTopicRecords, "%d Topic records deleted, limit %d", n, TopicRecordDeleteLimit)
	}
	return nil
}

// CheckTopicTxPurgeAccounting fails a committed Cutover Purge batch
// (store.TopicTxConnectorPurge) whose record breaks the purge's accounting:
//   - bookkeeping other than the batch-spacing record and the purge's own
//     two tables, which would hide message rows from the row budget;
//   - item counts changed by a statement, or by other than one trigger
//     change per deleted item;
//   - a vector reservation other than one slot per deleted item and chunk
//     for each model of its set (missing vectors included), one above
//     store.TopicVectorDeleteAllowance, or fewer slots than the vectors it
//     removed.
func CheckTopicTxPurgeAccounting(rec store.TopicTxStats) error {
	if !rec.Committed || rec.Kind != store.TopicTxConnectorPurge {
		return nil
	}
	var items, chunks, countChanges int64
	for i, st := range rec.Statements {
		switch {
		case st.Table == store.TopicTableBookkeeping:
			switch st.Bookkeeping {
			case store.TopicBookBatchSpacing, store.TopicBookConnectorPurge, store.TopicBookConnectorPurgeConversation:
			default:
				return violate(TopicRulePurgeBook, "statement %d is bookkeeping kind %q", i, st.Bookkeeping)
			}
		case st.Table == store.TopicTableItemCounts:
			if !st.Triggered {
				return violate(TopicRulePurgeTriggers, "statement %d ran on the item counts, which only their trigger changes", i)
			}
			countChanges += st.Rows
		case st.Triggered:
		case st.Table == store.TopicTableItems && st.Kind == store.TopicStmtDelete:
			items += st.Rows
		case st.Table == store.TopicTableChunks && st.Kind == store.TopicStmtDelete:
			chunks += st.Rows
		}
	}
	if countChanges != items {
		return violate(TopicRulePurgeTriggers, "%d item-count changes recorded for %d deleted items", countChanges, items)
	}
	if want := (items + chunks) * rec.VectorModels; rec.VectorsReserved != want {
		return violate(TopicRulePurgeVectors, "%d vector slots reserved for %d items and %d chunks deleted under %d models, want %d",
			rec.VectorsReserved, items, chunks, rec.VectorModels, want)
	}
	if rec.VectorsReserved > store.TopicVectorDeleteAllowance {
		return violate(TopicRulePurgeVectors, "%d vector slots reserved, allowance %d", rec.VectorsReserved, store.TopicVectorDeleteAllowance)
	}
	if rec.VectorsRemoved > rec.VectorsReserved {
		return violate(TopicRulePurgeVectors, "%d vectors removed, %d slots reserved", rec.VectorsRemoved, rec.VectorsReserved)
	}
	return nil
}

// CheckTopicTxHold fails a transaction that held the write lock longer than
// store.TopicHoldLimit.
func CheckTopicTxHold(rec store.TopicTxStats) error {
	if rec.LockHold > store.TopicHoldLimit {
		return violate(TopicRuleLockHold, "held the write lock %s, limit %s", rec.LockHold, store.TopicHoldLimit)
	}
	return nil
}

// ---------------------------------------------------------------------
// Checks on a sequence of records
// ---------------------------------------------------------------------

// topicTxLimitChecks is the set the per-test hook applies.
var topicTxLimitChecks = []func(store.TopicTxStats) error{
	CheckTopicTxReadBound,
	CheckTopicTxRowBudget,
	CheckTopicTxOneSetStatement,
	CheckTopicTxPointDelete,
	CheckTopicTxVectorCap,
	CheckTopicTxInlineLimit,
	CheckTopicTxChunkRules,
	CheckTopicTxCompaction,
	CheckTopicTxTopicRecords,
	CheckTopicTxPurgeAccounting,
}

// CheckTopicTxReadBound permits the approved owner-scoped background read
// exception only for its dedicated kind with every write fact absent. The
// caller must separately compare its count with that owner's stored rows.
func CheckTopicTxReadBound(rec store.TopicTxStats) error {
	selection := rec.Kind == store.TopicTxWorkerSelection || rec.Kind == store.TopicTxPhaseCheck
	if selection || rec.ReadOnly {
		if !selection || !rec.ReadOnly || rec.LockHold != 0 || rec.Batch || rec.VisibleCommit ||
			rec.Committed || rec.EarlyAttempt || rec.MergeWork || !rec.SpacingEnd.IsZero() ||
			len(rec.Statements) != 0 || rec.VectorsRemoved != 0 || len(rec.ChunkDeletes) != 0 || rec.Compaction != nil {
			return violate(TopicRuleReadOnly, "selection=%t read_only=%t statements=%d lock_ns=%d batch=%t committed=%t",
				selection, rec.ReadOnly, len(rec.Statements), rec.LockHold, rec.Batch, rec.Committed)
		}
	} else if rec.ValueRowsRead > store.TopicValueReadBound {
		return violate(TopicRuleReadBound, "%d entries, limit %d", rec.ValueRowsRead, store.TopicValueReadBound)
	}
	if rec.ValueRowsRead < 0 {
		return violate(TopicRuleReadBound, "%d entries", rec.ValueRowsRead)
	}
	return nil
}

func checkEach(recs []store.TopicTxStats, checks []func(store.TopicTxStats) error) error {
	var errs []error
	for i, rec := range recs {
		for _, check := range checks {
			if err := check(rec); err != nil {
				errs = append(errs, fmt.Errorf("transaction %d (%s, began %s): %w",
					i, rec.Kind, rec.Began.Format(time.RFC3339Nano), err))
			}
		}
	}
	return errors.Join(errs...)
}

// CheckTopicTxLimits applies the read bound, row budget, one-set-statement,
// point-form, vector cap, inline limit, chunk, compaction, Topic-record and
// purge accounting checks to every record: the set makes every Topic or
// Cutover Purge test fail when those figures are exceeded.
func CheckTopicTxLimits(recs []store.TopicTxStats) error {
	return checkEach(recs, topicTxLimitChecks)
}

// CheckTopicTxHolds applies the hold check to every record.
func CheckTopicTxHolds(recs []store.TopicTxStats) error {
	return checkEach(recs, []func(store.TopicTxStats) error{CheckTopicTxHold})
}

// TopicWorkerTxGrossHoldLimit is the served worker's gross-regression backstop,
// not its release performance target.
const TopicWorkerTxGrossHoldLimit = 5 * time.Second

// CheckTopicWorkerTxBounds checks records from the served embed worker, whose
// batches contain at most worker.TopicEmbedMaxInputs outcomes. Direct store
// callers may write larger batches and use CheckTopicTxLimits instead.
// Work bounds include rolled-back attempts. Holds retain their measured values;
// only a gross regression fails here, while release checks keep TopicHoldLimit.
func CheckTopicWorkerTxBounds(recs []store.TopicTxStats) error {
	if err := CheckTopicTxLimits(recs); err != nil {
		return err
	}
	return checkEach(recs, []func(store.TopicTxStats) error{checkTopicWorkerTxBound})
}

func checkTopicWorkerTxBound(rec store.TopicTxStats) error {
	if rec.ValueRowsRead > worker.TopicEmbedMaxInputs {
		return violate(TopicRuleReadBound, "%d worker entries, limit %d", rec.ValueRowsRead, worker.TopicEmbedMaxInputs)
	}
	// Each outcome updates at most one value row; a success can also delete
	// and insert one vector. Count recorded rows even when the attempt rolls back.
	if rows := rec.BudgetRows(); rows > 3*worker.TopicEmbedMaxInputs {
		return violate(TopicRuleRowBudget, "%d worker budgeted rows, limit %d", rows, 3*worker.TopicEmbedMaxInputs)
	}
	// Zero-row point deletes still do work, so bound their statement count too.
	for _, kind := range []store.TopicStmtKind{store.TopicStmtDelete, store.TopicStmtInsert} {
		count := 0
		for _, st := range rec.Statements {
			if st.Table == store.TopicTableVectors && st.Kind == kind {
				count++
			}
		}
		if count > worker.TopicEmbedMaxInputs {
			return violate(TopicRuleWorkerWork, "%d vector %s statements, limit %d", count, kind, worker.TopicEmbedMaxInputs)
		}
	}
	if rec.LockHold > TopicWorkerTxGrossHoldLimit {
		return violate(TopicRuleLockHold, "held the write lock %s, gross-regression limit %s", rec.LockHold, TopicWorkerTxGrossHoldLimit)
	}
	return nil
}

// spaced reports whether a record counts for spacing: a batch transaction
// that committed and recorded its end. Early attempts, roll-backs,
// single-transaction writes and seeding are neither batch ends nor batch
// begins.
func spaced(rec store.TopicTxStats) bool {
	return rec.Batch && rec.Committed && !rec.EarlyAttempt && !rec.SpacingEnd.IsZero()
}

// CheckTopicTxSpacing fails each batch transaction that began less than the
// expected interval after the previous batch's recorded end. recs are
// ordered by begin time first, so files merged from several processes may be
// passed in any order. An opted-in test may supply one expected interval;
// omitted keeps the production default. Invalid expectations fail the check.
func CheckTopicTxSpacing(recs []store.TopicTxStats, expected ...time.Duration) error {
	spacing := store.TopicBatchSpacing
	if len(expected) > 1 {
		return errors.New("Topic spacing check requires at most one expected interval")
	}
	if len(expected) == 1 {
		spacing = expected[0]
		if spacing <= 0 || spacing > store.TopicBatchSpacing || spacing%time.Millisecond != 0 {
			return errors.New("Topic spacing check requires positive whole milliseconds no greater than the production default")
		}
	}
	var errs []error
	var prev *store.TopicTxStats
	for _, rec := range SortTopicTxByBegin(recs) {
		if !spaced(rec) {
			continue
		}
		if prev != nil {
			if gap := rec.Began.Sub(prev.SpacingEnd); gap < spacing {
				errs = append(errs, fmt.Errorf("transaction %s began %s: %w", rec.Kind, rec.Began.Format(time.RFC3339Nano),
					violate(TopicRuleBatchSpacing, "began %s after the previous batch's recorded end (%s), least %s",
						gap, prev.Kind, spacing)))
			}
		}
		cur := rec
		prev = &cur
	}
	return errors.Join(errs...)
}

// TopicTxCommitGaps lists, for information only, the gap from each spaced
// batch's commit (lock release) to the next spaced batch's begin, in begin
// order. It is not checked: the spacing is measured from the recorded end.
func TopicTxCommitGaps(recs []store.TopicTxStats) []time.Duration {
	var gaps []time.Duration
	var prev *store.TopicTxStats
	for _, rec := range SortTopicTxByBegin(recs) {
		if !spaced(rec) {
			continue
		}
		if prev != nil {
			gaps = append(gaps, rec.Began.Sub(prev.Ended))
		}
		cur := rec
		prev = &cur
	}
	return gaps
}

// CheckTopicTxUntagged fails limits and spacing and only logs write-lock holds:
// a hold over TopicHoldLimit can occur under load. The served worker regression
// separately uses CheckTopicWorkerTxBounds for its work limits and gross hold
// backstop. Release tests and opt-in hold measurements use the strict checks.
// An optional expected interval opts this check into the same test seam as
// CheckTopicTxSpacing; omitting it keeps production spacing.
func CheckTopicTxUntagged(tb testing.TB, recs []store.TopicTxStats, expected ...time.Duration) {
	tb.Helper()
	if err := CheckTopicTxLimits(recs); err != nil {
		tb.Errorf("transaction record limits: %v", err)
	}
	if err := CheckTopicTxSpacing(recs, expected...); err != nil {
		tb.Errorf("transaction record spacing: %v", err)
	}
	if err := CheckTopicTxHolds(recs); err != nil {
		tb.Logf("transaction record holds (not asserted): %v", err)
	}
}

// CheckTopicTxAll applies every check: the limits, the holds and the
// spacing.
func CheckTopicTxAll(recs []store.TopicTxStats) error {
	return errors.Join(CheckTopicTxLimits(recs), CheckTopicTxHolds(recs), CheckTopicTxSpacing(recs))
}

// ---------------------------------------------------------------------
// The per-test hook
// ---------------------------------------------------------------------

// TopicTxRecorder holds the Topic transaction records of one store handle
// for a test.
type TopicTxRecorder struct {
	mu   sync.Mutex
	recs []store.TopicTxStats
}

// Records returns a copy of the records so far, in the order the
// transactions ended, early spacing attempts included.
func (r *TopicTxRecorder) Records() []store.TopicTxStats {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.recs)
}

// RecordTopicTx records s's Topic transactions for the test and, at cleanup,
// fails the test on any violation (CheckTopicTxLimits). Holds and
// spacing are not checked here. Install it once per store handle, right
// after opening it; it replaces any observer the handle had.
func RecordTopicTx(t testing.TB, s *store.Store) *TopicTxRecorder {
	t.Helper()
	r := newTopicTxRecorder(t)
	s.SetTopicTxObserver(r.add)
	return r
}

// LogTopicTxToFile points store.TopicTxLogEnvVar at a fresh file for the test
// and, at cleanup, reads the file and fails the test on any
// violation (CheckTopicTxLimits). Every store handle opened after the call
// appends to it, so it sees what RecordTopicTx cannot: the transactions of a
// state-directory (CLI-style) call, which opens its own handle. It returns
// the file's path. The test cannot run in parallel (t.Setenv).
func LogTopicTxToFile(t testing.TB) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "topic-tx.log")
	t.Setenv(store.TopicTxLogEnvVar, path)
	t.Cleanup(func() {
		recs, err := ReadTopicTxLog(path)
		if errors.Is(err, fs.ErrNotExist) {
			return // no handle opened after the call ran a Topic transaction
		}
		if err != nil {
			t.Errorf("Topic transaction log: %v", err)
			return
		}
		if err := CheckTopicTxLimits(recs); err != nil {
			t.Errorf("Topic transaction log check: %v", err)
		}
	})
	return path
}

func (r *TopicTxRecorder) add(rec store.TopicTxStats) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.recs = append(r.recs, rec)
}

// newTopicTxRecorder makes a recorder whose cleanup applies the limit checks
// to what it holds.
func newTopicTxRecorder(t testing.TB) *TopicTxRecorder {
	r := &TopicTxRecorder{}
	t.Cleanup(func() {
		if err := CheckTopicTxLimits(r.Records()); err != nil {
			t.Errorf("Topic transaction record check: %v", err)
		}
	})
	return r
}
