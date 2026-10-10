// Package upgrade owns the model re-embed engine (E15 Epic Task 2 of
// t1.o7w.zn). Startup routing (internal/startup) decides whether an
// upgrade is required; this package is what serve calls next.
//
// # Files
//
//   - enter.go        — EnterUpgradeMode: durable entry + resume,
//     corpus counting per D8 (total = items + chunks).
//   - enumerator.go   — deterministic keyset-paged cursor over items
//     then chunks in stable ID order, resumable via
//     ResumeAfter(saved resume key), or SeekTo(done) for a row
//     saved without one.
//   - reembed.go      — (Task 2) batched re-embed loop.
//   - coverage.go     — the pre-flip coverage check: re-embeds any
//     entry in the pass left with no vector under the target (b.7qq).
//   - flip.go         — (Task 3) atomic flip + deferred deletion +
//     startup orphan cleanup + cancellation of a pending upgrade
//     whose config was reverted (CancelPendingUpgrade).
//
// # Ownership boundaries
//
// The canonical durable upgrade-state schema (D3) lives in E14's
// internal/availability/upgrade_schema.go and its concrete writer in
// internal/availability/upgrade_writer.go. This package NEVER
// re-declares columns, DDL, or the row shape — it consumes the
// StateReader / StateWriter interfaces below, both satisfied by the
// availability types.
//
// The corpus tables (items, chunks) live in internal/store; the
// enumerator issues plain SELECTs against store.DB() with no
// long-lived read transaction. That matches the acceptance criterion
// "iteration pages in batches without holding a read transaction
// open" — a keyset cursor over primary keys does not need one, and
// avoiding it lets mid-upgrade item arrivals be excluded naturally by
// the snapshot upper bounds captured at entry.
package upgrade

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/gabemahoney/recall/internal/availability"
)

// StateReader is the read surface EnterUpgradeMode uses to detect an
// interrupted prior run. Satisfied by *availability.UpgradeStateReader.
// A nil implementation is a caller bug — startup wiring constructs one
// from the store's *sql.DB before calling into this package.
type StateReader interface {
	Read(ctx context.Context) (availability.UpgradeStateRow, error)
}

// StateWriter is the write surface EnterUpgradeMode uses to publish the
// durable entry record (in_progress=true, target model, done, total,
// and on a keyed resume the resume key) in one statement. Satisfied by
// *availability.UpgradeStateSQLWriter. The flip transaction clears the
// row through a distinct code path.
type StateWriter interface {
	SetInProgressFor(targetModelID string, done, total int) error
	SetInProgressAt(targetModelID string, done, total int, resume availability.UpgradeResumeKey) error
}

// EntryResult is the observable state after EnterUpgradeMode returns.
// Callers (the re-embed loop and, indirectly, serve.go's operator
// diagnostic) read Done/Total/Resumed to decide whether to skip work
// (total==0 → straight to flip), start fresh, or resume from Done.
//
// MaxItemID / MaxChunkID are the corpus snapshot upper bounds captured
// at entry time. The enumerator is constructed with these caps so mid-
// upgrade item arrivals (rows with id > MaxItemID) are excluded from
// this pass — they never had old-model vectors and will be embedded on
// the normal post-upgrade write path.
type EntryResult struct {
	// Done is the durable progress counter after this call: 0 on a
	// fresh entry. On a resume with a saved resume key it is recounted:
	// the entries within the snapshot caps at or below the key, i.e.
	// the ones already re-embedded that still exist, so Total - Done is
	// exactly what the enumerator has left. On a resume without a key
	// (a row saved before the key existed) it is preserved from the
	// prior run, capped at Total defensively so a shrunk corpus (item
	// deletes between runs) cannot yield Done > Total, which would trip
	// acceptance rendering.
	Done int

	// Total is items+chunks within the snapshot caps (D8). Recomputed
	// on every entry so a resume observing new corpus rows updates the
	// denominator visibly on the SR-8 status surface.
	Total int

	// Resumed is true when the durable row was already in_progress with
	// Done > 0 toward this entry's target — an interrupted prior
	// upgrade. Callers may log the difference; behaviourally the
	// enumerator is positioned the same way either way (HasResumeKey
	// below), a fresh entry being the start of the stream.
	Resumed bool

	// MaxItemID / MaxChunkID bound the enumerator. Zero means the
	// corresponding table is empty at entry.
	MaxItemID  int64
	MaxChunkID int64

	// HasResumeKey reports a resume from a saved resume key (b.7qq):
	// the caller positions the enumerator with ResumeAfter(ResumeKey).
	// False on a fresh entry (start of the stream) and on a resume of a
	// row saved without a key, which the caller positions with
	// SeekTo(Done) instead.
	HasResumeKey bool
	ResumeKey    availability.UpgradeResumeKey
}

// EnterUpgradeMode records durable entry into upgrade mode toward
// targetModelID and returns the snapshot state the re-embed loop
// consumes.
//
// Semantics per subtask 3b acceptance:
//
//   - Fresh entry (no prior in-progress row, OR in-progress with
//     Done==0, OR in-progress with progress recorded toward a target
//     other than targetModelID): total = count(items) + count(chunks)
//     within the snapshot caps; done = 0.
//   - Resume (in-progress row with Done > 0 whose recorded target is
//     targetModelID, or a legacy row that records no target): total is
//     recomputed against the current corpus, so the status surface
//     reflects new arrivals immediately. With a saved resume key
//     (b.7qq) the key is kept and done is recounted as the entries
//     within the caps at or below it — the re-embedded entries that
//     still exist — so entries deleted between runs drop out of both
//     done and total. Without a key (a row saved before the key
//     existed) done is preserved (capped at total) and the caller
//     falls back to the positional SeekTo. A legacy row's progress is
//     taken to be toward targetModelID; the caller (Run, stage 0) has
//     already reset it when the partial vectors say otherwise.
//   - Empty corpus: total = 0 is written verbatim and the caller
//     proceeds straight to the flip — no enumeration, no re-embed
//     work.
//
// Every entry writes the row through writer.SetInProgressFor (or, on a
// keyed resume, writer.SetInProgressAt, which keeps the key), so the
// target is recorded in the same statement that sets in_progress
// (b.uei) — a legacy row becomes a recorded one at its first entry.
//
// The snapshot caps are captured as SELECT MAX(id) values BEFORE the
// counts, and the counts constrain to id <= cap. Both queries hit
// SQLite's WAL snapshot within the same call frame but not the same
// transaction — the tiny race window (an item arriving between
// SELECT MAX and SELECT COUNT) is bounded by the cap so the count can
// only be off-by-one downward at worst if a delete lands between the
// two, never upward. That is acceptable for a status counter that
// re-syncs on the next resume.
func EnterUpgradeMode(
	ctx context.Context,
	db *sql.DB,
	reader StateReader,
	writer StateWriter,
	targetModelID string,
) (EntryResult, error) {
	if db == nil {
		return EntryResult{}, fmt.Errorf("upgrade.EnterUpgradeMode: nil db")
	}
	if reader == nil {
		return EntryResult{}, fmt.Errorf("upgrade.EnterUpgradeMode: nil state reader")
	}
	if writer == nil {
		return EntryResult{}, fmt.Errorf("upgrade.EnterUpgradeMode: nil state writer")
	}
	if targetModelID == "" {
		return EntryResult{}, fmt.Errorf("upgrade.EnterUpgradeMode: empty target model ID")
	}

	row, err := reader.Read(ctx)
	if err != nil {
		return EntryResult{}, fmt.Errorf("upgrade.EnterUpgradeMode: read state: %w", err)
	}

	maxItemID, err := selectMaxID(ctx, db, "items")
	if err != nil {
		return EntryResult{}, err
	}
	maxChunkID, err := selectMaxID(ctx, db, "chunks")
	if err != nil {
		return EntryResult{}, err
	}
	itemCount, err := countIDsLE(ctx, db, "items", maxItemID)
	if err != nil {
		return EntryResult{}, err
	}
	chunkCount, err := countIDsLE(ctx, db, "chunks", maxChunkID)
	if err != nil {
		return EntryResult{}, err
	}
	total := itemCount + chunkCount

	done := 0
	resumed := false
	ownProgress := row.TargetModelID == "" || row.TargetModelID == targetModelID
	if row.InProgress && row.Done > 0 && ownProgress {
		resumed = true
		if row.HasResumeKey {
			// Counted after total, so a delete racing the two counts can
			// only make done smaller, never make done == total while an
			// entry above the key remains.
			done, err = countAtOrBelowKey(ctx, db, row.ResumeKey, maxItemID, maxChunkID)
			if err != nil {
				return EntryResult{}, err
			}
		} else {
			done = row.Done
		}
		if done > total {
			// Defensive cap — corpus shrank between runs (item deletes).
			// Trimming keeps the status renderer honest; the flip path
			// treats Done==Total as "no work left" so the surplus we
			// discard here has already been accounted for on the prior
			// run.
			done = total
		}
	}

	keyed := resumed && row.HasResumeKey
	if keyed {
		err = writer.SetInProgressAt(targetModelID, done, total, row.ResumeKey)
	} else {
		err = writer.SetInProgressFor(targetModelID, done, total)
	}
	if err != nil {
		return EntryResult{}, fmt.Errorf("upgrade.EnterUpgradeMode: write state: %w", err)
	}
	res := EntryResult{
		Done:       done,
		Total:      total,
		Resumed:    resumed,
		MaxItemID:  maxItemID,
		MaxChunkID: maxChunkID,
	}
	if keyed {
		res.HasResumeKey = true
		res.ResumeKey = row.ResumeKey
	}
	return res, nil
}

// countAtOrBelowKey counts the entries within the snapshot caps at or
// below the resume key: the items with id <= min(key.ItemID, maxItemID)
// plus the chunks with id <= min(key.ChunkID, maxChunkID). Those are the
// entries already re-embedded that still exist; the rest of the pass is
// what the enumerator emits after ResumeAfter(key).
func countAtOrBelowKey(ctx context.Context, db *sql.DB, key availability.UpgradeResumeKey, maxItemID, maxChunkID int64) (int, error) {
	items, err := countIDsLE(ctx, db, "items", min(key.ItemID, maxItemID))
	if err != nil {
		return 0, err
	}
	chunks, err := countIDsLE(ctx, db, "chunks", min(key.ChunkID, maxChunkID))
	if err != nil {
		return 0, err
	}
	return items + chunks, nil
}

// selectMaxID returns MAX(id) for a table, treating an empty table
// (NULL max) as 0. Tables are named as literals from a fixed
// package-local set (items, chunks) — no user-supplied identifier
// reaches the fmt.Sprintf here, so the format-string injection risk is
// absent by construction.
func selectMaxID(ctx context.Context, db *sql.DB, table string) (int64, error) {
	var n sql.NullInt64
	if err := db.QueryRowContext(ctx,
		fmt.Sprintf("SELECT MAX(id) FROM %s", table),
	).Scan(&n); err != nil {
		return 0, fmt.Errorf("upgrade: max(%s.id): %w", table, err)
	}
	if !n.Valid {
		return 0, nil
	}
	return n.Int64, nil
}

// countIDsLE returns COUNT(*) FROM table WHERE id <= maxID. Zero when
// maxID <= 0 (an empty table) so no query is issued in that case.
func countIDsLE(ctx context.Context, db *sql.DB, table string, maxID int64) (int, error) {
	if maxID <= 0 {
		return 0, nil
	}
	var c int
	if err := db.QueryRowContext(ctx,
		fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE id <= ?", table),
		maxID,
	).Scan(&c); err != nil {
		return 0, fmt.Errorf("upgrade: count(%s): %w", table, err)
	}
	return c, nil
}
