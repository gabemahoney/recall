package upgrade

// Atomic flip, deferred deletion, and startup orphan cleanup
// (E15 t3.o7w.zn.r4.3p).
//
// # D2: one real-table transaction
//
// The "flip" is a two-write atomic step: update the singleton active-
// model row in service_metadata AND clear the singleton upgrade_state
// row. Both are REAL SQLite tables, so a plain BeginTx / Commit is a
// strict all-or-nothing publish. The vec0 embeddings table is a
// virtual table whose write atomicity we do NOT rely on — D2 rules
// that out. Deletion of the old-model vectors is a SEPARATE step run
// after the flip commits.
//
// A crash between the flip commit and the deletion pass leaves the
// DB in a safe state: old-model rows sit in vec0 tagged with the
// superseded model_id; SR-1.4's KNN filter refuses to score them
// against the new active model; startup orphan cleanup (on the next
// process boot) deletes them idempotently.
//
// # PauseBeforeFlipEnvVar (test seam)
//
// A resident-process test that wants to observe the "re-embed
// complete, flip not yet run" window sets this env var to a file
// path. WaitForFlipPauseGate blocks (polling) until the file exists
// on disk, then proceeds. Unset / empty means "no pause" — the
// production default. This is analogous to the RECALL_FAKE_UNBLOCK_FILE
// seam on the fake embedder; it exists purely so acceptance tests can
// freeze the upgrade lifecycle at a known point.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/store"
)

// PauseBeforeFlipEnvVar names the env var that, when set to a
// non-empty file path, holds the upgrade engine at the end of the
// re-embed pass BEFORE the flip transaction runs. The engine polls
// for the path's existence at PauseBeforeFlipPollInterval and
// proceeds once the file appears (or ctx expires). Unset means the
// engine flips immediately.
//
// Test-accept owns the file-drop side; the engine owns the gate
// placement (between ReEmbed's return and Flip's begin). Coordinated
// via t2 engineer + test-accept per team-lead ruling.
const PauseBeforeFlipEnvVar = "RECALL_UPGRADE_PAUSE_BEFORE_FLIP"

// PauseBeforeFlipPollInterval is how often the gate re-checks the
// file's existence. Small enough that a test's file-write is
// observed quickly; not zero (busy-loop). Not exported as a knob —
// tests tolerate ~100ms latency.
const PauseBeforeFlipPollInterval = 50 * time.Millisecond

// WaitForFlipPauseGate blocks until PauseBeforeFlipEnvVar's file
// exists on disk, ctx expires, or the env var is unset (no-op).
// Idempotent — safe to call multiple times.
func WaitForFlipPauseGate(ctx context.Context) error {
	path := os.Getenv(PauseBeforeFlipEnvVar)
	if path == "" {
		return nil
	}
	// Fast path: file already exists.
	if _, err := os.Stat(path); err == nil {
		return nil
	}
	ticker := time.NewTicker(PauseBeforeFlipPollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return fmt.Errorf("upgrade: pause-before-flip gate: %w", ctx.Err())
		case <-ticker.C:
			if _, err := os.Stat(path); err == nil {
				return nil
			}
		}
	}
}

// FlipStore is the narrow store surface Flip needs — SetActiveModelID
// is the sole SR-1.4-endorsed writer for the singleton row (see
// internal/store/embeddings.go's design note pinning that
// responsibility to startup/upgrade). Satisfied by *store.Store.
type FlipStore interface {
	GetActiveModelID(ctx context.Context) (string, bool, error)
}

// Flip performs the atomic D2 handoff: set active_embedding_model_id
// to newModelID AND clear the upgrade_state singleton, in ONE
// real-table transaction. The vec0 table is NOT read or written by
// this call — deletion of the superseded-model rows is a distinct,
// idempotent follow-up step (see DeleteSupersededVectors).
//
// # Guardrails
//
//   - newModelID must be non-empty.
//   - The DB's current active model must equal expectedOldModelID.
//     A mismatch means the caller's routing decided the wrong flip
//     direction (a bug); the tx rolls back with a descriptive
//     error. This is defensive, not load-bearing — startup routing
//     computes both IDs from the same source of truth (config +
//     service_metadata) before invoking the upgrade engine.
//
// The upgrade_state row is deleted rather than zeroed so subsequent
// availability.Reader queries see "no upgrade" without a value
// distinction on in_progress.
func Flip(ctx context.Context, db *sql.DB, expectedOldModelID, newModelID string) error {
	if db == nil {
		return fmt.Errorf("upgrade.Flip: nil db")
	}
	if newModelID == "" {
		return fmt.Errorf("upgrade.Flip: empty newModelID")
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("upgrade.Flip: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// Guardrail: current active must be the expected old.
	var active sql.NullString
	if err := tx.QueryRowContext(ctx,
		`SELECT value FROM service_metadata WHERE key = ?`, activeModelKey,
	).Scan(&active); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("upgrade.Flip: active_embedding_model_id row absent (startup ordering bug)")
		}
		return fmt.Errorf("upgrade.Flip: read active: %w", err)
	}
	if !active.Valid || active.String == "" {
		return fmt.Errorf("upgrade.Flip: active model ID unset (startup ordering bug)")
	}
	if expectedOldModelID != "" && active.String != expectedOldModelID {
		return fmt.Errorf(
			"upgrade.Flip: recorded active %q ≠ expected old %q (routing decided the wrong direction)",
			active.String, expectedOldModelID)
	}
	if active.String == newModelID {
		return fmt.Errorf("upgrade.Flip: recorded active already equals newModelID %q (nothing to flip)", newModelID)
	}

	// 1) Set active model → newModelID (real table).
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO service_metadata(key, value) VALUES(?, ?)
		 ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
		activeModelKey, newModelID,
	); err != nil {
		return fmt.Errorf("upgrade.Flip: set active model: %w", err)
	}

	// 2) Ensure the upgrade_state table exists (idempotent), then
	//    delete the singleton row. Table creation matches the write
	//    path's discipline (availability.UpgradeStateSQLWriter bundles
	//    the CREATE TABLE IF NOT EXISTS with its writes so no
	//    dedicated migration exists) — replicating it here keeps
	//    Flip robust when called against a fresh DB.
	if _, err := tx.ExecContext(ctx, availability.UpgradeStateCreateTableSQL); err != nil {
		return fmt.Errorf("upgrade.Flip: install upgrade_state schema: %w", err)
	}
	stmt := fmt.Sprintf(
		"DELETE FROM %s WHERE %s = 1",
		availability.UpgradeStateTableName,
		availability.UpgradeStateColID,
	)
	if _, err := tx.ExecContext(ctx, stmt); err != nil {
		return fmt.Errorf("upgrade.Flip: clear upgrade_state: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("upgrade.Flip: commit: %w", err)
	}
	return nil
}

// activeModelKey mirrors the private constant in internal/store —
// duplicated here because the flip transaction writes the row
// directly (bundled with the upgrade_state clear) rather than through
// Store.SetActiveModelID, so D2's single-tx atomicity is preserved.
// The two constants stay lockstep via the E15 acceptance suite
// (t3.o7w.zn.r4.je pins the flipped row's value) — a rename in the
// store would surface as a scan miss on that test.
const activeModelKey = "active_embedding_model_id"

// VectorDeleter is the narrow store surface DeleteSupersededVectors
// and OrphanCleanup call — DeleteEmbeddingsByModel filters on the
// model_id metadata column. Satisfied by *store.Store.
type VectorDeleter interface {
	DeleteEmbeddingsByModel(ctx context.Context, modelID string) error
	DistinctEmbeddingModelIDs(ctx context.Context) ([]string, error)
	GetActiveModelID(ctx context.Context) (string, bool, error)
}

// Compile-time assertion.
var _ VectorDeleter = (*store.Store)(nil)

// DeleteSupersededVectors is the deferred deletion pass D2 pins as a
// separate step from the Flip transaction. It removes every vec0 row
// tagged with supersededModelID. Idempotent — a repeat call after all
// rows are gone is a no-op.
//
// Called immediately after Flip on the same process, AND indirectly
// by OrphanCleanup on a subsequent startup if that first call was
// interrupted. Together the two invocations guarantee the eventual
// "zero old-model rows" acceptance state regardless of when the
// process was killed.
func DeleteSupersededVectors(ctx context.Context, del VectorDeleter, supersededModelID string) error {
	if del == nil {
		return fmt.Errorf("upgrade.DeleteSupersededVectors: nil VectorDeleter")
	}
	if supersededModelID == "" {
		return fmt.Errorf("upgrade.DeleteSupersededVectors: empty supersededModelID")
	}
	return del.DeleteEmbeddingsByModel(ctx, supersededModelID)
}

// OrphanCleanup runs at startup when NO upgrade is in progress. If
// vec0 holds any row whose model_id != active, it deletes those rows
// so a prior crash between Flip and DeleteSupersededVectors cannot
// leave orphan vectors visible to the future upgrade lifecycle. Also
// closes the loop on any historical DB that predates the coexistence
// discipline.
//
// The routine is idempotent and safe under concurrent read fanout:
// SR-1.4's KNN filter already refuses the rows we are about to
// delete, so a status probe running in parallel cannot observe a
// visible transition.
//
// # Absent-active semantics
//
// When the DB has no recorded active model ID (fresh install BEFORE
// startup routing initialised the row), OrphanCleanup is a no-op —
// there is no "active" reference against which to define "orphan",
// and DecideStartup's first-run-init branch has not yet written the
// row. On the next serve the row is present and the cleanup finds
// nothing to delete.
func OrphanCleanup(ctx context.Context, del VectorDeleter) error {
	if del == nil {
		return fmt.Errorf("upgrade.OrphanCleanup: nil VectorDeleter")
	}
	active, ok, err := del.GetActiveModelID(ctx)
	if err != nil {
		return fmt.Errorf("upgrade.OrphanCleanup: read active model: %w", err)
	}
	if !ok || active == "" {
		return nil
	}
	mids, err := del.DistinctEmbeddingModelIDs(ctx)
	if err != nil {
		return fmt.Errorf("upgrade.OrphanCleanup: enumerate model_ids: %w", err)
	}
	for _, mid := range mids {
		if mid == active {
			continue
		}
		if err := del.DeleteEmbeddingsByModel(ctx, mid); err != nil {
			return fmt.Errorf("upgrade.OrphanCleanup: delete model %q: %w", mid, err)
		}
	}
	return nil
}
