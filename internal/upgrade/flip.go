package upgrade

// Atomic flip, deferred deletion, startup orphan cleanup
// (E15 t3.o7w.zn.r4.3p), and cancellation of an upgrade whose config
// was reverted mid-flight (b.8cm).
//
// # D2: one real-table transaction
//
// The flip updates the singleton active-model row in service_metadata,
// clears the singleton upgrade_state row and conditionally starts the Topic
// re-embed phase in its state record. These are real SQLite tables, so a
// plain BeginTx / Commit is a strict all-or-nothing publish. The phase starts
// exactly when the incoming message model becomes active, without waiting on
// Topic work, a lease or batch spacing. The nothing-to-flip branch applies
// the same conditional phase start when clearing upgrade_state. The vec0
// embeddings table is a virtual table whose write atomicity we do NOT rely on
// — D2 rules that out. Deletion of the old-model vectors is a SEPARATE step run
// after the flip commits.
// Design: docs/architecture/model-upgrade.md and docs/architecture/topics.md.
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

// ErrNothingToFlip is returned (wrapped) by Flip when the recorded
// active model already equals the upgrade's target. That is a
// finished (or cancelled) upgrade, not a failure: Flip has already
// committed the upgrade_state clear and any matching Topic phase start when
// it returns this, so the caller treats it as success. It is a sentinel rather
// than nil because the caller must NOT run the superseded-model deletion
// afterwards — the "old" model it would delete may be the active one.
var ErrNothingToFlip = errors.New("upgrade.Flip: recorded active model already equals the upgrade target (nothing to flip)")

// Flip performs the atomic D2 handoff: set active_embedding_model_id
// to newModelID AND clear the upgrade_state singleton, in ONE
// real-table transaction. In that transaction it also starts the Topic
// re-embed phase if the Topic state records a message upgrade for newModelID.
// A nonmatching Topic record is unchanged; a storage failure rolls back the
// entire transaction. This message-side transaction is outside the Topic
// transaction recorder: its only Topic write is the state record, and it
// takes no Topic lease or batch spacing. The vec0 table is NOT read or written
// by this call — deletion of the superseded-model rows is a distinct,
// idempotent follow-up step (see DeleteSupersededVectors).
//
// # Guardrails
//
//   - newModelID must be non-empty.
//   - The DB's current active model already equals newModelID: there
//     is nothing to flip. The upgrade is finished (or was cancelled by
//     a config revert), so Flip clears the upgrade_state singleton,
//     conditionally starts the same Topic phase, commits, and returns
//     ErrNothingToFlip — non-fatal; the active
//     row is untouched. Checked before the expected-old guardrail so
//     an already-reached target never reads as a wrong direction.
//   - Otherwise the DB's current active model must equal
//     expectedOldModelID. A mismatch (active is neither the expected
//     old nor the new model) means the caller's routing decided the
//     wrong flip direction (a bug); the tx rolls back with a
//     descriptive error. This is defensive, not load-bearing —
//     startup routing computes both IDs from the same source of truth
//     (config + service_metadata) before invoking the upgrade engine.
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
	if active.String == newModelID {
		// Nothing to flip: the target is already active. Finish the
		// upgrade by clearing its durable row so no later boot routes
		// back into it.
		if err := clearUpgradeStateTx(ctx, tx); err != nil {
			return err
		}
		if _, err := store.StartTopicReembedPhaseTx(ctx, tx, newModelID); err != nil {
			return fmt.Errorf("upgrade.Flip: start Topic re-embed phase: %w", err)
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("upgrade.Flip: commit nothing-to-flip clear: %w", err)
		}
		return fmt.Errorf("%w (target %q)", ErrNothingToFlip, newModelID)
	}
	if expectedOldModelID != "" && active.String != expectedOldModelID {
		return fmt.Errorf(
			"upgrade.Flip: recorded active %q is neither the expected old %q nor the new %q (routing decided the wrong direction)",
			active.String, expectedOldModelID, newModelID)
	}

	// 1) Set active model → newModelID (real table).
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO service_metadata(key, value) VALUES(?, ?)
		 ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
		activeModelKey, newModelID,
	); err != nil {
		return fmt.Errorf("upgrade.Flip: set active model: %w", err)
	}

	// 2) Clear the upgrade_state singleton in the same tx.
	if err := clearUpgradeStateTx(ctx, tx); err != nil {
		return err
	}
	// 3) Start the matching Topic phase in the same publish. It writes no
	// values, vectors, owners or spacing record and waits on no Topic work.
	if _, err := store.StartTopicReembedPhaseTx(ctx, tx, newModelID); err != nil {
		return fmt.Errorf("upgrade.Flip: start Topic re-embed phase: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("upgrade.Flip: commit: %w", err)
	}
	return nil
}

// clearUpgradeStateTx ensures the upgrade_state schema (idempotent),
// then deletes the singleton row, inside tx. The schema step matches
// the write path's discipline (availability.UpgradeStateSQLWriter runs
// availability.EnsureUpgradeStateSchema inside each write's
// transaction, so no dedicated migration exists) — replicating it here
// keeps Flip robust when called against a fresh DB.
func clearUpgradeStateTx(ctx context.Context, tx *sql.Tx) error {
	if err := availability.EnsureUpgradeStateSchema(ctx, tx); err != nil {
		return fmt.Errorf("upgrade.Flip: %w", err)
	}
	stmt := fmt.Sprintf(
		"DELETE FROM %s WHERE %s = 1",
		availability.UpgradeStateTableName,
		availability.UpgradeStateColID,
	)
	if _, err := tx.ExecContext(ctx, stmt); err != nil {
		return fmt.Errorf("upgrade.Flip: clear upgrade_state: %w", err)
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
// interrupted or failed. Together the two invocations guarantee the eventual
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
	if _, err := deleteNonActiveVectors(ctx, del); err != nil {
		return fmt.Errorf("upgrade.OrphanCleanup: %w", err)
	}
	return nil
}

// deleteNonActiveVectors deletes every vec0 row whose model_id is not
// the recorded active model and returns the model IDs it deleted, in
// enumeration order. A DB with no recorded active model is a no-op
// (see OrphanCleanup's absent-active semantics). Stops at the first
// delete error, returning the IDs deleted before it.
func deleteNonActiveVectors(ctx context.Context, del VectorDeleter) ([]string, error) {
	active, ok, err := del.GetActiveModelID(ctx)
	if err != nil {
		return nil, fmt.Errorf("read active model: %w", err)
	}
	if !ok || active == "" {
		return nil, nil
	}
	mids, err := del.DistinctEmbeddingModelIDs(ctx)
	if err != nil {
		return nil, fmt.Errorf("enumerate model_ids: %w", err)
	}
	var deleted []string
	for _, mid := range mids {
		if mid == active {
			continue
		}
		if err := del.DeleteEmbeddingsByModel(ctx, mid); err != nil {
			return deleted, fmt.Errorf("delete model %q: %w", mid, err)
		}
		deleted = append(deleted, mid)
	}
	return deleted, nil
}

// UpgradeStateClearer is the narrow durable-state surface
// CancelPendingUpgrade needs. Satisfied by
// *availability.UpgradeStateSQLWriter.
type UpgradeStateClearer interface {
	Clear() error
}

// Compile-time assertion.
var _ UpgradeStateClearer = (*availability.UpgradeStateSQLWriter)(nil)

// ErrAbandonedVectorsNotDeleted is wrapped by a CancelPendingUpgrade
// error raised AFTER the upgrade_state clear committed: the
// cancellation took effect (the upgrade gate is lifted, the active
// model serves) and only deleting the abandoned target's partial
// vectors failed. Those rows are unreachable (the SR-1.4 KNN filter
// refuses non-active models) and the next normal boot's OrphanCleanup
// deletes them, so the caller logs such an error and carries on. A
// CancelPendingUpgrade error that does not wrap it means the
// cancellation did not take effect.
var ErrAbandonedVectorsNotDeleted = errors.New("upgrade cancelled, but its partial vectors were not deleted")

// CancelPendingUpgrade abandons an in-flight upgrade (b.8cm). Startup
// routing calls it when the durable upgrade_state row is set but
// model_config.yaml names the recorded active model again — the
// operator reverted the config mid-upgrade. The active model never
// changed (only the flip changes it), so cancelling is:
//
//  1. clear the upgrade_state singleton, lifting the upgrade gate; then
//  2. delete every vector whose model_id is not the active model —
//     the abandoned target's partially re-embedded rows (the same
//     deletion OrphanCleanup runs on a normal boot).
//
// It returns the model IDs whose vectors step 2 deleted, so the caller
// can say in its log line whether the abandoned target's partial
// vectors were deleted. The caller names the target from the one the
// upgrade_state row recorded at entry (b.uei); for a legacy row that
// records none, it falls back to naming it from this list, which is
// empty when the upgrade had committed no re-embed batch yet.
//
// The order is crash-safe: a crash after step 1 leaves no row, so the
// next boot routes to normal startup and its OrphanCleanup finishes
// step 2; a crash before step 1 routes back here. Both steps are
// idempotent. Errors tell the two steps apart the same way: a step 2
// failure wraps ErrAbandonedVectorsNotDeleted (the cancellation took
// effect; non-fatal) and returns the model IDs deleted before it; any
// other error (argument guards, step 1) means nothing changed.
func CancelPendingUpgrade(ctx context.Context, del VectorDeleter, state UpgradeStateClearer) ([]string, error) {
	if del == nil {
		return nil, fmt.Errorf("upgrade.CancelPendingUpgrade: nil VectorDeleter")
	}
	if state == nil {
		return nil, fmt.Errorf("upgrade.CancelPendingUpgrade: nil UpgradeStateClearer")
	}
	if err := state.Clear(); err != nil {
		return nil, fmt.Errorf("upgrade.CancelPendingUpgrade: clear upgrade_state: %w", err)
	}
	deleted, err := deleteNonActiveVectors(ctx, del)
	if err != nil {
		return deleted, fmt.Errorf("upgrade.CancelPendingUpgrade: %w: %w", ErrAbandonedVectorsNotDeleted, err)
	}
	return deleted, nil
}
