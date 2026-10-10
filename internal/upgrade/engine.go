package upgrade

// Engine wrapper: ties EnterUpgradeMode → ReEmbed → CoverMissing →
// pause gate → Flip → DeleteSupersededVectors into ONE entry point cmd/recall's
// serve wiring calls for the KindUpgrade / KindResumeUpgrade
// branches. Kept as a separate file so the compositional shape is
// grep-visible from a serve.go reader without spelunking three files.
//
// # Ownership
//
// This is the "engine" from the epic's title (t2.o7w.zn.r4
// "Re-embed engine"). It does not know about the surrounding process
// (workers, MCP host, availability provider) — the caller
// gives it a store handle, an embedder bound to the incoming model,
// the durable state accessors, the two model IDs, a log sink for
// operator diagnostics and, optionally, serve's embedder gate.
//
// # Embedder gate
//
// EngineDeps.EmbedGate (SR-10.5; not the flip pause gate of stage 3)
// reaches the two stages that make Embed calls, the re-embed loop
// (stage 2) and the pre-flip coverage check (stage 2b), whose embed
// calls pass it as message work. No other stage touches it: the entry,
// the foreign-vector deletion, the flip, the superseded-vector deletion
// and the orphan cleanup run as without it.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/embedgate"
	"github.com/gabemahoney/recall/internal/store"
)

// EngineDeps bundles the process-provided handles. Every field is
// required except EmbedGate, the one optional dependency: nil means
// ungated, which tests use. The Log sink receives one operator-facing
// line per major stage (entry, re-embed complete, flip complete,
// deletion complete); pass io.Discard to suppress (Run also treats a
// nil Log as io.Discard).
type EngineDeps struct {
	// DB is the store handle used for enter counts + flip transaction.
	DB *sql.DB

	// Store is the store handle the re-embed loop's write path calls
	// through (WriteUpgradeEmbeddings) and the flip's deletion pass
	// uses (DeleteEmbeddingsByModel).
	Store *store.Store

	// Embedder is bound to the INCOMING model (NewModelID). Its
	// Probe has already succeeded at startup; the engine never
	// re-probes.
	Embedder Embedder

	// StateReader / StateWriter are the canonical durable
	// upgrade-state accessors (E14 D3). The StateWriter also acts as
	// the ReEmbed loop's progress publisher (SetInProgressAt), and
	// resets the progress of a cancelled upgrade (SetInProgress).
	StateReader StateReader
	StateWriter interface {
		StateWriter
		ProgressWriter
		SetInProgress(done, total int) error
	}

	Log io.Writer

	// EmbedGate is serve's embedder gate (SR-10.5), not the flip pause
	// gate. Optional: nil means ungated, which tests use. Run passes it
	// to the re-embed loop (ReEmbedConfig.EmbedGate) and the pre-flip
	// coverage check (CoverageConfig.EmbedGate) only; no other stage
	// touches it.
	EmbedGate *embedgate.Gate
}

// Params are the routing-decision inputs threaded from
// startup.DecideStartup.
type Params struct {
	// OldModelID is the DB's recorded active model at the moment the
	// engine starts. Run refuses to start unless it equals the recorded
	// active model (see Run). Used by the flip's guardrail and by
	// DeleteSupersededVectors after the flip.
	OldModelID string

	// NewModelID is the config's model. Threaded into WriteUpgradeEmbeddings
	// and Flip. Non-empty required.
	NewModelID string

	// BatchSize overrides the re-embed batch cap. Zero → DefaultBatchSize.
	BatchSize int
}

// Run performs the full upgrade lifecycle. Returns nil once the
// upgrade is complete: the flip has committed (a failure of the
// superseded-model deletion after it is logged, not returned), or the
// target is already the active model (nothing to flip: the durable row
// is cleared and the upgrade counts as finished). Returns a *HaltError
// on TEI-side failure and any other error on storage or state issues;
// every error return means the flip has not committed, so the active
// model is unchanged. The caller (cmd/recall/serve.go) inspects the
// return via errors.As(*HaltError) to decide the operator-facing
// diagnostic and the exit posture (non-zero on halt to satisfy the
// SR-4.2 never-wedge contract).
//
// Run refuses to start — an error, with nothing written or deleted —
// unless the DB records an active model and it equals p.OldModelID
// (OldModelID == NewModelID == active is allowed; it finishes as
// nothing to flip). See the precondition below.
//
// A resumed upgrade whose recorded target is a model other than
// NewModelID (config changed to a third model mid-upgrade) is
// cancelled and restarted from 0 toward NewModelID; a legacy row that
// records no target is judged by its partial vectors' model IDs
// instead. See stage 0.
func Run(ctx context.Context, deps EngineDeps, p Params) error {
	if deps.DB == nil || deps.Store == nil {
		return fmt.Errorf("upgrade.Run: nil DB or Store")
	}
	if deps.Embedder == nil {
		return fmt.Errorf("upgrade.Run: nil Embedder (upgrade requires a probed embedder for the incoming model)")
	}
	if deps.StateReader == nil || deps.StateWriter == nil {
		return fmt.Errorf("upgrade.Run: nil StateReader / StateWriter")
	}
	if p.NewModelID == "" {
		return fmt.Errorf("upgrade.Run: empty NewModelID")
	}
	log := deps.Log
	if log == nil {
		log = io.Discard
	}

	// Precondition: the recorded active model is p.OldModelID. Stage 0
	// treats every vector under neither OldModelID nor NewModelID as
	// foreign and stage 1b deletes it, both before the flip's own
	// wrong-direction guardrail runs. So a wrong-direction run (active
	// A, Old=B, New=C) or a resume with no recorded active model
	// (OldModelID "") would delete the live index. Refuse both here,
	// before anything is written or deleted.
	active, hasActive, err := deps.Store.GetActiveModelID(ctx)
	if err != nil {
		return fmt.Errorf("upgrade.Run: read active model: %w", err)
	}
	if !hasActive || active == "" {
		return fmt.Errorf(
			"upgrade.Run: the database records no active model (upgrade old=%q, new=%q); refusing to upgrade, nothing written or deleted",
			p.OldModelID, p.NewModelID)
	}
	if active != p.OldModelID {
		return fmt.Errorf(
			"upgrade.Run: recorded active model %q is not the upgrade's old model %q (new=%q; routing decided the wrong direction); refusing to upgrade, nothing written or deleted",
			active, p.OldModelID, p.NewModelID)
	}

	// Stage 0: is the durable progress this run's own? When
	// model_config.yaml was changed to a third model mid-upgrade
	// (b.8cm), the saved progress was made toward a DIFFERENT target:
	// Done counts entries re-embedded under that other model, and
	// resuming from it would leave the first Done entries with no
	// NewModelID vector after the flip. abandonedTargets decides from
	// the target the row recorded at entry, or, for a legacy row that
	// records none, from vectors under a FOREIGN model (neither the
	// active nor this run's target). Cancel that upgrade's progress
	// (reset Done to 0, so this run is a fresh upgrade to NewModelID)
	// BEFORE deleting its vectors: a crash in between still finds
	// Done=0, never a stale Done with the evidence gone.
	row, err := deps.StateReader.Read(ctx)
	if err != nil {
		return fmt.Errorf("upgrade.Run: read upgrade state: %w", err)
	}
	foreign, err := foreignModelIDs(ctx, deps.Store, p)
	if err != nil {
		return fmt.Errorf("upgrade.Run: %w", err)
	}
	if abandoned := abandonedTargets(row, foreign, p.NewModelID); len(abandoned) > 0 && row.Done > 0 {
		fmt.Fprintf(log,
			"recall serve: upgrade engine: cancelled pending upgrade to %s (re-embedded %d of %d) because model_config.yaml now names %q; restarting the re-embed from 0\n",
			quoteModelIDs(abandoned), row.Done, row.Total, p.NewModelID)
		if err := deps.StateWriter.SetInProgress(0, row.Total); err != nil {
			return fmt.Errorf("upgrade.Run: reset progress of cancelled upgrade: %w", err)
		}
	}

	// Stage 1: durable entry / resume. The entry records NewModelID as
	// the upgrade's target in the same statement that sets in_progress.
	entry, err := EnterUpgradeMode(ctx, deps.DB, deps.StateReader, deps.StateWriter, p.NewModelID)
	if err != nil {
		return fmt.Errorf("upgrade.Run: enter: %w", err)
	}
	if entry.Resumed {
		fmt.Fprintf(log, "recall serve: upgrade engine: resuming (done=%d/%d, old=%q, new=%q)\n",
			entry.Done, entry.Total, p.OldModelID, p.NewModelID)
	} else {
		fmt.Fprintf(log, "recall serve: upgrade engine: entering (total=%d, old=%q, new=%q)\n",
			entry.Total, p.OldModelID, p.NewModelID)
	}

	// Stage 1b: delete the foreign vectors found in stage 0 (the
	// cancelled upgrade's partial re-embed, or orphans of an earlier
	// crash — which, beside progress recorded toward NewModelID, no
	// longer cost that progress). After entry, so the durable upgrade
	// gate is already up.
	for _, mid := range foreign {
		if err := deps.Store.DeleteEmbeddingsByModel(ctx, mid); err != nil {
			return fmt.Errorf("upgrade.Run: delete foreign-model vectors (model=%q): %w", mid, err)
		}
	}
	if len(foreign) > 0 {
		fmt.Fprintf(log, "recall serve: upgrade engine: deleted vectors of models that are neither active nor the target (models=%s)\n",
			quoteModelIDs(foreign))
	}

	// Stage 2: re-embed — skipped iff the target is already the
	// active model (nothing to upgrade; the store refuses upgrade
	// writes under the active model, and the flip below finishes the
	// upgrade as nothing-to-flip), or the corpus is empty, or resume
	// is already complete (Done >= Total). Empty-corpus fast-path per
	// subtask 3b acceptance: "Empty-corpus upgrade completes trivially
	// (total=0 → straight to flip)."
	//
	// A resume continues after the saved resume key (b.7qq), so
	// entries deleted or created between runs cannot shift it; a row
	// saved before the key existed falls back to the positional seek,
	// whose skips stage 2b repairs.
	if p.OldModelID == p.NewModelID {
		fmt.Fprintf(log, "recall serve: upgrade engine: target %q is already the active model; nothing to re-embed\n", p.NewModelID)
	} else {
		if entry.Done < entry.Total {
			enum := NewEnumerator(deps.DB, entry.MaxItemID, entry.MaxChunkID, DefaultPageSize)
			if entry.HasResumeKey {
				err = enum.ResumeAfter(entry.ResumeKey)
			} else {
				err = enum.SeekTo(ctx, entry.Done)
			}
			if err != nil {
				return fmt.Errorf("upgrade.Run: seek: %w", err)
			}
			if err := ReEmbed(ctx, ReEmbedConfig{
				Enumerator:  enum,
				Embedder:    deps.Embedder,
				Writer:      deps.Store,
				Progress:    deps.StateWriter,
				NewModelID:  p.NewModelID,
				InitialDone: entry.Done,
				Total:       entry.Total,
				BatchSize:   p.BatchSize,
				Log:         log,
				EmbedGate:   deps.EmbedGate,
			}); err != nil {
				// A HaltError flows out verbatim so the caller can
				// classify. Other errors get context.
				if IsHalt(err) {
					return err
				}
				return fmt.Errorf("upgrade.Run: re-embed: %w", err)
			}
			fmt.Fprintf(log, "recall serve: upgrade engine: re-embed complete (done=%d)\n", entry.Total)
		} else {
			fmt.Fprintf(log, "recall serve: upgrade engine: nothing to re-embed (done=%d/%d)\n", entry.Done, entry.Total)
		}

		// Stage 2b: pre-flip coverage check (b.7qq). The flip's
		// deferred deletion removes every old-model vector, so first
		// re-embed any entry of the pass that still exists with no
		// vector under the target. Writes vectors only, no progress.
		if err := coverBeforeFlip(ctx, deps, p, entry, log); err != nil {
			return err
		}
	}

	// Stage 3: pause seam for acceptance tests that need to observe
	// the "re-embed done, flip not yet run" window. No-op in
	// production (env var unset).
	if err := WaitForFlipPauseGate(ctx); err != nil {
		return fmt.Errorf("upgrade.Run: pause-before-flip: %w", err)
	}

	// Stage 4: atomic flip (D2 single real-table tx). Nothing to flip
	// (the target is already active) is a finished upgrade, not a
	// failure: Flip has cleared the durable row. The superseded-model
	// deletion below must NOT run then — its "old" model may be the
	// active one — so delete only non-active vectors (the orphan
	// cleanup) and report success. A cleanup failure is logged, not
	// fatal: those rows are unreachable and the next normal boot's
	// OrphanCleanup removes them.
	if err := Flip(ctx, deps.DB, p.OldModelID, p.NewModelID); err != nil {
		if !errors.Is(err, ErrNothingToFlip) {
			return fmt.Errorf("upgrade.Run: flip: %w", err)
		}
		fmt.Fprintf(log, "recall serve: upgrade engine: %q is already the active model; nothing to flip — upgrade state cleared, upgrade finished\n",
			p.NewModelID)
		if err := OrphanCleanup(ctx, deps.Store); err != nil {
			fmt.Fprintf(log, "recall serve: upgrade engine: orphan cleanup: %v\n", err)
		}
		return nil
	}
	fmt.Fprintf(log, "recall serve: upgrade engine: flipped active model %q → %q\n",
		p.OldModelID, p.NewModelID)

	// Stage 5: deferred idempotent deletion of the superseded model's
	// vector rows. The upgrade is complete once Flip commits, so a
	// deletion failure is logged, not returned, like the nothing-to-flip
	// cleanup above: those rows are unreachable, Flip has cleared the
	// durable row so the next boot on the new model routes to normal
	// startup, and that boot's OrphanCleanup removes them. A crash
	// between Flip and this pass ends the same way.
	if p.OldModelID != "" {
		if err := DeleteSupersededVectors(ctx, deps.Store, p.OldModelID); err != nil {
			fmt.Fprintf(log, "recall serve: upgrade engine: delete superseded-model vectors (model=%q): %v; the upgrade is complete and the leftover vectors are never queried; the next start on model %q deletes them\n",
				p.OldModelID, err, p.NewModelID)
		} else {
			fmt.Fprintf(log, "recall serve: upgrade engine: deleted superseded-model vectors (model=%q)\n",
				p.OldModelID)
		}
	}

	return nil
}

// coverBeforeFlip runs stage 2b: CoverMissing over this run's pass,
// with the durable progress (re-read, as the re-embed loop advanced it)
// for a HaltError's report, and one log line when it re-embedded
// anything. A HaltError flows out verbatim, as from stage 2.
func coverBeforeFlip(ctx context.Context, deps EngineDeps, p Params, entry EntryResult, log io.Writer) error {
	progress, err := deps.StateReader.Read(ctx)
	if err != nil {
		return fmt.Errorf("upgrade.Run: coverage check: read upgrade state: %w", err)
	}
	n, err := CoverMissing(ctx, CoverageConfig{
		DB:         deps.DB,
		Store:      deps.Store,
		Embedder:   deps.Embedder,
		NewModelID: p.NewModelID,
		MaxItemID:  entry.MaxItemID,
		MaxChunkID: entry.MaxChunkID,
		Done:       progress.Done,
		Total:      progress.Total,
		BatchSize:  p.BatchSize,
		Log:        log,
		EmbedGate:  deps.EmbedGate,
	})
	if err != nil {
		if IsHalt(err) {
			return err
		}
		return fmt.Errorf("upgrade.Run: coverage check: %w", err)
	}
	if n > 0 {
		fmt.Fprintf(log, "recall serve: upgrade engine: coverage check re-embedded entries that had no vector under %q (count=%d)\n",
			p.NewModelID, n)
	}
	return nil
}

// foreignModelIDs returns the model IDs present in vec0 that are
// neither p.OldModelID (the recorded active model) nor p.NewModelID
// (this run's target), in enumeration order.
func foreignModelIDs(ctx context.Context, s *store.Store, p Params) ([]string, error) {
	mids, err := s.DistinctEmbeddingModelIDs(ctx)
	if err != nil {
		return nil, fmt.Errorf("enumerate vector model IDs: %w", err)
	}
	var foreign []string
	for _, mid := range mids {
		if mid != p.OldModelID && mid != p.NewModelID {
			foreign = append(foreign, mid)
		}
	}
	return foreign, nil
}

// abandonedTargets names the target of the in-progress upgrade in row
// when its saved progress was made toward a model other than
// newModelID, and returns nil when there is no upgrade in progress or
// the progress is newModelID's own.
//
// A row that recorded its target at entry (b.uei) is compared
// directly; vectors play no part. A legacy row, written before the
// target was recorded (an upgrade in flight across the version that
// added it), falls back to the vector evidence: while an upgrade is in
// progress the only writer of non-active vectors is this engine, under
// its target, and every entry deletes foreign rows, so vectors under a
// foreign model (foreign) next to the progress mean it was made toward
// that model.
func abandonedTargets(row availability.UpgradeStateRow, foreign []string, newModelID string) []string {
	switch {
	case !row.InProgress:
		return nil
	case row.TargetModelID == "":
		return foreign
	case row.TargetModelID == newModelID:
		return nil
	default:
		return []string{row.TargetModelID}
	}
}

// quoteModelIDs renders model IDs for an operator log line: each
// quoted, comma-separated.
func quoteModelIDs(ids []string) string {
	quoted := make([]string, len(ids))
	for i, id := range ids {
		quoted[i] = strconv.Quote(id)
	}
	return strings.Join(quoted, ", ")
}

// Compile-time assertions: the availability writer satisfies both
// StateWriter (from enter.go) and ProgressWriter (from reembed.go),
// so a single *availability.UpgradeStateSQLWriter feeds both roles
// on the EngineDeps struct without a wrapper.
var (
	_ StateWriter    = (*availability.UpgradeStateSQLWriter)(nil)
	_ ProgressWriter = (*availability.UpgradeStateSQLWriter)(nil)
)
