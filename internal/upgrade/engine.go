package upgrade

// Engine wrapper: ties EnterUpgradeMode → ReEmbed → pause gate →
// Flip → DeleteSupersededVectors into ONE entry point cmd/recall's
// serve wiring calls for the KindUpgrade / KindResumeUpgrade
// branches. Kept as a separate file so the compositional shape is
// grep-visible from a serve.go reader without spelunking three files.
//
// # Ownership
//
// This is the "engine" from the epic's title (t2.o7w.zn.r4
// "Re-embed engine"). It does not know about the surrounding process
// (workers, REST/MCP hosts, availability provider) — the caller
// gives it a store handle, an embedder bound to the incoming model,
// the durable state accessors, the two model IDs, and a log sink for
// operator diagnostics.

import (
	"context"
	"database/sql"
	"fmt"
	"io"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/store"
)

// EngineDeps bundles the process-provided handles. Every field is
// required. The Log sink receives one operator-facing line per major
// stage (entry, re-embed complete, flip complete, deletion complete);
// pass io.Discard to suppress.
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
	// the ReEmbed loop's progress publisher (SetInProgress).
	StateReader StateReader
	StateWriter interface {
		StateWriter
		ProgressWriter
	}

	Log io.Writer
}

// Params are the routing-decision inputs threaded from
// startup.DecideStartup.
type Params struct {
	// OldModelID is the DB's recorded active model at the moment the
	// engine starts. Used by the flip's guardrail and by
	// DeleteSupersededVectors after the flip.
	OldModelID string

	// NewModelID is the config's model. Threaded into WriteUpgradeEmbeddings
	// and Flip. Non-empty required.
	NewModelID string

	// BatchSize overrides the re-embed batch cap. Zero → DefaultBatchSize.
	BatchSize int
}

// Run performs the full upgrade lifecycle. Returns nil on successful
// completion; a *HaltError on TEI-side failure; any other error on
// storage or state issues. The caller (cmd/recall/serve.go) inspects
// the return via errors.As(*HaltError) to decide the operator-facing
// diagnostic and the exit posture (non-zero on halt to satisfy the
// SR-4.2 never-wedge contract).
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

	// Stage 1: durable entry / resume.
	entry, err := EnterUpgradeMode(ctx, deps.DB, deps.StateReader, deps.StateWriter)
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

	// Stage 2: re-embed — skipped iff corpus is empty or resume is
	// already complete (Done >= Total). Empty-corpus fast-path per
	// subtask 3b acceptance: "Empty-corpus upgrade completes trivially
	// (total=0 → straight to flip)."
	if entry.Done < entry.Total {
		enum := NewEnumerator(deps.DB, entry.MaxItemID, entry.MaxChunkID, DefaultPageSize)
		if err := enum.SeekTo(ctx, entry.Done); err != nil {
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

	// Stage 3: pause seam for acceptance tests that need to observe
	// the "re-embed done, flip not yet run" window. No-op in
	// production (env var unset).
	if err := WaitForFlipPauseGate(ctx); err != nil {
		return fmt.Errorf("upgrade.Run: pause-before-flip: %w", err)
	}

	// Stage 4: atomic flip (D2 single real-table tx).
	if err := Flip(ctx, deps.DB, p.OldModelID, p.NewModelID); err != nil {
		return fmt.Errorf("upgrade.Run: flip: %w", err)
	}
	fmt.Fprintf(log, "recall serve: upgrade engine: flipped active model %q → %q\n",
		p.OldModelID, p.NewModelID)

	// Stage 5: deferred idempotent deletion of the superseded model's
	// vector rows. A crash between Flip and this pass is safe — the
	// next process boot's OrphanCleanup finishes the job.
	if p.OldModelID != "" {
		if err := DeleteSupersededVectors(ctx, deps.Store, p.OldModelID); err != nil {
			return fmt.Errorf("upgrade.Run: delete superseded vectors: %w", err)
		}
		fmt.Fprintf(log, "recall serve: upgrade engine: deleted superseded-model vectors (model=%q)\n",
			p.OldModelID)
	}

	return nil
}

// Compile-time assertions: the availability writer satisfies both
// StateWriter (from enter.go) and ProgressWriter (from reembed.go),
// so a single *availability.UpgradeStateSQLWriter feeds both roles
// on the EngineDeps struct without a wrapper.
var (
	_ StateWriter    = (*availability.UpgradeStateSQLWriter)(nil)
	_ ProgressWriter = (*availability.UpgradeStateSQLWriter)(nil)
)
