package upgrade

// Batched re-embed loop (E15 t3.o7w.zn.r4.my).
//
// # What this file owns
//
// Given a corpus enumerator (enumerator.go), a target-model embedder
// (core.Embedder implementing Probe/Embed under the new model), and
// the durable upgrade-state writer, ReEmbed drives the corpus through
// TEI in D1-bounded batches and publishes durable progress after
// every committed batch.
//
// # Design decisions in force
//
//   - D1 (batching): each TEI call carries at most MaxBatchSize=32
//     texts. The enumerator's NextBatch(n) fills the batch; a short
//     final batch (< n) is expected at EOF.
//   - D3 (re-embed existing text): chunk entries embed the STORED
//     chunk_text — no chunker involvement, no llama-server. That
//     invariant is enforced by the enumerator (it hands the caller
//     chunk_text verbatim) and preserved here (we forward CorpusEntry.Text
//     as-is to Embedder.Embed).
//   - Durable done advances ONLY after a batch's vec0 rows commit
//     via store.WriteUpgradeEmbeddings. A crash between the vec0
//     commit and the SetInProgress call redoes at most one batch on
//     resume — the writes are idempotent per (kind, id, model_id)
//     row_key (see store/upgrade.go).
//
// # Halt on TEI failure
//
// A TEI failure (typed core.BackendUnreachableError or any other
// Embed error) surfaces immediately as a *HaltError carrying the
// durable Done at the moment of failure. The caller (Task 3's serve
// wiring) treats a HaltError as "process must exit non-zero rather
// than idle NotOperational" — that satisfies the SR-4.2 never-wedge
// contract that TestUpgrade_NeverWedge_FailAfterProbeDuringUpgradeEntry
// pins.
//
// # No goroutines
//
// The loop is deliberately sequential: SR-1.4 write-serialisation is
// the store's job, and a single embed pipeline keeps the durable
// counter's monotonicity trivial. A future perf optimisation (parallel
// TEI calls behind a serialised write drain) could slot in without
// touching the caller contract because ReEmbed's inputs and outputs
// are pure data.

import (
	"context"
	"errors"
	"fmt"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
)

// MaxBatchSize is the D1 embed-batch cap. The re-embed loop enforces
// this ceiling even if the caller passes a larger BatchSize on
// ReEmbedConfig — a bug that permitted a fat batch would put back-
// pressure on TEI's internal queue and slow the whole pass; the
// ceiling makes the invariant grep-visible.
const MaxBatchSize = 32

// DefaultBatchSize is the batch cap used when ReEmbedConfig.BatchSize
// is left at its zero value. Set to MaxBatchSize so a production
// caller gets the D1 ceiling implicitly.
const DefaultBatchSize = MaxBatchSize

// Embedder is the narrow shape ReEmbed needs from a core.Embedder.
// The full core.Embedder interface is a superset; keeping the local
// alias means test callers can pass a hand-rolled minimal fake
// without pulling in the whole core surface.
type Embedder interface {
	Embed(ctx context.Context, texts []string) ([][]float32, error)
}

// Compile-time assertion: core.Embedder satisfies this narrower shape.
var _ Embedder = (core.Embedder)(nil)

// UpgradeEmbeddingsWriter is the narrow store-side write path ReEmbed
// consumes. Satisfied by *store.Store.
type UpgradeEmbeddingsWriter interface {
	WriteUpgradeEmbeddings(ctx context.Context, modelID string, entries []store.UpgradeEmbedding) error
}

// ProgressWriter is the durable-progress publisher. Satisfied by
// *availability.UpgradeStateSQLWriter (SetInProgress is the same
// method Task 1's EnterUpgradeMode uses to publish the initial row).
type ProgressWriter interface {
	SetInProgress(done, total int) error
}

// ReEmbedConfig bundles the inputs to ReEmbed. Every field is
// required except BatchSize (defaults to DefaultBatchSize).
type ReEmbedConfig struct {
	// Enumerator emits the corpus in stable order (items then chunks).
	// Constructed by the caller from EntryResult.MaxItemID /
	// MaxChunkID (Task 1) and pre-seeked to InitialDone so mid-loop
	// resume math stays out of this file.
	Enumerator *Enumerator

	// Embedder is the TEI (or fake) client bound to the INCOMING
	// model. It must have been probed already — ReEmbed never calls
	// Probe. A probe failure at startup is startup routing's problem;
	// once we are here the model is "servable" in principle and any
	// Embed failure is treated as a halt condition.
	Embedder Embedder

	// Writer is the store's upgrade-side embedding writer. Called
	// once per batch inside its own transaction.
	Writer UpgradeEmbeddingsWriter

	// Progress publishes the durable Done counter after each
	// committed batch. Satisfied by the same availability writer
	// EnterUpgradeMode used.
	Progress ProgressWriter

	// NewModelID is the model the incoming Embedder serves. Threaded
	// through Writer so every vec0 row is tagged consistently and
	// the row_key encoding embeds the same identity the KNN filter
	// will eventually flip to.
	NewModelID string

	// InitialDone is the durable Done value at loop entry. The
	// enumerator is expected to have been SeekTo'd to this offset by
	// the caller so the first NextBatch call yields the resume
	// entry.
	InitialDone int

	// Total is the durable Total that will be re-published as the
	// denominator on each SetInProgress call. Value is D8 (items +
	// chunks within the entry snapshot) captured by EnterUpgradeMode.
	Total int

	// BatchSize caps the per-Embed batch. Zero means DefaultBatchSize;
	// values > MaxBatchSize are silently clamped to MaxBatchSize to
	// preserve the D1 ceiling.
	BatchSize int
}

// HaltError signals a TEI (embed backend) failure that halts the
// re-embed loop with the durable Done preserved. The caller is
// expected to surface an operator-visible reason (via serve.go
// stderr) and exit non-zero — SR-4.2's never-wedge posture.
//
// The Cause carries the embedder's original error so a downstream
// errors.Is(err, core.BackendUnreachableError) or similar keeps
// working through the wrap.
type HaltError struct {
	Done  int
	Total int
	Cause error
}

func (e *HaltError) Error() string {
	return fmt.Sprintf(
		"upgrade halted at done=%d/%d: embed backend failure: %v",
		e.Done, e.Total, e.Cause)
}

func (e *HaltError) Unwrap() error { return e.Cause }

// ReEmbed drives the enumerator through TEI in D1-bounded batches
// and returns nil at EOF (all entries embedded and progress published).
// A TEI failure returns *HaltError; any other error (store write,
// progress publish) surfaces wrapped with context so the operator
// diagnostic includes the offending stage.
//
// # Trip through one batch
//
//  1. Enumerator.NextBatch(batchSize) — returns up to batchSize
//     entries. Empty slice is EOF.
//  2. Extract texts from the batch and hand to Embedder.Embed. Any
//     error at this step is a HaltError — durable Done is unchanged
//     because no vec0 write has been attempted.
//  3. Marshal into []store.UpgradeEmbedding and call
//     Writer.WriteUpgradeEmbeddings. On error the batch has NOT
//     committed (single-tx per D2); Done is unchanged.
//  4. done += len(batch); Progress.SetInProgress(done, Total). A
//     failure here means the vec0 rows landed but Done did not
//     advance — the resume path redoes this batch (idempotent) so
//     the counter catches up.
func ReEmbed(ctx context.Context, cfg ReEmbedConfig) error {
	if cfg.Enumerator == nil {
		return fmt.Errorf("upgrade.ReEmbed: nil Enumerator")
	}
	if cfg.Embedder == nil {
		return fmt.Errorf("upgrade.ReEmbed: nil Embedder")
	}
	if cfg.Writer == nil {
		return fmt.Errorf("upgrade.ReEmbed: nil Writer")
	}
	if cfg.Progress == nil {
		return fmt.Errorf("upgrade.ReEmbed: nil Progress")
	}
	if cfg.NewModelID == "" {
		return fmt.Errorf("upgrade.ReEmbed: empty NewModelID")
	}
	if cfg.InitialDone < 0 {
		return fmt.Errorf("upgrade.ReEmbed: negative InitialDone %d", cfg.InitialDone)
	}
	if cfg.Total < 0 {
		return fmt.Errorf("upgrade.ReEmbed: negative Total %d", cfg.Total)
	}
	if cfg.InitialDone > cfg.Total {
		return fmt.Errorf("upgrade.ReEmbed: InitialDone %d > Total %d", cfg.InitialDone, cfg.Total)
	}

	batchSize := cfg.BatchSize
	if batchSize <= 0 {
		batchSize = DefaultBatchSize
	}
	if batchSize > MaxBatchSize {
		batchSize = MaxBatchSize
	}

	done := cfg.InitialDone
	// Empty corpus / already-complete resume: nothing to do.
	if done >= cfg.Total {
		return nil
	}

	for {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("upgrade.ReEmbed: context: %w", err)
		}
		batch, err := cfg.Enumerator.NextBatch(ctx, batchSize)
		if err != nil {
			return fmt.Errorf("upgrade.ReEmbed: enumerate batch at done=%d: %w", done, err)
		}
		if len(batch) == 0 {
			return nil
		}

		texts := make([]string, len(batch))
		for i, b := range batch {
			texts[i] = b.Text
		}
		vectors, err := cfg.Embedder.Embed(ctx, texts)
		if err != nil {
			// TEI failure — halt with preserved Done. The caller
			// (Task 3's serve wiring) inspects HaltError, prints the
			// operator diagnostic, and exits non-zero.
			return &HaltError{Done: done, Total: cfg.Total, Cause: err}
		}
		if len(vectors) != len(batch) {
			return &HaltError{
				Done:  done,
				Total: cfg.Total,
				Cause: fmt.Errorf("embedder returned %d vectors for %d texts", len(vectors), len(batch)),
			}
		}

		entries := make([]store.UpgradeEmbedding, len(batch))
		for i, b := range batch {
			entries[i] = store.UpgradeEmbedding{
				Kind:   store.EmbeddingKind(b.Kind),
				ID:     b.ID,
				Source: b.Source,
				Scope:  b.Scope,
				Vector: vectors[i],
			}
		}
		if err := cfg.Writer.WriteUpgradeEmbeddings(ctx, cfg.NewModelID, entries); err != nil {
			// A store-side write error is NOT a HaltError — the
			// contract distinguishes "embed backend failed" (halt
			// non-zero exit) from "storage layer bug" (surfaces the
			// error verbatim). Both are terminal; the caller
			// diagnostic uses errors.As to distinguish.
			return fmt.Errorf("upgrade.ReEmbed: write batch at done=%d: %w", done, err)
		}
		done += len(batch)
		if done > cfg.Total {
			// Defensive: enumerator emitted more than expected. This
			// would be a Task-1 bug; surface it clearly rather than
			// letting the counter overshoot the SR-8 renderer.
			done = cfg.Total
		}
		if err := cfg.Progress.SetInProgress(done, cfg.Total); err != nil {
			return fmt.Errorf("upgrade.ReEmbed: publish progress at done=%d: %w", done, err)
		}
	}
}

// IsHalt reports whether err is (or wraps) a *HaltError. Convenience
// for the serve wiring's error-classification switch.
func IsHalt(err error) bool {
	var h *HaltError
	return errors.As(err, &h)
}
