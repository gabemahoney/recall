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
//   - Durable progress (done and the resume key, b.7qq) advances ONLY
//     after a batch's vec0 rows commit via store.WriteUpgradeEmbeddings,
//     and the key is the enumerator's ResumeKey: it covers exactly the
//     entries emitted so far, whose vectors have all committed by then
//     (an edit can delete one later; the pre-flip coverage check,
//     coverage.go, repairs that). A crash between the vec0 commit and
//     the SetInProgressAt call redoes at most one batch on resume — the
//     writes are idempotent per (kind, id, model_id) row_key (see
//     store/upgrade.go).
//   - The write skips an entry edited or deleted since the enumerator
//     read its text (b.kvg), so no vector of an old text, and none of a
//     deleted entry, is written. A skipped entry counts toward done and
//     the key like any other: the pass is done with it. The skip leaves
//     it as the edit or delete would have, had it landed just after the
//     write: a deleted entry needs no vector, and an edited item, with
//     no vector under the target, is re-embedded from its current text
//     by the coverage check.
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
// # Embedder gate (SR-10.5, SR-15.1)
//
// With ReEmbedConfig.EmbedGate set, every enumerated batch passes serve's
// embedder gate (internal/embedgate) as message work: a stretch opens
// once a non-empty batch is enumerated, the batch's one Embed call is
// admitted as one message batch of len(batch) inputs and completed when
// the call returns, before the write re-checks each entry's text
// (b.kvg), and the stretch closes after the batch's write, that
// re-check included, and its progress publish, or on halt, error or
// cancellation. Batches, order, durable progress, the skip rule and the
// halt rules are unchanged. A gate wait ended
// by cancellation surfaces as the loop's context error, never as a
// HaltError. Without a gate the loop runs exactly as before. The gate
// is not the flip pause gate (WaitForFlipPauseGate, flip.go). The
// pre-flip coverage check (coverage.go) passes it too, through the same
// admission (admitEmbedBatch): every upgrade embed call is gated work.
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
	"io"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/embedgate"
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
// consumes. Satisfied by *store.Store. It writes only the entries that
// still hold the text they were embedded from, and returns how many it
// skipped.
type UpgradeEmbeddingsWriter interface {
	WriteUpgradeEmbeddings(ctx context.Context, modelID string, entries []store.UpgradeEmbedding) (skipped int, err error)
}

// ProgressWriter is the durable-progress publisher. Satisfied by
// *availability.UpgradeStateSQLWriter. SetInProgressAt writes the
// target, the counters and the resume key in one statement (b.7qq), so
// the key is never saved apart from the progress it belongs to.
type ProgressWriter interface {
	SetInProgressAt(targetModelID string, done, total int, resume availability.UpgradeResumeKey) error
}

// ReEmbedConfig bundles the inputs to ReEmbed. Every field is
// required except BatchSize (defaults to DefaultBatchSize) and
// EmbedGate (nil means ungated).
type ReEmbedConfig struct {
	// Enumerator emits the corpus in stable order (items then chunks).
	// Constructed by the caller from EntryResult.MaxItemID /
	// MaxChunkID (Task 1) and already positioned — ResumeAfter the
	// saved resume key, or SeekTo(InitialDone) for a row without one —
	// so mid-loop resume math stays out of this file. Its ResumeKey is
	// saved with each batch's progress.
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

	// Progress publishes the durable Done counter and resume key after
	// each committed batch. Satisfied by the same availability writer
	// EnterUpgradeMode used.
	Progress ProgressWriter

	// NewModelID is the model the incoming Embedder serves. Threaded
	// through Writer so every vec0 row is tagged consistently and
	// the row_key encoding embeds the same identity the KNN filter
	// will eventually flip to. Also the target recorded with each
	// progress write.
	NewModelID string

	// InitialDone is the durable Done value at loop entry: the number
	// of entries in the pass already re-embedded, which the loop
	// counts on from. It is a progress count, not a position — the
	// caller has already positioned the enumerator — so the first
	// NextBatch call yields the resume entry.
	InitialDone int

	// Total is the durable Total that will be re-published as the
	// denominator on each SetInProgressAt call. Value is D8 (items +
	// chunks within the entry snapshot) captured by EnterUpgradeMode.
	Total int

	// BatchSize caps the per-Embed batch. Zero means DefaultBatchSize;
	// values > MaxBatchSize are silently clamped to MaxBatchSize to
	// preserve the D1 ceiling.
	BatchSize int

	// Log, when set, receives one operator line at the end of the pass
	// if it skipped entries edited or deleted while they were re-embedded.
	// Optional: nil writes nothing.
	Log io.Writer

	// EmbedGate is serve's embedder gate (SR-10.5), not the flip pause
	// gate. Optional: nil means ungated, and the loop runs exactly as
	// without it. With a gate, each enumerated batch is one embedding
	// stretch (embedgate.ProducerUpgradeReembed) and its Embed call is
	// one admitted message batch; see the file header.
	EmbedGate *embedgate.Gate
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
//  3. Marshal into []store.UpgradeEmbedding, each with the text it was
//     embedded from, and call Writer.WriteUpgradeEmbeddings, which
//     skips the entries edited or deleted since the text was read. On
//     error the batch has NOT committed (single-tx per D2); Done is
//     unchanged.
//  4. done += len(batch), skipped entries included; Progress.
//     SetInProgressAt(NewModelID, done, Total, Enumerator.ResumeKey()).
//     A failure here means the vec0 rows landed but neither Done nor
//     the key advanced — the resume path redoes this batch (idempotent)
//     so they catch up.
//
// With cfg.EmbedGate set, steps 2 to 4 run inside one embedding stretch
// (the write's re-check of each entry's text included) and step 2's
// Embed call first waits for the gate's admission (reembedBatch).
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

	batchSize := clampBatchSize(cfg.BatchSize)

	done := cfg.InitialDone
	// Empty corpus / already-complete resume: nothing to do.
	if done >= cfg.Total {
		return nil
	}

	skipped := 0
	for {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("upgrade.ReEmbed: context: %w", err)
		}
		batch, err := cfg.Enumerator.NextBatch(ctx, batchSize)
		if err != nil {
			return fmt.Errorf("upgrade.ReEmbed: enumerate batch at done=%d: %w", done, err)
		}
		if len(batch) == 0 {
			if skipped > 0 && cfg.Log != nil {
				fmt.Fprintf(cfg.Log, "recall serve: upgrade engine: re-embed skipped entries edited or deleted while they were re-embedded (count=%d)\n", skipped)
			}
			return nil
		}

		var batchSkipped int
		if done, batchSkipped, err = reembedBatch(ctx, cfg, batch, done); err != nil {
			return err
		}
		skipped += batchSkipped
	}
}

// reembedBatch runs steps 2 to 4 of ReEmbed's trip for one enumerated,
// non-empty batch and returns the new durable done and how many entries
// the write skipped as edited or deleted since their text was read
// (b.kvg).
//
// With cfg.EmbedGate set, the batch is one embedding stretch, opened
// here and closed on return, whatever the outcome: after the write
// (its re-check of each entry's text included) and the progress
// publish, or on halt, error or cancellation. The Embed call is
// admitted as one message batch of len(batch) inputs, completed as soon
// as the call returns, before the re-check and the write. A gate wait
// ended by cancellation (or a cancellation seen right after admission)
// returns the loop's context error and never reaches Embed, so it is
// never a HaltError. With a nil gate, the stretch and batch are nil
// no-ops and Embed is called as is.
func reembedBatch(ctx context.Context, cfg ReEmbedConfig, batch []CorpusEntry, done int) (int, int, error) {
	stretch := cfg.EmbedGate.StartStretch(embedgate.ProducerUpgradeReembed)
	defer stretch.End()

	emb, admitted, err := admitEmbedBatch(ctx, cfg.EmbedGate, cfg.Embedder, len(batch))
	if err != nil {
		// Only a cancelled context ends a gate wait: the loop's context
		// error, not a halt.
		return done, 0, fmt.Errorf("upgrade.ReEmbed: context: %w", err)
	}
	defer admitted.Done()

	skipped, err := embedAndWrite(ctx, emb, cfg.Writer, cfg.NewModelID, batch, done, cfg.Total)
	if err != nil {
		if IsHalt(err) {
			return done, 0, err
		}
		return done, 0, fmt.Errorf("upgrade.ReEmbed: %w", err)
	}
	done += len(batch)
	if done > cfg.Total {
		// Defensive: enumerator emitted more than expected. This
		// would be a Task-1 bug; surface it clearly rather than
		// letting the counter overshoot the SR-8 renderer.
		done = cfg.Total
	}
	if err := cfg.Progress.SetInProgressAt(cfg.NewModelID, done, cfg.Total, cfg.Enumerator.ResumeKey()); err != nil {
		return done, skipped, fmt.Errorf("upgrade.ReEmbed: publish progress at done=%d: %w", done, err)
	}
	return done, skipped, nil
}

// admitEmbedBatch admits one Embed call of inputs texts through serve's
// embedder gate as one message batch, and returns the embedder to call
// it on and the admitted batch. The embedder is emb wrapped so the
// batch completes as soon as Embed returns (doneOnReturnEmbedder); the
// caller also defers the batch's Done, which is then a no-op, so a path
// that never reaches Embed still completes it. The caller opens the
// stretch around this call and closes it after the write.
//
// The returned error is a cancellation only: a gate wait ended by ctx,
// or ctx found cancelled right after admission (the batch is completed
// before returning). It wraps ctx's error and is never a HaltError.
// With a nil gate it returns emb and a nil batch (Done is a no-op) at
// once.
func admitEmbedBatch(ctx context.Context, gate *embedgate.Gate, emb Embedder, inputs int) (Embedder, *embedgate.Batch, error) {
	if gate == nil {
		return emb, nil, nil
	}
	admitted, err := gate.AdmitMessage(ctx, inputs)
	if err != nil {
		return nil, nil, err
	}
	if err := ctx.Err(); err != nil {
		admitted.Done()
		return nil, nil, err
	}
	return doneOnReturnEmbedder{Embedder: emb, batch: admitted}, admitted, nil
}

// doneOnReturnEmbedder completes an admitted embedder-gate batch as soon
// as its Embed call returns, whatever the outcome, so the batch's flight
// ends before the store write rather than after it.
type doneOnReturnEmbedder struct {
	Embedder
	batch *embedgate.Batch
}

func (e doneOnReturnEmbedder) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	defer e.batch.Done()
	return e.Embedder.Embed(ctx, texts)
}

// clampBatchSize applies the D1 ceiling to a configured batch size:
// zero or less means DefaultBatchSize, more than MaxBatchSize is
// clamped to MaxBatchSize.
func clampBatchSize(n int) int {
	if n <= 0 {
		return DefaultBatchSize
	}
	return min(n, MaxBatchSize)
}

// embedAndWrite embeds batch under modelID and commits its vectors in
// one store transaction (steps 2 and 3 of ReEmbed's trip through a
// batch; the pre-flip coverage check uses the same steps), and returns
// how many entries the write skipped: those edited or deleted since
// their text was read, whose vectors would be of an old text or of an
// entry that no longer exists (b.kvg). done and total are the durable
// progress at the call, reported by a HaltError.
//
// An Embed failure, or a vector count that does not match, returns a
// *HaltError and writes nothing. A store write failure returns a plain
// error (not a halt): the batch rolled back.
func embedAndWrite(ctx context.Context, emb Embedder, w UpgradeEmbeddingsWriter, modelID string, batch []CorpusEntry, done, total int) (skipped int, err error) {
	texts := make([]string, len(batch))
	for i, b := range batch {
		texts[i] = b.Text
	}
	vectors, err := emb.Embed(ctx, texts)
	if err != nil {
		// TEI failure — halt with preserved Done. The caller
		// (Task 3's serve wiring) inspects HaltError, prints the
		// operator diagnostic, and exits non-zero.
		return 0, &HaltError{Done: done, Total: total, Cause: err}
	}
	if len(vectors) != len(batch) {
		return 0, &HaltError{
			Done:  done,
			Total: total,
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
			Text:   b.Text,
			Vector: vectors[i],
		}
	}
	skipped, err = w.WriteUpgradeEmbeddings(ctx, modelID, entries)
	if err != nil {
		// A store-side write error is NOT a HaltError — the
		// contract distinguishes "embed backend failed" (halt
		// non-zero exit) from "storage layer bug" (surfaces the
		// error verbatim). Both are terminal; the caller
		// diagnostic uses errors.As to distinguish.
		return 0, fmt.Errorf("write batch at done=%d: %w", done, err)
	}
	return skipped, nil
}

// IsHalt reports whether err is (or wraps) a *HaltError. Convenience
// for the serve wiring's error-classification switch.
func IsHalt(err error) bool {
	var h *HaltError
	return errors.As(err, &h)
}
