package upgrade

// Pre-flip coverage check (b.7qq).
//
// # Why
//
// The flip makes the target the active model and the deferred deletion
// then removes every vector under the old one. An entry of the pass
// that has no vector under the target at that point, and no queued
// work to write one after the flip, is left with no vector at all: it
// silently drops out of semantic and hybrid recall.
// The resume key (enumerator.go) keeps the re-embed pass itself from
// skipping entries, but the pass being done with every entry at or
// below the key does not mean each of them still has a target vector.
// This check is the safety net in front of the irreversible deletion.
// It re-embeds, under the target, every entry within the snapshot caps
// that still exists and has no target vector.
//
// It catches what the keyed pass cannot:
//
//   - A resume of a row saved before the resume key existed. Its
//     positional SeekTo skips entries when entries below the saved
//     position were deleted (or items created) between runs, and the
//     first key the resumed pass saves then sits above the skipped
//     entries.
//   - An entry whose target vector was deleted after it was
//     re-embedded. An edit propagated during the window deletes the
//     edited item's vectors under every model (store.PropagateEdit)
//     and the item keeps its ID, so it sits below the resume key with
//     no target vector. The edit's queued re-embed restores it only
//     after the flip, as the embed worker holds through the window
//     (b.i64); the check has it in place at the flip.
//
// Every target vector it lists is of its entry's current text: the
// upgrade write skips an entry edited or deleted since its text was
// read (b.kvg), and an edit deletes the item's vectors. So an item
// edited while the re-embed loop embedded it has no target vector here
// and is re-embedded, rather than keeping a vector of its old text that
// the check would take as covered.
//
// # Known gaps
//
// Both are closed after the flip by the embed and chunk workers
// (b.i64). They claim nothing while the upgrade_state row marks the
// upgrade in progress, the store refuses their vector writes in that
// window (store.ErrUpgradeInProgress), and from the flip on they write
// under the new active model.
//
//   - An item edited after the check lists the target's vectors and
//     before the flip commits loses its target vector after the check
//     has looked, so it has no vector at the flip. That includes an
//     item edited while the check itself re-embeds it. Edited after the
//     check read its text and before its batch's write, it is skipped
//     by the write (b.kvg) and counted in the check's skip line, so it
//     has no target vector, never one of its old text; edited after
//     that write, it loses the vector the check wrote, and nothing is
//     logged. In every case the edit's queued re-embed drains after the
//     flip and writes it under the target, and the chunks the edit
//     dissolved are re-chunked then too: the item is without a vector
//     only from the edit until that re-embed, as after any edit.
//   - Entries created after the caps were captured are outside the pass
//     and outside this check, as they are outside the re-embed loop. The
//     caps are taken once the upgrade gate is up (enter.go), so these
//     entries have no vector under the old model to lose, and the
//     workers write theirs after the flip, under the new model.
//
// # Cost
//
// One pass over the target's vector keys (store.EmbeddingIDsByModel),
// one keyset walk over the IDs of the pass's items and chunks, and only
// for the entries found missing a read of their text and the Embed
// calls. A complete pass reads no text into Go and makes no Embed call.
// The ID is the rowid, so the walk still visits each row's table page,
// but it never copies a text out, nor reads a text's overflow pages.
//
// # Crash safety
//
// The check writes vectors only, through the same idempotent
// WriteUpgradeEmbeddings batches as the re-embed loop, and no progress:
// a crash or halt during it leaves the durable row as the re-embed loop
// left it, and the next run's check finds whatever is still missing.
//
// # Embedder gate (SR-10.5)
//
// The check's Embed calls are background embeds, so with
// CoverageConfig.EmbedGate set they pass serve's embedder gate
// (internal/embedgate) as message work, exactly as the re-embed loop's
// do (reembed.go): each re-embedded batch is one stretch
// (embedgate.ProducerUpgradeReembed), opened once the batch is full (or
// is the final short batch) and closed after its write, that write's
// re-check of each entry's text (b.kvg) included, or on halt, error or
// cancellation, and its one Embed call is one admitted message batch of
// len(batch) inputs, completed when the call returns, before the
// re-check and the write. The
// ID walk and the text reads run outside any stretch. A gate wait ended
// by cancellation returns the check's context error, never a
// HaltError. Without a gate the check runs exactly as before.

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/gabemahoney/recall/internal/embedgate"
	"github.com/gabemahoney/recall/internal/store"
)

// CoverageStore is the store surface CoverMissing needs: the IDs of the
// items and chunks with a vector under the target, and the upgrade-side
// vector write path. Satisfied by *store.Store.
type CoverageStore interface {
	UpgradeEmbeddingsWriter
	EmbeddingIDsByModel(ctx context.Context, modelID string) (items, chunks []int64, err error)
}

// Compile-time assertion.
var _ CoverageStore = (*store.Store)(nil)

// CoverageConfig bundles the inputs to CoverMissing. Every field is
// required except BatchSize (defaults to DefaultBatchSize, clamped to
// MaxBatchSize), the snapshot caps (zero means the table was empty at
// entry) and EmbedGate (nil means ungated).
type CoverageConfig struct {
	// DB is the store handle the check reads the items' and chunks'
	// IDs, and the missing entries' text, through.
	DB *sql.DB

	// Store lists the target model's vector IDs and writes the
	// re-embedded entries' vectors.
	Store CoverageStore

	// Embedder is bound to the target model, as for ReEmbed.
	Embedder Embedder

	// NewModelID is the upgrade's target model.
	NewModelID string

	// MaxItemID / MaxChunkID are this run's snapshot caps
	// (EntryResult): the pass the check covers.
	MaxItemID  int64
	MaxChunkID int64

	// Done / Total are the durable progress, reported by a HaltError
	// only; the check never writes progress.
	Done  int
	Total int

	// BatchSize caps the per-Embed batch, as ReEmbedConfig.BatchSize.
	BatchSize int

	// Log, when set, receives one operator line at the end of the check
	// if it skipped entries edited or deleted while they were
	// re-embedded. Optional: nil writes nothing.
	Log io.Writer

	// EmbedGate is serve's embedder gate (SR-10.5), not the flip pause
	// gate. Optional: nil means ungated, and the check runs exactly as
	// without it. With a gate, each re-embedded batch is one embedding
	// stretch (embedgate.ProducerUpgradeReembed) and its Embed call is
	// one admitted message batch; see the file header.
	EmbedGate *embedgate.Gate
}

// coverageKind is one kind of entry in the pass, as the check walks it:
// the table its entries live in, the column holding the text they are
// embedded from (D3: a chunk's stored chunk_text, as the enumerator
// reads), the kind's snapshot cap, and the sorted IDs with a target
// vector.
type coverageKind struct {
	kind    EntryKind
	table   string
	textCol string
	maxID   int64
	have    []int64
}

// CoverMissing re-embeds, under cfg.NewModelID, every item and chunk
// within the snapshot caps that has no vector under it, and returns how
// many it re-embedded: the vectors it wrote. The engine runs it after
// the re-embed pass and before the flip, so every entry of the pass
// that still exists when the check walks it has a vector under the
// target (see the file comment for the gaps).
//
// It walks the pass's IDs in the enumerator's order (items, then
// chunks, each ascending) in keyset pages, reads the text of only the
// entries with no target vector, and re-embeds those in batches that
// may span the item / chunk boundary. An entry edited or deleted
// between that read and its batch's write is skipped by the write
// (b.kvg) and not counted.
//
// An Embed failure returns a *HaltError carrying cfg.Done / cfg.Total;
// any other failure returns a plain error. Batches committed before a
// failure stay committed (each is its own transaction, as in ReEmbed).
func CoverMissing(ctx context.Context, cfg CoverageConfig) (int, error) {
	if cfg.DB == nil {
		return 0, fmt.Errorf("upgrade.CoverMissing: nil DB")
	}
	if cfg.Store == nil {
		return 0, fmt.Errorf("upgrade.CoverMissing: nil Store")
	}
	if cfg.Embedder == nil {
		return 0, fmt.Errorf("upgrade.CoverMissing: nil Embedder")
	}
	if cfg.NewModelID == "" {
		return 0, fmt.Errorf("upgrade.CoverMissing: empty NewModelID")
	}
	batchSize := clampBatchSize(cfg.BatchSize)

	haveItems, haveChunks, err := cfg.Store.EmbeddingIDsByModel(ctx, cfg.NewModelID)
	if err != nil {
		return 0, fmt.Errorf("upgrade.CoverMissing: list vectors under %q: %w", cfg.NewModelID, err)
	}

	covered, skipped := 0, 0
	batch := make([]CorpusEntry, 0, batchSize)
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		batchSkipped, err := coverBatch(ctx, cfg, batch)
		if err != nil {
			return err
		}
		covered += len(batch) - batchSkipped
		skipped += batchSkipped
		batch = batch[:0]
		return nil
	}
	for _, k := range []coverageKind{
		{kind: EntryKindItem, table: "items", textCol: "text", maxID: cfg.MaxItemID, have: haveItems},
		{kind: EntryKindChunk, table: "chunks", textCol: "chunk_text", maxID: cfg.MaxChunkID, have: haveChunks},
	} {
		var cursor int64
		for {
			if err := ctx.Err(); err != nil {
				return covered, fmt.Errorf("upgrade.CoverMissing: context: %w", err)
			}
			ids, err := pageIDs(ctx, cfg.DB, k.table, cursor, k.maxID, DefaultPageSize)
			if err != nil {
				return covered, fmt.Errorf("upgrade.CoverMissing: %w", err)
			}
			if len(ids) == 0 {
				break
			}
			cursor = ids[len(ids)-1]
			missing := slices.DeleteFunc(ids, func(id int64) bool {
				_, found := slices.BinarySearch(k.have, id)
				return found
			})
			if len(missing) == 0 {
				continue
			}
			entries, err := loadCoverageEntries(ctx, cfg.DB, k, missing)
			if err != nil {
				return covered, fmt.Errorf("upgrade.CoverMissing: %w", err)
			}
			for _, ce := range entries {
				batch = append(batch, ce)
				if len(batch) == batchSize {
					if err := flush(); err != nil {
						return covered, err
					}
				}
			}
		}
	}
	if err := flush(); err != nil {
		return covered, err
	}
	if skipped > 0 && cfg.Log != nil {
		fmt.Fprintf(cfg.Log, "recall serve: upgrade engine: coverage check skipped entries edited or deleted while they were re-embedded (count=%d)\n", skipped)
	}
	return covered, nil
}

// coverBatch re-embeds and writes one non-empty batch of missing
// entries, and returns how many the write skipped as edited or deleted
// since their text was read (b.kvg). With cfg.EmbedGate set, the batch
// is one embedding stretch (embedgate.ProducerUpgradeReembed), opened
// here and closed on return, whatever the outcome: after the write,
// its re-check of each entry's text included, or on halt, error or
// cancellation. Its Embed call is admitted as one message batch of
// len(batch) inputs and completed as soon as the call returns, before
// the re-check and the write, as in the re-embed loop
// (admitEmbedBatch). A gate wait ended by cancellation returns the
// check's context error, never a HaltError.
func coverBatch(ctx context.Context, cfg CoverageConfig, batch []CorpusEntry) (int, error) {
	stretch := cfg.EmbedGate.StartStretch(embedgate.ProducerUpgradeReembed)
	defer stretch.End()

	emb, admitted, err := admitEmbedBatch(ctx, cfg.EmbedGate, cfg.Embedder, len(batch))
	if err != nil {
		return 0, fmt.Errorf("upgrade.CoverMissing: context: %w", err)
	}
	defer admitted.Done()

	skipped, err := embedAndWrite(ctx, emb, cfg.Store, cfg.NewModelID, batch, cfg.Done, cfg.Total)
	if err != nil {
		if IsHalt(err) {
			return 0, err
		}
		return 0, fmt.Errorf("upgrade.CoverMissing: %w", err)
	}
	return skipped, nil
}

// pageIDs returns, ascending, up to limit IDs from table above cursor
// and at or below maxID: one keyset page of the check's ID-only walk.
// table is one of the fixed names in CoverMissing, never input.
func pageIDs(ctx context.Context, db *sql.DB, table string, cursor, maxID int64, limit int) ([]int64, error) {
	rows, err := db.QueryContext(ctx,
		fmt.Sprintf("SELECT id FROM %s WHERE id > ? AND id <= ? ORDER BY id ASC LIMIT ?", table),
		cursor, maxID, limit)
	if err != nil {
		return nil, fmt.Errorf("%s id page: %w", table, err)
	}
	defer rows.Close()
	ids := make([]int64, 0, limit)
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("%s id scan: %w", table, err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%s id rows: %w", table, err)
	}
	return ids, nil
}

// loadCoverageEntries reads the entries of k with the given IDs (at
// most one ID page), ascending, with the text they are re-embedded
// from. An ID deleted since its page was read is simply absent.
func loadCoverageEntries(ctx context.Context, db *sql.DB, k coverageKind, ids []int64) ([]CorpusEntry, error) {
	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = id
	}
	rows, err := db.QueryContext(ctx,
		fmt.Sprintf("SELECT id, %s, source, scope FROM %s WHERE id IN (%s) ORDER BY id ASC",
			k.textCol, k.table, strings.TrimPrefix(strings.Repeat(",?", len(ids)), ",")),
		args...)
	if err != nil {
		return nil, fmt.Errorf("load missing %ss: %w", k.kind, err)
	}
	defer rows.Close()
	return scanCorpusEntries(rows, k.kind, len(ids))
}
