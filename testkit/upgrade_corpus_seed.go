package testkit

// E15 upgrade-test corpus seed helper (t3.o7w.zn.r4 acceptance).
//
// # Purpose
//
// The E15 acceptance suite drives an A→B model swap end-to-end
// against a resident `recall serve` subprocess. To exercise the
// upgrade engine's re-embed / flip / delete lifecycle the DB must
// arrive at StartServe already carrying a corpus tagged with a
// specific "old" model ID (call it model A): items in items, chunks
// in chunks, and matching embedding rows in vec0 stamped with A.
//
// The canonical ingest pipeline (testkit.Load + Drain) would work but
// couples the seed to a fixed embedder identity (fake.ModelID) and
// requires round-tripping through the full pending-work drain. This
// helper skips that machinery: it opens the store directly, inserts N
// items with distinguishable text, wires an in-process
// UpgradeFakeEmbedder to compute vectors in the requested seed's
// vector space, and writes the item embeddings + one chunk (the min-
// two-items rule) alongside them — all in the timeout budget of a
// resident-process acceptance startup.
//
// # Discipline
//
//   - Uses only exported store surfaces (InsertItem, WriteChunk,
//     WriteEmbedding, SetActiveModelID) so a schema tweak lands in one
//     place — the store — and this helper follows.
//   - Computes vectors via the UpgradeFakeEmbedder wrapper so the
//     "which vector space produced this row" question has ONE
//     testkit-level answer (Alpha basis vs Beta basis). The subprocess
//     side pairs this with RECALL_FAKE_BASIS_SEED to reproduce the
//     same space.
//   - Fatals via tb on any I/O error — a broken seed is a wiring bug,
//     not a runtime signal.

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/store"
)

// UpgradeCorpusItem is one seeded item. Text is what the fake basis
// projects onto its concept axes; ExternalID is the (source,
// external_id) tuple's variable half — Source is a package constant
// so tests share one identifier for the seeded rows.
type UpgradeCorpusItem struct {
	ExternalID string
	Scope      string
	Text       string
}

// UpgradeCorpusResult reports what the seed installed. Used by the
// caller to formulate assertions ("every ID landed in vec0" etc.)
// without re-reading the DB.
type UpgradeCorpusResult struct {
	// ItemIDs is the assigned rowid of every seeded item, in the
	// order the caller supplied them.
	ItemIDs []int64

	// ChunkID is the assigned rowid of the single aggregate chunk
	// (zero when Count < 2 — the WriteChunk minimum is two
	// constituents; a shorter corpus is a caller bug and the helper
	// fatals rather than silently skipping the chunk).
	ChunkID int64

	// EmbeddingCount is the number of vec0 rows written under
	// modelID: one per item plus one per chunk (so len(ItemIDs)+1
	// when ChunkID>0).
	EmbeddingCount int
}

// UpgradeCorpusSource is the source tag every seeded row carries.
// Distinct from real ingest sources so the acceptance test's rows
// can never be confused with slackfake fixture rows.
const UpgradeCorpusSource = "upgrade-corpus-seed"

// SeedUpgradeCorpus writes items, one chunk (composed of every item),
// and one embedding per row tagged modelID into the store at
// stateDir. Vectors are computed via an UpgradeFakeEmbedder built
// with modelID (paired seed) and the supplied concept table. The
// helper leaves the DB's active_model_id equal to modelID — a
// subsequent WithConfigModel + StartServe restart with a different
// model triggers the KindUpgrade routing at startup.
//
// # Timing
//
// One InsertItem, one WriteEmbedding, and one WriteChunk per row are
// enough to install the corpus; the whole helper runs synchronously
// in << 1s for corpora up to ~50 items.
//
// # Idempotence
//
// The helper is NOT idempotent — a repeat call against the same
// stateDir would fail on the FTS row's UNIQUE constraint. Callers
// pin one call per test and rely on t.TempDir semantics for cleanup.
func SeedUpgradeCorpus(
	tb testing.TB,
	stateDir string,
	ct *fake.ConceptTable,
	modelID string,
	items []UpgradeCorpusItem,
) UpgradeCorpusResult {
	tb.Helper()
	if stateDir == "" {
		tb.Fatalf("testkit.SeedUpgradeCorpus: empty stateDir")
	}
	if ct == nil {
		tb.Fatalf("testkit.SeedUpgradeCorpus: nil concept table")
	}
	if modelID == "" {
		tb.Fatalf("testkit.SeedUpgradeCorpus: empty modelID")
	}
	if len(items) < 2 {
		tb.Fatalf("testkit.SeedUpgradeCorpus: need >=2 items to satisfy WriteChunk's min-two-items rule (got %d)", len(items))
	}

	// Build the in-process fake at the requested identity/seed so
	// every vector we install matches the space the subprocess will
	// see when it re-embeds under this model ID + the paired seed
	// env override.
	emb, err := NewUpgradeFakeEmbedder(modelID, ct)
	if err != nil {
		tb.Fatalf("testkit.SeedUpgradeCorpus: build fake for %q: %v", modelID, err)
	}

	s, err := store.Open(stateDir)
	if err != nil {
		tb.Fatalf("testkit.SeedUpgradeCorpus: open store: %v", err)
	}
	defer func() { _ = s.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Pin the DB's active model ID to modelID so the subsequent
	// WriteEmbedding / WriteChunk calls pass the SR-1.4 guardrail. If
	// the caller already set it via WithActiveModelInDB the write is
	// idempotent.
	if err := s.SetActiveModelID(ctx, modelID); err != nil {
		tb.Fatalf("testkit.SeedUpgradeCorpus: SetActiveModelID: %v", err)
	}

	// Compute vectors up-front so a fake-side error surfaces before
	// any store row is written.
	texts := make([]string, len(items))
	for i, it := range items {
		texts[i] = it.Text
	}
	vectors, err := emb.Embed(ctx, texts)
	if err != nil {
		tb.Fatalf("testkit.SeedUpgradeCorpus: embed %d texts: %v", len(texts), err)
	}
	if len(vectors) != len(items) {
		tb.Fatalf("testkit.SeedUpgradeCorpus: fake returned %d vectors for %d texts", len(vectors), len(items))
	}

	// Fixed timestamp base — deterministic across runs, distinct from
	// the other fixtures' timestamps so a stray cross-suite lookup
	// surfaces obviously.
	tsBase := time.Unix(1_800_000_000, 0).UTC()

	res := UpgradeCorpusResult{
		ItemIDs: make([]int64, 0, len(items)),
	}
	scope := items[0].Scope
	metadata := make([]string, 0, len(items))

	for i, corpItem := range items {
		if corpItem.ExternalID == "" {
			tb.Fatalf("testkit.SeedUpgradeCorpus: item %d has empty ExternalID", i)
		}
		if corpItem.Text == "" {
			tb.Fatalf("testkit.SeedUpgradeCorpus: item %d has empty Text", i)
		}
		if corpItem.Scope != scope {
			tb.Fatalf("testkit.SeedUpgradeCorpus: item %d scope %q ≠ item 0 scope %q "+
				"(WriteChunk requires one-scope constituents)", i, corpItem.Scope, scope)
		}
		metadataJSON, mErr := json.Marshal(map[string]string{"seed_index": fmt.Sprintf("%d", i)})
		if mErr != nil {
			tb.Fatalf("testkit.SeedUpgradeCorpus: marshal metadata: %v", mErr)
		}
		inserted, iErr := s.InsertItem(ctx, coretype.Item{
			Source:       UpgradeCorpusSource,
			ExternalID:   corpItem.ExternalID,
			Scope:        corpItem.Scope,
			Timestamp:    tsBase.Add(time.Duration(i) * time.Second),
			Author:       "upgrade-seed",
			Text:         corpItem.Text,
			MetadataJSON: string(metadataJSON),
		})
		if iErr != nil {
			tb.Fatalf("testkit.SeedUpgradeCorpus: InsertItem[%d] %q: %v", i, corpItem.ExternalID, iErr)
		}
		res.ItemIDs = append(res.ItemIDs, inserted.ID)
		metadata = append(metadata, string(metadataJSON))

		if skipped, wErr := s.WriteEmbedding(ctx, store.Embedding{
			ID:      inserted.ID,
			Kind:    store.EmbeddingKindItem,
			Source:  UpgradeCorpusSource,
			Scope:   corpItem.Scope,
			ModelID: modelID,
			Text:    corpItem.Text,
			Vector:  vectors[i],
		}); wErr != nil || skipped {
			tb.Fatalf("testkit.SeedUpgradeCorpus: WriteEmbedding item[%d] id=%d: skipped=%v err=%v",
				i, inserted.ID, skipped, wErr)
		}
		res.EmbeddingCount++
	}

	// Build one chunk aggregating every seeded item. Chunk text is
	// the constituent texts joined with newline — mirrors what the
	// tier-1 chunker produces so re-embedding under the new model is
	// on the same shape a production chunk would have.
	joined := texts[0]
	for _, t := range texts[1:] {
		joined += "\n" + t
	}
	chunkVector, err := emb.EmbedOne(ctx, joined)
	if err != nil {
		tb.Fatalf("testkit.SeedUpgradeCorpus: embed chunk text: %v", err)
	}
	gen, err := s.ThreadGroupingGeneration(ctx, UpgradeCorpusSource, scope)
	if err != nil {
		tb.Fatalf("testkit.SeedUpgradeCorpus: %v", err)
	}
	chunk, skipped, err := s.WriteChunk(ctx, store.ChunkWrite{
		Source:                   UpgradeCorpusSource,
		Scope:                    scope,
		ConstituentItemIDs:       res.ItemIDs,
		ConstituentTexts:         texts,
		ConstituentMetadata:      metadata,
		ThreadGroupingGeneration: gen,
		ChunkText:                joined,
		TSStart:                  tsBase,
		TSEnd:                    tsBase.Add(time.Duration(len(items)-1) * time.Second),
		ModelID:                  modelID,
		Vector:                   chunkVector,
	})
	if err != nil || skipped {
		tb.Fatalf("testkit.SeedUpgradeCorpus: WriteChunk: skipped=%v err=%v", skipped, err)
	}
	res.ChunkID = chunk.ID
	res.EmbeddingCount++

	return res
}

// DefaultUpgradeCorpusItems returns a small, deterministic set of
// seeded items exercising three concept clusters (deploy / release,
// bug / regression, docs / guide) so distinguishable-space rankings
// have observable stability. Callers wanting a specific shape supply
// their own []UpgradeCorpusItem to SeedUpgradeCorpus.
//
// Kept as a helper (not a constant) because tests occasionally want
// to filter or extend the slice; a returned slice can be modified
// without touching a shared literal.
func DefaultUpgradeCorpusItems() []UpgradeCorpusItem {
	const scope = "upgrade-seed-scope"
	return []UpgradeCorpusItem{
		{ExternalID: "ucs-01", Scope: scope, Text: "we shipped the release yesterday and deploy went smooth"},
		{ExternalID: "ucs-02", Scope: scope, Text: "a nasty regression surfaced in the payment flow — bug report attached"},
		{ExternalID: "ucs-03", Scope: scope, Text: "onboarding docs and the developer guide need a refresh"},
		{ExternalID: "ucs-04", Scope: scope, Text: "rolled back the release when the bug was confirmed in production"},
	}
}
