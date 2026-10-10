package testkit

// Store seeding and inspection helpers for the late-root re-key tests
// (SR-4.5): a chunk over stored items with chunk-kind vectors under two
// models (an upgrade window's coexistence, so "every model" is
// observable), an item-kind vector, and a per-item count of pending
// work. They write through the store's own APIs; no chunker runs.

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
)

// seedVector is a valid unit vector of the store's dimension.
func seedVector() []float32 {
	v := make([]float32, store.EmbeddingDim)
	v[0] = 1
	return v
}

// ensureActiveModel makes UpgradeFakeModelIDAlpha the active model
// when none is set, and returns the active model ID.
func ensureActiveModel(tb testing.TB, s *store.Store) string {
	tb.Helper()
	ctx := context.Background()
	id, ok, err := s.GetActiveModelID(ctx)
	if err != nil {
		tb.Fatalf("testkit: GetActiveModelID: %v", err)
	}
	if ok && id != "" {
		return id
	}
	if err := s.SetActiveModelID(ctx, UpgradeFakeModelIDAlpha); err != nil {
		tb.Fatalf("testkit: SetActiveModelID: %v", err)
	}
	return UpgradeFakeModelIDAlpha
}

// SeedChunk writes one chunk over items (two or more, one source and
// scope, in order, each stored with its Text and MetadataJSON) with its
// FTS row and a chunk-kind vector under the active model
// (UpgradeFakeModelIDAlpha when none is set), plus a second chunk-kind
// vector under another model, as an upgrade window leaves it. It
// returns the chunk. It writes under the (source, scope)'s current
// thread grouping generation: nothing changes between its read and its
// write.
func SeedChunk(tb testing.TB, s *store.Store, items ...coretype.Item) coretype.Chunk {
	tb.Helper()
	if len(items) < 2 {
		tb.Fatalf("testkit.SeedChunk: %d items, want two or more", len(items))
	}
	active := ensureActiveModel(tb, s)
	other := UpgradeFakeModelIDBeta
	if active == other {
		other = UpgradeFakeModelIDAlpha
	}
	ids := make([]int64, len(items))
	texts := make([]string, len(items))
	metadata := make([]string, len(items))
	for i, it := range items {
		ids[i], texts[i], metadata[i] = it.ID, it.Text, it.MetadataJSON
	}
	first := items[0]
	gen, err := s.ThreadGroupingGeneration(context.Background(), string(first.Source), first.Scope)
	if err != nil {
		tb.Fatalf("testkit.SeedChunk: %v", err)
	}
	ch, skipped, err := s.WriteChunk(context.Background(), store.ChunkWrite{
		Source:                   string(first.Source),
		Scope:                    first.Scope,
		ConstituentItemIDs:       ids,
		ConstituentTexts:         texts,
		ConstituentMetadata:      metadata,
		ThreadGroupingGeneration: gen,
		ChunkText:                strings.Join(texts, "\n"),
		TSStart:                  first.Timestamp,
		TSEnd:                    items[len(items)-1].Timestamp,
		ModelID:                  active,
		Vector:                   seedVector(),
	})
	if err != nil || skipped {
		tb.Fatalf("testkit.SeedChunk: WriteChunk: skipped=%v (an item is not stored with its given text and metadata) err=%v", skipped, err)
	}
	if skipped, err := s.WriteUpgradeEmbeddings(context.Background(), other, []store.UpgradeEmbedding{{
		Kind: store.EmbeddingKindChunk, ID: ch.ID, Source: string(first.Source), Scope: first.Scope,
		Text: ch.ChunkText, Vector: seedVector(),
	}}); err != nil || skipped != 0 {
		tb.Fatalf("testkit.SeedChunk: second-model chunk vector: skipped=%d err=%v", skipped, err)
	}
	return ch
}

// SeedItemEmbedding writes an item-kind vector for it under the active
// model (UpgradeFakeModelIDAlpha when none is set). it must be stored
// with its Text, which the store checks before writing.
func SeedItemEmbedding(tb testing.TB, s *store.Store, it coretype.Item) {
	tb.Helper()
	if skipped, err := s.WriteEmbedding(context.Background(), store.Embedding{
		ID: it.ID, Kind: store.EmbeddingKindItem, Source: string(it.Source), Scope: it.Scope,
		ModelID: ensureActiveModel(tb, s), Text: it.Text, Vector: seedVector(),
	}); err != nil || skipped {
		tb.Fatalf("testkit.SeedItemEmbedding: skipped=%v (the item is not stored with its given text) err=%v", skipped, err)
	}
}

// PendingRowsFor counts the pending-work rows of kind, in any status,
// whose payload names (source, externalID).
func PendingRowsFor(tb testing.TB, s *store.Store, kind coretype.PendingKind, source, externalID string) int {
	tb.Helper()
	return len(pendingWorkStatusesFor(tb, "testkit.PendingRowsFor", s, kind, source, externalID))
}

// pendingWorkStatusesFor is the one walk of the pending-work rows of kind
// behind PendingRowsFor and PendingWorkStatuses: the status of every row
// whose payload names (source, externalID), in enqueue order. caller
// prefixes a failure.
func pendingWorkStatusesFor(tb testing.TB, caller string, s *store.Store, kind coretype.PendingKind, source, externalID string) []string {
	tb.Helper()
	rows, err := s.DB().QueryContext(context.Background(),
		`SELECT payload_json, status FROM pending_work WHERE kind = ? ORDER BY id`, string(kind))
	if err != nil {
		tb.Fatalf("%s: %v", caller, err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var raw, status string
		if err := rows.Scan(&raw, &status); err != nil {
			tb.Fatalf("%s: scan: %v", caller, err)
		}
		var p struct {
			Source     string `json:"source"`
			ExternalID string `json:"external_id"`
		}
		if json.Unmarshal([]byte(raw), &p) == nil && p.Source == source && p.ExternalID == externalID {
			out = append(out, status)
		}
	}
	if err := rows.Err(); err != nil {
		tb.Fatalf("%s: rows: %v", caller, err)
	}
	return out
}
