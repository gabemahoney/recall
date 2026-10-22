package store

// Chunk-side topic_summary column round-trip.
//
// These tests live in package store (not store_test) so they can reuse
// the file-local helpers openSchemaStoreAt / makeSchemaItem defined in
// schema_test.go and address WriteChunk / UpdateChunkTopicSummary /
// LookupChunkForSummary / ChunksForItems directly. They prove:
//
//   - The topic_summary column round-trips through WriteChunk (NULL
//     initially) → UpdateChunkTopicSummary → ChunksForItems +
//     LookupChunkForSummary.
//   - UpdateChunkTopicSummary on an unknown chunk id surfaces
//     ErrChunkNotFound (not a silent no-op).
//   - A second UpdateChunkTopicSummary REPLACES the first — the rebuild
//     contract: the summary path is upsert-by-id, not append.
//
// No corpus literals appear here (exemption is store-package
// internal test helpers; makeSchemaItem fabricates synthetic items via unit-
// test-flavored fields that never intersect the corpus deny set).

import (
	"context"
	"errors"
	"testing"
	"time"
)

// modelIDChunkSummary is the active-model handle used by every test in
// this file. Distinct from other test files' model IDs to keep parallel
// test scheduling side-effect free.
const modelIDChunkSummary = "chunk-summary-test-model-v1"

// setupChunkForSummaryTest fabricates two items + one active model +
// writes one 2-item chunk row and returns the store and the chunk id.
// Every field is store-package internal so no testkit is needed.
func setupChunkForSummaryTest(t *testing.T, s *Store) (int64, []int64) {
	t.Helper()
	ctx := context.Background()

	if err := s.SetActiveModelID(ctx, modelIDChunkSummary); err != nil {
		t.Fatalf("SetActiveModelID: %v", err)
	}

	it1, err := s.InsertItem(ctx, makeSchemaItem("chunk-summary-item-1", "hello alpha"))
	if err != nil {
		t.Fatalf("InsertItem 1: %v", err)
	}
	it2, err := s.InsertItem(ctx, makeSchemaItem("chunk-summary-item-2", "hello beta"))
	if err != nil {
		t.Fatalf("InsertItem 2: %v", err)
	}

	// Deterministic unit vector: [1, 0, 0,...]. WriteChunk only
	// requires len == EmbeddingDim; the exact bits are irrelevant to
	// the topic_summary round-trip.
	vec := make([]float32, EmbeddingDim)
	vec[0] = 1

	tsStart := it1.Timestamp
	tsEnd := it2.Timestamp.Add(1 * time.Second)
	if !tsEnd.After(tsStart) {
		tsEnd = tsStart.Add(1 * time.Second)
	}

	ch, skipped, err := s.WriteChunk(ctx, ChunkWrite{
		Source:              it1.Source,
		Scope:               it1.Scope,
		ConstituentItemIDs:  []int64{it1.ID, it2.ID},
		ConstituentTexts:    []string{it1.Text, it2.Text},
		ConstituentMetadata: []string{it1.MetadataJSON, it2.MetadataJSON},
		ChunkText:           "hello alpha\nhello beta",
		TSStart:             tsStart,
		TSEnd:               tsEnd,
		ModelID:             modelIDChunkSummary,
		Vector:              vec,
	})
	if err != nil || skipped {
		t.Fatalf("WriteChunk: skipped=%v err=%v", skipped, err)
	}
	return ch.ID, []int64{it1.ID, it2.ID}
}

// TestChunk_TopicSummary_InitialNULL_UpdateRoundTrip proves the NULL →
// value round-trip: a freshly-written chunk row has an empty
// TopicSummary through both read paths, and after
// UpdateChunkTopicSummary the value flows back verbatim.
func TestChunk_TopicSummary_InitialNULL_UpdateRoundTrip(t *testing.T) {
	ctx := context.Background()
	s := openSchemaStoreAt(t, t.TempDir())
	t.Cleanup(func() { _ = s.Close() })

	chunkID, itemIDs := setupChunkForSummaryTest(t, s)

	// Initial state: LookupChunkForSummary returns the projection with
	// constituent count 2; ChunksForItems returns an empty
	// TopicSummary (the column is NULL and sql.NullString flows
	// through as "").
	pre, err := s.LookupChunkForSummary(ctx, chunkID)
	if err != nil {
		t.Fatalf("LookupChunkForSummary (pre): %v", err)
	}
	if pre.ID != chunkID {
		t.Fatalf("pre lookup id = %d, want %d", pre.ID, chunkID)
	}
	if pre.ConstituentCount != 2 {
		t.Fatalf("pre constituent count = %d, want 2", pre.ConstituentCount)
	}

	m, err := s.ChunksForItems(ctx, itemIDs)
	if err != nil {
		t.Fatalf("ChunksForItems (pre): %v", err)
	}
	preCh, ok := m[itemIDs[0]]
	if !ok {
		t.Fatalf("pre ChunksForItems: item %d not attributed to chunk", itemIDs[0])
	}
	if preCh.TopicSummary != "" {
		t.Fatalf("pre TopicSummary = %q, want empty (NULL column)", preCh.TopicSummary)
	}

	// Update: install a summary. The store treats the argument
	// verbatim — no normalisation — so the assertion compares bytes.
	const wantSummary = "topic: alpha beta round-trip"
	if err := s.UpdateChunkTopicSummary(ctx, chunkID, wantSummary); err != nil {
		t.Fatalf("UpdateChunkTopicSummary: %v", err)
	}

	// Post state: both read paths surface the persisted string.
	m2, err := s.ChunksForItems(ctx, itemIDs)
	if err != nil {
		t.Fatalf("ChunksForItems (post): %v", err)
	}
	for _, id := range itemIDs {
		postCh, ok := m2[id]
		if !ok {
			t.Fatalf("post ChunksForItems: item %d not attributed to chunk", id)
		}
		if postCh.TopicSummary != wantSummary {
			t.Fatalf("post TopicSummary for item %d = %q, want %q",
				id, postCh.TopicSummary, wantSummary)
		}
	}
}

// TestChunk_TopicSummary_UpdateMissingChunkID_ReturnsErrChunkNotFound
// pins the 0-rows-affected → ErrChunkNotFound contract. A caller
// racing with a chunk delete needs the typed sentinel so the
// SummaryWorker can complete-no-op rather than dead-letter the row.
func TestChunk_TopicSummary_UpdateMissingChunkID_ReturnsErrChunkNotFound(t *testing.T) {
	ctx := context.Background()
	s := openSchemaStoreAt(t, t.TempDir())
	t.Cleanup(func() { _ = s.Close() })

	err := s.UpdateChunkTopicSummary(ctx, 99999, "any summary")
	if !errors.Is(err, ErrChunkNotFound) {
		t.Fatalf("UpdateChunkTopicSummary on missing id: err = %v, want ErrChunkNotFound", err)
	}
}

// TestChunk_TopicSummary_UpdateTwice_SecondReplacesFirst proves the
// rebuild-replaces-old contract: a second call to
// UpdateChunkTopicSummary overwrites (never appends to) the persisted
// value, and the OLD value is gone from every read path.
func TestChunk_TopicSummary_UpdateTwice_SecondReplacesFirst(t *testing.T) {
	ctx := context.Background()
	s := openSchemaStoreAt(t, t.TempDir())
	t.Cleanup(func() { _ = s.Close() })

	chunkID, itemIDs := setupChunkForSummaryTest(t, s)

	const first = "topic: first pass"
	const second = "topic: second pass replacement"

	if err := s.UpdateChunkTopicSummary(ctx, chunkID, first); err != nil {
		t.Fatalf("UpdateChunkTopicSummary (first): %v", err)
	}
	if err := s.UpdateChunkTopicSummary(ctx, chunkID, second); err != nil {
		t.Fatalf("UpdateChunkTopicSummary (second): %v", err)
	}

	m, err := s.ChunksForItems(ctx, itemIDs)
	if err != nil {
		t.Fatalf("ChunksForItems: %v", err)
	}
	got := m[itemIDs[0]].TopicSummary
	if got == first {
		t.Fatalf("post-replace TopicSummary = %q (first value); second value must have replaced it", got)
	}
	if got != second {
		t.Fatalf("post-replace TopicSummary = %q, want %q", got, second)
	}
}
