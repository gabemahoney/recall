package store

// Store-level coverage for ConstituentFilter (chunks.go): the
// chunk admission pre-filter that ListChunkIDs and LexicalSearchChunks
// evaluate in SQL through constituentExists. Which chunks and
// constituents a query admits is pinned end to end through core.Query in
// internal/core/chunk_filter_admission_test.go. This file covers what
// those tests cannot see:
//
//   - The query plan of constituentExists. Its result is the same under
//     any join order, but if SQLite drives the join from items (the
//     ItemIDs list, or an items_by_scope_time range) rather than from the
//     chunk's own constituents, every candidate chunk re-walks a whole
//     item population: chunks x population, seconds at a few thousand
//     chunks. A wall-clock assertion would be flaky, so the plan shape is
//     pinned instead.
//   - An ItemIDs population far beyond SQLite's bind-variable limit, which
//     must still return the right chunks (it binds as one JSON array).
//     Correctness only; no timing.
//
// Helpers come from schema_test.go (openSchemaStore, makeSchemaItem), which
// fabricate synthetic items outside the testkit corpus.

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"
)

// modelIDCF is the active model for this file's chunk writes.
const modelIDCF = "constituent-filter-test-model-v1"

// planTouches reports whether an EXPLAIN QUERY PLAN detail line is verb
// ("SCAN" or "SEARCH") over the table alias.
func planTouches(line, verb, alias string) bool {
	head := verb + " " + alias
	return line == head || strings.HasPrefix(line, head+" ")
}

// TestConstituentExists_PlanDrivesJoinFromConstituents pins the join
// order constituentExists relies on for its cost, for every predicate
// shape the chunk legs produce: the chunk's constituents (json_each,
// alias je) are the outer loop, and each one is a single items
// primary-key lookup (alias i). No items index range or ItemIDs list may
// drive the join, and items is never scanned.
func TestConstituentExists_PlanDrivesJoinFromConstituents(t *testing.T) {
	s := openSchemaStore(t)
	ctx := context.Background()

	window := ListFilter{
		Source: "unit-test",
		Scope:  "chan-a",
		After:  time.Unix(1_700_000_000, 0),
		Before: time.Unix(1_700_003_600, 0),
	}
	ids := []int64{1, 2, 3}
	cases := []struct {
		name string
		cf   ConstituentFilter
	}{
		{"author", ConstituentFilter{Items: ListFilter{Author: "alice"}}},
		{"item IDs", ConstituentFilter{ItemIDs: ids}},
		{"author and item IDs", ConstituentFilter{Items: ListFilter{Author: "alice"}, ItemIDs: ids}},
		{"source, scope and time window", ConstituentFilter{Items: window}},
		{"source, scope, time window and item IDs", ConstituentFilter{Items: window, ItemIDs: ids}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			exists, args := constituentExists("chunks.constituent_item_ids", tc.cf)
			rows, err := s.db.QueryContext(ctx, "EXPLAIN QUERY PLAN SELECT id FROM chunks WHERE "+exists, args...)
			if err != nil {
				t.Fatalf("EXPLAIN QUERY PLAN: %v", err)
			}
			defer rows.Close()
			var plan []string
			for rows.Next() {
				var id, parent, notUsed int
				var detail string
				if err := rows.Scan(&id, &parent, &notUsed, &detail); err != nil {
					t.Fatalf("scan plan row: %v", err)
				}
				plan = append(plan, detail)
			}
			if err := rows.Err(); err != nil {
				t.Fatalf("plan rows: %v", err)
			}

			scanJE, searchI, searches := -1, -1, 0
			for i, line := range plan {
				switch {
				case planTouches(line, "SCAN", "je") && scanJE < 0:
					scanJE = i
				case planTouches(line, "SEARCH", "i"):
					searches++
					searchI = i
				case planTouches(line, "SCAN", "i"):
					t.Errorf("plan scans items (%q); want one primary-key lookup per constituent", line)
				}
			}
			if scanJE < 0 || searches != 1 || !strings.Contains(plan[searchI], "USING INTEGER PRIMARY KEY") || scanJE > searchI {
				t.Fatalf("plan = %q, want \"SCAN je ...\" followed by exactly one \"SEARCH i USING INTEGER PRIMARY KEY ...\" (the constituents drive the join)",
					plan)
			}
		})
	}
}

// writeChunkCF inserts two items and writes them as one chunk, returning
// the chunk ID and the constituent item IDs. Every item text carries the
// token "constituent".
func writeChunkCF(t *testing.T, s *Store, prefix string) (int64, []int64) {
	t.Helper()
	ctx := context.Background()
	var (
		ids      []int64
		texts    []string
		metadata []string
	)
	for _, suffix := range []string{"-1", "-2"} {
		text := "constituent " + prefix + suffix
		it, err := s.InsertItem(ctx, makeSchemaItem(prefix+suffix, text))
		if err != nil {
			t.Fatalf("InsertItem %s%s: %v", prefix, suffix, err)
		}
		ids = append(ids, it.ID)
		texts = append(texts, text)
		metadata = append(metadata, it.MetadataJSON)
	}
	start := time.Unix(1_700_000_000, 0).UTC()
	vec := make([]float32, EmbeddingDim)
	vec[0] = 1
	ch, skipped, err := s.WriteChunk(ctx, ChunkWrite{
		Source:              "unit-test",
		Scope:               "chan-a",
		ConstituentItemIDs:  ids,
		ConstituentTexts:    texts,
		ConstituentMetadata: metadata,
		ChunkText:           "constituent " + prefix,
		TSStart:             start,
		TSEnd:               start.Add(time.Second),
		ModelID:             modelIDCF,
		Vector:              vec,
	})
	if err != nil || skipped {
		t.Fatalf("WriteChunk %s: skipped=%v err=%v", prefix, skipped, err)
	}
	return ch.ID, ids
}

// TestConstituentFilter_ItemIDsBeyondBindVariableLimit passes an ItemIDs
// set of 40,001 IDs (past SQLite's default limit of 32,766 bind
// variables) holding one constituent of the kept chunk and no constituent
// of the dropped one. Both primitives must return exactly the kept chunk.
func TestConstituentFilter_ItemIDsBeyondBindVariableLimit(t *testing.T) {
	s := openSchemaStore(t)
	ctx := context.Background()
	if err := s.SetActiveModelID(ctx, modelIDCF); err != nil {
		t.Fatalf("SetActiveModelID: %v", err)
	}
	kept, keptItems := writeChunkCF(t, s, "cf-kept")
	dropped, _ := writeChunkCF(t, s, "cf-dropped")

	ids := make([]int64, 0, 40_001)
	for id := int64(1_000_000); len(ids) < 40_000; id++ {
		ids = append(ids, id)
	}
	ids = append(ids, keptItems[1])
	cf := &ConstituentFilter{ItemIDs: ids}
	want := []int64{kept}

	// Premise: unrestricted, both chunks are candidates.
	all, err := s.ListChunkIDs(ctx, ListFilter{}, nil)
	if err != nil {
		t.Fatalf("ListChunkIDs unrestricted: %v", err)
	}
	if !slices.Equal(all, []int64{kept, dropped}) {
		t.Fatalf("ListChunkIDs unrestricted = %v, want [%d %d]", all, kept, dropped)
	}

	got, err := s.ListChunkIDs(ctx, ListFilter{}, cf)
	if err != nil {
		t.Fatalf("ListChunkIDs: %v", err)
	}
	if !slices.Equal(got, want) {
		t.Errorf("ListChunkIDs = %v, want %v", got, want)
	}

	hits, err := s.LexicalSearchChunks(ctx, "constituent", ListFilter{}, cf, 0, true)
	if err != nil {
		t.Fatalf("LexicalSearchChunks: %v", err)
	}
	var hitIDs []int64
	for _, h := range hits {
		hitIDs = append(hitIDs, h.ChunkID)
	}
	if !slices.Equal(hitIDs, want) {
		t.Errorf("LexicalSearchChunks chunk IDs = %v, want %v", hitIDs, want)
	}
}
