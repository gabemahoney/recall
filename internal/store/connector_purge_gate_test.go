// Scope: transactional derived-write refusal, purge membership and queue
// behavior. Worker interleavings and lifecycle drains live in worker.
package store

import (
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/coretype"
)

func TestConnectorPurgeGate_WritesAndClaims(t *testing.T) {
	for _, state := range []string{"absent", "pending", "refused", "running", "done", "other_scope", "other_instance", "finished_member"} {
		t.Run(state, func(t *testing.T) {
			s := openSchemaStore(t)
			ctx := t.Context()
			chunkID, ids := setupChunkForSummaryTest(t, s)
			chunks, err := s.ChunksForItems(ctx, ids)
			if err != nil {
				t.Fatal(err)
			}
			ch := chunks[ids[0]]
			items, err := s.ListItemsChronological(ctx, ch.Source, ch.Scope)
			if err != nil || len(items) != 2 {
				t.Fatalf("items = %+v, %v", items, err)
			}
			vec := make([]float32, EmbeddingDim)
			vec[0] = 1
			itemVector := Embedding{ID: ids[0], Kind: EmbeddingKindItem, Source: ch.Source, Scope: ch.Scope,
				ModelID: modelIDChunkSummary, Text: items[0].Text, Vector: vec}
			if skipped, err := s.WriteEmbedding(ctx, itemVector); err != nil || skipped {
				t.Fatalf("seed item vector: skipped=%v, %v", skipped, err)
			}
			exec := func(stmt string, args ...any) {
				t.Helper()
				if _, err := s.DB().ExecContext(ctx, stmt, args...); err != nil {
					t.Fatal(err)
				}
			}
			// Only lifecycle records are inserted directly. Keeping the same
			// unfinished member in non-running states isolates the state check;
			// real lifecycle transitions and completion are covered in worker.
			instance, scope := ch.Source, ch.Scope
			if state == "other_scope" {
				scope += "-other"
			}
			if state == "other_instance" {
				instance += "-other"
			}
			for _, d := range []ConversationDescriptor{
				{Instance: ch.Source, NativeID: ch.Scope, Kind: "public_channel"},
				{Instance: instance, NativeID: scope, Kind: "public_channel"},
			} {
				if err := s.UpsertConversation(ctx, d); err != nil {
					t.Fatal(err)
				}
			}
			if state != "absent" {
				storedState := state
				if state == "refused" {
					storedState = "pending"
				}
				if state == "other_scope" || state == "other_instance" || state == "finished_member" {
					storedState = "running"
				}
				exec(`INSERT INTO connector_purges (instance, state) VALUES (?, ?)`, instance, storedState)
				if state == "refused" {
					exec(`UPDATE connector_purges SET refused_at = 1, refused_population_size = 1 WHERE instance = ?`, instance)
				}
				if state != "finished_member" {
					exec(`INSERT INTO connector_purge_conversations (instance, conversation_ref) VALUES (?, ?)`, instance, instance+":"+scope)
				}
			}
			blocked := state == "running"
			if got, err := s.ConversationPurgeRunning(ctx, ch.Source, ch.Scope); err != nil || got != blocked {
				t.Fatalf("membership = %v, %v; want %v", got, err, blocked)
			}
			// Snapshots catch partial writes, especially deletion of an old
			// vector before the transactional guard refuses its replacement.
			snapshot := func() map[string][][]any {
				t.Helper()
				out := map[string][][]any{}
				for _, q := range []string{
					`SELECT * FROM chunks ORDER BY id`,
					`SELECT row_key, source, scope, kind, model_id, embedding FROM embeddings ORDER BY row_key`,
					`SELECT rowid, kind, ref_id, text FROM search_fts ORDER BY rowid`,
					`SELECT * FROM pending_work ORDER BY id`,
				} {
					out[q] = csDumpRows(t, s.DB(), q)
				}
				return out
			}
			before := snapshot()
			written, skipped, err := s.WriteChunk(ctx, ChunkWrite{
				Source: ch.Source, Scope: ch.Scope, ConstituentItemIDs: ids,
				ConstituentTexts:    []string{items[0].Text, items[1].Text},
				ConstituentMetadata: []string{items[0].MetadataJSON, items[1].MetadataJSON},
				ChunkText:           ch.ChunkText, TSStart: ch.TSStart, TSEnd: ch.TSEnd,
				ModelID: modelIDChunkSummary, Vector: vec,
			})
			if skipped || (blocked && !errors.Is(err, ErrConversationPurging)) || (!blocked && err != nil) {
				t.Fatalf("chunk write: skipped=%v, %v; blocked=%v", skipped, err, blocked)
			}
			if !blocked {
				got, err := s.LookupChunkForSummary(ctx, written.ID)
				if err != nil || written.ID == chunkID || got.ID != written.ID || got.ChunkText != ch.ChunkText {
					t.Fatalf("allowed chunk was not persisted: %+v, %v", got, err)
				}
			}
			for _, e := range []Embedding{
				itemVector,
				{ID: chunkID, Kind: EmbeddingKindChunk, Source: ch.Source, Scope: ch.Scope,
					ModelID: modelIDChunkSummary, Text: ch.ChunkText, Vector: vec},
			} {
				// The canonical entry decides membership, not caller-supplied
				// partition fields. A replacement vector must preserve the old
				// bytes when refused.
				e.Vector = make([]float32, EmbeddingDim)
				e.Vector[1] = 1
				if blocked {
					e.Source, e.Scope = "unrelated-instance", "unrelated-scope"
				}
				skipped, err := s.WriteEmbedding(ctx, e)
				if skipped || (blocked && !errors.Is(err, ErrConversationPurging)) || (!blocked && err != nil) {
					t.Fatalf("%s vector: skipped=%v, %v; blocked=%v", e.Kind, skipped, err, blocked)
				}
				if !blocked && !slices.Equal(readVecEmbedding(t, s, embeddingRowKey(e.Kind, e.ID, e.ModelID)), e.Vector) {
					t.Fatalf("allowed %s vector replacement was not persisted", e.Kind)
				}
			}
			if blocked && !reflect.DeepEqual(before, snapshot()) {
				t.Fatal("refused writes changed chunks, vectors, FTS or summary work")
			}
			payload, err := json.Marshal(map[string]string{"source": items[0].Source, "external_id": items[0].ExternalID})
			if err != nil {
				t.Fatal(err)
			}
			for _, kind := range []coretype.PendingKind{coretype.PendingChunk, coretype.PendingEmbed, coretype.PendingEditPropagate} {
				if err := s.EnqueuePending(ctx, PendingWork{Kind: kind, PayloadJSON: string(payload), EnqueuedAt: items[0].Timestamp}); err != nil {
					t.Fatal(err)
				}
				row, found, err := s.ClaimPending(ctx, kind, nil)
				// Claims remain ordinary FIFO even for a running member.
				// Workers check it after the claim transaction has committed.
				if err != nil || !found || row.PayloadJSON != string(payload) || row.Kind != kind {
					t.Fatalf("%s FIFO claim = %+v, found=%v, %v", kind, row, found, err)
				}
				if err := s.CompletePending(ctx, row.ID); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestConnectorPurgeGate_MembershipPlan(t *testing.T) {
	db := openSchemaStore(t).DB()
	plan := topicPlan(t, db, conversationPurgeRunningSQL)
	var searched []string
	for _, line := range plan {
		if line == "SCAN CONSTANT ROW" { // scalar EXISTS, no table scan
			continue
		}
		if strings.HasPrefix(line, "SCAN ") || strings.Contains(line, "TEMP B-TREE") || strings.Contains(line, "AUTOMATIC") {
			t.Fatalf("unbounded/sorted purge membership plan: %v", plan)
		}
		if fields := strings.Fields(line); len(fields) >= 2 && fields[0] == "SEARCH" {
			if planIndexUse(line) == "" {
				t.Fatalf("non-indexed lookup: %v", plan)
			}
			searched = append(searched, fields[1])
		}
	}
	for _, alias := range []string{"p", "c", "u"} {
		if !slices.Contains(searched, alias) {
			t.Fatalf("missing indexed %s lookup: %v", alias, plan)
		}
	}
}

func TestConnectorPurgeGate_FIFOClaimPlan(t *testing.T) {
	db := openSchemaStore(t).DB()
	// The workers cap retry exclusions at 256. Even at that fixed cap,
	// selection must remain one indexed FIFO search, with no purge join.
	excluded := make([]int64, 256)
	for i := range excluded {
		excluded[i] = int64(i + 1)
	}
	for _, kind := range []coretype.PendingKind{coretype.PendingChunk, coretype.PendingEmbed} {
		for _, tc := range []struct {
			name string
			ids  []int64
		}{{"ready", nil}, {"retry_exclusions", excluded}} {
			t.Run(string(kind)+"/"+tc.name, func(t *testing.T) {
				stmt, _ := claimPendingSQL(kind, tc.ids)
				want := []string{"SEARCH pending_work USING INDEX pending_work_kind_ready (kind=? AND status=?)"}
				if got := topicPlan(t, db, stmt); !slices.Equal(got, want) {
					t.Fatalf("claim plan = %v; want the single FIFO search %v", got, want)
				}
			})
		}
	}
}
