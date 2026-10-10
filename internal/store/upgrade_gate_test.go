package store_test

// The upgrade gate on the store's ordinary vector writes (b.i64).
// WriteEmbedding and WriteChunk read the upgrade_state row in their own
// transaction and, while it marks a model upgrade in progress, refuse
// with ErrUpgradeInProgress and write nothing: no vector, and for a
// chunk no chunks row, no FTS row and no summary job. Until the flip the
// active model is the old one, and the flip deletes every vector under
// it, so a vector written in the window would be lost; a chunk created
// then also lies past the re-embed's snapshot. With no upgrade row (no
// table, or the row cleared by a flip or a cancel) both write as before.
// The upgrade engine's own write path, WriteUpgradeEmbeddings, is not
// gated.
//
// Out of scope: the gate's read for every row state and read failure
// (TestUpgradeInProgressTx_ReadsTheGate in internal/availability), the
// workers' hold through the window (internal/worker), and the model-ID
// refusals (vec_test.go).

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

const (
	gateOldModel = "store-gate-model-old" // the active model
	gateNewModel = "store-gate-model-new" // the upgrade's target
	gateSource   = "store-gate-src"
	gateScope    = "store-gate-scope"
)

// gateWrites is what a case's writes left in the store.
type gateWrites struct {
	oldVectors, newVectors, chunks, chunkFTS, summaryJobs int
}

// TestVectorWrites_UpgradeGate writes, in each upgrade state, one item
// vector (WriteEmbedding) and one chunk (WriteChunk) under the active
// model, and one item vector under the upgrade's target through
// WriteUpgradeEmbeddings. While an upgrade is in progress, on the
// current upgrade_state table and on one created before it recorded the
// target (an upgrade in flight across that version), the two ordinary
// writes are refused and leave nothing behind; the upgrade write lands
// in every state.
func TestVectorWrites_UpgradeGate(t *testing.T) {
	for _, tc := range []struct {
		name    string
		state   func(*testing.T, *sql.DB) // nil = no upgrade_state table
		refused bool
	}{
		{"no upgrade_state table", nil, false},
		{"upgrade in progress", func(t *testing.T, db *sql.DB) {
			testkit.SeedUpgradeStateFor(t, db, gateNewModel, 0, 2)
		}, true},
		{"upgrade in progress, pre-b.uei table", func(t *testing.T, db *sql.DB) {
			testkit.SeedLegacyUpgradeState(t, db, 0, 2)
		}, true},
		{"upgrade ended, row cleared", func(t *testing.T, db *sql.DB) {
			testkit.SeedUpgradeStateFor(t, db, gateNewModel, 0, 2)
			testkit.ClearUpgradeState(t, db)
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			s, err := store.Open(t.TempDir())
			if err != nil {
				t.Fatalf("store.Open: %v", err)
			}
			t.Cleanup(func() { _ = s.Close() })
			if err := s.SetActiveModelID(ctx, gateOldModel); err != nil {
				t.Fatalf("SetActiveModelID: %v", err)
			}
			a, b := gateItem(t, s, "gate-a"), gateItem(t, s, "gate-b")
			if tc.state != nil {
				tc.state(t, s.DB())
			}

			embSkipped, embErr := s.WriteEmbedding(ctx, store.Embedding{
				ID: a.ID, Kind: store.EmbeddingKindItem, Source: gateSource, Scope: gateScope,
				ModelID: gateOldModel, Text: a.Text, Vector: gateVector(),
			})
			_, chunkSkipped, chunkErr := s.WriteChunk(ctx, store.ChunkWrite{
				Source: gateSource, Scope: gateScope,
				ConstituentItemIDs:  []int64{a.ID, b.ID},
				ConstituentTexts:    []string{a.Text, b.Text},
				ConstituentMetadata: []string{a.MetadataJSON, b.MetadataJSON},
				ChunkText:           a.Text + "\n" + b.Text,
				TSStart:             a.Timestamp, TSEnd: b.Timestamp,
				ModelID: gateOldModel, Vector: gateVector(),
			})
			upgradeSkipped, upgradeErr := s.WriteUpgradeEmbeddings(ctx, gateNewModel, []store.UpgradeEmbedding{{
				ID: b.ID, Kind: store.EmbeddingKindItem, Source: gateSource, Scope: gateScope, Text: b.Text, Vector: gateVector(),
			}})

			var wantErr error
			want := gateWrites{oldVectors: 2, newVectors: 1, chunks: 1, chunkFTS: 1, summaryJobs: 1}
			if tc.refused {
				wantErr = store.ErrUpgradeInProgress
				want = gateWrites{newVectors: 1}
			}
			if !errors.Is(embErr, wantErr) || embSkipped {
				t.Errorf("WriteEmbedding = (skipped %v, %v); want (false, %v)", embSkipped, embErr, wantErr)
			}
			if !errors.Is(chunkErr, wantErr) || chunkSkipped {
				t.Errorf("WriteChunk = (skipped %v, %v); want (false, %v)", chunkSkipped, chunkErr, wantErr)
			}
			if upgradeErr != nil || upgradeSkipped != 0 {
				t.Errorf("WriteUpgradeEmbeddings = (skipped %d, %v); want (0, nil) (the upgrade's own writes are not gated)", upgradeSkipped, upgradeErr)
			}
			if got := readGateWrites(t, s); got != want {
				t.Errorf("store holds %+v; want %+v", got, want)
			}
		})
	}
}

// gateItem inserts one item in the test's conversation.
func gateItem(t *testing.T, s *store.Store, extID string) coretype.Item {
	t.Helper()
	it, err := s.InsertItem(context.Background(), coretype.Item{
		Source: gateSource, ExternalID: extID, Scope: gateScope,
		Timestamp: time.Unix(1_700_000_000, 0).UTC(),
		Text:      "gate " + extID,
	})
	if err != nil {
		t.Fatalf("InsertItem(%q): %v", extID, err)
	}
	return it
}

// gateVector is a valid vector; its value plays no part here.
func gateVector() []float32 {
	v := make([]float32, store.EmbeddingDim)
	v[0] = 1
	return v
}

// readGateWrites counts what the writes leave: vectors by model, chunk
// rows, chunk FTS rows and summary jobs.
func readGateWrites(t *testing.T, s *store.Store) gateWrites {
	t.Helper()
	ctx := context.Background()
	count := func(query string) int {
		t.Helper()
		var n int
		if err := s.DB().QueryRowContext(ctx, query).Scan(&n); err != nil {
			t.Fatalf("%s: %v", query, err)
		}
		return n
	}
	summary, err := s.CountPending(ctx, coretype.PendingSummary)
	if err != nil {
		t.Fatalf("CountPending(summary): %v", err)
	}
	vectors := testkit.CountEmbeddingsByModel(t, s.DB())
	return gateWrites{
		oldVectors:  vectors[gateOldModel],
		newVectors:  vectors[gateNewModel],
		chunks:      count(`SELECT COUNT(*) FROM chunks`),
		chunkFTS:    count(`SELECT COUNT(*) FROM search_fts WHERE kind = 'chunk'`),
		summaryJobs: summary.Pending + summary.InProgress + summary.Done + summary.Failed,
	}
}
