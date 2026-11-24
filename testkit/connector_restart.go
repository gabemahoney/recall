package testkit

// Connector restart preparation changes only durable success timestamps;
// cursor, health, message and Catch-Up state keep their real values.

import (
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/store"
)

// PrepareConnectorRestart resets the instance's cycle timestamp and any named
// conversations' sync timestamps to an earlier whole second and reads them back.
// The previous serve must be fully stopped/reaped; the next must not have started.
// Missing rows or any write/read error fail setup. The returned baseline must
// be strictly exceeded by each reset timestamp to prove the new process completed.
func PrepareConnectorRestart(tb testing.TB, s *store.Store, instance string, refs ...string) time.Time {
	tb.Helper()
	baseline := time.Unix(1, 0).UTC()
	ctx := tb.Context()
	tx, err := s.DB().BeginTx(ctx, nil)
	if err != nil {
		tb.Fatalf("prepare connector restart: begin: %v", err)
	}
	defer func() { _ = tx.Rollback() }()
	updates := []struct {
		query string
		key   string
	}{
		{"UPDATE connector_health SET last_successful_cycle_at = ? WHERE instance = ?", instance},
	}
	for _, ref := range refs {
		updates = append(updates, struct{ query, key string }{
			"UPDATE conversation_ingest_state SET last_successful_sync_at = ? WHERE conversation_ref = ?", ref,
		})
	}
	for _, update := range updates {
		result, err := tx.ExecContext(ctx, update.query, baseline.Unix(), update.key)
		if err != nil {
			tb.Fatalf("prepare connector restart: update timestamp: %v", err)
		}
		if n, err := result.RowsAffected(); err != nil || n != 1 {
			tb.Fatalf("prepare connector restart: updated %d rows, want 1: %v", n, err)
		}
	}
	if err := tx.Commit(); err != nil {
		tb.Fatalf("prepare connector restart: commit: %v", err)
	}
	health, err := s.GetConnectorHealth(ctx, instance)
	if err != nil {
		tb.Fatalf("prepare connector restart: read health: %v", err)
	}
	if !health.LastSuccessfulCycleAt.Equal(baseline) {
		tb.Fatalf("prepare connector restart: cycle timestamp not reset: cycle=%v baseline=%v", health.LastSuccessfulCycleAt, baseline)
	}
	for _, ref := range refs {
		state, err := s.GetIngestState(ctx, ref)
		if err != nil {
			tb.Fatalf("prepare connector restart: read ingest state: %v", err)
		}
		if !state.LastSuccessfulSyncAt.Equal(baseline) {
			tb.Fatalf("prepare connector restart: sync timestamp not reset: sync=%v baseline=%v", state.LastSuccessfulSyncAt, baseline)
		}
	}
	return baseline
}
