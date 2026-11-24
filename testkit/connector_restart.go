package testkit

// Connector restart preparation changes only durable success timestamps;
// cursor, health, message and Catch-Up state keep their real values.

import (
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/store"
)

// PrepareConnectorRestart resets the instance's cycle and conversation's sync
// timestamps to an earlier whole second and reads them back. The previous serve
// must be fully stopped/reaped, and the next serve must not have started.
// Missing rows or any write/read error fail setup. The returned baseline must
// be strictly exceeded by both timestamps to prove the new process completed.
func PrepareConnectorRestart(tb testing.TB, s *store.Store, instance, ref string) time.Time {
	tb.Helper()
	baseline := time.Unix(1, 0).UTC()
	ctx := tb.Context()
	tx, err := s.DB().BeginTx(ctx, nil)
	if err != nil {
		tb.Fatalf("prepare connector restart: begin: %v", err)
	}
	defer func() { _ = tx.Rollback() }()
	for _, update := range []struct {
		query string
		key   string
	}{
		{"UPDATE connector_health SET last_successful_cycle_at = ? WHERE instance = ?", instance},
		{"UPDATE conversation_ingest_state SET last_successful_sync_at = ? WHERE conversation_ref = ?", ref},
	} {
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
	state, err := s.GetIngestState(ctx, ref)
	if err != nil {
		tb.Fatalf("prepare connector restart: read ingest state: %v", err)
	}
	if !health.LastSuccessfulCycleAt.Equal(baseline) || !state.LastSuccessfulSyncAt.Equal(baseline) {
		tb.Fatalf("prepare connector restart: success timestamps not reset: cycle=%v sync=%v baseline=%v", health.LastSuccessfulCycleAt, state.LastSuccessfulSyncAt, baseline)
	}
	return baseline
}
