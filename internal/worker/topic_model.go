package worker

// Topic model reconciliation runs after startup routing and before any Topic
// background work. Without a resolved embedder it reads and writes nothing.
// Normal, first-run and cancel starts record the active model; upgrade and
// resume starts leave the Topic record untouched.

import (
	"context"
	"errors"
	"fmt"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/startup"
	"github.com/gabemahoney/recall/internal/store"
)

// ReconcileTopicModel applies the startup decision to the Topic model record.
// activeModel must be service_metadata's active model after routing.
func ReconcileTopicModel(ctx context.Context, s *store.Store, decision startup.Decision, activeModel string, embedder core.Embedder) error {
	if embedder == nil {
		return nil
	}
	switch decision.Kind {
	case startup.KindNormalStartup, startup.KindFirstRunInit, startup.KindCancelUpgrade:
		if s == nil {
			return errors.New("worker.ReconcileTopicModel: store is required")
		}
		if err := s.RecordTopicModelAtNormalStart(ctx, activeModel); err != nil {
			return fmt.Errorf("worker.ReconcileTopicModel: record active Topic model: %w", err)
		}
		return nil
	case startup.KindUpgrade, startup.KindResumeUpgrade:
		return nil
	default:
		return errors.New("worker.ReconcileTopicModel: unrecognized startup decision")
	}
}
