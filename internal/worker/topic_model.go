package worker

// Topic model reconciliation runs after startup routing and before any Topic
// background work. Without a resolved embedder it reads and writes nothing.
// Upgrade and resume starts record the incoming model before the engine runs;
// normal, first-run and cancel starts reconcile against the durable active
// model. Design: docs/architecture/topics.md, "The current Topic model".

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
// It chooses a path from one state read under the write lock, changes at most
// that singleton and commits before returning. No-op paths emit no record.
func ReconcileTopicModel(ctx context.Context, s *store.Store, decision startup.Decision, activeModel string, embedder core.Embedder) error {
	if embedder == nil {
		return nil
	}
	if s == nil {
		return errors.New("worker.ReconcileTopicModel: store is required")
	}
	switch decision.Kind {
	case startup.KindNormalStartup, startup.KindFirstRunInit, startup.KindCancelUpgrade:
		operation := "record active Topic model"
		err := s.ReconcileTopicEmbeddingState(ctx, activeModel, func(state store.TopicEmbeddingState) (store.TopicEmbeddingTransition, error) {
			switch state.Phase {
			case store.TopicPhaseMessageUpgrade:
				if state.CurrentModel == activeModel {
					// The incoming model is active, but its Topic phase
					// start was not yet recorded.
					operation = "start Topic re-embed phase"
					return store.TopicEmbeddingStartReembed, nil
				}
				// Cancel reaches this abandoned path after clearing
				// the message upgrade's row.
				operation = "abandon Topic model upgrade"
				return store.TopicEmbeddingAbandonUpgrade, nil
			case store.TopicPhaseReembed:
				// The recorded re-embed phase continues on restart.
				return store.TopicEmbeddingKeep, nil
			case store.TopicPhaseSteady:
				return store.TopicEmbeddingRecordActive, nil
			default:
				return store.TopicEmbeddingKeep, errors.New("unrecognized Topic embedding phase")
			}
		})
		if err != nil {
			return fmt.Errorf("worker.ReconcileTopicModel: %s: %w", operation, err)
		}
		return nil
	case startup.KindUpgrade, startup.KindResumeUpgrade:
		// The configured model wins, including the defensive reverted-resume
		// case. Real routing sends a config reverted to active to cancel.
		if err := s.RecordTopicModelAtUpgradeStart(ctx, decision.ConfigModelID); err != nil {
			return fmt.Errorf("worker.ReconcileTopicModel: start Topic model upgrade: %w", err)
		}
		return nil
	default:
		return errors.New("worker.ReconcileTopicModel: unrecognized startup decision")
	}
}
