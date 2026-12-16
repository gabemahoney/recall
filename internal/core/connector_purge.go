package core

import (
	"context"
	"errors"
	"fmt"

	"github.com/gabemahoney/recall/internal/store"
)

// ConnectorPurge holds the durable lifecycle fields, independently of health.
type ConnectorPurge = store.ConnectorPurge

const (
	ConnectorPurgePending = store.ConnectorPurgeStatePending
	ConnectorPurgeRunning = store.ConnectorPurgeStateRunning
	ConnectorPurgeDone    = store.ConnectorPurgeStateDone
)

// Purge returns this instance's record, and whether one exists. Ordinary
// conversation synchronization never initializes a purge.
func (ci *ConnectorInstance) Purge(ctx context.Context) (ConnectorPurge, bool, error) {
	p, err := ci.store().GetConnectorPurge(ctx, ci.name)
	if errors.Is(err, store.ErrNotFound) {
		return ConnectorPurge{}, false, nil
	}
	if err != nil {
		return ConnectorPurge{}, false, fmt.Errorf("core: read purge: %w", err)
	}
	return p, true, nil
}

// EnsurePurge captures the population once, before the opted-in connector's
// first listing. It does not gate on message ingest or model upgrades.
func (ci *ConnectorInstance) EnsurePurge(ctx context.Context) (ConnectorPurge, error) {
	p, err := ci.store().EnsureConnectorPurge(ctx, ci.name)
	if err != nil {
		return ConnectorPurge{}, fmt.Errorf("core: initialize purge: %w", err)
	}
	return p, nil
}

// FixPurge is called only after this cycle's exhaustive listing was recorded.
// IDs are the native conversation IDs from that call, not a previous cycle or
// the unfinished set. Pending means refusal; running/done means fixed.
func (ci *ConnectorInstance) FixPurge(ctx context.Context, ids []string) (ConnectorPurge, error) {
	refs := make([]string, 0, len(ids))
	for _, id := range ids {
		ref, err := ci.ConversationRef(id)
		if err != nil {
			return ConnectorPurge{}, err
		}
		refs = append(refs, ref)
	}
	p, err := ci.store().FixConnectorPurge(ctx, ci.name, refs, ci.cc.clock.Now())
	if err != nil {
		return ConnectorPurge{}, fmt.Errorf("core: fix purge: %w", err)
	}
	return p, nil
}

// ResumePurge drains a running purge through the store's bounded, spaced
// batches. Completion is a separate commit which verifies the unfinished set
// is empty, including recovery from a stop after the final deletion. Errors
// leave committed progress intact; the next cycle retries before source work.
// The record must already exist; pending and done are no-ops.
func (ci *ConnectorInstance) ResumePurge(ctx context.Context) error {
	p, err := ci.store().CompleteConnectorPurge(ctx, ci.name, ci.cc.clock.Now())
	if err != nil {
		return fmt.Errorf("core: complete purge: %w", err)
	}
	if p.State != ConnectorPurgeRunning {
		return nil
	}
	for {
		batch, err := ci.store().RunConnectorPurgeBatch(ctx, ci.name)
		if err != nil {
			// The batch engine can return database diagnostics. Preserve only
			// cancellation identity across the connector boundary.
			if ctx.Err() != nil {
				return fmt.Errorf("core: purge batch: %w", ctx.Err())
			}
			if errors.Is(err, context.Canceled) {
				return fmt.Errorf("core: purge batch: %w", context.Canceled)
			}
			if errors.Is(err, context.DeadlineExceeded) {
				return fmt.Errorf("core: purge batch: %w", context.DeadlineExceeded)
			}
			return errors.New("core: purge batch failed")
		}
		if !batch.Remaining {
			_, err := ci.store().CompleteConnectorPurge(ctx, ci.name, ci.cc.clock.Now())
			if err != nil {
				return fmt.Errorf("core: complete purge: %w", err)
			}
			return nil
		}
	}
}
