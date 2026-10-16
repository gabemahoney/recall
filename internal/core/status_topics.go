package core

// The Topic block of status (SR-12; availability.Status.Topics). Design:
// docs/architecture/topics.md.
//
// # Scope
//
// The block follows the Topic caller classification (ClassifyTopicCaller),
// not the personas audience, and is independent of the caller block:
//
//   - an accepted owner: its own figures (store.ReadTopicOwnerStatus),
//     beside whatever the caller block says (not_recognized when
//     visibility.yaml is missing, because the message gate refuses every
//     non-admin there while Topics resolve the owner anyway);
//   - admin, under a config error too: the totals across every owner
//     (store.ReadTopicAdminStatus), whose awaiting_reembed is the sum of
//     the owners', plus reembed_phase progress only during the Topic re-embed
//     phase, never during the message upgrade. The owner shape cannot carry
//     that progress or any cross-owner figure;
//   - open mode, a refused or undeclared caller, and a classification that
//     cannot complete: no block, so open-mode status stays byte-identical
//     (SR-14.1) and a refused caller learns nothing it was not told.
//
// Status never reads topics.yaml: the block holds counts from the store
// alone, no key, alias, value or limit.
//
// # The bounded read
//
// Status always answers (SR-14.1), so the classification and the read run
// together as one probe under the per-probe deadline
// (availability.DefaultProbeTimeout), in a goroutine that recovers a panic.
// A read that fails, outlives the deadline (the caller's cancellation
// included) or panics omits the block: it is never partial, never an error
// and never a reason to refuse the status. The store reads honour the
// probe's context, so an overrunning read ends with the deadline; one that
// does not is abandoned, its result discarded.
//
// A nil store is an empty database: admin's totals are zero, and an owner
// cannot be resolved (so no block).
//
// # Test seam
//
// topicsStatusHook, when set, runs first inside the probe goroutine, so a
// test can make the read fail (return an error), overrun (block past the
// deadline) or panic (core.SetTopicsStatusHook, export_test.go).

import (
	"context"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/store"
)

// topicsStatusHook is the test seam of the bounded read; nil outside tests.
var topicsStatusHook func(ctx context.Context) error

// topicsStatusTimeout is the probe deadline of the Topic block's read.
const topicsStatusTimeout = availability.DefaultProbeTimeout

// statusTopics classifies caller and reads its Topic block from s as one
// bounded, recovering probe. nil means no block (see the file comment).
func (d Deployment) statusTopics(ctx context.Context, s *store.Store, caller CallerDeclaration) *availability.TopicsStatus {
	if d.Kind != DeploymentConnector && d.Kind != DeploymentConfigError {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, topicsStatusTimeout)
	defer cancel()
	ch := make(chan *availability.TopicsStatus, 1)
	go func() {
		var out *availability.TopicsStatus
		defer func() {
			if recover() != nil {
				out = nil
			}
			ch <- out
		}()
		out = d.readTopicsStatus(ctx, s, caller)
	}()
	select {
	case out := <-ch:
		return out
	case <-ctx.Done():
		return nil
	}
}

// readTopicsStatus is the probe's body: the seam, the classification, then
// the one read the classification selects.
func (d Deployment) readTopicsStatus(ctx context.Context, s *store.Store, caller CallerDeclaration) *availability.TopicsStatus {
	if h := topicsStatusHook; h != nil {
		if h(ctx) != nil {
			return nil
		}
	}
	tc, err := d.ClassifyTopicCaller(ctx, s, caller)
	if err != nil {
		return nil
	}
	switch {
	case tc.IsAdmin():
		var a store.TopicAdminStatus
		if s != nil {
			if a, err = s.ReadTopicAdminStatus(ctx); err != nil {
				return nil
			}
		}
		admin := &availability.TopicsAdminStatus{
			Pending: a.Pending, Failed: a.Failed, AwaitingReembed: a.AwaitingReembed}
		if p := a.ReembedPhase; p != nil {
			admin.ReembedPhase = &availability.TopicsReembedPhase{
				ReEmbedded: p.ReEmbedded, Awaiting: p.Awaiting}
		}
		return &availability.TopicsStatus{Admin: admin}
	case tc.IsOwner() && s != nil:
		o, err := s.ReadTopicOwnerStatus(ctx, tc.Owner())
		if err != nil {
			return nil
		}
		return &availability.TopicsStatus{Owner: &availability.TopicsOwnerStatus{
			TopicsUsed: o.Usage.TopicsUsed, ValuesUsed: o.Usage.ValuesUsed, BytesUsed: o.Usage.BytesUsed,
			NotYetSearchable: o.NotYetSearchable, AwaitingReembed: o.AwaitingReembed}}
	}
	return nil
}
