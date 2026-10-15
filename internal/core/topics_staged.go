package core

// The staged Topic add (SR-7.1, SR-7.2, SR-7.5, SR-8.2, SR-8.3, SR-17.3;
// Resolutions 19 and 53). Design: docs/architecture/topics.md, "Staged writes
// and the owner lease"; this comment holds the code-level facts. The store's steps are in
// internal/store/topic_add.go and the lease in topic_lease.go.
//
// The staged remove (topicRemoveStaged, below) and the staged alias add
// (topicAliasAddStaged) run the same flow over the store's
// StagedTopicRemove (internal/store/topic_remove.go) and StagedTopicAliasAdd
// (internal/store/topic_keys_staged.go). The staged merge (topicMergeStaged)
// uses StagedTopicMerge (internal/store/topic_merge.go). All kinds use the one
// runTopicStaged, which holds the renewal routine, the checks hook, the pause
// seam, the release on any unpublished exit and the error mapping; a kind
// supplies only its steps. The remove has no refusal step and the alias add
// has no staging step (it stages nothing).
//
// # When an add is staged
//
// An add runs staged, on its owner's write lease, when it carries more than
// store.TopicInlineAddValues (500) distinct values, or when its single
// visible commit reports store.ErrTopicMustStage (its reads would pass a read
// bound). Tier 5 and the per-call limit have passed before the choice. The
// caller cannot tell which side of the threshold a call fell on: the staged
// flow makes its database-dependent checks through the one check function the
// visible commit uses (checkTopicAdd), on the facts the store reads in read
// snapshots under the lease (store.TopicAddFacts), and builds the result
// from the same outcomes, so results, outcomes, positions, errors and their
// order are identical (SR-8.2). No cap usage is reserved: the lease makes the
// owner's writes serial, so the facts the checks read still hold at publish.
//
// # The flow
//
//  1. Take the lease, waiting while another write of the owner holds it
//     (store.RetryTopicWrite: polled every 100 ms, no time limit).
//  2. Make the checks (tiers 7 and 9, in SR-7 order). A refusal releases the
//     lease, leaves the stage abandoned and returns its error; the owner
//     record the take created, and the stage and lease, are all it writes.
//  3. Stage the new values in batches.
//  4. When RECALL_TOPIC_PAUSE_BEFORE_PUBLISH names a file, hold until it
//     exists.
//  5. Publish. Once it has committed the call returns success.
//
// # Renewal
//
// From the lease step until the publish, startTopicLeaseRenewal renews the
// lease every store.TopicLeaseRenewalInterval on its own goroutine (every
// staging batch renews it too). The routine recovers its own panics (a
// request-path goroutine must) and, on a panic or a failed renewal, cancels the
// call's context, and the flow returns the tier-2 error. It is stopped and
// waited for just before the publish, which confirms the lease itself. Its
// ticker is a real timer; the lease's expiry is judged on the store's clock.
//
// # Failure
//
// Any confirmation failure (a lease expired, cleared or passed to another
// write; a stage abandoned), a database failure, and a context cancelled
// before the publish commits end the call with the tier-2 error
// (ErrTopicDatabaseUnavailable, exactly) and nothing staged becomes visible.
// A call that fails or is cancelled before its publish commits abandons its
// stage and releases its lease at once, on a short context detached from the
// call's own (topicReleaseTimeout), so the owner's next write need not wait
// for expiry. "The caller goes away" is the call's context being cancelled: an
// MCP call cancelled, a session closed, serve shutting down, or (for a Topic
// write, tied by internal/mcp) the call's HTTP request ending before its
// result is written. A killed one-shot CLI is not seen, and its lease expires
// instead. A take whose context ends while it commits is the
// same: its lease expires.
//
// # TopicPauseBeforePublishEnvVar (test seam)
//
// A test that wants to observe a stage that is written and not yet published
// sets this environment variable to a file path. The staged flow, between its
// last staging batch and its publish, waits (polling at
// TopicPauseBeforePublishPollInterval, its renewal routine still running)
// until the file exists, the call's context ends or the lease is lost. Unset
// or empty, the default, means no pause: the gate reads one variable and
// returns. The seam is read at each call, in the process that runs the write.

import (
	"context"
	"errors"
	"os"
	"time"

	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/topickey"
)

// TopicPauseBeforePublishEnvVar names the seam that holds a staged write
// before its publish until the named file exists (see the file comment).
const TopicPauseBeforePublishEnvVar = "RECALL_TOPIC_PAUSE_BEFORE_PUBLISH"

// TopicPauseBeforePublishPollInterval is how often the gate re-checks the
// file. Not a knob: tests tolerate the latency.
const TopicPauseBeforePublishPollInterval = 50 * time.Millisecond

// topicReleaseTimeout bounds the release of an abandoned stage, run on a
// context detached from the call's.
const topicReleaseTimeout = store.BusyTimeout

// waitTopicPauseGate blocks until the seam's file exists or ctx is done (its
// error); with the seam unset it returns at once.
func waitTopicPauseGate(ctx context.Context) error {
	path := os.Getenv(TopicPauseBeforePublishEnvVar)
	if path == "" {
		return nil
	}
	if _, err := os.Stat(path); err == nil {
		return nil
	}
	ticker := time.NewTicker(TopicPauseBeforePublishPollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if _, err := os.Stat(path); err == nil {
				return nil
			}
		}
	}
}

// topicStagedCheckHook is a test-only hook (nil in production) run in the checks step, after the lease and renewer start, so a test can hold that step; it must return when ctx is done.
var topicStagedCheckHook func(ctx context.Context)

// topicLeaseRenewer is the renewal routine of one staged call.
type topicLeaseRenewer struct {
	cancel context.CancelFunc
	done   chan struct{}
}

// startTopicLeaseRenewal starts renewing lease. failCall cancels the call's
// context; the routine calls it when a renewal fails or it panics.
func startTopicLeaseRenewal(callCtx context.Context, failCall context.CancelFunc, s *store.Store, lease store.TopicLease) *topicLeaseRenewer {
	ctx, cancel := context.WithCancel(callCtx)
	r := &topicLeaseRenewer{cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(r.done)
		defer func() {
			// A panic fails the call; its value is dropped, never printed
			// (SR-13.2).
			if recover() != nil {
				failCall()
			}
		}()
		ticker := time.NewTicker(s.TopicLeaseRenewalInterval())
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := s.RenewTopicLease(ctx, lease); err != nil {
					if ctx.Err() == nil {
						failCall()
					}
					return
				}
			}
		}
	}()
	return r
}

// stop ends the routine and waits for it. Idempotent.
func (r *topicLeaseRenewer) stop() {
	r.cancel()
	<-r.done
}

// topicStagedSteps is what one kind of staged write hands the shared flow
// (runTopicStaged): its lease and release, and its steps. Each step closes over
// the kind's store handle and keeps the kind's own results; the flow knows none.
type topicStagedSteps struct {
	// lease is the held lease the renewal routine renews; release abandons the
	// stage and releases it.
	lease   store.TopicLease
	release func(context.Context) error
	// check is the checks step. A non-nil refusal ends the call with exactly
	// that error (the lease released); any other error is the tier-2 error.
	check func(context.Context) (refusal error, err error)
	// nothing, when set, is asked after the checks: true ends the call with
	// nothing to stage or publish and the lease released (the call's result is
	// the kind's to build).
	nothing func() bool
	// stage is the staging batches; nil for a kind that stages nothing.
	stage func(context.Context) error
	// publish is the one visible commit.
	publish func(context.Context) error
}

// runTopicStaged is the staged-write flow every kind shares (add, remove,
// alias add and merge; see the file comment): the renewal routine from the lease until
// just before the publish, the checks hook, the checks, the staging batches,
// the pause seam, the publish, and the release of the stage on any exit before
// the publish commits, on a context detached from the call's. Every failure,
// a lost lease and a cancelled context are ErrTopicDatabaseUnavailable, exactly;
// a check's refusal is returned as it is. published is false, with a nil
// error, when nothing was left to publish.
func runTopicStaged(ctx context.Context, s *store.Store, st topicStagedSteps) (published bool, err error) {
	callCtx, failCall := context.WithCancel(ctx)
	defer failCall()
	renewer := startTopicLeaseRenewal(callCtx, failCall, s, st.lease)
	defer func() {
		renewer.stop()
		if !published {
			rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), topicReleaseTimeout)
			defer cancel()
			_ = st.release(rctx) // best effort: an unreleased lease expires
		}
	}()

	if topicStagedCheckHook != nil {
		topicStagedCheckHook(callCtx)
		if callCtx.Err() != nil {
			return false, ErrTopicDatabaseUnavailable
		}
	}
	refusal, err := st.check(callCtx)
	if refusal != nil {
		return false, refusal
	}
	if err != nil {
		return false, ErrTopicDatabaseUnavailable
	}
	if st.nothing != nil && st.nothing() {
		return false, nil
	}
	if st.stage != nil {
		if err := st.stage(callCtx); err != nil {
			return false, ErrTopicDatabaseUnavailable
		}
	}
	if err := waitTopicPauseGate(callCtx); err != nil {
		return false, ErrTopicDatabaseUnavailable
	}
	// The publish confirms the lease itself; a routine still running could
	// otherwise renew after the publish cleared the lease.
	renewer.stop()
	if err := st.publish(callCtx); err != nil {
		return false, ErrTopicDatabaseUnavailable
	}
	return true, nil
}

// topicAddStaged is the staged add (see the file comment).
func topicAddStaged(ctx context.Context, s *store.Store, cfg topicConfig, owner string, key topickey.Key, add topicAddValues) (TopicAddResult, error) {
	sa, err := s.BeginStagedTopicAdd(ctx, store.TopicAddRequest{
		Owner:  owner,
		Key:    store.TopicAddKey{Written: key.Written, Folded: key.Folded},
		Values: add.distinct,
	})
	if err != nil {
		return TopicAddResult{}, ErrTopicDatabaseUnavailable
	}
	var res store.TopicAddResult
	_, err = runTopicStaged(ctx, s, topicStagedSteps{
		lease:   sa.Lease(),
		release: sa.Release,
		check: func(ctx context.Context) (error, error) {
			var refusal error
			err := sa.Check(ctx, func(f store.TopicAddFacts) bool {
				refusal = checkTopicAdd(cfg, key, add, f)
				return refusal == nil
			})
			if errors.Is(err, store.ErrTopicAddRefused) && refusal != nil {
				return refusal, nil
			}
			return nil, err
		},
		stage: sa.Stage,
		publish: func(ctx context.Context) error {
			var err error
			res, err = sa.Publish(ctx)
			return err
		},
	})
	if err != nil {
		return TopicAddResult{}, err
	}
	return TopicAddResult{Created: res.Created, Outcomes: add.outcomes(res.Present)}, nil
}

// topicRemoveStaged is the staged remove (see topics_remove.go, "One commit,
// or staged"), the remove's counterpart of topicAddStaged and the same flow:
// the lease with a remove stage, the check (the key's resolution and the
// by-bytes matches, in read snapshots, computing every outcome; remove has no
// refusal), the staging batches and the publish. A key that resolves to
// nothing, or a remove that matches nothing, stages nothing and returns the
// single-transaction result with the lease released.
func topicRemoveStaged(ctx context.Context, s *store.Store, owner string, key topickey.Key, rem topicAddValues) (TopicRemoveResult, error) {
	sr, err := s.BeginStagedTopicRemove(ctx, store.TopicRemoveRequest{
		Owner:     owner,
		FoldedKey: key.Folded,
		Values:    rem.distinct,
	})
	if err != nil {
		return TopicRemoveResult{}, ErrTopicDatabaseUnavailable
	}
	var res store.TopicRemoveResult
	published, err := runTopicStaged(ctx, s, topicStagedSteps{
		lease:   sr.Lease(),
		release: sr.Release,
		check:   func(ctx context.Context) (error, error) { return nil, sr.Check(ctx) },
		nothing: sr.Nothing,
		stage:   sr.Stage,
		publish: func(ctx context.Context) error {
			var err error
			res, err = sr.Publish(ctx)
			return err
		},
	})
	if err != nil {
		return TopicRemoveResult{}, err
	}
	if !published {
		res = sr.Result()
	}
	return TopicRemoveResult{Found: res.Found, Deleted: res.Deleted, Outcomes: rem.removeOutcomes(res.Removed)}, nil
}

// topicAliasAddStaged is the staged alias add (see topics_alias.go,
// "Staging"), the same flow again over the store's StagedTopicAliasAdd, with no
// staging step: its checks (the key's resolution, the aliases' classes and the
// Topic's largest live value, in read snapshots) run through the one check
// function the visible commit uses (checkTopicAliasAdd), and its publish writes
// the key rows, the key document and the key version. A key that resolves to no
// live Topic, or an alias add that adds nothing, releases the lease and returns
// the single-transaction result.
func topicAliasAddStaged(ctx context.Context, s *store.Store, cfg topicConfig, owner string, key topickey.Key, items topicAliasItems) (TopicAliasAddResult, error) {
	sa, err := s.BeginStagedTopicAliasAdd(ctx, store.TopicAliasAddRequest{
		Owner:     owner,
		FoldedKey: key.Folded,
		Aliases:   storeAliasKeys(items.keys),
	})
	if err != nil {
		return TopicAliasAddResult{}, ErrTopicDatabaseUnavailable
	}
	_, err = runTopicStaged(ctx, s, topicStagedSteps{
		lease:   sa.Lease(),
		release: sa.Release,
		check: func(ctx context.Context) (error, error) {
			var refusal error
			err := sa.Check(ctx, func(f store.TopicAliasAddFacts) bool {
				refusal = checkTopicAliasAdd(cfg, items, f)
				return refusal == nil
			})
			if errors.Is(err, store.ErrTopicAliasAddRefused) && refusal != nil {
				return refusal, nil
			}
			return nil, err
		},
		nothing: sa.Nothing,
		publish: func(ctx context.Context) error {
			_, err := sa.Publish(ctx)
			return err
		},
	})
	if err != nil {
		return TopicAliasAddResult{}, err
	}
	res := sa.Result()
	if !res.Found {
		return TopicAliasAddResult{Outcomes: []string{}}, nil
	}
	return TopicAliasAddResult{Found: true, Outcomes: items.addOutcomes(res.Class)}, nil
}
