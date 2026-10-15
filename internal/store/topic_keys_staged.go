package store

// The staged alias add (SR-8.2, SR-8.3; Resolutions 53 and 61), the alias
// add's path when it names more than TopicInlineAliasKeys distinct folded keys
// or when its single-transaction attempt returned ErrTopicMustStage (the
// Topic's largest-live-value read would pass TopicValueReadBound). Design:
// docs/architecture/topics.md, "Staged writes and the owner lease" (The
// staged alias add); the single-transaction form and the key helpers are in topic_keys.go.
//
// # An alias add stages nothing
//
// It creates no Topic, key or value before its publish. Under the owner's
// lease it only reads (Check, in read snapshots), and its one write is the
// publish, so between the lease and the publish nothing is written except
// the lease's renewals. Before the publish no reader sees any new alias;
// abandoning the stage (Release, an expired lease's abandonment) only marks it
// abandoned and clears the lease, since the stage recorded no Topic and no
// deltas (abandonTopicLease frees a Topic only for an add stage with one), and
// clean-up deletes its finished record like any other stage's
// (topicStageFinishedSQL names no kind).
//
// # The steps
//
//  1. BeginStagedTopicAliasAdd takes the lease with the alias-add stage kind (a
//     spaced lease batch), waiting through RetryTopicWrite while another write of
//     the owner holds it. As for any staged write, an owner with no record gets
//     one: the take creates it, which SR-7.1 allows.
//  2. Check reads, each step in its own read snapshot within the read bounds
//     and owner-scoped, the facts the visible commit gives core's check
//     (TopicAliasAddFacts): one snapshot resolves the key and reads the
//     owner's usage and the Topic's key size; the named distinct folded forms
//     are classified at most TopicInlineAliasKeys per snapshot; and, when at
//     least one alias is free, the largest live value is walked from the
//     largest down, at most TopicValueReadBound index entries per snapshot, the
//     next snapshot resuming after the last entry the previous one examined
//     (largestLiveTopicValueAfter), so no snapshot passes the bound and the
//     answer is the unbounded walk's. A key that resolves to no live Topic, or
//     an alias add that adds nothing, leaves Nothing true. Check returns
//     ErrTopicAliasAddRefused when check refuses. Nothing is written.
//  3. Publish is one small spaced transaction (TopicTxPublish), the visible
//     commit: it confirms the lease and the stage, marks the stage published,
//     reads the Topic's key rows again (what can change only under the lease
//     is nothing, since the owner's other writes wait; the read finds the next
//     key place and the key document's keys, and the unique indexes and the
//     Topic's liveness still guard the writes), appends the new key rows in call
//     order (at most TopicInlineAliasKeys per statement; key rows are
//     bookkeeping, so up to the 2,667 a Topic can still take fit the row
//     budget), then does the key change's remainder (applyTopicKeyChange: a fresh
//     key version, the key document, the owner's storage usage) and clears the
//     lease.
//
// A failed confirmation anywhere is ErrTopicLeaseLost, which core maps to
// database unavailable. Errors wrap the database's error with a fixed prefix
// and never hold a key or owner byte.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
)

// StagedTopicAliasAdd is one staged alias add on the owner's lease (see the
// file comment). The steps are called in order by one goroutine; a renewal
// routine may call Store.RenewTopicLease with Lease() meanwhile, and the
// publish confirms the lease and the stage again.
type StagedTopicAliasAdd struct {
	s     *Store
	req   TopicAliasAddRequest
	lease TopicLease

	checked   bool
	found     bool
	topicID   int64
	class     []TopicAliasClass
	free      []TopicAddKey // the aliases that will be added, in call order
	freeBytes int64
}

// BeginStagedTopicAliasAdd takes the owner's lease for a staged alias add of
// req (any number of distinct aliases; see TopicAliasAddRequest). While
// another stage holds the lease it waits, as RetryTopicWrite does, without a
// time limit. Every error leaves nothing held.
func (s *Store) BeginStagedTopicAliasAdd(ctx context.Context, req TopicAliasAddRequest) (*StagedTopicAliasAdd, error) {
	if err := validateTopicAliasAddRequest(req); err != nil {
		return nil, err
	}
	var lease TopicLease
	err := s.RetryTopicWrite(ctx, req.Owner, func() error {
		var err error
		lease, err = s.TakeTopicLease(ctx, req.Owner, TopicStageAliasAdd)
		return err
	})
	if err != nil {
		return nil, err
	}
	return &StagedTopicAliasAdd{s: s, req: req, lease: lease}, nil
}

// Lease is the holder token, for the renewal routine and for abandonment.
func (a *StagedTopicAliasAdd) Lease() TopicLease { return a.lease }

// Release abandons the stage and releases the lease (ReleaseTopicLease): for a
// refusal, a failure, a caller that went away, or a call with Nothing to do.
// It is harmless after a publish or when the lease was lost.
func (a *StagedTopicAliasAdd) Release(ctx context.Context) error {
	return a.s.ReleaseTopicLease(ctx, a.lease)
}

// Check makes the alias add's database-dependent reads under the lease (see
// the file comment) and gives core's check the facts the visible commit gives.
// It returns ErrTopicAliasAddRefused when check refuses. Nothing is written.
func (a *StagedTopicAliasAdd) Check(ctx context.Context, check TopicAliasAddCheck) error {
	rec, topicID, keySize, found, err := a.resolve(ctx)
	if err != nil {
		return fmt.Errorf("store.StagedTopicAliasAdd.Check: %w", err)
	}
	if !found {
		a.checked, a.found = true, false
		return nil // no check is made, as in the visible commit
	}
	class, free, freeBytes, err := a.classify(ctx, rec.OwnerID, topicID)
	if err != nil {
		return fmt.Errorf("store.StagedTopicAliasAdd.Check: %w", err)
	}
	facts := TopicAliasAddFacts{Class: class, KeySize: keySize, Usage: rec.Usage}
	if len(free) > 0 {
		facts.LargestValue, err = a.largestLiveValue(ctx, rec.OwnerID, topicID)
		if err != nil {
			return fmt.Errorf("store.StagedTopicAliasAdd.Check: %w", err)
		}
	}
	if check != nil && !check(facts) {
		return ErrTopicAliasAddRefused
	}
	a.checked, a.found, a.topicID = true, true, topicID
	a.class, a.free, a.freeBytes = class, free, freeBytes
	return nil
}

// resolve is the first snapshot: the owner's record (usage), the live Topic
// of the call's key and its key size.
func (a *StagedTopicAliasAdd) resolve(ctx context.Context) (rec topicOwnerRecord, topicID, keySize int64, found bool, err error) {
	err = a.s.inReadSnapshot(ctx, func(q rowQueryer) error {
		var ok bool
		rec, ok, err = lookupTopicOwner(ctx, q, a.req.Owner)
		if err == nil && !ok {
			err = errors.New("owner record missing under its lease")
		}
		if err != nil {
			return err
		}
		var liveValues, liveBytes int64
		switch err := q.QueryRowContext(ctx, findLiveTopicForWriteSQL, rec.OwnerID, a.req.FoldedKey).
			Scan(&topicID, &liveValues, &liveBytes); {
		case err == nil:
			found = true
		case errors.Is(err, sql.ErrNoRows):
			return nil
		default:
			return fmt.Errorf("find topic by key: %w", err)
		}
		var keyBytes, keys int64
		if err := q.QueryRowContext(ctx, readTopicKeySizeSQL, topicID, rec.OwnerID).Scan(&keyBytes, &keys); err != nil {
			return fmt.Errorf("read key size: %w", err)
		}
		keySize = topicKeySize(keyBytes, keys)
		return nil
	})
	return rec, topicID, keySize, found, err
}

// classify classifies every alias by its folded form, in snapshots of at most
// TopicInlineAliasKeys forms each, and returns the free aliases in call order
// with their bytes.
func (a *StagedTopicAliasAdd) classify(ctx context.Context, ownerID, topicID int64) (
	class []TopicAliasClass, free []TopicAddKey, freeBytes int64, err error) {
	owners := make(map[string]int64, len(a.req.Aliases))
	for lo := 0; lo < len(a.req.Aliases); lo += TopicInlineAliasKeys {
		chunk := a.req.Aliases[lo:min(lo+TopicInlineAliasKeys, len(a.req.Aliases))]
		folded := make([]string, len(chunk))
		for i, k := range chunk {
			folded[i] = k.Folded
		}
		arg, err := json.Marshal(folded)
		if err != nil {
			return nil, nil, 0, fmt.Errorf("encode folded keys: %w", err)
		}
		if err := a.s.inReadSnapshot(ctx, func(q rowQueryer) error {
			found, err := lookupTopicKeyOwners(ctx, q, ownerID, string(arg))
			for f, id := range found {
				owners[f] = id
			}
			return err
		}); err != nil {
			return nil, nil, 0, err
		}
	}
	class = make([]TopicAliasClass, len(a.req.Aliases))
	for i, k := range a.req.Aliases {
		switch id, ok := owners[k.Folded]; {
		case !ok:
			class[i] = TopicAliasFree
			free = append(free, k)
			freeBytes += int64(len(k.Written))
		case id == topicID:
			class[i] = TopicAliasOwnKey
		default:
			class[i] = TopicAliasOtherTopic
		}
	}
	return class, free, freeBytes, nil
}

// largestLiveValue walks the Topic's largest live value across read
// snapshots, each at most TopicValueReadBound index entries, resuming after
// the last entry examined, to the answer of one unbounded walk.
func (a *StagedTopicAliasAdd) largestLiveValue(ctx context.Context, ownerID, topicID int64) (int64, error) {
	return largestLiveTopicValueSnapshots(ctx, ownerID, topicID, a.s.inReadSnapshot)
}

// largestLiveTopicValueSnapshots is the continued length-index walk shared by
// staged key changes. A lease holder can confirm its lease in snapshot as well.
func largestLiveTopicValueSnapshots(ctx context.Context, ownerID, topicID int64,
	snapshot func(context.Context, func(rowQueryer) error) error) (int64, error) {
	cursor := topicLargestStart
	for {
		var step topicLargestStep
		if err := snapshot(ctx, func(q rowQueryer) error {
			var rc topicReadCounter
			var err error
			step, err = largestLiveTopicValueAfter(ctx, q, &rc, ownerID, topicID, cursor)
			return err
		}); err != nil {
			return 0, err
		}
		if step.live || step.exhausted {
			return step.length, nil
		}
		cursor = step.last
	}
}

// inReadSnapshot runs fn in one read snapshot (a read-only transaction).
func (s *Store) inReadSnapshot(ctx context.Context, fn func(q rowQueryer) error) error {
	snap, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return fmt.Errorf("begin read tx: %w", err)
	}
	defer func() { _ = snap.Rollback() }()
	return fn(snap)
}

// Nothing reports, after Check, that the call has nothing to publish: the key
// resolved to no live Topic, or every alias is already a key of the Topic. The
// caller releases and returns Result.
func (a *StagedTopicAliasAdd) Nothing() bool { return a.checked && len(a.free) == 0 }

// Result is the alias add's result as the single-transaction alias add reports
// it (without a transaction record), valid after Check.
func (a *StagedTopicAliasAdd) Result() TopicAliasAddResult {
	return TopicAliasAddResult{Found: a.found, Class: a.class}
}

// Publish is the visible commit (see the file comment): one small spaced batch
// transaction (TopicTxPublish). It returns ErrTopicLeaseLost when the
// confirmation fails, with nothing visible.
func (a *StagedTopicAliasAdd) Publish(ctx context.Context) (TopicAliasAddResult, error) {
	if !a.checked || a.Nothing() {
		return TopicAliasAddResult{}, errors.New("store.StagedTopicAliasAdd.Publish: nothing checked to publish")
	}
	ownerID := a.lease.ownerID
	stats, err := a.s.runTopicTx(ctx, TopicTxPublish, func(t *topicTx) error {
		if err := a.s.confirmTopicLease(ctx, t, a.lease); err != nil {
			return err
		}
		if n, err := t.execBookkeeping(ctx, TopicBookStage, TopicStmtUpdate, publishStageSQL, a.lease.stageID, ownerID); err != nil {
			return fmt.Errorf("publish stage: %w", err)
		} else if n != 1 {
			return ErrTopicLeaseLost
		}
		keyRows, err := readTopicKeyRows(ctx, t, a.topicID, ownerID)
		if err != nil {
			return err
		}
		first := int64(0)
		if n := len(keyRows); n > 0 {
			first = keyRows[n-1].Place + 1
		}
		for lo := 0; lo < len(a.free); lo += TopicInlineAliasKeys {
			chunk := a.free[lo:min(lo+TopicInlineAliasKeys, len(a.free))]
			if err := t.appendTopicKeys(ctx, a.topicID, ownerID, first+int64(lo), chunk); err != nil {
				return err
			}
		}
		written := topicKeyRowsWritten(keyRows)
		for _, k := range a.free {
			written = append(written, k.Written)
		}
		if err := t.applyTopicKeyChange(ctx, topicIndexTables(ownerID), ownerID, a.topicID, written, a.freeBytes); err != nil {
			return err
		}
		return clearTopicLease(ctx, t, a.lease)
	})
	if err != nil {
		if errors.Is(err, ErrTopicLeaseLost) {
			return TopicAliasAddResult{Tx: stats}, err
		}
		return TopicAliasAddResult{Tx: stats}, fmt.Errorf("store.StagedTopicAliasAdd.Publish: %w", err)
	}
	res := a.Result()
	res.Tx = stats
	return res, nil
}
