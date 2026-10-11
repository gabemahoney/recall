package store

// The Topic owner write lease (SR-8.3, SR-2.3, SR-17.3; Resolution 53;
// migration 015). Design: this comment.
//
// # What the lease is for
//
// A staged write (a write too big for one transaction) runs in four steps:
// it takes the owner's lease and records its stage, it checks and stages its
// work in batches, it publishes in one visible commit, and it releases. The
// lease makes one owner's staged writes serial: the owner record
// (topic_owners) holds at most one holder, a stage (topic_stages, whose ids
// are never reused), and the expiry of the holder's claim. Leases are per
// owner. No write waits for another owner's lease: every statement here
// applies one owner's internal number in the statement itself, and none
// reads another owner's lease. A taker that finds its own owner's lease held
// gets ErrTopicLeaseHeld at once and its caller waits (re-reading the lease
// with ReadTopicLease in a read snapshot, never holding the write lock):
// RetryTopicWrite, below, is that one waiting mechanism, used by every Topic
// write of an owner. The staged add built on these primitives is in
// topic_add.go and runs in core (internal/core/topics_staged.go), which owns
// the renewal routine. A write abandons an expired lease itself (see
// "Abandonment"), so no write depends on serve's expired-lease sweep, which
// is elsewhere.
//
// # Waiting
//
// A Topic write of an owner checks the owner's lease inside its own
// transaction (checkTopicLease, or TakeTopicLease for a staged write). When
// another stage holds an unexpired lease it rolls back with ErrTopicLeaseHeld
// and RetryTopicWrite takes over: holding no transaction it reads the lease in
// a read snapshot (ReadTopicLease), sleeps TopicLeasePollInterval while it is
// held, and runs the write again once it is free or expired (an expired one
// the write's own transaction then abandons). There is no time limit; only
// the context ends the wait, with nothing written. The polling sleep is
// Store.sleep and the expiry judgment is Store.now, the store's sleep and
// Clock seams, so an in-process test drives the wait with a fake clock and
// no real sleep, and a subprocess follows RECALL_TOPIC_LEASE_TTL_MS. Reads
// never call it and no write waits for another owner's lease: the lease read
// names one owner.
//
// # Take, renewal, confirmation and release
//
// TakeTopicLease is one small batch transaction (TopicTxLease, spaced): it
// gets or creates the owner (with its indexes), abandons an expired lease it
// finds, returns ErrTopicLeaseHeld while another stage holds an unexpired
// one, and otherwise records a new stage as staging, makes it the holder and
// sets the expiry one lease period after now. It returns a TopicLease, the
// holder token naming the stage. RenewTopicLease is a batch transaction
// (TopicTxRenewal, spaced) that confirms the lease and extends the expiry to
// one period after now; the renewal loop runs at TopicLeaseRenewalInterval,
// a third of the period. Each holder transaction first confirms that the
// lease is still its own and unexpired and that its stage is still staging
// (confirmTopicLease, or confirmAndRenewTopicLease for the staging and
// publish transactions); a holder that finds otherwise gets
// ErrTopicLeaseLost, which its caller maps to database unavailable and
// stops. ReleaseTopicLease (TopicTxRelease, not spaced) abandons the stage as
// an expired lease is abandoned (abandonTopicLease: an add's staged Topic
// loses its key rows, so the key is free), and so serves a refusal or a
// departed caller; it touches only its own stage, still-staged Topic and
// lease, and so is harmless when the lease was lost or the stage published.
// A publish clears the lease inside its
// own visible commit (clearTopicLease).
//
// # Expiry and the clock
//
// Times are wall-clock times on the store's Clock (Store.now), whole
// milliseconds, comparable across processes: a lease is judged by whichever
// process looks. A lease is expired when its expiry is at or before now, or
// more than TopicLeaseExpiryAheadFactor (two) lease periods after now. The second
// rule is for a clock stepped back: a holder that recorded an expiry on a
// clock that was then set back would otherwise hold the lease for as long as
// the step, so an expiry further ahead than any renewal could have set it
// counts as expired. The period is TopicLeasePeriod (30 s) unless
// RECALL_TOPIC_LEASE_TTL_MS replaces it; see TopicLeaseTTLEnvVar.
//
// # Abandonment
//
// A write that finds an expired lease abandons it, in its own transaction,
// and proceeds (abandonTopicLease, shared by take and
// checkTopicLease): it records the lease's stage abandoned; when the stage
// is an add and the Topic it recorded is still staged, deletes that Topic's
// key rows (so its keys are free) and records the Topic deleted; and clears
// the lease. A take or check reaches it only for an expired lease; a release
// reaches it as the holder. The old holder's next
// confirm or renewal then finds its lease gone (ErrTopicLeaseLost). The
// stage's values and index rows are left to clean-up, which is outside the
// lease.
//
// # Check
//
// checkTopicLease is scoped to a transaction, for single-transaction writes
// and the sweep: it reports TopicLeaseFree, TopicLeaseHeld (the caller
// rolls back and waits) or TopicLeaseAbandoned (an expired lease was
// abandoned in the caller's transaction; the caller proceeds). It is not a
// transaction of its own and is not spaced.
//
// # Test support
//
// The last section holds readers over a state directory, read-only: for
// testkit alone, never called by production code.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"os"
	"strconv"
	"time"
)

const (
	// TopicLeasePeriod is the default owner lease period: a lease expires
	// this long after its last renewal.
	TopicLeasePeriod = 30 * time.Second
	// TopicLeaseExpiryAheadFactor is the number of lease periods past which a
	// recorded expiry counts as expired (a clock stepped back).
	TopicLeaseExpiryAheadFactor = 2
	// topicLeaseIntervalDivisor derives the renewal and sweep intervals from
	// the period: a third of it.
	topicLeaseIntervalDivisor = 3
)

// TopicLeaseTTLEnvVar names the seam that replaces the owner lease period,
// and with it the renewal and sweep intervals derived from it, so
// subprocess tests can expire leases quickly. Unset or empty (the default)
// means the default period, TopicLeasePeriod.
//
// It is a whole number of milliseconds in base 10. A malformed value, zero,
// a negative number, or one too large for the expiry arithmetic counts as
// unset, as the RECALL_FAKE_* integer seams treat theirs: nothing is printed
// and the default applies. Each store reads it once, at Open. In process, expiry
// follows the store's Clock whatever the period.
const TopicLeaseTTLEnvVar = "RECALL_TOPIC_LEASE_TTL_MS"

// leaseTTLFromEnv reads the seam; zero when it is off.
func leaseTTLFromEnv() time.Duration {
	n, err := strconv.ParseInt(os.Getenv(TopicLeaseTTLEnvVar), 10, 64)
	if err != nil || n <= 0 || n > math.MaxInt64/int64(time.Millisecond)/(TopicLeaseExpiryAheadFactor+1) {
		return 0
	}
	return time.Duration(n) * time.Millisecond
}

// TopicLeasePeriod is the store's effective owner lease period: the seam's
// value, or the default.
func (s *Store) TopicLeasePeriod() time.Duration {
	if s.leaseTTL > 0 {
		return s.leaseTTL
	}
	return TopicLeasePeriod
}

// TopicLeaseRenewalInterval is how often a holder renews its lease, a third
// of the period. Renewal loops read it from here and never recompute it.
func (s *Store) TopicLeaseRenewalInterval() time.Duration {
	return s.TopicLeasePeriod() / topicLeaseIntervalDivisor
}

// TopicLeaseSweepInterval is how often serve's expired-lease sweep runs, a
// third of the period.
func (s *Store) TopicLeaseSweepInterval() time.Duration {
	return s.TopicLeasePeriod() / topicLeaseIntervalDivisor
}

// Errors the lease primitives return. None holds Topic data.
var (
	// ErrTopicLeaseHeld: another stage holds an unexpired lease of the
	// owner.
	ErrTopicLeaseHeld = errors.New("topic owner lease is held by another write")
	// ErrTopicLeaseLost: the holder's lease is expired, cleared or held by
	// another stage, or its stage is no longer staging.
	ErrTopicLeaseLost = errors.New("topic owner lease lost")
)

// TopicStageKind is the kind of a staged write (topic_stages.kind).
type TopicStageKind string

// The stage kinds.
const (
	TopicStageAdd      TopicStageKind = "add"
	TopicStageRemove   TopicStageKind = "remove"
	TopicStageMerge    TopicStageKind = "merge"
	TopicStageAliasAdd TopicStageKind = "alias_add"
)

func (k TopicStageKind) valid() bool {
	switch k {
	case TopicStageAdd, TopicStageRemove, TopicStageMerge, TopicStageAliasAdd:
		return true
	}
	return false
}

// TopicStageState is a stage's state (topic_stages.state).
type TopicStageState string

// The stage states.
const (
	TopicStageStaging   TopicStageState = "staging"
	TopicStagePublished TopicStageState = "published"
	TopicStageAbandoned TopicStageState = "abandoned"
)

// TopicLease is the holder token a take returns: it names the owner (by
// internal number, never exposed) and the stage that holds the lease. The
// zero value holds nothing.
type TopicLease struct {
	ownerID int64
	stageID int64
}

// StageID is the holder's stage, whose ids are never reused.
func (l TopicLease) StageID() int64 { return l.stageID }

// TopicLeaseState is what a lease read or check found.
type TopicLeaseState string

// The lease states. A read reports free, held or expired; a check reports
// free, held or abandoned.
const (
	// TopicLeaseFree: no lease.
	TopicLeaseFree TopicLeaseState = "free"
	// TopicLeaseHeld: an unexpired lease.
	TopicLeaseHeld TopicLeaseState = "held"
	// TopicLeaseExpired: an expired lease not yet abandoned (a read only).
	TopicLeaseExpired TopicLeaseState = "expired"
	// TopicLeaseAbandoned: an expired lease abandoned in the caller's
	// transaction (a check only).
	TopicLeaseAbandoned TopicLeaseState = "abandoned"
)

// The lease statements. Each applies the owner (its internal number) in the
// statement.
const (
	readOwnerLeaseSQL = `SELECT lease_stage_id, lease_expires_ms FROM topic_owners WHERE owner_id = ?`
	// confirmTopicLeaseSQL reads the lease and the holder's stage state in
	// one statement: no row means the stage is not this owner's.
	confirmTopicLeaseSQL = `
		SELECT o.lease_stage_id, o.lease_expires_ms, s.state
		FROM topic_owners o JOIN topic_stages s ON s.stage_id = ? AND s.owner_id = o.owner_id
		WHERE o.owner_id = ?`
	insertTopicStageSQL = `INSERT INTO topic_stages (owner_id, kind) VALUES (?, ?)`
	setTopicLeaseSQL    = `UPDATE topic_owners SET lease_stage_id = ?, lease_expires_ms = ? WHERE owner_id = ?`
	renewTopicLeaseSQL  = `UPDATE topic_owners SET lease_expires_ms = ? WHERE owner_id = ? AND lease_stage_id = ?`
	clearTopicLeaseSQL  = `UPDATE topic_owners SET lease_stage_id = NULL, lease_expires_ms = NULL WHERE owner_id = ? AND lease_stage_id = ?`
	// readLeaseStageSQL reads the stage an abandonment acts on.
	readLeaseStageSQL = `SELECT kind, topic_id FROM topic_stages WHERE stage_id = ? AND owner_id = ?`
	// abandonTopicStageSQL records a still-staging stage abandoned.
	abandonTopicStageSQL = `UPDATE topic_stages SET state = 'abandoned' WHERE stage_id = ? AND owner_id = ? AND state = 'staging'`
	// deleteStagedTopicKeysSQL frees the keys of a Topic that is still
	// staged (args: topic, owner, topic, owner).
	deleteStagedTopicKeysSQL = `
		DELETE FROM topic_keys WHERE topic_id = ? AND owner_id = ?
		AND EXISTS (SELECT 1 FROM topics WHERE topic_id = ? AND owner_id = ? AND state = 'staged')`
	// deleteStagedTopicSQL records a still-staged Topic deleted.
	deleteStagedTopicSQL = `UPDATE topics SET state = 'deleted' WHERE topic_id = ? AND owner_id = ? AND state = 'staged'`
)

// leaseExpiryMs is the expiry recorded one period after now, rounded up to
// the millisecond so a lease is never shorter than its period.
func leaseExpiryMs(now time.Time, period time.Duration) int64 {
	t := now.Add(period)
	ms := t.UnixMilli()
	if time.UnixMilli(ms).Before(t) {
		ms++
	}
	return ms
}

// leaseExpired is the expiry rule: at or before now, or more than
// TopicLeaseExpiryAheadFactor periods after it.
func leaseExpired(expiresMs int64, now time.Time, period time.Duration) bool {
	nowMs := now.UnixMilli()
	return expiresMs <= nowMs || expiresMs > nowMs+TopicLeaseExpiryAheadFactor*period.Milliseconds()
}

// TakeTopicLease takes owner's write lease and records a new stage of the
// given kind as staging, creating the owner record and its indexes when the
// owner has none. An expired lease it finds is abandoned first. It returns
// ErrTopicLeaseHeld, changing nothing, while another stage holds an
// unexpired lease. A take is a spaced batch transaction (TopicTxLease).
func (s *Store) TakeTopicLease(ctx context.Context, owner string, kind TopicStageKind) (TopicLease, error) {
	if !kind.valid() {
		return TopicLease{}, errors.New("store.TakeTopicLease: unknown stage kind")
	}
	var lease TopicLease
	_, err := s.runTopicTx(ctx, TopicTxLease, func(t *topicTx) error {
		rec, _, err := t.getOrCreateTopicOwner(ctx, owner)
		if err != nil {
			return err
		}
		state, err := s.checkTopicLeaseRec(ctx, t, rec)
		if err != nil {
			return err
		}
		if state == TopicLeaseHeld {
			return ErrTopicLeaseHeld
		}
		if _, err := t.execBookkeeping(ctx, TopicBookStage, TopicStmtInsert,
			insertTopicStageSQL, rec.OwnerID, string(kind)); err != nil {
			return fmt.Errorf("record stage: %w", err)
		}
		lease = TopicLease{ownerID: rec.OwnerID, stageID: t.lastInsertID}
		if _, err := t.execBookkeeping(ctx, TopicBookLease, TopicStmtUpdate,
			setTopicLeaseSQL, lease.stageID, leaseExpiryMs(s.now(), s.TopicLeasePeriod()), rec.OwnerID); err != nil {
			return fmt.Errorf("set lease: %w", err)
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, ErrTopicLeaseHeld) {
			return TopicLease{}, err
		}
		return TopicLease{}, fmt.Errorf("store.TakeTopicLease: %w", err)
	}
	return lease, nil
}

// RenewTopicLease confirms the lease and extends its expiry to one period
// after now, in one spaced batch transaction (TopicTxRenewal). It returns
// ErrTopicLeaseLost when the lease is no longer the holder's.
func (s *Store) RenewTopicLease(ctx context.Context, lease TopicLease) error {
	_, err := s.runTopicTx(ctx, TopicTxRenewal, func(t *topicTx) error {
		return s.confirmAndRenewTopicLease(ctx, t, lease)
	})
	if err != nil {
		if errors.Is(err, ErrTopicLeaseLost) {
			return err
		}
		return fmt.Errorf("store.RenewTopicLease: %w", err)
	}
	return nil
}

// ReleaseTopicLease abandons the holder's stage (abandonTopicLease): it
// records the stage abandoned, frees the key rows of an add's still-staged
// Topic and records that Topic deleted, and clears the lease, in one
// transaction that is not spaced (TopicTxRelease). It changes only the
// holder's own stage, its still-staged Topic and its own lease, so a holder
// whose lease was lost, or a release after publish, changes nothing and gets
// no error.
func (s *Store) ReleaseTopicLease(ctx context.Context, lease TopicLease) error {
	_, err := s.runTopicTx(ctx, TopicTxRelease, func(t *topicTx) error {
		return abandonTopicLease(ctx, t, lease.ownerID, lease.stageID)
	})
	if err != nil {
		return fmt.Errorf("store.ReleaseTopicLease: %w", err)
	}
	return nil
}

// TopicLeasePollInterval is how often a waiting write re-reads its owner's
// lease (SR-8.3).
const TopicLeasePollInterval = 100 * time.Millisecond

// RetryTopicWrite is the one waiting mechanism of every Topic write of an
// owner. It runs fn, a write that checks owner's lease in its own
// transaction; when fn returns an error wrapping ErrTopicLeaseHeld (the
// transaction rolled back, having changed nothing) it waits, holding no
// transaction, until the lease is no longer held, then runs fn again, and so
// on without a time limit. Any other result, nil included, is returned as is.
// A done ctx ends the wait with its error. See the file comment, "Waiting".
func (s *Store) RetryTopicWrite(ctx context.Context, owner string, fn func() error) error {
	for {
		err := fn()
		if !errors.Is(err, ErrTopicLeaseHeld) {
			return err
		}
		if err := s.waitTopicLease(ctx, owner); err != nil {
			return err
		}
	}
}

// waitTopicLease polls owner's lease in read snapshots every
// TopicLeasePollInterval until it is not held (free, or expired and so
// abandoned by the retrying write).
func (s *Store) waitTopicLease(ctx context.Context, owner string) error {
	for {
		state, err := s.ReadTopicLease(ctx, owner)
		if err != nil {
			return err
		}
		if state != TopicLeaseHeld {
			return nil
		}
		if err := s.sleep(ctx, TopicLeasePollInterval); err != nil {
			return fmt.Errorf("store: wait for topic owner lease: %w", err)
		}
	}
}

// ReadTopicLease reads owner's lease state in one read snapshot, taking no
// write lock, for a waiter: free (including an owner with no record), held,
// or expired (not yet abandoned).
func (s *Store) ReadTopicLease(ctx context.Context, owner string) (TopicLeaseState, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return "", fmt.Errorf("store.ReadTopicLease: begin read tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	rec, found, err := lookupTopicOwner(ctx, tx, owner)
	if err != nil {
		return "", fmt.Errorf("store.ReadTopicLease: %w", err)
	}
	if !found || !rec.LeaseStageID.Valid {
		return TopicLeaseFree, nil
	}
	if leaseExpired(rec.LeaseExpiresMs.Int64, s.now(), s.TopicLeasePeriod()) {
		return TopicLeaseExpired, nil
	}
	return TopicLeaseHeld, nil
}

// confirmTopicLease confirms, in t, that lease is still the owner's lease,
// unexpired, and that its stage is still staging; else ErrTopicLeaseLost.
func (s *Store) confirmTopicLease(ctx context.Context, t *topicTx, lease TopicLease) error {
	var holder, expires sql.NullInt64
	var state string
	err := t.QueryRowContext(ctx, confirmTopicLeaseSQL, lease.stageID, lease.ownerID).Scan(&holder, &expires, &state)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrTopicLeaseLost
	}
	if err != nil {
		return fmt.Errorf("confirm lease: %w", err)
	}
	if !holder.Valid || holder.Int64 != lease.stageID || !expires.Valid ||
		state != string(TopicStageStaging) || leaseExpired(expires.Int64, s.now(), s.TopicLeasePeriod()) {
		return ErrTopicLeaseLost
	}
	return nil
}

// confirmAndRenewTopicLease confirms the lease and extends its expiry to
// one period after now, in t: for a staging or publish transaction.
func (s *Store) confirmAndRenewTopicLease(ctx context.Context, t *topicTx, lease TopicLease) error {
	if err := s.confirmTopicLease(ctx, t, lease); err != nil {
		return err
	}
	if _, err := t.execBookkeeping(ctx, TopicBookLease, TopicStmtUpdate,
		renewTopicLeaseSQL, leaseExpiryMs(s.now(), s.TopicLeasePeriod()), lease.ownerID, lease.stageID); err != nil {
		return fmt.Errorf("renew lease: %w", err)
	}
	return nil
}

// clearTopicLease clears the holder's lease in t (a publish does this in its
// own visible commit). It clears nothing another stage holds.
func clearTopicLease(ctx context.Context, t *topicTx, lease TopicLease) error {
	if _, err := t.execBookkeeping(ctx, TopicBookLease, TopicStmtUpdate,
		clearTopicLeaseSQL, lease.ownerID, lease.stageID); err != nil {
		return fmt.Errorf("clear lease: %w", err)
	}
	return nil
}

// checkTopicLease reports owner's lease in t: TopicLeaseFree,
// TopicLeaseHeld (the caller rolls back and waits) or TopicLeaseAbandoned
// (an expired lease was abandoned in t; the caller proceeds). ownerID is the
// owner's internal number.
func (s *Store) checkTopicLease(ctx context.Context, t *topicTx, ownerID int64) (TopicLeaseState, error) {
	var rec topicOwnerRecord
	rec.OwnerID = ownerID
	if err := t.QueryRowContext(ctx, readOwnerLeaseSQL, ownerID).Scan(&rec.LeaseStageID, &rec.LeaseExpiresMs); err != nil {
		return "", fmt.Errorf("read lease: %w", err)
	}
	return s.checkTopicLeaseRec(ctx, t, rec)
}

// checkTopicLeaseRec is checkTopicLease over an owner record already read
// in t.
func (s *Store) checkTopicLeaseRec(ctx context.Context, t *topicTx, rec topicOwnerRecord) (TopicLeaseState, error) {
	if !rec.LeaseStageID.Valid {
		return TopicLeaseFree, nil
	}
	if !leaseExpired(rec.LeaseExpiresMs.Int64, s.now(), s.TopicLeasePeriod()) {
		return TopicLeaseHeld, nil
	}
	if err := abandonTopicLease(ctx, t, rec.OwnerID, rec.LeaseStageID.Int64); err != nil {
		return "", err
	}
	return TopicLeaseAbandoned, nil
}

// abandonTopicLease abandons the stage stageID of the owner, in t, and clears
// the owner's lease when stageID holds it. The caller is either the holder
// (a release) or has judged the lease expired (a take or check); every
// statement is guarded by the owner and the stage and Topic states, so
// nothing published, and no other stage's lease, is touched.
func abandonTopicLease(ctx context.Context, t *topicTx, ownerID, stageID int64) error {
	var kind string
	var topic sql.NullInt64
	err := t.QueryRowContext(ctx, readLeaseStageSQL, stageID, ownerID).Scan(&kind, &topic)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("read stage: %w", err)
	}
	if _, err := t.execBookkeeping(ctx, TopicBookStage, TopicStmtUpdate,
		abandonTopicStageSQL, stageID, ownerID); err != nil {
		return fmt.Errorf("abandon stage: %w", err)
	}
	if kind == string(TopicStageAdd) && topic.Valid {
		if _, err := t.execBookkeeping(ctx, TopicBookKey, TopicStmtDelete,
			deleteStagedTopicKeysSQL, topic.Int64, ownerID, topic.Int64, ownerID); err != nil {
			return fmt.Errorf("free abandoned topic keys: %w", err)
		}
		if _, err := t.execBookkeeping(ctx, TopicBookTopic, TopicStmtUpdate,
			deleteStagedTopicSQL, topic.Int64, ownerID); err != nil {
			return fmt.Errorf("delete abandoned topic: %w", err)
		}
	}
	return clearTopicLease(ctx, t, TopicLease{ownerID: ownerID, stageID: stageID})
}

// Test support: read-only readers over a state directory. They are used
// only by testkit (testkit/topic_state.go), never by production code. They
// open the existing database read-only (withReadOnlyDB), so they never
// write, create or migrate it and never take or wait on the write lock; a
// missing database, or one older than the Topic tables, reads as nothing
// staged and no lease. They span owners and return no owner, key, alias,
// value or cursor text.

// TopicStageRecord is one stage as the test-support reader returns it.
type TopicStageRecord struct {
	StageID int64
	Kind    TopicStageKind
	State   TopicStageState
}

const (
	readTopicStagesSQL      = `SELECT stage_id, kind, state FROM topic_stages ORDER BY stage_id`
	anyStagingTopicStageSQL = `SELECT EXISTS (SELECT 1 FROM topic_stages WHERE state = 'staging')`
	// anyUnexpiredTopicLeaseSQL applies the expiry rule's bounds (args: now
	// ms, now ms plus TopicLeaseExpiryAheadFactor periods).
	anyUnexpiredTopicLeaseSQL = `
		SELECT EXISTS (SELECT 1 FROM topic_owners
		WHERE lease_expires_ms IS NOT NULL AND lease_expires_ms > ? AND lease_expires_ms <= ?)`
)

// ReadTopicStages returns every stage's id, kind and state, in id order,
// from the database of stateDir. Test support.
func ReadTopicStages(ctx context.Context, stateDir string) ([]TopicStageRecord, error) {
	out := []TopicStageRecord{}
	_, err := withReadOnlyDB(ctx, stateDir, func(ctx context.Context, db *sql.DB, version int) error {
		if version < topicSchemaVersion {
			return nil
		}
		rows, err := db.QueryContext(ctx, readTopicStagesSQL)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var r TopicStageRecord
			if err := rows.Scan(&r.StageID, &r.Kind, &r.State); err != nil {
				return fmt.Errorf("scan: %w", err)
			}
			out = append(out, r)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, fmt.Errorf("store.ReadTopicStages: %w", err)
	}
	return out, nil
}

// AnyTopicStageStaging reports whether any owner has a stage in staging, in
// the database of stateDir. Test support.
func AnyTopicStageStaging(ctx context.Context, stateDir string) (bool, error) {
	return readTopicExists(ctx, stateDir, "store.AnyTopicStageStaging", anyStagingTopicStageSQL)
}

// AnyTopicLeaseUnexpired reports whether any owner holds a lease that is
// unexpired at now by the expiry rule (leaseExpired), in the database of
// stateDir. period is the lease period the rule's two-periods bound uses;
// zero or negative means the period this process's seam gives
// (TopicLeaseTTLEnvVar), else TopicLeasePeriod. Test support.
func AnyTopicLeaseUnexpired(ctx context.Context, stateDir string, now time.Time, period time.Duration) (bool, error) {
	if period <= 0 {
		period = leaseTTLFromEnv()
	}
	if period <= 0 {
		period = TopicLeasePeriod
	}
	nowMs := now.UnixMilli()
	return readTopicExists(ctx, stateDir, "store.AnyTopicLeaseUnexpired", anyUnexpiredTopicLeaseSQL,
		nowMs, nowMs+TopicLeaseExpiryAheadFactor*period.Milliseconds())
}

// readTopicExists runs a one-value EXISTS query read-only; false when there
// is no database or no Topic tables.
func readTopicExists(ctx context.Context, stateDir, name, query string, args ...any) (bool, error) {
	var exists bool
	_, err := withReadOnlyDB(ctx, stateDir, func(ctx context.Context, db *sql.DB, version int) error {
		if version < topicSchemaVersion {
			return nil
		}
		return db.QueryRowContext(ctx, query, args...).Scan(&exists)
	})
	if err != nil {
		return false, fmt.Errorf("%s: %w", name, err)
	}
	return exists, nil
}
