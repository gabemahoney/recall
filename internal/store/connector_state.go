package store

// Connector state on the 008 tables:
// conversations, per-conversation ingest state, memberships with their
// snapshot state, and per-instance connector health.
//
// Values from closed sets (conversation kinds, error classes, health
// states) are validated by the caller (internal/core), as the 008
// header records; the store persists them verbatim. Credential reports
// (022), including their closed state set, are validated here in the store.
//
// Nothing here deletes a conversation or a membership.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/gabemahoney/recall/internal/ident"
)

// ---------------------------------------------------------------------
// Conversations
// ---------------------------------------------------------------------

// ConversationDescriptor is a conversation as a connector reports it.
type ConversationDescriptor struct {
	Instance string
	NativeID string
	// Name is optional: empty keeps the stored name (unknown).
	Name string
	// Kind is required; the caller validates it.
	Kind string
}

// Conversation is a stored conversation.
type Conversation struct {
	// Ref is the conversation reference `<instance>:<native-id>`.
	Ref      string
	Instance string
	NativeID string
	// Name is the current name; empty means unknown.
	Name     string
	Kind     string
	Included bool
}

// UpsertConversation creates or updates a conversation. Kind is
// latest-wins; a non-empty Name is latest-wins and an empty one keeps
// the stored name. The included flag of an existing row is unchanged;
// a new row starts not included.
func (s *Store) UpsertConversation(ctx context.Context, d ConversationDescriptor) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store.UpsertConversation: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := upsertConversationTx(ctx, tx, d, false); err != nil {
		return fmt.Errorf("store.UpsertConversation: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("store.UpsertConversation: commit: %w", err)
	}
	return nil
}

// SyncIncludedConversations makes the listed conversations exactly the
// instance's included set, in one transaction: every listed
// descriptor is upserted (as UpsertConversation) and included, and
// every other conversation of the instance is no longer included. No
// row is deleted. Every descriptor must belong to instance.
func (s *Store) SyncIncludedConversations(ctx context.Context, instance string, ds []ConversationDescriptor) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store.SyncIncludedConversations: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx,
		`UPDATE conversations SET included = 0 WHERE instance = ? AND included = 1`, instance,
	); err != nil {
		return fmt.Errorf("store.SyncIncludedConversations: clear included: %w", err)
	}
	for _, d := range ds {
		if d.Instance != instance {
			return fmt.Errorf("store.SyncIncludedConversations: descriptor belongs to another instance")
		}
		if _, err := upsertConversationTx(ctx, tx, d, true); err != nil {
			return fmt.Errorf("store.SyncIncludedConversations: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("store.SyncIncludedConversations: commit: %w", err)
	}
	return nil
}

// GetConversation reads one conversation. ErrNotFound when absent.
func (s *Store) GetConversation(ctx context.Context, ref string) (Conversation, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT ref, instance, native_id, current_name, kind, included
		FROM conversations WHERE ref = ?`, ref)
	c, err := scanConversation(row)
	if errors.Is(err, sql.ErrNoRows) {
		return Conversation{}, ErrNotFound
	}
	if err != nil {
		return Conversation{}, fmt.Errorf("store.GetConversation: %w", err)
	}
	return c, nil
}

// ListConversations returns every conversation of an instance,
// included or not, ordered by reference ascending (bytewise).
func (s *Store) ListConversations(ctx context.Context, instance string) ([]Conversation, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT ref, instance, native_id, current_name, kind, included
		FROM conversations WHERE instance = ? ORDER BY ref ASC`, instance)
	if err != nil {
		return nil, fmt.Errorf("store.ListConversations: %w", err)
	}
	defer rows.Close()
	out := make([]Conversation, 0)
	for rows.Next() {
		c, err := scanConversation(rows)
		if err != nil {
			return nil, fmt.Errorf("store.ListConversations: scan: %w", err)
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store.ListConversations: rows: %w", err)
	}
	return out, nil
}

func scanConversation(r rowScanner) (Conversation, error) {
	var (
		c        Conversation
		name     sql.NullString
		included int64
	)
	if err := r.Scan(&c.Ref, &c.Instance, &c.NativeID, &name, &c.Kind, &included); err != nil {
		return Conversation{}, err
	}
	c.Name = name.String
	c.Included = included != 0
	return c, nil
}

// upsertConversationTx validates the reference and upserts. When
// include is true the row is included as well.
func upsertConversationTx(ctx context.Context, tx *sql.Tx, d ConversationDescriptor, include bool) (string, error) {
	ref, err := ident.ConversationRef(d.Instance, d.NativeID)
	if err != nil {
		return "", fmt.Errorf("conversation reference: %w", err)
	}
	if d.Kind == "" {
		return "", fmt.Errorf("conversation kind is required")
	}
	q := `
		INSERT INTO conversations (ref, instance, native_id, current_name, kind, included)
		VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT(ref) DO UPDATE SET
			current_name = COALESCE(excluded.current_name, conversations.current_name),
			kind = excluded.kind`
	if include {
		q += `,
			included = 1`
	}
	if _, err := tx.ExecContext(ctx, q,
		ref, d.Instance, d.NativeID, nullString(d.Name), d.Kind, boolInt(include),
	); err != nil {
		return "", fmt.Errorf("upsert conversation: %w", err)
	}
	return ref, nil
}

// ---------------------------------------------------------------------
// Per-conversation ingest state
// ---------------------------------------------------------------------

// IngestState is one conversation's ingest state.
type IngestState struct {
	ConversationRef string
	// Cursor is the connector's opaque position; empty means none yet
	// (the start of the conversation's history).
	Cursor string
	// BackfillComplete reports that the conversation's backfill has
	// reached the present; it then only polls.
	BackfillComplete bool
	// LastSuccessfulSyncAt is zero when the conversation never synced.
	LastSuccessfulSyncAt time.Time
	// LastErrorClass is the class of the last failed sync, or empty.
	LastErrorClass string
	// FetchedCount is the number of distinct messages fetched and not
	// since seen deleted.
	FetchedCount int64
}

// GetIngestState reads one conversation's ingest state. ErrNotFound
// when the conversation has none yet (no stored state: it starts a
// full-history backfill).
func (s *Store) GetIngestState(ctx context.Context, ref string) (IngestState, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT conversation_ref, cursor, backfill_complete, last_successful_sync_at,
		       last_error_class, fetched_count
		FROM conversation_ingest_state WHERE conversation_ref = ?`, ref)
	st, err := scanIngestState(row)
	if errors.Is(err, sql.ErrNoRows) {
		return IngestState{}, ErrNotFound
	}
	if err != nil {
		return IngestState{}, fmt.Errorf("store.GetIngestState: %w", err)
	}
	return st, nil
}

// ListIngestStates returns the ingest state of every conversation of
// an instance that has one, ordered by reference ascending.
func (s *Store) ListIngestStates(ctx context.Context, instance string) ([]IngestState, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT st.conversation_ref, st.cursor, st.backfill_complete, st.last_successful_sync_at,
		       st.last_error_class, st.fetched_count
		FROM conversation_ingest_state st
		JOIN conversations c ON c.ref = st.conversation_ref
		WHERE c.instance = ?
		ORDER BY st.conversation_ref ASC`, instance)
	if err != nil {
		return nil, fmt.Errorf("store.ListIngestStates: %w", err)
	}
	defer rows.Close()
	out := make([]IngestState, 0)
	for rows.Next() {
		st, err := scanIngestState(rows)
		if err != nil {
			return nil, fmt.Errorf("store.ListIngestStates: scan: %w", err)
		}
		out = append(out, st)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store.ListIngestStates: rows: %w", err)
	}
	return out, nil
}

func scanIngestState(r rowScanner) (IngestState, error) {
	var (
		st       IngestState
		cursor   sql.NullString
		complete int64
		syncedAt sql.NullInt64
		class    sql.NullString
	)
	if err := r.Scan(&st.ConversationRef, &cursor, &complete, &syncedAt, &class, &st.FetchedCount); err != nil {
		return IngestState{}, err
	}
	st.Cursor = cursor.String
	st.BackfillComplete = complete != 0
	if syncedAt.Valid {
		st.LastSuccessfulSyncAt = time.Unix(syncedAt.Int64, 0).UTC()
	}
	st.LastErrorClass = class.String
	return st, nil
}

// RecordIngestProgress records a successful sync step for a
// conversation: the new cursor, the backfill state, the sync time, and
// no error. Backfill never goes back from complete to in progress.
func (s *Store) RecordIngestProgress(ctx context.Context, ref, cursor string, backfillComplete bool, at time.Time) error {
	if at.IsZero() {
		at = s.now()
	}
	if err := recordIngestProgressTx(ctx, s.db, ref, cursor, backfillComplete, at); err != nil {
		return fmt.Errorf("store.RecordIngestProgress: %w", err)
	}
	return nil
}

// recordIngestProgressTx is RecordIngestProgress's statement, on a
// handle or inside a caller's transaction (RecordIngestPage).
func recordIngestProgressTx(ctx context.Context, x sqlExecutor, ref, cursor string, backfillComplete bool, at time.Time) error {
	_, err := x.ExecContext(ctx, `
		INSERT INTO conversation_ingest_state
			(conversation_ref, cursor, backfill_complete, last_successful_sync_at, last_error_class)
		VALUES (?, ?, ?, ?, NULL)
		ON CONFLICT(conversation_ref) DO UPDATE SET
			cursor = excluded.cursor,
			backfill_complete = MAX(conversation_ingest_state.backfill_complete, excluded.backfill_complete),
			last_successful_sync_at = excluded.last_successful_sync_at,
			last_error_class = NULL`,
		ref, nullString(cursor), boolInt(backfillComplete), at.Unix(),
	)
	return err
}

// RecordIngestError records a failed sync step for a conversation:
// the error class. The cursor, backfill state and last successful sync
// are unchanged.
func (s *Store) RecordIngestError(ctx context.Context, ref, class string) error {
	if class == "" {
		return fmt.Errorf("store.RecordIngestError: error class is required")
	}
	if _, err := s.db.ExecContext(ctx, `
		INSERT INTO conversation_ingest_state (conversation_ref, last_error_class)
		VALUES (?, ?)
		ON CONFLICT(conversation_ref) DO UPDATE SET last_error_class = excluded.last_error_class`,
		ref, class,
	); err != nil {
		return fmt.Errorf("store.RecordIngestError: %w", err)
	}
	return nil
}

// AdjustFetchedCount adds delta to a conversation's fetched count,
// never taking it below zero. The connector message path adjusts the
// count inside its own item transactions; this is the standalone form.
func (s *Store) AdjustFetchedCount(ctx context.Context, ref string, delta int64) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store.AdjustFetchedCount: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if err := adjustFetchedCountTx(ctx, tx, ref, delta); err != nil {
		return fmt.Errorf("store.AdjustFetchedCount: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("store.AdjustFetchedCount: commit: %w", err)
	}
	return nil
}

func adjustFetchedCountTx(ctx context.Context, tx *sql.Tx, ref string, delta int64) error {
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO conversation_ingest_state (conversation_ref, fetched_count)
		VALUES (?, MAX(0, ?))
		ON CONFLICT(conversation_ref) DO UPDATE SET
			fetched_count = MAX(0, conversation_ingest_state.fetched_count + ?)`,
		ref, delta, delta,
	); err != nil {
		return fmt.Errorf("adjust fetched count: %w", err)
	}
	return nil
}

// ---------------------------------------------------------------------
// Memberships and snapshots
// ---------------------------------------------------------------------

// MembershipInput is one membership report for a conversation, in
// poster IDs.
type MembershipInput struct {
	// Members are the listed current members. A member's poster is
	// created if absent.
	Members []string
	// Complete reports whether Members is the full current set.
	Complete bool
	// NonMembers are posters the source confirms are not members
	// (incomplete reports). No poster is created for them.
	NonMembers []string
}

// MembershipChange is what one applied report changed.
type MembershipChange struct {
	// Joined are the members that became current (new rows included),
	// in report order.
	Joined []string
	// Left are the posters that stopped being current, ascending.
	Left []string
	// CreatedPosters are the posters the report created, in report
	// order.
	CreatedPosters []string
}

// Membership is one stored membership row.
type Membership struct {
	Instance        string
	ConversationRef string
	PosterID        string
	FirstSeen       time.Time
	LastSeen        time.Time
	IsCurrent       bool
}

// MembershipSnapshot is a conversation's snapshot state.
type MembershipSnapshot struct {
	ConversationRef string
	// LastSuccessfulAt is zero when no snapshot ever succeeded.
	LastSuccessfulAt time.Time
	// Complete is the completeness of the last successful snapshot;
	// meaningful only when LastSuccessfulAt is set.
	Complete       bool
	LastAttemptAt  time.Time
	LastAttemptOK  bool
	LastErrorClass string
}

// ApplyMembershipReport applies one successful membership report for
// a conversation in one transaction:
//
//   - every listed member is current afterwards: a new member gets a
//     row (first and last seen at), a known one gets last seen bumped;
//   - every other row of the conversation is not current afterwards,
//     whether the report is complete or not. For an incomplete report
//     a poster neither listed nor confirmed absent is unknown, and an
//     unknown poster is never current (008 header; readers take
//     is_current = 1 as "listed by the last applied report");
//     confirmed non-members are a subset of that. No row is deleted;
//     a leaver keeps its row with is_current = 0;
//   - the snapshot records a successful attempt at `at` with the
//     report's completeness.
//
// Every poster ID must belong to the conversation's instance.
func (s *Store) ApplyMembershipReport(ctx context.Context, ref string, in MembershipInput, at time.Time) (MembershipChange, error) {
	return s.applyMembership(ctx, "store.ApplyMembershipReport", ref, in, "", at)
}

// ApplyPartialMembershipReport applies a membership report the source
// produced before its read failed, in one transaction: the rows change
// exactly as for ApplyMembershipReport, but the snapshot records a
// failed attempt at `at` with class (as RecordMembershipFailure does),
// so the last successful snapshot time and its completeness are kept.
// class is required.
func (s *Store) ApplyPartialMembershipReport(ctx context.Context, ref string, in MembershipInput, class string, at time.Time) (MembershipChange, error) {
	if class == "" {
		return MembershipChange{}, fmt.Errorf("store.ApplyPartialMembershipReport: error class is required")
	}
	return s.applyMembership(ctx, "store.ApplyPartialMembershipReport", ref, in, class, at)
}

// applyMembership applies the rows of a membership report and records
// the attempt: successful when failClass is empty, otherwise failed
// with failClass.
func (s *Store) applyMembership(ctx context.Context, op, ref string, in MembershipInput, failClass string, at time.Time) (MembershipChange, error) {
	if at.IsZero() {
		at = s.now()
	}
	conv, err := ident.ParseConversationRef(ref)
	if err != nil {
		return MembershipChange{}, fmt.Errorf("%s: conversation reference: %w", op, err)
	}
	for _, list := range [][]string{in.Members, in.NonMembers} {
		for _, pid := range list {
			p, err := ident.ParsePosterID(pid)
			if err != nil {
				return MembershipChange{}, fmt.Errorf("%s: poster ID: %w", op, err)
			}
			if p.Instance != conv.Instance {
				return MembershipChange{}, fmt.Errorf("%s: poster belongs to another instance", op)
			}
		}
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return MembershipChange{}, fmt.Errorf("%s: begin: %w", op, err)
	}
	defer func() { _ = tx.Rollback() }()

	var ch MembershipChange
	unix := at.Unix()
	listed := make(map[string]struct{}, len(in.Members))
	for _, pid := range in.Members {
		if _, dup := listed[pid]; dup {
			continue
		}
		listed[pid] = struct{}{}
		created, err := ensurePosterTx(ctx, tx, pid)
		if err != nil {
			return MembershipChange{}, fmt.Errorf("%s: %w", op, err)
		}
		if created {
			ch.CreatedPosters = append(ch.CreatedPosters, pid)
		}
		var wasCurrent sql.NullInt64
		err = tx.QueryRowContext(ctx, `
			SELECT is_current FROM memberships WHERE conversation_ref = ? AND poster_id = ?`,
			ref, pid).Scan(&wasCurrent)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return MembershipChange{}, fmt.Errorf("%s: read membership: %w", op, err)
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO memberships (instance, conversation_ref, poster_id, first_seen, last_seen, is_current)
			VALUES (?, ?, ?, ?, ?, 1)
			ON CONFLICT(conversation_ref, poster_id) DO UPDATE SET
				last_seen = excluded.last_seen,
				is_current = 1`,
			conv.Instance, ref, pid, unix, unix,
		); err != nil {
			return MembershipChange{}, fmt.Errorf("%s: upsert membership: %w", op, err)
		}
		if !wasCurrent.Valid || wasCurrent.Int64 == 0 {
			ch.Joined = append(ch.Joined, pid)
		}
	}

	rows, err := tx.QueryContext(ctx, `
		SELECT poster_id FROM memberships
		WHERE conversation_ref = ? AND is_current = 1
		ORDER BY poster_id ASC`, ref)
	if err != nil {
		return MembershipChange{}, fmt.Errorf("%s: read current: %w", op, err)
	}
	var leaving []string
	for rows.Next() {
		var pid string
		if err := rows.Scan(&pid); err != nil {
			rows.Close()
			return MembershipChange{}, fmt.Errorf("%s: scan current: %w", op, err)
		}
		if _, ok := listed[pid]; !ok {
			leaving = append(leaving, pid)
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return MembershipChange{}, fmt.Errorf("%s: current rows: %w", op, err)
	}
	rows.Close()
	for _, pid := range leaving {
		if _, err := tx.ExecContext(ctx, `
			UPDATE memberships SET is_current = 0
			WHERE conversation_ref = ? AND poster_id = ?`, ref, pid,
		); err != nil {
			return MembershipChange{}, fmt.Errorf("%s: clear current: %w", op, err)
		}
	}
	ch.Left = leaving

	if failClass == "" {
		_, err = tx.ExecContext(ctx, `
			INSERT INTO membership_snapshots
				(conversation_ref, last_successful_at, complete, last_attempt_at, last_attempt_ok, last_error_class)
			VALUES (?, ?, ?, ?, 1, NULL)
			ON CONFLICT(conversation_ref) DO UPDATE SET
				last_successful_at = excluded.last_successful_at,
				complete = excluded.complete,
				last_attempt_at = excluded.last_attempt_at,
				last_attempt_ok = 1,
				last_error_class = NULL`,
			ref, unix, boolInt(in.Complete), unix)
	} else {
		err = recordMembershipFailureTx(ctx, tx, ref, failClass, unix)
	}
	if err != nil {
		return MembershipChange{}, fmt.Errorf("%s: snapshot: %w", op, err)
	}
	if err := tx.Commit(); err != nil {
		return MembershipChange{}, fmt.Errorf("%s: commit: %w", op, err)
	}
	return ch, nil
}

// RecordMembershipFailure records a failed snapshot attempt for a
// conversation: membership rows are unchanged, the attempt time and
// error class are recorded, and the last successful snapshot (time and
// completeness) is kept.
func (s *Store) RecordMembershipFailure(ctx context.Context, ref, class string, at time.Time) error {
	if class == "" {
		return fmt.Errorf("store.RecordMembershipFailure: error class is required")
	}
	if at.IsZero() {
		at = s.now()
	}
	if err := recordMembershipFailureTx(ctx, s.db, ref, class, at.Unix()); err != nil {
		return fmt.Errorf("store.RecordMembershipFailure: %w", err)
	}
	return nil
}

// recordMembershipFailureTx records a failed snapshot attempt at unix
// seconds, keeping the last successful snapshot (time and
// completeness).
func recordMembershipFailureTx(ctx context.Context, x sqlExecutor, ref, class string, unix int64) error {
	if _, err := x.ExecContext(ctx, `
		INSERT INTO membership_snapshots
			(conversation_ref, last_successful_at, complete, last_attempt_at, last_attempt_ok, last_error_class)
		VALUES (?, NULL, NULL, ?, 0, ?)
		ON CONFLICT(conversation_ref) DO UPDATE SET
			last_attempt_at = excluded.last_attempt_at,
			last_attempt_ok = 0,
			last_error_class = excluded.last_error_class`,
		ref, unix, class,
	); err != nil {
		return fmt.Errorf("record failed snapshot: %w", err)
	}
	return nil
}

// GetMembershipSnapshot reads a conversation's snapshot state.
// ErrNotFound when no snapshot was ever attempted.
func (s *Store) GetMembershipSnapshot(ctx context.Context, ref string) (MembershipSnapshot, error) {
	var (
		snap          MembershipSnapshot
		successfulAt  sql.NullInt64
		complete      sql.NullInt64
		attemptAt, ok int64
		class         sql.NullString
	)
	err := s.db.QueryRowContext(ctx, `
		SELECT conversation_ref, last_successful_at, complete, last_attempt_at, last_attempt_ok, last_error_class
		FROM membership_snapshots WHERE conversation_ref = ?`, ref,
	).Scan(&snap.ConversationRef, &successfulAt, &complete, &attemptAt, &ok, &class)
	if errors.Is(err, sql.ErrNoRows) {
		return MembershipSnapshot{}, ErrNotFound
	}
	if err != nil {
		return MembershipSnapshot{}, fmt.Errorf("store.GetMembershipSnapshot: %w", err)
	}
	if successfulAt.Valid {
		snap.LastSuccessfulAt = time.Unix(successfulAt.Int64, 0).UTC()
	}
	snap.Complete = complete.Valid && complete.Int64 != 0
	snap.LastAttemptAt = time.Unix(attemptAt, 0).UTC()
	snap.LastAttemptOK = ok != 0
	snap.LastErrorClass = class.String
	return snap, nil
}

// ListConversationMemberships returns every membership row of a
// conversation, current or not, ordered by poster ID ascending.
func (s *Store) ListConversationMemberships(ctx context.Context, ref string) ([]Membership, error) {
	return s.listMemberships(ctx, "store.ListConversationMemberships", `
		SELECT instance, conversation_ref, poster_id, first_seen, last_seen, is_current
		FROM memberships WHERE conversation_ref = ? ORDER BY poster_id ASC`, ref)
}

// MemberConversation names one conversation by its instance and native
// conversation ID: the (source, scope) pair the conversation's connector
// items carry.
type MemberConversation struct {
	Instance string
	NativeID string
}

// FreshCurrentMemberships returns the conversations posterID is a fresh
// current member of, ordered by conversation
// reference ascending (bytewise). A conversation counts when both hold:
//
//   - the poster's membership row is current (is_current = 1). Every
//     applied report, complete or incomplete, clears is_current on the
//     rows it does not list (applyMembership, the 008 header), so a
//     current row means "listed by the last applied report". A complete
//     snapshot listing the poster and an incomplete one listing it both
//     qualify; an incomplete one that does not list it, and a former
//     member (a leaver), never do;
//   - the conversation's last successful snapshot exists and is no older
//     than maxAge at now: now - last_successful_at <= maxAge. An age
//     exactly equal to maxAge is fresh. Snapshot times are stored to the
//     second, so the cutoff is now - maxAge rounded up to the second.
//
// A failed attempt (RecordMembershipFailure) never refreshes freshness:
// it keeps last_successful_at. A conversation with no successful
// snapshot (never attempted, or only failed attempts) is never returned,
// whatever its rows say.
//
// One nuance follows from partial reports
// (ApplyPartialMembershipReport): the rows reflect the partial report
// while freshness follows the older last success. A poster the partial
// report lists is therefore current, and counts while that older success
// is still fresh; a poster it omits is no longer current.
//
// The read is one bounded query (the poster's membership rows, through
// the memberships_by_poster index, each joined to its snapshot and its
// conversation by primary key) in a read-only transaction. Nothing is
// cached: every call reads the database as it is, so an applied join or
// leave shows in the next call. maxAge must be positive.
func (s *Store) FreshCurrentMemberships(ctx context.Context, posterID string, now time.Time, maxAge time.Duration) ([]MemberConversation, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, fmt.Errorf("store.FreshCurrentMemberships: begin read tx: %w", err)
	}
	// Read-only: rollback is the terminator whatever the outcome.
	defer func() { _ = tx.Rollback() }()
	out, err := freshCurrentMemberships(ctx, tx, posterID, now, maxAge)
	if err != nil {
		return nil, fmt.Errorf("store.FreshCurrentMemberships: %w", err)
	}
	return out, nil
}

// freshCurrentMembershipsFrom is the one statement of the fresh current
// membership predicate (FreshCurrentMemberships), shared by every read
// that applies it: the membership rows m, each joined to its
// conversation's snapshot ms and its conversation c, kept when the row
// is current and the last successful snapshot is no older than the
// cutoff. Its one placeholder is the cutoff (freshCutoffArg); a reader
// appends its own conditions with AND.
const freshCurrentMembershipsFrom = `
		FROM memberships m
		JOIN membership_snapshots ms ON ms.conversation_ref = m.conversation_ref
		JOIN conversations c ON c.ref = m.conversation_ref
		WHERE m.is_current = 1
		  AND ms.last_successful_at IS NOT NULL
		  AND ms.last_successful_at >= ?`

// freshCutoffArg is the cutoff argument of freshCurrentMembershipsFrom
// for now and maxAge, which must be positive.
func freshCutoffArg(now time.Time, maxAge time.Duration) (int64, error) {
	if maxAge <= 0 {
		return 0, errors.New("maximum age must be positive")
	}
	return freshnessCutoff(now, maxAge), nil
}

// freshCurrentMemberships is FreshCurrentMemberships over q.
func freshCurrentMemberships(ctx context.Context, q queryer, posterID string, now time.Time, maxAge time.Duration) ([]MemberConversation, error) {
	cutoff, err := freshCutoffArg(now, maxAge)
	if err != nil {
		return nil, err
	}
	rows, err := q.QueryContext(ctx, `
		SELECT c.instance, c.native_id`+freshCurrentMembershipsFrom+`
		  AND m.poster_id = ?
		ORDER BY m.conversation_ref ASC`, cutoff, posterID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]MemberConversation, 0)
	for rows.Next() {
		var c MemberConversation
		if err := rows.Scan(&c.Instance, &c.NativeID); err != nil {
			return nil, fmt.Errorf("scan: %w", err)
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("rows: %w", err)
	}
	return out, nil
}

// FreshMember is one fresh current member of a conversation, with the
// poster's stored bot flag.
type FreshMember struct {
	// PosterID is the poster ID `<instance>:<native-id>`.
	PosterID string
	// IsBot is the stored bot flag; nil while unknown.
	IsBot *bool
}

// FreshConversationMembers is one conversation's fresh current members.
type FreshConversationMembers struct {
	// Ref is the conversation reference `<instance>:<native-id>`.
	Ref      string
	NativeID string
	// Members are ordered by poster ID ascending (bytewise); never
	// empty.
	Members []FreshMember
}

// InstanceFreshMembers returns, for each conversation of instance whose
// membership is fresh at now under maxAge, its fresh current members
// with their stored bot flags (inputs to the DM inclusion rules). A
// member counts exactly when FreshCurrentMemberships would return that
// conversation for it: the same predicate (freshCurrentMembershipsFrom)
// over the same rows, so a complete snapshot gives its current members,
// an incomplete one the members it listed, and a leaver, a stale or
// never-successful snapshot, and another instance's conversation give
// none. Included or not, every conversation of the instance is read: a
// conversation no longer included keeps its last snapshot, which ages
// out because its membership is no longer refreshed.
//
// Conversations are ordered by reference ascending (bytewise), which
// within one instance is native ID order; a conversation with no fresh
// current member is absent. No qualifying conversation gives an empty,
// non-nil result.
//
// The read is one bounded query in a read-only transaction: the
// instance's conversations (through the conversations (instance,
// native_id) unique index), each joined to its snapshot and its
// membership rows, and each member's bot flag read from its poster row,
// all by primary key. Nothing is cached or written.
// maxAge must be positive.
func (s *Store) InstanceFreshMembers(ctx context.Context, instance string, now time.Time, maxAge time.Duration) ([]FreshConversationMembers, error) {
	cutoff, err := freshCutoffArg(now, maxAge)
	if err != nil {
		return nil, fmt.Errorf("store.InstanceFreshMembers: %w", err)
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, fmt.Errorf("store.InstanceFreshMembers: begin read tx: %w", err)
	}
	// Read-only: rollback is the terminator whatever the outcome.
	defer func() { _ = tx.Rollback() }()
	rows, err := tx.QueryContext(ctx, `
		SELECT c.ref, c.native_id, m.poster_id,
		       (SELECT p.is_bot FROM posters p WHERE p.id = m.poster_id)`+freshCurrentMembershipsFrom+`
		  AND c.instance = ?
		ORDER BY c.ref ASC, m.poster_id ASC`, cutoff, instance)
	if err != nil {
		return nil, fmt.Errorf("store.InstanceFreshMembers: %w", err)
	}
	defer rows.Close()
	out := make([]FreshConversationMembers, 0)
	for rows.Next() {
		var (
			ref, native, pid string
			isBot            sql.NullInt64
		)
		if err := rows.Scan(&ref, &native, &pid, &isBot); err != nil {
			return nil, fmt.Errorf("store.InstanceFreshMembers: scan: %w", err)
		}
		if n := len(out); n == 0 || out[n-1].Ref != ref {
			out = append(out, FreshConversationMembers{Ref: ref, NativeID: native})
		}
		m := FreshMember{PosterID: pid}
		if isBot.Valid {
			v := isBot.Int64 != 0
			m.IsBot = &v
		}
		last := &out[len(out)-1]
		last.Members = append(last.Members, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store.InstanceFreshMembers: rows: %w", err)
	}
	return out, nil
}

// freshnessCutoff is the earliest stored snapshot time (unix seconds)
// that is fresh at now under maxAge: the smallest whole second t with
// now - t <= maxAge, which is now - maxAge rounded up to the second.
func freshnessCutoff(now time.Time, maxAge time.Duration) int64 {
	cutoff := now.Add(-maxAge)
	sec := cutoff.Unix()
	if cutoff.Nanosecond() != 0 {
		sec++
	}
	return sec
}

func (s *Store) listMemberships(ctx context.Context, op, q string, arg string) ([]Membership, error) {
	rows, err := s.db.QueryContext(ctx, q, arg)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", op, err)
	}
	defer rows.Close()
	out := make([]Membership, 0)
	for rows.Next() {
		var (
			m                   Membership
			firstSeen, lastSeen int64
			current             int64
		)
		if err := rows.Scan(&m.Instance, &m.ConversationRef, &m.PosterID, &firstSeen, &lastSeen, &current); err != nil {
			return nil, fmt.Errorf("%s: scan: %w", op, err)
		}
		m.FirstSeen = time.Unix(firstSeen, 0).UTC()
		m.LastSeen = time.Unix(lastSeen, 0).UTC()
		m.IsCurrent = current != 0
		out = append(out, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%s: rows: %w", op, err)
	}
	return out, nil
}

// ---------------------------------------------------------------------
// Connector health
// ---------------------------------------------------------------------

// ConnectorHealth is one instance's stored health.
type ConnectorHealth struct {
	Instance string
	// State is ok, degraded, backfilling or an error class.
	State string
	// ErrorDetail is the detail of an error state (for example
	// "line 12"), or under backfilling the detail of a condition that
	// backfilling outranks; empty for none.
	ErrorDetail string
	// LastSuccessfulCycleAt is zero when no cycle ever succeeded.
	LastSuccessfulCycleAt time.Time
	// LastFullPosterRefreshAt is zero when no full poster refresh ever
	// succeeded.
	LastFullPosterRefreshAt time.Time
	// RateLimited reports that the instance is being rate limited (it
	// has a 013 connector_rate_limits row).
	RateLimited bool
	// ListExcluded are the poster IDs behind the instance's list warning
	// (its 014 connector_list_exclusions rows), ascending (bytewise): the
	// partners its last successful conversation listing left out only
	// because an operator-configured list does not name them. Nil when
	// there are none.
	ListExcluded []string
}

// HealthUpdate is one write of an instance's health.
type HealthUpdate struct {
	// State is required.
	State string
	// ErrorDetail replaces the stored detail; empty clears it.
	ErrorDetail string
	// LastSuccessfulCycleAt, when non-zero, replaces the stored time;
	// zero keeps it.
	LastSuccessfulCycleAt time.Time
	// LastFullPosterRefreshAt, when non-zero, replaces the stored time;
	// zero keeps it.
	LastFullPosterRefreshAt time.Time
	// RateLimited replaces the stored rate-limited mark: true keeps (or
	// starts, at At) the instance's connector_rate_limits row, false
	// deletes it.
	RateLimited bool
	// ReplaceListExcluded makes the write replace the instance's list
	// warning posters (014 connector_list_exclusions) with ListExcluded;
	// an empty ListExcluded clears them. False keeps the stored ones.
	ReplaceListExcluded bool
	// ListExcluded are poster IDs of the instance (`<instance>:<native>`,
	// each parsed with ident.ParsePosterID; duplicates are stored once).
	// Read only when ReplaceListExcluded is set.
	ListExcluded []string
	// At is when the update is made, recorded as the start of a rate
	// limit that begins with it; zero means the wall clock.
	At time.Time
	// ReplaceCredentials replaces this instance's reports with Credentials;
	// an empty slice clears them. False keeps the stored reports.
	ReplaceCredentials bool
	// Credentials are read only when ReplaceCredentials is true. Every
	// field is validated before any part of the health write is applied.
	Credentials []ConnectorCredential
}

// Now returns u.At, or the wall clock when it is zero.
func (u HealthUpdate) Now() time.Time {
	if u.At.IsZero() {
		return time.Now()
	}
	return u.At
}

// UpdateConnectorHealth writes health and its explicitly replaced adjuncts
// atomically. An invalid list-excluded poster ID or Credential report rejects
// the entire write. Validation and SQL errors never echo submitted values.
func (s *Store) UpdateConnectorHealth(ctx context.Context, instance string, u HealthUpdate) error {
	if strings.TrimSpace(u.State) == "" {
		return fmt.Errorf("store.UpdateConnectorHealth: state is required")
	}
	if err := ident.ValidateInstanceName(instance); err != nil {
		return fmt.Errorf("store.UpdateConnectorHealth: %w", err)
	}
	if u.ReplaceListExcluded {
		for _, id := range u.ListExcluded {
			if r, err := ident.ParsePosterID(id); err != nil || r.Instance != instance {
				return fmt.Errorf("store.UpdateConnectorHealth: a list-excluded poster ID is not a poster ID of the instance")
			}
		}
	}
	if u.ReplaceCredentials {
		if err := validateConnectorCredentials(instance, u.Credentials); err != nil {
			return fmt.Errorf("store.UpdateConnectorHealth: %w", err)
		}
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return errors.New("store.UpdateConnectorHealth: begin failed")
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO connector_health
			(instance, state, error_detail, last_successful_cycle_at, last_full_poster_refresh_at)
		VALUES (?, ?, ?, ?, ?)
		ON CONFLICT(instance) DO UPDATE SET
			state = excluded.state,
			error_detail = excluded.error_detail,
			last_successful_cycle_at = COALESCE(excluded.last_successful_cycle_at, connector_health.last_successful_cycle_at),
			last_full_poster_refresh_at = COALESCE(excluded.last_full_poster_refresh_at, connector_health.last_full_poster_refresh_at)`,
		instance, u.State, nullString(u.ErrorDetail),
		nullUnix(u.LastSuccessfulCycleAt), nullUnix(u.LastFullPosterRefreshAt),
	); err != nil {
		return errors.New("store.UpdateConnectorHealth: health write failed")
	}
	// The rate-limited mark (013): a row while limited, kept with its
	// first time; none otherwise.
	if u.RateLimited {
		_, err = tx.ExecContext(ctx, `
			INSERT INTO connector_rate_limits (instance, limited_since) VALUES (?, ?)
			ON CONFLICT(instance) DO NOTHING`, instance, u.Now().Unix())
	} else {
		_, err = tx.ExecContext(ctx, `DELETE FROM connector_rate_limits WHERE instance = ?`, instance)
	}
	if err != nil {
		return errors.New("store.UpdateConnectorHealth: rate limit write failed")
	}
	// The list warning's posters (014): replaced as a whole, only when
	// the update carries them.
	if u.ReplaceListExcluded {
		if _, err := tx.ExecContext(ctx, `DELETE FROM connector_list_exclusions WHERE instance = ?`, instance); err != nil {
			return errors.New("store.UpdateConnectorHealth: list exclusions write failed")
		}
		for _, id := range u.ListExcluded {
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO connector_list_exclusions (instance, poster_id) VALUES (?, ?)
				ON CONFLICT(instance, poster_id) DO NOTHING`, instance, id); err != nil {
				return errors.New("store.UpdateConnectorHealth: list exclusions write failed")
			}
		}
	}
	if u.ReplaceCredentials {
		if err := replaceConnectorCredentials(ctx, tx, instance, u.Credentials); err != nil {
			return errors.New("store.UpdateConnectorHealth: credentials write failed")
		}
	}
	if err := tx.Commit(); err != nil {
		return errors.New("store.UpdateConnectorHealth: commit failed")
	}
	return nil
}

// GetConnectorHealth reads one instance's health. ErrNotFound when the
// instance has none yet.
func (s *Store) GetConnectorHealth(ctx context.Context, instance string) (ConnectorHealth, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT h.instance, h.state, h.error_detail, h.last_successful_cycle_at, h.last_full_poster_refresh_at,
			r.instance IS NOT NULL, `+listExcludedColumn+`
		FROM connector_health h LEFT JOIN connector_rate_limits r ON r.instance = h.instance
		WHERE h.instance = ?`, instance)
	h, err := scanHealth(row)
	if errors.Is(err, sql.ErrNoRows) {
		return ConnectorHealth{}, ErrNotFound
	}
	if err != nil {
		return ConnectorHealth{}, fmt.Errorf("store.GetConnectorHealth: %w", err)
	}
	return h, nil
}

// ListConnectorHealth returns every instance's health, ordered by
// instance name.
func (s *Store) ListConnectorHealth(ctx context.Context) ([]ConnectorHealth, error) {
	return listConnectorHealth(ctx, s.db)
}

func listConnectorHealth(ctx context.Context, q queryer) ([]ConnectorHealth, error) {
	rows, err := q.QueryContext(ctx, `
		SELECT h.instance, h.state, h.error_detail, h.last_successful_cycle_at, h.last_full_poster_refresh_at,
			r.instance IS NOT NULL, `+listExcludedColumn+`
		FROM connector_health h LEFT JOIN connector_rate_limits r ON r.instance = h.instance
		ORDER BY h.instance ASC`)
	if err != nil {
		return nil, fmt.Errorf("store.ListConnectorHealth: %w", err)
	}
	defer rows.Close()
	out := make([]ConnectorHealth, 0)
	for rows.Next() {
		h, err := scanHealth(rows)
		if err != nil {
			return nil, fmt.Errorf("store.ListConnectorHealth: scan: %w", err)
		}
		out = append(out, h)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store.ListConnectorHealth: rows: %w", err)
	}
	return out, nil
}

// listExcludedColumn is the health reads' column of the instance's list
// warning posters (014): their poster IDs joined by newlines (which no
// poster ID contains, ident.ValidateNative), or NULL when there are
// none. It is part of the health statement, so a read sees the posters
// and the health of one write.
const listExcludedColumn = `(SELECT group_concat(e.poster_id, char(10)) FROM connector_list_exclusions e WHERE e.instance = h.instance)`

func scanHealth(r rowScanner) (ConnectorHealth, error) {
	var (
		h                 ConnectorHealth
		detail            sql.NullString
		cycleAt, posterAt sql.NullInt64
		limited           int64
		excluded          sql.NullString
	)
	if err := r.Scan(&h.Instance, &h.State, &detail, &cycleAt, &posterAt, &limited, &excluded); err != nil {
		return ConnectorHealth{}, err
	}
	h.RateLimited = limited != 0
	if excluded.Valid && excluded.String != "" {
		h.ListExcluded = strings.Split(excluded.String, "\n")
		sort.Strings(h.ListExcluded)
	}
	h.ErrorDetail = detail.String
	if cycleAt.Valid {
		h.LastSuccessfulCycleAt = time.Unix(cycleAt.Int64, 0).UTC()
	}
	if posterAt.Valid {
		h.LastFullPosterRefreshAt = time.Unix(posterAt.Int64, 0).UTC()
	}
	return h, nil
}

// nullUnix maps a zero time to NULL and any other to unix seconds.
func nullUnix(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t.Unix()
}
