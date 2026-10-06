package store

// Per-conversation status rows (SR-14.2, SR-14.3, SR-12.4 item 10).
//
// Status reports one row per conversation the connector's selection rules
// currently include, read from the durable state serve writes (the 008
// conversation, ingest-state and membership-snapshot tables and the 010
// item counts), so one-shot CLI status and serve's MCP status report the
// same rows for the same state. This file is the read side only: nothing
// here writes, and no migration backs it.
//
// Status rows are a read path, so they honour the caller's visible set
// exactly as message reads do: the read takes core's restriction value
// (ConversationRestriction), and a restricted value with an empty set
// returns no row, never every row.

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

// ConversationStatusRow is one included conversation's status, as stored.
type ConversationStatusRow struct {
	// Ref is the conversation reference `<instance>:<native-id>`.
	Ref      string
	Instance string
	NativeID string
	// Name is the current name; empty means unknown.
	Name string
	Kind string

	// Snapshot is the conversation's membership snapshot state; nil when
	// no snapshot was ever attempted.
	Snapshot *MembershipSnapshot

	// BackfillComplete reports that the conversation's backfill has
	// reached the present. False while it is in progress, including
	// before the first sync (no ingest state yet).
	BackfillComplete bool
	// LastSuccessfulSyncAt is zero when the conversation never synced.
	LastSuccessfulSyncAt time.Time
	// LastErrorClass is the class of the last failed sync, or empty.
	LastErrorClass string
	// FetchedCount is the number of distinct messages fetched and not
	// since seen deleted (SR-2.2); 0 before the first sync.
	FetchedCount int64

	// StoredCount is the number of items stored for the conversation's
	// (source, scope): its instance and native ID.
	StoredCount int64
	// NewestItemAt is the timestamp of the newest stored item (UTC, to
	// the second); nil when none is stored.
	NewestItemAt *time.Time
}

// ConversationStatusRows returns one row per conversation the connector's
// selection rules currently include (conversations.included), sorted by
// conversation reference ascending (bytewise). A conversation no longer
// included has no row; its items stay where they are.
//
// restr is the caller's restriction (core.Visibility.StoreRestriction):
// unrestricted returns every included conversation, restricted returns
// only those whose (instance, native ID) is in the set, and restricted
// with an empty set returns no row.
//
// Ingest state and snapshot rows are created lazily, so both are left
// joined: a conversation without ingest state reads as never synced,
// backfill in progress, no error and fetched count 0; one without a
// snapshot row has a nil Snapshot. The stored count comes from the
// trigger-kept item_conversation_counts (no row means 0), and the newest
// item from MAX(items.timestamp) over the conversation's (source, scope),
// which the items_by_conversation_recency index serves. The read is one
// statement, so one read snapshot.
func (s *Store) ConversationStatusRows(ctx context.Context, restr ConversationRestriction) ([]ConversationStatusRow, error) {
	pred, args := restr.sqlPredicate("c.instance", "c.native_id")
	where := "c.included = 1"
	if pred != "" {
		where += " AND " + pred
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT c.ref, c.instance, c.native_id, c.current_name, c.kind,
		       st.backfill_complete, st.last_successful_sync_at, st.last_error_class, st.fetched_count,
		       ms.last_attempt_at, ms.last_attempt_ok, ms.last_error_class, ms.last_successful_at, ms.complete,
		       COALESCE(n.n, 0),
		       (SELECT MAX(i.timestamp) FROM items i WHERE i.source = c.instance AND i.scope = c.native_id)
		FROM conversations c
		LEFT JOIN conversation_ingest_state st ON st.conversation_ref = c.ref
		LEFT JOIN membership_snapshots ms ON ms.conversation_ref = c.ref
		LEFT JOIN item_conversation_counts n ON n.source = c.instance AND n.scope = c.native_id
		WHERE `+where+`
		ORDER BY c.ref ASC`, args...)
	if err != nil {
		return nil, fmt.Errorf("store.ConversationStatusRows: %w", err)
	}
	defer rows.Close()
	out := make([]ConversationStatusRow, 0)
	for rows.Next() {
		r, err := scanConversationStatusRow(rows)
		if err != nil {
			return nil, fmt.Errorf("store.ConversationStatusRows: scan: %w", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store.ConversationStatusRows: rows: %w", err)
	}
	return out, nil
}

func scanConversationStatusRow(r rowScanner) (ConversationStatusRow, error) {
	var (
		row          ConversationStatusRow
		name         sql.NullString
		backfill     sql.NullInt64
		syncedAt     sql.NullInt64
		syncClass    sql.NullString
		fetched      sql.NullInt64
		attemptAt    sql.NullInt64
		attemptOK    sql.NullInt64
		snapClass    sql.NullString
		successfulAt sql.NullInt64
		complete     sql.NullInt64
		newest       sql.NullInt64
	)
	if err := r.Scan(
		&row.Ref, &row.Instance, &row.NativeID, &name, &row.Kind,
		&backfill, &syncedAt, &syncClass, &fetched,
		&attemptAt, &attemptOK, &snapClass, &successfulAt, &complete,
		&row.StoredCount, &newest,
	); err != nil {
		return ConversationStatusRow{}, err
	}
	row.Name = name.String
	row.BackfillComplete = backfill.Valid && backfill.Int64 != 0
	if syncedAt.Valid {
		row.LastSuccessfulSyncAt = time.Unix(syncedAt.Int64, 0).UTC()
	}
	row.LastErrorClass = syncClass.String
	row.FetchedCount = fetched.Int64
	// last_attempt_at is NOT NULL in a snapshot row, so a NULL here is
	// the left join finding none: no snapshot was ever attempted.
	if attemptAt.Valid {
		snap := &MembershipSnapshot{
			ConversationRef: row.Ref,
			Complete:        complete.Valid && complete.Int64 != 0,
			LastAttemptAt:   time.Unix(attemptAt.Int64, 0).UTC(),
			LastAttemptOK:   attemptOK.Int64 != 0,
			LastErrorClass:  snapClass.String,
		}
		if successfulAt.Valid {
			snap.LastSuccessfulAt = time.Unix(successfulAt.Int64, 0).UTC()
		}
		row.Snapshot = snap
	}
	if newest.Valid {
		t := time.Unix(newest.Int64, 0).UTC()
		row.NewestItemAt = &t
	}
	return row, nil
}
