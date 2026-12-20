package store

// Membership reads for the caller-facing membership operations: the
// conversations a poster is a current member of, and the
// current members of a conversation. Both are keyset-paged reads on the
// 008 memberships table, restricted by core's ConversationRestriction.
// This file is read-only; no migration backs it.
//
// # Visibility
//
// The restriction is applied in query construction, on the
// conversations row's (instance, native_id) — the (source, scope) pair a
// conversation's connector items carry — through the one predicate
// builder (sqlPredicate). A restricted value with an empty set returns
// nothing, never everything. An invisible conversation and a nonexistent
// one take the same statement and yield the same empty result: there is
// no existence probe and no distinguishing signal.
//
// # Current memberships only
//
// Only rows with is_current = 1 are returned. A member who left (the last
// applied report did not list it) is never returned; a join appears on
// the next read. Names, flags and kinds are read from the poster and
// conversation rows as they are now, so a rename changes only the name.
//
// # Order and resume
//
// Both reads order by a BINARY-collated TEXT column (bytewise, as
// ident.Compare) and resume strictly after an anchor (`> ?`), so a chain
// walked anchor to anchor never repeats or skips an entry. Both are
// index-backed: memberships_by_poster(poster_id, conversation_ref) for a
// poster's conversations, the memberships primary key (conversation_ref,
// poster_id) for a conversation's members. Each read fetches one probe
// row past limit to report whether more exist.

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"time"
)

// PosterConversationRow is one current membership of a poster, with its
// conversation's current state.
type PosterConversationRow struct {
	// Ref is the conversation reference `<instance>:<native-id>`.
	Ref      string
	Instance string
	NativeID string
	// CurrentName is the conversation's current name; empty means unknown.
	CurrentName string
	// Kind is the conversation kind (public_channel, private_channel, dm,
	// group_dm).
	Kind string
	// FirstSeen and LastSeen are the membership's observation times, UTC,
	// to the second.
	FirstSeen time.Time
	LastSeen  time.Time
}

// ConversationMemberRow is one current member of a conversation.
type ConversationMemberRow struct {
	// PosterID is the poster ID `<instance>:<native-id>`.
	PosterID string
	// CurrentName is the poster's current name; empty means unknown.
	CurrentName string
	// IsBot and Gone are nil while unknown.
	IsBot *bool
	Gone  *bool
}

// ListPosterConversations returns up to limit conversations posterID is a
// current member of, restricted by restr, whose references sort strictly
// after afterRef, in ascending bytewise reference order. An empty
// afterRef starts at the first conversation (every reference is
// non-empty). more reports whether at least one further visible current
// membership exists past the returned ones. An unknown poster gives no
// rows. limit must be positive.
func (s *Store) ListPosterConversations(ctx context.Context, posterID string, restr ConversationRestriction, afterRef string, limit int) (rows []PosterConversationRow, more bool, err error) {
	const op = "store.ListPosterConversations"
	if limit <= 0 {
		return nil, false, fmt.Errorf("%s: limit must be positive (got %d)", op, limit)
	}
	where := "m.poster_id = ? AND m.is_current = 1 AND m.conversation_ref > ?"
	args := []any{posterID, afterRef}
	if pred, pargs := restr.sqlPredicate("c.instance", "c.native_id"); pred != "" {
		where += " AND " + pred
		args = append(args, pargs...)
	}
	args = append(args, membershipProbe(limit))

	r, err := s.db.QueryContext(ctx, `
		SELECT c.ref, c.instance, c.native_id, c.current_name, c.kind, m.first_seen, m.last_seen
		FROM memberships m
		JOIN conversations c ON c.ref = m.conversation_ref
		WHERE `+where+`
		ORDER BY m.conversation_ref ASC
		LIMIT ?`, args...)
	if err != nil {
		return nil, false, fmt.Errorf("%s: %w", op, err)
	}
	defer r.Close()
	rows = make([]PosterConversationRow, 0)
	for r.Next() {
		var (
			row                 PosterConversationRow
			name                sql.NullString
			firstSeen, lastSeen int64
		)
		if err := r.Scan(&row.Ref, &row.Instance, &row.NativeID, &name, &row.Kind, &firstSeen, &lastSeen); err != nil {
			return nil, false, fmt.Errorf("%s: scan: %w", op, err)
		}
		row.CurrentName = name.String
		row.FirstSeen = time.Unix(firstSeen, 0).UTC()
		row.LastSeen = time.Unix(lastSeen, 0).UTC()
		rows = append(rows, row)
	}
	if err := r.Err(); err != nil {
		return nil, false, fmt.Errorf("%s: rows: %w", op, err)
	}
	if len(rows) > limit {
		rows = rows[:limit]
		more = true
	}
	return rows, more, nil
}

// ListConversationMembers returns up to limit current members of the
// conversation ref, when that conversation is within restr, whose poster
// IDs sort strictly after afterPosterID, in ascending bytewise poster-ID
// order. An empty afterPosterID starts at the first member. more reports
// whether at least one further current member exists past the returned
// ones. A conversation outside restr and a nonexistent one both give no
// rows, through this same statement. humansOnly selects known false bot
// flags before paging, excluding bots and unknowns. limit must be positive.
func (s *Store) ListConversationMembers(ctx context.Context, ref string, restr ConversationRestriction, humansOnly bool, afterPosterID string, limit int) (rows []ConversationMemberRow, more bool, err error) {
	const op = "store.ListConversationMembers"
	if limit <= 0 {
		return nil, false, fmt.Errorf("%s: limit must be positive (got %d)", op, limit)
	}
	where := "m.conversation_ref = ? AND m.is_current = 1 AND m.poster_id > ?"
	args := []any{ref, afterPosterID}
	if humansOnly {
		where += " AND p.is_bot = 0"
	}
	if pred, pargs := restr.sqlPredicate("c.instance", "c.native_id"); pred != "" {
		where += " AND " + pred
		args = append(args, pargs...)
	}
	args = append(args, membershipProbe(limit))

	r, err := s.db.QueryContext(ctx, `
		SELECT p.id, p.current_name, p.is_bot, p.gone
		FROM memberships m
		JOIN conversations c ON c.ref = m.conversation_ref
		JOIN posters p ON p.id = m.poster_id
		WHERE `+where+`
		ORDER BY m.poster_id ASC
		LIMIT ?`, args...)
	if err != nil {
		return nil, false, fmt.Errorf("%s: %w", op, err)
	}
	defer r.Close()
	rows = make([]ConversationMemberRow, 0)
	for r.Next() {
		var (
			row         ConversationMemberRow
			name        sql.NullString
			isBot, gone sql.NullInt64
		)
		if err := r.Scan(&row.PosterID, &name, &isBot, &gone); err != nil {
			return nil, false, fmt.Errorf("%s: scan: %w", op, err)
		}
		row.CurrentName = name.String
		row.IsBot = nullBool(isBot)
		row.Gone = nullBool(gone)
		rows = append(rows, row)
	}
	if err := r.Err(); err != nil {
		return nil, false, fmt.Errorf("%s: rows: %w", op, err)
	}
	if len(rows) > limit {
		rows = rows[:limit]
		more = true
	}
	return rows, more, nil
}

// membershipProbe is the LIMIT a keyset read binds for a page of limit
// rows: one extra row is the has-more probe. At the int ceiling the probe
// is dropped: that many memberships cannot exist.
func membershipProbe(limit int) int {
	if limit < math.MaxInt {
		return limit + 1
	}
	return limit
}
