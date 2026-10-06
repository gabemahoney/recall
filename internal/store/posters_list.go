package store

// Keyset-paged poster list read (SR-8.4) on the 007 tables.
//
// # Order and resume
//
// Posters come back in poster-ID order, ascending and bytewise: the
// posters.id column has SQLite's default BINARY collation, which
// compares UTF-8 bytes exactly as Go's strings.Compare (ident.Compare)
// does. Resuming is strictly after an anchor ID (`id > ?`), so a chain
// walked anchor to anchor never repeats or skips a poster, whatever
// happens to names, flags or gone-ness between pages; a poster created
// mid-chain appears iff its ID sorts after the anchor.
//
// # Indexes
//
// No new index. With a source (instance) filter the read is a range
// scan of 007's posters_by_instance(instance, id); without one it walks
// the primary-key index of posters.id in order. Either way the scan
// stops after limit+1 matching rows. The bot and gone filters are
// evaluated on the rows of that ordered scan. The names of the
// returned posters come from 007's poster_names_by_poster_seq
// (poster_id, first_seen_seq) in at most ceil(n/posterNamesBatch)
// queries, never one query per poster.
//
// # Consistency
//
// The poster rows and their names are read in one read-only
// transaction, so a page is one snapshot: a name accrued between the
// two reads cannot appear on a poster whose current name predates it.
//
// The read touches no message table and writes nothing.

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"strings"
	"time"
)

// posterNamesBatch bounds the poster IDs bound into one names query,
// well under SQLite's host-parameter limit.
const posterNamesBatch = 500

// PosterListFilter is the SR-8.4 filter set, combined with AND. The
// zero value filters nothing: every poster matches.
type PosterListFilter struct {
	// IsBot, when non-nil, keeps only posters whose bot flag equals it.
	// A poster whose flag is unknown matches neither value.
	IsBot *bool
	// Instance, when non-empty, keeps only posters of that connector
	// instance (exact match). A name matching no instance gives an
	// empty result, not an error.
	Instance string
	// ExcludeGone drops posters with gone = true (SR-8.4 include_gone
	// false). A poster whose gone flag is unknown is kept.
	ExcludeGone bool
}

// ListPosters returns up to limit posters matching f whose IDs sort
// strictly after afterID, in ascending bytewise ID order, each with
// its names in first-seen sequence order. An empty afterID starts at
// the first poster (every poster ID is non-empty, so every ID sorts
// after it). more reports whether at least one further matching poster
// exists past the returned ones. limit must be positive.
func (s *Store) ListPosters(ctx context.Context, f PosterListFilter, afterID string, limit int) (posters []Poster, more bool, err error) {
	if limit <= 0 {
		return nil, false, fmt.Errorf("store.ListPosters: limit must be positive (got %d)", limit)
	}
	// One extra row is the has-more probe. At the int ceiling the probe
	// is dropped: that many posters cannot exist.
	probe := limit
	if limit < math.MaxInt {
		probe++
	}

	var (
		where = []string{"id > ?"}
		args  = []any{afterID}
	)
	if f.Instance != "" {
		where = append(where, "instance = ?")
		args = append(args, f.Instance)
	}
	if f.IsBot != nil {
		// is_bot = 0/1 is false for NULL: an unknown flag matches
		// neither value (SR-8.4).
		where = append(where, "is_bot = ?")
		args = append(args, boolInt(*f.IsBot))
	}
	if f.ExcludeGone {
		// Excludes gone = 1 only; unknown (NULL) is kept.
		where = append(where, "(gone IS NULL OR gone = 0)")
	}
	args = append(args, probe)

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, false, fmt.Errorf("store.ListPosters: begin read tx: %w", err)
	}
	// Read-only: rollback is the terminator whatever the outcome.
	defer func() { _ = tx.Rollback() }()

	rows, err := tx.QueryContext(ctx, `
		SELECT id, instance, native_id, is_bot, gone, current_name
		FROM posters
		WHERE `+strings.Join(where, " AND ")+`
		ORDER BY id ASC
		LIMIT ?`, args...)
	if err != nil {
		return nil, false, fmt.Errorf("store.ListPosters: %w", err)
	}
	posters = make([]Poster, 0)
	for rows.Next() {
		var (
			p           Poster
			isBot, gone sql.NullInt64
			current     sql.NullString
		)
		if err := rows.Scan(&p.ID, &p.Instance, &p.NativeID, &isBot, &gone, &current); err != nil {
			_ = rows.Close()
			return nil, false, fmt.Errorf("store.ListPosters: scan: %w", err)
		}
		p.IsBot = nullBool(isBot)
		p.Gone = nullBool(gone)
		p.CurrentName = current.String
		p.Names = make([]PosterName, 0)
		posters = append(posters, p)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, false, fmt.Errorf("store.ListPosters: rows: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, false, fmt.Errorf("store.ListPosters: close rows: %w", err)
	}

	if len(posters) > limit {
		posters = posters[:limit]
		more = true
	}
	if err := attachPosterNames(ctx, tx, posters); err != nil {
		return nil, false, fmt.Errorf("store.ListPosters: %w", err)
	}
	return posters, more, nil
}

// attachPosterNames fills Names on every poster of ps from poster_names,
// in first-seen sequence order, in batches of posterNamesBatch IDs.
func attachPosterNames(ctx context.Context, tx *sql.Tx, ps []Poster) error {
	if len(ps) == 0 {
		return nil
	}
	index := make(map[string]int, len(ps))
	for i := range ps {
		index[ps[i].ID] = i
	}
	for start := 0; start < len(ps); start += posterNamesBatch {
		end := start + posterNamesBatch
		if end > len(ps) {
			end = len(ps)
		}
		batch := ps[start:end]
		args := make([]any, len(batch))
		for i := range batch {
			args[i] = batch[i].ID
		}
		placeholders := strings.TrimSuffix(strings.Repeat("?,", len(batch)), ",")
		rows, err := tx.QueryContext(ctx, `
			SELECT poster_id, name, lookup_form, first_seen, last_seen, first_seen_seq, last_seen_seq
			FROM poster_names
			WHERE poster_id IN (`+placeholders+`)
			ORDER BY poster_id ASC, first_seen_seq ASC`, args...)
		if err != nil {
			return fmt.Errorf("names: %w", err)
		}
		for rows.Next() {
			var (
				posterID            string
				n                   PosterName
				firstSeen, lastSeen int64
			)
			if err := rows.Scan(&posterID, &n.Name, &n.LookupForm, &firstSeen, &lastSeen, &n.FirstSeenSeq, &n.LastSeenSeq); err != nil {
				_ = rows.Close()
				return fmt.Errorf("scan name: %w", err)
			}
			n.FirstSeen = time.Unix(firstSeen, 0).UTC()
			n.LastSeen = time.Unix(lastSeen, 0).UTC()
			i, ok := index[posterID]
			if !ok {
				// Unreachable: the IN list names only posters of ps.
				_ = rows.Close()
				return fmt.Errorf("name row for unrequested poster")
			}
			ps[i].Names = append(ps[i].Names, n)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return fmt.Errorf("names rows: %w", err)
		}
		if err := rows.Close(); err != nil {
			return fmt.Errorf("close names rows: %w", err)
		}
	}
	return nil
}
