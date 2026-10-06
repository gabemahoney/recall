package store

// Bulk name reads for poster name lookup (SR-8.6) on the 007 tables.
//
// Lookup's scope is every accrued name of every poster, so core reads
// them all and ranks them in memory (internal/namematch); phonetic codes
// and trigrams are computed per call, so nothing beyond the 007 columns
// is read and there is no migration. Exact mode has a narrower read over
// 007's poster_names_by_lookup_form index whose result equals filtering
// the bulk read to the posters holding a name with the requested lookup
// form.
//
// # Shape
//
// One LookupName per accrued name: the poster ID, the stored display
// (compare) form, the stored lookup form, the last-seen observation
// sequence and whether the name is the poster's current name. A poster
// with no current name has the flag clear on every name. Row order is
// unspecified: callers that need an order sort, and the matcher does
// not depend on one.
//
// # Cost
//
// The bulk read is two fixed queries, never one per poster: the posters'
// current names (one row per poster), then every accrued name in table
// order with no sort and no join (one row per name). The current flag is
// computed in Go from the first result, and each name row reuses its
// poster's ID string from it, so a poster's ID is allocated once. At the
// SR-20 size (10,000 posters, 50,000 names) the per-row cost of the
// SQLite driver dominates, which is why the read avoids a join and an
// ORDER BY: each roughly doubles it.
//
// # Cancellation
//
// The driver re-arms SQLite's interrupt for a cancellable context on
// every row it steps, a per-row cost that dominates a read of every
// name. So the reads run entirely under context.WithoutCancel(ctx) (the
// transaction too, so database/sql never tears it down from another
// goroutine), and the caller's context is checked before the read and
// every lookupCancelCheckRows rows instead: a cancelled read stops at
// the next check, returns the context's error, and ends its transaction
// normally. The pool has no
// connection limit, so no step waits for a connection.
//
// # Consistency
//
// Both queries run in one read-only transaction, so the read is one
// snapshot: a name and the current flag it is reported with are always
// from the same state. The exact read is a single SELECT.
//
// Neither read writes anything or touches a message table.

import (
	"context"
	"database/sql"
	"fmt"
)

// lookupCancelCheckRows is how many rows a lookup read steps between
// checks of the caller's context.
const lookupCancelCheckRows = 1024

// LookupName is one accrued name of a poster, as name lookup reads it.
type LookupName struct {
	// PosterID is the poster ID `<instance>:<native-id>`.
	PosterID string
	// Name is the stored display (compare) form: trimmed, NFC, case
	// preserved.
	Name string
	// LookupForm is the stored SR-8.6 lookup form of Name.
	LookupForm string
	// LastSeenSeq is the observation sequence number of the name's most
	// recent observation; higher is more recent.
	LastSeenSeq int64
	// IsCurrent reports whether Name is the poster's current name.
	IsCurrent bool
}

// lookupPoster is one poster as the bulk read keys it: the interned ID
// string and the current name ("" when the poster has none; a stored
// current name is never empty).
type lookupPoster struct {
	id      string
	current string
}

// LookupNames returns every accrued name of every poster (SR-8.6 scope)
// in unspecified order. It is read-only and issues two queries in one
// read-only transaction. An empty store gives an empty, non-nil slice.
func (s *Store) LookupNames(ctx context.Context) ([]LookupName, error) {
	// See Cancellation in the file comment.
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("store.LookupNames: begin read tx: %w", err)
	}
	qctx := context.WithoutCancel(ctx)
	tx, err := s.db.BeginTx(qctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, fmt.Errorf("store.LookupNames: begin read tx: %w", err)
	}
	// Read-only: rollback is the terminator whatever the outcome.
	defer func() { _ = tx.Rollback() }()

	posters, err := readLookupPosters(ctx, qctx, tx)
	if err != nil {
		return nil, fmt.Errorf("store.LookupNames: %w", err)
	}

	rows, err := tx.QueryContext(qctx,
		`SELECT poster_id, name, lookup_form, last_seen_seq FROM poster_names`)
	if err != nil {
		return nil, fmt.Errorf("store.LookupNames: names: %w", err)
	}
	defer rows.Close()
	out := make([]LookupName, 0, len(posters)*5)
	var rawID sql.RawBytes
	for rows.Next() {
		if len(out)%lookupCancelCheckRows == 0 {
			if err := ctx.Err(); err != nil {
				return nil, fmt.Errorf("store.LookupNames: names: %w", err)
			}
		}
		var n LookupName
		if err := rows.Scan(&rawID, &n.Name, &n.LookupForm, &n.LastSeenSeq); err != nil {
			return nil, fmt.Errorf("store.LookupNames: scan name: %w", err)
		}
		// Indexing with string(rawID) does not allocate.
		if p, ok := posters[string(rawID)]; ok {
			n.PosterID = p.id
			n.IsCurrent = p.current != "" && p.current == n.Name
		} else {
			// Unreachable while poster_names.poster_id references
			// posters(id); the name is still returned, with no current
			// flag.
			n.PosterID = string(rawID)
		}
		out = append(out, n)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store.LookupNames: names rows: %w", err)
	}
	return out, nil
}

// readLookupPosters reads every poster's ID and current name, keyed by
// ID. The statements run under qctx, the caller's ctx is checked
// between rows (see Cancellation in the file comment).
func readLookupPosters(ctx, qctx context.Context, tx *sql.Tx) (map[string]lookupPoster, error) {
	var n int
	if err := tx.QueryRowContext(qctx, `SELECT count(*) FROM posters`).Scan(&n); err != nil {
		return nil, fmt.Errorf("count posters: %w", err)
	}
	out := make(map[string]lookupPoster, n)
	rows, err := tx.QueryContext(qctx, `SELECT id, current_name FROM posters`)
	if err != nil {
		return nil, fmt.Errorf("posters: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		if len(out)%lookupCancelCheckRows == 0 {
			if err := ctx.Err(); err != nil {
				return nil, fmt.Errorf("posters: %w", err)
			}
		}
		var (
			p       lookupPoster
			current sql.NullString
		)
		if err := rows.Scan(&p.id, &current); err != nil {
			return nil, fmt.Errorf("scan poster: %w", err)
		}
		p.current = current.String
		out[p.id] = p
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("posters rows: %w", err)
	}
	return out, nil
}

// LookupNamesExact returns every accrued name of each poster holding at
// least one name whose stored lookup form equals lookupForm, in
// unspecified order. It equals filtering LookupNames to those posters:
// the poster's other names are included, so the current name is known
// whichever name matched. The match is found through 007's
// poster_names_by_lookup_form index. It is read-only and issues one
// query; an empty lookupForm matches nothing (no stored form is empty).
func (s *Store) LookupNamesExact(ctx context.Context, lookupForm string) ([]LookupName, error) {
	// See Cancellation in the file comment.
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("store.LookupNamesExact: %w", err)
	}
	rows, err := s.db.QueryContext(context.WithoutCancel(ctx), `
		SELECT pn.poster_id, pn.name, pn.lookup_form, pn.last_seen_seq,
		       p.current_name IS pn.name
		FROM poster_names pn
		JOIN posters p ON p.id = pn.poster_id
		WHERE pn.poster_id IN (
			SELECT poster_id FROM poster_names WHERE lookup_form = ?
		)`, lookupForm)
	if err != nil {
		return nil, fmt.Errorf("store.LookupNamesExact: %w", err)
	}
	defer rows.Close()
	out := make([]LookupName, 0)
	var current int64
	for rows.Next() {
		if len(out)%lookupCancelCheckRows == 0 {
			if err := ctx.Err(); err != nil {
				return nil, fmt.Errorf("store.LookupNamesExact: %w", err)
			}
		}
		var n LookupName
		if err := rows.Scan(&n.PosterID, &n.Name, &n.LookupForm, &n.LastSeenSeq, &current); err != nil {
			return nil, fmt.Errorf("store.LookupNamesExact: scan: %w", err)
		}
		n.IsCurrent = current != 0
		out = append(out, n)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store.LookupNamesExact: rows: %w", err)
	}
	return out, nil
}
