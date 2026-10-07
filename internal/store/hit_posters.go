package store

// Batched reads behind the posters on query hits (SR-9.2).
//
// A query envelope lists, per distinct constituent author that is a
// known poster, the author names recorded at ingest on its constituents
// and the poster's current name. Core builds that list once per page from
// two reads over every delivered constituent of every envelope, never one
// read per envelope or per item:
//
//   - ItemAuthorsAtIngest: per item ID, the item's author (items.author)
//     and the author name recorded at ingest. The name comes from the
//     item's per-connector-item record (008 connector_items.author_name,
//     SR-2.2), the one source of truth for it; it is never derived from
//     the poster's accrued or current names. A legacy or test-corpus item
//     has no such record and reads with no name.
//   - PosterCurrentNames: per author string, whether it is a known poster
//     (a posters row with that ID) and its current name. Legacy authors
//     are free-form strings, not poster IDs, so they are not known.
//
// Each read is ONE statement binding its whole set as ONE JSON-array
// parameter unnested by json_each, so a set of any size stays within
// SQLite's bind-parameter limit. An empty set returns an empty, non-nil
// map without querying.
//
// ItemAuthorsAtIngest returns message-derived data, so it takes the
// caller's conversation restriction (SR-12.4) and applies it in the same
// statement: an item outside a restricted set is absent from the result
// exactly as a nonexistent one is. PosterCurrentNames reads poster records
// only, which are open to every caller (SR-8.3), and takes none.

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
)

// ItemAuthorAtIngest is one item's author and the author name recorded
// for it at ingest.
type ItemAuthorAtIngest struct {
	// Author is the item's author (items.author); empty when it has none.
	// For a connector item it is a poster ID; for a legacy or test-corpus
	// item it is whatever free-form string was ingested.
	Author string
	// NameAtIngest is the author name recorded at ingest on the item's
	// per-connector-item record, as stored (compare form); empty when
	// none was recorded or the item has no such record.
	NameAtIngest string
}

// ItemAuthorsAtIngest returns, keyed by item ID, the author and the
// recorded author name at ingest of every item in ids that exists and is
// inside r. Missing (deleted, never existing or restricted-out) IDs are
// absent. Duplicate IDs are tolerated. It issues one query; an empty ids
// returns an empty map without querying.
func (s *Store) ItemAuthorsAtIngest(ctx context.Context, ids []int64, r ConversationRestriction) (map[int64]ItemAuthorAtIngest, error) {
	out := make(map[int64]ItemAuthorAtIngest, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	q := `SELECT i.id, i.author, ci.author_name
	      FROM items i LEFT JOIN connector_items ci ON ci.item_id = i.id
	      WHERE i.id IN (SELECT value FROM json_each(?))`
	args := []any{jsonIntArray(ids)}
	if pred, pargs := r.sqlPredicate("i.source", "i.scope"); pred != "" {
		q += " AND " + pred
		args = append(args, pargs...)
	}
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("store.ItemAuthorsAtIngest: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			id           int64
			author, name sql.NullString
		)
		if err := rows.Scan(&id, &author, &name); err != nil {
			return nil, fmt.Errorf("store.ItemAuthorsAtIngest: scan: %w", err)
		}
		out[id] = ItemAuthorAtIngest{Author: author.String, NameAtIngest: name.String}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store.ItemAuthorsAtIngest: rows: %w", err)
	}
	return out, nil
}

// PosterCurrentNames returns, keyed by poster ID, the current name of
// every string in posterIDs that is a known poster's ID (bytewise). A
// string that is not a poster ID is absent; a known poster with no
// current name maps to "" (a stored current name is never empty).
// Duplicates are tolerated. It reads poster records only and issues one
// query; an empty posterIDs returns an empty map without querying.
func (s *Store) PosterCurrentNames(ctx context.Context, posterIDs []string) (map[string]string, error) {
	out := make(map[string]string, len(posterIDs))
	if len(posterIDs) == 0 {
		return out, nil
	}
	// Marshalling a []string cannot fail.
	b, _ := json.Marshal(posterIDs)
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, current_name FROM posters
		WHERE id IN (SELECT value FROM json_each(?))`, string(b))
	if err != nil {
		return nil, fmt.Errorf("store.PosterCurrentNames: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			id      string
			current sql.NullString
		)
		if err := rows.Scan(&id, &current); err != nil {
			return nil, fmt.Errorf("store.PosterCurrentNames: scan: %w", err)
		}
		out[id] = current.String
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store.PosterCurrentNames: rows: %w", err)
	}
	return out, nil
}
