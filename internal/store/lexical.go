package store

// FTS5/BM25 lexical retrieval primitive (SR-5.1 lexical, SR-5.2
// filter-first).
//
// # Discipline
//
//   - Caller text is treated as literal terms with implicit AND. We
//     tokenize on whitespace, then wrap each term in FTS5 double-quoted
//     string form with `"` doubled — the FTS5 literal escape. No user
//     input can inject operators, prefix matches, column filters, or
//     boolean grouping into the underlying MATCH expression, and no user
//     input can cause an FTS syntax error. (unicode61 with
//     remove_diacritics=2, the E1 schema tokenizer, does the actual term
//     splitting inside the quoted string.)
//   - The filter constrains the population BEFORE k. We evaluate the
//     first-class ListFilter dimensions (source/scope/after/before/
//     author) in the same subquery as MATCH, then rank the surviving
//     rows and cap at limit. Pair predicates (metadata∪annotations) are
//     evaluated in Go by the core caller — mirrors how core.Query
//     handles WithAnnotations — so any k-cap in core happens after those
//     Go-side rejections.
//   - SQLite bm25() is lower-is-better. We transform to higher-is-
//     better here — this is the SINGLE documented site for the
//     transform; E4 RRF and E6 recency inherit whatever comes out of
//     Score. The chosen mapping is score = -bm25(...): monotone,
//     preserves ordering, and keeps 0 as "no signal" for well-known
//     comparison points.
//   - Deterministic tiebreak on item ID DESC matches E1 browse's
//     `ORDER BY timestamp DESC, id DESC` convention so E5 keyset
//     pagination has a total order.
//   - The FTS row is filtered by `kind = 'item'` so E7's chunk rows can
//     coexist in the same index without leaking into lexical item
//     search additively.

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
)

// LexicalHit is one ranked FTS5 result: the matched item plus its
// higher-is-better relevance score. Callers assemble envelopes.
type LexicalHit struct {
	Item  coretype.Item
	Score float64
}

// LexicalSearch runs an FTS5/BM25 query for the sanitized form of text
// against the item-kind rows of search_fts, filtered by the first-class
// dimensions of f, ranked best-first, item-ID DESC on tie, and capped at
// limit. When WithAnnotations is set on f, each returned item carries
// its annotations — mirrors ListItems so the core caller can evaluate
// pair predicates in Go on the returned population.
//
// A limit <= 0 means "no LIMIT clause" — return the full ranked
// population. Core uses this when pair predicates are present so
// filtering-then-capping in Go honors SR-5.2 ("k against the filtered
// candidate population"). Callers with no post-filter step should
// always pass a positive limit.
//
// Whitespace-only text yields an empty result without querying (defence
// in depth; the core caller normalizes empties to browse first). An
// unknown-property filter (or a MATCH with no hits) returns an empty
// slice, not an error.
func (s *Store) LexicalSearch(ctx context.Context, text string, f ListFilter, limit int) ([]LexicalHit, error) {
	matchExpr, ok := buildFTSMatchExpr(text)
	if !ok {
		return []LexicalHit{}, nil
	}

	// Build the population filter over items joined to the FTS row.
	// bm25(search_fts) is lower-is-better; we negate it once here.
	// ORDER BY score DESC, id DESC: best relevance first, item-ID tie-
	// break for total ordering (see package-level discipline).
	conds := []string{"search_fts.kind = 'item'", "search_fts MATCH ?"}
	args := []any{matchExpr}
	if f.Source != "" {
		conds = append(conds, "items.source = ?")
		args = append(args, f.Source)
	}
	if f.Scope != "" {
		conds = append(conds, "items.scope = ?")
		args = append(args, f.Scope)
	}
	if !f.After.IsZero() {
		conds = append(conds, "items.timestamp >= ?")
		args = append(args, f.After.Unix())
	}
	if !f.Before.IsZero() {
		conds = append(conds, "items.timestamp <= ?")
		args = append(args, f.Before.Unix())
	}
	if f.Author != "" {
		conds = append(conds, "items.author = ?")
		args = append(args, f.Author)
	}

	q := `SELECT items.id, items.source, items.external_id, items.scope,
	              items.timestamp, items.author, items.source_ref,
	              items.text, items.metadata_json,
	              -bm25(search_fts) AS score
	      FROM search_fts
	      JOIN items ON items.id = search_fts.rowid
	      WHERE ` + strings.Join(conds, " AND ") + `
	      ORDER BY score DESC, items.id DESC`
	if limit > 0 {
		q += " LIMIT ?"
		args = append(args, limit)
	}

	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("store.LexicalSearch: query: %w", err)
	}
	defer rows.Close()

	hits := make([]LexicalHit, 0)
	items := make([]coretype.Item, 0)
	for rows.Next() {
		var (
			it        coretype.Item
			scope     sql.NullString
			author    sql.NullString
			sourceRef sql.NullString
			timestamp int64
			score     float64
		)
		if err := rows.Scan(&it.ID, &it.Source, &it.ExternalID, &scope, &timestamp,
			&author, &sourceRef, &it.Text, &it.MetadataJSON, &score); err != nil {
			return nil, fmt.Errorf("store.LexicalSearch: scan: %w", err)
		}
		if scope.Valid {
			it.Scope = scope.String
		}
		if author.Valid {
			it.Author = author.String
		}
		if sourceRef.Valid {
			it.SourceRef = sourceRef.String
		}
		it.Timestamp = time.Unix(timestamp, 0).UTC()
		hits = append(hits, LexicalHit{Item: it, Score: score})
		items = append(items, it)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store.LexicalSearch: rows: %w", err)
	}

	if f.WithAnnotations && len(items) > 0 {
		if err := s.attachAnnotations(ctx, items); err != nil {
			return nil, fmt.Errorf("store.LexicalSearch: attach annotations: %w", err)
		}
		// attachAnnotations mutates the Items slice by index; copy each
		// item's populated Annotations back onto the corresponding hit.
		for i := range hits {
			hits[i].Item.Annotations = items[i].Annotations
		}
	}
	return hits, nil
}

// buildFTSMatchExpr turns caller text into an FTS5 MATCH expression
// that (a) can never inject operators or cause syntax errors and (b)
// requires every term to appear (implicit AND, the FTS5 default when
// operators are absent).
//
// Strategy: whitespace-split, drop empty tokens, wrap each token in a
// double-quoted FTS5 phrase with `"` internally doubled (the FTS5
// literal escape). Even tokens containing `-`, `:`, `*`, `(`, `)`, `"`,
// AND/OR/NEAR/NOT, or column-filter syntax become plain phrases inside
// double quotes and are matched literally by the unicode61 tokenizer.
//
// Returns ok=false when the input contains no non-whitespace tokens —
// the caller returns an empty result rather than issuing a match-nothing
// query.
func buildFTSMatchExpr(text string) (string, bool) {
	fields := strings.Fields(text)
	if len(fields) == 0 {
		return "", false
	}
	quoted := make([]string, 0, len(fields))
	for _, f := range fields {
		quoted = append(quoted, `"`+strings.ReplaceAll(f, `"`, `""`)+`"`)
	}
	return strings.Join(quoted, " "), true
}
