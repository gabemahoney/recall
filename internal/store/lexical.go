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
	return s.lexicalSearchImpl(ctx, text, f, limit, false)
}

// LexicalSearchAny is the OR-semantics sibling of LexicalSearch: the
// FTS5 MATCH expression joins tokens with `OR` rather than implicit
// AND, so an item counts as a hit if it contains ANY of the query
// tokens. BM25 still ranks items with more overlapping tokens higher.
//
// This variant exists SOLELY for E4 hybrid's lexical leg. Rationale:
// RRF (SR-5.1 hybrid) expects each leg to return a ranked candidate
// population where recall-heavy retrieval is preferred and ranking
// discriminates within it — an all-token-AND leg zeroes-out on any
// multi-word natural-language query (e.g. corp-scale mixed queries per
// the PRD's mixed-query criterion) and degenerates RRF to
// semantic-only. Pure `--mode lexical` retains the exact-token AND
// contract (E2) via LexicalSearch and MUST route through that function
// unchanged; this sibling is not a general replacement. See decision
// note t2.o7w.id.ot for the escalation record and SR-5.1 for the
// hybrid contract this satisfies.
//
// Quoting/escaping discipline is byte-identical to LexicalSearch: each
// whitespace token is wrapped as an FTS5 double-quoted literal with
// internal `"` doubled, so no user input can inject operators. Only
// the joiner between tokens differs.
func (s *Store) LexicalSearchAny(ctx context.Context, text string, f ListFilter, limit int) ([]LexicalHit, error) {
	return s.lexicalSearchImpl(ctx, text, f, limit, true)
}

// lexicalSearchImpl is the shared body of LexicalSearch and
// LexicalSearchAny. anyToken selects the FTS5 token joiner: false is
// implicit-AND (E2 exact-token contract, pure lexical mode); true is
// explicit-OR (hybrid's lexical leg, per t2.o7w.id.ot). Everything
// downstream of the match expression — filter application, BM25
// negation, tiebreak, annotation attach — is identical between the two
// callers, so keeping this in one place preserves LexicalSearch's
// pre-existing behavior byte-for-byte.
func (s *Store) lexicalSearchImpl(ctx context.Context, text string, f ListFilter, limit int, anyToken bool) ([]LexicalHit, error) {
	matchExpr, ok := buildFTSMatchExprWith(text, anyToken)
	if !ok {
		return []LexicalHit{}, nil
	}

	// Build the population filter over items joined to the FTS row.
	// bm25(search_fts) is lower-is-better; we negate it once here.
	// ORDER BY score DESC, id DESC: best relevance first, item-ID tie-
	// break for total ordering (see package-level discipline).
	//
	// The item predicates (source/scope/after/before/author, the
	// author-set restriction f.Authors and the conversation restriction
	// f.Conversations) come from itemPredicates,
	// the same construction ListItems and CountItems use, so the lexical
	// population and the browse population cannot drift. The restriction
	// lands in the same WHERE as MATCH, so it narrows the population
	// before ranking and LIMIT.
	conds := []string{"search_fts.kind = 'item'", "search_fts MATCH ?"}
	args := []any{matchExpr}
	itemConds, itemArgs := itemPredicates(f, "items.")
	conds = append(conds, itemConds...)
	args = append(args, itemArgs...)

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

// ChunkLexicalHit is one ranked FTS5 result from the chunk-kind rows:
// the chunk's internal ID and its BM25 score (higher-is-better).
// Callers hydrate the full chunk row separately via ChunksByIDsWithin.
type ChunkLexicalHit struct {
	ChunkID int64
	Score   float64
}

// LexicalSearchChunks runs an FTS5/BM25 query against the chunk-kind
// rows of search_fts (kind='chunk'), joined to the chunks table for
// first-class filter application in SQL. Returns (chunk_id, score)
// pairs in score-DESC order, capped at limit (0 = no cap).
//
// First-class filter dimensions (source, scope, after, before) are
// pushed into the SQL WHERE clause via a JOIN to the chunks table —
// the same push-down discipline as lexicalSearchImpl for items. The
// anyToken flag follows buildFTSMatchExprWith: false = AND (exact-
// token contract), true = OR (hybrid's chunk leg).
//
// A non-nil cf further keeps only chunks with >= 1 constituent passing
// it (see ConstituentFilter), evaluated in the same statement before
// ranking, so limit caps the admissible chunks rather than every chunk
// that matched. A cf with a present but empty ItemIDs set returns no hits
// without querying.
//
// f.Conversations restricts the chunks on their own (source, scope)
// (SR-12.4 item 7), in the same WHERE as MATCH, so an invisible chunk
// never takes a rank or a LIMIT slot. Restricted-empty returns no hits.
// f.Author and f.Authors are ignored (a chunk has no single author; use
// cf, whose Items carries them per constituent). Unrestricted adds no SQL.
func (s *Store) LexicalSearchChunks(ctx context.Context, text string, f ListFilter, cf *ConstituentFilter, limit int, anyToken bool) ([]ChunkLexicalHit, error) {
	matchExpr, ok := buildFTSMatchExprWith(text, anyToken)
	if !ok || cf.admitsNone() {
		return []ChunkLexicalHit{}, nil
	}

	conds := []string{"search_fts.kind = 'chunk'", "search_fts MATCH ?"}
	args := []any{matchExpr}
	if f.Source != "" {
		conds = append(conds, "c.source = ?")
		args = append(args, f.Source)
	}
	if f.Scope != "" {
		conds = append(conds, "c.scope = ?")
		args = append(args, f.Scope)
	}
	// Time-range filter: a chunk overlaps the requested [after, before]
	// window when its span [ts_start, ts_end] satisfies
	// ts_end >= after AND ts_start <= before. This is the correct full
	// overlap test — a chunk is included if any part of its temporal
	// span falls within the requested window.
	if !f.After.IsZero() {
		conds = append(conds, "c.ts_end >= ?")
		args = append(args, f.After.Unix())
	}
	if !f.Before.IsZero() {
		conds = append(conds, "c.ts_start <= ?")
		args = append(args, f.Before.Unix())
	}
	if pred, pargs := f.Conversations.sqlPredicate("c.source", "c.scope"); pred != "" {
		conds = append(conds, pred)
		args = append(args, pargs...)
	}
	if cf != nil {
		exists, existsArgs := constituentExists("c.constituent_item_ids", *cf)
		conds = append(conds, exists)
		args = append(args, existsArgs...)
	}

	q := `SELECT search_fts.ref_id, -bm25(search_fts) AS score
	      FROM search_fts
	      JOIN chunks c ON c.id = search_fts.ref_id
	      WHERE ` + strings.Join(conds, " AND ") + `
	      ORDER BY score DESC, search_fts.ref_id DESC`
	if limit > 0 {
		q += " LIMIT ?"
		args = append(args, limit)
	}

	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("store.LexicalSearchChunks: query: %w", err)
	}
	defer rows.Close()

	hits := make([]ChunkLexicalHit, 0)
	for rows.Next() {
		var h ChunkLexicalHit
		if err := rows.Scan(&h.ChunkID, &h.Score); err != nil {
			return nil, fmt.Errorf("store.LexicalSearchChunks: scan: %w", err)
		}
		hits = append(hits, h)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store.LexicalSearchChunks: rows: %w", err)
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
	return buildFTSMatchExprWith(text, false)
}

// buildFTSMatchExprWith is the joiner-parameterized form of
// buildFTSMatchExpr. anyToken=false yields implicit-AND (same string
// as buildFTSMatchExpr — pure lexical / E2); anyToken=true joins with
// ` OR ` between the quoted phrases (hybrid's lexical leg, per
// decision t2.o7w.id.ot; SR-5.1 hybrid contract).
//
// The per-token quoting/escaping is IDENTICAL in both modes: each
// token becomes a double-quoted FTS5 phrase with internal `"` doubled.
// Only the joiner between phrases changes. Because the quoted phrases
// are literal strings to FTS5, the `OR` keyword between them is a
// top-level FTS5 boolean operator and cannot be shadowed by a token
// value (a query token spelled `OR` would render as the phrase `"OR"`,
// not the operator).
func buildFTSMatchExprWith(text string, anyToken bool) (string, bool) {
	fields := strings.Fields(text)
	if len(fields) == 0 {
		return "", false
	}
	quoted := make([]string, 0, len(fields))
	for _, f := range fields {
		quoted = append(quoted, quoteFTSPhrase(f))
	}
	sep := " "
	if anyToken {
		sep = " OR "
	}
	return strings.Join(quoted, sep), true
}

// quoteFTSPhrase is the one per-word quoting of both message and Topic
// lexical search: the word as an FTS5 double-quoted phrase with each `"`
// doubled, so no input can inject an operator.
func quoteFTSPhrase(word string) string {
	return `"` + strings.ReplaceAll(word, `"`, `""`) + `"`
}
