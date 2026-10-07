package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
)

// ErrNotFound signals that a lookup returned no matching row. Callers
// distinguish "no match" (recoverable) from IO errors this way.
var ErrNotFound = errors.New("store: not found")

// searchKindItem is the value written to the FTS `kind` UNINDEXED
// column for item-text rows. E7 will add a separate kind for chunk text.
const searchKindItem = "item"

// InsertItem inserts one canonical item, its FTS row, and optionally a
// pending-work entry, all inside a single transaction. This is the
// SR-1.5 guarantee in code form: a rolled-back insert leaves NO FTS
// residue because there was never a separate commit for it.
//
// The passed-in Item.ID is ignored on entry; the assigned rowid is
// written back into the returned Item. The FTS row's rowid is set to
// the item's rowid so item text and (later) chunk text can share one
// FTS table while remaining routable by (kind, ref_id).
//
// If pending is non-empty, one row per entry is enqueued in the same
// transaction. This is how ingest declares "created this item, please
// chunk/embed/propagate" atomically with the insert.
func (s *Store) InsertItem(ctx context.Context, it coretype.Item, pending ...PendingWork) (coretype.Item, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return coretype.Item{}, fmt.Errorf("store.InsertItem: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	it, err = s.insertItemTx(ctx, tx, it, pending...)
	if err != nil {
		return coretype.Item{}, fmt.Errorf("store.InsertItem: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return coretype.Item{}, fmt.Errorf("store.InsertItem: commit: %w", err)
	}
	return it, nil
}

// insertItemTx is InsertItem's body inside a caller-owned transaction:
// the items row, its FTS row and the pending rows. Shared with
// InsertConnectorItem so both write an item identically.
func (s *Store) insertItemTx(ctx context.Context, tx *sql.Tx, it coretype.Item, pending ...PendingWork) (coretype.Item, error) {
	metadata := it.MetadataJSON
	if metadata == "" {
		metadata = "{}"
	}

	res, err := tx.ExecContext(ctx, `
		INSERT INTO items (source, external_id, scope, timestamp, author, source_ref, text, metadata_json)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		it.Source, it.ExternalID, nullString(it.Scope),
		it.Timestamp.Unix(), nullString(it.Author), nullString(it.SourceRef),
		it.Text, metadata,
	)
	if err != nil {
		return coretype.Item{}, fmt.Errorf("insert item: %w", err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		return coretype.Item{}, fmt.Errorf("last insert id: %w", err)
	}
	it.ID = id

	// FTS row shares the item rowid, tagged as an "item" row so chunks
	// can later coexist in the same index (SR-1.5 forward-compat).
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO search_fts (rowid, text, kind, ref_id)
		VALUES (?, ?, ?, ?)`,
		id, it.Text, searchKindItem, id,
	); err != nil {
		return coretype.Item{}, fmt.Errorf("insert FTS: %w", err)
	}

	for _, p := range pending {
		if err := s.enqueuePendingTx(ctx, tx, p); err != nil {
			return coretype.Item{}, fmt.Errorf("enqueue pending: %w", err)
		}
	}
	return it, nil
}

// ItemExistsByID reports whether an item row exists for the given
// internal ID. Used by callers (core.Annotate) that need a typed
// not-found before starting a write path; a plain row-count probe
// keeps the check cheap and read-only.
func (s *Store) ItemExistsByID(ctx context.Context, id int64) (bool, error) {
	var one int
	err := s.db.QueryRowContext(ctx, `SELECT 1 FROM items WHERE id = ?`, id).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("store.ItemExistsByID: %w", err)
	}
	return true, nil
}

// HasItemsBySource reports whether the items table holds ANY row with
// the given source. Used by the cold-start trigger in internal/serve to
// decide whether a source's backfill has ever completed: a fresh state
// directory returns false, a directory that has ingested even one row
// of that source returns true. The predicate is intentionally
// coarse-grained — the backfill decides its own resumption via
// per-channel HWMs, so the store-level check only has to answer
// "has this ever run?" rather than "is the backfill complete?".
//
// Kept next to ItemExistsByID because both are read-only probes used
// by the same category of caller (a start-of-run guard that decides
// whether to schedule work).
func (s *Store) HasItemsBySource(ctx context.Context, source string) (bool, error) {
	if source == "" {
		return false, fmt.Errorf("store.HasItemsBySource: source is required")
	}
	var one int
	err := s.db.QueryRowContext(ctx,
		`SELECT 1 FROM items WHERE source = ? LIMIT 1`, source).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("store.HasItemsBySource: %w", err)
	}
	return true, nil
}

// ItemIdentifier is the minimal identity triple for an item — the
// internal ID plus the (source, external_id) natural key. Returned by
// probes that need to drive follow-up per-item work (the forget
// subcommand's delete-cascade driver) without hydrating full item bodies.
type ItemIdentifier struct {
	ID         int64
	Source     string
	ExternalID string
}

// ListItemIdentifiersBySourceScope returns identifiers for every item
// with the given (source, scope). Ordered by id ASC for deterministic
// iteration. Used by the `recall ingest slack forget <channel-id>`
// driver (via internal/serve) to enumerate the items whose deletion
// cascade must run. Kept as a lightweight identifier-only read so a
// channel with thousands of items does not pull every text body into
// memory when only IDs are needed.
//
// An empty scope is allowed for callers that legitimately query
// unscoped items; passing "" here is NOT overloaded to mean "any
// scope". Empty source is rejected because every caller has a source.
func (s *Store) ListItemIdentifiersBySourceScope(ctx context.Context, source, scope string) ([]ItemIdentifier, error) {
	return s.ListItemIdentifiersBySourceScopeWithin(ctx, source, scope, Unrestricted())
}

// ListItemIdentifiersBySourceScopeWithin is ListItemIdentifiersBySourceScope
// under a conversation restriction (SR-12.4 item 12, the operator forget
// enumeration). The restriction is applied in the same statement, so a
// (source, scope) outside a restricted set yields exactly what a
// nonexistent one yields: an empty, non-nil slice. Unrestricted issues the
// same SQL as ListItemIdentifiersBySourceScope always has.
func (s *Store) ListItemIdentifiersBySourceScopeWithin(ctx context.Context, source, scope string, r ConversationRestriction) ([]ItemIdentifier, error) {
	if source == "" {
		return nil, fmt.Errorf("store.ListItemIdentifiersBySourceScopeWithin: source is required")
	}
	q := `
		SELECT id, source, external_id FROM items
		WHERE source = ? AND scope = ?`
	args := []any{source, scope}
	if pred, pargs := r.sqlPredicate("source", "scope"); pred != "" {
		q += " AND " + pred
		args = append(args, pargs...)
	}
	q += `
		ORDER BY id ASC`
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("store.ListItemIdentifiersBySourceScopeWithin: query: %w", err)
	}
	defer rows.Close()
	out := make([]ItemIdentifier, 0)
	for rows.Next() {
		var it ItemIdentifier
		if err := rows.Scan(&it.ID, &it.Source, &it.ExternalID); err != nil {
			return nil, fmt.Errorf("store.ListItemIdentifiersBySourceScopeWithin: scan: %w", err)
		}
		out = append(out, it)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store.ListItemIdentifiersBySourceScopeWithin: rows: %w", err)
	}
	return out, nil
}

// LookupItemByExternalID returns the canonical item identified by
// (source, external ID) or ErrNotFound. Annotations are not populated —
// use ListItems with WithAnnotations when the caller needs them.
func (s *Store) LookupItemByExternalID(ctx context.Context, source, externalID string) (coretype.Item, error) {
	return s.LookupItemByExternalIDWithin(ctx, source, externalID, Unrestricted())
}

// LookupItemByExternalIDWithin is LookupItemByExternalID under a
// conversation restriction (SR-12.4 item 9, annotate's external-ID
// reference). The restriction is applied in the same statement, so an
// item outside a restricted set yields exactly what a nonexistent one
// yields: ErrNotFound. Unrestricted issues the same SQL, and returns the
// same error texts, as LookupItemByExternalID always has.
func (s *Store) LookupItemByExternalIDWithin(ctx context.Context, source, externalID string, r ConversationRestriction) (coretype.Item, error) {
	q := `
		SELECT id, source, external_id, scope, timestamp, author, source_ref, text, metadata_json
		FROM items
		WHERE source = ? AND external_id = ?`
	args := []any{source, externalID}
	if pred, pargs := r.sqlPredicate("source", "scope"); pred != "" {
		q += " AND " + pred
		args = append(args, pargs...)
	}
	row := s.db.QueryRowContext(ctx, q, args...)
	it, err := scanItem(row)
	if errors.Is(err, sql.ErrNoRows) {
		return coretype.Item{}, ErrNotFound
	}
	if err != nil {
		return coretype.Item{}, fmt.Errorf("store.LookupItemByExternalID: %w", err)
	}
	return it, nil
}

// ItemsByIDs returns the canonical items for the given internal ID
// list, in the returned map keyed by ID. Missing IDs (deleted or
// never-existed) are simply absent from the map — callers decide
// whether that's an error at their layer.
//
// One SELECT with an IN-list rather than N point lookups; the caller
// site (envelope construction, internal/core/chunkify.go) needs to
// hydrate the non-hit constituents of an admitted chunk, and a batch
// keeps that off the per-item hot path. Annotations are NOT populated
// — the envelope construction stage does not read them, and asking for
// them would cost an extra JOIN we do not need.
//
// An empty or nil id list returns an empty map (never nil) so callers
// can range without a length check.
func (s *Store) ItemsByIDs(ctx context.Context, ids []int64) (map[int64]coretype.Item, error) {
	return itemsByIDsOn(ctx, s.db, ids, Unrestricted())
}

// itemsByIDsOn is the ItemsByIDs body factored to accept any queryer
// so snapshot-spanning read paths (see ReadChunkifySnapshot) can hydrate
// items in the same WAL read snapshot as the ChunksForItems lookup.
//
// r is the conversation restriction (SR-12.4 items 6-8), applied in the
// same statement: an item outside a restricted set is absent from the map
// exactly as a nonexistent one is. The snapshot readers pass the caller's
// restriction so a chunk hydration never returns an invisible item, even
// though a visible chunk's constituents share its conversation (WriteChunk
// enforces one source and scope per chunk). Unrestricted issues the same
// SQL as before.
func itemsByIDsOn(ctx context.Context, qer queryer, ids []int64, r ConversationRestriction) (map[int64]coretype.Item, error) {
	out := make(map[int64]coretype.Item, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	ph := make([]string, len(ids))
	args := make([]any, len(ids))
	for i, id := range ids {
		ph[i] = "?"
		args[i] = id
	}
	q := `SELECT id, source, external_id, scope, timestamp, author, source_ref, text, metadata_json
	      FROM items WHERE id IN (` + strings.Join(ph, ",") + `)`
	if pred, pargs := r.sqlPredicate("source", "scope"); pred != "" {
		q += " AND " + pred
		args = append(args, pargs...)
	}
	rows, err := qer.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("store.ItemsByIDs: query: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		it, err := scanItem(rows)
		if err != nil {
			return nil, fmt.Errorf("store.ItemsByIDs: scan: %w", err)
		}
		out[it.ID] = it
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store.ItemsByIDs: rows: %w", err)
	}
	return out, nil
}

// ListFilter captures the predicates the browse query (Task 5) needs.
// Zero-value fields are treated as "no restriction" — Source == "" means
// any source, After.IsZero() means no lower bound, etc.
type ListFilter struct {
	Source string
	Scope  string
	After  time.Time
	Before time.Time
	Author string

	// Limit caps the number of returned rows. Zero means "no explicit
	// limit"; callers that want everything must say so with a large
	// number to make the intent visible at the call site.
	Limit int

	// WithAnnotations, when true, populates Item.Annotations for each
	// row. It costs one extra query total (batched, not per-row) so
	// it's cheap to ask for.
	WithAnnotations bool

	// Conversations restricts rows to a conversation set (SR-12.4). It is
	// applied in the shared item predicates (itemPredicates), so ListItems,
	// CountItems, the lexical search and the chunk constituent existence
	// check all inherit it from one construction, before ORDER BY, LIMIT
	// and COUNT. The zero value is unrestricted and adds no SQL; see
	// ConversationRestriction for the invariant.
	Conversations ConversationRestriction

	// Authors restricts rows to items whose author is one of these IDs
	// (SR-9.1, the poster filter's resolved poster set). It has three
	// states, told apart by presence rather than length:
	//
	//   - nil: unused. No SQL text and no bind parameter are added, so the
	//     statement is identical to one built without the field.
	//   - non-nil, non-empty: only items authored by one of the IDs match.
	//   - non-nil, empty: nothing matches. An empty set is never "no
	//     restriction" (the SR-12.4 empty-set rule, as for Conversations).
	//
	// Like Conversations it is applied in the shared item predicates
	// (itemPredicates), so ListItems, CountItems, the lexical search and
	// the chunk constituent existence check all inherit it, ANDed with
	// every other predicate, before ORDER BY, LIMIT and COUNT. The set
	// binds as ONE JSON-array parameter unnested by json_each, so a set
	// of any size stays within SQLite's bind-parameter limit. Items with
	// no author never match a non-nil set.
	Authors []string
}

// authorSetPredicate is the one SQL construction of ListFilter.Authors
// over the author column col. A nil set returns ("", nil): no SQL and no
// argument. A non-nil set, the empty set included, returns an IN over
// json_each of one JSON-array parameter; the empty set unnests to no row,
// so the IN matches nothing.
func authorSetPredicate(col string, authors []string) (string, []any) {
	if authors == nil {
		return "", nil
	}
	// Marshalling a []string cannot fail; a non-nil empty slice is "[]".
	b, _ := json.Marshal(authors)
	return col + " IN (SELECT value FROM json_each(?))", []any{string(b)}
}

// whereClause builds the shared first-class WHERE fragment (and its
// positional args) for the five SQL-pushable ListFilter predicates
// (source/scope/after/before/author). It returns the fragment WITHOUT a
// leading "WHERE" (empty string when no predicate is set) so callers can
// compose it into either a SELECT ... or a SELECT COUNT(*). Extracted so
// ListItems and CountItems share ONE construction and cannot drift (a
// count over a different predicate set than its paired list would be a
// silent correctness bug).
func whereClause(f ListFilter) (string, []any) {
	conds, args := itemPredicates(f, "")
	if len(conds) == 0 {
		return "", nil
	}
	return " WHERE " + strings.Join(conds, " AND "), args
}

// itemPredicates is the one construction of the five first-class item
// predicates (source/scope/after/before/author), plus the author-set
// restriction (f.Authors, only when non-nil) and the conversation
// restriction (f.Conversations, last, and only when restricted), and their
// positional args, each column qualified with prefix ("" for the bare
// items table, "items." in the lexical join, "i." for an aliased join).
// whereClause composes it for ListItems and CountItems; lexicalSearchImpl
// composes it for the lexical item search; constituentExists composes it
// to evaluate the same predicates per chunk constituent, so the item paths
// and the chunk admission pre-filter cannot drift.
func itemPredicates(f ListFilter, prefix string) ([]string, []any) {
	var (
		conds []string
		args  []any
	)
	if f.Source != "" {
		conds = append(conds, prefix+"source = ?")
		args = append(args, f.Source)
	}
	if f.Scope != "" {
		conds = append(conds, prefix+"scope = ?")
		args = append(args, f.Scope)
	}
	if !f.After.IsZero() {
		conds = append(conds, prefix+"timestamp >= ?")
		args = append(args, f.After.Unix())
	}
	if !f.Before.IsZero() {
		conds = append(conds, prefix+"timestamp <= ?")
		args = append(args, f.Before.Unix())
	}
	if f.Author != "" {
		conds = append(conds, prefix+"author = ?")
		args = append(args, f.Author)
	}
	if pred, pargs := authorSetPredicate(prefix+"author", f.Authors); pred != "" {
		conds = append(conds, pred)
		args = append(args, pargs...)
	}
	if pred, pargs := f.Conversations.sqlPredicate(prefix+"source", prefix+"scope"); pred != "" {
		conds = append(conds, pred)
		args = append(args, pargs...)
	}
	return conds, args
}

// ListItems returns matching items newest-first. Returns an empty slice
// (not an error) when nothing matches — the browse query treats "no
// results" as a normal outcome.
//
// A restricted page (f.Conversations restricted and f.Limit > 0) picks
// its IDs first, in a subquery with the same WHERE, ORDER BY and LIMIT,
// then reads only those rows in the same order: the same rows, in the
// same order, as the single statement. The subquery is answered from
// items_by_conversation_recency (migration 010) alone, reading at most
// f.Limit entries per visible conversation, so the page costs the same
// whatever the size of the visible population. Unrestricted and
// unlimited reads issue the single statement unchanged.
func (s *Store) ListItems(ctx context.Context, f ListFilter) ([]coretype.Item, error) {
	where, args := whereClause(f)

	q := `SELECT id, source, external_id, scope, timestamp, author, source_ref, text, metadata_json
	      FROM items`
	switch {
	case f.Conversations.IsRestricted() && f.Limit > 0:
		q += " WHERE id IN (SELECT id FROM items" + where + " ORDER BY timestamp DESC, id DESC LIMIT ?)"
		q += " ORDER BY timestamp DESC, id DESC"
		args = append(args, f.Limit)
	default:
		q += where
		q += " ORDER BY timestamp DESC, id DESC"
		if f.Limit > 0 {
			q += " LIMIT ?"
			args = append(args, f.Limit)
		}
	}

	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("store.ListItems: query: %w", err)
	}
	defer rows.Close()

	items := make([]coretype.Item, 0)
	for rows.Next() {
		it, err := scanItem(rows)
		if err != nil {
			return nil, fmt.Errorf("store.ListItems: scan: %w", err)
		}
		items = append(items, it)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store.ListItems: rows: %w", err)
	}

	if f.WithAnnotations && len(items) > 0 {
		if err := s.attachAnnotations(ctx, items); err != nil {
			return nil, fmt.Errorf("store.ListItems: attach annotations: %w", err)
		}
	}
	return items, nil
}

// CountItems returns the number of items matching the first-class
// predicates in f. It applies the SAME WHERE clause as ListItems
// (source/scope/after/before/author) but issues a SELECT COUNT(*) with
// no ORDER BY and no LIMIT, so it is served entirely by the items
// indexes (or, restricted, by item_conversation_counts; see below).
//
// It intentionally ignores f.Limit and f.WithAnnotations — a total is a
// property of the matching population, not of any one page, and pair
// predicates are evaluated in Go (not SQL), so the annotation-bearing
// pair-filtered count is computed by the caller from the browse page
// fetch's rows, not here (see core.browseQueryWithTotal).
//
// A restricted count with no time, author or author-set predicate is
// answered from item_conversation_counts (migration 010), one row per
// visible conversation, instead of one index entry per visible item
// (that table has no author column, so an author-set count always reads
// items). The table
// carries the same source and scope columns as items, so the same
// whereClause construction (source, scope and the restriction) applies
// to it unchanged, and its triggers keep each row equal to the items
// count of its (source, scope) in the same transaction as every write.
// Items with no scope are in no row and match no restriction, so the
// sum equals the COUNT(*) over items. Every other count, and every
// unrestricted one, issues the items COUNT(*) unchanged.
//
// Snapshot caveat: CountItems and the paired ListItems call are two
// separate statements. A concurrent insert landing between them can skew
// the reported total against the returned page by one row. This is
// acceptable for a browse total-matching hint; if it ever needs
// tightening, read_snapshot.go (ReadChunkifySnapshot) is the in-repo
// precedent for a snapshot-spanning read.
func (s *Store) CountItems(ctx context.Context, f ListFilter) (int64, error) {
	where, args := whereClause(f)
	q := "SELECT COUNT(*) FROM items" + where
	if f.Conversations.IsRestricted() && f.After.IsZero() && f.Before.IsZero() && f.Author == "" && f.Authors == nil {
		q = "SELECT COALESCE(SUM(n), 0) FROM item_conversation_counts" + where
	}

	var n int64
	if err := s.db.QueryRowContext(ctx, q, args...).Scan(&n); err != nil {
		return 0, fmt.Errorf("store.CountItems: query: %w", err)
	}
	return n, nil
}

// attachAnnotations fetches all annotations for the given item slice in
// one query and distributes them into each item's Annotations field.
// Chosen over a per-item query so N-item pages remain one round trip.
func (s *Store) attachAnnotations(ctx context.Context, items []coretype.Item) error {
	return attachAnnotationsOn(ctx, s.db, items)
}

// attachAnnotationsOn is the attachAnnotations body factored to accept
// any queryer, so a snapshot-spanning read path (ReadDirectChunkSnapshot)
// can attach annotations in the same WAL read snapshot as the item rows
// they belong to.
func attachAnnotationsOn(ctx context.Context, qer queryer, items []coretype.Item) error {
	if len(items) == 0 {
		return nil
	}
	idx := make(map[int64]int, len(items))
	placeholders := make([]string, len(items))
	args := make([]any, len(items))
	for i, it := range items {
		idx[it.ID] = i
		placeholders[i] = "?"
		args[i] = it.ID
	}

	q := `SELECT id, item_id, kind, key, value, attached_at
	      FROM annotations
	      WHERE item_id IN (` + strings.Join(placeholders, ",") + `)
	      ORDER BY attached_at ASC, id ASC`

	rows, err := qer.QueryContext(ctx, q, args...)
	if err != nil {
		return err
	}
	defer rows.Close()

	for rows.Next() {
		var (
			a          coretype.Annotation
			kind       string
			value      sql.NullString
			attachedAt int64
		)
		if err := rows.Scan(&a.ID, &a.ItemID, &kind, &a.Key, &value, &attachedAt); err != nil {
			return err
		}
		a.Kind = coretype.AnnotationKind(kind)
		if value.Valid {
			a.Value = value.String
		}
		a.AttachedAt = time.Unix(attachedAt, 0).UTC()
		i, ok := idx[a.ItemID]
		if !ok {
			continue
		}
		items[i].Annotations = append(items[i].Annotations, a)
	}
	return rows.Err()
}

// rowScanner unifies *sql.Row and *sql.Rows so scanItem serves both.
type rowScanner interface {
	Scan(dest ...any) error
}

func scanItem(r rowScanner) (coretype.Item, error) {
	var (
		it        coretype.Item
		scope     sql.NullString
		author    sql.NullString
		sourceRef sql.NullString
		timestamp int64
	)
	if err := r.Scan(&it.ID, &it.Source, &it.ExternalID, &scope, &timestamp,
		&author, &sourceRef, &it.Text, &it.MetadataJSON); err != nil {
		return coretype.Item{}, err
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
	return it, nil
}

// nullString maps an empty string to SQL NULL. The items schema treats
// omitted optional fields as NULL rather than empty strings so
// "unspecified" and "explicitly empty" remain distinguishable.
func nullString(s string) any {
	if s == "" {
		return nil
	}
	return s
}
