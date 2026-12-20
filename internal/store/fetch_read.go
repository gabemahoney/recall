package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
)

// FetchBatchSize bounds read-ahead while core decides whether another complete
// answer can fit. Even a large pending queue retains at most one such batch.
const FetchBatchSize = 32

// FetchItem is the narrow stored projection used by full-text fetch. It has no
// external ID, arbitrary metadata, annotations or other hydrated records.
type FetchItem struct {
	ID               int64
	Source           string
	Scope            string
	ConversationName string
	ConversationKind string
	Timestamp        time.Time
	Author           string
	SourceRef        string
	Text             string
}

// ReadFetchSnapshot visits bounded batches of ids in their supplied order, all
// in one read-only transaction. Each map contains only visible rows, so absent
// and invisible IDs are indistinguishable. visit returns false to stop before
// the next batch; response sizing and classification belong to the caller.
// The callback runs after the batch's rows are closed and must not retain an
// unused batch. The transaction never leaves this package.
func (s *Store) ReadFetchSnapshot(ctx context.Context, ids []int64, r ConversationRestriction, visit func([]int64, map[int64]FetchItem) (bool, error)) (err error) {
	if len(ids) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return fmt.Errorf("store.ReadFetchSnapshot: begin read tx: %w", err)
	}
	defer func() {
		// Rollback releases a read snapshot on success, error or panic. A
		// cancelled context may already have rolled it back.
		if rollbackErr := tx.Rollback(); rollbackErr != nil && !errors.Is(rollbackErr, sql.ErrTxDone) {
			err = errors.Join(err, fmt.Errorf("store.ReadFetchSnapshot: release read tx: %w", rollbackErr))
		}
	}()
	for start := 0; start < len(ids); start += FetchBatchSize {
		batch := ids[start:min(start+FetchBatchSize, len(ids))]
		items, err := fetchItemsOn(ctx, tx, batch, r)
		if err != nil {
			return err
		}
		more, err := visit(batch, items)
		if err != nil {
			return err
		}
		if !more {
			return nil
		}
	}
	return nil
}

func fetchItemsOn(ctx context.Context, q queryer, ids []int64, r ConversationRestriction) (out map[int64]FetchItem, err error) {
	placeholders := make([]string, len(ids))
	args := make([]any, len(ids))
	for i, id := range ids {
		placeholders[i], args[i] = "?", id
	}
	statement := `SELECT id, source, scope, timestamp, author, source_ref, text, metadata_json
		FROM items WHERE id IN (` + strings.Join(placeholders, ",") + `)`
	if predicate, params := r.sqlPredicate("source", "scope"); predicate != "" {
		statement += " AND " + predicate
		args = append(args, params...)
	}
	rows, err := q.QueryContext(ctx, statement, args...)
	if err != nil {
		return nil, fmt.Errorf("store.ReadFetchSnapshot: query items: %w", err)
	}
	defer func() {
		if closeErr := rows.Close(); closeErr != nil {
			out = nil
			err = errors.Join(err, fmt.Errorf("store.ReadFetchSnapshot: close rows: %w", closeErr))
		}
	}()
	out = make(map[int64]FetchItem, len(ids))
	for rows.Next() {
		var item FetchItem
		var scope, author, sourceRef sql.NullString
		var timestamp int64
		var metadata string
		if err := rows.Scan(&item.ID, &item.Source, &scope, &timestamp, &author, &sourceRef, &item.Text, &metadata); err != nil {
			return nil, fmt.Errorf("store.ReadFetchSnapshot: scan item: %w", err)
		}
		item.Scope, item.Author, item.SourceRef = scope.String, author.String, sourceRef.String
		item.ConversationName, item.ConversationKind = coretype.ConversationAtIngest(metadata)
		item.Timestamp = time.Unix(timestamp, 0).UTC()
		out[item.ID] = item
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store.ReadFetchSnapshot: rows: %w", err)
	}
	return out, nil
}
