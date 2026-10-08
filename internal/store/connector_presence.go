package store

// The read side of presence-derived deletes (SR-5.4, SR-2.2). A
// connector that has completely re-read a range of one conversation
// reports the messages present in it (ingest.PresenceReport), and the
// connector message path in internal/core deletes the stored items of
// that range the report does not name, through its usual delete path
// (ApplyConnectorDelete). This file only lists the candidates: it
// writes nothing, and it needs no migration. The time range is searched
// on 001's items_by_scope_time index (source, scope, timestamp); a
// thread's range on 011's items_by_thread_key index (source, scope,
// thread key), whose WHERE term is spelled exactly as that index is
// (threadKeyMatch).

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/gabemahoney/recall/internal/coretype"
)

// ConnectorRangeItem is one stored connector item of a conversation in
// a time range: a candidate for a presence-derived delete.
type ConnectorRangeItem struct {
	// ItemID is the item's ID.
	ItemID int64
	// ExternalID is the item's external ID in its source (instance).
	ExternalID string
	// ThreadKey is the item's thread key (coretype.MetaThreadKey), or ""
	// when it has none (or its metadata is not a JSON object carrying a
	// string key).
	ThreadKey string
}

// ConnectorItemsInRange returns the connector items (items with
// connector data, so never a legacy item) of (source, scope) whose
// timestamp, in unix seconds, is within [from, to], with their thread
// keys, in timestamp then ID order. A non-empty threadKey returns only
// the items carrying that thread key (a thread's root and replies). An
// empty range (to before from) returns none. Read only.
func (s *Store) ConnectorItemsInRange(ctx context.Context, source, scope, threadKey string, from, to int64) ([]ConnectorRangeItem, error) {
	if to < from {
		return nil, nil
	}
	var (
		rows *sql.Rows
		err  error
	)
	if threadKey == "" {
		rows, err = s.db.QueryContext(ctx, `
			SELECT id, external_id,
			       CASE WHEN json_valid(metadata_json)
			            THEN json_extract(metadata_json, '$.`+coretype.MetaThreadKey+`') END
			FROM items
			WHERE source = ? AND scope = ?
			  AND timestamp >= ? AND timestamp <= ?
			  AND EXISTS (SELECT 1 FROM connector_items ci WHERE ci.item_id = items.id)
			ORDER BY timestamp, id`,
			source, scope, from, to,
		)
	} else {
		rows, err = s.db.QueryContext(ctx, `
			SELECT id, external_id, json_extract(metadata_json, '$.`+coretype.MetaThreadKey+`')
			FROM items
			WHERE source = ? AND scope = ?
			  AND `+threadKeyMatch+`
			  AND timestamp >= ? AND timestamp <= ?
			  AND EXISTS (SELECT 1 FROM connector_items ci WHERE ci.item_id = items.id)
			ORDER BY timestamp, id`,
			source, scope, threadKey, from, to,
		)
	}
	if err != nil {
		return nil, fmt.Errorf("store.ConnectorItemsInRange: %w", err)
	}
	defer rows.Close()
	var out []ConnectorRangeItem
	for rows.Next() {
		var (
			it  ConnectorRangeItem
			key sql.NullString
		)
		if err := rows.Scan(&it.ItemID, &it.ExternalID, &key); err != nil {
			return nil, fmt.Errorf("store.ConnectorItemsInRange: scan: %w", err)
		}
		it.ThreadKey = key.String
		out = append(out, it)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store.ConnectorItemsInRange: %w", err)
	}
	return out, nil
}
