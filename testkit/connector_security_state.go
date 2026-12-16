package testkit

// Read-only inspection of every migration-022 table column, including transient
// purge rows. Values go only to the visitor; errors contain locations, not data.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/gabemahoney/recall/internal/store"
)

// InspectConnectorSecurityStateDir visits every cell in the six credential and
// purge tables and returns their row counts (including empty tables). It opens
// and closes its own WAL reader, as ReadQueryLogStateDir does. The caller must
// keep transient states still until this bounded inspection returns.
func InspectConnectorSecurityStateDir(ctx context.Context, stateDir string, visit func(location string, data []byte)) (map[string]int, error) {
	if visit == nil {
		return nil, errors.New("connector security inspection: missing visitor")
	}
	ctx, cancel := context.WithTimeout(ctx, ProbeBackstopTimeout)
	defer cancel()
	s, err := store.Open(stateDir)
	if err != nil {
		return nil, errors.New("connector security inspection: open state failed")
	}
	defer func() { _ = s.Close() }()
	counts := make(map[string]int)
	for _, table := range []string{
		"connector_credentials", "connector_credential_request_counts", "connector_tenants",
		"connector_purges", "connector_purge_population", "connector_purge_conversations",
	} {
		n, err := inspectConnectorSecurityTable(ctx, s.DB(), table, visit)
		if err != nil {
			return nil, err
		}
		counts[table] = n
	}
	return counts, nil
}

func inspectConnectorSecurityTable(ctx context.Context, db *sql.DB, table string, visit func(string, []byte)) (int, error) {
	// table comes only from the fixed list above. SELECT * deliberately includes
	// every column, so a new column cannot silently fall outside the sweep.
	rows, err := db.QueryContext(ctx, "SELECT * FROM "+table)
	if err != nil {
		return 0, fmt.Errorf("connector security inspection: %s query failed", table)
	}
	defer func() { _ = rows.Close() }()
	columns, err := rows.Columns()
	if err != nil {
		return 0, fmt.Errorf("connector security inspection: %s columns failed", table)
	}
	n := 0
	for rows.Next() {
		values := make([]any, len(columns))
		dest := make([]any, len(columns))
		for i := range dest {
			dest[i] = &values[i]
		}
		if err := rows.Scan(dest...); err != nil {
			return 0, fmt.Errorf("connector security inspection: %s row %d scan failed", table, n+1)
		}
		n++
		for i, value := range values {
			var data []byte
			switch v := value.(type) {
			case nil:
			case []byte:
				data = v
			default:
				data = []byte(fmt.Sprint(v))
			}
			visit(fmt.Sprintf("%s row %d column %s", table, n, columns[i]), data)
		}
	}
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("connector security inspection: %s iteration failed", table)
	}
	return n, nil
}
