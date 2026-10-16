package testkit

// Topic-data snapshots for model lifecycle and startup tests. Lifecycle
// snapshots are exact; startup snapshots isolate business data from outcomes.

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/store"
)

// ReadTopicDataSnapshot reads every logical Topic table and per-owner index,
// preserving value metadata and exact vector bytes. Call with writers stopped.
func ReadTopicDataSnapshot(t testing.TB, s *store.Store) map[string]string {
	t.Helper()
	return readTopicDataSnapshot(t, s, false)
}

// ReadTopicStartupDataSnapshot preserves every business column and per-owner
// FTS row across startup. Unlike ReadTopicDataSnapshot, it excludes only the
// eight value embedding-outcome columns, vectors and batch spacing: background
// embedding may change those before HTTP readiness. Call with writers stopped.
func ReadTopicStartupDataSnapshot(t testing.TB, s *store.Store) map[string]string {
	t.Helper()
	return readTopicDataSnapshot(t, s, true)
}

func readTopicDataSnapshot(t testing.TB, s *store.Store, startup bool) map[string]string {
	t.Helper()
	rows, err := s.DB().Query("SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'topic_%fts%' AND sql LIKE 'CREATE VIRTUAL TABLE%' ORDER BY name")
	if err != nil {
		t.Fatal(err)
	}
	tables := []string{"topics", "topic_owners", "topic_values", "topic_keys", "topic_stages", "topic_vectors", "topic_batch_spacing", "topic_key_version_counter"}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		tables = append(tables, name)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	for _, table := range tables {
		if startup && (table == "topic_vectors" || table == "topic_batch_spacing") {
			continue
		}
		columnsSQL := "*"
		if startup && table == "topic_values" {
			columnsSQL = "value_number, owner_id, topic_id, position, bytes, byte_length, hash, staged_by, removed, removed_by, collapsed, collapsed_by"
		}
		if strings.Contains(table, "_fts_") {
			columnsSQL = "rowid, *"
		}
		rows, err := s.DB().Query("SELECT " + columnsSQL + " FROM " + table)
		if err != nil {
			t.Fatal(err)
		}
		columns, err := rows.Columns()
		if err != nil {
			rows.Close()
			t.Fatal(err)
		}
		var contents []string
		for rows.Next() {
			values := make([]any, len(columns))
			targets := make([]any, len(columns))
			for i := range values {
				targets[i] = &values[i]
			}
			if err := rows.Scan(targets...); err != nil {
				rows.Close()
				t.Fatal(err)
			}
			encoded, err := json.Marshal(values)
			if err != nil {
				rows.Close()
				t.Fatal(err)
			}
			contents = append(contents, string(encoded))
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			t.Fatal(err)
		}
		slices.Sort(contents)
		out[table] = strings.Join(contents, "\n")
	}
	return out
}
