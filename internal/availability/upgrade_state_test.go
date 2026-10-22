package availability_test

// Unit tests for the durable upgrade-state row's writer, reader and
// schema (upgrade_writer.go, upgrade_reader.go, upgrade_schema.go): the
// target model the row records at entry, the re-embed pass's
// resume key, and the migration of tables created before either
// existed.
//
// Coverage:
//
//   - The writer on a fresh database: SetInProgressFor records the
//     target and no resume key; SetInProgressAt records the target, the
//     counters and the resume key (the zero key included);
//     SetInProgress updates the counters, keeps a recorded target and
//     drops the key, and leaves the target unrecorded on an absent row;
//     an entry (SetInProgressFor) over a keyed row leaves no key; a
//     re-entry records its own target; Clear removes the target and the
//     key with the row. Every write leaves the table with every column.
//   - SetInProgressFor and SetInProgressAt refuse an empty target,
//     negative counters and a negative resume key, leaving the row as
//     it was.
//   - The two older table generations holding an in-progress row (an
//     upgrade in flight across a version bump): the pre-target-model table
//     (no target_model) and the pre-resume-key table (target_model, no
//     resume key columns). The reader returns the row with what the
//     table has (no target, or the target; no key) and no error, on a
//     read-write handle and on a read-only one (`recall status`), and
//     never adds a column; each write (SetInProgress, SetInProgressFor,
//     SetInProgressAt, Clear) adds every missing column and keeps the
//     row's values where it does not set them.
//   - EnsureUpgradeStateSchema refuses a nil transaction and is
//     idempotent on a fresh database and on both older tables.
//   - UpgradeInProgressTx, the upgrade gate the store's ordinary vector
//     writes read in their own transaction: true only for a row
//     marked in progress, keyed or not, on the current table and on both
//     older ones; false with no table, no row, a cleared row or a row
//     not marked in progress; an error, never "no upgrade", for any
//     other read failure, and for a nil transaction.
//
// # Out of scope
//
//   - The upgrade probe over the reader, including a table whose
//     columns hold the wrong types: probes_test.go.
//   - Flip's clear on a pre-target-model table, and how entry, the re-embed
//     loop and the engine use the recorded target and the resume key:
//     internal/upgrade.
//   - Two processes migrating at once: the column checks and the ALTERs
//     run inside the write's IMMEDIATE transaction, so the second waits
//     for the first's commit; no test here can hold a writer at that
//     point without a seam the writer does not have.

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"path/filepath"
	"slices"
	"testing"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/testkit"
)

// upgradeStateOtherModel is a second target model beside
// testkit.UpgradeFakeModelIDBeta: a re-entry toward another model.
const upgradeStateOtherModel = "availability-unit-model-gamma"

// upgradeStateBusyTimeoutMS is the busy_timeout of the databases these
// tests open by hand.
const upgradeStateBusyTimeoutMS = 10_000

// upgradeStateTargetOnlyCreateTableSQL is the upgrade_state table as
// created after it recorded the target and before it saved a
// resume key: target_model, no resume_item_id or
// resume_chunk_id. A frozen snapshot of that shape, so it spells its
// identifiers. testkit's legacy fixtures (LegacyUpgradeStateCreateTableSQL,
// SeedLegacyUpgradeState) build only the older pre-target-model table.
const upgradeStateTargetOnlyCreateTableSQL = `
CREATE TABLE upgrade_state (
    id           INTEGER PRIMARY KEY CHECK (id = 1),
    in_progress  INTEGER NOT NULL DEFAULT 0 CHECK (in_progress IN (0, 1)),
    done         INTEGER NOT NULL DEFAULT 0 CHECK (done >= 0),
    total        INTEGER NOT NULL DEFAULT 0 CHECK (total >= 0),
    target_model TEXT
);`

// upgradeStateAllColumns are the columns of the current table, in
// table order: what every write leaves, whatever table it found.
var upgradeStateAllColumns = []string{
	availability.UpgradeStateColID,
	availability.UpgradeStateColInProgress,
	availability.UpgradeStateColDone,
	availability.UpgradeStateColTotal,
	availability.UpgradeStateColTargetModel,
	availability.UpgradeStateColResumeItemID,
	availability.UpgradeStateColResumeChunkID,
}

// openUpgradeStateDB opens a fresh file database in a temp directory and
// returns it with its path. It is opened by hand, as the store opens
// it (busy_timeout first, WAL, transactions that begin IMMEDIATE), not
// through store.Open: this package's tests link the plain embedded
// SQLite build (probes_test.go), which lacks the sqlite-vec functions
// store.Open requires. Nothing here creates upgrade_state; the writers
// do.
func openUpgradeStateDB(t *testing.T) (*sql.DB, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "upgrade-state.db")
	q := url.Values{}
	q.Add("_pragma", fmt.Sprintf("busy_timeout(%d)", upgradeStateBusyTimeoutMS))
	q.Add("_pragma", "journal_mode(WAL)")
	q.Set("_txlock", "immediate")
	return openUpgradeStateDSN(t, "file:"+path+"?"+q.Encode()), path
}

// openUpgradeStateDBReadOnly opens the database at path read-only, as
// `recall status` opens it (store.OpenReadOnly's mode=ro and
// query_only): no statement on it can write.
func openUpgradeStateDBReadOnly(t *testing.T, path string) *sql.DB {
	t.Helper()
	q := url.Values{}
	q.Set("mode", "ro")
	q.Add("_pragma", fmt.Sprintf("busy_timeout(%d)", upgradeStateBusyTimeoutMS))
	q.Add("_pragma", "query_only(1)")
	return openUpgradeStateDSN(t, "file:"+path+"?"+q.Encode())
}

func openUpgradeStateDSN(t *testing.T, dsn string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite3", dsn)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.PingContext(context.Background()); err != nil {
		t.Fatalf("ping: %v", err)
	}
	return db
}

// readUpgradeRow reads the row through the canonical reader.
func readUpgradeRow(t *testing.T, db *sql.DB) availability.UpgradeStateRow {
	t.Helper()
	row, err := availability.NewUpgradeStateReader(db).Read(context.Background())
	if err != nil {
		t.Fatalf("read upgrade_state: %v", err)
	}
	return row
}

// upgradeStateColumns returns the names of db's upgrade_state columns
// in table order (none for an absent table).
func upgradeStateColumns(t *testing.T, db *sql.DB) []string {
	t.Helper()
	rows, err := db.QueryContext(context.Background(),
		fmt.Sprintf("SELECT name FROM pragma_table_info('%s') ORDER BY cid", availability.UpgradeStateTableName))
	if err != nil {
		t.Fatalf("inspect upgrade_state columns: %v", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatalf("scan column name: %v", err)
		}
		out = append(out, name)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("columns: %v", err)
	}
	return out
}

// seedTargetOnlyUpgradeState creates the pre-resume-key table
// (upgradeStateTargetOnlyCreateTableSQL) on db and writes its singleton
// row: in_progress=1, the supplied counters and target, as a database
// with an upgrade in flight across the version bump holds it.
func seedTargetOnlyUpgradeState(t *testing.T, db *sql.DB, target string, done, total int) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(), upgradeStateTargetOnlyCreateTableSQL); err != nil {
		t.Fatalf("create pre-resume-key upgrade_state: %v", err)
	}
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO upgrade_state (id, in_progress, done, total, target_model) VALUES (1, 1, ?, ?, ?)`,
		done, total, target,
	); err != nil {
		t.Fatalf("write pre-resume-key row: %v", err)
	}
}

// olderUpgradeStateTables are the table generations a database can
// still hold from before the current one, each with an in-progress row
// (done 2 of 7) and the row the reader makes of it.
var olderUpgradeStateTables = []struct {
	name string
	seed func(t *testing.T, db *sql.DB)
	row  availability.UpgradeStateRow
}{
	{"pre-target-model table",
		func(t *testing.T, db *sql.DB) { testkit.SeedLegacyUpgradeState(t, db, 2, 7) },
		availability.UpgradeStateRow{InProgress: true, Done: 2, Total: 7}},
	{"pre-resume-key table",
		func(t *testing.T, db *sql.DB) {
			seedTargetOnlyUpgradeState(t, db, testkit.UpgradeFakeModelIDBeta, 2, 7)
		},
		availability.UpgradeStateRow{InProgress: true, Done: 2, Total: 7, TargetModelID: testkit.UpgradeFakeModelIDBeta}},
}

// writeStep is one call on the writer.
type writeStep func(w *availability.UpgradeStateSQLWriter) error

func setFor(target string, done, total int) writeStep {
	return func(w *availability.UpgradeStateSQLWriter) error { return w.SetInProgressFor(target, done, total) }
}

func setAt(target string, done, total int, key availability.UpgradeResumeKey) writeStep {
	return func(w *availability.UpgradeStateSQLWriter) error { return w.SetInProgressAt(target, done, total, key) }
}

func setProgress(done, total int) writeStep {
	return func(w *availability.UpgradeStateSQLWriter) error { return w.SetInProgress(done, total) }
}

func clearRow(w *availability.UpgradeStateSQLWriter) error { return w.Clear() }

// TestUpgradeStateWriter_RecordsTargetAndResumeKey pins the target and
// the resume key the row records across a sequence of writes. Entry
// records the target; the re-embed loop's batch writes record the key
// with it; counters-only ticks keep the target (a tick that dropped it
// would turn the row into a legacy one and cost the engine its target
// check) but drop the key, since counters alone do not say which
// entries they counted; an entry over a keyed row records none; and
// nothing invents a target or a key. Each sequence runs on a fresh
// database; the migration of older tables by each write is
// TestUpgradeStateWriter_MigratesOlderTables's.
func TestUpgradeStateWriter_RecordsTargetAndResumeKey(t *testing.T) {
	beta := testkit.UpgradeFakeModelIDBeta
	key := availability.UpgradeResumeKey{ItemID: 41, ChunkID: 7}
	for _, tc := range []struct {
		name  string
		steps []writeStep
		want  availability.UpgradeStateRow
	}{
		{"entry records the target and no key",
			[]writeStep{setFor(beta, 0, 5)},
			availability.UpgradeStateRow{InProgress: true, Done: 0, Total: 5, TargetModelID: beta}},
		{"a batch write records the target, the counters and the key",
			[]writeStep{setFor(beta, 0, 5), setAt(beta, 2, 5, key)},
			availability.UpgradeStateRow{InProgress: true, Done: 2, Total: 5, TargetModelID: beta, HasResumeKey: true, ResumeKey: key}},
		{"a batch write on an absent row records everything",
			[]writeStep{setAt(beta, 2, 5, key)},
			availability.UpgradeStateRow{InProgress: true, Done: 2, Total: 5, TargetModelID: beta, HasResumeKey: true, ResumeKey: key}},
		{"the zero key is a key",
			[]writeStep{setAt(beta, 0, 5, availability.UpgradeResumeKey{})},
			availability.UpgradeStateRow{InProgress: true, Done: 0, Total: 5, TargetModelID: beta, HasResumeKey: true}},
		{"a later batch write replaces the key",
			[]writeStep{setAt(beta, 2, 5, availability.UpgradeResumeKey{ItemID: 3}), setAt(beta, 4, 5, key)},
			availability.UpgradeStateRow{InProgress: true, Done: 4, Total: 5, TargetModelID: beta, HasResumeKey: true, ResumeKey: key}},
		{"an entry over a keyed row leaves no key",
			[]writeStep{setAt(beta, 2, 5, key), setFor(beta, 2, 6)},
			availability.UpgradeStateRow{InProgress: true, Done: 2, Total: 6, TargetModelID: beta}},
		{"progress ticks keep the recorded target",
			[]writeStep{setFor(beta, 0, 5), setProgress(2, 5), setProgress(3, 6)},
			availability.UpgradeStateRow{InProgress: true, Done: 3, Total: 6, TargetModelID: beta}},
		{"a progress tick drops the key and keeps the target",
			[]writeStep{setAt(beta, 2, 5, key), setProgress(0, 5)},
			availability.UpgradeStateRow{InProgress: true, Done: 0, Total: 5, TargetModelID: beta}},
		{"a tick on an absent row records no target",
			[]writeStep{setProgress(3, 5)},
			availability.UpgradeStateRow{InProgress: true, Done: 3, Total: 5}},
		{"a re-entry records its own target",
			[]writeStep{setFor(beta, 2, 5), setFor(upgradeStateOtherModel, 0, 5)},
			availability.UpgradeStateRow{InProgress: true, Done: 0, Total: 5, TargetModelID: upgradeStateOtherModel}},
		{"clear removes the target and the key with the row",
			[]writeStep{setAt(beta, 2, 5, key), clearRow},
			availability.UpgradeStateRow{}},
		{"a tick after clear records no target",
			[]writeStep{setFor(beta, 2, 5), clearRow, setProgress(1, 5)},
			availability.UpgradeStateRow{InProgress: true, Done: 1, Total: 5}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, _ := openUpgradeStateDB(t)
			w := availability.NewUpgradeStateWriter(db)
			for i, step := range tc.steps {
				if err := step(w); err != nil {
					t.Fatalf("write step %d: %v", i, err)
				}
			}
			if got := readUpgradeRow(t, db); got != tc.want {
				t.Errorf("row = %+v; want %+v", got, tc.want)
			}
			if cols := upgradeStateColumns(t, db); !slices.Equal(cols, upgradeStateAllColumns) {
				t.Errorf("upgrade_state columns after a write = %q; want %q", cols, upgradeStateAllColumns)
			}
		})
	}
}

// TestUpgradeStateWriter_RefusesBadInput pins the writers' input
// guards: an empty target (which would write a row indistinguishable
// from a legacy one), negative counters and a negative resume key are
// refused, and the recorded row, key included, is left as it was.
func TestUpgradeStateWriter_RefusesBadInput(t *testing.T) {
	beta := testkit.UpgradeFakeModelIDBeta
	key := availability.UpgradeResumeKey{ItemID: 2}
	for _, tc := range []struct {
		name  string
		write writeStep
	}{
		{"SetInProgressFor: empty target", setFor("", 1, 5)},
		{"SetInProgressFor: negative done", setFor(upgradeStateOtherModel, -1, 5)},
		{"SetInProgressFor: negative total", setFor(upgradeStateOtherModel, 1, -1)},
		{"SetInProgressAt: empty target", setAt("", 1, 5, key)},
		{"SetInProgressAt: negative done", setAt(upgradeStateOtherModel, -1, 5, key)},
		{"SetInProgressAt: negative total", setAt(upgradeStateOtherModel, 1, -1, key)},
		{"SetInProgressAt: negative item key", setAt(upgradeStateOtherModel, 1, 5, availability.UpgradeResumeKey{ItemID: -1})},
		{"SetInProgressAt: negative chunk key", setAt(upgradeStateOtherModel, 1, 5, availability.UpgradeResumeKey{ChunkID: -1})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, _ := openUpgradeStateDB(t)
			w := availability.NewUpgradeStateWriter(db)
			if err := w.SetInProgressAt(beta, 2, 5, key); err != nil {
				t.Fatalf("seed row: %v", err)
			}
			if err := tc.write(w); err == nil {
				t.Fatalf("%s accepted", tc.name)
			}
			want := availability.UpgradeStateRow{InProgress: true, Done: 2, Total: 5, TargetModelID: beta, HasResumeKey: true, ResumeKey: key}
			if got := readUpgradeRow(t, db); got != want {
				t.Errorf("row = %+v after a refused write; want %+v (unchanged)", got, want)
			}
		})
	}
}

// TestUpgradeStateReader_OlderTablesReadWithoutMissingColumns pins the
// read of an older table holding an in-progress row: the row reads with
// the columns the table has — no target from the pre-target-model table, no
// resume key from either — with no error, on a read-write handle and on
// a read-only one (`recall status` opens the database read-only, so it
// can never migrate the table), and the read adds no column.
func TestUpgradeStateReader_OlderTablesReadWithoutMissingColumns(t *testing.T) {
	for _, gen := range olderUpgradeStateTables {
		t.Run(gen.name, func(t *testing.T) {
			db, path := openUpgradeStateDB(t)
			gen.seed(t, db)
			before := upgradeStateColumns(t, db)

			if got := readUpgradeRow(t, db); got != gen.row {
				t.Errorf("read-write read = %+v; want %+v", got, gen.row)
			}
			if got := readUpgradeRow(t, openUpgradeStateDBReadOnly(t, path)); got != gen.row {
				t.Errorf("read-only read = %+v; want %+v", got, gen.row)
			}
			if after := upgradeStateColumns(t, db); !slices.Equal(after, before) {
				t.Errorf("upgrade_state columns changed on a read: %q → %q; the reader must never migrate", before, after)
			}
		})
	}
}

// TestUpgradeStateWriter_MigratesOlderTables pins each write on an
// older table holding an in-progress row: the write adds every missing
// column (target_model and the resume key columns, or the resume key
// columns alone) in its transaction, and keeps the row's values where
// it does not set them.
func TestUpgradeStateWriter_MigratesOlderTables(t *testing.T) {
	beta := testkit.UpgradeFakeModelIDBeta
	key := availability.UpgradeResumeKey{ItemID: 2, ChunkID: 1}
	for _, gen := range olderUpgradeStateTables {
		for _, tc := range []struct {
			name  string
			write writeStep
			want  availability.UpgradeStateRow
		}{
			{"SetInProgress", setProgress(3, 7),
				availability.UpgradeStateRow{InProgress: true, Done: 3, Total: 7, TargetModelID: gen.row.TargetModelID}},
			{"SetInProgressFor", setFor(beta, 2, 7),
				availability.UpgradeStateRow{InProgress: true, Done: 2, Total: 7, TargetModelID: beta}},
			{"SetInProgressAt", setAt(beta, 2, 7, key),
				availability.UpgradeStateRow{InProgress: true, Done: 2, Total: 7, TargetModelID: beta, HasResumeKey: true, ResumeKey: key}},
			{"Clear", clearRow,
				availability.UpgradeStateRow{}},
		} {
			t.Run(gen.name+"/"+tc.name, func(t *testing.T) {
				db, _ := openUpgradeStateDB(t)
				gen.seed(t, db)

				if err := tc.write(availability.NewUpgradeStateWriter(db)); err != nil {
					t.Fatalf("%s on a %s: %v", tc.name, gen.name, err)
				}
				if cols := upgradeStateColumns(t, db); !slices.Equal(cols, upgradeStateAllColumns) {
					t.Errorf("upgrade_state columns after %s = %q; want %q", tc.name, cols, upgradeStateAllColumns)
				}
				if got := readUpgradeRow(t, db); got != tc.want {
					t.Errorf("row = %+v; want %+v", got, tc.want)
				}
			})
		}
	}
}

// TestUpgradeInProgressTx_ReadsTheGate pins the upgrade gate's read
// WriteEmbedding and WriteChunk refuse while it reports true, so
// it must report true for exactly the rows Read reports InProgress for,
// on the current table, keyed or not, and on each older table an upgrade
// in flight across a version bump left, and read absence as no upgrade
// as Read does. Any other failure is an error, never "no upgrade": the
// gate must not open on a table it cannot read.
func TestUpgradeInProgressTx_ReadsTheGate(t *testing.T) {
	beta := testkit.UpgradeFakeModelIDBeta
	exec := func(stmts ...string) func(*testing.T, *sql.DB) {
		return func(t *testing.T, db *sql.DB) {
			t.Helper()
			for _, stmt := range stmts {
				if _, err := db.Exec(stmt); err != nil {
					t.Fatalf("seed upgrade_state: %v", err)
				}
			}
		}
	}
	write := func(steps ...writeStep) func(*testing.T, *sql.DB) {
		return func(t *testing.T, db *sql.DB) {
			t.Helper()
			for i, step := range steps {
				if err := step(availability.NewUpgradeStateWriter(db)); err != nil {
					t.Fatalf("write step %d: %v", i, err)
				}
			}
		}
	}
	for _, tc := range []struct {
		name    string
		seed    func(*testing.T, *sql.DB) // nil = no upgrade_state table
		want    bool
		wantErr bool
	}{
		{"no upgrade_state table", nil, false, false},
		{"table with no row", func(t *testing.T, db *sql.DB) { testkit.ClearUpgradeState(t, db) }, false, false},
		{"entry's row", write(setFor(beta, 0, 5)), true, false},
		{"batch write's keyed row", write(setAt(beta, 2, 5, availability.UpgradeResumeKey{ItemID: 2})), true, false},
		{"row recording no target", write(setProgress(2, 5)), true, false},
		{"pre-target-model table's row", func(t *testing.T, db *sql.DB) { testkit.SeedLegacyUpgradeState(t, db, 2, 5) }, true, false},
		{"pre-resume-key table's row", func(t *testing.T, db *sql.DB) { seedTargetOnlyUpgradeState(t, db, beta, 2, 5) }, true, false},
		{"row cleared", write(setFor(beta, 2, 5), clearRow), false, false},
		{"row not marked in progress", exec(availability.UpgradeStateCreateTableSQL,
			fmt.Sprintf("INSERT INTO %s (%s, %s) VALUES (1, 0)", availability.UpgradeStateTableName,
				availability.UpgradeStateColID, availability.UpgradeStateColInProgress)), false, false},
		{"table without the in_progress column", exec(fmt.Sprintf("CREATE TABLE %s (%s INTEGER PRIMARY KEY)",
			availability.UpgradeStateTableName, availability.UpgradeStateColID)), false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, _ := openUpgradeStateDB(t)
			if tc.seed != nil {
				tc.seed(t, db)
			}
			ctx := context.Background()
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx: %v", err)
			}
			defer func() { _ = tx.Rollback() }()
			got, err := availability.UpgradeInProgressTx(ctx, tx)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("UpgradeInProgressTx = (%v, nil); want an error", got)
				}
				return
			}
			if err != nil || got != tc.want {
				t.Fatalf("UpgradeInProgressTx = (%v, %v); want (%v, nil)", got, err, tc.want)
			}
			if got != readUpgradeRow(t, db).InProgress {
				t.Fatalf("UpgradeInProgressTx = %v; Read's InProgress disagrees", got)
			}
		})
	}

	if _, err := availability.UpgradeInProgressTx(context.Background(), nil); err == nil {
		t.Fatal("UpgradeInProgressTx(nil tx) accepted")
	}
}

// TestEnsureUpgradeStateSchema_GuardsAndIdempotent pins the schema
// step's nil-transaction guard, and that running it again on a table
// that already has every column (fresh or migrated) is a no-op rather
// than a duplicate-column error.
func TestEnsureUpgradeStateSchema_GuardsAndIdempotent(t *testing.T) {
	ctx := context.Background()
	if err := availability.EnsureUpgradeStateSchema(ctx, nil); err == nil {
		t.Fatal("EnsureUpgradeStateSchema(nil tx) accepted")
	}

	for _, tc := range []struct {
		name   string
		create string // DDL of the table already there; "" = none
	}{
		{"fresh database", ""},
		{"pre-target-model table", testkit.LegacyUpgradeStateCreateTableSQL},
		{"pre-resume-key table", upgradeStateTargetOnlyCreateTableSQL},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, _ := openUpgradeStateDB(t)
			if tc.create != "" {
				if _, err := db.ExecContext(ctx, tc.create); err != nil {
					t.Fatalf("create %s: %v", tc.name, err)
				}
			}
			for i := 0; i < 2; i++ {
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("BeginTx: %v", err)
				}
				if err := availability.EnsureUpgradeStateSchema(ctx, tx); err != nil {
					_ = tx.Rollback()
					t.Fatalf("EnsureUpgradeStateSchema run %d: %v", i+1, err)
				}
				if err := tx.Commit(); err != nil {
					t.Fatalf("Commit run %d: %v", i+1, err)
				}
			}
			if cols := upgradeStateColumns(t, db); !slices.Equal(cols, upgradeStateAllColumns) {
				t.Errorf("upgrade_state columns = %q; want %q", cols, upgradeStateAllColumns)
			}
		})
	}
}
