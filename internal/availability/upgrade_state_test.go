package availability_test

// Unit tests for the durable upgrade-state row's writer, reader and
// schema (upgrade_writer.go, upgrade_reader.go, upgrade_schema.go): the
// target model the row records at entry (b.uei), and the migration of a
// table created before it recorded one.
//
// Coverage:
//
//   - The writer on a fresh database: SetInProgressFor records the
//     target; SetInProgress updates the counters and keeps a recorded
//     target, and leaves the target unrecorded on an absent row; a
//     re-entry records its own target; Clear removes the target with
//     the row. Every write leaves the table with the target_model
//     column.
//   - SetInProgressFor refuses an empty target and negative counters,
//     leaving the row as it was.
//   - A pre-b.uei table holding an in-progress row (an upgrade in flight
//     across the version bump): the reader returns the row with no
//     target and no error, on a read-write handle and on a read-only
//     one (`recall status`), and never adds the column; each write
//     (SetInProgress, SetInProgressFor, Clear) adds it and keeps the
//     row's counters.
//   - EnsureUpgradeStateSchema refuses a nil transaction and is
//     idempotent.
//
// # Out of scope
//
//   - The upgrade probe over the reader, including a table whose
//     columns hold the wrong types: probes_test.go.
//   - Flip's clear on a pre-b.uei table, and how entry and the engine
//     use the recorded target: internal/upgrade.
//   - Two processes migrating at once: the column check and the ALTER
//     run inside the write's IMMEDIATE transaction, so the second waits
//     for the first's commit; no test here can hold a writer at that
//     point without a seam the writer does not have.

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"path/filepath"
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

// writeStep is one call on the writer.
type writeStep func(w *availability.UpgradeStateSQLWriter) error

func setFor(target string, done, total int) writeStep {
	return func(w *availability.UpgradeStateSQLWriter) error { return w.SetInProgressFor(target, done, total) }
}

func setProgress(done, total int) writeStep {
	return func(w *availability.UpgradeStateSQLWriter) error { return w.SetInProgress(done, total) }
}

func clearRow(w *availability.UpgradeStateSQLWriter) error { return w.Clear() }

// TestUpgradeStateWriter_RecordsAndKeepsTarget pins the target the row
// records across a sequence of writes: entry records it, progress ticks
// keep it (a tick that dropped it would turn the row into a legacy one
// and cost the engine its target check), and nothing invents one. Each
// sequence runs on a fresh database; the migration of a pre-b.uei table
// by each write is TestUpgradeStateWriter_MigratesPreTargetTable's.
func TestUpgradeStateWriter_RecordsAndKeepsTarget(t *testing.T) {
	beta := testkit.UpgradeFakeModelIDBeta
	for _, tc := range []struct {
		name  string
		steps []writeStep
		want  availability.UpgradeStateRow
	}{
		{"entry records the target",
			[]writeStep{setFor(beta, 0, 5)},
			availability.UpgradeStateRow{InProgress: true, Done: 0, Total: 5, TargetModelID: beta}},
		{"progress ticks keep the recorded target",
			[]writeStep{setFor(beta, 0, 5), setProgress(2, 5), setProgress(3, 6)},
			availability.UpgradeStateRow{InProgress: true, Done: 3, Total: 6, TargetModelID: beta}},
		{"a tick on an absent row records no target",
			[]writeStep{setProgress(3, 5)},
			availability.UpgradeStateRow{InProgress: true, Done: 3, Total: 5}},
		{"a re-entry records its own target",
			[]writeStep{setFor(beta, 2, 5), setFor(upgradeStateOtherModel, 0, 5)},
			availability.UpgradeStateRow{InProgress: true, Done: 0, Total: 5, TargetModelID: upgradeStateOtherModel}},
		{"clear removes the target with the row",
			[]writeStep{setFor(beta, 2, 5), clearRow},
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
			if !testkit.UpgradeStateHasTargetModelColumn(t, db) {
				t.Errorf("upgrade_state has no %s column after a write", availability.UpgradeStateColTargetModel)
			}
		})
	}
}

// TestUpgradeStateWriter_SetInProgressForRefusesBadInput pins the
// writer's input guards: an empty target (which would write a row
// indistinguishable from a legacy one) and negative counters are
// refused, and the recorded row is left as it was.
func TestUpgradeStateWriter_SetInProgressForRefusesBadInput(t *testing.T) {
	beta := testkit.UpgradeFakeModelIDBeta
	for _, tc := range []struct {
		name        string
		target      string
		done, total int
	}{
		{"empty target", "", 1, 5},
		{"negative done", upgradeStateOtherModel, -1, 5},
		{"negative total", upgradeStateOtherModel, 1, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, _ := openUpgradeStateDB(t)
			w := availability.NewUpgradeStateWriter(db)
			if err := w.SetInProgressFor(beta, 2, 5); err != nil {
				t.Fatalf("seed row: %v", err)
			}
			if err := w.SetInProgressFor(tc.target, tc.done, tc.total); err == nil {
				t.Fatalf("SetInProgressFor(%q, %d, %d) accepted", tc.target, tc.done, tc.total)
			}
			want := availability.UpgradeStateRow{InProgress: true, Done: 2, Total: 5, TargetModelID: beta}
			if got := readUpgradeRow(t, db); got != want {
				t.Errorf("row = %+v after a refused write; want %+v (unchanged)", got, want)
			}
		})
	}
}

// TestUpgradeStateReader_PreTargetTableReadsWithoutTarget pins the read
// of a pre-b.uei table holding an in-progress row: the row reads with
// its counters and no target, with no error — on a read-write handle,
// and on a read-only one (`recall status` opens the database read-only,
// so it can never migrate the table) — and the read adds no column.
func TestUpgradeStateReader_PreTargetTableReadsWithoutTarget(t *testing.T) {
	db, path := openUpgradeStateDB(t)
	testkit.SeedLegacyUpgradeState(t, db, 2, 7)
	want := availability.UpgradeStateRow{InProgress: true, Done: 2, Total: 7}

	if got := readUpgradeRow(t, db); got != want {
		t.Errorf("read-write read = %+v; want %+v", got, want)
	}
	if got := readUpgradeRow(t, openUpgradeStateDBReadOnly(t, path)); got != want {
		t.Errorf("read-only read = %+v; want %+v", got, want)
	}

	if testkit.UpgradeStateHasTargetModelColumn(t, db) {
		t.Errorf("upgrade_state gained %s on a read; the reader must never migrate", availability.UpgradeStateColTargetModel)
	}
}

// TestUpgradeStateWriter_MigratesPreTargetTable pins each write on a
// pre-b.uei table holding an in-progress row: the write adds the
// target_model column in its transaction and keeps the row's counters
// where it does not set them.
func TestUpgradeStateWriter_MigratesPreTargetTable(t *testing.T) {
	beta := testkit.UpgradeFakeModelIDBeta
	for _, tc := range []struct {
		name  string
		write writeStep
		want  availability.UpgradeStateRow
	}{
		{"SetInProgress", setProgress(3, 7),
			availability.UpgradeStateRow{InProgress: true, Done: 3, Total: 7}},
		{"SetInProgressFor", setFor(beta, 2, 7),
			availability.UpgradeStateRow{InProgress: true, Done: 2, Total: 7, TargetModelID: beta}},
		{"Clear", clearRow,
			availability.UpgradeStateRow{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, _ := openUpgradeStateDB(t)
			testkit.SeedLegacyUpgradeState(t, db, 2, 7)

			if err := tc.write(availability.NewUpgradeStateWriter(db)); err != nil {
				t.Fatalf("%s on a pre-b.uei table: %v", tc.name, err)
			}
			if !testkit.UpgradeStateHasTargetModelColumn(t, db) {
				t.Errorf("upgrade_state has no %s column after %s", availability.UpgradeStateColTargetModel, tc.name)
			}
			if got := readUpgradeRow(t, db); got != tc.want {
				t.Errorf("row = %+v; want %+v", got, tc.want)
			}
		})
	}
}

// TestEnsureUpgradeStateSchema_GuardsAndIdempotent pins the schema
// step's nil-transaction guard, and that running it again on a table
// that already has the column (fresh or migrated) is a no-op rather
// than a duplicate-column error.
func TestEnsureUpgradeStateSchema_GuardsAndIdempotent(t *testing.T) {
	ctx := context.Background()
	if err := availability.EnsureUpgradeStateSchema(ctx, nil); err == nil {
		t.Fatal("EnsureUpgradeStateSchema(nil tx) accepted")
	}

	for _, legacy := range []bool{false, true} {
		name := "fresh database"
		if legacy {
			name = "pre-b.uei table"
		}
		t.Run(name, func(t *testing.T) {
			db, _ := openUpgradeStateDB(t)
			if legacy {
				testkit.CreateLegacyUpgradeStateTable(t, db)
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
			if !testkit.UpgradeStateHasTargetModelColumn(t, db) {
				t.Errorf("upgrade_state has no %s column", availability.UpgradeStateColTargetModel)
			}
		})
	}
}
