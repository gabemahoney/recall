package store

// Scope: the enforcement-latch accessors of latch.go (SR-13.2,
// migration 009). SetEnforcementLatch stamps the store clock, UTC to
// the second, and is a no-op once set, through the same or another
// handle; the latch survives close, reopen and a re-run of the
// migrations; the readers treat any row as set, with the earliest set
// time. Once set, a further set only reads: it succeeds while another
// connection holds the write lock. ReadEnforcementLatch reads it without migrating or creating
// anything: a missing database, or one whose schema predates 009, reads
// as unset, and the database file and its user_version are left as
// they were.
//
// Package store, for the schema-test seams (rawOpenMigratedTo,
// csSeedVersion6, csSeedPreLatch, latestMigrationVersion) and
// readonly_test.go's file checks (roDBFile, roAssertFileUnchanged).
//
// Not here: the 009 table, its constraints and the forward migration
// into it (schema_test.go); which process sets the latch, and when
// (internal/core and test/acceptance).

import (
	"context"
	"database/sql"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
)

var (
	// ltFirstSet is the clock at the first set: not UTC and not on a
	// whole second, so the stamp's normalisation shows.
	ltFirstSet = time.Date(2026, 3, 4, 5, 6, 7, 890_000_000, time.FixedZone("UTC+2", 2*60*60))
	// ltLater is the clock at every later set.
	ltLater = ltFirstSet.Add(36 * time.Hour)
)

// ltSetAt is the latch a set at the given clock time records.
func ltSetAt(at time.Time) EnforcementLatch {
	return EnforcementLatch{Set: true, SetAt: at.Truncate(time.Second).UTC()}
}

// ltAssert fails unless err is nil and got is want, with SetAt in UTC.
func ltAssert(t *testing.T, what string, got EnforcementLatch, err error, want EnforcementLatch) {
	t.Helper()
	if err != nil {
		t.Fatalf("%s: %v", what, err)
	}
	if got.Set != want.Set || !got.SetAt.Equal(want.SetAt) || got.SetAt.Location() != time.UTC {
		t.Fatalf("%s = %+v (location %v), want %+v in UTC", what, got, got.SetAt.Location(), want)
	}
}

// ltOpenAt opens a store at dir whose clock reads at, closed on cleanup.
func ltOpenAt(t *testing.T, dir string, at time.Time) *Store {
	t.Helper()
	s := openStoreBAt(t, dir)
	t.Cleanup(func() { _ = s.Close() })
	s.SetClock(func() time.Time { return at })
	return s
}

func TestSetEnforcementLatch_StampsTheFirstSetAndIsIdempotent(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s := ltOpenAt(t, dir, ltFirstSet)
	want := ltSetAt(ltFirstSet)

	got, err := s.EnforcementLatch(ctx)
	ltAssert(t, "EnforcementLatch before any set", got, err, EnforcementLatch{})
	got, err = s.SetEnforcementLatch(ctx)
	ltAssert(t, "first SetEnforcementLatch", got, err, want)
	got, err = s.EnforcementLatch(ctx)
	ltAssert(t, "EnforcementLatch after the set", got, err, want)

	s.SetClock(func() time.Time { return ltLater })
	got, err = s.SetEnforcementLatch(ctx)
	ltAssert(t, "second SetEnforcementLatch on the same handle", got, err, want)
	other := ltOpenAt(t, dir, ltLater)
	got, err = other.SetEnforcementLatch(ctx)
	ltAssert(t, "SetEnforcementLatch through another handle", got, err, want)

	if n := roCount(t, s.DB(), csLatchTable); n != 1 {
		t.Errorf("%s holds %d rows after three sets, want 1", csLatchTable, n)
	}
}

func TestEnforcementLatch_SurvivesReopenAndMigrationRerun(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	want := ltSetAt(ltFirstSet)

	s1 := ltOpenAt(t, dir, ltFirstSet)
	got, err := s1.SetEnforcementLatch(ctx)
	ltAssert(t, "SetEnforcementLatch", got, err, want)
	got, err = ReadEnforcementLatch(ctx, dir)
	ltAssert(t, "ReadEnforcementLatch while the setter holds the database open", got, err, want)
	if err := s1.Close(); err != nil {
		t.Fatalf("Close s1: %v", err)
	}

	s2 := ltOpenAt(t, dir, ltLater)
	got, err = s2.EnforcementLatch(ctx)
	ltAssert(t, "EnforcementLatch after reopen", got, err, want)
	if err := Migrate(ctx, s2.DB()); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	got, err = s2.EnforcementLatch(ctx)
	ltAssert(t, "EnforcementLatch after re-running the migrations", got, err, want)
	if err := s2.Close(); err != nil {
		t.Fatalf("Close s2: %v", err)
	}

	got, err = ReadEnforcementLatch(ctx, dir)
	ltAssert(t, "ReadEnforcementLatch after close", got, err, want)
}

// ltWriteLockProbe bounds ltHoldWriteLock's check that the lock is
// held: long enough for the probe to reach SQLite's busy wait, far
// below BusyTimeout.
const ltWriteLockProbe = 200 * time.Millisecond

// ltHoldWriteLock begins an IMMEDIATE transaction on a new handle to
// dir's database, so another connection holds the write lock (as
// serve's writer can), and rolls it back on cleanup. It first proves
// the lock is held: a third handle's BEGIN IMMEDIATE, bounded by
// ltWriteLockProbe, must fail. (testkit.HoldStoreWriteLock is the same
// helper for packages above the store; package store cannot import
// testkit.)
func ltHoldWriteLock(t *testing.T, dir string) {
	t.Helper()
	holder := ltOpenAt(t, dir, ltLater)
	tx, err := holder.DB().BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("hold the write lock: %v", err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })

	probe := ltOpenAt(t, dir, ltLater)
	ctx, cancel := context.WithTimeout(context.Background(), ltWriteLockProbe)
	defer cancel()
	if ptx, err := probe.DB().BeginTx(ctx, nil); err == nil {
		_ = ptx.Rollback()
		t.Fatal("precondition: a second writer began a transaction; the write lock is not held")
	}
}

// TestSetEnforcementLatch_AlreadySetTakesNoWriteLock: once the latch is
// set, setting it again only reads, so it succeeds at once, returning
// the first-set time, while another connection holds the write lock. A
// setter that wrote anyway would wait out BusyTimeout and fail.
func TestSetEnforcementLatch_AlreadySetTakesNoWriteLock(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s := ltOpenAt(t, dir, ltFirstSet)
	want := ltSetAt(ltFirstSet)
	got, err := s.SetEnforcementLatch(ctx)
	ltAssert(t, "first SetEnforcementLatch", got, err, want)

	ltHoldWriteLock(t, dir)
	s.SetClock(func() time.Time { return ltLater })
	got, err = s.SetEnforcementLatch(ctx)
	ltAssert(t, "SetEnforcementLatch while another connection holds the write lock", got, err, want)
}

// TestEnforcementLatch_AnyRowReadsAsSetWithTheEarliestTime covers the
// readers' side of 009's application-enforced one-row rule: they do
// not rely on id 1.
func TestEnforcementLatch_AnyRowReadsAsSetWithTheEarliestTime(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s := ltOpenAt(t, dir, ltLater)
	csExec(t, s.DB(), `INSERT INTO enforcement_latch (id, set_at) VALUES (5, ?), (9, ?)`,
		ltLater.Unix(), ltFirstSet.Unix())
	want := ltSetAt(ltFirstSet)

	got, err := s.EnforcementLatch(ctx)
	ltAssert(t, "EnforcementLatch", got, err, want)
	got, err = s.SetEnforcementLatch(ctx)
	ltAssert(t, "SetEnforcementLatch over rows without id 1", got, err, want)
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	got, err = ReadEnforcementLatch(ctx, dir)
	ltAssert(t, "ReadEnforcementLatch", got, err, want)
}

// ltDirNames lists dir's entries; nil when dir does not exist.
func ltDirNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	names := []string{}
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

func TestReadEnforcementLatch_ReadsWithoutWriting(t *testing.T) {
	latest := latestMigrationVersion(t)
	closeRaw := func(t *testing.T, dir string, version int, seed func(*testing.T, *sql.DB)) {
		t.Helper()
		db := rawOpenMigratedTo(t, dir, version)
		if seed != nil {
			seed(t, db)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}
	cases := []struct {
		name    string
		absent  bool                           // the state directory does not exist
		build   func(t *testing.T, dir string) // nil: no database file
		version int                            // user_version of the built file
		want    EnforcementLatch
		wantErr string // stable substring; empty: no error
	}{
		{name: "empty state directory"},
		{name: "absent state directory", absent: true},
		{name: "empty file (version 0)", build: func(t *testing.T, dir string) {
			if err := os.WriteFile(config.DBPath(dir), nil, 0o600); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
		}},
		{name: "237ea59 database (version 6) with rows in every table", version: 6, build: func(t *testing.T, dir string) {
			closeRaw(t, dir, 6, csSeedVersion6)
		}},
		{name: "pre-latch database (version 8) with rows in every table", version: csPreLatchVersion, build: func(t *testing.T, dir string) {
			closeRaw(t, dir, csPreLatchVersion, csSeedPreLatch)
		}},
		{name: "latest schema, latch unset", version: latest, build: func(t *testing.T, dir string) {
			closeRaw(t, dir, latest, nil)
		}},
		{name: "latest schema, latch set", version: latest, want: ltSetAt(ltFirstSet), build: func(t *testing.T, dir string) {
			s := ltOpenAt(t, dir, ltFirstSet)
			if _, err := s.SetEnforcementLatch(context.Background()); err != nil {
				t.Fatalf("SetEnforcementLatch: %v", err)
			}
			if err := s.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
		}},
		{name: "database file is not SQLite", wantErr: "not a database", build: func(t *testing.T, dir string) {
			junk := make([]byte, 4096)
			copy(junk, "this file is not a database")
			if err := os.WriteFile(config.DBPath(dir), junk, 0o600); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if tc.absent {
				dir = filepath.Join(dir, "absent")
			}
			var before []byte
			if tc.build != nil {
				tc.build(t, dir)
				var version int
				before, version = roDBFile(t, dir)
				if version != tc.version {
					t.Fatalf("precondition: user_version = %d, want %d", version, tc.version)
				}
			}
			namesBefore := ltDirNames(t, dir)

			got, err := ReadEnforcementLatch(context.Background(), dir)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) || got != (EnforcementLatch{}) {
					t.Fatalf("ReadEnforcementLatch = (%+v, %v), want unset and an error containing %q", got, err, tc.wantErr)
				}
			} else {
				ltAssert(t, "ReadEnforcementLatch", got, err, tc.want)
			}

			if tc.build != nil {
				roAssertFileUnchanged(t, dir, before, tc.version)
				return
			}
			// No database: nothing at all is created, not even the
			// state directory.
			if after := ltDirNames(t, dir); !reflect.DeepEqual(after, namesBefore) {
				t.Fatalf("state directory entries %v after the read, want %v", after, namesBefore)
			}
			if tc.absent {
				if _, err := os.Stat(dir); !errors.Is(err, fs.ErrNotExist) {
					t.Fatalf("absent state directory after the read: stat err %v, want not exist", err)
				}
			}
		})
	}
}
