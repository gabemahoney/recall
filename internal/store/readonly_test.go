package store

// Scope: the read-only, no-migrate, no-create database access of
// readonly.go (SR-1.1, SR-3.1, SR-3.4). withReadOnlyDB's open
// contract: a missing database is not found and nothing is created,
// what is not a database file is an error, fn receives the
// user_version, writes are refused and fn's error is returned.
// InstanceDataNames over hand-built states: a schema older than the
// connector tables (237ea59 at version 6, version 7, an empty file)
// gives an empty set and leaves the file byte-identical; each kind of
// instance data (connector item, poster, membership) marks its
// instance on its own; connector state that is not instance data, and
// a legacy item whose source equals an instance name, mark none.
//
// Package store, so the schema-test seams (rawOpenMigratedTo,
// csSeedVersion6, latestMigrationVersion) and raw SQL are available.
// Values are the schema-local placeholders of schema_test.go: package
// store cannot import testkit.
//
// Not here: states written by real JSONL cycles, the testkit corpus and
// legacy Slack items, and the probe of a populated or live database
// (instancedata_test.go, package store_test); the core seam
// (internal/core/instancedata_test.go); read-only reads waiting out lock
// contention (contention_test.go).

import (
	"context"
	"database/sql"
	"encoding/binary"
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

const (
	roMessageExternalID = csConvNative + ":M0SCHEMA01"
	roConversationKind  = "public_channel"
)

// roDBFile returns the database file's bytes and the user_version in
// its header (offset 60, big-endian), read without opening SQLite.
func roDBFile(t *testing.T, stateDir string) ([]byte, int) {
	t.Helper()
	b, err := os.ReadFile(config.DBPath(stateDir))
	if err != nil {
		t.Fatalf("read database file: %v", err)
	}
	if len(b) < 64 {
		// An empty file is a database at version 0.
		return b, 0
	}
	return b, int(binary.BigEndian.Uint32(b[60:64]))
}

// roAssertFileUnchanged fails unless the database file holds exactly
// before and its header user_version is wantVersion.
func roAssertFileUnchanged(t *testing.T, stateDir string, before []byte, wantVersion int) {
	t.Helper()
	after, version := roDBFile(t, stateDir)
	if version != wantVersion {
		t.Errorf("user_version after probe = %d, want %d", version, wantVersion)
	}
	if !reflect.DeepEqual(after, before) {
		t.Errorf("database file changed: %d bytes before, %d after", len(before), len(after))
	}
}

// roCount returns the row count of table.
func roCount(t *testing.T, db *sql.DB, table string) int {
	t.Helper()
	var n int
	if err := db.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM "+table).Scan(&n); err != nil {
		t.Fatalf("count %s: %v", table, err)
	}
	return n
}

// roInstanceDataTables are the tables instance data lives in.
var roInstanceDataTables = []string{"connector_items", "posters", "memberships"}

// roAssertSeeded fails unless exactly the tables in want hold rows
// among roInstanceDataTables, so each case seeds what it claims.
func roAssertSeeded(t *testing.T, db *sql.DB, want ...string) {
	t.Helper()
	wanted := map[string]bool{}
	for _, tbl := range want {
		wanted[tbl] = true
	}
	for _, tbl := range roInstanceDataTables {
		if got := roCount(t, db, tbl) > 0; got != wanted[tbl] {
			t.Fatalf("precondition: %s has rows = %v, want %v", tbl, got, wanted[tbl])
		}
	}
}

func roSeedConversation(t *testing.T, s *Store, instance, native string) {
	t.Helper()
	if err := s.UpsertConversation(context.Background(), ConversationDescriptor{
		Instance: instance, NativeID: native, Kind: roConversationKind,
	}); err != nil {
		t.Fatalf("UpsertConversation: %v", err)
	}
}

// roSeedConnectorItem stores a connector item of csInstance with no
// poster: no author name and no poster IDs to create.
func roSeedConnectorItem(t *testing.T, s *Store) {
	t.Helper()
	roSeedConversation(t, s, csInstance, csConvNative)
	it := makeItemB(roMessageExternalID, "connector item body")
	it.Source, it.Scope, it.Author = csInstance, csConvNative, csPoster
	if _, err := s.InsertConnectorItem(context.Background(), ConnectorItemInsert{
		Item: it, ConversationRef: csConv, RawTextHash: "raw-hash", ObservedAt: it.Timestamp,
	}); err != nil {
		t.Fatalf("InsertConnectorItem: %v", err)
	}
}

func roSeedPoster(t *testing.T, s *Store) {
	t.Helper()
	if _, err := s.EnsurePoster(context.Background(), csPoster); err != nil {
		t.Fatalf("EnsurePoster: %v", err)
	}
}

// roSeedMembershipOnly stores a membership of csInstance with no
// poster row. Through the store APIs a membership's poster always
// exists (foreign key); foreign keys are off on this one connection
// only so the memberships table's contribution is seen alone.
func roSeedMembershipOnly(t *testing.T, s *Store) {
	t.Helper()
	ctx := context.Background()
	roSeedConversation(t, s, csInstance, csConvNative)
	conn, err := s.DB().Conn(ctx)
	if err != nil {
		t.Fatalf("Conn: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := conn.ExecContext(ctx, "PRAGMA foreign_keys = OFF"); err != nil {
		t.Fatalf("foreign_keys off: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `
		INSERT INTO memberships (instance, conversation_ref, poster_id, first_seen, last_seen, is_current)
		VALUES (?, ?, ?, 1700000000, 1700000000, 1)`, csInstance, csConv, csPoster); err != nil {
		t.Fatalf("insert membership: %v", err)
	}
}

// roSeedConnectorStateOnly stores, for csInstanceOther, everything a
// connector writes that is not instance data: a conversation, its
// ingest state with an error, a failed membership snapshot and
// connector health.
func roSeedConnectorStateOnly(t *testing.T, s *Store) {
	t.Helper()
	ctx := context.Background()
	at := time.Unix(1_700_000_000, 0).UTC()
	roSeedConversation(t, s, csInstanceOther, csConvNative)
	ref := csInstanceOther + ":" + csConvNative
	if err := s.RecordIngestProgress(ctx, ref, "cursor-1", false, at); err != nil {
		t.Fatalf("RecordIngestProgress: %v", err)
	}
	if err := s.RecordIngestError(ctx, ref, "rate_limited"); err != nil {
		t.Fatalf("RecordIngestError: %v", err)
	}
	if err := s.RecordMembershipFailure(ctx, ref, "conversation_unavailable", at); err != nil {
		t.Fatalf("RecordMembershipFailure: %v", err)
	}
	if err := s.UpdateConnectorHealth(ctx, csInstanceOther, HealthUpdate{State: "rate_limited"}); err != nil {
		t.Fatalf("UpdateConnectorHealth: %v", err)
	}
}

// roSeedLegacyItemNamedLikeAnInstance stores a legacy item (no
// connector data) whose source equals csInstance.
func roSeedLegacyItemNamedLikeAnInstance(t *testing.T, s *Store) {
	t.Helper()
	it := makeItemB("ext-legacy-1", "legacy item body")
	it.Source = csInstance
	if _, err := s.InsertItem(context.Background(), it); err != nil {
		t.Fatalf("InsertItem: %v", err)
	}
}

func TestWithReadOnlyDB_MissingDatabaseIsNotFoundAndCreatesNothing(t *testing.T) {
	cases := []struct {
		name     string
		stateDir func(t *testing.T) string
	}{
		{"empty state directory", func(t *testing.T) string { return t.TempDir() }},
		{"absent state directory", func(t *testing.T) string { return filepath.Join(t.TempDir(), "absent") }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			dir := tc.stateDir(t)
			before, _ := os.ReadDir(dir)

			called := false
			found, err := withReadOnlyDB(ctx, dir, func(context.Context, *sql.DB, int) error {
				called = true
				return nil
			})
			if err != nil || found || called {
				t.Fatalf("withReadOnlyDB = (found %v, err %v), fn called %v; want not found, no error, fn not called", found, err, called)
			}
			names, err := InstanceDataNames(ctx, dir)
			if err != nil || len(names) != 0 {
				t.Fatalf("InstanceDataNames = (%v, %v), want empty set and no error", names, err)
			}

			after, err := os.ReadDir(dir)
			if err != nil && !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("ReadDir: %v", err)
			}
			if !reflect.DeepEqual(after, before) {
				t.Fatalf("state directory changed: %v, want %v", after, before)
			}
		})
	}
}

func TestWithReadOnlyDB_WhatIsNotADatabaseFileIsAnError(t *testing.T) {
	cases := []struct {
		name    string
		wantErr string // stable substring of the error
		setup   func(t *testing.T) string
	}{
		{"no state directory given", "empty state directory", func(t *testing.T) string { return "" }},
		{"database path is a directory", "not a regular file", func(t *testing.T) string {
			dir := t.TempDir()
			if err := os.Mkdir(config.DBPath(dir), 0o700); err != nil {
				t.Fatalf("Mkdir: %v", err)
			}
			return dir
		}},
		{"database file is not SQLite", "not a database", func(t *testing.T) string {
			dir := t.TempDir()
			junk := make([]byte, 4096)
			copy(junk, "this file is not a database")
			if err := os.WriteFile(config.DBPath(dir), junk, 0o600); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
			return dir
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			dir := tc.setup(t)
			var before []byte
			if dir != "" {
				before, _ = os.ReadFile(config.DBPath(dir))
			}

			called := false
			_, err := withReadOnlyDB(ctx, dir, func(context.Context, *sql.DB, int) error {
				called = true
				return nil
			})
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) || called {
				t.Fatalf("withReadOnlyDB err = %v, fn called %v; want an error containing %q and fn not called", err, called, tc.wantErr)
			}
			if names, err := InstanceDataNames(ctx, dir); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("InstanceDataNames = (%v, %v), want an error containing %q", names, err, tc.wantErr)
			}

			if dir != "" {
				after, _ := os.ReadFile(config.DBPath(dir))
				if !reflect.DeepEqual(after, before) {
					t.Fatalf("database path contents changed")
				}
			}
		})
	}
}

func TestWithReadOnlyDB_PassesVersionRefusesWritesAndReturnsFnError(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s := openStoreBAt(t, dir)
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	latest := latestMigrationVersion(t)
	before, _ := roDBFile(t, dir)

	errFromFn := errors.New("fn failed")
	found, err := withReadOnlyDB(ctx, dir, func(ctx context.Context, db *sql.DB, version int) error {
		if version != latest {
			t.Errorf("version = %d, want %d", version, latest)
		}
		for _, write := range []string{
			"CREATE TABLE probe_write (x INTEGER)",
			"INSERT INTO posters (id, instance, native_id) VALUES ('" + csPoster + "', '" + csInstance + "', '" + csPosterNative + "')",
			"PRAGMA user_version = 99",
		} {
			if _, err := db.ExecContext(ctx, write); err == nil {
				t.Errorf("%s succeeded on the read-only handle", write)
			}
		}
		return errFromFn
	})
	if !found || !errors.Is(err, errFromFn) {
		t.Fatalf("withReadOnlyDB = (found %v, err %v), want found and fn's error", found, err)
	}
	roAssertFileUnchanged(t, dir, before, latest)
}

func TestInstanceDataNames_PreConnectorSchemaIsEmptyAndUntouched(t *testing.T) {
	cases := []struct {
		name    string
		version int
		build   func(t *testing.T, dir string)
	}{
		{"237ea59 schema (version 6) with rows in every table", 6, func(t *testing.T, dir string) {
			db := rawOpenMigratedTo(t, dir, 6)
			csSeedVersion6(t, db)
			if err := db.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
		}},
		{"version 7 (posters table, no memberships or connector items)", 7, func(t *testing.T, dir string) {
			if err := rawOpenMigratedTo(t, dir, 7).Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
		}},
		{"empty file (version 0)", 0, func(t *testing.T, dir string) {
			if err := os.WriteFile(config.DBPath(dir), nil, 0o600); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			tc.build(t, dir)
			before, version := roDBFile(t, dir)
			if version != tc.version {
				t.Fatalf("precondition: user_version = %d, want %d", version, tc.version)
			}

			names, err := InstanceDataNames(context.Background(), dir)
			if err != nil || len(names) != 0 {
				t.Fatalf("InstanceDataNames = (%v, %v), want empty set and no error", names, err)
			}
			roAssertFileUnchanged(t, dir, before, tc.version)
		})
	}
}

func TestInstanceDataNames_EachDataKindMarksItsInstance(t *testing.T) {
	cases := []struct {
		name   string
		seed   []func(t *testing.T, s *Store)
		tables []string // instance-data tables the seed fills
		want   []string
	}{
		{"connector item only", []func(*testing.T, *Store){roSeedConnectorItem},
			[]string{"connector_items"}, []string{csInstance}},
		{"poster only", []func(*testing.T, *Store){roSeedPoster},
			[]string{"posters"}, []string{csInstance}},
		{"membership only", []func(*testing.T, *Store){roSeedMembershipOnly},
			[]string{"memberships"}, []string{csInstance}},
		{"every kind for one instance is reported once", []func(*testing.T, *Store){roSeedConnectorItem, roSeedPoster, roSeedMembershipOnly},
			roInstanceDataTables, []string{csInstance}},
		{"connector state without instance data", []func(*testing.T, *Store){roSeedConnectorStateOnly},
			nil, []string{}},
		{"legacy item whose source is an instance name", []func(*testing.T, *Store){roSeedLegacyItemNamedLikeAnInstance},
			nil, []string{}},
		{"only the instance with data among connector state and legacy items",
			[]func(*testing.T, *Store){roSeedPoster, roSeedConnectorStateOnly, roSeedLegacyItemNamedLikeAnInstance},
			[]string{"posters"}, []string{csInstance}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			s := openStoreBAt(t, dir)
			t.Cleanup(func() { _ = s.Close() })
			for _, seed := range tc.seed {
				seed(t, s)
			}
			roAssertSeeded(t, s.DB(), tc.tables...)
			if err := s.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			names, err := InstanceDataNames(context.Background(), dir)
			if err != nil {
				t.Fatalf("InstanceDataNames: %v", err)
			}
			if !reflect.DeepEqual(names, tc.want) {
				t.Fatalf("InstanceDataNames = %v, want %v", names, tc.want)
			}
		})
	}
}
