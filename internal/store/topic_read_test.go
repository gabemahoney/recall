package store

// Scope: one owner's Topic usage read (topic_read.go; SR-2.3 part,
// SR-5.9 part, SR-1.1 and Resolution 6), in both forms: Store.TopicUsage
// over the open store and ReadTopicUsage, the read-only, no-create,
// no-migrate form the CLI uses.
//
// Covered: each owner reads exactly its own counters and an owner with no
// record reads zeros, with the owner identity compared bytewise and
// nothing written; the usage statement's plan uses the owner identity's
// index (the "owner record by identity" case of schema_plan_test.go,
// whose canonical statement must stay the store's own); the figures come
// from one read snapshot; the read-only form matches the open store, an
// absent database stays absent, a pre-015 database reads zeros with its
// bytes and user_version unchanged, and a database that cannot be read
// is an error; no error text holds the owner.
//
// Owner records come from cs015Seed (schema_test.go) with each owner's
// counters then set to trUsageA and trUsageB, figures that differ in
// every counter, so a read that returned another owner's record would
// show it. Package store cannot import testkit; values are the
// schema-local placeholders of schema_test.go.
//
// Not here: the usage operation's caller classification, limits and
// result shape (internal/core topics tests); the plan-assertion helper
// itself (TestTopicPlan_HelperRejectsBadPlans); withReadOnlyDB's own open
// contract (readonly_test.go).

import (
	"context"
	"database/sql"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
)

// The counters the tests give owner A (cs015OwnerA) and owner B
// (cs015OwnerB): distinct in every counter, and from cs015Seed's.
var (
	trUsageA = TopicUsage{TopicsUsed: 3, ValuesUsed: 7, BytesUsed: 211}
	trUsageB = TopicUsage{TopicsUsed: 5, ValuesUsed: 13, BytesUsed: 307}
)

// trOwnerByIdentity is the access path the usage read takes
// (topicPlanCases).
const trOwnerByIdentity = "owner record by identity"

// trUnknownOwner is a well-formed owner identity with no owner record in
// cs015Seed's database.
func trUnknownOwner() string { return cs015OwnerRow["owner"].(string) }

// trSetUsage sets the seeded owners' counters to trUsageA and trUsageB.
func trSetUsage(t *testing.T, db *sql.DB) {
	t.Helper()
	set := `UPDATE topic_owners SET topics_used = ?, values_used = ?, bytes_used = ? WHERE owner_id = ?`
	for id, u := range map[int]TopicUsage{cs015OwnerA: trUsageA, cs015OwnerB: trUsageB} {
		csExec(t, db, set, u.TopicsUsed, u.ValuesUsed, u.BytesUsed, id)
	}
}

// trSeededStoreAt opens the store of dir, closed on cleanup, holding
// cs015Seed's rows with trSetUsage's counters.
func trSeededStoreAt(t *testing.T, dir string) *Store {
	t.Helper()
	s := openStoreBAt(t, dir)
	t.Cleanup(func() { _ = s.Close() })
	cs015Seed(t, s.DB())
	trSetUsage(t, s.DB())
	return s
}

// trOwnerCases are the owner identities read, with the usage each reads:
// the two recorded owners their own counters, and every other identity
// (unknown, or differing from a recorded one only in case or by a byte)
// zeros. recorded marks the identities with an owner record.
func trOwnerCases() []struct {
	name     string
	owner    string
	want     TopicUsage
	recorded bool
} {
	return []struct {
		name     string
		owner    string
		want     TopicUsage
		recorded bool
	}{
		{"owner A reads its own counters", cs015Owner, trUsageA, true},
		{"owner B reads its own counters", cs015OwnerOther, trUsageB, true},
		{"an owner with no record reads zeros", trUnknownOwner(), TopicUsage{}, false},
		{"owner A's identity in another case reads zeros", strings.ToUpper(cs015Owner), TopicUsage{}, false},
		{"owner A's identity with a trailing space reads zeros", cs015Owner + " ", TopicUsage{}, false},
		{"owner A's identity with a trailing NUL byte reads zeros", cs015Owner + "\x00", TopicUsage{}, false},
		{"owner A's identity less its last byte reads zeros", cs015Owner[:len(cs015Owner)-1], TopicUsage{}, false},
		{"the empty identity reads zeros", "", TopicUsage{}, false},
	}
}

// trOwnerRecords returns how many owner records hold exactly owner.
func trOwnerRecords(t *testing.T, db *sql.DB, owner string) int {
	t.Helper()
	var n int
	if err := db.QueryRowContext(context.Background(),
		`SELECT count(*) FROM topic_owners WHERE owner = ?`, owner).Scan(&n); err != nil {
		t.Fatalf("count owner records: %v", err)
	}
	return n
}

// trAssertNoOwner fails if err's text holds owner (SR-7: no error echoes
// the owner).
func trAssertNoOwner(t *testing.T, err error, owner string) {
	t.Helper()
	if err != nil && strings.Contains(err.Error(), owner) {
		t.Errorf("error text holds the owner: %v", err)
	}
}

// TestTopicRead_EachOwnerReadsOnlyItsOwnRecord covers SR-2.3's one-owner
// read over the open store: each recorded owner reads its own counters
// and never the other's, an identity with no record (compared bytewise)
// reads zeros, and no read writes anything, an owner record least of all.
func TestTopicRead_EachOwnerReadsOnlyItsOwnRecord(t *testing.T) {
	if trUsageA.TopicsUsed == trUsageB.TopicsUsed || trUsageA.ValuesUsed == trUsageB.ValuesUsed ||
		trUsageA.BytesUsed == trUsageB.BytesUsed {
		t.Fatalf("precondition: owners' counters %+v and %+v share a figure", trUsageA, trUsageB)
	}
	ctx := context.Background()
	s := trSeededStoreAt(t, t.TempDir())
	db := s.DB()
	before := csTakeSnapshot(t, db, cs015Tables)
	owners := roCount(t, db, cs015Owners)

	for _, tc := range trOwnerCases() {
		t.Run(tc.name, func(t *testing.T) {
			if got := trOwnerRecords(t, db, tc.owner) == 1; got != tc.recorded {
				t.Fatalf("precondition: identity has an owner record = %v, want %v", got, tc.recorded)
			}
			got, err := s.TopicUsage(ctx, tc.owner)
			if err != nil {
				t.Fatalf("TopicUsage: %v", err)
			}
			if got != tc.want {
				t.Errorf("TopicUsage = %+v, want %+v", got, tc.want)
			}
			if n := trOwnerRecords(t, db, tc.owner); n != trBtoi(tc.recorded) {
				t.Errorf("owner records for the identity after the read = %d, want %d", n, trBtoi(tc.recorded))
			}
		})
	}
	if n := roCount(t, db, cs015Owners); n != owners {
		t.Errorf("owner records after the reads = %d, want %d", n, owners)
	}
	csAssertPreserved(t, before, csTakeSnapshot(t, db, cs015Tables))
}

// trBtoi is 1 for true and 0 for false.
func trBtoi(b bool) int {
	if b {
		return 1
	}
	return 0
}

// TestTopicRead_UsageStatementPlan pins the usage read's statement to the
// "owner record by identity" access path: the store's statement is that
// case's canonical statement, and its plan finds the owner record through
// the owner identity's index without reading a Topic table whole. A
// variant that cannot use the index fails the same assertion, so the
// check fails if the read stops using it.
func TestTopicRead_UsageStatementPlan(t *testing.T) {
	i := slices.IndexFunc(topicPlanCases, func(c topicPlanCase) bool { return c.path == trOwnerByIdentity })
	if i < 0 {
		t.Fatalf("topicPlanCases has no %q case", trOwnerByIdentity)
	}
	tc := topicPlanCases[i]
	norm := func(s string) string { return strings.Join(strings.Fields(s), " ") }
	if norm(lookupTopicOwnerSQL) != norm(tc.stmt) {
		t.Errorf("the usage statement is not the %q case's canonical statement\n got:  %s\n want: %s",
			tc.path, norm(lookupTopicOwnerSQL), norm(tc.stmt))
	}

	db := cs015SeededStore(t)
	assertTopicPlan(t, db, tc.path, lookupTopicOwnerSQL, tc.want)

	defeated := strings.Replace(lookupTopicOwnerSQL, "WHERE owner = ?", "WHERE +owner = ?", 1)
	if defeated == lookupTopicOwnerSQL {
		t.Fatalf("precondition: the usage statement has no %q to defeat", "WHERE owner = ?")
	}
	plan, problems := topicPlanProblems(t, db, defeated, tc.want)
	if !slices.ContainsFunc(problems, func(p string) bool { return strings.Contains(p, "does not use") }) {
		t.Errorf("a usage statement that cannot use the owner index passed the plan assertion: problems %q\nplan:\n  %s",
			problems, strings.Join(plan, "\n  "))
	}
}

// TestTopicRead_OneSnapshot covers SR-5.9's one read snapshot for usage,
// on both forms: while a writer holds an uncommitted change to all three
// of owner A's counters, the read returns all three as they were (and is
// not blocked by the writer); once it commits, all three as written.
func TestTopicRead_OneSnapshot(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s := trSeededStoreAt(t, dir)
	forms := []struct {
		name string
		read func() (TopicUsage, error)
	}{
		{"open store", func() (TopicUsage, error) { return s.TopicUsage(ctx, cs015Owner) }},
		{"read-only form", func() (TopicUsage, error) { return ReadTopicUsage(ctx, dir, cs015Owner) }},
	}
	for _, f := range forms {
		t.Run(f.name, func(t *testing.T) {
			trSetUsage(t, s.DB()) // owner A at trUsageA again
			tx, err := s.DB().BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("begin write tx: %v", err)
			}
			defer func() { _ = tx.Rollback() }()
			if _, err := tx.ExecContext(ctx,
				`UPDATE topic_owners SET topics_used = ?, values_used = ?, bytes_used = ? WHERE owner_id = ?`,
				trUsageB.TopicsUsed, trUsageB.ValuesUsed, trUsageB.BytesUsed, cs015OwnerA); err != nil {
				t.Fatalf("update owner A's counters: %v", err)
			}

			got, err := f.read()
			if err != nil || got != trUsageA {
				t.Errorf("read during an uncommitted write = (%+v, %v), want (%+v, nil)", got, err, trUsageA)
			}
			if err := tx.Commit(); err != nil {
				t.Fatalf("commit: %v", err)
			}
			got, err = f.read()
			if err != nil || got != trUsageB {
				t.Errorf("read after the commit = (%+v, %v), want (%+v, nil)", got, err, trUsageB)
			}
		})
	}
}

// TestTopicRead_ReadOnlyFormMatchesOpenStore covers the read-only form
// over a populated database: for every owner identity it reads what the
// open store reads, with the store open (rows still in the WAL) and
// closed, and it leaves a closed database's bytes and user_version
// unchanged, so no owner record is ever created.
func TestTopicRead_ReadOnlyFormMatchesOpenStore(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s := trSeededStoreAt(t, dir)
	open := map[string]TopicUsage{}
	for _, tc := range trOwnerCases() {
		got, err := s.TopicUsage(ctx, tc.owner)
		if err != nil || got != tc.want {
			t.Fatalf("%s: TopicUsage = (%+v, %v), want (%+v, nil)", tc.name, got, err, tc.want)
		}
		open[tc.owner] = got
	}

	check := func(t *testing.T) {
		t.Helper()
		for _, tc := range trOwnerCases() {
			got, err := ReadTopicUsage(ctx, dir, tc.owner)
			if err != nil || got != open[tc.owner] {
				t.Errorf("%s: ReadTopicUsage = (%+v, %v), want the open store's (%+v, nil)", tc.name, got, err, open[tc.owner])
			}
		}
	}
	t.Run("store open", check)

	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	before, version := roDBFile(t, dir)
	if want := latestMigrationVersion(t); version != want {
		t.Fatalf("precondition: user_version = %d, want %d", version, want)
	}
	t.Run("store closed", func(t *testing.T) {
		check(t)
		roAssertFileUnchanged(t, dir, before, version)
	})
}

// TestTopicRead_ReadOnlyFormAbsentDatabaseCreatesNothing covers the
// read-only form with no database: every owner reads zeros with no
// error, and the state directory is left as it was (an absent one stays
// absent, an empty one empty).
func TestTopicRead_ReadOnlyFormAbsentDatabaseCreatesNothing(t *testing.T) {
	cases := []struct {
		name     string
		stateDir func(t *testing.T) string
	}{
		{"absent state directory", func(t *testing.T) string { return filepath.Join(t.TempDir(), "absent") }},
		{"empty state directory", func(t *testing.T) string { return t.TempDir() }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := tc.stateDir(t)
			before, err := os.ReadDir(dir)
			if err != nil && !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("ReadDir: %v", err)
			}
			for _, owner := range []string{cs015Owner, trUnknownOwner()} {
				got, err := ReadTopicUsage(context.Background(), dir, owner)
				if err != nil || got != (TopicUsage{}) {
					t.Errorf("ReadTopicUsage = (%+v, %v), want zeros and no error", got, err)
				}
			}
			after, err := os.ReadDir(dir)
			if err != nil && !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("ReadDir: %v", err)
			}
			if !reflect.DeepEqual(after, before) {
				t.Errorf("state directory changed: %v, want %v", after, before)
			}
		})
	}
}

// TestTopicRead_ReadOnlyFormPreTopicDatabaseReadsZerosUntouched covers
// the read-only form over a database that predates migration 015: every
// owner reads zeros with no error, and the file's bytes and user_version
// are unchanged (it is neither migrated nor written).
func TestTopicRead_ReadOnlyFormPreTopicDatabaseReadsZerosUntouched(t *testing.T) {
	cases := []struct {
		name    string
		version int
		build   func(t *testing.T, dir string)
	}{
		{"version 14 with rows in every table", cs015Version - 1, func(t *testing.T, dir string) {
			db := rawOpenMigratedTo(t, dir, cs015Version-1)
			csSeedPreTopics(t, db)
			if err := db.Close(); err != nil {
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
			for _, owner := range []string{cs015Owner, trUnknownOwner()} {
				got, err := ReadTopicUsage(context.Background(), dir, owner)
				if err != nil || got != (TopicUsage{}) {
					t.Errorf("ReadTopicUsage = (%+v, %v), want zeros and no error", got, err)
				}
			}
			roAssertFileUnchanged(t, dir, before, tc.version)
		})
	}
}

// TestTopicRead_ReadOnlyFormUnreadableDatabaseIsAnError covers the
// read-only form over a database that exists but cannot be read: each is
// an error, never zeros, its text does not hold the owner, and the file is
// left as it was.
func TestTopicRead_ReadOnlyFormUnreadableDatabaseIsAnError(t *testing.T) {
	cases := []struct {
		name  string
		skip  string // why the case cannot run here; "" runs it
		setup func(t *testing.T) string
	}{
		{"database file is not SQLite", "", func(t *testing.T) string {
			dir := t.TempDir()
			junk := make([]byte, 4096)
			copy(junk, "this file is not a database")
			if err := os.WriteFile(config.DBPath(dir), junk, 0o600); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
			return dir
		}},
		{"database path is a directory", "", func(t *testing.T) string {
			dir := t.TempDir()
			if err := os.Mkdir(config.DBPath(dir), 0o700); err != nil {
				t.Fatalf("Mkdir: %v", err)
			}
			return dir
		}},
		{"database file without read permission", trSkipIfRoot(), func(t *testing.T) string {
			dir := t.TempDir()
			if err := openStoreBAt(t, dir).Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if err := os.Chmod(config.DBPath(dir), 0); err != nil {
				t.Fatalf("Chmod: %v", err)
			}
			t.Cleanup(func() { _ = os.Chmod(config.DBPath(dir), 0o600) })
			return dir
		}},
		{"migrated database whose owner table is missing", "", func(t *testing.T) string {
			dir := t.TempDir()
			s := openStoreBAt(t, dir)
			csExec(t, s.DB(), `DROP TABLE topic_owners`)
			if err := s.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			return dir
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.skip != "" {
				t.Skip(tc.skip)
			}
			dir := tc.setup(t)
			info, err := os.Stat(config.DBPath(dir))
			if err != nil {
				t.Fatalf("precondition: the database path exists: %v", err)
			}
			var before []byte
			if info.Mode().IsRegular() && info.Mode().Perm() != 0 {
				before, _ = os.ReadFile(config.DBPath(dir))
			}
			for _, owner := range []string{cs015Owner, trUnknownOwner()} {
				got, err := ReadTopicUsage(context.Background(), dir, owner)
				if err == nil {
					t.Errorf("ReadTopicUsage = (%+v, nil), want an error", got)
				}
				if got != (TopicUsage{}) {
					t.Errorf("ReadTopicUsage figures on error = %+v, want zeros", got)
				}
				trAssertNoOwner(t, err, owner)
			}
			if before != nil {
				after, _ := os.ReadFile(config.DBPath(dir))
				if !reflect.DeepEqual(after, before) {
					t.Errorf("database file changed: %d bytes before, %d after", len(before), len(after))
				}
			}
		})
	}
}

// trSkipIfRoot returns why a permission case cannot run as root ("" when
// it can): root reads a file whatever its mode.
func trSkipIfRoot() string {
	if os.Geteuid() == 0 {
		return "running as root, which reads a file without read permission"
	}
	return ""
}

// TestTopicRead_OpenStoreErrorsDoNotHoldTheOwner covers the open-store
// form's failures: each is an error, never zeros, and its text does not
// hold the owner (the owner is only ever bound as an argument).
func TestTopicRead_OpenStoreErrorsDoNotHoldTheOwner(t *testing.T) {
	cases := []struct {
		name  string
		store func(t *testing.T) *Store
		ctx   func() context.Context
	}{
		{"context already cancelled", func(t *testing.T) *Store { return trSeededStoreAt(t, t.TempDir()) },
			func() context.Context {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				return ctx
			}},
		{"owner table missing", func(t *testing.T) *Store {
			s := openStoreB(t)
			csExec(t, s.DB(), `DROP TABLE topic_owners`)
			return s
		}, context.Background},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := tc.store(t)
			for _, owner := range []string{cs015Owner, trUnknownOwner()} {
				got, err := s.TopicUsage(tc.ctx(), owner)
				if err == nil || got != (TopicUsage{}) {
					t.Errorf("TopicUsage = (%+v, %v), want zeros and an error", got, err)
				}
				trAssertNoOwner(t, err, owner)
			}
		})
	}
}
