package store_test

// Scope: the Topic store's write-safety primitives
// in topic_txrecord.go, topic_owner.go, topic_lookup.go and topic_seed.go.
//
// Covered: the owner record and its two per-owner FTS5 indexes (created
// with the record, named from the internal number alone, never shared,
// rolled back with it, created once under two handles, scoped to their
// owner); the value hash against its goldens; by-bytes lookups (found,
// absent, same-hash values told apart by their bytes, Topic and owner
// scoping, equal inputs sharing one read, the 1,000-entry read bound
// across a transaction's lookups); derived vector keys against their
// goldens and their inverse; vector point deletes (exact removal, absent
// keys, other models, values and owners untouched, the vector cap); the
// row-budget backstop (a Cutover Purge record's message and trigger rows
// included); the Cutover Purge batch kind's spacing and record semantics
// and the record's privacy boundary (enum values, numbers, flags and times
// only), but not the purge's full deletion audit (connector_purge_test.go); and every
// form of the test-only seeding entry
// point (values with and without a chosen hash, a seed larger than one
// transaction, recorded, unrecorded and re-seeded vectors, the
// refusals), each checked against totals recomputed from the rows.
//
// The single-transaction add (topic_add.go): see the TopicAdd
// tests at the end of this file (outcomes, atomicity, the read-bound and
// inline-limit signals, owner scoping, liveness, recorded transactions).
// The liveness definition itself is topic_live_test.go's.
//
// The staged add (topic_add.go StagedTopicAdd, the lease check of the
// single-transaction add and RetryTopicWrite) is the TopicStaged and
// TopicLeaseWait/TopicLeaseCheck tests after them: a staged Topic's state
// invisible until the one publish; positions taken at once; batches within
// the budget, spaced and renewing; release and the freed key; a holder that
// loses its lease or stage; the read-bound snapshots; a writer polling a held
// lease with no time limit; an expired lease abandoned in the add's own
// transaction; other owners unaffected. The core flow over it (routing,
// failure mapping, cancellation, renewal) is internal/core's
// topics_staging_test.go.
//
// Status counts are tested (topic_status.go) at the end of this file:
// the owner and admin figures, scoping, a read-only store, only live values
// counted (against an oracle restating the liveness rule), the current model
// and recorded vectors, staged and abandoned stages, and the time of the
// reads at a large seeded size. It also covers selection and conditional outcomes:
// exact owner-scoped snapshot reads, ordering/liveness/backlog exclusion,
// atomic replacements, stale guards, retry durability and failure states.
//
// Not here: the schema (schema_test.go), statement plans
// (schema_plan_test.go), the owner usage read (topic_read_test.go), the
// operations' index rows and the transaction-record check of later
// operations, and lookups through an outstanding merge.
//
// Package store_test, because package store tests cannot import testkit;
// the unexported primitives come through export_test.go. Keys, values,
// hashes, derived keys, vectors, phases and owners come from testkit
// (topics_fixture.go and the JSONL fixture), limits from the store's
// exported constants. Rows are read back with raw SQL on the store's
// own database.
// TopicKNN covers both forms, rowids filtering, partition isolation, exact
// deep/tied cuts and one-snapshot model/leg/count reads. TopicAwaitingPurge
// independently verifies every transaction, vector safety, merge and rollback.
// The TopicEmbeddingState and TopicCurrentModel tests cover the durable
// complete model record and current-model inline/purge vector limits.
// SemanticCatchUp covers durable accounting, snapshot/guard interleavings and
// stage cleanup. Its SQL access plans are in schema_plan_test.go.

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	sqlitevec "github.com/asg017/sqlite-vec-go-bindings/ncruces"
	"github.com/ncruces/go-sqlite3"
	sqlite3driver "github.com/ncruces/go-sqlite3/driver"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/worker"
	"github.com/gabemahoney/recall/testkit"
)

var (
	tpOwnerA = testkit.JSONLPosterID(testkit.JSONLBotOne)
	tpOwnerB = testkit.JSONLPosterID(testkit.JSONLBotTwo)
	tpKeyOne = testkit.TopicStoreKeys[0]
	tpKeyTwo = testkit.TopicStoreKeys[1]
	tpKeys3  = testkit.TopicStoreKeys[2]
)

// tpErrRollback makes a transaction function fail on purpose.
var tpErrRollback = errors.New("test: roll back")

// tpOpenIn opens a store on dir, closed on cleanup, with the per-test record
// hook installed: the test fails at cleanup on any row-budget, vector-cap,
// inline-limit, point-form or chunk violation in the handle's Topic
// transactions. Every Topic store test opens its handles here.
func tpOpenIn(t testing.TB, dir string) (*store.Store, *testkit.TopicTxRecorder) {
	t.Helper()
	s, err := store.Open(dir)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s, testkit.RecordTopicTx(t, s)
}

// tpOpen opens a store in t.TempDir() under the record hook.
func tpOpen(t *testing.T) *store.Store {
	t.Helper()
	s, _ := tpOpenIn(t, t.TempDir())
	return s
}

// tpOpenRecorded is tpOpen that also returns the handle's recorder.
func tpOpenRecorded(t *testing.T) (*store.Store, *testkit.TopicTxRecorder) {
	t.Helper()
	return tpOpenIn(t, t.TempDir())
}

// tpFakeTime is a store Clock and sleep seam that waits for nothing: a
// sleep advances the clock by the wait and notes it, so batch spacing runs
// instantly and exactly. onSleep, when set, runs at the start of each wait,
// with the clock not yet advanced.
type tpFakeTime struct {
	mu      sync.Mutex
	now     time.Time
	slept   []time.Duration
	onSleep func(ctx context.Context, d time.Duration)
}

func (c *tpFakeTime) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *tpFakeTime) Set(at time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = at
}

func (c *tpFakeTime) Advance(d time.Duration) { c.Set(c.Now().Add(d)) }

func (c *tpFakeTime) Waits() []time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.slept)
}

func (c *tpFakeTime) Sleep(ctx context.Context, d time.Duration) error {
	if c.onSleep != nil {
		c.onSleep(ctx, d)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	c.slept = append(c.slept, d)
	c.mu.Unlock()
	c.Advance(d)
	return nil
}

// tpOpenTimed opens a recorded store whose clock and waits are fake, starting
// at the fixture's base time.
func tpOpenTimed(t *testing.T) (*store.Store, *testkit.TopicTxRecorder, *tpFakeTime) {
	t.Helper()
	return tpTimedIn(t, t.TempDir())
}

// tpTimedIn is tpOpenTimed on dir.
func tpTimedIn(t testing.TB, dir string) (*store.Store, *testkit.TopicTxRecorder, *tpFakeTime) {
	t.Helper()
	s, rec := tpOpenIn(t, dir)
	clock := &tpFakeTime{now: testkit.TopicStoreClockBase}
	s.SetClock(clock.Now)
	s.SetSleep(clock.Sleep)
	return s, rec, clock
}

// tpPublished fails unless stats is one of the records the handle's observer
// received, whole.
func tpPublished(t *testing.T, rec *testkit.TopicTxRecorder, stats store.TopicTxStats) {
	t.Helper()
	if !slices.ContainsFunc(rec.Records(), func(r store.TopicTxStats) bool { return reflect.DeepEqual(r, stats) }) {
		t.Errorf("the returned record %+v was not published to the observer", stats)
	}
}

// tpSpacingMS is the batch-spacing record's end in unix milliseconds, -1
// while none has been written.
func tpSpacingMS(t *testing.T, db *sql.DB) int64 {
	t.Helper()
	return tpInt(t, db, `SELECT COALESCE(last_end_ms, -1) FROM topic_batch_spacing WHERE id = 1`)
}

// tpBatch runs a Topic transaction of kind whose body is fn, or nothing.
func tpBatch(ctx context.Context, s *store.Store, kind store.TopicTxKind, fn func(*store.TopicTx) error) (store.TopicTxStats, error) {
	return s.RunTopicTx(ctx, kind, func(x *store.TopicTx) error {
		if fn == nil {
			return nil
		}
		return fn(x)
	})
}

// tpEnsureIn is a transaction body that ensures owner's record.
func tpEnsureIn(owner string) func(*store.TopicTx) error {
	return func(x *store.TopicTx) error {
		_, _, err := x.GetOrCreateOwner(context.Background(), owner)
		return err
	}
}

// tpInt returns the one integer q returns.
func tpInt(t *testing.T, db *sql.DB, q string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := db.QueryRow(q, args...).Scan(&n); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return n
}

// tpStrings returns the first column of every row q returns.
func tpStrings(t *testing.T, db *sql.DB, q string, args ...any) []string {
	t.Helper()
	rows, err := db.Query(q, args...)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			t.Fatalf("%s: scan: %v", q, err)
		}
		out = append(out, s)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return out
}

// tpEnsure runs getOrCreate for owner in its own transaction.
func tpEnsure(t *testing.T, s *store.Store, owner string) (store.TopicOwnerRecord, bool, store.TopicTxStats) {
	t.Helper()
	var rec store.TopicOwnerRecord
	var created bool
	stats, err := s.RunTopicTx(context.Background(), store.TopicTxSeeding, func(x *store.TopicTx) error {
		var err error
		rec, created, err = x.GetOrCreateOwner(context.Background(), owner)
		return err
	})
	if err != nil {
		t.Fatalf("get or create owner: %v", err)
	}
	return rec, created, stats
}

// tpOwnerID returns the internal number of owner's record, which must exist.
func tpOwnerID(t *testing.T, s *store.Store, owner string) int64 {
	t.Helper()
	rec, found, err := s.LookupTopicOwner(context.Background(), owner)
	if err != nil || !found {
		t.Fatalf("owner record lookup: found %v, err %v", found, err)
	}
	return rec.OwnerID
}

// tpTopicID returns the stored Topic holding the folded key of an owner.
func tpTopicID(t *testing.T, s *store.Store, owner string, key store.TopicSeedKey) int64 {
	t.Helper()
	return tpInt(t, s.DB(), `SELECT topic_id FROM topic_keys WHERE owner_id = ? AND folded = ?`,
		tpOwnerID(t, s, owner), key.Folded)
}

// tpIndexTables returns the names of every per-owner FTS5 table.
func tpIndexTables(t *testing.T, db *sql.DB) []string {
	t.Helper()
	return tpStrings(t, db, `SELECT name FROM sqlite_master
		WHERE type = 'table' AND name LIKE 'topic_%fts%' AND sql LIKE 'CREATE VIRTUAL TABLE%' ORDER BY name`)
}

func tpSeedValues(vals [][]byte) []store.TopicSeedValue {
	out := make([]store.TopicSeedValue, len(vals))
	for i, v := range vals {
		out[i] = store.TopicSeedValue{Bytes: v}
	}
	return out
}

// tpSeed seeds values (distinct, of the minimum size unless given) into
// the Topic of key for owner.
func tpSeed(t *testing.T, s *store.Store, owner string, key store.TopicSeedKey, vals []store.TopicSeedValue) store.TopicSeedResult {
	t.Helper()
	res, err := s.TestOnlySeedTopicValues(context.Background(), store.TopicSeed{
		Owner: owner, Keys: []store.TopicSeedKey{key}, Values: vals})
	if err != nil {
		t.Fatalf("seed values: %v", err)
	}
	if len(res.ValueNumbers) != len(vals) {
		t.Fatalf("seed reported %d value numbers for %d values", len(res.ValueNumbers), len(vals))
	}
	return res
}

// tpDistinct seeds count distinct values of the minimum size.
func tpDistinct(t *testing.T, s *store.Store, owner string, key store.TopicSeedKey, count int) store.TopicSeedResult {
	t.Helper()
	return tpSeed(t, s, owner, key, tpSeedValues(testkit.TopicStoreValues(count, testkit.TopicStoreValueMinSize)))
}

func tpVectorOf(valueNumber int64) []float32 { return testkit.TopicStoreVector(int(valueNumber)) }

func tpVectorSeed(owner, model string, nums []int64, vec func(int64) []float32) store.TopicVectorSeed {
	return store.TopicVectorSeed{Owner: owner, Model: model, ValueNumbers: nums, Vector: vec}
}

func tpBlob(t *testing.T, v []float32) []byte {
	t.Helper()
	b, err := sqlitevec.SerializeFloat32(v)
	if err != nil {
		t.Fatalf("serialize vector: %v", err)
	}
	return b
}

// tpVector returns the stored vector under a derived key and whether one exists.
func tpVector(t *testing.T, db *sql.DB, key string) ([]byte, bool) {
	t.Helper()
	var b []byte
	err := db.QueryRow(`SELECT embedding FROM topic_vectors WHERE vector_key = ?`, key).Scan(&b)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false
	}
	if err != nil {
		t.Fatalf("read vector %q: %v", key, err)
	}
	return b, true
}

func tpVectorCount(t *testing.T, db *sql.DB) int64 {
	t.Helper()
	return tpInt(t, db, `SELECT COUNT(*) FROM topic_vectors`)
}

// tpWithinLimits fails unless every seeding transaction committed within
// the row budget, the vector cap and the read bound.
func tpWithinLimits(t *testing.T, txs []store.TopicTxStats) {
	t.Helper()
	for i, tx := range txs {
		if tx.Kind != store.TopicTxSeeding || !tx.Committed {
			t.Errorf("seeding tx %d: kind %q, committed %v", i, tx.Kind, tx.Committed)
		}
		if tx.BudgetRows() > store.TopicRowBudget || tx.VectorsRemoved > store.TopicVectorCap ||
			tx.ValueRowsRead > store.TopicValueReadBound {
			t.Errorf("seeding tx %d: %d budgeted rows, %d vectors removed, %d value rows read",
				i, tx.BudgetRows(), tx.VectorsRemoved, tx.ValueRowsRead)
		}
	}
}

// ---------------------------------------------------------------------
// Owner records and their indexes
// ---------------------------------------------------------------------

func TestTopicOwner_CreationMakesTwoIndexes(t *testing.T) {
	s := tpOpen(t)
	rec, created, stats := tpEnsure(t, s, tpOwnerA)
	if !created || rec.OwnerID == 0 {
		t.Fatalf("new owner: created %v, number %d", created, rec.OwnerID)
	}
	valueName, keyName := store.TopicIndexNames(rec.OwnerID)
	if got, want := tpIndexTables(t, s.DB()), []string{keyName, valueName}; !slices.Equal(got, want) {
		t.Fatalf("owner index tables = %v, want exactly %v", got, want)
	}
	for _, name := range []string{valueName, keyName} {
		var def string
		if err := s.DB().QueryRow(`SELECT sql FROM sqlite_master WHERE name = ?`, name).Scan(&def); err != nil {
			t.Fatalf("index %s: %v", name, err)
		}
		if !strings.Contains(def, "fts5") || !strings.Contains(def, "unicode61 remove_diacritics 2") {
			t.Errorf("index %s declares %q, want an fts5 table with tokenizer unicode61 remove_diacritics 2", name, def)
		}
		if strings.Contains(name, tpOwnerA) || strings.Contains(def, tpOwnerA) {
			t.Errorf("index %s leaks the owner identity: %q", name, def)
		}
		if suffix := name[strings.LastIndex(name, "_")+1:]; suffix != strconv.FormatInt(rec.OwnerID, 10) {
			t.Errorf("index %s is not named from the owner number %d alone", name, rec.OwnerID)
		}
	}
	var kinds []store.TopicBookkeeping
	for _, st := range stats.Statements {
		kinds = append(kinds, st.Bookkeeping)
	}
	if want := []store.TopicBookkeeping{store.TopicBookOwner, store.TopicBookOwnerIndex, store.TopicBookOwnerIndex}; !slices.Equal(kinds, want) {
		t.Errorf("creation recorded statements %v, want %v", kinds, want)
	}
	if stats.BudgetRows() != 0 {
		t.Errorf("owner creation counted %d budgeted rows; bookkeeping is outside the budget", stats.BudgetRows())
	}
}

func TestTopicOwner_SecondOwnerGetsItsOwnPair(t *testing.T) {
	s := tpOpen(t)
	a, _, _ := tpEnsure(t, s, tpOwnerA)
	b, created, _ := tpEnsure(t, s, tpOwnerB)
	if !created || a.OwnerID == b.OwnerID {
		t.Fatalf("owners A and B share number %d (created %v)", a.OwnerID, created)
	}
	av, ak := store.TopicIndexNames(a.OwnerID)
	bv, bk := store.TopicIndexNames(b.OwnerID)
	got := tpIndexTables(t, s.DB())
	want := []string{av, ak, bv, bk}
	slices.Sort(want)
	if !slices.Equal(got, want) || av == bv || ak == bk {
		t.Fatalf("index tables = %v, want owner A's pair %v and owner B's pair %v, all distinct", got, []string{av, ak}, []string{bv, bk})
	}
}

func TestTopicOwner_EnsuringAnExistingOwnerIsANoOp(t *testing.T) {
	s := tpOpen(t)
	first, _, _ := tpEnsure(t, s, tpOwnerA)
	tpDistinct(t, s, tpOwnerA, tpKeyOne, 2)
	valueName, keyName := store.TopicIndexNames(first.OwnerID)
	rows := func() (int64, int64) {
		return tpInt(t, s.DB(), `SELECT COUNT(*) FROM `+valueName), tpInt(t, s.DB(), `SELECT COUNT(*) FROM `+keyName)
	}
	valuesBefore, keysBefore := rows()
	tablesBefore := tpIndexTables(t, s.DB())
	if valuesBefore == 0 || keysBefore == 0 {
		t.Fatalf("seed left value index rows %d, key index rows %d", valuesBefore, keysBefore)
	}

	again, created, stats := tpEnsure(t, s, tpOwnerA)
	if created || again.OwnerID != first.OwnerID {
		t.Errorf("ensuring an existing owner: created %v, number %d, want %d", created, again.OwnerID, first.OwnerID)
	}
	if len(stats.Statements) != 0 {
		t.Errorf("ensuring an existing owner ran %d statements, want none", len(stats.Statements))
	}
	if got := tpIndexTables(t, s.DB()); !slices.Equal(got, tablesBefore) {
		t.Errorf("index tables changed: %v, was %v", got, tablesBefore)
	}
	if v, k := rows(); v != valuesBefore || k != keysBefore {
		t.Errorf("index rows (%d, %d), were (%d, %d)", v, k, valuesBefore, keysBefore)
	}
}

func TestTopicOwner_RolledBackCreationLeavesNothing(t *testing.T) {
	s := tpOpen(t)
	var rolledBack int64
	stats, err := s.RunTopicTx(context.Background(), store.TopicTxSeeding, func(x *store.TopicTx) error {
		rec, created, err := x.GetOrCreateOwner(context.Background(), tpOwnerA)
		if err != nil || !created {
			t.Fatalf("creation inside the transaction: created %v, err %v", created, err)
		}
		rolledBack = rec.OwnerID
		return tpErrRollback
	})
	if !errors.Is(err, tpErrRollback) || stats.Committed {
		t.Fatalf("rolled-back transaction: err %v, committed %v", err, stats.Committed)
	}
	if len(stats.Statements) == 0 {
		t.Error("a rolled-back transaction's record lost its statements")
	}
	if _, found, err := s.LookupTopicOwner(context.Background(), tpOwnerA); err != nil || found {
		t.Errorf("owner record survived the rollback: found %v, err %v", found, err)
	}
	if got := tpIndexTables(t, s.DB()); len(got) != 0 {
		t.Errorf("owner indexes survived the rollback: %v", got)
	}
	rec, created, _ := tpEnsure(t, s, tpOwnerA)
	if !created {
		t.Fatal("a creation after the rollback did not create the owner")
	}
	valueName, keyName := store.TopicIndexNames(rec.OwnerID)
	if got, want := tpIndexTables(t, s.DB()), []string{keyName, valueName}; !slices.Equal(got, want) {
		t.Errorf("indexes after the later creation (rolled back number %d) = %v, want %v", rolledBack, got, want)
	}
}

func TestTopicOwner_TwoHandlesCreateOneRecordAndPair(t *testing.T) {
	dir := t.TempDir()
	var handles []*store.Store
	for range 2 {
		s, _ := tpOpenIn(t, dir)
		handles = append(handles, s)
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	created := 0
	ids := map[int64]bool{}
	for _, s := range handles {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var rec store.TopicOwnerRecord
			var c bool
			_, err := s.RunTopicTx(context.Background(), store.TopicTxSeeding, func(x *store.TopicTx) error {
				var err error
				rec, c, err = x.GetOrCreateOwner(context.Background(), tpOwnerA)
				return err
			})
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				t.Errorf("get or create owner: %v", err)
			}
			ids[rec.OwnerID] = true
			if c {
				created++
			}
		}()
	}
	wg.Wait()
	if created != 1 || len(ids) != 1 {
		t.Errorf("two handles: %d creations over owner numbers %v, want one creation of one record", created, ids)
	}
	db := handles[0].DB()
	if n := tpInt(t, db, `SELECT COUNT(*) FROM topic_owners`); n != 1 {
		t.Errorf("%d owner records, want 1", n)
	}
	if got := tpIndexTables(t, db); len(got) != 2 {
		t.Errorf("index tables = %v, want one pair", got)
	}
}

func TestTopicOwner_LookupAnswersOnlyForItsOwner(t *testing.T) {
	s := tpOpen(t)
	a, _, _ := tpEnsure(t, s, tpOwnerA)
	b, _, _ := tpEnsure(t, s, tpOwnerB)
	for _, tc := range []struct {
		name  string
		owner string
		want  int64 // 0: no record
	}{
		{"owner A", tpOwnerA, a.OwnerID},
		{"owner B", tpOwnerB, b.OwnerID},
		{"owner A in another case", strings.ToLower(tpOwnerA), 0},
		{"owner A with a suffix", tpOwnerA + tpOwnerB, 0},
		{"empty identity", "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec, found, err := s.LookupTopicOwner(context.Background(), tc.owner)
			if err != nil || found != (tc.want != 0) || rec.OwnerID != tc.want {
				t.Errorf("lookup: number %d, found %v, err %v, want number %d", rec.OwnerID, found, err, tc.want)
			}
		})
	}
}

func TestTopicOwner_ValueIndexAppliesRemoveDiacritics(t *testing.T) {
	s := tpOpen(t)
	tpEnsure(t, s, tpOwnerB)
	res := tpSeed(t, s, tpOwnerA, tpKeyOne, []store.TopicSeedValue{{Bytes: []byte(testkit.TopicStoreValueDiacritic)}})
	aValue, _ := store.TopicIndexNames(tpOwnerID(t, s, tpOwnerA))
	bValue, _ := store.TopicIndexNames(tpOwnerID(t, s, tpOwnerB))
	match := func(index string) []string {
		return tpStrings(t, s.DB(), `SELECT CAST(rowid AS TEXT) FROM `+index+` WHERE `+index+` MATCH ?`,
			testkit.TopicStoreValueDiacriticQuery)
	}
	if got, want := match(aValue), []string{strconv.FormatInt(res.ValueNumbers[0], 10)}; !slices.Equal(got, want) {
		t.Errorf("owner A's value index matched %v for the unaccented query, want value %v", got, want)
	}
	if got := match(bValue); len(got) != 0 {
		t.Errorf("owner B's value index matched %v for owner A's value", got)
	}
}

// ---------------------------------------------------------------------
// The value hash and derived keys
// ---------------------------------------------------------------------

func TestTopicValueHash_Goldens(t *testing.T) {
	seen := map[int64]string{}
	for _, g := range testkit.TopicStoreHashGoldens {
		if got := store.TopicValueHash(g.Value); got != g.Hash {
			t.Errorf("hash of golden %q = %d, want %d", g.Name, got, g.Hash)
		}
		if other, dup := seen[g.Hash]; dup {
			t.Errorf("goldens %q and %q share a hash", g.Name, other)
		}
		seen[g.Hash] = g.Name
	}
}

func TestTopicVectorKey_Goldens(t *testing.T) {
	seen := map[string]string{}
	for _, g := range testkit.TopicStoreKeyGoldens {
		key := store.TopicVectorKey(g.ValueNumber, g.Model)
		if key != g.Key {
			t.Errorf("derived key of golden %q = %q, want %q", g.Name, key, g.Key)
		}
		if again := store.TopicVectorKey(g.ValueNumber, g.Model); again != key {
			t.Errorf("golden %q: key is not deterministic: %q then %q", g.Name, key, again)
		}
		if other, dup := seen[key]; dup {
			t.Errorf("goldens %q and %q derive one key %q", g.Name, other, key)
		}
		seen[key] = g.Name
		n, model, err := store.ParseTopicVectorKey(key)
		if err != nil || n != g.ValueNumber || model != g.Model {
			t.Errorf("golden %q: parse(%q) = (%d, %q, %v), want (%d, %q)", g.Name, key, n, model, err, g.ValueNumber, g.Model)
		}
	}
}

func TestTopicVectorKey_ParseRefusesMalformedKeys(t *testing.T) {
	g := testkit.TopicStoreKeyGoldens[0]
	for name, key := range map[string]string{
		"empty":                "",
		"no separator":         strconv.FormatInt(g.ValueNumber, 10),
		"no number":            ":" + g.Model,
		"no model":             strconv.FormatInt(g.ValueNumber, 10) + ":",
		"number not decimal":   "x:" + g.Model,
		"number with a sign":   "+" + strconv.FormatInt(g.ValueNumber, 10) + ":" + g.Model,
		"number with a zero":   "0" + strconv.FormatInt(g.ValueNumber, 10) + ":" + g.Model,
		"number of no value":   "0:" + g.Model,
		"number with a suffix": strconv.FormatInt(g.ValueNumber, 10) + "x:" + g.Model,
	} {
		if _, _, err := store.ParseTopicVectorKey(key); err == nil {
			t.Errorf("%s: parse(%q) succeeded", name, key)
		}
	}
}

// ---------------------------------------------------------------------
// By-bytes lookups
// ---------------------------------------------------------------------

// tpLookup runs one lookup call in its own transaction.
func tpLookup(t *testing.T, s *store.Store, ownerID int64, topicIDs []int64, values [][]byte) ([][]store.TopicValueMatch, store.TopicTxStats, error) {
	t.Helper()
	var res [][]store.TopicValueMatch
	stats, err := s.RunTopicTx(context.Background(), store.TopicTxWorker, func(x *store.TopicTx) error {
		var err error
		res, err = x.LookupByBytes(context.Background(), ownerID, topicIDs, values)
		return err
	})
	return res, stats, err
}

func tpMatchNumbers(ms []store.TopicValueMatch) []int64 {
	out := make([]int64, len(ms))
	for i, m := range ms {
		out[i] = m.ValueNumber
	}
	return out
}

func TestTopicLookup_ByBytes(t *testing.T) {
	s, _, _ := tpOpenTimed(t) // batch kinds: spacing runs on a fake clock
	alpha, beta, third := testkit.TopicStoreHashGoldens[2], testkit.TopicStoreHashGoldens[3], testkit.TopicStoreHashGoldens[1]
	// Owner A, Topic one: alpha, and beta stored under alpha's hash.
	// Owner A, Topic two: alpha again. Owner B, Topic one: alpha again.
	one := tpSeed(t, s, tpOwnerA, tpKeyOne, []store.TopicSeedValue{
		{Bytes: alpha.Value}, {Bytes: beta.Value, Hash: &alpha.Hash}})
	two := tpSeed(t, s, tpOwnerA, tpKeyTwo, []store.TopicSeedValue{{Bytes: alpha.Value}})
	other := tpSeed(t, s, tpOwnerB, tpKeyOne, []store.TopicSeedValue{{Bytes: alpha.Value}})
	aID, bID := tpOwnerID(t, s, tpOwnerA), tpOwnerID(t, s, tpOwnerB)
	aOne, aTwo, bOne := tpTopicID(t, s, tpOwnerA, tpKeyOne), tpTopicID(t, s, tpOwnerA, tpKeyTwo), tpTopicID(t, s, tpOwnerB, tpKeyOne)

	for _, tc := range []struct {
		name   string
		owner  int64
		topics []int64
		value  []byte
		want   []int64 // value numbers, in Topic order
	}{
		{"a stored value is found by its bytes", aID, []int64{aOne}, alpha.Value, one.ValueNumbers[:1]},
		{"absent bytes find nothing", aID, []int64{aOne}, third.Value, nil},
		{"two values with one hash: only the byte-equal one is returned", aID, []int64{aOne}, alpha.Value, one.ValueNumbers[:1]},
		{"a value stored under another value's hash is not found by its own bytes", aID, []int64{aOne}, beta.Value, nil},
		{"the same bytes under another Topic are not returned", aID, []int64{aTwo}, alpha.Value, two.ValueNumbers},
		{"a list of Topics returns each Topic's row", aID, []int64{aOne, aTwo}, alpha.Value, append(slices.Clone(one.ValueNumbers[:1]), two.ValueNumbers...)},
		{"another owner's Topic is not read", aID, []int64{bOne}, alpha.Value, nil},
		{"another owner's rows are never returned", bID, []int64{aOne, aTwo}, alpha.Value, nil},
		{"the owner's own Topic of the same key", bID, []int64{bOne}, alpha.Value, other.ValueNumbers},
		{"empty bytes find nothing", aID, []int64{aOne}, []byte{}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res, stats, err := tpLookup(t, s, tc.owner, tc.topics, [][]byte{tc.value})
			if err != nil {
				t.Fatalf("lookup: %v", err)
			}
			if got := tpMatchNumbers(res[0]); !slices.Equal(got, tc.want) && !(len(got) == 0 && len(tc.want) == 0) {
				t.Errorf("matches %v, want %v", got, tc.want)
			}
			if len(tc.value) == 0 && stats.ValueRowsRead != 0 {
				t.Errorf("empty bytes read %d entries", stats.ValueRowsRead)
			}
		})
	}

	t.Run("results are parallel to the inputs and equal inputs share one read", func(t *testing.T) {
		res, stats, err := tpLookup(t, s, aID, []int64{aOne}, [][]byte{alpha.Value, beta.Value, alpha.Value})
		if err != nil {
			t.Fatalf("lookup: %v", err)
		}
		if len(res) != 3 || len(res[0]) != 1 || len(res[1]) != 0 || len(res[2]) != 1 || res[0][0] != res[2][0] {
			t.Fatalf("results = %v, want matches only for inputs 0 and 2, equal", res)
		}
		// Alpha's hash holds two entries (alpha, and beta stored under it);
		// beta's own hash holds none. Three inputs, two entries read.
		if stats.ValueRowsRead != int64(len(one.ValueNumbers)) {
			t.Errorf("read %d entries, want %d (one read for the equal inputs)", stats.ValueRowsRead, len(one.ValueNumbers))
		}
	})

	t.Run("a match carries the row facts and its Topic", func(t *testing.T) {
		res, _, err := tpLookup(t, s, aID, []int64{aOne}, [][]byte{alpha.Value})
		if err != nil {
			t.Fatalf("lookup: %v", err)
		}
		m := res[0][0]
		if m.TopicID != aOne || m.Position != 0 || m.StagedBy.Valid || m.Removed || m.Collapsed {
			t.Errorf("match = %+v, want Topic %d at position 0, live", m, aOne)
		}
	})
}

func TestTopicLookup_ReadBound(t *testing.T) {
	s, rec, _ := tpOpenTimed(t) // batch kinds: spacing runs on a fake clock
	alpha, beta := testkit.TopicStoreHashGoldens[2], testkit.TopicStoreHashGoldens[3]
	half := store.TopicValueReadBound / 2
	// Two hash buckets of half the bound each: the lookup value itself
	// (stored under its own hash) and distinct fillers stored under that
	// hash, so every entry read must be compared but none matches.
	bucket := func(g testkit.TopicStoreHashGolden, count int) []store.TopicSeedValue {
		vals := []store.TopicSeedValue{{Bytes: g.Value}}
		for _, v := range testkit.TopicStoreValues(count-1, testkit.TopicStoreValueMinSize) {
			vals = append(vals, store.TopicSeedValue{Bytes: append(g.Value[:len(g.Value):len(g.Value)], v...), Hash: &g.Hash})
		}
		return vals
	}
	// Fillers of the beta bucket must differ from the alpha bucket's.
	seedBucket := func(g testkit.TopicStoreHashGolden, count int) {
		tpSeed(t, s, tpOwnerA, tpKeyOne, bucket(g, count))
	}
	seedBucket(alpha, half)
	seedBucket(beta, half)
	id, topic := tpOwnerID(t, s, tpOwnerA), tpTopicID(t, s, tpOwnerA, tpKeyOne)
	both := [][]byte{alpha.Value, beta.Value}

	tx := func(calls ...[][]byte) (store.TopicTxStats, []error) {
		var errs []error
		stats, _ := s.RunTopicTx(context.Background(), store.TopicTxWorker, func(x *store.TopicTx) error {
			for _, vals := range calls {
				_, err := x.LookupByBytes(context.Background(), id, []int64{topic}, vals)
				errs = append(errs, err)
				if err != nil {
					return err
				}
			}
			return nil
		})
		return stats, errs
	}

	t.Run("exactly the bound passes, in one call", func(t *testing.T) {
		stats, errs := tx(both)
		if errs[0] != nil || stats.ValueRowsRead != store.TopicValueReadBound {
			t.Errorf("err %v, read %d entries, want none and %d", errs[0], stats.ValueRowsRead, store.TopicValueReadBound)
		}
	})
	t.Run("the bound counts across the lookups of one transaction", func(t *testing.T) {
		stats, errs := tx(both[:1], both[1:])
		if errs[0] != nil || errs[1] != nil || stats.ValueRowsRead != store.TopicValueReadBound {
			t.Errorf("errs %v, read %d entries, want none and %d", errs, stats.ValueRowsRead, store.TopicValueReadBound)
		}
	})
	t.Run("a transaction's counter starts at zero", func(t *testing.T) {
		if _, errs := tx(both[:1]); errs[0] != nil {
			t.Errorf("a fresh transaction's first lookup: %v", errs[0])
		}
	})

	// One more entry under beta's hash: the bound plus one in all.
	extra := testkit.TopicStoreValues(half+1, testkit.TopicStoreValueMinSize)[half]
	tpSeed(t, s, tpOwnerA, tpKeyOne, []store.TopicSeedValue{{Bytes: append(beta.Value[:len(beta.Value):len(beta.Value)], extra...), Hash: &beta.Hash}})
	for name, calls := range map[string][][][]byte{
		"one more than the bound fails in one call":                  {both},
		"one more than the bound fails across two lookups":           {both[:1], both[1:]},
		"one more than the bound fails across two equal-input calls": {both[:1], both[1:], both[:1]},
	} {
		t.Run(name, func(t *testing.T) {
			stats, errs := tx(calls...)
			if got := errs[len(errs)-1]; !errors.Is(got, store.ErrTopicReadBound) {
				t.Fatalf("last lookup err = %v, want ErrTopicReadBound", got)
			}
			if stats.Committed {
				t.Error("a transaction that passed the read bound committed")
			}
			if stats.ValueRowsRead != store.TopicValueReadBound {
				t.Errorf("read %d entries before refusing, want exactly the bound %d (no reading past it)",
					stats.ValueRowsRead, store.TopicValueReadBound)
			}
			// The rollback is recorded: a batch that wrote nothing and ended no spacing.
			if stats.Kind != store.TopicTxWorker || !stats.Batch || stats.EarlyAttempt || len(stats.Statements) != 0 || !stats.SpacingEnd.IsZero() {
				t.Errorf("record of the read-bound rollback: %+v", stats)
			}
			tpPublished(t, rec, stats)
		})
	}
	t.Run("a bucket within the bound still passes on its own", func(t *testing.T) {
		if stats, errs := tx(both[:1]); errs[0] != nil || stats.ValueRowsRead != int64(half) {
			t.Errorf("err %v, read %d, want none and %d", errs[0], stats.ValueRowsRead, half)
		}
	})
}

// ---------------------------------------------------------------------
// Vector point deletes and the budget backstop
// ---------------------------------------------------------------------

func tpDelete(t *testing.T, s *store.Store, keys []string) (int64, store.TopicTxStats, error) {
	t.Helper()
	var n int64
	stats, err := s.RunTopicTx(context.Background(), store.TopicTxVectorPass, func(x *store.TopicTx) error {
		var err error
		n, err = x.DeleteVectors(context.Background(), keys)
		return err
	})
	return n, stats, err
}

func tpKeys(nums []int64, model string) []string {
	out := make([]string, len(nums))
	for i, n := range nums {
		out[i] = store.TopicVectorKey(n, model)
	}
	return out
}

func TestTopicVectors_PointDeletes(t *testing.T) {
	ctx := context.Background()
	s, _, _ := tpOpenTimed(t) // batch kinds: spacing runs on a fake clock
	alpha, beta := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta
	a := tpDistinct(t, s, tpOwnerA, tpKeyOne, 3)
	b := tpDistinct(t, s, tpOwnerB, tpKeyOne, 2)
	for _, in := range []store.TopicVectorSeed{
		tpVectorSeed(tpOwnerA, alpha, a.ValueNumbers, tpVectorOf),
		tpVectorSeed(tpOwnerA, beta, a.ValueNumbers[:1], tpVectorOf),
		tpVectorSeed(tpOwnerB, alpha, b.ValueNumbers, tpVectorOf),
	} {
		if _, err := s.TestOnlySeedUnrecordedTopicVectors(ctx, in); err != nil {
			t.Fatalf("seed vectors: %v", err)
		}
	}
	total := tpVectorCount(t, s.DB())

	// Delete the first two of A's alpha vectors and one key that never existed.
	absent := store.TopicVectorKey(a.ValueNumbers[len(a.ValueNumbers)-1]+b.ValueNumbers[len(b.ValueNumbers)-1], alpha)
	keys := append(tpKeys(a.ValueNumbers[:2], alpha), absent)
	n, stats, err := tpDelete(t, s, keys)
	if err != nil || n != 2 || stats.VectorsRemoved != 2 {
		t.Fatalf("delete: removed %d (record %d), err %v, want 2 (the absent key is not counted)", n, stats.VectorsRemoved, err)
	}
	// The batch's only other statement is its spacing record.
	if got := stats.BookkeepingRows(store.TopicBookBatchSpacing); got != 1 {
		t.Errorf("batch wrote %d spacing rows, want 1", got)
	}
	deletes := 0
	for _, st := range stats.Statements {
		if st.Table == store.TopicTableBookkeeping {
			continue
		}
		deletes++
		if st.Table != store.TopicTableVectors || st.Kind != store.TopicStmtDelete || st.Form != store.TopicVectorPointDelete {
			t.Errorf("recorded statement %+v, want a vector point delete", st)
		}
	}
	if deletes != len(keys) {
		t.Errorf("%d statements for %d keys: want one point delete per key", deletes, len(keys))
	}
	if got := tpVectorCount(t, s.DB()); got != total-2 {
		t.Errorf("%d vectors remain, want %d", got, total-2)
	}
	for _, k := range keys[:2] {
		if _, ok := tpVector(t, s.DB(), k); ok {
			t.Errorf("vector %q survived its delete", k)
		}
	}
	for name, k := range map[string]string{
		"the same value's vector of another model": store.TopicVectorKey(a.ValueNumbers[0], beta),
		"another value's vector":                   store.TopicVectorKey(a.ValueNumbers[2], alpha),
		"another owner's vector":                   store.TopicVectorKey(b.ValueNumbers[0], alpha),
	} {
		if _, ok := tpVector(t, s.DB(), k); !ok {
			t.Errorf("%s was removed by deleting other keys", name)
		}
	}
}

func TestTopicVectors_CapRefusesAndChangesNothing(t *testing.T) {
	ctx := context.Background()
	s, rec, _ := tpOpenTimed(t) // batch kinds: spacing runs on a fake clock
	model := testkit.UpgradeFakeModelIDAlpha
	vals := tpDistinct(t, s, tpOwnerA, tpKeyOne, store.TopicVectorCap+1)
	if _, err := s.TestOnlySeedUnrecordedTopicVectors(ctx, tpVectorSeed(tpOwnerA, model, vals.ValueNumbers, tpVectorOf)); err != nil {
		t.Fatalf("seed vectors: %v", err)
	}
	keys := tpKeys(vals.ValueNumbers, model)

	n, stats, err := tpDelete(t, s, keys)
	if !errors.Is(err, store.ErrTopicVectorCap) || stats.Committed {
		t.Fatalf("a delete of cap+1 vectors: err %v, committed %v, removed %d, want ErrTopicVectorCap and a rollback", err, stats.Committed, n)
	}
	if got := tpVectorCount(t, s.DB()); got != int64(len(keys)) {
		t.Errorf("%d vectors remain after the refused delete, want all %d", got, len(keys))
	}
	// The refusal is recorded as it happened: one removal past the cap, every
	// statement a point delete, rolled back with no spacing end written (the
	// rollback is not a violation to the hook).
	if stats.VectorsRemoved != store.TopicVectorCap+1 || stats.Rows(store.TopicTableVectors) != store.TopicVectorCap+1 ||
		stats.StatementCount(store.TopicTableVectors) != store.TopicVectorCap+1 || stats.EarlyAttempt || !stats.SpacingEnd.IsZero() {
		t.Errorf("record of the cap refusal: %d removed, %d vector rows, %d vector statements, early %v, spacing end %v",
			stats.VectorsRemoved, stats.Rows(store.TopicTableVectors), stats.StatementCount(store.TopicTableVectors), stats.EarlyAttempt, stats.SpacingEnd)
	}
	tpPublished(t, rec, stats)
	if got := tpSpacingMS(t, s.DB()); got != -1 {
		t.Errorf("the refused batch wrote spacing end %d", got)
	}

	// Exactly the cap passes, and absent keys beside it are not counted.
	absent := tpKeys([]int64{vals.ValueNumbers[len(keys)-1] + 1}, model)
	n, stats, err = tpDelete(t, s, append(slices.Clone(keys[:store.TopicVectorCap]), absent...))
	if err != nil || n != store.TopicVectorCap || stats.VectorsRemoved != store.TopicVectorCap || !stats.Committed {
		t.Errorf("a delete of exactly the cap: removed %d, err %v, committed %v", n, err, stats.Committed)
	}
	if got := tpVectorCount(t, s.DB()); got != 1 {
		t.Errorf("%d vectors remain, want the one never deleted", got)
	}
}

func TestTopicTx_RowBudgetBackstop(t *testing.T) {
	ctx := context.Background()
	model := testkit.UpgradeFakeModelIDAlpha
	insert := func(s *store.Store, rows int) (store.TopicTxStats, error) {
		return s.RunTopicTx(ctx, store.TopicTxSeeding, func(x *store.TopicTx) error {
			for i := range rows {
				if err := x.InsertVector(ctx, tpOwnerA, model, int64(i+1), testkit.TopicStoreVector(i)); err != nil {
					return err
				}
			}
			return nil
		})
	}
	t.Run("exactly the budget commits", func(t *testing.T) {
		s := tpOpen(t)
		stats, err := insert(s, store.TopicRowBudget)
		if err != nil || !stats.Committed || stats.BudgetRows() != store.TopicRowBudget || stats.Rows(store.TopicTableVectors) != store.TopicRowBudget {
			t.Errorf("err %v, committed %v, %d budgeted rows", err, stats.Committed, stats.BudgetRows())
		}
	})
	t.Run("a full budget plus a key-index row commits", func(t *testing.T) {
		s := tpOpen(t)
		stats, err := s.RunTopicTx(ctx, store.TopicTxSeeding, func(x *store.TopicTx) error {
			for i := range store.TopicRowBudget {
				if err := x.InsertVector(ctx, tpOwnerA, model, int64(i+1), testkit.TopicStoreVector(i)); err != nil {
					return err
				}
			}
			owner, _, err := x.GetOrCreateOwner(ctx, tpOwnerA)
			if err != nil {
				return err
			}
			return x.InsertKeyDocument(ctx, owner.OwnerID, 1, "alpha")
		})
		if errors.Is(err, store.ErrTopicRowBudget) || err != nil || !stats.Committed {
			t.Fatalf("err %v, committed %v, want a commit with no ErrTopicRowBudget", err, stats.Committed)
		}
		if stats.BudgetRows() != store.TopicRowBudget || stats.Rows(store.TopicTableKeyIndex) != 1 {
			t.Errorf("%d budgeted rows, %d key-index rows, want the budget and one", stats.BudgetRows(), stats.Rows(store.TopicTableKeyIndex))
		}
	})
	t.Run("a statement past the budget fails and rolls back", func(t *testing.T) {
		s := tpOpen(t)
		stats, err := insert(s, store.TopicRowBudget+1)
		if !errors.Is(err, store.ErrTopicRowBudget) || stats.Committed {
			t.Fatalf("err %v, committed %v, want ErrTopicRowBudget and a rollback", err, stats.Committed)
		}
		if got := tpVectorCount(t, s.DB()); got != 0 {
			t.Errorf("%d vectors survived the rolled-back transaction", got)
		}
		if stats.Kind != store.TopicTxSeeding || stats.Began.IsZero() || stats.Ended.IsZero() || stats.LockHold <= 0 {
			t.Errorf("the rolled-back record is incomplete: %+v", stats)
		}
	})
	// No shim runs a message statement, so a Cutover Purge record is
	// fabricated here and read through BudgetRows, which sums the classes the
	// backstop counts.
	t.Run("a purge record's message rows and trigger changes count; the key index and bookkeeping do not", func(t *testing.T) {
		uncounted := []store.TopicStmt{
			{Table: store.TopicTableKeyIndex, Kind: store.TopicStmtDelete, Rows: 1},
			{Table: store.TopicTableBookkeeping, Bookkeeping: store.TopicBookConnectorPurge, Kind: store.TopicStmtDelete, Rows: 1},
			{Table: store.TopicTableBookkeeping, Bookkeeping: store.TopicBookConnectorPurgeConversation, Kind: store.TopicStmtDelete, Rows: 1},
		}
		for _, table := range append([]store.TopicTable{store.TopicTableVectors}, tpMessageTables...) {
			rec := store.TopicTxStats{Kind: store.TopicTxConnectorPurge,
				Statements: append([]store.TopicStmt{{Table: table, Kind: store.TopicStmtDelete, Rows: 1}}, uncounted...)}
			if got := rec.BudgetRows(); got != 1 {
				t.Errorf("%s: %d budgeted rows, want its one row alone", table, got)
			}
		}
		// The count trigger's changes count as rows, but no statement ran for them.
		rec := store.TopicTxStats{Kind: store.TopicTxConnectorPurge, Statements: []store.TopicStmt{
			{Table: store.TopicTableItems, Kind: store.TopicStmtDelete, Rows: 2},
			{Table: store.TopicTableItemCounts, Kind: store.TopicStmtUpdate, Rows: 2, Triggered: true},
		}}
		if rec.BudgetRows() != 4 || rec.Rows(store.TopicTableItemCounts) != 2 ||
			rec.StatementCount(store.TopicTableItemCounts) != 0 || rec.StatementCount(store.TopicTableItems) != 1 {
			t.Errorf("%d budgeted rows, %d count rows in %d statements, %d item statements; want 4, 2 in none, and 1",
				rec.BudgetRows(), rec.Rows(store.TopicTableItemCounts), rec.StatementCount(store.TopicTableItemCounts),
				rec.StatementCount(store.TopicTableItems))
		}
	})
}

func TestTopicVectors_InsertRefusesWrongDimension(t *testing.T) {
	ctx := context.Background()
	s := tpOpen(t)
	_, err := s.RunTopicTx(ctx, store.TopicTxSeeding, func(x *store.TopicTx) error {
		return x.InsertVector(ctx, tpOwnerA, testkit.UpgradeFakeModelIDAlpha, 1, testkit.TopicStoreVector(0)[1:])
	})
	if err == nil {
		t.Error("a vector of the wrong dimension was inserted")
	}
	if got := tpVectorCount(t, s.DB()); got != 0 {
		t.Errorf("%d vectors after a refused insert", got)
	}
}

// ---------------------------------------------------------------------
// The seeding entry point
// ---------------------------------------------------------------------

type tpValueRow struct {
	Number, Position, Length, Hash int64
	Bytes                          []byte
}

func tpValueRows(t *testing.T, db *sql.DB, topicID int64) []tpValueRow {
	t.Helper()
	rows, err := db.Query(`SELECT value_number, position, byte_length, hash, bytes FROM topic_values
		WHERE topic_id = ? ORDER BY position`, topicID)
	if err != nil {
		t.Fatalf("read value rows: %v", err)
	}
	defer rows.Close()
	var out []tpValueRow
	for rows.Next() {
		var r tpValueRow
		if err := rows.Scan(&r.Number, &r.Position, &r.Length, &r.Hash, &r.Bytes); err != nil {
			t.Fatalf("scan value row: %v", err)
		}
		out = append(out, r)
	}
	return out
}

// tpCheckCounters recomputes one owner's usage and its Topics' counts
// from the live rows and compares them with what the records hold.
func tpCheckCounters(t *testing.T, s *store.Store, owner string) {
	t.Helper()
	db, id := s.DB(), tpOwnerID(t, s, owner)
	var topics, values, bytesUsed int64
	if err := db.QueryRow(`SELECT topics_used, values_used, bytes_used FROM topic_owners WHERE owner_id = ?`, id).
		Scan(&topics, &values, &bytesUsed); err != nil {
		t.Fatalf("read owner usage: %v", err)
	}
	wantTopics := tpInt(t, db, `SELECT COUNT(*) FROM topics WHERE owner_id = ? AND state = 'live'`, id)
	wantValues := tpInt(t, db, `SELECT COUNT(*) FROM topic_values WHERE owner_id = ? AND removed = 0`, id)
	wantBytes := tpInt(t, db, `SELECT COALESCE(SUM(byte_length), 0) FROM topic_values WHERE owner_id = ? AND removed = 0`, id) +
		tpInt(t, db, `SELECT COALESCE(SUM(k.key_bytes), 0) FROM topic_keys k JOIN topics t ON t.topic_id = k.topic_id
			WHERE t.owner_id = ? AND t.state = 'live'`, id)
	if topics != wantTopics || values != wantValues || bytesUsed != wantBytes {
		t.Errorf("owner usage (topics, values, bytes) = (%d, %d, %d), recomputed (%d, %d, %d)",
			topics, values, bytesUsed, wantTopics, wantValues, wantBytes)
	}
	rows, err := db.Query(`SELECT t.topic_id, t.live_values, t.live_bytes, t.position_counter,
			(SELECT COUNT(*) FROM topic_values v WHERE v.topic_id = t.topic_id),
			(SELECT COALESCE(SUM(v.byte_length), 0) FROM topic_values v WHERE v.topic_id = t.topic_id)
		FROM topics t WHERE t.owner_id = ?`, id)
	if err != nil {
		t.Fatalf("read topics: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var topic, liveValues, liveBytes, counter, n, sum int64
		if err := rows.Scan(&topic, &liveValues, &liveBytes, &counter, &n, &sum); err != nil {
			t.Fatalf("scan topic: %v", err)
		}
		if liveValues != n || liveBytes != sum || counter != n {
			t.Errorf("topic %d counts (values, bytes, positions) = (%d, %d, %d), recomputed (%d, %d, %d)",
				topic, liveValues, liveBytes, counter, n, sum, n)
		}
	}
}

func TestTopicSeed_Values(t *testing.T) {
	s := tpOpen(t)
	goldens := testkit.TopicStoreHashGoldens
	chosen := goldens[0].Hash
	vals := []store.TopicSeedValue{
		{Bytes: goldens[1].Value},
		{Bytes: goldens[2].Value, Hash: &chosen},
		{Bytes: []byte(testkit.TopicStoreValueDiacritic)},
	}
	res, err := s.TestOnlySeedTopicValues(context.Background(), store.TopicSeed{
		Owner: tpOwnerA, Keys: []store.TopicSeedKey{tpKeyOne, tpKeyTwo, tpKeys3}, Values: vals})
	if err != nil {
		t.Fatalf("seed: %v", err)
	}
	tpWithinLimits(t, res.Transactions)
	db, id := s.DB(), tpOwnerID(t, s, tpOwnerA)
	topic := tpTopicID(t, s, tpOwnerA, tpKeyOne)
	valueIndex, keyIndex := store.TopicIndexNames(id)

	rows := tpValueRows(t, db, topic)
	if len(rows) != len(vals) {
		t.Fatalf("%d value rows, want %d", len(rows), len(vals))
	}
	wantHash := []int64{goldens[1].Hash, chosen, goldens[4].Hash}
	for i, r := range rows {
		if r.Number != res.ValueNumbers[i] || r.Position != int64(i) || !bytes.Equal(r.Bytes, vals[i].Bytes) ||
			r.Length != int64(len(vals[i].Bytes)) || r.Hash != wantHash[i] {
			t.Errorf("value %d row = %+v, want number %d, position %d, bytes %q, hash %d",
				i, r, res.ValueNumbers[i], i, vals[i].Bytes, wantHash[i])
		}
		var text string
		if err := db.QueryRow(`SELECT text FROM `+valueIndex+` WHERE rowid = ?`, r.Number).Scan(&text); err != nil || text != string(vals[i].Bytes) {
			t.Errorf("value %d index row text %q (err %v), want %q", i, text, err, vals[i].Bytes)
		}
	}
	if n := tpInt(t, db, `SELECT COUNT(*) FROM `+valueIndex); n != int64(len(vals)) {
		t.Errorf("%d value index rows, want %d", n, len(vals))
	}

	// The created Topic: key rows, key document, first key version.
	var keyRows []string
	for _, k := range []store.TopicSeedKey{tpKeyOne, tpKeyTwo, tpKeys3} {
		keyRows = append(keyRows, k.Written+"|"+k.Folded)
	}
	got := tpStrings(t, db, `SELECT written || '|' || folded FROM topic_keys WHERE topic_id = ? ORDER BY place`, topic)
	if !slices.Equal(got, keyRows) {
		t.Errorf("key rows %v, want %v", got, keyRows)
	}
	var doc string
	if err := db.QueryRow(`SELECT text FROM `+keyIndex+` WHERE rowid = ?`, topic).Scan(&doc); err != nil ||
		doc != strings.Join([]string{tpKeyOne.Written, tpKeyTwo.Written, tpKeys3.Written}, "\n") {
		t.Errorf("key document %q (err %v), want the written keys in order, one per line", doc, err)
	}
	if v, last := tpInt(t, db, `SELECT key_version FROM topics WHERE topic_id = ?`, topic),
		tpInt(t, db, `SELECT last_value FROM topic_key_version_counter`); v != last || v != 1 {
		t.Errorf("first key version %d, counter %d, want the first version handed out", v, last)
	}
	tpCheckCounters(t, s, tpOwnerA)

	// A second seed finds the Topic by its first key and appends.
	more := tpSeed(t, s, tpOwnerA, tpKeyOne, tpSeedValues(testkit.TopicStoreValues(2, testkit.TopicStoreValueMinSize)))
	if n := tpInt(t, db, `SELECT COUNT(*) FROM topics WHERE owner_id = ?`, id); n != 1 {
		t.Errorf("%d Topics after seeding the same key again, want 1", n)
	}
	if rows := tpValueRows(t, db, topic); len(rows) != len(vals)+2 || rows[len(vals)].Position != int64(len(vals)) ||
		rows[len(vals)].Number != more.ValueNumbers[0] {
		t.Errorf("appended rows %+v: want positions continuing from %d", rows[len(vals):], len(vals))
	}
	tpCheckCounters(t, s, tpOwnerA)
}

func TestTopicSeed_OwnerAndTopicScoping(t *testing.T) {
	s := tpOpen(t)
	tpDistinct(t, s, tpOwnerA, tpKeyOne, 3)
	tpDistinct(t, s, tpOwnerB, tpKeyOne, 2)
	if n := tpInt(t, s.DB(), `SELECT COUNT(*) FROM topics`); n != 2 {
		t.Errorf("%d Topics for two owners seeding one key, want one each", n)
	}
	for _, owner := range []string{tpOwnerA, tpOwnerB} {
		tpCheckCounters(t, s, owner)
	}
	if a, b := tpInt(t, s.DB(), `SELECT values_used FROM topic_owners WHERE owner = ?`, tpOwnerA),
		tpInt(t, s.DB(), `SELECT values_used FROM topic_owners WHERE owner = ?`, tpOwnerB); a != 3 || b != 2 {
		t.Errorf("owner usage of values (A, B) = (%d, %d), want each owner's own count", a, b)
	}
}

func TestTopicSeed_LargerThanOneTransaction(t *testing.T) {
	s := tpOpen(t)
	count := store.TopicRowBudget + store.TopicRowBudget/10
	vals := testkit.TopicStoreValues(count, testkit.TopicStoreValueMinSize)
	res := tpSeed(t, s, tpOwnerA, tpKeyOne, tpSeedValues(vals))
	if len(res.Transactions) < 2 {
		t.Errorf("%d transactions for %d values, want the seed split", len(res.Transactions), count)
	}
	tpWithinLimits(t, res.Transactions)
	var rowsWritten int64
	for _, tx := range res.Transactions {
		rowsWritten += tx.Rows(store.TopicTableValues) + tx.Rows(store.TopicTableValueIndex)
	}
	if rowsWritten != int64(2*count) {
		t.Errorf("%d value and index rows written, want %d", rowsWritten, 2*count)
	}
	rows := tpValueRows(t, s.DB(), tpTopicID(t, s, tpOwnerA, tpKeyOne))
	if len(rows) != count {
		t.Fatalf("%d value rows, want each of %d stored exactly once", len(rows), count)
	}
	for i, r := range rows {
		if r.Position != int64(i) || !bytes.Equal(r.Bytes, vals[i]) || r.Number != res.ValueNumbers[i] {
			t.Fatalf("row %d = (number %d, position %d), want (%d, %d) with its own bytes", i, r.Number, r.Position, res.ValueNumbers[i], i)
		}
	}
	valueIndex, _ := store.TopicIndexNames(tpOwnerID(t, s, tpOwnerA))
	if n := tpInt(t, s.DB(), `SELECT COUNT(*) FROM `+valueIndex); n != int64(count) {
		t.Errorf("%d value index rows, want %d", n, count)
	}
	tpCheckCounters(t, s, tpOwnerA)
}

func TestTopicSeed_ByteComparisonBehindAHashMatch(t *testing.T) {
	s := tpOpen(t)
	a, b := testkit.TopicStoreHashGoldens[2], testkit.TopicStoreHashGoldens[3]
	// b is stored under a's hash: a's bucket holds two values, one byte-equal.
	tpSeed(t, s, tpOwnerA, tpKeyOne, []store.TopicSeedValue{{Bytes: b.Value, Hash: &a.Hash}})
	var stored int64
	if err := s.DB().QueryRow(`SELECT hash FROM topic_values`).Scan(&stored); err != nil || stored != a.Hash {
		t.Errorf("stored hash %d (err %v), want the chosen %d, not the function's %d", stored, err, a.Hash, b.Hash)
	}
	res, _, err := tpLookup(t, s, tpOwnerID(t, s, tpOwnerA), []int64{tpTopicID(t, s, tpOwnerA, tpKeyOne)}, [][]byte{a.Value})
	if err != nil || len(res[0]) != 0 {
		t.Errorf("a hash match with different bytes returned %v (err %v)", res, err)
	}
}

type tpValueVector struct {
	Model    sql.NullString
	Version  sql.NullInt64
	Phase    sql.NullInt64
	TopicKey int64
}

func tpValueVectorRecord(t *testing.T, db *sql.DB, number int64) tpValueVector {
	t.Helper()
	var r tpValueVector
	if err := db.QueryRow(`SELECT v.vector_model, v.vector_key_version, v.first_outcome_phase, t.key_version
		FROM topic_values v JOIN topics t ON t.topic_id = v.topic_id WHERE v.value_number = ?`, number).
		Scan(&r.Model, &r.Version, &r.Phase, &r.TopicKey); err != nil {
		t.Fatalf("read vector record of value %d: %v", number, err)
	}
	return r
}

func tpPartition(t *testing.T, db *sql.DB, key string) (owner, model string) {
	t.Helper()
	if err := db.QueryRow(`SELECT owner, model_id FROM topic_vectors WHERE vector_key = ?`, key).Scan(&owner, &model); err != nil {
		t.Fatalf("read partition of %q: %v", key, err)
	}
	return owner, model
}

func TestTopicSeed_VectorRecorded(t *testing.T) {
	ctx := context.Background()
	s := tpOpen(t)
	alpha, beta := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta
	vals := tpDistinct(t, s, tpOwnerA, tpKeyOne, 2)
	if _, err := s.DB().Exec(`UPDATE topic_embedding_state SET phase_number = ?`, testkit.TopicStoreStatePhase); err != nil {
		t.Fatalf("set phase number: %v", err)
	}

	// Default phase: the embedding state's current phase number.
	txs, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerA, alpha, vals.ValueNumbers[:1], tpVectorOf))
	if err != nil {
		t.Fatalf("seed recorded vector: %v", err)
	}
	tpWithinLimits(t, txs)
	n := vals.ValueNumbers[0]
	key := store.TopicVectorKey(n, alpha)
	if blob, ok := tpVector(t, s.DB(), key); !ok || !bytes.Equal(blob, tpBlob(t, tpVectorOf(n))) {
		t.Errorf("vector under %q: present %v, bytes differ from the seeded vector", key, ok)
	}
	if owner, model := tpPartition(t, s.DB(), key); owner != tpOwnerA || model != alpha {
		t.Errorf("vector partition (%q, %q), want the owner and model seeded", owner, model)
	}
	rec := tpValueVectorRecord(t, s.DB(), n)
	if rec.Model.String != alpha || rec.Version.Int64 != rec.TopicKey || rec.Phase.Int64 != testkit.TopicStoreStatePhase || !rec.Phase.Valid {
		t.Errorf("value row record %+v, want model %q, the Topic's key version %d, phase %d", rec, alpha, rec.TopicKey, testkit.TopicStoreStatePhase)
	}
	if tx := txs[0]; tx.Rows(store.TopicTableVectors) != 1 || tx.Rows(store.TopicTableValues) != 1 {
		t.Errorf("record of the seed: %d vector rows, %d value rows, want 1 and 1", tx.Rows(store.TopicTableVectors), tx.Rows(store.TopicTableValues))
	}
	if tx := txs[0]; tx.ValueRowsRead != 1 {
		t.Errorf("recorded seed of 1 value read %d value rows, want 1 (one charge per value)", tx.ValueRowsRead)
	}

	// A named phase for a value with none; a value that has one keeps it.
	phase := int64(testkit.TopicStoreFirstOutcomePhase)
	in := tpVectorSeed(tpOwnerA, alpha, vals.ValueNumbers[1:], tpVectorOf)
	in.FirstOutcomePhase = &phase
	if _, err := s.TestOnlySeedTopicVectors(ctx, in); err != nil {
		t.Fatalf("seed recorded vector with a phase: %v", err)
	}
	if got := tpValueVectorRecord(t, s.DB(), vals.ValueNumbers[1]).Phase.Int64; got != phase {
		t.Errorf("named first-outcome phase %d, want %d", got, phase)
	}
	other := int64(testkit.TopicStoreOtherOutcomePhase)
	in = tpVectorSeed(tpOwnerA, beta, vals.ValueNumbers[1:], tpVectorOf)
	in.FirstOutcomePhase = &other
	if _, err := s.TestOnlySeedTopicVectors(ctx, in); err != nil {
		t.Fatalf("seed second model: %v", err)
	}
	if rec := tpValueVectorRecord(t, s.DB(), vals.ValueNumbers[1]); rec.Model.String != beta || rec.Phase.Int64 != phase {
		t.Errorf("after a second model: record %+v, want model %q with the first phase %d kept", rec, beta, phase)
	}
	if got := tpVectorCount(t, s.DB()); got != 3 {
		t.Errorf("%d vectors, want one per (value, model) seeded", got)
	}
}

func TestTopicSeed_VectorNotRecorded(t *testing.T) {
	ctx := context.Background()
	s := tpOpen(t)
	alpha, beta := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta
	vals := tpDistinct(t, s, tpOwnerA, tpKeyOne, 1)
	n := vals.ValueNumbers[0]
	before := tpValueVectorRecord(t, s.DB(), n)
	txs, err := s.TestOnlySeedUnrecordedTopicVectors(ctx, tpVectorSeed(tpOwnerA, alpha, vals.ValueNumbers, tpVectorOf))
	if err != nil {
		t.Fatalf("seed: %v", err)
	}
	tpWithinLimits(t, txs)
	if blob, ok := tpVector(t, s.DB(), store.TopicVectorKey(n, alpha)); !ok || !bytes.Equal(blob, tpBlob(t, tpVectorOf(n))) {
		t.Errorf("vector present %v or its bytes differ", ok)
	}
	if got := tpValueVectorRecord(t, s.DB(), n); got != before {
		t.Errorf("value row record %+v, was %+v: an unrecorded seed must leave it", got, before)
	}
	if txs[0].Rows(store.TopicTableValues) != 0 {
		t.Errorf("an unrecorded seed changed %d value rows", txs[0].Rows(store.TopicTableValues))
	}

	// A recorded value keeps its record when another model's vector is seeded unrecorded.
	if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerA, beta, vals.ValueNumbers, tpVectorOf)); err != nil {
		t.Fatalf("seed recorded: %v", err)
	}
	recorded := tpValueVectorRecord(t, s.DB(), n)
	other := func(v int64) []float32 { return testkit.TopicStoreVector(int(v) + 1) }
	if _, err := s.TestOnlySeedUnrecordedTopicVectors(ctx, tpVectorSeed(tpOwnerA, testkit.TopicStoreModelWithColons, vals.ValueNumbers, other)); err != nil {
		t.Fatalf("seed unrecorded: %v", err)
	}
	if got := tpValueVectorRecord(t, s.DB(), n); got != recorded {
		t.Errorf("record %+v changed to %+v by an unrecorded seed", recorded, got)
	}
}

func TestTopicSeed_Reseed(t *testing.T) {
	ctx := context.Background()
	s := tpOpen(t)
	model := testkit.UpgradeFakeModelIDAlpha
	vals := tpDistinct(t, s, tpOwnerA, tpKeyOne, 2)
	if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerA, model, vals.ValueNumbers[:1], tpVectorOf)); err != nil {
		t.Fatalf("seed: %v", err)
	}
	n := vals.ValueNumbers[0]
	record := tpValueVectorRecord(t, s.DB(), n)
	replacement := func(v int64) []float32 { return testkit.TopicStoreVector(int(v) + len(vals.ValueNumbers) + 1) }

	// One value with a vector (replaced) and one without (just inserted).
	txs, err := s.TestOnlyReseedTopicVectors(ctx, tpVectorSeed(tpOwnerA, model, vals.ValueNumbers, replacement))
	if err != nil {
		t.Fatalf("re-seed: %v", err)
	}
	tpWithinLimits(t, txs)
	for _, v := range vals.ValueNumbers {
		key := store.TopicVectorKey(v, model)
		if blob, ok := tpVector(t, s.DB(), key); !ok || !bytes.Equal(blob, tpBlob(t, replacement(v))) {
			t.Errorf("value %d: vector under %q present %v, want the replacement's bytes", v, key, ok)
		}
		if owner, m := tpPartition(t, s.DB(), key); owner != tpOwnerA || m != model {
			t.Errorf("value %d: partition (%q, %q) changed", v, owner, m)
		}
	}
	if got := tpVectorCount(t, s.DB()); got != int64(len(vals.ValueNumbers)) {
		t.Errorf("%d vectors, want exactly one per (value, model): %d", got, len(vals.ValueNumbers))
	}
	if got := tpValueVectorRecord(t, s.DB(), n); got != record {
		t.Errorf("re-seed changed the value row record from %+v to %+v", record, got)
	}
	tx := txs[0]
	if tx.VectorsRemoved != 1 || tx.Rows(store.TopicTableValues) != 0 {
		t.Errorf("re-seed removed %d vectors and changed %d value rows, want 1 and 0", tx.VectorsRemoved, tx.Rows(store.TopicTableValues))
	}
	var forms []store.TopicVectorForm
	for _, st := range tx.Statements {
		if st.Table == store.TopicTableVectors {
			forms = append(forms, st.Form)
		}
	}
	want := []store.TopicVectorForm{store.TopicVectorPointDelete, store.TopicVectorPointDelete, store.TopicVectorInsert, store.TopicVectorInsert}
	if !slices.Equal(forms, want) {
		t.Errorf("vector statements %v, want only point deletes then inserts %v", forms, want)
	}
}

func TestTopicSeed_VectorBatchesStayWithinLimits(t *testing.T) {
	ctx := context.Background()
	s := tpOpen(t)
	model := testkit.UpgradeFakeModelIDAlpha
	count := store.TopicRowBudget + store.TopicRowBudget/4
	vals := tpDistinct(t, s, tpOwnerA, tpKeyOne, count)
	cheap := func(v int64) []float32 { return tpVectorOf(v % 7) }

	txs, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerA, model, vals.ValueNumbers, cheap))
	if err != nil {
		t.Fatalf("seed recorded: %v", err)
	}
	if len(txs) < 2 {
		t.Errorf("%d recorded-seed transactions for %d vectors, want the seed split", len(txs), count)
	}
	tpWithinLimits(t, txs)
	if got := tpVectorCount(t, s.DB()); got != int64(count) {
		t.Errorf("%d vectors, want %d", got, count)
	}
	txs, err = s.TestOnlyReseedTopicVectors(ctx, tpVectorSeed(tpOwnerA, model, vals.ValueNumbers, cheap))
	if err != nil {
		t.Fatalf("re-seed: %v", err)
	}
	tpWithinLimits(t, txs)
	// The re-seed removes more vectors than the cap allows one transaction.
	if least := (count + store.TopicVectorCap - 1) / store.TopicVectorCap; len(txs) < least {
		t.Errorf("%d re-seed transactions for %d removals, want at least %d (the cap per transaction)", len(txs), count, least)
	}
	var removed int64
	for _, tx := range txs {
		removed += tx.VectorsRemoved
	}
	if removed != int64(count) || tpVectorCount(t, s.DB()) != int64(count) {
		t.Errorf("re-seed removed %d, leaving %d vectors, want %d of each", removed, tpVectorCount(t, s.DB()), count)
	}
}

func TestTopicSeed_Refusals(t *testing.T) {
	ctx := context.Background()
	s := tpOpen(t)
	model := testkit.UpgradeFakeModelIDAlpha
	a := tpDistinct(t, s, tpOwnerA, tpKeyOne, 2)
	b := tpDistinct(t, s, tpOwnerB, tpKeyOne, 1)
	missing := b.ValueNumbers[0] + a.ValueNumbers[len(a.ValueNumbers)-1]
	short := func(v int64) []float32 { return tpVectorOf(v)[1:] }

	forms := map[string]func(context.Context, store.TopicVectorSeed) ([]store.TopicTxStats, error){
		"recorded":   s.TestOnlySeedTopicVectors,
		"unrecorded": s.TestOnlySeedUnrecordedTopicVectors,
		"re-seed":    s.TestOnlyReseedTopicVectors,
	}
	for _, tc := range []struct {
		name  string
		owner string
		nums  []int64
		vec   func(int64) []float32
	}{
		{"a vector of the wrong dimension", tpOwnerA, a.ValueNumbers, short},
		{"a value that does not exist", tpOwnerA, []int64{missing}, tpVectorOf},
		{"another owner's value", tpOwnerA, b.ValueNumbers, tpVectorOf},
		{"one bad value among good ones", tpOwnerA, append(slices.Clone(a.ValueNumbers), missing), tpVectorOf},
	} {
		for form, seed := range forms {
			t.Run(tc.name+", "+form, func(t *testing.T) {
				before := tpVectorCount(t, s.DB())
				records := make([]tpValueVector, len(a.ValueNumbers))
				for i, n := range a.ValueNumbers {
					records[i] = tpValueVectorRecord(t, s.DB(), n)
				}
				txs, err := seed(ctx, tpVectorSeed(tc.owner, model, tc.nums, tc.vec))
				if err == nil {
					t.Fatal("the seed was not refused")
				}
				if len(txs) != 0 && txs[len(txs)-1].Committed {
					t.Error("a refused seed's transaction committed")
				}
				if got := tpVectorCount(t, s.DB()); got != before {
					t.Errorf("%d vectors after the refusal, was %d", got, before)
				}
				for i, n := range a.ValueNumbers {
					if got := tpValueVectorRecord(t, s.DB(), n); got != records[i] {
						t.Errorf("value %d record changed to %+v by a refused seed", n, got)
					}
				}
			})
		}
	}
	for name, in := range map[string]store.TopicVectorSeed{
		"no owner":                tpVectorSeed("", model, a.ValueNumbers, tpVectorOf),
		"no model":                tpVectorSeed(tpOwnerA, "", a.ValueNumbers, tpVectorOf),
		"no vector":               tpVectorSeed(tpOwnerA, model, a.ValueNumbers, nil),
		"an owner with no record": tpVectorSeed(tpOwnerA+tpOwnerB, model, a.ValueNumbers, tpVectorOf),
	} {
		if _, err := s.TestOnlySeedTopicVectors(ctx, in); err == nil {
			t.Errorf("%s: the seed was not refused", name)
		}
	}
	t.Run("a vector already under the key is refused by the insert-only forms", func(t *testing.T) {
		if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerA, model, a.ValueNumbers[:1], tpVectorOf)); err != nil {
			t.Fatalf("first seed: %v", err)
		}
		before := tpValueVectorRecord(t, s.DB(), a.ValueNumbers[0])
		if _, err := s.TestOnlySeedUnrecordedTopicVectors(ctx, tpVectorSeed(tpOwnerA, model, a.ValueNumbers[:1], tpVectorOf)); err == nil {
			t.Error("a second insert under one key was not refused")
		}
		if got := tpValueVectorRecord(t, s.DB(), a.ValueNumbers[0]); got != before {
			t.Errorf("record %+v changed to %+v", before, got)
		}
	})
	for name, in := range map[string]store.TopicSeed{
		"no owner":                  {Keys: []store.TopicSeedKey{tpKeyOne}},
		"no key":                    {Owner: tpOwnerA},
		"a key with no folded form": {Owner: tpOwnerA, Keys: []store.TopicSeedKey{{Written: tpKeyOne.Written}}},
	} {
		if _, err := s.TestOnlySeedTopicValues(ctx, in); err == nil {
			t.Errorf("value seed with %s was not refused", name)
		}
	}
}

// ---------------------------------------------------------------------
// The transaction record of each primitive
// ---------------------------------------------------------------------

var (
	// tpMessageTables is a Cutover Purge batch's message-table classes, which
	// no Topic primitive changes.
	tpMessageTables = []store.TopicTable{store.TopicTableItems, store.TopicTableChunks, store.TopicTableSearchFTS,
		store.TopicTableAnnotations, store.TopicTableConnectorItems, store.TopicTableItemCounts,
		store.TopicTableThreadState, store.TopicTableServiceMetadata, store.TopicTableIngestState,
		store.TopicTableMemberships, store.TopicTableMembershipSnapshots, store.TopicTableConversations}
	tpAllTables = append([]store.TopicTable{store.TopicTableValues, store.TopicTableValueIndex,
		store.TopicTableKeyIndex, store.TopicTableVectors, store.TopicTableBookkeeping}, tpMessageTables...)
	tpAllBookkeeping = []store.TopicBookkeeping{store.TopicBookOwner, store.TopicBookTopic, store.TopicBookKey,
		store.TopicBookStage, store.TopicBookLease, store.TopicBookEmbeddingState, store.TopicBookBatchSpacing,
		store.TopicBookOwnerIndex, store.TopicBookConnectorPurge, store.TopicBookConnectorPurgeConversation}
)

// tpRecordWant is what a primitive's record must carry. A table or
// bookkeeping kind missing from a map is wanted at zero.
type tpRecordWant struct {
	kind    store.TopicTxKind
	rows    map[store.TopicTable]int64
	stmts   map[store.TopicTable]int
	kinds   map[store.TopicTable]store.TopicStmtKind // every statement on the table is of this kind
	book    map[store.TopicBookkeeping]int64
	forms   []store.TopicVectorForm // the vector statements' forms, in order
	removed int64
	read    int64
}

func TestTopicTxRecord_EachPrimitive(t *testing.T) {
	ctx := context.Background()
	alpha, beta := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta
	// withValues makes owner A's record and three values in a Topic.
	withValues := func(t *testing.T, s *store.Store) []int64 {
		tpEnsure(t, s, tpOwnerA)
		return tpDistinct(t, s, tpOwnerA, tpKeyOne, 3).ValueNumbers
	}
	insert, update, del := store.TopicStmtInsert, store.TopicStmtUpdate, store.TopicStmtDelete
	pd, in := store.TopicVectorPointDelete, store.TopicVectorInsert
	vectors, values := store.TopicTableVectors, store.TopicTableValues

	for _, tc := range []struct {
		name string
		run  func(t *testing.T, s *store.Store) store.TopicTxStats
		want tpRecordWant
	}{
		{"owner creation", func(t *testing.T, s *store.Store) store.TopicTxStats {
			_, _, st := tpEnsure(t, s, tpOwnerA)
			return st
		}, tpRecordWant{
			kind:  store.TopicTxSeeding,
			stmts: map[store.TopicTable]int{store.TopicTableBookkeeping: 3},
			book:  map[store.TopicBookkeeping]int64{store.TopicBookOwner: 1, store.TopicBookOwnerIndex: 2},
		}},
		{"a value seed", func(t *testing.T, s *store.Store) store.TopicTxStats {
			tpEnsure(t, s, tpOwnerA)
			return tpDistinct(t, s, tpOwnerA, tpKeyOne, 3).Transactions[0]
		}, tpRecordWant{
			kind:  store.TopicTxSeeding,
			rows:  map[store.TopicTable]int64{values: 3, store.TopicTableValueIndex: 3, store.TopicTableKeyIndex: 1},
			stmts: map[store.TopicTable]int{values: 1, store.TopicTableValueIndex: 1, store.TopicTableKeyIndex: 1, store.TopicTableBookkeeping: 6},
			kinds: map[store.TopicTable]store.TopicStmtKind{values: insert, store.TopicTableValueIndex: insert, store.TopicTableKeyIndex: insert},
			book:  map[store.TopicBookkeeping]int64{store.TopicBookOwner: 2, store.TopicBookTopic: 3, store.TopicBookKey: 1},
		}},
		{"a recorded vector seed", func(t *testing.T, s *store.Store) store.TopicTxStats {
			nums := withValues(t, s)
			txs, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerA, alpha, nums[:2], tpVectorOf))
			if err != nil {
				t.Fatalf("seed: %v", err)
			}
			return txs[0]
		}, tpRecordWant{
			kind:  store.TopicTxSeeding,
			rows:  map[store.TopicTable]int64{values: 2, vectors: 2},
			stmts: map[store.TopicTable]int{values: 1, vectors: 2},
			kinds: map[store.TopicTable]store.TopicStmtKind{values: update, vectors: insert},
			forms: []store.TopicVectorForm{in, in},
			read:  2,
		}},
		{"an unrecorded vector seed", func(t *testing.T, s *store.Store) store.TopicTxStats {
			nums := withValues(t, s)
			txs, err := s.TestOnlySeedUnrecordedTopicVectors(ctx, tpVectorSeed(tpOwnerA, beta, nums, tpVectorOf))
			if err != nil {
				t.Fatalf("seed: %v", err)
			}
			return txs[0]
		}, tpRecordWant{
			kind:  store.TopicTxSeeding,
			rows:  map[store.TopicTable]int64{vectors: 3},
			stmts: map[store.TopicTable]int{vectors: 3},
			kinds: map[store.TopicTable]store.TopicStmtKind{vectors: insert},
			forms: []store.TopicVectorForm{in, in, in},
			read:  3,
		}},
		{"a re-seed", func(t *testing.T, s *store.Store) store.TopicTxStats {
			nums := withValues(t, s)
			if _, err := s.TestOnlySeedUnrecordedTopicVectors(ctx, tpVectorSeed(tpOwnerA, alpha, nums[:2], tpVectorOf)); err != nil {
				t.Fatalf("seed: %v", err)
			}
			txs, err := s.TestOnlyReseedTopicVectors(ctx, tpVectorSeed(tpOwnerA, alpha, nums, tpVectorOf))
			if err != nil {
				t.Fatalf("re-seed: %v", err)
			}
			return txs[0]
		}, tpRecordWant{
			kind: store.TopicTxSeeding,
			// Three point deletes (the third finds nothing) and three inserts.
			rows:    map[store.TopicTable]int64{vectors: 5},
			stmts:   map[store.TopicTable]int{vectors: 6},
			forms:   []store.TopicVectorForm{pd, pd, pd, in, in, in},
			removed: 2,
			read:    3,
		}},
		{"a point delete", func(t *testing.T, s *store.Store) store.TopicTxStats {
			nums := withValues(t, s)
			if _, err := s.TestOnlySeedUnrecordedTopicVectors(ctx, tpVectorSeed(tpOwnerA, alpha, nums, tpVectorOf)); err != nil {
				t.Fatalf("seed: %v", err)
			}
			absent := store.TopicVectorKey(nums[len(nums)-1]+1, alpha)
			_, st, err := tpDelete(t, s, append(tpKeys(nums[:2], alpha), absent))
			if err != nil {
				t.Fatalf("delete: %v", err)
			}
			return st
		}, tpRecordWant{
			kind:    store.TopicTxVectorPass,
			rows:    map[store.TopicTable]int64{vectors: 2},
			stmts:   map[store.TopicTable]int{vectors: 3, store.TopicTableBookkeeping: 1},
			kinds:   map[store.TopicTable]store.TopicStmtKind{vectors: del},
			book:    map[store.TopicBookkeeping]int64{store.TopicBookBatchSpacing: 1},
			forms:   []store.TopicVectorForm{pd, pd, pd},
			removed: 2,
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, rec, clock := tpOpenTimed(t)
			got := tc.run(t, s)
			w := tc.want
			if got.Kind != w.kind || got.Batch != w.kind.IsBatch() || got.VisibleCommit {
				t.Errorf("kind %q (batch %v, visible commit %v), want %q (batch %v), not a visible commit", got.Kind, got.Batch, got.VisibleCommit, w.kind, w.kind.IsBatch())
			}
			if !got.Committed || got.EarlyAttempt {
				t.Errorf("committed %v, early attempt %v", got.Committed, got.EarlyAttempt)
			}
			for _, table := range tpAllTables {
				if r := got.Rows(table); table != store.TopicTableBookkeeping && r != w.rows[table] {
					t.Errorf("%s: %d rows, want %d", table, r, w.rows[table])
				}
				if n := got.StatementCount(table); n != w.stmts[table] {
					t.Errorf("%s: %d statements, want %d", table, n, w.stmts[table])
				}
				if k, ok := w.kinds[table]; ok {
					for _, st := range got.Statements {
						if st.Table == table && st.Kind != k {
							t.Errorf("%s statement of kind %q, want %q", table, st.Kind, k)
						}
					}
				}
			}
			for _, b := range tpAllBookkeeping {
				if r := got.BookkeepingRows(b); r != w.book[b] {
					t.Errorf("bookkeeping %s: %d rows, want %d", b, r, w.book[b])
				}
			}
			var forms []store.TopicVectorForm
			for _, st := range got.Statements {
				if st.Table == vectors {
					forms = append(forms, st.Form)
				} else if st.Form != "" {
					t.Errorf("a %s statement declares vector form %q", st.Table, st.Form)
				}
			}
			if !slices.Equal(forms, w.forms) {
				t.Errorf("vector statement forms %v, want %v", forms, w.forms)
			}
			if got.VectorsRemoved != w.removed || got.ValueRowsRead != w.read {
				t.Errorf("%d vectors removed, %d value rows read, want %d and %d", got.VectorsRemoved, got.ValueRowsRead, w.removed, w.read)
			}
			if got.VectorsReserved != 0 || got.VectorModels != 0 {
				t.Errorf("%d vector slots reserved under %d models, want a Cutover Purge batch's facts only on one", got.VectorsReserved, got.VectorModels)
			}
			if len(got.ChunkDeletes) != 0 || got.Compaction != nil {
				t.Errorf("chunk deletes %v, compaction %v, want none", got.ChunkDeletes, got.Compaction)
			}
			// Times are the store's clock; the hold is the real time the lock was held.
			if !got.Began.Equal(testkit.TopicStoreClockBase) || !got.Ended.Equal(got.Began) || got.LockHold <= 0 {
				t.Errorf("began %v, ended %v, hold %v, want the clock's time twice and a positive hold", got.Began, got.Ended, got.LockHold)
			}
			if wantEnd := got.Batch; got.SpacingEnd.IsZero() == wantEnd || (wantEnd && !got.SpacingEnd.Equal(clock.Now())) {
				t.Errorf("spacing end %v for a batch %v", got.SpacingEnd, got.Batch)
			}
			tpPublished(t, rec, got)
		})
	}
}

// A Cutover Purge batch runs through the batch-spacing runner like any batch
// and is no visible commit: committed with its spacing end, early with
// nothing changed, rolled back with no end. Its message work is the purge
// tests' (connector_purge_test.go).
func TestTopicTxRecord_PurgeBatchKind(t *testing.T) {
	ctx := context.Background()
	s, rec, clock := tpOpenTimed(t)
	first, err := tpBatch(ctx, s, store.TopicTxConnectorPurge, nil)
	if err != nil || first.Kind != store.TopicTxConnectorPurge || !first.Batch || first.VisibleCommit || !first.Committed ||
		first.EarlyAttempt || !first.SpacingEnd.Equal(clock.Now()) {
		t.Fatalf("first batch: err %v, record %+v, want a committed batch ending now, no visible commit", err, first)
	}
	if len(first.Statements) != 1 || first.BookkeepingRows(store.TopicBookBatchSpacing) != 1 || first.VectorsReserved != 0 || first.VectorModels != 0 {
		t.Errorf("first batch: statements %+v, %d slots under %d models, want the spacing end alone", first.Statements, first.VectorsReserved, first.VectorModels)
	}
	// The clock has not moved: the next batch is early once, waits the
	// spacing, then runs and rolls back.
	second, err := tpBatch(ctx, s, store.TopicTxConnectorPurge, func(*store.TopicTx) error { return tpErrRollback })
	if !errors.Is(err, tpErrRollback) || second.Kind != store.TopicTxConnectorPurge || !second.Batch || second.Committed ||
		second.EarlyAttempt || !second.SpacingEnd.IsZero() {
		t.Fatalf("second batch: err %v, record %+v, want a rolled-back batch with no spacing end", err, second)
	}
	if want := []time.Duration{store.TopicBatchSpacing}; !slices.Equal(clock.Waits(), want) {
		t.Errorf("waits %v, want %v", clock.Waits(), want)
	}
	recs := rec.Records()
	if len(recs) != 3 || recs[1].Kind != store.TopicTxConnectorPurge || !recs[1].EarlyAttempt || recs[1].Committed ||
		len(recs[1].Statements) != 0 || !recs[1].SpacingEnd.IsZero() {
		t.Fatalf("records %+v, want the first batch, an early attempt that changed nothing, and the rolled-back batch", recs)
	}
	testkit.CheckTopicTxUntagged(t, recs)
	if got := tpSpacingMS(t, s.DB()); got != first.SpacingEnd.UnixMilli() {
		t.Errorf("recorded end %d, want the first batch's %d", got, first.SpacingEnd.UnixMilli())
	}
	tpPublished(t, rec, first)
	tpPublished(t, rec, second)
}

// ---------------------------------------------------------------------
// The RECALL_TOPIC_TX_LOG file
// ---------------------------------------------------------------------

// tpCaptureStderr redirects os.Stderr to a file until cleanup and returns a
// reader of what was written. Callers do not run in parallel.
func tpCaptureStderr(t *testing.T) func() string {
	t.Helper()
	f, err := os.Create(filepath.Join(t.TempDir(), "stderr"))
	if err != nil {
		t.Fatalf("create stderr capture: %v", err)
	}
	old := os.Stderr
	os.Stderr = f
	t.Cleanup(func() { os.Stderr = old; _ = f.Close() })
	return func() string {
		b, err := os.ReadFile(f.Name())
		if err != nil {
			t.Fatalf("read stderr capture: %v", err)
		}
		return string(b)
	}
}

// tpUsePrimitives runs each primitive on s with the placeholder owner, key
// and value text, ending on an early batch attempt, and returns the placeholder
// texts that no record may carry. The clock is s's fake one.
func tpUsePrimitives(t *testing.T, s *store.Store, clock *tpFakeTime) []string {
	t.Helper()
	ctx := context.Background()
	alpha := testkit.UpgradeFakeModelIDAlpha
	vals := testkit.TopicStoreValues(3, testkit.TopicStoreValueMinSize)
	tpEnsure(t, s, tpOwnerB)
	res := tpSeed(t, s, tpOwnerA, tpKeyOne, tpSeedValues(vals))
	if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerA, alpha, res.ValueNumbers[:2], tpVectorOf)); err != nil {
		t.Fatalf("seed vectors: %v", err)
	}
	if _, err := s.TestOnlyReseedTopicVectors(ctx, tpVectorSeed(tpOwnerA, alpha, res.ValueNumbers, tpVectorOf)); err != nil {
		t.Fatalf("re-seed vectors: %v", err)
	}
	keys := tpKeys(res.ValueNumbers, alpha)
	if _, _, err := tpDelete(t, s, keys[:1]); err != nil {
		t.Fatalf("delete: %v", err)
	}
	clock.Advance(store.TopicBatchSpacing / 2) // the next batch is early once, then runs
	if _, _, err := tpDelete(t, s, keys[1:]); err != nil {
		t.Fatalf("delete: %v", err)
	}
	forbidden := []string{tpOwnerA, tpOwnerB, tpKeyOne.Written, tpKeyOne.Folded}
	for _, v := range vals {
		forbidden = append(forbidden, string(v))
	}
	return forbidden
}

func tpLogLines(t *testing.T, path string) []string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read the log: %v", err)
	}
	if len(raw) == 0 || raw[len(raw)-1] != '\n' {
		t.Fatal("the log does not end on a whole line")
	}
	return strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
}

// tpPrivateTxTB keeps the record hook's diagnostics from echoing a bad enum.
type tpPrivateTxTB struct{ testing.TB }

func (tb tpPrivateTxTB) Errorf(string, ...any) {
	tb.Helper()
	tb.TB.Error("transaction record check failed (record contents withheld)")
}

// tpRecordEnums checks actual string values; an enum's Go type alone is open.
func tpRecordEnums(t *testing.T, rec store.TopicTxStats) {
	t.Helper()
	allowed := map[reflect.Type][]any{
		reflect.TypeFor[store.TopicTxKind](): {
			store.TopicTxVisibleCommit, store.TopicTxLease, store.TopicTxRenewal, store.TopicTxRelease,
			store.TopicTxStaging, store.TopicTxPublish, store.TopicTxMergeEnd, store.TopicTxCleanup,
			store.TopicTxChunkDeletion, store.TopicTxCompaction, store.TopicTxLeaseSweep, store.TopicTxVectorPass,
			store.TopicTxStalePass, store.TopicTxWorker, store.TopicTxWorkerSelection, store.TopicTxPhaseCheck,
			store.TopicTxPhaseEnd, store.TopicTxEmbeddingState, store.TopicTxSeeding, store.TopicTxConnectorPurge,
		},
		reflect.TypeFor[store.TopicBookkeeping](): {store.TopicBookkeeping("")},
		reflect.TypeFor[store.TopicStmtKind]():    {store.TopicStmtInsert, store.TopicStmtUpdate, store.TopicStmtDelete},
		reflect.TypeFor[store.TopicVectorForm](): {
			store.TopicVectorForm(""), store.TopicVectorPointDelete, store.TopicVectorInsert,
			store.TopicVectorChunkDelete, store.TopicVectorOther,
		},
	}
	for _, table := range tpAllTables {
		allowed[reflect.TypeFor[store.TopicTable]()] = append(allowed[reflect.TypeFor[store.TopicTable]()], table)
	}
	for _, book := range tpAllBookkeeping {
		allowed[reflect.TypeFor[store.TopicBookkeeping]()] = append(allowed[reflect.TypeFor[store.TopicBookkeeping]()], book)
	}
	var walk func(string, reflect.Value)
	walk = func(path string, v reflect.Value) {
		if v.Type() == reflect.TypeFor[time.Time]() {
			return
		}
		switch v.Kind() {
		case reflect.String:
			if !slices.Contains(allowed[v.Type()], v.Interface()) {
				t.Errorf("record field %s is outside its allowed enum values", path)
			}
		case reflect.Struct:
			for i := range v.NumField() {
				walk(path+"."+v.Type().Field(i).Name, v.Field(i))
			}
		case reflect.Slice:
			for i := range v.Len() {
				walk(fmt.Sprintf("%s[%d]", path, i), v.Index(i))
			}
		case reflect.Pointer:
			if !v.IsNil() {
				walk(path, v.Elem())
			}
		}
	}
	walk("TopicTxStats", reflect.ValueOf(rec))
}

// tpNoRecordText scans raw and JSON-escaped forms without showing either.
func tpNoRecordText(t *testing.T, where string, data []byte, forbidden []string) {
	t.Helper()
	for i, text := range forbidden {
		quoted, err := json.Marshal(text)
		if err != nil {
			t.Fatal("encode forbidden-text check")
		}
		if bytes.Contains(data, []byte(text)) || bytes.Contains(data, quoted[1:len(quoted)-1]) {
			t.Errorf("%s contains forbidden text at index %d", where, i)
		}
	}
}

func TestTopicTxLog_FileSeam(t *testing.T) {
	t.Run("set: one whole line per transaction, equal to the in-process record, no forbidden text", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "tx.log")
		t.Setenv(store.TopicTxLogEnvVar, path)
		s, rec, clock := tpTimedIn(t, t.TempDir())
		forbidden := tpUsePrimitives(t, s, clock)

		recs := rec.Records()
		lines := tpLogLines(t, path)
		if len(lines) != len(recs) {
			t.Fatalf("%d log lines for %d records", len(lines), len(recs))
		}
		early := 0
		var inProcess strings.Builder
		for i, r := range recs {
			tpRecordEnums(t, r)
			want, err := json.Marshal(r)
			if err != nil {
				t.Fatalf("marshal record %d: %v", i, err)
			}
			inProcess.Write(want)
			if lines[i] != string(want) {
				t.Errorf("line %d differs from the observed record", i)
			}
			if r.EarlyAttempt {
				early++
			}
		}
		if early != 1 {
			t.Errorf("%d early attempts in the record, want the one the fixture makes", early)
		}
		parsed, err := testkit.ReadTopicTxLog(path)
		if err != nil || len(parsed) != len(recs) {
			t.Fatalf("the reader returned %d records (err %v), want %d", len(parsed), err, len(recs))
		}
		for i, p := range parsed {
			if !p.Began.Equal(recs[i].Began) || !p.Ended.Equal(recs[i].Ended) || p.Kind != recs[i].Kind || p.Committed != recs[i].Committed {
				t.Errorf("parsed record %d differs from the observed record", i)
			}
		}
		if info, err := os.Stat(path); err != nil || info.Mode().Perm()&0o077 != 0 {
			t.Errorf("log file mode %v (err %v), want no group or other access", info.Mode(), err)
		}
		raw, _ := os.ReadFile(path)
		tpNoRecordText(t, "log", raw, forbidden)
		tpNoRecordText(t, "observed records", []byte(inProcess.String()), forbidden)
	})

	t.Run("a running purge exposes only closed record values", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "tx.log")
		t.Setenv(store.TopicTxLogEnvVar, path)
		s, rec, clock := tpTimedIn(tpPrivateTxTB{t}, t.TempDir())
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		instance := strings.ToLower(testkit.NewAdminSecretOfLength(t, ident.MaxInstanceNameLen).Reveal())
		native, model := testkit.NewAdminSecret(t), testkit.NewAdminSecret(t)
		message, credential := testkit.NewJSONEscapingSecret(t), testkit.NewAdminSecret(t)
		c := cpSeed(t, s, instance, native.Reveal(), cpShape{marks: 1, members: 1})
		if err := s.SetActiveModelID(ctx, model.Reveal()); err != nil {
			t.Fatal("set private model")
		}
		vector := testkit.TopicStoreVector(1)
		w := store.ChunkWrite{
			Source: c.source, Scope: c.scope, ModelID: model.Reveal(), Vector: vector,
			ConstituentTexts: []string{message.Reveal(), credential.Reveal()},
			TSStart:          testkit.ContractEpoch, TSEnd: testkit.ContractEpoch,
		}
		forbidden := []string{instance, c.scope, c.ref(), model.Reveal(), message.Reveal(), credential.Reveal()}
		for i, text := range w.ConstituentTexts {
			external := testkit.FakeExternalID(c.scope, testkit.ContractMessageID(i+1))
			it, err := s.InsertConnectorItem(ctx, store.ConnectorItemInsert{
				Item: coretype.Item{Source: c.source, Scope: c.scope, ExternalID: external,
					Timestamp: testkit.ContractEpoch, Text: text, MetadataJSON: connectorMeta(t)},
				ConversationRef: c.ref(), RawTextHash: core.RawTextHash(text),
			})
			if err != nil {
				t.Fatal("seed private message")
			}
			if skipped, err := s.WriteEmbedding(ctx, store.Embedding{ID: it.ID, Kind: store.EmbeddingKindItem,
				Source: c.source, Scope: c.scope, ModelID: model.Reveal(), Text: text, Vector: vector}); err != nil || skipped {
				t.Fatal("seed private item vector")
			}
			w.ConstituentItemIDs = append(w.ConstituentItemIDs, it.ID)
			w.ConstituentMetadata = append(w.ConstituentMetadata, it.MetadataJSON)
			forbidden = append(forbidden, external, store.EmbeddingRowKey(store.EmbeddingKindItem, it.ID, model.Reveal()))
		}
		w.ChunkText = strings.Join(w.ConstituentTexts, "\n")
		ch, skipped, err := s.WriteChunk(ctx, w)
		if err != nil || skipped {
			t.Fatal("seed private chunk")
		}
		forbidden = append(forbidden, store.EmbeddingRowKey(store.EmbeddingKindChunk, ch.ID, model.Reveal()))
		cpStartPurge(t, s.DB(), instance, c)
		for {
			clock.Advance(store.TopicBatchSpacing)
			res, err := s.RunConnectorPurgeBatch(ctx, instance)
			if err != nil {
				t.Fatal("run private purge")
			}
			if !res.Remaining {
				break
			}
		}
		recs := rec.Records()
		observed, err := json.Marshal(recs)
		if err != nil {
			t.Fatal("marshal observed purge records")
		}
		tpNoRecordText(t, "observed purge records", observed, forbidden)
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal("read purge log")
		}
		tpNoRecordText(t, "purge log", raw, forbidden)
		lines := tpLogLines(t, path)
		if len(lines) != len(recs) {
			t.Fatalf("%d log lines for %d purge records", len(lines), len(recs))
		}
		var items, chunks, vectors, conversations int64
		for i, r := range recs {
			tpRecordEnums(t, r)
			want, err := json.Marshal(r)
			if err != nil || lines[i] != string(want) {
				t.Errorf("purge log line %d differs from its observed record", i)
			}
			if r.Kind != store.TopicTxConnectorPurge || !r.Committed {
				t.Errorf("record %d is not a committed purge batch", i)
			}
			items += r.Rows(store.TopicTableItems)
			chunks += r.Rows(store.TopicTableChunks)
			vectors += r.VectorsRemoved
			conversations += r.Rows(store.TopicTableConversations)
		}
		if items != int64(len(w.ConstituentItemIDs)) || chunks != 1 || vectors != items+chunks || conversations != 1 {
			t.Fatalf("purge recorded %d items, %d chunks, %d vectors, %d conversations; want both items, their chunk and vectors, and the conversation",
				items, chunks, vectors, conversations)
		}
	})

	t.Run("unset: no file and no output", func(t *testing.T) {
		t.Setenv(store.TopicTxLogEnvVar, "")
		stderr := tpCaptureStderr(t)
		dir := t.TempDir()
		s, rec, clock := tpTimedIn(t, dir)
		tpUsePrimitives(t, s, clock)
		if len(rec.Records()) == 0 {
			t.Error("the in-process record is empty with the seam off")
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatalf("read the state dir: %v", err)
		}
		for _, e := range entries {
			if !strings.HasPrefix(e.Name(), filepath.Base(s.Path())) {
				t.Errorf("the state dir holds %q beside the database", e.Name())
			}
		}
		if out := stderr(); out != "" {
			t.Errorf("stderr %q with the seam off", out)
		}
	})

	t.Run("two handles append only whole lines", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "tx.log")
		t.Setenv(store.TopicTxLogEnvVar, path)
		dir := t.TempDir()
		type handle struct {
			s     *store.Store
			rec   *testkit.TopicTxRecorder
			owner string
		}
		var hs []handle
		for _, owner := range []string{tpOwnerA, tpOwnerB} {
			s, rec := tpOpenIn(t, dir)
			hs = append(hs, handle{s, rec, owner})
		}
		count := store.TopicRowBudget + store.TopicRowBudget/2 // several transactions each
		errs := make([]error, len(hs))
		var wg sync.WaitGroup
		for i, h := range hs {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, errs[i] = h.s.TestOnlySeedTopicValues(context.Background(), store.TopicSeed{
					Owner: h.owner, Keys: []store.TopicSeedKey{tpKeyOne},
					Values: tpSeedValues(testkit.TopicStoreValues(count, testkit.TopicStoreValueMinSize))})
			}()
		}
		wg.Wait()
		for i, err := range errs {
			if err != nil {
				t.Fatalf("handle %d seed: %v", i, err)
			}
		}
		lines := tpLogLines(t, path)
		parsed, err := testkit.ReadTopicTxLog(path)
		if err != nil {
			t.Fatalf("the log has a torn or foreign line: %v", err)
		}
		want := map[string]int{}
		for _, h := range hs {
			if len(h.rec.Records()) < 2 {
				t.Errorf("handle of %q ran %d transactions, want several", h.owner, len(h.rec.Records()))
			}
			for _, r := range h.rec.Records() {
				b, _ := json.Marshal(r)
				want[string(b)]++
			}
		}
		if len(lines) != len(parsed) {
			t.Errorf("%d lines but %d records parsed", len(lines), len(parsed))
		}
		for _, l := range lines {
			want[l]--
		}
		for l, n := range want {
			if n != 0 {
				t.Errorf("line %s is off by %d against the handles' records", l, n)
			}
		}
	})

	t.Run("an unopenable path: one stderr line, the log off, the outcome unchanged", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "no-such-dir", "tx.log")
		t.Setenv(store.TopicTxLogEnvVar, path)
		stderr := tpCaptureStderr(t)
		s, rec, clock := tpTimedIn(t, t.TempDir())
		forbidden := tpUsePrimitives(t, s, clock)
		if len(rec.Records()) == 0 {
			t.Error("the in-process record is empty after the log failed to open")
		}
		tpOneStderrLine(t, stderr(), path, forbidden)
		if _, err := os.Stat(path); err == nil {
			t.Error("a file exists at the unopenable path")
		}
	})

	t.Run("a failing write: one stderr line, the log off, the outcome unchanged", func(t *testing.T) {
		const full = "/dev/full" // opens, and refuses every write
		if _, err := os.Stat(full); err != nil {
			t.Skipf("%s: %v", full, err)
		}
		t.Setenv(store.TopicTxLogEnvVar, full)
		stderr := tpCaptureStderr(t)
		s, rec, clock := tpTimedIn(t, t.TempDir())
		forbidden := tpUsePrimitives(t, s, clock)
		if len(rec.Records()) < 2 {
			t.Errorf("%d records after the log failed, want every transaction recorded", len(rec.Records()))
		}
		tpOneStderrLine(t, stderr(), full, forbidden)
	})

	// Guard the schema as well as the actual enum values and output above.
	t.Run("a record's fields are closed enums, numbers, flags and times", func(t *testing.T) {
		closed := []reflect.Type{reflect.TypeFor[bool](), reflect.TypeFor[int64](), reflect.TypeFor[time.Duration](),
			reflect.TypeFor[time.Time](), reflect.TypeFor[store.TopicTxKind](), reflect.TypeFor[store.TopicTable](),
			reflect.TypeFor[store.TopicBookkeeping](), reflect.TypeFor[store.TopicStmtKind](), reflect.TypeFor[store.TopicVectorForm]()}
		var walk func(path string, typ reflect.Type)
		walk = func(path string, typ reflect.Type) {
			switch {
			case slices.Contains(closed, typ):
			case typ.Kind() == reflect.Slice || typ.Kind() == reflect.Pointer:
				walk(path, typ.Elem())
			case typ.Kind() == reflect.Struct:
				for i := range typ.NumField() {
					walk(path+"."+typ.Field(i).Name, typ.Field(i).Type)
				}
			default:
				t.Errorf("record field %s is a %s, not a closed enum, number, flag or time", path, typ)
			}
		}
		walk("TopicTxStats", reflect.TypeFor[store.TopicTxStats]())
	})
}

// tpOneStderrLine fails unless out is exactly one line that names the seam
// and the path and holds no placeholder text.
func tpOneStderrLine(t *testing.T, out, path string, forbidden []string) {
	t.Helper()
	if strings.Count(out, "\n") != 1 || !strings.HasSuffix(out, "\n") {
		t.Fatal("stderr must contain exactly one line")
	}
	if !strings.Contains(out, store.TopicTxLogEnvVar) || !strings.Contains(out, path) {
		t.Error("the stderr line does not name the seam and the path")
	}
	tpNoRecordText(t, "stderr", []byte(out), forbidden)
}

// ---------------------------------------------------------------------
// Batch spacing
// ---------------------------------------------------------------------

// tpBatchOne runs one empty batch and returns its record, which must have
// committed and recorded its end.
func tpBatchOne(t *testing.T, s *store.Store, fn func(*store.TopicTx) error) store.TopicTxStats {
	t.Helper()
	st, err := tpBatch(context.Background(), s, store.TopicTxCleanup, fn)
	if err != nil || !st.Committed || st.SpacingEnd.IsZero() {
		t.Fatalf("batch: err %v, committed %v, spacing end %v", err, st.Committed, st.SpacingEnd)
	}
	return st
}

func tpEarlyCount(recs []store.TopicTxStats) int {
	n := 0
	for _, r := range recs {
		if r.EarlyAttempt {
			n++
		}
	}
	return n
}

func TestTopicSpacing_OverrideCapturedAndFutureEnd(t *testing.T) {
	spacing := testkit.TopicSetupBatchSpacing
	for _, tc := range []struct {
		name string
		gap  time.Duration
		wait time.Duration
	}{
		{"ordinary remainder", spacing / 5, spacing - spacing/5},
		{"future end", -10 * store.TopicBatchSpacing, spacing},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(store.TopicBatchSpacingEnvVar, strconv.FormatInt(spacing.Milliseconds(), 10))
			s, rec, clock := tpOpenTimed(t)
			t.Setenv(store.TopicBatchSpacingEnvVar, "1") // the open handle keeps its interval
			end := tpBatchOne(t, s, nil).SpacingEnd
			clock.Set(end.Add(tc.gap))
			second := tpBatchOne(t, s, nil)
			if !slices.Equal(clock.Waits(), []time.Duration{tc.wait}) || tpEarlyCount(rec.Records()) != 1 {
				t.Fatalf("waits=%v early=%d want one %s wait", clock.Waits(), tpEarlyCount(rec.Records()), tc.wait)
			}
			if want := end.Add(tc.gap + tc.wait); !second.Began.Equal(want) || !second.SpacingEnd.Equal(want) || tpSpacingMS(t, s.DB()) != want.UnixMilli() {
				t.Fatalf("batch=%+v want begin and recorded end %s", second, want)
			}
			if err := testkit.CheckTopicTxSpacing(rec.Records(), spacing); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestTopicSpacing_EarlyBatchWaitsWithTheLockReleased(t *testing.T) {
	ctx := context.Background()
	s, rec, clock := tpOpenTimed(t)
	first := tpBatchOne(t, s, nil)
	clock.Advance(store.TopicBatchSpacing / 3)

	probed := false
	clock.onSleep = func(ctx context.Context, _ time.Duration) {
		probed = true
		// Another connection takes the write lock now, and finds only the
		// earlier end and no change from the waiting batch.
		tx, err := s.DB().BeginTx(ctx, nil)
		if err != nil {
			t.Errorf("no other connection could begin a write transaction during the wait: %v", err)
			return
		}
		defer func() { _ = tx.Rollback() }()
		var last, owners int64
		if err := tx.QueryRowContext(ctx, `SELECT last_end_ms FROM topic_batch_spacing WHERE id = 1`).Scan(&last); err != nil {
			t.Errorf("read spacing end: %v", err)
		}
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM topic_owners`).Scan(&owners); err != nil {
			t.Errorf("count owners: %v", err)
		}
		if last != first.SpacingEnd.UnixMilli() || owners != 0 {
			t.Errorf("during the wait: spacing end %d (want %d), %d owners (want none)", last, first.SpacingEnd.UnixMilli(), owners)
		}
	}
	second, err := tpBatch(ctx, s, store.TopicTxCleanup, tpEnsureIn(tpOwnerA))
	if err != nil || !second.Committed {
		t.Fatalf("second batch: err %v, committed %v", err, second.Committed)
	}
	if !probed {
		t.Fatal("the batch did not wait")
	}
	if want := []time.Duration{store.TopicBatchSpacing - store.TopicBatchSpacing/3}; !slices.Equal(clock.Waits(), want) {
		t.Errorf("waits %v, want the remainder %v", clock.Waits(), want)
	}
	recs := rec.Records()
	if len(recs) != 3 || !recs[1].EarlyAttempt || recs[1].Committed || len(recs[1].Statements) != 0 || !recs[1].SpacingEnd.IsZero() {
		t.Fatalf("records %+v, want the first batch, an early attempt that changed nothing, and the second batch", recs)
	}
	if want := first.SpacingEnd.Add(store.TopicBatchSpacing); !second.Began.Equal(want) || !second.SpacingEnd.Equal(want) {
		t.Errorf("second batch began %v and ended at %v, want %v", second.Began, second.SpacingEnd, want)
	}
	if got := tpSpacingMS(t, s.DB()); got != second.SpacingEnd.UnixMilli() {
		t.Errorf("recorded end %d, want the second batch's %d", got, second.SpacingEnd.UnixMilli())
	}
	if err := testkit.CheckTopicTxSpacing(recs); err != nil {
		t.Errorf("spacing check: %v", err)
	}
}

func TestTopicSpacing_GapAgainstTheSpacing(t *testing.T) {
	for _, tc := range []struct {
		name string
		gap  time.Duration
		wait time.Duration // 0: none
	}{
		{"exactly the spacing", store.TopicBatchSpacing, 0},
		{"past the spacing", store.TopicBatchSpacing + time.Millisecond, 0},
		{"a millisecond short", store.TopicBatchSpacing - time.Millisecond, time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, rec, clock := tpOpenTimed(t)
			tpBatchOne(t, s, nil)
			clock.Advance(tc.gap)
			tpBatchOne(t, s, nil)
			var want []time.Duration
			if tc.wait != 0 {
				want = []time.Duration{tc.wait}
			}
			if !slices.Equal(clock.Waits(), want) || tpEarlyCount(rec.Records()) != len(want) {
				t.Errorf("waits %v with %d early attempts, want %v", clock.Waits(), tpEarlyCount(rec.Records()), want)
			}
		})
	}
}

func TestTopicSpacing_FutureEndDelaysByTheSpacingOnly(t *testing.T) {
	ctx := context.Background()
	setup := func(t *testing.T) (*store.Store, *testkit.TopicTxRecorder, *tpFakeTime, time.Time) {
		s, rec, clock := tpOpenTimed(t)
		end := tpBatchOne(t, s, nil).SpacingEnd
		clock.Set(end.Add(-10 * store.TopicBatchSpacing)) // the wall clock stepped back
		return s, rec, clock, end
	}
	t.Run("one wait of the spacing, then the batch runs and its end replaces the future one", func(t *testing.T) {
		s, rec, clock, end := setup(t)
		stepped := clock.Now()
		st, err := tpBatch(ctx, s, store.TopicTxCleanup, tpEnsureIn(tpOwnerA))
		if err != nil || !st.Committed {
			t.Fatalf("batch: err %v, committed %v", err, st.Committed)
		}
		if want := []time.Duration{store.TopicBatchSpacing}; !slices.Equal(clock.Waits(), want) {
			t.Errorf("waits %v, want exactly the spacing %v (not until the future end %v plus the spacing)", clock.Waits(), want, end)
		}
		if want := stepped.Add(store.TopicBatchSpacing); !st.Began.Equal(want) || !st.SpacingEnd.Equal(want) {
			t.Errorf("began %v, recorded end %v, want %v", st.Began, st.SpacingEnd, want)
		}
		if got := tpSpacingMS(t, s.DB()); got != st.SpacingEnd.UnixMilli() {
			t.Errorf("recorded end %d, want the batch's own %d", got, st.SpacingEnd.UnixMilli())
		}
		if n := tpEarlyCount(rec.Records()); n != 1 {
			t.Errorf("%d early attempts, want 1", n)
		}
	})
	t.Run("an end exactly a millisecond ahead is a step: the spacing once", func(t *testing.T) {
		s, rec, clock, end := setup(t)
		clock.Set(end.Add(-time.Millisecond))
		if _, err := tpBatch(ctx, s, store.TopicTxCleanup, nil); err != nil {
			t.Fatalf("batch: %v", err)
		}
		if want := []time.Duration{store.TopicBatchSpacing}; !slices.Equal(clock.Waits(), want) {
			t.Errorf("waits %v, want exactly the spacing %v", clock.Waits(), want)
		}
		if n := tpEarlyCount(rec.Records()); n != 1 {
			t.Errorf("%d early attempts, want 1", n)
		}
	})
	t.Run("a newer end written meanwhile applies the rules afresh", func(t *testing.T) {
		s, _, clock, end := setup(t)
		newer := end.Add(store.TopicBatchSpacing)
		clock.onSleep = func(context.Context, time.Duration) {
			if _, err := s.DB().Exec(`UPDATE topic_batch_spacing SET last_end_ms = ? WHERE id = 1`, newer.UnixMilli()); err != nil {
				t.Errorf("write a newer end: %v", err)
			}
			clock.onSleep = nil
		}
		if _, err := tpBatch(ctx, s, store.TopicTxCleanup, nil); err != nil {
			t.Fatalf("batch: %v", err)
		}
		if want := []time.Duration{store.TopicBatchSpacing, store.TopicBatchSpacing}; !slices.Equal(clock.Waits(), want) {
			t.Errorf("waits %v, want the spacing again for the newer end", clock.Waits())
		}
	})
}

// A batch that commits within a millisecond records its end rounded up, so the
// next batch can begin before the recorded end without any clock step. That
// is an ordinary early attempt: it waits the exact remainder and compares the
// retry's own Began, instead of waiting a flat spacing and skipping the
// comparison, which would begin short of the spacing.
func TestTopicSpacing_RoundedUpEndIsNotAClockStep(t *testing.T) {
	ctx := context.Background()
	s, rec, clock := tpOpenTimed(t)
	clock.Advance(300 * time.Microsecond) // the first batch commits at a sub-millisecond time
	first := tpBatchOne(t, s, nil)
	if want := testkit.TopicStoreClockBase.Add(time.Millisecond); !first.SpacingEnd.Equal(want) {
		t.Fatalf("recorded end %v, want the real end rounded up to %v", first.SpacingEnd, want)
	}
	clock.Advance(500 * time.Microsecond) // 0.5 ms after the real end: before the recorded end
	began := clock.Now()

	second, err := tpBatch(ctx, s, store.TopicTxCleanup, nil)
	if err != nil || !second.Committed {
		t.Fatalf("second batch: err %v, committed %v", err, second.Committed)
	}
	if want := first.SpacingEnd.Add(store.TopicBatchSpacing).Sub(began); !slices.Equal(clock.Waits(), []time.Duration{want}) {
		t.Errorf("waits %v, want the exact remainder %v, not a flat %v", clock.Waits(), want, store.TopicBatchSpacing)
	}
	recs := rec.Records()
	if n := tpEarlyCount(recs); n != 1 {
		t.Errorf("%d early attempts, want 1", n)
	}
	if want := first.SpacingEnd.Add(store.TopicBatchSpacing); second.Began.Before(want) {
		t.Errorf("committed attempt began %v, short of the recorded end plus the spacing %v", second.Began, want)
	}
	if err := testkit.CheckTopicTxSpacing(recs); err != nil {
		t.Errorf("spacing check: %v", err)
	}
}

func TestTopicSpacing_SingleTransactionWritesAndSeedingAreNotSpaced(t *testing.T) {
	ctx := context.Background()
	s, rec, clock := tpOpenTimed(t)
	end := tpBatchOne(t, s, nil).SpacingEnd // the clock has not moved: a batch now would wait
	for _, kind := range []store.TopicTxKind{store.TopicTxSeeding, store.TopicTxVisibleCommit, store.TopicTxRelease} {
		st, err := tpBatch(ctx, s, kind, nil)
		if err != nil || !st.Committed || st.Batch || !st.SpacingEnd.IsZero() {
			t.Errorf("%s: err %v, committed %v, batch %v, spacing end %v", kind, err, st.Committed, st.Batch, st.SpacingEnd)
		}
	}
	tpEnsure(t, s, tpOwnerA)
	tpDistinct(t, s, tpOwnerA, tpKeyOne, 2)
	if w := clock.Waits(); len(w) != 0 || tpEarlyCount(rec.Records()) != 0 {
		t.Errorf("waits %v, %d early attempts, want none", w, tpEarlyCount(rec.Records()))
	}
	if got := tpSpacingMS(t, s.DB()); got != end.UnixMilli() {
		t.Errorf("recorded end %d, want %d untouched", got, end.UnixMilli())
	}
	// And seeding does not start a spacing of its own.
	s2, _, clock2 := tpOpenTimed(t)
	tpEnsure(t, s2, tpOwnerA)
	tpBatchOne(t, s2, nil)
	if w := clock2.Waits(); len(w) != 0 {
		t.Errorf("a batch after seeding waited %v", w)
	}
}

func TestTopicSpacing_OwnersShareOneSpacing(t *testing.T) {
	s, _, clock := tpOpenTimed(t)
	tpBatchOne(t, s, tpEnsureIn(tpOwnerA))
	tpBatchOne(t, s, tpEnsureIn(tpOwnerB))
	if want := []time.Duration{store.TopicBatchSpacing}; !slices.Equal(clock.Waits(), want) {
		t.Errorf("a second owner's batch waited %v, want %v", clock.Waits(), want)
	}
}

func TestTopicSpacing_CancellationDuringTheWaitChangesNothing(t *testing.T) {
	s, rec, clock := tpOpenTimed(t)
	end := tpBatchOne(t, s, nil).SpacingEnd
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	clock.onSleep = func(context.Context, time.Duration) { cancel() }
	ran := false
	st, err := tpBatch(ctx, s, store.TopicTxCleanup, func(x *store.TopicTx) error {
		ran = true
		return tpEnsureIn(tpOwnerA)(x)
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err %v, want context.Canceled", err)
	}
	if ran || st.Committed || !st.EarlyAttempt {
		t.Errorf("body ran %v, committed %v, early attempt %v: want the early attempt only", ran, st.Committed, st.EarlyAttempt)
	}
	if got := tpSpacingMS(t, s.DB()); got != end.UnixMilli() {
		t.Errorf("recorded end %d, want %d untouched", got, end.UnixMilli())
	}
	if n := tpInt(t, s.DB(), `SELECT COUNT(*) FROM topic_owners`); n != 0 {
		t.Errorf("%d owners after the cancelled batch", n)
	}
	if got := rec.Records(); len(got) != 2 || !got[1].EarlyAttempt {
		t.Errorf("records %+v, want the first batch and the early attempt", got)
	}
}

func TestTopicSpacing_TwoHandlesKeepTheSpacingOnTheWallClock(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tx.log")
	t.Setenv(store.TopicTxLogEnvVar, path)
	dir := t.TempDir()
	type handle struct {
		s     *store.Store
		rec   *testkit.TopicTxRecorder
		owner string
	}
	var hs []handle
	for _, owner := range []string{tpOwnerA, tpOwnerB} {
		s, rec := tpOpenIn(t, dir) // the real clock and the real wait
		hs = append(hs, handle{s, rec, owner})
	}
	// Each round runs one batch on each handle together and finishes before
	// the next, so the two batches of a round are adjacent in the merged
	// record and come from different handles.
	const rounds = 2
	for range rounds {
		errs := make([]error, len(hs))
		var wg sync.WaitGroup
		for i, h := range hs {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, errs[i] = tpBatch(context.Background(), h.s, store.TopicTxCleanup, tpEnsureIn(h.owner))
			}()
		}
		wg.Wait()
		for i, err := range errs {
			if err != nil {
				t.Fatalf("handle %d batch: %v", i, err)
			}
		}
	}
	merged, err := testkit.ReadTopicTxLog(path)
	if err != nil {
		t.Fatalf("read the merged record: %v", err)
	}
	if err := testkit.CheckTopicTxSpacing(merged); err != nil {
		t.Errorf("spacing check on the merged record: %v", err)
	}
	for i, r := range merged {
		if r.LockHold > r.Ended.Sub(r.Began) {
			t.Errorf("record %d: lock hold %v exceeds the wall-clock span %v", i, r.LockHold, r.Ended.Sub(r.Began))
		}
	}
	owner := map[int64]int{} // began (unix nanoseconds) to handle index
	for i, h := range hs {
		for _, r := range h.rec.Records() {
			owner[r.Began.UnixNano()] = i
		}
	}
	var committed []int
	for _, r := range testkit.SortTopicTxByBegin(merged) {
		if r.Batch && r.Committed && !r.EarlyAttempt {
			committed = append(committed, owner[r.Began.UnixNano()])
		}
	}
	if len(committed) != rounds*len(hs) {
		t.Fatalf("%d committed batches in the merged record, want %d", len(committed), rounds*len(hs))
	}
	crossed := false
	for i := 1; i < len(committed); i++ {
		crossed = crossed || committed[i] != committed[i-1]
	}
	if !crossed {
		t.Error("no two consecutive batches came from different handles")
	}
}

// ---------------------------------------------------------------------
// The busy-handler version pin
// ---------------------------------------------------------------------

func TestTopicBusyHandler_VersionPin(t *testing.T) {
	// A test binary carries no module list, so the linked versions are the
	// ones go.mod requires (the build has no vendor directory and no replace).
	raw, err := os.ReadFile(filepath.Join("..", "..", "go.mod"))
	if err != nil {
		t.Fatalf("read go.mod: %v", err)
	}
	have, replaced := map[string]string{}, map[string]bool{}
	for _, line := range strings.Split(string(raw), "\n") {
		f := strings.Fields(strings.SplitN(line, "//", 2)[0])
		switch {
		case len(f) > 1 && f[0] == "replace":
			replaced[f[1]] = true
		case len(f) == 3 && f[0] == "require":
			have[f[1]] = f[2]
		case len(f) == 2:
			have[f[0]] = f[1]
		}
	}
	for _, pin := range []struct{ module, version string }{
		{testkit.TopicBusyHandlerRuntimeModule, testkit.TopicBusyHandlerRuntimeVersion},
		{testkit.TopicBusyHandlerBindingsModule, testkit.TopicBusyHandlerBindingsVer},
	} {
		if got := have[pin.module]; got != pin.version || replaced[pin.module] {
			t.Errorf("Topic batch spacing: %s is %q (replaced %v), not %q. The 150 ms batch spacing rests on the busy handler of that build re-polling a waiting writer at least every 100 ms, which was verified only there: re-verify the re-poll interval (the verified behaviour and measurements), then update the pin in testkit/topic_txlog.go",
				pin.module, got, replaced[pin.module], pin.version)
		}
	}
}

// ---------------------------------------------------------------------
// The single-transaction add (topic_add.go, topic_live.go)
// ---------------------------------------------------------------------

// tpFactsLog is a check callback that records the facts it is given and
// proceeds, or refuses when refuse is set.
type tpFactsLog struct {
	refuse bool
	got    []store.TopicAddFacts
}

func (l *tpFactsLog) check(f store.TopicAddFacts) bool {
	l.got = append(l.got, f)
	return !l.refuse
}

func tpAddReq(owner string, key store.TopicSeedKey, vals [][]byte) store.TopicAddRequest {
	return store.TopicAddRequest{Owner: owner, Key: store.TopicAddKey(key), Values: vals}
}

// tpAdd runs one add that must commit, with no check.
func tpAdd(t *testing.T, s *store.Store, owner string, key store.TopicSeedKey, vals [][]byte) store.TopicAddResult {
	t.Helper()
	res, err := s.AddTopicValues(context.Background(), tpAddReq(owner, key, vals), nil)
	if err != nil {
		t.Fatalf("add: %v", err)
	}
	return res
}

// tpDBState is a count of everything an add can write, to compare before
// and after a call that must change nothing.
type tpDBState struct {
	Owners, Topics, Keys, Values, Stages, IndexTables int64
	KeyVersion, ValueSeq, TopicSums, OwnerSums        int64
}

func tpState(t *testing.T, db *sql.DB) tpDBState {
	t.Helper()
	return tpDBState{
		Owners:      tpInt(t, db, `SELECT COUNT(*) FROM topic_owners`),
		Topics:      tpInt(t, db, `SELECT COUNT(*) FROM topics`),
		Keys:        tpInt(t, db, `SELECT COUNT(*) FROM topic_keys`),
		Values:      tpInt(t, db, `SELECT COUNT(*) FROM topic_values`),
		Stages:      tpInt(t, db, `SELECT COUNT(*) FROM topic_stages`),
		IndexTables: int64(len(tpIndexTables(t, db))),
		KeyVersion:  tpInt(t, db, `SELECT last_value FROM topic_key_version_counter WHERE id = 1`),
		ValueSeq:    tpInt(t, db, `SELECT COALESCE(MAX(seq), 0) FROM sqlite_sequence WHERE name = 'topic_values'`),
		TopicSums:   tpInt(t, db, `SELECT COALESCE(SUM(position_counter + live_values + live_bytes + key_version), 0) FROM topics`),
		OwnerSums: tpInt(t, db, `SELECT COALESCE(SUM(topics_used + values_used + bytes_used + topic_counter), 0)
			FROM topic_owners`),
	}
}

func tpBytesOf(vals [][]byte) int64 {
	var n int64
	for _, v := range vals {
		n += int64(len(v))
	}
	return n
}

const tpNoPending = `vector_model IS NULL AND vector_key_version IS NULL AND failed = 0 AND charged_failures = 0
	AND failed_retries = 0 AND retry_due_ms IS NULL AND first_outcome_phase IS NULL AND latest_attempt_phase IS NULL
	AND staged_by IS NULL AND removed = 0 AND collapsed = 0`

// TestTopicAdd_CreatesOwnerTopicKeyAndValues: an add for an owner with no
// record and a key no Topic has creates, in one visible commit, the owner
// record with its two indexes, the Topic, its key row (the written form
// byte for byte) and key document, and every value in call order with its
// hash, its value-index row and its pending embedding state; the owner's
// usage and the Topic's counts match the rows; the call never embeds.
func TestTopicAdd_CreatesOwnerTopicKeyAndValues(t *testing.T) {
	s, rec := tpOpenRecorded(t)
	db := s.DB()
	vals := append(testkit.TopicStoreValues(2, testkit.TopicStoreValueMinSize), []byte(testkit.TopicStoreValueDiacritic))
	var facts tpFactsLog
	res, err := s.AddTopicValues(context.Background(), tpAddReq(tpOwnerA, tpKeyOne, vals), facts.check)
	if err != nil {
		t.Fatalf("add: %v", err)
	}
	if !res.Created || !slices.Equal(res.Present, []bool{false, false, false}) {
		t.Errorf("result = created %v, present %v, want created and nothing present", res.Created, res.Present)
	}
	wantFacts := store.TopicAddFacts{Created: true, TopicKeySize: int64(len(tpKeyOne.Written)), NewValues: []int{0, 1, 2}}
	if !reflect.DeepEqual(facts.got, []store.TopicAddFacts{wantFacts}) {
		t.Errorf("check facts = %+v, want %+v", facts.got, wantFacts)
	}

	// The transaction: one visible commit, one set statement per table.
	tx := res.Tx
	if tx.Kind != store.TopicTxVisibleCommit || !tx.VisibleCommit || tx.Batch || !tx.Committed {
		t.Errorf("record = kind %q, visible %v, batch %v, committed %v", tx.Kind, tx.VisibleCommit, tx.Batch, tx.Committed)
	}
	for _, table := range []store.TopicTable{store.TopicTableValues, store.TopicTableValueIndex, store.TopicTableKeyIndex} {
		if n := tx.StatementCount(table); n != 1 {
			t.Errorf("%s statements = %d, want 1", table, n)
		}
	}
	if tx.BudgetRows() != int64(2*len(vals)) {
		t.Errorf("budgeted rows = %d, want %d (a value and its index row each)", tx.BudgetRows(), 2*len(vals))
	}
	if recs := rec.Records(); len(recs) != 1 || recs[0].Kind != store.TopicTxVisibleCommit {
		t.Errorf("recorded transactions = %+v, want the one visible commit", recs)
	}

	// The owner record and its indexes.
	ownerID := tpOwnerID(t, s, tpOwnerA)
	if n := len(tpIndexTables(t, db)); n != 2 {
		t.Errorf("per-owner index tables = %d, want 2", n)
	}
	valueIdx, keyIdx := store.TopicIndexNames(ownerID)

	// The Topic and its key.
	topic := tpTopicID(t, s, tpOwnerA, tpKeyOne)
	var state string
	var number, version, counter, live, liveBytes int64
	if err := db.QueryRow(`SELECT state, topic_number, key_version, position_counter, live_values, live_bytes
		FROM topics WHERE topic_id = ?`, topic).Scan(&state, &number, &version, &counter, &live, &liveBytes); err != nil {
		t.Fatalf("read the Topic: %v", err)
	}
	if state != "live" || number != 1 || counter != int64(len(vals)) || live != int64(len(vals)) || liveBytes != tpBytesOf(vals) {
		t.Errorf("Topic = state %q, number %d, counter %d, live %d, bytes %d", state, number, counter, live, liveBytes)
	}
	if want := tpInt(t, db, `SELECT last_value FROM topic_key_version_counter WHERE id = 1`); version != want {
		t.Errorf("Topic key version = %d, want the counter's %d", version, want)
	}
	var written, folded string
	var place, keyBytes int64
	if err := db.QueryRow(`SELECT written, folded, place, key_bytes FROM topic_keys WHERE topic_id = ?`, topic).
		Scan(&written, &folded, &place, &keyBytes); err != nil {
		t.Fatalf("read the key row: %v", err)
	}
	if written != tpKeyOne.Written || folded != tpKeyOne.Folded || place != 0 || keyBytes != int64(len(tpKeyOne.Written)) {
		t.Errorf("key row = (%q, %q, place %d, %d bytes), want the written form byte for byte at place 0", written, folded, place, keyBytes)
	}
	firstWord := strings.Fields(tpKeyOne.Written)[0]
	if got := tpInt(t, db, `SELECT rowid FROM `+keyIdx+` WHERE `+keyIdx+` MATCH ?`, firstWord); got != topic {
		t.Errorf("key document found as row %d, want the Topic's %d", got, topic)
	}

	// The values: call order, exact bytes, hashes, pending state, index rows.
	rows := tpValueRows(t, db, topic)
	if len(rows) != len(vals) {
		t.Fatalf("value rows = %d, want %d", len(rows), len(vals))
	}
	for i, r := range rows {
		if r.Position != int64(i) || !bytes.Equal(r.Bytes, vals[i]) || r.Length != int64(len(vals[i])) || r.Hash != store.TopicValueHash(vals[i]) {
			t.Errorf("value %d row = %+v, want its position, bytes, length and hash", i, r)
		}
		if got := tpInt(t, db, `SELECT COUNT(*) FROM `+valueIdx+` WHERE rowid = ? AND text = ?`, r.Number, string(vals[i])); got != 1 {
			t.Errorf("value %d has %d index rows under its number, want 1", i, got)
		}
	}
	if got := tpInt(t, db, `SELECT COUNT(*) FROM topic_values WHERE topic_id = ? AND `+tpNoPending, topic); got != int64(len(vals)) {
		t.Errorf("%d of %d values are in the pending embedding state", got, len(vals))
	}
	if got := tpInt(t, db, `SELECT rowid FROM `+valueIdx+` WHERE `+valueIdx+` MATCH ?`, testkit.TopicStoreValueDiacriticQuery); got != rows[2].Number {
		t.Errorf("an unaccented query found value number %d, want the diacritic value's %d", got, rows[2].Number)
	}
	if n := tpVectorCount(t, db); n != 0 {
		t.Errorf("%d vectors after an add, want none: it never embeds", n)
	}

	// Usage and counts.
	tpCheckCounters(t, s, tpOwnerA)
	u, err := s.TopicUsage(context.Background(), tpOwnerA)
	if want := (store.TopicUsage{TopicsUsed: 1, ValuesUsed: int64(len(vals)), BytesUsed: tpBytesOf(vals) + int64(len(tpKeyOne.Written))}); err != nil || u != want {
		t.Errorf("usage = (%+v, %v), want %+v", u, err, want)
	}
}

// TestTopicAdd_ExistingTopicByAnyFoldEqualKey: an add under a key that
// folds to a live Topic's adds to that Topic: no second Topic, the display
// key never rewritten, positions continuing from the counter, values
// already live reported present and not written, the Topic's key size (not
// the call's spelling) in the facts and the owner's usage advancing by the
// new values alone; an add of only present values writes nothing.
func TestTopicAdd_ExistingTopicByAnyFoldEqualKey(t *testing.T) {
	s := tpOpen(t)
	db := s.DB()
	all := testkit.TopicStoreValues(5, testkit.TopicStoreValueMinSize)
	first := tpAdd(t, s, tpOwnerA, tpKeyOne, all[:3])
	topic := tpTopicID(t, s, tpOwnerA, tpKeyOne)
	oldNumbers := tpValueRows(t, db, topic)
	before := tpState(t, db)
	usageBefore, _ := s.TopicUsage(context.Background(), tpOwnerA)

	other := store.TopicSeedKey{Written: testkit.TopicKeyPlaceholderUpper, Folded: tpKeyOne.Folded}
	var facts tpFactsLog
	res, err := s.AddTopicValues(context.Background(), tpAddReq(tpOwnerA, other, [][]byte{all[1], all[3], all[4]}), facts.check)
	if err != nil {
		t.Fatalf("add: %v", err)
	}
	if res.Created || !slices.Equal(res.Present, []bool{true, false, false}) {
		t.Errorf("result = created %v, present %v, want existing with the first present", res.Created, res.Present)
	}
	wantFacts := store.TopicAddFacts{TopicKeySize: int64(len(tpKeyOne.Written)), NewValues: []int{1, 2}, Usage: usageBefore}
	if !reflect.DeepEqual(facts.got, []store.TopicAddFacts{wantFacts}) {
		t.Errorf("check facts = %+v, want %+v", facts.got, wantFacts)
	}
	if first.Tx.Kind != res.Tx.Kind {
		t.Errorf("kinds differ: %q and %q", first.Tx.Kind, res.Tx.Kind)
	}
	if got := tpInt(t, db, `SELECT COUNT(*) FROM topics`); got != 1 {
		t.Errorf("Topics = %d, want the one", got)
	}
	if got := tpStrings(t, db, `SELECT written FROM topic_keys WHERE topic_id = ?`, topic); !slices.Equal(got, []string{tpKeyOne.Written}) {
		t.Errorf("key rows = %q, want the display key only, unchanged", got)
	}
	rows := tpValueRows(t, db, topic)
	if len(rows) != 5 {
		t.Fatalf("value rows = %d, want 5", len(rows))
	}
	for i, r := range rows {
		if r.Position != int64(i) || !bytes.Equal(r.Bytes, all[i]) {
			t.Errorf("row %d = position %d, bytes %q, want position %d holding value %d", i, r.Position, r.Bytes, i, i)
		}
		if i >= 3 && r.Number <= oldNumbers[2].Number {
			t.Errorf("new value number %d does not follow the existing %d", r.Number, oldNumbers[2].Number)
		}
	}
	tpCheckCounters(t, s, tpOwnerA)
	usage, _ := s.TopicUsage(context.Background(), tpOwnerA)
	if want := (store.TopicUsage{TopicsUsed: 1, ValuesUsed: 5, BytesUsed: tpBytesOf(all) + int64(len(tpKeyOne.Written))}); usage != want {
		t.Errorf("usage = %+v, want %+v (no key bytes added)", usage, want)
	}

	// Only present values: nothing written, and the check sees no new value.
	after := tpState(t, db)
	var again tpFactsLog
	res, err = s.AddTopicValues(context.Background(), tpAddReq(tpOwnerA, other, [][]byte{all[0], all[4]}), again.check)
	if err != nil || !slices.Equal(res.Present, []bool{true, true}) || res.Created {
		t.Fatalf("add of present values = (%+v, %v), want both present", res, err)
	}
	if len(again.got) != 1 || len(again.got[0].NewValues) != 0 {
		t.Errorf("check facts = %+v, want one call with no new value", again.got)
	}
	if !res.Tx.Committed || res.Tx.BudgetRows() != 0 || res.Tx.StatementCount(store.TopicTableValues) != 0 {
		t.Errorf("record of an add of present values = %+v, want an empty commit", res.Tx)
	}
	if got := tpState(t, db); got != after || before == after {
		t.Errorf("state after an add of only present values = %+v, want %+v unchanged (and unlike %+v)", got, after, before)
	}
}

// TestTopicAdd_TopicKeySizeCountsEveryKey: for a Topic with more than one
// key, an add under any of them reports the Topic's whole key size: every
// key's bytes plus one per key after the first.
func TestTopicAdd_TopicKeySizeCountsEveryKey(t *testing.T) {
	s := tpOpen(t)
	vals := testkit.TopicStoreValues(3, testkit.TopicStoreValueMinSize)
	if _, err := s.TestOnlySeedTopicValues(context.Background(), store.TopicSeed{
		Owner: tpOwnerA, Keys: []store.TopicSeedKey{tpKeyOne, tpKeyTwo}, Values: tpSeedValues(vals[:1])}); err != nil {
		t.Fatalf("seed a Topic with two keys: %v", err)
	}
	wantSize := int64(len(tpKeyOne.Written) + len(tpKeyTwo.Written) + 1)
	for i, key := range []store.TopicSeedKey{tpKeyOne, tpKeyTwo} {
		var facts tpFactsLog
		res, err := s.AddTopicValues(context.Background(), tpAddReq(tpOwnerA, key, [][]byte{vals[1+i]}), facts.check)
		if err != nil || res.Created {
			t.Fatalf("add under %q = (%+v, %v), want the existing Topic", key.Written, res, err)
		}
		if len(facts.got) != 1 || facts.got[0].TopicKeySize != wantSize {
			t.Errorf("add under %q: facts %+v, want key size %d", key.Written, facts.got, wantSize)
		}
	}
	if got := tpInt(t, s.DB(), `SELECT COUNT(*) FROM topics`); got != 1 {
		t.Errorf("Topics = %d, want 1", got)
	}
}

// TestTopicAdd_RefusalRollsBackEverything: when the check refuses, the
// call returns ErrTopicAddRefused having changed nothing: for an add that
// would create, no owner record, index, Topic, key, value, key version or
// value number; for an add to an existing Topic, no row and no counter.
func TestTopicAdd_RefusalRollsBackEverything(t *testing.T) {
	s := tpOpen(t)
	db := s.DB()
	vals := testkit.TopicStoreValues(4, testkit.TopicStoreValueMinSize)
	zero := tpState(t, db)

	refuse := tpFactsLog{refuse: true}
	res, err := s.AddTopicValues(context.Background(), tpAddReq(tpOwnerA, tpKeyOne, vals[:2]), refuse.check)
	if !errors.Is(err, store.ErrTopicAddRefused) {
		t.Fatalf("refused create err = %v, want ErrTopicAddRefused", err)
	}
	if res.Tx.Committed || res.Tx.Kind != store.TopicTxVisibleCommit {
		t.Errorf("record of the refusal = %+v, want a rolled-back visible commit", res.Tx)
	}
	if got := tpState(t, db); got != zero {
		t.Errorf("state after a refused create = %+v, want %+v", got, zero)
	}
	if _, found, err := s.LookupTopicOwner(context.Background(), tpOwnerA); found || err != nil {
		t.Errorf("owner record after a refused create: found %v, err %v", found, err)
	}

	tpAdd(t, s, tpOwnerA, tpKeyOne, vals[:2])
	before := tpState(t, db)
	if _, err := s.AddTopicValues(context.Background(), tpAddReq(tpOwnerA, tpKeyOne, vals[2:]), refuse.check); !errors.Is(err, store.ErrTopicAddRefused) {
		t.Fatalf("refused extension err = %v, want ErrTopicAddRefused", err)
	}
	if got := tpState(t, db); got != before {
		t.Errorf("state after a refused extension = %+v, want %+v", got, before)
	}
	// Another owner's create is refused the same way and leaves the first owner alone.
	if _, err := s.AddTopicValues(context.Background(), tpAddReq(tpOwnerB, tpKeyOne, vals), refuse.check); !errors.Is(err, store.ErrTopicAddRefused) {
		t.Fatalf("second owner refused err = %v", err)
	}
	if got := tpState(t, db); got != before {
		t.Errorf("state after another owner's refused create = %+v, want %+v", got, before)
	}
	tpCheckCounters(t, s, tpOwnerA)
}

// TestTopicAdd_LivenessDecidesPresence: a value is present when it is live
// by the one liveness definition: a visibly removed or collapsed
// value, and one staged by a stage that is not published, is not present
// and is stored again at a new position; a value a still-staging stage
// marks removed, and one a published stage staged, is.
func TestTopicAdd_LivenessDecidesPresence(t *testing.T) {
	s := tpOpen(t)
	db := s.DB()
	vals := testkit.TopicStoreValues(5, testkit.TopicStoreValueMinSize)
	tpAdd(t, s, tpOwnerA, tpKeyOne, vals)
	topic, owner := tpTopicID(t, s, tpOwnerA, tpKeyOne), tpOwnerID(t, s, tpOwnerA)
	stage := func(state store.TopicStageState) int64 {
		res, err := db.Exec(`INSERT INTO topic_stages (owner_id, kind, state) VALUES (?, 'add', ?)`, owner, string(state))
		if err != nil {
			t.Fatalf("insert a stage: %v", err)
		}
		id, _ := res.LastInsertId()
		return id
	}
	mark := func(position int, set string, args ...any) {
		t.Helper()
		if _, err := db.Exec(`UPDATE topic_values SET `+set+` WHERE topic_id = ? AND position = ?`, append(args, topic, position)...); err != nil {
			t.Fatalf("mark position %d: %v", position, err)
		}
	}
	mark(0, `removed = 1`)
	mark(1, `removed = 1, removed_by = ?`, stage(store.TopicStageStaging))
	mark(2, `collapsed = 1`)
	mark(3, `staged_by = ?`, stage(store.TopicStagePublished))
	mark(4, `staged_by = ?`, stage(store.TopicStageAbandoned))

	res := tpAdd(t, s, tpOwnerA, tpKeyOne, vals)
	if want := []bool{false, true, false, true, false}; !slices.Equal(res.Present, want) {
		t.Fatalf("present = %v, want %v", res.Present, want)
	}
	rows := tpValueRows(t, db, topic)
	if len(rows) != 8 {
		t.Fatalf("value rows = %d, want the five and three stored again", len(rows))
	}
	for i, from := range []int{0, 2, 4} {
		if r := rows[5+i]; r.Position != int64(5+i) || !bytes.Equal(r.Bytes, vals[from]) {
			t.Errorf("stored-again row %d = position %d, bytes %q, want value %d at position %d", i, r.Position, r.Bytes, from, 5+i)
		}
	}
}

// TestTopicAdd_OwnerAndTopicScoping: an owner's add reads and writes only
// its own rows (the same key and values under another owner make another
// Topic and are not present there), and a value is present only in the
// Topic the add resolved, not in another Topic of the same owner.
func TestTopicAdd_OwnerAndTopicScoping(t *testing.T) {
	s := tpOpen(t)
	db := s.DB()
	vals := testkit.TopicStoreValues(3, testkit.TopicStoreValueMinSize)
	tpAdd(t, s, tpOwnerA, tpKeyOne, vals)
	usageA, _ := s.TopicUsage(context.Background(), tpOwnerA)

	res := tpAdd(t, s, tpOwnerB, tpKeyOne, vals)
	if !res.Created || !slices.Equal(res.Present, []bool{false, false, false}) {
		t.Errorf("same key and values under another owner: created %v, present %v, want a new Topic with nothing present", res.Created, res.Present)
	}
	if got, again := tpInt(t, db, `SELECT COUNT(*) FROM topic_owners`), tpInt(t, db, `SELECT COUNT(*) FROM topics`); got != 2 || again != 2 {
		t.Errorf("owners %d, Topics %d, want 2 and 2", got, again)
	}
	if n := len(tpIndexTables(t, db)); n != 4 {
		t.Errorf("per-owner index tables = %d, want a pair for each of two owners", n)
	}
	if got, _ := s.TopicUsage(context.Background(), tpOwnerA); got != usageA {
		t.Errorf("owner A's usage = %+v after owner B's add, want %+v", got, usageA)
	}

	// Another Topic of the same owner does not see the first's values.
	other := tpAdd(t, s, tpOwnerA, tpKeyTwo, vals[:1])
	if !other.Created || other.Present[0] {
		t.Errorf("same value under another Topic: created %v, present %v, want a new Topic with nothing present", other.Created, other.Present)
	}
	tpCheckCounters(t, s, tpOwnerA)
	tpCheckCounters(t, s, tpOwnerB)
}

// TestTopicAdd_InlineLimit: exactly TopicInlineAddValues distinct values
// commit in one visible commit within the row budget, with one set statement
// per table; one more is refused before any transaction begins, and nothing
// is created.
func TestTopicAdd_InlineLimit(t *testing.T) {
	t.Run("exactly the inline limit commits within the budget", func(t *testing.T) {
		s, rec := tpOpenRecorded(t)
		vals := testkit.TopicStoreValues(store.TopicInlineAddValues, testkit.TopicStoreValueMinSize)
		res := tpAdd(t, s, tpOwnerA, tpKeyOne, vals)
		if res.Tx.BudgetRows() != store.TopicRowBudget {
			t.Errorf("budgeted rows = %d, want exactly the budget %d", res.Tx.BudgetRows(), store.TopicRowBudget)
		}
		if res.Tx.StatementCount(store.TopicTableValues) != 1 || res.Tx.StatementCount(store.TopicTableValueIndex) != 1 {
			t.Errorf("statements on values %d, value index %d, want one each",
				res.Tx.StatementCount(store.TopicTableValues), res.Tx.StatementCount(store.TopicTableValueIndex))
		}
		tpCheckCounters(t, s, tpOwnerA)
		if recs := rec.Records(); len(recs) != 1 {
			t.Errorf("recorded transactions = %d, want 1", len(recs))
		}
	})
	t.Run("one more is refused before a transaction", func(t *testing.T) {
		s, rec := tpOpenRecorded(t)
		vals := testkit.TopicStoreValues(store.TopicInlineAddValues+1, testkit.TopicStoreValueMinSize)
		var facts tpFactsLog
		_, err := s.AddTopicValues(context.Background(), tpAddReq(tpOwnerA, tpKeyOne, vals), facts.check)
		if !errors.Is(err, store.ErrTopicAddTooManyValues) {
			t.Fatalf("err = %v, want ErrTopicAddTooManyValues", err)
		}
		if len(facts.got) != 0 || len(rec.Records()) != 0 {
			t.Errorf("check calls %d, transactions %d, want none of either", len(facts.got), len(rec.Records()))
		}
		if got := tpState(t, s.DB()); got != (tpDBState{}) {
			t.Errorf("state after the refusal = %+v, want empty", got)
		}
	})
}

// TestTopicAdd_ReadBoundMustStage: a by-bytes lookup whose reads would pass
// the read bound rolls the transaction back, changes nothing and returns
// ErrTopicMustStage; one at exactly the bound still commits.
func TestTopicAdd_ReadBoundMustStage(t *testing.T) {
	value := []byte(testkit.TopicAddValueFirst)
	t.Run("exactly the bound commits", func(t *testing.T) {
		s := tpOpen(t)
		testkit.SeedTopicReadBoundBucket(t, s, tpOwnerA, tpKeyOne, value, 0)
		res, err := s.AddTopicValues(context.Background(), tpAddReq(tpOwnerA, tpKeyOne, [][]byte{value}), nil)
		if err != nil || !slices.Equal(res.Present, []bool{true}) {
			t.Fatalf("add at the bound = (%+v, %v), want the value present", res, err)
		}
		if res.Tx.ValueRowsRead != store.TopicValueReadBound {
			t.Errorf("read %d entries, want exactly the bound %d", res.Tx.ValueRowsRead, store.TopicValueReadBound)
		}
	})
	t.Run("one past the bound must stage", func(t *testing.T) {
		s := tpOpen(t)
		testkit.SeedTopicReadBoundBucket(t, s, tpOwnerA, tpKeyOne, value, 1)
		before := tpState(t, s.DB())
		var facts tpFactsLog
		res, err := s.AddTopicValues(context.Background(), tpAddReq(tpOwnerA, tpKeyOne, [][]byte{value, []byte(testkit.TopicAddValueSecond)}), facts.check)
		if !errors.Is(err, store.ErrTopicMustStage) {
			t.Fatalf("err = %v, want ErrTopicMustStage", err)
		}
		if len(facts.got) != 0 || res.Tx.Committed {
			t.Errorf("check calls %d, committed %v, want the check never run and a rollback", len(facts.got), res.Tx.Committed)
		}
		if got := tpState(t, s.DB()); got != before {
			t.Errorf("state after the read-bound rollback = %+v, want %+v", got, before)
		}
	})
}

// TestTopicAdd_MalformedRequestsAreProgrammerErrors: a request no core
// caller builds is refused before any transaction, writes nothing and holds
// no key, value or owner byte in its error.
func TestTopicAdd_MalformedRequestsAreProgrammerErrors(t *testing.T) {
	value := []byte(testkit.TopicAddValueFirst)
	good := store.TopicAddRequest{Owner: tpOwnerA, Key: store.TopicAddKey(tpKeyOne), Values: [][]byte{value}}
	cases := []struct {
		name string
		edit func(r *store.TopicAddRequest)
	}{
		{"no owner", func(r *store.TopicAddRequest) { r.Owner = "" }},
		{"no written key", func(r *store.TopicAddRequest) { r.Key.Written = "" }},
		{"no folded key", func(r *store.TopicAddRequest) { r.Key.Folded = "" }},
		{"no values", func(r *store.TopicAddRequest) { r.Values = nil }},
		{"an empty value", func(r *store.TopicAddRequest) { r.Values = [][]byte{value, {}} }},
		{"a value holding U+0000", func(r *store.TopicAddRequest) { r.Values = [][]byte{append([]byte("a"), 0)} }},
		{"a repeated value", func(r *store.TopicAddRequest) { r.Values = [][]byte{value, value} }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s, rec := tpOpenRecorded(t)
			req := good
			c.edit(&req)
			_, err := s.AddTopicValues(context.Background(), req, nil)
			if err == nil || errors.Is(err, store.ErrTopicAddRefused) {
				t.Fatalf("err = %v, want a refusal of the request itself", err)
			}
			if len(rec.Records()) != 0 || tpState(t, s.DB()) != (tpDBState{}) {
				t.Errorf("a malformed request began a transaction or wrote")
			}
			for _, secret := range []string{string(value), tpKeyOne.Written, tpOwnerA} {
				if strings.Contains(err.Error(), secret) {
					t.Errorf("the error text holds a submitted byte string")
				}
			}
		})
	}
}

// TestTopicAdd_FailuresChangeNothing: a cancelled context, and a write
// lock another connection holds past the caller's deadline, fail the call
// without writing and without Topic bytes in the error text.
func TestTopicAdd_FailuresChangeNothing(t *testing.T) {
	vals := testkit.TopicStoreValues(2, testkit.TopicStoreValueMinSize)
	check := func(t *testing.T, s *store.Store, err error) {
		t.Helper()
		if err == nil || errors.Is(err, store.ErrTopicAddRefused) || errors.Is(err, store.ErrTopicMustStage) {
			t.Fatalf("err = %v, want a database failure", err)
		}
		for _, secret := range []string{string(vals[0]), tpKeyOne.Written, tpOwnerA} {
			if strings.Contains(err.Error(), secret) {
				t.Errorf("the error text holds a submitted byte string")
			}
		}
		if _, found, _ := s.LookupTopicOwner(context.Background(), tpOwnerA); found {
			t.Errorf("an owner record exists after a failed add")
		}
		if got := tpState(t, s.DB()); got != (tpDBState{}) {
			t.Errorf("state after a failed add = %+v, want empty", got)
		}
	}
	t.Run("cancelled context", func(t *testing.T) {
		s := tpOpen(t)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := s.AddTopicValues(ctx, tpAddReq(tpOwnerA, tpKeyOne, vals), nil)
		check(t, s, err)
	})
	t.Run("write lock held past the deadline", func(t *testing.T) {
		dir := t.TempDir()
		s, _ := tpOpenIn(t, dir)
		testkit.HoldStoreWriteLock(t, dir)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err := s.AddTopicValues(ctx, tpAddReq(tpOwnerA, tpKeyOne, vals), nil)
		check(t, s, err)
	})
}

// TestTopicAdd_TwoHandlesCreateOneTopic: two handles adding under one new
// key at once serialize on the write lock: exactly one call creates the
// Topic and the other adds to it, seeing the first's usage in its checks;
// positions are disjoint and the counters match the rows.
func TestTopicAdd_TwoHandlesCreateOneTopic(t *testing.T) {
	dir := t.TempDir()
	s1, _ := tpOpenIn(t, dir)
	s2, _ := tpOpenIn(t, dir)
	all := testkit.TopicStoreValues(10, testkit.TopicStoreValueMinSize)
	type outcome struct {
		res   store.TopicAddResult
		err   error
		facts tpFactsLog
	}
	out := make([]*outcome, 2)
	var wg sync.WaitGroup
	for i, s := range []*store.Store{s1, s2} {
		out[i] = &outcome{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			out[i].res, out[i].err = s.AddTopicValues(context.Background(),
				tpAddReq(tpOwnerA, tpKeyOne, all[i*5:i*5+5]), out[i].facts.check)
		}()
	}
	wg.Wait()
	created := 0
	for i, o := range out {
		if o.err != nil || len(o.facts.got) != 1 {
			t.Fatalf("call %d: err %v, %d check calls", i, o.err, len(o.facts.got))
		}
		if o.res.Created {
			created++
			if o.facts.got[0].Usage.ValuesUsed != 0 {
				t.Errorf("the creating call saw %d values already used", o.facts.got[0].Usage.ValuesUsed)
			}
		} else if o.facts.got[0].Usage.ValuesUsed != 5 || o.facts.got[0].Created {
			t.Errorf("the second call's facts = %+v, want the first call's five values and an existing Topic", o.facts.got[0])
		}
	}
	if created != 1 {
		t.Errorf("%d calls created the Topic, want exactly 1", created)
	}
	db := s1.DB()
	if got := tpInt(t, db, `SELECT COUNT(*) FROM topics`); got != 1 {
		t.Errorf("Topics = %d, want 1", got)
	}
	if rows := tpValueRows(t, db, tpTopicID(t, s1, tpOwnerA, tpKeyOne)); len(rows) != 10 {
		t.Errorf("value rows = %d, want the ten at positions 0 to 9", len(rows))
	}
	tpCheckCounters(t, s1, tpOwnerA)
}

// ---------------------------------------------------------------------
// The staged add (topic_add.go StagedTopicAdd, topic_lease.go
// RetryTopicWrite and the lease check of AddTopicValues)
// ---------------------------------------------------------------------

// tsBegin takes owner A's lease for a staged add of vals under key.
func tsBegin(t *testing.T, s *store.Store, key store.TopicSeedKey, vals [][]byte) *store.StagedTopicAdd {
	t.Helper()
	a, err := s.BeginStagedTopicAdd(context.Background(), tpAddReq(tpOwnerA, key, vals))
	if err != nil {
		t.Fatalf("begin the staged add: %v", err)
	}
	return a
}

// tsReady runs the add's checks (which proceed) and its staging, and returns
// the facts the check was given.
func tsReady(t *testing.T, a *store.StagedTopicAdd) []store.TopicAddFacts {
	t.Helper()
	var facts tpFactsLog
	if err := a.Check(context.Background(), facts.check); err != nil {
		t.Fatalf("check: %v", err)
	}
	if err := a.Stage(context.Background()); err != nil {
		t.Fatalf("stage: %v", err)
	}
	return facts.got
}

// tsStageID is the newest add stage's number.
func tsStageID(t *testing.T, db *sql.DB) int64 {
	t.Helper()
	return tpInt(t, db, `SELECT MAX(stage_id) FROM topic_stages WHERE kind = 'add'`)
}

// tsLive is how many rows match value by bytes in the stored Topic and
// whether any is live (the shared by-bytes lookup and liveness rule).
func tsLive(t *testing.T, s *store.Store, owner string, topicID int64, value []byte) (int, bool) {
	t.Helper()
	n, live, err := s.TopicValueLive(context.Background(), tpOwnerID(t, s, owner), topicID, value)
	if err != nil {
		t.Fatalf("by-bytes lookup: %v", err)
	}
	return n, live
}

// tsWantLive fails unless every one of vals matches exactly one row in the
// Topic and that row's liveness is want.
func tsWantLive(t *testing.T, what string, s *store.Store, topicID int64, vals [][]byte, want bool) {
	t.Helper()
	for i, v := range vals {
		if n, live := tsLive(t, s, tpOwnerA, topicID, v); n != 1 || live != want {
			t.Errorf("%s: value %d matches %d rows, live %v, want one row, live %v", what, i, n, live, want)
		}
	}
}

// tsKeyAddressed is whether the folded key resolves to a live Topic of owner A.
func tsKeyAddressed(t *testing.T, s *store.Store, key store.TopicSeedKey) bool {
	t.Helper()
	var topic, position int64
	err := s.DB().QueryRow(store.FindLiveTopicByKeySQL, tpOwnerID(t, s, tpOwnerA), key.Folded).Scan(&topic, &position)
	if errors.Is(err, sql.ErrNoRows) {
		return false
	}
	if err != nil {
		t.Fatalf("resolve the key: %v", err)
	}
	return true
}

// tsUsage is owner A's usage.
func tsUsage(t *testing.T, s *store.Store) store.TopicUsage {
	t.Helper()
	u, err := s.TopicUsage(context.Background(), tpOwnerA)
	if err != nil {
		t.Fatalf("usage: %v", err)
	}
	return u
}

// tsTopicCounts is a Topic's state, position counter and live counts.
func tsTopicCounts(t *testing.T, db *sql.DB, topicID int64) (state string, position, values, bytes int64) {
	t.Helper()
	if err := db.QueryRow(`SELECT state, position_counter, live_values, live_bytes FROM topics WHERE topic_id = ?`, topicID).
		Scan(&state, &position, &values, &bytes); err != nil {
		t.Fatalf("read the Topic: %v", err)
	}
	return state, position, values, bytes
}

// tsStagedRows is how many value rows of the Topic carry stageID.
func tsStagedRows(t *testing.T, db *sql.DB, topicID, stageID int64) int64 {
	t.Helper()
	return tpInt(t, db, `SELECT COUNT(*) FROM topic_values WHERE topic_id = ? AND staged_by = ?`, topicID, stageID)
}

// tsOfKind is the recorded transactions of one kind.
func tsOfKind(rec *testkit.TopicTxRecorder, kind store.TopicTxKind) []store.TopicTxStats {
	var out []store.TopicTxStats
	for _, r := range rec.Records() {
		if r.Kind == kind && !r.EarlyAttempt {
			out = append(out, r)
		}
	}
	return out
}

// TestTopicStaged_CreatedTopicIsInvisibleUntilPublishThenLive: the checks
// write nothing; after staging, the created Topic is in state staged with its
// number, key version and key row, every value row sits at its final
// position carrying the stage with its value-index row, and none of it is
// live (the key is not addressed, no value is present, the Topic's counts
// and the owner's usage are zero, the key document is not written), while the
// lease is held and renewed. Publish is one small batch transaction that
// reads and writes no value row and makes all of it live at once, writes the
// key document, applies the recorded deltas, and clears the lease.
func TestTopicStaged_CreatedTopicIsInvisibleUntilPublishThenLive(t *testing.T) {
	dir := t.TempDir()
	s, rec, _ := tpTimedIn(t, dir)
	db, ctx := s.DB(), context.Background()
	vals := testkit.TopicStoreValues(3, testkit.TopicStoreValueMinSize)

	a := tsBegin(t, s, tpKeyOne, vals)
	beforeCheck := tpState(t, db)
	var facts tpFactsLog
	if err := a.Check(ctx, facts.check); err != nil {
		t.Fatalf("check: %v", err)
	}
	wantFacts := store.TopicAddFacts{Created: true, TopicKeySize: int64(len(tpKeyOne.Written)), NewValues: []int{0, 1, 2}}
	if !reflect.DeepEqual(facts.got, []store.TopicAddFacts{wantFacts}) {
		t.Errorf("check facts = %+v, want %+v", facts.got, wantFacts)
	}
	if after := tpState(t, db); after != beforeCheck {
		t.Errorf("the checks changed the database: %+v, was %+v", after, beforeCheck)
	}
	if err := a.Stage(ctx); err != nil {
		t.Fatalf("stage: %v", err)
	}

	stage, topic := tsStageID(t, db), tpTopicID(t, s, tpOwnerA, tpKeyOne)
	if got := tlStageState(t, db, stage); got != store.TopicStageStaging {
		t.Errorf("stage state = %q, want staging", got)
	}
	state, position, live, liveBytes := tsTopicCounts(t, db, topic)
	if state != tlTopicStaged || position != int64(len(vals)) || live != 0 || liveBytes != 0 {
		t.Errorf("staged Topic = state %q, position counter %d, live values %d, live bytes %d; want staged, %d positions taken and no live counts",
			state, position, live, liveBytes, len(vals))
	}
	owner, _, _ := s.LookupTopicOwner(ctx, tpOwnerA)
	if owner.TopicCounter != 1 {
		t.Errorf("owner's Topic counter = %d, want the staged Topic's number taken (1)", owner.TopicCounter)
	}
	if n := tpInt(t, db, `SELECT topic_number FROM topics WHERE topic_id = ?`, topic); n != 1 {
		t.Errorf("staged Topic's number = %d, want 1", n)
	}
	if v, want := tpInt(t, db, `SELECT key_version FROM topics WHERE topic_id = ?`, topic),
		tpInt(t, db, `SELECT last_value FROM topic_key_version_counter WHERE id = 1`); v != want {
		t.Errorf("staged Topic's key version = %d, want the counter's %d", v, want)
	}
	if got := tpInt(t, db, `SELECT COUNT(*) FROM topic_keys WHERE topic_id = ? AND place = 0 AND written = ? AND folded = ?`,
		topic, tpKeyOne.Written, tpKeyOne.Folded); got != 1 {
		t.Errorf("staged Topic has %d display key rows, want 1", got)
	}
	rows := tpValueRows(t, db, topic)
	if len(rows) != len(vals) || tsStagedRows(t, db, topic, stage) != int64(len(vals)) {
		t.Fatalf("value rows = %d (%d carrying the stage), want %d carrying it", len(rows), tsStagedRows(t, db, topic, stage), len(vals))
	}
	valueIdx, keyIdx := store.TopicIndexNames(tpOwnerID(t, s, tpOwnerA))
	for i, r := range rows {
		if r.Position != int64(i) || !bytes.Equal(r.Bytes, vals[i]) {
			t.Errorf("value %d row = position %d, bytes %q, want its call position", i, r.Position, r.Bytes)
		}
		if got := tpInt(t, db, `SELECT COUNT(*) FROM `+valueIdx+` WHERE rowid = ? AND text = ?`, r.Number, string(vals[i])); got != 1 {
			t.Errorf("value %d has %d value-index rows, want 1 (they exist before publish)", i, got)
		}
	}
	if got := tpInt(t, db, `SELECT COUNT(*) FROM `+keyIdx+` WHERE rowid = ?`, topic); got != 0 {
		t.Errorf("%d key-document rows before publish, want none", got)
	}
	if tsKeyAddressed(t, s, tpKeyOne) {
		t.Errorf("the staged Topic is addressed by its key")
	}
	tsWantLive(t, "staging", s, topic, vals, false)
	if u := tsUsage(t, s); u != (store.TopicUsage{}) {
		t.Errorf("usage while staged = %+v, want zero", u)
	}
	if !testkit.TopicStagedWrite(t, dir) {
		t.Errorf("the state reader sees no stage in staging")
	}
	batches := tsOfKind(rec, store.TopicTxStaging)
	if len(batches) != 1 {
		t.Fatalf("staging batches = %d, want 1", len(batches))
	}
	b := batches[0]
	if !b.Batch || !b.Committed || b.BudgetRows() != int64(2*len(vals)) ||
		b.StatementCount(store.TopicTableValues) != 1 || b.StatementCount(store.TopicTableValueIndex) != 1 {
		t.Errorf("staging batch = %+v, want a committed batch of one value statement and one index statement, %d budgeted rows", b, 2*len(vals))
	}
	tlWantLease(t, s, tpOwnerA, stage, tlExpiryAfter(b.Began, s.TopicLeasePeriod()))

	res, err := a.Publish(ctx)
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	if !res.Created || !slices.Equal(res.Present, []bool{false, false, false}) {
		t.Errorf("publish result = created %v, present %v, want created with nothing present", res.Created, res.Present)
	}
	tx := res.Tx
	if tx.Kind != store.TopicTxPublish || !tx.Batch || !tx.VisibleCommit || !tx.Committed {
		t.Errorf("publish record = kind %q, batch %v, visible %v, committed %v", tx.Kind, tx.Batch, tx.VisibleCommit, tx.Committed)
	}
	if tx.ValueRowsRead != 0 || tx.StatementCount(store.TopicTableValues) != 0 || tx.StatementCount(store.TopicTableValueIndex) != 0 ||
		tx.StatementCount(store.TopicTableKeyIndex) != 1 {
		t.Errorf("publish touched values (rows read %d, value statements %d, index statements %d, key-index statements %d); it applies recorded deltas and writes the key document only",
			tx.ValueRowsRead, tx.StatementCount(store.TopicTableValues), tx.StatementCount(store.TopicTableValueIndex), tx.StatementCount(store.TopicTableKeyIndex))
	}
	tpPublished(t, rec, tx)
	if got := tlStageState(t, db, stage); got != store.TopicStagePublished {
		t.Errorf("stage state after publish = %q, want published", got)
	}
	if state, position, live, liveBytes = tsTopicCounts(t, db, topic); state != "live" || position != int64(len(vals)) ||
		live != int64(len(vals)) || liveBytes != tpBytesOf(vals) {
		t.Errorf("Topic after publish = state %q, position counter %d, live %d, bytes %d", state, position, live, liveBytes)
	}
	if got := tpInt(t, db, `SELECT rowid FROM `+keyIdx+` WHERE `+keyIdx+` MATCH ?`, strings.Fields(tpKeyOne.Written)[0]); got != topic {
		t.Errorf("key document found as row %d, want the Topic's %d", got, topic)
	}
	if want := (store.TopicUsage{TopicsUsed: 1, ValuesUsed: int64(len(vals)), BytesUsed: tpBytesOf(vals) + int64(len(tpKeyOne.Written))}); tsUsage(t, s) != want {
		t.Errorf("usage after publish = %+v, want %+v", tsUsage(t, s), want)
	}
	if !tsKeyAddressed(t, s, tpKeyOne) {
		t.Errorf("the published Topic is not addressed by its key")
	}
	tsWantLive(t, "published", s, topic, vals, true)
	tlWantNoLease(t, s, tpOwnerA)
	if testkit.TopicStagedWrite(t, dir) {
		t.Errorf("the state reader still sees a stage in staging")
	}
	tpCheckCounters(t, s, tpOwnerA)
}

// TestTopicStaged_ExistingTopicTakesPositionsAtOnce: a staged add to a live
// Topic takes every position from its counter when staging begins, advancing
// it, writes only the values not already live (at the positions after the
// Topic's own), and moves no live count or usage until publish, which then
// applies exactly the new values. The result reports the present values.
func TestTopicStaged_ExistingTopicTakesPositionsAtOnce(t *testing.T) {
	s, _, _ := tpOpenTimed(t)
	db, ctx := s.DB(), context.Background()
	all := testkit.TopicStoreValues(5, testkit.TopicStoreValueMinSize)
	tpAdd(t, s, tpOwnerA, tpKeyOne, all[:3])
	topic := tpTopicID(t, s, tpOwnerA, tpKeyOne)
	usage := tsUsage(t, s)
	_, _, oldValues, oldBytes := tsTopicCounts(t, db, topic)
	call := [][]byte{all[1], all[3], all[4]}

	a := tsBegin(t, s, tpKeyOne, call)
	facts := tsReady(t, a)
	wantFacts := store.TopicAddFacts{TopicKeySize: int64(len(tpKeyOne.Written)), NewValues: []int{1, 2}, Usage: usage}
	if !reflect.DeepEqual(facts, []store.TopicAddFacts{wantFacts}) {
		t.Errorf("check facts = %+v, want %+v", facts, wantFacts)
	}
	stage := tsStageID(t, db)
	state, position, live, liveBytes := tsTopicCounts(t, db, topic)
	if state != "live" || position != 5 || live != oldValues || liveBytes != oldBytes {
		t.Errorf("Topic while staged = state %q, position counter %d, live %d, bytes %d; want live, 5 positions taken, counts as before (%d, %d)",
			state, position, live, liveBytes, oldValues, oldBytes)
	}
	if u := tsUsage(t, s); u != usage {
		t.Errorf("usage while staged = %+v, want %+v unchanged", u, usage)
	}
	rows := tpValueRows(t, db, topic)
	if len(rows) != 5 || tsStagedRows(t, db, topic, stage) != 2 {
		t.Fatalf("value rows = %d, %d carrying the stage; want 5 and 2", len(rows), tsStagedRows(t, db, topic, stage))
	}
	for i, from := range []int{3, 4} {
		if r := rows[3+i]; r.Position != int64(3+i) || !bytes.Equal(r.Bytes, all[from]) {
			t.Errorf("staged row %d = position %d, bytes %q, want value %d at position %d", i, r.Position, r.Bytes, from, 3+i)
		}
	}
	tsWantLive(t, "staged values", s, topic, all[3:], false)
	tsWantLive(t, "values already live", s, topic, all[:3], true)

	res, err := a.Publish(ctx)
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	if res.Created || !slices.Equal(res.Present, []bool{true, false, false}) {
		t.Errorf("publish result = created %v, present %v, want an existing Topic and the first value present", res.Created, res.Present)
	}
	if _, position, live, liveBytes = tsTopicCounts(t, db, topic); position != 5 || live != 5 || liveBytes != tpBytesOf(all) {
		t.Errorf("Topic after publish = position counter %d, live %d, bytes %d, want 5, 5, %d", position, live, liveBytes, tpBytesOf(all))
	}
	want := store.TopicUsage{TopicsUsed: 1, ValuesUsed: 5, BytesUsed: tpBytesOf(all) + int64(len(tpKeyOne.Written))}
	if u := tsUsage(t, s); u != want {
		t.Errorf("usage after publish = %+v, want %+v", u, want)
	}
	if n := tpInt(t, db, `SELECT COUNT(*) FROM topics`); n != 1 {
		t.Errorf("Topics = %d, want 1", n)
	}
	tsWantLive(t, "published", s, topic, all, true)
	tpCheckCounters(t, s, tpOwnerA)
}

// TestTopicStaged_BatchesAreWithinTheBudgetSpacedAndRenewTheLease: more
// values than one batch holds are staged in batches of two budgeted rows per
// value, each within the row budget and at least the batch spacing after the
// previous one's recorded end, each renewing the lease; positions run on
// across the batches, and nothing is live until the one publish, which
// touches no value row.
func TestTopicStaged_BatchesAreWithinTheBudgetSpacedAndRenewTheLease(t *testing.T) {
	s, rec, clock := tpOpenTimed(t)
	db, ctx := s.DB(), context.Background()
	vals := testkit.TopicStoreValues(testkit.TopicStoreOverThreshold, testkit.TopicStoreValueMinSize)

	a := tsBegin(t, s, tpKeyOne, vals)
	tsReady(t, a)
	stage, topic := tsStageID(t, db), tpTopicID(t, s, tpOwnerA, tpKeyOne)

	batches := tsOfKind(rec, store.TopicTxStaging)
	if len(batches) != 2 {
		t.Fatalf("staging batches = %d, want 2 for %d values", len(batches), len(vals))
	}
	for i, want := range []int64{2 * store.TopicInlineAddValues, 2} {
		if got := batches[i].BudgetRows(); got != want || got > store.TopicRowBudget {
			t.Errorf("batch %d budgeted rows = %d, want %d, within the budget %d", i, got, want, store.TopicRowBudget)
		}
	}
	if err := testkit.CheckTopicTxSpacing(rec.Records()); err != nil {
		t.Errorf("batch spacing: %v", err)
	}
	if gap := batches[1].Began.Sub(batches[0].SpacingEnd); gap < store.TopicBatchSpacing {
		t.Errorf("second batch began %s after the first's recorded end, want at least %s", gap, store.TopicBatchSpacing)
	}
	if len(clock.Waits()) == 0 {
		t.Errorf("no spacing wait was made through the sleep seam")
	}
	tlWantLease(t, s, tpOwnerA, stage, tlExpiryAfter(batches[1].Began, s.TopicLeasePeriod()))

	rows := tpValueRows(t, db, topic)
	if len(rows) != len(vals) {
		t.Fatalf("value rows = %d, want %d", len(rows), len(vals))
	}
	for i, r := range rows {
		if r.Position != int64(i) {
			t.Fatalf("row %d is at position %d, want the positions to run on across batches", i, r.Position)
		}
	}
	ends := [][]byte{vals[0], vals[len(vals)-1]}
	tsWantLive(t, "before publish", s, topic, ends, false)
	if u := tsUsage(t, s); u != (store.TopicUsage{}) {
		t.Errorf("usage before publish = %+v, want zero", u)
	}

	res, err := a.Publish(ctx)
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	if res.Tx.ValueRowsRead != 0 || res.Tx.StatementCount(store.TopicTableValues) != 0 || res.Tx.BudgetRows() != 0 {
		t.Errorf("publish record = rows read %d, value statements %d, budgeted rows %d, want it to touch no value",
			res.Tx.ValueRowsRead, res.Tx.StatementCount(store.TopicTableValues), res.Tx.BudgetRows())
	}
	tsWantLive(t, "after publish", s, topic, ends, true)
	if err := testkit.CheckTopicTxSpacing(rec.Records()); err != nil {
		t.Errorf("batch spacing through the publish: %v", err)
	}
	tpCheckCounters(t, s, tpOwnerA)
}

// TestTopicStaged_ReleaseAbandonsTheStageAtOnce: releasing an unpublished
// stage records it abandoned, clears the lease and leaves every value row
// without effect (still not live, its value-index row kept). A created staged
// Topic is recorded deleted and its key freed, so the next add creates that
// key anew, with its own written form and a later number and key version,
// and does not wait; usage never moves. An existing Topic keeps its key and
// counts, and the positions the stage took are never reused.
func TestTopicStaged_ReleaseAbandonsTheStageAtOnce(t *testing.T) {
	t.Run("created Topic", func(t *testing.T) {
		s, _, clock := tpOpenTimed(t)
		db, ctx := s.DB(), context.Background()
		vals := testkit.TopicStoreValues(3, testkit.TopicStoreValueMinSize)
		a := tsBegin(t, s, tpKeyOne, vals)
		tsReady(t, a)
		stage, topic := tsStageID(t, db), tpTopicID(t, s, tpOwnerA, tpKeyOne)
		firstVersion := tpInt(t, db, `SELECT key_version FROM topics WHERE topic_id = ?`, topic)
		waits := len(clock.Waits())

		if err := a.Release(ctx); err != nil {
			t.Fatalf("release: %v", err)
		}
		if got := tlStageState(t, db, stage); got != store.TopicStageAbandoned {
			t.Errorf("stage state = %q, want abandoned", got)
		}
		if got := tlTopicState(t, db, topic); got != tlTopicDeleted {
			t.Errorf("staged Topic state = %q, want deleted", got)
		}
		if n := tlKeyRows(t, db, topic); n != 0 {
			t.Errorf("the abandoned Topic keeps %d key rows, want its key freed", n)
		}
		tlWantNoLease(t, s, tpOwnerA)
		tsWantLive(t, "abandoned", s, topic, vals, false)
		valueIdx, _ := store.TopicIndexNames(tpOwnerID(t, s, tpOwnerA))
		if n := tpInt(t, db, `SELECT COUNT(*) FROM `+valueIdx); n != int64(len(vals)) {
			t.Errorf("%d value-index rows after abandonment, want the %d kept until clean-up", n, len(vals))
		}
		if u := tsUsage(t, s); u != (store.TopicUsage{}) {
			t.Errorf("usage after abandonment = %+v, want zero", u)
		}
		if tsKeyAddressed(t, s, tpKeyOne) {
			t.Errorf("the abandoned Topic's key still resolves")
		}

		again := store.TopicSeedKey{Written: testkit.TopicKeyPlaceholderUpper, Folded: tpKeyOne.Folded}
		res := tpAdd(t, s, tpOwnerA, again, vals)
		if !res.Created || !slices.Equal(res.Present, []bool{false, false, false}) {
			t.Errorf("next add = created %v, present %v, want the key created anew with nothing present", res.Created, res.Present)
		}
		if len(clock.Waits()) != waits {
			t.Errorf("the next add waited (%v); an abandoned stage's lease is released at once", clock.Waits()[waits:])
		}
		fresh := tpTopicID(t, s, tpOwnerA, again)
		if fresh == topic {
			t.Fatalf("the next add reused the abandoned Topic")
		}
		if got := tpInt(t, db, `SELECT COUNT(*) FROM topic_keys WHERE topic_id = ? AND written = ?`, fresh, again.Written); got != 1 {
			t.Errorf("new Topic's display key rows with its own written form = %d, want 1", got)
		}
		if n, v := tpInt(t, db, `SELECT topic_number FROM topics WHERE topic_id = ?`, fresh),
			tpInt(t, db, `SELECT key_version FROM topics WHERE topic_id = ?`, fresh); n != 2 || v <= firstVersion {
			t.Errorf("new Topic number %d, key version %d; want number 2 and a version after %d", n, v, firstVersion)
		}
		if want := (store.TopicUsage{TopicsUsed: 1, ValuesUsed: 3, BytesUsed: tpBytesOf(vals) + int64(len(again.Written))}); tsUsage(t, s) != want {
			t.Errorf("usage = %+v, want %+v (the abandoned rows are not counted)", tsUsage(t, s), want)
		}
	})
	t.Run("existing Topic", func(t *testing.T) {
		s, _, clock := tpOpenTimed(t)
		db, ctx := s.DB(), context.Background()
		all := testkit.TopicStoreValues(8, testkit.TopicStoreValueMinSize)
		tpAdd(t, s, tpOwnerA, tpKeyOne, all[:3])
		topic := tpTopicID(t, s, tpOwnerA, tpKeyOne)
		usage := tsUsage(t, s)
		_, _, liveValues, liveBytes := tsTopicCounts(t, db, topic)

		a := tsBegin(t, s, tpKeyOne, all[3:6])
		tsReady(t, a)
		if _, position, _, _ := tsTopicCounts(t, db, topic); position != 6 {
			t.Fatalf("position counter while staged = %d, want 6", position)
		}
		waits := len(clock.Waits())
		if err := a.Release(ctx); err != nil {
			t.Fatalf("release: %v", err)
		}
		state, position, live, bytesLive := tsTopicCounts(t, db, topic)
		if state != "live" || position != 6 || live != liveValues || bytesLive != liveBytes {
			t.Errorf("Topic after abandonment = state %q, position counter %d, live %d, bytes %d; want live, 6 (positions are never reused), counts as before",
				state, position, live, bytesLive)
		}
		if !tsKeyAddressed(t, s, tpKeyOne) || tlKeyRows(t, db, topic) != 1 {
			t.Errorf("an existing Topic lost its key to the abandoned stage")
		}
		if u := tsUsage(t, s); u != usage {
			t.Errorf("usage after abandonment = %+v, want %+v unchanged", u, usage)
		}
		tsWantLive(t, "abandoned values", s, topic, all[3:6], false)
		tlWantNoLease(t, s, tpOwnerA)

		// The next add continues after the abandoned positions, and the
		// abandoned values are not present, so they are stored again.
		res := tpAdd(t, s, tpOwnerA, tpKeyOne, [][]byte{all[3], all[6]})
		if res.Created || !slices.Equal(res.Present, []bool{false, false}) {
			t.Errorf("next add = created %v, present %v, want the abandoned value stored again", res.Created, res.Present)
		}
		if len(clock.Waits()) != waits {
			t.Errorf("the next add waited (%v)", clock.Waits()[waits:])
		}
		rows := tpValueRows(t, db, topic)
		last := rows[len(rows)-2:]
		if last[0].Position != 6 || last[1].Position != 7 || !bytes.Equal(last[0].Bytes, all[3]) || !bytes.Equal(last[1].Bytes, all[6]) {
			t.Errorf("next add's rows = %+v, want positions 6 and 7", last)
		}
	})
}

// tsLoss is one way a holder loses its stage: how the test causes it, run
// once the holder is waiting for the batch spacing before its next batch.
type tsLoss struct {
	name  string
	cause func(t *testing.T, s *store.Store, clock *tpFakeTime, lease store.TopicLease, stage int64)
}

var tsLosses = []tsLoss{
	{"lease cleared", func(t *testing.T, s *store.Store, _ *tpFakeTime, lease store.TopicLease, _ int64) {
		if err := tlSeedTx(s, func(x *store.TopicTx) error { return store.ClearTopicLease(context.Background(), x, lease) }); err != nil {
			t.Fatalf("clear the lease: %v", err)
		}
	}},
	{"lease expired", func(t *testing.T, s *store.Store, clock *tpFakeTime, _ store.TopicLease, _ int64) {
		clock.Advance(s.TopicLeasePeriod())
	}},
	{"lease passed to another stage", func(t *testing.T, s *store.Store, clock *tpFakeTime, _ store.TopicLease, _ int64) {
		clock.Advance(s.TopicLeasePeriod())
		tlTake(t, s, tpOwnerA, store.TopicStageAdd)
	}},
	{"stage abandoned", func(t *testing.T, s *store.Store, _ *tpFakeTime, _ store.TopicLease, stage int64) {
		if _, err := s.DB().Exec(`UPDATE topic_stages SET state = 'abandoned' WHERE stage_id = ?`, stage); err != nil {
			t.Fatalf("abandon the stage: %v", err)
		}
	}},
}

// tsLoseOnSleep arms clock to run cause at its n-th wait (the holder waiting
// out the batch spacing: the first before its first staging batch, the second
// before its publish when there is one batch). The cause runs once.
func tsLoseOnSleep(clock *tpFakeTime, n int, cause func()) {
	count := 0
	clock.onSleep = func(context.Context, time.Duration) {
		count++
		if count == n {
			cause()
		}
	}
}

// TestTopicStaged_HolderThatLosesItsStageChangesNothing: whichever way the
// holder loses its lease or its stage (cleared, expired, passed to another
// stage, the stage abandoned), its next staging or publishing transaction
// rolls back, changes nothing and reports ErrTopicLeaseLost, and nothing it
// staged becomes live or counted.
func TestTopicStaged_HolderThatLosesItsStageChangesNothing(t *testing.T) {
	vals := testkit.TopicStoreValues(3, testkit.TopicStoreValueMinSize)
	for _, loss := range tsLosses {
		t.Run(loss.name+"/before the first batch", func(t *testing.T) {
			s, rec, clock := tpOpenTimed(t)
			db, ctx := s.DB(), context.Background()
			a := tsBegin(t, s, tpKeyOne, vals)
			stage := tsStageID(t, db)
			if err := a.Check(ctx, nil); err != nil {
				t.Fatalf("check: %v", err)
			}
			tsLoseOnSleep(clock, 1, func() { loss.cause(t, s, clock, a.Lease(), stage) })
			err := a.Stage(ctx)
			if !errors.Is(err, store.ErrTopicLeaseLost) {
				t.Fatalf("stage error = %v, want ErrTopicLeaseLost", err)
			}
			if n, rows := tpInt(t, db, `SELECT COUNT(*) FROM topics`), tpInt(t, db, `SELECT COUNT(*) FROM topic_values`); n != 0 || rows != 0 {
				t.Errorf("the failed batch left %d Topics and %d value rows, want none", n, rows)
			}
			if last := tlLast(t, rec); last.Committed || last.BudgetRows() != 0 {
				t.Errorf("the failed batch's record = committed %v, budgeted rows %d, want rolled back with none", last.Committed, last.BudgetRows())
			}
			if u := tsUsage(t, s); u != (store.TopicUsage{}) {
				t.Errorf("usage = %+v, want zero", u)
			}
		})
		t.Run(loss.name+"/before the publish", func(t *testing.T) {
			s, _, clock := tpOpenTimed(t)
			db, ctx := s.DB(), context.Background()
			a := tsBegin(t, s, tpKeyOne, vals)
			stage := tsStageID(t, db)
			tsReady(t, a)
			topic := tpTopicID(t, s, tpOwnerA, tpKeyOne)
			tsLoseOnSleep(clock, 1, func() { loss.cause(t, s, clock, a.Lease(), stage) })
			res, err := a.Publish(ctx)
			if !errors.Is(err, store.ErrTopicLeaseLost) {
				t.Fatalf("publish error = (%+v, %v), want ErrTopicLeaseLost", res, err)
			}
			if got := tlStageState(t, db, stage); got == store.TopicStagePublished {
				t.Errorf("the lost stage was published")
			}
			if tsKeyAddressed(t, s, tpKeyOne) {
				t.Errorf("the lost stage's Topic is addressed by its key")
			}
			tsWantLive(t, "lost", s, topic, vals, false)
			if u := tsUsage(t, s); u != (store.TopicUsage{}) {
				t.Errorf("usage = %+v, want zero", u)
			}
		})
	}
	t.Run("lease expired/between batches", func(t *testing.T) {
		s, _, clock := tpOpenTimed(t)
		db := s.DB()
		many := testkit.TopicStoreValues(testkit.TopicStoreOverThreshold, testkit.TopicStoreValueMinSize)
		a := tsBegin(t, s, tpKeyOne, many)
		if err := a.Check(context.Background(), nil); err != nil {
			t.Fatalf("check: %v", err)
		}
		tsLoseOnSleep(clock, 2, func() { clock.Advance(s.TopicLeasePeriod()) })
		if err := a.Stage(context.Background()); !errors.Is(err, store.ErrTopicLeaseLost) {
			t.Fatalf("stage error = %v, want ErrTopicLeaseLost", err)
		}
		topic := tpTopicID(t, s, tpOwnerA, tpKeyOne)
		if rows := tpInt(t, db, `SELECT COUNT(*) FROM topic_values WHERE topic_id = ?`, topic); rows != store.TopicInlineAddValues {
			t.Errorf("value rows = %d, want only the first batch's %d", rows, store.TopicInlineAddValues)
		}
		tsWantLive(t, "first batch", s, topic, many[:1], false)
		if u := tsUsage(t, s); u != (store.TopicUsage{}) {
			t.Errorf("usage = %+v, want zero", u)
		}
	})
}

// TestTopicStaged_ChecksAndStagingRefuseOutOfOrderCalls: Stage before Check
// and Publish before staging are programmer errors that change nothing.
func TestTopicStaged_ChecksAndStagingRefuseOutOfOrderCalls(t *testing.T) {
	s, _, _ := tpOpenTimed(t)
	ctx := context.Background()
	a := tsBegin(t, s, tpKeyOne, testkit.TopicStoreValues(2, testkit.TopicStoreValueMinSize))
	before := tpState(t, s.DB())
	if err := a.Stage(ctx); err == nil {
		t.Errorf("Stage before Check succeeded")
	}
	if _, err := a.Publish(ctx); err == nil {
		t.Errorf("Publish before staging succeeded")
	}
	if after := tpState(t, s.DB()); after != before {
		t.Errorf("out-of-order calls changed the database: %+v, was %+v", after, before)
	}
}

// TestTopicStaged_RefusedCheckLeavesOnlyTheOwnerRecordAndAbandonedStage: a
// refusal under the lease writes nothing but the owner record and
// the stage the take made; releasing it leaves an owner with no Topics.
func TestTopicStaged_RefusedCheckLeavesOnlyTheOwnerRecordAndAbandonedStage(t *testing.T) {
	s, _, _ := tpOpenTimed(t)
	db, ctx := s.DB(), context.Background()
	a := tsBegin(t, s, tpKeyOne, testkit.TopicStoreValues(2, testkit.TopicStoreValueMinSize))
	facts := tpFactsLog{refuse: true}
	if err := a.Check(ctx, facts.check); !errors.Is(err, store.ErrTopicAddRefused) {
		t.Fatalf("check error = %v, want ErrTopicAddRefused", err)
	}
	if err := a.Release(ctx); err != nil {
		t.Fatalf("release: %v", err)
	}
	if n, v, k := tpInt(t, db, `SELECT COUNT(*) FROM topics`), tpInt(t, db, `SELECT COUNT(*) FROM topic_values`),
		tpInt(t, db, `SELECT COUNT(*) FROM topic_keys`); n != 0 || v != 0 || k != 0 {
		t.Errorf("a refused staged add left %d Topics, %d values, %d keys", n, v, k)
	}
	if u := tsUsage(t, s); u != (store.TopicUsage{}) {
		t.Errorf("usage = %+v, want zero", u)
	}
	tlWantNoLease(t, s, tpOwnerA)
	if got := tlStageState(t, db, tsStageID(t, db)); got != store.TopicStageAbandoned {
		t.Errorf("stage state = %q, want abandoned", got)
	}
}

// TestTopicStaged_CheckReadsEveryValueWithinTheReadBound: where several
// values' buckets together pass the read bound the visible commit reports it
// must stage, and a staged add's by-bytes lookups, run in read snapshots that
// are halved until they fit, find every value present, as the visible commit
// would have.
func TestTopicStaged_CheckReadsEveryValueWithinTheReadBound(t *testing.T) {
	s, _, _ := tpOpenTimed(t)
	ctx := context.Background()
	have := testkit.TopicStoreValues(2, testkit.TopicStoreValueMinSize)
	testkit.SeedTopicReadBoundSplit(t, s, tpOwnerA, tpKeyOne, have)
	call := append(slices.Clone(have), testkit.TopicStoreValues(3, testkit.TopicStoreBulkValueSize)[2])

	if _, err := s.AddTopicValues(ctx, tpAddReq(tpOwnerA, tpKeyOne, call), nil); !errors.Is(err, store.ErrTopicMustStage) {
		t.Fatalf("visible commit error = %v, want ErrTopicMustStage", err)
	}
	a := tsBegin(t, s, tpKeyOne, call)
	var facts tpFactsLog
	if err := a.Check(ctx, facts.check); err != nil {
		t.Fatalf("staged check: %v", err)
	}
	if len(facts.got) != 1 || !slices.Equal(facts.got[0].NewValues, []int{2}) {
		t.Errorf("staged check facts = %+v, want only the third value new", facts.got)
	}
	if err := a.Release(ctx); err != nil {
		t.Fatalf("release: %v", err)
	}
}

// ---------------------------------------------------------------------
// Waiting writers and the lease check of the single-transaction add
// ---------------------------------------------------------------------

// tsPolls arms clock to count its lease polls (waits of the poll interval)
// and run fn at the n-th, before it waits, with its count.
func tsPolls(clock *tpFakeTime, fn func(poll int)) *int {
	polls := new(int)
	clock.onSleep = func(_ context.Context, d time.Duration) {
		if d != store.TopicLeasePollInterval {
			return
		}
		*polls++
		fn(*polls)
	}
	return polls
}

// TestTopicLeaseWait_AddPollsWhileHeldThenRunsAgainstThePublishedState: an
// add that finds its owner's lease held by another stage changes nothing, then
// polls the lease every poll interval without holding a transaction, and once
// the stage is published runs against the state it left: a value the stage
// held is present, and positions continue after the stage's.
func TestTopicLeaseWait_AddPollsWhileHeldThenRunsAgainstThePublishedState(t *testing.T) {
	s, rec, clock := tpOpenTimed(t)
	db, ctx := s.DB(), context.Background()
	all := testkit.TopicStoreValues(4, testkit.TopicStoreValueMinSize)
	tpAdd(t, s, tpOwnerA, tpKeyOne, all[:1])
	topic := tpTopicID(t, s, tpOwnerA, tpKeyOne)
	holder := tsBegin(t, s, tpKeyOne, all[1:3])
	tsReady(t, holder)

	polls := tsPolls(clock, func(poll int) {
		if poll == 2 {
			if _, err := holder.Publish(ctx); err != nil {
				t.Errorf("publish while the writer waits: %v", err)
			}
		}
	})
	var facts tpFactsLog
	res, err := s.AddTopicValues(ctx, tpAddReq(tpOwnerA, tpKeyOne, [][]byte{all[1], all[3]}), facts.check)
	if err != nil {
		t.Fatalf("waiting add: %v", err)
	}
	if *polls < 2 {
		t.Errorf("polls = %d, want the writer to have polled at least twice while the lease was held", *polls)
	}
	if res.Created || !slices.Equal(res.Present, []bool{true, false}) {
		t.Errorf("add = created %v, present %v, want the stage's value present", res.Created, res.Present)
	}
	if len(facts.got) != 1 || !slices.Equal(facts.got[0].NewValues, []int{1}) || facts.got[0].Usage.ValuesUsed != 3 {
		t.Errorf("check facts = %+v, want one call that saw the published three values", facts.got)
	}
	rows := tpValueRows(t, db, topic)
	if last := rows[len(rows)-1]; len(rows) != 4 || last.Position != 3 || !bytes.Equal(last.Bytes, all[3]) {
		t.Errorf("rows = %d, last at position %d, want the new value after the stage's, at position 3", len(rows), last.Position)
	}
	var held []store.TopicTxStats
	for _, r := range rec.Records() {
		if r.Kind == store.TopicTxVisibleCommit && !r.Committed {
			held = append(held, r)
		}
	}
	if len(held) != 1 || held[0].StatementCount(store.TopicTableValues) != 0 {
		t.Errorf("rolled-back attempts = %+v, want exactly the one that found the lease held, writing no value", held)
	}
	tpCheckCounters(t, s, tpOwnerA)
}

// TestTopicLeaseWait_HasNoTimeLimitAndEndsWithItsContext: a writer waits
// through far more polls than the lease period and the busy timeout hold
// (the holder renewing), and a done context ends the wait with its error and
// changes nothing.
func TestTopicLeaseWait_HasNoTimeLimitAndEndsWithItsContext(t *testing.T) {
	s, _, clock := tpOpenTimed(t)
	db := s.DB()
	vals := testkit.TopicStoreValues(2, testkit.TopicStoreValueMinSize)
	lease := tlTake(t, s, tpOwnerA, store.TopicStageAdd)
	renewEvery := int(s.TopicLeasePeriod()/store.TopicLeasePollInterval) / 3
	longWait := int(2*s.TopicLeasePeriod()/store.TopicLeasePollInterval) + 1

	t.Run("no time limit", func(t *testing.T) {
		polls := tsPolls(clock, func(poll int) {
			switch {
			case poll == longWait:
				if err := s.ReleaseTopicLease(context.Background(), lease); err != nil {
					t.Errorf("release: %v", err)
				}
			case poll%renewEvery == 0:
				if err := s.RenewTopicLease(context.Background(), lease); err != nil {
					t.Errorf("renew: %v", err)
				}
			}
		})
		res, err := s.AddTopicValues(context.Background(), tpAddReq(tpOwnerA, tpKeyOne, vals), nil)
		if err != nil || !res.Created {
			t.Fatalf("add after %d polls = (%+v, %v), want it created", *polls, res, err)
		}
		if *polls != longWait {
			t.Errorf("polls = %d, want %d: one per poll interval until the lease was released", *polls, longWait)
		}
	})
	t.Run("context done", func(t *testing.T) {
		tlTake(t, s, tpOwnerA, store.TopicStageAdd)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		before := tpState(t, db)
		tsPolls(clock, func(poll int) {
			if poll == 2 {
				cancel()
			}
		})
		other := testkit.TopicStoreValues(3, testkit.TopicStoreValueMinSize)
		_, err := s.AddTopicValues(ctx, tpAddReq(tpOwnerA, tpKeyTwo, other), nil)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("add error = %v, want the cancellation", err)
		}
		if after := tpState(t, db); after != before {
			t.Errorf("a cancelled wait changed the database: %+v, was %+v", after, before)
		}
	})
}

// TestTopicLeaseCheck_AddAbandonsAnExpiredLeaseInItsOwnTransaction: an add
// that finds its owner's lease expired abandons that stage in the same
// transaction as its own commit and proceeds without waiting: the staged
// Topic's key is freed so the add creates it, and the old stage is abandoned.
func TestTopicLeaseCheck_AddAbandonsAnExpiredLeaseInItsOwnTransaction(t *testing.T) {
	s, rec, clock := tpOpenTimed(t)
	db := s.DB()
	lease := tlTake(t, s, tpOwnerA, store.TopicStageAdd)
	staged := tlStageTopic(t, s, lease)
	stage := tsStageID(t, db)
	if tsKeyAddressed(t, s, tpKeyOne) {
		t.Fatalf("premise: a staged Topic's key resolves")
	}
	clock.Advance(s.TopicLeasePeriod())
	waits, txs := len(clock.Waits()), len(rec.Records())

	res := tpAdd(t, s, tpOwnerA, tpKeyOne, testkit.TopicStoreValues(2, testkit.TopicStoreValueMinSize))
	if !res.Created {
		t.Errorf("add over an expired lease did not create the key the abandoned stage held")
	}
	if len(clock.Waits()) != waits {
		t.Errorf("the add waited (%v) over an expired lease", clock.Waits()[waits:])
	}
	if recs := rec.Records()[txs:]; len(recs) != 1 || recs[0].Kind != store.TopicTxVisibleCommit || !recs[0].Committed {
		t.Errorf("transactions of the add = %+v, want the one visible commit", recs)
	}
	if got := tlStageState(t, db, stage); got != store.TopicStageAbandoned {
		t.Errorf("old stage state = %q, want abandoned by the add", got)
	}
	if got := tlTopicState(t, db, staged); got != tlTopicDeleted {
		t.Errorf("old staged Topic state = %q, want deleted", got)
	}
	tlWantNoLease(t, s, tpOwnerA)
	if !tsKeyAddressed(t, s, tpKeyOne) {
		t.Errorf("the new Topic is not addressed by the freed key")
	}
}

// TestTopicLeaseCheck_AnotherOwnersLeaseNeverAffectsAnAdd: while owner B
// holds its lease an add by owner A neither waits nor changes B's lease.
func TestTopicLeaseCheck_AnotherOwnersLeaseNeverAffectsAnAdd(t *testing.T) {
	s, _, clock := tpOpenTimed(t)
	lease := tlTake(t, s, tpOwnerB, store.TopicStageAdd)
	holder, expiry := tlLeaseRow(t, s, tpOwnerB)
	waits := len(clock.Waits())

	res := tpAdd(t, s, tpOwnerA, tpKeyOne, testkit.TopicStoreValues(2, testkit.TopicStoreValueMinSize))
	if !res.Created {
		t.Errorf("owner A's add did not commit")
	}
	if len(clock.Waits()) != waits {
		t.Errorf("owner A's add waited (%v) on owner B's lease", clock.Waits()[waits:])
	}
	tlWantLease(t, s, tpOwnerB, holder.Int64, expiry.Int64)
	if err := tlConfirm(s, lease); err != nil {
		t.Errorf("owner B's lease no longer confirms: %v", err)
	}
}

// ---------------------------------------------------------------------
// The page reads (ReadTopicGet, ReadTopicList, ReadTopicOwners and
// their state-directory forms; topic_read.go). Helpers are tq-prefixed.
// ---------------------------------------------------------------------

// The shapes the read tests walk: values in a long Topic, the page size
// that leaves a remainder, and how many owners the owners walk seeds.
const (
	tqLongTopicValues = 5
	tqRemainderLimit  = 2
	tqOwnerCount      = 5
)

// tqSeedReadOrder seeds the read-order Topics of owner, the last in read
// order first so Topic numbers run opposite to the read order, Topic i
// holding i+1 values.
func tqSeedReadOrder(t *testing.T, s *store.Store, owner string) {
	t.Helper()
	for i := len(testkit.TopicReadOrderKeys) - 1; i >= 0; i-- {
		tpDistinct(t, s, owner, testkit.TopicReadOrderKeys[i], i+1)
	}
}

// tqDeleteTopic records the Topic of key as deleted as the delete pass
// leaves it: state deleted, its key rows freed, its counts out of the
// owner's usage.
func tqDeleteTopic(t *testing.T, s *store.Store, owner string, key store.TopicSeedKey) {
	t.Helper()
	db, id := s.DB(), tpTopicID(t, s, owner, key)
	if _, err := db.Exec(`UPDATE topic_owners SET topics_used = topics_used - 1,
		   values_used = values_used - (SELECT live_values FROM topics WHERE topic_id = ?1),
		   bytes_used = bytes_used - (SELECT live_bytes FROM topics WHERE topic_id = ?1) WHERE owner = ?2`, id, owner); err != nil {
		t.Fatalf("adjust usage: %v", err)
	}
	if _, err := db.Exec(`UPDATE topics SET state = 'deleted' WHERE topic_id = ?`, id); err != nil {
		t.Fatalf("delete Topic: %v", err)
	}
	if _, err := db.Exec(`DELETE FROM topic_keys WHERE topic_id = ?`, id); err != nil {
		t.Fatalf("free keys: %v", err)
	}
}

// tqGetAll walks a get across pages of limit values from the first, with the
// position the previous page ended at, and returns the values in order and
// the number of pages.
func tqGetAll(t *testing.T, s *store.Store, q store.TopicGetQuery, limit int64) (vals [][]byte, pages int) {
	t.Helper()
	q.AfterPosition, q.Limit = -1, limit
	for {
		page, err := s.ReadTopicGet(context.Background(), q)
		if err != nil || !page.Found {
			t.Fatalf("get: found %v, err %v", page.Found, err)
		}
		pages++
		for _, v := range page.Values {
			vals = append(vals, v.Bytes)
			q.AfterPosition = v.Position
		}
		if !page.More {
			return vals, pages
		}
		if len(page.Values) == 0 {
			t.Fatalf("a page with no values reports more")
		}
	}
}

// tqListAll walks a list across pages of limit Topics from the first and
// returns every row in order.
func tqListAll(t *testing.T, s *store.Store, owner string, limit int64) []store.TopicListRow {
	t.Helper()
	var out []store.TopicListRow
	q := store.TopicListQuery{Owner: owner, Limit: limit}
	for {
		page, err := s.ReadTopicList(context.Background(), q)
		if err != nil {
			t.Fatalf("list: %v", err)
		}
		out = append(out, page.Topics...)
		if !page.More {
			return out
		}
		q.AfterKey = page.Topics[len(page.Topics)-1].FoldedKey
	}
}

// tqWrittenKeys is the display keys of rows.
func tqWrittenKeys(rows []store.TopicListRow) []string {
	out := make([]string, len(rows))
	for i, r := range rows {
		out[i] = r.DisplayKey
	}
	return out
}

func tqOwnersAll(t *testing.T, s *store.Store, limit int64) []store.TopicOwnerRow {
	t.Helper()
	var out []store.TopicOwnerRow
	q := store.TopicOwnersQuery{Limit: limit}
	for {
		page, err := s.ReadTopicOwners(context.Background(), q)
		if err != nil {
			t.Fatalf("owners: %v", err)
		}
		out = append(out, page.Owners...)
		if !page.More {
			return out
		}
		q.AfterOwner = page.Owners[len(page.Owners)-1].Owner
	}
}

// TestTopicRead_GetKeysetByNumberAndKey: a get walks a Topic's values in
// position order, k at a time from a position, by number or by folded key; a
// number the owner does not hold is not found; a limit of zero still reports
// whether values follow.
func TestTopicRead_GetKeysetByNumberAndKey(t *testing.T) {
	s := tpOpen(t)
	ctx := context.Background()
	want := testkit.TopicStoreValues(tqLongTopicValues, testkit.TopicStoreValueMinSize)
	tpSeed(t, s, tpOwnerA, tpKeyOne, tpSeedValues(want))
	number := tpInt(t, s.DB(), `SELECT topic_number FROM topics WHERE topic_id = ?`, tpTopicID(t, s, tpOwnerA, tpKeyOne))

	byNumber := store.TopicGetQuery{Owner: tpOwnerA, ByNumber: true, TopicNumber: number}
	byKey := store.TopicGetQuery{Owner: tpOwnerA, FoldedKey: tpKeyOne.Folded}
	for name, q := range map[string]store.TopicGetQuery{"by number": byNumber, "by folded key": byKey} {
		for _, limit := range []int64{1, tqRemainderLimit, tqLongTopicValues, tqLongTopicValues + 1} {
			got, pages := tqGetAll(t, s, q, limit)
			if !slices.EqualFunc(got, want, slices.Equal[[]byte]) {
				t.Errorf("%s, limit %d: values differ from the seeded order", name, limit)
			}
			if wantPages := (tqLongTopicValues + int(limit) - 1) / int(limit); pages != wantPages {
				t.Errorf("%s, limit %d: %d pages, want %d", name, limit, pages, wantPages)
			}
		}
		page, err := s.ReadTopicGet(ctx, tqWithGet(q, -1, tqRemainderLimit))
		if err != nil || !page.Found || page.TopicNumber != number || page.DisplayKey != tpKeyOne.Written ||
			len(page.Aliases) != 0 || !page.More || len(page.Values) != tqRemainderLimit {
			t.Errorf("%s: first page = %+v, err %v", name, page, err)
		}
		if page, _ := s.ReadTopicGet(ctx, tqWithGet(q, -1, 0)); !page.Found || !page.More || len(page.Values) != 0 {
			t.Errorf("%s: limit 0 = %+v, want found, more, no values", name, page)
		}
		pos := tpInt(t, s.DB(), `SELECT MAX(position) FROM topic_values`)
		if page, _ := s.ReadTopicGet(ctx, tqWithGet(q, pos, 0)); !page.Found || page.More {
			t.Errorf("%s: limit 0 after the last position = %+v, want found and no more", name, page)
		}
		if page, _ := s.ReadTopicGet(ctx, tqWithGet(q, pos, tqRemainderLimit)); !page.Found || page.More || page.Values == nil || len(page.Values) != 0 {
			t.Errorf("%s: after the last position = %+v, want an empty non-nil page", name, page)
		}
	}
	for name, q := range map[string]store.TopicGetQuery{
		"a number the owner does not hold": {Owner: tpOwnerA, ByNumber: true, TopicNumber: number + 1},
		"an unknown key":                   {Owner: tpOwnerA, FoldedKey: tpKeyTwo.Folded},
		"another owner's number":           {Owner: tpOwnerB, ByNumber: true, TopicNumber: number},
		"another owner's key":              {Owner: tpOwnerB, FoldedKey: tpKeyOne.Folded},
	} {
		q.AfterPosition, q.Limit = -1, tqLongTopicValues
		page, err := s.ReadTopicGet(ctx, q)
		if err != nil || page.Found || page.TopicNumber != 0 || page.DisplayKey != "" || len(page.Values) != 0 || page.More {
			t.Errorf("%s: page = %+v, err %v, want not found and nothing else", name, page, err)
		}
	}
}

func tqWithGet(q store.TopicGetQuery, after, limit int64) store.TopicGetQuery {
	q.AfterPosition, q.Limit = after, limit
	return q
}

// TestTopicRead_GetShowsKeysInKeyOrder: the display key first, then the
// aliases in key order.
func TestTopicRead_GetShowsKeysInKeyOrder(t *testing.T) {
	s := tpOpen(t)
	_, err := s.TestOnlySeedTopicValues(context.Background(), store.TopicSeed{
		Owner: tpOwnerA, Keys: []store.TopicSeedKey{tpKeyOne, tpKeyTwo, tpKeys3}, Values: tpSeedValues(testkit.TopicStoreValues(1, testkit.TopicStoreValueMinSize))})
	if err != nil {
		t.Fatalf("seed: %v", err)
	}
	for _, folded := range []string{tpKeyOne.Folded, tpKeyTwo.Folded, tpKeys3.Folded} {
		page, err := s.ReadTopicGet(context.Background(), store.TopicGetQuery{Owner: tpOwnerA, FoldedKey: folded, AfterPosition: -1, Limit: 1})
		if err != nil || !page.Found || page.DisplayKey != tpKeyOne.Written || !slices.Equal(page.Aliases, []string{tpKeyTwo.Written, tpKeys3.Written}) {
			t.Errorf("get by %q: display %q, aliases %q, err %v", folded, page.DisplayKey, page.Aliases, err)
		}
	}
	list := tqListAll(t, s, tpOwnerA, 1)
	if len(list) != 1 || !slices.Equal(list[0].Aliases, []string{tpKeyTwo.Written, tpKeys3.Written}) {
		t.Errorf("list rows = %+v, want one Topic with both aliases", list)
	}
}

// TestTopicRead_ListKeysetOrdersByFoldedDisplayKey: a list reads an owner's
// Topics in folded code-point order (not creation, number or written order),
// at any page size, with each Topic's live count and the owner's usage from
// the same snapshot; an unknown owner reads as empty with zero usage.
func TestTopicRead_ListKeysetOrdersByFoldedDisplayKey(t *testing.T) {
	s := tpOpen(t)
	ctx := context.Background()
	tqSeedReadOrder(t, s, tpOwnerA)
	var wantKeys []string
	var wantFolded []string
	for _, k := range testkit.TopicReadOrderKeys {
		wantKeys, wantFolded = append(wantKeys, k.Written), append(wantFolded, k.Folded)
	}
	usage, err := s.TopicUsage(ctx, tpOwnerA)
	if err != nil {
		t.Fatalf("usage: %v", err)
	}
	for _, limit := range []int64{1, tqRemainderLimit, int64(len(wantKeys)), int64(len(wantKeys)) + 1} {
		rows := tqListAll(t, s, tpOwnerA, limit)
		if got := tqWrittenKeys(rows); !slices.Equal(got, wantKeys) {
			t.Errorf("limit %d: keys %q, want %q", limit, got, wantKeys)
		}
		for i, r := range rows {
			if r.FoldedKey != wantFolded[i] || r.Values != int64(i+1) || r.Aliases == nil || len(r.Aliases) != 0 {
				t.Errorf("limit %d: row %d = %+v, want folded %q, %d values, no aliases (non-nil)", limit, i, r, wantFolded[i], i+1)
			}
		}
	}
	page, err := s.ReadTopicList(ctx, store.TopicListQuery{Owner: tpOwnerA, Limit: tqRemainderLimit})
	if err != nil || !page.More || len(page.Topics) != tqRemainderLimit || page.Usage != usage {
		t.Errorf("first page = %+v (usage %+v), err %v, want %d rows, more, the owner's usage", page, usage, err, tqRemainderLimit)
	}
	if page, _ := s.ReadTopicList(ctx, store.TopicListQuery{Owner: tpOwnerA, Limit: 0}); !page.More || len(page.Topics) != 0 || page.Topics == nil || page.Usage != usage {
		t.Errorf("limit 0 = %+v, want more, no rows (non-nil) and usage", page)
	}
	if page, _ := s.ReadTopicList(ctx, store.TopicListQuery{Owner: tpOwnerA, AfterKey: wantFolded[len(wantFolded)-1], Limit: 0}); page.More {
		t.Errorf("limit 0 after the last key reports more")
	}
	page, err = s.ReadTopicList(ctx, store.TopicListQuery{Owner: tpOwnerB, Limit: tqRemainderLimit})
	if err != nil || page.More || page.Topics == nil || len(page.Topics) != 0 || page.Usage != (store.TopicUsage{}) {
		t.Errorf("unknown owner = %+v, err %v, want empty, non-nil, zero usage", page, err)
	}
}

// TestTopicRead_ListAfterADeletedAndRecreatedKey: a Topic deleted and then
// recreated under the same folded key is listed once, as the new Topic, in
// its key's place, and the old number reads as not found.
func TestTopicRead_ListAfterADeletedAndRecreatedKey(t *testing.T) {
	s := tpOpen(t)
	ctx := context.Background()
	tqSeedReadOrder(t, s, tpOwnerA)
	key := testkit.TopicReadOrderKeys[1]
	oldNumber := tpInt(t, s.DB(), `SELECT topic_number FROM topics WHERE topic_id = ?`, tpTopicID(t, s, tpOwnerA, key))
	tqDeleteTopic(t, s, tpOwnerA, key)

	if got := len(tqListAll(t, s, tpOwnerA, 1)); got != len(testkit.TopicReadOrderKeys)-1 {
		t.Errorf("after the delete %d Topics listed, want %d", got, len(testkit.TopicReadOrderKeys)-1)
	}
	if page, _ := s.ReadTopicGet(ctx, store.TopicGetQuery{Owner: tpOwnerA, ByNumber: true, TopicNumber: oldNumber, AfterPosition: -1, Limit: 1}); page.Found {
		t.Errorf("a deleted Topic's number reads as found")
	}
	tpDistinct(t, s, tpOwnerA, key, tqLongTopicValues)

	rows := tqListAll(t, s, tpOwnerA, 1)
	var wantKeys []string
	for _, k := range testkit.TopicReadOrderKeys {
		wantKeys = append(wantKeys, k.Written)
	}
	if !slices.Equal(tqWrittenKeys(rows), wantKeys) {
		t.Errorf("keys after recreation = %q, want %q", tqWrittenKeys(rows), wantKeys)
	}
	if rows[1].Values != tqLongTopicValues {
		t.Errorf("recreated Topic lists %d values, want %d", rows[1].Values, tqLongTopicValues)
	}
	page, err := s.ReadTopicGet(ctx, store.TopicGetQuery{Owner: tpOwnerA, FoldedKey: key.Folded, AfterPosition: -1, Limit: tqLongTopicValues + 1})
	if err != nil || !page.Found || page.TopicNumber == oldNumber || len(page.Values) != tqLongTopicValues {
		t.Errorf("get of the recreated key = number %d (old %d), %d values, err %v", page.TopicNumber, oldNumber, len(page.Values), err)
	}
}

// TestTopicRead_OwnersKeysetOrdersByIdentityWithUsage: owners lists the
// owners with a live Topic in ascending bytewise identity order (which
// differs from creation order), each with its usage, at any page size; an
// owner with no Topic, or only a deleted one, is not listed.
func TestTopicRead_OwnersKeysetOrdersByIdentityWithUsage(t *testing.T) {
	s := tpOpen(t)
	ctx := context.Background()
	idents := testkit.TopicOwnerIdentities(tqOwnerCount)
	for i := tqOwnerCount - 1; i >= 0; i-- {
		tpDistinct(t, s, testkit.TopicOwnerIdentityOf(i), tpKeyOne, i+1)
	}
	noTopic, deleted := testkit.TopicOwnerIdentityOf(tqOwnerCount), testkit.TopicOwnerIdentityOf(tqOwnerCount+1)
	tpEnsure(t, s, noTopic)
	tpDistinct(t, s, deleted, tpKeyOne, 1)
	tqDeleteTopic(t, s, deleted, tpKeyOne)

	for _, limit := range []int64{1, tqRemainderLimit, tqOwnerCount, tqOwnerCount + 1} {
		rows := tqOwnersAll(t, s, limit)
		if len(rows) != len(idents) {
			t.Fatalf("limit %d: %d owners, want %d", limit, len(rows), len(idents))
		}
		for i, r := range rows {
			usage, err := s.TopicUsage(ctx, idents[i])
			if err != nil || r.Owner != idents[i] || r.Usage != usage || usage.TopicsUsed != 1 {
				t.Errorf("limit %d: row %d = %+v, want %q with usage %+v (err %v)", limit, i, r, idents[i], usage, err)
			}
		}
	}
	page, err := s.ReadTopicOwners(ctx, store.TopicOwnersQuery{Limit: 0})
	if err != nil || !page.More || page.Owners == nil || len(page.Owners) != 0 {
		t.Errorf("limit 0 = %+v, err %v, want more and no owners (non-nil)", page, err)
	}
	if page, _ := s.ReadTopicOwners(ctx, store.TopicOwnersQuery{AfterOwner: idents[len(idents)-1], Limit: 0}); page.More {
		t.Errorf("limit 0 after the last owner reports more")
	}
	if page, _ := s.ReadTopicOwners(ctx, store.TopicOwnersQuery{AfterOwner: idents[len(idents)-1], Limit: 1}); page.Owners == nil || len(page.Owners) != 0 {
		t.Errorf("after the last owner = %+v, want an empty non-nil page", page)
	}
}

// TestTopicRead_OnlyLiveIsRead: a staged, an abandoned and a deleted Topic,
// and a value that is staged, removed or collapsed, read as absent by every
// read, and an owner whose only Topic is not live is not listed by owners.
func TestTopicRead_OnlyLiveIsRead(t *testing.T) {
	s := tpOpen(t)
	ctx := context.Background()
	db := s.DB()
	vals := testkit.TopicStoreValues(tqLongTopicValues, testkit.TopicStoreValueMinSize)

	// A published Topic of owner B whose values are staged in a second add
	// and then marked removed and collapsed (as write operations do).
	tpSeed(t, s, tpOwnerB, tpKeyOne, tpSeedValues(vals[:3]))

	// Owner A's only Topic is staged, then abandoned.
	a := tsBegin(t, s, tpKeyOne, vals)
	tsReady(t, a)
	hidden := func(what string) {
		t.Helper()
		page, err := s.ReadTopicGet(ctx, store.TopicGetQuery{Owner: tpOwnerA, FoldedKey: tpKeyOne.Folded, AfterPosition: -1, Limit: tqLongTopicValues})
		if err != nil || page.Found {
			t.Errorf("%s: get found the Topic (err %v)", what, err)
		}
		if page, err := s.ReadTopicGet(ctx, store.TopicGetQuery{Owner: tpOwnerA, ByNumber: true, TopicNumber: 1, AfterPosition: -1, Limit: tqLongTopicValues}); err != nil || page.Found {
			t.Errorf("%s: get by number found the Topic (err %v)", what, err)
		}
		if rows := tqListAll(t, s, tpOwnerA, 1); len(rows) != 0 {
			t.Errorf("%s: list shows %+v", what, rows)
		}
		for _, r := range tqOwnersAll(t, s, tqLongTopicValues) {
			if r.Owner == tpOwnerA {
				t.Errorf("%s: owners lists the owner of only a non-live Topic", what)
			}
		}
	}
	hidden("staged")
	if err := a.Release(ctx); err != nil {
		t.Fatalf("release: %v", err)
	}
	hidden("abandoned")

	// A deleted Topic of owner A, then values of owner B's Topic.
	tpDistinct(t, s, tpOwnerA, tpKeyTwo, 1)
	tqDeleteTopic(t, s, tpOwnerA, tpKeyTwo)
	hidden("deleted")

	idB := tpTopicID(t, s, tpOwnerB, tpKeyOne)
	get := store.TopicGetQuery{Owner: tpOwnerB, FoldedKey: tpKeyOne.Folded, AfterPosition: -1, Limit: tqLongTopicValues}
	if page, _ := s.ReadTopicGet(ctx, get); len(page.Values) != 3 {
		t.Fatalf("owner B reads %d values, want 3", len(page.Values))
	}
	for i, set := range []string{"removed = 1", "collapsed = 1"} {
		if _, err := db.Exec(`UPDATE topic_values SET `+set+` WHERE topic_id = ? AND position = (SELECT MIN(position) + ? FROM topic_values WHERE topic_id = ?)`, idB, i, idB); err != nil {
			t.Fatalf("mark a value: %v", err)
		}
	}
	page, err := s.ReadTopicGet(ctx, get)
	if err != nil || len(page.Values) != 1 || !slices.Equal(page.Values[0].Bytes, vals[2]) {
		t.Errorf("get after marking two values = %+v, err %v, want only the third", page.Values, err)
	}
}

// TestTopicRead_StagedValuesOfAnExistingTopicAreInvisible: values a staged
// add holds for a published Topic are not read until its publish, and the
// Topic's list count and the usage are unchanged; after the publish they are.
func TestTopicRead_StagedValuesOfAnExistingTopicAreInvisible(t *testing.T) {
	s := tpOpen(t)
	ctx := context.Background()
	vals := testkit.TopicStoreValues(tqLongTopicValues, testkit.TopicStoreValueMinSize)
	tpSeed(t, s, tpOwnerA, tpKeyOne, tpSeedValues(vals[:2]))
	before, _ := s.TopicUsage(ctx, tpOwnerA)

	a := tsBegin(t, s, tpKeyOne, vals[2:])
	tsReady(t, a)
	get := store.TopicGetQuery{Owner: tpOwnerA, FoldedKey: tpKeyOne.Folded}
	got, _ := tqGetAll(t, s, get, tqLongTopicValues)
	if len(got) != 2 {
		t.Errorf("while staged, get reads %d values, want 2", len(got))
	}
	if rows := tqListAll(t, s, tpOwnerA, 1); len(rows) != 1 || rows[0].Values != 2 {
		t.Errorf("while staged, list = %+v, want one Topic of 2 values", rows)
	}
	if page, _ := s.ReadTopicList(ctx, store.TopicListQuery{Owner: tpOwnerA, Limit: 1}); page.Usage != before {
		t.Errorf("while staged, usage = %+v, want %+v", page.Usage, before)
	}
	if _, err := a.Publish(ctx); err != nil {
		t.Fatalf("publish: %v", err)
	}
	got, _ = tqGetAll(t, s, get, 1)
	if !slices.EqualFunc(got, vals, slices.Equal[[]byte]) {
		t.Errorf("after publish get reads %d values, want all %d in call order", len(got), len(vals))
	}
	if rows := tqListAll(t, s, tpOwnerA, 1); rows[0].Values != tqLongTopicValues {
		t.Errorf("after publish list = %+v, want %d values", rows, tqLongTopicValues)
	}
}

// TestTopicRead_ReadsAreScopedToTheirOwner: two owners with the same folded
// key, and so the same owner-local number, read only their own values and
// Topics.
func TestTopicRead_ReadsAreScopedToTheirOwner(t *testing.T) {
	s := tpOpen(t)
	ctx := context.Background()
	valsA := testkit.TopicStoreValues(tqLongTopicValues, testkit.TopicStoreValueMinSize)
	valsB := testkit.TopicStoreValues(tqRemainderLimit, testkit.TopicStoreValueMinSize+1)
	tpSeed(t, s, tpOwnerA, tpKeyOne, tpSeedValues(valsA))
	tpSeed(t, s, tpOwnerB, tpKeyOne, tpSeedValues(valsB))
	tpDistinct(t, s, tpOwnerB, tpKeyTwo, 1)

	for owner, want := range map[string][][]byte{tpOwnerA: valsA, tpOwnerB: valsB} {
		byNumber, _ := tqGetAll(t, s, store.TopicGetQuery{Owner: owner, ByNumber: true, TopicNumber: 1}, tqLongTopicValues)
		byKey, _ := tqGetAll(t, s, store.TopicGetQuery{Owner: owner, FoldedKey: tpKeyOne.Folded}, tqLongTopicValues)
		for name, got := range map[string][][]byte{"by number": byNumber, "by key": byKey} {
			if !slices.EqualFunc(got, want, slices.Equal[[]byte]) {
				t.Errorf("%s reads %d values for its owner, want %d", name, len(got), len(want))
			}
		}
	}
	if rows := tqListAll(t, s, tpOwnerA, 1); len(rows) != 1 {
		t.Errorf("owner A lists %d Topics, want its 1", len(rows))
	}
	if rows := tqListAll(t, s, tpOwnerB, 1); len(rows) != 2 {
		t.Errorf("owner B lists %d Topics, want its 2", len(rows))
	}
	if page, _ := s.ReadTopicGet(ctx, store.TopicGetQuery{Owner: tpOwnerA, ByNumber: true, TopicNumber: 2, Limit: 1, AfterPosition: -1}); page.Found {
		t.Errorf("owner A reads owner B's second Topic by number")
	}
}

// TestTopicRead_StateDirFormsReadReadOnly: the state-directory forms answer
// as the open store does, read nothing from a directory with no database
// (and create none), and take no lease.
func TestTopicRead_StateDirFormsReadReadOnly(t *testing.T) {
	ctx := context.Background()
	empty := t.TempDir()
	if p, err := store.ReadTopicGetStateDir(ctx, empty, store.TopicGetQuery{Owner: tpOwnerA, FoldedKey: tpKeyOne.Folded, AfterPosition: -1, Limit: 1}); err != nil || p.Found {
		t.Errorf("get with no database = %+v, err %v", p, err)
	}
	if p, err := store.ReadTopicListStateDir(ctx, empty, store.TopicListQuery{Owner: tpOwnerA, Limit: 1}); err != nil || p.Topics == nil || len(p.Topics) != 0 || p.More || p.Usage != (store.TopicUsage{}) {
		t.Errorf("list with no database = %+v, err %v", p, err)
	}
	if p, err := store.ReadTopicOwnersStateDir(ctx, empty, store.TopicOwnersQuery{Limit: 1}); err != nil || p.Owners == nil || len(p.Owners) != 0 || p.More {
		t.Errorf("owners with no database = %+v, err %v", p, err)
	}
	if entries, _ := os.ReadDir(empty); len(entries) != 0 {
		t.Errorf("a read created %d files in the state directory", len(entries))
	}

	dir := t.TempDir()
	s, _ := tpOpenIn(t, dir)
	tqSeedReadOrder(t, s, tpOwnerA)
	want := tqListAll(t, s, tpOwnerA, 1)
	var got []store.TopicListRow
	q := store.TopicListQuery{Owner: tpOwnerA, Limit: 1}
	for {
		p, err := store.ReadTopicListStateDir(ctx, dir, q)
		if err != nil {
			t.Fatalf("list from the state directory: %v", err)
		}
		got = append(got, p.Topics...)
		if !p.More {
			break
		}
		q.AfterKey = p.Topics[len(p.Topics)-1].FoldedKey
	}
	if !slices.EqualFunc(got, want, func(a, b store.TopicListRow) bool {
		return a.FoldedKey == b.FoldedKey && a.DisplayKey == b.DisplayKey && a.Values == b.Values
	}) {
		t.Errorf("state-directory list = %+v, want %+v", got, want)
	}
	if p, err := store.ReadTopicGetStateDir(ctx, dir, store.TopicGetQuery{Owner: tpOwnerA, FoldedKey: testkit.TopicReadOrderKeys[0].Folded, AfterPosition: -1, Limit: 2}); err != nil || !p.Found || len(p.Values) != 1 {
		t.Errorf("state-directory get = %+v, err %v", p, err)
	}
	if p, err := store.ReadTopicOwnersStateDir(ctx, dir, store.TopicOwnersQuery{Limit: 2}); err != nil || len(p.Owners) != 1 || p.Owners[0].Owner != tpOwnerA {
		t.Errorf("state-directory owners = %+v, err %v", p, err)
	}
}

// ---------------------------------------------------------------------
// Status counts (topic_status.go: ReadTopicOwnerStatus and
// ReadTopicAdminStatus). Pending figures only: the
// failed and awaiting predicates are written there, and their behavioural
// proofs belong to the operations that can make those states. The statements'
// plans are schema_plan_test.go's.
// ---------------------------------------------------------------------

// tstRead reads owner's status figures, which must succeed.
func tstRead(t *testing.T, s *store.Store, owner string) store.TopicOwnerStatus {
	t.Helper()
	st, err := s.ReadTopicOwnerStatus(context.Background(), owner)
	if err != nil {
		t.Fatalf("owner status of %q: %v", owner, err)
	}
	return st
}

// tstAdmin reads admin's totals, which must succeed.
func tstAdmin(t *testing.T, s *store.Store) store.TopicAdminStatus {
	t.Helper()
	st, err := s.ReadTopicAdminStatus(context.Background())
	if err != nil {
		t.Fatalf("admin status: %v", err)
	}
	return st
}

// tstWantOwner fails unless owner's usage equals its counters (TopicUsage)
// and its not-yet-searchable count is wantNotYet, with nothing awaiting.
func tstWantOwner(t *testing.T, what string, s *store.Store, owner string, wantNotYet int64) {
	t.Helper()
	usage, err := s.TopicUsage(context.Background(), owner)
	if err != nil {
		t.Fatalf("usage of %q: %v", owner, err)
	}
	if got, want := tstRead(t, s, owner), (store.TopicOwnerStatus{Usage: usage, NotYetSearchable: wantNotYet}); got != want {
		t.Errorf("%s: owner status of %q = %+v, want %+v", what, owner, got, want)
	}
}

// tstWantAdmin fails unless admin's totals are wantPending, 0 failed, 0 awaiting.
func tstWantAdmin(t *testing.T, what string, s *store.Store, wantPending int64) {
	t.Helper()
	if got, want := tstAdmin(t, s), (store.TopicAdminStatus{Pending: wantPending}); got != want {
		t.Errorf("%s: admin status = %+v, want %+v", what, got, want)
	}
}

// tstSetModel records the Topic embedding state's current model.
func tstSetModel(t *testing.T, db *sql.DB, model string) {
	t.Helper()
	if _, err := db.Exec(`UPDATE topic_embedding_state SET current_model = ? WHERE id = 1`, model); err != nil {
		t.Fatalf("record the current model: %v", err)
	}
}

// tstNotCurrent is the oracle: per owner number, the live values with no
// vector of model current (every live value when current is ""), by the
// liveness rule restated here from the rows (staged_by, the two marks and the
// stored Topic), independent of the store's SQL.
func tstNotCurrent(t *testing.T, db *sql.DB, current string) map[int64]int64 {
	t.Helper()
	rows, err := db.Query(`SELECT v.owner_id, v.vector_model, v.removed, v.removed_by IS NOT NULL, rs.state,
			v.collapsed, v.collapsed_by IS NOT NULL, cs.state, v.staged_by IS NOT NULL, ss.state, tp.state, m.state
		FROM topic_values v JOIN topics tp ON tp.topic_id = v.topic_id
		LEFT JOIN topic_stages ss ON ss.stage_id = v.staged_by
		LEFT JOIN topic_stages rs ON rs.stage_id = v.removed_by
		LEFT JOIN topic_stages cs ON cs.stage_id = v.collapsed_by
		LEFT JOIN topics m ON m.topic_id = tp.merged_into`)
	if err != nil {
		t.Fatalf("oracle read: %v", err)
	}
	defer rows.Close()
	out := map[int64]int64{}
	for rows.Next() {
		var owner int64
		var model, rState, cState, sState, tState, mState sql.NullString
		var removed, collapsed, rBy, cBy, staged bool
		if err := rows.Scan(&owner, &model, &removed, &rBy, &rState, &collapsed, &cBy, &cState, &staged, &sState, &tState, &mState); err != nil {
			t.Fatalf("oracle scan: %v", err)
		}
		inForce := func(set, by bool, state sql.NullString) bool { return set && (!by || state.String == "published") }
		live := (!staged || sState.String == "published") && !inForce(removed, rBy, rState) && !inForce(collapsed, cBy, cState) &&
			(tState.String == "live" || (tState.String == "merged" && mState.String == "live"))
		if live && (current == "" || model.String != current) {
			out[owner]++
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("oracle rows: %v", err)
	}
	return out
}

// TestTopicStatus_OwnerAndAdminFigures: two owners with different Topic,
// value and byte totals, written by the add path. Each owner's figures are
// its own usage counters (after every add) and its own live values, all not
// yet searchable; adding to the other owner changes neither the first
// owner's figures nor its figures' value; admin's pending is every owner's
// live values, with nothing failed or awaiting.
func TestTopicStatus_OwnerAndAdminFigures(t *testing.T) {
	s := tpOpen(t)
	vals := testkit.TopicStoreValues(7, testkit.TopicStoreValueMinSize)

	tpAdd(t, s, tpOwnerA, tpKeyOne, vals[:2])
	tstWantOwner(t, "A, first add", s, tpOwnerA, 2)
	tstWantAdmin(t, "A alone", s, 2)
	aAlone := tstRead(t, s, tpOwnerA)

	tpAdd(t, s, tpOwnerB, tpKeyTwo, vals[:5])
	tstWantOwner(t, "B, first add", s, tpOwnerB, 5)
	if got := tstRead(t, s, tpOwnerA); got != aAlone {
		t.Errorf("owner A's figures changed when B added: %+v, was %+v", got, aAlone)
	}
	tstWantAdmin(t, "A and B", s, 7)

	tpAdd(t, s, tpOwnerA, tpKeyOne, vals[1:4]) // one already present
	tpAdd(t, s, tpOwnerA, tpKeys3, vals[:1])   // a second Topic
	tstWantOwner(t, "A, more adds", s, tpOwnerA, 5)
	if got := tstRead(t, s, tpOwnerA).Usage; got.TopicsUsed != 2 || got.ValuesUsed != 5 {
		t.Errorf("owner A's usage = %+v, want 2 Topics and 5 values", got)
	}
	tstWantOwner(t, "B, unchanged by A's adds", s, tpOwnerB, 5)
	tstWantAdmin(t, "after A's adds", s, 10)
	tpCheckCounters(t, s, tpOwnerA)
	tpCheckCounters(t, s, tpOwnerB)
}

// TestTopicStatus_UnknownOwnerReadsZerosAndCreatesNothing: an identity with
// no owner record (also on a store with other owners, and by a near
// spelling of one that has a record) reads all zero and writes nothing;
// admin's totals over an empty store are zero.
func TestTopicStatus_UnknownOwnerReadsZerosAndCreatesNothing(t *testing.T) {
	s := tpOpen(t)
	db := s.DB()
	tstWantAdmin(t, "empty store", s, 0)
	tpAdd(t, s, tpOwnerA, tpKeyOne, testkit.TopicStoreValues(2, testkit.TopicStoreValueMinSize))
	before := tpState(t, db)
	for _, owner := range []string{tpOwnerB, strings.ToUpper(tpOwnerA), ""} {
		if got := tstRead(t, s, owner); got != (store.TopicOwnerStatus{}) {
			t.Errorf("owner status of unknown %q = %+v, want zeros", owner, got)
		}
	}
	tstWantAdmin(t, "owner A's values only", s, 2)
	if after := tpState(t, db); after != before {
		t.Errorf("status reads changed the database: %+v, was %+v", after, before)
	}
}

// TestTopicStatus_ReadOnlyStoreAndCancelledContext: both reads work on a
// store opened read-only, with the same figures as the open store and
// nothing written; a cancelled context gives an error and no figures.
func TestTopicStatus_ReadOnlyStoreAndCancelledContext(t *testing.T) {
	dir := t.TempDir()
	s, _ := tpOpenIn(t, dir)
	tpAdd(t, s, tpOwnerA, tpKeyOne, testkit.TopicStoreValues(3, testkit.TopicStoreValueMinSize))
	tpAdd(t, s, tpOwnerB, tpKeyOne, testkit.TopicStoreValues(1, testkit.TopicStoreValueMinSize))
	wantA, wantAdmin := tstRead(t, s, tpOwnerA), tstAdmin(t, s)
	before := tpState(t, s.DB())

	ro, err := store.OpenReadOnly(dir)
	if err != nil {
		t.Fatalf("OpenReadOnly: %v", err)
	}
	defer func() { _ = ro.Close() }()
	if got, err := ro.ReadTopicOwnerStatus(context.Background(), tpOwnerA); err != nil || got != wantA {
		t.Errorf("read-only owner status = (%+v, %v), want (%+v, nil)", got, err, wantA)
	}
	if got, err := ro.ReadTopicOwnerStatus(context.Background(), "nobody"); err != nil || got != (store.TopicOwnerStatus{}) {
		t.Errorf("read-only unknown owner status = (%+v, %v), want zeros", got, err)
	}
	if got, err := ro.ReadTopicAdminStatus(context.Background()); err != nil || got != wantAdmin {
		t.Errorf("read-only admin status = (%+v, %v), want (%+v, nil)", got, err, wantAdmin)
	}

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	for name, st := range map[string]*store.Store{"open": s, "read-only": ro} {
		if got, err := st.ReadTopicOwnerStatus(cancelled, tpOwnerA); err == nil || got != (store.TopicOwnerStatus{}) {
			t.Errorf("%s store, cancelled owner status = (%+v, %v), want an error and no figures", name, got, err)
		}
		if got, err := st.ReadTopicAdminStatus(cancelled); err == nil || got != (store.TopicAdminStatus{}) {
			t.Errorf("%s store, cancelled admin status = (%+v, %v), want an error and no figures", name, got, err)
		}
	}
	if after := tpState(t, s.DB()); after != before {
		t.Errorf("status reads changed the database: %+v, was %+v", after, before)
	}
}

// tstWorld is the mixed population of TestTopicStatus_OnlyLiveValuesCount.
type tstWorld struct {
	liveA, liveB int64 // live values of each owner
	numbers      []int64
	heldB        *store.StagedTopicAdd // owner B's staged add, held before its publish
}

// tstBuildWorld writes owner A's Topics (a live one with marked values, one
// deleted, one merged into the live one, one merged into the deleted one and
// one whose staged add was abandoned by an expired lease) and owner B's (a
// live one and one staged add held, unpublished), and returns the live
// figures worked out from what was written.
func tstBuildWorld(t *testing.T, s *store.Store, clock *tpFakeTime) tstWorld {
	t.Helper()
	ctx, db := context.Background(), s.DB()
	keys := make([]store.TopicSeedKey, 5)
	for i := range keys { // derived from the fixture's key, so none is a literal here
		written := fmt.Sprintf("%s %d", testkit.TopicStoreKeys[0].Written, i)
		keys[i] = store.TopicSeedKey{Written: written, Folded: strings.ToLower(written)}
	}
	v := testkit.TopicStoreValues(10, testkit.TopicStoreValueMinSize)
	exec := func(q string, args ...any) {
		if _, err := db.Exec(q, args...); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	stage := func(owner, state string) int64 {
		res, err := db.Exec(`INSERT INTO topic_stages (owner_id, kind, state) VALUES (?, 'remove', ?)`, tpOwnerID(t, s, owner), state)
		if err != nil {
			t.Fatalf("insert a %s stage: %v", state, err)
		}
		id, _ := res.LastInsertId()
		return id
	}

	// Owner A: five Topics of values, then marks, states and an abandoned stage.
	for i := 0; i < 5; i++ {
		tpAdd(t, s, tpOwnerA, keys[i], v[:[]int{8, 4, 3, 3, 2}[i]])
	}
	topics := make([]int64, 5)
	nums := make([][]int64, 5)
	for i := range topics {
		topics[i] = tpTopicID(t, s, tpOwnerA, keys[i])
		for _, r := range tpValueRows(t, db, topics[i]) {
			nums[i] = append(nums[i], r.Number)
		}
	}
	setMark := func(col string, number int64, by any) {
		exec(`UPDATE topic_values SET `+col+` = 1, `+col+`_by = ? WHERE value_number = ?`, by, number)
	}
	setMark("removed", nums[0][0], nil)                        // removed by a visible commit: not live
	setMark("collapsed", nums[0][1], nil)                      // collapsed: not live
	setMark("removed", nums[0][2], stage(tpOwnerA, "staging")) // a mark not in force: live
	setMark("removed", nums[0][3], stage(tpOwnerA, "published"))
	setMark("collapsed", nums[0][4], stage(tpOwnerA, "abandoned")) // a mark not in force: live
	exec(`UPDATE topics SET state = 'deleted' WHERE topic_id = ?`, topics[2])
	exec(`UPDATE topics SET state = 'merged', merged_into = ?, merge_offset = 0 WHERE topic_id = ?`, topics[0], topics[3])
	exec(`UPDATE topics SET state = 'merged', merged_into = ?, merge_offset = 0 WHERE topic_id = ?`, topics[2], topics[4])
	// 8 values less 3 not in force, 4, nothing, 3 under a live merge target, nothing.
	liveA := int64(8 - 3 + 4 + 0 + 3 + 0)

	// A staged add of owner A, abandoned by an expired lease at A's next write.
	a, err := s.BeginStagedTopicAdd(ctx, tpAddReq(tpOwnerA, keys[1], v[4:7]))
	if err != nil {
		t.Fatalf("begin A's staged add: %v", err)
	}
	tsReady(t, a)
	abandoned := tsStageID(t, db)
	if got := tpInt(t, db, `SELECT COUNT(*) FROM topic_values WHERE staged_by = ?`, abandoned); got != 3 {
		t.Fatalf("premise: %d staged rows, want 3", got)
	}
	clock.Advance(s.TopicLeasePeriod())
	tpAdd(t, s, tpOwnerA, keys[1], v[7:8]) // abandons the stage
	liveA++
	if got := tlStageState(t, db, abandoned); got != store.TopicStageAbandoned {
		t.Fatalf("premise: stage state %q, want abandoned", got)
	}

	// Owner B: a live Topic and a held staged add of three more values.
	tpAdd(t, s, tpOwnerB, keys[0], v[:6])
	b, err := s.BeginStagedTopicAdd(ctx, tpAddReq(tpOwnerB, keys[0], v[6:9]))
	if err != nil {
		t.Fatalf("begin B's staged add: %v", err)
	}
	tsReady(t, b)
	if got := tpInt(t, db, `SELECT COUNT(*) FROM topic_stages WHERE state = 'staging' AND owner_id = ? AND kind = 'add'`, tpOwnerID(t, s, tpOwnerB)); got != 1 {
		t.Fatalf("premise: owner B holds %d staging add stages, want 1", got)
	}
	var all []int64
	for _, n := range nums {
		all = append(all, n...)
	}
	return tstWorld{liveA: liveA, liveB: 6, numbers: all, heldB: b}
}

// TestTopicStatus_OnlyLiveValuesCount: removed, collapsed, deleted-Topic,
// merged-into-a-deleted-Topic, held-stage and abandoned-stage values are
// never counted, while a mark of a stage that is not published, and a
// Topic merged into a live one, leave their values live. With no current
// model every live value is pending and not yet searchable, whatever
// vectors are recorded; the figures equal an independent restatement of
// the liveness rule over the rows, per owner and in total, and the held
// stage's three values join B's only at publish.
func TestTopicStatus_OnlyLiveValuesCount(t *testing.T) {
	s, _, clock := tpOpenTimed(t)
	db, ctx := s.DB(), context.Background()
	w := tstBuildWorld(t, s, clock)
	idA, idB := tpOwnerID(t, s, tpOwnerA), tpOwnerID(t, s, tpOwnerB)

	oracle := tstNotCurrent(t, db, "")
	if oracle[idA] != w.liveA || oracle[idB] != w.liveB {
		t.Fatalf("premise: the oracle counts (%d, %d) live values, the world was built with (%d, %d)", oracle[idA], oracle[idB], w.liveA, w.liveB)
	}
	tstWantAdmin(t, "no model recorded", s, w.liveA+w.liveB)
	if got := tstRead(t, s, tpOwnerA).NotYetSearchable; got != w.liveA {
		t.Errorf("owner A not yet searchable = %d, want its %d live values", got, w.liveA)
	}
	if got := tstRead(t, s, tpOwnerB); got.NotYetSearchable != w.liveB || got.AwaitingReembed != 0 {
		t.Errorf("owner B status = %+v, want %d not yet searchable and nothing awaiting", got, w.liveB)
	}

	// Recorded vectors count for nothing while no model is recorded: every
	// live value stays pending, and the removed value's vector changes nothing.
	alpha := testkit.UpgradeFakeModelIDAlpha
	if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerA, alpha, w.numbers[:6], tpVectorOf)); err != nil {
		t.Fatalf("seed recorded vectors: %v", err)
	}
	tstWantAdmin(t, "vectors recorded, no model", s, w.liveA+w.liveB)
	if got := tstRead(t, s, tpOwnerA).NotYetSearchable; got != w.liveA {
		t.Errorf("owner A not yet searchable with recorded vectors and no model = %d, want %d", got, w.liveA)
	}

	// Publishing B's held stage makes its three values live in one step.
	if _, err := w.heldB.Publish(ctx); err != nil {
		t.Fatalf("publish B's held stage: %v", err)
	}
	if got := tstRead(t, s, tpOwnerB).NotYetSearchable; got != w.liveB+3 {
		t.Errorf("owner B not yet searchable after publish = %d, want %d", got, w.liveB+3)
	}
	tstWantAdmin(t, "after B's publish", s, w.liveA+w.liveB+3)
	tstWantOwner(t, "B after publish", s, tpOwnerB, w.liveB+3)
}

// TestTopicStatus_CurrentModelMakesRecordedVectorsSearchable: once a current
// Topic model is recorded, a live value whose row records a vector of that
// model is searchable and the others (another model's vector, none, and a
// vector in vec0 that its row does not record) are not yet searchable and
// pending; a non-live value's vector moves nothing. The figures equal the
// oracle over the mixed population for each current model.
func TestTopicStatus_CurrentModelMakesRecordedVectorsSearchable(t *testing.T) {
	s, _, clock := tpOpenTimed(t)
	db, ctx := s.DB(), context.Background()
	w := tstBuildWorld(t, s, clock)
	idA, idB := tpOwnerID(t, s, tpOwnerA), tpOwnerID(t, s, tpOwnerB)
	alpha, beta := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta

	// A's first Topic (positions 0 to 7: the first four are not live, the
	// rest are) is recorded under alpha; two of its live values also under
	// beta in vec0 only (unrecorded); the next Topic's first value under beta.
	first := w.numbers[:8]
	if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerA, alpha, first, tpVectorOf)); err != nil {
		t.Fatalf("seed alpha vectors: %v", err)
	}
	if _, err := s.TestOnlySeedUnrecordedTopicVectors(ctx, tpVectorSeed(tpOwnerA, beta, first[5:7], tpVectorOf)); err != nil {
		t.Fatalf("seed unrecorded vectors: %v", err)
	}
	if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerA, beta, w.numbers[8:9], tpVectorOf)); err != nil {
		t.Fatalf("seed a beta vector: %v", err)
	}

	for _, tc := range []struct {
		name, model string
		searchable  int64 // live values of A recorded under the current model
	}{
		{"no current model with recorded vectors", "", 0},
		{"alpha", alpha, 5}, // the live ones among the eight: positions 2 and 4 (marks not in force) and 5 to 7
		{"beta", beta, 1},   // the one recorded; the two in vec0 only are not
		{"no recorded vectors of this model", "model-without-vectors", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.model == "" {
				if _, err := db.Exec(`UPDATE topic_embedding_state SET current_model = NULL WHERE id = 1`); err != nil {
					t.Fatal(err)
				}
			} else {
				tstSetModel(t, db, tc.model)
			}
			oracle := tstNotCurrent(t, db, tc.model)
			wantA, wantB := oracle[idA], oracle[idB]
			if got := tstRead(t, s, tpOwnerA).NotYetSearchable; got != wantA {
				t.Errorf("owner A not yet searchable = %d, oracle %d", got, wantA)
			}
			if got := tstRead(t, s, tpOwnerB).NotYetSearchable; got != wantB {
				t.Errorf("owner B not yet searchable = %d, oracle %d", got, wantB)
			}
			if wantB != w.liveB {
				t.Errorf("owner B has no vectors, oracle %d, want all %d live values pending", wantB, w.liveB)
			}
			if got, want := tstAdmin(t, s), (store.TopicAdminStatus{Pending: wantA + wantB}); got != want {
				t.Errorf("admin status = %+v, want %+v", got, want)
			}
			if got := w.liveA - tstRead(t, s, tpOwnerA).NotYetSearchable; got != tc.searchable {
				t.Errorf("owner A searchable values = %d, want %d", got, tc.searchable)
			}
		})
	}
}

// Non-live and failed backlog rows occur in overlapping sparse correction
// sets. Each must be subtracted once, including staged and collapsed rows.
func TestTopicStatus_BacklogSparseCorrections(t *testing.T) {
	s, _, clock := tpOpenTimed(t)
	ctx := context.Background()
	a, b := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta
	if err := s.RecordTopicModelAtNormalStart(ctx, a); err != nil {
		t.Fatal(err)
	}
	w := tstBuildWorld(t, s, clock)
	for _, owner := range []string{tpOwnerA, tpOwnerB} {
		rows, err := s.DB().Query(`SELECT value_number FROM topic_values WHERE owner_id = ? ORDER BY value_number`, tpOwnerID(t, s, owner))
		if err != nil {
			t.Fatal(err)
		}
		var nums []int64
		for rows.Next() {
			var n int64
			if err := rows.Scan(&n); err != nil {
				t.Fatal(err)
			}
			nums = append(nums, n)
		}
		if err := rows.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(owner, a, nums, tpVectorOf)); err != nil {
			t.Fatal(err)
		}
	}
	for _, owner := range []string{tpOwnerA, tpOwnerB} {
		if _, err := s.TestOnlyReconcileTopicAwaitingPurge(ctx, owner); err != nil {
			t.Fatal(err)
		}
	}
	// Fail while both values are live, then restore the fixture's removed
	// prefix. Only the live failure corrects the status totals.
	teExec(t, s, `UPDATE topic_values SET removed=0 WHERE value_number=?`, w.numbers[0])
	teRefuse(t, s, a, w.numbers[0], w.numbers[7])
	teExec(t, s, `UPDATE topic_values SET removed=1 WHERE value_number=?`, w.numbers[0])
	if err := s.RecordTopicModelAtUpgradeStart(ctx, b); err != nil {
		t.Fatal(err)
	}
	for _, phase := range []string{store.TopicPhaseMessageUpgrade, store.TopicPhaseReembed} {
		if phase == store.TopicPhaseReembed {
			if _, err := s.StartTopicReembedPhase(ctx, b); err != nil {
				t.Fatal(err)
			}
		}
		oracle := tstNotCurrent(t, s.DB(), b)
		for _, owner := range []string{tpOwnerA, tpOwnerB} {
			if got := tstRead(t, s, owner).NotYetSearchable; got != oracle[tpOwnerID(t, s, owner)] {
				t.Fatalf("%s owner count=%d want %d", phase, got, oracle[tpOwnerID(t, s, owner)])
			}
		}
		if got := tstAdmin(t, s); got.Pending != 0 || got.Failed != 1 {
			t.Fatalf("%s overlapping corrections=%+v want no pending and one live failed", phase, got)
		}
	}
}

// TestTopicStatus_StagedCreatedTopicCountsOnlyAtPublish: the values of a
// staged add that creates a Topic (state staged, every value carrying the
// stage) are not counted while the stage is held, nor after its lease expires
// and the owner's next write abandons it (the Topic is then deleted); a
// second such add counts all of its values at its publish and in one step.
func TestTopicStatus_StagedCreatedTopicCountsOnlyAtPublish(t *testing.T) {
	s, _, clock := tpOpenTimed(t)
	db, ctx := s.DB(), context.Background()
	vals := testkit.TopicStoreValues(6, testkit.TopicStoreValueMinSize)
	tpAdd(t, s, tpOwnerA, tpKeyOne, vals[:2])
	tpAdd(t, s, tpOwnerB, tpKeyOne, vals[:1])
	assertFigures := func(what string, wantA, wantB int64) {
		t.Helper()
		tstWantOwner(t, what, s, tpOwnerA, wantA)
		tstWantOwner(t, what, s, tpOwnerB, wantB)
		tstWantAdmin(t, what, s, wantA+wantB)
	}
	assertFigures("before", 2, 1)

	// Held, then abandoned by B's own next write once the lease has expired.
	held, err := s.BeginStagedTopicAdd(ctx, tpAddReq(tpOwnerB, tpKeyTwo, vals[:4]))
	if err != nil {
		t.Fatalf("begin the staged add: %v", err)
	}
	tsReady(t, held)
	stage := tsStageID(t, db)
	if got := tsStagedRows(t, db, tpTopicID(t, s, tpOwnerB, tpKeyTwo), stage); got != 4 {
		t.Fatalf("premise: %d staged rows, want 4", got)
	}
	assertFigures("held", 2, 1)
	clock.Advance(s.TopicLeasePeriod())
	assertFigures("lease expired, not yet abandoned", 2, 1)
	tpAdd(t, s, tpOwnerB, tpKeys3, vals[:1])
	if got := tlStageState(t, db, stage); got != store.TopicStageAbandoned {
		t.Fatalf("premise: stage state %q, want abandoned", got)
	}
	if got := tpInt(t, db, `SELECT COUNT(*) FROM topic_values WHERE staged_by = ?`, stage); got != 4 {
		t.Fatalf("premise: the abandoned stage's %d rows are gone, want them left for clean-up", got)
	}
	assertFigures("abandoned", 2, 2)

	// Held, then published: every value at once.
	next, err := s.BeginStagedTopicAdd(ctx, tpAddReq(tpOwnerB, tpKeyTwo, vals[:5]))
	if err != nil {
		t.Fatalf("begin the second staged add: %v", err)
	}
	tsReady(t, next)
	assertFigures("second held", 2, 2)
	if _, err := next.Publish(ctx); err != nil {
		t.Fatalf("publish: %v", err)
	}
	assertFigures("published", 2, 7)
}

// tstSeedBulk seeds count distinct values into the Topic of key for owner, and
// returns how long the seed took.
func tstSeedBulk(t *testing.T, s *store.Store, owner string, key store.TopicSeedKey, count int) time.Duration {
	t.Helper()
	begin := time.Now()
	tpSeed(t, s, owner, key, tpSeedValues(testkit.TopicStoreBulkValues(count)))
	return time.Since(begin)
}

// TestTopicStatus_BulkReadsStayInsideTheProbeDeadline: at a large seeded size
// (value rows seeded in bulk through the test-only entry point, a share of
// them marked removed or collapsed or recorded under the current model, one
// owner small and one large) the owner and admin reads each answer well
// inside the 500 ms probe deadline, so they count from the indexes and
// subtract the sparse non-live sets (the plans are schema_plan_test.go's).
// The figures are logged; the assertion is loose, against load on the host.
func TestTopicStatus_BulkReadsStayInsideTheProbeDeadline(t *testing.T) {
	const bulk, small = 50_000, 100
	s := tpOpen(t)
	db := s.DB()
	seedTime := tstSeedBulk(t, s, tpOwnerA, tpKeyOne, bulk)
	tstSeedBulk(t, s, tpOwnerB, tpKeyOne, small)
	const model = "bulk-model"
	tstSetModel(t, db, model)
	// Every 10th value is recorded under the current model, every 100th
	// removed, every 250th collapsed (raw marks, as the operations that make them
	// will leave them).
	for _, q := range []string{
		`UPDATE topic_values SET vector_model = ?, vector_key_version = (SELECT key_version FROM topics t WHERE t.topic_id = topic_values.topic_id) WHERE value_number % 10 = 0`,
		`UPDATE topic_values SET removed = 1 WHERE value_number % 100 = 0 AND ? <> ''`,
		`UPDATE topic_values SET collapsed = 1 WHERE value_number % 250 = 0 AND ? <> ''`,
	} {
		if _, err := db.Exec(q, model); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	idA, idB := tpOwnerID(t, s, tpOwnerA), tpOwnerID(t, s, tpOwnerB)
	oracle := tstNotCurrent(t, db, model)

	median := func(read func()) (time.Duration, []time.Duration) {
		var runs []time.Duration
		for i := 0; i < 3; i++ {
			begin := time.Now()
			read()
			runs = append(runs, time.Since(begin))
		}
		sorted := slices.Clone(runs)
		slices.Sort(sorted)
		return sorted[1], runs
	}
	var gotA, gotB store.TopicOwnerStatus
	var gotAdmin store.TopicAdminStatus
	ownerMed, ownerRuns := median(func() { gotA = tstRead(t, s, tpOwnerA); gotB = tstRead(t, s, tpOwnerB) })
	adminMed, adminRuns := median(func() { gotAdmin = tstAdmin(t, s) })
	t.Logf("%d + %d values seeded in %v; owner reads (A and B) %v, admin reads %v", bulk, small, seedTime, ownerRuns, adminRuns)

	if gotA.NotYetSearchable != oracle[idA] || gotB.NotYetSearchable != oracle[idB] {
		t.Errorf("not yet searchable = (%d, %d), oracle (%d, %d)", gotA.NotYetSearchable, gotB.NotYetSearchable, oracle[idA], oracle[idB])
	}
	if want := (store.TopicAdminStatus{Pending: oracle[idA] + oracle[idB]}); gotAdmin != want {
		t.Errorf("admin status = %+v, want %+v", gotAdmin, want)
	}
	if ownerMed > availability.DefaultProbeTimeout || adminMed > availability.DefaultProbeTimeout {
		t.Errorf("median owner reads of two owners %v, admin reads %v: not inside the %v probe deadline",
			ownerMed, adminMed, availability.DefaultProbeTimeout)
	}
}

// ---------------------------------------------------------------------
// The staged remove (topic_remove.go StagedTopicRemove)
// ---------------------------------------------------------------------

// tsrBegin takes owner A's lease for a staged remove of vals under key.
func tsrBegin(t *testing.T, s *store.Store, key store.TopicSeedKey, vals [][]byte) *store.StagedTopicRemove {
	t.Helper()
	r, err := s.BeginStagedTopicRemove(context.Background(), store.TopicRemoveRequest{Owner: tpOwnerA, FoldedKey: key.Folded, Values: vals})
	if err != nil {
		t.Fatalf("begin the staged remove: %v", err)
	}
	return r
}

// tsrCheck runs the remove's check, which must find something to stage.
func tsrCheck(t *testing.T, r *store.StagedTopicRemove) {
	t.Helper()
	if err := r.Check(context.Background()); err != nil {
		t.Fatalf("check: %v", err)
	}
	if r.Nothing() {
		t.Fatalf("premise: the check found nothing to remove")
	}
}

// tsrReady begins a staged remove of vals under key and runs its check and
// staging, returning it with its stage's number.
func tsrReady(t *testing.T, s *store.Store, key store.TopicSeedKey, vals [][]byte) (*store.StagedTopicRemove, int64) {
	t.Helper()
	r := tsrBegin(t, s, key, vals)
	stage := tpInt(t, s.DB(), `SELECT MAX(stage_id) FROM topic_stages WHERE kind = ?`, store.TopicStageRemove)
	tsrCheck(t, r)
	if err := r.Stage(context.Background()); err != nil {
		t.Fatalf("stage: %v", err)
	}
	return r, stage
}

// tsrMarks is how many value rows of the Topic the stage marked removed.
func tsrMarks(t *testing.T, db *sql.DB, topicID, stageID int64) int64 {
	t.Helper()
	return tpInt(t, db, `SELECT COUNT(*) FROM topic_values WHERE topic_id = ? AND removed = 1 AND removed_by = ?`, topicID, stageID)
}

// tsrStagingBatches is the committed staging transactions the recorder holds.
func tsrStagingBatches(rec *testkit.TopicTxRecorder) []store.TopicTxStats {
	return slices.DeleteFunc(tsOfKind(rec, store.TopicTxStaging), func(r store.TopicTxStats) bool { return !r.Committed })
}

// tsrWantState fails unless the Topic's reads, usage and counts show exactly
// want of its values (the Topic kept), with every counter equal to its
// recomputed total.
func tsrWantState(t *testing.T, what string, s *store.Store, w trmWorldInfo, topic int64, want [][]byte) {
	t.Helper()
	trmWantReads(t, what, s, tpOwnerA, tpKeyOne, w.Number, want)
	trmWantStatus(t, what, s, tpOwnerA)
	if got, wantUsage := trmUsage(t, s, tpOwnerA), w.Base; got.ValuesUsed != wantUsage.ValuesUsed+int64(len(want)) ||
		got.BytesUsed != wantUsage.BytesUsed+tpInt(t, s.DB(), `SELECT COALESCE(SUM(key_bytes), 0) FROM topic_keys WHERE topic_id = ?`, topic)+tpBytesOf(want) {
		t.Errorf("%s: usage = %+v, want the other Topic's %+v plus the Topic's keys and %d values", what, got, wantUsage, len(want))
	}
	if _, _, live, liveBytes := tsTopicCounts(t, s.DB(), topic); live != int64(len(want)) || liveBytes != tpBytesOf(want) {
		t.Errorf("%s: Topic counts = %d values, %d bytes, want %d values, %d bytes", what, live, liveBytes, len(want), tpBytesOf(want))
	}
	trmCheckCounters(t, s, tpOwnerA)
}

// TestTopicStagedRemove_MarksTakeEffectOnlyOnceTheirStageIsPublished: the
// remove stage's marks (removed with the stage's number) change no read,
// count, usage or by-bytes check while the stage is staging, and none again
// once it is abandoned (the values stay live and unchanged, and an add of one
// reports it already present); once the stage is published the same marks
// remove the values, which are then in no read, count or check and add as new.
// The matched values are over the inline-delete limit, so the published
// stage's rows are left, marked, for clean-up.
func TestTopicStagedRemove_MarksTakeEffectOnlyOnceTheirStageIsPublished(t *testing.T) {
	for _, state := range []store.TopicStageState{store.TopicStageStaging, store.TopicStageAbandoned, store.TopicStagePublished} {
		t.Run(string(state), func(t *testing.T) {
			s, _, _ := tpOpenTimed(t)
			db, ctx := s.DB(), context.Background()
			vals := testkit.TopicStoreBulkValues(testkit.TopicStoreRemoveDeferredValues + 1)
			w := trmWorld(t, s, vals, false)
			topic := tpTopicID(t, s, tpOwnerA, tpKeyOne)
			removing, kept := vals[:testkit.TopicStoreRemoveDeferredValues], vals[testkit.TopicStoreRemoveDeferredValues:]
			rowsBefore, _ := trmRowCounts(t, s, tpOwnerA)

			r, stage := tsrReady(t, s, tpKeyOne, removing)
			if got := tsrMarks(t, db, topic, stage); got != int64(len(removing)) {
				t.Fatalf("marks = %d, want one per matched value, %d", got, len(removing))
			}
			var res store.TopicRemoveResult
			switch state {
			case store.TopicStageAbandoned:
				if err := r.Release(ctx); err != nil {
					t.Fatalf("release: %v", err)
				}
			case store.TopicStagePublished:
				var err error
				if res, err = r.Publish(ctx); err != nil {
					t.Fatalf("publish: %v", err)
				}
			}
			if got := tlStageState(t, db, stage); got != state {
				t.Fatalf("stage state = %q, want %q", got, state)
			}

			effect := state == store.TopicStagePublished
			want, sample := vals, []int{0, len(removing) / 2, len(removing) - 1}
			if effect {
				want = kept
			}
			tsrWantState(t, string(state), s, w, topic, want)
			for _, i := range sample {
				if n, live := tsLive(t, s, tpOwnerA, topic, vals[i]); n != 1 || live == effect {
					t.Errorf("%s: value %d matches %d rows, live %v, want one row, live %v", state, i, n, live, !effect)
				}
			}
			if got := tsrMarks(t, db, topic, stage); got != int64(len(removing)) {
				t.Errorf("%s: marks = %d, want them left in place, %d", state, got, len(removing))
			}
			if rows, _ := trmRowCounts(t, s, tpOwnerA); rows != rowsBefore {
				t.Errorf("%s: value rows = %d, was %d, want every row left", state, rows, rowsBefore)
			}
			if state == store.TopicStageStaging {
				if held := tpInt(t, db, `SELECT lease_stage_id FROM topic_owners WHERE owner_id = ?`, tpOwnerID(t, s, tpOwnerA)); held != stage {
					t.Errorf("staging: lease holder = %d, want the stage %d", held, stage)
				}
				trmWantOther(t, s, w.Other)
				return
			}
			trmWantNoLease(t, s, tpOwnerA)
			if effect && (!res.Found || res.Deleted || res.RowsDeleted || !slices.Equal(res.Removed, slices.Repeat([]bool{true}, len(removing)))) {
				t.Errorf("publish result = %+v, want found, every value removed, the Topic kept, rows left", res)
			}
			add, err := s.AddTopicValues(ctx, tpAddReq(tpOwnerA, tpKeyOne, vals[:1]), nil)
			if err != nil || add.Created || add.Present[0] == effect {
				t.Errorf("%s: add of a marked value = (%+v, %v), want it already present: %v", state, add, err, !effect)
			}
			trmCheckCounters(t, s, tpOwnerA)
			trmWantOther(t, s, w.Other)
		})
	}
}

// TestTopicStagedRemove_PublishFreesExactlyTheMatchedValuesInOneTransaction:
// the publish, one small spaced transaction, lowers the Topic's counts and the
// owner's usage by exactly the matched values and bytes (and no other), and
// deletes the matched rows inline when they fit the inline limits: the
// values a remove that staged for the read bound found among a Topic's many
// (the buckets together pass the bound), and at most 500 with no model
// recorded. It clears the lease and publishes the stage.
func TestTopicStagedRemove_PublishFreesExactlyTheMatchedValuesInOneTransaction(t *testing.T) {
	cases := []struct {
		name  string
		split bool // seed through the read-bound split in place of bulk values
		count int  // matched values
	}{
		{"the most values deleted inline", false, testkit.TopicStoreRemoveInlineValues},
		{"values whose lookups pass the read bound", true, 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, rec, _ := tpOpenTimed(t)
			db, ctx := s.DB(), context.Background()
			var vals, removing [][]byte
			if tc.split {
				removing = testkit.TopicStoreValues(tc.count, testkit.TopicStoreValueMinSize)
				testkit.SeedTopicReadBoundSplit(t, s, tpOwnerA, tpKeyOne, removing)
				tpDistinct(t, s, tpOwnerB, tpKeyOne, 2)
			} else {
				vals = testkit.TopicStoreBulkValues(tc.count + 1)
				removing = vals[:tc.count]
				tpSeed(t, s, tpOwnerA, tpKeyOne, tpSeedValues(vals))
				tpDistinct(t, s, tpOwnerB, tpKeyOne, 2)
			}
			topic := tpTopicID(t, s, tpOwnerA, tpKeyOne)
			otherSnap := trmSnap(t, s, tpOwnerB)
			usage := trmUsage(t, s, tpOwnerA)
			_, _, liveBefore, bytesBefore := tsTopicCounts(t, db, topic)
			rowsBefore, _ := trmRowCounts(t, s, tpOwnerA)

			r, stage := tsrReady(t, s, tpKeyOne, removing)
			res, err := r.Publish(ctx)
			if err != nil {
				t.Fatalf("publish: %v", err)
			}
			if !res.Found || res.Deleted || !res.RowsDeleted || len(res.Removed) != tc.count || slices.Contains(res.Removed, false) {
				t.Errorf("result = %+v, want found, every value removed, the Topic kept, rows deleted inline", res)
			}
			if res.Tx.Kind != store.TopicTxPublish || !res.Tx.Committed || res.Tx.BudgetRows() > store.TopicRowBudget {
				t.Errorf("publish record = kind %q, committed %v, budgeted rows %d, want one committed publish within the budget", res.Tx.Kind, res.Tx.Committed, res.Tx.BudgetRows())
			}
			tpPublished(t, rec, res.Tx)
			if got := tlStageState(t, db, stage); got != store.TopicStagePublished {
				t.Errorf("stage state = %q, want published", got)
			}
			trmWantNoLease(t, s, tpOwnerA)
			freed := tpBytesOf(removing)
			if got := trmUsage(t, s, tpOwnerA); got.ValuesUsed != usage.ValuesUsed-int64(tc.count) || got.BytesUsed != usage.BytesUsed-freed || got.TopicsUsed != usage.TopicsUsed {
				t.Errorf("usage = %+v, want %+v down by exactly %d values and %d bytes", got, usage, tc.count, freed)
			}
			if _, _, live, liveBytes := tsTopicCounts(t, db, topic); live != liveBefore-int64(tc.count) || liveBytes != bytesBefore-freed {
				t.Errorf("Topic counts = %d values, %d bytes, want %d and %d", live, liveBytes, liveBefore-int64(tc.count), bytesBefore-freed)
			}
			valueRows, indexRows := trmRowCounts(t, s, tpOwnerA)
			if valueRows != rowsBefore-int64(tc.count) || indexRows != valueRows || tsrMarks(t, db, topic, stage) != 0 {
				t.Errorf("rows = %d values, %d index, was %d; want the matched rows deleted and nothing left marked", valueRows, indexRows, rowsBefore)
			}
			for _, v := range removing {
				if n, live := tsLive(t, s, tpOwnerA, topic, v); n != 0 || live {
					t.Errorf("a removed value still matches %d rows, live %v", n, live)
				}
			}
			if got := trmSnap(t, s, tpOwnerB); got != otherSnap {
				t.Errorf("the second owner's rows and counters = %+v, want %+v", got, otherSnap)
			}
			trmCheckCounters(t, s, tpOwnerA)
			trmCheckCounters(t, s, tpOwnerB)
		})
	}
}

// TestTopicStagedRemove_LastValuesPublishDeletesTheTopicAndFreesTheKey: a
// remove of every live value marks nothing, so before the publish the Topic,
// its keys and every value are live and counted; the publish records the
// Topic deleted, frees its keys, usage and key document whole, and deletes
// the rows inline within the inline limits, leaving them, invisible, past
// them; the key then creates a Topic anew.
func TestTopicStagedRemove_LastValuesPublishDeletesTheTopicAndFreesTheKey(t *testing.T) {
	cases := []struct {
		name   string
		count  int
		inline bool
	}{
		{"rows deleted inline", 3, true},
		{"rows past the inline limit are left", testkit.TopicStoreDeleteDeferredValues, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, rec, _ := tpOpenTimed(t)
			db, ctx := s.DB(), context.Background()
			vals := testkit.TopicStoreBulkValues(tc.count)
			w := trmWorld(t, s, vals, true)
			topic := tpTopicID(t, s, tpOwnerA, tpKeyOne)
			rowsBefore, _ := trmRowCounts(t, s, tpOwnerA)

			r, stage := tsrReady(t, s, tpKeyOne, vals)
			if !r.Result().Deleted {
				t.Errorf("check result = %+v, want the Topic deleted", r.Result())
			}
			if marks := tpInt(t, db, `SELECT COUNT(*) FROM topic_values WHERE topic_id = ? AND removed = 1`, topic); marks != 0 {
				t.Errorf("marks = %d, want none: the publish deletes the Topic", marks)
			}
			if batches := tsrStagingBatches(rec); len(batches) != 1 {
				t.Errorf("staging batches = %d, want the one that records the deltas", len(batches))
			}
			tsrWantState(t, "staging", s, w, topic, vals)
			for _, key := range []store.TopicSeedKey{tpKeyOne, tpKeys3} {
				if !tsKeyAddressed(t, s, key) {
					t.Errorf("staging: key %q no longer resolves to the Topic", key.Folded)
				}
			}

			res, err := r.Publish(ctx)
			if err != nil {
				t.Fatalf("publish: %v", err)
			}
			if !res.Found || !res.Deleted || res.RowsDeleted != tc.inline || slices.Contains(res.Removed, false) {
				t.Errorf("result = %+v, want found, every value removed, the Topic deleted, rows deleted %v", res, tc.inline)
			}
			if got := tlStageState(t, db, stage); got != store.TopicStagePublished {
				t.Errorf("stage state = %q, want published", got)
			}
			trmWantNoLease(t, s, tpOwnerA)
			if state, _, live, liveBytes := tsTopicCounts(t, db, topic); state != "deleted" || live != 0 || liveBytes != 0 {
				t.Errorf("Topic = %q with %d values, %d bytes, want deleted with zeros", state, live, liveBytes)
			}
			if got := trmUsage(t, s, tpOwnerA); got != w.Base {
				t.Errorf("usage = %+v, want only the other Topic's %+v", got, w.Base)
			}
			for _, key := range []store.TopicSeedKey{tpKeyOne, tpKeys3} {
				if tsKeyAddressed(t, s, key) {
					t.Errorf("key %q still resolves to a live Topic", key.Folded)
				}
			}
			valueRows, _ := trmRowCounts(t, s, tpOwnerA)
			if tc.inline && valueRows != 2 || !tc.inline && valueRows != rowsBefore {
				t.Errorf("value rows = %d, was %d, want inline %v: only the other Topic's two, or every row left", valueRows, rowsBefore, tc.inline)
			}
			trmWantReads(t, "after the publish", s, tpOwnerA, tpKeyOne, w.Number, nil)
			again, err := s.AddTopicValues(ctx, tpAddReq(tpOwnerA, tpKeyOne, vals[:1]), nil)
			if err != nil || !again.Created || again.Present[0] {
				t.Errorf("add under the freed key = (%+v, %v), want a new Topic with the value new", again, err)
			}
			trmCheckCounters(t, s, tpOwnerA)
			trmWantOther(t, s, w.Other)
		})
	}
}

// TestTopicStagedRemove_BatchesAreWithinTheBudgetSpacedAndRenewTheLease: a
// remove of more values than one batch marks stages them in batches of at most
// the row budget (one budgeted row per mark), each at least the batch spacing
// after the previous one's recorded end and each renewing the lease; nothing
// changes for any read until the one publish, which reads and writes no value
// row when the matched rows are left to clean-up.
func TestTopicStagedRemove_BatchesAreWithinTheBudgetSpacedAndRenewTheLease(t *testing.T) {
	s, rec, clock := tpOpenTimed(t)
	db, ctx := s.DB(), context.Background()
	vals := testkit.TopicStoreBulkValues(testkit.TopicStoreRemoveOverLimit + 1)
	w := trmWorld(t, s, vals, false)
	topic := tpTopicID(t, s, tpOwnerA, tpKeyOne)
	removing := vals[:testkit.TopicStoreRemoveOverLimit]
	before := len(rec.Records())
	waits := len(clock.Waits())

	r, stage := tsrReady(t, s, tpKeyOne, removing)
	batches := slices.DeleteFunc(slices.Clone(rec.Records()[before:]), func(b store.TopicTxStats) bool {
		return b.Kind != store.TopicTxStaging || !b.Committed
	})
	if len(batches) != 2 {
		t.Fatalf("staging batches = %d, want 2 for %d marks", len(batches), len(removing))
	}
	for i, want := range []int64{store.TopicRowBudget, int64(len(removing)) - store.TopicRowBudget} {
		if got := batches[i].BudgetRows(); got != want || got > store.TopicRowBudget {
			t.Errorf("batch %d budgeted rows = %d, want %d, within the budget %d", i, got, want, store.TopicRowBudget)
		}
	}
	if err := testkit.CheckTopicTxSpacing(rec.Records()); err != nil {
		t.Errorf("batch spacing: %v", err)
	}
	if gap := batches[1].Began.Sub(batches[0].SpacingEnd); gap < store.TopicBatchSpacing {
		t.Errorf("second batch began %s after the first's recorded end, want at least %s", gap, store.TopicBatchSpacing)
	}
	if len(clock.Waits()) <= waits {
		t.Errorf("no spacing wait was made through the sleep seam")
	}
	tlWantLease(t, s, tpOwnerA, stage, tlExpiryAfter(batches[1].Began, s.TopicLeasePeriod()))
	if got := tsrMarks(t, db, topic, stage); got != int64(len(removing)) {
		t.Errorf("marks = %d, want %d across the batches", got, len(removing))
	}
	tsrWantState(t, "before the publish", s, w, topic, vals)

	res, err := r.Publish(ctx)
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	if res.Tx.ValueRowsRead != 0 || res.Tx.StatementCount(store.TopicTableValues) != 0 || res.Tx.BudgetRows() != 0 || res.RowsDeleted {
		t.Errorf("publish record = rows read %d, value statements %d, budgeted rows %d, rows deleted %v, want it to touch no value",
			res.Tx.ValueRowsRead, res.Tx.StatementCount(store.TopicTableValues), res.Tx.BudgetRows(), res.RowsDeleted)
	}
	if err := testkit.CheckTopicTxSpacing(rec.Records()); err != nil {
		t.Errorf("batch spacing through the publish: %v", err)
	}
	tsrWantState(t, "after the publish", s, w, topic, vals[testkit.TopicStoreRemoveOverLimit:])
	trmWantOther(t, s, w.Other)
}

// TestTopicStagedRemove_HolderThatLosesItsStageChangesNothing: whichever way
// the holder loses its lease or stage (see tsLosses), its next staging or
// publishing transaction rolls back and reports ErrTopicLeaseLost, and nothing
// it staged takes effect: every read, count and the owner's usage equal the
// Topic's before the remove, and an add under the lost marks reports the
// values present.
func TestTopicStagedRemove_HolderThatLosesItsStageChangesNothing(t *testing.T) {
	vals := testkit.TopicStoreBulkValues(testkit.TopicStoreRemoveOverLimit + 1)
	// each point is the n-th wait for the batch spacing at which the loss happens
	points := []struct {
		name    string
		n       int
		batches bool // whether the first batch has committed by then
	}{
		{"before the first batch", 1, false},
		{"between batches", 2, true},
	}
	for _, loss := range tsLosses {
		for _, p := range points {
			t.Run(loss.name+"/"+p.name, func(t *testing.T) {
				s, rec, clock := tpOpenTimed(t)
				db := s.DB()
				w := trmWorld(t, s, vals, false)
				topic := tpTopicID(t, s, tpOwnerA, tpKeyOne)
				r := tsrBegin(t, s, tpKeyOne, vals[:testkit.TopicStoreRemoveOverLimit])
				stage := tpInt(t, db, `SELECT MAX(stage_id) FROM topic_stages WHERE kind = ?`, store.TopicStageRemove)
				tsrCheck(t, r)
				tsLoseOnSleep(clock, p.n, func() { loss.cause(t, s, clock, r.Lease(), stage) })
				if err := r.Stage(context.Background()); !errors.Is(err, store.ErrTopicLeaseLost) {
					t.Fatalf("stage error = %v, want ErrTopicLeaseLost", err)
				}
				wantMarks := int64(0)
				if p.batches {
					wantMarks = store.TopicRowBudget
				}
				if got := tsrMarks(t, db, topic, stage); got != wantMarks {
					t.Errorf("marks = %d, want %d: the batches before the loss, and none after it", got, wantMarks)
				}
				if last := tlLast(t, rec); last.Committed && !p.batches || last.Kind == store.TopicTxStaging && last.BudgetRows() > store.TopicRowBudget {
					t.Errorf("last record = %+v, want the lost batch rolled back and within the budget", last)
				}
				tsrWantState(t, "after the loss", s, w, topic, vals)
			})
		}
		t.Run(loss.name+"/before the publish", func(t *testing.T) {
			s, rec, clock := tpOpenTimed(t)
			db, ctx := s.DB(), context.Background()
			w := trmWorld(t, s, vals, false)
			topic := tpTopicID(t, s, tpOwnerA, tpKeyOne)
			r, stage := tsrReady(t, s, tpKeyOne, vals[:testkit.TopicStoreRemoveOverLimit])
			tsLoseOnSleep(clock, 1, func() { loss.cause(t, s, clock, r.Lease(), stage) })
			res, err := r.Publish(ctx)
			if !errors.Is(err, store.ErrTopicLeaseLost) {
				t.Fatalf("publish error = (%+v, %v), want ErrTopicLeaseLost", res, err)
			}
			if got := tlStageState(t, db, stage); got == store.TopicStagePublished {
				t.Errorf("the lost stage was published")
			}
			if last := tlLast(t, rec); last.Kind != store.TopicTxPublish || last.Committed {
				t.Errorf("last record = kind %q committed %v, want a rolled-back publish", last.Kind, last.Committed)
			}
			tsrWantState(t, "after the loss", s, w, topic, vals)
			if got, err := s.AddTopicValues(ctx, tpAddReq(tpOwnerA, tpKeyOne, vals[:1]), nil); err == nil && (got.Created || !got.Present[0]) {
				t.Errorf("add of a marked value = %+v, want it present in the kept Topic", got)
			}
		})
	}
}

// TestTopicStagedRemove_NothingAndOutOfOrderCallsChangeNothing: a remove whose
// key has no live Topic or whose values match none finds nothing to stage
// (Nothing), reports the single-transaction result, and takes no mark, delta
// or batch; Stage or Publish before the check, and Publish before staging,
// are programmer errors that change nothing. The lease is released in each.
func TestTopicStagedRemove_NothingAndOutOfOrderCallsChangeNothing(t *testing.T) {
	ctx := context.Background()
	t.Run("nothing to remove", func(t *testing.T) {
		cases := []struct {
			name  string
			key   store.TopicSeedKey
			vals  [][]byte
			found bool
		}{
			{"no such Topic", tpKeys3, testkit.TopicStoreBulkValues(2), false},
			{"no value matches", tpKeyOne, testkit.TopicStoreValues(2, testkit.TopicStoreValueMinSize+7), true},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				s, rec, _ := tpOpenTimed(t)
				w := trmWorld(t, s, testkit.TopicStoreBulkValues(3), false)
				topic := tpTopicID(t, s, tpOwnerA, tpKeyOne)
				batches := len(tsrStagingBatches(rec))
				r := tsrBegin(t, s, tc.key, tc.vals)
				if err := r.Check(ctx); err != nil {
					t.Fatalf("check: %v", err)
				}
				if !r.Nothing() {
					t.Fatalf("Nothing = false, want true")
				}
				if got := r.Result(); got.Found != tc.found || got.Deleted || slices.Contains(got.Removed, true) {
					t.Errorf("result = %+v, want found %v, nothing removed, the Topic kept", got, tc.found)
				}
				if err := r.Stage(ctx); err == nil {
					t.Errorf("Stage with nothing to stage succeeded")
				}
				if err := r.Release(ctx); err != nil {
					t.Fatalf("release: %v", err)
				}
				trmWantNoLease(t, s, tpOwnerA)
				if got := len(tsrStagingBatches(rec)); got != batches {
					t.Errorf("staging batches = %d, was %d", got, batches)
				}
				if marks := tpInt(t, s.DB(), `SELECT COUNT(*) FROM topic_values WHERE removed = 1`); marks != 0 {
					t.Errorf("marks = %d, want none", marks)
				}
				if st := tpInt(t, s.DB(), `SELECT COUNT(*) FROM topic_stages WHERE kind = ? AND state = ?`, store.TopicStageRemove, store.TopicStagePublished); st != 0 {
					t.Errorf("published remove stages = %d, want none", st)
				}
				tsrWantState(t, "after", s, w, topic, testkit.TopicStoreBulkValues(3))
			})
		}
	})
	t.Run("out of order", func(t *testing.T) {
		s, _, _ := tpOpenTimed(t)
		vals := testkit.TopicStoreBulkValues(3)
		w := trmWorld(t, s, vals, false)
		topic := tpTopicID(t, s, tpOwnerA, tpKeyOne)
		r := tsrBegin(t, s, tpKeyOne, vals[:1])
		if err := r.Stage(ctx); err == nil {
			t.Errorf("Stage before Check succeeded")
		}
		if _, err := r.Publish(ctx); err == nil {
			t.Errorf("Publish before Check succeeded")
		}
		tsrCheck(t, r)
		if _, err := r.Publish(ctx); err == nil {
			t.Errorf("Publish before staging succeeded")
		}
		if marks := tsrMarks(t, s.DB(), topic, tpInt(t, s.DB(), `SELECT MAX(stage_id) FROM topic_stages`)); marks != 0 {
			t.Errorf("marks = %d, want none", marks)
		}
		tsrWantState(t, "after", s, w, topic, vals)
		if err := r.Release(ctx); err != nil {
			t.Fatalf("release: %v", err)
		}
	})
}

func tmReq() store.TopicMergeRequest {
	return store.TopicMergeRequest{Owner: tpOwnerA, FoldedIntoKey: tpKeyOne.Folded, FoldedFromKey: tpKeyTwo.Folded}
}

// tmCounters independently groups live rows by their visible placement.
func tmCounters(t *testing.T, s *store.Store) {
	for _, owner := range []string{tpOwnerA, tpOwnerB} {
		v, err := s.ReadTopicAwaitingPurge(context.Background(), owner)
		if err != nil || v.Count != v.Recomputed {
			t.Fatalf("merge awaiting %+v err %v", v, err)
		}
	}
	t.Helper()
	db, owner := s.DB(), tpOwnerID(t, s, tpOwnerA)
	u := trmUsage(t, s, tpOwnerA)
	n := tpInt(t, db, `SELECT COUNT(*) FROM topic_values v JOIN topics tp ON tp.topic_id = v.topic_id WHERE v.owner_id = ? AND `+store.TopicValueLiveSQL, owner)
	b := tpInt(t, db, `SELECT coalesce(SUM(v.byte_length), 0) FROM topic_values v JOIN topics tp ON tp.topic_id = v.topic_id WHERE v.owner_id = ? AND `+store.TopicValueLiveSQL, owner)
	b += tpInt(t, db, `SELECT coalesce(SUM(key_bytes), 0) FROM topic_keys WHERE owner_id = ?`, owner)
	if u.ValuesUsed != n || u.BytesUsed != b || u.TopicsUsed != tpInt(t, db, `SELECT count(*) FROM topics WHERE owner_id = ? AND state = 'live'`, owner) {
		t.Fatalf("usage %+v, recomputed values=%d bytes=%d", u, n, b)
	}
	if n := tpInt(t, db, `SELECT count(*) FROM topic_values v LEFT JOIN topics tp ON tp.topic_id = v.topic_id AND tp.owner_id = v.owner_id WHERE tp.topic_id IS NULL`); n != 0 {
		t.Fatalf("%d orphan value rows", n)
	}
	rows, err := db.Query(`SELECT topic_id, live_values, live_bytes FROM topics WHERE owner_id = ? AND state = 'live'`, owner)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var topics [][3]int64
	for rows.Next() {
		var id, count, size int64
		if err := rows.Scan(&id, &count, &size); err != nil {
			t.Fatal(err)
		}
		topics = append(topics, [3]int64{id, count, size})
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	// Recomputations must not need another connection while rows is open:
	// SQL trace tests intentionally retain one connection for their clock.
	for _, topic := range topics {
		id, count, size := topic[0], topic[1], topic[2]
		predicate := ` FROM topic_values v JOIN topics tp ON tp.topic_id = v.topic_id WHERE v.owner_id = ? AND (tp.topic_id = ? OR tp.merged_into = ?) AND ` + store.TopicValueLiveSQL
		if got := tpInt(t, db, `SELECT count(*)`+predicate, owner, id, id); got != count {
			t.Errorf("topic count=%d, rows=%d", count, got)
		}
		if got := tpInt(t, db, `SELECT coalesce(sum(v.byte_length),0)`+predicate, owner, id, id); got != size {
			t.Errorf("topic bytes=%d, rows=%d", size, got)
		}
	}
}

func tmWalk(t *testing.T, s *store.Store, want [][]byte) {
	t.Helper()
	q := store.TopicGetQuery{Owner: tpOwnerA, FoldedKey: tpKeyOne.Folded, AfterPosition: -1, Limit: 2}
	var got [][]byte
	last := int64(-1)
	for {
		p, err := s.ReadTopicGet(tmContext(t), q)
		if err != nil || !p.Found {
			t.Fatalf("get: %+v, %v", p, err)
		}
		for _, v := range p.Values {
			if v.Position <= last {
				t.Fatal("keyset repeated or reversed position")
			}
			last = v.Position
			got = append(got, v.Bytes)
		}
		if !p.More {
			break
		}
		if len(p.Values) == 0 {
			t.Fatal("empty page with more")
		}
		q.AfterPosition = last
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("get has %d values, want exact ordered %d", len(got), len(want))
	}
}

func TestTopicMerge_VisibleCommitAndSharedReadBudget(t *testing.T) {
	for _, tc := range []struct {
		name             string
		moved, collapsed int
		stage            bool
	}{
		{"none collapse", 2, 0, false}, {"some collapse", 2, 2, false}, {"all collapse", 0, 2, false},
		{"collapse exactly row and read budgets", 0, testkit.TopicMergeCollapseAtBudget, false},
		{"collapse over shared read budget stages", 0, testkit.TopicMergeCollapseOverBudget, true},
		{"source under live limit", testkit.TopicMergeUnderLimit, 0, false},
		{"source at live limit", testkit.TopicMergeAtLimit, 0, false},
		{"source above live limit", testkit.TopicMergeOverLimit, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(tmContext(t), testkit.ProbeBackstopTimeout)
			defer cancel()
			s := tpOpen(t)
			into, from, want := testkit.TopicMergeCollapseSet(tc.moved, tc.collapsed)
			tpSeed(t, s, tpOwnerA, tpKeyOne, tpSeedValues(into))
			seed := tpSeed(t, s, tpOwnerA, tpKeyTwo, tpSeedValues(from))
			fromID, intoID := tpTopicID(t, s, tpOwnerA, tpKeyTwo), tpTopicID(t, s, tpOwnerA, tpKeyOne)
			oldInto, oldFrom := testkit.ReadTopicKeyState(t, s, tpOwnerA, tpKeyOne.Written), testkit.ReadTopicKeyState(t, s, tpOwnerA, tpKeyTwo.Written)
			tpSeed(t, s, tpOwnerB, tpKeyOne, tpSeedValues(into))
			tpSeed(t, s, tpOwnerB, tpKeyTwo, tpSeedValues(from))
			other, before := trmSnap(t, s, tpOwnerB), trmSnap(t, s, tpOwnerA)
			res, err := s.MergeTopics(ctx, tmReq(), nil)
			if tc.stage {
				if !errors.Is(err, store.ErrTopicMustStage) || res.Tx.Committed {
					t.Fatalf("got %+v, %v; want stage rollback", res, err)
				}
				if trmSnap(t, s, tpOwnerA) != before {
					t.Fatal("stage signal changed rows/counters")
				}
				if tc.collapsed > 0 && res.Tx.ValueRowsRead != store.TopicValueReadBound {
					t.Fatalf("read %d, want shared bound", res.Tx.ValueRowsRead)
				}
				return
			}
			if err != nil || !res.Inline || res.ValuesMoved != int64(tc.moved) || res.ValuesCollapsed != int64(tc.collapsed) {
				t.Fatalf("merge %+v, %v", res, err)
			}
			if tc.collapsed == testkit.TopicMergeCollapseAtBudget && res.Tx.BudgetRows() != store.TopicRowBudget {
				t.Fatal("did not reach row budget exactly")
			}
			if tpInt(t, s.DB(), `SELECT count(*) FROM topics WHERE topic_id = ?`, fromID) != 0 || trmKeyDocs(t, s, tpOwnerA, fromID) != 0 {
				t.Fatal("source record/document remains")
			}
			for i, num := range seed.ValueNumbers[:tc.moved] {
				if p := tpInt(t, s.DB(), `SELECT position FROM topic_values WHERE value_number = ? AND topic_id = ?`, num, intoID); p != int64(len(into)+i) {
					t.Fatalf("moved position %d", p)
				}
			}
			keys := testkit.ReadTopicKeyState(t, s, tpOwnerA, tpKeyTwo.Written)
			if keys.Version <= max(oldInto.Version, oldFrom.Version) || !slices.Equal(keys.Written, []string{tpKeyOne.Written, tpKeyTwo.Written}) {
				t.Fatalf("merged key state %+v", keys)
			}
			if keys.Document != tpKeyOne.Written+"\n"+tpKeyTwo.Written {
				t.Fatal("merged key document differs")
			}
			tmWalk(t, s, want)
			tmCounters(t, s)
			trmWantOther(t, s, other)
			extra := []byte(testkit.TopicAddValueThird)
			tpAdd(t, s, tpOwnerA, tpKeyOne, [][]byte{extra})
			if p := tpInt(t, s.DB(), `SELECT position FROM topic_values WHERE topic_id = ? AND bytes = ?`, intoID, extra); p != int64(len(into)+len(from)) {
				t.Fatal("add did not follow reserved positions")
			}
			tmCounters(t, s)
		})
	}
}

func tmOutstanding(t *testing.T, s *store.Store, count int) (int64, int64, [][]byte) {
	t.Helper()
	into, from, want := testkit.TopicMergeCollapseSet(count, 0)
	a, b := testkit.SeedTopicOutstandingMerge(t, s, tpOwnerA, into, from)
	return a, b, want
}

func tmMove(t *testing.T, s *store.Store) store.TopicMergeMove {
	t.Helper()
	read, err := s.ReadTopicMerge(tmContext(t), store.TopicMergeRequest{Owner: tpOwnerA, FoldedIntoKey: tpKeyOne.Folded, FoldedFromKey: tpKeys3.Folded})
	if err != nil || len(read.Moves) != 1 {
		t.Fatalf("read work %+v %v", read, err)
	}
	return read.Moves[0]
}

func TestTopicMerge_DeferredReadsAndCompletion(t *testing.T) {
	s, rec, _ := tpOpenTimed(t)
	into, from, want := tmOutstanding(t, s, testkit.TopicMergeDeferredCount)
	tpDistinct(t, s, tpOwnerA, tpKeys3, 1)
	move := tmMove(t, s)
	number := tpInt(t, s.DB(), `SELECT topic_number FROM topics WHERE topic_id = ?`, from)
	p, err := s.ReadTopicGet(tmContext(t), store.TopicGetQuery{Owner: tpOwnerA, ByNumber: true, TopicNumber: number, AfterPosition: -1, Limit: 1})
	if err != nil || p.Found {
		t.Fatal("merged-away number remains live")
	}
	beforeStatus, beforeAdmin := tstRead(t, s, tpOwnerA), tstAdmin(t, s)
	for _, req := range []store.TopicMergeRequest{tmReq(), {Owner: tpOwnerA, FoldedIntoKey: tpKeys3.Folded, FoldedFromKey: tpKeyOne.Folded}} {
		// tmReq resolves both former keys to the same Topic, hence no completion.
		if req.FoldedFromKey == tpKeyTwo.Folded {
			req.FoldedFromKey = tpKeys3.Folded
		}
		state := trmSnap(t, s, tpOwnerA)
		if _, err := s.MergeTopics(tmContext(t), req, nil); !errors.Is(err, store.ErrTopicMergeMoves) {
			t.Fatalf("complete-first err=%v", err)
		}
		if trmSnap(t, s, tpOwnerA) != state {
			t.Fatal("complete-first changed rows")
		}
	}
	base := len(rec.Records())
	var batches int
	for {
		ctx, cancel := context.WithTimeout(tmContext(t), testkit.ProbeBackstopTimeout)
		out, err := s.RunTopicMergeBatch(ctx, move, store.TopicTxMergeEnd)
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		batches++
		if out.Tx.Kind != store.TopicTxMergeEnd || !out.Tx.MergeWork {
			t.Fatalf("unclassified batch %+v", out.Tx)
		}
		tmWalk(t, s, want)
		tmCounters(t, s)
		if got := tstRead(t, s, tpOwnerA); got != beforeStatus {
			t.Fatalf("status changed: %+v -> %+v", beforeStatus, got)
		}
		if got := tstAdmin(t, s); got != beforeAdmin {
			t.Fatal("admin status changed")
		}
		if out.Done {
			break
		}
	}
	if batches <= 1 || tpInt(t, s.DB(), `SELECT count(*) FROM topics WHERE topic_id = ?`, from) != 0 {
		t.Fatal("source not retired over multiple batches")
	}
	if err := testkit.CheckTopicTxSpacing(rec.Records()[base:]); err != nil {
		t.Fatal(err)
	}
	out, err := s.RunTopicMergeBatch(tmContext(t), move, store.TopicTxCleanup)
	if err != nil || !out.Done || out.Moved != 0 || out.Purged != 0 {
		t.Fatalf("stale move %+v, %v", out, err)
	}
	if n := tpInt(t, s.DB(), `SELECT count(*) FROM topic_values WHERE topic_id = ?`, into); n != int64(len(want)) {
		t.Fatal("physical values lost")
	}
}

func TestTopicMerge_OutstandingLookupsAndOtherWrites(t *testing.T) {
	for _, op := range []string{"add", "remove", "delete", "lookup", "lexical", "largest"} {
		t.Run(op, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(tmContext(t), testkit.ProbeBackstopTimeout)
			defer cancel()
			s, _, _ := tpOpenTimed(t)
			into, from, want := tmOutstanding(t, s, 2)
			target := want[len(want)-1]
			switch op {
			case "add":
				r := tpAdd(t, s, tpOwnerA, tpKeyOne, [][]byte{target})
				if !slices.Equal(r.Present, []bool{true}) {
					t.Fatal("moved-in duplicate not found")
				}
			case "remove":
				r := trmRemove(t, s, tpOwnerA, tpKeyOne, [][]byte{target})
				if !r.Removed[0] {
					t.Fatal("moved-in remove not found")
				}
				want = want[:len(want)-1]
			case "delete":
				trmDelete(t, s, tpOwnerA, tpKeyOne)
				if got, found := trmGet(t, s, tpOwnerA, tpKeyOne); found || len(got) != 0 {
					t.Fatal("deleted merged topic visible")
				}
				tmCounters(t, s)
				return
			case "lookup":
				n, live, err := s.TopicValueLive(ctx, tpOwnerID(t, s, tpOwnerA), into, target)
				if err != nil || n != 1 || !live {
					t.Fatalf("lookup %d/%v %v", n, live, err)
				}
			case "largest":
				walk, err := s.WalkLargestLive(ctx, tpOwnerID(t, s, tpOwnerA), into)
				if err != nil || walk[len(walk)-1].Length != int64(len(target)) {
					t.Fatalf("largest %+v %v", walk, err)
				}
			case "lexical":
				q := store.TopicLexicalQuery{Owner: tpOwnerA, FoldedKey: tpKeyTwo.Folded, Text: tpKeyTwo.Written, Depth: store.TopicValueReadBound, Take: store.TopicValueReadBound}
				p, err := s.ReadTopicLexical(ctx, q)
				if err != nil || len(p.Hits) != len(want) {
					t.Fatalf("lexical %+v %v", p, err)
				}
				for _, h := range p.Hits {
					if h.DisplayKey != tpKeyOne.Written {
						t.Fatal("source display key leaked")
					}
				}
				q.ByNumber = true
				q.TopicNumber = tpInt(t, s.DB(), `SELECT topic_number FROM topics WHERE topic_id = ?`, from)
				p, err = s.ReadTopicLexical(ctx, q)
				if err != nil || p.Found || len(p.Hits) != 0 {
					t.Fatal("source lexical scope still live")
				}
			}
			tmWalk(t, s, want)
			tmCounters(t, s)
			if work, found, err := s.FindTopicCleanup(ctx); err != nil || !found || work.Kind != store.TopicCleanupMoves {
				t.Fatalf("deferred live rows need cleanup moves: %+v %v %v", work, found, err)
			}
		})
	}
}

func TestTopicMerge_StageSignalsRollBack(t *testing.T) {
	for _, scenario := range []string{"hash collision", "largest dead prefix"} {
		t.Run(scenario, func(t *testing.T) {
			s := tpOpen(t)
			target := []byte(testkit.TopicAddValueFirst)
			if scenario == "hash collision" {
				testkit.SeedTopicReadBoundBucket(t, s, tpOwnerA, tpKeyOne, target, 0)
			} else {
				testkit.SeedTopicAliasReadBound(t, s, tpOwnerA, tpKeyOne.Written)
			}
			tpSeed(t, s, tpOwnerA, tpKeyTwo, tpSeedValues([][]byte{target}))
			before := trmSnap(t, s, tpOwnerA)
			res, err := s.MergeTopics(tmContext(t), tmReq(), nil)
			if !errors.Is(err, store.ErrTopicMustStage) || res.Tx.Committed {
				t.Fatalf("stage signal %+v %v", res, err)
			}
			if trmSnap(t, s, tpOwnerA) != before {
				t.Fatal("read-bound refusal changed state")
			}
		})
	}
}

func TestTopicMerge_ActiveRemoveMarksSurvivePhysicalMove(t *testing.T) {
	for _, publish := range []bool{false, true} {
		t.Run(fmt.Sprintf("publish=%v", publish), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(tmContext(t), testkit.ProbeBackstopTimeout)
			defer cancel()
			s, rec, _ := tpOpenTimed(t)
			_, _, want := tmOutstanding(t, s, 2)
			tpDistinct(t, s, tpOwnerA, tpKeys3, 1)
			move := tmMove(t, s)
			r, err := s.BeginStagedTopicRemove(ctx, store.TopicRemoveRequest{Owner: tpOwnerA, FoldedKey: tpKeyOne.Folded, Values: want[1:]})
			if err != nil {
				t.Fatal(err)
			}
			defer r.Release(tmContext(t))
			if err = r.Check(ctx); err != nil {
				t.Fatal(err)
			}
			if err = r.Stage(ctx); err != nil {
				t.Fatal(err)
			}
			tmWalk(t, s, want)
			base := len(rec.Records())
			if _, err = s.RunTopicMergeBatch(ctx, move, store.TopicTxCleanup); err != nil {
				t.Fatal(err)
			}
			for _, tx := range rec.Records()[base:] {
				for _, st := range tx.Statements {
					if st.Bookkeeping == store.TopicBookStage || st.Bookkeeping == store.TopicBookLease {
						t.Fatal("move changed stage or lease")
					}
				}
			}
			tmWalk(t, s, want)
			if publish {
				if _, err = r.Publish(ctx); err != nil {
					t.Fatal(err)
				}
				want = want[:1]
			} else if err = r.Release(ctx); err != nil {
				t.Fatal(err)
			}
			tmWalk(t, s, want)
			tmCounters(t, s)
		})
	}
}

func TestTopicMerge_DeferredCollapseMixedBatchAndResume(t *testing.T) {
	dir := t.TempDir()
	s, rec, clock := tpTimedIn(t, dir)
	into, from, want := testkit.TopicMergeCollapseSet(testkit.TopicMergeDeferredCount, 2)
	_, source := testkit.SeedTopicOutstandingMerge(t, s, tpOwnerA, into, from)
	tpDistinct(t, s, tpOwnerA, tpKeys3, 1)
	move := tmMove(t, s)
	// Collapse visibility is immediate, although every physical row remains.
	if n := tpInt(t, s.DB(), `SELECT count(*) FROM topic_values WHERE topic_id = ? AND collapsed = 1`, source); n != 2 {
		t.Fatalf("collapsed rows=%d", n)
	}
	tmWalk(t, s, want)
	tmCounters(t, s)
	if _, found, err := s.FindTopicCleanup(tmContext(t)); err != nil || !found {
		t.Fatalf("collapsed rows undiscovered: %v %v", found, err)
	}
	base := len(rec.Records())
	out, err := s.RunTopicMergeBatch(tmContext(t), move, store.TopicTxMergeEnd)
	if err != nil || out.Done {
		t.Fatalf("first partial batch %+v %v", out, err)
	}
	tmWalk(t, s, want)
	tmCounters(t, s)
	// A new store handle resumes committed state; no in-memory cursor survives.
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, rec2, clock2 := tpTimedIn(t, dir)
	clock2.Set(clock.Now())
	var purged int64
	purged += out.Purged
	var moved int64
	moved += out.Moved
	for !out.Done {
		ctx, cancel := context.WithTimeout(tmContext(t), testkit.ProbeBackstopTimeout)
		out, err = s.RunTopicMergeBatch(ctx, move, store.TopicTxCleanup)
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		purged += out.Purged
		moved += out.Moved
		tmWalk(t, s, want)
		tmCounters(t, s)
	}
	if purged != 2 || moved != testkit.TopicMergeDeferredCount {
		t.Fatalf("completion moved=%d purged=%d", moved, purged)
	}
	if tpInt(t, s.DB(), `SELECT count(*) FROM topic_values WHERE topic_id = ?`, source) != 0 {
		t.Fatal("source rows remain")
	}
	if err := testkit.CheckTopicTxSpacing(append(rec.Records()[base:], rec2.Records()...)); err != nil {
		t.Fatal(err)
	}
	mixed := false
	for _, tx := range append(rec.Records()[base:], rec2.Records()...) {
		update, del := false, false
		for _, st := range tx.Statements {
			if st.Table == store.TopicTableValues {
				update = update || st.Kind == store.TopicStmtUpdate
				del = del || st.Kind == store.TopicStmtDelete
			}
		}
		mixed = mixed || update && del
	}
	if !mixed {
		t.Fatal("fixture did not exercise mixed move/purge set statements")
	}
}

func TestTopicMerge_LookupCollisionEntriesAcrossBothStoredTopics(t *testing.T) {
	s, _, _ := tpOpenTimed(t)
	into, _, want := tmOutstanding(t, s, 2)
	target := want[len(want)-1]
	// A wrong-bytes candidate in the target's stored Topic shares the moved
	// value's hash. Both index entries must be read, only exact bytes match.
	if _, err := s.DB().Exec(`UPDATE topic_values SET hash = ? WHERE topic_id = ?`, store.TopicValueHash(target), into); err != nil {
		t.Fatal(err)
	}
	var matches [][]store.TopicValueMatch
	tx, err := s.RunTopicTx(tmContext(t), store.TopicTxVisibleCommit, func(x *store.TopicTx) error {
		var err error
		matches, err = x.LookupByBytes(tmContext(t), tpOwnerID(t, s, tpOwnerA), []int64{into}, [][]byte{target})
		return err
	})
	if err != nil || tx.ValueRowsRead != 2 || len(matches) != 1 || len(matches[0]) != 1 {
		t.Fatalf("lookup entries=%d matches=%v err=%v", tx.ValueRowsRead, matches, err)
	}
	if got := tpStrings(t, s.DB(), `SELECT CAST(bytes AS TEXT) FROM topic_values WHERE value_number = ?`, matches[0][0].ValueNumber); len(got) != 1 || got[0] != string(target) {
		t.Fatal("hash collision returned wrong bytes")
	}
}

func TestTopicMerge_NoOpRowsAndRefusalAreAtomic(t *testing.T) {
	s := tpOpen(t)
	into, from, _ := testkit.TopicMergeCollapseSet(2, 1)
	tpSeed(t, s, tpOwnerA, tpKeyOne, tpSeedValues(into))
	tpSeed(t, s, tpOwnerA, tpKeyTwo, tpSeedValues(from))
	for _, tc := range []struct {
		into, from, outcome, missing string
		refuse                       bool
	}{
		{tpKeyOne.Folded, tpKeyOne.Folded, "merged", "", false},
		{tpKeyOne.Folded, tpKeys3.Folded, "not_found", "from_key", false},
		{tpKeys3.Folded, tpKeyOne.Folded, "not_found", "into_key", false},
		{tpKeys3.Folded, testkit.TopicAliasPlatypus, "not_found", "both", false},
		{tpKeyOne.Folded, tpKeyTwo.Folded, "", "", true},
	} {
		t.Run(fmt.Sprintf("%s/%s/%v", tc.outcome, tc.missing, tc.refuse), func(t *testing.T) {
			beforeA, beforeB := tkSnap(t, s, tpOwnerA, tpKeyOne.Written), tkSnap(t, s, tpOwnerA, tpKeyTwo.Written)
			r, err := s.MergeTopics(tmContext(t), store.TopicMergeRequest{Owner: tpOwnerA, FoldedIntoKey: tc.into, FoldedFromKey: tc.from}, func(store.TopicMergeFacts) bool { return false })
			if tc.refuse {
				if !errors.Is(err, store.ErrTopicMergeRefused) || r.Tx.Committed {
					t.Fatalf("refusal %+v %v", r, err)
				}
			} else if err != nil || r.Outcome != tc.outcome || r.Missing != tc.missing || r.ValuesMoved != 0 || r.ValuesCollapsed != 0 || r.KeysMoved != 0 {
				t.Fatalf("no-op %+v %v", r, err)
			}
			tkSame(t, "into", beforeA, tkSnap(t, s, tpOwnerA, tpKeyOne.Written))
			tkSame(t, "from", beforeB, tkSnap(t, s, tpOwnerA, tpKeyTwo.Written))
			tmCounters(t, s)
		})
	}
}

func TestTopicMerge_FinishedStageReferencesDetachBeforeSourceRetirement(t *testing.T) {
	for _, publish := range []bool{false, true} {
		t.Run(fmt.Sprintf("published=%v", publish), func(t *testing.T) {
			s, _, _ := tpOpenTimed(t)
			ctx := tmContext(t)
			into, from, _ := testkit.TopicMergeCollapseSet(2, 0)
			tpSeed(t, s, tpOwnerA, tpKeyOne, tpSeedValues(into))
			tpSeed(t, s, tpOwnerA, tpKeyTwo, tpSeedValues(from))
			stage, err := s.BeginStagedTopicRemove(ctx, store.TopicRemoveRequest{Owner: tpOwnerA, FoldedKey: tpKeyTwo.Folded, Values: from[:1]})
			if err != nil {
				t.Fatal(err)
			}
			if err = stage.Check(ctx); err != nil {
				t.Fatal(err)
			}
			if err = stage.Stage(ctx); err != nil {
				t.Fatal(err)
			}
			if publish {
				_, err = stage.Publish(ctx)
			} else {
				err = stage.Release(ctx)
			}
			if err != nil {
				t.Fatal(err)
			}
			if res, err := s.MergeTopics(ctx, tmReq(), nil); err != nil || res.Outcome != "merged" {
				t.Fatalf("finished reference blocks merge %+v %v", res, err)
			}
			if n := tpInt(t, s.DB(), `SELECT count(*) FROM topic_stages WHERE topic_id IS NOT NULL OR from_topic_id IS NOT NULL`); n != 0 {
				t.Fatal("finished stage retains source reference")
			}
			tmCounters(t, s)
		})
	}
}

func TestTopicMerge_EmptySourceRecordRetiresBeforeTargetMergesAway(t *testing.T) {
	s, _, _ := tpOpenTimed(t)
	into, source, _ := tmOutstanding(t, s, 1)
	tpDistinct(t, s, tpOwnerA, tpKeys3, 1)
	move := tmMove(t, s)
	// Independent cleanup can empty a merged-away record before the move
	// runner retires it. The FK still requires complete-first handling.
	trmRemove(t, s, tpOwnerA, tpKeyOne, [][]byte{testkit.TopicStoreBulkValues(2)[0]})
	if tpInt(t, s.DB(), `SELECT count(*) FROM topic_values WHERE topic_id = ?`, source) != 0 {
		t.Fatal("source not emptied")
	}
	if _, err := s.MergeTopics(tmContext(t), store.TopicMergeRequest{Owner: tpOwnerA, FoldedIntoKey: tpKeys3.Folded, FoldedFromKey: tpKeyOne.Folded}, nil); !errors.Is(err, store.ErrTopicMergeMoves) {
		t.Fatalf("empty source missing complete-first signal: %v", err)
	}
	if out, err := s.RunTopicMergeBatch(tmContext(t), move, store.TopicTxMergeEnd); err != nil || !out.Done {
		t.Fatalf("empty retirement %+v %v", out, err)
	}
	if _, err := s.MergeTopics(tmContext(t), store.TopicMergeRequest{Owner: tpOwnerA, FoldedIntoKey: tpKeys3.Folded, FoldedFromKey: tpKeyOne.Folded}, nil); err != nil {
		t.Fatalf("target merge after retirement: %v (into %d)", err, into)
	}
	tmCounters(t, s)
}

func TestTopicMerge_DeferredDeleteCountsAllStoredSources(t *testing.T) {
	for _, count := range []int{testkit.TopicStoreDeleteInlineValues - 1, testkit.TopicStoreDeleteDeferredValues - 1} {
		t.Run(fmt.Sprintf("source=%d", count), func(t *testing.T) {
			s, _, _ := tpOpenTimed(t)
			into, from, want := tmOutstanding(t, s, count)
			out := trmDelete(t, s, tpOwnerA, tpKeyOne)
			if out.ValuesRemoved != int64(len(want)) || out.RowsDeleted != (len(want) == testkit.TopicStoreDeleteInlineValues) {
				t.Fatalf("delete %+v for %d total stored rows", out, len(want))
			}
			if got, found := trmGet(t, s, tpOwnerA, tpKeyOne); found || len(got) != 0 {
				t.Fatal("deleted merged values visible")
			}
			for _, id := range []int64{into, from} {
				if n := tpInt(t, s.DB(), `SELECT count(*) FROM topic_values v JOIN topics tp ON tp.topic_id = v.topic_id WHERE v.topic_id = ? AND `+store.TopicValueLiveSQL, id); n != 0 {
					t.Fatal("deleted source still live")
				}
			}
			tmCounters(t, s)
			if !out.RowsDeleted {
				if _, found, err := s.FindTopicCleanup(tmContext(t)); err != nil || !found {
					t.Fatalf("deleted source rows not discoverable: %v %v", found, err)
				}
			}
		})
	}
}

func TestTopicMerge_AliasBoundIncludesMovedInLargestValue(t *testing.T) {
	s, _, _ := tpOpenTimed(t)
	into := testkit.TopicStoreValues(1, testkit.TopicStoreValueMinSize)
	from := testkit.TopicStoreBulkValues(1)
	testkit.SeedTopicOutstandingMerge(t, s, tpOwnerA, into, from)
	alias := store.TopicAddKey{Written: testkit.TopicAliasPlatypus, Folded: strings.ToLower(testkit.TopicAliasPlatypus)}
	_, facts, err := tkAddAliases(t, s, tpOwnerA, tpKeyOne.Written, []store.TopicAddKey{alias}, false)
	if !errors.Is(err, store.ErrTopicAliasAddRefused) || len(facts) != 1 || facts[0].LargestValue != int64(len(from[0])) {
		t.Fatalf("alias bound facts %+v err %v", facts, err)
	}
	tmCounters(t, s)
}

func TestTopicMerge_ReservesCountersIncludingRemovedPositions(t *testing.T) {
	s := tpOpen(t)
	into := testkit.TopicStoreValues(3, testkit.TopicStoreValueMinSize)
	from := testkit.TopicStoreBulkValues(3)
	tpSeed(t, s, tpOwnerA, tpKeyOne, tpSeedValues(into))
	seed := tpSeed(t, s, tpOwnerA, tpKeyTwo, tpSeedValues(from))
	trmRemove(t, s, tpOwnerA, tpKeyOne, into[1:2])
	trmRemove(t, s, tpOwnerA, tpKeyTwo, from[1:2])
	id := tpTopicID(t, s, tpOwnerA, tpKeyOne)
	res, err := s.MergeTopics(tmContext(t), tmReq(), nil)
	if err != nil || res.ValuesMoved != int64(len(from)-1) {
		t.Fatalf("merge with gaps %+v %v", res, err)
	}
	for _, i := range []int{0, len(from) - 1} {
		if p := tpInt(t, s.DB(), `SELECT position FROM topic_values WHERE value_number = ? AND topic_id = ?`, seed.ValueNumbers[i], id); p != int64(len(into)+i) {
			t.Fatalf("moved position %d, want stored position plus counter offset %d", p, len(into)+i)
		}
	}
	extra := []byte(testkit.TopicAddValueThird)
	tpAdd(t, s, tpOwnerA, tpKeyOne, [][]byte{extra})
	if p := tpInt(t, s.DB(), `SELECT position FROM topic_values WHERE topic_id = ? AND bytes = ?`, id, extra); p != int64(len(into)+len(from)) {
		t.Fatal("add reused a removed or reserved position")
	}
	tmCounters(t, s)
}

// tmContext gives each merge test operation its own wall-clock backstop.
func tmContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
	t.Cleanup(cancel)
	return ctx
}

// tsmReady keeps store-level merge setup separate from flow assertions.
func tsmReady(t *testing.T, s *store.Store, req store.TopicMergeRequest) *store.StagedTopicMerge {
	t.Helper()
	m, err := s.BeginStagedTopicMerge(tmContext(t), req)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Check(tmContext(t), nil); err != nil {
		t.Fatal(err)
	}
	if err := m.Stage(tmContext(t)); err != nil {
		t.Fatal(err)
	}
	return m
}

// Marks have no effect before publish or after abandonment. Publishing a
// deferred merge changes placement, keys, counts and usage together, while
// leaving physical marks and rows for completion.
func TestTopicStagedMerge_MarksAcrossStageStatesAndBatchRenewal(t *testing.T) {
	for _, state := range []store.TopicStageState{store.TopicStageStaging, store.TopicStagePublished, store.TopicStageAbandoned} {
		t.Run(string(state), func(t *testing.T) {
			s, rec, clock := tpOpenTimed(t)
			into, from, want := testkit.TopicMergeCollapseSet(1, testkit.TopicMergeOverLimit)
			testkit.SeedTopicMergeValues(t, s, tpOwnerA, into, from)
			tpDistinct(t, s, tpOwnerB, tpKeyOne, 1)
			other, usage := trmSnap(t, s, tpOwnerB), trmUsage(t, s, tpOwnerA)
			beforeGet, beforeAdmin := tstRead(t, s, tpOwnerA), tstAdmin(t, s)
			fromID := tpTopicID(t, s, tpOwnerA, tpKeyTwo)
			m := tsmReady(t, s, tmReq())
			stage := m.Lease().StageID()
			batches := tsOfKind(rec, store.TopicTxStaging)
			if len(batches) != 2 || batches[0].BudgetRows() != store.TopicRowBudget || batches[1].BudgetRows() != 1 {
				t.Fatalf("mark batches: %+v", batches)
			}
			tlWantLease(t, s, tpOwnerA, stage, tlExpiryAfter(batches[1].Began, s.TopicLeasePeriod()))
			if len(clock.Waits()) == 0 {
				t.Fatal("no batch spacing through sleep seam")
			}
			if err := testkit.CheckTopicTxSpacing(rec.Records()); err != nil {
				t.Fatal(err)
			}
			if n := tpInt(t, s.DB(), `SELECT count(*) FROM topic_values WHERE collapsed_by = ?`, stage); n != int64(len(from)-1) {
				t.Fatalf("marks %d", n)
			}
			if tstRead(t, s, tpOwnerA) != beforeGet || tstAdmin(t, s) != beforeAdmin {
				t.Fatal("staging changed status")
			}
			if got := trmUsage(t, s, tpOwnerA); got != usage {
				t.Fatal("staging changed usage")
			}
			for _, v := range from {
				if n, live := tsLive(t, s, tpOwnerA, fromID, v); n != 1 || !live {
					t.Fatal("staging hid a value")
				}
			}
			switch state {
			case store.TopicStagePublished:
				res, err := m.Publish(tmContext(t))
				if err != nil || res.Inline || res.ValuesCollapsed != int64(len(from)-1) || res.ValuesMoved != 1 {
					t.Fatalf("publish %+v %v", res, err)
				}
				tpPublished(t, rec, res.Tx)
				if res.Tx.ValueRowsRead != 0 || res.Tx.BudgetRows() != 0 || res.Tx.MergeWork {
					t.Fatalf("deferred publish touched values: %+v", res.Tx)
				}
				tmWalk(t, s, want)
				if tpInt(t, s.DB(), `SELECT merged_into FROM topics WHERE topic_id = ?`, fromID) == 0 {
					t.Fatal("deferred move missing")
				}
				trmWantNoLease(t, s, tpOwnerA)
			case store.TopicStageAbandoned:
				if err := m.Release(tmContext(t)); err != nil {
					t.Fatal(err)
				}
				trmWantNoLease(t, s, tpOwnerA)
			}
			if got := tlStageState(t, s.DB(), stage); got != state {
				t.Fatalf("stage %s want %s", got, state)
			}
			if state != store.TopicStagePublished {
				trmWantReads(t, "unpublished source", s, tpOwnerA, tpKeyTwo, tpInt(t, s.DB(), `SELECT topic_number FROM topics WHERE topic_id = ?`, fromID), from)
				if tstRead(t, s, tpOwnerA) != beforeGet || trmUsage(t, s, tpOwnerA) != usage {
					t.Fatal("unpublished stage changed visible state")
				}
			}
			tmCounters(t, s)
			if trmSnap(t, s, tpOwnerB) != other {
				t.Fatal("other owner changed")
			}
			trmCheckCounters(t, s, tpOwnerB)
		})
	}
}

// The forced staged route and the ordinary commit share every persisted
// visible effect, including key version and document. Larger read-bound
// fallbacks may still move inline when their physical work fits.
func TestTopicStagedMerge_PublishMatchesVisibleCommitAndInlineLimits(t *testing.T) {
	for _, tc := range []struct {
		name             string
		moved, collapsed int
		fallback, inline bool
	}{
		{"mixed inline equivalence", 1, 1, false, true},
		{"shared read bound mixed deferred", 1, testkit.TopicMergeCollapseAtBudget, true, false},
		{"shared read bound physical deferred", 1, testkit.TopicMergeCollapseOverBudget, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, rec, _ := tpOpenTimed(t)
			into, from, want := testkit.TopicMergeCollapseSet(tc.moved, tc.collapsed)
			testkit.SeedTopicMergeValues(t, s, tpOwnerA, into, from)
			if tc.fallback {
				out, err := s.MergeTopics(tmContext(t), tmReq(), nil)
				if !errors.Is(err, store.ErrTopicMustStage) || out.Tx.Committed || out.Tx.ValueRowsRead != store.TopicValueReadBound {
					t.Fatalf("fallback %+v %v", out, err)
				}
			}
			m := tsmReady(t, s, tmReq())
			res, err := m.Publish(tmContext(t))
			if err != nil || res.Inline != tc.inline || res.ValuesMoved != int64(tc.moved) || res.ValuesCollapsed != int64(tc.collapsed) || res.KeysMoved != 1 {
				t.Fatalf("publish %+v %v", res, err)
			}
			tpPublished(t, rec, res.Tx)
			tmWalk(t, s, want)
			tmCounters(t, s)
			trmWantNoLease(t, s, tpOwnerA)
			if !tc.fallback {
				ordinary := tpOpen(t)
				testkit.SeedTopicMergeValues(t, ordinary, tpOwnerA, into, from)
				single, err := ordinary.MergeTopics(tmContext(t), tmReq(), nil)
				if err != nil {
					t.Fatal(err)
				}
				single.Tx, res.Tx = store.TopicTxStats{}, store.TopicTxStats{}
				if !reflect.DeepEqual(tpValueRows(t, ordinary.DB(), tpTopicID(t, ordinary, tpOwnerA, tpKeyOne)), tpValueRows(t, s.DB(), tpTopicID(t, s, tpOwnerA, tpKeyOne))) {
					t.Fatal("staged positions or value records differ from single commit")
				}
				if !reflect.DeepEqual(single, res) || trmUsage(t, ordinary, tpOwnerA) != trmUsage(t, s, tpOwnerA) || !reflect.DeepEqual(testkit.ReadTopicKeyState(t, ordinary, tpOwnerA, tpKeyOne.Written), testkit.ReadTopicKeyState(t, s, tpOwnerA, tpKeyOne.Written)) {
					t.Fatal("staged and ordinary effects differ")
				}
			}
		})
	}
}

// A single collision bucket continues across snapshots and only byte-equal
// live values collapse, including a match after the first bounded window.
func TestTopicStagedMerge_ContinuesCollisionBucket(t *testing.T) {
	s := tpOpen(t)
	collision := testkit.TopicStoreHashCollisions()
	collision.Values = append(append([][]byte{[]byte(testkit.TopicAddValueFirst)}, collision.Values[1:]...), collision.Target)
	testkit.SeedTopicHashCollisions(t, s, tpOwnerA, tpKeyOne, collision)
	tpSeed(t, s, tpOwnerA, tpKeyTwo, tpSeedValues([][]byte{collision.Target, []byte(testkit.TopicAddValueThird)}))
	out, err := s.MergeTopics(tmContext(t), tmReq(), nil)
	if !errors.Is(err, store.ErrTopicMustStage) || out.Tx.Committed {
		t.Fatalf("fallback %+v %v", out, err)
	}
	m := tsmReady(t, s, tmReq())
	res, err := m.Publish(tmContext(t))
	if err != nil || res.ValuesMoved != 1 || res.ValuesCollapsed != 1 || !res.Inline {
		t.Fatalf("publish %+v %v", res, err)
	}
	tmWalk(t, s, append(slices.Clone(collision.Values), []byte(testkit.TopicAddValueThird)))
	tmCounters(t, s)
}

// Checks complete older physical moves on either endpoint under the held
// lease, before the bound callback. No earlier move can survive publish.
func TestTopicStagedMerge_CompletesEarlierMovesBeforeChecks(t *testing.T) {
	for _, source := range []bool{false, true} {
		t.Run(fmt.Sprint(source), func(t *testing.T) {
			s, _, _ := tpOpenTimed(t)
			_, oldFrom, _ := tmOutstanding(t, s, testkit.TopicMergeDeferredCount)
			tpDistinct(t, s, tpOwnerA, tpKeys3, 1)
			req := store.TopicMergeRequest{Owner: tpOwnerA, FoldedIntoKey: tpKeyOne.Folded, FoldedFromKey: tpKeys3.Folded}
			if source {
				req.FoldedIntoKey, req.FoldedFromKey = req.FoldedFromKey, req.FoldedIntoKey
			}
			m, err := s.BeginStagedTopicMerge(tmContext(t), req)
			if err != nil {
				t.Fatal(err)
			}
			called := false
			err = m.Check(tmContext(t), func(store.TopicMergeFacts) bool {
				called = true
				if tpInt(t, s.DB(), `SELECT count(*) FROM topics WHERE topic_id = ?`, oldFrom) != 0 {
					t.Fatal("bound ran before physical completion")
				}
				if state, err := s.ReadTopicLease(tmContext(t), tpOwnerA); err != nil || state != store.TopicLeaseHeld {
					t.Fatalf("lease during checks %v %v", state, err)
				}
				return true
			})
			if err != nil || !called {
				t.Fatalf("check %v called %v", err, called)
			}
			if err := m.Stage(tmContext(t)); err != nil {
				t.Fatal(err)
			}
			if _, err := m.Publish(tmContext(t)); err != nil {
				t.Fatal(err)
			}
			tmCounters(t, s)
		})
	}
}

func TestTopicStagedMerge_NoOpsAndLostLeaseDoNotPublish(t *testing.T) {
	for _, tc := range []struct {
		name    string
		req     store.TopicMergeRequest
		outcome string
	}{
		{"missing", store.TopicMergeRequest{Owner: tpOwnerA, FoldedIntoKey: tpKeyOne.Folded, FoldedFromKey: tpKeys3.Folded}, "not_found"},
		{"same", store.TopicMergeRequest{Owner: tpOwnerA, FoldedIntoKey: tpKeyOne.Folded, FoldedFromKey: tpKeyOne.Folded}, "merged"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := tpOpen(t)
			into, from, _ := testkit.TopicMergeCollapseSet(1, 1)
			testkit.SeedTopicMergeValues(t, s, tpOwnerA, into, from)
			m, err := s.BeginStagedTopicMerge(tmContext(t), tc.req)
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Stage(tmContext(t)); err == nil {
				t.Fatal("staged before check")
			}
			if _, err := m.Publish(tmContext(t)); err == nil {
				t.Fatal("published before check")
			}
			if err := m.Check(tmContext(t), func(store.TopicMergeFacts) bool { t.Fatal("no-op checked bound"); return false }); err != nil {
				t.Fatal(err)
			}
			if !m.Nothing() || m.Result().Outcome != tc.outcome {
				t.Fatalf("no-op %+v", m.Result())
			}
			if err := m.Release(tmContext(t)); err != nil {
				t.Fatal(err)
			}
			trmWantNoLease(t, s, tpOwnerA)
			tmCounters(t, s)
		})
	}
	for _, loss := range tsLosses {
		t.Run(loss.name, func(t *testing.T) {
			s, rec, clock := tpOpenTimed(t)
			into, from, _ := testkit.TopicMergeCollapseSet(1, testkit.TopicMergeOverLimit)
			testkit.SeedTopicMergeValues(t, s, tpOwnerA, into, from)
			m := tsmReady(t, s, tmReq())
			usage := trmUsage(t, s, tpOwnerA)
			loss.cause(t, s, clock, m.Lease(), m.Lease().StageID())
			res, err := m.Publish(tmContext(t))
			if !errors.Is(err, store.ErrTopicLeaseLost) || res.Tx.Committed || tlLast(t, rec).Committed {
				t.Fatalf("lost publish %+v %v", res, err)
			}
			if trmUsage(t, s, tpOwnerA) != usage {
				t.Fatal("lost holder changed usage")
			}
			tmCounters(t, s)
		})
	}
}

// A visible merge and a staged publish count every potential model vector before deleting any.
// At the inline vector limit it uses point deletes; one vector over it
// defers all physical work, even though its row budget still fits.
func TestTopicMerge_InlineAndPublishHonorVectorLimit(t *testing.T) {
	boundaries := append([]testkit.TopicListedModelBoundary{{Name: "none listed", Models: []string{testkit.UpgradeFakeModelIDAlpha}, InlineValues: testkit.TopicStoreRemoveVectorInlineValues, DeferredValues: testkit.TopicStoreRemoveVectorDeferredValues}}, testkit.TopicListedModelBoundaries()...)
	for _, boundary := range boundaries {
		for _, staged := range []bool{false, true} {
			for _, populated := range []string{"none", "some", "all"} {
				for _, count := range []int{boundary.InlineValues, boundary.DeferredValues} {
					t.Run(fmt.Sprintf("%s/staged-%v/%s/count-%d", boundary.Name, staged, populated, count), func(t *testing.T) {
						s, rec, _ := tpOpenTimed(t)
						into, from, want := testkit.TopicMergeCollapseSet(1, count)
						seeds := testkit.SeedTopicMergeValues(t, s, tpOwnerA, into, from)
						expectedRemoved := int64(0)
						for i, model := range boundary.Models {
							if err := s.RecordTopicModelAtNormalStart(tmContext(t), model); err != nil {
								t.Fatal(err)
							}
							for j, seed := range seeds {
								nums := seed.ValueNumbers
								if j == 1 {
									present := len(nums)
									if populated == "none" {
										present = 0
									}
									if populated == "some" {
										present = len(nums) / (i + 2)
									}
									nums = nums[:present]
									expectedRemoved += int64(max(0, present-1))
								}
								if len(nums) == 0 {
									continue
								}
								if _, err := s.TestOnlySeedTopicVectors(tmContext(t), tpVectorSeed(tpOwnerA, model, nums, tpVectorOf)); err != nil {
									t.Fatal(err)
								}
							}
						}
						before := tpVectorCount(t, s.DB())
						var out store.TopicMergeResult
						var err error
						if staged {
							m := tsmReady(t, s, tmReq())
							out, err = m.Publish(tmContext(t))
						} else {
							out, err = s.MergeTopics(tmContext(t), tmReq(), nil)
						}
						inline := count == boundary.InlineValues
						if err != nil || out.Inline != inline {
							t.Fatalf("publish %+v %v", out, err)
						}
						deleted := int64(0)
						if inline {
							deleted = expectedRemoved
						}
						if out.Tx.VectorsRemoved != deleted || tpVectorCount(t, s.DB()) != before-deleted {
							t.Fatalf("vectors removed %d want %d", out.Tx.VectorsRemoved, deleted)
						}
						if out.Tx.MergeWork != inline {
							t.Fatal("physical merge marker differs from inline work")
						}
						for _, model := range boundary.Models {
							for _, n := range seeds[0].ValueNumbers {
								if _, ok := tpVector(t, s.DB(), store.TopicVectorKey(n, model)); !ok {
									t.Fatal("target vector removed")
								}
							}
							present := len(seeds[1].ValueNumbers)
							if populated == "none" {
								present = 0
							}
							if populated == "some" {
								present /= slices.Index(boundary.Models, model) + 2
							}
							if _, ok := tpVector(t, s.DB(), store.TopicVectorKey(seeds[1].ValueNumbers[0], model)); ok != (present > 0) {
								t.Fatal("moved vector removed")
							}
						}
						tmWalk(t, s, want)
						tcuRunKind(t, s, store.TopicCleanupMoves)
						tcuRunKind(t, s, store.TopicCleanupPurge)
						for _, model := range boundary.Models {
							for _, n := range seeds[1].ValueNumbers[1:] {
								if _, exists := tpVector(t, s.DB(), store.TopicVectorKey(n, model)); exists {
									t.Fatal("collapsed vector survived cleanup")
								}
							}
						}
						tpAwaiting(t, s, tpOwnerA, 0)
						tmCounters(t, s)
						if err := testkit.CheckTopicTxSpacing(rec.Records()); err != nil {
							t.Fatal(err)
						}
					})
				}
			}
		}

	}
}

// Dead entries above the largest live value charge the bound and continue
// across snapshots for either endpoint, without treating a dead size as live.
func TestTopicStagedMerge_ContinuesLargestLiveValueWalk(t *testing.T) {
	for _, key := range []store.TopicSeedKey{tpKeyOne, tpKeyTwo} {
		t.Run(key.Folded, func(t *testing.T) {
			s, _, _ := tpOpenTimed(t)
			scenario := testkit.SeedTopicAliasReadBound(t, s, tpOwnerA, key.Written)
			other := tpKeyTwo
			if key == tpKeyTwo {
				other = tpKeyOne
			}
			tpSeed(t, s, tpOwnerA, other, tpSeedValues([][]byte{scenario.Live}))
			out, err := s.MergeTopics(tmContext(t), tmReq(), nil)
			if !errors.Is(err, store.ErrTopicMustStage) || out.Tx.Committed {
				t.Fatalf("largest fallback %+v %v", out, err)
			}
			m, err := s.BeginStagedTopicMerge(tmContext(t), tmReq())
			if err != nil {
				t.Fatal(err)
			}
			checked := false
			if err := m.Check(tmContext(t), func(f store.TopicMergeFacts) bool {
				checked = true
				if f.LargestValue != int64(len(scenario.Live)) {
					t.Fatalf("largest %+v", f)
				}
				return true
			}); err != nil || !checked {
				t.Fatalf("continued check %v", err)
			}
			if err := m.Stage(tmContext(t)); err != nil {
				t.Fatal(err)
			}
			if _, err := m.Publish(tmContext(t)); err != nil {
				t.Fatal(err)
			}
			tmWalk(t, s, [][]byte{scenario.Live})
			tmCounters(t, s)
		})
	}
}

// Cleanup uses the physical merge primitive but must preserve all caller reads
// and every value's identity and embedding facts between committed batches.
func TestTopicCleanup_OwnerScopedDrainLeavesOtherOwnerOutstanding(t *testing.T) {
	for _, kind := range []store.TopicCleanupKind{store.TopicCleanupMoves, store.TopicCleanupMergeMarks, store.TopicCleanupMergedTopics} {
		t.Run(string(kind), func(t *testing.T) {
			dir, s, rec, _ := tlOpen(t)
			for _, owner := range []string{tpOwnerA, tpOwnerB} {
				switch kind {
				case store.TopicCleanupMoves:
					testkit.SeedTopicOutstandingMerge(t, s, owner, nil, testkit.TopicStoreBulkValues(testkit.TopicMergeDeferredCount))
				case store.TopicCleanupMergeMarks:
					if err := testkit.SeedTopicCleanupMergeStage(t, s, owner).Release(tmContext(t)); err != nil {
						t.Fatal(err)
					}
				case store.TopicCleanupMergedTopics:
					testkit.SeedTopicOutstandingMerge(t, s, owner, testkit.TopicStoreBulkValues(tcuKept), nil)
				}
				if got, found := testkit.TopicCleanupOutstandingForOwner(t, dir, owner); !found || got != kind {
					t.Fatalf("owner's first kind=%s found=%v want=%s", got, found, kind)
				}
			}
			before := tcuReads(t, s, tpOwnerA, tpOwnerB)
			digest := tcuDigest(t, s)
			// The absent-owner read and wait create neither owner nor work.
			if _, found := testkit.TopicCleanupOutstandingForOwner(t, dir, testkit.CallerUnknownPosterID); found {
				t.Fatal("unknown owner inherited another owner's work")
			}
			testkit.WaitTopicCleanupDoneForOwner(t, dir, testkit.CallerUnknownPosterID)
			if tcuDigest(t, s) != digest {
				t.Fatal("readonly cleanup discovery changed state")
			}
			// Drain the later owner while the first still has work. Global
			// discovery would choose the first owner's seed at every step.
			for range tcuMaxBatches {
				work, found, err := s.FindTopicCleanupForOwner(tmContext(t), tpOwnerB)
				if err != nil {
					t.Fatal(err)
				}
				if !found {
					break
				}
				if _, err := s.RunTopicCleanupBatch(tmContext(t), work); err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(tcuReads(t, s, tpOwnerA, tpOwnerB), before) {
					t.Fatal("owner drain changed caller reads")
				}
				tmCounters(t, s)
			}
			testkit.WaitTopicCleanupDoneForOwner(t, dir, tpOwnerB)
			if got, found := testkit.TopicCleanupOutstandingForOwner(t, dir, tpOwnerA); !found || got != kind {
				t.Fatalf("other owner's work changed: %s %v", got, found)
			}
			if got, found := testkit.TopicCleanupOutstanding(t, dir); !found || got != kind {
				t.Fatalf("global read lost remaining kind: %s %v", got, found)
			}
			for range tcuMaxBatches {
				if _, _, found := tcuStep(t, s); !found {
					break
				}
			}
			testkit.WaitTopicCleanupDone(t, dir)
			testkit.CheckTopicConsistency(t, dir)
			testkit.CheckTopicTxUntagged(t, rec.Records())
		})
	}
}

func TestTopicCleanup_MergeKindsDrainAndAreIdempotent(t *testing.T) {
	for _, scenario := range []string{"deferred move", "abandoned marks", "empty merged record"} {
		t.Run(scenario, func(t *testing.T) {
			dir, s, rec, _ := tlOpen(t)
			var source, stage int64
			switch scenario {
			case "deferred move":
				into, from, _ := testkit.TopicMergeCollapseSet(testkit.TopicMergeDeferredCount, tcuWork)
				_, source = testkit.SeedTopicOutstandingMerge(t, s, tpOwnerA, into, from)
			case "abandoned marks":
				into, from, _ := testkit.TopicMergeCollapseSet(1, testkit.TopicMergeOverLimit)
				testkit.SeedTopicMergeValues(t, s, tpOwnerA, into, from)
				m := tsmReady(t, s, tmReq())
				stage = m.Lease().StageID()
				if err := m.Release(tmContext(t)); err != nil {
					t.Fatal(err)
				}
			case "empty merged record":
				_, source = testkit.SeedTopicOutstandingMerge(t, s, tpOwnerA, testkit.TopicStoreBulkValues(tcuKept), nil)
			}
			tpDistinct(t, s, tpOwnerB, tpKeyOne, tcuKept)
			before := tcuReads(t, s, tpOwnerA, tpOwnerB)
			admin := tstAdmin(t, s)
			searchQuery := store.TopicLexicalQuery{Owner: tpOwnerA, FoldedKey: tpKeyOne.Folded, Text: tpKeyOne.Written, Depth: store.TopicValueReadBound, Take: store.TopicValueReadBound}
			search, err := s.ReadTopicLexical(tmContext(t), searchQuery)
			if err != nil || !search.Found || len(search.Hits) == 0 {
				t.Fatalf("premise: lexical search must find live values: %+v %v", search, err)
			}
			owners, err := s.ReadTopicOwners(tmContext(t), store.TopicOwnersQuery{Limit: store.TopicValueReadBound})
			if err != nil {
				t.Fatal(err)
			}
			// Non-default embedding facts make an accidental reset observable.
			if _, err := s.DB().Exec(`UPDATE topic_values SET first_outcome_phase = ?, latest_attempt_phase = ? WHERE owner_id = ?`, testkit.TopicStoreFirstOutcomePhase, testkit.TopicStoreStatePhase, tpOwnerID(t, s, tpOwnerA)); err != nil {
				t.Fatal(err)
			}
			facts := tcmEmbeddingFacts(t, s)
			var works []store.TopicCleanupWork
			var kinds []store.TopicCleanupKind
			for range tcuMaxBatches {
				work, batch, found := tcuStep(t, s)
				if !found {
					break
				}
				works = append(works, work)
				kinds = append(kinds, batch.Kind)
				if after := tcuReads(t, s, tpOwnerA, tpOwnerB); !reflect.DeepEqual(after, before) {
					t.Fatal("cleanup changed get/list/usage/status")
				}
				if got := tstAdmin(t, s); got != admin {
					t.Fatal("cleanup changed admin status")
				}
				if got, err := s.ReadTopicLexical(tmContext(t), searchQuery); err != nil || !reflect.DeepEqual(got, search) {
					t.Fatalf("cleanup changed lexical search: %v", err)
				}
				if got, err := s.ReadTopicOwners(tmContext(t), store.TopicOwnersQuery{Limit: store.TopicValueReadBound}); err != nil || !reflect.DeepEqual(got, owners) {
					t.Fatalf("owners changed: %v", err)
				}
				tcmWantEmbeddingFacts(t, s, facts)
				tmCounters(t, s)
				if n := tpInt(t, s.DB(), `SELECT count(*) FROM topic_values v LEFT JOIN topics tp ON tp.topic_id=v.topic_id WHERE tp.topic_id IS NULL`); n != 0 {
					t.Fatal("orphan value")
				}
			}
			switch scenario {
			case "deferred move":
				if len(kinds) < 2 || !slices.Contains(kinds, store.TopicCleanupMoves) {
					t.Fatalf("move was not batched: %v", kinds)
				}
			case "abandoned marks":
				if !slices.Contains(kinds, store.TopicCleanupMergeMarks) || !slices.Contains(kinds, store.TopicCleanupStages) {
					t.Fatalf("marks and stage not drained: %v", kinds)
				}
				if tpInt(t, s.DB(), `SELECT count(*) FROM topic_stages WHERE stage_id=?`, stage) != 0 {
					t.Fatal("finished merge stage remains")
				}
			case "empty merged record":
				if !slices.Equal(kinds, []store.TopicCleanupKind{store.TopicCleanupMergedTopics}) {
					t.Fatalf("record cleanup: %v", kinds)
				}
			}
			if source != 0 && tpInt(t, s.DB(), `SELECT count(*) FROM topics WHERE topic_id=?`, source) != 0 {
				t.Fatal("merged source record remains")
			}
			if tpInt(t, s.DB(), `SELECT count(*) FROM topic_values WHERE collapsed_by IS NOT NULL`) != 0 {
				t.Fatal("abandoned collapse marks remain")
			}
			testkit.CheckTopicConsistency(t, dir)
			digest := tcuDigest(t, s)
			for _, work := range works {
				batch, err := s.RunTopicCleanupBatch(tmContext(t), work)
				if err != nil || batch.Rows != 0 || !batch.Tx.Committed || tcuDigest(t, s) != digest {
					t.Fatalf("stale work changed state: %+v %v", batch, err)
				}
			}
			testkit.CheckTopicTxUntagged(t, rec.Records())
		})
	}
}

// Embedding facts are keyed by the immutable value number. Purged values may
// disappear; every retained row keeps the complete embedding/retry state.
func tcmEmbeddingFacts(t *testing.T, s *store.Store) map[int64]string {
	t.Helper()
	rows, err := s.DB().Query(`SELECT value_number, json_array(vector_model,vector_key_version,charged_failures,failed_retries,retry_due_ms,first_outcome_phase,latest_attempt_phase) FROM topic_values`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[int64]string{}
	for rows.Next() {
		var n int64
		var fact string
		if err := rows.Scan(&n, &fact); err != nil {
			t.Fatal(err)
		}
		out[n] = fact
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}
func tcmWantEmbeddingFacts(t *testing.T, s *store.Store, want map[int64]string) {
	t.Helper()
	for n, fact := range tcmEmbeddingFacts(t, s) {
		if original, ok := want[n]; !ok || fact != original {
			t.Fatalf("value %d changed embedding facts", n)
		}
	}
}

func TestTopicCleanup_MoveInterleavesWithForegroundCompletion(t *testing.T) {
	for _, cleanupFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("cleanup first=%v", cleanupFirst), func(t *testing.T) {
			dir, s, rec, _ := tlOpen(t)
			_, source, want := tmOutstanding(t, s, testkit.TopicMergeDeferredCount)
			tpDistinct(t, s, tpOwnerA, tpKeys3, tcuKept)
			move := tmMove(t, s)
			work, found, err := s.FindTopicCleanup(tmContext(t))
			if err != nil || !found || work.Kind != store.TopicCleanupMoves {
				t.Fatal("no move work")
			}
			before := tcuReads(t, s, tpOwnerA)
			kinds := []store.TopicTxKind{store.TopicTxMergeEnd, store.TopicTxCleanup}
			if cleanupFirst {
				slices.Reverse(kinds)
			}
			first, err := s.RunTopicMergeBatch(tmContext(t), move, kinds[0])
			if err != nil || first.Done {
				t.Fatalf("first batch %+v %v", first, err)
			}
			for range tcuMaxBatches {
				out, err := s.RunTopicMergeBatch(tmContext(t), move, kinds[1])
				if err != nil {
					t.Fatal(err)
				}
				tmWalk(t, s, want)
				tmCounters(t, s)
				if !reflect.DeepEqual(tcuReads(t, s, tpOwnerA), before) {
					t.Fatal("interleaving changed reads")
				}
				if out.Done {
					break
				}
			}
			if tpInt(t, s.DB(), `SELECT count(*) FROM topics WHERE topic_id=?`, source) != 0 {
				t.Fatal("source record remains")
			}
			stale, err := s.RunTopicCleanupBatch(tmContext(t), work)
			if err != nil || stale.Rows != 0 {
				t.Fatalf("stale cleanup %+v %v", stale, err)
			}
			testkit.CheckTopicConsistency(t, dir)
			testkit.CheckTopicTxUntagged(t, rec.Records())
		})
	}
}

// A discovery hint is revalidated inside the transaction. Both staging marks
// and anomalously finished-but-leased stages prevent cleanup from moving them.
func TestTopicCleanup_MoveRechecksNewStageProtection(t *testing.T) {
	for _, mark := range []string{"staged_by", "removed_by", "collapsed_by"} {
		for _, finished := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s finished=%v", mark, finished), func(t *testing.T) {
				s, rec, _ := tpOpenTimed(t)
				_, source, _ := tmOutstanding(t, s, tcuWork)
				work, found, err := s.FindTopicCleanup(tmContext(t))
				if err != nil || !found {
					t.Fatal("missing work")
				}
				lease := tlTake(t, s, tpOwnerA, store.TopicStageMerge)
				defer s.ReleaseTopicLease(tmContext(t), lease)
				if finished {
					if _, err := s.DB().Exec(`UPDATE topic_stages SET state='abandoned' WHERE stage_id=?`, lease.StageID()); err != nil {
						t.Fatal(err)
					}
				}
				flag := ""
				if mark == "removed_by" {
					flag = ", removed=1"
				}
				if mark == "collapsed_by" {
					flag = ", collapsed=1"
				}
				if _, err := s.DB().Exec(`UPDATE topic_values SET `+mark+`=?`+flag+` WHERE topic_id=?`, lease.StageID(), source); err != nil {
					t.Fatal(err)
				}
				before := tcuDigest(t, s)
				stages := tpInt(t, s.DB(), `SELECT count(*) FROM topic_stages WHERE stage_id=?`, lease.StageID())
				got, err := s.RunTopicCleanupBatch(tmContext(t), work)
				if err != nil || got.Rows != 0 || tcuDigest(t, s) != before {
					t.Fatalf("protected stale work: %+v %v", got, err)
				}
				if tpInt(t, s.DB(), `SELECT count(*) FROM topic_stages WHERE stage_id=?`, lease.StageID()) != stages {
					t.Fatal("stage changed")
				}
				if next, found, err := s.FindTopicCleanup(tmContext(t)); err != nil || found {
					t.Fatalf("protected source discovered: %+v %v %v", next, found, err)
				}
				testkit.CheckTopicTxUntagged(t, rec.Records())
			})
		}
	}
}

func TestTopicCleanup_MergeMoveVectorCap(t *testing.T) {
	dir, s, rec, _ := tlOpen(t)
	perBatch := store.TopicVectorCap / 2
	into, from, _ := testkit.TopicMergeCollapseSet(0, perBatch+1)
	_, source := testkit.SeedTopicOutstandingMerge(t, s, tpOwnerA, into, from)
	alpha, beta := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta
	listed, err := json.Marshal([]string{beta})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB().Exec(`UPDATE topic_embedding_state SET current_model=?,model_list=? WHERE id=1`, alpha, string(listed)); err != nil {
		t.Fatal(err)
	}
	nums := []int64{}
	for _, row := range tpValueRows(t, s.DB(), source) {
		nums = append(nums, row.Number)
	}
	for _, model := range []string{alpha, beta} {
		if _, err := s.TestOnlySeedUnrecordedTopicVectors(tmContext(t), tpVectorSeed(tpOwnerA, model, nums, tpVectorOf)); err != nil {
			t.Fatal(err)
		}
	}
	before := tcuReads(t, s, tpOwnerA)
	var removed int64
	for range tcuMaxBatches {
		_, batch, found := tcuStep(t, s)
		if !found {
			break
		}
		if batch.Kind != store.TopicCleanupMoves {
			t.Fatalf("unexpected kind %s", batch.Kind)
		}
		if removed == 0 && (batch.Tx.VectorsRemoved <= 0 || batch.Tx.VectorsRemoved >= store.TopicVectorCap) {
			t.Fatalf("first merge batch lacks progress or lock-hold headroom: %+v", batch.Tx)
		}
		removed += batch.Tx.VectorsRemoved
		if !reflect.DeepEqual(tcuReads(t, s, tpOwnerA), before) {
			t.Fatal("vector cleanup changed reads")
		}
		tmCounters(t, s)
	}
	if removed != int64(2*len(nums)) || tpVectorCount(t, s.DB()) != 0 {
		t.Fatalf("vectors removed=%d expected=%d", removed, 2*len(nums))
	}
	testkit.CheckTopicConsistency(t, dir)
	testkit.CheckTopicTxUntagged(t, rec.Records())
}

// More than one candidate window may carry another active mark. Discovery's
// eligible hint must make progress; all protected and duplicate rows are still
// charged to the same read budget, and neither stage nor lease changes.
func TestTopicCleanup_MergeProtectedPrefixAndStaleSeeds(t *testing.T) {
	for _, kind := range []store.TopicCleanupKind{store.TopicCleanupMoves, store.TopicCleanupMergeMarks} {
		t.Run(string(kind), func(t *testing.T) {
			dir, s, rec, _ := tlOpen(t)
			var source int64
			var abandoned int64
			if kind == store.TopicCleanupMoves {
				_, source, _ = tmOutstanding(t, s, testkit.TopicPurgeProtectedPrefix+tcuWork)
			} else {
				into, from, _ := testkit.TopicMergeCollapseSet(1, testkit.TopicPurgeProtectedPrefix+tcuWork)
				testkit.SeedTopicMergeValues(t, s, tpOwnerA, into, from)
				m := tsmReady(t, s, tmReq())
				abandoned = m.Lease().StageID()
				if err := m.Release(tmContext(t)); err != nil {
					t.Fatal(err)
				}
				source = tpTopicID(t, s, tpOwnerA, tpKeyTwo)
			}
			lease := tlTake(t, s, tpOwnerA, store.TopicStageRemove)
			defer s.ReleaseTopicLease(tmContext(t), lease)
			if _, err := s.DB().Exec(`UPDATE topic_values SET removed=1,removed_by=? WHERE value_number IN (SELECT value_number FROM topic_values WHERE topic_id=? ORDER BY position LIMIT ?)`, lease.StageID(), source, testkit.TopicPurgeProtectedPrefix); err != nil {
				t.Fatal(err)
			}
			before := tcuReads(t, s, tpOwnerA)
			stages := testkit.TopicStageStates(t, dir)
			held, err := s.ReadTopicLease(tmContext(t), tpOwnerA)
			if err != nil {
				t.Fatal(err)
			}
			owner := tpOwnerID(t, s, tpOwnerA)
			var stale store.TopicCleanupWork
			for range tcuWork {
				work, found, err := s.FindTopicCleanup(tmContext(t))
				if err != nil || !found || work.Kind != kind {
					t.Fatalf("protected prefix hides %s: %+v %v %v", kind, work, found, err)
				}
				stale = work
				seedQuery := `SELECT value_number FROM topic_values WHERE topic_id=? AND removed_by IS NULL ORDER BY position LIMIT 1`
				if kind == store.TopicCleanupMergeMarks {
					seedQuery = `SELECT value_number FROM topic_values WHERE topic_id=? AND removed_by IS NULL AND collapsed_by IS NOT NULL ORDER BY position LIMIT 1`
				}
				seed := tpInt(t, s.DB(), seedQuery, source)
				var numbers []int64
				var steps, scans int
				if kind == store.TopicCleanupMoves {
					numbers, _, steps, scans = tcuPurgeRead(t, s, store.TopicCleanupMoveSQL, owner, source, seed, store.TopicValueReadBound)
				} else {
					numbers, _, steps, scans = tcuPurgeRead(t, s, store.TopicMergeMarksSQL, owner, seed, store.TopicValueReadBound)
				}
				if len(numbers) != store.TopicValueReadBound || numbers[0] != seed || steps == 0 || scans != 0 {
					t.Fatalf("candidate stream rows=%d first=%d seed=%d vm=%d scans=%d", len(numbers), numbers[0], seed, steps, scans)
				}
				batch, err := s.RunTopicCleanupBatch(tmContext(t), work)
				if err != nil || batch.Rows != 1 || batch.Tx.ValueRowsRead != store.TopicValueReadBound {
					t.Fatalf("bounded seeded batch: %+v %v", batch, err)
				}
				if !reflect.DeepEqual(tcuReads(t, s, tpOwnerA), before) {
					t.Fatal("prefix cleanup changed reads")
				}
				tmCounters(t, s)
			}
			// Reuse the now-gone/moved/cleared seed: protected candidates stay put.
			digest := tcuDigest(t, s)
			batch, err := s.RunTopicCleanupBatch(tmContext(t), stale)
			if err != nil || batch.Rows != 0 || batch.Tx.ValueRowsRead > store.TopicValueReadBound || tcuDigest(t, s) != digest {
				t.Fatalf("stale seed: %+v %v", batch, err)
			}
			if !reflect.DeepEqual(testkit.TopicStageStates(t, dir), stages) {
				t.Fatal("cleanup changed stages")
			}
			if got, err := s.ReadTopicLease(tmContext(t), tpOwnerA); err != nil || !reflect.DeepEqual(got, held) {
				t.Fatal("cleanup changed lease")
			}
			if n := tpInt(t, s.DB(), `SELECT count(*) FROM topic_values WHERE removed_by=?`, lease.StageID()); n != testkit.TopicPurgeProtectedPrefix {
				t.Fatalf("active marks lost: %d", n)
			}
			if abandoned != 0 && tpInt(t, s.DB(), `SELECT count(*) FROM topic_values WHERE collapsed_by=?`, abandoned) != testkit.TopicPurgeProtectedPrefix {
				t.Fatal("protected abandoned marks cleared")
			}
			testkit.CheckTopicTxUntagged(t, rec.Records())
		})
	}
}

// Discovery returns immediately on an eligible row at either source size;
// candidate work is capped before liveness and stage protection are evaluated.
func TestTopicCleanup_MergeCandidateRuntimeWorkIsBounded(t *testing.T) {
	for _, kind := range []store.TopicCleanupKind{store.TopicCleanupMoves, store.TopicCleanupMergeMarks} {
		t.Run(string(kind), func(t *testing.T) {
			var firstSteps, firstDiscovery int
			for _, count := range []int{testkit.TopicPurgeProtectedPrefix, testkit.TopicPurgeLargeMergedValues} {
				s, _, _ := tpOpenTimed(t)
				var source int64
				if kind == store.TopicCleanupMoves {
					_, source, _ = tmOutstanding(t, s, count)
				} else {
					into, from, _ := testkit.TopicMergeCollapseSet(1, count)
					testkit.SeedTopicMergeValues(t, s, tpOwnerA, into, from)
					m := tsmReady(t, s, tmReq())
					if err := m.Release(tmContext(t)); err != nil {
						t.Fatal(err)
					}
					source = tpTopicID(t, s, tpOwnerA, tpKeyTwo)
				}
				seed := tpInt(t, s.DB(), `SELECT min(value_number) FROM topic_values WHERE topic_id=?`, source)
				owner := tpOwnerID(t, s, tpOwnerA)
				var numbers []int64
				var steps, scans, discovery, discoveryScans int
				if kind == store.TopicCleanupMoves {
					numbers, _, steps, scans = tcuPurgeRead(t, s, store.TopicCleanupMoveSQL, owner, source, seed, store.TopicValueReadBound)
					_, _, discovery, discoveryScans = tcuPurgeRead(t, s, store.FindTopicMovesSQL)
				} else {
					numbers, _, steps, scans = tcuPurgeRead(t, s, store.TopicMergeMarksSQL, owner, seed, store.TopicValueReadBound)
					_, _, discovery, discoveryScans = tcuPurgeRead(t, s, store.FindTopicMergeMarksSQL)
				}
				if len(numbers) != store.TopicValueReadBound || steps == 0 || discovery == 0 || scans != 0 || discoveryScans != 0 {
					t.Fatalf("unbounded runtime: rows=%d vm=%d/%d scans=%d/%d", len(numbers), steps, discovery, scans, discoveryScans)
				}
				if firstSteps == 0 {
					firstSteps, firstDiscovery = steps, discovery
				} else if steps > firstSteps || discovery > firstDiscovery {
					t.Fatalf("source growth expanded work: candidates %d -> %d discovery %d -> %d", firstSteps, steps, firstDiscovery, discovery)
				}
				t.Logf("%s count=%d: candidate VM steps=%d discovery VM steps=%d", kind, count, steps, discovery)
			}
		})
	}
}

func TestTopicCleanup_MergeMarksRecheckAndKeepAnotherStage(t *testing.T) {
	for _, replacement := range []bool{false, true} {
		t.Run(fmt.Sprintf("replacement stage=%v", replacement), func(t *testing.T) {
			dir, s, rec, _ := tlOpen(t)
			into, from, _ := testkit.TopicMergeCollapseSet(1, tcuWork)
			testkit.SeedTopicMergeValues(t, s, tpOwnerA, into, from)
			m := tsmReady(t, s, tmReq())
			old := m.Lease().StageID()
			if err := m.Release(tmContext(t)); err != nil {
				t.Fatal(err)
			}
			work, found, err := s.FindTopicCleanup(tmContext(t))
			if err != nil || !found || work.Kind != store.TopicCleanupMergeMarks {
				t.Fatal("missing abandoned marks")
			}
			source := tpTopicID(t, s, tpOwnerA, tpKeyTwo)
			// Discovery's first seed gains protection or changes stage before commit.
			seed := tpInt(t, s.DB(), `SELECT min(value_number) FROM topic_values WHERE collapsed_by=?`, old)
			lease := tlTake(t, s, tpOwnerA, store.TopicStageMerge)
			defer s.ReleaseTopicLease(tmContext(t), lease)
			if replacement {
				if _, err := s.DB().Exec(`UPDATE topic_values SET collapsed_by=? WHERE value_number=?`, lease.StageID(), seed); err != nil {
					t.Fatal(err)
				}
			} else {
				if _, err := s.DB().Exec(`UPDATE topic_values SET removed=1,removed_by=? WHERE value_number=?`, lease.StageID(), seed); err != nil {
					t.Fatal(err)
				}
			}
			before := tcuReads(t, s, tpOwnerA)
			batch, err := s.RunTopicCleanupBatch(tmContext(t), work)
			wantReads := int64(tcuWork + 1)
			if replacement {
				wantReads--
			}
			if err != nil || batch.Rows != tcuWork-1 || batch.Tx.ValueRowsRead != wantReads {
				t.Fatalf("rechecked marks: rows=%d reads=%d err=%v", batch.Rows, batch.Tx.ValueRowsRead, err)
			}
			if got := tpInt(t, s.DB(), `SELECT collapsed_by FROM topic_values WHERE value_number=?`, seed); got != old && !replacement || replacement && got != lease.StageID() {
				t.Fatal("another stage's protected mark was cleared")
			}
			if !reflect.DeepEqual(tcuReads(t, s, tpOwnerA), before) {
				t.Fatal("mark cleanup changed live reads")
			}
			if tpInt(t, s.DB(), `SELECT count(*) FROM topic_values WHERE topic_id=?`, source) != int64(len(from)) {
				t.Fatal("abandonment deleted a value")
			}
			tmCounters(t, s)
			testkit.CheckTopicTxUntagged(t, rec.Records())
			// Release the protection; all remaining marks and both stages drain.
			if err := s.ReleaseTopicLease(tmContext(t), lease); err != nil {
				t.Fatal(err)
			}
			for range tcuMaxBatches {
				_, _, found := tcuStep(t, s)
				if !found {
					break
				}
			}
			testkit.CheckTopicConsistency(t, dir)
		})
	}
}

// Empty record deletion rechecks all foreign-key references, including a
// reference installed after discovery, and retires a source after its finished
// stage is removed. The same guard also protects physical move retirement.
func TestTopicCleanup_MergedRecordRechecksReferences(t *testing.T) {
	for _, reference := range []string{"topic_id", "from_topic_id", "merged_into"} {
		t.Run(reference, func(t *testing.T) {
			dir, s, rec, _ := tlOpen(t)
			_, source := testkit.SeedTopicOutstandingMerge(t, s, tpOwnerA, testkit.TopicStoreBulkValues(tcuKept), nil)
			work, found, err := s.FindTopicCleanup(tmContext(t))
			if err != nil || !found || work.Kind != store.TopicCleanupMergedTopics {
				t.Fatal("empty merged source not discovered")
			}
			lease := tlTake(t, s, tpOwnerA, store.TopicStageMerge)
			if reference == "merged_into" {
				tpDistinct(t, s, tpOwnerA, tpKeys3, 0)
				other := tpTopicID(t, s, tpOwnerA, tpKeys3)
				if _, err := s.DB().Exec(`UPDATE topics SET state='merged',merged_into=?,merge_offset=0 WHERE topic_id=?`, source, other); err != nil {
					t.Fatal(err)
				}
			} else {
				if _, err := s.DB().Exec(`UPDATE topic_stages SET `+reference+`=? WHERE stage_id=?`, source, lease.StageID()); err != nil {
					t.Fatal(err)
				}
			}
			before := tcuDigest(t, s)
			batch, err := s.RunTopicCleanupBatch(tmContext(t), work)
			if err != nil || batch.Rows != 0 || tcuDigest(t, s) != before {
				t.Fatalf("referenced record deleted: %+v %v", batch, err)
			}
			if reference == "merged_into" {
				if _, err := s.DB().Exec(`UPDATE topics SET state='live',merged_into=NULL,merge_offset=NULL WHERE merged_into=?`, source); err != nil {
					t.Fatal(err)
				}
			}
			if err := s.ReleaseTopicLease(tmContext(t), lease); err != nil {
				t.Fatal(err)
			}
			for range tcuMaxBatches {
				_, _, found := tcuStep(t, s)
				if !found {
					break
				}
			}
			if tpInt(t, s.DB(), `SELECT count(*) FROM topics WHERE topic_id=?`, source) != 0 {
				t.Fatal("released merged source not retired")
			}
			testkit.CheckTopicConsistency(t, dir)
			testkit.CheckTopicTxUntagged(t, rec.Records())
		})
	}
}

// TestTopicEmbeddingState_NormalStartsAndReadOnlyPersistence pins the whole
// record, the list/note rule and one unspaced bookkeeping write per change.
func TestTopicEmbeddingState_NormalStartsAndReadOnlyPersistence(t *testing.T) {
	ctx, dir := context.Background(), t.TempDir()
	s, rec := tpOpenIn(t, dir)
	seeded := tpDistinct(t, s, tpOwnerA, tpKeyOne, 2)
	alpha, beta := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta
	if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerA, alpha, seeded.ValueNumbers, tpVectorOf)); err != nil {
		t.Fatal(err)
	}
	// Snapshot logical tables and owner indexes, including exact value and
	// vector bytes, while excluding only the singleton this test changes.
	snapshot := func() map[string]string { return testkit.ReadTopicDataSnapshot(t, s) }
	before := snapshot()
	vectors := tpVectorCount(t, s.DB())
	want := store.TopicEmbeddingState{Phase: store.TopicPhaseSteady, ModelList: []string{}}
	assertState := func() {
		t.Helper()
		got, err := s.ReadTopicEmbeddingState(ctx)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("record=%+v, err=%v, want %+v", got, err, want)
		}
		tx, err := s.DB().BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		snap, err := store.ReadTopicEmbeddingState(ctx, tx)
		if err != nil || !reflect.DeepEqual(snap, want) {
			t.Fatalf("snapshot record=%+v, err=%v, want %+v", snap, err, want)
		}
	}
	assertState()
	for _, tc := range []struct {
		model   string
		list    []string
		note    string
		changed bool
	}{
		{alpha, []string{}, "", true}, {alpha, []string{}, "", false},
		{beta, []string{alpha}, "", true}, {alpha, []string{beta}, alpha, true},
		{alpha, []string{beta}, alpha, false},
	} {
		count := len(rec.Records())
		spacing := tpSpacingMS(t, s.DB())
		if err := s.RecordTopicModelAtNormalStart(ctx, tc.model); err != nil {
			t.Fatal(err)
		}
		want.CurrentModel, want.ModelList, want.StaleVectorModel = tc.model, tc.list, tc.note
		assertState()
		got := rec.Records()[count:]
		if !tc.changed {
			if len(got) != 0 {
				t.Fatalf("identical start emitted %d transactions", len(got))
			}
		} else {
			if len(got) != 1 || got[0].Kind != store.TopicTxEmbeddingState || !got[0].Committed || len(got[0].Statements) != 1 {
				t.Fatalf("model change transactions=%+v", got)
			}
			st := got[0].Statements[0]
			if st.Bookkeeping != store.TopicBookEmbeddingState || st.Kind != store.TopicStmtUpdate || st.Rows != 1 || got[0].Kind.IsBatch() {
				t.Fatalf("model write=%+v", got[0])
			}
		}
		if !reflect.DeepEqual(snapshot(), before) || tpVectorCount(t, s.DB()) != vectors || tpSpacingMS(t, s.DB()) != spacing {
			t.Fatal("model write changed Topic data, vectors or batch spacing")
		}
	}
	if err := s.RecordTopicModelAtNormalStart(ctx, ""); err == nil {
		t.Fatal("empty active model accepted")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	readonly, err := store.ReadTopicEmbeddingStateFromDir(ctx, dir)
	if err != nil || !reflect.DeepEqual(readonly, want) {
		t.Fatalf("read-only persisted record=%+v, %v", readonly, err)
	}
	s, _ = tpOpenIn(t, dir)
	assertState()
}

// Model bookkeeping preserves vectors and genuine failed/removed values.
func TestTopicEmbeddingState_BookkeepingPreservesOutcomes(t *testing.T) {
	t.Parallel()
	s, _, _ := tpOpenTimed(t)
	ctx := context.Background()
	a, b, c := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta, testkit.UpgradeFakeModelIDGamma
	teModel(t, s, a)
	seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicStoreRemoveVectorDeferredValues+2)
	work := teWork(t, s, testkit.TopicEmbedSingle*2)
	teWrite(t, s, teOutcome(work.Candidates[0], a, store.TopicEmbedSuccess), teOutcome(work.Candidates[1], a, store.TopicEmbedRefused))
	if !teRead(t, s, seed.ValueNumbers[1]).Failed || tpVectorCount(t, s.DB()) != 1 {
		t.Fatal("fixture needs a real failed outcome and a stored vector")
	}
	values := testkit.TopicStoreValues(len(seed.ValueNumbers), testkit.TopicStoreValueMinSize)
	trmRemove(t, s, tpOwnerA, tpKeyOne, values[2:])
	if got := tpInt(t, s.DB(), `SELECT count(*) FROM topic_values WHERE removed=1`); got != int64(len(values)-2) {
		t.Fatalf("committed removed rows=%d, want %d", got, len(values)-2)
	}
	// No workers or cleanup run here: every byte of business data, vectors,
	// failure/retry fields and committed removal marks must survive bookkeeping.
	before := testkit.ReadTopicDataSnapshot(t, s)
	for _, transition := range []struct {
		name string
		run  func() error
	}{
		{"normal reconciliation", func() error { return s.RecordTopicModelAtNormalStart(ctx, b) }},
		{"upgrade start", func() error { return s.RecordTopicModelAtUpgradeStart(ctx, c) }},
		{"Topic phase start", func() error {
			started, err := s.StartTopicReembedPhase(ctx, c)
			if err == nil && !started {
				t.Fatal("Topic phase did not start")
			}
			return err
		}},
	} {
		if err := transition.run(); err != nil {
			t.Fatalf("%s: %v", transition.name, err)
		}
		if after := testkit.ReadTopicDataSnapshot(t, s); !reflect.DeepEqual(after, before) {
			t.Fatalf("%s changed Topic data: before=%v after=%v", transition.name, before, after)
		}
	}
}

// The whole-record seed supports unreachable lifecycle fixtures, but cannot
// violate the invariant that the current model is absent from the model list.
func TestTopicEmbeddingState_WholeRecordSeed(t *testing.T) {
	ctx := context.Background()
	s, rec := tpOpenRecorded(t)
	a := testkit.UpgradeFakeModelIDAlpha
	start, deletion, stale := int64(0), testkit.TopicModelDeletionProgress, testkit.TopicModelStaleProgress
	want := store.TopicEmbeddingState{
		CurrentModel: a, Phase: store.TopicPhaseMessageUpgrade,
		UpgradeStartNumber: &start, ModelList: []string{testkit.UpgradeFakeModelIDBeta},
		StaleVectorModel: a, DeletionPassProgress: &deletion, StalePassProgress: &stale,
	}
	testkit.SeedTopicModelData(t, s)
	data := testkit.ReadTopicDataSnapshot(t, s)
	count := len(rec.Records())
	stats, err := s.TestOnlySeedTopicEmbeddingState(ctx, want)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Kind != store.TopicTxSeeding || !stats.Committed || len(stats.Statements) != 1 ||
		stats.BookkeepingRows(store.TopicBookEmbeddingState) != 1 || len(rec.Records()) != count+1 {
		t.Fatalf("seed transaction=%+v", stats)
	}
	got, err := s.ReadTopicEmbeddingState(ctx)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("seed=%+v, %v; want %+v", got, err, want)
	}
	invalid := want
	invalid.ModelList = append(slices.Clone(want.ModelList), a)
	count = len(rec.Records())
	if _, err := s.TestOnlySeedTopicEmbeddingState(ctx, invalid); err == nil {
		t.Fatal("seed accepted a listed current model")
	}
	got, err = s.ReadTopicEmbeddingState(ctx)
	if err != nil || !reflect.DeepEqual(got, want) || len(rec.Records()) != count {
		t.Fatalf("invalid seed changed state=%+v, %v", got, err)
	}
	if !reflect.DeepEqual(testkit.ReadTopicDataSnapshot(t, s), data) {
		t.Fatal("state seed touched Topic data")
	}
	// SQL NULL and zero progress/start are distinct and must round-trip.
	want = store.TopicEmbeddingState{Phase: store.TopicPhaseSteady, ModelList: []string{}}
	if _, err := s.TestOnlySeedTopicEmbeddingState(ctx, want); err != nil {
		t.Fatal(err)
	}
	got, err = s.ReadTopicEmbeddingState(ctx)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("nullable seed=%+v, %v; want %+v", got, err, want)
	}
}

func TestTopicEmbeddingState_ReadOnlyMissingDatabaseCreatesNothing(t *testing.T) {
	dir := t.TempDir()
	before, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	state, err := store.ReadTopicEmbeddingStateFromDir(context.Background(), dir)
	want := store.TopicEmbeddingState{Phase: store.TopicPhaseSteady, ModelList: []string{}}
	if err != nil || !reflect.DeepEqual(state, want) {
		t.Fatalf("missing record=%+v, %v", state, err)
	}
	after, err := os.ReadDir(dir)
	if err != nil || len(after) != len(before) {
		t.Fatalf("read-only missing database created files: %v, %v", after, err)
	}
}

// Possible vectors decide placement even if no vector was ever written;
// VectorsRemoved counts only existing rows, and derived point deletes leave
// another owner's vector untouched.
func TestTopicCurrentModel_InlineVectorBoundaryAndPurge(t *testing.T) {
	boundaries := append([]testkit.TopicListedModelBoundary{{Name: "none listed", Models: []string{testkit.UpgradeFakeModelIDAlpha}, InlineValues: testkit.TopicStoreRemoveVectorInlineValues, DeferredValues: testkit.TopicStoreRemoveVectorDeferredValues}}, testkit.TopicListedModelBoundaries()...)
	for _, boundary := range boundaries {
		for _, op := range []string{"remove", "last-value remove", "delete"} {
			for _, over := range []bool{false, true} {
				for _, populated := range []string{"none", "some", "all"} {
					t.Run(fmt.Sprintf("%s/%s/over-%v/%s", boundary.Name, op, over, populated), func(t *testing.T) {
						s, rec, _ := tpOpenTimed(t)
						ctx := context.Background()
						for _, model := range boundary.Models {
							if err := s.RecordTopicModelAtNormalStart(ctx, model); err != nil {
								t.Fatal(err)
							}
						}
						n := len(boundary.Values(over))
						vals := testkit.TopicStoreBulkValues(n + 1)
						if op != "remove" {
							vals = vals[:n]
						}
						seeded := tpSeed(t, s, tpOwnerA, tpKeyOne, tpSeedValues(vals))
						count := 0
						other := tpDistinct(t, s, tpOwnerB, tpKeyOne, 1)
						for i, model := range boundary.Models {
							present := 0
							switch populated {
							case "some":
								present = n / (i + 2)
							case "all":
								present = n
							}
							count += present
							if present > 0 {
								if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerA, model, seeded.ValueNumbers[:present], tpVectorOf)); err != nil {
									t.Fatal(err)
								}
							}
							if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerB, model, other.ValueNumbers, tpVectorOf)); err != nil {
								t.Fatal(err)
							}
						}
						var tx store.TopicTxStats
						if op != "delete" {
							tx = trmRemove(t, s, tpOwnerA, tpKeyOne, vals[:n]).Tx
						} else {
							tx = trmDelete(t, s, tpOwnerA, tpKeyOne).Tx
						}
						wantAwaiting := int64(0)
						if over {
							wantAwaiting = int64(n)
						}
						tpAwaiting(t, s, tpOwnerA, wantAwaiting)
						tpAwaiting(t, s, tpOwnerB, 0)
						wantDeleted, wantVectors := int64(n), int64(count)
						if over {
							wantDeleted, wantVectors = 0, 0
						}
						if trmDeletedRows(tx, store.TopicTableValues) != wantDeleted || trmDeletedRows(tx, store.TopicTableValueIndex) != wantDeleted || tx.VectorsRemoved != wantVectors {
							t.Fatalf("visible placement=%+v, want %d value rows and %d vectors deleted", tx, wantDeleted, wantVectors)
						}
						live, found := trmGet(t, s, tpOwnerA, tpKeyOne)
						if op != "remove" {
							if found || len(live) != 0 {
								t.Fatal("deleted Topic still visible")
							}
						} else if !found || !reflect.DeepEqual(live, vals[n:]) {
							t.Fatal("removed values remain visible")
						}
						if over {
							for _, model := range boundary.Models {
								for _, num := range seeded.ValueNumbers[:n] {
									present := n
									if populated == "none" {
										present = 0
									}
									if populated == "some" {
										present = n / (slices.Index(boundary.Models, model) + 2)
									}
									_, exists := tpVector(t, s.DB(), store.TopicVectorKey(num, model))
									if exists != slices.Contains(seeded.ValueNumbers[:present], num) {
										t.Fatal("deferred commit changed physical vector presence")
									}
								}
							}
							beforeCleanup := len(rec.Records())
							tcuRunKind(t, s, store.TopicCleanupPurge)
							var purged int64
							for _, batch := range rec.Records()[beforeCleanup:] {
								if batch.Committed {
									purged += batch.VectorsRemoved
								}
							}
							tpAwaiting(t, s, tpOwnerA, 0)
							tpAwaiting(t, s, tpOwnerB, 0)
							if purged != int64(count) {
								t.Fatalf("cleanup reported %d removed vectors, want %d existing vectors", purged, count)
							}
						}
						for _, model := range boundary.Models {
							for _, num := range seeded.ValueNumbers[:n] {
								if _, exists := tpVector(t, s.DB(), store.TopicVectorKey(num, model)); exists {
									t.Fatal("removed value vector survived purge")
								}
							}
							if _, exists := tpVector(t, s.DB(), store.TopicVectorKey(other.ValueNumbers[0], model)); !exists {
								t.Fatal("purge deleted another owner's vector")
							}
						}
					})
				}
			}
		}
	}
}

func TestTopicCurrentModel_PurgeBacklogNeedsSeveralVectorBoundedBatches(t *testing.T) {
	boundaries := append([]testkit.TopicListedModelBoundary{{Name: "none listed", Models: []string{testkit.UpgradeFakeModelIDAlpha}, PurgeValues: store.TopicVectorCap}}, testkit.TopicListedModelBoundaries()...)
	for _, boundary := range boundaries {
		t.Run(boundary.Name, func(t *testing.T) {
			s, rec, _ := tpOpenTimed(t)
			ctx := context.Background()
			for _, model := range boundary.Models {
				if err := s.RecordTopicModelAtNormalStart(ctx, model); err != nil {
					t.Fatal(err)
				}
			}
			seeded := tpDistinct(t, s, tpOwnerA, tpKeyOne, boundary.PurgeValues+1)
			for _, model := range boundary.Models {
				if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerA, model, seeded.ValueNumbers, tpVectorOf)); err != nil {
					t.Fatal(err)
				}
			}
			if tx := trmDelete(t, s, tpOwnerA, tpKeyOne).Tx; tx.VectorsRemoved != 0 {
				t.Fatal("deferred delete removed vectors")
			}
			var purged, batches int64
			for purged < int64(len(seeded.ValueNumbers)) {
				_, batch, found := tcuStep(t, s)
				if !found || batch.Kind != store.TopicCleanupPurge || batch.Rows <= 0 || batch.Tx.VectorsRemoved != batch.Rows*int64(len(boundary.Models)) {
					t.Fatalf("purge=%+v found=%v, want progress and every model vector deleted", batch, found)
				}
				purged += batch.Rows
				batches++
				for _, st := range batch.Tx.Statements {
					if st.Table == store.TopicTableVectors && st.Kind == store.TopicStmtDelete && st.Form != store.TopicVectorPointDelete {
						t.Fatalf("nonpoint vector delete: %+v", st)
					}
				}
			}
			if purged != int64(len(seeded.ValueNumbers)) || batches <= 1 {
				t.Fatalf("purged=%d in %d batches, want all %d values over several batches", purged, batches, len(seeded.ValueNumbers))
			}
			tpAwaiting(t, s, tpOwnerA, 0)
			if tpVectorCount(t, s.DB()) != 0 {
				t.Fatal("vector backlog did not drain across batches")
			}
			if err := testkit.CheckTopicTxSpacing(rec.Records()); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// Non-null progress, including zero, must survive reads without being
// confused with NULL. Normal startup preserves a non-steady record and
// discards pass progress only when it switches a steady record's model.
func TestTopicEmbeddingState_NullableFieldsAndPhasePreservation(t *testing.T) {
	for _, phase := range []string{store.TopicPhaseSteady, store.TopicPhaseMessageUpgrade, store.TopicPhaseReembed} {
		t.Run(phase, func(t *testing.T) {
			s, rec := tpOpenRecorded(t)
			ctx := context.Background()
			alpha, beta := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta
			if err := s.RecordTopicModelAtNormalStart(ctx, alpha); err != nil {
				t.Fatal(err)
			}
			number, zero := int64(testkit.TopicStoreStatePhase), int64(0)
			if _, err := s.DB().Exec(`UPDATE topic_embedding_state SET phase=?,phase_number=?,upgrade_start_number=?,stale_vector_model=current_model,deletion_pass_progress=?,stale_pass_progress=? WHERE id=1`, phase, number, number, zero, number); err != nil {
				t.Fatal(err)
			}
			want := store.TopicEmbeddingState{CurrentModel: alpha, Phase: phase, PhaseNumber: number, UpgradeStartNumber: &number, ModelList: []string{}, StaleVectorModel: alpha, DeletionPassProgress: &zero, StalePassProgress: &number}
			got, err := s.ReadTopicEmbeddingState(ctx)
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("complete nullable record=%+v, %v; want %+v", got, err, want)
			}
			count := len(rec.Records())
			if err := s.RecordTopicModelAtNormalStart(ctx, alpha); err != nil {
				t.Fatal(err)
			}
			unchanged, err := s.ReadTopicEmbeddingState(ctx)
			if err != nil || !reflect.DeepEqual(unchanged, want) || len(rec.Records()) != count {
				t.Fatal("identical model changed progress, phase or transactions")
			}
			if err := s.RecordTopicModelAtNormalStart(ctx, beta); err != nil {
				t.Fatal(err)
			}
			if phase == store.TopicPhaseSteady {
				want.CurrentModel, want.ModelList, want.StaleVectorModel = beta, []string{alpha}, ""
				want.DeletionPassProgress, want.StalePassProgress = nil, nil
				count++
			}
			got, err = s.ReadTopicEmbeddingState(ctx)
			if err != nil || !reflect.DeepEqual(got, want) || len(rec.Records()) != count {
				t.Fatalf("normal-start record=%+v, %v; want %+v", got, err, want)
			}
		})
	}
}

// KNN compares the public order and raw vec0 distances with a brute-force
// oracle. It also pins plan selection and read-only behavior.
func tpKNN(t *testing.T, s *store.Store, owner string, key store.TopicSeedKey, vector []float32, depth int64) store.TopicKNNPage {
	t.Helper()
	page, err := s.ReadTopicKNN(context.Background(), store.TopicKNNQuery{TopicLexicalQuery: store.TopicLexicalQuery{Owner: owner, AllTopics: key.Folded == "", FoldedKey: key.Folded, Depth: depth, Take: depth}, Vector: vector})
	if err != nil {
		t.Fatal(err)
	}
	return page
}

func tpAwaiting(t *testing.T, s *store.Store, owner string, want int64) {
	t.Helper()
	v, err := s.ReadTopicAwaitingPurge(context.Background(), owner)
	if err != nil || v.Count != want || v.Recomputed != want {
		t.Fatalf("awaiting purge: %+v, %v, want %d", v, err, want)
	}
	// Independent safety floor: each non-live value still carrying any
	// physical vector must be represented in the counter.
	floor := tpInt(t, s.DB(), `SELECT count(DISTINCT v.value_number) FROM topic_values v JOIN topics tp ON tp.topic_id = v.topic_id JOIN topic_vectors_rowids r ON r.id IN (SELECT vector_key FROM topic_vectors) WHERE v.owner_id = ? AND NOT (`+store.TopicValueLiveSQL+`) AND r.id LIKE CAST(v.value_number AS TEXT) || ':%'`, tpOwnerID(t, s, owner))
	if v.Count < floor {
		t.Fatalf("count %d below non-live vector-bearing rows %d", v.Count, floor)
	}
}

func TestTopicKNN_FormsPartitionsAndPending(t *testing.T) {
	s, rec, _ := tpOpenTimed(t)
	ctx := context.Background()
	model := testkit.UpgradeFakeModelIDAlpha
	if err := s.RecordTopicModelAtNormalStart(ctx, model); err != nil {
		t.Fatal(err)
	}
	seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicStoreRemoveVectorDeferredValues)
	live := tpDistinct(t, s, tpOwnerA, tpKeyTwo, testkit.TopicSemanticShallowDepth)
	other := tpDistinct(t, s, tpOwnerB, tpKeyOne, testkit.TopicSemanticShallowDepth)
	for _, in := range []store.TopicVectorSeed{tpVectorSeed(tpOwnerA, model, seed.ValueNumbers, tpVectorOf), tpVectorSeed(tpOwnerA, model, live.ValueNumbers[:1], tpVectorOf), tpVectorSeed(tpOwnerB, model, other.ValueNumbers, tpVectorOf)} {
		if _, err := s.TestOnlySeedTopicVectors(ctx, in); err != nil {
			t.Fatal(err)
		}
	}
	// One old-model vector and one physically present, unrecorded current
	// vector must not turn either pending value into a candidate.
	if _, err := s.TestOnlySeedUnrecordedTopicVectors(ctx, tpVectorSeed(tpOwnerA, testkit.UpgradeFakeModelIDBeta, live.ValueNumbers[1:2], tpVectorOf)); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name  string
		key   store.TopicSeedKey
		form  store.TopicKNNForm
		count int
	}{
		{"cross topic", store.TopicSeedKey{}, store.TopicKNNPartitionOnly, len(seed.ValueNumbers) + 1},
		{"within topic", tpKeyTwo, store.TopicKNNInSet, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.key.Folded != "" {
				if _, err := s.TestOnlySeedUnrecordedTopicVectors(ctx, tpVectorSeed(tpOwnerA, model, live.ValueNumbers[2:], tpVectorOf)); err != nil {
					t.Fatal(err)
				}
			}
			before := len(rec.Records())
			p := tpKNN(t, s, tpOwnerA, tc.key, tpVectorOf(seed.ValueNumbers[0]), int64(tc.count))
			if p.Form != tc.form || len(p.Hits) != tc.count || p.NotYetSearchable != int64(len(live.ValueNumbers)-1) || len(rec.Records()) != before {
				t.Fatalf("KNN %+v; want form %s, %d hits, pending %d and no writes", p, tc.form, tc.count, len(live.ValueNumbers)-1)
			}
			for _, h := range p.Hits {
				if h.Score > 0 {
					t.Fatal("semantic score is not negated distance")
				}
			}
		})
	}
	// A physical hit outside the recorded candidate set is an invariant
	// error, never silently dropped from an otherwise successful page.
	if _, err := s.ReadTopicKNN(ctx, store.TopicKNNQuery{TopicLexicalQuery: store.TopicLexicalQuery{Owner: tpOwnerA, AllTopics: true, Depth: 1, Take: 1}, Vector: tpVectorOf(live.ValueNumbers[2])}); err == nil {
		t.Fatal("unmapped physical hit was silently dropped")
	}
	// A row recording a vector whose physical key is gone must not blank
	// the IN-set KNN (sqlite-vec requires the same-statement rowids filter).
	if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerA, model, live.ValueNumbers[1:2], tpVectorOf)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := tpDelete(t, s, []string{store.TopicVectorKey(live.ValueNumbers[1], model)}); err != nil {
		t.Fatal(err)
	}
	if ghost := tpKNN(t, s, tpOwnerA, tpKeyTwo, tpVectorOf(0), int64(len(live.ValueNumbers))); len(ghost.Hits) != 1 || ghost.NotYetSearchable != 1 {
		t.Fatalf("absent physical key blanked KNN: %+v", ghost)
	}
	trmDelete(t, s, tpOwnerA, tpKeyOne)
	tpAwaiting(t, s, tpOwnerA, int64(len(seed.ValueNumbers)))
	p := tpKNN(t, s, tpOwnerA, store.TopicSeedKey{}, tpVectorOf(seed.ValueNumbers[0]), int64(len(seed.ValueNumbers)))
	if p.Form != store.TopicKNNInSet || len(p.Hits) != 1 || p.Hits[0].DisplayKey != tpKeyTwo.Written {
		t.Fatalf("non-live nearest vectors leaked: %+v", p)
	}
	// A candidate set containing no recorded vectors never widens its scope.
	empty := tpKNN(t, s, tpOwnerB, tpKeyTwo, tpVectorOf(0), 1)
	if len(empty.Hits) != 0 || empty.Statements != 0 {
		t.Fatalf("empty candidate fallback: %+v", empty)
	}
}

// A returning model may still have vectors for live values whose rows no
// longer record it. Those nearer vectors must never consume the KNN depth.
func TestTopicKNN_NotedModelExcludesUnrecordedVectors(t *testing.T) {
	s, rec := tpOpenRecorded(t)
	ctx := context.Background()
	a, b, c := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta, testkit.UpgradeFakeModelIDGamma
	if err := s.RecordTopicModelAtNormalStart(ctx, a); err != nil {
		t.Fatal(err)
	}
	vals := testkit.TopicStoreBulkValues(len([]string{a, b, c}))
	seed := tpSeed(t, s, tpOwnerA, tpKeyOne, tpSeedValues(vals))
	vectors := func(n int64) []float32 { return tpVectorOf(int64(slices.Index(seed.ValueNumbers, n) + 1)) }
	if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerA, a, seed.ValueNumbers[:2], vectors)); err != nil {
		t.Fatal(err)
	}
	near := func(int64) []float32 { return tpVectorOf(0) }
	if _, err := s.TestOnlySeedUnrecordedTopicVectors(ctx, tpVectorSeed(tpOwnerA, a, seed.ValueNumbers[2:], near)); err != nil {
		t.Fatal(err)
	}
	if err := s.RecordTopicModelAtNormalStart(ctx, b); err != nil {
		t.Fatal(err)
	}
	if old := tpKNN(t, s, tpOwnerA, store.TopicSeedKey{}, near(0), int64(len(vals))); len(old.Hits) != 0 {
		t.Fatal("listed old-model vectors ranked")
	}
	if err := s.RecordTopicModelAtNormalStart(ctx, a); err != nil {
		t.Fatal(err)
	}
	tpAwaiting(t, s, tpOwnerA, 0)
	before := len(rec.Records())
	for _, key := range []store.TopicSeedKey{{}, tpKeyOne} {
		p := tpKNN(t, s, tpOwnerA, key, near(0), int64(len(vals)))
		if p.Form != store.TopicKNNInSet || len(p.Hits) != 2 || p.NotYetSearchable != 1 {
			t.Fatalf("noted KNN=%+v", p)
		}
		for i, h := range p.Hits {
			wantScore := -float64(i+1) * math.Sqrt(store.EmbeddingDim)
			if h.DisplayKey != tpKeyOne.Written || !bytes.Equal(h.Bytes, vals[i]) || h.Position != int64(i) || h.Score != wantScore {
				t.Fatalf("hit %d=%+v want value position %d score %v", i, h, i, wantScore)
			}
		}
	}
	if len(rec.Records()) != before {
		t.Fatal("noted reads wrote state")
	}
	if err := s.RecordTopicModelAtNormalStart(ctx, c); err != nil {
		t.Fatal(err)
	}
	if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerA, c, seed.ValueNumbers[:1], vectors)); err != nil {
		t.Fatal(err)
	}
	p := tpKNN(t, s, tpOwnerA, store.TopicSeedKey{}, near(0), 1)
	if p.Form != store.TopicKNNPartitionOnly || len(p.Hits) != 1 || !bytes.Equal(p.Hits[0].Bytes, vals[0]) || p.Hits[0].Score != -math.Sqrt(store.EmbeddingDim) {
		t.Fatalf("cleared-note KNN=%+v", p)
	}
}

func TestTopicKNN_DeepExactTopKAndBoundaryTies(t *testing.T) {
	for _, tied := range []bool{false, true} {
		t.Run(fmt.Sprintf("tied=%v", tied), func(t *testing.T) {
			s, rec, _ := tpOpenTimed(t)
			ctx, model := context.Background(), testkit.UpgradeFakeModelIDAlpha
			if err := s.RecordTopicModelAtNormalStart(ctx, model); err != nil {
				t.Fatal(err)
			}
			// The lexically earlier key is deliberately inserted last. Its
			// tied value must survive even a shallow cut of a >4096 run.
			keys := []store.TopicSeedKey{tpKeyTwo, tpKeyOne}
			slices.SortFunc(keys, func(a, b store.TopicSeedKey) int { return strings.Compare(b.Folded, a.Folded) })
			seed := tpDistinct(t, s, tpOwnerA, keys[0], testkit.TopicSemanticDeepCount-1)
			last := tpDistinct(t, s, tpOwnerA, keys[1], 1)
			numbers := append(slices.Clone(seed.ValueNumbers), last.ValueNumbers...)
			vector := func(n int64) []float32 {
				if tied {
					return tpVectorOf(0)
				}
				return tpVectorOf(n)
			}
			if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerA, model, numbers, vector)); err != nil {
				t.Fatal(err)
			}
			if tied {
				late := tpDistinct(t, s, tpOwnerB, keys[1], 1)
				early := tpDistinct(t, s, tpOwnerB, keys[0], testkit.TopicSemanticDeepCount-1)
				if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerB, model, append(late.ValueNumbers, early.ValueNumbers...), vector)); err != nil {
					t.Fatal(err)
				}
			}
			query := tpVectorOf(0)
			type expected struct {
				key   string
				pos   int64
				score float64
			}
			want := make([]expected, len(numbers))
			for i, n := range numbers {
				var distance float64
				v := vector(n)
				for j, x := range v {
					d := float64(x - query[j])
					distance += d * d
				}
				// vec0's float32 distance calculation returns float32-rounded
				// L2. Ordering is checked against the independent exact sum.
				want[i] = expected{keys[0].Folded, int64(i), -math.Sqrt(distance)}
				if i == len(numbers)-1 {
					want[i].key, want[i].pos = keys[1].Folded, 0
				}
			}
			slices.SortFunc(want, func(a, b expected) int {
				if a.score > b.score {
					return -1
				}
				if a.score < b.score {
					return 1
				}
				if n := strings.Compare(a.key, b.key); n != 0 {
					return n
				}
				return int(a.pos - b.pos)
			})
			for _, depth := range []int64{testkit.TopicSemanticShallowDepth, testkit.TopicSemanticVecStatementLimit, int64(len(numbers))} {
				before := len(rec.Records())
				p := tpKNN(t, s, tpOwnerA, store.TopicSeedKey{}, query, depth)
				form := store.TopicKNNPartitionOnly
				if tied || depth >= testkit.TopicSemanticVecStatementLimit {
					form = store.TopicKNNInSet
				}
				if len(p.Hits) != int(depth) || p.Form != form || len(rec.Records()) != before {
					t.Fatalf("depth %d: hits=%d form=%s statements=%d", depth, len(p.Hits), p.Form, p.Statements)
				}
				if depth >= testkit.TopicSemanticVecStatementLimit && p.Statements != 2 {
					t.Fatalf("deep KNN used %d statements, want two", p.Statements)
				}
				for i, h := range p.Hits {
					if h.FoldedKey != want[i].key || h.Position != want[i].pos || math.Abs(h.Score-want[i].score) > max(1, math.Abs(want[i].score))*1e-5 {
						t.Fatalf("row %d: %+v, want %+v", i, h, want[i])
					}
				}
				if tied && depth == testkit.TopicSemanticShallowDepth {
					other := tpKNN(t, s, tpOwnerB, store.TopicSeedKey{}, query, depth)
					if len(other.Hits) != len(p.Hits) {
						t.Fatal("different numbering changed tied depth")
					}
					for i, h := range other.Hits {
						a := p.Hits[i]
						if h.FoldedKey != a.FoldedKey || h.Position != a.Position || h.Score != a.Score || !bytes.Equal(h.Bytes, a.Bytes) {
							t.Fatal("different numbering changed tied top-k")
						}
					}
				}
				if again := tpKNN(t, s, tpOwnerA, store.TopicSeedKey{}, query, depth); !reflect.DeepEqual(p, again) {
					t.Fatal("unchanged KNN is not deterministic")
				}
			}
		})
	}
}

func TestTopicKNN_StatusSharesCurrentModelPredicate(t *testing.T) {
	s, _, _ := tpOpenTimed(t)
	ctx := context.Background()
	if err := s.RecordTopicModelAtNormalStart(ctx, testkit.UpgradeFakeModelIDAlpha); err != nil {
		t.Fatal(err)
	}
	seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicSemanticShallowDepth)
	if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerA, testkit.UpgradeFakeModelIDAlpha, seed.ValueNumbers[:1], tpVectorOf)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.TestOnlySeedUnrecordedTopicVectors(ctx, tpVectorSeed(tpOwnerA, testkit.UpgradeFakeModelIDAlpha, seed.ValueNumbers[1:2], tpVectorOf)); err != nil {
		t.Fatal(err)
	}
	check := func(want int64) {
		t.Helper()
		owner, err := s.ReadTopicOwnerStatus(ctx, tpOwnerA)
		if err != nil {
			t.Fatal(err)
		}
		admin, err := s.ReadTopicAdminStatus(ctx)
		if err != nil {
			t.Fatal(err)
		}
		p := tpKNN(t, s, tpOwnerA, tpKeyOne, tpVectorOf(0), int64(len(seed.ValueNumbers)))
		if owner.NotYetSearchable != want || admin.Pending != want || p.NotYetSearchable != want {
			t.Fatalf("owner=%+v admin=%+v search=%d want=%d", owner, admin, p.NotYetSearchable, want)
		}
	}
	check(int64(len(seed.ValueNumbers) - 1))
	if err := s.RecordTopicModelAtNormalStart(ctx, testkit.UpgradeFakeModelIDBeta); err != nil {
		t.Fatal(err)
	}
	check(int64(len(seed.ValueNumbers)))
}

// tpWatchAwaiting checks every completed transaction, including each internal
// staging/publish/cleanup batch. The independent reader never repairs state.
func tpWatchAwaiting(t *testing.T, s *store.Store) {
	t.Helper()
	s.SetTopicTxObserver(func(tx store.TopicTxStats) {
		testkit.CheckTopicTxUntagged(t, []store.TopicTxStats{tx})
		for _, owner := range []string{tpOwnerA, tpOwnerB} {
			v, err := s.ReadTopicAwaitingPurge(context.Background(), owner)
			if err != nil || v.Count != v.Recomputed {
				t.Errorf("after %s committed=%v: count %+v, err %v", tx.Kind, tx.Committed, v, err)
			}
			if rec, found, err := s.LookupTopicOwner(context.Background(), owner); err == nil && found {
				_ = rec
				tpAwaiting(t, s, owner, v.Count)
			}
		}
	})
}

func TestTopicAwaitingPurge_AllWriteKindsAndCleanup(t *testing.T) {
	for _, op := range []string{"single add", "remove", "last-value remove", "delete vector limit", "delete row budget", "delete read bound", "staged remove", "staged add publish", "staged add abandon", "staged remove abandon", "sweep"} {
		t.Run(op, func(t *testing.T) {
			s, _, clock := tpOpenTimed(t)
			tpWatchAwaiting(t, s)
			ctx := context.Background()
			hasModel := op != "delete row budget" && op != "delete read bound"
			if hasModel {
				if err := s.RecordTopicModelAtNormalStart(ctx, testkit.UpgradeFakeModelIDAlpha); err != nil {
					t.Fatal(err)
				}
			}
			tpDistinct(t, s, tpOwnerB, tpKeyOne, 1)
			n := testkit.TopicStoreRemoveVectorDeferredValues
			if op == "delete row budget" {
				n = testkit.TopicStoreDeleteDeferredValues
			}
			if op == "delete read bound" {
				n = store.TopicValueReadBound + 1
			}
			values := testkit.TopicStoreBulkValues(n + 1)
			if op == "last-value remove" {
				values = values[:n]
			}
			seed := tpSeed(t, s, tpOwnerA, tpKeyOne, tpSeedValues(values))
			// Some, never all, vectors still require the entire once-live
			// deferred set to be counted.
			if hasModel {
				if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerA, testkit.UpgradeFakeModelIDAlpha, seed.ValueNumbers[:1], tpVectorOf)); err != nil {
					t.Fatal(err)
				}
			}
			want := int64(0)
			switch op {
			case "single add":
				if _, err := s.AddTopicValues(ctx, tpAddReq(tpOwnerA, tpKeys3, values[:1]), nil); err != nil {
					t.Fatal(err)
				}
			case "remove", "last-value remove":
				trmRemove(t, s, tpOwnerA, tpKeyOne, values[:n])
				want = int64(n)
			case "delete vector limit", "delete row budget", "delete read bound":
				trmDelete(t, s, tpOwnerA, tpKeyOne)
				want = int64(len(values))
			case "staged remove", "staged remove abandon":
				r, _ := tsrReady(t, s, tpKeyOne, values[:n])
				tpAwaiting(t, s, tpOwnerA, 0)
				if op == "staged remove" {
					if _, err := r.Publish(ctx); err != nil {
						t.Fatal(err)
					}
					want = int64(n)
				} else {
					if err := r.Release(ctx); err != nil {
						t.Fatal(err)
					}
				}
			case "staged add publish", "staged add abandon", "sweep":
				a := tsBegin(t, s, tpKeys3, values)
				tsReady(t, a)
				tpAwaiting(t, s, tpOwnerA, 0)
				if op == "staged add publish" {
					if _, err := a.Publish(ctx); err != nil {
						t.Fatal(err)
					}
				} else if op == "sweep" {
					clock.Advance(3 * s.TopicLeasePeriod())
					if _, err := s.SweepExpiredTopicLeases(ctx); err != nil {
						t.Fatal(err)
					}
				} else {
					if err := a.Release(ctx); err != nil {
						t.Fatal(err)
					}
				}
			}
			tpAwaiting(t, s, tpOwnerA, want)
			tpAwaiting(t, s, tpOwnerB, 0)
			// Include never-live abandoned rows in the same owner's purge.
			if want > 0 {
				a := tsBegin(t, s, tpKeys3, values[:1])
				tsReady(t, a)
				if err := a.Release(ctx); err != nil {
					t.Fatal(err)
				}
				tpAwaiting(t, s, tpOwnerA, want)
			}
			cleanupCtx, cancel := context.WithTimeout(t.Context(), testkit.TopicPauseWaitDeadline)
			defer cancel()
			for {
				work, found, err := s.FindTopicCleanup(cleanupCtx)
				if err != nil {
					t.Fatalf("find clean-up: %v", err)
				}
				if !found {
					break
				}
				if _, err := s.RunTopicCleanupBatch(cleanupCtx, work); err != nil {
					t.Fatalf("clean-up %s: %v", work.Kind, err)
				}
			}
			tpAwaiting(t, s, tpOwnerA, 0)
			tpAwaiting(t, s, tpOwnerB, 0)
		})
	}
}

func TestTopicAwaitingPurge_InlineDeletesEarlierAwaitingAndUnderflowRollsBack(t *testing.T) {
	s, _, _ := tpOpenTimed(t)
	tpWatchAwaiting(t, s)
	ctx := context.Background()
	if err := s.RecordTopicModelAtNormalStart(ctx, testkit.UpgradeFakeModelIDAlpha); err != nil {
		t.Fatal(err)
	}
	values := testkit.TopicStoreBulkValues(store.TopicVectorCap + 2)
	tpSeed(t, s, tpOwnerA, tpKeyOne, tpSeedValues(values))
	trmRemove(t, s, tpOwnerA, tpKeyOne, values[:len(values)-1])
	tpAwaiting(t, s, tpOwnerA, int64(len(values)-1))
	var purged int64
	for int64(len(values))-purged > int64(testkit.TopicStoreDeleteVectorInlineValues) {
		_, batch, found := tcuStep(t, s)
		if !found || batch.Kind != store.TopicCleanupPurge || batch.Rows <= 0 {
			t.Fatal("purge did not reach inline remainder")
		}
		purged += batch.Rows
		tpAwaiting(t, s, tpOwnerA, int64(len(values)-1)-purged)
	}
	remaining := int64(len(values)) - purged
	if remaining <= 1 {
		t.Fatal("premise: no earlier awaiting rows remain for inline deletion")
	}
	tx := trmDelete(t, s, tpOwnerA, tpKeyOne).Tx
	if trmDeletedRows(tx, store.TopicTableValues) != remaining {
		t.Fatal("premise: earlier awaiting rows were not deleted inline")
	}
	tpAwaiting(t, s, tpOwnerA, 0)
	// Deliberately inconsistent manual fixture: production must fail and
	// roll back, rather than silently clamp a negative lowering to zero.
	tpSeed(t, s, tpOwnerA, tpKeyTwo, tpSeedValues(values[:1]))
	if _, err := s.DB().ExecContext(ctx, `UPDATE topic_values SET removed = 1 WHERE topic_id = ?`, tpTopicID(t, s, tpOwnerA, tpKeyTwo)); err != nil {
		t.Fatal(err)
	}
	s.SetTopicTxObserver(func(tx store.TopicTxStats) { testkit.CheckTopicTxUntagged(t, []store.TopicTxStats{tx}) })
	work, found, err := s.FindTopicCleanup(ctx)
	if err != nil || !found {
		t.Fatal("missing purge fixture", err)
	}
	before := trmSnap(t, s, tpOwnerA)
	failed, err := s.RunTopicCleanupBatch(ctx, work)
	if err == nil || failed.Tx.Committed {
		t.Fatal("underflow did not fail the transaction")
	}
	if after := trmSnap(t, s, tpOwnerA); after != before {
		t.Fatal("underflow changed persisted rows")
	}
}

// tpAuthorizer changes only the store's sole pooled SQLite connection, so
// production SQL runs under the same authorizer installed by the test.
func tpAuthorizer(t *testing.T, s *store.Store, fn func(sqlite3.AuthorizerActionCode, string, string, string, string) sqlite3.AuthorizerReturnCode) *sqlite3.Conn {
	t.Helper()
	s.DB().SetMaxOpenConns(1)
	conn, err := s.DB().Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var raw *sqlite3.Conn
	err = conn.Raw(func(dc any) error {
		raw = dc.(sqlite3driver.Conn).Raw()
		return raw.SetAuthorizer(fn)
	})
	if closeErr := conn.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestTopicAwaitingPurge_RaiseNeverReadsVectors(t *testing.T) {
	s, _, _ := tpOpenTimed(t)
	ctx := context.Background()
	if err := s.RecordTopicModelAtNormalStart(ctx, testkit.UpgradeFakeModelIDAlpha); err != nil {
		t.Fatal(err)
	}
	values := testkit.TopicStoreBulkValues(testkit.TopicStoreRemoveVectorDeferredValues + 1)
	seed := tpSeed(t, s, tpOwnerA, tpKeyOne, tpSeedValues(values))
	if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerA, testkit.UpgradeFakeModelIDAlpha, seed.ValueNumbers[:1], tpVectorOf)); err != nil {
		t.Fatal(err)
	}
	reads := 0
	tpAuthorizer(t, s, func(action sqlite3.AuthorizerActionCode, table, _, _, _ string) sqlite3.AuthorizerReturnCode {
		if action == sqlite3.AUTH_READ && strings.HasPrefix(table, "topic_vectors") {
			reads++
			return sqlite3.AUTH_DENY
		}
		return sqlite3.AUTH_OK
	})
	res, err := s.RemoveTopicValues(ctx, store.TopicRemoveRequest{Owner: tpOwnerA, FoldedKey: tpKeyOne.Folded, Values: values[:len(values)-1]})
	tpAuthorizer(t, s, nil)
	if err != nil || !res.Tx.Committed || reads != 0 {
		t.Fatalf("raise read vector records: result %+v, err %v, reads %d", res, err, reads)
	}
	tpAwaiting(t, s, tpOwnerA, int64(len(values)-1))
}

func TestTopicKNN_ModelCandidatesLegsAndCountsShareSnapshot(t *testing.T) {
	dir := t.TempDir()
	s, _ := tpOpenIn(t, dir)
	writer, _ := tpOpenIn(t, dir)
	ctx := context.Background()
	alpha, beta := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta
	if err := s.RecordTopicModelAtNormalStart(ctx, alpha); err != nil {
		t.Fatal(err)
	}
	seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicSemanticShallowDepth)
	if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerA, alpha, seed.ValueNumbers[:1], tpVectorOf)); err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	var switchErr error
	tpAuthorizer(t, s, func(action sqlite3.AuthorizerActionCode, table, _, _, _ string) sqlite3.AuthorizerReturnCode {
		if action == sqlite3.AUTH_READ && table == "topic_values" {
			once.Do(func() { switchErr = writer.RecordTopicModelAtNormalStart(ctx, beta) })
		}
		return sqlite3.AUTH_OK
	})
	q := store.TopicKNNQuery{TopicLexicalQuery: store.TopicLexicalQuery{Owner: tpOwnerA, FoldedKey: tpKeyOne.Folded, Text: testkit.TopicStoreValueWord(), Depth: int64(len(seed.ValueNumbers)), Take: int64(len(seed.ValueNumbers))}, Vector: tpVectorOf(seed.ValueNumbers[0]), Hybrid: true}
	first, err := s.ReadTopicKNN(ctx, q)
	tpAuthorizer(t, s, nil)
	if err != nil || switchErr != nil {
		t.Fatalf("snapshot read %v, concurrent model switch %v", err, switchErr)
	}
	if first.Model != alpha || len(first.Hits) != 1 || first.NotYetSearchable != int64(len(seed.ValueNumbers)-1) || len(first.LexicalHits) != len(seed.ValueNumbers) {
		t.Fatalf("mixed snapshot %+v", first)
	}
	second, err := s.ReadTopicKNN(ctx, q)
	if err != nil || second.Model != beta || len(second.Hits) != 0 || second.NotYetSearchable != int64(len(seed.ValueNumbers)) {
		t.Fatalf("next snapshot did not see committed model %+v %v", second, err)
	}
}

func TestTopicKNN_EmptyScopesNoModelAndAwaitingReembedding(t *testing.T) {
	s, rec, _ := tpOpenTimed(t)
	ctx := context.Background()
	seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, 1)
	for _, model := range []string{"", testkit.UpgradeFakeModelIDAlpha} {
		if model != "" {
			if err := s.RecordTopicModelAtNormalStart(ctx, model); err != nil {
				t.Fatal(err)
			}
		}
		for _, tc := range []struct {
			owner   string
			key     store.TopicSeedKey
			pending int64
			form    store.TopicKNNForm
		}{{tpOwnerA, tpKeyOne, int64(len(seed.ValueNumbers)), store.TopicKNNInSet}, {tpOwnerA, tpKeyTwo, 0, ""}, {tpOwnerB, store.TopicSeedKey{}, 0, ""}} {
			before := len(rec.Records())
			p := tpKNN(t, s, tc.owner, tc.key, tpVectorOf(0), 1)
			if p.Form != tc.form || p.Model != model || p.NotYetSearchable != tc.pending || len(p.Hits) != 0 || p.Statements != 0 || len(rec.Records()) != before {
				t.Fatalf("empty/model read %+v", p)
			}
		}
	}
	if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerA, testkit.UpgradeFakeModelIDAlpha, seed.ValueNumbers, tpVectorOf)); err != nil {
		t.Fatal(err)
	}
	tpDistinct(t, s, tpOwnerA, tpKeys3, 1)
	if empty := tpKNN(t, s, tpOwnerA, tpKeys3, tpVectorOf(seed.ValueNumbers[0]), 1); empty.Form != store.TopicKNNInSet || len(empty.Hits) != 0 || empty.Statements != 0 {
		t.Fatal("empty IN-set widened to another Topic")
	}
	before := tpKNN(t, s, tpOwnerA, tpKeyOne, tpVectorOf(0), 1)
	if _, err := s.AddTopicAliases(ctx, store.TopicAliasAddRequest{Owner: tpOwnerA, FoldedKey: tpKeyOne.Folded, Aliases: []store.TopicAddKey{{Written: tpKeyTwo.Written, Folded: tpKeyTwo.Folded}}}, nil); err != nil {
		t.Fatal(err)
	}
	after := tpKNN(t, s, tpOwnerA, tpKeyOne, tpVectorOf(0), 1)
	status, err := s.ReadTopicOwnerStatus(ctx, tpOwnerA)
	if err != nil {
		t.Fatal(err)
	}
	if before.Form != store.TopicKNNInSet || after.Form != store.TopicKNNInSet || !reflect.DeepEqual(before.Hits, after.Hits) || after.NotYetSearchable != 0 || status.AwaitingReembed != int64(len(seed.ValueNumbers)) {
		t.Fatalf("awaiting vector lost rank: %+v status %+v", after, status)
	}
	teRefuse(t, s, testkit.UpgradeFakeModelIDAlpha, seed.ValueNumbers[0])
	failed := tpKNN(t, s, tpOwnerA, tpKeyOne, tpVectorOf(0), 1)
	if failed.Form != store.TopicKNNInSet || !reflect.DeepEqual(failed.Hits, before.Hits) || failed.NotYetSearchable != 0 {
		t.Fatal("failed current-vector value stopped ranking")
	}
}

func TestTopicAwaitingPurge_MergePublishAbandonAndCompletion(t *testing.T) {
	for _, staged := range []bool{false, true} {
		for _, abandon := range []bool{false, true} {
			if abandon && !staged {
				continue
			}
			t.Run(fmt.Sprintf("staged=%v/abandon=%v", staged, abandon), func(t *testing.T) {
				s, _, _ := tpOpenTimed(t)
				tpWatchAwaiting(t, s)
				ctx := context.Background()
				if err := s.RecordTopicModelAtNormalStart(ctx, testkit.UpgradeFakeModelIDAlpha); err != nil {
					t.Fatal(err)
				}
				into, from, _ := testkit.TopicMergeCollapseSet(1, testkit.TopicStoreRemoveVectorDeferredValues)
				testkit.SeedTopicMergeValues(t, s, tpOwnerA, into, from)
				tpDistinct(t, s, tpOwnerB, tpKeyOne, 1)
				if staged {
					m := tsmReady(t, s, tmReq())
					tpAwaiting(t, s, tpOwnerA, 0)
					if abandon {
						if err := m.Release(ctx); err != nil {
							t.Fatal(err)
						}
					} else {
						if _, err := m.Publish(ctx); err != nil {
							t.Fatal(err)
						}
					}
				} else {
					if _, err := s.MergeTopics(ctx, tmReq(), nil); err != nil {
						t.Fatal(err)
					}
				}
				want := int64(testkit.TopicStoreRemoveVectorDeferredValues)
				if abandon {
					want = 0
				}
				tpAwaiting(t, s, tpOwnerA, want)
				tpAwaiting(t, s, tpOwnerB, 0)
				cleanupCtx, cancel := context.WithTimeout(t.Context(), testkit.TopicPauseWaitDeadline)
				defer cancel()
				for {
					work, found, err := s.FindTopicCleanup(cleanupCtx)
					if err != nil {
						t.Fatalf("find clean-up: %v", err)
					}
					if !found {
						break
					}
					if _, err := s.RunTopicCleanupBatch(cleanupCtx, work); err != nil {
						t.Fatalf("clean-up %s: %v", work.Kind, err)
					}
				}
				tpAwaiting(t, s, tpOwnerA, 0)
				tpAwaiting(t, s, tpOwnerB, 0)
			})
		}
	}
}

// TopicEmbedWork covers store selection and conditional outcomes.
// Batch input/text limits belong to the worker; this API's own safety limits
// and snapshot/owner-read exception are tested here.
func teModel(t *testing.T, s *store.Store, model string) {
	t.Helper()
	if err := s.RecordTopicModelAtNormalStart(context.Background(), model); err != nil {
		t.Fatal(err)
	}
}
func teWork(t *testing.T, s *store.Store, limit int) store.TopicEmbedWork {
	t.Helper()
	w, err := s.SelectTopicEmbedWork(context.Background(), limit)
	if err != nil {
		t.Fatal(err)
	}
	return w
}
func teOutcome(c store.TopicEmbedCandidate, model string, kind store.TopicEmbedOutcomeKind) store.TopicEmbedOutcome {
	return store.TopicEmbedOutcome{Owner: c.Owner, ValueNumber: c.ValueNumber, KeyVersion: c.KeyVersion, Model: model, Kind: kind, Vector: tpVectorOf(c.ValueNumber)}
}
func teWrite(t *testing.T, s *store.Store, out ...store.TopicEmbedOutcome) store.TopicEmbedWriteResult {
	t.Helper()
	r, err := s.WriteTopicEmbedOutcomes(context.Background(), out)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// teRefuse records fake-refused inputs within one Topic through the worker's classifier and
// production outcome writer. It does not run selection: these store tests
// deliberately exercise outcomes for saved candidates and backlog members.
func teRefuse(t *testing.T, s *store.Store, model string, numbers ...int64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), testkit.TopicPauseWaitDeadline)
	defer cancel()
	concepts, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatal(err)
	}
	var embedder *testkit.UpgradeFakeEmbedder
	for batch := range slices.Chunk(numbers, worker.TopicEmbedMaxInputs) {
		var outcomes []store.TopicEmbedOutcome
		for _, number := range batch {
			var c store.TopicEmbedCandidate
			if err := s.DB().QueryRowContext(ctx, `SELECT o.owner,v.value_number,v.topic_id,tp.key_version,v.bytes
				FROM topic_values v JOIN topic_owners o USING(owner_id)
				JOIN topics tp ON tp.topic_id=v.topic_id WHERE v.value_number=?`, number).
				Scan(&c.Owner, &c.ValueNumber, &c.TopicID, &c.KeyVersion, &c.Bytes); err != nil {
				t.Fatal(err)
			}
			c.Keys = tpStrings(t, s.DB(), `SELECT written FROM topic_keys WHERE topic_id=? ORDER BY place`, c.TopicID)
			if embedder == nil {
				embedder, err = testkit.NewUpgradeFakeEmbedder(model, concepts, testkit.UpgradeFakeInputFailure(c.Keys[0], false))
				if err != nil {
					t.Fatal(err)
				}
			}
			vectors, err := embedder.Embed(core.WithNoTruncation(ctx), []string{core.TopicEmbeddingText(c.Keys, string(c.Bytes))})
			if class := worker.ClassifyTopicEmbed(ctx, 1, vectors, err); class != worker.TopicEmbedRefused {
				t.Fatalf("fake refusal classified %s: %v", class, err)
			}
			outcomes = append(outcomes, teOutcome(c, model, store.TopicEmbedRefused))
		}
		got, err := s.WriteTopicEmbedOutcomes(ctx, outcomes)
		if err != nil || got.Applied != len(batch) || got.Discarded != 0 {
			t.Fatalf("refused outcomes: %+v, %v; want %d applied", got, err, len(batch))
		}
	}
}

func teExec(t *testing.T, s *store.Store, q string, args ...any) {
	t.Helper()
	if _, err := s.DB().Exec(q, args...); err != nil {
		t.Fatal(err)
	}
}
func teNumbers(w store.TopicEmbedWork) []int64 {
	out := []int64{}
	for _, c := range w.Candidates {
		out = append(out, c.ValueNumber)
	}
	return out
}

type teRow struct {
	Model                       sql.NullString
	Version, First, Latest, Due sql.NullInt64
	Failed                      bool
	Charges, Retries            int64
}

func teRead(t *testing.T, s *store.Store, n int64) teRow {
	t.Helper()
	var r teRow
	if err := s.DB().QueryRow(`SELECT vector_model,vector_key_version,first_outcome_phase,latest_attempt_phase,retry_due_ms,failed,charged_failures,failed_retries FROM topic_values WHERE value_number=?`, n).Scan(&r.Model, &r.Version, &r.First, &r.Latest, &r.Due, &r.Failed, &r.Charges, &r.Retries); err != nil {
		t.Fatal(err)
	}
	return r
}
func TestTopicEmbedWork_TiersOwnersContentAndBoundaries(t *testing.T) {
	s, rec, clock := tpOpenTimed(t)
	ctx := context.Background()
	model := testkit.UpgradeFakeModelIDAlpha
	teModel(t, s, model)
	vals := testkit.TopicStoreBulkValues(testkit.TopicEmbedSmallPopulation)
	a := tpSeed(t, s, tpOwnerA, tpKeyOne, tpSeedValues(vals[:len(vals)/2]))
	b := tpSeed(t, s, tpOwnerB, tpKeyTwo, tpSeedValues(vals[len(vals)/2:]))
	all := teWork(t, s, store.TopicValueReadBound)
	if !slices.Equal(teNumbers(all), append(slices.Clone(a.ValueNumbers), b.ValueNumbers...)) {
		t.Fatal("pending not globally oldest first")
	}
	for _, c := range all.Candidates {
		wantKey := tpKeyOne.Written
		if c.Owner == tpOwnerB {
			wantKey = tpKeyTwo.Written
		}
		if !slices.Equal(c.Keys, []string{wantKey}) || c.KeyVersion < 1 || !bytes.Equal(c.Bytes, vals[c.ValueNumber-a.ValueNumbers[0]]) {
			t.Fatalf("candidate metadata %+v", c)
		}
	}
	// Two due failures tie; another has an earlier due but still follows pending.
	for _, i := range []int{0, 1, 4} {
		teWrite(t, s, teOutcome(all.Candidates[i], model, store.TopicEmbedRefused))
	}
	due := clock.Now().Add(time.Minute).UnixMilli()
	teExec(t, s, `UPDATE topic_values SET retry_due_ms=? WHERE value_number IN (?,?)`, due, a.ValueNumbers[0], b.ValueNumbers[0])
	teExec(t, s, `UPDATE topic_values SET retry_due_ms=? WHERE value_number=?`, due-1, a.ValueNumbers[1])
	clock.Set(time.UnixMilli(due - 1))
	want := []int64{a.ValueNumbers[2], a.ValueNumbers[3], b.ValueNumbers[1], b.ValueNumbers[2], b.ValueNumbers[3], a.ValueNumbers[1]}
	if got := teNumbers(teWork(t, s, store.TopicValueReadBound)); !slices.Equal(got, want) {
		t.Fatalf("before due %v want %v", got, want)
	}
	clock.Set(time.UnixMilli(due))
	want = append(want, a.ValueNumbers[0], b.ValueNumbers[0])
	for _, limit := range []int{testkit.TopicEmbedSingle, testkit.TopicEmbedSmallPopulation / 2, testkit.TopicEmbedSmallPopulation} {
		if got := teNumbers(teWork(t, s, limit)); !slices.Equal(got, want[:limit]) {
			t.Fatalf("limit %d: %v want %v", limit, got, want[:limit])
		}
	}
	for _, limit := range []int{0, -1, store.TopicValueReadBound + 1} {
		if _, err := s.SelectTopicEmbedWork(ctx, limit); err == nil {
			t.Fatal("invalid limit accepted")
		}
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := s.SelectTopicEmbedWork(cancelled, testkit.TopicEmbedSingle); err == nil {
		t.Fatal("cancel ignored")
	}
	if err := testkit.CheckTopicTxSpacing(rec.Records()); err != nil {
		t.Fatal(err)
	}
}

func TestTopicEmbedWork_EligibilityAcrossPhases(t *testing.T) {
	for _, phase := range []string{store.TopicPhaseSteady, store.TopicPhaseMessageUpgrade, store.TopicPhaseReembed} {
		t.Run(phase, func(t *testing.T) {
			s, _, clock := tpOpenTimed(t)
			ctx := context.Background()
			a, b := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta
			teModel(t, s, a)
			seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicEmbedSmallPopulation)
			old := teWork(t, s, store.TopicValueReadBound)
			// Earlier successful and failed outcomes become backlog on upgrade.
			teWrite(t, s, teOutcome(old.Candidates[0], a, store.TopicEmbedSuccess), teOutcome(old.Candidates[1], a, store.TopicEmbedRefused))
			if err := s.RecordTopicModelAtUpgradeStart(ctx, b); err != nil {
				t.Fatal(err)
			}
			// A current-vector failure remains retryable; a current-vector key-change
			// row is awaiting, never pending. Charges below three preserve that state.
			current := teWork(t, s, store.TopicValueReadBound)
			byNum := map[int64]store.TopicEmbedCandidate{}
			for _, c := range current.Candidates {
				byNum[c.ValueNumber] = c
			}
			teWrite(t, s, teOutcome(byNum[seed.ValueNumbers[2]], b, store.TopicEmbedSuccess), teOutcome(byNum[seed.ValueNumbers[3]], b, store.TopicEmbedRefused))
			vector := tpVectorSeed(tpOwnerA, b, []int64{seed.ValueNumbers[4]}, tpVectorOf)
			if _, err := s.TestOnlySeedTopicVectors(ctx, vector); err != nil {
				t.Fatal(err)
			}
			teWrite(t, s, teOutcome(byNum[seed.ValueNumbers[4]], b, store.TopicEmbedRefused))
			number := tpInt(t, s.DB(), `SELECT topic_number FROM topics WHERE topic_id=?`, tpTopicID(t, s, tpOwnerA, tpKeyOne))
			if _, _, err := s.TestOnlySeedTopicKeyVersion(ctx, tpOwnerA, number); err != nil {
				t.Fatal(err)
			}
			if phase == store.TopicPhaseReembed {
				if _, err := s.StartTopicReembedPhase(ctx, b); err != nil {
					t.Fatal(err)
				}
			}
			if phase == store.TopicPhaseSteady {
				if err := s.AbandonTopicModelUpgrade(ctx, a); err != nil {
					t.Fatal(err)
				}
				teModel(t, s, b)
			}
			clock.Advance(time.Minute)
			want := []int64{seed.ValueNumbers[5], seed.ValueNumbers[6], seed.ValueNumbers[7]}
			if phase == store.TopicPhaseSteady {
				want = append([]int64{seed.ValueNumbers[0]}, want...)
			}
			if phase != store.TopicPhaseMessageUpgrade {
				want = append(want, seed.ValueNumbers[2])
			}
			// Retry due order follows writes' durable due times.
			if phase == store.TopicPhaseSteady {
				want = append(want, seed.ValueNumbers[1])
			}
			want = append(want, seed.ValueNumbers[3], seed.ValueNumbers[4])
			if got := teNumbers(teWork(t, s, store.TopicValueReadBound)); !slices.Equal(got, want) {
				t.Fatalf("%s got %v want %v", phase, got, want)
			}
			// No-model state is an otherwise unreachable starting record; do not edit SQL.
			if _, err := s.TestOnlySeedTopicEmbeddingState(ctx, store.TopicEmbeddingState{Phase: store.TopicPhaseSteady}); err != nil {
				t.Fatal(err)
			}
			if w := teWork(t, s, testkit.TopicEmbedSingle); w.Model != "" || len(w.Candidates) != 0 {
				t.Fatal("work without model")
			}
		})
	}
}

func TestTopicEmbedWork_LivenessAndEffectiveMerge(t *testing.T) {
	s, _, clock := tpOpenTimed(t)
	w := tstBuildWorld(t, s, clock)
	defer w.heldB.Release(context.Background())
	teModel(t, s, testkit.UpgradeFakeModelIDAlpha)
	before := tpState(t, s.DB())
	selected := teWork(t, s, store.TopicValueReadBound)
	// Independent oracle restates liveness, not the production predicate.
	want := tpStrings(t, s.DB(), `SELECT CAST(v.value_number AS TEXT) FROM topic_values v JOIN topics t ON t.topic_id=v.topic_id
 LEFT JOIN topics target ON target.topic_id=t.merged_into
 WHERE (t.state='live' OR (t.state='merged' AND target.state='live'))
 AND (v.staged_by IS NULL OR EXISTS(SELECT 1 FROM topic_stages st WHERE st.stage_id=v.staged_by AND st.state='published'))
 AND (v.removed=0 OR (v.removed_by IS NOT NULL AND EXISTS(SELECT 1 FROM topic_stages st WHERE st.stage_id=v.removed_by AND st.state<>'published')))
 AND (v.collapsed=0 OR (v.collapsed_by IS NOT NULL AND EXISTS(SELECT 1 FROM topic_stages st WHERE st.stage_id=v.collapsed_by AND st.state<>'published')))
 ORDER BY v.value_number`)
	got := []string{}
	for _, c := range selected.Candidates {
		got = append(got, strconv.FormatInt(c.ValueNumber, 10))
		var target, version int64
		if err := s.DB().QueryRow(`SELECT coalesce(t.merged_into,t.topic_id),x.key_version FROM topic_values v JOIN topics t ON t.topic_id=v.topic_id JOIN topics x ON x.topic_id=coalesce(t.merged_into,t.topic_id) WHERE v.value_number=?`, c.ValueNumber).Scan(&target, &version); err != nil {
			t.Fatal(err)
		}
		if c.TopicID != target || c.KeyVersion != version {
			t.Fatal("wrong effective merge placement")
		}
		keys := tpStrings(t, s.DB(), `SELECT written FROM topic_keys WHERE topic_id=? ORDER BY place`, target)
		if !slices.Equal(c.Keys, keys) {
			t.Fatal("wrong effective keys")
		}
	}
	if !slices.Equal(got, want) || int64(len(got)) != w.liveA+w.liveB {
		t.Fatalf("live %v want %v", got, want)
	}
	if after := tpState(t, s.DB()); after != before {
		t.Fatal("selection mutated state/lease")
	}
}

func TestTopicEmbedWork_RemovedCapProgressAndReadFacts(t *testing.T) {
	s, rec, _ := tpOpenTimed(t)
	teModel(t, s, testkit.UpgradeFakeModelIDAlpha)
	count := int(testkit.TopicsConfigDefaultMaxValues)
	seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, count+testkit.TopicEmbedSingle)
	teExec(t, s, `UPDATE topic_values SET removed=1 WHERE value_number<?`, seed.ValueNumbers[count])
	before := len(rec.Records())
	// User-required performance exception to the usual latency-test ban: real
	// time covers only production selection, independent of the fake store Clock.
	start := time.Now()
	w := teWork(t, s, testkit.TopicEmbedSingle)
	elapsed := time.Since(start)
	if !slices.Equal(teNumbers(w), seed.ValueNumbers[count:]) {
		t.Fatalf("excluded-prefix progress: %v", teNumbers(w))
	}
	records := rec.Records()[before:]
	if len(records) != 1 || records[0].ValueRowsRead != int64(count+1) || !records[0].ReadOnly {
		t.Fatalf("raw counts %+v", records)
	}
	if err := testkit.CheckTopicTxAll(records); err != nil {
		t.Fatal(err)
	}
	if elapsed > testkit.TopicEmbedPerformanceBound {
		t.Fatalf("selection took %s, bound %s", elapsed, testkit.TopicEmbedPerformanceBound)
	}
	t.Logf("owner entries=%d eligible=%d selection elapsed=%s bound=%s", records[0].ValueRowsRead, len(w.Candidates), elapsed, testkit.TopicEmbedPerformanceBound)
}

func TestTopicEmbedWork_ExcludedDuePrefixAndManyPhaseGroups(t *testing.T) {
	t.Run("many groups and removed due prefix", func(t *testing.T) {
		s, rec, clock := tpOpenTimed(t)
		model := testkit.UpgradeFakeModelIDBeta
		teModel(t, s, model)
		seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicEmbedPrefix+testkit.TopicEmbedSingle)
		// Inverse outcome age defeats bounded group enumeration.
		teExec(t, s, `UPDATE topic_values SET vector_model=?,vector_key_version=1,first_outcome_phase=?-value_number`, testkit.UpgradeFakeModelIDAlpha, seed.ValueNumbers[len(seed.ValueNumbers)-1]+1)
		if got := teNumbers(teWork(t, s, testkit.TopicEmbedSingle)); !slices.Equal(got, seed.ValueNumbers[:1]) {
			t.Fatalf("many groups: %v", got)
		}
		teRefuse(t, s, model, seed.ValueNumbers...)
		teExec(t, s, `UPDATE topic_values SET removed=1 WHERE value_number<?`, seed.ValueNumbers[len(seed.ValueNumbers)-1])
		clock.Advance(time.Minute)
		if got := teNumbers(teWork(t, s, testkit.TopicEmbedSingle)); !slices.Equal(got, seed.ValueNumbers[len(seed.ValueNumbers)-1:]) {
			t.Fatalf("due prefix: %v", got)
		}
		for _, r := range tsOfKind(rec, store.TopicTxWorkerSelection) {
			if r.ValueRowsRead != int64(len(seed.ValueNumbers)) {
				t.Fatal("owner entries reread or skipped")
			}
		}
	})
	// Each case starts fresh: pending and failed tiers retain the same
	// over-bound live backlog prefix without resetting failure state by SQL.
	for _, phase := range []string{store.TopicPhaseMessageUpgrade, store.TopicPhaseReembed} {
		for _, failed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/failed=%t", phase, failed), func(t *testing.T) {
				s, rec, clock := tpOpenTimed(t)
				ctx := t.Context()
				a, b := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDGamma
				teModel(t, s, a)
				seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicEmbedPrefix+testkit.TopicEmbedSingle)
				if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerA, a, seed.ValueNumbers, tpVectorOf)); err != nil {
					t.Fatal(err)
				}
				if err := s.RecordTopicModelAtUpgradeStart(ctx, b); err != nil {
					t.Fatal(err)
				}
				last := seed.ValueNumbers[len(seed.ValueNumbers)-1]
				teExec(t, s, `UPDATE topic_values SET first_outcome_phase=NULL WHERE value_number=?`, last)
				if failed {
					teRefuse(t, s, b, seed.ValueNumbers...)
					clock.Advance(time.Minute)
				}
				if phase == store.TopicPhaseReembed {
					if _, err := s.StartTopicReembedPhase(ctx, b); err != nil {
						t.Fatal(err)
					}
				}
				if got := teNumbers(teWork(t, s, testkit.TopicEmbedSingle)); !slices.Equal(got, []int64{last}) {
					t.Fatalf("eligible tail %v", got)
				}
				records := tsOfKind(rec, store.TopicTxWorkerSelection)
				wantRead := int64(testkit.TopicEmbedSingle)
				if failed {
					wantRead = int64(len(seed.ValueNumbers))
				}
				if got := records[len(records)-1].ValueRowsRead; got != wantRead {
					t.Fatalf("raw reads=%d want %d", got, wantRead)
				}
				teExec(t, s, `UPDATE topic_values SET first_outcome_phase=0 WHERE value_number=?`, last)
				if got := teWork(t, s, testkit.TopicEmbedSingle); len(got.Candidates) != 0 {
					t.Fatal("backlog selected")
				}
			})
		}
	}
}

// Completed values must leave both the backlog prefix and ordinary upgrade
// probes immediately, regardless of the lexical direction of the new model.
// Exact raw counts catch the original per-batch owner scan without a timer.
func TestTopicEmbedWork_UpgradeSkipsCompletedPrefixes(t *testing.T) {
	for _, current := range []string{testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDGamma} {
		t.Run(current, func(t *testing.T) {
			s, rec, _ := tpOpenTimed(t)
			ctx := context.Background()
			teModel(t, s, testkit.UpgradeFakeModelIDBeta)
			seeds := []store.TopicSeedResult{
				tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicEmbedPrefix+testkit.TopicEmbedMixedBatch),
				tpDistinct(t, s, tpOwnerB, tpKeyTwo, testkit.TopicEmbedPrefix+testkit.TopicEmbedMixedBatch),
			}
			teExec(t, s, `UPDATE topic_values SET vector_model=?,vector_key_version=(SELECT key_version FROM topics WHERE topics.topic_id=topic_values.topic_id),first_outcome_phase=0`, testkit.UpgradeFakeModelIDBeta)
			if err := s.RecordTopicModelAtUpgradeStart(ctx, current); err != nil {
				t.Fatal(err)
			}
			if _, err := s.StartTopicReembedPhase(ctx, current); err != nil {
				t.Fatal(err)
			}
			for _, completed := range []int{0, testkit.TopicEmbedPrefix / 2, testkit.TopicEmbedPrefix} {
				for _, seed := range seeds {
					teExec(t, s, `UPDATE topic_values SET vector_model=? WHERE value_number>=? AND value_number<?`, current, seed.ValueNumbers[0], seed.ValueNumbers[0]+int64(completed))
				}
				before := len(tsOfKind(rec, store.TopicTxWorkerSelection))
				if got := teWork(t, s, testkit.TopicEmbedMixedBatch); len(got.Candidates) != 0 {
					t.Fatal("old backlog leaked into ordinary work")
				}
				ordinary := tsOfKind(rec, store.TopicTxWorkerSelection)[before:]
				work, err := s.SelectTopicEmbedBacklog(ctx, testkit.TopicEmbedMixedBatch)
				if err != nil {
					t.Fatal(err)
				}
				want := seeds[0].ValueNumbers[completed : completed+testkit.TopicEmbedMixedBatch]
				if !slices.Equal(teNumbers(work), want) {
					t.Fatalf("completed=%d got %v want %v", completed, teNumbers(work), want)
				}
				backlog := tsOfKind(rec, store.TopicTxWorkerSelection)[before+len(ordinary):]
				if len(ordinary) != len(seeds) || len(backlog) != len(seeds) {
					t.Fatalf("owner records ordinary=%d backlog=%d", len(ordinary), len(backlog))
				}
				for i := range seeds {
					if ordinary[i].ValueRowsRead != 1 || backlog[i].ValueRowsRead != testkit.TopicEmbedMixedBatch {
						t.Errorf("completed=%d owner=%d ordinary raw=%d backlog raw=%d", completed, i, ordinary[i].ValueRowsRead, backlog[i].ValueRowsRead)
					}
				}
			}
		})
	}
}

func TestTopicEmbedWork_UpgradeModelProbesAreDisjoint(t *testing.T) {
	models := []string{testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta, testkit.UpgradeFakeModelIDGamma}
	for _, current := range models {
		for _, first := range []string{"null", "old", "new"} {
			t.Run(current+"/"+first, func(t *testing.T) {
				s, rec, _ := tpOpenTimed(t)
				ctx := context.Background()
				teModel(t, s, current)
				if err := s.RecordTopicModelAtUpgradeStart(ctx, current); err != nil {
					t.Fatal(err)
				}
				state, err := s.ReadTopicEmbeddingState(ctx)
				if err != nil || state.UpgradeStartNumber == nil {
					t.Fatalf("upgrade state %+v: %v", state, err)
				}
				start := *state.UpgradeStartNumber
				want := []int64{}
				var wantRaw int64
				for _, model := range models {
					seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicEmbedSmallPopulation)
					for i, number := range seed.ValueNumbers {
						var phase any = start + int64(i/2)
						eligible := true
						if first != "new" && i < 4 {
							phase, eligible = start-1, false
							if first == "null" && i < 2 {
								phase, eligible = nil, true
							}
						}
						teExec(t, s, `UPDATE topic_values SET vector_model=?,vector_key_version=1,first_outcome_phase=? WHERE value_number=?`, model, phase, number)
						if model != current && eligible {
							want = append(want, number)
						}
					}
					if model != current {
						switch first {
						case "null":
							wantRaw += 6
						case "old":
							wantRaw += 5 // one excluded discovery plus four eligible rows
						default:
							wantRaw += int64(len(seed.ValueNumbers))
						}
					}
				}
				before := len(tsOfKind(rec, store.TopicTxWorkerSelection))
				if got := teNumbers(teWork(t, s, store.TopicValueReadBound)); !slices.Equal(got, want) {
					t.Fatalf("got %v want %v", got, want)
				}
				records := tsOfKind(rec, store.TopicTxWorkerSelection)[before:]
				if len(records) != 1 || records[0].ValueRowsRead != wantRaw {
					t.Fatalf("raw entries %+v want %d, every probe counted once", records, wantRaw)
				}
			})
		}
	}
}

func TestTopicEmbedWork_SnapshotAllowsWriterAndIgnoresHeldLease(t *testing.T) {
	for _, backlog := range []bool{false, true} {
		t.Run(fmt.Sprintf("backlog=%t", backlog), func(t *testing.T) {
			dir := t.TempDir()
			s, _, clock := tpTimedIn(t, dir)
			other, _ := tpOpenIn(t, dir)
			ctx, cancel := context.WithTimeout(context.Background(), testkit.TopicPauseWaitDeadline)
			defer cancel()
			teModel(t, s, testkit.UpgradeFakeModelIDAlpha)
			a := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicEmbedSingle)
			b := tpDistinct(t, s, tpOwnerB, tpKeyTwo, testkit.TopicEmbedSingle)
			wantModel := testkit.UpgradeFakeModelIDAlpha
			selectWork := s.SelectTopicEmbedWork
			if backlog {
				teExec(t, s, `UPDATE topic_values SET vector_model=?,vector_key_version=1,first_outcome_phase=0`, testkit.UpgradeFakeModelIDAlpha)
				if err := s.RecordTopicModelAtUpgradeStart(ctx, testkit.UpgradeFakeModelIDBeta); err != nil {
					t.Fatal(err)
				}
				if _, err := s.StartTopicReembedPhase(ctx, testkit.UpgradeFakeModelIDBeta); err != nil {
					t.Fatal(err)
				}
				wantModel = testkit.UpgradeFakeModelIDBeta
				selectWork = s.SelectTopicEmbedBacklog
			}
			_ = tlTake(t, s, tpOwnerA, store.TopicStageAdd)
			holder, expiry := tlLeaseRow(t, s, tpOwnerA)
			before := tpSpacingMS(t, s.DB())
			var records []store.TopicTxStats
			wrote := false
			s.SetTopicTxObserver(func(r store.TopicTxStats) {
				records = append(records, r)
				if r.Kind != store.TopicTxWorkerSelection || wrote {
					return
				}
				wrote = true
				// Observer runs after owner A's cursor closed but before owner B/keys and
				// snapshot end. A separate handle must commit while that snapshot is open.
				writeModel := other.RecordTopicModelAtNormalStart
				if backlog {
					writeModel = other.RecordTopicModelAtUpgradeStart
				}
				if err := writeModel(ctx, testkit.UpgradeFakeModelIDGamma); err != nil {
					t.Error(err)
					return
				}
				_, _, err := other.TestOnlySeedTopicKeyVersion(ctx, tpOwnerB, tpInt(t, other.DB(), `SELECT topic_number FROM topics WHERE topic_id=?`, tpTopicID(t, s, tpOwnerB, tpKeyTwo)))
				if err != nil {
					t.Error(err)
				}
			})
			defer s.SetTopicTxObserver(nil)
			oldVersion := tpInt(t, s.DB(), `SELECT key_version FROM topics WHERE topic_id=?`, tpTopicID(t, s, tpOwnerB, tpKeyTwo))
			w, err := selectWork(ctx, store.TopicValueReadBound)
			if err != nil {
				t.Fatal(err)
			}
			if !wrote || w.Model != wantModel || !slices.Equal(teNumbers(w), []int64{a.ValueNumbers[0], b.ValueNumbers[0]}) || w.Candidates[1].KeyVersion != oldVersion {
				t.Fatalf("snapshot work %+v writer=%t", w, wrote)
			}
			if len(records) != 2 {
				t.Fatalf("owner records=%d", len(records))
			}
			for _, r := range records {
				if r.ValueRowsRead != 1 {
					t.Fatal("cross-owner entries charged")
				}
			}
			if err := testkit.CheckTopicTxAll(records); err != nil {
				t.Fatal(err)
			}
			h, e := tlLeaseRow(t, s, tpOwnerA)
			if h != holder || e != expiry || tpSpacingMS(t, s.DB()) != before || len(clock.Waits()) != 0 {
				t.Fatal("selection acquired lease/spacing")
			}
			if _, err := tpBatch(ctx, s, store.TopicTxWorkerSelection, nil); err == nil {
				t.Fatal("read-only kind accepted by write runner")
			}
		})
	}
}

func TestTopicEmbedOutcomes_ConditionalGuardsForEveryKind(t *testing.T) {
	for _, kind := range []store.TopicEmbedOutcomeKind{store.TopicEmbedSuccess, store.TopicEmbedRefused, store.TopicEmbedChargedFailure} {
		for _, cause := range []string{"removed", "deleted", "key version", "model", "wrong owner", "missing", "collapsed", "unpublished"} {
			t.Run(string(kind)+"/"+cause, func(t *testing.T) {
				s, _, _ := tpOpenTimed(t)
				ctx := context.Background()
				model := testkit.UpgradeFakeModelIDAlpha
				teModel(t, s, model)
				tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicEmbedSingle)
				c := teWork(t, s, testkit.TopicEmbedSingle).Candidates[0]
				out := teOutcome(c, model, kind)
				switch cause {
				case "removed":
					teExec(t, s, `UPDATE topic_values SET removed=1 WHERE value_number=?`, c.ValueNumber)
				case "deleted":
					teExec(t, s, `UPDATE topics SET state='deleted' WHERE topic_id=?`, tpTopicID(t, s, tpOwnerA, tpKeyOne))
				case "key version":
					if _, _, err := s.TestOnlySeedTopicKeyVersion(ctx, tpOwnerA, tpInt(t, s.DB(), `SELECT topic_number FROM topics WHERE topic_id=?`, tpTopicID(t, s, tpOwnerA, tpKeyOne))); err != nil {
						t.Fatal(err)
					}
				case "model":
					teModel(t, s, testkit.UpgradeFakeModelIDBeta)
				case "wrong owner":
					out.Owner = tpOwnerB
				case "missing":
					out.ValueNumber++
				case "collapsed":
					teExec(t, s, `UPDATE topic_values SET collapsed=1 WHERE value_number=?`, c.ValueNumber)
				case "unpublished":
					res, err := s.DB().Exec(`INSERT INTO topic_stages (owner_id,kind,state) VALUES (?,'add','staging')`, tpOwnerID(t, s, tpOwnerA))
					if err != nil {
						t.Fatal(err)
					}
					id, _ := res.LastInsertId()
					teExec(t, s, `UPDATE topic_values SET staged_by=? WHERE value_number=?`, id, c.ValueNumber)
				}
				before := testkit.ReadTopicDataSnapshot(t, s)
				got := teWrite(t, s, out)
				if got.Applied != 0 || got.Discarded != 1 {
					t.Fatalf("result %+v", got)
				}
				after := testkit.ReadTopicDataSnapshot(t, s)
				// A spaced all-stale attempt may only update global spacing.
				delete(before, "topic_batch_spacing")
				delete(after, "topic_batch_spacing")
				if !reflect.DeepEqual(after, before) {
					t.Fatal("stale outcome mutated Topic data")
				}
			})
		}
	}
}

func TestTopicEmbedOutcomes_AtomicReplacementAndMixedSetUpdate(t *testing.T) {
	for _, form := range []string{"absent", "recorded", "unrecorded"} {
		t.Run(form, func(t *testing.T) {
			s, rec, _ := tpOpenTimed(t)
			ctx := context.Background()
			model := testkit.UpgradeFakeModelIDAlpha
			teModel(t, s, model)
			seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicEmbedMixedBatch)
			work := teWork(t, s, store.TopicValueReadBound)
			if form != "absent" {
				v := tpVectorSeed(tpOwnerA, model, seed.ValueNumbers, tpVectorOf)
				var err error
				if form == "recorded" {
					_, err = s.TestOnlySeedTopicVectors(ctx, v)
				} else {
					_, err = s.TestOnlySeedUnrecordedTopicVectors(ctx, v)
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			batch := []store.TopicEmbedOutcome{}
			for i, c := range work.Candidates {
				kind := []store.TopicEmbedOutcomeKind{store.TopicEmbedSuccess, store.TopicEmbedRefused, store.TopicEmbedChargedFailure}[i%3]
				out := teOutcome(c, model, kind)
				if kind == store.TopicEmbedSuccess {
					out.Vector = testkit.TopicStoreVector(i + len(work.Candidates))
				}
				batch = append(batch, out)
			}
			got := teWrite(t, s, batch...)
			if got.Applied != len(batch) || got.Discarded != 0 {
				t.Fatal("mixed batch not fully applied")
			}
			tpPublished(t, rec, got.Transaction)
			updates, successes := 0, 0
			for _, st := range got.Transaction.Statements {
				if st.Table == store.TopicTableValues && st.Kind == store.TopicStmtUpdate {
					updates++
				}
			}
			if updates != 1 {
				t.Fatalf("value updates=%d", updates)
			}
			for i, out := range batch {
				row := teRead(t, s, out.ValueNumber)
				if !row.Latest.Valid {
					t.Fatal("attempt phase missing")
				}
				if out.Kind == store.TopicEmbedSuccess {
					successes++
					blob, found := tpVector(t, s.DB(), store.TopicVectorKey(out.ValueNumber, model))
					if !found || !bytes.Equal(blob, tpBlob(t, out.Vector)) || row.Model.String != model || row.Version.Int64 != out.KeyVersion || row.Failed || row.Charges != 0 || row.Retries != 0 || row.Due.Valid || !row.First.Valid {
						t.Fatalf("success row %d %+v", i, row)
					}
				} else {
					if row.Failed != (out.Kind == store.TopicEmbedRefused) || row.Charges != int64(i%3/2) {
						t.Fatalf("failure row %d %+v", i, row)
					}
					_, found := tpVector(t, s.DB(), store.TopicVectorKey(out.ValueNumber, model))
					if found != (form != "absent") {
						t.Fatal("failure changed vector presence")
					}
				}
			}
			deletes, inserts := 0, 0
			for _, st := range got.Transaction.Statements {
				if st.Table == store.TopicTableVectors {
					if st.Kind == store.TopicStmtDelete {
						deletes++
					} else if st.Kind == store.TopicStmtInsert {
						inserts++
					}
				}
			}
			if deletes != successes || inserts != successes {
				t.Fatalf("point replacements delete=%d insert=%d successes=%d", deletes, inserts, successes)
			}
			wantRemoved := int64(0)
			if form != "absent" {
				wantRemoved = int64(successes)
			}
			if got.Transaction.VectorsRemoved != wantRemoved {
				t.Fatal("wrong existing-vector charge")
			}
		})
	}
}

func TestTopicEmbedOutcomes_DurableLadderAndFirstOutcome(t *testing.T) {
	dir := t.TempDir()
	s, rec, clock := tpTimedIn(t, dir)
	ctx := context.Background()
	model := testkit.UpgradeFakeModelIDAlpha
	teModel(t, s, model)
	seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicEmbedSingle)
	if err := s.RecordSemanticOffStart(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.EnterSemanticCatchUp(ctx); err != nil {
		t.Fatal(err)
	}
	catchUp := store.SemanticCatchUpRecord{CatchUp: true, ValueCap: seed.ValueNumbers[0], Total: 1}
	tscWant(t, s, catchUp, 0, 1)
	c := teWork(t, s, testkit.TopicEmbedSingle).Candidates[0]
	charge := teOutcome(c, model, store.TopicEmbedChargedFailure)
	for i := int64(1); i <= 3; i++ {
		teWrite(t, s, charge)
		row := teRead(t, s, c.ValueNumber)
		if row.Charges != i || row.Failed != (i == 3) || row.First.Valid != (i == 3) || !row.Latest.Valid {
			t.Fatalf("charge %d %+v", i, row)
		}
		remaining := int64(1)
		if i == 3 {
			remaining = 0
		}
		tscWant(t, s, catchUp, 0, remaining)
	}
	first := teRead(t, s, c.ValueNumber).First
	for i, delay := range testkit.TopicEmbedRetryMinutes {
		row := teRead(t, s, c.ValueNumber)
		if !row.Due.Valid || row.Due.Int64 != clock.Now().Add(delay).UnixMilli() || row.Retries != int64(i) {
			t.Fatalf("ladder %d %+v want %s", i, row, delay)
		}
		// Reopen on every rung: neither count nor due time may be forgotten.
		now := clock.Now()
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		s, rec, clock = tpTimedIn(t, dir)
		clock.Set(now)
		if after := teRead(t, s, c.ValueNumber); after != row {
			t.Fatalf("reopen lost state %+v -> %+v", row, after)
		}
		tscWant(t, s, catchUp, 0, 0)
		clock.Set(time.UnixMilli(row.Due.Int64).Add(-time.Millisecond))
		if len(teWork(t, s, testkit.TopicEmbedSingle).Candidates) != 0 {
			t.Fatal("early retry after reopen")
		}
		clock.Set(time.UnixMilli(row.Due.Int64))
		if got := teNumbers(teWork(t, s, testkit.TopicEmbedSingle)); !slices.Equal(got, seed.ValueNumbers) {
			t.Fatal("due boundary not eligible")
		}
		if i+1 < len(testkit.TopicEmbedRetryMinutes) {
			teWrite(t, s, teOutcome(c, model, store.TopicEmbedRefused))
			next := teRead(t, s, c.ValueNumber)
			if next.Charges != 3 || next.First != first || !next.Failed || next.Model.Valid {
				t.Fatal("refusal charged or replaced first outcome")
			}
			tscWant(t, s, catchUp, 0, 0)
		}
	}
	// Advance phase without changing the model, then succeed: reset both
	// counters and failure/due state, preserving the very first outcome.
	if err := s.RecordTopicModelAtUpgradeStart(ctx, model); err != nil {
		t.Fatal(err)
	}
	if row := teRead(t, s, c.ValueNumber); !row.Failed || row.Model.Valid {
		t.Fatalf("model reconciliation resurrected a failed value: %+v", row)
	}
	tscWant(t, s, catchUp, 0, 0)
	teWrite(t, s, teOutcome(c, model, store.TopicEmbedSuccess))
	row := teRead(t, s, c.ValueNumber)
	if row.Failed || row.Charges != 0 || row.Retries != 0 || row.Due.Valid || row.First != first || !row.Latest.Valid || row.Latest.Int64 <= first.Int64 {
		t.Fatalf("success reset/phase %+v", row)
	}
	if blob, found := tpVector(t, s.DB(), store.TopicVectorKey(c.ValueNumber, model)); !found || !bytes.Equal(blob, tpBlob(t, tpVectorOf(c.ValueNumber))) || row.Model.String != model {
		t.Fatal("cleared failure without recording its successful vector")
	}
	tscWant(t, s, catchUp, 0, 0)
	if err := testkit.CheckTopicTxSpacing(rec.Records()); err != nil {
		t.Fatal(err)
	}
}

func TestTopicEmbedOutcomes_ShortRetryCapturedDurableLadder(t *testing.T) {
	t.Setenv(store.TopicRetryInitialEnvVar, strconv.FormatInt(testkit.TopicShortRetryInitial.Milliseconds(), 10))
	dir := t.TempDir()
	s, _, clock := tpTimedIn(t, dir)
	model := testkit.UpgradeFakeModelIDAlpha
	teModel(t, s, model)
	seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicEmbedSingle)
	c := teWork(t, s, testkit.TopicEmbedSingle).Candidates[0]
	t.Setenv(store.TopicRetryInitialEnvVar, strconv.FormatInt(time.Minute.Milliseconds(), 10))
	teRefuse(t, s, model, c.ValueNumber)
	first := teRead(t, s, c.ValueNumber)
	if !first.Failed || first.Retries != 0 || !first.Due.Valid || first.Due.Int64 != clock.Now().Add(testkit.TopicShortRetryInitial).UnixMilli() {
		t.Fatalf("initial refusal did not use captured delay: %+v", first)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, _, clock = tpTimedIn(t, dir) // a different override cannot rewrite the persisted due time
	if got := teRead(t, s, c.ValueNumber); got != first {
		t.Fatalf("reopen changed retry: %+v -> %+v", first, got)
	}
	clock.Set(time.UnixMilli(first.Due.Int64).Add(-time.Millisecond))
	if len(teWork(t, s, testkit.TopicEmbedSingle).Candidates) != 0 {
		t.Fatal("short retry eligible before durable due time")
	}
	clock.Advance(time.Millisecond)
	if got := teNumbers(teWork(t, s, testkit.TopicEmbedSingle)); !slices.Equal(got, seed.ValueNumbers) {
		t.Fatal("short retry not eligible at durable due time")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	t.Setenv(store.TopicRetryInitialEnvVar, strconv.FormatInt(testkit.TopicShortRetryInitial.Milliseconds(), 10))
	var rec *testkit.TopicTxRecorder
	s, rec, clock = tpTimedIn(t, dir)
	clock.Set(time.UnixMilli(first.Due.Int64))
	// Independent expected rungs include the first capped delay and another
	// retry at the cap; no real time passes while the whole ladder is exercised.
	for i, seconds := range []int{2, 4, 8, 16, 32, 64, 128, 256, 512, 1024, 1800, 1800} {
		teWrite(t, s, teOutcome(c, model, store.TopicEmbedRefused))
		row := teRead(t, s, c.ValueNumber)
		if !row.Failed || row.Retries != int64(i+1) || !row.Due.Valid || row.Due.Int64 != clock.Now().Add(time.Duration(seconds)*time.Second).UnixMilli() || row.First != first.First {
			t.Fatalf("retry rung %d: %+v want delay %ds", i+1, row, seconds)
		}
		clock.Set(time.UnixMilli(row.Due.Int64))
	}
	if err := testkit.CheckTopicTxSpacing(rec.Records()); err != nil {
		t.Fatal(err)
	}
}

func TestTopicEmbedOutcomes_SubthresholdPreservesDerivedStates(t *testing.T) {
	for _, state := range []string{"pending", "embedded", "awaiting", "backlog"} {
		t.Run(state, func(t *testing.T) {
			s, _, _ := tpOpenTimed(t)
			ctx := context.Background()
			model := testkit.UpgradeFakeModelIDAlpha
			teModel(t, s, model)
			tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicEmbedSingle)
			c := teWork(t, s, testkit.TopicEmbedSingle).Candidates[0]
			if state != "pending" {
				teWrite(t, s, teOutcome(c, model, store.TopicEmbedSuccess))
			}
			if state == "awaiting" {
				version, _, err := s.TestOnlySeedTopicKeyVersion(ctx, tpOwnerA, tpInt(t, s.DB(), `SELECT topic_number FROM topics WHERE topic_id=?`, tpTopicID(t, s, tpOwnerA, tpKeyOne)))
				if err != nil {
					t.Fatal(err)
				}
				c.KeyVersion = version
			}
			if state == "backlog" {
				model = testkit.UpgradeFakeModelIDBeta
				if err := s.RecordTopicModelAtUpgradeStart(ctx, model); err != nil {
					t.Fatal(err)
				}
			}
			beforeOwner := tstRead(t, s, tpOwnerA)
			beforeAdmin := tstAdmin(t, s)
			before := teRead(t, s, c.ValueNumber)
			for i := int64(1); i < 3; i++ {
				teWrite(t, s, teOutcome(c, model, store.TopicEmbedChargedFailure))
				after := teRead(t, s, c.ValueNumber)
				if after.Failed || after.Charges != i || after.Model != before.Model || after.Version != before.Version || after.First != before.First {
					t.Fatalf("subthreshold changed vector/state %+v", after)
				}
				if got := tstRead(t, s, tpOwnerA); !reflect.DeepEqual(got, beforeOwner) {
					t.Fatal("subthreshold changed owner derived counts")
				}
				if got := tstAdmin(t, s); !reflect.DeepEqual(got, beforeAdmin) {
					t.Fatal("subthreshold changed admin derived counts")
				}
			}
		})
	}
}

func TestTopicEmbedOutcomes_ValidationAndBudgetsRollback(t *testing.T) {
	for _, cause := range []string{"short vector", "NaN", "infinity", "duplicate", "kind", "empty owner", "zero number", "zero version", "empty model", "read bound", "row budget", "vector cap", "exact vector cap"} {
		t.Run(cause, func(t *testing.T) {
			s, _, _ := tpOpenTimed(t)
			ctx := context.Background()
			model := testkit.UpgradeFakeModelIDAlpha
			teModel(t, s, model)
			count := testkit.TopicEmbedSingle
			switch cause {
			case "row budget":
				count = store.TopicRowBudget/3 + 1
			case "vector cap":
				count = store.TopicVectorCap + 1
			case "exact vector cap":
				count = store.TopicVectorCap
			}
			seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, count)
			work := teWork(t, s, store.TopicValueReadBound)
			out := []store.TopicEmbedOutcome{}
			for _, c := range work.Candidates {
				out = append(out, teOutcome(c, model, store.TopicEmbedSuccess))
			}
			if cause == "vector cap" || cause == "exact vector cap" {
				if _, err := s.TestOnlySeedUnrecordedTopicVectors(ctx, tpVectorSeed(tpOwnerA, model, seed.ValueNumbers, tpVectorOf)); err != nil {
					t.Fatal(err)
				}
			}
			switch cause {
			case "short vector":
				out[0].Vector = out[0].Vector[:len(out[0].Vector)-1]
			case "NaN":
				out[0].Vector[0] = float32(math.NaN())
			case "infinity":
				out[0].Vector[0] = float32(math.Inf(1))
			case "duplicate":
				out = append(out, out[0])
			case "kind":
				out[0].Kind = ""
			case "empty owner":
				out[0].Owner = ""
			case "zero number":
				out[0].ValueNumber = 0
			case "zero version":
				out[0].KeyVersion = 0
			case "empty model":
				out[0].Model = ""
			case "read bound":
				for len(out) <= store.TopicValueReadBound {
					out = append(out, out[0])
				}
			}
			before := testkit.ReadTopicDataSnapshot(t, s)
			res, err := s.WriteTopicEmbedOutcomes(ctx, out)
			if cause == "exact vector cap" {
				if err != nil || res.Applied != count || res.Transaction.VectorsRemoved != int64(count) {
					t.Fatalf("at cap %+v %v", res, err)
				}
				return
			}
			if err == nil || res.Applied != 0 {
				t.Fatalf("invalid outcome accepted %+v %v", res, err)
			}
			switch cause {
			case "row budget":
				if !errors.Is(err, store.ErrTopicRowBudget) {
					t.Fatal(err)
				}
			case "vector cap":
				if !errors.Is(err, store.ErrTopicVectorCap) {
					t.Fatal(err)
				}
			case "read bound":
				if !errors.Is(err, store.ErrTopicReadBound) {
					t.Fatal(err)
				}
			}
			if after := testkit.ReadTopicDataSnapshot(t, s); !reflect.DeepEqual(after, before) {
				t.Fatal("refused outcome changed data")
			}
		})
	}
	s := tpOpen(t)
	if got, err := s.WriteTopicEmbedOutcomes(context.Background(), nil); err != nil || got.Applied != 0 || got.Discarded != 0 {
		t.Fatalf("empty outcomes %+v %v", got, err)
	}
}

func TestTopicSeed_KeyVersionChangesOnlyVersion(t *testing.T) {
	s, rec, _ := tpOpenTimed(t)
	ctx := context.Background()
	teModel(t, s, testkit.UpgradeFakeModelIDAlpha)
	tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicEmbedSingle)
	tpDistinct(t, s, tpOwnerB, tpKeyTwo, testkit.TopicEmbedSingle)
	number := tpInt(t, s.DB(), `SELECT topic_number FROM topics WHERE topic_id=?`, tpTopicID(t, s, tpOwnerA, tpKeyOne))
	before := testkit.ReadTopicDataSnapshot(t, s)
	beforeTopics := tpStrings(t, s.DB(), `SELECT json_array(topic_id,owner_id,topic_number,state,live_values,live_bytes,position_counter,merged_into,merge_offset) FROM topics ORDER BY topic_id`)
	counter := tpInt(t, s.DB(), `SELECT last_value FROM topic_key_version_counter WHERE id=1`)
	otherVersions := tpStrings(t, s.DB(), `SELECT CAST(key_version AS TEXT) FROM topics WHERE topic_id<>? ORDER BY topic_id`, tpTopicID(t, s, tpOwnerA, tpKeyOne))
	old := tpInt(t, s.DB(), `SELECT key_version FROM topics WHERE topic_id=?`, tpTopicID(t, s, tpOwnerA, tpKeyOne))
	version, stats, err := s.TestOnlySeedTopicKeyVersion(ctx, tpOwnerA, number)
	if err != nil || version <= old {
		t.Fatalf("version %d %+v %v", version, stats, err)
	}
	tpPublished(t, rec, stats)
	after := testkit.ReadTopicDataSnapshot(t, s)
	afterTopics := tpStrings(t, s.DB(), `SELECT json_array(topic_id,owner_id,topic_number,state,live_values,live_bytes,position_counter,merged_into,merge_offset) FROM topics ORDER BY topic_id`)
	if !slices.Equal(beforeTopics, afterTopics) || version != counter+1 || !slices.Equal(otherVersions, tpStrings(t, s.DB(), `SELECT CAST(key_version AS TEXT) FROM topics WHERE topic_id<>? ORDER BY topic_id`, tpTopicID(t, s, tpOwnerA, tpKeyOne))) {
		t.Fatal("seed changed Topic facts other than version or failed to advance counter once")
	}
	delete(before, "topics")
	delete(after, "topics")
	delete(before, "topic_key_version_counter")
	delete(after, "topic_key_version_counter")
	if !reflect.DeepEqual(after, before) {
		t.Fatal("key version seed changed keys/values/vectors/usage/indexes")
	}
	if got := tpInt(t, s.DB(), `SELECT key_version FROM topics WHERE topic_id=?`, tpTopicID(t, s, tpOwnerA, tpKeyOne)); got != version {
		t.Fatal("version not durable")
	}
	for _, bad := range []struct {
		owner  string
		number int64
	}{{tpOwnerA, number + 1}, {tpOwnerB, number + 1}, {"", number}} {
		before := testkit.ReadTopicDataSnapshot(t, s)
		if _, _, err := s.TestOnlySeedTopicKeyVersion(ctx, bad.owner, bad.number); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("missing seed %v", err)
		}
		if !reflect.DeepEqual(before, testkit.ReadTopicDataSnapshot(t, s)) {
			t.Fatal("missing seed mutated state")
		}
	}
}

func TestTopicEmbedWork_OrderedWrittenKeysAndNoVectorReads(t *testing.T) {
	s, rec, _ := tpOpenTimed(t)
	ctx := context.Background()
	model := testkit.UpgradeFakeModelIDAlpha
	teModel(t, s, model)
	keys := []store.TopicSeedKey{tpKeys3, tpKeyTwo, tpKeyOne}
	values := tpSeedValues(testkit.TopicStoreBulkValues(testkit.TopicEmbedSingle * 2))
	seed, err := s.TestOnlySeedTopicValues(ctx, store.TopicSeed{Owner: tpOwnerA, Keys: keys, Values: values})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerA, model, seed.ValueNumbers[1:], tpVectorOf)); err != nil {
		t.Fatal(err)
	}
	page, err := s.ReadTopicGet(ctx, store.TopicGetQuery{Owner: tpOwnerA, FoldedKey: keys[0].Folded, Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.TestOnlySeedTopicKeyVersion(ctx, tpOwnerA, page.TopicNumber); err != nil {
		t.Fatal(err)
	}
	tpAuthorizer(t, s, func(action sqlite3.AuthorizerActionCode, a, b, c, d string) sqlite3.AuthorizerReturnCode {
		if action == sqlite3.AUTH_READ && strings.HasPrefix(a, "topic_vectors") {
			return sqlite3.AUTH_DENY
		}
		if action == sqlite3.AUTH_INSERT || action == sqlite3.AUTH_DELETE || action == sqlite3.AUTH_UPDATE {
			return sqlite3.AUTH_DENY
		}
		return sqlite3.AUTH_OK
	})
	w := teWork(t, s, testkit.TopicEmbedSingle*2)
	want := []string{keys[0].Written, keys[1].Written, keys[2].Written}
	if len(w.Candidates) != 2 || !slices.Equal(w.Candidates[0].Keys, want) || !slices.Equal(w.Candidates[1].Keys, want) {
		t.Fatalf("written key order %+v", w)
	}
	blob, err := json.Marshal(tsOfKind(rec, store.TopicTxWorkerSelection))
	if err != nil {
		t.Fatal(err)
	}
	for _, private := range append(want, tpOwnerA, string(values[0].Bytes)) {
		if bytes.Contains(blob, []byte(private)) {
			t.Fatal("selection record disclosed Topic text")
		}
	}
}

// SQL compilation runs while worker_write owns the global write lock. The
// authorizer observes compilation rather than execution, so this regression
// checks bounded preparation work without a host-dependent timing assertion.
func TestTopicEmbedOutcomes_PreparesBatchStatementsOnce(t *testing.T) {
	s, _, _ := tpOpenTimed(t)
	model := testkit.UpgradeFakeModelIDAlpha
	teModel(t, s, model)
	tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicEmbedMixedBatch)
	work := teWork(t, s, testkit.TopicEmbedMixedBatch)
	batch := make([]store.TopicEmbedOutcome, len(work.Candidates))
	for i, candidate := range work.Candidates {
		batch[i] = teOutcome(candidate, model, store.TopicEmbedSuccess)
	}
	var guards, inserts int
	tpAuthorizer(t, s, func(action sqlite3.AuthorizerActionCode, table, column, _, _ string) sqlite3.AuthorizerReturnCode {
		if action == sqlite3.AUTH_READ && table == "topic_values" && column == "charged_failures" {
			guards++
		}
		if action == sqlite3.AUTH_INSERT && table == "topic_vectors" {
			inserts++
		}
		return sqlite3.AUTH_OK
	})
	got, err := s.WriteTopicEmbedOutcomes(context.Background(), batch)
	tpAuthorizer(t, s, nil)
	if err != nil || got.Applied != testkit.TopicEmbedMixedBatch || got.Discarded != 0 || !got.Transaction.Committed {
		t.Fatalf("batch outcomes: %+v error=%v", got, err)
	}
	if guards != 1 || inserts != 1 {
		t.Errorf("batch statement compilations: guards=%d vector_inserts=%d; want one each", guards, inserts)
	}
	if got.Transaction.ValueRowsRead != int64(len(batch)) || tpVectorCount(t, s.DB()) != int64(len(batch)) {
		t.Fatalf("batch lost row accounting or vectors: %+v", got.Transaction)
	}
	for _, outcome := range batch {
		blob, found := tpVector(t, s.DB(), store.TopicVectorKey(outcome.ValueNumber, model))
		if !found || !bytes.Equal(blob, tpBlob(t, outcome.Vector)) {
			t.Fatalf("value %d lost its own vector", outcome.ValueNumber)
		}
	}
}

func TestTopicEmbedOutcomes_ReplacementReaderAndRollback(t *testing.T) {
	for _, refuse := range []bool{false, true} {
		t.Run(fmt.Sprintf("insert denied=%t", refuse), func(t *testing.T) {
			dir := t.TempDir()
			s, _, _ := tpTimedIn(t, dir)
			reader, _ := tpOpenIn(t, dir)
			ctx := context.Background()
			model := testkit.UpgradeFakeModelIDAlpha
			teModel(t, s, model)
			seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicEmbedSingle)
			candidate := teWork(t, s, testkit.TopicEmbedSingle).Candidates[0]
			old := teOutcome(candidate, model, store.TopicEmbedSuccess)
			teWrite(t, s, old)
			key := store.TopicVectorKey(seed.ValueNumbers[0], model)
			before := teRead(t, s, seed.ValueNumbers[0])
			next := old
			next.Vector = testkit.TopicStoreVector(testkit.TopicEmbedSmallPopulation)
			observed := false
			tpAuthorizer(t, s, func(action sqlite3.AuthorizerActionCode, a, b, c, d string) sqlite3.AuthorizerReturnCode {
				// insertTopicVector is prepared after point deletion. While the writer
				// is between those statements, another connection still sees old data.
				if action == sqlite3.AUTH_INSERT && a == "topic_vectors" {
					observed = true
					blob, found := tpVector(t, reader.DB(), key)
					if !found || !bytes.Equal(blob, tpBlob(t, old.Vector)) || teRead(t, reader, seed.ValueNumbers[0]) != before {
						t.Error("reader saw partial replacement")
					}
					if refuse {
						return sqlite3.AUTH_DENY
					}
				}
				return sqlite3.AUTH_OK
			})
			got, err := s.WriteTopicEmbedOutcomes(ctx, []store.TopicEmbedOutcome{next})
			if !observed {
				t.Fatal("insert boundary not observed")
			}
			if refuse {
				if err == nil || got.Applied != 0 || got.Transaction.Committed {
					t.Fatalf("denied insert %+v %v", got, err)
				}
			} else if err != nil || got.Applied != 1 {
				t.Fatalf("replacement %+v %v", got, err)
			}
			blob, found := tpVector(t, reader.DB(), key)
			want := next.Vector
			if refuse {
				want = old.Vector
			}
			if !found || !bytes.Equal(blob, tpBlob(t, want)) || tpVectorCount(t, reader.DB()) != 1 {
				t.Fatal("replacement/rollback vector mismatch")
			}
			if refuse && teRead(t, reader, seed.ValueNumbers[0]) != before {
				t.Fatal("denied insert changed row")
			}
		})
	}
}

// teStageAdd creates a different Topic from the owner's live work candidate.
// Its key and staged value must be abandoned without touching that candidate.
func teStageAdd(t *testing.T, s *store.Store, owner string) (*store.StagedTopicAdd, int64) {
	t.Helper()
	a, err := s.BeginStagedTopicAdd(context.Background(), tpAddReq(owner, tpKeyTwo, testkit.TopicStoreBulkValues(testkit.TopicEmbedSingle)))
	if err != nil {
		t.Fatal(err)
	}
	tsReady(t, a)
	return a, tpInt(t, s.DB(), `SELECT topic_id FROM topic_stages WHERE stage_id=?`, a.Lease().StageID())
}

// teObserve retains the standard limit checks when a test needs to inspect or
// change durable state after a transaction has released the write lock.
func teObserve(t *testing.T, s *store.Store, observe func(store.TopicTxStats)) *[]store.TopicTxStats {
	t.Helper()
	var records []store.TopicTxStats
	s.SetTopicTxObserver(func(r store.TopicTxStats) {
		records = append(records, r)
		observe(r)
	})
	t.Cleanup(func() {
		s.SetTopicTxObserver(nil)
		if err := errors.Join(testkit.CheckTopicTxLimits(records), testkit.CheckTopicTxSpacing(records)); err != nil {
			t.Error(err)
		}
	})
	return &records
}

func TestTopicEmbedOutcomes_ExpiredOwnersHaveSeparateBoundedCleanup(t *testing.T) {
	for _, unrelatedExpired := range []bool{false, true} {
		t.Run(fmt.Sprintf("unrelated expired=%t", unrelatedExpired), func(t *testing.T) {
			dir := t.TempDir()
			s, _, clock := tpTimedIn(t, dir)
			reader, _ := tpOpenIn(t, dir)
			model := testkit.UpgradeFakeModelIDAlpha
			teModel(t, s, model)
			owners := testkit.TopicOwnerIdentities(testkit.TopicEmbedLeaseOwners + 1)
			for _, owner := range owners[:testkit.TopicEmbedLeaseOwners] {
				tpDistinct(t, s, owner, tpKeyOne, testkit.TopicEmbedSingle)
			}
			work := teWork(t, s, store.TopicValueReadBound)
			batch := make([]store.TopicEmbedOutcome, len(work.Candidates))
			beforeRows := make([]teRow, len(batch))
			for i, c := range work.Candidates {
				kind := []store.TopicEmbedOutcomeKind{store.TopicEmbedSuccess, store.TopicEmbedRefused, store.TopicEmbedChargedFailure}[i]
				batch[i] = teOutcome(c, model, kind)
				beforeRows[i] = teRead(t, s, c.ValueNumber)
			}
			type stageFacts struct {
				stage store.TopicStageState
				topic string
				keys  int64
			}
			var adds []*store.StagedTopicAdd
			var topics []int64
			for _, owner := range owners[:testkit.TopicEmbedLeaseOwners] {
				a, topic := teStageAdd(t, s, owner)
				adds, topics = append(adds, a), append(topics, topic)
			}
			unrelated := owners[len(owners)-1]
			if !unrelatedExpired {
				clock.Advance(s.TopicLeasePeriod())
			}
			other, otherTopic := teStageAdd(t, s, unrelated)
			if unrelatedExpired {
				clock.Advance(s.TopicLeasePeriod())
			}
			holder, expiry := tlLeaseRow(t, s, unrelated)
			readFacts := func(i int) stageFacts {
				return stageFacts{tlStageState(t, reader.DB(), adds[i].Lease().StageID()), tlTopicState(t, reader.DB(), topics[i]), tlKeyRows(t, reader.DB(), topics[i])}
			}
			previous := make([]stageFacts, len(adds))
			for i := range previous {
				previous[i] = readFacts(i)
			}
			cleanups, commits, rollbacks := 0, 0, 0
			records := teObserve(t, s, func(r store.TopicTxStats) {
				changed := 0
				for i := range previous {
					now := readFacts(i)
					if now != previous[i] {
						changed++
						if now.stage != store.TopicStageAbandoned || now.topic != "deleted" || now.keys != 0 {
							t.Errorf("cleanup owner index %d has incomplete abandonment", i)
						}
					}
					previous[i] = now
				}
				if r.Kind == store.TopicTxLeaseSweep && r.Committed {
					cleanups++
					if changed != 1 || r.BookkeepingRows(store.TopicBookTopic) != 1 || r.BookkeepingRows(store.TopicBookKey) != 1 || r.BookkeepingRows(store.TopicBookStage) != 1 || r.BookkeepingRows(store.TopicBookLease) != 1 || r.BudgetRows() != 0 || r.VectorsRemoved != 0 {
						t.Errorf("unbounded or misplaced cleanup: changed=%d record=%+v", changed, r)
					}
				} else if changed != 0 {
					t.Errorf("stage/Topic/keys changed outside separate cleanup: %d %s", changed, r.Kind)
				}
				if r.Kind == store.TopicTxWorker {
					for _, st := range r.Statements {
						if st.Table == store.TopicTableBookkeeping && st.Bookkeeping != store.TopicBookBatchSpacing || st.Table == store.TopicTableKeyIndex {
							t.Error("mixed outcome transaction changed stage/lease/Topic/keys")
						}
					}
					if r.Committed {
						commits++
					} else if !r.EarlyAttempt {
						rollbacks++
						if len(r.Statements) != 0 {
							t.Error("expired lease attempt wrote before rollback")
						}
					}
				}
				if !r.Committed || r.Kind != store.TopicTxWorker {
					for i, out := range batch {
						if teRead(t, reader, out.ValueNumber) != beforeRows[i] {
							t.Errorf("partial outcomes visible before final commit: row index %d", i)
						}
					}
				}
			})
			// The final set UPDATE is prepared after the success vector insert.
			// Another connection must still see every old row and no new vector.
			observed := false
			tpAuthorizer(t, s, func(action sqlite3.AuthorizerActionCode, table, _, _, _ string) sqlite3.AuthorizerReturnCode {
				if action == sqlite3.AUTH_UPDATE && table == "topic_values" {
					observed = true
					for i, out := range batch {
						if teRead(t, reader, out.ValueNumber) != beforeRows[i] {
							t.Errorf("reader saw a partial row at index %d", i)
						}
					}
					if tpVectorCount(t, reader.DB()) != 0 {
						t.Error("reader saw vector before atomic row commit")
					}
				}
				return sqlite3.AUTH_OK
			})
			got := teWrite(t, s, batch...)
			if !observed || got.Applied != len(batch) || got.Discarded != 0 || cleanups != len(adds) || rollbacks != len(adds) || commits != 1 {
				t.Fatalf("cleanup/outcome counts: observed=%t applied=%d discarded=%d sweeps=%d rollbacks=%d commits=%d", observed, got.Applied, got.Discarded, cleanups, rollbacks, commits)
			}
			if got.Transaction.StatementCount(store.TopicTableValues) != 1 || got.Transaction.Rows(store.TopicTableValues) != int64(len(batch)) {
				t.Fatal("mixed results did not use one complete value update")
			}
			for i, out := range batch {
				row := teRead(t, reader, out.ValueNumber)
				_, vector := tpVector(t, reader.DB(), store.TopicVectorKey(out.ValueNumber, model))
				if !row.Latest.Valid || row.Failed != (out.Kind == store.TopicEmbedRefused) || row.Model.Valid != (out.Kind == store.TopicEmbedSuccess) || vector != (out.Kind == store.TopicEmbedSuccess) || row.Charges != int64(i/2) {
					t.Errorf("wrong persisted mixed outcome at index %d", i)
				}
				tlWantNoLease(t, s, out.Owner)
			}
			tlWantLease(t, s, unrelated, holder.Int64, expiry.Int64)
			if tlStageState(t, s.DB(), other.Lease().StageID()) != store.TopicStageStaging || tlTopicState(t, s.DB(), otherTopic) != "staged" || tlKeyRows(t, s.DB(), otherTopic) != 1 {
				t.Fatal("unrelated owner's stage was cleaned")
			}
			for _, wait := range clock.Waits() {
				if wait == store.TopicLeasePollInterval {
					t.Fatal("outcomes waited for an unrelated owner")
				}
			}
			blob, err := json.Marshal(*records)
			if err != nil {
				t.Fatal(err)
			}
			for _, owner := range owners {
				if bytes.Contains(blob, []byte(owner)) {
					t.Fatal("transaction record disclosed owner text")
				}
			}
		})
	}
}

func TestTopicEmbedOutcomes_HeldAffectedOwnerWaitsOrCancelsWholeBatch(t *testing.T) {
	for _, cancelWait := range []bool{false, true} {
		t.Run(fmt.Sprintf("cancel=%t", cancelWait), func(t *testing.T) {
			s, _, clock := tpOpenTimed(t)
			model := testkit.UpgradeFakeModelIDAlpha
			teModel(t, s, model)
			for _, owner := range []string{tpOwnerA, tpOwnerB} {
				tpDistinct(t, s, owner, tpKeyOne, testkit.TopicEmbedSingle)
			}
			work := teWork(t, s, store.TopicValueReadBound)
			batch := []store.TopicEmbedOutcome{}
			for _, c := range work.Candidates {
				batch = append(batch, teOutcome(c, model, store.TopicEmbedSuccess))
			}
			a, topic := teStageAdd(t, s, tpOwnerB)
			ctx, cancel := context.WithTimeout(context.Background(), testkit.TopicPauseWaitDeadline)
			defer cancel()
			before := testkit.ReadTopicDataSnapshot(t, s)
			polls := 0
			clock.onSleep = func(_ context.Context, d time.Duration) {
				if d != store.TopicLeasePollInterval {
					return
				}
				polls++
				if !reflect.DeepEqual(testkit.ReadTopicDataSnapshot(t, s), before) {
					t.Error("held lease wait exposed partial outcomes or changed Topic state")
				}
				if cancelWait {
					cancel()
				} else if err := a.Release(context.Background()); err != nil {
					t.Error(err)
				}
			}
			records := teObserve(t, s, func(store.TopicTxStats) {})
			got, err := s.WriteTopicEmbedOutcomes(ctx, batch)
			if polls == 0 {
				t.Fatal("affected owner's held lease was bypassed")
			}
			if cancelWait {
				if !errors.Is(err, context.Canceled) || got.Applied != 0 || got.Discarded != 0 || !reflect.DeepEqual(testkit.ReadTopicDataSnapshot(t, s), before) {
					t.Fatalf("cancel did not preserve whole batch: applied=%d discarded=%d err=%v", got.Applied, got.Discarded, err)
				}
				if tlStageState(t, s.DB(), a.Lease().StageID()) != store.TopicStageStaging || tlKeyRows(t, s.DB(), topic) != 1 {
					t.Fatal("cancellation abandoned held stage")
				}
			} else if err != nil || got.Applied != len(batch) || got.Discarded != 0 || !got.Transaction.Committed {
				t.Fatalf("release did not resume whole batch: applied=%d discarded=%d err=%v", got.Applied, got.Discarded, err)
			}
			for _, r := range *records {
				if r.Kind == store.TopicTxWorker && !r.Committed && len(r.Statements) != 0 {
					t.Error("held owner allowed partial mixed transaction writes")
				}
			}
		})
	}
}

func TestTopicEmbedOutcomes_LeaseChangesBeforeCleanupAreRechecked(t *testing.T) {
	for _, change := range []string{"renewed", "published", "replaced"} {
		t.Run(change, func(t *testing.T) {
			s, _, clock := tpOpenTimed(t)
			model := testkit.UpgradeFakeModelIDAlpha
			teModel(t, s, model)
			seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicEmbedSingle)
			candidate := teWork(t, s, testkit.TopicEmbedSingle).Candidates[0]
			a, topic := teStageAdd(t, s, tpOwnerA)
			if state, err := s.ReadTopicLease(context.Background(), tpOwnerA); err != nil || state != store.TopicLeaseHeld {
				t.Fatal("initial lease is not held")
			}
			before := teRead(t, s, seed.ValueNumbers[0])
			// Advance only once the mixed attempt prepares its live-value read:
			// the lease changes after the initial held observation, under the
			// actual write lock, without a new production pause or a wall wait.
			expired := false
			tpAuthorizer(t, s, func(action sqlite3.AuthorizerActionCode, table, _, _, _ string) sqlite3.AuthorizerReturnCode {
				if !expired && action == sqlite3.AUTH_READ && table == "topic_values" {
					expired = true
					clock.Advance(s.TopicLeasePeriod())
				}
				return sqlite3.AUTH_OK
			})
			ctx, cancel := context.WithTimeout(context.Background(), testkit.TopicPauseWaitDeadline)
			defer cancel()
			polls, sweeps := 0, 0
			clock.onSleep = func(_ context.Context, d time.Duration) {
				if d == store.TopicLeasePollInterval {
					polls++
					if teRead(t, s, seed.ValueNumbers[0]) != before {
						t.Error("changed lease exposed a partial outcome")
					}
					cancel()
				}
			}
			changed := false
			current := a
			currentTopic := topic
			teObserve(t, s, func(r store.TopicTxStats) {
				if r.Kind == store.TopicTxLeaseSweep && r.Committed {
					sweeps++
					if r.BookkeepingRows(store.TopicBookTopic) != 0 || r.BookkeepingRows(store.TopicBookKey) != 0 || r.BookkeepingRows(store.TopicBookStage) != 0 || r.BookkeepingRows(store.TopicBookLease) != 0 {
						t.Error("cleanup abandoned a lease that changed after detection")
					}
				}
				if changed || r.Kind != store.TopicTxWorker || r.Committed || r.EarlyAttempt {
					return
				}
				changed = true
				if !expired || len(r.Statements) != 0 || tlStageState(t, s.DB(), a.Lease().StageID()) != store.TopicStageStaging {
					t.Error("expired mixed attempt did not roll back before cleanup")
				}
				switch change {
				case "renewed", "published":
					// Model another writer's durable renewal at this boundary.
					// The test controls persisted expiry, rather than weakening
					// RenewTopicLease's own expired-holder refusal.
					teExec(t, s, `UPDATE topic_owners SET lease_expires_ms=? WHERE owner_id=?`, clock.Now().Add(s.TopicLeasePeriod()).UnixMilli(), tpOwnerID(t, s, tpOwnerA))
					if change == "published" {
						if _, err := a.Publish(context.Background()); err != nil {
							t.Error(err)
						}
					}
				case "replaced":
					if err := a.Release(context.Background()); err != nil {
						t.Error(err)
					}
					current, currentTopic = teStageAdd(t, s, tpOwnerA)
				}
			})
			got, err := s.WriteTopicEmbedOutcomes(ctx, []store.TopicEmbedOutcome{teOutcome(candidate, model, store.TopicEmbedSuccess)})
			if !changed || !expired || sweeps != 1 {
				t.Fatalf("lease boundary not exercised: changed=%t expired=%t sweeps=%d", changed, expired, sweeps)
			}
			if change == "published" {
				if err != nil || got.Applied != 1 || got.Discarded != 0 || polls != 0 || tlStageState(t, s.DB(), a.Lease().StageID()) != store.TopicStagePublished || tlTopicState(t, s.DB(), topic) != "live" || tlKeyRows(t, s.DB(), topic) != 1 {
					t.Fatalf("publish was not preserved: applied=%d discarded=%d polls=%d err=%v", got.Applied, got.Discarded, polls, err)
				}
			} else {
				if !errors.Is(err, context.Canceled) || got.Applied != 0 || got.Discarded != 0 || polls == 0 || teRead(t, s, seed.ValueNumbers[0]) != before {
					t.Fatalf("changed held lease was bypassed: applied=%d discarded=%d polls=%d err=%v", got.Applied, got.Discarded, polls, err)
				}
				if tlStageState(t, s.DB(), current.Lease().StageID()) != store.TopicStageStaging || tlTopicState(t, s.DB(), currentTopic) != "staged" || tlKeyRows(t, s.DB(), currentTopic) != 1 {
					t.Fatal("cleanup changed the renewed/replacement stage")
				}
			}
		})
	}
}

func TestTopicEmbedOutcomes_CleanupRetryRechecksPreviouslyReadOwnersAndGuards(t *testing.T) {
	for _, kind := range []store.TopicEmbedOutcomeKind{store.TopicEmbedSuccess, store.TopicEmbedRefused, store.TopicEmbedChargedFailure} {
		for _, change := range []string{"removed", "key version", "model", "lease expired"} {
			t.Run(string(kind)+"/"+change, func(t *testing.T) {
				s, _, clock := tpOpenTimed(t)
				model := testkit.UpgradeFakeModelIDAlpha
				teModel(t, s, model)
				for _, owner := range []string{tpOwnerA, tpOwnerB} {
					tpDistinct(t, s, owner, tpKeyOne, testkit.TopicEmbedSingle)
				}
				work := teWork(t, s, store.TopicValueReadBound)
				batch := []store.TopicEmbedOutcome{}
				for _, c := range work.Candidates {
					batch = append(batch, teOutcome(c, model, kind))
				}
				_, _ = teStageAdd(t, s, tpOwnerB)
				clock.Advance(s.TopicLeasePeriod())
				before := teRead(t, s, batch[0].ValueNumber)
				changed, sweeps, fullAttempt := false, 0, false
				var newAdd *store.StagedTopicAdd
				var newTopic int64
				teObserve(t, s, func(r store.TopicTxStats) {
					if !changed && r.Kind == store.TopicTxWorker && !r.EarlyAttempt && !r.Committed {
						fullAttempt = r.ValueRowsRead == int64(len(batch)) && len(r.Statements) == 0
					}
					if r.Kind != store.TopicTxLeaseSweep || !r.Committed {
						return
					}
					sweeps++
					if changed {
						return
					}
					changed = true
					if !fullAttempt || teRead(t, s, batch[0].ValueNumber) != before {
						t.Error("first owner was not read and rolled back before second owner's cleanup")
					}
					switch change {
					case "removed":
						teExec(t, s, `UPDATE topic_values SET removed=1 WHERE value_number=?`, batch[0].ValueNumber)
					case "key version":
						number := tpInt(t, s.DB(), `SELECT topic_number FROM topics WHERE topic_id=?`, work.Candidates[0].TopicID)
						if _, _, err := s.TestOnlySeedTopicKeyVersion(context.Background(), tpOwnerA, number); err != nil {
							t.Error(err)
						}
					case "model":
						teModel(t, s, testkit.UpgradeFakeModelIDBeta)
					case "lease expired":
						// Owner A was free when its guard was read. It now takes
						// a staged add and expires before the whole batch retries.
						newAdd, newTopic = teStageAdd(t, s, tpOwnerA)
						clock.Advance(s.TopicLeasePeriod())
					}
				})
				got := teWrite(t, s, batch...)
				wantApplied, wantSweeps := len(batch)-1, 1
				if change == "model" {
					wantApplied = 0
				} else if change == "lease expired" {
					wantApplied, wantSweeps = len(batch), 2
				}
				if !changed || got.Applied != wantApplied || got.Discarded != len(batch)-wantApplied || sweeps != wantSweeps {
					t.Fatalf("retry did not recheck durable state: applied=%d discarded=%d sweeps=%d", got.Applied, got.Discarded, sweeps)
				}
				if change == "lease expired" {
					if tlStageState(t, s.DB(), newAdd.Lease().StageID()) != store.TopicStageAbandoned || tlTopicState(t, s.DB(), newTopic) != "deleted" || tlKeyRows(t, s.DB(), newTopic) != 0 {
						t.Fatal("retry ignored a previously free owner's newly expired lease")
					}
					tlWantNoLease(t, s, tpOwnerA)
				} else if teRead(t, s, batch[0].ValueNumber) != before {
					t.Fatal("retry applied a stale outcome to the previously read owner")
				}
				for i, out := range batch {
					_, vector := tpVector(t, s.DB(), store.TopicVectorKey(out.ValueNumber, model))
					want := kind == store.TopicEmbedSuccess && change != "model" && (i != 0 || change == "lease expired")
					if vector != want {
						t.Errorf("retry vector guard at row index %d", i)
					}
				}
			})
		}
	}
}

// Visible commit notification is coalesced, content-free and sent only after
// commit. Neither a rolled-back attempt nor background work is a write wake.
func TestTopicWriteNotifications(t *testing.T) {
	dir := t.TempDir()
	s, rec, _ := tpTimedIn(t, dir)
	ctx := context.Background()
	a, stopA := s.SubscribeTopicWrites()
	defer stopA()
	b, stopB := s.SubscribeTopicWrites()
	defer stopB()
	wantWake := func(ch <-chan struct{}) {
		t.Helper()
		select {
		case <-ch:
		default:
			t.Fatal("visible commit did not notify")
		}
	}
	noWake := func(ch <-chan struct{}) {
		t.Helper()
		select {
		case <-ch:
			t.Fatal("non-visible work notified")
		default:
		}
	}
	// More writes than channel capacity must finish without a reader.
	tpAdd(t, s, tpOwnerA, tpKeyOne, [][]byte{[]byte(testkit.TopicAddValueFirst)})
	tpAdd(t, s, tpOwnerB, tpKeyOne, [][]byte{[]byte(testkit.TopicAddValueSecond)})
	wantWake(a)
	wantWake(b)
	noWake(a)
	noWake(b)
	// The notification implies committed values can already be read by a
	// separate read-only connection.
	p, err := store.ReadTopicGetStateDir(ctx, dir, store.TopicGetQuery{Owner: tpOwnerA, FoldedKey: tpKeyOne.Folded, AfterPosition: -1, Limit: 1})
	if err != nil || len(p.Values) != 1 {
		t.Fatalf("notified before visibility: %+v %v", p, err)
	}
	_, err = tpBatch(ctx, s, store.TopicTxVisibleCommit, func(*store.TopicTx) error { noWake(a); noWake(b); return nil })
	if err != nil {
		t.Fatal(err)
	}
	wantWake(a)
	wantWake(b)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := s.AddTopicValues(canceled, tpAddReq(tpOwnerA, tpKeyOne, [][]byte{[]byte(testkit.TopicAddValueSecond)}), nil); err == nil {
		t.Fatal("canceled write succeeded")
	}
	noWake(a)
	noWake(b)
	stopA()
	stopA()
	tpAdd(t, s, tpOwnerA, tpKeyOne, [][]byte{[]byte(testkit.TopicAddValueSecond)})
	noWake(a)
	wantWake(b)
	_, err = tpBatch(ctx, s, store.TopicTxVisibleCommit, func(*store.TopicTx) error { return errors.New("rollback") })
	if err == nil {
		t.Fatal("rollback unexpectedly committed")
	}
	noWake(b)
	for _, kind := range []store.TopicTxKind{store.TopicTxCleanup, store.TopicTxWorker, store.TopicTxSeeding} {
		if _, err := tpBatch(ctx, s, kind, nil); err != nil {
			t.Fatal(err)
		}
		noWake(b)
	}
	if err := s.RecordTopicModelAtNormalStart(ctx, testkit.UpgradeFakeModelIDAlpha); err != nil {
		t.Fatal(err)
	}
	noWake(b)
	// Staging is private; only publication wakes subscribers.
	stage, err := s.BeginStagedTopicAdd(ctx, tpAddReq(tpOwnerB, tpKeyTwo, [][]byte{[]byte(testkit.TopicAddValueFirst)}))
	if err != nil {
		t.Fatal(err)
	}
	if err := stage.Check(ctx, func(store.TopicAddFacts) bool { return true }); err != nil {
		t.Fatal(err)
	}
	if err := stage.Stage(ctx); err != nil {
		t.Fatal(err)
	}
	noWake(b)
	if _, err := stage.Publish(ctx); err != nil {
		t.Fatal(err)
	}
	wantWake(b)
	testkit.CheckTopicTxUntagged(t, rec.Records())
}

func teBacklog(t *testing.T, s *store.Store, limit int) store.TopicEmbedWork {
	t.Helper()
	w, err := s.SelectTopicEmbedBacklog(context.Background(), limit)
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func TestTopicEmbedBacklog_SelectionByPhaseClassAndStoreClock(t *testing.T) {
	for _, phase := range []string{store.TopicPhaseSteady, store.TopicPhaseMessageUpgrade, store.TopicPhaseReembed} {
		t.Run(phase, func(t *testing.T) {
			s, rec, clock := tpOpenTimed(t)
			ctx := context.Background()
			a, b := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta
			teModel(t, s, a)
			seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicEmbedSmallPopulation)
			old := teWork(t, s, store.TopicValueReadBound)
			for _, i := range []int{0, 1, 2, 3, 7} {
				teWrite(t, s, teOutcome(old.Candidates[i], a, store.TopicEmbedSuccess))
			}
			teRefuse(t, s, a, seed.ValueNumbers[2], seed.ValueNumbers[3])
			if err := s.RecordTopicModelAtUpgradeStart(ctx, b); err != nil {
				t.Fatal(err)
			}
			teExec(t, s, `UPDATE topic_values SET retry_due_ms=? WHERE value_number=?`, clock.Now().UnixMilli(), seed.ValueNumbers[2])
			teExec(t, s, `UPDATE topic_values SET retry_due_ms=? WHERE value_number=?`, clock.Now().Add(time.Minute).UnixMilli(), seed.ValueNumbers[3])
			added := tpDistinct(t, s, tpOwnerB, tpKeyTwo, testkit.TopicEmbedSingle)
			// Already re-embedded members are excluded; a failed Topic-work row is not a member.
			if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerA, b, seed.ValueNumbers[1:2], tpVectorOf)); err != nil {
				t.Fatal(err)
			}
			current := teWork(t, s, store.TopicValueReadBound)
			for _, c := range current.Candidates {
				if c.ValueNumber == seed.ValueNumbers[6] {
					teRefuse(t, s, b, c.ValueNumber)
				}
			}
			teExec(t, s, `UPDATE topic_values SET removed=1 WHERE value_number=?`, seed.ValueNumbers[7])
			if phase == store.TopicPhaseReembed {
				if _, err := s.StartTopicReembedPhase(ctx, b); err != nil {
					t.Fatal(err)
				}
			}
			if phase == store.TopicPhaseSteady {
				if err := s.AbandonTopicModelUpgrade(ctx, b); err != nil {
					t.Fatal(err)
				}
			}
			for _, due := range []bool{false, true} {
				t.Run(fmt.Sprintf("retry due=%t", due), func(t *testing.T) {
					if due {
						clock.Advance(time.Minute)
					}
					want := []int64{}
					if phase == store.TopicPhaseReembed {
						want = append(want, seed.ValueNumbers[0], seed.ValueNumbers[2])
						if due {
							want = append(want, seed.ValueNumbers[3])
						}
					}
					for _, limit := range []int{testkit.TopicEmbedSingle, testkit.TopicEmbedSmallPopulation} {
						got := teBacklog(t, s, limit)
						n := min(limit, len(want))
						if !slices.Equal(teNumbers(got), want[:n]) {
							t.Fatalf("backlog %v want %v", teNumbers(got), want[:n])
						}
					}
					work := teNumbers(teWork(t, s, store.TopicValueReadBound))
					if phase != store.TopicPhaseSteady {
						for _, i := range []int{0, 1, 2, 3, 7} {
							if slices.Contains(work, seed.ValueNumbers[i]) {
								t.Fatalf("member leaked to Topic work: %v", work)
							}
						}
					}
					if !slices.Contains(work, added.ValueNumbers[0]) || !slices.Contains(work, seed.ValueNumbers[4]) || !slices.Contains(work, seed.ValueNumbers[5]) || (due && !slices.Contains(work, seed.ValueNumbers[6])) {
						t.Fatalf("Topic-work classes missing: %v", work)
					}
				})
			}
			if err := testkit.CheckTopicTxSpacing(rec.Records()); err != nil {
				t.Fatal(err)
			}
			for _, n := range []int{0, -1, store.TopicValueReadBound + 1} {
				if _, err := s.SelectTopicEmbedBacklog(ctx, n); err == nil {
					t.Fatal("invalid bound accepted")
				}
			}
		})
	}
}

func TestTopicEmbedBacklog_ModelOutcomeOrderAndOutcomesRetainMembership(t *testing.T) {
	s, _, clock := tpOpenTimed(t)
	ctx := context.Background()
	a, b, c := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta, testkit.UpgradeFakeModelIDGamma
	teModel(t, s, a)
	seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicEmbedSmallPopulation)
	old := teWork(t, s, store.TopicValueReadBound)
	for _, candidate := range old.Candidates {
		teWrite(t, s, teOutcome(candidate, a, store.TopicEmbedSuccess))
	}
	if err := s.RecordTopicModelAtUpgradeStart(ctx, b); err != nil {
		t.Fatal(err)
	}
	if err := s.RecordTopicModelAtUpgradeStart(ctx, c); err != nil {
		t.Fatal(err)
	}
	if _, err := s.StartTopicReembedPhase(ctx, c); err != nil {
		t.Fatal(err)
	}
	teExec(t, s, `UPDATE topic_values SET vector_model=?,first_outcome_phase=0 WHERE value_number=?`, b, seed.ValueNumbers[0])
	teExec(t, s, `UPDATE topic_values SET vector_model=NULL,vector_key_version=NULL WHERE value_number=?`, seed.ValueNumbers[2])
	teExec(t, s, `UPDATE topic_values SET first_outcome_phase=1 WHERE value_number=?`, seed.ValueNumbers[1])
	want := append([]int64{seed.ValueNumbers[2]}, seed.ValueNumbers[3:]...)
	want = append(want, seed.ValueNumbers[1])
	want = append(want, seed.ValueNumbers[0])
	if got := teNumbers(teBacklog(t, s, store.TopicValueReadBound)); !slices.Equal(got, want) {
		t.Fatalf("model/outcome order %v want %v", got, want)
	}
	for i, kind := range []store.TopicEmbedOutcomeKind{store.TopicEmbedSuccess, store.TopicEmbedRefused, store.TopicEmbedChargedFailure} {
		candidate := old.Candidates[i]
		before := teRead(t, s, candidate.ValueNumber)
		attempts := 1
		if kind == store.TopicEmbedChargedFailure {
			attempts = 3
		}
		for range attempts {
			teWrite(t, s, teOutcome(candidate, c, kind))
		}
		after := teRead(t, s, candidate.ValueNumber)
		if after.First != before.First || after.Latest.Int64 != tpInt(t, s.DB(), `SELECT phase_number FROM topic_embedding_state`) {
			t.Fatalf("membership/attempt changed: %+v -> %+v", before, after)
		}
	}
	clock.Advance(time.Minute)
	// Failed members rank after all backlog-state rows, earliest durable due
	// first even when their model/outcome tuple would rank the other way.
	teExec(t, s, `UPDATE topic_values SET retry_due_ms=? WHERE value_number=?`, clock.Now().UnixMilli(), seed.ValueNumbers[1])
	teExec(t, s, `UPDATE topic_values SET retry_due_ms=? WHERE value_number=?`, clock.Now().Add(-time.Millisecond).UnixMilli(), seed.ValueNumbers[2])
	want = append(slices.Clone(seed.ValueNumbers[3:]), seed.ValueNumbers[2], seed.ValueNumbers[1])
	if got := teNumbers(teBacklog(t, s, store.TopicValueReadBound)); !slices.Equal(got, want) {
		t.Fatalf("backlog and failed order %v want %v", got, want)
	}
}

func TestTopicReembedCheck_RemovedPrefixFindsBothBlockersAndNoBlocker(t *testing.T) {
	for _, blocker := range []string{"backlog", "failed older attempt", "all removed"} {
		t.Run(blocker, func(t *testing.T) {
			s, rec, _ := tpOpenTimed(t)
			ctx := context.Background()
			a, b := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta
			teModel(t, s, a)
			seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicEmbedPrefix)
			teExec(t, s, `UPDATE topic_values SET vector_model=?,vector_key_version=1,first_outcome_phase=0,latest_attempt_phase=0,removed=1`, a)
			if err := s.RecordTopicModelAtUpgradeStart(ctx, b); err != nil {
				t.Fatal(err)
			}
			last := seed.ValueNumbers[len(seed.ValueNumbers)-1]
			if blocker != "all removed" {
				teExec(t, s, `UPDATE topic_values SET removed=0 WHERE value_number=?`, last)
			}
			if blocker == "failed older attempt" {
				teExec(t, s, `UPDATE topic_values SET first_outcome_phase=NULL WHERE value_number=?`, last)
				teRefuse(t, s, b, last)
				teExec(t, s, `UPDATE topic_values SET retry_due_ms=? WHERE value_number=?`, testkit.TopicStoreClockBase.Add(time.Hour).UnixMilli(), last)
			}
			if _, err := s.StartTopicReembedPhase(ctx, b); err != nil {
				t.Fatal(err)
			}
			if blocker == "failed older attempt" {
				state, err := s.ReadTopicEmbeddingState(ctx)
				if err != nil {
					t.Fatal(err)
				}
				row := teRead(t, s, last)
				if !row.Failed || !row.First.Valid || state.UpgradeStartNumber == nil || row.First.Int64 < *state.UpgradeStartNumber || !row.Latest.Valid || row.Latest.Int64 >= state.PhaseNumber {
					t.Fatalf("premise: want a failed nonmember with an older attempt: row=%+v state=%+v", row, state)
				}
			}
			before := len(rec.Records())
			start := time.Now()
			got, err := s.CheckTopicReembedPhase(ctx)
			elapsed := time.Since(start)
			if err != nil {
				t.Fatal(err)
			}
			if !got.InPhase || got.Holds != (blocker == "all removed") {
				t.Fatalf("check %+v", got)
			}
			records := rec.Records()[before:]
			if len(records) != 1 || records[0].Kind != store.TopicTxPhaseCheck || records[0].ValueRowsRead != int64(len(seed.ValueNumbers)) {
				t.Fatalf("actual reads %+v", records)
			}
			if err := testkit.CheckTopicTxAll(records); err != nil {
				t.Fatal(err)
			}
			// Explicit User-required regression, using the existing generous performance allowance.
			if elapsed > testkit.TopicEmbedPerformanceBound {
				t.Fatalf("phase check took %s, bound %s", elapsed, testkit.TopicEmbedPerformanceBound)
			}
			t.Logf("%s owner entries=%d phase check elapsed=%s bound=%s", blocker, records[0].ValueRowsRead, elapsed, testkit.TopicEmbedPerformanceBound)
		})
	}
}

func TestTopicReembedCheck_OneSnapshotOwnerCountsWriterAndLeaseIndependence(t *testing.T) {
	dir := t.TempDir()
	s, _, clock := tpTimedIn(t, dir)
	other, _ := tpOpenIn(t, dir)
	ctx, cancel := context.WithTimeout(context.Background(), testkit.TopicPauseWaitDeadline)
	defer cancel()
	a, b := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta
	teModel(t, s, a)
	sa := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicEmbedSmallPopulation)
	sb := tpDistinct(t, s, tpOwnerB, tpKeyTwo, testkit.TopicEmbedSingle)
	teExec(t, s, `UPDATE topic_values SET removed=1,vector_model=?,vector_key_version=1,first_outcome_phase=0`, a)
	if err := s.RecordTopicModelAtUpgradeStart(ctx, b); err != nil {
		t.Fatal(err)
	}
	if _, err := s.StartTopicReembedPhase(ctx, b); err != nil {
		t.Fatal(err)
	}
	_ = tlTake(t, s, tpOwnerA, store.TopicStageAdd)
	holder, expiry := tlLeaseRow(t, s, tpOwnerA)
	// Preserve a real previous batch end, including when a stale end must
	// wait for its spacing before discovering that the guard no longer matches.
	if _, err := tpBatch(ctx, s, store.TopicTxWorker, nil); err != nil {
		t.Fatal(err)
	}
	spacing := tpSpacingMS(t, s.DB())
	waits := len(clock.Waits())
	var records []store.TopicTxStats
	wrote := false
	s.SetTopicTxObserver(func(r store.TopicTxStats) {
		records = append(records, r)
		if r.Kind == store.TopicTxPhaseCheck && !wrote {
			wrote = true
			teExec(t, other, `UPDATE topic_values SET removed=0 WHERE value_number=?`, sb.ValueNumbers[0])
			if err := other.RecordTopicModelAtUpgradeStart(ctx, testkit.UpgradeFakeModelIDGamma); err != nil {
				t.Error(err)
			}
		}
	})
	defer s.SetTopicTxObserver(nil)
	got, err := s.CheckTopicReembedPhase(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !wrote || !got.Holds || len(records) != 2 || records[0].ValueRowsRead != int64(len(sa.ValueNumbers)) || records[1].ValueRowsRead != int64(len(sb.ValueNumbers)) {
		t.Fatalf("snapshot %+v records %+v writer=%t", got, records, wrote)
	}
	if err := testkit.CheckTopicTxAll(records); err != nil {
		t.Fatal(err)
	}
	h, e := tlLeaseRow(t, s, tpOwnerA)
	if h != holder || e != expiry || tpSpacingMS(t, s.DB()) != spacing || len(clock.Waits()) != waits {
		t.Fatal("check changed lease or spacing")
	}
	if _, err := tpBatch(ctx, s, store.TopicTxPhaseCheck, nil); err == nil {
		t.Fatal("read-only kind accepted by write runner")
	}
	// A stale successful check cannot end the superseding message upgrade.
	state := testkit.TopicEmbeddingSnapshot(t, dir)
	if state.Phase != store.TopicPhaseMessageUpgrade || state.CurrentModel != testkit.UpgradeFakeModelIDGamma {
		t.Fatalf("superseded state %+v", state)
	}
	for _, tc := range []struct {
		name         string
		number       int64
		startReembed bool
	}{
		{"superseded check", got.PhaseNumber, false},
		{"phase mismatch with matching number", state.PhaseNumber, false},
		{"number mismatch in reembed phase", got.PhaseNumber, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.startReembed {
				if changed, err := s.StartTopicReembedPhase(ctx, state.CurrentModel); err != nil || !changed {
					t.Fatalf("superseding phase start changed=%t err=%v", changed, err)
				}
			}
			before := testkit.TopicEmbeddingSnapshot(t, dir)
			data := testkit.ReadTopicDataSnapshot(t, s)
			spacing := tpSpacingMS(t, s.DB())
			start := len(records)
			if acted, err := s.EndTopicReembedPhase(ctx, tc.number); err != nil || acted {
				t.Fatalf("stale check acted=%t err=%v", acted, err)
			}
			if after := testkit.TopicEmbeddingSnapshot(t, dir); !reflect.DeepEqual(after, before) {
				t.Errorf("stale end changed full state: %+v -> %+v", before, after)
			}
			if after := tpSpacingMS(t, s.DB()); after != spacing {
				t.Errorf("stale end advanced durable spacing: %d -> %d", spacing, after)
			}
			if !reflect.DeepEqual(testkit.ReadTopicDataSnapshot(t, s), data) {
				t.Error("stale end changed Topic data, lease or spacing")
			}
			attempts := records[start:]
			if len(attempts) == 0 || attempts[len(attempts)-1].EarlyAttempt {
				t.Fatalf("guarded end did not run: %+v", attempts)
			}
			for _, r := range attempts {
				if r.Kind != store.TopicTxPhaseEnd || r.Committed || !r.SpacingEnd.IsZero() || r.BookkeepingRows(store.TopicBookBatchSpacing) != 0 {
					t.Errorf("stale end committed or recorded spacing: %+v", r)
				}
			}
			testkit.CheckTopicTxUntagged(t, attempts)
		})
	}
}

// The class table is the independent phase partition oracle; vec0 presence
// is deliberately different from the recorded model on one member.
func TestTopicStatus_ReembedPhasePartition(t *testing.T) {
	dir := t.TempDir()
	s, rec, clock := tpTimedIn(t, dir)
	ctx := context.Background()
	a, b := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta
	if got := tstAdmin(t, s); got.ReembedPhase != nil {
		t.Fatal("phase progress without a current model")
	}
	teModel(t, s, a)
	type phaseClass struct {
		name                                                   string
		owner                                                  string
		backlog, current, unrecorded, failed, oldKeys, removed bool
	}
	classes := []phaseClass{
		{name: "old recorded", owner: tpOwnerA, backlog: true},
		{name: "current recorded", owner: tpOwnerA, backlog: true, current: true},
		{name: "current unrecorded", owner: tpOwnerA, backlog: true, unrecorded: true},
		{name: "failed old", owner: tpOwnerA, backlog: true, failed: true},
		{name: "failed current", owner: tpOwnerA, backlog: true, current: true, failed: true},
		{name: "retry success", owner: tpOwnerB, backlog: true, failed: true},
		{name: "current old keys", owner: tpOwnerB, backlog: true, current: true, oldKeys: true},
		{name: "work pending", owner: tpOwnerB},
		{name: "work embedded", owner: tpOwnerB, current: true},
		{name: "work failed", owner: tpOwnerB, failed: true},
		{name: "removed awaiting", owner: tpOwnerB, backlog: true, removed: true},
		{name: "removed failed current", owner: tpOwnerB, backlog: true, current: true, failed: true, removed: true},
	}
	type member struct {
		phaseClass
		number    int64
		candidate store.TopicEmbedCandidate
	}
	rows := []member{}
	for i, c := range classes {
		key := tpKeyOne
		if c.oldKeys {
			key = tpKeyTwo
		}
		seed := tpSeed(t, s, c.owner, key, []store.TopicSeedValue{{Bytes: testkit.TopicStoreBulkValues(len(classes))[i]}})
		rows = append(rows, member{phaseClass: c, number: seed.ValueNumbers[0]})
	}
	old := teWork(t, s, store.TopicValueReadBound)
	for i := range rows {
		for _, c := range old.Candidates {
			if c.ValueNumber == rows[i].number {
				rows[i].candidate = c
				if rows[i].backlog {
					teWrite(t, s, teOutcome(c, a, store.TopicEmbedSuccess))
				}
				break
			}
		}
	}
	checkAbsent := func(label string) {
		t.Helper()
		if got := tstAdmin(t, s); got.ReembedPhase != nil {
			t.Fatalf("%s: unexpected phase %+v", label, got)
		}
	}
	checkAbsent("steady")
	if err := s.RecordTopicModelAtUpgradeStart(ctx, b); err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		if r.current {
			if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(r.owner, b, []int64{r.number}, tpVectorOf)); err != nil {
				t.Fatal(err)
			}
		}
		if r.unrecorded {
			if _, err := s.TestOnlySeedUnrecordedTopicVectors(ctx, tpVectorSeed(r.owner, b, []int64{r.number}, tpVectorOf)); err != nil {
				t.Fatal(err)
			}
		}
		if r.failed {
			teWrite(t, s, teOutcome(r.candidate, b, store.TopicEmbedRefused))
		}
		if r.oldKeys {
			if _, _, err := s.TestOnlySeedTopicKeyVersion(ctx, r.owner, tpInt(t, s.DB(), `SELECT topic_number FROM topics WHERE topic_id=?`, tpTopicID(t, s, r.owner, tpKeyTwo))); err != nil {
				t.Fatal(err)
			}
		}
		if r.removed {
			teExec(t, s, `UPDATE topic_values SET removed=1,collapsed=1 WHERE value_number=?`, r.number)
		}
	}
	checkAbsent("message upgrade")
	if ok, err := s.StartTopicReembedPhase(ctx, b); err != nil || !ok {
		t.Fatalf("start phase %t %v", ok, err)
	}
	check := func() store.TopicAdminStatus {
		t.Helper()
		want := store.TopicAdminStatus{ReembedPhase: &store.TopicReembedPhaseStatus{}}
		var liveBacklog, failedBacklog int64
		for _, r := range rows {
			if r.removed {
				continue
			}
			if r.failed {
				want.Failed++
				if r.backlog {
					liveBacklog++
					failedBacklog++
				}
				continue
			}
			if r.backlog {
				liveBacklog++
				if r.current {
					want.ReembedPhase.ReEmbedded++
				} else {
					want.ReembedPhase.Awaiting++
				}
			} else if !r.current {
				want.Pending++
			}
			if r.current && r.oldKeys {
				want.AwaitingReembed++
			}
		}
		got := tstAdmin(t, s)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("partition got=%+v phase=%+v want=%+v phase=%+v", got, got.ReembedPhase, want, want.ReembedPhase)
		}
		if got.ReembedPhase.ReEmbedded+got.ReembedPhase.Awaiting+failedBacklog != liveBacklog {
			t.Fatal("phase partition does not equal live backlog")
		}
		var awaiting int64
		for _, owner := range []string{tpOwnerA, tpOwnerB} {
			st, err := s.ReadTopicOwnerStatus(ctx, owner)
			if err != nil {
				t.Fatal(err)
			}
			awaiting += st.AwaitingReembed
		}
		if awaiting != got.AwaitingReembed {
			t.Fatal("admin old-key total differs from owner sum")
		}
		return got
	}
	before := check()
	// Public read-only API returns exact progress; cancellation yields no partial totals.
	ro, err := store.OpenReadOnly(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()
	if got, err := ro.ReadTopicAdminStatus(ctx); err != nil || !reflect.DeepEqual(got, before) {
		t.Fatalf("read-only counts %+v %v", got, err)
	}
	for _, expired := range []bool{false, true} {
		var c context.Context
		var cancel context.CancelFunc
		if expired {
			c, cancel = context.WithDeadline(ctx, time.Now().Add(-time.Second))
		} else {
			c, cancel = context.WithCancel(ctx)
			cancel()
		}
		got, err := ro.ReadTopicAdminStatus(c)
		cancel()
		if err == nil || !reflect.DeepEqual(got, store.TopicAdminStatus{}) {
			t.Fatalf("cancelled/expired counts %+v %v", got, err)
		}
	}
	clock.Advance(time.Minute)
	for i := range rows {
		if rows[i].name == "retry success" {
			teWrite(t, s, teOutcome(rows[i].candidate, b, store.TopicEmbedSuccess))
			rows[i].failed = false
			rows[i].current = true
		}
	}
	complete := check()
	// Removing vec0 cannot change a status count: recorded value rows alone
	// define the partition, including the deliberately unrecorded B vector.
	teExec(t, s, `DROP TABLE topic_vectors`)
	if got := tstAdmin(t, s); !reflect.DeepEqual(got, complete) {
		t.Fatalf("status read vector table: %+v / %+v", got, complete)
	}
	state, err := s.ReadTopicEmbeddingState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := s.EndTopicReembedPhase(ctx, state.PhaseNumber); err != nil || !ok {
		t.Fatalf("end phase %t %v", ok, err)
	}
	checkAbsent("phase ended")
	if got := tstAdmin(t, s); got.Failed != before.Failed-1 {
		t.Fatalf("phase end changed remaining failures %+v", got)
	}
	testkit.CheckTopicTxUntagged(t, rec.Records())
}

// ---------------------------------------------------------------------
// Vector-space batches and churn. Raw dependency layout/copy pins
// are in vec_test.go; background scheduling belongs to the worker tests.
// ---------------------------------------------------------------------

// TestTopicVectorSlots_InsertAndChunkEnd pins the release dataset's placement
// premise. Each Topic fits the reader's bound even when a whole chunk does not.
func TestTopicVectorSlots_InsertAndChunkEnd(t *testing.T) {
	dir := t.TempDir()
	s, _ := tpOpenIn(t, dir)
	ctx := context.Background()
	model := testkit.UpgradeFakeModelIDAlpha
	var chunk int64
	inserted := 0
	seedBlock := func(index, count int) []store.TopicVectorSlot {
		t.Helper()
		written := testkit.TopicAliasKeys(store.TopicInlineVectorLimit)[index]
		key := store.TopicSeedKey{Written: written, Folded: written}
		seed := tpDistinct(t, s, tpOwnerA, key, count)
		tpvSeed(t, s, tpOwnerA, model, seed.ValueNumbers, false)
		number := tpInt(t, s.DB(), `SELECT topic_number FROM topics WHERE topic_id=?`, tpTopicID(t, s, tpOwnerA, key))
		got, err := store.TestOnlyTopicVectorSlotsFromDir(ctx, dir, tpOwnerA, number, model)
		if err != nil || len(got) != count {
			t.Fatalf("slot block %d: count=%d want=%d err=%v", index, len(got), count, err)
		}
		for i, slot := range got {
			offset := int64((inserted + i) % store.TopicChunkSlots)
			if chunk == 0 {
				chunk = slot.ChunkID
			}
			if inserted+i == store.TopicChunkSlots {
				if slot.ChunkID <= chunk {
					t.Fatalf("full chunk was reused: old=%d new=%d", chunk, slot.ChunkID)
				}
				chunk = slot.ChunkID
			}
			if slot.ChunkID != chunk || slot.Offset != offset {
				t.Errorf("insert %d: slot=%+v want chunk=%d offset=%d", inserted+i, slot, chunk, offset)
			}
		}
		inserted += count
		return got
	}
	// Two filler Topics keep each read under its bound. The target block
	// occupies exactly the final inline-delete-limit slots of the chunk.
	filler := store.TopicChunkSlots - store.TopicInlineVectorLimit
	first := min(filler, store.TopicValueReadBound/2)
	seedBlock(0, first)
	seedBlock(1, filler-first)
	end := seedBlock(2, store.TopicInlineVectorLimit)
	if end[0].Offset != store.TopicChunkSlots-store.TopicInlineVectorLimit || end[len(end)-1].Offset != store.TopicChunkSlots-1 {
		t.Fatalf("inline target is not at chunk end: %+v", end)
	}
	seedBlock(3, testkit.TopicEmbedSingle)
}

func TestTopicVectorSlots_ReadOnlyIsolationAndMissing(t *testing.T) {
	dir := t.TempDir()
	s, _ := tpOpenIn(t, dir)
	ctx := context.Background()
	model := testkit.UpgradeFakeModelIDAlpha
	seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicEmbedSmallPopulation)
	// The physical model deliberately is not recorded on the value rows.
	if _, err := s.TestOnlySeedUnrecordedTopicVectors(ctx, tpVectorSeed(tpOwnerA, model, seed.ValueNumbers, tpVectorOf)); err != nil {
		t.Fatal(err)
	}
	number := tpInt(t, s.DB(), `SELECT topic_number FROM topics WHERE topic_id=?`, tpTopicID(t, s, tpOwnerA, tpKeyOne))
	read := func(owner, model string, number int64, want int) {
		t.Helper()
		c, cancel := context.WithTimeout(ctx, testkit.ProbeBackstopTimeout)
		defer cancel()
		got, err := store.TestOnlyTopicVectorSlotsFromDir(c, dir, owner, number, model)
		if err != nil || len(got) != want {
			t.Fatalf("slot read count=%d want=%d err=%v", len(got), want, err)
		}
	}
	read(tpOwnerA, model, number, len(seed.ValueNumbers))
	for _, tc := range []struct {
		owner, model string
		number       int64
	}{
		{tpOwnerB, model, number}, {tpOwnerA, testkit.UpgradeFakeModelIDBeta, number}, {tpOwnerA, model, number + 1},
	} {
		read(tc.owner, tc.model, tc.number, 0)
	}
	release := testkit.HoldStoreWriteLock(t, dir)
	read(tpOwnerA, model, number, len(seed.ValueNumbers))
	release()
	// Commit a writer while the original Store remains open, then observe its
	// new layout through a separate read-only connection.
	tpvDeleteVectors(t, s, seed.ValueNumbers[:testkit.TopicEmbedSingle], model)
	read(tpOwnerA, model, number, len(seed.ValueNumbers)-testkit.TopicEmbedSingle)
	missing := filepath.Join(t.TempDir(), "absent-state")
	got, err := store.TestOnlyTopicVectorSlotsFromDir(ctx, missing, tpOwnerA, number, model)
	if err != nil || len(got) != 0 {
		t.Fatalf("missing directory read: slots=%v err=%v", got, err)
	}
	if _, err := os.Stat(missing); !os.IsNotExist(err) {
		t.Fatalf("missing directory was created: %v", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if got, err := store.TestOnlyTopicVectorSlotsFromDir(cancelled, dir, tpOwnerA, number, model); err == nil || len(got) != 0 {
		t.Fatalf("cancelled read returned partial slots: count=%d err=%v", len(got), err)
	}
}

func TestTopicVectorSlots_ReadBoundAndLiveness(t *testing.T) {
	dir := t.TempDir()
	s, _ := tpOpenIn(t, dir)
	ctx := context.Background()
	seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, store.TopicValueReadBound+1)
	model := testkit.UpgradeFakeModelIDAlpha
	tpvSeed(t, s, tpOwnerA, model, seed.ValueNumbers[:testkit.TopicEmbedSmallPopulation], false)
	number := tpInt(t, s.DB(), `SELECT topic_number FROM topics WHERE topic_id=?`, tpTopicID(t, s, tpOwnerA, tpKeyOne))
	if got, err := store.TestOnlyTopicVectorSlotsFromDir(ctx, dir, tpOwnerA, number, model); !errors.Is(err, store.ErrTopicReadBound) || len(got) != 0 {
		t.Fatalf("over-bound read count=%d err=%v", len(got), err)
	}
	// Removed rows neither consume the live read bound nor return slots.
	teExec(t, s, `UPDATE topic_values SET removed=1 WHERE value_number=?`, seed.ValueNumbers[0])
	got, err := store.TestOnlyTopicVectorSlotsFromDir(ctx, dir, tpOwnerA, number, model)
	if err != nil || len(got) != testkit.TopicEmbedSmallPopulation-1 {
		t.Fatalf("removed vector read count=%d err=%v", len(got), err)
	}
	teExec(t, s, `UPDATE topics SET state='deleted' WHERE topic_number=?`, number)
	if got, err := store.TestOnlyTopicVectorSlotsFromDir(ctx, dir, tpOwnerA, number, model); err != nil || len(got) != 0 {
		t.Fatalf("deleted Topic read count=%d err=%v", len(got), err)
	}
}

func TestTopicVectorSlots_DeferredMergeAndUnpublishedValues(t *testing.T) {
	dir := t.TempDir()
	s, _, _ := tpTimedIn(t, dir)
	ctx := context.Background()
	model := testkit.UpgradeFakeModelIDAlpha
	into := tpSeed(t, s, tpOwnerA, tpKeyOne, tpSeedValues([][]byte{[]byte(testkit.TopicAddValueFirst)}))
	from := tpDistinct(t, s, tpOwnerA, tpKeyTwo, store.TopicRowBudget+1)
	fromID := tpTopicID(t, s, tpOwnerA, tpKeyTwo)
	number := tpInt(t, s.DB(), `SELECT topic_number FROM topics WHERE topic_id=?`, tpTopicID(t, s, tpOwnerA, tpKeyOne))
	tpvSeed(t, s, tpOwnerA, model, append(slices.Clone(into.ValueNumbers), from.ValueNumbers...), false)
	m := tsmReady(t, s, tmReq())
	if _, err := m.Publish(ctx); err != nil {
		t.Fatal(err)
	}
	// The deferred source still physically owns its values. The target read
	// must include them through shared liveness/placement, not just topic_id.
	if tpInt(t, s.DB(), `SELECT count(*) FROM topic_values WHERE topic_id=?`, fromID) == 0 {
		t.Fatal("merge premise has no deferred source rows")
	}
	removed := len(into.ValueNumbers) + len(from.ValueNumbers) - store.TopicValueReadBound
	for _, n := range from.ValueNumbers[:removed] {
		teExec(t, s, `UPDATE topic_values SET removed=1 WHERE value_number=?`, n)
	}
	want := len(into.ValueNumbers) + len(from.ValueNumbers) - removed
	got, err := store.TestOnlyTopicVectorSlotsFromDir(ctx, dir, tpOwnerA, number, model)
	if err != nil || len(got) != want {
		t.Fatalf("deferred merge slots=%d want=%d err=%v", len(got), want, err)
	}
	staged := tsBegin(t, s, tpKeys3, [][]byte{[]byte(testkit.TopicAddValueThird)})
	tsReady(t, staged)
	stagedNumber := tpInt(t, s.DB(), `SELECT value_number FROM topic_values WHERE staged_by=?`, staged.Lease().StageID())
	if _, err := s.TestOnlySeedUnrecordedTopicVectors(ctx, tpVectorSeed(tpOwnerA, model, []int64{stagedNumber}, tpVectorOf)); err != nil {
		t.Fatal(err)
	}
	stagedTopic := tpInt(t, s.DB(), `SELECT topic_number FROM topics WHERE topic_id=?`, tpTopicID(t, s, tpOwnerA, tpKeys3))
	if got, err := store.TestOnlyTopicVectorSlotsFromDir(ctx, dir, tpOwnerA, stagedTopic, model); err != nil || len(got) != 0 {
		t.Fatalf("unpublished physical slots became live: count=%d err=%v", len(got), err)
	}
	if err := staged.Release(ctx); err != nil {
		t.Fatal(err)
	}
}

func tpvSnapshot(t *testing.T, s *store.Store, query string, args ...any) []byte {
	t.Helper()
	rows, err := s.DB().Query(query, args...)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		t.Fatal(err)
	}
	var all [][]any
	for rows.Next() {
		values := make([]any, len(columns))
		ptrs := make([]any, len(columns))
		for i := range values {
			ptrs[i] = &values[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		all = append(all, values)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(all)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func tpvVectors(t *testing.T, s *store.Store) []byte {
	t.Helper()
	return tpvSnapshot(t, s, `SELECT vector_key,owner,model_id,embedding FROM topic_vectors ORDER BY vector_key`)
}

func tpvSeed(t *testing.T, s *store.Store, owner, model string, nums []int64, replace bool) {
	t.Helper()
	var err error
	if replace {
		_, err = s.TestOnlyReseedTopicVectors(context.Background(), tpVectorSeed(owner, model, nums, tpVectorOf))
	} else {
		_, err = s.TestOnlySeedTopicVectors(context.Background(), tpVectorSeed(owner, model, nums, tpVectorOf))
	}
	if err != nil {
		t.Fatal(err)
	}
}

func tpvDeleteVectors(t *testing.T, s *store.Store, nums []int64, model string) {
	t.Helper()
	for len(nums) > 0 {
		n := min(len(nums), store.TopicVectorCap)
		if _, _, err := tpDelete(t, s, tpKeys(nums[:n], model)); err != nil {
			t.Fatal(err)
		}
		nums = nums[n:]
	}
}

// tpvDrain's bound follows the original slots, move ceiling and chunks.
// Rediscovery after every batch exercises the public snapshot/batch contract.
func tpvDrain(t *testing.T, s *store.Store, dir string, after func(store.TopicVectorSpaceCandidate, store.TopicVectorSpaceResult)) {
	t.Helper()
	ctx := context.Background()
	initial := testkit.TopicVectorPartitions(t, dir, "")
	bound := 1
	for _, p := range initial {
		bound += int((p.Slots/store.TopicCompactionBatchLimit + p.Chunks + 1) * (p.Chunks + 1))
	}
	for range bound {
		candidates, err := s.DiscoverTopicVectorSpace(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(candidates) == 0 {
			if testkit.TopicVectorSpaceOutstanding(t, dir, "") {
				t.Fatalf("discovery missed work: %+v", testkit.TopicVectorPartitions(t, dir, ""))
			}
			if err := testkit.CheckTopicChunkBound(testkit.TopicVectorPartitions(t, dir, "")); err != nil {
				t.Fatal(err)
			}
			return
		}
		c := candidates[0]
		newest := tpInt(t, s.DB(), `SELECT max(chunk_id) FROM topic_vectors_chunks WHERE partition00 IS (SELECT partition00 FROM topic_vectors_chunks WHERE chunk_id=?) AND partition01 IS (SELECT partition01 FROM topic_vectors_chunks WHERE chunk_id=?)`, c.ChunkID, c.ChunkID)
		var before store.TopicVectorPartitionState
		for _, p := range testkit.TopicVectorPartitions(t, dir, "") {
			if p.NewestChunkID == newest {
				before = p
			}
		}
		var r store.TopicVectorSpaceResult
		if c.Kind == store.TopicTxChunkDeletion {
			r, err = s.RunTopicChunkDeletion(ctx, c)
		} else {
			r, err = s.RunTopicCompactionBatch(ctx, c)
		}
		if err != nil {
			t.Fatal(err)
		}
		if r.Outcome != store.TopicVectorSpaceApplied || !r.Stats.Committed {
			t.Fatalf("fresh candidate not applied: %+v %+v", c, r)
		}
		if c.Kind == store.TopicTxChunkDeletion {
			if len(r.Stats.ChunkDeletes) != 1 || r.Stats.BudgetRows() != 2 || r.Stats.Rows(store.TopicTableVectors) != 2 {
				t.Fatalf("chunk deletion must count its two shadow rows: %+v", r)
			}
			f := r.Stats.ChunkDeletes[0]
			if f.ChunkID != c.ChunkID || f.ValidSlots != 0 || f.NewestChunkID == f.ChunkID || f.NewestChunkID != before.NewestChunkID {
				t.Fatalf("incorrect deletion facts: %+v", f)
			}
		} else {
			if r.Moved <= 0 || r.Moved > store.TopicCompactionBatchLimit || r.Stats.VectorsRemoved != r.Moved || r.Stats.BudgetRows() != 2*r.Moved || r.Stats.Compaction == nil {
				t.Fatalf("bounded point rewrites: %+v", r)
			}
			if r.Stats.Compaction.PartitionSlots != before.Slots || r.Stats.Compaction.PartitionValidVectors != before.ValidVectors {
				t.Fatalf("record facts differ from transaction's unchanged input state: record=%+v partition=%+v", r.Stats.Compaction, before)
			}
			for _, st := range r.Stats.Statements {
				if st.Table == store.TopicTableVectors && !((st.Kind == store.TopicStmtDelete && st.Form == store.TopicVectorPointDelete) || (st.Kind == store.TopicStmtInsert && st.Form == store.TopicVectorInsert)) {
					t.Fatalf("compaction used nonpoint vector form: %+v", st)
				}
			}
		}
		if after != nil {
			after(c, r)
		}
	}
	t.Fatalf("vector-space driver exceeded %d batches: initial=%+v final=%+v", bound, initial, testkit.TopicVectorPartitions(t, dir, ""))
}

func tpvRowCleanup(t *testing.T, s *store.Store, count int) {
	t.Helper()
	for range count + 1 {
		_, _, found := tcuStep(t, s)
		if !found {
			return
		}
	}
	t.Fatal("row cleanup exceeded population-derived bound")
}

func tpvRemoveThreeInFour(t *testing.T, s *store.Store, key store.TopicSeedKey, count int) {
	t.Helper()
	var remove [][]byte
	for i, v := range testkit.TopicStoreValues(count, testkit.TopicStoreValueMinSize) {
		if testkit.TopicVectorSpaceRemoveIndex(i) {
			remove = append(remove, v)
		}
	}
	r, _ := tsrReady(t, s, key, remove)
	if _, err := r.Publish(context.Background()); err != nil {
		t.Fatal(err)
	}
	tpvRowCleanup(t, s, count)
}

func TestTopicVectorSpace_CompactionRemovalPreservesEveryBatch(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s, rec, _ := tpTimedIn(t, dir)
	ctx := context.Background()
	model := testkit.UpgradeFakeModelIDAlpha
	teModel(t, s, model)
	count := testkit.TopicVectorSpaceSeveralChunks
	seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, count)
	tpvSeed(t, s, tpOwnerA, model, seed.ValueNumbers, false)
	companion := tpDistinct(t, s, tpOwnerA, tpKeyTwo, testkit.TopicSemanticShallowDepth)
	tpvSeed(t, s, tpOwnerA, model, companion.ValueNumbers, false)
	other := tpDistinct(t, s, tpOwnerB, tpKeyOne, testkit.TopicSemanticShallowDepth)
	tpvSeed(t, s, tpOwnerB, model, other.ValueNumbers, false)
	if _, err := s.TestOnlySeedUnrecordedTopicVectors(ctx, tpVectorSeed(tpOwnerB, testkit.UpgradeFakeModelIDBeta, other.ValueNumbers, tpVectorOf)); err != nil {
		t.Fatal(err)
	}
	tpvRemoveThreeInFour(t, s, tpKeyOne, count)
	before := testkit.TopicVectorPartitions(t, dir, tpOwnerA)
	if len(before) != 1 || !before[0].OverThreshold {
		t.Fatalf("removal fixture not over threshold: %+v", before)
	}
	survivors := append([]int64{}, companion.ValueNumbers...)
	for i, n := range seed.ValueNumbers {
		if !testkit.TopicVectorSpaceRemoveIndex(i) {
			survivors = append(survivors, n)
		}
	}
	vectors := tpvVectors(t, s)
	values := tpvSnapshot(t, s, `SELECT * FROM topic_values ORDER BY value_number`)
	partition := tpKNN(t, s, tpOwnerA, store.TopicSeedKey{}, tpVectorOf(seed.ValueNumbers[0]), testkit.TopicSemanticShallowDepth)
	within := tpKNN(t, s, tpOwnerA, tpKeyOne, tpVectorOf(seed.ValueNumbers[0]), testkit.TopicSemanticShallowDepth)
	crossIN := tpKNN(t, s, tpOwnerA, store.TopicSeedKey{}, tpVectorOf(seed.ValueNumbers[0]), testkit.TopicSemanticVecStatementLimit+1)
	if partition.Form != store.TopicKNNPartitionOnly || within.Form != store.TopicKNNInSet || crossIN.Form != store.TopicKNNInSet || len(crossIN.Hits) != len(survivors) || len(partition.Hits) == 0 || len(within.Hits) == 0 {
		t.Fatalf("both KNN forms must be nonvacuous: %+v %+v", partition, within)
	}
	batches, moves, deletions := 0, int64(0), 0
	tpvDrain(t, s, dir, func(c store.TopicVectorSpaceCandidate, r store.TopicVectorSpaceResult) {
		batches++
		moves += r.Moved
		if c.Kind == store.TopicTxChunkDeletion {
			deletions++
		}
		if !bytes.Equal(vectors, tpvVectors(t, s)) || !bytes.Equal(values, tpvSnapshot(t, s, `SELECT * FROM topic_values ORDER BY value_number`)) {
			t.Fatalf("batch %d changed vector bytes/key/partition or value records", batches)
		}
		if !reflect.DeepEqual(partition, tpKNN(t, s, tpOwnerA, store.TopicSeedKey{}, tpVectorOf(seed.ValueNumbers[0]), testkit.TopicSemanticShallowDepth)) || !reflect.DeepEqual(within, tpKNN(t, s, tpOwnerA, tpKeyOne, tpVectorOf(seed.ValueNumbers[0]), testkit.TopicSemanticShallowDepth)) || !reflect.DeepEqual(crossIN, tpKNN(t, s, tpOwnerA, store.TopicSeedKey{}, tpVectorOf(seed.ValueNumbers[0]), testkit.TopicSemanticVecStatementLimit+1)) {
			t.Fatalf("batch %d changed partition/IN-set/within-Topic KNN or distances", batches)
		}
		if r.Stats.Compaction != nil {
			facts := r.Stats.Compaction
			if facts.PartitionValidVectors != before[0].ValidVectors || facts.SourceChunkID != r.SourceChunkID || !store.TopicPartitionOverCompactionThreshold(facts.PartitionSlots, facts.PartitionValidVectors) {
				t.Fatalf("wrong transaction-local compaction facts: %+v", facts)
			}
		}
	})
	if moves == 0 || deletions == 0 {
		t.Fatalf("vacuous compaction moves=%d deletions=%d", moves, deletions)
	}
	testkit.CheckTopicTxUntagged(t, rec.Records())
}

func TestTopicVectorSpace_ReembedsAndFreedPageReuse(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s, rec, _ := tpTimedIn(t, dir)
	model := testkit.UpgradeFakeModelIDAlpha
	seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicVectorSpaceJustOverChunk)
	tpvSeed(t, s, tpOwnerA, model, seed.ValueNumbers, false)
	var priorPages, priorFreed int64
	for round := range testkit.TopicVectorSpaceReembedRounds {
		tpvSeed(t, s, tpOwnerA, model, seed.ValueNumbers, true)
		if round > 0 && (tpInt(t, s.DB(), `PRAGMA page_count`) != priorPages || tpInt(t, s.DB(), `PRAGMA freelist_count`) >= priorFreed) {
			t.Fatalf("reembed %d failed to reuse freed pages at unchanged page count", round+1)
		}
		parts := testkit.TopicVectorPartitions(t, dir, tpOwnerA)
		if len(parts) != 1 || store.TopicPartitionWithinChunkBound(parts[0].Chunks, parts[0].ValidVectors) {
			t.Fatalf("reembed %d failed over-bound premise: %+v", round+1, parts)
		}
		vectors := tpvVectors(t, s)
		pages := tpInt(t, s.DB(), `PRAGMA page_count`)
		free := tpInt(t, s.DB(), `PRAGMA freelist_count`)
		pageSize := tpInt(t, s.DB(), `PRAGMA page_size`)
		info, err := os.Stat(s.Path())
		if err != nil {
			t.Fatal(err)
		}
		tpvDrain(t, s, dir, nil)
		if !bytes.Equal(vectors, tpvVectors(t, s)) {
			t.Fatalf("reembed %d changed surviving bytes", round+1)
		}
		freed := tpInt(t, s.DB(), `PRAGMA freelist_count`)
		chunkPages := int64(store.TopicChunkSlots*store.EmbeddingDim*4) / pageSize
		if freed-free < chunkPages {
			t.Fatalf("reembed %d freelist rose %d pages, want at least chunk pages %d", round+1, freed-free, chunkPages)
		}
		if tpInt(t, s.DB(), `PRAGMA page_count`) != pages {
			t.Fatal("chunk deletion changed page count")
		}
		after, err := os.Stat(s.Path())
		if err != nil {
			t.Fatal(err)
		}
		if after.Size() < info.Size() {
			t.Fatal("cleanup shrank database without VACUUM")
		}
		priorPages, priorFreed = pages, freed
	}
	testkit.CheckTopicTxUntagged(t, rec.Records())
}

func TestTopicVectorSpace_EmptyOwnerAndObsoleteModel(t *testing.T) {
	for _, scenario := range []string{"owner", "model"} {
		t.Run(scenario, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			s, rec, _ := tpTimedIn(t, dir)
			ctx := context.Background()
			old, current := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta
			teModel(t, s, old)
			seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicVectorSpaceJustOverChunk)
			tpvSeed(t, s, tpOwnerA, old, seed.ValueNumbers, false)
			other := tpDistinct(t, s, tpOwnerB, tpKeyOne, testkit.TopicSemanticShallowDepth)
			tpvSeed(t, s, tpOwnerB, current, other.ValueNumbers, false)
			if scenario == "owner" {
				trmDelete(t, s, tpOwnerA, tpKeyOne)
				tpvRowCleanup(t, s, len(seed.ValueNumbers))
			} else {
				teModel(t, s, current)
				tpvSeed(t, s, tpOwnerA, current, seed.ValueNumbers, false)
				for range len(seed.ValueNumbers) + 1 {
					r, err := s.RunTopicVectorDeletionBatch(ctx)
					if err != nil {
						t.Fatal(err)
					}
					if !r.DidWork || r.Ended {
						break
					}
				}
				if n := testkit.TopicVectorCount(t, dir, old); n != 0 {
					t.Fatalf("obsolete deletion pass left %d vectors", n)
				}
			}
			vectors := tpvVectors(t, s)
			protectedCurrent := slices.DeleteFunc(testkit.TopicVectorPartitions(t, dir, tpOwnerA), func(p store.TopicVectorPartitionState) bool { return p.Model != current })
			protected := testkit.TopicVectorPartitions(t, dir, tpOwnerB)
			tpvDrain(t, s, dir, nil)
			if !bytes.Equal(vectors, tpvVectors(t, s)) || !reflect.DeepEqual(protected, testkit.TopicVectorPartitions(t, dir, tpOwnerB)) {
				t.Fatal("empty partition cleanup changed surviving owner/model")
			}
			empty := testkit.TopicVectorPartitions(t, dir, tpOwnerA)
			if !reflect.DeepEqual(protectedCurrent, slices.DeleteFunc(slices.Clone(empty), func(p store.TopicVectorPartitionState) bool { return p.Model != current })) {
				t.Fatal("obsolete cleanup changed current-model chunk metadata")
			}
			if scenario == "model" {
				empty = slices.DeleteFunc(empty, func(p store.TopicVectorPartitionState) bool { return p.Model != old })
			}
			if err := testkit.CheckTopicChunkBound(empty, old); err != nil {
				t.Fatalf("%s: %v", scenario, err)
			}
			testkit.CheckTopicTxUntagged(t, rec.Records())
		})
	}
}

func TestTopicVectorSpace_DeletionRechecksAndReadonlyDiscovery(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s, rec, clock := tpTimedIn(t, dir)
	ctx := context.Background()
	model := testkit.UpgradeFakeModelIDAlpha
	seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicVectorSpaceSeveralChunks)
	tpvSeed(t, s, tpOwnerA, model, seed.ValueNumbers, false)
	tpvDeleteVectors(t, s, seed.ValueNumbers[:2*store.TopicChunkSlots], model)
	candidates, err := s.DiscoverTopicVectorSpace(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(candidates) != 2 {
		t.Fatalf("want two empty older chunks: %+v", candidates)
	}
	before := testkit.TopicVectorPartitions(t, dir, tpOwnerA)
	if len(before) != 1 || before[0].EmptyOlderChunks != int64(len(candidates)) {
		t.Fatalf("read/discovery disagree: %+v %+v", before, candidates)
	}
	for _, c := range candidates {
		r, err := s.RunTopicChunkDeletion(ctx, c)
		if err != nil || r.Outcome != store.TopicVectorSpaceApplied {
			t.Fatalf("delete %+v %v", r, err)
		}
		if r.Stats.BudgetRows() != 2 || len(r.Stats.ChunkDeletes) != 1 || r.Stats.ChunkDeletes[0].NewestChunkID != before[0].NewestChunkID {
			t.Fatalf("wrong deletion record %+v", r)
		}
		vectors, spacing := tpvVectors(t, s), tpSpacingMS(t, s.DB())
		clock.Advance(store.TopicBatchSpacing)
		again, err := s.RunTopicChunkDeletion(ctx, c)
		if err != nil || again.Outcome != store.TopicVectorSpaceNoLongerQualifies || again.Stats.Committed || tpSpacingMS(t, s.DB()) != spacing || !bytes.Equal(vectors, tpvVectors(t, s)) {
			t.Fatalf("stale deletion wrote data/spacing: %+v %v", again, err)
		}
	}
	// Refuse a nonempty older chunk and the newest even when empty.
	c := candidates[0]
	c.ChunkID = before[0].NewestChunkID - 1
	r, err := s.RunTopicChunkDeletion(ctx, c)
	if err != nil || r.Outcome != store.TopicVectorSpaceNoLongerQualifies {
		t.Fatalf("valid older chunk deleted: %+v %v", r, err)
	}
	tpvDeleteVectors(t, s, seed.ValueNumbers[2*store.TopicChunkSlots:], model)
	c.ChunkID = before[0].NewestChunkID
	r, err = s.RunTopicChunkDeletion(ctx, c)
	if err != nil || r.Outcome != store.TopicVectorSpaceNoLongerQualifies {
		t.Fatalf("empty newest deleted: %+v %v", r, err)
	}
	missing := filepath.Join(t.TempDir(), "missing")
	if testkit.TopicVectorSpaceOutstanding(t, missing, "") || len(testkit.TopicVectorPartitions(t, missing, "")) != 0 {
		t.Fatal("missing state is nonempty")
	}
	if _, err := os.Stat(missing); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("reader created missing state: %v", err)
	}
	testkit.HoldStoreWriteLock(t, dir)
	got, err := s.DiscoverTopicVectorSpace(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || !testkit.TopicVectorSpaceOutstanding(t, dir, tpOwnerA) {
		t.Fatalf("held-writer readonly discovery/read disagreed: %+v", got)
	}
	if len(testkit.TopicVectorPartitions(t, dir, tpOwnerB)) != 0 {
		t.Fatal("owner-restricted SQL leaked another owner's partition")
	}
	testkit.CheckTopicTxUntagged(t, rec.Records())
}

func TestTopicVectorSpace_ThresholdSparsestAndConcurrentChanges(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s, rec, clock := tpTimedIn(t, dir)
	ctx := context.Background()
	model := testkit.UpgradeFakeModelIDAlpha
	count := testkit.TopicVectorSpaceSeveralChunks
	seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, count)
	tpvSeed(t, s, tpOwnerA, model, seed.ValueNumbers, false)
	// Leave the first two older chunks equally sparse without an empty chunk.
	removed := make([]int64, 0, store.TopicChunkSlots)
	for i := 0; len(removed) < store.TopicChunkSlots+2; i += 2 {
		removed = append(removed, seed.ValueNumbers[i])
	}
	tpvDeleteVectors(t, s, removed, model)
	candidates, err := s.DiscoverTopicVectorSpace(ctx)
	if err != nil || len(candidates) != 1 || candidates[0].Kind != store.TopicTxCompaction {
		t.Fatalf("just-over discovery: %+v %v", candidates, err)
	}
	c := candidates[0]
	lowest := tpInt(t, s.DB(), `SELECT min(chunk_id) FROM topic_vectors_chunks`)
	if c.ChunkID != lowest {
		t.Fatalf("sparsest tie chose %d, want lowest %d", c.ChunkID, lowest)
	}
	before := tpvVectors(t, s)
	first, err := s.RunTopicCompactionBatch(ctx, c)
	if err != nil || first.Moved != store.TopicCompactionBatchLimit || first.SourceChunkID != lowest {
		t.Fatalf("tie batch %+v %v", first, err)
	}
	if !bytes.Equal(before, tpvVectors(t, s)) {
		t.Fatal("first compaction changed bytes")
	}
	// Change the sparse ordering after discovery. Delete and replace current
	// source keys; a later batch must neither resurrect nor revert them.
	var extra []int64
	for i := store.TopicChunkSlots + 1; len(extra) < store.TopicCompactionBatchLimit+1; i += 2 {
		extra = append(extra, seed.ValueNumbers[i])
	}
	tpvDeleteVectors(t, s, extra, model)
	removed = append(removed, extra...)
	replacement := seed.ValueNumbers[store.TopicChunkSlots+1+2*(store.TopicCompactionBatchLimit+1)]
	if _, err := s.TestOnlyReseedTopicVectors(ctx, tpVectorSeed(tpOwnerA, model, []int64{replacement}, func(n int64) []float32 { return testkit.TopicStoreVector(int(n) + count) })); err != nil {
		t.Fatal(err)
	}
	before = tpvVectors(t, s)
	records := tpvSnapshot(t, s, `SELECT * FROM topic_values ORDER BY value_number`)
	second, err := s.RunTopicCompactionBatch(ctx, c)
	if err != nil || second.SourceChunkID == first.SourceChunkID || second.SourceChunkID != lowest+1 {
		t.Fatalf("batch did not reselect actual sparsest source: %+v %v", second, err)
	}
	if !bytes.Equal(before, tpvVectors(t, s)) || !bytes.Equal(records, tpvSnapshot(t, s, `SELECT * FROM topic_values ORDER BY value_number`)) {
		t.Fatal("snapshot candidate resurrected deleted vector or reverted replacement")
	}
	// Restore exactly enough vectors to make slots == factor*valid+allowance.
	p := testkit.TopicVectorPartitions(t, dir, tpOwnerA)[0]
	target := int64(float64(p.Slots-store.TopicCompactionAllowance) / store.TopicCompactionFactor)
	restore := int(target - p.ValidVectors)
	tpvSeed(t, s, tpOwnerA, model, removed[:restore], false)
	p = testkit.TopicVectorPartitions(t, dir, tpOwnerA)[0]
	if p.OverThreshold || float64(p.Slots) != store.TopicCompactionFactor*float64(p.ValidVectors)+store.TopicCompactionAllowance {
		t.Fatalf("exact-threshold fixture: %+v", p)
	}
	before = tpvVectors(t, s)
	spacing := tpSpacingMS(t, s.DB())
	clock.Advance(store.TopicBatchSpacing)
	inactive, err := s.RunTopicCompactionBatch(ctx, c)
	if err != nil || inactive.Outcome != store.TopicVectorSpaceNoLongerQualifies || inactive.Stats.Committed || tpSpacingMS(t, s.DB()) != spacing || !bytes.Equal(before, tpvVectors(t, s)) {
		t.Fatalf("threshold candidate changed data/spacing: %+v %v", inactive, err)
	}
	candidates, err = s.DiscoverTopicVectorSpace(ctx)
	if err != nil || len(candidates) != 0 {
		t.Fatalf("at-threshold partition compacted: %+v %v", candidates, err)
	}
	tpvDeleteVectors(t, s, removed[:1], model)
	candidates, err = s.DiscoverTopicVectorSpace(ctx)
	if err != nil || len(candidates) != 1 || candidates[0].Kind != store.TopicTxCompaction {
		t.Fatalf("just-over threshold not discovered: %+v %v", candidates, err)
	}
	tpvDrain(t, s, dir, nil)
	testkit.CheckTopicTxUntagged(t, rec.Records())
}

func TestTopicVectorSpace_MessageShadowsRemainByteIdentical(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s, rec, _ := tpTimedIn(t, dir)
	ctx := context.Background()
	model := testkit.UpgradeFakeModelIDAlpha
	if err := s.SetActiveModelID(ctx, model); err != nil {
		t.Fatal(err)
	}
	count := testkit.TopicVectorSpaceJustOverChunk
	var ids []int64
	for i := range count {
		it, err := s.InsertItem(ctx, testkit.TopicVectorSpaceMessage(i))
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, it.ID)
		skipped, err := s.WriteEmbedding(ctx, store.Embedding{ID: it.ID, Kind: store.EmbeddingKindItem, Source: string(it.Source), Scope: it.Scope, Text: it.Text, ModelID: model, Vector: testkit.TopicStoreVector(i)})
		if err != nil || skipped {
			t.Fatalf("message vector write skipped=%t: %v", skipped, err)
		}
	}
	for i, id := range ids {
		if i < store.TopicChunkSlots || testkit.TopicVectorSpaceRemoveIndex(i) {
			if err := s.DeleteEmbedding(ctx, store.EmbeddingKindItem, id); err != nil {
				t.Fatal(err)
			}
		}
	}
	messageChunks := tpInt(t, s.DB(), `SELECT count(*) FROM embeddings_chunks`)
	messageVectors := tpInt(t, s.DB(), `SELECT count(*) FROM embeddings`)
	emptyOlder := tpInt(t, s.DB(), `SELECT count(*) FROM embeddings_chunks WHERE chunk_id<(SELECT max(chunk_id) FROM embeddings_chunks) AND validity=zeroblob(?)`, store.TopicChunkSlots/8)
	if emptyOlder == 0 || !store.TopicPartitionOverCompactionThreshold(messageChunks*store.TopicChunkSlots, messageVectors) {
		t.Fatal("message fixture lacks empty older and over-threshold state")
	}
	queries := []string{`SELECT row_key,source,scope,kind,model_id,embedding FROM embeddings ORDER BY row_key`, `SELECT * FROM embeddings_info ORDER BY key`, `SELECT * FROM embeddings_chunks ORDER BY chunk_id`, `SELECT * FROM embeddings_rowids ORDER BY rowid`, `SELECT _rowid_,rowid,vectors FROM embeddings_vector_chunks00 ORDER BY _rowid_`, `SELECT * FROM sqlite_sequence WHERE name LIKE 'embeddings_%' ORDER BY name`}
	var before [][]byte
	for _, q := range queries {
		before = append(before, tpvSnapshot(t, s, q))
	}
	seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicVectorSpaceJustOverChunk)
	tpvSeed(t, s, tpOwnerA, model, seed.ValueNumbers, false)
	tpvSeed(t, s, tpOwnerA, model, seed.ValueNumbers, true)
	if !testkit.TopicVectorSpaceOutstanding(t, dir, "") {
		t.Fatal("Topic cleanup fixture is vacuous")
	}
	tpvDrain(t, s, dir, nil)
	for i, q := range queries {
		if !bytes.Equal(before[i], tpvSnapshot(t, s, q)) {
			t.Fatalf("Topic cleanup changed message table/shadow bytes: %s", q)
		}
	}
	testkit.CheckTopicTxUntagged(t, rec.Records())
}

func tpvDefensive(t *testing.T, s *store.Store, enabled bool) {
	t.Helper()
	conn, err := s.DB().Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	err = conn.Raw(func(c any) error {
		_, err := c.(sqlite3driver.Conn).Raw().Config(sqlite3.DBCONFIG_DEFENSIVE, enabled)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestTopicVectorSpace_FailuresRollbackAndHidePartitionText(t *testing.T) {
	for _, failure := range []string{"defensive deletion", "canonical key model mismatch"} {
		t.Run(failure, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			s, rec, _ := tpTimedIn(t, dir)
			ctx := context.Background()
			model := testkit.UpgradeFakeModelIDAlpha
			seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicVectorSpaceJustOverChunk)
			tpvSeed(t, s, tpOwnerA, model, seed.ValueNumbers, false)
			if failure == "defensive deletion" {
				tpvDeleteVectors(t, s, seed.ValueNumbers[:store.TopicChunkSlots], model)
			} else {
				tpvDeleteVectors(t, s, seed.ValueNumbers[1:store.TopicChunkSlots], model)
			}
			cs, err := s.DiscoverTopicVectorSpace(ctx)
			if err != nil || len(cs) != 1 {
				t.Fatalf("failure fixture %+v %v", cs, err)
			}
			if failure == "canonical key model mismatch" {
				if _, err := s.DB().Exec(`UPDATE topic_vectors_rowids SET id=? WHERE id=?`, store.TopicVectorKey(seed.ValueNumbers[0], testkit.UpgradeFakeModelIDBeta), store.TopicVectorKey(seed.ValueNumbers[0], model)); err != nil {
					t.Fatal(err)
				}
			}
			before := tpvSnapshot(t, s, `SELECT * FROM topic_vectors_chunks ORDER BY chunk_id`)
			blobs := tpvSnapshot(t, s, `SELECT _rowid_,rowid,vectors FROM topic_vectors_vector_chunks00 ORDER BY _rowid_`)
			mapping := tpvSnapshot(t, s, `SELECT * FROM topic_vectors_rowids ORDER BY rowid`)
			spacing := tpSpacingMS(t, s.DB())
			var r store.TopicVectorSpaceResult
			if failure == "defensive deletion" {
				tpvDefensive(t, s, true)
				r, err = s.RunTopicChunkDeletion(ctx, cs[0])
				tpvDefensive(t, s, false)
			} else {
				r, err = s.RunTopicCompactionBatch(ctx, cs[0])
			}
			if err == nil || r.Stats.Committed || !strings.Contains(err.Error(), "sqlite-vec v0.1.6") {
				t.Fatalf("failure not safely wrapped/rolled back: %+v %v", r, err)
			}
			if failure == "canonical key model mismatch" && !errors.Is(err, store.ErrTopicVectorSpaceInvariant) {
				t.Fatalf("wrong invariant error: %v", err)
			}
			for _, secret := range []string{tpOwnerA, model, testkit.UpgradeFakeModelIDBeta, store.TopicVectorKey(seed.ValueNumbers[0], model)} {
				if strings.Contains(err.Error(), secret) {
					t.Fatal("error leaked owner/model/key text")
				}
			}
			if tpSpacingMS(t, s.DB()) != spacing || !bytes.Equal(before, tpvSnapshot(t, s, `SELECT * FROM topic_vectors_chunks ORDER BY chunk_id`)) || !bytes.Equal(blobs, tpvSnapshot(t, s, `SELECT _rowid_,rowid,vectors FROM topic_vectors_vector_chunks00 ORDER BY _rowid_`)) || !bytes.Equal(mapping, tpvSnapshot(t, s, `SELECT * FROM topic_vectors_rowids ORDER BY rowid`)) {
				t.Fatal("failure changed source bytes/mapping/spacing")
			}
			testkit.CheckTopicTxUntagged(t, rec.Records())
		})
	}
}

func TestTopicVectorSpace_DiscoveryPrioritizesDeletionsAcrossPartitions(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s, rec, _ := tpTimedIn(t, dir)
	ctx := context.Background()
	a, b := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta
	one := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicVectorSpaceJustOverChunk)
	two := tpDistinct(t, s, tpOwnerB, tpKeyOne, testkit.TopicVectorSpaceJustOverChunk)
	tpvSeed(t, s, tpOwnerA, a, one.ValueNumbers, false)
	tpvSeed(t, s, tpOwnerB, a, two.ValueNumbers, false)
	if _, err := s.TestOnlySeedUnrecordedTopicVectors(ctx, tpVectorSeed(tpOwnerA, b, one.ValueNumbers, tpVectorOf)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.TestOnlySeedUnrecordedTopicVectors(ctx, tpVectorSeed(tpOwnerB, b, two.ValueNumbers[:1], tpVectorOf)); err != nil {
		t.Fatal(err)
	}
	tpvDeleteVectors(t, s, one.ValueNumbers[1:store.TopicChunkSlots], a)
	tpvDeleteVectors(t, s, two.ValueNumbers[:store.TopicChunkSlots], a)
	tpvDeleteVectors(t, s, one.ValueNumbers[:store.TopicChunkSlots], b)
	candidates, err := s.DiscoverTopicVectorSpace(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(candidates) != 3 || candidates[0].Kind != store.TopicTxChunkDeletion || candidates[1].Kind != store.TopicTxChunkDeletion || candidates[2].Kind != store.TopicTxCompaction {
		t.Fatalf("discovery must put two owners/models' deletions before compaction: %+v", candidates)
	}
	parts := testkit.TopicVectorPartitions(t, dir, "")
	if len(parts) != 4 {
		t.Fatalf("one partition per stored owner/model: %+v", parts)
	}
	empty, over := int64(0), 0
	for _, p := range parts {
		empty += p.EmptyOlderChunks
		if p.OverThreshold {
			over++
		}
		if p.Chunks == 1 && (p.OverThreshold || p.EmptyOlderChunks != 0) {
			t.Fatalf("one-chunk partition qualified: %+v", p)
		}
	}
	if empty != 2 || over != 3 {
		t.Fatalf("read/discovery classification disagrees: %+v", parts)
	}
	for _, c := range candidates {
		if c.Kind == store.TopicTxCompaction && tpInt(t, s.DB(), `SELECT count(*) FROM topic_vectors_rowids WHERE chunk_id=?`, c.ChunkID) == 0 {
			t.Fatal("compaction selected an empty source")
		}
	}
	tpvDrain(t, s, dir, nil)
	testkit.CheckTopicTxUntagged(t, rec.Records())
}

func TestTopicVectorSpace_OverflowSafePredicates(t *testing.T) {
	t.Parallel()
	inputs := []int64{-1, 0, 1, store.TopicChunkSlots - 1, store.TopicChunkSlots, store.TopicChunkSlots + 1, math.MaxInt64 / 2, math.MaxInt64 - 1, math.MaxInt64}
	product := func(a, b int64) *big.Int { return new(big.Int).Mul(big.NewInt(a), big.NewInt(b)) }
	for _, n := range inputs {
		for _, valid := range inputs {
			factor := int64(2 * store.TopicCompactionFactor)
			wantThreshold := n > store.TopicCompactionAllowance && valid >= 0 && product(n-store.TopicCompactionAllowance, 2).Cmp(product(valid, factor)) > 0
			wantBound := n >= 0 && valid >= 0 && (n <= 1 || product(n-1, 2*store.TopicChunkSlots).Cmp(product(valid, factor)) <= 0)
			if got := store.TopicPartitionOverCompactionThreshold(n, valid); got != wantThreshold {
				t.Errorf("threshold slots=%d valid=%d got %t want %t", n, valid, got, wantThreshold)
			}
			if got := store.TopicPartitionWithinChunkBound(n, valid); got != wantBound {
				t.Errorf("bound chunks=%d valid=%d got %t want %t", n, valid, got, wantBound)
			}
		}
	}
}

// Key changes share status membership, globally ordered versions and effective
// merge positions; selection stays read-only and charges every raw range entry.
func TestTopicEmbedWork_KeyChangesOrderMembershipAndCharges(t *testing.T) {
	s, rec, clock := tpOpenTimed(t)
	ctx := context.Background()
	model := testkit.UpgradeFakeModelIDAlpha
	teModel(t, s, model)
	a := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicEmbedSmallPopulation/2)
	b := tpDistinct(t, s, tpOwnerB, tpKeyOne, testkit.TopicEmbedSingle)
	all := teWork(t, s, store.TopicValueReadBound)
	for _, c := range all.Candidates {
		teWrite(t, s, teOutcome(c, model, store.TopicEmbedSuccess))
	}
	alias := func(owner string, k store.TopicSeedKey) {
		t.Helper()
		if _, err := s.AddTopicAliases(ctx, store.TopicAliasAddRequest{Owner: owner, FoldedKey: tpKeyOne.Folded, Aliases: []store.TopicAddKey{{Written: k.Written, Folded: k.Folded}}}, nil); err != nil {
			t.Fatal(err)
		}
	}
	alias(tpOwnerA, tpKeyTwo)
	alias(tpOwnerB, tpKeyTwo)
	check := func(want []int64) store.TopicEmbedWork {
		t.Helper()
		start := len(rec.Records())
		before := tpState(t, s.DB())
		work := teWork(t, s, store.TopicValueReadBound)
		if !slices.Equal(teNumbers(work), want) {
			t.Fatalf("key order %v want %v", teNumbers(work), want)
		}
		counts := tstAdmin(t, s)
		if counts.AwaitingReembed != int64(len(want)) || counts.Pending != 0 || counts.Failed != 0 {
			t.Fatalf("shared awaiting membership %+v", counts)
		}
		if tpState(t, s.DB()) != before {
			t.Fatal("selection mutated state")
		}
		var read int64
		for _, r := range rec.Records()[start:] {
			if r.Kind == store.TopicTxWorkerSelection {
				read += r.ValueRowsRead
			}
		}
		if read != int64(len(a.ValueNumbers)+len(b.ValueNumbers)) {
			t.Fatalf("disjoint raw entries=%d want %d", read, len(a.ValueNumbers)+len(b.ValueNumbers))
		}
		return work
	}
	check(append(slices.Clone(a.ValueNumbers), b.ValueNumbers...))
	alias(tpOwnerA, tpKeys3)
	work := check(append(slices.Clone(b.ValueNumbers), a.ValueNumbers...))
	// Subthreshold charges keep the old vector and immediate awaiting eligibility.
	c := work.Candidates[0]
	old := teRead(t, s, c.ValueNumber)
	for charge := int64(1); charge <= 3; charge++ {
		teWrite(t, s, teOutcome(c, model, store.TopicEmbedChargedFailure))
		got := teRead(t, s, c.ValueNumber)
		if got.Version != old.Version || got.Model != old.Model || got.Charges != charge {
			t.Fatalf("charge %d row %+v old %+v", charge, got, old)
		}
		selected := teNumbers(teWork(t, s, store.TopicValueReadBound))
		if charge < 3 {
			if got.Failed || !slices.Contains(selected, c.ValueNumber) {
				t.Fatalf("charge %d lost awaiting %+v", charge, got)
			}
		} else {
			if !got.Failed || got.Due.Int64 != clock.Now().Add(time.Minute).UnixMilli() || slices.Contains(selected, c.ValueNumber) {
				t.Fatalf("third charge %+v work %v", got, selected)
			}
		}
	}
	pending := tpDistinct(t, s, tpOwnerB, tpKeys3, testkit.TopicEmbedSingle)
	clock.Advance(time.Minute)
	got := teNumbers(teWork(t, s, store.TopicValueReadBound))
	if got[0] != pending.ValueNumbers[0] {
		t.Fatalf("pending does not precede awaiting: %v", got)
	}
	if got[len(got)-1] != c.ValueNumber {
		t.Fatalf("due failed precedes awaiting %v", got)
	}
}

func TestTopicEmbedWork_AwaitingMergePublishedAndOutstanding(t *testing.T) {
	for _, kind := range []string{"inline collapse", "staged publish", "outstanding move"} {
		t.Run(kind, func(t *testing.T) {
			s, _, _ := tpOpenTimed(t)
			ctx := context.Background()
			model := testkit.UpgradeFakeModelIDAlpha
			teModel(t, s, model)
			count := testkit.TopicEmbedSingle
			if kind == "outstanding move" {
				count = store.TopicInlineVectorLimit + 1
			}
			into, from, want := testkit.TopicMergeCollapseSet(count, testkit.TopicEmbedSingle)
			testkit.SeedTopicMergeValues(t, s, tpOwnerA, into, from)
			for _, c := range teWork(t, s, store.TopicValueReadBound).Candidates {
				teWrite(t, s, teOutcome(c, model, store.TopicEmbedSuccess))
			}
			if kind == "staged publish" {
				st, err := s.BeginStagedTopicMerge(ctx, tmReq())
				if err != nil {
					t.Fatal(err)
				}
				defer st.Release(ctx)
				if err := st.Check(ctx, nil); err != nil {
					t.Fatal(err)
				}
				if err := st.Stage(ctx); err != nil {
					t.Fatal(err)
				}
				if _, err := st.Publish(ctx); err != nil {
					t.Fatal(err)
				}
			} else {
				if _, err := s.MergeTopics(ctx, tmReq(), nil); err != nil {
					t.Fatal(err)
				}
			}
			work := teWork(t, s, store.TopicValueReadBound)
			if len(work.Candidates) != len(want) {
				t.Fatalf("live merge candidates %d want %d", len(work.Candidates), len(want))
			}
			var last int64 = -1
			for i, c := range work.Candidates {
				if !bytes.Equal(c.Bytes, want[i]) || c.TopicID != work.Candidates[0].TopicID || c.KeyVersion != work.Candidates[0].KeyVersion || !slices.Equal(c.Keys, []string{tpKeyOne.Written, tpKeyTwo.Written}) {
					t.Fatalf("merge effective candidate %d: %+v", i, c)
				}
				pos := tpInt(t, s.DB(), `SELECT v.position+CASE WHEN tp.state='merged' THEN tp.merge_offset ELSE 0 END FROM topic_values v JOIN topics tp ON tp.topic_id=v.topic_id WHERE v.value_number=?`, c.ValueNumber)
				if pos <= last {
					t.Fatal("effective positions reversed")
				}
				last = pos
			}
			counts := tstAdmin(t, s)
			if counts.AwaitingReembed != int64(len(want)) {
				t.Fatalf("collapsed/state mismatch %+v", counts)
			}
		})
	}
}

// A current-vector backlog member is ordinary awaiting work until it fails;
// the refusal keeps its vector, records this phase and moves retry to backlog.
func TestTopicEmbedWork_KeyChangeBacklogFailureAndNextPhase(t *testing.T) {
	s, _, clock := tpOpenTimed(t)
	ctx := context.Background()
	a, b := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta
	teModel(t, s, a)
	seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicEmbedSingle)
	c := teWork(t, s, 1).Candidates[0]
	teWrite(t, s, teOutcome(c, a, store.TopicEmbedSuccess))
	if err := s.RecordTopicModelAtUpgradeStart(ctx, b); err != nil {
		t.Fatal(err)
	}
	if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerA, b, seed.ValueNumbers, tpVectorOf)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AddTopicAliases(ctx, store.TopicAliasAddRequest{Owner: tpOwnerA, FoldedKey: tpKeyOne.Folded, Aliases: []store.TopicAddKey{{Written: tpKeyTwo.Written, Folded: tpKeyTwo.Folded}}}, nil); err != nil {
		t.Fatal(err)
	}
	if len(teWork(t, s, 1).Candidates) != 0 {
		t.Fatal("message upgrade selected awaiting backlog member")
	}
	if _, err := s.StartTopicReembedPhase(ctx, b); err != nil {
		t.Fatal(err)
	}
	work := teWork(t, s, 1)
	if len(work.Candidates) != 1 || len(teBacklog(t, s, 1).Candidates) != 0 {
		t.Fatal("awaiting backlog at wrong rank")
	}
	c = work.Candidates[0]
	version := teRead(t, s, c.ValueNumber).Version
	teWrite(t, s, teOutcome(c, b, store.TopicEmbedRefused))
	row := teRead(t, s, c.ValueNumber)
	if !row.Failed || row.Version != version || row.Latest.Int64 != work.PhaseNumber {
		t.Fatalf("failed backlog row %+v", row)
	}
	if len(teWork(t, s, 1).Candidates) != 0 || len(teBacklog(t, s, 1).Candidates) != 0 {
		t.Fatal("failed backlog retried early or as Topic work")
	}
	clock.Advance(time.Minute)
	if len(teWork(t, s, 1).Candidates) != 0 || len(teBacklog(t, s, 1).Candidates) != 1 {
		t.Fatal("due failed backlog at wrong rank")
	}
	if err := s.RecordTopicModelAtUpgradeStart(ctx, a); err != nil {
		t.Fatal(err)
	}
	if _, err := s.StartTopicReembedPhase(ctx, a); err != nil {
		t.Fatal(err)
	}
	if len(teWork(t, s, 1).Candidates) != 0 || len(teBacklog(t, s, 1).Candidates) != 1 {
		t.Fatal("new phase failed membership lost")
	}
}

// Serial: captures process-wide os.Stderr while a real checkpoint sync fails.
func TestTopicWorkerCheckpoint_MaintenanceFailurePreservesCommittedOutcomes(t *testing.T) {
	ctx := tmContext(t)
	failure := errors.New("private checkpoint storage error")
	s, syncEntered, armFailure := store.OpenCheckpointFailureTestStore(t, failure)
	rec := testkit.RecordTopicTx(t, s)
	if err := store.Migrate(ctx, s.DB()); err != nil {
		t.Fatal(err)
	}
	if err := s.RecordTopicModelAtNormalStart(ctx, testkit.UpgradeFakeModelIDAlpha); err != nil {
		t.Fatal(err)
	}
	values := testkit.TopicStoreValues(3, testkit.TopicStoreValueMinSize)
	seed, err := s.TestOnlySeedTopicValues(ctx, store.TopicSeed{Owner: tpOwnerA, Keys: []store.TopicSeedKey{tpKeyOne}, Values: tpSeedValues(values)})
	if err != nil {
		t.Fatal(err)
	}
	work, err := s.SelectTopicEmbedWork(ctx, len(seed.ValueNumbers))
	if err != nil || len(work.Candidates) != len(seed.ValueNumbers) {
		t.Fatalf("select seeded outcomes: candidates=%d err=%v", len(work.Candidates), err)
	}
	batch := make([]store.TopicEmbedOutcome, len(work.Candidates))
	for i, c := range work.Candidates {
		batch[i] = store.TopicEmbedOutcome{Owner: c.Owner, ValueNumber: c.ValueNumber, KeyVersion: c.KeyVersion, Model: work.Model, Kind: store.TopicEmbedChargedFailure}
	}
	batch[0].Kind, batch[0].Vector = store.TopicEmbedSuccess, testkit.TopicStoreVector(0)
	batch[2].KeyVersion++ // A stale guard must remain a reported discard.
	if _, err := s.DB().ExecContext(ctx, `PRAGMA wal_autocheckpoint=1`); err != nil {
		t.Fatal(err)
	}
	stderr := tpCaptureStderr(t)
	armFailure()
	got, err := s.WriteTopicEmbedOutcomes(ctx, batch)
	if err != nil || got.Applied != 2 || got.Discarded != 1 || !got.Transaction.Committed {
		t.Errorf("checkpoint failure changed committed outcomes: applied=%d discarded=%d committed=%v err=%v", got.Applied, got.Discarded, got.Transaction.Committed, err)
	}
	tpPublished(t, rec, got.Transaction)
	if got.Transaction.Rows(store.TopicTableValues) != 2 || got.Transaction.Rows(store.TopicTableVectors) != 1 || got.Transaction.BudgetRows() != 3 {
		t.Error("committed record did not account for the two value updates and vector insert")
	}
	select {
	case syncAt := <-syncEntered:
		if got.Transaction.Ended.After(syncAt) {
			t.Error("failed checkpoint sync ran before the transaction record ended")
		}
	default:
		t.Fatal("checkpoint did not reach the injected main-database sync failure")
	}
	out := stderr()
	if !strings.Contains(out, "checkpoint maintenance failed") || strings.Count(out, "\n") != 1 {
		t.Error("checkpoint maintenance failure did not emit one warning")
	}
	for _, private := range []string{tpOwnerA, tpKeyOne.Written, tpKeyOne.Folded, string(values[0]), string(values[1]), string(values[2]), testkit.UpgradeFakeModelIDAlpha, failure.Error()} {
		if strings.Contains(out, private) {
			t.Error("checkpoint maintenance warning exposed private input or storage error text")
		}
	}
	var threshold int
	err = s.DB().QueryRowContext(ctx, `PRAGMA wal_autocheckpoint`).Scan(&threshold)
	if err != nil || threshold != 1 {
		t.Fatalf("checkpoint failure did not restore the connection: threshold=%d err=%v", threshold, err)
	}
	// Reopen through a fresh pool: both the successful vector and exactly
	// one charged failure must survive the maintenance error. Retrying the
	// committed batch as a write failure would charge it a second time.
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open(store.DriverName, "file:"+s.Path()+"?_pragma="+url.QueryEscape(fmt.Sprintf("busy_timeout(%d)", store.BusyTimeout.Milliseconds())))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var model string
	var version int64
	if err := db.QueryRowContext(ctx, `SELECT vector_model, vector_key_version FROM topic_values WHERE value_number=?`, batch[0].ValueNumber).Scan(&model, &version); err != nil || model != batch[0].Model || version != batch[0].KeyVersion {
		t.Fatalf("committed success was not durable: version=%d err=%v", version, err)
	}
	var blob []byte
	if err := db.QueryRowContext(ctx, `SELECT embedding FROM topic_vectors WHERE vector_key=?`, store.TopicVectorKey(batch[0].ValueNumber, batch[0].Model)).Scan(&blob); err != nil {
		t.Fatal("committed vector was not durable: ", err)
	}
	want, err := sqlitevec.SerializeFloat32(batch[0].Vector)
	if err != nil || !reflect.DeepEqual(blob, want) {
		t.Fatal("committed vector differs after reopening")
	}
	for i, expected := range []int{0, 1, 0} {
		var charges int
		if err := db.QueryRowContext(ctx, `SELECT charged_failures FROM topic_values WHERE value_number=?`, batch[i].ValueNumber).Scan(&charges); err != nil || charges != expected {
			t.Errorf("outcome %d durable failure charges=%d want=%d err=%v", i, charges, expected, err)
		}
	}
}

// tscWant checks the public snapshot and independently reads the durable row.
func tscWant(t *testing.T, s *store.Store, record store.SemanticCatchUpRecord, jobs, values int64) {
	t.Helper()
	want := store.SemanticCatchUpSnapshot{Record: record, Remaining: store.SemanticCatchUpCounts{MessageJobs: jobs, TopicValues: values}}
	got, err := s.ReadSemanticCatchUp(t.Context())
	if err != nil || got != want || got.Remaining.Total() != jobs+values {
		t.Fatalf("Catch-Up snapshot = %+v, %v; want %+v", got, err, want)
	}
	var durable store.SemanticCatchUpRecord
	err = s.DB().QueryRow(`SELECT last_start_off,catch_up,work_cap,value_cap,total FROM semantic_catch_up WHERE id=1`).Scan(
		&durable.LastStartOff, &durable.CatchUp, &durable.WorkCap, &durable.ValueCap, &durable.Total)
	if err != nil || durable != record {
		t.Fatalf("durable record = %+v, %v; want %+v", durable, err, record)
	}
}

func tscRecord(t *testing.T, s *store.Store, r store.SemanticCatchUpRecord) {
	t.Helper()
	if err := s.RecordSemanticOffStart(t.Context()); err != nil {
		t.Fatal(err)
	}
	teExec(t, s, `UPDATE semantic_catch_up SET last_start_off=?,catch_up=?,work_cap=?,value_cap=?,total=? WHERE id=1`,
		r.LastStartOff, r.CatchUp, r.WorkCap, r.ValueCap, r.Total)
}

func tscJob(t *testing.T, s *store.Store, kind, status string) int64 {
	t.Helper()
	r, err := s.DB().Exec(`INSERT INTO pending_work(kind,status,enqueued_at) VALUES (?,?,?)`, kind, status, testkit.TopicStoreClockBase.UnixMilli())
	if err != nil {
		t.Fatal(err)
	}
	id, err := r.LastInsertId()
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// tscCleanup bounds the whole drain, including a blocked database operation
// or repeatedly selected work that makes no progress. Store time stays fake.
func tscCleanup(t *testing.T, s *store.Store) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), testkit.ProbeBackstopTimeout)
	defer cancel()
	var work store.TopicCleanupWork
	var batch store.TopicCleanupBatch
	for {
		if err := ctx.Err(); err != nil {
			t.Fatalf("cleanup did not reach quiescence: %v; last work=%+v batch=%+v", err, work, batch)
		}
		next, found, err := s.FindTopicCleanup(ctx)
		if err != nil {
			t.Fatalf("select cleanup: %v; last work=%+v batch=%+v", err, work, batch)
		}
		if !found {
			return
		}
		work = next
		batch, err = s.RunTopicCleanupBatch(ctx, work)
		if err != nil || batch.Kind != work.Kind {
			t.Fatalf("run cleanup: %v; work=%+v batch=%+v", err, work, batch)
		}
	}
}

// tscWatch observes the real pooled connection. The authorizer prevents any
// work-table read under the write lock and any unrelated write. At the first
// record/schema access after BEGIN, TXN_WRITE proves BEGIN already took the
// write lock (IMMEDIATE); deferred reads have no lock yet. Hooks write through
// a separate store handle only.
func tscWatch(t *testing.T, s *store.Store, hook func(sqlite3.AuthorizerActionCode, string, string, sqlite3.TxnState) sqlite3.AuthorizerReturnCode) (*[]string, func()) {
	t.Helper()
	var raw *sqlite3.Conn
	var begins []string
	raw = tpAuthorizer(t, s, func(action sqlite3.AuthorizerActionCode, a, b, _, _ string) sqlite3.AuthorizerReturnCode {
		state := raw.TxnState("main")
		if action == sqlite3.AUTH_TRANSACTION && a == "BEGIN" {
			begins = append(begins, "BEGIN")
		}
		if len(begins) > 0 && begins[len(begins)-1] == "BEGIN" &&
			((action == sqlite3.AUTH_READ && a == "semantic_catch_up") || action == sqlite3.AUTH_CREATE_TABLE) {
			begins[len(begins)-1] = "BEGIN DEFERRED"
			if state == sqlite3.TXN_WRITE {
				begins[len(begins)-1] = "BEGIN IMMEDIATE"
			}
		}
		if action == sqlite3.AUTH_READ && state == sqlite3.TXN_WRITE && a != "semantic_catch_up" && a != "sqlite_master" {
			t.Errorf("write transaction read unrelated table %s.%s", a, b)
			return sqlite3.AUTH_DENY
		}
		if action == sqlite3.AUTH_INSERT || action == sqlite3.AUTH_UPDATE || action == sqlite3.AUTH_DELETE || action == sqlite3.AUTH_CREATE_TABLE {
			if (a != "semantic_catch_up" && a != "sqlite_master") || state != sqlite3.TXN_WRITE {
				t.Errorf("unexpected write: action=%v table=%s state=%v", action, a, state)
				return sqlite3.AUTH_DENY
			}
		}
		if hook != nil {
			return hook(action, a, b, state)
		}
		return sqlite3.AUTH_OK
	})
	stop := func() {
		if err := raw.SetAuthorizer(nil); err != nil {
			t.Error(err)
		}
	}
	return &begins, stop
}

func TestSemanticCatchUp_DefaultsAndAtomicSingleton(t *testing.T) {
	for _, shape := range []string{"missing table", "missing row", "legacy"} {
		t.Run(shape, func(t *testing.T) {
			dir := t.TempDir()
			if shape == "legacy" {
				db, err := sql.Open(store.DriverName, "file:"+config.DBPath(dir)+"?_pragma="+url.QueryEscape(fmt.Sprintf("busy_timeout(%d)", store.BusyTimeout.Milliseconds())))
				if err != nil {
					t.Fatal(err)
				}
				if _, err := db.Exec(`PRAGMA user_version=1`); err != nil {
					t.Fatal(err)
				}
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
			} else {
				s, _ := tpOpenIn(t, dir)
				if shape == "missing row" {
					if err := s.RecordSemanticOffStart(t.Context()); err != nil {
						t.Fatal(err)
					}
					teExec(t, s, `DELETE FROM semantic_catch_up`)
				}
			}
			before := testkit.ReadStartupSnapshot(t, dir)
			s, err := store.OpenReadOnly(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			testkit.RecordTopicTx(t, s)
			got, err := s.ReadSemanticCatchUp(t.Context())
			if err != nil || got != (store.SemanticCatchUpSnapshot{}) {
				t.Fatalf("default = %+v, %v", got, err)
			}
			if after := testkit.ReadStartupSnapshot(t, dir); !reflect.DeepEqual(after, before) {
				t.Fatal("read-only default changed schema or data")
			}
		})
	}
	dir := t.TempDir()
	s, _ := tpOpenIn(t, dir)
	// A failure after CREATE must roll back the schema as well as the row.
	begins, stop := tscWatch(t, s, func(a sqlite3.AuthorizerActionCode, table, _ string, _ sqlite3.TxnState) sqlite3.AuthorizerReturnCode {
		if a == sqlite3.AUTH_INSERT && table == "semantic_catch_up" {
			return sqlite3.AUTH_DENY
		}
		return sqlite3.AUTH_OK
	})
	err := s.RecordSemanticOffStart(t.Context())
	stop()
	if err == nil || !slices.Equal(*begins, []string{"BEGIN IMMEDIATE"}) || tpInt(t, s.DB(), `SELECT count(*) FROM sqlite_schema WHERE name='semantic_catch_up'`) != 0 {
		t.Fatalf("failed off write left schema or missed IMMEDIATE: %v, %v", err, *begins)
	}
	begins, stop = tscWatch(t, s, nil)
	err = s.RecordSemanticOffStart(t.Context())
	stop()
	if err != nil || !slices.Equal(*begins, []string{"BEGIN IMMEDIATE"}) {
		t.Fatalf("off write: %v, %v", err, *begins)
	}
	tscWant(t, s, store.SemanticCatchUpRecord{LastStartOff: true}, 0, 0)
	if got := tpStrings(t, s.DB(), `SELECT name FROM pragma_table_info('semantic_catch_up') ORDER BY cid`); !slices.Equal(got, []string{"id", "last_start_off", "catch_up", "work_cap", "value_cap", "total"}) {
		t.Fatalf("record columns: %v", got)
	}
	if _, err := s.DB().Exec(`INSERT INTO semantic_catch_up(id) VALUES (2)`); err == nil {
		t.Fatal("singleton admitted a second identity")
	}
	r := store.SemanticCatchUpRecord{CatchUp: true, WorkCap: 7, ValueCap: 9, Total: 11}
	tscRecord(t, s, r)
	for range 2 {
		if err := s.RecordSemanticOffStart(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	r.LastStartOff = true
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, _ = tpOpenIn(t, dir)
	tscWant(t, s, r, 0, 0)
	if n := tpInt(t, s.DB(), `SELECT count(*) FROM semantic_catch_up`); n != 1 {
		t.Fatalf("record count = %d", n)
	}
}

func TestSemanticCatchUp_MembershipAndStoredEndpoints(t *testing.T) {
	s, _, _ := tpOpenTimed(t)
	var cap int64
	for _, kind := range []string{"embed", "chunk", "edit-propagate", "delete-propagate", "summary"} {
		for _, status := range []string{"pending", "in_progress", "done", "failed"} {
			cap = tscJob(t, s, kind, status)
		}
	}
	// Make the inclusive endpoint itself outstanding.
	cap = tscJob(t, s, "embed", "pending")
	removedEndpoint := tscJob(t, s, "embed", "pending")
	teExec(t, s, `DELETE FROM pending_work WHERE id=?`, removedEndpoint)
	valueCases := []string{"failed", "other model vector", "removed", "collapsed", "pending", "inclusive endpoint"}
	seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, len(valueCases))
	teModel(t, s, testkit.UpgradeFakeModelIDAlpha)
	work := teWork(t, s, testkit.TopicEmbedSingle)
	if !slices.Equal(teNumbers(work), seed.ValueNumbers[:1]) {
		t.Fatalf("failure candidate = %v, want %v", teNumbers(work), seed.ValueNumbers[:1])
	}
	if got := teWrite(t, s, teOutcome(work.Candidates[0], work.Model, store.TopicEmbedRefused)); got.Applied != 1 || got.Discarded != 0 {
		t.Fatalf("refusal was not applied: %+v", got)
	}
	if _, err := s.TestOnlySeedTopicVectors(t.Context(), tpVectorSeed(tpOwnerA, testkit.UpgradeFakeModelIDBeta, seed.ValueNumbers[1:2], tpVectorOf)); err != nil {
		t.Fatal(err)
	}
	teExec(t, s, `UPDATE topic_values SET removed=1 WHERE value_number=?`, seed.ValueNumbers[2])
	teExec(t, s, `UPDATE topic_values SET collapsed=1 WHERE value_number=?`, seed.ValueNumbers[3])
	// The last stored value remains outstanding; delete a later allocation.
	later := tpDistinct(t, s, tpOwnerB, tpKeyTwo, testkit.TopicEmbedSingle).ValueNumbers[0]
	teExec(t, s, `DELETE FROM topic_values WHERE value_number=?`, later)
	if err := s.RecordSemanticOffStart(t.Context()); err != nil {
		t.Fatal(err)
	}
	before := testkit.ReadTopicDataSnapshot(t, s)
	_, stop := tscWatch(t, s, nil)
	err := s.EnterSemanticCatchUp(t.Context())
	stop()
	if err != nil {
		t.Fatal(err)
	}
	r := store.SemanticCatchUpRecord{CatchUp: true, WorkCap: cap, ValueCap: seed.ValueNumbers[5], Total: 11}
	tscWant(t, s, r, 9, 2)
	if after := testkit.ReadTopicDataSnapshot(t, s); !reflect.DeepEqual(before, after) {
		t.Fatal("entry changed Topic data")
	}
	if id := tscJob(t, s, "chunk", "pending"); id <= removedEndpoint {
		t.Fatal("job allocation reused removed endpoint")
	}
	newValue := tpDistinct(t, s, tpOwnerB, tpKeys3, testkit.TopicEmbedSingle).ValueNumbers[0]
	if newValue <= later {
		t.Fatal("value allocation reused removed endpoint")
	}
	tscWant(t, s, r, 9, 2)
}

func TestSemanticCatchUp_StatusSnapshotSkipsInactiveWork(t *testing.T) {
	for _, active := range []bool{false, true} {
		t.Run(fmt.Sprint("active=", active), func(t *testing.T) {
			s, _, _ := tpOpenTimed(t)
			job := tscJob(t, s, "embed", "pending")
			value := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicEmbedSingle).ValueNumbers[0]
			r := store.SemanticCatchUpRecord{LastStartOff: true, CatchUp: active, WorkCap: job, ValueCap: value, Total: 2}
			tscRecord(t, s, r)
			before := testkit.ReadStartupSnapshot(t, filepath.Dir(s.Path()))
			reads := map[string]bool{}
			begins, stop := tscWatch(t, s, func(a sqlite3.AuthorizerActionCode, table, _ string, _ sqlite3.TxnState) sqlite3.AuthorizerReturnCode {
				if a == sqlite3.AUTH_INSERT || a == sqlite3.AUTH_UPDATE || a == sqlite3.AUTH_DELETE || a == sqlite3.AUTH_CREATE_TABLE {
					t.Error("status attempted a write")
					return sqlite3.AUTH_DENY
				}
				if a == sqlite3.AUTH_READ && (table == "pending_work" || table == "topic_values") {
					reads[table] = true
					if !active {
						return sqlite3.AUTH_DENY
					}
				}
				return sqlite3.AUTH_OK
			})
			got, err := s.ReadSemanticCatchUpStatus(t.Context())
			stop()
			want := store.SemanticCatchUpSnapshot{Record: r}
			if active {
				want.Remaining = store.SemanticCatchUpCounts{MessageJobs: 1, TopicValues: 1}
			}
			if err != nil || got != want {
				t.Fatalf("status snapshot = %+v, %v; want %+v", got, err, want)
			}
			if reads["pending_work"] != active || reads["topic_values"] != active || !slices.Equal(*begins, []string{"BEGIN DEFERRED"}) {
				t.Fatalf("status reads=%v transactions=%v; active=%v", reads, *begins, active)
			}
			if after := testkit.ReadStartupSnapshot(t, filepath.Dir(s.Path())); !reflect.DeepEqual(after, before) {
				t.Fatal("status snapshot changed schema or data")
			}
			// Full accounting retains both counts even for an inactive record.
			tscWant(t, s, r, 1, 1)
		})
	}
}

func TestSemanticCatchUp_RetiredStoredMaximumSetsValueCap(t *testing.T) {
	s, _, _ := tpOpenTimed(t)
	live := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicEmbedSingle).ValueNumbers[0]
	retired := tpDistinct(t, s, tpOwnerB, tpKeyTwo, testkit.TopicStoreDeleteDeferredValues)
	retiredID := tpTopicID(t, s, tpOwnerB, tpKeyTwo)
	if got := trmDelete(t, s, tpOwnerB, tpKeyTwo); !got.Found || got.RowsDeleted || got.ValuesRemoved != int64(len(retired.ValueNumbers)) {
		t.Fatalf("deferred Topic deletion: %+v", got)
	}
	cap := retired.ValueNumbers[len(retired.ValueNumbers)-1]
	// Observe the stored endpoints and final retirement independently of the
	// Catch-Up count: no stage protects these unmarked, vectorless rows.
	if live >= cap || tpInt(t, s.DB(), `SELECT max(value_number) FROM topic_values`) != cap {
		t.Fatal("retired value is not the highest stored allocation")
	}
	if n := tpInt(t, s.DB(), `SELECT count(*) FROM topic_values v JOIN topics tp USING(topic_id,owner_id)
		WHERE tp.topic_id=? AND tp.state='deleted' AND v.vector_model IS NULL AND v.failed=0
		AND v.removed=0 AND v.collapsed=0 AND v.staged_by IS NULL AND v.removed_by IS NULL AND v.collapsed_by IS NULL`, retiredID); n != int64(len(retired.ValueNumbers)) {
		t.Fatalf("retained finally retired vectorless rows=%d want=%d", n, len(retired.ValueNumbers))
	}
	if n := tpInt(t, s.DB(), `SELECT count(*) FROM topic_values v JOIN topics tp USING(topic_id,owner_id)
		WHERE v.value_number=? AND tp.state='live' AND v.vector_model IS NULL AND v.failed=0
		AND v.removed=0 AND v.collapsed=0 AND v.staged_by IS NULL`, live); n != 1 {
		t.Fatalf("lower live outstanding row=%d want=1", n)
	}
	if got, err := s.ReadSemanticCatchUp(t.Context()); err != nil || got != (store.SemanticCatchUpSnapshot{}) {
		t.Fatalf("fixture already has an episode: %+v, %v", got, err)
	}
	if err := s.RecordSemanticOffStart(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := s.EnterSemanticCatchUp(t.Context()); err != nil {
		t.Fatal(err)
	}
	tscWant(t, s, store.SemanticCatchUpRecord{CatchUp: true, ValueCap: cap, Total: 1}, 0, 1)
	if n := tpInt(t, s.DB(), `SELECT count(*) FROM topic_values WHERE topic_id=?`, retiredID); n != int64(len(retired.ValueNumbers)) {
		t.Fatalf("entry purged retained rows: got=%d want=%d", n, len(retired.ValueNumbers))
	}
}

func TestSemanticCatchUp_SnapshotAllowsWriterAndRetainsCompletionCredit(t *testing.T) {
	for _, operation := range []string{"entry", "status", "active-only status", "end"} {
		t.Run(operation, func(t *testing.T) {
			dir := t.TempDir()
			s, _, _ := tpTimedIn(t, dir)
			other, _, _ := tpTimedIn(t, dir)
			j1 := tscJob(t, s, "embed", "pending")
			v1 := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicEmbedSingle).ValueNumbers[0]
			r := store.SemanticCatchUpRecord{LastStartOff: true, CatchUp: true, WorkCap: j1, ValueCap: v1, Total: 5}
			tscRecord(t, s, r)
			j2 := tscJob(t, s, "chunk", "pending")
			v2 := tpDistinct(t, s, tpOwnerB, tpKeyTwo, testkit.TopicEmbedSingle).ValueNumbers[0]
			wrote := false
			begins, stop := tscWatch(t, s, func(a sqlite3.AuthorizerActionCode, table, _ string, state sqlite3.TxnState) sqlite3.AuthorizerReturnCode {
				if a == sqlite3.AUTH_READ && table == "pending_work" && !wrote {
					wrote = true
					if state != sqlite3.TXN_READ {
						t.Errorf("count/MAX outside established read snapshot: %v", state)
						return sqlite3.AUTH_DENY
					}
					// Both changes commit before the old snapshot reads either family.
					teExec(t, other, `UPDATE pending_work SET status='done' WHERE id=?`, j1)
					trmRemove(t, other, tpOwnerA, tpKeyOne, testkit.TopicStoreValues(testkit.TopicEmbedSingle, testkit.TopicStoreValueMinSize))
					tscJob(t, other, "embed", "pending")
					tpDistinct(t, other, tpOwnerA, tpKeys3, testkit.TopicEmbedSingle)
					if operation == "status" || operation == "active-only status" {
						teExec(t, other, `UPDATE semantic_catch_up SET total=total+1`)
					}
				}
				return sqlite3.AUTH_OK
			})
			switch operation {
			case "entry":
				if err := s.EnterSemanticCatchUp(t.Context()); err != nil {
					t.Error(err)
				}
			case "status":
				got, err := s.ReadSemanticCatchUp(t.Context())
				want := store.SemanticCatchUpSnapshot{Record: r, Remaining: store.SemanticCatchUpCounts{MessageJobs: 1, TopicValues: 1}}
				if err != nil || got != want {
					t.Errorf("spliced snapshot: %+v, %v; want %+v", got, err, want)
				}
			case "active-only status":
				got, err := s.ReadSemanticCatchUpStatus(t.Context())
				want := store.SemanticCatchUpSnapshot{Record: r, Remaining: store.SemanticCatchUpCounts{MessageJobs: 1, TopicValues: 1}}
				if err != nil || got != want {
					t.Errorf("spliced active-only snapshot: %+v, %v; want %+v", got, err, want)
				}
			case "end":
				if active, err := s.RecheckSemanticCatchUp(t.Context()); err != nil || !active {
					t.Errorf("positive snapshot ended: active=%v err=%v", active, err)
				}
			}
			stop()
			wantBegins := []string{"BEGIN DEFERRED"}
			if operation == "entry" {
				wantBegins = append(wantBegins, "BEGIN IMMEDIATE")
			}
			if !wrote || !slices.Equal(*begins, wantBegins) {
				t.Fatalf("writer=%v transactions=%v want=%v", wrote, *begins, wantBegins)
			}
			switch operation {
			case "entry":
				// Three old completed units plus four snapshot units. Two of those
				// four finished in the window, and the two later births stay outside.
				r = store.SemanticCatchUpRecord{CatchUp: true, WorkCap: j2, ValueCap: v2, Total: 7}
				tscWant(t, s, r, 1, 1)
			case "status", "active-only status":
				r.Total++
				tscWant(t, s, r, 0, 0)
			case "end":
				tscWant(t, s, r, 0, 0)
				if active, err := s.RecheckSemanticCatchUp(t.Context()); err != nil || active {
					t.Fatalf("fresh zero recheck: %v, %v", active, err)
				}
				r.CatchUp = false
				tscWant(t, s, r, 0, 0)
			}
		})
	}
}

func TestSemanticCatchUp_EntryRejectsEveryChangedFieldAndRetriesFresh(t *testing.T) {
	for _, field := range []string{"last_start_off", "catch_up", "work_cap", "value_cap", "total"} {
		t.Run(field, func(t *testing.T) {
			dir := t.TempDir()
			s, _, _ := tpTimedIn(t, dir)
			other, _, _ := tpTimedIn(t, dir)
			j := tscJob(t, s, "embed", "pending")
			v := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicEmbedSingle).ValueNumbers[0]
			r := store.SemanticCatchUpRecord{LastStartOff: true, CatchUp: true, WorkCap: j, ValueCap: v, Total: 6}
			tscRecord(t, s, r)
			changed, writes := false, 0
			var newJob, newValue int64
			begins, stop := tscWatch(t, s, func(a sqlite3.AuthorizerActionCode, table, _ string, state sqlite3.TxnState) sqlite3.AuthorizerReturnCode {
				if a == sqlite3.AUTH_INSERT && table == "semantic_catch_up" {
					writes++
				}
				if a == sqlite3.AUTH_TRANSACTION && table == "ROLLBACK" && state == sqlite3.TXN_READ && !changed {
					changed = true
					switch field {
					case "last_start_off":
						r.LastStartOff = false
					case "catch_up":
						r.CatchUp = false
					case "work_cap":
						r.WorkCap = 0
					case "value_cap":
						r.ValueCap = 0
					case "total":
						r.Total++
					}
					tscRecord(t, other, r)
					newJob = tscJob(t, other, "chunk", "pending")
					newValue = tpDistinct(t, other, tpOwnerB, tpKeyTwo, testkit.TopicEmbedSingle).ValueNumbers[0]
				}
				return sqlite3.AUTH_OK
			})
			err := s.EnterSemanticCatchUp(t.Context())
			stop()
			if err != nil || !changed {
				t.Fatalf("entry retry changed=%v err=%v", changed, err)
			}
			if field == "last_start_off" {
				if writes != 0 || !slices.Equal(*begins, []string{"BEGIN DEFERRED", "BEGIN IMMEDIATE", "BEGIN DEFERRED"}) {
					t.Fatalf("resume retry writes=%d transactions=%v", writes, *begins)
				}
				tscWant(t, s, r, 1, 1)
				return
			}
			wantTotal := int64(9) // five completed credits plus four fresh units
			if field == "catch_up" {
				wantTotal = 4
			}
			r = store.SemanticCatchUpRecord{CatchUp: true, WorkCap: newJob, ValueCap: newValue, Total: wantTotal}
			if writes != 1 || !slices.Equal(*begins, []string{"BEGIN DEFERRED", "BEGIN IMMEDIATE", "BEGIN DEFERRED", "BEGIN IMMEDIATE"}) {
				t.Fatalf("retry writes=%d transactions=%v", writes, *begins)
			}
			tscWant(t, s, r, 2, 2)
		})
	}
}

func TestSemanticCatchUp_EndGuardAndPropagationChildren(t *testing.T) {
	for _, field := range []string{"unchanged", "last_start_off", "catch_up", "work_cap", "value_cap", "total"} {
		t.Run(field, func(t *testing.T) {
			dir := t.TempDir()
			s, _, _ := tpTimedIn(t, dir)
			other, _, _ := tpTimedIn(t, dir)
			parent := tscJob(t, s, "edit-propagate", "pending")
			if err := s.RecordSemanticOffStart(t.Context()); err != nil {
				t.Fatal(err)
			}
			if err := s.EnterSemanticCatchUp(t.Context()); err != nil {
				t.Fatal(err)
			}
			r := store.SemanticCatchUpRecord{CatchUp: true, WorkCap: parent, Total: 1}
			teExec(t, s, `UPDATE pending_work SET status='done' WHERE id=?`, parent)
			// Propagation children are deliberately ordinary work above the cap.
			tscJob(t, s, "embed", "pending")
			tscJob(t, s, "chunk", "pending")
			changed := false
			begins, stop := tscWatch(t, s, func(a sqlite3.AuthorizerActionCode, name, _ string, state sqlite3.TxnState) sqlite3.AuthorizerReturnCode {
				if a == sqlite3.AUTH_TRANSACTION && name == "ROLLBACK" && state == sqlite3.TXN_READ && !changed {
					changed = true
					switch field {
					case "last_start_off":
						r.LastStartOff = true
					case "catch_up":
						r.CatchUp = false
					case "work_cap":
						r.WorkCap++
					case "value_cap":
						r.ValueCap++
					case "total":
						r.Total++
					}
					tscRecord(t, other, r)
				}
				return sqlite3.AUTH_OK
			})
			active, err := s.RecheckSemanticCatchUp(t.Context())
			stop()
			wantActive := field == "work_cap" || field == "value_cap" || field == "total"
			if err != nil || active != wantActive || !changed || !slices.Equal(*begins, []string{"BEGIN DEFERRED", "BEGIN IMMEDIATE"}) {
				t.Fatalf("end active=%v err=%v changed=%v transactions=%v", active, err, changed, *begins)
			}
			r.CatchUp = wantActive
			remaining := int64(0)
			if field == "work_cap" {
				remaining = 1
			}
			tscWant(t, s, r, remaining, 0)
			if wantActive {
				teExec(t, s, `UPDATE pending_work SET status='done' WHERE id<=?`, r.WorkCap)
				if active, err := s.RecheckSemanticCatchUp(t.Context()); err != nil || active {
					t.Fatalf("later end: %v, %v", active, err)
				}
				r.CatchUp = false
				tscWant(t, s, r, 0, 0)
			}
			begins, stop = tscWatch(t, s, func(a sqlite3.AuthorizerActionCode, table, _ string, _ sqlite3.TxnState) sqlite3.AuthorizerReturnCode {
				if a == sqlite3.AUTH_READ && (table == "pending_work" || table == "topic_values") {
					return sqlite3.AUTH_DENY
				}
				return sqlite3.AUTH_OK
			})
			active, err = s.RecheckSemanticCatchUp(t.Context())
			stop()
			if err != nil || active || !slices.Equal(*begins, []string{"BEGIN DEFERRED"}) {
				t.Fatalf("inactive check read work: %v, %v", active, err)
			}
			tscWant(t, s, r, 0, 0)
		})
	}
}

func TestSemanticCatchUp_FailuresRemainDurableAndRetry(t *testing.T) {
	for _, failure := range []string{"entry count", "end count", "entry write", "cancel before commit", "end write"} {
		t.Run(failure, func(t *testing.T) {
			dir := t.TempDir()
			s, _, _ := tpTimedIn(t, dir)
			j := tscJob(t, s, "embed", "done")
			r := store.SemanticCatchUpRecord{LastStartOff: true, CatchUp: true, WorkCap: j, Total: 3}
			tscRecord(t, s, r)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			clear := func() {}
			if failure == "entry write" || failure == "end write" {
				s.DB().SetMaxOpenConns(1)
				event := testkit.FaultEventInsert
				if failure == "end write" {
					event = testkit.FaultEventUpdate
				}
				clear = testkit.InstallFault(t, s, testkit.FaultSpec{Table: "semantic_catch_up", Event: event, When: testkit.FaultAfter, Name: "catch_up_abort", Message: "catch-up injected write failure"})
			} else {
				fired := false
				tpAuthorizer(t, s, func(a sqlite3.AuthorizerActionCode, table, _, _, _ string) sqlite3.AuthorizerReturnCode {
					if strings.HasSuffix(failure, " count") && a == sqlite3.AUTH_READ && table == "topic_values" {
						fired = true
						return sqlite3.AUTH_DENY
					}
					if failure == "cancel before commit" && a == sqlite3.AUTH_TRANSACTION && table == "ROLLBACK" {
						fired = true
						cancel()
					}
					return sqlite3.AUTH_OK
				})
				clear = func() {
					tpAuthorizer(t, s, nil)
					if !fired {
						t.Error("failure boundary not reached")
					}
				}
			}
			var err error
			if strings.HasPrefix(failure, "end ") {
				active, e := s.RecheckSemanticCatchUp(ctx)
				err = e
				if !active {
					t.Error("error reported completed episode")
				}
			} else {
				err = s.EnterSemanticCatchUp(ctx)
			}
			clear()
			if err == nil {
				t.Fatal("injected failure succeeded")
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			s, _ = tpOpenIn(t, dir)
			tscWant(t, s, r, 0, 0)
			if err := s.EnterSemanticCatchUp(t.Context()); err != nil {
				t.Fatal(err)
			}
			r.LastStartOff = false
			r.CatchUp = false
			tscWant(t, s, r, 0, 0)
		})
	}
}

func TestSemanticCatchUp_EntryAccountingAndContinuation(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		active                bool
		priorTotal, wantTotal int64
	}{
		{"inactive has no carried credit", false, 8, 4},
		{"active carries completed work", true, 8, 10},
		{"active credit clamps at zero", true, 1, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, _, _ := tpOpenTimed(t)
			oldJob := tscJob(t, s, "chunk", "in_progress")
			oldValue := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicEmbedSingle).ValueNumbers[0]
			r := store.SemanticCatchUpRecord{LastStartOff: true, CatchUp: tc.active, WorkCap: oldJob, ValueCap: oldValue, Total: tc.priorTotal}
			tscRecord(t, s, r)
			newJob := tscJob(t, s, "embed", "pending")
			newValue := tpDistinct(t, s, tpOwnerB, tpKeyTwo, testkit.TopicEmbedSingle).ValueNumbers[0]
			if err := s.EnterSemanticCatchUp(t.Context()); err != nil {
				t.Fatal(err)
			}
			r = store.SemanticCatchUpRecord{CatchUp: true, WorkCap: newJob, ValueCap: newValue, Total: tc.wantTotal}
			tscWant(t, s, r, 2, 2)
			tscJob(t, s, "chunk", "pending")
			begins, stop := tscWatch(t, s, func(a sqlite3.AuthorizerActionCode, table, _ string, _ sqlite3.TxnState) sqlite3.AuthorizerReturnCode {
				if a == sqlite3.AUTH_READ && (table == "pending_work" || table == "topic_values") {
					return sqlite3.AUTH_DENY
				}
				return sqlite3.AUTH_OK
			})
			err := s.EnterSemanticCatchUp(t.Context())
			stop()
			if err != nil || !slices.Equal(*begins, []string{"BEGIN DEFERRED"}) {
				t.Fatalf("continuation: %v, %v", err, *begins)
			}
			tscWant(t, s, r, 2, 2)
		})
	}
	t.Run("empty entry resets caps to stored MAX", func(t *testing.T) {
		s, _, _ := tpOpenTimed(t)
		tscJob(t, s, "embed", "done")
		tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicEmbedSingle)
		teExec(t, s, `DELETE FROM pending_work`)
		teExec(t, s, `DELETE FROM topic_values`)
		tscRecord(t, s, store.SemanticCatchUpRecord{LastStartOff: true, CatchUp: true, WorkCap: 1, ValueCap: 1, Total: 3})
		if err := s.EnterSemanticCatchUp(t.Context()); err != nil {
			t.Fatal(err)
		}
		tscWant(t, s, store.SemanticCatchUpRecord{Total: 3}, 0, 0)
	})
}

func TestSemanticCatchUp_StoredAddsPublicationAndExpiredCleanup(t *testing.T) {
	for _, scenario := range []string{"capped publication during end check", "expired before publication", "publish above cap during episode", "publish above cap after end"} {
		t.Run(scenario, func(t *testing.T) {
			dir := t.TempDir()
			s, _, clock := tpTimedIn(t, dir)
			publisher, _ := tpOpenIn(t, dir)
			publisher.SetClock(clock.Now)
			publisher.SetSleep(clock.Sleep)
			model := testkit.UpgradeFakeModelIDAlpha
			teModel(t, s, model)
			base := tpDistinct(t, s, tpOwnerB, tpKeyTwo, testkit.TopicEmbedSingle).ValueNumbers[0]
			above := strings.HasPrefix(scenario, "publish above cap")
			enter := func() {
				t.Helper()
				if err := s.RecordSemanticOffStart(t.Context()); err != nil {
					t.Fatal(err)
				}
				if err := s.EnterSemanticCatchUp(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			if above {
				enter()
			}
			a := tsBegin(t, publisher, tpKeyOne, testkit.TopicStoreBulkValues(testkit.TopicEmbedSingle))
			tsReady(t, a)
			value := tpInt(t, s.DB(), `SELECT value_number FROM topic_values WHERE staged_by=?`, a.Lease().StageID())
			if !above {
				enter()
			}
			r := store.SemanticCatchUpRecord{CatchUp: true, ValueCap: value, Total: 2}
			if above {
				r.ValueCap = base
				r.Total = 1
			}
			tscWant(t, s, r, 0, r.Total)
			work := teWork(t, s, store.TopicValueReadBound)
			if !slices.Equal(teNumbers(work), []int64{base}) {
				t.Fatal("unpublished addition became embedding eligible")
			}
			if scenario == "publish above cap during episode" {
				if _, err := a.Publish(t.Context()); err != nil {
					t.Fatal(err)
				}
				tscWant(t, s, r, 0, 1)
			}
			teWrite(t, s, teOutcome(work.Candidates[0], model, store.TopicEmbedSuccess))
			if above {
				if active, err := s.RecheckSemanticCatchUp(t.Context()); err != nil || active {
					t.Fatalf("above-cap birth blocked end: %v, %v", active, err)
				}
				r.CatchUp = false
				if scenario == "publish above cap after end" {
					if _, err := a.Publish(t.Context()); err != nil {
						t.Fatal(err)
					}
				}
				tscWant(t, s, r, 0, 0)
				if active, err := s.RecheckSemanticCatchUp(t.Context()); err != nil || active {
					t.Fatalf("publication reopened episode: %v, %v", active, err)
				}
				if got := teNumbers(teWork(t, s, store.TopicValueReadBound)); !slices.Equal(got, []int64{value}) {
					t.Fatalf("ordinary work disappeared: %v", got)
				}
				return
			}
			published := false
			stop := func() {}
			if scenario == "capped publication during end check" {
				_, stop = tscWatch(t, s, func(action sqlite3.AuthorizerActionCode, name, _ string, tx sqlite3.TxnState) sqlite3.AuthorizerReturnCode {
					if action == sqlite3.AUTH_TRANSACTION && name == "ROLLBACK" && tx == sqlite3.TXN_READ && !published {
						if _, err := a.Publish(t.Context()); err != nil {
							t.Fatal(err)
						}
						published = true
					}
					return sqlite3.AUTH_OK
				})
			}
			active, err := s.RecheckSemanticCatchUp(t.Context())
			stop()
			if err != nil || !active {
				t.Fatalf("stored unpublished value did not block end: %v, %v", active, err)
			}
			tscWant(t, s, r, 0, 1)
			if scenario == "expired before publication" {
				clock.Advance(3 * s.TopicLeasePeriod())
				if _, err := s.SweepExpiredTopicLeases(t.Context()); err != nil {
					t.Fatal(err)
				}
				if state := tlStageState(t, s.DB(), a.Lease().StageID()); state != store.TopicStageAbandoned {
					t.Fatalf("expired stage=%s", state)
				}
				// Abandonment is final even while the row is physically retained.
				tscWant(t, s, r, 0, 0)
				if tpInt(t, s.DB(), `SELECT count(*) FROM topic_values WHERE value_number=?`, value) != 1 {
					t.Fatal("expiry unexpectedly reclaimed the stored addition")
				}
				if active, err := s.RecheckSemanticCatchUp(t.Context()); err != nil || active {
					t.Fatalf("abandoned addition blocked end: %v, %v", active, err)
				}
				r.CatchUp = false
				// A capped stage cannot successfully publish after completion:
				// while active it blocks end, and once abandoned it loses its lease.
				if result, err := a.Publish(t.Context()); !errors.Is(err, store.ErrTopicLeaseLost) || result.Tx.Committed {
					t.Fatalf("abandoned publication after end: committed=%v err=%v", result.Tx.Committed, err)
				}
				tscWant(t, s, r, 0, 0)
				tscCleanup(t, s)
				if tpInt(t, s.DB(), `SELECT count(*) FROM topic_values WHERE value_number=?`, value) != 0 {
					t.Fatal("expired addition not reclaimed")
				}
			} else {
				if !published {
					t.Fatal("publication did not commit during the end check")
				}
				tscWant(t, s, r, 0, 1)
				work = teWork(t, s, store.TopicValueReadBound)
				if !slices.Equal(teNumbers(work), []int64{value}) {
					t.Fatalf("published work: %v", teNumbers(work))
				}
				teWrite(t, s, teOutcome(work.Candidates[0], model, store.TopicEmbedSuccess))
			}
			if active, err := s.RecheckSemanticCatchUp(t.Context()); err != nil || active {
				t.Fatalf("completed addition did not end: %v, %v", active, err)
			}
			r.CatchUp = false
			tscWant(t, s, r, 0, 0)
		})
	}
}

func TestSemanticCatchUp_VectorDeletionOnRetiredAndLiveValues(t *testing.T) {
	for _, tc := range []struct {
		name, placement string
		retired         bool
	}{
		{"retired/between end read and write", "during end", true},
		{"retired/after end", "after end", true},
		{"cancelled upgrade/active", "before end", false},
		{"cancelled upgrade/between end read and write", "during end", false},
		{"cancelled upgrade/after end", "after end", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			s, _, clock := tpTimedIn(t, dir)
			other, _ := tpOpenIn(t, dir)
			other.SetClock(clock.Now)
			other.SetSleep(clock.Sleep)
			old, incoming := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta
			teModel(t, s, old)
			if err := s.SetActiveModelID(t.Context(), old); err != nil {
				t.Fatal(err)
			}
			var retiredID, retiredRows int64
			if tc.retired {
				seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicStoreDeleteVectorDeferredValues)
				retiredID = tpTopicID(t, s, tpOwnerA, tpKeyOne)
				retiredRows = int64(len(seed.ValueNumbers))
				if _, err := s.TestOnlySeedTopicVectors(t.Context(), tpVectorSeed(tpOwnerA, old, seed.ValueNumbers, tpVectorOf)); err != nil {
					t.Fatal(err)
				}
				if got := trmDelete(t, s, tpOwnerA, tpKeyOne); !got.Found || got.RowsDeleted || got.ValuesRemoved != retiredRows {
					t.Fatalf("deferred Topic deletion: %+v", got)
				}
				// These retained rows have no removal/collapse marks: retirement
				// comes from the deleted Topic, not a mark or a missing vector.
				if n := tpInt(t, s.DB(), `SELECT count(*) FROM topic_values WHERE topic_id=? AND vector_model=?
					AND removed=0 AND collapsed=0 AND removed_by IS NULL AND collapsed_by IS NULL`, retiredID, old); n != retiredRows {
					t.Fatalf("retained unmarked old-model rows=%d want=%d", n, retiredRows)
				}
			}
			live := tpDistinct(t, s, tpOwnerB, tpKeyTwo, testkit.TopicEmbedSingle).ValueNumbers[0]
			if err := s.RecordSemanticOffStart(t.Context()); err != nil {
				t.Fatal(err)
			}
			if err := s.RecordTopicModelAtUpgradeStart(t.Context(), incoming); err != nil {
				t.Fatal(err)
			}
			if err := s.EnterSemanticCatchUp(t.Context()); err != nil {
				t.Fatal(err)
			}
			r := store.SemanticCatchUpRecord{CatchUp: true, ValueCap: live, Total: 1}
			tscWant(t, s, r, 0, 1)
			// Ordinary work can record the incoming vector during message
			// upgrade, before the Topic re-embed phase can start.
			if state := tpassState(t, s); state.Phase != store.TopicPhaseMessageUpgrade || state.CurrentModel != incoming {
				t.Fatalf("upgrade state: %+v", state)
			}
			work := teWork(t, s, testkit.TopicEmbedSingle)
			if work.Model != incoming || !slices.Equal(teNumbers(work), []int64{live}) {
				t.Fatalf("ordinary work during upgrade: %+v", work)
			}
			if got := teWrite(t, s, teOutcome(work.Candidates[0], incoming, store.TopicEmbedSuccess)); got.Applied != 1 || got.Discarded != 0 {
				t.Fatalf("incoming vector outcome: %+v", got)
			}
			tscWant(t, s, r, 0, 0)
			if tc.placement == "after end" {
				if active, err := s.RecheckSemanticCatchUp(t.Context()); err != nil || active {
					t.Fatalf("end before model transition: active=%v err=%v", active, err)
				}
				r.CatchUp = false
				tscWant(t, s, r, 0, 0)
			}
			deleting, current := incoming, old
			if tc.retired {
				// A successful model transition can retire the old model while
				// its deleted Topic's physical value/vector rows still remain.
				if err := s.SetActiveModelID(t.Context(), incoming); err != nil {
					t.Fatal(err)
				}
				if started, err := s.StartTopicReembedPhase(t.Context(), incoming); err != nil || !started {
					t.Fatalf("start re-embed phase: started=%v err=%v", started, err)
				}
				check, err := s.CheckTopicReembedPhase(t.Context())
				if err != nil || !check.InPhase || !check.Holds {
					t.Fatalf("retired rows blocked phase: check=%+v err=%v", check, err)
				}
				if ended, err := s.EndTopicReembedPhase(t.Context(), check.PhaseNumber); err != nil || !ended {
					t.Fatalf("end re-embed phase: ended=%v err=%v", ended, err)
				}
				deleting, current = old, incoming
			} else if err := s.AbandonTopicModelUpgrade(t.Context(), old); err != nil {
				t.Fatal(err)
			}
			if state := tpassState(t, s); state.Phase != store.TopicPhaseSteady || state.CurrentModel != current || !slices.Equal(state.ModelList, []string{deleting}) {
				t.Fatalf("model reconciliation: %+v", state)
			}
			// An on-to-on start preserves the episode, including a cleared one.
			if err := s.EnterSemanticCatchUp(t.Context()); err != nil {
				t.Fatal(err)
			}
			tscWant(t, s, r, 0, 0)
			wantRemaining := int64(1)
			if tc.retired {
				wantRemaining = 0
			}
			deleted := false
			deleteVectors := func() {
				t.Helper()
				ctx, cancel := context.WithTimeout(t.Context(), testkit.ProbeBackstopTimeout)
				defer cancel()
				before := tpVectorCount(t, other.DB())
				batch, err := other.RunTopicVectorDeletionBatch(ctx)
				if err != nil || !batch.DidWork || batch.Ended || batch.RecordsCleared <= 0 || batch.VectorsRemoved != batch.RecordsCleared {
					t.Fatalf("obsolete-vector batch: %+v err=%v", batch, err)
				}
				deleted = true
				if got := tpVectorCount(t, other.DB()); got != before-batch.VectorsRemoved {
					t.Fatalf("physical vectors=%d want=%d", got, before-batch.VectorsRemoved)
				}
				if n := tpInt(t, other.DB(), `SELECT count(*) FROM topic_values`); n != retiredRows+1 {
					t.Fatalf("vector pass changed value population: %d want=%d", n, retiredRows+1)
				}
				if tc.retired {
					// The elapsed-work guard may stop a batch early; require its
					// actual committed clears, not a particular batch size.
					if n := tpInt(t, other.DB(), `SELECT count(*) FROM topic_values WHERE topic_id=? AND vector_model IS NULL`, retiredID); n != batch.RecordsCleared {
						t.Fatalf("retired NULL-vector records=%d want=%d", n, batch.RecordsCleared)
					}
				} else {
					if batch.RowsCovered != 1 || batch.RecordsCleared != 1 {
						t.Fatalf("single live value deletion: %+v", batch)
					}
					if row := teRead(t, other, live); row.Model.Valid || row.Failed {
						t.Fatalf("live value after vector clear: %+v", row)
					}
				}
				tscWant(t, other, r, 0, wantRemaining)
			}
			if tc.placement != "during end" {
				deleteVectors()
			}
			begins, stop := tscWatch(t, s, func(action sqlite3.AuthorizerActionCode, name, _ string, tx sqlite3.TxnState) sqlite3.AuthorizerReturnCode {
				if tc.placement == "during end" && !deleted && action == sqlite3.AUTH_TRANSACTION && name == "ROLLBACK" && tx == sqlite3.TXN_READ {
					deleteVectors()
				}
				return sqlite3.AUTH_OK
			})
			active, err := s.RecheckSemanticCatchUp(t.Context())
			stop()
			wantActive := !tc.retired && tc.placement == "before end"
			if err != nil || active != wantActive || !deleted {
				t.Fatalf("end after deletion: active=%v want=%v deleted=%v err=%v", active, wantActive, deleted, err)
			}
			if tc.placement == "during end" && !slices.Equal(*begins, []string{"BEGIN DEFERRED", "BEGIN IMMEDIATE"}) {
				t.Fatalf("end transaction sequence: %v", *begins)
			}
			r.CatchUp = wantActive
			tscWant(t, s, r, 0, wantRemaining)
			if !tc.retired {
				// Accepted cancellation limit: a live capped value is outstanding
				// again even if end already cleared the episode. Ordinary work
				// restores its vector without changing the caps or total.
				work = teWork(t, s, testkit.TopicEmbedSingle)
				if work.Model != old || !slices.Equal(teNumbers(work), []int64{live}) {
					t.Fatalf("ordinary work after cancellation: %+v", work)
				}
				if got := teWrite(t, s, teOutcome(work.Candidates[0], old, store.TopicEmbedSuccess)); got.Applied != 1 || got.Discarded != 0 {
					t.Fatalf("replacement vector outcome: %+v", got)
				}
				tscWant(t, s, r, 0, 0)
				if active, err := s.RecheckSemanticCatchUp(t.Context()); err != nil || active {
					t.Fatalf("end after replacement: active=%v err=%v", active, err)
				}
				r.CatchUp = false
				tscWant(t, s, r, 0, 0)
			}
		})
	}
}

func TestSemanticCatchUp_StagedMarksAndCleanupAcrossReadWriteWindows(t *testing.T) {
	for _, kind := range []string{"remove", "collapse"} {
		for _, state := range []store.TopicStageState{store.TopicStageStaging, store.TopicStagePublished, store.TopicStageAbandoned} {
			t.Run(kind+"/"+string(state), func(t *testing.T) {
				dir := t.TempDir()
				s, _, clock := tpTimedIn(t, dir)
				other, _ := tpOpenIn(t, dir)
				other.SetClock(clock.Now)
				other.SetSleep(clock.Sleep)
				teModel(t, s, testkit.UpgradeFakeModelIDAlpha)
				var publish, release func() error
				var stage, count, marked int64
				if kind == "remove" {
					values := testkit.TopicStoreBulkValues(testkit.TopicStoreRemoveDeferredValues + 1)
					tpSeed(t, s, tpOwnerA, tpKeyOne, tpSeedValues(values))
					r, id := tsrReady(t, s, tpKeyOne, values[:len(values)-1])
					stage, count, marked = id, int64(len(values)), int64(len(values)-1)
					publish = func() error { _, err := r.Publish(t.Context()); return err }
					release = func() error { return r.Release(t.Context()) }
				} else {
					into, from, _ := testkit.TopicMergeCollapseSet(1, testkit.TopicMergeOverLimit)
					testkit.SeedTopicMergeValues(t, s, tpOwnerA, into, from)
					m := tsmReady(t, s, tmReq())
					stage, count, marked = m.Lease().StageID(), int64(len(into)+len(from)), int64(len(from)-1)
					publish = func() error { _, err := m.Publish(t.Context()); return err }
					release = func() error { return m.Release(t.Context()) }
				}
				cap := tpInt(t, s.DB(), `SELECT max(value_number) FROM topic_values`)
				switch state {
				case store.TopicStagePublished:
					if err := publish(); err != nil {
						t.Fatal(err)
					}
					count -= marked
				case store.TopicStageAbandoned:
					if err := release(); err != nil {
						t.Fatal(err)
					}
				}
				if got := tlStageState(t, s.DB(), stage); got != state {
					t.Fatalf("stage=%s want=%s", got, state)
				}
				if err := s.RecordSemanticOffStart(t.Context()); err != nil {
					t.Fatal(err)
				}
				cleaned := false
				cleanup := func() {
					t.Helper()
					cleaned = true
					tscCleanup(t, other)
				}
				// Abandoned marks are cleared between entry's read and write. Their
				// removal cannot turn a counted value into new outstanding work.
				_, stop := tscWatch(t, s, func(a sqlite3.AuthorizerActionCode, name, _ string, tx sqlite3.TxnState) sqlite3.AuthorizerReturnCode {
					if state == store.TopicStageAbandoned && !cleaned && a == sqlite3.AUTH_TRANSACTION && name == "ROLLBACK" && tx == sqlite3.TXN_READ {
						cleanup()
					}
					return sqlite3.AUTH_OK
				})
				err := s.EnterSemanticCatchUp(t.Context())
				stop()
				if err != nil {
					t.Fatal(err)
				}
				r := store.SemanticCatchUpRecord{CatchUp: true, ValueCap: cap, Total: count}
				tscWant(t, s, r, 0, count)
				if active, err := s.RecheckSemanticCatchUp(t.Context()); err != nil || !active {
					t.Fatalf("marks falsely ended episode: %v, %v", active, err)
				}
				if state == store.TopicStageStaging {
					clock.Advance(3 * s.TopicLeasePeriod())
					if _, err := other.SweepExpiredTopicLeases(t.Context()); err != nil {
						t.Fatal(err)
					}
					if got := tlStageState(t, s.DB(), stage); got != store.TopicStageAbandoned {
						t.Fatalf("expired mark stage=%s", got)
					}
					cleanup()
					tscWant(t, s, r, 0, count)
				}
				// Complete only eligible values through real vector outcomes. In
				// the published cases, committed marks remain untouched until cleanup.
				ctx, cancel := context.WithTimeout(t.Context(), testkit.ProbeBackstopTimeout)
				defer cancel()
				for completed := int64(0); completed < count; {
					work, err := s.SelectTopicEmbedWork(ctx, min(testkit.TopicEmbedMixedBatch, int(count-completed)))
					if err != nil || len(work.Candidates) == 0 {
						t.Fatalf("select completion after %d of %d values: candidates=%d err=%v", completed, count, len(work.Candidates), err)
					}
					outcomes := make([]store.TopicEmbedOutcome, len(work.Candidates))
					for i, candidate := range work.Candidates {
						outcomes[i] = teOutcome(candidate, work.Model, store.TopicEmbedSuccess)
					}
					got, err := s.WriteTopicEmbedOutcomes(ctx, outcomes)
					if err != nil || got.Applied != len(outcomes) || got.Discarded != 0 {
						t.Fatalf("complete values: applied=%d discarded=%d want=%d err=%v", got.Applied, got.Discarded, len(outcomes), err)
					}
					completed += int64(got.Applied)
				}
				tscWant(t, s, r, 0, 0)
				beforeRows := tpInt(t, s.DB(), `SELECT count(*) FROM topic_values`)
				// Committed marks are physically reclaimed after the zero snapshot,
				// before its guarded clear. No cleanup write belongs to Catch-Up.
				_, stop = tscWatch(t, s, func(a sqlite3.AuthorizerActionCode, name, _ string, tx sqlite3.TxnState) sqlite3.AuthorizerReturnCode {
					if state == store.TopicStagePublished && !cleaned && a == sqlite3.AUTH_TRANSACTION && name == "ROLLBACK" && tx == sqlite3.TXN_READ {
						cleanup()
					}
					return sqlite3.AUTH_OK
				})
				active, err := s.RecheckSemanticCatchUp(t.Context())
				stop()
				if err != nil || active || !cleaned {
					t.Fatalf("cleanup/end active=%v cleaned=%v err=%v", active, cleaned, err)
				}
				r.CatchUp = false
				tscWant(t, s, r, 0, 0)
				if state == store.TopicStagePublished && tpInt(t, s.DB(), `SELECT count(*) FROM topic_values`) != beforeRows-marked {
					t.Fatal("committed marked rows not reclaimed exactly")
				}
				if n := tpInt(t, s.DB(), `SELECT count(*) FROM topic_values WHERE removed_by=? OR collapsed_by=?`, stage, stage); n != 0 {
					t.Fatalf("cleanup left %d stage marks", n)
				}
			})
		}
	}
}

func TestSemanticCatchUp_OperationsPreserveAllOtherData(t *testing.T) {
	dir := t.TempDir()
	s, _, _ := tpTimedIn(t, dir)
	model := testkit.UpgradeFakeModelIDAlpha
	teModel(t, s, model)
	if err := s.SetActiveModelID(t.Context(), model); err != nil {
		t.Fatal(err)
	}
	if err := availability.NewUpgradeStateWriter(s.DB()).SetInProgressFor(testkit.UpgradeFakeModelIDBeta, 2, 7); err != nil {
		t.Fatal(err)
	}
	pending := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicEmbedSingle)
	vector := tpDistinct(t, s, tpOwnerB, tpKeyTwo, testkit.TopicEmbedSingle)
	if _, err := s.TestOnlySeedTopicVectors(t.Context(), tpVectorSeed(tpOwnerB, model, vector.ValueNumbers, tpVectorOf)); err != nil {
		t.Fatal(err)
	}
	tscJob(t, s, "embed", "pending")
	if err := s.RecordSemanticOffStart(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, operation := range []string{"off", "entry", "positive end", "zero end"} {
		if operation == "zero end" {
			teExec(t, s, `UPDATE pending_work SET status='done'`)
			work := teWork(t, s, testkit.TopicEmbedSingle)
			if !slices.Equal(teNumbers(work), pending.ValueNumbers) {
				t.Fatalf("completion candidate = %v, want %v", teNumbers(work), pending.ValueNumbers)
			}
			if got := teWrite(t, s, teOutcome(work.Candidates[0], work.Model, store.TopicEmbedSuccess)); got.Applied != 1 || got.Discarded != 0 {
				t.Fatalf("completion was not applied: %+v", got)
			}
		}
		before := testkit.ReadStartupSnapshot(t, dir)
		_, stop := tscWatch(t, s, nil)
		var err error
		switch operation {
		case "off":
			err = s.RecordSemanticOffStart(t.Context())
		case "entry":
			err = s.EnterSemanticCatchUp(t.Context())
		default:
			var active bool
			active, err = s.RecheckSemanticCatchUp(t.Context())
			if active != (operation == "positive end") {
				t.Errorf("%s active=%v", operation, active)
			}
		}
		stop()
		if err != nil {
			t.Fatal(err)
		}
		after := testkit.ReadStartupSnapshot(t, dir)
		delete(before.Rows, "semantic_catch_up")
		delete(after.Rows, "semantic_catch_up")
		if !reflect.DeepEqual(after, before) {
			t.Fatalf("%s changed non-Catch-Up schema/data", operation)
		}
	}
}
