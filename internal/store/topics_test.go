package store_test

// Scope: the Topic store's write-safety primitives (Epic 6a; SR-2.2,
// SR-2.3, SR-8.1, SR-17.3 and SR-17.5, parts; Resolutions 15, 42 and 61)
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
// row-budget backstop; and every form of the test-only seeding entry
// point (values with and without a chosen hash, a seed larger than one
// transaction, recorded, unrecorded and re-seeded vectors, the
// refusals), each checked against totals recomputed from the rows.
//
// Not here: the schema (schema_test.go), statement plans
// (schema_plan_test.go), the owner usage read (topic_read_test.go), the
// operations' index rows and the transaction-record check of later
// Epics, and lookups through an outstanding merge (Epic 11).
//
// Package store_test, because package store tests cannot import testkit;
// the unexported primitives come through export_test.go. Keys, values,
// hashes, derived keys, vectors, phases and owners come from testkit
// (topics_fixture.go and the JSONL fixture), limits from the store's
// exported constants. Rows are read back with raw SQL on the store's
// own database.

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	sqlitevec "github.com/asg017/sqlite-vec-go-bindings/ncruces"

	"github.com/gabemahoney/recall/internal/store"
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

// tpOpen opens a store in t.TempDir(), closed on cleanup.
func tpOpen(t *testing.T) *store.Store {
	t.Helper()
	s, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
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
		s, err := store.Open(dir)
		if err != nil {
			t.Fatalf("store.Open: %v", err)
		}
		t.Cleanup(func() { _ = s.Close() })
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
	s := tpOpen(t)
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
	s := tpOpen(t)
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
	s := tpOpen(t)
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
	for _, st := range stats.Statements {
		if st.Table != store.TopicTableVectors || st.Kind != store.TopicStmtDelete || st.Form != store.TopicVectorPointDelete {
			t.Errorf("recorded statement %+v, want a vector point delete", st)
		}
	}
	if len(stats.Statements) != len(keys) {
		t.Errorf("%d statements for %d keys: want one point delete per key", len(stats.Statements), len(keys))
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
	s := tpOpen(t)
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
