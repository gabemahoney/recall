package store_test

// Tests of the Topic lexical read (store.ReadTopicLexical; SR-2.2, SR-2.3,
// SR-3.4, SR-6.2, SR-6.5; topic_lexical.go). The world is the testkit's
// search fixture (testkit.TopicSearchSeeds), seeded into the store as the
// store's test-only seeder writes it. The core flow (flags, cursors, errors)
// is core's topics_search_test.go; this file is what the store alone decides:
// the owner's own statistics and rows, the rows a word may match, the order
// and depth of the ranking, and that a read changes nothing.
//
// File name: SR-17.5 names topics_test.go for these tests; the store's Topic
// tests are split by Epic and capability (topic_remove_test.go,
// topic_purge_test.go), so this one carries the lexical read's name.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io/fs"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

const (
	// tlxExtra is how many extra matching values the statistics cases add
	// beside the world's.
	tlxExtra = 20
	// tlxMaxBatches bounds a clean-up drain.
	tlxMaxBatches = 100
)

// tlxHit is one result as a comparable value: every field a caller could see.
type tlxHit struct {
	Display  string
	Bytes    string
	Score    float64
	Position int64
	Number   int64
}

// tlxFold is the store's key for a written key: the folded form is the written
// form's lower case, or the fixture's own for the order keys.
func tlxFold(written string) store.TopicSeedKey {
	for _, k := range testkit.TopicReadOrderKeys {
		if k.Written == written {
			return k
		}
	}
	return store.TopicSeedKey{Written: written, Folded: strings.ToLower(written)}
}

// tlxSeedWorld seeds testkit.TopicSearchSeeds into owner.
func tlxSeedWorld(t *testing.T, s *store.Store, owner string) {
	t.Helper()
	for _, seed := range testkit.TopicSearchSeeds() {
		tpSeed(t, s, owner, tlxFold(seed.Key), tpSeedValues(seed.Values))
	}
}

// tlxQuery is a read of every Topic of owner, ranking and returning every
// match.
func tlxQuery(owner, text string) store.TopicLexicalQuery {
	return store.TopicLexicalQuery{Owner: owner, AllTopics: true, Text: text, Depth: math.MaxInt64, Take: math.MaxInt64}
}

// tlxIn is tlxQuery within the Topic of key.
func tlxIn(owner, key, text string) store.TopicLexicalQuery {
	q := tlxQuery(owner, text)
	q.AllTopics = false
	q.FoldedKey = tlxFold(key).Folded
	return q
}

func tlxRead(t *testing.T, s *store.Store, q store.TopicLexicalQuery) store.TopicLexicalPage {
	t.Helper()
	p, err := s.ReadTopicLexical(context.Background(), q)
	if err != nil {
		t.Fatalf("ReadTopicLexical(%q): %v", q.Text, err)
	}
	// Every existing matching, liveness, statistics, owner and cursor fixture
	// also checks the frozen pre-b.ctw statement, including unchanged score bits.
	legacy, err := store.ReadLegacyTopicLexicalForTest(t.Context(), s, q)
	if err != nil {
		t.Fatalf("legacy lexical oracle: %v", err)
	}
	tlxEqualBits(t, p, legacy)
	return p
}

func tlxHits(p store.TopicLexicalPage) []tlxHit {
	out := make([]tlxHit, len(p.Hits))
	for i, h := range p.Hits {
		out[i] = tlxHit{h.DisplayKey, string(h.Bytes), h.Score, h.Position, h.TopicNumber}
	}
	return out
}

// tlxPairs is the page's results as the fixture's expectations spell them.
func tlxPairs(p store.TopicLexicalPage) []testkit.TopicSearchHit {
	out := make([]testkit.TopicSearchHit, len(p.Hits))
	for i, h := range p.Hits {
		out[i] = testkit.TopicSearchHit{DisplayKey: h.DisplayKey, Value: string(h.Bytes)}
	}
	return out
}

// tlxSet is the (display key, value) pairs of a page, as set members.
func tlxSet(p store.TopicLexicalPage) map[string]bool {
	out := map[string]bool{}
	for _, h := range p.Hits {
		out[h.DisplayKey+"\x00"+string(h.Bytes)] = true
	}
	return out
}

// tlxWithout is hits without the ones holding any of the values.
func tlxWithout(hits []tlxHit, values [][]byte) []tlxHit {
	var out []tlxHit
	for _, h := range hits {
		if !slices.ContainsFunc(values, func(v []byte) bool { return string(v) == h.Bytes }) {
			out = append(out, h)
		}
	}
	return out
}

// tlxQueries is every query text of the fixture: each case's text, with and
// without its Topic, and in the any-word form.
func tlxQueries(owner string) []store.TopicLexicalQuery {
	var out []store.TopicLexicalQuery
	for _, c := range testkit.TopicSearchCases {
		q := tlxQuery(owner, c.Text)
		if c.Key != "" {
			q = tlxIn(owner, c.Key, c.Text)
		}
		out = append(out, q)
		q.Any = true
		out = append(out, q)
	}
	return out
}

func TestTopicLexicalOwnerScoping(t *testing.T) {
	s := tpOpen(t)
	tlxSeedWorld(t, s, tpOwnerA)
	queries := tlxQueries(tpOwnerA)
	before := make([]store.TopicLexicalPage, len(queries))
	for i, q := range queries {
		before[i] = tlxRead(t, s, q)
	}

	// Owner B holds the same keys and words, and more rows that match.
	tlxSeedWorld(t, s, tpOwnerB)
	tpSeed(t, s, tpOwnerB, tlxFold(testkit.TopicSearchKeyHarbor), tpSeedValues(testkit.TopicSearchBulkValues(testkit.TopicSearchWordA, tlxExtra)))
	for i, q := range queries {
		after := tlxRead(t, s, q)
		if got, want := tlxHits(after), tlxHits(before[i]); !slices.Equal(got, want) || after.Found != before[i].Found || after.TopicNumber != before[i].TopicNumber {
			t.Errorf("owner A's results for %q (key %q, any %v) with owner B present = %+v, want the bit-identical %+v", q.Text, q.FoldedKey, q.Any, got, want)
		}
	}

	a := tlxHits(tlxRead(t, s, tlxQuery(tpOwnerA, testkit.TopicSearchWordA)))
	b := tlxHits(tlxRead(t, s, tlxQuery(tpOwnerB, testkit.TopicSearchWordA)))
	if len(b) != len(a)+tlxExtra {
		t.Errorf("owner B has %d results for its own rows, want owner A's %d plus its %d extra", len(b), len(a), tlxExtra)
	}

	// An owner with no record, and a Topic the owner lacks, read as empty.
	if p := tlxRead(t, s, tlxQuery(tpOwnerA+"-none", testkit.TopicSearchWordA)); len(p.Hits) != 0 || !p.Found {
		t.Errorf("an owner without a record = %+v, want an empty all-Topics page", p)
	}
	missing := tlxIn(tpOwnerA, testkit.TopicSearchKeyHarbor, testkit.TopicSearchWordA)
	missing.FoldedKey = tpKeyOne.Folded
	if p := tlxRead(t, s, missing); p.Found || len(p.Hits) != 0 || p.TopicNumber != 0 {
		t.Errorf("a missing Topic = %+v, want not found and no results", p)
	}
}

func TestTopicLexicalScopeByNumber(t *testing.T) {
	s := tpOpen(t)
	tlxSeedWorld(t, s, tpOwnerA)
	byKey := tlxRead(t, s, tlxIn(tpOwnerA, testkit.TopicSearchKeyMeadow, testkit.TopicSearchWordC))
	if !byKey.Found || byKey.TopicNumber == 0 {
		t.Fatalf("a Topic by key = %+v, want found with its number", byKey)
	}
	q := tlxQuery(tpOwnerA, testkit.TopicSearchWordC)
	q.AllTopics, q.ByNumber, q.TopicNumber = false, true, byKey.TopicNumber
	byNumber := tlxRead(t, s, q)
	if !slices.Equal(tlxHits(byNumber), tlxHits(byKey)) || byNumber.TopicNumber != byKey.TopicNumber {
		t.Errorf("a Topic by number = %+v, want what its key reads, %+v", byNumber, byKey)
	}
	q.TopicNumber += int64(len(testkit.TopicSearchSeeds())) + 1
	if p := tlxRead(t, s, q); p.Found || len(p.Hits) != 0 {
		t.Errorf("an unused Topic number = %+v, want not found", p)
	}
}

// b.62o's rowid range can contain other Topics and owners. Exact membership,
// pending-source placement and owner-wide BM25 statistics must survive the
// seek. The frozen pre-b.ctw query independently checks both optimized scopes.
func TestTopicLexicalScopedMatchesAcrossTopics(t *testing.T) {
	s := tpOpen(t)
	seeds := testkit.TopicSearchSeeds()
	keys := [2]store.TopicSeedKey{tlxFold(seeds[0].Key), tlxFold(seeds[1].Key)}
	testkit.SeedTopicOutstandingMergeKeys(t, s, tpOwnerA, keys, seeds[0].Values, seeds[1].Values)
	// Insert outsiders before extending the target: their rowids lie inside
	// its min/max range. The source retains a collapsed duplicate as well.
	tpSeed(t, s, tpOwnerA, tlxFold(testkit.TopicSearchKeyOrchard), tpSeedValues(seeds[0].Values))
	tlxSeedWorld(t, s, tpOwnerB)
	tpAdd(t, s, tpOwnerA, keys[0], testkit.TopicSearchBulkValues(testkit.TopicSearchWordA, 1))
	stage := tsBegin(t, s, keys[0], testkit.TopicSearchBulkValues(testkit.TopicSearchWordE, 1))
	tsReady(t, stage)
	t.Cleanup(func() { _ = stage.Release(context.Background()) })

	for _, tc := range []struct{ name, text string }{
		{"value", testkit.TopicSearchWordA},
		{"two value words", testkit.TopicSearchWordA + " " + testkit.TopicSearchWordB},
		{"duplicate value words", testkit.TopicSearchWordA + " " + testkit.TopicSearchWordA},
		{"duplicate key words", testkit.TopicSearchWordC + " " + testkit.TopicSearchWordC},
		{"duplicate key and value", testkit.TopicSearchWordC + " " + testkit.TopicSearchWordA + " " + testkit.TopicSearchWordA},
		{"tokenless and value", testkit.TopicSearchWordA + " ..."},
		{"nul phrase", testkit.TopicSearchWordA + "\x00" + testkit.TopicSearchWordB},
		{"merged key", testkit.TopicSearchWordC},
		{"keys alone", keys[0].Written + " " + keys[1].Written},
		{"key and value", testkit.TopicSearchWordA + " " + testkit.TopicSearchWordC},
		{"key and two value words", testkit.TopicSearchWordC + " " + testkit.TopicSearchWordA + " " + testkit.TopicSearchWordB},
		{"key and absent value", testkit.TopicSearchWordC + " " + testkit.TopicSearchWordE},
		{"phrase", testkit.TopicSearchMultiTokenWord},
		{"phrase and value word", testkit.TopicSearchMultiTokenWord + " " + testkit.TopicSearchWordB},
		{"key and reversed phrase", testkit.TopicSearchWordC + " " + testkit.TopicSearchMultiTokenReversed},
		{"unpublished", testkit.TopicSearchWordE},
	} {
		for _, anyWord := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/any=%t", tc.name, anyWord), func(t *testing.T) {
				q := tlxQuery(tpOwnerA, tc.text)
				q.Any = anyWord
				all := tlxRead(t, s, q)
				legacy, err := store.ReadLegacyTopicLexicalForTest(t.Context(), s, q)
				if err != nil {
					t.Fatal(err)
				}
				// Compare bounded ranking and every cursor boundary independently:
				// using the new query's own cursor can hide a missing candidate.
				for _, depth := range []int64{1, 3, int64(len(legacy.Hits)) + 1} {
					bounded := q
					bounded.Depth, bounded.Take = depth, 1
					for i := int64(0); i <= depth; i++ {
						oldPage, err := store.ReadLegacyTopicLexicalForTest(t.Context(), s, bounded)
						if err != nil {
							t.Fatal(err)
						}
						current, err := s.ReadTopicLexical(t.Context(), bounded)
						if err != nil {
							t.Fatal(err)
						}
						tlxEqualBits(t, current, oldPage)
						if len(oldPage.Hits) == 0 {
							break
						}
						h := oldPage.Hits[0]
						bounded.Resume = true
						bounded.After = store.TopicLexicalPosition{Score: h.Score, FoldedKey: h.FoldedKey, Position: h.Position}
					}
				}
				want := slices.DeleteFunc(tlxHits(all), func(h tlxHit) bool { return h.Display != keys[0].Written })
				q.AllTopics, q.FoldedKey = false, keys[0].Folded
				p := tlxRead(t, s, q)
				if !p.Found || !slices.Equal(tlxHits(p), want) {
					t.Fatalf("scoped=%+v; filtered across=%+v; found=%t", tlxHits(p), want, p.Found)
				}
				for i, h := range p.Hits {
					if math.Float64bits(h.Score) != math.Float64bits(want[i].Score) {
						t.Fatalf("score bits changed for hit %d", i)
					}
				}
				// Resolve the same merged Topic through its source key and its
				// owner-local number; page by the actual score/key/position tuple.
				q.FoldedKey, q.Take = keys[1].Folded, 1
				var paged []tlxHit
				for range len(want) + 1 {
					page := tlxRead(t, s, q)
					if len(page.Hits) == 0 {
						break
					}
					paged = append(paged, tlxHits(page)...)
					h := page.Hits[len(page.Hits)-1]
					q.ByNumber, q.TopicNumber, q.Resume = true, p.TopicNumber, true
					q.After = store.TopicLexicalPosition{Score: h.Score, FoldedKey: h.FoldedKey, Position: h.Position}
				}
				if !slices.Equal(paged, want) {
					t.Errorf("cursor chain=%+v; want %+v", paged, want)
				}
			})
		}
	}
}

// TestTopicLexicalMatching is the all-words form over the fixture's cases:
// each word must match the value's row or its Topic's key document, a word
// only a key holds returns every value of its Topic, and a multi-token word
// matches inside one row.
func TestTopicLexicalMatching(t *testing.T) {
	s := tpOpen(t)
	tlxSeedWorld(t, s, tpOwnerA)
	for _, c := range testkit.TopicSearchCases {
		t.Run(c.Name, func(t *testing.T) {
			q := tlxQuery(tpOwnerA, c.Text)
			if c.Key != "" {
				q = tlxIn(tpOwnerA, c.Key, c.Text)
			}
			p := tlxRead(t, s, q)
			if !p.Found {
				t.Errorf("Found = false for a scope that exists")
			}
			got, want := tlxPairs(p), slices.Clone(c.Want)
			cmp := func(a, b testkit.TopicSearchHit) int {
				return strings.Compare(a.DisplayKey+"\x00"+a.Value, b.DisplayKey+"\x00"+b.Value)
			}
			slices.SortFunc(got, cmp)
			slices.SortFunc(want, cmp)
			if len(got)+len(want) > 0 && !slices.Equal(got, want) {
				t.Errorf("results (sorted) = %+v, want %+v", got, want)
			}
		})
	}
}

func TestTopicLexicalAnyWord(t *testing.T) {
	s := tpOpen(t)
	tlxSeedWorld(t, s, tpOwnerA)
	wa, wb, wc := testkit.TopicSearchWordA, testkit.TopicSearchWordB, testkit.TopicSearchWordC
	anyOf := func(text string) store.TopicLexicalPage {
		q := tlxQuery(tpOwnerA, text)
		q.Any = true
		return tlxRead(t, s, q)
	}

	// Any word in either row matches: the any-word results are the union of
	// the single-word results, a value row's or a key document's.
	for _, words := range [][2]string{{wa, wb}, {wa, wc}, {wb, wc}} {
		got := tlxSet(anyOf(words[0] + " " + words[1]))
		want := tlxSet(tlxRead(t, s, tlxQuery(tpOwnerA, words[0])))
		for k := range tlxSet(tlxRead(t, s, tlxQuery(tpOwnerA, words[1]))) {
			want[k] = true
		}
		if !tlxSetEqual(got, want) {
			t.Errorf("any of %q = %v, want the union %v", words, got, want)
		}
		if all := tlxRead(t, s, tlxQuery(tpOwnerA, words[0]+" "+words[1])); len(got) <= len(all.Hits) {
			t.Errorf("any of %q has %d results, want more than the all-words form's %d", words, len(got), len(all.Hits))
		}
	}

	// A multi-token word is one phrase inside one row, in either form.
	for _, text := range []string{testkit.TopicSearchMultiTokenReversed, testkit.TopicSearchMultiTokenReversed + " " + testkit.TopicSearchWordE} {
		if p := anyOf(text); len(p.Hits) != 0 {
			t.Errorf("any of %q = %+v, want no results: the phrase never spans the rows", text, tlxPairs(p))
		}
	}
	forward := anyOf(testkit.TopicSearchMultiTokenWord + " " + testkit.TopicSearchWordE)
	phrase := testkit.TopicSearchCases[slices.IndexFunc(testkit.TopicSearchCases, func(c testkit.TopicSearchCase) bool { return c.Text == testkit.TopicSearchMultiTokenWord })]
	if got, want := tlxPairs(forward), phrase.Want; !slices.Equal(got, want) {
		t.Errorf("any of the phrase and an absent word = %+v, want %+v", got, want)
	}

	// A value matching every word scores the same under both forms.
	text := wa + " " + wb
	allForm := tlxRead(t, s, tlxQuery(tpOwnerA, text))
	anyForm := anyOf(text)
	for _, h := range allForm.Hits {
		i := slices.IndexFunc(anyForm.Hits, func(o store.TopicLexicalHit) bool {
			return o.DisplayKey == h.DisplayKey && o.Position == h.Position
		})
		if i < 0 || anyForm.Hits[i].Score != h.Score {
			t.Errorf("value %q scores %v in the any-word form (found %v), want its all-words score %v", h.Bytes, anyForm.Hits[i].Score, i >= 0, h.Score)
		}
	}
	if len(allForm.Hits) == 0 {
		t.Errorf("the all-words form of %q found nothing", text)
	}
}

func tlxSetEqual(a, b map[string]bool) bool {
	if len(a) != len(b) {
		return false
	}
	for k := range a {
		if !b[k] {
			return false
		}
	}
	return true
}

func TestTopicLexicalTokenless(t *testing.T) {
	dir := t.TempDir()
	s, _ := tpOpenIn(t, dir)
	tlxSeedWorld(t, s, tpOwnerA)
	wa := testkit.TopicSearchWordA

	for _, w := range testkit.TopicSearchTokenlessWords {
		for _, anyForm := range []bool{false, true} {
			q := tlxQuery(tpOwnerA, w)
			q.Any = anyForm
			if p := tlxRead(t, s, q); !p.Found || len(p.Hits) != 0 {
				t.Errorf("tokenless word %q (any %v) = %+v, want an empty page", w, anyForm, p)
			}
		}
	}
	if p := tlxRead(t, s, tlxQuery(tpOwnerA, testkit.TopicSearchTokenlessOnlyText)); !p.Found || len(p.Hits) != 0 {
		t.Errorf("a tokenless-only query = %+v, want an empty page", p)
	}
	if p := tlxRead(t, s, tlxIn(tpOwnerA, testkit.TopicSearchKeyOrchard, testkit.TopicSearchTokenlessOnlyText)); !p.Found || len(p.Hits) != 0 {
		t.Errorf("a tokenless-only query within a Topic = %+v, want found and empty", p)
	}

	// A digits-only word is a token.
	digits := tlxRead(t, s, tlxQuery(tpOwnerA, testkit.TopicSearchDigitsWord))
	if got, want := tlxPairs(digits), []testkit.TopicSearchHit{{DisplayKey: testkit.TopicSearchKeyOrchard, Value: testkit.TopicSearchDigitsValue}}; !slices.Equal(got, want) {
		t.Errorf("the digits-only word = %+v, want %+v", got, want)
	}

	// A fixture word beside a tokenless one is the fixture word alone, with
	// bit-identical scores, wherever the tokenless word stands and in both
	// forms.
	for _, anyForm := range []bool{false, true} {
		alone := tlxQuery(tpOwnerA, wa)
		alone.Any = anyForm
		want := tlxHits(tlxRead(t, s, alone))
		if len(want) == 0 {
			t.Fatalf("the fixture word alone found nothing")
		}
		for _, w := range testkit.TopicSearchTokenlessWords {
			for _, text := range []string{wa + " " + w, w + " " + wa, w + " " + wa + " " + w} {
				q := alone
				q.Text = text
				if got := tlxHits(tlxRead(t, s, q)); !slices.Equal(got, want) {
					t.Errorf("%q (any %v) = %+v, want the fixture word's %+v", text, anyForm, got, want)
				}
			}
		}
	}

	// Detecting a tokenless word writes nothing to the database file.
	before := tlxSnapshot(t, dir)
	for _, text := range []string{testkit.TopicSearchTokenlessOnlyText, wa + " " + testkit.TopicSearchTokenlessPunct} {
		q := tlxQuery(tpOwnerA, text)
		if _, err := store.ReadTopicLexicalStateDir(context.Background(), dir, q); err != nil {
			t.Fatalf("state-directory read of %q: %v", text, err)
		}
	}
	if after := tlxSnapshot(t, dir); !tlxSetEqual(after, before) {
		t.Errorf("the state directory changed across tokenless reads: before %v, after %v", before, after)
	}
}

// tlxSnapshot is each file under dir, by path, as a digest of its name and
// content (the shared-memory file, which readers may touch, left out).
func tlxSnapshot(t *testing.T, dir string) map[string]bool {
	t.Helper()
	out := map[string]bool{}
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || strings.HasSuffix(path, "-shm") {
			return err
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		sum := sha256.Sum256(b)
		out[path+" "+hex.EncodeToString(sum[:])] = true
		return nil
	})
	if err != nil {
		t.Fatalf("snapshot of %s: %v", dir, err)
	}
	return out
}

func TestTopicLexicalStateDirMatchesOpenStore(t *testing.T) {
	dir := t.TempDir()
	s, _ := tpOpenIn(t, dir)
	tlxSeedWorld(t, s, tpOwnerA)
	q := tlxQuery(tpOwnerA, testkit.TopicSearchWordA)
	got, err := store.ReadTopicLexicalStateDir(context.Background(), dir, q)
	if err != nil {
		t.Fatalf("state-directory read: %v", err)
	}
	if want := tlxRead(t, s, q); !slices.Equal(tlxHits(got), tlxHits(want)) || len(got.Hits) == 0 {
		t.Errorf("state-directory results = %+v, want the open store's %+v", tlxHits(got), tlxHits(want))
	}
	empty, err := store.ReadTopicLexicalStateDir(context.Background(), t.TempDir(), q)
	if err != nil || len(empty.Hits) != 0 {
		t.Errorf("an empty state directory = %+v, err %v, want an empty page", empty, err)
	}
}

// TestTopicLexicalDepthAndOrder: the ranking is SR-6.5's order, Depth keeps
// exactly the top candidates, and a resume is strictly after a place.
func TestTopicLexicalDepthAndOrder(t *testing.T) {
	s := tpOpen(t)
	tlxSeedWorld(t, s, tpOwnerA)
	ctx := context.Background()

	// The tie set: equal scores, ordered by folded key then position.
	ties := tlxRead(t, s, tlxQuery(tpOwnerA, testkit.TopicSearchWordD))
	if got := tlxPairs(ties); !slices.Equal(got, testkit.TopicSearchTieHits) {
		t.Fatalf("tie results = %+v, want %+v", got, testkit.TopicSearchTieHits)
	}
	for _, h := range ties.Hits {
		if h.Score != ties.Hits[0].Score {
			t.Fatalf("tie scores differ: %v and %v", h.Score, ties.Hits[0].Score)
		}
	}

	// Score descending first: the world's full ranking for one word.
	full := tlxRead(t, s, tlxQuery(tpOwnerA, testkit.TopicSearchWordA))
	for i := 1; i < len(full.Hits); i++ {
		p, c := full.Hits[i-1], full.Hits[i]
		inOrder := p.Score > c.Score ||
			p.Score == c.Score && (p.FoldedKey < c.FoldedKey || p.FoldedKey == c.FoldedKey && p.Position < c.Position)
		if !inOrder {
			t.Errorf("results %d and %d are out of order: %+v then %+v", i-1, i, p, c)
		}
	}
	if len(full.Hits) < 3 || full.Hits[0].Score <= full.Hits[len(full.Hits)-1].Score {
		t.Fatalf("the world's ranking = %+v, want several results of more than one score", full.Hits)
	}
	better := testkit.TopicSearchHigherIsBetter
	if bi, wi := slices.IndexFunc(full.Hits, func(h store.TopicLexicalHit) bool { return string(h.Bytes) == better.Better }),
		slices.IndexFunc(full.Hits, func(h store.TopicLexicalHit) bool { return string(h.Bytes) == better.Worse }); bi < 0 || wi < 0 || full.Hits[bi].Score <= full.Hits[wi].Score {
		t.Errorf("score of %q (rank %d) vs %q (rank %d): higher must be better", better.Better, bi, better.Worse, wi)
	}

	for _, ranking := range []store.TopicLexicalPage{ties, full} {
		hits := ranking.Hits
		text := testkit.TopicSearchWordD
		if len(hits) == len(full.Hits) {
			text = testkit.TopicSearchWordA
		}
		// Depth n returns exactly the first n of the ranking.
		for n := 1; n <= len(hits)+1; n++ {
			q := tlxQuery(tpOwnerA, text)
			q.Depth = int64(n)
			if got, want := tlxHits(tlxRead(t, s, q)), tlxHits(store.TopicLexicalPage{Hits: hits[:min(n, len(hits))]}); !slices.Equal(got, want) {
				t.Errorf("%q at Depth %d = %+v, want the top %d: %+v", text, n, got, n, want)
			}
		}
		// Take bounds a page; a resume is strictly after the place, a tie
		// run included, and a deeper Depth never reorders a prefix.
		for i := range hits {
			q := tlxQuery(tpOwnerA, text)
			q.Resume, q.Take = true, 2
			q.After = store.TopicLexicalPosition{Score: hits[i].Score, FoldedKey: hits[i].FoldedKey, Position: hits[i].Position}
			rest := hits[i+1:]
			if got, want := tlxHits(tlxRead(t, s, q)), tlxHits(store.TopicLexicalPage{Hits: rest[:min(2, len(rest))]}); !slices.Equal(got, want) {
				t.Errorf("%q resumed after result %d = %+v, want %+v", text, i, got, want)
			}
			q.Depth = int64(i + 2)
			if got := tlxRead(t, s, q).Hits; len(got) > 1 {
				t.Errorf("%q resumed after result %d at Depth %d returned %d results, want at most 1: the depth counts from the top", text, i, q.Depth, len(got))
			}
		}
	}

	// Depth and Take below 1 return nothing, not an error.
	for _, q := range []store.TopicLexicalQuery{
		func() store.TopicLexicalQuery {
			q := tlxQuery(tpOwnerA, testkit.TopicSearchWordA)
			q.Depth = 0
			return q
		}(),
		func() store.TopicLexicalQuery {
			q := tlxQuery(tpOwnerA, testkit.TopicSearchWordA)
			q.Take = 0
			return q
		}(),
	} {
		if p, err := s.ReadTopicLexical(ctx, q); err != nil || len(p.Hits) != 0 || !p.Found {
			t.Errorf("Depth %d, Take %d = %+v, err %v, want an empty found page", q.Depth, q.Take, p, err)
		}
	}
}

// TestTopicLexicalStatistics: each owner ranks by its own rows, and a staged
// or purge-pending value's row counts in the statistics but never matches.
// The twin has the same rows live: its results minus the extra values are the
// owner's, bit for bit.
func TestTopicLexicalStatistics(t *testing.T) {
	wa := testkit.TopicSearchWordA
	texts := []string{wa, wa + " " + testkit.TopicSearchWordB, testkit.TopicSearchWordC, wa + " " + testkit.TopicSearchWordC}
	harbor := tlxFold(testkit.TopicSearchKeyHarbor)

	readAll := func(t *testing.T, s *store.Store, owner string) [][]tlxHit {
		var out [][]tlxHit
		for _, text := range texts {
			out = append(out, tlxHits(tlxRead(t, s, tlxQuery(owner, text))))
			out = append(out, tlxHits(tlxRead(t, s, tlxIn(owner, harbor.Written, text))))
		}
		return out
	}
	// alone is a store holding only the world, for owner A: the statistics
	// without the extra rows.
	alone := func(t *testing.T) [][]tlxHit {
		s := tpOpen(t)
		tlxSeedWorld(t, s, tpOwnerA)
		return readAll(t, s, tpOwnerA)
	}
	// equalWithout fails unless got is want with the extra values left out.
	equalWithout := func(t *testing.T, got, want [][]tlxHit, extra [][]byte, what string) {
		t.Helper()
		for i := range got {
			if w := tlxWithout(want[i], extra); !slices.Equal(got[i], w) {
				t.Errorf("%s: %q scoped=%t = %+v, want the twin's results without the extra values, %+v", what, texts[i/2], i%2 != 0, got[i], w)
			}
			for _, h := range got[i] {
				if slices.ContainsFunc(extra, func(v []byte) bool { return string(v) == h.Bytes }) {
					t.Errorf("%s: %q matched the extra value %q", what, texts[i/2], h.Bytes)
				}
			}
		}
	}

	t.Run("a staged add", func(t *testing.T) {
		s := tpOpen(t)
		extra := testkit.TopicSearchBulkValues(wa, tlxExtra)
		tlxSeedWorld(t, s, tpOwnerA)
		tlxSeedWorld(t, s, tpOwnerB)
		tpSeed(t, s, tpOwnerB, harbor, tpSeedValues(extra))
		a := tsBegin(t, s, harbor, extra)
		tsReady(t, a)

		staged, twin := readAll(t, s, tpOwnerA), readAll(t, s, tpOwnerB)
		equalWithout(t, staged, twin, extra, "staged")
		if again := readAll(t, s, tpOwnerA); !slices.EqualFunc(again, staged, slices.Equal) {
			t.Errorf("a repeat search over unchanged data = %+v, want %+v", again, staged)
		}
		if slices.EqualFunc(staged, alone(t), slices.Equal) {
			t.Errorf("staged rows left the statistics unchanged: results equal those of an owner without them")
		}

		if _, err := a.Publish(context.Background()); err != nil {
			t.Fatalf("publish: %v", err)
		}
		published := readAll(t, s, tpOwnerA)
		if !slices.EqualFunc(published, twin, slices.Equal) {
			t.Errorf("after publish = %+v, want the twin's, same rows live: %+v", published, twin)
		}
		if again := readAll(t, s, tpOwnerA); !slices.EqualFunc(again, published, slices.Equal) {
			t.Errorf("a repeat after publish = %+v, want %+v", again, published)
		}
	})

	t.Run("an abandoned add", func(t *testing.T) {
		s := tpOpen(t)
		tlxSeedWorld(t, s, tpOwnerA)
		want := readAll(t, s, tpOwnerA)
		a := tsBegin(t, s, harbor, testkit.TopicSearchBulkValues(wa, tlxExtra))
		tsReady(t, a)
		if err := a.Release(context.Background()); err != nil {
			t.Fatalf("release: %v", err)
		}
		for range tlxMaxBatches {
			if _, _, more := tcuStep(t, s); !more {
				break
			}
		}
		if got := readAll(t, s, tpOwnerA); !slices.EqualFunc(got, want, slices.Equal) {
			t.Errorf("after the abandoned stage was purged = %+v, want the world's own %+v", got, want)
		}
	})

	t.Run("a remove awaiting purge", func(t *testing.T) {
		s, _, _ := tpOpenTimed(t)
		extra := testkit.TopicSearchBulkValues(wa, testkit.TopicStoreRemoveDeferredValues)
		tlxSeedWorld(t, s, tpOwnerA)
		tlxSeedWorld(t, s, tpOwnerB)
		tpSeed(t, s, tpOwnerA, harbor, tpSeedValues(extra))
		tpSeed(t, s, tpOwnerB, harbor, tpSeedValues(extra))
		twinBefore := readAll(t, s, tpOwnerB)
		trmRemove(t, s, tpOwnerA, harbor, extra)
		if _, found, err := s.FindTopicCleanup(context.Background()); err != nil || !found {
			t.Fatalf("clean-up outstanding after the remove = %v, err %v, want pending work", found, err)
		}

		pending := readAll(t, s, tpOwnerA)
		equalWithout(t, pending, twinBefore, extra, "purge-pending")
		if slices.EqualFunc(pending, alone(t), slices.Equal) {
			t.Errorf("purge-pending rows left the statistics unchanged")
		}
		if again := readAll(t, s, tpOwnerA); !slices.EqualFunc(again, pending, slices.Equal) {
			t.Errorf("a repeat search over unchanged data = %+v, want %+v", again, pending)
		}

		drained := false
		for range tlxMaxBatches {
			if _, _, more := tcuStep(t, s); !more {
				drained = true
				break
			}
		}
		if !drained {
			t.Fatalf("clean-up did not finish in %d batches", tlxMaxBatches)
		}
		if got, want := readAll(t, s, tpOwnerA), alone(t); !slices.EqualFunc(got, want, slices.Equal) {
			t.Errorf("after the purge = %+v, want the world's own statistics, %+v", got, want)
		}
		if got := readAll(t, s, tpOwnerB); !slices.EqualFunc(got, twinBefore, slices.Equal) {
			t.Errorf("the other owner's results changed with this owner's clean-up: %+v, want %+v", got, twinBefore)
		}
	})
}

// TestTopicLexicalReadsChangeNothing: no Topic transaction runs for a read,
// and no row a Topic transaction owns changes.
func TestTopicLexicalReadsChangeNothing(t *testing.T) {
	s, rec := tpOpenRecorded(t)
	tlxSeedWorld(t, s, tpOwnerA)
	txs, state := len(rec.Records()), tpState(t, s.DB())
	for _, q := range tlxQueries(tpOwnerA) {
		tlxRead(t, s, q)
	}
	tlxRead(t, s, tlxQuery(tpOwnerA, testkit.TopicSearchTokenlessOnlyText))
	if got := len(rec.Records()); got != txs {
		t.Errorf("reads ran %d Topic transactions, want none", got-txs)
	}
	if got := tpState(t, s.DB()); got != state {
		t.Errorf("reads changed the database: %+v, want %+v", got, state)
	}
}

const (
	// tlxScaleValues is how many values the scale guard seeds into one Topic.
	tlxScaleValues = 5000
	// tlxScaleCeiling is the generous bound on each scale read. The reads take
	// tens of milliseconds; a per-candidate bm25() (quadratic in the matches)
	// took seconds at this size, so the guard catches that regression and is no
	// latency SLA.
	tlxScaleCeiling = 2 * time.Second
)

// TestTopicLexicalScaleGuard seeds thousands of values in one Topic, nearly
// all holding a common word, and reads them through a cross-Topic all-words
// search and a two-word any-word search. Each must finish within a generous
// ceiling and return the right top results: a guard against the score being
// computed per candidate (quadratic in the matches), not a latency figure.
func TestTopicLexicalScaleGuard(t *testing.T) {
	s := tpOpen(t)
	vals := make([]store.TopicSeedValue, tlxScaleValues)
	for i := range vals {
		text := fmt.Sprintf("common shared word number%d", i)
		if i%1000 == 0 {
			text += " rareterm"
		}
		vals[i] = store.TopicSeedValue{Bytes: []byte(text)}
	}
	tpSeed(t, s, tpOwnerA, tlxFold("Scale Key"), vals)
	tpSeed(t, s, tpOwnerA, tlxFold("Other Key"), tpSeedValues([][]byte{[]byte("common elsewhere value")}))

	const depth, take = 1001, 1000
	for _, c := range []struct {
		name string
		text string
		any  bool
		want int // hits returned: take, bounded by the matches
	}{
		{"cross-Topic all-words", "common shared", false, take},
		{"two-word any-word", "common rareterm", true, take},
		{"rare word all-words", "common rareterm", false, tlxScaleValues / 1000},
	} {
		t.Run(c.name, func(t *testing.T) {
			q := tlxQuery(tpOwnerA, c.text)
			q.Any, q.Depth, q.Take = c.any, depth, take
			start := time.Now()
			p, err := s.ReadTopicLexical(t.Context(), q)
			elapsed := time.Since(start)
			if err != nil {
				t.Fatal(err)
			}
			// Keep the frozen oracle outside the production read's timing.
			legacy, err := store.ReadLegacyTopicLexicalForTest(t.Context(), s, q)
			if err != nil {
				t.Fatal(err)
			}
			tlxEqualBits(t, p, legacy)
			t.Logf("%d values, %q: %d hits in %v", tlxScaleValues+1, c.text, len(p.Hits), elapsed)
			if elapsed > tlxScaleCeiling {
				t.Errorf("read took %v, over the %v ceiling: the score is no longer computed once per statement", elapsed, tlxScaleCeiling)
			}
			if len(p.Hits) != c.want {
				t.Fatalf("%d hits, want %d", len(p.Hits), c.want)
			}
			for i := 1; i < len(p.Hits); i++ {
				if p.Hits[i].Score > p.Hits[i-1].Score {
					t.Fatalf("hit %d scores %v above hit %d (%v): not in score order", i, p.Hits[i].Score, i-1, p.Hits[i-1].Score)
				}
			}
			if c.name == "two-word any-word" && !strings.Contains(string(p.Hits[0].Bytes), "rareterm") {
				t.Errorf("top hit %q holds no rare word, the higher-scoring match", p.Hits[0].Bytes)
			}
		})
	}
}

// TestTopicLexicalCancelledContextLeavesLaterSearchesWorking: a search whose
// context is cancelled before the call fails (or returns) without harming the
// store, and the searches after it on the same store answer correctly. The
// query-word tokenizer runs detached from the caller's cancellation, so a
// cancelled caller must not discard its in-memory database.
func TestTopicLexicalCancelledContextLeavesLaterSearchesWorking(t *testing.T) {
	s := tpOpen(t)
	tlxSeedWorld(t, s, tpOwnerA)
	queries := tlxQueries(tpOwnerA)
	want := make([][]tlxHit, len(queries))
	for i, q := range queries {
		want[i] = tlxHits(tlxRead(t, s, q))
	}

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	for _, q := range queries {
		// Cancelled before the call: an error is the expected outcome and no
		// panic is; what matters is the searches that follow.
		_, _ = s.ReadTopicLexical(cancelled, q)
	}
	// Cancelled while the call runs.
	for i := 0; i < 20; i++ {
		ctx, cancelLater := context.WithTimeout(context.Background(), time.Duration(i)*50*time.Microsecond)
		_, _ = s.ReadTopicLexical(ctx, queries[i%len(queries)])
		cancelLater()
	}

	for i, q := range queries {
		got := tlxHits(tlxRead(t, s, q))
		if !slices.Equal(got, want[i]) {
			t.Errorf("search %q after cancelled searches = %v, want %v", q.Text, got, want[i])
		}
	}
}

// tlxEqualBits checks every observable field, including folded-key ordering
// and the score bits persisted in cursors (float equality alone misses -0).
func tlxEqualBits(t *testing.T, got, want store.TopicLexicalPage) {
	t.Helper()
	if got.Found != want.Found || got.TopicNumber != want.TopicNumber || len(got.Hits) != len(want.Hits) {
		t.Fatalf("page shape got=%+v want=%+v", got, want)
	}
	for i, h := range got.Hits {
		w := want.Hits[i]
		if string(h.Bytes) != string(w.Bytes) || h.TopicNumber != w.TopicNumber || h.DisplayKey != w.DisplayKey || h.FoldedKey != w.FoldedKey || h.Position != w.Position || math.Float64bits(h.Score) != math.Float64bits(w.Score) {
			t.Fatalf("hit %d got=%+v scorebits=%x want=%+v scorebits=%x", i, h, math.Float64bits(h.Score), w, math.Float64bits(w.Score))
		}
	}
}

// b.ctw's direct value cursor must preserve owner-wide phrase statistics,
// duplicate/token-equivalent words, ranking depth and every cursor boundary.
// Keys deliberately contain no vocabulary word, so production selects that
// path. Expected pages and resume positions come from the frozen old SQL.
func TestTopicLexicalValueOnlyLegacyEquivalence(t *testing.T) {
	s := tpOpen(t)
	rng := rand.New(rand.NewSource(37))
	vocab := []string{"the", "team", "café", "cafe", "alpha-beta", "alpha", "beta", "coöperate", "123", "αβ"}
	for topic := range 3 {
		values := make([]store.TopicSeedValue, 80)
		for i := range values {
			words := make([]string, 4+rng.Intn(35))
			for j := range words {
				words[j] = vocab[rng.Intn(len(vocab))]
			}
			values[i].Bytes = []byte(strings.Join(words, " "))
		}
		tpSeed(t, s, tpOwnerA, tlxFold(fmt.Sprintf("unrelated-key-%d", topic)), values)
	}
	for i := range 160 {
		words := make([]string, 1+rng.Intn(5))
		for j := range words {
			words[j] = vocab[rng.Intn(len(vocab))]
		}
		q := store.TopicLexicalQuery{Owner: tpOwnerA, AllTopics: true, Text: strings.Join(words, " "), Any: i%2 == 0, Depth: 19, Take: 7}
		for page := range 4 {
			want, err := store.ReadLegacyTopicLexicalForTest(t.Context(), s, q)
			if err != nil {
				t.Fatalf("case=%d page=%d query=%q: %v", i, page, q.Text, err)
			}
			got, err := s.ReadTopicLexical(t.Context(), q)
			if err != nil {
				t.Fatalf("case=%d page=%d query=%q: %v", i, page, q.Text, err)
			}
			tlxEqualBits(t, got, want)
			if len(want.Hits) == 0 {
				break
			}
			h := want.Hits[len(want.Hits)-1]
			q.Resume = true
			q.After = store.TopicLexicalPosition{Score: h.Score, FoldedKey: h.FoldedKey, Position: h.Position}
		}
	}
}
