package core_test

// Scope: core's Topic search (core.TopicSearch and TopicSearchStateDir,
// lexical mode; SR-4.4, SR-5.9, SR-6.1, SR-6.5, SR-7.1 to SR-7.3, SR-9.1 to
// SR-9.5), over the testkit's search world (testkit.TopicSearchSeeds) seeded
// through core add. Both core forms run each case.
//
//   - ..._MatchingCases: the hand-worked cases: every word must match the
//     value or its Topic's keys, a key-only word returns every value of its
//     Topic, a multi-token word never spans the rows, matching ignores case
//     and accents but not the sharp s, a digits-only word is a token.
//   - ..._Tokenless: a tokenless word beside a fixture word changes nothing,
//     bit for bit; a tokenless-only query is an empty page, not an error.
//   - ..._ScoresEqualMessageLexicalSearch: with no query word in the keys, the
//     scores equal Store.LexicalSearch's on a clean message corpus.
//   - ..._ScoreIsAdditiveOverTheKeyDocument and ..._HigherScoreIsBetter.
//   - ..._OrderIsScoreThenFoldedKeyThenPosition: SR-6.5's order, which
//     neither creation order nor written-key order nor recency decides.
//   - ..._FoundAndResultShape: `found` only within a Topic, `display_key`
//     only across Topics, any casing of the key, a missing Topic.
//   - ..._ChainsResumeStrictlyAfter, ..._DeletedTopicMidChain,
//     ..._DefaultChainStopsAtTheBudget, ..._SpentBudgetCursor: paging.
//
// Semantic extensions cover seeded distances and RRF scores, lexical-only
// membership, complete tied chains, per-page singleton/no-truncation embeds,
// counts, model refresh, deletion during a chain and owner-independent scores.
// Abandoned stage marks and deferred merge placement remain outstanding while
// seeded live values rank with their visible keys, model, phase and key version.
//
// Not here: error texts and tiers (topics_errors_test.go), the identity
// matrix (topics_identity_test.go), cursor codec and binding
// (cursor_test.go), isolation from another bot's data
// (topics_isolation_test.go), the store's ranking (internal/store).
//
// Helpers use the TQ suffix and reuse addEnvTO (topics_ops_test.go).

import (
	"bytes"
	"context"
	"database/sql"
	"math"
	"slices"
	"strings"
	"testing"

	sqlitevec "github.com/asg017/sqlite-vec-go-bindings/ncruces"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// searchEnvTQ is an enforced connector deployment whose owner holds the
// search world. other is a second owner, seeded by the cases that need one.
type searchEnvTQ struct {
	*addEnvTO
	owner, other string
}

func newSearchEnvTQ(t *testing.T) *searchEnvTQ {
	t.Helper()
	e := &searchEnvTQ{addEnvTO: newAddEnvTO(t), owner: testkit.TopicUsageBotOne.Owner, other: testkit.TopicUsageBotTwo.Owner}
	e.seedTQ(t, e.owner, testkit.TopicSearchSeeds())
	return e
}

// seedTQ adds seeds for owner through core.
func (e *searchEnvTQ) seedTQ(t *testing.T, owner string, seeds []testkit.TopicCoreSeed) {
	t.Helper()
	testkit.SeedTopicsThroughCore(t, e.fx.h.Store, e.d, e.fx.secrets.admin.Reveal(), owner, seeds)
}

// searchFormTQ is one core form of the search operation.
type searchFormTQ struct {
	name string
	call func(e *searchEnvTQ, req core.TopicSearchRequest, opts ...core.TopicOption) (core.TopicSearchResult, error)
}

var searchFormsTQ = []searchFormTQ{
	{"open store", func(e *searchEnvTQ, req core.TopicSearchRequest, opts ...core.TopicOption) (core.TopicSearchResult, error) {
		return core.TopicSearch(context.Background(), e.fx.h.Store, req, append([]core.TopicOption{core.WithTopicDeployment(e.d)}, opts...)...)
	}},
	{"state directory", func(e *searchEnvTQ, req core.TopicSearchRequest, opts ...core.TopicOption) (core.TopicSearchResult, error) {
		return core.TopicSearchStateDir(context.Background(), e.fx.h.StateDir, req, append([]core.TopicOption{core.WithTopicDeployment(e.d)}, opts...)...)
	}},
}

// reqTQ is a lexical search of text as owner, over every Topic.
func reqTQ(owner, text string, mutate ...func(*core.TopicSearchRequest)) core.TopicSearchRequest {
	req := core.TopicSearchRequest{
		TopicRequest: core.TopicRequest{Caller: core.DeclareCaller(owner)},
		Text:         text, TextSupplied: true,
		Mode: core.TopicSearchModeLexical, ModeSupplied: true,
	}
	for _, m := range mutate {
		m(&req)
	}
	return req
}

func inTopicTQ(key string) func(*core.TopicSearchRequest) {
	return func(r *core.TopicSearchRequest) { r.Key, r.KeySupplied = key, true }
}

func pagingTQ(k, maxTotal int64) func(*core.TopicSearchRequest) {
	return func(r *core.TopicSearchRequest) {
		if k > 0 {
			r.K, r.KSupplied = k, true
		}
		if maxTotal > 0 {
			r.MaxTotal, r.MaxTotalSupplied = maxTotal, true
		}
	}
}

// defaultPagingTQ leaves k and max_total unsupplied.
func defaultPagingTQ(r *core.TopicSearchRequest) {
	r.K, r.KSupplied, r.MaxTotal, r.MaxTotalSupplied = 0, false, 0, false
}

// cursorReqTQ is the call that presents cursor as owner.
func cursorReqTQ(owner, cursor string) core.TopicSearchRequest {
	return core.TopicSearchRequest{
		TopicRequest:    core.TopicRequest{Caller: core.DeclareCaller(owner)},
		TopicPageParams: core.TopicPageParams{Cursor: cursor, CursorSupplied: true},
	}
}

func (e *searchEnvTQ) runTQ(t *testing.T, f searchFormTQ, req core.TopicSearchRequest) core.TopicSearchResult {
	t.Helper()
	res, err := f.call(e, req)
	if err != nil {
		t.Fatalf("%s: search %q: %v", f.name, req.Text, err)
	}
	return res
}

// walkTQ follows req's chain from its first page to its last, with owner
// presenting each cursor.
func (e *searchEnvTQ) walkTQ(t *testing.T, f searchFormTQ, owner string, req core.TopicSearchRequest) []core.TopicSearchResult {
	t.Helper()
	var pages []core.TopicSearchResult
	for len(pages) < 1000 {
		res := e.runTQ(t, f, req)
		pages = append(pages, res)
		if !res.HasMore {
			if res.Cursor != "" {
				t.Fatalf("the last page carries a cursor")
			}
			return pages
		}
		if res.Cursor == "" {
			t.Fatalf("page %d has more but no cursor", len(pages))
		}
		req = cursorReqTQ(owner, res.Cursor)
	}
	t.Fatalf("the chain does not end")
	return nil
}

// rowsTQ is every row of pages, in order.
func rowsTQ(pages []core.TopicSearchResult) []core.TopicSearchRow {
	var out []core.TopicSearchRow
	for _, p := range pages {
		out = append(out, p.Results...)
	}
	return out
}

// pairKeyTQ is a row as the fixture spells it, with within as the display key
// of a within-Topic search (whose rows carry none).
func pairsTQ(rows []core.TopicSearchRow, within string) []testkit.TopicSearchHit {
	out := make([]testkit.TopicSearchHit, len(rows))
	for i, r := range rows {
		key := r.DisplayKey
		if within != "" {
			key = within
		}
		out[i] = testkit.TopicSearchHit{DisplayKey: key, Value: r.Value}
	}
	return out
}

func sortPairsTQ(p []testkit.TopicSearchHit) {
	slices.SortFunc(p, func(a, b testkit.TopicSearchHit) int {
		return strings.Compare(a.DisplayKey+"\x00"+a.Value, b.DisplayKey+"\x00"+b.Value)
	})
}

func scoreBitsTQ(f float64) uint64 { return math.Float64bits(f) }

// scoreOfTQ is the score of the row holding value under displayKey.
func scoreOfTQ(t *testing.T, rows []core.TopicSearchRow, displayKey, value string) float64 {
	t.Helper()
	for _, r := range rows {
		if r.DisplayKey == displayKey && r.Value == value {
			return r.Score
		}
	}
	t.Fatalf("no result %q under %q in %+v", value, displayKey, rows)
	return 0
}

func TestTopicsSearch_MatchingCases(t *testing.T) {
	e := newSearchEnvTQ(t)
	for _, f := range searchFormsTQ {
		for _, c := range testkit.TopicSearchCases {
			t.Run(f.name+"/"+c.Name, func(t *testing.T) {
				var mutate []func(*core.TopicSearchRequest)
				if c.Key != "" {
					mutate = append(mutate, inTopicTQ(c.Key))
				}
				res := e.runTQ(t, f, reqTQ(e.owner, c.Text, mutate...))
				if res.HasMore || res.MoreBeyondBudget || res.Cursor != "" {
					t.Errorf("page = %+v, want one final page", res)
				}
				if (c.Key != "") != (res.Found != nil) || (res.Found != nil && !*res.Found) {
					t.Errorf("found = %v for key %q, want true exactly within a Topic", res.Found, c.Key)
				}
				got, want := pairsTQ(res.Results, c.Key), slices.Clone(c.Want)
				sortPairsTQ(got)
				sortPairsTQ(want)
				if len(got)+len(want) > 0 && !slices.Equal(got, want) {
					t.Errorf("results (sorted) = %+v, want %+v", got, want)
				}
				for _, r := range res.Results {
					if r.Score <= 0 {
						t.Errorf("result %q has score %v, want a positive match score", r.Value, r.Score)
					}
				}
			})
		}
	}
}

func TestTopicsSearch_MergedKeyDocumentsMatchAllAndOnlyMergedValues(t *testing.T) {
	for form, f := range searchFormsTQ {
		t.Run(f.name, func(t *testing.T) {
			e := &searchEnvTQ{addEnvTO: newAddEnvTO(t), owner: testkit.TopicUsageBotOne.Owner, other: testkit.TopicUsageBotTwo.Owner}
			into, from, want := testkit.TopicMergeCollapseSet(2, 2)
			mergeSeedTO(t, e.addEnvTO, e.owner, into, from)
			if _, err := mergeCallTO(t, e.addEnvTO, form, testkit.CoreTopicMergeRequest(core.DeclareCaller(e.owner), testkit.TopicStoreKeys[0].Written, testkit.TopicStoreKeys[1].Written)); err != nil {
				t.Fatal(err)
			}
			for _, text := range []string{testkit.TopicAliasCapybara, testkit.TopicAliasPlatypus} {
				for _, within := range []bool{false, true} {
					r := reqTQ(e.owner, text)
					if within {
						inTopicTQ(testkit.TopicAliasCapybara)(&r)
					}
					got := e.runTQ(t, f, r)
					if len(got.Results) != len(want) {
						t.Fatalf("search returned %d values, want %d", len(got.Results), len(want))
					}
					seen := map[string]bool{}
					for _, hit := range got.Results {
						if seen[hit.Value] {
							t.Fatal("collapsed value returned twice")
						}
						seen[hit.Value] = true
						if !within && hit.DisplayKey != testkit.TopicStoreKeys[0].Written {
							t.Fatal("former source document yielded a row")
						}
					}
					for _, v := range want {
						if !seen[string(v)] {
							t.Fatal("merged value absent from key-only query")
						}
					}
				}
			}
		})
	}
}

func TestTopicsSearch_Tokenless(t *testing.T) {
	e := newSearchEnvTQ(t)
	wa := testkit.TopicSearchWordA
	for _, f := range searchFormsTQ {
		t.Run(f.name, func(t *testing.T) {
			alone := e.runTQ(t, f, reqTQ(e.owner, wa))
			if len(alone.Results) == 0 {
				t.Fatalf("premise: the fixture word alone found nothing")
			}
			for _, w := range testkit.TopicSearchTokenlessWords {
				for _, text := range []string{wa + " " + w, w + " " + wa} {
					got := e.runTQ(t, f, reqTQ(e.owner, text))
					if !slices.Equal(got.Results, alone.Results) || got.HasMore != alone.HasMore {
						t.Errorf("%q = %+v, want the fixture word's %+v with bit-identical scores", text, got.Results, alone.Results)
					}
				}
			}
			// A Topic whose keys and values cover every other word still matches.
			if got := e.runTQ(t, f, reqTQ(e.owner, testkit.TopicSearchWordA+" "+testkit.TopicSearchWordC+" "+testkit.TopicSearchTokenlessPunct)); len(got.Results) != 1 {
				t.Errorf("a key word, a value word and a tokenless word = %+v, want the one value holding the first in its row and the second in its key", got.Results)
			}

			// A tokenless-only query is an empty page, not an error.
			for _, text := range []string{testkit.TopicSearchTokenlessOnlyText, testkit.TopicSearchTokenlessZWJ} {
				res := e.runTQ(t, f, reqTQ(e.owner, text))
				if res.Found != nil || res.Results == nil || len(res.Results) != 0 || res.HasMore || res.MoreBeyondBudget || res.Cursor != "" {
					t.Errorf("%q = %+v, want an empty page", text, res)
				}
				res = e.runTQ(t, f, reqTQ(e.owner, text, inTopicTQ(testkit.TopicSearchKeyOrchard)))
				if res.Found == nil || !*res.Found || len(res.Results) != 0 || res.HasMore || res.Cursor != "" {
					t.Errorf("%q within a Topic = %+v, want found and empty", text, res)
				}
			}
		})
	}
}

// TestTopicsSearch_ScoresEqualMessageLexicalSearch: for a Topic whose keys
// hold no query word, whose values are the only messages of a clean corpus,
// each query's scores equal Store.LexicalSearch's.
func TestTopicsSearch_ScoresEqualMessageLexicalSearch(t *testing.T) {
	e := newSearchEnvTQ(t)
	e.seedTQ(t, e.other, testkit.TopicSearchScoreSeeds())
	msg := testkit.Load(t, testkit.Options{JSONL: &testkit.JSONLOptions{NoFile: true}})
	msg.JSONL.RewriteSource(t, testkit.TopicSearchScoreCorpus())
	msg.JSONL.Cycle(t)

	for _, f := range searchFormsTQ {
		for _, q := range testkit.TopicSearchScoreScenario.Queries {
			t.Run(f.name+"/"+q, func(t *testing.T) {
				hits, err := msg.Store.LexicalSearch(context.Background(), q, store.ListFilter{}, 0)
				if err != nil {
					t.Fatalf("LexicalSearch: %v", err)
				}
				if len(hits) == 0 {
					t.Fatalf("premise: message search found nothing for %q", q)
				}
				want := map[string]float64{}
				for _, h := range hits {
					want[h.Item.Text] = h.Score
				}
				res := e.runTQ(t, f, reqTQ(e.other, q))
				got := map[string]float64{}
				for _, r := range res.Results {
					got[r.Value] = r.Score
				}
				if len(got) != len(want) {
					t.Fatalf("topic search found %v, message search %v", got, want)
				}
				for v, s := range want {
					if g, ok := got[v]; !ok || g != s {
						t.Errorf("score of %q = %v (found %v), want message search's %v", v, g, ok, s)
					}
				}
			})
		}
	}
}

func TestTopicsSearch_ScoreIsAdditiveOverTheKeyDocument(t *testing.T) {
	e := newSearchEnvTQ(t)
	a := testkit.TopicSearchAdditivity
	for _, f := range searchFormsTQ {
		t.Run(f.name, func(t *testing.T) {
			rows := e.runTQ(t, f, reqTQ(e.owner, a.Text)).Results
			own := scoreOfTQ(t, rows, a.WithoutKey, a.Bytes)
			keyDoc := scoreOfTQ(t, rows, a.WithKey, a.KeyOnly)
			both := scoreOfTQ(t, rows, a.WithKey, a.Bytes)
			if own <= 0 || keyDoc <= 0 {
				t.Fatalf("premise: the value's own score %v and the key document's %v must both be positive", own, keyDoc)
			}
			if both != own+keyDoc {
				t.Errorf("score under the keyed Topic = %v, want the value's own %v plus the key document's %v = %v", both, own, keyDoc, own+keyDoc)
			}
		})
	}
}

func TestTopicsSearch_HigherScoreIsBetter(t *testing.T) {
	e := newSearchEnvTQ(t)
	h := testkit.TopicSearchHigherIsBetter
	for _, f := range searchFormsTQ {
		res := e.runTQ(t, f, reqTQ(e.owner, h.Text, inTopicTQ(h.Key)))
		better, worse := -1, -1
		for i, r := range res.Results {
			switch r.Value {
			case h.Better:
				better = i
			case h.Worse:
				worse = i
			}
		}
		if better < 0 || worse < 0 || res.Results[better].Score <= res.Results[worse].Score || better > worse {
			t.Errorf("%s: %q (at %d) and %q (at %d) in %+v, want the better first with the higher score", f.name, h.Better, better, h.Worse, worse, res.Results)
		}
	}
}

// TestTopicsSearch_OrderIsScoreThenFoldedKeyThenPosition: equal scores order
// by folded display key in code-point order (the written order differs: an
// upper-case Z writes first, a folded accented key last), then by position. A
// second owner holds the same Topics created in the reverse order, with each
// Topic's values added in the reverse order: neither creation order, written
// order, value bytes nor recency decide.
func TestTopicsSearch_OrderIsScoreThenFoldedKeyThenPosition(t *testing.T) {
	e := newSearchEnvTQ(t)
	ties := testkit.TopicSearchTieSeeds()
	slices.Reverse(ties)
	for i := range ties {
		ties[i].Values = slices.Clone(ties[i].Values)
		slices.Reverse(ties[i].Values)
	}
	e.seedTQ(t, e.other, ties)
	reversed := slices.Clone(testkit.TopicSearchTieHits)
	for i := 0; i+1 < len(reversed); i += 2 {
		reversed[i], reversed[i+1] = reversed[i+1], reversed[i]
	}

	for _, f := range searchFormsTQ {
		for _, c := range []struct {
			owner string
			want  []testkit.TopicSearchHit
		}{{e.owner, testkit.TopicSearchTieHits}, {e.other, reversed}} {
			t.Run(f.name, func(t *testing.T) {
				first := e.runTQ(t, f, reqTQ(c.owner, testkit.TopicSearchWordD))
				if got := pairsTQ(first.Results, ""); !slices.Equal(got, c.want) {
					t.Errorf("tie order = %+v, want %+v", got, c.want)
				}
				for _, r := range first.Results {
					if r.Score != first.Results[0].Score {
						t.Errorf("scores differ within the tie set: %v and %v", r.Score, first.Results[0].Score)
					}
				}
				if again := e.runTQ(t, f, reqTQ(c.owner, testkit.TopicSearchWordD)); !slices.Equal(again.Results, first.Results) {
					t.Errorf("a repeat search = %+v, want %+v", again.Results, first.Results)
				}
			})
		}
	}

	// Score first: the world's one-word ranking is non-increasing.
	rows := e.runTQ(t, searchFormsTQ[0], reqTQ(e.owner, testkit.TopicSearchWordA)).Results
	for i := 1; i < len(rows); i++ {
		if rows[i-1].Score < rows[i].Score {
			t.Errorf("row %d scores %v, above row %d's %v", i, rows[i].Score, i-1, rows[i-1].Score)
		}
	}
}

// TestTopicsSearch_FoundAndResultShape: `found` appears only within one
// Topic, `display_key` only across Topics, the key is matched in any casing,
// a Topic the owner lacks reads as found false, and no row carries a
// position, timestamp, internal ID or request ID.
func TestTopicsSearch_FoundAndResultShape(t *testing.T) {
	e := newSearchEnvTQ(t)
	key := testkit.TopicSearchKeyMeadow
	wc := testkit.TopicSearchWordC
	e.seedTQ(t, e.other, []testkit.TopicCoreSeed{{Key: testkit.TopicKeyPlaceholder, Values: [][]byte{[]byte(wc)}}})
	for _, f := range searchFormsTQ {
		t.Run(f.name, func(t *testing.T) {
			// Within a Topic, in any casing of the key.
			for _, k := range []string{key, strings.ToUpper(key), strings.ToLower(key)} {
				res := e.runTQ(t, f, reqTQ(e.owner, wc, inTopicTQ(k)))
				if res.Found == nil || !*res.Found || len(res.Results) == 0 {
					t.Fatalf("key %q = %+v, want found with results", k, res)
				}
				raw := encodeResultTO(t, res)
				if got := topKeysTO(t, raw); !slices.Equal(got, testkit.TopicSearchWithinResultKeys) {
					t.Errorf("key %q: page keys = %v, want %v", k, got, testkit.TopicSearchWithinResultKeys)
				}
				for _, el := range elementsTO(t, fieldTO(t, raw, "results")) {
					if got := topKeysTO(t, el); !slices.Equal(got, testkit.TopicSearchWithinRowKeys) {
						t.Errorf("key %q: row keys = %v, want %v", k, got, testkit.TopicSearchWithinRowKeys)
					}
				}
			}

			// Across Topics.
			res := e.runTQ(t, f, reqTQ(e.owner, wc))
			if res.Found != nil || len(res.Results) == 0 {
				t.Fatalf("across Topics = %+v, want no found and results", res)
			}
			raw := encodeResultTO(t, res)
			if got := topKeysTO(t, raw); !slices.Equal(got, testkit.TopicSearchAcrossResultKeys) {
				t.Errorf("page keys = %v, want %v", got, testkit.TopicSearchAcrossResultKeys)
			}
			for _, el := range elementsTO(t, fieldTO(t, raw, "results")) {
				if got := topKeysTO(t, el); !slices.Equal(got, testkit.TopicSearchAcrossRowKeys) {
					t.Errorf("row keys = %v, want %v", got, testkit.TopicSearchAcrossRowKeys)
				}
			}

			// A Topic the owner lacks: found false, nothing else, even though
			// another owner could hold it.
			for _, missing := range []string{testkit.TopicKeyPlaceholder, testkit.TopicSearchKeyOrchard + " none"} {
				res = e.runTQ(t, f, reqTQ(e.owner, wc, inTopicTQ(missing), pagingTQ(1, 0)))
				if res.Found == nil || *res.Found || res.Results == nil || len(res.Results) != 0 || res.HasMore || res.MoreBeyondBudget || res.Cursor != "" {
					t.Errorf("missing Topic %q = %+v, want found false, no results, no flags, no cursor", missing, res)
				}
				if got := topKeysTO(t, encodeResultTO(t, res)); !slices.Equal(got, testkit.TopicSearchWithinResultKeys) {
					t.Errorf("missing Topic: page keys = %v, want %v", got, testkit.TopicSearchWithinResultKeys)
				}
			}
		})
	}
}

// TestTopicsSearch_ChainsResumeStrictlyAfter: a chain at a small k returns
// exactly the single page's rows (no row twice, none lost, scores bit-equal),
// across the tie run too, within a Topic and across Topics.
func TestTopicsSearch_ChainsResumeStrictlyAfter(t *testing.T) {
	e := newSearchEnvTQ(t)
	cases := []struct {
		name string
		text string
		in   []func(*core.TopicSearchRequest)
	}{
		{"across Topics", testkit.TopicSearchWordA, nil},
		{"the tie run", testkit.TopicSearchWordD, nil},
		{"within a Topic", testkit.TopicSearchWordC, []func(*core.TopicSearchRequest){inTopicTQ(testkit.TopicSearchKeyMeadow)}},
	}
	for _, f := range searchFormsTQ {
		for _, c := range cases {
			full := e.runTQ(t, f, reqTQ(e.owner, c.text, c.in...))
			if len(full.Results) < 3 || full.HasMore || full.Cursor != "" {
				t.Fatalf("premise: %s/%s = %+v, want a final page of several rows", f.name, c.name, full)
			}
			for _, k := range []int64{1, 2, 3} {
				t.Run(f.name+"/"+c.name, func(t *testing.T) {
					pages := e.walkTQ(t, f, e.owner, reqTQ(e.owner, c.text, append(slices.Clone(c.in), pagingTQ(k, 0))...))
					if got := rowsTQ(pages); !slices.Equal(got, full.Results) {
						t.Errorf("k=%d chain = %+v, want %+v", k, got, full.Results)
					}
					for i, p := range pages {
						if int64(len(p.Results)) > k || (c.in != nil) != (p.Found != nil) || p.MoreBeyondBudget {
							t.Errorf("k=%d page %d = %+v, want at most %d rows, found only within a Topic, no budget flag", k, i, p, k)
						}
					}
				})
			}
		}
	}
}

func TestTopicsSearch_DeletedTopicMidChain(t *testing.T) {
	for _, f := range searchFormsTQ {
		t.Run(f.name, func(t *testing.T) {
			e := newSearchEnvTQ(t)
			key := testkit.TopicSearchKeyMeadow
			first := e.runTQ(t, f, reqTQ(e.owner, testkit.TopicSearchWordC, inTopicTQ(key), pagingTQ(1, 0)))
			if !first.HasMore || first.Cursor == "" {
				t.Fatalf("premise: first page = %+v, want more", first)
			}
			del := core.TopicDeleteRequest{TopicRequest: core.TopicRequest{Caller: core.DeclareCaller(e.owner)}, Key: key, KeySupplied: true}
			if _, err := core.TopicDelete(context.Background(), e.fx.h.Store, del, core.WithTopicDeployment(e.d)); err != nil {
				t.Fatalf("delete: %v", err)
			}
			res := e.runTQ(t, f, cursorReqTQ(e.owner, first.Cursor))
			if res.Found == nil || *res.Found || res.Results == nil || len(res.Results) != 0 || res.HasMore || res.MoreBeyondBudget || res.Cursor != "" {
				t.Errorf("page after the Topic was deleted = %+v, want found false, no results, no flags, no cursor", res)
			}
		})
	}
}

// TestTopicsSearch_DefaultChainStopsAtTheBudget: max_total defaults to 100
// (unlike get and list): a default chain over more matches delivers exactly
// that many, in order, and its last page says more remain beyond the budget.
// A larger budget delivers every match and no flag.
func TestTopicsSearch_DefaultChainStopsAtTheBudget(t *testing.T) {
	e := newSearchEnvTQ(t)
	key := testkit.TopicSearchKeyOrchard
	e.seedTQ(t, e.other, testkit.TopicSearchOverBudgetSeeds(key))
	values := testkit.TopicSearchBulkValues(testkit.TopicSearchWordE, testkit.TopicSearchOverBudgetCount)

	for _, f := range searchFormsTQ {
		t.Run(f.name, func(t *testing.T) {
			pages := e.walkTQ(t, f, e.other, reqTQ(e.other, testkit.TopicSearchWordE, defaultPagingTQ))
			rows := rowsTQ(pages)
			if len(rows) != core.DefaultMaxTotal {
				t.Fatalf("a default chain delivered %d rows, want %d", len(rows), core.DefaultMaxTotal)
			}
			for i, r := range rows {
				if r.Value != string(values[i]) || r.DisplayKey != key {
					t.Fatalf("row %d = %+v, want value %q under %q", i, r, values[i], key)
				}
			}
			if last := pages[len(pages)-1]; last.HasMore || !last.MoreBeyondBudget || last.Cursor != "" {
				t.Errorf("last page = %+v, want no more, more beyond the budget and no cursor", last)
			}
			for i, p := range pages[:len(pages)-1] {
				if p.MoreBeyondBudget || !p.HasMore {
					t.Errorf("page %d = %+v, want more and no budget flag", i, p)
				}
			}

			// A budget of 3 at k=2: pages of 2 and 1.
			pages = e.walkTQ(t, f, e.other, reqTQ(e.other, testkit.TopicSearchWordE, pagingTQ(2, 3)))
			if len(pages) != 2 || len(pages[0].Results) != 2 || len(pages[1].Results) != 1 || !pages[1].MoreBeyondBudget || pages[1].HasMore {
				t.Errorf("a budget of 3 at k=2 = %+v, want pages of 2 and 1, the last beyond the budget", pages)
			}

			// A budget above the matches delivers them all, with no flag.
			pages = e.walkTQ(t, f, e.other, reqTQ(e.other, testkit.TopicSearchWordE, pagingTQ(50, testkit.TopicSearchOverBudgetCount+10)))
			if got := rowsTQ(pages); len(got) != testkit.TopicSearchOverBudgetCount {
				t.Errorf("a budget above the matches delivered %d rows, want %d", len(got), testkit.TopicSearchOverBudgetCount)
			}
			if last := pages[len(pages)-1]; last.MoreBeyondBudget || last.HasMore || last.Cursor != "" {
				t.Errorf("last page = %+v, want no flags", last)
			}
		})
	}
}

// TestTopicsSearch_SpentBudgetCursor: a cursor whose delivered count equals
// its max_total (minted by decoding a real chain's cursor and raising
// delivered) answers an empty final page: more_beyond_budget true exactly
// when matches remain after its place.
func TestTopicsSearch_SpentBudgetCursor(t *testing.T) {
	e := newSearchEnvTQ(t)
	last := testkit.TopicReadOrderKeys[len(testkit.TopicReadOrderKeys)-1]
	for _, f := range searchFormsTQ {
		t.Run(f.name, func(t *testing.T) {
			first := e.runTQ(t, f, reqTQ(e.owner, testkit.TopicSearchWordD, pagingTQ(1, 2)))
			if !first.HasMore || first.Cursor == "" {
				t.Fatalf("premise: first page = %+v, want more", first)
			}
			full := e.runTQ(t, f, reqTQ(e.owner, testkit.TopicSearchWordD))
			final := full.Results[len(full.Results)-1]

			for _, remaining := range []bool{true, false} {
				c, err := core.DecodeTopicSearchCursor(first.Cursor)
				if err != nil {
					t.Fatalf("decode: %v", err)
				}
				c.Delivered = c.MaxTotal
				if !remaining {
					c.LastScoreBits, c.LastKey, c.LastPosition = scoreBitsTQ(final.Score), last.Folded, 1
				}
				tok, err := core.EncodeTopicSearchCursor(c)
				if err != nil {
					t.Fatalf("encode: %v", err)
				}
				res := e.runTQ(t, f, cursorReqTQ(e.owner, tok))
				if len(res.Results) != 0 || res.Results == nil || res.HasMore || res.Cursor != "" || res.MoreBeyondBudget != remaining {
					t.Errorf("remaining=%v: page = %+v, want empty, no more, no cursor, beyond %v", remaining, res, remaining)
				}
			}

			// The natural chain ends the same way: at a budget of 2, k=1.
			pages := e.walkTQ(t, f, e.owner, reqTQ(e.owner, testkit.TopicSearchWordD, pagingTQ(1, 2)))
			if len(pages) != 2 || !pages[1].MoreBeyondBudget || pages[1].HasMore {
				t.Errorf("a chain at a budget of 2 = %+v, want two pages, the last beyond the budget", pages)
			}
		})
	}
}

// topicQueryEmbedderTQ observes the real fake, without replacing ranking.
// Its singleton/no-truncation assertions cover every embedding page call.
type topicQueryEmbedderTQ struct {
	core.Embedder
	t     *testing.T
	calls int
}

func (e *topicQueryEmbedderTQ) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	e.calls++
	if len(texts) != 1 || !core.NoTruncation(ctx) {
		e.t.Errorf("query embed: %d inputs, no truncation %v", len(texts), core.NoTruncation(ctx))
	}
	return e.Embedder.Embed(ctx, texts)
}
func (e *topicQueryEmbedderTQ) EmbedOne(context.Context, string) ([]float32, error) {
	e.t.Fatal("query did not use the count-checked singleton batch")
	return nil, nil
}

func semanticEnvTQ(t *testing.T) (*searchEnvTQ, *topicQueryEmbedderTQ) {
	t.Helper()
	e := &searchEnvTQ{addEnvTO: newAddEnvTO(t), owner: testkit.TopicUsageBotOne.Owner, other: testkit.TopicUsageBotTwo.Owner}
	e.seedTQ(t, e.owner, testkit.TopicSemanticSeeds())
	fake := testkit.TopicSemanticEmbedder(t)
	probe, err := fake.Probe(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := e.fx.h.Store.RecordTopicModelAtNormalStart(context.Background(), probe.ModelID); err != nil {
		t.Fatal(err)
	}
	testkit.SeedTopicVectors(t, e.fx.h.Store, e.owner, fake, func(_, value string) bool {
		return slices.Contains(testkit.TopicSemanticRecordedValues(), value)
	})
	return e, &topicQueryEmbedderTQ{Embedder: fake, t: t}
}
func semanticRunTQ(t *testing.T, e *searchEnvTQ, f searchFormTQ, embed *topicQueryEmbedderTQ, req core.TopicSearchRequest) core.TopicSearchResult {
	t.Helper()
	before := embed.calls
	res, err := f.call(e, req, core.WithTopicSearchEmbedder(embed, nil))
	if err != nil {
		t.Fatal(err)
	}
	want := 1
	if req.Mode == core.TopicSearchModeLexical {
		want = 0
	}
	if embed.calls-before != want {
		t.Fatalf("query embedded %d times, want %d", embed.calls-before, want)
	}
	return res
}
func modeTQ(mode string) func(*core.TopicSearchRequest) {
	return func(r *core.TopicSearchRequest) { r.Mode, r.ModeSupplied = mode, true }
}

func TestTopicsSearch_SemanticHybridRankingAndFusion(t *testing.T) {
	e, embed := semanticEnvTQ(t)
	for _, f := range searchFormsTQ {
		for _, key := range []string{"", testkit.TopicSemanticKeyA} {
			t.Run(f.name+"/"+key, func(t *testing.T) {
				mutate := []func(*core.TopicSearchRequest){}
				if key != "" {
					mutate = append(mutate, inTopicTQ(key))
				}
				request := func(mode string) core.TopicSearchRequest {
					return reqTQ(e.owner, testkit.TopicSemanticQuery, append(slices.Clone(mutate), modeTQ(mode))...)
				}
				sem := semanticRunTQ(t, e, f, embed, request(core.TopicSearchModeSemantic))
				lex := semanticRunTQ(t, e, f, embed, request(core.TopicSearchModeLexical))
				hybrid := semanticRunTQ(t, e, f, embed, request(core.TopicSearchModeHybrid))
				var pending int64
				for _, seed := range testkit.TopicSemanticSeeds() {
					if key != "" && key != seed.Key {
						continue
					}
					for _, value := range seed.Values {
						if !slices.Contains(testkit.TopicSemanticRecordedValues(), string(value)) {
							pending++
						}
					}
				}
				if sem.NotYetSearchable == nil || *sem.NotYetSearchable != pending || hybrid.NotYetSearchable == nil || *hybrid.NotYetSearchable != pending || lex.NotYetSearchable != nil {
					t.Fatalf("counts sem=%v hybrid=%v lexical=%v", sem.NotYetSearchable, hybrid.NotYetSearchable, lex.NotYetSearchable)
				}
				query, err := embed.Embedder.EmbedOne(context.Background(), testkit.TopicSemanticQuery)
				if err != nil {
					t.Fatal(err)
				}
				for _, row := range sem.Results {
					written := row.DisplayKey
					if key != "" {
						written = key
					}
					vector, err := embed.Embedder.EmbedOne(context.Background(), core.TopicEmbeddingText([]string{written}, row.Value))
					if err != nil {
						t.Fatal(err)
					}
					var squared float64
					for i, x := range vector {
						d := float64(x - query[i])
						squared += d * d
					}
					if math.Abs(row.Score+math.Sqrt(squared)) > 1e-6 {
						t.Errorf("score %v differs from negative L2 %v", row.Score, -math.Sqrt(squared))
					}
				}
				want := map[string]float64{}
				// Any-word lexical rank is obtained independently through the
				// store lexical API, not the all-word public lexical mode.
				q := store.TopicLexicalQuery{Owner: e.owner, AllTopics: key == "", Text: testkit.TopicSemanticQuery, Any: true, Depth: core.DefaultMaxTotal + 1, Take: core.DefaultMaxTotal + 1}
				if key != "" {
					q.FoldedKey = strings.ToLower(key)
				}
				any, err := e.fx.h.Store.ReadTopicLexical(context.Background(), q)
				if err != nil {
					t.Fatal(err)
				}
				for i, row := range sem.Results {
					want[row.Value] += 1 / (float64(testkit.TopicSemanticRRF) + float64(i+1))
				}
				for i, row := range any.Hits {
					want[string(row.Bytes)] += 1 / (float64(testkit.TopicSemanticRRF) + float64(i+1))
				}
				if len(hybrid.Results) != len(want) {
					t.Fatalf("hybrid membership=%+v, want %v", hybrid.Results, want)
				}
				for _, row := range hybrid.Results {
					if row.Score != want[row.Value] {
						t.Errorf("fusion score %v want %v", row.Score, want[row.Value])
					}
				}
				if !slices.ContainsFunc(hybrid.Results, func(r core.TopicSearchRow) bool { return r.Value == testkit.TopicSemanticMeaning && r.Score > 0 }) {
					t.Fatal("semantic-only member missing")
				}
				seen := map[string]bool{}
				for _, r := range hybrid.Results {
					seen[r.Value] = true
				}
				if !seen[testkit.TopicSemanticBoth] || key == "" && (!seen[testkit.TopicSemanticFirst] || !seen[testkit.TopicSemanticSecond]) {
					t.Fatal("any-word lexical-only member missing")
				}
				if key == "" {
					tied := false
					for i := 1; i < len(hybrid.Results); i++ {
						tied = tied || hybrid.Results[i-1].Score == hybrid.Results[i].Score
					}
					if !tied {
						t.Fatal("premise: hybrid fixture has no equal-score page boundary")
					}
				}
				for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
					full := semanticRunTQ(t, e, f, embed, request(mode))
					if again := semanticRunTQ(t, e, f, embed, request(mode)); !slices.Equal(full.Results, again.Results) {
						t.Fatal("repeat order or scores changed")
					}
					chain := request(mode)
					chain.K, chain.KSupplied = 1, true
					var pages []core.TopicSearchResult
					for {
						p := semanticRunTQ(t, e, f, embed, chain)
						pages = append(pages, p)
						if p.NotYetSearchable == nil || *p.NotYetSearchable != pending {
							t.Fatal("chain lost count")
						}
						if !p.HasMore {
							break
						}
						chain = cursorReqTQ(e.owner, p.Cursor)
					}
					if !slices.Equal(rowsTQ(pages), full.Results) {
						t.Fatal("chain repeated, skipped or changed score bits")
					}
					budget := request(mode)
					budget.K, budget.KSupplied, budget.MaxTotal, budget.MaxTotalSupplied = 1, true, 1, true
					p := semanticRunTQ(t, e, f, embed, budget)
					if p.HasMore || p.Cursor != "" || !p.MoreBeyondBudget {
						t.Fatalf("budget flags %+v", p)
					}
				}
			})
		}
	}
}

func TestTopicsSearch_SemanticModelRefreshAndDeletedChain(t *testing.T) {
	e, embed := semanticEnvTQ(t)
	f := searchFormsTQ[1]
	request := reqTQ(e.owner, core.TopicEmbeddingText([]string{testkit.TopicSemanticKeyA}, testkit.TopicSemanticMeaning), modeTQ(core.TopicSearchModeSemantic), inTopicTQ(testkit.TopicSemanticKeyA), pagingTQ(1, 0))
	first := semanticRunTQ(t, e, f, embed, request)
	if !first.HasMore {
		t.Fatal("premise: expected cursor")
	}
	if first.Results[0].Score != 0 || !math.Signbit(first.Results[0].Score) {
		t.Fatal("premise: identical query/value vector must produce negative zero")
	}
	cursor, err := core.DecodeTopicSearchCursor(first.Cursor)
	if err != nil || cursor.LastScoreBits != math.Float64bits(first.Results[0].Score) {
		t.Fatal("semantic cursor lost exact score bits", err)
	}
	resumed := semanticRunTQ(t, e, f, embed, cursorReqTQ(e.owner, first.Cursor))
	if len(resumed.Results) != 1 || resumed.Results[0].Value == first.Results[0].Value {
		t.Fatal("negative-zero cursor did not resume strictly after its value")
	}
	if _, err := core.TopicDelete(context.Background(), e.fx.h.Store, testkit.CoreTopicDeleteRequest(core.DeclareCaller(e.owner), testkit.TopicSemanticKeyA), core.WithTopicDeployment(e.d)); err != nil {
		t.Fatal(err)
	}
	if v := testkit.TopicAwaitingPurge(t, e.fx.h.StateDir, e.owner); v.Count != 0 {
		t.Fatal("inline semantic fixture delete left awaiting rows")
	}
	last := semanticRunTQ(t, e, f, embed, cursorReqTQ(e.owner, first.Cursor))
	if last.Found == nil || *last.Found || len(last.Results) != 0 || last.NotYetSearchable == nil || *last.NotYetSearchable != 0 {
		t.Fatalf("deleted chain %+v", last)
	}
	if err := e.fx.h.Store.RecordTopicModelAtNormalStart(context.Background(), testkit.UpgradeFakeModelIDBeta); err != nil {
		t.Fatal(err)
	}
	p := semanticRunTQ(t, e, f, embed, reqTQ(e.owner, testkit.TopicSemanticQuery, modeTQ(core.TopicSearchModeSemantic)))
	if len(p.Results) != 0 || p.NotYetSearchable == nil || *p.NotYetSearchable != 2 {
		t.Fatalf("new model was not read: %+v", p)
	}
}

func TestTopicsSearch_SemanticOwnerIndependentScoresAndKeyChanges(t *testing.T) {
	e, embed := semanticEnvTQ(t)
	// Admin creates an identical value under identical keys for a fresh
	// well-formed owner. Its internal numbering cannot influence distance.
	e.seedTQ(t, e.other, testkit.TopicSemanticSeeds())
	testkit.SeedTopicVectorsStateDir(t, e.fx.h.StateDir, e.other, embed.Embedder, func(_, value string) bool {
		return slices.Contains(testkit.TopicSemanticRecordedValues(), value)
	})
	for _, form := range searchFormsTQ {
		a := semanticRunTQ(t, e, form, embed, reqTQ(e.owner, testkit.TopicSemanticQuery, modeTQ(core.TopicSearchModeSemantic)))
		r := reqTQ(e.other, testkit.TopicSemanticQuery, modeTQ(core.TopicSearchModeSemantic))
		r.Caller = core.DeclareCaller(e.fx.secrets.admin.Reveal())
		r.Owner, r.OwnerSupplied = e.other, true
		b := semanticRunTQ(t, e, form, embed, r)
		if !slices.Equal(a.Results, b.Results) {
			t.Fatal("owner identity or numbering changed semantic scores")
		}
	}
	before := semanticRunTQ(t, e, searchFormsTQ[0], embed, reqTQ(e.owner, testkit.TopicSemanticQuery, modeTQ(core.TopicSearchModeSemantic)))
	if _, err := core.TopicAliasAdd(context.Background(), e.fx.h.Store, testkit.CoreTopicAliasAddRequest(core.DeclareCaller(e.owner), testkit.TopicSemanticKeyA, testkit.TopicAliasWombat), core.WithTopicDeployment(e.d)); err != nil {
		t.Fatal(err)
	}
	after := semanticRunTQ(t, e, searchFormsTQ[0], embed, reqTQ(e.owner, testkit.TopicSemanticQuery, modeTQ(core.TopicSearchModeSemantic)))
	if !slices.Equal(before.Results, after.Results) || *before.NotYetSearchable != *after.NotYetSearchable {
		t.Fatal("awaiting re-embedding changed existing-vector rank or pending count")
	}
	// A fully seeded owner reports explicit zero on every embedding page.
	testkit.SeedTopicVectors(t, e.fx.h.Store, e.other, embed.Embedder, func(_, value string) bool {
		return !slices.Contains(testkit.TopicSemanticRecordedValues(), value)
	})
	for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
		p := semanticRunTQ(t, e, searchFormsTQ[0], embed, reqTQ(e.other, testkit.TopicSemanticQuery, modeTQ(mode)))
		if p.NotYetSearchable == nil || *p.NotYetSearchable != 0 {
			t.Fatal("fully seeded owner did not report zero")
		}
	}
}

func TestTopicsSearch_SemanticPendingExcludesDeferredDeletes(t *testing.T) {
	e, embed := semanticEnvTQ(t)
	key := testkit.TopicStoreKeys[0].Written
	values := testkit.TopicStoreBulkValues(testkit.TopicStoreDeleteVectorDeferredValues)
	e.seedTQ(t, e.owner, []testkit.TopicCoreSeed{{Key: key, Values: values}})
	if _, err := core.TopicDelete(context.Background(), e.fx.h.Store, testkit.CoreTopicDeleteRequest(core.DeclareCaller(e.owner), key), core.WithTopicDeployment(e.d)); err != nil {
		t.Fatal(err)
	}
	if v := testkit.TopicAwaitingPurge(t, e.fx.h.StateDir, e.owner); v.Count != int64(len(values)) {
		t.Fatalf("premise: delete did not leave its rows awaiting purge: %+v", v)
	}
	seeded := 0
	for _, seed := range testkit.TopicSemanticSeeds() {
		seeded += len(seed.Values)
	}
	vectors := len(testkit.TopicSemanticRecordedValues())
	for _, f := range searchFormsTQ {
		for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
			page := semanticRunTQ(t, e, f, embed, reqTQ(e.owner, testkit.TopicSemanticQuery, modeTQ(mode)))
			if page.NotYetSearchable == nil || *page.NotYetSearchable != int64(seeded-vectors) {
				t.Fatalf("never-embedded awaiting rows changed pending count: %+v", page)
			}
		}
	}
}

// These are searches over legitimate interrupted writes, before cleanup. The
// physical rows deliberately disagree with the live state and visible placement.
func TestTopicsSearch_SemanticLiveValuesBeforeCleanup(t *testing.T) {
	cases := []struct {
		name  string
		setup func(*testing.T, *searchEnvTQ) ([]testkit.TopicCoreSeed, []string)
	}{
		{"abandoned add followed by identical live add", func(t *testing.T, e *searchEnvTQ) ([]testkit.TopicCoreSeed, []string) {
			ctx, s := context.Background(), e.fx.h.Store
			e.seedTQ(t, e.owner, []testkit.TopicCoreSeed{{Key: testkit.TopicSemanticKeyA, Values: [][]byte{[]byte(testkit.TopicSemanticNeither)}}})
			a, err := s.BeginStagedTopicAdd(ctx, store.TopicAddRequest{Owner: e.owner, Key: store.TopicAddKey{Written: testkit.TopicSemanticKeyA, Folded: strings.ToLower(testkit.TopicSemanticKeyA)}, Values: [][]byte{[]byte(testkit.TopicSemanticMeaning)}})
			if err != nil {
				t.Fatal(err)
			}
			defer a.Release(ctx)
			if err := a.Check(ctx, nil); err != nil {
				t.Fatal(err)
			}
			if err := a.Stage(ctx); err != nil {
				t.Fatal(err)
			}
			if err := a.Release(ctx); err != nil {
				t.Fatal(err)
			}
			e.seedTQ(t, e.owner, []testkit.TopicCoreSeed{{Key: testkit.TopicSemanticKeyA, Values: [][]byte{[]byte(testkit.TopicSemanticMeaning)}}})
			semanticStoredCountTQ(t, s, `SELECT count(*) FROM topic_values v JOIN topic_owners o USING(owner_id) WHERE o.owner = ? AND v.bytes = ?`, []any{e.owner, []byte(testkit.TopicSemanticMeaning)}, 2)
			return []testkit.TopicCoreSeed{{Key: testkit.TopicSemanticKeyA, Values: [][]byte{[]byte(testkit.TopicSemanticNeither), []byte(testkit.TopicSemanticMeaning)}}}, nil
		}},
		{"abandoned remove marks a live value", func(t *testing.T, e *searchEnvTQ) ([]testkit.TopicCoreSeed, []string) {
			ctx, s := context.Background(), e.fx.h.Store
			seeds := []testkit.TopicCoreSeed{{Key: testkit.TopicSemanticKeyA, Values: [][]byte{[]byte(testkit.TopicSemanticMeaning), []byte(testkit.TopicSemanticNeither)}}}
			e.seedTQ(t, e.owner, seeds)
			r, err := s.BeginStagedTopicRemove(ctx, store.TopicRemoveRequest{Owner: e.owner, FoldedKey: strings.ToLower(testkit.TopicSemanticKeyA), Values: seeds[0].Values[:1]})
			if err != nil {
				t.Fatal(err)
			}
			defer r.Release(ctx)
			if err := r.Check(ctx); err != nil {
				t.Fatal(err)
			}
			if err := r.Stage(ctx); err != nil {
				t.Fatal(err)
			}
			if err := r.Release(ctx); err != nil {
				t.Fatal(err)
			}
			semanticStoredCountTQ(t, s, `SELECT count(*) FROM topic_values v JOIN topic_owners o USING(owner_id) WHERE o.owner = ? AND v.removed = 1 AND v.removed_by IS NOT NULL`, []any{e.owner}, 1)
			return seeds, nil
		}},
		{"abandoned merge collapse marks a live value", func(t *testing.T, e *searchEnvTQ) ([]testkit.TopicCoreSeed, []string) {
			ctx, s := context.Background(), e.fx.h.Store
			seeds := []testkit.TopicCoreSeed{
				{Key: testkit.TopicSemanticKeyA, Values: [][]byte{[]byte(testkit.TopicSemanticMeaning), []byte(testkit.TopicSemanticNeither)}},
				{Key: testkit.TopicSemanticKeyB, Values: [][]byte{[]byte(testkit.TopicSemanticMeaning), []byte(testkit.TopicSemanticFirst)}},
			}
			e.seedTQ(t, e.owner, seeds)
			m, err := s.BeginStagedTopicMerge(ctx, store.TopicMergeRequest{Owner: e.owner, FoldedIntoKey: strings.ToLower(seeds[0].Key), FoldedFromKey: strings.ToLower(seeds[1].Key)})
			if err != nil {
				t.Fatal(err)
			}
			defer m.Release(ctx)
			if err := m.Check(ctx, nil); err != nil {
				t.Fatal(err)
			}
			if err := m.Stage(ctx); err != nil {
				t.Fatal(err)
			}
			if err := m.Release(ctx); err != nil {
				t.Fatal(err)
			}
			semanticStoredCountTQ(t, s, `SELECT count(*) FROM topic_values v JOIN topic_owners o USING(owner_id) WHERE o.owner = ? AND v.collapsed = 1 AND v.collapsed_by IS NOT NULL`, []any{e.owner}, 1)
			return seeds, nil
		}},
		{"merged source still awaits physical moves", func(t *testing.T, e *searchEnvTQ) ([]testkit.TopicCoreSeed, []string) {
			// The survivor key activates a fake concept absent from the source
			// document. Both embedding bytes and recorded key version matter.
			keys := [2]store.TopicSeedKey{{Written: testkit.TopicSemanticFirst, Folded: testkit.TopicSemanticFirst}, {Written: testkit.TopicSemanticKeyB, Folded: strings.ToLower(testkit.TopicSemanticKeyB)}}
			into := [][]byte{[]byte(testkit.TopicSemanticMeaning)}
			from := [][]byte{[]byte(testkit.TopicSemanticNeither)}
			intoID, fromID := testkit.SeedTopicOutstandingMergeKeys(t, e.fx.h.Store, e.owner, keys, into, from)
			semanticStoredCountTQ(t, e.fx.h.Store, `SELECT count(*) FROM topic_values v JOIN topics source ON source.topic_id = v.topic_id JOIN topics survivor ON survivor.topic_id = source.merged_into WHERE source.topic_id = ? AND survivor.topic_id = ? AND source.key_version != survivor.key_version`, []any{fromID, intoID}, int64(len(from)))
			return []testkit.TopicCoreSeed{{Key: keys[0].Written, Values: append(into, from...)}}, []string{keys[1].Written}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := &searchEnvTQ{addEnvTO: newAddEnvTO(t), owner: testkit.TopicUsageBotOne.Owner}
			fake := testkit.TopicSemanticEmbedder(t)
			probe, err := fake.Probe(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if err := e.fx.h.Store.RecordTopicModelAtNormalStart(context.Background(), probe.ModelID); err != nil {
				t.Fatal(err)
			}
			seeds, aliases := tc.setup(t, e)
			var want []testkit.TopicSearchHit
			for _, seed := range seeds {
				for _, value := range seed.Values {
					want = append(want, testkit.TopicSearchHit{DisplayKey: seed.Key, Value: string(value)})
				}
			}
			sortPairsTQ(want)
			if len(aliases) > 0 {
				value := string(seeds[0].Values[len(seeds[0].Values)-1])
				stored, err := fake.EmbedOne(context.Background(), core.TopicEmbeddingText(aliases, value))
				if err != nil {
					t.Fatal(err)
				}
				visible, err := fake.EmbedOne(context.Background(), core.TopicEmbeddingText(append([]string{seeds[0].Key}, aliases...), value))
				if err != nil || slices.Equal(stored, visible) {
					t.Fatalf("premise: source and survivor embedding documents must differ: %v", err)
				}
				testkit.SeedTopicVectorsStateDir(t, e.fx.h.StateDir, e.owner, fake, nil)
			} else {
				testkit.SeedTopicVectors(t, e.fx.h.Store, e.owner, fake, nil)
			}
			embed := &topicQueryEmbedderTQ{Embedder: fake, t: t}
			for _, form := range searchFormsTQ {
				for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
					page := semanticRunTQ(t, e, form, embed, reqTQ(e.owner, testkit.TopicSemanticQuery, modeTQ(mode)))
					got := pairsTQ(page.Results, "")
					sortPairsTQ(got)
					if !slices.Equal(got, want) || page.NotYetSearchable == nil || *page.NotYetSearchable != 0 {
						t.Fatalf("%s/%s: results=%+v pending=%v, want %+v and zero", form.name, mode, got, page.NotYetSearchable, want)
					}
				}
			}
			semanticVectorFactsTQ(t, e, fake, aliases, len(want))
			if _, outstanding := testkit.TopicCleanupOutstandingForOwner(t, e.fx.h.StateDir, e.owner); !outstanding {
				t.Fatal("search lost its pre-cleanup premise")
			}
		})
	}
}

func semanticStoredCountTQ(t *testing.T, s *store.Store, query string, args []any, want int64) {
	t.Helper()
	var count int64
	if err := s.DB().QueryRow(query, args...).Scan(&count); err != nil || count != want {
		t.Fatalf("retained physical state: count=%d want=%d error=%v", count, want, err)
	}
}

// The oracle examines recorded vector facts without reimplementing liveness.
// Search membership above establishes that exactly the live rows were recorded.
func semanticVectorFactsTQ(t *testing.T, e *searchEnvTQ, embed core.Embedder, aliases []string, want int) {
	t.Helper()
	state, err := e.fx.h.Store.ReadTopicEmbeddingState(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	rows, err := e.fx.h.Store.DB().Query(`SELECT v.bytes, v.vector_model, v.vector_key_version, v.first_outcome_phase,
		visible.key_version, k.written, vec.owner, vec.model_id, vec.embedding
		FROM topic_values v JOIN topic_owners o ON o.owner_id = v.owner_id
		JOIN topics stored ON stored.topic_id = v.topic_id
		JOIN topics visible ON visible.topic_id = coalesce(stored.merged_into, stored.topic_id)
		JOIN topic_keys k ON k.topic_id = visible.topic_id AND k.place = 0
		JOIN topic_vectors vec ON vec.vector_key = cast(v.value_number AS TEXT) || ':' || v.vector_model
		WHERE o.owner = ? AND v.vector_model IS NOT NULL`, e.owner)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var value, blob []byte
		var model, key, owner, partitionModel string
		var version, phase sql.NullInt64
		var visibleVersion int64
		if err := rows.Scan(&value, &model, &version, &phase, &visibleVersion, &key, &owner, &partitionModel, &blob); err != nil {
			t.Fatal(err)
		}
		vector, err := embed.EmbedOne(core.WithNoTruncation(context.Background()), core.TopicEmbeddingText(append([]string{key}, aliases...), string(value)))
		if err != nil {
			t.Fatal(err)
		}
		expected, err := sqlitevec.SerializeFloat32(vector)
		if err != nil {
			t.Fatal(err)
		}
		if model != state.CurrentModel || owner != e.owner || partitionModel != model || !version.Valid || version.Int64 != visibleVersion || !phase.Valid || phase.Int64 != state.PhaseNumber || !bytes.Equal(blob, expected) {
			t.Fatalf("recorded vector differs from visible keys/model/phase/partition: version=%+v visible=%d phase=%+v", version, visibleVersion, phase)
		}
		count++
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if count != want {
		t.Fatalf("recorded physical vectors=%d want=%d", count, want)
	}
	status, err := e.fx.h.Store.ReadTopicOwnerStatus(context.Background(), e.owner)
	if err != nil || status.NotYetSearchable != 0 || status.AwaitingReembed != 0 {
		t.Fatalf("new live vectors reported pending or awaiting re-embedding: %+v, %v", status, err)
	}
}
