package core_test

// Scope: the posters on query hits (SR-9.2), once, at the core every
// surface calls: core.Query and core.QueryPage with testkit.OpenVisibility
// over the testkit poster-filter fixture (testkit/poster_filter_fixture.go),
// in browse, lexical, semantic (the fixture's fake embedder) and hybrid,
// on singleton and chunk envelopes. Posters, names, orders and current
// names all come from fixture constants and messages.
//
//   - TestHitPosters_EveryEnvelopeMatchesItsConstituents: on both entry
//     points (single-shot Query; a QueryPage chain at a small page size,
//     so later pages are covered) every delivered envelope's posters are
//     exactly those derived from its constituents and the fixture's
//     hand-derived names at ingest: one entry per distinct author in
//     first-appearance order, the distinct names at ingest in constituent
//     order (none for a message with no name at ingest), the current name
//     or null. A singleton's author is its message's poster ID; a chunk's
//     is empty.
//   - TestHitPosters_ThreadChunk: the multi-author thread chunk lists the
//     thread host, the late-name poster and the author-only poster in
//     first-appearance order (not poster-ID order); the host's names at
//     ingest are its name, its alternative name and the lower-case variant
//     (distinct by exact string, constituent order), never its later
//     current name; the late-name poster has an empty list; the
//     author-only poster has a null current name.
//   - TestHitPosters_ContextOnlyAuthorsListed: with --author or --poster
//     selecting only the thread host, the chunk's matched constituents are
//     the host's messages alone, yet its posters still list the authors
//     that appear only in context constituents.
//   - TestHitPosters_Singletons: per-message pins: a poster renamed after
//     ingest keeps its ingest-time name with the new current name; a
//     message with no name at ingest gives an empty list, never the
//     current name; the author-only poster's current name is null.
//   - TestHitPosters_CurrentNameReadAtQueryTime: a rename after the first
//     query (the fixture's mid-chain script) changes current_name on the
//     next query and leaves names_at_ingest as recorded.
//   - TestHitPosters_LegacyItemsHaveNone: legacy items (the reserved legacy
//     Slack source, whose author is a fixture poster's native ID, and a
//     test-corpus item) in a database that also holds connector items
//     carry no posters, beside connector envelopes that do.
//   - TestHitPosters_AuthorFilterUnchanged: --author stays an exact match
//     on the item author: a poster ID selects that poster's messages,
//     whose envelope author is still the poster ID; its native ID, current
//     name or past name selects nothing, while --poster with the name
//     selects the messages.
//
// Not here: the JSON key shape, null and absence on the wire
// (cmd/recall/query_json_shape_test.go); cross-surface parity of posters
// (test/acceptance/cross_surface_equivalence_test.go); the Epic 17 demo
// flow (test/acceptance); the poster filter's own resolution and
// selection semantics (poster_filter_test.go, whose modesPF, textPF,
// runChainPF and assertSelectedPF this file reuses).
//
// Helpers carry the HP suffix.

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/testkit"
)

// rankedModesHP are the modes that fold the thread into a chunk (browse
// always returns singletons).
var rankedModesHP = []coretype.RetrievalMode{
	coretype.RetrievalModeLexical,
	coretype.RetrievalModeSemantic,
	coretype.RetrievalModeHybrid,
}

// chainPageSizeHP is the QueryPage entry point's page size: small, so a
// chain has several pages.
const chainPageSizeHP = 3

func strPtrHP(v string) *string { return &v }

// currentNamesHP is every message author's current name after
// LoadPosterFilter (nil: none), from the fixture's role constants.
func currentNamesHP() map[string]*string {
	return map[string]*string{
		testkit.PosterFilterRenamedBotID:    strPtrHP(testkit.PosterFilterRenamedBotNameA),
		testkit.PosterFilterSharedCurrentID: strPtrHP(testkit.PosterFilterSharedName),
		testkit.PosterFilterSharedPastID:    strPtrHP(testkit.PosterFilterSharedPastNewName),
		testkit.PosterFilterIDNameID:        strPtrHP(testkit.PosterFilterIDNameName),
		testkit.PosterFilterGoneID:          strPtrHP(testkit.PosterFilterGoneName),
		testkit.PosterFilterAuthorOnlyID:    nil,
		testkit.PosterFilterLateNameID:      strPtrHP(testkit.PosterFilterLateName),
		testkit.PosterFilterThreadHostID:    strPtrHP(testkit.PosterFilterThreadHostNewName),
		testkit.PosterFilterThirdID:         strPtrHP(testkit.PosterFilterThirdName),
	}
}

// fixtureHP is the loaded fixture with its messages indexed by item ID.
type fixtureHP struct {
	h      *testkit.Handle
	byItem map[int64]testkit.PosterFilterMessage
	// thread is the thread's item IDs in constituent order.
	thread []int64
}

func loadHP(t *testing.T) fixtureHP {
	t.Helper()
	h := testkit.LoadPosterFilter(t)
	ids := testkit.PosterFilterItemIDs(t, h, testkit.PosterFilterMessages)
	byItem := make(map[int64]testkit.PosterFilterMessage, len(ids))
	for i, id := range ids {
		byItem[id] = testkit.PosterFilterMessages[i]
	}
	return fixtureHP{h: h, byItem: byItem, thread: testkit.PosterFilterItemIDs(t, h, testkit.PosterFilterThread())}
}

// itemID is message id's item ID.
func (f fixtureHP) itemID(t *testing.T, id string) int64 {
	t.Helper()
	return testkit.PosterFilterItemIDs(t, f.h, []testkit.PosterFilterMessage{testkit.PosterFilterMessageByID(id)})[0]
}

// queryHP runs a single-shot core.Query for spec in mode.
func queryHP(t *testing.T, h *testkit.Handle, spec core.FilterSpec, mode coretype.RetrievalMode) []coretype.Envelope {
	t.Helper()
	f, err := core.NewFilter(spec)
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	envs, err := core.Query(context.Background(), h.Store,
		core.QueryRequest{Filter: f, K: core.MaxK, Text: textPF(mode), Mode: mode},
		testkit.OpenVisibility, core.WithEmbedder(h.Embedder))
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	return envs
}

// entryHP is one entry point returning every envelope it delivered.
type entryHP struct {
	name string
	run  func(t *testing.T, h *testkit.Handle, spec core.FilterSpec, mode coretype.RetrievalMode) []coretype.Envelope
}

var entriesHP = []entryHP{
	{name: "Query", run: queryHP},
	{name: "QueryPage", run: func(t *testing.T, h *testkit.Handle, spec core.FilterSpec, mode coretype.RetrievalMode) []coretype.Envelope {
		t.Helper()
		c := runChainPF(t, h, spec, mode, chainPageSizeHP, nil)
		if len(c.pages) < 2 {
			t.Fatalf("premise: the chain at k=%d has %d page(s), want several", chainPageSizeHP, len(c.pages))
		}
		var out []coretype.Envelope
		for _, p := range c.pages {
			out = append(out, p.Results...)
		}
		return out
	}},
}

// expectedPostersHP derives an envelope's posters from its constituents
// and the fixture's messages: the oracle every envelope is held to.
// Constituents that are not fixture messages contribute nothing; nil
// when none is.
func expectedPostersHP(cs []coretype.Constituent, byItem map[int64]testkit.PosterFilterMessage) []coretype.HitPoster {
	current := currentNamesHP()
	var out []coretype.HitPoster
	for _, c := range cs {
		m, ok := byItem[c.ItemID]
		if !ok {
			continue
		}
		j := slices.IndexFunc(out, func(p coretype.HitPoster) bool { return p.PosterID == m.Author })
		if j < 0 {
			j = len(out)
			out = append(out, coretype.HitPoster{PosterID: m.Author, NamesAtIngest: []string{}, CurrentName: current[m.Author]})
		}
		if m.NameAtIngest != "" && !slices.Contains(out[j].NamesAtIngest, m.NameAtIngest) {
			out[j].NamesAtIngest = append(out[j].NamesAtIngest, m.NameAtIngest)
		}
	}
	return out
}

// renderPostersHP renders posters for failure messages, keeping null
// distinct from a value and nil from an empty list.
func renderPostersHP(ps []coretype.HitPoster) string {
	if ps == nil {
		return "<nil>"
	}
	parts := make([]string, len(ps))
	for i, p := range ps {
		names := "<nil>"
		if p.NamesAtIngest != nil {
			names = fmt.Sprintf("%q", p.NamesAtIngest)
		}
		cur := "null"
		if p.CurrentName != nil {
			cur = fmt.Sprintf("%q", *p.CurrentName)
		}
		parts[i] = fmt.Sprintf("{%s %s %s}", p.PosterID, names, cur)
	}
	return "[" + strings.Join(parts, " ") + "]"
}

func assertPostersHP(t *testing.T, what string, got, want []coretype.HitPoster) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s: posters %s, want %s", what, renderPostersHP(got), renderPostersHP(want))
	}
}

func constituentIDsHP(cs []coretype.Constituent) []int64 {
	out := make([]int64, len(cs))
	for i, c := range cs {
		out[i] = c.ItemID
	}
	return out
}

// findHP returns the envelope whose constituents are exactly ids, in
// order, failing t when none is.
func findHP(t *testing.T, envs []coretype.Envelope, ids []int64) coretype.Envelope {
	t.Helper()
	for _, e := range envs {
		if slices.Equal(constituentIDsHP(e.Constituents), ids) {
			return e
		}
	}
	got := make([][]int64, len(envs))
	for i, e := range envs {
		got[i] = constituentIDsHP(e.Constituents)
	}
	t.Fatalf("no envelope with constituents %v; envelopes: %v", ids, got)
	return coretype.Envelope{}
}

// threadPostersHP is the thread chunk's expected posters, by hand from
// the fixture's thread roles.
func threadPostersHP() []coretype.HitPoster {
	return []coretype.HitPoster{
		{
			PosterID: testkit.PosterFilterThreadHostID,
			NamesAtIngest: []string{
				testkit.PosterFilterThreadHostName,
				testkit.PosterFilterThreadHostAltName,
				testkit.PosterFilterThreadHostCaseName,
			},
			CurrentName: strPtrHP(testkit.PosterFilterThreadHostNewName),
		},
		{
			PosterID:      testkit.PosterFilterLateNameID,
			NamesAtIngest: []string{},
			CurrentName:   strPtrHP(testkit.PosterFilterLateName),
		},
		{
			PosterID:      testkit.PosterFilterAuthorOnlyID,
			NamesAtIngest: []string{testkit.PosterFilterAuthorOnlyName},
			CurrentName:   nil,
		},
	}
}

func TestHitPosters_EveryEnvelopeMatchesItsConstituents(t *testing.T) {
	t.Parallel()
	f := loadHP(t)
	for _, entry := range entriesHP {
		for _, mode := range modesPF {
			t.Run(entry.name+"/"+string(mode), func(t *testing.T) {
				envs := entry.run(t, f.h, core.FilterSpec{}, mode)
				delivered := map[int64]bool{}
				sawThread := false
				for i, e := range envs {
					ids := constituentIDsHP(e.Constituents)
					for _, id := range ids {
						delivered[id] = true
					}
					if slices.Equal(ids, f.thread) {
						sawThread = true
					}
					want := expectedPostersHP(e.Constituents, f.byItem)
					if want == nil {
						t.Fatalf("premise: envelope %d (constituents %v) holds no fixture message", i, ids)
					}
					assertPostersHP(t, fmt.Sprintf("envelope %d (constituents %v)", i, ids), e.Posters, want)
					wantAuthor := ""
					if len(ids) == 1 {
						wantAuthor = f.byItem[ids[0]].Author
					}
					if e.Author != wantAuthor {
						t.Errorf("envelope %d (constituents %v): author %q, want %q", i, ids, e.Author, wantAuthor)
					}
				}
				if len(delivered) != len(testkit.PosterFilterMessages) {
					t.Errorf("premise: %d of %d fixture messages delivered", len(delivered), len(testkit.PosterFilterMessages))
				}
				if mode != coretype.RetrievalModeBrowse && !sawThread {
					t.Errorf("premise: no thread chunk envelope in %s", mode)
				}
			})
		}
	}
}

func TestHitPosters_ThreadChunk(t *testing.T) {
	t.Parallel()
	f := loadHP(t)
	want := threadPostersHP()

	// Premises that make the pins discriminating: the authors' poster-ID
	// order differs from their first-appearance order; the case variant
	// equals the host's name case-insensitively; the host's current name
	// is none of its names at ingest.
	order := []string{want[0].PosterID, want[1].PosterID, want[2].PosterID}
	if slices.IsSorted(order) {
		t.Fatalf("premise: first-appearance order %v is also poster-ID order", order)
	}
	host := want[0]
	if !strings.EqualFold(host.NamesAtIngest[0], host.NamesAtIngest[2]) || host.NamesAtIngest[0] == host.NamesAtIngest[2] {
		t.Fatalf("premise: %q and %q are not a case-only variant pair", host.NamesAtIngest[0], host.NamesAtIngest[2])
	}
	if slices.IsSorted(host.NamesAtIngest) {
		t.Fatalf("premise: the host's names at ingest %q are in sorted order", host.NamesAtIngest)
	}
	if slices.Contains(host.NamesAtIngest, *host.CurrentName) {
		t.Fatalf("premise: the host's current name %q is one of its names at ingest", *host.CurrentName)
	}

	for _, entry := range entriesHP {
		for _, mode := range rankedModesHP {
			t.Run(entry.name+"/"+string(mode), func(t *testing.T) {
				e := findHP(t, entry.run(t, f.h, core.FilterSpec{}, mode), f.thread)
				assertPostersHP(t, "thread chunk", e.Posters, want)
				if e.Author != "" {
					t.Errorf("thread chunk author %q, want none", e.Author)
				}
			})
		}
	}
}

func TestHitPosters_ContextOnlyAuthorsListed(t *testing.T) {
	t.Parallel()
	f := loadHP(t)
	hostID := testkit.PosterFilterThreadHostID
	specs := []struct {
		name string
		spec core.FilterSpec
	}{
		{name: "author", spec: core.FilterSpec{Author: hostID}},
		{name: "poster", spec: core.FilterSpec{Poster: &hostID}},
	}
	for _, s := range specs {
		for _, mode := range rankedModesHP {
			t.Run(s.name+"/"+string(mode), func(t *testing.T) {
				e := findHP(t, queryHP(t, f.h, s.spec, mode), f.thread)
				// Premise: only the host's messages are matched, so the other
				// two authors appear only in context constituents.
				matched := constituentIDsHP(e.MatchedConstituents)
				if len(matched) == 0 {
					t.Fatalf("premise: thread chunk has no matched constituents")
				}
				for _, id := range matched {
					if a := f.byItem[id].Author; a != hostID {
						t.Fatalf("premise: matched constituent %d is by %s, want only %s", id, a, hostID)
					}
				}
				assertPostersHP(t, "thread chunk", e.Posters, threadPostersHP())
			})
		}
	}
}

func TestHitPosters_Singletons(t *testing.T) {
	t.Parallel()
	f := loadHP(t)
	entry := func(id string, names []string, current *string) coretype.HitPoster {
		return coretype.HitPoster{PosterID: id, NamesAtIngest: names, CurrentName: current}
	}
	rows := []struct {
		name string
		msg  string
		want coretype.HitPoster
	}{
		{"renamed after ingest: past name at ingest, current name now", testkit.PosterFilterMsgBotBConvOne,
			entry(testkit.PosterFilterRenamedBotID, []string{testkit.PosterFilterRenamedBotNameB}, strPtrHP(testkit.PosterFilterRenamedBotNameA))},
		{"renamed back: current name at ingest", testkit.PosterFilterMsgBotABackConvTwo,
			entry(testkit.PosterFilterRenamedBotID, []string{testkit.PosterFilterRenamedBotNameA}, strPtrHP(testkit.PosterFilterRenamedBotNameA))},
		{"name given away after ingest", testkit.PosterFilterMsgSharedPastShared,
			entry(testkit.PosterFilterSharedPastID, []string{testkit.PosterFilterSharedName}, strPtrHP(testkit.PosterFilterSharedPastNewName))},
		{"old name at ingest, shared name now", testkit.PosterFilterMsgSharedCurrentOld,
			entry(testkit.PosterFilterSharedCurrentID, []string{testkit.PosterFilterSharedCurrentOldName}, strPtrHP(testkit.PosterFilterSharedName))},
		{"no name at ingest: empty, never the current name", testkit.PosterFilterMsgLateNameNone,
			entry(testkit.PosterFilterLateNameID, []string{}, strPtrHP(testkit.PosterFilterLateName))},
		{"late-name poster after its record", testkit.PosterFilterMsgLateNameNamed,
			entry(testkit.PosterFilterLateNameID, []string{testkit.PosterFilterLateName}, strPtrHP(testkit.PosterFilterLateName))},
		{"author-only poster: null current name", testkit.PosterFilterMsgAuthorOnly,
			entry(testkit.PosterFilterAuthorOnlyID, []string{testkit.PosterFilterAuthorOnlyName}, nil)},
		{"gone bot", testkit.PosterFilterMsgGone,
			entry(testkit.PosterFilterGoneID, []string{testkit.PosterFilterGoneName}, strPtrHP(testkit.PosterFilterGoneName))},
		{"name equal to another poster's ID", testkit.PosterFilterMsgIDName,
			entry(testkit.PosterFilterIDNameID, []string{testkit.PosterFilterIDNameName}, strPtrHP(testkit.PosterFilterIDNameName))},
	}
	for _, mode := range modesPF {
		t.Run(string(mode), func(t *testing.T) {
			envs := queryHP(t, f.h, core.FilterSpec{}, mode)
			for _, row := range rows {
				e := findHP(t, envs, []int64{f.itemID(t, row.msg)})
				assertPostersHP(t, row.name, e.Posters, []coretype.HitPoster{row.want})
				if e.Author != row.want.PosterID {
					t.Errorf("%s: author %q, want the item author %q", row.name, e.Author, row.want.PosterID)
				}
			}
		})
	}
}

func TestHitPosters_CurrentNameReadAtQueryTime(t *testing.T) {
	t.Parallel()
	for _, mode := range modesPF {
		t.Run(string(mode), func(t *testing.T) {
			t.Parallel()
			f := loadHP(t)
			shared := []int64{f.itemID(t, testkit.PosterFilterMsgSharedCurrentShared)}
			third := []int64{f.itemID(t, testkit.PosterFilterMsgThirdConvOne)}
			sharedEntry := func(current string) []coretype.HitPoster {
				return []coretype.HitPoster{{PosterID: testkit.PosterFilterSharedCurrentID,
					NamesAtIngest: []string{testkit.PosterFilterSharedName}, CurrentName: strPtrHP(current)}}
			}
			thirdEntry := func(current string) []coretype.HitPoster {
				return []coretype.HitPoster{{PosterID: testkit.PosterFilterThirdID,
					NamesAtIngest: []string{testkit.PosterFilterThirdName}, CurrentName: strPtrHP(current)}}
			}

			before := queryHP(t, f.h, core.FilterSpec{}, mode)
			assertPostersHP(t, "shared-current before the rename", findHP(t, before, shared).Posters, sharedEntry(testkit.PosterFilterSharedName))
			assertPostersHP(t, "third before the rename", findHP(t, before, third).Posters, thirdEntry(testkit.PosterFilterThirdName))

			testkit.PosterFilterApplyScript(t, f.h, testkit.PosterFilterScriptMidChain)

			after := queryHP(t, f.h, core.FilterSpec{}, mode)
			assertPostersHP(t, "shared-current after the rename", findHP(t, after, shared).Posters, sharedEntry(testkit.PosterFilterSharedCurrentMidChainName))
			assertPostersHP(t, "third after the rename", findHP(t, after, third).Posters, thirdEntry(testkit.PosterFilterSharedName))
		})
	}
}

// Legacy items added beside the fixture: far from every fixture message
// and from each other, so each stays a singleton.
const (
	legacySlackExternalIDHP  = "hit-posters-legacy-slack"
	legacyCorpusExternalIDHP = "hit-posters-legacy-corpus"
	legacyCorpusAuthorHP     = "hit-posters-corpus-author"
)

func TestHitPosters_LegacyItemsHaveNone(t *testing.T) {
	t.Parallel()
	f := loadHP(t)
	ctx := context.Background()
	legacy := []ingest.NewItem{
		{
			// The reserved legacy Slack source in a connector conversation's
			// scope; its author is a fixture poster's native ID, which is not
			// a poster ID.
			Source: ident.ReservedInstanceName, ExternalID: legacySlackExternalIDHP,
			Scope: testkit.PosterFilterConvOne, Author: testkit.PosterFilterThreadHostNative,
			Timestamp: testkit.ContractEpoch.Add(48 * time.Hour),
			SourceRef: "ref-" + legacySlackExternalIDHP,
			Text:      testkit.PosterFilterTokenConvOne + " " + testkit.PosterFilterTokenAll + " legacy slack note",
		},
		{
			Source: testkit.SourceSlackfake, ExternalID: legacyCorpusExternalIDHP,
			Scope: testkit.ChannelSearchQualityAlpha, Author: legacyCorpusAuthorHP,
			Timestamp: testkit.ContractEpoch.Add(96 * time.Hour),
			SourceRef: "ref-" + legacyCorpusExternalIDHP,
			Text:      testkit.PosterFilterTokenAll + " legacy corpus note",
		},
	}
	legacyIDs := map[int64]string{}
	for i := range legacy {
		it := legacy[i]
		if err := f.h.Sink.Emit(ctx, ingest.Event{Kind: ingest.KindNewItem, NewItem: &it}); err != nil {
			t.Fatalf("emit %s: %v", it.ExternalID, err)
		}
		stored, err := f.h.Store.LookupItemByExternalID(ctx, it.Source, it.ExternalID)
		if err != nil {
			t.Fatalf("lookup %s: %v", it.ExternalID, err)
		}
		legacyIDs[stored.ID] = it.Author
	}
	f.h.JSONL.DrainQueues(t)

	for _, entry := range entriesHP {
		for _, mode := range modesPF {
			t.Run(entry.name+"/"+string(mode), func(t *testing.T) {
				envs := entry.run(t, f.h, core.FilterSpec{}, mode)
				seenLegacy, seenConnector := 0, 0
				for _, e := range envs {
					ids := constituentIDsHP(e.Constituents)
					if author, ok := legacyIDs[ids[0]]; ok {
						seenLegacy++
						if len(ids) != 1 {
							t.Fatalf("premise: legacy item %d is in a %d-item envelope", ids[0], len(ids))
						}
						if e.Posters != nil {
							t.Errorf("legacy envelope %v: posters %s, want none (nil)", ids, renderPostersHP(e.Posters))
						}
						if e.Author != author {
							t.Errorf("legacy envelope %v: author %q, want %q", ids, e.Author, author)
						}
						continue
					}
					seenConnector++
					assertPostersHP(t, fmt.Sprintf("connector envelope %v", ids), e.Posters, expectedPostersHP(e.Constituents, f.byItem))
				}
				if seenLegacy != len(legacy) || seenConnector == 0 {
					t.Errorf("premise: %d legacy envelopes (want %d) and %d connector envelopes (want some) delivered", seenLegacy, len(legacy), seenConnector)
				}
			})
		}
	}
}

func TestHitPosters_AuthorFilterUnchanged(t *testing.T) {
	t.Parallel()
	f := loadHP(t)
	botID := testkit.PosterFilterRenamedBotID
	botMsgs := testkit.PosterFilterMessagesBy(botID)
	nameA := testkit.PosterFilterRenamedBotNameA
	rows := []struct {
		name string
		spec core.FilterSpec
		want []testkit.PosterFilterMessage
	}{
		{name: "author poster ID", spec: core.FilterSpec{Author: botID}, want: botMsgs},
		{name: "author native ID", spec: core.FilterSpec{Author: testkit.PosterFilterRenamedBotNative}},
		{name: "author current name", spec: core.FilterSpec{Author: nameA}},
		{name: "author past name", spec: core.FilterSpec{Author: testkit.PosterFilterRenamedBotNameB}},
		{name: "poster current name", spec: core.FilterSpec{Poster: &nameA}, want: botMsgs},
	}
	for _, row := range rows {
		for _, mode := range modesPF {
			t.Run(row.name+"/"+string(mode), func(t *testing.T) {
				envs := queryHP(t, f.h, row.spec, mode)
				if len(row.want) == 0 {
					if len(envs) != 0 {
						t.Errorf("%d envelopes, want none", len(envs))
					}
					return
				}
				assertSelectedPF(t, f.h, chainPF{pages: []*core.Page{{Results: envs}}}, row.want)
				for _, e := range envs {
					ids := constituentIDsHP(e.Constituents)
					if len(ids) != 1 {
						t.Fatalf("premise: the bot's messages are singletons; got constituents %v", ids)
					}
					if e.Author != botID {
						t.Errorf("envelope %v: author %q, want the item author %q", ids, e.Author, botID)
					}
					assertPostersHP(t, fmt.Sprintf("envelope %v", ids), e.Posters, expectedPostersHP(e.Constituents, f.byItem))
				}
			})
		}
	}
}
