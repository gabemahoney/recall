package core_test

// Scope: the read path x decision table. This is the
// one table in internal/core that crosses every core read path with the
// visibility decision (visibility.go). Each read path adds its rows
// here and runs them through runVisRowsV:
//
//   - The item legs: Query,
//     QueryPage and QueryPageStateDir across browse, lexical, semantic
//     and hybrid, each under {open, restricted to one channel, restricted
//     to the nonexistent conversation, empty, absent}, with and without a
//     refusing deployment (the access gate runs first, then the
//     missing-decision check). Then: visible-only counts (k, max_total,
//     has_more, more_beyond_budget, total_matching); a filter naming an
//     invisible conversation answering byte-identically to one naming a
//     nonexistent conversation; semantic and hybrid with max_total pushing
//     the requested KNN k past 4096; max_total at the max int; cursors
//     replayed under another decision; and the missing decision's place in
//     the check order. The fixture is partially drained: two visible
//     items have no vector, so every semantic and hybrid row also pins
//     that unembedded visible candidates never blank the visible results.
//     Real KNN paging across vec0 statements needs a visible population
//     past 4096, so it has its own fixture and test
//     (TestVisibility_RestrictedSemanticPagesPastVec0MaxK).
//   - The chunk legs (TestVisibility_ChunkLegTable): the
//     item-leg fixture holds no chunks (loadVisFixtureV asserts it), so
//     the chunk rows have their own chunk- and summary-drained fixture
//     (loadVisChunkFixtureV), with chunks in three conversations: the
//     visible one, one apart from it only by source and one only by
//     scope. Rows: browse over the chunked store, chunkify of item hits,
//     the chunk lexical leg and the chunk semantic leg, in lexical,
//     semantic and hybrid modes, with and without an annotation-pair
//     filter, under {open, restricted, nonexistent, empty, absent}; a
//     k=1 read where an invisible chunk outranks the visible one under
//     open; the capped chunk FTS fetch a restricted query without
//     --author or a pair takes (a k=1 lexical read whose top visible hit
//     admission suppresses, so an uncapped walk would deliver the next
//     hit and differ); visible-only counts with chunk
//     envelopes; an invisible filter byte-identical to the nonexistent
//     conversation; max_total at the max int; and cursor replay. Every
//     chunk row also checks the delivered JSON holds no envelope,
//     constituent, chunk text or topic summary of an invisible
//     conversation (assertNoInvisibleV). Chunk-kind KNN paging past 4096
//     has its own fixture (TestVisibility_RestrictedChunkKNNPagesPastVec0MaxK),
//     and a store whose visible chunk has an invisible constituent its own
//     test (TestVisibility_ChunkifyNeverHydratesAnInvisibleConstituent).
//   - Annotate and status. TestVisibility_AnnotateTable:
//     Annotate and AnnotateStateDir, by internal and by external ID, on a
//     visible item, an item invisible by scope, one invisible by source
//     and a nonexistent item, under every decision, with and without a
//     refusing deployment. An item the decision does not admit gives the
//     same typed not-found, with the same full text, as the same
//     reference into an empty store, and writes nothing; an admitted item
//     is annotated exactly as under open; absent fails closed; a refusing
//     deployment refuses every decision; and the check order (access
//     gate, missing decision, then the ingest gate, validation and the
//     store). TestVisibility_StatusTable uses audiences in place of
//     read decisions: status under every
//     audience built with no store (the zero audience; open mode; enforced,
//     disabled, visibility config missing and config error, each with
//     nothing declared and with the admin secret), with an upgrade in
//     progress, a counted reason without an upgrade block, other reasons
//     and no provider: open mode is exactly the provider's status; only
//     admin and open mode keep the done and total counts, in the upgrade
//     block and the path reasons; nothing else changes but the
//     deployment's elements and the caller block; the provider's status
//     is never mutated. Under an embedder-only outage
//     the zero audience gets no served-modes element and the
//     embedder-only fact cleared. Which conversation rows each caller state sees is
//     internal/core/status_scoping_test.go's, over the JSONL fixture, and
//     the row read's restriction is internal/store's
//     (conversation_status_test.go).
//
// Coverage (visCoverageV, checked by
// TestVisibility_CoversEveryReadPath), path by path:
//
//  1. QueryPage, QueryPageStateDir and browse total_matching: the
//     read-path table's item legs, counts, cursors and check order.
//  2. Query (browse): the item legs and the check order.
//  3. The lexical item leg: the item legs and the invisible filter rows.
//  4. The semantic item leg, KNN paging past 4096 and unembedded
//     candidates: the item legs, the KNN and max-int rows, and
//     TestVisibility_RestrictedSemanticPagesPastVec0MaxK.
//  5. Hybrid: the item legs, the KNN and max-int rows.
//  6. chunkify: the chunk legs and
//     TestVisibility_ChunkifyNeverHydratesAnInvisibleConstituent.
//  7. The chunk lexical leg: the chunk legs, the outrank and capped-fetch
//     rows.
//  8. The chunk semantic leg: the chunk legs, the outrank rows and
//     TestVisibility_RestrictedChunkKNNPagesPastVec0MaxK.
//  9. Annotate: the annotate table.
//  10. Status: the status table here; the caller-by-state table
//     (status_scoping_test.go) and the store's row reader
//     (internal/store/conversation_status_test.go).
//  11. The surfaces (MCP handlers, the serve closures, the stdio bridge,
//     the CLI commands) are not rows here: query and annotate pass
//     GatedVisibility and status the caller's declaration, so
//     cross-surface and matrix acceptance tests pin them
//     (test/acceptance/cross_surface_*, mcp_annotate_test.go and the
//     status_* acceptance tests).
//  12. The operator forget path (recall ingest slack forget): removed
//     with the legacy Slack tail, so it has no rows.
//  13. New paths. The membership reads are not rows here: their
//     restriction, empty pages and pagination are
//     internal/core/membership_test.go's, each caller state's view the
//     read path x caller state table's (caller_visibility_test.go), the
//     store's empty-set restriction internal/store/memberships_read_test.go's
//     and the end-to-end legs the matrix's
//     (test/acceptance/visibility_matrix_test.go).
//  14. Fetch and FetchStateDir: caller_visibility_test.go's caller table
//     and byte-identical chains, fetch_validation_test.go's refusal order,
//     fetch_test.go's chains and internal/store/fetch_read_test.go's reads.
//
// runVisRowsV checks on EVERY row, including rows later Tasks add, that
// no returned error text contains message text or an identifier of a
// conversation invisible under the row's decision, apart from what the
// row's own request supplied (visRowV.echoes). No row repeats that check.
//
// Not here: store-level restriction semantics
// (internal/store/visibility_items_test.go), and end-to-end restricted
// behaviour through the real surfaces, which belongs to the acceptance visibility matrix.
//
// Helpers use the V suffix to keep clear of the other helpers in package
// core_test. allFourModes, readQueryLog, stubAvailability, dbExistsD,
// assertAccessRefusalA and assertRefusedRowA are shared from their own
// files.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"hash/fnv"
	"math"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	llmfake "github.com/gabemahoney/recall/internal/llm/fake"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

const (
	// otherSourceV is the source of the fixture's one test-owned
	// conversation. Its scope is the visible channel's scope, so only the
	// source half of the conversation key sets it apart from the visible
	// conversation.
	otherSourceV = "visibility-table-other-source"

	// visPageKV is the page size of the chain-walking rows: small enough
	// that the visible browse population spans more than one page.
	visPageKV = 5

	// visMaxTotalV is a delivery budget no row's population reaches.
	visMaxTotalV = 1 << 20

	// visMaxPagesV bounds a chain walk. The longest is a one-item-per-page
	// cursor chain over every embedded item.
	visMaxPagesV = 400

	// leakPrefixRunesV is the length of the message-text prefix the
	// error-text check also looks for, so a truncated echo is caught too.
	leakPrefixRunesV = 24
)

var (
	// visibleConvV is the conversation the "restricted to one channel"
	// decision admits.
	visibleConvV = core.ConversationKey{Source: testkit.SourceSlackfake, Scope: testkit.ChannelSearchQualityAlpha}
	// bulkConvV is the optional 110-item channel, the visible population
	// of the max_total rows.
	bulkConvV = core.ConversationKey{Source: testkit.SourceSlackfake, Scope: testkit.ChannelBulkNoiseFanout}
	// nonexistentConvV is a conversation no fixture holds.
	nonexistentConvV = core.ConversationKey{Source: testkit.SourceSlackfake, Scope: testkit.NonexistentConversation}
)

// ---------------------------------------------------------------------------
// Fixture
// ---------------------------------------------------------------------------

// visFixtureV is what the rows read: the handle, every item in its store,
// which items have a vector, and every chunk.
type visFixtureV struct {
	h        *testkit.Handle
	items    []coretype.Item
	embedded map[int64]bool
	chunks   []coretype.Chunk
}

// newVisFixtureV wraps any loaded handle, reading its items, their
// embedding state and its chunks from the store after all setup is done.
// Later Tasks wrap their own handles (a chunk-drained one, say) with it.
func newVisFixtureV(t *testing.T, h *testkit.Handle) *visFixtureV {
	t.Helper()
	ctx := context.Background()
	items, err := h.Store.ListItems(ctx, store.ListFilter{})
	if err != nil {
		t.Fatalf("ListItems: %v", err)
	}
	embedded := make(map[int64]bool, len(items))
	for _, it := range items {
		has, err := h.Store.HasEmbedding(ctx, store.EmbeddingKindItem, it.ID)
		if err != nil {
			t.Fatalf("HasEmbedding(%d): %v", it.ID, err)
		}
		embedded[it.ID] = has
	}
	chunkIDs, err := h.Store.ListChunkIDs(ctx, store.ListFilter{}, nil)
	if err != nil {
		t.Fatalf("ListChunkIDs: %v", err)
	}
	byID, err := h.Store.ChunksByIDs(ctx, chunkIDs)
	if err != nil {
		t.Fatalf("ChunksByIDs: %v", err)
	}
	chunks := make([]coretype.Chunk, 0, len(chunkIDs))
	for _, id := range chunkIDs {
		chunks = append(chunks, *byID[id])
	}
	return &visFixtureV{h: h, items: items, embedded: embedded, chunks: chunks}
}

// loadVisFixtureV is the item-leg fixture: the corpus plus the optional
// bulk channel, embedded by the fake embedder and drained; then a
// test-owned conversation under otherSourceV in the visible channel's
// scope, also embedded; then two visible items whose embed rows are left
// pending. Every added item carries TokenBeacon, so the lexical legs
// reach them all.
func loadVisFixtureV(t *testing.T) *visFixtureV {
	t.Helper()
	ctx := context.Background()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	h := testkit.Load(t, testkit.Options{
		IncludeOptionalChannels: []string{testkit.ChannelBulkNoiseFanout},
		Embedder:                &testkit.EmbedderOptions{Kind: testkit.EmbedderFake, ConceptTable: ct},
		Drain:                   &testkit.DrainOptions{Mode: testkit.DrainFull},
	})
	emit := func(key core.ConversationKey, ids ...string) {
		t.Helper()
		for i, id := range ids {
			if err := h.Sink.Emit(ctx, ingest.Event{Kind: ingest.KindNewItem, NewItem: &ingest.NewItem{
				Source:     key.Source,
				ExternalID: id,
				Scope:      key.Scope,
				Timestamp:  time.Date(2027, 1, 20, 12, i, 0, 0, time.UTC),
				Author:     "visibility-table-author",
				SourceRef:  "visibility-table-ref-" + id,
				Text:       "visibility table item " + id + " carries " + testkit.TokenBeacon,
			}}); err != nil {
				t.Fatalf("emit %s: %v", id, err)
			}
		}
	}
	emit(core.ConversationKey{Source: otherSourceV, Scope: testkit.ChannelSearchQualityAlpha}, "vis-other-1", "vis-other-2")
	if _, err := h.Worker.Drain(ctx); err != nil {
		t.Fatalf("drain the other source's items: %v", err)
	}
	emit(visibleConvV, "vis-pending-1", "vis-pending-2")

	fx := newVisFixtureV(t, h)

	// Premises the rows rely on.
	var chunks int
	if err := h.Store.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM chunks`).Scan(&chunks); err != nil {
		t.Fatalf("count chunks: %v", err)
	}
	if chunks != 0 {
		t.Fatalf("premise: the item-leg fixture holds %d chunk(s), want none, so no chunk leg contributes", chunks)
	}
	var visEmbedded, visPending int
	for _, it := range fx.items {
		if it.Scope == testkit.NonexistentConversation {
			t.Fatalf("premise: item %d is in testkit.NonexistentConversation", it.ID)
		}
		if keyOfV(it) == visibleConvV {
			if fx.embedded[it.ID] {
				visEmbedded++
			} else {
				visPending++
			}
		}
	}
	if visEmbedded == 0 || visPending == 0 {
		t.Fatalf("premise: the visible channel has %d embedded and %d unembedded item(s), want some of each", visEmbedded, visPending)
	}
	for _, mode := range allFourModes {
		all := fx.want(mode, testkit.TokenBeacon, openDecisionV)
		vis := fx.want(mode, testkit.TokenBeacon, visibleDecisionV)
		if len(vis) == 0 || len(vis) >= len(all) {
			t.Fatalf("premise: %s reaches %d visible of %d item(s); want some visible and some invisible", mode, len(vis), len(all))
		}
	}
	return fx
}

// keyOfV is an item's conversation.
func keyOfV(it coretype.Item) core.ConversationKey {
	return core.ConversationKey{Source: string(it.Source), Scope: it.Scope}
}

// want is, independent of any query, every item visible under d that a
// read of mode for token reaches: browse every item, lexical the items
// whose text carries token, semantic the embedded items, hybrid the union
// of the two ranked legs. Sorted.
func (fx *visFixtureV) want(mode coretype.RetrievalMode, token string, d visDecisionV) []int64 {
	var out []int64
	for _, it := range fx.items {
		if !d.admits(keyOfV(it)) {
			continue
		}
		lex := strings.Contains(strings.ToLower(it.Text), strings.ToLower(token))
		sem := fx.embedded[it.ID]
		var reached bool
		switch mode {
		case coretype.RetrievalModeBrowse:
			reached = true
		case coretype.RetrievalModeLexical:
			reached = lex
		case coretype.RetrievalModeSemantic:
			reached = sem
		case coretype.RetrievalModeHybrid:
			reached = lex || sem
		}
		if reached {
			out = append(out, it.ID)
		}
	}
	slices.Sort(out)
	return out
}

// leakNeedlesV is what no error text may contain under d: every item's
// message text and its prefix, every chunk's topic summary (derived from
// message text), and every scope or source that only conversations
// invisible under d carry.
func (fx *visFixtureV) leakNeedlesV(d visDecisionV) []string {
	visScopes, visSources := map[string]bool{}, map[string]bool{}
	for _, it := range fx.items {
		if d.admits(keyOfV(it)) {
			visScopes[it.Scope] = true
			visSources[string(it.Source)] = true
		}
	}
	set := map[string]bool{}
	for _, ch := range fx.chunks {
		set[ch.TopicSummary] = true
	}
	for _, it := range fx.items {
		set[it.Text] = true
		if r := []rune(it.Text); len(r) > leakPrefixRunesV {
			set[string(r[:leakPrefixRunesV])] = true
		}
		if d.admits(keyOfV(it)) {
			continue
		}
		if it.Scope != "" && !visScopes[it.Scope] {
			set[it.Scope] = true
		}
		if !visSources[string(it.Source)] {
			set[string(it.Source)] = true
		}
	}
	return sortedNonEmptyV(set)
}

// sortedNonEmptyV is the non-empty members of set, sorted.
func sortedNonEmptyV(set map[string]bool) []string {
	return slices.Sorted(func(yield func(string) bool) {
		for s := range set {
			if s != "" && !yield(s) {
				return
			}
		}
	})
}

// ---------------------------------------------------------------------------
// Decisions
// ---------------------------------------------------------------------------

// visDecisionV is one decision of the table, with the conversations it
// admits so a row can compute what is invisible. Restricted decisions are
// built only through core.RestrictedVisibility (restrictedV).
type visDecisionV struct {
	name string
	vis  core.Visibility
	sees []core.ConversationKey
}

// restrictedV is the decision restricted to keys (none: the empty set).
func restrictedV(name string, keys ...core.ConversationKey) visDecisionV {
	return visDecisionV{name: name, vis: core.RestrictedVisibility(keys), sees: keys}
}

// admits reports whether k is visible under d. Nothing is visible without
// a decision.
func (d visDecisionV) admits(k core.ConversationKey) bool {
	return d.vis.IsOpen() || slices.Contains(d.sees, k)
}

// absent reports whether d is no decision at all.
func (d visDecisionV) absent() bool { return !d.vis.IsOpen() && !d.vis.IsRestricted() }

// oracleSpecV is the filter that, under the open decision, selects what
// the restricted decision d admits: its one conversation, or the
// nonexistent conversation when it admits none.
func (d visDecisionV) oracleSpecV(t *testing.T) core.FilterSpec {
	t.Helper()
	switch len(d.sees) {
	case 0:
		return core.FilterSpec{Source: nonexistentConvV.Source, Scope: nonexistentConvV.Scope}
	case 1:
		return core.FilterSpec{Source: d.sees[0].Source, Scope: d.sees[0].Scope}
	}
	t.Fatalf("decision %q admits %d conversations; the oracle filter names one", d.name, len(d.sees))
	return core.FilterSpec{}
}

var (
	openDecisionV    = visDecisionV{name: "open", vis: testkit.OpenVisibility}
	visibleDecisionV = restrictedV("restricted to one channel", visibleConvV)
	absentDecisionV  = visDecisionV{name: "absent"}
)

// decisionsV is the decision axis of the item-leg table.
func decisionsV() []visDecisionV {
	return []visDecisionV{
		openDecisionV,
		visibleDecisionV,
		restrictedV("restricted to the nonexistent conversation", nonexistentConvV),
		restrictedV("empty"),
		absentDecisionV,
	}
}

// ---------------------------------------------------------------------------
// Rows and the runner
// ---------------------------------------------------------------------------

// visRowV is one row. run performs the read, makes the row's own
// assertions and returns the error the read returned (nil if none);
// decision is what the read ran under, which tells the runner what is
// invisible. echoes are strings the row's own request carries that an
// error may echo back (an annotate reference's source and external ID):
// the caller supplied them, so echoing them reveals nothing.
type visRowV struct {
	name     string
	decision visDecisionV
	run      func(t *testing.T) error
	echoes   []string
}

// runVisRowsV runs every row as a subtest, then checks the returned
// error's text, less the row's echoes, against the fixture: no message
// text, and no identifier of a conversation invisible under the row's
// decision.
func runVisRowsV(t *testing.T, fx *visFixtureV, rows []visRowV) {
	t.Helper()
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			err := r.run(t)
			if err == nil {
				return
			}
			text := err.Error()
			for _, e := range r.echoes {
				if e != "" {
					text = strings.ReplaceAll(text, e, "")
				}
			}
			for _, needle := range fx.leakNeedlesV(r.decision) {
				if strings.Contains(text, needle) {
					t.Errorf("error text %q contains %q, message text or an invisible conversation's identifier", err.Error(), needle)
				}
			}
		})
	}
}

// visGroupV is a named row group of a table test over fixture type F. Each
// table's groups are a package-level list, so the coverage check
// (TestVisibility_CoversEveryReadPath) can see every group by name.
type visGroupV[F any] struct {
	name string
	rows func(F) []visRowV
}

// runVisGroupsV runs each group as a subtest of its rows over fx, with
// base as the runner's fixture.
func runVisGroupsV[F any](t *testing.T, fx F, base *visFixtureV, groups []visGroupV[F]) {
	t.Helper()
	for _, g := range groups {
		t.Run(g.name, func(t *testing.T) { runVisRowsV(t, base, g.rows(fx)) })
	}
}

// ---------------------------------------------------------------------------
// Entry points
// ---------------------------------------------------------------------------

// visReadV is what an entry point delivered: Query's envelopes, or every
// page of a chain walked to its end and their envelopes.
type visReadV struct {
	envs  []coretype.Envelope
	pages []*core.Page // nil for Query
	data  bool         // a page or envelopes came back alongside an error
}

// delivered reports whether the read returned any data.
func (r visReadV) delivered() bool { return r.data || r.envs != nil || len(r.pages) > 0 }

// ids is the item ID of every delivered envelope, in order. The
// item-leg fixture has no chunks, so every envelope is one item.
func (r visReadV) ids(t *testing.T) []int64 {
	t.Helper()
	out := make([]int64, 0, len(r.envs))
	for _, e := range r.envs {
		if len(e.Constituents) != 1 {
			t.Fatalf("envelope with %d constituents: the item-leg rows expect single-item envelopes only", len(e.Constituents))
		}
		out = append(out, e.Constituents[0].ItemID)
	}
	return out
}

// keys is the envelope key (envKeyV) of every delivered envelope, in
// order. Unlike ids it takes chunk envelopes.
func (r visReadV) keys() []string {
	out := make([]string, 0, len(r.envs))
	for _, e := range r.envs {
		out = append(out, envKeyV(e))
	}
	return out
}

// jsonV encodes the read with request_id normalised, and with cursors
// dropped when dropCursors is set (a cursor encodes the request's filter,
// so two equal chains reached through different filters differ there).
func (r visReadV) jsonV(t *testing.T, dropCursors bool) string {
	t.Helper()
	var v any = r.envs
	if r.pages != nil {
		ps := make([]core.Page, len(r.pages))
		for i, p := range r.pages {
			c := *p
			c.RequestID = nil
			if dropCursors {
				c.NextCursor = nil
			}
			ps[i] = c
		}
		v = ps
	}
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal read: %v", err)
	}
	return string(b)
}

// visEntryV is one core read entry point. read delivers the whole result
// of req under vis.
type visEntryV struct {
	name string
	// logsRefusal: a fresh query the caller gate refuses writes one
	// refused query_log row (QueryPage and QueryPageStateDir; the bare
	// Query writes no query log).
	logsRefusal bool
	read        func(t *testing.T, req core.PageRequest, vis core.Visibility, opts ...core.QueryOption) (visReadV, error)
}

// entriesV is the entry-point axis. Query has no chain, so it reads at
// MaxK, which covers the fixture; the page entries walk the chain.
func entriesV(fx *visFixtureV) []visEntryV {
	ctx := context.Background()
	return []visEntryV{
		{"Query", false, func(t *testing.T, req core.PageRequest, vis core.Visibility, opts ...core.QueryOption) (visReadV, error) {
			envs, err := core.Query(ctx, fx.h.Store, core.QueryRequest{Filter: req.Filter, K: core.MaxK, Text: req.Text, Mode: req.Mode}, vis, opts...)
			if err != nil {
				return visReadV{data: envs != nil}, err
			}
			return visReadV{envs: envs}, nil
		}},
		{"QueryPage", true, func(t *testing.T, req core.PageRequest, vis core.Visibility, opts ...core.QueryOption) (visReadV, error) {
			return walkV(t, req, func(r core.PageRequest) (*core.Page, error) {
				return core.QueryPage(ctx, fx.h.Store, r, vis, opts...)
			})
		}},
		{"QueryPageStateDir", true, func(t *testing.T, req core.PageRequest, vis core.Visibility, opts ...core.QueryOption) (visReadV, error) {
			return walkV(t, req, func(r core.PageRequest) (*core.Page, error) {
				return core.QueryPageStateDir(ctx, fx.h.StateDir, r, vis, opts...)
			})
		}},
	}
}

// walkV walks a chain from req (fresh or a cursor) to its terminal page.
func walkV(t *testing.T, req core.PageRequest, page func(core.PageRequest) (*core.Page, error)) (visReadV, error) {
	t.Helper()
	var r visReadV
	for range visMaxPagesV {
		p, err := page(req)
		if err != nil {
			r.data = r.data || p != nil
			return r, err
		}
		r.pages = append(r.pages, p)
		r.envs = append(r.envs, p.Results...)
		if !p.HasMore {
			return r, nil
		}
		if p.NextCursor == nil {
			t.Fatalf("page %d has has_more but no cursor", len(r.pages))
		}
		req = core.PageRequest{Cursor: *p.NextCursor}
	}
	t.Fatalf("no terminal page within %d pages", visMaxPagesV)
	return r, nil
}

// reqV builds a fresh page request. Browse carries no text.
func reqV(t *testing.T, mode coretype.RetrievalMode, token string, spec core.FilterSpec, k, maxTotal int) core.PageRequest {
	t.Helper()
	f, err := core.NewFilter(spec)
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	req := core.PageRequest{Filter: f, K: k, KHasValue: true, MaxTotal: maxTotal, Mode: mode}
	if mode != coretype.RetrievalModeBrowse {
		req.Text = token
	}
	return req
}

// assertIDsV checks got holds exactly want, each once, in any order.
func assertIDsV(t *testing.T, got, want []int64) {
	t.Helper()
	sorted := slices.Sorted(slices.Values(got))
	if !slices.Equal(sorted, want) {
		t.Errorf("delivered %d item(s) %v, want exactly %d %v", len(got), sorted, len(want), want)
	}
}

// assertMissingV checks err is the fail-closed missing-decision error and
// nothing else.
func assertMissingV(t *testing.T, err error) {
	t.Helper()
	var missing *core.MissingVisibilityError
	if !errors.As(err, &missing) || !errors.Is(err, core.ErrVisibilityMissing) {
		t.Fatalf("err = %T (%v), want *core.MissingVisibilityError", err, err)
	}
	if errors.Is(err, core.ErrAccessRefused) || errors.Is(err, core.ErrQueryRefused) {
		t.Errorf("missing-decision error %v also reads as an access or availability refusal", err)
	}
}

// ---------------------------------------------------------------------------
// The table
// ---------------------------------------------------------------------------

// readPathGroupsV are TestVisibility_ReadPathTable's row groups.
var readPathGroupsV = []visGroupV[*visFixtureV]{
	{"item legs", itemLegRowsV},
	{"visible-only counts", countRowsV},
	{"invisible filter matches nonexistent", invisibleFilterRowsV},
	{"KNN past 4096 under restriction", knnPastLimitRowsV},
	{"max_total at max int under restriction", maxIntRowsV},
	{"cursors", cursorRowsV},
	{"check order", checkOrderRowsV},
}

func TestVisibility_ReadPathTable(t *testing.T) {
	fx := loadVisFixtureV(t)
	runVisGroupsV(t, fx, fx, readPathGroupsV)
}

// itemLegRowsV: entry point x mode x decision, with no deployment and
// with a refusing one. Open reaches every match; restricted reaches every
// visible match and nothing else, and its JSON equals the open read
// filtered to the visible conversation; the nonexistent and empty
// decisions reach nothing; absent fails closed. A refusing deployment
// refuses every decision, absent included. A refused read delivers no
// data. The caller refusal of a fresh query writes exactly one refused
// query_log row through the entry points that keep the query log (and
// none through Query); the missing-decision refusal writes none.
func itemLegRowsV(fx *visFixtureV) []visRowV {
	refusing := core.WithDeployment(core.Deployment{Kind: core.DeploymentConnector})
	emb := core.WithEmbedder(fx.h.Embedder)
	var rows []visRowV
	for _, e := range entriesV(fx) {
		for _, mode := range allFourModes {
			for _, d := range decisionsV() {
				for _, refused := range []bool{false, true} {
					name := e.name + "/" + string(mode) + "/" + d.name
					if refused {
						name += "/refusing deployment"
					}
					rows = append(rows, visRowV{name: name, decision: d, run: func(t *testing.T) error {
						opts := []core.QueryOption{emb}
						if refused {
							opts = append(opts, refusing)
						}
						req := reqV(t, mode, testkit.TokenBeacon, core.FilterSpec{}, visPageKV, visMaxTotalV)
						logsBefore := len(readQueryLog(t, fx.h.Store))
						got, err := e.read(t, req, d.vis, opts...)
						if refused || d.absent() {
							if refused {
								assertAccessRefusalA(t, err, core.RefusalCallerIdentityMissing, core.AccessRefusalCaller, nil)
							} else {
								assertMissingV(t, err)
							}
							if got.delivered() {
								t.Error("a refused read delivered data")
							}
							if refused && e.logsRefusal {
								assertRefusedRowA(t, fx.h.Store, logsBefore, core.RefusalCallerIdentityMissing)
							} else if n := len(readQueryLog(t, fx.h.Store)); n != logsBefore {
								t.Errorf("a refused read wrote query_log rows: %d -> %d", logsBefore, n)
							}
							return err
						}
						if err != nil {
							t.Fatalf("read: %v", err)
						}
						assertIDsV(t, got.ids(t), fx.want(mode, testkit.TokenBeacon, d))
						if d.vis.IsRestricted() {
							oreq := reqV(t, mode, testkit.TokenBeacon, d.oracleSpecV(t), visPageKV, visMaxTotalV)
							oracle, err := e.read(t, oreq, testkit.OpenVisibility, emb)
							if err != nil {
								t.Fatalf("oracle read: %v", err)
							}
							if g, w := got.jsonV(t, true), oracle.jsonV(t, true); g != w {
								t.Errorf("restricted read differs from the open read filtered to what the decision admits\n got: %s\nwant: %s", g, w)
							}
						}
						return nil
					}})
				}
			}
		}
	}
	return rows
}

// countRowsV: under restriction k, max_total, has_more,
// more_beyond_budget and total_matching count visible matches only. Each
// row's premise is that the same request under open does see more.
func countRowsV(fx *visFixtureV) []visRowV {
	ctx := context.Background()
	emb := core.WithEmbedder(fx.h.Embedder)
	d := visibleDecisionV
	page := func(t *testing.T, req core.PageRequest, vis core.Visibility) *core.Page {
		t.Helper()
		p, err := core.QueryPage(ctx, fx.h.Store, req, vis, emb)
		if err != nil {
			t.Fatalf("QueryPage: %v", err)
		}
		return p
	}
	assertTotal := func(t *testing.T, mode coretype.RetrievalMode, p *core.Page, n int) {
		t.Helper()
		if mode == coretype.RetrievalModeBrowse && (p.TotalMatching == nil || *p.TotalMatching != int64(n)) {
			t.Errorf("total_matching = %v, want the visible count %d", p.TotalMatching, n)
		}
	}
	var rows []visRowV
	for _, mode := range allFourModes {
		n := len(fx.want(mode, testkit.TokenBeacon, d))
		rows = append(rows,
			visRowV{name: string(mode) + "/k equals the visible count", decision: d, run: func(t *testing.T) error {
				req := reqV(t, mode, testkit.TokenBeacon, core.FilterSpec{}, n, visMaxTotalV)
				if !page(t, req, testkit.OpenVisibility).HasMore {
					t.Fatal("premise: under open the same request has more")
				}
				p := page(t, req, d.vis)
				if len(p.Results) != n || p.HasMore || p.MoreBeyondBudget || p.NextCursor != nil {
					t.Errorf("page of %d, has_more=%v, more_beyond_budget=%v, cursor=%v; want all %d visible matches and nothing more",
						len(p.Results), p.HasMore, p.MoreBeyondBudget, p.NextCursor != nil, n)
				}
				assertTotal(t, mode, p, n)
				return nil
			}},
			visRowV{name: string(mode) + "/max_total equals the visible count", decision: d, run: func(t *testing.T) error {
				req := reqV(t, mode, testkit.TokenBeacon, core.FilterSpec{}, core.MaxK, n)
				if !page(t, req, testkit.OpenVisibility).MoreBeyondBudget {
					t.Fatal("premise: under open the same request ends with more_beyond_budget")
				}
				p := page(t, req, d.vis)
				if len(p.Results) != n || p.HasMore || p.MoreBeyondBudget {
					t.Errorf("page of %d, has_more=%v, more_beyond_budget=%v; want all %d visible matches and the budget not exceeded",
						len(p.Results), p.HasMore, p.MoreBeyondBudget, n)
				}
				assertTotal(t, mode, p, n)
				return nil
			}},
			visRowV{name: string(mode) + "/k one short of the visible count", decision: d, run: func(t *testing.T) error {
				got, err := walkV(t, reqV(t, mode, testkit.TokenBeacon, core.FilterSpec{}, n-1, visMaxTotalV), func(r core.PageRequest) (*core.Page, error) {
					return core.QueryPage(ctx, fx.h.Store, r, d.vis, emb)
				})
				if err != nil {
					t.Fatalf("walk: %v", err)
				}
				if len(got.pages) != 2 || len(got.pages[0].Results) != n-1 || len(got.pages[1].Results) != 1 || got.pages[1].MoreBeyondBudget {
					t.Errorf("chain of %d page(s); want a page of %d then a last page of 1 with more_beyond_budget false", len(got.pages), n-1)
				}
				for _, p := range got.pages {
					assertTotal(t, mode, p, n)
				}
				assertIDsV(t, got.ids(t), fx.want(mode, testkit.TokenBeacon, d))
				return nil
			}},
		)
	}
	return rows
}

// invisibleFilterRowsV: under restriction, a filter naming an invisible
// conversation, or selecting only invisible messages, answers with JSON
// byte-identical (request_id normalised) to a filter naming the
// nonexistent conversation. Each filter's premise is that under open it
// does select something.
func invisibleFilterRowsV(fx *visFixtureV) []visRowV {
	emb := core.WithEmbedder(fx.h.Embedder)
	d := visibleDecisionV
	filters := []struct {
		name  string
		spec  core.FilterSpec
		token string
	}{
		{"filter names an invisible channel by scope", core.FilterSpec{Scope: testkit.ChannelSearchQualityBeta}, testkit.TokenBeacon},
		{"filter names an invisible conversation by source", core.FilterSpec{Source: otherSourceV}, testkit.TokenBeacon},
		{"filter names an invisible conversation by source and scope", core.FilterSpec{Source: otherSourceV, Scope: testkit.ChannelSearchQualityAlpha}, testkit.TokenBeacon},
		{"filter selects only invisible messages", core.FilterSpec{Author: testkit.AuthorOrionMatsuda}, testkit.TokenBulkNoiseSentinel55},
	}
	var rows []visRowV
	for _, e := range entriesV(fx) {
		for _, mode := range allFourModes {
			for _, f := range filters {
				rows = append(rows, visRowV{name: e.name + "/" + string(mode) + "/" + f.name, decision: d, run: func(t *testing.T) error {
					req := reqV(t, mode, f.token, f.spec, visPageKV, visMaxTotalV)
					open, err := e.read(t, req, testkit.OpenVisibility, emb)
					if err != nil || len(open.envs) == 0 {
						t.Fatalf("premise: under open the filter selects nothing (err %v)", err)
					}
					got, err := e.read(t, req, d.vis, emb)
					if err != nil {
						return err
					}
					want, err := e.read(t, reqV(t, mode, f.token, core.FilterSpec{Scope: testkit.NonexistentConversation}, visPageKV, visMaxTotalV), d.vis, emb)
					if err != nil {
						t.Fatalf("nonexistent-conversation read: %v", err)
					}
					if len(want.envs) != 0 {
						t.Fatalf("premise: the nonexistent-conversation read delivered %d envelope(s)", len(want.envs))
					}
					if g, w := got.jsonV(t, false), want.jsonV(t, false); g != w {
						t.Errorf("invisible-filter read is not byte-identical to the nonexistent-conversation read\n got: %s\nwant: %s", g, w)
					}
					return nil
				}})
			}
		}
	}
	return rows
}

// knnPastLimitRowsV checks paging under restriction: a max_total that pushes
// the requested KNN k past vec0's limit of 4096 still returns exactly the
// visible semantic or hybrid set, unembedded visible candidates included
// in the candidate list without blanking it. The visible set here is
// smaller than the limit, so KNNSearch cuts k to it and runs one
// statement; TestVisibility_RestrictedSemanticPagesPastVec0MaxK covers a
// visible set that pages.
func knnPastLimitRowsV(fx *visFixtureV) []visRowV {
	emb := core.WithEmbedder(fx.h.Embedder)
	d := visibleDecisionV
	var rows []visRowV
	for _, mode := range []coretype.RetrievalMode{coretype.RetrievalModeSemantic, coretype.RetrievalModeHybrid} {
		for _, c := range []struct {
			label string
			mt    int
		}{{"max_total 4096 puts k one past the limit", 4096}, {"huge max_total", 1 << 50}} {
			mt := c.mt
			rows = append(rows, visRowV{name: string(mode) + "/" + c.label, decision: d, run: func(t *testing.T) error {
				defer func() {
					if r := recover(); r != nil {
						t.Fatalf("QueryPage(max_total=%d) panicked: %v", mt, r)
					}
				}()
				p, err := core.QueryPage(context.Background(), fx.h.Store, reqV(t, mode, testkit.TokenBeacon, core.FilterSpec{}, core.MaxK, mt), d.vis, emb)
				if err != nil {
					return err
				}
				assertIDsV(t, visReadV{envs: p.Results}.ids(t), fx.want(mode, testkit.TokenBeacon, d))
				if p.HasMore || p.MoreBeyondBudget {
					t.Errorf("has_more=%v more_beyond_budget=%v, want both false", p.HasMore, p.MoreBeyondBudget)
				}
				return nil
			}})
		}
	}
	return rows
}

// maxIntRowsV checks the integer limit under restriction: max_total at the max int
// delivers the whole visible population (the 110-item bulk channel, more
// than DefaultK), each item once, ending with more_beyond_budget false.
func maxIntRowsV(fx *visFixtureV) []visRowV {
	emb := core.WithEmbedder(fx.h.Embedder)
	d := restrictedV("restricted to the bulk channel", bulkConvV)
	var rows []visRowV
	for _, mode := range allFourModes {
		for _, k := range []int{10, core.MaxK} {
			rows = append(rows, visRowV{name: fmt.Sprintf("%s/k=%d", mode, k), decision: d, run: func(t *testing.T) error {
				want := fx.want(mode, testkit.TokenBulkNoiseSentinel55, d)
				if len(want) != testkit.BulkNoiseItemCount {
					t.Fatalf("premise: %d visible matches, want the %d bulk items", len(want), testkit.BulkNoiseItemCount)
				}
				req := reqV(t, mode, testkit.TokenBulkNoiseSentinel55, core.FilterSpec{}, k, math.MaxInt)
				pages := testkit.WalkAllPages(context.Background(), t, fx.h, req, d.vis, visMaxPagesV, emb)
				var got []int64
				for _, p := range pages {
					got = append(got, visReadV{envs: p.Results}.ids(t)...)
				}
				assertIDsV(t, got, want)
				if pages[len(pages)-1].MoreBeyondBudget {
					t.Error("the chain ends with more_beyond_budget true, want false")
				}
				return nil
			}})
		}
	}
	return rows
}

// cursorRowsV proves a cursor carries no decision, so a resumed page
// is evaluated under the decision passed with it, and its payload is the
// same whichever decision issued it. Browse, lexical and semantic scores
// do not depend on the population, so the resumed chain is exactly the
// rest of that decision's order; hybrid's RRF scores do, so its rows
// check only which items the chain may reach.
func cursorRowsV(fx *visFixtureV) []visRowV {
	ctx := context.Background()
	emb := core.WithEmbedder(fx.h.Embedder)
	d := visibleDecisionV
	firstPage := func(t *testing.T, req core.PageRequest, vis core.Visibility) *core.Page {
		t.Helper()
		p, err := core.QueryPage(ctx, fx.h.Store, req, vis, emb)
		if err != nil || p.NextCursor == nil {
			t.Fatalf("page 1: %+v, %v; want a page with a cursor", p, err)
		}
		return p
	}
	resume := func(t *testing.T, cursor string, vis core.Visibility) (visReadV, error) {
		return walkV(t, core.PageRequest{Cursor: cursor}, func(r core.PageRequest) (*core.Page, error) {
			return core.QueryPage(ctx, fx.h.Store, r, vis, emb)
		})
	}
	var rows []visRowV
	for _, mode := range allFourModes {
		exact := mode != coretype.RetrievalModeHybrid
		rows = append(rows,
			visRowV{name: "issued under open, replayed under restricted/" + string(mode), decision: d, run: func(t *testing.T) error {
				p1 := firstPage(t, reqV(t, mode, testkit.TokenBeacon, core.FilterSpec{}, 1, visMaxTotalV), testkit.OpenVisibility)
				rest, err := resume(t, *p1.NextCursor, d.vis)
				if err != nil {
					return err
				}
				first := visReadV{envs: p1.Results}.ids(t)
				want := slices.DeleteFunc(fx.want(mode, testkit.TokenBeacon, d), func(id int64) bool { return slices.Contains(first, id) })
				got := rest.ids(t)
				if exact {
					assertIDsV(t, got, want)
					return nil
				}
				for _, id := range got {
					if !slices.Contains(want, id) {
						t.Errorf("resumed chain delivered item %d, which is invisible or was on page 1", id)
					}
				}
				return nil
			}},
			visRowV{name: "issued under restricted, replayed under open/" + string(mode), decision: openDecisionV, run: func(t *testing.T) error {
				p1 := firstPage(t, reqV(t, mode, testkit.TokenBeacon, core.FilterSpec{}, 1, visMaxTotalV), d.vis)
				rest, err := resume(t, *p1.NextCursor, testkit.OpenVisibility)
				if err != nil {
					return err
				}
				first := visReadV{envs: p1.Results}.ids(t)[0]
				got := rest.ids(t)
				var invisible bool
				for _, id := range got {
					invisible = invisible || !slices.Contains(fx.want(mode, testkit.TokenBeacon, d), id)
				}
				if !invisible {
					t.Errorf("resumed chain delivered only visible items %v; under open it must reach invisible ones too", got)
				}
				if !exact {
					// RRF scores rise when the population shrinks, so page 1's
					// keyset can sit above the item's own open score and the
					// open chain may deliver it again. Only check the chain
					// stays within the open matches.
					all := fx.want(mode, testkit.TokenBeacon, openDecisionV)
					for _, id := range got {
						if !slices.Contains(all, id) {
							t.Errorf("resumed chain delivered item %d, which no open read matches", id)
						}
					}
					return nil
				}
				// The rest of the open order after page 1's item. Walk the
				// whole chain: even MaxK is only an upper bound per page.
				all, err := walkV(t, reqV(t, mode, testkit.TokenBeacon, core.FilterSpec{}, core.MaxK, visMaxTotalV), func(r core.PageRequest) (*core.Page, error) {
					return core.QueryPage(ctx, fx.h.Store, r, testkit.OpenVisibility, emb)
				})
				if err != nil {
					t.Fatalf("open order: %v", err)
				}
				order := all.ids(t)
				at := slices.Index(order, first)
				if at < 0 {
					t.Fatalf("page 1's item %d is not in the open order", first)
				}
				assertIDsV(t, got, slices.Sorted(slices.Values(order[at+1:])))
				return nil
			}},
			visRowV{name: "payload is the same under open and restricted/" + string(mode), decision: d, run: func(t *testing.T) error {
				req := reqV(t, mode, testkit.TokenBeacon, d.oracleSpecV(t), 1, visMaxTotalV)
				payload := func(vis core.Visibility) *core.CursorPayload {
					t.Helper()
					cp, err := core.DecodeCursor(*firstPage(t, req, vis).NextCursor)
					if err != nil {
						t.Fatalf("DecodeCursor: %v", err)
					}
					cp.RequestID, cp.ReferenceTime = "", time.Time{}
					return cp
				}
				if o, r := payload(testkit.OpenVisibility), payload(d.vis); !reflect.DeepEqual(o, r) {
					t.Errorf("cursor payload differs by decision\n open: %+v\n restricted: %+v", o, r)
				}
				return nil
			}},
		)
	}
	return rows
}

// checkOrderRowsV: the missing-decision check runs right after the access
// gate (whose precedence the item-leg rows pin with a refusing
// deployment) and before request validation, cursor decode, the
// availability gate and opening the store.
func checkOrderRowsV(fx *visFixtureV) []visRowV {
	ctx := context.Background()
	d := absentDecisionV
	browse := func(t *testing.T) core.PageRequest {
		return reqV(t, coretype.RetrievalModeBrowse, "", core.FilterSpec{}, visPageKV, visMaxTotalV)
	}
	rows := []visRowV{
		{name: "before request validation", decision: d, run: func(t *testing.T) error {
			_, err := core.QueryPage(ctx, fx.h.Store, core.PageRequest{K: -1, KHasValue: true}, d.vis)
			assertMissingV(t, err)
			return err
		}},
		{name: "before cursor decode", decision: d, run: func(t *testing.T) error {
			_, err := core.QueryPage(ctx, fx.h.Store, core.PageRequest{Cursor: testkit.InvalidCursorMalformed}, d.vis)
			assertMissingV(t, err)
			return err
		}},
		{name: "before opening the store/Query with no store", decision: d, run: func(t *testing.T) error {
			_, err := core.Query(ctx, nil, core.QueryRequest{K: visPageKV, Mode: coretype.RetrievalModeBrowse}, d.vis)
			assertMissingV(t, err)
			return err
		}},
		{name: "before opening the store/QueryPage with no store", decision: d, run: func(t *testing.T) error {
			_, err := core.QueryPage(ctx, nil, browse(t), d.vis)
			assertMissingV(t, err)
			return err
		}},
		{name: "before opening the store/QueryPageStateDir creates no database", decision: d, run: func(t *testing.T) error {
			dir := t.TempDir()
			_, err := core.QueryPageStateDir(ctx, dir, browse(t), d.vis)
			assertMissingV(t, err)
			if dbExistsD(t, dir) {
				t.Error("a refused state-dir read created a database")
			}
			return err
		}},
	}
	for _, e := range entriesV(fx) {
		rows = append(rows, visRowV{name: "before the availability gate/" + e.name, decision: d, run: func(t *testing.T) error {
			gate := &stubAvailability{reason: availability.ReasonEmbedderDown, refuse: true}
			_, err := e.read(t, browse(t), d.vis, core.WithAvailability(gate))
			assertMissingV(t, err)
			if gate.calls != 0 {
				t.Errorf("availability gate consulted %d time(s) before the missing-decision check", gate.calls)
			}
			return err
		}})
	}
	return rows
}

// ---------------------------------------------------------------------------
// KNN paging past vec0MaxK within a restricted population
// ---------------------------------------------------------------------------

const (
	// visBulkVisibleV is the visible embedded population of the paging
	// row: past vec0's per-statement k limit of 4096, so the restricted
	// KNN must page across statements.
	visBulkVisibleV = 4096 + 104
	// visBulkSourceV is the source of the visible bulk conversation.
	visBulkSourceV = "visibility-table-bulk-source"
)

// visBulkConvV is the visible bulk conversation. Its scope is the corpus
// channel the fixture loads, so only the source half of the key sets it
// apart from the invisible corpus items.
var visBulkConvV = core.ConversationKey{Source: visBulkSourceV, Scope: testkit.ChannelSearchQualityBeta}

// loadVisBulkFixtureV is the paging row's fixture: the one corpus channel
// ChannelSearchQualityBeta (invisible under the row's decision), plus
// visBulkVisibleV items in visBulkConvV and two of its items left without
// a vector. Every corpus item's vector is the query vector itself, so a
// restricted KNN statement that lost its candidate constraint would
// return them first; the visible items sit at distinct distances from it.
// Vectors are written the way an upgrade does (under the active model
// while a staging model is active, then flipped back), since one
// WriteEmbedding per item would cost thousands of commits. The fixture
// records which items it embedded itself rather than through
// newVisFixtureV, whose per-item HasEmbedding scans the whole embedding
// partition and is quadratic at this size.
func loadVisBulkFixtureV(t *testing.T) *visFixtureV {
	t.Helper()
	ctx := context.Background()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	h := testkit.Load(t, testkit.Options{
		Channels: []string{testkit.ChannelSearchQualityBeta},
		Embedder: &testkit.EmbedderOptions{Kind: testkit.EmbedderFake, ConceptTable: ct},
	})
	model, ok, err := h.Store.GetActiveModelID(ctx)
	if err != nil || !ok {
		t.Fatalf("GetActiveModelID: %q, %v, %v", model, ok, err)
	}
	query, err := h.Embedder.EmbedOne(ctx, testkit.TokenBeacon)
	if err != nil {
		t.Fatalf("EmbedOne: %v", err)
	}
	corpus, err := h.Store.ListItems(ctx, store.ListFilter{})
	if err != nil || len(corpus) == 0 {
		t.Fatalf("ListItems: %d item(s), %v; want the corpus channel", len(corpus), err)
	}

	entries := make([]store.UpgradeEmbedding, 0, len(corpus)+visBulkVisibleV)
	embedded := make(map[int64]bool, len(corpus)+visBulkVisibleV+2)
	for _, it := range corpus {
		entries = append(entries, store.UpgradeEmbedding{Kind: store.EmbeddingKindItem, ID: it.ID, Source: it.Source, Scope: it.Scope, Text: it.Text, Vector: query})
		embedded[it.ID] = true
	}
	base := time.Date(2027, 2, 1, 0, 0, 0, 0, time.UTC)
	for i := range visBulkVisibleV + 2 {
		it, err := h.Store.InsertItem(ctx, coretype.Item{
			Source:     visBulkSourceV,
			ExternalID: fmt.Sprintf("vis-bulk-%d", i),
			Scope:      visBulkConvV.Scope,
			Timestamp:  base.Add(time.Duration(i) * time.Second),
			Author:     "visibility-table-author",
			Text:       fmt.Sprintf("visibility bulk item %d", i),
		})
		if err != nil {
			t.Fatalf("InsertItem %d: %v", i, err)
		}
		embedded[it.ID] = i < visBulkVisibleV
		if !embedded[it.ID] {
			continue // left without a vector
		}
		v := slices.Clone(query)
		v[0] += float32(i+1) / 1000
		entries = append(entries, store.UpgradeEmbedding{Kind: store.EmbeddingKindItem, ID: it.ID, Source: it.Source, Scope: it.Scope, Text: it.Text, Vector: v})
	}
	if err := h.Store.SetActiveModelID(ctx, model+"-visibility-staging"); err != nil {
		t.Fatalf("SetActiveModelID(staging): %v", err)
	}
	if skipped, err := h.Store.WriteUpgradeEmbeddings(ctx, model, entries); err != nil || skipped != 0 {
		t.Fatalf("WriteUpgradeEmbeddings = (skipped %d, %v); want (0, nil)", skipped, err)
	}
	if err := h.Store.SetActiveModelID(ctx, model); err != nil {
		t.Fatalf("SetActiveModelID: %v", err)
	}
	items, err := h.Store.ListItems(ctx, store.ListFilter{})
	if err != nil {
		t.Fatalf("ListItems: %v", err)
	}
	if len(items) != len(embedded) {
		t.Fatalf("premise: the store holds %d item(s), want the %d seeded", len(items), len(embedded))
	}
	return &visFixtureV{h: h, items: items, embedded: embedded}
}

// TestVisibility_RestrictedSemanticPagesPastVec0MaxK checks paging
// under restriction with a visible population past vec0's limit, so the
// restricted KNN really pages across statements (knnPastLimitRowsV's
// visible set is smaller than the limit, so its k is cut to the set
// size). It has its own fixture, which only this row pays for.
func TestVisibility_RestrictedSemanticPagesPastVec0MaxK(t *testing.T) {
	fx := loadVisBulkFixtureV(t)
	ctx := context.Background()
	emb := core.WithEmbedder(fx.h.Embedder)
	d := restrictedV("restricted to the bulk conversation", visBulkConvV)
	mode := coretype.RetrievalModeSemantic
	runVisRowsV(t, fx, []visRowV{{name: "semantic/max_total at the max int delivers every visible item", decision: d, run: func(t *testing.T) error {
		want := fx.want(mode, testkit.TokenBeacon, d)
		if len(want) != visBulkVisibleV {
			t.Fatalf("premise: %d visible embedded item(s), want %d", len(want), visBulkVisibleV)
		}
		invisible := fx.want(mode, testkit.TokenBeacon, openDecisionV)
		invisible = slices.DeleteFunc(invisible, func(id int64) bool { return slices.Contains(want, id) })
		open, err := core.QueryPage(ctx, fx.h.Store, reqV(t, mode, testkit.TokenBeacon, core.FilterSpec{}, len(invisible), math.MaxInt), testkit.OpenVisibility, emb)
		if err != nil {
			t.Fatalf("open QueryPage: %v", err)
		}
		assertIDsV(t, visReadV{envs: open.Results}.ids(t), invisible)
		if t.Failed() {
			t.Fatal("premise: under open the invisible items must rank first")
		}

		got, err := walkV(t, reqV(t, mode, testkit.TokenBeacon, core.FilterSpec{}, core.MaxK, math.MaxInt), func(r core.PageRequest) (*core.Page, error) {
			return core.QueryPage(ctx, fx.h.Store, r, d.vis, emb)
		})
		if err != nil {
			return err
		}
		assertIDsV(t, got.ids(t), want)
		if last := got.pages[len(got.pages)-1]; last.MoreBeyondBudget {
			t.Error("the chain ends with more_beyond_budget true, want false")
		}
		return nil
	}}})
}

// ---------------------------------------------------------------------------
// Chunk legs: fixture
// ---------------------------------------------------------------------------

const (
	// The chunk fixture's query tokens, carried only by the fixture's own
	// items. visTokSemV is carried by none, so a hybrid read of it reaches
	// no FTS row and only the semantic legs answer it.
	visTokFoldV = "visfoldbeacon"
	visTokLexAV = "vislexalpha"
	visTokLexBV = "vislexbravo"
	visTokSemV  = "vissemprobe"

	// visLexBoostV is how often chunkSourceConvV's lexical-leg chunk
	// repeats each token, so that under open it outranks the visible one.
	visLexBoostV = 3

	// visChunkPairKeyV=visChunkPairValueV is the annotation pair of the
	// pair-filter rows. It sits on the first item of every lexical-leg and
	// semantic-leg chunk, in every conversation.
	visChunkPairKeyV   = "visibility-chunk-tier"
	visChunkPairValueV = "gold"

	// visChunkSpanV separates two chunks of one conversation: past the
	// chunker's 30-minute split, so every kind is its own chunk.
	visChunkSpanV = 3 * time.Hour
)

// visChunkKindV is a fixture chunk's role: which leg reaches it.
type visChunkKindV string

const (
	// chunkFoldV: the first item carries visTokFoldV; every item has a
	// vector. A visTokFoldV read hits the first item, and chunkify
	// hydrates its two neighbours.
	chunkFoldV visChunkKindV = "fold"
	// chunkLexV: the first item carries visTokLexAV and the second
	// visTokLexBV; every item has a vector. No item carries both, so a
	// lexical read of both tokens (AND on items, OR on chunks) reaches it
	// only through the chunk lexical leg.
	chunkLexV visChunkKindV = "lex"
	// chunkSemV: no token, and no item vector, only the chunk's own, so
	// only the chunk semantic leg reaches it.
	chunkSemV visChunkKindV = "sem"
	// chunkUnembV: in the visible conversation only; no token and no
	// vector at all, the chunk's included. A visible chunk KNN candidate
	// that must never blank the visible results.
	chunkUnembV visChunkKindV = "unemb"
)

// visChunkKindsV is the time order of the kinds within a conversation.
var visChunkKindsV = []visChunkKindV{chunkFoldV, chunkLexV, chunkSemV, chunkUnembV}

// visChunkBaseV is when the first fixture chunk of every conversation
// starts; the fixture's chunks sit at the same times in every
// conversation, so a time window selects one kind in all of them.
var visChunkBaseV = time.Date(2027, 3, 1, 0, 0, 0, 0, time.UTC)

var (
	// chunkSourceConvV is invisible under visibleDecisionV by its source
	// alone.
	chunkSourceConvV = core.ConversationKey{Source: otherSourceV, Scope: visibleConvV.Scope}
	// chunkScopeConvV is invisible under visibleDecisionV by its scope
	// alone. It also holds the corpus's standup chunk.
	chunkScopeConvV = core.ConversationKey{Source: visibleConvV.Source, Scope: testkit.ChannelRecallStandup}
	// visChunkConvsV are the chunk fixture's conversations, each with the
	// tag its items' IDs and text carry.
	visChunkConvsV = []struct {
		tag string
		key core.ConversationKey
	}{{"vis", visibleConvV}, {"src", chunkSourceConvV}, {"scp", chunkScopeConvV}}
)

// visChunkRoleV names one fixture chunk.
type visChunkRoleV struct {
	conv core.ConversationKey
	kind visChunkKindV
}

// visChunkFixtureV is the chunk rows' fixture: a visFixtureV whose chunks
// are also indexed by role.
type visChunkFixtureV struct {
	*visFixtureV
	chunkOf map[visChunkRoleV]coretype.Chunk
}

// visTopicSummaryV is the fake summariser: a summary distinct per chunk
// (it hashes the prompt, which carries the chunk text), so a leaked
// summary names its chunk.
func visTopicSummaryV(prompt string) string {
	h := fnv.New64a()
	_, _ = h.Write([]byte(prompt))
	return fmt.Sprintf("visibility topic %016x", h.Sum64())
}

// visChunkTokensV is the token suffix of item i of a kind's chunk in conv.
func visChunkTokensV(conv core.ConversationKey, kind visChunkKindV, i int) string {
	n := 1
	if conv == chunkSourceConvV {
		n = visLexBoostV
	}
	switch {
	case kind == chunkFoldV && i == 0:
		return " carries " + visTokFoldV
	case kind == chunkLexV && i == 0:
		return " carries" + strings.Repeat(" "+visTokLexAV, n)
	case kind == chunkLexV && i == 1:
		return " carries" + strings.Repeat(" "+visTokLexBV, n)
	}
	return ""
}

// loadVisChunkFixtureV is the chunk rows' fixture: the corpus channels
// ChannelSearchQualityAlpha (the visible conversation) and
// ChannelRecallStandup (chunkScopeConvV, with the corpus's standup chunk),
// embedded and drained; then in each of visChunkConvsV a fold, a lexical
// and a semantic chunk of three same-author items one minute apart (and
// in the visible conversation an unembedded chunk too), the fold and
// lexical items embedded and the rest left pending; then the chunk and
// summary queues drained, so every chunk carries its own topic summary.
func loadVisChunkFixtureV(t *testing.T) *visChunkFixtureV {
	t.Helper()
	ctx := context.Background()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	h := testkit.Load(t, testkit.Options{
		Channels: []string{testkit.ChannelSearchQualityAlpha, testkit.ChannelRecallStandup},
		Embedder: &testkit.EmbedderOptions{Kind: testkit.EmbedderFake, ConceptTable: ct},
		Drain:    &testkit.DrainOptions{Mode: testkit.DrainFull},
		Chunker:  &testkit.ChunkerOptions{Kind: testkit.LLMFake, FakeOptions: []llmfake.Option{llmfake.WithSummaryFunc(visTopicSummaryV)}},
	})
	roleOf := map[string]visChunkRoleV{} // external ID -> its chunk's role
	emit := func(kinds ...visChunkKindV) {
		t.Helper()
		for _, c := range visChunkConvsV {
			for _, kind := range kinds {
				if kind == chunkUnembV && c.key != visibleConvV {
					continue
				}
				start := visChunkBaseV.Add(time.Duration(slices.Index(visChunkKindsV, kind)) * visChunkSpanV)
				for i := range 3 {
					id := fmt.Sprintf("vis-chunk-%s-%s-%d", c.tag, kind, i)
					roleOf[id] = visChunkRoleV{c.key, kind}
					if err := h.Sink.Emit(ctx, ingest.Event{Kind: ingest.KindNewItem, NewItem: &ingest.NewItem{
						Source:     c.key.Source,
						ExternalID: id,
						Scope:      c.key.Scope,
						Timestamp:  start.Add(time.Duration(i) * time.Minute),
						Author:     "visibility-chunk-author",
						SourceRef:  "visibility-chunk-ref-" + id,
						Text:       fmt.Sprintf("visibility chunk %s %s item %d%s", c.tag, kind, i, visChunkTokensV(c.key, kind, i)),
					}}); err != nil {
						t.Fatalf("emit %s: %v", id, err)
					}
				}
			}
		}
	}
	emit(chunkFoldV, chunkLexV)
	if _, err := h.Worker.Drain(ctx); err != nil {
		t.Fatalf("drain the fold and lexical items: %v", err)
	}
	emit(chunkSemV, chunkUnembV)
	testkit.DrainChunkQueue(t, h)
	testkit.DrainSummaryQueue(t, h)

	for id, role := range roleOf {
		if !strings.HasSuffix(id, "-0") {
			continue
		}
		it, err := h.Store.LookupItemByExternalID(ctx, role.conv.Source, id)
		if err != nil {
			t.Fatalf("LookupItemByExternalID(%s): %v", id, err)
		}
		switch role.kind {
		case chunkLexV, chunkSemV:
			if _, err := h.Store.AttachAnnotations(ctx, it.ID, nil, []store.AnnotationEntry{{Key: visChunkPairKeyV, Value: visChunkPairValueV}}); err != nil {
				t.Fatalf("AttachAnnotations(%s): %v", id, err)
			}
		case chunkUnembV:
			byItem, err := h.Store.ChunksForItems(ctx, []int64{it.ID})
			if err != nil || byItem[it.ID] == nil {
				t.Fatalf("ChunksForItems(%s): %v, %v", id, byItem, err)
			}
			if err := h.Store.DeleteEmbedding(ctx, store.EmbeddingKindChunk, byItem[it.ID].ID); err != nil {
				t.Fatalf("DeleteEmbedding(chunk of %s): %v", id, err)
			}
		}
	}

	fx := &visChunkFixtureV{visFixtureV: newVisFixtureV(t, h), chunkOf: map[visChunkRoleV]coretype.Chunk{}}

	// Premises the rows rely on.
	extOf := make(map[int64]string, len(fx.items))
	for _, it := range fx.items {
		extOf[it.ID] = it.ExternalID
		if it.Scope == testkit.NonexistentConversation {
			t.Fatalf("premise: item %d is in testkit.NonexistentConversation", it.ID)
		}
		if role, ok := roleOf[it.ExternalID]; ok {
			if want := role.kind == chunkFoldV || role.kind == chunkLexV; fx.embedded[it.ID] != want {
				t.Fatalf("premise: item %s has a vector: %v, want %v", it.ExternalID, fx.embedded[it.ID], want)
			}
		}
	}
	summaries := map[string]bool{}
	for _, ch := range fx.chunks {
		if ch.TopicSummary == "" || summaries[ch.TopicSummary] {
			t.Fatalf("premise: chunk %d has topic summary %q, want one of its own", ch.ID, ch.TopicSummary)
		}
		summaries[ch.TopicSummary] = true
		role, ok := roleOf[extOf[ch.ConstituentItemIDs[0]]]
		if !ok {
			continue // a corpus chunk
		}
		if len(ch.ConstituentItemIDs) != 3 {
			t.Fatalf("premise: the %v chunk has %d items, want 3", role, len(ch.ConstituentItemIDs))
		}
		for _, id := range ch.ConstituentItemIDs {
			if roleOf[extOf[id]] != role {
				t.Fatalf("premise: the %v chunk holds item %s of another chunk", role, extOf[id])
			}
		}
		has, err := fx.h.Store.HasEmbedding(ctx, store.EmbeddingKindChunk, ch.ID)
		if err != nil || has != (role.kind != chunkUnembV) {
			t.Fatalf("premise: the %v chunk has a vector: %v (%v)", role, has, err)
		}
		fx.chunkOf[role] = ch
	}
	for _, c := range visChunkConvsV {
		for _, kind := range visChunkKindsV {
			_, ok := fx.chunkOf[visChunkRoleV{c.key, kind}]
			if want := kind != chunkUnembV || c.key == visibleConvV; ok != want {
				t.Fatalf("premise: %s has a %s chunk: %v, want %v", c.tag, kind, ok, want)
			}
		}
	}
	if len(fx.chunks) == len(fx.chunkOf) {
		t.Fatal("premise: the corpus standup chunk is missing")
	}
	return fx
}

// ---------------------------------------------------------------------------
// Chunk legs: helpers
// ---------------------------------------------------------------------------

// envKeyV identifies an envelope by its sorted constituent item IDs: the
// item of a singleton, the chunk's items of a chunk envelope.
func envKeyV(e coretype.Envelope) string {
	ids := make([]int64, 0, len(e.Constituents))
	for _, c := range e.Constituents {
		ids = append(ids, c.ItemID)
	}
	slices.Sort(ids)
	return fmt.Sprint(ids)
}

// chunkKeyV is the envKeyV of ch's envelope.
func chunkKeyV(ch coretype.Chunk) string {
	return fmt.Sprint(slices.Sorted(slices.Values(ch.ConstituentItemIDs)))
}

// envConvV is an envelope's conversation.
func envConvV(e coretype.Envelope) core.ConversationKey {
	return core.ConversationKey{Source: e.Source, Scope: e.Scope}
}

// admittedKeysV is the key of every envelope of r whose conversation d
// admits: what a read under d must deliver when r is the open read.
// Sorted.
func admittedKeysV(r visReadV, d visDecisionV) []string {
	var out []string
	for _, e := range r.envs {
		if d.admits(envConvV(e)) {
			out = append(out, envKeyV(e))
		}
	}
	slices.Sort(out)
	return out
}

// assertKeysV checks got holds exactly want, each once, in any order.
func assertKeysV(t *testing.T, got, want []string) {
	t.Helper()
	got = slices.Sorted(slices.Values(got))
	want = slices.Sorted(slices.Values(want))
	if !slices.Equal(got, want) {
		t.Errorf("delivered %d envelope(s) %v, want exactly %d %v", len(got), got, len(want), want)
	}
}

// withConvV is spec narrowed, by filter, to what the restricted decision d
// admits (see oracleSpecV).
func withConvV(t *testing.T, spec core.FilterSpec, d visDecisionV) core.FilterSpec {
	t.Helper()
	o := d.oracleSpecV(t)
	spec.Source, spec.Scope = o.Source, o.Scope
	return spec
}

// invisibleNeedlesV is what no delivered JSON may contain under d, JSON-
// encoded as it would appear there: the text and source_ref of every item
// in a conversation d does not admit, the text and topic summary of every
// chunk in one, and every scope or source only such conversations carry.
func (fx *visFixtureV) invisibleNeedlesV(d visDecisionV) []string {
	visScopes, visSources := map[string]bool{}, map[string]bool{}
	for _, it := range fx.items {
		if d.admits(keyOfV(it)) {
			visScopes[it.Scope] = true
			visSources[string(it.Source)] = true
		}
	}
	set := map[string]bool{}
	for _, it := range fx.items {
		if d.admits(keyOfV(it)) {
			continue
		}
		set[it.Text], set[it.SourceRef] = true, true
		if !visScopes[it.Scope] {
			set[it.Scope] = true
		}
		if !visSources[string(it.Source)] {
			set[string(it.Source)] = true
		}
	}
	for _, ch := range fx.chunks {
		if !d.admits(core.ConversationKey{Source: string(ch.Source), Scope: ch.Scope}) {
			set[ch.ChunkText], set[ch.TopicSummary] = true, true
		}
	}
	var out []string
	for _, s := range sortedNonEmptyV(set) {
		b, _ := json.Marshal(s) // a string always encodes
		out = append(out, string(b[1:len(b)-1]))
	}
	return out
}

// assertNoInvisibleV checks nothing r delivered comes from a conversation
// d does not admit: no envelope of one, no constituent or matched
// constituent that is an item of one, and in r's JSON no needle of
// invisibleNeedlesV.
func (fx *visFixtureV) assertNoInvisibleV(t *testing.T, d visDecisionV, r visReadV) {
	t.Helper()
	conv := make(map[int64]core.ConversationKey, len(fx.items))
	for _, it := range fx.items {
		conv[it.ID] = keyOfV(it)
	}
	for i, e := range r.envs {
		if !d.admits(envConvV(e)) {
			t.Errorf("envelope %d (%s) is in a conversation %q does not admit", i, envKeyV(e), d.name)
		}
		for _, c := range slices.Concat(e.Constituents, e.MatchedConstituents) {
			if k, ok := conv[c.ItemID]; !ok || !d.admits(k) {
				t.Errorf("envelope %d (%s) carries item %d, which %q does not admit", i, envKeyV(e), c.ItemID, d.name)
			}
		}
	}
	js := r.jsonV(t, true)
	for _, n := range fx.invisibleNeedlesV(d) {
		if strings.Contains(js, n) {
			t.Errorf("delivered JSON contains %q, from a conversation %q does not admit", n, d.name)
		}
	}
}

// assertReachesV is the premise of a chunk row: the open read r delivers
// something invisible under visibleDecisionV, and either every
// conversation's chunk of kind (a chunk leg) or only singletons (browse,
// kind "").
func (fx *visChunkFixtureV) assertReachesV(t *testing.T, r visReadV, kind visChunkKindV) {
	t.Helper()
	if len(admittedKeysV(r, visibleDecisionV)) == len(r.envs) {
		t.Fatalf("premise: the open read delivers nothing invisible (%d envelope(s))", len(r.envs))
	}
	keys := r.keys()
	if kind == "" {
		for _, e := range r.envs {
			if len(e.Constituents) != 1 {
				t.Fatalf("premise: browse delivered a %d-item envelope, want singletons only", len(e.Constituents))
			}
		}
		return
	}
	for _, c := range visChunkConvsV {
		if !slices.Contains(keys, chunkKeyV(fx.chunkOf[visChunkRoleV{c.key, kind}])) {
			t.Fatalf("premise: the open read does not deliver the %s %s chunk", c.tag, kind)
		}
	}
}

// visChunkLegV is one chunk-leg read: mode and text, an optional filter,
// and the chunk kind it must reach under open in every conversation.
type visChunkLegV struct {
	name  string
	mode  coretype.RetrievalMode
	text  string
	spec  core.FilterSpec
	reach visChunkKindV // "" for browse
}

// visPairSpecV selects the items carrying the fixture's annotation pair.
var visPairSpecV = core.FilterSpec{Pairs: []core.KV{{Key: visChunkPairKeyV, Value: visChunkPairValueV, ValueSet: true}}}

// visLexTextV is the chunk lexical leg's query: both lexical tokens.
const visLexTextV = visTokLexAV + " " + visTokLexBV

// visChunkLegsV is the leg axis of the chunk table. In lexical mode the
// lexical chunk is reached only through the chunk lexical leg; in hybrid
// its first items also fold in through chunkify (hybrid's item lexical
// leg is OR). The semantic chunk is reached only through the chunk
// semantic leg in both modes. The pair-filter legs route the pair
// through the ConstituentFilter ID set.
func visChunkLegsV() []visChunkLegV {
	return []visChunkLegV{
		{name: "browse over the chunked store", mode: coretype.RetrievalModeBrowse},
		{name: "chunkify of item hits", mode: coretype.RetrievalModeLexical, text: visTokFoldV, reach: chunkFoldV},
		{name: "chunkify of item hits", mode: coretype.RetrievalModeSemantic, text: visTokFoldV, reach: chunkFoldV},
		{name: "chunkify of item hits", mode: coretype.RetrievalModeHybrid, text: visTokFoldV, reach: chunkFoldV},
		{name: "chunk lexical leg", mode: coretype.RetrievalModeLexical, text: visLexTextV, reach: chunkLexV},
		{name: "chunk lexical leg", mode: coretype.RetrievalModeHybrid, text: visLexTextV, reach: chunkLexV},
		{name: "chunk semantic leg", mode: coretype.RetrievalModeSemantic, text: visTokSemV, reach: chunkSemV},
		{name: "chunk semantic leg", mode: coretype.RetrievalModeHybrid, text: visTokSemV, reach: chunkSemV},
		{name: "chunk lexical leg with an annotation pair", mode: coretype.RetrievalModeLexical, text: visLexTextV, spec: visPairSpecV, reach: chunkLexV},
		{name: "chunk lexical leg with an annotation pair", mode: coretype.RetrievalModeHybrid, text: visLexTextV, spec: visPairSpecV, reach: chunkLexV},
		{name: "chunk semantic leg with an annotation pair", mode: coretype.RetrievalModeSemantic, text: visTokSemV, spec: visPairSpecV, reach: chunkSemV},
		{name: "chunk semantic leg with an annotation pair", mode: coretype.RetrievalModeHybrid, text: visTokSemV, spec: visPairSpecV, reach: chunkSemV},
	}
}

// visChunkModeLegsV is one chunk-reaching leg per ranked mode, for the
// rows that need one read per mode rather than every leg. Each reaches at
// least two visible envelopes, so its chains span pages. The lexical read
// of all three lexical tokens is answered by the chunk lexical leg alone
// (no item carries all three) and reaches the fold and lexical chunks.
func visChunkModeLegsV() []visChunkLegV {
	return []visChunkLegV{
		{name: "chunk lexical leg", mode: coretype.RetrievalModeLexical, text: visTokFoldV + " " + visLexTextV, reach: chunkLexV},
		{name: "chunk semantic leg", mode: coretype.RetrievalModeSemantic, text: visTokSemV, reach: chunkSemV},
		{name: "chunkify of item hits", mode: coretype.RetrievalModeHybrid, text: visTokFoldV, reach: chunkFoldV},
	}
}

// visibleKeysV is, from the open read filtered to what d admits (Query at
// MaxK), the key of every envelope leg reaches under d. Its premise is
// that a chunk envelope is among them.
func (fx *visChunkFixtureV) visibleKeysV(t *testing.T, leg visChunkLegV, d visDecisionV) []string {
	t.Helper()
	f, err := core.NewFilter(withConvV(t, leg.spec, d))
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	envs, err := core.Query(context.Background(), fx.h.Store, core.QueryRequest{Filter: f, K: core.MaxK, Text: leg.text, Mode: leg.mode}, testkit.OpenVisibility, core.WithEmbedder(fx.h.Embedder))
	if err != nil {
		t.Fatalf("oracle Query: %v", err)
	}
	r := visReadV{envs: envs}
	if !slices.ContainsFunc(envs, testkit.IsChunkEnvelope) {
		t.Fatalf("premise: %s reaches no chunk envelope under %q", leg.name, d.name)
	}
	return slices.Sorted(slices.Values(r.keys()))
}

// ---------------------------------------------------------------------------
// Chunk legs: the table
// ---------------------------------------------------------------------------

// chunkLegGroupsV are TestVisibility_ChunkLegTable's row groups.
var chunkLegGroupsV = []visGroupV[*visChunkFixtureV]{
	{"chunk legs", chunkLegRowsV},
	{"invisible chunk outranks the visible one", chunkOutrankRowsV},
	{"capped chunk FTS fetch under restriction", chunkCappedFetchRowsV},
	{"visible-only counts", chunkCountRowsV},
	{"invisible filter matches nonexistent", chunkInvisibleFilterRowsV},
	{"max_total at max int under restriction", chunkMaxIntRowsV},
	{"cursors", chunkCursorRowsV},
}

func TestVisibility_ChunkLegTable(t *testing.T) {
	fx := loadVisChunkFixtureV(t)
	runVisGroupsV(t, fx, fx.visFixtureV, chunkLegGroupsV)
}

// chunkLegRowsV: entry point x leg x decision. Absent fails closed and
// delivers nothing. Otherwise the read delivers exactly the open read's
// envelopes in conversations the decision admits, nothing of any other
// (assertNoInvisibleV), and under a restricted decision JSON equal to the
// open read filtered to what it admits; the nonexistent and empty
// decisions deliver nothing, also with a pair filter, whose ID set is
// then empty.
func chunkLegRowsV(fx *visChunkFixtureV) []visRowV {
	emb := core.WithEmbedder(fx.h.Embedder)
	var rows []visRowV
	for _, e := range entriesV(fx.visFixtureV) {
		for _, leg := range visChunkLegsV() {
			for _, d := range decisionsV() {
				rows = append(rows, visRowV{name: e.name + "/" + leg.name + "/" + string(leg.mode) + "/" + d.name, decision: d, run: func(t *testing.T) error {
					req := reqV(t, leg.mode, leg.text, leg.spec, visPageKV, visMaxTotalV)
					got, err := e.read(t, req, d.vis, emb)
					if d.absent() {
						assertMissingV(t, err)
						if got.delivered() {
							t.Error("a refused read delivered data")
						}
						return err
					}
					if err != nil {
						t.Fatalf("read: %v", err)
					}
					fx.assertNoInvisibleV(t, d, got)
					open, err := e.read(t, req, testkit.OpenVisibility, emb)
					if err != nil {
						t.Fatalf("open read: %v", err)
					}
					fx.assertReachesV(t, open, leg.reach)
					assertKeysV(t, got.keys(), admittedKeysV(open, d))
					if d.vis.IsRestricted() {
						oracle, err := e.read(t, reqV(t, leg.mode, leg.text, withConvV(t, leg.spec, d), visPageKV, visMaxTotalV), testkit.OpenVisibility, emb)
						if err != nil {
							t.Fatalf("oracle read: %v", err)
						}
						if g, w := got.jsonV(t, true), oracle.jsonV(t, true); g != w {
							t.Errorf("restricted read differs from the open read filtered to what the decision admits\n got: %s\nwant: %s", g, w)
						}
					}
					return nil
				}})
			}
		}
	}
	return rows
}

// chunkOutrankRowsV: at k=1 an invisible chunk outranks the visible one
// under open, so the restriction must apply before the chunk legs' FTS
// LIMIT and KNN top-k for the restricted read to deliver the visible
// chunk. The lexical rows deliver the same as the open read filtered to
// the visible conversation. They do not tell the capped chunk FTS fetch
// from an uncapped one, since the visible chunk is admitted either way;
// chunkCappedFetchRowsV does. The semantic and
// hybrid rows query the source-invisible semantic chunk's own text
// within a window holding only semantic chunks, whose items have no
// vector.
func chunkOutrankRowsV(fx *visChunkFixtureV) []visRowV {
	ctx := context.Background()
	emb := core.WithEmbedder(fx.h.Embedder)
	d := visibleDecisionV
	semStart := visChunkBaseV.Add(time.Duration(slices.Index(visChunkKindsV, chunkSemV)) * visChunkSpanV)
	window := core.FilterSpec{After: semStart, Before: semStart.Add(10 * time.Minute)}
	semText := fx.chunkOf[visChunkRoleV{chunkSourceConvV, chunkSemV}].ChunkText
	cases := []struct {
		leg  visChunkLegV
		kind visChunkKindV
	}{
		{visChunkLegV{name: "chunk lexical leg", mode: coretype.RetrievalModeLexical, text: visLexTextV}, chunkLexV},
		{visChunkLegV{name: "chunk semantic leg", mode: coretype.RetrievalModeSemantic, text: semText, spec: window}, chunkSemV},
		{visChunkLegV{name: "chunk semantic leg", mode: coretype.RetrievalModeHybrid, text: semText, spec: window}, chunkSemV},
	}
	filter := func(t *testing.T, spec core.FilterSpec) core.Filter {
		t.Helper()
		f, err := core.NewFilter(spec)
		if err != nil {
			t.Fatalf("NewFilter: %v", err)
		}
		return f
	}
	var rows []visRowV
	for _, c := range cases {
		visible := chunkKeyV(fx.chunkOf[visChunkRoleV{visibleConvV, c.kind}])
		rows = append(rows,
			visRowV{name: "Query k=1/" + c.leg.name + "/" + string(c.leg.mode), decision: d, run: func(t *testing.T) error {
				q := func(spec core.FilterSpec, vis core.Visibility) visReadV {
					t.Helper()
					envs, err := core.Query(ctx, fx.h.Store, core.QueryRequest{Filter: filter(t, spec), K: 1, Text: c.leg.text, Mode: c.leg.mode}, vis, emb)
					if err != nil {
						t.Fatalf("Query: %v", err)
					}
					return visReadV{envs: envs}
				}
				if open := q(c.leg.spec, testkit.OpenVisibility); len(open.envs) != 1 || d.admits(envConvV(open.envs[0])) || !testkit.IsChunkEnvelope(open.envs[0]) {
					t.Fatalf("premise: under open the top envelope is not an invisible chunk: %v", open.keys())
				}
				got := q(c.leg.spec, d.vis)
				fx.assertNoInvisibleV(t, d, got)
				assertKeysV(t, got.keys(), []string{visible})
				if g, w := got.jsonV(t, true), q(withConvV(t, c.leg.spec, d), testkit.OpenVisibility).jsonV(t, true); g != w {
					t.Errorf("restricted read differs from the open read filtered to the visible conversation\n got: %s\nwant: %s", g, w)
				}
				return nil
			}},
			visRowV{name: "QueryPage k=1 max_total=1/" + c.leg.name + "/" + string(c.leg.mode), decision: d, run: func(t *testing.T) error {
				page := func(vis core.Visibility) *core.Page {
					t.Helper()
					p, err := core.QueryPage(ctx, fx.h.Store, reqV(t, c.leg.mode, c.leg.text, c.leg.spec, 1, 1), vis, emb)
					if err != nil {
						t.Fatalf("QueryPage: %v", err)
					}
					return p
				}
				if open := page(testkit.OpenVisibility); len(open.Results) != 1 || d.admits(envConvV(open.Results[0])) {
					t.Fatalf("premise: under open the top envelope is not invisible: %v", visReadV{envs: open.Results}.keys())
				}
				p := page(d.vis)
				got := visReadV{envs: p.Results, pages: []*core.Page{p}}
				fx.assertNoInvisibleV(t, d, got)
				assertKeysV(t, got.keys(), []string{visible})
				return nil
			}},
		)
	}
	return rows
}

// chunkCappedFetchRowsV: a restricted query with no --author or pair
// keeps the chunk FTS leg's fetch capped at k (chunkAdmissionFiltered),
// though the restriction always gives the leg a ConstituentFilter. The
// read is lexical at k=1 for both lexical tokens plus "sem", which no item
// carries all of, so only the chunk lexical leg answers. Its window starts
// after the visible lexical chunk's two token-matching items and before
// its third, and ends after the visible semantic chunk, whose items all
// carry "sem". The lexical chunk overlaps the window, so it takes the one
// capped slot, and admission then suppresses it (the file header's "Depth
// caveat" in query_chunk.go): the read delivers nothing, as the open read
// filtered to the visible conversation does. An uncapped fetch would walk
// on to the semantic chunk and deliver it. The premise is that at k=2 the
// semantic chunk is delivered alone, so it is admissible and the lexical
// chunk is the hit that took the slot.
func chunkCappedFetchRowsV(fx *visChunkFixtureV) []visRowV {
	ctx := context.Background()
	d := visibleDecisionV
	start := func(kind visChunkKindV) time.Time {
		return visChunkBaseV.Add(time.Duration(slices.Index(visChunkKindsV, kind)) * visChunkSpanV)
	}
	window := core.FilterSpec{After: start(chunkLexV).Add(90 * time.Second), Before: start(chunkSemV).Add(10 * time.Minute)}
	text := visLexTextV + " sem"
	q := func(t *testing.T, k int, spec core.FilterSpec, vis core.Visibility) visReadV {
		t.Helper()
		f, err := core.NewFilter(spec)
		if err != nil {
			t.Fatalf("NewFilter: %v", err)
		}
		envs, err := core.Query(ctx, fx.h.Store, core.QueryRequest{Filter: f, K: k, Text: text, Mode: coretype.RetrievalModeLexical}, vis)
		if err != nil {
			t.Fatalf("Query: %v", err)
		}
		return visReadV{envs: envs}
	}
	return []visRowV{{name: "Query k=1/chunk lexical leg/window past the top chunk's token-matching items", decision: d, run: func(t *testing.T) error {
		sem := chunkKeyV(fx.chunkOf[visChunkRoleV{visibleConvV, chunkSemV}])
		if got := q(t, 2, window, d.vis).keys(); !slices.Equal(got, []string{sem}) {
			t.Fatalf("premise: at k=2 the restricted read delivers %v, want only the visible semantic chunk %s", got, sem)
		}
		got := q(t, 1, window, d.vis)
		fx.assertNoInvisibleV(t, d, got)
		if len(got.envs) != 0 {
			t.Errorf("delivered %v; want nothing: the capped fetch's one slot goes to the lexical chunk, which admission suppresses", got.keys())
		}
		if g, w := got.jsonV(t, true), q(t, 1, withConvV(t, window, d), testkit.OpenVisibility).jsonV(t, true); g != w {
			t.Errorf("restricted read differs from the open read filtered to the visible conversation\n got: %s\nwant: %s", g, w)
		}
		return nil
	}}}
}

// chunkCountRowsV: with chunk envelopes among the results, k, max_total,
// has_more and more_beyond_budget count visible envelopes only. Each
// row's premise is that the same request under open does see more.
// total_matching is browse's alone, and browse delivers no chunk
// envelope, so the item-leg count rows pin it.
func chunkCountRowsV(fx *visChunkFixtureV) []visRowV {
	ctx := context.Background()
	emb := core.WithEmbedder(fx.h.Embedder)
	d := visibleDecisionV
	page := func(t *testing.T, req core.PageRequest, vis core.Visibility) *core.Page {
		t.Helper()
		p, err := core.QueryPage(ctx, fx.h.Store, req, vis, emb)
		if err != nil {
			t.Fatalf("QueryPage: %v", err)
		}
		return p
	}
	// countRow reads one page at k and max_total, which at(n) gives as
	// functions of n, the visible envelope count, with the delivery it
	// expects: want distinct visible envelopes (all n when want is n),
	// more_beyond_budget mbb, has_more false and no cursor. Its premise is
	// that the same request under open sees more: has_more where k bounds
	// the page, more_beyond_budget where max_total does.
	countRow := func(leg visChunkLegV, name string, at func(n int) (k, maxTotal, want int, mbb bool)) visRowV {
		return visRowV{name: leg.name + "/" + string(leg.mode) + "/" + name, decision: d, run: func(t *testing.T) error {
			visible := fx.visibleKeysV(t, leg, d)
			k, maxTotal, want, wantMBB := at(len(visible))
			req := reqV(t, leg.mode, leg.text, leg.spec, k, maxTotal)
			if open := page(t, req, testkit.OpenVisibility); (maxTotal < k && !open.MoreBeyondBudget) || (maxTotal >= k && !open.HasMore) {
				t.Fatalf("premise: under open the same request (k=%d, max_total=%d) has has_more=%v, more_beyond_budget=%v; want it to see more",
					k, maxTotal, open.HasMore, open.MoreBeyondBudget)
			}
			p := page(t, req, d.vis)
			got := visReadV{envs: p.Results, pages: []*core.Page{p}}
			fx.assertNoInvisibleV(t, d, got)
			keys := got.keys()
			for _, key := range keys {
				if !slices.Contains(visible, key) {
					t.Errorf("delivered %s, not a visible envelope %v", key, visible)
				}
			}
			distinct := len(slices.Compact(slices.Sorted(slices.Values(keys))))
			if len(keys) != want || distinct != want || p.HasMore || p.MoreBeyondBudget != wantMBB || p.NextCursor != nil {
				t.Errorf("k=%d, max_total=%d: delivered %v, has_more=%v, more_beyond_budget=%v, cursor=%v; want %d distinct visible envelope(s) of %d, has_more false, more_beyond_budget %v and no cursor",
					k, maxTotal, keys, p.HasMore, p.MoreBeyondBudget, p.NextCursor != nil, want, len(visible), wantMBB)
			}
			return nil
		}}
	}
	var rows []visRowV
	for _, leg := range visChunkModeLegsV() {
		prefix := leg.name + "/" + string(leg.mode) + "/"
		rows = append(rows,
			countRow(leg, "k equals the visible count", func(n int) (int, int, int, bool) { return n, visMaxTotalV, n, false }),
			// The ranked legs fold item hits into chunk envelopes, and
			// the budget rows hold where the fold makes fewer envelopes
			// than items ranked.
			countRow(leg, "max_total equals the visible count", func(n int) (int, int, int, bool) { return core.MaxK, n, n, false }),
			countRow(leg, "max_total one short of the visible count", func(n int) (int, int, int, bool) { return core.MaxK, n - 1, n - 1, true }),
			visRowV{name: prefix + "k one short of the visible count", decision: d, run: func(t *testing.T) error {
				want := fx.visibleKeysV(t, leg, d)
				n := len(want)
				got, err := walkV(t, reqV(t, leg.mode, leg.text, leg.spec, n-1, visMaxTotalV), func(r core.PageRequest) (*core.Page, error) {
					return core.QueryPage(ctx, fx.h.Store, r, d.vis, emb)
				})
				if err != nil {
					t.Fatalf("walk: %v", err)
				}
				fx.assertNoInvisibleV(t, d, got)
				if len(got.pages) != 2 || len(got.pages[0].Results) != n-1 || len(got.pages[1].Results) != 1 || got.pages[1].MoreBeyondBudget {
					t.Errorf("chain of %d page(s); want a page of %d then a last page of 1 with more_beyond_budget false", len(got.pages), n-1)
				}
				assertKeysV(t, got.keys(), want)
				return nil
			}},
		)
	}
	return rows
}

// chunkInvisibleFilterRowsV: under restriction, a filter naming a
// conversation whose chunks are invisible answers with JSON byte-
// identical (request_id normalised) to a filter naming the nonexistent
// conversation. Each filter's premise is that under open it selects a
// chunk envelope.
func chunkInvisibleFilterRowsV(fx *visChunkFixtureV) []visRowV {
	emb := core.WithEmbedder(fx.h.Embedder)
	d := visibleDecisionV
	filters := []struct {
		name string
		spec core.FilterSpec
	}{
		{"filter names an invisible conversation by scope", core.FilterSpec{Scope: chunkScopeConvV.Scope}},
		{"filter names an invisible conversation by source", core.FilterSpec{Source: chunkSourceConvV.Source}},
		{"filter names an invisible conversation by source and scope", core.FilterSpec{Source: chunkSourceConvV.Source, Scope: chunkSourceConvV.Scope}},
	}
	var rows []visRowV
	for _, e := range entriesV(fx.visFixtureV) {
		for _, leg := range visChunkModeLegsV() {
			for _, f := range filters {
				rows = append(rows, visRowV{name: e.name + "/" + leg.name + "/" + string(leg.mode) + "/" + f.name, decision: d, run: func(t *testing.T) error {
					req := reqV(t, leg.mode, leg.text, f.spec, visPageKV, visMaxTotalV)
					open, err := e.read(t, req, testkit.OpenVisibility, emb)
					if err != nil || !slices.ContainsFunc(open.envs, testkit.IsChunkEnvelope) {
						t.Fatalf("premise: under open the filter selects no chunk envelope (err %v)", err)
					}
					got, err := e.read(t, req, d.vis, emb)
					if err != nil {
						return err
					}
					want, err := e.read(t, reqV(t, leg.mode, leg.text, core.FilterSpec{Scope: testkit.NonexistentConversation}, visPageKV, visMaxTotalV), d.vis, emb)
					if err != nil {
						t.Fatalf("nonexistent-conversation read: %v", err)
					}
					if len(want.envs) != 0 {
						t.Fatalf("premise: the nonexistent-conversation read delivered %d envelope(s)", len(want.envs))
					}
					if g, w := got.jsonV(t, false), want.jsonV(t, false); g != w {
						t.Errorf("invisible-filter read is not byte-identical to the nonexistent-conversation read\n got: %s\nwant: %s", g, w)
					}
					return nil
				}})
			}
		}
	}
	return rows
}

// chunkMaxIntRowsV checks the integer limit under restriction with chunk envelopes:
// max_total at the max int delivers every visible envelope once and ends
// with more_beyond_budget false. The chunk paging test below does the
// same over a visible population past vec0's limit.
func chunkMaxIntRowsV(fx *visChunkFixtureV) []visRowV {
	emb := core.WithEmbedder(fx.h.Embedder)
	d := visibleDecisionV
	var rows []visRowV
	for _, leg := range visChunkModeLegsV() {
		for _, k := range []int{1, core.MaxK} {
			rows = append(rows, visRowV{name: fmt.Sprintf("%s/%s/k=%d", leg.name, leg.mode, k), decision: d, run: func(t *testing.T) error {
				want := fx.visibleKeysV(t, leg, d)
				pages := testkit.WalkAllPages(context.Background(), t, fx.h, reqV(t, leg.mode, leg.text, leg.spec, k, math.MaxInt), d.vis, visMaxPagesV, emb)
				got := visReadV{pages: pages}
				for _, p := range pages {
					got.envs = append(got.envs, p.Results...)
				}
				fx.assertNoInvisibleV(t, d, got)
				assertKeysV(t, got.keys(), want)
				if pages[len(pages)-1].MoreBeyondBudget {
					t.Error("the chain ends with more_beyond_budget true, want false")
				}
				return nil
			}})
		}
	}
	return rows
}

// chunkCursorRowsV checks replay with chunk envelopes: a resumed page is
// evaluated under the decision passed with it, whichever decision issued
// the cursor. Lexical and semantic scores do not depend on the
// population, so those chains are exactly the rest of that decision's
// order; hybrid's RRF scores do, so its rows check only which envelopes
// the chain may reach.
func chunkCursorRowsV(fx *visChunkFixtureV) []visRowV {
	ctx := context.Background()
	emb := core.WithEmbedder(fx.h.Embedder)
	d := visibleDecisionV
	firstPage := func(t *testing.T, req core.PageRequest, vis core.Visibility) *core.Page {
		t.Helper()
		p, err := core.QueryPage(ctx, fx.h.Store, req, vis, emb)
		if err != nil || p.NextCursor == nil {
			t.Fatalf("page 1: %+v, %v; want a page with a cursor", p, err)
		}
		return p
	}
	resume := func(t *testing.T, cursor string, vis core.Visibility) (visReadV, error) {
		return walkV(t, core.PageRequest{Cursor: cursor}, func(r core.PageRequest) (*core.Page, error) {
			return core.QueryPage(ctx, fx.h.Store, r, vis, emb)
		})
	}
	var rows []visRowV
	for _, leg := range visChunkModeLegsV() {
		exact := leg.mode != coretype.RetrievalModeHybrid
		suffix := "/" + leg.name + "/" + string(leg.mode)
		rows = append(rows,
			visRowV{name: "issued under open, replayed under restricted" + suffix, decision: d, run: func(t *testing.T) error {
				visible := fx.visibleKeysV(t, leg, d)
				p1 := firstPage(t, reqV(t, leg.mode, leg.text, leg.spec, 1, visMaxTotalV), testkit.OpenVisibility)
				rest, err := resume(t, *p1.NextCursor, d.vis)
				if err != nil {
					return err
				}
				fx.assertNoInvisibleV(t, d, rest)
				first := visReadV{envs: p1.Results}.keys()
				want := slices.DeleteFunc(visible, func(k string) bool { return slices.Contains(first, k) })
				if exact {
					assertKeysV(t, rest.keys(), want)
					return nil
				}
				for _, k := range rest.keys() {
					if !slices.Contains(want, k) {
						t.Errorf("resumed chain delivered %s, which is invisible or was on page 1", k)
					}
				}
				return nil
			}},
			visRowV{name: "issued under restricted, replayed under open" + suffix, decision: openDecisionV, run: func(t *testing.T) error {
				p1 := firstPage(t, reqV(t, leg.mode, leg.text, leg.spec, 1, visMaxTotalV), d.vis)
				rest, err := resume(t, *p1.NextCursor, testkit.OpenVisibility)
				if err != nil {
					return err
				}
				if !slices.ContainsFunc(rest.envs, func(e coretype.Envelope) bool {
					return testkit.IsChunkEnvelope(e) && !d.admits(envConvV(e))
				}) {
					t.Errorf("resumed chain delivered no invisible chunk envelope %v; under open it must reach them", rest.keys())
				}
				// Read the whole open order, including size-limited pages.
				all, err := walkV(t, reqV(t, leg.mode, leg.text, leg.spec, core.MaxK, visMaxTotalV), func(r core.PageRequest) (*core.Page, error) {
					return core.QueryPage(ctx, fx.h.Store, r, testkit.OpenVisibility, emb)
				})
				if err != nil {
					t.Fatalf("open order: %v", err)
				}
				order := all.keys()
				if !exact {
					// RRF scores rise when the population shrinks (see
					// cursorRowsV): only check the chain stays within the
					// open matches.
					for _, k := range rest.keys() {
						if !slices.Contains(order, k) {
							t.Errorf("resumed chain delivered %s, which no open read matches", k)
						}
					}
					return nil
				}
				at := slices.Index(order, envKeyV(p1.Results[0]))
				if at < 0 {
					t.Fatalf("page 1's envelope %s is not in the open order", envKeyV(p1.Results[0]))
				}
				assertKeysV(t, rest.keys(), order[at+1:])
				return nil
			}},
		)
	}
	return rows
}

// ---------------------------------------------------------------------------
// Chunk KNN paging past vec0MaxK within a restricted population
// ---------------------------------------------------------------------------

// visBulkInvisibleChunksV is how many invisible chunks the chunk paging
// test seeds nearest the query.
const visBulkInvisibleChunksV = 5

// loadVisBulkChunkFixtureV is the chunk paging test's fixture: the corpus
// channel ChannelSearchQualityBeta, unembedded; visBulkVisibleV two-item
// chunks in visBulkConvV at distinct distances from the query vector,
// plus two more whose chunk vector is deleted; and
// visBulkInvisibleChunksV two-item chunks in the corpus channel's
// conversation (invisible under the test's decision) whose vector is the
// query vector itself, so a restricted chunk KNN that lost its candidate
// constraint would return them first. No item has a vector, so every
// envelope comes from the chunk semantic leg. Chunks are written directly
// (WriteChunk with its vector), not through the chunker, which would
// embed thousands of chunk texts one by one; the fixture records its
// items and chunks itself rather than through newVisFixtureV, whose
// per-item HasEmbedding is quadratic at this size.
func loadVisBulkChunkFixtureV(t *testing.T) *visFixtureV {
	t.Helper()
	ctx := context.Background()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	h := testkit.Load(t, testkit.Options{
		Channels: []string{testkit.ChannelSearchQualityBeta},
		Embedder: &testkit.EmbedderOptions{Kind: testkit.EmbedderFake, ConceptTable: ct},
	})
	model, ok, err := h.Store.GetActiveModelID(ctx)
	if err != nil || !ok {
		t.Fatalf("GetActiveModelID: %q, %v, %v", model, ok, err)
	}
	query, err := h.Embedder.EmbedOne(ctx, visTokSemV)
	if err != nil {
		t.Fatalf("EmbedOne: %v", err)
	}
	base := time.Date(2027, 4, 1, 0, 0, 0, 0, time.UTC)
	var chunks []coretype.Chunk
	var n int
	write := func(conv core.ConversationKey, vec []float32, embedded bool) {
		t.Helper()
		var ids []int64
		var texts, metadata []string
		var first, last time.Time
		for range 2 {
			n++
			it, err := h.Store.InsertItem(ctx, coretype.Item{
				Source:     coretype.Source(conv.Source),
				ExternalID: fmt.Sprintf("vis-bulk-chunk-%d", n),
				Scope:      conv.Scope,
				Timestamp:  base.Add(time.Duration(n) * time.Second),
				Author:     "visibility-chunk-author",
				SourceRef:  fmt.Sprintf("visibility-bulk-chunk-ref-%d", n),
				Text:       fmt.Sprintf("visibility bulk chunk item %d", n),
			})
			if err != nil {
				t.Fatalf("InsertItem %d: %v", n, err)
			}
			if first.IsZero() {
				first = it.Timestamp
			}
			last = it.Timestamp
			ids, texts, metadata = append(ids, it.ID), append(texts, it.Text), append(metadata, it.MetadataJSON)
		}
		ch, skipped, err := h.Store.WriteChunk(ctx, store.ChunkWrite{
			Source: conv.Source, Scope: conv.Scope, ConstituentItemIDs: ids, ConstituentTexts: texts,
			ConstituentMetadata: metadata,
			ChunkText:           strings.Join(texts, "\n"),
			TSStart:             first, TSEnd: last, ModelID: model, Vector: vec,
		})
		if err != nil || skipped {
			t.Fatalf("WriteChunk: skipped=%v err=%v", skipped, err)
		}
		if !embedded {
			if err := h.Store.DeleteEmbedding(ctx, store.EmbeddingKindChunk, ch.ID); err != nil {
				t.Fatalf("DeleteEmbedding(chunk %d): %v", ch.ID, err)
			}
		}
		chunks = append(chunks, ch)
	}
	for i := range visBulkVisibleV + 2 {
		v := slices.Clone(query)
		v[0] += float32(i+1) / 1000
		write(visBulkConvV, v, i < visBulkVisibleV)
	}
	for range visBulkInvisibleChunksV {
		write(core.ConversationKey{Source: testkit.SourceSlackfake, Scope: testkit.ChannelSearchQualityBeta}, query, true)
	}
	items, err := h.Store.ListItems(ctx, store.ListFilter{})
	if err != nil {
		t.Fatalf("ListItems: %v", err)
	}
	if want := 2*len(chunks) + len(h.Items); len(items) != want {
		t.Fatalf("premise: the store holds %d item(s), want %d", len(items), want)
	}
	// Load without a drain leaves the corpus unembedded, and the fixture
	// writes no item vector.
	return &visFixtureV{h: h, items: items, embedded: map[int64]bool{}, chunks: chunks}
}

// TestVisibility_RestrictedChunkKNNPagesPastVec0MaxK checks paging
// for the chunk semantic leg under restriction: with more than 4096
// visible embedded chunks, max_total at the max int pages the restricted
// chunk KNN across vec0 statements and delivers every visible embedded
// chunk once, ending with more_beyond_budget false, while the invisible
// chunks that rank first under open never appear and the two visible
// chunks without a vector blank nothing. Hybrid's query reaches no FTS
// row, so its envelopes come from the same leg.
func TestVisibility_RestrictedChunkKNNPagesPastVec0MaxK(t *testing.T) {
	fx := loadVisBulkChunkFixtureV(t)
	ctx := context.Background()
	emb := core.WithEmbedder(fx.h.Embedder)
	d := restrictedV("restricted to the bulk conversation", visBulkConvV)
	var want, invisible []string
	for i, ch := range fx.chunks {
		switch {
		case !d.admits(core.ConversationKey{Source: string(ch.Source), Scope: ch.Scope}):
			invisible = append(invisible, chunkKeyV(ch))
		case i < visBulkVisibleV:
			want = append(want, chunkKeyV(ch))
		}
	}
	var rows []visRowV
	for _, mode := range []coretype.RetrievalMode{coretype.RetrievalModeSemantic, coretype.RetrievalModeHybrid} {
		rows = append(rows, visRowV{name: string(mode) + "/max_total at the max int delivers every embedded visible chunk", decision: d, run: func(t *testing.T) error {
			if len(want) != visBulkVisibleV || len(invisible) != visBulkInvisibleChunksV {
				t.Fatalf("premise: %d visible embedded and %d invisible chunk(s)", len(want), len(invisible))
			}
			open, err := core.QueryPage(ctx, fx.h.Store, reqV(t, mode, visTokSemV, core.FilterSpec{}, len(invisible), math.MaxInt), testkit.OpenVisibility, emb)
			if err != nil {
				t.Fatalf("open QueryPage: %v", err)
			}
			assertKeysV(t, visReadV{envs: open.Results}.keys(), invisible)
			if t.Failed() {
				t.Fatal("premise: under open the invisible chunks must rank first")
			}
			got, err := walkV(t, reqV(t, mode, visTokSemV, core.FilterSpec{}, core.MaxK, math.MaxInt), func(r core.PageRequest) (*core.Page, error) {
				return core.QueryPage(ctx, fx.h.Store, r, d.vis, emb)
			})
			if err != nil {
				return err
			}
			fx.assertNoInvisibleV(t, d, got)
			assertKeysV(t, got.keys(), want)
			if last := got.pages[len(got.pages)-1]; last.MoreBeyondBudget {
				t.Error("the chain ends with more_beyond_budget true, want false")
			}
			return nil
		}})
	}
	runVisRowsV(t, fx, rows)
}

// ---------------------------------------------------------------------------
// A visible chunk with an invisible constituent
// ---------------------------------------------------------------------------

// TestVisibility_ChunkifyNeverHydratesAnInvisibleConstituent: chunkify
// hydrates every constituent of a chunk an item hit falls in, neighbours
// included. A store whose visible chunk holds an item now in an
// invisible conversation (the standup chunk's last item moved out by
// hand; the chunker never writes this) must, under a decision admitting
// only the chunk's conversation, deliver neither that item nor its text,
// which the chunk text carries too: the read either fails, with nothing
// delivered and no message text in the error, or delivers no trace of
// it. The premise is that under open the neighbour is delivered.
func TestVisibility_ChunkifyNeverHydratesAnInvisibleConstituent(t *testing.T) {
	ctx := context.Background()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	h := testkit.Load(t, testkit.Options{
		Channels: []string{testkit.ChannelRecallStandup},
		Embedder: &testkit.EmbedderOptions{Kind: testkit.EmbedderFake, ConceptTable: ct},
		Drain:    &testkit.DrainOptions{Mode: testkit.DrainFull},
	})
	testkit.DrainChunkQueue(t, h)
	moved := h.Item(testkit.ItemStandupChunkFour)
	if _, err := h.Store.DB().ExecContext(ctx, `UPDATE items SET scope = ? WHERE id = ?`, testkit.ChannelSearchQualityBeta, moved.ID); err != nil {
		t.Fatalf("move item %d: %v", moved.ID, err)
	}
	fx := newVisFixtureV(t, h)
	standup := core.ConversationKey{Source: testkit.SourceSlackfake, Scope: testkit.ChannelRecallStandup}
	if len(fx.chunks) != 1 || !slices.Contains(fx.chunks[0].ConstituentItemIDs, moved.ID) || fx.chunks[0].Scope != standup.Scope {
		t.Fatalf("premise: want the one standup chunk, holding item %d; got %+v", moved.ID, fx.chunks)
	}
	emb := core.WithEmbedder(fx.h.Embedder)
	d := restrictedV("restricted to the standup channel", standup)
	var rows []visRowV
	for _, e := range entriesV(fx) {
		for _, mode := range []coretype.RetrievalMode{coretype.RetrievalModeLexical, coretype.RetrievalModeSemantic, coretype.RetrievalModeHybrid} {
			rows = append(rows, visRowV{name: e.name + "/" + string(mode), decision: d, run: func(t *testing.T) error {
				req := reqV(t, mode, testkit.TokenChunkable, core.FilterSpec{}, visPageKV, visMaxTotalV)
				open, err := e.read(t, req, testkit.OpenVisibility, emb)
				if err != nil || !slices.Contains(open.keys(), chunkKeyV(fx.chunks[0])) {
					t.Fatalf("premise: under open the chunk with its moved neighbour is not delivered (err %v)", err)
				}
				got, err := e.read(t, req, d.vis, emb)
				if err != nil {
					if got.delivered() {
						t.Error("a failed read delivered data")
					}
					return err
				}
				fx.assertNoInvisibleV(t, d, got)
				return nil
			}})
		}
	}
	runVisRowsV(t, fx, rows)
}

// ---------------------------------------------------------------------------
// Annotate: fixture
// ---------------------------------------------------------------------------

const (
	// visAnnotSeedTagV and visAnnotKeyV=visAnnotSeedValueV are on every
	// existing target before any row runs, so a row that annotates
	// reports one new and one existing input of each kind.
	visAnnotSeedTagV   = "visibility-annotate-seeded"
	visAnnotKeyV       = "visibility-annotate-key"
	visAnnotSeedValueV = "seeded"

	// visAnnotMissingExtV is an external ID no store holds.
	visAnnotMissingExtV = "vis-annot-nonexistent"
)

// visAnnotTargetV is an item an annotate row names.
type visAnnotTargetV struct {
	name       string
	id         int64
	key        core.ConversationKey
	externalID string
	exists     bool
}

// visAnnotFormsV are the two reference forms.
var visAnnotFormsV = []string{"by internal ID", "by external ID"}

// ref is the reference to tg in form.
func (tg visAnnotTargetV) ref(form string) core.ItemRef {
	if form == "by internal ID" {
		return core.ItemRefByID(tg.id)
	}
	return core.ItemRefByExternal(tg.key.Source, tg.externalID)
}

// visAnnotFixtureV is the annotate rows' fixture: a store the rows write
// to, the items they name, and an empty twin store in which every
// reference is to a nonexistent item.
type visAnnotFixtureV struct {
	*visFixtureV
	targets []visAnnotTargetV
	twin    *testkit.Handle
	seq     int // numbers each row's own tag and value
}

// loadVisAnnotFixtureV loads the corpus channels ChannelSearchQualityAlpha
// (the visible conversation) and ChannelSearchQualityBeta, plus one item
// under otherSourceV in the visible channel's scope, and seeds the seed
// tag and entry on the targets: an item of the visible conversation, one
// apart from it only by scope, one only by source, and a nonexistent
// item. Annotate reads no vector, so nothing is embedded.
func loadVisAnnotFixtureV(t *testing.T) *visAnnotFixtureV {
	t.Helper()
	ctx := context.Background()
	h := testkit.Load(t, testkit.Options{Channels: []string{testkit.ChannelSearchQualityAlpha, testkit.ChannelSearchQualityBeta}})
	other, err := h.Store.InsertItem(ctx, coretype.Item{
		Source:     otherSourceV,
		ExternalID: "vis-annot-other-1",
		Scope:      visibleConvV.Scope,
		Timestamp:  time.Date(2027, 5, 1, 12, 0, 0, 0, time.UTC),
		Author:     "visibility-table-author",
		SourceRef:  "visibility-annotate-ref-other-1",
		Text:       "visibility annotate item under another source",
	})
	if err != nil {
		t.Fatalf("InsertItem: %v", err)
	}
	fx := &visAnnotFixtureV{visFixtureV: newVisFixtureV(t, h), twin: testkit.OpenEmptyStore(t)}
	pick := func(key core.ConversationKey) coretype.Item {
		t.Helper()
		for _, it := range fx.items {
			if keyOfV(it) == key {
				return it
			}
		}
		t.Fatalf("premise: no item in %v", key)
		return coretype.Item{}
	}
	var maxID int64
	for _, it := range fx.items {
		maxID = max(maxID, it.ID)
	}
	vis := pick(visibleConvV)
	scope := pick(core.ConversationKey{Source: testkit.SourceSlackfake, Scope: testkit.ChannelSearchQualityBeta})
	fx.targets = []visAnnotTargetV{
		{"visible item", vis.ID, keyOfV(vis), vis.ExternalID, true},
		{"item invisible by scope", scope.ID, keyOfV(scope), scope.ExternalID, true},
		{"item invisible by source", other.ID, keyOfV(other), other.ExternalID, true},
		{"nonexistent item", maxID + 1000, core.ConversationKey{Source: testkit.SourceSlackfake}, visAnnotMissingExtV, false},
	}
	for i, tg := range fx.targets {
		if admits := visibleDecisionV.admits(tg.key); admits != (i == 0) {
			t.Fatalf("premise: %s is visible under %q: %v", tg.name, visibleDecisionV.name, admits)
		}
		if !tg.exists {
			if _, err := h.Store.LookupItemByExternalID(ctx, tg.key.Source, tg.externalID); !errors.Is(err, store.ErrNotFound) {
				t.Fatalf("premise: %s resolves by external ID (%v)", tg.name, err)
			}
			continue
		}
		if _, err := h.Store.AttachAnnotations(ctx, tg.id, []string{visAnnotSeedTagV}, []store.AnnotationEntry{{Key: visAnnotKeyV, Value: visAnnotSeedValueV}}); err != nil {
			t.Fatalf("seed %s: %v", tg.name, err)
		}
	}
	return fx
}

// visAnnotEntryV is one annotate entry point, run against h.
type visAnnotEntryV struct {
	name string
	run  func(h *testkit.Handle, req core.AnnotateRequest, vis core.Visibility, opts ...core.AnnotateOption) (core.AnnotateResult, error)
}

// annotEntriesV is the annotate entry-point axis.
func annotEntriesV() []visAnnotEntryV {
	ctx := context.Background()
	return []visAnnotEntryV{
		{"Annotate", func(h *testkit.Handle, req core.AnnotateRequest, vis core.Visibility, opts ...core.AnnotateOption) (core.AnnotateResult, error) {
			return core.Annotate(ctx, h.Store, req, vis, opts...)
		}},
		{"AnnotateStateDir", func(h *testkit.Handle, req core.AnnotateRequest, vis core.Visibility, opts ...core.AnnotateOption) (core.AnnotateResult, error) {
			return core.AnnotateStateDir(ctx, h.StateDir, req, vis, opts...)
		}},
	}
}

// nextRequestV is a request for ref carrying a tag and an entry of the
// row's own, then the seed tag and entry, and the pair filters that
// select an item carrying the row's own tag and entry.
func (fx *visAnnotFixtureV) nextRequestV(ref core.ItemRef) (core.AnnotateRequest, []core.KV) {
	fx.seq++
	tag := fmt.Sprintf("visibility-annotate-tag-%d", fx.seq)
	value := fmt.Sprintf("visibility-annotate-value-%d", fx.seq)
	req := core.AnnotateRequest{
		Ref:     ref,
		Tags:    []string{tag, visAnnotSeedTagV},
		Entries: []core.AnnotateEntry{{Key: visAnnotKeyV, Value: value}, {Key: visAnnotKeyV, Value: visAnnotSeedValueV}},
	}
	return req, []core.KV{{Key: tag}, {Key: visAnnotKeyV, Value: value, ValueSet: true}}
}

// annotationRowsV is every annotations row, in id order.
func annotationRowsV(t *testing.T, s *store.Store) []string {
	t.Helper()
	rows, err := s.DB().QueryContext(context.Background(),
		`SELECT id, item_id, kind, key, COALESCE(value, '<null>'), attached_at FROM annotations ORDER BY id`)
	if err != nil {
		t.Fatalf("read annotations: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var id, item, at int64
		var kind, key, value string
		if err := rows.Scan(&id, &item, &kind, &key, &value, &at); err != nil {
			t.Fatalf("scan annotation: %v", err)
		}
		out = append(out, fmt.Sprintf("%d|%d|%s|%s|%s|%d", id, item, kind, key, value, at))
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read annotations: %v", err)
	}
	return out
}

// pairHitsV is, for each pair, what an open browse filtered to it
// delivers: the item IDs carrying the annotation.
func (fx *visAnnotFixtureV) pairHitsV(t *testing.T, pairs []core.KV) string {
	t.Helper()
	out := make([][]int64, len(pairs))
	for i, p := range pairs {
		f, err := core.NewFilter(core.FilterSpec{Pairs: []core.KV{p}})
		if err != nil {
			t.Fatalf("NewFilter: %v", err)
		}
		envs, err := core.Query(context.Background(), fx.h.Store, core.QueryRequest{Filter: f, K: core.MaxK, Mode: coretype.RetrievalModeBrowse}, testkit.OpenVisibility)
		if err != nil {
			t.Fatalf("pair browse: %v", err)
		}
		out[i] = slices.Sorted(slices.Values(visReadV{envs: envs}.ids(t)))
	}
	return fmt.Sprint(out)
}

// assertNotFoundLikeV checks err is the typed not-found want, the same
// reference's error from a store without the item: same type, same
// fields and the same full text.
func assertNotFoundLikeV(t *testing.T, err, want error) {
	t.Helper()
	if !errors.Is(want, core.ErrItemNotFound) {
		t.Fatalf("premise: the empty store's error %T (%v) is not a not-found", want, want)
	}
	if err == nil {
		t.Fatalf("err = nil, want %T (%v)", want, want)
	}
	if !errors.Is(err, core.ErrItemNotFound) || !reflect.DeepEqual(err, want) {
		t.Errorf("err = %T %+v, want the nonexistent item's %T %+v", err, err, want, want)
	}
	if err.Error() != want.Error() {
		t.Errorf("error text %q differs from the nonexistent item's %q", err.Error(), want.Error())
	}
}

// ---------------------------------------------------------------------------
// Annotate: the table
// ---------------------------------------------------------------------------

// annotateGroupsV are TestVisibility_AnnotateTable's row groups.
var annotateGroupsV = []visGroupV[*visAnnotFixtureV]{
	{"annotate", annotateRowsV},
	{"check order", annotateCheckOrderRowsV},
}

func TestVisibility_AnnotateTable(t *testing.T) {
	fx := loadVisAnnotFixtureV(t)
	runVisGroupsV(t, fx, fx.visFixtureV, annotateGroupsV)
}

// annotateRowsV: entry point x reference form x target x decision, with
// no deployment and with a refusing one. A refusing deployment (a
// connector deployment, nothing declared) refuses every decision, absent
// included, with annotate's admin-only refusal, which comes
// first; otherwise absent fails closed. A
// target the decision does not admit (and a nonexistent one under every
// decision) gives the error the same request gives against the empty
// twin store, a nonexistent item's, both under the row's decision and
// under open: the decision changes no not-found text. None of these
// returns a result,
// writes an annotations row or changes what an open pair browse
// delivers. An admitted target is annotated: one new and one existing tag
// and entry, the same result under the restricted decision as under
// open, two rows written and the open pair browse delivering the item.
func annotateRowsV(fx *visAnnotFixtureV) []visRowV {
	refusing := core.WithWriteDeployment(core.Deployment{Kind: core.DeploymentConnector})
	var rows []visRowV
	for _, e := range annotEntriesV() {
		for _, form := range visAnnotFormsV {
			for _, tg := range fx.targets {
				for _, d := range decisionsV() {
					for _, refused := range []bool{false, true} {
						name := e.name + "/" + form + "/" + tg.name + "/" + d.name
						if refused {
							name += "/refusing deployment"
						}
						ref := tg.ref(form)
						rows = append(rows, visRowV{name: name, decision: d, echoes: []string{ref.Source, ref.ExternalID}, run: func(t *testing.T) error {
							req, pairs := fx.nextRequestV(ref)
							annBefore, hitsBefore := annotationRowsV(t, fx.h.Store), fx.pairHitsV(t, pairs)
							if hitsBefore != fmt.Sprint([][]int64{nil, nil}) {
								t.Fatalf("premise: the row's own annotation is already on %s", hitsBefore)
							}
							var opts []core.AnnotateOption
							if refused {
								opts = append(opts, refusing)
							}
							res, err := e.run(fx.h, req, d.vis, opts...)
							annAfter, hitsAfter := annotationRowsV(t, fx.h.Store), fx.pairHitsV(t, pairs)

							if !refused && !d.absent() && tg.exists && d.admits(tg.key) {
								if err != nil {
									t.Fatalf("annotate: %v", err)
								}
								want := core.AnnotateResult{
									ItemID:          tg.id,
									NewTags:         req.Tags[:1],
									ExistingTags:    req.Tags[1:],
									NewEntries:      req.Entries[:1],
									ExistingEntries: req.Entries[1:],
								}
								if !reflect.DeepEqual(res, want) {
									t.Errorf("result %+v, want %+v", res, want)
								}
								if len(annAfter) != len(annBefore)+2 || !slices.Equal(annAfter[:len(annBefore)], annBefore) {
									t.Errorf("annotations went from %d to %d row(s); want the earlier rows kept and two added", len(annBefore), len(annAfter))
								}
								if w := fmt.Sprint([][]int64{{tg.id}, {tg.id}}); hitsAfter != w {
									t.Errorf("open pair browse delivers %s after the annotate, want %s", hitsAfter, w)
								}
								return nil
							}

							switch {
							case refused:
								assertOperatorRefusalOA(t, err, "")
							case d.absent():
								assertMissingV(t, err)
							default:
								// The nonexistent item's error, under this
								// decision and under open alike.
								for _, v := range []core.Visibility{d.vis, testkit.OpenVisibility} {
									_, want := e.run(fx.twin, req, v)
									assertNotFoundLikeV(t, err, want)
								}
							}
							if !reflect.DeepEqual(res, core.AnnotateResult{}) {
								t.Errorf("a failed annotate returned %+v", res)
							}
							if !slices.Equal(annAfter, annBefore) {
								t.Errorf("a failed annotate changed the annotations table: %d -> %d row(s)", len(annBefore), len(annAfter))
							}
							if hitsAfter != hitsBefore {
								t.Errorf("a failed annotate changed the open pair browse: %s -> %s", hitsBefore, hitsAfter)
							}
							return err
						}})
					}
				}
			}
		}
	}
	return rows
}

// annotateCheckOrderRowsV: the missing-decision check runs after the
// admin-only check and the access gate (the annotate rows pin a refusing
// deployment over every decision) and before the ingest gate, request
// validation, reference resolution and opening the store. AnnotateStateDir
// refused by either creates no database. A decision is not a way past the
// ingest gate.
func annotateCheckOrderRowsV(fx *visAnnotFixtureV) []visRowV {
	ctx := context.Background()
	vis := fx.targets[0]
	closedGate := func() core.AnnotateOption {
		g := &testkit.FakeIngestGate{}
		g.Close()
		return core.WithIngestAvailability(g)
	}
	unchanged := func(t *testing.T, before []string) {
		t.Helper()
		if after := annotationRowsV(t, fx.h.Store); !slices.Equal(after, before) {
			t.Errorf("a refused annotate changed the annotations table: %d -> %d row(s)", len(before), len(after))
		}
	}
	d := absentDecisionV
	var rows []visRowV
	for _, e := range annotEntriesV() {
		rows = append(rows,
			visRowV{name: "absent before the ingest gate/" + e.name, decision: d, run: func(t *testing.T) error {
				req, _ := fx.nextRequestV(vis.ref("by internal ID"))
				before := annotationRowsV(t, fx.h.Store)
				_, err := e.run(fx.h, req, d.vis, closedGate())
				assertMissingV(t, err)
				if errors.Is(err, core.ErrIngestRefused) {
					t.Error("the missing-decision error reads as an ingest refusal")
				}
				unchanged(t, before)
				return err
			}},
			visRowV{name: "absent before request validation/" + e.name, decision: d, run: func(t *testing.T) error {
				_, err := e.run(fx.h, core.AnnotateRequest{Ref: core.ItemRefByID(0)}, d.vis)
				assertMissingV(t, err)
				return err
			}},
		)
		for _, dd := range decisionsV() {
			if dd.absent() {
				continue
			}
			rows = append(rows, visRowV{name: "closed ingest gate refuses under " + dd.name + "/" + e.name, decision: dd, run: func(t *testing.T) error {
				req, _ := fx.nextRequestV(vis.ref("by internal ID"))
				before := annotationRowsV(t, fx.h.Store)
				_, err := e.run(fx.h, req, dd.vis, closedGate())
				var refusal *core.IngestRefusalError
				if !errors.As(err, &refusal) || refusal.Reason != testkit.FakeIngestGateReason {
					t.Errorf("err = %T (%v), want the ingest refusal", err, err)
				}
				unchanged(t, before)
				return err
			}})
		}
	}
	rows = append(rows, visRowV{name: "absent before the store/Annotate with no store", decision: d, run: func(t *testing.T) error {
		req, _ := fx.nextRequestV(vis.ref("by external ID"))
		_, err := core.Annotate(ctx, nil, req, d.vis)
		assertMissingV(t, err)
		return err
	}})
	refusing := core.WithWriteDeployment(core.Deployment{Kind: core.DeploymentConnector})
	for _, dd := range decisionsV() {
		for _, refused := range []bool{false, true} {
			if !refused && !dd.absent() {
				continue
			}
			name := "AnnotateStateDir creates no database/" + dd.name
			if refused {
				name += "/refusing deployment"
			}
			rows = append(rows, visRowV{name: name, decision: dd, run: func(t *testing.T) error {
				dir := t.TempDir()
				req, _ := fx.nextRequestV(vis.ref("by internal ID"))
				var opts []core.AnnotateOption
				if refused {
					opts = append(opts, refusing)
				}
				_, err := core.AnnotateStateDir(ctx, dir, req, dd.vis, opts...)
				if refused {
					assertOperatorRefusalOA(t, err, "")
				} else {
					assertMissingV(t, err)
				}
				if dbExistsD(t, dir) {
					t.Error("a refused AnnotateStateDir created a database")
				}
				return err
			}})
		}
	}
	return rows
}

// ---------------------------------------------------------------------------
// Status audiences
// ---------------------------------------------------------------------------

const (
	// visUpgradeDoneV and visUpgradeTotalV are the provider's upgrade
	// counts: numbers no other field of its status carries, save by
	// chance inside a temp path (assertUpgradeCountsV masks those).
	visUpgradeDoneV  = 7341
	visUpgradeTotalV = 98213
)

// visStatusProviderV is a core.StatusProvider reporting st, with the
// path gates refusing while their path is not operational.
type visStatusProviderV struct{ st availability.Status }

func (p *visStatusProviderV) QueryRefusalReason(context.Context) (string, bool) {
	return p.st.Query.Reason, p.st.Query.State != availability.StateOperational
}

func (p *visStatusProviderV) QueryVerdict(ctx context.Context) availability.QueryVerdict {
	reason, refuse := p.QueryRefusalReason(ctx)
	return availability.QueryVerdict{Reason: reason, Refuse: refuse}
}

func (p *visStatusProviderV) IngestRefusalReason(context.Context) (string, bool) {
	return p.st.Ingest.Reason, p.st.Ingest.State != availability.StateOperational
}

func (p *visStatusProviderV) Status(context.Context) availability.Status { return p.st }

// visStatusBlocksV is a status's supervisor and connector blocks, both
// filled in.
func visStatusBlocksV(st availability.Status) availability.Status {
	at := time.Date(2027, 6, 1, 8, 30, 0, 0, time.UTC)
	st.Supervisor = &availability.SupervisorStatus{
		Heartbeat:       availability.SupervisorRunning,
		LastHeartbeatAt: &at,
		Children:        []availability.SupervisorChild{{Name: "serve", State: "running"}},
	}
	st.Connectors = []availability.ConnectorStatus{{Name: testkit.ConnectorsInstanceWork, State: availability.ConnectorStateOK, LastSuccessfulCycleAt: &at}}
	return st
}

// visUpgradeStatusV is an upgrade in progress with its counts, both paths
// refusing with the counted upgrade reason.
func visUpgradeStatusV() availability.Status {
	up := availability.UpgradeProgress{InProgress: true, Done: visUpgradeDoneV, Total: visUpgradeTotalV}
	reason := availability.FormatUpgradeReason(up)
	return visStatusBlocksV(availability.Status{
		Query:   availability.PathStatus{State: availability.StateNotOperational, Reason: reason},
		Ingest:  availability.PathStatus{State: availability.StateNotOperational, Reason: reason},
		Upgrade: &up,
	})
}

// visStatusAudienceV is one audience a status row passes: the zero
// StatusAudience, or one Deployment.StatusAudience built with no store
// (nil: an empty database, so no caller resolves and no row is read).
type visStatusAudienceV struct {
	name string
	// dep is the deployment the audience was built in; nil for the zero
	// audience.
	dep *core.Deployment
	aud core.StatusAudience
	// counts: the audience may see the upgrade done and total counts
	// (admin and open mode only).
	counts bool
	// caller is the caller block it gets outside open mode.
	caller *availability.CallerStatus
}

// base is what Status returns for st under a before any count is
// withheld: st itself for the zero audience and open mode; otherwise st
// with the deployment's mode, warnings, config problem and admin-secret
// state, and a's caller block. No audience here has a store, so none
// gets a conversation row, and an admin audience gets the zero admin
// Topic block (a nil store reads as zeroes).
func (a visStatusAudienceV) base(st availability.Status) availability.Status {
	if a.dep == nil || a.dep.Kind == core.DeploymentOpen {
		return st
	}
	st.Mode, st.ModeWarnings = a.dep.Mode(), a.dep.StatusModeWarnings()
	st.ConfigProblem, st.AdminSecret = a.dep.StatusConfigProblem(), a.dep.StatusAdminSecret()
	st.Caller = a.caller
	if a.caller != nil && a.caller.State == availability.CallerAdmin {
		st.Topics = &availability.TopicsStatus{Admin: &availability.TopicsAdminStatus{}}
	}
	return st
}

// visStatusFixtureV is the status rows' fixture: the audiences.
type visStatusFixtureV struct {
	audiences []visStatusAudienceV
}

// loadVisStatusFixtureV builds the audience axis: the zero audience; open
// mode with the admin secret declared; and, in an enforced connector
// deployment, a disabled one, one without visibility.yaml and a config
// error (from an invalid connectors.yaml), nothing declared and the admin
// secret declared. Every deployment is resolved from a real state
// directory and loads the admin secret from the test's own secrets file,
// so the caller must not run in parallel.
func loadVisStatusFixtureV(t *testing.T) *visStatusFixtureV {
	t.Helper()
	ctx := context.Background()
	w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{})
	w.Setenv(t)
	admin := core.DeclareCaller(w.AdminSecret.Reveal())
	resolve := func(name string, conn testkit.ConnectorsFixture, vis testkit.VisibilityFixture, kind core.DeploymentKind) core.Deployment {
		t.Helper()
		dir := t.TempDir()
		conn.Write(t, dir)
		vis.Write(t, dir)
		d := resolveCLID(t, dir).LoadAdminSecret(dir)
		if d.Kind != kind || d.AdminSecret.State() != config.AdminSecretPresent {
			t.Fatalf("premise: %s resolved to %q with admin secret %q, want %q with it present", name, d.Kind, d.AdminSecret.State(), kind)
		}
		return d
	}
	instance := testkit.ConnectorsSingle(jsonlSourcePathD(t))

	open := core.Deployment{Kind: core.DeploymentOpen}
	fx := &visStatusFixtureV{audiences: []visStatusAudienceV{
		{name: "no audience"},
		{name: "open mode, admin declared", dep: &open, aud: open.StatusAudience(ctx, nil, admin), counts: true},
	}}
	for _, dep := range []struct {
		name string
		d    core.Deployment
	}{
		{"enforced", resolve("enforced", instance, testkit.VisibilityEmpty(), core.DeploymentConnector)},
		{"disabled", resolve("disabled", instance, testkit.VisibilityDisabled(), core.DeploymentConnector)},
		{"visibility config missing", resolve("visibility config missing", instance, testkit.VisibilityAbsent(), core.DeploymentConnector)},
		{"config error", resolve("config error", testkit.ConnectorsInvalidUnknownKey(), testkit.VisibilityEmpty(), core.DeploymentConfigError)},
	} {
		d := dep.d
		fx.audiences = append(fx.audiences,
			visStatusAudienceV{name: dep.name + ", nothing declared", dep: &d, aud: d.StatusAudience(ctx, nil, core.CallerDeclaration{}),
				caller: &availability.CallerStatus{State: availability.CallerMissing}},
			visStatusAudienceV{name: dep.name + ", admin declared", dep: &d, aud: d.StatusAudience(ctx, nil, admin), counts: true,
				caller: &availability.CallerStatus{State: availability.CallerAdmin}},
		)
	}
	return fx
}

// statusJSONV is st as the surfaces encode it.
func statusJSONV(t *testing.T, st availability.Status) string {
	t.Helper()
	b, err := json.Marshal(st)
	if err != nil {
		t.Fatalf("marshal status: %v", err)
	}
	return string(b)
}

// assertStatusV checks that Status under a answered want exactly, and
// that prov's status is as snapshot was (Status never mutates it).
func assertStatusV(t *testing.T, a visStatusAudienceV, got, want availability.Status, prov *visStatusProviderV, snapshot string) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("status under %q\n got: %s\nwant: %s", a.name, statusJSONV(t, got), statusJSONV(t, want))
	}
	if prov != nil {
		if after := statusJSONV(t, prov.st); after != snapshot {
			t.Errorf("Status mutated the provider's status\nbefore: %s\n after: %s", snapshot, after)
		}
	}
}

// assertUpgradeCountsV checks that js, the status under a as the surfaces
// encode it, carries an upgrade count's digits exactly when a may see the
// counts. assertStatusV pins the fields meant to carry them (the upgrade
// block and both path reasons); this scan covers every other field. It
// first masks each path the expected status want names (visStatusPathsV),
// since a path lies under the per-process temp dir, whose random digits
// can hold a count by chance. A path is fixed before Status runs and is
// never a count, so the mask hides no leak.
func assertUpgradeCountsV(t *testing.T, a visStatusAudienceV, js string, want availability.Status) {
	t.Helper()
	scanned := js
	for _, p := range visStatusPathsV(want) {
		// The path quoted, as a config problem's message names it, then
		// bare, as its file fields hold it; each as JSON encodes it. The
		// bare form is not inside the quoted one when the path holds a
		// backslash, a quote or a non-printable (a TMPDIR may).
		for _, form := range []string{strconv.Quote(p), p} {
			b, _ := json.Marshal(form) // a string always encodes
			scanned = strings.ReplaceAll(scanned, string(b[1:len(b)-1]), "#")
		}
	}
	for _, n := range []int{visUpgradeDoneV, visUpgradeTotalV} {
		if carries := strings.Contains(scanned, fmt.Sprint(n)); carries != a.counts {
			t.Errorf("status under %q carries the upgrade count %d outside its paths: %v, want %v: %s", a.name, n, carries, a.counts, js)
		}
	}
}

// visStatusPathsV are the file paths st names: its config problem's file
// and pair file. Status names no other path; a field that comes to name
// one adds it here.
func visStatusPathsV(st availability.Status) []string {
	var out []string
	if p := st.ConfigProblem; p != nil {
		for _, f := range []string{p.File, p.PairFile} {
			if f != "" {
				out = append(out, f)
			}
		}
	}
	return out
}

// statusGroupsV are TestVisibility_StatusTable's row groups.
var statusGroupsV = []visGroupV[*visStatusFixtureV]{
	{"upgrade in progress", statusUpgradeRowsV},
	{"upgrade reason without an upgrade block", statusReasonOnlyRowsV},
	{"non-upgrade reasons", statusOtherReasonRowsV},
	{"nil provider", statusNilProviderRowsV},
	{"embedder-only outage, no deployment", finalStatusZeroAudienceRowsV},
}

// TestVisibility_StatusTable: status always answers, and only admin and
// open mode see an upgrade count. Its rows never error; the
// runner's fixture is empty. Rows run in sequence: the fixture points
// the process at its own secrets file.
func TestVisibility_StatusTable(t *testing.T) {
	fx := loadVisStatusFixtureV(t)
	runVisGroupsV(t, fx, &visFixtureV{}, statusGroupsV)
}

// statusUpgradeRowsV: every audience during an upgrade. Open mode is
// byte-identical to the provider's status. Admin keeps the counts in the
// upgrade block and both path reasons. Every other audience, the zero one
// included, gets the upgrade block with in_progress alone and the bare
// "upgrade in progress" reason on both paths, with no count anywhere in
// its JSON outside the paths it names (assertUpgradeCountsV). Every
// audience but the zero one and open mode adds the deployment's elements
// and its caller block, and nothing else changes. The provider's status
// is never mutated.
func statusUpgradeRowsV(fx *visStatusFixtureV) []visRowV {
	var rows []visRowV
	for _, a := range fx.audiences {
		rows = append(rows, visRowV{name: a.name, decision: openDecisionV, run: func(t *testing.T) error {
			prov := &visStatusProviderV{st: visUpgradeStatusV()}
			snapshot := statusJSONV(t, prov.st)
			got := core.Status(context.Background(), prov, a.aud)
			want := a.base(prov.st)
			if !a.counts {
				want.Upgrade = &availability.UpgradeProgress{InProgress: true, CountsWithheld: true}
				want.Query.Reason = availability.ReasonUpgradeInProgress
				want.Ingest.Reason = availability.ReasonUpgradeInProgress
			}
			assertStatusV(t, a, got, want, prov, snapshot)

			js := statusJSONV(t, got)
			if a.dep != nil && a.dep.Kind == core.DeploymentOpen && js != snapshot {
				t.Errorf("open-mode status is not byte-identical to the provider's\n got: %s\nwant: %s", js, snapshot)
			}
			assertUpgradeCountsV(t, a, js, want)
			return nil
		}})
	}
	return rows
}

// statusReasonOnlyRowsV: a path reason carrying upgrade counts with no
// upgrade block is still collapsed to the bare reason for every audience
// but admin and open mode; a non-upgrade reason on the other path is
// unchanged.
func statusReasonOnlyRowsV(fx *visStatusFixtureV) []visRowV {
	var rows []visRowV
	for _, a := range fx.audiences {
		rows = append(rows, visRowV{name: a.name, decision: openDecisionV, run: func(t *testing.T) error {
			counted := availability.FormatUpgradeReason(availability.UpgradeProgress{InProgress: true, Done: visUpgradeDoneV, Total: visUpgradeTotalV})
			prov := &visStatusProviderV{st: visStatusBlocksV(availability.Status{
				Query:  availability.PathStatus{State: availability.StateNotOperational, Reason: counted},
				Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonEmbedderDown},
			})}
			snapshot := statusJSONV(t, prov.st)
			want := a.base(prov.st)
			if !a.counts {
				want.Query.Reason = availability.ReasonUpgradeInProgress
			}
			assertStatusV(t, a, core.Status(context.Background(), prov, a.aud), want, prov, snapshot)
			return nil
		}})
	}
	return rows
}

// statusOtherReasonRowsV: with no upgrade, every audience gets every
// reason unchanged.
func statusOtherReasonRowsV(fx *visStatusFixtureV) []visRowV {
	var rows []visRowV
	for _, a := range fx.audiences {
		rows = append(rows, visRowV{name: a.name, decision: openDecisionV, run: func(t *testing.T) error {
			prov := &visStatusProviderV{st: visStatusBlocksV(availability.Status{
				Query:  availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonEmbedderDown},
				Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.FormatTimeoutReason(availability.ReasonDatabaseUnavailable, 500*time.Millisecond)},
			})}
			snapshot := statusJSONV(t, prov.st)
			assertStatusV(t, a, core.Status(context.Background(), prov, a.aud), a.base(prov.st), prov, snapshot)
			return nil
		}})
	}
	return rows
}

// statusNilProviderRowsV: with no provider, status still answers for
// every audience: both paths down with the database reason, scoped as
// any other status.
func statusNilProviderRowsV(fx *visStatusFixtureV) []visRowV {
	var rows []visRowV
	for _, a := range fx.audiences {
		rows = append(rows, visRowV{name: a.name, decision: openDecisionV, run: func(t *testing.T) error {
			want := a.base(availability.Status{
				Query:  availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonDatabaseUnavailable},
				Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonDatabaseUnavailable},
			})
			assertStatusV(t, a, core.Status(context.Background(), nil, a.aud), want, nil, "")
			return nil
		}})
	}
	return rows
}

// finalStatusZeroAudienceRowsV: the zero audience,
// which has no deployment and so no deployment kind, under a provider
// reporting the embedder alone down (as availability.Aggregate builds
// it). The served-modes rule never infers a connector deployment from a
// missing kind, so the status carries no served-modes element; the
// provider's unserialized embedder-only fact comes back cleared and the
// provider's own status keeps it. Every deployment audience under the
// same outage is internal/core/status_scoping_test.go's
// (TestStatusScoping_CallerByStateTable).
func finalStatusZeroAudienceRowsV(fx *visStatusFixtureV) []visRowV {
	var rows []visRowV
	for _, a := range fx.audiences {
		if a.dep != nil {
			continue
		}
		rows = append(rows, visRowV{name: a.name, decision: openDecisionV, run: func(t *testing.T) error {
			ok := availability.ProbeResult{Up: true}
			prov := &visStatusProviderV{st: visStatusBlocksV(availability.Aggregate(
				ok, availability.ProbeResult{Reason: availability.ReasonEmbedderDown}, ok, ok, availability.UpgradeProbeResult{}))}
			if !prov.st.EmbedderOnlyOutage {
				t.Fatalf("premise: the provider's status does not report an embedder-only outage: %s", statusJSONV(t, prov.st))
			}
			snapshot := statusJSONV(t, prov.st)
			got := core.Status(context.Background(), prov, a.aud)
			if got.QueryModesServed != nil {
				t.Errorf("status under %q carries served modes %q, want none", a.name, got.QueryModesServed)
			}
			if got.EmbedderOnlyOutage {
				t.Errorf("status under %q returned the embedder-only fact set, want it cleared", a.name)
			}
			if !prov.st.EmbedderOnlyOutage {
				t.Errorf("Status cleared the provider's own embedder-only fact")
			}
			want := a.base(prov.st)
			want.EmbedderOnlyOutage = false
			assertStatusV(t, a, got, want, prov, snapshot)
			return nil
		}})
	}
	return rows
}

// ---------------------------------------------------------------------------
// Coverage
// ---------------------------------------------------------------------------

// visCoverageV is the read-path inventory, items 1 to 14, each with
// where its rows live: in this file as "Test" or "Test/group" (a group of
// that test's package-level list), and elsewhere as repo-relative path
// globs. Items 1 to 10 are core paths and each has at least one named
// group here; items 11 to 14 live elsewhere. Each new path adds an entry
// naming its coverage files. A path the code no
// longer has is in visRemovedV and has no rows.
var visCoverageV = []struct {
	item      int
	path      string
	rows      []string
	elsewhere []string
}{
	{1, "core.QueryPage and QueryPageStateDir; browse total_matching through browseNoPairsTotal and store.CountItems", []string{
		"TestVisibility_ReadPathTable/item legs",
		"TestVisibility_ReadPathTable/visible-only counts",
		"TestVisibility_ReadPathTable/invisible filter matches nonexistent",
		"TestVisibility_ReadPathTable/max_total at max int under restriction",
		"TestVisibility_ReadPathTable/cursors",
		"TestVisibility_ReadPathTable/check order",
	}, []string{"internal/store/visibility_items_test.go"}},
	{2, "core.Query -> browseQueryWithTotal -> store.ListItems", []string{
		"TestVisibility_ReadPathTable/item legs",
		"TestVisibility_ReadPathTable/invisible filter matches nonexistent",
		"TestVisibility_ReadPathTable/check order",
	}, nil},
	{3, "lexicalLeg.rank -> LexicalSearch / LexicalSearchAny -> lexicalSearchImpl", []string{
		"TestVisibility_ReadPathTable/item legs",
		"TestVisibility_ReadPathTable/visible-only counts",
		"TestVisibility_ReadPathTable/invisible filter matches nonexistent",
		"TestVisibility_ReadPathTable/cursors",
	}, nil},
	{4, "newSemanticLeg -> filteredItems -> ListItems, then semanticLeg.rank -> SemanticSearch -> KNNSearch, with paging past vec0MaxK and unembedded candidates", []string{
		"TestVisibility_ReadPathTable/item legs",
		"TestVisibility_ReadPathTable/KNN past 4096 under restriction",
		"TestVisibility_ReadPathTable/max_total at max int under restriction",
		"TestVisibility_RestrictedSemanticPagesPastVec0MaxK",
	}, nil},
	{5, "hybridLegs (semanticLeg and lexicalLeg, deepened together by foldItemHits)", []string{
		"TestVisibility_ReadPathTable/item legs",
		"TestVisibility_ReadPathTable/KNN past 4096 under restriction",
		"TestVisibility_ReadPathTable/max_total at max int under restriction",
	}, nil},
	{6, "foldItemHits -> readChunkifySnapshot -> ReadChunkifySnapshot", []string{
		"TestVisibility_ChunkLegTable/chunk legs",
		"TestVisibility_ChunkLegTable/visible-only counts",
		"TestVisibility_ChunkLegTable/cursors",
		"TestVisibility_ChunkifyNeverHydratesAnInvisibleConstituent",
	}, []string{"internal/store/visibility_chunks_test.go"}},
	{7, "appendChunkLexicalHits -> LexicalSearchChunks, with chunkConstituentFilter / store.ConstituentFilter -> ChunksByIDs / ReadDirectChunkSnapshot", []string{
		"TestVisibility_ChunkLegTable/chunk legs",
		"TestVisibility_ChunkLegTable/invisible chunk outranks the visible one",
		"TestVisibility_ChunkLegTable/capped chunk FTS fetch under restriction",
		"TestVisibility_ChunkLegTable/invisible filter matches nonexistent",
		"TestVisibility_ChunkLegTable/max_total at max int under restriction",
	}, nil},
	{8, "appendChunkSemanticHits -> ListChunkIDs, with ConstituentFilter -> SemanticSearchChunks", []string{
		"TestVisibility_ChunkLegTable/chunk legs",
		"TestVisibility_ChunkLegTable/invisible chunk outranks the visible one",
		"TestVisibility_ChunkLegTable/max_total at max int under restriction",
		"TestVisibility_RestrictedChunkKNNPagesPastVec0MaxK",
	}, nil},
	{9, "Annotate / AnnotateStateDir -> resolveItemRef -> LookupItemByExternalID, and the existence probe inside AttachAnnotations", []string{
		"TestVisibility_AnnotateTable/annotate",
		"TestVisibility_AnnotateTable/check order",
	}, []string{"internal/store/visibility_items_test.go"}},
	{10, "core.Status under a Deployment.StatusAudience, the upgrade progress, and the conversation rows through store.ConversationStatusRows", []string{
		"TestVisibility_StatusTable/upgrade in progress",
		"TestVisibility_StatusTable/upgrade reason without an upgrade block",
		"TestVisibility_StatusTable/non-upgrade reasons",
		"TestVisibility_StatusTable/nil provider",
		"TestVisibility_StatusTable/embedder-only outage, no deployment",
	}, []string{
		"internal/core/status_scoping_test.go",
		"internal/store/conversation_status_test.go",
	}},
	{11, "the surfaces: MCP handlers, the serve closures, the stdio bridge and the CLI commands, each passing the explicit open decision; open-mode parity pins them", nil, []string{
		"test/acceptance/cross_surface_*_test.go",
		"test/acceptance/mcp_annotate_test.go",
		"test/acceptance/status_*_test.go",
	}},
	{12, "operator commands: recall ingest forget -> serve.ForgetSlackChannel", nil, nil},
	{13, "new paths: membership queries (PosterConversations, ConversationMembers and their state-dir forms -> store.ListPosterConversations / store.ListConversationMembers)", nil, []string{
		"internal/core/membership_test.go",
		"internal/core/caller_visibility_test.go",
		"internal/store/memberships_read_test.go",
		"test/acceptance/visibility_matrix_test.go",
	}},
	{14, "Fetch and FetchStateDir -> store.ReadFetchSnapshot under the current caller restriction", nil, []string{
		"internal/core/caller_visibility_test.go",
		"internal/core/fetch_validation_test.go",
		"internal/core/fetch_test.go",
		"internal/store/fetch_read_test.go",
	}},
}

// visRemovedV lists paths the code no longer has, with a reason. The
// operator forget command went with the legacy Slack tail, whose items
// it pruned.
var visRemovedV = map[int]string{12: "legacy Slack tail and its operator forget command removed"}

// groupNamesV is the name of every group in gs.
func groupNamesV[F any](gs []visGroupV[F]) []string {
	out := make([]string, 0, len(gs))
	for _, g := range gs {
		out = append(out, g.name)
	}
	return out
}

// TestVisibility_CoversEveryReadPath: visCoverageV lists items 1
// to 14 in order; every core path (1 to 10) names at least one row group
// here; every name it gives resolves to a test in this file and, for a
// group, to a group of that test; every row group serves some path; and
// every path elsewhere names files that exist.
func TestVisibility_CoversEveryReadPath(t *testing.T) {
	file, err := parser.ParseFile(token.NewFileSet(), "visibility_test.go", nil, parser.SkipObjectResolution)
	if err != nil {
		t.Fatalf("parse visibility_test.go: %v", err)
	}
	tests := map[string]bool{}
	for _, decl := range file.Decls {
		if fn, ok := decl.(*ast.FuncDecl); ok && fn.Recv == nil && strings.HasPrefix(fn.Name.Name, "Test") {
			tests[fn.Name.Name] = true
		}
	}
	groups := map[string][]string{
		"TestVisibility_ReadPathTable": groupNamesV(readPathGroupsV),
		"TestVisibility_ChunkLegTable": groupNamesV(chunkLegGroupsV),
		"TestVisibility_AnnotateTable": groupNamesV(annotateGroupsV),
		"TestVisibility_StatusTable":   groupNamesV(statusGroupsV),
	}
	for test := range groups {
		if !tests[test] {
			t.Errorf("group table %s is not a test in visibility_test.go", test)
		}
	}

	if len(visCoverageV) != 14 {
		t.Errorf("visCoverageV lists %d path(s), want 14", len(visCoverageV))
	}
	used := map[string]bool{}
	for i, c := range visCoverageV {
		if c.item != i+1 {
			t.Errorf("entry %d is item %d, want %d", i, c.item, i+1)
		}
		var grouped bool
		for _, r := range c.rows {
			test, group, hasGroup := strings.Cut(r, "/")
			if !tests[test] {
				t.Errorf("item %d names %q: %s is not a test in visibility_test.go", c.item, r, test)
				continue
			}
			if !hasGroup {
				continue
			}
			if !slices.Contains(groups[test], group) {
				t.Errorf("item %d names %q: %s has no group %q", c.item, r, test, group)
				continue
			}
			grouped = true
			used[r] = true
		}
		if reason, removed := visRemovedV[c.item]; removed {
			if len(c.rows) > 0 || len(c.elsewhere) > 0 {
				t.Errorf("path %d (%s) was removed (%s) but still names rows", c.item, c.path, reason)
			}
			continue
		}
		if c.item <= 10 && !grouped {
			t.Errorf("core path %d (%s) has no named row group", c.item, c.path)
		}
		if c.item > 10 && len(c.elsewhere) == 0 {
			t.Errorf("path %d (%s) says nowhere where its rows live", c.item, c.path)
		}
		for _, g := range c.elsewhere {
			matches, err := filepath.Glob(filepath.Join("..", "..", g))
			if err != nil || len(matches) == 0 {
				t.Errorf("item %d names %s, which matches no file (%v)", c.item, g, err)
			}
		}
	}
	for test, gs := range groups {
		for _, g := range gs {
			if !used[test+"/"+g] {
				t.Errorf("group %s/%s serves no path in visCoverageV", test, g)
			}
		}
	}
}
