package core_test

// Scope: the read path x decision table (SR-12.4, SR-18.5). This is the
// one table in internal/core that crosses every core read path with the
// visibility decision (visibility.go). Each Task of Epic 8 adds its rows
// here and runs them through runVisRowsV:
//
//   - t2.4oh.9c.en, the item legs (this file as created): Query,
//     QueryPage and QueryPageStateDir across browse, lexical, semantic
//     and hybrid, each under {open, restricted to one channel, restricted
//     to the nonexistent conversation, empty, absent}, with and without a
//     refusing deployment (the SR-11.3 access gate runs first, then the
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
//   - t2.4oh.9c.ye adds the chunk-leg rows. The item-leg fixture holds no
//     chunks (loadVisFixtureV asserts it), so no row above reaches a chunk
//     leg; the chunk rows need a chunk-drained handle, wrapped with
//     newVisFixtureV.
//   - The annotate and status rows come from the Task that enforces them
//     there.
//
// runVisRowsV checks on EVERY row, including rows later Tasks add, that
// no returned error text contains message text or an identifier of a
// conversation invisible under the row's decision. No row repeats that
// check.
//
// Not here: store-level restriction semantics
// (internal/store/visibility_items_test.go), the operator forget path
// (internal/serve/forget_visibility_test.go), and end-to-end restricted
// behaviour through the real surfaces, which belongs to Epic 13's matrix.
//
// Helpers use the V suffix to keep clear of the other helpers in package
// core_test. allFourModes, readQueryLog, stubAvailability, dbExistsD and
// assertAccessRefusalA are shared from their own files.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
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

// visFixtureV is what the rows read: the handle, every item in its store
// and which items have a vector.
type visFixtureV struct {
	h        *testkit.Handle
	items    []coretype.Item
	embedded map[int64]bool
}

// newVisFixtureV wraps any loaded handle, reading its items and their
// embedding state from the store after all setup is done. Later Tasks
// wrap their own handles (a chunk-drained one, say) with it.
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
	return &visFixtureV{h: h, items: items, embedded: embedded}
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
// message text and its prefix, and every scope or source that only
// conversations invisible under d carry.
func (fx *visFixtureV) leakNeedlesV(d visDecisionV) []string {
	visScopes, visSources := map[string]bool{}, map[string]bool{}
	for _, it := range fx.items {
		if d.admits(keyOfV(it)) {
			visScopes[it.Scope] = true
			visSources[string(it.Source)] = true
		}
	}
	set := map[string]bool{}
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
// invisible.
type visRowV struct {
	name     string
	decision visDecisionV
	run      func(t *testing.T) error
}

// runVisRowsV runs every row as a subtest, then checks the returned
// error's text against the fixture: no message text, and no identifier of
// a conversation invisible under the row's decision.
func runVisRowsV(t *testing.T, fx *visFixtureV, rows []visRowV) {
	t.Helper()
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			err := r.run(t)
			if err == nil {
				return
			}
			for _, needle := range fx.leakNeedlesV(r.decision) {
				if strings.Contains(err.Error(), needle) {
					t.Errorf("error text %q contains %q, message text or an invisible conversation's identifier", err.Error(), needle)
				}
			}
		})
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
	read func(t *testing.T, req core.PageRequest, vis core.Visibility, opts ...core.QueryOption) (visReadV, error)
}

// entriesV is the entry-point axis. Query has no chain, so it reads at
// MaxK, which covers the fixture; the page entries walk the chain.
func entriesV(fx *visFixtureV) []visEntryV {
	ctx := context.Background()
	return []visEntryV{
		{"Query", func(t *testing.T, req core.PageRequest, vis core.Visibility, opts ...core.QueryOption) (visReadV, error) {
			envs, err := core.Query(ctx, fx.h.Store, core.QueryRequest{Filter: req.Filter, K: core.MaxK, Text: req.Text, Mode: req.Mode}, vis, opts...)
			if err != nil {
				return visReadV{data: envs != nil}, err
			}
			return visReadV{envs: envs}, nil
		}},
		{"QueryPage", func(t *testing.T, req core.PageRequest, vis core.Visibility, opts ...core.QueryOption) (visReadV, error) {
			return walkV(t, req, func(r core.PageRequest) (*core.Page, error) {
				return core.QueryPage(ctx, fx.h.Store, r, vis, opts...)
			})
		}},
		{"QueryPageStateDir", func(t *testing.T, req core.PageRequest, vis core.Visibility, opts ...core.QueryOption) (visReadV, error) {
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

func TestVisibility_ReadPathTable(t *testing.T) {
	fx := loadVisFixtureV(t)
	groups := []struct {
		name string
		rows func(*visFixtureV) []visRowV
	}{
		{"item legs", itemLegRowsV},
		{"visible-only counts", countRowsV},
		{"invisible filter matches nonexistent", invisibleFilterRowsV},
		{"KNN past 4096 under restriction", knnPastLimitRowsV},
		{"max_total at max int under restriction", maxIntRowsV},
		{"cursors", cursorRowsV},
		{"check order", checkOrderRowsV},
	}
	for _, g := range groups {
		t.Run(g.name, func(t *testing.T) { runVisRowsV(t, fx, g.rows(fx)) })
	}
}

// itemLegRowsV: entry point x mode x decision, with no deployment and
// with a refusing one. Open reaches every match; restricted reaches every
// visible match and nothing else, and its JSON equals the open read
// filtered to the visible conversation; the nonexistent and empty
// decisions reach nothing; absent fails closed. A refusing deployment
// refuses every decision, absent included. A refused read delivers no
// data and writes no query_log row.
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
								assertAccessRefusalA(t, err, core.RefusalCallerIdentityMissing, nil)
							} else {
								assertMissingV(t, err)
							}
							if got.delivered() {
								t.Error("a refused read delivered data")
							}
							if n := len(readQueryLog(t, fx.h.Store)); n != logsBefore {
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

// knnPastLimitRowsV is b.e4t under restriction: a max_total that pushes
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

// maxIntRowsV is b.im2 under restriction: max_total at the max int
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

// cursorRowsV is SR-12.5: a cursor carries no decision, so a resumed page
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
				// The rest of the open order after page 1's item.
				all, err := core.QueryPage(ctx, fx.h.Store, reqV(t, mode, testkit.TokenBeacon, core.FilterSpec{}, core.MaxK, visMaxTotalV), testkit.OpenVisibility, emb)
				if err != nil {
					t.Fatalf("open order: %v", err)
				}
				order := visReadV{envs: all.Results}.ids(t)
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
		entries = append(entries, store.UpgradeEmbedding{Kind: store.EmbeddingKindItem, ID: it.ID, Source: it.Source, Scope: it.Scope, Vector: query})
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
		entries = append(entries, store.UpgradeEmbedding{Kind: store.EmbeddingKindItem, ID: it.ID, Source: it.Source, Scope: it.Scope, Vector: v})
	}
	if err := h.Store.SetActiveModelID(ctx, model+"-visibility-staging"); err != nil {
		t.Fatalf("SetActiveModelID(staging): %v", err)
	}
	if err := h.Store.WriteUpgradeEmbeddings(ctx, model, entries); err != nil {
		t.Fatalf("WriteUpgradeEmbeddings: %v", err)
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

// TestVisibility_RestrictedSemanticPagesPastVec0MaxK is b.e4t and b.im2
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
