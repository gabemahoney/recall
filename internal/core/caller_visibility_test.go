package core_test

// Scope: the read path x caller state table: what each caller state sees on every core
// message read path, annotate and both membership reads, through the caller gate's own decision
// (core.GatedVisibility, the one every surface passes), over the JSONL
// main fixture with every admin-only population (testkit
// jsonl_admin_only.go), in process, with membership freshness decided by
// the injected test clock (core.Deployment.Clock), never by wall time.
//
//   - TestCallerVisibility_ReadPathTable: deployment state x caller state
//     x read path. Deployment states: enforced (one resolved deployment
//     per caller state, from the state directory's real connectors.yaml
//     and the state's own visibility.yaml); a config error; visibility
//     config missing; open; disabled. Caller states: testkit.CallerRoster
//     (admin, one representative per refusal text a caller decides,
//     fresh and stale bots, the allowlisted human in the DM, grants,
//     denies, a member of nothing, a grant on the corpus-source item's
//     (source, scope)); the deployment states take admin and
//     the fresh bot as their representatives, and open and disabled every
//     roster state. Read paths: browse (with total_matching), lexical,
//     semantic, hybrid, the chunk lexical leg, the chunk semantic leg,
//     annotate by internal and by external ID, poster conversations and
//     conversation members, and fresh/continued fetch, each through both of its entry points
//     (QueryPage and QueryPageStateDir; Annotate and AnnotateStateDir;
//     PosterConversations and PosterConversationsStateDir;
//     ConversationMembers and ConversationMembersStateDir; Fetch and
//     FetchStateDir). A row that
//     proceeds delivers exactly the items of the state's visible tokens
//     (testkit.CallerRosterEntry.VisibleTokens, computed from fixture
//     constants), and on the membership reads exactly the memberships of
//     the connector conversations among them, for every fixture poster
//     and conversation, a poster in nothing, an unknown poster and a
//     nonexistent conversation; a refused row gets exactly its fixed text
//     and kind, no page, no result, and no declared value in the error.
//     The never-snapshotted conversation, the unscoped item and the
//     legacy-tail and corpus-source items in a connector conversation's
//     scope are admin-only for every state. Annotate is admin only
//     outside open mode every caller state but admin, an
//     accepted one included, gets *core.OperatorRefusalError ("admin
//     caller required") on both annotate paths, ahead of the gate, and
//     writes nothing; admin and every open-mode state annotate as
//     above.
//   - TestCallerVisibility_FetchNotFoundIdentity: the same IDs and emitted
//     partial-head cursor across hidden, never-present and deleted states;
//     whole chains have identical bytes, including live cursors. Replays and
//     new presenters use current visibility, before checking a changed head.
//   - TestCallerVisibility_DeploymentRequired: a call never reaches open
//     access by omitting the deployment: the zero Deployment, as the
//     gated decision or through WithDeployment / WithWriteDeployment,
//     refuses every declaration on every entry point; and an explicit open
//     (or restricted) decision with an enforced deployment's option gives
//     an accepted caller only its own visible set (narrowed, never
//     widened). Every annotate of these ways is the admin-only refusal.
//   - TestCallerVisibility_HandBuiltConfig: a configuration the loader
//     never produces, built by hand, never widens an accepted caller's
//     set: a zero or negative membership_max_age makes no membership
//     fresh (grants only; none is the restricted-empty decision, never
//     open), and a grant on the reserved legacy Slack source reaches no
//     legacy-tail item. The bot's annotates get the admin-only refusal.
//
// Not here: restriction mechanics (KNN paging, max_total, counts, cursor
// replay, empty-set primitives) are internal/core/visibility_test.go
// (read path x decision); the membership reads' content, paging and
// validation under explicit decisions are membership_test.go's, and their
// store-level empty-set restriction internal/store's
// memberships_read_test.go; every resolution sub-cause is
// access_precedence_test.go's; snapshot-state classification is
// internal/store's fresh-membership tests; the real serve and CLI are
// the end-to-end matrix's (test/acceptance/visibility_matrix_test.go).
//
// Helpers use the CV suffix. resolveCLID, configErrorTextA,
// assertAccessRefusalA, annotationRowsV, assertNotFoundLikeV and intPtrMB
// are shared from their own files.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// pageKCV is the page size of every read: one page holds the fixture.
const pageKCV = 100

// ---------------------------------------------------------------------------
// Fixture
// ---------------------------------------------------------------------------

// callerFixtureCV is one loaded JSONL state directory: the main fixture,
// one cycle at the harness clock's start, every admin-only population,
// every queue drained.
type callerFixtureCV struct {
	h *testkit.Handle
	// items are every stored item, by ID.
	items map[int64]coretype.Item
	// tokenOf is each stored item's token: the one roster token its text
	// carries, naming its conversation or admin-only population.
	tokenOf map[int64]string
	// chunkQueries are, per connector conversation in convTokens order,
	// a two-word lexical query the chunk lexical leg alone answers with
	// that conversation's chunk among others (chunkLegQueryCV);
	// chunkQueryReach maps each to the tokens of the chunks it reaches.
	chunkQueries    []string
	chunkQueryReach map[string][]string
	// convTokens are the connector conversations' tokens (the main
	// fixture's and the never-snapshotted one), the ones with a chunk.
	convTokens []string
	// twin is an empty store: every annotate reference into it names a
	// nonexistent item.
	twin *callerFixtureCV
}

// loadCallerFixtureCV loads the fixture. With itemVectors false every item
// vector is then deleted, so semantic reads reach the conversations only
// through their chunks' vectors: the chunk semantic leg alone.
func loadCallerFixtureCV(t *testing.T, itemVectors bool) *callerFixtureCV {
	t.Helper()
	ctx := context.Background()
	h := testkit.Load(t, testkit.Options{JSONL: &testkit.JSONLOptions{}, AdminOnly: testkit.AllAdminOnlyPopulations})
	h.JSONL.DrainQueues(t)
	fx := &callerFixtureCV{h: h, items: map[int64]coretype.Item{}, tokenOf: map[int64]string{}, chunkQueryReach: map[string][]string{},
		twin: &callerFixtureCV{h: testkit.OpenEmptyStore(t)}}

	list, err := h.Store.ListItems(ctx, store.ListFilter{})
	if err != nil {
		t.Fatalf("ListItems: %v", err)
	}
	perToken := map[string]int{}
	for _, it := range list {
		var toks []string
		for _, tok := range testkit.AllRosterTokens() {
			if strings.Contains(it.Text, tok) {
				toks = append(toks, tok)
			}
		}
		if len(toks) != 1 {
			t.Fatalf("premise: item %d carries tokens %v, want exactly one", it.ID, toks)
		}
		fx.items[it.ID], fx.tokenOf[it.ID] = it, toks[0]
		perToken[toks[0]]++
		if !itemVectors {
			if err := h.Store.DeleteEmbedding(ctx, store.EmbeddingKindItem, it.ID); err != nil {
				t.Fatalf("DeleteEmbedding(item %d): %v", it.ID, err)
			}
		}
		has, err := h.Store.HasEmbedding(ctx, store.EmbeddingKindItem, it.ID)
		if err != nil || has != itemVectors {
			t.Fatalf("premise: item %d has a vector: %v (%v), want %v", it.ID, has, err, itemVectors)
		}
	}
	for _, tok := range testkit.AllRosterTokens() {
		if perToken[tok] == 0 {
			t.Fatalf("premise: no stored item carries %q", tok)
		}
	}

	// Every connector conversation is one chunk with a vector; the
	// admin-only items are in none.
	ids, err := h.Store.ListChunkIDs(ctx, store.ListFilter{}, nil)
	if err != nil {
		t.Fatalf("ListChunkIDs: %v", err)
	}
	byID, err := h.Store.ChunksByIDs(ctx, ids)
	if err != nil {
		t.Fatalf("ChunksByIDs: %v", err)
	}
	chunks := make([]coretype.Chunk, 0, len(ids))
	for _, id := range ids {
		chunks = append(chunks, *byID[id])
		if has, err := h.Store.HasEmbedding(ctx, store.EmbeddingKindChunk, id); err != nil || !has {
			t.Fatalf("premise: chunk %d has no vector (%v)", id, err)
		}
	}
	for _, c := range append(slices.Clone(testkit.JSONLExpectedConversations), testkit.JSONLConversationExpectation{ID: testkit.JSONLNeverSnapshottedConversation}) {
		tok := testkit.RosterConversationToken(c.ID)
		fx.convTokens = append(fx.convTokens, tok)
		var mine []coretype.Chunk
		for _, ch := range chunks {
			if ch.Scope == c.ID {
				mine = append(mine, ch)
			}
		}
		if len(mine) != 1 || len(mine[0].ConstituentItemIDs) != perToken[tok] {
			t.Fatalf("premise: conversation %s has %d chunk(s), want one holding its %d item(s)", c.ID, len(mine), perToken[tok])
		}
		q, reach := chunkLegQueryCV(t, fx, chunks, mine[0])
		fx.chunkQueries = append(fx.chunkQueries, q)
		fx.chunkQueryReach[q] = reach
	}
	if len(chunks) != len(fx.convTokens) {
		t.Fatalf("premise: %d chunk(s), want one per connector conversation (%d)", len(chunks), len(fx.convTokens))
	}
	return fx
}

// wordsCV is the lower-cased word set of text, as unicode61 tokenizes it.
func wordsCV(text string) map[string]bool {
	set := map[string]bool{}
	for _, w := range strings.FieldsFunc(strings.ToLower(text), func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9')
	}) {
		set[w] = true
	}
	return set
}

// chunkLegQueryCV derives, from the fixture's own texts, a two-word
// lexical query the chunk lexical leg alone answers, reaching ch: one word
// from each of two items of ch, no stored item carrying both (the item
// leg ANDs its words, so it reaches nothing) and ch carrying both. The
// chunk leg ORs its words, so the read reaches every chunk carrying
// either; of the qualifying pairs it takes one reaching the fewest other
// chunks, and returns the tokens of every chunk it reaches.
func chunkLegQueryCV(t *testing.T, fx *callerFixtureCV, chunks []coretype.Chunk, ch coretype.Chunk) (string, []string) {
	t.Helper()
	both := func(text, a, b string) bool { w := wordsCV(text); return w[a] && w[b] }
	reach := func(a, b string) []string {
		var toks []string
		for _, o := range chunks {
			if w := wordsCV(o.ChunkText); w[a] || w[b] {
				toks = append(toks, testkit.RosterConversationToken(o.Scope))
			}
		}
		return toks
	}
	var best string
	var bestReach []string
	ids := ch.ConstituentItemIDs
	for i := range ids {
		for j := i + 1; j < len(ids); j++ {
			for _, a := range slices.Sorted(maps.Keys(wordsCV(fx.items[ids[i]].Text))) {
				for _, b := range slices.Sorted(maps.Keys(wordsCV(fx.items[ids[j]].Text))) {
					if a == b || !both(ch.ChunkText, a, b) || slices.ContainsFunc(slices.Collect(maps.Values(fx.items)), func(it coretype.Item) bool { return both(it.Text, a, b) }) {
						continue
					}
					if r := reach(a, b); best == "" || len(r) < len(bestReach) {
						best, bestReach = a+" "+b, r
					}
				}
			}
		}
	}
	if best == "" {
		t.Fatalf("premise: no word pair reaches chunk %d (%s) through the chunk lexical leg alone", ch.ID, ch.Scope)
	}
	return best, bestReach
}

// itemsOfCV is every stored item whose token is in toks, sorted.
func (fx *callerFixtureCV) itemsOfCV(toks ...string) []int64 {
	var out []int64
	for id, tok := range fx.tokenOf {
		if slices.Contains(toks, tok) {
			out = append(out, id)
		}
	}
	slices.Sort(out)
	return out
}

// targetCV is the first stored item carrying tok: the item an annotate
// row names for tok's conversation or population.
func (fx *callerFixtureCV) targetCV(tok string) coretype.Item {
	return fx.items[fx.itemsOfCV(tok)[0]]
}

// ---------------------------------------------------------------------------
// Deployment and caller states
// ---------------------------------------------------------------------------

// callerStateCV is one deployment state x caller state of the table.
type callerStateCV struct {
	name  string
	entry testkit.CallerRosterEntry
	d     core.Deployment
	// refusal is the expected refusal; nil when the call proceeds and
	// sees exactly tokens.
	refusal *core.AccessRefusalError
	tokens  []string
	// annotateRefused: an annotate gets the admin-only refusal,
	// whatever refusal or tokens say for the reads. Set for every caller
	// state but admin outside open mode.
	annotateRefused bool
}

// callerSecretsCV is the test's secrets: the admin secret the deployments
// load (WrittenSecrets.Setenv) and a wrong one.
type callerSecretsCV struct {
	admin, wrong testkit.TestSecret
}

// declareCV is entry's declaration.
func (s callerSecretsCV) declareCV(e testkit.CallerRosterEntry) core.CallerDeclaration {
	switch e.Declares {
	case testkit.RosterDeclaresNothing:
		return core.CallerDeclaration{}
	case testkit.RosterDeclaresAdmin:
		return core.DeclareCaller(s.admin.Reveal())
	case testkit.RosterDeclaresWrongSecret:
		return core.DeclareCaller(s.wrong.Reveal())
	}
	return core.DeclareCaller(e.Poster)
}

// resolveCV writes conn and vis into fx's state directory, resolves it the
// way a CLI command does, loads the admin secret and sets clock.
func (fx *callerFixtureCV) resolveCV(t *testing.T, conn testkit.ConnectorsFixture, vis testkit.VisibilityFixture, clock core.Clock) core.Deployment {
	t.Helper()
	conn.Write(t, fx.h.StateDir)
	vis.Write(t, fx.h.StateDir)
	d := resolveCLID(t, fx.h.StateDir).LoadAdminSecret(fx.h.StateDir)
	d.Clock = clock
	return d
}

// statesCV resolves every state of the table against fx, then leaves fx's
// state directory enforced with an empty visibility.yaml. Fresh states
// read at the harness clock, which has not moved since the cycle;
// stale ones testkit.RosterStaleAfter later.
func (fx *callerFixtureCV) statesCV(t *testing.T) []callerStateCV {
	t.Helper()
	conn := testkit.ConnectorsSingle(fx.h.JSONL.Path)
	fresh := fx.h.JSONL.Clock
	stale := testkit.NewTestClock(fresh.Now().Add(testkit.RosterStaleAfter))
	clockOf := func(e testkit.CallerRosterEntry) core.Clock {
		if e.Stale {
			return stale
		}
		return fresh
	}
	premise := func(name string, d core.Deployment, kind core.DeploymentKind, missing, disabled bool) {
		t.Helper()
		if d.Kind != kind || d.VisibilityConfigMissing != missing || d.EnforcementDisabled() != disabled {
			t.Fatalf("premise: %s resolved to {%q, missing %v, disabled %v}, want {%q, %v, %v}",
				name, d.Kind, d.VisibilityConfigMissing, d.EnforcementDisabled(), kind, missing, disabled)
		}
	}
	callerRefusal := func(text string) *core.AccessRefusalError {
		return &core.AccessRefusalError{Text: text, Kind: core.AccessRefusalCaller}
	}
	everything := testkit.AllRosterTokens()
	var states []callerStateCV

	// Enforced: each caller state under its own visibility.yaml.
	for _, e := range testkit.CallerRoster {
		d := fx.resolveCV(t, conn, e.Visibility(), clockOf(e))
		premise("enforced/"+e.Name, d, core.DeploymentConnector, false, false)
		st := callerStateCV{name: "enforced/" + e.Name, entry: e, d: d, tokens: e.VisibleTokens(), annotateRefused: !e.Admin()}
		if e.Refusal != "" {
			st.refusal, st.tokens = callerRefusal(e.Refusal), nil
		}
		states = append(states, st)
	}

	// A config error refuses everyone, admin included.
	d := fx.resolveCV(t, testkit.ConnectorsInvalidUnknownKey(), testkit.VisibilityEmpty(), fresh)
	premise("config error", d, core.DeploymentConfigError, false, false)
	cfgErr := &core.AccessRefusalError{Text: configErrorTextA(t, fx.h.StateDir), Kind: core.AccessRefusalConfig}
	for _, e := range []testkit.CallerRosterEntry{testkit.RosterAdmin, testkit.RosterBotFresh} {
		states = append(states, callerStateCV{name: "config error/" + e.Name, entry: e, d: d, refusal: cfgErr, annotateRefused: !e.Admin()})
	}

	// Without visibility.yaml only admin proceeds.
	d = fx.resolveCV(t, conn, testkit.VisibilityAbsent(), fresh)
	premise("visibility config missing", d, core.DeploymentConnector, true, false)
	states = append(states,
		callerStateCV{name: "visibility config missing/" + testkit.RosterAdmin.Name, entry: testkit.RosterAdmin, d: d, tokens: everything},
		callerStateCV{name: "visibility config missing/" + testkit.RosterBotFresh.Name, entry: testkit.RosterBotFresh, d: d,
			refusal:         &core.AccessRefusalError{Text: core.RefusalVisibilityConfigMissing, Kind: core.AccessRefusalVisibilityConfigMissing},
			annotateRefused: true},
	)

	// Open and disabled: every caller state sees everything; in disabled
	// mode only admin annotates. Open mode
	// cannot be resolved over this database (its instance data needs its
	// connectors.yaml), so it is resolved from an empty state directory;
	// its gate reads no database.
	openDir := t.TempDir()
	testkit.ConnectorsEmpty().Write(t, openDir)
	testkit.VisibilityEmpty().Write(t, openDir)
	open := resolveCLID(t, openDir).LoadAdminSecret(openDir)
	premise("open", open, core.DeploymentOpen, false, false)
	disabled := fx.resolveCV(t, conn, testkit.VisibilityDisabled(), fresh)
	premise("disabled", disabled, core.DeploymentConnector, false, true)
	for _, m := range []struct {
		name string
		d    core.Deployment
	}{{"open", open}, {"disabled", disabled}} {
		for _, e := range testkit.CallerRoster {
			md := m.d
			md.Clock = clockOf(e)
			states = append(states, callerStateCV{name: m.name + "/" + e.Name, entry: e, d: md, tokens: everything,
				annotateRefused: m.name == "disabled" && !e.Admin()})
		}
	}

	fx.resolveCV(t, conn, testkit.VisibilityEmpty(), fresh)
	return states
}

// ---------------------------------------------------------------------------
// Entry points and outcome checks
// ---------------------------------------------------------------------------

// pageEntryCV is one query entry point.
type pageEntryCV struct {
	name string
	page func(fx *callerFixtureCV, req core.PageRequest, vis core.Visibility, opts ...core.QueryOption) (*core.Page, error)
}

var pageEntriesCV = []pageEntryCV{
	{"QueryPage", func(fx *callerFixtureCV, req core.PageRequest, vis core.Visibility, opts ...core.QueryOption) (*core.Page, error) {
		return core.QueryPage(context.Background(), fx.h.Store, req, vis, opts...)
	}},
	{"QueryPageStateDir", func(fx *callerFixtureCV, req core.PageRequest, vis core.Visibility, opts ...core.QueryOption) (*core.Page, error) {
		return core.QueryPageStateDir(context.Background(), fx.h.StateDir, req, vis, opts...)
	}},
}

// annotateEntryCV is one annotate entry point.
type annotateEntryCV struct {
	name string
	run  func(fx *callerFixtureCV, req core.AnnotateRequest, vis core.Visibility, opts ...core.AnnotateOption) (core.AnnotateResult, error)
}

var annotateEntriesCV = []annotateEntryCV{
	{"Annotate", func(fx *callerFixtureCV, req core.AnnotateRequest, vis core.Visibility, opts ...core.AnnotateOption) (core.AnnotateResult, error) {
		return core.Annotate(context.Background(), fx.h.Store, req, vis, opts...)
	}},
	{"AnnotateStateDir", func(fx *callerFixtureCV, req core.AnnotateRequest, vis core.Visibility, opts ...core.AnnotateOption) (core.AnnotateResult, error) {
		return core.AnnotateStateDir(context.Background(), fx.h.StateDir, req, vis, opts...)
	}},
}

// callCV is one call of a row: its state, declaration and the secrets
// the declaration may carry.
type callCV struct {
	st      callerStateCV
	decl    core.CallerDeclaration
	secrets callerSecretsCV
}

// refusedCV checks err against the state's expected outcome. A refused
// state's err must be exactly its refusal, carrying no declared value, with
// nothing delivered; it reports true. A proceeding state's err must be
// nil; it reports false.
func (c callCV) refusedCV(t *testing.T, what string, err error, delivered bool) bool {
	t.Helper()
	if c.st.refusal == nil {
		if err != nil {
			t.Fatalf("%s: %v, want it to proceed", what, err)
		}
		return false
	}
	var echoes []string
	if c.st.entry.Declares == testkit.RosterDeclaresPoster {
		echoes = []string{c.st.entry.Poster}
	}
	assertAccessRefusalA(t, err, c.st.refusal.Text, c.st.refusal.Kind, echoes)
	if err != nil {
		testkit.AssertNoSecrets(t, what+" refusal", []byte(err.Error()), c.secrets.admin, c.secrets.wrong)
	}
	if delivered {
		t.Errorf("%s: a refused call delivered data", what)
	}
	return true
}

// adminOnlyRefusedCV checks an annotate of a state whose annotate is
// refused (annotateRefused): err is exactly the admin-only refusal,
// carrying no declared value or secret, with no result and the
// annotations table unchanged.
func (c callCV) adminOnlyRefusedCV(t *testing.T, what string, err error, res core.AnnotateResult, before, after []string) {
	t.Helper()
	declared := ""
	if c.st.entry.Declares == testkit.RosterDeclaresPoster {
		declared = c.st.entry.Poster
	}
	assertOperatorRefusalOA(t, err, declared, c.secrets.admin, c.secrets.wrong)
	if !reflect.DeepEqual(res, core.AnnotateResult{}) {
		t.Errorf("%s: an annotate refused as admin only returned %+v", what, res)
	}
	if !slices.Equal(after, before) {
		t.Errorf("%s: an annotate refused as admin only changed the annotations table: %d -> %d row(s)", what, len(before), len(after))
	}
}

// readCV runs a fresh query of mode for text through e under the gated
// decision of c's deployment and returns the page (nil when refused).
func (c callCV) readCV(t *testing.T, fx *callerFixtureCV, e pageEntryCV, mode coretype.RetrievalMode, text string) (*core.Page, error) {
	t.Helper()
	f, err := core.NewFilter(core.FilterSpec{})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	req := core.PageRequest{Filter: f, K: pageKCV, KHasValue: true, Mode: mode, Caller: c.decl}
	if mode != coretype.RetrievalModeBrowse {
		req.Text = text
	}
	p, err := e.page(fx, req, core.GatedVisibility(c.st.d), core.WithEmbedder(fx.h.Embedder))
	if err == nil && p.HasMore {
		t.Fatalf("%s %s %q: has_more, want one page", e.name, mode, text)
	}
	return p, err
}

// pageIDsCV is every constituent item of p's envelopes, sorted.
func pageIDsCV(p *core.Page) []int64 {
	var out []int64
	for _, env := range p.Results {
		for _, c := range env.Constituents {
			out = append(out, c.ItemID)
		}
	}
	slices.Sort(out)
	return out
}

// assertIDsCV checks got equals want, naming the tokens of both.
func (fx *callerFixtureCV) assertIDsCV(t *testing.T, what string, got, want []int64) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("%s delivered items %v (tokens %v), want %v (tokens %v)", what, got, fx.tokensOfCV(got), want, fx.tokensOfCV(want))
	}
}

// tokensOfCV names the tokens of ids, for failure text.
func (fx *callerFixtureCV) tokensOfCV(ids []int64) []string {
	set := map[string]bool{}
	for _, id := range ids {
		set[fx.tokenOf[id]] = true
	}
	return slices.Sorted(maps.Keys(set))
}

// ---------------------------------------------------------------------------
// Read paths
// ---------------------------------------------------------------------------

// readPathCV is one read path. vectorless selects the fixture without
// item vectors.
type readPathCV struct {
	name       string
	vectorless bool
	run        func(t *testing.T, fx *callerFixtureCV, c callCV)
}

// queryPathCV is a read path of one fresh query per text, each of which
// must deliver exactly want(text) when the state proceeds.
func queryPathCV(name string, vectorless bool, mode coretype.RetrievalMode, texts func(fx *callerFixtureCV) []string, want func(fx *callerFixtureCV, visible []string, text string) []int64) readPathCV {
	return readPathCV{name: name, vectorless: vectorless, run: func(t *testing.T, fx *callerFixtureCV, c callCV) {
		for _, e := range pageEntriesCV {
			for _, text := range texts(fx) {
				what := fmt.Sprintf("%s %s %q", e.name, mode, text)
				p, err := c.readCV(t, fx, e, mode, text)
				if c.refusedCV(t, what, err, p != nil) {
					continue
				}
				want := want(fx, c.st.tokens, text)
				fx.assertIDsCV(t, what, pageIDsCV(p), want)
				if mode == coretype.RetrievalModeBrowse {
					if p.TotalMatching == nil || *p.TotalMatching != int64(len(want)) {
						t.Errorf("%s: total_matching %v, want %d", what, p.TotalMatching, len(want))
					}
				}
				if vectorless {
					for _, env := range p.Results {
						if !testkit.IsChunkEnvelope(env) {
							t.Errorf("%s: delivered a %d-item envelope; only chunks have vectors", what, len(env.Constituents))
						}
					}
				}
			}
		}
	}}
}

// annotatePathCV annotates the target of every token by form: a target of
// a visible token is annotated (a new tag of the row's own, one annotations
// row added), any other gets exactly the error the same request gets
// against an empty store, a nonexistent item's, and, like a refused call,
// writes nothing. A state whose annotate is admin only gets the admin-only
// refusal for every target, visible or not, and writes nothing.
func annotatePathCV(name string, ref func(it coretype.Item) core.ItemRef) readPathCV {
	return readPathCV{name: name, run: func(t *testing.T, fx *callerFixtureCV, c callCV) {
		for _, e := range annotateEntriesCV {
			for _, tok := range testkit.AllRosterTokens() {
				tg := fx.targetCV(tok)
				what := fmt.Sprintf("%s %s of the %s item", e.name, name, tok)
				tag := fmt.Sprintf("caller-visibility-%d", annotateSeqCV.next())
				req := core.AnnotateRequest{Ref: ref(tg), Tags: []string{tag}, Caller: c.decl}
				before := annotationRowsV(t, fx.h.Store)
				res, err := e.run(fx, req, core.GatedVisibility(c.st.d))
				after := annotationRowsV(t, fx.h.Store)
				if c.st.annotateRefused {
					c.adminOnlyRefusedCV(t, what, err, res, before, after)
					continue
				}
				var notFound bool
				if c.st.refusal == nil && errors.Is(err, core.ErrItemNotFound) {
					// The nonexistent item's error: the same request
					// against the empty twin, under the open decision.
					_, want := e.run(fx.twin, req, testkit.OpenVisibility)
					assertNotFoundLikeV(t, err, want)
					notFound, err = true, nil
				}
				if c.refusedCV(t, what, err, res.ItemID != 0) || notFound {
					if !reflect.DeepEqual(res, core.AnnotateResult{}) {
						t.Errorf("%s: a failed annotate returned %+v", what, res)
					}
					if !slices.Equal(after, before) {
						t.Errorf("%s: a failed annotate changed the annotations table: %d -> %d row(s)", what, len(before), len(after))
					}
				}
				if c.st.refusal != nil {
					continue
				}
				switch visible := slices.Contains(c.st.tokens, tok); {
				case visible && notFound:
					t.Errorf("%s: not found, want it annotated (visible)", what)
				case visible && (res.ItemID != tg.ID || !slices.Equal(res.NewTags, []string{tag})):
					t.Errorf("%s: result %+v, want item %d with new tag %q", what, res, tg.ID, tag)
				case visible && len(after) != len(before)+1:
					t.Errorf("%s: annotations went from %d to %d row(s), want one added", what, len(before), len(after))
				case !visible && !notFound:
					t.Errorf("%s: result %+v, want the item not found (invisible)", what, res)
				}
			}
		}
	}}
}

// membershipEntryCV is one entry point of each membership read.
type membershipEntryCV struct {
	name    string
	convs   func(fx *callerFixtureCV, req core.PosterConversationsRequest, vis core.Visibility) (*core.PosterConversationsPage, error)
	members func(fx *callerFixtureCV, req core.ConversationMembersRequest, vis core.Visibility) (*core.ConversationMembersPage, error)
}

var membershipEntriesCV = []membershipEntryCV{
	{"store",
		func(fx *callerFixtureCV, req core.PosterConversationsRequest, vis core.Visibility) (*core.PosterConversationsPage, error) {
			return core.PosterConversations(context.Background(), fx.h.Store, req, vis)
		},
		func(fx *callerFixtureCV, req core.ConversationMembersRequest, vis core.Visibility) (*core.ConversationMembersPage, error) {
			return core.ConversationMembers(context.Background(), fx.h.Store, req, vis)
		}},
	{"state dir",
		func(fx *callerFixtureCV, req core.PosterConversationsRequest, vis core.Visibility) (*core.PosterConversationsPage, error) {
			return core.PosterConversationsStateDir(context.Background(), fx.h.StateDir, req, vis)
		},
		func(fx *callerFixtureCV, req core.ConversationMembersRequest, vis core.Visibility) (*core.ConversationMembersPage, error) {
			return core.ConversationMembersStateDir(context.Background(), fx.h.StateDir, req, vis)
		}},
}

type fetchEntryCV struct {
	name string
	run  func(context.Context, *callerFixtureCV, core.FetchRequest, core.Visibility) (*core.FetchResponse, error)
}

var fetchEntriesCV = []fetchEntryCV{
	{"Fetch", func(ctx context.Context, fx *callerFixtureCV, req core.FetchRequest, vis core.Visibility) (*core.FetchResponse, error) {
		return core.Fetch(ctx, fx.h.Store, req, vis)
	}},
	{"FetchStateDir", func(ctx context.Context, fx *callerFixtureCV, req core.FetchRequest, vis core.Visibility) (*core.FetchResponse, error) {
		return core.FetchStateDir(ctx, fx.h.StateDir, req, vis)
	}},
}

// fetchPathCV asks for every fixture item, preserving the same pending IDs on
// a continuation. Expected membership comes only from the roster's tokens.
func fetchPathCV(continued bool) readPathCV {
	name := "fetch fresh"
	if continued {
		name = "fetch continued"
	}
	return readPathCV{name: name, run: func(t *testing.T, fx *callerFixtureCV, c callCV) {
		ids := fx.itemsOfCV(testkit.AllRosterTokens()...)
		req := core.FetchRequest{IDs: &ids, Caller: c.decl}
		if continued {
			token, err := core.EncodeFetchCursor(&core.FetchCursor{IDs: ids})
			if err != nil {
				t.Fatal(err)
			}
			req.IDs, req.Cursor = nil, token
		}
		want := fx.itemsOfCV(c.st.tokens...)
		var notFound []int64
		for _, id := range ids {
			if !slices.Contains(want, id) {
				notFound = append(notFound, id)
			}
		}
		for _, e := range fetchEntriesCV {
			p, err := e.run(t.Context(), fx, req, core.GatedVisibility(c.st.d))
			if c.refusedCV(t, e.name, err, p != nil) {
				continue
			}
			var got []int64
			for _, message := range p.Messages {
				got = append(got, message.ItemID)
				if message.Text != fx.items[message.ItemID].Text || message.TextOffset != nil || message.TextFullLength != nil {
					t.Errorf("%s: item %d did not return its whole stored text", e.name, message.ItemID)
				}
			}
			fx.assertIDsCV(t, e.name, got, want)
			if !slices.Equal(p.NotFound, notFound) || len(p.Changed) != 0 || p.HasMore || p.NextCursor != nil {
				t.Errorf("%s: not_found %v, changed %v, has_more %v, cursor present %v; want not_found %v and completion",
					e.name, p.NotFound, p.Changed, p.HasMore, p.NextCursor != nil, notFound)
			}
		}
	}}
}

// membershipConvsCV are the fixture's conversations with current members:
// the main fixture's and the never-snapshotted one.
func membershipConvsCV() []testkit.JSONLConversationExpectation {
	return append(slices.Clone(testkit.JSONLExpectedConversations), testkit.JSONLConversationExpectation{
		ID: testkit.JSONLNeverSnapshottedConversation, Members: testkit.JSONLNeverSnapshottedMembers,
	})
}

// visibleMembershipsCV is the conversations of membershipConvsCV whose
// token is visible and that keep, when keep is set, as references.
func visibleMembershipsCV(visible []string, keep func(c testkit.JSONLConversationExpectation) bool) []string {
	var out []string
	for _, c := range membershipConvsCV() {
		if slices.Contains(visible, testkit.RosterConversationToken(c.ID)) && keep(c) {
			out = append(out, testkit.JSONLConversationRef(c.ID))
		}
	}
	return out
}

// posterConversationsPathCV asks every fixture poster's conversations,
// plus a poster in none and an unknown one: each gets exactly its
// memberships in the visible conversations, ascending bytewise.
func posterConversationsPathCV() readPathCV {
	return readPathCV{name: "poster conversations", run: func(t *testing.T, fx *callerFixtureCV, c callCV) {
		posters := []string{testkit.JSONLAuthorOnlyPoster, testkit.CallerUnknownPosterID}
		for _, conv := range membershipConvsCV() {
			for _, m := range conv.Members {
				if !slices.Contains(posters, m) {
					posters = append(posters, m)
				}
			}
		}
		for _, e := range membershipEntriesCV {
			for _, native := range posters {
				poster := native
				if native != testkit.CallerUnknownPosterID {
					poster = testkit.JSONLPosterID(native)
				}
				what := fmt.Sprintf("%s poster conversations of %s", e.name, poster)
				p, err := e.convs(fx, core.PosterConversationsRequest{PosterID: &poster, K: intPtrMB(pageKCV), Caller: c.decl}, core.GatedVisibility(c.st.d))
				if c.refusedCV(t, what, err, p != nil) {
					continue
				}
				want := visibleMembershipsCV(c.st.tokens, func(conv testkit.JSONLConversationExpectation) bool { return slices.Contains(conv.Members, native) })
				slices.Sort(want)
				var got []string
				for _, r := range p.Results {
					got = append(got, r.Conversation)
				}
				if !slices.Equal(got, want) || p.HasMore || p.MoreBeyondBudget {
					t.Errorf("%s: %v (has_more %v, more_beyond_budget %v), want %v", what, got, p.HasMore, p.MoreBeyondBudget, want)
				}
			}
		}
	}}
}

// conversationMembersPathCV asks every fixture conversation's members,
// plus a nonexistent conversation's: a visible conversation gets exactly
// its current members, ascending bytewise; any other the empty page.
func conversationMembersPathCV() readPathCV {
	return readPathCV{name: "conversation members", run: func(t *testing.T, fx *callerFixtureCV, c callCV) {
		convs := append(membershipConvsCV(), testkit.JSONLConversationExpectation{ID: testkit.NonexistentConversation})
		for _, e := range membershipEntriesCV {
			for _, conv := range convs {
				ref := testkit.JSONLConversationRef(conv.ID)
				what := fmt.Sprintf("%s conversation members of %s", e.name, ref)
				p, err := e.members(fx, core.ConversationMembersRequest{Conversation: &ref, K: intPtrMB(pageKCV), Caller: c.decl}, core.GatedVisibility(c.st.d))
				if c.refusedCV(t, what, err, p != nil) {
					continue
				}
				var want []string
				if conv.ID != testkit.NonexistentConversation && slices.Contains(c.st.tokens, testkit.RosterConversationToken(conv.ID)) {
					for _, m := range conv.Members {
						want = append(want, testkit.JSONLPosterID(m))
					}
				}
				slices.Sort(want)
				var got []string
				for _, r := range p.Results {
					got = append(got, r.PosterID)
				}
				if !slices.Equal(got, want) || p.HasMore || p.MoreBeyondBudget {
					t.Errorf("%s: %v (has_more %v, more_beyond_budget %v), want %v", what, got, p.HasMore, p.MoreBeyondBudget, want)
				}
			}
		}
	}}
}

// annotateSeqCV numbers the annotate rows' tags.
var annotateSeqCV seqCV

type seqCV struct{ n int }

func (s *seqCV) next() int { s.n++; return s.n }

// readPathsCV is the read-path axis.
func readPathsCV() []readPathCV {
	all := func(fx *callerFixtureCV) []string { return testkit.AllRosterTokens() }
	one := func(*callerFixtureCV) []string { return []string{testkit.JSONLTokenChannelOne} }
	chunkQueries := func(fx *callerFixtureCV) []string { return fx.chunkQueries }
	// every: the items of every visible token (browse, and semantic and
	// hybrid over the fixture whose items all have vectors).
	every := func(fx *callerFixtureCV, visible []string, _ string) []int64 { return fx.itemsOfCV(visible...) }
	// byToken: the read of token tok reaches tok's items, if visible.
	byToken := func(fx *callerFixtureCV, visible []string, tok string) []int64 {
		if !slices.Contains(visible, tok) {
			return nil
		}
		return fx.itemsOfCV(tok)
	}
	// visibleConvs: the items of every visible connector conversation,
	// each in its chunk.
	visibleConvs := func(fx *callerFixtureCV, visible []string, _ string) []int64 {
		var toks []string
		for _, tok := range fx.convTokens {
			if slices.Contains(visible, tok) {
				toks = append(toks, tok)
			}
		}
		return fx.itemsOfCV(toks...)
	}
	return []readPathCV{
		queryPathCV("browse", false, coretype.RetrievalModeBrowse, one, every),
		queryPathCV("lexical", false, coretype.RetrievalModeLexical, all, byToken),
		queryPathCV("semantic", false, coretype.RetrievalModeSemantic, one, every),
		queryPathCV("hybrid", false, coretype.RetrievalModeHybrid, one, every),
		queryPathCV("chunk lexical leg", false, coretype.RetrievalModeLexical, chunkQueries,
			func(fx *callerFixtureCV, visible []string, q string) []int64 {
				var toks []string
				for _, tok := range fx.chunkQueryReach[q] {
					if slices.Contains(visible, tok) {
						toks = append(toks, tok)
					}
				}
				return fx.itemsOfCV(toks...)
			}),
		queryPathCV("chunk semantic leg", true, coretype.RetrievalModeSemantic, one, visibleConvs),
		annotatePathCV("annotate by internal ID", func(it coretype.Item) core.ItemRef { return core.ItemRefByID(it.ID) }),
		annotatePathCV("annotate by external ID", func(it coretype.Item) core.ItemRef {
			return core.ItemRefByExternal(string(it.Source), it.ExternalID)
		}),
		posterConversationsPathCV(),
		conversationMembersPathCV(),
		fetchPathCV(false),
		fetchPathCV(true),
	}
}

// ---------------------------------------------------------------------------
// The table
// ---------------------------------------------------------------------------

// TestCallerVisibility_ReadPathTable: deployment state x caller state x
// read path (see the file comment). Rows run in sequence: the states'
// deployments load the admin secret from the test's own secrets file.
func TestCallerVisibility_ReadPathTable(t *testing.T) {
	w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{})
	w.Setenv(t)
	secrets := callerSecretsCV{admin: w.AdminSecret, wrong: testkit.NewWrongSecret(t, w.AdminSecret)}

	withVectors := loadCallerFixtureCV(t, true)
	vectorless := loadCallerFixtureCV(t, false)
	states := withVectors.statesCV(t)
	vectorlessStates := vectorless.statesCV(t)

	// Premise: the roster's admin-only tokens are reachable by admin
	// alone in enforced mode, and its accepted states differ, so a gate
	// that ignored the caller would fail rows.
	for _, st := range states {
		if strings.HasPrefix(st.name, "enforced/") && !st.entry.Admin() {
			for _, tok := range testkit.AdminOnlyTokens() {
				if slices.Contains(st.tokens, tok) {
					t.Fatalf("premise: %s may reach the admin-only token %q", st.name, tok)
				}
			}
		}
	}

	for i, st := range states {
		for _, path := range readPathsCV() {
			fx, s := withVectors, st
			if path.vectorless {
				fx, s = vectorless, vectorlessStates[i]
			}
			t.Run(st.name+"/"+path.name, func(t *testing.T) {
				path.run(t, fx, callCV{st: s, decl: secrets.declareCV(s.entry), secrets: secrets})
			})
		}
	}
}

// TestCallerVisibility_FetchNotFoundIdentity compares complete chains at the
// same numeric IDs, including a real positive-Position token and live successor
// cursors. Config and secrets are test-owned; freshness uses the fixture clock.
func TestCallerVisibility_FetchNotFoundIdentity(t *testing.T) {
	w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{})
	w.Setenv(t)
	for _, e := range fetchEntriesCV {
		t.Run(e.name, func(t *testing.T) {
			present, absent := loadCallerFixtureCV(t, true), loadCallerFixtureCV(t, true)
			tail := present.targetCV(testkit.JSONLTokenChannelOne)
			if absent.targetCV(testkit.JSONLTokenChannelOne).ID != tail.ID {
				t.Fatal("premise: twins assigned different IDs")
			}
			// Reuse fixture text/metadata; enlarge only these test-owned rows to
			// force partial output and keep another ID pending behind the head.
			longText := strings.Repeat(tail.Text, 1+40000/len(tail.Text))
			exec := func(fx *callerFixtureCV, query string, args ...any) {
				t.Helper()
				r, err := fx.h.Store.DB().ExecContext(t.Context(), query, args...)
				if err != nil {
					t.Fatal(err)
				}
				if n, err := r.RowsAffected(); err != nil || n != 1 {
					t.Fatalf("fixture mutation affected %d rows: %v", n, err)
				}
			}
			for _, fx := range []*callerFixtureCV{present, absent} {
				exec(fx, "UPDATE items SET text = ? WHERE id = ?", longText, tail.ID)
			}
			head := tail
			head.ExternalID += "-fetch-head"
			head.Text = longText
			head, err := present.h.Store.InsertItem(t.Context(), head)
			if err != nil {
				t.Fatal(err)
			}
			if exists, err := absent.h.Store.ItemExistsByID(t.Context(), head.ID); err != nil || exists {
				t.Fatalf("premise: requested head has never been inserted in absent twin: exists %v, error %v", exists, err)
			}
			deploy := func(fx *callerFixtureCV) core.Deployment {
				return fx.resolveCV(t, testkit.ConnectorsSingle(fx.h.JSONL.Path), testkit.RosterHumanAllowlisted.Visibility(), fx.h.JSONL.Clock)
			}
			pd, ad := deploy(present), deploy(absent)
			bot := core.DeclareCaller(testkit.RosterBotFresh.Poster)
			ids := []int64{head.ID, tail.ID}
			fresh := core.FetchRequest{IDs: &ids, Caller: bot}
			first, err := e.run(t.Context(), present, fresh, core.GatedVisibility(pd))
			if err != nil || first == nil || !first.HasMore || first.NextCursor == nil || len(first.Messages) != 1 || first.Messages[0].ItemID != head.ID {
				t.Fatalf("premise: visible head did not issue a partial response: %v", err)
			}
			state, err := core.DecodeFetchCursor(*first.NextCursor)
			if err != nil || state.Position <= 0 || !slices.Equal(state.IDs, ids) {
				t.Fatalf("premise: token must retain a positive-Position head and later ID: %v", err)
			}
			continued := core.FetchRequest{Cursor: *first.NextCursor, Caller: bot}
			requests := []core.FetchRequest{fresh, continued}

			// Each chain must classify the head only once, deliver the nonempty
			// tail completely, and retain a real cursor on its first response.
			chain := func(fx *callerFixtureCV, d core.Deployment, req core.FetchRequest) [][]byte {
				t.Helper()
				var out [][]byte
				var joined strings.Builder
				seen := map[string]bool{}
				for {
					p, err := e.run(t.Context(), fx, req, core.GatedVisibility(d))
					if err != nil || p == nil {
						t.Fatalf("fetch chain failed: %v", err)
					}
					var wantMissing []int64
					if len(out) == 0 {
						wantMissing = []int64{head.ID}
						if !p.HasMore || p.NextCursor == nil {
							t.Fatal("premise: identity comparison must include a live successor cursor")
						}
					}
					if !slices.Equal(p.NotFound, wantMissing) || len(p.Changed) != 0 {
						t.Fatal("hidden/absent head was not classified as not_found exactly once")
					}
					for _, m := range p.Messages {
						if m.ItemID != tail.ID {
							t.Fatal("hidden/absent chain delivered a record other than its visible tail")
						}
						joined.WriteString(m.Text)
					}
					wire, err := core.EncodeFetchResponse(p)
					if err != nil {
						t.Fatal(err)
					}
					out = append(out, wire)
					if !p.HasMore {
						if p.NextCursor != nil || joined.String() != longText {
							t.Fatal("chain did not complete with exactly the visible tail's text")
						}
						return out
					}
					if p.NextCursor == nil || seen[*p.NextCursor] || len(out) > len(longText)+len(ids) {
						t.Fatal("fetch chain did not advance")
					}
					seen[*p.NextCursor] = true
					req = core.FetchRequest{Cursor: *p.NextCursor, Caller: req.Caller}
				}
			}
			var want [][][]byte
			for _, req := range requests {
				want = append(want, chain(absent, ad, req))
			}
			compare := func(label string) {
				t.Helper()
				for i, req := range requests {
					got := chain(present, pd, req)
					if !slices.EqualFunc(got, want[i], bytes.Equal) {
						t.Fatalf("%s: request %d differs from never-present twin in response bytes or cursors", label, i)
					}
				}
			}

			// A conversation move removes the original presenter's access. A new
			// presenter allowed into that conversation can resume the same token.
			exec(present, "UPDATE items SET scope = ? WHERE id = ?", testkit.JSONLChannelTwo, head.ID)
			compare("hidden after conversation move")
			human := continued
			human.Caller = core.DeclareCaller(testkit.RosterHumanAllowlisted.Poster)
			p, err := e.run(t.Context(), present, human, core.GatedVisibility(pd))
			if err != nil || p == nil || len(p.Messages) == 0 || p.Messages[0].ItemID != head.ID || p.Messages[0].Scope != testkit.JSONLChannelTwo || p.Messages[0].TextOffset == nil || *p.Messages[0].TextOffset != state.Position || len(p.NotFound) != 0 || len(p.Changed) != 0 {
				t.Fatalf("new presenter could not resume the now-visible head: %v", err)
			}
			// Shortening also violates the saved offset. Neither change may take
			// precedence over invisibility for the original presenter.
			exec(present, "UPDATE items SET text = ? WHERE id = ?", "", head.ID)
			compare("hidden and edited")
			admin := continued
			admin.Caller = core.DeclareCaller(w.AdminSecret.Reveal())
			p, err = e.run(t.Context(), present, admin, core.GatedVisibility(pd))
			if err != nil || p == nil || !slices.Equal(p.Changed, []int64{head.ID}) || len(p.NotFound) != 0 {
				t.Fatalf("admin control did not classify the present edited head as changed: %v", err)
			}
			admin = core.FetchRequest{IDs: &[]int64{head.ID}, Caller: admin.Caller}
			p, err = e.run(t.Context(), present, admin, core.GatedVisibility(pd))
			if err != nil || p == nil || len(p.Messages) != 1 || p.Messages[0].ItemID != head.ID || p.Messages[0].Text != "" || p.Messages[0].Scope != testkit.JSONLChannelTwo || len(p.NotFound) != 0 {
				t.Fatalf("admin control could not read the hidden record: %v", err)
			}
			exec(present, "DELETE FROM items WHERE id = ?", head.ID)
			compare("deleted")
		})
	}
}

// TestCallerVisibility_DeploymentRequired: no call reaches open access by
// leaving the deployment out. The zero Deployment, whether as the gated
// decision or through the deployment options beside an explicit open
// decision, refuses: nothing declared with "caller identity missing",
// and a declaration that an enforced deployment accepts with "caller not
// recognized". An enforced deployment's option beside an explicit open
// decision gives an accepted caller only its own visible set, and beside
// a restricted decision the intersection of the two.
func TestCallerVisibility_DeploymentRequired(t *testing.T) {
	fx := loadCallerFixtureCV(t, true)
	bot := testkit.RosterBotFresh
	enforced := fx.resolveCV(t, testkit.ConnectorsSingle(fx.h.JSONL.Path), bot.Visibility(), fx.h.JSONL.Clock)
	if enforced.Kind != core.DeploymentConnector || enforced.VisibilityConfigMissing || enforced.EnforcementDisabled() {
		t.Fatalf("premise: the bot's deployment resolved to %q, want an enforced connector deployment", enforced.Kind)
	}
	decl := core.DeclareCaller(bot.Poster)
	everyToken := testkit.AllRosterTokens()

	zero := core.Deployment{}
	refusals := func(name string, vis core.Visibility, qopt []core.QueryOption, aopt []core.AnnotateOption) []wayCV {
		return []wayCV{
			{name + "/nothing declared", vis, qopt, aopt, callerStateCV{entry: testkit.RosterNothingDeclared,
				refusal:         &core.AccessRefusalError{Text: core.RefusalCallerIdentityMissing, Kind: core.AccessRefusalCaller},
				annotateRefused: true}},
			{name + "/" + bot.Name, vis, qopt, aopt, callerStateCV{entry: bot,
				refusal:         &core.AccessRefusalError{Text: core.RefusalCallerNotRecognized, Kind: core.AccessRefusalCaller},
				annotateRefused: true}},
		}
	}
	chOne := core.ConversationKey{Source: testkit.JSONLInstance, Scope: testkit.JSONLChannelOne}
	chTwo := core.ConversationKey{Source: testkit.JSONLInstance, Scope: testkit.JSONLChannelTwo}
	var ways []wayCV
	ways = append(ways, refusals("zero Deployment as the gated decision", core.GatedVisibility(zero), nil, nil)...)
	ways = append(ways, refusals("zero Deployment option beside the open decision", testkit.OpenVisibility,
		[]core.QueryOption{core.WithDeployment(zero)}, []core.AnnotateOption{core.WithWriteDeployment(zero)})...)
	ways = append(ways,
		wayCV{"enforced option beside the open decision/" + bot.Name, testkit.OpenVisibility,
			[]core.QueryOption{core.WithDeployment(enforced)}, []core.AnnotateOption{core.WithWriteDeployment(enforced)},
			callerStateCV{entry: bot, tokens: bot.VisibleTokens(), annotateRefused: true}},
		wayCV{"enforced option beside a restricted decision/" + bot.Name, core.RestrictedVisibility([]core.ConversationKey{chTwo, chOne}),
			[]core.QueryOption{core.WithDeployment(enforced)}, []core.AnnotateOption{core.WithWriteDeployment(enforced)},
			callerStateCV{entry: bot, tokens: []string{testkit.JSONLTokenChannelOne}, annotateRefused: true}},
	)
	// Premise: the bot's visible set is a strict part of everything, and
	// the restricted decision admits a conversation it does not see.
	if len(bot.VisibleTokens()) == 0 || len(bot.VisibleTokens()) == len(everyToken) || slices.Contains(bot.VisibleTokens(), testkit.JSONLTokenChannelTwo) {
		t.Fatalf("premise: the bot sees %v of %v", bot.VisibleTokens(), everyToken)
	}

	runWaysCV(t, fx, ways, decl)
}

// TestCallerVisibility_HandBuiltConfig: an enforced deployment whose
// visibility configuration is changed by hand into one the loader never
// produces gives the fresh member bot no more than the rule allows. A
// zero or negative membership_max_age makes no membership fresh: the
// bot sees its grants alone, and with none the restricted-empty decision
// (nothing, never everything). A grant on the reserved legacy Slack
// source's channel one (a reference that does not load) reaches neither
// the legacy-tail item nor anything else.
func TestCallerVisibility_HandBuiltConfig(t *testing.T) {
	fx := loadCallerFixtureCV(t, true)
	bot := testkit.RosterBotFresh
	base := fx.resolveCV(t, testkit.ConnectorsSingle(fx.h.JSONL.Path), bot.Visibility(), fx.h.JSONL.Clock)
	if base.Kind != core.DeploymentConnector || base.VisibilityConfigMissing || base.EnforcementDisabled() || base.Config.Visibility.MembershipMaxAge <= 0 {
		t.Fatalf("premise: the bot's deployment resolved to %q (membership_max_age %v), want an enforced connector deployment with a positive maximum age",
			base.Kind, base.Config.Visibility.MembershipMaxAge)
	}
	// Premise: the bot's own set is its fresh memberships, so a row
	// seeing less proves the membership was dropped.
	if len(bot.VisibleTokens()) == 0 || slices.Contains(bot.VisibleTokens(), testkit.JSONLTokenChannelTwo) || slices.Contains(bot.VisibleTokens(), testkit.JSONLTokenLegacyTail) {
		t.Fatalf("premise: the bot sees %v", bot.VisibleTokens())
	}
	// handBuilt is base with membership_max_age maxAge and the bot's
	// grants entry exactly grants.
	handBuilt := func(maxAge time.Duration, grants ...string) core.Deployment {
		d := base
		d.Config.Visibility.MembershipMaxAge = maxAge
		d.Config.Visibility.Grants = map[string][]string{}
		if len(grants) > 0 {
			d.Config.Visibility.Grants[bot.Poster] = grants
		}
		return d
	}
	legacyChannelOne := ident.ReservedInstanceName + ident.Separator + testkit.JSONLChannelOne
	if _, err := ident.ParseConversationRef(legacyChannelOne); err == nil {
		t.Fatalf("premise: the legacy Slack source's reference parses")
	}
	cases := []struct {
		name   string
		d      core.Deployment
		tokens []string
	}{
		{"zero membership_max_age", handBuilt(0), nil},
		{"negative membership_max_age", handBuilt(-time.Minute), nil},
		{"zero membership_max_age with a grant on channel two",
			handBuilt(0, testkit.JSONLConversationRef(testkit.JSONLChannelTwo)), []string{testkit.JSONLTokenChannelTwo}},
		{"grant on the legacy Slack source's channel one",
			handBuilt(base.Config.Visibility.MembershipMaxAge, legacyChannelOne), bot.VisibleTokens()},
	}
	var ways []wayCV
	for _, tc := range cases {
		ways = append(ways, wayCV{tc.name + "/" + bot.Name, core.GatedVisibility(tc.d), nil, nil, callerStateCV{entry: bot, tokens: tc.tokens, annotateRefused: true}})
	}
	runWaysCV(t, fx, ways, core.DeclareCaller(bot.Poster))
}

// wayCV is one way of calling the entry points: the decision passed, the
// deployment options beside it, and the state whose outcome it must get.
type wayCV struct {
	name  string
	vis   core.Visibility
	qopt  []core.QueryOption
	aopt  []core.AnnotateOption
	state callerStateCV
}

// runWaysCV runs a browse on each query entry point and an annotate of
// every token's target on each annotate entry point, per way: a state
// that declares a poster declares decl, and each call gets exactly the
// state's refusal or the items of its tokens (an annotate of a state
// whose annotate is admin only, the admin-only refusal).
func runWaysCV(t *testing.T, fx *callerFixtureCV, ways []wayCV, decl core.CallerDeclaration) {
	t.Helper()
	for _, w := range ways {
		c := callCV{st: w.state, decl: core.CallerDeclaration{}}
		if w.state.entry.Declares == testkit.RosterDeclaresPoster {
			c.decl = decl
		}
		for _, e := range pageEntriesCV {
			t.Run(w.name+"/"+e.name, func(t *testing.T) {
				f, err := core.NewFilter(core.FilterSpec{})
				if err != nil {
					t.Fatalf("NewFilter: %v", err)
				}
				req := core.PageRequest{Filter: f, K: pageKCV, KHasValue: true, Mode: coretype.RetrievalModeBrowse, Caller: c.decl}
				p, err := e.page(fx, req, w.vis, w.qopt...)
				if c.refusedCV(t, e.name, err, p != nil) {
					return
				}
				fx.assertIDsCV(t, e.name, pageIDsCV(p), fx.itemsOfCV(w.state.tokens...))
			})
		}
		for _, e := range annotateEntriesCV {
			t.Run(w.name+"/"+e.name, func(t *testing.T) {
				for _, tok := range testkit.AllRosterTokens() {
					tg := fx.targetCV(tok)
					tag := fmt.Sprintf("caller-visibility-required-%d", annotateSeqCV.next())
					before := annotationRowsV(t, fx.h.Store)
					res, err := e.run(fx, core.AnnotateRequest{Ref: core.ItemRefByID(tg.ID), Tags: []string{tag}, Caller: c.decl}, w.vis, w.aopt...)
					if w.state.annotateRefused {
						c.adminOnlyRefusedCV(t, e.name+" of the "+tok+" item", err, res, before, annotationRowsV(t, fx.h.Store))
						continue
					}
					var notFound bool
					if w.state.refusal == nil && errors.Is(err, core.ErrItemNotFound) {
						notFound, err = true, nil
					}
					what := e.name + " of the " + tok + " item"
					if c.refusedCV(t, what, err, res.ItemID != 0) {
						continue
					}
					if visible := slices.Contains(w.state.tokens, tok); visible == notFound || (visible && res.ItemID != tg.ID) {
						t.Errorf("%s: result %+v, not found %v; want visible %v", what, res, notFound, visible)
					}
				}
			})
		}
	}
}
