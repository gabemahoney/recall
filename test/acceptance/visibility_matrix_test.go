package acceptance

// The hermetic visibility matrix: a JSONL-only connector deployment
// with no network, served by the real `recall serve` and read through
// the real CLI and MCP, over every message read path, the membership
// reads and the status rows and counts. Every deployment comes from the testkit
// matrix harness (testkit/visibility_matrix_harness.go); expected
// visibility comes from the testkit caller roster (testkit/
// caller_roster.go), computed from fixture constants, never from recall
// output.
//
// The read paths: browse, lexical (its chunk leg, which matches any
// token, and its item leg, which needs every token, so each
// conversation's and each admin-only item population's token is read on
// its own), semantic, hybrid, both
// chunk legs (the chunk envelopes of lexical, semantic and hybrid),
// pagination and cursor replay, browse total_matching, annotate by
// internal and by external ID, and the error texts. Each read runs on
// both surfaces as its own subtest (.../<mode>/cli, .../<mode>/mcp).
// The membership reads (`recall poster conversations`, `recall
// conversation members` and their tools) and the status rows join as
// two more legs of the same rows, with expectations from testkit's
// membership expectations (testkit/membership_expectations.go) and the
// roster.
// Fetch has opt-in roster, mode/config and mutation rows below: actual partial
// cursors are replayed by current callers, with same-ID byte equality against a
// never-present twin and deletion, and no query/invocation logging side effects.
//
// Groups, by top-level test:
//
//   - TestVisibilityMatrix_Roster (one deployment per
//     testkit.MatrixRosterGroups group of CallerRoster and
//     CallerRosterNotRecognized, query log on): per roster entry, under
//     a subtest named for its bullet:
//   - AC1 a bot sees only its member conversations; the DM is visible
//     to its two members only (the human's row, and a DM-scoped read
//     by admin and every accepted caller of the group: its members and
//     admin reach it, the rest get an empty page); grants and denies
//     apply; AC4 stale
//     membership and never-snapshotted, unscoped, legacy and
//     corpus-source items are admin-only (with admin still seeing
//     everything on the stale deployment); admin sees everything; a
//     zero-visible caller gets empty results in every leg. Every
//     accepted read is a pagination walk (no duplicate constituent, no
//     empty trailing page, has_more only before the last page) that
//     returns exactly the caller's visible
//     items; browse total_matching counts them; a budget of exactly
//     the visible count ends with more_beyond_budget false, where
//     admin's larger count proves invisible matches would change each
//     value. Annotate is admin only: admin's annotate by both
//     forms writes; every other accepted caller gets exactly "admin
//     caller required" on both surfaces, the same bytes for an item it
//     sees, one it does not and a nonexistent reference, and nothing is
//     written. Membership reads: every fixture poster's conversations
//     and every conversation's members (the never-snapshotted one
//     included) are exactly the caller's scope (admin: every current
//     membership; a bot: only the overlap with its visible set, so a DM
//     member's conversations asked by a third bot omit the DM), with the
//     names, kinds and flags as loaded; poster conversations walk at k=1
//     on alternating surfaces with has_more never counting an invisible
//     entry, and a budget of exactly the visible count ends with
//     more_beyond_budget false; a conversation the caller cannot see
//     gives a members page byte-identical, on both surfaces, to a
//     nonexistent conversation's (its output logged for bot one).
//     Status rows: the caller block's state, poster and
//     visible-conversation count, equal to the row count, with the
//     zero-visible warning exactly at 0; rows exactly the visible
//     conversations (admin: every included one), each row's stored
//     count that conversation's own items, lag on admin's rows only, the
//     same block and rows on CLI, raw HTTP and raw stdio (both MCP forms).
//     The instance is bound through core before serve starts: only admin
//     gets its Tenant key/value or CLI table. After the other reads finish,
//     each group repeats its status rows in disabled mode, keeping the same
//     roster identities and visibility fixtures. Other JSONL tests stay unbound.
//   - Undeclared, unknown, malformed, unconfigured-instance, gone,
//     bot-flag-unknown and non-allowlisted human callers, and a grant
//     to an unknown or gone poster, get their fixed text on every
//     mode and on an admin-issued cursor, and "admin caller required"
//     on annotate, on both surfaces: the CLI prints nothing on stdout
//     and exactly "recall: <text>" on stderr, MCP one text block <text>, so the
//     two match apart from the prefix and carry no request_id line or
//     declared value. Both membership reads, fresh and continuing an
//     admin-issued cursor, get the same; their status shows no row and a
//     caller block of state missing or not_recognized. A wrong admin
//     secret is byte-identical, outcome for outcome, to an unknown
//     poster ID.
//   - After the rows, no declaration and no secret appears in
//     query_log, invocation_log or the serve log.
//   - TestVisibilityMatrix_Scenario: AC1 a member finds its
//     conversation's token while a non-member gets an empty page,
//     byte-identical (apart from request_id) to a nonexistent
//     conversation's (scoped, every mode) or to an unmatched token's
//     (unscoped lexical); AC2 a join exposes older history and a leave
//     removes access on the next query; AC3 a rename A->B, B->A and
//     A->B->A in one append changes no access; a bot reported gone is
//     refused on the next query. At each step bot one's membership
//     reads and status rows follow its member sets: the join adds
//     channel two, the leave removes channel one (admin then lists
//     channel one's remaining members), a rename changes only bot one's
//     name in its member entries, and the gone bot's membership reads
//     are refused while admin lists it gone.
//   - TestVisibilityMatrix_CursorReplay: a cursor issued to one caller
//     on either surface and replayed by another on either surface
//     returns only the presenter's visible results, membership cursors
//     included; a cursor issued by one operation (query, poster list,
//     poster lookup) is rejected by every other (the membership reads'
//     binding is cross_surface_cursor_test.go's).
//   - TestVisibilityMatrix_AC5_MissingVisibilityYAML (query log on):
//     visibility.yaml deleted and serve restarted: non-admin reads and
//     membership reads are refused with "visibility config missing",
//     and non-admin annotate with "admin caller required"; admin reads,
//     annotate and membership reads, poster reads and status keep
//     working. Before and after the restart, a gone-bot refusal and a "visibility
//     config missing" refusal each write one refused query_log row per
//     surface; TestVisibilityMatrix_RefusedQueryLogRows_LogOff shows
//     neither writes one while the query log is off.
//   - TestVisibilityMatrix_InvalidConfig: an invalid visibility.yaml,
//     an invalid connectors.yaml, an invalid pair and a missing
//     connectors.yaml over instance data each stop serve from starting
//     (non-zero exit, output naming the file); CLI message reads and
//     membership reads fail byte-identically for every caller (admin,
//     an accepted bot, nothing declared, an unknown poster ID, the
//     wrong secret), and so does CLI annotate, admin only: with
//     the config error for admin and "admin caller required" for every
//     other caller; CLI poster reads and status keep working.
//   - TestVisibilityMatrix_ColonRecord: a JSONL record whose
//     conversation ID or message ID contains ':' is refused as
//     malformed with its line in status, and its content is reachable
//     by no caller, admin included.
//
//   - TestVisibilityMatrix_DisabledMode_MembershipReads: with enforce:
//     false, every caller (admin, a bot, nothing declared, an unknown
//     ID, a gone bot) reads every membership on both surfaces.
//
// Not covered here: the in-process read path x caller state table
// (internal/core), status shapes per tier, wrong-secret status bytes,
// status under config problems
// (cross_surface_status_test.go), membership parity and paging
// (poster_surface_parity_test.go), the
// query_log rows of "caller identity missing" and of a wrong secret and
// request_id placement (refusal_request_id_placement_test.go), and the
// config refusal texts themselves (connector_config_refusal_test.go).
//
// Every top-level test runs in parallel and owns its deployments;
// read-only rows share a deployment, mutating scenarios own one, and
// every wait is the harness's bounded status polling. Deadlines are set
// where the work runs, after any wait for a parallel slot, never in a
// parent for its parallel subtests (matrixContext).

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

const (
	// matrixTimeout bounds the matrix work a test or subtest runs on one
	// context (matrixContext).
	matrixTimeout = 6 * time.Minute

	// matrixPageK is the page size of every pagination walk: small
	// enough that the larger visible sets span several pages.
	matrixPageK = 4

	// matrixIssueK is the page size of a cursor issued for replay.
	matrixIssueK = 2

	// matrixSinglePageK is a page size that holds every result of the
	// fixture in one page.
	matrixSinglePageK = 100

	// matrixNonexistentIDOffset is added to the largest prepared item ID
	// for an internal ID no item has.
	matrixNonexistentIDOffset = 1_000_000
)

// matrixSurfaces are the two surfaces, in subtest order.
var matrixSurfaces = []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP}

// Fetch rows use their own deployments: the long-body overlay never changes
// the query matrix's inputs or expected values.
func matrixFetchItems(d *testkit.MatrixDeployment) map[int64]coretype.Item {
	out := map[int64]coretype.Item{}
	for _, it := range d.Items {
		out[it.ID] = it
	}
	for _, items := range d.AdminOnly {
		for _, it := range items {
			out[it.ID] = it
		}
	}
	return out
}

func matrixFetchIDs(d *testkit.MatrixDeployment, heads []int64) []int64 {
	ids := slices.Sorted(maps.Keys(matrixFetchItems(d)))
	return append(slices.Clone(heads), slices.DeleteFunc(ids, func(id int64) bool { return slices.Contains(heads, id) })...)
}

func requireMatrixFetch(t *testing.T, r testkit.FetchResult) *core.FetchResponse {
	t.Helper()
	if r.Rejected() || r.Page == nil {
		t.Fatalf("expected accepted fetch: %s", r)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(r.Output, &fields); err != nil {
		t.Fatal("fetch JSON does not decode")
	}
	if _, ok := fields["request_id"]; ok {
		t.Error("fetch carries request_id")
	}
	if _, ok := fields["results"]; ok {
		t.Error("fetch carries query results")
	}
	return r.Page
}

func assertMatrixFetchRefusal(t *testing.T, r testkit.FetchResult, text string) {
	t.Helper()
	want := text
	if r.Surface == testkit.StatusSurfaceCLI {
		want = "recall: " + text + "\n"
	}
	wrongShape := r.Surface == testkit.StatusSurfaceCLI && r.ExitCode != 1 || r.Surface == testkit.StatusSurfaceMCP && !r.IsError
	if !r.Rejected() || wrongShape || r.Page != nil || len(r.Output) != 0 || r.ErrText != want {
		t.Errorf("%s: caller refusal differs from fixed empty-result contract", r.Surface)
	}
}

// The cursor is actually issued by a surface; only its state is inspected here.
// The exhaustive closed wire-field audit remains in the core tests.
func matrixFetchCursor(t *testing.T, r testkit.FetchResult, pending []int64) *core.FetchCursor {
	t.Helper()
	p := requireMatrixFetch(t, r)
	c, err := core.DecodeFetchCursor(r.NextCursor())
	if err != nil || !p.HasMore || c == nil || c.Position <= 0 || !slices.Equal(c.IDs, pending) {
		t.Fatal("fetch did not issue a positive-position cursor with the pending IDs")
	}
	raw, err := base64.RawURLEncoding.DecodeString(r.NextCursor())
	if err != nil || len(raw) < 2 {
		t.Fatal("issued cursor has no wire payload")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw[1:], &fields); err != nil {
		t.Fatal("issued cursor payload is not JSON")
	}
	keys := slices.Sorted(maps.Keys(fields))
	if !slices.Equal(keys, []string{"Digest", "IDs", "Op", "Position"}) {
		t.Error("issued fetch cursor has unexpected payload fields")
	}
	return c
}

// Verify the supplied first page and each continuation against stored fixture
// values and roster access. req, ids and position describe the supplied page,
// including the suffix expected when starting from an admin-issued cursor.
func matrixFetchWalk(t *testing.T, d *testkit.MatrixDeployment, surface string, req testkit.FetchRequest, first testkit.FetchResult, ids []int64, position int, visible map[int64]bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), matrixTimeout)
	defer cancel()
	items := matrixFetchItems(d)
	texts := map[int64]string{}
	var found, missing []int64
	for _, id := range ids {
		if visible[id] {
			found = append(found, id)
		} else {
			missing = append(missing, id)
		}
	}
	var gotFound, gotMissing []int64
	r := first
	for {
		if ctx.Err() != nil {
			t.Fatal("fetch chain did not finish before its deadline")
		}
		p := requireMatrixFetch(t, r)
		if len(p.Changed) != 0 {
			t.Fatal("unchanged matrix fixture classified as changed")
		}
		gotMissing = append(gotMissing, p.NotFound...)
		for _, m := range p.Messages {
			it, ok := items[m.ItemID]
			if !ok || !visible[m.ItemID] {
				t.Fatal("fetch returned an invisible or unrequested item")
			}
			if !slices.Contains(found, m.ItemID) {
				t.Fatal("fetch returned an unrequested item")
			}
			if _, seen := texts[m.ItemID]; !seen {
				gotFound = append(gotFound, m.ItemID)
			}
			start := 0
			if len(ids) > 0 && m.ItemID == ids[0] {
				start = position
			}
			if m.TextOffset != nil && (*m.TextOffset != start+utf8.RuneCountInString(texts[m.ItemID]) || m.TextFullLength == nil || *m.TextFullLength != utf8.RuneCountInString(it.Text)) {
				t.Fatal("fetch Piece offset/full length differs from fixture")
			}
			texts[m.ItemID] += m.Text
		}
		if !p.HasMore {
			if r.NextCursor() != "" {
				t.Fatal("terminal fetch has cursor")
			}
			break
		}
		if r.NextCursor() == "" || r.NextCursor() == req.Cursor || len(p.Messages)+len(p.NotFound) == 0 {
			t.Fatal("fetch chain made no progress")
		}
		req = testkit.FetchRequest{Cursor: r.NextCursor(), Caller: req.Caller}
		r = d.FetchOn(t, ctx, surface, req)
	}
	if !slices.Equal(gotFound, found) || !slices.Equal(gotMissing, missing) {
		t.Error("fetch classifications/order differ from the roster")
	}
	for _, id := range found {
		want := []rune(items[id].Text)
		if id == ids[0] {
			want = want[position:]
		}
		if texts[id] != string(want) {
			t.Errorf("fetch body for item %d differs from the fixture suffix", id)
		}
	}
}

func assertFetchLogsUnchanged(t *testing.T, d *testkit.MatrixDeployment, before fetchLogState, inv int) {
	t.Helper()
	if !reflect.DeepEqual(fetchLogs(t, d.StateDir), before) {
		t.Error("fetch changed query log tables")
	}
	if invocationRows(t, t.Context(), d.StateDir) != inv {
		t.Error("fetch success/caller/cursor refusal wrote invocation_log")
	}
}

// Every roster state reads fresh and presents an admin's actual partial cursor
// on both surfaces, including stale/admin-only/zero-visible populations.
func TestVisibilityMatrix_FetchRoster(t *testing.T) {
	t.Parallel()
	roster := append(slices.Clone(testkit.CallerRoster), testkit.CallerRosterNotRecognized...)
	for _, rg := range testkit.MatrixRosterGroups(roster) {
		t.Run(rg.Name, func(t *testing.T) {
			t.Parallel()
			opts := rg.Options()
			opts.NoStart, opts.QueryLog = true, true
			d := testkit.StartVisibilityMatrix(t, opts)
			heads := d.PrepareFetch(t)
			d.Start(t)
			ids := matrixFetchIDs(d, heads)
			before, inv := fetchLogs(t, d.StateDir), invocationRows(t, t.Context(), d.StateDir)
			issued := d.FetchOn(t, t.Context(), testkit.StatusSurfaceCLI, testkit.FetchRequest{IDs: &ids, Caller: d.Admin()})
			cursor := matrixFetchCursor(t, issued, ids)
			entries := slices.Clone(rg.Entries)
			if !slices.ContainsFunc(entries, func(e testkit.CallerRosterEntry) bool { return e.Admin() }) {
				entries = append(entries, testkit.RosterAdmin)
			}
			for _, e := range entries {
				t.Run(matrixBullet(e, rg.Membership)+"/"+e.Name, func(t *testing.T) {
					for _, surface := range matrixSurfaces {
						t.Run(surface, func(t *testing.T) {
							for _, continued := range []bool{false, true} {
								req := testkit.FetchRequest{IDs: &ids, Caller: d.Caller(e)}
								pos := 0
								if continued {
									req.IDs, req.Cursor, pos = nil, issued.NextCursor(), cursor.Position
								}
								if e.Refusal != "" {
									assertMatrixFetchRefusal(t, d.FetchOn(t, t.Context(), surface, req), e.Refusal)
								} else {
									first := d.FetchOn(t, t.Context(), surface, req)
									matrixFetchWalk(t, d, surface, req, first, ids, pos, matrixVisibleItems(d, e))
								}
							}
						})
					}
				})
			}
			assertFetchLogsUnchanged(t, d, before, inv)
		})
	}
}

// Same numeric ID and same positive-position token under hidden, edited-hidden,
// deleted and physically absent storage, with a visible long successor.
func TestVisibilityMatrix_FetchMutations(t *testing.T) {
	t.Parallel()
	for _, mutation := range []string{"hide", "delete", "edit"} {
		t.Run(mutation, func(t *testing.T) {
			t.Parallel()
			d := testkit.StartVisibilityMatrix(t, testkit.MatrixOptions{NoStart: true, QueryLog: true})
			heads := d.PrepareFetch(t)
			d.Start(t)
			ids := []int64{heads[0], heads[1], d.ConversationItems(testkit.JSONLChannelTwo)[1].ID}
			var absent *testkit.MatrixDeployment
			if mutation == "hide" {
				absent = testkit.StartVisibilityMatrix(t, testkit.MatrixOptions{NoStart: true, QueryLog: true})
				if twinHeads := absent.PrepareFetch(t); !slices.Equal(twinHeads, heads) {
					t.Fatal("matrix twin IDs differ")
				}
				absent.Start(t)
				ids[0] = d.AddFetchHead(t, matrixContext(t))
				s, err := store.Open(absent.StateDir)
				if err != nil {
					t.Fatal(err)
				}
				exists, err := s.ItemExistsByID(t.Context(), ids[0])
				s.Close()
				if err != nil || exists {
					t.Fatal("absent twin has held the new head ID")
				}
			}
			before, inv := fetchLogs(t, d.StateDir), invocationRows(t, t.Context(), d.StateDir)
			issuer := d.Admin()
			if mutation == "hide" {
				issuer = d.Caller(testkit.RosterBotFresh)
			}
			issued := d.FetchOn(t, t.Context(), testkit.StatusSurfaceMCP, testkit.FetchRequest{IDs: &ids, Caller: issuer})
			matrixFetchCursor(t, issued, ids)
			if len(issued.Page.Messages) != 1 || issued.Page.Messages[0].Text == "" {
				t.Fatal("mutation premise lacks a real Piece")
			}
			newText := testkit.FetchSurfaceLongText() + testkit.JSONLTextEditedFinal
			caller := d.Admin()
			if mutation == "hide" {
				// The bot initially sees the head, then loses it through a real
				// membership cycle, while channel two remains a positive control.
				d.AppendScript(t, matrixContext(t), testkit.JSONLScriptJoin, testkit.JSONLScriptLeave)
				absent.AppendScript(t, matrixContext(t), testkit.JSONLScriptJoin, testkit.JSONLScriptLeave)
				caller = d.Caller(testkit.RosterBotFresh)
			}
			var hiddenFresh, hiddenContinued map[string]testkit.FetchResult
			read := func(req testkit.FetchRequest) map[string]testkit.FetchResult {
				rs := map[string]testkit.FetchResult{}
				for _, s := range matrixSurfaces {
					rs[s] = d.FetchOn(t, t.Context(), s, req)
					requireMatrixFetch(t, rs[s])
				}
				if err := testkit.CheckFetchEquivalence(rs); err != nil {
					t.Fatal(err)
				}
				return rs
			}
			fresh := testkit.FetchRequest{IDs: &ids, Caller: caller}
			cont := testkit.FetchRequest{Cursor: issued.NextCursor(), Caller: caller}
			if mutation == "hide" {
				// Admin still sees the exact same ID while the bot gets not_found.
				admin := d.FetchOn(t, t.Context(), testkit.StatusSurfaceCLI, testkit.FetchRequest{IDs: &ids, Caller: d.Admin()})
				if requireMatrixFetch(t, admin).Messages[0].ItemID != ids[0] {
					t.Fatal("hidden-present admin control missing")
				}
				hiddenFresh, hiddenContinued = read(fresh), read(cont)
				for _, rs := range []map[string]testkit.FetchResult{hiddenFresh, hiddenContinued} {
					for _, r := range rs {
						if !slices.Equal(r.Page.NotFound, ids[:1]) || len(r.Page.Changed) != 0 || len(r.Page.Messages) == 0 || r.Page.Messages[0].ItemID != ids[1] || !r.Page.HasMore || r.NextCursor() == "" {
							t.Fatal("hidden comparison lacks visible records/live successor cursor")
						}
					}
				}
				absentBefore, absentInv := fetchLogs(t, absent.StateDir), invocationRows(t, t.Context(), absent.StateDir)
				for _, pair := range []struct {
					req  testkit.FetchRequest
					want map[string]testkit.FetchResult
				}{{fresh, hiddenFresh}, {cont, hiddenContinued}} {
					for _, surface := range matrixSurfaces {
						r := absent.FetchOn(t, t.Context(), surface, pair.req)
						requireMatrixFetch(t, r)
						if !bytes.Equal(r.Output, pair.want[surface].Output) {
							t.Error("hidden/never-present responses differ, including live cursor")
						}
					}
				}
				assertFetchLogsUnchanged(t, absent, absentBefore, absentInv)
			}
			if mutation == "delete" {
				d.MutateFetch(t, matrixContext(t), ids[0], nil)
			} else {
				d.MutateFetch(t, matrixContext(t), ids[0], &newText)
			}
			for _, surface := range matrixSurfaces {
				r := d.FetchOn(t, t.Context(), surface, cont)
				p := requireMatrixFetch(t, r)
				if mutation == "edit" {
					if !slices.Equal(p.Changed, ids[:1]) || len(p.NotFound) != 0 {
						t.Fatal("visible edited head was not changed")
					}
				} else if !slices.Equal(p.NotFound, ids[:1]) || len(p.Changed) != 0 {
					t.Fatal("hidden/deleted head was not not_found")
				}
				for _, m := range p.Messages {
					if m.ItemID == ids[0] {
						t.Fatal("old chain returned a new-version Piece")
					}
				}
				// The returned successor prefix and its actual continuation finish
				// the later pending IDs without returning another head Piece.
				visible := itemIDs(d.ConversationItems(testkit.JSONLChannelTwo)...)
				if r.NextCursor() == "" {
					t.Fatal("mutation response has no live successor")
				}
				c := matrixFetchCursor(t, r, ids[1:])
				want := []rune(matrixFetchItems(d)[ids[1]].Text)
				if len(p.Messages) != 1 || p.Messages[0].ItemID != ids[1] || p.Messages[0].Text != string(want[:c.Position]) {
					t.Fatal("mutation successor prefix differs from the fixture")
				}
				suffix := testkit.FetchRequest{Cursor: r.NextCursor(), Caller: caller}
				first := d.FetchOn(t, t.Context(), surface, suffix)
				matrixFetchWalk(t, d, surface, suffix, first, c.IDs, c.Position, visible)
				if mutation == "hide" && !bytes.Equal(r.Output, hiddenContinued[surface].Output) {
					t.Error("hidden-plus-edited continuation differs, including cursor")
				}
				if mutation == "hide" {
					if edited := d.FetchOn(t, t.Context(), surface, fresh); !bytes.Equal(edited.Output, hiddenFresh[surface].Output) {
						t.Error("hidden-plus-edited fresh bytes differ")
					}
				}
				if mutation == "edit" {
					one := ids[:1]
					req := testkit.FetchRequest{IDs: &one, Caller: caller}
					first := d.FetchOn(t, t.Context(), surface, req)
					matrixFetchWalk(t, d, surface, req, first, one, 0, itemIDs(matrixFetchItems(d)[ids[0]]))
				}
			}
			if mutation == "hide" {
				// Deletion propagates to physical absence. Reuse the exact ID and
				// issuer's token; both complete response bytes must stay identical.
				d.MutateFetch(t, matrixContext(t), ids[0], nil)
				for _, pair := range []struct {
					req  testkit.FetchRequest
					want map[string]testkit.FetchResult
				}{{fresh, hiddenFresh}, {cont, hiddenContinued}} {
					for s, r := range read(pair.req) {
						if !bytes.Equal(r.Output, pair.want[s].Output) {
							t.Error("hidden/deleted/absent fetch bytes differ, including cursor")
						}
					}
				}
			}
			assertFetchLogsUnchanged(t, d, before, inv)
		})
	}
}

func TestVisibilityMatrix_FetchModes(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"open", "disabled", "missing_visibility"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			var d *testkit.MatrixDeployment
			var ids []int64
			if mode == "open" {
				d, ids = testkit.StartOpenFetchMatrix(t)
			} else {
				d = testkit.StartVisibilityMatrix(t, testkit.MatrixOptions{NoStart: true, QueryLog: true})
				heads := d.PrepareFetch(t)
				ids = matrixFetchIDs(d, heads)
				if mode == "disabled" {
					d.SetVisibility(t, testkit.VisibilityDisabled())
				}
				d.Start(t)
			}
			issued := d.FetchOn(t, t.Context(), testkit.StatusSurfaceCLI, testkit.FetchRequest{IDs: &ids, Caller: d.Admin()})
			c := matrixFetchCursor(t, issued, ids)
			if mode == "missing_visibility" {
				restartWithoutVisibility(t, d)
			}
			before, inv := fetchLogs(t, d.StateDir), invocationRows(t, t.Context(), d.StateDir)
			all := itemIDs(slices.Collect(maps.Values(matrixFetchItems(d)))...)
			var baseline []byte
			for _, e := range []testkit.CallerRosterEntry{testkit.RosterAdmin, testkit.RosterBotFresh, testkit.RosterNothingDeclared, testkit.RosterUnknownPoster, rosterEntryDeclaring(t, testkit.RosterDeclaresWrongSecret)} {
				for _, surface := range matrixSurfaces {
					for _, continued := range []bool{false, true} {
						req := testkit.FetchRequest{IDs: &ids, Caller: d.Caller(e)}
						pos := 0
						if continued {
							req.IDs, req.Cursor, pos = nil, issued.NextCursor(), c.Position
						}
						r := d.FetchOn(t, t.Context(), surface, req)
						if mode == "missing_visibility" && !e.Admin() {
							assertMatrixFetchRefusal(t, r, core.RefusalVisibilityConfigMissing)
							continue
						}
						requireMatrixFetch(t, r)
						warn := ""
						if mode == "disabled" && surface == testkit.StatusSurfaceCLI {
							warn = testkit.PosterDisabledModeWarning + "\n"
						}
						if r.ErrText != warn {
							t.Error("fetch mode warning differs from the exact contract")
						}
						if !continued {
							if baseline == nil {
								baseline = r.Output
							} else if !bytes.Equal(baseline, r.Output) {
								t.Error("unrestricted fetch stdout changes with caller/surface")
							}
						}
						matrixFetchWalk(t, d, surface, req, r, ids, pos, all)
					}
				}
			}
			assertFetchLogsUnchanged(t, d, before, inv)
		})
	}
}

// These CLI config checks deliberately start no served subprocess. Each cursor
// is first issued by a real CLI fetch, before the deployment is made invalid.
func TestVisibilityMatrix_FetchInvalidConfig(t *testing.T) {
	t.Parallel()
	for _, variant := range []string{"visibility", "connectors", "pair", "missing_connectors"} {
		t.Run(variant, func(t *testing.T) {
			t.Parallel()
			d := testkit.StartVisibilityMatrix(t, testkit.MatrixOptions{NoStart: true, QueryLog: true})
			ids := d.PrepareFetch(t)
			issued := d.FetchOn(t, t.Context(), testkit.StatusSurfaceCLI, testkit.FetchRequest{IDs: &ids, Caller: d.Admin()})
			matrixFetchCursor(t, issued, ids)
			var files, planted []string
			switch variant {
			case "visibility":
				f := testkit.VisibilityInvalidUnknownKey()
				d.SetVisibility(t, f)
				files, planted = []string{config.VisibilityConfigPath(d.StateDir)}, f.Planted
			case "connectors":
				f := testkit.ConnectorsInvalidUnknownKey()
				d.SetConnectors(t, f)
				files, planted = []string{config.ConnectorsConfigPath(d.StateDir)}, f.Planted
			case "pair":
				f := testkit.ConfigPairCycleOverMaxAge()
				f.Write(t, d.StateDir)
				files, planted = []string{config.ConnectorsConfigPath(d.StateDir), config.VisibilityConfigPath(d.StateDir)}, f.Planted
			case "missing_connectors":
				d.SetConnectors(t, testkit.ConnectorsAbsent())
				files = []string{config.ConnectorsConfigPath(d.StateDir)}
			}
			before, inv := fetchLogs(t, d.StateDir), invocationRows(t, t.Context(), d.StateDir)
			var first string
			for _, e := range []testkit.CallerRosterEntry{testkit.RosterAdmin, testkit.RosterBotFresh, testkit.RosterNothingDeclared, testkit.RosterUnknownPoster, rosterEntryDeclaring(t, testkit.RosterDeclaresWrongSecret)} {
				for _, req := range []testkit.FetchRequest{{IDs: &ids, Caller: d.Caller(e)}, {Cursor: issued.NextCursor(), Caller: d.Caller(e)}} {
					r := d.FetchOn(t, t.Context(), testkit.StatusSurfaceCLI, req)
					if !r.Rejected() || r.ExitCode != 1 || len(r.Output) != 0 || r.Page != nil {
						t.Error("invalid-config fetch was not an empty-output refusal")
					}
					testkit.AssertNoSecrets(t, "fetch config refusal", []byte(r.ErrText), d.Secrets.AdminSecret, d.WrongSecretValue())
					for _, f := range files {
						if !strings.Contains(r.ErrText, f) {
							t.Error("config refusal does not name its file")
						}
					}
					for _, p := range planted {
						if strings.Contains(r.ErrText, p) {
							t.Error("config refusal echoes a planted value")
						}
					}
					if first == "" {
						first = r.ErrText
					} else if r.ErrText != first {
						t.Error("config refusal changed with caller/fresh-versus-continued request")
					}
				}
			}
			assertFetchLogsUnchanged(t, d, before, inv)
		})
	}
}

// matrixReplayModes are the modes whose admin-issued cursor a refused
// caller presents: a browse cursor, and a hybrid one for the ranked
// legs. The caller gate runs before a cursor is decoded, so the other
// ranked modes take the same path.
var matrixReplayModes = []coretype.RetrievalMode{coretype.RetrievalModeBrowse, coretype.RetrievalModeHybrid}

// bullets, as subtest names of the roster rows.
const (
	bulletAC1         = "AC1_bot_sees_only_its_member_conversations"
	bulletDM          = "DM_visible_to_its_two_members_only"
	bulletGrants      = "grants_and_denies_apply"
	bulletZero        = "zero-visible_caller_gets_empty_results_in_every_leg"
	bulletAC4         = "AC4_stale_membership_is_admin_only"
	bulletAdmin       = "admin_sees_everything"
	bulletAdminStale  = "AC4_admin_still_sees_everything"
	bulletWrongSecret = "wrong_admin_secret_is_byte-identical_to_an_unknown_ID"
	bulletRefused     = "refused_callers_get_the_fixed_text_without_request_id_or_declared_value"
	bulletGrantKnown  = "grant_does_not_make_an_unknown_or_gone_poster_known"
)

// matrixContext is a context with a deadline matrixTimeout from now, for
// the matrix work t runs next, cancelled when t ends. A subtest that
// calls t.Parallel waits there for a free slot (TestMain caps
// -parallel), and a t.Run whose subtests are parallel returns only once
// they have all waited for a slot and run, so a deadline set before
// either kind of wait runs down while the test does nothing.
// Each test and subtest therefore takes its own after its last such
// wait, right after t.Parallel in a parallel subtest, and never hands it
// to a parallel subtest or uses it after a t.Run with parallel
// subtests.
func matrixContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), matrixTimeout)
	t.Cleanup(cancel)
	return ctx
}

// ---------------------------------------------------------------------
// Tokens, items and requests
// ---------------------------------------------------------------------

// matrixChunkedTokens are the tokens of every conversation of the JSONL
// fixture, the never-snapshotted one included: serve's chunker folds
// each conversation's messages into one chunk, which the admin rows
// assert as their premise.
func matrixChunkedTokens() []string {
	var out []string
	for _, c := range testkit.JSONLExpectedConversations {
		out = append(out, c.Token)
	}
	return append(out, testkit.JSONLTokenNeverSnapshotted)
}

// matrixItemLegPopulations are the admin-only populations of single
// items in no conversation (unscoped, legacy tail, corpus source): no
// chunk holds them, so only the item legs reach them.
func matrixItemLegPopulations() []testkit.AdminOnlyPopulation {
	var out []testkit.AdminOnlyPopulation
	for _, p := range testkit.AllAdminOnlyPopulations {
		if p != testkit.AdminOnlyNeverSnapshotted {
			out = append(out, p)
		}
	}
	return out
}

// keepTokens returns the tokens of tokens that are in allowed, in
// tokens' order.
func keepTokens(tokens, allowed []string) []string {
	out := []string{}
	for _, tok := range tokens {
		if slices.Contains(allowed, tok) {
			out = append(out, tok)
		}
	}
	return out
}

// matrixAllText is every roster token: the ranked reads' text.
func matrixAllText() string { return strings.Join(testkit.AllRosterTokens(), " ") }

// matrixRequest is the read of mode that reaches everything a caller
// may see in that mode: browse with no text, the ranked modes with
// every roster token. The lexical item leg needs every token in one
// item, so it matches nothing here; matrixItemLegRequest reads it.
func matrixRequest(mode coretype.RetrievalMode, c testkit.SurfaceCaller) testkit.SurfaceRequest {
	k := matrixPageK
	req := testkit.SurfaceRequest{Mode: string(mode), K: &k, Caller: c}
	if mode != coretype.RetrievalModeBrowse {
		req.Text = matrixAllText()
	}
	return req
}

// matrixItemLegRequest is a lexical read of one token, unscoped: the
// item leg matches every item carrying it.
func matrixItemLegRequest(token string, c testkit.SurfaceCaller) testkit.SurfaceRequest {
	k := matrixPageK
	return testkit.SurfaceRequest{Mode: string(coretype.RetrievalModeLexical), Text: token, K: &k, Caller: c}
}

// matrixScopedRequest is a read of mode filtered to the JSONL
// conversation native, with its token as text for the ranked modes.
func matrixScopedRequest(mode coretype.RetrievalMode, native string, c testkit.SurfaceCaller) testkit.SurfaceRequest {
	k := matrixPageK
	req := testkit.SurfaceRequest{Mode: string(mode), K: &k, Source: testkit.JSONLInstance, Scope: native, Caller: c}
	if mode != coretype.RetrievalModeBrowse {
		req.Text = testkit.RosterConversationToken(native)
		if req.Text == "" {
			req.Text = matrixAllText()
		}
	}
	return req
}

// matrixQuery runs req on surface.
func matrixQuery(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, surface string, req testkit.SurfaceRequest) testkit.MatrixOutcome {
	t.Helper()
	if surface == testkit.StatusSurfaceCLI {
		return d.QueryCLI(t, ctx, req)
	}
	return d.QueryMCP(t, ctx, req)
}

// requirePage returns o's page, failing t when o was refused.
func requirePage(t testing.TB, what string, o testkit.MatrixOutcome) *core.Page {
	t.Helper()
	if o.Refused || o.Page == nil {
		t.Fatalf("%s on %s: refused %q; want a page", what, o.Surface, o.Text)
	}
	return o.Page
}

// matrixWalk runs req on surface and replays every cursor with the same
// declaration. Every page must be accepted; only the last may report
// has_more false; no page after the first may be empty (an invisible
// match counted toward has_more would leave one); no constituent may
// come back twice.
func matrixWalk(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, surface string, req testkit.SurfaceRequest) []*core.Page {
	t.Helper()
	outs := d.QueryPages(t, ctx, surface, req, 0)
	pages := make([]*core.Page, 0, len(outs))
	seen := map[int64]bool{}
	for i, o := range outs {
		p := requirePage(t, "walk page "+strconv.Itoa(i+1), o)
		last := i == len(outs)-1
		if last && p.HasMore {
			t.Errorf("%s walk page %d (last) reports has_more", surface, i+1)
		}
		if i > 0 && len(p.Results) == 0 {
			t.Errorf("%s walk page %d is empty after page %d reported has_more: an invisible match was counted", surface, i+1, i)
		}
		for _, env := range p.Results {
			for _, c := range env.Constituents {
				if seen[c.ItemID] {
					t.Errorf("%s walk: item %d delivered twice", surface, c.ItemID)
				}
				seen[c.ItemID] = true
			}
		}
		pages = append(pages, p)
	}
	return pages
}

// matrixSinglePage runs req on surface with a page size that holds
// every result, and returns the accepted page, which must end the read.
func matrixSinglePage(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, surface string, req testkit.SurfaceRequest) *core.Page {
	t.Helper()
	k := matrixSinglePageK
	req.K = &k
	p := requirePage(t, "read", matrixQuery(t, ctx, d, surface, req))
	if p.HasMore {
		t.Fatalf("%s read at k=%d reports has_more", surface, k)
	}
	return p
}

// constituentIDs returns every constituent item ID of pages.
func constituentIDs(pages ...*core.Page) map[int64]bool {
	out := map[int64]bool{}
	for _, p := range pages {
		for _, env := range p.Results {
			for _, c := range env.Constituents {
				out[c.ItemID] = true
			}
		}
	}
	return out
}

// totalText renders a page's total_matching for a failure message.
func totalText(tm *int64) string {
	if tm == nil {
		return "absent"
	}
	return strconv.FormatInt(*tm, 10)
}

// envelopeCount returns how many envelopes pages delivered.
func envelopeCount(pages []*core.Page) int {
	n := 0
	for _, p := range pages {
		n += len(p.Results)
	}
	return n
}

// chunkEnvelopes returns a page of the chunk envelopes of pages.
func chunkEnvelopes(pages []*core.Page) *core.Page {
	out := &core.Page{}
	for _, p := range pages {
		for _, env := range p.Results {
			if env.TimestampRange != nil {
				out.Results = append(out.Results, env)
			}
		}
	}
	return out
}

// itemIDs returns the IDs of its.
func itemIDs(its ...coretype.Item) map[int64]bool {
	out := map[int64]bool{}
	for _, it := range its {
		out[it.ID] = true
	}
	return out
}

// matrixVisibleItems is the item IDs e may reach in d, from the roster:
// every prepared item for admin, the items of e's visible conversations
// otherwise.
func matrixVisibleItems(d *testkit.MatrixDeployment, e testkit.CallerRosterEntry) map[int64]bool {
	out := map[int64]bool{}
	if e.Admin() {
		for _, it := range d.Items {
			out[it.ID] = true
		}
		for _, its := range d.AdminOnly {
			maps.Copy(out, itemIDs(its...))
		}
		return out
	}
	for _, c := range e.VisibleConversations() {
		maps.Copy(out, itemIDs(d.ConversationItems(c)...))
	}
	return out
}

// withoutItemLeg removes the item-leg populations' items from ids.
func withoutItemLeg(d *testkit.MatrixDeployment, ids map[int64]bool) map[int64]bool {
	out := maps.Clone(ids)
	for _, p := range matrixItemLegPopulations() {
		for _, it := range d.AdminOnly[p] {
			delete(out, it.ID)
		}
	}
	return out
}

// rawPage is the surface's page bytes with its request_id removed.
func rawPage(o testkit.MatrixOutcome) string {
	raw := o.CLI.Stdout
	if o.Surface == testkit.StatusSurfaceMCP {
		raw = mcpTextContent(o.MCP)
	}
	if o.Page != nil && o.Page.RequestID != nil {
		raw = strings.ReplaceAll(raw, *o.Page.RequestID, "")
	}
	return raw
}

// forEachRead runs fn as one parallel subtest per mode and surface, on
// a context the subtest takes once it runs (matrixContext).
func forEachRead(t *testing.T, fn func(t *testing.T, ctx context.Context, mode coretype.RetrievalMode, surface string)) {
	t.Helper()
	for _, mode := range testkit.MatrixModes {
		t.Run(string(mode), func(t *testing.T) {
			for _, surface := range matrixSurfaces {
				t.Run(surface, func(t *testing.T) {
					t.Parallel()
					fn(t, matrixContext(t), mode, surface)
				})
			}
		})
	}
}

// ---------------------------------------------------------------------
// Refusals
// ---------------------------------------------------------------------

// redactSecrets replaces every secret in s with the marker, for failure
// messages.
func redactSecrets(s string, secrets ...testkit.TestSecret) string {
	for _, sec := range secrets {
		if !sec.IsZero() {
			s = strings.ReplaceAll(s, sec.Reveal(), testkit.TestSecretMarker)
		}
	}
	return s
}

// assertMatrixRefusal checks that o is the refusal want and nothing
// else: the CLI exits non-zero with nothing on stdout and exactly
// "recall: <want>" on stderr (no request_id line), MCP returns a tool
// error with one text block, exactly want. Neither carries declared (a
// declared value, "" for none) or any of secrets.
func assertMatrixRefusal(t *testing.T, what string, o testkit.MatrixOutcome, want, declared string, secrets ...testkit.TestSecret) {
	t.Helper()
	var shown string
	switch o.Surface {
	case testkit.StatusSurfaceCLI:
		shown = o.CLI.Stdout + o.CLI.Stderr
		if o.CLI.ExitCode == 0 || o.CLI.Stdout != "" || o.CLI.Stderr != testkit.CLIRefusalPrefix+want+"\n" {
			t.Errorf("%s on cli: exit %d, stdout %q, stderr %q; want a non-zero exit, no stdout and stderr exactly %q",
				what, o.CLI.ExitCode, redactSecrets(o.CLI.Stdout, secrets...), redactSecrets(o.CLI.Stderr, secrets...), testkit.CLIRefusalPrefix+want+"\n")
		}
	case testkit.StatusSurfaceMCP:
		text, ok := mcpSingleText(o.MCP)
		shown = mcpTextContent(o.MCP)
		if !o.MCP.IsError || !ok || text != want || o.MCP.StructuredContent != nil {
			t.Errorf("%s on mcp: is_error %v, single text %v, text %q; want a tool error whose only content is %q",
				what, o.MCP.IsError, ok, redactSecrets(shown, secrets...), want)
		}
	}
	if declared != "" && strings.Contains(shown, declared) {
		t.Errorf("%s on %s: the refusal shows the declared value", what, o.Surface)
	}
	testkit.AssertNoSecrets(t, what+" on "+o.Surface, []byte(shown), secrets...)
}

// sameOutcome reports whether a and b are byte-identical: CLI exit
// code, stdout and stderr, or MCP error flag and content.
func sameOutcome(a, b testkit.MatrixOutcome) bool {
	if a.Surface == testkit.StatusSurfaceCLI {
		return a.CLI == b.CLI
	}
	ja, errA := json.Marshal(a.MCP)
	jb, errB := json.Marshal(b.MCP)
	return errA == nil && errB == nil && string(ja) == string(jb)
}

// ---------------------------------------------------------------------
// Annotate targets
// ---------------------------------------------------------------------

// matrixTargets are the annotate targets of a deployment. Only admin
// annotates, and only write items and the legacy item; every
// other caller's annotate of a probe is refused, so "nothing is
// written" holds for a probe whatever runs beside it.
type matrixTargets struct {
	// write and probe are the first and second item of each JSONL
	// conversation (main fixture and never-snapshotted), by native ID.
	write, probe map[string]coretype.Item
	// unscoped and corpus are probes; legacy is admin's write outside
	// any conversation.
	unscoped, corpus, legacy coretype.Item
	// nonexistentID is an internal ID no item has; nonexistentExt an
	// external ID no item has.
	nonexistentID  int64
	nonexistentExt string
}

// matrixConversations are the JSONL conversations, in fixture order,
// the never-snapshotted one last.
func matrixConversations() []string {
	var out []string
	for _, c := range testkit.JSONLExpectedConversations {
		out = append(out, c.ID)
	}
	return append(out, testkit.JSONLNeverSnapshottedConversation)
}

func newMatrixTargets(t *testing.T, d *testkit.MatrixDeployment) matrixTargets {
	t.Helper()
	tg := matrixTargets{write: map[string]coretype.Item{}, probe: map[string]coretype.Item{}}
	for _, c := range matrixConversations() {
		its := d.ConversationItems(c)
		if len(its) < 2 {
			t.Fatalf("conversation %s holds %d prepared items; the annotate rows need 2", c, len(its))
		}
		tg.write[c], tg.probe[c] = its[0], its[1]
	}
	single := func(p testkit.AdminOnlyPopulation) coretype.Item {
		if len(d.AdminOnly[p]) == 0 {
			t.Fatalf("admin-only population %s holds no item", p)
		}
		return d.AdminOnly[p][0]
	}
	tg.unscoped, tg.corpus, tg.legacy = single(testkit.AdminOnlyUnscoped), single(testkit.AdminOnlyCorpusSource), single(testkit.AdminOnlyLegacyTail)
	var maxID int64
	for _, it := range d.Items {
		maxID = max(maxID, it.ID)
	}
	for _, its := range d.AdminOnly {
		for _, it := range its {
			maxID = max(maxID, it.ID)
		}
	}
	tg.nonexistentID = maxID + matrixNonexistentIDOffset
	tg.nonexistentExt = testkit.JSONLExternalID(testkit.NonexistentConversation, testkit.JSONLScratchMessageID(1))
	return tg
}

// matrixAnnotateForm is one way annotate names its item.
type matrixAnnotateForm struct {
	name string
	ref  func(coretype.Item) testkit.RefusalAnnotate
	// nonexistent is a reference of the form that no item answers to,
	// with its source.
	nonexistent func(tg matrixTargets, it coretype.Item) testkit.RefusalAnnotate
}

var matrixAnnotateForms = []matrixAnnotateForm{
	{
		name: "by_internal_ID",
		ref:  testkit.AnnotateByID,
		nonexistent: func(tg matrixTargets, _ coretype.Item) testkit.RefusalAnnotate {
			return testkit.RefusalAnnotate{ItemID: tg.nonexistentID}
		},
	},
	{
		name: "by_external_ID",
		ref:  testkit.AnnotateByExternalID,
		nonexistent: func(tg matrixTargets, it coretype.Item) testkit.RefusalAnnotate {
			return testkit.RefusalAnnotate{Source: it.Source, ExternalID: tg.nonexistentExt}
		},
	},
}

// ---------------------------------------------------------------------
// The roster rows
// ---------------------------------------------------------------------

// matrixRosterGroup is one roster deployment and what its rows share.
type matrixRosterGroup struct {
	d       *testkit.MatrixDeployment
	targets matrixTargets
	// adminCount is admin's envelope count per mode for matrixRequest,
	// adminCursor an admin-issued cursor per mode.
	adminCount  map[coretype.RetrievalMode]int
	adminCursor map[coretype.RetrievalMode]string
	// adminMembershipCursor is an admin-issued cursor per membership
	// read.
	adminMembershipCursor map[testkit.PosterOp]string
}

func newMatrixRosterGroup(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment) *matrixRosterGroup {
	t.Helper()
	g := &matrixRosterGroup{
		d:                     d,
		targets:               newMatrixTargets(t, d),
		adminCount:            map[coretype.RetrievalMode]int{},
		adminCursor:           map[coretype.RetrievalMode]string{},
		adminMembershipCursor: map[testkit.PosterOp]string{},
	}
	k := 1
	for _, req := range []testkit.PosterRequest{
		conversationsOf(testkit.JSONLPosterID(testkit.JSONLHuman)),
		membersOf(testkit.JSONLConversationRef(testkit.JSONLChannelOne)),
	} {
		req.K = &k
		r := d.PosterOn(t, ctx, testkit.StatusSurfaceMCP, req, d.Admin())
		if r.NextCursor() == "" {
			t.Fatalf("admin %s page at k=1 issued no cursor: %s%s", req.Op, r.Output, r.ErrText)
		}
		g.adminMembershipCursor[req.Op] = r.NextCursor()
	}
	for _, mode := range testkit.MatrixModes {
		g.adminCount[mode] = envelopeCount(matrixWalk(t, ctx, d, testkit.StatusSurfaceMCP, matrixRequest(mode, d.Admin())))
		req := matrixRequest(mode, d.Admin())
		k := 1
		req.K = &k
		p := requirePage(t, "admin cursor issue", d.QueryMCP(t, ctx, req))
		if p.NextCursor == nil {
			t.Fatalf("admin %s page at k=1 issued no cursor", mode)
		}
		g.adminCursor[mode] = *p.NextCursor
	}
	return g
}

// matrixBullet is the bullet a roster entry's row demonstrates.
func matrixBullet(e testkit.CallerRosterEntry, m testkit.MatrixMembership) string {
	switch {
	case e.Admin() && m == testkit.MatrixMembershipStale:
		return bulletAdminStale
	case e.Admin():
		return bulletAdmin
	case e.Declares == testkit.RosterDeclaresWrongSecret:
		return bulletWrongSecret
	case e.Refusal != "" && len(e.Grants) > 0:
		return bulletGrantKnown
	case e.Refusal != "":
		return bulletRefused
	case e.Stale:
		return bulletAC4
	case len(e.VisibleConversations()) == 0:
		return bulletZero
	case len(e.Grants)+len(e.Denies)+len(e.ForeignGrants) > 0:
		return bulletGrants
	case e.HumanCaller:
		return bulletDM
	}
	return bulletAC1
}

// TestVisibilityMatrix_Roster crosses every roster caller state with
// every read path on both surfaces (see the file comment), one
// deployment per roster group.
func TestVisibilityMatrix_Roster(t *testing.T) {
	t.Parallel()
	roster := append(slices.Clone(testkit.CallerRoster), testkit.CallerRosterNotRecognized...)
	for _, rg := range testkit.MatrixRosterGroups(roster) {
		t.Run(rg.Name, func(t *testing.T) {
			t.Parallel()
			opts := rg.Options()
			opts.QueryLog = true
			opts.NoStart = true
			d := testkit.StartVisibilityMatrix(t, opts)
			testkit.PrepareStatusTenant(t, d.StateDir, testkit.JSONLInstance, testkit.StatusTenantID)
			// Start waits for this serve's first cycle, including after the
			// restart below; the long interval keeps later status reads still.
			d.SetConnectors(t, testkit.ConnectorsSingleCycle(d.SourcePath, dmListWarningCycleInterval))
			d.Start(t)
			g := newMatrixRosterGroup(t, matrixContext(t), d)
			entries := rg.Entries
			if rg.Membership == testkit.MatrixMembershipStale {
				entries = append(slices.Clone(entries), testkit.RosterAdmin)
			}
			var bullets []string
			byBullet := map[string][]testkit.CallerRosterEntry{}
			for _, e := range entries {
				b := matrixBullet(e, rg.Membership)
				if _, ok := byBullet[b]; !ok {
					bullets = append(bullets, b)
				}
				byBullet[b] = append(byBullet[b], e)
			}
			t.Run("rows", func(t *testing.T) {
				for _, b := range bullets {
					t.Run(b, func(t *testing.T) {
						for _, e := range byBullet[b] {
							t.Run(e.Name, func(t *testing.T) {
								t.Parallel()
								switch {
								case e.Refusal != "":
									runRefusedRow(t, g, e)
								default:
									runAcceptedRow(t, g, e, !e.Admin() || rg.Membership == testkit.MatrixMembershipFresh)
								}
							})
						}
						if b == bulletDM {
							t.Run("DM_read_by_every_accepted_caller_of_the_group", func(t *testing.T) {
								runDMReads(t, d, entries)
							})
						}
					})
				}
			})
			var declared []string
			for _, e := range entries {
				if e.Declares == testkit.RosterDeclaresPoster {
					declared = append(declared, e.Poster)
				}
			}
			t.Run("no_declared_value_or_secret_in_query_log_invocation_log_or_serve_log", func(t *testing.T) {
				assertNothingDeclaredLogged(t, matrixContext(t), d, declared)
			})
			d.Stop(t)
			d.SetVisibility(t, testkit.StatusDisabledVisibility(t, rg.Visibility))
			d.Start(t)
			t.Run("disabled_status_rows", func(t *testing.T) {
				for _, e := range entries {
					t.Run(e.Name, func(t *testing.T) {
						t.Parallel()
						runStatusRows(t, matrixContext(t), d, e, true)
					})
				}
			})
		})
	}
}

// runAcceptedRow reads every path as e (admin or an accepted caller):
// exactly its visible items, the chunk legs, the counts, and annotate
// (skipped for admin on the stale deployment).
func runAcceptedRow(t *testing.T, g *matrixRosterGroup, e testkit.CallerRosterEntry, annotate bool) {
	d := g.d
	c := d.Caller(e)
	visible := matrixVisibleItems(d, e)
	chunked := matrixChunkedTokens()
	forEachRead(t, func(t *testing.T, ctx context.Context, mode coretype.RetrievalMode, surface string) {
		req := matrixRequest(mode, c)
		pages := matrixWalk(t, ctx, d, surface, req)
		wantTokens, wantItems := e.VisibleTokens(), visible
		if mode == coretype.RetrievalModeLexical {
			wantTokens, wantItems = keepTokens(wantTokens, chunked), withoutItemLeg(d, visible)
		}
		if got := d.Tokens(t, pages...); !slices.Equal(got, wantTokens) {
			t.Errorf("tokens reached %v; want %v", got, wantTokens)
		}
		if got := constituentIDs(pages...); !maps.Equal(got, wantItems) {
			t.Errorf("items reached %v; want exactly the visible items %v", slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(wantItems)))
		}
		if len(wantItems) == 0 && envelopeCount(pages) != 0 {
			t.Errorf("a zero-visible caller got %d envelopes; want an empty page", envelopeCount(pages))
		}
		switch mode {
		case coretype.RetrievalModeLexical:
			t.Run("chunk_lexical_leg", func(t *testing.T) { assertChunkLeg(t, d, e, pages) })
			t.Run("item_lexical_leg", func(t *testing.T) {
				for _, p := range matrixItemLegPopulations() {
					got := d.Tokens(t, matrixWalk(t, ctx, d, surface, matrixItemLegRequest(p.Token(), c))...)
					if want := keepTokens(e.VisibleTokens(), []string{p.Token()}); !slices.Equal(got, want) {
						t.Errorf("lexical %s item: reached %v; want %v", p, got, want)
					}
				}
				// Each conversation's token on its own: the item leg
				// matches every message of that conversation, so a leak
				// shows as an invisible conversation's items.
				for _, conv := range matrixConversations() {
					tok := testkit.RosterConversationToken(conv)
					pages := matrixWalk(t, ctx, d, surface, matrixItemLegRequest(tok, c))
					if got, want := d.Tokens(t, pages...), keepTokens(e.VisibleTokens(), []string{tok}); !slices.Equal(got, want) {
						t.Errorf("lexical %s token of %s: reached %v; want %v", tok, conv, got, want)
					}
					want := map[int64]bool{}
					for id := range itemIDs(d.ConversationItems(conv)...) {
						if visible[id] {
							want[id] = true
						}
					}
					if got := constituentIDs(pages...); !maps.Equal(got, want) {
						t.Errorf("lexical %s token of %s: items %v; want that conversation's visible items %v",
							tok, conv, slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(want)))
					}
				}
			})
		case coretype.RetrievalModeSemantic:
			t.Run("chunk_semantic_leg", func(t *testing.T) { assertChunkLeg(t, d, e, pages) })
		case coretype.RetrievalModeHybrid:
			t.Run("both_chunk_legs", func(t *testing.T) { assertChunkLeg(t, d, e, pages) })
		}
		t.Run("has_more_more_beyond_budget_total_matching", func(t *testing.T) {
			assertCounts(t, ctx, g, e, mode, surface, pages, len(wantItems))
		})
	})
	if annotate {
		t.Run("annotate", func(t *testing.T) { runAnnotateRows(t, g, e) })
	}
	t.Run("membership_reads", func(t *testing.T) { runMembershipRows(t, d, e, testkit.MatrixMemberships()) })
	t.Run("status_rows", func(t *testing.T) { runStatusRows(t, matrixContext(t), d, e, false) })
	if e.Name == testkit.RosterBotFresh.Name {
		t.Run("AC2_paste", func(t *testing.T) { logMembershipAC2(t, matrixContext(t), d, c) })
	}
}

// logMembershipAC2 logs AC 2's demonstration as bot one: the
// human's conversations (only the overlap with bot one's), and the
// members of channel two, which bot one is not in, beside a nonexistent
// conversation's (byte-identical; runMembershipRows asserts it).
func logMembershipAC2(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, c testkit.SurfaceCaller) {
	t.Helper()
	for _, rd := range []struct {
		what string
		req  testkit.PosterRequest
	}{
		{"recall poster conversations <human> as bot one", conversationsOf(testkit.JSONLPosterID(testkit.JSONLHuman))},
		{"recall conversation members <channel two> as bot one", membersOf(testkit.JSONLConversationRef(testkit.MembershipBotOneNonMemberConversation))},
		{"recall conversation members <nonexistent> as bot one", membersOf(testkit.MembershipNonexistentConversationRef)},
	} {
		for s, r := range d.Posters(t, ctx, rd.req, c) {
			t.Logf("membership visibility: %s (%s):\n%s%s", rd.what, s, r.Output, r.ErrText)
		}
	}
}

// assertChunkLeg checks the chunk envelopes of pages: exactly the
// chunks of e's visible conversations (every conversation's for admin,
// the premise of every other row).
func assertChunkLeg(t *testing.T, d *testkit.MatrixDeployment, e testkit.CallerRosterEntry, pages []*core.Page) {
	t.Helper()
	got := d.Tokens(t, chunkEnvelopes(pages))
	if want := keepTokens(e.VisibleTokens(), matrixChunkedTokens()); !slices.Equal(got, want) {
		t.Errorf("chunk envelopes reached %v; want %v", got, want)
	}
}

// runDMReads reads the DM, scoped to it, as admin and every accepted
// caller of entries, on every mode and surface: its two members (bot
// one and the human, both in the fixture's member set) and admin reach
// exactly its items; every other accepted caller gets an empty page.
func runDMReads(t *testing.T, d *testkit.MatrixDeployment, entries []testkit.CallerRosterEntry) {
	dm := itemIDs(d.ConversationItems(testkit.JSONLDM)...)
	dmToken := testkit.RosterConversationToken(testkit.JSONLDM)
	for _, e := range entries {
		if !e.Admin() && !e.Accepted() {
			continue
		}
		t.Run(e.Name, func(t *testing.T) {
			want := map[int64]bool{}
			if slices.Contains(e.VisibleTokens(), dmToken) {
				want = dm
			}
			forEachRead(t, func(t *testing.T, ctx context.Context, mode coretype.RetrievalMode, surface string) {
				pages := matrixWalk(t, ctx, d, surface, matrixScopedRequest(mode, testkit.JSONLDM, d.Caller(e)))
				if got, wantTokens := d.Tokens(t, pages...), keepTokens(e.VisibleTokens(), []string{dmToken}); !slices.Equal(got, wantTokens) {
					t.Errorf("DM read reached %v; want %v", got, wantTokens)
				}
				if got := constituentIDs(pages...); !maps.Equal(got, want) {
					t.Errorf("DM read reached items %v; want %v", slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(want)))
				}
			})
		})
	}
}

// assertCounts checks that has_more, more_beyond_budget and browse
// total_matching count only e's visible results: the walk ended with
// has_more false (matrixWalk), browse total_matching is the visible item
// count, and a budget of exactly the visible count ends with
// more_beyond_budget false. Admin's larger count for the same read
// proves invisible matches would change each value.
func assertCounts(t *testing.T, ctx context.Context, g *matrixRosterGroup, e testkit.CallerRosterEntry, mode coretype.RetrievalMode, surface string, pages []*core.Page, visibleItems int) {
	t.Helper()
	n := envelopeCount(pages)
	if !e.Admin() && g.adminCount[mode] <= n {
		t.Fatalf("premise: admin's %s read delivers %d envelopes, not more than this caller's %d", mode, g.adminCount[mode], n)
	}
	if mode == coretype.RetrievalModeBrowse {
		tm := pages[0].TotalMatching
		if tm == nil || *tm != int64(visibleItems) {
			t.Errorf("browse total_matching %s; want the visible item count %d", totalText(tm), visibleItems)
		}
	}
	// Admin's read leaves no invisible match out (it is the premise of the
	// other rows), and its budget read pins at k = max_total of the
	// result count, semantic and hybrid under-delivered with
	// more_beyond_budget false once chunkify folded the items (admin
	// semantic at 8 delivered 7).
	budget := max(n, 1)
	req := matrixRequest(mode, g.d.Caller(e))
	req.K, req.MaxTotal = &budget, budget
	p := requirePage(t, "budget read", matrixQuery(t, ctx, g.d, surface, req))
	if len(p.Results) != n || p.HasMore || p.MoreBeyondBudget {
		t.Errorf("k=max_total=%d: %d results, has_more %v, more_beyond_budget %v; want %d, false, false",
			budget, len(p.Results), p.HasMore, p.MoreBeyondBudget, n)
	}
}

// runAnnotateRows annotates by both forms. Annotate is admin only
// Admin annotates a visible conversation's write item, the
// never-snapshotted conversation's and the legacy item. Every other
// accepted caller is refused with exactly "admin caller required" on
// both surfaces, byte for byte the same for a probe of a conversation it
// sees, a probe of one it does not (a denied one when e has a deny),
// and, for a caller with no grant or deny, the never-snapshotted
// conversation's probe and the unscoped item (with a foreign grant: the
// corpus-source item), as for a nonexistent reference; no target keeps a
// tag. (Only admin writes, and only write items, so no probe is ever
// tagged whatever runs beside it.)
func runAnnotateRows(t *testing.T, g *matrixRosterGroup, e testkit.CallerRosterEntry) {
	d, tg := g.d, g.targets
	c := d.Caller(e)
	type target struct {
		name string
		it   coretype.Item
	}
	if e.Admin() {
		targets := []target{
			{"visible_item", tg.write[testkit.JSONLChannelOne]},
			{"never-snapshotted_item", tg.write[testkit.JSONLNeverSnapshottedConversation]},
			{"legacy_tail_item", tg.legacy},
		}
		for _, form := range matrixAnnotateForms {
			t.Run(form.name, func(t *testing.T) {
				for _, tgt := range targets {
					t.Run(tgt.name, func(t *testing.T) {
						t.Parallel()
						ctx := matrixContext(t)
						for s, o := range d.Annotate(t, ctx, form.ref(tgt.it), c) {
							if o.Refused {
								t.Errorf("%s: admin annotate refused: %q", s, o.Text)
							}
						}
						if !hasRefusalTag(t, ctx, d.StateDir, tgt.it) {
							t.Errorf("admin annotate wrote no %q", testkit.RefusalAnnotateTag)
						}
					})
				}
			})
		}
		return
	}

	var targets []target
	vis := e.VisibleConversations()
	if len(vis) > 0 {
		targets = append(targets, target{"visible_item", tg.probe[vis[0]]})
	}
	invisible := ""
	if len(e.Denies) > 0 {
		invisible = e.Denies[0]
	}
	for _, conv := range matrixConversations() {
		if invisible == "" && conv != testkit.JSONLNeverSnapshottedConversation && !slices.Contains(vis, conv) {
			invisible = conv
		}
	}
	if invisible != "" {
		targets = append(targets, target{"invisible_conversation_item", tg.probe[invisible]})
	}
	switch {
	case len(e.ForeignGrants) > 0:
		targets = append(targets, target{"corpus_source_item", tg.corpus})
	case len(e.Grants)+len(e.Denies) == 0:
		targets = append(targets,
			target{"never-snapshotted_item", tg.probe[testkit.JSONLNeverSnapshottedConversation]},
			target{"unscoped_item", tg.unscoped})
	}
	declared := ""
	if e.Declares == testkit.RosterDeclaresPoster {
		declared = e.Poster
	}
	secrets := []testkit.TestSecret{d.Secrets.AdminSecret, d.WrongSecretValue()}
	for _, form := range matrixAnnotateForms {
		t.Run(form.name, func(t *testing.T) {
			// The nonexistent reference's outcome, every target's byte
			// for byte.
			nonexistent := d.Annotate(t, matrixContext(t), form.nonexistent(tg, tg.probe[testkit.JSONLChannelOne]), c)
			for _, tgt := range targets {
				t.Run(tgt.name, func(t *testing.T) {
					t.Parallel()
					ctx := matrixContext(t)
					outs := d.Annotate(t, ctx, form.ref(tgt.it), c)
					for _, s := range matrixSurfaces {
						t.Run(s, func(t *testing.T) {
							assertMatrixRefusal(t, "non-admin annotate", outs[s], core.RefusalAdminCallerRequired, declared, secrets...)
							if !sameOutcome(outs[s], nonexistent[s]) {
								t.Errorf("the refusal differs from a nonexistent reference's on %s", s)
							}
						})
					}
					if hasRefusalTag(t, ctx, d.StateDir, tgt.it) {
						t.Errorf("a refused annotate wrote %q", testkit.RefusalAnnotateTag)
					}
				})
			}
		})
	}
}

// runRefusedRow reads every mode, an admin-issued cursor and annotate as
// the refused entry e on both surfaces: each read gets e.Refusal and
// nothing else, and annotate, admin only, "admin caller
// required". A wrong secret's every outcome is byte-identical to an
// unknown poster ID's.
func runRefusedRow(t *testing.T, g *matrixRosterGroup, e testkit.CallerRosterEntry) {
	d := g.d
	c := d.Caller(e)
	declared := ""
	if e.Declares == testkit.RosterDeclaresPoster {
		declared = e.Poster
	}
	secrets := []testkit.TestSecret{d.Secrets.AdminSecret, d.WrongSecretValue()}
	unknown := testkit.CallerLiteral(testkit.CallerUnknownPosterID)
	check := func(t *testing.T, what string, o testkit.MatrixOutcome, want string, asUnknown func() testkit.MatrixOutcome) {
		t.Helper()
		assertMatrixRefusal(t, what, o, want, declared, secrets...)
		if e.Declares == testkit.RosterDeclaresWrongSecret && !sameOutcome(o, asUnknown()) {
			t.Errorf("%s on %s: the wrong secret's outcome differs from an unknown poster ID's", what, o.Surface)
		}
	}
	forEachRead(t, func(t *testing.T, ctx context.Context, mode coretype.RetrievalMode, surface string) {
		read := func(c testkit.SurfaceCaller) testkit.MatrixOutcome {
			return matrixQuery(t, ctx, d, surface, matrixRequest(mode, c))
		}
		check(t, string(mode)+" read", read(c), e.Refusal, func() testkit.MatrixOutcome { return read(unknown) })
	})
	t.Run("cursor_replay", func(t *testing.T) {
		for _, mode := range matrixReplayModes {
			for _, surface := range matrixSurfaces {
				t.Run(string(mode)+"/"+surface, func(t *testing.T) {
					t.Parallel()
					ctx := matrixContext(t)
					read := func(c testkit.SurfaceCaller) testkit.MatrixOutcome {
						return matrixQuery(t, ctx, d, surface, testkit.SurfaceRequest{Cursor: g.adminCursor[mode], Caller: c})
					}
					check(t, "admin-issued "+string(mode)+" cursor", read(c), e.Refusal, func() testkit.MatrixOutcome { return read(unknown) })
				})
			}
		}
	})
	t.Run("annotate", func(t *testing.T) {
		probe := g.targets.probe[testkit.JSONLChannelOne]
		for _, form := range matrixAnnotateForms {
			t.Run(form.name, func(t *testing.T) {
				t.Parallel()
				ctx := matrixContext(t)
				outs := d.Annotate(t, ctx, form.ref(probe), c)
				var asUnknown map[string]testkit.MatrixOutcome
				for _, s := range matrixSurfaces {
					t.Run(s, func(t *testing.T) {
						check(t, "annotate", outs[s], core.RefusalAdminCallerRequired, func() testkit.MatrixOutcome {
							if asUnknown == nil {
								asUnknown = d.Annotate(t, ctx, form.ref(probe), unknown)
							}
							return asUnknown[s]
						})
					})
				}
				if hasRefusalTag(t, ctx, d.StateDir, probe) {
					t.Errorf("a refused annotate wrote %q", testkit.RefusalAnnotateTag)
				}
			})
		}
	})
	t.Run("membership_reads", func(t *testing.T) { runRefusedMembership(t, g, e) })
	t.Run("status_rows", func(t *testing.T) { runStatusRows(t, matrixContext(t), d, e, false) })
}

// assertNothingDeclaredLogged checks that no declared value and neither
// the admin nor the wrong secret appears in d's query_log rows,
// invocation_log rows or serve output.
func assertNothingDeclaredLogged(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, declared []string) {
	t.Helper()
	rows, err := testkit.ReadQueryLogStateDir(ctx, d.StateDir)
	if err != nil {
		t.Fatalf("read query_log: %v", err)
	}
	var qlog strings.Builder
	for _, r := range rows {
		for _, v := range []string{r.Text.String, r.Intent.String, r.Mode.String, r.FiltersJSON.String, r.RefusalReason.String} {
			qlog.WriteString(v + "\n")
		}
	}
	inv, err := testkit.ReadInvocationLogStateDir(ctx, d.StateDir)
	if err != nil {
		t.Fatalf("read invocation_log: %v", err)
	}
	var ilog strings.Builder
	for _, r := range inv {
		ilog.WriteString(r.RawInput + "\n" + r.ErrorText + "\n" + r.ToolName.String + "\n")
	}
	serveLog := ""
	if d.Serve != nil {
		serveLog = d.Serve.Output.String()
	}
	if len(rows) == 0 {
		t.Errorf("query_log holds no row: the query log was not on")
	}
	for _, src := range []struct{ name, data string }{
		{"query_log", qlog.String()},
		{"invocation_log", ilog.String()},
		{"serve log", serveLog},
	} {
		for _, v := range declared {
			if strings.Contains(src.data, v) {
				t.Errorf("%s holds the declared value %q", src.name, v)
			}
		}
		testkit.AssertNoSecrets(t, src.name, []byte(src.data), d.Secrets.AdminSecret, d.WrongSecretValue())
	}
}

// ---------------------------------------------------------------------
// Membership reads and status rows
// ---------------------------------------------------------------------

// conversationsOf is a poster-conversations read of posterID.
func conversationsOf(posterID string) testkit.PosterRequest {
	return testkit.PosterRequest{Op: testkit.PosterOpConversations, PosterID: posterID}
}

// membersOf is a conversation-members read of the conversation ref.
func membersOf(ref string) testkit.PosterRequest {
	return testkit.PosterRequest{Op: testkit.PosterOpMembers, Conversation: ref}
}

// membershipWalk reads req at k=1 (a continuation keeps its cursor's)
// as c, the pages alternating surfaces from first, and returns every
// page. Every page must be accepted and
// hold one entry (a lone first page may be empty); every page but the
// last reports has_more with a cursor, and the last neither: an
// invisible entry counted toward has_more would leave an empty trailing
// page or a has_more on the last.
func membershipWalk(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, req testkit.PosterRequest, c testkit.SurfaceCaller, first string) []testkit.PosterResult {
	t.Helper()
	if req.Cursor == "" {
		k := 1
		req.K = &k
	}
	surfaces := slices.Clone(matrixSurfaces)
	if first == testkit.StatusSurfaceMCP {
		slices.Reverse(surfaces)
	}
	pages := d.PosterPages(t, ctx, req, c, surfaces...)
	for i, p := range pages {
		if p.Rejected() {
			t.Fatalf("%s walk page %d on %s refused: %q", req.Op, i+1, p.Surface, p.ErrText)
		}
		last := i == len(pages)-1
		hasMore, overrun, _ := p.MembershipPaging()
		if n := len(p.MembershipKeys()); n != 1 && !(n == 0 && len(pages) == 1) {
			t.Errorf("%s walk page %d on %s holds %d entries; want 1 (an invisible entry was counted)", req.Op, i+1, p.Surface, n)
		}
		if hasMore == last || (p.NextCursor() == "") != last || overrun {
			t.Errorf("%s walk page %d of %d on %s: has_more %v, cursor %v, more_beyond_budget %v",
				req.Op, i+1, len(pages), p.Surface, hasMore, p.NextCursor() != "", overrun)
		}
	}
	return pages
}

// walkKeys returns the entry keys of pages, in order.
func walkKeys(pages []testkit.PosterResult) []string {
	out := []string{}
	for _, p := range pages {
		out = append(out, p.MembershipKeys()...)
	}
	return out
}

// runMembershipRows reads both membership operations as e (admin or an
// accepted caller) on both surfaces, over every fixture poster and
// conversation of m: exactly the entries of e's scope, with the names,
// kinds and flags as loaded; poster conversations walked at k=1
// (has_more never counts an invisible entry) and read at a budget of
// exactly the visible count (more_beyond_budget false); conversation
// members byte-identical across surfaces, and, for a conversation e
// cannot see, byte-identical to a nonexistent conversation's page.
func runMembershipRows(t *testing.T, d *testkit.MatrixDeployment, e testkit.CallerRosterEntry, m testkit.MembershipSet) {
	c := d.Caller(e)
	scope := e.MembershipScope()
	t.Run("poster_conversations", func(t *testing.T) {
		for i, poster := range testkit.MembershipPosters() {
			first := matrixSurfaces[i%len(matrixSurfaces)]
			t.Run(poster, func(t *testing.T) {
				t.Parallel()
				ctx := matrixContext(t)
				want := m.ExpectedPosterConversations(poster, scope)
				pages := membershipWalk(t, ctx, d, conversationsOf(poster), c, first)
				var got []testkit.MembershipConversation
				for _, p := range pages {
					got = append(got, testkit.PosterConversationEntries(p.ConversationsPage)...)
				}
				if !reflect.DeepEqual(got, want) && !(len(got) == 0 && len(want) == 0) {
					t.Errorf("entries %+v; want %+v", got, want)
				}
				if n := len(want); n > 0 {
					req := conversationsOf(poster)
					req.K, req.MaxTotal = &n, &n
					r := d.PosterOn(t, ctx, other(first), req, c)
					if hasMore, overrun, _ := r.MembershipPaging(); r.Rejected() || hasMore || overrun || len(r.MembershipKeys()) != n {
						t.Errorf("k=max_total=%d on %s: %s%s; want every visible entry, has_more and more_beyond_budget false", n, r.Surface, r.Output, r.ErrText)
					}
				}
			})
		}
	})
	for _, humansOnly := range []bool{false, true} {
		name := "conversation_members"
		if humansOnly {
			name += "_humans_only"
		}
		request := func(ref string) testkit.PosterRequest {
			r := membersOf(ref)
			if humansOnly {
				r.HumansOnly = &humansOnly
			}
			return r
		}
		t.Run(name, func(t *testing.T) {
			nonexistent := d.Posters(t, matrixContext(t), request(testkit.MembershipNonexistentConversationRef), c)
			for _, conv := range m.Conversations() {
				t.Run(conv, func(t *testing.T) {
					t.Parallel()
					res := d.Posters(t, matrixContext(t), request(testkit.JSONLConversationRef(conv)), c)
					if err := testkit.CheckPosterEquivalence(res); err != nil {
						t.Error(err)
					}
					want := m.ExpectedConversationMembers(conv, scope, humansOnly)
					for s, r := range res {
						if r.Rejected() {
							t.Fatalf("%s: refused %q", s, r.ErrText)
						}
						assertMembershipKeys(t, s, testkit.PosterOpMembers, r.Output, humansOnly)
						if got := testkit.ConversationMemberEntries(r.MembersPage); !reflect.DeepEqual(got, want) {
							t.Errorf("%s entries %+v; want %+v", s, got, want)
						}
					}
					if len(want) == 0 {
						all := map[string]testkit.PosterResult{}
						for s := range res {
							all[s+" invisible"], all[s+" nonexistent"] = res[s], nonexistent[s]
						}
						if err := testkit.CheckPosterEquivalence(all); err != nil {
							t.Errorf("an invisible conversation's page differs from a nonexistent one's: %v", err)
						}
					}
				})
			}
		})
	}
}

// other is the surface that is not s.
func other(s string) string {
	if s == testkit.StatusSurfaceCLI {
		return testkit.StatusSurfaceMCP
	}
	return testkit.StatusSurfaceCLI
}

// assertPosterRefusal checks that r is the refusal want and nothing
// else: the CLI exits non-zero with nothing on stdout and exactly
// "recall: <want>" on stderr (no request_id line), MCP returns a tool
// error whose text is exactly want. Neither carries declared (a
// declared value, "" for none) or any of secrets.
func assertPosterRefusal(t *testing.T, what string, r testkit.PosterResult, want, declared string, secrets ...testkit.TestSecret) {
	t.Helper()
	wantText := want
	if r.Surface == testkit.StatusSurfaceCLI {
		wantText = testkit.CLIRefusalPrefix + want
	}
	if !r.Rejected() || len(r.Output) != 0 || r.ErrText != wantText {
		t.Errorf("%s on %s: rejected %v, output %q, error text %q; want only %q",
			what, r.Surface, r.Rejected(), redactSecrets(string(r.Output), secrets...), redactSecrets(r.ErrText, secrets...), wantText)
	}
	if declared != "" && strings.Contains(r.ErrText, declared) {
		t.Errorf("%s on %s: the refusal shows the declared value", what, r.Surface)
	}
	testkit.AssertNoSecrets(t, what+" on "+r.Surface, []byte(string(r.Output)+r.ErrText), secrets...)
}

// statusRowRef is the part of a status row the matrix compares across
// surfaces: everything but the times serve's cycles move.
type statusRowRef struct {
	ref, kind string
	name      *string
	stored    int64
}

// stableRows returns st's rows without their moving times.
func stableRows(st availability.Status) []statusRowRef {
	out := []statusRowRef{}
	for _, r := range st.Conversations {
		out = append(out, statusRowRef{r.Ref, r.Kind, r.Name, r.StoredCount})
	}
	return out
}

// matrixRowRefs are the references of the status rows of conversations
// natives, sorted bytewise as status rows are.
func matrixRowRefs(natives []string) []string {
	out := make([]string, 0, len(natives))
	for _, n := range natives {
		out = append(out, testkit.JSONLConversationRef(n))
	}
	slices.Sort(out)
	return out
}

// mainFixtureConversations are the main fixture's conversation native
// IDs: the conversations serve includes, so admin's rows.
func mainFixtureConversations() []string {
	var out []string
	for _, c := range testkit.JSONLExpectedConversations {
		out = append(out, c.ID)
	}
	return out
}

// assertStatusRows reads status as c on both surfaces and checks its
// caller block and rows: state, the poster and its visible-conversation
// count equal to the row count (with the zero-visible warning exactly
// when it is 0) for an accepted caller, rows exactly wantRows (none for
// a refused caller), each row's stored count that conversation's own
// prepared items (never another's), lag on admin's rows only; and the
// caller block and rows (their times aside) the same on both surfaces.
func assertStatusRows(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, c testkit.SurfaceCaller, state availability.CallerState, poster string, wantRows []string) {
	t.Helper()
	assertStatusRowValues(t, d, d.Status(t, ctx, c), state, poster, wantRows)
}

func assertStatusRowValues(t *testing.T, d *testkit.MatrixDeployment, sts map[string]availability.Status, state availability.CallerState, poster string, wantRows []string) {
	t.Helper()
	for s, st := range sts {
		if st.Caller == nil || st.Caller.State != state {
			t.Fatalf("%s caller block %+v; want state %q", s, st.Caller, state)
		}
		switch {
		case state == availability.CallerAccepted:
			cp := st.Caller.CallerPoster
			if cp == nil || cp.PosterID != poster || cp.VisibleConversations != len(st.Conversations) || cp.VisibleConversations != len(wantRows) {
				t.Errorf("%s caller block %+v with %d rows; want poster %q seeing %d conversations, one row each", s, cp, len(st.Conversations), poster, len(wantRows))
			}
			if cp != nil && (cp.Warning == availability.ZeroVisibleConversationsWarning) != (len(wantRows) == 0) {
				t.Errorf("%s caller warning %q with %d visible conversations; want the zero-visible warning exactly when 0", s, cp.Warning, cp.VisibleConversations)
			}
		case st.Caller.CallerPoster != nil:
			t.Errorf("%s caller block %+v names a poster; want state only", s, st.Caller)
		}
		got := []string{}
		for _, r := range st.Conversations {
			got = append(got, r.Ref)
			native := strings.TrimPrefix(r.Ref, testkit.JSONLInstance+":")
			if want := int64(len(d.ConversationItems(native))); r.StoredCount != want {
				t.Errorf("%s row %s stored_count %d; want its own %d items", s, r.Ref, r.StoredCount, want)
			}
			if (r.Lag != nil) != (state == availability.CallerAdmin) {
				t.Errorf("%s row %s lag present %v; want it on admin's rows only", s, r.Ref, r.Lag != nil)
			}
		}
		if !slices.Equal(got, wantRows) {
			t.Errorf("%s rows %q; want %q", s, got, wantRows)
		}
	}
	if cli, mcp := sts[testkit.StatusSurfaceCLI], sts[testkit.StatusSurfaceMCP]; len(sts) == 2 &&
		(!reflect.DeepEqual(cli.Caller, mcp.Caller) || !reflect.DeepEqual(stableRows(cli), stableRows(mcp))) {
		t.Errorf("caller block or rows differ across surfaces: cli %+v %+v, mcp %+v %+v", cli.Caller, stableRows(cli), mcp.Caller, stableRows(mcp))
	}
}

// runStatusRows checks e's status: admin's rows are
// every included conversation, an accepted caller's its visible
// conversations, a refused caller's none, its block missing (nothing
// declared) or not_recognized. Disabled mode exposes all conversation rows
// but keeps the same caller identity and admin-only Tenant boundary.
func runStatusRows(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, e testkit.CallerRosterEntry, disabled bool) {
	t.Helper()
	sts := readRosterTenantStatus(t, ctx, d, e)
	state, poster, rows := availability.CallerNotRecognized, "", []string{}
	switch {
	case e.Admin():
		state, rows = availability.CallerAdmin, matrixRowRefs(mainFixtureConversations())
	case e.Accepted():
		state, poster, rows = availability.CallerAccepted, e.Poster, matrixRowRefs(e.VisibleConversations())
	case e.Declares == testkit.RosterDeclaresNothing:
		state = availability.CallerMissing
	}
	if disabled {
		rows = matrixRowRefs(mainFixtureConversations())
	}
	wantMode := availability.ModeEnforced
	if disabled {
		wantMode = availability.ModeDisabled
	}
	for surface, st := range sts {
		if st.Mode != wantMode {
			t.Errorf("%s mode %s, want %s", surface, st.Mode, wantMode)
		}
	}
	assertStatusRowValues(t, d, sts, state, poster, rows)
}

// readRosterTenantStatus extends the existing roster's status leg through
// the shared runners and raw bridge. Every sample is checked for Tenant leaks
// before probe/readiness retries; final values use the shared parity walker.
func readRosterTenantStatus(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, e testkit.CallerRosterEntry) map[string]availability.Status {
	t.Helper()
	caller := d.Caller(e)
	secrets := []testkit.TestSecret{d.Secrets.AdminSecret, d.WrongSecretValue()}
	check := func(form string, raw []byte) {
		assertStatusTenantSample(t, form, raw, e.Admin(), testkit.StatusTenantID)
	}
	raw := readJSONStatusChecked(t, ctx, d.Serve, caller, e.Name, check, secrets...)
	httpSession, err := testkit.DialMCPHTTPCaller(ctx, d.Serve.MCPURL, caller)
	if err != nil {
		t.Fatalf("dial HTTP status: %v", err)
	}
	defer func() { _ = httpSession.Close() }()
	maps.Copy(raw, readRawMCPStatusUntilProbesAnswer(t, ctx, "http", func() (json.RawMessage, error) {
		return testkit.CallMCPToolRaw(ctx, d.Serve.MCPURL, httpSession, toolStatus, map[string]any{})
	}, check, secrets...))
	var declaration bridgeDeclaration
	switch e.Declares {
	case testkit.RosterDeclaresAdmin:
		declaration = declareNamedVar(d.Secrets.AdminSecret.Reveal())
	case testkit.RosterDeclaresWrongSecret:
		declaration = declareLiteral(d.WrongSecretValue().Reveal())
	case testkit.RosterDeclaresPoster:
		declaration = declareLiteral(e.Poster)
	case testkit.RosterDeclaresNothing:
	default:
		t.Fatalf("unsupported roster declaration %v", e.Declares)
	}
	bridge := spawnRawBridge(t, d.StateDir, d.Serve.MCPPort, declaration)
	defer func() { _ = bridge.conn.Close() }()
	maps.Copy(raw, readRawMCPStatusUntilProbesAnswer(t, ctx, "stdio", func() (json.RawMessage, error) {
		return bridge.modernResult(t, "roster Tenant status", "tools/call", map[string]any{"name": toolStatus, "arguments": map[string]any{}}), nil
	}, check, secrets...))
	keys := testkit.ConnectorKeysSucceeded
	if e.Admin() {
		keys = testkit.ConnectorKeysSucceededTenantAdmin
	}
	statuses := map[string]availability.Status{}
	for form, payload := range raw {
		var st availability.Status
		if err := json.Unmarshal(payload, &st); err != nil {
			t.Fatalf("%s: decode status: %v", form, err)
		}
		if len(st.Connectors) != 1 || st.Connectors[0].Name != testkit.JSONLInstance {
			t.Fatalf("%s: want the configured JSONL connector", form)
		}
		var top struct {
			Connectors []json.RawMessage `json:"connectors"`
		}
		if err := json.Unmarshal(payload, &top); err != nil {
			t.Fatal(err)
		}
		assertJSONKeys(t, form+" connector", top.Connectors[0], "", keys)
		statuses[form] = st
	}
	if err := testkit.CheckStatusEquivalence(statuses); err != nil {
		t.Error(err)
	}
	// The table reader waits for the shared work instance, which is also
	// this matrix's JSONL instance. Check omission on every sample.
	table, err := slackStatusTableUntilProbesAnswer(t, ctx, d.Serve, caller, func(raw []byte) {
		testkit.AssertNoSecrets(t, "roster CLI table", raw, secrets...)
		if !e.Admin() {
			assertNoneOf(t, "non-admin roster CLI table", string(raw), []string{testkit.StatusTenantID, testkit.ConnectorFieldTenantID})
			for _, line := range strings.Split(string(raw), "\n") {
				if slices.Equal(strings.Fields(line), testkit.ConnectorInstanceTableColumns) {
					t.Fatal("non-admin roster CLI table carries a Tenant header")
				}
			}
		}
	})
	if err != nil {
		t.Fatalf("roster CLI table: %v", err)
	}
	var headers int
	var rows [][]string
	inTenants := false
	for _, line := range strings.Split(string(table), "\n") {
		fields := strings.Fields(line)
		switch {
		case slices.Equal(fields, testkit.ConnectorInstanceTableColumns):
			headers++
			inTenants = true
		case strings.HasPrefix(line, testkit.StatusTableCallerPrefix):
			inTenants = false
		case inTenants && len(fields) > 0:
			rows = append(rows, fields)
		}
	}
	wantHeaders := 0
	var wantRows [][]string
	if e.Admin() {
		wantHeaders = 1
		wantRows = [][]string{{testkit.JSONLInstance, testkit.StatusTenantID, "-", "-", "-", "-"}}
	}
	if headers != wantHeaders || !reflect.DeepEqual(rows, wantRows) {
		t.Errorf("roster Tenant table: %d headers, rows %v; want %d, %v", headers, rows, wantHeaders, wantRows)
	}
	return statuses
}

// runRefusedMembership reads both membership operations, fresh and
// continuing an admin-issued cursor, as the refused entry e on both
// surfaces: each gets e.Refusal and nothing else, and a wrong secret's
// every result is byte-identical to an unknown poster ID's.
func runRefusedMembership(t *testing.T, g *matrixRosterGroup, e testkit.CallerRosterEntry) {
	d := g.d
	c := d.Caller(e)
	declared := ""
	if e.Declares == testkit.RosterDeclaresPoster {
		declared = e.Poster
	}
	secrets := []testkit.TestSecret{d.Secrets.AdminSecret, d.WrongSecretValue()}
	unknown := testkit.CallerLiteral(testkit.CallerUnknownPosterID)
	yes := true
	filtered := membersOf(testkit.JSONLConversationRef(testkit.JSONLChannelOne))
	filtered.HumansOnly = &yes
	reads := []struct {
		name string
		req  testkit.PosterRequest
	}{
		{"poster_conversations", conversationsOf(testkit.JSONLPosterID(testkit.JSONLHuman))},
		{"conversation_members_humans_only", filtered},
		{"conversation_members", membersOf(testkit.JSONLConversationRef(testkit.JSONLChannelOne))},
		{"poster_conversations_admin-issued_cursor", testkit.PosterRequest{Op: testkit.PosterOpConversations, Cursor: g.adminMembershipCursor[testkit.PosterOpConversations]}},
		{"conversation_members_admin-issued_cursor", testkit.PosterRequest{Op: testkit.PosterOpMembers, Cursor: g.adminMembershipCursor[testkit.PosterOpMembers]}},
	}
	for _, rd := range reads {
		t.Run(rd.name, func(t *testing.T) {
			t.Parallel()
			ctx := matrixContext(t)
			res := d.Posters(t, ctx, rd.req, c)
			for _, s := range matrixSurfaces {
				assertPosterRefusal(t, rd.name, res[s], e.Refusal, declared, secrets...)
			}
			if e.Declares == testkit.RosterDeclaresWrongSecret && !reflect.DeepEqual(res, d.Posters(t, ctx, rd.req, unknown)) {
				t.Errorf("the wrong secret's results differ from an unknown poster ID's")
			}
		})
	}
}

// ---------------------------------------------------------------------
// Join, leave, rename, gone
// ---------------------------------------------------------------------

// scenarioTokens is the tokens of the conversations whose member list
// in members holds native, in AllRosterTokens order.
func scenarioTokens(members map[string][]string, native string) []string {
	var convs []string
	for c, ms := range members {
		if slices.Contains(ms, native) {
			convs = append(convs, testkit.RosterConversationToken(c))
		}
	}
	return keepTokens(testkit.AllRosterTokens(), convs)
}

// TestVisibilityMatrix_Scenario runs AC1 to AC3 and a bot going gone on
// one deployment, a script appended between the steps: each step reads
// every mode on both surfaces once the next cycle applied the script.
func TestVisibilityMatrix_Scenario(t *testing.T) {
	t.Parallel()
	d := testkit.StartVisibilityMatrix(t, testkit.MatrixOptions{})
	bot1 := testkit.CallerLiteral(testkit.JSONLPosterID(testkit.JSONLBotOne))
	bot2 := testkit.CallerLiteral(testkit.JSONLPosterID(testkit.JSONLBotTwo))
	members := map[string][]string{}
	for _, c := range testkit.JSONLExpectedConversations {
		members[c.ID] = c.Members
	}
	bot1ID, bot2ID, humanID := testkit.JSONLPosterID(testkit.JSONLBotOne), testkit.JSONLPosterID(testkit.JSONLBotTwo), testkit.JSONLPosterID(testkit.JSONLHuman)
	// botOneMembership checks bot one's membership reads and status rows
	// against the current member sets: its own and the human's
	// conversations and every conversation's members reach exactly bot
	// one's member conversations, and its status rows are those
	// conversations.
	botOneMembership := func(t *testing.T) {
		t.Helper()
		m := testkit.MatrixMemberships()
		var visible []string
		for c, ms := range members {
			m = m.With(c, ms)
			if slices.Contains(ms, testkit.JSONLBotOne) {
				visible = append(visible, c)
			}
		}
		scope := testkit.MembershipScopeOf(visible...)
		// Each read is a parallel subtest; the caller's t.Run returns
		// only once they all ran, before the next script is appended.
		for _, poster := range []string{bot1ID, humanID} {
			t.Run("conversations_of_"+poster, func(t *testing.T) {
				t.Parallel()
				for s, r := range d.Posters(t, matrixContext(t), conversationsOf(poster), bot1) {
					if got, want := r.MembershipKeys(), m.PosterConversations(poster, scope); r.Rejected() || !slices.Equal(got, want) {
						t.Errorf("%s: the conversations of %s as bot one: %q %s; want %q", s, poster, got, r.ErrText, want)
					}
				}
			})
		}
		for _, conv := range mainFixtureConversations() {
			t.Run("members_of_"+conv, func(t *testing.T) {
				t.Parallel()
				res := d.Posters(t, matrixContext(t), membersOf(testkit.JSONLConversationRef(conv)), bot1)
				if err := testkit.CheckPosterEquivalence(res); err != nil {
					t.Error(err)
				}
				for s, r := range res {
					if got, want := r.MembershipKeys(), m.ConversationMembers(conv, scope); r.Rejected() || !slices.Equal(got, want) {
						t.Errorf("%s: the members of %s as bot one: %q %s; want %q", s, conv, got, r.ErrText, want)
					}
				}
			})
		}
		t.Run("status_rows", func(t *testing.T) {
			t.Parallel()
			assertStatusRows(t, matrixContext(t), d, bot1, availability.CallerAccepted, bot1ID, matrixRowRefs(visible))
		})
	}
	// bot one's reads reach exactly the conversations it is a member of.
	botOneReads := func(t *testing.T, ctx context.Context, mode coretype.RetrievalMode, surface string) {
		t.Helper()
		got := d.Tokens(t, matrixSinglePage(t, ctx, d, surface, matrixRequest(mode, bot1)))
		if want := scenarioTokens(members, testkit.JSONLBotOne); !slices.Equal(got, want) {
			t.Errorf("bot one reached %v; want its member conversations %v", got, want)
		}
	}
	// emptyPage checks that bot one's read scoped to native is an empty
	// page, byte-identical apart from request_id to the page for a
	// nonexistent conversation.
	emptyPage := func(t *testing.T, ctx context.Context, mode coretype.RetrievalMode, surface, native string) {
		t.Helper()
		o := matrixQuery(t, ctx, d, surface, matrixScopedRequest(mode, native, bot1))
		p := requirePage(t, "non-member read", o)
		if len(p.Results) != 0 || p.HasMore || p.MoreBeyondBudget || (mode == coretype.RetrievalModeBrowse && (p.TotalMatching == nil || *p.TotalMatching != 0)) {
			t.Errorf("non-member read: %d results, has_more %v, more_beyond_budget %v, total_matching %s; want an empty page",
				len(p.Results), p.HasMore, p.MoreBeyondBudget, totalText(p.TotalMatching))
		}
		none := matrixQuery(t, ctx, d, surface, matrixScopedRequest(mode, testkit.NonexistentConversation, bot1))
		requirePage(t, "nonexistent conversation read", none)
		if a, b := rawPage(o), rawPage(none); a != b {
			t.Errorf("non-member page differs from a nonexistent conversation's:\n%s\n---\n%s", a, b)
		}
	}

	t.Run("AC1_member_finds_its_conversation_nonmember_gets_an_empty_page", func(t *testing.T) {
		forEachRead(t, func(t *testing.T, ctx context.Context, mode coretype.RetrievalMode, surface string) {
			page := matrixSinglePage(t, ctx, d, surface, matrixScopedRequest(mode, testkit.JSONLChannelTwo, bot2))
			if got, want := d.Tokens(t, page), []string{testkit.JSONLTokenChannelTwo}; !slices.Equal(got, want) {
				t.Errorf("member bot two reached %v; want %v", got, want)
			}
			emptyPage(t, ctx, mode, surface, testkit.JSONLChannelTwo)
		})
		// Unscoped, channel two's token on its own: the lexical legs match
		// only channel two's chunk and messages, so the member reaches them
		// and the non-member gets an empty page, byte-identical (apart from
		// request_id) to a token no item carries.
		t.Run("unscoped_lexical", func(t *testing.T) {
			for _, surface := range matrixSurfaces {
				t.Run(surface, func(t *testing.T) {
					t.Parallel()
					ctx := matrixContext(t)
					tok := testkit.JSONLTokenChannelTwo
					page := matrixSinglePage(t, ctx, d, surface, matrixItemLegRequest(tok, bot2))
					if got, want := d.Tokens(t, page), []string{tok}; !slices.Equal(got, want) {
						t.Errorf("member bot two reached %v; want %v", got, want)
					}
					if got, want := constituentIDs(page), itemIDs(d.ConversationItems(testkit.JSONLChannelTwo)...); !maps.Equal(got, want) {
						t.Errorf("member bot two reached items %v; want channel two's %v", slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(want)))
					}
					o := matrixQuery(t, ctx, d, surface, matrixItemLegRequest(tok, bot1))
					p := requirePage(t, "non-member read", o)
					if len(p.Results) != 0 || p.HasMore || p.MoreBeyondBudget {
						t.Errorf("non-member read: %d results, has_more %v, more_beyond_budget %v; want an empty page", len(p.Results), p.HasMore, p.MoreBeyondBudget)
					}
					none := matrixQuery(t, ctx, d, surface, matrixItemLegRequest(testkit.NonexistentConversation, bot1))
					requirePage(t, "unmatched token read", none)
					if a, b := rawPage(o), rawPage(none); a != b {
						t.Errorf("non-member page differs from an unmatched token's:\n%s\n---\n%s", a, b)
					}
				})
			}
		})
	})

	t.Run("membership_reads_and_status_rows_before_the_scripts", botOneMembership)

	d.AppendScript(t, matrixContext(t), testkit.JSONLScriptJoin)
	members[testkit.JSONLChannelTwo] = testkit.JSONLChannelTwoMembersAfterJoin
	t.Run("AC2_join_exposes_the_conversation_to_membership_reads_and_status_rows", botOneMembership)
	t.Run("AC2_join_exposes_older_history_on_the_next_query", func(t *testing.T) {
		older := itemIDs(d.ConversationItems(testkit.JSONLChannelTwo)...)
		forEachRead(t, func(t *testing.T, ctx context.Context, mode coretype.RetrievalMode, surface string) {
			botOneReads(t, ctx, mode, surface)
			got := constituentIDs(matrixSinglePage(t, ctx, d, surface, matrixScopedRequest(mode, testkit.JSONLChannelTwo, bot1)))
			if !maps.Equal(got, older) {
				t.Errorf("bot one's channel two read reached items %v; want its history before the join %v", slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(older)))
			}
		})
	})

	d.AppendScript(t, matrixContext(t), testkit.JSONLScriptLeave)
	members[testkit.JSONLChannelOne] = testkit.JSONLChannelOneMembersAfterLeave
	t.Run("AC2_leave_removes_the_conversation_from_membership_reads_and_status_rows", func(t *testing.T) {
		botOneMembership(t)
		want := testkit.MatrixMemberships().With(testkit.JSONLChannelOne, testkit.JSONLChannelOneMembersAfterLeave).ConversationMembers(testkit.JSONLChannelOne, testkit.MembershipScopeAll())
		for s, r := range d.Posters(t, matrixContext(t), membersOf(testkit.JSONLConversationRef(testkit.JSONLChannelOne)), d.Admin()) {
			if got := r.MembershipKeys(); r.Rejected() || !slices.Equal(got, want) {
				t.Errorf("%s: admin's members of channel one after the leave %q %s; want %q", s, got, r.ErrText, want)
			}
		}
	})
	t.Run("AC2_leave_removes_access_on_the_next_query", func(t *testing.T) {
		forEachRead(t, func(t *testing.T, ctx context.Context, mode coretype.RetrievalMode, surface string) {
			botOneReads(t, ctx, mode, surface)
			emptyPage(t, ctx, mode, surface, testkit.JSONLChannelOne)
		})
	})

	t.Run("AC3_rename_changes_no_access", func(t *testing.T) {
		for _, step := range []struct {
			name   string
			script testkit.JSONLScript
			want   string
		}{
			{"A_to_B", testkit.JSONLScriptRenameAway, testkit.JSONLBotOneRenamed},
			{"B_to_A", testkit.JSONLScriptRenameBack, testkit.JSONLBotOneName},
			{"A_to_B_to_A_in_one_append", testkit.JSONLScriptRename, testkit.JSONLBotOneName},
		} {
			d.AppendScript(t, matrixContext(t), step.script)
			t.Run(step.name, func(t *testing.T) {
				for s, r := range d.Posters(t, matrixContext(t), testkit.PosterRequest{Op: testkit.PosterOpGet, PosterID: testkit.JSONLPosterID(testkit.JSONLBotOne)}, bot1) {
					if r.Record == nil || r.Record.CurrentName == nil || *r.Record.CurrentName != step.want {
						t.Fatalf("premise: %s poster get of bot one: %s%s; want current name %q", s, r.Output, r.ErrText, step.want)
					}
				}
				forEachRead(t, botOneReads)
				t.Run("membership_reads_and_status_rows", func(t *testing.T) {
					botOneMembership(t)
					for s, r := range d.Posters(t, matrixContext(t), membersOf(testkit.JSONLConversationRef(testkit.JSONLDM)), bot1) {
						if r.MembersPage == nil {
							t.Fatalf("%s: the DM's members as bot one refused: %s", s, r.ErrText)
						}
						for _, mb := range r.MembersPage.Results {
							if mb.PosterID == bot1ID && (mb.CurrentName == nil || *mb.CurrentName != step.want) {
								t.Errorf("%s: bot one's member entry %+v; want current name %q", s, mb, step.want)
							}
						}
					}
				})
			})
		}
	})

	d.AppendScript(t, matrixContext(t), testkit.JSONLScriptGoingGone)
	t.Run("bot_reported_gone_is_refused_on_the_next_query", func(t *testing.T) {
		for s, r := range d.Posters(t, matrixContext(t), testkit.PosterRequest{Op: testkit.PosterOpGet, PosterID: testkit.JSONLPosterID(testkit.JSONLBotTwo)}, bot2) {
			if r.Record == nil || r.Record.Gone == nil || !*r.Record.Gone {
				t.Fatalf("premise: %s poster get of bot two: %s%s; want gone", s, r.Output, r.ErrText)
			}
		}
		forEachRead(t, func(t *testing.T, ctx context.Context, mode coretype.RetrievalMode, surface string) {
			o := matrixQuery(t, ctx, d, surface, matrixRequest(mode, bot2))
			assertMatrixRefusal(t, string(mode)+" read", o, core.RefusalCallerNotRecognized, testkit.JSONLPosterID(testkit.JSONLBotTwo), d.Secrets.AdminSecret)
		})
		t.Run("membership_reads_and_status_rows", func(t *testing.T) {
			ctx := matrixContext(t)
			for _, req := range []testkit.PosterRequest{conversationsOf(bot2ID), membersOf(testkit.JSONLConversationRef(testkit.JSONLChannelTwo))} {
				for _, s := range matrixSurfaces {
					assertPosterRefusal(t, string(req.Op), d.PosterOn(t, ctx, s, req, bot2), core.RefusalCallerNotRecognized, bot2ID, d.Secrets.AdminSecret)
				}
			}
			assertStatusRows(t, ctx, d, bot2, availability.CallerNotRecognized, "", []string{})
			for s, r := range d.Posters(t, ctx, membersOf(testkit.JSONLConversationRef(testkit.JSONLChannelTwo)), d.Admin()) {
				found := false
				for _, mb := range testkit.ConversationMemberEntries(r.MembersPage) {
					if mb.PosterID == bot2ID {
						found = mb.Gone != nil && *mb.Gone
					}
				}
				if !found {
					t.Errorf("%s: admin's members of channel two %s%s; want bot two listed gone", s, r.Output, r.ErrText)
				}
			}
		})
	})
}

// ---------------------------------------------------------------------
// Cursors
// ---------------------------------------------------------------------

// TestVisibilityMatrix_CursorReplay replays cursors issued to admin and
// to the allowlisted human, on either surface, as bot one on either
// surface: every continuation holds only bot one's visible results
// For queries and for the membership reads (exactly bot
// one's entries after the cursor's position, none from a conversation
// it cannot see, has_more never counting an invisible entry). Then a
// cursor issued by each operation is presented to every other on both
// surfaces (under enforcement).
func TestVisibilityMatrix_CursorReplay(t *testing.T) {
	t.Parallel()
	d := testkit.StartVisibilityMatrix(t, testkit.MatrixOptions{})
	presenter := testkit.RosterBotFresh
	bot1 := d.Caller(presenter)
	issuers := []struct {
		name   string
		caller testkit.SurfaceCaller
	}{
		{"admin", d.Admin()},
		{"allowlisted_human", testkit.CallerLiteral(testkit.JSONLPosterID(testkit.JSONLHuman))},
	}

	t.Run("replayed_cursor_returns_only_the_presenter's_visible_results", func(t *testing.T) {
		for _, mode := range testkit.MatrixModes {
			t.Run(string(mode), func(t *testing.T) {
				t.Parallel()
				ctx := matrixContext(t)
				wantTokens := presenter.VisibleTokens()
				own := matrixVisibleItems(d, presenter)
				for _, is := range issuers {
					for _, issuedOn := range matrixSurfaces {
						req := matrixRequest(mode, is.caller)
						k := matrixIssueK
						req.K = &k
						p := requirePage(t, is.name+" issue", matrixQuery(t, ctx, d, issuedOn, req))
						if p.NextCursor == nil {
							t.Fatalf("premise: %s's %s page at k=%d on %s issued no cursor", is.name, mode, k, issuedOn)
						}
						for _, presentedOn := range matrixSurfaces {
							if issuedOn == testkit.StatusSurfaceCLI && presentedOn == testkit.StatusSurfaceCLI {
								// Skipped to save reads, losing nothing: a
								// CLI-issued cursor is covered by CLI->MCP,
								// the CLI presenting a cursor by MCP->CLI, and
								// a same-surface replay by MCP->MCP.
								continue
							}
							t.Run(is.name+"/issued_on_"+issuedOn+"_replayed_on_"+presentedOn, func(t *testing.T) {
								pages := matrixWalk(t, ctx, d, presentedOn, testkit.SurfaceRequest{Cursor: *p.NextCursor, Caller: bot1})
								if got := d.Tokens(t, pages...); len(keepTokens(got, wantTokens)) != len(got) {
									t.Errorf("replay reached %v; want only bot one's %v", got, wantTokens)
								}
								got := constituentIDs(pages...)
								for id := range got {
									if !own[id] {
										t.Errorf("replay reached item %d, outside bot one's visible items", id)
									}
								}
								// Hybrid fuses ranks over the presenter's own visible
								// candidates, so its scores do not compare with a wider
								// issuer's position: here every one of bot one's hybrid
								// results scores above it and the replay is empty. A
								// leak still shows, as the issuer's later results.
								if len(got) == 0 && mode != coretype.RetrievalModeHybrid {
									t.Errorf("premise: the %s replay reached nothing; want some of bot one's visible results", mode)
								}
							})
						}
					}
				}
			})
		}
	})

	t.Run("replayed_membership_cursor_returns_only_the_presenter's_entries", func(t *testing.T) {
		m := testkit.MatrixMemberships()
		scope := presenter.MembershipScope()
		human := testkit.JSONLPosterID(testkit.JSONLHuman)
		reads := []struct {
			name string
			req  testkit.PosterRequest
			want []string // the presenter's whole view of the read
		}{
			{"conversations_of_the_human", conversationsOf(human), m.PosterConversations(human, scope)},
			{"members_of_a_visible_conversation", membersOf(testkit.JSONLConversationRef(testkit.JSONLChannelOne)), m.ConversationMembers(testkit.JSONLChannelOne, scope)},
			{"members_of_an_invisible_conversation", membersOf(testkit.JSONLConversationRef(testkit.MembershipBotOneNonMemberConversation)), m.ConversationMembers(testkit.MembershipBotOneNonMemberConversation, scope)},
		}
		for _, is := range issuers {
			for _, rd := range reads {
				for _, issuedOn := range matrixSurfaces {
					presentedOn := other(issuedOn)
					t.Run(is.name+"/"+rd.name+"/issued_on_"+issuedOn+"_replayed_on_"+presentedOn, func(t *testing.T) {
						t.Parallel()
						ctx := matrixContext(t)
						k := 1
						req := rd.req
						req.K = &k
						p1 := d.PosterOn(t, ctx, issuedOn, req, is.caller)
						if p1.NextCursor() == "" || len(p1.MembershipKeys()) != 1 {
							t.Fatalf("premise: %s's page 1 at k=1 on %s: %s%s; want one entry and a cursor", is.name, issuedOn, p1.Output, p1.ErrText)
						}
						after := p1.MembershipKeys()[0]
						want := []string{}
						for _, key := range rd.want {
							if key > after {
								want = append(want, key)
							}
						}
						pages := membershipWalk(t, ctx, d, testkit.PosterRequest{Op: req.Op, Cursor: p1.NextCursor()}, bot1, presentedOn)
						if got := walkKeys(pages); !slices.Equal(got, want) {
							t.Errorf("the replay delivered %q; want only bot one's entries after %q: %q", got, after, want)
						}
					})
				}
			}
		}
	})

	t.Run("cursor_of_one_operation_rejected_by_every_other", func(t *testing.T) {
		ctx := matrixContext(t)
		k := 1
		queryCursor := requirePage(t, "query issue", d.QueryMCP(t, ctx, testkit.SurfaceRequest{Mode: string(coretype.RetrievalModeBrowse), K: &k, Caller: bot1})).NextCursor
		list := d.Posters(t, ctx, testkit.PosterRequest{Op: testkit.PosterOpList, K: &k}, bot1)[testkit.StatusSurfaceMCP]
		name := testkit.JSONLHumanName
		lookup := d.Posters(t, ctx, testkit.PosterRequest{Op: testkit.PosterOpLookup, Name: &name, K: &k}, bot1)[testkit.StatusSurfaceMCP]
		if queryCursor == nil || list.NextCursor() == "" || lookup.NextCursor() == "" {
			t.Fatalf("premise: an operation issued no cursor at k=1 (query %v, poster list %q, poster lookup %q)", queryCursor != nil, list.NextCursor(), lookup.NextCursor())
		}
		lookupOp, err := testkit.PosterOperationFor(testkit.PosterOpLookup)
		if err != nil {
			t.Fatal(err)
		}
		issuers := []struct{ op, cursor string }{
			{"query", *queryCursor},
			{"poster list", list.NextCursor()},
			{"poster lookup", lookup.NextCursor()},
		}
		targets := []struct {
			op, tool string
			decode   func(string) error
			present  func(t *testing.T, ctx context.Context, cursor string) map[string]cursorBindingSurface
		}{
			{"query", toolQuery, func(c string) error { _, err := core.DecodeCursor(c); return err },
				func(t *testing.T, ctx context.Context, cursor string) map[string]cursorBindingSurface {
					out := map[string]cursorBindingSurface{}
					for s, o := range d.Query(t, ctx, testkit.SurfaceRequest{Cursor: cursor, Caller: bot1}) {
						text, payload := o.CLI.Stderr, o.CLI.Stdout != ""
						if s == testkit.StatusSurfaceMCP {
							text, payload = o.Text, o.MCP.StructuredContent != nil
						}
						out[s] = cursorBindingSurface{strings.TrimSuffix(text, "\n"), o.Refused, payload}
					}
					return out
				}},
			{"poster list", toolPosterList, func(c string) error { _, err := core.DecodePosterListCursor(c); return err },
				func(t *testing.T, ctx context.Context, cursor string) map[string]cursorBindingSurface {
					return posterBinding(d.Posters(t, ctx, testkit.PosterRequest{Op: testkit.PosterOpList, Cursor: cursor}, bot1))
				}},
			{"poster lookup", lookupOp.Tool, func(c string) error { _, err := core.DecodePosterLookupCursor(c); return err },
				func(t *testing.T, ctx context.Context, cursor string) map[string]cursorBindingSurface {
					return posterBinding(d.Posters(t, ctx, testkit.PosterRequest{Op: testkit.PosterOpLookup, Cursor: cursor}, bot1))
				}},
		}
		for _, is := range issuers {
			for _, tgt := range targets {
				if is.op == tgt.op {
					continue
				}
				t.Run(strings.ReplaceAll(is.op, " ", "_")+"_cursor_presented_to_"+strings.ReplaceAll(tgt.op, " ", "_"), func(t *testing.T) {
					t.Parallel()
					ctx := matrixContext(t)
					derr := tgt.decode(is.cursor)
					var cerr *core.CursorError
					if !errorsAsCursor(derr, &cerr) {
						t.Fatalf("codec decode = %v; want the wrong-operation cursor error", derr)
					}
					// Each surface names the parameter once: MCP adds only the
					// tool name to the codec's "cursor: " message, the CLI
					// replaces that word with its flag.
					reason, ok := strings.CutPrefix(cerr.Error(), "cursor: ")
					if !ok {
						t.Fatalf("codec message %q lacks the %q prefix", cerr.Error(), "cursor: ")
					}
					want := map[string]string{
						testkit.StatusSurfaceCLI: testkit.CLIRefusalPrefix + "--cursor: " + reason,
						testkit.StatusSurfaceMCP: tgt.tool + ": " + cerr.Error(),
					}
					got := tgt.present(t, ctx, is.cursor)
					for s, w := range want {
						if g, ok := got[s]; !ok || !g.rejected || g.payload || g.text != w {
							t.Errorf("%s: %+v; want rejected with no payload and text %q", s, g, w)
						}
					}
				})
			}
		}
	})
}

// posterBinding is cursorBindingSurface per surface of poster results.
func posterBinding(results map[string]testkit.PosterResult) map[string]cursorBindingSurface {
	out := map[string]cursorBindingSurface{}
	for s, r := range results {
		out[s] = cursorBindingSurface{r.ErrText, r.Rejected(), len(r.Output) > 0}
	}
	return out
}

// errorsAsCursor reports whether err is the wrong-operation cursor
// error, setting *target.
func errorsAsCursor(err error, target **core.CursorError) bool {
	return errors.Is(err, core.ErrCursorOperation) && errors.As(err, target)
}

// ---------------------------------------------------------------------
// Missing visibility.yaml and the refused query_log rows
// ---------------------------------------------------------------------

// refusedRowDelta runs a fresh browse read as c on both surfaces,
// requires the refusal want on each, and checks that each wrote exactly
// perSurface refused query_log rows with want as reason (and nothing
// else).
func refusedRowDelta(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, c testkit.SurfaceCaller, want string, perSurface int) {
	t.Helper()
	before, err := testkit.ReadQueryLogStateDir(ctx, d.StateDir)
	if err != nil {
		t.Fatalf("read query_log: %v", err)
	}
	for _, s := range matrixSurfaces {
		assertMatrixRefusal(t, "browse read", matrixQuery(t, ctx, d, s, matrixRequest(coretype.RetrievalModeBrowse, c)), want, "", d.Secrets.AdminSecret)
	}
	after, err := testkit.ReadQueryLogStateDir(ctx, d.StateDir)
	if err != nil {
		t.Fatalf("read query_log: %v", err)
	}
	added := after[len(before):]
	if len(added) != perSurface*len(matrixSurfaces) {
		t.Fatalf("the refusals wrote %d query_log rows; want %d per surface", len(added), perSurface)
	}
	bySurface := map[core.Surface]int{}
	for _, r := range added {
		if !r.Refused || r.RefusalReason.String != want {
			t.Errorf("row %+v; want a refused row with reason %q", r, want)
		}
		bySurface[r.Surface]++
	}
	for _, s := range []core.Surface{core.SurfaceCLI, core.SurfaceMCP} {
		if perSurface > 0 && bySurface[s] != perSurface {
			t.Errorf("%s wrote %d rows; want %d", s, bySurface[s], perSurface)
		}
	}
}

// restartWithoutVisibility deletes visibility.yaml and restarts serve.
func restartWithoutVisibility(t *testing.T, d *testkit.MatrixDeployment) {
	t.Helper()
	d.Stop(t)
	d.SetVisibility(t, testkit.VisibilityAbsent())
	d.Start(t)
}

// TestVisibilityMatrix_AC5_MissingVisibilityYAML deletes visibility.yaml
// from a running connector deployment and restarts serve (AC5), the
// query log on throughout: non-admin message reads, annotates (admin
// only) and membership reads are refused, and admin's keep
// working.
func TestVisibilityMatrix_AC5_MissingVisibilityYAML(t *testing.T) {
	t.Parallel()
	d := testkit.StartVisibilityMatrix(t, testkit.MatrixOptions{QueryLog: true})
	gone := testkit.CallerLiteral(testkit.JSONLPosterID(testkit.JSONLGoneBot))
	t.Run("refused_query_writes_one_query_log_row_while_the_log_is_on/gone_bot", func(t *testing.T) {
		refusedRowDelta(t, matrixContext(t), d, gone, core.RefusalCallerNotRecognized, 1)
	})
	restartWithoutVisibility(t, d)
	bot1 := d.Caller(testkit.RosterBotFresh)
	t.Run("refused_query_writes_one_query_log_row_while_the_log_is_on/visibility_config_missing", func(t *testing.T) {
		refusedRowDelta(t, matrixContext(t), d, bot1, core.RefusalVisibilityConfigMissing, 1)
	})

	tg := newMatrixTargets(t, d)
	nonAdmin := []testkit.CallerRosterEntry{testkit.RosterBotFresh, testkit.RosterNothingDeclared, testkit.RosterUnknownPoster}
	t.Run("AC5_non-admin_reads_refused", func(t *testing.T) {
		for _, e := range nonAdmin {
			t.Run(e.Name, func(t *testing.T) {
				forEachRead(t, func(t *testing.T, ctx context.Context, mode coretype.RetrievalMode, surface string) {
					o := matrixQuery(t, ctx, d, surface, matrixRequest(mode, d.Caller(e)))
					assertMatrixRefusal(t, string(mode)+" read", o, core.RefusalVisibilityConfigMissing, e.Poster, d.Secrets.AdminSecret)
				})
			})
		}
	})
	t.Run("AC5_non-admin_annotate_refused", func(t *testing.T) {
		for _, form := range matrixAnnotateForms {
			t.Run(form.name, func(t *testing.T) {
				t.Parallel()
				ctx := matrixContext(t)
				probe := tg.probe[testkit.JSONLChannelOne]
				outs := d.Annotate(t, ctx, form.ref(probe), bot1)
				for _, s := range matrixSurfaces {
					assertMatrixRefusal(t, "annotate", outs[s], core.RefusalAdminCallerRequired, testkit.RosterBotFresh.Poster, d.Secrets.AdminSecret)
				}
				if hasRefusalTag(t, ctx, d.StateDir, probe) {
					t.Errorf("a refused annotate wrote %q", testkit.RefusalAnnotateTag)
				}
			})
		}
	})
	t.Run("AC5_admin_reads_keep_working", func(t *testing.T) {
		forEachRead(t, func(t *testing.T, ctx context.Context, mode coretype.RetrievalMode, surface string) {
			req := matrixRequest(mode, d.Admin())
			k := matrixSinglePageK
			req.K = &k
			got := d.Tokens(t, requirePage(t, "admin read", matrixQuery(t, ctx, d, surface, req)))
			want := testkit.AllRosterTokens()
			if mode == coretype.RetrievalModeLexical {
				want = matrixChunkedTokens()
			}
			if !slices.Equal(got, keepTokens(testkit.AllRosterTokens(), want)) {
				t.Errorf("admin reached %v; want %v", got, want)
			}
		})
	})
	t.Run("AC5_admin_annotate_keeps_working", func(t *testing.T) {
		ctx := matrixContext(t)
		for _, form := range matrixAnnotateForms {
			t.Run(form.name, func(t *testing.T) {
				it := tg.write[testkit.JSONLChannelOne]
				for s, o := range d.Annotate(t, ctx, form.ref(it), d.Admin()) {
					if o.Refused {
						t.Errorf("%s: admin annotate refused: %q", s, o.Text)
					}
				}
				if !hasRefusalTag(t, ctx, d.StateDir, it) {
					t.Errorf("admin annotate wrote no %q", testkit.RefusalAnnotateTag)
				}
			})
		}
	})
	human := testkit.JSONLPosterID(testkit.JSONLHuman)
	membershipReads := []testkit.PosterRequest{conversationsOf(human), membersOf(testkit.JSONLConversationRef(testkit.JSONLChannelOne))}
	t.Run("AC5_non-admin_membership_reads_refused", func(t *testing.T) {
		for _, e := range nonAdmin {
			t.Run(e.Name, func(t *testing.T) {
				t.Parallel()
				ctx := matrixContext(t)
				for _, req := range membershipReads {
					for s, r := range d.Posters(t, ctx, req, d.Caller(e)) {
						assertPosterRefusal(t, string(req.Op)+" on "+s, r, core.RefusalVisibilityConfigMissing, e.Poster, d.Secrets.AdminSecret)
					}
				}
			})
		}
	})
	t.Run("AC5_admin_membership_reads_keep_working", func(t *testing.T) {
		ctx := matrixContext(t)
		m := testkit.MatrixMemberships()
		for _, req := range membershipReads {
			want := membershipKeysFor(m, req, testkit.MembershipScopeAll())
			for s, r := range d.Posters(t, ctx, req, d.Admin()) {
				if got := r.MembershipKeys(); r.Rejected() || !slices.Equal(got, want) {
					t.Errorf("%s: admin's %s %q %s; want %q", s, req.Op, got, r.ErrText, want)
				}
			}
		}
	})
	callers := []testkit.CallerRosterEntry{testkit.RosterAdmin, testkit.RosterBotFresh, testkit.RosterNothingDeclared}
	t.Run("AC5_poster_reads_keep_working", func(t *testing.T) {
		for _, e := range callers {
			t.Run(e.Name, func(t *testing.T) {
				t.Parallel()
				assertPosterListWorks(t, matrixContext(t), d, d.Caller(e))
			})
		}
	})
	t.Run("AC5_status_keeps_working", func(t *testing.T) {
		for _, e := range callers {
			t.Run(e.Name, func(t *testing.T) {
				t.Parallel()
				if got := len(d.Status(t, matrixContext(t), d.Caller(e))); got != len(matrixSurfaces) {
					t.Errorf("status answered on %d surfaces; want %d", got, len(matrixSurfaces))
				}
			})
		}
	})
	t.Run("no_declared_value_or_secret_in_query_log_invocation_log_or_serve_log", func(t *testing.T) {
		assertNothingDeclaredLogged(t, matrixContext(t), d, []string{testkit.RosterBotFresh.Poster, testkit.RosterUnknownPoster.Poster, testkit.JSONLPosterID(testkit.JSONLGoneBot)})
	})
}

// assertPosterListWorks lists posters declaring c on every running
// surface and requires a page.
func assertPosterListWorks(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, c testkit.SurfaceCaller) {
	t.Helper()
	for s, r := range d.Posters(t, ctx, testkit.PosterRequest{Op: testkit.PosterOpList}, c) {
		if r.Rejected() || r.Page == nil || len(r.Page.Results) == 0 {
			t.Errorf("%s poster list: %s%s; want a page of posters", s, r.Output, r.ErrText)
		}
	}
}

// TestVisibilityMatrix_RefusedQueryLogRows_LogOff repeats the refused
// rows of the AC5 test with the query log off: a gone-bot refusal and,
// after visibility.yaml is deleted and serve restarted, a "visibility
// config missing" refusal write no query_log row.
func TestVisibilityMatrix_RefusedQueryLogRows_LogOff(t *testing.T) {
	t.Parallel()
	ctx := matrixContext(t)
	d := testkit.StartVisibilityMatrix(t, testkit.MatrixOptions{})
	t.Run("no_query_log_row_while_the_log_is_off/gone_bot", func(t *testing.T) {
		refusedRowDelta(t, ctx, d, testkit.CallerLiteral(testkit.JSONLPosterID(testkit.JSONLGoneBot)), core.RefusalCallerNotRecognized, 0)
	})
	restartWithoutVisibility(t, d)
	t.Run("no_query_log_row_while_the_log_is_off/visibility_config_missing", func(t *testing.T) {
		refusedRowDelta(t, ctx, d, d.Caller(testkit.RosterBotFresh), core.RefusalVisibilityConfigMissing, 0)
	})
}

// ---------------------------------------------------------------------
// Invalid config
// ---------------------------------------------------------------------

// rosterEntryDeclaring returns the first roster entry (CallerRoster,
// then CallerRosterNotRecognized) that declares declares.
func rosterEntryDeclaring(t *testing.T, declares testkit.RosterDeclares) testkit.CallerRosterEntry {
	t.Helper()
	for _, e := range append(slices.Clone(testkit.CallerRoster), testkit.CallerRosterNotRecognized...) {
		if e.Declares == declares {
			return e
		}
	}
	t.Fatalf("no roster entry declares %v", declares)
	return testkit.CallerRosterEntry{}
}

// TestVisibilityMatrix_InvalidConfig puts each config serve refuses
// into a prepared deployment: serve does not start, every caller's CLI
// message reads and membership reads fail byte-identically, CLI annotate
// (admin only) gives admin the config error and every other
// caller "admin caller required", and CLI poster reads and status keep
// working.
func TestVisibilityMatrix_InvalidConfig(t *testing.T) {
	t.Parallel()
	states := []struct {
		name string
		// apply writes the config; it returns the files the refusal
		// names and the values no output may echo.
		apply func(t *testing.T, d *testkit.MatrixDeployment) (files, planted []string)
	}{
		{"invalid_visibility.yaml", func(t *testing.T, d *testkit.MatrixDeployment) ([]string, []string) {
			f := testkit.VisibilityInvalidUnknownKey()
			d.SetVisibility(t, f)
			return []string{config.VisibilityConfigPath(d.StateDir)}, f.Planted
		}},
		{"invalid_connectors.yaml", func(t *testing.T, d *testkit.MatrixDeployment) ([]string, []string) {
			f := testkit.ConnectorsInvalidUnknownKey()
			d.SetConnectors(t, f)
			return []string{config.ConnectorsConfigPath(d.StateDir)}, f.Planted
		}},
		{"invalid_pair", func(t *testing.T, d *testkit.MatrixDeployment) ([]string, []string) {
			f := testkit.ConfigPairCycleOverMaxAge()
			f.Write(t, d.StateDir)
			return []string{config.ConnectorsConfigPath(d.StateDir), config.VisibilityConfigPath(d.StateDir)}, f.Planted
		}},
		{"missing_connectors.yaml_over_instance_data", func(t *testing.T, d *testkit.MatrixDeployment) ([]string, []string) {
			d.SetConnectors(t, testkit.ConnectorsAbsent())
			return []string{config.ConnectorsConfigPath(d.StateDir)}, nil
		}},
	}
	// Admin, a caller every valid config accepts, and three a valid
	// config refuses (nothing declared, an unrecognized ID, the wrong
	// secret): the config refusal comes first for all of them.
	callers := []testkit.CallerRosterEntry{
		testkit.RosterAdmin,
		testkit.RosterBotFresh,
		testkit.RosterNothingDeclared,
		testkit.RosterUnknownPoster,
		rosterEntryDeclaring(t, testkit.RosterDeclaresWrongSecret),
	}
	for _, st := range states {
		t.Run(st.name, func(t *testing.T) {
			t.Parallel()
			d := testkit.StartVisibilityMatrix(t, testkit.MatrixOptions{NoStart: true})
			files, planted := st.apply(t, d)
			secrets := []testkit.TestSecret{d.Secrets.AdminSecret, d.WrongSecretValue()}
			names := func(t *testing.T, what, out string) {
				t.Helper()
				for _, f := range files {
					if !strings.Contains(out, f) {
						t.Errorf("%s does not name %s:\n%s", what, f, redactSecrets(out, secrets...))
					}
				}
				for _, p := range planted {
					if strings.Contains(out, p) {
						t.Errorf("%s echoes the file's value %q", what, p)
					}
				}
				testkit.AssertNoSecrets(t, what, []byte(out), secrets...)
			}
			t.Run("serve_does_not_start", func(t *testing.T) {
				ref := d.StartExpectingRefusal(t)
				if ref.ExitCode == 0 {
					t.Errorf("serve exited 0; want a refusal")
				}
				names(t, "serve output", ref.Output)
			})
			// refusedForAll checks that every caller's CLI outcome of run
			// is a refusal naming the files, byte-identical across callers.
			refusedForAll := func(t *testing.T, run func(c testkit.SurfaceCaller) testkit.MatrixOutcome) {
				t.Helper()
				var first testkit.MatrixOutcome
				for i, e := range callers {
					o := run(d.Caller(e))
					if !o.Refused || o.CLI.Stdout != "" {
						t.Errorf("%s: exit %d, stdout %q; want a refusal", e.Name, o.CLI.ExitCode, o.CLI.Stdout)
					}
					names(t, e.Name+" stderr", o.CLI.Stderr)
					if e.Declares == testkit.RosterDeclaresPoster && strings.Contains(o.CLI.Stderr, e.Poster) {
						t.Errorf("%s: the refusal shows the declared value", e.Name)
					}
					if i == 0 {
						first = o
					} else if o.CLI != first.CLI {
						t.Errorf("%s's outcome differs from %s's", e.Name, callers[0].Name)
					}
				}
			}
			t.Run("CLI_message_reads_fail_for_every_caller", func(t *testing.T) {
				for _, mode := range testkit.MatrixModes {
					t.Run(string(mode)+"/cli", func(t *testing.T) {
						t.Parallel()
						ctx := matrixContext(t)
						refusedForAll(t, func(c testkit.SurfaceCaller) testkit.MatrixOutcome {
							return d.QueryCLI(t, ctx, matrixRequest(mode, c))
						})
					})
				}
			})
			t.Run("CLI_annotate_fails_for_every_caller", func(t *testing.T) {
				it := d.ConversationItems(testkit.JSONLChannelOne)[0]
				for _, form := range matrixAnnotateForms {
					t.Run(form.name+"/cli", func(t *testing.T) {
						t.Parallel()
						ctx := matrixContext(t)
						annotate := func(e testkit.CallerRosterEntry) testkit.MatrixOutcome {
							return d.Annotate(t, ctx, form.ref(it), d.Caller(e))[testkit.StatusSurfaceCLI]
						}
						// Admin passes the admin-only check and gets the
						// config error, as its query does.
						admin := annotate(testkit.RosterAdmin)
						if !admin.Refused || admin.CLI.Stdout != "" {
							t.Errorf("admin: exit %d, stdout %q; want a refusal", admin.CLI.ExitCode, admin.CLI.Stdout)
						}
						names(t, "admin stderr", admin.CLI.Stderr)
						// Every other caller gets the admin-only refusal,
						// byte-identical across callers.
						var first testkit.MatrixOutcome
						for i, e := range callers[1:] {
							declared := ""
							if e.Declares == testkit.RosterDeclaresPoster {
								declared = e.Poster
							}
							o := annotate(e)
							assertMatrixRefusal(t, e.Name+" annotate", o, core.RefusalAdminCallerRequired, declared, secrets...)
							if i == 0 {
								first = o
							} else if o.CLI != first.CLI {
								t.Errorf("%s's outcome differs from %s's", e.Name, callers[1].Name)
							}
						}
					})
				}
				// Runs once the parallel annotates above have all run.
				t.Cleanup(func() {
					ctx, cancel := context.WithTimeout(context.Background(), matrixTimeout)
					defer cancel()
					if hasRefusalTag(t, ctx, d.StateDir, it) {
						t.Errorf("a refused annotate wrote %q", testkit.RefusalAnnotateTag)
					}
				})
			})
			t.Run("CLI_membership_reads_fail_for_every_caller", func(t *testing.T) {
				for _, req := range []testkit.PosterRequest{
					conversationsOf(testkit.JSONLPosterID(testkit.JSONLHuman)),
					membersOf(testkit.JSONLConversationRef(testkit.JSONLChannelOne)),
				} {
					t.Run(string(req.Op)+"/cli", func(t *testing.T) {
						t.Parallel()
						ctx := matrixContext(t)
						var first testkit.PosterResult
						for i, e := range callers {
							r := d.PosterOn(t, ctx, testkit.StatusSurfaceCLI, req, d.Caller(e))
							if !r.Rejected() || len(r.Output) != 0 {
								t.Errorf("%s: exit %d, stdout %q; want a refusal", e.Name, r.ExitCode, r.Output)
							}
							names(t, e.Name+" stderr", r.ErrText)
							if e.Declares == testkit.RosterDeclaresPoster && strings.Contains(r.ErrText, e.Poster) {
								t.Errorf("%s: the refusal shows the declared value", e.Name)
							}
							if i == 0 {
								first = r
							} else if !reflect.DeepEqual(r, first) {
								t.Errorf("%s's outcome differs from %s's", e.Name, callers[0].Name)
							}
						}
					})
				}
			})
			t.Run("CLI_poster_reads_keep_working", func(t *testing.T) {
				for _, e := range callers {
					t.Run(e.Name, func(t *testing.T) {
						t.Parallel()
						assertPosterListWorks(t, matrixContext(t), d, d.Caller(e))
					})
				}
			})
			t.Run("CLI_status_keeps_working", func(t *testing.T) {
				for _, e := range callers {
					t.Run(e.Name, func(t *testing.T) {
						t.Parallel()
						if _, ok := d.Status(t, matrixContext(t), d.Caller(e))[testkit.StatusSurfaceCLI]; !ok {
							t.Errorf("CLI status gave no answer")
						}
					})
				}
			})
		})
	}
}

// ---------------------------------------------------------------------
// ':' in a JSONL ID
// ---------------------------------------------------------------------

// colonFixtureRecord returns the record of fixture whose ID is id.
func colonFixtureRecord(t *testing.T, fixture testkit.JSONLFixtureName, id string) testkit.JSONLRecord {
	t.Helper()
	for _, r := range testkit.JSONLFixture(fixture).Records {
		if r.ID == id {
			return r
		}
	}
	t.Fatalf("fixture %s holds no record %s", fixture, id)
	return testkit.JSONLRecord{}
}

// storeExternalIDs returns the external IDs of every stored item of
// the JSONL instance.
func storeExternalIDs(t *testing.T, ctx context.Context, stateDir string) []string {
	t.Helper()
	s, err := store.Open(stateDir)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer func() { _ = s.Close() }()
	items, err := s.ListItems(ctx, store.ListFilter{Source: testkit.JSONLInstance})
	if err != nil {
		t.Fatalf("store.ListItems: %v", err)
	}
	out := make([]string, 0, len(items))
	for _, it := range items {
		out = append(out, it.ExternalID)
	}
	return out
}

// TestVisibilityMatrix_ColonRecord appends, one at a time, records
// whose conversation or message ID contains ':' and repairs the source
// after each: the record is refused as malformed with its line in
// status, and its content reaches no caller, admin included.
func TestVisibilityMatrix_ColonRecord(t *testing.T) {
	t.Parallel()
	d := testkit.StartVisibilityMatrix(t, testkit.MatrixOptions{})
	callers := []testkit.CallerRosterEntry{testkit.RosterAdmin, testkit.RosterBotFresh}
	// before is admin's items per mode, from the roster, before any
	// append: every prepared item (the lexical read reaches no item-leg
	// population). Admin reaches whatever any caller does.
	before := map[coretype.RetrievalMode]map[int64]bool{}
	for _, mode := range testkit.MatrixModes {
		before[mode] = matrixVisibleItems(d, testkit.RosterAdmin)
		if mode == coretype.RetrievalModeLexical {
			before[mode] = withoutItemLeg(d, before[mode])
		}
	}
	cases := []struct {
		name, id string
		rec      testkit.JSONLRecord
	}{
		{"conversation_record_with_a_colon_in_its_ID", testkit.JSONLColonConversationID,
			colonFixtureRecord(t, testkit.JSONLFixtureColonConversation, testkit.JSONLColonConversationID)},
		{"message_in_a_conversation_whose_ID_has_a_colon", testkit.JSONLColonConversationID,
			testkit.JSONLMessage(testkit.JSONLColonConversationID, testkit.JSONLScratchMessageID(1), testkit.JSONLBotOne, 53, testkit.JSONLTextFailure)},
		{"message_record_with_a_colon_in_its_ID", testkit.JSONLColonMessageID,
			colonFixtureRecord(t, testkit.JSONLFixtureColonMessage, testkit.JSONLColonMessageID)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			line := d.AppendMalformedRecord(t, matrixContext(t), tc.rec)
			t.Run("refused_as_malformed_with_its_line_in_status", func(t *testing.T) {
				ctx := matrixContext(t)
				for _, e := range callers {
					for s, st := range d.Status(t, ctx, d.Caller(e)) {
						found := false
						for _, c := range st.Connectors {
							if c.Name == testkit.JSONLInstance {
								found = true
								if c.State != string(ingest.ClassMalformedSource) || c.Line != line {
									t.Errorf("%s status as %s: instance state %q at line %d; want malformed_source at line %d", s, e.Name, c.State, c.Line, line)
								}
							}
						}
						if !found {
							t.Errorf("%s status as %s shows no instance %s", s, e.Name, testkit.JSONLInstance)
						}
					}
				}
			})
			t.Run("content_reachable_by_no_caller", func(t *testing.T) {
				for _, ext := range storeExternalIDs(t, matrixContext(t), d.StateDir) {
					if strings.Contains(ext, tc.id) {
						t.Errorf("the store holds item %s from the refused record", ext)
					}
				}
				t.Run("admin", func(t *testing.T) {
					forEachRead(t, func(t *testing.T, ctx context.Context, mode coretype.RetrievalMode, surface string) {
						p := matrixSinglePage(t, ctx, d, surface, matrixRequest(mode, d.Admin()))
						if got := constituentIDs(p); !maps.Equal(got, before[mode]) {
							t.Errorf("items %v; want those before the append %v", slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(before[mode])))
						}
						for _, env := range p.Results {
							if strings.Contains(env.Text, testkit.JSONLTextFailure) {
								t.Errorf("an envelope carries the refused record's text")
							}
						}
					})
				})
			})
			d.RepairSource(t, matrixContext(t))
		})
	}
}

// ---------------------------------------------------------------------
// Disabled mode
// ---------------------------------------------------------------------

// TestVisibilityMatrix_DisabledMode_MembershipReads serves a deployment
// whose visibility.yaml says enforce: false: every caller, admin, an
// accepted bot, nothing declared, an unknown poster ID and a gone bot,
// reads every membership of every fixture poster and conversation on
// both surfaces, the CLI after its disabled-mode
// warning line.
func TestVisibilityMatrix_DisabledMode_MembershipReads(t *testing.T) {
	t.Parallel()
	disabled := testkit.VisibilityDisabled()
	d := testkit.StartVisibilityMatrix(t, testkit.MatrixOptions{Visibility: &disabled})
	m := testkit.MatrixMemberships()
	all := testkit.MembershipScopeAll()
	var reads []testkit.PosterRequest
	for _, p := range testkit.MembershipPosters() {
		reads = append(reads, conversationsOf(p))
	}
	for _, c := range append(m.Conversations(), testkit.NonexistentConversation) {
		reads = append(reads, membersOf(testkit.JSONLConversationRef(c)))
	}
	callers := []testkit.CallerRosterEntry{
		testkit.RosterAdmin,
		testkit.RosterBotFresh,
		testkit.RosterNothingDeclared,
		testkit.RosterUnknownPoster,
		{Name: "gone bot", Poster: testkit.JSONLPosterID(testkit.JSONLGoneBot)},
	}
	for _, e := range callers {
		t.Run(e.Name, func(t *testing.T) {
			t.Parallel()
			ctx := matrixContext(t)
			for _, req := range reads {
				res := d.Posters(t, ctx, req, d.Caller(e))
				want := membershipKeysFor(m, req, all)
				for s, r := range res {
					if got := r.MembershipKeys(); r.Rejected() || !slices.Equal(got, want) {
						t.Errorf("%s %s%s: %q %s; want %q", s, req.Op, req.PosterID+req.Conversation, got, r.ErrText, want)
					}
					if s == testkit.StatusSurfaceCLI && r.ErrText != testkit.PosterDisabledModeWarning {
						t.Errorf("cli %s stderr %q; want the disabled-mode warning", req.Op, r.ErrText)
					}
				}
				if req.Op == testkit.PosterOpMembers {
					if err := testkit.CheckPosterEquivalence(res); err != nil {
						t.Error(err)
					}
				}
			}
		})
	}
}
